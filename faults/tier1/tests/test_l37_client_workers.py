"""Fault Row L37: Rust and TypeScript worker images (L2, L3, L5).

Exercises compiled Rust (``horsies-fault-rust``) and Node TypeScript
(``faults/tier1/clients/typescript/main.ts``) worker/reaper containers on
client-family-isolated PostgreSQL databases (``horsies_faults_rust`` and
``horsies_faults_ts``) through each client's own public SDK (via ``ctl``
subcommands executed inside ``client-rust`` and ``client-ts``):

- **L2 (kill in finalize):** ``SIGKILL`` while upstream finalize traffic is
  delayed in Toxiproxy, covering both non-retryable (``FAILED / WORKER_CRASHED``)
  and retryable (``COMPLETED`` on attempt 2 with ``<= 1`` fenced external write)
  tasks.
- **L3 (start-reply reset):** downstream ``reset_peer`` on ``worker-pg`` during
  a 20-task burst, proving claim reclaim delay or exposing unstarted crashes.
- **L5 (parent SIGSTOP, children live):** ``SIGSTOP`` strictly on the worker
  parent PID while ``ISOLATED`` (retryable + default policy), ``SHARED_ASYNC``,
  and ``SHARED_THREAD`` children continue running past ``running_stale_threshold``,
  then ``SIGCONT``.

Runs INV-1, INV-2 (via each client's public ``get_task_detail``), INV-3
(fenced external store), and INV-5 (worker/reaper container exit codes) across
both client databases and all four client worker/reaper containers.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
import urllib.parse
from dataclasses import dataclass
from typing import Any, Final

import psycopg
import pytest

from faults.tier1.app.config import (
    resolve_effective_session_url,
    validate_session_url_for_profile,
)
from faults.tier1.harness.db import (
    ensure_external_tables,
    fetch_external_write_summary,
    fetch_live_finalizing_at_set,
    truncate_all,
    wait_postgres,
)
from faults.tier1.harness.invariants import (
    ExitExpectation,
    check_client_db_invariants,
)
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import (
    L2Observation,
    L3Observation,
    L5Observation,
    L5SubcaseObservation,
    L37ClientSuiteObservation,
    L37Observation,
    TaskExecutionKind,
    client_execution_mode_matches_marker,
    decide_l02_verdict,
    decide_l03_verdict,
    decide_l05_verdict,
    decide_l37_verdict,
)
from faults.tier1.tests.conftest import (
    DEFAULT_HEALTHCHECK_TIMEOUT_S,
    POSTGRES_READY_TIMEOUT_S,
    READY_CLOCK_SKEW_S,
    REAPER_READY_MARGIN_S,
    REAPER_READY_MIN_TIMEOUT_S,
    FaultEnv,
    _ensure_postgres_unpaused,
)

# L2 constants (mirroring test_l02_worker_kill9_during_finalize.py)
L2_HOLD_TIMEOUT_MIN_S: Final = 35.0
L2_HOLD_TIMEOUT_MARGIN_S: Final = 25.0
L2_FINALIZE_LATENCY_MS: Final = 5_000
L2_MARKER_READY_TIMEOUT_S: Final = 30.0
L2_MARKER_RETURNING_TIMEOUT_S: Final = 20.0
L2_POST_RETURNING_HOLD_S: Final = 0.35
L2_KILL_EXIT_TIMEOUT_S: Final = 15.0
L2_RECOVERY_WAIT_MIN_S: Final = 95.0
L2_RECOVERY_WAIT_MARGIN_S: Final = 30.0

# L3 constants (mirroring test_l03_claim_reply_reset_peer.py)
L3_TASK_COUNT: Final = 20
L3_RESET_PEER_TOXICITY: Final = 1.0
L3_RESET_TOXIC_NAME: Final = 'l37_l3_claim_rst'
L3_IDLE_POOL_SETTLE_S: Final = 0.5
L3_INJECT_MAX_ATTEMPTS: Final = 3
L3_BURST_WINDOW_S: Final = 4.0
L3_BURST_POLL_S: Final = 0.1
L3_POST_ORPHAN_OBSERVED_SETTLE_S: Final = 0.25
L3_RECLAIM_TOLERANCE_S: Final = 0.5
L3_WAIT_MIN_S: Final = 60.0
L3_WAIT_MARGIN_S: Final = 30.0

# L5 constants (mirroring test_l05_worker_sigstop_zombie.py)
L5_HOLD_TIMEOUT_MIN_S: Final = 90.0
L5_HOLD_TIMEOUT_MARGIN_S: Final = 120.0
L5_MARKER_ENTERED_TIMEOUT_S: Final = 30.0
L5_SIGSTOP_SETTLE_S: Final = 0.2
L5_ATTEMPT2_WAIT_MIN_S: Final = 60.0
L5_ATTEMPT2_WAIT_MARGIN_S: Final = 90.0
L5_ZOMBIE_FINISH_TIMEOUT_S: Final = 10.0
L5_ZOMBIE_FINISH_POLL_S: Final = 0.05
L5_EXIT_WAIT_MIN_S: Final = 10.0
L5_EXIT_WAIT_MARGIN_S: Final = 5.0
L5_POST_SIGCONT_SETTLE_S: Final = 1.0

CTL_BATCH_CHUNK: Final = 50


@dataclass(frozen=True, slots=True)
class ClientSpec:
    client: str
    worker_service: str
    reaper_service: str
    client_service: str
    worker_app_name: str
    worker_session_app_name: str
    reaper_app_name: str
    reaper_session_app_name: str
    ctl_prefix: tuple[str, ...]
    direct_db_url: str
    db_name: str


@dataclass(frozen=True, slots=True)
class L5SubcaseSpec:
    case_id: str
    execution_mode: TaskExecutionKind
    retryable: bool


L5_SUBCASES: Final[tuple[L5SubcaseSpec, ...]] = (
    L5SubcaseSpec('isolated_retryable', TaskExecutionKind.ISOLATED, True),
    L5SubcaseSpec('isolated_default_policy', TaskExecutionKind.ISOLATED, False),
    L5SubcaseSpec('shared_async', TaskExecutionKind.SHARED_ASYNC, True),
    L5SubcaseSpec('shared_thread', TaskExecutionKind.SHARED_THREAD, True),
)


def _derive_client_db_url(base_url: str, db_name: str, app_name: str) -> str:
    parsed = urllib.parse.urlsplit(base_url)
    query_items = [
        (k, v)
        for k, v in urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
        if k != 'application_name'
    ]
    query_items.append(('application_name', app_name))
    return urllib.parse.urlunsplit(
        (parsed.scheme, parsed.netloc, f'/{db_name}', urllib.parse.urlencode(query_items), ''),
    )


def _build_client_specs(env: FaultEnv) -> tuple[ClientSpec, ClientSpec]:
    rust_db_url = os.environ.get('FAULT_RUST_DIRECT_DB_URL', '').strip() or _derive_client_db_url(
        env.direct_db_url,
        'horsies_faults_rust',
        'fault_runner_rust_direct',
    )
    ts_db_url = os.environ.get('FAULT_TS_DIRECT_DB_URL', '').strip() or _derive_client_db_url(
        env.direct_db_url,
        'horsies_faults_ts',
        'fault_runner_ts_direct',
    )
    return (
        ClientSpec(
            client='rust',
            worker_service='worker-rust',
            reaper_service='reaper-rust',
            client_service='client-rust',
            worker_app_name='fault_worker_rust',
            worker_session_app_name='fault_worker_rust_session',
            reaper_app_name='fault_reaper_rust',
            reaper_session_app_name='fault_reaper_rust_session',
            ctl_prefix=('horsies-fault-rust', 'ctl'),
            direct_db_url=rust_db_url,
            db_name='horsies_faults_rust',
        ),
        ClientSpec(
            client='typescript',
            worker_service='worker-ts',
            reaper_service='reaper-ts',
            client_service='client-ts',
            worker_app_name='fault_worker_ts',
            worker_session_app_name='fault_worker_ts_session',
            reaper_app_name='fault_reaper_ts',
            reaper_session_app_name='fault_reaper_ts_session',
            ctl_prefix=('node', '/workspace/faults/tier1/clients/typescript/main.ts', 'ctl'),
            direct_db_url=ts_db_url,
            db_name='horsies_faults_ts',
        ),
    )


def _ensure_database_exists(admin_db_url: str, db_name: str) -> None:
    if not db_name.replace('_', '').isalnum():
        raise ValueError(f'Unsafe database name: {db_name!r}')
    with psycopg.connect(admin_db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT 1 FROM pg_database WHERE datname = %s', (db_name,))
            if cur.fetchone() is None:
                cur.execute(f'CREATE DATABASE "{db_name}" OWNER horsies')


def _truncate_client_db_if_initialized(db_url: str) -> None:
    ensure_external_tables(db_url)
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('horsies_tasks') IS NOT NULL")
            row = cur.fetchone()
            has_horsies_schema = bool(row[0]) if row is not None else False
    if has_horsies_schema:
        truncate_all(db_url)
    else:
        with psycopg.connect(db_url, autocommit=False) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    TRUNCATE
                        fault_fenced_state,
                        fault_fenced_committed,
                        fault_fenced_refusals,
                        fault_unfenced_writes
                    CASCADE
                    """,
                )
            conn.commit()


async def _ctl_json(
    env: FaultEnv,
    spec: ClientSpec,
    args: list[str],
    *,
    timeout_s: float = 60.0,
) -> Any:
    cmd = [*spec.ctl_prefix, *args]
    rc, stdout, stderr = await asyncio.to_thread(
        env.docker.exec_run_split,
        spec.client_service,
        cmd,
        timeout=timeout_s,
    )
    if rc != 0:
        raise RuntimeError(
            f'{spec.client} ctl {args[:2]} failed (rc={rc}): '
            f'stdout={stdout[-600:]!r} stderr={stderr[-600:]!r}',
        )
    text = stdout.strip()
    if not text:
        raise RuntimeError(
            f'{spec.client} ctl {args[:2]} produced empty stdout (stderr={stderr[-400:]!r})',
        )
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        lines = [line.strip() for line in text.splitlines() if line.strip()]
        if lines:
            return json.loads(lines[-1])
        raise


async def _start_client_worker_ready(
    env: FaultEnv,
    spec: ClientSpec,
    *,
    expected_task_ids: list[str],
    prior_worker_expectation: ExitExpectation = ExitExpectation.CLEAN_OR_FAIL_CLOSED,
) -> None:
    env.stop_service_recorded(
        spec.reaper_service,
        running_expectation=ExitExpectation.CLEAN_STOP,
        spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
    )
    env.stop_service_recorded(
        spec.worker_service,
        running_expectation=ExitExpectation.CLEAN_STOP,
        spontaneous_expectation=prior_worker_expectation,
    )
    env.toxiproxy.reset_all()
    _ensure_postgres_unpaused(env.docker, phase=f'l37_{spec.client}_start_worker')
    wait_postgres(spec.direct_db_url, timeout_s=POSTGRES_READY_TIMEOUT_S)

    since_epoch = time.time() - READY_CLOCK_SKEW_S
    env.docker.ensure_running_fresh(spec.worker_service)
    env.started_services.add(spec.worker_service)
    await asyncio.to_thread(
        env.wait_service_connected,
        spec.worker_service,
        application_name=spec.worker_app_name,
        db_url=spec.direct_db_url,
        since_epoch=since_epoch,
    )
    await asyncio.to_thread(
        env.wait_service_connected,
        spec.worker_service,
        application_name=spec.worker_session_app_name,
        db_url=spec.direct_db_url,
        since_epoch=since_epoch,
    )
    hc = await _ctl_json(
        env,
        spec,
        ['healthcheck', str(DEFAULT_HEALTHCHECK_TIMEOUT_S)],
        timeout_s=DEFAULT_HEALTHCHECK_TIMEOUT_S + 15.0,
    )
    expected_task_ids.append(str(hc['task_id']))


async def _start_client_reaper_ready(env: FaultEnv, spec: ClientSpec) -> str:
    env.stop_service_recorded(
        spec.reaper_service,
        running_expectation=ExitExpectation.CLEAN_STOP,
        spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
    )
    since_epoch = time.time() - READY_CLOCK_SKEW_S
    env.docker.ensure_running_fresh(spec.reaper_service)
    env.started_services.add(spec.reaper_service)
    reaper_state = env.docker.inspect(spec.reaper_service)
    await asyncio.to_thread(
        env.wait_service_connected,
        spec.reaper_service,
        application_name=spec.reaper_app_name,
        db_url=spec.direct_db_url,
        since_epoch=since_epoch,
    )
    await asyncio.to_thread(
        env.wait_service_connected,
        spec.reaper_service,
        application_name=spec.reaper_session_app_name,
        db_url=spec.direct_db_url,
        since_epoch=since_epoch,
    )
    reaper_timeout_s = max(
        REAPER_READY_MIN_TIMEOUT_S,
        env.timing.worker_state_snapshot_interval_ms / 1000.0 + REAPER_READY_MARGIN_S,
    )
    published = await _ctl_json(
        env,
        spec,
        ['wait-worker-state', reaper_state.hostname, f'{since_epoch:.3f}', str(reaper_timeout_s)],
        timeout_s=reaper_timeout_s + 15.0,
    )
    return str(published['worker_id'])


async def _fetch_client_details_map(
    env: FaultEnv,
    spec: ClientSpec,
    task_ids: list[str],
) -> dict[str, dict[str, Any] | None]:
    out: dict[str, dict[str, Any] | None] = {}
    for start in range(0, len(task_ids), CTL_BATCH_CHUNK):
        chunk = task_ids[start : start + CTL_BATCH_CHUNK]
        details = await _ctl_json(env, spec, ['task-details', *chunk], timeout_s=45.0)
        for tid, detail in zip(chunk, details, strict=True):
            out[tid] = detail
    return out


# --------------------------------------------------------------------------- #
# L2 on client worker image
# --------------------------------------------------------------------------- #


async def _run_client_l2_case(
    env: FaultEnv,
    spec: ClientSpec,
    *,
    case_id: str,
    retryable: bool,
    expected_task_ids: list[str],
) -> dict[str, Any]:
    env.clear_fault_injected()
    run_id = env.new_run_id(f'l37_{spec.client}_l2_{case_id}')
    await _start_client_worker_ready(env, spec, expected_task_ids=expected_task_ids)

    hold_timeout_s = max(
        L2_HOLD_TIMEOUT_MIN_S,
        env.timing.worker_state_snapshot_interval_ms / 1000.0 + L2_HOLD_TIMEOUT_MARGIN_S,
    )
    sent = await _ctl_json(
        env,
        spec,
        ['send-l2', run_id, case_id, 'true' if retryable else 'false', str(hold_timeout_s)],
    )
    task_id = str(sent['task_id'])
    expected_task_ids.append(task_id)

    env.wait_marker(run_id, f'{case_id}_attempt_1_ready.json', timeout_s=L2_MARKER_READY_TIMEOUT_S)
    await _start_client_reaper_ready(env, spec)

    env.toxiproxy.add_latency(
        'worker-pg',
        latency_ms=L2_FINALIZE_LATENCY_MS,
        stream='upstream',
        name=f'l37_{spec.client}_l2_lat_{case_id}',
    )
    env.write_gate(run_id, f'{case_id}_go_1')
    env.wait_marker(
        run_id,
        f'{case_id}_attempt_1_returning.json',
        timeout_s=L2_MARKER_RETURNING_TIMEOUT_S,
    )
    await asyncio.sleep(L2_POST_RETURNING_HOLD_S)

    live_list = await _ctl_json(env, spec, ['task-details', task_id])
    live_detail = live_list[0] if live_list else None
    live_status_at_kill = live_detail['status'] if isinstance(live_detail, dict) else None
    finalizing_at_set_at_kill = fetch_live_finalizing_at_set(spec.direct_db_url, task_id=task_id)
    hit_before_commit = live_status_at_kill == 'RUNNING'

    t_kill = time.monotonic()
    exit_state = env.kill_service(
        spec.worker_service,
        signal_name='SIGKILL',
        timeout_s=L2_KILL_EXIT_TIMEOUT_S,
    )
    env.mark_fault_injected(f'L37 {spec.client} L2 {case_id} SIGKILL during finalize')

    env.toxiproxy.set_enabled('worker-pg', False)
    env.toxiproxy.clear_toxics('worker-pg')
    env.toxiproxy.set_enabled('worker-pg', True)

    wait_bound_s = max(
        L2_RECOVERY_WAIT_MIN_S,
        env.timing.running_stale_s + env.timing.finalizing_stale_s + L2_RECOVERY_WAIT_MARGIN_S,
    )
    settled = await _ctl_json(
        env,
        spec,
        ['wait-tasks', str(wait_bound_s), task_id],
        timeout_s=wait_bound_s + 20.0,
    )
    detail = settled[0]
    t_recovered = time.monotonic()
    ext = fetch_external_write_summary(spec.direct_db_url, task_id)
    attempts = [int(a['attempt']) for a in detail['attempts']]
    attempt1_finalizing_marked = bool(detail['attempts'][0]['finalizing_marked']) if detail['attempts'] else False

    return {
        'case_id': case_id,
        'retryable': retryable,
        'task_id': task_id,
        'hit_before_commit': hit_before_commit,
        'live_status_at_kill': live_status_at_kill,
        'finalizing_at_set_at_kill': finalizing_at_set_at_kill,
        'attempt1_finalizing_marked': attempt1_finalizing_marked,
        'kill_exit_code': exit_state.exit_code,
        'status': str(detail['status']),
        'error_code': detail['error_code'],
        'attempts': attempts,
        'recovery_s': round(t_recovered - t_kill, 2),
        'fenced_commits': len(ext['committed']),
        'fenced_refusals': len(ext['refusals']),
        'unfenced_writes': len(ext['unfenced']),
    }


async def _run_client_l2(
    env: FaultEnv,
    spec: ClientSpec,
    *,
    expected_task_ids: list[str],
) -> tuple[L2Observation, dict[str, Any]]:
    once_res = await _run_client_l2_case(
        env,
        spec,
        case_id='once',
        retryable=False,
        expected_task_ids=expected_task_ids,
    )
    retry_res = await _run_client_l2_case(
        env,
        spec,
        case_id='retryable',
        retryable=True,
        expected_task_ids=expected_task_ids,
    )
    obs = L2Observation(
        once_hit_before_commit=bool(once_res['hit_before_commit']),
        retry_hit_before_commit=bool(retry_res['hit_before_commit']),
        once_kill_exit_code=int(once_res['kill_exit_code']),
        retry_kill_exit_code=int(retry_res['kill_exit_code']),
        once_status=str(once_res['status']),
        once_error_code=once_res['error_code'],
        retry_status=str(retry_res['status']),
        retry_attempts=tuple(retry_res['attempts']),
        retry_fenced_commits=int(retry_res['fenced_commits']),
    )
    return obs, {'once': once_res, 'retryable': retry_res}


# --------------------------------------------------------------------------- #
# L3 on client worker image
# --------------------------------------------------------------------------- #


def _extract_reclaim_stats_json(detail: dict[str, Any]) -> tuple[int, float | None, bool]:
    attempts = detail.get('attempts') or []
    if not attempts:
        return (0, None, False)
    first = attempts[0]
    claims_count = int(first.get('claims_count', 0))
    raw_delay = first.get('reclaim_delay_s')
    delay_s = float(raw_delay) if raw_delay is not None else None
    recorded_by_recovery = bool(first.get('recorded_by_recovery', False))
    return (claims_count, delay_s, recorded_by_recovery)


def _verify_l3_reset_toxic_active(env: FaultEnv) -> bool:
    proxy = env.toxiproxy.get_proxy('worker-pg')
    return any(
        t.get('name') == L3_RESET_TOXIC_NAME and t.get('type') == 'reset_peer'
        for t in proxy.get('toxics', [])
    )


async def _run_client_l3(
    env: FaultEnv,
    spec: ClientSpec,
    *,
    expected_task_ids: list[str],
) -> tuple[L3Observation, dict[str, Any]]:
    env.clear_fault_injected()
    await _start_client_worker_ready(env, spec, expected_task_ids=expected_task_ids)
    await asyncio.sleep(L3_IDLE_POOL_SETTLE_S)

    all_task_ids: list[str] = []
    all_terminal_details: list[dict[str, Any]] = []
    orphaned_claimed_ids: set[str] = set()
    multi_claim_delays_s: list[float] = []
    orphan_claim_counts: dict[str, int] = {}
    reset_toxic_proven = False
    inject_attempts = 0
    t_clear = time.monotonic()

    wait_bound_s = max(
        L3_WAIT_MIN_S,
        env.timing.effective_claim_lease_s
        + env.timing.max_claim_renew_age_s
        + env.timing.claimed_stale_s
        + L3_WAIT_MARGIN_S,
    )
    reclaim_floor_s = (
        min(env.timing.effective_claim_lease_s, env.timing.claimed_stale_s)
        - L3_RECLAIM_TOLERANCE_S
    )

    run_id = env.new_run_id(f'l37_{spec.client}_l3')
    for attempt_idx in range(L3_INJECT_MAX_ATTEMPTS):
        inject_attempts = attempt_idx + 1
        env.clear_fault_injected()
        batch_ids: list[str] = []
        batch_orphans: set[str] = set()
        ready_name = f'l3_a{attempt_idx}_ready.json'
        gate_name = f'l3_a{attempt_idx}_go'
        send_task = asyncio.create_task(
            _ctl_json(
                env,
                spec,
                [
                    'send-echo-gated',
                    run_id,
                    ready_name,
                    gate_name,
                    f'l37_{spec.client}_a{attempt_idx}',
                    str(L3_TASK_COUNT),
                ],
                timeout_s=60.0,
            ),
        )
        try:
            # Wait for client SDK process + DB pool to be warm BEFORE installing reset_peer,
            # so cold-start latency never lets background worker passes drain warm connections first.
            await asyncio.to_thread(env.wait_marker, run_id, ready_name, timeout_s=30.0)
            env.toxiproxy.add_reset_peer(
                'worker-pg',
                timeout_ms=0,
                stream='downstream',
                name=L3_RESET_TOXIC_NAME,
                toxicity=L3_RESET_PEER_TOXICITY,
            )
            if _verify_l3_reset_toxic_active(env):
                reset_toxic_proven = True
            env.mark_fault_injected(
                f'L37 {spec.client} L3 reset_peer during {L3_TASK_COUNT}-task burst (attempt {inject_attempts})',
            )
            env.write_gate(run_id, gate_name)
            sent = await send_task
            batch_ids = [str(tid) for tid in sent['task_ids']]
            all_task_ids.extend(batch_ids)
            expected_task_ids.extend(batch_ids)

            burst_deadline = time.monotonic() + L3_BURST_WINDOW_S
            polled_once = False
            while not polled_once or time.monotonic() < burst_deadline:
                polled_once = True
                details = await _ctl_json(env, spec, ['task-details', *batch_ids])
                for tid, detail in zip(batch_ids, details, strict=True):
                    if (
                        isinstance(detail, dict)
                        and detail.get('status') == 'CLAIMED'
                        and detail.get('started_at') is None
                    ):
                        batch_orphans.add(tid)
                        orphaned_claimed_ids.add(tid)
                if batch_orphans:
                    await asyncio.sleep(L3_POST_ORPHAN_OBSERVED_SETTLE_S)
                    break
                await asyncio.sleep(L3_BURST_POLL_S)
        finally:
            env.write_gate(run_id, gate_name)
            if not send_task.done():
                send_task.cancel()
                try:
                    await send_task
                except BaseException:
                    pass
            t_clear = time.monotonic()
            env.toxiproxy.clear_toxics('worker-pg')

        batch_terminal = await _ctl_json(
            env,
            spec,
            ['wait-tasks', str(wait_bound_s), *batch_ids],
            timeout_s=wait_bound_s + 20.0,
        )
        all_terminal_details.extend(batch_terminal)
        batch_by_id = {str(d['task_id']): d for d in batch_terminal}

        for tid in batch_orphans:
            detail = batch_by_id.get(tid)
            if detail is None:
                continue
            claim_count, delay_s, _ = _extract_reclaim_stats_json(detail)
            orphan_claim_counts[tid] = claim_count
            if claim_count >= 2 and delay_s is not None:
                multi_claim_delays_s.append(delay_s)

        batch_unstarted_crashed = sum(
            1
            for d in batch_terminal
            if d.get('status') == 'FAILED'
            and d.get('error_code') == 'WORKER_CRASHED'
            and _extract_reclaim_stats_json(d)[2]
        )
        batch_proven = (
            len(multi_claim_delays_s) > 0
            and min(multi_claim_delays_s) >= reclaim_floor_s
        )
        if batch_proven or batch_unstarted_crashed > 0:
            break

        if attempt_idx + 1 < L3_INJECT_MAX_ATTEMPTS:
            await asyncio.sleep(L3_IDLE_POOL_SETTLE_S)

    t_done = time.monotonic()
    worker_state = env.docker.inspect(spec.worker_service)

    completed = sum(1 for d in all_terminal_details if d.get('status') == 'COMPLETED')
    failed = [d for d in all_terminal_details if d.get('status') != 'COMPLETED']
    min_reclaim_delay_s = min(multi_claim_delays_s) if multi_claim_delays_s else None

    unstarted_crashed_count = 0
    failed_details = []
    for d in failed:
        claim_count, delay_s, recorded_by_recovery = _extract_reclaim_stats_json(d)
        if d.get('error_code') == 'WORKER_CRASHED' and recorded_by_recovery:
            unstarted_crashed_count += 1
        failed_details.append(
            {
                'task_id': str(d['task_id']),
                'status': d.get('status'),
                'error_code': d.get('error_code'),
                'attempts': len(d.get('attempts') or []),
                'claim_count': claim_count,
                'reclaim_delay_s': delay_s,
                'recorded_by_recovery': recorded_by_recovery,
            },
        )

    obs = L3Observation(
        total_tasks=len(all_task_ids),
        completed_tasks=completed,
        worker_running=worker_state.running,
        reset_toxic_proven=reset_toxic_proven,
        orphaned_claimed_count=len(orphaned_claimed_ids),
        multi_claim_reclaim_count=len(multi_claim_delays_s),
        min_reclaim_delay_s=min_reclaim_delay_s,
        reclaim_floor_s=reclaim_floor_s,
        unstarted_crashed_count=unstarted_crashed_count,
    )
    metrics = {
        'task_count': len(all_task_ids),
        'completed': completed,
        'failed': len(failed),
        'failed_details': failed_details,
        'inject_attempts': inject_attempts,
        'reset_toxic_proven': reset_toxic_proven,
        'orphaned_claimed_count': len(orphaned_claimed_ids),
        'orphan_claim_counts': orphan_claim_counts,
        'multi_claim_reclaim_delays_s': multi_claim_delays_s,
        'min_reclaim_delay_s': min_reclaim_delay_s,
        'reclaim_floor_s': round(reclaim_floor_s, 2),
        'unstarted_crashed_count': unstarted_crashed_count,
        'drain_after_clear_s': round(t_done - t_clear, 2),
        'worker_running': worker_state.running,
        'worker_exit_code': worker_state.exit_code,
    }
    return obs, metrics


# --------------------------------------------------------------------------- #
# L5 on client worker image
# --------------------------------------------------------------------------- #


def _wait_zombie_finishes(
    env: FaultEnv,
    *,
    run_id: str,
    case_ids: list[str],
    timeout_s: float,
) -> dict[str, bool]:
    finished: dict[str, bool] = {cid: False for cid in case_ids}
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        for cid in case_ids:
            if not finished[cid]:
                if env.read_marker_if_exists(run_id, f'{cid}_attempt_1_finished.json') is not None:
                    finished[cid] = True
        if all(finished.values()):
            break
        time.sleep(L5_ZOMBIE_FINISH_POLL_S)
    return finished


async def _run_client_l5(
    env: FaultEnv,
    spec: ClientSpec,
    *,
    expected_task_ids: list[str],
) -> tuple[L5Observation, dict[str, Any]]:
    env.clear_fault_injected()
    run_id = env.new_run_id(f'l37_{spec.client}_l5')
    await _start_client_worker_ready(
        env,
        spec,
        expected_task_ids=expected_task_ids,
        prior_worker_expectation=ExitExpectation.CLEAN_STOP,
    )

    hold_timeout_s = max(
        L5_HOLD_TIMEOUT_MIN_S,
        env.timing.running_stale_s + L5_HOLD_TIMEOUT_MARGIN_S,
    )
    task_ids_by_case: dict[str, str] = {}
    for sub in L5_SUBCASES:
        sent = await _ctl_json(
            env,
            spec,
            [
                'send-l5',
                run_id,
                sub.case_id,
                sub.execution_mode.value,
                'true' if sub.retryable else 'false',
                str(hold_timeout_s),
            ],
        )
        tid = str(sent['task_id'])
        task_ids_by_case[sub.case_id] = tid
        expected_task_ids.append(tid)

    entered_names = [f'{sub.case_id}_attempt_1_entered.json' for sub in L5_SUBCASES]
    entered_markers = env.wait_all_markers(
        run_id,
        entered_names,
        timeout_s=L5_MARKER_ENTERED_TIMEOUT_S,
    )

    ordered_case_ids = [sub.case_id for sub in L5_SUBCASES]
    ordered_task_ids = [task_ids_by_case[cid] for cid in ordered_case_ids]
    live_details_list = await _ctl_json(env, spec, ['task-details', *ordered_task_ids])
    live_exec_by_case: dict[str, str | None] = {}
    for cid, detail in zip(ordered_case_ids, live_details_list, strict=True):
        live_exec_by_case[cid] = (
            detail.get('execution') if isinstance(detail, dict) else None
        )

    child_pids: dict[str, int] = {}
    parent_pids: set[int] = set()
    attempt1_mode_ok: dict[str, bool] = {}
    topology_valid = True
    for sub in L5_SUBCASES:
        marker = entered_markers[f'{sub.case_id}_attempt_1_entered.json']
        cpid = int(marker['pid'])
        ppid = int(marker['ppid'])
        if not (ppid > 1 and ppid != cpid):
            topology_valid = False
        child_pids[sub.case_id] = cpid
        parent_pids.add(ppid)
        attempt1_mode_ok[sub.case_id] = client_execution_mode_matches_marker(
            spec.client,
            sub.execution_mode,
            marker,
            live_exec_by_case[sub.case_id],
        )

    if len(parent_pids) != 1 or len(set(child_pids.values())) != len(L5_SUBCASES):
        topology_valid = False
    parent_pid = next(iter(parent_pids)) if len(parent_pids) == 1 else -1

    await _start_client_reaper_ready(env, spec)

    wait_bound_s = max(
        L5_ATTEMPT2_WAIT_MIN_S,
        env.timing.running_stale_s + L5_ATTEMPT2_WAIT_MARGIN_S,
    )
    stopped_parent = False
    t_sigstop = time.monotonic()
    t_terminal_done = t_sigstop
    t_sigcont = t_sigstop
    parent_state_stopped: str | None = None
    parent_state_before_child_release: str | None = None
    child_states_while_stopped: dict[str, str | None] = {}
    attempt1_finished: dict[str, bool] = {s.case_id: False for s in L5_SUBCASES}
    attempt1_resumed: dict[str, bool] = {s.case_id: False for s in L5_SUBCASES}
    pre_sigcont_details: dict[str, dict[str, Any]] = {}

    if topology_valid:
        try:
            t_sigstop = time.monotonic()
            env.docker.signal_pid(spec.worker_service, parent_pid, 'SIGSTOP')
            stopped_parent = True
            env.mark_fault_injected(
                f'L37 {spec.client} L5 SIGSTOP parent_pid={parent_pid} (all modes)',
            )
            time.sleep(L5_SIGSTOP_SETTLE_S)

            parent_state_stopped = env.docker.proc_state(spec.worker_service, parent_pid)
            for sub in L5_SUBCASES:
                child_states_while_stopped[sub.case_id] = env.docker.proc_state(
                    spec.worker_service,
                    child_pids[sub.case_id],
                )

            sigstop_active = parent_state_stopped == 'T' and all(
                child_states_while_stopped[s.case_id] not in (None, 'T')
                for s in L5_SUBCASES
            )
            if sigstop_active:
                for sub in L5_SUBCASES:
                    if sub.retryable:
                        env.write_gate(run_id, f'{sub.case_id}_go_attempt_2')

                settled = await _ctl_json(
                    env,
                    spec,
                    ['wait-tasks', str(wait_bound_s), *ordered_task_ids],
                    timeout_s=wait_bound_s + 20.0,
                )
                t_terminal_done = time.monotonic()
                for cid, detail in zip(ordered_case_ids, settled, strict=True):
                    pre_sigcont_details[cid] = detail

                parent_state_before_child_release = env.docker.proc_state(
                    spec.worker_service,
                    parent_pid,
                )

                for sub in L5_SUBCASES:
                    env.write_gate(run_id, f'{sub.case_id}_go_attempt_1')

                attempt1_finished = _wait_zombie_finishes(
                    env,
                    run_id=run_id,
                    case_ids=ordered_case_ids,
                    timeout_s=L5_ZOMBIE_FINISH_TIMEOUT_S,
                )
                for sub in L5_SUBCASES:
                    attempt1_resumed[sub.case_id] = (
                        env.read_marker_if_exists(
                            run_id,
                            f'{sub.case_id}_attempt_1_resumed.json',
                        )
                        is not None
                    )
            else:
                for sub in L5_SUBCASES:
                    env.write_gate(run_id, f'{sub.case_id}_go_attempt_1')
                    if sub.retryable:
                        env.write_gate(run_id, f'{sub.case_id}_go_attempt_2')
        finally:
            if stopped_parent:
                t_sigcont = time.monotonic()
                try:
                    env.docker.signal_pid(spec.worker_service, parent_pid, 'SIGCONT')
                except Exception:
                    pass
    else:
        for sub in L5_SUBCASES:
            env.write_gate(run_id, f'{sub.case_id}_go_attempt_1')
            if sub.retryable:
                env.write_gate(run_id, f'{sub.case_id}_go_attempt_2')

    if len(pre_sigcont_details) < len(L5_SUBCASES):
        fallback = await _ctl_json(
            env,
            spec,
            ['wait-tasks', str(wait_bound_s), *ordered_task_ids],
            timeout_s=wait_bound_s + 20.0,
        )
        t_terminal_done = time.monotonic()
        for cid, detail in zip(ordered_case_ids, fallback, strict=True):
            pre_sigcont_details[cid] = detail

    exit_wait_s = max(L5_EXIT_WAIT_MIN_S, env.timing.fail_closed_window_s + L5_EXIT_WAIT_MARGIN_S)
    worker_exit = (
        env.docker.wait_exit(spec.worker_service, timeout_s=exit_wait_s)
        if stopped_parent
        else None
    )
    t_worker_exit = time.monotonic()
    worker_state_final = env.docker.inspect(spec.worker_service)
    if not worker_state_final.running:
        env.record_worker_exit(
            spec.worker_service,
            worker_state_final,
            expectation=ExitExpectation.FAIL_CLOSED,
        )
    else:
        await asyncio.sleep(L5_POST_SIGCONT_SETTLE_S)

    post_details_list = await _ctl_json(env, spec, ['task-details', *ordered_task_ids])
    post_details_by_case = {
        cid: detail for cid, detail in zip(ordered_case_ids, post_details_list, strict=True)
    }

    subcase_metrics: list[dict[str, Any]] = []
    subcase_obs: list[L5SubcaseObservation] = []
    for sub in L5_SUBCASES:
        tid = task_ids_by_case[sub.case_id]
        pre_detail = pre_sigcont_details[sub.case_id]
        post_detail = post_details_by_case[sub.case_id]
        assert isinstance(post_detail, dict), f'Missing post-SIGCONT detail for {spec.client} {tid}'

        ext = fetch_external_write_summary(spec.direct_db_url, tid)
        committed_attempts = [int(c['attempt']) for c in ext['committed']]
        refused_attempts = [int(r['attempt']) for r in ext['refusals']]
        unfenced_attempts = [int(u['attempt']) for u in ext['unfenced']]
        attempt_nums = [int(a['attempt']) for a in pre_detail['attempts']]
        post_attempt_nums = [int(a['attempt']) for a in post_detail['attempts']]

        entered1 = entered_markers[f'{sub.case_id}_attempt_1_entered.json']
        entered2 = env.read_marker_if_exists(run_id, f'{sub.case_id}_attempt_2_entered.json')
        attempt2_entry_seen = entered2 is not None
        attempt2_mode_ok = (
            client_execution_mode_matches_marker(
                spec.client,
                sub.execution_mode,
                entered2,
                live_exec_by_case[sub.case_id],
            )
            if entered2 is not None
            else True
        )
        mode_proven = attempt1_mode_ok[sub.case_id] and attempt2_mode_ok
        attempt2_distinct_host = (
            entered2 is not None
            and str(entered2.get('host', '')) != str(entered1.get('host', ''))
        )
        attempt2_token_strictly_greater = (
            entered2 is not None
            and int(entered2['fencing_token']) > int(entered1['fencing_token'])
        )

        subcase_metrics.append(
            {
                'case_id': sub.case_id,
                'execution_mode': sub.execution_mode.value,
                'retryable': sub.retryable,
                'task_id': tid,
                'child_pid': child_pids[sub.case_id],
                'live_execution': live_exec_by_case[sub.case_id],
                'mode_proven': mode_proven,
                'attempt1_mode_ok': attempt1_mode_ok[sub.case_id],
                'attempt2_entry_seen': attempt2_entry_seen,
                'attempt2_mode_ok': attempt2_mode_ok if attempt2_entry_seen else None,
                'attempt2_distinct_host': attempt2_distinct_host if attempt2_entry_seen else None,
                'attempt2_token_strictly_greater': (
                    attempt2_token_strictly_greater if attempt2_entry_seen else None
                ),
                'child_state_while_parent_stopped': child_states_while_stopped.get(sub.case_id),
                'status': str(pre_detail['status']),
                'error_code': pre_detail['error_code'],
                'attempts': attempt_nums,
                'post_sigcont_status': str(post_detail['status']),
                'post_sigcont_error_code': post_detail['error_code'],
                'post_sigcont_attempts': post_attempt_nums,
                'committed_attempts': committed_attempts,
                'refused_attempts': refused_attempts,
                'unfenced_attempts': unfenced_attempts,
                'attempt1_resumed_while_parent_stopped': attempt1_resumed[sub.case_id],
                'attempt1_finished_while_parent_stopped': attempt1_finished[sub.case_id],
            },
        )
        subcase_obs.append(
            L5SubcaseObservation(
                case_id=sub.case_id,
                execution_mode=sub.execution_mode,
                retryable=sub.retryable,
                mode_proven=mode_proven,
                child_running_while_stopped=(
                    child_states_while_stopped.get(sub.case_id) not in (None, 'T')
                ),
                attempt2_entry_seen=attempt2_entry_seen,
                attempt2_distinct_host=attempt2_distinct_host,
                attempt2_token_strictly_greater=attempt2_token_strictly_greater,
                status=str(pre_detail['status']),
                error_code=pre_detail['error_code'],
                post_sigcont_status=str(post_detail['status']),
                post_sigcont_attempts=tuple(post_attempt_nums),
                attempts=tuple(attempt_nums),
                committed_attempts=tuple(committed_attempts),
                refused_attempts=tuple(refused_attempts),
                unfenced_attempts=tuple(unfenced_attempts),
                attempt1_finished_while_parent_stopped=attempt1_finished[sub.case_id],
                attempt1_resumed_while_parent_stopped=attempt1_resumed[sub.case_id],
            ),
        )

    obs = L5Observation(
        parent_stopped_proven=(
            topology_valid
            and parent_state_stopped == 'T'
            and parent_state_before_child_release == 'T'
        ),
        post_sigcont_worker_running=worker_state_final.running,
        post_sigcont_worker_exit_code=(
            None if worker_state_final.running else worker_state_final.exit_code
        ),
        subcases=tuple(subcase_obs),
    )
    metrics = {
        'topology_valid': topology_valid,
        'parent_pid': parent_pid,
        'parent_state_stopped': parent_state_stopped,
        'parent_state_before_child_release': parent_state_before_child_release,
        'sigstop_to_terminal_s': round(t_terminal_done - t_sigstop, 2),
        'worker_exited_post_sigcont': worker_exit is not None,
        'worker_exit_code': worker_state_final.exit_code,
        'worker_exit_after_sigcont_s': (
            round(t_worker_exit - t_sigcont, 2) if worker_exit is not None else None
        ),
        'subcases': subcase_metrics,
    }
    return obs, metrics


# --------------------------------------------------------------------------- #
# Full L37 test entry point
# --------------------------------------------------------------------------- #


@pytest.mark.fault_row('L37')
@pytest.mark.asyncio(loop_scope='session')
async def test_l37_client_workers(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    fault_label = (
        'Rust and TypeScript worker images: SIGKILL in finalize (L2), '
        'claim-reply reset_peer (L3), and parent SIGSTOP with live children (L5)'
    )
    invariant_label = (
        'Rust and TypeScript workers uphold L2/L3/L5 durability semantics and '
        'shared invariants (INV-1/2/3/5) on isolated client databases'
    )
    precondition_label = (
        'Compiled Rust worker binary and TypeScript native addon containers built '
        'and created in the Tier 1 Compose project'
    )

    specs = _build_client_specs(fault_env)
    required_services = [
        svc
        for spec in specs
        for svc in (spec.worker_service, spec.reaper_service, spec.client_service)
    ]
    missing_services = [svc for svc in required_services if not fault_env.docker.has_service(svc)]
    if missing_services:
        fault_env.record_not_exercised(
            row='L37',
            fault=fault_label,
            invariant=invariant_label,
            clients='Rust, TypeScript',
            precondition=precondition_label,
            reason=(
                'Client worker services not created in Compose project: '
                f'{", ".join(missing_services)}'
            ),
            duration_s=time.monotonic() - started,
        )
        return

    for spec in specs:
        worker_env = fault_env.docker.container_env(spec.worker_service)
        worker_session_url = resolve_effective_session_url(
            fault_env.timing,
            db_url=worker_env.get('FAULT_DB_URL', spec.direct_db_url),
            session_db_url=worker_env.get('FAULT_SESSION_DB_URL', ''),
        )
        validate_session_url_for_profile(
            worker_session_url,
            fault_env.timing,
            source=f'{spec.worker_service} session URL',
        )
        _ensure_database_exists(fault_env.direct_db_url, spec.db_name)
        wait_postgres(spec.direct_db_url, timeout_s=POSTGRES_READY_TIMEOUT_S)
        _truncate_client_db_if_initialized(spec.direct_db_url)

    suites: list[L37ClientSuiteObservation] = []
    client_metrics: dict[str, Any] = {}
    client_summary_parts: list[str] = []
    client_violations: list[str] = []

    try:
        for spec in specs:
            fault_env.docker.ensure_running_fresh(spec.client_service)
            client_task_ids: list[str] = []

            l2_obs, l2_metrics = await _run_client_l2(
                fault_env,
                spec,
                expected_task_ids=client_task_ids,
            )
            l3_obs, l3_metrics = await _run_client_l3(
                fault_env,
                spec,
                expected_task_ids=client_task_ids,
            )
            l5_obs, l5_metrics = await _run_client_l5(
                fault_env,
                spec,
                expected_task_ids=client_task_ids,
            )

            # Stop worker/reaper cleanly (recording exits for INV-5) before DB checks.
            fault_env.stop_service_recorded(
                spec.reaper_service,
                running_expectation=ExitExpectation.CLEAN_STOP,
                spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
            )
            fault_env.stop_service_recorded(
                spec.worker_service,
                running_expectation=ExitExpectation.CLEAN_STOP,
                spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
            )

            public_details = await _fetch_client_details_map(fault_env, spec, client_task_ids)
            violations = check_client_db_invariants(
                spec.direct_db_url,
                client_label=spec.client,
                expected_task_ids=client_task_ids,
                public_details_by_id=public_details,
            )
            client_violations.extend(violations)

            l2_dec = decide_l02_verdict(l2_obs)
            l3_dec = decide_l03_verdict(l3_obs)
            l5_dec = decide_l05_verdict(l5_obs)
            suites.append(
                L37ClientSuiteObservation(
                    client=spec.client,
                    l2=l2_obs,
                    l3=l3_obs,
                    l5=l5_obs,
                ),
            )
            client_metrics[spec.client] = {
                'checked_task_count': len(client_task_ids),
                'invariant_violations': violations,
                'verdicts': {
                    'l2': l2_dec.verdict.value,
                    'l3': l3_dec.verdict.value,
                    'l5': l5_dec.verdict.value,
                },
                'doc_limit_refs': {
                    'l2': l2_dec.doc_limit_ref,
                    'l3': l3_dec.doc_limit_ref,
                    'l5': l5_dec.doc_limit_ref,
                },
                'l2': l2_metrics,
                'l3': l3_metrics,
                'l5': l5_metrics,
            }
            client_summary_parts.append(
                f'{spec.client}: L2={l2_dec.verdict.value}, '
                f'L3={l3_dec.verdict.value}({l3_metrics["completed"]}/{l3_metrics["task_count"]},'
                f'unstarted_crashed={l3_metrics["unstarted_crashed_count"]}), '
                f'L5={l5_dec.verdict.value} '
                f'(tasks={len(client_task_ids)}, inv_violations={len(violations)})',
            )
    finally:
        for spec in specs:
            try:
                fault_env.docker.ensure_stopped(spec.client_service)
            except Exception:
                pass

    decision = decide_l37_verdict(L37Observation(suites=tuple(suites)))
    record = RowRecord(
        row='L37',
        fault=fault_label,
        invariant=invariant_label,
        clients='Rust, TypeScript',
        precondition=precondition_label,
        verdict=decision.verdict,
        calibrated=False,
        summary='; '.join(client_summary_parts),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics=client_metrics,
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=[],
        extra_violations=client_violations,
    )
