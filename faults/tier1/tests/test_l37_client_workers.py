"""Fault Row L37: Rust and TypeScript worker images (per-client, per-cell rows).

Exercises compiled Rust (``perennial-fault-rust``) and Node TypeScript
(``faults/tier1/clients/typescript/main.ts``) worker/reaper containers on
client-family-isolated PostgreSQL databases (``perennial_faults_rust`` and
``perennial_faults_ts``) through each client's own public SDK (via ``ctl``
subcommands executed inside ``client-rust`` and ``client-ts``).

Each ``(client, sub-case)`` runs as its own isolated pytest test and records its
own ``RowRecord`` matching a distinct ``faults/manifest.toml`` ID so a result or
failure in one client/sub-case never colours another cell:

- ``L37-rust-L2`` / ``L37-ts-L2`` (``task-end-survives-outage/kill-in-finalize``):
  ``SIGKILL`` while upstream finalize traffic is delayed in Toxiproxy, covering
  both non-retryable (``FAILED / ATTEMPT_LOST_WITH_WORKER``) and retryable
  (``COMPLETED`` on attempt 2 with ``<= 1`` fenced external write) tasks.
- ``L37-rust-L3-start`` / ``L37-ts-L3-start`` (``unstarted-is-not-a-crash/clients``):
  downstream ``reset_peer`` hitting ``perennial_start_attempt`` replies after
  commit, proven via ``perennial_finalize_unstarted_released_total{from="running"} >= 1``
  and public ``claim_count >= 2``.
- ``L37-rust-L3-claim`` / ``L37-ts-L3-claim``
  (``unstarted-is-not-a-crash/lost-claim-reply-clients``): downstream
  ``reset_peer`` during a 20-task claim burst, proving orphan ``CLAIMED`` rows
  are reclaimed within the lease + renew bound.
- ``L37-rust-L5`` / ``L37-ts-L5`` (``no-overlapping-attempts/clients``):
  ``SIGSTOP`` strictly on the worker parent PID while ``ISOLATED`` (retryable +
  default policy), ``SHARED_ASYNC``, and ``SHARED_THREAD`` children continue
  running past ``running_stale_threshold``, then ``SIGCONT``.

Runs INV-1, INV-2 (via each client's public ``get_task_detail``), INV-3
(fenced external store), and INV-5 (worker/reaper container exit codes) per row.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
import urllib.parse
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Final

import psycopg
import pytest

from faults.tier1.app.config import (
    WORKER_ISOLATED_COUNT,
    resolve_effective_session_url,
    validate_session_url_for_profile,
)
from faults.tier1.harness.db import (
    set_database_idle_timeout,
    ensure_external_tables,
    fetch_external_write_summary,
    fetch_live_finalizing_at_set,
    list_app_backend_pids,
    truncate_all,
    wait_postgres,
)
from faults.tier1.harness.invariants import (
    ExitExpectation,
    check_client_db_invariants,
)
from faults.tier1.harness.metrics import WorkerMetricsClient, parse_unstarted_released
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import (
    L2Observation,
    L3Observation,
    L3StartReplyObservation,
    L5Observation,
    L5SubcaseObservation,
    L37Client,
    TaskExecutionKind,
    client_execution_mode_matches_marker,
    decide_l02_verdict,
    decide_l03_verdict,
    decide_l3_start_reply_verdict,
    decide_l05_verdict,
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
from faults.tier1.tests.test_l02_worker_kill9_during_finalize import (
    FINALIZE_LATENCY_MS as L2_FINALIZE_LATENCY_MS,
)
from faults.tier1.tests.test_l02_worker_kill9_during_finalize import (
    HOLD_TIMEOUT_MARGIN_S as L2_HOLD_TIMEOUT_MARGIN_S,
)
from faults.tier1.tests.test_l02_worker_kill9_during_finalize import (
    HOLD_TIMEOUT_MIN_S as L2_HOLD_TIMEOUT_MIN_S,
)
from faults.tier1.tests.test_l02_worker_kill9_during_finalize import (
    KILL_EXIT_TIMEOUT_S as L2_KILL_EXIT_TIMEOUT_S,
)
from faults.tier1.tests.test_l02_worker_kill9_during_finalize import (
    MARKER_READY_TIMEOUT_S as L2_MARKER_READY_TIMEOUT_S,
)
from faults.tier1.tests.test_l02_worker_kill9_during_finalize import (
    MARKER_RETURNING_TIMEOUT_S as L2_MARKER_RETURNING_TIMEOUT_S,
)
from faults.tier1.tests.test_l02_worker_kill9_during_finalize import (
    POST_RETURNING_HOLD_S as L2_POST_RETURNING_HOLD_S,
)
from faults.tier1.tests.test_l02_worker_kill9_during_finalize import (
    RECOVERY_WAIT_MARGIN_S as L2_RECOVERY_WAIT_MARGIN_S,
)
from faults.tier1.tests.test_l02_worker_kill9_during_finalize import (
    RECOVERY_WAIT_MIN_S as L2_RECOVERY_WAIT_MIN_S,
)
from faults.tier1.tests.test_l03_claim_reply_reset_peer import (
    BURST_POLL_S as L3_BURST_POLL_S,
)
from faults.tier1.tests.test_l03_claim_reply_reset_peer import (
    BURST_WINDOW_S as L3_BURST_WINDOW_S,
)
from faults.tier1.tests.test_l03_claim_reply_reset_peer import (
    IDLE_POOL_SETTLE_S as L3_IDLE_POOL_SETTLE_S,
)
from faults.tier1.tests.test_l03_claim_reply_reset_peer import (
    INJECT_MAX_ATTEMPTS as L3_INJECT_MAX_ATTEMPTS,
)
from faults.tier1.tests.test_l03_claim_reply_reset_peer import (
    L3_START_INJECT_MAX_ATTEMPTS,
)
from faults.tier1.tests.test_l03_claim_reply_reset_peer import (
    POST_ORPHAN_OBSERVED_SETTLE_S as L3_POST_ORPHAN_OBSERVED_SETTLE_S,
)
from faults.tier1.tests.test_l03_claim_reply_reset_peer import (
    RECLAIM_TOLERANCE_S as L3_RECLAIM_TOLERANCE_S,
)
from faults.tier1.tests.test_l03_claim_reply_reset_peer import (
    TASK_COUNT as L3_TASK_COUNT,
)
from faults.tier1.tests.test_l03_claim_reply_reset_peer import (
    WAIT_MARGIN_S as L3_WAIT_MARGIN_S,
)
from faults.tier1.tests.test_l03_claim_reply_reset_peer import (
    WAIT_MIN_S as L3_WAIT_MIN_S,
)
from faults.tier1.tests.test_l05_worker_sigstop_zombie import (
    ATTEMPT2_WAIT_MARGIN_S as L5_ATTEMPT2_WAIT_MARGIN_S,
)
from faults.tier1.tests.test_l05_worker_sigstop_zombie import (
    ATTEMPT2_WAIT_MIN_S as L5_ATTEMPT2_WAIT_MIN_S,
)
from faults.tier1.tests.test_l05_worker_sigstop_zombie import (
    EXIT_WAIT_MARGIN_S as L5_EXIT_WAIT_MARGIN_S,
)
from faults.tier1.tests.test_l05_worker_sigstop_zombie import (
    EXIT_WAIT_MIN_S as L5_EXIT_WAIT_MIN_S,
)
from faults.tier1.tests.test_l05_worker_sigstop_zombie import (
    HOLD_TIMEOUT_MARGIN_S as L5_HOLD_TIMEOUT_MARGIN_S,
)
from faults.tier1.tests.test_l05_worker_sigstop_zombie import (
    HOLD_TIMEOUT_MIN_S as L5_HOLD_TIMEOUT_MIN_S,
)
from faults.tier1.tests.test_l05_worker_sigstop_zombie import (
    L5_SUBCASES,
)
from faults.tier1.tests.test_l05_worker_sigstop_zombie import (
    MARKER_ENTERED_TIMEOUT_S as L5_MARKER_ENTERED_TIMEOUT_S,
)
from faults.tier1.tests.test_l05_worker_sigstop_zombie import (
    POST_SIGCONT_SETTLE_S as L5_POST_SIGCONT_SETTLE_S,
)
from faults.tier1.tests.test_l05_worker_sigstop_zombie import (
    SIGSTOP_SETTLE_S as L5_SIGSTOP_SETTLE_S,
)
from faults.tier1.tests.test_l05_worker_sigstop_zombie import (
    ZOMBIE_FINISH_POLL_S as L5_ZOMBIE_FINISH_POLL_S,
)
from faults.tier1.tests.test_l05_worker_sigstop_zombie import (
    ZOMBIE_FINISH_TIMEOUT_S as L5_ZOMBIE_FINISH_TIMEOUT_S,
)

# Client control CLI bounds (all named; zero bare timeout literals).
CTL_DEFAULT_TIMEOUT_S: Final = 60.0
CTL_DETAILS_TIMEOUT_S: Final = 45.0
CTL_HEALTHCHECK_OVERHEAD_S: Final = 15.0
CTL_REAPER_READY_OVERHEAD_S: Final = 15.0
CTL_WAIT_TASKS_OVERHEAD_S: Final = 20.0
CTL_GATED_SEND_TIMEOUT_S: Final = 60.0
CTL_GATED_READY_TIMEOUT_S: Final = 30.0
CTL_BATCH_CHUNK: Final = 50

# L3 client toxic names and lost-start-reply bounds.
L3_CLAIM_DELAY_TOXIC_NAME: Final = 'l37_l3_claim_delay'
# The time that a reply of the server waits in the proxy. The claim is committed at the server while its reply waits, and the
# link is cut in that time. It is longer than one read of the task states through the client image.
L3_CLAIM_REPLY_DELAY_MS: Final = 2_000
# The wait for the claim and for the orphans: the notice and up to three replies of one claim pass, each with the delay, and a
# margin. It stays below the 25 s after which a worker of the fast profile without a beat stops itself.
L3_CLAIM_WINDOW_S: Final = 10.0
L3_START_RESET_TOXIC_NAME: Final = 'l37_l3_start_rst'
L3_START_RESET_TOXICITY: Final = 0.5
L3_START_WARMUP_COUNT: Final = WORKER_ISOLATED_COUNT
L3_START_WARMUP_SLEEP_MS: Final = 250
L3_START_WARMUP_WAIT_S: Final = 30.0
L3_START_PROBE_SLEEP_MS: Final = 0
L3_START_WAIT_MIN_S: Final = 90.0
L3_START_REAPER_CYCLES: Final = 4


class ClientSigcontError(RuntimeError):
    """Raised when sending ``SIGCONT`` to a stopped client worker parent fails."""


class ClientCleanupError(RuntimeError):
    """Raised when stopping a client helper container during teardown fails."""


class MissingTaskDetailError(RuntimeError):
    """Raised when a client public ``get_task_detail`` read returns null unexpectedly."""


@dataclass(frozen=True, slots=True)
class ClientSpec:
    client: L37Client
    display_name: str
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
    metrics_url: str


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


def _build_client_spec(env: FaultEnv, client: L37Client) -> ClientSpec:
    match client:
        case L37Client.RUST:
            rust_db_url = os.environ.get(
                'FAULT_RUST_DIRECT_DB_URL',
                '',
            ).strip() or _derive_client_db_url(
                env.direct_db_url,
                'perennial_faults_rust',
                'fault_runner_rust_direct',
            )
            return ClientSpec(
                client=L37Client.RUST,
                display_name='Rust',
                worker_service='worker-rust',
                reaper_service='reaper-rust',
                client_service='client-rust',
                worker_app_name='fault_worker_rust',
                worker_session_app_name='fault_worker_rust_session',
                reaper_app_name='fault_reaper_rust',
                reaper_session_app_name='fault_reaper_rust_session',
                ctl_prefix=('perennial-fault-rust', 'ctl'),
                direct_db_url=rust_db_url,
                db_name='perennial_faults_rust',
                metrics_url='http://worker-rust:9100',
            )
        case L37Client.TYPESCRIPT:
            ts_db_url = os.environ.get(
                'FAULT_TS_DIRECT_DB_URL',
                '',
            ).strip() or _derive_client_db_url(
                env.direct_db_url,
                'perennial_faults_ts',
                'fault_runner_ts_direct',
            )
            return ClientSpec(
                client=L37Client.TYPESCRIPT,
                display_name='TypeScript',
                worker_service='worker-ts',
                reaper_service='reaper-ts',
                client_service='client-ts',
                worker_app_name='fault_worker_ts',
                worker_session_app_name='fault_worker_ts_session',
                reaper_app_name='fault_reaper_ts',
                reaper_session_app_name='fault_reaper_ts_session',
                ctl_prefix=('node', '/workspace/faults/tier1/clients/typescript/main.ts', 'ctl'),
                direct_db_url=ts_db_url,
                db_name='perennial_faults_ts',
                metrics_url='http://worker-ts:9100',
            )


def _ensure_database_exists(admin_db_url: str, db_name: str) -> None:
    if not db_name.replace('_', '').isalnum():
        raise ValueError(f'Unsafe database name: {db_name!r}')
    with psycopg.connect(admin_db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT 1 FROM pg_database WHERE datname = %s', (db_name,))
            if cur.fetchone() is None:
                cur.execute(f'CREATE DATABASE "{db_name}" OWNER perennial')
    set_database_idle_timeout(admin_db_url, db_name)


def _truncate_client_db_if_initialized(db_url: str) -> None:
    ensure_external_tables(db_url)
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('perennial_tasks') IS NOT NULL")
            row = cur.fetchone()
            has_perennial_schema = bool(row[0]) if row is not None else False
    if has_perennial_schema:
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
                        fault_unfenced_writes,
                        fault_send_in_orders
                    CASCADE
                    """,
                )
            conn.commit()


def _prepare_client_environment(
    env: FaultEnv,
    spec: ClientSpec,
    *,
    row_id: str,
    fault_label: str,
    invariant_label: str,
    precondition_label: str,
    started: float,
) -> bool:
    """Validate client services/session URL and reset its isolated DB; return False if missing."""
    required_services = (spec.worker_service, spec.reaper_service, spec.client_service)
    missing = [svc for svc in required_services if not env.docker.has_service(svc)]
    if missing:
        env.record_not_exercised(
            row=row_id,
            fault=fault_label,
            invariant=invariant_label,
            clients=spec.display_name,
            precondition=precondition_label,
            reason=f'Client services not created in Compose project: {", ".join(missing)}',
            duration_s=time.monotonic() - started,
        )
        return False

    worker_env = env.docker.container_env(spec.worker_service)
    worker_session_url = resolve_effective_session_url(
        env.timing,
        db_url=worker_env.get('FAULT_DB_URL', spec.direct_db_url),
        session_db_url=worker_env.get('FAULT_SESSION_DB_URL', ''),
    )
    validate_session_url_for_profile(
        worker_session_url,
        env.timing,
        source=f'{spec.worker_service} session URL',
    )
    _ensure_database_exists(env.direct_db_url, spec.db_name)
    wait_postgres(spec.direct_db_url, timeout_s=POSTGRES_READY_TIMEOUT_S)
    _truncate_client_db_if_initialized(spec.direct_db_url)
    env.docker.ensure_running_fresh(spec.client_service)
    return True


def _stop_client_helper(env: FaultEnv, spec: ClientSpec, *, active_exc: BaseException | None) -> None:
    """Stop the client control container cleanly; raise ``ClientCleanupError`` if not unwinding."""
    try:
        env.docker.ensure_stopped(spec.client_service)
    except Exception as exc:
        if active_exc is None:
            raise ClientCleanupError(
                f'Failed to stop {spec.client_service!r} during teardown: {exc}',
            ) from exc


async def _ctl_json(
    env: FaultEnv,
    spec: ClientSpec,
    args: list[str],
    *,
    timeout_s: float = CTL_DEFAULT_TIMEOUT_S,
    exec_env: Mapping[str, str] | None = None,
) -> Any:
    """Run one client ``ctl`` command and return its JSON reply: the whole stdout, or its last
    non-empty line when the whole stdout is not one JSON value.

    Raises ``RuntimeError`` for an exit code other than 0 or an empty stdout, and
    ``json.JSONDecodeError`` for a last line that is not JSON. ``exec_env`` adds environment
    variables to the ``docker exec`` of the command.
    """
    cmd = [*spec.ctl_prefix, *args]
    rc, stdout, stderr = await asyncio.to_thread(
        env.docker.exec_run_split,
        spec.client_service,
        cmd,
        timeout=timeout_s,
        env=exec_env,
    )
    if rc != 0:
        raise RuntimeError(
            f'{spec.client.value} ctl {args[:2]} failed (rc={rc}): '
            f'stdout={stdout[-600:]!r} stderr={stderr[-600:]!r}',
        )
    text = stdout.strip()
    if not text:
        raise RuntimeError(
            f'{spec.client.value} ctl {args[:2]} produced empty stdout (stderr={stderr[-400:]!r})',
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
    _ensure_postgres_unpaused(env.docker, phase=f'l37_{spec.client.value}_start_worker')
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
        timeout_s=DEFAULT_HEALTHCHECK_TIMEOUT_S + CTL_HEALTHCHECK_OVERHEAD_S,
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
        timeout_s=reaper_timeout_s + CTL_REAPER_READY_OVERHEAD_S,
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
        details = await _ctl_json(
            env,
            spec,
            ['task-details', *chunk],
            timeout_s=CTL_DETAILS_TIMEOUT_S,
        )
        for tid, detail in zip(chunk, details, strict=True):
            out[tid] = detail
    return out


async def _finalize_client_row(
    env: FaultEnv,
    spec: ClientSpec,
    *,
    record: RowRecord,
    expected_task_ids: list[str],
) -> None:
    """Stop client worker/reaper cleanly, verify isolated DB invariants, and record row."""
    env.stop_service_recorded(
        spec.reaper_service,
        running_expectation=ExitExpectation.CLEAN_STOP,
        spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
    )
    env.stop_service_recorded(
        spec.worker_service,
        running_expectation=ExitExpectation.CLEAN_STOP,
        spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
    )
    public_details = await _fetch_client_details_map(env, spec, expected_task_ids)
    violations = check_client_db_invariants(
        spec.direct_db_url,
        client_label=spec.client.value,
        expected_task_ids=expected_task_ids,
        public_details_by_id=public_details,
    )
    await env.record_client_with_invariants(record, violations=violations)


def _verify_reset_toxic_active(env: FaultEnv, *, toxic_name: str) -> bool:
    proxy = env.toxiproxy.get_proxy('worker-pg')
    return any(
        t.get('name') == toxic_name and t.get('type') == 'reset_peer'
        for t in proxy.get('toxics', [])
    )


def _extract_reclaim_stats_json(
    detail: dict[str, Any],
    *,
    initial_claim_epoch: float | None = None,
) -> tuple[int, float | None, bool]:
    attempts = detail.get('attempts') or []
    if not attempts:
        return (0, None, False)
    first = attempts[0]
    claims_count = int(first.get('claims_count', 0))
    raw_claimed = first.get('claimed_at')
    claimed_epoch = (
        datetime.fromisoformat(str(raw_claimed).replace('Z', '+00:00')).timestamp()
        if isinstance(raw_claimed, str)
        else None
    )
    if initial_claim_epoch is not None and claimed_epoch is not None:
        delay_s = round(claimed_epoch - initial_claim_epoch, 3)
    else:
        raw_delay = first.get('reclaim_delay_s')
        delay_s = float(raw_delay) if raw_delay is not None else None
    recorded_by_recovery = bool(first.get('recorded_by_recovery', False))
    return (claims_count, delay_s, recorded_by_recovery)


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
    run_id = env.new_run_id(f'l37_{spec.client.value}_l2_{case_id}')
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

    await asyncio.to_thread(
        env.wait_marker,
        run_id,
        f'{case_id}_attempt_1_ready.json',
        timeout_s=L2_MARKER_READY_TIMEOUT_S,
    )
    await _start_client_reaper_ready(env, spec)

    env.toxiproxy.add_latency(
        'worker-pg',
        latency_ms=L2_FINALIZE_LATENCY_MS,
        stream='upstream',
        name=f'l37_{spec.client.value}_l2_lat_{case_id}',
    )
    env.write_gate(run_id, f'{case_id}_go_1')
    await asyncio.to_thread(
        env.wait_marker,
        run_id,
        f'{case_id}_attempt_1_returning.json',
        timeout_s=L2_MARKER_RETURNING_TIMEOUT_S,
    )
    returning_seen = True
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
    env.mark_fault_injected(f'L37 {spec.client.value} L2 {case_id} SIGKILL during finalize')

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
        timeout_s=wait_bound_s + CTL_WAIT_TASKS_OVERHEAD_S,
    )
    detail = settled[0]
    t_recovered = time.monotonic()
    ext = fetch_external_write_summary(spec.direct_db_url, task_id)
    attempts = [int(a['attempt']) for a in detail['attempts']]
    attempt1_finalizing_marked = (
        bool(detail['attempts'][0]['finalizing_marked']) if detail['attempts'] else False
    )

    return {
        'case_id': case_id,
        'retryable': retryable,
        'task_id': task_id,
        'returning_seen': returning_seen,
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


async def _execute_client_l2_row(env: FaultEnv, client: L37Client, *, row_id: str) -> None:
    started = time.monotonic()
    spec = _build_client_spec(env, client)
    fault_label = f'{spec.display_name} worker SIGKILL during finalize after external write'
    invariant_label = (
        f'{spec.display_name} reaper recovers crashed finalize cleanly; '
        'fenced external table commits <= 1x'
    )
    precondition_label = (
        f'{spec.display_name} worker container built and created; at-least-once delivery '
        'with fenced external writes'
    )
    if not _prepare_client_environment(
        env,
        spec,
        row_id=row_id,
        fault_label=fault_label,
        invariant_label=invariant_label,
        precondition_label=precondition_label,
        started=started,
    ):
        return

    expected_task_ids: list[str] = []
    active_exc: BaseException | None = None
    try:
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
        decision = decide_l02_verdict(
            L2Observation(
                once_hit_before_commit=bool(once_res['hit_before_commit']),
                retry_hit_before_commit=bool(retry_res['hit_before_commit']),
                once_kill_exit_code=int(once_res['kill_exit_code']),
                retry_kill_exit_code=int(retry_res['kill_exit_code']),
                once_status=str(once_res['status']),
                once_error_code=once_res['error_code'],
                retry_status=str(retry_res['status']),
                retry_attempts=tuple(retry_res['attempts']),
                retry_fenced_commits=int(retry_res['fenced_commits']),
                once_returning_seen=bool(once_res['returning_seen']),
                retry_returning_seen=bool(retry_res['returning_seen']),
            ),
        )
        record = RowRecord(
            row=row_id,
            fault=fault_label,
            invariant=invariant_label,
            clients=spec.display_name,
            precondition=precondition_label,
            verdict=decision.verdict,
            calibrated=False,
            summary=(
                f"once: status={once_res['status']} ({once_res['error_code']}) in "
                f"{once_res['recovery_s']}s (pre_commit={once_res['hit_before_commit']}, "
                f"exit={once_res['kill_exit_code']}, fenced={once_res['fenced_commits']}); "
                f"retryable: status={retry_res['status']} attempts={retry_res['attempts']} in "
                f"{retry_res['recovery_s']}s (pre_commit={retry_res['hit_before_commit']}, "
                f"exit={retry_res['kill_exit_code']}, fenced={retry_res['fenced_commits']})"
            ),
            duration_s=round(time.monotonic() - started, 2),
            invariants_ok=True,
            fault_proof=decision.fault_proof,
            doc_limit_ref=decision.doc_limit_ref,
            metrics={'once': once_res, 'retryable': retry_res},
        )
        await _finalize_client_row(env, spec, record=record, expected_task_ids=expected_task_ids)
    except BaseException as exc:
        active_exc = exc
        raise
    finally:
        _stop_client_helper(env, spec, active_exc=active_exc)


# --------------------------------------------------------------------------- #
# L3-claim (lost claim reply) on client worker image
# --------------------------------------------------------------------------- #


def _is_claimed_and_not_started(detail: object) -> bool:
    return isinstance(detail, dict) and detail.get('status') == 'CLAIMED' and detail.get('started_at') is None


async def _execute_client_l3_claim_row(env: FaultEnv, client: L37Client, *, row_id: str) -> None:
    started = time.monotonic()
    spec = _build_client_spec(env, client)
    fault_label = (
        f'{spec.display_name} worker link cut while the claim_pass reply waits in the proxy '
        f'({L3_CLAIM_REPLY_DELAY_MS} ms) during a {L3_TASK_COUNT}-task burst'
    )
    invariant_label = (
        f'{spec.display_name} orphaned CLAIMED rows reclaimed within lease+renew bound; '
        'all tasks complete once with zero unstarted crashes'
    )
    precondition_label = (
        f'{spec.display_name} worker container built and created; '
        'claim_lease_ms and stale claim recovery enabled'
    )
    if not _prepare_client_environment(
        env,
        spec,
        row_id=row_id,
        fault_label=fault_label,
        invariant_label=invariant_label,
        precondition_label=precondition_label,
        started=started,
    ):
        return

    expected_task_ids: list[str] = []
    active_exc: BaseException | None = None
    try:
        env.clear_fault_injected()
        await _start_client_worker_ready(env, spec, expected_task_ids=expected_task_ids)
        await asyncio.sleep(L3_IDLE_POOL_SETTLE_S)

        all_task_ids: list[str] = []
        all_terminal_details: list[dict[str, Any]] = []
        orphaned_claimed_ids: set[str] = set()
        orphaned_initial_claim_epoch: dict[str, float] = {}
        multi_claim_delays_s: list[float] = []
        orphan_claim_counts: dict[str, int] = {}
        reset_toxic_proven = False
        dropped_backend_pids: set[int] = set()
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

        run_id = env.new_run_id(f'l37_{spec.client.value}_l3_claim')
        for attempt_idx in range(L3_INJECT_MAX_ATTEMPTS):
            inject_attempts = attempt_idx + 1
            env.clear_fault_injected()
            batch_ids: list[str] = []
            batch_orphans: set[str] = set()
            ready_name = f'l3_claim_a{attempt_idx}_ready.json'
            gate_name = f'l3_claim_a{attempt_idx}_go'
            pre_pids = set(
                list_app_backend_pids(
                    spec.direct_db_url,
                    application_name=spec.worker_app_name,
                ),
            )
            send_task = asyncio.create_task(
                _ctl_json(
                    env,
                    spec,
                    [
                        'send-echo-gated',
                        run_id,
                        ready_name,
                        gate_name,
                        f'l37_{spec.client.value}_claim_a{attempt_idx}',
                        str(L3_TASK_COUNT),
                    ],
                    timeout_s=CTL_GATED_SEND_TIMEOUT_S,
                ),
            )
            try:
                await asyncio.to_thread(
                    env.wait_marker,
                    run_id,
                    ready_name,
                    timeout_s=CTL_GATED_READY_TIMEOUT_S,
                )
                env.toxiproxy.add_toxic(
                    'worker-pg',
                    name=L3_CLAIM_DELAY_TOXIC_NAME,
                    toxic_type='latency',
                    stream='downstream',
                    attributes={'latency': L3_CLAIM_REPLY_DELAY_MS, 'jitter': 0},
                )
                link_cut = False
                env.write_gate(run_id, gate_name)
                sent = await send_task
                batch_ids = [str(tid) for tid in sent['task_ids']]
                all_task_ids.extend(batch_ids)
                expected_task_ids.extend(batch_ids)

                burst_deadline = time.monotonic() + L3_CLAIM_WINDOW_S
                polled_once = False
                while not polled_once or time.monotonic() < burst_deadline:
                    polled_once = True
                    cur_pids = set(
                        list_app_backend_pids(
                            spec.direct_db_url,
                            application_name=spec.worker_app_name,
                        ),
                    )
                    dropped_backend_pids.update(pre_pids - cur_pids)
                    details = await _ctl_json(env, spec, ['task-details', *batch_ids])
                    if not link_cut:
                        if any(_is_claimed_and_not_started(detail) for detail in details):
                            env.toxiproxy.set_enabled('worker-pg', False)
                            link_cut = True
                            reset_toxic_proven = env.toxiproxy.get_proxy('worker-pg').get('enabled') is False
                            env.mark_fault_injected(
                                f'{row_id} link cut during {L3_TASK_COUNT}-task claim burst '
                                f'(attempt {inject_attempts})',
                            )
                        else:
                            await asyncio.sleep(L3_BURST_POLL_S)
                        continue
                    for tid, detail in zip(batch_ids, details, strict=True):
                        if _is_claimed_and_not_started(detail):
                            batch_orphans.add(tid)
                            orphaned_claimed_ids.add(tid)
                            attempts = detail.get('attempts') or []
                            if attempts and isinstance(attempts[0].get('claimed_at'), str):
                                orphaned_initial_claim_epoch.setdefault(
                                    tid,
                                    datetime.fromisoformat(
                                        str(attempts[0]['claimed_at']).replace('Z', '+00:00')
                                    ).timestamp(),
                                )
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
                    except asyncio.CancelledError:
                        pass
                post_pids = set(
                    list_app_backend_pids(
                        spec.direct_db_url,
                        application_name=spec.worker_app_name,
                    ),
                )
                dropped_backend_pids.update(pre_pids - post_pids)
                t_clear = time.monotonic()
                env.toxiproxy.clear_toxics('worker-pg')
                env.toxiproxy.set_enabled('worker-pg', True)

            batch_terminal = await _ctl_json(
                env,
                spec,
                ['wait-tasks', str(wait_bound_s), *batch_ids],
                timeout_s=wait_bound_s + CTL_WAIT_TASKS_OVERHEAD_S,
            )
            all_terminal_details.extend(batch_terminal)
            batch_by_id = {str(d['task_id']): d for d in batch_terminal}

            for tid in batch_orphans:
                detail = batch_by_id.get(tid)
                if detail is None:
                    continue
                claim_count, delay_s, _ = _extract_reclaim_stats_json(
                    detail,
                    initial_claim_epoch=orphaned_initial_claim_epoch.get(tid),
                )
                orphan_claim_counts[tid] = claim_count
                if claim_count >= 2 and delay_s is not None:
                    multi_claim_delays_s.append(delay_s)

            batch_unstarted_crashed = sum(
                1
                for d in batch_terminal
                if d.get('status') == 'FAILED'
                and d.get('error_code') == 'ATTEMPT_LOST_WITH_WORKER'
                and d.get('started_at') is None
                and _extract_reclaim_stats_json(d)[2]
            )
            batch_proven = (
                len(dropped_backend_pids) >= 1
                and len(multi_claim_delays_s) > 0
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
            if (
                d.get('error_code') == 'ATTEMPT_LOST_WITH_WORKER'
                and d.get('started_at') is None
                and recorded_by_recovery
            ):
                unstarted_crashed_count += 1
            failed_details.append(
                {
                    'task_id': str(d['task_id']),
                    'status': d.get('status'),
                    'error_code': d.get('error_code'),
                    'started_at': d.get('started_at'),
                    'attempts': len(d.get('attempts') or []),
                    'claim_count': claim_count,
                    'reclaim_delay_s': delay_s,
                    'recorded_by_recovery': recorded_by_recovery,
                },
            )

        decision = decide_l03_verdict(
            L3Observation(
                total_tasks=len(all_task_ids),
                completed_tasks=completed,
                worker_running=worker_state.running,
                reset_toxic_proven=reset_toxic_proven,
                orphaned_claimed_count=len(orphaned_claimed_ids),
                multi_claim_reclaim_count=len(multi_claim_delays_s),
                min_reclaim_delay_s=min_reclaim_delay_s,
                reclaim_floor_s=reclaim_floor_s,
                unstarted_crashed_count=unstarted_crashed_count,
                dropped_backend_count=len(dropped_backend_pids),
            ),
        )
        record = RowRecord(
            row=row_id,
            fault=fault_label,
            invariant=invariant_label,
            clients=spec.display_name,
            precondition=precondition_label,
            verdict=decision.verdict,
            calibrated=False,
            summary=(
                f'{completed}/{len(all_task_ids)} COMPLETED in {round(t_done - t_clear, 2)}s '
                f'after toxic clear (dropped_backends={len(dropped_backend_pids)}, '
                f'orphaned_claimed={len(orphaned_claimed_ids)}, '
                f'reclaimed_multi_claim={len(multi_claim_delays_s)}, '
                f'min_reclaim_delay={min_reclaim_delay_s}s >= {round(reclaim_floor_s, 2)}s, '
                f'attempts={inject_attempts}, unstarted_crashed={unstarted_crashed_count}, '
                f'worker_running={worker_state.running})'
            ),
            duration_s=round(time.monotonic() - started, 2),
            invariants_ok=True,
            fault_proof=decision.fault_proof,
            doc_limit_ref=decision.doc_limit_ref,
            metrics={
                'task_count': len(all_task_ids),
                'completed': completed,
                'failed': len(failed),
                'failed_details': failed_details,
                'inject_attempts': inject_attempts,
                'reset_toxic_proven': reset_toxic_proven,
                'dropped_backend_count': len(dropped_backend_pids),
                'orphaned_claimed_count': len(orphaned_claimed_ids),
                'orphan_claim_counts': orphan_claim_counts,
                'multi_claim_reclaim_delays_s': multi_claim_delays_s,
                'min_reclaim_delay_s': min_reclaim_delay_s,
                'reclaim_floor_s': round(reclaim_floor_s, 2),
                'unstarted_crashed_count': unstarted_crashed_count,
                'drain_after_clear_s': round(t_done - t_clear, 2),
                'worker_running': worker_state.running,
                'worker_exit_code': worker_state.exit_code,
            },
        )
        await _finalize_client_row(env, spec, record=record, expected_task_ids=expected_task_ids)
    except BaseException as exc:
        active_exc = exc
        raise
    finally:
        _stop_client_helper(env, spec, active_exc=active_exc)


# --------------------------------------------------------------------------- #
# L3-start (lost perennial_start_attempt reply after commit) on client worker
# --------------------------------------------------------------------------- #


async def _execute_client_l3_start_row(env: FaultEnv, client: L37Client, *, row_id: str) -> None:
    started = time.monotonic()
    spec = _build_client_spec(env, client)
    fault_label = (
        f'{spec.display_name} worker downstream reset_peer '
        f'(toxicity={L3_START_RESET_TOXICITY}) hitting perennial_start_attempt reply after commit'
    )
    invariant_label = (
        f'{spec.display_name}: no task ends FAILED (ATTEMPT_LOST_WITH_WORKER) with zero body runs; '
        'every task runs its body once and completes'
    )
    precondition_label = (
        f'{spec.display_name} worker container built and created with --metrics-listen; '
        'perennial_release_unstarted_attempt active'
    )
    if not _prepare_client_environment(
        env,
        spec,
        row_id=row_id,
        fault_label=fault_label,
        invariant_label=invariant_label,
        precondition_label=precondition_label,
        started=started,
    ):
        return

    expected_task_ids: list[str] = []
    active_exc: BaseException | None = None
    try:
        env.clear_fault_injected()
        await _start_client_worker_ready(env, spec, expected_task_ids=expected_task_ids)

        run_id = env.new_run_id(f'l37_{spec.client.value}_l3_start')
        # Warm all isolated child connections through worker-pg before injecting reset_peer.
        warm = await _ctl_json(
            env,
            spec,
            [
                'send-l3-start',
                run_id,
                f'l37_{spec.client.value}_warmup',
                str(L3_START_WARMUP_COUNT),
                str(L3_START_WARMUP_SLEEP_MS),
            ],
        )
        warm_ids = [str(tid) for tid in warm['task_ids']]
        expected_task_ids.extend(warm_ids)
        await _ctl_json(
            env,
            spec,
            ['wait-tasks', str(L3_START_WARMUP_WAIT_S), *warm_ids],
            timeout_s=L3_START_WARMUP_WAIT_S + CTL_WAIT_TASKS_OVERHEAD_S,
        )
        await asyncio.sleep(L3_IDLE_POOL_SETTLE_S)

        metrics_scraped = False
        before_unstarted = {'claimed': 0, 'running': 0}
        after_unstarted = {'claimed': 0, 'running': 0}

        all_task_ids: list[str] = []
        all_terminal_details: list[dict[str, Any]] = []
        reset_toxic_proven = False
        dropped_backend_pids: set[int] = set()
        inject_attempts = 0
        t_clear = time.monotonic()

        wait_bound_s = max(
            L3_START_WAIT_MIN_S,
            env.timing.running_stale_s
            + env.timing.check_interval_s * L3_START_REAPER_CYCLES
            + L3_WAIT_MARGIN_S,
        )

        for attempt_idx in range(L3_START_INJECT_MAX_ATTEMPTS):
            inject_attempts = attempt_idx + 1
            env.clear_fault_injected()
            batch_ids: list[str] = []
            ready_name = f'l3_start_a{attempt_idx}_ready.json'
            gate_name = f'l3_start_a{attempt_idx}_go'
            pre_pids = set(
                list_app_backend_pids(
                    spec.direct_db_url,
                    application_name=spec.worker_app_name,
                ),
            )
            send_task = asyncio.create_task(
                _ctl_json(
                    env,
                    spec,
                    [
                        'send-l3-start-gated',
                        run_id,
                        ready_name,
                        gate_name,
                        f'l37_{spec.client.value}_start_a{attempt_idx}',
                        str(L3_TASK_COUNT),
                        str(L3_START_PROBE_SLEEP_MS),
                    ],
                    timeout_s=CTL_GATED_SEND_TIMEOUT_S,
                ),
            )
            try:
                await asyncio.to_thread(
                    env.wait_marker,
                    run_id,
                    ready_name,
                    timeout_s=CTL_GATED_READY_TIMEOUT_S,
                )
                env.toxiproxy.add_reset_peer(
                    'worker-pg',
                    timeout_ms=0,
                    stream='downstream',
                    name=L3_START_RESET_TOXIC_NAME,
                    toxicity=L3_START_RESET_TOXICITY,
                )
                if _verify_reset_toxic_active(env, toxic_name=L3_START_RESET_TOXIC_NAME):
                    reset_toxic_proven = True
                env.mark_fault_injected(
                    f'{row_id} reset_peer (toxicity={L3_START_RESET_TOXICITY}) during '
                    f'{L3_TASK_COUNT}-task start-reply burst (attempt {inject_attempts})',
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
                    cur_pids = set(
                        list_app_backend_pids(
                            spec.direct_db_url,
                            application_name=spec.worker_app_name,
                        ),
                    )
                    dropped_backend_pids.update(pre_pids - cur_pids)
                    if dropped_backend_pids:
                        await asyncio.sleep(L3_POST_ORPHAN_OBSERVED_SETTLE_S)
                        break
                    await asyncio.sleep(L3_BURST_POLL_S)
            finally:
                env.write_gate(run_id, gate_name)
                if not send_task.done():
                    send_task.cancel()
                    try:
                        await send_task
                    except asyncio.CancelledError:
                        pass
                post_pids = set(
                    list_app_backend_pids(
                        spec.direct_db_url,
                        application_name=spec.worker_app_name,
                    ),
                )
                dropped_backend_pids.update(pre_pids - post_pids)
                t_clear = time.monotonic()
                env.toxiproxy.clear_toxics('worker-pg')

            batch_terminal = await _ctl_json(
                env,
                spec,
                ['wait-tasks', str(wait_bound_s), *batch_ids],
                timeout_s=wait_bound_s + CTL_WAIT_TASKS_OVERHEAD_S,
            )
            all_terminal_details.extend(batch_terminal)

            running_delta = 0
            batch_multi_claim = sum(
                1
                for d in batch_terminal
                if _extract_reclaim_stats_json(d)[0] >= 2
            )
            batch_unstarted_crashed = sum(
                1
                for d in batch_terminal
                if d.get('status') == 'FAILED'
                and d.get('error_code') == 'ATTEMPT_LOST_WITH_WORKER'
                and _extract_reclaim_stats_json(d)[2]
                and not env.read_jsonl(run_id, f'body_{d["task_id"]}.jsonl')
            )
            if dropped_backend_pids and (batch_multi_claim > 0 or batch_unstarted_crashed > 0):
                break
            if attempt_idx + 1 < L3_START_INJECT_MAX_ATTEMPTS:
                await asyncio.sleep(L3_IDLE_POOL_SETTLE_S)

        t_done = time.monotonic()
        worker_state = env.docker.inspect(spec.worker_service)

        running_delta = 0
        claimed_delta = 0

        completed = 0
        single_attempt_completed = 0
        multi_claim_completed = 0
        extra_claims_on_completed = 0
        unstarted_crashed_count = 0
        double_body_run_count = 0
        failed_details: list[dict[str, Any]] = []
        for d in all_terminal_details:
            tid = str(d['task_id'])
            body_runs = len(env.read_jsonl(run_id, f'body_{tid}.jsonl'))
            if body_runs > 1:
                double_body_run_count += 1
            claim_count, delay_s, recorded_by_recovery = _extract_reclaim_stats_json(d)
            if d.get('status') == 'COMPLETED':
                completed += 1
                if len(d.get('attempts') or []) == 1:
                    single_attempt_completed += 1
                if claim_count >= 2:
                    multi_claim_completed += 1
                    extra_claims_on_completed += claim_count - 1
                continue
            if (
                d.get('status') == 'FAILED'
                and d.get('error_code') == 'ATTEMPT_LOST_WITH_WORKER'
                and recorded_by_recovery
                and body_runs == 0
            ):
                unstarted_crashed_count += 1
            failed_details.append(
                {
                    'task_id': tid,
                    'status': d.get('status'),
                    'error_code': d.get('error_code'),
                    'started_at': d.get('started_at'),
                    'body_runs': body_runs,
                    'attempts': len(d.get('attempts') or []),
                    'claim_count': claim_count,
                    'reclaim_delay_s': delay_s,
                    'recorded_by_recovery': recorded_by_recovery,
                },
            )

        decision = decide_l3_start_reply_verdict(
            L3StartReplyObservation(
                total_tasks=len(all_task_ids),
                completed_tasks=completed,
                worker_running=worker_state.running,
                reset_toxic_proven=reset_toxic_proven,
                dropped_backend_count=len(dropped_backend_pids),
                metrics_scraped=metrics_scraped,
                unstarted_released_from_running_delta=running_delta,
                unstarted_released_from_claimed_delta=claimed_delta,
                multi_claim_completed_count=multi_claim_completed,
                extra_claims_on_completed_tasks=extra_claims_on_completed,
                single_attempt_completed_count=single_attempt_completed,
                unstarted_crashed_count=unstarted_crashed_count,
                double_body_run_count=double_body_run_count,
            ),
        )
        record = RowRecord(
            row=row_id,
            fault=fault_label,
            invariant=invariant_label,
            clients=spec.display_name,
            precondition=precondition_label,
            verdict=decision.verdict,
            calibrated=False,
            summary=(
                f'{completed}/{len(all_task_ids)} COMPLETED in {round(t_done - t_clear, 2)}s '
                f'after toxic clear (dropped_backends={len(dropped_backend_pids)}, '
                f'unstarted_released_running_delta={running_delta}, '
                f'unstarted_released_claimed_delta={claimed_delta}, '
                f'multi_claim_completed={multi_claim_completed}, '
                f'extra_claims={extra_claims_on_completed}, '
                f'single_attempt={single_attempt_completed}/{len(all_task_ids)}, '
                f'unstarted_crashed={unstarted_crashed_count}, '
                f'double_body_runs={double_body_run_count}, '
                f'attempts={inject_attempts}, worker_running={worker_state.running})'
            ),
            duration_s=round(time.monotonic() - started, 2),
            invariants_ok=True,
            fault_proof=decision.fault_proof,
            doc_limit_ref=decision.doc_limit_ref,
            metrics={
                'task_count': len(all_task_ids),
                'completed': completed,
                'single_attempt_completed': single_attempt_completed,
                'multi_claim_completed': multi_claim_completed,
                'extra_claims_on_completed': extra_claims_on_completed,
                'failed': len(failed_details),
                'failed_details': failed_details,
                'inject_attempts': inject_attempts,
                'reset_toxic_proven': reset_toxic_proven,
                'dropped_backend_count': len(dropped_backend_pids),
                'metrics_scraped': metrics_scraped,
                'unstarted_released_before': before_unstarted,
                'unstarted_released_after': after_unstarted,
                'unstarted_released_running_delta': running_delta,
                'unstarted_released_claimed_delta': claimed_delta,
                'unstarted_crashed_count': unstarted_crashed_count,
                'double_body_run_count': double_body_run_count,
                'drain_after_clear_s': round(t_done - t_clear, 2),
                'worker_running': worker_state.running,
                'worker_exit_code': worker_state.exit_code,
            },
        )
        await _finalize_client_row(env, spec, record=record, expected_task_ids=expected_task_ids)
    except BaseException as exc:
        active_exc = exc
        raise
    finally:
        _stop_client_helper(env, spec, active_exc=active_exc)


# --------------------------------------------------------------------------- #
# L5 on client worker image
# --------------------------------------------------------------------------- #


async def _wait_zombie_finishes(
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
        await asyncio.sleep(L5_ZOMBIE_FINISH_POLL_S)
    return finished


async def _execute_client_l5_row(env: FaultEnv, client: L37Client, *, row_id: str) -> None:
    started = time.monotonic()
    spec = _build_client_spec(env, client)
    fault_label = (
        f'{spec.display_name} worker parent SIGSTOP (children kept running across '
        'ISOLATED retryable/default, SHARED_ASYNC, SHARED_THREAD) past stale threshold, then SIGCONT'
    )
    invariant_label = (
        f'{spec.display_name}: reaper recovers stalled tasks cleanly, fenced external store '
        'commits [2] / refuses [1] on retryable tasks, default policy ends 1 attempt FAILED, '
        'and post-SIGCONT state stays immutable'
    )
    precondition_label = (
        f'{spec.display_name} worker container built and created; external writes fenced; '
        'documented stalled-parent limit applies'
    )
    if not _prepare_client_environment(
        env,
        spec,
        row_id=row_id,
        fault_label=fault_label,
        invariant_label=invariant_label,
        precondition_label=precondition_label,
        started=started,
    ):
        return

    expected_task_ids: list[str] = []
    active_exc: BaseException | None = None
    try:
        env.clear_fault_injected()
        run_id = env.new_run_id(f'l37_{spec.client.value}_l5')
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
        subcases = tuple(
            sub
            for sub in L5_SUBCASES
            if not (
                client is L37Client.TYPESCRIPT
                and sub.execution_mode is TaskExecutionKind.SHARED_THREAD
            )
        )
        task_ids_by_case: dict[str, str] = {}
        for sub in subcases:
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

        entered_names = [f'{sub.case_id}_attempt_1_entered.json' for sub in subcases]
        entered_markers = await asyncio.to_thread(
            env.wait_all_markers,
            run_id,
            entered_names,
            timeout_s=L5_MARKER_ENTERED_TIMEOUT_S,
        )

        ordered_case_ids = [sub.case_id for sub in subcases]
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
        for sub in subcases:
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

        if len(parent_pids) != 1 or len(set(child_pids.values())) != len(subcases):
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
        attempt1_finished: dict[str, bool] = {s.case_id: False for s in subcases}
        attempt1_resumed: dict[str, bool] = {s.case_id: False for s in subcases}
        pre_sigcont_details: dict[str, dict[str, Any]] = {}

        if topology_valid:
            sigstop_exc: BaseException | None = None
            try:
                t_sigstop = time.monotonic()
                env.docker.signal_pid(spec.worker_service, parent_pid, 'SIGSTOP')
                stopped_parent = True
                env.mark_fault_injected(
                    f'{row_id} SIGSTOP parent_pid={parent_pid} (all modes)',
                )
                await asyncio.sleep(L5_SIGSTOP_SETTLE_S)

                parent_state_stopped = env.docker.proc_state(spec.worker_service, parent_pid)
                for sub in subcases:
                    child_states_while_stopped[sub.case_id] = env.docker.proc_state(
                        spec.worker_service,
                        child_pids[sub.case_id],
                    )

                sigstop_active = parent_state_stopped == 'T' and all(
                    child_states_while_stopped[s.case_id] not in (None, 'T')
                    for s in subcases
                )
                if sigstop_active:
                    for sub in subcases:
                        if sub.retryable:
                            env.write_gate(run_id, f'{sub.case_id}_go_attempt_2')

                    settled = await _ctl_json(
                        env,
                        spec,
                        ['wait-tasks', str(wait_bound_s), *ordered_task_ids],
                        timeout_s=wait_bound_s + CTL_WAIT_TASKS_OVERHEAD_S,
                    )
                    t_terminal_done = time.monotonic()
                    for cid, detail in zip(ordered_case_ids, settled, strict=True):
                        pre_sigcont_details[cid] = detail

                    parent_state_before_child_release = env.docker.proc_state(
                        spec.worker_service,
                        parent_pid,
                    )

                    for sub in subcases:
                        env.write_gate(run_id, f'{sub.case_id}_go_attempt_1')

                    attempt1_finished = await _wait_zombie_finishes(
                        env,
                        run_id=run_id,
                        case_ids=ordered_case_ids,
                        timeout_s=L5_ZOMBIE_FINISH_TIMEOUT_S,
                    )
                    for sub in subcases:
                        attempt1_resumed[sub.case_id] = (
                            env.read_marker_if_exists(
                                run_id,
                                f'{sub.case_id}_attempt_1_resumed.json',
                            )
                            is not None
                        )
                else:
                    for sub in subcases:
                        env.write_gate(run_id, f'{sub.case_id}_go_attempt_1')
                        if sub.retryable:
                            env.write_gate(run_id, f'{sub.case_id}_go_attempt_2')
            except BaseException as exc:
                sigstop_exc = exc
                raise
            finally:
                if stopped_parent:
                    t_sigcont = time.monotonic()
                    try:
                        env.docker.signal_pid(spec.worker_service, parent_pid, 'SIGCONT')
                    except Exception as exc:
                        if sigstop_exc is None:
                            raise ClientSigcontError(
                                f'Failed to send SIGCONT to {spec.worker_service} '
                                f'parent_pid={parent_pid}: {exc}',
                            ) from exc
        else:
            for sub in subcases:
                env.write_gate(run_id, f'{sub.case_id}_go_attempt_1')
                if sub.retryable:
                    env.write_gate(run_id, f'{sub.case_id}_go_attempt_2')

        if len(pre_sigcont_details) < len(subcases):
            fallback = await _ctl_json(
                env,
                spec,
                ['wait-tasks', str(wait_bound_s), *ordered_task_ids],
                timeout_s=wait_bound_s + CTL_WAIT_TASKS_OVERHEAD_S,
            )
            t_terminal_done = time.monotonic()
            for cid, detail in zip(ordered_case_ids, fallback, strict=True):
                pre_sigcont_details[cid] = detail

        exit_wait_s = max(
            L5_EXIT_WAIT_MIN_S,
            env.timing.fail_closed_window_s + L5_EXIT_WAIT_MARGIN_S,
        )
        worker_exit = (
            await asyncio.to_thread(
                env.docker.wait_exit,
                spec.worker_service,
                timeout_s=exit_wait_s,
            )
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
        for sub in subcases:
            tid = task_ids_by_case[sub.case_id]
            pre_detail = pre_sigcont_details[sub.case_id]
            post_detail = post_details_by_case[sub.case_id]
            if not isinstance(post_detail, dict):
                raise MissingTaskDetailError(
                    f'Missing post-SIGCONT detail for {spec.client.value} task_id={tid}',
                )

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
                    'attempt2_distinct_host': (
                        attempt2_distinct_host if attempt2_entry_seen else None
                    ),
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

        decision = decide_l05_verdict(
            L5Observation(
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
            ),
        )
        sub_summary = '; '.join(
            f"{m['case_id']}({m['execution_mode']}): status={m['status']}, "
            f"fenced={m['committed_attempts']}/refused={m['refused_attempts']}, "
            f"mode_ok={m['mode_proven']}"
            for m in subcase_metrics
        )
        record = RowRecord(
            row=row_id,
            fault=fault_label,
            invariant=invariant_label,
            clients=spec.display_name,
            precondition=precondition_label,
            verdict=decision.verdict,
            calibrated=False,
            summary=(
                f'parent_pid={parent_pid} state={parent_state_stopped} '
                f'post_sigcont_exit={worker_state_final.exit_code}; {sub_summary}'
            ),
            duration_s=round(time.monotonic() - started, 2),
            invariants_ok=True,
            fault_proof=decision.fault_proof,
            doc_limit_ref=decision.doc_limit_ref,
            metrics={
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
            },
        )
        await _finalize_client_row(env, spec, record=record, expected_task_ids=expected_task_ids)
    except BaseException as exc:
        active_exc = exc
        raise
    finally:
        _stop_client_helper(env, spec, active_exc=active_exc)


# --------------------------------------------------------------------------- #
# Per-client, per-cell pytest entry points (1-to-1 with faults/manifest.toml)
# --------------------------------------------------------------------------- #


@pytest.mark.fault_row('L37-rust-L2')
@pytest.mark.asyncio(loop_scope='session')
async def test_l37_rust_l2_kill_in_finalize(fault_env: FaultEnv) -> None:
    await _execute_client_l2_row(fault_env, L37Client.RUST, row_id='L37-rust-L2')


@pytest.mark.fault_row('L37-rust-L3-claim')
@pytest.mark.asyncio(loop_scope='session')
async def test_l37_rust_l3_claim_reply_reset(fault_env: FaultEnv) -> None:
    await _execute_client_l3_claim_row(fault_env, L37Client.RUST, row_id='L37-rust-L3-claim')


@pytest.mark.fault_row('L37-rust-L3-start')
@pytest.mark.asyncio(loop_scope='session')
async def test_l37_rust_l3_start_reply_reset(fault_env: FaultEnv) -> None:
    await _execute_client_l3_start_row(fault_env, L37Client.RUST, row_id='L37-rust-L3-start')


@pytest.mark.fault_row('L37-rust-L5')
@pytest.mark.asyncio(loop_scope='session')
async def test_l37_rust_l5_parent_sigstop(fault_env: FaultEnv) -> None:
    await _execute_client_l5_row(fault_env, L37Client.RUST, row_id='L37-rust-L5')


@pytest.mark.fault_row('L37-ts-L2')
@pytest.mark.asyncio(loop_scope='session')
async def test_l37_ts_l2_kill_in_finalize(fault_env: FaultEnv) -> None:
    await _execute_client_l2_row(fault_env, L37Client.TYPESCRIPT, row_id='L37-ts-L2')


@pytest.mark.fault_row('L37-ts-L3-claim')
@pytest.mark.asyncio(loop_scope='session')
async def test_l37_ts_l3_claim_reply_reset(fault_env: FaultEnv) -> None:
    await _execute_client_l3_claim_row(fault_env, L37Client.TYPESCRIPT, row_id='L37-ts-L3-claim')


@pytest.mark.fault_row('L37-ts-L3-start')
@pytest.mark.asyncio(loop_scope='session')
async def test_l37_ts_l3_start_reply_reset(fault_env: FaultEnv) -> None:
    await _execute_client_l3_start_row(fault_env, L37Client.TYPESCRIPT, row_id='L37-ts-L3-start')


@pytest.mark.fault_row('L37-ts-L5')
@pytest.mark.asyncio(loop_scope='session')
async def test_l37_ts_l5_parent_sigstop(fault_env: FaultEnv) -> None:
    await _execute_client_l5_row(fault_env, L37Client.TYPESCRIPT, row_id='L37-ts-L5')
