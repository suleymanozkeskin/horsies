"""Tier 2 Fault Row L49: synchronous failover under load through PgBouncer (4 workers x 16 seats).

Covers four independent sub-case rows under ``task-end-survives-outage/failover-under-load``:
1. ``L49-bytes-fill`` (variant a): 4 MiB (fast) / 32 MiB (default) results; bytes fill first;
   claim gate closes at 8 held ends per worker; parent RSS <= M + 16*256 KiB + FlusherBound*8 MiB;
   child RSS slope <= 1 MiB/end; fused batches <= 64 rows and <= 8 MiB (except 1-row);
   RECONNECT_RAMP (5 s) <= 2 concurrent flushers per worker; PgBouncer SHOW POOLS maxwait < I;
   queue_full == 0; each held result stored once and held count returns to 0 within span.
2. ``L49-count-fill`` (variant b): 64 KiB results; count fills first (16 held ends per worker);
   same RSS, batch cap, RECONNECT_RAMP, PgBouncer maxwait, queue_full, and durability assertions.
3. ``L49-above-budget`` (variant c): 40 MiB (fast) / 300 MiB (default) results (> M) with all 64
   seats busy (1 oversized + 15 small per worker); proves unheld_ends_total matches exact count,
   single-send failure emits AttemptRecordEndWriteSpanEnded, and reaper recovers WORKER_CRASHED.
4. ``L49-past-span`` (repeat of a past span): PgBouncer upstream cut past held_span_s (32 s fast /
   102 s default) while session liveness fails over cleanly; proves all 32 held ends emit
   AttemptRecordEndWriteSpanEnded, horsies_finalize_span_ended_total matches, held_ends -> 0,
   workers stay alive with 0 restarts, and reaper recovers WORKER_CRASHED.
"""

from __future__ import annotations

import asyncio
import http.client
import json
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Final
from uuid import UUID

import psycopg
import pytest

from horsies import Execution, Horsies, Ok, Result, Succeeded, TaskError, TaskRuntime, is_ok

from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.metrics import WorkerMetricsClient
from faults.tier1.harness.public_api import (
    MonitoringReadError,
    wait_task_detail,
    wait_worker_state_published,
)
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import attempt_recorded_by_kind
from faults.tier2.app.l49_worker_instance import (
    EVENTS_DIR_NAME,
    L49_SEATS_PER_WORKER,
    L49_SPAN_ENDED_EVENTS_FILE,
    build_l49_worker_app,
)
from faults.tier2.harness.replication import (
    REQUIRED_SYNC_STANDBY_NAMES,
    SYNC_STANDBY_APP_NAME,
    fetch_node_role_and_timeline,
    fetch_sync_replication_snapshot,
    is_synchronous_primary_ready,
    promote_standby,
)
from faults.tier2.harness.verdicts import (
    L49_BYTES_VARIANT_ENDS_PER_WORKER,
    L49_WORKER_COUNT,
    L49AboveBudgetObservation,
    L49PastSpanObservation,
    L49ShortFailoverObservation,
    L49WorkerSummary,
    decide_l49_above_budget_verdict,
    decide_l49_past_span_verdict,
    decide_l49_short_failover_verdict,
    derive_l49_bounds,
    is_primary_fence_intact,
)
from faults.tier2.harness.wire_tap import (
    L49WorkerMetricsSnapshot,
    WireTapClient,
    audit_fused_write_events,
    compute_ols_slope,
    fetch_pgbouncer_maxwait_s,
    parse_l49_worker_metrics,
)
from faults.tier2.tests.conftest import (
    CLEANUP_OPERATIONAL_ERRORS,
    READY_CLOCK_SKEW_S,
    STANDBY_UPSTREAM,
    Tier2FaultEnv,
    _write_atomic_marker,
)

L49_WORKER_SERVICES: Final[tuple[str, ...]] = (
    'worker-l49-1',
    'worker-l49-2',
    'worker-l49-3',
    'worker-l49-4',
)
L49_WORKER_METRICS_URLS: Final[dict[str, str]] = {
    svc: f'http://{svc}:9100' for svc in L49_WORKER_SERVICES
}
L49_INFRA_SERVICES: Final[tuple[str, ...]] = ('pgbouncer-l49', 'l49-wire-tap')
L49_WIRE_TAP_CONTROL_URL: Final = 'http://l49-wire-tap:16433'
PGBOUNCER_L49_HOST: Final = 'pgbouncer-l49'
PGBOUNCER_L49_PORT: Final = 6432

WORKER_PROXIES: Final[tuple[str, ...]] = ('worker-pg', 'worker-session-pg')
REAPER_AND_PROD_PROXIES: Final[tuple[str, ...]] = ('reaper-pg', 'reaper-session-pg', 'producer-pg')
REPL_PROXY: Final = 'pg-repl'

STANDBY_PROMOTE_WAIT_S: Final = 30
PRIMARY_KILL_WAIT_S: Final = 15.0
PGBOUNCER_READY_TIMEOUT_S: Final = 30.0
WORKER_READY_TIMEOUT_S: Final = 60.0
SEATS_FILL_TIMEOUT_S: Final = 60.0
METRICS_TIMEOUT_S: Final = 2.0
SAMPLE_POLL_S: Final = 0.2
FLUSH_POLL_S: Final = 0.1
STAGGER_SLEEP_S: Final = 0.25
TASK_COMPLETE_TIMEOUT_S: Final = 90.0
RECOVERY_WAIT_EXTRA_S: Final = 45.0
HOLD_TIMEOUT_MIN_S: Final = 240.0
HOLD_TIMEOUT_EXTRA_S: Final = 90.0
READ_RETRY_TIMEOUT_S: Final = 15.0
READ_RETRY_SLEEP_S: Final = 0.25
SMALL_BUSY_PAYLOAD_BYTES: Final = 1_024
L49_GATE_PROBE_COUNT: Final = 16
PAST_SPAN_WAIT_EXTRA_S: Final = 20.0

_OPERATIONAL_ERRORS: Final[tuple[type[BaseException], ...]] = (
    MonitoringReadError,
    TimeoutError,
    psycopg.Error,
    OSError,
    http.client.HTTPException,
    RuntimeError,
    json.JSONDecodeError,
)
_SCRAPE_ERRORS: Final[tuple[type[BaseException], ...]] = (
    OSError,
    http.client.HTTPException,
    TimeoutError,
    ValueError,
    psycopg.Error,
)


class _PreFaultSetupError(RuntimeError):
    """Raised when L49 setup fails before fault injection."""


def _wait_pgbouncer_pools_ready(timeout_s: float = PGBOUNCER_READY_TIMEOUT_S) -> None:
    deadline = time.monotonic() + timeout_s
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        try:
            res = fetch_pgbouncer_maxwait_s(PGBOUNCER_L49_HOST, PGBOUNCER_L49_PORT)
            if res is not None:
                return
        except Exception as exc:
            last_err = exc
        time.sleep(0.25)
    raise TimeoutError(f'pgbouncer-l49 did not respond to SHOW POOLS within {timeout_s}s: {last_err}')


def _scrape_worker_metrics(svc: str) -> L49WorkerMetricsSnapshot | None:
    client = WorkerMetricsClient(L49_WORKER_METRICS_URLS[svc], timeout_s=METRICS_TIMEOUT_S)
    try:
        return parse_l49_worker_metrics(client.get_metrics_text())
    except _SCRAPE_ERRORS:
        return None


def _read_span_ended_events(shared_dir: Path, task_ids: set[str]) -> set[str]:
    path = shared_dir / EVENTS_DIR_NAME / L49_SPAN_ENDED_EVENTS_FILE
    if not path.is_file():
        return set()
    matched: set[str] = set()
    for line in path.read_text(encoding='utf-8').splitlines():
        if not line.strip():
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue
        tid = str(obj.get('task_id', ''))
        if tid in task_ids:
            matched.add(tid)
    return matched


async def _kill_and_fence_primary(tier2_env: Tier2FaultEnv) -> tuple[bool, Any]:
    await asyncio.to_thread(tier2_env.docker.kill, 'pg-primary', signal_name='SIGKILL')
    state = await asyncio.to_thread(
        tier2_env.docker.wait_exit,
        'pg-primary',
        timeout_s=PRIMARY_KILL_WAIT_S,
    )
    if state is None:
        state = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-primary')
    fenced = not state.running and state.restart_count == 0
    return fenced, state


async def _start_l49_stack(
    tier2_env: Tier2FaultEnv,
    *,
    start_reaper: bool = False,
) -> tuple[Horsies, Any, Any, dict[str, Any], dict[str, L49WorkerMetricsSnapshot]]:
    """Reset sync cluster, start PgBouncer + wire-tap + 4 L49 workers, return producer & baselines."""
    for svc in (*L49_WORKER_SERVICES, *L49_INFRA_SERVICES, 'worker', 'reaper'):
        await asyncio.to_thread(tier2_env.docker.ensure_stopped, svc)

    tier2_env.reset_fault_state()
    await tier2_env.reset_replication_cluster()
    tier2_env.cluster_needs_reinit = True

    # Start PgBouncer and wire-tap cleanly.
    await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, 'pgbouncer-l49')
    await asyncio.to_thread(_wait_pgbouncer_pools_ready)
    await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, 'l49-wire-tap')
    wire_tap = WireTapClient(L49_WIRE_TAP_CONTROL_URL)
    await asyncio.to_thread(wire_tap.wait_ready)
    await asyncio.to_thread(wire_tap.reset)

    # Start all 4 L49 workers fresh and wait for each to publish state & hold liveness lock.
    since_utc = datetime.now(timezone.utc) - timedelta(seconds=READY_CLOCK_SKEW_S)
    worker_states: dict[str, Any] = {}
    for svc in L49_WORKER_SERVICES:
        await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, svc)
        tier2_env.started_services.add(svc)
        worker_states[svc] = await asyncio.to_thread(tier2_env.docker.inspect, svc)

    if start_reaper:
        await tier2_env.start_reaper_ready()

    prod_app = build_l49_worker_app(
        db_url=tier2_env.producer_proxy_db_url,
        session_db_url=tier2_env.producer_proxy_db_url,
        pgbouncer_transaction_mode=False,
    )

    @prod_app.task(
        name='fault_l49_echo',
        execution=Execution.SHARED_ASYNC,
        timeout_ms=60_000,
    )
    async def prod_echo(*, label: str) -> Result[str, TaskError]:
        return Ok(label)

    @prod_app.task(
        name='fault_l49_payload',
        execution=Execution.SHARED_ASYNC,
        timeout_ms=600_000,
    )
    async def prod_payload(
        runtime: TaskRuntime,
        *,
        run_id: str,
        case_id: str,
        gate_name: str,
        payload_bytes: int,
        hold_timeout_s: float = 300.0,
    ) -> Result[str, TaskError]:
        return Ok(f'{case_id}:')

    # Confirm all 4 workers are published and holding liveness locks.
    for svc in L49_WORKER_SERVICES:
        wid = await wait_worker_state_published(
            prod_app,
            hostname=worker_states[svc].hostname,
            since_utc=since_utc,
            timeout_s=WORKER_READY_TIMEOUT_S,
        )
        await tier2_env.wait_worker_liveness_held(wid)

    # Warm healthcheck through producer.
    hc = await prod_echo.send_async(label='l49_warmup')
    if not is_ok(hc):
        raise _PreFaultSetupError(f'L49 warmup send failed: {hc}')
    await wait_task_detail(prod_app, hc.ok_value.task_id, timeout_s=30.0)

    baselines: dict[str, L49WorkerMetricsSnapshot] = {}
    for svc in L49_WORKER_SERVICES:
        snap = await asyncio.to_thread(_scrape_worker_metrics, svc)
        if snap is None:
            raise _PreFaultSetupError(f'Failed to scrape baseline metrics for {svc}')
        baselines[svc] = snap

    return prod_app, prod_echo, prod_payload, worker_states, baselines


async def _occupy_all_64_seats(
    tier2_env: Tier2FaultEnv,
    prod_payload: Any,
    *,
    run_id: str,
    prefix: str,
    default_payload_bytes: int,
    hold_timeout_s: float,
    worker_states: dict[str, Any],
) -> tuple[bool, dict[str, list[tuple[UUID, str, str]]], list[str]]:
    """Enqueue 64 gated payload tasks and group them by worker service once all 64 start."""
    host_to_svc = {st.hostname: svc for svc, st in worker_states.items()}
    total_tasks = L49_WORKER_COUNT * L49_SEATS_PER_WORKER
    sent_items: list[tuple[UUID, str, str]] = []
    all_tids: list[str] = []

    for idx in range(total_tasks):
        case_id = f'{prefix}_{idx:02d}'
        gate_name = f'{case_id}_go'
        res = await prod_payload.send_async(
            run_id=run_id,
            case_id=case_id,
            gate_name=gate_name,
            payload_bytes=default_payload_bytes,
            hold_timeout_s=hold_timeout_s,
        )
        if not is_ok(res):
            raise _PreFaultSetupError(f'Failed to enqueue {case_id}: {res}')
        tid = res.ok_value.task_id
        sent_items.append((tid, case_id, gate_name))
        all_tids.append(str(tid))

    by_svc: dict[str, list[tuple[UUID, str, str]]] = defaultdict(list)
    deadline = time.monotonic() + SEATS_FILL_TIMEOUT_S
    pending = list(sent_items)
    while pending and time.monotonic() < deadline:
        still_waiting: list[tuple[UUID, str, str]] = []
        for tid, case_id, gate_name in pending:
            marker_path = tier2_env.marker_path(run_id, f'{case_id}_started.json')
            if marker_path.is_file():
                data = json.loads(marker_path.read_text(encoding='utf-8'))
                svc = host_to_svc.get(str(data.get('worker_host', '')), '')
                if svc:
                    by_svc[svc].append((tid, case_id, gate_name))
            else:
                still_waiting.append((tid, case_id, gate_name))
        pending = still_waiting
        if pending:
            await asyncio.sleep(0.1)

    all_64 = (
        not pending
        and len(by_svc) == L49_WORKER_COUNT
        and all(len(by_svc[svc]) == L49_SEATS_PER_WORKER for svc in L49_WORKER_SERVICES)
    )
    return all_64, dict(by_svc), all_tids


def _write_gate_payload(tier2_env: Tier2FaultEnv, run_id: str, gate_name: str, text: str) -> None:
    _write_atomic_marker(tier2_env.shared_dir / run_id / gate_name, text=text)


async def _cleanup_l49_stack(
    tier2_env: Tier2FaultEnv,
    prod_app: Horsies | None,
    run_id: str,
    all_gates: list[str],
) -> list[str]:
    errs: list[str] = []
    for g in all_gates:
        try:
            _write_gate_payload(tier2_env, run_id, g, str(SMALL_BUSY_PAYLOAD_BYTES))
        except OSError as exc:
            errs.append(f'release gate {g}: {type(exc).__name__}: {exc}')
    if prod_app is not None:
        try:
            await prod_app.get_broker().close_async()
        except CLEANUP_OPERATIONAL_ERRORS as exc:
            errs.append(f'close prod_app: {type(exc).__name__}: {exc}')
    for svc in (*L49_WORKER_SERVICES, *L49_INFRA_SERVICES, 'reaper'):
        try:
            await asyncio.to_thread(
                tier2_env.stop_service_recorded,
                svc,
                running_expectation=ExitExpectation.CLEAN_STOP,
                spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
            )
            st = await asyncio.to_thread(tier2_env.docker.inspect, svc)
            if st.running:
                errs.append(f'{svc} remained running after cleanup')
        except CLEANUP_OPERATIONAL_ERRORS as exc:
            errs.append(f'stop {svc}: {type(exc).__name__}: {exc}')
    return errs


async def _run_short_failover_variant(
    tier2_env: Tier2FaultEnv,
    *,
    row_id: str,
    variant: str,
) -> None:
    """Shared execution engine for ``L49-bytes-fill`` (a) and ``L49-count-fill`` (b)."""
    started = time.monotonic()
    timing = tier2_env.timing
    bounds = derive_l49_bounds(timing)
    run_id = tier2_env.new_run_id(f'l49_{variant.replace("-", "_")}')
    hold_timeout_s = max(HOLD_TIMEOUT_MIN_S, bounds.held_span_s + HOLD_TIMEOUT_EXTRA_S)
    payload_bytes = (
        bounds.bytes_variant_payload_bytes
        if variant == 'bytes-fill'
        else bounds.count_variant_payload_bytes
    )
    ends_per_worker = (
        L49_BYTES_VARIANT_ENDS_PER_WORKER
        if variant == 'bytes-fill'
        else L49_SEATS_PER_WORKER
    )

    prod_app: Horsies | None = None
    all_gates: list[str] = []
    expected_task_ids: list[str] = []

    setup_failed = False
    post_fault_error: str | None = None
    cleanup_errors: list[str] = []

    pre_sync_ready = False
    primary_killed_fenced = False
    primary_remained_fenced = False
    standby_promoted_new_timeline = False
    proxies_repointed_verified = False
    all_64_occupied = False
    actual_outage_s: float | None = None

    wire_tap_statements = 0
    wire_tap_bad_batches = 0
    wire_tap_ramp_violators: tuple[str, ...] = ()
    pgb_sampled = False
    pgb_peak_maxwait_s: float | None = None
    worker_summaries: list[L49WorkerSummary] = []
    held_completed_exact = 0
    held_worker_recorded = 0
    held_drained_within_span = False
    all_remaining_completed = False
    expected_held_total = L49_WORKER_COUNT * ends_per_worker
    wire_audit_diag: dict[str, Any] = {}

    try:
        try:
            prod_app, prod_echo, prod_payload, worker_states, baselines = await _start_l49_stack(
                tier2_env,
                start_reaper=False,
            )
            primary_snap = await asyncio.to_thread(
                fetch_sync_replication_snapshot,
                tier2_env.primary_direct_db_url,
            )
            pre_sync_ready = is_synchronous_primary_ready(
                primary_snap,
                standby_app_name=SYNC_STANDBY_APP_NAME,
                expected_sync_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
            )
            pre_timeline = primary_snap.timeline_id

            all_64_occupied, by_svc, occupied_tids = await _occupy_all_64_seats(
                tier2_env,
                prod_payload,
                run_id=run_id,
                prefix=f'l49_{variant}',
                default_payload_bytes=payload_bytes,
                hold_timeout_s=hold_timeout_s,
                worker_states=worker_states,
            )
            expected_task_ids.extend(occupied_tids)
            for items in by_svc.values():
                all_gates.extend(g for _, _, g in items)
            if not all_64_occupied:
                raise _PreFaultSetupError('Could not occupy all 64 (4x16) worker seats pre-fault')

            # Refresh baselines with all 64 seats busy (held_ends == 0).
            for svc in L49_WORKER_SERVICES:
                snap = await asyncio.to_thread(_scrape_worker_metrics, svc)
                if snap is not None:
                    baselines[svc] = snap
        except _OPERATIONAL_ERRORS as exc:
            raise _PreFaultSetupError(f'{type(exc).__name__}: {exc}') from exc

        wire_tap = WireTapClient(L49_WIRE_TAP_CONTROL_URL)
        await asyncio.to_thread(wire_tap.reset)
        tier2_env.mark_fault_injected(f'L49 {variant} sync failover through PgBouncer')

        # Partition workers + producer, SIGKILL & fence primary, promote standby.
        t_outage_start = time.monotonic()
        for proxy in (*WORKER_PROXIES, *REAPER_AND_PROD_PROXIES, REPL_PROXY):
            await asyncio.to_thread(tier2_env.toxiproxy.set_enabled, proxy, False)

        primary_killed_fenced, primary_kill_state = await _kill_and_fence_primary(tier2_env)
        promoted, post_timeline = await asyncio.to_thread(
            promote_standby,
            tier2_env.standby_direct_db_url,
            wait_seconds=STANDBY_PROMOTE_WAIT_S,
        )
        standby_in_rec, _ = await asyncio.to_thread(
            fetch_node_role_and_timeline,
            tier2_env.standby_direct_db_url,
        )
        standby_promoted_new_timeline = (
            promoted and not standby_in_rec and post_timeline > pre_timeline
        )
        tier2_env.active_direct_db_url = tier2_env.standby_direct_db_url

        # Repoint producer-pg early so we can enqueue claim-gate probes onto promoted standby.
        prod_repointed = await asyncio.to_thread(
            tier2_env.repoint_proxies,
            REAPER_AND_PROD_PROXIES,
            upstream=STANDBY_UPSTREAM,
            enabled=True,
        )

        # Release held-target tasks in 4 staggered waves so RSS slope has multi-point samples.
        held_targets: list[tuple[UUID, str, str]] = []
        remaining_targets: list[tuple[UUID, str, str]] = []
        for svc in L49_WORKER_SERVICES:
            items = by_svc[svc]
            held_targets.extend(items[:ends_per_worker])
            remaining_targets.extend(items[ends_per_worker:])

        rss_samples: dict[str, list[tuple[int, int, int]]] = defaultdict(list)
        peak_held_ends: dict[str, int] = {svc: 0 for svc in L49_WORKER_SERVICES}
        peak_held_bytes: dict[str, int] = {svc: 0 for svc in L49_WORKER_SERVICES}
        peak_parent_rss: dict[str, int] = {
            svc: baselines[svc].parent_rss_bytes for svc in L49_WORKER_SERVICES
        }
        gate_no_claim_ok: dict[str, bool] = {svc: True for svc in L49_WORKER_SERVICES}

        def _record_all_worker_samples() -> None:
            for svc in L49_WORKER_SERVICES:
                s = _scrape_worker_metrics(svc)
                if s is None:
                    continue
                rss_samples[svc].append((s.held_ends, s.parent_rss_bytes, s.children_rss_bytes))
                if s.held_ends > peak_held_ends[svc]:
                    peak_held_ends[svc] = s.held_ends
                if s.held_bytes > peak_held_bytes[svc]:
                    peak_held_bytes[svc] = s.held_bytes
                if s.parent_rss_bytes > peak_parent_rss[svc]:
                    peak_parent_rss[svc] = s.parent_rss_bytes
                if variant == 'bytes-fill' and (bounds.held_budget_bytes - s.held_bytes) < bounds.share_bytes:
                    if s.seats_in_use > (L49_SEATS_PER_WORKER - ends_per_worker):
                        gate_no_claim_ok[svc] = False

        await asyncio.to_thread(_record_all_worker_samples)
        wave_size = max(1, ends_per_worker // 4)
        for wave_start in range(0, ends_per_worker, wave_size):
            for svc in L49_WORKER_SERVICES:
                for _, _, gate_name in by_svc[svc][wave_start:wave_start + wave_size]:
                    _write_gate_payload(tier2_env, run_id, gate_name, str(payload_bytes))
            await asyncio.sleep(STAGGER_SLEEP_S)
            await asyncio.to_thread(_record_all_worker_samples)

        # In bytes-fill, enqueue 16 extra probes onto promoted standby so when workers reconnect
        # while gate is closed, we verify zero probe claims occur while free < share.
        probe_task_ids: list[UUID] = []
        if variant == 'bytes-fill' and prod_repointed:
            for p_idx in range(L49_GATE_PROBE_COUNT):
                p_res = await prod_echo.send_async(label=f'{run_id}_gate_probe_{p_idx:02d}')
                if is_ok(p_res):
                    probe_task_ids.append(p_res.ok_value.task_id)
                    expected_task_ids.append(str(p_res.ok_value.task_id))

        # Hold outage until target short_outage_s while sampling worker held_ends/held_bytes/RSS.
        target_restore_mono = t_outage_start + bounds.short_outage_s
        while time.monotonic() < target_restore_mono:
            await asyncio.to_thread(_record_all_worker_samples)
            await asyncio.sleep(SAMPLE_POLL_S)

        # Mark regain on wire-tap, then repoint worker-pg (PgBouncer upstream) & worker-session-pg!
        await asyncio.to_thread(wire_tap.mark_regain)
        worker_repointed = await asyncio.to_thread(
            tier2_env.repoint_proxies,
            WORKER_PROXIES,
            upstream=STANDBY_UPSTREAM,
            enabled=True,
        )
        actual_outage_s = round(time.monotonic() - t_outage_start, 3)
        proxies_repointed_verified = prod_repointed and worker_repointed

        # Poll PgBouncer SHOW POOLS maxwait and worker metrics while held ends flush to 0.
        flush_start = time.monotonic()
        flush_deadline = flush_start + bounds.held_span_s
        while time.monotonic() < flush_deadline:
            await asyncio.to_thread(_record_all_worker_samples)
            mw = await asyncio.to_thread(
                fetch_pgbouncer_maxwait_s,
                PGBOUNCER_L49_HOST,
                PGBOUNCER_L49_PORT,
            )
            if mw is not None:
                pgb_sampled = True
                if pgb_peak_maxwait_s is None or mw > pgb_peak_maxwait_s:
                    pgb_peak_maxwait_s = mw
            snaps = {svc: await asyncio.to_thread(_scrape_worker_metrics, svc) for svc in L49_WORKER_SERVICES}
            if all(s is not None and s.held_ends == 0 and s.held_bytes == 0 for s in snaps.values()):
                held_drained_within_span = True
                break
            await asyncio.sleep(FLUSH_POLL_S)

        # Release remaining gated tasks (bytes-fill seats 9..16) with small payload so all complete cleanly.
        for _, _, gate_name in remaining_targets:
            _write_gate_payload(tier2_env, run_id, gate_name, str(SMALL_BUSY_PAYLOAD_BYTES))

        # Verify every held task completed once with exact prefix & byte length and worker-recorded attempt.
        for tid, case_id, _ in held_targets:
            detail = await wait_task_detail(prod_app, tid, timeout_s=TASK_COMPLETE_TIMEOUT_S)
            res = await prod_app.get_result_async(tid, wait_ms=5_000)
            if (
                detail.task_row.status == 'COMPLETED'
                and len(detail.attempts) == 1
                and is_ok(res)
                and isinstance(res.ok_value, Succeeded)
                and isinstance(res.ok_value.value, str)
                and len(res.ok_value.value) == payload_bytes
                and res.ok_value.value.startswith(f'{case_id}:')
            ):
                held_completed_exact += 1
            if (
                len(detail.attempts) == 1
                and attempt_recorded_by_kind(detail.attempts[0].phases) == 'worker'
            ):
                held_worker_recorded += 1

        # Wait for remaining tasks & claim-gate probes to complete cleanly.
        rem_ok = True
        for tid, _, _ in remaining_targets:
            d = await wait_task_detail(prod_app, tid, timeout_s=TASK_COMPLETE_TIMEOUT_S)
            if d.task_row.status != 'COMPLETED':
                rem_ok = False
        for pid in probe_task_ids:
            d = await wait_task_detail(prod_app, pid, timeout_s=TASK_COMPLETE_TIMEOUT_S)
            if d.task_row.status != 'COMPLETED':
                rem_ok = False
        all_remaining_completed = rem_ok

        # Audit wire-tap events for batch caps & RECONNECT_RAMP <= 2 concurrent flushers.
        regain_mono, wire_events = await asyncio.to_thread(wire_tap.fetch_events)
        wire_audit = audit_fused_write_events(wire_events, regain_mono=regain_mono)
        wire_tap_statements = wire_audit.total_statements
        wire_tap_bad_batches = wire_audit.violating_batch_count
        wire_tap_ramp_violators = wire_audit.ramp_violating_workers
        wire_audit_diag = {
            'total_statements': wire_audit.total_statements,
            'total_rows': wire_audit.total_rows,
            'max_rows': wire_audit.max_rows,
            'max_multi_row_bytes': wire_audit.max_multi_row_bytes,
            'max_single_row_bytes': wire_audit.max_single_row_bytes,
            'violating_batch_count': wire_audit.violating_batch_count,
            'max_ramp_concurrent_per_worker': wire_audit.max_ramp_concurrent_per_worker,
        }

        # Collect final per-worker metrics, RSS growth, child RSS slope, and zero-restart status.
        for svc in L49_WORKER_SERVICES:
            final_snap = await asyncio.to_thread(_scrape_worker_metrics, svc)
            end_st = await asyncio.to_thread(tier2_env.docker.inspect, svc)
            stayed_ok = (
                end_st.running
                and end_st.started_at == worker_states[svc].started_at
                and end_st.restart_count == 0
            )
            samples = rss_samples[svc]
            xs = [float(h) for h, _, _ in samples]
            ys = [float(c) for _, _, c in samples]
            slope = compute_ols_slope(xs, ys)
            base_s = baselines[svc]
            worker_summaries.append(
                L49WorkerSummary(
                    service=svc,
                    peak_held_ends=peak_held_ends[svc],
                    peak_held_bytes=peak_held_bytes[svc],
                    final_held_ends=final_snap.held_ends if final_snap else -1,
                    final_held_bytes=final_snap.held_bytes if final_snap else -1,
                    unheld_ends_delta=(final_snap.unheld_ends_total - base_s.unheld_ends_total) if final_snap else 0,
                    span_ended_delta=(final_snap.span_ended_total - base_s.span_ended_total) if final_snap else 0,
                    queue_full_delta=(final_snap.queue_full_total - base_s.queue_full_total) if final_snap else -1,
                    parent_rss_growth_bytes=max(0, peak_parent_rss[svc] - base_s.parent_rss_bytes),
                    child_rss_slope_bytes_per_end=round(slope, 2) if slope is not None else None,
                    stayed_running_zero_restarts=stayed_ok,
                    gate_closed_no_claim_verified=gate_no_claim_ok[svc],
                ),
            )

        primary_end_state = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-primary')
        primary_remained_fenced = is_primary_fence_intact(primary_kill_state, primary_end_state)
    except _PreFaultSetupError as exc:
        setup_failed = True
        post_fault_error = f'setup: {exc}'
    except _OPERATIONAL_ERRORS as exc:
        post_fault_error = f'{type(exc).__name__}: {exc}'
    finally:
        cleanup_errors = await _cleanup_l49_stack(tier2_env, prod_app, run_id, all_gates)

    obs = L49ShortFailoverObservation(
        variant=variant,
        bounds=bounds,
        pre_sync_primary_ready=pre_sync_ready,
        primary_killed_fenced=primary_killed_fenced,
        primary_remained_fenced=primary_remained_fenced,
        standby_promoted_new_timeline=standby_promoted_new_timeline,
        proxies_repointed_verified=proxies_repointed_verified,
        all_64_seats_occupied_pre_fault=all_64_occupied,
        actual_outage_s=actual_outage_s,
        wire_tap_statements_observed=wire_tap_statements,
        wire_tap_violating_batches=wire_tap_bad_batches,
        wire_tap_ramp_violating_workers=wire_tap_ramp_violators,
        pgbouncer_pool_stats_sampled=pgb_sampled,
        pgbouncer_peak_maxwait_s=pgb_peak_maxwait_s,
        workers=tuple(worker_summaries),
        expected_held_tasks=expected_held_total,
        held_tasks_completed_exact_once=held_completed_exact,
        held_tasks_worker_recorded=held_worker_recorded,
        held_drained_within_span=held_drained_within_span,
        all_remaining_tasks_completed=all_remaining_completed,
        setup_failed=setup_failed,
        post_fault_error=post_fault_error,
    )
    decision = decide_l49_short_failover_verdict(obs)

    record = RowRecord(
        row=row_id,
        fault=f'Sync failover under load through PgBouncer (4x16 seats, {variant})',
        invariant=(
            'Held count <= 16, held bytes <= M, RSS bounds hold, fused batch <= 64 rows / 8 MiB, '
            'RECONNECT_RAMP <= 2 flushers/worker, PgBouncer maxwait < I, queue_full == 0, results stored once'
        ),
        clients='Python',
        precondition='Synchronous PG16 primary+standby, PgBouncer v1.24.1 transaction mode, 4 workers x 16 seats',
        verdict=decision.verdict,
        calibrated=(timing.name == 'default-bounds'),
        summary=f'{decision.verdict.value} ({decision.reason}): {decision.fault_proof or post_fault_error or ""}',
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        metrics={
            'profile': timing.name,
            'variant': variant,
            'actual_outage_s': actual_outage_s,
            'pgbouncer_peak_maxwait_s': pgb_peak_maxwait_s,
            'wire_audit': wire_audit_diag,
            'workers': [
                {
                    'service': w.service,
                    'peak_held_ends': w.peak_held_ends,
                    'peak_held_bytes': w.peak_held_bytes,
                    'parent_rss_growth_bytes': w.parent_rss_growth_bytes,
                    'child_rss_slope_bytes_per_end': w.child_rss_slope_bytes_per_end,
                    'queue_full_delta': w.queue_full_delta,
                    'gate_closed_no_claim_verified': w.gate_closed_no_claim_verified,
                }
                for w in worker_summaries
            ],
            'cleanup_errors': cleanup_errors,
            'decision_reason': decision.reason,
        },
    )

    if setup_failed:
        tier2_env.reporter.record(record)
        pytest.fail(f'{row_id} SETUP_FAILED: {post_fault_error}')

    await tier2_env.verify_and_record(
        record,
        expected_task_ids=expected_task_ids,
        extra_violations=cleanup_errors,
    )
    if post_fault_error is not None:
        pytest.fail(f'{row_id} INCONCLUSIVE: {post_fault_error}')


@pytest.mark.fault_row('L49-bytes-fill')
@pytest.mark.asyncio(loop_scope='session')
async def test_l49_bytes_fill(tier2_env: Tier2FaultEnv) -> None:
    """L49 variant (a): 4 MiB (fast) / 32 MiB (default) — bytes fill first, gate closes at 8 ends."""
    await _run_short_failover_variant(tier2_env, row_id='L49-bytes-fill', variant='bytes-fill')


@pytest.mark.fault_row('L49-count-fill')
@pytest.mark.asyncio(loop_scope='session')
async def test_l49_count_fill(tier2_env: Tier2FaultEnv) -> None:
    """L49 variant (b): 64 KiB — count fills first (16 held ends per worker)."""
    await _run_short_failover_variant(tier2_env, row_id='L49-count-fill', variant='count-fill')


@pytest.mark.fault_row('L49-above-budget')
@pytest.mark.asyncio(loop_scope='session')
async def test_l49_above_budget(tier2_env: Tier2FaultEnv) -> None:
    """L49 variant (c): 40 MiB (fast) / 300 MiB (default) above M — unheld_ends, single send, EndWriteSpanEnded."""
    started = time.monotonic()
    timing = tier2_env.timing
    bounds = derive_l49_bounds(timing)
    run_id = tier2_env.new_run_id('l49_above_budget')
    hold_timeout_s = max(HOLD_TIMEOUT_MIN_S, bounds.held_span_s + HOLD_TIMEOUT_EXTRA_S)

    prod_app: Horsies | None = None
    all_gates: list[str] = []
    expected_task_ids: list[str] = []

    setup_failed = False
    post_fault_error: str | None = None
    cleanup_errors: list[str] = []

    pre_sync_ready = False
    primary_killed_fenced = False
    primary_remained_fenced = False
    standby_promoted_new_timeline = False
    proxies_repointed_verified = False
    all_64_occupied = False
    expected_oversized = L49_WORKER_COUNT
    total_unheld_delta = 0
    total_queue_full_delta = 0
    oversized_span_ended_events = 0
    oversized_recovered_crashed = 0
    oversized_single_attempt = 0
    wire_tap_bad_batches = 0
    workers_all_alive = False
    workers_final_held_zero = False
    reaper_alive = False

    try:
        try:
            prod_app, _, prod_payload, worker_states, baselines = await _start_l49_stack(
                tier2_env,
                start_reaper=True,
            )
            reaper_base_state = await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')
            primary_snap = await asyncio.to_thread(
                fetch_sync_replication_snapshot,
                tier2_env.primary_direct_db_url,
            )
            pre_sync_ready = is_synchronous_primary_ready(
                primary_snap,
                standby_app_name=SYNC_STANDBY_APP_NAME,
                expected_sync_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
            )
            pre_timeline = primary_snap.timeline_id

            all_64_occupied, by_svc, occupied_tids = await _occupy_all_64_seats(
                tier2_env,
                prod_payload,
                run_id=run_id,
                prefix='l49_over',
                default_payload_bytes=SMALL_BUSY_PAYLOAD_BYTES,
                hold_timeout_s=hold_timeout_s,
                worker_states=worker_states,
            )
            expected_task_ids.extend(occupied_tids)
            for items in by_svc.values():
                all_gates.extend(g for _, _, g in items)
            if not all_64_occupied:
                raise _PreFaultSetupError('Could not occupy all 64 worker seats pre-fault')
        except _OPERATIONAL_ERRORS as exc:
            raise _PreFaultSetupError(f'{type(exc).__name__}: {exc}') from exc

        wire_tap = WireTapClient(L49_WIRE_TAP_CONTROL_URL)
        await asyncio.to_thread(wire_tap.reset)
        tier2_env.mark_fault_injected(
            f'L49 above-budget ({bounds.above_budget_payload_bytes} > M={bounds.held_budget_bytes})',
        )

        # Failover outage: cut workers, kill primary, promote standby.
        t_outage_start = time.monotonic()
        for proxy in (*WORKER_PROXIES, *REAPER_AND_PROD_PROXIES, REPL_PROXY):
            await asyncio.to_thread(tier2_env.toxiproxy.set_enabled, proxy, False)
        primary_killed_fenced, primary_kill_state = await _kill_and_fence_primary(tier2_env)
        promoted, post_timeline = await asyncio.to_thread(
            promote_standby,
            tier2_env.standby_direct_db_url,
            wait_seconds=STANDBY_PROMOTE_WAIT_S,
        )
        standby_in_rec, _ = await asyncio.to_thread(
            fetch_node_role_and_timeline,
            tier2_env.standby_direct_db_url,
        )
        standby_promoted_new_timeline = (
            promoted and not standby_in_rec and post_timeline > pre_timeline
        )
        tier2_env.active_direct_db_url = tier2_env.standby_direct_db_url

        # Release EXACTLY 1 oversized task (> M) per worker during outage; keep 15 small tasks busy.
        oversized_targets: list[tuple[UUID, str, str]] = []
        small_targets: list[tuple[UUID, str, str]] = []
        for svc in L49_WORKER_SERVICES:
            oversized_targets.append(by_svc[svc][0])
            small_targets.extend(by_svc[svc][1:])
            _write_gate_payload(
                tier2_env,
                run_id,
                by_svc[svc][0][2],
                str(bounds.above_budget_payload_bytes),
            )

        oversized_tid_set = {str(t[0]) for t in oversized_targets}

        # Wait until all 4 workers increment unheld_ends_total and emit EndWriteSpanEnded (or short_outage_s).
        unheld_deadline = t_outage_start + bounds.short_outage_s
        while time.monotonic() < unheld_deadline:
            ev_matched = _read_span_ended_events(tier2_env.shared_dir, oversized_tid_set)
            if len(ev_matched) >= expected_oversized:
                break
            await asyncio.sleep(SAMPLE_POLL_S)

        # Repoint all proxies to promoted standby so workers survive and reaper recovers the 4 failed sends.
        prod_rep = await asyncio.to_thread(
            tier2_env.repoint_proxies,
            REAPER_AND_PROD_PROXIES,
            upstream=STANDBY_UPSTREAM,
            enabled=True,
        )
        work_rep = await asyncio.to_thread(
            tier2_env.repoint_proxies,
            WORKER_PROXIES,
            upstream=STANDBY_UPSTREAM,
            enabled=True,
        )
        proxies_repointed_verified = prod_rep and work_rep

        # Release the 60 small tasks so they complete cleanly.
        for _, _, g in small_targets:
            _write_gate_payload(tier2_env, run_id, g, str(SMALL_BUSY_PAYLOAD_BYTES))

        # Wait for reaper to recover all 4 oversized tasks as FAILED (WORKER_CRASHED), recorded_by=recovery.
        rec_timeout_s = max(
            TASK_COMPLETE_TIMEOUT_S,
            timing.running_stale_s + timing.check_interval_s + RECOVERY_WAIT_EXTRA_S,
        )
        for tid, _, _ in oversized_targets:
            detail = await wait_task_detail(prod_app, tid, timeout_s=rec_timeout_s)
            if (
                detail.task_row.status == 'FAILED'
                and detail.task_row.error_code == 'WORKER_CRASHED'
                and len(detail.attempts) == 1
                and attempt_recorded_by_kind(detail.attempts[0].phases) == 'recovery'
            ):
                oversized_recovered_crashed += 1
            if len(detail.attempts) == 1:
                oversized_single_attempt += 1

        for tid, _, _ in small_targets:
            await wait_task_detail(prod_app, tid, timeout_s=TASK_COMPLETE_TIMEOUT_S)

        oversized_span_ended_events = len(_read_span_ended_events(tier2_env.shared_dir, oversized_tid_set))
        _, wire_events = await asyncio.to_thread(wire_tap.fetch_events)
        wire_tap_bad_batches = audit_fused_write_events(wire_events, regain_mono=None).violating_batch_count

        alive_ok = True
        held_zero_ok = True
        for svc in L49_WORKER_SERVICES:
            snap = await asyncio.to_thread(_scrape_worker_metrics, svc)
            st = await asyncio.to_thread(tier2_env.docker.inspect, svc)
            if not (st.running and st.started_at == worker_states[svc].started_at and st.restart_count == 0):
                alive_ok = False
            if snap is None:
                held_zero_ok = False
            else:
                total_unheld_delta += snap.unheld_ends_total - baselines[svc].unheld_ends_total
                total_queue_full_delta += snap.queue_full_total - baselines[svc].queue_full_total
                if snap.held_ends != 0 or snap.held_bytes != 0:
                    held_zero_ok = False
        workers_all_alive = alive_ok
        workers_final_held_zero = held_zero_ok

        reaper_end = await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')
        reaper_alive = (
            reaper_end.running
            and reaper_end.started_at == reaper_base_state.started_at
            and reaper_end.restart_count == 0
        )
        primary_end_state = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-primary')
        primary_remained_fenced = is_primary_fence_intact(primary_kill_state, primary_end_state)
    except _PreFaultSetupError as exc:
        setup_failed = True
        post_fault_error = f'setup: {exc}'
    except _OPERATIONAL_ERRORS as exc:
        post_fault_error = f'{type(exc).__name__}: {exc}'
    finally:
        cleanup_errors = await _cleanup_l49_stack(tier2_env, prod_app, run_id, all_gates)

    obs = L49AboveBudgetObservation(
        bounds=bounds,
        pre_sync_primary_ready=pre_sync_ready,
        primary_killed_fenced=primary_killed_fenced,
        primary_remained_fenced=primary_remained_fenced,
        standby_promoted_new_timeline=standby_promoted_new_timeline,
        proxies_repointed_verified=proxies_repointed_verified,
        all_64_seats_occupied_pre_fault=all_64_occupied,
        expected_oversized_tasks=expected_oversized,
        total_unheld_ends_delta=total_unheld_delta,
        total_queue_full_delta=total_queue_full_delta,
        oversized_span_ended_events=oversized_span_ended_events,
        oversized_worker_crashed_by_recovery=oversized_recovered_crashed,
        oversized_single_attempt_count=oversized_single_attempt,
        wire_tap_violating_batches=wire_tap_bad_batches,
        workers_all_alive_zero_restarts=workers_all_alive,
        workers_final_held_zero=workers_final_held_zero,
        reaper_alive_zero_restarts=reaper_alive,
        setup_failed=setup_failed,
        post_fault_error=post_fault_error,
    )
    decision = decide_l49_above_budget_verdict(obs)

    record = RowRecord(
        row='L49-above-budget',
        fault=f'Sync failover with oversized payloads > M ({bounds.above_budget_payload_bytes} bytes)',
        invariant='Single send at once; unheld_ends matches; failed sends end EndWriteSpanEnded and recover WORKER_CRASHED',
        clients='Python',
        precondition='Synchronous PG16 primary+standby, PgBouncer transaction mode, 4 workers x 16 busy seats',
        verdict=decision.verdict,
        calibrated=(timing.name == 'default-bounds'),
        summary=f'{decision.verdict.value} ({decision.reason}): {decision.fault_proof or post_fault_error or ""}',
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        metrics={
            'profile': timing.name,
            'total_unheld_delta': total_unheld_delta,
            'oversized_span_ended_events': oversized_span_ended_events,
            'oversized_recovered_crashed': oversized_recovered_crashed,
            'total_queue_full_delta': total_queue_full_delta,
            'cleanup_errors': cleanup_errors,
            'decision_reason': decision.reason,
        },
    )

    if setup_failed:
        tier2_env.reporter.record(record)
        pytest.fail(f'L49-above-budget SETUP_FAILED: {post_fault_error}')

    await tier2_env.verify_and_record(
        record,
        expected_task_ids=expected_task_ids,
        extra_violations=cleanup_errors,
    )
    if post_fault_error is not None:
        pytest.fail(f'L49-above-budget INCONCLUSIVE: {post_fault_error}')


@pytest.mark.fault_row('L49-past-span')
@pytest.mark.asyncio(loop_scope='session')
async def test_l49_past_span(tier2_env: Tier2FaultEnv) -> None:
    """L49 repeat of variant (a) with PgBouncer cut longer than held_span_s -> EndWriteSpanEnded + recovery."""
    started = time.monotonic()
    timing = tier2_env.timing
    bounds = derive_l49_bounds(timing)
    run_id = tier2_env.new_run_id('l49_past_span')
    hold_timeout_s = max(HOLD_TIMEOUT_MIN_S, bounds.past_span_outage_s + HOLD_TIMEOUT_EXTRA_S)
    expected_cut_total = L49_WORKER_COUNT * L49_BYTES_VARIANT_ENDS_PER_WORKER

    prod_app: Horsies | None = None
    all_gates: list[str] = []
    expected_task_ids: list[str] = []

    setup_failed = False
    post_fault_error: str | None = None
    cleanup_errors: list[str] = []

    pre_sync_ready = False
    primary_killed_fenced = False
    primary_remained_fenced = False
    standby_promoted_new_timeline = False
    proxies_repointed_verified = False
    actual_pgb_outage_s: float | None = None
    peak_held_total = 0
    total_span_ended_metric_delta = 0
    span_ended_events_count = 0
    recovered_crashed = 0
    single_attempt_count = 0
    total_queue_full_delta = 0
    workers_all_alive = False
    workers_final_held_zero = False
    reaper_alive = False

    try:
        try:
            prod_app, _, prod_payload, worker_states, baselines = await _start_l49_stack(
                tier2_env,
                start_reaper=True,
            )
            reaper_base_state = await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')
            primary_snap = await asyncio.to_thread(
                fetch_sync_replication_snapshot,
                tier2_env.primary_direct_db_url,
            )
            pre_sync_ready = is_synchronous_primary_ready(
                primary_snap,
                standby_app_name=SYNC_STANDBY_APP_NAME,
                expected_sync_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
            )
            pre_timeline = primary_snap.timeline_id

            all_64, by_svc, occupied_tids = await _occupy_all_64_seats(
                tier2_env,
                prod_payload,
                run_id=run_id,
                prefix='l49_past',
                default_payload_bytes=bounds.bytes_variant_payload_bytes,
                hold_timeout_s=hold_timeout_s,
                worker_states=worker_states,
            )
            expected_task_ids.extend(occupied_tids)
            for items in by_svc.values():
                all_gates.extend(g for _, _, g in items)
            if not all_64:
                raise _PreFaultSetupError('Could not occupy all 64 worker seats pre-fault')

            # Complete seats 9..16 BEFORE the outage so only the 8 held ends per worker remain
            # (zero running dispatches during the past-span PgBouncer cut -> zero beat fail-closed).
            cut_targets: list[tuple[UUID, str, str]] = []
            pre_done_targets: list[tuple[UUID, str, str]] = []
            for svc in L49_WORKER_SERVICES:
                cut_targets.extend(by_svc[svc][:L49_BYTES_VARIANT_ENDS_PER_WORKER])
                pre_done_targets.extend(by_svc[svc][L49_BYTES_VARIANT_ENDS_PER_WORKER:])
                for _, _, g in by_svc[svc][L49_BYTES_VARIANT_ENDS_PER_WORKER:]:
                    _write_gate_payload(tier2_env, run_id, g, str(SMALL_BUSY_PAYLOAD_BYTES))
            for tid, _, _ in pre_done_targets:
                await wait_task_detail(prod_app, tid, timeout_s=TASK_COMPLETE_TIMEOUT_S)
        except _OPERATIONAL_ERRORS as exc:
            raise _PreFaultSetupError(f'{type(exc).__name__}: {exc}') from exc

        tier2_env.mark_fault_injected(
            f'L49 past-span (PgBouncer cut {bounds.past_span_outage_s:g}s > span={bounds.held_span_s:g}s)',
        )

        # Cut worker-pg (PgBouncer) + worker-session-pg, kill primary, promote standby.
        t_cut_start = time.monotonic()
        for proxy in (*WORKER_PROXIES, *REAPER_AND_PROD_PROXIES, REPL_PROXY):
            await asyncio.to_thread(tier2_env.toxiproxy.set_enabled, proxy, False)
        primary_killed_fenced, primary_kill_state = await _kill_and_fence_primary(tier2_env)
        promoted, post_timeline = await asyncio.to_thread(
            promote_standby,
            tier2_env.standby_direct_db_url,
            wait_seconds=STANDBY_PROMOTE_WAIT_S,
        )
        standby_in_rec, _ = await asyncio.to_thread(
            fetch_node_role_and_timeline,
            tier2_env.standby_direct_db_url,
        )
        standby_promoted_new_timeline = (
            promoted and not standby_in_rec and post_timeline > pre_timeline
        )
        tier2_env.active_direct_db_url = tier2_env.standby_direct_db_url

        # Release the 8 byte-fill tasks per worker so all 32 enter HeldEnds during the PgBouncer cut.
        for _, _, g in cut_targets:
            _write_gate_payload(tier2_env, run_id, g, str(bounds.bytes_variant_payload_bytes))

        # Restore worker-session-pg (liveness) + reaper + producer to promoted standby well before RB,
        # while keeping worker-pg (PgBouncer!) cut past held_span_s.
        session_restore_target = t_cut_start + bounds.past_span_session_restore_s
        while time.monotonic() < session_restore_target:
            snaps = [await asyncio.to_thread(_scrape_worker_metrics, svc) for svc in L49_WORKER_SERVICES]
            cur_held = sum(s.held_ends for s in snaps if s is not None)
            if cur_held > peak_held_total:
                peak_held_total = cur_held
            await asyncio.sleep(SAMPLE_POLL_S)

        session_rep = await asyncio.to_thread(
            tier2_env.repoint_proxies,
            ('worker-session-pg', *REAPER_AND_PROD_PROXIES),
            upstream=STANDBY_UPSTREAM,
            enabled=True,
        )

        # Keep worker-pg (PgBouncer) cut past held_span_s until all 32 held ends emit EndWriteSpanEnded.
        cut_tid_set = {str(t[0]) for t in cut_targets}
        cut_end_target = t_cut_start + bounds.past_span_outage_s
        span_wait_cap = t_cut_start + bounds.past_span_outage_s + PAST_SPAN_WAIT_EXTRA_S
        while time.monotonic() < span_wait_cap:
            snaps = [await asyncio.to_thread(_scrape_worker_metrics, svc) for svc in L49_WORKER_SERVICES]
            cur_held = sum(s.held_ends for s in snaps if s is not None)
            if cur_held > peak_held_total:
                peak_held_total = cur_held
            ev_count = len(_read_span_ended_events(tier2_env.shared_dir, cut_tid_set))
            if (
                time.monotonic() >= cut_end_target
                and ev_count >= expected_cut_total
                and cur_held == 0
            ):
                break
            await asyncio.sleep(SAMPLE_POLL_S)

        pgb_rep = await asyncio.to_thread(
            tier2_env.repoint_proxies,
            ('worker-pg',),
            upstream=STANDBY_UPSTREAM,
            enabled=True,
        )
        actual_pgb_outage_s = round(time.monotonic() - t_cut_start, 3)
        proxies_repointed_verified = session_rep and pgb_rep

        # Wait for reaper to recover all 32 cut tasks as FAILED (WORKER_CRASHED), recorded_by=recovery.
        rec_timeout_s = max(
            TASK_COMPLETE_TIMEOUT_S,
            timing.running_stale_s + timing.check_interval_s + RECOVERY_WAIT_EXTRA_S,
        )
        for tid, _, _ in cut_targets:
            detail = await wait_task_detail(prod_app, tid, timeout_s=rec_timeout_s)
            if (
                detail.task_row.status == 'FAILED'
                and detail.task_row.error_code == 'WORKER_CRASHED'
                and len(detail.attempts) == 1
                and attempt_recorded_by_kind(detail.attempts[0].phases) == 'recovery'
            ):
                recovered_crashed += 1
            if len(detail.attempts) == 1:
                single_attempt_count += 1

        span_ended_events_count = len(_read_span_ended_events(tier2_env.shared_dir, cut_tid_set))
        alive_ok = True
        held_zero_ok = True
        for svc in L49_WORKER_SERVICES:
            snap = await asyncio.to_thread(_scrape_worker_metrics, svc)
            st = await asyncio.to_thread(tier2_env.docker.inspect, svc)
            if not (st.running and st.started_at == worker_states[svc].started_at and st.restart_count == 0):
                alive_ok = False
            if snap is None:
                held_zero_ok = False
            else:
                total_span_ended_metric_delta += snap.span_ended_total - baselines[svc].span_ended_total
                total_queue_full_delta += snap.queue_full_total - baselines[svc].queue_full_total
                if snap.held_ends != 0 or snap.held_bytes != 0:
                    held_zero_ok = False
        workers_all_alive = alive_ok
        workers_final_held_zero = held_zero_ok

        reaper_end = await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')
        reaper_alive = (
            reaper_end.running
            and reaper_end.started_at == reaper_base_state.started_at
            and reaper_end.restart_count == 0
        )
        primary_end_state = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-primary')
        primary_remained_fenced = is_primary_fence_intact(primary_kill_state, primary_end_state)
    except _PreFaultSetupError as exc:
        setup_failed = True
        post_fault_error = f'setup: {exc}'
    except _OPERATIONAL_ERRORS as exc:
        post_fault_error = f'{type(exc).__name__}: {exc}'
    finally:
        cleanup_errors = await _cleanup_l49_stack(tier2_env, prod_app, run_id, all_gates)

    obs = L49PastSpanObservation(
        bounds=bounds,
        pre_sync_primary_ready=pre_sync_ready,
        primary_killed_fenced=primary_killed_fenced,
        primary_remained_fenced=primary_remained_fenced,
        standby_promoted_new_timeline=standby_promoted_new_timeline,
        proxies_repointed_verified=proxies_repointed_verified,
        actual_pgbouncer_outage_s=actual_pgb_outage_s,
        expected_cut_tasks=expected_cut_total,
        peak_held_ends_total=peak_held_total,
        total_span_ended_metric_delta=total_span_ended_metric_delta,
        span_ended_events_count=span_ended_events_count,
        recovered_worker_crashed_by_recovery=recovered_crashed,
        single_attempt_count=single_attempt_count,
        total_queue_full_delta=total_queue_full_delta,
        workers_all_alive_zero_restarts=workers_all_alive,
        workers_final_held_zero=workers_final_held_zero,
        reaper_alive_zero_restarts=reaper_alive,
        setup_failed=setup_failed,
        post_fault_error=post_fault_error,
    )
    decision = decide_l49_past_span_verdict(obs)

    record = RowRecord(
        row='L49-past-span',
        fault=f'Sync failover with PgBouncer cut past held_span ({bounds.past_span_outage_s:g}s > {bounds.held_span_s:g}s)',
        invariant='Cut ends emit EndWriteSpanEnded, held_ends -> 0, workers stay up, reaper recovers WORKER_CRASHED',
        clients='Python',
        precondition='Synchronous PG16 primary+standby, PgBouncer transaction mode, 4 workers x 8 held ends',
        verdict=decision.verdict,
        calibrated=(timing.name == 'default-bounds'),
        summary=f'{decision.verdict.value} ({decision.reason}): {decision.fault_proof or post_fault_error or ""}',
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        metrics={
            'profile': timing.name,
            'actual_pgbouncer_outage_s': actual_pgb_outage_s,
            'peak_held_ends_total': peak_held_total,
            'total_span_ended_metric_delta': total_span_ended_metric_delta,
            'span_ended_events_count': span_ended_events_count,
            'recovered_crashed': recovered_crashed,
            'total_queue_full_delta': total_queue_full_delta,
            'cleanup_errors': cleanup_errors,
            'decision_reason': decision.reason,
        },
    )

    if setup_failed:
        tier2_env.reporter.record(record)
        pytest.fail(f'L49-past-span SETUP_FAILED: {post_fault_error}')

    await tier2_env.verify_and_record(
        record,
        expected_task_ids=expected_task_ids,
        extra_violations=cleanup_errors,
    )
    if post_fault_error is not None:
        pytest.fail(f'L49-past-span INCONCLUSIVE: {post_fault_error}')
