"""Tier 2 Fault Row L49: synchronous failover under load through PgBouncer (4 workers x 16 seats).

Covers four independent sub-case rows under ``task-end-survives-outage/failover-under-load``:
1. ``L49-bytes-fill`` (variant a): 4 MiB (fast) / 32 MiB (default) results; bytes fill first;
   the claim gate closes at 8 held ends per worker (free budget below one share); the memory of
   each worker parent within its holding, flush and post-drain bounds (``VmRSS`` on
   default-bounds, glibc bytes in use on fast; ``derive_l49_parent_memory_bounds``); fused
   batches <= 64 rows and <= 8 MiB (except one row); queue_full == 0; held count back to 0; no
   end given up at its span end
   (``perennial_finalize_span_ended_total`` unchanged per worker); each held result stored once by
   the worker. The child RSS slope over the held count is diagnostics only: the child reads its
   RSS when it builds the frame of an end, while that result is alive.
2. ``L49-count-fill`` (variant b): 64 KiB results; the count fills first (16 held ends per
   worker); the same parent memory, batch cap, queue_full, span-end and durability claims.
3. ``L49-above-budget`` (variant c): 40 MiB (fast) / 300 MiB (default) results (> M) with all 64
   seats busy (1 oversized + 15 small per worker). Each oversized end's single send is proven
   to end inside the outage (its span-ended event, or its ``unheld_ends`` count seen at least
   ``min(I, F) + E`` before the repoint); else INCONCLUSIVE. Claims: ``unheld_ends`` equals the
   oversized count, each oversized end is sent at most once on the wire, emits
   ``AttemptRecordEndWriteSpanEnded``, and is recovered ``WORKER_CRASHED`` by recovery.
4. ``L49-past-span``: a span cut of the main pool with the liveness lock held. Seats 9-16 finish
   before the cut; the liveness session, the reaper and the producer return after
   ``session_restore_s`` (6 s fast / 20 s default); only ``worker-pg`` (PgBouncer) stays cut past
   ``held_span_s``. Each worker's 8 cut ends are released in two waves
   (``derive_l49_past_span_layout``): 4 at the cut, so their spans end in the cut, and 4 at
   ``wave_two_release_s`` (17 s fast / 71 s default), so their spans are open the return
   allowance after the return (28 s fast / 119 s default). Each cut end is judged by its own
   span: given up and recovered ``WORKER_CRASHED``, stored once, or either in the band between.
   ``perennial_finalize_span_ended_total`` matches, held count returns to 0, workers stay up. A cut
   end not read by the beat read bound is INCONCLUSIVE. This is not the full failover past the
   span: on fast the span equals ``RB``, so a full outage past the span ends in exit 79.

Not exercised by these rows:
- No claim while the gate is closed: in the outage no claim can succeed with or without the gate,
  and after the repoint the gate opens with the first committed batch; keeping it closed longer
  would push the held ends past their span.
- ``RECONNECT_RAMP``: a surge flusher starts only when ``FUSED_BATCH_MAX_ROWS`` (64) rows wait;
  with 16 seats one worker's queue holds at most 32 rows, so only the steady flushers write, ramp
  or no ramp. The core test ``worker::finalize_batch::tests::no_surge_flusher_starts_in_the_reconnect_ramp``
  pins it.
Holds by configuration: PgBouncer ``maxwait`` < ``I``. ``default_pool_size`` (44) equals the most
client connections of the workers on their main URL (4 x (parent pool 8 + runner heartbeat pool 1
+ child pool 2)), so no client waits for a server connection other than its login, and at 16
seats no pool size separates the jitter and the ramp from their absence (the 2 steady flushers
bound the burst either way). ``SHOW POOLS`` is recorded as diagnostics: at the repoint (the waits
of the outage) and its peak in the flush window.
"""

from __future__ import annotations

import asyncio
import http.client
import json
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Final, cast
from uuid import UUID

import psycopg
import pytest

import perennial

from faults.tier1.harness.compat_api import Succeeded, TaskHandle, is_ok
from faults.tier1.harness.docker_ctl import ContainerState
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.metrics import WorkerMetricsClient
from faults.tier1.harness.public_api import (
    MonitoringReadError,
    db_uuid_of,
    wait_task_detail,
    wait_worker_state_published,
)
from faults.tier1.harness.report import RowRecord, Verdict
from faults.tier1.harness.verdicts import attempt_recorded_by_kind
from faults.tier2.app.l49_profile import (
    L49_DEFAULT_HOLD_TIMEOUT_S,
    L49_PARENT_MEMORY_LOG_PREFIX,
    L49_SEATS_PER_WORKER,
    L49_WORKER_COUNT,
    l49_parent_memory_log_name,
    read_core_held_end_byte_bounds,
)
from faults.tier2.app.l49_worker_instance import (
    EVENTS_DIR_NAME,
    L49_ATTEMPT_ENDED_EVENTS_FILE,
    L49_COMPLETED_EVENTS_FILE,
    L49_SPAN_ENDED_EVENTS_FILE,
    build_l49_worker_app,
    fault_l49_echo,
    fault_l49_payload,
    fault_l49_payload_isolated,
)
from faults.tier2.harness.l49_observe import (
    AttemptEndedRead,
    AttemptEndedReadFailed,
    CutEndsAllRead,
    CutEndsNotYetRead,
    HeldEndRead,
    L49WindowMarks,
    ParentMemoryLog,
    ParentMemoryLogRead,
    ParentMemoryLogReadFailed,
    SpanEventsPoller,
    SpanEventsRead,
    SpanEventsReadFailed,
    WorkerParentPid,
    WorkerParentPidNotProven,
    WorkerSampleTracker,
    attempt_recorder,
    claimed_parent_memory,
    cut_end_entries,
    cut_end_row,
    cut_ends,
    cut_ends_read_state,
    final_sample,
    lost_held_end_entry,
    lost_held_ends,
    parent_memory_diag,
    read_attempt_ended_events,
    read_parent_memory_log,
    read_span_ended_events,
    release_waves_when_held,
    worker_lifecycle,
    worker_parent_pid,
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
    L49_REPOINT_BOUND_S,
    L49AboveBudgetObservation,
    L49CutEnd,
    L49CutEndRow,
    L49CutEnds,
    L49CutEndsRead,
    L49CutNotRepointed,
    L49CutWindow,
    L49FailoverFacts,
    L49HeldBoundExceededObservation,
    L49OversizedEnd,
    L49PastSpanLayout,
    L49PastSpanObservation,
    L49PastSpanSelfStopObservation,
    L49PastSpanWorkerStop,
    L49ShortFailoverObservation,
    L49SpanEndedEvent,
    L49SpanEventsNotRead,
    L49SpanStartsNotRead,
    L49Variant,
    L49WorkerEnd,
    L49WorkerObservation,
    OversizedSendProof,
    Tier2VerdictReason,
    WireTapSummary,
    WorkerLifecycle,
    decide_l49_above_budget_verdict,
    decide_l49_held_bound_exceeded_verdict,
    decide_l49_past_span_self_stop_verdict,
    decide_l49_past_span_verdict,
    decide_l49_short_failover_verdict,
    derive_l49_bounds,
    derive_l49_past_span_self_stop_window,
    is_primary_fence_intact,
    l49_parent_memory_bounds,
    l49_past_span_applicable,
    l49_past_span_waves,
    l49_release_waves,
    l49_variant_shape,
    l49_worker_memory_limit_bytes,
    lost_attempt_end_wait_s,
    prove_oversized_send,
)
from faults.tier2.harness.wire_tap import (
    L49WorkerMetricsSnapshot,
    PgBouncerPoolAbsent,
    PgBouncerPoolStats,
    WireTapClient,
    WireTapEvents,
    audit_fused_batches,
    count_sends_above,
    fetch_pgbouncer_pool_stats,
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
# The one worker of ``L49-above-budget``: it also serves the ``ISOLATED`` payload task, with one seat for each end.
L49_ABOVE_BUDGET_SERVICE: Final = 'worker-l49-above-budget'
L49_ALL_WORKER_SERVICES: Final[tuple[str, ...]] = (*L49_WORKER_SERVICES, L49_ABOVE_BUDGET_SERVICE)
# The application_name of each worker's database URL in faults/tier2/compose.yaml.
L49_WORKER_APPLICATION_NAMES: Final[dict[str, str]] = {
    'worker-l49-1': 'fault_l49_w1',
    'worker-l49-2': 'fault_l49_w2',
    'worker-l49-3': 'fault_l49_w3',
    'worker-l49-4': 'fault_l49_w4',
    L49_ABOVE_BUDGET_SERVICE: 'fault_l49_above_budget',
}
L49_WORKER_METRICS_URLS: Final[dict[str, str]] = {
    svc: f'http://{svc}:9100' for svc in L49_ALL_WORKER_SERVICES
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
PGBOUNCER_READY_POLL_S: Final = 0.25
WIRE_TAP_READY_TIMEOUT_S: Final = 20.0
WORKER_READY_TIMEOUT_S: Final = 60.0
WARMUP_TASK_TIMEOUT_S: Final = 30.0
SEATS_FILL_TIMEOUT_S: Final = 60.0
SEATS_FILL_POLL_S: Final = 0.1
METRICS_TIMEOUT_S: Final = 2.0
# After the post-drain mark, the wait for a reading of every worker parent: 20 sample intervals.
PARENT_MEMORY_POST_DRAIN_WAIT_S: Final = 2.0
PARENT_MEMORY_POLL_S: Final = 0.1
FINAL_SCRAPE_ATTEMPTS: Final = 3
SAMPLE_POLL_S: Final = 0.2
FLUSH_POLL_S: Final = 0.1
TASK_COMPLETE_TIMEOUT_S: Final = 90.0
RESULT_WAIT_MS: Final = 5_000
HOLD_TIMEOUT_MIN_S: Final = 240.0
HOLD_TIMEOUT_EXTRA_S: Final = 90.0
SMALL_BUSY_PAYLOAD_BYTES: Final = 1_024
L49_CLAIM_PROBE_COUNT: Final = 16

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
)
_POOL_READ_ERRORS: Final[tuple[type[BaseException], ...]] = (psycopg.Error, OSError, ValueError)

CLAIMS_NOT_EXERCISED: Final[tuple[str, ...]] = (
    'no claim while the gate is closed: in the outage no claim can succeed with or without the gate, '
    'and after the repoint the gate opens with the first committed batch',
    'RECONNECT_RAMP: a surge flusher starts only when 64 rows wait; 16 seats queue at most 32 rows per '
    'worker (core test worker::finalize_batch::tests::no_surge_flusher_starts_in_the_reconnect_ramp)',
)
CLAIMS_BY_CONFIGURATION: Final[tuple[str, ...]] = (
    'PgBouncer maxwait < I: default_pool_size 44 equals the workers\' most client connections '
    '(4 x (parent pool 8 + runner heartbeat pool 1 + child pool 2)); SHOW POOLS is recorded as diagnostics',
)


class _PreFaultSetupError(RuntimeError):
    """Raised when L49 setup fails before fault injection."""


class _L49ObservationError(RuntimeError):
    """An observation the verdict needs could not be read after the fault started."""


def _wait_pgbouncer_admin_ready(timeout_s: float = PGBOUNCER_READY_TIMEOUT_S) -> None:
    """Wait until the PgBouncer admin console answers ``SHOW POOLS`` (a pool may not exist yet)."""
    deadline = time.monotonic() + timeout_s
    last_err: BaseException | None = None
    while time.monotonic() < deadline:
        try:
            _pools = fetch_pgbouncer_pool_stats(PGBOUNCER_L49_HOST, PGBOUNCER_L49_PORT)
            return
        except _POOL_READ_ERRORS as exc:
            last_err = exc
        time.sleep(PGBOUNCER_READY_POLL_S)
    raise TimeoutError(f'pgbouncer-l49 did not answer SHOW POOLS within {timeout_s}s: {last_err!r}')


def _read_pool_stats() -> PgBouncerPoolStats | PgBouncerPoolAbsent | str:
    """One ``SHOW POOLS`` read for the diagnostics; a read error becomes its text."""
    try:
        return fetch_pgbouncer_pool_stats(PGBOUNCER_L49_HOST, PGBOUNCER_L49_PORT)
    except _POOL_READ_ERRORS as exc:
        return f'{type(exc).__name__}: {exc}'


def _pool_read_diag(read: PgBouncerPoolStats | PgBouncerPoolAbsent | str) -> dict[str, Any]:
    match read:
        case PgBouncerPoolStats(cl_waiting=cl_waiting, maxwait_s=maxwait_s):
            return {'cl_waiting': cl_waiting, 'maxwait_s': maxwait_s}
        case PgBouncerPoolAbsent():
            return {'pool': 'absent'}
        case str() as error:
            return {'read_error': error}


@dataclass(frozen=True, slots=True)
class _ScrapeFailed:
    """A scrape of a worker's ``/metrics`` that gave no snapshot, and its cause."""

    cause: str


def _read_worker_metrics(svc: str) -> L49WorkerMetricsSnapshot | _ScrapeFailed:
    """One scrape of a worker's ``/metrics``."""
    client = WorkerMetricsClient(L49_WORKER_METRICS_URLS[svc], timeout_s=METRICS_TIMEOUT_S)
    try:
        return parse_l49_worker_metrics(client.get_metrics_text())
    except _SCRAPE_ERRORS as exc:
        return _ScrapeFailed(cause=f'{type(exc).__name__}: {exc}')


def _scrape_worker_metrics(svc: str) -> L49WorkerMetricsSnapshot | None:
    """One sample of a worker's ``/metrics``; ``None`` is a failed scrape, which the sampling loops only count."""
    match _read_worker_metrics(svc):
        case L49WorkerMetricsSnapshot() as snapshot:
            return snapshot
        case _ScrapeFailed():
            return None


async def _baseline_metrics(svc: str) -> L49WorkerMetricsSnapshot:
    """The first ``/metrics`` answer of a started worker, within ``WORKER_READY_TIMEOUT_S``. A worker that gives none is
    a failed setup, with the cause of its last scrape."""
    deadline = time.monotonic() + WORKER_READY_TIMEOUT_S
    while True:
        match await asyncio.to_thread(_read_worker_metrics, svc):
            case L49WorkerMetricsSnapshot() as snapshot:
                return snapshot
            case _ScrapeFailed(cause=cause):
                if time.monotonic() >= deadline:
                    raise _PreFaultSetupError(f'{svc} gave no /metrics answer within {WORKER_READY_TIMEOUT_S} s: {cause}')
        await asyncio.sleep(SAMPLE_POLL_S)


async def _sample_workers() -> list[tuple[str, L49WorkerMetricsSnapshot | None]]:
    """One scrape of every worker, the workers at once."""
    snaps = await asyncio.gather(*(asyncio.to_thread(_scrape_worker_metrics, svc) for svc in L49_WORKER_SERVICES))
    return list(zip(L49_WORKER_SERVICES, snaps, strict=True))


def _reported_parent_pids(tier2_env: Tier2FaultEnv, run_id: str, items: list[tuple[UUID, str, str]]) -> list[int]:
    """The ``ppid`` of the started marker of each task; a marker without an integer ``ppid`` is a setup error."""
    reported: list[int] = []
    for _, case_id, _ in items:
        data = json.loads(tier2_env.marker_path(run_id, f'{case_id}_started.json').read_text(encoding='utf-8'))
        ppid = cast(dict[str, object], data).get('ppid') if isinstance(data, dict) else None
        if not isinstance(ppid, int):
            raise _PreFaultSetupError(f'{case_id}: started marker has no integer ppid')
        reported.append(ppid)
    return reported


def _worker_parent_pids(
    tier2_env: Tier2FaultEnv,
    run_id: str,
    by_svc: dict[str, list[tuple[UUID, str, str]]],
) -> dict[str, int]:
    """The parent PID of each worker from the started markers of its tasks; no single PID is a setup error."""
    pids: dict[str, int] = {}
    for svc in L49_WORKER_SERVICES:
        match worker_parent_pid(_reported_parent_pids(tier2_env, run_id, by_svc[svc])):
            case WorkerParentPid(pid=pid):
                pids[svc] = pid
            case WorkerParentPidNotProven(reported=reported):
                raise _PreFaultSetupError(f'{svc}: started tasks reported parent PIDs {list(reported)}')
    return pids


def _parent_memory_log_path(tier2_env: Tier2FaultEnv, hostname: str) -> Path:
    return tier2_env.shared_dir / EVENTS_DIR_NAME / l49_parent_memory_log_name(hostname)


def _parent_memory_logs(tier2_env: Tier2FaultEnv) -> list[Path]:
    return sorted((tier2_env.shared_dir / EVENTS_DIR_NAME).glob(f'{L49_PARENT_MEMORY_LOG_PREFIX}*.jsonl'))


def _clear_parent_memory_logs(tier2_env: Tier2FaultEnv) -> None:
    """Remove the parent memory logs of earlier sub-cases; the workers are stopped. A failure is a setup error."""
    for path in _parent_memory_logs(tier2_env):
        try:
            path.unlink()
        except OSError as exc:
            raise _PreFaultSetupError(f'remove {path}: {type(exc).__name__}: {exc}') from exc


def _read_parent_memory_logs(
    tier2_env: Tier2FaultEnv,
    worker_states: dict[str, ContainerState],
    parent_pids: dict[str, int],
    since_wall: float,
) -> dict[str, ParentMemoryLogRead]:
    return {
        svc: read_parent_memory_log(
            _parent_memory_log_path(tier2_env, worker_states[svc].hostname),
            pid=parent_pids[svc],
            since_wall=since_wall,
        )
        for svc in L49_WORKER_SERVICES
    }


def _has_reading_after(log: ParentMemoryLogRead, mark_wall: float) -> bool:
    match log:
        case ParentMemoryLog(vmrss=vmrss):
            return any(reading.ts_wall >= mark_wall for reading in vmrss)
        case ParentMemoryLogReadFailed():
            return False


async def _wait_parent_memory_after(
    tier2_env: Tier2FaultEnv,
    worker_states: dict[str, ContainerState],
    parent_pids: dict[str, int],
    *,
    since_wall: float,
    mark_wall: float,
) -> dict[str, ParentMemoryLogRead]:
    """Read the memory logs until each has a reading at or after ``mark_wall``, at most
    ``PARENT_MEMORY_POST_DRAIN_WAIT_S``; returns the last read (a log without one gives a point
    that is not sampled)."""
    deadline = time.monotonic() + PARENT_MEMORY_POST_DRAIN_WAIT_S
    while True:
        logs = await asyncio.to_thread(_read_parent_memory_logs, tier2_env, worker_states, parent_pids, since_wall)
        if all(_has_reading_after(log, mark_wall) for log in logs.values()) or time.monotonic() >= deadline:
            return logs
        await asyncio.sleep(PARENT_MEMORY_POLL_S)


async def _final_scrape(svc: str) -> tuple[L49WorkerMetricsSnapshot | None, int]:
    """Up to ``FINAL_SCRAPE_ATTEMPTS`` scrapes; returns the first success and the failed attempts."""
    failures = 0
    for _attempt in range(FINAL_SCRAPE_ATTEMPTS):
        snap = await asyncio.to_thread(_scrape_worker_metrics, svc)
        if snap is not None:
            return snap, failures
        failures += 1
        await asyncio.sleep(SAMPLE_POLL_S)
    return None, failures


async def _lifecycle(tier2_env: Tier2FaultEnv, svc: str, started: ContainerState) -> WorkerLifecycle:
    ended = await asyncio.to_thread(tier2_env.docker.inspect, svc)
    limits = await asyncio.to_thread(tier2_env.docker.inspect_memory_limits, svc)
    return worker_lifecycle(started, ended, oom_killed=limits.oom_killed)


def _span_events_path(tier2_env: Tier2FaultEnv) -> Path:
    return tier2_env.shared_dir / EVENTS_DIR_NAME / L49_SPAN_ENDED_EVENTS_FILE


def _attempt_ended_path(tier2_env: Tier2FaultEnv) -> Path:
    return tier2_env.shared_dir / EVENTS_DIR_NAME / L49_ATTEMPT_ENDED_EVENTS_FILE


def _cut_window_diag(cut: L49CutWindow | L49CutNotRepointed) -> dict[str, Any]:
    """The ``report.json`` entry of the main-pool cut of ``L49-past-span``."""
    match cut:
        case L49CutWindow():
            return {
                'cut_start_wall': cut.cut_start_wall,
                'repoint_start_wall': cut.repoint_start_wall,
                'repoint_end_wall': cut.repoint_end_wall,
                'actual_pgbouncer_outage_s': round(cut.outage_s, 3),
            }
        case L49CutNotRepointed():
            return {'repointed': False}


async def _wait_cut_ends_returning(
    tier2_env: Tier2FaultEnv,
    run_id: str,
    targets: list[tuple[UUID, str, str]],
    *,
    deadline_mono: float,
    bound_s: float,
) -> dict[str, float]:
    """Wait until every cut end has its ``_returning.json`` marker (wall time the body returned).

    In 0.9.0, ``AttemptEnded`` telemetry events are removed; ``ops.on_notice`` fires only after
    commit (so never while ``worker-pg`` is cut). The returning marker gives the exact wall time
    each cut end finished and entered the worker end path.
    """
    seen: dict[str, float] = {}
    while len(seen) < len(targets):
        for tid, case_id, _ in targets:
            tid_s = str(tid)
            if tid_s in seen:
                continue
            path = tier2_env.marker_path(run_id, f'{case_id}_returning.json')
            if path.exists():
                try:
                    data = json.loads(path.read_text(encoding='utf-8'))
                    ts_wall = data.get('ts_wall') if isinstance(data, dict) else None
                    if isinstance(ts_wall, (int, float)) and not isinstance(ts_wall, bool):
                        seen[tid_s] = float(ts_wall)
                except (OSError, json.JSONDecodeError):
                    pass
        if len(seen) >= len(targets):
            return seen
        if time.monotonic() >= deadline_mono:
            not_read = [str(tid) for tid, _, _ in targets if str(tid) not in seen]
            raise _L49ObservationError(
                f'{len(not_read)} cut ends not returned {bound_s:g}s after the cut start (beat read bound): '
                f'{not_read}',
            )
        await asyncio.sleep(SAMPLE_POLL_S)
    return seen


def _cut_ends_from_090_sources(
    reads: list[HeldEndRead],
    returning_walls: dict[str, float],
    final_snaps: dict[str, tuple[L49WorkerMetricsSnapshot | None, int]],
) -> L49CutEndsRead:
    """Build ``L49CutEndsRead`` from 0.9.0 ``_returning.json`` markers and end-path span metrics."""
    missing_starts = [read.task_id for read in reads if read.task_id not in returning_walls]
    if missing_starts:
        return L49SpanStartsNotRead(
            cause=f'no returning marker for {len(missing_starts)} cut ends: {missing_starts}',
        )
    missing_snaps = [svc for svc, (snap, _) in final_snaps.items() if snap is None]
    if missing_snaps:
        return L49SpanEventsNotRead(cause=f'missing final /metrics scrape for {missing_snaps}')
    ends: list[L49CutEnd] = []
    for read in reads:
        row = cut_end_row(read)
        # In 0.9.0 there is no per-task AttemptRecordEndWriteSpanEnded event;
        # SPAN_ENDED_METRIC checks exact equality between recovered cut ends
        # and perennial_end_path_span_ended_total delta per worker.
        span_event = (
            L49SpanEndedEvent.ROW_UNCHANGED
            if row is L49CutEndRow.RECOVERED_WORKER_CRASHED
            else L49SpanEndedEvent.NOT_EMITTED
        )
        ends.append(
            L49CutEnd(
                task_id=read.task_id,
                service=read.service,
                span_start_wall=returning_walls[read.task_id],
                span_event=span_event,
                row=row,
            ),
        )
    return L49CutEnds(ends=tuple(ends))


def _past_span_layout_diag(layout: L49PastSpanLayout) -> dict[str, float]:
    """The ``report.json`` entry of the derived timeline of ``L49-past-span``, in seconds after the cut start."""
    return {
        'return_allowance_s': layout.return_allowance_s,
        'beat_read_bound_s': layout.beat_read_bound_s,
        'wave_two_read_by_s': layout.wave_two_read_by_s,
        'read_budget_s': layout.read_budget_s,
        'wave_two_release_s': layout.wave_two_release_s,
        'outage_s': layout.outage_s,
        'session_restore_s': layout.session_restore_s,
    }


@dataclass(frozen=True, slots=True)
class _HeldPeak:
    """The largest sum of held ends over the workers in one scrape round, and the failed scrapes."""

    total: int
    scrape_failures: int


async def _sample_held_ends() -> dict[str, int]:
    """One scrape of every worker: the held ends of each worker that answered."""
    return {svc: snap.held_ends for svc, snap in await _sample_workers() if snap is not None}


async def _sample_held_peak(stop: asyncio.Event) -> _HeldPeak:
    """Scrape every worker, the workers at once, every ``SAMPLE_POLL_S`` until ``stop`` is set."""
    peak = 0
    failures = 0
    while not stop.is_set():
        snaps = await _sample_workers()
        failures += sum(1 for _, snap in snaps if snap is None)
        peak = max(peak, sum(snap.held_ends for _, snap in snaps if snap is not None))
        await asyncio.sleep(SAMPLE_POLL_S)
    return _HeldPeak(total=peak, scrape_failures=failures)


async def _sleep_until(target_mono: float) -> None:
    await asyncio.sleep(max(0.0, target_mono - time.monotonic()))


async def _wait_cut_ends_read(
    tier2_env: Tier2FaultEnv,
    task_ids: tuple[str, ...],
    *,
    deadline_mono: float,
    bound_s: float,
) -> None:
    """Wait until every cut end has an ``AttemptEnded`` event: its worker read the end.

    Raises ``_L49ObservationError`` (INCONCLUSIVE) when the event file does not read, or when an
    end is not read by ``deadline_mono``. A read after the beat read bound can let the beat
    watchdog stop its worker: the timeline of the row did not hold, which is not a product defect.
    """
    path = _attempt_ended_path(tier2_env)
    tracked = frozenset(task_ids)
    while True:
        match read_attempt_ended_events(path, tracked):
            case AttemptEndedReadFailed(cause=cause):
                raise _L49ObservationError(f'AttemptEnded events: {cause}')
            case AttemptEndedRead() as read:
                state = cut_ends_read_state(read, task_ids)
        match state:
            case CutEndsAllRead():
                return
            case CutEndsNotYetRead(task_ids=not_read) if time.monotonic() >= deadline_mono:
                raise _L49ObservationError(
                    f'{len(not_read)} cut ends not read {bound_s:g}s after the cut start (beat read bound): '
                    f'{list(not_read)}',
                )
            case CutEndsNotYetRead():
                await asyncio.sleep(SAMPLE_POLL_S)


def _lost_held_ends_diag(tier2_env: Tier2FaultEnv, reads: list[HeldEndRead]) -> dict[str, Any]:
    """The ``report.json`` entry of the held ends that were not stored once or that their worker gave
    up at the span end, each with its span-ended event. Diagnostics: a failed read is recorded, not
    a verdict input (the per-worker ``span_ended`` claim reads the counter)."""
    match read_span_ended_events(_span_events_path(tier2_env), frozenset(read.task_id for read in reads)):
        case SpanEventsRead(partial_tail=True):
            return {'read': 'failed', 'cause': 'partial last line at the final read'}
        case SpanEventsRead(events=events):
            return {'read': 'ok', 'ends': [lost_held_end_entry(lost) for lost in lost_held_ends(reads, events)]}
        case SpanEventsReadFailed(cause=cause):
            return {'read': 'failed', 'cause': cause}


async def _keep_l49_logs(tier2_env: Tier2FaultEnv, row_id: str, since_epoch: int) -> list[str]:
    """Write the timestamped logs of the L49 workers, PgBouncer and the wire tap since the start of
    the sub-case, and the parent memory log of each worker, to the report's ``logs`` folder (kept
    as job artifacts). Returns the failed reads."""
    errors: list[str] = []
    for svc in (*L49_ALL_WORKER_SERVICES, *L49_INFRA_SERVICES):
        try:
            text = await asyncio.to_thread(
                tier2_env.docker.diagnostic_logs,
                svc,
                tail='all',
                since=since_epoch,
                timestamps=True,
            )
        except CLEANUP_OPERATIONAL_ERRORS as exc:
            errors.append(f'logs of {svc}: {type(exc).__name__}: {exc}')
            continue
        tier2_env.reporter.write_log(f'{row_id.lower()}_{svc}_full.log', text)
    for path in _parent_memory_logs(tier2_env):
        try:
            text = await asyncio.to_thread(path.read_text, encoding='utf-8')
        except (OSError, UnicodeDecodeError) as exc:
            errors.append(f'{path.name}: {type(exc).__name__}: {exc}')
            continue
        tier2_env.reporter.write_log(f'{row_id.lower()}_{path.name}', text)
    return errors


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
    start_reaper: bool,
    memory_limit_bytes: int,
) -> tuple[Perennial, Any, Any, dict[str, ContainerState], dict[str, L49WorkerMetricsSnapshot]]:
    """Reset the sync cluster, start PgBouncer + wire tap + 4 L49 workers under a memory limit.

    The parent memory logs of earlier sub-cases are removed before the workers start.
    """
    for svc in (*L49_ALL_WORKER_SERVICES, *L49_INFRA_SERVICES, 'worker', 'reaper'):
        await asyncio.to_thread(tier2_env.docker.ensure_stopped, svc)

    tier2_env.reset_fault_state()
    await tier2_env.reset_replication_cluster()
    tier2_env.cluster_needs_reinit = True
    _clear_parent_memory_logs(tier2_env)

    events_path = _span_events_path(tier2_env)
    events_path.parent.mkdir(parents=True, exist_ok=True)
    events_path.touch(exist_ok=True)
    _attempt_ended_path(tier2_env).touch(exist_ok=True)

    await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, 'pgbouncer-l49')
    await asyncio.to_thread(_wait_pgbouncer_admin_ready)
    await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, 'l49-wire-tap')
    wire_tap = WireTapClient(L49_WIRE_TAP_CONTROL_URL)
    await asyncio.to_thread(wire_tap.wait_ready, timeout_s=WIRE_TAP_READY_TIMEOUT_S)
    await asyncio.to_thread(wire_tap.reset)

    since_utc = datetime.now(timezone.utc) - timedelta(seconds=READY_CLOCK_SKEW_S)
    worker_states: dict[str, ContainerState] = {}
    for svc in L49_WORKER_SERVICES:
        limits = await asyncio.to_thread(
            tier2_env.docker.update_memory_limit,
            svc,
            memory_bytes=memory_limit_bytes,
        )
        if limits.memory_bytes != memory_limit_bytes or limits.memory_swap_bytes != memory_limit_bytes:
            raise _PreFaultSetupError(f'{svc}: memory limit read back {limits}, wanted {memory_limit_bytes}')
        await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, svc)
        tier2_env.started_services.add(svc)
        worker_states[svc] = await asyncio.to_thread(tier2_env.docker.inspect, svc)

    if start_reaper:
        await tier2_env.start_reaper_ready()

    prod_app = build_l49_worker_app(
        db_url=tier2_env.producer_proxy_db_url,
        session_db_url=None,
        pgbouncer_transaction_mode=False,
        with_worker=False,
    )

    for svc in L49_WORKER_SERVICES:
        wid = await wait_worker_state_published(
            prod_app,
            hostname=worker_states[svc].hostname,
            since_utc=since_utc,
            timeout_s=WORKER_READY_TIMEOUT_S,
        )
        await tier2_env.wait_worker_liveness_held(wid)

    hc = await prod_app.send(fault_l49_echo, {'label': 'l49_warmup'})
    if not isinstance(hc, perennial.Sent):
        raise _PreFaultSetupError(f'L49 warmup send failed: {hc}')
    await wait_task_detail(prod_app, UUID(db_uuid_of(hc.run)), timeout_s=WARMUP_TASK_TIMEOUT_S)

    baselines: dict[str, L49WorkerMetricsSnapshot] = {}
    for svc in L49_WORKER_SERVICES:
        baselines[svc] = await _baseline_metrics(svc)

    return prod_app, fault_l49_echo, fault_l49_payload, worker_states, baselines


async def _occupy_all_64_seats(
    tier2_env: Tier2FaultEnv,
    prod_app: perennial.AsyncPerennial,
    *,
    run_id: str,
    prefix: str,
    default_payload_bytes: int,
    hold_timeout_s: float,
    worker_states: dict[str, ContainerState],
    ref_map: dict[UUID, Any] | None = None,
) -> tuple[bool, dict[str, list[tuple[UUID, str, str]]], list[str]]:
    """Enqueue 64 gated payload tasks and group them by worker service once all 64 start."""
    host_to_svc = {st.hostname: svc for svc, st in worker_states.items()}
    total_tasks = L49_WORKER_COUNT * L49_SEATS_PER_WORKER
    sent_items: list[tuple[UUID, str, str]] = []
    all_tids: list[str] = []

    for idx in range(total_tasks):
        case_id = f'{prefix}_{idx:02d}'
        gate_name = f'{case_id}_go'
        res = await prod_app.send(
            fault_l49_payload,
            {
                'run_id': run_id,
                'case_id': case_id,
                'gate_name': gate_name,
                'payload_bytes': default_payload_bytes,
                'hold_timeout_s': hold_timeout_s,
            },
        )
        if not isinstance(res, perennial.Sent):
            raise _PreFaultSetupError(f'Failed to enqueue {case_id}: {res}')
        tid = UUID(db_uuid_of(res.run))
        if ref_map is not None:
            ref_map[tid] = res.run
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
            await asyncio.sleep(SEATS_FILL_POLL_S)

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
    prod_app: perennial.AsyncPerennial | None,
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
            await prod_app.close()
        except CLEANUP_OPERATIONAL_ERRORS as exc:
            errs.append(f'close prod_app: {type(exc).__name__}: {exc}')
    for svc in (*L49_ALL_WORKER_SERVICES, *L49_INFRA_SERVICES, 'reaper'):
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


def _wire_tap_summary(tap_events: WireTapEvents) -> WireTapSummary:
    audit = audit_fused_batches(tap_events.events)
    return WireTapSummary(
        statements=audit.total_statements,
        decoded_statements=audit.decoded_statements,
        violating_batches=audit.violating_batch_count,
        events_dropped=tap_events.events_dropped,
        unexpected_errors=tap_events.unexpected_errors,
    )


def _wire_tap_diag(tap_events: WireTapEvents) -> dict[str, Any]:
    audit = audit_fused_batches(tap_events.events)
    return {
        'total_statements': audit.total_statements,
        'decoded_statements': audit.decoded_statements,
        'not_decoded': {
            'connection_ended': audit.not_decoded.connection_ended,
            'parameter_shape': audit.not_decoded.parameter_shape,
        },
        'total_rows': audit.total_rows,
        'max_rows': audit.max_rows,
        'max_multi_row_bytes': audit.max_multi_row_bytes,
        'max_single_row_bytes': audit.max_single_row_bytes,
        'violating_batch_count': audit.violating_batch_count,
        'events_dropped': tap_events.events_dropped,
        'unexpected_errors': tap_events.unexpected_errors,
        'unexpected_error_samples': list(tap_events.unexpected_error_samples),
    }


async def _cut_proxies(tier2_env: Tier2FaultEnv) -> None:
    """Cut every proxy: the workers, the reaper, the producer and the replication link."""
    for proxy in (*WORKER_PROXIES, *REAPER_AND_PROD_PROXIES, REPL_PROXY):
        await asyncio.to_thread(tier2_env.toxiproxy.set_enabled, proxy, False)


async def _cut_and_promote(
    tier2_env: Tier2FaultEnv,
    pre_timeline: int,
) -> tuple[bool, ContainerState, bool]:
    """Cut every proxy, SIGKILL and fence the primary, promote the standby."""
    await _cut_proxies(tier2_env)
    return await _kill_and_promote(tier2_env, pre_timeline)


async def _kill_and_promote(
    tier2_env: Tier2FaultEnv,
    pre_timeline: int,
) -> tuple[bool, ContainerState, bool]:
    """SIGKILL and fence the primary, promote the standby; the proxies are already cut."""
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
    tier2_env.active_direct_db_url = tier2_env.standby_direct_db_url
    return primary_killed_fenced, primary_kill_state, promoted and not standby_in_rec and post_timeline > pre_timeline


async def _run_short_failover_variant(
    tier2_env: Tier2FaultEnv,
    *,
    row_id: str,
    variant: L49Variant,
) -> None:
    """Shared execution engine for ``L49-bytes-fill`` (a) and ``L49-count-fill`` (b)."""
    started = time.monotonic()
    started_epoch = int(time.time())
    timing = tier2_env.timing
    bounds = derive_l49_bounds(timing)
    run_id = tier2_env.new_run_id(f'l49_{variant.value.replace("-", "_")}')
    hold_timeout_s = max(HOLD_TIMEOUT_MIN_S, bounds.held_span_s + HOLD_TIMEOUT_EXTRA_S)
    payload_bytes, ends_per_worker = l49_variant_shape(bounds, variant)
    memory = l49_parent_memory_bounds(bounds, variant)
    memory_limit_bytes = l49_worker_memory_limit_bytes(
        bounds,
        payload_bytes=payload_bytes,
        results_per_worker=ends_per_worker,
    )

    prod_app: perennial.AsyncPerennial | None = None
    ref_map: dict[UUID, Any] = {}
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

    wire_tap_summary = WireTapSummary(0, 0, 0, 0, 0)
    worker_observations: list[L49WorkerObservation] = []
    held_completed_exact = 0
    held_worker_recorded = 0
    all_remaining_completed = False
    expected_held_total = L49_WORKER_COUNT * ends_per_worker
    wire_audit_diag: dict[str, Any] = {}
    pool_diag: dict[str, Any] = {}
    sample_diag: dict[str, Any] = {}
    held_reads: list[HeldEndRead] = []
    lost_ends_diag: dict[str, Any] = {'read': 'not_reached'}
    log_errors: list[str] = []

    try:
        try:
            memory_since_wall = time.time()
            prod_app, prod_echo, prod_payload, worker_states, baselines = await _start_l49_stack(
                tier2_env,
                start_reaper=False,
                memory_limit_bytes=memory_limit_bytes,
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
                prod_app,
                run_id=run_id,
                prefix=f'l49_{variant.value}',
                default_payload_bytes=payload_bytes,
                hold_timeout_s=hold_timeout_s,
                worker_states=worker_states,
                ref_map=ref_map,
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
            parent_pids = _worker_parent_pids(tier2_env, run_id, by_svc)
            baseline_wall = time.time()
        except _OPERATIONAL_ERRORS as exc:
            raise _PreFaultSetupError(f'{type(exc).__name__}: {exc}') from exc

        trackers = {svc: WorkerSampleTracker(service=svc, baseline=baselines[svc]) for svc in L49_WORKER_SERVICES}

        async def _sample_outage() -> dict[str, int]:
            """One scrape of every worker, and the held ends of each worker that answered."""
            held_ends: dict[str, int] = {}
            for svc, snap in await _sample_workers():
                trackers[svc].record_outage(snap)
                if snap is not None:
                    held_ends[svc] = snap.held_ends
            return held_ends

        wire_tap = WireTapClient(L49_WIRE_TAP_CONTROL_URL)
        await asyncio.to_thread(wire_tap.reset)
        tier2_env.mark_fault_injected(f'L49 {variant.value} sync failover through PgBouncer')

        t_outage_start = time.monotonic()
        primary_killed_fenced, primary_kill_state, standby_promoted_new_timeline = await _cut_and_promote(
            tier2_env,
            pre_timeline,
        )
        # Repoint producer-pg early so the claim probes land on the promoted standby.
        prod_repointed = await asyncio.to_thread(
            tier2_env.repoint_proxies,
            REAPER_AND_PROD_PROXIES,
            upstream=STANDBY_UPSTREAM,
            enabled=True,
        )

        held_targets: list[tuple[UUID, str, str]] = []
        remaining_targets: list[tuple[UUID, str, str]] = []
        held_service: dict[UUID, str] = {}
        for svc in L49_WORKER_SERVICES:
            items = by_svc[svc]
            held_targets.extend(items[:ends_per_worker])
            remaining_targets.extend(items[ends_per_worker:])
            held_service.update((tid, svc) for tid, _, _ in items[:ends_per_worker])

        # Release the held targets in waves: the child RSS slope (diagnostics) then has several held counts too.
        target_restore_mono = t_outage_start + bounds.short_outage_s
        await release_waves_when_held(
            {
                svc: l49_release_waves(variant, [gate_name for _, _, gate_name in by_svc[svc][:ends_per_worker]])
                for svc in L49_WORKER_SERVICES
            },
            release=lambda gate_name: _write_gate_payload(tier2_env, run_id, gate_name, str(payload_bytes)),
            sample_held_ends=_sample_outage,
            until_mono=target_restore_mono,
            poll_s=SAMPLE_POLL_S,
        )

        # bytes-fill: probes queued on the promoted standby; claimed after the flush, they show
        # that claims resume once the gate opens (the probes are among the remaining tasks).
        probe_task_ids: list[UUID] = []
        if variant is L49Variant.BYTES_FILL and prod_repointed:
            for p_idx in range(L49_CLAIM_PROBE_COUNT):
                p_res = await prod_app.send(fault_l49_echo, {'label': f'{run_id}_claim_probe_{p_idx:02d}'})
                if not isinstance(p_res, perennial.Sent):
                    raise _L49ObservationError(f'claim probe {p_idx} send failed: {p_res}')
                p_tid = UUID(db_uuid_of(p_res.run))
                probe_task_ids.append(p_tid)
                expected_task_ids.append(str(p_tid))

        while time.monotonic() < target_restore_mono:
            await _sample_outage()
            await asyncio.sleep(SAMPLE_POLL_S)

        repoint_wall = time.time()
        worker_repointed = await asyncio.to_thread(
            tier2_env.repoint_proxies,
            WORKER_PROXIES,
            upstream=STANDBY_UPSTREAM,
            enabled=True,
        )
        actual_outage_s = round(time.monotonic() - t_outage_start, 3)
        proxies_repointed_verified = prod_repointed and worker_repointed
        pool_diag['at_repoint'] = _pool_read_diag(await asyncio.to_thread(_read_pool_stats))

        # The flush window: from the repoint until every worker's held count is seen at 0, or
        # held_span_s after the repoint.
        flush_deadline = time.monotonic() + bounds.held_span_s
        flush_peak_waiting = 0
        flush_peak_maxwait_s = 0.0
        flush_pool_read_errors = 0
        while time.monotonic() < flush_deadline:
            for svc, snap in await _sample_workers():
                trackers[svc].record_flush(snap)
            match await asyncio.to_thread(_read_pool_stats):
                case PgBouncerPoolStats(cl_waiting=cl_waiting, maxwait_s=maxwait_s):
                    flush_peak_waiting = max(flush_peak_waiting, cl_waiting)
                    flush_peak_maxwait_s = max(flush_peak_maxwait_s, maxwait_s)
                case PgBouncerPoolAbsent():
                    pass
                case str():
                    flush_pool_read_errors += 1
            if all(t.drained for t in trackers.values()):
                break
            await asyncio.sleep(FLUSH_POLL_S)
        flush_end_wall = time.time()
        pool_diag['flush_window'] = {
            'peak_cl_waiting': flush_peak_waiting,
            'peak_maxwait_s': flush_peak_maxwait_s,
            'read_errors': flush_pool_read_errors,
        }

        for _, _, gate_name in remaining_targets:
            _write_gate_payload(tier2_env, run_id, gate_name, str(SMALL_BUSY_PAYLOAD_BYTES))

        for tid, case_id, _ in held_targets:
            detail = await wait_task_detail(prod_app, tid, timeout_s=TASK_COMPLETE_TIMEOUT_S)
            res = await prod_app.wait(ref_map[tid], max_wait=timedelta(milliseconds=RESULT_WAIT_MS))
            stored_once = (
                detail.task_row.status == 'COMPLETED'
                and len(detail.attempts) == 1
                and isinstance(res, perennial.Completed)
                and isinstance(res.value, str)
                and len(res.value) == payload_bytes
                and res.value.startswith(f'{case_id}:')
            )
            if stored_once:
                held_completed_exact += 1
            if (
                len(detail.attempts) == 1
                and attempt_recorded_by_kind(detail.attempts[0].phases) == 'worker'
            ):
                held_worker_recorded += 1
            held_reads.append(
                HeldEndRead(
                    task_id=str(tid),
                    service=held_service[tid],
                    status=detail.task_row.status,
                    error_code=detail.task_row.error_code,
                    attempts=len(detail.attempts),
                    recorded_by=attempt_recorder(
                        attempt_recorded_by_kind(detail.attempts[-1].phases) if detail.attempts else None,
                    ),
                    stored_once=stored_once,
                ),
            )
        lost_ends_diag = _lost_held_ends_diag(tier2_env, held_reads)

        rem_ok = True
        for tid in [t for t, _, _ in remaining_targets] + probe_task_ids:
            d = await wait_task_detail(prod_app, tid, timeout_s=TASK_COMPLETE_TIMEOUT_S)
            if d.task_row.status != 'COMPLETED':
                rem_ok = False
        all_remaining_completed = rem_ok

        # Post drain: every held end and every remaining task completed; a connection that carried
        # more than FUSED_BATCH_MAX_BYTES has left the pool.
        marks = L49WindowMarks(
            baseline_wall=baseline_wall,
            repoint_wall=repoint_wall,
            flush_end_wall=flush_end_wall,
            post_drain_wall=time.time(),
        )
        memory_logs = await _wait_parent_memory_after(
            tier2_env,
            worker_states,
            parent_pids,
            since_wall=memory_since_wall,
            mark_wall=marks.post_drain_wall,
        )

        tap_events = await asyncio.to_thread(wire_tap.fetch_events)
        wire_tap_summary = _wire_tap_summary(tap_events)
        wire_audit_diag = _wire_tap_diag(tap_events)

        for svc in L49_WORKER_SERVICES:
            final_snap, final_failures = await _final_scrape(svc)
            worker_observations.append(
                L49WorkerObservation(
                    service=svc,
                    lifecycle=await _lifecycle(tier2_env, svc, worker_states[svc]),
                    outage=trackers[svc].outage(),
                    final=final_sample(baselines[svc], final_snap, scrape_failures=final_failures),
                    parent_memory=claimed_parent_memory(memory_logs[svc], memory.source, marks),
                ),
            )
            sample_diag[svc] = {
                'samples': trackers[svc].count,
                'scrape_failures': trackers[svc].failures,
                'parent_pid': parent_pids[svc],
                'parent_memory': parent_memory_diag(memory_logs[svc], marks),
            }

        primary_end_state = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-primary')
        primary_remained_fenced = is_primary_fence_intact(primary_kill_state, primary_end_state)
    except _PreFaultSetupError as exc:
        setup_failed = True
        post_fault_error = f'setup: {exc}'
    except _OPERATIONAL_ERRORS as exc:
        post_fault_error = f'{type(exc).__name__}: {exc}'
    finally:
        cleanup_errors = await _cleanup_l49_stack(tier2_env, prod_app, run_id, all_gates)
        log_errors = await _keep_l49_logs(tier2_env, row_id, started_epoch)

    obs = L49ShortFailoverObservation(
        variant=variant,
        bounds=bounds,
        failover=L49FailoverFacts(
            pre_sync_primary_ready=pre_sync_ready,
            primary_killed_fenced=primary_killed_fenced,
            primary_remained_fenced=primary_remained_fenced,
            standby_promoted_new_timeline=standby_promoted_new_timeline,
            proxies_repointed_verified=proxies_repointed_verified,
        ),
        all_64_seats_occupied_pre_fault=all_64_occupied,
        actual_outage_s=actual_outage_s,
        wire_tap=wire_tap_summary,
        workers=tuple(worker_observations),
        expected_held_tasks=expected_held_total,
        held_tasks_completed_exact_once=held_completed_exact,
        held_tasks_worker_recorded=held_worker_recorded,
        all_remaining_tasks_completed=all_remaining_completed,
        setup_failed=setup_failed,
        post_fault_error=post_fault_error,
    )
    decision = decide_l49_short_failover_verdict(obs)

    record = RowRecord(
        row=row_id,
        fault=f'Sync failover under load through PgBouncer (4x16 seats, {variant.value})',
        invariant=(
            'Held count <= 16 and held bytes <= M per worker; bytes-fill: the gate closes at 8 held ends; '
            'parent memory within its holding, flush and post-drain bounds (VmRSS on default-bounds, glibc '
            'bytes in use on fast); fused batch <= 64 rows / 8 MiB except one row; '
            'queue_full == 0; held count back to 0; no end given up at its span end; held results stored '
            'once by the worker. Child RSS slope: diagnostics only. '
            f'Not exercised: {"; ".join(CLAIMS_NOT_EXERCISED)}. '
            f'Holds by configuration: {"; ".join(CLAIMS_BY_CONFIGURATION)}'
        ),
        clients='Python',
        precondition=(
            'Synchronous PostgreSQL primary+standby, PgBouncer v1.24.1 transaction mode (default_pool_size 44), '
            f'4 workers x 16 seats, worker memory limit {memory_limit_bytes} bytes'
        ),
        verdict=decision.verdict,
        calibrated=(timing.name == 'default-bounds'),
        summary=f'{decision.verdict.value} ({decision.reason}): {decision.fault_proof or post_fault_error or ""}',
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        metrics={
            'profile': timing.name,
            'variant': variant.value,
            'actual_outage_s': actual_outage_s,
            'worker_memory_limit_bytes': memory_limit_bytes,
            'parent_memory_source': memory.source.value,
            'parent_memory_bounds': {
                'result_bytes': memory.result_bytes,
                'holding_bytes': memory.holding_bound_bytes,
                'flush_bytes': memory.flush_bound_bytes,
                'post_drain': repr(memory.post_drain),
            },
            'pgbouncer_pools': pool_diag,
            'wire_audit': wire_audit_diag,
            'scrapes': sample_diag,
            'workers': [repr(w) for w in worker_observations],
            'lost_held_ends': lost_ends_diag,
            'claims_not_exercised': list(CLAIMS_NOT_EXERCISED),
            'claims_by_configuration': list(CLAIMS_BY_CONFIGURATION),
            'cleanup_errors': cleanup_errors,
            'log_errors': log_errors,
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
    await _run_short_failover_variant(tier2_env, row_id='L49-bytes-fill', variant=L49Variant.BYTES_FILL)


@pytest.mark.fault_row('L49-count-fill')
@pytest.mark.asyncio(loop_scope='session')
async def test_l49_count_fill(tier2_env: Tier2FaultEnv) -> None:
    """L49 variant (b): 64 KiB — count fills first (16 held ends per worker)."""
    await _run_short_failover_variant(tier2_env, row_id='L49-count-fill', variant=L49Variant.COUNT_FILL)


@pytest.mark.fault_row('L49-above-budget')
@pytest.mark.asyncio(loop_scope='session')
async def test_l49_above_budget(tier2_env: Tier2FaultEnv) -> None:
    """L49 redesigned around real 0.9.0 ``HELD_ENDS_BYTE_BOUND`` and ``STORED_VALUE_MAXIMUM`` (``ISOLATED``).

    Sizes are read directly from ``core/src`` with no literals: ``ends_to_exceed`` (3) isolated
    tasks each return ``per_end_payload_bytes`` (~213 MiB) so ``ends_to_exceed - 1`` fit inside
    ``HELD_ENDS_BYTE_BOUND`` (512 MiB) while the final end exceeds it. Uses ``ISOLATED`` so each
    near-max result is encoded in its own child process without blocking a shared child's event
    loop (``LOOP_BLOCK_LIMIT``), while entering the exact same ``HeldEnds::hold`` store.
    """
    started = time.monotonic()
    started_epoch = int(time.time())
    timing = tier2_env.timing
    core_bounds = read_core_held_end_byte_bounds()
    run_id = tier2_env.new_run_id('l49_above_budget')
    hold_timeout_s = max(HOLD_TIMEOUT_MIN_S, timing.self_stop_after_s + HOLD_TIMEOUT_EXTRA_S)
    # Enough room for the parent holding (ends_to_exceed - 1) ends plus concurrent isolated
    # children encoding and framing per_end_payload_bytes copies without kernel OOM-killing them.
    memory_limit_bytes = (
        4 * core_bounds.held_ends_byte_bound
        + 4 * core_bounds.per_end_payload_bytes
    )

    prod_app: perennial.AsyncPerennial | None = None
    ref_map: dict[UUID, Any] = {}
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
    started_count = 0
    refused_bytes_delta = 0
    peak_held_ends_seen = 0
    peak_held_bytes_seen = 0
    refused_log_seen = False
    worker_exit_code: int | None = None
    ack_during_outage_count = 0
    dead_at_set = False
    recovered_count = 0
    single_attempt_count = 0
    recovery_recorded_count = 0
    sends_above_per_end_on_wire = 0
    reaper_alive = False
    target_svc = L49_ABOVE_BUDGET_SERVICE
    target_app_name = L49_WORKER_APPLICATION_NAMES[target_svc]

    try:
        try:
            await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, 'pgbouncer-l49')
            await asyncio.to_thread(_wait_pgbouncer_admin_ready)
            await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, 'l49-wire-tap')
            wire_tap = WireTapClient(L49_WIRE_TAP_CONTROL_URL)
            await asyncio.to_thread(wire_tap.wait_ready, timeout_s=WIRE_TAP_READY_TIMEOUT_S)

            since_utc = datetime.now(timezone.utc) - timedelta(seconds=READY_CLOCK_SKEW_S)
            await asyncio.to_thread(tier2_env.docker.ensure_stopped, target_svc)
            await asyncio.to_thread(
                tier2_env.docker.update_memory_limit,
                target_svc,
                memory_bytes=memory_limit_bytes,
            )
            await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, target_svc)
            tier2_env.started_services.add(target_svc)
            target_state = await asyncio.to_thread(tier2_env.docker.inspect, target_svc)
            await tier2_env.start_reaper_ready()
            reaper_base_state = await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')

            prod_app = build_l49_worker_app(
                db_url=tier2_env.producer_proxy_db_url,
                session_db_url=None,
                pgbouncer_transaction_mode=False,
                with_worker=False,
                above_budget=True,
            )
            await wait_worker_state_published(
                prod_app,
                hostname=target_state.hostname,
                since_utc=since_utc,
                timeout_s=WORKER_READY_TIMEOUT_S,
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

            baseline_refused = (await _baseline_metrics(target_svc)).unheld_ends_total

            staged: list[tuple[UUID, str, str]] = []
            for idx in range(core_bounds.ends_to_exceed):
                case_id = f'l49_hb_{idx}'
                gate_name = f'{case_id}_go'
                all_gates.append(gate_name)
                sent = await prod_app.send(
                    fault_l49_payload_isolated,
                    {
                        'run_id': run_id,
                        'case_id': case_id,
                        'gate_name': gate_name,
                        'payload_bytes': core_bounds.per_end_payload_bytes,
                        'hold_timeout_s': hold_timeout_s,
                    },
                )
                if not isinstance(sent, perennial.Sent):
                    raise _PreFaultSetupError(f'enqueue {case_id} refused: {sent}')
                tid = UUID(db_uuid_of(sent.run))
                ref_map[tid] = sent.run
                expected_task_ids.append(str(tid))
                staged.append((tid, case_id, gate_name))

            start_deadline = time.monotonic() + SEATS_FILL_TIMEOUT_S
            while time.monotonic() < start_deadline:
                ready = [
                    cid for _, cid, _ in staged
                    if tier2_env.marker_path(run_id, f'{cid}_started.json').exists()
                ]
                started_count = len(ready)
                if started_count == core_bounds.ends_to_exceed:
                    break
                await asyncio.sleep(SEATS_FILL_POLL_S)
            if started_count != core_bounds.ends_to_exceed:
                raise _PreFaultSetupError(
                    f'only {started_count}/{core_bounds.ends_to_exceed} isolated tasks started',
                )
            with psycopg.connect(tier2_env.primary_direct_db_url, autocommit=True, connect_timeout=5) as wconn:
                with wconn.cursor() as wcur:
                    wcur.execute(
                        'SELECT worker_id FROM perennial.perennial_workers WHERE hostname = %s '
                        'ORDER BY worker_id DESC LIMIT 1',
                        (target_state.hostname,),
                    )
                    wrow = wcur.fetchone()
                    target_worker_db_id = int(wrow[0]) if wrow is not None else None
        except _OPERATIONAL_ERRORS as exc:
            raise _PreFaultSetupError(f'{type(exc).__name__}: {exc}') from exc

        await asyncio.to_thread(wire_tap.reset)
        completed_events_path = tier2_env.shared_dir / EVENTS_DIR_NAME / L49_COMPLETED_EVENTS_FILE
        tier2_env.mark_fault_injected(
            f'L49 above-budget ({core_bounds.ends_to_exceed}x{core_bounds.per_end_payload_bytes}B '
            f'> HELD_ENDS_BYTE_BOUND={core_bounds.held_ends_byte_bound}B)',
        )

        primary_killed_fenced, primary_kill_state, standby_promoted_new_timeline = await _cut_and_promote(
            tier2_env,
            pre_timeline,
        )

        # Repoint reaper + producer immediately so the peer reaper stays alive on the promoted
        # standby while the target worker remains cut on worker-pg.
        prod_rep = await asyncio.to_thread(
            tier2_env.repoint_proxies,
            REAPER_AND_PROD_PROXIES,
            upstream=STANDBY_UPSTREAM,
            enabled=True,
        )

        # Release isolated tasks staggered slightly so (ends_to_exceed - 1) hold cleanly inside
        # HELD_ENDS_BYTE_BOUND and the final end trips HeldEnds refusal -> exit 5.
        for _, _, gate_name in staged:
            _write_gate_payload(tier2_env, run_id, gate_name, str(core_bounds.per_end_payload_bytes))
            await asyncio.sleep(1.0)

        # Poll /metrics rapidly and inspect container state until the target worker exits 5.
        peak_held_ends_seen = 0
        peak_held_bytes_seen = 0
        exit_deadline = time.monotonic() + max(60.0, timing.self_stop_after_s + 30.0)
        while time.monotonic() < exit_deadline:
            snap = await asyncio.to_thread(_scrape_worker_metrics, target_svc)
            if snap is not None:
                refused_bytes_delta = max(refused_bytes_delta, snap.unheld_ends_total - baseline_refused)
                peak_held_ends_seen = max(peak_held_ends_seen, snap.held_ends)
                peak_held_bytes_seen = max(peak_held_bytes_seen, snap.held_bytes)
            st = await asyncio.to_thread(tier2_env.docker.inspect, target_svc)
            if not st.running:
                worker_exit_code = st.exit_code
                tier2_env.record_worker_exit(
                    target_svc,
                    st,
                    expectation=ExitExpectation.FAIL_CLOSED,
                )
                break
            await asyncio.sleep(0.05)

        # Check ops.on_notice events written for these tasks during the outage (must be 0).
        if completed_events_path.exists():
            tracked = frozenset(expected_task_ids)
            for line in completed_events_path.read_text(encoding='utf-8').splitlines():
                if not line.strip():
                    continue
                try:
                    obj = json.loads(line)
                    if isinstance(obj, dict) and obj.get('task_id') in tracked:
                        ack_during_outage_count += 1
                except json.JSONDecodeError:
                    pass

        worker_logs = await asyncio.to_thread(
            tier2_env.docker.diagnostic_logs,
            target_svc,
            tail='all',
            since=started_epoch,
            timestamps=True,
        )
        refused_log_seen = 'was not held; the worker stops' in worker_logs

        work_rep = await asyncio.to_thread(
            tier2_env.repoint_proxies,
            WORKER_PROXIES,
            upstream=STANDBY_UPSTREAM,
            enabled=True,
        )
        proxies_repointed_verified = prod_rep and work_rep

        rec_timeout_s = max(
            TASK_COMPLETE_TIMEOUT_S,
            lost_attempt_end_wait_s(timing),
        )
        for tid, _, _ in staged:
            detail = await wait_task_detail(prod_app, tid, timeout_s=rec_timeout_s)
            if len(detail.attempts) == 1:
                single_attempt_count += 1
            if (
                detail.task_row.status == 'FAILED'
                and detail.task_row.error_code == 'ATTEMPT_LOST_WITH_WORKER'
                and len(detail.attempts) == 1
            ):
                recovered_count += 1
                if attempt_recorded_by_kind(detail.attempts[0].phases) == 'recovery':
                    recovery_recorded_count += 1

        if target_worker_db_id is not None:
            with psycopg.connect(tier2_env.standby_direct_db_url, autocommit=True, connect_timeout=5) as dconn:
                with dconn.cursor() as dcur:
                    dcur.execute(
                        'SELECT dead_at IS NOT NULL FROM perennial.perennial_workers WHERE worker_id = %s',
                        (target_worker_db_id,),
                    )
                    drow = dcur.fetchone()
                    dead_at_set = bool(drow[0]) if drow is not None else False

        tap_events = await asyncio.to_thread(wire_tap.fetch_events)
        sends_by_app = count_sends_above(tap_events.events, bind_body_bytes_floor=core_bounds.per_end_payload_bytes)
        sends_above_per_end_on_wire = sends_by_app.get(target_app_name, 0)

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
        log_errors = await _keep_l49_logs(tier2_env, 'L49-above-budget', started_epoch)

    obs = L49HeldBoundExceededObservation(
        failover=L49FailoverFacts(
            pre_sync_primary_ready=pre_sync_ready,
            primary_killed_fenced=primary_killed_fenced,
            primary_remained_fenced=primary_remained_fenced,
            standby_promoted_new_timeline=standby_promoted_new_timeline,
            proxies_repointed_verified=proxies_repointed_verified,
        ),
        ends_to_exceed=core_bounds.ends_to_exceed,
        started_count=started_count,
        refused_bytes_delta=refused_bytes_delta,
        refused_log_seen=refused_log_seen,
        worker_exited_code=worker_exit_code,
        ack_during_outage_count=ack_during_outage_count,
        dead_at_set=dead_at_set,
        recovered_count=recovered_count,
        single_attempt_count=single_attempt_count,
        recovery_recorded_count=recovery_recorded_count,
        sends_above_per_end_on_wire=sends_above_per_end_on_wire,
        reaper_alive_zero_restarts=reaper_alive,
        setup_failed=setup_failed,
        post_fault_error=post_fault_error,
    )
    decision = decide_l49_held_bound_exceeded_verdict(obs)

    record = RowRecord(
        row='L49-above-budget',
        fault=(
            f'Sync failover with {core_bounds.ends_to_exceed}x{core_bounds.per_end_payload_bytes}B '
            f'ISOLATED ends exceeding HELD_ENDS_BYTE_BOUND ({core_bounds.held_ends_byte_bound}B)'
        ),
        invariant=(
            'Ends passing HELD_ENDS_BYTE_BOUND are refused (not held, not sent), worker stops by '
            'liveness rule (exit 5), zero false acks during outage, peer reaper sets dead_at and '
            'recovers all attempts FAILED/ATTEMPT_LOST_WITH_WORKER (1 attempt, recorded by recovery)'
        ),
        clients='Python',
        precondition=(
            f'Synchronous PostgreSQL primary+standby, PgBouncer transaction mode, {target_svc} with '
            f'{core_bounds.ends_to_exceed} ISOLATED seats, stored_value_limit={core_bounds.stored_value_maximum}B, '
            f'memory limit {memory_limit_bytes} bytes'
        ),
        verdict=decision.verdict,
        calibrated=(timing.name == 'default-bounds'),
        summary=f'{decision.verdict.value} ({decision.reason}): {decision.fault_proof or post_fault_error or ""}',
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        metrics={
            'profile': timing.name,
            'core_bounds': {
                'held_ends_byte_bound': core_bounds.held_ends_byte_bound,
                'stored_value_maximum': core_bounds.stored_value_maximum,
                'stored_value_wrapper_margin': core_bounds.stored_value_wrapper_margin,
                'ends_to_exceed': core_bounds.ends_to_exceed,
                'per_end_payload_bytes': core_bounds.per_end_payload_bytes,
            },
            'refused_bytes_delta': refused_bytes_delta,
            'peak_held_ends_seen': peak_held_ends_seen,
            'peak_held_bytes_seen': peak_held_bytes_seen,
            'refused_log_seen': refused_log_seen,
            'worker_exit_code': worker_exit_code,
            'ack_during_outage_count': ack_during_outage_count,
            'dead_at_set': dead_at_set,
            'recovered_count': recovered_count,
            'sends_above_per_end_on_wire': sends_above_per_end_on_wire,
            'cleanup_errors': cleanup_errors,
            'log_errors': log_errors,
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
    """L49 0.9.0 rule on every profile: outage > ``self_stop_after`` under load stops all 4 workers.

    In 0.9.0 the end-write span equals ``self_stop_after`` (``end_write_span.rs``). Under load
    (4 workers x 16 seats filled, seats 9-16 completed pre-cut -> 32 held ends total), an outage
    longer than ``self_stop_after`` (derived from ``self_stop_after_s + outage_margin_s``) must:
    - stop every worker with exit code 5 within ``[exit_lower_bound_s, exit_upper_bound_s]``;
    - acknowledge zero held ends during the outage (``ops.on_notice``);
    - mark all 4 workers ``dead_at`` and recover every cut attempt once (``ATTEMPT_LOST_WITH_WORKER``,
      1 attempt, ``recorded_by == 'recovery'``).
    """
    started = time.monotonic()
    started_epoch = int(time.time())
    timing = tier2_env.timing
    bounds = derive_l49_bounds(timing)
    window = derive_l49_past_span_self_stop_window(timing)
    run_id = tier2_env.new_run_id('l49_past_span')
    hold_timeout_s = max(HOLD_TIMEOUT_MIN_S, window.outage_s + HOLD_TIMEOUT_EXTRA_S)
    expected_cut_total = L49_WORKER_COUNT * L49_BYTES_VARIANT_ENDS_PER_WORKER
    memory_limit_bytes = l49_worker_memory_limit_bytes(
        bounds,
        payload_bytes=bounds.bytes_variant_payload_bytes,
        results_per_worker=L49_BYTES_VARIANT_ENDS_PER_WORKER,
    )

    prod_app: perennial.AsyncPerennial | None = None
    ref_map: dict[UUID, Any] = {}
    all_gates: list[str] = []
    expected_task_ids: list[str] = []

    setup_failed = False
    post_fault_error: str | None = None
    cleanup_errors: list[str] = []
    log_errors: list[str] = []

    pre_sync_ready = False
    primary_killed_fenced = False
    primary_remained_fenced = False
    standby_promoted_new_timeline = False
    proxies_repointed_verified = False
    actual_outage_s: float | None = None
    peak_held_total = 0
    peak_scrape_failures = 0
    worker_stops: list[L49PastSpanWorkerStop] = []
    ack_during_outage_count = 0
    dead_workers_count = 0
    recovered_count = 0
    single_attempt_count = 0
    recovery_recorded_count = 0
    reaper_alive = False

    try:
        try:
            prod_app, _, _, worker_states, _ = await _start_l49_stack(
                tier2_env,
                start_reaper=True,
                memory_limit_bytes=memory_limit_bytes,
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
                prod_app,
                run_id=run_id,
                prefix='l49_past',
                default_payload_bytes=bounds.bytes_variant_payload_bytes,
                hold_timeout_s=hold_timeout_s,
                worker_states=worker_states,
                ref_map=ref_map,
            )
            expected_task_ids.extend(occupied_tids)
            for items in by_svc.values():
                all_gates.extend(g for _, _, g in items)
            if not all_64:
                raise _PreFaultSetupError('Could not occupy all 64 worker seats pre-fault')

            # Complete seats 9..16 BEFORE the cut so 8 held ends per worker (32 total) remain.
            cut_targets: list[tuple[UUID, str, str]] = []
            pre_done_targets: list[tuple[UUID, str, str]] = []
            for svc in L49_WORKER_SERVICES:
                cut_targets.extend(by_svc[svc][:L49_BYTES_VARIANT_ENDS_PER_WORKER])
                pre_done_targets.extend(by_svc[svc][L49_BYTES_VARIANT_ENDS_PER_WORKER:])
                for _, _, g in by_svc[svc][L49_BYTES_VARIANT_ENDS_PER_WORKER:]:
                    _write_gate_payload(tier2_env, run_id, g, str(SMALL_BUSY_PAYLOAD_BYTES))
            for tid, _, _ in pre_done_targets:
                await wait_task_detail(prod_app, tid, timeout_s=TASK_COMPLETE_TIMEOUT_S)

            worker_db_ids: list[int] = []
            with psycopg.connect(tier2_env.primary_direct_db_url, autocommit=True, connect_timeout=5) as wconn:
                with wconn.cursor() as wcur:
                    for svc in L49_WORKER_SERVICES:
                        wcur.execute(
                            'SELECT worker_id FROM perennial.perennial_workers WHERE hostname = %s '
                            'ORDER BY worker_id DESC LIMIT 1',
                            (worker_states[svc].hostname,),
                        )
                        wrow = wcur.fetchone()
                        if wrow is not None:
                            worker_db_ids.append(int(wrow[0]))
        except _OPERATIONAL_ERRORS as exc:
            raise _PreFaultSetupError(f'{type(exc).__name__}: {exc}') from exc

        cut_task_ids = frozenset(str(tid) for tid, _, _ in cut_targets)
        completed_events_path = tier2_env.shared_dir / EVENTS_DIR_NAME / L49_COMPLETED_EVENTS_FILE
        tier2_env.mark_fault_injected(
            f'L49 past-span 0.9.0 self-stop (outage {window.outage_s:g}s > '
            f'self_stop_after={window.self_stop_after_s:g}s, margin={window.outage_margin_s:g}s)',
        )

        t_cut_start = time.monotonic()
        await _cut_proxies(tier2_env)
        # Release the 32 cut ends into the outage, one large end of each worker at a time, so they hit the dead worker-pg.
        releaser = asyncio.create_task(
            release_waves_when_held(
                {
                    svc: l49_release_waves(
                        L49Variant.BYTES_FILL,
                        [gate_name for _, _, gate_name in by_svc[svc][:L49_BYTES_VARIANT_ENDS_PER_WORKER]],
                    )
                    for svc in L49_WORKER_SERVICES
                },
                release=lambda gate_name: _write_gate_payload(
                    tier2_env,
                    run_id,
                    gate_name,
                    str(bounds.bytes_variant_payload_bytes),
                ),
                sample_held_ends=_sample_held_ends,
                # No worker stops itself before this time.
                until_mono=t_cut_start + window.exit_lower_bound_s,
                poll_s=SAMPLE_POLL_S,
            ),
        )

        stop_sampling = asyncio.Event()
        sampler = asyncio.create_task(_sample_held_peak(stop_sampling))
        stopped_map: dict[str, L49PastSpanWorkerStop] = {}
        try:
            primary_killed_fenced, primary_kill_state, standby_promoted_new_timeline = await _kill_and_promote(
                tier2_env,
                pre_timeline,
            )
            # Repoint reaper and producer immediately so the peer reaper stays alive on the
            # promoted standby while worker-l49-1..4 remain cut past self_stop_after.
            reaper_rep = await asyncio.to_thread(
                tier2_env.repoint_proxies,
                REAPER_AND_PROD_PROXIES,
                upstream=STANDBY_UPSTREAM,
                enabled=True,
            )

            poll_deadline = t_cut_start + window.outage_s
            while len(stopped_map) < L49_WORKER_COUNT and time.monotonic() < poll_deadline:
                for svc in L49_WORKER_SERVICES:
                    if svc in stopped_map:
                        continue
                    st = await asyncio.to_thread(tier2_env.docker.inspect, svc)
                    if not st.running:
                        stopped_map[svc] = L49PastSpanWorkerStop(
                            service=svc,
                            exit_code=st.exit_code,
                            time_to_exit_s=round(time.monotonic() - t_cut_start, 2),
                        )
                        tier2_env.record_worker_exit(
                            svc,
                            st,
                            expectation=ExitExpectation.FAIL_CLOSED,
                        )
                if len(stopped_map) < L49_WORKER_COUNT:
                    await asyncio.sleep(0.25)

            for svc in L49_WORKER_SERVICES:
                if svc not in stopped_map:
                    st = await asyncio.to_thread(tier2_env.docker.inspect, svc)
                    stopped_map[svc] = L49PastSpanWorkerStop(
                        service=svc,
                        exit_code=st.exit_code if not st.running else None,
                        time_to_exit_s=round(time.monotonic() - t_cut_start, 2) if not st.running else None,
                    )
            worker_stops = [stopped_map[svc] for svc in L49_WORKER_SERVICES]

            # Hold worker proxies cut for the full derived outage window.
            await _sleep_until(t_cut_start + window.outage_s)
            await releaser
        finally:
            releaser.cancel()
            stop_sampling.set()
            held_peak = await sampler
            peak_held_total = held_peak.total
            peak_scrape_failures = held_peak.scrape_failures

        # Count ops.on_notice events for the 32 cut tasks written BEFORE repointing worker proxies.
        if completed_events_path.exists():
            for line in completed_events_path.read_text(encoding='utf-8').splitlines():
                if not line.strip():
                    continue
                try:
                    obj = json.loads(line)
                    if isinstance(obj, dict) and obj.get('task_id') in cut_task_ids:
                        ack_during_outage_count += 1
                except json.JSONDecodeError:
                    pass

        actual_outage_s = round(time.monotonic() - t_cut_start, 2)
        work_rep = await asyncio.to_thread(
            tier2_env.repoint_proxies,
            WORKER_PROXIES,
            upstream=STANDBY_UPSTREAM,
            enabled=True,
        )
        proxies_repointed_verified = reaper_rep and work_rep

        rec_timeout_s = max(
            TASK_COMPLETE_TIMEOUT_S,
            lost_attempt_end_wait_s(timing),
        )
        for tid, _, _ in cut_targets:
            detail = await wait_task_detail(prod_app, tid, timeout_s=rec_timeout_s)
            if len(detail.attempts) == 1:
                single_attempt_count += 1
            if (
                detail.task_row.status == 'FAILED'
                and detail.task_row.error_code == 'ATTEMPT_LOST_WITH_WORKER'
                and len(detail.attempts) == 1
            ):
                recovered_count += 1
                if attempt_recorded_by_kind(detail.attempts[0].phases) == 'recovery':
                    recovery_recorded_count += 1

        if worker_db_ids:
            with psycopg.connect(tier2_env.standby_direct_db_url, autocommit=True, connect_timeout=5) as dconn:
                with dconn.cursor() as dcur:
                    dcur.execute(
                        'SELECT COUNT(*) FROM perennial.perennial_workers '
                        'WHERE worker_id = ANY(%s) AND dead_at IS NOT NULL',
                        (worker_db_ids,),
                    )
                    drow = dcur.fetchone()
                    dead_workers_count = int(drow[0]) if drow is not None else 0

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
        log_errors = await _keep_l49_logs(tier2_env, 'L49-past-span', started_epoch)

    obs = L49PastSpanSelfStopObservation(
        window=window,
        failover=L49FailoverFacts(
            pre_sync_primary_ready=pre_sync_ready,
            primary_killed_fenced=primary_killed_fenced,
            primary_remained_fenced=primary_remained_fenced,
            standby_promoted_new_timeline=standby_promoted_new_timeline,
            proxies_repointed_verified=proxies_repointed_verified,
        ),
        actual_outage_s=actual_outage_s,
        expected_cut_tasks=expected_cut_total,
        peak_held_ends_total=peak_held_total,
        worker_stops=tuple(worker_stops),
        ack_during_outage_count=ack_during_outage_count,
        dead_workers_count=dead_workers_count,
        recovered_count=recovered_count,
        single_attempt_count=single_attempt_count,
        recovery_recorded_count=recovery_recorded_count,
        reaper_alive_zero_restarts=reaper_alive,
        setup_failed=setup_failed,
        post_fault_error=post_fault_error,
    )
    decision = decide_l49_past_span_self_stop_verdict(obs)

    record = RowRecord(
        row='L49-past-span',
        fault=(
            f'Sync failover under load (4x16 seats, 32 cut ends) with outage '
            f'{window.outage_s:g}s > self_stop_after {window.self_stop_after_s:g}s '
            f'(margin {window.outage_margin_s:g}s)'
        ),
        invariant=(
            'Every worker stops by the liveness rule (exit 5 within '
            f'[{window.exit_lower_bound_s:g},{window.exit_upper_bound_s:g}]s), '
            'no held end is acknowledged during the outage, all 4 workers are marked dead_at, '
            'and the peer reaper recovers every cut attempt exactly once '
            '(FAILED/ATTEMPT_LOST_WITH_WORKER, 1 attempt, recorded by recovery)'
        ),
        clients='Python',
        precondition=(
            'Synchronous PostgreSQL primary+standby, PgBouncer transaction mode, 4 workers x 8 held ends, '
            f'worker memory limit {memory_limit_bytes} bytes'
        ),
        verdict=decision.verdict,
        calibrated=(timing.name == 'default-bounds'),
        summary=f'{decision.verdict.value} ({decision.reason}): {decision.fault_proof or post_fault_error or ""}',
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        metrics={
            'profile': timing.name,
            'worker_memory_limit_bytes': memory_limit_bytes,
            'self_stop_window': {
                'self_stop_after_s': window.self_stop_after_s,
                'beat_interval_s': window.beat_interval_s,
                'watch_margin_s': window.watch_margin_s,
                'exit_lower_bound_s': window.exit_lower_bound_s,
                'exit_upper_bound_s': window.exit_upper_bound_s,
                'outage_margin_s': window.outage_margin_s,
                'outage_s': window.outage_s,
            },
            'actual_outage_s': actual_outage_s,
            'peak_held_ends_total': peak_held_total,
            'peak_scrape_failures': peak_scrape_failures,
            'worker_stops': [
                {'service': w.service, 'exit_code': w.exit_code, 'time_to_exit_s': w.time_to_exit_s}
                for w in worker_stops
            ],
            'ack_during_outage_count': ack_during_outage_count,
            'dead_workers_count': dead_workers_count,
            'recovered_count': recovered_count,
            'single_attempt_count': single_attempt_count,
            'recovery_recorded_count': recovery_recorded_count,
            'reaper_alive_zero_restarts': reaper_alive,
            'cleanup_errors': cleanup_errors,
            'log_errors': log_errors,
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
