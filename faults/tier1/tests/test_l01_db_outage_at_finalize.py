"""Fault Rows L1-refuse, L1-blackhole, L1-pause, L1-modes, L1-lock: DB outage/lock during task finalize.

Calibrated under ``default-bounds`` (``database_outage_tolerance=tolerate(60s, 256 MiB)``,
``fail_closed_window=150s``, ``regain_bound=95s``). One independent verdict per matrix cell
under ``task-end-survives-outage`` so no cell colors another:

- ``L1-refuse`` (``task-end-survives-outage/refuse``): Toxiproxy ``enabled=False`` on
  ``worker-pg`` and ``worker-session-pg`` for ``ISOLATED`` tasks across 2s (control below
  the old 3.5s retry span), 5s, and a long refusal (``refuse_long_outage_s``: 30s inside
  the 60s declared tolerance on ``default-bounds``, 6s inside the 8s tolerance on ``fast``)
  proving survival past the old 3.5s span; proves both ``fault_worker`` and
  ``fault_worker_session`` backends connected before outage, dropped to 0 after disable,
  and still 0 before restore.
- ``L1-blackhole`` (``task-end-survives-outage/blackhole``): Toxiproxy ``timeout=0`` silent
  packet drop on ``worker-pg`` and ``worker-session-pg`` for ``ISOLATED`` (30s = 20s child
  ``FINALIZING_MARKER_END`` + 10s parent held-end window); proves both ``fault_worker`` and
  ``fault_worker_session`` backends remain open in ``pg_stat_activity`` right before restore
  (distinguishing blackhole from refuse) and ``horsies_finalize_held_ends >= 1`` during the outage.
- ``L1-pause`` (``task-end-survives-outage/pause``): ``docker pause postgres`` (frozen server,
  live TCP sockets) for ``ISOLATED`` (30s = 20s child ``FINALIZING_MARKER_END`` + 10s parent
  held-end window); proves finalize survival only (statement-deadline enforcement is verified
  separately), with two closed-result database protocol probes
  (``PostgresProbeResult.NO_ANSWER_WITHIN_TIMEOUT``) taken after returning markers and before
  unpause, and ``horsies_finalize_held_ends >= 1`` during the pause.
- ``L1-modes`` (``task-end-survives-outage/modes``): active ``refuse`` (2s control, 5s past
  old 3.5s span) across ``SHARED_ASYNC``, ``SHARED_THREAD``, and a simultaneous 64-row
  ``SHARED_ASYNC`` batch end.

Clock model and public-data window proof (every mode):
- PostgreSQL server UTC clock (``clock_timestamp()`` / ``NOW()``): ``pg_fault_start_epoch``,
  public ``TaskDetail`` attempt ``started_at``, and public terminal ``completed_at`` /
  ``failed_at``.
- Runner container wall clock (``time.time()``, single Linux Docker host ``CLOCK_REALTIME``):
  ``t_outage_start_wall`` and ``t_outage_end_wall``.
- Worker container wall clock (``time.time()``, same Linux Docker host ``CLOCK_REALTIME``):
  gate-release ``*_returning.json`` marker ``ts_wall`` (used to time the outage window after
  body return; never the sole proof of DB commit timing).
- Every sub-case requires from public data:
  1. ``attempt.started_at < pg_fault_start_epoch`` (same DB clock) and
     ``attempt.started_at < t_outage_start_wall + DB_CLOCK_SKEW_S``;
  2. public worker ``/metrics`` gauge ``horsies_finalize_held_ends >= 1`` during the outage;
  3. per-task PostgreSQL ``completed_at >= t_outage_end_wall - DB_CLOCK_SKEW_S`` (missed
     window -> ``INCONCLUSIVE``) and flush after restore ``<= db_flush_upper_bound_s``;
  4. per-task stored result equality against the expected ``l1_ok:...`` value via public
     ``TaskHandle.get_async`` and ``len(detail.attempts) == 1`` per task;
  5. zero worker restarts (``RestartCount == 0``) and clean row-end backend teardown.
"""

from __future__ import annotations

import asyncio
import http.client
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Final, assert_never

import psycopg
import pytest

from horsies import (
    Err,
    Failed,
    Ok,
    ReadDatabaseError,
    ReadResult,
    ReadWaitTimeout,
    Succeeded,
    TaskError,
    TaskHandle,
    is_ok,
)
from horsies.monitoring import TaskDetail

from faults.tier1.app import instance
from faults.tier1.app.config import (
    FINALIZING_MARKER_BOUND_MS,
    FINALIZING_MARKER_END_S,
    LIVENESS_PROBE_INTERVAL_MS,
    WORST_END_AFTER_DEADLINE_MS,
    ProfileTiming,
)
from faults.tier1.app.instance import (
    END_WRITE_SPAN_ENDED_EVENTS_FILE,
    EVENTS_DIR_NAME,
    fault_echo,
    fault_l1_batch_finalize,
    fault_l1_finalize,
    fault_l1_finalize_shared_async,
    fault_l1_finalize_shared_thread,
)
from faults.tier1.harness.db import (
    PostgresProbeResult,
    TableLockWaiter,
    fetch_pg_clock_epoch,
    has_granted_table_lock,
    list_app_backend_pids,
    list_table_lock_waiters,
    probe_postgres_liveness,
    terminate_app_backends_and_wait,
    wait_postgres,
)
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.metrics import (
    WorkerMetricsClient,
    parse_finalize_span_ended_total,
    parse_held_ends,
    parse_recovery_tasks,
)
from faults.tier1.harness.public_api import (
    MIN_WAIT_SLICE_MS,
    TERMINAL_TASK_STATUSES,
    TRANSIENT_READ_RETRY_S,
    MonitoringReadError,
    MonitoringReadErrorKind,
    read_task_detail,
    task_attempt_started_epoch,
    task_terminal_epoch,
)
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import (
    L1FaultMode,
    L1LockObservation,
    L1Observation,
    L1SubcaseObservation,
    TaskExecutionKind,
    _evaluate_l01_subcase,
    attempt_recorded_by_kind,
    decide_l01_lock_verdict,
    decide_l01_verdict,
    execution_mode_matches_marker,
)
from faults.tier1.tests.conftest import (
    POSTGRES_READY_TIMEOUT_S,
    FaultEnv,
    PostgresUnpauseError,
    _ensure_postgres_unpaused,
)

# Previous end-write retry span before EndWriteSpan; outages > OLD_RETRY_SPAN_S
# prove the prior defect is fixed, while <= OLD_RETRY_SPAN_S (2s) are controls.
OLD_RETRY_SPAN_S: Final = 3.5
# Core child finalizing marker bounds imported from faults/tier1/app/config.py
# (pinned against core/src/broker/child_writes.rs in test_rubric_and_invariants.py).
# Under silent blackhole / frozen server, the child waits inside mark_finalizing for up to
# FINALIZING_MARKER_END_S before handing the result frame to the parent; adding
# POST_MARKER_OUTAGE_S (10s) guarantees the parent holds and retries the end past OLD_RETRY_SPAN_S.
FINALIZING_MARKER_BOUND_S: Final = FINALIZING_MARKER_BOUND_MS / 1_000.0
CANCELLED_WRITE_END_S: Final = WORST_END_AFTER_DEADLINE_MS / 1_000.0
POST_MARKER_OUTAGE_S: Final = 10.0
SILENT_OUTAGE_S: Final = FINALIZING_MARKER_END_S + POST_MARKER_OUTAGE_S

HOLD_TIMEOUT_MIN_S: Final = 60.0
HOLD_TIMEOUT_MARGIN_S: Final = 45.0
MARKER_READY_TIMEOUT_S: Final = 45.0
MARKER_RETURNING_TIMEOUT_S: Final = 20.0
OUTAGE_POLL_INTERVAL_S: Final = 0.25
OUTAGE_EFFECTIVE_TOLERANCE_S: Final = 0.25
OUTAGE_NOMINAL_OVERFLOW_MAX_S: Final = 5.0
OUTAGE_TOLERANCE_MARGIN_S: Final = 1.0
# The long refuse sub-case: its calibrated outage on default-bounds, shortened on a profile
# whose declared tolerance cannot hold it with OUTAGE_TOLERANCE_MARGIN_S (the verdict margin)
# and REFUSE_LONG_TOLERANCE_HEADROOM_S.
REFUSE_LONG_CALIBRATED_OUTAGE_S: Final = 30.0
# Covers the refusal before the task's return marker and the overshoot of the outage poll
# past its deadline, which the worker sees as outage on top of the sub-case outage.
REFUSE_LONG_TOLERANCE_HEADROOM_S: Final = 1.0
REFUSE_CONTROL_OUTAGE_S: Final = 2.0
REFUSE_PAST_OLD_SPAN_OUTAGE_S: Final = 5.0
DB_CLOCK_SKEW_S: Final = 0.5
DB_FLUSH_MARGIN_S: Final = 5.0
METRICS_SCRAPE_TIMEOUT_S: Final = 1.0
BACKEND_DRAIN_WAIT_S: Final = 5.0
BACKEND_DRAIN_POLL_S: Final = 0.1
BATCH_RETURNING_SPREAD_MAX_MS: Final = 1_000.0
TERMINAL_WAIT_MIN_S: Final = 60.0
TERMINAL_WAIT_MARGIN_S: Final = 60.0
RESULT_WAIT_SLICE_MAX_MS: Final = 5_000
REAPER_CYCLES_WAIT: Final = 3
BATCH_SIZE: Final = 64
BATCH_IO_CONCURRENCY: Final = 8
PAUSE_PROBE_CONNECT_TIMEOUT_S: Final = 1
PAUSE_PROBE_STATEMENT_TIMEOUT_MS: Final = 1_000
PAUSE_PROBE_WALL_TIMEOUT_S: Final = 2.0
PAUSE_SECOND_PROBE_RESERVE_S: Final = 1.5
RESULT_MISMATCH_SAMPLE_LIMIT: Final = 5
NEVER_TERMINAL_SAMPLE_LIMIT: Final = 5
WORKER_APP_NAMES: Final[tuple[str, ...]] = ('fault_worker', 'fault_worker_session')
ROW_CLEANUP_APP_NAMES: Final[tuple[str, ...]] = (
    'fault_worker',
    'fault_worker_session',
    'fault_reaper',
    'fault_reaper_session',
    'fault_l1_lock_holder',
)
L1_LOCK_HOLDER_APP_NAME: Final = 'fault_l1_lock_holder'
L1_LOCK_ACQUIRE_TIMEOUT_MS: Final = 10_000
# Lower slack for record_duration / held-1->0 comparison: allows up to 2x OUTAGE_POLL_INTERVAL_S
# (0.25s) monotonic scheduling quantization when comparing against held_span_s.
L1_LOCK_SPAN_LOWER_SLACK_S: Final = 0.5
# Upper slack above held_span_s + E (WORST_END_AFTER_DEADLINE_S = 10s): covers post-cancel
# settlement, Python event-handler dispatch/fsync, and Prometheus gauge update.
L1_LOCK_SPAN_UPPER_SLACK_S: Final = 3.0
# Extra polling quantization slack across both endpoints of the observed held_ends 1 -> 0 window
# (first_held_ends_mono and held_ends_returned_zero_mono each polled every 0.25s + HTTP scrape).
L1_LOCK_HELD_TO_ZERO_POLL_SLACK_S: Final = OUTAGE_POLL_INTERVAL_S * 4
WORST_END_AFTER_DEADLINE_S: Final = WORST_END_AFTER_DEADLINE_MS / 1_000.0
# Event upper-bound overshoot above held_span_s (E + upper slack = 13.0s).
L1_LOCK_SPAN_UPPER_OVERSHOOT_S: Final = WORST_END_AFTER_DEADLINE_S + L1_LOCK_SPAN_UPPER_SLACK_S
# Number of poll cycles held past the event upper bound so the lock unmistakably outlasts the span.
L1_LOCK_POST_SPAN_POLL_CYCLES: Final = 8
# Named margin added to held_span_s for the minimum lock hold duration:
# FINALIZING_MARKER_BOUND (10s) + event upper overshoot (13s) + 8 * poll interval (2s) = 25s.
# Keeps default-bounds floor (95 + 25 = 120s) strictly below fail_closed_window (150s).
L1_LOCK_PAST_SPAN_MARGIN_S: Final = (
    FINALIZING_MARKER_BOUND_S
    + L1_LOCK_SPAN_UPPER_OVERSHOOT_S
    + (L1_LOCK_POST_SPAN_POLL_CYCLES * OUTAGE_POLL_INTERVAL_S)
)
# Minimum additional hold time AFTER all three span-ended signals are observed, ensuring the lock
# is never released one poll after the event even if mark_finalizing took longer than 10s.
L1_LOCK_POST_EVENT_MIN_HOLD_S: Final = L1_LOCK_SPAN_UPPER_SLACK_S + (
    L1_LOCK_POST_SPAN_POLL_CYCLES * OUTAGE_POLL_INTERVAL_S
)
L1_LOCK_EVENT_WAIT_MARGIN_S: Final = 15.0
L1_LOCK_RECOVERY_EXTRA_S: Final = 45.0
L1_LOCK_FOLLOWUP_TIMEOUT_S: Final = 30.0
L1_LOCK_LIVEZ_SAMPLE_INTERVAL_S: Final = 1.0
L1_LOCK_LIVEZ_COVERAGE_RATIO: Final = 0.5
L1_LOCK_MIN_LIVEZ_SAMPLES_FLOOR: Final = 2
L1_LOCK_METRICS_READY_TIMEOUT_S: Final = 5.0
L1_LOCK_METRICS_READY_POLL_S: Final = 0.2
# SQL function names of worker end-write and finalizing-marker statements on horsies_tasks
# (pinned against core/src/ in faults/tier1/tests_unit/test_rubric_and_invariants.py).
L1_LOCK_END_WRITE_SQL_FRAGMENTS: Final[tuple[str, ...]] = (
    'horsies_complete_tasks_fused',
    'horsies_complete_task_fused',
)
L1_LOCK_MARKER_WRITE_SQL_FRAGMENT: Final = 'horsies_mark_finalizing'
L1_LOCK_WAIT_SQL_FRAGMENTS: Final[tuple[str, ...]] = (
    *L1_LOCK_END_WRITE_SQL_FRAGMENTS,
    L1_LOCK_MARKER_WRITE_SQL_FRAGMENT,
)
HTTP_OK_STATUS: Final = 200
_L1_LOCK_PROBE_ERRORS: Final = (
    http.client.HTTPException,
    OSError,
    TimeoutError,
    RuntimeError,
)


class _PreFaultSetupError(RuntimeError):
    """Typed harness failure raised strictly before fault injection begins."""


class _PreFaultSendError(_PreFaultSetupError):
    """Raised when sending a sub-case task fails before fault injection."""


_L1_LOCK_OPERATIONAL_ERRORS: Final = (
    _PreFaultSetupError,
    MonitoringReadError,
    psycopg.Error,
    http.client.HTTPException,
    OSError,
    TimeoutError,
    RuntimeError,
)


@dataclass(frozen=True, slots=True)
class L1SubcaseSpec:
    case_id: str
    fault_mode: L1FaultMode
    execution_mode: TaskExecutionKind
    outage_s: float
    batch_size: int = 1

    @property
    def exceeds_old_retry_span(self) -> bool:
        """Whether this sub-case outage exceeds the previous 3.5s end-write retry span."""
        return self.outage_s > OLD_RETRY_SPAN_S


@dataclass(frozen=True, slots=True)
class _CollectedTaskOutcomes:
    details_by_id: dict[str, TaskDetail]
    reads_by_id: dict[str, ReadResult[Any, TaskError[Any]]]
    observed_monotonic_by_id: dict[str, float]
    never_terminal_statuses: dict[str, str]


def refuse_long_outage_s(timing: ProfileTiming) -> float:
    """The outage of the long refuse sub-case on ``timing``: the calibrated 30 s, or the
    declared tolerance less the verdict margin and the headroom when that is shorter. Pure."""
    return min(
        REFUSE_LONG_CALIBRATED_OUTAGE_S,
        timing.outage_tolerance_s - OUTAGE_TOLERANCE_MARGIN_S - REFUSE_LONG_TOLERANCE_HEADROOM_S,
    )


def l1_refuse_subcases(timing: ProfileTiming) -> tuple[L1SubcaseSpec, ...]:
    """The ``L1-refuse`` sub-cases on ``timing``: the 2 s control, 5 s, and the long refusal. Pure."""
    long_s = refuse_long_outage_s(timing)
    return (
        L1SubcaseSpec(
            f'refuse_{REFUSE_CONTROL_OUTAGE_S:g}s',
            L1FaultMode.REFUSE,
            TaskExecutionKind.ISOLATED,
            REFUSE_CONTROL_OUTAGE_S,
        ),
        L1SubcaseSpec(
            f'refuse_{REFUSE_PAST_OLD_SPAN_OUTAGE_S:g}s',
            L1FaultMode.REFUSE,
            TaskExecutionKind.ISOLATED,
            REFUSE_PAST_OLD_SPAN_OUTAGE_S,
        ),
        L1SubcaseSpec(f'refuse_{long_s:g}s', L1FaultMode.REFUSE, TaskExecutionKind.ISOLATED, long_s),
    )


L1_BLACKHOLE_SUBCASES: Final[tuple[L1SubcaseSpec, ...]] = (
    L1SubcaseSpec('blackhole_30s', L1FaultMode.BLACKHOLE, TaskExecutionKind.ISOLATED, SILENT_OUTAGE_S),
)

L1_PAUSE_SUBCASES: Final[tuple[L1SubcaseSpec, ...]] = (
    L1SubcaseSpec('pause_30s', L1FaultMode.PAUSE, TaskExecutionKind.ISOLATED, SILENT_OUTAGE_S),
)

L1_MODES_SUBCASES: Final[tuple[L1SubcaseSpec, ...]] = (
    L1SubcaseSpec(
        'shared_async_refuse_2s',
        L1FaultMode.REFUSE,
        TaskExecutionKind.SHARED_ASYNC,
        2.0,
    ),
    L1SubcaseSpec(
        'shared_async_refuse_5s',
        L1FaultMode.REFUSE,
        TaskExecutionKind.SHARED_ASYNC,
        5.0,
    ),
    L1SubcaseSpec(
        'shared_thread_refuse_2s',
        L1FaultMode.REFUSE,
        TaskExecutionKind.SHARED_THREAD,
        2.0,
    ),
    L1SubcaseSpec(
        'shared_thread_refuse_5s',
        L1FaultMode.REFUSE,
        TaskExecutionKind.SHARED_THREAD,
        5.0,
    ),
    L1SubcaseSpec(
        'batch64_refuse_2s',
        L1FaultMode.REFUSE,
        TaskExecutionKind.SHARED_ASYNC,
        2.0,
        BATCH_SIZE,
    ),
    L1SubcaseSpec(
        'batch64_refuse_5s',
        L1FaultMode.REFUSE,
        TaskExecutionKind.SHARED_ASYNC,
        5.0,
        BATCH_SIZE,
    ),
)



def _db_flush_upper_bound_s(env: FaultEnv, *, fault_mode: L1FaultMode) -> float:
    """Derive max acceptable post-restore DB flush latency from core/profile constants.

    Core ``END_SEND_LONGEST_WAIT`` equals ``LIVENESS_PROBE_INTERVAL`` (5s); add one
    single-host ``connect_timeout`` plus ``DB_FLUSH_MARGIN_S`` for TCP retransmit/SQL.
    Under silent blackhole or paused server, an end-write statement already in flight at
    restore can hold until ``runner_heartbeat_s`` + ``CANCELLED_WRITE_END_S`` before retry.
    """
    base = (
        (LIVENESS_PROBE_INTERVAL_MS / 1_000.0)
        + env.timing.effective_connect_timeout_s
        + DB_FLUSH_MARGIN_S
    )
    if fault_mode in (L1FaultMode.BLACKHOLE, L1FaultMode.PAUSE):
        return base + env.timing.runner_heartbeat_s + CANCELLED_WRITE_END_S
    return base


def _worker_backend_pids_by_app(db_url: str) -> dict[str, set[int]]:
    """Sample PostgreSQL ``pg_stat_activity`` for both worker pool and session apps."""
    return {
        app_name: list_app_backend_pids(db_url, application_name=app_name)
        for app_name in WORKER_APP_NAMES
    }


def _verify_outage_active(
    env: FaultEnv,
    *,
    fault_mode: L1FaultMode,
    case_id: str,
) -> bool:
    """Confirm via external observables that the injected outage is active."""
    match fault_mode:
        case L1FaultMode.REFUSE:
            worker_proxy = env.toxiproxy.get_proxy('worker-pg')
            session_proxy = env.toxiproxy.get_proxy('worker-session-pg')
            return (not bool(worker_proxy.get('enabled', True))) and (
                not bool(session_proxy.get('enabled', True))
            )
        case L1FaultMode.BLACKHOLE:
            worker_proxy = env.toxiproxy.get_proxy('worker-pg')
            session_proxy = env.toxiproxy.get_proxy('worker-session-pg')
            worker_toxics = {
                str(t.get('name', ''))
                for t in worker_proxy.get('toxics', [])
                if t.get('type') == 'timeout' and t.get('attributes', {}).get('timeout') == 0
            }
            session_toxics = {
                str(t.get('name', ''))
                for t in session_proxy.get('toxics', [])
                if t.get('type') == 'timeout' and t.get('attributes', {}).get('timeout') == 0
            }
            return bool(
                any(name.startswith(f'l1_{case_id}') for name in worker_toxics)
                and any(name.startswith(f'l1_sess_{case_id}') for name in session_toxics),
            )
        case L1FaultMode.PAUSE:
            return env.docker.inspect('postgres').paused
        case _ as unreachable:
            assert_never(unreachable)


def _verify_outage_cleared(env: FaultEnv, *, fault_mode: L1FaultMode) -> bool:
    """Read back external state to confirm cleanup fully lifted the outage."""
    match fault_mode:
        case L1FaultMode.REFUSE:
            worker_proxy = env.toxiproxy.get_proxy('worker-pg')
            session_proxy = env.toxiproxy.get_proxy('worker-session-pg')
            return bool(worker_proxy.get('enabled', False)) and bool(
                session_proxy.get('enabled', False),
            )
        case L1FaultMode.BLACKHOLE:
            worker_proxy = env.toxiproxy.get_proxy('worker-pg')
            session_proxy = env.toxiproxy.get_proxy('worker-session-pg')
            return (not worker_proxy.get('toxics')) and (not session_proxy.get('toxics'))
        case L1FaultMode.PAUSE:
            return not env.docker.inspect('postgres').paused
        case _ as unreachable:
            assert_never(unreachable)


async def _wait_app_backends_zero(
    db_url: str,
    *,
    app_names: tuple[str, ...],
    timeout_s: float = BACKEND_DRAIN_WAIT_S,
) -> tuple[bool, dict[str, list[int]]]:
    """Wait until PostgreSQL ``pg_stat_activity`` reports zero backends for ``app_names``."""
    deadline = time.monotonic() + timeout_s
    remaining: dict[str, list[int]] = {}
    while True:
        remaining = {
            app_name: sorted(list_app_backend_pids(db_url, application_name=app_name))
            for app_name in app_names
        }
        if not any(remaining.values()):
            return True, remaining
        if time.monotonic() >= deadline:
            return False, remaining
        await asyncio.sleep(BACKEND_DRAIN_POLL_S)


async def _wait_worker_backends_zero(
    db_url: str,
    *,
    timeout_s: float = BACKEND_DRAIN_WAIT_S,
) -> bool:
    """Wait until PostgreSQL ``pg_stat_activity`` reports zero worker backends."""
    drained, _ = await _wait_app_backends_zero(
        db_url,
        app_names=WORKER_APP_NAMES,
        timeout_s=timeout_s,
    )
    return drained


async def _sample_held_ends_once(metrics_client: WorkerMetricsClient) -> int | None:
    """Scrape public ``/metrics`` once and return ``horsies_finalize_held_ends`` or ``None``."""
    try:
        text = await asyncio.to_thread(metrics_client.get_metrics_text)
    except Exception:
        return None
    return parse_held_ends(text)


async def _send_subcase_tasks(
    spec: L1SubcaseSpec,
    *,
    run_id: str,
    hold_timeout_s: float,
) -> tuple[list[TaskHandle[Any, Any]], dict[str, str], list[str], list[str]]:
    """Send 1 or ``batch_size`` tasks for ``spec`` and return handles, expected values, and markers."""
    if spec.batch_size > 1:
        sem = asyncio.Semaphore(BATCH_IO_CONCURRENCY)

        async def _send_item(idx: int) -> tuple[int, TaskHandle[Any, Any]]:
            async with sem:
                sent = await fault_l1_batch_finalize.send_async(
                    run_id=run_id,
                    case_id=spec.case_id,
                    item_idx=idx,
                    hold_timeout_s=hold_timeout_s,
                )
                if not is_ok(sent):
                    raise _PreFaultSendError(
                        f'{spec.case_id} batch item {idx} send failed: {sent.err_value!r}',
                    )
                return idx, sent.ok_value

        indexed = list(await asyncio.gather(*(_send_item(i) for i in range(spec.batch_size))))
        indexed.sort(key=lambda pair: pair[0])
        handles = [handle for _, handle in indexed]
        expected_values = {
            str(handle.task_id): f'l1_ok:{spec.case_id}:{idx}'
            for idx, handle in indexed
        }
        ready_names = [f'{spec.case_id}_{i:02d}_ready.json' for i in range(spec.batch_size)]
        returning_names = [
            f'{spec.case_id}_{i:02d}_returning.json' for i in range(spec.batch_size)
        ]
        return handles, expected_values, ready_names, returning_names

    match spec.execution_mode:
        case TaskExecutionKind.ISOLATED:
            sent = await fault_l1_finalize.send_async(
                run_id=run_id,
                case_id=spec.case_id,
                hold_timeout_s=hold_timeout_s,
            )
        case TaskExecutionKind.SHARED_ASYNC:
            sent = await fault_l1_finalize_shared_async.send_async(
                run_id=run_id,
                case_id=spec.case_id,
                hold_timeout_s=hold_timeout_s,
            )
        case TaskExecutionKind.SHARED_THREAD:
            sent = await fault_l1_finalize_shared_thread.send_async(
                run_id=run_id,
                case_id=spec.case_id,
                hold_timeout_s=hold_timeout_s,
            )
        case _ as unreachable:
            assert_never(unreachable)
    if not is_ok(sent):
        raise _PreFaultSendError(f'{spec.case_id} send failed: {sent.err_value!r}')
    handle = sent.ok_value
    return (
        [handle],
        {str(handle.task_id): f'l1_ok:{spec.case_id}'},
        [f'{spec.case_id}_ready.json'],
        [f'{spec.case_id}_returning.json'],
    )


async def _poll_terminal_subset(
    handles: list[TaskHandle[Any, Any]],
    existing: dict[str, tuple[TaskDetail, float]],
    *,
    deadline: float,
) -> None:
    """Diagnostic poll of non-terminal handles during outage without overrunning ``deadline``."""
    pending = [h for h in handles if str(h.task_id) not in existing]
    if not pending:
        return
    sem = asyncio.Semaphore(BATCH_IO_CONCURRENCY)

    async def _check_one(handle: TaskHandle[Any, Any]) -> None:
        async with sem:
            if time.monotonic() >= deadline:
                return
            found = await read_task_detail(instance.app, handle.task_id)
            if found is not None and found.task_row.status in TERMINAL_TASK_STATUSES:
                existing[str(handle.task_id)] = (found, time.monotonic())

    await asyncio.gather(*(_check_one(h) for h in pending))


async def _collect_terminal_and_results(
    handles: list[TaskHandle[Any, Any]],
    existing: Mapping[str, tuple[TaskDetail, float]],
    *,
    timeout_s: float,
) -> _CollectedTaskOutcomes:
    """Wait via public ``TaskHandle.get_async`` and ``read_task_detail`` without throwing on timeout.

    A task that never reaches terminal status within ``timeout_s`` is returned in
    ``never_terminal_statuses`` (never raising ``TimeoutError``) so a post-outage lost
    result scores ``RED`` with its fault proof rather than ``SETUP_FAILED``.
    Database/monitoring errors propagate cleanly as ``MonitoringReadError``.
    """
    details_by_id: dict[str, TaskDetail] = {}
    reads_by_id: dict[str, ReadResult[Any, TaskError[Any]]] = {}
    observed_monotonic_by_id: dict[str, float] = {}
    never_terminal_statuses: dict[str, str] = {}
    deadline = time.monotonic() + timeout_s
    sem = asyncio.Semaphore(BATCH_IO_CONCURRENCY)

    async def _collect_one(handle: TaskHandle[Any, Any]) -> None:
        tid = str(handle.task_id)
        async with sem:
            while True:
                remaining_s = deadline - time.monotonic()
                if remaining_s <= 0.0:
                    detail = await read_task_detail(instance.app, handle.task_id)
                    if detail is not None:
                        details_by_id[tid] = detail
                    if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
                        reads_by_id[tid] = await handle.get_async(wait_ms=MIN_WAIT_SLICE_MS)
                        observed_monotonic_by_id[tid] = (
                            existing[tid][1] if tid in existing else time.monotonic()
                        )
                    else:
                        never_terminal_statuses[tid] = (
                            detail.task_row.status if detail is not None else 'NOT_FOUND'
                        )
                    return

                wait_ms = max(
                    MIN_WAIT_SLICE_MS,
                    min(int(remaining_s * 1_000), RESULT_WAIT_SLICE_MAX_MS),
                )
                read = await handle.get_async(wait_ms=wait_ms)
                match read:
                    case Ok():
                        detail = await read_task_detail(instance.app, handle.task_id)
                        if detail is None:
                            raise MonitoringReadError(
                                MonitoringReadErrorKind.HISTORY_CONTRACT_VIOLATION,
                                f'Task {tid} missing from get_task_detail after terminal handle read',
                            )
                        details_by_id[tid] = detail
                        reads_by_id[tid] = read
                        observed_monotonic_by_id[tid] = (
                            existing[tid][1] if tid in existing else time.monotonic()
                        )
                        return
                    case Err(err_value=ReadDatabaseError()):
                        await asyncio.sleep(
                            min(TRANSIENT_READ_RETRY_S, max(0.0, deadline - time.monotonic())),
                        )
                    case Err(err_value=ReadWaitTimeout()):
                        continue
                    case Err():
                        detail = await read_task_detail(instance.app, handle.task_id)
                        if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
                            details_by_id[tid] = detail
                            reads_by_id[tid] = read
                            observed_monotonic_by_id[tid] = (
                                existing[tid][1] if tid in existing else time.monotonic()
                            )
                            return
                        await asyncio.sleep(
                            min(TRANSIENT_READ_RETRY_S, max(0.0, deadline - time.monotonic())),
                        )

    await asyncio.gather(*(_collect_one(h) for h in handles))
    return _CollectedTaskOutcomes(
        details_by_id=details_by_id,
        reads_by_id=reads_by_id,
        observed_monotonic_by_id=observed_monotonic_by_id,
        never_terminal_statuses=never_terminal_statuses,
    )


def _setup_failed_subcase(
    spec: L1SubcaseSpec,
    *,
    error_message: str,
) -> tuple[dict[str, Any], L1SubcaseObservation]:
    metrics: dict[str, Any] = {
        'case_id': spec.case_id,
        'fault_mode': spec.fault_mode.value,
        'execution_mode': spec.execution_mode.value,
        'batch_size': spec.batch_size,
        'outage_s': spec.outage_s,
        'old_retry_span_s': OLD_RETRY_SPAN_S,
        'exceeds_old_retry_span': spec.exceeds_old_retry_span,
        'setup_failed': True,
        'setup_error': error_message,
        'status': 'SETUP_FAILED',
        'error_code': None,
        'completed_count': 0,
        'verified_results_count': 0,
        'result_mismatches_count': 0,
        'single_attempt_tasks_count': 0,
        'never_terminal_count': 0,
        'attempts_total': 0,
        'time_to_terminal_s': 0.0,
        'worker_running_after': False,
        'worker_exit_code': 0,
        'worker_restart_count': 0,
    }
    obs = L1SubcaseObservation(
        case_id=spec.case_id,
        fault_mode=spec.fault_mode,
        execution_mode=spec.execution_mode,
        batch_size=spec.batch_size,
        outage_s=spec.outage_s,
        outage_proven_initial=False,
        outage_proven_after_returning=False,
        outage_proven_before_restore=False,
        mode_proven=False,
        marker_ids_match_sent=False,
        effective_outage_after_last_return_s=None,
        outage_tolerance_s=OUTAGE_EFFECTIVE_TOLERANCE_S,
        returning_spread_ms=0.0,
        max_returning_spread_ms=BATCH_RETURNING_SPREAD_MAX_MS,
        terminal_epoch_proven=False,
        started_before_fault_proven=False,
        completed_during_outage=False,
        terminal_during_outage=False,
        completed_count=0,
        status='SETUP_FAILED',
        error_code=None,
        attempts_total=0,
        single_attempt_tasks_count=0,
        verified_results_count=0,
        result_mismatches_count=0,
        never_terminal_count=0,
        metrics_scraped=False,
        held_ends_max_during_outage=0,
        outage_overflow_tolerance_s=OUTAGE_NOMINAL_OVERFLOW_MAX_S,
        declared_tolerance_margin_s=OUTAGE_TOLERANCE_MARGIN_S,
        max_db_flush_after_restore_s=None,
        worker_running_after=False,
        worker_exit_code=0,
        worker_restart_count=0,
        pre_outage_backends_connected=False,
        refuse_backends_dropped_to_zero=False,
        refuse_backends_zero_before_restore=False,
        blackhole_backends_present_before_restore=False,
        pause_probe_initial=PostgresProbeResult.PROBE_ERROR,
        pause_probe_before_unpause=PostgresProbeResult.PROBE_ERROR,
        setup_failed=True,
    )
    return metrics, obs


async def _run_outage_case(
    env: FaultEnv,
    spec: L1SubcaseSpec,
    *,
    cleanup_errors: list[str],
) -> tuple[dict[str, Any], L1SubcaseObservation, list[str]]:
    env.clear_fault_injected()
    run_id = env.new_run_id(f'l1_{spec.case_id}')
    await env.start_worker_ready()

    hold_timeout_s = max(
        HOLD_TIMEOUT_MIN_S,
        env.timing.worker_state_snapshot_interval_ms / 1_000.0 + HOLD_TIMEOUT_MARGIN_S,
    )
    handles, expected_values, ready_names, returning_names = await _send_subcase_tasks(
        spec,
        run_id=run_id,
        hold_timeout_s=hold_timeout_s,
    )
    task_ids = [str(h.task_id) for h in handles]

    try:
        ready_markers = env.wait_all_markers(
            run_id,
            ready_names,
            timeout_s=MARKER_READY_TIMEOUT_S,
        )
    except TimeoutError as exc:
        env.write_gate(run_id, f'{spec.case_id}_go')
        raise _PreFaultSetupError(f'pre-fault ready marker timeout: {exc}') from exc

    expected_ready_by_name = dict(zip(ready_names, task_ids, strict=True))
    ready_ids_match = (
        len(ready_markers) == len(ready_names)
        and all(
            str(ready_markers[name].get('task_id', '')) == expected_tid
            for name, expected_tid in expected_ready_by_name.items()
        )
    )
    child_pids = sorted({int(m['pid']) for m in ready_markers.values()})
    markers_mode_ok = all(
        execution_mode_matches_marker(spec.execution_mode, m)
        for m in ready_markers.values()
    )
    mode_proven = markers_mode_ok and (spec.batch_size == 1 or len(child_pids) == 1)
    await env.start_reaper_ready()

    pre_outage_backends_connected = True
    refuse_backends_dropped_to_zero = True
    refuse_backends_zero_before_restore = True
    blackhole_backends_present_before_restore = True
    pre_backend_counts: dict[str, int] = {}
    if spec.fault_mode in (L1FaultMode.REFUSE, L1FaultMode.BLACKHOLE):
        pre_by_app = _worker_backend_pids_by_app(env.direct_db_url)
        pre_backend_counts = {k: len(v) for k, v in pre_by_app.items()}
        pre_outage_backends_connected = all(bool(pre_by_app[name]) for name in WORKER_APP_NAMES)

    # PostgreSQL server UTC clock immediately before fault injection (same clock as attempt.started_at).
    pg_fault_start_epoch = fetch_pg_clock_epoch(env.direct_db_url)

    match spec.fault_mode:
        case L1FaultMode.REFUSE:
            env.toxiproxy.set_enabled('worker-pg', False)
            env.toxiproxy.set_enabled('worker-session-pg', False)
            refuse_backends_dropped_to_zero = await _wait_worker_backends_zero(
                env.direct_db_url,
                timeout_s=BACKEND_DRAIN_WAIT_S,
            )
        case L1FaultMode.BLACKHOLE:
            env.toxiproxy.add_blackhole('worker-pg', prefix=f'l1_{spec.case_id}')
            env.toxiproxy.add_blackhole('worker-session-pg', prefix=f'l1_sess_{spec.case_id}')
        case L1FaultMode.PAUSE:
            env.docker.pause('postgres')
        case _ as unreachable:
            assert_never(unreachable)

    outage_proven_initial = _verify_outage_active(
        env,
        fault_mode=spec.fault_mode,
        case_id=spec.case_id,
    )
    env.mark_fault_injected(
        f'L1 {spec.case_id} ({spec.fault_mode.value}/{spec.execution_mode.value} '
        f'x{spec.batch_size} {spec.outage_s}s)',
    )

    # Runner Linux host CLOCK_REALTIME and monotonic timestamps at fault start.
    t_outage_start = time.monotonic()
    t_outage_start_wall = time.time()
    t_outage_end = t_outage_start
    t_outage_end_wall = t_outage_start_wall
    terminal_map: dict[str, tuple[TaskDetail, float]] = {}
    returning_ts_walls: list[float] = []
    returning_ids_match = False
    returning_timed_out = False
    outage_proven_after_returning = False
    outage_proven_before_restore = False
    before_restore_backend_counts: dict[str, int] = {}
    pause_probe_initial = (
        PostgresProbeResult.PROBE_ERROR
        if spec.fault_mode is L1FaultMode.PAUSE
        else PostgresProbeResult.NO_ANSWER_WITHIN_TIMEOUT
    )
    pause_probe_before_unpause = (
        PostgresProbeResult.PROBE_ERROR
        if spec.fault_mode is L1FaultMode.PAUSE
        else PostgresProbeResult.NO_ANSWER_WITHIN_TIMEOUT
    )

    metrics_client = WorkerMetricsClient(
        env.worker_metrics_url,
        timeout_s=METRICS_SCRAPE_TIMEOUT_S,
    )
    metrics_scraped = False
    metrics_scrape_samples = 0
    metrics_scrape_errors = 0
    held_ends_max_during_outage = 0
    first_held_ends_mono: float | None = None

    async def _poll_held_ends() -> None:
        nonlocal metrics_scraped, metrics_scrape_samples, metrics_scrape_errors
        nonlocal held_ends_max_during_outage, first_held_ends_mono
        sample = await _sample_held_ends_once(metrics_client)
        if sample is None:
            metrics_scrape_errors += 1
            return
        metrics_scraped = True
        metrics_scrape_samples += 1
        if sample > 0 and first_held_ends_mono is None:
            first_held_ends_mono = time.monotonic()
        if sample > held_ends_max_during_outage:
            held_ends_max_during_outage = sample

    try:
        env.write_gate(run_id, f'{spec.case_id}_go')
        try:
            ret_markers = env.wait_all_markers(
                run_id,
                returning_names,
                timeout_s=MARKER_RETURNING_TIMEOUT_S,
            )
        except TimeoutError:
            returning_timed_out = True
        else:
            expected_returning_by_name = dict(zip(returning_names, task_ids, strict=True))
            returning_ids_match = (
                len(ret_markers) == len(returning_names)
                and all(
                    str(ret_markers[name].get('task_id', '')) == expected_tid
                    for name, expected_tid in expected_returning_by_name.items()
                )
            )
            returning_ts_walls = [float(m['ts_wall']) for m in ret_markers.values()]
            outage_proven_after_returning = _verify_outage_active(
                env,
                fault_mode=spec.fault_mode,
                case_id=spec.case_id,
            )
            outage_deadline = time.monotonic() + spec.outage_s
            await _poll_held_ends()
            if spec.fault_mode is L1FaultMode.PAUSE:
                # Sample 1: prove frozen server at the PostgreSQL protocol layer right after return.
                pause_probe_initial = await probe_postgres_liveness(
                    env.direct_db_url,
                    connect_timeout_s=PAUSE_PROBE_CONNECT_TIMEOUT_S,
                    statement_timeout_ms=PAUSE_PROBE_STATEMENT_TIMEOUT_MS,
                    wall_timeout_s=PAUSE_PROBE_WALL_TIMEOUT_S,
                )
                second_probe_at = max(
                    time.monotonic(),
                    outage_deadline - PAUSE_SECOND_PROBE_RESERVE_S,
                )
                while time.monotonic() < second_probe_at:
                    await _poll_held_ends()
                    remaining_to_probe = second_probe_at - time.monotonic()
                    if remaining_to_probe > 0.0:
                        await asyncio.sleep(min(OUTAGE_POLL_INTERVAL_S, remaining_to_probe))
                # Sample 2: prove server is still frozen right before unpause.
                pause_probe_before_unpause = await probe_postgres_liveness(
                    env.direct_db_url,
                    connect_timeout_s=PAUSE_PROBE_CONNECT_TIMEOUT_S,
                    statement_timeout_ms=PAUSE_PROBE_STATEMENT_TIMEOUT_MS,
                    wall_timeout_s=PAUSE_PROBE_WALL_TIMEOUT_S,
                )
                while time.monotonic() < outage_deadline:
                    await _poll_held_ends()
                    remaining = outage_deadline - time.monotonic()
                    if remaining > 0.0:
                        await asyncio.sleep(min(OUTAGE_POLL_INTERVAL_S, remaining))
            else:
                while time.monotonic() < outage_deadline:
                    await _poll_held_ends()
                    if len(terminal_map) < len(handles):
                        await _poll_terminal_subset(
                            handles,
                            terminal_map,
                            deadline=outage_deadline,
                        )
                    remaining = outage_deadline - time.monotonic()
                    if remaining > 0.0:
                        await asyncio.sleep(min(OUTAGE_POLL_INTERVAL_S, remaining))

            await _poll_held_ends()
            outage_proven_before_restore = _verify_outage_active(
                env,
                fault_mode=spec.fault_mode,
                case_id=spec.case_id,
            )
            if spec.fault_mode in (L1FaultMode.REFUSE, L1FaultMode.BLACKHOLE):
                before_by_app = _worker_backend_pids_by_app(env.direct_db_url)
                before_restore_backend_counts = {k: len(v) for k, v in before_by_app.items()}
                if spec.fault_mode is L1FaultMode.REFUSE:
                    refuse_backends_zero_before_restore = not any(before_by_app.values())
                else:
                    blackhole_backends_present_before_restore = all(
                        bool(before_by_app[name]) for name in WORKER_APP_NAMES
                    )
    finally:
        t_outage_end = time.monotonic()
        t_outage_end_wall = time.time()
        try:
            match spec.fault_mode:
                case L1FaultMode.REFUSE:
                    env.toxiproxy.set_enabled('worker-pg', True)
                    env.toxiproxy.set_enabled('worker-session-pg', True)
                case L1FaultMode.BLACKHOLE:
                    env.toxiproxy.clear_toxics('worker-pg')
                    env.toxiproxy.clear_toxics('worker-session-pg')
                case L1FaultMode.PAUSE:
                    _ensure_postgres_unpaused(env.docker, phase=f'l1_{spec.case_id}')
                case _ as unreachable:
                    assert_never(unreachable)
            if not _verify_outage_cleared(env, fault_mode=spec.fault_mode):
                cleanup_errors.append(
                    f'{spec.case_id}: outage state remained active after restore',
                )
        except (PostgresUnpauseError, Exception) as exc:
            cleanup_errors.append(f'{spec.case_id} restore: {type(exc).__name__}: {exc}')

    if spec.fault_mode is L1FaultMode.PAUSE:
        wait_postgres(env.direct_db_url, timeout_s=POSTGRES_READY_TIMEOUT_S)

    wait_bound_s = max(
        TERMINAL_WAIT_MIN_S,
        env.timing.running_stale_s
        + env.timing.check_interval_s * REAPER_CYCLES_WAIT
        + TERMINAL_WAIT_MARGIN_S,
    )
    outcomes = await _collect_terminal_and_results(
        handles,
        terminal_map,
        timeout_s=wait_bound_s,
    )
    held_ends_after_restore = await _sample_held_ends_once(metrics_client)

    never_terminal_count = len(outcomes.never_terminal_statuses)
    terminal_details = [
        outcomes.details_by_id[tid]
        for tid in task_ids
        if tid in outcomes.details_by_id and tid not in outcomes.never_terminal_statuses
    ]
    all_known_details = [outcomes.details_by_id[tid] for tid in task_ids if tid in outcomes.details_by_id]

    completed_count = sum(1 for d in terminal_details if d.task_row.status == 'COMPLETED')
    failed_count = sum(1 for d in terminal_details if d.task_row.status == 'FAILED')
    non_completed = [d for d in terminal_details if d.task_row.status != 'COMPLETED']
    if never_terminal_count > 0:
        first_nt_status = next(iter(outcomes.never_terminal_statuses.values()))
        aggregate_status = f'NEVER_TERMINAL({first_nt_status})'
        aggregate_error_code = None
    elif non_completed:
        aggregate_status = non_completed[0].task_row.status
        aggregate_error_code = non_completed[0].task_row.error_code
    else:
        aggregate_status = 'COMPLETED'
        aggregate_error_code = None

    error_code_counts: dict[str, int] = {}
    for d in non_completed:
        code_key = d.task_row.error_code or 'NONE'
        error_code_counts[code_key] = error_code_counts.get(code_key, 0) + 1

    # Per-task stored result comparison via public TaskHandle.get_async.
    verified_results_count = 0
    result_mismatches_count = 0
    result_mismatch_samples: list[str] = []
    for tid in task_ids:
        if tid in outcomes.never_terminal_statuses:
            continue
        detail = outcomes.details_by_id.get(tid)
        if detail is None or detail.task_row.status != 'COMPLETED':
            continue
        read = outcomes.reads_by_id.get(tid)
        expected_val = expected_values[tid]
        if (
            isinstance(read, Ok)
            and isinstance(read.ok_value, Succeeded)
            and read.ok_value.value == expected_val
        ):
            verified_results_count += 1
        else:
            result_mismatches_count += 1
            if len(result_mismatch_samples) < RESULT_MISMATCH_SAMPLE_LIMIT:
                result_mismatch_samples.append(f'{tid}: expected={expected_val!r}, got={read!r}')

    # Per-task single-attempt proof (not only the sum across tasks).
    attempts_total = sum(len(d.attempts) for d in terminal_details)
    single_attempt_tasks_count = sum(
        1
        for d in terminal_details
        if len(d.attempts) == 1 and d.attempts[0].attempt == 1
    )

    # Public-data window proof for EVERY mode using PostgreSQL server timestamps:
    # 1. Every task started before fault injection (same DB clock and runner wall clock + skew).
    start_epochs = [
        task_attempt_started_epoch(outcomes.details_by_id[tid])
        if tid in outcomes.details_by_id
        else None
        for tid in task_ids
    ]
    started_before_fault_proven = (
        len(all_known_details) == len(task_ids)
        and all(
            ep is not None
            and ep < pg_fault_start_epoch
            and ep < (t_outage_start_wall + DB_CLOCK_SKEW_S)
            for ep in start_epochs
        )
    )

    # 2. Every terminal task has a public PostgreSQL completed_at / failed_at timestamp,
    #    and no COMPLETED task committed before restore minus DB_CLOCK_SKEW_S.
    raw_terminal_epochs = [task_terminal_epoch(d) for d in terminal_details]
    terminal_epochs = [ep for ep in raw_terminal_epochs if ep is not None]
    terminal_epoch_proven = len(terminal_epochs) == len(terminal_details)
    terminal_during_outage = any(
        ep < (t_outage_end_wall - DB_CLOCK_SKEW_S) for ep in terminal_epochs
    )
    completed_during_outage = any(
        d.task_row.status == 'COMPLETED'
        and ep is not None
        and ep < (t_outage_end_wall - DB_CLOCK_SKEW_S)
        for d, ep in zip(terminal_details, raw_terminal_epochs, strict=True)
    )
    runner_observed_terminal_during_outage = any(
        t_term < t_outage_end for _, t_term in terminal_map.values()
    )

    db_flush_upper_bound_s = _db_flush_upper_bound_s(env, fault_mode=spec.fault_mode)
    max_db_flush_after_restore_s = (
        round(max(ep - t_outage_end_wall for ep in terminal_epochs), 3)
        if terminal_epochs
        else None
    )
    first_held_ends_after_fault_s = (
        round(first_held_ends_mono - t_outage_start, 3)
        if first_held_ends_mono is not None
        else None
    )
    held_ends_window_s = (
        round(t_outage_end - first_held_ends_mono, 3)
        if first_held_ends_mono is not None
        else None
    )

    returning_min_wall = min(returning_ts_walls) if returning_ts_walls else None
    returning_max_wall = max(returning_ts_walls) if returning_ts_walls else None
    returning_spread_ms = (
        round((returning_max_wall - returning_min_wall) * 1_000.0, 2)
        if (
            returning_min_wall is not None
            and returning_max_wall is not None
            and len(returning_ts_walls) > 1
        )
        else 0.0
    )
    measured_outage_s = round(t_outage_end - t_outage_start, 3)
    # Worker and runner containers share the single Linux host CLOCK_REALTIME clock.
    effective_outage_after_last_return_s = (
        round(t_outage_end_wall - returning_max_wall, 3)
        if returning_max_wall is not None
        else None
    )
    marker_ids_match_sent = ready_ids_match and returning_ids_match
    outage_proven = bool(
        outage_proven_initial
        and outage_proven_after_returning
        and outage_proven_before_restore,
    )
    db_terminal_after_returning_s = (
        round(max(terminal_epochs) - returning_min_wall, 2)
        if (terminal_epochs and returning_min_wall is not None)
        else None
    )
    max_t_terminal = (
        max(outcomes.observed_monotonic_by_id.values())
        if outcomes.observed_monotonic_by_id
        else time.monotonic()
    )
    worker_state = env.docker.inspect('worker')

    metrics: dict[str, Any] = {
        'case_id': spec.case_id,
        'fault_mode': spec.fault_mode.value,
        'execution_mode': spec.execution_mode.value,
        'batch_size': spec.batch_size,
        'outage_s': spec.outage_s,
        'old_retry_span_s': OLD_RETRY_SPAN_S,
        'exceeds_old_retry_span': spec.exceeds_old_retry_span,
        'clock_model': {
            'db_timestamps': 'postgres_utc_clock',
            'runner_timestamps': 'runner_host_clock_realtime',
            'marker_timestamps': 'worker_host_clock_realtime',
            'db_clock_skew_s': DB_CLOCK_SKEW_S,
        },
        'measured_outage_s': measured_outage_s,
        'effective_outage_after_last_return_s': effective_outage_after_last_return_s,
        'outage_tolerance_s': OUTAGE_EFFECTIVE_TOLERANCE_S,
        'outage_overflow_tolerance_s': OUTAGE_NOMINAL_OVERFLOW_MAX_S,
        'declared_tolerance_margin_s': OUTAGE_TOLERANCE_MARGIN_S,
        'outage_proven': outage_proven,
        'outage_proven_initial': outage_proven_initial,
        'outage_proven_after_returning': outage_proven_after_returning,
        'outage_proven_before_restore': outage_proven_before_restore,
        'pre_outage_backends_connected': pre_outage_backends_connected,
        'pre_backend_counts': pre_backend_counts,
        'before_restore_backend_counts': before_restore_backend_counts,
        'refuse_backends_dropped_to_zero': refuse_backends_dropped_to_zero,
        'refuse_backends_zero_before_restore': refuse_backends_zero_before_restore,
        'blackhole_backends_present_before_restore': blackhole_backends_present_before_restore,
        'pause_probe_initial': pause_probe_initial.value,
        'pause_probe_before_unpause': pause_probe_before_unpause.value,
        'mode_proven': mode_proven,
        'marker_ids_match_sent': marker_ids_match_sent,
        'returning_timed_out': returning_timed_out,
        'started_before_fault_proven': started_before_fault_proven,
        'terminal_epoch_proven': terminal_epoch_proven,
        'metrics_scraped': metrics_scraped,
        'metrics_scrape_samples': metrics_scrape_samples,
        'metrics_scrape_errors': metrics_scrape_errors,
        'held_ends_max_during_outage': held_ends_max_during_outage,
        'first_held_ends_after_fault_s': first_held_ends_after_fault_s,
        'held_ends_window_s': held_ends_window_s,
        'held_ends_after_restore': held_ends_after_restore,
        'task_ids_count': len(task_ids),
        'task_id': task_ids[0],
        'child_pids': child_pids,
        'completed_count': completed_count,
        'failed_count': failed_count,
        'never_terminal_count': never_terminal_count,
        'never_terminal_sample': dict(
            list(outcomes.never_terminal_statuses.items())[:NEVER_TERMINAL_SAMPLE_LIMIT],
        ),
        'verified_results_count': verified_results_count,
        'result_mismatches_count': result_mismatches_count,
        'result_mismatch_samples': result_mismatch_samples,
        'single_attempt_tasks_count': single_attempt_tasks_count,
        'status': aggregate_status,
        'error_code': aggregate_error_code,
        'error_code_counts': error_code_counts,
        'attempts_total': attempts_total,
        'returning_spread_ms': returning_spread_ms,
        'max_returning_spread_ms': BATCH_RETURNING_SPREAD_MAX_MS,
        'time_to_terminal_s': round(max_t_terminal - t_outage_start, 2),
        'db_terminal_after_returning_s': db_terminal_after_returning_s,
        'max_db_flush_after_restore_s': max_db_flush_after_restore_s,
        'db_flush_upper_bound_s': db_flush_upper_bound_s,
        'after_restore_s': round(max_t_terminal - t_outage_end, 2),
        'completed_during_outage': completed_during_outage,
        'terminal_during_outage': terminal_during_outage,
        'runner_observed_terminal_during_outage': runner_observed_terminal_during_outage,
        'worker_running_after': worker_state.running,
        'worker_exit_code': worker_state.exit_code,
        'worker_restart_count': worker_state.restart_count,
    }
    obs = L1SubcaseObservation(
        case_id=spec.case_id,
        fault_mode=spec.fault_mode,
        execution_mode=spec.execution_mode,
        batch_size=spec.batch_size,
        outage_s=spec.outage_s,
        outage_proven_initial=outage_proven_initial,
        outage_proven_after_returning=outage_proven_after_returning,
        outage_proven_before_restore=outage_proven_before_restore,
        mode_proven=mode_proven,
        marker_ids_match_sent=marker_ids_match_sent,
        effective_outage_after_last_return_s=effective_outage_after_last_return_s,
        outage_tolerance_s=OUTAGE_EFFECTIVE_TOLERANCE_S,
        returning_spread_ms=returning_spread_ms,
        max_returning_spread_ms=BATCH_RETURNING_SPREAD_MAX_MS,
        terminal_epoch_proven=terminal_epoch_proven,
        started_before_fault_proven=started_before_fault_proven,
        completed_during_outage=completed_during_outage,
        terminal_during_outage=terminal_during_outage,
        completed_count=completed_count,
        status=aggregate_status,
        error_code=aggregate_error_code,
        attempts_total=attempts_total,
        single_attempt_tasks_count=single_attempt_tasks_count,
        verified_results_count=verified_results_count,
        result_mismatches_count=result_mismatches_count,
        never_terminal_count=never_terminal_count,
        metrics_scraped=metrics_scraped,
        held_ends_max_during_outage=held_ends_max_during_outage,
        outage_overflow_tolerance_s=OUTAGE_NOMINAL_OVERFLOW_MAX_S,
        declared_tolerance_margin_s=OUTAGE_TOLERANCE_MARGIN_S,
        max_db_flush_after_restore_s=max_db_flush_after_restore_s,
        db_flush_upper_bound_s=db_flush_upper_bound_s,
        worker_running_after=worker_state.running,
        worker_exit_code=worker_state.exit_code,
        worker_restart_count=worker_state.restart_count,
        pre_outage_backends_connected=pre_outage_backends_connected,
        refuse_backends_dropped_to_zero=refuse_backends_dropped_to_zero,
        refuse_backends_zero_before_restore=refuse_backends_zero_before_restore,
        blackhole_backends_present_before_restore=blackhole_backends_present_before_restore,
        pause_probe_initial=pause_probe_initial,
        pause_probe_before_unpause=pause_probe_before_unpause,
    )
    return metrics, obs, task_ids


async def _verify_row_cleanup(
    fault_env: FaultEnv,
    *,
    row_id: str,
    cleanup_errors: list[str],
) -> None:
    """Stop worker/reaper cleanly, read back proxy/pause state, and verify zero leftover backends."""
    for svc in ('reaper', 'worker'):
        try:
            fault_env.stop_service_recorded(
                svc,
                running_expectation=ExitExpectation.CLEAN_STOP,
                spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
            )
        except Exception as exc:
            cleanup_errors.append(f'{row_id} stop {svc}: {type(exc).__name__}: {exc}')

    try:
        fault_env.toxiproxy.reset_all()
        for proxy_name in ('worker-pg', 'worker-session-pg'):
            proxy = fault_env.toxiproxy.get_proxy(proxy_name)
            if not bool(proxy.get('enabled', False)) or bool(proxy.get('toxics')):
                cleanup_errors.append(
                    f'{row_id}: proxy {proxy_name!r} not clean after reset '
                    f'(enabled={proxy.get("enabled")}, toxics={proxy.get("toxics")})',
                )
    except Exception as exc:
        cleanup_errors.append(f'{row_id} toxiproxy cleanup: {type(exc).__name__}: {exc}')

    try:
        _ensure_postgres_unpaused(fault_env.docker, phase=f'{row_id}_cleanup')
        if fault_env.docker.inspect('postgres').paused:
            cleanup_errors.append(f'{row_id}: postgres remained paused after cleanup')
    except Exception as exc:
        cleanup_errors.append(f'{row_id} postgres unpause cleanup: {type(exc).__name__}: {exc}')

    try:
        drained, remaining = await _wait_app_backends_zero(
            fault_env.direct_db_url,
            app_names=ROW_CLEANUP_APP_NAMES,
            timeout_s=BACKEND_DRAIN_WAIT_S,
        )
        if not drained:
            leftover = {k: v for k, v in remaining.items() if v}
            cleanup_errors.append(f'{row_id}: leftover PostgreSQL backends after stop: {leftover}')
            terminate_app_backends_and_wait(
                fault_env.direct_db_url,
                application_names=ROW_CLEANUP_APP_NAMES,
                timeout_s=BACKEND_DRAIN_WAIT_S,
            )
    except Exception as exc:
        cleanup_errors.append(f'{row_id} backend cleanup check: {type(exc).__name__}: {exc}')


def _format_subcase_summary(case: dict[str, Any]) -> str:
    cid = str(case['case_id'])
    status = str(case['status'])
    span_tag = '>3.5s' if case.get('exceeds_old_retry_span') else 'control<=3.5s'
    if case.get('setup_failed'):
        return f'{cid}[{span_tag}]=SETUP_FAILED ({case.get("setup_error")})'
    batch_size = int(case['batch_size'])
    completed = int(case['completed_count'])
    verified = int(case.get('verified_results_count', 0))
    single_att = int(case.get('single_attempt_tasks_count', 0))
    held_max = int(case.get('held_ends_max_during_outage', 0))
    db_flush = case.get('max_db_flush_after_restore_s')
    alive = case['worker_running_after']
    restarts = int(case.get('worker_restart_count', 0))
    err = case.get('error_code')
    count_frag = f'{completed}/{batch_size}' if batch_size > 1 else status
    err_frag = f', err={err}' if err else ''
    return (
        f'{cid}[{span_tag}]={count_frag} (verified={verified}/{batch_size}, '
        f'single_att={single_att}/{batch_size}, held_max={held_max}, '
        f'db_flush={db_flush}s, worker_alive={alive}, restarts={restarts}{err_frag})'
    )


async def _execute_l1_row(
    fault_env: FaultEnv,
    *,
    row_id: str,
    specs: tuple[L1SubcaseSpec, ...],
    fault_label: str,
    invariant_label: str,
) -> None:
    started = time.monotonic()
    timing = fault_env.timing
    is_default_bounds = timing.name == 'default-bounds'
    outage_tolerance_s = timing.outage_tolerance_ms / 1_000.0
    precondition_label = (
        f'Linux Docker Compose stack; profile={timing.name} '
        f'(database_outage_tolerance=tolerate({outage_tolerance_s:g}s, '
        f'{timing.held_results_budget_mib} MiB), '
        f'fail_closed_window={timing.fail_closed_window_s:g}s, '
        f'regain_bound={timing.liveness_regain_bound_s:g}s, '
        f'old_retry_span={OLD_RETRY_SPAN_S:g}s)'
    )

    cases: list[dict[str, Any]] = []
    sub_obs: list[L1SubcaseObservation] = []
    expected_task_ids: list[str] = []
    cleanup_errors: list[str] = []

    for spec in specs:
        try:
            m, o, tids = await _run_outage_case(
                fault_env,
                spec,
                cleanup_errors=cleanup_errors,
            )
            cases.append(m)
            sub_obs.append(o)
            expected_task_ids.extend(tids)
        except AssertionError:
            raise
        except (_PreFaultSetupError, MonitoringReadError) as exc:
            m, o = _setup_failed_subcase(
                spec,
                error_message=f'{type(exc).__name__}: {exc}',
            )
            cases.append(m)
            sub_obs.append(o)
        except Exception as exc:
            if not fault_env.fault_injected:
                m, o = _setup_failed_subcase(
                    spec,
                    error_message=f'{type(exc).__name__}: {exc}',
                )
                cases.append(m)
                sub_obs.append(o)
            else:
                raise

    await _verify_row_cleanup(
        fault_env,
        row_id=row_id,
        cleanup_errors=cleanup_errors,
    )

    subcase_decisions = {
        obs.case_id: _evaluate_l01_subcase(
            obs,
            is_default_bounds=is_default_bounds,
            fail_closed_window_s=timing.fail_closed_window_s,
            outage_tolerance_s=outage_tolerance_s,
        )
        for obs in sub_obs
    }
    subcase_verdicts = {case_id: d.verdict.value for case_id, d in subcase_decisions.items()}
    subcase_reasons = {case_id: d.reason.value for case_id, d in subcase_decisions.items()}
    decision = decide_l01_verdict(
        L1Observation(
            is_default_bounds=is_default_bounds,
            fail_closed_window_s=timing.fail_closed_window_s,
            outage_tolerance_s=outage_tolerance_s,
            cases=tuple(sub_obs),
            cleanup_failed=bool(cleanup_errors),
        ),
    )

    summary_parts = [_format_subcase_summary(c) for c in cases]
    if not is_default_bounds:
        summary_parts.append(
            f'[fast outage_tolerance={outage_tolerance_s:g}s / '
            f'fail_closed_window={timing.fail_closed_window_s:g}s]',
        )
    if cleanup_errors:
        summary_parts.append(f'cleanup_errors={cleanup_errors}')

    record = RowRecord(
        row=row_id,
        fault=fault_label,
        invariant=invariant_label,
        clients='Python',
        precondition=precondition_label,
        verdict=decision.verdict,
        calibrated=is_default_bounds,
        summary='; '.join(summary_parts),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': timing.name,
            'verdict_reason': decision.reason,
            'outage_tolerance_s': outage_tolerance_s,
            'fail_closed_window_s': timing.fail_closed_window_s,
            'old_retry_span_s': OLD_RETRY_SPAN_S,
            'fast_fail_closed_confounded': not is_default_bounds,
            'subcase_verdicts': subcase_verdicts,
            'subcase_reasons': subcase_reasons,
            'cleanup_errors': cleanup_errors,
            'cases': cases,
        },
    )
    await fault_env.verify_and_record(record, expected_task_ids=expected_task_ids)
    if cleanup_errors:
        pytest.fail(
            f'{row_id}: cleanup errors recorded beside verdict {record.verdict.value}: '
            f'{cleanup_errors}',
        )


@pytest.mark.fault_row('L1-refuse')
@pytest.mark.asyncio(loop_scope='session')
async def test_l01_refuse_at_finalize(fault_env: FaultEnv) -> None:
    """Fault Row L1-refuse (task-end-survives-outage/refuse): 2s control, 5s, and the long refusal."""
    timing = fault_env.timing
    long_s = refuse_long_outage_s(timing)
    await _execute_l1_row(
        fault_env,
        row_id='L1-refuse',
        specs=l1_refuse_subcases(timing),
        fault_label=(
            'Active DB connection refusal (Toxiproxy enabled=False) at ISOLATED finalize '
            f'(2s control below old 3.5s span; 5s and {long_s:g}s past old span inside '
            f'{timing.outage_tolerance_s:g}s tolerance)'
        ),
        invariant_label=(
            f'ISOLATED task results match expected values and survive 2s, 5s, and {long_s:g}s DB refusal '
            'within outage tolerance with zero worker restarts, 1 attempt per task, and 1 terminal history row'
        ),
    )


@pytest.mark.fault_row('L1-blackhole')
@pytest.mark.asyncio(loop_scope='session')
async def test_l01_blackhole_at_finalize(fault_env: FaultEnv) -> None:
    """Fault Row L1-blackhole (task-end-survives-outage/blackhole): 30s silent packet drop."""
    await _execute_l1_row(
        fault_env,
        row_id='L1-blackhole',
        specs=L1_BLACKHOLE_SUBCASES,
        fault_label=(
            'Silent network blackhole (Toxiproxy timeout=0, open worker backends preserved) '
            'at ISOLATED finalize (30s = 20s child marker end + 10s held-end window)'
        ),
        invariant_label=(
            'ISOLATED task result matches expected value and survives 30s silent blackhole '
            '(past 20s child finalizing marker bound and old 3.5s span) with held_ends >= 1, '
            'zero worker restarts, 1 attempt, and 1 terminal history row'
        ),
    )


@pytest.mark.fault_row('L1-pause')
@pytest.mark.asyncio(loop_scope='session')
async def test_l01_pause_at_finalize(fault_env: FaultEnv) -> None:
    """Fault Row L1-pause (task-end-survives-outage/pause): 30s frozen PostgreSQL container."""
    await _execute_l1_row(
        fault_env,
        row_id='L1-pause',
        specs=L1_PAUSE_SUBCASES,
        fault_label=(
            'Frozen PostgreSQL server (docker pause postgres, live TCP sockets) '
            'at ISOLATED finalize (30s = 20s child marker end + 10s held-end window; finalize survival only)'
        ),
        invariant_label=(
            'ISOLATED task result matches expected value and survives 30s PostgreSQL pause '
            '(past 20s child finalizing marker bound and old 3.5s span) with held_ends >= 1, '
            'zero worker restarts, 1 attempt, and 1 terminal history row '
            '(statement-deadline enforcement is checked separately)'
        ),
    )


@pytest.mark.fault_row('L1-modes')
@pytest.mark.asyncio(loop_scope='session')
async def test_l01_modes_and_batch_at_finalize(fault_env: FaultEnv) -> None:
    """Fault Row L1-modes (task-end-survives-outage/modes): SHARED_ASYNC, SHARED_THREAD, 64-row batch."""
    await _execute_l1_row(
        fault_env,
        row_id='L1-modes',
        specs=L1_MODES_SUBCASES,
        fault_label=(
            'Active DB refusal at finalize across SHARED_ASYNC, SHARED_THREAD, and simultaneous '
            '64-row SHARED_ASYNC batch end (2s controls; 5s past old 3.5s span)'
        ),
        invariant_label=(
            'Shared-mode and 64-row batch task results all match expected values and survive '
            '2s and 5s DB refusal with zero worker restarts, 1 attempt per task, and 1 terminal history row per task'
        ),
    )


def _with_app_name(db_url: str, app_name: str) -> str:
    base, sep, qs = db_url.partition('?')
    parts = [
        p
        for p in (qs.split('&') if sep and qs else [])
        if p and not p.startswith('application_name=')
    ]
    parts.append(f'application_name={app_name}')
    return f'{base}?{"&".join(parts)}'


def _extract_error_code_str(task_err: TaskError[Any]) -> str | None:
    code = task_err.code
    if code is None:
        return None
    if hasattr(code, 'value'):
        return str(code.value)
    return str(code)


async def _wait_single_task_read_bounded(
    handle: TaskHandle[Any, Any],
    *,
    timeout_s: float,
) -> tuple[ReadResult[Any, TaskError[Any]] | None, TaskDetail | None, bool]:
    deadline = time.monotonic() + timeout_s
    last_read: ReadResult[Any, TaskError[Any]] | None = None
    while True:
        remaining_s = deadline - time.monotonic()
        if remaining_s <= 0.0:
            detail = await read_task_detail(instance.app, handle.task_id)
            if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
                return last_read, detail, False
            return last_read, detail, True
        wait_ms = min(RESULT_WAIT_SLICE_MAX_MS, max(MIN_WAIT_SLICE_MS, int(remaining_s * 1_000)))
        read = await handle.get_async(wait_ms=wait_ms)
        last_read = read
        match read:
            case Ok():
                detail = await read_task_detail(instance.app, handle.task_id)
                return read, detail, False
            case Err(err_value=ReadWaitTimeout()):
                detail = await read_task_detail(instance.app, handle.task_id)
                if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
                    return read, detail, False
            case Err(err_value=ReadDatabaseError()):
                await asyncio.sleep(
                    min(TRANSIENT_READ_RETRY_S, max(0.0, deadline - time.monotonic())),
                )
            case Err():
                detail = await read_task_detail(instance.app, handle.task_id)
                if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
                    return read, detail, False
                return read, detail, True


@dataclass(frozen=True, slots=True)
class _L1LockBounds:
    held_span_s: float
    min_lock_held_s: float
    span_lower_s: float
    span_upper_s: float
    held_1_to_0_lower_s: float
    held_1_to_0_upper_s: float
    lock_poll_ceiling_s: float
    recovery_upper_bound_s: float
    min_livez_head_samples: int
    min_livez_before_event: int
    min_livez_after_event: int


def _compute_min_livez_samples(
    window_s: float,
    *,
    interval_s: float = L1_LOCK_LIVEZ_SAMPLE_INTERVAL_S,
) -> int:
    """Derive minimum ``/livez`` sample count from ``window_s`` and ``interval_s``. Pure."""
    if interval_s <= 0.0:
        raise ValueError(f'interval_s must be > 0, got {interval_s}')
    return max(
        L1_LOCK_MIN_LIVEZ_SAMPLES_FLOOR,
        int((max(0.0, window_s) / interval_s) * L1_LOCK_LIVEZ_COVERAGE_RATIO),
    )


def _compute_l1_lock_bounds(timing: ProfileTiming) -> _L1LockBounds:
    """Derive all L1-lock hold, event, held-1->0, recovery, and probe bounds from profile constants. Pure."""
    held_span_s = timing.held_span_s
    min_lock_held_s = round(held_span_s + L1_LOCK_PAST_SPAN_MARGIN_S, 3)
    span_lower_s = round(max(0.0, held_span_s - L1_LOCK_SPAN_LOWER_SLACK_S), 3)
    span_upper_s = round(held_span_s + L1_LOCK_SPAN_UPPER_OVERSHOOT_S, 3)
    held_1_to_0_lower_s = round(
        max(0.0, held_span_s - L1_LOCK_SPAN_LOWER_SLACK_S - L1_LOCK_HELD_TO_ZERO_POLL_SLACK_S),
        3,
    )
    held_1_to_0_upper_s = round(span_upper_s + L1_LOCK_HELD_TO_ZERO_POLL_SLACK_S, 3)
    lock_poll_ceiling_s = round(
        max(min_lock_held_s, FINALIZING_MARKER_END_S + span_upper_s)
        + L1_LOCK_EVENT_WAIT_MARGIN_S,
        3,
    )
    recovery_upper_bound_s = round(
        timing.running_stale_s + timing.check_interval_s + L1_LOCK_RECOVERY_EXTRA_S,
        3,
    )
    return _L1LockBounds(
        held_span_s=held_span_s,
        min_lock_held_s=min_lock_held_s,
        span_lower_s=span_lower_s,
        span_upper_s=span_upper_s,
        held_1_to_0_lower_s=held_1_to_0_lower_s,
        held_1_to_0_upper_s=held_1_to_0_upper_s,
        lock_poll_ceiling_s=lock_poll_ceiling_s,
        recovery_upper_bound_s=recovery_upper_bound_s,
        min_livez_head_samples=_compute_min_livez_samples(min_lock_held_s),
        min_livez_before_event=_compute_min_livez_samples(held_span_s),
        min_livez_after_event=_compute_min_livez_samples(L1_LOCK_POST_EVENT_MIN_HOLD_S),
    )


def _should_end_l1_lock_hold(
    *,
    lock_elapsed_s: float,
    min_lock_held_s: float,
    all_span_signals_seen: bool,
    post_event_elapsed_s: float | None,
    post_event_min_hold_s: float = L1_LOCK_POST_EVENT_MIN_HOLD_S,
) -> bool:
    """Return whether the L1-lock poll loop has satisfied span signals and named hold margins. Pure."""
    return (
        all_span_signals_seen
        and lock_elapsed_s >= min_lock_held_s
        and post_event_elapsed_s is not None
        and post_event_elapsed_s >= post_event_min_hold_s
    )


def _classify_l1_lock_waiters(
    waiters: Sequence[TableLockWaiter],
) -> tuple[str | None, float | None, bool]:
    """Identify end-write and finalizing-marker lock waiters from ``pg_stat_activity.query``. Pure."""
    matched_end_stmt: str | None = None
    end_wait_pg_epoch: float | None = None
    marker_blocked = False
    for waiter in waiters:
        q_lower = waiter.query.lower()
        if L1_LOCK_MARKER_WRITE_SQL_FRAGMENT in q_lower:
            marker_blocked = True
        if matched_end_stmt is None:
            for frag in L1_LOCK_END_WRITE_SQL_FRAGMENTS:
                if frag in q_lower:
                    matched_end_stmt = frag
                    end_wait_pg_epoch = (
                        waiter.query_start_epoch
                        if waiter.query_start_epoch is not None
                        else waiter.pg_clock_epoch
                    )
                    break
    return matched_end_stmt, end_wait_pg_epoch, marker_blocked


def _parse_iso_epoch(raw: object) -> float | None:
    """Parse an ISO-8601 timestamp string into a UTC epoch float, or ``None``. Pure."""
    if not isinstance(raw, str) or not raw:
        return None
    normalized = raw[:-1] + '+00:00' if raw.endswith('Z') else raw
    try:
        return datetime.fromisoformat(normalized).timestamp()
    except ValueError:
        return None


def _sample_livez_ok(metrics_client: WorkerMetricsClient) -> bool:
    """Query public ``/livez`` once and return whether HTTP 200 was answered."""
    try:
        return metrics_client.get_livez().status == HTTP_OK_STATUS
    except _L1_LOCK_PROBE_ERRORS:
        return False


async def _wait_metrics_text_ready(
    metrics_client: WorkerMetricsClient,
    *,
    label: str,
    timeout_s: float = L1_LOCK_METRICS_READY_TIMEOUT_S,
) -> str:
    """Wait until a service's public ``/metrics`` endpoint answers HTTP 200 during setup."""
    deadline = time.monotonic() + timeout_s
    last_err: Exception | None = None
    while True:
        try:
            return await asyncio.to_thread(metrics_client.get_metrics_text)
        except _L1_LOCK_PROBE_ERRORS as exc:
            last_err = exc
            if time.monotonic() >= deadline:
                raise _PreFaultSetupError(
                    f'{label} /metrics not ready within {timeout_s}s: {last_err}',
                ) from exc
            await asyncio.sleep(L1_LOCK_METRICS_READY_POLL_S)


@dataclass(frozen=True, slots=True)
class _TailRecoveryRead:
    read: ReadResult[Any, TaskError[Any]] | None
    detail: TaskDetail | None
    timed_out: bool
    elapsed_s: float
    worker_running_throughout: bool
    worker_exit_code: int | None
    livez_attempts: int
    livez_ok: int


async def _wait_single_task_read_with_livez(
    fault_env: FaultEnv,
    handle: TaskHandle[Any, Any],
    *,
    metrics_client: WorkerMetricsClient,
    timeout_s: float,
) -> _TailRecoveryRead:
    """Wait for terminal recovery while sampling worker container state and ``/livez``."""
    t_start = time.monotonic()
    deadline = t_start + timeout_s
    slice_ms = max(MIN_WAIT_SLICE_MS, int(L1_LOCK_LIVEZ_SAMPLE_INTERVAL_S * 1_000))
    last_read: ReadResult[Any, TaskError[Any]] | None = None
    worker_running_throughout = True
    worker_exit_code: int | None = None
    livez_attempts = 0
    livez_ok = 0
    last_sample_mono = -1.0

    async def _sample_tail() -> None:
        nonlocal worker_running_throughout, worker_exit_code
        nonlocal livez_attempts, livez_ok, last_sample_mono
        st = fault_env.docker.inspect('worker')
        if not st.running and worker_running_throughout:
            worker_running_throughout = False
            worker_exit_code = st.exit_code
        ok = await asyncio.to_thread(_sample_livez_ok, metrics_client)
        livez_attempts += 1
        if ok:
            livez_ok += 1
        last_sample_mono = time.monotonic()

    # Immediate sample right at unlock (tail start).
    await _sample_tail()

    while True:
        remaining_s = deadline - time.monotonic()
        if remaining_s <= 0.0:
            detail = await read_task_detail(instance.app, handle.task_id)
            await _sample_tail()
            elapsed_s = round(time.monotonic() - t_start, 3)
            if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
                return _TailRecoveryRead(
                    read=last_read,
                    detail=detail,
                    timed_out=False,
                    elapsed_s=elapsed_s,
                    worker_running_throughout=worker_running_throughout,
                    worker_exit_code=worker_exit_code,
                    livez_attempts=livez_attempts,
                    livez_ok=livez_ok,
                )
            return _TailRecoveryRead(
                read=last_read,
                detail=detail,
                timed_out=True,
                elapsed_s=elapsed_s,
                worker_running_throughout=worker_running_throughout,
                worker_exit_code=worker_exit_code,
                livez_attempts=livez_attempts,
                livez_ok=livez_ok,
            )

        wait_ms = min(slice_ms, max(MIN_WAIT_SLICE_MS, int(remaining_s * 1_000)))
        read = await handle.get_async(wait_ms=wait_ms)
        last_read = read

        match read:
            case Ok():
                detail = await read_task_detail(instance.app, handle.task_id)
                await _sample_tail()
                return _TailRecoveryRead(
                    read=read,
                    detail=detail,
                    timed_out=False,
                    elapsed_s=round(time.monotonic() - t_start, 3),
                    worker_running_throughout=worker_running_throughout,
                    worker_exit_code=worker_exit_code,
                    livez_attempts=livez_attempts,
                    livez_ok=livez_ok,
                )
            case Err(err_value=ReadWaitTimeout()):
                await _sample_tail()
                detail = await read_task_detail(instance.app, handle.task_id)
                if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
                    return _TailRecoveryRead(
                        read=read,
                        detail=detail,
                        timed_out=False,
                        elapsed_s=round(time.monotonic() - t_start, 3),
                        worker_running_throughout=worker_running_throughout,
                        worker_exit_code=worker_exit_code,
                        livez_attempts=livez_attempts,
                        livez_ok=livez_ok,
                    )
            case Err(err_value=ReadDatabaseError()):
                if (time.monotonic() - last_sample_mono) >= L1_LOCK_LIVEZ_SAMPLE_INTERVAL_S:
                    await _sample_tail()
                await asyncio.sleep(
                    min(TRANSIENT_READ_RETRY_S, max(0.0, deadline - time.monotonic())),
                )
            case Err():
                detail = await read_task_detail(instance.app, handle.task_id)
                await _sample_tail()
                is_terminal = detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES
                return _TailRecoveryRead(
                    read=read,
                    detail=detail,
                    timed_out=not is_terminal,
                    elapsed_s=round(time.monotonic() - t_start, 3),
                    worker_running_throughout=worker_running_throughout,
                    worker_exit_code=worker_exit_code,
                    livez_attempts=livez_attempts,
                    livez_ok=livez_ok,
                )


@pytest.mark.fault_row('L1-lock')
@pytest.mark.asyncio(loop_scope='session')
async def test_l01_lock_past_span_at_finalize(fault_env: FaultEnv) -> None:
    """Fault Row L1-lock (``task-end-survives-outage/lock``): table lock past EndWriteSpan."""
    started = time.monotonic()
    timing = fault_env.timing
    is_default_bounds = timing.name == 'default-bounds'
    bounds = _compute_l1_lock_bounds(timing)

    fault_label = (
        f'LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE at ISOLATED finalize '
        f'held >= {bounds.min_lock_held_s:g}s (derived EndWriteSpan min(RB, F)={bounds.held_span_s:g}s '
        f'+ {L1_LOCK_PAST_SPAN_MARGIN_S:g}s margin)'
    )
    invariant_label = (
        f'Public AttemptRecorded(AttemptRecordEndWriteSpanEnded(last_send=ROW_UNCHANGED)) '
        f'(inside lock window, duration in [{bounds.span_lower_s:g}s, {bounds.span_upper_s:g}s]), '
        f'horsies_finalize_span_ended_total=+1, and held_ends 1->0 in '
        f'[{bounds.held_1_to_0_lower_s:g}s, {bounds.held_1_to_0_upper_s:g}s]; '
        'worker stays alive across head (lock) and tail (recovery wait) /livez probes with 0 restarts '
        'and completes a follow-up task; recovery (attributed via horsies_recovery_tasks_total across '
        'worker and reaper) marks the abandoned attempt FAILED (WORKER_CRASHED) with 1 attempt only '
        '(no second attempt; child-exit/overlap check not exercised) within recovery bound after unlock'
    )
    precondition_label = (
        f'Linux Docker Compose stack; profile={timing.name} '
        f'(held_span=min(RB={timing.liveness_regain_bound_s:g}s, '
        f'F={timing.finalizing_stale_threshold_ms / 1000.0:g}s)={bounds.held_span_s:g}s, '
        f'min_lock_held={bounds.min_lock_held_s:g}s, '
        f'running_stale={timing.running_stale_s:g}s, '
        f'E={WORST_END_AFTER_DEADLINE_S:g}s)'
    )

    cleanup_errors: list[str] = []
    cleanup_done = False
    expected_task_ids: list[str] = []
    metrics_client = WorkerMetricsClient(
        fault_env.worker_metrics_url,
        timeout_s=METRICS_SCRAPE_TIMEOUT_S,
    )
    reaper_metrics_client = WorkerMetricsClient(
        fault_env.reaper_metrics_url,
        timeout_s=METRICS_SCRAPE_TIMEOUT_S,
    )
    run_id = fault_env.new_run_id('l1_lock')
    case_id = 'lock_past_span'
    hold_timeout_s = max(HOLD_TIMEOUT_MIN_S, bounds.lock_poll_ceiling_s + HOLD_TIMEOUT_MARGIN_S)

    fault_env.clear_fault_injected()
    setup_error: str | None = None
    post_fault_error: str | None = None
    handle: TaskHandle[Any, Any] | None = None
    task_id = ''
    mode_proven = False
    marker_id_matches_sent = False
    returning_marker_matches_sent = False
    started_before_lock_proven = False
    worker_restart_base = 0
    reaper_restart_base = 0
    span_ended_before = 0
    worker_recovery_before = 0
    reaper_recovery_before = 0

    lock_granted_initial = False
    lock_still_held_before_unlock = False
    end_write_blocked_on_lock_seen = False
    end_write_blocked_after_lock_start = False
    end_write_blocked_statement: str | None = None
    end_write_first_blocked_offset_s: float | None = None
    marker_write_blocked_on_lock_seen = False
    metrics_scrape_ok_count = 0
    metrics_scrape_failed_count = 0
    held_ends_seen_during_lock = False
    held_ends_max_during_lock = 0
    held_ends_after_span_ended = -1
    first_held_ends_mono: float | None = None
    held_ends_returned_zero_mono: float | None = None
    held_1_to_0_duration_s: float | None = None
    span_ended_metric_delta = 0
    span_ended_event_seen = False
    span_ended_event_last_send: str | None = None
    span_ended_event_record_duration_s: float | None = None
    span_ended_event_at_iso: str | None = None
    span_ended_event_at_epoch: float | None = None
    span_ended_event_ts_wall: float | None = None
    span_ended_event_during_lock = False
    lock_held_s = 0.0
    worker_running_throughout = True
    worker_running_after = False
    worker_exit_code: int | None = None
    worker_restart_delta = 0
    worker_livez_head_attempts = 0
    worker_livez_head_ok = 0
    worker_livez_head_before_event = 0
    worker_livez_head_after_event = 0
    worker_livez_tail_attempts = 0
    worker_livez_tail_ok = 0
    min_worker_livez_tail_samples = L1_LOCK_MIN_LIVEZ_SAMPLES_FLOOR
    worker_livez_ok_after = False
    reaper_running_after = False
    reaper_restart_delta = 0
    recovered = False
    recovered_status: str | None = None
    recovered_error_code: str | None = None
    attempts_count = 0
    recorded_by: str | None = None
    recovery_after_unlock_s: float | None = None
    worker_recovery_running_failed_delta = 0
    reaper_recovery_running_failed_delta = 0
    recovery_metrics_scraped = False
    followup_task_succeeded = False

    try:
        try:
            # Start worker alone first so reaper cannot steal the ISOLATED task during setup.
            if fault_env.docker.inspect('reaper').running:
                fault_env.stop_service_recorded(
                    'reaper',
                    running_expectation=ExitExpectation.CLEAN_STOP,
                    spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
                )
            await fault_env.start_worker_ready()
            worker_restart_base = fault_env.docker.inspect('worker').restart_count

            sent = await fault_l1_finalize.send_async(
                run_id=run_id,
                case_id=case_id,
                hold_timeout_s=hold_timeout_s,
            )
            if not is_ok(sent):
                raise _PreFaultSendError(f'send_async failed: {sent}')
            handle = sent.ok_value
            task_id = str(handle.task_id)
            expected_task_ids.append(task_id)

            try:
                ready_marker = fault_env.wait_marker(
                    run_id,
                    f'{case_id}_ready.json',
                    timeout_s=MARKER_READY_TIMEOUT_S,
                )
            except TimeoutError as exc:
                raise _PreFaultSetupError(f'ready marker timeout: {exc}') from exc

            mode_proven = execution_mode_matches_marker(TaskExecutionKind.ISOLATED, ready_marker)
            marker_id_matches_sent = str(ready_marker.get('task_id')) == task_id

            detail_pre = await read_task_detail(instance.app, handle.task_id)
            att_start = task_attempt_started_epoch(detail_pre) if detail_pre is not None else None
            if att_start is None:
                raise _PreFaultSetupError(
                    f'task {task_id} had no public attempt.started_at before lock',
                )

            await fault_env.start_reaper_ready()
            reaper_restart_base = fault_env.docker.inspect('reaper').restart_count

            pre_worker_metrics = await _wait_metrics_text_ready(
                metrics_client,
                label='worker',
            )
            pre_reaper_metrics = await _wait_metrics_text_ready(
                reaper_metrics_client,
                label='reaper',
            )
            span_ended_before = parse_finalize_span_ended_total(pre_worker_metrics)
            worker_recovery_before = parse_recovery_tasks(
                pre_worker_metrics,
                action='running_failed',
            )
            reaper_recovery_before = parse_recovery_tasks(
                pre_reaper_metrics,
                action='running_failed',
            )

            pg_pre_lock_epoch = fetch_pg_clock_epoch(fault_env.direct_db_url)
            started_before_lock_proven = att_start < pg_pre_lock_epoch
        except _L1_LOCK_OPERATIONAL_ERRORS as exc:
            setup_error = f'{type(exc).__name__}: {exc}'

        if setup_error is None and handle is not None:
            pg_pre_unlock_epoch: float | None = None
            t_lock_start_wall = 0.0
            t_unlock_wall = 0.0
            try:
                locker_conn: psycopg.Connection[Any] | None = None
                locker_pid = 0
                pg_lock_acquired_epoch = 0.0
                try:
                    locker_conn = psycopg.connect(
                        _with_app_name(fault_env.direct_db_url, L1_LOCK_HOLDER_APP_NAME),
                        autocommit=False,
                    )
                    try:
                        with locker_conn.cursor() as cur:
                            cur.execute('SELECT pg_backend_pid()')
                            pid_row = cur.fetchone()
                            locker_pid = int(pid_row[0]) if pid_row is not None else 0
                            cur.execute(f'SET LOCAL lock_timeout = {L1_LOCK_ACQUIRE_TIMEOUT_MS}')
                            cur.execute('LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE')
                        lock_granted_initial = has_granted_table_lock(
                            fault_env.direct_db_url,
                            table_name='horsies_tasks',
                            pid=locker_pid,
                            lock_mode='AccessExclusiveLock',
                        )
                        pg_lock_acquired_epoch = fetch_pg_clock_epoch(fault_env.direct_db_url)
                    except psycopg.errors.LockNotAvailable as exc:
                        setup_error = f'LockNotAvailable acquiring ACCESS EXCLUSIVE: {exc}'

                    if setup_error is None:
                        t_lock_start = time.monotonic()
                        t_lock_start_wall = time.time()
                        fault_env.mark_fault_injected(
                            f'L1-lock ACCESS EXCLUSIVE on horsies_tasks past span={bounds.held_span_s:g}s '
                            f'(min_hold={bounds.min_lock_held_s:g}s)',
                        )

                        async def _sample_head_livez() -> None:
                            nonlocal worker_livez_head_attempts, worker_livez_head_ok
                            nonlocal worker_livez_head_before_event, worker_livez_head_after_event
                            ok = await asyncio.to_thread(_sample_livez_ok, metrics_client)
                            worker_livez_head_attempts += 1
                            if ok:
                                worker_livez_head_ok += 1
                            if span_ended_event_seen:
                                worker_livez_head_after_event += 1
                            else:
                                worker_livez_head_before_event += 1

                        # Immediate head /livez sample at lock start before releasing body gate.
                        await _sample_head_livez()
                        last_head_livez_mono = time.monotonic()

                        # Release body gate immediately while horsies_tasks is locked.
                        fault_env.write_gate(run_id, f'{case_id}_go')
                        ret_marker = fault_env.wait_marker(
                            run_id,
                            f'{case_id}_returning.json',
                            timeout_s=MARKER_RETURNING_TIMEOUT_S,
                        )
                        returning_marker_matches_sent = str(ret_marker.get('task_id')) == task_id

                        poll_deadline = t_lock_start + bounds.lock_poll_ceiling_s
                        span_ended_all_seen_mono: float | None = None
                        while time.monotonic() < poll_deadline:
                            st = fault_env.docker.inspect('worker')
                            if not st.running:
                                worker_running_throughout = False
                                worker_exit_code = st.exit_code
                                break

                            if not end_write_blocked_on_lock_seen:
                                _, waiters = list_table_lock_waiters(
                                    fault_env.direct_db_url,
                                    table_name='horsies_tasks',
                                    application_name='fault_worker',
                                    query_any_contains=L1_LOCK_WAIT_SQL_FRAGMENTS,
                                )
                                matched_end, end_wait_pg_epoch, saw_marker = (
                                    _classify_l1_lock_waiters(waiters)
                                )
                                if saw_marker:
                                    marker_write_blocked_on_lock_seen = True
                                if matched_end is not None and end_wait_pg_epoch is not None:
                                    end_write_blocked_on_lock_seen = True
                                    end_write_blocked_statement = matched_end
                                    end_write_first_blocked_offset_s = round(
                                        time.monotonic() - t_lock_start,
                                        3,
                                    )
                                    end_write_blocked_after_lock_start = (
                                        end_wait_pg_epoch >= pg_lock_acquired_epoch
                                    )

                            try:
                                mtext = await asyncio.to_thread(metrics_client.get_metrics_text)
                                metrics_scrape_ok_count += 1
                                cur_held = parse_held_ends(mtext)
                                cur_span_ended = parse_finalize_span_ended_total(mtext)
                                now_scrape = time.monotonic()
                                if cur_held >= 1:
                                    held_ends_seen_during_lock = True
                                    if first_held_ends_mono is None:
                                        first_held_ends_mono = now_scrape
                                    held_ends_max_during_lock = max(
                                        held_ends_max_during_lock,
                                        cur_held,
                                    )
                                elif (
                                    first_held_ends_mono is not None
                                    and held_ends_returned_zero_mono is None
                                ):
                                    held_ends_returned_zero_mono = now_scrape
                                    held_1_to_0_duration_s = round(
                                        held_ends_returned_zero_mono - first_held_ends_mono,
                                        3,
                                    )
                                span_ended_metric_delta = cur_span_ended - span_ended_before
                                held_ends_after_span_ended = cur_held
                            except _L1_LOCK_PROBE_ERRORS:
                                metrics_scrape_failed_count += 1

                            if not span_ended_event_seen:
                                events = fault_env.read_jsonl(
                                    EVENTS_DIR_NAME,
                                    END_WRITE_SPAN_ENDED_EVENTS_FILE,
                                )
                                for ev in events:
                                    if str(ev.get('task_id')) == task_id:
                                        span_ended_event_seen = True
                                        span_ended_event_last_send = str(ev.get('last_send'))
                                        raw_dur = ev.get('record_duration_s')
                                        if isinstance(raw_dur, (int, float)):
                                            span_ended_event_record_duration_s = round(
                                                float(raw_dur),
                                                3,
                                            )
                                        raw_at = ev.get('at')
                                        if isinstance(raw_at, str):
                                            span_ended_event_at_iso = raw_at
                                            span_ended_event_at_epoch = _parse_iso_epoch(raw_at)
                                        raw_ts_wall = ev.get('ts_wall')
                                        if isinstance(raw_ts_wall, (int, float)):
                                            span_ended_event_ts_wall = float(raw_ts_wall)
                                        break

                            now_loop = time.monotonic()
                            if (now_loop - last_head_livez_mono) >= L1_LOCK_LIVEZ_SAMPLE_INTERVAL_S:
                                await _sample_head_livez()
                                last_head_livez_mono = time.monotonic()

                            all_span_signals_seen = (
                                span_ended_metric_delta >= 1
                                and held_ends_after_span_ended == 0
                                and span_ended_event_seen
                            )
                            if all_span_signals_seen and span_ended_all_seen_mono is None:
                                span_ended_all_seen_mono = time.monotonic()

                            now_check = time.monotonic()
                            post_event_elapsed_s = (
                                now_check - span_ended_all_seen_mono
                                if span_ended_all_seen_mono is not None
                                else None
                            )
                            if _should_end_l1_lock_hold(
                                lock_elapsed_s=now_check - t_lock_start,
                                min_lock_held_s=bounds.min_lock_held_s,
                                all_span_signals_seen=all_span_signals_seen,
                                post_event_elapsed_s=post_event_elapsed_s,
                            ):
                                break

                            await asyncio.sleep(OUTAGE_POLL_INTERVAL_S)

                        if worker_running_throughout:
                            await _sample_head_livez()

                        lock_still_held_before_unlock = has_granted_table_lock(
                            fault_env.direct_db_url,
                            table_name='horsies_tasks',
                            pid=locker_pid,
                            lock_mode='AccessExclusiveLock',
                        )
                        # Sample PostgreSQL's own clock BEFORE releasing ACCESS EXCLUSIVE so no
                        # recovery commit on horsies_tasks can precede pg_pre_unlock_epoch.
                        pg_pre_unlock_epoch = fetch_pg_clock_epoch(fault_env.direct_db_url)
                        t_unlock_wall = time.time()
                        lock_held_s = round(time.monotonic() - t_lock_start, 3)
                finally:
                    if locker_conn is not None and not locker_conn.closed:
                        try:
                            locker_conn.rollback()
                        finally:
                            locker_conn.close()

                if setup_error is None:
                    if (
                        span_ended_event_seen
                        and span_ended_event_at_epoch is not None
                        and span_ended_event_ts_wall is not None
                    ):
                        event_at_in_lock = (
                            (t_lock_start_wall - DB_CLOCK_SKEW_S)
                            <= span_ended_event_at_epoch
                            <= (t_unlock_wall + DB_CLOCK_SKEW_S)
                        )
                        event_ts_in_lock = (
                            (t_lock_start_wall - DB_CLOCK_SKEW_S)
                            <= span_ended_event_ts_wall
                            <= (t_unlock_wall + DB_CLOCK_SKEW_S)
                        )
                        event_handler_prompt = (
                            abs(span_ended_event_ts_wall - span_ended_event_at_epoch)
                            <= L1_LOCK_SPAN_UPPER_SLACK_S
                        )
                        span_ended_event_during_lock = (
                            event_at_in_lock and event_ts_in_lock and event_handler_prompt
                        )

                    # Wait for recovery after unlock while sampling tail /livez continuously.
                    tail = await _wait_single_task_read_with_livez(
                        fault_env,
                        handle,
                        metrics_client=metrics_client,
                        timeout_s=bounds.recovery_upper_bound_s,
                    )
                    worker_livez_tail_attempts = tail.livez_attempts
                    worker_livez_tail_ok = tail.livez_ok
                    min_worker_livez_tail_samples = _compute_min_livez_samples(tail.elapsed_s)
                    if not tail.worker_running_throughout:
                        worker_running_after = False
                        if worker_exit_code is None:
                            worker_exit_code = tail.worker_exit_code

                    if not tail.timed_out and tail.detail is not None:
                        recovered_status = tail.detail.task_row.status
                        recovered = recovered_status in TERMINAL_TASK_STATUSES
                        attempts_count = len(tail.detail.attempts)
                        if tail.detail.attempts:
                            recorded_by = attempt_recorded_by_kind(tail.detail.attempts[0].phases)
                        recovered_error_code = tail.detail.task_row.error_code
                        if isinstance(tail.read, Ok) and isinstance(tail.read.ok_value, Failed):
                            recovered_error_code = _extract_error_code_str(
                                tail.read.ok_value.error,
                            )
                        term_epoch = task_terminal_epoch(tail.detail)
                        if term_epoch is not None and pg_pre_unlock_epoch is not None:
                            # Same PostgreSQL clock; zero skew tolerance.
                            recovery_after_unlock_s = round(term_epoch - pg_pre_unlock_epoch, 3)

                    worker_after = fault_env.docker.inspect('worker')
                    worker_running_after = worker_after.running and tail.worker_running_throughout
                    if not worker_after.running and worker_exit_code is None:
                        worker_exit_code = worker_after.exit_code
                    worker_restart_delta = worker_after.restart_count - worker_restart_base

                    reaper_after = fault_env.docker.inspect('reaper')
                    reaper_running_after = reaper_after.running
                    reaper_restart_delta = reaper_after.restart_count - reaper_restart_base

                    # Public attribution of stale recovery across worker and reaper before stopping reaper.
                    if worker_running_after and reaper_running_after:
                        try:
                            post_worker_metrics = await asyncio.to_thread(
                                metrics_client.get_metrics_text,
                            )
                            post_reaper_metrics = await asyncio.to_thread(
                                reaper_metrics_client.get_metrics_text,
                            )
                            worker_recovery_running_failed_delta = (
                                parse_recovery_tasks(post_worker_metrics, action='running_failed')
                                - worker_recovery_before
                            )
                            reaper_recovery_running_failed_delta = (
                                parse_recovery_tasks(post_reaper_metrics, action='running_failed')
                                - reaper_recovery_before
                            )
                            recovery_metrics_scraped = True
                        except _L1_LOCK_PROBE_ERRORS:
                            recovery_metrics_scraped = False

                    if worker_running_after:
                        try:
                            livez = await asyncio.to_thread(metrics_client.get_livez)
                            readyz = await asyncio.to_thread(metrics_client.get_readyz)
                            worker_livez_ok_after = (
                                livez.status == HTTP_OK_STATUS and readyz.status == HTTP_OK_STATUS
                            )
                        except _L1_LOCK_PROBE_ERRORS:
                            worker_livez_ok_after = False

                    # Stop reaper so ONLY the surviving worker can claim & finish the follow-up task.
                    if worker_running_after:
                        fault_env.stop_service_recorded(
                            'reaper',
                            running_expectation=ExitExpectation.CLEAN_STOP,
                            spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
                        )
                        followup_label = f'l1_lock_followup:{run_id}'
                        sent_followup = await fault_echo.send_async(label=followup_label)
                        if is_ok(sent_followup):
                            followup_handle = sent_followup.ok_value
                            expected_task_ids.append(str(followup_handle.task_id))
                            f_read, f_detail, f_timed_out = await _wait_single_task_read_bounded(
                                followup_handle,
                                timeout_s=L1_LOCK_FOLLOWUP_TIMEOUT_S,
                            )
                            followup_task_succeeded = (
                                not f_timed_out
                                and f_detail is not None
                                and f_detail.task_row.status == 'COMPLETED'
                                and isinstance(f_read, Ok)
                                and isinstance(f_read.ok_value, Succeeded)
                                and f_read.ok_value.value == followup_label
                            )
            except _L1_LOCK_OPERATIONAL_ERRORS as exc:
                if not fault_env.fault_injected:
                    setup_error = f'{type(exc).__name__}: {exc}'
                else:
                    post_fault_error = f'{type(exc).__name__}: {exc}'

        await _verify_row_cleanup(
            fault_env,
            row_id='L1-lock',
            cleanup_errors=cleanup_errors,
        )
        cleanup_done = True
    finally:
        if not cleanup_done:
            await _verify_row_cleanup(
                fault_env,
                row_id='L1-lock',
                cleanup_errors=cleanup_errors,
            )

    obs = L1LockObservation(
        held_span_s=bounds.held_span_s,
        min_lock_held_s=bounds.min_lock_held_s,
        span_duration_lower_bound_s=bounds.span_lower_s,
        span_duration_upper_bound_s=bounds.span_upper_s,
        held_1_to_0_lower_bound_s=bounds.held_1_to_0_lower_s,
        held_1_to_0_upper_bound_s=bounds.held_1_to_0_upper_s,
        recovery_upper_bound_s=bounds.recovery_upper_bound_s,
        lock_granted_initial=lock_granted_initial,
        lock_still_held_before_unlock=lock_still_held_before_unlock,
        end_write_blocked_on_lock_seen=end_write_blocked_on_lock_seen,
        end_write_blocked_after_lock_start=end_write_blocked_after_lock_start,
        end_write_blocked_statement=end_write_blocked_statement,
        mode_proven=mode_proven,
        marker_id_matches_sent=marker_id_matches_sent,
        returning_marker_matches_sent=returning_marker_matches_sent,
        started_before_lock_proven=started_before_lock_proven,
        metrics_scrape_ok_count=metrics_scrape_ok_count,
        metrics_scrape_failed_count=metrics_scrape_failed_count,
        held_ends_seen_during_lock=held_ends_seen_during_lock,
        held_ends_after_span_ended=held_ends_after_span_ended,
        held_1_to_0_duration_s=held_1_to_0_duration_s,
        span_ended_metric_delta=span_ended_metric_delta,
        span_ended_event_seen=span_ended_event_seen,
        span_ended_event_last_send=span_ended_event_last_send,
        span_ended_event_record_duration_s=span_ended_event_record_duration_s,
        span_ended_event_during_lock=span_ended_event_during_lock,
        lock_held_s=lock_held_s,
        worker_running_throughout=worker_running_throughout,
        worker_running_after=worker_running_after,
        worker_exit_code=worker_exit_code,
        worker_restart_count=worker_restart_delta,
        worker_livez_head_attempts=worker_livez_head_attempts,
        worker_livez_head_ok=worker_livez_head_ok,
        worker_livez_head_before_event=worker_livez_head_before_event,
        worker_livez_head_after_event=worker_livez_head_after_event,
        min_worker_livez_head_samples=bounds.min_livez_head_samples,
        min_worker_livez_before_event=bounds.min_livez_before_event,
        min_worker_livez_after_event=bounds.min_livez_after_event,
        worker_livez_tail_attempts=worker_livez_tail_attempts,
        worker_livez_tail_ok=worker_livez_tail_ok,
        min_worker_livez_tail_samples=min_worker_livez_tail_samples,
        worker_livez_ok_after=worker_livez_ok_after,
        reaper_running_after=reaper_running_after,
        reaper_restart_count=reaper_restart_delta,
        recovered=recovered,
        recovered_status=recovered_status,
        recovered_error_code=recovered_error_code,
        attempts_count=attempts_count,
        recorded_by=recorded_by,
        recovery_after_unlock_s=recovery_after_unlock_s,
        worker_recovery_running_failed_delta=worker_recovery_running_failed_delta,
        reaper_recovery_running_failed_delta=reaper_recovery_running_failed_delta,
        recovery_metrics_scraped=recovery_metrics_scraped,
        followup_task_succeeded=followup_task_succeeded,
        setup_failed=setup_error is not None,
        post_fault_error=post_fault_error,
    )
    decision = decide_l01_lock_verdict(obs)

    if setup_error is not None:
        summary = f'SETUP_FAILED: {setup_error}'
    elif post_fault_error is not None:
        summary = f'INCONCLUSIVE (post-fault harness error): {post_fault_error}'
    else:
        summary = (
            f'lock={lock_held_s}s>={bounds.min_lock_held_s:g}s (span={bounds.held_span_s:g}s), '
            f'blocked={end_write_blocked_statement}@{end_write_first_blocked_offset_s}s, '
            f'held={held_ends_max_during_lock}->{held_ends_after_span_ended} '
            f'({held_1_to_0_duration_s}s), '
            f'span_ended_metric=+{span_ended_metric_delta}, '
            f'event={span_ended_event_seen}({span_ended_event_last_send}@{span_ended_event_record_duration_s}s,'
            f'in_lock={span_ended_event_during_lock}), '
            f'worker_alive={worker_running_throughout}/{worker_running_after} '
            f'(restarts={worker_restart_delta}, '
            f'livez_head={worker_livez_head_ok}/{worker_livez_head_attempts}, '
            f'livez_tail={worker_livez_tail_ok}/{worker_livez_tail_attempts}, '
            f'after={worker_livez_ok_after}, followup={followup_task_succeeded}), '
            f'recovered={recovered_status}/{recovered_error_code} '
            f'(att={attempts_count}, by={recorded_by}, '
            f'rec_delta=w:{worker_recovery_running_failed_delta}/r:{reaper_recovery_running_failed_delta}, '
            f'after_unlock={recovery_after_unlock_s}s)'
        )
    if cleanup_errors:
        summary = f'{summary}; cleanup_errors={cleanup_errors}'

    record = RowRecord(
        row='L1-lock',
        fault=fault_label,
        invariant=invariant_label,
        clients='Python',
        precondition=precondition_label,
        verdict=decision.verdict,
        calibrated=is_default_bounds,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': timing.name,
            'held_span_s': bounds.held_span_s,
            'min_lock_held_s': bounds.min_lock_held_s,
            'lock_past_span_margin_s': L1_LOCK_PAST_SPAN_MARGIN_S,
            'span_duration_lower_bound_s': bounds.span_lower_s,
            'span_duration_upper_bound_s': bounds.span_upper_s,
            'held_1_to_0_lower_bound_s': bounds.held_1_to_0_lower_s,
            'held_1_to_0_upper_bound_s': bounds.held_1_to_0_upper_s,
            'recovery_upper_bound_s': bounds.recovery_upper_bound_s,
            'lock_held_s': lock_held_s,
            'lock_granted_initial': lock_granted_initial,
            'lock_still_held_before_unlock': lock_still_held_before_unlock,
            'end_write_blocked_on_lock_seen': end_write_blocked_on_lock_seen,
            'end_write_blocked_after_lock_start': end_write_blocked_after_lock_start,
            'end_write_blocked_statement': end_write_blocked_statement,
            'end_write_first_blocked_offset_s': end_write_first_blocked_offset_s,
            'marker_write_blocked_on_lock_seen': marker_write_blocked_on_lock_seen,
            'metrics_scrape_ok_count': metrics_scrape_ok_count,
            'metrics_scrape_failed_count': metrics_scrape_failed_count,
            'held_ends_max_during_lock': held_ends_max_during_lock,
            'held_ends_after_span_ended': held_ends_after_span_ended,
            'held_1_to_0_duration_s': held_1_to_0_duration_s,
            'span_ended_metric_delta': span_ended_metric_delta,
            'span_ended_event_seen': span_ended_event_seen,
            'span_ended_event_last_send': span_ended_event_last_send,
            'span_ended_event_record_duration_s': span_ended_event_record_duration_s,
            'span_ended_event_at': span_ended_event_at_iso,
            'span_ended_event_ts_wall': span_ended_event_ts_wall,
            'span_ended_event_during_lock': span_ended_event_during_lock,
            'worker_running_throughout': worker_running_throughout,
            'worker_running_after': worker_running_after,
            'worker_exit_code': worker_exit_code,
            'worker_restart_count': worker_restart_delta,
            'worker_livez_head_attempts': worker_livez_head_attempts,
            'worker_livez_head_ok': worker_livez_head_ok,
            'worker_livez_head_before_event': worker_livez_head_before_event,
            'worker_livez_head_after_event': worker_livez_head_after_event,
            'min_worker_livez_head_samples': bounds.min_livez_head_samples,
            'min_worker_livez_before_event': bounds.min_livez_before_event,
            'min_worker_livez_after_event': bounds.min_livez_after_event,
            'worker_livez_tail_attempts': worker_livez_tail_attempts,
            'worker_livez_tail_ok': worker_livez_tail_ok,
            'min_worker_livez_tail_samples': min_worker_livez_tail_samples,
            'worker_livez_ok_after': worker_livez_ok_after,
            'reaper_running_after': reaper_running_after,
            'reaper_restart_count': reaper_restart_delta,
            'recovered': recovered,
            'recovered_status': recovered_status,
            'recovered_error_code': recovered_error_code,
            'attempts_count': attempts_count,
            'recorded_by': recorded_by,
            'recovery_after_unlock_s': recovery_after_unlock_s,
            'worker_recovery_running_failed_delta': worker_recovery_running_failed_delta,
            'reaper_recovery_running_failed_delta': reaper_recovery_running_failed_delta,
            'recovery_metrics_scraped': recovery_metrics_scraped,
            'followup_task_succeeded': followup_task_succeeded,
            'cleanup_errors': cleanup_errors,
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=expected_task_ids,
        final_exit_expectation=ExitExpectation.CLEAN_STOP,
    )
    if cleanup_errors:
        pytest.fail(
            f'L1-lock: cleanup errors recorded beside verdict {record.verdict.value}: '
            f'{cleanup_errors}',
        )
