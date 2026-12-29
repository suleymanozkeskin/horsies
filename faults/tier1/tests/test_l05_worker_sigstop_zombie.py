"""Fault Rows ``L5-{after-beats,before-first-beat}-{isolated-retryable,isolated-default,shared-async,shared-thread}``.

Sends ``SIGSTOP`` strictly to the ``perennial worker`` parent PID (via Docker Exec
API; ``compose.yaml`` uses ``init: true`` so the worker parent is not PID 1),
keeping all four child processes unfrozen across every execution mode and both
crash policies:

1. ``isolated_retryable`` (``ISOLATED``, ``retry_for=[WORKER_CRASHED]``)
2. ``isolated_default_policy`` (``ISOLATED``, default no-retry policy)
3. ``shared_async`` (``SHARED_ASYNC``, ``retry_for=[WORKER_CRASHED]``)
4. ``shared_thread`` (``SHARED_THREAD``, ``retry_for=[WORKER_CRASHED]``)

Two ``@pytest.mark.asyncio`` tests execute the two run-lease phases and emit
one independent ``RowRecord`` verdict per ``(phase, mode)`` (8 manifest IDs):
- ``after-beats``: waits for derived ``min_passes`` runner beats in
  ``perennial_heartbeats`` (with head/tail and upper-count checks), then
  ``SIGSTOP``s the parent; proves every child self-terminates with exit code
  ``83`` inside ``[lower_bound, upper_bound]`` strictly before attempt 2's
  PostgreSQL ``started_at`` (minus named margin) with zero overlap, exact
  post-``SIGCONT`` parent exit ``79`` (0 restarts), and immutable attempt-1
  history.
- ``before-first-beat``: ``SIGSTOP``s the parent before the first runner beat
  pass (``0`` runner heartbeats in ``perennial_heartbeats``); proves run-frame
  initial run leases satisfy the same bounds and invariants.
"""

from __future__ import annotations

import asyncio
import http.client
import math
import time
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Final

import psycopg
import pytest

from faults.tier1.harness.compat_api import TaskDetail, TaskHandle, is_ok, send_task

from faults.tier1.app import instance
from faults.tier1.app.config import (
    RUN_LEASE_ENDED_EXIT_CODE,
    FAIL_CLOSED_KILL_MARGIN_MS,
    LIVENESS_LOCK_LOST_EXIT_CODE,
    RUNNER_BEAT_LANDING_ALLOWANCE_MS,
    ProfileTiming,
)
from faults.tier1.app.instance import (
    fault_l5_zombie,
    fault_l5_zombie_default_policy,
    fault_l5_zombie_shared_async,
    fault_l5_zombie_shared_thread,
)
from faults.tier1.harness.db import (
    fetch_external_write_summary,
    fetch_pg_clock_epoch,
    fetch_worker_beat_state,
)
from faults.tier1.harness.docker_ctl import ChildProcState, ContainerState, ProcStatSample
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import (
    MonitoringReadError,
    read_task_detail,
    require_task_detail,
    task_attempt_started_epoch,
    wait_task_handle_detail,
)
from faults.tier1.harness.report import RowRecord, Verdict
from faults.tier1.harness.verdicts import (
    L5LeasePhase,
    L5Observation,
    L5SubcaseObservation,
    TaskExecutionKind,
    decide_l05_verdict,
    execution_mode_matches_marker,
)
from faults.tier1.tests.conftest import FaultEnv

# Exported constants reused by L37 client worker parity tests.
HOLD_TIMEOUT_MIN_S: Final = 90.0
HOLD_TIMEOUT_MARGIN_S: Final = 120.0
MARKER_ENTERED_TIMEOUT_S: Final = 30.0
SIGSTOP_SETTLE_S: Final = 0.2
ATTEMPT2_WAIT_MIN_S: Final = 60.0
ATTEMPT2_WAIT_MARGIN_S: Final = 90.0
ZOMBIE_FINISH_TIMEOUT_S: Final = 10.0
ZOMBIE_FINISH_POLL_S: Final = 0.05
EXIT_WAIT_MIN_S: Final = 10.0
EXIT_WAIT_MARGIN_S: Final = 5.0
POST_SIGCONT_SETTLE_S: Final = 1.0

# Run-lease phase and bound constants.
MS_PER_SECOND: Final = 1_000.0
MIN_NON_INIT_PID: Final = 2
L5_AFTER_BEATS_WAIT_MARGIN_S: Final = 20.0
L5_BATCH_DISPATCH_SPREAD_S: Final = 3.0
L5_PG_TX_ORDER_SLACK_S: Final = 0.5
L5_BEFORE_FIRST_BEAT_HOLD_S: Final = 1.0
L5_BEFORE_FIRST_BEAT_HOLD_MIN_HB_S: Final = 5.0
L5_BEFORE_FIRST_BEAT_MAX_SETUP_ATTEMPTS: Final = 4
L5_BEFORE_FIRST_BEAT_RETRY_CLEANUP_TIMEOUT_S: Final = 20.0
L5_BEFORE_FIRST_BEAT_PHASE_ALIGN_S: Final = 0.05
L5_BEATS_POLL_S: Final = 0.25
L5_LEASE_POLL_S: Final = 0.25
# Harness exec + scheduler slack around child self-exit (upper bound adds
# core FAIL_CLOSED_KILL_MARGIN_MS = 500 ms + poll + slack; lower bound subtracts
# observed lease age at SIGSTOP + core RUNNER_BEAT_LANDING_ALLOWANCE_MS + slack).
L5_LEASE_SCHED_SLACK_S: Final = 2.0
L5_LEASE_LOWER_SLACK_S: Final = 1.0
L5_STOP_BEFORE_ATTEMPT2_MARGIN_S: Final = 0.5
L5_ROW_TOTAL_SLACK_S: Final = 60.0
_L5_OP_ERRORS: Final = (
    http.client.HTTPException,
    OSError,
    TimeoutError,
    RuntimeError,
    psycopg.Error,
    MonitoringReadError,
)


@dataclass(frozen=True, slots=True)
class L5SubcaseSpec:
    case_id: str
    row_suffix: str
    execution_mode: TaskExecutionKind
    retryable: bool


L5_SUBCASES: Final[tuple[L5SubcaseSpec, ...]] = (
    L5SubcaseSpec('isolated_retryable', 'isolated-retryable', TaskExecutionKind.ISOLATED, True),
    L5SubcaseSpec('isolated_default_policy', 'isolated-default', TaskExecutionKind.ISOLATED, False),
    L5SubcaseSpec('shared_async', 'shared-async', TaskExecutionKind.SHARED_ASYNC, True),
    L5SubcaseSpec('shared_thread', 'shared-thread', TaskExecutionKind.SHARED_THREAD, True),
)


@dataclass(frozen=True, slots=True)
class L5AfterBeatsBounds:
    """Derived runner-beat count and head/tail bounds for ``AFTER_BEATS``."""

    min_passes: int
    max_passes: int
    max_head_gap_s: float
    max_tail_gap_s: float


def l5_row_id_for(lease_phase: L5LeasePhase, spec: L5SubcaseSpec) -> str:
    """Return the independent manifest row ID for ``(lease_phase, spec)``. Pure."""
    phase_slug = 'after-beats' if lease_phase is L5LeasePhase.AFTER_BEATS else 'before-first-beat'
    return f'L5-{phase_slug}-{spec.row_suffix}'


def derive_l5_after_beats_bounds(timing: ProfileTiming) -> L5AfterBeatsBounds:
    """Derive ``AFTER_BEATS`` pass-count and head/tail bounds from ``W`` and ``I``. Pure."""
    intervals_per_window = int(timing.fail_closed_window_s // timing.runner_heartbeat_s)
    min_passes = max(2, min(3, intervals_per_window - 1))
    landing_s = RUNNER_BEAT_LANDING_ALLOWANCE_MS / MS_PER_SECOND
    extra_passes = max(
        2,
        math.ceil((L5_BATCH_DISPATCH_SPREAD_S + L5_BEATS_POLL_S + landing_s) / timing.runner_heartbeat_s),
    )
    max_gap_s = round(timing.runner_heartbeat_s + landing_s, 3)
    return L5AfterBeatsBounds(
        min_passes=min_passes,
        max_passes=min_passes + extra_passes,
        max_head_gap_s=max_gap_s,
        max_tail_gap_s=max_gap_s,
    )


def derive_l5_before_first_beat_max_hold_s(timing: ProfileTiming) -> float:
    """Derive maximum allowed initial hold before ``SIGSTOP`` in ``BEFORE_FIRST_BEAT``. Pure."""
    landing_s = RUNNER_BEAT_LANDING_ALLOWANCE_MS / MS_PER_SECOND
    return round(min(timing.fail_closed_window_s / 2.0, timing.runner_heartbeat_s + landing_s), 3)


def derive_l5_lease_exit_upper_bound_s(timing: ProfileTiming) -> float:
    """Derive upper bound for child run-lease exit after parent ``SIGSTOP``. Pure.

    Combines ``timing.fail_closed_window_s`` (``W``), core
    ``FAIL_CLOSED_KILL_MARGIN_MS`` (500 ms budget covering 100 ms lease tick,
    100 ms log bound, frame delivery, and exit), harness poll interval, and
    scheduling slack.
    """
    kill_margin_s = FAIL_CLOSED_KILL_MARGIN_MS / MS_PER_SECOND
    return round(
        timing.fail_closed_window_s + kill_margin_s + L5_LEASE_POLL_S + L5_LEASE_SCHED_SLACK_S,
        3,
    )


def derive_l5_lease_exit_lower_bound_s(
    timing: ProfileTiming,
    *,
    lease_age_at_sigstop_s: float,
) -> float:
    """Derive lower bound for child run-lease exit after parent ``SIGSTOP``. Pure.

    Subtracts the elapsed lease age at ``SIGSTOP`` (tail from last beat in
    ``AFTER_BEATS``, or initial hold from attempt-1 ``started_at`` in
    ``BEFORE_FIRST_BEAT``), core ``RUNNER_BEAT_LANDING_ALLOWANCE_MS`` (2 s), and
    harness slack from ``W``.
    """
    landing_s = RUNNER_BEAT_LANDING_ALLOWANCE_MS / MS_PER_SECOND
    return max(
        1.0,
        round(
            timing.fail_closed_window_s - max(0.0, lease_age_at_sigstop_s) - landing_s - L5_LEASE_LOWER_SLACK_S,
            3,
        ),
    )


def derive_l5_row_total_timeout_s(timing: ProfileTiming, lease_phase: L5LeasePhase) -> float:
    """Derive overall async timeout for one L5 run-lease phase run. Pure."""
    beat_bounds = derive_l5_after_beats_bounds(timing)
    setup_budget_s = (
        timing.runner_heartbeat_s * (beat_bounds.min_passes + 1) + L5_AFTER_BEATS_WAIT_MARGIN_S
        if lease_phase is L5LeasePhase.AFTER_BEATS
        else (
            L5_BEFORE_FIRST_BEAT_MAX_SETUP_ATTEMPTS
            * (MARKER_ENTERED_TIMEOUT_S + L5_BEFORE_FIRST_BEAT_RETRY_CLEANUP_TIMEOUT_S)
        )
    )
    wait_bound_s = max(ATTEMPT2_WAIT_MIN_S, timing.running_stale_s + ATTEMPT2_WAIT_MARGIN_S)
    exit_wait_s = max(EXIT_WAIT_MIN_S, timing.fail_closed_window_s + EXIT_WAIT_MARGIN_S)
    return round(
        setup_budget_s
        + derive_l5_lease_exit_upper_bound_s(timing)
        + wait_bound_s
        + ZOMBIE_FINISH_TIMEOUT_S
        + exit_wait_s
        + POST_SIGCONT_SETTLE_S
        + L5_ROW_TOTAL_SLACK_S,
        2,
    )


def _attempt1_history_snapshot(detail: TaskDetail) -> tuple[Any, ...] | None:
    """Extract an immutable comparison tuple for attempt 1 and task-row terminal fields. Pure."""
    att1_rows = [att for att in detail.attempts if att.attempt == 1]
    if len(att1_rows) != 1:
        return None
    att1 = att1_rows[0]
    row = detail.task_row
    return (
        att1.attempt,
        att1.outcome,
        att1.will_retry,
        att1.error_code,
        att1.error_message,
        att1.failed_reason,
        att1.worker_hostname,
        att1.started_at,
        att1.finished_at,
        att1.phases,
        row.status,
        row.error_code,
        row.failed_reason,
        row.retry_count,
        row.completed_at,
        row.failed_at,
    )


def attempt1_history_unchanged(pre_detail: TaskDetail, post_detail: TaskDetail) -> bool | None:
    """Return whether attempt 1 and terminal task-row history remained unchanged after SIGCONT. Pure."""
    pre_snap = _attempt1_history_snapshot(pre_detail)
    post_snap = _attempt1_history_snapshot(post_detail)
    if pre_snap is None or post_snap is None:
        return None
    return pre_snap == post_snap and pre_detail.attempts == post_detail.attempts


@dataclass(slots=True)
class _L5SigstopGuard:
    """Tracks active ``SIGSTOP`` state so ``SIGCONT`` always executes with read-back."""

    active_parent_pid: int | None = None
    active_run_id: str | None = None
    cleanup_errors: list[str] = field(default_factory=list)
    parent_after_sigcont: ProcStatSample = field(
        default_factory=lambda: ProcStatSample(state=ChildProcState.NOT_SAMPLED),
    )


@dataclass(frozen=True, slots=True)
class _L5DispatchedBatch:
    run_id: str
    handles: dict[str, TaskHandle[Any, Any]]
    entered_markers: dict[str, dict[str, Any]]
    child_pids: dict[str, int]
    parent_pid: int
    topology_valid: bool
    attempt1_mode_ok: dict[str, bool]
    worker_hostname: str
    beat_baseline_count: int


@dataclass(frozen=True, slots=True)
class _L5SetupResult:
    batch: _L5DispatchedBatch
    t_sigstop: float
    sigstop_db_epoch: float
    parent_sample_stopped: ProcStatSample
    child_initial_samples: dict[str, ProcStatSample]
    beats_after_sigstop: dict[str, list[float]]
    seen_beats: dict[int, float]
    setup_attempts: int


@dataclass(frozen=True, slots=True)
class _L5LeaseExitRecord:
    proc_state: ChildProcState
    raw_proc_code: str | None
    exit_code: int | None
    term_signal: int | None
    exit_elapsed_s: float | None
    exit_db_epoch: float | None


@dataclass(frozen=True, slots=True)
class _L5StoppedWindowResult:
    parent_sample_before_release: ProcStatSample
    lease_exits: dict[str, _L5LeaseExitRecord]
    beats_before_sigcont: dict[str, list[float]]
    attempt1_finished: dict[str, bool]
    attempt1_resumed: dict[str, bool]
    pre_sigcont_details: dict[str, TaskDetail]
    t_terminal_done: float
    t_sigcont: float


async def _send_l5_subcase(
    spec: L5SubcaseSpec,
    *,
    run_id: str,
    hold_timeout_s: float,
) -> TaskHandle[Any, Any]:
    match (spec.execution_mode, spec.retryable):
        case (TaskExecutionKind.ISOLATED, True):
            sent = await send_task(fault_l5_zombie, 
                run_id=run_id, case_id=spec.case_id, hold_timeout_s=hold_timeout_s,
            )
        case (TaskExecutionKind.ISOLATED, False):
            sent = await send_task(fault_l5_zombie_default_policy, 
                run_id=run_id, case_id=spec.case_id, hold_timeout_s=hold_timeout_s,
            )
        case (TaskExecutionKind.SHARED_ASYNC, True):
            sent = await send_task(fault_l5_zombie_shared_async, 
                run_id=run_id, case_id=spec.case_id, hold_timeout_s=hold_timeout_s,
            )
        case (TaskExecutionKind.SHARED_THREAD, True):
            sent = await send_task(fault_l5_zombie_shared_thread, 
                run_id=run_id, case_id=spec.case_id, hold_timeout_s=hold_timeout_s,
            )
        case _:
            raise ValueError(
                f'Unsupported L5 subcase spec: mode={spec.execution_mode}, retryable={spec.retryable}',
            )
    if not is_ok(sent):
        raise RuntimeError(f'Failed to enqueue L5 subcase {spec.case_id}: {sent}')
    return sent.ok_value


def _release_all_gates(fault_env: FaultEnv, run_id: str) -> None:
    for spec in L5_SUBCASES:
        fault_env.write_gate(run_id, f'{spec.case_id}_go_attempt_1')
        if spec.retryable:
            fault_env.write_gate(run_id, f'{spec.case_id}_go_attempt_2')


async def _sample_parent_after_sigcont(fault_env: FaultEnv, pid: int) -> ProcStatSample:
    """Read back parent state after ``SIGCONT``, classifying an exited container as ``GONE``."""
    try:
        container = await asyncio.to_thread(fault_env.docker.inspect, 'worker')
        if not container.running:
            return ProcStatSample(state=ChildProcState.GONE, exit_code=container.exit_code)
    except _L5_OP_ERRORS:
        return ProcStatSample(state=ChildProcState.PROBE_FAILED)
    sample = await asyncio.to_thread(fault_env.docker.sample_proc_stat, 'worker', pid)
    if sample.state is ChildProcState.PROBE_FAILED:
        try:
            container = await asyncio.to_thread(fault_env.docker.inspect, 'worker')
            if not container.running:
                return ProcStatSample(state=ChildProcState.GONE, exit_code=container.exit_code)
        except _L5_OP_ERRORS:
            return ProcStatSample(state=ChildProcState.PROBE_FAILED)
    return sample


async def _send_sigcont_and_readback(fault_env: FaultEnv, guard: _L5SigstopGuard) -> float:
    """Send ``SIGCONT`` to any stopped parent PID, record errors, and read back parent state."""
    pid = guard.active_parent_pid
    if pid is None:
        return time.monotonic()
    t_sigcont = time.monotonic()
    try:
        await asyncio.to_thread(fault_env.docker.signal_pid, 'worker', pid, 'SIGCONT')
    except _L5_OP_ERRORS as exc:
        guard.cleanup_errors.append(f'SIGCONT pid={pid} failed: {exc}')
    await asyncio.sleep(SIGSTOP_SETTLE_S)
    readback = await _sample_parent_after_sigcont(fault_env, pid)
    guard.parent_after_sigcont = readback
    if readback.state is ChildProcState.STOPPED_OR_ZOMBIE:
        guard.cleanup_errors.append(
            f'parent pid={pid} remained stopped ({readback.raw_code}) after SIGCONT',
        )
    elif readback.state is ChildProcState.PROBE_FAILED:
        guard.cleanup_errors.append(f'parent pid={pid} read-back probe failed after SIGCONT')
    else:
        guard.active_parent_pid = None
    return t_sigcont


async def _wait_zombie_finishes(
    env: FaultEnv,
    *,
    run_id: str,
    case_ids: list[str],
    timeout_s: float,
) -> dict[str, bool]:
    """Wait asynchronously up to ``timeout_s`` for all attempt-1 finish markers."""
    finished: dict[str, bool] = {cid: False for cid in case_ids}
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        for cid in case_ids:
            if not finished[cid]:
                if env.read_marker_if_exists(run_id, f'{cid}_attempt_1_finished.json') is not None:
                    finished[cid] = True
        if all(finished.values()):
            break
        await asyncio.sleep(ZOMBIE_FINISH_POLL_S)
    return finished


async def _dispatch_l5_batch(
    fault_env: FaultEnv,
    *,
    run_id: str,
    hold_timeout_s: float,
    expected_task_ids: list[str],
) -> _L5DispatchedBatch:
    worker_hostname = await asyncio.to_thread(
        lambda: fault_env.docker.inspect('worker').hostname,
    )
    baseline = await asyncio.to_thread(
        fetch_worker_beat_state, fault_env.direct_db_url, hostname=worker_hostname,
    )
    handles: dict[str, TaskHandle[Any, Any]] = {}
    for spec in L5_SUBCASES:
        handle = await _send_l5_subcase(spec, run_id=run_id, hold_timeout_s=hold_timeout_s)
        handles[spec.case_id] = handle
        expected_task_ids.append(str(handle.task_id))

    entered_names = [f'{spec.case_id}_attempt_1_entered.json' for spec in L5_SUBCASES]
    try:
        entered_markers = await asyncio.to_thread(
            fault_env.wait_all_markers,
            run_id,
            entered_names,
            timeout_s=MARKER_ENTERED_TIMEOUT_S,
        )
    except TimeoutError:
        _release_all_gates(fault_env, run_id)
        raise

    child_pids: dict[str, int] = {}
    parent_pids: set[int] = set()
    attempt1_mode_ok: dict[str, bool] = {}
    topology_valid = True
    for spec in L5_SUBCASES:
        marker = entered_markers[f'{spec.case_id}_attempt_1_entered.json']
        cpid = int(marker['pid'])
        ppid = int(marker['ppid'])
        if not (ppid >= MIN_NON_INIT_PID and ppid != cpid):
            topology_valid = False
        child_pids[spec.case_id] = cpid
        parent_pids.add(ppid)
        attempt1_mode_ok[spec.case_id] = execution_mode_matches_marker(spec.execution_mode, marker)

    if len(parent_pids) != 1 or len(set(child_pids.values())) != len(L5_SUBCASES):
        topology_valid = False
    parent_pid = next(iter(parent_pids)) if len(parent_pids) == 1 else -1
    return _L5DispatchedBatch(
        run_id=run_id,
        handles=handles,
        entered_markers=entered_markers,
        child_pids=child_pids,
        parent_pid=parent_pid,
        topology_valid=topology_valid,
        attempt1_mode_ok=attempt1_mode_ok,
        worker_hostname=worker_hostname,
        beat_baseline_count=int(baseline['beat_count']),
    )


async def _wait_runner_beats_for_all(
    direct_db_url: str,
    *,
    hostname: str,
    baseline_count: int,
    min_beats: int,
    timeout_s: float,
) -> dict[int, float]:
    """Wait for `min_beats` beats after `baseline_count`. Returns the database time of each beat count that was seen.

    The worker row holds only the time of its newest beat, so the time of an earlier one is known only if it was read then.
    """
    seen: dict[int, float] = {}
    deadline = time.monotonic() + timeout_s
    while True:
        state = await asyncio.to_thread(
            fetch_worker_beat_state, direct_db_url, hostname=hostname,
        )
        count = int(state['beat_count'])
        alive = state.get('alive_at_epoch')
        if count > baseline_count and isinstance(alive, (int, float)):
            seen.setdefault(count, float(alive))
        if count - baseline_count >= min_beats or time.monotonic() >= deadline:
            return seen
        await asyncio.sleep(L5_BEATS_POLL_S)


def _beat_series_from_state(
    state: dict[str, Any],
    *,
    baseline_count: int,
    case_ids: tuple[str, ...],
    seen: Mapping[int, float],
) -> dict[str, list[float]]:
    """One time for each beat after `baseline_count`: the time that was seen for its count, else the newest one."""
    alive = state.get('alive_at_epoch')
    counts = range(baseline_count + 1, int(state['beat_count']) + 1)
    series = [seen.get(count, float(alive)) for count in counts] if isinstance(alive, (int, float)) else []
    return {case_id: list(series) for case_id in case_ids}


async def _read_runner_beat_series(
    direct_db_url: str,
    *,
    hostname: str,
    baseline_count: int,
    seen: Mapping[int, float],
) -> dict[str, list[float]]:
    state = await asyncio.to_thread(
        fetch_worker_beat_state, direct_db_url, hostname=hostname,
    )
    return _beat_series_from_state(
        state,
        baseline_count=baseline_count,
        case_ids=tuple(s.case_id for s in L5_SUBCASES),
        seen=seen,
    )


async def _prepare_and_sigstop_for_phase(
    fault_env: FaultEnv,
    *,
    phase_label: str,
    lease_phase: L5LeasePhase,
    hold_timeout_s: float,
    expected_task_ids: list[str],
    guard: _L5SigstopGuard,
) -> _L5SetupResult:
    """Dispatch batch, satisfy beat phase precondition, and ``SIGSTOP`` worker parent."""
    beat_bounds = derive_l5_after_beats_bounds(fault_env.timing)
    max_attempts = (
        L5_BEFORE_FIRST_BEAT_MAX_SETUP_ATTEMPTS
        if lease_phase is L5LeasePhase.BEFORE_FIRST_BEAT
        else 1
    )
    beats_wait_timeout_s = (
        fault_env.timing.runner_heartbeat_s * (beat_bounds.min_passes + 1)
        + L5_AFTER_BEATS_WAIT_MARGIN_S
    )
    prefix = 'l5_after' if lease_phase is L5LeasePhase.AFTER_BEATS else 'l5_before'

    for attempt_idx in range(1, max_attempts + 1):
        run_id = fault_env.new_run_id(f'{prefix}_{attempt_idx}')
        guard.active_run_id = run_id
        batch = await _dispatch_l5_batch(
            fault_env,
            run_id=run_id,
            hold_timeout_s=hold_timeout_s,
            expected_task_ids=expected_task_ids,
        )
        if not batch.topology_valid:
            return _L5SetupResult(
                batch=batch,
                t_sigstop=time.monotonic(),
                sigstop_db_epoch=await asyncio.to_thread(
                    fetch_pg_clock_epoch, fault_env.direct_db_url,
                ),
                parent_sample_stopped=ProcStatSample(state=ChildProcState.NOT_SAMPLED),
                child_initial_samples={
                    s.case_id: ProcStatSample(state=ChildProcState.NOT_SAMPLED)
                    for s in L5_SUBCASES
                },
                beats_after_sigstop={s.case_id: [] for s in L5_SUBCASES},
                seen_beats={},
                setup_attempts=attempt_idx,
            )

        seen_beats: dict[int, float] = {}
        if lease_phase is L5LeasePhase.AFTER_BEATS:
            seen_beats = await _wait_runner_beats_for_all(
                fault_env.direct_db_url,
                hostname=batch.worker_hostname,
                baseline_count=batch.beat_baseline_count,
                min_beats=beat_bounds.min_passes,
                timeout_s=beats_wait_timeout_s,
            )
        elif fault_env.timing.runner_heartbeat_s >= L5_BEFORE_FIRST_BEAT_HOLD_MIN_HB_S:
            await asyncio.sleep(L5_BEFORE_FIRST_BEAT_HOLD_S)

        t_sigstop = time.monotonic()
        await asyncio.to_thread(fault_env.docker.signal_pid, 'worker', batch.parent_pid, 'SIGSTOP')
        guard.active_parent_pid = batch.parent_pid
        await asyncio.sleep(SIGSTOP_SETTLE_S)
        sigstop_db_epoch = await asyncio.to_thread(fetch_pg_clock_epoch, fault_env.direct_db_url)
        parent_sample = await asyncio.to_thread(
            fault_env.docker.sample_proc_stat, 'worker', batch.parent_pid,
        )
        child_samples = {
            s.case_id: await asyncio.to_thread(
                fault_env.docker.sample_proc_stat, 'worker', batch.child_pids[s.case_id],
            )
            for s in L5_SUBCASES
        }
        beats_after = await _read_runner_beat_series(
            fault_env.direct_db_url,
            hostname=batch.worker_hostname,
            baseline_count=batch.beat_baseline_count,
            seen=seen_beats,
        )
        beat_counts = {cid: len(ts) for cid, ts in beats_after.items()}

        if (
            lease_phase is L5LeasePhase.BEFORE_FIRST_BEAT
            and any(c > 0 for c in beat_counts.values())
            and attempt_idx < max_attempts
        ):
            await _send_sigcont_and_readback(fault_env, guard)
            _release_all_gates(fault_env, run_id)
            await asyncio.gather(
                *(
                    wait_task_handle_detail(
                        instance.app,
                        batch.handles[s.case_id],
                        timeout_s=L5_BEFORE_FIRST_BEAT_RETRY_CLEANUP_TIMEOUT_S,
                    )
                    for s in L5_SUBCASES
                ),
            )
            await asyncio.sleep(L5_BEFORE_FIRST_BEAT_PHASE_ALIGN_S)
            continue

        fault_env.mark_fault_injected(
            f'{phase_label} SIGSTOP parent_pid={batch.parent_pid} beats={beat_counts}',
        )
        return _L5SetupResult(
            batch=batch,
            t_sigstop=t_sigstop,
            sigstop_db_epoch=sigstop_db_epoch,
            parent_sample_stopped=parent_sample,
            child_initial_samples=child_samples,
            beats_after_sigstop=beats_after,
            seen_beats=seen_beats,
            setup_attempts=attempt_idx,
        )

    raise AssertionError('unreachable setup loop exit')


async def _poll_children_lease_exit_while_stopped(
    fault_env: FaultEnv,
    *,
    child_pids: dict[str, int],
    t_sigstop: float,
    lease_upper_bound_s: float,
) -> dict[str, _L5LeaseExitRecord]:
    """Poll children via closed ``sample_proc_stat`` while parent stays ``SIGSTOP``d.

    Preserves the first ``GONE`` sample (along with an immediate PostgreSQL
    ``clock_timestamp()`` read and decoded zombie exit code) so a later failed
    probe can never overwrite ``GONE``.
    """
    gone_records: dict[str, _L5LeaseExitRecord] = {}
    last_samples: dict[str, ProcStatSample] = {
        cid: ProcStatSample(state=ChildProcState.NOT_SAMPLED) for cid in child_pids
    }
    deadline = t_sigstop + lease_upper_bound_s

    async def _capture_gone(sample: ProcStatSample) -> _L5LeaseExitRecord:
        elapsed = round(time.monotonic() - t_sigstop, 3)
        try:
            db_epoch: float | None = await asyncio.to_thread(
                fetch_pg_clock_epoch, fault_env.direct_db_url,
            )
        except _L5_OP_ERRORS:
            db_epoch = None
        return _L5LeaseExitRecord(
            proc_state=ChildProcState.GONE,
            raw_proc_code=sample.raw_code,
            exit_code=sample.exit_code,
            term_signal=sample.term_signal,
            exit_elapsed_s=elapsed,
            exit_db_epoch=db_epoch,
        )

    while len(gone_records) < len(child_pids):
        for case_id, cpid in child_pids.items():
            if case_id in gone_records:
                continue
            sample = await asyncio.to_thread(fault_env.docker.sample_proc_stat, 'worker', cpid)
            last_samples[case_id] = sample
            if sample.state is ChildProcState.GONE:
                gone_records[case_id] = await _capture_gone(sample)
        if len(gone_records) == len(child_pids) or time.monotonic() >= deadline:
            break
        await asyncio.sleep(L5_LEASE_POLL_S)

    records: dict[str, _L5LeaseExitRecord] = dict(gone_records)
    for case_id, cpid in child_pids.items():
        if case_id in records:
            continue
        sample = await asyncio.to_thread(fault_env.docker.sample_proc_stat, 'worker', cpid)
        last_samples[case_id] = sample
        if sample.state is ChildProcState.GONE:
            records[case_id] = await _capture_gone(sample)
        else:
            records[case_id] = _L5LeaseExitRecord(
                proc_state=sample.state,
                raw_proc_code=sample.raw_code,
                exit_code=sample.exit_code,
                term_signal=sample.term_signal,
                exit_elapsed_s=None,
                exit_db_epoch=None,
            )
    return records


async def _wait_or_read_detail_post_fault(
    handle: TaskHandle[Any, Any],
    *,
    timeout_s: float,
) -> TaskDetail:
    """Wait for terminal ``TaskDetail`` post-fault, falling back to live detail on timeout."""
    try:
        _, detail = await wait_task_handle_detail(instance.app, handle, timeout_s=timeout_s)
        return detail
    except TimeoutError:
        live_detail = await read_task_detail(instance.app, handle.task_id)
        if live_detail is not None:
            return live_detail
        raise


async def _execute_stopped_window(
    fault_env: FaultEnv,
    *,
    setup: _L5SetupResult,
    lease_upper_bound_s: float,
    wait_bound_s: float,
    guard: _L5SigstopGuard,
) -> _L5StoppedWindowResult:
    """Observe child lease exits and reaper recovery while parent stays ``SIGSTOP``d, then ``SIGCONT``."""
    batch = setup.batch
    parent_before_release = ProcStatSample(state=ChildProcState.NOT_SAMPLED)
    lease_exits: dict[str, _L5LeaseExitRecord] = {
        s.case_id: _L5LeaseExitRecord(ChildProcState.NOT_SAMPLED, None, None, None, None, None)
        for s in L5_SUBCASES
    }
    beats_before_sigcont: dict[str, list[float]] = {s.case_id: [] for s in L5_SUBCASES}
    attempt1_finished: dict[str, bool] = {s.case_id: False for s in L5_SUBCASES}
    attempt1_resumed: dict[str, bool] = {s.case_id: False for s in L5_SUBCASES}
    pre_sigcont_details: dict[str, TaskDetail] = {}
    t_terminal_done = setup.t_sigstop
    t_sigcont = setup.t_sigstop

    sigstop_active = (
        batch.topology_valid
        and guard.active_parent_pid is not None
        and setup.parent_sample_stopped.state is ChildProcState.STOPPED_OR_ZOMBIE
        and setup.parent_sample_stopped.raw_code in ('T', 't')
        and all(
            setup.child_initial_samples[s.case_id].state is ChildProcState.RUNNING
            for s in L5_SUBCASES
        )
    )
    try:
        if sigstop_active:
            await fault_env.start_reaper_ready()
            for spec in L5_SUBCASES:
                if spec.retryable:
                    fault_env.write_gate(batch.run_id, f'{spec.case_id}_go_attempt_2')
            lease_exits = await _poll_children_lease_exit_while_stopped(
                fault_env,
                child_pids=batch.child_pids,
                t_sigstop=setup.t_sigstop,
                lease_upper_bound_s=lease_upper_bound_s,
            )
            details = await asyncio.gather(
                *(
                    _wait_or_read_detail_post_fault(
                        batch.handles[s.case_id], timeout_s=wait_bound_s,
                    )
                    for s in L5_SUBCASES
                ),
            )
            t_terminal_done = time.monotonic()
            for spec, detail in zip(L5_SUBCASES, details, strict=True):
                pre_sigcont_details[spec.case_id] = detail
            beats_before_sigcont = await _read_runner_beat_series(
                fault_env.direct_db_url,
                hostname=batch.worker_hostname,
                baseline_count=batch.beat_baseline_count,
                seen=setup.seen_beats,
            )
            parent_before_release = await asyncio.to_thread(
                fault_env.docker.sample_proc_stat, 'worker', batch.parent_pid,
            )
            for spec in L5_SUBCASES:
                fault_env.write_gate(batch.run_id, f'{spec.case_id}_go_attempt_1')
            attempt1_finished = await _wait_zombie_finishes(
                fault_env,
                run_id=batch.run_id,
                case_ids=[s.case_id for s in L5_SUBCASES],
                timeout_s=ZOMBIE_FINISH_TIMEOUT_S,
            )
            for spec in L5_SUBCASES:
                attempt1_resumed[spec.case_id] = (
                    fault_env.read_marker_if_exists(batch.run_id, f'{spec.case_id}_attempt_1_resumed.json')
                    is not None
                )
        else:
            _release_all_gates(fault_env, batch.run_id)
    finally:
        t_sigcont = await _send_sigcont_and_readback(fault_env, guard)

    if len(pre_sigcont_details) < len(L5_SUBCASES):
        fallback = await asyncio.gather(
            *(
                _wait_or_read_detail_post_fault(batch.handles[s.case_id], timeout_s=wait_bound_s)
                for s in L5_SUBCASES
            ),
        )
        t_terminal_done = time.monotonic()
        for spec, detail in zip(L5_SUBCASES, fallback, strict=True):
            pre_sigcont_details[spec.case_id] = detail

    return _L5StoppedWindowResult(
        parent_sample_before_release=parent_before_release,
        lease_exits=lease_exits,
        beats_before_sigcont=beats_before_sigcont,
        attempt1_finished=attempt1_finished,
        attempt1_resumed=attempt1_resumed,
        pre_sigcont_details=pre_sigcont_details,
        t_terminal_done=t_terminal_done,
        t_sigcont=t_sigcont,
    )


def _evaluate_single_l5_subcase(
    fault_env: FaultEnv,
    *,
    spec: L5SubcaseSpec,
    lease_phase: L5LeasePhase,
    setup: _L5SetupResult,
    lease_rec: _L5LeaseExitRecord,
    beats_before_sigcont: list[float],
    pre_detail: TaskDetail,
    post_detail: TaskDetail,
    attempt1_resumed: bool,
    attempt1_finished: bool,
) -> tuple[L5SubcaseObservation, dict[str, Any]]:
    batch = setup.batch
    tid = str(batch.handles[spec.case_id].task_id)
    ext = fetch_external_write_summary(fault_env.direct_db_url, tid)
    entered_1 = batch.entered_markers[f'{spec.case_id}_attempt_1_entered.json']
    entered_2 = fault_env.read_marker_if_exists(batch.run_id, f'{spec.case_id}_attempt_2_entered.json')
    attempt2_seen = entered_2 is not None
    attempt2_mode_ok = (
        execution_mode_matches_marker(spec.execution_mode, entered_2)
        if entered_2 is not None
        else False
    )
    attempt2_distinct_host = (
        str(entered_2.get('host')) != str(entered_1.get('host'))
        if entered_2 is not None
        else False
    )
    attempt2_token_gt = (
        int(entered_2['fencing_token']) > int(entered_1['fencing_token'])
        if entered_2 is not None
        else False
    )
    att1_started_db = task_attempt_started_epoch(pre_detail, attempt=1)
    att2_started_db = task_attempt_started_epoch(pre_detail, attempt=2) if spec.retryable else None
    beats_after = setup.beats_after_sigstop.get(spec.case_id, [])

    beats_before_att2 = [
        ts for ts in beats_before_sigcont if att2_started_db is None or ts < att2_started_db
    ]
    beats_stable = beats_before_att2 == beats_after

    beat_head_gap_s: float | None = None
    beat_tail_gap_s: float | None = None
    initial_hold_s: float | None = None
    lease_lower_bound_s: float | None = None
    if lease_phase is L5LeasePhase.AFTER_BEATS:
        if beats_after and att1_started_db is not None:
            beat_head_gap_s = round(beats_after[0] - att1_started_db, 3)
        if beats_after:
            beat_tail_gap_s = round(max(0.0, setup.sigstop_db_epoch - beats_after[-1]), 3)
            lease_lower_bound_s = derive_l5_lease_exit_lower_bound_s(
                fault_env.timing, lease_age_at_sigstop_s=beat_tail_gap_s,
            )
    else:
        if att1_started_db is not None:
            initial_hold_s = round(max(0.0, setup.sigstop_db_epoch - att1_started_db), 3)
            lease_lower_bound_s = derive_l5_lease_exit_lower_bound_s(
                fault_env.timing, lease_age_at_sigstop_s=initial_hold_s,
            )

    stop_to_att2_gap_s = (
        round(att2_started_db - lease_rec.exit_db_epoch, 3)
        if (att2_started_db is not None and lease_rec.exit_db_epoch is not None)
        else None
    )
    att1_unchanged = attempt1_history_unchanged(pre_detail, post_detail)
    mode_proven = batch.attempt1_mode_ok[spec.case_id] and (attempt2_mode_ok if attempt2_seen else True)
    att_nums = [a.attempt for a in pre_detail.attempts]
    post_att_nums = [a.attempt for a in post_detail.attempts]
    committed = [c['attempt'] for c in ext['committed']]
    refused = [r['attempt'] for r in ext['refusals']]
    unfenced = [u['attempt'] for u in ext['unfenced']]
    initial_sample = setup.child_initial_samples[spec.case_id]

    metrics = {
        'case_id': spec.case_id,
        'execution_mode': spec.execution_mode.value,
        'retryable': spec.retryable,
        'task_id': tid,
        'child_pid': batch.child_pids[spec.case_id],
        'runner_beats_before_sigstop': len(beats_after),
        'beats_stable_while_stopped': beats_stable,
        'beat_head_gap_s': beat_head_gap_s,
        'beat_tail_gap_s': beat_tail_gap_s,
        'initial_hold_s': initial_hold_s,
        'child_initial_proc_state': initial_sample.state.value,
        'child_initial_raw_code': initial_sample.raw_code,
        'child_exit_proc_state': lease_rec.proc_state.value,
        'child_exit_raw_code': lease_rec.raw_proc_code,
        'child_exit_code': lease_rec.exit_code,
        'child_exit_term_signal': lease_rec.term_signal,
        'child_exit_elapsed_s': lease_rec.exit_elapsed_s,
        'lease_exit_lower_bound_s': lease_lower_bound_s,
        'child_exit_db_epoch': lease_rec.exit_db_epoch,
        'attempt2_started_db_epoch': att2_started_db,
        'stop_to_attempt2_gap_s': stop_to_att2_gap_s,
        'stop_before_attempt2_margin_s': L5_STOP_BEFORE_ATTEMPT2_MARGIN_S,
        'mode_proven': mode_proven,
        'attempt2_entry_seen': attempt2_seen,
        'attempt2_distinct_host': attempt2_distinct_host if attempt2_seen else None,
        'attempt2_token_strictly_greater': attempt2_token_gt if attempt2_seen else None,
        'status': pre_detail.task_row.status,
        'error_code': pre_detail.task_row.error_code,
        'attempts': att_nums,
        'post_sigcont_status': post_detail.task_row.status,
        'post_sigcont_attempts': post_att_nums,
        'attempt1_history_unchanged_after_sigcont': att1_unchanged,
        'committed_attempts': committed,
        'refused_attempts': refused,
        'unfenced_attempts': unfenced,
        'attempt1_resumed_while_parent_stopped': attempt1_resumed,
        'attempt1_finished_while_parent_stopped': attempt1_finished,
    }
    obs = L5SubcaseObservation(
        case_id=spec.case_id,
        execution_mode=spec.execution_mode,
        retryable=spec.retryable,
        mode_proven=mode_proven,
        child_running_while_stopped=initial_sample.state is ChildProcState.RUNNING,
        attempt2_entry_seen=attempt2_seen,
        attempt2_distinct_host=attempt2_distinct_host,
        attempt2_token_strictly_greater=attempt2_token_gt,
        status=pre_detail.task_row.status,
        error_code=pre_detail.task_row.error_code,
        post_sigcont_status=post_detail.task_row.status,
        post_sigcont_attempts=tuple(post_att_nums),
        attempts=tuple(att_nums),
        committed_attempts=tuple(committed),
        refused_attempts=tuple(refused),
        unfenced_attempts=tuple(unfenced),
        attempt1_finished_while_parent_stopped=attempt1_finished,
        attempt1_resumed_while_parent_stopped=attempt1_resumed,
        runner_beats_before_sigstop=len(beats_after),
        child_initial_state=initial_sample.state,
        child_exit_proc_state=lease_rec.proc_state,
        child_exit_raw_code=lease_rec.raw_proc_code,
        child_exit_code=lease_rec.exit_code,
        child_exit_term_signal=lease_rec.term_signal,
        child_exit_elapsed_s=lease_rec.exit_elapsed_s,
        child_exit_db_epoch=lease_rec.exit_db_epoch,
        attempt2_started_db_epoch=att2_started_db,
        lease_exit_lower_bound_s=lease_lower_bound_s,
        beat_head_gap_s=beat_head_gap_s,
        beat_tail_gap_s=beat_tail_gap_s,
        initial_hold_s=initial_hold_s,
        beats_stable_while_stopped=beats_stable,
        attempt1_history_unchanged_after_sigcont=att1_unchanged,
    )
    return obs, metrics


def _build_l5_subcase_row_record(
    *,
    spec: L5SubcaseSpec,
    timing: ProfileTiming,
    lease_phase: L5LeasePhase,
    lease_upper_bound_s: float,
    setup: _L5SetupResult,
    window: _L5StoppedWindowResult,
    guard: _L5SigstopGuard,
    worker_exit: ContainerState | None,
    worker_state_final: ContainerState,
    t_worker_exit: float,
    sub_obs: L5SubcaseObservation,
    sub_metrics: dict[str, Any],
    started: float,
) -> RowRecord:
    row_id = l5_row_id_for(lease_phase, spec)
    beat_bounds = derive_l5_after_beats_bounds(timing)
    max_hold_s = derive_l5_before_first_beat_max_hold_s(timing)
    parent_stopped_proven = (
        setup.batch.topology_valid
        and setup.parent_sample_stopped.state is ChildProcState.STOPPED_OR_ZOMBIE
        and setup.parent_sample_stopped.raw_code in ('T', 't')
        and window.parent_sample_before_release.state is ChildProcState.STOPPED_OR_ZOMBIE
        and window.parent_sample_before_release.raw_code in ('T', 't')
    )
    cleanup_err = '; '.join(guard.cleanup_errors) if guard.cleanup_errors else None
    decision = decide_l05_verdict(
        L5Observation(
            parent_stopped_proven=parent_stopped_proven,
            post_sigcont_worker_running=worker_state_final.running,
            post_sigcont_worker_exit_code=(
                None if worker_state_final.running else worker_state_final.exit_code
            ),
            subcases=(sub_obs,),
            lease_phase=lease_phase,
            min_beats_required=(
                beat_bounds.min_passes if lease_phase is L5LeasePhase.AFTER_BEATS else 0
            ),
            max_beats_allowed=(
                beat_bounds.max_passes if lease_phase is L5LeasePhase.AFTER_BEATS else 0
            ),
            lease_exit_upper_bound_s=lease_upper_bound_s,
            post_sigcont_worker_restart_count=worker_state_final.restart_count,
            parent_state_after_sigcont=guard.parent_after_sigcont.state,
            sigcont_cleanup_error=cleanup_err,
            min_beat_head_gap_s=-L5_PG_TX_ORDER_SLACK_S,
            max_beat_head_gap_s=beat_bounds.max_head_gap_s,
            max_beat_tail_gap_s=beat_bounds.max_tail_gap_s,
            max_initial_hold_s=max_hold_s,
            stop_before_attempt2_margin_s=L5_STOP_BEFORE_ATTEMPT2_MARGIN_S,
        ),
    )
    phase_desc = (
        f'after [{beat_bounds.min_passes}, {beat_bounds.max_passes}] runner beats'
        if lease_phase is L5LeasePhase.AFTER_BEATS
        else 'before first runner beat pass (0 runner heartbeats in DB)'
    )
    fault_label = (
        f'SIGSTOP worker parent PID only ({phase_desc}; {spec.execution_mode.value} '
        f'retryable={spec.retryable}; worker connects through Toxiproxy with no toxic set) '
        'past running_stale_threshold, then SIGCONT'
    )
    invariant_label = (
        f'Child exits with code {RUN_LEASE_ENDED_EXIT_CODE} inside '
        f'[{sub_metrics["lease_exit_lower_bound_s"]}s, {lease_upper_bound_s}s] '
        f'strictly before attempt 2 started_at (margin {L5_STOP_BEFORE_ATTEMPT2_MARGIN_S}s, DB clock); '
        f'post-SIGCONT parent exits strictly {LIVENESS_LOCK_LOST_EXIT_CODE} (0 restarts) '
        'with unchanged attempt-1 history'
    )
    summary = (
        f'phase={lease_phase.value} mode={spec.case_id} parent_pid={setup.batch.parent_pid} '
        f'(T->{guard.parent_after_sigcont.state.value}) beats={sub_metrics["runner_beats_before_sigstop"]} '
        f'proc={sub_metrics["child_exit_proc_state"]} code={sub_metrics["child_exit_code"]} '
        f'exit={sub_metrics["child_exit_elapsed_s"]}s in '
        f'[{sub_metrics["lease_exit_lower_bound_s"]},{lease_upper_bound_s}]s '
        f'gap_to_att2={sub_metrics["stop_to_attempt2_gap_s"]}s '
        f'status={sub_metrics["status"]} att={sub_metrics["attempts"]} '
        f'att1_unchanged={sub_metrics["attempt1_history_unchanged_after_sigcont"]} '
        f'post_SIGCONT_exit={worker_state_final.exit_code}(running={worker_state_final.running},'
        f'restarts={worker_state_final.restart_count},'
        f'dt={round(t_worker_exit - window.t_sigcont, 2)}s)'
    )
    if cleanup_err:
        summary = f'{summary} | cleanup_errors={cleanup_err}'
    return RowRecord(
        row=row_id,
        fault=fault_label,
        invariant=invariant_label,
        clients='Python',
        precondition=f'fail_stale_running=True; child run lease active; profile={timing.name}',
        verdict=decision.verdict,
        calibrated=timing.name == 'default-bounds',
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': timing.name,
            'lease_phase': lease_phase.value,
            'setup_attempts': setup.setup_attempts,
            'lease_exit_upper_bound_s': lease_upper_bound_s,
            'beat_min_passes': beat_bounds.min_passes if lease_phase is L5LeasePhase.AFTER_BEATS else 0,
            'beat_max_passes': beat_bounds.max_passes if lease_phase is L5LeasePhase.AFTER_BEATS else 0,
            'topology_valid': setup.batch.topology_valid,
            'parent_pid': setup.batch.parent_pid,
            'parent_state_stopped': setup.parent_sample_stopped.raw_code,
            'parent_state_before_child_release': window.parent_sample_before_release.raw_code,
            'parent_state_after_sigcont': guard.parent_after_sigcont.state.value,
            'cleanup_errors': list(guard.cleanup_errors),
            'sigstop_to_terminal_s': round(window.t_terminal_done - setup.t_sigstop, 2),
            'worker_exited_post_sigcont': worker_exit is not None,
            'worker_exit_code': worker_state_final.exit_code,
            'worker_restart_count': worker_state_final.restart_count,
            'worker_exit_after_sigcont_s': (
                round(t_worker_exit - window.t_sigcont, 2) if worker_exit is not None else None
            ),
            **sub_metrics,
        },
    )


def _record_phase_operational_failure(
    fault_env: FaultEnv,
    *,
    lease_phase: L5LeasePhase,
    timing: ProfileTiming,
    verdict: Verdict,
    reason: str,
    started: float,
    cleanup_errors: list[str],
) -> None:
    """Record explicit typed ``SETUP_FAILED`` or ``INCONCLUSIVE`` verdicts for all 4 mode rows."""
    suffix = f' | cleanup_errors={"; ".join(cleanup_errors)}' if cleanup_errors else ''
    full_reason = f'{reason}{suffix}'
    for spec in L5_SUBCASES:
        row_id = l5_row_id_for(lease_phase, spec)
        fault_label = f'SIGSTOP worker parent ({lease_phase.value}, {spec.case_id})'
        precondition = f'fail_stale_running=True; child run lease active; profile={timing.name}'
        if verdict is Verdict.SETUP_FAILED:
            fault_env.record_setup_failed(
                row=row_id,
                fault=fault_label,
                invariant='L5 run-lease setup completed before fault injection',
                clients='Python',
                precondition=precondition,
                reason=full_reason,
                duration_s=round(time.monotonic() - started, 2),
                metrics={'profile': timing.name, 'cleanup_errors': list(cleanup_errors)},
            )
        else:
            fault_env.capture_logs(row_id)
            fault_env.reporter.record(
                RowRecord(
                    row=row_id,
                    fault=fault_label,
                    invariant='L5 run-lease observation completed cleanly',
                    clients='Python',
                    precondition=precondition,
                    verdict=Verdict.INCONCLUSIVE,
                    calibrated=False,
                    summary=full_reason,
                    duration_s=round(time.monotonic() - started, 2),
                    invariants_ok=True,
                    metrics={'profile': timing.name, 'cleanup_errors': list(cleanup_errors)},
                ),
            )


async def _run_l5_lease_phase(
    fault_env: FaultEnv,
    *,
    lease_phase: L5LeasePhase,
) -> None:
    started = time.monotonic()
    timing = fault_env.timing
    lease_upper_bound_s = derive_l5_lease_exit_upper_bound_s(timing)
    row_timeout_s = derive_l5_row_total_timeout_s(timing, lease_phase)
    phase_label = 'L5-after-beats' if lease_phase is L5LeasePhase.AFTER_BEATS else 'L5-before-first-beat'
    beat_bounds = derive_l5_after_beats_bounds(timing)
    beats_budget_s = (
        timing.runner_heartbeat_s * (beat_bounds.min_passes + 1)
        if lease_phase is L5LeasePhase.AFTER_BEATS
        else 0.0
    )
    hold_timeout_s = max(HOLD_TIMEOUT_MIN_S, beats_budget_s + timing.running_stale_s + HOLD_TIMEOUT_MARGIN_S)
    wait_bound_s = max(ATTEMPT2_WAIT_MIN_S, timing.running_stale_s + ATTEMPT2_WAIT_MARGIN_S)

    guard = _L5SigstopGuard()
    expected_task_ids: list[str] = []
    setup: _L5SetupResult | None = None
    window: _L5StoppedWindowResult | None = None
    worker_exit: ContainerState | None = None
    worker_state_final: ContainerState | None = None
    t_worker_exit = started
    post_sigcont_details: dict[str, TaskDetail] = {}

    try:
        async with asyncio.timeout(row_timeout_s):
            await fault_env.start_worker_ready()
            setup = await _prepare_and_sigstop_for_phase(
                fault_env,
                phase_label=phase_label,
                lease_phase=lease_phase,
                hold_timeout_s=hold_timeout_s,
                expected_task_ids=expected_task_ids,
                guard=guard,
            )
            window = await _execute_stopped_window(
                fault_env,
                setup=setup,
                lease_upper_bound_s=lease_upper_bound_s,
                wait_bound_s=wait_bound_s,
                guard=guard,
            )
            exit_wait_s = max(EXIT_WAIT_MIN_S, timing.fail_closed_window_s + EXIT_WAIT_MARGIN_S)
            worker_exit = await asyncio.to_thread(
                fault_env.docker.wait_exit, 'worker', timeout_s=exit_wait_s,
            )
            t_worker_exit = time.monotonic()
            worker_state_final = await asyncio.to_thread(fault_env.docker.inspect, 'worker')
            if not worker_state_final.running:
                fault_env.record_worker_exit(
                    'worker', worker_state_final, expectation=ExitExpectation.FAIL_CLOSED,
                )
            await asyncio.sleep(POST_SIGCONT_SETTLE_S)
            post_sigcont_details = {
                spec.case_id: await require_task_detail(
                    instance.app, setup.batch.handles[spec.case_id].task_id,
                )
                for spec in L5_SUBCASES
            }
    except _L5_OP_ERRORS as exc:
        if guard.active_parent_pid is not None:
            await _send_sigcont_and_readback(fault_env, guard)
        if guard.active_run_id is not None:
            _release_all_gates(fault_env, guard.active_run_id)
        verdict = Verdict.INCONCLUSIVE if fault_env.fault_injected else Verdict.SETUP_FAILED
        stage = 'post-fault' if fault_env.fault_injected else 'pre-fault'
        _record_phase_operational_failure(
            fault_env,
            lease_phase=lease_phase,
            timing=timing,
            verdict=verdict,
            reason=f'Operational error ({stage}): {type(exc).__name__}: {exc}',
            started=started,
            cleanup_errors=guard.cleanup_errors,
        )
        if fault_env.assert_all_green:
            raise AssertionError(
                f'{phase_label} recorded {verdict.value} under FAULT_ASSERT_ALL_GREEN=1: {exc}',
            ) from exc
        return
    finally:
        if guard.active_parent_pid is not None:
            await _send_sigcont_and_readback(fault_env, guard)
        if guard.active_run_id is not None:
            _release_all_gates(fault_env, guard.active_run_id)

    assert setup is not None and window is not None and worker_state_final is not None
    records: list[RowRecord] = []
    for spec in L5_SUBCASES:
        sub_obs, sub_metrics = await asyncio.to_thread(
            _evaluate_single_l5_subcase,
            fault_env,
            spec=spec,
            lease_phase=lease_phase,
            setup=setup,
            lease_rec=window.lease_exits[spec.case_id],
            beats_before_sigcont=window.beats_before_sigcont[spec.case_id],
            pre_detail=window.pre_sigcont_details[spec.case_id],
            post_detail=post_sigcont_details[spec.case_id],
            attempt1_resumed=window.attempt1_resumed[spec.case_id],
            attempt1_finished=window.attempt1_finished[spec.case_id],
        )
        records.append(
            _build_l5_subcase_row_record(
                spec=spec,
                timing=timing,
                lease_phase=lease_phase,
                lease_upper_bound_s=lease_upper_bound_s,
                setup=setup,
                window=window,
                guard=guard,
                worker_exit=worker_exit,
                worker_state_final=worker_state_final,
                t_worker_exit=t_worker_exit,
                sub_obs=sub_obs,
                sub_metrics=sub_metrics,
                started=started,
            ),
        )
    await fault_env.verify_and_record_many(records, expected_task_ids=expected_task_ids)


@pytest.mark.fault_row('L5-after-beats-isolated-retryable')
@pytest.mark.fault_row('L5-after-beats-isolated-default')
@pytest.mark.fault_row('L5-after-beats-shared-async')
@pytest.mark.fault_row('L5-after-beats-shared-thread')
@pytest.mark.asyncio(loop_scope='session')
async def test_l05_sigstop_after_beats(fault_env: FaultEnv) -> None:
    """``L5-after-beats-*``: ``SIGSTOP`` parent after derived runner beat passes (renewed run lease)."""
    await _run_l5_lease_phase(fault_env, lease_phase=L5LeasePhase.AFTER_BEATS)


@pytest.mark.fault_row('L5-before-first-beat-isolated-retryable')
@pytest.mark.fault_row('L5-before-first-beat-isolated-default')
@pytest.mark.fault_row('L5-before-first-beat-shared-async')
@pytest.mark.fault_row('L5-before-first-beat-shared-thread')
@pytest.mark.asyncio(loop_scope='session')
async def test_l05_sigstop_before_first_beat(fault_env: FaultEnv) -> None:
    """``L5-before-first-beat-*``: ``SIGSTOP`` parent before first beat pass (initial run-frame lease)."""
    await _run_l5_lease_phase(fault_env, lease_phase=L5LeasePhase.BEFORE_FIRST_BEAT)
