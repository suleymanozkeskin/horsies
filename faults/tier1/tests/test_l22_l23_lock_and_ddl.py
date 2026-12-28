"""Fault Row L22: below-tolerance lock and pause on the redesigned worker.

L23 is retired in 0.9.0 (its online migration chain does not exist).

- ``L22`` (``worker-fails-closed/below-tolerance``): runs two independent sub-cases shorter than
  the worker's declared outage tolerance ``T`` (and regain bound ``RB = T + O``):
  1. ``lock_below_tolerance``: holds ``LOCK TABLE perennial.perennial_workers IN ACCESS EXCLUSIVE MODE``
     (with bounded ``SET LOCAL lock_timeout`` on the harness locker); proves from
     ``pg_locks JOIN pg_stat_activity`` (filtered to ``UPDATE perennial.perennial_workers`` on
     ``fault_worker``) that runner beats block, cancel within ``[I - 0.25s, I + E]``, and discard
     their connections, recording ``cancel_to_reply = max(0, (gone_epoch - query_start_epoch) - I)``
     (50ms poll step; includes poll lag and assumes statement deadline equals ``I``); proves zero
     beats landed during the lock (same ``beat_count`` on the locked worker row) and beats resume
     promptly after unlock; proves zero fail-closed stop, zero restarts, and single-attempt exact
     task completion.
  2. ``pause_below_tolerance``: pauses PostgreSQL (``docker pause postgres``); proves pause at
     the source (``paused=True`` + two closed ``probe_postgres_liveness`` timeout probes), zero
     beats landed during the pause, beat resumption within the loose bound ``E + min(5s, I) + margin``
     (13s fast, 18s default-bounds; ``expected_unpause_pg_epoch = pg_pre_pause_epoch + actual_pause_s``
     with clock inset absorbing ``docker pause`` latency), zero fail-closed stop, zero restarts,
     and single-attempt exact task completion.
  Tolerance separation gate (``O < fault < T < RB``): ``default-bounds`` runs ``45s``
  (``O = 35s < 45s < T = 60s < RB = 95s``) and proves tolerance ride-through (``GREEN``,
  ``calibrated=True``). On ``fast`` (``T = 8s <= O = 17s``, ``RB = 25s``), no duration lies
  strictly between ``O`` and ``T``; ``fast`` runs ``6s`` (``> CANCEL_REQUEST_BOUND = 5s``,
  ``< T = 8s``), returns ``RED`` on any real fail-closed / cancel / resume defect, and returns
  ``INCONCLUSIVE`` (``calibrated=False``) when otherwise passing.

Clock model:
- All lock-waiter lifetimes, cancel-to-reply durations and beat windows use PostgreSQL server UTC
  timestamps (``clock_timestamp()``, ``pg_stat_activity.query_start``,
  ``pg_stat_activity.xact_start``, and ``perennial.perennial_workers.alive_at``) on one clock.
- Fault hold durations use runner ``time.monotonic()``.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Final

import psycopg
import pytest

from faults.tier1.harness.compat_api import (
    Err,
    Ok,
    ReadDatabaseError,
    ReadResult,
    ReadWaitTimeout,
    Succeeded,
    TaskDetail,
    TaskError,
    TaskHandle,
    is_ok,
    send_task,
)

from faults.tier1.app import instance
from faults.tier1.app.config import (
    BEAT_RETRY_MAX_DELAY_MS,
    WORST_END_AFTER_DEADLINE_MS,
)
from faults.tier1.app.instance import fault_l22_below_tolerance
from faults.tier1.harness.db import (
    PostgresProbeResult,
    fetch_pg_clock_epoch,
    fetch_worker_beat_state,
    fetch_worker_beat_state_on_connection,
    has_granted_table_lock,
    list_app_backend_pids,
    list_table_lock_waiters,
    probe_postgres_liveness,
    terminate_app_backends_and_wait,
    wait_postgres,
)
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import (
    MIN_WAIT_SLICE_MS,
    TERMINAL_TASK_STATUSES,
    TRANSIENT_READ_RETRY_S,
    read_task_detail,
)
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import (
    CancelledBeatWaiter,
    L22LockSubcaseObservation,
    L22Observation,
    L22PauseSubcaseObservation,
    TaskExecutionKind,
    analyze_cancelled_beat_waiters,
    decide_l22_verdict,
    evaluate_l22_lock_subcase,
    evaluate_l22_pause_subcase,
    execution_mode_matches_marker,
)
from faults.tier1.tests.conftest import (
    POSTGRES_READY_TIMEOUT_S,
    FaultEnv,
    _ensure_postgres_unpaused,
)

# Shared named constants (zero literals in loops or comparisons).
ROW_CLEANUP_APP_NAMES: Final[tuple[str, ...]] = (
    'fault_worker',
    'fault_worker_session',
    'fault_reaper',
    'fault_reaper_session',
    'fault_l22_locker',
)
WORKER_APP_NAME: Final = 'fault_worker'
BEAT_TABLE_NAME: Final = 'perennial.perennial_workers'
RUNNER_BEAT_SQL_FRAGMENT: Final = 'UPDATE perennial.perennial_workers'
MARKER_READY_TIMEOUT_S: Final = 45.0
BACKEND_DRAIN_WAIT_S: Final = 5.0
BACKEND_DRAIN_POLL_S: Final = 0.1
RESULT_WAIT_SLICE_MAX_MS: Final = 5_000
TERMINAL_WAIT_MIN_S: Final = 60.0
TERMINAL_WAIT_MARGIN_S: Final = 30.0
WORST_END_AFTER_DEADLINE_S: Final = WORST_END_AFTER_DEADLINE_MS / 1_000.0
BEAT_RETRY_MAX_DELAY_S: Final = BEAT_RETRY_MAX_DELAY_MS / 1_000.0
ZERO_SECONDS_S: Final = 0.0
MIN_BEAT_COUNT_FLOOR: Final = 1

# L22 named constants.
# Fast runs 6s (> CANCEL_REQUEST_BOUND=5s, < T=8s); because fast has T=8s <= O=17s, tolerance
# separation (O < fault < T < RB) is impossible on fast -> passing runs report INCONCLUSIVE while
# real defects still report RED. Default-bounds runs 45s (O=35s < 45s < T=60s < RB=95s) -> GREEN.
L22_FAULT_FAST_S: Final = 6.0
L22_FAULT_DEFAULT_S: Final = 45.0
L22_DURATION_TOLERANCE_S: Final = 0.35
L22_OVERFLOW_MAX_S: Final = 5.0
L22_DECLARED_TOLERANCE_MARGIN_S: Final = 1.0
L22_REGAIN_BOUND_MARGIN_S: Final = 1.0
# Bounded lock_timeout for the harness ACCESS EXCLUSIVE locker so setup never hangs indefinitely.
L22_LOCKER_ACQUIRE_TIMEOUT_MS: Final = 10_000
L22_LOCK_POLL_S: Final = 0.05
L22_PAUSE_POLL_S: Final = 0.25
L22_BEAT_POLL_S: Final = 0.15
L22_CANCEL_LOWER_SLACK_S: Final = 0.25
L22_PRE_BEAT_LEAD_S: Final = 3.0
L22_PRE_BEAT_LEAD_MIN_MULTIPLIER: Final = 2.0
L22_LOCK_RESUME_MARGIN_FAST_S: Final = 2.0
L22_LOCK_RESUME_MARGIN_DEFAULT_S: Final = 3.0
L22_PAUSE_RESUME_MARGIN_FAST_S: Final = 2.0
L22_PAUSE_RESUME_MARGIN_DEFAULT_S: Final = 3.0
L22_PAUSE_PROBE_CONNECT_TIMEOUT_S: Final = 1
L22_PAUSE_PROBE_STATEMENT_TIMEOUT_MS: Final = 1_000
L22_PAUSE_PROBE_WALL_TIMEOUT_S: Final = 2.0
L22_PAUSE_SECOND_PROBE_RESERVE_S: Final = 1.5
L22_PAUSE_CLOCK_INSET_S: Final = 0.15
L22_PAUSE_CLOCK_END_INSET_S: Final = 0.5
L22_PRE_FAULT_BEATS_FAST: Final = 2
L22_PRE_FAULT_BEATS_DEFAULT: Final = 1
L22_POST_FAULT_BEATS_FAST: Final = 2
L22_POST_FAULT_BEATS_DEFAULT: Final = 1
L22_MIN_CANCELLED_BEATS_FAST: Final = 2
L22_MIN_CANCELLED_BEATS_DEFAULT: Final = 1
L22_PRE_BEAT_WAIT_EXTRA_S: Final = 20.0
L22_POST_BEAT_WAIT_EXTRA_S: Final = 10.0
L22_HOLD_TIMEOUT_BEAT_MULTIPLIER: Final = 3.0
L22_HOLD_TIMEOUT_EXTRA_S: Final = 90.0

class _PreFaultSetupError(RuntimeError):
    """Raised when sub-case setup fails before fault injection."""


def _with_app_name(db_url: str, app_name: str) -> str:
    base, sep, qs = db_url.partition('?')
    parts = [
        p
        for p in (qs.split('&') if sep and qs else [])
        if p and not p.startswith('application_name=')
    ]
    parts.append(f'application_name={app_name}')
    return f'{base}?{"&".join(parts)}'


async def _wait_app_backends_zero(
    db_url: str,
    *,
    app_names: tuple[str, ...],
    timeout_s: float = BACKEND_DRAIN_WAIT_S,
) -> tuple[bool, dict[str, int]]:
    deadline = time.monotonic() + timeout_s
    counts: dict[str, int] = {}
    while True:
        counts = {
            name: len(list_app_backend_pids(db_url, application_name=name))
            for name in app_names
        }
        if all(count == 0 for count in counts.values()):
            return True, counts
        if time.monotonic() >= deadline:
            return False, counts
        await asyncio.sleep(BACKEND_DRAIN_POLL_S)


async def _wait_worker_beat_count_at_least(
    db_url: str,
    *,
    hostname: str,
    min_count: int,
    timeout_s: float,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    while True:
        state = await asyncio.to_thread(fetch_worker_beat_state, db_url, hostname=hostname)
        if int(state['beat_count']) >= min_count or time.monotonic() >= deadline:
            return state
        await asyncio.sleep(L22_BEAT_POLL_S)


async def _wait_worker_beats_observed_after(
    db_url: str,
    *,
    hostname: str,
    baseline_count: int,
    min_count: int,
    since_epoch: float,
    use_transition_clock: bool,
    timeout_s: float,
) -> list[float]:
    """Wait for ``min_count`` observed committed beat changes after the baseline."""
    deadline = time.monotonic() + timeout_s
    matching: list[float] = []
    last_count = baseline_count
    last_seen: float | None = None
    while True:
        state = await asyncio.to_thread(fetch_worker_beat_state, db_url, hostname=hostname)
        count = int(state['beat_count'])
        if use_transition_clock:
            observed = state['read_at_epoch']
            if count > last_count:
                last_count = count
                if isinstance(observed, (int, float)):
                    matching.append(float(observed))
        else:
            alive = state['alive_at_epoch']
            if count > last_count:
                last_count = count
            if isinstance(alive, (int, float)) and float(alive) >= since_epoch:
                alive_epoch = float(alive)
                if last_seen is None or alive_epoch > last_seen:
                    matching.append(alive_epoch)
                    last_seen = alive_epoch
        if len(matching) >= min_count or time.monotonic() >= deadline:
            return matching
        await asyncio.sleep(L22_BEAT_POLL_S)


async def _align_before_next_beat_if_needed(
    db_url: str,
    *,
    last_beat_epoch: float,
    runner_heartbeat_s: float,
) -> None:
    """Wait until ``L22_PRE_BEAT_LEAD_S`` before the next scheduled beat on long-interval profiles.

    On ``default-bounds`` (``I = 30s``, fault ``45s``), locking immediately after a landed beat
    would let the next beat start at ``+30s`` and reach its ``30s`` deadline at ``+60s``, after
    the ``45s`` lock already released. Aligning ``3s`` before the next beat guarantees the beat
    blocks at ``+3s`` and cancels at ``+33s`` inside the ``45s`` window.
    """
    if runner_heartbeat_s <= L22_PRE_BEAT_LEAD_S * L22_PRE_BEAT_LEAD_MIN_MULTIPLIER:
        return
    target_pg_epoch = last_beat_epoch + (runner_heartbeat_s - L22_PRE_BEAT_LEAD_S)
    now_pg_epoch = fetch_pg_clock_epoch(db_url)
    wait_s = target_pg_epoch - now_pg_epoch
    if wait_s > ZERO_SECONDS_S:
        await asyncio.sleep(wait_s)


async def _wait_task_read_bounded(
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


async def _verify_row_cleanup(
    fault_env: FaultEnv,
    *,
    row_id: str,
    cleanup_errors: list[str],
) -> None:
    """Stop services cleanly, unpause postgres, and verify 0 backends."""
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
        _ensure_postgres_unpaused(fault_env.docker, phase=f'{row_id}_cleanup')
        if fault_env.docker.inspect('postgres').paused:
            cleanup_errors.append(f'{row_id}: postgres remained paused after cleanup')
    except Exception as exc:
        cleanup_errors.append(f'{row_id} postgres unpause cleanup: {type(exc).__name__}: {exc}')

    try:
        fault_env.toxiproxy.reset_all()
    except Exception as exc:
        cleanup_errors.append(f'{row_id} toxiproxy cleanup: {type(exc).__name__}: {exc}')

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

# --------------------------------------------------------------------------- #
# L22: db.lock and db.pause shorter than declared tolerance
# --------------------------------------------------------------------------- #


async def _run_l22_lock_subcase(
    fault_env: FaultEnv,
) -> tuple[dict[str, Any], L22LockSubcaseObservation, list[str]]:
    timing = fault_env.timing
    is_default = timing.name == 'default-bounds'
    lock_target_s = L22_FAULT_DEFAULT_S if is_default else L22_FAULT_FAST_S
    min_pre_beats = L22_PRE_FAULT_BEATS_DEFAULT if is_default else L22_PRE_FAULT_BEATS_FAST
    min_post_beats = L22_POST_FAULT_BEATS_DEFAULT if is_default else L22_POST_FAULT_BEATS_FAST
    min_cancelled = L22_MIN_CANCELLED_BEATS_DEFAULT if is_default else L22_MIN_CANCELLED_BEATS_FAST
    resume_margin_s = (
        L22_LOCK_RESUME_MARGIN_DEFAULT_S if is_default else L22_LOCK_RESUME_MARGIN_FAST_S
    )
    beat_resume_upper_s = min(BEAT_RETRY_MAX_DELAY_S, timing.runner_heartbeat_s) + resume_margin_s
    cancel_lower_s = max(ZERO_SECONDS_S, timing.runner_heartbeat_s - L22_CANCEL_LOWER_SLACK_S)
    cancel_upper_s = timing.runner_heartbeat_s + WORST_END_AFTER_DEADLINE_S
    hold_timeout_s = (
        lock_target_s
        + timing.runner_heartbeat_s * L22_HOLD_TIMEOUT_BEAT_MULTIPLIER
        + L22_HOLD_TIMEOUT_EXTRA_S
    )

    run_id = fault_env.new_run_id('l22_lock')
    case_id = 'lock_below_tolerance'
    fault_env.clear_fault_injected()

    # Start worker alone first so reaper cannot steal the task during setup.
    if fault_env.docker.inspect('reaper').running:
        fault_env.stop_service_recorded(
            'reaper',
            running_expectation=ExitExpectation.CLEAN_STOP,
            spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
        )
    await fault_env.start_worker_ready()
    worker_state = fault_env.docker.inspect('worker')
    worker_hostname = worker_state.hostname
    worker_restart_base = worker_state.restart_count

    sent = await send_task(
        fault_l22_below_tolerance,
        run_id=run_id,
        case_id=case_id,
        hold_timeout_s=hold_timeout_s,
    )
    if not is_ok(sent):
        raise _PreFaultSetupError(f'send_async failed: {sent}')
    handle = sent.ok_value
    task_id = str(handle.task_id)

    try:
        marker = fault_env.wait_marker(
            run_id,
            f'{case_id}_ready.json',
            timeout_s=MARKER_READY_TIMEOUT_S,
        )
    except TimeoutError as exc:
        raise _PreFaultSetupError(f'ready marker timeout: {exc}') from exc
    mode_proven = execution_mode_matches_marker(TaskExecutionKind.ISOLATED, marker)

    await fault_env.start_reaper_ready()
    reaper_restart_base = fault_env.docker.inspect('reaper').restart_count

    pre_beat_state = await _wait_worker_beat_count_at_least(
        fault_env.direct_db_url,
        hostname=worker_hostname,
        min_count=min_pre_beats,
        timeout_s=timing.runner_heartbeat_s * (min_pre_beats + 1) + L22_PRE_BEAT_WAIT_EXTRA_S,
    )
    pre_beat_alive_s = pre_beat_state['alive_at_epoch']
    if int(pre_beat_state['beat_count']) < min_pre_beats or not isinstance(pre_beat_alive_s, (int, float)):
        raise _PreFaultSetupError(
            f'pre-fault worker beats did not reach {min_pre_beats} '
            f'(got {pre_beat_state["beat_count"]})',
        )

    await _align_before_next_beat_if_needed(
        fault_env.direct_db_url,
        last_beat_epoch=float(pre_beat_alive_s),
        runner_heartbeat_s=timing.runner_heartbeat_s,
    )

    locker_url = _with_app_name(fault_env.direct_db_url, 'fault_l22_locker')
    lock_conn = psycopg.connect(locker_url, autocommit=False)
    lock_granted_proven = False
    worker_blocked_on_lock = False
    worker_running_throughout = True
    cancelled_waiters: list[CancelledBeatWaiter] = []
    active_waiters: dict[tuple[int, float], float] = {}
    pre_lock_beat_count = 0
    pre_unlock_beat_count = 0
    pg_lock_acquired_epoch: float | None = None
    pg_pre_unlock_epoch: float | None = None
    t_lock_start = 0.0
    actual_lock_s = 0.0

    try:
        try:
            with lock_conn.cursor() as cur:
                cur.execute('SELECT pg_backend_pid()')
                pid_row = cur.fetchone()
                locker_pid = int(pid_row[0]) if pid_row is not None else 0
                # The fault databases end a transaction that is idle; this one holds its lock idle for the whole fault.
                cur.execute('SET LOCAL idle_in_transaction_session_timeout = 0')
                cur.execute(f'SET LOCAL lock_timeout = {L22_LOCKER_ACQUIRE_TIMEOUT_MS}')
                cur.execute(f'LOCK TABLE {BEAT_TABLE_NAME} IN ACCESS EXCLUSIVE MODE')
        except psycopg.errors.LockNotAvailable as exc:
            raise _PreFaultSetupError(
                f'L22 locker hit lock_timeout={L22_LOCKER_ACQUIRE_TIMEOUT_MS}ms acquiring '
                f'ACCESS EXCLUSIVE lock on {BEAT_TABLE_NAME}: {exc}',
            ) from exc
        t_lock_start = time.monotonic()
        pg_lock_acquired_epoch = fetch_pg_clock_epoch(fault_env.direct_db_url)
        lock_granted_proven = has_granted_table_lock(
            fault_env.direct_db_url,
            table_name=BEAT_TABLE_NAME,
            pid=locker_pid,
            lock_mode='AccessExclusiveLock',
        )
        locked_start_state = fetch_worker_beat_state_on_connection(
            lock_conn,
            hostname=worker_hostname,
        )
        pre_lock_beat_count = int(locked_start_state['beat_count'])
        fault_env.mark_fault_injected(
            f'L22 LOCK TABLE {BEAT_TABLE_NAME} IN ACCESS EXCLUSIVE MODE ({lock_target_s:g}s)',
        )

        lock_deadline = t_lock_start + lock_target_s
        while True:
            now_epoch, waiters = list_table_lock_waiters(
                fault_env.direct_db_url,
                table_name=BEAT_TABLE_NAME,
                application_name=WORKER_APP_NAME,
                query_contains=RUNNER_BEAT_SQL_FRAGMENT,
            )
            current_keys: set[tuple[int, float]] = set()
            for w in waiters:
                worker_blocked_on_lock = True
                if w.query_start_epoch is not None:
                    key = (w.pid, w.query_start_epoch)
                    current_keys.add(key)
                    if key not in active_waiters:
                        active_waiters[key] = now_epoch

            # Any waiter that disappeared while the lock is still held was cancelled by its deadline.
            disappeared = [k for k in active_waiters if k not in current_keys]
            for key in disappeared:
                del active_waiters[key]
                cancelled_waiters.append(
                    CancelledBeatWaiter(
                        pid=key[0],
                        query_start_epoch=key[1],
                        gone_epoch=now_epoch,
                    ),
                )

            if not fault_env.docker.inspect('worker').running:
                worker_running_throughout = False

            remaining = lock_deadline - time.monotonic()
            if remaining <= 0.0:
                break
            await asyncio.sleep(min(L22_LOCK_POLL_S, remaining))

        pg_pre_unlock_epoch = fetch_pg_clock_epoch(fault_env.direct_db_url)
        locked_end_state = fetch_worker_beat_state_on_connection(
            lock_conn,
            hostname=worker_hostname,
        )
        pre_unlock_beat_count = int(locked_end_state['beat_count'])
    finally:
        try:
            lock_conn.rollback()
        finally:
            lock_conn.close()
        actual_lock_s = round(time.monotonic() - t_lock_start, 3) if t_lock_start > 0.0 else 0.0

    # Wait for beats to resume after unlock before releasing the task gate.
    if pg_pre_unlock_epoch is None:
        raise TimeoutError('PostgreSQL pre-unlock clock epoch was not captured before unlock')
    post_wait_s = (
        beat_resume_upper_s
        + timing.runner_heartbeat_s * max(MIN_BEAT_COUNT_FLOOR, min_post_beats)
        + L22_POST_BEAT_WAIT_EXTRA_S
    )
    post_beats = await _wait_worker_beats_observed_after(
        fault_env.direct_db_url,
        hostname=worker_hostname,
        baseline_count=pre_unlock_beat_count,
        min_count=min_post_beats,
        since_epoch=pg_pre_unlock_epoch,
        use_transition_clock=True,
        timeout_s=post_wait_s,
    )
    first_beat_after_unlock_s = (
        round(max(ZERO_SECONDS_S, post_beats[0] - pg_pre_unlock_epoch), 3) if post_beats else None
    )

    # Release task gate and verify clean single-attempt completion.
    fault_env.write_gate(run_id, f'{case_id}_go')
    terminal_wait_s = max(TERMINAL_WAIT_MIN_S, timing.check_interval_s + TERMINAL_WAIT_MARGIN_S)
    read, detail, timed_out = await _wait_task_read_bounded(handle, timeout_s=terminal_wait_s)

    worker_after = fault_env.docker.inspect('worker')
    reaper_after = fault_env.docker.inspect('reaper')
    if not worker_after.running:
        worker_running_throughout = False
    worker_restart_delta = worker_after.restart_count - worker_restart_base
    reaper_restart_delta = reaper_after.restart_count - reaper_restart_base

    pre_fault_beats_count = pre_lock_beat_count
    beats_during_lock_count = max(0, pre_unlock_beat_count - pre_lock_beat_count)
    post_unlock_beats_count = len(post_beats)

    stats = analyze_cancelled_beat_waiters(
        cancelled_waiters,
        beat_interval_s=timing.runner_heartbeat_s,
    )
    expected_payload = f'l22_ok:{case_id}'
    task_status = 'TIMEOUT' if (timed_out or detail is None) else detail.task_row.status
    task_attempts = len(detail.attempts) if detail is not None else 0
    task_result_matched = (
        isinstance(read, Ok)
        and isinstance(read.ok_value, Succeeded)
        and read.ok_value.value == expected_payload
    )

    obs = L22LockSubcaseObservation(
        lock_target_s=lock_target_s,
        actual_lock_s=actual_lock_s,
        outage_tolerance_s=timing.outage_tolerance_s,
        no_tolerance_regain_bound_s=timing.regain_overhead_s,
        regain_bound_s=timing.liveness_regain_bound_s,
        lock_duration_tolerance_s=L22_DURATION_TOLERANCE_S,
        lock_overflow_max_s=L22_OVERFLOW_MAX_S,
        declared_tolerance_margin_s=L22_DECLARED_TOLERANCE_MARGIN_S,
        regain_bound_margin_s=L22_REGAIN_BOUND_MARGIN_S,
        lock_granted_proven=lock_granted_proven,
        worker_blocked_on_lock=worker_blocked_on_lock,
        mode_proven=mode_proven,
        pre_fault_beats_count=pre_fault_beats_count,
        min_pre_fault_beats=min_pre_beats,
        beats_during_lock_count=beats_during_lock_count,
        post_unlock_beats_count=post_unlock_beats_count,
        min_post_unlock_beats=min_post_beats,
        cancelled_beats_count=stats.count,
        min_cancelled_beats=min_cancelled,
        min_cancelled_lifetime_s=stats.min_lifetime_s,
        max_cancelled_lifetime_s=stats.max_lifetime_s,
        cancelled_lifetime_lower_bound_s=cancel_lower_s,
        cancelled_lifetime_upper_bound_s=cancel_upper_s,
        max_cancel_to_reply_s=stats.max_cancel_to_reply_s,
        first_beat_after_unlock_s=first_beat_after_unlock_s,
        beat_resume_upper_bound_s=beat_resume_upper_s,
        worker_running_throughout=worker_running_throughout,
        worker_exit_code=None if worker_after.running else worker_after.exit_code,
        worker_restart_count=worker_restart_delta,
        reaper_running_after=reaper_after.running,
        reaper_restart_count=reaper_restart_delta,
        task_status=task_status,
        task_result_matched=task_result_matched,
        task_attempts=task_attempts,
    )
    metrics: dict[str, Any] = {
        'case_id': case_id,
        'task_id': task_id,
        'lock_target_s': lock_target_s,
        'actual_lock_s': actual_lock_s,
        'no_tolerance_regain_bound_s': timing.regain_overhead_s,
        'outage_tolerance_s': timing.outage_tolerance_s,
        'regain_bound_s': timing.liveness_regain_bound_s,
        'lock_granted_proven': lock_granted_proven,
        'worker_blocked_on_lock': worker_blocked_on_lock,
        'pre_fault_beats_count': pre_fault_beats_count,
        'beats_during_lock_count': beats_during_lock_count,
        'post_unlock_beats_count': post_unlock_beats_count,
        'cancelled_beats_count': stats.count,
        'cancelled_lifetimes_s': list(stats.lifetimes_s),
        'cancel_to_reply_samples_s': list(stats.cancel_to_reply_samples_s),
        'min_cancel_to_reply_s': stats.min_cancel_to_reply_s,
        'max_cancel_to_reply_s': stats.max_cancel_to_reply_s,
        'first_beat_after_unlock_s': first_beat_after_unlock_s,
        'beat_resume_upper_bound_s': beat_resume_upper_s,
        'worker_running_throughout': worker_running_throughout,
        'worker_restart_count': worker_restart_delta,
        'reaper_running_after': reaper_after.running,
        'task_status': task_status,
        'task_result_matched': task_result_matched,
        'task_attempts': task_attempts,
    }
    return metrics, obs, [task_id]


async def _run_l22_pause_subcase(
    fault_env: FaultEnv,
) -> tuple[dict[str, Any], L22PauseSubcaseObservation, list[str]]:
    timing = fault_env.timing
    is_default = timing.name == 'default-bounds'
    pause_target_s = L22_FAULT_DEFAULT_S if is_default else L22_FAULT_FAST_S
    min_pre_beats = L22_PRE_FAULT_BEATS_DEFAULT if is_default else L22_PRE_FAULT_BEATS_FAST
    min_post_beats = L22_POST_FAULT_BEATS_DEFAULT if is_default else L22_POST_FAULT_BEATS_FAST
    resume_margin_s = (
        L22_PAUSE_RESUME_MARGIN_DEFAULT_S if is_default else L22_PAUSE_RESUME_MARGIN_FAST_S
    )
    beat_resume_upper_s = (
        WORST_END_AFTER_DEADLINE_S
        + min(BEAT_RETRY_MAX_DELAY_S, timing.runner_heartbeat_s)
        + resume_margin_s
    )
    hold_timeout_s = (
        pause_target_s
        + timing.runner_heartbeat_s * L22_HOLD_TIMEOUT_BEAT_MULTIPLIER
        + L22_HOLD_TIMEOUT_EXTRA_S
    )

    run_id = fault_env.new_run_id('l22_pause')
    case_id = 'pause_below_tolerance'
    fault_env.clear_fault_injected()

    # Start worker alone first so reaper cannot steal the task during setup.
    if fault_env.docker.inspect('reaper').running:
        fault_env.stop_service_recorded(
            'reaper',
            running_expectation=ExitExpectation.CLEAN_STOP,
            spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
        )
    await fault_env.start_worker_ready()
    worker_state = fault_env.docker.inspect('worker')
    worker_hostname = worker_state.hostname
    worker_restart_base = worker_state.restart_count

    sent = await send_task(
        fault_l22_below_tolerance,
        run_id=run_id,
        case_id=case_id,
        hold_timeout_s=hold_timeout_s,
    )
    if not is_ok(sent):
        raise _PreFaultSetupError(f'send_async failed: {sent}')
    handle = sent.ok_value
    task_id = str(handle.task_id)

    try:
        marker = fault_env.wait_marker(
            run_id,
            f'{case_id}_ready.json',
            timeout_s=MARKER_READY_TIMEOUT_S,
        )
    except TimeoutError as exc:
        raise _PreFaultSetupError(f'ready marker timeout: {exc}') from exc
    mode_proven = execution_mode_matches_marker(TaskExecutionKind.ISOLATED, marker)

    await fault_env.start_reaper_ready()
    reaper_restart_base = fault_env.docker.inspect('reaper').restart_count

    pre_beat_state = await _wait_worker_beat_count_at_least(
        fault_env.direct_db_url,
        hostname=worker_hostname,
        min_count=min_pre_beats,
        timeout_s=timing.runner_heartbeat_s * (min_pre_beats + 1) + L22_PRE_BEAT_WAIT_EXTRA_S,
    )
    pre_beat_alive_s = pre_beat_state['alive_at_epoch']
    if int(pre_beat_state['beat_count']) < min_pre_beats or not isinstance(pre_beat_alive_s, (int, float)):
        raise _PreFaultSetupError(
            f'pre-pause worker beats did not reach {min_pre_beats} '
            f'(got {pre_beat_state["beat_count"]})',
        )

    await _align_before_next_beat_if_needed(
        fault_env.direct_db_url,
        last_beat_epoch=float(pre_beat_alive_s),
        runner_heartbeat_s=timing.runner_heartbeat_s,
    )

    pg_pre_pause_epoch = fetch_pg_clock_epoch(fault_env.direct_db_url)
    pre_pause_state = fetch_worker_beat_state(fault_env.direct_db_url, hostname=worker_hostname)
    pre_pause_beat_count = int(pre_pause_state['beat_count'])
    paused_initial = False
    paused_before_unpause = False
    probe_initial = PostgresProbeResult.PROBE_ERROR
    probe_before_unpause = PostgresProbeResult.PROBE_ERROR
    worker_running_throughout = True
    t_pause_start = 0.0
    actual_pause_s = 0.0

    try:
        fault_env.docker.pause('postgres')
        t_pause_start = time.monotonic()
        paused_initial = fault_env.docker.inspect('postgres').paused
        fault_env.mark_fault_injected(f'L22 docker pause postgres ({pause_target_s:g}s)')

        probe_initial = await probe_postgres_liveness(
            fault_env.direct_db_url,
            connect_timeout_s=L22_PAUSE_PROBE_CONNECT_TIMEOUT_S,
            statement_timeout_ms=L22_PAUSE_PROBE_STATEMENT_TIMEOUT_MS,
            wall_timeout_s=L22_PAUSE_PROBE_WALL_TIMEOUT_S,
        )

        pause_deadline = t_pause_start + pause_target_s
        while True:
            if not fault_env.docker.inspect('worker').running:
                worker_running_throughout = False
            remaining = pause_deadline - time.monotonic()
            if remaining <= L22_PAUSE_SECOND_PROBE_RESERVE_S:
                break
            await asyncio.sleep(min(L22_PAUSE_POLL_S, remaining - L22_PAUSE_SECOND_PROBE_RESERVE_S))

        probe_before_unpause = await probe_postgres_liveness(
            fault_env.direct_db_url,
            connect_timeout_s=L22_PAUSE_PROBE_CONNECT_TIMEOUT_S,
            statement_timeout_ms=L22_PAUSE_PROBE_STATEMENT_TIMEOUT_MS,
            wall_timeout_s=L22_PAUSE_PROBE_WALL_TIMEOUT_S,
        )
        rem_final = pause_deadline - time.monotonic()
        if rem_final > 0.0:
            await asyncio.sleep(rem_final)
        paused_before_unpause = fault_env.docker.inspect('postgres').paused
        if not fault_env.docker.inspect('worker').running:
            worker_running_throughout = False
    finally:
        _ensure_postgres_unpaused(fault_env.docker, phase='l22_pause_finally')
        actual_pause_s = round(time.monotonic() - t_pause_start, 3) if t_pause_start > 0.0 else 0.0

    try:
        wait_postgres(fault_env.direct_db_url, timeout_s=POSTGRES_READY_TIMEOUT_S)
    except RuntimeError as exc:
        raise TimeoutError(f'PostgreSQL did not recover after unpause: {exc}') from exc
    expected_unpause_pg_epoch = pg_pre_pause_epoch + actual_pause_s
    forbidden_beat_lo = pg_pre_pause_epoch + L22_PAUSE_CLOCK_INSET_S
    forbidden_beat_hi = expected_unpause_pg_epoch - L22_PAUSE_CLOCK_END_INSET_S
    first_after_unpause_state = fetch_worker_beat_state(
        fault_env.direct_db_url,
        hostname=worker_hostname,
    )
    first_after_alive = first_after_unpause_state['alive_at_epoch']
    beats_during_pause_count = (
        1
        if isinstance(first_after_alive, (int, float))
        and forbidden_beat_lo < float(first_after_alive) < forbidden_beat_hi
        else 0
    )

    post_wait_s = (
        beat_resume_upper_s
        + timing.runner_heartbeat_s * max(MIN_BEAT_COUNT_FLOOR, min_post_beats)
        + L22_POST_BEAT_WAIT_EXTRA_S
    )
    post_beats = await _wait_worker_beats_observed_after(
        fault_env.direct_db_url,
        hostname=worker_hostname,
        baseline_count=pre_pause_beat_count,
        min_count=min_post_beats,
        since_epoch=forbidden_beat_hi,
        use_transition_clock=False,
        timeout_s=post_wait_s,
    )
    first_beat_after_unpause_s = (
        round(max(ZERO_SECONDS_S, post_beats[0] - expected_unpause_pg_epoch), 3)
        if post_beats
        else None
    )

    fault_env.write_gate(run_id, f'{case_id}_go')
    terminal_wait_s = max(TERMINAL_WAIT_MIN_S, timing.check_interval_s + TERMINAL_WAIT_MARGIN_S)
    read, detail, timed_out = await _wait_task_read_bounded(handle, timeout_s=terminal_wait_s)

    worker_after = fault_env.docker.inspect('worker')
    reaper_after = fault_env.docker.inspect('reaper')
    if not worker_after.running:
        worker_running_throughout = False
    worker_restart_delta = worker_after.restart_count - worker_restart_base
    reaper_restart_delta = reaper_after.restart_count - reaper_restart_base

    expected_payload = f'l22_ok:{case_id}'
    task_status = 'TIMEOUT' if (timed_out or detail is None) else detail.task_row.status
    task_attempts = len(detail.attempts) if detail is not None else 0
    task_result_matched = (
        isinstance(read, Ok)
        and isinstance(read.ok_value, Succeeded)
        and read.ok_value.value == expected_payload
    )

    obs = L22PauseSubcaseObservation(
        pause_target_s=pause_target_s,
        actual_pause_s=actual_pause_s,
        outage_tolerance_s=timing.outage_tolerance_s,
        no_tolerance_regain_bound_s=timing.regain_overhead_s,
        regain_bound_s=timing.liveness_regain_bound_s,
        pause_duration_tolerance_s=L22_DURATION_TOLERANCE_S,
        pause_overflow_max_s=L22_OVERFLOW_MAX_S,
        declared_tolerance_margin_s=L22_DECLARED_TOLERANCE_MARGIN_S,
        regain_bound_margin_s=L22_REGAIN_BOUND_MARGIN_S,
        paused_initial=paused_initial,
        paused_before_unpause=paused_before_unpause,
        probe_initial=probe_initial,
        probe_before_unpause=probe_before_unpause,
        mode_proven=mode_proven,
        pre_fault_beats_count=pre_pause_beat_count,
        min_pre_fault_beats=min_pre_beats,
        beats_during_pause_count=beats_during_pause_count,
        post_unpause_beats_count=len(post_beats),
        min_post_unpause_beats=min_post_beats,
        first_beat_after_unpause_s=first_beat_after_unpause_s,
        beat_resume_upper_bound_s=beat_resume_upper_s,
        worker_running_throughout=worker_running_throughout,
        worker_exit_code=None if worker_after.running else worker_after.exit_code,
        worker_restart_count=worker_restart_delta,
        reaper_running_after=reaper_after.running,
        reaper_restart_count=reaper_restart_delta,
        task_status=task_status,
        task_result_matched=task_result_matched,
        task_attempts=task_attempts,
    )
    metrics: dict[str, Any] = {
        'case_id': case_id,
        'task_id': task_id,
        'pause_target_s': pause_target_s,
        'actual_pause_s': actual_pause_s,
        'no_tolerance_regain_bound_s': timing.regain_overhead_s,
        'outage_tolerance_s': timing.outage_tolerance_s,
        'regain_bound_s': timing.liveness_regain_bound_s,
        'paused_initial': paused_initial,
        'paused_before_unpause': paused_before_unpause,
        'probe_initial': probe_initial.value,
        'probe_before_unpause': probe_before_unpause.value,
        'pre_fault_beats_count': pre_pause_beat_count,
        'beats_during_pause_count': beats_during_pause_count,
        'post_unpause_beats_count': len(post_beats),
        'first_beat_after_unpause_s': first_beat_after_unpause_s,
        'beat_resume_upper_bound_s': beat_resume_upper_s,
        'worker_running_throughout': worker_running_throughout,
        'worker_restart_count': worker_restart_delta,
        'reaper_running_after': reaper_after.running,
        'task_status': task_status,
        'task_result_matched': task_result_matched,
        'task_attempts': task_attempts,
    }
    return metrics, obs, [task_id]


@pytest.mark.fault_row('L22')
@pytest.mark.asyncio(loop_scope='session')
async def test_l22_below_tolerance(fault_env: FaultEnv) -> None:
    """Fault Row L22 (``worker-fails-closed/below-tolerance``)."""
    started = time.monotonic()
    timing = fault_env.timing
    is_default = timing.name == 'default-bounds'
    fault_s = L22_FAULT_DEFAULT_S if is_default else L22_FAULT_FAST_S

    fault_label = (
        f'ACCESS EXCLUSIVE lock on {BEAT_TABLE_NAME} and docker pause postgres for {fault_s:g}s '
        f'(O={timing.regain_overhead_s:g}s, T={timing.outage_tolerance_s:g}s, '
        f'RB={timing.liveness_regain_bound_s:g}s)'
    )
    invariant_label = (
        'No fail-closed stop when O < fault < T (< RB); blocked beats cancel within [I-0.25s, I+E] '
        'with cancel-to-reply recorded and resume after lock/pause ends; 0 restarts, 1 attempt per '
        'task (tolerance claim proven at default-bounds only; fast has T <= O -> INCONCLUSIVE when passing)'
    )
    precondition_label = (
        f'Linux Docker Compose stack; profile={timing.name} '
        f'(O={timing.regain_overhead_s:g}s, T={timing.outage_tolerance_s:g}s, '
        f'RB={timing.liveness_regain_bound_s:g}s, I={timing.runner_heartbeat_s:g}s, '
        f'W={timing.fail_closed_window_s:g}s, E={WORST_END_AFTER_DEADLINE_S:g}s)'
    )

    cleanup_errors: list[str] = []
    cleanup_done = False
    expected_task_ids: list[str] = []
    lock_metrics: dict[str, Any] | None = None
    lock_obs: L22LockSubcaseObservation | None = None
    lock_post_fault_error: str | None = None
    pause_metrics: dict[str, Any] | None = None
    pause_obs: L22PauseSubcaseObservation | None = None
    pause_post_fault_error: str | None = None

    try:
        try:
            lock_metrics, lock_obs, tids = await _run_l22_lock_subcase(fault_env)
            expected_task_ids.extend(tids)
        except AssertionError:
            raise
        except _PreFaultSetupError as exc:
            lock_metrics = {
                'case_id': 'lock_below_tolerance',
                'setup_failed': True,
                'error': str(exc),
            }
        except Exception as exc:
            err_text = f'{type(exc).__name__}: {exc}'
            if not fault_env.fault_injected:
                lock_metrics = {
                    'case_id': 'lock_below_tolerance',
                    'setup_failed': True,
                    'error': err_text,
                }
            else:
                lock_post_fault_error = err_text
                lock_metrics = {
                    'case_id': 'lock_below_tolerance',
                    'post_fault_error': err_text,
                }

        try:
            pause_metrics, pause_obs, tids = await _run_l22_pause_subcase(fault_env)
            expected_task_ids.extend(tids)
        except AssertionError:
            raise
        except _PreFaultSetupError as exc:
            pause_metrics = {
                'case_id': 'pause_below_tolerance',
                'setup_failed': True,
                'error': str(exc),
            }
        except Exception as exc:
            err_text = f'{type(exc).__name__}: {exc}'
            if not fault_env.fault_injected:
                pause_metrics = {
                    'case_id': 'pause_below_tolerance',
                    'setup_failed': True,
                    'error': err_text,
                }
            else:
                pause_post_fault_error = err_text
                pause_metrics = {
                    'case_id': 'pause_below_tolerance',
                    'post_fault_error': err_text,
                }

        await _verify_row_cleanup(fault_env, row_id='L22', cleanup_errors=cleanup_errors)
        cleanup_done = True
    finally:
        if not cleanup_done:
            await _verify_row_cleanup(fault_env, row_id='L22', cleanup_errors=cleanup_errors)

    decision = decide_l22_verdict(
        L22Observation(
            lock_case=lock_obs,
            pause_case=pause_obs,
            lock_post_fault_error=lock_post_fault_error,
            pause_post_fault_error=pause_post_fault_error,
        ),
    )
    subcase_verdicts = {
        'lock_below_tolerance': (
            evaluate_l22_lock_subcase(lock_obs).verdict.value
            if lock_obs is not None
            else ('INCONCLUSIVE' if lock_post_fault_error is not None else 'SETUP_FAILED')
        ),
        'pause_below_tolerance': (
            evaluate_l22_pause_subcase(pause_obs).verdict.value
            if pause_obs is not None
            else ('INCONCLUSIVE' if pause_post_fault_error is not None else 'SETUP_FAILED')
        ),
    }

    summary_parts: list[str] = []
    if lock_obs is not None and lock_metrics is not None:
        summary_parts.append(
            f"lock({lock_metrics['actual_lock_s']}s): cancelled={lock_metrics['cancelled_beats_count']}, "
            f"c2r_max={lock_metrics['max_cancel_to_reply_s']}s, "
            f"resume={lock_metrics['first_beat_after_unlock_s']}s, "
            f"alive={lock_metrics['worker_running_throughout']}, "
            f"status={lock_metrics['task_status']}",
        )
    elif lock_post_fault_error is not None:
        summary_parts.append(f'lock=INCONCLUSIVE ({lock_post_fault_error})')
    else:
        summary_parts.append(f'lock=SETUP_FAILED ({lock_metrics})')
    if pause_obs is not None and pause_metrics is not None:
        summary_parts.append(
            f"pause({pause_metrics['actual_pause_s']}s): "
            f"probes={pause_metrics['probe_initial']}+{pause_metrics['probe_before_unpause']}, "
            f"resume={pause_metrics['first_beat_after_unpause_s']}s, "
            f"alive={pause_metrics['worker_running_throughout']}, "
            f"status={pause_metrics['task_status']}",
        )
    elif pause_post_fault_error is not None:
        summary_parts.append(f'pause=INCONCLUSIVE ({pause_post_fault_error})')
    else:
        summary_parts.append(f'pause=SETUP_FAILED ({pause_metrics})')
    if cleanup_errors:
        summary_parts.append(f'cleanup_errors={cleanup_errors}')

    record = RowRecord(
        row='L22',
        fault=fault_label,
        invariant=invariant_label,
        clients='Python',
        precondition=precondition_label,
        verdict=decision.verdict,
        calibrated=is_default,
        summary='; '.join(summary_parts),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': timing.name,
            'verdict_reason': decision.reason,
            'outage_tolerance_s': timing.outage_tolerance_s,
            'runner_heartbeat_s': timing.runner_heartbeat_s,
            'fail_closed_window_s': timing.fail_closed_window_s,
            'subcase_verdicts': subcase_verdicts,
            'lock_case': lock_metrics,
            'pause_case': pause_metrics,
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
            f'L22: cleanup errors recorded beside verdict {record.verdict.value}: {cleanup_errors}',
        )
