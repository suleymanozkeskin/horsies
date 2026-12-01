"""Fault Rows L22 and L23: below-tolerance lock/pause and online DDL behind a long reader.

- ``L22`` (``worker-fails-closed/below-tolerance``): runs two independent sub-cases shorter than
  the worker's declared outage tolerance ``T`` (and regain bound ``RB = T + O``):
  1. ``lock_below_tolerance``: holds ``LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE`` (with
     bounded ``SET LOCAL lock_timeout`` on the harness locker); proves from
     ``pg_locks JOIN pg_stat_activity`` (filtered to ``INSERT INTO horsies_heartbeats`` on
     ``fault_worker``) that runner beats block, cancel within ``[I - 0.25s, I + E]``, and discard
     their connections, recording ``cancel_to_reply = max(0, (gone_epoch - query_start_epoch) - I)``
     (50ms poll step; includes poll lag and assumes statement deadline equals ``I``); proves zero
     beats landed during the lock and beats resume promptly after unlock; proves zero fail-closed
     stop, zero restarts, and single-attempt exact task completion.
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
- ``L23`` (``worker-fails-closed/ddl-behind-reader``): exercises Horsies's embedded ``Online``
  migration ``1014`` (``MigrationLocking::Online``, ``ACCESS EXCLUSIVE`` on migration 1014's own
  table) behind a long open reader across three independent sub-cases:
  1. ``exhausted_live_worker_t``: live worker holding its session advisory lock with declared
     tolerance ``T``; persistent reader holds ``AccessShareLock`` on migration 1014's target table
     via bounded ``SET LOCAL lock_timeout`` + ``LOCK TABLE ... IN ACCESS SHARE MODE`` (zero row
     reads); proves ``ensure_schema_initialized`` sets ``lock_timeout`` from
     ``min(live_worker_T, caller_work_bound)`` (``fast`` exercises live-worker ``T = 8s``;
     ``default-bounds`` exercises ``caller_work_bound = 30s``; ``NotRecorded`` and ``NoLiveWorker``
     branches are not covered), observes exact ``INSTALL_MAX_ATTEMPTS`` (5) ``AccessExclusiveLock``
     wait episodes in ``pg_locks`` with every episode's PG-clock duration bounded around
     ``expected_lock_wait_s``, proves a queued keyed send (relying on ``instance.app`` already
     having initialized schema before rewind so only the lock queue causes the wait) blocks and
     unblocks as soon as run 1 gives up on ``55P03``, and proves exhaustion returns
     ``SCHEMA_INIT_FAILED`` (``retryable=True``, structured ``CoreServerError.sqlstate == '55P03'``)
     within derived elapsed bounds with ``horsies_migrations`` unchanged. Runner heartbeats
     (``horsies_heartbeats`` / ``horsies_tasks``) and worker fail-closed are NOT exercised by this
     fault (migration 1014 does not touch ``horsies_tasks``; ``Exclusive`` migrations touching
     ``horsies_tasks`` are not covered) and are recorded strictly as a labelled non-exercised control.
  2. ``retry_succeeds_after_reader_ends``: reader ends after run 1's ``55P03`` wait completes ->
     installer retries automatically and applies the full migration chain cleanly.
  3. ``tolerance_zero_1ms_floor``: spawns a real live ``horsies worker`` subprocess inside the
     pinned ``horsies-fault-tier1:local`` Compose ``runner`` container with
     ``OutageTolerance.none()`` (recorded ``outage_tolerance_ms = 0`` with held advisory lock);
     proves ``ensure_schema_initialized`` against a persistent reader returns retryable
     ``SCHEMA_INIT_FAILED`` (``55P03``) with ``horsies_migrations`` unchanged and elapsed time in
     ``[0.2s, 10s]`` (above the 4-pause retry backoff floor and well below the 30s caller work
     bound, proving the 1ms ``LOCK_WAIT_FLOOR`` rather than ``lock_timeout=0``).

Clock model:
- All lock-waiter lifetimes, cancel-to-reply durations, DDL wait-episode durations, and heartbeat
  windows use PostgreSQL server UTC timestamps (``clock_timestamp()``,
  ``pg_stat_activity.query_start``, ``pg_stat_activity.xact_start``, and
  ``horsies_heartbeats.sent_at``) on one clock.
- Fault hold durations and total install durations use runner ``time.monotonic()``.
"""

from __future__ import annotations

import asyncio
import os
import signal
import time
from typing import Any, Final

import psycopg
import pytest

from horsies import (
    Err,
    Horsies,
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
    BEAT_RETRY_MAX_DELAY_MS,
    MIGRATION_EXHAUSTED_MAX_BACKOFF_S,
    MIGRATION_EXHAUSTED_MIN_BACKOFF_S,
    MIGRATION_INSTALL_MAX_ATTEMPTS,
    MIGRATION_ONLINE_LOCK_VERSION,
    WORST_END_AFTER_DEADLINE_MS,
    build_app_config,
)
from faults.tier1.app.instance import (
    fault_echo,
    fault_l22_below_tolerance,
    fault_l23_ddl_runner,
)
from faults.tier1.harness.db import (
    PostgresProbeResult,
    fetch_live_worker_outage_tolerances_ms,
    fetch_migration_max_version,
    fetch_pg_clock_epoch,
    fetch_runner_heartbeat_timestamps,
    has_granted_table_lock,
    list_app_backend_pids,
    list_online_ddl_lock_waiters,
    list_table_lock_waiters,
    open_online_ddl_access_share_lock,
    probe_postgres_liveness,
    rewind_migrations_from,
    terminate_app_backends_and_wait,
    verify_l23_restored_objects_present,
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
    DdlWaitEpisode,
    L22LockSubcaseObservation,
    L22Observation,
    L22PauseSubcaseObservation,
    L23ExhaustedSubcaseObservation,
    L23Observation,
    L23RetrySubcaseObservation,
    L23ZeroToleranceSubcaseObservation,
    TaskExecutionKind,
    analyze_cancelled_beat_waiters,
    decide_l22_verdict,
    decide_l23_verdict,
    evaluate_l22_lock_subcase,
    evaluate_l22_pause_subcase,
    evaluate_l23_exhausted_subcase,
    evaluate_l23_retry_subcase,
    evaluate_l23_zero_tolerance_subcase,
    execution_mode_matches_marker,
    extract_schema_init_failure,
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
    'fault_l23_reader',
    'fault_l23_installer',
    'fault_l23_zero_tol',
    'fault_l23_zero_tol_session',
)
WORKER_APP_NAME: Final = 'fault_worker'
RUNNER_PRODUCER_APP_NAME: Final = 'fault_runner'
RUNNER_BEAT_SQL_FRAGMENT: Final = 'INSERT INTO horsies_heartbeats'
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

# L23 named constants.
L23_REWOUND_VERSION: Final = MIGRATION_ONLINE_LOCK_VERSION - 1
L23_INSTALLER_APP_NAME: Final = 'fault_l23_installer'
L23_READER_APP_NAME: Final = 'fault_l23_reader'
L23_ZERO_TOL_APP_NAME: Final = 'fault_l23_zero_tol'
L23_ZERO_TOL_SESSION_APP_NAME: Final = 'fault_l23_zero_tol_session'
L23_INSTALLER_TIMEOUT_FAST_S: Final = 30
L23_INSTALLER_TIMEOUT_DEFAULT_S: Final = 30
L23_RETRY_INSTALLER_TIMEOUT_S: Final = 3
L23_RESTORE_INSTALLER_TIMEOUT_S: Final = 15
L23_ZERO_TOL_INSTALLER_TIMEOUT_S: Final = 30
L23_POLL_S: Final = 0.05
# Per-run connect / state-read / install-lock / DDL-parse overhead used to derive elapsed upper bound.
L23_PER_RUN_OVERHEAD_S: Final = 0.6
# Lower slack for total exhaustion wall time (absorbs sub-second lock_timeout rounding across 5 runs).
L23_ELAPSED_LOWER_SLACK_S: Final = 1.5
# Per-episode PG-clock duration bounds around expected_lock_wait_s (50ms poll + PG cancel latency).
L23_EPISODE_LOWER_SLACK_S: Final = 0.5
L23_EPISODE_UPPER_SLACK_S: Final = 1.5
L23_QUEUED_SEND_DELAY_S: Final = 2.0
L23_QUEUED_SEND_EXTRA_S: Final = 6.0
L23_RETRY_FIRST_WAIT_TIMEOUT_S: Final = 20.0
L23_RETRY_INSTALL_TIMEOUT_S: Final = 30.0
L23_ZERO_TOL_BOOT_TIMEOUT_S: Final = 30.0
L23_ZERO_TOL_STOP_TIMEOUT_S: Final = 30.0
# T=0 floor lower bound equals the 4-pause retry backoff minimum (0.2s); upper bound separates 1ms
# floor cleanly from lock_timeout=0 (which would hang up to the 30s caller work bound).
L23_ZERO_TOL_FLOOR_LOWER_S: Final = MIGRATION_EXHAUSTED_MIN_BACKOFF_S
L23_ZERO_TOL_FLOOR_UPPER_S: Final = 10.0
L23_HOLD_TIMEOUT_EXTRA_S: Final = 90.0
L23_INITIAL_BEAT_WAIT_MULTIPLIER: Final = 2.0
L23_BEAT_WAIT_EXTRA_S: Final = 20.0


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


async def _wait_runner_beats_count(
    db_url: str,
    *,
    task_id: str,
    min_count: int,
    since_epoch: float | None = None,
    timeout_s: float,
) -> list[float]:
    deadline = time.monotonic() + timeout_s
    matching: list[float] = []
    while True:
        all_beats = fetch_runner_heartbeat_timestamps(db_url, task_ids=[task_id]).get(task_id, [])
        matching = (
            [ts for ts in all_beats if ts >= since_epoch]
            if since_epoch is not None
            else list(all_beats)
        )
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
    expected_migration_version: int | None = None,
) -> None:
    """Stop services cleanly, unpause postgres, restore migrations if needed, and verify 0 backends."""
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

    if expected_migration_version is not None:
        try:
            # Ensure no stopped worker/reaper/zero-tol backend remains connected before dropping
            # and re-applying migrations 1014..=latest.
            drained_pre, _ = await _wait_app_backends_zero(
                fault_env.direct_db_url,
                app_names=ROW_CLEANUP_APP_NAMES,
                timeout_s=BACKEND_DRAIN_WAIT_S,
            )
            if not drained_pre:
                terminate_app_backends_and_wait(
                    fault_env.direct_db_url,
                    application_names=ROW_CLEANUP_APP_NAMES,
                    timeout_s=BACKEND_DRAIN_WAIT_S,
                )
            cur_ver = fetch_migration_max_version(fault_env.direct_db_url)
            if cur_ver < expected_migration_version:
                rewind_migrations_from(
                    fault_env.direct_db_url,
                    min_version=MIGRATION_ONLINE_LOCK_VERSION,
                    drop_objects=True,
                )
                restore_app = _build_l23_installer_app(
                    fault_env,
                    pool_timeout_seconds=L23_RESTORE_INSTALLER_TIMEOUT_S,
                )
                try:
                    res = await restore_app.get_broker().ensure_schema_initialized()
                    if not is_ok(res):
                        cleanup_errors.append(
                            f'{row_id}: schema restore ensure_schema_initialized failed: {res}',
                        )
                finally:
                    await restore_app.get_broker().close_async()
                after_ver = fetch_migration_max_version(fault_env.direct_db_url)
                if after_ver != expected_migration_version:
                    cleanup_errors.append(
                        f'{row_id}: migrations max version {after_ver} != expected '
                        f'{expected_migration_version} after restore',
                    )
            missing_objects = verify_l23_restored_objects_present(
                fault_env.direct_db_url,
                min_version=MIGRATION_ONLINE_LOCK_VERSION,
            )
            if missing_objects:
                cleanup_errors.append(
                    f'{row_id}: restored schema objects missing after cleanup: {missing_objects}',
                )
        except Exception as exc:
            cleanup_errors.append(f'{row_id} migration restore check: {type(exc).__name__}: {exc}')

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
    worker_restart_base = fault_env.docker.inspect('worker').restart_count

    sent = await fault_l22_below_tolerance.send_async(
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

    pre_beats = await _wait_runner_beats_count(
        fault_env.direct_db_url,
        task_id=task_id,
        min_count=min_pre_beats,
        timeout_s=timing.runner_heartbeat_s * (min_pre_beats + 1) + L22_PRE_BEAT_WAIT_EXTRA_S,
    )
    if len(pre_beats) < min_pre_beats:
        raise _PreFaultSetupError(
            f'pre-fault runner beats did not reach {min_pre_beats} (got {len(pre_beats)})',
        )

    await _align_before_next_beat_if_needed(
        fault_env.direct_db_url,
        last_beat_epoch=pre_beats[-1],
        runner_heartbeat_s=timing.runner_heartbeat_s,
    )

    locker_url = _with_app_name(fault_env.direct_db_url, 'fault_l22_locker')
    lock_conn = psycopg.connect(locker_url, autocommit=False)
    lock_granted_proven = False
    worker_blocked_on_lock = False
    worker_running_throughout = True
    cancelled_waiters: list[CancelledBeatWaiter] = []
    active_waiters: dict[tuple[int, float], float] = {}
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
                cur.execute(f'SET LOCAL lock_timeout = {L22_LOCKER_ACQUIRE_TIMEOUT_MS}')
                cur.execute('LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE')
        except psycopg.errors.LockNotAvailable as exc:
            raise _PreFaultSetupError(
                f'L22 locker hit lock_timeout={L22_LOCKER_ACQUIRE_TIMEOUT_MS}ms acquiring '
                f'ACCESS EXCLUSIVE lock on horsies_tasks: {exc}',
            ) from exc
        t_lock_start = time.monotonic()
        pg_lock_acquired_epoch = fetch_pg_clock_epoch(fault_env.direct_db_url)
        lock_granted_proven = has_granted_table_lock(
            fault_env.direct_db_url,
            table_name='horsies_tasks',
            pid=locker_pid,
            lock_mode='AccessExclusiveLock',
        )
        fault_env.mark_fault_injected(
            f'L22 LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE ({lock_target_s:g}s)',
        )

        lock_deadline = t_lock_start + lock_target_s
        while True:
            now_epoch, waiters = list_table_lock_waiters(
                fault_env.direct_db_url,
                table_name='horsies_tasks',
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
    post_beats = await _wait_runner_beats_count(
        fault_env.direct_db_url,
        task_id=task_id,
        min_count=min_post_beats,
        since_epoch=pg_pre_unlock_epoch,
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

    all_beats = fetch_runner_heartbeat_timestamps(fault_env.direct_db_url, task_ids=[task_id]).get(
        task_id,
        [],
    )
    pre_beats_final = [
        ts for ts in all_beats if pg_lock_acquired_epoch is not None and ts < pg_lock_acquired_epoch
    ]
    during_beats = [
        ts
        for ts in all_beats
        if pg_lock_acquired_epoch is not None
        and pg_lock_acquired_epoch < ts < pg_pre_unlock_epoch
    ]
    post_beats_final = [ts for ts in all_beats if ts >= pg_pre_unlock_epoch]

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
        pre_fault_beats_count=len(pre_beats_final),
        min_pre_fault_beats=min_pre_beats,
        beats_during_lock_count=len(during_beats),
        post_unlock_beats_count=len(post_beats_final),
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
        'pre_fault_beats_count': len(pre_beats_final),
        'beats_during_lock_count': len(during_beats),
        'post_unlock_beats_count': len(post_beats_final),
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
    worker_restart_base = fault_env.docker.inspect('worker').restart_count

    sent = await fault_l22_below_tolerance.send_async(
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

    pre_beats = await _wait_runner_beats_count(
        fault_env.direct_db_url,
        task_id=task_id,
        min_count=min_pre_beats,
        timeout_s=timing.runner_heartbeat_s * (min_pre_beats + 1) + L22_PRE_BEAT_WAIT_EXTRA_S,
    )
    if len(pre_beats) < min_pre_beats:
        raise _PreFaultSetupError(
            f'pre-pause runner beats did not reach {min_pre_beats} (got {len(pre_beats)})',
        )

    await _align_before_next_beat_if_needed(
        fault_env.direct_db_url,
        last_beat_epoch=pre_beats[-1],
        runner_heartbeat_s=timing.runner_heartbeat_s,
    )

    pg_pre_pause_epoch = fetch_pg_clock_epoch(fault_env.direct_db_url)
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

    post_wait_s = (
        beat_resume_upper_s
        + timing.runner_heartbeat_s * max(MIN_BEAT_COUNT_FLOOR, min_post_beats)
        + L22_POST_BEAT_WAIT_EXTRA_S
    )
    post_beats = await _wait_runner_beats_count(
        fault_env.direct_db_url,
        task_id=task_id,
        min_count=min_post_beats,
        since_epoch=pg_pre_pause_epoch + L22_PAUSE_CLOCK_INSET_S,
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

    all_beats = fetch_runner_heartbeat_timestamps(fault_env.direct_db_url, task_ids=[task_id]).get(
        task_id,
        [],
    )
    pre_beats_final = [ts for ts in all_beats if ts <= pg_pre_pause_epoch + L22_PAUSE_CLOCK_INSET_S]
    during_beats = [
        ts
        for ts in all_beats
        if (pg_pre_pause_epoch + L22_PAUSE_CLOCK_INSET_S)
        < ts
        < (expected_unpause_pg_epoch - L22_PAUSE_CLOCK_END_INSET_S)
    ]
    post_beats_final = [
        ts for ts in all_beats if ts >= (expected_unpause_pg_epoch - L22_PAUSE_CLOCK_END_INSET_S)
    ]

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
        pre_fault_beats_count=len(pre_beats_final),
        min_pre_fault_beats=min_pre_beats,
        beats_during_pause_count=len(during_beats),
        post_unpause_beats_count=len(post_beats_final),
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
        'pre_fault_beats_count': len(pre_beats_final),
        'beats_during_pause_count': len(during_beats),
        'post_unpause_beats_count': len(post_beats_final),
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
        f'ACCESS EXCLUSIVE lock on horsies_tasks and docker pause postgres for {fault_s:g}s '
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
            evaluate_l22_lock_subcase(lock_obs)[0].value
            if lock_obs is not None
            else ('INCONCLUSIVE' if lock_post_fault_error is not None else 'SETUP_FAILED')
        ),
        'pause_below_tolerance': (
            evaluate_l22_pause_subcase(pause_obs)[0].value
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


# --------------------------------------------------------------------------- #
# L23: Online migration DDL behind a long reader (55P03, LockWaitExhausted, 1ms floor)
# --------------------------------------------------------------------------- #


def _build_l23_installer_app(
    fault_env: FaultEnv,
    *,
    pool_timeout_seconds: int,
) -> Horsies:
    installer_url = _with_app_name(fault_env.direct_db_url, L23_INSTALLER_APP_NAME)
    cfg = build_app_config(
        db_url=installer_url,
        session_db_url=installer_url,
        profile_name=fault_env.timing.name,
        pool_size=2,
        max_overflow=2,
        pool_timeout_seconds=pool_timeout_seconds,
    )
    return Horsies(cfg)


async def _run_l23_exhausted_subcase(
    fault_env: FaultEnv,
) -> tuple[dict[str, Any], L23ExhaustedSubcaseObservation, list[str]]:
    timing = fault_env.timing
    is_default = timing.name == 'default-bounds'
    installer_pool_timeout_s = (
        L23_INSTALLER_TIMEOUT_DEFAULT_S if is_default else L23_INSTALLER_TIMEOUT_FAST_S
    )
    expected_lock_wait_s = min(timing.outage_tolerance_s, float(installer_pool_timeout_s))
    elapsed_lower_s = round(
        max(
            ZERO_SECONDS_S,
            MIGRATION_INSTALL_MAX_ATTEMPTS * expected_lock_wait_s
            + MIGRATION_EXHAUSTED_MIN_BACKOFF_S
            - L23_ELAPSED_LOWER_SLACK_S,
        ),
        3,
    )
    elapsed_upper_s = round(
        MIGRATION_INSTALL_MAX_ATTEMPTS * (expected_lock_wait_s + L23_PER_RUN_OVERHEAD_S)
        + MIGRATION_EXHAUSTED_MAX_BACKOFF_S,
        3,
    )
    episode_lower_s = round(max(ZERO_SECONDS_S, expected_lock_wait_s - L23_EPISODE_LOWER_SLACK_S), 3)
    episode_upper_s = round(expected_lock_wait_s + L23_EPISODE_UPPER_SLACK_S, 3)
    queued_send_upper_s = expected_lock_wait_s + L23_QUEUED_SEND_EXTRA_S
    runner_hold_timeout_s = elapsed_upper_s + L23_HOLD_TIMEOUT_EXTRA_S

    run_id = fault_env.new_run_id('l23_exhausted')
    case_id = 'exhausted'
    fault_env.clear_fault_injected()

    # Start worker alone first so reaper cannot steal the control task during setup.
    if fault_env.docker.inspect('reaper').running:
        fault_env.stop_service_recorded(
            'reaper',
            running_expectation=ExitExpectation.CLEAN_STOP,
            spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
        )
    await fault_env.start_worker_ready()
    worker_restart_base = fault_env.docker.inspect('worker').restart_count

    # Note: sending via instance.app also initializes instance.app's schema cache before rewind,
    # so the queued keyed send below blocks strictly on migration 1014's table lock queue.
    sent_runner = await fault_l23_ddl_runner.send_async(
        run_id=run_id,
        case_id=case_id,
        hold_timeout_s=runner_hold_timeout_s,
    )
    if not is_ok(sent_runner):
        raise _PreFaultSetupError(f'fault_l23_ddl_runner.send_async failed: {sent_runner}')
    runner_handle = sent_runner.ok_value
    runner_task_id = str(runner_handle.task_id)
    tracked_ids = [runner_task_id]

    try:
        fault_env.wait_marker(
            run_id,
            f'{case_id}_ready.json',
            timeout_s=MARKER_READY_TIMEOUT_S,
        )
    except TimeoutError as exc:
        raise _PreFaultSetupError(f'runner ready marker timeout: {exc}') from exc

    await fault_env.start_reaper_ready()
    reaper_restart_base = fault_env.docker.inspect('reaper').restart_count

    initial_beats = await _wait_runner_beats_count(
        fault_env.direct_db_url,
        task_id=runner_task_id,
        min_count=MIN_BEAT_COUNT_FLOOR,
        timeout_s=timing.runner_heartbeat_s * L23_INITIAL_BEAT_WAIT_MULTIPLIER + L23_BEAT_WAIT_EXTRA_S,
    )
    if not initial_beats:
        raise _PreFaultSetupError('no initial runner beat before L23 injection')

    live_tolerances = tuple(fetch_live_worker_outage_tolerances_ms(fault_env.direct_db_url))
    # Keep migration 1020+ schema objects intact while live worker/reaper run (1014 blocks behind
    # the reader on all 5 runs so 1015..=latest never execute in this sub-case).
    rewind_migrations_from(
        fault_env.direct_db_url,
        min_version=MIGRATION_ONLINE_LOCK_VERSION,
        drop_objects=False,
    )

    installer_app = _build_l23_installer_app(
        fault_env,
        pool_timeout_seconds=installer_pool_timeout_s,
    )
    reader_conn: psycopg.Connection[Any] | None = None
    reader_lock_granted = False
    rewound_ver = 0
    # Track each (pid, xact_start_epoch) -> (query_start_epoch, first_seen_epoch, last_seen_epoch).
    active_episodes: dict[tuple[int, float], tuple[float | None, float, float]] = {}
    completed_episodes: list[DdlWaitEpisode] = []
    first_ddl_seen_mono: float | None = None
    queued_send_blocked_proven = False
    queued_send_succeeded = False
    queued_send_elapsed_s: float | None = None
    queued_send_task: asyncio.Task[Any] | None = None
    queued_send_started_mono: float | None = None
    queued_echo_handle: TaskHandle[Any, Any] | None = None
    worker_running_throughout = True
    install_res: Any = None
    elapsed_s = ZERO_SECONDS_S

    try:
        try:
            reader_conn, _reader_pid, reader_lock_granted = open_online_ddl_access_share_lock(
                fault_env.direct_db_url,
                application_name=L23_READER_APP_NAME,
            )
        except psycopg.errors.LockNotAvailable as exc:
            raise _PreFaultSetupError(
                f'L23 reader hit lock_timeout acquiring AccessShareLock: {exc}',
            ) from exc

        # Re-read horsies_migrations AFTER the reader lock is granted so any live installer race
        # between rewind and reader acquisition is detected cleanly as INCONCLUSIVE.
        rewound_ver = fetch_migration_max_version(fault_env.direct_db_url)
        fault_env.mark_fault_injected(
            f'L23 reader holding AccessShareLock on Online migration '
            f'{MIGRATION_ONLINE_LOCK_VERSION} target table',
        )

        t_install_start = time.monotonic()
        install_task = asyncio.create_task(
            installer_app.get_broker().ensure_schema_initialized(),
        )
        idem_key = f'l23_queued_{run_id}'
        queued_label = f'l23_queued_ok:{run_id}'

        while not install_task.done():
            now_pg_epoch, ddl_waiters = list_online_ddl_lock_waiters(
                fault_env.direct_db_url,
                application_name=L23_INSTALLER_APP_NAME,
                lock_mode='AccessExclusiveLock',
            )
            current_keys: set[tuple[int, float]] = set()
            for w in ddl_waiters:
                if w.xact_start_epoch is not None:
                    key = (w.pid, w.xact_start_epoch)
                    current_keys.add(key)
                    if key not in active_episodes:
                        active_episodes[key] = (w.query_start_epoch, now_pg_epoch, now_pg_epoch)
                    else:
                        q_start, first_seen, _last_seen = active_episodes[key]
                        active_episodes[key] = (
                            q_start if q_start is not None else w.query_start_epoch,
                            first_seen,
                            now_pg_epoch,
                        )
                    if first_ddl_seen_mono is None:
                        first_ddl_seen_mono = time.monotonic()

            disappeared = [k for k in active_episodes if k not in current_keys]
            for key in disappeared:
                q_start, first_seen, last_seen = active_episodes.pop(key)
                completed_episodes.append(
                    DdlWaitEpisode(
                        pid=key[0],
                        xact_start_epoch=key[1],
                        query_start_epoch=q_start,
                        first_seen_epoch=first_seen,
                        last_seen_epoch=last_seen,
                        gone_epoch=now_pg_epoch,
                    ),
                )

            if (
                first_ddl_seen_mono is not None
                and queued_send_task is None
                and (time.monotonic() - first_ddl_seen_mono) >= L23_QUEUED_SEND_DELAY_S
            ):
                queued_send_started_mono = time.monotonic()
                queued_send_task = asyncio.create_task(
                    fault_echo.with_options(idempotency_key=idem_key).send_async(
                        label=queued_label,
                    ),
                )

            if queued_send_task is not None and not queued_send_task.done():
                _, prod_waiters = list_online_ddl_lock_waiters(
                    fault_env.direct_db_url,
                    application_name=RUNNER_PRODUCER_APP_NAME,
                )
                if prod_waiters:
                    queued_send_blocked_proven = True
            elif queued_send_task is not None and queued_send_elapsed_s is None:
                queued_send_elapsed_s = round(
                    time.monotonic() - (queued_send_started_mono or t_install_start),
                    3,
                )

            if not fault_env.docker.inspect('worker').running:
                worker_running_throughout = False
            await asyncio.sleep(L23_POLL_S)

        post_done_pg_epoch = fetch_pg_clock_epoch(fault_env.direct_db_url)
        for key, (q_start, first_seen, last_seen) in list(active_episodes.items()):
            completed_episodes.append(
                DdlWaitEpisode(
                    pid=key[0],
                    xact_start_epoch=key[1],
                    query_start_epoch=q_start,
                    first_seen_epoch=first_seen,
                    last_seen_epoch=last_seen,
                    gone_epoch=post_done_pg_epoch,
                ),
            )
        active_episodes.clear()

        install_res = await install_task
        elapsed_s = round(time.monotonic() - t_install_start, 3)

        if queued_send_task is not None:
            send_res = await queued_send_task
            if queued_send_elapsed_s is None and queued_send_started_mono is not None:
                queued_send_elapsed_s = round(time.monotonic() - queued_send_started_mono, 3)
            if is_ok(send_res):
                queued_send_succeeded = True
                queued_echo_handle = send_res.ok_value
                tracked_ids.append(str(queued_echo_handle.task_id))
    finally:
        if reader_conn is not None and not reader_conn.closed:
            try:
                reader_conn.rollback()
            finally:
                reader_conn.close()
        await installer_app.get_broker().close_async()

    migrations_max_after = fetch_migration_max_version(fault_env.direct_db_url)
    install_returned_err = isinstance(install_res, Err)
    failure_summary = (
        extract_schema_init_failure(install_res.err_value)
        if install_returned_err
        else extract_schema_init_failure(None)
    )

    # Release the control ISOLATED task gate and wait for both tasks to complete cleanly.
    fault_env.write_gate(run_id, f'{case_id}_go')
    terminal_wait_s = max(TERMINAL_WAIT_MIN_S, timing.check_interval_s + TERMINAL_WAIT_MARGIN_S)
    runner_read, runner_detail, runner_timed_out = await _wait_task_read_bounded(
        runner_handle,
        timeout_s=terminal_wait_s,
    )
    if queued_echo_handle is not None:
        await _wait_task_read_bounded(queued_echo_handle, timeout_s=terminal_wait_s)

    worker_after = fault_env.docker.inspect('worker')
    reaper_after = fault_env.docker.inspect('reaper')
    if not worker_after.running:
        worker_running_throughout = False
    worker_restart_delta = worker_after.restart_count - worker_restart_base
    reaper_restart_delta = reaper_after.restart_count - reaper_restart_base

    runner_beats = fetch_runner_heartbeat_timestamps(
        fault_env.direct_db_url,
        task_ids=[runner_task_id],
    ).get(runner_task_id, [])
    runner_max_gap_s: float | None = None
    if len(runner_beats) >= 2:
        runner_max_gap_s = round(
            max(b - a for a, b in zip(runner_beats, runner_beats[1:], strict=False)),
            3,
        )
    elif len(runner_beats) == 1:
        runner_max_gap_s = 0.0

    runner_status = (
        'TIMEOUT' if (runner_timed_out or runner_detail is None) else runner_detail.task_row.status
    )
    runner_attempts = len(runner_detail.attempts) if runner_detail is not None else 0
    runner_matched = (
        isinstance(runner_read, Ok)
        and isinstance(runner_read.ok_value, Succeeded)
        and runner_read.ok_value.value == f'l23_ok:{case_id}'
    )
    episode_durations = tuple(ep.duration_s for ep in completed_episodes)

    obs = L23ExhaustedSubcaseObservation(
        expected_lock_wait_s=expected_lock_wait_s,
        install_max_attempts=MIGRATION_INSTALL_MAX_ATTEMPTS,
        elapsed_lower_bound_s=elapsed_lower_s,
        elapsed_upper_bound_s=elapsed_upper_s,
        elapsed_s=elapsed_s,
        rewound_to_version=rewound_ver,
        expected_rewound_version=L23_REWOUND_VERSION,
        reader_lock_granted=reader_lock_granted,
        live_worker_tolerances_ms=live_tolerances,
        expected_live_worker_tolerance_ms=timing.outage_tolerance_ms,
        ddl_wait_episodes_observed=len(completed_episodes),
        ddl_episode_durations_s=episode_durations,
        episode_duration_lower_bound_s=episode_lower_s,
        episode_duration_upper_bound_s=episode_upper_s,
        queued_keyed_send_blocked_proven=queued_send_blocked_proven,
        queued_keyed_send_succeeded=queued_send_succeeded,
        queued_keyed_send_elapsed_s=queued_send_elapsed_s,
        queued_keyed_send_upper_bound_s=queued_send_upper_s,
        install_returned_err=install_returned_err,
        install_failure_is_schema_init=failure_summary.is_schema_init_failed,
        install_failure_retryable=failure_summary.retryable,
        install_failure_sqlstate=failure_summary.sqlstate,
        migrations_max_version_after=migrations_max_after,
        worker_running_throughout=worker_running_throughout,
        worker_exit_code=None if worker_after.running else worker_after.exit_code,
        reaper_running_after=reaper_after.running,
        reaper_restart_count=reaper_restart_delta,
    )
    metrics: dict[str, Any] = {
        'case_id': 'exhausted_live_worker_t',
        'lock_wait_selector': (
            'caller_work_bound' if is_default else 'live_worker_outage_tolerance'
        ),
        'expected_lock_wait_s': expected_lock_wait_s,
        'elapsed_s': elapsed_s,
        'elapsed_lower_bound_s': elapsed_lower_s,
        'elapsed_upper_bound_s': elapsed_upper_s,
        'episode_duration_lower_bound_s': episode_lower_s,
        'episode_duration_upper_bound_s': episode_upper_s,
        'rewound_to_version': rewound_ver,
        'reader_lock_granted': reader_lock_granted,
        'live_worker_tolerances_ms': list(live_tolerances),
        'ddl_wait_episodes_observed': len(completed_episodes),
        'ddl_episode_durations_s': list(episode_durations),
        'ddl_episode_observed_spans_s': [ep.observed_span_s for ep in completed_episodes],
        'queued_keyed_send_blocked_proven': queued_send_blocked_proven,
        'queued_keyed_send_succeeded': queued_send_succeeded,
        'queued_keyed_send_elapsed_s': queued_send_elapsed_s,
        'install_failure_is_schema_init': failure_summary.is_schema_init_failed,
        'install_failure_retryable': failure_summary.retryable,
        'install_failure_sqlstate': failure_summary.sqlstate,
        'migrations_max_version_after': migrations_max_after,
        # Runner beats (horsies_heartbeats/horsies_tasks) and fail-closed are NOT exercised
        # by Online migration 1014; kept strictly as a labelled control.
        'control_not_exercised': {
            'worker_running_throughout': worker_running_throughout,
            'worker_restart_count': worker_restart_delta,
            'runner_task_status': runner_status,
            'runner_task_result_matched': runner_matched,
            'runner_task_attempts': runner_attempts,
            'runner_beats_count': len(runner_beats),
            'runner_max_beat_gap_s': runner_max_gap_s,
        },
    }
    return metrics, obs, tracked_ids


async def _run_l23_retry_subcase(
    fault_env: FaultEnv,
    *,
    expected_final_version: int,
) -> tuple[dict[str, Any], L23RetrySubcaseObservation]:
    fault_env.clear_fault_injected()
    # Stop workers cleanly before dropping and re-applying migrations 1014..=latest (migration
    # 1020 replaces live worker functions/columns); with NoLiveWorker, Online migration 1014 uses
    # caller_work_bound = L23_RETRY_INSTALLER_TIMEOUT_S (3s).
    for svc in ('reaper', 'worker'):
        fault_env.stop_service_recorded(
            svc,
            running_expectation=ExitExpectation.CLEAN_STOP,
            spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
        )
    await _wait_app_backends_zero(
        fault_env.direct_db_url,
        app_names=(
            'fault_worker',
            'fault_worker_session',
            'fault_reaper',
            'fault_reaper_session',
        ),
        timeout_s=BACKEND_DRAIN_WAIT_S,
    )

    rewind_migrations_from(
        fault_env.direct_db_url,
        min_version=MIGRATION_ONLINE_LOCK_VERSION,
        drop_objects=True,
    )

    installer_app = _build_l23_installer_app(
        fault_env,
        pool_timeout_seconds=L23_RETRY_INSTALLER_TIMEOUT_S,
    )
    reader_conn: psycopg.Connection[Any] | None = None
    reader_lock_granted = False
    rewound_ver = 0
    first_episode: tuple[int, float] | None = None
    first_wait_completed_before_release = False
    install_succeeded = False

    try:
        try:
            reader_conn, _reader_pid, reader_lock_granted = open_online_ddl_access_share_lock(
                fault_env.direct_db_url,
                application_name=L23_READER_APP_NAME,
            )
        except psycopg.errors.LockNotAvailable as exc:
            raise _PreFaultSetupError(
                f'L23 retry reader hit lock_timeout acquiring AccessShareLock: {exc}',
            ) from exc

        # Re-read horsies_migrations AFTER the reader lock is granted.
        rewound_ver = fetch_migration_max_version(fault_env.direct_db_url)
        fault_env.mark_fault_injected('L23 retry subcase: reader releases after run-1 55P03')

        install_task = asyncio.create_task(
            installer_app.get_broker().ensure_schema_initialized(),
        )

        # Wait until run 1's AccessExclusiveLock waiter appears AND disappears (hit 55P03)
        # while the reader still holds AccessShareLock.
        first_wait_deadline = time.monotonic() + L23_RETRY_FIRST_WAIT_TIMEOUT_S
        while time.monotonic() < first_wait_deadline and not install_task.done():
            _, ddl_waiters = list_online_ddl_lock_waiters(
                fault_env.direct_db_url,
                application_name=L23_INSTALLER_APP_NAME,
                lock_mode='AccessExclusiveLock',
            )
            current_keys = {
                (w.pid, w.xact_start_epoch)
                for w in ddl_waiters
                if w.xact_start_epoch is not None
            }
            if first_episode is None and current_keys:
                first_episode = next(iter(current_keys))
            elif first_episode is not None and first_episode not in current_keys:
                first_wait_completed_before_release = True
                break
            await asyncio.sleep(L23_POLL_S)

        # Now release the reader so the next retry succeeds cleanly.
        reader_conn.rollback()
        reader_conn.close()

        install_res = await asyncio.wait_for(install_task, timeout=L23_RETRY_INSTALL_TIMEOUT_S)
        install_succeeded = is_ok(install_res)
    finally:
        if reader_conn is not None and not reader_conn.closed:
            try:
                reader_conn.rollback()
            finally:
                reader_conn.close()
        await installer_app.get_broker().close_async()

    migrations_max_after = fetch_migration_max_version(fault_env.direct_db_url)

    obs = L23RetrySubcaseObservation(
        rewound_to_version=rewound_ver,
        expected_rewound_version=L23_REWOUND_VERSION,
        reader_lock_granted=reader_lock_granted,
        first_wait_episode_completed_before_release=first_wait_completed_before_release,
        install_succeeded=install_succeeded,
        migrations_max_version_after=migrations_max_after,
        expected_final_version=expected_final_version,
    )
    metrics: dict[str, Any] = {
        'case_id': 'retry_succeeds_after_reader_ends',
        'lock_wait_selector': 'no_live_worker_caller_work_bound',
        'rewound_to_version': rewound_ver,
        'reader_lock_granted': reader_lock_granted,
        'first_wait_episode_completed_before_release': first_wait_completed_before_release,
        'install_succeeded': install_succeeded,
        'migrations_max_version_after': migrations_max_after,
        'expected_final_version': expected_final_version,
    }
    return metrics, obs


async def _run_l23_zero_tolerance_subcase(
    fault_env: FaultEnv,
) -> tuple[dict[str, Any], L23ZeroToleranceSubcaseObservation]:
    fault_env.clear_fault_injected()

    # Stop normal workers cleanly so ONLY the OutageTolerance.none() worker holds a liveness lock.
    for svc in ('reaper', 'worker'):
        fault_env.stop_service_recorded(
            svc,
            running_expectation=ExitExpectation.CLEAN_STOP,
            spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
        )
    await _wait_app_backends_zero(
        fault_env.direct_db_url,
        app_names=('fault_worker_session', 'fault_reaper_session'),
        timeout_s=BACKEND_DRAIN_WAIT_S,
    )

    child_env = dict(os.environ)
    child_env['FAULT_PROFILE'] = fault_env.timing.name
    child_env['FAULT_OUTAGE_TOLERANCE'] = 'none'
    child_env['FAULT_DB_URL'] = _with_app_name(fault_env.direct_db_url, L23_ZERO_TOL_APP_NAME)
    child_env['FAULT_SESSION_DB_URL'] = _with_app_name(
        fault_env.direct_db_url,
        L23_ZERO_TOL_SESSION_APP_NAME,
    )
    child_env['FAULT_DIRECT_DB_URL'] = fault_env.direct_db_url

    # Runs inside the pinned Compose runner container (horsies-fault-tier1:local), the same
    # digest-pinned image as the worker and reaper services on the private Compose network.
    proc = await asyncio.create_subprocess_exec(
        'horsies',
        'worker',
        'faults.tier1.app.instance:app',
        '--profile',
        'fault-reaper',
        env=child_env,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
    )

    zero_tol_live = False
    rewound_ver = 0
    reader_lock_granted = False
    install_res: Any = None
    elapsed_s = ZERO_SECONDS_S
    zero_worker_exit_code: int | None = None
    reader_conn: psycopg.Connection[Any] | None = None
    installer_app = _build_l23_installer_app(
        fault_env,
        pool_timeout_seconds=L23_ZERO_TOL_INSTALLER_TIMEOUT_S,
    )

    try:
        boot_deadline = time.monotonic() + L23_ZERO_TOL_BOOT_TIMEOUT_S
        while time.monotonic() < boot_deadline:
            if proc.returncode is not None:
                stderr_raw = await proc.stderr.read() if proc.stderr is not None else b''
                raise _PreFaultSetupError(
                    f'T=0 worker exited early with code {proc.returncode}: '
                    f'{stderr_raw.decode("utf-8", errors="replace")[-300:]}',
                )
            tols = fetch_live_worker_outage_tolerances_ms(
                fault_env.direct_db_url,
                session_app_name=L23_ZERO_TOL_SESSION_APP_NAME,
            )
            if tols and all(t == 0 for t in tols):
                zero_tol_live = True
                break
            await asyncio.sleep(L23_POLL_S)

        if not zero_tol_live:
            raise _PreFaultSetupError(
                'T=0 worker did not record outage_tolerance_ms=0 with a held liveness lock',
            )

        # Rewind bookkeeping rows AFTER the T=0 worker finishes startup schema init so its own
        # boot does not re-apply migration 1014 before the reader lock is acquired, while keeping
        # migration 1020+ schema objects intact for the live T=0 worker.
        rewind_migrations_from(
            fault_env.direct_db_url,
            min_version=MIGRATION_ONLINE_LOCK_VERSION,
            drop_objects=False,
        )

        try:
            reader_conn, _reader_pid, reader_lock_granted = open_online_ddl_access_share_lock(
                fault_env.direct_db_url,
                application_name=L23_READER_APP_NAME,
            )
        except psycopg.errors.LockNotAvailable as exc:
            raise _PreFaultSetupError(
                f'L23 T=0 reader hit lock_timeout acquiring AccessShareLock: {exc}',
            ) from exc

        # Re-read horsies_migrations AFTER the reader lock is granted.
        rewound_ver = fetch_migration_max_version(fault_env.direct_db_url)
        fault_env.mark_fault_injected(
            f'L23 T=0 worker 1ms lock_timeout floor against reader on Online migration '
            f'{MIGRATION_ONLINE_LOCK_VERSION} target table',
        )

        t_start = time.monotonic()
        install_res = await installer_app.get_broker().ensure_schema_initialized()
        elapsed_s = round(time.monotonic() - t_start, 3)
    finally:
        if reader_conn is not None and not reader_conn.closed:
            try:
                reader_conn.rollback()
            finally:
                reader_conn.close()
        await installer_app.get_broker().close_async()
        if proc.returncode is None:
            proc.send_signal(signal.SIGTERM)
            try:
                zero_worker_exit_code = await asyncio.wait_for(
                    proc.wait(),
                    timeout=L23_ZERO_TOL_STOP_TIMEOUT_S,
                )
            except TimeoutError:
                proc.kill()
                zero_worker_exit_code = await proc.wait()
        else:
            zero_worker_exit_code = proc.returncode

    migrations_max_after = fetch_migration_max_version(fault_env.direct_db_url)
    install_returned_err = isinstance(install_res, Err)
    failure_summary = (
        extract_schema_init_failure(install_res.err_value)
        if install_returned_err
        else extract_schema_init_failure(None)
    )

    obs = L23ZeroToleranceSubcaseObservation(
        rewound_to_version=rewound_ver,
        expected_rewound_version=L23_REWOUND_VERSION,
        reader_lock_granted=reader_lock_granted,
        zero_tol_worker_live_and_recorded_zero=zero_tol_live,
        install_returned_err=install_returned_err,
        install_failure_is_schema_init=failure_summary.is_schema_init_failed,
        install_failure_retryable=failure_summary.retryable,
        install_failure_sqlstate=failure_summary.sqlstate,
        elapsed_s=elapsed_s,
        floor_elapsed_lower_bound_s=L23_ZERO_TOL_FLOOR_LOWER_S,
        floor_elapsed_upper_bound_s=L23_ZERO_TOL_FLOOR_UPPER_S,
        migrations_max_version_after=migrations_max_after,
        zero_tol_worker_exit_code=zero_worker_exit_code,
    )
    metrics: dict[str, Any] = {
        'case_id': 'tolerance_zero_1ms_floor',
        'rewound_to_version': rewound_ver,
        'reader_lock_granted': reader_lock_granted,
        'zero_tol_worker_live_and_recorded_zero': zero_tol_live,
        'install_failure_is_schema_init': failure_summary.is_schema_init_failed,
        'install_failure_retryable': failure_summary.retryable,
        'install_failure_sqlstate': failure_summary.sqlstate,
        'elapsed_s': elapsed_s,
        'floor_elapsed_lower_bound_s': L23_ZERO_TOL_FLOOR_LOWER_S,
        'floor_elapsed_upper_bound_s': L23_ZERO_TOL_FLOOR_UPPER_S,
        'migrations_max_version_after': migrations_max_after,
        'zero_tol_worker_exit_code': zero_worker_exit_code,
    }
    return metrics, obs


@pytest.mark.fault_row('L23')
@pytest.mark.asyncio(loop_scope='session')
async def test_l23_ddl_behind_reader(fault_env: FaultEnv) -> None:
    """Fault Row L23 (``worker-fails-closed/ddl-behind-reader``)."""
    started = time.monotonic()
    timing = fault_env.timing
    is_default = timing.name == 'default-bounds'
    expected_final_version = fetch_migration_max_version(fault_env.direct_db_url)
    wait_selector_note = (
        'caller_work_bound=30s (min(60s,30s))'
        if is_default
        else f'live_worker_T={timing.outage_tolerance_s:g}s (min({timing.outage_tolerance_s:g}s,30s))'
    )

    fault_label = (
        f'Open reader holds AccessShareLock on Online migration {MIGRATION_ONLINE_LOCK_VERSION} '
        'target table while embedded Online migration waits for AccessExclusiveLock'
    )
    invariant_label = (
        'Online migration gives up on 55P03 across exact 5 bounded wait episodes, unblocks queued '
        'keyed send, retries cleanly on reader release, returns retryable LockWaitExhausted when '
        'reader stays, and clamps T=0 to 1ms floor ([0.2s, 10s]); runner beats and Exclusive '
        'migrations touching horsies_tasks are not exercised'
    )
    precondition_label = (
        f'Linux Docker Compose stack (T=0 worker runs inside pinned runner container '
        f'horsies-fault-tier1:local); profile={timing.name} ({wait_selector_note}, '
        f'INSTALL_MAX_ATTEMPTS={MIGRATION_INSTALL_MAX_ATTEMPTS}, '
        f'online_migration={MIGRATION_ONLINE_LOCK_VERSION}; NotRecorded and '
        f'Exclusive migrations not covered)'
    )

    cleanup_errors: list[str] = []
    cleanup_done = False
    expected_task_ids: list[str] = []
    exhausted_metrics: dict[str, Any] | None = None
    exhausted_obs: L23ExhaustedSubcaseObservation | None = None
    exhausted_post_fault_error: str | None = None
    retry_metrics: dict[str, Any] | None = None
    retry_obs: L23RetrySubcaseObservation | None = None
    retry_post_fault_error: str | None = None
    zero_metrics: dict[str, Any] | None = None
    zero_obs: L23ZeroToleranceSubcaseObservation | None = None
    zero_post_fault_error: str | None = None

    try:
        try:
            exhausted_metrics, exhausted_obs, tids = await _run_l23_exhausted_subcase(fault_env)
            expected_task_ids.extend(tids)
        except AssertionError:
            raise
        except _PreFaultSetupError as exc:
            exhausted_metrics = {
                'case_id': 'exhausted_live_worker_t',
                'setup_failed': True,
                'error': str(exc),
            }
        except Exception as exc:
            err_text = f'{type(exc).__name__}: {exc}'
            if not fault_env.fault_injected:
                exhausted_metrics = {
                    'case_id': 'exhausted_live_worker_t',
                    'setup_failed': True,
                    'error': err_text,
                }
            else:
                exhausted_post_fault_error = err_text
                exhausted_metrics = {
                    'case_id': 'exhausted_live_worker_t',
                    'post_fault_error': err_text,
                }

        try:
            retry_metrics, retry_obs = await _run_l23_retry_subcase(
                fault_env,
                expected_final_version=expected_final_version,
            )
        except AssertionError:
            raise
        except _PreFaultSetupError as exc:
            retry_metrics = {
                'case_id': 'retry_succeeds_after_reader_ends',
                'setup_failed': True,
                'error': str(exc),
            }
        except Exception as exc:
            err_text = f'{type(exc).__name__}: {exc}'
            if not fault_env.fault_injected:
                retry_metrics = {
                    'case_id': 'retry_succeeds_after_reader_ends',
                    'setup_failed': True,
                    'error': err_text,
                }
            else:
                retry_post_fault_error = err_text
                retry_metrics = {
                    'case_id': 'retry_succeeds_after_reader_ends',
                    'post_fault_error': err_text,
                }

        try:
            zero_metrics, zero_obs = await _run_l23_zero_tolerance_subcase(fault_env)
        except AssertionError:
            raise
        except _PreFaultSetupError as exc:
            zero_metrics = {
                'case_id': 'tolerance_zero_1ms_floor',
                'setup_failed': True,
                'error': str(exc),
            }
        except Exception as exc:
            err_text = f'{type(exc).__name__}: {exc}'
            if not fault_env.fault_injected:
                zero_metrics = {
                    'case_id': 'tolerance_zero_1ms_floor',
                    'setup_failed': True,
                    'error': err_text,
                }
            else:
                zero_post_fault_error = err_text
                zero_metrics = {
                    'case_id': 'tolerance_zero_1ms_floor',
                    'post_fault_error': err_text,
                }

        await _verify_row_cleanup(
            fault_env,
            row_id='L23',
            cleanup_errors=cleanup_errors,
            expected_migration_version=expected_final_version,
        )
        cleanup_done = True
    finally:
        if not cleanup_done:
            await _verify_row_cleanup(
                fault_env,
                row_id='L23',
                cleanup_errors=cleanup_errors,
                expected_migration_version=expected_final_version,
            )

    decision = decide_l23_verdict(
        L23Observation(
            exhausted_case=exhausted_obs,
            retry_case=retry_obs,
            zero_tol_case=zero_obs,
            exhausted_post_fault_error=exhausted_post_fault_error,
            retry_post_fault_error=retry_post_fault_error,
            zero_tol_post_fault_error=zero_post_fault_error,
        ),
    )
    subcase_verdicts = {
        'exhausted_live_worker_t': (
            evaluate_l23_exhausted_subcase(exhausted_obs)[0].value
            if exhausted_obs is not None
            else ('INCONCLUSIVE' if exhausted_post_fault_error is not None else 'SETUP_FAILED')
        ),
        'retry_succeeds_after_reader_ends': (
            evaluate_l23_retry_subcase(retry_obs)[0].value
            if retry_obs is not None
            else ('INCONCLUSIVE' if retry_post_fault_error is not None else 'SETUP_FAILED')
        ),
        'tolerance_zero_1ms_floor': (
            evaluate_l23_zero_tolerance_subcase(zero_obs)[0].value
            if zero_obs is not None
            else ('INCONCLUSIVE' if zero_post_fault_error is not None else 'SETUP_FAILED')
        ),
    }

    summary_parts: list[str] = []
    if exhausted_obs is not None and exhausted_metrics is not None:
        summary_parts.append(
            f"exhausted(wait={exhausted_metrics['expected_lock_wait_s']}s): "
            f"episodes={exhausted_metrics['ddl_wait_episodes_observed']}/"
            f"{MIGRATION_INSTALL_MAX_ATTEMPTS}, "
            f"ep_dur={exhausted_metrics['ddl_episode_durations_s']}s, "
            f"elapsed={exhausted_metrics['elapsed_s']}s, "
            f"sqlstate={exhausted_metrics['install_failure_sqlstate']}, "
            f"queued_send_ok={exhausted_metrics['queued_keyed_send_succeeded']}"
            f"@{exhausted_metrics['queued_keyed_send_elapsed_s']}s",
        )
    elif exhausted_post_fault_error is not None:
        summary_parts.append(f'exhausted=INCONCLUSIVE ({exhausted_post_fault_error})')
    else:
        summary_parts.append(f'exhausted=SETUP_FAILED ({exhausted_metrics})')
    if retry_obs is not None and retry_metrics is not None:
        summary_parts.append(
            f"retry: installed={retry_metrics['install_succeeded']}, "
            f"ver={retry_metrics['migrations_max_version_after']}/{expected_final_version}",
        )
    elif retry_post_fault_error is not None:
        summary_parts.append(f'retry=INCONCLUSIVE ({retry_post_fault_error})')
    else:
        summary_parts.append(f'retry=SETUP_FAILED ({retry_metrics})')
    if zero_obs is not None and zero_metrics is not None:
        summary_parts.append(
            f"t0_floor: sqlstate={zero_metrics['install_failure_sqlstate']}, "
            f"elapsed={zero_metrics['elapsed_s']}sin"
            f"[{zero_metrics['floor_elapsed_lower_bound_s']},"
            f"{zero_metrics['floor_elapsed_upper_bound_s']}]s, "
            f"worker_exit={zero_metrics['zero_tol_worker_exit_code']}",
        )
    elif zero_post_fault_error is not None:
        summary_parts.append(f't0_floor=INCONCLUSIVE ({zero_post_fault_error})')
    else:
        summary_parts.append(f't0_floor=SETUP_FAILED ({zero_metrics})')
    if cleanup_errors:
        summary_parts.append(f'cleanup_errors={cleanup_errors}')

    record = RowRecord(
        row='L23',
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
            'expected_final_migration_version': expected_final_version,
            'subcase_verdicts': subcase_verdicts,
            'exhausted_case': exhausted_metrics,
            'retry_case': retry_metrics,
            'zero_tol_case': zero_metrics,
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
            f'L23: cleanup errors recorded beside verdict {record.verdict.value}: {cleanup_errors}',
        )
