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
  table) behind a long open reader, on the upgrade path. Each sub-case runs on a fresh row
  database: the chain is installed through the migration before ``1014`` (read from the chain
  that this build embeds; ``CoreHandle.fault_harness_install_chain_through``), a reader holds
  ``AccessShareLock`` on migration 1014's target table (bounded ``SET LOCAL lock_timeout`` +
  ``LOCK TABLE ... IN ACCESS SHARE MODE``, zero row reads), and ``CoreHandle.upgrade`` (the code
  of ``horsies upgrade``) runs to the final schema. The lock wait is the caller work bound
  (``pool_timeout_seconds``): a line advance drains the live workers before it runs migrations,
  so no worker tolerance applies on this path.
  1. ``exhausted_caller_bound``: the reader stays. Observes exactly ``INSTALL_MAX_ATTEMPTS`` (5)
     ``AccessExclusiveLock`` wait episodes in ``pg_locks`` with every episode's PG-clock duration
     bounded around the caller work bound, and the refusal ``LOCK_WAIT_EXHAUSTED`` (report text
     names migration 1014 and SQLSTATE ``55P03``) within derived elapsed bounds with
     ``horsies_migrations`` unchanged.
  2. ``retry_succeeds_after_reader_ends``: the reader ends after run 1's ``55P03`` wait completes;
     the same upgrade retries and settles with the full chain applied.
  Not covered here, and when they return: the live-worker lock wait (``min(worker tolerance,
  caller work bound)``, the ``OutageTolerance.none()`` 1 ms floor), a worker running throughout,
  and a keyed send queued behind the DDL. They need an ``Online`` migration of the current line
  applied by ``install_schema_async`` while a worker of this build is live. They return with the
  first ``Online`` migration that follows the last advance migration of the chain.

Clock model:
- All lock-waiter lifetimes, cancel-to-reply durations, DDL wait-episode durations, and heartbeat
  windows use PostgreSQL server UTC timestamps (``clock_timestamp()``,
  ``pg_stat_activity.query_start``, ``pg_stat_activity.xact_start``, and
  ``horsies_heartbeats.sent_at``) on one clock.
- Fault hold durations and total install durations use runner ``time.monotonic()``.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from typing import Any, Final

import psycopg
import pytest
from pydantic import SecretStr

from horsies import (
    Err,
    Ok,
    ReadDatabaseError,
    ReadResult,
    ReadWaitTimeout,
    Succeeded,
    TaskError,
    TaskHandle,
    is_ok,
)
from horsies._core import CoreHandle
from horsies.core.installation import observe_only_handle
from horsies.core.models.broker import PostgresConfig
from horsies.monitoring import TaskDetail

from faults.tier1.app import instance
from faults.tier1.app.config import (
    BEAT_RETRY_MAX_DELAY_MS,
    MIGRATION_EXHAUSTED_MAX_BACKOFF_S,
    MIGRATION_EXHAUSTED_MIN_BACKOFF_S,
    MIGRATION_INSTALL_MAX_ATTEMPTS,
    MIGRATION_ONLINE_LOCK_VERSION,
    WORST_END_AFTER_DEADLINE_MS,
)
from faults.tier1.app.instance import fault_l22_below_tolerance
from faults.tier1.harness.db import (
    PostgresProbeResult,
    TableLockWaiter,
    chain_version_before,
    embedded_chain_versions,
    fetch_migration_max_version,
    fetch_pg_clock_epoch,
    fetch_runner_heartbeat_timestamps,
    has_granted_table_lock,
    list_app_backend_pids,
    list_online_ddl_lock_waiters,
    list_table_lock_waiters,
    open_online_ddl_access_share_lock,
    probe_postgres_liveness,
    terminate_app_backends_and_wait,
    wait_postgres,
)
from faults.tier1.harness.invariants import ExitExpectation, InvariantReport
from faults.tier1.harness.public_api import (
    MIN_WAIT_SLICE_MS,
    TERMINAL_TASK_STATUSES,
    TRANSIENT_READ_RETRY_S,
    read_task_detail,
)
from faults.tier1.harness.report import RowRecord, Verdict
from faults.tier1.harness.verdicts import (
    CancelledBeatWaiter,
    DdlWaitEpisode,
    L22LockSubcaseObservation,
    L22Observation,
    L22PauseSubcaseObservation,
    L23ExhaustedSubcaseObservation,
    L23Observation,
    L23RetrySubcaseObservation,
    TaskExecutionKind,
    analyze_cancelled_beat_waiters,
    decide_l22_verdict,
    decide_l23_verdict,
    evaluate_l22_lock_subcase,
    evaluate_l22_pause_subcase,
    evaluate_l23_exhausted_subcase,
    evaluate_l23_retry_subcase,
    execution_mode_matches_marker,
)
from faults.tier1.tests.conftest import (
    POSTGRES_READY_TIMEOUT_S,
    FaultEnv,
    _ensure_postgres_unpaused,
)
from faults.tier1.tests.release_line_support import RowRun, open_row

# Shared named constants (zero literals in loops or comparisons).
ROW_CLEANUP_APP_NAMES: Final[tuple[str, ...]] = (
    'fault_worker',
    'fault_worker_session',
    'fault_reaper',
    'fault_reaper_session',
    'fault_l22_locker',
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
L23_READER_APP_NAME: Final = 'fault_l23_reader'
L23_UPGRADE_APP_NAME: Final = 'fault_l23_upgrade'
L23_SETUP_APP_NAME: Final = 'fault_l23_setup'
# The caller work bound of the upgrade is the lock wait of each run of Online migration 1014.
L23_UPGRADE_POOL_TIMEOUT_S: Final = 3
L23_SETUP_POOL_TIMEOUT_S: Final = 15
L23_POLL_S: Final = 0.05
# Per-run connect / state-read / install-lock / DDL-parse overhead used to derive elapsed upper bound.
L23_PER_RUN_OVERHEAD_S: Final = 0.6
# Lower slack for total exhaustion wall time (absorbs sub-second lock_timeout rounding across 5 runs).
L23_ELAPSED_LOWER_SLACK_S: Final = 1.5
# Per-episode PG-clock duration bounds around the lock wait (50ms poll + PG cancel latency).
L23_EPISODE_LOWER_SLACK_S: Final = 0.5
L23_EPISODE_UPPER_SLACK_S: Final = 1.5
L23_RETRY_FIRST_WAIT_TIMEOUT_S: Final = 20.0
L23_RETRY_UPGRADE_TIMEOUT_S: Final = 30.0
# Bound of the poll loop of the exhausted sub-case: far above the derived elapsed upper bound.
L23_EXHAUSTED_POLL_MAX_S: Final = 120.0
L23_EXHAUSTED_CASE_ID: Final = 'exhausted_caller_bound'
L23_RETRY_CASE_ID: Final = 'retry_succeeds_after_reader_ends'
# Outcome name of CoreHandle.fault_harness_install_chain_through on success.
INSTALLED_THROUGH_OUTCOME: Final = 'INSTALLED_THROUGH'


class _UpgradeDidNotEndError(RuntimeError):
    """The upgrade of an L23 sub-case did not end within its poll bound."""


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


# --------------------------------------------------------------------------- #
# L23: Online migration DDL behind a long reader on the upgrade path
#      (55P03, LockWaitExhausted, retry after the reader ends)
# --------------------------------------------------------------------------- #


@dataclass(slots=True)
class _EpisodeTracker:
    """The ``AccessExclusiveLock`` wait episodes of the DDL, keyed by ``(pid, xact_start)``, on PostgreSQL's clock."""

    active: dict[tuple[int, float], tuple[float | None, float, float]] = field(
        default_factory=dict[tuple[int, float], tuple[float | None, float, float]],
    )
    completed: list[DdlWaitEpisode] = field(default_factory=list[DdlWaitEpisode])

    def observe(self, now_pg_epoch: float, waiters: Sequence[TableLockWaiter]) -> None:
        """Record one poll: new episodes start, episodes absent from the poll end."""
        current: set[tuple[int, float]] = set()
        for waiter in waiters:
            if waiter.xact_start_epoch is None:
                continue
            key = (waiter.pid, waiter.xact_start_epoch)
            current.add(key)
            known = self.active.get(key)
            if known is None:
                self.active[key] = (waiter.query_start_epoch, now_pg_epoch, now_pg_epoch)
            else:
                query_start, first_seen, _last_seen = known
                self.active[key] = (
                    query_start if query_start is not None else waiter.query_start_epoch,
                    first_seen,
                    now_pg_epoch,
                )
        for key in [k for k in self.active if k not in current]:
            self._end(key, now_pg_epoch)

    def end_all(self, now_pg_epoch: float) -> None:
        """End every episode that is still open at ``now_pg_epoch``."""
        for key in list(self.active):
            self._end(key, now_pg_epoch)

    def _end(self, key: tuple[int, float], gone_epoch: float) -> None:
        query_start, first_seen, last_seen = self.active.pop(key)
        self.completed.append(
            DdlWaitEpisode(
                pid=key[0],
                xact_start_epoch=key[1],
                query_start_epoch=query_start,
                first_seen_epoch=first_seen,
                last_seen_epoch=last_seen,
                gone_epoch=gone_epoch,
            ),
        )


@dataclass(frozen=True, slots=True)
class _UpgradeReport:
    """The outcome name and the report text of one ``CoreHandle`` upgrade call."""

    outcome: str
    text: str


def _l23_handle(run: RowRun, *, application_name: str, pool_timeout_seconds: int) -> CoreHandle:
    """A producer handle of the row database whose caller work bound is ``pool_timeout_seconds``."""
    config = PostgresConfig(
        database_url=SecretStr(run.url(application_name)),
        pool_timeout_seconds=pool_timeout_seconds,
    )
    return observe_only_handle(config)


def _install_chain_through_blocking(run: RowRun, *, version: int) -> _UpgradeReport:
    """Install the embedded chain through ``version`` on the row database. Blocks."""
    handle = _l23_handle(run, application_name=L23_SETUP_APP_NAME, pool_timeout_seconds=L23_SETUP_POOL_TIMEOUT_S)
    try:
        result = handle.fault_harness_install_chain_through(version)
        return _UpgradeReport(outcome=result.outcome, text=result.text)
    finally:
        _ = handle.close()


def _upgrade_blocking(handle: CoreHandle) -> _UpgradeReport:
    """Run ``horsies upgrade`` (``CoreHandle.upgrade``) on ``handle``. Blocks until it ends."""
    result = handle.upgrade()
    return _UpgradeReport(outcome=result.outcome, text=result.text)


def _release_reader(reader_conn: psycopg.Connection[Any] | None) -> None:
    """End the reader transaction and close its connection."""
    if reader_conn is None or reader_conn.closed:
        return
    try:
        reader_conn.rollback()
    finally:
        reader_conn.close()


async def _prepare_l23_database(fault_env: FaultEnv, *, tag: str) -> tuple[RowRun, int]:
    """A row database with the chain installed through the migration before the Online migration.

    Returns the row run and that version (read from the chain that this build embeds).

    Raises:
        _PreFaultSetupError: the install through that version did not finish.
    """
    run = await open_row(fault_env, tag)
    version_before = chain_version_before(embedded_chain_versions(), version=MIGRATION_ONLINE_LOCK_VERSION)
    report = await asyncio.to_thread(_install_chain_through_blocking, run, version=version_before)
    if report.outcome != INSTALLED_THROUGH_OUTCOME:
        raise _PreFaultSetupError(f'install through {version_before}: {report.outcome}: {report.text}')
    return run, version_before


def _open_l23_reader(run: RowRun) -> tuple[psycopg.Connection[Any], bool]:
    """Open the reader of migration 1014's target table.

    Raises:
        _PreFaultSetupError: the reader hit its lock timeout.
    """
    try:
        conn, _pid, granted = open_online_ddl_access_share_lock(
            run.url(L23_READER_APP_NAME),
            application_name=L23_READER_APP_NAME,
        )
    except psycopg.errors.LockNotAvailable as exc:
        raise _PreFaultSetupError(f'L23 reader hit lock_timeout acquiring AccessShareLock: {exc}') from exc
    return conn, granted


def _poll_l23_episodes_once(run: RowRun, tracker: _EpisodeTracker) -> None:
    """One poll of the DDL's ``AccessExclusiveLock`` waiters of the upgrade connections."""
    now_pg_epoch, waiters = list_online_ddl_lock_waiters(
        run.observer_url,
        application_name=L23_UPGRADE_APP_NAME,
        lock_mode='AccessExclusiveLock',
    )
    tracker.observe(now_pg_epoch, waiters)


async def _run_l23_exhausted_subcase(
    fault_env: FaultEnv,
    *,
    cleanup_errors: list[str],
) -> tuple[dict[str, Any], L23ExhaustedSubcaseObservation]:
    wait_s = float(L23_UPGRADE_POOL_TIMEOUT_S)
    elapsed_lower_s = round(
        max(
            ZERO_SECONDS_S,
            MIGRATION_INSTALL_MAX_ATTEMPTS * wait_s + MIGRATION_EXHAUSTED_MIN_BACKOFF_S - L23_ELAPSED_LOWER_SLACK_S,
        ),
        3,
    )
    elapsed_upper_s = round(
        MIGRATION_INSTALL_MAX_ATTEMPTS * (wait_s + L23_PER_RUN_OVERHEAD_S) + MIGRATION_EXHAUSTED_MAX_BACKOFF_S,
        3,
    )
    episode_lower_s = round(max(ZERO_SECONDS_S, wait_s - L23_EPISODE_LOWER_SLACK_S), 3)
    episode_upper_s = round(wait_s + L23_EPISODE_UPPER_SLACK_S, 3)

    fault_env.clear_fault_injected()
    run, version_before = await _prepare_l23_database(fault_env, tag='l23_exh')
    reader_conn: psycopg.Connection[Any] | None = None
    handle = _l23_handle(
        run,
        application_name=L23_UPGRADE_APP_NAME,
        pool_timeout_seconds=L23_UPGRADE_POOL_TIMEOUT_S,
    )
    tracker = _EpisodeTracker()
    try:
        reader_conn, reader_lock_granted = _open_l23_reader(run)
        installed_through = fetch_migration_max_version(run.observer_url)
        fault_env.mark_fault_injected(
            f'L23 reader holding AccessShareLock on Online migration {MIGRATION_ONLINE_LOCK_VERSION} target table',
        )
        started = time.monotonic()
        upgrade_task = asyncio.create_task(asyncio.to_thread(_upgrade_blocking, handle))
        poll_deadline = started + L23_EXHAUSTED_POLL_MAX_S
        while not upgrade_task.done():
            if time.monotonic() >= poll_deadline:
                raise _UpgradeDidNotEndError(
                    f'the upgrade of sub-case {L23_EXHAUSTED_CASE_ID} did not end within '
                    f'{L23_EXHAUSTED_POLL_MAX_S:g}s',
                )
            _poll_l23_episodes_once(run, tracker)
            await asyncio.sleep(L23_POLL_S)
        report = await upgrade_task
        elapsed_s = round(time.monotonic() - started, 3)
        tracker.end_all(fetch_pg_clock_epoch(run.observer_url))
        max_after = fetch_migration_max_version(run.observer_url)
    finally:
        _release_reader(reader_conn)
        _ = handle.close()
        cleanup_errors.extend(await run.cleanup())

    durations = tuple(episode.duration_s for episode in tracker.completed)
    obs = L23ExhaustedSubcaseObservation(
        expected_lock_wait_s=wait_s,
        install_max_attempts=MIGRATION_INSTALL_MAX_ATTEMPTS,
        elapsed_lower_bound_s=elapsed_lower_s,
        elapsed_upper_bound_s=elapsed_upper_s,
        elapsed_s=elapsed_s,
        installed_through_version=installed_through,
        expected_installed_through_version=version_before,
        online_migration_version=MIGRATION_ONLINE_LOCK_VERSION,
        reader_lock_granted=reader_lock_granted,
        ddl_wait_episodes_observed=len(tracker.completed),
        ddl_episode_durations_s=durations,
        episode_duration_lower_bound_s=episode_lower_s,
        episode_duration_upper_bound_s=episode_upper_s,
        upgrade_outcome=report.outcome,
        upgrade_report_text=report.text,
        migrations_max_version_after=max_after,
    )
    metrics: dict[str, Any] = {
        'case_id': L23_EXHAUSTED_CASE_ID,
        'lock_wait_selector': 'caller_work_bound',
        'expected_lock_wait_s': wait_s,
        'elapsed_s': elapsed_s,
        'elapsed_lower_bound_s': elapsed_lower_s,
        'elapsed_upper_bound_s': elapsed_upper_s,
        'episode_duration_lower_bound_s': episode_lower_s,
        'episode_duration_upper_bound_s': episode_upper_s,
        'installed_through_version': installed_through,
        'reader_lock_granted': reader_lock_granted,
        'ddl_wait_episodes_observed': len(tracker.completed),
        'ddl_episode_durations_s': list(durations),
        'ddl_episode_observed_spans_s': [episode.observed_span_s for episode in tracker.completed],
        'upgrade_outcome': report.outcome,
        'upgrade_report_text': report.text,
        'migrations_max_version_after': max_after,
    }
    return metrics, obs


async def _wait_first_l23_episode_end(
    run: RowRun,
    upgrade_task: asyncio.Task[_UpgradeReport],
) -> bool:
    """Poll until the first wait episode of the DDL has appeared and ended while the reader still
    holds its lock; ``False`` when the upgrade ends first or the wait times out."""
    first_episode: tuple[int, float] | None = None
    deadline = time.monotonic() + L23_RETRY_FIRST_WAIT_TIMEOUT_S
    while time.monotonic() < deadline and not upgrade_task.done():
        _, waiters = list_online_ddl_lock_waiters(
            run.observer_url,
            application_name=L23_UPGRADE_APP_NAME,
            lock_mode='AccessExclusiveLock',
        )
        current = {(w.pid, w.xact_start_epoch) for w in waiters if w.xact_start_epoch is not None}
        if first_episode is None and current:
            first_episode = next(iter(current))
        elif first_episode is not None and first_episode not in current:
            return True
        await asyncio.sleep(L23_POLL_S)
    return False


async def _run_l23_retry_subcase(
    fault_env: FaultEnv,
    *,
    cleanup_errors: list[str],
) -> tuple[dict[str, Any], L23RetrySubcaseObservation]:
    expected_final_version = max(embedded_chain_versions())
    fault_env.clear_fault_injected()
    run, version_before = await _prepare_l23_database(fault_env, tag='l23_retry')
    reader_conn: psycopg.Connection[Any] | None = None
    handle = _l23_handle(
        run,
        application_name=L23_UPGRADE_APP_NAME,
        pool_timeout_seconds=L23_UPGRADE_POOL_TIMEOUT_S,
    )
    try:
        reader_conn, reader_lock_granted = _open_l23_reader(run)
        installed_through = fetch_migration_max_version(run.observer_url)
        fault_env.mark_fault_injected('L23 retry sub-case: reader releases after run-1 55P03')
        upgrade_task = asyncio.create_task(asyncio.to_thread(_upgrade_blocking, handle))
        first_wait_completed = await _wait_first_l23_episode_end(run, upgrade_task)
        _release_reader(reader_conn)
        report = await asyncio.wait_for(upgrade_task, timeout=L23_RETRY_UPGRADE_TIMEOUT_S)
        max_after = fetch_migration_max_version(run.observer_url)
    finally:
        _release_reader(reader_conn)
        _ = handle.close()
        cleanup_errors.extend(await run.cleanup())

    obs = L23RetrySubcaseObservation(
        installed_through_version=installed_through,
        expected_installed_through_version=version_before,
        reader_lock_granted=reader_lock_granted,
        first_wait_episode_completed_before_release=first_wait_completed,
        upgrade_outcome=report.outcome,
        upgrade_report_text=report.text,
        migrations_max_version_after=max_after,
        expected_final_version=expected_final_version,
    )
    metrics: dict[str, Any] = {
        'case_id': L23_RETRY_CASE_ID,
        'lock_wait_selector': 'caller_work_bound',
        'installed_through_version': installed_through,
        'reader_lock_granted': reader_lock_granted,
        'first_wait_episode_completed_before_release': first_wait_completed,
        'upgrade_outcome': report.outcome,
        'upgrade_report_text': report.text,
        'migrations_max_version_after': max_after,
        'expected_final_version': expected_final_version,
    }
    return metrics, obs


@dataclass(frozen=True, slots=True)
class _L23CaseResult[ObservationT]:
    """The metrics of one L23 sub-case, with its observation or the reason it has none."""

    metrics: dict[str, Any]
    observation: ObservationT | None
    post_fault_error: str | None


async def _guarded_l23_case[ObservationT](
    fault_env: FaultEnv,
    *,
    case_id: str,
    runner: Callable[[], Awaitable[tuple[dict[str, Any], ObservationT]]],
) -> _L23CaseResult[ObservationT]:
    """Run one sub-case. A failure before the fault is a setup failure; a failure after it is a
    post-fault error (INCONCLUSIVE). Assertion errors pass through."""
    try:
        metrics, observation = await runner()
    except AssertionError:
        raise
    except Exception as exc:
        err_text = str(exc) if isinstance(exc, _PreFaultSetupError) else f'{type(exc).__name__}: {exc}'
        if isinstance(exc, _PreFaultSetupError) or not fault_env.fault_injected:
            return _L23CaseResult({'case_id': case_id, 'setup_failed': True, 'error': err_text}, None, None)
        return _L23CaseResult({'case_id': case_id, 'post_fault_error': err_text}, None, err_text)
    return _L23CaseResult(metrics, observation, None)


def _l23_subcase_verdict(
    obs: L23ExhaustedSubcaseObservation | L23RetrySubcaseObservation | None,
    post_fault_error: str | None,
) -> str:
    """The verdict name of one sub-case for the row metrics."""
    match obs:
        case L23ExhaustedSubcaseObservation():
            return evaluate_l23_exhausted_subcase(obs)[0].value
        case L23RetrySubcaseObservation():
            return evaluate_l23_retry_subcase(obs)[0].value
        case None:
            return Verdict.INCONCLUSIVE.value if post_fault_error is not None else Verdict.SETUP_FAILED.value


def _l23_summary(
    exhausted: _L23CaseResult[L23ExhaustedSubcaseObservation],
    retry: _L23CaseResult[L23RetrySubcaseObservation],
    cleanup_errors: Sequence[str],
) -> str:
    parts: list[str] = []
    if exhausted.observation is not None:
        m = exhausted.metrics
        parts.append(
            f"exhausted(wait={m['expected_lock_wait_s']}s): "
            f"episodes={m['ddl_wait_episodes_observed']}/{MIGRATION_INSTALL_MAX_ATTEMPTS}, "
            f"ep_dur={m['ddl_episode_durations_s']}s, elapsed={m['elapsed_s']}s, "
            f"upgrade={m['upgrade_outcome']}",
        )
    elif exhausted.post_fault_error is not None:
        parts.append(f'exhausted=INCONCLUSIVE ({exhausted.post_fault_error})')
    else:
        parts.append(f'exhausted=SETUP_FAILED ({exhausted.metrics})')
    if retry.observation is not None:
        m = retry.metrics
        parts.append(
            f"retry: upgrade={m['upgrade_outcome']}, "
            f"ver={m['migrations_max_version_after']}/{m['expected_final_version']}",
        )
    elif retry.post_fault_error is not None:
        parts.append(f'retry=INCONCLUSIVE ({retry.post_fault_error})')
    else:
        parts.append(f'retry=SETUP_FAILED ({retry.metrics})')
    if cleanup_errors:
        parts.append(f'cleanup_errors={list(cleanup_errors)}')
    return '; '.join(parts)


@pytest.mark.fault_row('L23')
@pytest.mark.asyncio(loop_scope='session')
async def test_l23_ddl_behind_reader(fault_env: FaultEnv) -> None:
    """Fault Row L23 (``worker-fails-closed/ddl-behind-reader``)."""
    started = time.monotonic()
    timing = fault_env.timing
    cleanup_errors: list[str] = []

    fault_label = (
        f'Open reader holds AccessShareLock on Online migration {MIGRATION_ONLINE_LOCK_VERSION} '
        'target table while horsies upgrade applies the migration and waits for AccessExclusiveLock'
    )
    invariant_label = (
        'Online migration gives up on 55P03 across exact 5 bounded wait episodes and the upgrade '
        'refuses with LOCK_WAIT_EXHAUSTED while the reader stays; the same upgrade retries and '
        'settles after the reader ends; the lock wait is the caller work bound; live-worker lock '
        'wait, 1ms floor, worker running throughout and queued keyed send are not exercised'
    )
    precondition_label = (
        f'fresh database per sub-case, chain installed through the version before '
        f'{MIGRATION_ONLINE_LOCK_VERSION}; profile={timing.name} '
        f'(caller_work_bound={L23_UPGRADE_POOL_TIMEOUT_S}s, '
        f'INSTALL_MAX_ATTEMPTS={MIGRATION_INSTALL_MAX_ATTEMPTS}, '
        f'online_migration={MIGRATION_ONLINE_LOCK_VERSION})'
    )

    exhausted = await _guarded_l23_case(
        fault_env,
        case_id=L23_EXHAUSTED_CASE_ID,
        runner=lambda: _run_l23_exhausted_subcase(fault_env, cleanup_errors=cleanup_errors),
    )
    retry = await _guarded_l23_case(
        fault_env,
        case_id=L23_RETRY_CASE_ID,
        runner=lambda: _run_l23_retry_subcase(fault_env, cleanup_errors=cleanup_errors),
    )

    decision = decide_l23_verdict(
        L23Observation(
            exhausted_case=exhausted.observation,
            retry_case=retry.observation,
            exhausted_post_fault_error=exhausted.post_fault_error,
            retry_post_fault_error=retry.post_fault_error,
        ),
    )
    record = RowRecord(
        row='L23',
        fault=fault_label,
        invariant=invariant_label,
        clients='Python',
        precondition=precondition_label,
        verdict=decision.verdict,
        calibrated=timing.name == 'default-bounds',
        summary=_l23_summary(exhausted, retry, cleanup_errors),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': timing.name,
            'subcase_verdicts': {
                L23_EXHAUSTED_CASE_ID: _l23_subcase_verdict(exhausted.observation, exhausted.post_fault_error),
                L23_RETRY_CASE_ID: _l23_subcase_verdict(retry.observation, retry.post_fault_error),
            },
            'exhausted_case': exhausted.metrics,
            'retry_case': retry.metrics,
            'cleanup_errors': cleanup_errors,
        },
    )
    # The row runs on databases of its own with no task and no worker: the shared invariants have
    # nothing to check, so the report is empty.
    fault_env.record_with_invariants([record], InvariantReport())
    if cleanup_errors:
        pytest.fail(
            f'L23: cleanup errors recorded beside verdict {record.verdict.value}: {cleanup_errors}',
        )
