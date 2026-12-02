"""Tier 2 Fault Row L19: ``libfaketime`` DB clock forward jump past ``running_stale_threshold_ms``.

Covers three independent manifest cells with three independent ``RowRecord`` verdicts and
isolated post-jump observation blocks (one operational failure never drops the other cells):
1. ``L19-claim-loss`` (``no-overlapping-attempts/db-clock-forward``):
   Steps PostgreSQL's wall clock (``CLOCK_REALTIME``, leaving ``CLOCK_MONOTONIC`` untouched via
   ``FAKETIME_DONT_FAKE_MONOTONIC=1``) forward past ``running_stale_threshold_ms`` while ``worker``
   is running four ``ISOLATED`` tasks under load (three no-grace ``fault_l18_kill_at_once`` and one
   2 s-grace retryable ``fault_l18_kill_after_grace``). Proves stale recovery fires (closed-result
   ``horsies_recovery_tasks_total`` deltas for ``running_failed`` and ``running_retried``), the
   owner detects ``ClaimLost`` and kills lost children within derived detection/grace/overlap bounds
   measured on ``pg-faketime``'s single clock (database recovery ``finished_at`` vs per-sample
   before/after ``clock_timestamp()`` around real ``/proc/<pid>/stat`` ``GONE`` samples, with a
   non-vacuous ``gone >= recovery - tolerance`` lower bound and ``INCONCLUSIVE`` on missing
   samples), attempt 1 writes nothing to the external fenced store for both immediate and grace
   tasks, and attempt 2 completes once.
2. ``L19-db-forward`` (``db-clock/db-forward``):
   Proves ``pg-faketime`` stepped forward without restarting, both ``worker`` and ``reaper`` survive
   with 0 restarts and HTTP 200 ``/livez`` + ``/readyz`` (no false fail-closed because worker
   watchdogs use ``CLOCK_MONOTONIC``), and post-jump tasks execute cleanly on the stepped DB clock.
3. ``L19-schedule-slot`` (``schedule-slot-once/clock``):
   Runs ``scheduler-l19`` with both ``l19_clock_latest`` (``catch_up_missed=False``) and
   ``l19_clock_catchup`` (``catch_up_missed=True``) 5-second interval schedules across the forward
   DB clock jump. Proves both fire ``>= 2`` slots before and after the jump (the post-jump wait
   counts rows with ``sent_at`` at or after the post-jump floor, the measure the decider checks; a
   stopped scheduler returns its counts and ``last_run_at`` as data -> ``RED``), zero duplicate slot timestamps or
   task IDs exist across ``horsies_tasks`` + ``horsies_task_history``, every task ID matches
   ``horsies_schedule_slot_task_id(name, sent_at)``, ``l19_clock_latest`` emits 0 rows strictly
   inside the jumped gap ``(gap_start_epoch, gap_end_epoch)``, and scheduled tasks drain within
   the slot-and-seat-derived bound (``PENDING`` rows at bound -> ``INCONCLUSIVE``; ``FAILED`` or
   duplicate rows -> ``RED``).
"""

from __future__ import annotations

import asyncio
import http.client
import json
import os
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Final, assert_never
from uuid import UUID

import psycopg
import pytest

from horsies import Succeeded, is_ok
from horsies.monitoring import list_schedules

from faults.tier1.app.instance import (
    app,
    fault_echo,
    fault_l18_kill_after_grace,
    fault_l18_kill_at_once,
)
from faults.tier1.harness.db import (
    ensure_external_tables,
    fetch_external_write_summary,
    fetch_runner_heartbeat_timestamps,
    wait_postgres,
)
from faults.tier1.harness.docker_ctl import ChildProcState
from faults.tier1.harness.metrics import WorkerMetricsClient
from faults.tier1.harness.public_api import (
    MonitoringReadError,
    MonitoringReadErrorKind,
    read_task_detail,
    task_attempt_started_epoch,
    wait_task_detail,
)
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import attempt_recorded_by_kind
from faults.tier2.app.l19_scheduler_instance import (
    L19_SCHEDULE_CATCHUP_NAME,
    L19_SCHEDULE_CATCHUP_TASK,
    L19_SCHEDULE_LATEST_NAME,
    L19_SCHEDULE_LATEST_TASK,
)
from faults.tier2.harness.faketime import (
    L19_SCHEDULE_INTERVAL_S,
    REINIT_FAKETIME_MARKER,
    ChildGoneTracker,
    ClockJumpBracket,
    GapWindow,
    GapWindowUnmeasured,
    PostJumpSlotCounts,
    PostJumpSlotsReached,
    PostJumpSlotsTimedOut,
    PostJumpSlotsUnread,
    PostJumpSlotWaitResult,
    RecoveryTotalsScraped,
    RecoveryTotalsScrapeFailed,
    ScheduleSlotAudit,
    analyze_schedule_slots,
    count_post_jump_slots,
    fetch_pg_clock_epoch,
    fetch_pg_postmaster_start_time,
    fetch_schedule_slot_rows,
    gap_window,
    scrape_recovery_totals,
    task_attempt_finished_epoch,
    wait_pg_clock_jump,
    write_faketime_offset,
)
from faults.tier2.harness.verdicts import (
    L19_SCHEDULE_MIN_POST_JUMP_SLOTS,
    L19_SCHEDULE_MIN_PRE_JUMP_RUNS,
    L19ClaimLossObservation,
    L19ClockJumpProof,
    L19DbForwardObservation,
    L19ScheduleSlotObservation,
    decide_l19_claim_loss_verdict,
    decide_l19_db_forward_verdict,
    decide_l19_schedule_slot_verdict,
    derive_l19_clock_forward_bounds,
    derive_l19_schedule_drain_timeout_s,
)
from faults.tier2.tests.conftest import (
    CLEANUP_OPERATIONAL_ERRORS,
    POSTGRES_READY_TIMEOUT_S,
    PRIMARY_UPSTREAM,
    Tier2FaultEnv,
    _write_atomic_marker,
)

FAKETIME_UPSTREAM: Final = 'pg-faketime:5432'
CLIENT_PROXIES: Final[tuple[str, ...]] = (
    'worker-pg',
    'worker-session-pg',
    'reaper-pg',
    'reaper-session-pg',
    'producer-pg',
)
DEFAULT_FAKETIME_DIRECT_DB_URL: Final = (
    'postgresql://horsies:horsies@pg-faketime:5432/horsies_faults'
    '?application_name=fault_faketime_admin'
)

HTTP_OK: Final = 200
HTTP_PROBE_TIMEOUT_S: Final = 2.0
METRICS_SCRAPE_TIMEOUT_S: Final = 2.0
PRE_SCHED_TIMEOUT_S: Final = 45.0
POST_SCHED_TIMEOUT_S: Final = 60.0
SCHED_POLL_S: Final = 0.5
MARKER_TIMEOUT_S: Final = 45.0
BEAT_WAIT_TIMEOUT_S: Final = 45.0
BEAT_POLL_S: Final = 0.1
FAST_POST_BEAT_SETTLE_S: Final = 0.05
FAST_STEP_CHECK_WINDOW_S: Final = 2.2
FAST_STEP_BEAT_WAIT_ALLOWANCE_S: Final = 2.0
FAST_STEP_BEAT_TIMEOUT_S: Final = 5.0
FAST_MAX_JUMP_STEPS: Final = 6
DEFAULT_RECOVERY_WAIT_S: Final = 45.0
PROC_POLL_S: Final = 0.1
LIVEZ_RECOVERY_POLL_INTERVAL_S: Final = 1.0
LIVEZ_STOP_POLL_INTERVAL_S: Final = 2.0
STOP_WAIT_EXTRA_S: Final = 20.0
IMM_FINAL_WAIT_TIMEOUT_S: Final = 30.0
GRACE_FINAL_WAIT_TIMEOUT_S: Final = 45.0
LOAD_FINAL_WAIT_TIMEOUT_S: Final = 30.0
RESULT_GET_WAIT_MS: Final = 5_000
EXPECTED_ISOLATED_LOAD_TASKS: Final = 4
FOLLOWUP_CLOCK_SLACK_S: Final = 5.0
FOLLOWUP_TIMEOUT_S: Final = 30.0
HOLD_TIMEOUT_MIN_S: Final = 240.0
HOLD_TIMEOUT_EXTRA_S: Final = 90.0
READ_RETRY_TIMEOUT_S: Final = 15.0
READ_RETRY_SLEEP_S: Final = 0.25

_OPERATIONAL_ERRORS: Final[tuple[type[BaseException], ...]] = (
    MonitoringReadError,
    TimeoutError,
    psycopg.Error,
    OSError,
    http.client.HTTPException,
    urllib.error.URLError,
    RuntimeError,
    json.JSONDecodeError,
)

L19_CLOCK_DOCUMENTATION: Final[dict[str, tuple[str, ...]]] = {
    'runner_monotonic': (
        'jump_wall_elapsed_s',
    ),
    'postgres_faketime_clock': (
        'pg_jump_observed_s',
        'imm_kill_lower_s',
        'imm_kill_upper_s',
        'grace_kill_lower_s',
        'grace_kill_upper_s',
        'grace_cancel_to_kill_lower_s',
        'grace_cancel_to_kill_upper_s',
        'grace_overlap_gone_minus_att2_start_s',
        'schedule.sent_at',
        'schedule.last_run_at',
        'followup.started_at',
    ),
}


class _PreFaultSetupError(RuntimeError):
    """Raised when L19 setup fails before stepping PostgreSQL's clock."""


@dataclass(frozen=True, slots=True)
class ScheduleRunWaitResult:
    """Closed outcome of polling ``list_schedules`` for L19 pre/post-jump progress."""

    timed_out: bool
    read_succeeded: bool
    latest_run_count: int | None
    catchup_run_count: int | None
    latest_last_run_epoch: float | None
    catchup_last_run_epoch: float | None


def _http_probe_ok(base_url: str, path: str) -> bool:
    url = f'{base_url.rstrip("/")}{path}'
    try:
        with urllib.request.urlopen(url, timeout=HTTP_PROBE_TIMEOUT_S) as resp:
            return int(resp.status) == HTTP_OK
    except (urllib.error.URLError, http.client.HTTPException, OSError, TimeoutError):
        return False


def _empty_slot_audit() -> ScheduleSlotAudit:
    return ScheduleSlotAudit(0, 0, 0, 0, 0, 0, 0, 0, 0, None, None, 0, 0)


async def _read_task_detail_retry(task_id: UUID) -> Any:
    deadline = time.monotonic() + READ_RETRY_TIMEOUT_S
    last_err: BaseException | None = None
    while True:
        try:
            return await read_task_detail(app, task_id)
        except (MonitoringReadError, OSError, TimeoutError) as exc:
            last_err = exc
            if time.monotonic() >= deadline:
                raise last_err
            await asyncio.sleep(READ_RETRY_SLEEP_S)


async def _read_schedule_map() -> dict[str, Any]:
    res = await list_schedules(app)
    if not is_ok(res):
        raise MonitoringReadError(
            MonitoringReadErrorKind.DATABASE_OPERATION_FAILED,
            f'list_schedules failed: {res.err_value}',
        )
    return {item.schedule_name: item for item in res.ok_value}


async def _wait_schedules_runs(
    *,
    min_latest_runs: int,
    min_catchup_runs: int,
    timeout_s: float = PRE_SCHED_TIMEOUT_S,
) -> ScheduleRunWaitResult:
    """Poll public ``list_schedules`` without raising ``TimeoutError`` on stalled schedules."""
    deadline = time.monotonic() + timeout_s
    read_succeeded = False
    latest_runs: int | None = None
    catchup_runs: int | None = None
    latest_epoch: float | None = None
    catchup_epoch: float | None = None
    while True:
        try:
            scheds = await _read_schedule_map()
            read_succeeded = True
            latest = scheds.get(L19_SCHEDULE_LATEST_NAME)
            catchup = scheds.get(L19_SCHEDULE_CATCHUP_NAME)
            if latest is not None:
                latest_runs = int(latest.run_count)
                latest_epoch = (
                    float(latest.last_run_at.timestamp())
                    if latest.last_run_at is not None
                    else None
                )
            if catchup is not None:
                catchup_runs = int(catchup.run_count)
                catchup_epoch = (
                    float(catchup.last_run_at.timestamp())
                    if catchup.last_run_at is not None
                    else None
                )
            counts_ok = (
                latest_runs is not None
                and catchup_runs is not None
                and latest_runs >= min_latest_runs
                and catchup_runs >= min_catchup_runs
            )
            if counts_ok:
                return ScheduleRunWaitResult(
                    timed_out=False,
                    read_succeeded=True,
                    latest_run_count=latest_runs,
                    catchup_run_count=catchup_runs,
                    latest_last_run_epoch=latest_epoch,
                    catchup_last_run_epoch=catchup_epoch,
                )
        except _OPERATIONAL_ERRORS:
            pass
        if time.monotonic() >= deadline:
            return ScheduleRunWaitResult(
                timed_out=True,
                read_succeeded=read_succeeded,
                latest_run_count=latest_runs,
                catchup_run_count=catchup_runs,
                latest_last_run_epoch=latest_epoch,
                catchup_last_run_epoch=catchup_epoch,
            )
        await asyncio.sleep(SCHED_POLL_S)


async def _wait_fresh_runner_beat(
    db_url: str,
    task_id: str,
    *,
    after_count: int,
    timeout_s: float = BEAT_WAIT_TIMEOUT_S,
) -> int:
    """Wait until ``horsies_heartbeats`` records strictly more than ``after_count`` runner beats."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        beats_map = await asyncio.to_thread(
            fetch_runner_heartbeat_timestamps,
            db_url,
            task_ids=(task_id,),
        )
        beats = beats_map.get(task_id, [])
        if len(beats) > after_count:
            return len(beats)
        await asyncio.sleep(BEAT_POLL_S)
    raise TimeoutError(
        f'Task {task_id} did not record runner beat > {after_count} within {timeout_s}s',
    )


async def wait_post_jump_slots(
    db_url: str,
    *,
    post_jump_floor_epoch: float,
    timeout_s: float,
) -> PostJumpSlotWaitResult:
    """Poll both schedules' slot rows until each holds ``L19_SCHEDULE_MIN_POST_JUMP_SLOTS`` rows
    at or after ``post_jump_floor_epoch``, or ``timeout_s`` passes.

    Returns a stopped scheduler as ``PostJumpSlotsTimedOut`` with its counts, never raises on it.
    """
    deadline = time.monotonic() + timeout_s
    last_counts: PostJumpSlotCounts | None = None
    last_error = f'no slot-row read finished within {timeout_s}s'
    while True:
        try:
            latest_rows = await asyncio.to_thread(
                fetch_schedule_slot_rows,
                db_url,
                schedule_name=L19_SCHEDULE_LATEST_NAME,
                task_name=L19_SCHEDULE_LATEST_TASK,
            )
            catchup_rows = await asyncio.to_thread(
                fetch_schedule_slot_rows,
                db_url,
                schedule_name=L19_SCHEDULE_CATCHUP_NAME,
                task_name=L19_SCHEDULE_CATCHUP_TASK,
            )
            last_counts = count_post_jump_slots(
                latest_rows,
                catchup_rows,
                post_jump_floor_epoch=post_jump_floor_epoch,
            )
            if last_counts.reached(L19_SCHEDULE_MIN_POST_JUMP_SLOTS):
                return PostJumpSlotsReached(counts=last_counts)
        except _OPERATIONAL_ERRORS as exc:
            last_error = f'{type(exc).__name__}: {exc}'
        if time.monotonic() >= deadline:
            if last_counts is None:
                return PostJumpSlotsUnread(error=last_error)
            return PostJumpSlotsTimedOut(counts=last_counts)
        await asyncio.sleep(SCHED_POLL_S)


async def _wait_all_scheduled_tasks_completed(
    db_url: str,
    *,
    timeout_s: float,
    post_jump_floor_epoch: float | None,
    gap_start_epoch: float | None,
    gap_end_epoch: float | None,
) -> tuple[tuple[Any, ...], tuple[Any, ...], ScheduleSlotAudit, ScheduleSlotAudit]:
    deadline = time.monotonic() + timeout_s
    while True:
        latest_rows = await asyncio.to_thread(
            fetch_schedule_slot_rows,
            db_url,
            schedule_name=L19_SCHEDULE_LATEST_NAME,
            task_name=L19_SCHEDULE_LATEST_TASK,
        )
        catchup_rows = await asyncio.to_thread(
            fetch_schedule_slot_rows,
            db_url,
            schedule_name=L19_SCHEDULE_CATCHUP_NAME,
            task_name=L19_SCHEDULE_CATCHUP_TASK,
        )
        latest_audit = analyze_schedule_slots(
            latest_rows,
            post_jump_floor_epoch=post_jump_floor_epoch,
            gap_start_epoch=gap_start_epoch,
            gap_end_epoch=gap_end_epoch,
        )
        catchup_audit = analyze_schedule_slots(
            catchup_rows,
            post_jump_floor_epoch=post_jump_floor_epoch,
            gap_start_epoch=gap_start_epoch,
            gap_end_epoch=gap_end_epoch,
        )
        if (
            latest_audit.pending_or_active_rows == 0
            and catchup_audit.pending_or_active_rows == 0
        ) or time.monotonic() >= deadline:
            return latest_rows, catchup_rows, latest_audit, catchup_audit
        await asyncio.sleep(SCHED_POLL_S)


def _count_attempt_external_writes(summary: dict[str, Any], *, attempt: int) -> tuple[int, int]:
    """Return ``(attempt_total_writes, attempt_fenced_committed)`` from ``fetch_external_write_summary``."""
    committed_rows = summary.get('committed', [])
    unfenced_rows = summary.get('unfenced', [])
    fenced_committed = sum(1 for r in committed_rows if int(r.get('attempt', -1)) == attempt)
    unfenced = sum(1 for r in unfenced_rows if int(r.get('attempt', -1)) == attempt)
    return fenced_committed + unfenced, fenced_committed


@pytest.mark.fault_row('L19-claim-loss')
@pytest.mark.fault_row('L19-db-forward')
@pytest.mark.fault_row('L19-schedule-slot')
@pytest.mark.asyncio(loop_scope='session')
async def test_l19_db_clock_forward(tier2_env: Tier2FaultEnv) -> None:
    """L19: libfaketime DB clock forward jump past running_stale_threshold_ms under load."""
    started = time.monotonic()
    timing = tier2_env.timing
    bounds = derive_l19_clock_forward_bounds(timing)
    run_id = tier2_env.new_run_id('l19')
    faketime_db_url = os.environ.get(
        'FAULT_FAKETIME_DIRECT_DB_URL',
        DEFAULT_FAKETIME_DIRECT_DB_URL,
    )
    hold_timeout_s = max(HOLD_TIMEOUT_MIN_S, bounds.grace_kill_upper_s + HOLD_TIMEOUT_EXTRA_S)

    tier2_env.reset_fault_state()
    worker_metrics = WorkerMetricsClient(
        tier2_env.worker_metrics_url,
        timeout_s=METRICS_SCRAPE_TIMEOUT_S,
    )
    reaper_metrics = WorkerMetricsClient(
        tier2_env.reaper_metrics_url,
        timeout_s=METRICS_SCRAPE_TIMEOUT_S,
    )

    setup_failed = False
    setup_error: str | None = None
    jump_error: str | None = None
    claim_loss_error: str | None = None
    db_forward_error: str | None = None
    schedule_slot_error: str | None = None
    cleanup_errors: list[str] = []

    # Shared proof & per-cell observations
    faketime_pg_no_restart = False
    pg_jump_observed_s: float | None = None
    jump_wall_elapsed_s: float | None = None
    step_count = 0
    total_offset_s = 0
    first_jump_pg_before: float | None = None
    first_jump_pg_after: float | None = None
    pg_post_jump_epoch: float | None = None
    gap_window_measured = False
    gap_start_epoch: float | None = None
    gap_end_epoch: float | None = None

    pre_tasks_running_and_beating = False
    pre_all_pids_distinct_running = False
    pre_worker_livez_ok = False
    during_livez_ok_count = 0
    during_livez_total = 0
    post_worker_livez_ok = False
    post_worker_readyz_ok = False

    recovery_metrics_scraped = False
    imm_recovered_failed_crashed = False
    imm_attempt_count = 0
    imm_recorded_by_recovery = False
    grace_attempt2_started = False
    grace_attempt2_completed_exact = False
    grace_attempt_count = 0
    recovery_failed_delta = 0
    recovery_retried_delta = 0

    imm_child_gone_proven = False
    imm_child_running_after_bound = False
    imm_kill_lower_s: float | None = None
    imm_kill_upper_s: float | None = None
    imm_attempt1_external_writes = 0

    grace_cancel_cause_claim_lost = False
    grace_child_gone_proven = False
    grace_child_running_after_bound = False
    grace_kill_lower_s: float | None = None
    grace_kill_upper_s: float | None = None
    grace_cancel_to_kill_lower_s: float | None = None
    grace_cancel_to_kill_upper_s: float | None = None
    grace_overlap_gone_minus_att2_start_s: float | None = None
    grace_attempt1_external_writes = 0
    grace_attempt2_fenced_committed = 0
    all_load_attempt1_children_gone = False
    any_load_child_running_after_bound = False

    worker_alive_zero_restarts = False
    reaper_alive_zero_restarts = False
    scheduler_alive_zero_restarts = False
    followup_task_completed_exact = False
    followup_started_on_jumped_clock = False

    pre_latest_runs = 0
    pre_catchup_runs = 0
    post_latest_runs = 0
    post_catchup_runs = 0
    post_jump_wait_timed_out = False
    latest_last_run_epoch: float | None = None
    catchup_last_run_epoch: float | None = None
    latest_audit = _empty_slot_audit()
    catchup_audit = _empty_slot_audit()
    latest_last_run_advanced_past_jump = False
    catchup_last_run_advanced_past_jump = False
    drain_timeout_s_used: float | None = None

    expected_task_ids: list[str] = []
    gates_to_release: list[str] = [
        'l19_imm_go_attempt_1',
        'l19_grace_go_attempt_1',
        'l19_grace_go_attempt_2',
        'l19_load_1_go_attempt_1',
        'l19_load_2_go_attempt_1',
    ]

    pg_start_state: Any = None
    pg_start_postmaster = ''
    worker_base_state: Any = None
    sched_base_state: Any = None
    reaper_base_state: Any = None
    reaper_started_pre_jump = False
    base_rec_failed = 0
    base_rec_retried = 0
    imm_handle: Any = None
    grace_handle: Any = None
    load1_handle: Any = None
    load2_handle: Any = None
    imm_beat_count = 0
    trackers: dict[str, ChildGoneTracker] = {}

    try:
        # 1-4. Pre-fault setup (failure here affects all three cells -> SETUP_FAILED).
        try:
            for svc in ('scheduler-l19', 'worker', 'reaper', 'pg-faketime'):
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, svc)

            write_faketime_offset(tier2_env.shared_dir, 0)
            _write_atomic_marker(tier2_env.shared_dir / REINIT_FAKETIME_MARKER)

            await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, 'pg-faketime')
            await asyncio.to_thread(
                wait_postgres,
                faketime_db_url,
                timeout_s=POSTGRES_READY_TIMEOUT_S,
            )
            pg_start_state = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-faketime')
            pg_start_postmaster = await asyncio.to_thread(
                fetch_pg_postmaster_start_time,
                faketime_db_url,
            )

            repointed = await asyncio.to_thread(
                tier2_env.repoint_proxies,
                CLIENT_PROXIES,
                upstream=FAKETIME_UPSTREAM,
                enabled=True,
            )
            if not repointed:
                raise _PreFaultSetupError('Failed to repoint client proxies to pg-faketime:5432')
            tier2_env.active_direct_db_url = faketime_db_url

            schema_res = await app.install_schema_async()
            if not is_ok(schema_res):
                raise _PreFaultSetupError(f'install_schema_async on pg-faketime failed: {schema_res}')
            await asyncio.to_thread(ensure_external_tables, faketime_db_url)

            await tier2_env.start_worker_ready()
            worker_base_state = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
            pre_worker_livez_ok = await asyncio.to_thread(
                _http_probe_ok,
                tier2_env.worker_metrics_url,
                '/livez',
            )

            await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, 'scheduler-l19')
            sched_base_state = await asyncio.to_thread(tier2_env.docker.inspect, 'scheduler-l19')

            pre_sched = await _wait_schedules_runs(
                min_latest_runs=L19_SCHEDULE_MIN_PRE_JUMP_RUNS,
                min_catchup_runs=L19_SCHEDULE_MIN_PRE_JUMP_RUNS,
                timeout_s=PRE_SCHED_TIMEOUT_S,
            )
            if not pre_sched.read_succeeded or pre_sched.timed_out:
                raise _PreFaultSetupError(
                    f'Pre-jump schedules did not reach >= {L19_SCHEDULE_MIN_PRE_JUMP_RUNS} runs '
                    f'within {PRE_SCHED_TIMEOUT_S}s: {pre_sched}',
                )
            assert pre_sched.latest_run_count is not None
            assert pre_sched.catchup_run_count is not None
            pre_latest_runs = pre_sched.latest_run_count
            pre_catchup_runs = pre_sched.catchup_run_count

            # Occupy all 4 ISOLATED seats on worker under load.
            imm_sent = await fault_l18_kill_at_once.send_async(
                run_id=run_id,
                case_id='l19_imm',
                hold_timeout_s=hold_timeout_s,
            )
            grace_sent = await fault_l18_kill_after_grace.send_async(
                run_id=run_id,
                case_id='l19_grace',
                hold_timeout_s=hold_timeout_s,
            )
            load1_sent = await fault_l18_kill_at_once.send_async(
                run_id=run_id,
                case_id='l19_load_1',
                hold_timeout_s=hold_timeout_s,
            )
            load2_sent = await fault_l18_kill_at_once.send_async(
                run_id=run_id,
                case_id='l19_load_2',
                hold_timeout_s=hold_timeout_s,
            )
            if not (is_ok(imm_sent) and is_ok(grace_sent) and is_ok(load1_sent) and is_ok(load2_sent)):
                raise _PreFaultSetupError('Failed to enqueue one or more L19 workload tasks')

            imm_handle = imm_sent.ok_value
            grace_handle = grace_sent.ok_value
            load1_handle = load1_sent.ok_value
            load2_handle = load2_sent.ok_value
            for h in (imm_handle, grace_handle, load1_handle, load2_handle):
                expected_task_ids.append(str(h.task_id))

            imm_enter = await tier2_env.wait_marker_async(
                run_id,
                'l19_imm_attempt_1_entered.json',
                timeout_s=MARKER_TIMEOUT_S,
            )
            grace_enter = await tier2_env.wait_marker_async(
                run_id,
                'l19_grace_attempt_1_entered.json',
                timeout_s=MARKER_TIMEOUT_S,
            )
            load1_enter = await tier2_env.wait_marker_async(
                run_id,
                'l19_load_1_attempt_1_entered.json',
                timeout_s=MARKER_TIMEOUT_S,
            )
            load2_enter = await tier2_env.wait_marker_async(
                run_id,
                'l19_load_2_attempt_1_entered.json',
                timeout_s=MARKER_TIMEOUT_S,
            )

            trackers = {
                'imm': ChildGoneTracker(pid=int(imm_enter['pid'])),
                'grace': ChildGoneTracker(pid=int(grace_enter['pid'])),
                'load1': ChildGoneTracker(pid=int(load1_enter['pid'])),
                'load2': ChildGoneTracker(pid=int(load2_enter['pid'])),
            }
            pids = [t.pid for t in trackers.values()]
            all_running = True
            for trk in trackers.values():
                pg_now = await asyncio.to_thread(fetch_pg_clock_epoch, faketime_db_url)
                sample = await asyncio.to_thread(
                    tier2_env.docker.sample_proc_stat,
                    'worker',
                    trk.pid,
                )
                trk.record_sample(sample.state, pg_before=pg_now)
                if sample.state is not ChildProcState.RUNNING:
                    all_running = False
            pre_all_pids_distinct_running = (
                len(set(pids)) == EXPECTED_ISOLATED_LOAD_TASKS and all_running
            )

            imm_beat_count = await _wait_fresh_runner_beat(
                faketime_db_url,
                str(imm_handle.task_id),
                after_count=0,
            )
            await _wait_fresh_runner_beat(
                faketime_db_url,
                str(grace_handle.task_id),
                after_count=0,
            )
            pre_tasks_running_and_beating = True

            reaper_started_pre_jump = timing.name == 'fast'
            if reaper_started_pre_jump:
                await tier2_env.start_reaper_ready()
                reaper_base_state = await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')

            base_scrape = await asyncio.to_thread(
                scrape_recovery_totals,
                worker_metrics,
                reaper_metrics,
                include_reaper=reaper_started_pre_jump,
            )
            if isinstance(base_scrape, RecoveryTotalsScrapeFailed):
                raise _PreFaultSetupError(f'Base recovery metrics scrape failed: {base_scrape.error}')
            base_rec_failed = base_scrape.running_failed
            base_rec_retried = base_scrape.running_retried
        except (_PreFaultSetupError, *_OPERATIONAL_ERRORS) as exc:
            setup_failed = True
            setup_error = f'setup: {type(exc).__name__}: {exc}'

        # 5. Fault injection: step PostgreSQL's wall clock forward via libfaketime past running_stale.
        if not setup_failed:
            tier2_env.mark_fault_injected(
                f'L19 libfaketime DB clock forward (+{bounds.step_jump_s}s > stale={bounds.running_stale_s:g}s)',
            )
            try:
                imm_beat_count = await _wait_fresh_runner_beat(
                    faketime_db_url,
                    str(imm_handle.task_id),
                    after_count=imm_beat_count,
                )
                if timing.name == 'fast':
                    await asyncio.sleep(FAST_POST_BEAT_SETTLE_S)

                first_jump_pg_before = await asyncio.to_thread(fetch_pg_clock_epoch, faketime_db_url)
                total_offset_s = bounds.step_jump_s
                step_count = 1
                write_faketime_offset(tier2_env.shared_dir, total_offset_s)
                reached, pg_after_step, wall_dt = await asyncio.to_thread(
                    wait_pg_clock_jump,
                    faketime_db_url,
                    baseline_pg_epoch=first_jump_pg_before,
                    min_delta_s=bounds.min_proven_jump_s,
                    timeout_s=bounds.max_jump_wall_s,
                )
                first_jump_pg_after = pg_after_step
                pg_jump_observed_s = round(pg_after_step - first_jump_pg_before, 3)
                jump_wall_elapsed_s = wall_dt
                pg_post_jump_epoch = pg_after_step

                if not reached:
                    raise RuntimeError(
                        f'libfaketime clock did not jump >= {bounds.min_proven_jump_s}s '
                        f'(observed={pg_jump_observed_s}s in wall={wall_dt}s)',
                    )

                if not reaper_started_pre_jump:
                    await tier2_env.start_reaper_ready()
                    reaper_base_state = await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')
            except _OPERATIONAL_ERRORS as exc:
                jump_error = f'jump: {type(exc).__name__}: {exc}'

        if not setup_failed and jump_error is None:
            # --- Cell 1: L19-claim-loss (isolated try so errors never drop L19-db-forward/L19-schedule-slot) ---
            try:
                imm_recovered_seen = False
                grace_recovered_seen = False
                att2_started_epoch: float | None = None
                att2_gate_released = False

                async def _poll_children_once() -> None:
                    for trk in trackers.values():
                        if trk.is_gone:
                            continue
                        pg_before = await asyncio.to_thread(fetch_pg_clock_epoch, faketime_db_url)
                        sample = await asyncio.to_thread(
                            tier2_env.docker.sample_proc_stat,
                            'worker',
                            trk.pid,
                        )
                        pg_after: float | None = None
                        if sample.state is ChildProcState.GONE:
                            pg_after = await asyncio.to_thread(fetch_pg_clock_epoch, faketime_db_url)
                        trk.record_sample(sample.state, pg_before=pg_before, pg_after=pg_after)

                rec_wait_deadline = time.monotonic() + (
                    FAST_MAX_JUMP_STEPS * (FAST_STEP_CHECK_WINDOW_S + FAST_STEP_BEAT_WAIT_ALLOWANCE_S)
                    if timing.name == 'fast'
                    else DEFAULT_RECOVERY_WAIT_S
                )
                next_fast_step_mono = time.monotonic() + FAST_STEP_CHECK_WINDOW_S
                last_livez_mono = 0.0

                while time.monotonic() < rec_wait_deadline:
                    await _poll_children_once()
                    if time.monotonic() - last_livez_mono >= LIVEZ_RECOVERY_POLL_INTERVAL_S:
                        last_livez_mono = time.monotonic()
                        during_livez_total += 1
                        if await asyncio.to_thread(_http_probe_ok, tier2_env.worker_metrics_url, '/livez'):
                            during_livez_ok_count += 1

                    imm_detail = await _read_task_detail_retry(imm_handle.task_id)
                    grace_detail = await _read_task_detail_retry(grace_handle.task_id)

                    if (
                        not imm_recovered_seen
                        and imm_detail is not None
                        and imm_detail.task_row.status == 'FAILED'
                    ):
                        imm_recovered_seen = True
                        imm_recovered_failed_crashed = True

                    if not grace_recovered_seen and grace_detail is not None:
                        if len(grace_detail.attempts) >= 2 or grace_detail.task_row.status in (
                            'PENDING',
                            'CLAIMED',
                            'COMPLETED',
                            'FAILED',
                        ):
                            grace_recovered_seen = True

                    if imm_recovered_seen and grace_recovered_seen:
                        break

                    # Only step again on fast if NEITHER task has recovered yet, so pg-faketime
                    # never jumps between a task's recovery timestamp and its child's GONE sample.
                    if (
                        timing.name == 'fast'
                        and not imm_recovered_seen
                        and not grace_recovered_seen
                        and step_count < FAST_MAX_JUMP_STEPS
                        and time.monotonic() >= next_fast_step_mono
                    ):
                        cur_beats_map = await asyncio.to_thread(
                            fetch_runner_heartbeat_timestamps,
                            faketime_db_url,
                            task_ids=(str(imm_handle.task_id),),
                        )
                        cur_beats = cur_beats_map.get(str(imm_handle.task_id), [])
                        await _wait_fresh_runner_beat(
                            faketime_db_url,
                            str(imm_handle.task_id),
                            after_count=len(cur_beats),
                            timeout_s=FAST_STEP_BEAT_TIMEOUT_S,
                        )
                        await asyncio.sleep(FAST_POST_BEAT_SETTLE_S)
                        pg_pre_extra = await asyncio.to_thread(fetch_pg_clock_epoch, faketime_db_url)
                        total_offset_s += bounds.step_jump_s
                        step_count += 1
                        write_faketime_offset(tier2_env.shared_dir, total_offset_s)
                        _, pg_after_extra, _ = await asyncio.to_thread(
                            wait_pg_clock_jump,
                            faketime_db_url,
                            baseline_pg_epoch=pg_pre_extra,
                            min_delta_s=bounds.min_proven_jump_s,
                            timeout_s=bounds.max_jump_wall_s,
                        )
                        pg_post_jump_epoch = pg_after_extra
                        next_fast_step_mono = time.monotonic() + FAST_STEP_CHECK_WINDOW_S

                    await asyncio.sleep(PROC_POLL_S)

                stop_deadline = time.monotonic() + bounds.grace_kill_upper_s + STOP_WAIT_EXTRA_S
                att2_marker_path = tier2_env.marker_path(run_id, 'l19_grace_attempt_2_entered.json')
                while time.monotonic() < stop_deadline:
                    await _poll_children_once()
                    if time.monotonic() - last_livez_mono >= LIVEZ_STOP_POLL_INTERVAL_S:
                        last_livez_mono = time.monotonic()
                        during_livez_total += 1
                        if await asyncio.to_thread(_http_probe_ok, tier2_env.worker_metrics_url, '/livez'):
                            during_livez_ok_count += 1

                    if not grace_attempt2_started and att2_marker_path.exists():
                        att2_payload = json.loads(att2_marker_path.read_text(encoding='utf-8'))
                        if int(att2_payload.get('pid', -1)) != trackers['grace'].pid:
                            grace_attempt2_started = True
                            g_detail = await _read_task_detail_retry(grace_handle.task_id)
                            if g_detail is not None:
                                att2_started_epoch = task_attempt_started_epoch(g_detail, attempt=2)

                    if (
                        grace_attempt2_started
                        and not att2_gate_released
                        and trackers['grace'].is_gone
                    ):
                        tier2_env.write_gate(run_id, 'l19_grace_go_attempt_2')
                        att2_gate_released = True

                    if (
                        all(t.is_gone for t in trackers.values())
                        and grace_attempt2_started
                        and att2_gate_released
                    ):
                        break
                    await asyncio.sleep(PROC_POLL_S)

                if not att2_gate_released:
                    tier2_env.write_gate(run_id, 'l19_grace_go_attempt_2')

                post_scrape = await asyncio.to_thread(
                    scrape_recovery_totals,
                    worker_metrics,
                    reaper_metrics,
                    include_reaper=True,
                )
                if isinstance(post_scrape, RecoveryTotalsScraped):
                    recovery_metrics_scraped = True
                    recovery_failed_delta = max(0, post_scrape.running_failed - base_rec_failed)
                    recovery_retried_delta = max(0, post_scrape.running_retried - base_rec_retried)
                else:
                    recovery_metrics_scraped = False

                imm_final = await wait_task_detail(
                    app,
                    imm_handle.task_id,
                    timeout_s=IMM_FINAL_WAIT_TIMEOUT_S,
                )
                imm_recovered_failed_crashed = (
                    imm_final.task_row.status == 'FAILED'
                    and imm_final.task_row.error_code == 'WORKER_CRASHED'
                )
                imm_attempt_count = len(imm_final.attempts)
                imm_recorded_by_recovery = (
                    imm_attempt_count == 1
                    and attempt_recorded_by_kind(imm_final.attempts[0].phases) == 'recovery'
                )
                imm_recovery_pg_epoch = task_attempt_finished_epoch(imm_final, attempt=1)

                grace_final = await wait_task_detail(
                    app,
                    grace_handle.task_id,
                    timeout_s=GRACE_FINAL_WAIT_TIMEOUT_S,
                )
                grace_attempt_count = len(grace_final.attempts)
                grace_recovery_pg_epoch = task_attempt_finished_epoch(grace_final, attempt=1)
                if att2_started_epoch is None:
                    att2_started_epoch = task_attempt_started_epoch(grace_final, attempt=2)
                if not grace_attempt2_started and grace_attempt_count >= 2:
                    grace_attempt2_started = True
                grace_read = await app.get_result_async(
                    grace_handle.task_id,
                    wait_ms=RESULT_GET_WAIT_MS,
                )
                grace_attempt2_completed_exact = (
                    grace_final.task_row.status == 'COMPLETED'
                    and is_ok(grace_read)
                    and isinstance(grace_read.ok_value, Succeeded)
                    and getattr(grace_read.ok_value.value, 'attempt', None) == 2
                    and getattr(grace_read.ok_value.value, 'fenced_committed', False) is True
                )

                load1_final = await wait_task_detail(
                    app,
                    load1_handle.task_id,
                    timeout_s=LOAD_FINAL_WAIT_TIMEOUT_S,
                )
                load2_final = await wait_task_detail(
                    app,
                    load2_handle.task_id,
                    timeout_s=LOAD_FINAL_WAIT_TIMEOUT_S,
                )
                load1_recovery_pg_epoch = task_attempt_finished_epoch(load1_final, attempt=1)
                load2_recovery_pg_epoch = task_attempt_finished_epoch(load2_final, attempt=1)

                trk_imm = trackers['imm']
                trk_grace = trackers['grace']
                trk_load1 = trackers['load1']
                trk_load2 = trackers['load2']

                imm_child_gone_proven = trk_imm.is_gone
                grace_child_gone_proven = trk_grace.is_gone
                all_load_attempt1_children_gone = all(t.is_gone for t in trackers.values())

                imm_child_running_after_bound = trk_imm.running_after_bound(
                    recovery_pg_epoch=imm_recovery_pg_epoch,
                    kill_upper_s=bounds.immediate_kill_upper_s,
                )
                grace_child_running_after_bound = trk_grace.running_after_bound(
                    recovery_pg_epoch=grace_recovery_pg_epoch,
                    kill_upper_s=bounds.grace_kill_upper_s,
                )
                any_load_child_running_after_bound = (
                    imm_child_running_after_bound
                    or grace_child_running_after_bound
                    or trk_load1.running_after_bound(
                        recovery_pg_epoch=load1_recovery_pg_epoch,
                        kill_upper_s=bounds.immediate_kill_upper_s,
                    )
                    or trk_load2.running_after_bound(
                        recovery_pg_epoch=load2_recovery_pg_epoch,
                        kill_upper_s=bounds.immediate_kill_upper_s,
                    )
                )

                if (
                    imm_child_gone_proven
                    and imm_recovery_pg_epoch is not None
                    and trk_imm.first_gone_pg_before is not None
                    and trk_imm.first_gone_pg_after is not None
                ):
                    imm_kill_lower_s = round(trk_imm.first_gone_pg_before - imm_recovery_pg_epoch, 3)
                    imm_kill_upper_s = round(trk_imm.first_gone_pg_after - imm_recovery_pg_epoch, 3)
                if (
                    grace_child_gone_proven
                    and grace_recovery_pg_epoch is not None
                    and trk_grace.first_gone_pg_before is not None
                    and trk_grace.first_gone_pg_after is not None
                ):
                    grace_kill_lower_s = round(
                        trk_grace.first_gone_pg_before - grace_recovery_pg_epoch,
                        3,
                    )
                    grace_kill_upper_s = round(
                        trk_grace.first_gone_pg_after - grace_recovery_pg_epoch,
                        3,
                    )
                if (
                    grace_child_gone_proven
                    and trk_grace.first_gone_pg_after is not None
                    and att2_started_epoch is not None
                ):
                    grace_overlap_gone_minus_att2_start_s = round(
                        trk_grace.first_gone_pg_after - att2_started_epoch,
                        3,
                    )

                cancel_marker_path = tier2_env.marker_path(
                    run_id,
                    'l19_grace_attempt_1_cancel_seen.json',
                )
                if cancel_marker_path.exists():
                    cancel_data = json.loads(cancel_marker_path.read_text(encoding='utf-8'))
                    grace_cancel_cause_claim_lost = cancel_data.get('cause') == 'CLAIM_LOST'
                    cancel_pg_epoch = cancel_data.get('pg_clock_epoch')
                    if (
                        cancel_pg_epoch is not None
                        and trk_grace.first_gone_pg_before is not None
                        and trk_grace.first_gone_pg_after is not None
                    ):
                        grace_cancel_to_kill_lower_s = round(
                            trk_grace.first_gone_pg_before - float(cancel_pg_epoch),
                            3,
                        )
                        grace_cancel_to_kill_upper_s = round(
                            trk_grace.first_gone_pg_after - float(cancel_pg_epoch),
                            3,
                        )

                imm_ext_summary = await asyncio.to_thread(
                    fetch_external_write_summary,
                    faketime_db_url,
                    str(imm_handle.task_id),
                )
                imm_attempt1_external_writes, _ = _count_attempt_external_writes(
                    imm_ext_summary,
                    attempt=1,
                )

                grace_ext_summary = await asyncio.to_thread(
                    fetch_external_write_summary,
                    faketime_db_url,
                    str(grace_handle.task_id),
                )
                grace_attempt1_external_writes, _ = _count_attempt_external_writes(
                    grace_ext_summary,
                    attempt=1,
                )
                _, grace_attempt2_fenced_committed = _count_attempt_external_writes(
                    grace_ext_summary,
                    attempt=2,
                )
            except _OPERATIONAL_ERRORS as exc:
                claim_loss_error = f'claim-loss: {type(exc).__name__}: {exc}'

            # --- Cell 2: L19-db-forward (isolated try) ---
            try:
                if during_livez_total == 0:
                    during_livez_total += 1
                    if await asyncio.to_thread(_http_probe_ok, tier2_env.worker_metrics_url, '/livez'):
                        during_livez_ok_count += 1

                followup_label = f'{run_id}_post_jump_echo'
                followup_sent = await fault_echo.send_async(label=followup_label)
                if is_ok(followup_sent):
                    followup_handle = followup_sent.ok_value
                    expected_task_ids.append(str(followup_handle.task_id))
                    try:
                        followup_detail = await wait_task_detail(
                            app,
                            followup_handle.task_id,
                            timeout_s=FOLLOWUP_TIMEOUT_S,
                        )
                    except TimeoutError:
                        followup_detail = None
                    if followup_detail is not None:
                        followup_read = await app.get_result_async(
                            followup_handle.task_id,
                            wait_ms=RESULT_GET_WAIT_MS,
                        )
                        followup_task_completed_exact = (
                            followup_detail.task_row.status == 'COMPLETED'
                            and is_ok(followup_read)
                            and isinstance(followup_read.ok_value, Succeeded)
                            and followup_read.ok_value.value == followup_label
                        )
                        f_start = task_attempt_started_epoch(followup_detail, attempt=1)
                        followup_started_on_jumped_clock = (
                            f_start is not None
                            and pg_post_jump_epoch is not None
                            and f_start >= pg_post_jump_epoch - FOLLOWUP_CLOCK_SLACK_S
                        )

                post_worker_livez_ok = await asyncio.to_thread(
                    _http_probe_ok,
                    tier2_env.worker_metrics_url,
                    '/livez',
                )
                post_worker_readyz_ok = await asyncio.to_thread(
                    _http_probe_ok,
                    tier2_env.worker_metrics_url,
                    '/readyz',
                )
            except _OPERATIONAL_ERRORS as exc:
                db_forward_error = f'db-forward: {type(exc).__name__}: {exc}'

            # --- Cell 3: L19-schedule-slot (isolated try; stopped scheduler returns data -> RED) ---
            try:
                post_jump_floor = (
                    pg_post_jump_epoch - L19_SCHEDULE_INTERVAL_S
                    if pg_post_jump_epoch is not None
                    else None
                )
                if first_jump_pg_before is not None and first_jump_pg_after is not None:
                    gap = gap_window(
                        ClockJumpBracket(
                            pre_epoch=first_jump_pg_before,
                            post_epoch=first_jump_pg_after,
                            offset_s=bounds.step_jump_s,
                            interval_s=L19_SCHEDULE_INTERVAL_S,
                        ),
                    )
                else:
                    gap = GapWindowUnmeasured()
                match gap:
                    case GapWindow(start_epoch=gap_start_epoch, end_epoch=gap_end_epoch):
                        gap_window_measured = True
                    case GapWindowUnmeasured():
                        gap_window_measured = False
                    case _:
                        assert_never(gap)

                # The cells run only after the jump recorded pg_post_jump_epoch.
                assert post_jump_floor is not None, 'schedule-slot cell ran without a post-jump clock read'
                # Wait on the decider's own measure (rows at or after the floor), not on run
                # counts: a pre-jump fire after the setup read also increments run_count.
                post_slots = await wait_post_jump_slots(
                    faketime_db_url,
                    post_jump_floor_epoch=post_jump_floor,
                    timeout_s=POST_SCHED_TIMEOUT_S,
                )
                match post_slots:
                    case PostJumpSlotsReached():
                        post_jump_wait_timed_out = False
                    case PostJumpSlotsTimedOut():
                        post_jump_wait_timed_out = True
                    case PostJumpSlotsUnread(error=read_error):
                        schedule_slot_error = (
                            f'schedule-slot: slot rows never read after the jump: {read_error}'
                        )
                    case _:
                        assert_never(post_slots)

                sched_end_state = await asyncio.to_thread(tier2_env.docker.inspect, 'scheduler-l19')
                scheduler_alive_zero_restarts = (
                    sched_end_state.running
                    and sched_base_state is not None
                    and sched_end_state.started_at == sched_base_state.started_at
                    and sched_end_state.restart_count == 0
                )
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, 'scheduler-l19')

                if schedule_slot_error is None:
                    final_scheds = await _read_schedule_map()
                    if L19_SCHEDULE_LATEST_NAME in final_scheds:
                        final_latest = final_scheds[L19_SCHEDULE_LATEST_NAME]
                        post_latest_runs = int(final_latest.run_count)
                        if final_latest.last_run_at is not None:
                            latest_last_run_epoch = float(final_latest.last_run_at.timestamp())
                            latest_last_run_advanced_past_jump = latest_last_run_epoch >= post_jump_floor
                    if L19_SCHEDULE_CATCHUP_NAME in final_scheds:
                        final_catchup = final_scheds[L19_SCHEDULE_CATCHUP_NAME]
                        post_catchup_runs = int(final_catchup.run_count)
                        if final_catchup.last_run_at is not None:
                            catchup_last_run_epoch = float(final_catchup.last_run_at.timestamp())
                            catchup_last_run_advanced_past_jump = catchup_last_run_epoch >= post_jump_floor

                    pre_drain_latest = await asyncio.to_thread(
                        fetch_schedule_slot_rows,
                        faketime_db_url,
                        schedule_name=L19_SCHEDULE_LATEST_NAME,
                        task_name=L19_SCHEDULE_LATEST_TASK,
                    )
                    pre_drain_catchup = await asyncio.to_thread(
                        fetch_schedule_slot_rows,
                        faketime_db_url,
                        schedule_name=L19_SCHEDULE_CATCHUP_NAME,
                        task_name=L19_SCHEDULE_CATCHUP_TASK,
                    )
                    pending_before_drain = (
                        analyze_schedule_slots(pre_drain_latest).pending_or_active_rows
                        + analyze_schedule_slots(pre_drain_catchup).pending_or_active_rows
                    )
                    drain_timeout_s_used = derive_l19_schedule_drain_timeout_s(pending_before_drain)

                    (
                        latest_rows,
                        catchup_rows,
                        latest_audit,
                        catchup_audit,
                    ) = await _wait_all_scheduled_tasks_completed(
                        faketime_db_url,
                        timeout_s=drain_timeout_s_used,
                        post_jump_floor_epoch=post_jump_floor,
                        gap_start_epoch=gap_start_epoch,
                        gap_end_epoch=gap_end_epoch,
                    )
                    for row in (*latest_rows, *catchup_rows):
                        expected_task_ids.append(row.task_id)
            except _OPERATIONAL_ERRORS as exc:
                schedule_slot_error = f'schedule-slot: {type(exc).__name__}: {exc}'

            # --- Shared end-of-row service/postmaster inspect (isolated per service) ---
            try:
                worker_end_state = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
                worker_alive_zero_restarts = (
                    worker_end_state.running
                    and worker_base_state is not None
                    and worker_end_state.started_at == worker_base_state.started_at
                    and worker_end_state.restart_count == 0
                )
            except _OPERATIONAL_ERRORS as exc:
                err_txt = f'inspect worker: {type(exc).__name__}: {exc}'
                claim_loss_error = claim_loss_error or err_txt
                db_forward_error = db_forward_error or err_txt

            try:
                reaper_end_state = await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')
                reaper_alive_zero_restarts = (
                    reaper_end_state.running
                    and reaper_base_state is not None
                    and reaper_end_state.started_at == reaper_base_state.started_at
                    and reaper_end_state.restart_count == 0
                )
            except _OPERATIONAL_ERRORS as exc:
                err_txt = f'inspect reaper: {type(exc).__name__}: {exc}'
                claim_loss_error = claim_loss_error or err_txt
                db_forward_error = db_forward_error or err_txt

            try:
                pg_end_state = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-faketime')
                pg_end_postmaster = await asyncio.to_thread(
                    fetch_pg_postmaster_start_time,
                    faketime_db_url,
                )
                faketime_pg_no_restart = (
                    pg_end_state.running
                    and pg_start_state is not None
                    and pg_end_state.started_at == pg_start_state.started_at
                    and pg_end_state.restart_count == 0
                    and pg_end_postmaster == pg_start_postmaster
                )
            except _OPERATIONAL_ERRORS as exc:
                jump_error = f'inspect pg-faketime: {type(exc).__name__}: {exc}'
    finally:
        for gate in gates_to_release:
            try:
                tier2_env.write_gate(run_id, gate)
            except OSError as exc:
                cleanup_errors.append(f'write gate {gate}: {type(exc).__name__}: {exc}')

    jump_proof = L19ClockJumpProof(
        faketime_pg_no_restart=faketime_pg_no_restart,
        pg_jump_observed_s=pg_jump_observed_s,
        jump_wall_elapsed_s=jump_wall_elapsed_s,
        step_count=step_count,
        total_offset_s=total_offset_s,
    )

    claim_err = setup_error or jump_error or claim_loss_error
    db_err = setup_error or jump_error or db_forward_error
    sched_err = setup_error or jump_error or schedule_slot_error

    claim_loss_obs = L19ClaimLossObservation(
        bounds=bounds,
        jump=jump_proof,
        pre_tasks_running_and_beating=pre_tasks_running_and_beating,
        pre_all_pids_distinct_running=pre_all_pids_distinct_running,
        recovery_metrics_scraped=recovery_metrics_scraped,
        imm_recovered_failed_crashed=imm_recovered_failed_crashed,
        imm_attempt_count=imm_attempt_count,
        imm_recorded_by_recovery=imm_recorded_by_recovery,
        grace_attempt2_started=grace_attempt2_started,
        grace_attempt2_completed_exact=grace_attempt2_completed_exact,
        grace_attempt_count=grace_attempt_count,
        recovery_metric_failed_delta=recovery_failed_delta,
        recovery_metric_retried_delta=recovery_retried_delta,
        imm_child_gone_proven=imm_child_gone_proven,
        imm_child_running_after_bound=imm_child_running_after_bound,
        imm_kill_lower_s=imm_kill_lower_s,
        imm_kill_upper_s=imm_kill_upper_s,
        imm_attempt1_external_writes=imm_attempt1_external_writes,
        grace_cancel_cause_claim_lost=grace_cancel_cause_claim_lost,
        grace_child_gone_proven=grace_child_gone_proven,
        grace_child_running_after_bound=grace_child_running_after_bound,
        grace_kill_lower_s=grace_kill_lower_s,
        grace_kill_upper_s=grace_kill_upper_s,
        grace_cancel_to_kill_lower_s=grace_cancel_to_kill_lower_s,
        grace_cancel_to_kill_upper_s=grace_cancel_to_kill_upper_s,
        grace_overlap_gone_minus_att2_start_s=grace_overlap_gone_minus_att2_start_s,
        grace_attempt1_external_writes=grace_attempt1_external_writes,
        grace_attempt2_fenced_committed=grace_attempt2_fenced_committed,
        all_load_attempt1_children_gone=all_load_attempt1_children_gone,
        any_load_child_running_after_bound=any_load_child_running_after_bound,
        worker_alive_zero_restarts=worker_alive_zero_restarts,
        reaper_alive_zero_restarts=reaper_alive_zero_restarts,
        setup_failed=setup_failed,
        post_fault_error=None if setup_failed else (jump_error or claim_loss_error),
    )
    db_forward_obs = L19DbForwardObservation(
        bounds=bounds,
        jump=jump_proof,
        pre_worker_livez_ok=pre_worker_livez_ok,
        during_worker_livez_all_ok=(during_livez_total > 0 and during_livez_ok_count == during_livez_total),
        during_worker_livez_samples=during_livez_total,
        post_worker_livez_ok=post_worker_livez_ok,
        post_worker_readyz_ok=post_worker_readyz_ok,
        worker_alive_zero_restarts=worker_alive_zero_restarts,
        reaper_alive_zero_restarts=reaper_alive_zero_restarts,
        followup_task_completed_exact=followup_task_completed_exact,
        followup_started_on_jumped_clock=followup_started_on_jumped_clock,
        setup_failed=setup_failed,
        post_fault_error=None if setup_failed else (jump_error or db_forward_error),
    )
    schedule_obs = L19ScheduleSlotObservation(
        bounds=bounds,
        jump=jump_proof,
        pre_latest_runs=pre_latest_runs,
        pre_catchup_runs=pre_catchup_runs,
        post_latest_runs=post_latest_runs,
        post_catchup_runs=post_catchup_runs,
        post_jump_wait_timed_out=post_jump_wait_timed_out,
        latest_last_run_epoch=latest_last_run_epoch,
        catchup_last_run_epoch=catchup_last_run_epoch,
        latest_total_rows=latest_audit.total_rows,
        latest_duplicate_slots=latest_audit.duplicate_slot_timestamps,
        latest_duplicate_ids=latest_audit.duplicate_task_ids,
        latest_mismatched_slot_ids=latest_audit.mismatched_slot_ids,
        latest_failed_or_aborted_rows=latest_audit.failed_or_aborted_rows,
        latest_pending_or_active_rows=latest_audit.pending_or_active_rows,
        latest_post_jump_slots=latest_audit.post_jump_slots,
        latest_missed_gap_slots=latest_audit.missed_gap_slots,
        gap_window_measured=gap_window_measured,
        latest_last_run_advanced_past_jump=latest_last_run_advanced_past_jump,
        catchup_total_rows=catchup_audit.total_rows,
        catchup_duplicate_slots=catchup_audit.duplicate_slot_timestamps,
        catchup_duplicate_ids=catchup_audit.duplicate_task_ids,
        catchup_mismatched_slot_ids=catchup_audit.mismatched_slot_ids,
        catchup_failed_or_aborted_rows=catchup_audit.failed_or_aborted_rows,
        catchup_pending_or_active_rows=catchup_audit.pending_or_active_rows,
        catchup_post_jump_slots=catchup_audit.post_jump_slots,
        catchup_last_run_advanced_past_jump=catchup_last_run_advanced_past_jump,
        scheduler_alive_zero_restarts=scheduler_alive_zero_restarts,
        setup_failed=setup_failed,
        post_fault_error=None if setup_failed else (jump_error or schedule_slot_error),
    )

    dec_claim = decide_l19_claim_loss_verdict(claim_loss_obs)
    dec_db = decide_l19_db_forward_verdict(db_forward_obs)
    dec_sched = decide_l19_schedule_slot_verdict(schedule_obs)

    duration_s = round(time.monotonic() - started, 2)
    shared_metrics: dict[str, Any] = {
        'profile': timing.name,
        'bounds': {
            'running_stale_s': bounds.running_stale_s,
            'step_jump_s': bounds.step_jump_s,
            'detection_bound_s': bounds.detection_bound_s,
            'kill_before_recovery_tolerance_s': bounds.kill_before_recovery_tolerance_s,
            'immediate_kill_upper_s': bounds.immediate_kill_upper_s,
            'grace_kill_upper_s': bounds.grace_kill_upper_s,
            'overlap_upper_s': bounds.overlap_upper_s,
            'grace_cancel_to_kill_lower_s': bounds.grace_cancel_to_kill_lower_s,
            'grace_cancel_to_kill_upper_s': bounds.grace_cancel_to_kill_upper_s,
        },
        'jump': {
            'faketime_pg_no_restart': faketime_pg_no_restart,
            'pg_jump_observed_s': pg_jump_observed_s,
            'jump_wall_elapsed_s': jump_wall_elapsed_s,
            'step_count': step_count,
            'total_offset_s': total_offset_s,
        },
        'clocks': {k: list(v) for k, v in L19_CLOCK_DOCUMENTATION.items()},
        'cleanup_errors': cleanup_errors,
    }

    records = (
        RowRecord(
            row='L19-claim-loss',
            fault='libfaketime DB clock forward past running_stale_threshold_ms under load',
            invariant='Reaper recovers stale rows; owner stops lost bodies within derived bounds on pg-faketime clock; zero attempt-1 external writes',
            clients='Python',
            precondition='Linux Docker host (Docker socket); PostgreSQL 16 with libfaketime (FAKETIME_DONT_FAKE_MONOTONIC=1), 4 ISOLATED seats occupied',
            verdict=dec_claim.verdict,
            calibrated=(timing.name == 'default-bounds'),
            summary=f'{dec_claim.verdict.value} ({dec_claim.reason}): {dec_claim.fault_proof or claim_err or ""}',
            duration_s=duration_s,
            invariants_ok=True,
            fault_proof=dec_claim.fault_proof,
            metrics={
                **shared_metrics,
                'decision_reason': dec_claim.reason,
                'cell_error': claim_err,
                'recovery_metrics_scraped': recovery_metrics_scraped,
                'imm_kill_lower_s': imm_kill_lower_s,
                'imm_kill_upper_s': imm_kill_upper_s,
                'imm_attempt1_external_writes': imm_attempt1_external_writes,
                'grace_kill_lower_s': grace_kill_lower_s,
                'grace_kill_upper_s': grace_kill_upper_s,
                'grace_cancel_to_kill_lower_s': grace_cancel_to_kill_lower_s,
                'grace_cancel_to_kill_upper_s': grace_cancel_to_kill_upper_s,
                'grace_overlap_gone_minus_att2_start_s': grace_overlap_gone_minus_att2_start_s,
                'grace_attempt1_external_writes': grace_attempt1_external_writes,
                'grace_attempt2_fenced_committed': grace_attempt2_fenced_committed,
                'recovery_failed_delta': recovery_failed_delta,
                'recovery_retried_delta': recovery_retried_delta,
            },
        ),
        RowRecord(
            row='L19-db-forward',
            fault='libfaketime DB clock forward jump without PostgreSQL restart',
            invariant='Worker and reaper stay up without false fail-closed and keep serving on the stepped DB clock',
            clients='Python',
            precondition='Linux Docker host (Docker socket); PostgreSQL 16 with libfaketime (FAKETIME_DONT_FAKE_MONOTONIC=1)',
            verdict=dec_db.verdict,
            calibrated=(timing.name == 'default-bounds'),
            summary=f'{dec_db.verdict.value} ({dec_db.reason}): {dec_db.fault_proof or db_err or ""}',
            duration_s=duration_s,
            invariants_ok=True,
            fault_proof=dec_db.fault_proof,
            metrics={
                **shared_metrics,
                'decision_reason': dec_db.reason,
                'cell_error': db_err,
                'during_livez_ok_count': during_livez_ok_count,
                'during_livez_total': during_livez_total,
                'followup_task_completed_exact': followup_task_completed_exact,
                'followup_started_on_jumped_clock': followup_started_on_jumped_clock,
            },
        ),
        RowRecord(
            row='L19-schedule-slot',
            fault='libfaketime DB clock forward jump with active latest-only and catch-up schedules',
            invariant='No schedule slot fires twice across DB clock jump; latest skips jumped gap (0 gap slots); all scheduled tasks complete',
            clients='Python',
            precondition='Linux Docker host (Docker socket); PostgreSQL 16 with libfaketime and scheduler-l19 running two 5 s schedules',
            verdict=dec_sched.verdict,
            calibrated=(timing.name == 'default-bounds'),
            summary=f'{dec_sched.verdict.value} ({dec_sched.reason}): {dec_sched.fault_proof or sched_err or ""}',
            duration_s=duration_s,
            invariants_ok=True,
            fault_proof=dec_sched.fault_proof,
            metrics={
                **shared_metrics,
                'decision_reason': dec_sched.reason,
                'cell_error': sched_err,
                'post_jump_wait_timed_out': post_jump_wait_timed_out,
                'drain_timeout_s_used': drain_timeout_s_used,
                'latest': {
                    'pre_runs': pre_latest_runs,
                    'post_runs': post_latest_runs,
                    'last_run_epoch': latest_last_run_epoch,
                    'total_rows': latest_audit.total_rows,
                    'duplicate_slots': latest_audit.duplicate_slot_timestamps,
                    'duplicate_ids': latest_audit.duplicate_task_ids,
                    'post_jump_slots': latest_audit.post_jump_slots,
                    'missed_gap_slots': latest_audit.missed_gap_slots,
                    'failed_or_aborted_rows': latest_audit.failed_or_aborted_rows,
                    'pending_or_active_rows': latest_audit.pending_or_active_rows,
                },
                'catchup': {
                    'pre_runs': pre_catchup_runs,
                    'post_runs': post_catchup_runs,
                    'last_run_epoch': catchup_last_run_epoch,
                    'total_rows': catchup_audit.total_rows,
                    'duplicate_slots': catchup_audit.duplicate_slot_timestamps,
                    'duplicate_ids': catchup_audit.duplicate_task_ids,
                    'post_jump_slots': catchup_audit.post_jump_slots,
                    'failed_or_aborted_rows': catchup_audit.failed_or_aborted_rows,
                    'pending_or_active_rows': catchup_audit.pending_or_active_rows,
                },
            },
        ),
    )

    try:
        if setup_failed:
            for rec in records:
                tier2_env.reporter.record(rec)
            tier2_env.reporter.flush()
        else:
            await tier2_env.verify_and_record_many(
                records,
                log_prefix='L19',
                expected_task_ids=expected_task_ids,
                extra_violations=cleanup_errors,
            )
    finally:
        # Always stop L19 services, reset faketime offset to +0s, and restore proxies to pg-primary.
        teardown_errs: list[str] = []
        for svc in ('scheduler-l19', 'worker', 'reaper', 'pg-faketime'):
            try:
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, svc)
                st = await asyncio.to_thread(tier2_env.docker.inspect, svc)
                if st.running:
                    teardown_errs.append(f'{svc} remained running after L19 cleanup')
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                teardown_errs.append(f'stop {svc}: {type(exc).__name__}: {exc}')
        try:
            write_faketime_offset(tier2_env.shared_dir, 0)
        except OSError as exc:
            teardown_errs.append(f'reset faketime offset: {type(exc).__name__}: {exc}')
        try:
            restored = await asyncio.to_thread(
                tier2_env.repoint_proxies,
                CLIENT_PROXIES,
                upstream=PRIMARY_UPSTREAM,
                enabled=True,
            )
            if not restored:
                teardown_errs.append('repoint client proxies back to pg-primary:5432 readback mismatch')
        except CLEANUP_OPERATIONAL_ERRORS as exc:
            teardown_errs.append(f'repoint proxies to primary: {type(exc).__name__}: {exc}')
        tier2_env.active_direct_db_url = tier2_env.primary_direct_db_url
        if teardown_errs:
            tier2_env.teardown_errors.extend(teardown_errs)
            err_note = '; '.join(teardown_errs)
            for rec in records:
                rec.summary = f'{rec.summary} | cleanup_errors={err_note}'
                rec.metrics['cleanup_errors'] = [*cleanup_errors, *teardown_errs]
                tier2_env.reporter.record(rec)
            tier2_env.reporter.flush()
            pytest.fail(f'L19 cleanup failed: {err_note}')
