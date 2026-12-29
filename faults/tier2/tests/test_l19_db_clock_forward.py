"""Tier 2 Fault Row L19: ``libfaketime`` DB clock forward jump on the redesigned monotonic liveness clock.

Oracle promise (``time.db-jump`` forward): under the local monotonic liveness clock a database
clock step does NOT falsely kill a live worker; no schedule slot double-fires; invariants hold.

Three row records share one fault injection:
1. ``L19-claim-loss``: four ISOLATED tasks hold on worker gates across a forward DB clock step
   past ``running_stale_threshold_ms``. Live attempts stay open on attempt 1, their child PIDs
   stay alive, no recovery action (claim lease expiry, dead-worker declare/release) increments,
   worker and reaper stay alive with changed beat counters, and after the gates open all four
   tasks complete on attempt 1 with their external fence committed once.
2. ``L19-db-forward``: ``pg-faketime`` steps forward without a restart; worker and reaper stay
   up with HTTP 200 ``/livez`` and ``/readyz``; a follow-up task completes with the exact result
   and its attempt starts on the jumped database clock.
3. ``L19-schedule-slot``: the L19 scheduler fires two 5-second interval schedules across the
   forward step; every fire time and run ID is unique and deterministic, latest-only emits no
   row inside the skipped gap, and all scheduled tasks drain.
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
from typing import Any, Final
from uuid import UUID

import psycopg
import pytest

import perennial
from faults.tier1.app import instance
from faults.tier1.app.instance import app, fault_echo
from faults.tier1.harness.compat_api import Succeeded, is_ok, send_task
from faults.tier1.harness.db import (
    ensure_external_tables,
    fetch_external_write_summary,
    fetch_worker_beat_state,
    set_current_database_idle_timeout,
    wait_postgres,
)
from faults.tier1.harness.docker_ctl import ChildProcState
from faults.tier1.harness.metrics import WorkerMetricsClient
from faults.tier1.harness.public_api import (
    MonitoringReadError,
    read_task_detail,
    task_attempt_started_epoch,
    wait_task_detail,
)
from faults.tier1.harness.report import RowRecord
from faults.tier2.app.instance import (
    L19_SCHEDULE_CATCHUP_NAME,
    L19_SCHEDULE_CATCHUP_TASK,
    L19_SCHEDULE_LATEST_NAME,
    L19_SCHEDULE_LATEST_TASK,
)
from faults.tier2.harness.faketime import (
    L19_SCHEDULE_INTERVAL_S,
    REINIT_FAKETIME_MARKER,
    ClockJumpBracket,
    GapWindow,
    GapWindowUnmeasured,
    PostJumpSlotsReached,
    PostJumpSlotsTimedOut,
    PostJumpSlotsUnread,
    RedesignedRecoveryTotalsScraped,
    RedesignedRecoveryTotalsScrapeFailed,
    ScheduleSlotAudit,
    analyze_schedule_slots,
    count_post_jump_slots,
    fetch_pg_clock_epoch,
    fetch_pg_postmaster_start_time,
    fetch_schedule_slot_rows,
    gap_window,
    scrape_redesigned_recovery_totals,
    wait_pg_clock_jump,
    write_faketime_offset,
)
from faults.tier2.harness.verdicts import (
    L19_SCHEDULE_MIN_POST_JUMP_SLOTS,
    L19_SCHEDULE_MIN_PRE_JUMP_RUNS,
    L19ClockJumpProof,
    L19DbForwardObservation,
    L19RedesignedClaimLossObservation,
    L19ScheduleSlotObservation,
    decide_l19_db_forward_verdict,
    decide_l19_redesigned_claim_loss_verdict,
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
    'postgresql://perennial:perennial@pg-faketime:5432/perennial_faults'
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
PROC_POLL_S: Final = 0.1
LIVEZ_POLL_S: Final = 1.0
HOLD_TIMEOUT_MIN_S: Final = 240.0
HOLD_TIMEOUT_EXTRA_S: Final = 90.0
FOLLOWUP_CLOCK_SLACK_S: Final = 5.0
FOLLOWUP_TIMEOUT_S: Final = 30.0
READ_RETRY_TIMEOUT_S: Final = 15.0
READ_RETRY_SLEEP_S: Final = 0.25
HOLD_EXTRA_S: Final = 2.0
FAST_POST_BEAT_SETTLE_S: Final = 0.05
HOLD_BEAT_WAIT_TIMEOUT_S: Final = 15.0
EXPECTED_LOAD_TASKS: Final = 4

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


@dataclass(frozen=True, slots=True)
class ScheduleRunWaitResult:
    """Closed outcome of polling the two schedule run counts."""

    timed_out: bool
    read_succeeded: bool
    latest_run_count: int | None
    catchup_run_count: int | None
    latest_last_run_epoch: float | None
    catchup_last_run_epoch: float | None


class _PreFaultSetupError(RuntimeError):
    """Raised when L19 setup fails before stepping PostgreSQL's clock."""


def _http_probe_ok(base_url: str, path: str) -> bool:
    url = f'{base_url.rstrip("/")}{path}'
    try:
        with urllib.request.urlopen(url, timeout=HTTP_PROBE_TIMEOUT_S) as resp:
            return int(resp.status) == HTTP_OK
    except (urllib.error.URLError, http.client.HTTPException, OSError, TimeoutError):
        return False


def _empty_slot_audit() -> ScheduleSlotAudit:
    return ScheduleSlotAudit(0, 0, 0, 0, 0, 0, 0, 0, 0, None, None, 0, 0)


async def _read_task_detail_retry(task_id: object) -> Any:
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


async def _read_schedule_summary(db_url: str, schedule_name: str) -> tuple[int, float | None]:
    """Return ``(run_count, last_sent_epoch)`` of one schedule from redesigned task runs."""
    def read() -> tuple[int, float | None]:
        with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT COUNT(*)::int, MAX(perennial.perennial_uuid_time(t.id))
                    FROM perennial.perennial_task_runs t
                    JOIN perennial.perennial_schedule_names sn ON sn.schedule_name_id = t.schedule_name_id
                    WHERE sn.name = %s AND t.origin = 2
                    """,
                    (schedule_name,),
                )
                row = cur.fetchone()
        if row is None:
            return 0, None
        last_epoch = float(row[1].timestamp()) if row[1] is not None else None
        return int(row[0]), last_epoch
    return await asyncio.to_thread(read)


async def _wait_schedules_runs(
    *,
    db_url: str,
    min_latest_runs: int,
    min_catchup_runs: int,
    timeout_s: float = PRE_SCHED_TIMEOUT_S,
) -> ScheduleRunWaitResult:
    deadline = time.monotonic() + timeout_s
    read_succeeded = False
    latest_runs: int | None = None
    catchup_runs: int | None = None
    latest_epoch: float | None = None
    catchup_epoch: float | None = None
    while True:
        try:
            latest_runs, latest_epoch = await _read_schedule_summary(db_url, L19_SCHEDULE_LATEST_NAME)
            catchup_runs, catchup_epoch = await _read_schedule_summary(db_url, L19_SCHEDULE_CATCHUP_NAME)
            read_succeeded = True
            if latest_runs >= min_latest_runs and catchup_runs >= min_catchup_runs:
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
    worker_hostname: str,
    *,
    after_count: int,
    timeout_s: float = BEAT_WAIT_TIMEOUT_S,
) -> int:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        state = await asyncio.to_thread(
            fetch_worker_beat_state,
            db_url,
            hostname=worker_hostname,
        )
        count = int(state['beat_count'])
        if count > after_count:
            return count
        await asyncio.sleep(BEAT_POLL_S)
    raise TimeoutError(
        f'Worker {worker_hostname} did not record beat_count > {after_count} within {timeout_s}s',
    )


async def wait_post_jump_slots(
    db_url: str,
    *,
    post_jump_floor_epoch: float,
    timeout_s: float,
) -> PostJumpSlotsReached | PostJumpSlotsTimedOut | PostJumpSlotsUnread:
    deadline = time.monotonic() + timeout_s
    last_counts = None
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
    committed_rows = summary.get('committed', [])
    unfenced_rows = summary.get('unfenced', [])
    fenced_committed = sum(1 for r in committed_rows if int(r.get('attempt', -1)) == attempt)
    unfenced = sum(1 for r in unfenced_rows if int(r.get('attempt', -1)) == attempt)
    return fenced_committed + unfenced, fenced_committed


def _payload_field(value: object, name: str) -> object:
    if isinstance(value, dict):
        return value.get(name)
    return getattr(value, name, None)


@pytest.mark.fault_row('L19-claim-loss')
@pytest.mark.fault_row('L19-db-forward')
@pytest.mark.fault_row('L19-schedule-slot')
@pytest.mark.asyncio(loop_scope='session')
async def test_l19_db_clock_forward(tier2_env: Tier2FaultEnv) -> None:
    """L19: libfaketime DB clock forward jump on the redesigned monotonic liveness clock."""
    started = time.monotonic()
    timing = tier2_env.timing
    bounds = derive_l19_clock_forward_bounds(timing)
    run_id = tier2_env.new_run_id('l19')
    faketime_db_url = os.environ.get('FAULT_FAKETIME_DIRECT_DB_URL', DEFAULT_FAKETIME_DIRECT_DB_URL)
    hold_timeout_s = max(HOLD_TIMEOUT_MIN_S, timing.running_stale_s + HOLD_TIMEOUT_EXTRA_S)

    tier2_env.reset_fault_state()
    worker_metrics = WorkerMetricsClient(tier2_env.worker_metrics_url, timeout_s=METRICS_SCRAPE_TIMEOUT_S)
    reaper_metrics = WorkerMetricsClient(tier2_env.reaper_metrics_url, timeout_s=METRICS_SCRAPE_TIMEOUT_S)

    setup_failed = False
    setup_error: str | None = None
    jump_error: str | None = None
    claim_loss_error: str | None = None
    db_forward_error: str | None = None
    schedule_slot_error: str | None = None
    cleanup_errors: list[str] = []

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

    pre_tasks_running = False
    pre_pids_distinct = False
    pre_worker_livez_ok = False
    during_livez_ok_count = 0
    during_livez_total = 0
    post_worker_livez_ok = False
    post_worker_readyz_ok = False
    recovery_metrics_scraped = False
    recovery_claim_lease_delta = 0
    recovery_declared_dead_delta = 0
    recovery_claim_released_delta = 0
    all_attempts_open_one_attempt = False
    all_children_running_same_pid = False
    beat_count_advanced = False
    post_attempts_one_for_all = False
    post_tasks_completed_exact = False
    post_external_attempt1_commits = 0

    worker_alive_zero_restarts = False
    reaper_alive_zero_restarts = False
    scheduler_alive_zero_restarts = False
    followup_task_completed_exact = False
    followup_send_answer: str | None = None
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
        'l19_load_1_go_attempt_1',
        'l19_load_2_go_attempt_1',
    ]

    pg_start_state: Any = None
    pg_start_postmaster = ''
    worker_base_state: Any = None
    reaper_base_state: Any = None
    sched_base_state: Any = None
    worker_hostname = ''
    base_beat_count = 0
    base_recovery_failed = 0
    base_recovery_declared = 0
    base_recovery_released = 0
    handles: dict[str, Any] = {}
    trackers: dict[str, tuple[str, int]] = {}
    host_to_service: dict[str, str] = {}
    pre_pid_states: list[str] = []
    pre_pids_by_label: dict[str, int] = {}

    try:
        try:
            for svc in ('scheduler-l19', 'worker', 'reaper', 'pg-faketime'):
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, svc)

            write_faketime_offset(tier2_env.shared_dir, 0)
            _write_atomic_marker(tier2_env.shared_dir / REINIT_FAKETIME_MARKER)

            await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, 'pg-faketime')
            await asyncio.to_thread(wait_postgres, faketime_db_url, timeout_s=POSTGRES_READY_TIMEOUT_S)
            await asyncio.to_thread(set_current_database_idle_timeout, faketime_db_url)
            pg_start_state = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-faketime')
            pg_start_postmaster = await asyncio.to_thread(fetch_pg_postmaster_start_time, faketime_db_url)

            repointed = await asyncio.to_thread(
                tier2_env.repoint_proxies,
                CLIENT_PROXIES,
                upstream=FAKETIME_UPSTREAM,
                enabled=True,
            )
            if not repointed:
                raise _PreFaultSetupError('Failed to repoint client proxies to pg-faketime:5432')
            tier2_env.active_direct_db_url = faketime_db_url
            await asyncio.to_thread(ensure_external_tables, faketime_db_url)

            await tier2_env.start_worker_ready()
            worker_base_state = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
            worker_hostname = worker_base_state.hostname
            pre_worker_livez_ok = await asyncio.to_thread(_http_probe_ok, tier2_env.worker_metrics_url, '/livez')

            await tier2_env.start_reaper_ready()
            reaper_base_state = await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')

            await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, 'scheduler-l19')
            sched_base_state = await asyncio.to_thread(tier2_env.docker.inspect, 'scheduler-l19')
            host_to_service = {
                worker_base_state.hostname: 'worker',
                reaper_base_state.hostname: 'reaper',
                sched_base_state.hostname: 'scheduler-l19',
            }

            pre_sched = await _wait_schedules_runs(
                db_url=faketime_db_url,
                min_latest_runs=L19_SCHEDULE_MIN_PRE_JUMP_RUNS,
                min_catchup_runs=L19_SCHEDULE_MIN_PRE_JUMP_RUNS,
                timeout_s=PRE_SCHED_TIMEOUT_S,
            )
            if not pre_sched.read_succeeded or pre_sched.timed_out:
                raise _PreFaultSetupError(
                    f'Pre-jump schedules did not reach >= {L19_SCHEDULE_MIN_PRE_JUMP_RUNS} runs '
                    f'within {PRE_SCHED_TIMEOUT_S}s: {pre_sched}',
                )
            pre_latest_runs = pre_sched.latest_run_count or 0
            pre_catchup_runs = pre_sched.catchup_run_count or 0

            specs = (
                ('imm', instance.fault_l18_kill_at_once, 'l19_imm'),
                ('grace', instance.fault_l18_kill_after_grace, 'l19_grace'),
                ('load1', instance.fault_l18_kill_at_once, 'l19_load_1'),
                ('load2', instance.fault_l18_kill_at_once, 'l19_load_2'),
            )
            for label, task, case_id in specs:
                sent = await send_task(task, run_id=run_id, case_id=case_id, hold_timeout_s=hold_timeout_s)
                if not is_ok(sent):
                    raise _PreFaultSetupError(f'Failed to enqueue L19 task {case_id}: {sent}')
                handle = sent.ok_value
                handles[label] = handle
                expected_task_ids.append(str(handle.task_id))

            for label, _task, case_id in specs:
                entered = await tier2_env.wait_marker_async(
                    run_id,
                    f'{case_id}_attempt_1_entered.json',
                    timeout_s=MARKER_TIMEOUT_S,
                )
                host = str(entered.get('host', worker_hostname))
                trackers[label] = (host, int(entered['pid']))

            pre_pids_by_label = {str(k): list(v) for k, v in trackers.items()}
            all_running = True
            for host, pid in trackers.values():
                service = host_to_service.get(host)
                if service is None:
                    all_running = False
                    pre_pid_states.append(f'{host}:{pid}:UNKNOWN_HOST')
                    continue
                sample = await asyncio.to_thread(tier2_env.docker.sample_proc_stat, service, pid)
                pre_pid_states.append(f'{host}:{pid}:{sample.state.value}')
                if sample.state is not ChildProcState.RUNNING:
                    all_running = False
            pre_pids_distinct = len(set(trackers.values())) == EXPECTED_LOAD_TASKS and all_running

            base_beat = await asyncio.to_thread(fetch_worker_beat_state, faketime_db_url, hostname=worker_hostname)
            base_beat_count = int(base_beat['beat_count'])
            await _wait_fresh_runner_beat(
                faketime_db_url,
                worker_hostname,
                after_count=base_beat_count,
                timeout_s=BEAT_WAIT_TIMEOUT_S,
            )
            details_pre = [await _read_task_detail_retry(h.ref) for h in handles.values()]
            pre_tasks_running = all(
                d is not None
                and d.task_row.status == 'RUNNING'
                and len(d.attempts) == 1
                for d in details_pre
            )

            base_scrape = await asyncio.to_thread(
                scrape_redesigned_recovery_totals,
                worker_metrics,
                reaper_metrics,
            )
            if isinstance(base_scrape, RedesignedRecoveryTotalsScrapeFailed):
                raise _PreFaultSetupError(f'Base recovery metrics scrape failed: {base_scrape.error}')
            base_recovery_failed = base_scrape.claim_lease_expired
            base_recovery_declared = base_scrape.worker_declared_dead
            base_recovery_released = base_scrape.dead_worker_claim_released
        except (_PreFaultSetupError, *_OPERATIONAL_ERRORS) as exc:
            setup_failed = True
            setup_error = f'setup: {type(exc).__name__}: {exc}'

        if not setup_failed:
            tier2_env.mark_fault_injected(
                f'L19 libfaketime DB clock forward (+{bounds.step_jump_s}s > lost_attempt_end_span={bounds.lost_attempt_end_span_s:g}s)',
            )
            try:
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
            except _OPERATIONAL_ERRORS as exc:
                jump_error = f'jump: {type(exc).__name__}: {exc}'

        if not setup_failed and jump_error is None:
            try:
                hold_s = timing.check_interval_s + timing.runner_heartbeat_s + HOLD_EXTRA_S
                deadline = time.monotonic() + hold_s
                all_ok = True
                workers_pids_ok = True
                while time.monotonic() < deadline:
                    during_livez_total += 1
                    live = await asyncio.to_thread(_http_probe_ok, tier2_env.worker_metrics_url, '/livez')
                    if live:
                        during_livez_ok_count += 1
                    else:
                        all_ok = False
                    for host, pid in trackers.values():
                        service = host_to_service.get(host)
                        if service is None:
                            workers_pids_ok = False
                            continue
                        sample = await asyncio.to_thread(tier2_env.docker.sample_proc_stat, service, pid)
                        if sample.state is not ChildProcState.RUNNING:
                            workers_pids_ok = False
                    await asyncio.sleep(min(PROC_POLL_S, max(0.0, deadline - time.monotonic())))
                all_attempts_open_one_attempt = True
                for handle in handles.values():
                    detail = await _read_task_detail_retry(handle.ref)
                    if (
                        detail is None
                        or detail.task_row.status != 'RUNNING'
                        or len(detail.attempts) != 1
                    ):
                        all_attempts_open_one_attempt = False
                all_children_running_same_pid = workers_pids_ok
                post_beat = await asyncio.to_thread(
                    fetch_worker_beat_state,
                    faketime_db_url,
                    hostname=worker_hostname,
                )
                beat_count_advanced = int(post_beat['beat_count']) > base_beat_count
                post_scrape = await asyncio.to_thread(
                    scrape_redesigned_recovery_totals,
                    worker_metrics,
                    reaper_metrics,
                )
                if isinstance(post_scrape, RedesignedRecoveryTotalsScraped):
                    recovery_metrics_scraped = True
                    recovery_claim_lease_delta = post_scrape.claim_lease_expired - base_recovery_failed
                    recovery_declared_dead_delta = post_scrape.worker_declared_dead - base_recovery_declared
                    recovery_claim_released_delta = post_scrape.dead_worker_claim_released - base_recovery_released
                else:
                    recovery_metrics_scraped = False
                during_livez_all_ok = during_livez_total > 0 and all_ok and during_livez_ok_count == during_livez_total

                for gate in gates_to_release:
                    tier2_env.write_gate(run_id, gate)

                completed_one_attempt = True
                completed_exact = True
                fenced_total = 0
                for label, _task, case_id in specs:
                    handle = handles[label]
                    try:
                        detail = await wait_task_detail(app, handle.ref, timeout_s=60.0)
                    except TimeoutError:
                        detail = None
                    read = await handle.get_async(wait_ms=1_000)
                    if detail is None or detail.task_row.status != 'COMPLETED' or len(detail.attempts) != 1:
                        completed_one_attempt = False
                        completed_exact = False
                        continue
                    if not (is_ok(read) and isinstance(read.ok_value, Succeeded)):
                        completed_exact = False
                    else:
                        value = read.ok_value.value
                        if label == 'grace':
                            if _payload_field(value, 'attempt') != 1 or _payload_field(value, 'fenced_committed') is not True:
                                completed_exact = False
                        elif value != f'l18_immediate_returned:{case_id}:1':
                            completed_exact = False
                    summary = await asyncio.to_thread(fetch_external_write_summary, faketime_db_url, str(handle.task_id))
                    _, fenced_attempt1 = _count_attempt_external_writes(summary, attempt=1)
                    fenced_total += fenced_attempt1
                post_attempts_one_for_all = completed_one_attempt
                post_tasks_completed_exact = completed_exact
                post_external_attempt1_commits = fenced_total
                claim_loss_error = None if all_ok else 'livez probe failed during hold'
            except _OPERATIONAL_ERRORS as exc:
                claim_loss_error = f'claim-loss: {type(exc).__name__}: {exc}'

            try:
                followup_label = f'{run_id}_post_jump_echo'
                followup_sent = await send_task(fault_echo, label=followup_label)
                followup_send_answer = repr(followup_sent)[:500]
                if is_ok(followup_sent):
                    followup_handle = followup_sent.ok_value
                    expected_task_ids.append(str(followup_handle.task_id))
                    try:
                        followup_detail = await wait_task_detail(
                            app,
                            followup_handle.ref,
                            timeout_s=FOLLOWUP_TIMEOUT_S,
                        )
                    except TimeoutError:
                        followup_detail = None
                    if followup_detail is not None:
                        followup_read = await followup_handle.get_async(wait_ms=1_000)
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
                assert post_jump_floor is not None, 'schedule-slot cell ran without a post-jump clock read'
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
                sched_end_state = await asyncio.to_thread(tier2_env.docker.inspect, 'scheduler-l19')
                scheduler_alive_zero_restarts = (
                    sched_end_state.running
                    and sched_base_state is not None
                    and sched_end_state.started_at == sched_base_state.started_at
                    and sched_end_state.restart_count == 0
                )
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, 'scheduler-l19')
                if schedule_slot_error is None:
                    post_latest_runs, latest_last_run_epoch = await _read_schedule_summary(
                        faketime_db_url,
                        L19_SCHEDULE_LATEST_NAME,
                    )
                    post_catchup_runs, catchup_last_run_epoch = await _read_schedule_summary(
                        faketime_db_url,
                        L19_SCHEDULE_CATCHUP_NAME,
                    )
                    if latest_last_run_epoch is not None:
                        latest_last_run_advanced_past_jump = latest_last_run_epoch >= post_jump_floor
                    if catchup_last_run_epoch is not None:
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
                    latest_rows, catchup_rows, latest_audit, catchup_audit = await _wait_all_scheduled_tasks_completed(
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

            try:
                worker_end_state = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
                worker_alive_zero_restarts = (
                    worker_end_state.running
                    and worker_base_state is not None
                    and worker_end_state.started_at == worker_base_state.started_at
                    and worker_end_state.restart_count == 0
                )
            except _OPERATIONAL_ERRORS as exc:
                claim_loss_error = claim_loss_error or f'inspect worker: {type(exc).__name__}: {exc}'
                db_forward_error = db_forward_error or f'inspect worker: {type(exc).__name__}: {exc}'

            try:
                reaper_end_state = await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')
                reaper_alive_zero_restarts = (
                    reaper_end_state.running
                    and reaper_base_state is not None
                    and reaper_end_state.started_at == reaper_base_state.started_at
                    and reaper_end_state.restart_count == 0
                )
            except _OPERATIONAL_ERRORS as exc:
                claim_loss_error = claim_loss_error or f'inspect reaper: {type(exc).__name__}: {exc}'
                db_forward_error = db_forward_error or f'inspect reaper: {type(exc).__name__}: {exc}'

            try:
                pg_end_state = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-faketime')
                pg_end_postmaster = await asyncio.to_thread(fetch_pg_postmaster_start_time, faketime_db_url)
                faketime_pg_no_restart = (
                    pg_end_state.running
                    and pg_start_state is not None
                    and pg_end_state.started_at == pg_start_state.started_at
                    and pg_end_state.restart_count == 0
                    and pg_end_postmaster == pg_start_postmaster
                )
            except _OPERATIONAL_ERRORS as exc:
                jump_error = jump_error or f'inspect pg-faketime: {type(exc).__name__}: {exc}'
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

    claim_obs = L19RedesignedClaimLossObservation(
        bounds=bounds,
        jump=jump_proof,
        pre_tasks_running=pre_tasks_running,
        pre_pids_distinct=pre_pids_distinct,
        recovery_metrics_scraped=recovery_metrics_scraped,
        recovery_claim_lease_expired_delta=recovery_claim_lease_delta,
        recovery_worker_declared_dead_delta=recovery_declared_dead_delta,
        recovery_dead_claim_released_delta=recovery_claim_released_delta,
        all_attempts_open_one_attempt=all_attempts_open_one_attempt,
        all_children_running_same_pid=all_children_running_same_pid,
        livez_all_ok=(during_livez_total > 0 and during_livez_ok_count == during_livez_total),
        beat_count_advanced=beat_count_advanced,
        post_attempts_one_for_all=post_attempts_one_for_all,
        post_tasks_completed_exact=post_tasks_completed_exact,
        post_external_attempt1_commits=post_external_attempt1_commits,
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

    dec_claim = decide_l19_redesigned_claim_loss_verdict(claim_obs)
    dec_db = decide_l19_db_forward_verdict(db_forward_obs)
    dec_sched = decide_l19_schedule_slot_verdict(schedule_obs)
    duration_s = round(time.monotonic() - started, 2)
    shared_metrics: dict[str, Any] = {
        'followup_send_answer': followup_send_answer,
        'profile': timing.name,
        'jump': {
            'faketime_pg_no_restart': faketime_pg_no_restart,
            'pg_jump_observed_s': pg_jump_observed_s,
            'jump_wall_elapsed_s': jump_wall_elapsed_s,
            'step_count': step_count,
            'total_offset_s': total_offset_s,
        },
        'cleanup_errors': cleanup_errors,
    }
    records = (
        RowRecord(
            row='L19-claim-loss',
            fault='libfaketime DB clock forward jump under four busy ISOLATED seats',
            invariant='DB clock step does not falsely kill a live worker or release live claims',
            clients='Python',
            precondition='Linux Docker host; PostgreSQL with libfaketime (FAKETIME_DONT_FAKE_MONOTONIC=1), four ISOLATED seats occupied',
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
                'pre_tasks_running': pre_tasks_running,
                'pre_pids_distinct': pre_pids_distinct,
                'all_attempts_open_one_attempt': all_attempts_open_one_attempt,
                'all_children_running_same_pid': all_children_running_same_pid,
                'post_attempts_one_for_all': post_attempts_one_for_all,
                'post_tasks_completed_exact': post_tasks_completed_exact,
                'post_external_attempt1_commits': post_external_attempt1_commits,
                'pre_pid_states': pre_pid_states,
                'pre_pids_by_label': pre_pids_by_label,
            },
        ),
        RowRecord(
            row='L19-db-forward',
            fault='libfaketime DB clock forward jump without PostgreSQL restart',
            invariant='Worker and reaper stay up without false fail-closed and keep serving on the stepped DB clock',
            clients='Python',
            precondition='Linux Docker host; PostgreSQL with libfaketime (FAKETIME_DONT_FAKE_MONOTONIC=1)',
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
            invariant='No schedule slot double-fires or leaks into the skipped gap; scheduled tasks complete',
            clients='Python',
            precondition='Linux Docker host; PostgreSQL with libfaketime and L19 scheduler running two 5 s schedules',
            verdict=dec_sched.verdict,
            calibrated=(timing.name == 'default-bounds'),
            summary=f'{dec_sched.verdict.value} ({dec_sched.reason}): {dec_sched.fault_proof or sched_err or ""}',
            duration_s=duration_s,
            invariants_ok=True,
            fault_proof=dec_sched.fault_proof,
            metrics={**shared_metrics, 'decision_reason': dec_sched.reason, 'cell_error': sched_err},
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
