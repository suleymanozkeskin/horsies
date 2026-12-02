"""Tier 2 Fault Row L19: ``libfaketime`` DB clock forward jump past ``running_stale_threshold_ms``.

Covers three independent manifest cells with three independent ``RowRecord`` verdicts:
1. ``L19-claim-loss`` (``no-overlapping-attempts/db-clock-forward``):
   Steps PostgreSQL's wall clock (``CLOCK_REALTIME``, leaving ``CLOCK_MONOTONIC`` untouched via
   ``FAKETIME_DONT_FAKE_MONOTONIC=1``) forward past ``running_stale_threshold_ms`` while ``worker``
   is running four ``ISOLATED`` tasks under load (three no-grace ``fault_l18_kill_at_once`` and one
   2 s-grace retryable ``fault_l18_kill_after_grace``). Proves stale recovery fires (public
   ``horsies_recovery_tasks_total`` deltas for ``running_failed`` and ``running_retried``), the
   owner detects ``ClaimLost`` and kills lost children within derived detection/grace/overlap bounds
   (verified with real ``/proc/<pid>/stat`` ``GONE`` sampling, never mapping ``STOPPED_OR_ZOMBIE``
   to ``GONE``), attempt 1 writes nothing to external state, and attempt 2 completes once.
2. ``L19-db-forward`` (``db-clock/db-forward``):
   Proves ``pg-faketime`` stepped forward without restarting, both ``worker`` and ``reaper`` survive
   with 0 restarts and HTTP 200 ``/livez`` + ``/readyz`` (no false fail-closed because worker
   watchdogs use ``CLOCK_MONOTONIC``), and post-jump tasks execute cleanly on the stepped DB clock.
3. ``L19-schedule-slot`` (``schedule-slot-once/clock``):
   Runs ``scheduler-l19`` with both ``l19_clock_latest`` (``catch_up_missed=False``) and
   ``l19_clock_catchup`` (``catch_up_missed=True``) 5-second interval schedules across the forward
   DB clock jump. Proves both fire ``>= 2`` slots before and after the jump, zero duplicate slot
   timestamps or task IDs exist across ``horsies_tasks`` + ``horsies_task_history``, every task ID
   matches ``horsies_schedule_slot_task_id(name, sent_at)``, ``l19_clock_latest`` skips the jumped
   gap without storm-firing, and every scheduled task reaches ``COMPLETED``.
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
from faults.tier1.harness.metrics import WorkerMetricsClient, parse_recovery_tasks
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
    L19_SCHEDULE_INTERVAL_S,
    L19_SCHEDULE_LATEST_NAME,
    L19_SCHEDULE_LATEST_TASK,
)
from faults.tier2.harness.faketime import (
    REINIT_FAKETIME_MARKER,
    ScheduleSlotAudit,
    analyze_schedule_slots,
    fetch_pg_clock_epoch,
    fetch_pg_postmaster_start_time,
    fetch_schedule_slot_rows,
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
SCHED_DRAIN_TIMEOUT_S: Final = 60.0
SCHED_POLL_S: Final = 0.5
MARKER_TIMEOUT_S: Final = 45.0
BEAT_WAIT_TIMEOUT_S: Final = 45.0
BEAT_POLL_S: Final = 0.1
FAST_POST_BEAT_SETTLE_S: Final = 0.05
FAST_STEP_CHECK_WINDOW_S: Final = 2.2
FAST_MAX_JUMP_STEPS: Final = 6
DEFAULT_RECOVERY_WAIT_S: Final = 45.0
PROC_POLL_S: Final = 0.1
STOP_WAIT_EXTRA_S: Final = 20.0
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
_METRICS_SCRAPE_ERRORS: Final[tuple[type[BaseException], ...]] = (
    OSError,
    http.client.HTTPException,
    TimeoutError,
    ValueError,
)

L19_CLOCK_DOCUMENTATION: Final[dict[str, tuple[str, ...]]] = {
    'runner_monotonic': (
        'jump_wall_elapsed_s',
        'imm_kill_after_recovery_s',
        'grace_kill_after_recovery_s',
    ),
    'postgres_faketime_clock': (
        'pg_jump_observed_s',
        'grace_cancel_to_kill_s',
        'grace_overlap_gone_minus_att2_start_s',
        'schedule.sent_at',
        'followup.started_at',
    ),
}


class _PreFaultSetupError(RuntimeError):
    """Raised when L19 setup fails before stepping PostgreSQL's clock."""


@dataclass
class _ChildGoneTracker:
    """Tracks earliest real ``GONE`` sample (never ``STOPPED_OR_ZOMBIE``) for one child PID."""

    pid: int
    first_gone_mono: float | None = None
    first_gone_pg_epoch: float | None = None
    saw_running: bool = False

    def record_sample(
        self,
        state: ChildProcState,
        *,
        sample_mono: float,
        pg_epoch: float | None,
    ) -> None:
        if state is ChildProcState.RUNNING:
            self.saw_running = True
        elif state is ChildProcState.GONE and self.first_gone_mono is None:
            self.first_gone_mono = sample_mono
            self.first_gone_pg_epoch = pg_epoch


def _http_probe_ok(base_url: str, path: str) -> bool:
    url = f'{base_url.rstrip("/")}{path}'
    try:
        with urllib.request.urlopen(url, timeout=HTTP_PROBE_TIMEOUT_S) as resp:
            return int(resp.status) == HTTP_OK
    except (urllib.error.URLError, http.client.HTTPException, OSError, TimeoutError):
        return False


def _scrape_recovery_totals(
    worker_metrics: WorkerMetricsClient,
    reaper_metrics: WorkerMetricsClient,
    *,
    include_reaper: bool,
) -> tuple[int, int]:
    failed = 0
    retried = 0
    clients = (worker_metrics, reaper_metrics) if include_reaper else (worker_metrics,)
    for client in clients:
        try:
            text = client.get_metrics_text()
            failed += parse_recovery_tasks(text, action='running_failed')
            retried += parse_recovery_tasks(text, action='running_retried')
        except _METRICS_SCRAPE_ERRORS:
            pass
    return failed, retried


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
    min_last_run_epoch: float | None = None,
    timeout_s: float = PRE_SCHED_TIMEOUT_S,
) -> tuple[Any, Any]:
    deadline = time.monotonic() + timeout_s
    last_seen: dict[str, Any] = {}
    while time.monotonic() < deadline:
        try:
            scheds = await _read_schedule_map()
            last_seen = scheds
            latest = scheds.get(L19_SCHEDULE_LATEST_NAME)
            catchup = scheds.get(L19_SCHEDULE_CATCHUP_NAME)
            if (
                latest is not None
                and catchup is not None
                and latest.run_count >= min_latest_runs
                and catchup.run_count >= min_catchup_runs
            ):
                if min_last_run_epoch is None or (
                    latest.last_run_at is not None
                    and catchup.last_run_at is not None
                    and latest.last_run_at.timestamp() >= min_last_run_epoch
                    and catchup.last_run_at.timestamp() >= min_last_run_epoch
                ):
                    return latest, catchup
        except _OPERATIONAL_ERRORS:
            pass
        await asyncio.sleep(SCHED_POLL_S)
    raise TimeoutError(
        f'Schedules did not reach latest>={min_latest_runs}, catchup>={min_catchup_runs} '
        f'(min_epoch={min_last_run_epoch}) within {timeout_s}s; last_seen={last_seen}',
    )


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


async def _wait_all_scheduled_tasks_completed(
    db_url: str,
    *,
    timeout_s: float = SCHED_DRAIN_TIMEOUT_S,
) -> tuple[ScheduleSlotAudit, ScheduleSlotAudit]:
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
        latest_audit = analyze_schedule_slots(latest_rows)
        catchup_audit = analyze_schedule_slots(catchup_rows)
        if (
            latest_audit.non_completed_rows == 0
            and catchup_audit.non_completed_rows == 0
        ) or time.monotonic() >= deadline:
            return latest_audit, catchup_audit
        await asyncio.sleep(SCHED_POLL_S)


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
    post_fault_error: str | None = None
    cleanup_errors: list[str] = []

    # Shared proof & per-cell observations
    faketime_pg_no_restart = False
    pg_jump_observed_s: float | None = None
    jump_wall_elapsed_s: float | None = None
    step_count = 0
    total_offset_s = 0
    pg_post_jump_epoch: float | None = None

    pre_tasks_running_and_beating = False
    pre_all_pids_distinct_running = False
    pre_worker_livez_ok = False
    during_livez_ok_count = 0
    during_livez_total = 0
    post_worker_livez_ok = False
    post_worker_readyz_ok = False

    imm_recovered_failed_crashed = False
    imm_attempt_count = 0
    imm_recorded_by_recovery = False
    grace_attempt2_started = False
    grace_attempt2_completed_exact = False
    grace_attempt_count = 0
    recovery_failed_delta = 0
    recovery_retried_delta = 0

    imm_child_gone_proven = False
    imm_kill_after_recovery_s: float | None = None
    imm_attempt1_wrote_finished = False

    grace_cancel_cause_claim_lost = False
    grace_child_gone_proven = False
    grace_kill_after_recovery_s: float | None = None
    grace_cancel_to_kill_s: float | None = None
    grace_overlap_gone_minus_att2_start_s: float | None = None
    grace_attempt1_wrote_finished = False
    grace_attempt1_external_writes = 0
    grace_attempt2_fenced_committed = 0
    all_load_attempt1_children_gone = False

    worker_alive_zero_restarts = False
    reaper_alive_zero_restarts = False
    scheduler_alive_zero_restarts = False
    followup_task_completed_exact = False
    followup_started_on_jumped_clock = False

    pre_latest_runs = 0
    pre_catchup_runs = 0
    post_latest_runs = 0
    post_catchup_runs = 0
    latest_audit = ScheduleSlotAudit(0, 0, 0, 0, 0, 0, 0, None, None, 0)
    catchup_audit = ScheduleSlotAudit(0, 0, 0, 0, 0, 0, 0, None, None, 0)
    latest_last_run_advanced_past_jump = False
    catchup_last_run_advanced_past_jump = False

    expected_task_ids: list[str] = []
    gates_to_release: list[str] = [
        'l19_imm_go_attempt_1',
        'l19_grace_go_attempt_1',
        'l19_grace_go_attempt_2',
        'l19_load_1_go_attempt_1',
        'l19_load_2_go_attempt_1',
    ]

    try:
        try:
            # 1. Stop any active services and boot a fresh pg-faketime with +0s offset.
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

            # 2. Point all client proxies to pg-faketime and install fresh schema + external tables.
            repointed = await asyncio.to_thread(
                tier2_env.repoint_proxies,
                CLIENT_PROXIES,
                upstream=FAKETIME_UPSTREAM,
                enabled=True,
            )
            if not repointed:
                raise _PreFaultSetupError('Failed to repoint client proxies to pg-faketime:5432')
            tier2_env.active_direct_db_url = faketime_db_url

            # Ensure fresh schema on pg-faketime via runner app (connected via producer-pg -> pg-faketime).
            schema_res = await app.install_schema_async()
            if not is_ok(schema_res):
                raise _PreFaultSetupError(f'install_schema_async on pg-faketime failed: {schema_res}')
            await asyncio.to_thread(ensure_external_tables, faketime_db_url)

            # 3. Start worker + scheduler-l19 and verify pre-jump schedules fire >= 2 slots each.
            await tier2_env.start_worker_ready()
            worker_base_state = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
            pre_worker_livez_ok = await asyncio.to_thread(
                _http_probe_ok,
                tier2_env.worker_metrics_url,
                '/livez',
            )

            await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, 'scheduler-l19')
            sched_base_state = await asyncio.to_thread(tier2_env.docker.inspect, 'scheduler-l19')

            pre_latest, pre_catchup = await _wait_schedules_runs(
                min_latest_runs=L19_SCHEDULE_MIN_PRE_JUMP_RUNS,
                min_catchup_runs=L19_SCHEDULE_MIN_PRE_JUMP_RUNS,
                timeout_s=PRE_SCHED_TIMEOUT_S,
            )
            pre_latest_runs = int(pre_latest.run_count)
            pre_catchup_runs = int(pre_catchup.run_count)

            # 4. Occupy all 4 ISOLATED seats on worker under load.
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

            trackers: dict[str, _ChildGoneTracker] = {
                'imm': _ChildGoneTracker(pid=int(imm_enter['pid'])),
                'grace': _ChildGoneTracker(pid=int(grace_enter['pid'])),
                'load1': _ChildGoneTracker(pid=int(load1_enter['pid'])),
                'load2': _ChildGoneTracker(pid=int(load2_enter['pid'])),
            }
            pids = [t.pid for t in trackers.values()]
            all_running = True
            for trk in trackers.values():
                sample = await asyncio.to_thread(
                    tier2_env.docker.sample_proc_stat,
                    'worker',
                    trk.pid,
                )
                trk.record_sample(sample.state, sample_mono=time.monotonic(), pg_epoch=None)
                if sample.state is not ChildProcState.RUNNING:
                    all_running = False
            pre_all_pids_distinct_running = len(set(pids)) == 4 and all_running

            # Wait for initial runner beats on both tracked tasks.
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

            # On fast (I=1s, check_interval=1s), boot reaper BEFORE stepping the clock so its 1s
            # reaper pass fires inside the 1s post-beat gap. On default-bounds (I=30s), start
            # reaper IMMEDIATELY AFTER stepping so its first pass runs at ~2s (28s before worker's
            # next beat).
            reaper_started_pre_jump = timing.name == 'fast'
            if reaper_started_pre_jump:
                await tier2_env.start_reaper_ready()
                reaper_base_state = await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')
            else:
                reaper_base_state = None

            base_rec_failed, base_rec_retried = await asyncio.to_thread(
                _scrape_recovery_totals,
                worker_metrics,
                reaper_metrics,
                include_reaper=reaper_started_pre_jump,
            )
        except _OPERATIONAL_ERRORS as exc:
            raise _PreFaultSetupError(f'{type(exc).__name__}: {exc}') from exc

        # 5. Fault injection: step PostgreSQL's wall clock forward via libfaketime past running_stale.
        tier2_env.mark_fault_injected(
            f'L19 libfaketime DB clock forward (+{bounds.step_jump_s}s > stale={bounds.running_stale_s:g}s)',
        )

        # Synchronize step immediately after a fresh worker runner beat so worker won't beat for ~I s.
        imm_beat_count = await _wait_fresh_runner_beat(
            faketime_db_url,
            str(imm_handle.task_id),
            after_count=imm_beat_count,
        )
        if timing.name == 'fast':
            await asyncio.sleep(FAST_POST_BEAT_SETTLE_S)

        pg_before_first_step = await asyncio.to_thread(fetch_pg_clock_epoch, faketime_db_url)
        total_offset_s = bounds.step_jump_s
        step_count = 1
        write_faketime_offset(tier2_env.shared_dir, total_offset_s)
        reached, pg_after_step, wall_dt = await asyncio.to_thread(
            wait_pg_clock_jump,
            faketime_db_url,
            baseline_pg_epoch=pg_before_first_step,
            min_delta_s=bounds.min_proven_jump_s,
            timeout_s=bounds.max_jump_wall_s,
        )
        pg_jump_observed_s = round(pg_after_step - pg_before_first_step, 3)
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

        # 6. Wait for stale recovery while continuously sampling child /proc/<pid>/stat and /livez.
        imm_recovered_mono: float | None = None
        grace_recovered_mono: float | None = None
        att2_started_epoch: float | None = None
        att2_gate_released = False

        async def _poll_children_once() -> None:
            pg_now = await asyncio.to_thread(fetch_pg_clock_epoch, faketime_db_url)
            now_mono = time.monotonic()
            for trk in trackers.values():
                if trk.first_gone_mono is not None:
                    continue
                sample = await asyncio.to_thread(
                    tier2_env.docker.sample_proc_stat,
                    'worker',
                    trk.pid,
                )
                trk.record_sample(sample.state, sample_mono=now_mono, pg_epoch=pg_now)

        # On fast (I=1s), if worker's 1s beat won the race before reaper's 1s tick, step forward
        # another +step_jump_s right after the next beat (up to FAST_MAX_JUMP_STEPS) until recovery fires.
        rec_wait_deadline = time.monotonic() + (
            FAST_MAX_JUMP_STEPS * (FAST_STEP_CHECK_WINDOW_S + 2.0)
            if timing.name == 'fast'
            else DEFAULT_RECOVERY_WAIT_S
        )
        next_fast_step_mono = time.monotonic() + FAST_STEP_CHECK_WINDOW_S
        last_livez_mono = 0.0

        while time.monotonic() < rec_wait_deadline:
            await _poll_children_once()
            if time.monotonic() - last_livez_mono >= 1.0:
                last_livez_mono = time.monotonic()
                during_livez_total += 1
                if await asyncio.to_thread(_http_probe_ok, tier2_env.worker_metrics_url, '/livez'):
                    during_livez_ok_count += 1

            imm_detail = await _read_task_detail_retry(imm_handle.task_id)
            grace_detail = await _read_task_detail_retry(grace_handle.task_id)

            if (
                imm_recovered_mono is None
                and imm_detail is not None
                and imm_detail.task_row.status == 'FAILED'
            ):
                imm_recovered_mono = time.monotonic()
                imm_recovered_failed_crashed = True

            if grace_recovered_mono is None and grace_detail is not None:
                if len(grace_detail.attempts) >= 2 or grace_detail.task_row.status in (
                    'PENDING',
                    'CLAIMED',
                    'COMPLETED',
                    'FAILED',
                ):
                    grace_recovered_mono = time.monotonic()

            if imm_recovered_mono is not None and grace_recovered_mono is not None:
                break

            if (
                timing.name == 'fast'
                and imm_recovered_mono is None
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
                    timeout_s=5.0,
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

        # 7. Continue polling /proc/<pid>/stat, cancel marker, attempt-2 start, and /livez until
        #    all 4 attempt-1 children are GONE and attempt 2 of grace has started & completed.
        stop_deadline = time.monotonic() + bounds.grace_kill_upper_s + STOP_WAIT_EXTRA_S
        att2_marker_path = tier2_env.marker_path(run_id, 'l19_grace_attempt_2_entered.json')
        while time.monotonic() < stop_deadline:
            await _poll_children_once()
            if time.monotonic() - last_livez_mono >= 2.0:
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
                and trackers['grace'].first_gone_mono is not None
            ):
                tier2_env.write_gate(run_id, 'l19_grace_go_attempt_2')
                att2_gate_released = True

            if (
                all(t.first_gone_mono is not None for t in trackers.values())
                and grace_attempt2_started
                and att2_gate_released
            ):
                break
            await asyncio.sleep(PROC_POLL_S)

        if not att2_gate_released:
            tier2_env.write_gate(run_id, 'l19_grace_go_attempt_2')

        # 8. Collect recovery metrics, task details, cancel markers, and external fenced writes.
        cur_rec_failed, cur_rec_retried = await asyncio.to_thread(
            _scrape_recovery_totals,
            worker_metrics,
            reaper_metrics,
            include_reaper=True,
        )
        recovery_failed_delta = max(0, cur_rec_failed - base_rec_failed)
        recovery_retried_delta = max(0, cur_rec_retried - base_rec_retried)

        imm_final = await wait_task_detail(app, imm_handle.task_id, timeout_s=30.0)
        imm_recovered_failed_crashed = (
            imm_final.task_row.status == 'FAILED'
            and imm_final.task_row.error_code == 'WORKER_CRASHED'
        )
        imm_attempt_count = len(imm_final.attempts)
        imm_recorded_by_recovery = (
            imm_attempt_count == 1
            and attempt_recorded_by_kind(imm_final.attempts[0].phases) == 'recovery'
        )

        grace_final = await wait_task_detail(app, grace_handle.task_id, timeout_s=45.0)
        grace_attempt_count = len(grace_final.attempts)
        if att2_started_epoch is None:
            att2_started_epoch = task_attempt_started_epoch(grace_final, attempt=2)
        if not grace_attempt2_started and grace_attempt_count >= 2:
            grace_attempt2_started = True
        grace_read = await app.get_result_async(grace_handle.task_id, wait_ms=5_000)
        grace_attempt2_completed_exact = (
            grace_final.task_row.status == 'COMPLETED'
            and is_ok(grace_read)
            and isinstance(grace_read.ok_value, Succeeded)
            and getattr(grace_read.ok_value.value, 'attempt', None) == 2
            and getattr(grace_read.ok_value.value, 'fenced_committed', False) is True
        )

        # Wait for load1 & load2 to reach FAILED cleanly too.
        await wait_task_detail(app, load1_handle.task_id, timeout_s=30.0)
        await wait_task_detail(app, load2_handle.task_id, timeout_s=30.0)

        imm_child_gone_proven = trackers['imm'].first_gone_mono is not None
        grace_child_gone_proven = trackers['grace'].first_gone_mono is not None
        all_load_attempt1_children_gone = all(
            t.first_gone_mono is not None for t in trackers.values()
        )
        if imm_child_gone_proven and imm_recovered_mono is not None:
            assert trackers['imm'].first_gone_mono is not None
            imm_kill_after_recovery_s = round(
                max(0.0, trackers['imm'].first_gone_mono - imm_recovered_mono),
                3,
            )
        if grace_child_gone_proven and grace_recovered_mono is not None:
            assert trackers['grace'].first_gone_mono is not None
            grace_kill_after_recovery_s = round(
                max(0.0, trackers['grace'].first_gone_mono - grace_recovered_mono),
                3,
            )
        if (
            grace_child_gone_proven
            and trackers['grace'].first_gone_pg_epoch is not None
            and att2_started_epoch is not None
        ):
            grace_overlap_gone_minus_att2_start_s = round(
                trackers['grace'].first_gone_pg_epoch - att2_started_epoch,
                3,
            )

        imm_attempt1_wrote_finished = tier2_env.marker_path(
            run_id,
            'l19_imm_attempt_1_finished.json',
        ).exists()
        grace_attempt1_wrote_finished = tier2_env.marker_path(
            run_id,
            'l19_grace_attempt_1_finished.json',
        ).exists()

        cancel_marker_path = tier2_env.marker_path(run_id, 'l19_grace_attempt_1_cancel_seen.json')
        if cancel_marker_path.exists():
            cancel_data = json.loads(cancel_marker_path.read_text(encoding='utf-8'))
            grace_cancel_cause_claim_lost = cancel_data.get('cause') == 'CLAIM_LOST'
            cancel_pg_epoch = cancel_data.get('pg_clock_epoch')
            if (
                cancel_pg_epoch is not None
                and trackers['grace'].first_gone_pg_epoch is not None
            ):
                grace_cancel_to_kill_s = round(
                    trackers['grace'].first_gone_pg_epoch - float(cancel_pg_epoch),
                    3,
                )

        ext_summary = await asyncio.to_thread(
            fetch_external_write_summary,
            faketime_db_url,
            str(grace_handle.task_id),
        )
        committed_rows = ext_summary.get('committed', [])
        unfenced_rows = ext_summary.get('unfenced', [])
        grace_attempt1_external_writes = sum(
            1 for r in unfenced_rows if int(r.get('attempt', -1)) == 1
        ) + sum(1 for r in committed_rows if int(r.get('attempt', -1)) == 1)
        grace_attempt2_fenced_committed = sum(
            1 for r in committed_rows if int(r.get('attempt', -1)) == 2
        )

        # 9. Verify worker keeps serving post-jump work on the jumped DB clock.
        followup_label = f'{run_id}_post_jump_echo'
        followup_sent = await fault_echo.send_async(label=followup_label)
        if is_ok(followup_sent):
            followup_handle = followup_sent.ok_value
            expected_task_ids.append(str(followup_handle.task_id))
            followup_detail = await wait_task_detail(
                app,
                followup_handle.task_id,
                timeout_s=FOLLOWUP_TIMEOUT_S,
            )
            followup_read = await app.get_result_async(followup_handle.task_id, wait_ms=5_000)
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

        # 10. Wait for post-jump schedule fires, stop scheduler, drain all scheduled tasks, and audit slots.
        post_jump_floor = (
            pg_post_jump_epoch - L19_SCHEDULE_INTERVAL_S
            if pg_post_jump_epoch is not None
            else None
        )
        post_latest, post_catchup = await _wait_schedules_runs(
            min_latest_runs=pre_latest_runs + L19_SCHEDULE_MIN_POST_JUMP_SLOTS,
            min_catchup_runs=pre_catchup_runs + L19_SCHEDULE_MIN_POST_JUMP_SLOTS,
            min_last_run_epoch=post_jump_floor,
            timeout_s=POST_SCHED_TIMEOUT_S,
        )
        post_latest_runs = int(post_latest.run_count)
        post_catchup_runs = int(post_catchup.run_count)
        latest_last_run_advanced_past_jump = (
            post_latest.last_run_at is not None
            and post_jump_floor is not None
            and post_latest.last_run_at.timestamp() >= post_jump_floor
        )
        catchup_last_run_advanced_past_jump = (
            post_catchup.last_run_at is not None
            and post_jump_floor is not None
            and post_catchup.last_run_at.timestamp() >= post_jump_floor
        )

        sched_end_state = await asyncio.to_thread(tier2_env.docker.inspect, 'scheduler-l19')
        scheduler_alive_zero_restarts = (
            sched_end_state.running
            and sched_end_state.started_at == sched_base_state.started_at
            and sched_end_state.restart_count == 0
        )
        await asyncio.to_thread(tier2_env.docker.ensure_stopped, 'scheduler-l19')

        # Re-read final schedule counts after clean scheduler stop and drain all enqueued scheduled tasks.
        final_scheds = await _read_schedule_map()
        if L19_SCHEDULE_LATEST_NAME in final_scheds:
            post_latest_runs = int(final_scheds[L19_SCHEDULE_LATEST_NAME].run_count)
        if L19_SCHEDULE_CATCHUP_NAME in final_scheds:
            post_catchup_runs = int(final_scheds[L19_SCHEDULE_CATCHUP_NAME].run_count)

        await _wait_all_scheduled_tasks_completed(faketime_db_url, timeout_s=SCHED_DRAIN_TIMEOUT_S)
        latest_rows = await asyncio.to_thread(
            fetch_schedule_slot_rows,
            faketime_db_url,
            schedule_name=L19_SCHEDULE_LATEST_NAME,
            task_name=L19_SCHEDULE_LATEST_TASK,
        )
        catchup_rows = await asyncio.to_thread(
            fetch_schedule_slot_rows,
            faketime_db_url,
            schedule_name=L19_SCHEDULE_CATCHUP_NAME,
            task_name=L19_SCHEDULE_CATCHUP_TASK,
        )
        latest_audit = analyze_schedule_slots(latest_rows, post_jump_floor_epoch=post_jump_floor)
        catchup_audit = analyze_schedule_slots(catchup_rows, post_jump_floor_epoch=post_jump_floor)
        for row in (*latest_rows, *catchup_rows):
            expected_task_ids.append(row.task_id)

        # 11. Final health & no-restart verification on worker, reaper, and pg-faketime.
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
        worker_end_state = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
        worker_alive_zero_restarts = (
            worker_end_state.running
            and worker_end_state.started_at == worker_base_state.started_at
            and worker_end_state.restart_count == 0
        )
        reaper_end_state = await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')
        reaper_alive_zero_restarts = (
            reaper_end_state.running
            and reaper_base_state is not None
            and reaper_end_state.started_at == reaper_base_state.started_at
            and reaper_end_state.restart_count == 0
        )
        pg_end_state = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-faketime')
        pg_end_postmaster = await asyncio.to_thread(
            fetch_pg_postmaster_start_time,
            faketime_db_url,
        )
        faketime_pg_no_restart = (
            pg_end_state.running
            and pg_end_state.started_at == pg_start_state.started_at
            and pg_end_state.restart_count == 0
            and pg_end_postmaster == pg_start_postmaster
        )
    except _PreFaultSetupError as exc:
        setup_failed = True
        post_fault_error = f'setup: {exc}'
    except _OPERATIONAL_ERRORS as exc:
        post_fault_error = f'{type(exc).__name__}: {exc}'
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

    claim_loss_obs = L19ClaimLossObservation(
        bounds=bounds,
        jump=jump_proof,
        pre_tasks_running_and_beating=pre_tasks_running_and_beating,
        pre_all_pids_distinct_running=pre_all_pids_distinct_running,
        imm_recovered_failed_crashed=imm_recovered_failed_crashed,
        imm_attempt_count=imm_attempt_count,
        imm_recorded_by_recovery=imm_recorded_by_recovery,
        grace_attempt2_started=grace_attempt2_started,
        grace_attempt2_completed_exact=grace_attempt2_completed_exact,
        grace_attempt_count=grace_attempt_count,
        recovery_metric_failed_delta=recovery_failed_delta,
        recovery_metric_retried_delta=recovery_retried_delta,
        imm_child_gone_proven=imm_child_gone_proven,
        imm_kill_after_recovery_s=imm_kill_after_recovery_s,
        imm_attempt1_wrote_finished=imm_attempt1_wrote_finished,
        grace_cancel_cause_claim_lost=grace_cancel_cause_claim_lost,
        grace_child_gone_proven=grace_child_gone_proven,
        grace_kill_after_recovery_s=grace_kill_after_recovery_s,
        grace_cancel_to_kill_s=grace_cancel_to_kill_s,
        grace_overlap_gone_minus_att2_start_s=grace_overlap_gone_minus_att2_start_s,
        grace_attempt1_wrote_finished=grace_attempt1_wrote_finished,
        grace_attempt1_external_writes=grace_attempt1_external_writes,
        grace_attempt2_fenced_committed=grace_attempt2_fenced_committed,
        all_load_attempt1_children_gone=all_load_attempt1_children_gone,
        worker_alive_zero_restarts=worker_alive_zero_restarts,
        reaper_alive_zero_restarts=reaper_alive_zero_restarts,
        setup_failed=setup_failed,
        post_fault_error=post_fault_error,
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
        post_fault_error=post_fault_error,
    )
    schedule_obs = L19ScheduleSlotObservation(
        bounds=bounds,
        jump=jump_proof,
        pre_latest_runs=pre_latest_runs,
        pre_catchup_runs=pre_catchup_runs,
        post_latest_runs=post_latest_runs,
        post_catchup_runs=post_catchup_runs,
        latest_total_rows=latest_audit.total_rows,
        latest_duplicate_slots=latest_audit.duplicate_slot_timestamps,
        latest_duplicate_ids=latest_audit.duplicate_task_ids,
        latest_mismatched_slot_ids=latest_audit.mismatched_slot_ids,
        latest_non_completed_rows=latest_audit.non_completed_rows,
        latest_post_jump_slots=latest_audit.post_jump_slots,
        latest_last_run_advanced_past_jump=latest_last_run_advanced_past_jump,
        catchup_total_rows=catchup_audit.total_rows,
        catchup_duplicate_slots=catchup_audit.duplicate_slot_timestamps,
        catchup_duplicate_ids=catchup_audit.duplicate_task_ids,
        catchup_mismatched_slot_ids=catchup_audit.mismatched_slot_ids,
        catchup_non_completed_rows=catchup_audit.non_completed_rows,
        catchup_post_jump_slots=catchup_audit.post_jump_slots,
        catchup_last_run_advanced_past_jump=catchup_last_run_advanced_past_jump,
        scheduler_alive_zero_restarts=scheduler_alive_zero_restarts,
        setup_failed=setup_failed,
        post_fault_error=post_fault_error,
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
            invariant='Reaper recovers stale rows; owner stops lost bodies within derived bounds; zero attempt-1 writes',
            clients='Python',
            precondition='PostgreSQL 16 with libfaketime (FAKETIME_DONT_FAKE_MONOTONIC=1), 4 ISOLATED seats occupied',
            verdict=dec_claim.verdict,
            calibrated=(timing.name == 'default-bounds'),
            summary=f'{dec_claim.verdict.value} ({dec_claim.reason}): {dec_claim.fault_proof or post_fault_error or ""}',
            duration_s=duration_s,
            invariants_ok=True,
            fault_proof=dec_claim.fault_proof,
            metrics={
                **shared_metrics,
                'decision_reason': dec_claim.reason,
                'imm_kill_after_recovery_s': imm_kill_after_recovery_s,
                'grace_kill_after_recovery_s': grace_kill_after_recovery_s,
                'grace_cancel_to_kill_s': grace_cancel_to_kill_s,
                'grace_overlap_gone_minus_att2_start_s': grace_overlap_gone_minus_att2_start_s,
                'recovery_failed_delta': recovery_failed_delta,
                'recovery_retried_delta': recovery_retried_delta,
            },
        ),
        RowRecord(
            row='L19-db-forward',
            fault='libfaketime DB clock forward jump without PostgreSQL restart',
            invariant='Worker and reaper stay up without false fail-closed and keep serving on the stepped DB clock',
            clients='Python',
            precondition='PostgreSQL 16 with libfaketime (FAKETIME_DONT_FAKE_MONOTONIC=1)',
            verdict=dec_db.verdict,
            calibrated=(timing.name == 'default-bounds'),
            summary=f'{dec_db.verdict.value} ({dec_db.reason}): {dec_db.fault_proof or post_fault_error or ""}',
            duration_s=duration_s,
            invariants_ok=True,
            fault_proof=dec_db.fault_proof,
            metrics={
                **shared_metrics,
                'decision_reason': dec_db.reason,
                'during_livez_ok_count': during_livez_ok_count,
                'during_livez_total': during_livez_total,
                'followup_task_completed_exact': followup_task_completed_exact,
                'followup_started_on_jumped_clock': followup_started_on_jumped_clock,
            },
        ),
        RowRecord(
            row='L19-schedule-slot',
            fault='libfaketime DB clock forward jump with active latest-only and catch-up schedules',
            invariant='No schedule slot fires twice across DB clock jump; latest skips backlog; all scheduled tasks complete',
            clients='Python',
            precondition='PostgreSQL 16 with libfaketime and scheduler-l19 running two 5 s schedules',
            verdict=dec_sched.verdict,
            calibrated=(timing.name == 'default-bounds'),
            summary=f'{dec_sched.verdict.value} ({dec_sched.reason}): {dec_sched.fault_proof or post_fault_error or ""}',
            duration_s=duration_s,
            invariants_ok=True,
            fault_proof=dec_sched.fault_proof,
            metrics={
                **shared_metrics,
                'decision_reason': dec_sched.reason,
                'latest': {
                    'pre_runs': pre_latest_runs,
                    'post_runs': post_latest_runs,
                    'total_rows': latest_audit.total_rows,
                    'duplicate_slots': latest_audit.duplicate_slot_timestamps,
                    'duplicate_ids': latest_audit.duplicate_task_ids,
                    'post_jump_slots': latest_audit.post_jump_slots,
                },
                'catchup': {
                    'pre_runs': pre_catchup_runs,
                    'post_runs': post_catchup_runs,
                    'total_rows': catchup_audit.total_rows,
                    'duplicate_slots': catchup_audit.duplicate_slot_timestamps,
                    'duplicate_ids': catchup_audit.duplicate_task_ids,
                    'post_jump_slots': catchup_audit.post_jump_slots,
                },
            },
        ),
    )

    try:
        if setup_failed:
            for rec in records:
                tier2_env.reporter.record(rec)
            pytest.fail(f'L19 SETUP_FAILED: {post_fault_error}')

        await tier2_env.verify_and_record_many(
            records,
            log_prefix='L19',
            expected_task_ids=expected_task_ids,
            extra_violations=cleanup_errors,
        )
        if post_fault_error is not None:
            pytest.fail(f'L19 INCONCLUSIVE: {post_fault_error}')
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
