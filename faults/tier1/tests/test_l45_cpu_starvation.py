"""Fault Row L45: Worker container CPU quota starvation with CPU-bound ISOLATED children.

Covers cell ``beats-independent-of-task-code/cpu-starve``:
- Applies a strict Linux CFS CPU quota to the ``worker`` container via Docker
  Engine ``POST /containers/{id}/update`` (25 ms per 100 ms = 0.25 vCPU shared
  across the worker parent and all 4 CPU-bound ``ISOLATED`` children, a 16x
  CPU oversubscription).
- Proves throttling externally via BOTH ``HostConfig.CpuQuota`` AND Linux cgroup
  ``cpu.stat`` deltas measured strictly across the 4-way concurrent burn window
  (from when all 4 ``_started.json`` markers land until the first
  ``_finished.json`` marker lands), gated on named ratio floors
  (``MIN_THROTTLED_PERIOD_RATIO`` and ``MIN_THROTTLED_WALL_SHARE``).
- Proves CPU contention on the children via ``sum(cpu_time_s / wall_time_s)``
  against ``(CPU_QUOTA_US / CPU_PERIOD_US) + CPU_QUOTA_RATIO_SLACK`` (where each
  child's ``cpu_time_s`` comes from ``time.process_time()``, counting strictly
  per-process CPU time).
- Burns for longer than the fail-closed window ``W`` (``derive_l45_burn_s``), so
  a false fail-closed would show.
- Verifies zero false fail-closed exits, zero ``WORKER_CRASHED`` retries,
  100% single-attempt completion, follow-up task health, and records runner
  heartbeat coverage (nominal beat count as a reference, not a bound; head gap
  from attempt start to first beat; inter-beat gaps; tail gap from last beat
  to attempt finish, which includes the finalize; the parent's CPU share;
  and margin ``W - max_gap_s``). ``RED`` at ``max_gap_s >= W``; returns ``AMBER`` with
  ``website/src/content/docs/workers/heartbeats-recovery.md#rule-thresholds-hold-the-heartbeats`` if
  ``max_gap_s >= AMBER_GAP_WINDOW_SHARE * W``).

Heartbeat sampling notes:
- The redesigned worker writes one monotonic ``beat_count`` and ``alive_at`` in
  ``perennial.perennial_workers`` per runner beat. The harness samples that row over
  the burn window and maps each observed ``alive_at`` (PostgreSQL server clock)
  to the task attempt windows.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import time
from typing import Any, Final
from uuid import UUID

import perennial

import psycopg
import pytest

from faults.tier1.harness.compat_api import is_ok, send_task

from faults.tier1.app import instance
from faults.tier1.app.instance import fault_echo, fault_l45_cpu_burn
from faults.tier1.harness.db import fetch_worker_beat_state
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import read_task_detail, wait_tasks_detail
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import (
    L45_BURN_PAST_W_MARGIN_S,
    L45Observation,
    compute_beat_lateness_stats,
    decide_l45_verdict,
    derive_l45_burn_s,
)
from faults.tier1.tests.conftest import FaultEnv

logger = logging.getLogger(__name__)

CPU_PERIOD_US: Final = 100_000
CPU_QUOTA_US: Final = 25_000  # 0.25 vCPU shared by parent + 4 CPU-burning children
CPU_QUOTA_RATIO: Final = CPU_QUOTA_US / CPU_PERIOD_US
CPU_QUOTA_RATIO_SLACK: Final = 0.15
MAX_CHILDREN_CPU_RATIO_SUM: Final = CPU_QUOTA_RATIO + CPU_QUOTA_RATIO_SLACK
MIN_CHILD_CPU_RATIO: Final = 0.01

MIN_THROTTLED_PERIOD_RATIO: Final = 0.5
MIN_THROTTLED_WALL_SHARE: Final = 0.5

CONCURRENT_CPU_TASKS: Final = 4
AMBER_GAP_WINDOW_SHARE: Final = 0.5
COMPLETION_MARGIN_S: Final = 60.0
FOLLOWUP_TIMEOUT_S: Final = 30.0
STARTED_MARKERS_TIMEOUT_S: Final = 30.0
BURN_GATE_TIMEOUT_S: Final = 60.0
BURN_WINDOW_POLL_S: Final = 0.2

HARNESS_OPERATIONAL_ERRORS: Final[tuple[type[BaseException], ...]] = (
    TimeoutError,
    RuntimeError,
    OSError,
    psycopg.Error,
)


class L45CleanupError(RuntimeError):
    """Raised after verdict recording when restoring worker CPU quota to unlimited fails."""


@pytest.mark.fault_row('L45')
@pytest.mark.asyncio(loop_scope='session')
async def test_l45_cpu_starvation(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    run_id = fault_env.new_run_id('l45')

    burn_s = derive_l45_burn_s(
        runner_heartbeat_s=fault_env.timing.runner_heartbeat_s,
        fail_closed_window_s=fault_env.timing.fail_closed_window_s,
    )
    nominal_beats = math.floor(burn_s / fault_env.timing.runner_heartbeat_s)
    case_ids = [f'cpu_{i}' for i in range(CONCURRENT_CPU_TASKS)]
    tracked_ids: list[str] = []
    task_ids: list[Any] = []

    fault_label = (
        f'Worker container CPU quota ({CPU_QUOTA_US}/{CPU_PERIOD_US}us = '
        f'{CPU_QUOTA_RATIO:g} vCPU) with {CONCURRENT_CPU_TASKS} CPU-bound ISOLATED children'
    )
    invariant = (
        'Runner heartbeats stay independent of CPU-bound ISOLATED task code: '
        'no false fail-closed below W, full head/tail/inter-beat coverage, '
        'and beat margin (W - max_gap_s) recorded'
    )
    precondition = (
        f'Linux runner with cgroup v2/v1 CPU quota support; fail_stale_running=True; '
        f'profile={fault_env.timing.name} (W={fault_env.timing.fail_closed_window_s:g}s, '
        f'beat_interval={fault_env.timing.runner_heartbeat_s:g}s)'
    )

    cleanup_errors: list[str] = []
    setup_error: str | None = None
    start_markers_timed_out = False
    completion_timed_out = False
    quota_applied_proven = False
    applied_period = 0
    applied_quota_val = 0
    nr_periods_delta = 0
    nr_throttled_delta = 0
    throttled_usec_delta = 0
    burn_window_s = 0.0
    details: list[Any] = []
    worker_started_at = ''
    worker_hostname = ''
    worker_running_after = False
    reaper_running_after = False
    followup_succeeded = False
    quota_updated = False
    body_raised = False
    beat_samples: list[tuple[int, float]] = []
    sampler_task: asyncio.Task[None] | None = None
    sampler_stop = asyncio.Event()

    async def _sample_worker_beats(hostname: str) -> None:
        last_count = -1
        while not sampler_stop.is_set():
            try:
                state = await asyncio.to_thread(
                    fetch_worker_beat_state,
                    fault_env.direct_db_url,
                    hostname=hostname,
                )
            except (psycopg.Error, OSError):
                await asyncio.sleep(BURN_WINDOW_POLL_S)
                continue
            count = int(state.get('beat_count') or 0)
            alive_at = state.get('alive_at_epoch')
            if count != last_count and isinstance(alive_at, (int, float)):
                last_count = count
                beat_samples.append((count, float(alive_at)))
            await asyncio.sleep(0.1)

    try:
        # Start only worker before sending the 4 CPU tasks so worker claims all 4
        # (reaper cannot steal tasks onto an unthrottled container).
        await fault_env.start_worker_ready()
        worker_init = fault_env.docker.inspect('worker')
        worker_started_at = worker_init.started_at
        worker_hostname = worker_init.hostname
        sampler_task = asyncio.create_task(_sample_worker_beats(worker_hostname))

        for cid in case_ids:
            sent = await send_task(fault_l45_cpu_burn, 
                run_id=run_id,
                case_id=cid,
                burn_s=burn_s,
                burn_gate_timeout_s=BURN_GATE_TIMEOUT_S,
            )
            if not is_ok(sent):
                raise RuntimeError(f'fault_l45_cpu_burn.send_async({cid}) failed: {sent}')
            tid = sent.ok_value.task_id
            task_ids.append(tid)
            tracked_ids.append(str(tid))

        try:
            await asyncio.to_thread(
                fault_env.wait_all_markers,
                run_id,
                [f'{cid}_started.json' for cid in case_ids],
                timeout_s=STARTED_MARKERS_TIMEOUT_S,
            )
        except TimeoutError:
            start_markers_timed_out = True

        # Start reaper now that all 4 tasks are already RUNNING on worker (and waiting on burn_go)
        # so an unthrottled peer reaper watches for staleness without stealing tasks.
        await fault_env.start_reaper_ready()

        applied_quota = fault_env.docker.update_cpu_quota(
            'worker',
            cpu_period=CPU_PERIOD_US,
            cpu_quota=CPU_QUOTA_US,
        )
        quota_updated = True
        applied_period = applied_quota.cpu_period
        applied_quota_val = applied_quota.cpu_quota
        quota_applied_proven = (
            applied_period == CPU_PERIOD_US and applied_quota_val == CPU_QUOTA_US
        )
        fault_env.mark_fault_injected(
            f'L45 worker CPU quota {CPU_QUOTA_US}/{CPU_PERIOD_US} us '
            f'with {CONCURRENT_CPU_TASKS} CPU-bound ISOLATED tasks',
        )

        if not start_markers_timed_out:
            # Measure cgroup throttling strictly across the concurrent 4-way burn window:
            # release burn_go after applying the quota and sample until the first _finished.json lands.
            stat_burn_start = fault_env.docker.read_cgroup_cpu_stat('worker')
            t_burn_start = time.monotonic()
            fault_env.write_gate(run_id, 'burn_go')
            first_finish_deadline = t_burn_start + burn_s + COMPLETION_MARGIN_S
            while time.monotonic() < first_finish_deadline:
                if any(
                    fault_env.read_marker_if_exists(run_id, f'{cid}_finished.json') is not None
                    for cid in case_ids
                ):
                    break
                if not fault_env.docker.inspect('worker').running:
                    break
                await asyncio.sleep(BURN_WINDOW_POLL_S)
            stat_burn_end = fault_env.docker.read_cgroup_cpu_stat('worker')
            burn_window_s = round(max(0.0, time.monotonic() - t_burn_start), 3)
            nr_periods_delta = max(0, stat_burn_end.nr_periods - stat_burn_start.nr_periods)
            nr_throttled_delta = max(0, stat_burn_end.nr_throttled - stat_burn_start.nr_throttled)
            throttled_usec_delta = max(
                0,
                stat_burn_end.throttled_usec - stat_burn_start.throttled_usec,
            )

            try:
                details = await wait_tasks_detail(
                    instance.app,
                    task_ids,
                    timeout_s=burn_s + COMPLETION_MARGIN_S,
                )
            except TimeoutError:
                completion_timed_out = True
                details = []
                for tid in task_ids:
                    d = await read_task_detail(instance.app, tid)
                    if d is not None:
                        details.append(d)
        else:
            fault_env.write_gate(run_id, 'burn_go')
            for tid in task_ids:
                d = await read_task_detail(instance.app, tid)
                if d is not None:
                    details.append(d)

        worker_state_after = fault_env.docker.inspect('worker')
        reaper_state_after = fault_env.docker.inspect('reaper')
        worker_running_after = (
            worker_state_after.running and worker_state_after.started_at == worker_started_at
        )
        reaper_running_after = reaper_state_after.running
    except HARNESS_OPERATIONAL_ERRORS as exc:
        body_raised = True
        setup_error = f'{type(exc).__name__}: {exc}'
        logger.error('L45 operational/setup error: %s', exc)
    finally:
        sampler_stop.set()
        if sampler_task is not None:
            with contextlib.suppress(asyncio.CancelledError):
                await sampler_task
        if quota_updated:
            try:
                reset_quota = fault_env.docker.reset_cpu_quota('worker')
                if reset_quota.cpu_quota > 0:
                    cleanup_errors.append(f'worker cpu_quota remained {reset_quota.cpu_quota}')
            except Exception as exc:
                cleanup_errors.append(f'reset worker cpu_quota: {exc}')
        if body_raised and cleanup_errors:
            logger.error('L45 cleanup errors on error path: %s', '; '.join(cleanup_errors))

    # Follow-up echo confirms healthy worker after quota removal (only when setup succeeded).
    if setup_error is None:
        try:
            followup_sent = await send_task(fault_echo, label='l45_followup')
            if is_ok(followup_sent):
                f_tid = followup_sent.ok_value.task_id
                tracked_ids.append(str(f_tid))
                f_details = await wait_tasks_detail(
                    instance.app,
                    [f_tid],
                    timeout_s=FOLLOWUP_TIMEOUT_S,
                )
                followup_succeeded = (
                    len(f_details) == 1 and f_details[0].task_row.status == 'COMPLETED'
                )
        except HARNESS_OPERATIONAL_ERRORS:
            followup_succeeded = False

    started_markers = [
        fault_env.read_marker_if_exists(run_id, f'{cid}_started.json')
        for cid in case_ids
    ]
    finished_markers = [
        fault_env.read_marker_if_exists(run_id, f'{cid}_finished.json')
        for cid in case_ids
    ]
    child_pids = {
        int(m['pid'])
        for m in started_markers
        if m is not None and m.get('pid') is not None
    }
    cpu_times: list[float] = []
    wall_times: list[float] = []
    children_cpu_ratios: list[float] = []
    for m in finished_markers:
        if (
            m is not None
            and m.get('cpu_time_s') is not None
            and m.get('wall_time_s') is not None
            and float(m['wall_time_s']) > 0.0
        ):
            ct = float(m['cpu_time_s'])
            wt = float(m['wall_time_s'])
            cpu_times.append(ct)
            wall_times.append(wt)
            children_cpu_ratios.append(round(ct / wt, 4))

    completed_tasks = sum(1 for d in details if d.task_row.status == 'COMPLETED')
    worker_row = await asyncio.to_thread(
        fetch_worker_beat_state,
        fault_env.direct_db_url,
        hostname=worker_hostname,
    )
    worker_id_db = worker_row.get('worker_id')
    expected_worker_text = (
        perennial.WorkerId._from_int(int(worker_id_db)).to_text()  # pyright: ignore[reportPrivateUsage]
        if isinstance(worker_id_db, int)
        else None
    )
    tasks_on_throttled_worker = sum(
        1
        for d in details
        if d.attempts
        and expected_worker_text is not None
        and d.attempts[0].worker_id == expected_worker_text
    )
    max_attempts = max((len(d.attempts) for d in details), default=0)
    worker_crashed_attempts = sum(
        1
        for d in details
        for a in d.attempts
        if a.outcome == 'WORKER_FAILURE' or a.error_code == 'ATTEMPT_LOST_WITH_WORKER'
    )

    attempt_windows: dict[str, tuple[float, float]] = {}
    for d in details:
        if d.attempts:
            att0 = d.attempts[0]
            if att0.started_at is not None and att0.finished_at is not None:
                attempt_windows[str(d.task_row.task_id)] = (
                    att0.started_at.timestamp(),
                    att0.finished_at.timestamp(),
                )

    raw_beat_timestamps = sorted({ts for _, ts in beat_samples})
    beat_timestamps: dict[str, list[float]] = {}
    for tid, (window_start, window_end) in attempt_windows.items():
        beat_timestamps[tid] = [
            ts for ts in raw_beat_timestamps if window_start <= ts <= window_end
        ]
    beat_stats = compute_beat_lateness_stats(
        beat_timestamps,
        expected_interval_s=fault_env.timing.runner_heartbeat_s,
        attempt_windows=attempt_windows,
    )

    throttled_period_ratio = (
        round(nr_throttled_delta / nr_periods_delta, 4) if nr_periods_delta > 0 else 0.0
    )
    throttled_wall_share = (
        round((throttled_usec_delta / 1_000_000.0) / burn_window_s, 4)
        if burn_window_s > 0.0
        else 0.0
    )
    cpu_ratio_sum = round(sum(children_cpu_ratios), 4)
    parent_cpu_share_vcpu = round(CPU_QUOTA_RATIO - cpu_ratio_sum, 4)
    beat_margin_s = (
        round(fault_env.timing.fail_closed_window_s - beat_stats.max_gap_s, 3)
        if beat_stats.max_gap_s is not None
        else None
    )

    obs = L45Observation(
        quota_applied_proven=quota_applied_proven,
        nr_periods_delta=nr_periods_delta,
        nr_throttled_delta=nr_throttled_delta,
        throttled_usec_delta=throttled_usec_delta,
        burn_window_s=burn_window_s,
        min_throttled_period_ratio=MIN_THROTTLED_PERIOD_RATIO,
        min_throttled_wall_share=MIN_THROTTLED_WALL_SHARE,
        children_cpu_ratios=tuple(children_cpu_ratios)
        if len(child_pids) == CONCURRENT_CPU_TASKS
        else (),
        min_child_cpu_ratio=MIN_CHILD_CPU_RATIO,
        max_children_cpu_ratio_sum=MAX_CHILDREN_CPU_RATIO_SUM,
        expected_tasks=CONCURRENT_CPU_TASKS,
        tasks_on_throttled_worker=tasks_on_throttled_worker,
        completed_tasks=completed_tasks,
        max_attempts=max_attempts,
        worker_crashed_attempts=worker_crashed_attempts,
        worker_running_after=worker_running_after,
        reaper_running_after=reaper_running_after,
        followup_succeeded=followup_succeeded,
        min_beats_per_task=beat_stats.min_beats_per_task,
        nominal_beats_per_task=nominal_beats,
        max_head_gap_s=beat_stats.max_head_gap_s,
        max_tail_gap_s=beat_stats.max_tail_gap_s,
        max_inter_beat_gap_s=beat_stats.max_inter_beat_gap_s,
        parent_cpu_share_vcpu=parent_cpu_share_vcpu,
        max_gap_s=beat_stats.max_gap_s,
        max_lateness_s=beat_stats.max_lateness_s,
        fail_closed_window_s=fault_env.timing.fail_closed_window_s,
        amber_gap_window_share=AMBER_GAP_WINDOW_SHARE,
        setup_failed=setup_error is not None,
        cleanup_failed=bool(cleanup_errors),
    )
    decision = decide_l45_verdict(obs)

    cleanup_note = f'; cleanup_errors={len(cleanup_errors)}' if cleanup_errors else ''
    if setup_error is not None:
        summary = f'profile={fault_env.timing.name}; setup_error={setup_error}{cleanup_note}'
    else:
        summary = (
            f'profile={fault_env.timing.name}; '
            f'quota={applied_quota_val}/{applied_period}us ({CPU_QUOTA_RATIO:g} vCPU), '
            f'burn_window={burn_window_s}s, '
            f'throttled={nr_throttled_delta}/{nr_periods_delta} periods ({throttled_period_ratio:.2f}), '
            f'throttled_wall_share={throttled_wall_share:.2f}, '
            f'cpu_ratio_sum={cpu_ratio_sum:.3f}<={MAX_CHILDREN_CPU_RATIO_SUM:g}; '
            f'{completed_tasks}/{CONCURRENT_CPU_TASKS} COMPLETED (max_attempts={max_attempts}, '
            f'worker_crashed={worker_crashed_attempts}, worker_alive={worker_running_after}, '
            f'start_timed_out={start_markers_timed_out}, completion_timed_out={completion_timed_out}); '
            f'beats={beat_stats.total_beats} (min={beat_stats.min_beats_per_task}/task, nominal={nominal_beats}), '
            f'parent_cpu_share={parent_cpu_share_vcpu}vCPU, '
            f'head_gap={beat_stats.max_head_gap_s}s, inter_beat_gap={beat_stats.max_inter_beat_gap_s}s, '
            f'tail_gap_incl_finalize={beat_stats.max_tail_gap_s}s, '
            f'max_gap={beat_stats.max_gap_s}s, margin={beat_margin_s}s to W={fault_env.timing.fail_closed_window_s:g}s)'
            f'{cleanup_note}'
        )

    metrics: dict[str, Any] = {
        'profile': fault_env.timing.name,
        'burn_s': burn_s,
        'burn_window_s': burn_window_s,
        'setup_error': setup_error,
        'start_markers_timed_out': start_markers_timed_out,
        'completion_timed_out': completion_timed_out,
        'cpu_period_us': applied_period,
        'cpu_quota_us': applied_quota_val,
        'cpu_quota_ratio': CPU_QUOTA_RATIO,
        'quota_applied_proven': quota_applied_proven,
        'nr_periods_delta': nr_periods_delta,
        'nr_throttled_delta': nr_throttled_delta,
        'throttled_usec_delta': throttled_usec_delta,
        'throttled_period_ratio': throttled_period_ratio,
        'min_throttled_period_ratio': MIN_THROTTLED_PERIOD_RATIO,
        'throttled_wall_share': throttled_wall_share,
        'min_throttled_wall_share': MIN_THROTTLED_WALL_SHARE,
        'child_pids': sorted(child_pids),
        'children_cpu_time_s': cpu_times,
        'children_wall_time_s': wall_times,
        'children_cpu_ratios': children_cpu_ratios,
        'children_cpu_ratio_sum': cpu_ratio_sum,
        'max_children_cpu_ratio_sum': MAX_CHILDREN_CPU_RATIO_SUM,
        'worker_hostname': worker_hostname,
        'tasks_on_throttled_worker': tasks_on_throttled_worker,
        'completed_tasks': completed_tasks,
        'max_attempts': max_attempts,
        'worker_crashed_attempts': worker_crashed_attempts,
        'worker_running_after': worker_running_after,
        'reaper_running_after': reaper_running_after,
        'followup_succeeded': followup_succeeded,
        'runner_heartbeat_interval_s': fault_env.timing.runner_heartbeat_s,
        'fail_closed_window_s': fault_env.timing.fail_closed_window_s,
        'nominal_beats_per_task': nominal_beats,
        'parent_cpu_share_vcpu': parent_cpu_share_vcpu,
        'burn_past_w_margin_s': L45_BURN_PAST_W_MARGIN_S,
        'amber_gap_window_share': AMBER_GAP_WINDOW_SHARE,
        'beat_margin_s': beat_margin_s,
        'beat_samples_total': len(beat_samples),
        'beat_stats': {
            'total_beats': beat_stats.total_beats,
            'min_beats_per_task': beat_stats.min_beats_per_task,
            'gap_count': beat_stats.gap_count,
            'max_head_gap_s': beat_stats.max_head_gap_s,
            'max_tail_gap_incl_finalize_s': beat_stats.max_tail_gap_s,
            'max_inter_beat_gap_s': beat_stats.max_inter_beat_gap_s,
            'median_gap_s': beat_stats.median_gap_s,
            'p95_gap_s': beat_stats.p95_gap_s,
            'max_gap_s': beat_stats.max_gap_s,
            'p95_lateness_s': beat_stats.p95_lateness_s,
            'max_lateness_s': beat_stats.max_lateness_s,
        },
        'cleanup_errors': cleanup_errors,
    }
    record = RowRecord(
        row='L45',
        fault=fault_label,
        invariant=invariant,
        clients='Python',
        precondition=precondition,
        verdict=decision.verdict,
        calibrated=False,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics=metrics,
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=tracked_ids,
        final_exit_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
    )
    if cleanup_errors:
        raise L45CleanupError('; '.join(cleanup_errors))
