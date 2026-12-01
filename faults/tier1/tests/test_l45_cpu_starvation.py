"""Fault Row L45: Worker container CPU quota starvation with CPU-bound ISOLATED children.

Covers cell ``beats-independent-of-task-code/cpu-starve``:
- Applies a strict Linux CFS CPU quota to the ``worker`` container via Docker
  Engine ``POST /containers/{id}/update`` (25 ms per 100 ms = 0.25 vCPU shared
  across the worker parent and all 4 CPU-bound ``ISOLATED`` children, a 16x
  CPU oversubscription).
- Proves throttling externally via ``HostConfig.CpuQuota`` AND Linux cgroup
  ``cpu.stat`` deltas (``nr_throttled_delta > 0`` and ``throttled_usec_delta > 0``).
- Runs 4 concurrent CPU-burning ``ISOLATED`` tasks (``fault_l45_cpu_burn``)
  alongside a live ``reaper`` container across multiple runner heartbeat
  intervals.
- Verifies zero false fail-closed exits, zero ``WORKER_CRASHED`` retries,
  100% single-attempt completion, follow-up task health, and records exact
  runner heartbeat gap & lateness statistics from ``horsies_heartbeats``.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Final
from uuid import UUID

import pytest

from horsies import is_ok

from faults.tier1.app import instance
from faults.tier1.app.instance import fault_echo, fault_l45_cpu_burn
from faults.tier1.harness.db import fetch_runner_heartbeat_timestamps
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import read_task_detail, wait_tasks_detail
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import (
    L45Observation,
    compute_beat_lateness_stats,
    decide_l45_verdict,
)
from faults.tier1.tests.conftest import FaultEnv

CPU_PERIOD_US: Final = 100_000
CPU_QUOTA_US: Final = 25_000  # 0.25 vCPU shared by parent + 4 CPU-burning children
CONCURRENT_CPU_TASKS: Final = 4
MIN_BURN_WALL_S: Final = 18.0
BURN_HEARTBEAT_MULTIPLIER: Final = 2.0
BURN_HEARTBEAT_EXTRA_S: Final = 10.0
COMPLETION_MARGIN_S: Final = 60.0
FOLLOWUP_TIMEOUT_S: Final = 30.0
STARTED_MARKERS_TIMEOUT_S: Final = 30.0


class L45CleanupError(RuntimeError):
    """Raised when restoring worker CPU quota to unlimited fails."""


@pytest.mark.fault_row('L45')
@pytest.mark.asyncio(loop_scope='session')
async def test_l45_cpu_starvation(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    run_id = fault_env.new_run_id('l45')

    await fault_env.start_worker_ready()
    await fault_env.start_reaper_ready()
    worker_started_at = fault_env.docker.inspect('worker').started_at

    burn_s = max(
        MIN_BURN_WALL_S,
        BURN_HEARTBEAT_MULTIPLIER * fault_env.timing.runner_heartbeat_s + BURN_HEARTBEAT_EXTRA_S,
    )
    case_ids = [f'cpu_{i}' for i in range(CONCURRENT_CPU_TASKS)]
    tracked_ids: list[str] = []
    task_ids: list[UUID] = []

    cleanup_errors: list[str] = []
    timed_out = False
    try:
        applied_quota = fault_env.docker.update_cpu_quota(
            'worker',
            cpu_period=CPU_PERIOD_US,
            cpu_quota=CPU_QUOTA_US,
        )
        quota_applied_proven = (
            applied_quota.cpu_period == CPU_PERIOD_US
            and applied_quota.cpu_quota == CPU_QUOTA_US
        )
        stat_before = fault_env.docker.read_cgroup_cpu_stat('worker')
        fault_env.mark_fault_injected(
            f'L45 worker CPU quota {CPU_QUOTA_US}/{CPU_PERIOD_US} us with {CONCURRENT_CPU_TASKS} CPU-bound ISOLATED tasks',
        )

        for cid in case_ids:
            sent = await fault_l45_cpu_burn.send_async(
                run_id=run_id,
                case_id=cid,
                burn_s=burn_s,
            )
            assert is_ok(sent), sent
            tid = sent.ok_value.task_id
            task_ids.append(tid)
            tracked_ids.append(str(tid))

        await asyncio.to_thread(
            fault_env.wait_all_markers,
            run_id,
            [f'{cid}_started.json' for cid in case_ids],
            timeout_s=STARTED_MARKERS_TIMEOUT_S,
        )

        try:
            details = await wait_tasks_detail(
                instance.app,
                task_ids,
                timeout_s=burn_s + COMPLETION_MARGIN_S,
            )
        except TimeoutError:
            timed_out = True
            details = []
            for tid in task_ids:
                d = await read_task_detail(instance.app, tid)
                if d is not None:
                    details.append(d)

        stat_after = fault_env.docker.read_cgroup_cpu_stat('worker')
        worker_state_after = fault_env.docker.inspect('worker')
        reaper_state_after = fault_env.docker.inspect('reaper')
    finally:
        try:
            reset_quota = fault_env.docker.reset_cpu_quota('worker')
            if reset_quota.cpu_quota > 0:
                cleanup_errors.append(f'worker cpu_quota remained {reset_quota.cpu_quota}')
        except Exception as exc:
            cleanup_errors.append(f'reset worker cpu_quota: {exc}')

    if cleanup_errors:
        raise L45CleanupError('; '.join(cleanup_errors))

    # Follow-up echo confirms healthy worker after quota removal.
    followup_sent = await fault_echo.send_async(label='l45_followup')
    followup_succeeded = False
    if is_ok(followup_sent):
        f_tid = followup_sent.ok_value.task_id
        tracked_ids.append(str(f_tid))
        try:
            f_details = await wait_tasks_detail(
                instance.app,
                [f_tid],
                timeout_s=FOLLOWUP_TIMEOUT_S,
            )
            followup_succeeded = (
                len(f_details) == 1 and f_details[0].task_row.status == 'COMPLETED'
            )
        except TimeoutError:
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
    cpu_times = [
        float(m['cpu_time_s'])
        for m in finished_markers
        if m is not None and m.get('cpu_time_s') is not None
    ]
    children_cpu_time_proven = (
        len(child_pids) == CONCURRENT_CPU_TASKS
        and len(cpu_times) == CONCURRENT_CPU_TASKS
        and all(ct > 0.0 for ct in cpu_times)
    )

    nr_throttled_delta = max(0, stat_after.nr_throttled - stat_before.nr_throttled)
    throttled_usec_delta = max(0, stat_after.throttled_usec - stat_before.throttled_usec)
    cgroup_throttled_proven = nr_throttled_delta > 0 and throttled_usec_delta > 0

    completed_tasks = sum(1 for d in details if d.task_row.status == 'COMPLETED')
    max_attempts = max((len(d.attempts) for d in details), default=0)
    worker_crashed_attempts = sum(
        1
        for d in details
        for a in d.attempts
        if a.outcome == 'WORKER_FAILURE' or a.error_code == 'WORKER_CRASHED'
    )
    worker_running_after = (
        worker_state_after.running and worker_state_after.started_at == worker_started_at
    )
    reaper_running_after = reaper_state_after.running

    beat_timestamps = fetch_runner_heartbeat_timestamps(
        fault_env.direct_db_url,
        task_ids=[str(tid) for tid in task_ids],
    )
    beat_stats = compute_beat_lateness_stats(
        beat_timestamps,
        expected_interval_s=fault_env.timing.runner_heartbeat_s,
    )

    obs = L45Observation(
        quota_applied_proven=quota_applied_proven,
        cgroup_throttled_proven=cgroup_throttled_proven,
        children_cpu_time_proven=children_cpu_time_proven,
        nr_throttled_delta=nr_throttled_delta,
        throttled_usec_delta=throttled_usec_delta,
        expected_tasks=CONCURRENT_CPU_TASKS,
        completed_tasks=completed_tasks,
        max_attempts=max_attempts,
        worker_crashed_attempts=worker_crashed_attempts,
        worker_running_after=worker_running_after,
        reaper_running_after=reaper_running_after,
        followup_succeeded=followup_succeeded,
        min_beats_per_task=beat_stats.min_beats_per_task,
        max_gap_s=beat_stats.max_gap_s,
        max_lateness_s=beat_stats.max_lateness_s,
        fail_closed_window_s=fault_env.timing.fail_closed_window_s,
    )
    decision = decide_l45_verdict(obs)

    summary = (
        f'profile={fault_env.timing.name}; '
        f'quota={CPU_QUOTA_US}/{CPU_PERIOD_US}us (0.25 vCPU), '
        f'throttled={nr_throttled_delta} periods ({round(throttled_usec_delta / 1_000_000.0, 2)}s); '
        f'{completed_tasks}/{CONCURRENT_CPU_TASKS} COMPLETED (max_attempts={max_attempts}, '
        f'worker_crashed={worker_crashed_attempts}, worker_alive={worker_running_after}, '
        f'timed_out={timed_out}); '
        f'beats={beat_stats.total_beats} (min={beat_stats.min_beats_per_task}/task, '
        f'median_gap={beat_stats.median_gap_s}s, p95_gap={beat_stats.p95_gap_s}s, '
        f'max_gap={beat_stats.max_gap_s}s, p95_late={beat_stats.p95_lateness_s}s, '
        f'max_late={beat_stats.max_lateness_s}s < W={fault_env.timing.fail_closed_window_s:g}s)'
    )
    metrics: dict[str, Any] = {
        'profile': fault_env.timing.name,
        'burn_s': burn_s,
        'timed_out': timed_out,
        'cpu_period_us': applied_quota.cpu_period,
        'cpu_quota_us': applied_quota.cpu_quota,
        'quota_applied_proven': quota_applied_proven,
        'nr_throttled_delta': nr_throttled_delta,
        'throttled_usec_delta': throttled_usec_delta,
        'cgroup_throttled_proven': cgroup_throttled_proven,
        'child_pids': sorted(child_pids),
        'children_cpu_time_s': cpu_times,
        'children_cpu_time_proven': children_cpu_time_proven,
        'completed_tasks': completed_tasks,
        'max_attempts': max_attempts,
        'worker_crashed_attempts': worker_crashed_attempts,
        'worker_running_after': worker_running_after,
        'reaper_running_after': reaper_running_after,
        'followup_succeeded': followup_succeeded,
        'runner_heartbeat_interval_s': fault_env.timing.runner_heartbeat_s,
        'fail_closed_window_s': fault_env.timing.fail_closed_window_s,
        'beat_stats': {
            'total_beats': beat_stats.total_beats,
            'min_beats_per_task': beat_stats.min_beats_per_task,
            'gap_count': beat_stats.gap_count,
            'median_gap_s': beat_stats.median_gap_s,
            'p95_gap_s': beat_stats.p95_gap_s,
            'max_gap_s': beat_stats.max_gap_s,
            'p95_lateness_s': beat_stats.p95_lateness_s,
            'max_lateness_s': beat_stats.max_lateness_s,
        },
    }
    record = RowRecord(
        row='L45',
        fault=f'Worker container CPU quota ({CPU_QUOTA_US}/{CPU_PERIOD_US}us = 0.25 vCPU) with {CONCURRENT_CPU_TASKS} CPU-bound ISOLATED children',
        invariant=(
            'Runner heartbeats stay independent of CPU-bound ISOLATED task code: '
            'no false fail-closed below the fail-closed margin and runner beat lateness recorded'
        ),
        clients='Python',
        precondition='fail_stale_running=True; Linux cgroup CPU quota supported',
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
        final_exit_expectation=ExitExpectation.CLEAN_STOP,
    )
