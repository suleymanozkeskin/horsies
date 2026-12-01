"""Fault Row L39: ``db.refuse`` longer than ``workflow_recovery_failure_limit`` reaper passes.

Reuses the L4 four-node diamond workflow fixture (8 diamonds = 32 tasks):
1. Starts ``worker`` idle (``reaper`` stopped so only ``worker``'s reaper loop
   traverses ``worker-pg``).
2. Disables both ``worker-pg`` and ``worker-session-pg`` (``db.refuse``),
   verifies via Toxiproxy API that both proxies report ``enabled=False``, and
   waits until PostgreSQL ``pg_stat_activity`` shows zero ``fault_worker`` and
   ``fault_worker_session`` backends.
3. While ``db.refuse`` is active, starts 8 diamond workflows via direct DB so
   all 8 workflows remain ``RUNNING`` throughout the outage while the idle
   worker's reaper loop executes ``> workflow_recovery_failure_limit`` (25)
   consecutive failing passes against ``ECONNREFUSED``.
4. Re-enables ``worker-pg`` and ``worker-session-pg`` and verifies zero
   ``WORKFLOW_RECOVERY_LIMIT_REACHED`` errors, zero recovery failure rows
   (INV-4), worker staying up, and all 8 workflows completing with exact outputs.
"""

from __future__ import annotations

import asyncio
import time
from typing import Final
from uuid import UUID

import pytest

from horsies import Failed, Succeeded, WorkflowHandle, is_ok

from faults.tier1.app import instance
from faults.tier1.harness.db import list_app_backend_pids
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import (
    list_task_ids_by_name,
    read_workflow_detail,
    require_task_detail,
    wait_workflow_handle_detail,
)
from faults.tier1.harness.report import RowRecord, Verdict
from faults.tier1.harness.verdicts import L39Observation, decide_l39_verdict
from faults.tier1.tests.conftest import FaultEnv
from faults.tier1.tests.test_l04_db_restart_phase1_phase2 import build_l4_diamond_workflow

WORKFLOW_COUNT: Final = 8
NODES_PER_DIAMOND: Final = 4
STEP_SLEEP_MS: Final = 150
# Mirror core/src/core/config/recovery.rs DEFAULT_WORKFLOW_RECOVERY_FAILURE_LIMIT = 25.
WORKFLOW_RECOVERY_FAILURE_LIMIT: Final = 25
EXTRA_REAPER_PASSES: Final = 5
BACKEND_DROP_TIMEOUT_S: Final = 10.0
OUTAGE_SAMPLE_POLL_S: Final = 1.0
WF_WAIT_MIN_S: Final = 90.0
WF_WAIT_MARGIN_S: Final = 45.0
WF_REAPER_CYCLES: Final = 4
REAPER_SETTLE_MARGIN_S: Final = 0.5


def _proxies_disabled(env: FaultEnv) -> bool:
    """Confirm via Toxiproxy API that both worker proxies are disabled (db.refuse)."""
    main_proxy = env.toxiproxy.get_proxy('worker-pg')
    sess_proxy = env.toxiproxy.get_proxy('worker-session-pg')
    return (main_proxy.get('enabled') is False) and (sess_proxy.get('enabled') is False)


def _worker_backend_count(env: FaultEnv) -> int:
    main_pids = list_app_backend_pids(env.direct_db_url, application_name='fault_worker')
    sess_pids = list_app_backend_pids(env.direct_db_url, application_name='fault_worker_session')
    return len(main_pids) + len(sess_pids)


@pytest.mark.fault_row('L39')
@pytest.mark.asyncio(loop_scope='session')
async def test_l39_workflow_long_outage(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    check_interval_s = fault_env.timing.check_interval_s
    required_min_outage_s = (WORKFLOW_RECOVERY_FAILURE_LIMIT + 1) * check_interval_s
    target_outage_s = (WORKFLOW_RECOVERY_FAILURE_LIMIT + EXTRA_REAPER_PASSES) * check_interval_s

    fault_label = (
        f'db.refuse on worker-pg and worker-session-pg for {target_outage_s:g}s '
        f'(>{WORKFLOW_RECOVERY_FAILURE_LIMIT} reaper passes at '
        f'check_interval={check_interval_s:g}s) across {WORKFLOW_COUNT} diamond workflows'
    )
    invariant_label = (
        'Transient connection refusals never count toward workflow_recovery_failure_limit; '
        'no workflow ends WORKFLOW_RECOVERY_LIMIT_REACHED and all complete after the outage'
    )
    precondition_label = (
        f'workflow_recovery_failure_limit={WORKFLOW_RECOVERY_FAILURE_LIMIT} '
        '(core/src/core/config/recovery.rs:259); idle worker remains alive across db.refuse'
    )

    # Start worker idle with reaper stopped so worker's reaper loop runs through worker-pg.
    await fault_env.start_worker_ready()

    proxies_disabled_initial = False
    proxies_disabled_before_restore = False
    zero_backends_initial = False
    zero_backends_before_restore = False
    worker_running_at_outage_end = False
    running_workflows_at_outage_start = 0
    running_workflows_at_outage_end = 0
    elapsed_outage_s = 0.0
    handles: list[tuple[str, WorkflowHandle[str]]] = []
    workflow_uuids: list[UUID] = []

    try:
        fault_env.toxiproxy.set_enabled('worker-pg', False)
        fault_env.toxiproxy.set_enabled('worker-session-pg', False)
        proxies_disabled_initial = _proxies_disabled(fault_env)
        fault_env.mark_fault_injected(
            f'L39 db.refuse on worker-pg + worker-session-pg ({target_outage_s:g}s)',
        )

        drop_deadline = time.monotonic() + BACKEND_DROP_TIMEOUT_S
        while time.monotonic() < drop_deadline:
            if _worker_backend_count(fault_env) == 0:
                zero_backends_initial = True
                break
            await asyncio.sleep(0.1)

        # Start all 8 diamond workflows directly via Postgres while worker is refused.
        for i in range(WORKFLOW_COUNT):
            spec = build_l4_diamond_workflow(wf_label=f'l39_wf{i}', sleep_ms=STEP_SLEEP_MS)
            res = await spec.start_async()
            assert is_ok(res), res
            handles.append((f'l39_wf{i}', res.ok_value))
            workflow_uuids.append(res.ok_value.workflow_id)

        start_details = await asyncio.gather(
            *(read_workflow_detail(instance.app, wid) for wid in workflow_uuids),
        )
        running_workflows_at_outage_start = sum(
            1 for d in start_details if d is not None and d.run.status == 'RUNNING'
        )

        # Hold db.refuse strictly longer than workflow_recovery_failure_limit reaper passes.
        t_outage_start = time.monotonic()
        outage_deadline = t_outage_start + target_outage_s
        while time.monotonic() < outage_deadline:
            remaining = outage_deadline - time.monotonic()
            if remaining > 0.0:
                await asyncio.sleep(min(OUTAGE_SAMPLE_POLL_S, remaining))

        elapsed_outage_s = round(time.monotonic() - t_outage_start, 2)
        proxies_disabled_before_restore = _proxies_disabled(fault_env)
        zero_backends_before_restore = _worker_backend_count(fault_env) == 0
        worker_running_at_outage_end = fault_env.docker.inspect('worker').running

        end_details = await asyncio.gather(
            *(read_workflow_detail(instance.app, wid) for wid in workflow_uuids),
        )
        running_workflows_at_outage_end = sum(
            1 for d in end_details if d is not None and d.run.status == 'RUNNING'
        )
    finally:
        fault_env.toxiproxy.set_enabled('worker-pg', True)
        fault_env.toxiproxy.set_enabled('worker-session-pg', True)

    t_restored = time.monotonic()
    wait_bound_s = max(
        WF_WAIT_MIN_S,
        fault_env.timing.running_stale_s
        + fault_env.timing.check_interval_s * WF_REAPER_CYCLES
        + WF_WAIT_MARGIN_S,
    )
    results = await asyncio.gather(
        *(
            wait_workflow_handle_detail(instance.app, handle, timeout_s=wait_bound_s)
            for _, handle in handles
        ),
    )
    t_done = time.monotonic()
    worker_running_after = fault_env.docker.inspect('worker').running

    completed_workflows = 0
    output_mismatches: list[str] = []
    recovery_limit_reached_count = 0
    for (label, _), (read, wf_detail) in zip(handles, results, strict=True):
        if wf_detail.run.status == 'COMPLETED':
            completed_workflows += 1
        expected = f'{label}:joined:{label}:B+{label}:C'
        if not (
            is_ok(read)
            and isinstance(read.ok_value, Succeeded)
            and read.ok_value.value == expected
        ):
            output_mismatches.append(f'{label}: got={read!r} expected={expected!r}')
            if (
                is_ok(read)
                and isinstance(read.ok_value, Failed)
                and read.ok_value.error.error_code == 'WORKFLOW_RECOVERY_LIMIT_REACHED'
            ):
                recovery_limit_reached_count += 1

    all_wf_task_ids = (
        await list_task_ids_by_name(instance.app, task_name='fault_l4_step')
        + await list_task_ids_by_name(instance.app, task_name='fault_l4_join')
    )
    all_task_details = list(
        await asyncio.gather(
            *(require_task_detail(instance.app, UUID(tid)) for tid in all_wf_task_ids),
        ),
    )
    failed_task_count = 0
    for td in all_task_details:
        if td.task_row.status != 'COMPLETED':
            failed_task_count += 1
            if td.task_row.error_code == 'WORKFLOW_RECOVERY_LIMIT_REACHED':
                recovery_limit_reached_count += 1

    expected_total_tasks = WORKFLOW_COUNT * NODES_PER_DIAMOND
    zero_backends_proven = zero_backends_initial and zero_backends_before_restore
    obs = L39Observation(
        workflow_count=WORKFLOW_COUNT,
        expected_total_tasks=expected_total_tasks,
        observed_total_tasks=len(all_wf_task_ids),
        failure_limit_passes=WORKFLOW_RECOVERY_FAILURE_LIMIT,
        check_interval_s=check_interval_s,
        proxies_disabled_initial=proxies_disabled_initial,
        proxies_disabled_before_restore=proxies_disabled_before_restore,
        zero_backends_proven=zero_backends_proven,
        running_workflows_at_outage_start=running_workflows_at_outage_start,
        running_workflows_at_outage_end=running_workflows_at_outage_end,
        elapsed_outage_s=elapsed_outage_s,
        required_min_outage_s=required_min_outage_s,
        worker_running_at_outage_end=worker_running_at_outage_end,
        completed_workflows=completed_workflows,
        output_mismatch_count=len(output_mismatches),
        failed_task_count=failed_task_count,
        recovery_limit_reached_count=recovery_limit_reached_count,
        worker_running_after=worker_running_after,
    )
    decision = decide_l39_verdict(obs)

    workflow_ids = [str(wid) for wid in workflow_uuids]
    record = RowRecord(
        row='L39',
        fault=fault_label,
        invariant=invariant_label,
        clients='Python',
        precondition=precondition_label,
        verdict=decision.verdict,
        calibrated=False,
        summary=(
            f'{completed_workflows}/{WORKFLOW_COUNT} workflows COMPLETED in '
            f'{round(t_done - t_restored, 2)}s after {elapsed_outage_s}s db.refuse '
            f'(~{round(elapsed_outage_s / check_interval_s, 1)} passes > '
            f'limit={WORKFLOW_RECOVERY_FAILURE_LIMIT}, '
            f'tasks={len(all_wf_task_ids)}/{expected_total_tasks}, '
            f'limit_reached={recovery_limit_reached_count}, '
            f'worker_up_during={worker_running_at_outage_end}, '
            f'worker_up_after={worker_running_after})'
        ),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': fault_env.timing.name,
            'check_interval_s': check_interval_s,
            'failure_limit_passes': WORKFLOW_RECOVERY_FAILURE_LIMIT,
            'target_outage_s': target_outage_s,
            'required_min_outage_s': required_min_outage_s,
            'elapsed_outage_s': elapsed_outage_s,
            'estimated_reaper_passes': round(elapsed_outage_s / check_interval_s, 1),
            'proxies_disabled_initial': proxies_disabled_initial,
            'proxies_disabled_before_restore': proxies_disabled_before_restore,
            'zero_backends_initial': zero_backends_initial,
            'zero_backends_before_restore': zero_backends_before_restore,
            'running_workflows_at_outage_start': running_workflows_at_outage_start,
            'running_workflows_at_outage_end': running_workflows_at_outage_end,
            'worker_running_at_outage_end': worker_running_at_outage_end,
            'completed_workflows': completed_workflows,
            'observed_total_tasks': len(all_wf_task_ids),
            'expected_total_tasks': expected_total_tasks,
            'failed_task_count': failed_task_count,
            'recovery_limit_reached_count': recovery_limit_reached_count,
            'output_mismatches': output_mismatches,
            'drain_after_restore_s': round(t_done - t_restored, 2),
            'worker_running_after': worker_running_after,
        },
    )
    final_exit_expectation = (
        ExitExpectation.CLEAN_STOP
        if decision.verdict is not Verdict.INCONCLUSIVE
        else ExitExpectation.CLEAN_OR_FAIL_CLOSED
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=all_wf_task_ids,
        expected_workflow_ids=workflow_ids,
        reaper_settle_s=fault_env.timing.check_interval_s + REAPER_SETTLE_MARGIN_S,
        final_exit_expectation=final_exit_expectation,
    )
