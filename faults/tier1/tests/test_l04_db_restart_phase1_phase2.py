"""Tier 1 Row L4: DB restart between workflow phase 1 and phase 2.

Launches 8 four-node diamond workflows (A -> B, A -> C, B+C -> D), waits until
phase-1/phase-2 work is provably in flight (at least 1 phase2_pending row OR
>= 2 completed workflow nodes with >= 1 workflow still RUNNING and incomplete
nodes remaining), then restarts the ``postgres`` container mid-flight.
Records ``INCONCLUSIVE`` if the mid-flight trigger is never reached, and
explicitly reports whether ``worker`` or ``reaper`` exited during the restart.
"""

from __future__ import annotations

import asyncio
import time

import pytest

from horsies import OnError, Succeeded, TaskNode, WorkflowSpec, is_ok

from faults.tier1.app.instance import app, fault_l4_join, fault_l4_step
from faults.tier1.harness.db import (
    fetch_task_ids_by_name,
    fetch_workflow_progress,
    wait_for_workflows_terminal,
    wait_postgres,
)
from faults.tier1.harness.report import RowRecord, Verdict
from faults.tier1.tests.conftest import FaultEnv

WORKFLOW_COUNT = 8
STEP_SLEEP_MS = 350
TRIGGER_TIMEOUT_S = 20.0
TRIGGER_POLL_S = 0.05
PG_RESTART_TIMEOUT_S = 2
PG_READY_TIMEOUT_S = 45.0
WF_OUTPUT_WAIT_MS = 10_000
WF_WAIT_MIN_S = 90.0
WF_WAIT_MARGIN_S = 45.0
REAPER_SETTLE_MARGIN_S = 0.5


def build_l4_diamond_workflow(
    *,
    wf_label: str,
    sleep_ms: int = STEP_SLEEP_MS,
) -> WorkflowSpec[str]:
    """Build a 4-node diamond DAG (A -> B, A -> C, B+C -> D)."""
    node_a = TaskNode(
        function=fault_l4_step,
        kwargs={'wf_label': wf_label, 'step': 'A', 'sleep_ms': sleep_ms},
        node_id='step_a',
    )
    node_b = TaskNode(
        function=fault_l4_step,
        kwargs={'wf_label': wf_label, 'step': 'B', 'sleep_ms': sleep_ms},
        waits_for=[node_a],
        node_id='step_b',
    )
    node_c = TaskNode(
        function=fault_l4_step,
        kwargs={'wf_label': wf_label, 'step': 'C', 'sleep_ms': sleep_ms},
        waits_for=[node_a],
        node_id='step_c',
    )
    node_d = TaskNode(
        function=fault_l4_join,
        kwargs={'wf_label': wf_label},
        waits_for=[node_b, node_c],
        args_from={'left': node_b, 'right': node_c},
        node_id='step_d',
    )
    return app.workflow(
        name=f'fault_l4_{wf_label}',
        nodes=[node_a, node_b, node_c, node_d],
        on_error=OnError.FAIL,
        output=node_d,
        definition_key='faults.tier1.l4.diamond.v1',
    )


@pytest.mark.fault_row('L4')
@pytest.mark.asyncio(loop_scope='session')
async def test_l04_db_restart_phase1_phase2(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    await fault_env.start_worker_ready()
    fault_env.start_reaper_ready()

    handles = []
    workflow_ids: list[str] = []
    for i in range(WORKFLOW_COUNT):
        spec = build_l4_diamond_workflow(wf_label=f'wf{i}', sleep_ms=STEP_SLEEP_MS)
        res = await spec.start_async()
        assert is_ok(res), res
        handles.append((f'wf{i}', res.ok_value))
        workflow_ids.append(str(res.ok_value.workflow_id))

    # Wait for concrete mid-flight workflow progress (completed nodes + still-running DAGs).
    trigger_deadline = time.monotonic() + TRIGGER_TIMEOUT_S
    trigger_proven = False
    progress_at_restart = {
        'running_workflows': 0,
        'completed_nodes': 0,
        'incomplete_nodes': 0,
        'phase2_pending': 0,
    }
    while time.monotonic() < trigger_deadline:
        progress_at_restart = fetch_workflow_progress(fault_env.direct_db_url, workflow_ids)
        if progress_at_restart['phase2_pending'] >= 1 or (
            progress_at_restart['completed_nodes'] >= 2
            and progress_at_restart['running_workflows'] >= 1
            and progress_at_restart['incomplete_nodes'] >= 1
        ):
            trigger_proven = True
            break
        await asyncio.sleep(TRIGGER_POLL_S)

    if not trigger_proven:
        wait_for_workflows_terminal(
            fault_env.direct_db_url,
            workflow_ids,
            timeout_s=WF_WAIT_MIN_S,
        )
        all_wf_task_ids = (
            fetch_task_ids_by_name(fault_env.direct_db_url, task_name='fault_l4_step')
            + fetch_task_ids_by_name(fault_env.direct_db_url, task_name='fault_l4_join')
        )
        record = RowRecord(
            row='L4',
            fault=f'PostgreSQL container restart mid-flight across {WORKFLOW_COUNT} diamond workflows',
            invariant='Every node finishes once, every dependent enqueued once, all workflows COMPLETE',
            clients='Python',
            precondition='fsync=on, synchronous_commit=on; workflow phase-2 pending recovery enabled',
            verdict='INCONCLUSIVE',
            calibrated=False,
            summary=(
                f'Mid-flight workflow trigger not reached within {TRIGGER_TIMEOUT_S}s: '
                f'{progress_at_restart}'
            ),
            duration_s=round(time.monotonic() - started, 2),
            invariants_ok=True,
            metrics={'trigger_proven': False, 'progress_at_restart': progress_at_restart},
        )
        fault_env.verify_and_record(
            record,
            expected_task_ids=all_wf_task_ids,
            expected_workflow_ids=workflow_ids,
        )
        return

    fault_env.mark_fault_injected('L4 postgres restart mid-workflow')
    t_restart = time.monotonic()
    fault_env.docker.restart('postgres', timeout_s=PG_RESTART_TIMEOUT_S)
    wait_postgres(fault_env.direct_db_url, timeout_s=PG_READY_TIMEOUT_S)
    t_pg_back = time.monotonic()

    # Record whether worker/reaper stayed alive across the DB restart. If either
    # exited, restart it so recovery completes, but surface it in summary/verdict.
    worker_after_pg = fault_env.docker.inspect('worker')
    reaper_after_pg = fault_env.docker.inspect('reaper')
    worker_restarted = not worker_after_pg.running
    reaper_restarted = not reaper_after_pg.running
    if reaper_restarted:
        fault_env.start_reaper_ready()
    if worker_restarted:
        fault_env.docker.start('worker')

    wait_bound_s = max(
        WF_WAIT_MIN_S,
        fault_env.timing.running_stale_s + fault_env.timing.check_interval_s * 4 + WF_WAIT_MARGIN_S,
    )
    wf_rows = wait_for_workflows_terminal(
        fault_env.direct_db_url,
        workflow_ids,
        timeout_s=wait_bound_s,
    )
    t_done = time.monotonic()

    # Verify every workflow output matches expected diamond join string.
    output_mismatches: list[str] = []
    for label, handle in handles:
        read = await handle.get_async(wait_ms=WF_OUTPUT_WAIT_MS)
        expected = f'{label}:joined:{label}:B+{label}:C'
        if not (is_ok(read) and isinstance(read.ok_value, Succeeded) and read.ok_value.value == expected):
            output_mismatches.append(f'{label}: got={read!r} expected={expected!r}')

    completed_wfs = sum(1 for r in wf_rows if r['status'] == 'COMPLETED')
    if completed_wfs != WORKFLOW_COUNT or output_mismatches:
        verdict: Verdict = 'RED'
    elif worker_restarted or reaper_restarted:
        verdict = 'AMBER'
    else:
        verdict = 'GREEN'

    all_wf_task_ids = (
        fetch_task_ids_by_name(fault_env.direct_db_url, task_name='fault_l4_step')
        + fetch_task_ids_by_name(fault_env.direct_db_url, task_name='fault_l4_join')
    )

    record = RowRecord(
        row='L4',
        fault=f'PostgreSQL container restart mid-flight across {WORKFLOW_COUNT} diamond workflows',
        invariant='Every node finishes once, every dependent enqueued once, all workflows COMPLETE',
        clients='Python',
        precondition='fsync=on, synchronous_commit=on; workflow phase-2 pending recovery enabled',
        verdict=verdict,
        calibrated=False,
        summary=(
            f'{completed_wfs}/{WORKFLOW_COUNT} workflows COMPLETED in '
            f'{round(t_done - t_pg_back, 2)}s after DB restart '
            f'(pg_down={round(t_pg_back - t_restart, 2)}s, '
            f'pre_restart_nodes={progress_at_restart["completed_nodes"]}, '
            f'pre_restart_running_wfs={progress_at_restart["running_workflows"]}, '
            f'pre_restart_p2={progress_at_restart["phase2_pending"]}, '
            f'worker_alive={not worker_restarted}, reaper_alive={not reaper_restarted}, '
            f'output_mismatches={len(output_mismatches)})'
        ),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        metrics={
            'workflow_count': WORKFLOW_COUNT,
            'trigger_proven': trigger_proven,
            'progress_at_restart': progress_at_restart,
            'completed_workflows': completed_wfs,
            'pg_restart_s': round(t_pg_back - t_restart, 2),
            'recovery_after_pg_s': round(t_done - t_pg_back, 2),
            'output_mismatches': output_mismatches,
            'worker_running_after_restart': not worker_restarted,
            'reaper_running_after_restart': not reaper_restarted,
            'worker_restarted_by_harness': worker_restarted,
            'reaper_restarted_by_harness': reaper_restarted,
            'total_workflow_tasks': len(all_wf_task_ids),
        },
    )
    fault_env.verify_and_record(
        record,
        expected_task_ids=all_wf_task_ids,
        expected_workflow_ids=workflow_ids,
        reaper_settle_s=fault_env.timing.check_interval_s + REAPER_SETTLE_MARGIN_S,
    )
