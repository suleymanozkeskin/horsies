"""Fault Row L4: DB restart between workflow phase 1 and phase 2.

Launches 8 four-node diamond workflows (A -> B, A -> C, B+C -> D), waits until
phase-1/phase-2 work is provably in flight (observed via public
``horsies.monitoring.get_workflow_run`` plus ``horsies_workflow_phase2_pending``),
then restarts the ``postgres`` container mid-flight.
Records ``NOT_EXERCISED`` if the mid-flight trigger is never reached (no DB
restart was executed), and explicitly checks whether ``worker`` or ``reaper``
exited during the restart.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Sequence
from typing import Final
from uuid import UUID

import pytest

from horsies import OnError, Succeeded, TaskNode, WorkflowHandle, WorkflowSpec, is_ok

from faults.tier1.app import instance
from faults.tier1.app.instance import app, fault_l4_join, fault_l4_step
from faults.tier1.harness.db import fetch_phase2_pending_count, wait_postgres
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import (
    TERMINAL_WORKFLOW_STATUSES,
    list_task_ids_by_name,
    read_workflow_detail,
    wait_workflow_handle_detail,
)
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import L4Observation, decide_l04_verdict
from faults.tier1.tests.conftest import FaultEnv

WORKFLOW_COUNT: Final = 8
STEP_SLEEP_MS: Final = 350
TRIGGER_TIMEOUT_S: Final = 20.0
TRIGGER_POLL_S: Final = 0.05
MIN_COMPLETED_NODES_TRIGGER: Final = 2
PG_RESTART_TIMEOUT_S: Final = 2
PG_READY_TIMEOUT_S: Final = 45.0
WF_WAIT_MIN_S: Final = 90.0
WF_WAIT_MARGIN_S: Final = 45.0
WF_REAPER_CYCLES: Final = 4
REAPER_SETTLE_MARGIN_S: Final = 0.5


def build_l4_diamond_workflow(
    *,
    wf_label: str,
    sleep_ms: int = STEP_SLEEP_MS,
    step_a_sleep_ms: int | None = None,
) -> WorkflowSpec[str]:
    """Build a 4-node diamond DAG (A -> B, A -> C, B+C -> D).

    ``step_a_sleep_ms`` overrides the sleep of ``step_a`` only; ``None`` uses ``sleep_ms``.
    """
    node_a = TaskNode(
        function=fault_l4_step,
        kwargs={
            'wf_label': wf_label,
            'step': 'A',
            'sleep_ms': sleep_ms if step_a_sleep_ms is None else step_a_sleep_ms,
        },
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


async def _snapshot_workflow_progress(
    direct_db_url: str,
    workflow_uuids: Sequence[UUID],
) -> dict[str, int]:
    """Read mid-flight workflow progress through public monitoring + phase2_pending count."""
    details = await asyncio.gather(
        *(read_workflow_detail(instance.app, wid) for wid in workflow_uuids),
    )
    running_workflows = 0
    completed_nodes = 0
    incomplete_nodes = 0
    for detail in details:
        if detail is None:
            continue
        if detail.run.status == 'RUNNING':
            running_workflows += 1
        for node in detail.nodes:
            if node.node_status == 'COMPLETED':
                completed_nodes += 1
            elif node.node_status not in TERMINAL_WORKFLOW_STATUSES and node.node_status != 'SKIPPED':
                incomplete_nodes += 1
    phase2_pending = fetch_phase2_pending_count(
        direct_db_url,
        [str(wid) for wid in workflow_uuids],
    )
    return {
        'running_workflows': running_workflows,
        'completed_nodes': completed_nodes,
        'incomplete_nodes': incomplete_nodes,
        'phase2_pending': phase2_pending,
    }


@pytest.mark.fault_row('L4')
@pytest.mark.asyncio(loop_scope='session')
async def test_l04_db_restart_phase1_phase2(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    await fault_env.start_worker_ready()
    await fault_env.start_reaper_ready()

    handles: list[tuple[str, WorkflowHandle[str]]] = []
    workflow_uuids: list[UUID] = []
    for i in range(WORKFLOW_COUNT):
        spec = build_l4_diamond_workflow(wf_label=f'wf{i}', sleep_ms=STEP_SLEEP_MS)
        res = await spec.start_async()
        assert is_ok(res), res
        handles.append((f'wf{i}', res.ok_value))
        workflow_uuids.append(res.ok_value.workflow_id)

    workflow_ids = [str(wid) for wid in workflow_uuids]

    trigger_deadline = time.monotonic() + TRIGGER_TIMEOUT_S
    trigger_proven = False
    progress_at_restart = {
        'running_workflows': 0,
        'completed_nodes': 0,
        'incomplete_nodes': 0,
        'phase2_pending': 0,
    }
    while time.monotonic() < trigger_deadline:
        progress_at_restart = await _snapshot_workflow_progress(
            fault_env.direct_db_url,
            workflow_uuids,
        )
        if progress_at_restart['phase2_pending'] >= 1 or (
            progress_at_restart['completed_nodes'] >= MIN_COMPLETED_NODES_TRIGGER
            and progress_at_restart['running_workflows'] >= 1
            and progress_at_restart['incomplete_nodes'] >= 1
        ):
            trigger_proven = True
            break
        await asyncio.sleep(TRIGGER_POLL_S)

    if not trigger_proven:
        await asyncio.gather(
            *(
                wait_workflow_handle_detail(instance.app, h, timeout_s=WF_WAIT_MIN_S)
                for _, h in handles
            ),
        )
        all_wf_task_ids = (
            await list_task_ids_by_name(instance.app, task_name='fault_l4_step')
            + await list_task_ids_by_name(instance.app, task_name='fault_l4_join')
        )
        decision = decide_l04_verdict(
            L4Observation(
                trigger_proven=False,
                workflow_count=WORKFLOW_COUNT,
                completed_workflows=WORKFLOW_COUNT,
                output_mismatch_count=0,
                pg_restart_s=0.0,
                fail_closed_window_s=fault_env.timing.fail_closed_window_s,
                worker_restarted=False,
                reaper_restarted=False,
                exited_codes=(),
                pre_restart_phase2_pending=progress_at_restart['phase2_pending'],
                pre_restart_completed_nodes=progress_at_restart['completed_nodes'],
            ),
        )
        record = RowRecord(
            row='L4',
            fault=f'PostgreSQL container restart mid-flight across {WORKFLOW_COUNT} diamond workflows',
            invariant='Every node finishes once, every dependent enqueued once, all workflows COMPLETE',
            clients='Python',
            precondition='fsync=on, synchronous_commit=on; workflow phase-2 pending recovery enabled',
            verdict=decision.verdict,
            calibrated=False,
            summary=(
                f'NOT_EXERCISED: mid-flight workflow trigger not reached within {TRIGGER_TIMEOUT_S}s '
                f'(no DB restart injected): {progress_at_restart}'
            ),
            duration_s=round(time.monotonic() - started, 2),
            invariants_ok=True,
            fault_proof=decision.fault_proof,
            metrics={'trigger_proven': False, 'progress_at_restart': progress_at_restart},
        )
        await fault_env.verify_and_record(
            record,
            expected_task_ids=all_wf_task_ids,
            expected_workflow_ids=workflow_ids,
        )
        return

    t_restart = time.monotonic()
    fault_env.docker.restart('postgres', timeout_s=PG_RESTART_TIMEOUT_S)
    fault_env.mark_fault_injected('L4 postgres restart mid-workflow')
    wait_postgres(fault_env.direct_db_url, timeout_s=PG_READY_TIMEOUT_S)
    t_pg_back = time.monotonic()
    pg_restart_s = round(t_pg_back - t_restart, 2)

    worker_after_pg = fault_env.docker.inspect('worker')
    reaper_after_pg = fault_env.docker.inspect('reaper')
    worker_restarted = not worker_after_pg.running
    reaper_restarted = not reaper_after_pg.running
    exited_codes: list[int] = []
    if worker_restarted:
        fault_env.record_worker_exit(
            'worker',
            worker_after_pg,
            expectation=ExitExpectation.FAIL_CLOSED,
        )
        exited_codes.append(worker_after_pg.exit_code)
    if reaper_restarted:
        fault_env.record_worker_exit(
            'reaper',
            reaper_after_pg,
            expectation=ExitExpectation.FAIL_CLOSED,
        )
        exited_codes.append(reaper_after_pg.exit_code)
    if reaper_restarted:
        await fault_env.start_reaper_ready()
    if worker_restarted:
        fault_env.docker.start('worker')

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

    output_mismatches: list[str] = []
    completed_wfs = 0
    for (label, _), (read, wf_detail) in zip(handles, results, strict=True):
        if wf_detail.run.status == 'COMPLETED':
            completed_wfs += 1
        expected = f'{label}:joined:{label}:B+{label}:C'
        if not (is_ok(read) and isinstance(read.ok_value, Succeeded) and read.ok_value.value == expected):
            output_mismatches.append(f'{label}: got={read!r} expected={expected!r}')

    decision = decide_l04_verdict(
        L4Observation(
            trigger_proven=trigger_proven,
            workflow_count=WORKFLOW_COUNT,
            completed_workflows=completed_wfs,
            output_mismatch_count=len(output_mismatches),
            pg_restart_s=pg_restart_s,
            fail_closed_window_s=fault_env.timing.fail_closed_window_s,
            worker_restarted=worker_restarted,
            reaper_restarted=reaper_restarted,
            exited_codes=tuple(exited_codes),
            pre_restart_phase2_pending=progress_at_restart['phase2_pending'],
            pre_restart_completed_nodes=progress_at_restart['completed_nodes'],
        ),
    )

    all_wf_task_ids = (
        await list_task_ids_by_name(instance.app, task_name='fault_l4_step')
        + await list_task_ids_by_name(instance.app, task_name='fault_l4_join')
    )

    record = RowRecord(
        row='L4',
        fault=f'PostgreSQL container restart mid-flight across {WORKFLOW_COUNT} diamond workflows',
        invariant='Every node finishes once, every dependent enqueued once, all workflows COMPLETE',
        clients='Python',
        precondition='fsync=on, synchronous_commit=on; workflow phase-2 pending recovery enabled',
        verdict=decision.verdict,
        calibrated=False,
        summary=(
            f'{completed_wfs}/{WORKFLOW_COUNT} workflows COMPLETED in '
            f'{round(t_done - t_pg_back, 2)}s after DB restart '
            f'(pg_down={pg_restart_s}s, '
            f'pre_restart_nodes={progress_at_restart["completed_nodes"]}, '
            f'pre_restart_running_wfs={progress_at_restart["running_workflows"]}, '
            f'pre_restart_p2={progress_at_restart["phase2_pending"]}, '
            f'worker_alive={not worker_restarted}, reaper_alive={not reaper_restarted}, '
            f'output_mismatches={len(output_mismatches)})'
        ),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'workflow_count': WORKFLOW_COUNT,
            'trigger_proven': trigger_proven,
            'progress_at_restart': progress_at_restart,
            'completed_workflows': completed_wfs,
            'pg_restart_s': pg_restart_s,
            'recovery_after_pg_s': round(t_done - t_pg_back, 2),
            'output_mismatches': output_mismatches,
            'worker_running_after_restart': not worker_restarted,
            'reaper_running_after_restart': not reaper_restarted,
            'worker_restarted_by_harness': worker_restarted,
            'reaper_restarted_by_harness': reaper_restarted,
            'exited_codes': exited_codes,
            'total_workflow_tasks': len(all_wf_task_ids),
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=all_wf_task_ids,
        expected_workflow_ids=workflow_ids,
        reaper_settle_s=fault_env.timing.check_interval_s + REAPER_SETTLE_MARGIN_S,
    )
