"""Tier 1 Row L4: DB restart between workflow phase 1 and phase 2.

Launches 8 four-node diamond workflows (A -> B, A -> C, B+C -> D), waits until
phase-1 completions begin, then restarts the ``postgres`` container mid-flight.
Verifies ``horsies_workflow_phase2_pending`` and the reaper advance every
workflow to ``COMPLETED`` with exact expected outputs and zero orphaned nodes.
"""

from __future__ import annotations

import asyncio
import time

import psycopg
import pytest

from horsies import OnError, Succeeded, TaskNode, WorkflowSpec, is_ok

from faults.tier1.app.instance import app, fault_l4_join, fault_l4_step
from faults.tier1.harness.db import (
    fetch_task_ids_by_name,
    wait_for_workflows_terminal,
    wait_postgres,
)
from faults.tier1.harness.report import RowRecord, Verdict
from faults.tier1.tests.conftest import FaultEnv

WORKFLOW_COUNT = 8


def build_l4_diamond_workflow(
    *,
    wf_label: str,
    sleep_ms: int = 300,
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


def _completed_step_a_count(db_url: str) -> int:
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*)
                FROM horsies_task_history
                WHERE task_name = 'fault_l4_step' AND status = 'COMPLETED'
                """
            )
            return int(cur.fetchone()[0])


@pytest.mark.fault_row('L4')
@pytest.mark.asyncio(loop_scope='session')
async def test_l04_db_restart_phase1_phase2(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    await fault_env.start_worker_ready()
    fault_env.start_reaper_ready()

    handles = []
    workflow_ids: list[str] = []
    for i in range(WORKFLOW_COUNT):
        spec = build_l4_diamond_workflow(wf_label=f'wf{i}', sleep_ms=350)
        res = await spec.start_async()
        assert is_ok(res), res
        handles.append((f'wf{i}', res.ok_value))
        workflow_ids.append(str(res.ok_value.workflow_id))

    # Wait until phase-1 completions start landing, then restart Postgres mid-flight.
    trigger_deadline = time.monotonic() + 20.0
    completed_before_restart = 0
    while time.monotonic() < trigger_deadline:
        completed_before_restart = _completed_step_a_count(fault_env.direct_db_url)
        if completed_before_restart >= 2:
            break
        await asyncio.sleep(0.1)

    t_restart = time.monotonic()
    fault_env.docker.restart('postgres', timeout_s=2)
    wait_postgres(fault_env.direct_db_url, timeout_s=45.0)
    t_pg_back = time.monotonic()

    # Record whether worker/reaper stayed alive across the DB restart. Because
    # Compose uses restart: "no" for exit-code inspection in other rows, restart
    # any container that failed closed during the outage (mirroring a supervisor).
    worker_after_pg = fault_env.docker.inspect('worker')
    reaper_after_pg = fault_env.docker.inspect('reaper')
    if not reaper_after_pg.running:
        fault_env.start_reaper_ready()
    if not worker_after_pg.running:
        fault_env.docker.start('worker')

    wait_bound_s = max(
        90.0,
        fault_env.timing.running_stale_s + fault_env.timing.check_interval_s * 4 + 45.0,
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
        read = await handle.get_async(wait_ms=10_000)
        expected = f'{label}:joined:{label}:B+{label}:C'
        if not (is_ok(read) and isinstance(read.ok_value, Succeeded) and read.ok_value.value == expected):
            output_mismatches.append(f'{label}: got={read!r} expected={expected!r}')

    completed_wfs = sum(1 for r in wf_rows if r['status'] == 'COMPLETED')
    verdict: Verdict = (
        'GREEN'
        if (completed_wfs == WORKFLOW_COUNT and not output_mismatches)
        else 'RED'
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
        verdict=verdict,
        calibrated=False,
        summary=(
            f'{completed_wfs}/{WORKFLOW_COUNT} workflows COMPLETED in '
            f'{round(t_done - t_pg_back, 2)}s after DB restart '
            f'(pg_down={round(t_pg_back - t_restart, 2)}s, '
            f'nodes_done_pre_restart={completed_before_restart}, '
            f'output_mismatches={len(output_mismatches)})'
        ),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        metrics={
            'workflow_count': WORKFLOW_COUNT,
            'completed_workflows': completed_wfs,
            'completed_before_restart': completed_before_restart,
            'pg_restart_s': round(t_pg_back - t_restart, 2),
            'recovery_after_pg_s': round(t_done - t_pg_back, 2),
            'output_mismatches': output_mismatches,
            'worker_running_after_restart': worker_after_pg.running,
            'reaper_running_after_restart': reaper_after_pg.running,
            'total_workflow_tasks': len(all_wf_task_ids),
        },
    )
    fault_env.verify_and_record(
        record,
        expected_task_ids=all_wf_task_ids,
        expected_workflow_ids=workflow_ids,
        reaper_settle_s=fault_env.timing.check_interval_s + 0.5,
    )
