"""Fault Row L36: Downstream ``reset_peer`` on task end and workflow phase-2 replies.

Exercises downstream TCP resets on ``worker-pg`` across all three worker
execution modes, a 64-row batch end, and multi-mode diamond workflows:

1. Task-end bursts (``toxicity=0.75`` downstream ``reset_peer`` with brief
   upstream coalescing latency on ``batch64_shared_async`` and pre-warmed worker
   pool connections):
   - ``isolated_burst`` (``ISOLATED`` x4)
   - ``shared_async_burst`` (``SHARED_ASYNC`` x4)
   - ``shared_thread_burst`` (``SHARED_THREAD`` x4)
   - ``batch64_shared_async`` (``SHARED_ASYNC`` x64, proving multi-row
     ``complete_plain_successes`` batch commit under active ``reset_peer``)
2. Workflow phase-2 burst (``toxicity=0.75`` downstream ``reset_peer`` across
   10 diamond workflows = 40 nodes, split into two waves so downstream
   dependents never call ``start_attempt`` during the active reset window):
   - Wave 1 (promote wave): 6 diamonds (3 ``SHARED_ASYNC`` + 3 ``SHARED_THREAD``
     ``step_a`` -> ``ISOLATED`` ``step_b``/``step_c``/``step_d``) while
     ``WORKER_ISOLATED_COUNT`` slot-holders keep newly promoted dependents
     queued until after ``reset_peer`` clears. Proves dependent advancement
     (``step_a.completed_at`` and ``step_b``/``step_c`` ``enqueued_at``)
     under active reset, with zero dependent starts during the window.
   - Wave 2 (isolated wave): 4 diamonds (``SHARED_ASYNC`` ``step_a`` ->
     ``ISOLATED`` ``step_b`` + held ``SHARED_ASYNC`` ``step_c`` -> ``ISOLATED``
     ``step_d``). Proves ``ISOLATED`` workflow node phase-1/phase-2 completion
     (``step_b.completed_at``) under active reset while ``step_c`` holds
     fan-in until clear.

Proves overlap strictly from public ``perennial.monitoring`` timestamps
(``TaskDetail.task_row.completed_at`` / ``enqueued_at`` / ``started_at``,
``WorkflowNodeSummary.completed_at``) against recorded wall-clock inject/clear
bounds, with Toxiproxy state and ``pg_stat_activity`` backend drops as
supporting evidence and ``perennial_run_phase2_pending`` strictly as a
diagnostic metric.
"""

from __future__ import annotations

import time
from typing import Any

import pytest

from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.l36_helpers import (
    L36_TASK_BURSTS,
    REAPER_SETTLE_MARGIN_S,
    TASK_RESET_TOXICITY,
    WORKFLOW_RESET_TOXICITY,
    PreFaultMarkerTimeout,
    WorkflowResetBoundError,
    run_task_end_burst,
    run_workflow_phase2_burst,
)
from faults.tier1.harness.report import RowRecord, Verdict
from faults.tier1.harness.verdicts import (
    L36Observation,
    L36TaskBurstObservation,
    L36WorkflowBurstObservation,
    decide_l36_verdict,
)
from faults.tier1.tests.conftest import FaultEnv


@pytest.mark.fault_row('L36')
@pytest.mark.asyncio(loop_scope='session')
async def test_l36_finalize_and_phase2_reply_reset(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    fault_label = (
        'Downstream reset_peer on worker-pg during finalize bursts '
        f'(ISOLATED, SHARED_ASYNC, SHARED_THREAD, 64-row batch; toxicity={TASK_RESET_TOXICITY:g}) '
        f'and multi-mode workflow phase-2 burst (toxicity={WORKFLOW_RESET_TOXICITY:g})'
    )
    invariant_label = (
        'Each result stored once with zero lost attempts or payloads; '
        'Wave 1 dependents advance once under reset, Wave 2 ISOLATED workflow '
        'nodes finish phase 1/2 under reset (fan-in held until clear), and worker stays up'
    )
    precondition_label = (
        'Idempotent finalize/phase-2 retries survive downstream reply TCP RST within core '
        'retry bounds (phase-1 sends repeat within the held span, 0.5s doubled to 5s, in '
        'core/worker/src/worker/end_write_span.rs; PHASE2_MAX_RETRIES=5, 0.5s..15s backoff in '
        'core/worker/src/worker/execution.rs)'
    )

    burst_metrics: list[dict[str, Any]] = []
    burst_obs: list[L36TaskBurstObservation] = []
    expected_task_ids: list[str] = []
    wf_metrics: dict[str, Any] | None = None
    wf_obs: L36WorkflowBurstObservation | None = None
    expected_workflow_ids: list[str] = []

    try:
        for spec in L36_TASK_BURSTS:
            m, o, tids = await run_task_end_burst(fault_env, spec)
            burst_metrics.append(m)
            burst_obs.append(o)
            expected_task_ids.extend(tids)

        wf_metrics, wf_obs, wf_tids, expected_workflow_ids = await run_workflow_phase2_burst(
            fault_env,
        )
        expected_task_ids.extend(wf_tids)
    except WorkflowResetBoundError as exc:
        fault_env.record_setup_failed(
            row='L36',
            fault=fault_label,
            invariant=invariant_label,
            clients='Python',
            precondition=precondition_label,
            reason=str(exc),
            duration_s=time.monotonic() - started,
            metrics={'task_bursts': burst_metrics, 'workflow_burst': wf_metrics},
        )
        return
    except PreFaultMarkerTimeout as exc:
        fault_env.record_not_exercised(
            row='L36',
            fault=fault_label,
            invariant=invariant_label,
            clients='Python',
            precondition=precondition_label,
            reason=f'Pre-fault ready marker wait timed out: {exc}',
            duration_s=time.monotonic() - started,
            metrics={'task_bursts': burst_metrics, 'workflow_burst': wf_metrics},
        )
        return

    decision = decide_l36_verdict(
        L36Observation(
            task_bursts=tuple(burst_obs),
            workflow_burst=wf_obs,
        ),
    )

    summary_parts = [
        (
            f"{m['case_id']}={m['completed_count']}/{m['batch_size']} "
            f"(overlapped={m['tasks_committed_in_window']}/{m['batch_size']}, "
            f"max_batch={m['max_same_commit_batch_in_window']}, "
            f"warmup_batch={m['warmup_max_same_commit_batch']}, "
            f"dropped_pg={m['dropped_backend_count']}, "
            f"crashed={m['worker_crashed_count']}, mismatch={m['payload_mismatch_count']})"
        )
        for m in burst_metrics
    ]
    assert wf_metrics is not None
    summary_parts.append(
        f"workflows={wf_metrics['completed_workflows']}/{wf_metrics['workflow_count']} "
        f"(toxicity={wf_metrics['toxicity']}, "
        f"tasks={wf_metrics['observed_total_tasks']}/{wf_metrics['expected_total_tasks']}, "
        f"promote_overlapped={wf_metrics['promote_workflows_overlapped']}/{wf_metrics['promote_workflow_count']}, "
        f"promote_pg={wf_metrics['promote_dropped_backend_count']}, "
        f"iso_overlapped={wf_metrics['iso_workflows_overlapped']}/{wf_metrics['iso_workflow_count']}, "
        f"iso_pg={wf_metrics['iso_dropped_backend_count']}, "
        f"deps_after_clear={wf_metrics['promote_dependents_started_after_clear'] and wf_metrics['iso_dependents_started_after_clear']}, "
        f"worker_up={wf_metrics['worker_running_after']})",
    )

    record = RowRecord(
        row='L36',
        fault=fault_label,
        invariant=invariant_label,
        clients='Python',
        precondition=precondition_label,
        verdict=decision.verdict,
        calibrated=False,
        summary='; '.join(summary_parts),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': fault_env.timing.name,
            'task_bursts': burst_metrics,
            'workflow_burst': wf_metrics,
        },
    )
    final_exit_expectation = (
        ExitExpectation.CLEAN_STOP
        if decision.verdict is not Verdict.INCONCLUSIVE
        else ExitExpectation.CLEAN_OR_FAIL_CLOSED
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=expected_task_ids,
        expected_workflow_ids=expected_workflow_ids,
        reaper_settle_s=fault_env.timing.check_interval_s + REAPER_SETTLE_MARGIN_S,
        final_exit_expectation=final_exit_expectation,
    )
