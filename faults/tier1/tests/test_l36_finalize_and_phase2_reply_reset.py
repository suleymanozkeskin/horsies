"""Fault Row L36: Downstream ``reset_peer`` on task end and workflow phase-2 replies.

Exercises downstream TCP resets on ``worker-pg`` across all three worker
execution modes, a 64-row batch end, and multi-mode diamond workflows:

1. Task-end bursts (``toxicity=1.0`` downstream ``reset_peer`` pulse on warm
   pooled connections right as task bodies return):
   - ``isolated_burst`` (``ISOLATED`` x4)
   - ``shared_async_burst`` (``SHARED_ASYNC`` x4)
   - ``shared_thread_burst`` (``SHARED_THREAD`` x4)
   - ``batch64_shared_async`` (``SHARED_ASYNC`` x64 simultaneous batch end)
2. Workflow phase-2 burst (``toxicity=0.5`` downstream ``reset_peer`` on warm
   prepared workflow statements across 10 diamond workflows = 40 nodes, split
   into two waves so newly-enqueued dependents never call ``start_attempt``
   during the active reset window):
   - Promote wave: 6 diamonds (3 ``SHARED_ASYNC`` + 3 ``SHARED_THREAD``
     ``step_a`` -> ``ISOLATED`` ``step_b``/``step_c``/``step_d``) while 4
     ``ISOLATED`` slot-holder tasks keep newly promoted dependents queued until
     after ``reset_peer`` clears.
   - Isolated wave: 4 diamonds (``SHARED_ASYNC`` ``step_a`` -> ``ISOLATED``
     ``step_b`` + held ``SHARED_ASYNC`` ``step_c`` -> ``ISOLATED`` ``step_d``)
     so all 4 ``ISOLATED`` workflow nodes complete phase 1 and phase 2 under
     ``reset_peer`` while ``step_c`` holds fan-in promotion until clear.

Proves every reset strictly from external observables (Toxiproxy proxy state,
``pg_stat_activity`` dropped ``fault_worker`` backend PIDs, runtime loop/thread
execution-mode markers, pre-clear committed task/dependent progress, and public
``TaskHandle`` / ``WorkflowHandle`` / ``horsies.monitoring`` APIs).
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import Any, Final, assert_never
from uuid import UUID

import pytest

from horsies import OnError, Succeeded, TaskHandle, TaskNode, WorkflowHandle, WorkflowSpec, is_ok
from horsies.monitoring import TaskDetail

from faults.tier1.app import instance
from faults.tier1.app.instance import (
    app,
    fault_l36_end_isolated,
    fault_l36_end_shared_async,
    fault_l36_end_shared_thread,
    fault_l36_wf_join,
    fault_l36_wf_step_isolated,
    fault_l36_wf_step_shared_async,
    fault_l36_wf_step_shared_thread,
)
from faults.tier1.harness.db import fetch_phase2_pending_count, list_app_backend_pids
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import (
    list_task_ids_by_name,
    read_task_detail,
    read_workflow_detail,
    require_task_detail,
    wait_task_handle_detail,
    wait_workflow_handle_detail,
)
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import (
    L36Observation,
    L36TaskBurstObservation,
    L36WorkflowBurstObservation,
    TaskExecutionKind,
    decide_l36_verdict,
    execution_mode_matches_marker,
)
from faults.tier1.tests.conftest import FaultEnv

HOLD_TIMEOUT_S: Final = 60.0
MARKER_READY_TIMEOUT_S: Final = 45.0
MARKER_RETURNING_TIMEOUT_S: Final = 20.0
BATCH_IO_CONCURRENCY: Final = 16
BATCH_WARMUP_SIZE: Final = 4
BATCH_WARMUP_ROUNDS: Final = 2
BATCH_RETURNING_SPREAD_MAX_MS: Final = 1_000.0
TASK_RESET_TOXICITY: Final = 1.0
TASK_RESET_PULSE_MAX_S: Final = 1.2
TASK_RESET_POLL_S: Final = 0.05
POST_PROVEN_SETTLE_S: Final = 0.15
POST_CLEAR_BACKEND_SETTLE_S: Final = 0.1
TASK_WAIT_MIN_S: Final = 60.0
TASK_WAIT_MARGIN_S: Final = 45.0
WORKFLOW_RESET_TOXICITY: Final = 0.5
WORKFLOW_RESET_WINDOW_S: Final = 1.5
WORKFLOW_RESET_POLL_S: Final = 0.05
WORKFLOW_WAIT_MIN_S: Final = 90.0
WORKFLOW_WAIT_MARGIN_S: Final = 45.0
WORKFLOW_REAPER_CYCLES: Final = 3
REAPER_SETTLE_MARGIN_S: Final = 0.5
NODES_PER_DIAMOND: Final = 4
ISOLATED_SLOT_COUNT: Final = 4
WORKFLOW_PROMOTE_TOXIC_NAME: Final = 'l36_wf_promote_rst'
WORKFLOW_ISO_TOXIC_NAME: Final = 'l36_wf_iso_rst'


class _PreFaultMarkerTimeout(RuntimeError):
    """Raised when pre-fault ready markers do not appear within the timeout."""


@dataclass(frozen=True, slots=True)
class L36TaskBurstSpec:
    case_id: str
    execution_mode: TaskExecutionKind
    batch_size: int
    toxicity: float = TASK_RESET_TOXICITY


@dataclass(frozen=True, slots=True)
class L36PromoteWorkflowItem:
    wf_label: str
    step_a_mode: TaskExecutionKind


L36_TASK_BURSTS: Final[tuple[L36TaskBurstSpec, ...]] = (
    L36TaskBurstSpec('isolated_burst', TaskExecutionKind.ISOLATED, 4),
    L36TaskBurstSpec('shared_async_burst', TaskExecutionKind.SHARED_ASYNC, 4),
    L36TaskBurstSpec('shared_thread_burst', TaskExecutionKind.SHARED_THREAD, 4),
    L36TaskBurstSpec('batch64_shared_async', TaskExecutionKind.SHARED_ASYNC, 64),
)

L36_PROMOTE_WORKFLOWS: Final[tuple[L36PromoteWorkflowItem, ...]] = (
    L36PromoteWorkflowItem('wf_async_0', TaskExecutionKind.SHARED_ASYNC),
    L36PromoteWorkflowItem('wf_async_1', TaskExecutionKind.SHARED_ASYNC),
    L36PromoteWorkflowItem('wf_async_2', TaskExecutionKind.SHARED_ASYNC),
    L36PromoteWorkflowItem('wf_thread_0', TaskExecutionKind.SHARED_THREAD),
    L36PromoteWorkflowItem('wf_thread_1', TaskExecutionKind.SHARED_THREAD),
    L36PromoteWorkflowItem('wf_thread_2', TaskExecutionKind.SHARED_THREAD),
)

L36_ISO_WORKFLOW_LABELS: Final[tuple[str, ...]] = (
    'wf_iso_0',
    'wf_iso_1',
    'wf_iso_2',
    'wf_iso_3',
)


def _verify_reset_toxic_active(env: FaultEnv, *, toxic_name: str) -> bool:
    """Confirm via Toxiproxy API that downstream ``reset_peer`` is active on ``worker-pg``."""
    proxy = env.toxiproxy.get_proxy('worker-pg')
    return any(
        t.get('name') == toxic_name
        and t.get('type') == 'reset_peer'
        and t.get('stream') == 'downstream'
        for t in proxy.get('toxics', [])
    )


async def _send_task_burst(
    spec: L36TaskBurstSpec,
    *,
    run_id: str,
) -> tuple[list[TaskHandle[Any, Any]], list[str], list[str]]:
    """Send ``spec.batch_size`` tasks in ``spec.execution_mode`` and return handles and markers."""
    sem = asyncio.Semaphore(BATCH_IO_CONCURRENCY)

    async def _send_one(idx: int) -> TaskHandle[Any, Any]:
        async with sem:
            match spec.execution_mode:
                case TaskExecutionKind.ISOLATED:
                    sent = await fault_l36_end_isolated.send_async(
                        run_id=run_id,
                        case_id=spec.case_id,
                        item_idx=idx,
                        hold_timeout_s=HOLD_TIMEOUT_S,
                    )
                case TaskExecutionKind.SHARED_ASYNC:
                    sent = await fault_l36_end_shared_async.send_async(
                        run_id=run_id,
                        case_id=spec.case_id,
                        item_idx=idx,
                        hold_timeout_s=HOLD_TIMEOUT_S,
                    )
                case TaskExecutionKind.SHARED_THREAD:
                    sent = await fault_l36_end_shared_thread.send_async(
                        run_id=run_id,
                        case_id=spec.case_id,
                        item_idx=idx,
                        hold_timeout_s=HOLD_TIMEOUT_S,
                    )
                case _ as unreachable:
                    assert_never(unreachable)
            assert is_ok(sent), sent
            return sent.ok_value

    handles = list(await asyncio.gather(*(_send_one(i) for i in range(spec.batch_size))))
    ready_names = [f'{spec.case_id}_{i:02d}_ready.json' for i in range(spec.batch_size)]
    returning_names = [f'{spec.case_id}_{i:02d}_returning.json' for i in range(spec.batch_size)]
    return handles, ready_names, returning_names


async def _poll_completed_subset(
    handles: list[TaskHandle[Any, Any]],
    completed_ids: set[str],
    *,
    deadline: float,
) -> None:
    """Count handles already committed ``COMPLETED`` in Postgres without overrunning ``deadline``."""
    pending = [h for h in handles if str(h.task_id) not in completed_ids]
    if not pending:
        return
    sem = asyncio.Semaphore(BATCH_IO_CONCURRENCY)

    async def _check_one(handle: TaskHandle[Any, Any]) -> None:
        async with sem:
            if time.monotonic() >= deadline:
                return
            found = await read_task_detail(instance.app, handle.task_id)
            if found is not None and found.task_row.status == 'COMPLETED':
                completed_ids.add(str(handle.task_id))

    await asyncio.gather(*(_check_one(h) for h in pending))


async def _warmup_batch_finalize_statement(
    env: FaultEnv,
    *,
    run_id: str,
    case_id: str,
) -> list[str]:
    """Warm up the batch finalize prepared statement on active worker pool connections."""
    warmup_task_ids: list[str] = []
    for round_idx in range(BATCH_WARMUP_ROUNDS):
        warmup_case = f'{case_id}_warmup_{round_idx}'
        warmup_spec = L36TaskBurstSpec(
            warmup_case,
            TaskExecutionKind.SHARED_ASYNC,
            BATCH_WARMUP_SIZE,
        )
        handles, ready_names, _ = await _send_task_burst(warmup_spec, run_id=run_id)
        warmup_task_ids.extend(str(h.task_id) for h in handles)
        try:
            env.wait_all_markers(run_id, ready_names, timeout_s=MARKER_READY_TIMEOUT_S)
        except TimeoutError as exc:
            env.write_gate(run_id, f'{warmup_case}_go')
            raise _PreFaultMarkerTimeout(f'{warmup_case}: {exc}') from exc
        env.write_gate(run_id, f'{warmup_case}_go')
        await asyncio.gather(
            *(
                wait_task_handle_detail(instance.app, h, timeout_s=TASK_WAIT_MIN_S)
                for h in handles
            ),
        )
    return warmup_task_ids


async def _run_task_end_burst(
    env: FaultEnv,
    spec: L36TaskBurstSpec,
) -> tuple[dict[str, Any], L36TaskBurstObservation, list[str]]:
    env.clear_fault_injected()
    run_id = env.new_run_id(f'l36_{spec.case_id}')
    # Keep reaper stopped during the burst so 100% of tasks execute through worker -> worker-pg.
    await env.start_worker_ready()

    warmup_task_ids: list[str] = []
    if spec.batch_size > BATCH_WARMUP_SIZE and spec.execution_mode is TaskExecutionKind.SHARED_ASYNC:
        warmup_task_ids = await _warmup_batch_finalize_statement(
            env,
            run_id=run_id,
            case_id=spec.case_id,
        )

    handles, ready_names, returning_names = await _send_task_burst(spec, run_id=run_id)
    task_ids = [str(h.task_id) for h in handles]

    try:
        ready_markers = env.wait_all_markers(
            run_id,
            ready_names,
            timeout_s=MARKER_READY_TIMEOUT_S,
        )
    except TimeoutError as exc:
        env.write_gate(run_id, f'{spec.case_id}_go')
        raise _PreFaultMarkerTimeout(f'{spec.case_id}: {exc}') from exc

    expected_ready_by_name = dict(zip(ready_names, task_ids, strict=True))
    ready_ids_match = len(ready_markers) == len(ready_names) and all(
        str(ready_markers[name].get('task_id', '')) == expected_tid
        for name, expected_tid in expected_ready_by_name.items()
    )
    child_pids = sorted({int(m['pid']) for m in ready_markers.values()})
    markers_mode_ok = all(
        execution_mode_matches_marker(spec.execution_mode, m)
        for m in ready_markers.values()
    )
    shared_process_ok = (
        spec.execution_mode is TaskExecutionKind.ISOLATED or len(child_pids) == 1
    )
    mode_proven = markers_mode_ok and shared_process_ok

    pre_backend_pids = list_app_backend_pids(env.direct_db_url, application_name='fault_worker')
    seen_backend_pids = set(pre_backend_pids)
    dropped_backend_pids: set[int] = set()
    completed_during_reset: set[str] = set()
    returning_ts_walls: list[float] = []
    returning_ids_match = False
    returning_timed_out = False
    toxic_name = f'l36_{spec.case_id}_rst'
    toxic_proven_initial = False
    toxic_proven_after_returning = False
    toxic_proven_before_clear = False

    t_inject = time.monotonic()
    try:
        env.toxiproxy.add_reset_peer(
            'worker-pg',
            timeout_ms=0,
            stream='downstream',
            name=toxic_name,
            toxicity=spec.toxicity,
        )
        toxic_proven_initial = _verify_reset_toxic_active(env, toxic_name=toxic_name)
        env.mark_fault_injected(
            f'L36 {spec.case_id} ({spec.execution_mode.value}x{spec.batch_size} downstream reset_peer)',
        )

        env.write_gate(run_id, f'{spec.case_id}_go')
        try:
            ret_markers = env.wait_all_markers(
                run_id,
                returning_names,
                timeout_s=MARKER_RETURNING_TIMEOUT_S,
            )
        except TimeoutError:
            returning_timed_out = True
        else:
            expected_ret_by_name = dict(zip(returning_names, task_ids, strict=True))
            returning_ids_match = len(ret_markers) == len(returning_names) and all(
                str(ret_markers[name].get('task_id', '')) == expected_tid
                for name, expected_tid in expected_ret_by_name.items()
            )
            returning_ts_walls = [float(m['ts_wall']) for m in ret_markers.values()]
            toxic_proven_after_returning = _verify_reset_toxic_active(env, toxic_name=toxic_name)

            pulse_deadline = time.monotonic() + TASK_RESET_PULSE_MAX_S
            while time.monotonic() < pulse_deadline:
                current_pids = list_app_backend_pids(
                    env.direct_db_url,
                    application_name='fault_worker',
                )
                seen_backend_pids |= current_pids
                dropped_backend_pids |= seen_backend_pids - current_pids
                await _poll_completed_subset(
                    handles,
                    completed_during_reset,
                    deadline=pulse_deadline,
                )
                if dropped_backend_pids and completed_during_reset:
                    remaining = pulse_deadline - time.monotonic()
                    if remaining > 0.0:
                        await asyncio.sleep(min(POST_PROVEN_SETTLE_S, remaining))
                    break
                remaining = pulse_deadline - time.monotonic()
                if remaining > 0.0:
                    await asyncio.sleep(min(TASK_RESET_POLL_S, remaining))

            current_pids = list_app_backend_pids(
                env.direct_db_url,
                application_name='fault_worker',
            )
            seen_backend_pids |= current_pids
            dropped_backend_pids |= seen_backend_pids - current_pids
            toxic_proven_before_clear = _verify_reset_toxic_active(env, toxic_name=toxic_name)
    finally:
        env.toxiproxy.clear_toxics('worker-pg')

    t_clear = time.monotonic()
    await asyncio.sleep(POST_CLEAR_BACKEND_SETTLE_S)
    post_clear_pids = list_app_backend_pids(env.direct_db_url, application_name='fault_worker')
    dropped_backend_pids |= pre_backend_pids - post_clear_pids

    wait_bound_s = max(
        TASK_WAIT_MIN_S,
        env.timing.running_stale_s + TASK_WAIT_MARGIN_S,
    )
    sem = asyncio.Semaphore(BATCH_IO_CONCURRENCY)

    async def _wait_one(idx: int, handle: TaskHandle[Any, Any]) -> tuple[int, Any, TaskDetail]:
        async with sem:
            read, detail = await wait_task_handle_detail(
                instance.app,
                handle,
                timeout_s=wait_bound_s,
            )
            return idx, read, detail

    settled = await asyncio.gather(*(_wait_one(i, h) for i, h in enumerate(handles)))
    t_done = time.monotonic()

    completed_count = 0
    failed_count = 0
    worker_crashed_count = 0
    payload_mismatch_count = 0
    max_attempts = 0
    for idx, read, detail in settled:
        if detail.task_row.status == 'COMPLETED':
            completed_count += 1
        else:
            failed_count += 1
            if detail.task_row.error_code == 'WORKER_CRASHED':
                worker_crashed_count += 1
        expected_val = f'l36_ok:{spec.case_id}:{idx}'
        if not (
            is_ok(read)
            and isinstance(read.ok_value, Succeeded)
            and read.ok_value.value == expected_val
        ):
            payload_mismatch_count += 1
        max_attempts = max(max_attempts, len(detail.attempts))

    returning_spread_ms = (
        round((max(returning_ts_walls) - min(returning_ts_walls)) * 1_000.0, 2)
        if len(returning_ts_walls) > 1
        else 0.0
    )
    marker_ids_match_sent = ready_ids_match and returning_ids_match
    worker_state = env.docker.inspect('worker')

    metrics: dict[str, Any] = {
        'case_id': spec.case_id,
        'execution_mode': spec.execution_mode.value,
        'batch_size': spec.batch_size,
        'toxicity': spec.toxicity,
        'toxic_proven_initial': toxic_proven_initial,
        'toxic_proven_after_returning': toxic_proven_after_returning,
        'toxic_proven_before_clear': toxic_proven_before_clear,
        'mode_proven': mode_proven,
        'marker_ids_match_sent': marker_ids_match_sent,
        'returning_timed_out': returning_timed_out,
        'returning_spread_ms': returning_spread_ms,
        'max_returning_spread_ms': BATCH_RETURNING_SPREAD_MAX_MS,
        'child_pids': child_pids,
        'pre_backend_pids': sorted(pre_backend_pids),
        'dropped_backend_pids': sorted(dropped_backend_pids),
        'dropped_backend_count': len(dropped_backend_pids),
        'committed_while_reset_active': len(completed_during_reset),
        'completed_count': completed_count,
        'failed_count': failed_count,
        'worker_crashed_count': worker_crashed_count,
        'payload_mismatch_count': payload_mismatch_count,
        'max_attempts': max_attempts,
        'pulse_s': round(t_clear - t_inject, 3),
        'drain_after_clear_s': round(t_done - t_clear, 2),
        'worker_running_after': worker_state.running,
        'worker_exit_code': worker_state.exit_code,
    }
    obs = L36TaskBurstObservation(
        case_id=spec.case_id,
        execution_mode=spec.execution_mode,
        batch_size=spec.batch_size,
        toxic_proven_initial=toxic_proven_initial,
        toxic_proven_after_returning=toxic_proven_after_returning,
        toxic_proven_before_clear=toxic_proven_before_clear,
        mode_proven=mode_proven,
        marker_ids_match_sent=marker_ids_match_sent,
        returning_spread_ms=returning_spread_ms,
        max_returning_spread_ms=BATCH_RETURNING_SPREAD_MAX_MS,
        dropped_backend_count=len(dropped_backend_pids),
        committed_while_reset_active=len(completed_during_reset),
        completed_count=completed_count,
        failed_count=failed_count,
        worker_crashed_count=worker_crashed_count,
        payload_mismatch_count=payload_mismatch_count,
        max_attempts=max_attempts,
        worker_running_after=worker_state.running,
    )
    return metrics, obs, [*warmup_task_ids, *task_ids]


def _build_l36_promote_diamond(
    item: L36PromoteWorkflowItem,
    *,
    run_id: str,
    step_a_gate: str,
) -> WorkflowSpec[str]:
    """Build a 4-node diamond whose ``step_a`` runs in ``item.step_a_mode`` and promotes ``ISOLATED`` dependents."""
    match item.step_a_mode:
        case TaskExecutionKind.SHARED_ASYNC:
            step_a_fn: Any = fault_l36_wf_step_shared_async
            def_key = 'faults.tier1.l36.diamond.promote.shared_async.v1'
        case TaskExecutionKind.SHARED_THREAD:
            step_a_fn = fault_l36_wf_step_shared_thread
            def_key = 'faults.tier1.l36.diamond.promote.shared_thread.v1'
        case TaskExecutionKind.ISOLATED:
            raise ValueError('promote wave step_a_mode must be a shared mode')
        case _ as unreachable:
            assert_never(unreachable)

    node_a = TaskNode(
        function=step_a_fn,
        kwargs={
            'run_id': run_id,
            'wf_label': item.wf_label,
            'step': 'A',
            'gate_name': step_a_gate,
            'sleep_ms': 0,
            'hold_timeout_s': HOLD_TIMEOUT_S,
        },
        node_id='step_a',
    )
    node_b = TaskNode(
        function=fault_l36_wf_step_isolated,
        kwargs={
            'run_id': run_id,
            'wf_label': item.wf_label,
            'step': 'B',
            'gate_name': '',
            'sleep_ms': 0,
            'hold_timeout_s': HOLD_TIMEOUT_S,
        },
        waits_for=[node_a],
        node_id='step_b',
    )
    node_c = TaskNode(
        function=fault_l36_wf_step_isolated,
        kwargs={
            'run_id': run_id,
            'wf_label': item.wf_label,
            'step': 'C',
            'gate_name': '',
            'sleep_ms': 0,
            'hold_timeout_s': HOLD_TIMEOUT_S,
        },
        waits_for=[node_a],
        node_id='step_c',
    )
    node_d = TaskNode(
        function=fault_l36_wf_join,
        kwargs={'wf_label': item.wf_label},
        waits_for=[node_b, node_c],
        args_from={'left': node_b, 'right': node_c},
        node_id='step_d',
    )
    return app.workflow(
        name=f'fault_l36_{item.wf_label}',
        nodes=[node_a, node_b, node_c, node_d],
        on_error=OnError.FAIL,
        output=node_d,
        definition_key=def_key,
    )


def _build_l36_isolated_step_diamond(
    *,
    wf_label: str,
    run_id: str,
    step_b_gate: str,
    step_c_gate: str,
) -> WorkflowSpec[str]:
    """Build a 4-node diamond where ``step_b`` is ``ISOLATED`` and ``step_c`` holds fan-in until clear."""
    node_a = TaskNode(
        function=fault_l36_wf_step_shared_async,
        kwargs={
            'run_id': run_id,
            'wf_label': wf_label,
            'step': 'A',
            'gate_name': '',
            'sleep_ms': 0,
            'hold_timeout_s': HOLD_TIMEOUT_S,
        },
        node_id='step_a',
    )
    node_b = TaskNode(
        function=fault_l36_wf_step_isolated,
        kwargs={
            'run_id': run_id,
            'wf_label': wf_label,
            'step': 'B',
            'gate_name': step_b_gate,
            'sleep_ms': 0,
            'hold_timeout_s': HOLD_TIMEOUT_S,
        },
        waits_for=[node_a],
        node_id='step_b',
    )
    node_c = TaskNode(
        function=fault_l36_wf_step_shared_async,
        kwargs={
            'run_id': run_id,
            'wf_label': wf_label,
            'step': 'C',
            'gate_name': step_c_gate,
            'sleep_ms': 0,
            'hold_timeout_s': HOLD_TIMEOUT_S,
        },
        waits_for=[node_a],
        node_id='step_c',
    )
    node_d = TaskNode(
        function=fault_l36_wf_join,
        kwargs={'wf_label': wf_label},
        waits_for=[node_b, node_c],
        args_from={'left': node_b, 'right': node_c},
        node_id='step_d',
    )
    return app.workflow(
        name=f'fault_l36_{wf_label}',
        nodes=[node_a, node_b, node_c, node_d],
        on_error=OnError.FAIL,
        output=node_d,
        definition_key='faults.tier1.l36.diamond.isolated_step.v1',
    )


async def _warmup_workflow_statements(
    *,
    run_id: str,
) -> tuple[list[str], set[str]]:
    """Warm up workflow phase-1 and phase-2 prepared statements on worker pool connections."""
    warmup_items = (
        L36PromoteWorkflowItem('wf_warmup_async', TaskExecutionKind.SHARED_ASYNC),
        L36PromoteWorkflowItem('wf_warmup_thread', TaskExecutionKind.SHARED_THREAD),
    )
    warmup_handles: list[WorkflowHandle[str]] = []
    for item in warmup_items:
        spec = _build_l36_promote_diamond(item, run_id=run_id, step_a_gate='')
        res = await spec.start_async()
        assert is_ok(res), res
        warmup_handles.append(res.ok_value)

    settled = await asyncio.gather(
        *(
            wait_workflow_handle_detail(instance.app, handle, timeout_s=WORKFLOW_WAIT_MIN_S)
            for handle in warmup_handles
        ),
    )
    warmup_wf_ids = [str(handle.workflow_id) for handle in warmup_handles]
    for _, detail in settled:
        assert detail.run.status == 'COMPLETED', detail.run.status
    warmup_task_ids: set[str] = set()
    for task_name in (
        'fault_l36_wf_step_isolated',
        'fault_l36_wf_step_shared_async',
        'fault_l36_wf_step_shared_thread',
        'fault_l36_wf_join',
    ):
        warmup_task_ids.update(await list_task_ids_by_name(instance.app, task_name=task_name))
    return warmup_wf_ids, warmup_task_ids


async def _run_workflow_phase2_burst(
    env: FaultEnv,
) -> tuple[dict[str, Any], L36WorkflowBurstObservation, list[str], list[str]]:
    env.clear_fault_injected()
    run_id = env.new_run_id('l36_wf_phase2')
    # Keep reaper stopped so all phase-1 and phase-2 writes traverse worker -> worker-pg.
    await env.start_worker_ready()

    warmup_wf_ids, warmup_task_ids = await _warmup_workflow_statements(run_id=run_id)

    wait_bound_s = max(
        WORKFLOW_WAIT_MIN_S,
        env.timing.running_stale_s
        + env.timing.check_interval_s * WORKFLOW_REAPER_CYCLES
        + WORKFLOW_WAIT_MARGIN_S,
    )

    # ---- Wave 1: SHARED_ASYNC + SHARED_THREAD step_a promoting ISOLATED step_b/step_c ----
    # Occupy all 4 ISOLATED worker slots before fault so newly-promoted ISOLATED dependents
    # stay queued during the reset_peer window rather than hitting start_attempt reply resets.
    holder_spec = L36TaskBurstSpec('wf_iso_hold', TaskExecutionKind.ISOLATED, ISOLATED_SLOT_COUNT)
    holder_handles, holder_ready_names, _ = await _send_task_burst(holder_spec, run_id=run_id)
    holder_task_ids = [str(h.task_id) for h in holder_handles]

    promote_handles: list[tuple[L36PromoteWorkflowItem, WorkflowHandle[str]]] = []
    promote_wf_uuids: list[UUID] = []
    promote_wf_ids: list[str] = []

    promote_dropped_pids: set[int] = set()
    promote_pre_pids: set[int] = set()
    dependents_advanced_during_reset = 0
    promote_p2_max = 0
    promote_toxic_initial = False
    promote_toxic_before_clear = False
    promote_window_s = 0.0
    promote_drain_s = 0.0

    try:
        try:
            holder_ready = env.wait_all_markers(
                run_id,
                holder_ready_names,
                timeout_s=MARKER_READY_TIMEOUT_S,
            )
        except TimeoutError as exc:
            raise _PreFaultMarkerTimeout(f'workflow_promote_holders: {exc}') from exc

        holder_mode_ok = all(
            execution_mode_matches_marker(TaskExecutionKind.ISOLATED, m)
            for m in holder_ready.values()
        )

        for item in L36_PROMOTE_WORKFLOWS:
            spec = _build_l36_promote_diamond(
                item,
                run_id=run_id,
                step_a_gate='wf_promote_go',
            )
            res = await spec.start_async()
            assert is_ok(res), res
            promote_handles.append((item, res.ok_value))
            promote_wf_uuids.append(res.ok_value.workflow_id)
        promote_wf_ids = [str(wid) for wid in promote_wf_uuids]

        promote_ready_names = [f'{item.wf_label}_A_ready.json' for item in L36_PROMOTE_WORKFLOWS]
        try:
            promote_ready = env.wait_all_markers(
                run_id,
                promote_ready_names,
                timeout_s=MARKER_READY_TIMEOUT_S,
            )
        except TimeoutError as exc:
            env.write_gate(run_id, 'wf_promote_go')
            raise _PreFaultMarkerTimeout(f'workflow_promote_step_a: {exc}') from exc

        promote_step_a_mode_ok = all(
            execution_mode_matches_marker(
                item.step_a_mode,
                promote_ready[f'{item.wf_label}_A_ready.json'],
            )
            for item in L36_PROMOTE_WORKFLOWS
        )

        promote_pre_pids = list_app_backend_pids(env.direct_db_url, application_name='fault_worker')
        seen_pids = set(promote_pre_pids)
        expected_promote_deps = len(L36_PROMOTE_WORKFLOWS) * 2

        t_promote_inject = time.monotonic()
        try:
            env.toxiproxy.add_reset_peer(
                'worker-pg',
                timeout_ms=0,
                stream='downstream',
                name=WORKFLOW_PROMOTE_TOXIC_NAME,
                toxicity=WORKFLOW_RESET_TOXICITY,
            )
            promote_toxic_initial = _verify_reset_toxic_active(
                env,
                toxic_name=WORKFLOW_PROMOTE_TOXIC_NAME,
            )
            env.mark_fault_injected(
                f'L36 workflow promote wave downstream reset_peer (toxicity={WORKFLOW_RESET_TOXICITY})',
            )
            env.write_gate(run_id, 'wf_promote_go')

            window_deadline = time.monotonic() + WORKFLOW_RESET_WINDOW_S
            while time.monotonic() < window_deadline:
                current_pids = list_app_backend_pids(
                    env.direct_db_url,
                    application_name='fault_worker',
                )
                seen_pids |= current_pids
                promote_dropped_pids |= seen_pids - current_pids

                p2_count = fetch_phase2_pending_count(env.direct_db_url, promote_wf_ids)
                if p2_count > promote_p2_max:
                    promote_p2_max = p2_count

                wf_details = await asyncio.gather(
                    *(read_workflow_detail(instance.app, wid) for wid in promote_wf_uuids),
                )
                dep_adv = 0
                for detail in wf_details:
                    if detail is None:
                        continue
                    for node in detail.nodes:
                        if node.node_id in ('step_b', 'step_c') and node.node_status != 'PENDING':
                            dep_adv += 1
                if dep_adv > dependents_advanced_during_reset:
                    dependents_advanced_during_reset = dep_adv
                if promote_dropped_pids and dependents_advanced_during_reset >= expected_promote_deps:
                    remaining = window_deadline - time.monotonic()
                    if remaining > 0.0:
                        await asyncio.sleep(min(POST_PROVEN_SETTLE_S, remaining))
                    break
                remaining = window_deadline - time.monotonic()
                if remaining > 0.0:
                    await asyncio.sleep(min(WORKFLOW_RESET_POLL_S, remaining))

            current_pids = list_app_backend_pids(env.direct_db_url, application_name='fault_worker')
            seen_pids |= current_pids
            promote_dropped_pids |= seen_pids - current_pids
            promote_toxic_before_clear = _verify_reset_toxic_active(
                env,
                toxic_name=WORKFLOW_PROMOTE_TOXIC_NAME,
            )
        finally:
            env.toxiproxy.clear_toxics('worker-pg')

        t_promote_clear = time.monotonic()
        promote_window_s = round(t_promote_clear - t_promote_inject, 3)
        await asyncio.sleep(POST_CLEAR_BACKEND_SETTLE_S)
        post_clear_pids = list_app_backend_pids(env.direct_db_url, application_name='fault_worker')
        promote_dropped_pids |= promote_pre_pids - post_clear_pids
    finally:
        env.write_gate(run_id, 'wf_iso_hold_go')

    holder_settled = await asyncio.gather(
        *(
            wait_task_handle_detail(instance.app, h, timeout_s=wait_bound_s)
            for h in holder_handles
        ),
    )
    for _, holder_detail in holder_settled:
        assert holder_detail.task_row.status == 'COMPLETED', holder_detail.task_row.status

    promote_results = await asyncio.gather(
        *(
            wait_workflow_handle_detail(instance.app, handle, timeout_s=wait_bound_s)
            for _, handle in promote_handles
        ),
    )
    promote_drain_s = round(time.monotonic() - t_promote_clear, 2)

    # ---- Wave 2: ISOLATED step_b finishing phase 1 + phase 2 while step_c holds fan-in ----
    iso_handles: list[tuple[str, WorkflowHandle[str]]] = []
    iso_wf_uuids: list[UUID] = []
    for label in L36_ISO_WORKFLOW_LABELS:
        spec = _build_l36_isolated_step_diamond(
            wf_label=label,
            run_id=run_id,
            step_b_gate='wf_iso_b_go',
            step_c_gate='wf_iso_c_go',
        )
        res = await spec.start_async()
        assert is_ok(res), res
        iso_handles.append((label, res.ok_value))
        iso_wf_uuids.append(res.ok_value.workflow_id)
    iso_wf_ids = [str(wid) for wid in iso_wf_uuids]

    iso_dropped_pids: set[int] = set()
    iso_pre_pids: set[int] = set()
    iso_nodes_completed_during_reset = 0
    iso_p2_max = 0
    iso_toxic_initial = False
    iso_toxic_before_clear = False
    iso_window_s = 0.0
    iso_drain_s = 0.0

    try:
        iso_ready_names = [
            *(f'{label}_B_ready.json' for label in L36_ISO_WORKFLOW_LABELS),
            *(f'{label}_C_ready.json' for label in L36_ISO_WORKFLOW_LABELS),
        ]
        try:
            iso_ready = env.wait_all_markers(
                run_id,
                iso_ready_names,
                timeout_s=MARKER_READY_TIMEOUT_S,
            )
        except TimeoutError as exc:
            env.write_gate(run_id, 'wf_iso_b_go')
            raise _PreFaultMarkerTimeout(f'workflow_iso_step_b_c: {exc}') from exc

        iso_step_b_mode_ok = all(
            execution_mode_matches_marker(
                TaskExecutionKind.ISOLATED,
                iso_ready[f'{label}_B_ready.json'],
            )
            and execution_mode_matches_marker(
                TaskExecutionKind.SHARED_ASYNC,
                iso_ready[f'{label}_C_ready.json'],
            )
            for label in L36_ISO_WORKFLOW_LABELS
        )

        iso_pre_pids = list_app_backend_pids(env.direct_db_url, application_name='fault_worker')
        seen_iso_pids = set(iso_pre_pids)
        expected_iso_done = len(L36_ISO_WORKFLOW_LABELS)

        t_iso_inject = time.monotonic()
        try:
            env.toxiproxy.add_reset_peer(
                'worker-pg',
                timeout_ms=0,
                stream='downstream',
                name=WORKFLOW_ISO_TOXIC_NAME,
                toxicity=WORKFLOW_RESET_TOXICITY,
            )
            iso_toxic_initial = _verify_reset_toxic_active(
                env,
                toxic_name=WORKFLOW_ISO_TOXIC_NAME,
            )
            env.mark_fault_injected(
                f'L36 workflow isolated wave downstream reset_peer (toxicity={WORKFLOW_RESET_TOXICITY})',
            )
            env.write_gate(run_id, 'wf_iso_b_go')

            window_deadline = time.monotonic() + WORKFLOW_RESET_WINDOW_S
            while time.monotonic() < window_deadline:
                current_pids = list_app_backend_pids(
                    env.direct_db_url,
                    application_name='fault_worker',
                )
                seen_iso_pids |= current_pids
                iso_dropped_pids |= seen_iso_pids - current_pids

                p2_count = fetch_phase2_pending_count(env.direct_db_url, iso_wf_ids)
                if p2_count > iso_p2_max:
                    iso_p2_max = p2_count

                wf_details = await asyncio.gather(
                    *(read_workflow_detail(instance.app, wid) for wid in iso_wf_uuids),
                )
                done_b = 0
                for detail in wf_details:
                    if detail is None:
                        continue
                    for node in detail.nodes:
                        if node.node_id == 'step_b' and node.node_status == 'COMPLETED':
                            done_b += 1
                if done_b > iso_nodes_completed_during_reset:
                    iso_nodes_completed_during_reset = done_b
                if iso_dropped_pids and iso_nodes_completed_during_reset >= expected_iso_done:
                    remaining = window_deadline - time.monotonic()
                    if remaining > 0.0:
                        await asyncio.sleep(min(POST_PROVEN_SETTLE_S, remaining))
                    break
                remaining = window_deadline - time.monotonic()
                if remaining > 0.0:
                    await asyncio.sleep(min(WORKFLOW_RESET_POLL_S, remaining))

            current_pids = list_app_backend_pids(env.direct_db_url, application_name='fault_worker')
            seen_iso_pids |= current_pids
            iso_dropped_pids |= seen_iso_pids - current_pids
            iso_toxic_before_clear = _verify_reset_toxic_active(
                env,
                toxic_name=WORKFLOW_ISO_TOXIC_NAME,
            )
        finally:
            env.toxiproxy.clear_toxics('worker-pg')

        t_iso_clear = time.monotonic()
        iso_window_s = round(t_iso_clear - t_iso_inject, 3)
        await asyncio.sleep(POST_CLEAR_BACKEND_SETTLE_S)
        post_clear_iso_pids = list_app_backend_pids(
            env.direct_db_url,
            application_name='fault_worker',
        )
        iso_dropped_pids |= iso_pre_pids - post_clear_iso_pids
    finally:
        env.write_gate(run_id, 'wf_iso_c_go')

    iso_results = await asyncio.gather(
        *(
            wait_workflow_handle_detail(instance.app, handle, timeout_s=wait_bound_s)
            for _, handle in iso_handles
        ),
    )
    iso_drain_s = round(time.monotonic() - t_iso_clear, 2)

    all_test_results: list[tuple[str, Any, Any]] = [
        (item.wf_label, read, wf_detail)
        for (item, _), (read, wf_detail) in zip(promote_handles, promote_results, strict=True)
    ] + [
        (label, read, wf_detail)
        for (label, _), (read, wf_detail) in zip(iso_handles, iso_results, strict=True)
    ]

    completed_workflows = 0
    output_mismatches: list[str] = []
    for label, read, wf_detail in all_test_results:
        if wf_detail.run.status == 'COMPLETED':
            completed_workflows += 1
        expected = f'{label}:joined:{label}:B+{label}:C'
        if not (
            is_ok(read)
            and isinstance(read.ok_value, Succeeded)
            and read.ok_value.value == expected
        ):
            output_mismatches.append(f'{label}: got={read!r} expected={expected!r}')

    pre_fault_mode_proven = holder_mode_ok and promote_step_a_mode_ok and iso_step_b_mode_ok
    post_fault_mode_proven = True
    for item in L36_PROMOTE_WORKFLOWS:
        for step in ('B', 'C'):
            marker = env.read_marker_if_exists(run_id, f'{item.wf_label}_{step}_mode.json')
            if marker is None or not execution_mode_matches_marker(
                TaskExecutionKind.ISOLATED,
                marker,
            ):
                post_fault_mode_proven = False
    for label in L36_ISO_WORKFLOW_LABELS:
        marker = env.read_marker_if_exists(run_id, f'{label}_A_mode.json')
        if marker is None or not execution_mode_matches_marker(
            TaskExecutionKind.SHARED_ASYNC,
            marker,
        ):
            post_fault_mode_proven = False

    all_wf_task_ids: list[str] = []
    for task_name in (
        'fault_l36_wf_step_isolated',
        'fault_l36_wf_step_shared_async',
        'fault_l36_wf_step_shared_thread',
        'fault_l36_wf_join',
    ):
        all_wf_task_ids.extend(await list_task_ids_by_name(instance.app, task_name=task_name))

    test_wf_task_ids = [tid for tid in all_wf_task_ids if tid not in warmup_task_ids]
    task_details = await asyncio.gather(
        *(require_task_detail(instance.app, UUID(tid)) for tid in test_wf_task_ids),
    )
    failed_task_count = 0
    worker_crashed_count = 0
    max_task_attempts = 0
    for td in task_details:
        if td.task_row.status != 'COMPLETED':
            failed_task_count += 1
            if td.task_row.error_code == 'WORKER_CRASHED':
                worker_crashed_count += 1
        max_task_attempts = max(max_task_attempts, len(td.attempts))

    worker_state = env.docker.inspect('worker')
    workflow_count = len(L36_PROMOTE_WORKFLOWS) + len(L36_ISO_WORKFLOW_LABELS)
    expected_total_tasks = workflow_count * NODES_PER_DIAMOND
    toxic_proven_initial = promote_toxic_initial and iso_toxic_initial
    toxic_proven_before_clear = promote_toxic_before_clear and iso_toxic_before_clear

    metrics: dict[str, Any] = {
        'workflow_count': workflow_count,
        'expected_total_tasks': expected_total_tasks,
        'observed_total_tasks': len(test_wf_task_ids),
        'toxicity': WORKFLOW_RESET_TOXICITY,
        'toxic_proven_initial': toxic_proven_initial,
        'toxic_proven_before_clear': toxic_proven_before_clear,
        'pre_fault_mode_proven': pre_fault_mode_proven,
        'post_fault_mode_proven': post_fault_mode_proven,
        'holder_mode_ok': holder_mode_ok,
        'promote_step_a_mode_ok': promote_step_a_mode_ok,
        'iso_step_b_mode_ok': iso_step_b_mode_ok,
        'promote_pre_backend_pids': sorted(promote_pre_pids),
        'promote_dropped_backend_pids': sorted(promote_dropped_pids),
        'promote_dropped_backend_count': len(promote_dropped_pids),
        'dependents_advanced_during_reset': dependents_advanced_during_reset,
        'promote_phase2_pending_seen_max': promote_p2_max,
        'promote_reset_window_s': promote_window_s,
        'promote_drain_after_clear_s': promote_drain_s,
        'iso_pre_backend_pids': sorted(iso_pre_pids),
        'iso_dropped_backend_pids': sorted(iso_dropped_pids),
        'iso_dropped_backend_count': len(iso_dropped_pids),
        'iso_nodes_completed_during_reset': iso_nodes_completed_during_reset,
        'iso_phase2_pending_seen_max': iso_p2_max,
        'iso_reset_window_s': iso_window_s,
        'iso_drain_after_clear_s': iso_drain_s,
        'completed_workflows': completed_workflows,
        'output_mismatches': output_mismatches,
        'failed_task_count': failed_task_count,
        'worker_crashed_count': worker_crashed_count,
        'max_task_attempts': max_task_attempts,
        'worker_running_after': worker_state.running,
        'worker_exit_code': worker_state.exit_code,
    }
    obs = L36WorkflowBurstObservation(
        workflow_count=workflow_count,
        expected_total_tasks=expected_total_tasks,
        observed_total_tasks=len(test_wf_task_ids),
        toxic_proven_initial=toxic_proven_initial,
        toxic_proven_before_clear=toxic_proven_before_clear,
        pre_fault_mode_proven=pre_fault_mode_proven,
        post_fault_mode_proven=post_fault_mode_proven,
        promote_dropped_backend_count=len(promote_dropped_pids),
        iso_dropped_backend_count=len(iso_dropped_pids),
        dependents_advanced_during_reset=dependents_advanced_during_reset,
        promote_phase2_pending_seen_max=promote_p2_max,
        iso_nodes_completed_during_reset=iso_nodes_completed_during_reset,
        iso_phase2_pending_seen_max=iso_p2_max,
        completed_workflows=completed_workflows,
        output_mismatch_count=len(output_mismatches),
        failed_task_count=failed_task_count,
        worker_crashed_count=worker_crashed_count,
        max_task_attempts=max_task_attempts,
        worker_running_after=worker_state.running,
    )
    all_expected_task_ids = [*holder_task_ids, *all_wf_task_ids]
    all_expected_wf_ids = [*warmup_wf_ids, *promote_wf_ids, *iso_wf_ids]
    return metrics, obs, all_expected_task_ids, all_expected_wf_ids


@pytest.mark.fault_row('L36')
@pytest.mark.asyncio(loop_scope='session')
async def test_l36_finalize_and_phase2_reply_reset(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    fault_label = (
        'Downstream reset_peer on worker-pg during finalize bursts '
        '(ISOLATED, SHARED_ASYNC, SHARED_THREAD, 64-row batch) and multi-mode workflow phase-2 burst'
    )
    invariant_label = (
        'Each result stored once with zero WORKER_CRASHED or lost payloads; '
        'every workflow node and dependent advances once with worker staying up'
    )
    precondition_label = (
        'Idempotent phase-1/phase-2 retries survive downstream reply TCP RST within retry span'
    )

    burst_metrics: list[dict[str, Any]] = []
    burst_obs: list[L36TaskBurstObservation] = []
    expected_task_ids: list[str] = []
    wf_metrics: dict[str, Any] | None = None
    wf_obs: L36WorkflowBurstObservation | None = None
    expected_workflow_ids: list[str] = []

    try:
        for spec in L36_TASK_BURSTS:
            m, o, tids = await _run_task_end_burst(fault_env, spec)
            burst_metrics.append(m)
            burst_obs.append(o)
            expected_task_ids.extend(tids)

        wf_metrics, wf_obs, wf_tids, expected_workflow_ids = await _run_workflow_phase2_burst(
            fault_env,
        )
        expected_task_ids.extend(wf_tids)
    except _PreFaultMarkerTimeout as exc:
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
            f"(dropped_pg={m['dropped_backend_count']}, "
            f"committed_rst={m['committed_while_reset_active']}, "
            f"crashed={m['worker_crashed_count']}, mismatch={m['payload_mismatch_count']})"
        )
        for m in burst_metrics
    ]
    assert wf_metrics is not None
    summary_parts.append(
        f"workflows={wf_metrics['completed_workflows']}/{wf_metrics['workflow_count']} "
        f"(tasks={wf_metrics['observed_total_tasks']}/{wf_metrics['expected_total_tasks']}, "
        f"promote_pg={wf_metrics['promote_dropped_backend_count']}, "
        f"dep_adv_rst={wf_metrics['dependents_advanced_during_reset']}, "
        f"iso_pg={wf_metrics['iso_dropped_backend_count']}, "
        f"iso_done_rst={wf_metrics['iso_nodes_completed_during_reset']}, "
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
    await fault_env.verify_and_record(
        record,
        expected_task_ids=expected_task_ids,
        expected_workflow_ids=expected_workflow_ids,
        reaper_settle_s=fault_env.timing.check_interval_s + REAPER_SETTLE_MARGIN_S,
        final_exit_expectation=ExitExpectation.CLEAN_STOP,
    )
