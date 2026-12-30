"""Helpers, specs, warmup, and public-timestamp overlap checks for Fault Row L36.

Keeps ``test_l36_finalize_and_phase2_reply_reset.py`` focused on row orchestration
and verdict recording while exposing pure public-timestamp overlap evaluators for
direct unit testing.
"""

from __future__ import annotations

import asyncio
import math
import time
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any, Final, assert_never
import perennial

from faults.tier1.app import instance
from faults.tier1.app.config import (
    ProfileTiming,
    WORKER_ISOLATED_COUNT,
    WORKER_SHARED_ASYNC_SEATS,
    WORKER_SHARED_THREAD_SEATS,
    end_send_wait_s,
    phase2_retry_delay_s,
)
from faults.tier1.app.instance import (
    L36DiamondInput,
    fault_l36_diamond_isolated_step,
    fault_l36_diamond_promote_async,
    fault_l36_diamond_promote_thread,
    fault_l36_end_isolated,
    fault_l36_end_shared_async,
    fault_l36_end_shared_thread,
)
from faults.tier1.harness.db import fetch_phase2_pending_count, list_app_backend_pids
from faults.tier1.harness.public_api import (
    TaskDetail,
    WorkflowRunDetail,
    db_uuid_of,
    list_task_ids_by_name,
    read_task_detail,
    read_workflow_detail,
    require_task_detail,
    wait_task_handle_detail,
    wait_workflow_handle_detail,
)

type _TaskRef = perennial.TaskRunRef[Any, Any, Any]
type _WorkflowRef = perennial.DurableRunRef[Any, Any, Any] | perennial.GraphRunRef[Any, Any]
type _WorkflowGraph = perennial.Graph[L36DiamondInput, str]
from faults.tier1.harness.verdicts import (
    L36_MIN_BATCH_COALESCED_ROWS,
    L36_MIN_TASK_OVERLAP_FRACTION,
    L36_MIN_WORKFLOW_OVERLAP_FRACTION,
    L36TaskBurstObservation,
    L36WorkflowBurstObservation,
    TaskExecutionKind,
    execution_mode_matches_marker,
)
from faults.tier1.tests.conftest import FaultEnv

HOLD_TIMEOUT_S: Final = 60.0
MARKER_READY_TIMEOUT_S: Final = 45.0
MARKER_RETURNING_TIMEOUT_S: Final = 20.0
BATCH_IO_CONCURRENCY: Final = 16
WARMUP_UPSTREAM_LATENCY_MS: Final = 80
POST_READY_WARMUP_LATENCY_MS: Final = 40
BURST_UPSTREAM_LATENCY_MS: Final = 0
BATCH64_UPSTREAM_LATENCY_MS: Final = 40
BATCH_RETURNING_SPREAD_MAX_MS: Final = 1_000.0
TASK_RESET_TOXICITY: Final = 0.75
TASK_RESET_PULSE_MAX_S: Final = 2.5
TASK_RESET_POLL_S: Final = 0.05
POST_PROVEN_SETTLE_S: Final = 0.15
POST_CLEAR_BACKEND_SETTLE_S: Final = 0.1
TASK_WAIT_MIN_S: Final = 60.0
TASK_WAIT_MARGIN_S: Final = 45.0
WORKFLOW_RESET_TOXICITY: Final = 0.75
# Reset window of each workflow wave: the end sends of one step under reset, plus a further time, plus a margin. A step
# sends its end again after each failed send (core/worker/src/worker/end_write_span.rs). The further time was the retry of a
# second phase of the 0.8 worker. The core has no such phase now, so it only makes the window longer.
L36_END_RESENDS_UNDER_RESET: Final = 5
L36_PHASE2_RETRIES_UNDER_RESET: Final = 2
L36_WINDOW_MARGIN_S: Final = 1.0
WORKFLOW_RESET_POLL_S: Final = 0.05
WORKFLOW_WAIT_MIN_S: Final = 90.0
WORKFLOW_WAIT_MARGIN_S: Final = 45.0
WORKFLOW_REAPER_CYCLES: Final = 3
REAPER_SETTLE_MARGIN_S: Final = 0.5
NODES_PER_DIAMOND: Final = 4
WORKFLOW_PROMOTE_TOXIC_NAME: Final = 'l36_wf_promote_rst'
WORKFLOW_ISO_TOXIC_NAME: Final = 'l36_wf_iso_rst'


class PreFaultMarkerTimeout(RuntimeError):
    """Raised when pre-fault ready markers do not appear within the timeout."""


class WorkflowResetBoundError(RuntimeError):
    """Raised before any fault when the derived reset window does not fit the profile."""


def l36_workflow_reset_bound_s(timing: ProfileTiming) -> float:
    """Reset window of one workflow wave in seconds for ``timing``. Pure.

    ``sum(end_send_wait_s(1..L36_END_RESENDS_UNDER_RESET))
    + sum(phase2_retry_delay_s(1..L36_PHASE2_RETRIES_UNDER_RESET)) + L36_WINDOW_MARGIN_S``.
    Raises ``WorkflowResetBoundError`` (naming both numbers) when the window is not below
    ``min(held_span_s, fail_closed_window_s)``: a held span would end or the worker would stop
    closed under the toxic, so the row would not test the reset.
    """
    bound_s = (
        sum(end_send_wait_s(n) for n in range(1, L36_END_RESENDS_UNDER_RESET + 1))
        + sum(phase2_retry_delay_s(n) for n in range(1, L36_PHASE2_RETRIES_UNDER_RESET + 1))
        + L36_WINDOW_MARGIN_S
    )
    ceiling_s = min(timing.held_span_s, timing.fail_closed_window_s)
    if bound_s >= ceiling_s:
        raise WorkflowResetBoundError(
            f'L36 reset window {bound_s:g}s is not below min(held_span, fail_closed_window)='
            f'{ceiling_s:g}s on profile {timing.name!r}',
        )
    return bound_s


@dataclass(frozen=True, slots=True)
class L36TaskBurstSpec:
    case_id: str
    execution_mode: TaskExecutionKind
    batch_size: int
    upstream_latency_ms: int = BURST_UPSTREAM_LATENCY_MS
    requires_batch_proof: bool = False
    toxicity: float = TASK_RESET_TOXICITY


@dataclass(frozen=True, slots=True)
class L36PromoteWorkflowItem:
    wf_label: str
    step_a_mode: TaskExecutionKind


L36_TASK_BURSTS: Final[tuple[L36TaskBurstSpec, ...]] = (
    L36TaskBurstSpec('isolated_burst', TaskExecutionKind.ISOLATED, 4),
    L36TaskBurstSpec('shared_async_burst', TaskExecutionKind.SHARED_ASYNC, 4),
    L36TaskBurstSpec('shared_thread_burst', TaskExecutionKind.SHARED_THREAD, 4),
    L36TaskBurstSpec(
        'batch64_shared_async',
        TaskExecutionKind.SHARED_ASYNC,
        64,
        upstream_latency_ms=BATCH64_UPSTREAM_LATENCY_MS,
        requires_batch_proof=True,
    ),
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


# --------------------------------------------------------------------------- #
# Pure public-timestamp overlap and batch-coalescing helpers
# --------------------------------------------------------------------------- #


def _in_wall_window(dt: datetime | None, *, start_wall: float, end_wall: float) -> bool:
    """Return True iff ``dt`` falls inside ``[start_wall, end_wall]`` (UTC epoch). Pure."""
    if dt is None:
        return False
    ts = dt.timestamp()
    return start_wall <= ts <= end_wall


def count_tasks_committed_in_window(
    details: Sequence[TaskDetail],
    *,
    start_wall: float,
    end_wall: float,
) -> int:
    """Count tasks whose public ``completed_at`` falls inside ``[start_wall, end_wall]``. Pure."""
    return sum(
        1
        for d in details
        if _in_wall_window(d.task_row.completed_at, start_wall=start_wall, end_wall=end_wall)
    )


def max_same_commit_batch(
    details: Sequence[TaskDetail],
    *,
    start_wall: float | None = None,
    end_wall: float | None = None,
) -> int:
    """Return the largest group of tasks sharing an identical ``completed_at`` timestamp.

    Every row committed by a single ``complete_plain_successes`` transaction receives the
    exact same PostgreSQL ``NOW()`` value in ``completed_at``. Pure.
    """
    counts: Counter[datetime] = Counter()
    for d in details:
        dt = d.task_row.completed_at
        if dt is None:
            continue
        ts = dt.timestamp()
        if start_wall is not None and ts < start_wall:
            continue
        if end_wall is not None and ts > end_wall:
            continue
        counts[dt] += 1
    return max(counts.values(), default=0)


def index_workflow_task_details(
    details: Sequence[TaskDetail],
) -> dict[tuple[str, int], TaskDetail]:
    """Index ``TaskDetail`` objects by ``(workflow_id, workflow_node_index)``. Pure."""
    indexed: dict[tuple[str, int], TaskDetail] = {}
    for td in details:
        if td.workflow_id is not None and td.workflow_node_index is not None:
            indexed[(td.workflow_id, td.workflow_node_index)] = td
    return indexed


def count_promote_workflows_overlapped(
    wf_details: Sequence[WorkflowRunDetail],
    tasks_by_wf_idx: Mapping[tuple[str, int], TaskDetail],
    *,
    start_wall: float,
    end_wall: float,
) -> int:
    """Count Wave 1 workflows whose phase-2 finish AND dependent enqueue fell in the reset window.

    Uses strictly public monitoring fields:
    - ``WorkflowNodeSummary.completed_at`` for ``step_a`` (set by phase-2 finish), and
    - ``TaskDetail.task_row.enqueued_at`` for ``step_b`` and ``step_c`` (set when phase-2
      ``perennial_run_promote`` enqueued the dependent task rows; never overwritten by
      ``start_attempt``). Pure.
    """
    overlapped = 0
    for wf_detail in wf_details:
        wf_id = wf_detail.run.workflow_id
        nodes_by_id = {n.node_id: n for n in wf_detail.nodes}
        step_a = nodes_by_id.get('step_a')
        step_b = nodes_by_id.get('step_b')
        step_c = nodes_by_id.get('step_c')
        if step_a is None or step_b is None or step_c is None:
            continue
        if not _in_wall_window(step_a.completed_at, start_wall=start_wall, end_wall=end_wall):
            continue
        td_b = tasks_by_wf_idx.get((wf_id, step_b.node_index))
        td_c = tasks_by_wf_idx.get((wf_id, step_c.node_index))
        if td_b is None or td_c is None:
            continue
        if _in_wall_window(
            td_b.task_row.enqueued_at,
            start_wall=start_wall,
            end_wall=end_wall,
        ) and _in_wall_window(
            td_c.task_row.enqueued_at,
            start_wall=start_wall,
            end_wall=end_wall,
        ):
            overlapped += 1
    return overlapped


def count_iso_workflows_overlapped(
    wf_details: Sequence[WorkflowRunDetail],
    *,
    start_wall: float,
    end_wall: float,
) -> int:
    """Count Wave 2 workflows whose ``ISOLATED`` ``step_b.completed_at`` fell in the reset window. Pure."""
    overlapped = 0
    for wf_detail in wf_details:
        step_b = next((n for n in wf_detail.nodes if n.node_id == 'step_b'), None)
        if step_b is not None and _in_wall_window(
            step_b.completed_at,
            start_wall=start_wall,
            end_wall=end_wall,
        ):
            overlapped += 1
    return overlapped


def check_promote_dependents_started_after_clear(
    promote_wf_details: Sequence[tuple[str, WorkflowRunDetail]],
    tasks_by_wf_idx: Mapping[tuple[str, int], TaskDetail],
    markers_by_label_step: Mapping[tuple[str, str], Mapping[str, Any] | None],
    *,
    clear_wall: float,
) -> bool:
    """Prove zero Wave 1 ``step_b``/``step_c`` started during the reset window. Pure.

    Requires for every Wave 1 dependent:
    - ``*_mode.json`` marker exists with ``ts_wall > clear_wall``;
    - public ``TaskDetail.task_row.started_at > clear_wall``;
    - attempt count equals 1.
    """
    if not promote_wf_details:
        return False
    for label, wf_detail in promote_wf_details:
        wf_id = wf_detail.run.workflow_id
        nodes_by_id = {n.node_id: n for n in wf_detail.nodes}
        for node_id, step_tag in (('step_b', 'B'), ('step_c', 'C')):
            node = nodes_by_id.get(node_id)
            if node is None:
                return False
            marker = markers_by_label_step.get((label, step_tag))
            if marker is None:
                return False
            raw_wall = marker.get('ts_wall')
            if not isinstance(raw_wall, (int, float)) or float(raw_wall) <= clear_wall:
                return False
            td = tasks_by_wf_idx.get((wf_id, node.node_index))
            if td is None or td.task_row.started_at is None:
                return False
            if td.task_row.started_at.timestamp() <= clear_wall:
                return False
            if len(td.attempts) != 1:
                return False
    return True


def check_iso_dependents_started_after_clear(
    iso_wf_details: Sequence[WorkflowRunDetail],
    tasks_by_wf_idx: Mapping[tuple[str, int], TaskDetail],
    *,
    clear_wall: float,
) -> bool:
    """Prove zero Wave 2 ``step_d`` join tasks were enqueued or started during the reset window. Pure."""
    if not iso_wf_details:
        return False
    for wf_detail in iso_wf_details:
        wf_id = wf_detail.run.workflow_id
        step_d = next((n for n in wf_detail.nodes if n.node_id == 'step_d'), None)
        if step_d is None:
            return False
        td = tasks_by_wf_idx.get((wf_id, step_d.node_index))
        if td is None or td.task_row.enqueued_at is None or td.task_row.started_at is None:
            return False
        if td.task_row.enqueued_at.timestamp() <= clear_wall:
            return False
        if td.task_row.started_at.timestamp() <= clear_wall:
            return False
        if len(td.attempts) != 1:
            return False
    return True


# --------------------------------------------------------------------------- #
# Toxiproxy / sending / warmup / burst execution helpers
# --------------------------------------------------------------------------- #


def verify_reset_toxic_active(env: FaultEnv, *, toxic_name: str) -> bool:
    """Confirm via Toxiproxy API that downstream ``reset_peer`` is active on ``worker-pg``."""
    proxy = env.toxiproxy.get_proxy('worker-pg')
    return any(
        t.get('name') == toxic_name
        and t.get('type') == 'reset_peer'
        and t.get('stream') == 'downstream'
        for t in proxy.get('toxics', [])
    )


async def _send_task(task: perennial.Task[Any, Any, Any], payload: dict[str, Any]) -> _TaskRef:
    sent = await instance.app.send(task, payload)
    if not isinstance(sent, perennial.Sent):
        raise AssertionError(f'send of {task.name} refused: {sent!r}')
    return sent.run


async def _start_graph(graph: _WorkflowGraph, payload: L36DiamondInput) -> _WorkflowRef:
    started = await instance.app.start(graph, payload)
    if not isinstance(started, perennial.Started):
        raise AssertionError(f'start of {graph.name} refused: {started!r}')
    return started.run


async def send_task_burst(
    spec: L36TaskBurstSpec,
    *,
    run_id: str,
) -> tuple[list[_TaskRef], list[str], list[str]]:
    """Send ``spec.batch_size`` tasks in ``spec.execution_mode`` and return refs and markers."""
    sem = asyncio.Semaphore(BATCH_IO_CONCURRENCY)

    async def _send_one(idx: int) -> _TaskRef:
        async with sem:
            match spec.execution_mode:
                case TaskExecutionKind.ISOLATED:
                    return await _send_task(
                        fault_l36_end_isolated,
                        {
                            'run_id': run_id,
                            'case_id': spec.case_id,
                            'item_idx': idx,
                            'hold_timeout_s': HOLD_TIMEOUT_S,
                        },
                    )
                case TaskExecutionKind.SHARED_ASYNC:
                    return await _send_task(
                        fault_l36_end_shared_async,
                        {
                            'run_id': run_id,
                            'case_id': spec.case_id,
                            'item_idx': idx,
                            'hold_timeout_s': HOLD_TIMEOUT_S,
                            'burst_size': spec.batch_size,
                        },
                    )
                case TaskExecutionKind.SHARED_THREAD:
                    return await _send_task(
                        fault_l36_end_shared_thread,
                        {
                            'run_id': run_id,
                            'case_id': spec.case_id,
                            'item_idx': idx,
                            'hold_timeout_s': HOLD_TIMEOUT_S,
                            'burst_size': spec.batch_size,
                        },
                    )
                case _ as unreachable:
                    assert_never(unreachable)

    handles = list(await asyncio.gather(*(_send_one(i) for i in range(spec.batch_size))))
    ready_names = [f'{spec.case_id}_{i:02d}_ready.json' for i in range(spec.batch_size)]
    returning_names = [f'{spec.case_id}_{i:02d}_returning.json' for i in range(spec.batch_size)]
    return handles, ready_names, returning_names


async def _poll_completed_details(
    handles: list[_TaskRef],
    completed_by_id: dict[str, TaskDetail],
    *,
    deadline: float,
) -> None:
    """Fetch public ``TaskDetail`` for tasks newly committed ``COMPLETED`` before ``deadline``."""
    pending = [h for h in handles if h.id.to_text() not in completed_by_id]
    if not pending:
        return
    sem = asyncio.Semaphore(BATCH_IO_CONCURRENCY)

    async def _check_one(handle: _TaskRef) -> None:
        async with sem:
            if time.monotonic() >= deadline:
                return
            found = await read_task_detail(instance.app, handle)
            if found is not None and found.task_row.status == 'COMPLETED':
                completed_by_id[handle.id.to_text()] = found

    await asyncio.gather(*(_check_one(h) for h in pending))


async def _warmup_finalize_pool(
    env: FaultEnv,
    *,
    run_id: str,
    case_id: str,
    execution_mode: TaskExecutionKind,
    reserved_shared_async: int = 0,
    reserved_isolated: int = 0,
    reserved_shared_thread: int = 0,
) -> tuple[list[str], int]:
    """Warm worker pool connections for ``complete_plain_successes``.

    Sends a surge burst (>64 rows) across available worker seats under brief
    upstream latency so steady and surge flushers prepare ``complete_plain_successes``
    on the top LIFO connections and coalesce a multi-row batch.
    """
    specs: list[L36TaskBurstSpec] = []
    avail_async = WORKER_SHARED_ASYNC_SEATS - reserved_shared_async
    avail_iso = WORKER_ISOLATED_COUNT - reserved_isolated
    avail_thr = WORKER_SHARED_THREAD_SEATS - reserved_shared_thread
    if avail_async > 0:
        specs.append(
            L36TaskBurstSpec(
                f'{case_id}_warmup_async',
                TaskExecutionKind.SHARED_ASYNC,
                avail_async,
            ),
        )
    if avail_thr > 0:
        specs.append(
            L36TaskBurstSpec(
                f'{case_id}_warmup_thr',
                TaskExecutionKind.SHARED_THREAD,
                avail_thr,
            ),
        )
    if avail_iso > 0 and (avail_async + avail_thr) <= WORKER_SHARED_ASYNC_SEATS:
        specs.append(
            L36TaskBurstSpec(
                f'{case_id}_warmup_iso',
                TaskExecutionKind.ISOLATED,
                avail_iso,
            ),
        )
    _ = execution_mode

    all_handles: list[_TaskRef] = []
    all_ready: list[str] = []
    for sp in specs:
        hs, rds, _ = await send_task_burst(sp, run_id=run_id)
        all_handles.extend(hs)
        all_ready.extend(rds)

    try:
        env.wait_all_markers(run_id, all_ready, timeout_s=MARKER_READY_TIMEOUT_S)
    except TimeoutError as exc:
        for sp in specs:
            env.write_gate(run_id, f'{sp.case_id}_go')
        raise PreFaultMarkerTimeout(f'{case_id}_warmup: {exc}') from exc

    env.toxiproxy.add_latency(
        'worker-pg',
        latency_ms=WARMUP_UPSTREAM_LATENCY_MS,
        stream='upstream',
        name=f'l36_{case_id}_warmup_lat',
    )
    try:
        for sp in specs:
            env.write_gate(run_id, f'{sp.case_id}_go')
        sem = asyncio.Semaphore(BATCH_IO_CONCURRENCY)

        async def _wait_warmup(h: _TaskRef) -> TaskDetail:
            async with sem:
                _, detail = await wait_task_handle_detail(
                    instance.app,
                    h,
                    timeout_s=TASK_WAIT_MIN_S,
                )
                return detail

        warmup_details = list(await asyncio.gather(*(_wait_warmup(h) for h in all_handles)))
    finally:
        env.toxiproxy.clear_toxics('worker-pg')

    warmup_max_batch = max_same_commit_batch(warmup_details)
    return [h.id.to_text() for h in all_handles], warmup_max_batch


async def _warmup_top_lifo_connections_while_parked(
    env: FaultEnv,
    *,
    run_id: str,
    case_id: str,
) -> list[str]:
    """Re-push freshly warmed ``complete_plain_successes`` connections to the top of LIFO.

    Runs on the free ``ISOLATED`` + ``SHARED_THREAD`` slots after 64 ``SHARED_ASYNC``
    test tasks have completed ``start_attempt`` and are parked on their gate.
    """
    iso_spec = L36TaskBurstSpec(
        f'{case_id}_topwarm_iso',
        TaskExecutionKind.ISOLATED,
        WORKER_ISOLATED_COUNT,
    )
    thr_spec = L36TaskBurstSpec(
        f'{case_id}_topwarm_thr',
        TaskExecutionKind.SHARED_THREAD,
        WORKER_SHARED_THREAD_SEATS,
    )
    iso_handles, iso_ready, _ = await send_task_burst(iso_spec, run_id=run_id)
    thr_handles, thr_ready, _ = await send_task_burst(thr_spec, run_id=run_id)
    all_handles = [*iso_handles, *thr_handles]
    try:
        env.wait_all_markers(run_id, [*iso_ready, *thr_ready], timeout_s=MARKER_READY_TIMEOUT_S)
    except TimeoutError as exc:
        env.write_gate(run_id, f'{iso_spec.case_id}_go')
        env.write_gate(run_id, f'{thr_spec.case_id}_go')
        raise PreFaultMarkerTimeout(f'{case_id}_topwarm: {exc}') from exc

    env.toxiproxy.add_latency(
        'worker-pg',
        latency_ms=POST_READY_WARMUP_LATENCY_MS,
        stream='upstream',
        name=f'l36_{case_id}_topwarm_lat',
    )
    try:
        env.write_gate(run_id, f'{iso_spec.case_id}_go')
        env.write_gate(run_id, f'{thr_spec.case_id}_go')
        await asyncio.gather(
            *(
                wait_task_handle_detail(instance.app, h, timeout_s=TASK_WAIT_MIN_S)
                for h in all_handles
            ),
        )
    finally:
        env.toxiproxy.clear_toxics('worker-pg')
    return [h.id.to_text() for h in all_handles]


async def run_task_end_burst(
    env: FaultEnv,
    spec: L36TaskBurstSpec,
) -> tuple[dict[str, Any], L36TaskBurstObservation, list[str]]:
    env.clear_fault_injected()
    run_id = env.new_run_id(f'l36_{spec.case_id}')
    # Keep reaper stopped during the burst so 100% of tasks execute through worker -> worker-pg.
    await env.start_worker_ready()

    # For 4-task bursts, run the surge warmup AFTER the 4 test tasks are parked at ready
    # (using the 68 free worker seats) so zero start_attempt calls can push cold connections
    # onto the LIFO pool above the freshly warmed complete_plain_successes connections.
    # For batch64 (occupying 64 SHARED_ASYNC seats), run the surge warmup before sending
    # and then re-push freshly warmed top-LIFO connections on the 8 free ISOLATED/THREAD seats.
    warmup_task_ids: list[str] = []
    warmup_max_batch = 0
    if spec.requires_batch_proof:
        warmup_task_ids, warmup_max_batch = await _warmup_finalize_pool(
            env,
            run_id=run_id,
            case_id=spec.case_id,
            execution_mode=spec.execution_mode,
        )

    handles, ready_names, returning_names = await send_task_burst(spec, run_id=run_id)
    task_ids = [db_uuid_of(h) for h in handles]

    try:
        ready_markers = env.wait_all_markers(
            run_id,
            ready_names,
            timeout_s=MARKER_READY_TIMEOUT_S,
        )
    except TimeoutError as exc:
        env.write_gate(run_id, f'{spec.case_id}_go')
        raise PreFaultMarkerTimeout(f'{spec.case_id}: {exc}') from exc

    if spec.requires_batch_proof:
        topwarm_ids = await _warmup_top_lifo_connections_while_parked(
            env,
            run_id=run_id,
            case_id=spec.case_id,
        )
        warmup_task_ids.extend(topwarm_ids)
    else:
        # 4-task burst: warm all 3 top LIFO connections while the 4 test tasks stay parked.
        # When spec.execution_mode is SHARED_ASYNC, the other SHARED_ASYNC seats plus the
        # 4 ISOLATED + 4 SHARED_THREAD seats are free; otherwise the SHARED_ASYNC seats and
        # the companion seats of the other mode are free.
        warmup_task_ids, warmup_max_batch = await _warmup_finalize_pool(
            env,
            run_id=run_id,
            case_id=spec.case_id,
            execution_mode=spec.execution_mode,
            reserved_shared_async=(
                spec.batch_size if spec.execution_mode is TaskExecutionKind.SHARED_ASYNC else 0
            ),
            reserved_isolated=(
                spec.batch_size if spec.execution_mode is TaskExecutionKind.ISOLATED else 0
            ),
            reserved_shared_thread=(
                spec.batch_size if spec.execution_mode is TaskExecutionKind.SHARED_THREAD else 0
            ),
        )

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
    completed_during_reset: dict[str, TaskDetail] = {}
    returning_ts_walls: list[float] = []
    returning_ids_match = False
    returning_timed_out = False
    toxic_name = f'l36_{spec.case_id}_rst'
    latency_name = f'l36_{spec.case_id}_lat'
    toxic_proven_initial = False
    toxic_proven_after_returning = False
    toxic_proven_before_clear = False
    required_overlap = max(1, math.ceil(spec.batch_size * L36_MIN_TASK_OVERLAP_FRACTION))

    t_inject = time.monotonic()
    t_inject_wall = 0.0
    t_clear_wall = 0.0
    try:
        if spec.upstream_latency_ms > 0:
            env.toxiproxy.add_latency(
                'worker-pg',
                latency_ms=spec.upstream_latency_ms,
                stream='upstream',
                name=latency_name,
            )
        env.toxiproxy.add_reset_peer(
            'worker-pg',
            timeout_ms=0,
            stream='downstream',
            name=toxic_name,
            toxicity=spec.toxicity,
        )
        toxic_proven_initial = verify_reset_toxic_active(env, toxic_name=toxic_name)
        t_inject_wall = time.time()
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
            toxic_proven_after_returning = verify_reset_toxic_active(env, toxic_name=toxic_name)

            pulse_deadline = time.monotonic() + TASK_RESET_PULSE_MAX_S
            while time.monotonic() < pulse_deadline:
                current_pids = list_app_backend_pids(
                    env.direct_db_url,
                    application_name='fault_worker',
                )
                seen_backend_pids |= current_pids
                dropped_backend_pids |= seen_backend_pids - current_pids
                await _poll_completed_details(
                    handles,
                    completed_during_reset,
                    deadline=pulse_deadline,
                )
                now_wall = time.time()
                overlapped_so_far = count_tasks_committed_in_window(
                    list(completed_during_reset.values()),
                    start_wall=t_inject_wall,
                    end_wall=now_wall,
                )
                batch_so_far = max_same_commit_batch(
                    list(completed_during_reset.values()),
                    start_wall=t_inject_wall,
                    end_wall=now_wall,
                )
                batch_goal_ok = (
                    not spec.requires_batch_proof
                    or batch_so_far >= L36_MIN_BATCH_COALESCED_ROWS
                )
                if dropped_backend_pids and overlapped_so_far >= required_overlap and batch_goal_ok:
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
            toxic_proven_before_clear = verify_reset_toxic_active(env, toxic_name=toxic_name)
            t_clear_wall = time.time()
    finally:
        if t_clear_wall == 0.0:
            t_clear_wall = time.time()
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

    async def _wait_one(idx: int, handle: _TaskRef) -> tuple[int, Any, TaskDetail]:
        async with sem:
            read, detail = await wait_task_handle_detail(
                instance.app,
                handle,
                timeout_s=wait_bound_s,
            )
            return idx, read, detail

    settled = await asyncio.gather(*(_wait_one(i, h) for i, h in enumerate(handles)))
    t_done = time.monotonic()

    settled_details = [detail for _, _, detail in settled]
    tasks_committed_in_window = count_tasks_committed_in_window(
        settled_details,
        start_wall=t_inject_wall,
        end_wall=t_clear_wall,
    )
    max_batch_in_window = max_same_commit_batch(
        settled_details,
        start_wall=t_inject_wall,
        end_wall=t_clear_wall,
    )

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
            if detail.task_row.error_code == 'ATTEMPT_LOST_WITH_WORKER':
                worker_crashed_count += 1
        expected_val = f'l36_ok:{spec.case_id}:{idx}'
        if not (isinstance(read, perennial.Completed) and read.value == expected_val):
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
        'upstream_latency_ms': spec.upstream_latency_ms,
        't_inject_wall': round(t_inject_wall, 6),
        't_clear_wall': round(t_clear_wall, 6),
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
        'warmup_max_same_commit_batch': warmup_max_batch,
        'tasks_committed_in_window': tasks_committed_in_window,
        'min_overlap_fraction': L36_MIN_TASK_OVERLAP_FRACTION,
        'max_same_commit_batch_in_window': max_batch_in_window,
        'requires_batch_proof': spec.requires_batch_proof,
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
        toxicity=spec.toxicity,
        toxic_proven_initial=toxic_proven_initial,
        toxic_proven_after_returning=toxic_proven_after_returning,
        toxic_proven_before_clear=toxic_proven_before_clear,
        mode_proven=mode_proven,
        marker_ids_match_sent=marker_ids_match_sent,
        returning_spread_ms=returning_spread_ms,
        max_returning_spread_ms=BATCH_RETURNING_SPREAD_MAX_MS,
        dropped_backend_count=len(dropped_backend_pids),
        tasks_committed_in_window=tasks_committed_in_window,
        min_overlap_fraction=L36_MIN_TASK_OVERLAP_FRACTION,
        warmup_max_same_commit_batch=warmup_max_batch,
        max_same_commit_batch_in_window=max_batch_in_window,
        requires_batch_proof=spec.requires_batch_proof,
        completed_count=completed_count,
        failed_count=failed_count,
        worker_crashed_count=worker_crashed_count,
        payload_mismatch_count=payload_mismatch_count,
        max_attempts=max_attempts,
        worker_running_after=worker_state.running,
    )
    return metrics, obs, [*warmup_task_ids, *task_ids]


def _l36_promote_graph(item: L36PromoteWorkflowItem) -> _WorkflowGraph:
    """Return the redesigned diamond graph whose ``step_a`` runs in ``item.step_a_mode``."""
    match item.step_a_mode:
        case TaskExecutionKind.SHARED_ASYNC:
            return fault_l36_diamond_promote_async
        case TaskExecutionKind.SHARED_THREAD:
            return fault_l36_diamond_promote_thread
        case TaskExecutionKind.ISOLATED:
            raise ValueError('promote wave step_a_mode must be a shared mode')


def _l36_isolated_step_graph() -> _WorkflowGraph:
    """Return the redesigned diamond graph whose ``step_b`` is isolated."""
    return fault_l36_diamond_isolated_step


async def _warmup_workflow_statements(
    *,
    run_id: str,
) -> tuple[list[str], set[str]]:
    """Warm up workflow phase-1 and phase-2 prepared statements across all three modes."""
    warmup_items = (
        L36PromoteWorkflowItem('wf_warmup_async', TaskExecutionKind.SHARED_ASYNC),
        L36PromoteWorkflowItem('wf_warmup_thread', TaskExecutionKind.SHARED_THREAD),
    )
    warmup_handles: list[_WorkflowRef] = []
    for item in warmup_items:
        graph = _l36_promote_graph(item)
        warmup_handles.append(
            await _start_graph(
                graph,
                L36DiamondInput(run_id=run_id, wf_label=item.wf_label, step_a_gate=''),
            ),
        )

    settled = await asyncio.gather(
        *(
            wait_workflow_handle_detail(instance.app, handle, timeout_s=WORKFLOW_WAIT_MIN_S)
            for handle in warmup_handles
        ),
    )
    warmup_wf_ids = [handle.id.to_text() for handle in warmup_handles]
    for read, detail in settled:
        if detail.run.status != 'COMPLETED':
            node_tasks = []
            for n in detail.nodes:
                if n.run_id is not None and n.node_status == 'FAILED':
                    td = await require_task_detail(instance.app, n.run_id)
                    node_tasks.append(
                        (
                            n.node_id,
                            n.node_status,
                            n.run_id,
                            td.task_row.status,
                            td.task_row.error_code,
                            td.task_row.failed_reason,
                            [
                                (a.attempt, a.outcome, a.error_code, a.error_message)
                                for a in td.attempts
                            ],
                        ),
                    )
            raise AssertionError(
                (detail.run.status, read, detail.run.quarantine_reason, node_tasks),
            )
    warmup_task_ids: set[str] = set()
    for task_name in (
        'fault_l36_wf_step_isolated',
        'fault_l36_wf_step_shared_async',
        'fault_l36_wf_step_shared_thread',
        'fault_l36_wf_join',
    ):
        warmup_task_ids.update(await list_task_ids_by_name(instance.app, task_name=task_name))
    return warmup_wf_ids, warmup_task_ids


async def run_workflow_phase2_burst(
    env: FaultEnv,
) -> tuple[dict[str, Any], L36WorkflowBurstObservation, list[str], list[str]]:
    reset_window_s = l36_workflow_reset_bound_s(env.timing)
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
    # Occupy every ISOLATED worker slot before fault so newly-promoted ISOLATED dependents
    # stay queued during the reset_peer window rather than hitting start_attempt reply resets.
    holder_spec = L36TaskBurstSpec('wf_iso_hold', TaskExecutionKind.ISOLATED, WORKER_ISOLATED_COUNT)
    holder_handles, holder_ready_names, _ = await send_task_burst(holder_spec, run_id=run_id)
    holder_task_ids = [h.id.to_text() for h in holder_handles]

    promote_handles: list[tuple[L36PromoteWorkflowItem, _WorkflowRef]] = []
    promote_wf_ids: list[str] = []

    promote_dropped_pids: set[int] = set()
    promote_pre_pids: set[int] = set()
    promote_p2_max = 0
    promote_toxic_initial = False
    promote_toxic_before_clear = False
    promote_window_s = 0.0
    promote_drain_s = 0.0
    t_promote_inject_wall = 0.0
    t_promote_clear_wall = 0.0

    try:
        try:
            holder_ready = env.wait_all_markers(
                run_id,
                holder_ready_names,
                timeout_s=MARKER_READY_TIMEOUT_S,
            )
        except TimeoutError as exc:
            raise PreFaultMarkerTimeout(f'workflow_promote_holders: {exc}') from exc

        holder_mode_ok = all(
            execution_mode_matches_marker(TaskExecutionKind.ISOLATED, m)
            for m in holder_ready.values()
        )

        for item in L36_PROMOTE_WORKFLOWS:
            graph = _l36_promote_graph(item)
            started = await _start_graph(
                graph,
                L36DiamondInput(run_id=run_id, wf_label=item.wf_label, step_a_gate='wf_promote_go'),
            )
            promote_handles.append((item, started))
            promote_wf_ids.append(db_uuid_of(started))

        promote_ready_names = [f'{item.wf_label}_A_ready.json' for item in L36_PROMOTE_WORKFLOWS]
        try:
            promote_ready = env.wait_all_markers(
                run_id,
                promote_ready_names,
                timeout_s=MARKER_READY_TIMEOUT_S,
            )
        except TimeoutError as exc:
            env.write_gate(run_id, 'wf_promote_go')
            raise PreFaultMarkerTimeout(f'workflow_promote_step_a: {exc}') from exc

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
            promote_toxic_initial = verify_reset_toxic_active(
                env,
                toxic_name=WORKFLOW_PROMOTE_TOXIC_NAME,
            )
            t_promote_inject_wall = time.time()
            env.mark_fault_injected(
                f'L36 workflow promote wave downstream reset_peer (toxicity={WORKFLOW_RESET_TOXICITY})',
            )
            env.write_gate(run_id, 'wf_promote_go')

            window_deadline = time.monotonic() + reset_window_s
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
                    *(read_workflow_detail(instance.app, handle) for _, handle in promote_handles),
                )
                dep_adv = 0
                for detail in wf_details:
                    if detail is None:
                        continue
                    for node in detail.nodes:
                        if node.node_id in ('step_b', 'step_c') and node.node_status != 'PENDING':
                            dep_adv += 1
                if promote_dropped_pids and dep_adv >= expected_promote_deps:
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
            promote_toxic_before_clear = verify_reset_toxic_active(
                env,
                toxic_name=WORKFLOW_PROMOTE_TOXIC_NAME,
            )
            t_promote_clear_wall = time.time()
        finally:
            if t_promote_clear_wall == 0.0:
                t_promote_clear_wall = time.time()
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
    iso_handles: list[tuple[str, _WorkflowRef]] = []
    iso_wf_ids: list[str] = []
    for label in L36_ISO_WORKFLOW_LABELS:
        graph = _l36_isolated_step_graph()
        started = await _start_graph(
            graph,
            L36DiamondInput(
                run_id=run_id,
                wf_label=label,
                step_a_gate='',
                step_b_gate='wf_iso_b_go',
                step_c_gate='wf_iso_c_go',
            ),
        )
        iso_handles.append((label, started))
        iso_wf_ids.append(db_uuid_of(started))

    iso_dropped_pids: set[int] = set()
    iso_pre_pids: set[int] = set()
    iso_p2_max = 0
    iso_toxic_initial = False
    iso_toxic_before_clear = False
    iso_window_s = 0.0
    iso_drain_s = 0.0
    t_iso_inject_wall = 0.0
    t_iso_clear_wall = 0.0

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
            raise PreFaultMarkerTimeout(f'workflow_iso_step_b_c: {exc}') from exc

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
            iso_toxic_initial = verify_reset_toxic_active(
                env,
                toxic_name=WORKFLOW_ISO_TOXIC_NAME,
            )
            t_iso_inject_wall = time.time()
            env.mark_fault_injected(
                f'L36 workflow isolated wave downstream reset_peer (toxicity={WORKFLOW_RESET_TOXICITY})',
            )
            env.write_gate(run_id, 'wf_iso_b_go')

            window_deadline = time.monotonic() + reset_window_s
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
                    *(read_workflow_detail(instance.app, handle) for _, handle in iso_handles),
                )
                done_b = 0
                for detail in wf_details:
                    if detail is None:
                        continue
                    for node in detail.nodes:
                        if node.node_id == 'step_b' and node.node_status == 'COMPLETED':
                            done_b += 1
                if iso_dropped_pids and done_b >= expected_iso_done:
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
            iso_toxic_before_clear = verify_reset_toxic_active(
                env,
                toxic_name=WORKFLOW_ISO_TOXIC_NAME,
            )
            t_iso_clear_wall = time.time()
        finally:
            if t_iso_clear_wall == 0.0:
                t_iso_clear_wall = time.time()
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

    promote_settled_pairs: list[tuple[str, WorkflowRunDetail]] = [
        (item.wf_label, wf_detail)
        for (item, _), (_, wf_detail) in zip(promote_handles, promote_results, strict=True)
    ]
    iso_settled_details: list[WorkflowRunDetail] = [wf_detail for _, wf_detail in iso_results]

    all_test_results: list[tuple[str, Any, WorkflowRunDetail]] = [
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
        if not (isinstance(read, perennial.Completed) and read.value == expected):
            output_mismatches.append(f'{label}: got={read!r} expected={expected!r}')

    pre_fault_mode_proven = holder_mode_ok and promote_step_a_mode_ok and iso_step_b_mode_ok
    promote_dep_markers: dict[tuple[str, str], dict[str, Any] | None] = {}
    post_fault_mode_proven = True
    for item in L36_PROMOTE_WORKFLOWS:
        for step in ('B', 'C'):
            marker = env.read_marker_if_exists(run_id, f'{item.wf_label}_{step}_mode.json')
            promote_dep_markers[(item.wf_label, step)] = marker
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
    task_details = list(
        await asyncio.gather(
            *(require_task_detail(instance.app, tid) for tid in test_wf_task_ids),
        ),
    )
    node_by_run: dict[str, tuple[str, int]] = {}
    for _, wf_detail in promote_settled_pairs:
        for node in wf_detail.nodes:
            if node.run_id is not None:
                node_by_run[node.run_id] = (wf_detail.run.workflow_id, node.node_index)
    for wf_detail in iso_settled_details:
        for node in wf_detail.nodes:
            if node.run_id is not None:
                node_by_run[node.run_id] = (wf_detail.run.workflow_id, node.node_index)
    enriched_details: list[TaskDetail] = []
    for detail in task_details:
        owner = node_by_run.get(detail.task_row.task_id)
        if owner is None:
            enriched_details.append(detail)
        else:
            completed_at = detail.task_row.completed_at or detail.task_row.failed_at
            enriched_details.append(
                replace(
                    detail,
                    workflow_id=owner[0],
                    workflow_node_index=owner[1],
                    task_row=replace(detail.task_row, completed_at=completed_at),
                ),
            )
    tasks_by_wf_idx = index_workflow_task_details(enriched_details)
    completed_by_id = {
        detail.task_row.task_id: detail.task_row.completed_at
        for detail in enriched_details
        if detail.task_row.completed_at is not None
    }

    def _with_node_completion(detail: WorkflowRunDetail) -> WorkflowRunDetail:
        nodes: list[Any] = []
        for node in detail.nodes:
            if node.run_id is not None and completed_by_id.get(node.run_id) is not None:
                nodes.append(replace(node, completed_at=completed_by_id[node.run_id]))
            else:
                nodes.append(node)
        return replace(detail, nodes=tuple(nodes))

    promote_settled_pairs = [
        (label, _with_node_completion(wf_detail))
        for label, wf_detail in promote_settled_pairs
    ]
    iso_settled_details = [
        _with_node_completion(wf_detail) for wf_detail in iso_settled_details
    ]

    promote_workflows_overlapped = count_promote_workflows_overlapped(
        [wf_detail for _, wf_detail in promote_settled_pairs],
        tasks_by_wf_idx,
        start_wall=t_promote_inject_wall,
        end_wall=t_promote_clear_wall,
    )
    iso_workflows_overlapped = count_iso_workflows_overlapped(
        iso_settled_details,
        start_wall=t_iso_inject_wall,
        end_wall=t_iso_clear_wall,
    )
    promote_deps_after_clear = check_promote_dependents_started_after_clear(
        promote_settled_pairs,
        tasks_by_wf_idx,
        promote_dep_markers,
        clear_wall=t_promote_clear_wall,
    )
    iso_deps_after_clear = check_iso_dependents_started_after_clear(
        iso_settled_details,
        tasks_by_wf_idx,
        clear_wall=t_iso_clear_wall,
    )

    failed_task_count = 0
    worker_crashed_count = 0
    max_task_attempts = 0
    for td in task_details:
        if td.task_row.status != 'COMPLETED':
            failed_task_count += 1
            if td.task_row.error_code == 'ATTEMPT_LOST_WITH_WORKER':
                worker_crashed_count += 1
        max_task_attempts = max(max_task_attempts, len(td.attempts))

    worker_state = env.docker.inspect('worker')
    promote_wf_count = len(L36_PROMOTE_WORKFLOWS)
    iso_wf_count = len(L36_ISO_WORKFLOW_LABELS)
    workflow_count = promote_wf_count + iso_wf_count
    expected_total_tasks = workflow_count * NODES_PER_DIAMOND
    toxic_proven_initial = promote_toxic_initial and iso_toxic_initial
    toxic_proven_before_clear = promote_toxic_before_clear and iso_toxic_before_clear

    metrics: dict[str, Any] = {
        'workflow_count': workflow_count,
        'promote_workflow_count': promote_wf_count,
        'iso_workflow_count': iso_wf_count,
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
        't_promote_inject_wall': round(t_promote_inject_wall, 6),
        't_promote_clear_wall': round(t_promote_clear_wall, 6),
        'promote_pre_backend_pids': sorted(promote_pre_pids),
        'promote_dropped_backend_pids': sorted(promote_dropped_pids),
        'promote_dropped_backend_count': len(promote_dropped_pids),
        'promote_workflows_overlapped': promote_workflows_overlapped,
        'promote_dependents_started_after_clear': promote_deps_after_clear,
        'promote_phase2_pending_seen_max_diagnostic': promote_p2_max,
        'promote_reset_window_s': promote_window_s,
        'promote_drain_after_clear_s': promote_drain_s,
        't_iso_inject_wall': round(t_iso_inject_wall, 6),
        't_iso_clear_wall': round(t_iso_clear_wall, 6),
        'iso_pre_backend_pids': sorted(iso_pre_pids),
        'iso_dropped_backend_pids': sorted(iso_dropped_pids),
        'iso_dropped_backend_count': len(iso_dropped_pids),
        'iso_workflows_overlapped': iso_workflows_overlapped,
        'iso_dependents_started_after_clear': iso_deps_after_clear,
        'iso_phase2_pending_seen_max_diagnostic': iso_p2_max,
        'iso_reset_window_s': iso_window_s,
        'iso_drain_after_clear_s': iso_drain_s,
        'min_overlap_fraction': L36_MIN_WORKFLOW_OVERLAP_FRACTION,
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
        promote_workflow_count=promote_wf_count,
        iso_workflow_count=iso_wf_count,
        expected_total_tasks=expected_total_tasks,
        observed_total_tasks=len(test_wf_task_ids),
        wf_toxicity=WORKFLOW_RESET_TOXICITY,
        toxic_proven_initial=toxic_proven_initial,
        toxic_proven_before_clear=toxic_proven_before_clear,
        pre_fault_mode_proven=pre_fault_mode_proven,
        post_fault_mode_proven=post_fault_mode_proven,
        promote_dropped_backend_count=len(promote_dropped_pids),
        iso_dropped_backend_count=len(iso_dropped_pids),
        promote_workflows_overlapped=promote_workflows_overlapped,
        iso_workflows_overlapped=iso_workflows_overlapped,
        min_overlap_fraction=L36_MIN_WORKFLOW_OVERLAP_FRACTION,
        promote_dependents_started_after_clear=promote_deps_after_clear,
        iso_dependents_started_after_clear=iso_deps_after_clear,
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
