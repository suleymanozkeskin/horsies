"""Public redesigned Horsies read and wait helpers for the fault harness.

All task, workflow, attempt, worker and run-list reads use the redesigned ``AsyncHorsies`` public API. The small
view dataclasses below keep the field names that the verdict functions and the fault row helpers read.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Final, cast
from uuid import UUID

import horsies
from horsies import (
    AsyncHorsies,
    Found,
    NotRead,
    PageCursor,
    TaskRunId,
    TaskRunRef,
    WorkflowRunId,
)

TERMINAL_TASK_STATUSES: Final[frozenset[str]] = frozenset({'COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED'})
TERMINAL_WORKFLOW_STATUSES: Final[frozenset[str]] = frozenset({'COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED'})
TRANSIENT_READ_RETRY_S: Final = 0.25
WORKER_STATE_POLL_S: Final = 0.25
MIN_WAIT_SLICE_MS: Final = 250
TASK_LIST_PAGE_LIMIT: Final = 200
_DEFAULT_READ_ATTEMPTS: Final = 4


class MonitoringReadErrorKind(str, Enum):
    """Closed error classification for public reads that fail."""

    DATABASE_OPERATION_FAILED = 'DATABASE_OPERATION_FAILED'
    HISTORY_CONTRACT_VIOLATION = 'HISTORY_CONTRACT_VIOLATION'


class MonitoringReadError(RuntimeError):
    """Typed error raised when a public read returns a refusal or a transient failure."""

    def __init__(self, kind: MonitoringReadErrorKind, message: str) -> None:
        self.kind = kind
        super().__init__(message)


@dataclass(frozen=True, slots=True)
class TaskRow:
    """Task facts read from ``app.state`` and ``app.attempts``."""

    task_id: str
    task_name: str
    status: str
    enqueued_at: datetime | None
    started_at: datetime | None
    completed_at: datetime | None
    failed_at: datetime | None
    error_code: str | None
    retry_count: int
    worker_hostname: str | None = None
    max_retries: int | None = None


@dataclass(frozen=True, slots=True)
class AttemptInfo:
    """One attempt fact of a task run."""

    attempt: int
    worker_id: str | None
    started_at: datetime | None
    finished_at: datetime | None
    error_code: str | None
    claimed_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class TaskDetail:
    """The state and attempts of one task run."""

    task_row: TaskRow
    attempts: tuple[AttemptInfo, ...]
    ref: TaskRunRef[Any, Any, Any]
    workflow_id: str | None = None
    workflow_node_index: int | None = None


@dataclass(frozen=True, slots=True)
class WorkflowRunRow:
    """Workflow-run state under the field names the harness reads."""

    workflow_id: str
    status: str
    workflow_name: str
    workflow_version: int


@dataclass(frozen=True, slots=True)
class WorkflowNodeRow:
    """One graph step under the old ``nodes`` field names."""

    node_id: str
    node_status: str
    node_index: int = 0
    completed_at: datetime | None = None
    run_id: str | None = None


@dataclass(frozen=True, slots=True)
class WorkflowRunDetail:
    """The public workflow-run state of one run."""

    run: WorkflowRunRow
    nodes: tuple[WorkflowNodeRow, ...] = ()


@dataclass(frozen=True, slots=True)
class TaskSummary:
    """One task run from ``app.ops.list_runs``."""

    task_id: str
    task_name: str
    status: str
    worker_id: str | None = None


def _is_absent(reason: object) -> bool:
    return isinstance(
        reason,
        (
            horsies.RunNotFound,
            horsies.RunDroppedByRetention,
            horsies.RunNotFoundMayStillCommit,
            horsies.RunOfAnotherDefinition,
        ),
    )


def _read_error(subject: str, result: NotRead[Any]) -> MonitoringReadError:
    reason = result.reason
    kind = (
        MonitoringReadErrorKind.DATABASE_OPERATION_FAILED
        if isinstance(reason, horsies.TransientError)
        else MonitoringReadErrorKind.HISTORY_CONTRACT_VIOLATION
    )
    return MonitoringReadError(kind, f'{subject}: {reason!r}')


def db_uuid_of(value: object) -> str:
    """The database UUID text of a public run id, run ref, or old UUID text."""
    if isinstance(value, (TaskRunRef, horsies.DurableRunRef, horsies.GraphRunRef)):
        return str(value.id._uuid)  # pyright: ignore[reportPrivateUsage]
    if isinstance(value, (TaskRunId, WorkflowRunId)):
        return str(value._uuid)  # pyright: ignore[reportPrivateUsage]
    text = str(value)
    try:
        return str(UUID(text))
    except ValueError:
        pass
    task_parsed = TaskRunId.parse(text)
    if isinstance(task_parsed, horsies.Ok):
        return str(task_parsed.value._uuid)  # pyright: ignore[reportPrivateUsage]
    workflow_parsed = WorkflowRunId.parse(text)
    if isinstance(workflow_parsed, horsies.Ok):
        return str(workflow_parsed.value._uuid)  # pyright: ignore[reportPrivateUsage]
    raise MonitoringReadError(
        MonitoringReadErrorKind.HISTORY_CONTRACT_VIOLATION,
        f'{value!r} is not a UUID or a public run id text',
    )


def _task_ref(task_id: object) -> TaskRunRef[Any, Any, Any]:
    if isinstance(task_id, TaskRunRef):
        return task_id
    if isinstance(task_id, TaskRunId):
        return cast('TaskRunRef[Any, Any, Any]', TaskRunRef.of_id(task_id))
    text = str(task_id)
    parsed = TaskRunId.parse(text)
    if not isinstance(parsed, horsies.Ok):
        raise MonitoringReadError(
            MonitoringReadErrorKind.HISTORY_CONTRACT_VIOLATION,
            f'task id {text!r} is not a public TaskRunId text: {parsed.error}',
        )
    return cast('TaskRunRef[Any, Any, Any]', TaskRunRef.of_id(parsed.value))


def _workflow_ref(workflow_id: object) -> horsies.DurableRunRef[Any, Any, Any] | horsies.GraphRunRef[Any, Any]:
    if isinstance(workflow_id, (horsies.DurableRunRef, horsies.GraphRunRef)):
        return workflow_id
    if isinstance(workflow_id, WorkflowRunId):
        return cast('horsies.DurableRunRef[Any, Any, Any]', horsies.DurableRunRef.of_id(workflow_id))
    parsed = WorkflowRunId.parse(str(workflow_id))
    if not isinstance(parsed, horsies.Ok):
        raise MonitoringReadError(
            MonitoringReadErrorKind.HISTORY_CONTRACT_VIOLATION,
            f'workflow id {workflow_id!r} is not a public WorkflowRunId text: {parsed.error}',
        )
    return cast('horsies.DurableRunRef[Any, Any, Any]', horsies.DurableRunRef.of_id(parsed.value))


def _task_status_text(status: object) -> str:
    match status:
        case horsies.TaskRunOpen(code=code):
            match code:
                case horsies.TaskRunStateCode.WAITING | horsies.TaskRunStateCode.WAITS_FOR_WORKFLOW_RUN:
                    return 'PENDING'
                case horsies.TaskRunStateCode.CLAIMED:
                    return 'CLAIMED'
                case horsies.TaskRunStateCode.RUNNING | horsies.TaskRunStateCode.CANCELLING:
                    return 'RUNNING'
        case horsies.RunEnded(end=end):
            match end:
                case horsies.RunEndKind.DEADLINE_PASSED:
                    return 'EXPIRED'
                case _:
                    return end.value
    raise HorsiesReadDefect(f'unknown task run state {status!r}')


def _workflow_status_text(status: object) -> str:
    match status:
        case horsies.RunEnded(end=end):
            return 'EXPIRED' if end is horsies.RunEndKind.DEADLINE_PASSED else end.value
        case (
            horsies.WorkflowRunOpen()
            | horsies.WorkflowRunPaused()
            | horsies.WorkflowRunQuarantined()
            | horsies.WorkflowRunQuarantinedWhilePaused()
        ):
            return 'ACTIVE'
    raise HorsiesReadDefect(f'unknown workflow run state {status!r}')


class HorsiesReadDefect(RuntimeError):
    """A public read returned a state that this harness build does not know."""


def _attempt_time(fact: object, *names: str) -> datetime | None:
    for name in names:
        value = getattr(fact, name, None)
        if isinstance(value, datetime):
            return value
    return None


def _attempt_error_code(fact: object) -> str | None:
    end = getattr(fact, 'end', None)
    if isinstance(end, horsies.AttemptEndedByHorsies):
        return end.code.value
    if isinstance(end, horsies.AttemptFailed):
        return str(end.error.code)
    if isinstance(end, horsies.AttemptCancelled):
        return end.cause.value
    return None


def _attempt_info(fact: object) -> AttemptInfo:
    number = getattr(fact, 'number', None)
    if not isinstance(number, int):
        raise HorsiesReadDefect(f'attempt fact has no integer attempt number: {fact!r}')
    worker = getattr(fact, 'worker', None)
    worker_text = worker.to_text() if isinstance(worker, horsies.WorkerId) else None
    finished = _attempt_time(fact, 'ended_at', 'released_at')
    return AttemptInfo(
        attempt=number,
        worker_id=worker_text,
        started_at=_attempt_time(fact, 'began_at', 'claimed_at'),
        finished_at=finished,
        error_code=_attempt_error_code(fact),
        claimed_at=_attempt_time(fact, 'claimed_at'),
    )


def _detail_from_facts(
    ref: TaskRunRef[Any, Any, Any],
    state: horsies.TaskRunState,
    attempts: tuple[horsies.AttemptFacts, ...],
) -> TaskDetail:
    status = _task_status_text(state.state)
    attempt_infos = tuple(_attempt_info(fact) for fact in attempts)
    starts = [attempt.started_at for attempt in attempt_infos if attempt.started_at is not None]
    ends = [attempt.finished_at for attempt in attempt_infos if attempt.finished_at is not None]
    first_start = min(starts) if starts else None
    last_end = max(ends) if ends else None
    completed_at = last_end if status == 'COMPLETED' else None
    failed_at = last_end if status == 'FAILED' else None
    error_code = next(
        (attempt.error_code for attempt in reversed(attempt_infos) if attempt.error_code is not None),
        None,
    )
    row = TaskRow(
        task_id=ref.id.to_text(),
        task_name=state.task_name,
        status=status,
        enqueued_at=state.sent_at,
        started_at=first_start,
        completed_at=completed_at,
        failed_at=failed_at,
        error_code=error_code,
        retry_count=max(0, len(attempt_infos) - 1),
    )
    return TaskDetail(task_row=row, attempts=attempt_infos, ref=ref)


def task_attempt_started_epoch(detail: TaskDetail, *, attempt: int = 1) -> float | None:
    """The PostgreSQL UTC epoch when ``attempt`` started from a public task read."""
    for item in detail.attempts:
        if item.attempt == attempt and item.started_at is not None:
            return item.started_at.timestamp()
    if attempt == 1 and detail.task_row.started_at is not None:
        return detail.task_row.started_at.timestamp()
    return None


def task_terminal_epoch(detail: TaskDetail) -> float | None:
    """The task's terminal UTC timestamp from a public task read, if known."""
    terminal_dt = detail.task_row.completed_at or detail.task_row.failed_at
    if terminal_dt is not None:
        return terminal_dt.timestamp()
    attempt_ends = [item.finished_at for item in detail.attempts if item.finished_at is not None]
    return max(attempt_ends).timestamp() if attempt_ends else None


async def read_task_detail(app: AsyncHorsies, task_id: object) -> TaskDetail | None:
    """Read task state and attempts from the redesigned public API."""
    ref = _task_ref(task_id)
    state_result = await app.state(ref)
    if isinstance(state_result, Found):
        state = cast('horsies.TaskRunState', state_result.value)
    elif isinstance(state_result, NotRead):
        if _is_absent(state_result.reason):
            return None
        raise _read_error(f'state({ref.id})', state_result)
    else:
        raise HorsiesReadDefect(f'unexpected task state outcome {state_result!r}')
    attempts_result = await app.attempts(ref)
    if not isinstance(attempts_result, Found):
        if isinstance(attempts_result, NotRead):
            if _is_absent(attempts_result.reason):
                return None
            raise _read_error(f'attempts({ref.id})', attempts_result)
        raise HorsiesReadDefect(f'unexpected attempts outcome {attempts_result!r}')
    return _detail_from_facts(ref, state, attempts_result.value)


async def require_task_detail(app: AsyncHorsies, task_id: object) -> TaskDetail:
    """Read a task detail, failing closed if absent."""
    detail = await read_task_detail(app, task_id)
    if detail is None:
        raise RuntimeError(f'Task {task_id} not found through the public state and attempts reads')
    return detail


async def _wait_for_terminal_ref(app: AsyncHorsies, ref: TaskRunRef[Any, Any, Any], *, timeout_s: float) -> Any:
    deadline = time.monotonic() + timeout_s
    last_error: object = None
    while True:
        remaining_s = deadline - time.monotonic()
        if remaining_s <= 0.0:
            detail = await read_task_detail(app, ref)
            status = detail.task_row.status if detail is not None else 'NOT_FOUND'
            raise TimeoutError(
                f'Task {ref.id} did not reach terminal status within {timeout_s}s (status={status}, last_error={last_error})',
            )
        slice_s = max(MIN_WAIT_SLICE_MS / 1_000.0, min(remaining_s, 1.0))
        read = await app.wait(ref, max_wait=timedelta(seconds=slice_s))
        if isinstance(read, (horsies.Completed, horsies.NotCompleted)):
            return read
        if isinstance(read, NotRead):
            last_error = read.reason
            if isinstance(read.reason, horsies.TransientError):
                await asyncio.sleep(min(TRANSIENT_READ_RETRY_S, max(0.0, deadline - time.monotonic())))
                continue
            detail = await read_task_detail(app, ref)
            if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
                return read
            raise TimeoutError(f'Task {ref.id} wait refused within {timeout_s}s: {read.reason!r}')
        last_error = read
        detail = await read_task_detail(app, ref)
        if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
            return read
        await asyncio.sleep(min(TRANSIENT_READ_RETRY_S, max(0.0, deadline - time.monotonic())))


async def wait_task_detail(app: AsyncHorsies, task_id: object, *, timeout_s: float) -> TaskDetail:
    """Wait until a task run is terminal, then return its public detail."""
    ref = _task_ref(task_id)
    await _wait_for_terminal_ref(app, ref, timeout_s=timeout_s)
    return await require_task_detail(app, ref)


async def wait_task_handle_detail(
    app: AsyncHorsies,
    handle: TaskRunRef[Any, Any, Any],
    *,
    timeout_s: float,
) -> tuple[Any, TaskDetail]:
    """Wait until a task ref is terminal and return its public outcome and detail."""
    read = await _wait_for_terminal_ref(app, handle, timeout_s=timeout_s)
    return read, await require_task_detail(app, handle)


async def wait_tasks_detail(app: AsyncHorsies, task_ids: Sequence[object], *, timeout_s: float) -> list[TaskDetail]:
    """Wait concurrently for every task in ``task_ids`` and return their details."""
    if not task_ids:
        return []
    return list(await asyncio.gather(*(wait_task_detail(app, item, timeout_s=timeout_s) for item in task_ids)))


def _node_status_of(step: object) -> str:
    match step:
        case horsies.StepOpen():
            return 'PENDING'
        case horsies.StepEnded(end=end):
            return 'EXPIRED' if end is horsies.RunEndKind.DEADLINE_PASSED else end.value
        case horsies.StepSkipped():
            return 'SKIPPED'
        case horsies.StepReleased():
            return 'RELEASED'
    raise HorsiesReadDefect(f'unknown step fact {step!r}')


def _node_run_id_of(step: object) -> str | None:
    run = getattr(step, 'run', None)
    if isinstance(run, horsies.StepHasRun):
        return run.run.to_text()
    return None


async def _read_workflow_nodes(
    app: AsyncHorsies,
    ref: horsies.DurableRunRef[Any, Any, Any] | horsies.GraphRunRef[Any, Any],
) -> tuple[WorkflowNodeRow, ...]:
    nodes: list[WorkflowNodeRow] = []
    after: PageCursor | None = None
    for _ in range(10_000):
        found = await app.steps(ref, page_size=TASK_LIST_PAGE_LIMIT, after=after)
        if isinstance(found, Found):
            for step in found.value.items:
                node = getattr(step, 'node', None)
                if isinstance(node, str):
                    number = getattr(step, 'number', 0)
                    nodes.append(
                        WorkflowNodeRow(
                            node_id=node,
                            node_status=_node_status_of(step),
                            node_index=int(number) if isinstance(number, int) else 0,
                            run_id=_node_run_id_of(step),
                        ),
                    )
            after = found.value.next_page
            if after is None:
                return tuple(nodes)
        elif isinstance(found, NotRead):
            if isinstance(found.reason, horsies.GraphNotBuiltYet):
                return ()
            raise _read_error(f'steps({ref.id})', found)
        else:
            raise HorsiesReadDefect(f'unexpected steps outcome {found!r}')
    raise RuntimeError(f'steps({ref.id}) returned more than 10,000 pages')


def _workflow_detail_of(
    ref: object,
    state: horsies.WorkflowRunState,
    nodes: tuple[WorkflowNodeRow, ...] = (),
) -> WorkflowRunDetail:
    workflow_id = getattr(getattr(ref, 'id', None), 'to_text', lambda: str(ref))()
    return WorkflowRunDetail(
        run=WorkflowRunRow(
            workflow_id=str(workflow_id),
            status=_workflow_status_text(state.state),
            workflow_name=state.workflow_name,
            workflow_version=state.workflow_version,
        ),
        nodes=nodes,
    )


async def read_workflow_detail(app: AsyncHorsies, workflow_id: object) -> WorkflowRunDetail | None:
    """Read workflow-run state and graph steps through the redesigned public API."""
    ref = _workflow_ref(workflow_id)
    result = await app.state(ref)
    if isinstance(result, Found):
        nodes = await _read_workflow_nodes(app, ref)
        return _workflow_detail_of(ref, cast('horsies.WorkflowRunState', result.value), nodes)
    if isinstance(result, NotRead):
        if _is_absent(result.reason):
            return None
        raise _read_error(f'state({workflow_id})', result)
    raise HorsiesReadDefect(f'unexpected workflow state outcome {result!r}')


async def wait_workflow_handle_detail(
    app: AsyncHorsies,
    handle: horsies.DurableRunRef[Any, Any, Any] | horsies.GraphRunRef[Any, Any],
    *,
    timeout_s: float,
) -> tuple[Any, WorkflowRunDetail]:
    """Wait until a workflow run is terminal and return its public outcome and detail."""
    deadline = time.monotonic() + timeout_s
    last_error: object = None
    while True:
        remaining_s = deadline - time.monotonic()
        if remaining_s <= 0.0:
            detail = await read_workflow_detail(app, handle)
            status = detail.run.status if detail is not None else 'NOT_FOUND'
            raise TimeoutError(
                f'Workflow {handle.id} did not reach terminal status within {timeout_s}s '
                f'(status={status}, last_error={last_error})',
            )
        slice_s = max(MIN_WAIT_SLICE_MS / 1_000.0, min(remaining_s, 1.0))
        read = await app.wait(handle, max_wait=timedelta(seconds=slice_s))
        if isinstance(read, (horsies.Completed, horsies.NotCompleted)):
            detail = await read_workflow_detail(app, handle)
            if detail is None:
                raise RuntimeError(f'Workflow {handle.id} missing from state after terminal wait')
            return read, detail
        if isinstance(read, NotRead):
            last_error = read.reason
            if isinstance(read.reason, horsies.TransientError):
                await asyncio.sleep(min(TRANSIENT_READ_RETRY_S, max(0.0, deadline - time.monotonic())))
                continue
            detail = await read_workflow_detail(app, handle)
            if detail is not None and detail.run.status in TERMINAL_WORKFLOW_STATUSES:
                return read, detail
            raise TimeoutError(f'Workflow {handle.id} wait refused within {timeout_s}s: {read.reason!r}')
        last_error = read
        detail = await read_workflow_detail(app, handle)
        if detail is not None and detail.run.status in TERMINAL_WORKFLOW_STATUSES:
            return read, detail
        await asyncio.sleep(min(TRANSIENT_READ_RETRY_S, max(0.0, deadline - time.monotonic())))


async def wait_worker_state_published(
    app: AsyncHorsies,
    *,
    hostname: str,
    since_utc: datetime,
    timeout_s: float,
) -> str:
    """Wait via ``ops.health`` for a worker snapshot from ``hostname`` no older than ``since_utc``."""
    deadline = time.monotonic() + timeout_s
    last_err: object = None
    while time.monotonic() < deadline:
        result = await app.ops.health()
        if isinstance(result, Found):
            matching = [
                worker
                for worker in result.value.workers
                if isinstance(worker, horsies.WorkerFacts)
                and worker.hostname == hostname
                and worker.snapshot_at >= since_utc
            ]
            if matching:
                matching.sort(key=lambda worker: worker.snapshot_at, reverse=True)
                return matching[0].id.to_text()
        else:
            last_err = result
        await asyncio.sleep(WORKER_STATE_POLL_S)
    raise RuntimeError(
        f'Worker on hostname={hostname!r} did not publish health after {since_utc.isoformat()} '
        f'within {timeout_s}s (last_err={last_err})',
    )


async def list_task_summaries_by_name(app: AsyncHorsies, *, task_name: str) -> list[TaskSummary]:
    """Return every live or archived task run for ``task_name`` through ``ops.list_runs``."""
    collected: list[TaskSummary] = []
    after: PageCursor | None = None
    for _ in range(10_000):
        found = await app.ops.list_runs(
            horsies.RunFilter.task_runs(task=task_name),
            page_size=TASK_LIST_PAGE_LIMIT,
            after=after,
        )
        if isinstance(found, Found):
            for item in found.value.items:
                if isinstance(item, horsies.TaskRunSummary):
                    collected.append(
                        TaskSummary(
                            task_id=item.run.to_text(),
                            task_name=item.name,
                            status=_task_status_text(item.state),
                        ),
                    )
            after = found.value.next_page
            if after is None:
                return collected
        elif isinstance(found, NotRead):
            raise _read_error(f'list_runs({task_name!r})', found)
        else:
            raise HorsiesReadDefect(f'unexpected list_runs outcome {found!r}')
    raise RuntimeError(f'list_runs({task_name!r}) returned more than 10,000 pages')


async def list_task_ids_by_name(app: AsyncHorsies, *, task_name: str) -> list[str]:
    """Return every live or archived task id for ``task_name`` through ``ops.list_runs``."""
    summaries = await list_task_summaries_by_name(app, task_name=task_name)
    return sorted({row.task_id for row in summaries})


async def read_task_summary(app: AsyncHorsies, *, task_id: object, task_name: str) -> TaskSummary | None:
    """Read one task summary by id and name through ``ops.list_runs``."""
    wanted = _task_ref(task_id).id.to_text()
    for row in await list_task_summaries_by_name(app, task_name=task_name):
        if row.task_id == wanted:
            return row
    return None


async def read_task_result_text(app: AsyncHorsies, task_id: object) -> str | None:
    """Return the stored result of a completed task as text, else ``None``."""
    ref = _task_ref(task_id)
    outcome = await app.wait(ref, max_wait=timedelta(0))
    if isinstance(outcome, horsies.Completed):
        return str(outcome.value)
    return None


async def count_live_tasks(app: AsyncHorsies) -> int:
    """Count live task runs through ``ops.list_runs``."""
    count = 0
    after: PageCursor | None = None
    for _ in range(10_000):
        found = await app.ops.list_runs(
            horsies.RunFilter.live_task_runs(),
            page_size=TASK_LIST_PAGE_LIMIT,
            after=after,
        )
        if isinstance(found, Found):
            count += len(found.value.items)
            after = found.value.next_page
            if after is None:
                return count
        elif isinstance(found, NotRead):
            raise _read_error('list_runs(live)', found)
        else:
            raise HorsiesReadDefect(f'unexpected list_runs outcome {found!r}')
    raise RuntimeError('list_runs(live) returned more than 10,000 pages')
