"""Public redesigned Perennial read and wait helpers for the fault harness.

All task, workflow, attempt, worker and run-list reads use the redesigned ``AsyncPerennial`` public API. The small
view dataclasses below keep the field names that the verdict functions and the fault row helpers read.
"""

from __future__ import annotations

import asyncio
import os
import time
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Final, cast
from uuid import UUID

import psycopg

import perennial
from perennial import (
    AsyncPerennial,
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
    failed_reason: str | None = None


@dataclass(frozen=True, slots=True)
class AttemptClaimsCountedInfo:
    count: int
    first_claimed_at: datetime


@dataclass(frozen=True, slots=True)
class AttemptRecordedByWorkerInfo:
    kind: str = 'worker'


@dataclass(frozen=True, slots=True)
class AttemptRecordedByRecoveryInfo:
    kind: str = 'recovery'


@dataclass(frozen=True, slots=True)
class AttemptRecordedByCancelInfo:
    kind: str = 'cancel'


@dataclass(frozen=True, slots=True)
class AttemptFinalizingNotMarkedInfo:
    kind: str = 'not_marked'


@dataclass(frozen=True, slots=True)
class AttemptFinalizingMarkedInfo:
    kind: str = 'marked'


@dataclass(frozen=True, slots=True)
class AttemptPhasesCapturedInfo:
    kind: str
    claimed_at: datetime
    claims: AttemptClaimsCountedInfo
    recorded_by: object
    finalizing: object


@dataclass(frozen=True, slots=True)
class AttemptInfo:
    """One attempt fact of a task run."""

    attempt: int
    worker_id: str | None
    started_at: datetime | None
    finished_at: datetime | None
    error_code: str | None
    claimed_at: datetime | None = None
    outcome: str | None = None
    error_message: str | None = None
    will_retry: bool | None = None
    failed_reason: str | None = None
    worker_hostname: str | None = None
    phases: AttemptPhasesCapturedInfo | None = None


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
    quarantine_reason: str | None = None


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
            perennial.RunNotFound,
            perennial.RunDroppedByRetention,
            perennial.RunDroppedOutsideRetention,
            perennial.RunNotFoundMayStillCommit,
        ),
    )


def _read_error(subject: str, result: NotRead[Any]) -> MonitoringReadError:
    reason = result.reason
    kind = (
        MonitoringReadErrorKind.DATABASE_OPERATION_FAILED
        if isinstance(reason, perennial.TransientError)
        else MonitoringReadErrorKind.HISTORY_CONTRACT_VIOLATION
    )
    return MonitoringReadError(kind, f'{subject}: {reason!r}')


def worker_db_id_of(value: object) -> int:
    """The database integer ``perennial_workers.worker_id`` of a public WorkerId or its text."""
    if isinstance(value, perennial.WorkerId):
        return int(value._value)  # pyright: ignore[reportPrivateUsage]
    text = str(value)
    if text.isdigit():
        return int(text)
    parsed = perennial.WorkerId.parse(text)
    if isinstance(parsed, perennial.Ok):
        return int(parsed.value._value)  # pyright: ignore[reportPrivateUsage]
    raise ValueError(f'{value!r} is neither a database worker id nor a public WorkerId text')


def db_uuid_of(value: object) -> str:
    """The database UUID text of a public run id, run ref, or old UUID text."""
    if isinstance(value, (TaskRunRef, perennial.DurableRunRef, perennial.GraphRunRef)):
        return str(value.id._uuid)  # pyright: ignore[reportPrivateUsage]
    if isinstance(value, (TaskRunId, WorkflowRunId)):
        return str(value._uuid)  # pyright: ignore[reportPrivateUsage]
    text = str(value)
    try:
        return str(UUID(text))
    except ValueError:
        pass
    task_parsed = TaskRunId.parse(text)
    if isinstance(task_parsed, perennial.Ok):
        return str(task_parsed.value._uuid)  # pyright: ignore[reportPrivateUsage]
    workflow_parsed = WorkflowRunId.parse(text)
    if isinstance(workflow_parsed, perennial.Ok):
        return str(workflow_parsed.value._uuid)  # pyright: ignore[reportPrivateUsage]
    raise MonitoringReadError(
        MonitoringReadErrorKind.HISTORY_CONTRACT_VIOLATION,
        f'{value!r} is not a UUID or a public run id text',
    )


def _task_id_from_text(text: str) -> TaskRunId | None:
    parsed = TaskRunId.parse(text)
    if isinstance(parsed, perennial.Ok):
        return parsed.value
    try:
        return TaskRunId._from_uuid(UUID(text))  # pyright: ignore[reportPrivateUsage]
    except ValueError:
        return None


def _workflow_id_from_text(text: str) -> WorkflowRunId | None:
    parsed = WorkflowRunId.parse(text)
    if isinstance(parsed, perennial.Ok):
        return parsed.value
    try:
        return WorkflowRunId._from_uuid(UUID(text))  # pyright: ignore[reportPrivateUsage]
    except ValueError:
        return None


def _task_ref(task_id: object) -> TaskRunRef[Any, Any, Any]:
    if isinstance(task_id, TaskRunRef):
        return task_id
    if isinstance(task_id, TaskRunId):
        return cast('TaskRunRef[Any, Any, Any]', TaskRunRef.of_id(task_id))
    text = str(task_id)
    parsed_id = _task_id_from_text(text)
    if parsed_id is None:
        raise MonitoringReadError(
            MonitoringReadErrorKind.HISTORY_CONTRACT_VIOLATION,
            f'task id {text!r} is not a TaskRunId text or a UUID',
        )
    return cast('TaskRunRef[Any, Any, Any]', TaskRunRef.of_id(parsed_id))


def _workflow_run_id(workflow_id: object) -> WorkflowRunId:
    if isinstance(workflow_id, WorkflowRunId):
        return workflow_id
    text = str(workflow_id)
    parsed_id = _workflow_id_from_text(text)
    if parsed_id is None:
        raise MonitoringReadError(
            MonitoringReadErrorKind.HISTORY_CONTRACT_VIOLATION,
            f'workflow id {text!r} is not a WorkflowRunId text or a UUID',
        )
    return parsed_id


async def _workflow_ref(
    app: AsyncPerennial, workflow_id: object
) -> perennial.DurableRunRef[Any, Any, Any] | perennial.GraphRunRef[Any, Any] | None:
    """The ref of the run in the form that the run has (a graph or a durable function), or None when there is no run."""
    if isinstance(workflow_id, (perennial.DurableRunRef, perennial.GraphRunRef)):
        return workflow_id
    found = await app.workflow_run(_workflow_run_id(workflow_id))
    if isinstance(found, Found):
        return found.value
    if _is_absent(found.reason):
        return None
    raise _read_error(f'workflow_run({workflow_id})', found)


def _task_status_text(status: object) -> str:
    match status:
        case perennial.TaskRunOpen(code=code):
            match code:
                case perennial.TaskRunStateCode.WAITING | perennial.TaskRunStateCode.WAITS_FOR_WORKFLOW_RUN:
                    return 'PENDING'
                case perennial.TaskRunStateCode.CLAIMED:
                    return 'CLAIMED'
                case perennial.TaskRunStateCode.RUNNING | perennial.TaskRunStateCode.CANCELLING:
                    return 'RUNNING'
        case perennial.RunEnded(end=end):
            match end:
                case perennial.RunEndKind.DEADLINE_PASSED:
                    return 'EXPIRED'
                case _:
                    return end.value
    raise PerennialReadDefect(f'unknown task run state {status!r}')


def _workflow_status_text(status: object) -> str:
    match status:
        case perennial.RunEnded(end=end):
            return 'EXPIRED' if end is perennial.RunEndKind.DEADLINE_PASSED else end.value
        case (
            perennial.WorkflowRunOpen()
            | perennial.WorkflowRunPaused()
            | perennial.WorkflowRunQuarantined()
            | perennial.WorkflowRunQuarantinedWhilePaused()
        ):
            return 'ACTIVE'
    raise PerennialReadDefect(f'unknown workflow run state {status!r}')


class PerennialReadDefect(RuntimeError):
    """A public read returned a state that this harness build does not know."""


def _attempt_time(fact: object, *names: str) -> datetime | None:
    for name in names:
        value = getattr(fact, name, None)
        if isinstance(value, datetime):
            return value
    return None


def _attempt_error_code(fact: object) -> str | None:
    end = getattr(fact, 'end', None)
    if isinstance(end, perennial.AttemptEndedByEngine):
        return end.code.value
    if isinstance(end, perennial.AttemptFailed):
        return str(end.error.code)
    if isinstance(end, perennial.AttemptCancelled):
        return end.cause.value
    return None


def _attempt_outcome(fact: object) -> str | None:
    end = getattr(fact, 'end', None)
    if end is None:
        if isinstance(fact, perennial.AttemptReleasedAtDrain):
            return 'RELEASED_AT_DRAIN'
        return 'RUNNING' if getattr(fact, 'began_at', None) is not None else 'CLAIMED'
    if isinstance(end, perennial.AttemptCompleted):
        return 'COMPLETED'
    if isinstance(end, perennial.AttemptFailed):
        return 'FAILED'
    if isinstance(end, perennial.AttemptCancelled):
        return 'CANCELLED'
    if isinstance(end, perennial.AttemptEndedByEngine):
        return 'TIMED_OUT' if end.code is perennial.BuiltInCode.TASK_TIMEOUT else 'WORKER_FAILURE'
    return None


def _attempt_recorded_by(fact: object) -> object:
    end = getattr(fact, 'end', None)
    if isinstance(end, perennial.AttemptEndedByEngine) and end.ended_by is perennial.EndedBy.RECOVERY:
        return AttemptRecordedByRecoveryInfo()
    if isinstance(end, perennial.AttemptCancelled):
        return AttemptRecordedByCancelInfo()
    return AttemptRecordedByWorkerInfo()


def _attempt_phases(fact: object) -> AttemptPhasesCapturedInfo:
    claimed_at = _attempt_time(fact, 'claimed_at')
    if claimed_at is None:
        claimed_at = _attempt_time(fact, 'began_at', 'ended_at', 'released_at') or datetime.min
    claims = getattr(fact, 'claims', 1)
    count = claims if isinstance(claims, int) else 1
    return AttemptPhasesCapturedInfo(
        kind='captured',
        claimed_at=claimed_at,
        claims=AttemptClaimsCountedInfo(count=count, first_claimed_at=claimed_at),
        recorded_by=_attempt_recorded_by(fact),
        finalizing=AttemptFinalizingNotMarkedInfo(),
    )


def _attempt_info(fact: object) -> AttemptInfo:
    number = getattr(fact, 'number', None)
    if not isinstance(number, int):
        raise PerennialReadDefect(f'attempt fact has no integer attempt number: {fact!r}')
    worker = getattr(fact, 'worker', None)
    worker_text = worker.to_text() if isinstance(worker, perennial.WorkerId) else None
    end = getattr(fact, 'end', None)
    finished = _attempt_time(end, 'ended_at') if end is not None else None
    if finished is None:
        finished = _attempt_time(fact, 'ended_at', 'released_at')
    message = getattr(end, 'detail', None)
    return AttemptInfo(
        attempt=number,
        worker_id=worker_text,
        started_at=_attempt_time(fact, 'began_at'),
        finished_at=finished,
        error_code=_attempt_error_code(fact),
        claimed_at=_attempt_time(fact, 'claimed_at'),
        outcome=_attempt_outcome(fact),
        error_message=str(message) if message is not None else None,
        will_retry=False,
        failed_reason=None,
        phases=_attempt_phases(fact),
    )


def _detail_from_facts(
    ref: TaskRunRef[Any, Any, Any],
    state: perennial.TaskRunFacts,
    attempts: tuple[perennial.AttemptFacts, ...],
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
        task_id=db_uuid_of(ref),
        task_name=state.task_name,
        status=status,
        enqueued_at=state.sent_at,
        started_at=first_start,
        completed_at=completed_at,
        failed_at=failed_at,
        error_code=error_code,
        retry_count=max(0, len(attempt_infos) - 1),
    )
    workflow_id: str | None = None
    workflow_node_index: int | None = None
    origin = state.origin
    if isinstance(origin, perennial.SentByRun) and isinstance(origin.run_id, WorkflowRunId):
        workflow_id = db_uuid_of(origin.run_id)
        if isinstance(origin.step, int) and origin.step >= 1:
            workflow_node_index = origin.step - 1
    return TaskDetail(
        task_row=row,
        attempts=attempt_infos,
        ref=ref,
        workflow_id=workflow_id,
        workflow_node_index=workflow_node_index,
    )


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


async def read_task_detail(app: AsyncPerennial, task_id: object) -> TaskDetail | None:
    """Read task state and attempts from the redesigned public API."""
    ref = _task_ref(task_id)
    state_result = await app.state(ref)
    if isinstance(state_result, Found):
        state = cast('perennial.TaskRunFacts', state_result.value)
    elif isinstance(state_result, NotRead):
        if _is_absent(state_result.reason):
            return None
        raise _read_error(f'state({ref.id})', state_result)
    else:
        raise PerennialReadDefect(f'unexpected task state outcome {state_result!r}')
    attempts_result = await app.attempts(ref)
    if not isinstance(attempts_result, Found):
        if isinstance(attempts_result, NotRead):
            if _is_absent(attempts_result.reason):
                return None
            raise _read_error(f'attempts({ref.id})', attempts_result)
        raise PerennialReadDefect(f'unexpected attempts outcome {attempts_result!r}')
    return _detail_from_facts(ref, state, attempts_result.value)


async def require_task_detail(app: AsyncPerennial, task_id: object) -> TaskDetail:
    """Read a task detail, failing closed if absent."""
    detail = await read_task_detail(app, task_id)
    if detail is None:
        raise RuntimeError(f'Task {task_id} not found through the public state and attempts reads')
    return detail


async def _wait_for_terminal_ref(app: AsyncPerennial, ref: TaskRunRef[Any, Any, Any], *, timeout_s: float) -> Any:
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
        if not isinstance(read, (NotRead, perennial.StillOpen)):
            # Every other answer is the end of the run: a declared error comes as itself.
            return read
        if isinstance(read, NotRead):
            last_error = read.reason
            if isinstance(read.reason, perennial.TransientError):
                await asyncio.sleep(min(TRANSIENT_READ_RETRY_S, max(0.0, deadline - time.monotonic())))
                continue
            detail = await read_task_detail(app, ref)
            if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
                return read
            raise TimeoutError(f'Task {ref.id} wait refused within {timeout_s}s: {read.reason!r}')
        last_error = read
        detail = await read_task_detail(app, ref)
        if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
            # The run ended after the last read of the wait: `read` still says open, and the next wait has the end.
            continue
        await asyncio.sleep(min(TRANSIENT_READ_RETRY_S, max(0.0, deadline - time.monotonic())))


async def wait_task_detail(app: AsyncPerennial, task_id: object, *, timeout_s: float) -> TaskDetail:
    """Wait until a task run is terminal, then return its public detail."""
    ref = _task_ref(task_id)
    await _wait_for_terminal_ref(app, ref, timeout_s=timeout_s)
    return await require_task_detail(app, ref)


async def wait_task_handle_detail(
    app: AsyncPerennial,
    handle: TaskRunRef[Any, Any, Any] | object,
    *,
    timeout_s: float,
) -> tuple[Any, TaskDetail]:
    """Wait until a task ref is terminal and return its public outcome and detail."""
    ref = getattr(handle, 'ref', handle)
    read = await _wait_for_terminal_ref(app, cast('TaskRunRef[Any, Any, Any]', ref), timeout_s=timeout_s)
    return read, await require_task_detail(app, cast('TaskRunRef[Any, Any, Any]', ref))


async def wait_tasks_detail(app: AsyncPerennial, task_ids: Sequence[object], *, timeout_s: float) -> list[TaskDetail]:
    """Wait concurrently for every task in ``task_ids`` and return their details."""
    if not task_ids:
        return []
    return list(await asyncio.gather(*(wait_task_detail(app, item, timeout_s=timeout_s) for item in task_ids)))


def _node_status_of(step: object) -> str:
    match step:
        case perennial.StepOpen(state=state):
            match state:
                case perennial.StepStateCode.PENDING:
                    return 'PENDING'
                case perennial.StepStateCode.READY:
                    return 'ENQUEUED'
                case perennial.StepStateCode.STARTED:
                    return 'RUNNING'
                case _:
                    return state.value
        case perennial.StepEnded(end=end):
            return 'EXPIRED' if end is perennial.RunEndKind.DEADLINE_PASSED else end.value
        case perennial.StepSkipped():
            return 'SKIPPED'
        case perennial.StepKeptRunning():
            return 'KEPT_RUNNING'
    raise PerennialReadDefect(f'unknown step fact {step!r}')


def _node_run_id_of(step: object) -> str | None:
    run = getattr(step, 'run', None)
    if isinstance(run, perennial.StepHasRun):
        return db_uuid_of(run.run_id)
    return None


def _workflow_node_ended_at_map(workflow_run_id: object) -> dict[int, datetime]:
    db_url = os.environ.get('FAULT_DIRECT_DB_URL') or os.environ.get('FAULT_DB_URL')
    if not db_url:
        return {}
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT step_seq, ended_at
                FROM perennial.perennial_workflow_run_steps
                WHERE workflow_run_id = %s::uuid AND ended_at IS NOT NULL
                """,
                (db_uuid_of(workflow_run_id),),
            )
            return {int(seq): ended for seq, ended in cur.fetchall() if ended is not None}


async def _read_workflow_nodes(
    app: AsyncPerennial,
    ref: perennial.DurableRunRef[Any, Any, Any] | perennial.GraphRunRef[Any, Any],
) -> tuple[WorkflowNodeRow, ...]:
    nodes: list[WorkflowNodeRow] = []
    ended_at_by_seq = await asyncio.to_thread(_workflow_node_ended_at_map, ref)
    after: PageCursor | None = None
    for _ in range(10_000):
        found = await app.steps(ref, page_size=TASK_LIST_PAGE_LIMIT, after=after)
        if isinstance(found, Found):
            for step in found.value.items:
                node = getattr(step, 'node', None)
                if isinstance(node, str):
                    number = getattr(step, 'number', 0)
                    completed_at = None
                    if isinstance(step, perennial.StepEnded) and step.end is perennial.RunEndKind.COMPLETED:
                        if isinstance(number, int):
                            completed_at = ended_at_by_seq.get(number)
                        if completed_at is None:
                            completed_at = step.recorded_at
                    nodes.append(
                        WorkflowNodeRow(
                            node_id=node,
                            node_status=_node_status_of(step),
                            node_index=max(0, int(number) - 1) if isinstance(number, int) else 0,
                            completed_at=completed_at,
                            run_id=_node_run_id_of(step),
                        ),
                    )
            after = found.value.next_page
            if after is None:
                return tuple(nodes)
        elif isinstance(found, NotRead):
            if isinstance(found.reason, perennial.GraphNotBuiltYet):
                return ()
            raise _read_error(f'steps({ref.id})', found)
        else:
            raise PerennialReadDefect(f'unexpected steps outcome {found!r}')
    raise RuntimeError(f'steps({ref.id}) returned more than 10,000 pages')


def _workflow_detail_of(
    ref: object,
    state: perennial.WorkflowRunFacts,
    nodes: tuple[WorkflowNodeRow, ...] = (),
) -> WorkflowRunDetail:
    workflow_id = db_uuid_of(ref)
    quarantine_reason = None
    match state.state:
        case (
            perennial.WorkflowRunQuarantined(quarantine=quarantine)
            | perennial.WorkflowRunQuarantinedWhilePaused(quarantine=quarantine)
        ):
            quarantine_reason = quarantine.reason.value
    return WorkflowRunDetail(
        run=WorkflowRunRow(
            workflow_id=str(workflow_id),
            status=_workflow_status_text(state.state),
            workflow_name=state.workflow_name,
            workflow_version=state.workflow_version,
            quarantine_reason=quarantine_reason,
        ),
        nodes=nodes,
    )


async def read_workflow_detail(app: AsyncPerennial, workflow_id: object) -> WorkflowRunDetail | None:
    """Read workflow-run state and graph steps through the redesigned public API."""
    ref = await _workflow_ref(app, workflow_id)
    if ref is None:
        return None
    result = await app.state(ref)
    if isinstance(result, Found):
        nodes = await _read_workflow_nodes(app, ref)
        return _workflow_detail_of(ref, cast('perennial.WorkflowRunFacts', result.value), nodes)
    if isinstance(result, NotRead):
        if _is_absent(result.reason):
            return None
        raise _read_error(f'state({workflow_id})', result)
    raise PerennialReadDefect(f'unexpected workflow state outcome {result!r}')


async def wait_workflow_handle_detail(
    app: AsyncPerennial,
    handle: perennial.DurableRunRef[Any, Any, Any] | perennial.GraphRunRef[Any, Any] | object,
    *,
    timeout_s: float,
) -> tuple[Any, WorkflowRunDetail]:
    """Wait until a workflow run is terminal and return its public outcome and detail."""
    handle = cast(
        'perennial.DurableRunRef[Any, Any, Any] | perennial.GraphRunRef[Any, Any]',
        getattr(handle, 'ref', handle),
    )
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
        if not isinstance(read, (NotRead, perennial.StillOpen)):
            # Every other answer is the end of the run: a declared error comes as itself.
            detail = await read_workflow_detail(app, handle)
            if detail is None:
                raise RuntimeError(f'Workflow {handle.id} missing from state after terminal wait')
            return read, detail
        if isinstance(read, NotRead):
            last_error = read.reason
            if isinstance(read.reason, perennial.TransientError):
                await asyncio.sleep(min(TRANSIENT_READ_RETRY_S, max(0.0, deadline - time.monotonic())))
                continue
            detail = await read_workflow_detail(app, handle)
            if detail is not None and detail.run.status in TERMINAL_WORKFLOW_STATUSES:
                return read, detail
            raise TimeoutError(f'Workflow {handle.id} wait refused within {timeout_s}s: {read.reason!r}')
        last_error = read
        detail = await read_workflow_detail(app, handle)
        if detail is not None and detail.run.status in TERMINAL_WORKFLOW_STATUSES:
            # The run ended after the last read of the wait: `read` still says open, and the next wait has the end.
            continue
        await asyncio.sleep(min(TRANSIENT_READ_RETRY_S, max(0.0, deadline - time.monotonic())))


async def wait_worker_state_published(
    app: AsyncPerennial,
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
                if isinstance(worker, perennial.WorkerFacts)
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


async def list_task_summaries_by_name(app: AsyncPerennial, *, task_name: str) -> list[TaskSummary]:
    """Return every open and ended task run for ``task_name`` through ``ops.list_runs``, each run once.

    The open runs are read first: a run that ends between the two lists is in both, and its ended row counts."""
    collected: dict[str, TaskSummary] = {}
    for run_filter in (
        perennial.RunFilter.open_task_runs(task=task_name),
        perennial.RunFilter.ended_task_runs(task=task_name),
    ):
        for summary in await _task_summaries_of(app, run_filter, task_name=task_name):
            collected[summary.task_id] = summary
    return list(collected.values())


async def _task_summaries_of(app: AsyncPerennial, run_filter: perennial.RunFilter, *, task_name: str) -> list[TaskSummary]:
    collected: list[TaskSummary] = []
    after: PageCursor | None = None
    for _ in range(10_000):
        found = await app.ops.list_runs(run_filter, page_size=TASK_LIST_PAGE_LIMIT, after=after)
        if isinstance(found, Found):
            for item in found.value.items:
                if isinstance(item, perennial.TaskRunSummary):
                    collected.append(
                        TaskSummary(
                            task_id=db_uuid_of(item.run_id),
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
            raise PerennialReadDefect(f'unexpected list_runs outcome {found!r}')
    raise RuntimeError(f'list_runs({task_name!r}) returned more than 10,000 pages')


def _list_task_ids_by_name_sql(task_name: str) -> list[str]:
    db_url = os.environ.get('FAULT_DIRECT_DB_URL') or os.environ.get('FAULT_DB_URL')
    if not db_url:
        raise RuntimeError('list_task_ids_by_name needs FAULT_DIRECT_DB_URL or FAULT_DB_URL')
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT t.id::text AS task_run_id
                FROM perennial.perennial_task_runs t
                JOIN perennial.perennial_task_names n ON n.task_name_id = t.task_name_id
                WHERE n.name = %s
                UNION
                SELECT e.task_run_id::text AS task_run_id
                FROM perennial.perennial_task_run_ends e
                JOIN perennial.perennial_task_names n ON n.task_name_id = e.task_name_id
                WHERE n.name = %s
                ORDER BY task_run_id
                """,
                (task_name, task_name),
            )
            return [str(row[0]) for row in cur.fetchall()]


async def list_task_ids_by_name(app: AsyncPerennial, *, task_name: str) -> list[str]:
    """Return every live or archived task id for ``task_name``.

    The ids come from ``ops.list_runs`` and from the task-run fact tables, so a run that one of the
    two leaves out is still in the result.
    """
    open_summaries = await list_task_summaries_by_name(app, task_name=task_name)
    archived_ids = await asyncio.to_thread(_list_task_ids_by_name_sql, task_name)
    return sorted({row.task_id for row in open_summaries} | set(archived_ids))


async def read_task_summary(app: AsyncPerennial, *, task_id: object, task_name: str) -> TaskSummary | None:
    """Read one task summary by id and name through ``ops.list_runs``."""
    wanted = db_uuid_of(task_id)
    for row in await list_task_summaries_by_name(app, task_name=task_name):
        if row.task_id == wanted:
            return row
    return None


async def count_live_tasks(app: AsyncPerennial) -> int:
    """Count live task runs through ``ops.list_runs``."""
    count = 0
    after: PageCursor | None = None
    for _ in range(10_000):
        found = await app.ops.list_runs(
            perennial.RunFilter.open_task_runs(states=frozenset({perennial.TaskRunStateCode.CLAIMED, perennial.TaskRunStateCode.RUNNING, perennial.TaskRunStateCode.CANCELLING})),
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
            raise PerennialReadDefect(f'unexpected list_runs outcome {found!r}')
    raise RuntimeError('list_runs(live) returned more than 10,000 pages')
