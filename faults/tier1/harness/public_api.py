"""Public Horsies handle and monitoring helpers for the fault harness.

All task/workflow waiting and attempt/status inspection flows through the
public ``TaskHandle`` / ``WorkflowHandle`` / ``Horsies`` and
``horsies.monitoring`` APIs rather than custom decoders of internal columns.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Sequence
from datetime import datetime
from enum import Enum
from typing import Any, Final, assert_never
from uuid import UUID

from horsies import (
    Err,
    Horsies,
    Ok,
    ReadDatabaseError,
    ReadResult,
    TaskError,
    TaskHandle,
    TaskStatus,
    WorkflowHandle,
)
from horsies.monitoring import (
    MonitoringQueryDatabaseOperationFailed,
    MonitoringQueryHistoryContractViolation,
    MonitoringWindow,
    ScheduleStateInfo,
    SortDirection,
    TaskDetail,
    TaskDetailNotFound,
    TaskPage,
    TaskSummary,
    WindowRefused,
    WorkflowRunDetail,
    get_task_detail,
    get_workflow_run,
    list_schedules,
    list_tasks,
    resolve_monitoring_window,
)

TERMINAL_TASK_STATUSES: Final[frozenset[str]] = frozenset(
    {'COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED'},
)
TERMINAL_WORKFLOW_STATUSES: Final[frozenset[str]] = frozenset(
    {'COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED'},
)
TRANSIENT_READ_RETRY_S: Final = 0.25
WORKER_STATE_POLL_S: Final = 0.25
MIN_WAIT_SLICE_MS: Final = 250
TASK_LIST_PAGE_LIMIT: Final = 200


class MonitoringReadErrorKind(str, Enum):
    """Closed error classification for ``horsies.monitoring`` read failures."""

    DATABASE_OPERATION_FAILED = 'DATABASE_OPERATION_FAILED'
    HISTORY_CONTRACT_VIOLATION = 'HISTORY_CONTRACT_VIOLATION'


class MonitoringReadError(RuntimeError):
    """Typed error raised when ``horsies.monitoring`` fails to read from PostgreSQL."""

    def __init__(self, kind: MonitoringReadErrorKind, message: str) -> None:
        self.kind = kind
        super().__init__(message)


def task_attempt_started_epoch(detail: TaskDetail, *, attempt: int = 1) -> float | None:
    """Return the PostgreSQL UTC epoch when ``attempt`` started from public ``TaskDetail``."""
    for att in detail.attempts:
        if att.attempt == attempt and att.started_at is not None:
            return att.started_at.timestamp()
    if attempt == 1 and detail.task_row.started_at is not None:
        return detail.task_row.started_at.timestamp()
    return None


def task_terminal_epoch(detail: TaskDetail) -> float | None:
    """Return the task's terminal UTC timestamp from public ``TaskDetail``, if known."""
    terminal_dt = detail.task_row.completed_at or detail.task_row.failed_at
    if terminal_dt is not None:
        return terminal_dt.timestamp()
    attempt_ends = [
        attempt.finished_at
        for attempt in detail.attempts
        if attempt.finished_at is not None
    ]
    if attempt_ends:
        return max(attempt_ends).timestamp()
    return None


async def read_task_detail(app: Horsies, task_id: UUID) -> TaskDetail | None:
    """Read a task's live or history detail through ``horsies.monitoring``."""
    result = await get_task_detail(app, task_id)
    match result:
        case Ok(ok_value=TaskDetail() as detail):
            return detail
        case Ok(ok_value=TaskDetailNotFound()):
            return None
        case Err(err_value=query_error):
            match query_error:
                case MonitoringQueryDatabaseOperationFailed() as err:
                    raise MonitoringReadError(
                        MonitoringReadErrorKind.DATABASE_OPERATION_FAILED,
                        f'get_task_detail({task_id}) database failure: {err.message}',
                    )
                case MonitoringQueryHistoryContractViolation() as err:
                    raise MonitoringReadError(
                        MonitoringReadErrorKind.HISTORY_CONTRACT_VIOLATION,
                        f'get_task_detail({task_id}) history contract violation: {err.message}',
                    )
                case unreachable:
                    assert_never(unreachable)


async def require_task_detail(app: Horsies, task_id: UUID) -> TaskDetail:
    """Read ``TaskDetail`` for ``task_id``, failing closed if absent."""
    detail = await read_task_detail(app, task_id)
    if detail is None:
        raise RuntimeError(f'Task {task_id} not found via horsies.monitoring.get_task_detail')
    return detail


async def wait_task_detail(
    app: Horsies,
    task_id: UUID,
    *,
    timeout_s: float,
) -> TaskDetail:
    """Wait via ``Horsies.get_result_async`` until ``task_id`` is terminal, then return ``TaskDetail``."""
    deadline = time.monotonic() + timeout_s
    last_db_err: str | None = None
    while True:
        remaining_s = deadline - time.monotonic()
        if remaining_s <= 0.0:
            detail = await read_task_detail(app, task_id)
            status = detail.task_row.status if detail is not None else 'NOT_FOUND'
            raise TimeoutError(
                f'Task {task_id} did not reach terminal status within {timeout_s}s '
                f'(status={status}, last_db_err={last_db_err})',
            )
        wait_ms = max(MIN_WAIT_SLICE_MS, int(remaining_s * 1_000))
        read = await app.get_result_async(task_id, wait_ms=wait_ms)
        match read:
            case Ok():
                return await require_task_detail(app, task_id)
            case Err(err_value=ReadDatabaseError() as db_err):
                last_db_err = db_err.message
                await asyncio.sleep(min(TRANSIENT_READ_RETRY_S, max(0.0, deadline - time.monotonic())))
            case Err(err_value=other):
                detail = await read_task_detail(app, task_id)
                if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
                    return detail
                raise TimeoutError(
                    f'Task {task_id} wait failed within {timeout_s}s: {other!r} '
                    f'(detail_status={detail.task_row.status if detail else "NOT_FOUND"})',
                )


async def wait_task_handle_detail(
    app: Horsies,
    handle: TaskHandle[Any, Any],
    *,
    timeout_s: float,
) -> tuple[ReadResult[Any, TaskError[Any]], TaskDetail]:
    """Wait via ``TaskHandle.get_async`` until terminal and return ``(read, TaskDetail)``."""
    deadline = time.monotonic() + timeout_s
    last_db_err: str | None = None
    while True:
        remaining_s = deadline - time.monotonic()
        if remaining_s <= 0.0:
            detail = await read_task_detail(app, handle.task_id)
            status = detail.task_row.status if detail is not None else 'NOT_FOUND'
            raise TimeoutError(
                f'TaskHandle {handle.task_id} did not reach terminal within {timeout_s}s '
                f'(status={status}, last_db_err={last_db_err})',
            )
        wait_ms = max(MIN_WAIT_SLICE_MS, int(remaining_s * 1_000))
        read = await handle.get_async(wait_ms=wait_ms)
        match read:
            case Ok():
                return read, await require_task_detail(app, handle.task_id)
            case Err(err_value=ReadDatabaseError() as db_err):
                last_db_err = db_err.message
                await asyncio.sleep(min(TRANSIENT_READ_RETRY_S, max(0.0, deadline - time.monotonic())))
            case Err(err_value=other):
                detail = await read_task_detail(app, handle.task_id)
                if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
                    return read, detail
                raise TimeoutError(
                    f'TaskHandle {handle.task_id} wait failed within {timeout_s}s: {other!r} '
                    f'(detail_status={detail.task_row.status if detail else "NOT_FOUND"})',
                )


async def wait_tasks_detail(
    app: Horsies,
    task_ids: Sequence[UUID],
    *,
    timeout_s: float,
) -> list[TaskDetail]:
    """Wait concurrently via public ``get_result_async`` for every task in ``task_ids``."""
    if not task_ids:
        return []
    return list(
        await asyncio.gather(
            *(wait_task_detail(app, tid, timeout_s=timeout_s) for tid in task_ids),
        ),
    )


async def read_workflow_detail(app: Horsies, workflow_id: UUID) -> WorkflowRunDetail | None:
    """Read workflow run detail through ``horsies.monitoring.get_workflow_run``."""
    result = await get_workflow_run(app, str(workflow_id))
    match result:
        case Ok(ok_value=detail):
            return detail
        case Err(err_value=query_error):
            match query_error:
                case MonitoringQueryDatabaseOperationFailed() as err:
                    raise RuntimeError(
                        f'get_workflow_run({workflow_id}) database failure: {err.message}',
                    )
                case MonitoringQueryHistoryContractViolation() as err:
                    raise RuntimeError(
                        f'get_workflow_run({workflow_id}) history contract violation: {err.message}',
                    )
                case unreachable:
                    assert_never(unreachable)


async def wait_workflow_handle_detail(
    app: Horsies,
    handle: WorkflowHandle[Any],
    *,
    timeout_s: float,
) -> tuple[ReadResult[Any, TaskError[Any]], WorkflowRunDetail]:
    """Wait via ``WorkflowHandle.get_async`` until terminal and return ``(read, WorkflowRunDetail)``."""
    deadline = time.monotonic() + timeout_s
    last_db_err: str | None = None
    while True:
        remaining_s = deadline - time.monotonic()
        if remaining_s <= 0.0:
            detail = await read_workflow_detail(app, handle.workflow_id)
            status = detail.run.status if detail is not None else 'NOT_FOUND'
            raise TimeoutError(
                f'WorkflowHandle {handle.workflow_id} did not reach terminal within {timeout_s}s '
                f'(status={status}, last_db_err={last_db_err})',
            )
        wait_ms = max(MIN_WAIT_SLICE_MS, int(remaining_s * 1_000))
        read = await handle.get_async(wait_ms=wait_ms)
        match read:
            case Ok():
                detail = await read_workflow_detail(app, handle.workflow_id)
                if detail is None:
                    raise RuntimeError(
                        f'Workflow {handle.workflow_id} missing from get_workflow_run after terminal read',
                    )
                return read, detail
            case Err(err_value=ReadDatabaseError() as db_err):
                last_db_err = db_err.message
                await asyncio.sleep(min(TRANSIENT_READ_RETRY_S, max(0.0, deadline - time.monotonic())))
            case Err(err_value=other):
                detail = await read_workflow_detail(app, handle.workflow_id)
                if detail is not None and detail.run.status in TERMINAL_WORKFLOW_STATUSES:
                    return read, detail
                raise TimeoutError(
                    f'WorkflowHandle {handle.workflow_id} wait failed within {timeout_s}s: {other!r} '
                    f'(detail_status={detail.run.status if detail else "NOT_FOUND"})',
                )


async def wait_worker_state_published(
    app: Horsies,
    *,
    hostname: str,
    since_utc: datetime,
    timeout_s: float,
) -> str:
    """Wait via ``Horsies.list_worker_states_async`` for a snapshot from ``hostname``."""
    deadline = time.monotonic() + timeout_s
    last_err: str | None = None
    while time.monotonic() < deadline:
        result = await app.list_worker_states_async()
        match result:
            case Ok(ok_value=snapshots):
                matching = [
                    snap
                    for snap in snapshots
                    if snap.hostname == hostname and snap.snapshot_at >= since_utc
                ]
                if matching:
                    matching.sort(key=lambda s: s.snapshot_at, reverse=True)
                    return matching[0].worker_id
            case Err(err_value=err):
                last_err = str(err)
        await asyncio.sleep(WORKER_STATE_POLL_S)
    raise RuntimeError(
        f'Worker on hostname={hostname!r} did not publish worker state after '
        f'{since_utc.isoformat()} within {timeout_s}s (last_err={last_err})',
    )


async def list_task_ids_by_name(
    app: Horsies,
    *,
    task_name: str,
) -> list[str]:
    """Return every live or archived task id for ``task_name`` via public ``list_tasks``."""
    summaries = await list_task_summaries_by_name(app, task_name=task_name)
    return sorted({str(row.task_id) for row in summaries})


async def list_task_summaries_by_name(
    app: Horsies,
    *,
    task_name: str,
) -> list[TaskSummary]:
    """Return every live or archived task row for ``task_name`` via public ``list_tasks``."""
    match resolve_monitoring_window(since=None, until=None):
        case MonitoringWindow() as window:
            pass
        case WindowRefused(reason=reason):
            raise RuntimeError(f'Default monitoring window refused: {reason}')

    collected: list[TaskSummary] = []
    offset = 0
    while True:
        match TaskPage.parse(offset, TASK_LIST_PAGE_LIMIT):
            case Ok(ok_value=page):
                pass
            case Err(err_value=refused):
                raise RuntimeError(
                    f'TaskPage({offset}, {TASK_LIST_PAGE_LIMIT}) refused: {refused.reason}',
                )
        result = await list_tasks(
            app,
            window=window,
            statuses=[],
            task_names=[task_name],
            queues=[],
            workers=[],
            error_codes=[],
            error_categories=[],
            retried_only=False,
            sort_field='enqueued_at',
            sort_direction=SortDirection.ASCENDING,
            page=page,
        )
        match result:
            case Ok(ok_value=task_page):
                collected.extend(task_page.rows)
                offset += len(task_page.rows)
                if not task_page.rows or offset >= task_page.total:
                    break
            case Err(err_value=query_error):
                match query_error:
                    case MonitoringQueryDatabaseOperationFailed() as err:
                        raise MonitoringReadError(
                            MonitoringReadErrorKind.DATABASE_OPERATION_FAILED,
                            f'list_tasks({task_name!r}) database failure: {err.message}',
                        )
                    case MonitoringQueryHistoryContractViolation() as err:
                        raise MonitoringReadError(
                            MonitoringReadErrorKind.HISTORY_CONTRACT_VIOLATION,
                            f'list_tasks({task_name!r}) history contract violation: {err.message}',
                        )
                    case unreachable:
                        assert_never(unreachable)
    return collected


async def read_task_summary(
    app: Horsies,
    *,
    task_id: UUID,
    task_name: str,
) -> TaskSummary | None:
    """Read one task's public ``TaskSummary`` (including ``worker_id`` in ``CLAIMED`` state) via ``list_tasks``."""
    match resolve_monitoring_window(since=None, until=None):
        case MonitoringWindow() as window:
            pass
        case WindowRefused(reason=reason):
            raise RuntimeError(f'Default monitoring window refused: {reason}')
    match TaskPage.parse(0, TASK_LIST_PAGE_LIMIT):
        case Ok(ok_value=page):
            pass
        case Err(err_value=refused):
            raise RuntimeError(f'TaskPage(0, {TASK_LIST_PAGE_LIMIT}) refused: {refused.reason}')
    result = await list_tasks(
        app,
        window=window,
        statuses=[],
        task_names=[task_name],
        queues=[],
        workers=[],
        error_codes=[],
        error_categories=[],
        retried_only=False,
        sort_field='enqueued_at',
        sort_direction=SortDirection.ASCENDING,
        page=page,
    )
    match result:
        case Ok(ok_value=task_page):
            for row in task_page.rows:
                if row.task_id == task_id:
                    return row
            return None
        case Err(err_value=query_error):
            match query_error:
                case MonitoringQueryDatabaseOperationFailed() as err:
                    raise MonitoringReadError(
                        MonitoringReadErrorKind.DATABASE_OPERATION_FAILED,
                        f'list_tasks({task_name!r}) database failure: {err.message}',
                    )
                case MonitoringQueryHistoryContractViolation() as err:
                    raise MonitoringReadError(
                        MonitoringReadErrorKind.HISTORY_CONTRACT_VIOLATION,
                        f'list_tasks({task_name!r}) history contract violation: {err.message}',
                    )
                case unreachable:
                    assert_never(unreachable)


async def count_live_tasks(app: Horsies) -> int:
    """Return total live (``PENDING``/``CLAIMED``/``RUNNING``) task count via public ``list_tasks``."""
    match resolve_monitoring_window(since=None, until=None):
        case MonitoringWindow() as window:
            pass
        case WindowRefused(reason=reason):
            raise RuntimeError(f'Default monitoring window refused: {reason}')
    match TaskPage.parse(0, 1):
        case Ok(ok_value=page):
            pass
        case Err(err_value=refused):
            raise RuntimeError(f'TaskPage(0, 1) refused: {refused.reason}')
    result = await list_tasks(
        app,
        window=window,
        statuses=[TaskStatus.PENDING, TaskStatus.CLAIMED, TaskStatus.RUNNING],
        task_names=[],
        queues=[],
        workers=[],
        error_codes=[],
        error_categories=[],
        retried_only=False,
        sort_field='enqueued_at',
        sort_direction=SortDirection.ASCENDING,
        page=page,
    )
    match result:
        case Ok(ok_value=task_page):
            return int(task_page.total)
        case Err(err_value=query_error):
            match query_error:
                case MonitoringQueryDatabaseOperationFailed() as err:
                    raise MonitoringReadError(
                        MonitoringReadErrorKind.DATABASE_OPERATION_FAILED,
                        f'list_tasks(live) database failure: {err.message}',
                    )
                case MonitoringQueryHistoryContractViolation() as err:
                    raise MonitoringReadError(
                        MonitoringReadErrorKind.HISTORY_CONTRACT_VIOLATION,
                        f'list_tasks(live) history contract violation: {err.message}',
                    )
                case unreachable:
                    assert_never(unreachable)


async def read_schedule_states(app: Horsies) -> list[ScheduleStateInfo]:
    """Read recurring schedule states through public ``horsies.monitoring.list_schedules``."""
    result = await list_schedules(app)
    match result:
        case Ok(ok_value=states):
            return list(states)
        case Err(err_value=query_error):
            match query_error:
                case MonitoringQueryDatabaseOperationFailed() as err:
                    raise RuntimeError(f'list_schedules() database failure: {err.message}')
                case MonitoringQueryHistoryContractViolation() as err:
                    raise RuntimeError(f'list_schedules() history contract violation: {err.message}')
                case unreachable:
                    assert_never(unreachable)
