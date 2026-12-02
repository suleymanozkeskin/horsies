# app/core/brokers/postgres.py
from __future__ import annotations
import asyncio, hashlib, contextlib, os, time
from collections.abc import AsyncGenerator
from collections.abc import Mapping
from typing import (
    Any,
    ClassVar,
    Final,
    Literal,
    Optional,
    TYPE_CHECKING,
    assert_never,
)
from uuid import UUID
from datetime import datetime
import psycopg
from horsies._catalog.manifest import dump_producer_manifest
from horsies.core.models.key_horizon import SendKey
from horsies._core import (
    ExecutionClassCoverageRecord,
    ExecutionClassReportRecord,
    CoreError,
    CoreFailure,
    ExpiredTaskListComplete,
    ExpiredTaskListTruncated,
    ExpiredTaskRecord,
    StaleTaskListComplete,
    StaleTaskListTruncated,
    StaleTaskRecord,
    WorkerStateAbsent,
    WorkerPongsRecord,
    WorkerStateRecord,
    WorkerStatesRecord,
    CoreHandle,
    DatabasePingRecord,
    Enqueued,
    EnqueueRequest,
    SentKey,
    StartAfterDelay as CoreStartAfterDelay,
    StartAt as CoreStartAt,
    StartNow as CoreStartNow,
    SchemaInstalledRecord,
    SchemaInstallNotRunRecord,
    RawResultAbsent,
    RawResultRecordRecord,
    TaskAttemptRecord,
    TaskInfoNotFound,
    TaskInfoRecord,
    TaskInfoResultNotRequested,
    TaskInfoResultNotStored,
    TaskInfoResultStored,
    StaleClaimsBoundReached,
    StaleClaimsDrained,
    StaleClaimsRequeueFailed,
    OrphanAuditFailed,
    OrphanAuditLockBusy,
    OrphanPageAudited,
    PendingExpiryBoundReached,
    PendingExpiryDrained,
    PendingExpiryFailed,
    StaleRunningRecovered,
    StaleRunningScanFailed,
    StaleRunningScanFull,
    AppDatabaseNotDeclaredRecord,
    CommandAnswerUnreadableRecord,
    CommandClassNotRegisteredRecord,
    CommandEnqueuedRecord,
    CommandKeyConflictRecord,
    CommandKeyReplayedRecord,
    CommandNotRecordedRecord,
    CommandPendingRecord,
    CommandReadFailedRecord,
    CommandReadHandleFailedRecord,
    DeclaredAppDatabase,
    RerunClassNotRegisteredRecord,
    RerunCommandEnqueuedRecord,
    RerunCommandKeyReplayedRecord,
    RerunCommandRecord,
    RerunInClientFamilyMismatchRecord,
    RerunInIdempotencyKeyRefusedRecord,
    RerunInValidationFailedRecord,
    RerunInReadPrepared,
    RerunInRefusedRecord,
    RerunInRetryCodeNotDeclaredRecord,
    RerunInTaskNotRegisteredRecord,
    RerunInUnknownStoredFamilyRecord,
    RerunInputCorruptRecord,
    RerunInputUnavailableRecord,
    RerunKeyConflictRecord,
    RerunNotEligibleRecord,
    RerunPolicyRecord,
    RerunSourceAbsentRecord,
    RerunSourceCorruptRecord,
    RerunInLineMigrationFailed,
    RerunSourceLiveRecord,
    SendInClassNotRegistered,
    SendInHandleFailed,
    SendInKeyConflict,
    SendInLineMigrationFailed,
    SendInLineNewer,
    SendInLineNotRead,
    SendInLineNotYetAdvanced,
    SendInLineSuperseded,
    SendInOtherInstallation,
    SendInPrepared,
    SendInRefusalStands,
    SendInRowRefused,
    SendInSchemaMissing,
    SendInStatementFailed,
)
from horsies.core.brokers.enqueue_task import (
    SendKind,
)
from horsies.core.telemetry.send_telemetry import NO_TRACE_CARRIER, TraceArgument
from horsies.core.brokers.worker_state_records import (
    execution_class_coverage_of,
    execution_class_report_of,
    worker_state_snapshot,
)
from horsies._catalog.broker_errors import (
    DatabaseCoreEnqueueError,
    DatabaseCoreSchemaInstallError,
)
from horsies.core.models.schema_install import (
    SchemaInstall,
    SchemaInstallNotRun,
    SchemaInstalled,
)
from horsies.core.brokers.result_types import (
    DatabaseAsyncContext,
    DatabaseEnqueueError,
    DatabaseEnqueueFailed,
    DatabaseErrorCode,
    DatabaseIdempotencyKeyConflict,
    DatabaseInvalidInput,
    DatabaseInvalidJsonPayload,
    DatabaseInvalidTaskOptions,
    DatabaseListenerDisabled,
    DatabaseOperationFailed,
    DatabaseOperationFailedCode,
    DatabasePayloadMismatch,
    DatabaseReleaseLineMigrationFailed,
    DatabaseReleaseLineNewer,
    DatabaseReleaseLineNotYetAdvanced,
    DatabaseReleaseLineSuperseded,
    DatabaseResult,
    DatabaseSchemaInstallError,
    DatabaseSyncCallError,
    DatabaseWaitInsideTask,
    StoredResult,
)
from horsies.core.manifest import (
    install_coverage_of,
    to_producer_manifest,
    wire_schema_mode,
)
from horsies.core.models.app_database import NO_APP_DATABASES, AppDatabase
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.recovery import OrphanTaskAuditReport
from horsies.core.models.retention import RetentionConfig
from horsies.core.models.schema_mode import SchemaMode
from horsies.core.types.core_failure import (
    CoreCallRefusal,
    call_refusal_or_raise,
    core_error_retryable,
    core_exception_retryable,
)
from horsies.core.types.error_detail import NoCause
from horsies.core.types.status import (
    TaskAttemptOutcome,
    TaskStatus,
)
from horsies.core.types.result import Err, Ok, Result, is_err
from horsies.core.codec.json_io import Json, loads_json
from horsies.core.models.tasks import (
    Execution,
    ResultSlot,
    ResultSlotNotRequested,
    ResultSlotNotStored,
    ResultSlotStored,
    TaskInfo,
    TaskAttemptInfo,
)
from horsies.core.models.class_coverage import ExecutionClassCoverage, ExecutionClassReport
from horsies.core.models.health import (
    DatabasePing,
    WorkerPong,
    WorkerStateSnapshot,
)
from horsies.core.models.health_reads import (
    BoundedTaskList,
    BoundedTaskListComplete,
    BoundedTaskListTruncated,
    ExpiredTaskRow,
    MinResponses,
    MinResponsesAtLeast,
    MinResponsesFullWindow,
    PingTarget,
    PingTargetEveryWorker,
    PingTargetWorker,
    StaleTaskRow,
    WorkerHistoryLimit,
    WorkerHistoryLimitAllRetained,
    WorkerHistoryLimitNewest,
)
from horsies.core.history.periods import RetentionClassKey
from horsies.core.history.ddl.classes import (
    DEFAULT_RETENTION_CLASS_KEY,
    resolve_retention_class_key,
)
from horsies.core.process_role import (
    ProcessRole,
    process_role,
    wait_inside_task_message,
)
from horsies.core.utils.loop_runner import (
    async_context_message,
    in_running_event_loop,
)
from horsies.core.utils.wait_timeout import wait_timeout_seconds

if TYPE_CHECKING:
    import logging

    from horsies.core.app import Horsies
from horsies.core.logging import enable_statement_echo, get_logger


def _operation_failed(
    code: DatabaseOperationFailedCode,
    message: str,
    exc: CoreFailure | CoreCallRefusal,
) -> Err[DatabaseOperationFailed]:
    """Build a ``DatabaseOperationFailed`` for a core failure or a core
    boundary error, retryable by ``core_exception_retryable``. Pure."""
    return Err(
        DatabaseOperationFailed(
            code=code,
            message=message,
            retryable=core_exception_retryable(exc),
            cause=exc,
        )
    )


def _schema_install_call_failed(exc: CoreCallRefusal) -> Err[DatabaseOperationFailed]:
    """``SCHEMA_INIT_FAILED`` of an install that the core of this process
    could not run, with the refusal as the cause, retryable by
    ``core_exception_retryable``. Nothing ran. Pure."""
    return _operation_failed(
        DatabaseErrorCode.SCHEMA_INIT_FAILED,
        f'Schema initialization failed: {exc}',
        exc,
    )


def _schema_install_answer(
    outcome: SchemaInstalledRecord | SchemaInstallNotRunRecord | DatabaseCoreSchemaInstallError,
) -> Result[SchemaInstall, DatabaseSchemaInstallError]:
    """The answer of the core's schema install. Pure.

    - ``SchemaInstalledRecord``: ``Ok(SchemaInstalled)`` with its version.
    - ``SchemaInstallNotRunRecord``: ``Ok(SchemaInstallNotRun())``.
    - ``DatabaseOperationFailed`` with ``SCHEMA_INIT_FAILED``, and the release
      line refusals ``DatabaseReleaseLineNewer``,
      ``DatabaseReleaseLineNotYetAdvanced``,
      ``DatabaseReleaseLineSuperseded`` and
      ``DatabaseReleaseLineMigrationFailed``: the core's class as it is.

    Another operation code contradicts the install's catalog: ``AssertionError``.
    """
    match outcome:
        case SchemaInstalledRecord(version=version):
            return Ok(SchemaInstalled(version=version))
        case SchemaInstallNotRunRecord():
            return Ok(SchemaInstallNotRun())
        case DatabaseOperationFailed(code=DatabaseErrorCode.SCHEMA_INIT_FAILED):
            return Err(outcome)
        case DatabaseOperationFailed(code=code):
            raise AssertionError(f'the core schema install answered the code {code}')
        case (
            DatabaseReleaseLineNewer()
            | DatabaseReleaseLineNotYetAdvanced()
            | DatabaseReleaseLineSuperseded()
            | DatabaseReleaseLineMigrationFailed()
        ):
            return Err(outcome)
        case _ as unreachable:
            assert_never(unreachable)


def _parse_enqueue_json(
    label: str, task_name: str, text: str,
) -> Result[Json, DatabaseInvalidInput]:
    """Parse one JSON input text.

    A text that does not read is refused, an empty text included
    (``EmptyJsonTextError``).
    """
    loaded = loads_json(text)
    if is_err(loaded):
        return Err(DatabaseInvalidInput(
            message=f'{label} JSON corrupt for {task_name}: {loaded.err_value}',
            cause=loaded.err_value,
        ))
    return loaded


EMPTY_TASK_INPUT: Final = '{}'
"""The ``input`` of a send with no keyword arguments."""


def _parse_enqueue_input(
    task_name: str, input_json: str | None,
) -> Result[str, DatabaseInvalidInput]:
    """Check the input text and give the ``input`` text that the row stores.

    A Python send's input is its keyword arguments as one JSON object. An
    object is stored exactly as sent, because the command fingerprint
    covers its bytes. No input and JSON null store ``EMPTY_TASK_INPUT``.
    Anything else is refused; the refusal text names the JSON type, not the
    value.
    """
    if input_json is None:
        return Ok(EMPTY_TASK_INPUT)
    parsed = _parse_enqueue_json('kwargs', task_name, input_json)
    if is_err(parsed):
        return parsed
    match parsed.ok_value:
        case None:
            return Ok(EMPTY_TASK_INPUT)
        case dict():
            return Ok(input_json)
        case other:
            return Err(DatabaseInvalidInput(
                message=(
                    f'kwargs JSON for {task_name} must be an object or null, '
                    f'got {type(other).__name__}'
                ),
                cause=NoCause(),
            ))


def _monitoring_call_failed(
    operation: str, exc: CoreCallRefusal,
) -> Err[DatabaseOperationFailed]:
    """A core boundary error of a monitoring read (the core did not start,
    the loop has too many calls in flight, or a sync call reached its
    bound): no statement ran, or the read was dropped. Nothing changed."""
    return Err(
        DatabaseOperationFailed(
            code=DatabaseErrorCode.MONITORING_QUERY_FAILED,
            message=f'{operation} failed: {exc}',
            retryable=core_error_retryable(exc),
            cause=exc,
        ),
    )


def _database_ping_call_failed(exc: CoreCallRefusal) -> Err[DatabaseOperationFailed]:
    """The ping's error for a core boundary error: ``DATABASE_PING_FAILED`` with
    the error, retryable by ``core_error_retryable``. Nothing changed."""
    return Err(
        DatabaseOperationFailed(
            code=DatabaseErrorCode.DATABASE_PING_FAILED,
            message=f'ping_database failed: {exc}',
            retryable=core_error_retryable(exc),
            cause=exc,
        ),
    )


def _database_ping_answer(
    outcome: DatabasePingRecord | DatabaseOperationFailed,
) -> DatabaseResult[DatabasePing]:
    """The answer of the core's database ping. Pure.

    - ``DatabasePingRecord``: ``Ok(DatabasePing)`` with its latency.
    - ``DatabaseOperationFailed`` with ``DATABASE_PING_FAILED``: the core's class as
      it is, with Python's message (``ping_database failed: {error}``) and
      the core's exception of the cause.

    Another operation code contradicts the ping's catalog: ``AssertionError``.
    """
    match outcome:
        case DatabasePingRecord(latency_ms=latency_ms):
            return Ok(DatabasePing(latency_ms=latency_ms))
        case DatabaseOperationFailed(code=DatabaseErrorCode.DATABASE_PING_FAILED):
            return Err(outcome)
        case DatabaseOperationFailed(code=code):
            raise AssertionError(f'the core database ping answered the code {code}')
        case _ as unreachable:
            assert_never(unreachable)


def _worker_ping_call_failed(exc: CoreCallRefusal) -> Err[DatabaseOperationFailed]:
    """The ping's error for a core boundary error: ``WORKER_PING_FAILED`` with
    the error, retryable by ``core_error_retryable``. The NOTIFY may have been
    sent."""
    return Err(
        DatabaseOperationFailed(
            code=DatabaseErrorCode.WORKER_PING_FAILED,
            message=f'ping_workers failed: {exc}',
            retryable=core_error_retryable(exc),
            cause=exc,
        ),
    )


def _worker_ping_answer(
    outcome: (
        WorkerPongsRecord
        | DatabaseOperationFailed
        | DatabaseInvalidInput
        | DatabaseListenerDisabled
    ),
) -> DatabaseResult[list[WorkerPong]]:
    """The answer of the core's worker ping. Pure.

    - ``WorkerPongsRecord``: one ``WorkerPong`` per reply, in reply order.
    - The core's class as it is: ``DatabaseInvalidInput`` (``NoCause()``),
      ``DatabaseListenerDisabled``, or ``DatabaseOperationFailed`` with
      ``WORKER_PING_FAILED`` and the core's exception of the cause.

    Another operation code contradicts the ping's catalog: ``AssertionError``.
    """
    match outcome:
        case WorkerPongsRecord(pongs=pongs):
            return Ok(
                [
                    WorkerPong(
                        worker_id=pong.worker_id,
                        hostname=pong.hostname,
                        pid=pong.pid,
                        round_trip_ms=pong.round_trip_ms,
                    )
                    for pong in pongs
                ],
            )
        case DatabaseInvalidInput() | DatabaseListenerDisabled():
            return Err(outcome)
        case DatabaseOperationFailed(code=DatabaseErrorCode.WORKER_PING_FAILED):
            return Err(outcome)
        case DatabaseOperationFailed(code=code):
            raise AssertionError(f'the core worker ping answered the code {code}')
        case _ as unreachable:
            assert_never(unreachable)


def _ping_target_worker_id(target: PingTarget) -> str | None:
    """The core handle's form of ``target``: the worker id, or ``None`` for
    every worker. Pure."""
    match target:
        case PingTargetEveryWorker():
            return None
        case PingTargetWorker(worker_id=worker_id):
            return worker_id
        case _ as unreachable:
            assert_never(unreachable)


def _min_responses_count(min_responses: MinResponses) -> int | None:
    """The core handle's form of ``min_responses``: the count, or ``None``
    for the full window. The core handle checks the count. Pure."""
    match min_responses:
        case MinResponsesFullWindow():
            return None
        case MinResponsesAtLeast(count=count):
            return count
        case _ as unreachable:
            assert_never(unreachable)


def _history_limit_count(limit: WorkerHistoryLimit) -> int | None:
    """The core handle's form of ``limit``: the count, or ``None`` for every
    retained snapshot. The core handle checks the count. Pure."""
    match limit:
        case WorkerHistoryLimitAllRetained():
            return None
        case WorkerHistoryLimitNewest(count=count):
            return count
        case _ as unreachable:
            assert_never(unreachable)


def _stale_task_row(record: StaleTaskRecord) -> StaleTaskRow:
    """The public row of a core stale task record. Pure."""
    return StaleTaskRow(
        task_id=record.task_id,
        task_name=record.task_name,
        worker_hostname=record.worker_hostname,
        worker_pid=record.worker_pid,
        worker_process_name=record.worker_process_name,
        started_at=record.started_at,
        last_heartbeat_at=record.last_heartbeat_at,
    )


def _expired_task_row(record: ExpiredTaskRecord) -> ExpiredTaskRow:
    """The public row of a core expired task record. Pure."""
    return ExpiredTaskRow(
        task_id=record.task_id,
        task_name=record.task_name,
        queue=record.queue,
        priority=record.priority,
        sent_at=record.sent_at,
        enqueued_at=record.enqueued_at,
        good_until=record.good_until,
        expired_for=record.expired_for,
    )


def _stale_task_list_answer(
    outcome: (
        StaleTaskListComplete
        | StaleTaskListTruncated
        | DatabaseOperationFailed
        | DatabaseInvalidInput
    ),
) -> DatabaseResult[BoundedTaskList[StaleTaskRow]]:
    """The answer of the stale list. A failure is the core's class as it is:
    ``DatabaseInvalidInput`` for a refused threshold (nothing ran), or
    ``DatabaseOperationFailed`` with ``MONITORING_QUERY_FAILED``. Another
    operation code contradicts the read's catalog: ``AssertionError``.
    Pure."""
    match outcome:
        case StaleTaskListComplete(rows=rows):
            return Ok(BoundedTaskListComplete(rows=tuple(_stale_task_row(row) for row in rows)))
        case StaleTaskListTruncated(rows=rows, bound=bound):
            return Ok(
                BoundedTaskListTruncated(
                    rows=tuple(_stale_task_row(row) for row in rows), bound=bound,
                ),
            )
        case DatabaseInvalidInput():
            return Err(outcome)
        case DatabaseOperationFailed(code=DatabaseErrorCode.MONITORING_QUERY_FAILED):
            return Err(outcome)
        case DatabaseOperationFailed(code=code):
            raise AssertionError(f'the core get_stale_tasks answered the code {code}')
        case _ as unreachable:
            assert_never(unreachable)


def _expired_task_list_answer(
    outcome: (
        ExpiredTaskListComplete
        | ExpiredTaskListTruncated
        | DatabaseOperationFailed
        | DatabaseInvalidInput
    ),
) -> DatabaseResult[BoundedTaskList[ExpiredTaskRow]]:
    """The answer of the expired list. A failure is the core's class as it
    is: ``DatabaseOperationFailed`` with ``MONITORING_QUERY_FAILED``. Another
    operation code contradicts the read's catalog: ``AssertionError``.
    Pure."""
    match outcome:
        case ExpiredTaskListComplete(rows=rows):
            return Ok(BoundedTaskListComplete(rows=tuple(_expired_task_row(row) for row in rows)))
        case ExpiredTaskListTruncated(rows=rows, bound=bound):
            return Ok(
                BoundedTaskListTruncated(
                    rows=tuple(_expired_task_row(row) for row in rows), bound=bound,
                ),
            )
        case DatabaseInvalidInput():
            return Err(outcome)
        case DatabaseOperationFailed(code=DatabaseErrorCode.MONITORING_QUERY_FAILED):
            return Err(outcome)
        case DatabaseOperationFailed(code=code):
            raise AssertionError(f'the core get_expired_tasks answered the code {code}')
        case _ as unreachable:
            assert_never(unreachable)


def _worker_states_answer(
    outcome: WorkerStatesRecord | DatabaseOperationFailed | DatabaseInvalidInput,
) -> DatabaseResult[list[WorkerStateSnapshot]]:
    """The answer of a read of worker state snapshots (the latest per worker,
    or the history of one worker). A failure is the core's class as it is:
    ``DatabaseInvalidInput`` for a refused history limit (nothing ran), or
    ``DatabaseOperationFailed`` with ``MONITORING_QUERY_FAILED``. Pure."""
    match outcome:
        case WorkerStatesRecord(states=states):
            return Ok([worker_state_snapshot(state) for state in states])
        case DatabaseInvalidInput():
            return Err(outcome)
        case DatabaseOperationFailed(code=DatabaseErrorCode.MONITORING_QUERY_FAILED):
            return Err(outcome)
        case DatabaseOperationFailed(code=code):
            raise AssertionError(f'the core worker state read answered the code {code}')
        case _ as unreachable:
            assert_never(unreachable)


def _worker_state_answer(
    outcome: WorkerStateRecord | WorkerStateAbsent | DatabaseOperationFailed,
) -> DatabaseResult[WorkerStateSnapshot | None]:
    """The answer of the read of one worker's latest snapshot: ``Ok(None)``
    for a worker with no snapshot; a failure is the core's class as it is.
    Pure."""
    match outcome:
        case WorkerStateRecord() as state:
            return Ok(worker_state_snapshot(state))
        case WorkerStateAbsent():
            return Ok(None)
        case DatabaseOperationFailed(code=DatabaseErrorCode.MONITORING_QUERY_FAILED):
            return Err(outcome)
        case DatabaseOperationFailed(code=code):
            raise AssertionError(f'the core monitoring read answered the code {code}')
        case _ as unreachable:
            assert_never(unreachable)


def _class_coverage_answer(
    outcome: ExecutionClassCoverageRecord | DatabaseOperationFailed,
) -> DatabaseResult[ExecutionClassCoverage]:
    """The answer of the fleet check; a failure is the core's class as it
    is. Pure."""
    match outcome:
        case ExecutionClassCoverageRecord() as coverage:
            return Ok(execution_class_coverage_of(coverage))
        case DatabaseOperationFailed(code=DatabaseErrorCode.MONITORING_QUERY_FAILED):
            return Err(outcome)
        case DatabaseOperationFailed(code=code):
            raise AssertionError(f'the core monitoring read answered the code {code}')
        case _ as unreachable:
            assert_never(unreachable)


def _class_report_answer(
    outcome: ExecutionClassReportRecord | DatabaseOperationFailed,
) -> DatabaseResult[ExecutionClassReport]:
    """The answer of the class report; a failure is the core's class as it
    is. Pure."""
    match outcome:
        case ExecutionClassReportRecord() as report:
            return Ok(execution_class_report_of(report))
        case DatabaseOperationFailed(code=DatabaseErrorCode.MONITORING_QUERY_FAILED):
            return Err(outcome)
        case DatabaseOperationFailed(code=code):
            raise AssertionError(f'the core monitoring read answered the code {code}')
        case _ as unreachable:
            assert_never(unreachable)


def _close_answer(refusal: CoreCallRefusal | None) -> DatabaseResult[None]:
    """The answer of a close. Pure.

    ``None`` (the core handle closed): ``Ok(None)``. A core boundary error
    of the close: ``CLOSE_FAILED`` with it, retryable by
    ``core_exception_retryable``.
    """
    match refusal:
        case None:
            return Ok(None)
        case _:
            return _operation_failed(
                DatabaseErrorCode.CLOSE_FAILED,
                f'Close failed (1 error(s)): {refusal}',
                refusal,
            )


def _async_context_err(
    sync_call: str, async_call: str,
) -> Err[DatabaseAsyncContext]:
    """Build the broker error for a sync facade called inside a running event loop.

    Nothing ran.
    """
    return Err(
        DatabaseAsyncContext(
            message=async_context_message(sync_call, async_call),
        )
    )


def _wait_inside_task_err(
    operation: str, task_id: UUID,
) -> Err[DatabaseWaitInsideTask]:
    """Build the broker error for a result wait in a process that runs task bodies.

    Nothing ran, and nothing waited.
    """
    return Err(
        DatabaseWaitInsideTask(
            message=wait_inside_task_message(f'{operation} for task {task_id}'),
        )
    )


_SCHEMA_LOCK_POLL_INTERVAL_SECONDS = 0.025


async def _acquire_session_advisory_lock(
    connection: psycopg.AsyncConnection[Any],
    key: int,
) -> None:
    """Take a session advisory lock without a statement that waits for it.

    A blocked ``pg_advisory_lock`` statement holds a snapshot, and a
    ``CREATE INDEX CONCURRENTLY`` that the lock holder runs on another
    connection waits for that snapshot: the cycle passes through the
    holder's client process, so PostgreSQL does not detect it.
    Each ``pg_try_advisory_lock`` ends its statement before the next poll.
    The wait has no bound, as with the blocking form: it ends when the
    holder releases the lock or its session ends.
    """
    while True:
        cursor = await connection.execute(
            'SELECT pg_try_advisory_lock(%s)',
            (key,),
        )
        row = await cursor.fetchone()
        assert row is not None, 'pg_try_advisory_lock returns one row'
        if bool(row[0]):
            return
        await asyncio.sleep(_SCHEMA_LOCK_POLL_INTERVAL_SECONDS)

# ---- Monitoring queries ----


# ---- Cleanup queries ----


SIGNED_64_BIT_MIN: Final = -(2**63)
SIGNED_64_BIT_MAX: Final = 2**63 - 1
"""The range of an integer argument of a core operation. A value outside it
raises ``OverflowError`` at the call, so a facade refuses it first."""

type CorePoolProfile = Literal['PRODUCER', 'WORKER', 'MONITORING']
"""The pool profile of a broker's core handle. ``PRODUCER``: no reserve; every
library broker, whatever its schema mode. ``WORKER``: the worker process;
batch checkouts leave connections of the main core pool free for the per-task
writes. ``MONITORING``: the pools of ``PRODUCER`` for the ``web`` and
``metrics`` commands only; a database URL with no ``target_session_attrs``
connects to the first host that answers, a read replica included, where every
other profile connects only to a server that takes writes."""


def _task_info_core_error(
    task_id: UUID, exc: CoreCallRefusal,
) -> Err[DatabaseOperationFailed]:
    """The core of this process cannot run a task info read: it did not
    start, has too many calls in flight, or a blocking call reached its
    bound. Nothing changed. Pure."""
    return Err(
        DatabaseOperationFailed(
            code=DatabaseErrorCode.TASK_INFO_QUERY_FAILED,
            message=f'get_task_info failed for {task_id}: {exc}',
            retryable=core_error_retryable(exc),
            cause=exc,
        ),
    )


def _strict_result_envelope(
    task_id: UUID, result_json: str,
) -> Result[dict[str, Json] | None, DatabaseInvalidJsonPayload]:
    """Read a stored result envelope with the strict JSON reader: a JSON
    object, or ``None`` for JSON null. Pure.

    A text that does not read (malformed, a non-finite number) or a value
    that is neither an object nor null is ``INVALID_JSON_PAYLOAD``, as the
    Python read of a stored result before the switch. An empty text does not
    read either (``EmptyJsonTextError``): a task with no result stores NULL,
    which the caller reads before this call.
    """
    loaded = loads_json(result_json)
    if is_err(loaded):
        return Err(DatabaseInvalidJsonPayload(
            message=f'Result JSON parse failed for task {task_id}: {loaded.err_value}',
            cause=loaded.err_value,
        ))
    match loaded.ok_value:
        case dict() as envelope:
            return Ok(envelope)
        case None:
            return Ok(None)
        case other:
            return Err(DatabaseInvalidJsonPayload(
                message=(
                    f'Result for task {task_id} is not a JSON object; '
                    f'got {type(other).__name__}'
                ),
                cause=NoCause(),
            ))


def _task_attempt_info(record: TaskAttemptRecord) -> TaskAttemptInfo:
    """The ``TaskAttemptInfo`` of one core attempt record. Pure."""
    return TaskAttemptInfo(
        task_id=record.task_id,
        attempt=record.attempt,
        outcome=TaskAttemptOutcome(record.outcome),
        will_retry=record.will_retry,
        started_at=record.started_at,
        finished_at=record.finished_at,
        error_code=record.error_code,
        error_message=record.error_message,
        failed_reason=record.failed_reason,
        worker_id=record.worker_id,
        worker_hostname=record.worker_hostname,
        worker_pid=record.worker_pid,
        worker_process_name=record.worker_process_name,
    )


def _task_info_of_record(
    record: TaskInfoRecord,
) -> DatabaseResult[TaskInfo[dict[str, Json]]]:
    """The ``TaskInfo`` of one core task info record. Pure.

    The result slot carries the stored envelope: the typed decode needs the
    task's type, which the caller knows. A stored result that does not read
    is ``INVALID_JSON_PAYLOAD``.
    """
    result: ResultSlot[dict[str, Json]]
    match record.result:
        case TaskInfoResultNotRequested():
            result = ResultSlotNotRequested()
        case TaskInfoResultNotStored():
            result = ResultSlotNotStored()
        case TaskInfoResultStored(envelope_json=envelope_json):
            match _strict_result_envelope(record.task_id, envelope_json):
                case Ok(envelope):
                    result = ResultSlotStored(envelope)
                case Err() as refused:
                    return refused
        case _ as unreachable:
            assert_never(unreachable)
    return Ok(TaskInfo(
        task_id=record.task_id,
        task_name=record.task_name,
        status=TaskStatus(record.status),
        queue=record.queue,
        priority=record.priority,
        retry_count=record.retry_count,
        max_retries=record.max_retries,
        next_retry_at=record.next_retry_at,
        sent_at=record.sent_at,
        due_at=record.due_at,
        claimed_at=record.claimed_at,
        started_at=record.started_at,
        completed_at=record.completed_at,
        failed_at=record.failed_at,
        worker_hostname=record.worker_hostname,
        worker_pid=record.worker_pid,
        worker_process_name=record.worker_process_name,
        error_code=record.error_code,
        result=result,
        failed_reason=record.failed_reason,
        attempts=(
            None
            if record.attempts is None
            else [_task_attempt_info(attempt) for attempt in record.attempts]
        ),
        execution=None if record.execution is None else Execution(record.execution),
    ))


def _task_info_result(
    outcome: (
        TaskInfoRecord | TaskInfoNotFound | DatabaseOperationFailed | DatabaseInvalidJsonPayload
    ),
) -> DatabaseResult[TaskInfo[dict[str, Json]] | None]:
    """The result of one core task info read. Pure.

    - ``TaskInfoRecord``: ``Ok(TaskInfo)``, or ``INVALID_JSON_PAYLOAD`` for a
      stored result that does not read.
    - ``TaskInfoNotFound``: ``Ok(None)``.
    - The core's class as it is, with Python's message
      (``get_task_info failed for {task_id}: {error}``):
      ``DatabaseOperationFailed`` with ``TASK_INFO_QUERY_FAILED`` (the connect,
      the install or a read failed; ``retryable`` is the core's
      classification), or ``DatabaseInvalidJsonPayload`` (stored data that
      does not read, for example a history result whose digest differs; not
      retryable).

    Each failure's ``cause`` is the core's exception of the cause, or
    ``NoCause()`` for a check of the core. Another operation code contradicts
    the read's catalog: ``AssertionError``.
    """
    match outcome:
        case TaskInfoRecord() as record:
            return _task_info_of_record(record)
        case TaskInfoNotFound():
            return Ok(None)
        case DatabaseInvalidJsonPayload():
            return Err(outcome)
        case DatabaseOperationFailed(code=DatabaseErrorCode.TASK_INFO_QUERY_FAILED):
            return Err(outcome)
        case DatabaseOperationFailed(code=code):
            raise AssertionError(f'the core task info read answered the code {code}')
        case _ as unreachable:
            assert_never(unreachable)


SIGNED_32_BIT_MIN: Final = -(2**31)
SIGNED_32_BIT_MAX: Final = 2**31 - 1
"""The range of a 32-bit integer argument of a core operation (a priority)."""


type CoreEnqueueStart = CoreStartNow | CoreStartAfterDelay | CoreStartAt
type CoreSendOutcome = Enqueued | DatabaseEnqueueError
type SendInPrepareAnswer = (
    SendInPrepared
    | DatabaseInvalidInput
    | DatabaseInvalidTaskOptions
    | DatabaseEnqueueFailed
    | SendInHandleFailed
    | CoreCallRefusal
)
"""What the preparation of a send in the caller's transaction gives: the
statement, the refusal of the check (nothing written), the failure of the
app's handle, or the refusal of the core call."""
type SendInRecheckAnswer = SendInPrepared | SendInRefusalStands | SendInHandleFailed | CoreCallRefusal
"""What the recheck of the handle's installation id gives after a statement
found another id: the same send on the id that the handle keeps now, the
refusal standing, the failure of the app's handle, or the refusal of the core
call."""
type SendInFailureRecord = (
    SendInKeyConflict
    | SendInClassNotRegistered
    | SendInLineNewer
    | SendInLineSuperseded
    | SendInLineNotYetAdvanced
    | SendInLineMigrationFailed
    | SendInOtherInstallation
    | SendInSchemaMissing
    | SendInLineNotRead
    | SendInStatementFailed
    | SendInRowRefused
)
"""The core's record of a send error after its statement."""
type SendInLineRecordAnswer = (
    SendInLineNotYetAdvanced | SendInLineMigrationFailed | CoreCallRefusal
)
"""What the read of the failure record of an advance gives after a statement
that the line refused as not yet advanced: the refusal standing, the record
of a migration that failed for good, or the refusal of the core call."""
type RerunInLineRecordAnswer = (
    SendInLineNotYetAdvanced | RerunInLineMigrationFailed | CoreCallRefusal
)
"""The answer of `rerun_in_line_record`, as `SendInLineRecordAnswer` for a
rerun."""
type CommandResultAnswer = (
    CommandEnqueuedRecord
    | CommandKeyReplayedRecord
    | CommandKeyConflictRecord
    | CommandClassNotRegisteredRecord
    | CommandPendingRecord
    | CommandNotRecordedRecord
    | CommandReadHandleFailedRecord
    | CommandReadFailedRecord
    | CommandAnswerUnreadableRecord
    | CoreCallRefusal
)
"""What the read of a task send's answer gives, or the refusal of the core
call."""
type RerunInPrepareAnswer = RerunInReadPrepared | RerunInValidationFailedRecord | SendInHandleFailed | CoreCallRefusal
"""What the preparation of a rerun in the caller's transaction gives: the
first statement, the refusal to mint the command id, the failure of the
app's handle, or the refusal of the core call."""
type RerunInFailureRecord = (
    RerunInRefusedRecord
    | SendInLineNewer
    | SendInLineSuperseded
    | SendInLineNotYetAdvanced
    | RerunInLineMigrationFailed
    | SendInOtherInstallation
    | RerunInClientFamilyMismatchRecord
    | RerunInUnknownStoredFamilyRecord
    | RerunInIdempotencyKeyRefusedRecord
    | RerunInRetryCodeNotDeclaredRecord
    | RerunInTaskNotRegisteredRecord
    | SendInSchemaMissing
    | SendInLineNotRead
    | SendInStatementFailed
    | SendInRowRefused
)
"""The core's record of a rerun error after a statement or a row."""
type RerunRefusalRecord = (
    RerunSourceLiveRecord
    | RerunSourceAbsentRecord
    | RerunSourceCorruptRecord
    | RerunNotEligibleRecord
    | RerunInputUnavailableRecord
    | RerunInputCorruptRecord
    | RerunKeyConflictRecord
    | RerunClassNotRegisteredRecord
)
"""The core's record of the refusal of a rerun."""
type RerunCommandResultAnswer = (
    RerunCommandEnqueuedRecord
    | RerunCommandKeyReplayedRecord
    | RerunRefusalRecord
    | CommandPendingRecord
    | CommandNotRecordedRecord
    | CommandReadHandleFailedRecord
    | CommandReadFailedRecord
    | CommandAnswerUnreadableRecord
    | CoreCallRefusal
)
"""What the read of a rerun's answer gives, or the refusal of the core call."""
type RerunInputPolicy = Literal['APP_DEFAULT', 'KEEP', 'DROP']


def _invalid_input(message: str) -> Err[DatabaseInvalidInput]:
    return Err(DatabaseInvalidInput(message=message, cause=NoCause()))


def _command_rule_refused(task_name: str, rule: str) -> Err[DatabaseInvalidInput]:
    """A rule of the version-1 command refused a value that the core's
    request cannot hold: ``INVALID_INPUT`` with the rule as a ``ValueError``,
    the refusal of Python's ``EnqueueCommandV1``. The core answers a value
    that its request holds with the same message and cause. Pure."""
    return Err(DatabaseInvalidInput(
        message=f'enqueue input refused for {task_name}: {rule}',
        cause=ValueError(rule),
    ))


def _enqueue_start_of(
    *,
    task_name: str,
    sent_at: datetime,
    enqueued_at: datetime | None,
    delay_seconds: int | None,
    good_until: datetime | None,
) -> Result[CoreEnqueueStart, DatabaseInvalidInput]:
    """The start of a send, after the rules that the core's request cannot
    state: one of ``enqueued_at`` and ``delay_seconds``, aware
    instants, and a delay that fits in 64 bits. Pure but for the
    construction of the start value; nothing is written on a refusal.

    A naive ``good_until`` and a delay below the 64-bit range break a rule of
    the version-1 command (``_command_rule_refused``); the other refusals
    have no cause. The core refuses a ``sent_at`` in the future of a send
    that starts now.
    """
    if enqueued_at is not None and delay_seconds is not None:
        return _invalid_input('Cannot specify both enqueued_at and delay_seconds')
    for label, instant in (('sent_at', sent_at), ('enqueued_at', enqueued_at)):
        if instant is not None and instant.tzinfo is None:
            return _invalid_input(f'{label} must be timezone-aware')
    if good_until is not None and good_until.tzinfo is None:
        return _command_rule_refused(task_name, 'good_until must be timezone-aware')
    match (enqueued_at, delay_seconds):
        case (None, None):
            return Ok(CoreStartNow())
        case (datetime() as at, None):
            return Ok(CoreStartAt(at))
        case (None, int() as delay_s) if SIGNED_64_BIT_MIN <= delay_s <= SIGNED_64_BIT_MAX:
            return Ok(CoreStartAfterDelay(delay_s))
        case (None, int() as delay_s) if delay_s < SIGNED_64_BIT_MIN:
            return _command_rule_refused(
                task_name, 'delay_seconds must be non-negative',
            )
        case (None, int() as delay_s):
            return _invalid_input(
                f'delay_seconds {delay_s} is not a 64-bit integer',
            )
        case _:
            raise AssertionError('both start values are refused above')


def _check_key_encodes(
    task_name: str, idempotency_key: SendKey | None,
) -> Result[None, DatabaseInvalidInput]:
    """Refuse an idempotency key that UTF-8 cannot encode (a lone surrogate)
    before the core's request reads it as UTF-8 text. The refusal is the one
    of Python's ``ScopedIdempotencyKey``: ``INVALID_INPUT`` with the
    ``UnicodeEncodeError`` as the cause. The core checks the other rules of
    the key. Pure."""
    match idempotency_key:
        case None:
            return Ok(None)
        case SendKey(key=key):
            try:
                _ = key.encode('utf-8')
            except UnicodeEncodeError as exc:
                return Err(DatabaseInvalidInput(
                    message=f'idempotency key refused for {task_name}: {exc}',
                    cause=exc,
                ))
            return Ok(None)
        case _ as unreachable:
            assert_never(unreachable)


def _core_key(idempotency_key: SendKey | None) -> SentKey | None:
    """The core's key of a send whose key encodes as UTF-8
    (`_check_key_encodes`). A horizon outside 1 microsecond to 1825 days
    raises `ValueError`: the client resolves a checked horizon
    (`horsies.core.models.key_horizon`), so it is a defect."""
    match idempotency_key:
        case None:
            return None
        case SendKey(key=key, horizon_micros=horizon_micros):
            return SentKey(key=key, horizon_micros=horizon_micros)


def _rerun_input_policy(retain_rerun_input: bool | None) -> RerunInputPolicy:
    """The rerun-input policy of a send: the config's default, keep or drop. Pure."""
    match retain_rerun_input:
        case None:
            return 'APP_DEFAULT'
        case True:
            return 'KEEP'
        case False:
            return 'DROP'


def _enqueue_request(
    *,
    task_id: UUID,
    task_name: str,
    queue_name: str,
    priority: int,
    input_json: str | None,
    sent_at: datetime,
    enqueued_at: datetime | None,
    delay_seconds: int | None,
    good_until: datetime | None,
    task_options: str | None,
    retention_class_key: str,
    retain_rerun_input: bool | None,
    idempotency_key: SendKey | None,
    send_kind: SendKind,
    trace: TraceArgument,
) -> Result[EnqueueRequest, DatabaseInvalidInput]:
    """The core's request of one send, after the client rules: the start
    (``_enqueue_start_of``), the input shape of a Python send
    (``_parse_enqueue_input``: an object, or ``{}`` for none or JSON null),
    a priority that fits in 32 bits (outside it, the command's priority
    rule refuses it) and an idempotency key that UTF-8 encodes
    (``_check_key_encodes``). Each refusal is ``INVALID_INPUT`` and writes
    nothing.

    The core checks the rest at the send: the strict JSON rule of the input
    and the options, the retry limit and the class of the options, the
    command fingerprint, the scope of the idempotency key, the retention
    class key, and a ``sent_at`` in the future of a send that starts now.
    ``trace`` goes to the core as it is: the core checks the bounds of a
    carrier and stores none for a carrier that breaks one, with no refusal.
    """
    match _enqueue_start_of(
        task_name=task_name,
        sent_at=sent_at,
        enqueued_at=enqueued_at,
        delay_seconds=delay_seconds,
        good_until=good_until,
    ):
        case Err() as refused:
            return refused
        case Ok(ok_value=start):
            pass
    match _parse_enqueue_input(task_name, input_json):
        case Err() as refused:
            return refused
        case Ok(ok_value=stored_input):
            pass
    if not SIGNED_32_BIT_MIN <= priority <= SIGNED_32_BIT_MAX:
        return _command_rule_refused(task_name, 'priority must be between 1 and 100')
    match _check_key_encodes(task_name, idempotency_key):
        case Err() as refused:
            return refused
        case Ok():
            pass
    return Ok(EnqueueRequest(
        task_id=task_id,
        task_name=task_name,
        queue_name=queue_name,
        priority=priority,
        input_json=stored_input,
        sent_at=sent_at,
        start=start,
        good_until=good_until,
        task_options_json=task_options,
        idempotency_key=_core_key(idempotency_key),
        retention_class_key=retention_class_key,
        rerun_input=_rerun_input_policy(retain_rerun_input),
        send_kind=send_kind.value,
        trace=trace,
    ))


def _enqueue_core_error(
    task_name: str, exc: CoreCallRefusal,
) -> Err[DatabaseEnqueueFailed]:
    """The core of this process cannot run a send: it did not start, has
    too many calls in flight, or a blocking call reached its bound. The row
    may or may not exist after a timed-out call. Pure."""
    return Err(DatabaseEnqueueFailed(
        message=f'Failed to enqueue task {task_name}: {exc}',
        retryable=core_error_retryable(exc),
        cause=exc,
    ))


def _enqueue_result(outcome: CoreSendOutcome) -> Result[UUID, DatabaseEnqueueError]:
    """The result of one core send. Pure.

    - ``Enqueued``: ``Ok`` with the sent id, or the id that holds the key
      for a key replay.
    - The class that the core built, as it is: ``DatabaseInvalidInput`` or
      ``DatabaseInvalidTaskOptions`` (refused before any statement; the
      ``cause`` is the ``ValueError`` of a rule, the
      ``SerializationError`` of a JSON text that does not read, or
      ``NoCause()``), ``DatabaseEnqueueFailed`` (the core's exception of the
      cause, or ``NoCause()`` for a conflicting row that was gone),
      ``DatabasePayloadMismatch``, or ``DatabaseIdempotencyKeyConflict`` with
      the owner. The core decides the code, the message and the cause.
    """
    match outcome:
        case Enqueued(task_id=task_id):
            return Ok(task_id)
        case (
            DatabaseInvalidInput()
            | DatabaseInvalidTaskOptions()
            | DatabaseEnqueueFailed()
            | DatabasePayloadMismatch()
            | DatabaseIdempotencyKeyConflict()
            | DatabaseReleaseLineNewer()
            | DatabaseReleaseLineSuperseded()
            | DatabaseReleaseLineNotYetAdvanced()
            | DatabaseReleaseLineMigrationFailed()
        ):
            return Err(outcome)
        case _ as unreachable:
            assert_never(unreachable)


def send_in_request(
    task_name: str,
    queue_name: str,
    *,
    task_id: UUID,
    input_json: str | None,
    priority: int,
    sent_at: datetime,
    delay_seconds: int | None,
    good_until: datetime | None,
    task_options: str | None,
    retention_class_key: RetentionClassKey | None,
    idempotency_key: SendKey | None,
    trace: TraceArgument,
) -> Result[EnqueueRequest, DatabaseInvalidInput]:
    """The core's request of the first send of `task_id` in the caller's
    transaction, after the client rules of a send (`_enqueue_request`).
    Pure."""
    return _enqueue_request(
        task_id=task_id,
        task_name=task_name,
        queue_name=queue_name,
        priority=priority,
        input_json=input_json,
        sent_at=sent_at,
        enqueued_at=None,
        delay_seconds=delay_seconds,
        good_until=good_until,
        task_options=task_options,
        retention_class_key=resolve_retention_class_key(retention_class_key),
        retain_rerun_input=None,
        idempotency_key=idempotency_key,
        send_kind=SendKind.FIRST,
        trace=trace,
    )


def _send_in_prepare_answer(
    answer: SendInPrepared | DatabaseCoreEnqueueError | SendInHandleFailed,
) -> SendInPrepareAnswer:
    """The preparation answer of the core. The check of a send refuses with
    an input, options or class key class only; a conflict class is a defect
    of the core. Pure."""
    match answer:
        case (
            SendInPrepared()
            | DatabaseInvalidInput()
            | DatabaseInvalidTaskOptions()
            | DatabaseEnqueueFailed()
            | SendInHandleFailed()
        ):
            return answer
        case (
            DatabasePayloadMismatch()
            | DatabaseIdempotencyKeyConflict()
            | DatabaseReleaseLineNewer()
            | DatabaseReleaseLineSuperseded()
            | DatabaseReleaseLineNotYetAdvanced()
            | DatabaseReleaseLineMigrationFailed()
        ):
            raise AssertionError(
                f'the check of a send in the caller\'s transaction gave {type(answer).__name__}',
            )
        case _ as unreachable:
            assert_never(unreachable)


class PostgresBroker:
    """
    PostgreSQL-based task broker with LISTEN/NOTIFY for real-time updates.

    Provides both async and sync APIs:
      - Async: enqueue_async(), get_raw_result_record_async()
      - Sync: enqueue(), get_raw_result_record() (blocking forms of the core,
        on the calling thread)

    Features:
      - Real-time notifications via PostgreSQL triggers
      - Automatic task status tracking
      - Connection pooling and health monitoring
      - Operational monitoring (stale tasks, worker stats)

    ``schema_mode`` decides what the broker does with the schema
    (``SchemaMode``); the default migrates and validates. ``retention`` is the
    retention config of the app that sends through the broker
    (``Horsies.get_broker`` passes ``AppConfig.retention``). The
    schema install ends with the startup coverage pass of its classes and
    horizons; with ``None`` the pass covers the classes of the default
    ``RetentionConfig``.

    Every method that calls the core raises ``ForkedAfterCoreStart`` and
    ``CoreStopped``: they are states of the process, never a result
    (``call_refusal_or_raise``). The other core boundary errors
    (``CoreCallRefusal``) are the failure code of the method.
    """

    _CORE_POOL_PROFILE: ClassVar[CorePoolProfile] = 'PRODUCER'
    """The pool profile of the broker's core handle."""

    def __init__(
        self,
        config: PostgresConfig,
        *,
        schema_mode: SchemaMode = SchemaMode.MIGRATE_AND_VALIDATE,
        retention: RetentionConfig | None = None,
        app_databases: Mapping[str, AppDatabase] = NO_APP_DATABASES,
    ):
        self.config = config
        # OBSERVE_ONLY and ASSUME_INITIALIZED make this broker incapable of
        # executing DDL. Read-only tooling that constructs its own broker
        # sets one so that pointing the tool at a database can never migrate
        # that database. Owning the schema stays the app's and the worker's
        # job.
        self.schema_mode: SchemaMode = schema_mode
        self.logger: logging.Logger = get_logger('broker')
        self._app: Horsies | None = None  # Set by Horsies.get_broker()

        # True once this broker saw the staged result function. Only a
        # positive answer is kept: until a worker publishes the readers,
        # each result probe checks again.
        self._staged_result_reader_published = False
        # The operations that run in the core use the pools of this handle.
        # Building it starts nothing: the first core operation connects, and
        # close_async closes its pools.
        # The schema install of the handle ends with the coverage pass of the
        # app's retention: the leaves of every class its sends can stamp.
        match retention:
            case None:
                install_retention = RetentionConfig()
            case RetentionConfig():
                install_retention = retention
        # The retention config whose classes the install covers.
        self._install_retention: RetentionConfig = install_retention
        self._core_handle = CoreHandle(
            dump_producer_manifest(
                to_producer_manifest(
                    config,
                    schema=wire_schema_mode(schema_mode),
                    app_databases=app_databases,
                ),
            ),
            pool_profile=self._CORE_POOL_PROFILE,
        ).with_install_coverage(install_coverage_of(install_retention))
        # The workflow operations of the core build each sub-workflow child
        # through this source, which runs the child's build_with.
        from horsies.core.workflows.child_spec_source import child_spec_source_of

        self._core_handle.register_child_spec_source(child_spec_source_of(self))

        # The core handle logs each statement on horsies.sql when echo is on;
        # show those records as SQLAlchemy's echo shows its own.
        match config.echo:
            case True:
                enable_statement_echo()
            case False:
                pass

        # Each worker child builds its own broker, so this fires on every
        # recycle (max_tasks_per_child); keep it at DEBUG in child processes.
        if os.getenv('HORSIES_CHILD_PROCESS') == '1':
            self.logger.debug('PostgresBroker initialized')
        else:
            self.logger.info('PostgresBroker initialized')

    @property
    def app(self) -> 'Horsies | None':
        """Get the attached Horsies app instance (if any)."""
        return self._app

    @app.setter
    def app(self, value: 'Horsies | None') -> None:
        """Set the Horsies app instance."""
        self._app = value

    def _schema_advisory_key(self) -> int:
        """
        Compute a stable 64-bit advisory lock key for schema initialization.

        PostgreSQL advisory locks are scoped to the current database, so this
        URL-independent key serializes Horsies schema initializers per database.
        """
        h = hashlib.sha256(b'horsies:schema:v1').digest()
        return int.from_bytes(h[:8], byteorder='big', signed=True)

    @contextlib.asynccontextmanager
    async def _schema_session_lock(
        self,
    ) -> AsyncGenerator[psycopg.AsyncConnection[Any]]:
        """Hold the schema lock on one direct physical connection, and yield it.

        The connection is in autocommit mode and holds the session advisory
        lock until the context ends. The wait for the lock has no bound.
        """
        connection = await psycopg.AsyncConnection.connect(
            self.config.effective_session_database_url,
            autocommit=True,
        )
        key = self._schema_advisory_key()
        held = False
        body_error: BaseException | None = None
        try:
            await _acquire_session_advisory_lock(connection, key)
            held = True
            yield connection
        except BaseException as exc:
            body_error = exc
            raise
        finally:
            unlock_failed = False
            if held:
                try:
                    cursor = await connection.execute(
                        'SELECT pg_advisory_unlock(%s)',
                        (key,),
                    )
                    row = await cursor.fetchone()
                    unlock_failed = row is None or not bool(row[0])
                except psycopg.Error:
                    unlock_failed = True
            await connection.close()
            if unlock_failed:
                message = 'schema advisory lock ownership was lost'
                if body_error is None:
                    raise RuntimeError(message)
                body_error.add_note(message)

    async def _install_schema_async(self) -> Result[SchemaInstall, DatabaseSchemaInstallError]:
        """Run the schema step of the broker's handle now, through
        ``CoreHandle.install_schema_async``, for ``Horsies.install_schema_async``.

        The step is the one that the first send of the handle runs otherwise.
        ``MIGRATE_AND_VALIDATE`` reads the stored release line, applies the
        pending migrations of this build under the fleet schema lock, settles
        this build's line on a database with no line, records or checks the
        client family, and runs the startup coverage pass: ``Ok(SchemaInstalled)``.
        ``OBSERVE_ONLY`` and ``ASSUME_INITIALIZED`` read the release line only:
        ``Ok(SchemaInstallNotRun())``. In every mode, a reading with no settled
        line that refuses the build is read once more under the install lock
        in share mode, which waits only while an install holds the lock: at
        most 300 s for ``MIGRATE_AND_VALIDATE``, at most ``pool_timeout_seconds``
        for the other modes. The core keeps a success for the handle, so a
        later call runs nothing and answers the same; a failure is not kept.
        A cancel of the caller does not stop the step.

        Failures (``_schema_install_answer``):
        - ``DatabaseReleaseLineNewer``, ``DatabaseReleaseLineNotYetAdvanced``,
          ``DatabaseReleaseLineSuperseded``: the stored release line refuses
          this build; nothing was written.
        - ``DatabaseReleaseLineMigrationFailed``: the stored release line
          records a migration of the advance that failed for good; nothing
          was written. Fix the cause that it names, then run
          ``horsies upgrade`` with a build of ``to_line``.
        - ``DatabaseOperationFailed`` with ``SCHEMA_INIT_FAILED``: the step
          failed (``cause`` is the core's exception of the cause, ``retryable``
          its classification), or the core of this process cannot run the
          call (``cause`` is the ``CoreCallRefusal``). Migrations that
          committed before the failure stay committed.

        Raises ``ForkedAfterCoreStart`` and ``CoreStopped``
        (``call_refusal_or_raise``).
        """
        try:
            outcome = await self._core_handle.install_schema_async()
        except CoreError as exc:
            return _schema_install_call_failed(call_refusal_or_raise(exc))
        return _schema_install_answer(outcome)

    def _install_schema_blocking(self) -> Result[SchemaInstall, DatabaseSchemaInstallError]:
        """The blocking form of ``_install_schema_async``, for
        ``Horsies.install_schema``: ``CoreHandle.install_schema`` on the calling
        thread, with the GIL released. The same outcomes, plus
        ``SCHEMA_INIT_FAILED`` with the ``CoreCallTimedOut`` (retryable) for a
        call that does not end within the core's bound of a blocking call.

        The caller returns ``ASYNC_CONTEXT`` first on a thread that runs an
        event loop.
        """
        try:
            outcome = self._core_handle.install_schema()
        except CoreError as exc:
            return _schema_install_call_failed(call_refusal_or_raise(exc))
        return _schema_install_answer(outcome)

    # ----------------- Async API -----------------

    async def enqueue_async(
        self,
        task_name: str,
        queue_name: str = 'default',
        *,
        task_id: UUID,
        send_kind: SendKind,
        input_json: str | None = None,
        priority: int = 100,
        sent_at: datetime,
        enqueued_at: Optional[datetime] = None,
        delay_seconds: Optional[int] = None,
        good_until: Optional[datetime] = None,
        task_options: Optional[str] = None,
        retention_class_key: RetentionClassKey | None = DEFAULT_RETENTION_CLASS_KEY,
        retain_rerun_input: Optional[bool] = None,
        idempotency_key: SendKey | None = None,
        trace: TraceArgument = NO_TRACE_CARRIER,
    ) -> Result[UUID, DatabaseEnqueueError]:
        """Write one PENDING task row, or answer the send that wrote it,
        through ``CoreHandle.enqueue_async``.

        The core installs the schema once per handle, checks the family of
        the database once per handle, and sends one ``horsies_enqueue_task``
        statement in autocommit. The row stores ``input_json`` as its
        ``input`` (``{}`` for none or JSON null), the version-1 command
        fingerprint of the send and ``sent_at``, the call time of the send.
        A send that repeats a task id is the same send only when the stored
        fingerprint and ``sent_at`` are equal; a resend passes the
        ``sent_at`` of the first send. ``send_kind`` is ``SendKind.REPEAT``
        for a send retry: a task that finished then answers with its id and
        does not run again. ``retention_class_key`` absent is the 30-day
        class, an explicit ``None`` is ``forever``; ``retain_rerun_input``
        ``None`` takes the config's default. ``trace`` is the carrier of the
        send's span (``TraceCarrier``) or ``NO_TRACE_CARRIER``; the row
        stores a carrier that passes the core's bounds, and a carrier that
        breaks one never fails the send.

        Failures (``_enqueue_request``, ``_enqueue_result``):
        - ``INVALID_INPUT`` / ``INVALID_TASK_OPTIONS``: refused before any
          statement; nothing was written. A rule of the version-1 command
          (an empty retention class key included) or of the idempotency key
          has its ``ValueError`` as the cause, as Python's broker gave it.
        - ``ENQUEUE_FAILED``: the row may or may not exist; ``retryable`` is
          the core's classification. A database of the other client family
          and a retention class key that is not empty and that no class
          derives are not retryable.
        - ``PAYLOAD_MISMATCH``, ``IDEMPOTENCY_KEY_CONFLICT``: nothing was
          written.

        Raises ``ForkedAfterCoreStart`` (this process was forked without
        ``exec`` after the core started) and ``CoreStopped`` (a core
        background task panicked): states of the process, never a result.
        Nothing was written. Every other core error is ``ENQUEUE_FAILED``
        with it as ``cause``.

        A cancel of the caller does not stop the write: the core runs it to
        its end.
        """
        match _enqueue_request(
            task_id=task_id,
            task_name=task_name,
            queue_name=queue_name,
            priority=priority,
            input_json=input_json,
            sent_at=sent_at,
            enqueued_at=enqueued_at,
            delay_seconds=delay_seconds,
            good_until=good_until,
            task_options=task_options,
            retention_class_key=resolve_retention_class_key(retention_class_key),
            retain_rerun_input=retain_rerun_input,
            idempotency_key=idempotency_key,
            send_kind=send_kind,
            trace=trace,
        ):
            case Err() as refused:
                return refused
            case Ok(ok_value=request):
                pass
        try:
            outcome = await self._core_handle.enqueue_async(request)
        except CoreError as exc:
            return _enqueue_core_error(task_name, call_refusal_or_raise(exc))
        return _enqueue_result(outcome)

    def app_database(
        self, name: str,
    ) -> DeclaredAppDatabase | AppDatabaseNotDeclaredRecord:
        """The app database `name` that this broker's app declares
        (`AppConfig.app_databases`), or the record of an undeclared name.
        Pure: reads the handle's manifest."""
        return self._core_handle.app_database(name)

    def prepare_send_in(
        self, request: EnqueueRequest,
    ) -> SendInPrepareAnswer:
        """Check the send of `request` in the caller's transaction and build
        its statement (`CoreHandle.prepare_send_in`), on the calling thread.
        The handle installs the schema once by its schema mode and reads the
        installation id; nothing is written in the caller's transaction. The
        caller checks first that no event loop runs on this thread. Raises
        `ForkedAfterCoreStart` and `CoreStopped`."""
        try:
            answer = self._core_handle.prepare_send_in(request)
        except CoreError as exc:
            return call_refusal_or_raise(exc)
        return _send_in_prepare_answer(answer)

    async def prepare_send_in_async(
        self, request: EnqueueRequest,
    ) -> SendInPrepareAnswer:
        """The awaitable form of `prepare_send_in`."""
        try:
            answer = await self._core_handle.prepare_send_in_async(request)
        except CoreError as exc:
            return call_refusal_or_raise(exc)
        return _send_in_prepare_answer(answer)

    def recheck_send_in(
        self, prepared: SendInPrepared, found: UUID | None,
    ) -> SendInRecheckAnswer:
        """After the statement of `prepared` found the installation id `found`
        (`None`: no installation row), read the handle's own id again
        (`CoreHandle.recheck_send_in`), on the calling thread: the same send
        on the id that the handle keeps from now on, `SendInRefusalStands`, or
        `SendInHandleFailed`. Reads only. The caller checks first that no
        event loop runs on this thread. Raises `ForkedAfterCoreStart` and
        `CoreStopped`."""
        try:
            return self._core_handle.recheck_send_in(prepared, found)
        except CoreError as exc:
            return call_refusal_or_raise(exc)

    async def recheck_send_in_async(
        self, prepared: SendInPrepared, found: UUID | None,
    ) -> SendInRecheckAnswer:
        '''The awaitable form of `recheck_send_in`.'''
        try:
            return await self._core_handle.recheck_send_in_async(prepared, found)
        except CoreError as exc:
            return call_refusal_or_raise(exc)

    def send_in_line_record(
        self, record: SendInLineNotYetAdvanced,
    ) -> SendInLineRecordAnswer:
        """After the statement answered `record`, the refusal as not yet
        advanced, read the failure record of the advance
        (`CoreHandle.send_in_line_record`), on the calling thread: `SendInLineMigrationFailed`
        when the stored line records a migration of it that failed for good,
        else `record` again. Reads only. The caller checks first that no event
        loop runs on this thread. Raises `ForkedAfterCoreStart` and
        `CoreStopped`."""
        try:
            return self._core_handle.send_in_line_record(record)
        except CoreError as exc:
            return call_refusal_or_raise(exc)

    async def send_in_line_record_async(
        self, record: SendInLineNotYetAdvanced,
    ) -> SendInLineRecordAnswer:
        '''The awaitable form of `send_in_line_record`.'''
        try:
            return await self._core_handle.send_in_line_record_async(record)
        except CoreError as exc:
            return call_refusal_or_raise(exc)

    def rerun_in_line_record(
        self, record: SendInLineNotYetAdvanced,
    ) -> RerunInLineRecordAnswer:
        """After the statement answered `record`, the refusal as not yet
        advanced, read the failure record of the advance
        (`CoreHandle.rerun_in_line_record`), on the calling thread: `RerunInLineMigrationFailed`
        when the stored line records a migration of it that failed for good,
        else `record` again. Reads only. The caller checks first that no event
        loop runs on this thread. Raises `ForkedAfterCoreStart` and
        `CoreStopped`."""
        try:
            return self._core_handle.rerun_in_line_record(record)
        except CoreError as exc:
            return call_refusal_or_raise(exc)

    async def rerun_in_line_record_async(
        self, record: SendInLineNotYetAdvanced,
    ) -> RerunInLineRecordAnswer:
        '''The awaitable form of `rerun_in_line_record`.'''
        try:
            return await self._core_handle.rerun_in_line_record_async(record)
        except CoreError as exc:
            return call_refusal_or_raise(exc)

    def send_in_failure(
        self,
        database: DeclaredAppDatabase,
        sql_state: str | None,
        *,
        connection_lost: bool,
    ) -> SendInFailureRecord | CoreCallRefusal:
        """The core's record of a send statement that the caller's driver
        failed with `sql_state` (`None`: it gave none), on `database`;
        `connection_lost` is true when the driver reports its connection
        gone after the error. A missing function or table reads the stored
        line once on the handle. Raises `ForkedAfterCoreStart` and
        `CoreStopped`."""
        try:
            return self._core_handle.send_in_failure(
                database, sql_state, connection_lost=connection_lost,
            )
        except CoreError as exc:
            return call_refusal_or_raise(exc)

    async def send_in_failure_async(
        self,
        database: DeclaredAppDatabase,
        sql_state: str | None,
        *,
        connection_lost: bool,
    ) -> SendInFailureRecord | CoreCallRefusal:
        """The awaitable form of `send_in_failure`."""
        try:
            return await self._core_handle.send_in_failure_async(
                database, sql_state, connection_lost=connection_lost,
            )
        except CoreError as exc:
            return call_refusal_or_raise(exc)

    def task_send_command_result(self, command_id: UUID) -> CommandResultAnswer:
        """The recorded answer of the task send `command_id`, read on the
        calling thread. Reads only; installs no schema. Raises
        `ForkedAfterCoreStart` and `CoreStopped`."""
        try:
            return self._core_handle.task_send_command_result(command_id)
        except CoreError as exc:
            return call_refusal_or_raise(exc)

    async def task_send_command_result_async(
        self, command_id: UUID,
    ) -> CommandResultAnswer:
        """The awaitable form of `task_send_command_result`."""
        try:
            return await self._core_handle.task_send_command_result_async(command_id)
        except CoreError as exc:
            return call_refusal_or_raise(exc)

    def prepare_rerun_in(
        self, command: RerunCommandRecord, policy: RerunPolicyRecord,
    ) -> RerunInPrepareAnswer:
        """Mint the command id of one rerun in the caller's transaction, read
        the installation id on the handle and build its first statement
        (`CoreHandle.prepare_rerun_in`), on the calling thread. The handle
        installs the schema once by its schema mode; nothing is written in the
        caller's transaction. The caller checks first that no event loop runs
        on this thread. Raises `ForkedAfterCoreStart` and `CoreStopped`."""
        try:
            return self._core_handle.prepare_rerun_in(command, policy)
        except CoreError as exc:
            return call_refusal_or_raise(exc)

    async def prepare_rerun_in_async(
        self, command: RerunCommandRecord, policy: RerunPolicyRecord,
    ) -> RerunInPrepareAnswer:
        """The awaitable form of `prepare_rerun_in`."""
        try:
            return await self._core_handle.prepare_rerun_in_async(command, policy)
        except CoreError as exc:
            return call_refusal_or_raise(exc)

    def rerun_in_failure(
        self,
        database: DeclaredAppDatabase,
        sql_state: str | None,
        *,
        connection_lost: bool,
    ) -> RerunInFailureRecord | CoreCallRefusal:
        """The core's record of a rerun statement that the caller's driver
        failed with `sql_state` (`None`: it gave none), on `database`;
        `connection_lost` is true when the driver reports its connection
        gone after the error. A missing function or table reads the stored
        line once on the handle. Raises `ForkedAfterCoreStart` and
        `CoreStopped`."""
        try:
            return self._core_handle.rerun_in_failure(
                database, sql_state, connection_lost=connection_lost,
            )
        except CoreError as exc:
            return call_refusal_or_raise(exc)

    async def rerun_in_failure_async(
        self,
        database: DeclaredAppDatabase,
        sql_state: str | None,
        *,
        connection_lost: bool,
    ) -> RerunInFailureRecord | CoreCallRefusal:
        """The awaitable form of `rerun_in_failure`."""
        try:
            return await self._core_handle.rerun_in_failure_async(
                database, sql_state, connection_lost=connection_lost,
            )
        except CoreError as exc:
            return call_refusal_or_raise(exc)

    def rerun_command_result(self, command_id: UUID) -> RerunCommandResultAnswer:
        """The recorded answer of the rerun command `command_id`, read on the
        calling thread. Reads only; installs no schema. Raises
        `ForkedAfterCoreStart` and `CoreStopped`."""
        try:
            return self._core_handle.rerun_command_result(command_id)
        except CoreError as exc:
            return call_refusal_or_raise(exc)

    async def rerun_command_result_async(
        self, command_id: UUID,
    ) -> RerunCommandResultAnswer:
        """The awaitable form of `rerun_command_result`."""
        try:
            return await self._core_handle.rerun_command_result_async(command_id)
        except CoreError as exc:
            return call_refusal_or_raise(exc)

    async def get_raw_result_record_async(
        self,
        task_id: UUID,
        wait_ms: Optional[int] = None,
    ) -> DatabaseResult[StoredResult | None]:
        """Raw broker fetch of a task's stored result envelope, through
        ``CoreHandle.raw_result_record_async``.

        The broker performs no typed decoding; callers at the handle/app
        layer derive ``ok_type`` from ``record.task_name`` and call
        ``decode_task_result(record.envelope, ok_type)``.

        The core installs the schema once per handle first, then reads the
        live row or the history record. While the task has not finished it
        waits up to ``wait_ms`` (no limit for ``None``) for a
        ``task_done`` notification on the process listener of the session
        URL, reading again at each wake and at the core's interval; a broker
        of ``SchemaMode.ASSUME_INITIALIZED`` has no listener and reads
        again every 200 ms. Reads only: a cancel of the caller drops the
        wait.

        Semantics:

        - ``Ok(None)``: neither the live table nor the history holds the task.
        - ``Ok(StoredResult(status=COMPLETED|FAILED|EXPIRED, envelope=<dict>))``:
          terminal task with a stored payload.
        - ``Ok(StoredResult(status=CANCELLED, envelope=None))``:
          task was cancelled before completion.
        - ``Ok(StoredResult(status=<non-terminal>, envelope=None))``:
          the limit passed before the task reached a terminal state.
        - ``Err(DatabaseInvalidJsonPayload)``: the stored result does not read
          (malformed, non-finite number, not an object, a history digest
          that differs). The same read fails again.
        - ``Err(DatabaseInvalidInput)``: ``wait_ms`` is not None or an int
          from 0 to ``MAX_TASK_TIMEOUT_MS``. This is the first check, as in
          every client. Nothing ran.
        - ``Err(DatabaseWaitInsideTask)``: the call runs in a process that
          runs task bodies (a worker child). Nothing ran.
        - ``Err(DatabaseOperationFailed(TASK_INFO_QUERY_FAILED))``: the
          connect, the install or a read failed (``retryable`` is the core's
          classification, ``cause`` the core's exception of the cause), or the
          core of this process cannot run the call (``cause`` is the
          ``CoreCallRefusal``).
        """
        match wait_timeout_seconds(wait_ms):
            case Err(err_value=refused):
                return Err(DatabaseInvalidInput(
                    message=f'raw result fetch of task {task_id}: {refused.message}',
                    cause=NoCause(),
                ))
            case Ok():
                pass
        if process_role() is ProcessRole.RUNS_TASK_BODIES:
            return _wait_inside_task_err(
                'PostgresBroker.get_raw_result_record_async()', task_id,
            )
        try:
            outcome = await self._core_handle.raw_result_record_async(
                task_id, timeout_ms=wait_ms,
            )
        except CoreError as exc:
            return self._raw_result_core_error(task_id, call_refusal_or_raise(exc))
        return self._raw_result_of_outcome(task_id, outcome)

    def get_raw_result_record(
        self,
        task_id: UUID,
        wait_ms: Optional[int] = None,
    ) -> DatabaseResult[StoredResult | None]:
        """The blocking form of ``get_raw_result_record_async``:
        ``CoreHandle.raw_result_record`` on the calling thread, with the GIL
        released and signals checked every 100 ms.

        The checks before any I/O come in this order: the wait limit
        (``Err(DatabaseInvalidInput)``), a process that runs task bodies
        (``Err(DatabaseWaitInsideTask)``), and a thread that runs an event
        loop (``Err(ASYNC_CONTEXT)``). A wait with a limit is bounded by the
        limit plus the core's bound of a blocking call; a wait with no limit
        has no call bound, as before.
        """
        match wait_timeout_seconds(wait_ms):
            case Err(err_value=refused):
                return Err(DatabaseInvalidInput(
                    message=f'raw result fetch of task {task_id}: {refused.message}',
                    cause=NoCause(),
                ))
            case Ok():
                pass
        if process_role() is ProcessRole.RUNS_TASK_BODIES:
            return _wait_inside_task_err(
                'PostgresBroker.get_raw_result_record()', task_id,
            )
        if in_running_event_loop():
            return _async_context_err(
                'PostgresBroker.get_raw_result_record()',
                'broker.get_raw_result_record_async(...)',
            )
        try:
            outcome = self._core_handle.raw_result_record(task_id, timeout_ms=wait_ms)
        except CoreError as exc:
            return self._raw_result_core_error(task_id, call_refusal_or_raise(exc))
        return self._raw_result_of_outcome(task_id, outcome)

    def _raw_result_core_error(
        self, task_id: UUID, exc: CoreCallRefusal,
    ) -> Err[DatabaseOperationFailed]:
        """The core of this process cannot run a result read: it did not
        start, has too many calls in flight, or a blocking call reached its
        bound. Logged on ``horsies.broker``; nothing changed."""
        self.logger.error(
            'Broker error while retrieving raw task result record for task %s: %s',
            task_id,
            exc,
        )
        return Err(
            DatabaseOperationFailed(
                code=DatabaseErrorCode.TASK_INFO_QUERY_FAILED,
                message=f'Broker error while retrieving task {task_id}: {exc}',
                retryable=core_error_retryable(exc),
                cause=exc,
            ),
        )

    def _raw_result_of_outcome(
        self,
        task_id: UUID,
        outcome: (
            RawResultRecordRecord
            | RawResultAbsent
            | DatabaseOperationFailed
            | DatabaseInvalidJsonPayload
            | DatabaseInvalidInput
        ),
    ) -> DatabaseResult[StoredResult | None]:
        """The result of one core result read.

        - ``RawResultRecordRecord``: ``Ok(StoredResult)``; ``result_json``
          is read with the strict JSON reader (``INVALID_JSON_PAYLOAD`` when
          it does not read as an object or null).
        - ``RawResultAbsent``: ``Ok(None)``.
        - ``DatabaseInvalidJsonPayload``: the core's class as it is.
        - ``DatabaseOperationFailed`` with ``TASK_INFO_QUERY_FAILED``: the
          core's class as it is, with Python's message (``Broker error while
          retrieving task {task_id}: {error}``), logged on
          ``horsies.broker``.

        Each failure's ``cause`` is the core's exception of the cause, or
        ``NoCause()`` for a check of the core. ``DatabaseInvalidInput`` for a
        limit that the check above admitted contradicts that check:
        ``AssertionError``.
        """
        match outcome:
            case RawResultRecordRecord(
                task_name=task_name, status=status, result_json=result_json,
            ):
                match result_json:
                    case None:
                        envelope_value = None
                    case str():
                        match _strict_result_envelope(task_id, result_json):
                            case Ok(envelope):
                                envelope_value = envelope
                            case Err() as refused:
                                return refused
                return Ok(StoredResult(
                    task_id=task_id,
                    task_name=task_name,
                    status=TaskStatus(status),
                    envelope=envelope_value,
                ))
            case RawResultAbsent():
                return Ok(None)
            case DatabaseInvalidJsonPayload():
                return Err(outcome)
            case DatabaseOperationFailed(
                code=DatabaseErrorCode.TASK_INFO_QUERY_FAILED, message=message,
            ):
                self.logger.error(
                    'Broker error while retrieving raw task result record for task %s: %s',
                    task_id,
                    message,
                )
                return Err(outcome)
            case DatabaseOperationFailed(code=code):
                raise AssertionError(f'the core result read answered the code {code}')
            case DatabaseInvalidInput():
                raise AssertionError(
                    'the core result read answered the code INVALID_INPUT for a limit that '
                    'the check admitted',
                )
            case _ as unreachable:
                assert_never(unreachable)

    async def close_async(self) -> DatabaseResult[None]:
        """Close the core handle's pools.

        The core handle's writes in flight end within the core's close
        bound; a handle that never connected closes without starting the
        core. The broker stays usable: a later core operation opens new core
        pools.

        Returns ``Ok(None)``, or ``CLOSE_FAILED`` with the ``CoreCallRefusal``
        when the core of this process cannot run the close (it did not
        start, or the loop has too many calls in flight). Raises
        ``ForkedAfterCoreStart`` and ``CoreStopped`` from the core handle's
        close.
        """
        try:
            _ = await self._core_handle.close_async()
        except CoreError as exc:
            return _close_answer(call_refusal_or_raise(exc))
        return _close_answer(None)

    # ------------- Operational & Monitoring Methods -------------

    async def get_stale_tasks(
        self,
        threshold_minutes: int = 2,
    ) -> DatabaseResult[BoundedTaskList[StaleTaskRow]]:
        """RUNNING tasks whose latest runner heartbeat, or their start when
        they have no heartbeat, is older than ``threshold_minutes``. Reads
        only, in one statement (``horsies_list_stale_tasks``) that the core
        runs on the broker's core handle. The reaper recovers stale tasks;
        this read does not.

        Rows come ordered by the latest heartbeat, rows with none first, then
        by task id. At most ``TASK_LIST_ROW_BOUND`` rows come back:
        ``BoundedTaskListComplete`` holds every matching row, and
        ``BoundedTaskListTruncated`` the first ``TASK_LIST_ROW_BOUND`` when
        more rows match.

        - ``Err(INVALID_INPUT)``: ``threshold_minutes`` is not an int from 0
          to ``MAX_STALE_THRESHOLD_MINUTES``. Nothing ran.
        - ``Err(MONITORING_QUERY_FAILED)``: the read failed, or the core of
          this process cannot run it (``CoreCallRefusal``).
        """
        try:
            outcome = await self._core_handle.stale_tasks_async(threshold_minutes)
        except CoreError as exc:
            return _monitoring_call_failed('get_stale_tasks', call_refusal_or_raise(exc))
        return _stale_task_list_answer(outcome)

    def _get_stale_tasks_blocking(
        self, threshold_minutes: int,
    ) -> DatabaseResult[BoundedTaskList[StaleTaskRow]]:
        """The blocking form of ``get_stale_tasks``, for
        ``Horsies.get_stale_tasks``: ``CoreHandle.stale_tasks`` on the calling
        thread, with the GIL released, and the same outcomes. A call past the
        core's bound of a blocking call is ``MONITORING_QUERY_FAILED`` with
        the ``CoreCallTimedOut``.

        The caller returns ``ASYNC_CONTEXT`` first on a thread that runs an
        event loop.
        """
        try:
            outcome = self._core_handle.stale_tasks(threshold_minutes)
        except CoreError as exc:
            return _monitoring_call_failed('get_stale_tasks', call_refusal_or_raise(exc))
        return _stale_task_list_answer(outcome)

    async def ping_database_async(self) -> DatabaseResult[DatabasePing]:
        """Probe Postgres reachability with one statement on the broker's main
        core pool, through ``CoreHandle.ping_database_async``.

        A success also confirms that a connection could be checked out of the
        pool. Returns the measured round-trip latency. Reads only; a cancel
        of the caller drops the ping.

        Failures, each ``DATABASE_PING_FAILED``; nothing changed:
        - the connect or the statement failed; ``retryable`` is the core's
          classification of the cause, and ``cause`` the core's
          exception of the cause;
        - the core of this process cannot run the call (``CoreCallRefusal``:
          it did not start, has too many calls in flight, or a sync call
          reached its bound); the
          ``cause`` is that error, and ``retryable`` follows
          ``core_error_retryable``.
        """
        try:
            outcome = await self._core_handle.ping_database_async()
        except CoreError as exc:
            return _database_ping_call_failed(call_refusal_or_raise(exc))
        return _database_ping_answer(outcome)

    def _ping_database_blocking(self) -> DatabaseResult[DatabasePing]:
        """The blocking form of ``ping_database_async``, for
        ``Horsies.ping_database``: ``CoreHandle.ping_database`` on the calling
        thread, with the GIL released. The same outcomes, plus
        ``DATABASE_PING_FAILED`` with the ``CoreCallTimedOut`` (retryable) for a
        call that does not end within the core's bound of a blocking call.

        The caller returns ``ASYNC_CONTEXT`` first on a thread that runs an
        event loop.
        """
        try:
            outcome = self._core_handle.ping_database()
        except CoreError as exc:
            return _database_ping_call_failed(call_refusal_or_raise(exc))
        return _database_ping_answer(outcome)

    async def ping_workers_async(
        self,
        *,
        target: PingTarget = PingTargetEveryWorker(),
        wait_ms: int = 2_000,
        min_responses: MinResponses = MinResponsesFullWindow(),
    ) -> DatabaseResult[list[WorkerPong]]:
        """Active ping-pong: NOTIFY workers and collect replies within a window
        of ``wait_ms`` milliseconds.

        Subscribes to a unique reply channel, broadcasts a ping on
        ``WORKER_PING_CHANNEL``, then collects pongs until a stop condition:

        - ``PingTargetWorker(worker_id)``: returns as soon as that worker
          replies.
        - ``MinResponsesAtLeast(count)``: returns as soon as that many
          distinct workers reply (fast fail-open liveness, e.g.
          ``MinResponsesAtLeast(1)`` for a ``/health`` gate — a healthy fleet
          answers in milliseconds; only a degraded fleet waits the full
          ``wait_ms``).
        - ``PingTargetEveryWorker()`` and ``MinResponsesFullWindow()``: waits
          the full window and enumerates every responder.

        A pong proves the replying worker's event loop is responsive *and*
        that it can reach Postgres. Workers present in
        ``list_worker_states_async`` but absent here are non-responsive.

        The core runs the ping on the process listener of the broker's core
        handle; the window starts when the ping NOTIFY has committed. A
        reply that does not decode is logged on ``horsies.broker`` and left
        out.

        - ``Err(INVALID_INPUT)``: ``wait_ms`` is not an ``int``, is 0 or
          less, or is above 2**64 - 1; the count of ``MinResponsesAtLeast``
          is below 1; the ``worker_id`` of ``PingTargetWorker`` is not a
          ``str``. Nothing ran.
        - ``Err(LISTENER_DISABLED)``: the broker was built with
          ``SchemaMode.ASSUME_INITIALIZED`` and has no listener. Nothing ran.
        - ``Err(WORKER_PING_FAILED)``: the reply subscribe, the NOTIFY or the
          wait failed, or the core of this process cannot run the ping
          (``CoreCallRefusal``). The NOTIFY may have been sent.
        """
        try:
            outcome = await self._core_handle.ping_workers_async(
                target_worker_id=_ping_target_worker_id(target),
                wait_ms=wait_ms,
                min_responses=_min_responses_count(min_responses),
            )
        except CoreError as exc:
            return _worker_ping_call_failed(call_refusal_or_raise(exc))
        return _worker_ping_answer(outcome)

    def _ping_workers_blocking(
        self,
        *,
        target: PingTarget,
        wait_ms: int,
        min_responses: MinResponses,
    ) -> DatabaseResult[list[WorkerPong]]:
        """The blocking form of ``ping_workers_async``, for
        ``Horsies.ping_workers``: ``CoreHandle.ping_workers`` on the calling
        thread, with the GIL released, and the same outcomes. The call is
        bounded by the window plus the core's bound of a blocking call; a
        call past its bound is ``WORKER_PING_FAILED`` with the
        ``CoreCallTimedOut``.

        The caller returns ``ASYNC_CONTEXT`` first on a thread that runs an
        event loop.
        """
        try:
            outcome = self._core_handle.ping_workers(
                target_worker_id=_ping_target_worker_id(target),
                wait_ms=wait_ms,
                min_responses=_min_responses_count(min_responses),
            )
        except CoreError as exc:
            return _worker_ping_call_failed(call_refusal_or_raise(exc))
        return _worker_ping_answer(outcome)

    async def list_worker_states_async(self) -> DatabaseResult[list[WorkerStateSnapshot]]:
        """Latest state snapshot per worker, including idle workers.

        Unlike the retired ``get_worker_stats`` (RUNNING tasks only), this
        reads ``horsies_worker_states`` so every worker that has reported a
        snapshot appears, regardless of current load. Reads only, in one
        statement that the core runs on the broker's core handle.

        ``Err(MONITORING_QUERY_FAILED)``: the read failed, a stored snapshot
        has a value of another shape than the worker writes (not
        retryable), or the core of this process cannot run the read
        (``CoreCallRefusal``). Nothing changed.
        """
        try:
            outcome = await self._core_handle.worker_states_async()
        except CoreError as exc:
            return _monitoring_call_failed('list_worker_states', call_refusal_or_raise(exc))
        return _worker_states_answer(outcome)

    def _list_worker_states_blocking(self) -> DatabaseResult[list[WorkerStateSnapshot]]:
        """The blocking form of ``list_worker_states_async``, for
        ``Horsies.list_worker_states``: ``CoreHandle.worker_states`` on the calling
        thread, with the GIL released, and the same outcomes. A call past the
        core's bound of a blocking call is ``MONITORING_QUERY_FAILED`` with
        the ``CoreCallTimedOut``.

        The caller returns ``ASYNC_CONTEXT`` first on a thread that runs an
        event loop.
        """
        try:
            outcome = self._core_handle.worker_states()
        except CoreError as exc:
            return _monitoring_call_failed('list_worker_states', call_refusal_or_raise(exc))
        return _worker_states_answer(outcome)

    async def get_worker_state_async(
        self,
        worker_id: str,
    ) -> DatabaseResult[WorkerStateSnapshot | None]:
        """Latest state snapshot for one worker, or ``None`` if unknown.

        Reads only, in one statement that the core runs on the broker's core
        handle. ``Err(MONITORING_QUERY_FAILED)``: as
        ``list_worker_states_async``.
        """
        try:
            outcome = await self._core_handle.worker_state_async(worker_id)
        except CoreError as exc:
            return _monitoring_call_failed('get_worker_state', call_refusal_or_raise(exc))
        return _worker_state_answer(outcome)

    def _get_worker_state_blocking(
        self, worker_id: str,
    ) -> DatabaseResult[WorkerStateSnapshot | None]:
        """The blocking form of ``get_worker_state_async``, for
        ``Horsies.get_worker_state``: ``CoreHandle.worker_state`` on the calling
        thread, with the GIL released, and the same outcomes. A call past the
        core's bound of a blocking call is ``MONITORING_QUERY_FAILED`` with
        the ``CoreCallTimedOut``.

        The caller returns ``ASYNC_CONTEXT`` first on a thread that runs an
        event loop.
        """
        try:
            outcome = self._core_handle.worker_state(worker_id)
        except CoreError as exc:
            return _monitoring_call_failed('get_worker_state', call_refusal_or_raise(exc))
        return _worker_state_answer(outcome)

    async def get_worker_state_history_async(
        self,
        worker_id: str,
        *,
        limit: WorkerHistoryLimit = WorkerHistoryLimitAllRetained(),
    ) -> DatabaseResult[list[WorkerStateSnapshot]]:
        """Timeseries snapshots for one worker, newest first.

        ``WorkerHistoryLimitAllRetained()`` returns all retained rows;
        ``WorkerHistoryLimitNewest(count)`` bounds the fetch (the table grows
        ~1 row per worker per interval). Reads only, in one statement that
        the core runs on the broker's core handle.

        - ``Err(INVALID_INPUT)``: the count of ``WorkerHistoryLimitNewest``
          is 0 or less. Nothing ran.
        - ``Err(MONITORING_QUERY_FAILED)``: as ``list_worker_states_async``,
          or a count above the PostgreSQL ``bigint`` range (not retryable;
          nothing ran).
        """
        try:
            outcome = await self._core_handle.worker_state_history_async(
                worker_id, limit=_history_limit_count(limit),
            )
        except CoreError as exc:
            return _monitoring_call_failed('get_worker_state_history', call_refusal_or_raise(exc))
        return _worker_states_answer(outcome)

    def _get_worker_state_history_blocking(
        self, worker_id: str, *, limit: WorkerHistoryLimit,
    ) -> DatabaseResult[list[WorkerStateSnapshot]]:
        """The blocking form of ``get_worker_state_history_async``, for
        ``Horsies.get_worker_state_history``: ``CoreHandle.worker_state_history`` on the calling
        thread, with the GIL released, and the same outcomes. A call past the
        core's bound of a blocking call is ``MONITORING_QUERY_FAILED`` with
        the ``CoreCallTimedOut``.

        The caller returns ``ASYNC_CONTEXT`` first on a thread that runs an
        event loop.
        """
        try:
            outcome = self._core_handle.worker_state_history(
                worker_id, limit=_history_limit_count(limit),
            )
        except CoreError as exc:
            return _monitoring_call_failed('get_worker_state_history', call_refusal_or_raise(exc))
        return _worker_states_answer(outcome)

    async def get_execution_class_coverage_async(self) -> DatabaseResult[ExecutionClassCoverage]:
        """The fleet check: for each (queue, class) with PENDING rows, whether
        a live worker serves it.

        A worker is live while its latest snapshot is at most
        ``WORKER_STATE_LIVE_WINDOW_SECONDS`` old. It serves a (queue, class) when
        the queue is one of its queues and one of its budgets serves the
        class. Reads only, in one statement that the core runs on the
        broker's core handle.
        ``Err(MONITORING_QUERY_FAILED)``: a database or network error, a live
        snapshot whose ``class_capacity`` is unreadable, or a read that
        reached its bound (``retryable`` is ``False`` for the last two), or
        the core of this process cannot run the read (``CoreCallRefusal``).
        """
        try:
            outcome = await self._core_handle.execution_class_coverage_async()
        except CoreError as exc:
            return _monitoring_call_failed('get_execution_class_coverage', call_refusal_or_raise(exc))
        return _class_coverage_answer(outcome)

    def _get_execution_class_coverage_blocking(self) -> DatabaseResult[ExecutionClassCoverage]:
        """The blocking form of ``get_execution_class_coverage_async``, for
        ``Horsies.get_execution_class_coverage``: ``CoreHandle.execution_class_coverage`` on the calling
        thread, with the GIL released, and the same outcomes. A call past the
        core's bound of a blocking call is ``MONITORING_QUERY_FAILED`` with
        the ``CoreCallTimedOut``.

        The caller returns ``ASYNC_CONTEXT`` first on a thread that runs an
        event loop.
        """
        try:
            outcome = self._core_handle.execution_class_coverage()
        except CoreError as exc:
            return _monitoring_call_failed('get_execution_class_coverage', call_refusal_or_raise(exc))
        return _class_coverage_answer(outcome)

    async def get_execution_class_report_async(self) -> DatabaseResult[ExecutionClassReport]:
        """Pending streams with the wait of their oldest due row and their
        coverage, and the budget load of each live worker.

        Reads only, in one statement that the core runs on the broker's core
        handle.
        ``Err(MONITORING_QUERY_FAILED)``: as ``get_execution_class_coverage_async``, or
        a live worker holds rows of a class that its recorded budgets do not
        serve.
        """
        try:
            outcome = await self._core_handle.execution_class_report_async()
        except CoreError as exc:
            return _monitoring_call_failed('get_execution_class_report', call_refusal_or_raise(exc))
        return _class_report_answer(outcome)

    def _get_execution_class_report_blocking(self) -> DatabaseResult[ExecutionClassReport]:
        """The blocking form of ``get_execution_class_report_async``, for
        ``Horsies.get_execution_class_report``: ``CoreHandle.execution_class_report`` on the calling
        thread, with the GIL released, and the same outcomes. A call past the
        core's bound of a blocking call is ``MONITORING_QUERY_FAILED`` with
        the ``CoreCallTimedOut``.

        The caller returns ``ASYNC_CONTEXT`` first on a thread that runs an
        event loop.
        """
        try:
            outcome = self._core_handle.execution_class_report()
        except CoreError as exc:
            return _monitoring_call_failed('get_execution_class_report', call_refusal_or_raise(exc))
        return _class_report_answer(outcome)

    async def get_expired_tasks(self) -> DatabaseResult[BoundedTaskList[ExpiredTaskRow]]:
        """PENDING tasks whose ``good_until`` passed before a worker took
        them. Reads only, in one statement (``horsies_list_expired_tasks``)
        that the core runs on the broker's core handle.

        Rows come ordered by ``good_until``, oldest first, then by task id.
        ``expired_for`` is a ``timedelta`` on the database clock. At most
        ``TASK_LIST_ROW_BOUND`` rows come back: ``BoundedTaskListComplete``
        holds every matching row, and ``BoundedTaskListTruncated`` the first
        ``TASK_LIST_ROW_BOUND`` when more rows match.

        - ``Err(MONITORING_QUERY_FAILED)``: the read failed, or the core of
          this process cannot run it (``CoreCallRefusal``).
        """
        try:
            outcome = await self._core_handle.expired_tasks_async()
        except CoreError as exc:
            return _monitoring_call_failed('get_expired_tasks', call_refusal_or_raise(exc))
        return _expired_task_list_answer(outcome)

    def _get_expired_tasks_blocking(self) -> DatabaseResult[BoundedTaskList[ExpiredTaskRow]]:
        """The blocking form of ``get_expired_tasks``, for
        ``Horsies.get_expired_tasks``: ``CoreHandle.expired_tasks`` on the
        calling thread, with the GIL released, and the same outcomes. A call
        past the core's bound of a blocking call is ``MONITORING_QUERY_FAILED``
        with the ``CoreCallTimedOut``.

        The caller returns ``ASYNC_CONTEXT`` first on a thread that runs an
        event loop.
        """
        try:
            outcome = self._core_handle.expired_tasks()
        except CoreError as exc:
            return _monitoring_call_failed('get_expired_tasks', call_refusal_or_raise(exc))
        return _expired_task_list_answer(outcome)

    async def mark_stale_tasks_as_failed(
        self,
        stale_threshold_ms: int = 300_000,
        finalizing_stale_threshold_ms: int = 300_000,
    ) -> DatabaseResult[int]:
        """Recover RUNNING tasks whose runner stopped beating: a crash retry
        when the task's policy allows it, else the failure. One core pass.

        The reaper of each worker runs the same pass when
        ``RecoveryConfig.fail_stale_running`` is on. This method runs
        it on demand, also when that setting is off.

        The core reads at most one scan batch of 1,000 candidates with
        ``horsies_stale_running_scan``, without a lock; a full batch leaves
        the rest to the next pass and a warning is logged. Each candidate is
        then one ``horsies_finish_stale_attempt`` statement that commits
        alone: it judges staleness again under the task advisory lock and the
        row lock and writes the attempt with the retry or the move, with the
        crash result that the core builds. A scheduled retry also wakes its
        queue (best effort). Returns the number of tasks retried or failed; a
        refused candidate is not counted, and a candidate whose statement
        failed is logged on ``horsies.broker`` and skipped.

        Failures, each ``CLEANUP_FAILED``; nothing was written:
        - the scan, the connect or the client family check failed;
          ``retryable`` is the core's classification of the cause;
        - a threshold below 0 or above 2,147,483,647 ms; not retryable;
        - the core of this process cannot run the pass (``CoreCallRefusal``);
          ``retryable`` follows ``core_error_retryable``.

        A cancel of the caller does not stop the pass: the core runs it to
        its end.
        """
        thresholds = (stale_threshold_ms, finalizing_stale_threshold_ms)
        for threshold_ms in thresholds:
            if not SIGNED_64_BIT_MIN <= threshold_ms <= SIGNED_64_BIT_MAX:
                refusal = f'the stale threshold {threshold_ms} ms is not a 64-bit integer'
                return Err(
                    DatabaseOperationFailed(
                        code=DatabaseErrorCode.CLEANUP_FAILED,
                        message=f'mark_stale_tasks_as_failed failed: {refusal}',
                        retryable=False,
                        cause=OverflowError(refusal),
                    ),
                )
        try:
            outcome = await self._core_handle.mark_stale_running_async(
                stale_threshold_ms, finalizing_stale_threshold_ms,
            )
        except CoreError as exc:
            refusal = call_refusal_or_raise(exc)
            return Err(
                DatabaseOperationFailed(
                    code=DatabaseErrorCode.CLEANUP_FAILED,
                    message=f'mark_stale_tasks_as_failed failed: {refusal}',
                    retryable=core_error_retryable(refusal),
                    cause=refusal,
                ),
            )
        match outcome:
            case StaleRunningRecovered(recovered=recovered):
                return Ok(recovered)
            case StaleRunningScanFull(recovered=recovered, scan_batch=scan_batch):
                self.logger.warning(
                    'mark_stale_tasks_as_failed read a full scan batch of %s '
                    'candidates; the rest is recovered next pass',
                    scan_batch,
                )
                return Ok(recovered)
            case StaleRunningScanFailed(
                message=message, retryable=retryable, exception=exception,
            ):
                return Err(
                    DatabaseOperationFailed(
                        code=DatabaseErrorCode.CLEANUP_FAILED,
                        message=f'mark_stale_tasks_as_failed failed: {message}',
                        retryable=retryable,
                        cause=exception,
                    ),
                )
            case _ as unreachable:
                assert_never(unreachable)

    async def expire_pending_tasks(self) -> DatabaseResult[int]:
        """Expire PENDING tasks whose ``good_until`` deadline passed: one core
        pass.

        The core sends ``horsies_expire_pending_tasks`` in batches of 500
        rows, earliest deadline first. Each batch is one transaction that
        commits alone, and only when every row it reports moved: the row goes
        to history as EXPIRED with a ``TASK_EXPIRED`` result. No attempt row
        is written (the task never started). Batches repeat until one is
        short, at most 200 times; past that the rest expires on the next pass
        and a warning is logged. Returns the number of tasks expired.

        Failures, each ``CLEANUP_FAILED``; the batches before the failure
        committed:
        - a database failure, or a batch outside the function's contract;
          ``retryable`` is the core's classification of the cause;
        - the core of this process cannot run the pass (``CoreCallRefusal``);
          ``retryable`` follows ``core_error_retryable``.

        A cancel of the caller does not stop the pass: the core runs it to
        its end.
        """
        try:
            outcome = await self._core_handle.expire_pending_tasks_async()
        except CoreError as exc:
            refusal = call_refusal_or_raise(exc)
            return Err(
                DatabaseOperationFailed(
                    code=DatabaseErrorCode.CLEANUP_FAILED,
                    message=f'expire_pending_tasks failed: {refusal}',
                    retryable=core_error_retryable(refusal),
                    cause=refusal,
                ),
            )
        match outcome:
            case PendingExpiryDrained(expired=expired):
                return Ok(expired)
            case PendingExpiryBoundReached(expired=expired):
                self.logger.warning(
                    'expire_pending_tasks reached the per-pass batch cap after '
                    'expiring %s task(s); the remainder expires next interval',
                    expired,
                )
                return Ok(expired)
            case PendingExpiryFailed(
                message=message, retryable=retryable, exception=exception,
            ):
                return Err(
                    DatabaseOperationFailed(
                        code=DatabaseErrorCode.CLEANUP_FAILED,
                        message=f'expire_pending_tasks failed: {message}',
                        retryable=retryable,
                        cause=exception,
                    ),
                )
            case _ as unreachable:
                assert_never(unreachable)

    async def requeue_stale_claimed(
        self,
        stale_threshold_ms: int = 120_000,
    ) -> DatabaseResult[int]:
        """Requeue CLAIMED rows whose worker stopped beating: one core pass.

        The core sends ``horsies_requeue_stale_claims`` in batches of
        ``REQUEUE_STALE_CLAIMS_BATCH_SIZE``, each one statement that commits
        alone: a row with no claimer beat newer than the threshold, and
        claimed longer ago than the threshold, goes back to PENDING (a
        workflow task with no runnable node stays). Batches repeat until one
        is short, at most ``REQUEUE_STALE_CLAIMS_MAX_BATCHES_PER_PASS``
        times; past that the remainder waits for the next pass and a warning
        is logged. Returns the number of rows requeued.

        Failures, each ``CLEANUP_FAILED``:
        - a database failure: the batches before it committed, and the
          message counts their rows; ``retryable`` is the core's
          classification of the cause;
        - a threshold below 0 or above 2,147,483,647 ms: nothing ran; not
          retryable.

        - the core of this process cannot run the pass (``CoreCallRefusal``:
          it did not start, or has too many calls in flight); the
          ``cause`` is that error, and ``retryable`` follows
          ``core_error_retryable``.

        A cancel of the caller does not stop the pass: the core runs it to
        its end.
        """
        if not SIGNED_64_BIT_MIN <= stale_threshold_ms <= SIGNED_64_BIT_MAX:
            refusal = (
                f'the stale threshold {stale_threshold_ms} ms is not a 64-bit integer'
            )
            return Err(
                DatabaseOperationFailed(
                    code=DatabaseErrorCode.CLEANUP_FAILED,
                    message=(
                        f'requeue_stale_claimed failed after requeueing 0 task(s): '
                        f'{refusal}'
                    ),
                    retryable=False,
                    cause=OverflowError(refusal),
                ),
            )
        try:
            outcome = await self._core_handle.requeue_stale_claimed_async(
                stale_threshold_ms,
            )
        except CoreError as exc:
            refusal = call_refusal_or_raise(exc)
            return Err(
                DatabaseOperationFailed(
                    code=DatabaseErrorCode.CLEANUP_FAILED,
                    message=f'requeue_stale_claimed failed: {refusal}',
                    retryable=core_error_retryable(refusal),
                    cause=refusal,
                ),
            )
        match outcome:
            case StaleClaimsDrained(requeued=requeued):
                return Ok(requeued)
            case StaleClaimsBoundReached(requeued=requeued):
                self.logger.warning(
                    'requeue_stale_claimed reached the per-pass batch cap after '
                    'requeueing %s task(s); the remainder is requeued next pass',
                    requeued,
                )
                return Ok(requeued)
            case StaleClaimsRequeueFailed(
                requeued_before=requeued_before,
                message=message,
                retryable=retryable,
                exception=exception,
            ):
                return Err(
                    DatabaseOperationFailed(
                        code=DatabaseErrorCode.CLEANUP_FAILED,
                        message=(
                            f'requeue_stale_claimed failed after requeueing '
                            f'{requeued_before} task(s): {message}'
                        ),
                        retryable=retryable,
                        cause=exception,
                    ),
                )
            case _ as unreachable:
                assert_never(unreachable)

    async def audit_orphaned_workflow_tasks(
        self,
    ) -> DatabaseResult[OrphanTaskAuditReport]:
        """Scan and cancel one bounded page of orphan workflow tasks: one core
        call.

        The core runs ``horsies_cancel_orphaned_tasks`` with a page of 500
        rows and reads the page's cursor counts, in one transaction: the
        scanned PENDING and CLAIMED workflow tasks that no runnable node links
        move to history as CANCELLED. The report carries the cursor counts
        and the time of the call.

        Failures, each ``CLEANUP_FAILED``; nothing committed (after a lost
        ``COMMIT`` reply, the outcome is unknown):
        - another sweep holds the cursor: the page is refused at once; the
          ``cause`` is ``CoreServerError``, whose ``sqlstate`` is
          ``'55P03'``;
        - a database failure, or a page outside the function's contract;
          ``retryable`` is the core's classification of the cause;
        - the core of this process cannot run the page (``CoreCallRefusal``);
          ``retryable`` follows ``core_error_retryable``.

        A cancel of the caller does not stop the page: the core runs it to
        its end.
        """
        started = time.monotonic()
        try:
            outcome = await self._core_handle.audit_orphaned_workflow_tasks_async()
        except CoreError as exc:
            refusal = call_refusal_or_raise(exc)
            return Err(
                DatabaseOperationFailed(
                    code=DatabaseErrorCode.CLEANUP_FAILED,
                    message=f'audit_orphaned_workflow_tasks failed: {refusal}',
                    retryable=core_error_retryable(refusal),
                    cause=refusal,
                ),
            )
        match outcome:
            case OrphanPageAudited(
                rows_selected=rows_selected,
                candidates_returned=candidates_returned,
                cancelled=cancelled,
            ):
                return Ok(OrphanTaskAuditReport(
                    rows_selected=rows_selected,
                    candidates_returned=candidates_returned,
                    cancelled=cancelled,
                    duration_ms=int((time.monotonic() - started) * 1000),
                ))
            case (
                OrphanAuditLockBusy(
                    message=message, retryable=retryable, exception=exception,
                )
                | OrphanAuditFailed(
                    message=message, retryable=retryable, exception=exception,
                )
            ):
                return Err(
                    DatabaseOperationFailed(
                        code=DatabaseErrorCode.CLEANUP_FAILED,
                        message=f'audit_orphaned_workflow_tasks failed: {message}',
                        retryable=retryable,
                        cause=exception,
                    ),
                )
            case _ as unreachable:
                assert_never(unreachable)

    async def terminate_orphaned_workflow_tasks(self) -> DatabaseResult[int]:
        """Cancel one bounded page of orphan workflow tasks and return the
        number cancelled: one core call.

        The reaper of each worker runs the same page every
        ``RecoveryConfig.orphan_task_audit_interval_ms`` when
        ``RecoveryConfig.terminate_orphaned_workflow_tasks`` is on. This
        method runs one page on demand, also when that setting is off.

        The page is the one of ``audit_orphaned_workflow_tasks``: the core
        runs ``horsies_cancel_orphaned_tasks`` with a page of 500 rows, in one
        transaction, and the scanned PENDING and CLAIMED workflow tasks that
        no runnable node links move to history as CANCELLED.

        Failures, each ``CLEANUP_FAILED``; nothing committed (after a lost
        ``COMMIT`` reply, the outcome is unknown):
        - another sweep holds the cursor: the page is refused at once; the
          ``cause`` is ``CoreServerError``, whose ``sqlstate`` is
          ``'55P03'``;
        - a database failure, or a page outside the function's contract;
          ``retryable`` is the core's classification of the cause;
        - the core of this process cannot run the page (``CoreCallRefusal``);
          ``retryable`` follows ``core_error_retryable``.

        A cancel of the caller does not stop the page: the core runs it to
        its end.
        """
        try:
            outcome = await self._core_handle.audit_orphaned_workflow_tasks_async()
        except CoreError as exc:
            refusal = call_refusal_or_raise(exc)
            return Err(
                DatabaseOperationFailed(
                    code=DatabaseErrorCode.CLEANUP_FAILED,
                    message=f'terminate_orphaned_workflow_tasks failed: {refusal}',
                    retryable=core_error_retryable(refusal),
                    cause=refusal,
                ),
            )
        match outcome:
            case OrphanPageAudited(cancelled=cancelled):
                return Ok(cancelled)
            case (
                OrphanAuditLockBusy(
                    message=message, retryable=retryable, exception=exception,
                )
                | OrphanAuditFailed(
                    message=message, retryable=retryable, exception=exception,
                )
            ):
                return Err(
                    DatabaseOperationFailed(
                        code=DatabaseErrorCode.CLEANUP_FAILED,
                        message=f'terminate_orphaned_workflow_tasks failed: {message}',
                        retryable=retryable,
                        cause=exception,
                    ),
                )
            case _ as unreachable:
                assert_never(unreachable)

    # ----------------- Sync API Facades -----------------

    def enqueue(
        self,
        task_name: str,
        queue_name: str = 'default',
        *,
        task_id: UUID,
        send_kind: SendKind,
        input_json: str | None = None,
        priority: int = 100,
        sent_at: datetime,
        enqueued_at: Optional[datetime] = None,
        delay_seconds: Optional[int] = None,
        good_until: Optional[datetime] = None,
        task_options: Optional[str] = None,
        idempotency_key: SendKey | None = None,
        retention_class_key: RetentionClassKey | None = DEFAULT_RETENTION_CLASS_KEY,
        retain_rerun_input: Optional[bool] = None,
        trace: TraceArgument = NO_TRACE_CARRIER,
    ) -> Result[UUID, DatabaseEnqueueError | DatabaseSyncCallError]:
        """The blocking form of ``enqueue_async``: ``CoreHandle.enqueue`` on
        the calling thread, with the GIL released, and the outcomes of
        ``enqueue_async``.

        On a thread that runs an event loop it returns ``Err(ASYNC_CONTEXT)``
        and writes nothing. A call that does not end within the core's bound
        of a blocking call is ``ENQUEUE_FAILED`` with the
        ``CoreCallTimedOut`` (retryable): the row may or may not exist.
        Raises ``ForkedAfterCoreStart`` and ``CoreStopped``, as
        ``enqueue_async`` does.
        """
        if in_running_event_loop():
            return _async_context_err(
                'PostgresBroker.enqueue()', 'broker.enqueue_async(...)',
            )
        match _enqueue_request(
            task_id=task_id,
            task_name=task_name,
            queue_name=queue_name,
            priority=priority,
            input_json=input_json,
            sent_at=sent_at,
            enqueued_at=enqueued_at,
            delay_seconds=delay_seconds,
            good_until=good_until,
            task_options=task_options,
            retention_class_key=resolve_retention_class_key(retention_class_key),
            retain_rerun_input=retain_rerun_input,
            idempotency_key=idempotency_key,
            send_kind=send_kind,
            trace=trace,
        ):
            case Err() as refused:
                return refused
            case Ok(ok_value=request):
                pass
        try:
            outcome = self._core_handle.enqueue(request)
        except CoreError as exc:
            return _enqueue_core_error(task_name, call_refusal_or_raise(exc))
        return _enqueue_result(outcome)

    async def get_task_info_async(
        self,
        task_id: UUID,
        *,
        include_result: bool = False,
        include_failed_reason: bool = False,
        include_attempts: bool = False,
    ) -> DatabaseResult[TaskInfo[dict[str, Json]] | None]:
        """Fetch metadata for a task by ID, through ``CoreHandle.task_info_async``.

        The core installs the schema once per handle first (nothing with
        migrations off), then reads the live row, or the task's history
        record when the live row is gone; with ``include_attempts`` the
        attempts, newest first. A live task has no result, failed reason,
        error code or terminal time. Reads only; a cancel of the caller
        drops the read.

        Returns ``Ok(TaskInfo)``, or ``Ok(None)`` when neither the live
        table nor the history holds the task. ``result`` is a ``ResultSlot``
        of the stored envelope, read with the strict JSON reader; the typed
        decode is left to the caller (``Horsies.get_task_info_async``). Failures, see
        ``_task_info_result``.
        """
        try:
            outcome = await self._core_handle.task_info_async(
                task_id,
                include_result=include_result,
                include_failed_reason=include_failed_reason,
                include_attempts=include_attempts,
            )
        except CoreError as exc:
            return _task_info_core_error(task_id, call_refusal_or_raise(exc))
        return _task_info_result(outcome)

    def get_task_info(
        self,
        task_id: UUID,
        *,
        include_result: bool = False,
        include_failed_reason: bool = False,
        include_attempts: bool = False,
    ) -> DatabaseResult[TaskInfo[dict[str, Json]] | None]:
        """The blocking form of ``get_task_info_async``: ``CoreHandle.task_info``
        on the calling thread, with the GIL released.

        On a thread that runs an event loop it returns ``Err(ASYNC_CONTEXT)``
        and does no I/O. A call that does not end within the core's bound of
        a blocking call is ``TASK_INFO_QUERY_FAILED`` with the
        ``CoreCallTimedOut`` (retryable); nothing changed.
        """
        if in_running_event_loop():
            return _async_context_err(
                'PostgresBroker.get_task_info()',
                'broker.get_task_info_async(...)',
            )
        try:
            outcome = self._core_handle.task_info(
                task_id,
                include_result=include_result,
                include_failed_reason=include_failed_reason,
                include_attempts=include_attempts,
            )
        except CoreError as exc:
            return _task_info_core_error(task_id, call_refusal_or_raise(exc))
        return _task_info_result(outcome)

    def close(self) -> DatabaseResult[None]:
        """The blocking form of ``close_async``: the core handle's close
        (``CoreHandle.close``) on the calling thread, with the GIL released.

        The core handle's writes in flight end within the core's close
        bound; a handle that never connected closes without starting the
        core. A raised signal handler (Ctrl+C) leaves the close; the core's
        close runs on to its end.

        Returns ``Ok(None)``, or ``CLOSE_FAILED`` with the ``CoreCallRefusal``
        when the core of this process cannot run the close, or the close did
        not end within the core's bound. On a thread that runs an event loop
        it returns ``Err(ASYNC_CONTEXT)`` and closes nothing; use ``await
        close_async()`` there.

        Raises ``ForkedAfterCoreStart`` and ``CoreStopped`` from the core
        handle's close.
        """
        if in_running_event_loop():
            return _async_context_err(
                'PostgresBroker.close()', 'broker.close_async()',
            )
        try:
            _ = self._core_handle.close()
        except CoreError as exc:
            return _close_answer(call_refusal_or_raise(exc))
        return _close_answer(None)


class MonitoringCommandBroker(PostgresBroker):
    """The broker of the ``web`` and ``metrics`` commands
    (``Horsies._use_monitoring_connections``): a ``PostgresBroker`` whose core
    handle has the pools of the ``MONITORING`` profile. A database URL with
    no ``target_session_attrs`` connects to the first host that answers, a
    read replica included; its listener reconnects only on a standby."""

    _CORE_POOL_PROFILE: ClassVar[CorePoolProfile] = 'MONITORING'
