"""The steps of a send in the caller's transaction, and of the read of a
command's answer, after the task function built the send's payload.

A send, in order:

1. the app database of `AppTransaction.database`
   (`TaskSendInAppDatabaseNotDeclared`);
2. the checks of the caller's connection (`TaskSendInTransactionNotUsable`);
3. the core's check of the send and the installation id on the app's handle
   (`TaskSendValidationFailed`, `TaskSendInHandleConnectFailed`);
4. one statement on the caller's connection: its row is `Queued` or the
   statement's refusal; a driver error is classified by its SQLSTATE;
5. after a statement that found another installation id (it wrote
   nothing), the recheck of the handle's own id
   (`CoreHandle.recheck_send_in`): when the handle's database holds the
   found id (an installation reset after the handle read its id), the same
   send runs once more on that id, and its answer is final;
6. after a statement that the line refused as not yet advanced (it wrote
   nothing), the read of the failure record of the advance
   (`CoreHandle.send_in_line_record`): a migration of the advance that failed
   for good gives `TaskSendInReleaseLineMigrationFailed`; any other answer
   keeps `TaskSendInReleaseLineNotYetAdvanced`. This read comes before the
   error returns.

Nothing here commits, rolls back, or changes a setting of the caller's
transaction. No step resends except step 5, once.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final, assert_never
from uuid import UUID

from horsies._catalog.send_in import (
    CallerTransactionAfter,
    SendInRetry,
    TransactionNotUsableReason,
)
from horsies._catalog.task_send_errors import TaskSendPayload, TaskSendValidationFailed
from horsies._core import (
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
    CoreCallTimedOut,
    DeclaredAppDatabase,
    EnqueueRequest,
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
    SendInQueued,
    SendInRefusalStands,
    SendInRowRefused,
    SendInSchemaMissing,
    RuntimeStartFailed,
    SendInStatementFailed,
    TooManyPendingCalls,
    decode_send_in,
)
from horsies.core.brokers.result_types import (
    DatabaseEnqueueFailed,
    DatabaseInvalidInput,
    DatabaseInvalidTaskOptions,
)
from horsies.core.brokers.postgres import (
    CommandResultAnswer,
    PostgresBroker,
    SendInFailureRecord,
    SendInLineRecordAnswer,
    SendInPrepareAnswer,
    SendInRecheckAnswer,
    send_in_request,
)
from horsies.core.send_in.connection import (
    StatementDriverFailed,
    StatementRow,
    StatementRowCount,
    async_reason,
    blocking_reason,
    run_async,
    run_blocking,
)
from horsies.core.send_in.types import (
    AppTransaction,
    FoundInstallation,
    AsyncCallerConnection,
    BlockingCallerConnection,
    CommandAnswerUnreadable,
    CommandApplied,
    CommandId,
    CommandNotRecorded,
    CommandPending,
    CommandReadError,
    CommandReadFailed,
    CommandReadHandleConnectFailed,
    CommandRefused,
    CommandResult,
    ConnectionLostSqlState,
    DriverSqlState,
    FenceAnswered,
    InstallationNotRecorded,
    InstallationRecorded,
    MalformedSqlState,
    MissingFunction,
    NoSqlState,
    Queued,
    ServerSqlState,
    TaskEnqueued,
    TaskKeyConflict,
    TaskKeyReplayed,
    TaskRetentionClassNotRegistered,
    TaskSendApplied,
    TaskSendInAppDatabaseNotDeclared,
    TaskSendInError,
    TaskSendInHandleConnectFailed,
    TaskSendInHorsiesSchemaMissing,
    TaskSendInRefused,
    TaskSendInReleaseLineMigrationFailed,
    TaskSendInReleaseLineNewer,
    TaskSendInReleaseLineSuperseded,
    TaskSendInReleaseLineNotRead,
    TaskSendInReleaseLineNotYetAdvanced,
    TaskSendInRowRefused,
    TaskSendInStatementError,
    TaskSendInStatementFailed,
    TaskSendInTransactionNotUsable,
    TaskSendInTransactionOnOtherDatabase,
    TaskSendRefused,
)
from horsies.core.models.key_horizon import SendKey
from horsies.core.telemetry.send_telemetry import TraceArgument
from horsies.core.types.core_failure import CoreCallRefusal, core_error_retryable
from horsies.core.types.result import Err, Ok, Result

if TYPE_CHECKING:
    from horsies.core.task_decorator import TaskHandle


@dataclass(frozen=True, slots=True)
class TaskSendAnswers[T, C]:
    '''The answers of a task send: `handle_of` builds the handle of a task
    of the sent task function.'''

    handle_of: Callable[[UUID], TaskHandle[T, C]]

    def read_blocking(
        self, broker: PostgresBroker, command_id: UUID,
    ) -> Result[CommandResult[TaskSendApplied[T, C], TaskSendRefused], CommandReadError]:
        '''The answer of the task send `command_id`: one read on the app's
        handle, of the task-send record. The caller checked that no event loop
        runs on this thread.'''
        return self.result_of(command_id, broker.task_send_command_result(command_id))

    async def read_async(
        self, broker: PostgresBroker, command_id: UUID,
    ) -> Result[CommandResult[TaskSendApplied[T, C], TaskSendRefused], CommandReadError]:
        '''`read_blocking` on the event loop.'''
        return self.result_of(command_id, await broker.task_send_command_result_async(command_id))

    def result_of(
        self, command_id: UUID, recorded: CommandResultAnswer,
    ) -> Result[CommandResult[TaskSendApplied[T, C], TaskSendRefused], CommandReadError]:
        '''The answer of the task send `command_id` from `recorded`, the record
        of `PostgresBroker.task_send_command_result`. Pure.'''
        match recorded:
            case CommandEnqueuedRecord(task_id=task_id):
                return Ok(CommandApplied(self.enqueued(task_id)))
            case CommandKeyReplayedRecord(task_id=task_id):
                return Ok(CommandApplied(self.key_replayed(task_id)))
            case CommandKeyConflictRecord(holder_task_id=holder):
                return Ok(CommandRefused(self.key_conflict(holder)))
            case CommandClassNotRegisteredRecord(class_key=class_key):
                return Ok(CommandRefused(self.class_not_registered(class_key)))
            case (
                CommandPendingRecord()
                | CommandNotRecordedRecord()
                | CommandReadHandleFailedRecord()
                | CommandReadFailedRecord()
                | CommandAnswerUnreadableRecord()
            ):
                return read_outcome_of(command_id, recorded)
            case TooManyPendingCalls() | CoreCallTimedOut() | RuntimeStartFailed():
                return read_outcome_of(command_id, recorded)
            case _ as unreachable:
                assert_never(unreachable)

    def enqueued(self, task_id: UUID) -> TaskSendApplied[T, C]:
        return TaskEnqueued(self.handle_of(task_id))

    def key_replayed(self, task_id: UUID) -> TaskSendApplied[T, C]:
        return TaskKeyReplayed(self.handle_of(task_id))

    def key_conflict(self, holder_task_id: UUID) -> TaskSendRefused:
        return TaskKeyConflict(holder_task_id=holder_task_id)

    def class_not_registered(self, class_key: str) -> TaskSendRefused:
        return TaskRetentionClassNotRegistered(class_key=class_key)


type TaskSendCommandId[T, C] = CommandId[TaskSendApplied[T, C], TaskSendRefused]
type TaskSendQueued[T, C] = Queued[TaskSendApplied[T, C], TaskSendRefused]


@dataclass(frozen=True, slots=True)
class SendInPayload:
    '''One checked send: the task id (the command id, a UUIDv7), the payload
    of the send, its key, and the trace that the task stores.'''

    task_id: UUID
    payload: TaskSendPayload
    idempotency_key: SendKey | None
    trace: TraceArgument


def retry_of(retryable: bool) -> SendInRetry:
    '''The retry rule of a cause that may clear or not. Pure.'''
    match retryable:
        case True:
            return SendInRetry.WHEN_CAUSE_CLEARS
        case False:
            return SendInRetry.NEVER


def _not_declared(record: AppDatabaseNotDeclaredRecord) -> TaskSendInAppDatabaseNotDeclared:
    '''The error of an app database name that the app does not declare. Pure.'''
    return TaskSendInAppDatabaseNotDeclared(
        database=record.database,
        declared=tuple(record.declared),
        message=(
            f"the app declares no app database {record.database!r}; it declares "
            f"{list(record.declared)}. Add it to AppConfig.app_databases."
        ),
    )


def _not_usable(database: str, reason: TransactionNotUsableReason) -> TaskSendInTransactionNotUsable:
    '''The error of a connection that cannot hold the statement. Pure.'''
    return TaskSendInTransactionNotUsable(
        database=database,
        reason=reason,
        message=(
            f"the connection of app database {database!r} cannot hold the send: "
            f"{reason.value}. Pass a connection with an open transaction, "
            f"outside autocommit."
        ),
    )


def _payload_request(
    database: DeclaredAppDatabase | AppDatabaseNotDeclaredRecord,
    send: SendInPayload,
) -> Result[
    tuple[DeclaredAppDatabase, EnqueueRequest],
    TaskSendInAppDatabaseNotDeclared | TaskSendValidationFailed,
]:
    """The declared app database and the core's request of `send`. Pure."""
    match database:
        case AppDatabaseNotDeclaredRecord() as record:
            return Err(_not_declared(record))
        case DeclaredAppDatabase():
            pass
        case _ as unreachable:
            assert_never(unreachable)
    payload = send.payload
    match send_in_request(
        payload.task_name,
        payload.queue,
        task_id=send.task_id,
        input_json=payload.input_json,
        priority=payload.priority,
        sent_at=payload.sent_at,
        delay_seconds=payload.enqueue_delay_seconds,
        good_until=payload.good_until,
        task_options=payload.task_options,
        retention_class_key=payload.retention_class_key,
        idempotency_key=send.idempotency_key,
        trace=send.trace,
    ):
        case Err(err_value=DatabaseInvalidInput(message=message, cause=cause)):
            return Err(TaskSendValidationFailed(message=message, cause=cause))
        case Ok(ok_value=request):
            return Ok((database, request))


def _prepared(
    answer: SendInPrepareAnswer,
) -> Result[SendInPrepared, TaskSendValidationFailed | TaskSendInHandleConnectFailed]:
    '''The statement of a prepared send, or the error of its preparation.
    Pure.'''
    match answer:
        case SendInPrepared():
            return Ok(answer)
        case (
            DatabaseInvalidInput(message=message, cause=cause)
            | DatabaseInvalidTaskOptions(message=message, cause=cause)
            | DatabaseEnqueueFailed(message=message, cause=cause)
        ):
            return Err(TaskSendValidationFailed(message=message, cause=cause))
        case SendInHandleFailed(message=message, retry=retry):
            return Err(TaskSendInHandleConnectFailed(message=message, retry=SendInRetry(retry)))
        case _:
            return Err(_call_refused(answer))


def _call_refused(refusal: CoreCallRefusal) -> TaskSendInHandleConnectFailed:
    '''The error of a core call that this process could not run. Pure.'''
    return TaskSendInHandleConnectFailed(
        message=f"the core of this process could not run the send: {refusal}",
        retry=retry_of(core_error_retryable(refusal)),
    )


def _facts(record: SendInFailureRecord) -> tuple[CallerTransactionAfter, SendInRetry]:
    """The state of the caller's transaction and the retry rule that the core
    decided for `record`. Pure."""
    return CallerTransactionAfter(record.transaction_after), SendInRetry(record.retry)


def _line_error(
    record: (
        SendInLineNewer
        | SendInLineSuperseded
        | SendInLineNotYetAdvanced
        | SendInLineMigrationFailed
    ),
) -> (
    TaskSendInReleaseLineNewer
    | TaskSendInReleaseLineSuperseded
    | TaskSendInReleaseLineNotYetAdvanced
    | TaskSendInReleaseLineMigrationFailed
):
    '''The error of a release line answer. Pure.'''
    after, retry = _facts(record)
    match record:
        case SendInLineNotYetAdvanced():
            return TaskSendInReleaseLineNotYetAdvanced(
                stored=record.stored,
                own_line=record.own_line,
                message=record.message,
                transaction_after=after,
                retry=retry,
            )
        case SendInLineMigrationFailed():
            return TaskSendInReleaseLineMigrationFailed(
                from_line=record.from_line,
                to_line=record.to_line,
                own_line=record.own_line,
                version=record.version,
                sqlstate=record.sqlstate,
                failure=record.failure,
                failed_at=record.failed_at,
                message=record.message,
                transaction_after=after,
                retry=retry,
            )
        case SendInLineNewer():
            return TaskSendInReleaseLineNewer(
                stored=record.stored,
                own_line=record.own_line,
                seen=line_seen(record.missing_function_sql_state),
                message=record.message,
                transaction_after=after,
                retry=retry,
            )
        case SendInLineSuperseded():
            return TaskSendInReleaseLineSuperseded(
                own_line=record.own_line,
                to_line=record.to_line,
                seen=line_seen(record.missing_function_sql_state),
                message=record.message,
                transaction_after=after,
                retry=retry,
            )
        case _ as unreachable:
            assert_never(unreachable)


def line_seen(missing_function_sql_state: str | None) -> FenceAnswered | MissingFunction:
    '''How the send learned of the advance: the write fence (no SQLSTATE), or
    a missing function or table and a read of the stored line. Pure.'''
    match missing_function_sql_state:
        case None:
            return FenceAnswered()
        case str() as sql_state:
            return MissingFunction(sql_state=sql_state)


def statement_error[T, C](
    record: SendInFailureRecord,
    driver: StatementDriverFailed | None,
    answers: TaskSendAnswers[T, C],
) -> TaskSendInStatementError[T, C]:
    """The error of the core's record of a send after its statement.
    `driver` is the driver's failure when the statement failed, `None` when
    the row answered; `answers` types the command id of a refusal, which the
    core's record carries. Pure.

    Raises AssertionError: a `SendInStatementFailed` with no driver failure
    (a defect: only a driver failure gives it)."""
    after, retry = _facts(record)
    match record:
        case SendInKeyConflict(command_id=command_id, holder_task_id=holder):
            return TaskSendInRefused(
                command_id=CommandId(command_id, answers),
                refusal=TaskKeyConflict(holder_task_id=holder),
                message=record.message,
                transaction_after=after,
                retry=retry,
            )
        case SendInClassNotRegistered(command_id=command_id, class_key=class_key):
            return TaskSendInRefused(
                command_id=CommandId(command_id, answers),
                refusal=TaskRetentionClassNotRegistered(class_key=class_key),
                message=record.message,
                transaction_after=after,
                retry=retry,
            )
        case (
            SendInLineNewer()
            | SendInLineSuperseded()
            | SendInLineNotYetAdvanced()
            | SendInLineMigrationFailed()
        ):
            return _line_error(record)
        case SendInOtherInstallation(database=database, expected=expected, found=found):
            return TaskSendInTransactionOnOtherDatabase(
                database=database,
                expected=expected,
                found=(
                    InstallationNotRecorded()
                    if found is None
                    else InstallationRecorded(installation_id=found)
                ),
                message=record.message,
                transaction_after=after,
                retry=retry,
            )
        case SendInSchemaMissing(database=database, sql_state=sql_state):
            return TaskSendInHorsiesSchemaMissing(
                database=database,
                sql_state=sql_state,
                message=record.message,
                transaction_after=after,
                retry=retry,
            )
        case SendInLineNotRead(database=database, sql_state=sql_state, message=message):
            return TaskSendInReleaseLineNotRead(
                database=database,
                sql_state=sql_state,
                message=message,
                transaction_after=after,
                retry=retry,
            )
        case SendInStatementFailed(database=database, sql_state_kind=kind):
            assert driver is not None, "only a driver failure gives SendInStatementFailed"
            return TaskSendInStatementFailed(
                database=database,
                sql_state=classified_sql_state(kind, driver.sql_state),
                driver_error=driver.error,
                message=_statement_failed_message(database, driver),
                transaction_after=after,
                retry=retry,
            )
        case SendInRowRefused(database=database, detail=detail):
            return TaskSendInRowRefused(
                database=database,
                detail=detail,
                message=record.message,
                transaction_after=after,
                retry=retry,
            )
        case _ as unreachable:
            assert_never(unreachable)


def _statement_failed_message(database: str, driver: StatementDriverFailed) -> str:
    '''The text of a statement that the caller's driver failed: the core's
    form with the driver's own text. Pure.'''
    return f"the send statement failed on app database {database}: {driver.error}"


def classified_sql_state(kind: str, code: str | None) -> DriverSqlState:
    '''The SQLSTATE of a driver failure as the core classified it. Pure.

    Raises AssertionError: a kind that does not fit `code` (a defect).'''
    match (kind, code):
        case ("DATABASE", str() as text):
            return ServerSqlState(code=text)
        case ("DATABASE_CODE_MALFORMED", str() as text):
            return MalformedSqlState(text=text)
        case ("CONNECTION_LOST", None):
            return ConnectionLostSqlState()
        case ("NOT_A_DATABASE_ERROR", None):
            return NoSqlState()
        case _:
            raise AssertionError(f"the core classified the SQLSTATE {code!r} as {kind}")


def _row_count_refused(database: str, count: int) -> TaskSendInRowRefused:
    '''The error of a statement that gave `count` rows, not one: the reader
    of the rows or the statement is defective. Pure.'''
    detail = f"the statement gave {count} rows; it gives one"
    return TaskSendInRowRefused(
        database=database,
        detail=detail,
        message=(
            f"the send statement on app database {database} returned a row it does "
            f"not define: {detail}"
        ),
        transaction_after=CallerTransactionAfter.MAY_HAVE_WRITTEN,
        retry=SendInRetry.NEVER,
    )


def _row_answer[T, C](
    decoded: SendInQueued | SendInFailureRecord | TaskSendInRowRefused,
    answers: TaskSendAnswers[T, C],
) -> Result[TaskSendQueued[T, C], TaskSendInStatementError[T, C]]:
    """The answer of the statement's decoded row. Pure."""
    match decoded:
        case SendInQueued(command_id=command_id):
            return Ok(Queued(CommandId(command_id, answers)))
        case TaskSendInRowRefused():
            return Err(decoded)
        case refused:
            return Err(statement_error(refused, None, answers))


def send_in_blocking[T, C](
    broker: PostgresBroker,
    transaction: AppTransaction[BlockingCallerConnection],
    send: SendInPayload,
    answers: TaskSendAnswers[T, C],
) -> Result[TaskSendQueued[T, C], TaskSendInError[T, C]]:
    """The steps of one blocking send in the caller's transaction. The caller
    checked that no event loop runs on this thread."""
    match _payload_request(broker.app_database(transaction.database), send):
        case Err() as refused:
            return refused
        case Ok(ok_value=(database, request)):
            pass
    match blocking_reason(transaction.connection):
        case None:
            pass
        case TransactionNotUsableReason() as reason:
            return Err(_not_usable(transaction.database, reason))
    match _prepared(broker.prepare_send_in(request)):
        case Err() as refused:
            return refused
        case Ok(ok_value=prepared):
            pass
    first = _statement_blocking(broker, transaction.connection, prepared, database, answers)
    match first:
        case Err(err_value=TaskSendInTransactionOnOtherDatabase(found=found) as other_database):
            pass
        case _:
            return first
    match _rechecked(broker.recheck_send_in(prepared, _found_id(found)), other_database):
        case SendInPrepared() as again:
            return _statement_blocking(broker, transaction.connection, again, database, answers)
        case final:
            return Err(final)


async def send_in_async[T, C](
    broker: PostgresBroker,
    transaction: AppTransaction[AsyncCallerConnection],
    send: SendInPayload,
    answers: TaskSendAnswers[T, C],
) -> Result[TaskSendQueued[T, C], TaskSendInError[T, C]]:
    """The steps of one async send in the caller's transaction."""
    match _payload_request(broker.app_database(transaction.database), send):
        case Err() as refused:
            return refused
        case Ok(ok_value=(database, request)):
            pass
    match await async_reason(transaction.connection):
        case None:
            pass
        case TransactionNotUsableReason() as reason:
            return Err(_not_usable(transaction.database, reason))
    match _prepared(await broker.prepare_send_in_async(request)):
        case Err() as refused:
            return refused
        case Ok(ok_value=prepared):
            pass
    first = await _statement_async(broker, transaction.connection, prepared, database, answers)
    match first:
        case Err(err_value=TaskSendInTransactionOnOtherDatabase(found=found) as other_database):
            pass
        case _:
            return first
    match _rechecked(
        await broker.recheck_send_in_async(prepared, _found_id(found)), other_database,
    ):
        case SendInPrepared() as again:
            return await _statement_async(
                broker, transaction.connection, again, database, answers,
            )
        case final:
            return Err(final)


def _statement_blocking[T, C](
    broker: PostgresBroker,
    connection: BlockingCallerConnection,
    prepared: SendInPrepared,
    database: DeclaredAppDatabase,
    answers: TaskSendAnswers[T, C],
) -> Result[
    TaskSendQueued[T, C],
    TaskSendInStatementError[T, C] | TaskSendInHandleConnectFailed,
]:
    """Run the statement of `prepared` on `connection` and give its answer:
    the row's, or the core's classification of the driver's failure. A line
    refused as not yet advanced reads the failure record of the advance
    first."""
    answer = run_blocking(connection, prepared.statement)
    match answer:
        case StatementDriverFailed(sql_state=sql_state, connection_lost=connection_lost):
            failure = broker.send_in_failure(
                database, sql_state, connection_lost=connection_lost,
            )
            match failure:
                case SendInLineNotYetAdvanced():
                    return Err(
                        _line_recorded(broker.send_in_line_record(failure), answers),
                    )
                case _:
                    return Err(_failure_error(failure, answer, database, answers))
        case _:
            decoded = _decoded(prepared, answer, database)
            match decoded:
                case SendInLineNotYetAdvanced():
                    return Err(
                        _line_recorded(broker.send_in_line_record(decoded), answers),
                    )
                case _:
                    return _row_answer(decoded, answers)


async def _statement_async[T, C](
    broker: PostgresBroker,
    connection: AsyncCallerConnection,
    prepared: SendInPrepared,
    database: DeclaredAppDatabase,
    answers: TaskSendAnswers[T, C],
) -> Result[
    TaskSendQueued[T, C],
    TaskSendInStatementError[T, C] | TaskSendInHandleConnectFailed,
]:
    '''`_statement_blocking` on the event loop.'''
    answer = await run_async(connection, prepared.statement)
    match answer:
        case StatementDriverFailed(sql_state=sql_state, connection_lost=connection_lost):
            failure = await broker.send_in_failure_async(
                database, sql_state, connection_lost=connection_lost,
            )
            match failure:
                case SendInLineNotYetAdvanced():
                    return Err(
                        _line_recorded(
                            await broker.send_in_line_record_async(failure), answers,
                        ),
                    )
                case _:
                    return Err(_failure_error(failure, answer, database, answers))
        case _:
            decoded = _decoded(prepared, answer, database)
            match decoded:
                case SendInLineNotYetAdvanced():
                    return Err(
                        _line_recorded(
                            await broker.send_in_line_record_async(decoded), answers,
                        ),
                    )
                case _:
                    return _row_answer(decoded, answers)


def _line_recorded[T, C](
    answer: SendInLineRecordAnswer,
    answers: TaskSendAnswers[T, C],
) -> TaskSendInStatementError[T, C] | TaskSendInHandleConnectFailed:
    '''The error after the read of the failure record of an advance: the
    refusal as not yet advanced standing, the failed migration, or the
    refusal of the core call. A refused call follows a statement that wrote
    nothing. Pure.'''
    match answer:
        case SendInLineNotYetAdvanced() | SendInLineMigrationFailed():
            return statement_error(answer, None, answers)
        case _:
            return _call_refused(answer)


def _found_id(found: FoundInstallation) -> UUID | None:
    """The installation id that a statement found, as the core's recheck
    takes it: `None` when the database holds no installation row. Pure."""
    match found:
        case InstallationRecorded(installation_id=installation_id):
            return installation_id
        case InstallationNotRecorded():
            return None


def _rechecked(
    answer: SendInRecheckAnswer,
    refused: TaskSendInTransactionOnOtherDatabase,
) -> SendInPrepared | TaskSendInTransactionOnOtherDatabase | TaskSendInHandleConnectFailed:
    """After `refused`, the recheck `answer` of the handle's installation id:
    the same send on the id that the handle keeps now (run it once more), the
    refusal standing, or the failure of the handle. A failed recheck follows
    a statement that wrote nothing. Pure."""
    match answer:
        case SendInPrepared():
            return answer
        case SendInRefusalStands():
            return refused
        case SendInHandleFailed(message=message, retry=retry):
            return TaskSendInHandleConnectFailed(message=message, retry=SendInRetry(retry))
        case _:
            return _call_refused(answer)


def _decoded(
    prepared: SendInPrepared,
    answer: StatementRow | StatementRowCount,
    database: DeclaredAppDatabase,
) -> SendInQueued | SendInFailureRecord | TaskSendInRowRefused:
    '''The decode of a statement that gave rows. Pure. A row whose values do
    not fit the columns raises `CoreDefect`.'''
    match answer:
        case StatementRow():
            return decode_send_in(prepared, answer.values, database)
        case StatementRowCount(count=count):
            return _row_count_refused(database.name, count)
        case _ as unreachable:
            assert_never(unreachable)


def _failure_error[T, C](
    failure: SendInFailureRecord | CoreCallRefusal,
    driver: StatementDriverFailed,
    database: DeclaredAppDatabase,
    answers: TaskSendAnswers[T, C],
) -> TaskSendInStatementError[T, C]:
    """The error of a failed statement: the core's classification. When the
    core of this process could not run the classification, the driver's
    failure with the retry rule of the driver: a missing function is then
    not told apart from an advanced line. Pure."""
    match failure:
        case (
            SendInKeyConflict()
            | SendInClassNotRegistered()
            | SendInLineNewer()
            | SendInLineSuperseded()
            | SendInLineNotYetAdvanced()
            | SendInLineMigrationFailed()
            | SendInOtherInstallation()
            | SendInSchemaMissing()
            | SendInLineNotRead()
            | SendInStatementFailed()
            | SendInRowRefused()
        ):
            return statement_error(failure, driver, answers)
        case _:
            return TaskSendInStatementFailed(
                database=database.name,
                sql_state=unclassified_sql_state(driver.sql_state, driver.connection_lost),
                driver_error=driver.error,
                message=_statement_failed_message(database.name, driver),
                transaction_after=CallerTransactionAfter.ABORTED,
                retry=SendInRetry.DRIVER_RULE,
            )


def unclassified_sql_state(code: str | None, connection_lost: bool) -> DriverSqlState:
    '''The SQLSTATE of a driver failure that the core did not classify: a
    code of five ASCII digits or uppercase letters, another text, or none
    (with a lost connection, or not). Pure.'''
    match code:
        case None:
            return no_sql_state(connection_lost)
        case str() as text if len(text) == SQL_STATE_LENGTH and all(
            character.isdigit() or character.isupper() for character in text
        ) and text.isascii():
            return ServerSqlState(code=text)
        case str() as text:
            return MalformedSqlState(text=text)


def no_sql_state(connection_lost: bool) -> ConnectionLostSqlState | NoSqlState:
    '''The SQLSTATE class of a driver failure with no code. Pure.'''
    match connection_lost:
        case True:
            return ConnectionLostSqlState()
        case False:
            return NoSqlState()


type CommandReadOutcome = (
    CommandPendingRecord
    | CommandNotRecordedRecord
    | CommandReadHandleFailedRecord
    | CommandReadFailedRecord
    | CommandAnswerUnreadableRecord
    | CoreCallRefusal
)
"""What the read of a command's answer gives besides an answer: the states
of the command, a read error, or the refusal of the core call. The same for
every command kind."""


def read_outcome_of[A, R](
    command_id: UUID,
    outcome: CommandReadOutcome,
) -> Result[CommandResult[A, R], CommandReadError]:
    '''The result of a read that gave no answer of the command's kind. Pure.'''
    match outcome:
        case CommandPendingRecord():
            return Ok(CommandPending())
        case CommandNotRecordedRecord():
            return Ok(CommandNotRecorded())
        case CommandReadHandleFailedRecord(message=message, retry=retry):
            return Err(CommandReadHandleConnectFailed(message=message, retry=SendInRetry(retry)))
        case CommandReadFailedRecord(message=message, retry=retry):
            return Err(CommandReadFailed(message=message, retry=SendInRetry(retry)))
        case CommandAnswerUnreadableRecord(detail=detail, message=message):
            return Err(CommandAnswerUnreadable(
                command_id=command_id, detail=detail, message=message,
            ))
        case TooManyPendingCalls() | CoreCallTimedOut() | RuntimeStartFailed():
            return Err(CommandReadHandleConnectFailed(
                message=f"the core of this process could not run the read: {outcome}",
                retry=retry_of(core_error_retryable(outcome)),
            ))
        case _ as unreachable:
            assert_never(unreachable)


SQL_STATE_LENGTH: Final = 5
"""The length of a SQLSTATE."""


__all__ = [
    "SendInPayload",
    "TaskSendAnswers",
    "TaskSendCommandId",
    "TaskSendQueued",
    "CommandReadOutcome",
    "SQL_STATE_LENGTH",
    "classified_sql_state",
    "line_seen",
    "read_outcome_of",
    "retry_of",
    "send_in_async",
    "send_in_blocking",
    "statement_error",
    "unclassified_sql_state",
]
