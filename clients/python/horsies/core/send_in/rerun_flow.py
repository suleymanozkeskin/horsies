"""The steps of a rerun in the caller's transaction, and the answer of a rerun
command.

A rerun, in order:

1. the app database of `AppTransaction.database`
   (`RerunInAppDatabaseNotDeclared`);
2. the checks of the caller's connection (`RerunInTransactionNotUsable`);
3. the command id mint and the installation id on the app's handle
   (`RerunInValidationFailed`, `RerunInHandleConnectFailed`);
4. the first statement on the caller's connection: it reads the source;
5. the core's decision on its row (`decide_rerun_in`): the second statement,
   or the error that ends the rerun;
6. the second statement on the caller's connection: the new task, or the
   recorded refusal of the source. Its row is `Queued` or the refusal. A
   driver error of either statement is classified by its SQLSTATE;
7. after a statement that the line refused as not yet advanced (it wrote
   nothing), the read of the failure record of the advance
   (`CoreHandle.rerun_in_line_record`): a migration of the advance that
   failed for good gives `RerunInReleaseLineMigrationFailed`; any other
   answer keeps `RerunInReleaseLineNotYetAdvanced`. This read comes before
   the error returns.

Nothing here commits, rolls back, or changes a setting of the caller's
transaction. No step reruns.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import assert_never
from uuid import UUID

from horsies._catalog.history import TaskAbsenceReason
from horsies._catalog.send_in import (
    CallerTransactionAfter,
    ClientFamily,
    InputDisposition,
    SendInRetry,
    TransactionNotUsableReason,
)
from horsies._core import (
    AppDatabaseNotDeclaredRecord,
    CommandAnswerUnreadableRecord,
    CommandNotRecordedRecord,
    CommandPendingRecord,
    CommandReadFailedRecord,
    CommandReadHandleFailedRecord,
    CoreCallTimedOut,
    DeclaredAppDatabase,
    RerunClassNotRegisteredRecord,
    RerunCommandEnqueuedRecord,
    RerunCommandKeyReplayedRecord,
    RerunCommandRecord,
    RerunInClientFamilyMismatchRecord,
    RerunInIdempotencyKeyRefusedRecord,
    RerunInLineMigrationFailed,
    RerunInReadPrepared,
    RerunInRefusedRecord,
    RerunInRetryCodeNotDeclaredRecord,
    RerunInTaskNotRegisteredRecord,
    RerunInUnknownStoredFamilyRecord,
    RerunInValidationFailedRecord,
    RerunInWritePrepared,
    RerunInputCorruptRecord,
    RerunInputUnavailableRecord,
    RerunKeyConflictRecord,
    RerunNotEligibleRecord,
    RerunPolicyRecord,
    RerunSourceAbsentRecord,
    RerunSourceCorruptRecord,
    RerunSourceLiveRecord,
    RuntimeStartFailed,
    SendInHandleFailed,
    SendInLineNewer,
    SendInLineNotRead,
    SendInLineNotYetAdvanced,
    SendInLineSuperseded,
    SendInOtherInstallation,
    SendInQueued,
    SendInRowRefused,
    SendInSchemaMissing,
    SendInStatementFailed,
    TooManyPendingCalls,
    decide_rerun_in,
    decode_rerun_in,
)
from horsies.core.brokers.postgres import (
    RerunCommandResultAnswer,
    PostgresBroker,
    RerunInFailureRecord,
    RerunInLineRecordAnswer,
    RerunInPrepareAnswer,
    RerunRefusalRecord,
)
from horsies.core.history.rerun.operations import (
    NotEligibleReason,
    RerunCommand,
    RerunEnqueuePolicy,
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
from horsies.core.send_in.flow import (
    classified_sql_state,
    line_seen,
    read_outcome_of,
    retry_of,
    unclassified_sql_state,
)
from horsies.core.send_in.rerun_types import (
    FamilyNotRecorded,
    FamilyRecorded,
    RecordedFamily,
    RerunApplied,
    RerunEnqueued,
    RerunInAppDatabaseNotDeclared,
    RerunInClientFamilyMismatch,
    RerunInError,
    RerunInHandleConnectFailed,
    RerunInHorsiesSchemaMissing,
    RerunInIdempotencyKeyRefused,
    RerunInReleaseLineMigrationFailed,
    RerunInReleaseLineNewer,
    RerunInReleaseLineSuperseded,
    RerunInReleaseLineNotRead,
    RerunInReleaseLineNotYetAdvanced,
    RerunInRefused,
    RerunInRetryCodeNotDeclared,
    RerunInRowRefused,
    RerunInStatementError,
    RerunInStatementFailed,
    RerunInTaskNotRegistered,
    RerunInTransactionNotUsable,
    RerunInTransactionOnOtherDatabase,
    RerunInUnknownStoredFamily,
    RerunInValidationFailed,
    RerunInputCorrupt,
    RerunInputUnavailable,
    RerunKeyConflict,
    RerunKeyReplayed,
    RerunNotEligible,
    RerunQueued,
    RerunRefused,
    RerunRetentionClassNotRegistered,
    RerunSourceAbsent,
    RerunSourceCorrupt,
    RerunSourceLive,
)
from horsies.core.send_in.types import (
    AppTransaction,
    AsyncCallerConnection,
    BlockingCallerConnection,
    CommandApplied,
    CommandId,
    CommandReadError,
    CommandRefused,
    CommandResult,
    InstallationNotRecorded,
    InstallationRecorded,
    Queued,
)
from horsies.core.telemetry.send_telemetry import TraceArgument
from horsies.core.types.core_failure import CoreCallRefusal, core_error_retryable
from horsies.core.types.error_detail import NoCause
from horsies.core.types.result import Err, Ok, Result


def _refusal_of(record: RerunRefusalRecord) -> RerunRefused:
    '''The refusal of the core's record. Pure.'''
    match record:
        case RerunSourceLiveRecord(source_task_id=source):
            return RerunSourceLive(source_task_id=source)
        case RerunSourceAbsentRecord(source_task_id=source, reason=reason):
            return RerunSourceAbsent(source_task_id=source, reason=TaskAbsenceReason(reason))
        case RerunSourceCorruptRecord(source_task_id=source, detail=detail):
            return RerunSourceCorrupt(source_task_id=source, detail=detail)
        case RerunNotEligibleRecord(source_task_id=source, reason=reason):
            return RerunNotEligible(source_task_id=source, reason=NotEligibleReason(reason))
        case RerunInputUnavailableRecord(source_task_id=source, disposition=disposition):
            return RerunInputUnavailable(
                source_task_id=source, disposition=InputDisposition(disposition),
            )
        case RerunInputCorruptRecord(source_task_id=source, detail=detail):
            return RerunInputCorrupt(source_task_id=source, detail=detail)
        case RerunKeyConflictRecord(source_task_id=source, owner_task_id=owner_task_id):
            return RerunKeyConflict(source_task_id=source, owner_task_id=owner_task_id)
        case RerunClassNotRegisteredRecord(source_task_id=source, class_key=class_key):
            return RerunRetentionClassNotRegistered(source_task_id=source, class_key=class_key)
        case _ as unreachable:
            assert_never(unreachable)


@dataclass(frozen=True, slots=True)
class RerunAnswers:
    '''The answers of a rerun: the record of `PostgresBroker.rerun_command_result`
    gives `RerunApplied` or `RerunRefused`.'''

    def read_blocking(
        self, broker: PostgresBroker, command_id: UUID,
    ) -> Result[CommandResult[RerunApplied, RerunRefused], CommandReadError]:
        '''The answer of the rerun `command_id`: one read on the app's handle,
        of the rerun record. The caller checked that no event loop runs on
        this thread.'''
        return self.result_of(command_id, broker.rerun_command_result(command_id))

    async def read_async(
        self, broker: PostgresBroker, command_id: UUID,
    ) -> Result[CommandResult[RerunApplied, RerunRefused], CommandReadError]:
        '''`read_blocking` on the event loop.'''
        return self.result_of(command_id, await broker.rerun_command_result_async(command_id))

    def result_of(
        self, command_id: UUID, recorded: RerunCommandResultAnswer,
    ) -> Result[CommandResult[RerunApplied, RerunRefused], CommandReadError]:
        '''The answer of the rerun `command_id` from `recorded`, the record of
        `PostgresBroker.rerun_command_result`. Pure.'''
        match recorded:
            case RerunCommandEnqueuedRecord(
                new_task_id=new_task_id,
                source_task_id=source_task_id,
                rerun_root_task_id=rerun_root_task_id,
            ):
                return Ok(CommandApplied[RerunApplied](RerunEnqueued(
                    new_task_id=new_task_id,
                    source_task_id=source_task_id,
                    rerun_root_task_id=rerun_root_task_id,
                )))
            case RerunCommandKeyReplayedRecord(existing_task_id=existing_task_id):
                return Ok(CommandApplied[RerunApplied](
                    RerunKeyReplayed(existing_task_id=existing_task_id),
                ))
            case (
                RerunSourceLiveRecord()
                | RerunSourceAbsentRecord()
                | RerunSourceCorruptRecord()
                | RerunNotEligibleRecord()
                | RerunInputUnavailableRecord()
                | RerunInputCorruptRecord()
                | RerunKeyConflictRecord()
                | RerunClassNotRegisteredRecord()
            ):
                return Ok(CommandRefused(_refusal_of(recorded)))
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


RERUN_ANSWERS = RerunAnswers()
"""The answers object of every rerun command id."""


@dataclass(frozen=True, slots=True)
class RerunInRequest:
    '''One rerun, as the core takes it: the command, the policy and the
    declared custom codes of the calling app's tasks.'''

    command: RerunCommandRecord
    policy: RerunPolicyRecord
    registered_task_codes: dict[str, tuple[str, ...]]


def rerun_request(
    command: RerunCommand,
    policy: RerunEnqueuePolicy,
    trace: TraceArgument,
    registered_task_codes: Mapping[str, tuple[str, ...]],
) -> RerunInRequest:
    '''The core's request of `command`, `policy`, `trace` (the trace that the
    new task stores) and `registered_task_codes`. Pure.'''
    return RerunInRequest(
        command=RerunCommandRecord(
            source_task_id=command.source_task_id,
            good_until=command.good_until,
            idempotency_key=command.idempotency_key,
            trace=trace,
        ),
        policy=RerunPolicyRecord(
            retention_class_key=policy.retention_class_key,
            retain_rerun_input=policy.retain_rerun_input,
            reservation_window_us=policy.reservation_window // timedelta(microseconds=1),
        ),
        registered_task_codes=dict(registered_task_codes),
    )


def _not_declared(record: AppDatabaseNotDeclaredRecord) -> RerunInAppDatabaseNotDeclared:
    '''The error of an app database name that the app does not declare. Pure.'''
    return RerunInAppDatabaseNotDeclared(
        database=record.database,
        declared=tuple(record.declared),
        message=(
            f"the app declares no app database {record.database!r}; it declares "
            f"{list(record.declared)}. Add it to AppConfig.app_databases."
        ),
    )


def _not_usable(database: str, reason: TransactionNotUsableReason) -> RerunInTransactionNotUsable:
    '''The error of a connection that cannot hold the statements. Pure.'''
    return RerunInTransactionNotUsable(
        database=database,
        reason=reason,
        message=(
            f"the connection of app database {database!r} cannot hold the rerun: "
            f"{reason.value}. Pass a connection with an open transaction, "
            f"outside autocommit."
        ),
    )


def _call_refused(refusal: CoreCallRefusal) -> RerunInHandleConnectFailed:
    '''The error of a core call that this process could not run. Pure.'''
    return RerunInHandleConnectFailed(
        message=f"the core of this process could not run the rerun: {refusal}",
        retry=retry_of(core_error_retryable(refusal)),
    )


def _prepared(
    answer: RerunInPrepareAnswer,
) -> Result[RerunInReadPrepared, RerunInValidationFailed | RerunInHandleConnectFailed]:
    '''The first statement of a prepared rerun, or the error of its
    preparation. Pure.'''
    match answer:
        case RerunInReadPrepared():
            return Ok(answer)
        case RerunInValidationFailedRecord(message=message):
            return Err(RerunInValidationFailed(message=message, cause=NoCause()))
        case SendInHandleFailed(message=message, retry=retry):
            return Err(RerunInHandleConnectFailed(message=message, retry=SendInRetry(retry)))
        case _:
            return Err(_call_refused(answer))


def _facts(record: RerunInFailureRecord) -> tuple[CallerTransactionAfter, SendInRetry]:
    '''The state of the caller's transaction and the retry rule that the core
    decided for `record`. Pure.'''
    return CallerTransactionAfter(record.transaction_after), SendInRetry(record.retry)


def _family_of(stored: str | None) -> RecordedFamily:
    '''The client family that a record names. Pure.'''
    match stored:
        case None:
            return FamilyNotRecorded()
        case str() as family:
            return FamilyRecorded(family=ClientFamily(family))


def _statement_failed_message(database: str, driver: StatementDriverFailed) -> str:
    '''The text of a statement that the caller's driver failed: the core's
    form with the driver's own text. Pure.'''
    return f"a rerun statement failed on app database {database}: {driver.error}"


def statement_error(
    record: RerunInFailureRecord,
    driver: StatementDriverFailed | None,
) -> RerunInStatementError:
    '''The error of the core's record of a rerun after a statement. `driver`
    is the driver's failure when the statement failed, `None` when the row
    answered. Pure.

    Raises AssertionError: a `SendInStatementFailed` with no driver failure
    (a defect: only a driver failure gives it).'''
    after, retry = _facts(record)
    match record:
        case RerunInRefusedRecord(command_id=command_id, refusal=refusal, message=message):
            return RerunInRefused(
                command_id=CommandId(command_id, RERUN_ANSWERS),
                refusal=_refusal_of(refusal),
                message=message,
                transaction_after=after,
                retry=retry,
            )
        case SendInLineNewer(
            stored=stored,
            own_line=own_line,
            missing_function_sql_state=missing_function_sql_state,
            message=message,
        ):
            return RerunInReleaseLineNewer(
                stored=stored,
                own_line=own_line,
                seen=line_seen(missing_function_sql_state),
                message=message,
                transaction_after=after,
                retry=retry,
            )
        case SendInLineSuperseded(
            own_line=own_line,
            to_line=to_line,
            missing_function_sql_state=missing_function_sql_state,
            message=message,
        ):
            return RerunInReleaseLineSuperseded(
                own_line=own_line,
                to_line=to_line,
                seen=line_seen(missing_function_sql_state),
                message=message,
                transaction_after=after,
                retry=retry,
            )
        case SendInLineNotYetAdvanced(stored=stored, own_line=own_line, message=message):
            return RerunInReleaseLineNotYetAdvanced(
                stored=stored,
                own_line=own_line,
                message=message,
                transaction_after=after,
                retry=retry,
            )
        case RerunInLineMigrationFailed():
            return RerunInReleaseLineMigrationFailed(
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
        case SendInOtherInstallation(
            database=database, expected=expected, found=found, message=message,
        ):
            return RerunInTransactionOnOtherDatabase(
                database=database,
                expected=expected,
                found=(
                    InstallationNotRecorded()
                    if found is None
                    else InstallationRecorded(installation_id=found)
                ),
                message=message,
                transaction_after=after,
                retry=retry,
            )
        case RerunInClientFamilyMismatchRecord(stored=stored, message=message):
            return RerunInClientFamilyMismatch(
                stored=_family_of(stored),
                message=message,
                transaction_after=after,
                retry=retry,
            )
        case RerunInUnknownStoredFamilyRecord(stored=stored, message=message):
            return RerunInUnknownStoredFamily(
                stored=stored, message=message, transaction_after=after, retry=retry,
            )
        case RerunInIdempotencyKeyRefusedRecord(cause=cause, message=message):
            return RerunInIdempotencyKeyRefused(
                cause=cause, message=message, transaction_after=after, retry=retry,
            )
        case RerunInRetryCodeNotDeclaredRecord(
            task_name=task_name, retry_code=retry_code, message=message,
        ):
            return RerunInRetryCodeNotDeclared(
                task_name=task_name,
                retry_code=retry_code,
                message=message,
                transaction_after=after,
                retry=retry,
            )
        case RerunInTaskNotRegisteredRecord(task_name=task_name, message=message):
            return RerunInTaskNotRegistered(
                task_name=task_name, message=message, transaction_after=after, retry=retry,
            )
        case SendInSchemaMissing(database=database, sql_state=sql_state, message=message):
            return RerunInHorsiesSchemaMissing(
                database=database,
                sql_state=sql_state,
                message=message,
                transaction_after=after,
                retry=retry,
            )
        case SendInLineNotRead(database=database, sql_state=sql_state, message=message):
            return RerunInReleaseLineNotRead(
                database=database,
                sql_state=sql_state,
                message=message,
                transaction_after=after,
                retry=retry,
            )
        case SendInStatementFailed(database=database, sql_state_kind=kind):
            assert driver is not None, "only a driver failure gives SendInStatementFailed"
            return RerunInStatementFailed(
                database=database,
                sql_state=classified_sql_state(kind, driver.sql_state),
                driver_error=driver.error,
                message=_statement_failed_message(database, driver),
                transaction_after=after,
                retry=retry,
            )
        case SendInRowRefused(database=database, detail=detail, message=message):
            return RerunInRowRefused(
                database=database,
                detail=detail,
                message=message,
                transaction_after=after,
                retry=retry,
            )
        case _ as unreachable:
            assert_never(unreachable)


def _row_count_refused(database: str, count: int) -> RerunInRowRefused:
    '''The error of a statement that gave `count` rows, not one: the reader
    of the rows or the statement is defective. Pure.'''
    detail = f"the statement gave {count} rows; it gives one"
    return RerunInRowRefused(
        database=database,
        detail=detail,
        message=(
            f"a rerun statement on app database {database} returned a row it does "
            f"not define: {detail}"
        ),
        transaction_after=CallerTransactionAfter.MAY_HAVE_WRITTEN,
        retry=SendInRetry.NEVER,
    )


def _failure_error(
    failure: RerunInFailureRecord | CoreCallRefusal,
    driver: StatementDriverFailed,
    database: DeclaredAppDatabase,
) -> RerunInStatementError:
    '''The error of a failed statement: the core's classification. When the
    core of this process could not run the classification, the driver's
    failure with the retry rule of the driver: a missing function is then
    not told apart from an advanced line. Pure.'''
    match failure:
        case (
            RerunInRefusedRecord()
            | SendInLineNewer()
            | SendInLineSuperseded()
            | SendInLineNotYetAdvanced()
            | RerunInLineMigrationFailed()
            | SendInOtherInstallation()
            | RerunInClientFamilyMismatchRecord()
            | RerunInUnknownStoredFamilyRecord()
            | RerunInIdempotencyKeyRefusedRecord()
            | RerunInRetryCodeNotDeclaredRecord()
            | RerunInTaskNotRegisteredRecord()
            | SendInSchemaMissing()
            | SendInLineNotRead()
            | SendInStatementFailed()
            | SendInRowRefused()
        ):
            return statement_error(failure, driver)
        case _:
            return RerunInStatementFailed(
                database=database.name,
                sql_state=unclassified_sql_state(driver.sql_state, driver.connection_lost),
                driver_error=driver.error,
                message=_statement_failed_message(database.name, driver),
                transaction_after=CallerTransactionAfter.ABORTED,
                retry=SendInRetry.DRIVER_RULE,
            )


def _decided(
    read: RerunInReadPrepared,
    answer: StatementRow | StatementRowCount,
    database: DeclaredAppDatabase,
    request: RerunInRequest,
) -> Result[RerunInWritePrepared, RerunInStatementError | SendInLineNotYetAdvanced]:
    '''The second statement that the core decides from the row of the first,
    or the error that ends the rerun. The refusal as not yet advanced is
    given as the core's record, for the read of the failure record of the
    advance. A row whose values do not fit the columns raises `CoreDefect`.'''
    match answer:
        case StatementRowCount(count=count):
            return Err(_row_count_refused(database.name, count))
        case StatementRow(values=values):
            decision = decide_rerun_in(
                read,
                values,
                database,
                registered_task_codes=request.registered_task_codes,
                sent_at=datetime.now(timezone.utc),
            )
        case _ as unreachable:
            assert_never(unreachable)
    match decision:
        case RerunInWritePrepared():
            return Ok(decision)
        case record:
            return Err(_error_or_line_record(record))


def _queued(
    write: RerunInWritePrepared,
    answer: StatementRow | StatementRowCount,
    database: DeclaredAppDatabase,
) -> Result[RerunQueued, RerunInStatementError | SendInLineNotYetAdvanced]:
    '''The result of the second statement's row. The refusal as not yet
    advanced is given as the core's record, as in `_decided`. A row whose
    values do not fit the columns raises `CoreDefect`.'''
    match answer:
        case StatementRowCount(count=count):
            return Err(_row_count_refused(database.name, count))
        case StatementRow(values=values):
            decoded = decode_rerun_in(write, values, database)
        case _ as unreachable:
            assert_never(unreachable)
    match decoded:
        case SendInQueued(command_id=command_id):
            return Ok(Queued(CommandId(command_id, RERUN_ANSWERS)))
        case record:
            return Err(_error_or_line_record(record))


def _error_or_line_record(
    record: RerunInFailureRecord,
) -> RerunInStatementError | SendInLineNotYetAdvanced:
    '''The error of `record`, or `record` itself when it is the refusal as not
    yet advanced: its stage is needed to read the failure record of the
    advance. Pure.'''
    match record:
        case SendInLineNotYetAdvanced():
            return record
        case _:
            return statement_error(record, None)


def _line_recorded(
    answer: RerunInLineRecordAnswer,
) -> RerunInStatementError | RerunInHandleConnectFailed:
    '''The error after the read of the failure record of an advance: the
    refusal as not yet advanced standing, the failed migration, or the
    refusal of the core call. A refused call follows a statement that wrote
    nothing. Pure.'''
    match answer:
        case SendInLineNotYetAdvanced() | RerunInLineMigrationFailed():
            return statement_error(answer, None)
        case _:
            return _call_refused(answer)


def _settled_blocking(
    broker: PostgresBroker,
    error: RerunInStatementError | SendInLineNotYetAdvanced,
) -> RerunInStatementError | RerunInHandleConnectFailed:
    '''`error`, or after the refusal as not yet advanced the error of the
    read of the failure record of the advance.'''
    match error:
        case SendInLineNotYetAdvanced():
            return _line_recorded(broker.rerun_in_line_record(error))
        case _:
            return error


async def _settled_async(
    broker: PostgresBroker,
    error: RerunInStatementError | SendInLineNotYetAdvanced,
) -> RerunInStatementError | RerunInHandleConnectFailed:
    '''`_settled_blocking` on the event loop.'''
    match error:
        case SendInLineNotYetAdvanced():
            return _line_recorded(await broker.rerun_in_line_record_async(error))
        case _:
            return error


def _driver_error_blocking(
    broker: PostgresBroker,
    database: DeclaredAppDatabase,
    answer: StatementDriverFailed,
) -> RerunInStatementError | RerunInHandleConnectFailed:
    '''The error of a statement that the driver failed: the core's
    classification, then the read of the failure record of the advance when
    the line refused as not yet advanced.'''
    failure = broker.rerun_in_failure(
        database, answer.sql_state, connection_lost=answer.connection_lost,
    )
    match failure:
        case SendInLineNotYetAdvanced():
            return _line_recorded(broker.rerun_in_line_record(failure))
        case _:
            return _failure_error(failure, answer, database)


async def _driver_error_async(
    broker: PostgresBroker,
    database: DeclaredAppDatabase,
    answer: StatementDriverFailed,
) -> RerunInStatementError | RerunInHandleConnectFailed:
    '''`_driver_error_blocking` on the event loop.'''
    failure = await broker.rerun_in_failure_async(
        database, answer.sql_state, connection_lost=answer.connection_lost,
    )
    match failure:
        case SendInLineNotYetAdvanced():
            return _line_recorded(await broker.rerun_in_line_record_async(failure))
        case _:
            return _failure_error(failure, answer, database)


def rerun_in_blocking(
    broker: PostgresBroker,
    transaction: AppTransaction[BlockingCallerConnection],
    request: RerunInRequest,
) -> Result[RerunQueued, RerunInError]:
    '''The steps of one blocking rerun in the caller's transaction. The caller
    checked that no event loop runs on this thread.'''
    match broker.app_database(transaction.database):
        case AppDatabaseNotDeclaredRecord() as record:
            return Err(_not_declared(record))
        case DeclaredAppDatabase() as database:
            pass
        case _ as unreachable:
            assert_never(unreachable)
    match blocking_reason(transaction.connection):
        case None:
            pass
        case TransactionNotUsableReason() as reason:
            return Err(_not_usable(transaction.database, reason))
    match _prepared(broker.prepare_rerun_in(request.command, request.policy)):
        case Err() as refused:
            return refused
        case Ok(ok_value=read):
            pass
    read_answer = run_blocking(transaction.connection, read.statement)
    match read_answer:
        case StatementDriverFailed():
            return Err(_driver_error_blocking(broker, database, read_answer))
        case StatementRow() | StatementRowCount():
            pass
        case _ as unreachable:
            assert_never(unreachable)
    match _decided(read, read_answer, database, request):
        case Err(err_value=error):
            return Err(_settled_blocking(broker, error))
        case Ok(ok_value=write):
            pass
    write_answer = run_blocking(transaction.connection, write.statement)
    match write_answer:
        case StatementDriverFailed():
            return Err(_driver_error_blocking(broker, database, write_answer))
        case StatementRow() | StatementRowCount():
            match _queued(write, write_answer, database):
                case Ok(ok_value=queued):
                    return Ok(queued)
                case Err(err_value=error):
                    return Err(_settled_blocking(broker, error))
        case _ as unreachable:
            assert_never(unreachable)


async def rerun_in_async(
    broker: PostgresBroker,
    transaction: AppTransaction[AsyncCallerConnection],
    request: RerunInRequest,
) -> Result[RerunQueued, RerunInError]:
    '''The steps of one async rerun in the caller's transaction.'''
    match broker.app_database(transaction.database):
        case AppDatabaseNotDeclaredRecord() as record:
            return Err(_not_declared(record))
        case DeclaredAppDatabase() as database:
            pass
        case _ as unreachable:
            assert_never(unreachable)
    match await async_reason(transaction.connection):
        case None:
            pass
        case TransactionNotUsableReason() as reason:
            return Err(_not_usable(transaction.database, reason))
    match _prepared(await broker.prepare_rerun_in_async(request.command, request.policy)):
        case Err() as refused:
            return refused
        case Ok(ok_value=read):
            pass
    read_answer = await run_async(transaction.connection, read.statement)
    match read_answer:
        case StatementDriverFailed():
            return Err(await _driver_error_async(broker, database, read_answer))
        case StatementRow() | StatementRowCount():
            pass
        case _ as unreachable:
            assert_never(unreachable)
    match _decided(read, read_answer, database, request):
        case Err(err_value=error):
            return Err(await _settled_async(broker, error))
        case Ok(ok_value=write):
            pass
    write_answer = await run_async(transaction.connection, write.statement)
    match write_answer:
        case StatementDriverFailed():
            return Err(await _driver_error_async(broker, database, write_answer))
        case StatementRow() | StatementRowCount():
            match _queued(write, write_answer, database):
                case Ok(ok_value=queued):
                    return Ok(queued)
                case Err(err_value=error):
                    return Err(await _settled_async(broker, error))
        case _ as unreachable:
            assert_never(unreachable)


__all__ = [
    "RERUN_ANSWERS",
    "RerunAnswers",
    "RerunInRequest",
    "rerun_in_async",
    "rerun_in_blocking",
    "rerun_request",
    "statement_error",
]
