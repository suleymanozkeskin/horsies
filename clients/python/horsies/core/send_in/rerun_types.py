"""The values of a rerun in the caller's transaction.

- `Horsies.rerun_task_in` / `rerun_task_in_async` return `Ok(Queued(command_id))`,
  or `Err(RerunInError)`. `command_id` is a `RerunCommandId`: the id of the new
  task.
- `Horsies.command_result` / `command_result_async` read the answer of a rerun
  command from its `RerunCommandId`: `CommandApplied(RerunApplied)`,
  `CommandRefused(RerunRefused)` or `CommandNotRecorded`, or
  `Err(CommandReadError)`.

Every error class of a rerun in the caller's transaction states the caller's
transaction after it (`transaction_after`, a `CallerTransactionAfter`) and its
retry rule (`retry`, a `SendInRetry`). The core decides both for every error
that a statement or the app's handle gives.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import ClassVar
from uuid import UUID

from horsies._catalog.history import TaskAbsenceReason
from horsies._catalog.send_in import (
    CallerTransactionAfter,
    ClientFamily,
    InputDisposition,
    RerunInErrorCode,
    SendInRetry,
    TransactionNotUsableReason,
)
from horsies.core.history.rerun.operations import NotEligibleReason
from horsies.core.send_in.types import (
    CommandId,
    DriverSqlState,
    FoundInstallation,
    LineAdvanceSeen,
    Queued,
)
from horsies.core.types.error_detail import NoCause


@dataclass(frozen=True, slots=True)
class RerunEnqueued:
    '''The rerun created the task `new_task_id` (the command id), a rerun of
    `source_task_id` in the chain rooted at `rerun_root_task_id`. The source
    record is untouched.'''

    new_task_id: UUID
    source_task_id: UUID
    rerun_root_task_id: UUID


@dataclass(frozen=True, slots=True)
class RerunKeyReplayed:
    '''The idempotency key holds the task `existing_task_id` with the same
    rerun command. The rerun created no task.'''

    existing_task_id: UUID


type RerunApplied = RerunEnqueued | RerunKeyReplayed
"""The applied answer of a rerun."""


@dataclass(frozen=True, slots=True)
class RerunSourceLive:
    '''The source `source_task_id` is live; its own lifecycle owns its retry.
    The rerun created no task.'''

    source_task_id: UUID


@dataclass(frozen=True, slots=True)
class RerunSourceAbsent:
    '''No live or history record has the source id. `reason` says whether
    retention can explain the absence.'''

    source_task_id: UUID
    reason: TaskAbsenceReason


@dataclass(frozen=True, slots=True)
class RerunSourceCorrupt:
    '''The source history row does not decode; `detail` names why: a stored
    status that is not a `TaskStatus` member, an attempt snapshot that does
    not decode, or a location that the staged read does not define. The core
    bounds `detail` to 1024 bytes and writes each control character escaped.
    A repeat gives the same answer until the stored row or the server
    changes.'''

    source_task_id: UUID
    detail: str


@dataclass(frozen=True, slots=True)
class RerunNotEligible:
    '''The source cannot be rerun (`reason`).'''

    source_task_id: UUID
    reason: NotEligibleReason


@dataclass(frozen=True, slots=True)
class RerunInputUnavailable:
    '''The source stores no input envelope. `disposition` is the stored
    reason.'''

    source_task_id: UUID
    disposition: InputDisposition


@dataclass(frozen=True, slots=True)
class RerunInputCorrupt:
    '''The stored envelope, its input or its options fail their checks;
    `detail` names why (bounded and escaped as for `RerunSourceCorrupt`).'''

    source_task_id: UUID
    detail: str


@dataclass(frozen=True, slots=True)
class RerunKeyConflict:
    """The idempotency key holds the task `owner_task_id` with another
    command. The source request itself is one such owner: its fingerprint
    differs from its rerun's by lineage."""

    source_task_id: UUID
    owner_task_id: UUID


@dataclass(frozen=True, slots=True)
class RerunRetentionClassNotRegistered:
    '''The database has no retention class `class_key`. Nothing is recorded,
    so the command id reads `CommandNotRecorded`. A rerun in a new
    transaction can succeed once the class is registered.'''

    source_task_id: UUID
    class_key: str


type RerunRefused = (
    RerunSourceLive
    | RerunSourceAbsent
    | RerunSourceCorrupt
    | RerunNotEligible
    | RerunInputUnavailable
    | RerunInputCorrupt
    | RerunKeyConflict
    | RerunRetentionClassNotRegistered
)
"""The refused answer of a rerun. The rerun created no task and claimed no
key."""

type RerunCommandId = CommandId[RerunApplied, RerunRefused]
"""The id of a rerun command: the id of the new task."""

type RerunQueued = Queued[RerunApplied, RerunRefused]
"""The rerun is written in the caller's transaction."""


@dataclass(frozen=True, slots=True)
class FamilyRecorded:
    '''The database records the client family `family`.'''

    family: ClientFamily


@dataclass(frozen=True, slots=True)
class FamilyNotRecorded:
    '''The family table of the database has no row: the install stopped
    before it wrote one.'''


type RecordedFamily = FamilyRecorded | FamilyNotRecorded
"""The client family that the database records."""


@dataclass(frozen=True, slots=True)
class RerunInAsyncContext:
    '''The blocking form ran on a thread that runs an event loop. No statement
    ran: use `rerun_task_in_async`.'''

    code: ClassVar[RerunInErrorCode] = RerunInErrorCode.ASYNC_CONTEXT
    message: str = field(repr=False)
    transaction_after: CallerTransactionAfter = CallerTransactionAfter.UNCHANGED
    retry: SendInRetry = SendInRetry.USE_ASYNC_FORM

    def failure_cause(self) -> BaseException | NoCause:
        '''The exception of the cause: none, a check found it.'''
        return NoCause()


@dataclass(frozen=True, slots=True)
class RerunInAppDatabaseNotDeclared:
    '''`database` is not an entry of `AppConfig.app_databases`; `declared`
    holds the entries in name order. No statement ran.'''

    code: ClassVar[RerunInErrorCode] = RerunInErrorCode.APP_DATABASE_NOT_DECLARED
    database: str
    declared: tuple[str, ...]
    message: str = field(repr=False)
    transaction_after: CallerTransactionAfter = CallerTransactionAfter.UNCHANGED
    retry: SendInRetry = SendInRetry.NEVER

    def failure_cause(self) -> BaseException | NoCause:
        '''The exception of the cause: none, a check found it.'''
        return NoCause()


@dataclass(frozen=True, slots=True)
class RerunInTransactionNotUsable:
    '''The connection cannot hold the statements (`reason`). No statement
    ran.'''

    code: ClassVar[RerunInErrorCode] = RerunInErrorCode.TRANSACTION_NOT_USABLE
    database: str
    reason: TransactionNotUsableReason
    message: str = field(repr=False)
    transaction_after: CallerTransactionAfter = CallerTransactionAfter.UNCHANGED
    retry: SendInRetry = SendInRetry.NEVER

    def failure_cause(self) -> BaseException | NoCause:
        '''The exception of the cause: none, a check found it.'''
        return NoCause()


@dataclass(frozen=True, slots=True)
class RerunInValidationFailed:
    '''The rerun was refused before any statement: its command id could not be
    minted (the clock of the id source is outside the UUIDv7 range).
    `cause` is the exception of the cause, or `NoCause()` when a check refused
    it without an exception.'''

    code: ClassVar[RerunInErrorCode] = RerunInErrorCode.VALIDATION_FAILED
    message: str = field(repr=False)
    cause: BaseException | NoCause = field(repr=False)
    transaction_after: CallerTransactionAfter = CallerTransactionAfter.UNCHANGED
    retry: SendInRetry = SendInRetry.NEVER

    def failure_cause(self) -> BaseException | NoCause:
        '''The exception of the cause, or `NoCause()`.'''
        return self.cause


@dataclass(frozen=True, slots=True)
class RerunInHandleConnectFailed:
    """The app's handle could not give what the rerun needs (the schema
    install, the client family check, the installation id), or the core of
    this process could not run the call. No statement ran. `retry` is
    `WHEN_CAUSE_CLEARS` when the cause may clear, else `NEVER`."""

    code: ClassVar[RerunInErrorCode] = RerunInErrorCode.HANDLE_CONNECT_FAILED
    message: str
    retry: SendInRetry
    transaction_after: CallerTransactionAfter = CallerTransactionAfter.UNCHANGED

    def failure_cause(self) -> BaseException | NoCause:
        """The exception of the cause: none; the message holds the core's
        text."""
        return NoCause()


@dataclass(frozen=True, slots=True)
class RerunInReleaseLineNewer:
    """The database admits a newer release line (`stored`, the stored line
    as text) than this build's (`own_line`). This build cannot write there."""

    code: ClassVar[RerunInErrorCode] = RerunInErrorCode.RELEASE_LINE_NEWER
    stored: str
    own_line: int
    seen: LineAdvanceSeen
    message: str = field(repr=False)
    transaction_after: CallerTransactionAfter
    retry: SendInRetry

    def failure_cause(self) -> BaseException | NoCause:
        '''The exception of the cause: none, the statement or a read found
        it.'''
        return NoCause()


@dataclass(frozen=True, slots=True)
class RerunInReleaseLineSuperseded:
    """An advance away from this build's release line (`own_line`) to
    `to_line` is migrating. This build cannot write until it is replaced."""

    code: ClassVar[RerunInErrorCode] = RerunInErrorCode.RELEASE_LINE_SUPERSEDED
    own_line: int
    to_line: int
    seen: LineAdvanceSeen
    message: str = field(repr=False)
    transaction_after: CallerTransactionAfter
    retry: SendInRetry

    def failure_cause(self) -> BaseException | NoCause:
        '''The exception of the cause: none, the statement or a read found
        it.'''
        return NoCause()


@dataclass(frozen=True, slots=True)
class RerunInReleaseLineNotYetAdvanced:
    """The database (`stored`) does not admit this build's release line
    (`own_line`) yet. The statement wrote nothing; the rerun can succeed after
    the line settles."""

    code: ClassVar[RerunInErrorCode] = RerunInErrorCode.RELEASE_LINE_NOT_YET_ADVANCED
    stored: str
    own_line: int
    message: str = field(repr=False)
    transaction_after: CallerTransactionAfter
    retry: SendInRetry

    def failure_cause(self) -> BaseException | NoCause:
        '''The exception of the cause: none, the statement found it.'''
        return NoCause()


@dataclass(frozen=True, slots=True)
class RerunInReleaseLineMigrationFailed:
    """An advance (`from_line` to `to_line`) from a line below this build's
    release line (`own_line`) stopped because a migration of it failed for
    good. The statement wrote nothing. The server refused schema migration `version` with the SQLSTATE
    `sqlstate` and the text `failure`; `failed_at` is the time of the record,
    in UTC, as text. The same rerun is refused again until an operator fixes
    the cause and runs `horsies upgrade` with a build of `to_line`."""

    code: ClassVar[RerunInErrorCode] = RerunInErrorCode.RELEASE_LINE_MIGRATION_FAILED
    from_line: int
    to_line: int
    own_line: int
    version: int
    sqlstate: str
    failure: str
    failed_at: str
    message: str = field(repr=False)
    transaction_after: CallerTransactionAfter
    retry: SendInRetry

    def failure_cause(self) -> BaseException | NoCause:
        '''The exception of the cause: none, the statement found it.'''
        return NoCause()


@dataclass(frozen=True, slots=True)
class RerunInTransactionOnOtherDatabase:
    """The statement ran on a horsies database of another installation
    (`found`) than the app's handle (`expected`). It wrote nothing."""

    code: ClassVar[RerunInErrorCode] = RerunInErrorCode.TRANSACTION_ON_OTHER_DATABASE
    database: str
    expected: UUID
    found: FoundInstallation
    message: str = field(repr=False)
    transaction_after: CallerTransactionAfter
    retry: SendInRetry

    def failure_cause(self) -> BaseException | NoCause:
        '''The exception of the cause: none, the statement found it.'''
        return NoCause()


@dataclass(frozen=True, slots=True)
class RerunInRefused:
    """The statements refused the rerun (`refusal`). A refusal of the source
    or a key conflict wrote only its answer (a commit records it); a
    retention class that is not registered wrote nothing. The caller's
    transaction is usable. `command_id` is the id of the refused command:
    after a commit, `command_result(command_id)` reads the refusal as
    `CommandRefused(refusal)`; after a rollback, and for a class that is not
    registered, it reads `CommandNotRecorded()`."""

    code: ClassVar[RerunInErrorCode] = RerunInErrorCode.REFUSED
    command_id: RerunCommandId
    refusal: RerunRefused
    message: str = field(repr=False)
    transaction_after: CallerTransactionAfter
    retry: SendInRetry

    def failure_cause(self) -> BaseException | NoCause:
        '''The exception of the cause: none, the statements refused it.'''
        return NoCause()


@dataclass(frozen=True, slots=True)
class RerunInClientFamilyMismatch:
    '''The database records another client family than Python, or none
    (`stored`). The first statement wrote nothing.'''

    code: ClassVar[RerunInErrorCode] = RerunInErrorCode.CLIENT_FAMILY_MISMATCH
    stored: RecordedFamily
    message: str = field(repr=False)
    transaction_after: CallerTransactionAfter
    retry: SendInRetry

    def failure_cause(self) -> BaseException | NoCause:
        '''The exception of the cause: none, the first statement found it.'''
        return NoCause()


@dataclass(frozen=True, slots=True)
class RerunInUnknownStoredFamily:
    '''The family row of the database holds a value that is not a client
    family (`stored`): corrupt stored data. The first statement wrote
    nothing.'''

    code: ClassVar[RerunInErrorCode] = RerunInErrorCode.UNKNOWN_STORED_FAMILY
    stored: str
    message: str = field(repr=False)
    transaction_after: CallerTransactionAfter
    retry: SendInRetry

    def failure_cause(self) -> BaseException | NoCause:
        '''The exception of the cause: none, the first statement found it.'''
        return NoCause()


@dataclass(frozen=True, slots=True)
class RerunInIdempotencyKeyRefused:
    '''The idempotency key of the rerun is not valid; `cause` names why. The
    first statement wrote nothing.'''

    code: ClassVar[RerunInErrorCode] = RerunInErrorCode.IDEMPOTENCY_KEY_REFUSED
    cause: str
    message: str = field(repr=False)
    transaction_after: CallerTransactionAfter
    retry: SendInRetry

    def failure_cause(self) -> BaseException | NoCause:
        '''The exception of the cause: none, the core's check refused it.'''
        return NoCause()


@dataclass(frozen=True, slots=True)
class RerunInRetryCodeNotDeclared:
    '''The stored retry list of the source names the custom code `retry_code`,
    and the task `task_name` of the app does not declare it. The first
    statement wrote nothing.'''

    code: ClassVar[RerunInErrorCode] = RerunInErrorCode.RETRY_CODE_NOT_DECLARED
    task_name: str
    retry_code: str
    message: str = field(repr=False)
    transaction_after: CallerTransactionAfter
    retry: SendInRetry

    def failure_cause(self) -> BaseException | NoCause:
        '''The exception of the cause: none, the core's check found it.'''
        return NoCause()


@dataclass(frozen=True, slots=True)
class RerunInTaskNotRegistered:
    '''The stored retry list of the source names a custom code, and the app
    does not register the task `task_name`, so the code cannot be checked. The
    first statement wrote nothing.'''

    code: ClassVar[RerunInErrorCode] = RerunInErrorCode.TASK_NOT_REGISTERED
    task_name: str
    message: str = field(repr=False)
    transaction_after: CallerTransactionAfter
    retry: SendInRetry

    def failure_cause(self) -> BaseException | NoCause:
        '''The exception of the cause: none, the core's check found it.'''
        return NoCause()


@dataclass(frozen=True, slots=True)
class RerunInHorsiesSchemaMissing:
    """The database of the caller's transaction has no horsies schema, an
    older one, or `search_path` does not reach it (`sql_state`, `42883` or
    `42P01`). The server aborted the transaction: roll it back."""

    code: ClassVar[RerunInErrorCode] = RerunInErrorCode.HORSIES_SCHEMA_MISSING
    database: str
    sql_state: str
    message: str = field(repr=False)
    transaction_after: CallerTransactionAfter
    retry: SendInRetry

    def failure_cause(self) -> BaseException | NoCause:
        '''The exception of the cause: none; `sql_state` names the driver's
        error, and a read of the stored line found no advance.'''
        return NoCause()


@dataclass(frozen=True, slots=True)
class RerunInReleaseLineNotRead:
    """A statement met a missing function or table (`sql_state`), and the read
    of the stored line on the app's handle failed (`message` names the
    cause): whether the schema is missing or the line advanced is not known.
    The server aborted the transaction: roll it back."""

    code: ClassVar[RerunInErrorCode] = RerunInErrorCode.RELEASE_LINE_NOT_READ
    database: str
    sql_state: str
    message: str
    transaction_after: CallerTransactionAfter
    retry: SendInRetry

    def failure_cause(self) -> BaseException | NoCause:
        """The exception of the cause: none; the message holds the core's
        text of the failed read."""
        return NoCause()


@dataclass(frozen=True, slots=True)
class RerunInStatementFailed:
    """The caller's driver failed a statement (`driver_error`, with
    `sql_state`). The server aborted the transaction, or the connection is
    gone: roll it back. `retry` is `WHOLE_TRANSACTION` for SQLSTATE class
    `40` (a serialization failure, a deadlock), class `08`, the server
    shutdown states `57P01`, `57P02` and `57P03`, the answers of the server
    for its own state (`25006`, a server that takes no writes during a
    failover; `25P03`; `58030`), and `ConnectionLostSqlState` (a lost
    connection), else `DRIVER_RULE`. After `25006`, close that connection
    before the retry (SQLAlchemy `Connection.invalidate()`, psycopg
    `connection.close()`): a pool keeps it, and the retry must reach the
    horsies primary. A transaction that you opened `READ ONLY`, or one on a
    replica, meets `25006` at every retry."""

    code: ClassVar[RerunInErrorCode] = RerunInErrorCode.STATEMENT_FAILED
    database: str
    sql_state: DriverSqlState
    driver_error: BaseException = field(repr=False)
    message: str = field(repr=False)
    transaction_after: CallerTransactionAfter
    retry: SendInRetry

    def failure_cause(self) -> BaseException | NoCause:
        """The exception of the cause: the driver's error."""
        return self.driver_error


@dataclass(frozen=True, slots=True)
class RerunInRowRefused:
    '''A row does not fit its statement (`detail`): a defect of the reader of
    the row, or of the statement. The statement may have written: roll the
    transaction back.'''

    code: ClassVar[RerunInErrorCode] = RerunInErrorCode.ROW_REFUSED
    database: str
    detail: str
    message: str = field(repr=False)
    transaction_after: CallerTransactionAfter
    retry: SendInRetry

    def failure_cause(self) -> BaseException | NoCause:
        '''The exception of the cause: none, the reader of the row found
        it.'''
        return NoCause()


type RerunInCheckError = (
    RerunInAsyncContext
    | RerunInValidationFailed
    | RerunInAppDatabaseNotDeclared
    | RerunInTransactionNotUsable
    | RerunInHandleConnectFailed
)
"""The errors of a rerun in the caller's transaction before any statement:
the caller's transaction is unchanged."""


type RerunInStatementError = (
    RerunInReleaseLineNewer
    | RerunInReleaseLineSuperseded
    | RerunInReleaseLineNotYetAdvanced
    | RerunInReleaseLineMigrationFailed
    | RerunInTransactionOnOtherDatabase
    | RerunInRefused
    | RerunInClientFamilyMismatch
    | RerunInUnknownStoredFamily
    | RerunInIdempotencyKeyRefused
    | RerunInRetryCodeNotDeclared
    | RerunInTaskNotRegistered
    | RerunInHorsiesSchemaMissing
    | RerunInReleaseLineNotRead
    | RerunInStatementFailed
    | RerunInRowRefused
)
"""The errors of a rerun in the caller's transaction after its first
statement ran."""


type RerunInError = RerunInCheckError | RerunInStatementError
"""Why a rerun in the caller's transaction did not return `Queued`. Every
class has `code`, `message`, `failure_cause()`, `transaction_after` and
`retry`. The classes of `RerunInCheckError` come before any statement: the
caller's transaction is unchanged, and the same rerun is refused again
(`RerunInAsyncContext`: use `rerun_task_in_async`)."""


__all__ = [
    "FamilyNotRecorded",
    "FamilyRecorded",
    "RecordedFamily",
    "RerunApplied",
    "RerunCommandId",
    "RerunEnqueued",
    "RerunInAppDatabaseNotDeclared",
    "RerunInAsyncContext",
    "RerunInCheckError",
    "RerunInClientFamilyMismatch",
    "RerunInError",
    "RerunInHandleConnectFailed",
    "RerunInHorsiesSchemaMissing",
    "RerunInIdempotencyKeyRefused",
    "RerunInReleaseLineNewer",
    "RerunInReleaseLineSuperseded",
    "RerunInReleaseLineNotRead",
    "RerunInReleaseLineNotYetAdvanced",
    "RerunInReleaseLineMigrationFailed",
    "RerunInRefused",
    "RerunInRetryCodeNotDeclared",
    "RerunInRowRefused",
    "RerunInStatementError",
    "RerunInStatementFailed",
    "RerunInValidationFailed",
    "RerunInTaskNotRegistered",
    "RerunInTransactionNotUsable",
    "RerunInTransactionOnOtherDatabase",
    "RerunInUnknownStoredFamily",
    "RerunInputCorrupt",
    "RerunInputUnavailable",
    "RerunKeyConflict",
    "RerunKeyReplayed",
    "RerunNotEligible",
    "RerunQueued",
    "RerunRefused",
    "RerunRetentionClassNotRegistered",
    "RerunSourceAbsent",
    "RerunSourceCorrupt",
    "RerunSourceLive",
]
