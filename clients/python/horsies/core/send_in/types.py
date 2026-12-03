"""The values of a send in the caller's transaction and of the answer of a
command.

- `AppTransaction(connection, database=...)`: the caller's open transaction,
  on the app database `database` (an `AppConfig.app_databases` entry).
- `send_in` / `send_in_async` return `Ok(Queued(command_id))`, or
  `Err(TaskSendInError[T, C])`.
- `command_result` / `command_result_async` read the answer of a command:
  `CommandApplied`, `CommandRefused`, `CommandPending` or
  `CommandNotRecorded`, or `Err(CommandReadError)`.

Every error class of a send in the caller's transaction states the caller's
transaction after it (`transaction_after`, a `CallerTransactionAfter`) and
its retry rule (`retry`, a `SendInRetry`). The core decides both for every
error that a statement or the app's handle gives.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, ClassVar, Protocol
from uuid import UUID

import psycopg
from sqlalchemy import Connection
from sqlalchemy.ext.asyncio import AsyncConnection

from horsies._catalog.send_in import (
    CallerTransactionAfter,
    CommandReadErrorCode,
    SendInRetry,
    TaskSendInErrorCode,
    TransactionNotUsableReason,
)
from horsies._catalog.task_send_errors import (
    TaskSendAsyncContext,
    TaskSendPayloadTooLarge,
    TaskSendSuppressed,
    TaskSendValidationFailed,
)
from horsies.core.types.error_detail import NoCause
from horsies.core.types.result import Result

if TYPE_CHECKING:
    from horsies.core.brokers.postgres import PostgresBroker
    from horsies.core.task_decorator import TaskHandle


type BlockingCallerConnection = Connection | psycopg.Connection[Any]
"""A blocking connection of the caller: a SQLAlchemy `Connection` (any
PostgreSQL driver under it; a `Session` gives one with
`session.connection()`), or a psycopg 3 `Connection`."""

type AsyncCallerConnection = AsyncConnection | psycopg.AsyncConnection[Any]
"""An async connection of the caller: a SQLAlchemy `AsyncConnection`, or a
psycopg 3 `AsyncConnection`."""


@dataclass(frozen=True, slots=True)
class AppTransaction[ConnectionT: BlockingCallerConnection | AsyncCallerConnection]:
    """The caller's open transaction on the app database `database`.

    `connection` holds the transaction; `database` names an entry of
    `AppConfig.app_databases`. The send writes in that transaction and
    never commits, rolls back, or changes a setting of it."""

    connection: ConnectionT
    database: str


class CommandAnswers[A, R](Protocol):
    '''The answers of one command kind. The object runs the read of the record
    of its own kind and builds the typed answer from it, so an id never reads
    the record of another kind.'''

    def read_blocking(
        self, broker: PostgresBroker, command_id: UUID,
    ) -> Result[CommandResult[A, R], CommandReadError]:
        '''The answer of the command `command_id`: one read on the app's
        handle, on the calling thread.'''
        ...

    async def read_async(
        self, broker: PostgresBroker, command_id: UUID,
    ) -> Result[CommandResult[A, R], CommandReadError]:
        '''The awaitable form of `read_blocking`.'''
        ...


@dataclass(frozen=True, slots=True)
class CommandId[A, R]:
    """The id of one command: a UUIDv7. For a task send, and for a rerun, it
    is the id of the task that the command creates. `A` and `R` are the
    applied and refused answers of the command's kind, so the id of a task
    send and the id of a rerun are different types.

    `str(command_id)` is the canonical UUID text; the task function's
    `parse_command_id(text)` and `Horsies.parse_rerun_command_id(text)`
    restore the typed id. Two ids are equal when their UUIDs are."""

    value: UUID
    answers: CommandAnswers[A, R] = field(compare=False, repr=False)

    def __str__(self) -> str:
        return str(self.value)


@dataclass(frozen=True, slots=True)
class Queued[A, R]:
    """The command is written in the caller's transaction. Its answer exists
    once the caller commits (`command_result`)."""

    command_id: CommandId[A, R]


@dataclass(frozen=True, slots=True)
class CommandApplied[A]:
    '''The command was applied: `answer`.'''

    answer: A


@dataclass(frozen=True, slots=True)
class CommandRefused[R]:
    '''The command was refused: `refusal`. It wrote nothing but its
    answer.'''

    refusal: R


@dataclass(frozen=True, slots=True)
class CommandPending:
    '''The command is committed and not yet applied. A command whose
    statement ran in the horsies database never has this answer.'''


@dataclass(frozen=True, slots=True)
class CommandNotRecorded:
    """No record of the command: its transaction has not committed, it
    rolled back, it wrote nothing, or its answer is past its retention. Final
    only after the caller's session has ended on the server."""


type CommandResult[A, R] = (
    CommandApplied[A] | CommandRefused[R] | CommandPending | CommandNotRecorded
)
"""The answer of one command."""


@dataclass(frozen=True, slots=True)
class TaskEnqueued[T, C]:
    '''The send created its task: `handle` reads it.'''

    handle: TaskHandle[T, C]


@dataclass(frozen=True, slots=True)
class TaskKeyReplayed[T, C]:
    '''The idempotency key held a task with the same command: `handle` reads
    that task. The send created no task.'''

    handle: TaskHandle[T, C]


type TaskSendApplied[T, C] = TaskEnqueued[T, C] | TaskKeyReplayed[T, C]
"""The applied answer of a task send."""


@dataclass(frozen=True, slots=True)
class TaskKeyConflict:
    '''The idempotency key holds `holder_task_id` with another command. The
    send created no task and claimed no key.'''

    holder_task_id: UUID


@dataclass(frozen=True, slots=True)
class TaskRetentionClassNotRegistered:
    '''The database has no retention class `class_key`. The send wrote
    nothing; send again in a new transaction once the class is
    registered.'''

    class_key: str


type TaskSendRefused = TaskKeyConflict | TaskRetentionClassNotRegistered
"""The refused answer of a task send."""


@dataclass(frozen=True, slots=True)
class TaskSendInAppDatabaseNotDeclared:
    '''`database` is not an entry of `AppConfig.app_databases`; `declared`
    holds the entries in name order. No statement ran.'''

    code: ClassVar[TaskSendInErrorCode] = TaskSendInErrorCode.APP_DATABASE_NOT_DECLARED
    database: str
    declared: tuple[str, ...]
    message: str = field(repr=False)
    transaction_after: CallerTransactionAfter = CallerTransactionAfter.UNCHANGED
    retry: SendInRetry = SendInRetry.NEVER

    def failure_cause(self) -> BaseException | NoCause:
        '''The exception of the cause: none, a check found it.'''
        return NoCause()


@dataclass(frozen=True, slots=True)
class TaskSendInTransactionNotUsable:
    '''The connection cannot hold the statement (`reason`). No statement
    ran.'''

    code: ClassVar[TaskSendInErrorCode] = TaskSendInErrorCode.TRANSACTION_NOT_USABLE
    database: str
    reason: TransactionNotUsableReason
    message: str = field(repr=False)
    transaction_after: CallerTransactionAfter = CallerTransactionAfter.UNCHANGED
    retry: SendInRetry = SendInRetry.NEVER

    def failure_cause(self) -> BaseException | NoCause:
        '''The exception of the cause: none, a check found it.'''
        return NoCause()


@dataclass(frozen=True, slots=True)
class TaskSendInHandleConnectFailed:
    """The app's handle could not give what the send needs (the schema
    install, the client family check, the installation id), or the core of
    this process could not run the call. No statement ran, or the one
    statement that ran found another installation id and wrote nothing (the
    second read of the handle's id failed). `retry` is `WHEN_CAUSE_CLEARS`
    when the cause may clear, else `NEVER`."""

    code: ClassVar[TaskSendInErrorCode] = TaskSendInErrorCode.HANDLE_CONNECT_FAILED
    message: str
    retry: SendInRetry
    transaction_after: CallerTransactionAfter = CallerTransactionAfter.UNCHANGED

    def failure_cause(self) -> BaseException | NoCause:
        """The exception of the cause: none; the message holds the core's
        text."""
        return NoCause()


@dataclass(frozen=True, slots=True)
class FenceAnswered:
    """The write fence of the statement answered: the statement wrote
    nothing, and the caller's transaction is usable."""


@dataclass(frozen=True, slots=True)
class MissingFunction:
    """The statement met a missing function or table (`sql_state`), and a
    read of the stored line on the app's handle found the advance. The
    server aborted the caller's transaction."""

    sql_state: str


type LineAdvanceSeen = FenceAnswered | MissingFunction
"""How the send learned that the database moved past this build's line."""


@dataclass(frozen=True, slots=True)
class TaskSendInReleaseLineNewer:
    """The database admits a newer release line (`stored`, the stored line
    as text) than this build's (`own_line`). This build cannot write there."""

    code: ClassVar[TaskSendInErrorCode] = TaskSendInErrorCode.RELEASE_LINE_NEWER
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
class TaskSendInReleaseLineSuperseded:
    """An advance away from this build's release line (`own_line`) to
    `to_line` is migrating. This build cannot write until it is replaced."""

    code: ClassVar[TaskSendInErrorCode] = TaskSendInErrorCode.RELEASE_LINE_SUPERSEDED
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
class TaskSendInReleaseLineNotYetAdvanced:
    """The database (`stored`) does not admit this build's release line
    (`own_line`) yet. The statement wrote nothing; the send can succeed after
    the line settles."""

    code: ClassVar[TaskSendInErrorCode] = TaskSendInErrorCode.RELEASE_LINE_NOT_YET_ADVANCED
    stored: str
    own_line: int
    message: str = field(repr=False)
    transaction_after: CallerTransactionAfter
    retry: SendInRetry

    def failure_cause(self) -> BaseException | NoCause:
        '''The exception of the cause: none, the statement found it.'''
        return NoCause()


@dataclass(frozen=True, slots=True)
class InstallationRecorded:
    '''The database holds the installation id `installation_id`.'''

    installation_id: UUID


@dataclass(frozen=True, slots=True)
class InstallationNotRecorded:
    '''The database holds no installation row.'''


type FoundInstallation = InstallationRecorded | InstallationNotRecorded
"""The installation that the statement found."""


@dataclass(frozen=True, slots=True)
class TaskSendInReleaseLineMigrationFailed:
    """An advance (`from_line` to `to_line`) from a line below this build's
    release line (`own_line`) stopped because a migration of it failed for
    good. The statement wrote nothing. The server refused schema migration `version` with the SQLSTATE
    `sqlstate` and the text `failure`; `failed_at` is the time of the record,
    in UTC, as text. The same send is refused again until an operator fixes
    the cause and runs `horsies upgrade` with a build of `to_line`."""

    code: ClassVar[TaskSendInErrorCode] = TaskSendInErrorCode.RELEASE_LINE_MIGRATION_FAILED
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
class TaskSendInTransactionOnOtherDatabase:
    """The statement ran on a horsies database of another installation
    (`found`) than the app's handle (`expected`). It wrote nothing. The
    handle read its own id again and its database does not hold `found`; a
    send whose statement found the id of an installation reset runs once
    more on that id and ends here only after a second reset."""

    code: ClassVar[TaskSendInErrorCode] = TaskSendInErrorCode.TRANSACTION_ON_OTHER_DATABASE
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
class TaskSendInRefused[T, C]:
    """The statement refused the send (`refusal`). A key conflict wrote only
    its answer (a commit records it); a retention class that is not
    registered wrote nothing. The caller's transaction is usable.
    `command_id` is the id of the refused command: after a commit,
    `command_result(command_id)` reads a key conflict as
    `CommandRefused(TaskKeyConflict(...))`; after a rollback, and for a
    class that is not registered, it reads `CommandNotRecorded()`."""

    code: ClassVar[TaskSendInErrorCode] = TaskSendInErrorCode.REFUSED
    command_id: CommandId[TaskSendApplied[T, C], TaskSendRefused]
    refusal: TaskSendRefused
    message: str = field(repr=False)
    transaction_after: CallerTransactionAfter
    retry: SendInRetry

    def failure_cause(self) -> BaseException | NoCause:
        '''The exception of the cause: none, the statement refused it.'''
        return NoCause()


@dataclass(frozen=True, slots=True)
class TaskSendInHorsiesSchemaMissing:
    """The database of the caller's transaction has no horsies schema, an
    older one, or `search_path` does not reach it (`sql_state`, `42883` or
    `42P01`). The server aborted the transaction: roll it back."""

    code: ClassVar[TaskSendInErrorCode] = TaskSendInErrorCode.HORSIES_SCHEMA_MISSING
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
class TaskSendInReleaseLineNotRead:
    """The statement met a missing function or table (`sql_state`), and the
    read of the stored line on the app's handle failed (`message` names the
    cause): whether the schema is missing or the line advanced is not known.
    The server aborted the transaction: roll it back."""

    code: ClassVar[TaskSendInErrorCode] = TaskSendInErrorCode.RELEASE_LINE_NOT_READ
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
class ServerSqlState:
    '''The server refused the statement with the SQLSTATE `code`.'''

    code: str


@dataclass(frozen=True, slots=True)
class MalformedSqlState:
    '''The driver gave a SQLSTATE that is not five ASCII digits or uppercase
    letters (`text`).'''

    text: str


@dataclass(frozen=True, slots=True)
class ConnectionLostSqlState:
    '''The driver gave no SQLSTATE, and it reports its connection gone after
    the error (psycopg: `connection.broken` or `connection.closed`;
    SQLAlchemy: `DBAPIError.connection_invalidated`). The server rolls back
    the transaction of a lost connection.'''


@dataclass(frozen=True, slots=True)
class NoSqlState:
    '''The driver gave no SQLSTATE, and its connection is not known to be
    gone: the error did not come from a server reply (an encoding error,
    another driver failure).'''


type DriverSqlState = ServerSqlState | MalformedSqlState | ConnectionLostSqlState | NoSqlState
"""What the caller's driver said about the SQLSTATE of a failed statement."""


@dataclass(frozen=True, slots=True)
class TaskSendInStatementFailed:
    """The caller's driver failed the statement (`driver_error`, with
    `sql_state`). The server aborted the transaction, or the connection is
    gone: roll it back. `retry` is `WHOLE_TRANSACTION` for SQLSTATE class
    `40` (a serialization failure, a deadlock), class `08`, the server shutdown states `57P01`, `57P02` and `57P03`,
    the answers of the server for its own state (`25006`, a server that takes no writes during a failover; `25P03`;
    `58030`), and `ConnectionLostSqlState` (a lost connection), else `DRIVER_RULE`. After `25006`, close that
    connection before the retry (SQLAlchemy `Connection.invalidate()`, psycopg `connection.close()`): a pool keeps it,
    and the retry must reach the horsies primary. A transaction that you opened `READ ONLY`, or one on a replica,
    meets `25006` at every retry."""

    code: ClassVar[TaskSendInErrorCode] = TaskSendInErrorCode.STATEMENT_FAILED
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
class TaskSendInRowRefused:
    '''The row does not fit the statement (`detail`): a defect of the reader
    of the row, or of the statement. The statement may have written: roll
    the transaction back.'''

    code: ClassVar[TaskSendInErrorCode] = TaskSendInErrorCode.ROW_REFUSED
    database: str
    detail: str
    message: str = field(repr=False)
    transaction_after: CallerTransactionAfter
    retry: SendInRetry

    def failure_cause(self) -> BaseException | NoCause:
        '''The exception of the cause: none, the reader of the row found
        it.'''
        return NoCause()


type TaskSendInCheckError = (
    TaskSendSuppressed
    | TaskSendAsyncContext
    | TaskSendValidationFailed
    | TaskSendPayloadTooLarge
    | TaskSendInAppDatabaseNotDeclared
    | TaskSendInTransactionNotUsable
    | TaskSendInHandleConnectFailed
)
"""The errors of a send in the caller's transaction before any statement:
the caller's transaction is unchanged."""


type TaskSendInStatementError[T, C] = (
    TaskSendInReleaseLineNewer
    | TaskSendInReleaseLineSuperseded
    | TaskSendInReleaseLineNotYetAdvanced
    | TaskSendInReleaseLineMigrationFailed
    | TaskSendInTransactionOnOtherDatabase
    | TaskSendInRefused[T, C]
    | TaskSendInHorsiesSchemaMissing
    | TaskSendInReleaseLineNotRead
    | TaskSendInStatementFailed
    | TaskSendInRowRefused
)
"""The errors of a send in the caller's transaction after its statement
ran."""


type TaskSendInError[T, C] = TaskSendInCheckError | TaskSendInStatementError[T, C]
"""Why a send in the caller's transaction did not return `Queued`. `T` and
`C` are the ok and the error code types of the task function, as the
refused command id carries them.

The four send classes (`TaskSendSuppressed`, `TaskSendAsyncContext`,
`TaskSendValidationFailed`, `TaskSendPayloadTooLarge`) come before any
statement: the caller's transaction is unchanged, and the same send is
refused again (`TaskSendAsyncContext`: use `send_in_async`). Every class has
`code`, `message` and `failure_cause()`; the classes of this module also
have `transaction_after` and `retry`."""


@dataclass(frozen=True, slots=True)
class CommandReadAsyncContext:
    '''The blocking `command_result` ran on a thread that runs an event loop.
    Nothing was read: use `command_result_async`.'''

    code: ClassVar[CommandReadErrorCode] = CommandReadErrorCode.ASYNC_CONTEXT
    message: str
    retry: SendInRetry = SendInRetry.USE_ASYNC_FORM

    def failure_cause(self) -> BaseException | NoCause:
        '''The exception of the cause: none, a check found it.'''
        return NoCause()


@dataclass(frozen=True, slots=True)
class CommandReadHandleConnectFailed:
    """The app's handle could not connect, or the core of this process could
    not run the call. Nothing was read. `retry` is `WHEN_CAUSE_CLEARS` when
    the cause may clear, else `NEVER`."""

    code: ClassVar[CommandReadErrorCode] = CommandReadErrorCode.HANDLE_CONNECT_FAILED
    message: str
    retry: SendInRetry

    def failure_cause(self) -> BaseException | NoCause:
        """The exception of the cause: none; the message holds the core's
        text."""
        return NoCause()


@dataclass(frozen=True, slots=True)
class CommandReadFailed:
    '''The read of the answer failed. `retry` is `WHEN_CAUSE_CLEARS` when the
    cause may clear, else `NEVER`.'''

    code: ClassVar[CommandReadErrorCode] = CommandReadErrorCode.READ_FAILED
    message: str
    retry: SendInRetry

    def failure_cause(self) -> BaseException | NoCause:
        """The exception of the cause: none; the message holds the core's
        text."""
        return NoCause()


@dataclass(frozen=True, slots=True)
class CommandAnswerUnreadable:
    '''The stored answer of `command_id` does not decode (`detail`): a defect
    of the stored row or of the reader. Not retryable.'''

    code: ClassVar[CommandReadErrorCode] = CommandReadErrorCode.ANSWER_UNREADABLE
    command_id: UUID
    detail: str
    message: str = field(repr=False)
    retry: SendInRetry = SendInRetry.NEVER

    def failure_cause(self) -> BaseException | NoCause:
        '''The exception of the cause: none, the reader found it.'''
        return NoCause()


type CommandReadError = (
    CommandReadAsyncContext
    | CommandReadHandleConnectFailed
    | CommandReadFailed
    | CommandAnswerUnreadable
)
"""Why the answer of a command could not be read. Every class has `code`,
`message`, `retry` and `failure_cause()`."""


@dataclass(frozen=True, slots=True)
class CommandIdNotAUuid:
    '''The text does not read as a UUID.'''

    message: str


@dataclass(frozen=True, slots=True)
class CommandIdNotCanonical:
    '''The text reads as a UUID and is not its canonical text: 36 lowercase
    characters, hyphenated.'''

    message: str


@dataclass(frozen=True, slots=True)
class CommandIdNotVersion7:
    '''The UUID is of version `version`, not 7.'''

    version: int
    message: str


type CommandIdInvalid = CommandIdNotAUuid | CommandIdNotCanonical | CommandIdNotVersion7
"""Why a text is not a command id."""
