"""The values of a send in the caller's transaction and of the answer of a
command.

- `AppTransaction(connection, database=...)`: the caller's open transaction,
  on the app database `database` (an `AppConfig.app_databases` entry).
- `send_in` / `send_in_async` return `Ok(Queued(command_id))`, or
  `Err(TaskSendInError)`.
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
from typing import TYPE_CHECKING, Any, Protocol
from uuid import UUID

import psycopg
from sqlalchemy import Connection
from sqlalchemy.ext.asyncio import AsyncConnection

from horsies._catalog.send_in import (
    CallerTransactionAfter,
    SendInRetry,
    TransactionNotUsableReason,
)
from horsies._catalog.task_send_errors import (
    TaskSendAsyncContext,
    TaskSendPayloadTooLarge,
    TaskSendSuppressed,
    TaskSendValidationFailed,
)
from horsies.core.types.error_detail import NoCause

if TYPE_CHECKING:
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
    '''How the answers of one command kind are built from what the database
    records.'''

    def enqueued(self, task_id: UUID) -> A:
        '''The answer of a command that created the task `task_id`.'''
        ...

    def key_replayed(self, task_id: UUID) -> A:
        '''The answer of a command whose idempotency key held the task
        `task_id` with the same command.'''
        ...

    def key_conflict(self, holder_task_id: UUID) -> R:
        '''The refusal of a command whose idempotency key held
        `holder_task_id` with another command.'''
        ...

    def class_not_registered(self, class_key: str) -> R:
        '''The refusal of a command whose retention class `class_key` was not
        registered.'''
        ...


@dataclass(frozen=True, slots=True)
class CommandId[A, R]:
    """The id of one command: a UUIDv7. For a task send it is the id of the
    task that the send creates. `A` and `R` are the applied and refused
    answers of the command's kind.

    `str(command_id)` is the canonical UUID text; the task function's
    `parse_command_id(text)` restores the typed id. Two ids are equal when
    their UUIDs are."""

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
    nothing; the same command id can be sent in a new transaction once the
    class is registered.'''

    class_key: str


type TaskSendRefused = TaskKeyConflict | TaskRetentionClassNotRegistered
"""The refused answer of a task send."""


@dataclass(frozen=True, slots=True)
class TaskSendInAppDatabaseNotDeclared:
    '''`database` is not an entry of `AppConfig.app_databases`; `declared`
    holds the entries in name order. No statement ran.'''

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
    this process could not run the call. No statement ran. `retry` is
    `WHEN_CAUSE_CLEARS` when the cause may clear, else `NEVER`."""

    message: str
    retry: SendInRetry
    transaction_after: CallerTransactionAfter = CallerTransactionAfter.UNCHANGED

    def failure_cause(self) -> BaseException | NoCause:
        """The exception of the cause: the message holds the core's text."""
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
class TaskSendInReleaseLineAdvanced:
    """The database admits a newer release line (`stored`, the stored line
    as text) than this build's (`own_line`). This build cannot write there."""

    stored: str
    own_line: int
    seen: LineAdvanceSeen
    message: str = field(repr=False)
    transaction_after: CallerTransactionAfter
    retry: SendInRetry


@dataclass(frozen=True, slots=True)
class TaskSendInReleaseLineNotYetAdvanced:
    """The database (`stored`) does not admit this build's release line
    (`own_line`) yet. The statement wrote nothing; the send can succeed after
    the line settles."""

    stored: str
    own_line: int
    message: str = field(repr=False)
    transaction_after: CallerTransactionAfter
    retry: SendInRetry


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
class TaskSendInTransactionOnOtherDatabase:
    """The statement ran on a horsies database of another installation
    (`found`) than the app's handle (`expected`). It wrote nothing."""

    database: str
    expected: UUID
    found: FoundInstallation
    message: str = field(repr=False)
    transaction_after: CallerTransactionAfter
    retry: SendInRetry


@dataclass(frozen=True, slots=True)
class TaskSendInRefused:
    """The statement refused the send (`refusal`). A key conflict wrote only
    its answer (a commit records it); a retention class that is not
    registered wrote nothing. The caller's transaction is usable.
    `command_id` is the id of the refused command: after a commit,
    `command_result` reads a key conflict under it."""

    command_id: UUID
    refusal: TaskSendRefused
    transaction_after: CallerTransactionAfter
    retry: SendInRetry


@dataclass(frozen=True, slots=True)
class TaskSendInHorsiesSchemaMissing:
    """The database of the caller's transaction has no horsies schema, an
    older one, or `search_path` does not reach it (`sql_state`, `42883` or
    `42P01`). The server aborted the transaction: roll it back."""

    database: str
    sql_state: str
    transaction_after: CallerTransactionAfter
    retry: SendInRetry


@dataclass(frozen=True, slots=True)
class TaskSendInReleaseLineNotRead:
    """The statement met a missing function or table (`sql_state`), and the
    read of the stored line on the app's handle failed (`message`): whether
    the schema is missing or the line advanced is not known. The server
    aborted the transaction: roll it back."""

    database: str
    sql_state: str
    message: str
    transaction_after: CallerTransactionAfter
    retry: SendInRetry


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
class NoSqlState:
    '''The driver gave no SQLSTATE: the error did not come from a server
    reply (a lost connection, an encoding error).'''


type DriverSqlState = ServerSqlState | MalformedSqlState | NoSqlState
"""What the caller's driver said about the SQLSTATE of a failed statement."""


@dataclass(frozen=True, slots=True)
class TaskSendInStatementFailed:
    """The caller's driver failed the statement (`driver_error`, with
    `sql_state`). The server aborted the transaction, or the connection is
    gone: roll it back. `retry` is `WHOLE_TRANSACTION` for SQLSTATE class
    `40` (a serialization failure, a deadlock) and `08` (the connection),
    else `DRIVER_RULE`."""

    database: str
    sql_state: DriverSqlState
    driver_error: BaseException = field(repr=False)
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

    database: str
    detail: str
    transaction_after: CallerTransactionAfter
    retry: SendInRetry


type TaskSendInError = (
    TaskSendSuppressed
    | TaskSendAsyncContext
    | TaskSendValidationFailed
    | TaskSendPayloadTooLarge
    | TaskSendInAppDatabaseNotDeclared
    | TaskSendInTransactionNotUsable
    | TaskSendInHandleConnectFailed
    | TaskSendInReleaseLineAdvanced
    | TaskSendInReleaseLineNotYetAdvanced
    | TaskSendInTransactionOnOtherDatabase
    | TaskSendInRefused
    | TaskSendInHorsiesSchemaMissing
    | TaskSendInReleaseLineNotRead
    | TaskSendInStatementFailed
    | TaskSendInRowRefused
)
"""Why a send in the caller's transaction did not return `Queued`.

The four send classes (`TaskSendSuppressed`, `TaskSendAsyncContext`,
`TaskSendValidationFailed`, `TaskSendPayloadTooLarge`) come before any
statement: the caller's transaction is unchanged, and the same send is
refused again (`TaskSendAsyncContext`: use `send_in_async`)."""


@dataclass(frozen=True, slots=True)
class CommandReadAsyncContext:
    '''The blocking `command_result` ran on a thread that runs an event loop.
    Nothing was read: use `command_result_async`.'''

    message: str


@dataclass(frozen=True, slots=True)
class CommandReadHandleConnectFailed:
    """The app's handle could not connect, or the core of this process could
    not run the call. Nothing was read. `retryable` is true when the cause
    may clear."""

    message: str
    retryable: bool


@dataclass(frozen=True, slots=True)
class CommandReadFailed:
    '''The read of the answer failed. `retryable` is true when the cause may
    clear.'''

    message: str
    retryable: bool


@dataclass(frozen=True, slots=True)
class CommandAnswerUnreadable:
    '''The stored answer of `command_id` does not decode (`detail`): a defect
    of the stored row or of the reader. Not retryable.'''

    command_id: UUID
    detail: str


type CommandReadError = (
    CommandReadAsyncContext
    | CommandReadHandleConnectFailed
    | CommandReadFailed
    | CommandAnswerUnreadable
)
"""Why the answer of a command could not be read."""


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
