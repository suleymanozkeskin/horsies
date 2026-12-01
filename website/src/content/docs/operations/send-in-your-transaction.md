---
title: Send in Your Transaction
section: python
summary: send_in and send_in_async - send a task inside a transaction that the caller owns, on a SQLAlchemy or psycopg 3 connection, so the task commits or rolls back with the caller's own writes; declare the app database, read the command's answer after the commit with command_result, and handle TaskSendInError.
related: [rerun-in-your-transaction, atomic-enqueue-and-topology, deployment-topology, ../tasks/sending-tasks, ../configuration/app-config]
tags: [operations, send_in, send_in_async, AppTransaction, app_databases, SameAsHorsiesDatabase, command_result, Queued, CommandResult, TaskSendInError, transaction]
---

# Send in Your Transaction

`send_in` writes the task with one statement inside a transaction that your code owns. The task commits with your own writes, or rolls back with them. The call commits nothing, rolls back nothing and changes no setting of your transaction.

| Call | What it does |
|------|--------------|
| `task.send_in(AppTransaction(connection, database="core"), **inputs)` | Sends the task in the open transaction of `connection`; returns `Ok(Queued(command_id))` |
| `await task.send_in_async(AppTransaction(connection, database="core"), **inputs)` | The same on an async connection |
| `app.command_result(command_id)` / `await app.command_result_async(command_id)` | Reads the answer of the command after your commit |
| `task.parse_command_id(text)` | Reads a stored command id back |

The id of the command is the id of the task that the send creates. Before your commit, and after a rollback, the answer is `CommandNotRecorded()`.

The horsies tables must be in the database of your transaction: the app database is the horsies database itself (`SameAsHorsiesDatabase()`). A transaction on a database without the horsies schema gets `TaskSendInHorsiesSchemaMissing`; a transaction on another horsies database gets `TaskSendInTransactionOnOtherDatabase`. The costs of this topology are on [Deployment Topology](/horsies/operations/deployment-topology/).

## Declare the App Database

`AppConfig.app_databases` names each database whose transactions a send joins. A name is 1 to 63 bytes of `[a-z][a-z0-9_]*`; an app declares at most 64. Another name or count is refused with `HRS-235` (`CONFIG_INVALID_APP_DATABASES`). With no entry, every send in a transaction is `TaskSendInAppDatabaseNotDeclared`.

```python
from datetime import timedelta

from pydantic import SecretStr

from horsies import (
    AppConfig, Horsies, Ok, OutageTolerance, PostgresConfig, Result, SameAsHorsiesDatabase, TaskError,
)

app = Horsies(
    AppConfig(
        database=PostgresConfig(database_url=SecretStr("postgresql://app@db/shop")),
        database_outage_tolerance=OutageTolerance.none(),
        idempotency_key_horizon=timedelta(days=3),
        app_databases={"core": SameAsHorsiesDatabase()},
    )
)


@app.task("send_receipt")
def send_receipt(*, order_id: int) -> Result[None, TaskError]:
    return Ok(None)
```

## Send in a SQLAlchemy Transaction

```python
from uuid import UUID

from sqlalchemy import Column, Integer, MetaData, Table, Text, insert
from sqlalchemy.ext.asyncio import AsyncEngine

from horsies import AppTransaction, Err, Queued, TaskKeyConflict, TaskSendInError, TaskSendInRefused

metadata = MetaData()
orders = Table("orders", metadata, Column("id", Integer, primary_key=True))
order_commands = Table("order_commands", metadata, Column("order_id", Integer), Column("command", Text))


class DuplicateOrder(Exception):
    def __init__(self, holder: UUID) -> None:
        super().__init__(f"the key holds task {holder}")


class SendFailed(Exception):
    def __init__(self, error: TaskSendInError) -> None:
        super().__init__(repr(error))


async def place_order(engine: AsyncEngine, order_id: int) -> None:
    async with engine.begin() as connection:
        await connection.execute(insert(orders).values(id=order_id))
        match await send_receipt.send_in_async(
            AppTransaction(connection, database="core"),
            order_id=order_id,
        ):
            case Ok(Queued(command_id=command_id)):
                await connection.execute(
                    insert(order_commands).values(order_id=order_id, command=str(command_id)),
                )
            case Err(TaskSendInRefused(refusal=TaskKeyConflict(holder_task_id=holder))):
                raise DuplicateOrder(holder)  # leaving the block rolls back
            case Err(error):
                raise SendFailed(error)
```

A `Session` user passes `session.connection()`. The connection needs an open transaction (`engine.begin()`, `connection.begin()`, or a `Session` that has begun one).

## Send in a psycopg 3 Transaction

```python
import psycopg


def place_order_blocking(order_id: int) -> None:
    with psycopg.connect("postgresql://app@db/shop") as connection:
        with connection.transaction():
            connection.execute("INSERT INTO orders (id) VALUES (%s)", (order_id,))
            match send_receipt.send_in(AppTransaction(connection, database="core"), order_id=order_id):
                case Ok(Queued(command_id=command_id)):
                    ...
                case Err(error):
                    raise SendFailed(error)
```

A `connection.transaction()` block holds the send also on a connection in autocommit mode. On psycopg the statement runs unnamed (`prepare=False`), so a PgBouncer transaction pool serves it. On SQLAlchemy it runs as the engine's driver runs every statement: the prepared statement settings of that driver apply.

| Connection | Blocking form | Async form |
|------------|---------------|------------|
| SQLAlchemy | `Connection`, any PostgreSQL driver | `AsyncConnection` (psycopg, asyncpg) |
| psycopg 3 | `psycopg.Connection` | `psycopg.AsyncConnection` |

## Send with Options

`with_options(...)` takes the options of a plain send: `good_until`, `idempotency_key`, `retention`, `delay_seconds`.

```python
def place_order_once(connection: psycopg.Connection, order_id: int) -> None:
    with connection.transaction():
        match send_receipt.with_options(idempotency_key=f"receipt-{order_id}").send_in(
            AppTransaction(connection, database="core"),
            order_id=order_id,
        ):
            case Ok(queued):
                print(f"command {queued.command_id}")
            case Err(error):
                raise SendFailed(error)
```

## Read the Answer

```python
from horsies import (
    CommandApplied, CommandNotRecorded, CommandPending, CommandRefused,
    TaskEnqueued, TaskKeyReplayed, TaskRetentionClassNotRegistered,
)


def receipt_answer(text: str) -> str:
    match send_receipt.parse_command_id(text):
        case Ok(command_id):
            pass
        case Err(invalid):
            return f"not a command id: {invalid}"
    match app.command_result(command_id):
        case Ok(CommandApplied(TaskEnqueued(handle))):
            return f"enqueued as {handle.task_id}"
        case Ok(CommandApplied(TaskKeyReplayed(handle))):
            return f"the key's first task {handle.task_id}"
        case Ok(CommandRefused(TaskKeyConflict(holder_task_id=holder))):
            return f"the key holds task {holder}"
        case Ok(CommandRefused(TaskRetentionClassNotRegistered(class_key=key))):
            return f"class {key} not registered"
        case Ok(CommandPending()):
            return "pending"
        case Ok(CommandNotRecorded()):
            return "not recorded"
        case Err(read_error):
            return f"not read: {read_error}"
```

| Answer | Meaning |
|--------|---------|
| `CommandApplied(TaskEnqueued(handle))` | The send created the task; `handle.task_id` is the command id |
| `CommandApplied(TaskKeyReplayed(handle))` | The idempotency key held a task with the same command; `handle` reads that first task |
| `CommandRefused(TaskKeyConflict(holder_task_id))` | The key holds another command's task. The send wrote only this answer |
| `CommandRefused(TaskRetentionClassNotRegistered(class_key))` | Not given by a send in the horsies database: that send writes nothing for it and answers `CommandNotRecorded()` |
| `CommandPending()` | Not given by a send in the horsies database |
| `CommandNotRecorded()` | Your transaction has not committed, it rolled back, the send wrote nothing, or the answer is past its retention |

`CommandNotRecorded()` is final only after your session has ended on the server. After a lost reply to your `COMMIT`, `command_result` tells whether the transaction committed.

`str(command_id)` is the canonical UUID text. Store it with your rows, and read it back with the task function: `send_receipt.parse_command_id(text)` gives `Ok(command_id)`, or `Err` with `CommandIdNotAUuid`, `CommandIdNotCanonical` or `CommandIdNotVersion7(version)`.

`CommandReadError`:

| Class | When | Retry |
|-------|------|-------|
| `CommandReadAsyncContext` | The blocking `command_result` ran on a thread that runs an event loop | Use `command_result_async` |
| `CommandReadHandleConnectFailed(message, retryable)` | The app's handle could not connect, or the core of the process could not run the call | `retryable` |
| `CommandReadFailed(message, retryable)` | The read failed | `retryable` |
| `CommandAnswerUnreadable(command_id, detail)` | The stored answer does not decode | No |

## Errors

`TaskSendInError` is a closed union. Each `TaskSendIn...` class states your transaction after it (`transaction_after`, a `CallerTransactionAfter`) and its retry rule (`retry`, a `SendInRetry`).

| Class | Cause | Your transaction after it | Retry |
|-------|-------|---------------------------|-------|
| `TaskSendSuppressed` | Sends are suppressed in this process | No statement ran | No |
| `TaskSendAsyncContext` | The blocking `send_in` ran on a thread that runs an event loop | No statement ran | Use `send_in_async` |
| `TaskSendValidationFailed` | The input, an option or the key was refused | No statement ran | No |
| `TaskSendPayloadTooLarge` | The input is over `payload.reject_bytes` | No statement ran | No |
| `TaskSendInAppDatabaseNotDeclared(database, declared)` | `AppConfig.app_databases` has no entry `database` | `UNCHANGED` | `NEVER` |
| `TaskSendInTransactionNotUsable(database, reason)` | The connection cannot hold the statement (`reason`, below) | `UNCHANGED` | `NEVER` |
| `TaskSendInHandleConnectFailed(message, retry)` | The app's handle could not connect, install the schema, check the client family or read the installation id | `UNCHANGED` | `WHEN_CAUSE_CLEARS` or `NEVER` |
| `TaskSendInReleaseLineAdvanced(stored, own_line, seen)` | The database admits a newer release line than this build's | `USABLE_NOTHING_WRITTEN`; `ABORTED` when `seen` is `MissingFunction` | `NEVER` for this build |
| `TaskSendInReleaseLineNotYetAdvanced(stored, own_line)` | The database does not admit this build's line yet | `USABLE_NOTHING_WRITTEN` | `AFTER_LINE_SETTLES` |
| `TaskSendInTransactionOnOtherDatabase(database, expected, found)` | Your transaction runs on a horsies database of another installation | `USABLE_NOTHING_WRITTEN` | `NEVER` |
| `TaskSendInRefused(command_id, TaskKeyConflict(holder_task_id))` | The idempotency key holds another command's task | `USABLE_ANSWER_WRITTEN`: a commit records the refusal under `command_id` | `NEVER` |
| `TaskSendInRefused(command_id, TaskRetentionClassNotRegistered(class_key))` | The database has no class row for the send's retention | `USABLE_NOTHING_WRITTEN` | `IN_NEW_TRANSACTION`, once the class is registered |
| `TaskSendInHorsiesSchemaMissing(database, sql_state)` | `42883` or `42P01`: no horsies schema, a schema older than this build, or a `search_path` that does not reach it | `ABORTED`: roll back | `NEVER` |
| `TaskSendInReleaseLineNotRead(database, sql_state, message)` | `42883` or `42P01`, and the read of the stored line on the app's handle failed | `ABORTED` | `WHEN_CAUSE_CLEARS` or `NEVER` |
| `TaskSendInStatementFailed(database, sql_state, driver_error)` | Any other driver error | `ABORTED` | `WHOLE_TRANSACTION` for class `40` and `08`; else `DRIVER_RULE` |
| `TaskSendInRowRefused(database, detail)` | The statement gave a row that does not fit it | `MAY_HAVE_WRITTEN`: roll back | `NEVER` |

Retry means: run your whole transaction again. The send never sends again inside the call.

`sql_state` of `TaskSendInStatementFailed` is `ServerSqlState(code)`, `MalformedSqlState(text)`, or `NoSqlState()` when the error did not come from a server reply. The SQLSTATE is read from psycopg's `Error.sqlstate`, and through SQLAlchemy from the driver error (`DBAPIError.orig`): `sqlstate` for psycopg and asyncpg, `pgcode` for psycopg2.

<!-- members: TransactionNotUsableReason -->
| `reason` | Connection |
|----------|------------|
| `NO_OPEN_TRANSACTION` | No open transaction: SQLAlchemy `in_transaction()` is false (autobegin would start a transaction that you may never commit); psycopg `IDLE` outside autocommit, or `ACTIVE` (another command runs) |
| `FAILED_TRANSACTION` | The transaction failed: psycopg `INERROR`, or a SQLAlchemy transaction that is no longer active. Through SQLAlchemy over asyncpg, a failed transaction gives `TaskSendInStatementFailed` with `25P02` instead |
| `AUTOCOMMIT` | Each statement commits at once: SQLAlchemy isolation level `AUTOCOMMIT`; psycopg autocommit with no `transaction()` block |
| `AUTOCOMMIT_NOT_READABLE` | The SQLAlchemy driver connection has no `autocommit` flag |
| `NOT_CONNECTED` | The connection is closed |
| `NOT_POSTGRESQL` | The SQLAlchemy dialect is not `postgresql`, or the value is not a supported connection |
| `RESULT_NOT_TEXT` | Not given by the Python client |

## What the Statement Does

In order, and nothing is written before the first two checks pass:

1. The release-line fence. While the advance migrations away from this build's line run, the send is `TaskSendInReleaseLineAdvanced`.
2. The installation id of the database against the id that the app's handle read.
3. The command id is new.
4. The retention class of the send is registered.
5. The send itself, as a plain send does it, with the command id as the task id.

Every answer is a returned row, never an SQL error, so a refusal leaves your transaction usable.

Before the statement, the app's handle installs the schema once (by its schema mode) and reads the installation id, on its own connections: never in your transaction.

## Semantics

**Isolation.** Under `READ COMMITTED` the claim of a key reads committed state again, up to 3 rounds. Under `REPEATABLE READ` and `SERIALIZABLE`, a key that another transaction commits after your snapshot fails the statement with `40001` (`TaskSendInStatementFailed`, retry `WHOLE_TRANSACTION`); the retry answers the key replay or the key conflict. Under `SERIALIZABLE`, `40001` can also come at your `COMMIT`, outside the call.

**Locks.** A keyed send that claims a new key holds that reservation until your transaction ends: another send of the key waits for your commit or rollback. A send that replays a key or is refused by it holds the found reservation `FOR KEY SHARE`. Your own `lock_timeout` and `statement_timeout` bound the wait; horsies sets none in your transaction.

**Release line.** The fence holds `ACCESS SHARE` on `horsies_release_line` until your transaction ends. A release-line transition waits for your transaction, and while it waits, every writer of the fleet queues behind it. Keep transactions that send short.

**Time.** The due time of a delayed send counts from the statement, not from your commit. `good_until` is absolute. A worker claims the task only after your commit.

**Wake-up.** The insert of the task notifies the workers at your commit. A transaction that ran `NOTIFY` cannot `PREPARE TRANSACTION`: a two-phase commit fails at `PREPARE`.

**Database role.** The statement runs as the role of your connection. That role needs the same privileges on the horsies functions and tables as the role of the app's own database URL.

**Installation id.** The app's handle reads the installation id once, and keeps it until the process restarts. After `horsies installation reset` (for a database restored from a dump of another one), restart every producer: until then its sends are `TaskSendInTransactionOnOtherDatabase`.

**Answer rows.** A key replay and a key conflict each write one row of `horsies_command_answers`; a send that enqueued has the task row as its answer. An answer row expires after the retention period of the send's class. It never expires for the `forever` class.

**Task bodies.** Send a follow-up with an idempotency key made from the task's own id: after a crash between your commit and the end of the task, the retried body gets `TaskKeyReplayed`, not a second follow-up.

**Trace carrier.** With `OtelTracing`, the task stores the carrier of your current OpenTelemetry context, as `rerun_task_in` does. The send opens no span.

## Things to Avoid

**Do not commit after an error whose `transaction_after` is `ABORTED` or `MAY_HAVE_WRITTEN`.** Roll back, then run the transaction again by the retry rule.

**Do not pass a connection with no open transaction.** The send refuses it with `NO_OPEN_TRANSACTION` instead of starting a transaction that may never commit.
