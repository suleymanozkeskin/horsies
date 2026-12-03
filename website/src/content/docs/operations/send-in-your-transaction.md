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
from typing import Any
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
    def __init__(self, error: TaskSendInError[Any, Any]) -> None:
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

A `Session` user passes `session.connection()`. The connection needs an open transaction (`engine.begin()`, `connection.begin()`, or a `Session` that has begun one). `session.connection()` begins the session's transaction itself, so `NO_OPEN_TRANSACTION` never refuses a `Session`: your code owns the commit of that transaction.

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

A `connection.transaction()` block holds the send also on a connection in autocommit mode.

On psycopg 3, directly or under SQLAlchemy, the statement runs unnamed on the psycopg connection (`prepare=False`), so a PgBouncer transaction pool serves it. Under SQLAlchemy over asyncpg the statement runs through the dialect, which prepares a named statement and caches it on the connection. Behind PgBouncer in transaction mode, set `prepared_statement_cache_size=0` on the engine URL and a `prepared_statement_name_func` that gives unique names (see SQLAlchemy's asyncpg dialect), or run PgBouncer 1.21 or later with `max_prepared_statements` above 0. horsies does not check this setting.

| Connection | Blocking form | Async form |
|------------|---------------|------------|
| SQLAlchemy | `Connection` over psycopg 3 (psycopg2 is not tested) | `AsyncConnection` over psycopg 3 or asyncpg |
| psycopg 3 | `psycopg.Connection` | `psycopg.AsyncConnection` |

**Django.** Pass the psycopg 3 connection of Django (`django.db.connection.connection`, after `ensure_connection()`) inside `transaction.atomic()`. Django turns autocommit off and sends no `BEGIN`, so before the block's first statement the connection is `IDLE`: a send as the first statement of the block is `NO_OPEN_TRANSACTION`. Send after the block's first write; the connection is then `INTRANS` and holds the send.

A cancelled `send_in_async` (`CancelledError` while the statement runs) may have run the statement: roll your transaction back.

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
        case Ok(answer):
            pass
        case Err(read_error):
            return f"not read: {read_error}"
    match answer:
        case CommandApplied(applied):
            match applied:
                case TaskEnqueued(handle):
                    return f"enqueued as {handle.task_id}"
                case TaskKeyReplayed(handle):
                    return f"the key's first task {handle.task_id}"
        case CommandRefused(refused):
            match refused:
                case TaskKeyConflict(holder_task_id=holder):
                    return f"the key holds task {holder}"
                case TaskRetentionClassNotRegistered(class_key=key):
                    return f"class {key} not registered"
        case CommandPending():
            return "pending"
        case CommandNotRecorded():
            return "not recorded"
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
| `CommandReadAsyncContext(message)` | The blocking `command_result` ran on a thread that runs an event loop | `USE_ASYNC_FORM`: use `command_result_async` |
| `CommandReadHandleConnectFailed(message, retry)` | The app's handle could not connect, or the core of the process could not run the call | `WHEN_CAUSE_CLEARS` or `NEVER` |
| `CommandReadFailed(message, retry)` | The read failed | `WHEN_CAUSE_CLEARS` or `NEVER` |
| `CommandAnswerUnreadable(command_id, detail)` | The stored answer does not decode | `NEVER` |

Each class has `code` (a `CommandReadErrorCode`), `message`, `retry` (a `SendInRetry`) and `failure_cause()`.

## Errors

`TaskSendInError[T, C]` is a closed union; `T` and `C` are the types of the task function, which the refused command id carries. Every class has `code`, `message` and `failure_cause()`: a `TaskSendIn...` class has a `TaskSendInErrorCode`, and the four `TaskSend...` classes keep their `TaskSendErrorCode`, whose text is the same. Each `TaskSendIn...` class also states your transaction after it (`transaction_after`, a `CallerTransactionAfter`) and its retry rule (`retry`, a `SendInRetry`).

| Class | Cause | Your transaction after it | Retry |
|-------|-------|---------------------------|-------|
| `TaskSendSuppressed` | Sends are suppressed in this process | No statement ran | No |
| `TaskSendAsyncContext` | The blocking `send_in` ran on a thread that runs an event loop | No statement ran | Use `send_in_async` |
| `TaskSendValidationFailed` | The input, an option or the key was refused | No statement ran | No |
| `TaskSendPayloadTooLarge` | The input is over `payload.reject_bytes` | No statement ran | No |
| `TaskSendInAppDatabaseNotDeclared(database, declared)` | `AppConfig.app_databases` has no entry `database` | `UNCHANGED` | `NEVER` |
| `TaskSendInTransactionNotUsable(database, reason)` | The connection cannot hold the statement (`reason`, below) | `UNCHANGED` | `NEVER` |
| `TaskSendInHandleConnectFailed(message, retry)` | The app's handle could not connect, install the schema, check the client family or read the installation id (also its second read after a statement found another id; that statement wrote nothing) | `UNCHANGED` | `WHEN_CAUSE_CLEARS` or `NEVER` |
| `TaskSendInReleaseLineNewer(stored, own_line, seen)` | The database is at a release line above this build's | `USABLE_NOTHING_WRITTEN`; `ABORTED` when `seen` is `MissingFunction` | `NEVER` for this build |
| `TaskSendInReleaseLineSuperseded(own_line, to_line, seen)` | An advance away from this build's line is migrating | `USABLE_NOTHING_WRITTEN`; `ABORTED` when `seen` is `MissingFunction` | `NEVER` for this build |
| `TaskSendInReleaseLineNotYetAdvanced(stored, own_line)` | The database does not admit this build's line yet | `USABLE_NOTHING_WRITTEN` | `AFTER_LINE_SETTLES` |
| `TaskSendInReleaseLineMigrationFailed(from_line, to_line, own_line, version, sqlstate, failure, failed_at)` | An advance from a line below this build's line migrates, and the stored line records a migration of it that failed for good. The statement of the send returns the record with its refusal, in the caller's snapshot, so the call reads nothing more | `USABLE_NOTHING_WRITTEN` | `NEVER`: fix the cause that `version`, `sqlstate` and `failure` name, then run `horsies upgrade` with a build of `to_line` |
| `TaskSendInTransactionOnOtherDatabase(database, expected, found)` | Your transaction runs on a horsies database of another installation | `USABLE_NOTHING_WRITTEN` | `NEVER` |
| `TaskSendInRefused(command_id, TaskKeyConflict(holder_task_id))` | The idempotency key holds another command's task | `USABLE_ANSWER_WRITTEN`: a commit records the refusal under `command_id` | `NEVER` |
| `TaskSendInRefused(command_id, TaskRetentionClassNotRegistered(class_key))` | The database has no class row for the send's retention | `USABLE_NOTHING_WRITTEN`: `command_result(command_id)` reads `CommandNotRecorded()` | `IN_NEW_TRANSACTION`: send again in a new transaction once the class is registered |
| `TaskSendInHorsiesSchemaMissing(database, sql_state)` | `42883` or `42P01`: no horsies schema, a schema older than this build, or a `search_path` that does not reach it | `ABORTED`: roll back | `NEVER` |
| `TaskSendInReleaseLineNotRead(database, sql_state, message)` | `42883` or `42P01`, and the read of the stored line on the app's handle failed | `ABORTED` | `WHEN_CAUSE_CLEARS` or `NEVER` |
| `TaskSendInStatementFailed(database, sql_state, driver_error)` | Any other driver error | `ABORTED` | `WHOLE_TRANSACTION` for class `40` and `08`, for the server shutdown states `57P01`, `57P02` and `57P03`, for the answers of a server for its own state (`25006`, a server that takes no writes during a failover; `25P03`; `58030`), and for a lost connection (`ConnectionLostSqlState`); else `DRIVER_RULE`. After `25006`, close that connection before the retry (SQLAlchemy `Connection.invalidate()`, psycopg `connection.close()`): a pool keeps it, and the retry must reach the horsies primary. A transaction that you opened `READ ONLY`, or one on a replica, meets `25006` at every retry |
| `TaskSendInRowRefused(database, detail)` | The statement gave a row that does not fit it | `MAY_HAVE_WRITTEN`: roll back | `NEVER` |

Retry means: run your whole transaction again. The send never sends again inside the call.

`sql_state` of `TaskSendInStatementFailed` is one of:

| `sql_state` | When |
|-------------|------|
| `ServerSqlState(code)` | The driver gave a SQLSTATE. psycopg's `Error.sqlstate`; through SQLAlchemy the driver error (`DBAPIError.orig`): `sqlstate` for asyncpg, `pgcode` for psycopg2 |
| `MalformedSqlState(text)` | The driver gave a code that is not five ASCII digits or uppercase letters |
| `ConnectionLostSqlState()` | No SQLSTATE, and the driver reports its connection gone: psycopg `connection.closed`, or SQLAlchemy `DBAPIError.connection_invalidated`. The server rolled the transaction back |
| `NoSqlState()` | No SQLSTATE, and the connection is not known to be gone |

A server that ends the session with an error code gives that code: after `pg_terminate_backend` psycopg reports `57P01` (`ServerSqlState`, `WHOLE_TRANSACTION`, as for a lost connection). `57014` (query canceled) is not a lost connection and keeps `DRIVER_RULE`.

<!-- members: TransactionNotUsableReason -->
| `reason` | Connection |
|----------|------------|
| `NO_OPEN_TRANSACTION` | No open transaction: SQLAlchemy `in_transaction()` is false (autobegin would start a transaction that you may never commit); psycopg `IDLE` outside autocommit, or `ACTIVE` (another command runs) |
| `FAILED_TRANSACTION` | The transaction failed: psycopg `INERROR` (also under SQLAlchemy), or a SQLAlchemy transaction that is no longer active. Through SQLAlchemy over asyncpg or psycopg2, a failed transaction gives `TaskSendInStatementFailed` with `25P02` instead |
| `AUTOCOMMIT` | Each statement commits at once: SQLAlchemy isolation level `AUTOCOMMIT`; psycopg autocommit with no `transaction()` block |
| `AUTOCOMMIT_NOT_READABLE` | The SQLAlchemy driver connection has no `autocommit` flag |
| `NOT_CONNECTED` | The connection is closed, or a SQLAlchemy connection was invalidated (its server connection is gone) |
| `NOT_POSTGRESQL` | The SQLAlchemy dialect is not `postgresql`, or the value is not a supported connection |
| `RESULT_NOT_TEXT` | Not given by the Python client |

## What the Statement Does

In order, and nothing is written before the first two checks pass:

1. The release-line fence. While the advance migrations away from this build's line run, the send is `TaskSendInReleaseLineSuperseded`.
2. The installation id of the database against the id that the app's handle read.
3. The command id is new.
4. The retention class of the send is registered.
5. The send itself, as a plain send does it, with the command id as the task id.

Every answer is a returned row, never an SQL error, so a refusal leaves your transaction usable.

Before the statement, the app's handle installs the schema once (by its schema mode) and reads the installation id, on its own connections: never in your transaction.

## Semantics

**Isolation.** Under `READ COMMITTED` the claim of a key reads committed state again, up to 3 rounds. Under `REPEATABLE READ` and `SERIALIZABLE`, a key that another transaction commits after your snapshot fails the statement with `40001` (`TaskSendInStatementFailed`, retry `WHOLE_TRANSACTION`); the retry answers the key replay or the key conflict. Under `SERIALIZABLE`, `40001` can also come at your `COMMIT`, outside the call.

**Locks.** A keyed send that claims a new key holds that reservation until your transaction ends: another send of the key waits for your commit or rollback. A send that replays a key or is refused by it holds the found reservation `FOR KEY SHARE`: the end of the key's task and other sends of the key do not wait for it. A later claim that deletes an expired reservation of the key still waits for your transaction. Your own `lock_timeout` and `statement_timeout` bound the wait of your send; horsies sets none in your transaction. A plain `send` of a key that your transaction claimed waits up to its caller deadline (`PostgresConfig.pool_timeout_seconds`), then fails with a retryable error.

**Release line.** The fence holds `ACCESS SHARE` on `horsies_release_line` until your transaction ends. A release-line transition waits for your transaction, and while it waits, every writer of the fleet queues behind it. Keep transactions that send short.

**Time.** The due time of a delayed send counts from the statement, not from your commit. `good_until` is absolute. A worker claims the task only after your commit, so the queue wait of the task includes the rest of your transaction.

**Wake-up.** The insert of the task stores the wake-up of the workers in your transaction (`horsies_notice_outbox`); your transaction runs no `NOTIFY`. After the send, the app's handle reads the status of your transaction: when it reads your commit, it sends the wake-up, a few round trips after the commit. A rollback leaves no wake-up. The handle reads for at most 5 s after the send, and watches at most 1024 transactions at once. A commit that it does not read (for example a prepared transaction that waits for `COMMIT PREPARED`) gets its wake-up from the next drain of any horsies process: at most `notify_poll_interval_ms` later while a worker runs.

**Database role.** The statement runs as the role of your connection. That role needs the same privileges on the horsies functions and tables as the role of the app's own database URL. The insert of the task also needs `SELECT` and `INSERT` on `horsies_notice_outbox` and `horsies_notice_overflow`, and `USAGE` on the sequence `horsies_notice_outbox_id`.

**Installation id.** The app's handle reads the installation id once, and keeps it. After `horsies installation reset` (for a database restored from a dump of another one), the statement of the next send finds the new id and writes nothing. The handle then reads its own id again. When its database stores the id that the statement found, the handle keeps that id, and the send runs its statement once more in your transaction, on the new id. You do not restart the producers. The send ends with `TaskSendInTransactionOnOtherDatabase` only when the handle's database stores another id (your transaction is on another database), or when a second reset comes between the two statements. When the second read fails, the send ends with `TaskSendInHandleConnectFailed` (nothing written; `retry` tells whether the cause can clear).

**Answer rows.** A key replay and a key conflict each write one row of `horsies_command_answers`; a send that enqueued has the task row as its answer. An answer row expires after the retention period of the send's class, and the reaper deletes it. The table holds about (key replays + key conflicts per second) × the class period rows. It never expires for the `forever` class: there each replay and each conflict adds one row for good.

**Task bodies.** A worker child builds the app from the app's config, so the broker of a task body declares the same app databases. Send a follow-up with an idempotency key made from the task's own id (`TaskRuntime.task_id` of a `TaskRuntime` first parameter: the same on every attempt): after a crash between your commit and the end of the task, the retried body gets `TaskKeyReplayed`, not a second follow-up. Only the same input replays: a retried body that sends another input under the same key gets `TaskSendInRefused` with `TaskKeyConflict`.

**Retention classes.** The schema install of the app's handle registers the class of each period in `retention.retention_periods`. The statement reads the classes in its snapshot: under `REPEATABLE READ` and `SERIALIZABLE` that is your transaction's snapshot, so a class that the handle's first install registers after your snapshot is not seen, and the send is `TaskSendInRefused` with `TaskRetentionClassNotRegistered`. Install the schema on the app's handle at startup, before the first transaction that sends: `await app.install_schema_async()` (or `app.install_schema()`; see [Install at Startup](/horsies/configuration/broker-config/#install-at-startup)).

**The first send of a process.** Without the startup call, it installs the schema on the handle's own connections while your transaction stays open. If your transaction already holds locks on horsies tables, the install waits for them up to its own lock wait, then the send is `TaskSendInHandleConnectFailed`. The startup call `app.install_schema_async()` avoids it.

**Trace carrier.** With `OtelTracing`, the task stores the carrier of your current OpenTelemetry context, as `rerun_task_in` does. The send opens no span.

## Things to Avoid

**Do not commit after an error whose `transaction_after` is `ABORTED` or `MAY_HAVE_WRITTEN`.** Roll back, then run the transaction again by the retry rule.

**Do not pass a connection with no open transaction.** The send refuses it with `NO_OPEN_TRANSACTION` instead of starting a transaction that may never commit.
