---
title: Rerun in Your Transaction
section: python
summary: app.rerun_task_in and app.rerun_task_in_async - re-execute a terminal task as a new task, inside a transaction that the caller owns, on a SQLAlchemy or psycopg 3 connection; read the answer of the command after the commit with command_result, and handle RerunInError.
related: [send-in-your-transaction, ../monitoring/action-semantics, ../operations/atomic-enqueue-and-topology, ../configuration/retention-config, ../tasks/sending-tasks, ../observability/tracing]
tags: [operations, rerun, rerun_task_in, rerun_task_in_async, AppTransaction, command_result, RerunCommand, RerunEnqueuePolicy, RerunInError, RerunRefused, history, transaction, tracing]
---

# Rerun in Your Transaction

`app.rerun_task_in` re-executes a terminal task as a new task with a new id. It runs two statements inside a transaction that your code owns. The new task commits with your own writes, or rolls back with them. The call commits nothing, rolls back nothing and changes no setting of your transaction.

| Call | What it does |
|------|--------------|
| `app.rerun_task_in(AppTransaction(connection, database="core"), command, policy)` | Reruns the task in the open transaction of `connection`; returns `Ok(Queued(command_id))` |
| `await app.rerun_task_in_async(AppTransaction(connection, database="core"), command, policy)` | The same on an async connection |
| `app.command_result(command_id)` / `await app.command_result_async(command_id)` | Reads the answer of the command after your commit |
| `app.parse_rerun_command_id(text)` | Reads a stored rerun command id back |

The id of the command is the id of the new task. Before your commit, and after a rollback, the answer is `CommandNotRecorded()`.

A rerun is a command of the same family as [Send in Your Transaction](/horsies/operations/send-in-your-transaction/). The app database, the connection types, the checks of the connection, the transaction states and the retry rules are the same. Which tasks can be rerun, and what each answer means, is on [Task rerun](/horsies/monitoring/action-semantics/#task-rerun).

## Declare the App Database

`AppConfig.app_databases` names each database whose transactions a rerun joins. With no entry, every rerun in a transaction is `RerunInAppDatabaseNotDeclared`. The app database is the horsies database itself (`SameAsHorsiesDatabase()`).

```python
from datetime import timedelta

from pydantic import SecretStr

from horsies import (
    AppConfig, Horsies, OutageTolerance, PostgresConfig, SameAsHorsiesDatabase,
)

app = Horsies(
    AppConfig(
        database=PostgresConfig(database_url=SecretStr("postgresql://app@db/shop")),
        database_outage_tolerance=OutageTolerance.none(),
        idempotency_key_horizon=timedelta(days=3),
        app_databases={"core": SameAsHorsiesDatabase()},
    )
)
```

## Rerun in a SQLAlchemy Transaction

```python
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncEngine

from horsies import (
    AppTransaction, Err, Ok, Queued, RerunCommand, RerunEnqueuePolicy, RerunInError,
)


class RerunFailed(Exception):
    def __init__(self, error: RerunInError) -> None:
        super().__init__(repr(error))


async def rerun_failed_task(engine: AsyncEngine, source_task_id: UUID) -> UUID:
    async with engine.begin() as connection:
        match await app.rerun_task_in_async(
            AppTransaction(connection, database="core"),
            RerunCommand(source_task_id=source_task_id, good_until=None),
            RerunEnqueuePolicy(
                retention=timedelta(days=30),
                retain_rerun_input=True,
                reservation_window=timedelta(hours=24),
            ),
        ):
            case Ok(Queued(command_id=command_id)):
                return command_id.value  # leaving the block commits
            case Err(error):
                raise RerunFailed(error)  # leaving the block rolls back
```

`engine.begin()` commits when the block ends without an error. Add the writes of your application to the same block to commit them with the rerun. A `Session` user passes `session.connection()`.

## Rerun in a psycopg 3 Transaction

```python
import psycopg


def rerun_failed_task_blocking(source_task_id: UUID) -> UUID:
    with psycopg.connect("postgresql://app@db/shop") as connection:
        with connection.transaction():
            match app.rerun_task_in(
                AppTransaction(connection, database="core"),
                RerunCommand(source_task_id=source_task_id, good_until=None),
                RerunEnqueuePolicy(
                    retention=timedelta(days=30),
                    retain_rerun_input=True,
                    reservation_window=timedelta(hours=24),
                ),
            ):
                case Ok(Queued(command_id=command_id)):
                    return command_id.value
                case Err(error):
                    raise RerunFailed(error)
```

| Connection | Blocking form | Async form |
|------------|---------------|------------|
| SQLAlchemy | `Connection` over psycopg 3 (psycopg2 is not tested) | `AsyncConnection` over psycopg 3 or asyncpg |
| psycopg 3 | `psycopg.Connection` | `psycopg.AsyncConnection` |

The blocking `app.rerun_task_in` refuses a thread that runs an event loop with `RerunInAsyncContext`: its handle would block the loop. Use `app.rerun_task_in_async` there.

## Handle a Refusal at the Call

The statements know the refusal of a rerun. The call returns it as `Err(RerunInRefused(command_id, refusal))`. Your transaction stays usable. Every refusal but an unregistered retention class writes its own answer, and your commit records it under `command_id`.

```python
from typing import assert_never

from horsies import (
    RerunInputCorrupt, RerunInputUnavailable, RerunKeyConflict, RerunNotEligible,
    RerunRefused, RerunRetentionClassNotRegistered, RerunSourceAbsent,
    RerunSourceCorrupt, RerunSourceLive,
)


def describe_refusal(refusal: RerunRefused) -> str:
    match refusal:
        case RerunSourceLive(source_task_id=source):
            return f"{source} is still live"
        case RerunSourceAbsent(source_task_id=source, reason=reason):
            return f"{source} is held nowhere: {reason.value}"
        case RerunSourceCorrupt(source_task_id=source, detail=detail):
            return f"{source} does not decode: {detail}"
        case RerunNotEligible(source_task_id=source, reason=reason):
            return f"{source} is not eligible: {reason.value}"
        case RerunInputUnavailable(source_task_id=source, disposition=disposition):
            return f"{source} has no stored input: {disposition.value}"
        case RerunInputCorrupt(source_task_id=source, detail=detail):
            return f"the stored input of {source} is corrupt: {detail}"
        case RerunKeyConflict(source_task_id=source, owner_task_id=owner_task_id):
            return f"the key of the rerun of {source} is held by {owner_task_id}"
        case RerunRetentionClassNotRegistered(source_task_id=source, class_key=class_key):
            return f"class {class_key} is not registered (rerun of {source})"
        case _ as unreachable:
            assert_never(unreachable)
```

Match every variant. `assert_never` in the last case makes a missing variant a type error.

Every refusal carries `source_task_id`, the source of the rerun. The `detail` of `RerunSourceCorrupt` and `RerunInputCorrupt` is at most 1024 bytes: the core writes each control character escaped and cuts a longer text, marked ` [truncated]`. The `disposition` of `RerunInputUnavailable` is an `InputDisposition`, a closed enum: `OVER_BOUND`, `DECLINED_BY_POLICY`, `NEVER_ELIGIBLE`.

`RerunSourceLive` has the retry rule `WHEN_CAUSE_CLEARS`: the cause ends when the source ends. The retry is a new `rerun_task_in` call with a new command id, after the source ended. Under `REPEATABLE READ` and `SERIALIZABLE` it needs a new transaction, because your snapshot still shows the source as live. The recorded answer of the first command stays `RerunSourceLive`.

Two reruns of one source with no idempotency key create two tasks. To rerun a source once for one action of your own, give the command a key made from the source id and the id of your action:

```python
from uuid import uuid4

action_id = uuid4()  # the id of your own action, kept with its row
command = RerunCommand(
    source_task_id=UUID("0192f0a0-0000-7000-8000-000000000001"),
    good_until=None,
    idempotency_key=f"rerun-{action_id}",
)
```

A second call with the same command gives `Queued`, and its answer is `RerunKeyReplayed`. A key that another command holds gives `RerunKeyConflict`.

## Read the Answer

```python
from horsies import (
    CommandApplied, CommandNotRecorded, CommandPending, CommandRefused,
    RerunEnqueued, RerunKeyReplayed,
)


def rerun_answer(text: str) -> str:
    match app.parse_rerun_command_id(text):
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
                case RerunEnqueued(new_task_id=new_task_id, rerun_root_task_id=root):
                    return f"enqueued as {new_task_id}, chain root {root}"
                case RerunKeyReplayed(existing_task_id=existing_task_id):
                    return f"the key's first rerun {existing_task_id}"
        case CommandRefused(refusal):
            return describe_refusal(refusal)
        case CommandPending():
            return "pending"
        case CommandNotRecorded():
            return "not recorded"
```

| Answer | Meaning |
|--------|---------|
| `CommandApplied(RerunEnqueued(new_task_id, source_task_id, rerun_root_task_id))` | The rerun created the task; `new_task_id` is the command id, and the lineage names the source and the root of the chain |
| `CommandApplied(RerunKeyReplayed(existing_task_id))` | The idempotency key held a task with the same rerun command. The rerun created no task |
| `CommandRefused(refusal)` | The statements refused the rerun, and your commit recorded the refusal. Each `RerunRefused` variant except `RerunRetentionClassNotRegistered` can be read here, with its `source_task_id` |
| `CommandPending()` | Not given by a rerun: its statements run in the horsies database |
| `CommandNotRecorded()` | Your transaction has not committed, it rolled back, the rerun wrote nothing (an unregistered retention class), or the answer is past its retention |

`CommandNotRecorded()` is final only after your session has ended on the server.

`str(command_id)` is the canonical UUID text. Store it with your rows, and read it back with `app.parse_rerun_command_id(text)`: it gives `Ok(command_id)`, or `Err` with `CommandIdNotAUuid`, `CommandIdNotCanonical` or `CommandIdNotVersion7(version)`.

The id of a rerun and the id of a task send are different types: `CommandId[RerunApplied, RerunRefused]` and `CommandId[TaskSendApplied[T, C], TaskSendRefused]`. `command_result` reads the record of the kind of the id, so a rerun id never reads the answer of a task send. The errors of the read (`CommandReadError`) are on [Send in Your Transaction](/horsies/operations/send-in-your-transaction/#read-the-answer).

## Check of the Stored Retry List

After the read of the source, the rerun checks the `retry_for` list that the source stores against the codes of your app. `app.registered_task_codes()` maps the name of each task that the app registers to the codes that it declares (`error_codes`). The rerun passes it itself.

- A built-in code passes for every task.
- A custom code passes when the app registers the task and the task declares the code.
- A custom code that the task does not declare gives `RerunInRetryCodeNotDeclared`: the new task would not retry on the code that the stored list names.
- A custom code of a task that the app does not register gives `RerunInTaskNotRegistered`: the code cannot be checked.

Each of the two errors writes nothing, leaves your transaction usable, and is not retryable. It names the task, and the first also names the code. A stored list of built-in codes only, or no retry policy, needs no registered task.

## Rerun with the Trace of the Caller

With `AppConfig(tracing=OtelTracing())`, the new task stores the trace carrier of the caller's current OpenTelemetry context, with its trace id. Each attempt of the new task is then a child of the caller's span. The rerun opens no span of its own.

```python
from opentelemetry import trace

from horsies import OtelTracing

traced_app = Horsies(
    AppConfig(
        database=PostgresConfig(database_url=SecretStr("postgresql://app@db/shop")),
        database_outage_tolerance=OutageTolerance.none(),
        idempotency_key_horizon=timedelta(days=3),
        app_databases={"core": SameAsHorsiesDatabase()},
        tracing=OtelTracing(),
    ),
)
tracer = trace.get_tracer("myapp.support")


async def rerun_from_support_request(engine: AsyncEngine, source_task_id: UUID) -> UUID:
    with tracer.start_as_current_span("support rerun"):
        async with engine.begin() as connection:
            match await traced_app.rerun_task_in_async(
                AppTransaction(connection, database="core"),
                RerunCommand(source_task_id=source_task_id, good_until=None),
                RerunEnqueuePolicy(
                    retention=timedelta(days=30),
                    retain_rerun_input=True,
                    reservation_window=timedelta(hours=24),
                ),
            ):
                case Ok(Queued(command_id=command_id)):
                    return command_id.value
                case Err(error):
                    raise RerunFailed(error)
```

- The carrier is the one that the global propagator injects, as at a send. See [Tracing Setup](/horsies/observability/tracing-setup/#set-the-propagator).
- With no valid span in the current context, the new task stores no carrier.
- With `NoTracing()` (the default), the new task stores no carrier, and the rerun imports no `opentelemetry` module.
- The carrier of the source task is never copied.

## Errors

`RerunInError` is a closed union. Every class has `code` (a `RerunInErrorCode`), `message`, `failure_cause()`, `transaction_after` (a `CallerTransactionAfter`) and `retry` (a `SendInRetry`). The core decides `transaction_after` and `retry` for every error that a statement or the app's handle gives.

| Class | Cause | Your transaction after it | Retry |
|-------|-------|---------------------------|-------|
| `RerunInAsyncContext` | The blocking `rerun_task_in` ran on a thread that runs an event loop | `UNCHANGED` | `USE_ASYNC_FORM` |
| `RerunInValidationFailed(message, cause)` | The command id could not be minted: the clock is outside the UUIDv7 range. No statement ran | `UNCHANGED` | `NEVER` |
| `RerunInAppDatabaseNotDeclared(database, declared)` | `AppConfig.app_databases` has no entry `database` | `UNCHANGED` | `NEVER` |
| `RerunInTransactionNotUsable(database, reason)` | The connection cannot hold the statements; `reason` is a `TransactionNotUsableReason`, as on [Send in Your Transaction](/horsies/operations/send-in-your-transaction/#errors) | `UNCHANGED` | `NEVER` |
| `RerunInHandleConnectFailed(message, retry)` | The app's handle could not connect, install the schema, check the client family or read the installation id | `UNCHANGED` | `WHEN_CAUSE_CLEARS` or `NEVER` |
| `RerunInReleaseLineNewer(stored, own_line, seen)` | The database is at a release line above this build's | `USABLE_NOTHING_WRITTEN`; `ABORTED` when `seen` is `MissingFunction` | `NEVER` for this build |
| `RerunInReleaseLineSuperseded(own_line, to_line, seen)` | An advance away from this build's line is migrating | `USABLE_NOTHING_WRITTEN`; `ABORTED` when `seen` is `MissingFunction` | `NEVER` for this build |
| `RerunInReleaseLineNotYetAdvanced(stored, own_line)` | The database does not admit this build's line yet | `USABLE_NOTHING_WRITTEN` | `AFTER_LINE_SETTLES` |
| `RerunInReleaseLineMigrationFailed(from_line, to_line, own_line, version, sqlstate, failure, failed_at)` | The advance to this build's line migrates, and the stored line records a migration of it that failed for good. The rerun reads this record once on the app's handle after a statement refused it as not yet advanced; a read that fails keeps `RerunInReleaseLineNotYetAdvanced` | `USABLE_NOTHING_WRITTEN` | `NEVER`: fix the cause that `version`, `sqlstate` and `failure` name, then run `horsies upgrade` with a build of `to_line` |
| `RerunInTransactionOnOtherDatabase(database, expected, found)` | Your transaction runs on a horsies database of another installation | `USABLE_NOTHING_WRITTEN` | `NEVER` |
| `RerunInRefused(command_id, refusal)` | The statements refused the rerun (`refusal`, a `RerunRefused`) | `USABLE_ANSWER_WRITTEN`: a commit records the refusal under `command_id`; `USABLE_NOTHING_WRITTEN` for `RerunRetentionClassNotRegistered` | `WHEN_CAUSE_CLEARS` for `RerunSourceLive`; `IN_NEW_TRANSACTION` for an unregistered class; else `NEVER` |
| `RerunInClientFamilyMismatch(stored)` | The database records another client family than Python, or none (`stored` is a `RecordedFamily`) | `USABLE_NOTHING_WRITTEN` | `NEVER` |
| `RerunInUnknownStoredFamily(stored)` | The family row of the database holds a value that is not a client family: corrupt stored data | `USABLE_NOTHING_WRITTEN` | `NEVER` |
| `RerunInIdempotencyKeyRefused(cause)` | The idempotency key is not valid | `USABLE_NOTHING_WRITTEN` | `NEVER` |
| `RerunInRetryCodeNotDeclared(task_name, retry_code)` | The stored retry list names a custom code that the task does not declare | `USABLE_NOTHING_WRITTEN` | `NEVER` |
| `RerunInTaskNotRegistered(task_name)` | The stored retry list names a custom code of a task that the app does not register | `USABLE_NOTHING_WRITTEN` | `NEVER` |
| `RerunInHorsiesSchemaMissing(database, sql_state)` | `42883` or `42P01`: no horsies schema, a schema older than this build, or a `search_path` that does not reach it | `ABORTED`: roll back | `NEVER` |
| `RerunInReleaseLineNotRead(database, sql_state, message)` | `42883` or `42P01`, and the read of the stored line on the app's handle failed | `ABORTED` | `WHEN_CAUSE_CLEARS` or `NEVER` |
| `RerunInStatementFailed(database, sql_state, driver_error)` | Any other driver error of a statement | `ABORTED` | `WHOLE_TRANSACTION` for class `40` and `08`, for `57P01`, `57P02` and `57P03`, for `25006`, `25P03` and `58030` (the answers of a server for its own state), and for a lost connection; else `DRIVER_RULE`. After `25006`, close that connection before the retry (SQLAlchemy `Connection.invalidate()`, psycopg `connection.close()`): a pool keeps it, and the retry must reach the horsies primary. A transaction that you opened `READ ONLY`, or one on a replica, meets `25006` at every retry |
| `RerunInRowRefused(database, detail)` | A statement gave a row that does not fit it | `MAY_HAVE_WRITTEN`: roll back | `NEVER` |

Retry means: run your whole transaction again. The rerun never runs again inside the call. `sql_state` of `RerunInStatementFailed` is a `DriverSqlState`, as on [Send in Your Transaction](/horsies/operations/send-in-your-transaction/#errors).

`RerunInErrorCode` has one member for each class, with the text of the member of `TaskSendInErrorCode` for the same failure.

## What the Statements Do

The rerun runs two statements on your connection, in your transaction.

1. `horsies_rerun_in_read` checks the release-line fence and the installation id of the database. Then it reads the source in one snapshot: the class check of the new task, the published detail reader and the absence reason.
2. The core decides from the row. For a source that can be rerun, the second statement is `horsies_rerun_in`: it writes the new task. For a refusal of the source, it is `horsies_rerun_in_refusal`: it writes only the answer.

Every answer is a returned row, never an SQL error, so a refusal leaves your transaction usable. Before the first statement, the app's handle mints the command id, installs the schema once (by its schema mode) and reads the installation id, on its own connections: never in your transaction. The checks of the family, the idempotency key and the stored retry list run between the two statements and write nothing.

The new row replays what the source request specified: its input, its options and its execution class. Every enqueue-time policy of the new task resolves current: its retention class and its input retention. The latest start time is the `good_until` of your command. The lineage pair (`rerun_of_task_id`, `rerun_root_task_id`) is written together. Because the fingerprint of a command covers the lineage, a key that the source request still reserves gives `RerunKeyConflict`: it never aliases the rerun.

## Semantics

**Isolation, release line, time, wake-up, database role and installation id** are as for a send: see [Semantics](/horsies/operations/send-in-your-transaction/#semantics) on [Send in Your Transaction](/horsies/operations/send-in-your-transaction/).

**Locks.** The first statement holds `ACCESS SHARE` on the history leaf of the source until your transaction ends. The prune of that leaf waits for your transaction. While it waits, readers and writers of that leaf queue behind it, up to the `lock_timeout` of the prune. Keep a transaction that reruns short. The release-line fence and the locks of a keyed rerun are as for a send.

**Install at startup.** The statement reads the retention classes in its snapshot. Install the schema on the app's handle at startup, before the first transaction that reruns: `await app.install_schema_async()` (see [Install at Startup](/horsies/configuration/broker-config/#install-at-startup)). A class that the first install of the handle registers after your snapshot is not seen, and the rerun is `RerunInRefused` with `RerunRetentionClassNotRegistered`.

**Answer rows.** Each refusal (except an unregistered retention class) and each key replay writes one row of `horsies_command_answers`. A rerun that enqueued has the task row as its answer. A row is kept for the retention period of the class of the new task. No row expires for the `forever` class.

**Cancellation.** A cancelled `rerun_task_in_async` (`CancelledError` while a statement runs) may have run it: roll your transaction back.

## API Reference

### `app.rerun_task_in(transaction: AppTransaction[BlockingCallerConnection], /, command: RerunCommand, policy: RerunEnqueuePolicy) -> Result[RerunQueued, RerunInError]`

| Parameter | Type | Description |
|-----------|------|-------------|
| `transaction` | `AppTransaction[BlockingCallerConnection]` | The open transaction of the caller: `AppTransaction(connection, database="core")`. `connection` is a SQLAlchemy `Connection` or a `psycopg.Connection`. The parameter is positional-only |
| `command` | `RerunCommand` | The source task and the choices of the new task |
| `policy` | `RerunEnqueuePolicy` | The enqueue policy of the new task |

**Returns:** `Ok(Queued(command_id))` with `command_id` a `RerunCommandId`, or `Err(RerunInError)`. The call does not commit.

**Raises:** `ValueError` for a code set of `registered_task_codes()` that the core refuses (a text outside the code-text rule, the name of a built-in code, or a repeated code). `ForkedAfterCoreStart` and `CoreStopped` when the core of this process cannot run: see [Process-State Refusals](/horsies/tasks/error-types/#process-state-refusals). A database error of a statement is a returned `RerunInStatementFailed`.

### `async app.rerun_task_in_async(transaction: AppTransaction[AsyncCallerConnection], /, command: RerunCommand, policy: RerunEnqueuePolicy) -> Result[RerunQueued, RerunInError]`

`app.rerun_task_in` on an async connection: a SQLAlchemy `AsyncConnection` or a `psycopg.AsyncConnection`. The same statements, trace carrier, results and errors.

### `app.command_result(command_id: CommandId[A, R]) -> Result[CommandResult[A, R], CommandReadError]`

Reads the answer of a command of any kind. For a `RerunCommandId` the answer is `CommandApplied(RerunApplied)`, `CommandRefused(RerunRefused)` or `CommandNotRecorded()`. `command_result_async` is the awaitable form.

### `app.parse_rerun_command_id(text: str) -> Result[RerunCommandId, CommandIdInvalid]`

The typed id of a rerun from its text form. Pure.

### `RerunCommand`

A frozen dataclass.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `source_task_id` | `UUID` | required | The terminal task to rerun |
| `good_until` | `datetime \| None` | required | The latest start time of the new task, or `None` for no limit. It has no default, so each rerun states it |
| `idempotency_key` | `str \| None` | `None` | The idempotency key of the rerun. The key rules are on [Atomic Enqueue and Topology](/horsies/operations/atomic-enqueue-and-topology/#make-the-send-repeatable-with-an-idempotency-key) |

### `RerunEnqueuePolicy`

A frozen dataclass. The new task does not take the policy of its source.

| Field | Type | Description |
|-------|------|-------------|
| `retention` | `timedelta \| None` | The retention period of the new task, or `None` to keep its record forever. A period is whole days from 1 to 1825; see [Retention Config](/horsies/configuration/retention-config/) |
| `retain_rerun_input` | `bool` | `True` keeps the input of the new task, so that the new task can be rerun in turn |
| `reservation_window` | `timedelta` | How long `idempotency_key` stays reserved: above zero, at most 30 days |

The constructor raises `ValueError` for a period that is not whole days or is outside 1 to 1825 days, and for a window outside its range. The field `retention_class_key` (not an argument) is the class key of the period, for example `standard_30d`.

### `RerunApplied` and `RerunRefused`

`RerunApplied` and `RerunRefused` are unions of frozen dataclasses.

| Variant | Fields | The answer on [Task rerun](/horsies/monitoring/action-semantics/#task-rerun) |
|---------|--------|-----------------|
| `RerunEnqueued` | `new_task_id`, `source_task_id`, `rerun_root_task_id` | Enqueued |
| `RerunKeyReplayed` | `existing_task_id` | Key replay |
| `RerunKeyConflict` | `source_task_id`, `owner_task_id` (the task that holds the key) | Key conflict |
| `RerunSourceLive` | `source_task_id` | Source live |
| `RerunSourceAbsent` | `source_task_id`, `reason: TaskAbsenceReason` | Source absent |
| `RerunSourceCorrupt` | `source_task_id`, `detail: str` (at most 1024 bytes, control characters escaped) | Source corrupt |
| `RerunNotEligible` | `source_task_id`, `reason: NotEligibleReason` (`COMPLETED_SOURCE`, `WORKFLOW_TASK`) | Not eligible |
| `RerunInputUnavailable` | `source_task_id`, `disposition: InputDisposition` (`OVER_BOUND`, `DECLINED_BY_POLICY`, `NEVER_ELIGIBLE`) | Input unavailable |
| `RerunInputCorrupt` | `source_task_id`, `detail: str` (bounded as `RerunSourceCorrupt`) | Input corrupt |
| `RerunRetentionClassNotRegistered` | `source_task_id`, `class_key: str` | None: nothing is recorded, so there is no answer to read |

`RerunCommand`, `RerunEnqueuePolicy`, `RerunApplied`, `RerunRefused`, their variants, `RerunInError`, its classes, `RerunInErrorCode`, `RerunCommandId`, `RerunQueued`, `InputDisposition`, `ClientFamily`, `TaskAbsenceReason`, `NotEligibleReason` and `TransactionNotUsableReason` are exported from `horsies`. `rerun_task_in`, `rerun_task_in_async`, `parse_rerun_command_id`, `command_result`, `command_result_async` and `registered_task_codes` are methods of `Horsies`.
