---
title: Send in Your Transaction
summary: Send a task inside a transaction that the caller owns, so the task commits or rolls back with the caller's own writes; declare the app database, read the command's answer after the commit, and handle the closed catalog of TaskSendInError.
related: [rerun-in-your-transaction, ../tasks/sending-tasks, ../configuration/app-config, ../../operations/atomic-enqueue-and-topology, ../../operations/deployment-topology]
tags: [rust, send_in, AppTransaction, app_databases, command_result, Queued, CommandResult, TaskSendInError, sqlx, tokio-postgres]
---

# Send in Your Transaction

A send in your transaction writes the task with one statement inside a transaction that your code owns. The task commits with your own writes, or rolls back with them. The call commits nothing, rolls back nothing and changes no setting.

| Call | What it does |
|------|--------------|
| `app.app_database("core")` | Resolves a declared app database, once, at startup |
| `send_receipt::send_in(&app, &mut transaction, order_id)` | Sends the task in `transaction`; returns `Queued` with the command id, or an error; a refusal carries the command id too |
| `app.command_result(&command_id)` | Reads the answer of the command after your commit |

The id of the command is the id of the task that the send creates. Before your commit, and after a rollback, the answer is `NotRecorded`.

The horsies tables must be in the database of your transaction: the app database is the horsies database itself (`AppDatabase::same_as_horsies_database()`). A transaction on a database without the horsies schema gets `HorsiesSchemaMissing`; a transaction on another horsies database gets `TransactionOnOtherDatabase`. The costs of this topology are on [Deployment Topology](/horsies/operations/deployment-topology/).

## Declare the App Database

`AppConfig::app_databases` names each database whose transactions a send joins. A name is 1 to 63 bytes of `[a-z][a-z0-9_]*`; an app declares at most 64. With no entry, every send in a transaction is refused.

```rust
use std::convert::Infallible;

use horsies::{
    task, AppConfig, AppDatabase, AppDatabases, DeclaredAppDatabase, Horsies, KeyHorizon,
    OutageTolerance, TaskError,
};

#[task("send_receipt")]
async fn send_receipt(order_id: i64) -> Result<(), TaskError<Infallible>> {
    let _ = order_id;
    Ok(())
}

fn build_app(url: &str) -> Result<(Horsies, DeclaredAppDatabase), Box<dyn std::error::Error>> {
    let config = AppConfig {
        app_databases: AppDatabases::new([("core", AppDatabase::same_as_horsies_database())])?,
        ..AppConfig::from_database_url(url, OutageTolerance::none(), KeyHorizon::from_days(3)?)
    };
    let mut app = Horsies::new(config)?;
    send_receipt::register(&mut app)?;
    let core = app.app_database("core")?;
    Ok((app, core))
}
```

`app.app_database(name)` refuses a name that the app does not declare with `AppDatabaseNotDeclared { database, declared }`. `AppDatabase` is an opaque value: a later release adds a location as one more constructor, and no code matches on it.

## Send in a sqlx Transaction

```rust
use horsies::{
    AppTransaction, CommandId, Queued, SqlxCaller, TaskSendApplied, TaskSendInError,
    TaskSendRefused,
};
use sqlx::PgPool;

/// The command id of a send of `send_receipt`.
type ReceiptCommandId = CommandId<TaskSendApplied<(), Infallible>, TaskSendRefused>;

enum OrderError {
    Duplicate(uuid::Uuid),
    Send(TaskSendInError<sqlx::Error, ReceiptCommandId>),
    Database(sqlx::Error),
}

async fn place_order(
    app: &Horsies,
    core: &DeclaredAppDatabase,
    pool: &PgPool,
    order_id: i64,
) -> Result<Queued<TaskSendApplied<(), Infallible>, TaskSendRefused>, OrderError> {
    let mut transaction = pool.begin().await.map_err(OrderError::Database)?;
    sqlx::query("INSERT INTO orders (id) VALUES ($1)")
        .bind(order_id)
        .execute(&mut *transaction)
        .await
        .map_err(OrderError::Database)?;
    let mut caller = SqlxCaller::new(&mut transaction);
    let sent = send_receipt::send_in(app, &mut AppTransaction::new(&mut caller, core), order_id).await;
    let queued = match sent {
        Ok(queued) => queued,
        // Known at the call. The transaction is usable; dropping it rolls it back.
        Err(TaskSendInError::Refused {
            refusal: TaskSendRefused::KeyConflict { holder_task_id },
            ..
        }) => {
            return Err(OrderError::Duplicate(holder_task_id));
        }
        Err(error) => return Err(OrderError::Send(error)),
    };
    transaction.commit().await.map_err(OrderError::Database)?;
    Ok(queued)
}
```

| Feature | Adapter | Transaction |
|---------|---------|-------------|
| `sqlx` | `SqlxCaller::new(&mut transaction)` | `sqlx::Transaction<'_, Postgres>` |
| `tokio-postgres` | `TokioPostgresCaller::new(&mut transaction)` | `tokio_postgres::Transaction<'_>` |

Both adapters run the statement unnamed: no prepared statement outlives the call, so a PgBouncer transaction pool with `max_prepared_statements = 0` serves it. `TokioPostgresCaller` runs it in one round trip (`query_typed_one`: the PostgreSQL type of each parameter is sent with its value). `SqlxCaller` runs it in two: sqlx parses and describes an unnamed statement, then binds and executes it.

Any other driver implements `CallerTransaction` (`query_one` and `sql_state`), as on [Rerun in Your Transaction](/horsies/rust/operations/rerun-in-your-transaction/#another-driver). Your adapter must run `query_one` inside an open transaction block. On an autocommit connection the task, and the answer row of a refusal, commit at once, and nothing refuses the send.

## Send with Options

`with_options(options).send_in(...)` takes the options of a plain send: a delay, a deadline, an idempotency key, a retention.

```rust
use horsies::{IdempotencyKey, TaskSendOptions, TokioPostgresCaller};

async fn place_order_once(
    app: &Horsies,
    core: &DeclaredAppDatabase,
    client: &mut tokio_postgres::Client,
    order_id: i64,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut transaction = client.transaction().await?;
    let key = IdempotencyKey::new(format!("receipt-{order_id}"))?;
    let mut caller = TokioPostgresCaller::new(&mut transaction);
    let queued = send_receipt::with_options(TaskSendOptions::new().idempotency_key(key))
        .send_in(app, &mut AppTransaction::new(&mut caller, core), order_id)
        .await?;
    transaction.commit().await?;
    println!("command {}", queued.command_id());
    Ok(())
}
```

The `TaskFunction` that `register` returns has the same sends: `send_in(&mut transaction, input)` and `send_in_with_options(&mut transaction, options, input)`, and `with_options(options).send_in(...)`. There is no blocking form.

## Read the Answer

```rust
use horsies::{CommandReadError, CommandResult};

async fn receipt_answer(
    app: &Horsies,
    queued: &Queued<TaskSendApplied<(), Infallible>, TaskSendRefused>,
) -> Result<&'static str, CommandReadError> {
    Ok(match app.command_result(&queued.command_id()).await? {
        CommandResult::Applied(TaskSendApplied::Enqueued(_handle)) => "enqueued",
        CommandResult::Applied(TaskSendApplied::KeyReplayed(_handle)) => "the key's first task",
        CommandResult::Refused(TaskSendRefused::KeyConflict { .. }) => "key held by another command",
        CommandResult::Refused(TaskSendRefused::RetentionClassNotRegistered { .. }) => "class not registered",
        CommandResult::Pending => "pending",
        CommandResult::NotRecorded => "not recorded",
    })
}
```

| `CommandResult` | Meaning |
|-----------------|---------|
| `Applied(TaskSendApplied::Enqueued(handle))` | The send created the task; `handle.task_id()` is the command id |
| `Applied(TaskSendApplied::KeyReplayed(handle))` | The idempotency key held a task with the same command; `handle` is that first task |
| `Refused(TaskSendRefused::KeyConflict { holder_task_id })` | The key holds another command's task. The send wrote only this answer |
| `Refused(TaskSendRefused::RetentionClassNotRegistered { class_key })` | Not given by a send in the horsies database: that send writes nothing for it and answers `NotRecorded` |
| `Pending` | Not given by a send in the horsies database |
| `NotRecorded` | Your transaction has not committed, it rolled back, the send wrote nothing, or the answer is past its retention |

`NotRecorded` is final only after your session has ended on the server. After a lost reply to your `COMMIT`, `command_result` tells whether the transaction committed.

A refused send carries its command id: `TaskSendInError::Refused { command_id, refusal }`. If you commit the transaction after a `KeyConflict`, the commit records the refusal, and `app.command_result(&command_id)` reads it, also after a lost reply to your `COMMIT`.

The command id prints as its canonical UUID text (`queued.command_id().to_string()`). Store it with your rows, and read it back with the `TaskFunction` of the task: `function.parse_command_id(&text)`, which refuses another text with `CommandIdInvalid` (`NotAUuid`, `NotCanonical`, `NotVersion7`).

`CommandReadError`:

| Variant | When | Retry |
|---------|------|-------|
| `HandleConnectFailed(CommandReadHandleError::Open(BrokerError))` | The app's handle could not be opened: its settings were refused | `transience()`, by the broker error |
| `HandleConnectFailed(CommandReadHandleError::PoolsNotReopened(PoolSettingsError))` | The handle was closed, and its pools could not be opened again | No |
| `ReadFailed(StatementFailure)` | The read failed | `transience()` |
| `AnswerUnreadable { command_id, detail }` | The stored answer does not decode | No |

## Errors

`TaskSendInError<E, I>`, with `E` the error of your driver and `I` the command id of the send (`CommandId<TaskSendApplied<T, C>, TaskSendRefused>` for a task with output `T` and code type `C`). Each variant states your transaction after it (`transaction_after()`, a `CallerTransactionAfter`) and its retry rule (`retry()`, a `SendInRetry`).

| Variant | Cause | Your transaction after it | Retry |
|---------|-------|---------------------------|-------|
| `Suppressed` | Sends are suppressed in this process | `Unchanged`: no statement ran | `Never` |
| `ValidationFailed { message, cause }` | The input, an option or the key was refused | `Unchanged` | `Never` |
| `PayloadTooLarge { size_bytes, limit_bytes }` | The input is over `payload.reject_bytes` | `Unchanged` | `Never` |
| `AppDatabaseNotDeclared(AppDatabaseNotDeclared)` | The app that sends does not declare the database (a `DeclaredAppDatabase` of another app) | `Unchanged` | `Never` |
| `HandleConnectFailed(SendInHandleError)` | The app's handle could not connect, install the schema, check the client family or read the installation id (also its second read after a statement found another id; that statement wrote nothing) | `Unchanged` | `WhenCauseClears` or `Never`, by the cause |
| `ReleaseLineNewer { stored, own_line, seen }` | The database is at a release line above this build's | `UsableNothingWritten`; `Aborted` when `seen` is `MissingFunction` | `Never` for this build |
| `ReleaseLineSuperseded { own_line, to_line, seen }` | An advance away from this build's line is migrating | `UsableNothingWritten`; `Aborted` when `seen` is `MissingFunction` | `Never` for this build |
| `ReleaseLineNotYetAdvanced { stored, own_line }` | The database does not admit this build's line yet | `UsableNothingWritten` | `AfterLineSettles` |
| `ReleaseLineMigrationFailed { failed }` | An advance from a line below this build's line migrates, and the stored line records a migration of it that failed for good (`failed`: the lines of the advance, the migration `version`, its `sqlstate` and `failure`, and `failed_at`). The statement of the send returns the record with its refusal, in the caller's snapshot, so the call reads nothing more | `UsableNothingWritten` | `Never`: fix the cause, then run `horsies upgrade` with a build of the target line |
| `TransactionOnOtherDatabase { database, expected, found }` | Your transaction runs on a horsies database of another installation | `UsableNothingWritten` | `Never` |
| `Refused { command_id, refusal: TaskSendRefused::KeyConflict { holder_task_id } }` | The idempotency key holds another command's task | `UsableAnswerWritten`: a commit records the refusal | `Never` |
| `Refused { command_id, refusal: TaskSendRefused::RetentionClassNotRegistered { class_key } }` | The database has no class row for the send's retention, in the snapshot of the statement | `UsableNothingWritten`; `command_id` reads `NotRecorded` | `InNewTransaction`, once the class is registered |
| `HorsiesSchemaMissing { database, sql_state }` | `42883` or `42P01`: no horsies schema, a schema older than this build, or a `search_path` that does not reach it | `Aborted`: roll back | `Never` |
| `ReleaseLineNotRead { database, sql_state, cause }` | `42883` or `42P01`, and the read of the stored line on the app's handle failed | `Aborted` | `WhenCauseClears` or `Never`, by the cause |
| `StatementFailed { database, sql_state, driver_error }` | Any other driver error | `Aborted` | `WholeTransaction` for class `40` and `08`, for the server shutdown states `57P01`, `57P02` and `57P03`, for the answers of a server for its own state (`25006`, a server that takes no writes during a failover; `25P03`; `58030`), and for `SqlStateOf::ConnectionLost` (no SQLSTATE; `tokio_postgres` reports the connection closed, or `sqlx` gives an I/O error); else `DriverRule`. After `25006`, close that connection before the retry (sqlx `PoolConnection::close`; with `tokio_postgres`, drop the `Client`): a pool keeps it, and the retry must reach the horsies primary. A transaction that you opened `READ ONLY`, or one on a replica, meets `25006` at every retry |
| `RowRefused { database, detail }` | The adapter returned a row that does not fit the statement | `MayHaveWritten`: roll back | `Never` |

**Retention classes.** The schema install of the app's handle registers the class of each period in `retention.retention_periods`. The statement reads the classes in its snapshot: under `REPEATABLE READ` and `SERIALIZABLE` that is your transaction's snapshot, so a class that the handle's first install registers after your snapshot is not seen, and the send is `RetentionClassNotRegistered`. Install the schema on the app's handle at startup, before the first transaction that sends: `app.install_schema().await` (see [Install at Startup](/horsies/rust/configuration/app-config/#install-at-startup)).

**The first send of a process.** Without the startup call, it installs the schema on the handle's own connections while your transaction stays open. If your transaction already holds locks on horsies tables, the install waits for them up to its own lock wait, then the send fails with `HandleConnectFailed(SendInHandleError::SchemaInstall(..))`. The startup call `app.install_schema().await` avoids it.

`AsyncContext` and `TransactionNotUsable` are variants of the shared catalog that the Rust send does not give: there is no blocking form, and the adapter types prove an open transaction. A transaction that already failed gives `StatementFailed` with `25P02`.

Retry means: run your whole transaction again. The send never sends again inside the call.

## What the Statement Does

In order, and nothing is written before the first two checks pass:

1. The release-line fence. While the advance migrations away from this build's line run, the send is `ReleaseLineSuperseded`.
2. The installation id of the database against the id that the app's handle read.
3. The command id is new.
4. The retention class of the send is registered.
5. The send itself, as a plain send does it, with the command id as the task id.

Every answer is a returned row, never an SQL error, so a refusal leaves your transaction usable.

## Semantics

**Isolation.** Under `READ COMMITTED` the claim of a key reads committed state again, up to 3 rounds. Under `REPEATABLE READ` and `SERIALIZABLE`, a key that another transaction commits after your snapshot fails the statement with `40001` (`StatementFailed`, retry `WholeTransaction`); the retry answers the key replay or the key conflict. Under `SERIALIZABLE`, `40001` can also come at your `COMMIT`, outside the call.

**Locks.** A keyed send that claims a new key holds that reservation until your transaction ends: another send of the key waits for your commit or rollback. A send that replays a key or is refused by it holds the found reservation `FOR KEY SHARE`: the end of the key's task and other sends of the key do not wait for it. A later claim that deletes an expired reservation of the key still waits for your transaction. Your own `lock_timeout` and `statement_timeout` bound the wait of your send; horsies sets none in your transaction. A plain send of a key that your transaction claimed waits up to its caller deadline (`database.pool_timeout_seconds`), then fails with a retryable error.

**Release line.** The fence holds `ACCESS SHARE` on `horsies_release_line` until your transaction ends. A release-line transition waits for your transaction, and while it waits, every writer of the fleet queues behind it. Keep transactions that send short.

**Time.** The due time of a delayed send counts from the statement, not from your commit. `good_until` is absolute. A worker claims the task only after your commit, so the queue wait of the task includes the rest of your transaction.

**Wake-up.** The insert of the task stores the wake-up of the workers in your transaction (`horsies_notice_outbox`); your transaction runs no `NOTIFY`. After the send, the app's handle reads the status of your transaction: when it reads your commit, it sends the wake-up, a few round trips after the commit. A rollback leaves no wake-up. The handle reads for at most 5 s after the send, and watches at most 1024 transactions at once. A commit that it does not read (for example a prepared transaction that waits for `COMMIT PREPARED`) gets its wake-up from the next drain of any horsies process: at most `resilience.notify_poll_interval_ms` later while a worker runs.

**Database role.** The statement runs as the role of your connection. That role needs the same privileges on the horsies functions and tables as the role of the app's own database URL. The insert of the task also needs `SELECT` and `INSERT` on `horsies_notice_outbox` and `horsies_notice_overflow`, and `USAGE` on the sequence `horsies_notice_outbox_id`.

**Installation id.** The app's handle reads the installation id of the horsies database once, and keeps it. After `<binary> installation reset --current <id>` (for a database restored from a dump of another one), the statement of the next send finds the new id and writes nothing. The handle then reads its own id again. When its database stores the id that the statement found, the handle keeps that id, and the send runs its statement once more in your transaction, on the new id. You do not restart the producers. The send ends with `TransactionOnOtherDatabase` only when the handle's database stores another id (your transaction is on another database), or when a second reset comes between the two statements. When the second read fails, the send ends with `HandleConnectFailed` (nothing written; `retry()` tells whether the cause can clear).

**Answer rows.** A key replay and a key conflict each write one row of `horsies_command_answers`; a send that enqueued has the task row as its answer. An answer row expires after the retention period of the send's class, and the reaper deletes it. The table holds about (key replays + key conflicts per second) × the class period rows. It never expires for the `forever` class: there each replay and each conflict adds one row for good.

**Task bodies.** A worker child builds the app again in `main`, so the handle of a task body declares the same app databases, and `command_result` reads through the child's producer handle. Send a follow-up with an idempotency key made from the task's own id (`runtime.task_id()` of the `TaskRuntime` parameter: the same on every attempt): after a crash between your commit and the end of the task, the retried body gets `KeyReplayed`, not a second follow-up. Only the same input replays: a retried body that sends another input under the same key gets `Refused` with `KeyConflict`.

**Trace carrier.** With the feature `otel`, the task stores the carrier of your current OpenTelemetry context, as a rerun does. The send opens no span.

## Things to Avoid

**Do not commit after an error whose `transaction_after()` is `Aborted` or `MayHaveWritten`.** Roll back, then run the transaction again by the retry rule.

**Do not share one `DeclaredAppDatabase` across apps that declare different databases.** The app that sends checks the name again and refuses one that it does not declare.
