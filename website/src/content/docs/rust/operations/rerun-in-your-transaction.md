---
title: Rerun in Your Transaction
summary: Re-execute a terminal task as a new task with horsies::rerun, in a transaction of the app or as a command in a transaction that the caller owns, with its command, policy, answers and errors.
related: [../tasks/sending-tasks, ../monitoring/monitoring-queries, ../../monitoring/action-semantics, ../../configuration/retention-config]
tags: [rust, rerun, rerun_task, rerun_task_in, RerunCommand, RerunEnqueuePolicy, RerunOutcome, RerunApplied, RerunRefused, RerunInError, RerunCommandId, sqlx, tokio-postgres]
---

# Rerun in Your Transaction

A rerun reads a terminal source task and, for an eligible source with a retained input, writes one new task with a new id and the lineage `RERUN`. Every outcome but `Enqueued` writes nothing. Which tasks can be rerun, and what each outcome means, is on [Task rerun](/horsies/monitoring/action-semantics/#task-rerun).

| Call | Transaction |
|------|-------------|
| `app.rerun_task(command, policy)` | A transaction of the app's handle, which the call commits |
| `horsies::rerun::rerun_task_in(&app, &mut AppTransaction::new(&mut caller, &core), &command, &policy)` | A transaction that the caller owns. The rerun is a command: it commits or rolls back with the caller's own writes, and its answer is read after the commit |

Both check the stored retry list of the source before the write, against the codes of the app's registry (`app.registered_task_codes()`). A built-in code passes. A custom code passes when the app registers the task and the task declares the code (its code type). Otherwise the rerun is refused and writes nothing:

- `RetryCodeNotDeclared { task_name, retry_code }` (`RETRY_CODE_NOT_DECLARED`): the stored list names the custom code `retry_code`, and the task does not declare it. The new task would not retry on that code.
- `TaskNotRegistered { task_name }` (`TASK_NOT_REGISTERED`): the stored list names a custom code, and the app does not register the task, so the code cannot be checked.

Both are not retryable: the same call meets them again until the app declares the code or registers the task. A stored list of built-in codes only, or no retry policy, needs no registered task.

## Rerun in a Transaction of the App

```rust
use horsies::rerun::{AppRerunError, RerunCommand, RerunEnqueuePolicy, RerunOutcome};
use horsies::Horsies;
use uuid::Uuid;

async fn rerun_failed(app: &Horsies, source_task_id: Uuid) -> Result<Option<Uuid>, AppRerunError> {
    let command = RerunCommand::new(source_task_id, None, None);
    let policy = RerunEnqueuePolicy::standard(true);
    match app.rerun_task(command, policy).await? {
        RerunOutcome::Enqueued { new_task_id, .. } => Ok(Some(new_task_id)),
        RerunOutcome::KeyReplay { existing_task_id } => Ok(Some(existing_task_id)),
        RerunOutcome::SourceLive { .. }
        | RerunOutcome::SourceAbsent { .. }
        | RerunOutcome::SourceCorrupt { .. }
        | RerunOutcome::NotEligible { .. }
        | RerunOutcome::InputUnavailable { .. }
        | RerunOutcome::InputCorrupt { .. }
        | RerunOutcome::KeyConflict { .. } => Ok(None),
    }
}
```

The handle checks the client family of the database before the transaction, and installs the schema once per handle, as a send does. In a worker child the call goes through the child's producer handle.

`AppRerunError`:

| Variant | When |
|---------|------|
| `ConnectFailed(BrokerError)` | The handle could not connect or install the schema. Nothing ran. The retry rule is the cause's |
| `Rerun(RerunError)` | The rerun failed. Nothing committed, except after a failure at `COMMIT` whose outcome is unknown: then the same keyed rerun sent again answers `KeyReplay`. `RerunError::RetryCodeNotDeclared` and `RerunError::TaskNotRegistered` are the refusals of the stored retry list |

## Rerun in the Caller's Transaction

`rerun_task_in` is a command of the `_in` family, as [Send in Your Transaction](/horsies/rust/operations/send-in-your-transaction/) is. It runs its statements on a transaction of the caller's driver, on an app database that the app declares (`AppConfig::app_databases`). In this build an app database is the horsies database itself. The adapters are behind features of the crate:

| Feature | Adapter | Transaction |
|---------|---------|-------------|
| `sqlx` | `SqlxCaller::new(&mut transaction)` | `sqlx::Transaction<'_, Postgres>` |
| `tokio-postgres` | `TokioPostgresCaller::new(&mut transaction)` | `tokio_postgres::Transaction<'_>` |

```rust
use horsies::rerun::{
    rerun_task_in, RerunApplied, RerunCommand, RerunCommandId, RerunEnqueuePolicy, RerunInError,
    RerunRefused, SqlxCaller,
};
use horsies::{AppTransaction, CommandResult, DeclaredAppDatabase, Horsies};
use sqlx::PgPool;
use uuid::Uuid;

async fn rerun_with_audit(
    app: &Horsies,
    core: &DeclaredAppDatabase,
    pool: &PgPool,
    source_task_id: Uuid,
) -> Result<RerunCommandId, Box<dyn std::error::Error>> {
    let mut transaction = pool.begin().await?;
    sqlx::query("INSERT INTO audit_log (action, task_id) VALUES ('rerun', $1)")
        .bind(source_task_id)
        .execute(&mut *transaction)
        .await?;
    let mut caller = SqlxCaller::new(&mut transaction);
    let rerun = rerun_task_in(
        app,
        &mut AppTransaction::new(&mut caller, core),
        &RerunCommand::new(source_task_id, None, None),
        &RerunEnqueuePolicy::standard(true),
    )
    .await;
    let queued = match rerun {
        Ok(queued) => queued,
        // The source is live: the transaction holds only the answer.
        Err(RerunInError::Refused {
            command_id,
            refusal: RerunRefused::SourceLive { .. },
        }) => {
            transaction.commit().await?;
            return Ok(command_id);
        }
        Err(error) => return Err(error.into()),
    };
    transaction.commit().await?;
    Ok(queued.command_id())
}

async fn rerun_answer(app: &Horsies, command_id: &RerunCommandId) -> Option<Uuid> {
    match app.command_result(command_id).await {
        Ok(CommandResult::Applied(RerunApplied::Enqueued { new_task_id, .. })) => Some(new_task_id),
        Ok(CommandResult::Applied(RerunApplied::KeyReplayed { existing_task_id })) => {
            Some(existing_task_id)
        }
        Ok(CommandResult::Refused(_) | CommandResult::Pending | CommandResult::NotRecorded)
        | Err(_) => None,
    }
}
```

- Resolve the app database once, at startup: `app.app_database("core")` gives the `DeclaredAppDatabase` for each `AppTransaction`.
- In order: the app database on the app's handle, the mint of the command id, the connect of the handle with its schema install and its installation id (on the handle's own connections), then two statements on the caller's transaction.
- The first statement checks the release line and the installation of the app's handle, then reads the source. It keeps an `ACCESS SHARE` lock on `horsies_release_line` and on the history leaf of the source until the transaction ends. The prune of that leaf waits for your transaction, and while the prune waits, the readers and writers of that leaf wait behind it, up to the prune's `lock_timeout`. Keep the transaction short.
- The second statement writes the new task of an eligible source (it first claims the idempotency key of a keyed rerun), or records the refusal of the source. It checks the release line and the installation again before it writes: the check of the line repeats what the read already holds, so each statement is safe alone; the check of the installation catches a reset of the installation id that commits between the two statements.
- The call returns `Queued` with a `RerunCommandId`: the id of the new task. It commits nothing, rolls back nothing and changes no setting. The caller's commit keeps the new task (or the answer) and the key claim; its rollback drops them.
- A refusal that the statements know returns at the call as `RerunInError::Refused { command_id, refusal }`. Its answer is recorded, so after the commit `app.command_result(&command_id)` gives the same refusal. The transaction stays usable.
- The new task is sent at the time of the decision between the two statements.
- Two reruns of one source without a key write two tasks. To make a rerun repeatable, give it a key made from the source and your own action, for example `RerunCommand::new(source_task_id, None, Some(format!("rerun:{source_task_id}:{action_id}")))`. The same key and the same source replay the first task (`KeyReplayed`); the same key with another source is a `KeyConflict`.
- `TokioPostgresCaller` runs each statement unnamed in one round trip (`query_typed_one`). `SqlxCaller` runs it unnamed in two: sqlx parses and describes an unnamed statement, then binds and executes it. A PgBouncer transaction pool with `max_prepared_statements = 0` serves both.

### The Answer of a Rerun

`app.command_result(&command_id)` reads the answer of a rerun command, on the app's handle, in one statement. A `RerunCommandId` reads only a rerun's answer: the type `CommandId<RerunApplied, RerunRefused>` differs from the command id of a task send, so one cannot be passed for the other. `horsies::rerun::parse_rerun_command_id(text)` gives the typed id back from its text.

| Answer | Meaning |
|--------|---------|
| `Applied(RerunApplied::Enqueued { new_task_id, source_task_id, rerun_root_task_id })` | The rerun wrote the new task; `new_task_id` is the command id |
| `Applied(RerunApplied::KeyReplayed { existing_task_id })` | The idempotency key held a task of the same rerun command; no task was written |
| `Refused(RerunRefused)` | The rerun was refused; it wrote only its answer. Each refusal names `source_task_id` |
| `NotRecorded` | The caller's transaction has not committed, it rolled back, the rerun wrote nothing (a retention class that is not registered), or the answer is past its retention |

A rerun whose statements ran in the horsies database is never `Pending`.

`RerunRefused`:

Every variant carries `source_task_id`, the source of the rerun.

| Variant | Meaning | Retry | Recorded |
|---------|---------|-------|----------|
| `SourceLive { source_task_id }` | The source has not ended | `WhenCauseClears`: a new rerun (a new command id) after the source ends; under `REPEATABLE READ` or `SERIALIZABLE`, in a new transaction. The recorded answer of this command stays `SourceLive` | Yes |
| `SourceAbsent { source_task_id, reason }` | No record has the source; `reason` is a `TaskAbsenceReason` | `Never` | Yes |
| `SourceCorrupt { source_task_id, detail }` | The source history row does not decode | `Never` | Yes |
| `NotEligible { source_task_id, reason }` | `NotEligibleReason::CompletedSource` or `WorkflowTask` | `Never` | Yes |
| `InputUnavailable { source_task_id, disposition }` | The source stores no input; `disposition` is an `InputDisposition`: `OverBound`, `DeclinedByPolicy` or `NeverEligible` | `Never` | Yes |
| `InputCorrupt { source_task_id, detail }` | The stored input fails its integrity or shape check | `Never` | Yes |
| `KeyConflict { source_task_id, owner_task_id }` | Another command holds the idempotency key; `owner_task_id` is its task | `Never` | Yes |
| `RetentionClassNotRegistered { source_task_id, class_key }` | The database has no retention class `class_key` | `InNewTransaction`: rerun again in a new transaction once the class is registered | No |

`detail` is a `RefusalDetail`: the text of the decode error, with each control character written as `\u{..}`, at most 1024 bytes (`REFUSAL_DETAIL_MAX_BYTES`; a longer text ends with ` [truncated]`).

Answer rows: one row per recorded refusal and per key replay, about 200 bytes plus its detail. A row lives for the retention period of the rerun's class; it does not expire for the class `forever`. Rows ≈ (recorded refusals + key replays per second) × the class period.

### Errors

`RerunInError<E, RerunCommandId>`, with `E` the error of the caller's driver. Each error names the caller's transaction after it (`transaction_after()`, a `CallerTransactionAfter`) and its retry rule (`retry()`, a `SendInRetry`), and has a code (`code()`, a `RerunInErrorCode`).

| Variant | When | Transaction after |
|---------|------|-------------------|
| `AppDatabaseNotDeclared` | The app does not declare the app database of the transaction | Unchanged |
| `HandleConnectFailed(SendInHandleError)` | The app's handle could not connect, install the schema, check the client family or read the installation id | Unchanged |
| `ValidationFailed { message, cause }` | A check before any statement refused the rerun: the command id could not be minted. The send gives the same variant | Unchanged |
| `ReleaseLineNewer { stored, own_line, seen }` | The database is at a release line above this build's | Usable, nothing written (`seen: FenceAnswered`); aborted (`seen: MissingFunction`) |
| `ReleaseLineSuperseded { own_line, to_line, seen }` | An advance away from this build's line is migrating | Usable, nothing written (`seen: FenceAnswered`); aborted (`seen: MissingFunction`) |
| `ReleaseLineNotYetAdvanced { stored, own_line }` | The database does not admit this build's line yet. Retry after the line settles | Usable, nothing written |
| `ReleaseLineMigrationFailed { failed }` | The advance to this build's line migrates, and the stored line records a migration of it that failed for good. The rerun reads this record once on the app's handle after a statement refused it as not yet advanced; a read that fails keeps `ReleaseLineNotYetAdvanced`. Not retryable: fix the cause, then run `horsies upgrade` with a build of the target line | Usable, nothing written |
| `TransactionOnOtherDatabase { database, expected, found }` | The transaction runs on a horsies database of another installation | Usable, nothing written |
| `Refused { command_id, refusal }` | The statements refused the rerun (`RerunRefused`) | Usable; the answer is written, except for `RetentionClassNotRegistered` |
| `ClientFamilyMismatch { stored, own }` | The database records another client family, or none | Usable, nothing written |
| `UnknownStoredFamily(UnknownStoredFamily)` | The family row holds a value that is not a client family | Usable, nothing written |
| `IdempotencyKeyRefused(IdempotencyKeyError)` | The idempotency key is not valid | Usable, nothing written |
| `RetryCodeNotDeclared { task_name, retry_code }` | The stored retry list names a custom code that the task does not declare | Usable, nothing written |
| `TaskNotRegistered { task_name }` | The stored retry list names a custom code, and the app does not register the task | Usable, nothing written |
| `HorsiesSchemaMissing { database, sql_state }` | The database of the transaction has no horsies schema (`42883`, `42P01`) | Aborted: roll back |
| `ReleaseLineNotRead { database, sql_state, cause }` | A statement met a missing function or table, and the read of the stored line failed | Aborted: roll back |
| `StatementFailed { database, sql_state, driver_error }` | The caller's driver failed a statement. Class `40`, class `08`, `57P01`-`57P03`, `25006`, `25P03`, `58030` and a lost connection: run the whole transaction again. After `25006`, close that connection before the retry (sqlx `PoolConnection::close`; with `tokio_postgres`, drop the `Client`): a pool keeps it, and the retry must reach the horsies primary. A transaction that you opened `READ ONLY`, or one on a replica, meets `25006` at every retry | Aborted: roll back |
| `RowRefused { database, detail }` | A row does not fit its statement: a defect of the adapter or of the statement | May have written: roll back |

`AsyncContext` and `TransactionNotUsable` do not occur in Rust: the adapter types prove an open transaction.

### Another Driver

Implement `CallerTransaction` for the transaction type of another driver:

<!-- rust-check: skip elided -- the library's trait, shown for reference -->
```rust
use std::future::Future;

use horsies::rerun::{CallerRow, CallerStatement, SqlStateOf};

pub trait CallerTransaction: Send {
    type Error: std::error::Error + Send + Sync + 'static;

    fn query_one(
        &mut self,
        statement: &CallerStatement,
    ) -> impl Future<Output = Result<CallerRow, Self::Error>> + Send;

    fn sql_state(error: &Self::Error) -> SqlStateOf;
}
```

`query_one` runs `statement.sql()` with `statement.parameters()` (each a `StatementValue`) in the transaction, and returns its one row as `CallerRow::new(values)`: one `StatementValue` per `statement.columns()` entry, decoded as the declared `CallerType`, SQL `NULL` as `StatementValue::Null`. It does not commit. `sql_state` classifies an error of the driver (`SqlStateOf`), as on [Send in Your Transaction](/horsies/rust/operations/send-in-your-transaction/).

**Install at startup.** The statement reads the retention classes in its snapshot. Install the schema on the app's handle at startup, before the first transaction that reruns: `app.install_schema().await` (see [Install at Startup](/horsies/rust/configuration/app-config/#install-at-startup)). Under `REPEATABLE READ` and `SERIALIZABLE`, a class that the first install registers after your snapshot is not seen, and the rerun is `Refused` with `RetentionClassNotRegistered`.

## Trace Carrier

With the feature `otel`, both calls hand the core the trace carrier that the global propagator injects for the caller's current OpenTelemetry context, with its trace id, as a send does. The new task stores it, so the attempt spans of the rerun are children of the caller's span. A rerun opens no span of its own. Without the feature, or with no valid span in the current context, the new task stores no carrier. The carrier of the source task is never copied. See [Tracing Setup](/horsies/rust/observability/tracing-setup/).

## RerunCommand

`RerunCommand::new(source_task_id, good_until, idempotency_key)`:

| Argument | Type | Meaning |
|----------|------|---------|
| `source_task_id` | `Uuid` | The terminal task to rerun |
| `good_until` | `Option<DateTime<Utc>>` | The latest start time of the new task; `None` for no limit |
| `idempotency_key` | `Option<String>` | The idempotency key of the rerun. The key rules are on [Atomic Enqueue and Topology](/horsies/operations/atomic-enqueue-and-topology/#make-the-send-repeatable-with-an-idempotency-key) |

## RerunEnqueuePolicy

The new task does not take the policy of its source.

| Constructor | Policy |
|-------------|--------|
| `RerunEnqueuePolicy::new(retention, retain_rerun_input, reservation_window)` | `Result<_, RerunError>`: refuses a reservation window that is not above zero, is above 30 days, or is finer than a microsecond (`Idempotency`) |
| `RerunEnqueuePolicy::standard(retain_rerun_input)` | The retention class `standard_30d` and a 24-hour reservation window |

- `retention` is an `EnqueueRetention`: `Default` (the class `standard_30d`), `Forever`, or `Period(RetentionDays)` (build the period with `horsies::RetentionDays::parse_period`). The policy derives the class key of the new task from it, for example `standard_7d`. A class that has no class row is refused when the rerun runs. See [Retention Config](/horsies/configuration/retention-config/).
- `retain_rerun_input: true` keeps the input of the new task, so that it can be rerun in turn.
- `reservation_window: chrono::Duration` is how long the idempotency key stays reserved.

## RerunOutcome

| Variant | Meaning |
|---------|---------|
| `Enqueued { new_task_id, source_task_id, rerun_root_task_id }` | The new task is written |
| `KeyReplay { existing_task_id }` | The idempotency key already holds this rerun command; the existing task answers |
| `KeyConflict { source_task_id, owner_task_id }` | Another command holds the idempotency key; `owner_task_id` is its task |
| `SourceLive { source_task_id }` | The source has not ended |
| `SourceAbsent { source_task_id, reason }` | No record has the id; `reason` is a `TaskAbsenceReason` |
| `SourceCorrupt { source_task_id, detail }` | The source history row does not decode |
| `NotEligible { source_task_id, reason }` | `NotEligibleReason::CompletedSource` or `WorkflowTask` |
| `InputUnavailable { source_task_id, disposition }` | The source stores no input; `disposition` is the stored reason, for example `DECLINED_BY_POLICY` or `OVER_BOUND` |
| `InputCorrupt { source_task_id, detail }` | The stored input fails its integrity or shape check |

## Things to Avoid

**Do not commit a transaction after an error whose `transaction_after()` is `Aborted` or `MayHaveWritten`.** Roll it back.

**Do not run `rerun_task_in` on a transaction of another database.** The statements refuse another installation (`TransactionOnOtherDatabase`) and a database with no horsies schema (`HorsiesSchemaMissing`).
