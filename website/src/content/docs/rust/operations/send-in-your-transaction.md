---
title: Send in Your Transaction
summary: Send a task or start a workflow in the caller's database transaction with Client::transaction, keep keyed calls and signals held in the transaction, and send through an outbox in a separate app database.
related: [../tasks/sending-tasks, ../configuration/app-config, ../operations/testing, ../../operations/send-in-your-transaction]
tags: [rust, caller transaction, CallerConnection, CallerTransaction, SendHeld, AnyHeldCall, outbox]
---

# Send in Your Transaction

Two questions choose the form:

| Are your tables in the Perennial database? | Which call do you make? | Use | What it guarantees |
|------|------|------|------|
| Yes | `send`, `start`, `send_batch`, `start_batch` or `rerun`, with no key | `tx.now()` | The run exists if and only if your transaction commits. |
| Yes | A call with a key, or a signal | `tx.after_commit()` | Perennial applies the call after your commit. The apply can refuse it: read the answer of the call. |
| No, in a separate app database | Any call | `tx.after_commit()`, through the outbox table of that database | The same as in the row above, while the app database keeps each commit that a worker has read. See [Failover of an App Database](/perennial/operations/send-in-your-transaction/#failover-of-an-app-database). |

`Client::transaction(&mut connection)` wraps a driver connection that holds an open transaction on the Perennial
database. A new run with no key is written in that transaction; every other call is held. `tx.now()` writes a send, a start, a
batch of each or a rerun: the run exists if and only if the caller commits, and a refusal comes before the commit.
`tx.after_commit()` holds every other call: Perennial applies it after the commit, and the apply can refuse
it. The transaction has no call of its own. Perennial never commits or rolls back for the caller. On a connection of another Perennial database a call is refused with
`CALLER_CONNECTION_OTHER_DATABASE`, and it writes nothing there.

The driver adapters are Cargo features: `tokio-postgres` for a `tokio_postgres::Transaction` and `sqlx` for a
`sqlx::Transaction`. Any type that implements `CallerConnection` works: its `CallerStatementError` says in `cause` whether the database refused the statement (`RefusedByDatabase`, with the `SqlState`), the connection is lost (`ConnectionLost`) or the driver failed with no answer of the database (`DriverFailed`). On `tokio_postgres::Transaction`, a parameter text that does not fit its type is refused by the server with SQLSTATE `22P02`, and the transaction is aborted.

## Send in the Caller's Transaction

<!-- rust-check: skip partial -- ChargeCard and ChargeInput are defined in the defining tasks page -->
```rust
use perennial::{Client, Reason};

pub async fn send_with_the_order(
    app: &Client,
    database_url: &str,
    order_id: &str,
) -> Result<String, Box<dyn std::error::Error>> {
    let (mut pg_client, connection) = tokio_postgres::connect(database_url, tokio_postgres::NoTls).await?;
    let connection_task = tokio::spawn(async move {
        let _ = connection.await;
    });
    let mut pg_tx = pg_client.transaction().await?;
    let sent = {
        let mut tx = app.transaction(&mut pg_tx);
        let call = ChargeCard::call(ChargeInput { account: order_id.to_owned(), cents: 500 });
        tx.now().send(call).await
    };
    let answer: Result<String, Box<dyn std::error::Error>> = match sent {
        Ok(on_commit) => {
            pg_tx.commit().await?;
            Ok(format!("exists after the commit: {}", on_commit.run.id()))
        }
        Err(reason) => {
            pg_tx.rollback().await?;
            Err(format!("send refused: {}", reason.code()).into())
        }
    };
    connection_task.abort();
    answer
}
```

- A caller-transaction call gives `Result<..., reason>`. It gives no `Maybe`: the caller's commit decides.
- `tx.now().send` gives `Ok(SentOnCommit { run })`, or `Err(TxSendReason)`: `CallerTransactionFailed(..)`, `InvalidCall(..)` or `DeployError(..)`.
- `tx.now()` also has `start`, `send_batch`, `start_batch` and `rerun`, with no key.
- The reason types of these calls and their exact code sets are in `perennial::sets` (`use perennial::sets::TxSendReason;`), not in the root of the crate. Each name has the same order of words: `Tx`, then `Keyed`, then `Batch`, then the call, then `Reason` (`TxKeyedBatchSendReason`).
- `tx.after_commit()` has every keyed call and every signal. Each one is held and applied after the commit. It gives `Ok(SendHeld { run, call })` or the held answer of its verb. Read the answer after the commit with `app.held_answer(&held.call)`: `HeldAnswer::Resolved(outcome)` with the outcome enum of the call, `CallNotCommittedYet`, `CallNotYetApplied` or `CallNotCommitted` (the transaction rolled back: the call never applies). `held.call.to_string()` is the text to store, and `text.parse::<AnyHeldCall>()` reads it back.
- When the apply refuses a held call, Perennial writes a `FeedEvent::HeldCallRefused` in the transaction that writes the answer. The [feed](/perennial/rust/monitoring/event-handlers/) holds it, and an `on_notice` handler of the worker that applied the call gets it.
- The answer comes after your commit, so a request that has answered its user does not see it. `AlreadySent` and `AlreadyStarted` are no refusals: they write no event, also when the run of the key has failed. Only `app.held_answer` gives them, for `repeat_records` after the apply (1 day by default). For a call that must start again after a failed run, choose the key as [Sending Tasks](/perennial/rust/tasks/sending-tasks/) says.
- `held.call.id()` is the id of a held call, a `uuid::Uuid`. A call that `str::parse::<AnyHeldCall>` read back has the same id, and the event of a refusal has it as `call_id`. Store the id with your own row in the transaction that holds the call, and find the row again from the event:

  ```rust
  use perennial::FeedEvent;
  use uuid::Uuid;

  /// The id of the held call that the event refuses: compare it with the stored `held.call.id()`.
  fn refused_call(event: &FeedEvent) -> Option<Uuid> {
      match event {
          FeedEvent::HeldCallRefused { call_id, .. } => Some(*call_id),
          FeedEvent::TaskRun(_)
          | FeedEvent::WorkflowRun(_)
          | FeedEvent::ChildProcessIncident { .. }
          | FeedEvent::ScheduleFireRefused { .. }
          | FeedEvent::TaskPlacementChanged { .. } => None,
      }
  }
  ```
- A held call waits until a worker applies it, also for days (no worker runs, or the value codec fails for a value of the call). Keep the wait shorter than the retention of the run: after that time retention can have removed the day of the call, and the apply refuses the call with `IdRangeClosed`.
- A failed call leaves the caller transaction able only to roll back. Run the whole transaction again (`AFTER_CALLER_TRANSACTION_RESTART`). A failed statement on the caller connection gives `CallerTransactionFailed` with its cause.
- The rule is the same for `tx` in a database step. After a failed call, a later statement or call of the body fails too, and the writes of the attempt do not commit.

## Start a Workflow in the Caller's Transaction

`tx.now().start(call)` writes a new run of a durable function or of a graph and gives `Ok(StartedOnCommit { run })`.
`tx.now().start_batch(calls)` writes 1 to 1,000 runs of one workflow, all or none, and gives
`Ok(BatchStartedOnCommit { runs })`:

<!-- rust-check: skip partial -- FulfilOrder and OrderInput are defined in the workflow pages -->
```rust
let started = {
    let mut tx = app.transaction(&mut pg_tx);
    tx.now().start(FulfilOrder::call(OrderInput { order_id })).await
};
match started {
    Ok(on_commit) => {
        pg_tx.commit().await?;
        println!("exists: {}", on_commit.run.id());
    }
    Err(reason) => {
        pg_tx.rollback().await?;
        println!("start refused: {}", reason.code());
    }
}
```

- Nothing of the workflow runs at the start. The transaction writes the row of the run and its first wake-up. After the commit a worker builds the graph, or runs the function for the first time.
- A refusal comes before the commit: a version that no worker registered, an input that does not fit, an item of a batch (`BatchItemRefused` with its index).
- The start does not read a run limit. The run arrives at its limit after the commit, as the run of a send does. At a full limit with `WhenFull::Refuse` it ends cancelled with `REFUSED_BY_RUN_LIMIT`, and with `WhenFull::Wait` it waits for a place. `start_keyed` is held, and its answer names a full limit (`RunLimitFull`).
- A delay and a relative deadline count from the time of the call.
- A held signal to the run arrives after the commit. The run can be at work by then. A signal that comes before the run waits for it stays in the buffer of the run.
- There is no answer to read later: the commit decides. When the connection is lost at the `COMMIT`, keep the run and read `app.state(&run)`: `Ok(..)` means that the transaction committed. `RunNotFoundMayStillCommit` means that no commit is visible yet: the transaction is open, or it rolled back. `RunNotFound` means that the run never exists.

## Isolation Level

The calls run in your transaction, so they take its isolation level. Begin it at READ COMMITTED, the default of PostgreSQL. Perennial sets the level of its own transactions itself.

At REPEATABLE READ or SERIALIZABLE, PostgreSQL can refuse a call with the SQLSTATE `40001`, when another transaction changed a row that the call needs. The call then gives `CallerTransactionFailed`. Roll back and run the whole transaction again.

`perennial check --live` gives the finding `SERVER_DEFAULT_ISOLATION_NOT_READ_COMMITTED` when a transaction that names no level gets another one.

Behind a pooler in transaction mode, change a setting with `SET LOCAL` only. A session-level `SET`, for example of `synchronous_commit`, stays on the server session and holds for the next client, which can be a worker of Perennial. See [No Session Settings on a Shared Connection](/perennial/troubleshooting/pgbouncer/#no-session-settings-on-a-shared-connection).

## Separate App Database and Outbox

`Config::app_database(AppDatabase::new("billing", url, RelayWake::ListenOnDatabaseUrl))` declares a second database.
A caller transaction on it (`app.transaction_in(&mut connection, "billing")`) wraps an `OutboxTransaction`. It has only
`tx.after_commit()`, with every call. Each call then writes one outbox row in that transaction; a worker relays the row to the Perennial database after the commit.

- `RelayWake` is required: `RelayWake::ListenOnDatabaseUrl`, `RelayWake::ListenOnSessionUrl(url)` or `RelayWake::Poll(every)` (at least 100 ms).
- `AppDatabase::schema(name)` names the schema that holds the outbox table; the default is `public`.
- `app.ops().install_outbox("billing").await` installs the outbox table and its queue index. The answer is `OutboxInstalled`, `OutboxAlreadyCurrent` or `OutboxNotInstalled(reason)`. The schema itself must exist. The exact DDL statements are on [App Outbox SQL](/perennial/operations/app-outbox-ddl/).
- An outbox row uses payload version 4 (the names form). Pre-1.0 has no migration for outbox rows of another build: a row of an unknown payload version is refused with its found version, so drain the outbox rows of each app database before you upgrade the workers and producers that write and relay them.
- The outbox relay sends the row as a new call after commit. A rollback of the app transaction rolls back its outbox rows with it.

## Install at Startup

The first worker (`serve`) installs the schema of the Perennial database, or validates the schema that is there. A client
with no worker installs nothing. `Client::create` does no I/O. Call `app.ops().install_outbox(database)` after the schema of an app database exists and
before the first outbox transaction on it. The live check reports an outbox table that is missing
(`APP_DATABASE_OUTBOX_MISSING`) or old (`APP_DATABASE_OUTBOX_SCHEMA_OLD`), an app database that is the Perennial database
(`APP_DATABASE_IS_ENGINE_DATABASE`) and one that cannot be read (`APP_DATABASE_UNREADABLE`).

A worker compares the installation id of each app database with the id of the Perennial database at its start. The same
id refuses the start with `APP_DATABASE_IS_ENGINE_DATABASE`. An app database that the worker cannot read does not stop
the start: the worker writes one WARNING record with the outcome `APP_DATABASE_UNREACHABLE` on the logger
`perennial.worker`. A relay that listens polls every 5 seconds until its `LISTEN` works, and the worker tries it again by
itself. Until then, the health check `AppDatabaseRelays` fails, and the live check gives the finding
`APP_DATABASE_RELAY_WITHOUT_LISTEN`. A `LISTEN` that can never work refuses the start: a URL through a transaction
pooler, a refused setting, a wrong password, or a database that does not exist.

A durable function writes your rows in a
[database step](/perennial/rust/concepts/workflows/workflow-api/#database-steps). The body of the step gets a caller
transaction on the Perennial database.

The reasons and their retry conditions are on [Errors Reference](/perennial/tasks/errors/). The shared behaviour of
caller transactions is on [Send in Your Transaction](/perennial/operations/send-in-your-transaction/).
