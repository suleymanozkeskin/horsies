---
title: Rerun in Your Transaction
summary: Rerun a failed, cancelled or deadline-passed run inside the caller's database transaction with tx.now().rerun and tx.after_commit().rerun_keyed, and read the answer after the commit.
related: [send-in-your-transaction, testing, ../tasks/sending-tasks, ../../operations/send-in-your-transaction]
tags: [rust, caller transaction, rerun, CallerTransaction, RerunOnCommit, RerunHeld, HeldRerun]
---

# Rerun in Your Transaction

`Client::rerun(&run, reason)` and `Client::rerun_keyed(&run, key, reason)` rerun a failed, cancelled or
deadline-passed run outside a transaction. Inside a caller transaction that holds an open transaction on the Perennial
database, `tx.now().rerun` writes the new run in that transaction: the rerun exists if and only if the
caller commits. Perennial never commits or rolls back for the caller.

## Rerun in the Caller Transaction

```rust
use perennial::{Client, Reason};

pub async fn rerun_in_the_order(
    app: &Client,
    database_url: &str,
    source: &perennial::TaskRunRef<String, (), perennial::NoError>,
) -> Result<String, Box<dyn std::error::Error>> {
    let (mut pg_client, connection) = tokio_postgres::connect(database_url, tokio_postgres::NoTls).await?;
    let connection_task = tokio::spawn(async move {
        let _ = connection.await;
    });
    let mut pg_tx = pg_client.transaction().await?;
    let answer = {
        let mut tx = app.transaction(&mut pg_tx);
        match tx.now().rerun(source, "operator retry").await {
            Ok(on_commit) => {
                pg_tx.commit().await?;
                Ok(format!("rerun exists after the commit: {}", on_commit.run.id()))
            }
            Err(reason) => {
                pg_tx.rollback().await?;
                Err(format!("rerun refused: {}", reason.code()).into())
            }
        }
    };
    connection_task.abort();
    answer
}
```

- `tx.now().rerun` gives `Ok(RerunOnCommit { run })`, or an `Err` of the rerun reason type. The source run ref decides whether the new run is a task run, a durable-function run or a graph run.
- `tx.after_commit().rerun_keyed` gives `Ok(RerunHeld { run, call })` or an `Err` of the keyed rerun reason type. It is held in the transaction and applied after the commit. Read its answer with `app.held_answer(&held.call)`. `held.call.to_string()` is the text to store, and `text.parse::<AnyHeldCall>()` reads a stored held call back.
- Both forms read the source at the call. A source that completed, that is open, that does not exist or that is a run of another definition gives an `Err` with this reason before the commit.
- A failed call leaves the caller transaction able only to roll back. Run the whole transaction again (`AFTER_CALLER_TRANSACTION_RESTART`).
- A caller transaction on a separate app database (`app.transaction_in(&mut connection, "name")`) writes one outbox row for a rerun of `tx.after_commit()`; a worker relays it after the commit. See [Send in Your Transaction](/perennial/rust/operations/send-in-your-transaction/#separate-app-database-and-outbox).

## Rerun Outside a Transaction

```rust
use perennial::{Client, RerunOutcome};

pub async fn rerun_task(app: &Client, run: &perennial::TaskRunRef<String, (), perennial::NoError>) -> String {
    match app.rerun(run, "operator retry").await {
        RerunOutcome::Rerun(rerun) => rerun.run.id().to_string(),
        RerunOutcome::NotRerun(reason) => format!("not rerun: {}", reason.code()),
        RerunOutcome::MaybeRerun(maybe) => format!("rerun not confirmed: {}", maybe.reason),
    }
}
```

- `RerunOutcome::Rerun(rerun)` holds the new typed run ref in `rerun.run`. `NotRerun(reason)` writes nothing; `reason.retry()` says when another call can work. `MaybeRerun(maybe)` means the reply was lost: call `app.repeat(maybe)`, which also takes the `MaybeStarted` of a graph start.
- `app.rerun_keyed(&run, key, reason)` takes a `Once` and gives `KeyedRerunOutcome`: `Rerun(rerun)`, `AlreadyRerun(already)`, `KeyConflict(conflict)`, `NotRerun(reason)` or `MaybeKeyedRerun(maybe)`. After a lost reply the same call again is safe, and so is `app.repeat(maybe)`.
- A rerun of a task run has the queue, the priority of that queue, the attempts and the run limit that the task has now. A rerun of a workflow run keeps the version and the run limit of its source. A rerun of a failed, cancelled or deadline-passed run gets a new run id and the origin `Origin::RerunOf`.
- Only a failed, cancelled or deadline-passed run can be rerun. A rerun of an open run or of a run of another state is refused with the reason's code and retry condition.

The keyed and unkeyed rerun outcomes are on [Sending Tasks](/perennial/rust/tasks/sending-tasks/#lost-replies). The
install of the outbox table is on [Send in Your Transaction](/perennial/rust/operations/send-in-your-transaction/). The
shared behaviour of caller transactions is on [Send in Your Transaction](/perennial/operations/send-in-your-transaction/).
