---
title: Sending Tasks
summary: Send a task with Client::send, send once per key with Once, send batches, handle the Sent, NotSent and MaybeSent outcomes, and repair a lost reply.
related: [defining-tasks, retrieving-results, ../configuration/app-config, ../../tasks/errors]
tags: [rust, send, delay, SendOutcome, KeyedSendOutcome, Once, idempotency, retention]
---

# Sending Tasks

A task type makes a call with `Task::call(input)` or `BlockingTask::call(input)`. That gives a `TaskCall<Input, Output, Error>`. `Client::send` writes one run for the call. Its answer is a closed outcome, never a `Result`:

| Outcome | Meaning |
|---|---|
| `SendOutcome::Sent(sent)` | The run is committed. `sent.run` is a typed `TaskRunRef<Input, Output, Error>`. |
| `SendOutcome::NotSent(reason)` | Nothing was written and nothing will be. `reason.code()` names the cause; `reason.retry()` says what must change before a second try works. |
| `SendOutcome::MaybeSent(maybe)` | The reply was lost and the write may have committed. Never call `send` again. Repair with `app.repeat(maybe)`. |

`SendOutcome` is `#[must_use]`. `?` does not compile on it on purpose: `?` would turn a lost reply into a failure.

## Send a Task

```rust
use std::time::Duration;

use perennial::{Attempt, AttemptStop, Client, NoError, Reason, SendOutcome, Task, TaskSpec};

pub struct SendReceipt;

#[perennial::task]
impl Task for SendReceipt {
    const NAME: &'static str = "send_receipt";
    type Input = String;
    type Output = ();
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(perennial::Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, input: String) -> Result<(), AttemptStop<NoError>> {
        let _ = input;
        Ok(())
    }
}

pub async fn send_receipt(app: &Client, order_id: String) -> String {
    match app.send(SendReceipt::call(order_id)).await {
        SendOutcome::Sent(sent) => sent.run.id().to_string(),
        SendOutcome::NotSent(reason) => format!("not sent: {} (retry: {})", reason.code(), reason.retry()),
        SendOutcome::MaybeSent(maybe) => format!("reply lost: repair with app.repeat ({})", maybe.reason),
    }
}
```

A call of the client repeats a lost write and retries a passing fault inside the call, within `give_up_after` (5 s by default), always with the same run id. Only after that does it give `NotSent` or `MaybeSent`. A call of `attempt.app()`, from the body of a task, is one try: repair its `MaybeSent` with `attempt.app().repeat(maybe)`.

## Send Options

The options are builder calls on the call:

| Call | Meaning |
|---|---|
| `.delay(until)` | The task starts no earlier than this delay or instant after the send. `until` is a `Duration` or an instant. Without it, the task starts when a worker claims it. |
| `.start_by(start_by)` | The latest time at which an attempt may begin: `StartBy::FirstAttempt(time)` or `StartBy::EveryAttempt(time)`. |
| `.priority(n)` | The priority of the run, 1 (highest) to 100. No call: the queue's priority. |
| `.queue(queue)` | The queue of this send. No call: the task's queue. |
| `.retention(retention)` | The retention of the run: `Retention::days(n)` or `Retention::forever()`. No call: the client carries none and the core uses the registered task definition's retention class. It must be one that a registered definition uses. Another one gives `NotSent` with the deploy error `RETENTION_CLASS_NOT_REGISTERED`. |

```rust
use std::time::Duration;

use perennial::{Retention, StartBy, TaskCall};

pub fn receipt_call(order_id: String) -> TaskCall<String, (), perennial::NoError> {
    SendReceipt::call(order_id)
        .delay(Duration::from_secs(300))
        .start_by(StartBy::FirstAttempt(Duration::from_secs(3_600)))
        .priority(10)
        .retention(Retention::days(30))
}
```

## Keyed Send: One Run per Key

A key names one request of one task or workflow. It has 1 to 255 bytes and no NUL character (`TextHasNul`). The same key text of two definitions names two requests. A request is the input and the options of the call: the delay, the start bound or the deadline, the priority, the retention and the queue.

While a keyed run is open, and for `keep` after it ends, the same request gives the existing run: `AlreadySent`. Another input or another option under the same key gives `KeyConflict`. Use ordered collections (`Vec`, `BTreeMap`, `BTreeSet`) in the input of a keyed call: a `HashMap` or a `HashSet` writes its entries in another order in each process, and that is another input. Give the delay and the start bound as a `Duration`: an instant that the code computes from its clock is another request at each call. `Once::forever(key)` keeps the key with no end. A lost reply of a keyed send is repaired by the same call again, or by `app.repeat(maybe)`. Both can answer `AlreadySent` or `KeyConflict`.

- The window of `keep` starts at each end of the run, also when the run failed, was cancelled or passed its deadline. Inside it no new run starts: the same request gives the ended run (`AlreadySent`), and another request gives `KeyConflict`. `AlreadySent` does not say that the run has ended: read it with `app.run_for_key(..)`.
- Choose the key by what it names:
  - One request, for example an idempotency header or the id of an event. Set `keep` to the time in which a repeat can come. The repeat gets the run of the first call, also a failed one.
  - A thing that your code may try again after a failure, for example an invitation. Put a round into the key: `Once::keep(format!("invite-{id}-{round}"), length)`. Store `round` with the thing, and raise it for each new try. A repeat in one round gives the run of that round.
  - "One open run at a time": `Once::keep(key, Duration::ZERO)`. Each end of the run frees the key, also a completed one.
- `app.rerun(&run, reason)` makes a new run of a failed one, also inside the window. The key still names the first run.

```rust
use std::time::Duration;

use perennial::{Client, KeyedSendOutcome, Once};

pub async fn send_once(app: &Client, order_id: &str) -> String {
    let key = Once::keep(format!("receipt-{order_id}"), Duration::from_secs(24 * 3_600));
    match app.send_keyed(SendReceipt::call(order_id.to_owned()), key).await {
        KeyedSendOutcome::Sent(sent) => format!("sent: {}", sent.run.id()),
        KeyedSendOutcome::AlreadySent(already) => format!("sent before: {}", already.run.id()),
        KeyedSendOutcome::KeyConflict(conflict) => format!("key names another request: {}", conflict.run.id()),
        KeyedSendOutcome::NotSent(reason) => format!("not sent: {}", reason.code()),
        KeyedSendOutcome::MaybeKeyedSent(maybe) => format!("call send_keyed again with the same call: {}", maybe.reason),
    }
}
```

A repeat that the library makes inside one call, after a lost reply, is the same call with the same run id, so it answers `Sent`. A second `send_keyed` after a committed first call answers `AlreadySent`. `app.run_for_key(SendReceipt::definition(), "key-text")` reads the run that a key names.

## Batches

`app.send_batch(calls)` writes 1 to 1,000 runs of one task in one transaction. `send_batch_keyed` takes `Vec<(TaskCall, Once)>`. The outcome is `BatchSent` with one `Sent` per item in input order (`send_batch_keyed`: `KeyedBatchSent` with one `Sent` or `AlreadySent` per item), or one `NotSent` for the whole batch: a batch commits every item or none. A batch can lose its reply too: `MaybeBatchSent`, repaired only with `app.repeat(maybe)`; with keys `MaybeKeyedBatchSent`, repaired by the same call again or by `app.repeat(maybe)`. These reasons name the item (`item`, from 0) that stopped the batch: `BatchItemRefused` with its `cause`, `BatchItemKeyConflict` with the run `existing` that the key names, or `BatchItemRunLimitFull` with the `limit`.

```rust
use perennial::{BatchSendOutcome, Client};

pub async fn send_batch_example(app: &Client, order_ids: Vec<String>) -> String {
    let calls: Vec<_> = order_ids.into_iter().map(SendReceipt::call).collect();
    match app.send_batch(calls).await {
        BatchSendOutcome::BatchSent(batch) => format!("{} runs sent", batch.answers.len()),
        BatchSendOutcome::NotSent(reason) => format!("nothing sent: {}", reason.code()),
        BatchSendOutcome::MaybeBatchSent(maybe) => format!("batch not confirmed: {}", maybe.reason),
    }
}
```

## Lost Replies

A reply can be lost after the commit. The outcome is then `MaybeSent`, `MaybeStarted`, `MaybeSignaled` or `MaybeRerun`, and with a key `MaybeKeyedSent`, `MaybeKeyedStarted`, `MaybeKeyedSignaled` or `MaybeKeyedRerun`; a command gives `MaybeApplied`. `maybe.reason.retry()` says the repair. A `MaybeApplied` has `SameCallReadsTheState`: the same command again is safe, and its answer says which state it found (see [The Same Call Again](/perennial/tasks/errors/#the-same-call-again)).

| `reason.retry()` | Repair |
|---|---|
| `RetryCondition::SameCallAgain` | The call had a key. Call the same call again, or call `app.repeat(maybe)`. The key can name the run of another call: the answer is then `AlreadySent` or `KeyConflict`. |
| `RetryCondition::OnlyAsRepeat` | The call had no key. Call `app.repeat(maybe)`. Never call `send` again: it writes a second run. |

```rust
use perennial::{Client, SendOutcome};

pub async fn send_and_repair(app: &Client, order_id: String) -> String {
    match app.send(SendReceipt::call(order_id)).await {
        SendOutcome::Sent(sent) => sent.run.id().to_string(),
        SendOutcome::NotSent(reason) => format!("not sent: {}", reason.code()),
        SendOutcome::MaybeSent(maybe) => match app.repeat(maybe).await {
            SendOutcome::Sent(sent) => sent.run.id().to_string(),
            other => format!("repair did not commit: {other:?}"),
        },
    }
}

pub async fn repair_stored(app: &Client, stored: &str) -> Result<String, String> {
    let maybe = SendReceipt::parse_lost_send(stored).map_err(|reason| reason.to_string())?;
    match app.repeat(maybe).await {
        SendOutcome::Sent(sent) => Ok(sent.run.id().to_string()),
        other => Err(format!("repair did not commit: {other:?}")),
    }
}
```

While the database does not answer, `app.repeat` gives the same `Maybe` outcome again: the first call may still have written the run. Call `app.repeat` again later.

`maybe.to_text()` stores the maybe. It holds the request input: store it as private data. `SendReceipt::parse_lost_send(text)` reads it back, typed for `app.repeat`. `SendReceipt::parse_lost_keyed_send(text)` reads back the text of a keyed send. Each refuses the text of the other with `TextOfAnotherKind`.

The library does not resend a send on its own after a `MaybeSent`. A retry policy of the task applies to attempts of the task body, not to the send.

## Sending from a Transaction

`app.transaction(&mut connection)` wraps a driver connection that holds an open transaction on the Perennial database. A send or a start with no key is written in that transaction: the run exists if and only if the caller commits. Perennial never commits or rolls back for the caller. See [Send in Your Transaction](/perennial/rust/operations/send-in-your-transaction/).
