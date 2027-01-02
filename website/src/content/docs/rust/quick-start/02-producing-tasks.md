---
title: Producing Tasks
summary: Send a task with Client::send, send once per key with Once, add send options, and wait for the outcome with WaitAnswer and WaitError.
related: [getting-started, 01-configuring-perennial, 03-defining-workflows, ../tasks/sending-tasks, ../tasks/retrieving-results]
tags: [rust, quickstart, send, Once, SendOutcome, WaitAnswer, retrieval]
---

# Producing Tasks

A task type makes a call with `Task::call(input)` or `BlockingTask::call(input)`. `Client::send` writes one run for
the call; `Client::wait` waits for its end. Both are `async` methods of the client.

## Send and Wait

```rust
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Client, Execution, PerennialError, Once, SendOutcome, Task, TaskSpec,
    KeyedSendOutcome, Reason, WaitAnswer, WaitError,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Order {
    pub order_id: String,
    pub cents: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Receipt {
    pub receipt_id: String,
}

#[derive(Debug, Clone, PerennialError, Serialize, Deserialize)]
pub enum OrderError {
    #[perennial(code = "DECLINED")]
    Declined { reason: String },
}

pub struct ValidateOrder;

#[perennial::task]
impl Task for ValidateOrder {
    const NAME: &'static str = "validate_order";
    type Input = Order;
    type Output = Receipt;
    type Error = OrderError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, input: Order) -> Result<Receipt, AttemptStop<OrderError>> {
        if input.cents <= 0 {
            return Err(OrderError::Declined { reason: "amount must be positive".to_owned() }.into());
        }
        Ok(Receipt { receipt_id: input.order_id })
    }
}

pub async fn place_order(app: &Client, order: Order) -> String {
    let key = Once::keep(format!("order-{}", order.order_id), Duration::from_secs(24 * 3_600));
    let run = match app.send_keyed(ValidateOrder::call(order.clone()), key).await {
        KeyedSendOutcome::Sent(sent) => sent.run,
        KeyedSendOutcome::AlreadySent(already) => already.run,
        KeyedSendOutcome::KeyConflict(conflict) => {
            return format!("key names another request: {}", conflict.run.id());
        }
        KeyedSendOutcome::NotSent(reason) => return format!("not sent: {}", reason.code()),
        KeyedSendOutcome::MaybeKeyedSent(maybe) => {
            return format!("call send_keyed again with the same call: {}", maybe.reason);
        }
    };
    match app.wait(&run, Duration::from_secs(30)).await {
        Ok(WaitAnswer::Completed(receipt)) => receipt.receipt_id,
        Ok(WaitAnswer::StillOpen(open)) => format!("still open: {}", open.state),
        Err(WaitError::Failed(OrderError::Declined { reason })) => format!("declined: {reason}"),
        Err(WaitError::NotCompleted(failure)) => format!("ended without a value: {}", failure.reason),
        Err(WaitError::NotRead(reason)) => format!("wait failed: {}", reason.code()),
    }
}
```

List `ValidateOrder` in the `Definitions` of the sender and of the worker (`Definitions::new().task::<ValidateOrder>()`), and run a worker with it, as in [Getting Started](/perennial/rust/quick-start/getting-started/). A send of a task that no worker has registered is refused with `TASK_NOT_REGISTERED`, and it writes nothing.

- `SendOutcome::Sent(sent)` holds the typed `TaskRunRef` in `sent.run`. `SendOutcome::NotSent(reason)` writes nothing; `reason.code()` names the cause and `reason.retry()` says when a second call can work. `SendOutcome::MaybeSent(maybe)` means the reply was lost: call `app.repeat(maybe)`, never `send` again.
- A keyed send gives `KeyedSendOutcome`: `Sent(sent)` for a new run, `AlreadySent(already)` for the run of an earlier, equal send, `KeyConflict(conflict)`, `NotSent(reason)` or `MaybeKeyedSent(maybe)`. `Once::keep(key, keep)` keeps the key for `keep` after the run ends; `Once::forever(key)` keeps it with no end.
- A write outcome is `#[must_use]`. `?` does not compile on it on purpose.
- `WaitAnswer::Completed(value)` is the result. `WaitAnswer::StillOpen(open)` means the maximum wait passed and the run is open. `WaitError::Failed(error)` holds the declared error as itself; `WaitError::NotCompleted(failure)` holds a `TaskRunEndReason`; `WaitError::NotRead(reason)` is a failed read.

## Send Options

Options are builder calls on the call:

<!-- rust-check: skip partial -- statements of a function body, not a module -->
```rust
use std::time::Duration;

use perennial::{Retention, StartBy};

let call = ValidateOrder::call(order)
    .delay(Duration::from_secs(60))
    .start_by(StartBy::EveryAttempt(Duration::from_secs(3_600)))
    .priority(10)
    .retention(Retention::days(30));
```

`Client::send_batch(calls)` sends 1 to 1,000 calls of one task in one transaction; `send_batch_keyed` takes
`Vec<(TaskCall, Once)>`. The batch outcome is `BatchSendOutcome::BatchSent`, `NotSent` or `MaybeBatchSent`, and
with keys `KeyedBatchSendOutcome::KeyedBatchSent`, `NotSent` or `MaybeKeyedBatchSent`. See
[Sending Tasks](/perennial/rust/tasks/sending-tasks/) for the outcomes, lost replies and transactions.

## The Next Step

Continue with [Defining Workflows](/perennial/rust/quick-start/03-defining-workflows/).
