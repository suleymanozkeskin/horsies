---
title: Crash-Safe Multi-Step Work
summary: Put steps with side effects in tasks and the control flow in a durable function. A record of every step replays after a crash, and idempotency keys make outside effects safe to repeat.
related: [../concepts/workflows/workflow-api, ../concepts/workflows/typed-node-builder, ../tasks/defining-tasks, ../tasks/sending-tasks, ../operations/testing]
tags: [rust, guide, durable function, DurableFunction, WorkflowContext, RunStop, idempotency, crash safety]
---

# Crash-Safe Multi-Step Work

A durable function records every call that it makes on `WorkflowContext`. When the process that drives the wake-up
dies, a new wake-up replays the body from the record: each recorded call gives the answer that it gave before, and
the body goes on from the first call that has no answer yet. Put each side effect in a task step: a task
attempt runs again after a crash when the retry policy of the task names the code of that loss.

## Define the Steps and the Flow

```rust
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, DurableFunction, DurableFunctionSpec, Execution, PerennialError, NoError,
    PROCESS_LOSS_CODES, Retry, RunDeadline, RunStop, Task, TaskSpec, WorkflowContext,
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
    pub amount: i64,
}

#[derive(Debug, Clone, PerennialError, Serialize, Deserialize)]
pub enum PaymentError {
    #[perennial(code = "DECLINED")]
    Declined { reason: String },
}

pub struct ChargeCard;

#[perennial::task]
impl Task for ChargeCard {
    const NAME: &'static str = "charge_card";
    type Input = Order;
    type Output = Receipt;
    type Error = PaymentError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .retry(Retry::fixed(3, Duration::from_secs(1)).on_built_in(PROCESS_LOSS_CODES))
    }

    async fn run(attempt: Attempt, input: Order) -> Result<Receipt, AttemptStop<PaymentError>> {
        let _idempotency_key = attempt.operation_key();
        if input.cents <= 0 {
            return Err(PaymentError::Declined { reason: "amount must be positive".to_owned() }.into());
        }
        Ok(Receipt { receipt_id: format!("charge-{}", input.order_id), amount: input.cents })
    }
}

pub struct EmailReceipt;

#[perennial::task]
impl Task for EmailReceipt {
    const NAME: &'static str = "email_receipt";
    type Input = Receipt;
    type Output = ();
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .retry(Retry::fixed(3, Duration::from_secs(1)).on_built_in(PROCESS_LOSS_CODES))
    }

    async fn run(_attempt: Attempt, _input: Receipt) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

pub struct Checkout;

#[perennial::workflow]
impl DurableFunction for Checkout {
    const NAME: &'static str = "checkout";
    const VERSION: u16 = 1;
    type Input = Order;
    type Output = Receipt;
    type Error = PaymentError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::After(Duration::from_secs(3_600)))
    }

    async fn run(ctx: WorkflowContext, input: Order) -> Result<Receipt, RunStop<PaymentError>> {
        let receipt = match ctx.run_step(ChargeCard::step_call(input)).await {
            Ok(receipt) => receipt,
            Err(perennial::StepError::Failed(error)) => return Err(error.into()),
            Err(perennial::StepError::NotCompleted(failure)) => return Err(failure.into()),
        };
        let _ = ctx.run_step(EmailReceipt::step_call(receipt.clone())).await?;
        ctx.sleep(Duration::from_secs(60)).await;
        Ok(receipt)
    }
}
```

- The impl of a durable function carries `#[perennial::workflow]`, which is required. It scans the body at compile time and refuses a clock read, randomness, file access, network or other I/O. Do the side effects in tasks.
- A body returns `Result<T, RunStop<E>>`. `Err(error.into())` ends the run with the declared error. `Err(failure.into())` ends it failed with a step that did not complete as its cause. `?` works on a step with no declared error, and on a step whose declared error is the error of the run; a step with another declared error must be matched or converted to the error of the run.
- `ctx.sleep(until).await` suspends with no worker seat. A durable function has no cancel grace; cleanup time belongs on the tasks that do the work.
- A replay that differs from the record quarantines the run. Declare a `Patch::new("name")` and branch on `ctx.patch_applies(PATCH).await` for a small change of a deployed body. See [Workflow API](/perennial/rust/concepts/workflows/workflow-api/).

## Start Each Checkout Once

A workflow start can carry an idempotency key with `Client::start_keyed(call, Once::keep(key, keep))`. While the run
is open, and for `keep` after it ends, the same start with the key gives the existing run (`AlreadyStarted`);
another start with the same key gives `KeyConflict`. A lost reply of a keyed start is repaired by the same call again.

```rust
use std::time::Duration;

use perennial::{Client, KeyedStartOutcome, Once, Reason};

pub async fn start_checkout(app: &Client, order: Order) -> String {
    let key = Once::keep(format!("checkout-{}", order.order_id), Duration::from_secs(86_400));
    match app.start_keyed(Checkout::call(order), key).await {
        KeyedStartOutcome::Started(started) => started.run.id().to_string(),
        KeyedStartOutcome::AlreadyStarted(already) => already.run.id().to_string(),
        KeyedStartOutcome::KeyConflict(conflict) => format!("key names another start: {}", conflict.run.id()),
        KeyedStartOutcome::NotStarted(reason) => format!("not started: {}", reason.code()),
        KeyedStartOutcome::MaybeKeyedStarted(maybe) => format!("call start_keyed again with the same call: {}", maybe.reason),
    }
}
```

An outside system with its own idempotency key must use a stable key of the effect. `attempt.operation_key()` is the
same in every attempt of the run and in every rerun of it: pass it to the outside system as its key. A task attempt runs again after a
lost process or a lost claim only when its retry policy names the code of that loss, as the two tasks above do with
`PROCESS_LOSS_CODES`. With no `retry`, a task has at most one attempt. `ATTEMPT_LOST_NOT_HELD_BY_WORKER` is not in
`PROCESS_LOSS_CODES`: its body has normally run to its end. The key makes the repeated call safe there.

## Test the Failure Paths

`TestRuntime::run(definitions, TestSettings::new(url), async |rt| { .. }).await` runs the engine in the test process
on a real PostgreSQL test database. Use `rt.crash_at(CrashPoint::ChildProcessDiesInBody)`, `rt.lose_worker()`,
`rt.lose_next_reply(CallName::Send)` and `rt.clock().advance(by)` to test a crash, a lost worker, a lost reply and a
timer after a restart. See [Testing](/perennial/rust/operations/testing/).
