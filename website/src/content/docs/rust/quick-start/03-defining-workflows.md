---
title: Defining Workflows
summary: Define a graph with Graph and GraphBuilder or a durable function with DurableFunction and WorkflowContext, both with #[perennial::workflow], and start them with Client::start.
related: [02-producing-tasks, 04-scheduling, ../concepts/workflows/workflow-api, ../concepts/workflows/typed-node-builder, ../concepts/workflows/subworkflows]
tags: [rust, quickstart, workflow, Graph, DurableFunction, GraphBuilder, WorkflowContext]
---

# Defining Workflows

Perennial has two forms of workflow. A graph builds a DAG from the input when the run starts. A durable function runs
an `async fn` body that calls steps, waits and sleeps. Both impls carry `#[perennial::workflow]`, which is required and
denies `unused_must_use` on the builder or body.

## Define a Graph

```rust
use std::time::Duration;

use perennial::{
    AllOf, Attempt, AttemptStop, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, NoError, RunDeadline, Task,
    TaskSpec,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderInput {
    pub order_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Receipt {
    pub receipt_id: String,
}

pub struct ReserveStock;

#[perennial::task]
impl Task for ReserveStock {
    const NAME: &'static str = "reserve_stock";
    type Input = OrderInput;
    type Output = Receipt;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, input: OrderInput) -> Result<Receipt, AttemptStop<NoError>> {
        Ok(Receipt { receipt_id: input.order_id })
    }
}

pub struct FulfilOrder;

#[perennial::workflow]
impl Graph for FulfilOrder {
    const NAME: &'static str = "fulfil_order";
    const VERSION: u16 = 1;
    type Input = OrderInput;
    type Output = Receipt;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            RunDeadline::After(Duration::from_secs(3_600)),
            OrderInput { order_id: "order-1".to_owned() },
        )
    }

    fn build(g: &mut GraphBuilder, input: OrderInput) -> GraphEnd<Receipt> {
        let stock = g.task("reserve", ReserveStock::node_call(input));
        g.end(&stock, AllOf::new().completed(&stock))
    }
}
```

- Required: `NAME`, `VERSION`, the execution word, the deadline (`RunDeadline::After(..)` or `RunDeadline::NoDeadline`) and one check input in `GraphSpec::new(execution, deadline, check_input)`. `.check_input(input)` adds more check inputs, up to 100 in all.
- `GraphBuilder` makes nodes with `g.task(id, call)`, `g.task_after(id, call, join)`, `g.child(id, call)`, `g.child_after(id, call, join)`, `g.sleep(id, until)`, `g.signal_wait(id, signal.arrival(), until)`, `g.join(id, join)` and `g.publish_as(&node, VALUE)`.
- Joins are `AllOf::new()`, `AnyOf::new()` and `QuorumOf::new(min)`. Add members with `.completed(&node)`, `.ended(&node)`, `.all_completed(&nodes)`, `.all_ended(&nodes)` and `.join(other)`. `g.end(&node, join)` ends the graph; every sink node must be in the join.
- `#[perennial::workflow]` scans the `build` body at compile time and refuses a clock read (`GRAPH_BUILDER_READS_CLOCK`). The builder is pure.

## Define a Durable Function

```rust
use std::time::Duration;

use perennial::{
    BoundedWaitAnswer, DurableFunction, DurableFunctionSpec, Execution, PerennialError, RunDeadline,
    RunStop, Signal, WorkflowContext,
};
use serde::{Deserialize, Serialize};

pub const APPROVAL: Signal<(), ()> = Signal::new("approval", 5);

#[derive(Debug, Clone, PerennialError, Serialize, Deserialize)]
pub enum OrderError {
    #[perennial(code = "NOT_APPROVED")]
    NotApproved { order_id: String },
}

pub struct OrderFlow;

#[perennial::workflow]
impl DurableFunction for OrderFlow {
    const NAME: &'static str = "order_flow";
    const VERSION: u16 = 1;
    type Input = OrderInput;
    type Output = Receipt;
    type Error = OrderError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::After(Duration::from_secs(3_600)))
            .signal(APPROVAL)
    }

    async fn run(ctx: WorkflowContext, input: OrderInput) -> Result<Receipt, RunStop<OrderError>> {
        let order_id = input.order_id.clone();
        let receipt = ctx.run_step(ReserveStock::step_call(input)).await?;
        match ctx.wait(APPROVAL.arrival(), Duration::from_secs(600)).await {
            BoundedWaitAnswer::Member(_approval) => Ok(receipt),
            BoundedWaitAnswer::TimeReached(_) => Err(OrderError::NotApproved { order_id }.into()),
        }
    }
}
```

The run waits up to 10 minutes for the signal `approval`. With the signal it completes with the receipt. Without it the run ends with the declared error `NOT_APPROVED`.

- A durable function body is `async fn run(ctx: WorkflowContext, input: Self::Input) -> Result<Self::Output, RunStop<Self::Error>>`. `BlockingDurableFunction` is its blocking twin with `blocking::WorkflowContext`.
- `ctx.run_step(call).await` returns a `StepOutcome`: `Ok(value)`, `Err(StepError::Failed(error))` or `Err(StepError::NotCompleted(..))`. `?` works on a step with no declared error.
- Other calls on `ctx`: `start_step`, `start_steps`, `run_inline_step`, `run_database_step`, `run_child`, `start_child`, `wait_all`, `wait_all_until`, `wait_first_list`, `wait_all_list`, `sleep`, `now`, `new_id`, `record`, `patch_applies`, `segment_steps_left` and `new_segment`. `wait_first!` waits for the first of several named members.
- `#[perennial::workflow]` scans the body at compile time and refuses a clock read, randomness, file access, network or other I/O (`DURABLE_BODY_READS_CLOCK`, `DURABLE_BODY_CALLS_NETWORK`, and others). The body is deterministic; put side effects in tasks. A replay returns the recorded answer of each call.
- `DurableFunctionSpec::new(execution, deadline)` takes options `.queue`, `.retention`, `.signal`, `.publish`, `.end_hook`, `.run_limit`, `.patch`, `.max_steps_per_segment` and `.other_target`.

## Start and Wait

```rust
use std::time::Duration;

use perennial::{Client, Reason, StartOutcome, WaitAnswer};

pub async fn start_order(app: &Client) -> Result<Receipt, String> {
    let call = FulfilOrder::call(OrderInput { order_id: "order-1".to_owned() });
    let run = match app.start(call).await {
        StartOutcome::Started(started) => started.run,
        StartOutcome::NotStarted(reason) => return Err(format!("not started: {}", reason.code())),
        StartOutcome::MaybeStarted(maybe) => return Err(format!("start not confirmed: {}", maybe.reason)),
    };
    match app.wait(&run, Duration::from_secs(30)).await {
        Ok(WaitAnswer::Completed(receipt)) => Ok(receipt),
        Ok(WaitAnswer::StillOpen(open)) => Err(format!("still open: {}", open.state)),
        Err(error) => Err(error.to_string()),
    }
}
```

Start the durable function in the same way, and approve it with a signal:

```rust
use perennial::SignalOutcome;

pub async fn approve_order(app: &Client) -> Result<Receipt, String> {
    let call = OrderFlow::call(OrderInput { order_id: "order-2".to_owned() });
    let run = match app.start(call).await {
        StartOutcome::Started(started) => started.run,
        StartOutcome::NotStarted(reason) => return Err(format!("not started: {}", reason.code())),
        StartOutcome::MaybeStarted(maybe) => return Err(format!("start not confirmed: {}", maybe.reason)),
    };
    match app.signal(&run, APPROVAL.with(())).await {
        SignalOutcome::Signaled(_) => {}
        SignalOutcome::NotSignaled(reason) => return Err(format!("not signaled: {}", reason.code())),
        SignalOutcome::MaybeSignaled(maybe) => return Err(format!("signal not confirmed: {}", maybe.reason)),
    }
    match app.wait(&run, Duration::from_secs(30)).await {
        Ok(WaitAnswer::Completed(receipt)) => Ok(receipt),
        Ok(WaitAnswer::StillOpen(open)) => Err(format!("still open: {}", open.state)),
        Err(error) => Err(error.to_string()),
    }
}
```

`app.start(call)` answers `StartOutcome::Started(started)`, `NotStarted(reason)` or `MaybeStarted(maybe)`. The
`StartOutcome` rules are the `SendOutcome` rules of a task: a lost reply is repaired with `app.repeat(maybe)` (an
unkeyed start of a graph or a durable function) or by the same call again (a keyed start, `KeyedStartOutcome::MaybeKeyedStarted`). List every workflow in `Definitions` with
`.graph::<FulfilOrder>()` or `.durable_function::<OrderFlow>()`; a worker that serves it needs
`.workflows(WorkflowPolicy::new(..))`.

See [Workflow API](/perennial/rust/concepts/workflows/workflow-api/), [Typed Node Builder](/perennial/rust/concepts/workflows/typed-node-builder/) and [Subworkflows](/perennial/rust/concepts/workflows/subworkflows/) for nodes, data flow, signals, patches, end hooks and child workflows.

## The Next Step

Continue with [Scheduling](/perennial/rust/quick-start/04-scheduling/).
