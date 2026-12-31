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

Put the blocks of this page in `src/main.rs` of a new project, in their order. Each block uses the `use` lines of the blocks above it, so a file has each `use` line once.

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

- Required: `NAME`, `VERSION`, the execution word, the deadline (`RunDeadline::After(..)` or `RunDeadline::NoDeadline`) and one check input in `GraphSpec::new(execution, deadline, check_input)`. `check` and `Client::create` build the graph with each check input, so that they can check its nodes before any run. `.check_input(input)` adds more check inputs, up to 100 in all.
- `GraphBuilder` makes nodes with `g.task(id, call)`, `g.task_after(id, call, join)`, `g.child(id, call)`, `g.child_after(id, call, join)`, `g.sleep(id, until)`, `g.signal_wait(id, signal.arrival(), until)`, `g.join(id, join)` and `g.publish_as(&node, VALUE)`.
- Joins are `AllOf::new()`, `AnyOf::new()` and `QuorumOf::new(min)`. Add members with `.completed(&node)`, `.ended(&node)`, `.all_completed(&nodes)`, `.all_ended(&nodes)` and `.join(other)`. `g.end(&node, join)` ends the graph; every sink node must be in the join.
- `#[perennial::workflow]` scans the `build` body at compile time and refuses a clock read (`GRAPH_BUILDER_READS_CLOCK`). The builder is pure.

## Define a Durable Function

```rust
use perennial::{BoundedWaitAnswer, DurableFunction, DurableFunctionSpec, PerennialError, RunStop, Signal, WorkflowContext};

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

## Run It

The worker lists every task and workflow, and it serves workflows with `.workflows(WorkflowPolicy::new(3))`: a run whose wake-ups crash 3 times in a row stops in quarantine. Without the policy, `Client::create` refuses the worker with `WORKFLOW_POLICY_MISSING`. A step of a task that `Definitions` does not list is refused with `STEP_CALL_NOT_IN_DEFINITIONS`.

```rust
use std::process::ExitCode;

use perennial::{Config, Database, Definitions, SharedAsyncProcesses, SharedProcessSpec, Worker, WorkflowPolicy};

pub fn definitions() -> Definitions {
    Definitions::new().task::<ReserveStock>().graph::<FulfilOrder>().durable_function::<OrderFlow>()
}

pub fn build_app(database_url: &str) -> Result<Client, perennial::InvalidConfig> {
    let processes = SharedAsyncProcesses::new(SharedProcessSpec {
        count: 1,
        seats_per_process: 16,
        max_drain_time: Duration::from_secs(30),
    });
    let worker = Worker::new("main-worker").shared_async(processes).workflows(WorkflowPolicy::new(3));
    Client::create(definitions(), Config::new(Database::new(database_url)).worker(worker))
}

#[tokio::main]
async fn main() -> ExitCode {
    let Ok(database_url) = std::env::var("DATABASE_URL") else {
        eprintln!("DATABASE_URL is not set");
        return ExitCode::from(perennial::WorkerExitCode::ConfigInvalid.number());
    };
    let app = match build_app(&database_url) {
        Ok(app) => app,
        Err(invalid) => {
            eprintln!("invalid config: {:?}", invalid.problems);
            return ExitCode::from(perennial::WorkerExitCode::ConfigInvalid.number());
        }
    };
    let answer = match std::env::args().nth(1).as_deref() {
        Some("graph") => start_order(&app).await,
        Some("approve") => approve_order(&app).await,
        _ => {
            let served = app.serve().await;
            app.close().await;
            return match served {
                Ok(stopped) => {
                    println!("worker stopped: {}", stopped.cause);
                    ExitCode::SUCCESS
                }
                Err(reason) => {
                    eprintln!("worker not served: {reason:?}");
                    ExitCode::from(perennial::WorkerExitCode::of_serve_reason(&reason).number())
                }
            };
        }
    };
    app.close().await;
    match answer {
        Ok(receipt) => {
            println!("receipt {}", receipt.receipt_id);
            ExitCode::SUCCESS
        }
        Err(cause) => {
            eprintln!("{cause}");
            ExitCode::FAILURE
        }
    }
}
```

Run the worker with `cargo run`. In a second terminal, `cargo run -- graph` starts the graph, and `cargo run -- approve` starts the durable function and approves it. Each prints `receipt` and the id of its order. Any other argument runs the worker: a child process of the worker starts with arguments of its own.

See [Workflow API](/perennial/rust/concepts/workflows/workflow-api/), [Typed Node Builder](/perennial/rust/concepts/workflows/typed-node-builder/) and [Subworkflows](/perennial/rust/concepts/workflows/subworkflows/) for nodes, data flow, signals, patches, end hooks and child workflows.

## The Next Step

Continue with [Scheduling](/perennial/rust/quick-start/04-scheduling/).
