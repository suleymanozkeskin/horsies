---
title: Workflow Patterns
summary: Common graph and durable-function patterns with the Rust client, including fan-out, joins, a loop with a signal, parallel steps, child workflows and patches.
related: [03-defining-workflows, 04-scheduling, ../concepts/workflows/workflow-api, ../concepts/workflows/typed-node-builder, ../concepts/workflows/subworkflows]
tags: [rust, quickstart, workflow patterns, GraphBuilder, WorkflowContext, wait_first, AllOf, Patch]
---

# Workflow Patterns

A graph fixes its nodes when the run starts; it is the form for fan-out, pipelines and joins. A durable function is
the form for control flow that depends on a result, a signal or a time. Both compile-check the body with
`#[perennial::workflow]`.

The tasks of this page are its own: `CheckStock`, `SumSizes`, `SendReminder` and `CountStock`. Each block uses the `use` lines and the names of the blocks above it.

## Fan-Out and Join with a Graph

```rust
use std::time::Duration;

use perennial::{
    AllOf, Attempt, AttemptStop, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, PerennialError,
    NoError, NodeOutcome, NodeOutcomeValue, StepError, Task, TaskSpec, outcomes_of,
};
use serde::{Deserialize, Serialize};

pub struct CheckStock;

#[perennial::task]
impl Task for CheckStock {
    const NAME: &'static str = "check_stock";
    type Input = String;
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, input: String) -> Result<i64, AttemptStop<NoError>> {
        Ok(input.len() as i64)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SizesInput {
    pub sizes: Vec<NodeOutcomeValue<i64, NoError>>,
}

#[derive(Debug, Clone, PerennialError, Serialize, Deserialize)]
pub enum SumError {
    #[perennial(code = "SIZE_NOT_KNOWN")]
    SizeNotKnown,
}

pub struct SumSizes;

#[perennial::task]
impl Task for SumSizes {
    const NAME: &'static str = "sum_sizes";
    type Input = SizesInput;
    type Output = i64;
    type Error = SumError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, input: SizesInput) -> Result<i64, AttemptStop<SumError>> {
        let mut total = 0;
        for outcome in input.sizes {
            match outcome.into_inner() {
                NodeOutcome::Completed(size) => total += size,
                // a total without this size would look complete
                NodeOutcome::Failed(_) | NodeOutcome::NotCompleted(_) | NodeOutcome::NodeNotEnded(_) => {
                    return Err(SumError::SizeNotKnown.into());
                }
            }
        }
        Ok(total)
    }
}

pub struct TotalSizes;

#[perennial::workflow]
impl Graph for TotalSizes {
    const NAME: &'static str = "total_sizes";
    const VERSION: u16 = 1;
    type Input = Vec<String>;
    type Output = i64;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, Duration::from_secs(3_600), vec!["a".to_owned()])
    }

    fn build(g: &mut GraphBuilder, input: Vec<String>) -> GraphEnd<i64> {
        let stock_nodes: Vec<_> = input
            .into_iter()
            .enumerate()
            .map(|(index, sku)| {
                let node = g.task(format!("stock_{index}"), CheckStock::node_call(sku));
                node
            })
            .collect();
        let total = g.task_after(
            "total",
            SumSizes::node_call(SizesInput { sizes: outcomes_of(&stock_nodes) }),
            AllOf::new().all_ended(&stock_nodes),
        );
        g.end(&total, AllOf::new().completed(&total))
    }
}
```

- A node that reads `node.value()` or `node.outcome()` of another node must wait for it (`NODE_INPUT_NOT_A_DEPENDENCY` when it does not wait for the node at all). A node that reads `node.value()` must also require the node to complete (`NODE_VALUE_NOT_REQUIRED_BY_WAITS_FOR`). `values_of(&nodes)` and `outcomes_of(&nodes)` stand for a vector in order and are used only as a field of the input of a later node.
- Joins are `AllOf::new()`, `AnyOf::new()` and `QuorumOf::new(min)`. Add members with `.completed(&node)`, `.ended(&node)`, `.all_completed(&nodes)`, `.all_ended(&nodes)` and `.join(other)`.
- A node whose join can never hold is skipped. `g.end(&node, join)` requires every sink node in the join; if the join cannot hold, the run ends `NotCompleted` with `EndJoinNotMet`.
- `NodeOutcome<T, E>` is an enum: `Completed(value)`, `Failed(error)`, `NotCompleted(..)` or `NodeNotEnded(..)`. The reason of `NotCompleted` is a `NodeEndReason`: `BuiltInFailure`, `FailedOutcomeReturned`, `Cancelled`, `DeadlinePassed` or `NodeSkipped`. A node that runs a child graph has a `GraphNodeEndReason`, which also has `EndJoinNotMet`.

## Remind, Then Wait for a Signal

```rust
use perennial::{BoundedWaitAnswer, DurableFunction, DurableFunctionSpec, RunDeadline, RunStop, Signal, WorkflowContext};

pub struct SendReminder;

#[perennial::task]
impl Task for SendReminder {
    const NAME: &'static str = "send_reminder";
    type Input = String;
    type Output = ();
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, _order_id: String) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

pub const PAID: Signal<String, ()> = Signal::new("paid", 5);

pub struct CollectionFlow;

#[derive(Debug, Clone, PerennialError, Serialize, Deserialize)]
pub enum CollectionError {
    #[perennial(code = "NOT_PAID")]
    NotPaid { order_id: String },
}

#[perennial::workflow]
impl DurableFunction for CollectionFlow {
    const NAME: &'static str = "collection_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = CollectionError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::After(Duration::from_secs(86_400)))
            .signal(PAID)
    }

    async fn run(ctx: WorkflowContext, order_id: String) -> Result<String, RunStop<CollectionError>> {
        let _reminder = ctx.run_step(SendReminder::step_call(order_id.clone())).await?;
        match ctx.wait(PAID.arrival(), Duration::from_secs(3_600)).await {
            BoundedWaitAnswer::Member(received) => {
                ctx.reply(&received, ()).await;
                Ok(order_id)
            }
            BoundedWaitAnswer::TimeReached(_) => Err(CollectionError::NotPaid { order_id }.into()),
        }
    }
}
```

- `ctx.wait(member, until)` waits for one member or for the time bound. Its answer is `BoundedWaitAnswer::Member(x)` or `TimeReached`.
- `wait_first!(ctx, until = bound, { name = member => .., timeout => .. })` waits for the first of 2 to 8 named members or for the time bound, and runs the arm of the member that came. See [Wait for the First of Several Members](/perennial/rust/concepts/workflows/workflow-api/#wait-for-the-first-of-several-members). `ctx.wait_first_list(vec, until)` does the same for a vector of wait members and answers `FirstOfList::First { index, answer }` or `FirstOfList::TimeReached(..)`. Wait members include `Signal::arrival()`, `Signal::arrival_matching(key)`, `EndRequest::arrival()`, `ChangeOf::end(&run)`, `ChangeOf::state(&run)`, `ChangeOf::published(&run, VALUE)` and a `Pending` from `start_step` or `start_child`.
- `ctx.start_step(call).await` starts a step with no wait. `ctx.wait_all((first, second)).await` waits for every member, 1 to 8; `ctx.wait_all_until((..), until).await` adds a time bound. `ctx.wait_all_list(vec).await` takes 1 to 10,000 `Pending` of one type.
- `ctx.sleep(until).await` suspends with no worker seat. `until` is a `Duration` or an instant. `ctx.now().await`, `ctx.new_id().await` and `ctx.record(closure).await` are recorded so a replay gives the same value. The closure of `record` does no I/O and calls no Perennial.
- Every `ctx` call that makes a run or sends a signal is recorded and gives `Result<answer, reason>`: a recorded call has no `Maybe`.

## Parallel Steps

```rust
pub struct CountStock;

#[perennial::task]
impl Task for CountStock {
    const NAME: &'static str = "count_stock";
    type Input = String;
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, input: String) -> Result<i64, AttemptStop<NoError>> {
        Ok(input.chars().filter(char::is_ascii_digit).count() as i64)
    }
}

pub struct ParallelFlow;

#[perennial::workflow]
impl DurableFunction for ParallelFlow {
    const NAME: &'static str = "parallel_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = i64;
    type Error = TimeoutError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::After(Duration::from_secs(3_600)))
    }

    async fn run(ctx: WorkflowContext, input: String) -> Result<i64, RunStop<TimeoutError>> {
        let first = ctx.start_step(CheckStock::step_call(input.clone())).await;
        let second = ctx.start_step(CountStock::step_call(input)).await;
        match ctx.wait_all_until((first, second), Duration::from_secs(300)).await {
            BoundedWaitAnswer::TimeReached(_) => Err(TimeoutError::TooSlow.into()),
            BoundedWaitAnswer::Member((left, right)) => Ok(left? + right?),
        }
    }
}

#[derive(Debug, Clone, PerennialError, Serialize, Deserialize)]
pub enum TimeoutError {
    #[perennial(code = "TOO_SLOW")]
    TooSlow,
}
```

A durable function has no cancel grace; cleanup time belongs on the tasks that do the work. `BlockingDurableFunction`
is the blocking twin with a `blocking::WorkflowContext` body. `Client::create` and the `check` command refuse a build
with `panic = "abort"` (`PANIC_STRATEGY_IS_ABORT`, and `BLOCKING_DURABLE_BODY_NEEDS_PANIC_UNWIND` for each blocking
durable function): a blocking durable body suspends by unwinding.

## Child Workflows and Versions

- A durable function runs a graph or durable child with `ctx.run_child(Child::child_call(input)).await`. `ctx.start_child(call, ChildAtParentEnd::Cancel).await` starts a child with no wait; `ChildAtParentEnd::KeepRunning` lets it outlive the parent. Nesting depth is at most 32.
- A graph runs a durable function or another graph as a node with `g.child(id, Child::child_call(input))` and `g.child_after(id, call, join)`.
- Deploy a new version as a second type with the same `NAME` and a higher `VERSION`; list both in `Definitions`. A run keeps its version. Never remove a version with open runs (`VERSION_WITH_OPEN_RUNS_REMOVED`).
- Declare a `Patch::new("name")` constant, list it with `.patch(PATCH)` in the spec and branch on `ctx.patch_applies(PATCH).await` for a small change of an existing body.
- List each task and workflow of this page in `Definitions` (`.task::<CheckStock>()`, `.graph::<TotalSizes>()`, `.durable_function::<CollectionFlow>()`, ...), and give the worker `.workflows(WorkflowPolicy::new(3))`, as in [Defining Workflows](/perennial/rust/quick-start/03-defining-workflows/#run-it).
- `.end_hook(EndHook::task(Hook::definition(), Some(start_within)))` starts a task when a workflow run ends. A task hook input is `RunEndHookInput<Input, Output, Error>` (a graph: `GraphRunEndHookInput<Input, Output>`).

See [Typed Node Builder](/perennial/rust/concepts/workflows/typed-node-builder/) and [Subworkflows](/perennial/rust/concepts/workflows/subworkflows/).
