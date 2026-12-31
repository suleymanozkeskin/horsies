---
title: Typed Node Builder
summary: Build graph nodes with GraphBuilder, pass node values and outcomes as typed inputs, join nodes with AllOf, AnyOf and QuorumOf, and read end hooks.
related: [workflow-api, subworkflows, ../../tasks/defining-tasks, ../../guides/crash-safe-multi-step-work]
tags: [rust, workflow, GraphBuilder, NodeValue, NodeOutcomeValue, AllOf, AnyOf, QuorumOf, WorkflowContext]
---

# Typed Node Builder

A graph builder makes nodes from the input of the run and returns `g.end(..)`. Every node has an id, a call and an
optional join. The inputs of later nodes read the values or outcomes of earlier nodes through typed stand-ins. A
durable function gets its data directly from the `WorkflowContext`.

## Build Nodes

```rust
use std::time::Duration;

use perennial::{
    AllOf, AnyOf, Attempt, AttemptStop, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec,
    PerennialError, NodeOutcome, NodeOutcomeValue, NoError, StepError, Task, TaskSpec, outcomes_of,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Item {
    pub sku: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SizesInput {
    pub sizes: Vec<NodeOutcomeValue<i64, NoError>>,
}

pub struct CheckStock;

#[perennial::task]
impl Task for CheckStock {
    const NAME: &'static str = "check_stock";
    type Input = Item;
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, input: Item) -> Result<i64, AttemptStop<NoError>> {
        Ok(input.sku.len() as i64)
    }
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

pub struct BasketTotals;

#[perennial::workflow]
impl Graph for BasketTotals {
    const NAME: &'static str = "basket_totals";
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
            .map(|(index, sku)| g.task(format!("stock_{index}"), CheckStock::node_call(Item { sku })))
            .collect();
        let total = if stock_nodes.is_empty() {
            g.task("total", SumSizes::node_call(SizesInput { sizes: Vec::new() }))
        } else {
            g.task_after(
                "total",
                SumSizes::node_call(SizesInput { sizes: outcomes_of(&stock_nodes) }),
                AllOf::new().all_ended(&stock_nodes),
            )
        };
        g.end(&total, AllOf::new().completed(&total))
    }
}
```

- Node methods: `g.task(id, call)`, `g.task_after(id, call, join)`, `g.task_with_end_hooks(id, call, hooks)`, `g.child(id, call)`, `g.child_after(id, call, join)`, `g.child_with_end_hooks(id, call, hooks)`, `g.signal_wait(id, signal.arrival(), until)`, `g.sleep(id, until)`, `g.join(id, join)` and `g.publish_as(&node, VALUE)`. Each `_after` form takes a `waits_for` join. `until` is a `Duration` or an instant.
- A node without a join runs at once. A node whose join can never hold is skipped. A task node takes the start bound of its call (`NodeCall::start_by`). A `NodeCall` (`Task::node_call(input)`) also takes `.priority(..)`, `.queue(..)` and `.among(..)`. A child node takes a child call (`Flow::child_call(input)`) with `.deadline(..)`, `.priority(..)` and `.among(..)`. Neither has `delay` or `retention`: use `g.sleep`, and a node keeps the retention of its run.
- `g.end(&node, join)` returns `GraphEnd<Output>`. The node is a `ValueNode`: a task, a child workflow or a signal wait. A sleep and a join have no value, so an `end` on one does not compile. Every sink node must be in the join (`SINK_NODE_NOT_IN_END_JOIN`). If the join cannot hold, each running attempt finishes and keeps its result, Perennial cancels each waiting step and each open child workflow and skips every node that has not started, and the run ends `NotCompleted` with `EndJoinNotMet`.
- `perennial::check` refuses a node that waits with `.ended(&node)` when the end join needs `node` to complete, directly or through the nodes after it (`ENDED_NODE_REQUIRED_BY_END_JOIN`): the run ends at a failure of `node`, and the waiting node never runs. Wait with `.completed(&node)`, or use an output and an end join that do not need `node`.

## Take a Dependency's Result

`node.value()` is a `NodeValue<T>` that stands for the output of a node that completes; `node.outcome()` is a
`NodeOutcomeValue<T, E>` that stands for its `NodeOutcome`. `values_of(&nodes)` and `outcomes_of(&nodes)` stand for a
vector of those values in order. Use them only inside the input of a later node that waits for the node: a node whose
input reads `node.value()` or `node.outcome()` must have that node in its `waits_for` (`NODE_INPUT_NOT_A_DEPENDENCY`
when it does not wait for the node at all), and its `waits_for` must require the node to complete when it reads the value
(`NODE_VALUE_NOT_REQUIRED_BY_WAITS_FOR`). In the body of the later node,
`value.into_inner()` gives the real value. Any other use of a stand-in is a defect
(`NODE_VALUE_USED_OUTSIDE_INPUT`). `NodeValue::of(value)` makes a node value that holds a real value: use it in the check
input of a graph whose input has a `NodeValue` field, and in a test that calls a body with such an input.

`NodeOutcome<T, E>` is an enum with four variants: `Completed(value)`, `Failed(error)` for a declared error,
`NotCompleted(NotCompleted<..>)` and `NodeNotEnded(..)` for a node that had not ended. The reason of `NotCompleted` is a
`NodeEndReason`: `BuiltInFailure`, `FailedOutcomeReturned`, `Cancelled`, `DeadlinePassed` or `NodeSkipped`. A node that runs a child graph has a `GraphNodeEndReason`, which also has `EndJoinNotMet`.

## Joins

`AllOf::new()`, `AnyOf::new()` and `QuorumOf::new(min)` build joins. Add members with:

| Call | Requires |
|---|---|
| `.completed(&node)` | The node completes. |
| `.ended(&node)` | The node ends, whatever its end. |
| `.all_completed(&nodes)` | Every listed node completes. |
| `.all_ended(&nodes)` | Every listed node ends. |
| `.join(other)` | The other join holds too. |

## Graph Signals, Sleeps and Joins

- `g.signal_wait(id, SIGNAL.arrival(), until)` waits for the next signal of that name in the run, or for `until`. When `until` passes first, the node fails with `SIGNAL_WAIT_TIMED_OUT`. A node that needs its value is skipped, and a join with `.ended(&node)` goes on. A graph signal has no reply type (`Signal<P, Infallible>`). A graph cannot wait for the end request.
- `g.sleep(id, until)` suspends the node until a duration passes or an instant arrives. A sleep that becomes ready while the run is paused starts at the resume, so its length counts from the resume.
- `g.join(id, join)` names a reusable join as a node. The node runs no work; it completes when the join holds.
- `g.publish_as(&node, VALUE)` publishes the output of a node as the named published value `VALUE`, a `PublishedValue<T>` of the value type `T` of the node.

## Durable Context and End Hooks

A graph node takes its typed input directly. A durable function body reads the `WorkflowContext` and the hooks of a
run:

- `WorkflowContext` calls: `run_step`, `start_step`, `start_steps`, `run_inline_step`, `run_database_step`, `run_child`,
  `start_child`, `wait_all`, `wait_all_until`, `wait_first_list`, `wait_all_list`, `wait_all_or_signal`, `sleep`, `now`,
  `new_id`, `record`, `patch_applies`, `publish`, `reply`, `stop_steps`, `stop_steps_list`, `segment_steps_left` and `new_segment`.
  See [Workflow API](/perennial/rust/concepts/workflows/workflow-api/#steps-children-and-waits).
- A task hook input is `RunEndHookInput<In, T, E>` or `GraphRunEndHookInput<In, T>`, with `.run`, `.input`, `.end`
  and `.end_kind()`. A step hook input is `StepEndHookInput`, with the fields `run_id`, `step` (the number of the step, from 1), `input` and `end`. `end` is `StepEnd::Ended(result)`, or `StepEnd::ChildKeptRunning { .. }` for a child run that the parent left running.
- A graph that an end hook starts takes a sample of the hook input as its check input:
  `RunEndHookInput::for_check(input, Ok(value))`, `GraphRunEndHookInput::for_check(input, Ok(value))` or
  `StepEndHookInput::for_check(input, StepEnd::Ended(Ok(value)))`.
- `WorkflowContext` is not part of a graph node input. A graph node gets the input type declared by its call.

Each task's input and output are its associated types; a workflow's are its `Input` and `Output`. A task call is made
by the task type with `Task::node_call(input)` for a node; a step of a durable function takes `Task::step_call(input)`, and
an inline step `Task::inline_call(input)`. See
[Defining Tasks](/perennial/rust/tasks/defining-tasks/#define-a-task).
