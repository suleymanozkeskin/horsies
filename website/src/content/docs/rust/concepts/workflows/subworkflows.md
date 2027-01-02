---
title: Subworkflows
summary: Run a graph or durable function as a child workflow from a durable function with WorkflowContext::run_child or from a graph node with GraphBuilder::child, and compose workflows in both directions.
related: [workflow-api, typed-node-builder, ../../tasks/defining-tasks, ../../guides/crash-safe-multi-step-work]
tags: [rust, workflow, child workflow, GraphBuilder, WorkflowContext, ChildAtParentEnd, ChildOutcome]
---

# Subworkflows

A workflow can run another workflow as a child. The child is a graph or a durable function. A durable function starts
a child with `WorkflowContext::run_child` or `ctx.start_child`; a graph makes a node with `GraphBuilder::child` or
`g.child_after`. Nesting goes in both directions to depth 32. A child runs the version of the definition that the call
names, and it has the retention of the root run of its tree.

## Define a Child

A child is an ordinary definition with its own `NAME`, `VERSION` and associated types. List it in `Definitions`
along with its parent. A parent whose child is not listed fails the check (`STEP_CALL_NOT_IN_DEFINITIONS`, or
`NODE_DEFINITION_NOT_IN_DEFINITIONS` for a graph node).

<!-- rust-check: skip partial -- CountItems and CountInput are illustrative definitions -->
```rust
use std::time::Duration;

use perennial::{
    AllOf, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, NoError, RunDeadline,
};

pub struct ProcessBatch;

#[perennial::workflow]
impl Graph for ProcessBatch {
    const NAME: &'static str = "process_batch";
    const VERSION: u16 = 1;
    type Input = Vec<String>;
    type Output = usize;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            RunDeadline::After(Duration::from_secs(3_600)),
            vec!["one".to_owned()],
        )
    }

    fn build(g: &mut GraphBuilder, input: Vec<String>) -> GraphEnd<usize> {
        let count = input.len();
        let first = g.task("count", CountItems::node_call(CountInput { count }));
        g.end(&first, AllOf::new().completed(&first))
    }
}
```

## Run a Child from a Durable Function

- `ctx.run_child(ProcessBatch::child_call(input)).await` starts the child and waits for its end. It gives `ChildOutcome<R>`: `Ok(value)` or an error that names why the child did not complete. Nesting depth is at most 32; the child step at depth 33 fails at once with `CHILD_DEPTH_LIMIT_REACHED`.
- `ctx.start_child(call, ChildAtParentEnd::Cancel).await` starts the child with no wait and gives a `ChildPending`: a `Pending` for `wait_first!`, `wait_all` and `stop_steps`, with `run` as the child's typed run ref. Signal the child with `ctx.signal(&pending.run, SIGNAL.with(payload)).await`; a signal sent to the parent is never routed to the child. `ChildAtParentEnd::KeepRunning` lets a running child outlive the parent. A full run limit that refuses, or the nesting depth, can refuse a child at its start: the child has no run, and only a wait on the `ChildPending` tells it.
- `ctx.stop_steps((pending,)).await` asks an open child or step to stop.
- A child can be a graph or a durable function. A graph child adds `EndJoinNotMet` to its `NotCompleted` reasons when its end join did not hold (`GraphChildEndReason`).

## Run a Child from a Graph Node

- `g.child(id, call)` adds a node that runs a child workflow with the input of the call. `g.child_after(id, call, join)` adds a `waits_for` join to that node. `g.child_with_end_hooks(id, call, hooks)` adds end hooks.
- A child node has the output type of the child; it takes no start bound (`start_by`), which a task call has. Its own deadline is `.deadline(..)` of the child call. Its join uses the same `.completed(&node)`, `.ended(&node)`, `.all_completed(&nodes)` and `.all_ended(&nodes)` calls as a task node.
- `g.task_after` and `g.child_after` let a later node read the output or outcome of a child with `node.value()` and `node.outcome()`. See [Typed Node Builder](/perennial/rust/concepts/workflows/typed-node-builder/#take-a-dependencys-result).
- A child node takes no key. To allow one open run per entity, give the child a run limit per key: `RunLimit::new("per_basket", 1, WhenFull::Wait).per_key("basket_id")`. The limit counts every open run of the definition: children of each graph, starts and schedule fires. With the wait form the node waits in line, and the child needs a finite deadline. With `WhenFull::Refuse` the node ends failed with `RUN_LIMIT_FULL`, and a join that accepts an ended node (`.ended(&node)`) goes on. To join the run that is open and take its result, make the node a small durable function that starts the work with a key (`ctx.start_keyed`, then `ctx.wait(ChangeOf::end(&run), until)`) and waits for its end.
- A child that is a durable function can run a graph of its own; composition goes both ways to depth 32.
- `check` refuses four things that never end. `GRAPH_NESTS_ITSELF_WITHOUT_WAITS_FOR`: a graph node starts the same graph with the same input and waits for nothing. `CHILD_NESTING_CANNOT_END`: child graphs that wait for nothing start each other in a chain that comes back to the same graph and input, or that is deeper than 32. `RUN_LIMIT_WAIT_CYCLE`: definitions that hold run limits wait for each other in a cycle. `END_HOOK_CYCLE`: an end hook of a run or of a graph node starts a workflow that leads back to its own workflow, also through a child node of a graph. A target that a durable function may start at run time makes no such cycle. A child call that picks its workflow at run time lists the candidates with `.among([..])`: see [the workflow API](/perennial/rust/concepts/workflows/workflow-api/).

## End Hooks of a Child

A workflow spec and a step call can carry end hooks with `.end_hook(..)` and `ctx.run_step_with_end_hooks(call, [hook])`
or `g.task_with_end_hooks(id, call, [hook])`. A task hook input is `RunEndHookInput<In, T, E>` (a graph:
`GraphRunEndHookInput<In, T>`), with `.run`, `.input`, `.end` and `.end_kind()`.
See [Workflow API](/perennial/rust/concepts/workflows/workflow-api/#end-hooks).

## A Definition with Parameters

A definition is a type. To start a child with different parameters, give the call input a value that carries them: a
struct or a map as the `Input` type of the child. The parent builds the input value from its own input or from the
output of a step and calls `Child::child_call(input)`. There is no separate parameters type; the input type of the child is
the value that the child definition receives. A node that starts a child from a dependency's result computes the
child call's input in the builder from `node.value()` or from a typed field of its input, and waits for that node with
its join.

## A Child with No Output Node

A workflow that has no value to return uses `type Output = ()` or a small marker output type of its own. Its `wait`
gives `WaitAnswer::Completed(())` when it completes. A node that runs that child gives `()` as the value of the node
when the child completes; its outcome is still `NodeOutcome<(), Error>` so the parent can wait for it and continue on
its end. For a durable function, return `Ok(())` from the body; a caller that only waits for the end discards the
`WaitAnswer::Completed(())` value.

List every child and parent in `Definitions` with `.graph::<Child>()` or `.durable_function::<Child>()`, and give a
worker that serves workflows a `.workflows(WorkflowPolicy::new(..))`. See [Workflow API](/perennial/rust/concepts/workflows/workflow-api/).
