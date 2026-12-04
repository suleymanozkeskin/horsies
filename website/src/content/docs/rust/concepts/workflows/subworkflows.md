---
title: Subworkflows
summary: Run a child workflow as a node, with input from the builder parameters, field tokens from #[derive(GraphWorkflowInput)], and a child built at run time from a dependency's result.
related: [workflow-api, typed-node-builder, ../../../concepts/workflows/workflow-semantics]
tags: [rust, workflow, subworkflow, GraphWorkflowNode, graph_workflow_builder, GraphWorkflowInput]
---

# Subworkflows

A sub-workflow node runs a child workflow. The node names the child by its graph workflow builder. When the child's builder takes input, the engine builds the child spec from the input of the node, so a child can have one node per element of a dependency's result. The status rules of a child and its node are on [Workflow Semantics](/horsies/concepts/workflows/workflow-semantics/#success-cases-partial-success-policy).

## A Builder With Input

The parameters of the builder function after `g` are its input.

```rust
use std::convert::Infallible;

use horsies::{
    graph_workflow_builder, task, GraphWorkflowSpec, GraphWorkflowSpecBuilder, HorsiesError,
    NoGraphOutput, TaskError,
};

#[task("fetch_report")]
async fn fetch_report(region: String) -> Result<String, TaskError<Infallible>> {
    Ok(format!("report of {region}"))
}

#[graph_workflow_builder("region_report")]
fn region_report(
    mut g: GraphWorkflowSpecBuilder,
    region: String,
) -> Result<GraphWorkflowSpec<NoGraphOutput>, HorsiesError> {
    let _fetched = g.task(fetch_report::node().set(fetch_report::fields::region(), region)?)?;
    g.finish_without_output()
}
```

- The function gets a spec builder of the app that registered the builder, named after the builder. Its task nodes resolve against that app. Set `g.on_error(..)` when it is not FAIL.
- The attribute makes the input struct `region_report::Input { region }` and the field tokens `region_report::fields::region()`. The stored input has the keys of the parameter names.
- The engine calls the function for each sub-workflow node that gives input, and can call it more than once for one node. Give it no side effects.
- When the engine or the check builds a child, a panic of the function is a refusal of the build, with the panic text.
- Register the builder with `region_report::registration()`, a check case (`add_check_case`), and `register(&mut app)`, which returns a `GraphWorkflowBuilder<region_report::Input, NoGraphOutput>`. A builder with input and no check case is `HRS-027` at `app.check()`. The builder also starts the workflow as a workflow of its own: see [Workflow API](/horsies/rust/concepts/workflows/workflow-api/#register-and-start).

## Add a Sub-Workflow Node

```rust
use horsies::{
    graph_workflow_builder, GraphWorkflowSpec, GraphWorkflowSpecBuilder, HorsiesError,
    NoGraphOutput,
};

#[graph_workflow_builder("all_regions")]
fn all_regions(
    mut g: GraphWorkflowSpecBuilder,
) -> Result<GraphWorkflowSpec<NoGraphOutput>, HorsiesError> {
    let _eu = g.graph_workflow(
        region_report::node()
            .set_input(region_report::Input { region: "eu".to_owned() })?
            .node_id("eu"),
    );
    let _us = g.graph_workflow(
        region_report::node()
            .set(region_report::fields::region(), "us".to_owned())?
            .node_id("us"),
    );
    g.finish_without_output()
}
```

`region_report` is the builder of [A Builder With Input](#a-builder-with-input).

A node of the child builder `x` comes from:

| Call | Returns |
|------|---------|
| `x::node()` | `GraphWorkflowNode<x::Input, T>`, with `T` the child's output type |
| `builder.node()` | The same, from a registered `GraphWorkflowBuilder<I, T>` |

`g.graph_workflow(node)` adds it and returns its `TypedNodeRef<T>`.

A builder without input has the input type `()`: its node gives no input, and the node stores the input `{}`. A node of a builder with input gives the input that its `set`, `arg_from` and `set_input` calls build. Input that does not encode or read back as `I` is `HRS-031`; input that does not encode as a JSON object is `HRS-026`.

## Field Tokens of the Parameters

`#[derive(GraphWorkflowInput)]` on a struct with named fields generates one token per field that serde reads: `RegionParams::field_region()` returns `InputField<RegionParams, String>`. Use it when the input is a struct that exists already: register that builder with the closure form.

```rust
use horsies::{
    GraphWorkflowBuilder, GraphWorkflowInput, GraphWorkflowSpecBuilder, Horsies, HorsiesError,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, GraphWorkflowInput)]
struct RegionParams {
    region: String,
}

fn register_region_fetch(
    app: &mut Horsies,
    suffix: &str,
) -> Result<GraphWorkflowBuilder<RegionParams, String>, HorsiesError> {
    app.register_graph_workflow_builder(
        format!("region_fetch_{suffix}"),
        |mut g: GraphWorkflowSpecBuilder, params: RegionParams| {
            let fetched =
                g.task(fetch_report::node().set(fetch_report::fields::region(), params.region)?)?;
            g.finish(fetched)
        },
    )
}
```

- The token has the key that serde reads: `rename`, `rename_all` and raw identifiers (`r#type` is `type`) apply.
- A field with `#[serde(skip)]` or `#[serde(skip_deserializing)]` gets no token.
- A `#[serde(flatten)]` field is a compile error.

The parameters of a task have their tokens in the task's own module: `task_name::fields::<name>()`. See [Typed Node Builder](/horsies/rust/concepts/workflows/typed-node-builder/).

## GraphWorkflowNode

| Method | Does |
|--------|------|
| `.set(field, value)` | Gives the child one input member, encoded and read back as a send does. `Result<Self, HorsiesError>` |
| `.set_input(input)` | Gives the whole input of type `I`; it replaces every member set before. `Result<Self, HorsiesError>` |
| `.arg_from(field, source)` | Gives the child the outcome of `source` as the input member `field` of type `TaskOutcome<S, E>`. The node then waits for `source` |
| `.waits_for(node)`, `.waits_for_all(nodes)` | Waits for the nodes, with no data |
| `.node_id(id)` | Sets the node id, as `TaskNode::node_id` |
| `.allow_failed_dependencies(AllowFailed::All)` | Starts the child when a dependency failed or was skipped |
| `.join_all()` (default), `.join_any()`, `.join_quorum(min_success)` | When the node becomes ready |
| `.key()` | `Option<NodeKey<T>>`: the key of the node's result when the node has a given node id |
| `.builder_name()` | The child's builder name |

A sub-workflow node has no queue, priority, deadline or graph context: the nodes of the child have their own.

## Build the Child from a Dependency's Result

A child whose input takes a dependency's result with `arg_from` is built when the node becomes ready. Its function can add one node per element of the result.

```rust
use std::convert::Infallible;

use horsies::{
    graph_workflow_builder, task, GraphWorkflowSpec, GraphWorkflowSpecBuilder, HorsiesError,
    NoGraphOutput, TaskError, TaskOutcome,
};

#[task("list_regions")]
async fn list_regions() -> Result<Vec<String>, TaskError<Infallible>> {
    Ok(vec!["eu".to_owned(), "us".to_owned()])
}

#[graph_workflow_builder("region_fan_out")]
fn region_fan_out(
    mut g: GraphWorkflowSpecBuilder,
    regions: TaskOutcome<Vec<String>, Infallible>,
) -> Result<GraphWorkflowSpec<NoGraphOutput>, HorsiesError> {
    let regions = match regions {
        TaskOutcome::Succeeded(regions) => regions,
        TaskOutcome::Failed(error) => {
            return Err(HorsiesError::new(format!("no region list: {error}")));
        }
    };
    for region in regions {
        let _fetched = g.task(
            fetch_report::node()
                .node_id(format!("fetch_{region}"))
                .set(fetch_report::fields::region(), region)?,
        )?;
    }
    g.finish_without_output()
}

#[graph_workflow_builder("daily_regions")]
fn daily_regions(
    mut g: GraphWorkflowSpecBuilder,
) -> Result<GraphWorkflowSpec<NoGraphOutput>, HorsiesError> {
    let listed = g.task(list_regions::node())?;
    let _reports = g.graph_workflow(
        region_fan_out::node()
            .arg_from(region_fan_out::fields::regions(), listed)
            .node_id("reports"),
    );
    g.finish_without_output()
}
```

`fetch_report` is the task of [A Builder With Input](#a-builder-with-input).

- A FAILED or SKIPPED source skips the node, unless the node has `allow_failed_dependencies(AllowFailed::All)`; then the function gets `TaskOutcome::Failed`.
- A function that refuses or panics at run time fails its node with `RUN_ENQUEUE_FAILED`. A list with no element builds a spec with no node, which `finish_without_output` refuses (`HRS-002`).
- The check does not build a child whose node has an `arg_from`: its input exists only at run time.

## Register the Children

Register each child builder when `main` builds the app, so that every process has it, the worker children included. The engine builds a child from the builders registered in the process that advances the workflow.

```rust
use horsies::{Horsies, HorsiesError};

fn register_reports(app: &mut Horsies) -> Result<(), HorsiesError> {
    let _fetch = fetch_report::register(app)?;
    let _list = list_regions::register(app)?;
    let _region_report = region_report::registration()
        .add_check_case(region_report::Input {
            region: "eu".to_owned(),
        })
        .register(app)?;
    let _fan_out = region_fan_out::registration()
        .add_check_case(region_fan_out::Input {
            regions: horsies::TaskOutcome::Succeeded(vec!["eu".to_owned()]),
        })
        .register(app)?;
    let _all_regions = all_regions::register(app)?;
    let _daily_regions = daily_regions::register(app)?;
    Ok(())
}
```

- A start refuses a spec with a sub-workflow node of a builder that is not registered on the app with the node's input and output types: `ValidationFailed` with `HRS-304`.
- At run time, a child whose builder is not registered fails its node with `CHILD_GRAPH_LOAD_FAILED`.
- A resume of a PAUSED workflow builds the children it owes from the builders registered on the app of the handle.

## Read a Child's Result

The result of a sub-workflow node is the result of its child: the child's output, or its error. A downstream node reads it as it reads a task node:

| Read | Gives |
|------|-------|
| `arg_from(field, child_node)` | `TaskOutcome<T, E>` with `T` the child's output type |
| `workflow_context.summary_for(&key)` | The `SubWorkflowSummary` of the ended child |
| `workflow_context.output_for::<T>(&key)` | `Option<T>`: the child's output, `None` when the child stored none |
| `handle.nodes()` | `GraphNodeInfo` with `child_run_id` and `child_run_summary` |

`SubWorkflowSummary`:

| Field | Type |
|-------|------|
| `status` | `RunState`: `Completed`, `Failed`, `Cancelled` or `Expired` |
| `output` | `Option<JsonText>`: the child's output as its stored text, set only when the child is COMPLETED and stored an ok value. `get()` gives the text, `decode::<T>()` the value |
| `total_nodes`, `completed_nodes`, `failed_nodes`, `skipped_nodes` | `i32` |
| `error_summary` | `Option<String>`: the message of the child's stored error |

A failed child gives its node a `TaskError` whose `sub_workflow()` returns the `SubWorkflowFailure`: `sub_workflow_id` and `sub_workflow_summary`.

### A child with no output node

A COMPLETED child with no output node stores `Ok(null)` as the result of its node. The node reads as the one value `NoGraphOutput`, not as `()`: a child whose output node returns `()` is a different state. A builder with no output node returns `GraphWorkflowSpec<NoGraphOutput>` from `g.finish_without_output()`, whether its sub-workflow node or its own handle is read. A stored value other than `null` does not read as `NoGraphOutput`.

## Nesting Limit

A child is at most 32 levels deep. At run time the engine does not start a deeper child, and the node fails with `CHILD_GRAPH_DEPTH_LIMIT_REACHED`. `app.check()` reports a nesting with no wait on its path:

| Code | Refusal |
|------|---------|
| `HRS-036` | The nesting starts a child deeper than 32 for certain |
| `HRS-037` | A builder includes itself with the same input, with no node between the two that waits for other nodes |
| `HRS-039` | The walk of one root workflow built 320,000 child workflows and stopped; part of its nesting is not checked |

The codes are on the [Errors Reference](/horsies/tasks/errors/#workflow-validation-hrs-001-hrs-099).

## Things to Avoid

**Do not give the builder function side effects.** The engine can call it more than once for one node.

**Do not register a child only in the producer.** The process that advances the workflow can be a worker child, and it builds the child from its own registrations.
