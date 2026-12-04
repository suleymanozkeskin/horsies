---
title: Workflow API
summary: Define a workflow with a graph workflow builder, register it, start it, and read and control it through GraphWorkflowHandle.
related: [typed-node-builder, subworkflows, ../../tasks/retrieving-results, ../../../concepts/workflows/workflow-semantics]
tags: [rust, workflow, graph_workflow_builder, GraphWorkflowSpecBuilder, GraphWorkflowHandle, RunStartError]
---

# Workflow API

A workflow is a DAG of task nodes and sub-workflow nodes. The client builds the spec as data: `GraphWorkflowSpecBuilder::finish` checks it with the rules and the `HRS-xxx` codes of the Python client before anything is written. A graph workflow builder is a function that gets a `GraphWorkflowSpecBuilder` of the app that registers it, and that resolves each task node against the tasks of that app. The statuses, the joins, the failure propagation, pause and resume are on [Workflow Semantics](/horsies/concepts/workflows/workflow-semantics/).

## Define and Start a Workflow

```rust
use std::convert::Infallible;
use std::time::Duration;

use horsies::{
    graph_workflow_builder, task, GraphWorkflowBuilder, GraphWorkflowSpec,
    GraphWorkflowSpecBuilder, Horsies, HorsiesError, TaskError, TaskOutcome, WaitLimit,
};

#[task("fetch_report")]
async fn fetch_report(region: String) -> Result<String, TaskError<Infallible>> {
    Ok(format!("report of {region}"))
}

#[task("publish_report")]
async fn publish_report(
    report: TaskOutcome<String, Infallible>,
) -> Result<usize, TaskError<Infallible>> {
    match report {
        TaskOutcome::Succeeded(text) => Ok(text.len()),
        TaskOutcome::Failed(_error) => Ok(0),
    }
}

#[graph_workflow_builder("daily_report")]
fn daily_report(mut g: GraphWorkflowSpecBuilder) -> Result<GraphWorkflowSpec<usize>, HorsiesError> {
    let fetched =
        g.task(fetch_report::node().set(fetch_report::fields::region(), "eu".to_owned())?)?;
    let published =
        g.task(publish_report::node().arg_from(publish_report::fields::report(), fetched))?;
    g.finish(published)
}

fn register_daily_report(
    app: &mut Horsies,
) -> Result<GraphWorkflowBuilder<(), usize>, HorsiesError> {
    let _fetch = fetch_report::register(app)?;
    let _publish = publish_report::register(app)?;
    daily_report::register(app)
}

async fn run_daily_report(
    builder: &GraphWorkflowBuilder<(), usize>,
) -> Result<(), Box<dyn std::error::Error>> {
    let handle = builder.start(()).await?;
    match handle.get(WaitLimit::Within(Duration::from_secs(60))).await? {
        TaskOutcome::Succeeded(length) => println!("published {length} bytes"),
        TaskOutcome::Failed(error) => println!("the workflow ended with {}", error.code().as_str()),
    }
    Ok(())
}
```

- Register the tasks first, then the builders. A builder without input builds its spec when it registers. `g.task(node)` refuses a task that the app does not register yet with `HRS-302`.
- Register every builder when `main` builds the app, so that each process, the worker children included, has it.

The nodes, the field tokens and the data flow are on [Typed Node Builder](/horsies/rust/concepts/workflows/typed-node-builder/). A node whose run is a child workflow is on [Subworkflows](/horsies/rust/concepts/workflows/subworkflows/).

## Graph Workflow Builder

| Item | Rule |
|------|------|
| `#[graph_workflow_builder("name")]` | The builder name, unique in the app. It is the identity of the graph: a start and the engine find the workflow by it |
| The first parameter | `mut g: GraphWorkflowSpecBuilder`, taken by value |
| The other parameters | Each is a field of the generated `Input`, keyed by the parameter name (`Serialize + DeserializeOwned`). A builder with no other parameter has the input `()`. See [Subworkflows](/horsies/rust/concepts/workflows/subworkflows/#a-builder-with-input) |
| The return type | `Result<GraphWorkflowSpec<T>, HorsiesError>`. `T` is the type of the workflow's result: the type of the node that `g.finish(node)` names, or `NoGraphOutput` for `g.finish_without_output()`. It is the value of its child graph node and of `get()` of its handle. The values of the nodes come from `results()`, `nodes()` and `result_for()` |
| `g.on_error(OnError)` | Default `OnError::Fail`. `OnError::Pause` pauses the workflow at a failed node |

The attribute makes a module with the name of the function. For a builder `x`:

| Item | Is |
|------|----|
| `x::NAME` | The builder name |
| `x::Input`, `x::fields::<name>()` | The input struct and the field tokens. Only for a builder with input parameters |
| `x::registration()` | A `GraphWorkflowBuilderRegistration`: `add_check_case(input)`, then `register(&mut app)` |
| `x::register(&mut app)` | Registers the builder with no check case. Returns `GraphWorkflowBuilder<x::Input, T>`. For a builder with input, `app.check()` then reports `HRS-027` |
| `x::builder(&rt)` | The builder in the app of a `TaskRuntime` |
| `x::build(&app, fields..)` | The `GraphWorkflowSpec<T>`. No start |
| `x::start(&app, fields..)` | Builds and starts. Returns `GraphWorkflowHandle<T>` |
| `x::node()` | A child graph node |
| `x::handle(&app, run_id)` | The `GraphWorkflowHandle<T>` of a started run. No I/O |

Put the function at module level: the generated module calls it as `super::name`. For a computed name, or an input struct that exists already, use `app.register_graph_workflow_builder(name, closure)`. The app makes the spec builder of each build from itself, so the task nodes of a builder resolve against the tasks of the app that registered it.

## GraphWorkflowSpecBuilder

| Method | Does |
|--------|------|
| `g` | A spec builder of the app, with `on_error` FAIL and no node |
| `.task(node)` | Adds a task node. Returns `Result<TypedNodeRef<T>, HorsiesError>`, `T` the task's output type. The node takes the queue (unless it names one), the options and the graph context flag of the task's registration on the builder's app |
| `.graph_workflow(node)` | Adds a child graph node. Returns `TypedNodeRef<T>`, `T` the child's output type |
| `.on_error(OnError)` | Sets what a failed node does to the workflow. Takes `&mut self` |
| `.success_policy(policy)` | Sets when the workflow succeeds. Takes `&mut self` |
| `.finish(node)` | Sets the node whose result is the workflow's result, and checks the spec. `Result<GraphWorkflowSpec<T>, HorsiesError>` |
| `.finish_without_output()` | The same, with no output node. `Result<GraphWorkflowSpec<NoGraphOutput>, HorsiesError>` |

- `.task(node)` refuses with `HRS-302` (`GRAPH_UNREGISTERED_TASK`) when the builder's app does not register the task, or registers it with another input or output type. The node is not added.
- A node is added after the nodes it references, so a spec has no cycle.
- A reference that another builder returned is refused: `HRS-006` in a node, `HRS-011` as the output, `HRS-012` in the success policy.
- A node with no given node id gets `<workflow name slug>:<index>`.
- `finish` checks in two gates. The first gate checks the name, the node count (at most 10,000), the node ids and the references, and stops the build at a refusal. The second gate reports its refusals together: the context sources, the joins, the priorities, the success policy, and the input of each node read with its task's input type. One refusal keeps its code; several are one `HorsiesError` with a note each. The codes are on the [Errors Reference](/horsies/tasks/errors/#workflow-validation-hrs-001-hrs-099).

`GraphWorkflowSpec<T>` is immutable:

| Method | Returns |
|--------|---------|
| `name()` | The builder name |
| `on_error()` | `OnError` |
| `node_count()` | The number of nodes |
| `node_ids()` | The node ids in node order |
| `key(node_ref)` | `Option<NodeKey<T>>`: the key of the node's result, with its node id as built. `None` for a reference of another builder |

## Register and Start

| Method | Returns |
|--------|---------|
| `x::register(&mut app)` | `Result<GraphWorkflowBuilder<x::Input, T>, HorsiesError>`. A builder without input builds its spec now |
| `app.register_graph_workflow_builder(name, closure)` | `Result<GraphWorkflowBuilder<I, T>, HorsiesError>`, for a computed name or an existing input struct |
| `x::start(&app, fields..)` | Starts the builder through its registration on this app: the build, then the start |
| `app.graph_workflow_builder::<I, T>(name)`, `rt.graph_workflow_builder::<I, T>(name)` | The registered builder with its input and output types. `GraphWorkflowBuilderNotFound` for a name or types that the app does not register |
| `x::handle(&app, run_id)`, `builder.handle(run_id)` | The `GraphWorkflowHandle<T>` of a started workflow. No I/O |

The registration refuses an empty name (`HRS-001`), a name that another registered builder has (`HRS-303`), and, for a builder without input, a task node on a queue that the app does not admit (`HRS-014`). After a refusal nothing is registered.

| `GraphWorkflowBuilder<I, T>` | Does |
|------------------------------|------|
| `start(input)` | Builds and starts. Pass `()` for a builder without input |
| `start_with_id(input, run_id)` | The same, with this run id |
| `resend_start(input, &error)` | Starts again after a failed start |
| `handle(run_id)` | The handle of a started run |
| `build(input)`, `node()`, `name()` | The spec, a child graph node, the builder name |

Clones of a builder share one app.

A start runs these steps in order:

1. The lookup of the builder on the app: a builder that the app does not register with these types is `VALIDATION_FAILED`.
2. The build of the spec from the input.
3. The check of the spec against the app's registered builders, and its conversion to the core's spec data.
4. The connect of the handle and the schema install.
5. The start of the workflow through the core.

Steps 1 to 3 refuse with `ValidationFailed` before any I/O.

- A start with an id that already exists starts nothing. The core compares the start command of the start with the stored one ([Start a Workflow Once per Entity](/horsies/guides/start-workflow-once/)):
  - The same workflow name and the same start command: the handle of that workflow.
  - The same workflow name and another start command: `WORKFLOW_COMMAND_CONFLICT`.
  - The id holds a sub-workflow: `WORKFLOW_COMMAND_CONFLICT`.
  - Another workflow name: `WORKFLOW_ID_CONFLICT`.
  - A run started before this release has no stored start command: the handle of that workflow, with no compare.
- A start names its app, as a send does. `x::start(&app, ..)` on an app that does not register the builder with these types is `VALIDATION_FAILED` with the cause `PreconditionFailed`. Nothing is written, and the build does not run. A registration on another app of the process does not count.
- With `AppConfig.resend_on_transient_error`, the core runs a retryable start failure again with the same workflow id and start time, up to 3 times.
- In a worker child a start goes through the child's producer handle, as a send does.

### Start from a Task

A task starts a registered builder through its `TaskRuntime`: `x::builder(&rt)` gives the builder of the task's app. The task does not wait for the workflow: a wait in a worker child is refused with `WAIT_INSIDE_TASK`.

```rust
use std::convert::Infallible;

use horsies::{
    graph_workflow_builder, task, CustomErrorCode, GraphWorkflowSpec, GraphWorkflowSpecBuilder,
    HorsiesError, TaskError, TaskOutcome, TaskRuntime,
};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, CustomErrorCode)]
enum ReportCode {
    SpecRefused,
    StartFailed,
}

#[task("fetch_sales")]
async fn fetch_sales(region: String) -> Result<u64, TaskError<Infallible>> {
    Ok(region.len() as u64 * 1_000)
}

#[task("format_report")]
async fn format_report(
    sales: TaskOutcome<u64, Infallible>,
) -> Result<String, TaskError<Infallible>> {
    match sales {
        TaskOutcome::Succeeded(cents) => Ok(format!("sales: {cents} cents")),
        TaskOutcome::Failed(error) => Ok(format!("no sales figure: {error}")),
    }
}

#[graph_workflow_builder("regional_report")]
fn regional_report(
    mut g: GraphWorkflowSpecBuilder,
    region: String,
) -> Result<GraphWorkflowSpec<String>, HorsiesError> {
    let sales = g.task(fetch_sales::node().set(fetch_sales::fields::region(), region)?)?;
    let report = g.task(format_report::node().arg_from(format_report::fields::sales(), sales))?;
    g.finish(report)
}

#[task("start_report")]
async fn start_report(rt: TaskRuntime, region: String) -> Result<Uuid, TaskError<ReportCode>> {
    let builder = regional_report::builder(&rt)
        .map_err(|missing| TaskError::custom(ReportCode::SpecRefused, missing.to_string()))?;
    let handle = builder
        .start(regional_report::Input { region })
        .await
        .map_err(|error| TaskError::custom(ReportCode::StartFailed, error.to_string()))?;
    Ok(handle.run_id())
}
```

`builder.start_with_id(input, run_id)` with an id that the task derives from its input starts the workflow once: after a retry of the task, the start finds the workflow and starts nothing. The retry builds the spec again, so the spec must be the same on each attempt. A spec that changes between two attempts (a value from the clock, for example) is another start command, and the start is `WORKFLOW_COMMAND_CONFLICT`.

### RunStartError

`RunStartError` is an enum with one variant per state. Every variant has `message`, `workflow_name` and `workflow_id`, the id of the start: the caller's, or the id minted for it before the checks. The methods `code()`, `message()`, `retryable()`, `workflow_name()`, `workflow_id()` and `failure_cause()` read them.

| Variant | `code()` | Other fields |
|---------|----------|--------------|
| `ValidationFailed` | `ValidationFailed` | `workflow_id`, `cause`: a `StartRefusalCause`, the `WorkflowError` that refused the start (`Error`) or a check that found the refusal with no error (`Check`) |
| `IdConflict` | `WorkflowIdConflict` | `workflow_id`, `existing_workflow_name` |
| `CommandConflict` | `WorkflowCommandConflict` | `workflow_id` |
| `EnqueueFailed` | `EnqueueFailed` | `workflow_id`, `retryable`, `cause`: the `WorkflowError` that the start met; a failed connect or schema install is `WorkflowError::Broker` |
| `AsyncContext` | `AsyncContext` | `workflow_id` |
| `ReleaseLineNewer` | `ReleaseLineNewer` | `workflow_id`, `stored`, `own_line` |
| `ReleaseLineSuperseded` | `ReleaseLineSuperseded` | `workflow_id`, `own_line`, `to_line` |
| `ReleaseLineNotYetAdvanced` | `ReleaseLineNotYetAdvanced` | `workflow_id`, `stored`, `own_line` |
| `ReleaseLineMigrationFailed` | `ReleaseLineMigrationFailed` | `workflow_id`, `from_line`, `to_line`, `own_line`, `version`, `sqlstate`, `failure`, `failed_at` |

`retryable()` is `false` for every variant but `EnqueueFailed` (the classification of its cause) and `ReleaseLineNotYetAdvanced` (always `true`).

| `RunStartErrorCode` | When |
|--------------------------|------|
| `ValidationFailed` | Before any I/O: a child graph node of a builder that is not registered on the app with the node's input and output types (`HRS-304`), a build that refused, a start of a builder that the app does not register. At the start: a spec or a sub-workflow child spec that the core refuses |
| `WorkflowIdConflict` | The id belongs to another workflow name. Nothing was written |
| `WorkflowCommandConflict` | The id holds a workflow of the same name that another start command started, or a sub-workflow. Nothing was written. Not retryable |
| `EnqueueFailed` | The connect, the schema install, the client family check, the database, or the build of a sub-workflow child failed. `retryable` is the classification of the cause. When the commit reply was lost, a start again with the same id finds the workflow |
| `AsyncContext` | A blocking start of `horsies::blocking` on a thread that runs a tokio runtime. Nothing was written; `workflow_id` is the id of the start. Not retryable. See [Blocking API](/horsies/rust/tasks/blocking-api/) |
| `ReleaseLineNewer` | The database is at a release line above this build's. Nothing was written. Not retryable for this build |
| `ReleaseLineSuperseded` | An advance away from this build's line is migrating. Nothing was written. Not retryable for this build: run a build of the target line |
| `ReleaseLineNotYetAdvanced` | The database does not admit this build's release line yet. Nothing was written. `resend_start` succeeds after the advance settles |
| `ReleaseLineMigrationFailed` | `horsies upgrade` recorded an advance migration that the server refused with a permanent SQLSTATE. Nothing was written. Not retryable: `resend_start` refuses it. Fix the cause that `version`, `sqlstate` and `failure` name, then run `horsies upgrade` with a build of `to_line`. |

`GraphWorkflowBuilder::resend_start(input, &error)` starts again with the error's `workflow_id`. It takes an `EnqueueFailed`, an `AsyncContext` or a `ReleaseLineNotYetAdvanced` error. It refuses with `ValidationFailed` an error with another code and an error of another workflow name. `start_with_id(input, run_id)` with the error's id does the same. The meaning of each code is on the [Errors Reference](/horsies/tasks/errors/#workflow-start-error-codes).

## GraphWorkflowHandle

| Method | Returns |
|--------|---------|
| `run_id()` | `Uuid` |
| `get(wait)` | `Result<TaskOutcome<T, CustomCode>, GraphWorkflowReadError>`: waits while the workflow runs, up to `wait: WaitLimit` |
| `result_for::<V, E>(&key)` | `Result<TaskOutcome<V, E>, GraphWorkflowReadError>`: the outcome of one node, read with its types. Not a wait |
| `status()` | `HandleResult<RunState>` |
| `results()` | `HandleResult<BTreeMap<String, NodeResult>>`: the stored result of each node that has one, by node id. A node stored without a node id is left out |
| `nodes()` | `HandleResult<Vec<GraphNodeInfo>>`: every node in index order |
| `cancel()` | `HandleResult<()>`: cancels the workflow and its descendants. A workflow that ended is left as it is |
| `pause()` | `HandleResult<bool>`: `true` when an ACTIVE workflow paused, `false` when it is not ACTIVE |
| `resume()` | `HandleResult<bool>`: `true` when a PAUSED workflow resumed, `false` when it is not PAUSED. The children that the resume owes build from the app's registered builders |

`HandleResult<T>` is `Result<T, RunHandleError>`. Clones of a handle share one workflow.

`get`:

- reads custom codes as checked text (`CustomCode`), because a workflow holds the codes of many tasks;
- returns `Failed` with the stored error of a FAILED, CANCELLED or EXPIRED workflow, or with the code of its status when it stored none;
- returns `Failed` with `RUN_PAUSED` for a PAUSED workflow, which a resume can continue;
- checks the limit first: a `WaitLimit::Within` limit above `MAX_WAIT_LIMIT_MS` (4,294,967,295 ms) is `InvalidInput`, before any statement;
- in a worker child, is refused with `WaitInsideTask` before any statement.

A workflow with no output node returns `GraphWorkflowSpec<NoGraphOutput>` (`g.finish_without_output()`). Its handle reads it as `Succeeded(NoGraphOutput)`, or `Failed` with its stored error: the node outcomes are not in it. `results()`, `nodes()` and `result_for()` give the value of each node; the value of a node in `results()` is its stored text, and `decode::<T>()` reads it with the node's type, an integer of any width with all its digits. `NoGraphOutput` is also the value of the sub-workflow node of a child with no output node (see [Subworkflows](/horsies/rust/concepts/workflows/subworkflows/#a-child-with-no-output-node)).

`NodeResult` is `Outcome(TaskOutcome<JsonText, CustomCode>)` or `Unreadable { cause }`.

`GraphNodeInfo`:

| Field | Type |
|-------|------|
| `node_id` | `Option<String>` |
| `index` | `i32` |
| `name` | `String`: the task name, or the child's workflow name |
| `status` | `GraphNodeStatus` |
| `result` | `Option<NodeResult>` |
| `started_at`, `completed_at` | `Option<DateTime<Utc>>` |
| `child_run_id` | `Option<Uuid>`: the child of a sub-workflow node |
| `child_run_summary` | `Option<SubWorkflowSummary>`: the summary of the ended child |

### GraphWorkflowReadError

| Variant | Code | When |
|---------|------|------|
| `WaitTimeout { run_id }` | `WAIT_TIMEOUT` | The workflow had not ended when the limit passed. A later read may find it ended |
| `RunNotFound { run_id }` | `RUN_NOT_FOUND` | No workflow has the id |
| `NodeNotFound { run_id, node_id }` | `NODE_NOT_FOUND` | `result_for`: the workflow has no node of the id. The same id gives the same error on every read |
| `ResultNotReady { run_id, node_id }` | `RESULT_NOT_READY` | `result_for`: the node exists and stores no result yet |
| `ResultDeserializationError { run_id, cause }` | `RESULT_DESERIALIZATION_ERROR` | The stored value does not read with the handle's types; `cause` names no value |
| `UnknownCustomCode { run_id, cause }` | `UNKNOWN_CUSTOM_CODE` | The stored custom code is not a code of `E` |
| `InvalidInput { run_id, cause }` | `INVALID_INPUT` | `get`: the `Within` limit is above `MAX_WAIT_LIMIT_MS`; `cause` is `WaitLimitRefused`. Nothing was read |
| `WaitInsideTask { message }` | `WAIT_INSIDE_TASK` | A wait in a worker child. Nothing was read |
| `AsyncContext { message }` | `ASYNC_CONTEXT` | A blocking `get` or `result_for` (`handle.blocking()`) on a thread that runs a tokio runtime. Nothing was read |
| `DatabaseError { database_code, message, retryable }` | `DATABASE_ERROR` | The database or the connection failed; `database_code` is the `RunHandleErrorCode` of the failed operation. From `result_for`, the message names the node: `DB query failed for result_for node <node_id> in workflow <id>: <cause>` |

`GraphWorkflowReadError::code()` returns the built-in code of the failure.

### RunHandleError

`status`, `results`, `nodes`, `cancel`, `pause` and `resume` return `RunHandleError`, an enum with one variant per state: `NotFound`, `DatabaseOperationFailed` (with `retryable` and `cause`), `StoredDataInvalid` and `ResumeRecoveryFailed` (with `cause`), and `AsyncContext`. Every variant has `message` and `workflow_id`; the methods `code()`, `message()`, `retryable()`, `workflow_id()` and `failure_cause()` read them. The `cause` is the `WorkflowError` that failed the operation; a failed connect is `WorkflowError::Broker`. The message of a failure starts with the operation's label, as Python's handle: `Status failed for workflow <id>: <cause>`; `NotFound` has `Workflow <id> not found`. `retryable()` is `false` for every variant but `DatabaseOperationFailed`:

| `RunHandleErrorCode` | Returned by |
|-------------------|-------------|
| `WorkflowNotFound` | Each operation |
| `DatabaseOperationFailed` | Each operation: the connect, a statement or the commit failed |
| `StoredDataInvalid` | `status`, `nodes`, `resume`: a stored value does not parse. Nothing changed. Not retryable |
| `ResumeRecoveryFailed` | `resume`: the resume committed and the recovery pass after it failed. The workflow is RUNNING. Not retryable |
| `AsyncContext` | Each blocking form (`handle.blocking()`) on a thread that runs a tokio runtime. Nothing ran. Not retryable |

The meaning of each code is on the [Errors Reference](/horsies/tasks/errors/#workflow-handle-error-codes).

## Success Policy and on_error

```rust
use horsies::{GraphWorkflowSpecBuilder, OnError, SuccessCase, SuccessPolicy, TypedNodeRef};

fn set_checkout_policy(
    g: &mut GraphWorkflowSpecBuilder,
    charged: TypedNodeRef<u64>,
    receipt: TypedNodeRef<String>,
    audit: TypedNodeRef<bool>,
) {
    let policy = SuccessPolicy::new(vec![SuccessCase::new([charged.untyped(), receipt.untyped()])])
        .optional([audit]);
    g.success_policy(policy);
    g.on_error(OnError::Pause);
}
```

| Item | Does |
|------|------|
| `SuccessCase::new(required)` | One way to succeed: every node of `required` COMPLETED |
| `SuccessPolicy::new(cases)` | The workflow succeeds when one case has every required node COMPLETED |
| `.optional(nodes)` | Records the nodes that may fail. Declarative: it has no runtime effect |

- The build refuses a policy with no case and a case with no required node (`HRS-012`).
- `OnError::Fail` (the default): a failed node fails the workflow after the DAG resolves. `OnError::Pause`: a failed node pauses the workflow; `handle.resume()` continues it.

The rules are on [Workflow Semantics](/horsies/concepts/workflows/workflow-semantics/#success-cases-partial-success-policy).

## Statuses

| `RunState` | `GraphNodeStatus` |
|------------------|----------------------|
| `Pending`, `Running`, `Completed`, `Failed`, `Paused`, `Cancelled`, `Expired` | `Pending`, `Ready`, `Enqueued`, `Running`, `Completed`, `Failed`, `Skipped` |

Both have `is_terminal()`. The transitions are on [Workflow Semantics](/horsies/concepts/workflows/workflow-semantics/#workflow-status-lifecycle).

## Check Cases of a Builder With Input

The check builds each builder without input. A builder with input has no spec to build until it gets an input: register at least one check case for it. `app.check()` and the worker start report a builder with input and no check case (`HRS-027`).

<!-- rust-check: alone -->
```rust
use std::convert::Infallible;

use horsies::{
    graph_workflow_builder, task, GraphWorkflowSpec, GraphWorkflowSpecBuilder, Horsies,
    HorsiesError, TaskError,
};

#[task("fetch_report")]
async fn fetch_report(region: String) -> Result<String, TaskError<Infallible>> {
    Ok(format!("report of {region}"))
}

#[graph_workflow_builder("region_fetch")]
fn region_fetch(
    mut g: GraphWorkflowSpecBuilder,
    region: String,
) -> Result<GraphWorkflowSpec<String>, HorsiesError> {
    let fetched = g.task(fetch_report::node().set(fetch_report::fields::region(), region)?)?;
    g.finish(fetched)
}

fn register_region_checks(app: &mut Horsies) -> Result<(), HorsiesError> {
    let _fetch = fetch_report::register(app)?;
    let _builder = region_fetch::registration()
        .add_check_case(region_fetch::Input { region: "eu".to_owned() })
        .add_check_case(region_fetch::Input { region: "us".to_owned() })
        .register(app)?;
    Ok(())
}
```

`x::registration()` returns a `GraphWorkflowBuilderRegistration` with `add_check_case(input)` and `register(&mut app)`. For the closure form, use `GraphWorkflowBuilderRegistration::new(name, closure)`. `app.check()` builds and checks a spec from each case, and walks the child graphs of that spec. For an input that an `arg_from` gives at run time, the case holds the dependency result: `TaskOutcome::Succeeded(..)` or `TaskOutcome::Failed(..)`. For each case, the builder gets a new spec builder of the app, then the case. A task body that builds the same spec at run time gets its builder from `x::builder(&rt)`. See [CLI Reference](/horsies/rust/cli/).

## Things to Avoid

**Do not wait for a workflow in a task body.** `handle.get(..)` in a worker child is `WaitInsideTask`. Start the workflow and return its id, or make the waiting work a node of the workflow.

**Do not register a builder before its tasks.** A builder without input builds at registration on a spec builder of the app, and `g.task(node)` refuses a task that the app does not register yet (`HRS-302`).

**Do not build a spec for another app.** A spec builder resolves its task nodes against its own app. Two apps in one process share no registration.

**Do not put the builder function inside a function body.** The generated module calls it as `super::name`.
