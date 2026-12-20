---
title: Workflow API
summary: Define a workflow with WorkflowDefinition, register it, start it, and read and control it through WorkflowHandle.
related: [typed-node-builder, subworkflows, ../../tasks/retrieving-results, ../../../concepts/workflows/workflow-semantics]
tags: [rust, workflow, WorkflowDefinition, WorkflowSpecBuilder, WorkflowHandle, WorkflowStartError]
---

# Workflow API

A workflow is a DAG of task nodes and sub-workflow nodes. The client builds the spec as data: `WorkflowSpecBuilder::build` checks it with the rules and the `HRS-xxx` codes of the Python client before anything is written. A builder comes from an app (`app.workflow_builder(name)`, or `rt.workflow_builder(name)` in a task body), and resolves each task node against the tasks of that app. The statuses, the joins, the failure propagation, pause and resume are on [Workflow Semantics](/horsies/concepts/workflows/workflow-semantics/).

`#[horsies::workflow]` puts `#[deny(unused_must_use)]` on the body function it owns (`run` of a durable function, `build` of a graph), so a workflow body that drops an outcome does not compile regardless of the crate's lint settings. There is no run-time check for dropped outcomes. Because `impl Task` has no attribute macro, task bodies enforce the same rule when the crate sets `unused_must_use = "deny"`.

## Define and Start a Workflow

```rust
use std::convert::Infallible;
use std::time::Duration;

use horsies::{
    task, Horsies, HorsiesError, TaskError, TaskOutcome, WaitLimit, WorkflowDefinitionConfig,
    WorkflowDefinition, WorkflowFunction, WorkflowSpecBuilder,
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

struct DailyReport;

impl WorkflowDefinition for DailyReport {
    type Output = usize;
    type Parameters = ();

    fn name() -> &'static str {
        "daily_report"
    }

    fn definition_key() -> &'static str {
        "reports.daily_report.v1"
    }

    fn define(builder: &mut WorkflowSpecBuilder) -> Result<WorkflowDefinitionConfig, HorsiesError> {
        let fetched = builder.task(
            fetch_report::node().set(fetch_report::fields::region(), "eu".to_owned())?,
        )?;
        let published = builder.task(
            publish_report::node().arg_from(publish_report::fields::report(), fetched),
        )?;
        Ok(WorkflowDefinitionConfig::new().output(published))
    }
}

fn register_daily_report(app: &mut Horsies) -> Result<WorkflowFunction<usize>, HorsiesError> {
    let _fetch = fetch_report::register(app)?;
    let _publish = publish_report::register(app)?;
    app.register_workflow_definition::<DailyReport>()
}

async fn run_daily_report(
    daily_report: &WorkflowFunction<usize>,
) -> Result<(), Box<dyn std::error::Error>> {
    let handle = daily_report.start().await?;
    match handle.get(WaitLimit::Within(Duration::from_secs(60))).await? {
        TaskOutcome::Succeeded(length) => println!("published {length} bytes"),
        TaskOutcome::Failed(error) => println!("the workflow ended with {}", error.code().as_str()),
    }
    Ok(())
}
```

- Register the tasks first, then the definitions. `register_workflow_definition` builds the spec at once on a builder of the app. `builder.task(node)` refuses a task that the app does not register yet with `HRS-302`.
- Register every definition when `main` builds the app, so that each process, the worker children included, has it.

The nodes, the field tokens and the data flow are on [Typed Node Builder](/horsies/rust/concepts/workflows/typed-node-builder/). A node whose run is a child workflow is on [Subworkflows](/horsies/rust/concepts/workflows/subworkflows/).

## WorkflowDefinition

| Item | Rule |
|------|------|
| `type Output` | The type of the workflow's result: the output node's type, or `NoWorkflowOutput` for a workflow with no output node: the value of its sub-workflow node and of `get()` of its handle. The values of the nodes come from `results()`, `nodes()` and `result_for()` |
| `type Parameters` | The parameters of `build_with` (`Serialize + DeserializeOwned`); `()` for a definition without parameters |
| `fn name()` | The workflow name, unique in the app |
| `fn definition_key()` | The stable identity, unique in the app. A start and the engine find the workflow by it |
| `fn on_error()` | Default `OnError::Fail`. `OnError::Pause` pauses the workflow at a failed node |
| `fn define(builder)` | A definition without parameters adds its nodes to `builder` and returns a `WorkflowDefinitionConfig`. The builder is a builder of the app, with the name, the definition key and `on_error` |
| `fn build_with(builder, parameters)` | A definition with parameters builds its spec from the parameters on `builder`, a builder of the app named after the definition. See [Subworkflows](/horsies/rust/concepts/workflows/subworkflows/#a-definition-with-parameters) |
| `fn build(builder)` | Provided: sets the definition key and `on_error` on `builder`, runs `define`, then `WorkflowSpecBuilder::build`. Refuses an `Output` that is not the output node's type (`HRS-025`) |
| `fn node(parameters)` | Provided: a sub-workflow node of this definition |

A definition implements `define` or `build_with`. A definition with neither is refused when it is built. The app makes the builder of each build from itself: `app.workflow_builder(D::name())`. So the task nodes of a definition resolve against the tasks of the app that registered it.

`WorkflowDefinitionConfig::new()` has no output node and no success policy. `.output(node)` sets the node whose result is the workflow's result; `.success_policy(policy)` sets when the workflow succeeds.

## WorkflowSpecBuilder

| Method | Does |
|--------|------|
| `app.workflow_builder(name)`, `rt.workflow_builder(name)` | A builder of the app, with `on_error` FAIL and no node |
| `.task(node)` | Adds a task node. Returns `Result<TypedNodeRef<T>, HorsiesError>`, `T` the task's output type. The node takes the queue (unless it names one), the options and the workflow context flag of the task's registration on the builder's app |
| `.sub_workflow(node)` | Adds a sub-workflow node. Returns `TypedNodeRef<T>`, `T` the child's output type |
| `.definition_key(key)` | Sets the definition key. A start refuses a spec without one |
| `.on_error(OnError)` | Sets what a failed node does to the workflow |
| `.output(node)` | Sets the node whose result is the workflow's result |
| `.success_policy(policy)` | Sets when the workflow succeeds |
| `.build()` | `Result<WorkflowSpec, HorsiesError>` |

- `.task(node)` refuses with `HRS-302` (`WORKFLOW_UNREGISTERED_TASK`) when the builder's app does not register the task, or registers it with another input or output type. The node is not added.
- A node is added after the nodes it references, so a spec has no cycle.
- A reference that another builder returned is refused: `HRS-006` in a node, `HRS-011` as the output, `HRS-012` in the success policy.
- A node with no given node id gets `<workflow name slug>:<index>`.
- `build` checks in two gates. The first gate checks the name, the node count (at most 10,000), the node ids and the references, and stops the build at a refusal. The second gate reports its refusals together: the context sources, the joins, the priorities, the success policy, and the input of each node read with its task's input type. One refusal keeps its code; several are one `HorsiesError` with a note each. The codes are on the [Errors Reference](/horsies/tasks/errors/#configuration-problems).

`WorkflowSpec` is immutable:

| Method | Returns |
|--------|---------|
| `name()` | The workflow name |
| `definition_key()` | `Option<&str>` |
| `on_error()` | `OnError` |
| `node_count()` | The number of nodes |
| `node_ids()` | The node ids in node order |
| `key(node_ref)` | `Option<NodeKey<T>>`: the key of the node's result, with its node id as built. `None` for a reference of another builder |

## Register and Start

| Method | Returns |
|--------|---------|
| `app.register_workflow_definition::<D>()` | `Result<WorkflowFunction<D::Output>, HorsiesError>`, for a definition without parameters. Builds the spec now |
| `app.register_workflow_definition_with::<D>()` | `Result<WorkflowTemplate<D::Parameters, D::Output>, HorsiesError>`, for a definition with parameters |
| `app.start_workflow::<D>()` | Starts `D` through its registration on this app (`register_workflow_definition`) |
| `app.start_workflow_with::<D>(parameters)` | Starts `D` with `parameters` through its registration on this app (`register_workflow_definition_with`): the build, then the start |
| `app.start::<T>(&spec)`, `app.start_with_id::<T>(&spec, workflow_id)` | Starts a spec that needs no registration. Its sub-workflow children must be registered |
| `rt.start::<T>(&spec)`, `rt.start_with_id::<T>(&spec, workflow_id)` | The same, from a task body through its `TaskRuntime` |
| `app.workflow_handle::<T>(workflow_id)` | The `WorkflowHandle<T>` of a started workflow. No I/O |

The registration refuses an empty name (`HRS-001`), an empty definition key (`HRS-016`), a name or a definition key that another registered definition has (`HRS-017`), and, for a definition without parameters, a task node on a queue that the app does not admit (`HRS-014`). After a refusal nothing is registered.

| `WorkflowFunction<T>` | `WorkflowTemplate<P, T>` |
|-----------------------|--------------------------|
| `start()` | `start(parameters)` |
| `start_with_id(workflow_id)` | `start_with_id(parameters, workflow_id)` |
| `resend_start(&error)` | – |
| `handle(workflow_id)` | `handle(workflow_id)` |
| `spec()`, `name()`, `definition_key()` (`Option<&str>`) | `build(parameters)`, `node(parameters)`, `name()`, `definition_key()` (`&str`) |

Clones of a function or a template share one app.

A start runs these steps in order:

1. The definition key of the spec: a spec without one is `VALIDATION_FAILED`.
2. The output type of the spec against the handle's type `T` (`HRS-025`).
3. The check of the spec against the app's registered definitions, and its conversion to the core's spec data.
4. The connect of the handle and the schema install.
5. The start of the workflow through the core.

Steps 1 to 3 refuse with `ValidationFailed` before any I/O.

- A start with an id that already exists starts nothing. The core compares the start command of the start with the stored one ([Start a Workflow Once per Entity](/horsies/guides/start-workflow-once/)):
  - The same workflow name and the same start command: the handle of that workflow.
  - The same workflow name and another start command: `WORKFLOW_COMMAND_CONFLICT`.
  - The id holds a sub-workflow: `WORKFLOW_COMMAND_CONFLICT`.
  - Another workflow name: `WORKFLOW_ID_CONFLICT`.
  - A run started before this release has no stored start command: the handle of that workflow, with no compare.
- A start names its app, as a send does. `app.start_workflow::<D>()` and `app.start_workflow_with::<D>(parameters)` on an app that does not register `D` in that form are `VALIDATION_FAILED` with the cause `PreconditionFailed`. Nothing is written, and the build does not run. A registration on another app of the process does not count.
- With `AppConfig.resend_on_transient_error`, the core runs a retryable start failure again with the same workflow id and start time, up to 3 times.
- In a worker child a start goes through the child's producer handle, as a send does.

### Start from a Task

A task can build a spec at run time and start it through its `TaskRuntime`. `rt.workflow_builder(name)` gives a builder of the task's app. The task does not wait for the workflow: a wait in a worker child is refused with `WAIT_INSIDE_TASK`.

```rust
use std::convert::Infallible;

use horsies::{
    task, CustomErrorCode, HorsiesError, TaskError, TaskOutcome, TaskRuntime, WorkflowSpec,
    WorkflowSpecBuilder,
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

fn report_spec(
    mut builder: WorkflowSpecBuilder,
    region: String,
) -> Result<WorkflowSpec, HorsiesError> {
    builder.definition_key("reports.regional_report.v1");
    let sales = builder.task(fetch_sales::node().set(fetch_sales::fields::region(), region)?)?;
    let report =
        builder.task(format_report::node().arg_from(format_report::fields::sales(), sales))?;
    builder.output(report);
    builder.build()
}

#[task("start_report")]
async fn start_report(rt: TaskRuntime, region: String) -> Result<Uuid, TaskError<ReportCode>> {
    let spec = report_spec(rt.workflow_builder("regional_report"), region)
        .map_err(|refused| TaskError::custom(ReportCode::SpecRefused, refused.to_string()))?;
    let handle = rt
        .start::<String>(&spec)
        .await
        .map_err(|error| TaskError::custom(ReportCode::StartFailed, error.to_string()))?;
    Ok(handle.workflow_id())
}
```

`rt.start_with_id` with an id that the task derives from its input starts the workflow once: after a retry of the task, the start finds the workflow and starts nothing. The retry builds the spec again, so the spec must be the same on each attempt. A spec that changes between two attempts (a value from the clock, for example) is another start command, and the start is `WORKFLOW_COMMAND_CONFLICT`.

### WorkflowStartError

`WorkflowStartError` is an enum with one variant per state. Every variant has `message`, `workflow_name` and `workflow_id`, the id of the start: the caller's, or the id minted for it before the checks. The methods `code()`, `message()`, `retryable()`, `workflow_name()`, `workflow_id()` and `failure_cause()` read them.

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

| `WorkflowStartErrorCode` | When |
|--------------------------|------|
| `ValidationFailed` | Before any I/O: no definition key, an output type that is not the handle's (`HRS-025`), a sub-workflow node of a definition that is not registered (`HRS-020`), parameters given to a definition without parameters (`HRS-022`), a template build that refused, a start before the registration in the process. At the start: a spec or a sub-workflow child spec that the core refuses |
| `WorkflowIdConflict` | The id belongs to another workflow name. Nothing was written |
| `WorkflowCommandConflict` | The id holds a workflow of the same name that another start command started, or a sub-workflow. Nothing was written. Not retryable |
| `EnqueueFailed` | The connect, the schema install, the client family check, the database, or the build of a sub-workflow child failed. `retryable` is the classification of the cause. When the commit reply was lost, a start again with the same id finds the workflow |
| `AsyncContext` | A blocking start of `horsies::blocking` on a thread that runs a tokio runtime. Nothing was written; `workflow_id` is the id of the start. Not retryable. See [Blocking API](/horsies/rust/tasks/blocking-api/) |
| `ReleaseLineNewer` | The database is at a release line above this build's. Nothing was written. Not retryable for this build |
| `ReleaseLineSuperseded` | An advance away from this build's line is migrating. Nothing was written. Not retryable for this build: run a build of the target line |
| `ReleaseLineNotYetAdvanced` | The database does not admit this build's release line yet. Nothing was written. `resend_start` succeeds after the advance settles |
| `ReleaseLineMigrationFailed` | `horsies upgrade` recorded an advance migration that the server refused with a permanent SQLSTATE. Nothing was written. Not retryable: `resend_start` refuses it. Fix the cause that `version`, `sqlstate` and `failure` name, then run `horsies upgrade` with a build of `to_line`. |

`WorkflowFunction::resend_start(&error)` starts again with the error's `workflow_id`. It takes an `EnqueueFailed`, an `AsyncContext` or a `ReleaseLineNotYetAdvanced` error. It refuses with `ValidationFailed` an error with another code and an error of another workflow name. For a template, call `start_with_id(parameters, workflow_id)` with the error's id. The meaning of each code is on the [Errors Reference](/horsies/tasks/errors/#reasons-of-calls).

## WorkflowHandle

| Method | Returns |
|--------|---------|
| `workflow_id()` | `Uuid` |
| `get(wait)` | `Result<TaskOutcome<T, CustomCode>, WorkflowReadError>`: waits while the workflow runs, up to `wait: WaitLimit` |
| `result_for::<V, E>(&key)` | `Result<TaskOutcome<V, E>, WorkflowReadError>`: the outcome of one node, read with its types. Not a wait |
| `status()` | `HandleResult<WorkflowStatus>` |
| `results()` | `HandleResult<BTreeMap<String, NodeResult>>`: the stored result of each node that has one, by node id. A node stored without a node id is left out |
| `tasks()` | `HandleResult<Vec<WorkflowNodeInfo>>`: every node in index order |
| `cancel()` | `HandleResult<()>`: cancels the workflow and its descendants. A workflow that ended is left as it is |
| `pause()` | `HandleResult<bool>`: `true` when an ACTIVE workflow paused, `false` when it is not ACTIVE |
| `resume()` | `HandleResult<bool>`: `true` when a PAUSED workflow resumed, `false` when it is not PAUSED. The children that the resume owes build from the app's registered definitions |

`HandleResult<T>` is `Result<T, WorkflowHandleError>`. Clones of a handle share one workflow.

`get`:

- reads custom codes as checked text (`CustomCode`), because a workflow holds the codes of many tasks;
- returns `Failed` with the stored error of a FAILED, CANCELLED or EXPIRED workflow, or with the code of its status when it stored none;
- returns `Failed` with `RUN_PAUSED` for a PAUSED workflow, which a resume can continue;
- checks the limit first: a `WaitLimit::Within` limit above `MAX_WAIT_LIMIT_MS` (4,294,967,295 ms) is `InvalidInput`, before any statement;
- in a worker child, is refused with `WaitInsideTask` before any statement.

A workflow with no output node declares `type Output = NoWorkflowOutput`. Its handle reads it as `Succeeded(NoWorkflowOutput)`, or `Failed` with its stored error: the node outcomes are not in it. `results()`, `nodes()` and `result_for()` give the value of each node; the value of a node in `results()` is its stored text, and `decode::<T>()` reads it with the node's type, an integer of any width with all its digits. `NoWorkflowOutput` is also the value of the sub-workflow node of a child with no output node (see [Subworkflows](/horsies/rust/concepts/workflows/subworkflows/#a-child-with-no-output-node)).

`NodeResult` is `Outcome(TaskOutcome<JsonText, CustomCode>)` or `Unreadable { cause }`.

`WorkflowNodeInfo`:

| Field | Type |
|-------|------|
| `node_id` | `Option<String>` |
| `index` | `i32` |
| `name` | `String`: the task name, or the child's workflow name |
| `status` | `WorkflowNodeStatus` |
| `result` | `Option<NodeResult>` |
| `started_at`, `completed_at` | `Option<DateTime<Utc>>` |
| `sub_workflow_id` | `Option<Uuid>`: the child of a sub-workflow node |
| `sub_workflow_summary` | `Option<SubWorkflowSummary>`: the summary of the ended child |

### WorkflowReadError

| Variant | Code | When |
|---------|------|------|
| `WaitTimeout { workflow_id }` | `WAIT_TIMEOUT` | The workflow had not ended when the limit passed. A later read may find it ended |
| `WorkflowNotFound { workflow_id }` | `RUN_NOT_FOUND` | No workflow has the id |
| `NodeNotFound { workflow_id, node_id }` | `NODE_NOT_FOUND` | `result_for`: the workflow has no node of the id. The same id gives the same error on every read |
| `ResultNotReady { workflow_id, node_id }` | `RESULT_NOT_READY` | `result_for`: the node exists and stores no result yet |
| `ResultDeserializationError { workflow_id, cause }` | `RESULT_DESERIALIZATION_ERROR` | The stored value does not read with the handle's types; `cause` names no value |
| `UnknownCustomCode { workflow_id, cause }` | `UNKNOWN_CUSTOM_CODE` | The stored custom code is not a code of `E` |
| `InvalidInput { workflow_id, cause }` | `INVALID_INPUT` | `get`: the `Within` limit is above `MAX_WAIT_LIMIT_MS`; `cause` is `WaitLimitRefused`. Nothing was read |
| `WaitInsideTask { message }` | `WAIT_INSIDE_TASK` | A wait in a worker child. Nothing was read |
| `AsyncContext { message }` | `ASYNC_CONTEXT` | A blocking `get` or `result_for` (`handle.blocking()`) on a thread that runs a tokio runtime. Nothing was read |
| `DatabaseError { database_code, message, retryable }` | `DATABASE_ERROR` | The database or the connection failed; `database_code` is the `WorkflowHandleErrorCode` of the failed operation. From `result_for`, the message names the node: `DB query failed for result_for node <node_id> in workflow <id>: <cause>` |

`WorkflowReadError::code()` returns the built-in code of the failure.

### WorkflowHandleError

`status`, `results`, `nodes`, `cancel`, `pause` and `resume` return `WorkflowHandleError`, an enum with one variant per state: `NotFound`, `DatabaseOperationFailed` (with `retryable` and `cause`), `StoredDataInvalid` and `ResumeRecoveryFailed` (with `cause`), and `AsyncContext`. Every variant has `message` and `workflow_id`; the methods `code()`, `message()`, `retryable()`, `workflow_id()` and `failure_cause()` read them. The `cause` is the `WorkflowError` that failed the operation; a failed connect is `WorkflowError::Broker`. The message of a failure starts with the operation's label, as Python's handle: `Status failed for workflow <id>: <cause>`; `NotFound` has `Workflow <id> not found`. `retryable()` is `false` for every variant but `DatabaseOperationFailed`:

| `WorkflowHandleErrorCode` | Returned by |
|-------------------|-------------|
| `WorkflowNotFound` | Each operation |
| `DatabaseOperationFailed` | Each operation: the connect, a statement or the commit failed |
| `StoredDataInvalid` | `status`, `nodes`, `resume`: a stored value does not parse. Nothing changed. Not retryable |
| `ResumeRecoveryFailed` | `resume`: the resume committed and the recovery pass after it failed. The workflow is RUNNING. Not retryable |
| `AsyncContext` | Each blocking form (`handle.blocking()`) on a thread that runs a tokio runtime. Nothing ran. Not retryable |

The meaning of each code is on the [Errors Reference](/horsies/tasks/errors/#reasons-of-calls).

## Success Policy and on_error

```rust
use horsies::{SuccessCase, SuccessPolicy, TypedNodeRef, WorkflowDefinitionConfig};

fn checkout_config(
    charged: TypedNodeRef<u64>,
    receipt: TypedNodeRef<String>,
    audit: TypedNodeRef<bool>,
) -> WorkflowDefinitionConfig {
    let policy = SuccessPolicy::new(vec![SuccessCase::new([charged.untyped(), receipt.untyped()])])
        .optional([audit]);
    WorkflowDefinitionConfig::new().output(receipt).success_policy(policy)
}
```

| Item | Does |
|------|------|
| `SuccessCase::new(required)` | One way to succeed: every node of `required` COMPLETED |
| `SuccessPolicy::new(cases)` | The workflow succeeds when one case has every required node COMPLETED |
| `.optional(nodes)` | Records the nodes that may fail. Declarative: it has no runtime effect |

- The build refuses a policy with no case and a case with no required node (`HRS-012`).
- `OnError::Fail` (the default): a failed node fails the workflow after the DAG resolves. `OnError::Pause`: a failed node pauses the workflow; `handle.resume()` continues it.

The rules are on [Workflow Semantics](/horsies/concepts/workflows/graphs/#the-end-of-the-run).

## Statuses

| `WorkflowStatus` | `WorkflowNodeStatus` |
|------------------|----------------------|
| `Pending`, `Running`, `Completed`, `Failed`, `Paused`, `Cancelled`, `Expired` | `Pending`, `Ready`, `Enqueued`, `Running`, `Completed`, `Failed`, `Skipped` |

Both have `is_terminal()`. The transitions are on [Workflow Semantics](/horsies/concepts/workflows/workflow-semantics/#run-states).

## Check Cases of a Dynamic Builder

The check builds each definition without parameters. A function that builds a spec at run time has no registration that the check can build: register check cases for it.

<!-- rust-check: alone -->
```rust
use std::convert::Infallible;

use horsies::{task, Horsies, HorsiesError, TaskError, WorkflowSpec, WorkflowSpecBuilder};

#[task("fetch_report")]
async fn fetch_report(region: String) -> Result<String, TaskError<Infallible>> {
    Ok(format!("report of {region}"))
}

fn region_spec(
    mut builder: WorkflowSpecBuilder,
    region: &String,
) -> Result<WorkflowSpec, HorsiesError> {
    builder.definition_key("reports.region_fetch.v1");
    let fetched = builder.task(
        fetch_report::node().set(fetch_report::fields::region(), region.clone())?,
    )?;
    builder.output(fetched);
    builder.build()
}

fn register_region_checks(app: &Horsies) -> Result<(), HorsiesError> {
    app.check_workflow_builder("region_fetch", region_spec)
        .cases(["eu".to_owned(), "us".to_owned()])
        .register()
}
```

`check_workflow_builder(name, builder)` returns a `WorkflowCheckBuilderRegistration` with `case(case)`, `cases(cases)` and `register()`. `register` refuses a builder with no case (`HRS-027`). `app.check()` builds and checks a spec from each case. For each case, `builder` gets a new workflow builder of the app named `name`, then the case. A task body that builds the same spec at run time gets its builder from `rt.workflow_builder(name)`. For a definition with parameters, pass the builder on to `build_with`: `app.check_workflow_builder(D::name(), |builder, params: &D::Parameters| D::build_with(builder, parameters.clone()))`. See [CLI Reference](/horsies/rust/cli/).

## Things to Avoid

**Do not wait for a workflow in a task body.** `handle.get(..)` in a worker child is `WaitInsideTask`. Start the workflow and return its id, or make the waiting work a node of the workflow.

**Do not register a definition before its tasks.** A definition without parameters builds at registration on a builder of the app, and `builder.task(node)` refuses a task that the app does not register yet (`HRS-302`).

**Do not build a spec on a builder of another app.** A builder resolves its task nodes against its own app. Two apps in one process share no registration.

**Do not start a spec without a definition key.** The builder of a spec built by hand has none: call `builder.definition_key(..)`.
