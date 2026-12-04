# horsies (Rust) — Workflows


Reference for building, starting and reading graph workflows with the
`horsies` crate: graph workflow builders, the spec builder, task nodes, data
flow, the graph context, child graph nodes, the starts and the graph
workflow handle. The behaviour (statuses, joins, failure propagation, pause
and resume) is on the shared docs page `concepts/workflows/workflow-semantics`.

The DSL builds a spec as data in the client. A graph workflow builder is a
function that takes a `GraphWorkflowSpecBuilder` and returns a
`GraphWorkflowSpec<T>`. The attribute `#[horsies::graph_workflow_builder("name")]`,
or `app.register_graph_workflow_builder(name, closure)`, registers it on an
app. The app gives each build a new spec builder. The spec builder resolves
each task node against the tasks of that app when the node is added.
`GraphWorkflowSpecBuilder::finish` checks the spec with Python's rules and
`HRS-xxx` codes before anything is written.

## A Graph Workflow Builder

```rust
use std::convert::Infallible;

use horsies::{
    graph_workflow_builder, task, GraphContext, GraphWorkflowSpec, GraphWorkflowSpecBuilder,
    HorsiesError, NodeKey, TaskError, TaskOutcome,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Order {
    order_id: String,
    total_cents: u64,
}

#[task("charge_order")]
async fn charge_order(order: Order) -> Result<u64, TaskError<Infallible>> {
    Ok(order.total_cents)
}

#[task("send_receipt")]
async fn send_receipt(
    order_id: String,
    charged: TaskOutcome<u64, Infallible>,
) -> Result<String, TaskError<Infallible>> {
    match charged {
        TaskOutcome::Succeeded(cents) => Ok(format!("{order_id}: charged {cents}")),
        TaskOutcome::Failed(error) => Ok(format!("{order_id}: {}", error.code().as_str())),
    }
}

#[task("audit_checkout", workflow_context)]
async fn audit_checkout(workflow_context: GraphContext) -> Result<bool, TaskError<Infallible>> {
    let charged = workflow_context.result_for::<u64, Infallible>(&NodeKey::new("charge"));
    Ok(matches!(charged, Ok(TaskOutcome::Succeeded(_))))
}

#[graph_workflow_builder("checkout")]
fn checkout(
    mut g: GraphWorkflowSpecBuilder,
    order: Order,
) -> Result<GraphWorkflowSpec<String>, HorsiesError> {
    let order_id = order.order_id.clone();
    let charged = g.task(
        charge_order::node()
            .node_id("charge")
            .set(charge_order::fields::order(), order)?,
    )?;
    let receipt = g.task(
        send_receipt::node()
            .node_id("receipt")
            .set(send_receipt::fields::order_id(), order_id)?
            .arg_from(send_receipt::fields::charged(), charged),
    )?;
    let _audit = g.task(
        audit_checkout::node()
            .waits_for(charged)
            .graph_context_from([charged]),
    )?;
    g.finish(receipt)
}
```

The attribute `graph_workflow_builder`:

| Item | Rule |
|---|---|
| The argument | The builder name, unique in the app. It is the identity of the graph: a start and the engine find the graph by it |
| The first parameter | `mut g: GraphWorkflowSpecBuilder`, taken by value |
| The other parameters | Each is a field of the generated `Input`, keyed by the parameter name (`Serialize + DeserializeOwned`). A builder with no other parameter has the input `()` |
| The return type | `Result<GraphWorkflowSpec<T>, HorsiesError>`. `T` is the type of the graph's result: the type of the node that `g.finish(node)` names, or `NoGraphOutput` from `g.finish_without_output()`. It is the value of the child graph node and of `get()` of the handle. The values of the nodes come from `results()`, `nodes()` and `result_for()` |
| The body | Adds the nodes on `g`, sets `g.on_error(OnError::Pause)` (default `OnError::Fail`) and `g.success_policy(policy)` with `&mut self`, then returns `g.finish(..)` |

The attribute makes a module of the same name as the function, with:

| Item | Is |
|---|---|
| `x::NAME` | The builder name |
| `x::Input`, `x::fields::<name>()` | The input struct and one field token per input parameter. Only for a builder with input parameters |
| `x::registration()` | `GraphWorkflowBuilderRegistration<x::Input, T>`. Add check cases with `.add_check_case(x::Input { .. })`, then `.register(&mut app)?` |
| `x::register(&mut app)?` | Registers with no check case. Returns `GraphWorkflowBuilder<x::Input, T>` (`GraphWorkflowBuilder<(), T>` for a builder with no input). For a builder with input, `check()` then reports `HRS-027` |
| `x::builder(&rt)?` | The builder in the app of a `TaskRuntime`. `GraphWorkflowBuilderNotFound` when the app does not register it with these types |
| `x::build(&app, fields..)?` | The `GraphWorkflowSpec<T>`. No start |
| `x::start(&app, fields..).await?` | Builds and starts. Returns `GraphWorkflowHandle<T>` |
| `x::node()` | A child graph node (see Sub-Workflows). No `?` |
| `x::handle(&app, run_id)` | The `GraphWorkflowHandle<T>` of a started run. No I/O |

- Put the function at module level. The generated module calls it as
  `super::name`, so a function inside a function body does not compile.
- The module has the name of the function. A function and a task module of
  one scope must not share a name (a task `#[task("x")] fn x` also makes
  `mod x`).
- A builder with no input builds its spec when it registers: register its
  tasks first. A builder with input builds at each start, each child build
  and each check case.
- For a computed name, or an input struct that already exists, use the
  closure form: `app.register_graph_workflow_builder(name, |mut g:
  GraphWorkflowSpecBuilder, input: I| { .. g.finish(node) })`. It returns
  `GraphWorkflowBuilder<I, T>`. For a builder with no input, the closure
  takes `(): ()`.

## `GraphWorkflowSpecBuilder` and `GraphWorkflowSpec`

| Method | Does |
|---|---|
| `g` (the first parameter of the builder function) | A spec builder of the app, with `on_error` FAIL and no node |
| `.task(node)` | Adds a task node. Returns `Result<TypedNodeRef<T>, HorsiesError>`, `T` the task's output type. `HRS-302` when the builder's app does not register the task with the node's input and output types; the node is not added |
| `.graph_workflow(node)` | Adds a child graph node (`x::node()`). Returns `TypedNodeRef<T>`, `T` the child's output type |
| `.on_error(OnError)` | Sets what a failed node does to the workflow. Takes `&mut self` |
| `.success_policy(policy)` | Sets when the workflow succeeds. Takes `&mut self` |
| `.finish(node)` | Sets the node whose result is the workflow's result and checks the spec. `Result<GraphWorkflowSpec<T>, HorsiesError>` |
| `.finish_without_output()` | The same, with no output node. `Result<GraphWorkflowSpec<NoGraphOutput>, HorsiesError>` |

- A node is added after the nodes it references, so a spec has no cycle.
  A reference of another builder is refused (`HRS-006`, `HRS-011`,
  `HRS-012`).
- `GraphWorkflowSpec<T>` is immutable: `name()`, `on_error()`,
  `node_count()`, `node_ids()`, and `key(node_ref)` (the `NodeKey<T>` of a
  node, with its node id as built).
- A node with no `node_id` gets `<workflow name slug>:<index>`.
- `NodeRef` is a reference with no output type. `TypedNodeRef<T>` has
  `untyped()` and converts with `Into<NodeRef>`.

## Task Nodes

`task_name::node()` and `TaskFunction::node()` return a
`TaskNode<T, task_name::Input>` with the input `{}`. The node names its
task and reads no registration. `g.task(node)` gives it the queue
(unless the node names one), the options and the graph context flag of
the task's registration on the builder's app.

| Method | Does |
|---|---|
| `.set(field, value)` | Sets one parameter. Encoded and read back as a send does. `Result<Self, HorsiesError>` |
| `.set_input(input)` | Sets the whole input from a value of `task_name::Input`. `Result<Self, HorsiesError>` |
| `.input_json(text)` | Sets the whole input from one JSON object in the stored form. `Result<Self, HorsiesError>` |
| `.arg_from(field, source)` | Gives the outcome of `source` to a parameter of type `TaskOutcome<S, E>`. The node waits for `source` |
| `.waits_for(node)`, `.waits_for_all(nodes)` | Waits for nodes, with no data |
| `.graph_context_from(nodes)` | Gives the results of these dependencies in the graph context |
| `.node_id(id)` | Unique in the spec, `[A-Za-z0-9_\-:.]`, at most 128 characters |
| `.queue(name)` | Runs on this queue in place of the task's queue |
| `.priority(p)` | 1 (first) to 100 (last), in place of the queue's priority |
| `.allow_failed_dependencies(AllowFailed::All)` | Runs even when a dependency failed |
| `.join_all()` (default), `.join_any()`, `.join_quorum(n)` | When the node becomes ready |
| `.good_until(deadline)` | The task expires when it has not started by then |
| `.key()` | `Option<NodeKey<T>>`: the key when the node has a given node id |

- `set` and `arg_from` take the field tokens of the task's own module:
  `task_name::fields::<name>()`. A token of another task, or a source of
  another output type, is a compile error.
- `E` in `TaskOutcome<S, E>` reads the source's custom codes. `CustomCode`
  reads any custom code as checked text. A source task that declares codes
  and stores a custom code that it does not declare fails the run with
  `WORKER_SERIALIZATION_ERROR`, whatever `E` is.
- The field `S` of `arg_from` must be the source's output type.

Data flow rules:

| Dependency | Default | `allow_failed_dependencies(AllowFailed::All)` |
|---|---|---|
| COMPLETED | Runs with `TaskOutcome::Succeeded(value)` | Same |
| FAILED | The node is SKIPPED | Runs with `TaskOutcome::Failed(error)` |
| SKIPPED | The node is SKIPPED | Runs with `Failed` and the code `UPSTREAM_SKIPPED` |

`arg_from` takes a field of type `TaskOutcome<S, E>`, which has no default.
A node with `join_any()` or `join_quorum(n)` that has an `arg_from` is
refused with `HRS-013`, because such a node can start before a source
ended. Give that node its dependency results through the graph context.

## The Graph Context

A task that takes the context has the attribute `workflow_context` and a
parameter named `workflow_context` of type `GraphContext`. The child of the
worker writes the context into that parameter.

| Method | Returns |
|---|---|
| `workflow_id()` | The workflow's `Uuid` |
| `node_index()` | The index of the task's node |
| `task_name()` | The task name of the node |
| `result_for::<T, E>(&key)` | `Result<TaskOutcome<T, E>, GraphContextError>` |
| `has_result(node_id)` | Whether the context holds the node's result |
| `summary_for(&key)` | `Result<&SubWorkflowSummary, GraphContextError>` of a child graph node |
| `output_for::<T>(&key)` | `Result<Option<T>, GraphContextError>`: the child's output |

- `GraphContextError`: `NodeNotInContext { node_id }` (the node is not in
  `graph_context_from`, or it did not end),
  `ResultDeserializationError { node_id, cause }`,
  `UnknownCustomCode { node_id, cause }`.
- Each node of `graph_context_from` must be a dependency of the node.
- `graph_context_from` on a task without the `workflow_context` attribute is
  refused (`HRS-010`).
- Use a given `node_id` for each context source, and read it with
  `NodeKey::new(id)`.

## Sub-Workflows

A child graph is a registered builder. `x::node()` is its node in the parent.

<!-- rust-check: skip partial -- fetch_report is a task that the file does not define -->
```rust
use horsies::{
    graph_workflow_builder, GraphWorkflowSpec, GraphWorkflowSpecBuilder, HorsiesError,
    NoGraphOutput,
};

#[graph_workflow_builder("region_report")]
fn region_report(
    mut g: GraphWorkflowSpecBuilder,
    region: String,
) -> Result<GraphWorkflowSpec<NoGraphOutput>, HorsiesError> {
    let _fetched = g.task(fetch_report::node().set(fetch_report::fields::region(), region)?)?;
    g.finish_without_output()
}

#[graph_workflow_builder("all_regions")]
fn all_regions(
    mut g: GraphWorkflowSpecBuilder,
) -> Result<GraphWorkflowSpec<NoGraphOutput>, HorsiesError> {
    let _eu = g.graph_workflow(
        region_report::node()
            .set(region_report::fields::region(), "eu".to_owned())?
            .node_id("eu"),
    );
    let _us = g.graph_workflow(
        region_report::node()
            .set_input(region_report::Input { region: "us".to_owned() })?
            .node_id("us"),
    );
    g.finish_without_output()
}
```

`fetch_report` is a task with one parameter `region: String`.

<!-- rust-check: skip partial -- fetch_report is a task that the file does not define -->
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

- `x::node()` makes a `GraphWorkflowNode<x::Input, T>`. A builder with no
  input gives a node with no input. The node has `set`, `set_input`,
  `arg_from`, `waits_for`, `waits_for_all`, `node_id`,
  `allow_failed_dependencies`, `join_all`, `join_any`, `join_quorum` and
  `key`. `builder.node()` of a `GraphWorkflowBuilder` also makes one.
- `#[derive(GraphWorkflowInput)]` on a named-field struct generates one token
  per field that serde reads: `RegionParams::field_region()`. It applies
  `rename` and `rename_all`, and makes no token for a `skip` or
  `skip_deserializing` field. A `flatten` field is a compile error. Use it
  with the closure form, for an input struct that exists already.
- A child graph node is checked at start and at `check()`: the child builder
  must be registered on the app with the node's input and output types
  (`HRS-304`).
- The depth limit of nested children is 32. `check()` reports a nesting
  that reaches it for certain (`HRS-036`) or repeats a builder with the
  same input at once (`HRS-037`). The walk of one root builds at most
  320,000 children (`MAX_CHECK_CHILD_GRAPH_BUILDS`); at the bound it stops
  and reports `HRS-039`.
- A failed child gives its node a `TaskError` whose `sub_workflow()` is the
  `SubWorkflowFailure`.

## Register and Start

Register the tasks first, then the builders. A builder with no input builds
its spec at registration, and `g.task(node)` refuses a task that the app
does not register yet (`HRS-302`).

| Method | Returns |
|---|---|
| `x::register(&mut app)` | `Result<GraphWorkflowBuilder<x::Input, T>, HorsiesError>`. For a builder with input, `check()` then reports `HRS-027` |
| `x::registration().add_check_case(input).register(&mut app)` | The same, with check cases |
| `app.register_graph_workflow_builder(name, closure)` | `Result<GraphWorkflowBuilder<I, T>, HorsiesError>` |
| `GraphWorkflowBuilderRegistration::new(name, closure).add_check_case(input).register(&mut app)` | The closure form with check cases |
| `x::start(&app, fields..)` | Starts the builder through its registration on this app |
| `app.graph_workflow_builder::<I, T>(name)`, `rt.graph_workflow_builder::<I, T>(name)` | The registered builder, with its input and output types. `GraphWorkflowBuilderNotFound` for a name or types that the app does not register |
| `x::builder(&rt)` | The same, from a task body through `TaskRuntime` |
| `x::handle(&app, run_id)`, `builder.handle(run_id)` | The handle of a started workflow. No I/O |

| `GraphWorkflowBuilder<I, T>` | Does |
|---|---|
| `name()` | The builder name |
| `build(input)` | `Result<GraphWorkflowSpec<T>, HorsiesError>` |
| `node()` | A child graph node |
| `start(input)` | Starts a run |
| `start_with_id(input, run_id)` | Starts a run with this id |
| `resend_start(input, &error)` | Starts again after a failed start |
| `handle(run_id)` | The handle of a started run |
| `blocking()` | The blocking form: `start`, `start_with_id`, `resend_start` |

For `I = ()`, pass `()`: `builder.start(()).await`.

```rust
use std::time::Duration;

use horsies::{GraphWorkflowBuilder, Horsies, HorsiesError, TaskOutcome, WaitLimit};

fn register_checkout(
    app: &mut Horsies,
) -> Result<GraphWorkflowBuilder<checkout::Input, String>, HorsiesError> {
    let _charge = charge_order::register(app)?;
    let _receipt = send_receipt::register(app)?;
    let _audit = audit_checkout::register(app)?;
    checkout::registration()
        .add_check_case(checkout::Input {
            order: Order {
                order_id: "check".to_owned(),
                total_cents: 100,
            },
        })
        .register(app)
}

async fn run_checkout(
    builder: &GraphWorkflowBuilder<checkout::Input, String>,
    order: Order,
) -> Result<(), Box<dyn std::error::Error>> {
    let handle = builder.start(checkout::Input { order }).await?;
    match handle.get(WaitLimit::Within(Duration::from_secs(60))).await? {
        TaskOutcome::Succeeded(receipt) => println!("{receipt}"),
        TaskOutcome::Failed(error) => println!("checkout ended with {}", error.code().as_str()),
    }
    Ok(())
}
```

- A start with an id that already exists starts nothing. The core compares
  the start command of the start with the stored one:
  - same name, same start command: the handle of that workflow;
  - same name, another start command: `WORKFLOW_COMMAND_CONFLICT`;
  - the id holds a sub-workflow: `WORKFLOW_COMMAND_CONFLICT`;
  - another name: `WORKFLOW_ID_CONFLICT`;
  - a run started before this release (no stored start command): the
    handle of that workflow, with no compare.
- The start command is the builder name, `on_error`,
  output, success policy, and each top-level node: index, node id, task
  name, input (byte for byte), queue, priority, dependencies, `args_from`,
  `graph_context_from`, `allow_failed_dependencies`, join, `min_success`, task
  options (with `good_until`), retention class and sub-workflow facts. The
  workflow id, the start time, the trace and the pre-built child workflows
  are not in it. A spec that changes between two starts with one id (a
  value from the clock, a deploy) is a conflict. A task retry builds the
  spec again, so the spec of `rt.start_with_id` must be the same on each
  attempt.
- `x::start(&app, ..)` on an app that does not register the builder with
  these types returns `VALIDATION_FAILED` with the cause
  `PreconditionFailed`. Nothing is written. A registration on another app of
  the process does not count.
- With `AppConfig.resend_on_transient_error`, the core runs a retryable start
  failure again with the same workflow id, up to 3 times.
- In a worker child a start goes through the child's producer handle. A
  task that starts a workflow does not wait for it: a wait in a worker
  child is `WaitInsideTask`.
- Register every builder in `main`, so that each process (the worker
  children included) has it.

### `RunStartError`

An enum with one variant per state: `ValidationFailed { message,
workflow_name, workflow_id, cause }`, `IdConflict { message,
workflow_name, workflow_id, existing_workflow_name }`, `CommandConflict {
message, workflow_name, workflow_id }`, `EnqueueFailed {
message, retryable, workflow_name, workflow_id, cause }` and `AsyncContext {
message, workflow_name, workflow_id }`. The methods `code()`, `message()`,
`retryable()`, `workflow_name()`, `workflow_id()` and `failure_cause()` read
every variant. `workflow_id` is the id of the start: the caller's, or the
id minted for it before the checks. The `cause` of `ValidationFailed` is a
`StartRefusalCause`: `Error(WorkflowError)` for a refusal by the engine,
`Check` for a refusal that a check found. The `cause` of `EnqueueFailed` is
the `WorkflowError` that the start met; a failed connect or schema install
is `WorkflowError::Broker`.

| `RunStartErrorCode` | When |
|---|---|
| `ValidationFailed` | Before any I/O: a child graph node of a builder that is not registered on the app with the node's input and output types (`HRS-304`), a build that refused, or a start of a builder that the app does not register |
| `WorkflowIdConflict` | The id belongs to another workflow name. Nothing was written |
| `WorkflowCommandConflict` | The id holds a workflow of the same name that another start command started, or a sub-workflow. Nothing was written. Not retryable |
| `EnqueueFailed` | The connect, the schema install or the start failed. `retryable` is the classification of the cause. A start again with the same id finds the workflow when the commit reply was lost |
| `AsyncContext` | A blocking start (`horsies::blocking`) on a thread that runs a tokio runtime. Nothing was written; `workflow_id` is the id of the start. Not retryable |

`GraphWorkflowBuilder::resend_start(input, &error)` starts again with the
error's `workflow_id`. It takes an `EnqueueFailed` or an `AsyncContext`
error. It refuses with `ValidationFailed` an error with another code and an
error of another workflow name. `start_with_id(input, run_id)` with the
error's id does the same.

## `GraphWorkflowHandle<T>`

| Method | Returns |
|---|---|
| `run_id()` | `Uuid` |
| `get(wait)` | `Result<TaskOutcome<T, CustomCode>, GraphWorkflowReadError>`: waits while the workflow runs, up to `wait`. A `WaitLimit::Within` limit above `MAX_WAIT_LIMIT_MS` is `InvalidInput`, as the first check |
| `result_for::<V, E>(&key)` | `Result<TaskOutcome<V, E>, GraphWorkflowReadError>`: one node, read with its types. Not a wait |
| `status()` | `HandleResult<RunState>` |
| `results()` | `HandleResult<BTreeMap<String, NodeResult>>`: the stored result of each node with a node id |
| `nodes()` | `HandleResult<Vec<GraphNodeInfo>>`: every node in index order |
| `cancel()` | `HandleResult<()>`: cancels the workflow and its descendants. An ended workflow stays as it is |
| `pause()` | `HandleResult<bool>`: `true` when a RUNNING workflow paused |
| `resume()` | `HandleResult<bool>`: `true` when a PAUSED workflow resumed. The owed children build from the app's registered builders |

- `get` reads custom codes as checked text (`CustomCode`), because a workflow
  holds the codes of many tasks. A FAILED, CANCELLED or EXPIRED workflow
  is `Failed` with its stored error, or the code of its status. A PAUSED
  workflow is `Failed` with `RUN_PAUSED`; a resume can continue it.
- A workflow with no output node returns `GraphWorkflowSpec<NoGraphOutput>`
  (`g.finish_without_output()`). `get` gives `Succeeded(NoGraphOutput)` or the stored error; the node
  outcomes are not in it. `results()`, `nodes()` and `result_for()` give the
  value of each node.
- A child graph node of a child with no output node reads as the value
  `NoGraphOutput` (the stored `Ok(null)`); another stored value does not
  read.
- `NodeResult` is `Outcome(TaskOutcome<JsonText, CustomCode>)` or
  `Unreadable { cause }`.
- `GraphNodeInfo` has `node_id`, `index`, `name`, `status`
  (`GraphNodeStatus`), `result`, `started_at`, `completed_at`,
  `child_run_id`, `child_run_summary`.

| `GraphWorkflowReadError` | Code | When |
|---|---|---|
| `WaitTimeout { run_id }` | `WAIT_TIMEOUT` | The workflow had not ended when the limit passed |
| `RunNotFound { run_id }` | `RUN_NOT_FOUND` | No workflow has the id |
| `NodeNotFound { run_id, node_id }` | `NODE_NOT_FOUND` | `result_for`: the workflow has no node of the id. The same id gives the same error on every read |
| `ResultNotReady { run_id, node_id }` | `RESULT_NOT_READY` | `result_for`: the node exists and stores no result yet |
| `ResultDeserializationError { run_id, cause }` | `RESULT_DESERIALIZATION_ERROR` | The stored value does not read with the handle's types |
| `UnknownCustomCode { run_id, cause }` | `UNKNOWN_CUSTOM_CODE` | The stored custom code is not a code of `E` |
| `InvalidInput { run_id, cause }` | `INVALID_INPUT` | `get`: the `Within` limit is above `MAX_WAIT_LIMIT_MS` (4,294,967,295 ms); `cause` is `WaitLimitRefused`. The first check, before any statement |
| `WaitInsideTask { message }` | `WAIT_INSIDE_TASK` | A wait in a worker child. Nothing was read |
| `AsyncContext { message }` | `ASYNC_CONTEXT` | A blocking `get` or `result_for` on a thread that runs a tokio runtime. Nothing was read |
| `DatabaseError { database_code, message, retryable }` | `DATABASE_ERROR` | The database or the connection failed; `database_code` is the handle code of the failed operation. From `result_for`, the message names the node: `DB query failed for result_for node <node_id> in workflow <id>: <cause>` |

`RunHandleError` (from `status`, `results`, `nodes`, `cancel`,
`pause`, `resume`) is an enum with one variant per state; every variant
has `message` and `workflow_id`, and `DatabaseOperationFailed` has `retryable`.
`DatabaseOperationFailed`, `StoredDataInvalid` and `ResumeRecoveryFailed` carry
their `cause`, the `WorkflowError`. A failure's message starts with the
operation's label: `Status failed for workflow <id>: <cause>`.
The methods `code()`, `message()`, `retryable()`, `workflow_id()` and
`failure_cause()` read every variant. The operations document these codes: `WorkflowNotFound`, `DatabaseOperationFailed`,
`StoredDataInvalid` (`status`, `nodes`, `resume`), and
`ResumeRecoveryFailed` (`resume` committed and the work after it failed:
the workflow is RUNNING). A blocking form (`handle.blocking()`) on a thread
that runs a tokio runtime is `AsyncContext`, and nothing ran.


## Success Policy and `on_error`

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

- The workflow succeeds when one case has every required node COMPLETED.
- `optional` is declarative: it records which nodes may fail, and it has
  no runtime effect. A node that no case requires does not change the
  result, with or without `optional`.
- `OnError::Fail` (default): a failed node fails the workflow after the DAG
  resolves. `OnError::Pause`: a failed node pauses the workflow;
  `handle.resume()` continues it.

## Statuses

| `RunState` | `GraphNodeStatus` |
|---|---|
| `Pending`, `Running`, `Completed`, `Failed`, `Paused`, `Cancelled`, `Expired` | `Pending`, `Ready`, `Enqueued`, `Running`, `Completed`, `Failed`, `Skipped` |

`JoinType`: `All`, `Any`, `Quorum { min_success }` (1 to the node's
dependencies).

## Check Cases of a Builder With Input

`check()` builds each builder with no input. A builder with input has no
spec to build until it gets an input. Register at least one check case for
it: `check()` and the worker start report a builder with input and no check
case (`HRS-027`).

<!-- rust-check: skip partial -- fetch_report is a task that the file does not define -->
```rust
use horsies::{
    graph_workflow_builder, GraphWorkflowSpec, GraphWorkflowSpecBuilder, Horsies, HorsiesError,
};

#[graph_workflow_builder("region_fetch")]
fn region_fetch(
    mut g: GraphWorkflowSpecBuilder,
    region: String,
) -> Result<GraphWorkflowSpec<String>, HorsiesError> {
    let fetched = g.task(fetch_report::node().set(fetch_report::fields::region(), region)?)?;
    g.finish(fetched)
}

fn register_region_checks(app: &mut Horsies) -> Result<(), HorsiesError> {
    let _builder = region_fetch::registration()
        .add_check_case(region_fetch::Input { region: "eu".to_owned() })
        .add_check_case(region_fetch::Input { region: "us".to_owned() })
        .register(app)?;
    Ok(())
}
```

`check()` builds and checks a spec from each case, and walks the child
graphs of that spec. For an input that an `arg_from` gives at run time, the
case holds the dependency result: `TaskOutcome::Succeeded(..)` or
`TaskOutcome::Failed(..)`. For the closure form, use
`GraphWorkflowBuilderRegistration::new(name, closure).add_check_case(input)`.
A task body that builds the same spec at run time gets its builder from
`region_fetch::builder(&rt)?`.

## Validation Codes

| Code | Refusal |
|---|---|
| `HRS-004` | Two nodes with one node id |
| `HRS-006`, `HRS-011`, `HRS-012` | A reference of another builder (dependency, output, success policy) |
| `HRS-010` | `graph_context_from` on a task without `workflow_context` |
| `HRS-013` | A quorum outside 1 to the node's dependencies, or `arg_from` on an `any` or quorum join |
| `HRS-019` | A key of the input that binds to no parameter, or a member name of the engine (`__h_...`, `__horsies_...`) |
| `HRS-020` | A missing parameter |
| `HRS-021` | A parameter that both `set` and `arg_from` give |
| `HRS-026` | An input that is not a JSON object |
| `HRS-027` | `check()`: a builder with input and no check case |
| `HRS-031` | A value that does not encode, does not read back, or has another type; a key that binds to no field, or a field with no value, inside the value of a parameter |
| `HRS-034` | A priority outside 1 to 100 |
| `HRS-036`, `HRS-037` | A child graph nesting that reaches the depth limit, or repeats at once |
| `HRS-039` | The nesting walk of one root reached its bound of 320,000 child builds |
| `HRS-302` | `g.task(node)`: the builder's app does not register the task, or registers it with another input or output type. The node is not added |
| `HRS-303` | A builder name that another registered builder has |
| `HRS-304` | At start and at check: a child graph node of a builder that the app does not register with the node's input and output types |

## Common Pitfalls

**Do not wait for a workflow in a task body.** `handle.get(..)` in a worker
child is `WaitInsideTask`. Start the workflow and return, or make the
waiting work a node of the workflow.

**Give a builder with input no side effects.** The engine builds it at each
start, each child build and each check case.

**Register the tasks before the builders.** A builder with no input builds
at registration, and `g.task(node)` refuses a task that the app does not
register yet (`HRS-302`).

**Put the builder function at module level.** The generated module calls
`super::name`. A function inside a function body does not compile.

**Start a builder on the app that registers it.** A spec builder resolves
its task nodes against its own app. Two apps in one process share no
registration.

**Use the context for an `any` or quorum join.** `arg_from` on such a node
is `HRS-013`.

## All Key Imports

```rust
use horsies::{
    // Builders and specs
    graph_workflow_builder, GraphWorkflowBuilder, GraphWorkflowBuilderRegistration,
    GraphWorkflowBuilderNotFound, GraphWorkflowSpec, GraphWorkflowSpecBuilder, OnError,
    SuccessPolicy, SuccessCase, NoGraphOutput,
    // Nodes
    TaskNode, GraphWorkflowNode, NodeRef, TypedNodeRef, NodeKey, InputField, JoinType,
    GraphWorkflowInput,
    // Context
    GraphContext, GraphContextError, SubWorkflowSummary, WorkflowMetadata,
    // Starts
    RunStartError, RunStartErrorCode,
    // Handle
    GraphWorkflowHandle, GraphWorkflowReadError, NodeResult, GraphNodeInfo, RunState,
    GraphNodeStatus, RunHandleError, RunHandleErrorCode, HandleResult,
    TaskOutcome, CustomCode, WaitLimit,
};
```
