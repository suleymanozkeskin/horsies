# horsies — Workflows

Detailed reference for building, starting, and managing workflow DAGs.
Covers spec construction, node types, handle operations, failure semantics, and validation.

## GraphWorkflowSpec Construction

Every graph comes from a registered builder: a function that returns `app.graph_workflow(...)`.

### Builder — `@app.graph_workflow_builder("name")`

<!-- check: skip partial -- uses names that the page does not define -->
```python
@app.graph_workflow_builder("etl_pipeline")
def etl_pipeline(*, source: str, limit: int = 100) -> GraphWorkflowSpec[SaveResult]:
    fetch = fetch_data.node(node_id="fetch")(source=source)
    process = process_data.node(node_id="process")(data=from_node(fetch), limit=limit)
    save = save_result.node(node_id="save")(result=from_node(process))
    return app.graph_workflow(nodes=[fetch, process, save], output=save, on_error=OnError.FAIL)

spec = etl_pipeline.build(source="warehouse")
```

- The decorator registers the builder on the app under its name and returns a `GraphWorkflowBuilder[P, T]`. `P` is the parameters of the function. `T` is the output type of the spec.
- The name is required. An empty name raises HRS-001. A second builder with the same name on one app raises HRS-303 (`RegistryError`). A module imported again registers the same builder without an error.
- Parameters are keyword-only and typed with wire types. A positional, `*args` or `**kwargs` parameter raises HRS-026. A missing annotation or a banned type raises HRS-031. Both are raised at decoration time.
- `builder.build(**inputs)` runs the function and returns the spec. The spec takes the name of the builder. The type checker checks the inputs against the parameters.
- The function must build the spec from its parameters only: no network, database or file-system calls, and no sleep. Put that work in an upstream `TaskNode`, and pass its result with `args_from`.
- The function must return a fresh spec from `app.graph_workflow(...)` per call. A cached spec, or a return value that is not a `GraphWorkflowSpec`, raises HRS-029.
- `app.graph_workflow(...)` outside a running builder raises HRS-030.
- The return annotation `-> GraphWorkflowSpec[T]` must match the output node. With no `output`, declare `-> GraphWorkflowSpec[NoGraphOutput]`. A mismatch, or an undeclared or `Any` return without `output`, raises HRS-025.
- Spec and all nodes are **frozen** (immutable) after construction.

A factory function may register builders. Each name registers once.

### `app.graph_workflow(...)`

<!-- check: skip elided -- pseudo-code or a signature, not valid Python -->
```python
spec = app.graph_workflow(
    *,
    nodes: list[TaskNode[Any] | GraphWorkflowNode[Any]],
    output: TaskNode[OutT] | GraphWorkflowNode[OutT] | None = None,
    on_error: OnError = OnError.FAIL,
    success_policy: SuccessPolicy | None = None,
) -> GraphWorkflowSpec[OutT] | GraphWorkflowSpec[NoGraphOutput]
```

- There is no `name` parameter. The spec takes the name of the running builder.
- When `output` is provided: returns `GraphWorkflowSpec[OutT]` typed to that node's ok-type.
- When `output=None`: returns `GraphWorkflowSpec[NoGraphOutput]`. On success `handle.get()` returns `Ok(Succeeded(NoGraphOutput()))`. The value of each node comes from `handle.results()`, `handle.nodes()` or `handle.result_for(node)`.
- Resolves queue/priority for each `TaskNode` using app config. A queue that is not in app config raises HRS-103 (`CUSTOM` mode) or HRS-200 (`DEFAULT` mode).
- Attaches broker and `resend_on_transient_error` from app config automatically.

A `GraphWorkflowSpec(...)` built directly has `broker=None` and no bound queue or priority on its `TaskNode` items. Its start returns `VALIDATION_FAILED` with HRS-030: a builder did not build it.

- `start()` returns `DATABASE_NOT_CONFIGURED` only when `broker` is `None`.
- With `broker=` passed, the start runs the checks. Each top-level `TaskNode` must have `queue` and `priority` set. If one is `None`, `start()` returns `VALIDATION_FAILED` with `HRS-014` (queue) or `HRS-015` (priority).

### Builder inputs of a child graph

<!-- check: skip partial -- uses names that the page does not define -->
```python
@app.graph_workflow_builder("child_pipeline")
def child_pipeline(*, source_url: str) -> GraphWorkflowSpec[ProcessedData]:
    fetch = TaskNode(function=fetch_raw, kwargs={"source_url": source_url})
    process = TaskNode(function=process_data, waits_for=[fetch], args_from={"raw": fetch})
    return app.graph_workflow(nodes=[fetch, process], output=process)

# In a parent graph. The engine runs the builder when this node becomes ready.
child = child_pipeline.node(node_id="child")(source_url="https://...")
call = child_pipeline.call(source_url="https://...")  # builder and inputs; starts nothing
```

- A parameter of the builder takes an `args_from` value as `TaskOutcome[T, TaskError]`. A key that is also a static input fails the node.
- Each parameter crosses the wire, so it follows the rules of a task signature.

### Check — `builder.add_check_case(**inputs)`

Registers inputs for `horsies check`:

<!-- check: skip partial -- uses names that the page does not define -->
```python
@app.graph_workflow_builder("regional_workflow")
def regional_workflow(*, region: str) -> GraphWorkflowSpec[Report]:
    ...

regional_workflow.add_check_case(region="us-east")
regional_workflow.add_check_case(region="eu-west")
```

- `horsies check` builds every registered builder under send suppression (no tasks enqueued).
- A builder with no required parameter and no case is built once with no inputs.
- A builder with a required parameter and no case raises HRS-027. A case with an unknown or missing key raises HRS-028. A non-horsies exception in the function raises HRS-029.

## TaskNode

<!-- check: skip partial -- uses names that the page does not define -->
```python
@dataclass
class TaskNode(Generic[OkT]):
    function: TaskFunction[Any, OkT] | AsyncTaskFunction[Any, OkT]  # required
    kwargs: Mapping[str, Any] = {}                                 # static task kwargs (JSON-serializable)
    waits_for: Sequence[TaskNode[Any] | GraphWorkflowNode[Any]] = [] # dependencies
    args_from: Mapping[str, TaskNode[Any] | GraphWorkflowNode[Any]] = {}  # inject upstream TaskOutcome
    graph_context_from: Sequence[TaskNode[Any] | GraphWorkflowNode[Any]] | None = None
    queue: str | None = None                  # override @task decorator queue
    priority: int | None = None               # 1 (highest)..100 (lowest); outside raises HRS-034 at build
    allow_failed_dependencies: AllowFailedDependencies = AllowFailed.NONE
    join: Literal['all', 'any', 'quorum'] = 'all'
    min_success: int | None = None            # required when join='quorum'
    good_until: datetime | None = None        # task expiry deadline; naive raises HRS-035 at build
    node_id: str | None = None                # auto-assigned if None
    # Assigned by GraphWorkflowSpec:
    index: int | None = None                  # position in DAG (0-based)
```

Properties: `.task_name` → `function.task_name`, `.key()` → `NodeKey[OkT]`.

**Auto-assigned `node_id` format:**
- In a builder: `"{node_id_from_text(builder_name)}:{index}"` (e.g., `"etl_pipeline:0"`)
- Explicit: must match `[A-Za-z0-9_\-:.]+`, max 128 chars.

### Set `node_id` explicitly

Set `node_id` on every node. The docs site recommends it too.

- An auto-assigned id in a builder is `{node_id_from_text(name)}:{index}`. It changes when you reorder or insert tasks.
- The id is the key of `handle.results()`, the lookup key of `result_for()`, and `GraphNodeInfo.node_id`.
- An explicit id stays the same through reorders and renames.

<!-- check: skip partial -- uses names that the page does not define -->
```python
fetch = fetch_rows.node(node_id="fetch")(source="warehouse")
```

**Import cycle with `result_for(node)`.** A node lives inside the builder function. A task that needs the node of a builder must import the builder module. The builder module imports the task module for `function=`. The two modules import each other.

`result_for()` accepts a `NodeKey` and looks up the result by `node_id`. Build the key from the explicit id string. The task module then does not import the workflow module.

```python
from horsies import (
    Err,
    Failed,
    NodeKey,
    Ok,
    Result,
    Succeeded,
    TaskError,
    GraphContext,
)

FETCH_NODE_ID = "fetch"  # shared constant; the workflow passes it to node_id=


@app.task("summarize_rows")
def summarize_rows(
    *,
    graph_context: GraphContext | None = None,
) -> Result[int, TaskError]:
    if graph_context is None:
        return Err(TaskError(code="NO_CONTEXT", message="graph_context is missing"))
    match graph_context.result_for(NodeKey[list[int]](FETCH_NODE_ID)):
        case Succeeded(rows):
            return Ok(sum(rows))
        case Failed(error):
            return Err(error)
```

- The key's type argument (`list[int]`) is not checked against the node. Keep it equal to the node's `TaskNode[T]`.
- The node must be in `graph_context_from`. A node with an id that is not in the context raises `NodeNotInContext` (`ContractCode.NODE_NOT_IN_CONTEXT`); a node with no `node_id` raises `GraphContextMissingId` (`ContractCode.GRAPH_CONTEXT_MISSING_ID`).
- `NodeKey("fetch")` for an id that no node has also raises `NodeNotInContext`. Keep the id in one shared constant.

## GraphWorkflowNode

A child graph node. Make it with `builder.node(node_id=...)(**inputs)`.

<!-- check: skip partial -- uses names that the page does not define -->
```python
@dataclass
class GraphWorkflowNode(Generic[OkT]):
    builder: GraphWorkflowBuilder[..., OkT]        # registered builder of the child
    kwargs: Mapping[str, Any] = {}                 # inputs of the builder
    waits_for: Sequence[TaskNode[Any] | GraphWorkflowNode[Any]] = []
    args_from: Mapping[str, TaskNode[Any] | GraphWorkflowNode[Any]] = {}
    graph_context_from: Sequence[TaskNode[Any] | GraphWorkflowNode[Any]] | None = None
    join: Literal['all', 'any', 'quorum'] = 'all'
    min_success: int | None = None
    allow_failed_dependencies: AllowFailedDependencies = AllowFailed.NONE
    node_id: str | None = None
    index: int | None = None
```

Differences from `TaskNode`:
- No `function`, `queue`, `priority`, `good_until` fields.
- Property `.builder_name` → `builder.name`, in place of `TaskNode.task_name`.
- `kwargs` are the inputs of the builder. The engine runs `builder.build(**kwargs)` at execution time.
- `args_from` injects the upstream `TaskOutcome` into the inputs of the builder.
- The node follows the child's output: child COMPLETED with a `Succeeded` output → node COMPLETED with that output; child COMPLETED with a `Failed` output → node FAILED with that error (see SuccessPolicy / SuccessCase); child FAILED → node FAILED with `ChildRunFailure`.
- Outputless child (`-> GraphWorkflowSpec[NoGraphOutput]`, no `output`): the parent node completes with `Succeeded(NoGraphOutput())`. `NoGraphOutput` is not `None`: a child whose output node returns `None` gives `Succeeded(None)`. A task parameter that receives the node is `TaskOutcome[NoGraphOutput, TaskError]`. A top-level `handle.get()` of an outputless workflow gives the same `Succeeded(NoGraphOutput())`.
- A raise in the child start stops in the reaper's recovery, and the recovery limit bounds it (see Failure Semantics).
- An exception in the builder function fails the node with `RUN_ENQUEUE_FAILED`. The child start parses the task options of each child root and of each child task with `good_until`. Options that do not parse (the `task_options_json` of the task function changed after registration) are a defect: the child start raises `SerializationError` and its transaction rolls back, as in the workflow start transaction.
- The child start encodes and serializes the kwargs of each child node. Spec construction in the builder already encoded and decoded them (a value that does not fit is `GRAPH_INPUT_NOT_SERIALIZABLE`, and the node fails with `RUN_ENQUEUE_FAILED`), so a refusal at the child start is a defect: it raises `SerializationError` and the transaction rolls back.

## NodeFactory / `.node()` — Two-Step Builder

<!-- check: skip partial -- uses names that the page does not define -->
```python
# Step 1: workflow options → NodeFactory
factory = my_task.node(
    waits_for=[dep_a],
    args_from={"data": dep_a},
    queue="critical",
    # ... all workflow options
)

# Step 2: task kwargs → TaskNode (type-checked against task signature)
node = factory(extra_arg="value")
```

Step 1 sets workflow options (keyword-only). Step 2 passes task kwargs with type checking.

## Starting a Workflow

`start()` / `start_async()` return `WorkflowStartResult[GraphWorkflowHandle[T]]`:

```python
match spec.start():
    case Ok(handle):
        result = handle.get(wait_ms=30_000)
    case Err(RunStartEnqueueFailed(retryable=True) as err):
        match spec.resend_start(err):
            case Ok(handle): ...
            case Err(retry_err): ...  # give up
    case Err(err):
        raise RuntimeError(f"[{err.code}] {err.message}")
```

### RunStartError

`RunStartError` is a union with one frozen variant per `RunStartErrorCode` member. Every variant has `code`, `message`, `retryable`, `workflow_name` and `workflow_id` (the id that this start used, minted when the caller gave none). Match on the variant.

| Variant | `code` | Other fields | `retryable` |
|---|---|---|---|
| `RunStartDatabaseNotConfigured` | `DATABASE_NOT_CONFIGURED` | – | `False` |
| `RunStartValidationFailed` | `VALIDATION_FAILED` | `cause: BaseException \| NoCause` | `False` |
| `RunStartIdConflict` | `WORKFLOW_ID_CONFLICT` | `existing_workflow_name: str` | `False` |
| `RunStartCommandConflict` | `WORKFLOW_COMMAND_CONFLICT` | – | `False` |
| `RunStartEnqueueFailed` | `ENQUEUE_FAILED` | `cause: BaseException` | the core's classification |
| `RunStartAsyncContext` | `ASYNC_CONTEXT` | – | `False` |

### RunStartErrorCode

<!-- members: RunStartErrorCode -->
| Code | Retryable | When |
|---|---|---|
| `DATABASE_NOT_CONFIGURED` | No | `spec.start()` called without broker |
| `VALIDATION_FAILED` | No | A start check (`GraphWorkflowValidationError`) refused the start, or a retry of another workflow's error. Any other exception in the start checks is a defect and propagates. In the start transaction, an exception that is not a database or driver error is a defect and propagates, also a `SerializationError` |
| `WORKFLOW_ID_CONFLICT` | No | The workflow id exists for another workflow name; nothing was written — use another id |
| `WORKFLOW_COMMAND_CONFLICT` | No | The workflow id holds a workflow of the same name that another start command started, or a sub-workflow; nothing was written — send the same start command, or use another id |
| `ENQUEUE_FAILED` | Maybe | Schema init or the start transaction failed with a database or driver error; any other exception in the start transaction propagates |
| `ASYNC_CONTEXT` | No | Sync `spec.start()` / `resend_start()` called on a thread that runs an event loop; nothing was written — call `await spec.resend_start_async(err)` |
| `RELEASE_LINE_NEWER` | No | The database admits a newer release line than this build's; nothing was written — a build of the database's line starts it |
| `RELEASE_LINE_SUPERSEDED` | No | An advance away from this build's line (`to_line`) is migrating; nothing was written — a build of the new line starts it |
| `RELEASE_LINE_NOT_YET_ADVANCED` | Yes | The database does not admit this build's release line yet; nothing was written — `resend_start` succeeds after the advance settles |
| `RELEASE_LINE_MIGRATION_FAILED` | No | An advance migration failed with a permanent SQLSTATE, and `horsies upgrade` recorded it; nothing was written — fix the cause that `version`, `sqlstate` and `failure` name, then run `horsies upgrade` with a build of `to_line` |

### Retry

`resend_start()` / `resend_start_async()` take `WorkflowStartResendable` = `RunStartEnqueueFailed | RunStartAsyncContext | RunStartReleaseLineNotYetAdvanced` and start again with the error's `workflow_id`. Another variant is a type error and fails an assertion at run time. An error of another workflow returns `Err(RunStartValidationFailed)`. The resend methods refuse `RunStartCommandConflict` and `RunStartIdConflict`.

### Start with an existing `workflow_id`

The core compares the start command of the start with the stored one:

- Same name, same start command: `Ok(handle)` of the existing workflow; nothing written.
- Same name, another start command: `Err(RunStartCommandConflict)`; nothing written.
- Another name: `Err(RunStartIdConflict)`; nothing written.
- The id holds a sub-workflow: `Err(RunStartCommandConflict)`.
- A run started before this release (no stored start command): `Ok(handle)`, no compare.
- A row that retention deleted: a new workflow starts.

The start command is the workflow name, `on_error`, output, success policy, and each top-level node: index, `node_id`, task name, kwargs (byte for byte), queue, priority, dependencies, `args_from`, `graph_context_from`, `allow_failed_dependencies`, join, `min_success`, task options (with `good_until`), retention class, sub-workflow facts. Not in it: `workflow_id`, `sent_at`, trace, `resend_on_transient_error`, pre-built child workflows. A value that changes per call (a `good_until` from now, a timestamp kwarg, a changed spec after a deploy) makes each repeat a conflict. `resend_start` rebuilds the same spec, so a committed first attempt comes back as the existing handle. See `/horsies/guides/start-workflow-once/`.

### Auto-retry

`resend_on_transient_error=True` on `AppConfig` retries transient `ENQUEUE_FAILED` up to 3 times with exponential backoff (200ms–2s cap). This is infra retry, not execution retry.

## GraphWorkflowHandle

Obtained from `spec.start()`, or from `app.workflow_handle(workflow_id)` to reconnect to an existing workflow by ID.

```python
handle.workflow_id  # uuid.UUID — the workflow's id; str(handle.workflow_id) is its canonical text
```

### Reconnecting to an Existing Workflow

`GraphWorkflowHandle` is a `@dataclass` with `workflow_id: uuid.UUID` and `broker: PostgresBroker`; pyright refuses a `str` id. To reconnect to a workflow whose id you have as text (from a database, an HTTP request, or a previous session), parse it once with `app.workflow_handle(workflow_id)`. The handle reads through the broker of the app:

- `Ok(handle)`: the text is a UUID in any spelling that `uuid.UUID` accepts (upper case, braces, `urn:uuid:`, no hyphens); `handle.workflow_id` is the UUID. Nothing is read.
- `Err(WorkflowHandleInvalidWorkflowId)`: the text is not a UUID. Fields: `message`, `workflow_id_text` (the text as given), `cause` (the `ValueError` of `uuid.UUID`). No handle is built. It is not a `RunHandleError` variant.

```python
from horsies import Err, Ok

match app.workflow_handle("3c9e1f4a-6b2d-4c58-8e71-0a1b2c3d4e5f"):
    case Ok(ok_value=handle):
        status = handle.status()       # queries DB by workflow_id
        result = handle.get()          # waits for completion
    case Err(err_value=invalid):
        print(invalid.message)         # the text is not a UUID
```

All handle methods (`status`, `get`, `result_for`, `cancel`, `pause`, `resume`, `results`, `nodes`) work identically whether the handle came from `spec.start()` or `app.workflow_handle()`. If the `workflow_id` does not exist, `get` and `result_for` return `Err(ReadRunNotFound(...))`. The other methods return `Err(RunHandleNotFound)`. `pause_workflow()`, `resume_workflow()` and their `*_async` forms take the `uuid.UUID` too. The `workflow_id` of every handle error class is the canonical text of the UUID.

### Return types

| Methods | Return type | A failure |
|---|---|---|
| `status`, `cancel`, `pause`, `resume`, `results`, `nodes` | `HandleResult[T]` = `Result[T, RunHandleError]` | `Err(RunHandleError)` |
| `get`, `result_for` | `ReadResult[T, TaskError]` = `Ok[Succeeded[T]] \| Ok[Failed[TaskError]] \| Err[ReadError]` | `Err(ReadError)`: the read gave no outcome |

The `*_async` forms have the same return types. Read `get` and `result_for` with one `match`. `Ok(Failed(task_error))` holds the error of the workflow or of the node: `task_error.code` names it (for example `RUN_FAILED`, `RUN_PAUSED`). `Err(read_error)` is a read that gave no outcome. `ReadError` is a closed union of frozen classes, one per catalog code, each with `code` and `message`.

```python
from horsies import Err, Failed, Ok, Succeeded, GraphWorkflowHandle


def report_total(workflow: GraphWorkflowHandle[int]) -> None:
    match workflow.get(wait_ms=30_000):
        case Ok(Succeeded(total)):
            print(f"total: {total}")
        case Ok(Failed(task_error)):
            print(f"failed: {task_error.code} {task_error.message}")
        case Err(read_error):
            print(f"not read: {read_error.code} {read_error.message}")
```

### All methods

<!-- check: skip elided -- pseudo-code or a signature, not valid Python -->
```python
# Status
def status(self) -> HandleResult[RunState]
async def status_async(self) -> HandleResult[RunState]

# Get — blocking poll until terminal or paused
def get(self, wait_ms: int | None = None) -> ReadResult[OutT, TaskError]
async def get_async(self, wait_ms: int | None = None) -> ReadResult[OutT, TaskError]

# Single-node result — non-blocking, single DB query
def result_for(self, node: TaskNode[OkT] | NodeKey[OkT]) -> ReadResult[OkT, TaskError]
async def result_for_async(self, node: TaskNode[OkT] | NodeKey[OkT]) -> ReadResult[OkT, TaskError]

# All outcomes keyed by node_id. Ok({}) before any node has a result;
# Err(RunHandleNotFound) when no workflow has the id.
def results(self) -> HandleResult[dict[str, TaskOutcome[Any, TaskError]]]
async def results_async(self) -> HandleResult[dict[str, TaskOutcome[Any, TaskError]]]

# Task info list. Err(RunHandleNotFound) when no workflow has the id.
def nodes(self) -> HandleResult[list[GraphNodeInfo]]
async def nodes_async(self) -> HandleResult[list[GraphNodeInfo]]

# Cancel — idempotent, no-op if already terminal
def cancel(self) -> HandleResult[None]
async def cancel_async(self) -> HandleResult[None]

# Pause — ACTIVE → PAUSED
def pause(self) -> HandleResult[bool]    # Ok(True)=paused, Ok(False)=no-op
async def pause_async(self) -> HandleResult[bool]

# Resume — PAUSED → ACTIVE
def resume(self) -> HandleResult[bool]   # Ok(True)=resumed, Ok(False)=no-op
async def resume_async(self) -> HandleResult[bool]
```

**Pause has two paths per node.** A node whose task is still `PENDING` moves
nothing. A node whose task is already `CLAIMED` has that claim abandoned: the
task row terminalizes as `CANCELLED` with a message naming the pause and, like
every terminal task, its record moves to the task-history archive; the node
returns to `READY` with its task id cleared, and resume enqueues a **fresh**
task row. Nodes already executing are never interrupted. History records
appearing during a pause are expected, not a fault.

### `get()` semantics

- Polls via PostgreSQL `LISTEN` on `horsies_run_done` channel, with 1-second polling fallback.
- `COMPLETED` → returns `Ok(Succeeded(value))` with the output node's value. With no `output` it returns `Ok(Succeeded(NoGraphOutput()))`; `results()`, `nodes()` and `result_for(node)` give the node values. With a success case that does not require the output node: a `SKIPPED` output node → `Ok(Failed(task_error))` with `OutcomeCode.RUN_OUTPUT_SKIPPED`, and a `FAILED` output node → `Ok(Failed(task_error))` with that node's error. A `COMPLETED` row whose result is NULL or empty → `Err(ReadResultDeserializationError(...))`: the library always stores a result with `COMPLETED`.
- `FAILED` / `CANCELLED` → returns `Ok(Failed(task_error))`: the stored error, or `OutcomeCode.RUN_FAILED` / `RUN_CANCELLED` when the error is NULL (no error is stored). An empty stored error → `Err(ReadResultDeserializationError(...))`.
- `EXPIRED` → returns `Ok(Failed(task_error))` with `OutcomeCode.RUN_EXPIRED`. The error `data` holds the policy name and the age.
- A stored error that is not JSON, is JSON but not an object, or does not decode as a `TaskError` → `Err(ReadResultDeserializationError(...))`, with the cause in the message. Any other exception in the decode is a defect and propagates.
- The workflow row is removed after `get()` read its terminal status, also `COMPLETED` (retention) → `Err(ReadRunNotFound(...))`.
- A status read that fails: no workflow has the id → `Err(ReadRunNotFound(...))`; a database failure or a stored status that does not parse → `Err(ReadDatabaseError(...))`.
- `PAUSED` → returns immediately with `Ok(Failed(task_error))` with `OutcomeCode.RUN_PAUSED`.
- Timeout → returns `Err(ReadWaitTimeout(...))`. The workflow can still end; a later `get()` can read its outcome.

### `result_for()` semantics

Non-blocking single DB query. Returns `Err(ReadRunNotFound(...))` if no workflow has the id of the handle, `Err(ReadNodeNotFound(...))` if the workflow has no node of the node id (the same id gives the same error on every read), and `Err(ReadResultNotReady(...))` if the node exists and has no result yet. A node of a source that this process does not register reads its stored error as a `Failed` outcome; a stored value needs the registered type, so it is `Err(ReadResultDeserializationError(...))`. Always call `handle.get()` first to wait for completion. A node with no `node_id` returns `Err(ReadGraphContextMissingId(...))`.

### RunHandleError / RunHandleErrorCode

`RunHandleError` is a union with one frozen variant per `RunHandleErrorCode` member other than `INVALID_RUN_ID`. Every variant has `code`, `message`, `retryable` and `workflow_id`. Match on the variant; a read of `cause` needs the match first. Any other exception, for example a defect in `pause_workflow_async()` or `resume_workflow_async()`, propagates.

<!-- members: RunHandleErrorCode -->
| Code | Variant | Other fields | Retryable | After the failure |
|---|---|---|---|---|
| `RUN_NOT_FOUND` | `RunHandleNotFound` | – | No | No workflow has this id; nothing changed |
| `DATABASE_OPERATION_FAILED` | `RunHandleDatabaseOperationFailed` | `cause: BaseException` | the core's classification | A read changed nothing; `cancel`, `pause` and `resume` before its commit rolled back, or the commit outcome is unknown |
| `STORED_DATA_INVALID` | `RunHandleStoredDataInvalid` | `cause: BaseException` | No | A stored workflow status or subworkflow summary does not parse; nothing changed, a repeat returns the same error |
| `RESUME_RECOVERY_FAILED` | `RunHandleResumeRecoveryFailed` | `cause: BaseException` | No | `resume` committed and the recovery pass after the commit failed; the workflow is `RUNNING`, the worker reaper runs the same pass, a repeated `resume` returns `Ok(False)` |
| `ASYNC_CONTEXT` | `RunHandleAsyncContext` | – | No | A sync handle method or `pause_workflow` / `resume_workflow` called on a thread that runs an event loop; nothing ran — call the `*_async` form (sync `get()` / `result_for()` return `Err(ReadAsyncContext(...))` instead) |
| `INVALID_RUN_ID` | `WorkflowHandleInvalidWorkflowId` | `workflow_id_text: str`, `cause: BaseException` | No | The workflow id text of `Horsies.workflow_handle(workflow_id)` is not a UUID; no handle was built, the same text is refused again; not in the `RunHandleError` union |

```python
from horsies import Err, RunHandleResumeRecoveryFailed, Ok

match handle.resume():
    case Ok(True):
        ...  # resumed
    case Ok(False):
        ...  # not PAUSED; nothing changed
    case Err(RunHandleResumeRecoveryFailed()):
        ...  # resumed; the recovery pass failed and the reaper runs it again
    case Err(err):
        print(f"[{err.code}] {err.message}")
```

## Enums

### RunState

```
ACTIVE → COMPLETED | FAILED | PAUSED | CANCELLED
PAUSED → ACTIVE (resume) | CANCELLED | EXPIRED (age policy)
```

`is_terminal` is `True` for `COMPLETED`, `FAILED`, `CANCELLED`, `EXPIRED`.
**`PAUSED` is NOT terminal** — workflow can resume.

`CANCELLED` means someone decided; `EXPIRED` means time ran out. A workflow
PAUSED longer than `AppConfig.retention.paused_workflow_cancel_after`
(a `timedelta`, default `None` = disabled) is expired by policy, with the
policy name and age recorded on the run's `error`. An expired child
propagates to its parent exactly as a cancelled one. **Exhaustive matches
over `RunState` must handle `EXPIRED`.**

### GraphNodeStatus

```
PENDING → READY → ENQUEUED → RUNNING → COMPLETED | FAILED | SKIPPED
```

`is_terminal` is `True` for `COMPLETED`, `FAILED`, `SKIPPED`.

### GraphNodeInfo

<!-- check: skip elided -- shows the library definition, not user code -->
```python
@dataclass
class GraphNodeInfo:
    node_id: str | None
    index: int
    name: str
    status: GraphNodeStatus
    result: TaskOutcome[Any, TaskError] | None
    started_at: datetime | None
    completed_at: datetime | None
```

## OnError — FAIL vs PAUSE

### `OnError.FAIL` (default)

1. Task fails → error stored, workflow stays `RUNNING`.
2. DAG continues: dependents without `allow_failed_dependencies` are SKIPPED; other branches run.
3. All tasks terminal → workflow becomes `FAILED`.
4. Recovery handlers with `allow_failed_dependencies=AllowFailed.ALL` can run before finalization.

### `OnError.PAUSE`

1. Task fails → workflow immediately becomes `PAUSED`.
2. No new `PENDING → READY` or `READY → ENQUEUED` transitions.
3. Already-running tasks may complete (cooperative stop, no force-kill).
4. `handle.get()` returns immediately with `Ok(Failed(task_error))`, with the code `RUN_PAUSED`.
5. Only `handle.resume()` or `handle.cancel()` can un-pause.
6. Cascades: pause propagates to all running child workflows (BFS). Resume propagates similarly.

`OnError.PAUSE` does not apply at the recovery limit: a limit must end the workflow.

## SuccessPolicy / SuccessCase

<!-- check: skip partial -- uses names that the page does not define -->
```python
policy = SuccessPolicy(
    cases=[
        SuccessCase(required=[deliver_door]),
        SuccessCase(required=[deliver_neighbor]),
        SuccessCase(required=[deliver_locker]),
    ],
    optional=[send_notification],  # declarative: no runtime effect
)
```

- Workflow `COMPLETED` if **any** `SuccessCase` has all `required` nodes `COMPLETED`.
- `required` and `optional` take any node: `TaskNode` or `GraphWorkflowNode`.
- `optional` is declarative: it records which nodes may fail, and it has no runtime effect. A node that no case requires does not change the result, with or without `optional`.
- Without policy: any task failure → `FAILED`.
- No case satisfied: `RUN_SUCCESS_CASE_NOT_MET` error.
- A case does not have to require the output node. The workflow is then `COMPLETED`, and its output node can end `SKIPPED` or `FAILED`.
  - For a `SKIPPED` output node, `get()` returns `Ok(Failed(task_error))` with `RUN_OUTPUT_SKIPPED`. The workflow succeeded and has no output; no stored data is corrupt. `data` holds `run_id`, `output_node_id`, `output_node_index` and `output_task_name`.
  - For a `FAILED` output node, `get()` returns `Ok(Failed(task_error))` with that node's error.
- A node is `COMPLETED` only when its result is a success. A `GraphWorkflowNode` of a child that is `COMPLETED` with a `Failed` output is `FAILED` and holds the child's error.
  - `on_error` runs. A dependent with `allow_failed_dependencies=AllowFailed.NONE` is `SKIPPED`; with `allow_failed_dependencies=AllowFailed.ALL` it receives `Failed(error)`. `join="any"` and `join="quorum"` do not count the node. A `SuccessCase` that requires the node is not met.
  - `result_for()` returns `Ok(Failed(error))`. `results()` and `tasks()` hold `Failed(error)`. Without a success policy the parent is `FAILED`, and its `get()` returns `Ok(Failed(error))`.
  - `ChildRunSummary.status` is `COMPLETED` on this `FAILED` node. `ChildRunSummary.output` is `None`.
  - A parent can complete when the node is in `optional` or in no case. `OnError.FAIL` stores the node's error on the workflow, and the workflow stays `RUNNING`; the success case then decides. A `COMPLETED` parent keeps that error in its error column, as for a failed `TaskNode`. `OnError.PAUSE` pauses the parent.
  - The next level sees a parent that is `FAILED` as a failed child, with `CHILD_RUN_FAILED`. A parent that is `COMPLETED` with this node as its output stores the error, so the next level is `FAILED` with the same error.
- A `COMPLETED` child whose stored result is not a well-formed result envelope, or that stores no result, makes a `FAILED` node. The node holds an error envelope with `RESULT_DESERIALIZATION_ERROR` that names the child and the cause, so each reader and the parent's `get()` report that code in `Failed(task_error)`. The stored text stays on the child workflow row.

## GraphContext

Injected when a task declares `graph_context: GraphContext | None = None`:

<!-- check: skip elided -- pseudo-code or a signature, not valid Python -->
```python
class GraphContext(BaseModel):
    workflow_id: str
    node_index: int
    task_name: str

    def result_for(self, node: TaskNode[T] | GraphWorkflowNode[T] | NodeKey[T]) -> TaskOutcome[T, TaskError]
    def has_result(self, node: TaskNode | GraphWorkflowNode) -> bool
    def summary_for(self, node: GraphWorkflowNode[T]) -> ChildRunSummary[T]
    def has_summary(self, node: GraphWorkflowNode) -> bool
```

**Requirements:**
1. `TaskNode.graph_context_from` must list the upstream nodes to include.
2. Every node in `graph_context_from` must also be in `waits_for` (HRS-009).
3. If `graph_context_from` is set but param is missing: HRS-010.

**Scope:** Only nodes in `graph_context_from` are accessible. Others raise `NodeNotInContext`.

<!-- check: skip partial -- uses names that the page does not define -->
```python
@app.task("aggregate")
def aggregate(*, graph_context: GraphContext | None = None) -> Result[Report, TaskError]:
    if graph_context is None:
        return Err(TaskError(
            code="NO_CTX",
            message="aggregate ran without a workflow context",
        ))
    ra = graph_context.result_for(ParallelPipeline.a)  # TaskOutcome[int, TaskError]
    rb = graph_context.result_for(ParallelPipeline.b)
    ...  # match each outcome: case Succeeded(value) / case Failed(error)
```

## GraphMetadata

Lighter alternative — metadata only, no result access:

<!-- check: skip elided -- shows the library definition, not user code -->
```python
@dataclass
class GraphMetadata:
    workflow_id: str
    node_index: int
    task_name: str
```

Auto-injected when task declares `graph_metadata: GraphMetadata | None = None`.
Does **not** require `graph_context_from`.

## NodeKey

<!-- check: skip partial -- uses names that the page does not define -->
```python
@dataclass(frozen=True)
class NodeKey(Generic[OkT]):
    node_id: str
```

- Obtained via `node.key()` (raises if `node_id` is None).
- Accepted by `GraphContext.result_for()` and `GraphWorkflowHandle.result_for()`.
- Useful for string-based lookup of a node with an explicit `node_id`: `TaskNode(function=fetch_data, node_id="fetch")` → `NodeKey("fetch")`.

## ChildRunSummary

<!-- check: skip partial -- uses names that the page does not define -->
```python
@dataclass
class ChildRunSummary(Generic[OkT]):
    status: RunState
    output: OkT | None
    total_nodes: int
    completed_nodes: int
    failed_nodes: int
    skipped_nodes: int
    error_summary: str | None = None
```

Accessed via `graph_context.summary_for(subworkflow_node)`.

## Failure Semantics

### Recovery limit

A recovery repair that raises rolls back, and the next reaper pass runs it again. A workflow fails closed after `RecoveryConfig.workflow_recovery_failure_limit` passes (default 25, 3–1000) with a persistent raise, with `RUN_RECOVERY_LIMIT_REACHED`.

- Transient: `OperationalError`, `InterfaceError`, a pool timeout, a disconnect, and the error after a lost connection. It does not count, so a database outage cannot fail a workflow.
- Persistent: a defect, stored data that the engine cannot use, and a SQL error outside `OperationalError`. It counts once per pass, for the workflow.
- The count is stored in `horsies_run_recovery_failures`, so a restart keeps it. A reaper pass in which a repair of the workflow finished and no repair of it raised a persistent error resets the count, so a raise after a repair counts from one. A pass that does not select the workflow, or whose repairs of it raised only transient errors, keeps the count.
- At the limit: the node that raised goes `FAILED`, other `PENDING` and `READY` nodes go `SKIPPED`, and a stored first error stays. Live nodes finish, and the workflow goes `FAILED` at the last one. A `success_policy` that nodes met can then end it `COMPLETED`. With no live node it goes `FAILED` at once, with no `success_policy` evaluation.
- A child at the limit fails its parent node with `CHILD_RUN_FAILED`.
- A phase-2 row whose progression raises counts toward `finalization_quarantine_after_attempts`. At that bound the row moves to quarantine and the workflow fails the same way.

### SKIPPED cascade

When a task becomes SKIPPED, all dependents are SKIPPED too (unless `allow_failed_dependencies=AllowFailed.ALL`). Cascades transitively: `A→B→C→D` where A fails → B, C, D all SKIPPED. Independent branches unaffected.

### `allow_failed_dependencies`

<!-- members: GraphNodeStatus subset -->
| Upstream state | `allow_failed_dependencies=AllowFailed.NONE` | `allow_failed_dependencies=AllowFailed.ALL` |
|---|---|---|
| COMPLETED | Runs normally | Runs normally |
| FAILED | SKIPPED | Runs; receives `Failed(original_error)` |
| SKIPPED | SKIPPED | Runs; receives `Failed(TaskError(code=UPSTREAM_SKIPPED))` |

`AllowFailed.ONLY([a, b])` tolerates a failure of `a` or `b` only, as `ALL` does for them; a failure of another dependency skips the node, as `NONE` does. The spec refuses:

- an empty list: HRS-042;
- a join other than `"all"`: HRS-040;
- a listed node that is not in `waits_for` of the node: HRS-041.

A start of a spec with an `ONLY` node returns `VALIDATION_FAILED`: the spec data of this release does not carry `ONLY`.

### Join modes

| Mode | Triggers when | Skips when |
|---|---|---|
| `"all"` (default) | ALL deps terminal | ANY dep failed/skipped (unless `allow_failed_dependencies`) |
| `"any"` | ANY dep COMPLETED | ALL deps failed/skipped |
| `"quorum"` | `min_success` deps COMPLETED | Threshold mathematically unreachable |

`join="quorum"` requires `min_success >= 1` and `<= len(waits_for)`.

With `join='any'`/`'quorum'`, an `args_from` source may not be terminal
when the node fires — its kwarg is then **not injected**. Each such
parameter must declare a default (e.g.
`TaskOutcome[T, TaskError] | None = None`); spec validation rejects
no-default targets (`GRAPH_INVALID_JOIN`).

### `args_from` — data flow

- Maps kwarg names to upstream nodes.
- Injects the upstream outcome `TaskOutcome[T, TaskError]` (`Succeeded(value)` or `Failed(error)`) — **not just the raw value**.
- Receiving function parameter must be typed `TaskOutcome[T, TaskError]`.
- Upstream must be in `waits_for` (HRS-008). Keys must not overlap with `kwargs` (HRS-021).
- Positional args not supported on workflow nodes (HRS-026).
- With the defaults (`join="all"`, `allow_failed_dependencies=AllowFailed.NONE`), a failed or skipped upstream makes the node SKIPPED. The node does not run and does not receive a `Failed`. A `Failed` arrives only with `allow_failed_dependencies=AllowFailed.ALL`, with `join="any"` / `join="quorum"`, or when the stored upstream result fails to decode (`RESULT_DESERIALIZATION_ERROR`).

<!-- check: skip partial -- uses names that the page does not define -->
```python
@app.task("process")
def process(*, data: TaskOutcome[int, TaskError]) -> Result[str, TaskError]:
    match data:
        case Succeeded(value):
            return Ok(str(value))
        case Failed(error):
            # With the defaults, this branch runs only on a decode failure.
            return Err(error)

node_b = TaskNode(function=process, waits_for=[node_a], args_from={"data": node_a})
```

## Validation Errors (HRS-001–HRS-042, HRS-303, HRS-304)

<!-- members: HorsiesErrorCode subset -->
| Code | Name | Trigger |
|---|---|---|
| HRS-001 | `GRAPH_BUILDER_NO_NAME` | Missing `name` |
| HRS-002 | `GRAPH_NO_NODES` | GraphWorkflowSpec has no nodes |
| HRS-003 | `GRAPH_INVALID_NODE_ID` | Empty, >128 chars, or invalid chars, or `key()` on a node with no `node_id` |
| HRS-004 | `GRAPH_DUPLICATE_NODE_ID` | Duplicate `node_id` |
| HRS-005 | `GRAPH_NO_ROOT_NODES` | All tasks have deps |
| HRS-006 | `GRAPH_INVALID_DEPENDENCY` | `waits_for` references node not in task list |
| HRS-007 | `GRAPH_CYCLE_DETECTED` | Cycle in dependency graph |
| HRS-008 | `GRAPH_INVALID_ARGS_FROM` | `args_from` node not in `waits_for` |
| HRS-009 | `GRAPH_INVALID_CONTEXT_FROM` | `graph_context_from` node not in `waits_for` |
| HRS-010 | `GRAPH_CONTEXT_PARAMETER_MISSING` | `graph_context_from` set but the function lacks the parameter |
| HRS-011 | `GRAPH_INVALID_OUTPUT` | `output` node not in task list |
| HRS-012 | `GRAPH_INVALID_SUCCESS_POLICY` | Policy references unknown nodes |
| HRS-013 | `GRAPH_INVALID_JOIN` | `quorum` without valid `min_success` |
| HRS-014 | `GRAPH_UNRESOLVED_QUEUE` | A `TaskNode` has `queue=None` at start (spec not built by `app.graph_workflow()`) |
| HRS-015 | `GRAPH_UNRESOLVED_PRIORITY` | A `TaskNode` has `priority=None` at start (spec not built by `app.graph_workflow()`) |
| HRS-018 | `GRAPH_CHILD_BUILDER_APP_MISSING` | No app when subworkflow enqueues |
| HRS-019 | `GRAPH_UNKNOWN_INPUT` | `kwargs` key not in function signature |
| HRS-020 | `GRAPH_MISSING_REQUIRED_INPUT` | Required param not in kwargs or args_from |
| HRS-021 | `GRAPH_INPUT_ARGS_FROM_OVERLAP` | Same key in kwargs and args_from |
| HRS-024 | `GRAPH_ARGS_FROM_TYPE_MISMATCH` | Incompatible `TaskOutcome` type |
| HRS-025 | `GRAPH_OUTPUT_TYPE_MISMATCH` | The declared `GraphWorkflowSpec[T]` does not match the output, or there is no `output` and `T` is not `NoGraphOutput` (`Any` and no declaration included) |
| HRS-026 | `GRAPH_POSITIONAL_INPUT_NOT_SUPPORTED` | Non-empty positional args |
| HRS-027 | `GRAPH_CHECK_CASES_REQUIRED` | Builder has a required parameter and no check case |
| HRS-028 | `GRAPH_CHECK_CASE_INVALID` | A check case with an unknown or missing key |
| HRS-029 | `GRAPH_BUILDER_EXCEPTION` | Builder raised, returned a value that is not a `GraphWorkflowSpec`, or returned a spec that this call did not build |
| HRS-030 | `GRAPH_SPEC_OUTSIDE_BUILDER` | `app.graph_workflow()` called outside a running builder, or a start of a spec that a builder did not build |
| HRS-031 | `GRAPH_INPUT_NOT_SERIALIZABLE` | kwargs value fails serialization, also a lone surrogate in a string or a dict key |
| HRS-032 | `WORKFLOW_INVALID_ID` | supplied `workflow_id` is not a UUID |
| HRS-034 | `GRAPH_INVALID_PRIORITY` | A `TaskNode` `priority` is outside 1–100 |
| HRS-035 | `GRAPH_NAIVE_GOOD_UNTIL` | A `TaskNode` `good_until` is a naive `datetime` (no `tzinfo`) |
| HRS-036 | `GRAPH_CHILD_GRAPH_DEPTH_LIMIT` | `horsies check`: a subworkflow nesting with no `waits_for` on its path would start a child workflow deeper than 32 |
| HRS-037 | `GRAPH_CHILD_GRAPH_SELF_NESTING` | `horsies check`: a subworkflow includes itself with the same kwargs and with no `waits_for` between, so its nesting never ends |
| HRS-038 | `GRAPH_TOO_MANY_NODES` | A `GraphWorkflowSpec` has more than 10,000 nodes (raised when the spec is built) |
| HRS-039 | `GRAPH_CHECK_BUILD_LIMIT` | `horsies check`: the nesting walk of one root workflow built 320,000 child workflows (`MAX_CHECK_CHILD_GRAPH_BUILDS`, 10,000 nodes times a depth of 32) and stopped |
| HRS-040 | `GRAPH_ALLOW_FAILED_ONLY_REQUIRES_JOIN_ALL` | `AllowFailed.ONLY` on a node whose join is not `"all"` |
| HRS-041 | `GRAPH_ALLOW_FAILED_ONLY_NOT_A_DEPENDENCY` | A node that `AllowFailed.ONLY` lists is not in `waits_for` of the node |
| HRS-042 | `GRAPH_ALLOW_FAILED_ONLY_EMPTY` | `AllowFailed.ONLY([])` |
| HRS-303 | `GRAPH_BUILDER_DUPLICATE_NAME` | Two builders share one name on one app (`RegistryError`, at decoration) |
| HRS-304 | `GRAPH_BUILDER_NOT_REGISTERED` | `horsies check`: the app does not register the builder of a `GraphWorkflowNode` under its name (`RegistryError`) |

## Known Constraints

- The DAG of a workflow is fixed when it starts. A `GraphWorkflowNode` builds its child DAG from upstream results when the node becomes ready (the builder with `args_from`).
- A child workflow has at most depth 32 (a top-level workflow has depth 0). A deeper child is not started: its `GraphWorkflowNode` fails with `CHILD_GRAPH_DEPTH_LIMIT_REACHED`, and `on_error` applies.
- A `GraphWorkflowSpec` holds at most 10,000 nodes; more raises HRS-038 when the spec is built. Split larger work into `GraphWorkflowNode`s.
- `graph_context_from` scope is per-task, does not propagate downstream.
- A start with an existing `workflow_id` must send the same start command; another command is `RunStartCommandConflict`. Runs started before this release are not checked. The protection ends when retention deletes the workflow row.
- GraphWorkflowSpec and all nodes are frozen after construction. Reusing node objects across specs is safe (they are copied internally).
- `PAUSED` is not terminal. `handle.get()` returns immediately with `Ok(Failed(task_error))` with `RUN_PAUSED`; does not wait for resume.

## All Public Imports

```python
from horsies import (
    # Spec construction
    GraphWorkflowSpec, GraphWorkflowBuilder, GraphWorkflowCall, OnError,
    # Nodes
    TaskNode, GraphWorkflowNode, NodeKey, AnyNode,
    # Success policy
    SuccessPolicy, SuccessCase,
    # Context
    GraphContext, GraphMetadata, ChildRunSummary,
    # Enums
    RunState, GraphNodeStatus,
    RUN_TERMINAL_STATES, WORKFLOW_NODE_TERMINAL_STATES,
    # Handle
    GraphWorkflowHandle, GraphNodeInfo,
    # Handle result types
    HandleResult, RunHandleError, RunHandleErrorCode,
    RunHandleNotFound, RunHandleDatabaseOperationFailed, RunHandleStoredDataInvalid,
    RunHandleResumeRecoveryFailed, RunHandleAsyncContext,
    # Start result types
    WorkflowStartResult, RunStartError, RunStartErrorCode,
    WorkflowStartResendable, RunStartDatabaseNotConfigured,
    RunStartValidationFailed, RunStartIdConflict, RunStartCommandConflict,
    RunStartEnqueueFailed, RunStartAsyncContext,
    # Result primitives
    Result, Ok, Err, is_ok, is_err,
    # Outcomes and reads
    TaskOutcome, Succeeded, Failed, ReadResult, ReadError,
    ReadWaitTimeout, ReadRunNotFound, ReadNodeNotFound, ReadResultNotReady, ReadResultDeserializationError,
    ReadDatabaseError, ReadNoTypeAvailable, ReadAsyncContext, ReadWaitInsideTask, ReadInvalidInput,
    ReadGraphContextMissingId,
)
```
