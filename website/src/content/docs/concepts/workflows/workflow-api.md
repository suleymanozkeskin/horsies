---
title: Workflow API
section: python
summary: Signatures and return types for WorkflowSpec and WorkflowHandle.
related: [workflow-semantics, subworkflows]
tags: [concepts, workflows, api, reference]
---

# Workflow API

Use this page for the exact method signatures and return types used by workflows.

## API Reference

### WorkflowSpec

| Attribute / Method | Type / Signature | Description |
|---|---|---|
| `.name` | `str` | Workflow name |
| `.nodes` | `Sequence[TaskNode[Any] \| GraphWorkflowNode[Any]]` | All nodes in the DAG |
| `.on_error` | `OnError` | Error policy (`FAIL` or `PAUSE`) |
| `.output` | `TaskNode[Any] \| GraphWorkflowNode[Any] \| None` | Output node for `handle.get()` |
| `.success_policy` | `SuccessPolicy \| None` | Custom success criteria |
| `.resend_on_transient_error` | `bool` | Auto-retry transient start errors (default `False`) |
| `.start(workflow_id=None)` | `(str \| None) -> WorkflowStartResult[GraphWorkflowHandle[T]]` | Start workflow (sync) |
| `.start_async(workflow_id=None)` | `(str \| None) -> WorkflowStartResult[GraphWorkflowHandle[T]]` | Start workflow (async) |
| `.resend_start(error)` | `(WorkflowStartResendable) -> WorkflowStartResult[GraphWorkflowHandle[T]]` | Start again after a failed start (sync) |
| `.resend_start_async(error)` | `(WorkflowStartResendable) -> WorkflowStartResult[GraphWorkflowHandle[T]]` | Start again after a failed start (async) |

### Module-Level Start Functions

For cases where you have a `GraphWorkflowSpec` and a `PostgresBroker` separately (e.g., in tests or custom orchestration), use the module-level functions:

```python
import uuid

from horsies import start_workflow, start_workflow_async

# Sync. A supplied workflow_id must be a UUID string; other values fail with HRS-032.
result = start_workflow(spec, broker, workflow_id=str(uuid.uuid4()))

# Async
result = await start_workflow_async(spec, broker)
```

| Function | Signature |
|---|---|
| `start_workflow(spec, broker, workflow_id=None, sent_at=None, *, resend_on_transient_error=False)` | `-> WorkflowStartResult[GraphWorkflowHandle[T]]` |
| `start_workflow_async(spec, broker, workflow_id=None, sent_at=None, *, resend_on_transient_error=False)` | `-> WorkflowStartResult[GraphWorkflowHandle[T]]` |

These are equivalent to `spec.start()` / `spec.start_async()` but allow passing a broker explicitly instead of relying on the one attached to the spec.

### WorkflowStartResult

`WorkflowStartResult[T] = Result[T, WorkflowStartError]`

Returned by `.start()`, `.start_async()`, `start_workflow()`, and `start_workflow_async()`.

| Outcome | Type | Description |
|---|---|---|
| Success | `Ok(GraphWorkflowHandle[T])` | Workflow created and root tasks enqueued |
| Failure | `Err(WorkflowStartError)` | Start failed; match on the variant |

**WorkflowStartError variants:**

`WorkflowStartError` is a union with one frozen variant per `WorkflowStartErrorCode` member. Every variant has `code`, `message`, `retryable`, `workflow_name` and `workflow_id`. `workflow_id` is the id that this start used: the caller's id, or the id minted for the start. `message` and the cause do not show in `repr()`.

| Variant | `code` | Other fields | `retryable` | After the failure |
|---|---|---|---|---|
| `WorkflowStartDatabaseNotConfigured` | `DATABASE_NOT_CONFIGURED` | – | `False` | Nothing ran |
| `WorkflowStartValidationFailed` | `VALIDATION_FAILED` | `cause: BaseException \| NoCause` | `False` | Nothing written |
| `WorkflowStartIdConflict` | `WORKFLOW_ID_CONFLICT` | `existing_workflow_name: str` | `False` | Nothing written |
| `WorkflowStartCommandConflict` | `WORKFLOW_COMMAND_CONFLICT` | – | `False` | Nothing written |
| `WorkflowStartEnqueueFailed` | `ENQUEUE_FAILED` | `cause: BaseException` | The core's classification of the cause | Rolled back, or the commit outcome is unknown |
| `WorkflowStartAsyncContext` | `ASYNC_CONTEXT` | – | `False` | Nothing written |
| `WorkflowStartReleaseLineNewer` | `RELEASE_LINE_NEWER` | `stored`, `own_line` | `False` | Nothing written |
| `WorkflowStartReleaseLineSuperseded` | `RELEASE_LINE_SUPERSEDED` | `own_line`, `to_line` | `False` | Nothing written |
| `WorkflowStartReleaseLineNotYetAdvanced` | `RELEASE_LINE_NOT_YET_ADVANCED` | `stored`, `own_line` | `True` | Nothing written |
| `WorkflowStartReleaseLineMigrationFailed` | `RELEASE_LINE_MIGRATION_FAILED` | `workflow_name`, `workflow_id`, `from_line`, `to_line`, `own_line`, `version`, `sqlstate`, `failure`, `failed_at` | `False` | Nothing written |

`NoCause()` means that a check refused the input without a Python exception. Match on `cause` before `raise ... from`.

**WorkflowStartErrorCode values:**

<!-- members: WorkflowStartErrorCode -->
| Code | Retryable | When |
|---|---|---|
| `DATABASE_NOT_CONFIGURED` | No | `spec.start()` called without broker |
| `VALIDATION_FAILED` | No | A start check (`WorkflowValidationError`) refused the start, or a retry of another workflow's error. Any other exception in the start checks is a defect and propagates. In the start transaction, an exception that is not a database or driver error is a defect and propagates, also a `SerializationError` |
| `WORKFLOW_ID_CONFLICT` | No | The workflow id exists for another workflow name; nothing was written. `existing_workflow_name` names it. Use another id |
| `WORKFLOW_COMMAND_CONFLICT` | No | The workflow id holds a workflow of the same name that another start command started, or a sub-workflow; nothing was written. Send the same start command, or use another id. See [Start a Workflow Once per Entity](/horsies/guides/start-workflow-once/) |
| `ENQUEUE_FAILED` | Maybe | Schema init or the start transaction failed with a database or driver error. Any other exception in the start transaction is a defect and propagates |
| `ASYNC_CONTEXT` | No | Sync `spec.start()` / `resend_start()` was called on a thread that runs an event loop; nothing was written. Call `await spec.resend_start_async(err)` to complete the start with the error's id |
| `RELEASE_LINE_NEWER` | No | The database is at a release line above this build's. Nothing was written. A build of the database's line starts it. `stored` is the stored line as text; `own_line` is this build's line |
| `RELEASE_LINE_SUPERSEDED` | No | An advance away from this build's line is migrating. Nothing was written. Run a build of the target line. `own_line` is this build's line; `to_line` is the target line |
| `RELEASE_LINE_NOT_YET_ADVANCED` | Yes | The database does not admit this build's release line yet: it is at an older line, or the advance to this line has not settled. Nothing was written. `resend_start` succeeds after the advance settles |
| `RELEASE_LINE_MIGRATION_FAILED` | No | `horsies upgrade` recorded an advance migration that the server refused with a permanent SQLSTATE. Nothing was written. Fix the cause that `version`, `sqlstate` and `failure` name, then run `horsies upgrade` with a build of `to_line`. |

`WorkflowStartResendable` is `WorkflowStartEnqueueFailed | WorkflowStartAsyncContext | WorkflowStartReleaseLineNotYetAdvanced`. It is the parameter type of `.resend_start()` and `.resend_start_async()`; another variant is a type error, and at run time it fails an assertion that names the variant. The resend methods start the workflow again with the error's `workflow_id`. An error of another workflow returns `WorkflowStartValidationFailed`.

**Usage:**

```python
from horsies import Err, Failed, Ok, Succeeded, WorkflowStartEnqueueFailed

match spec.start():
    case Ok(handle):
        match handle.get(wait_ms=30000):  # Wait for completion
            case Ok(Succeeded(value)):
                print(f"Success: {value}")
            case Ok(Failed(task_error)):
                print(f"Workflow failed: {task_error.code}")
            case Err(read_error):
                print(f"Read failed: {read_error.code}")

    case Err(WorkflowStartEnqueueFailed(retryable=True) as err):
        # Transient infra failure — retry with stored workflow_id
        match spec.resend_start(err):
            case Ok(handle):
                match handle.get(wait_ms=30000):
                    case Ok(Failed(task_error)):
                        print(f"Workflow failed: {task_error.code}")
                    case _:
                        pass
            case Err(retry_err):
                print(f"Retry failed: {retry_err.code} - {retry_err.message}")

    case Err(err):
        print(f"[{err.code}] {err.message}")
```

> **Idempotency:** a start with an existing `workflow_id` compares its start command
> with the stored one. The same command returns the existing handle. Another command
> returns `WorkflowStartCommandConflict`, and nothing is written. `resend_start` builds
> the same spec again, so a first attempt that committed comes back as the existing
> handle. A spec that changed between the two starts (for example after a deploy) is
> another command. A run started before this release has no stored start command:
> the start returns its handle with no compare. See
> [Start a Workflow Once per Entity](/horsies/guides/start-workflow-once/).

### WorkflowHandle

| Attribute / Method | Type / Signature | Description |
|---|---|---|
| `app.workflow_handle(workflow_id)` | `(str) -> Result[GraphWorkflowHandle[Any], WorkflowHandleInvalidWorkflowId]` | The handle of a workflow id text on the broker of the app, or `WorkflowHandleInvalidWorkflowId` when the text is not a UUID. Reads nothing |
| `.workflow_id` | `uuid.UUID` | Workflow id; `str(handle.workflow_id)` is its canonical text |
| `.status()` / `.status_async()` | `-> HandleResult[WorkflowStatus]` | Current workflow status |
| `.get()` / `.get_async()` | `(wait_ms: int \| None) -> ReadResult[OutT, TaskError]` | Block until completion or timeout. The outcome is in `Ok(...)`. A read failure is in `Err(ReadError)`, for example `Err(ReadWaitTimeout(...))`. A COMPLETED workflow whose output node is SKIPPED returns `Ok(Failed(task_error))` with `RUN_OUTPUT_SKIPPED`: see [Output Node Under a Success Policy](/horsies/concepts/workflows/workflow-semantics/#output-node-under-a-success-policy) |
| `.results()` / `.results_async()` | `-> HandleResult[dict[str, TaskOutcome[Any, TaskError]]]` | All results keyed by node_id; `Ok({})` before any node has a result, `WorkflowHandleNotFound` when no workflow has the id |
| `.result_for()` / `.result_for_async()` | `(TaskNode[T] \| NodeKey[T]) -> ReadResult[T, TaskError]` | Single node result (non-blocking). An id that no workflow has is `Err(ReadWorkflowNotFound(...))`, a node id that the workflow does not have is `Err(ReadNodeNotFound(...))`, and a node with no stored result yet is `Err(ReadResultNotReady(...))`. A node of a source that this process does not register reads its stored error as `Ok(Failed(task_error))`; its stored value needs the registered type, so it is `Err(ReadResultDeserializationError(...))` |
| `.nodes()` / `.nodes_async()` | `-> HandleResult[list[GraphNodeInfo]]` | State of every node of the workflow; `WorkflowHandleNotFound` when no workflow has the id |
| `.cancel()` / `.cancel_async()` | `-> HandleResult[None]` | Cancel workflow |
| `.pause()` / `.pause_async()` | `-> HandleResult[bool]` | Pause running workflow |
| `.resume()` / `.resume_async()` | `-> HandleResult[bool]` | Resume paused workflow |

`GraphWorkflowHandle(workflow_id=..., broker=...)` takes a `uuid.UUID`. `app.workflow_handle()` parses a text once: every spelling that `uuid.UUID` accepts (upper case, braces, `urn:uuid:`, no hyphens) gives the same UUID. Text that is not a UUID is `WorkflowHandleInvalidWorkflowId` with `message`, `workflow_id_text` (the text as given) and `exception` (the `ValueError` of `uuid.UUID`); the same text gives the same error. It is not a `WorkflowHandleError` variant.

### HandleResult

`HandleResult[T] = Result[T, WorkflowHandleError]`

Returned by the `GraphWorkflowHandle` methods `.status()`, `.results()`, `.nodes()`, `.cancel()`, `.pause()`, `.resume()` and their `*_async` forms, and by `pause_workflow_async()`, `resume_workflow_async()`, `pause_workflow()` and `resume_workflow()`. These four functions take the workflow id as a `uuid.UUID`. `.get()` and `.result_for()` do not return a `HandleResult`: they return a `ReadResult`.

**WorkflowHandleError variants:**

`WorkflowHandleError` is a union with one frozen variant per `WorkflowHandleErrorCode` member other than `INVALID_WORKFLOW_ID`. Every variant has `code`, `message`, `retryable` and `workflow_id`. `message` and the cause do not show in `repr()`. Any other exception, for example a defect in pause or resume, propagates.

| Variant | `code` | Other fields | `retryable` | After the failure |
|---|---|---|---|---|
| `WorkflowHandleNotFound` | `WORKFLOW_NOT_FOUND` | – | `False` | Nothing changed |
| `WorkflowHandleDatabaseOperationFailed` | `DATABASE_OPERATION_FAILED` | `cause: BaseException` | The core's classification of the cause | A read changed nothing; a write rolled back, or the commit outcome is unknown |
| `WorkflowHandleStoredDataInvalid` | `STORED_DATA_INVALID` | `cause: BaseException` | `False` | Nothing changed; a stored workflow status or subworkflow summary does not parse |
| `WorkflowHandleResumeRecoveryFailed` | `RESUME_RECOVERY_FAILED` | `cause: BaseException` | `False` | The resume committed and the workflow is `RUNNING`; the recovery pass after the commit failed |
| `WorkflowHandleAsyncContext` | `ASYNC_CONTEXT` | – | `False` | Nothing ran |

See [Errors Reference](/horsies/tasks/errors/#workflow-handle-error-codes) for when each code occurs.

**Usage:**

<!-- check: skip partial -- handle comes from a block that is not checked -->
```python
from horsies import Err, WorkflowHandleResumeRecoveryFailed, Ok

match handle.resume():
    case Ok(True):
        print("resumed")
    case Ok(False):
        print("not PAUSED; nothing changed")
    case Err(WorkflowHandleResumeRecoveryFailed()):
        # The resume committed. The worker reaper runs the recovery pass again.
        print("resumed; the recovery pass failed")
    case Err(err):
        print(f"[{err.code}] {err.message}")
```

### WorkflowNodeInfo

| Attribute | Type | Description |
|---|---|---|
| `.node_id` | `str \| None` | Node identifier (may be None for legacy rows) |
| `.index` | `int` | Task position in the DAG |
| `.name` | `str` | Task name |
| `.status` | `WorkflowNodeStatus` | Current task status |
| `.result` | `TaskOutcome[Any, TaskError] \| None` | Task outcome if stored: `Succeeded(value)` or `Failed(task_error)` (COMPLETED/FAILED; SKIPPED often None) |
| `.started_at` | `datetime \| None` | When execution started |
| `.completed_at` | `datetime \| None` | When execution completed |
| `.sub_workflow_id` | `str \| None` | Child workflow id when the node is a subworkflow node; `None` otherwise |
| `.sub_workflow_summary` | `ChildRunSummary[Any] \| None` | Summary of the child workflow when the node is a subworkflow node; `None` otherwise |

### TaskFunction.node()

The `.node()` method on task functions returns a `NodeFactory` for type-safe `TaskNode` creation.

| Method | Signature | Description |
|---|---|---|
| `.node(...)` | `(**workflow_opts) -> NodeFactory[P, T]` | Create a factory with workflow options |
| `NodeFactory(...)` | `(*args, **kwargs) -> TaskNode[T]` | Call factory with typed task arguments |

**Workflow options** (all keyword-only, all optional):

| Parameter | Type | Default | Description |
|---|---|---|---|
| `waits_for` | `Sequence[TaskNode \| GraphWorkflowNode]` | `None` | Dependencies |
| `args_from` | `dict[str, TaskNode \| GraphWorkflowNode]` | `None` | Result injection mapping |
| `graph_context_from` | `Sequence[TaskNode \| GraphWorkflowNode]` | `None` | Context sources |
| `node_id` | `str` | `None` | Stable identifier |
| `queue` | `str` | `None` | Queue override |
| `priority` | `int` | `None` | Priority override, from 1 (highest) to 100 (lowest). A value outside 1–100 raises `HRS-034` when the spec is built |
| `allow_failed_dependencies` | `AllowFailedDependencies` | `AllowFailed.NONE` | Run despite failed deps: `AllowFailed.ALL`, or `AllowFailed.ONLY([...])` for the listed deps (`join="all"` only) |
| `join` | `Literal['all', 'any', 'quorum']` | `'all'` | Dependency join semantics |
| `min_success` | `int` | `None` | Required for `join='quorum'` |
| `good_until` | `datetime` | `None` | Task expiry deadline. Must be timezone-aware: a naive `datetime` raises `HRS-035` when the spec is built |

See [Typed Node Builder](/horsies/concepts/workflows/typed-node-builder/) for usage examples.

### `@app.check_workflow_builder`

Register a function that builds a `GraphWorkflowSpec` for validation during `horsies check`. Registered builders are executed under send suppression (no tasks are enqueued) so the returned `GraphWorkflowSpec` can be fully validated — DAG structure, kwargs against function signatures, `args_from` type compatibility, etc.

<!-- check: skip partial -- uses names that the page does not define -->
```python
from horsies import Horsies, GraphWorkflowSpec

app = Horsies(config)

# Builder with no required parameter: check builds it with no inputs
@app.graph_workflow_builder("etl")
def etl_pipeline() -> GraphWorkflowSpec[Any]:
    return app.graph_workflow(nodes=[...])

# Builder with a required parameter: add check cases for check to exercise
@app.graph_workflow_builder("regional_pipeline")
def regional_pipeline(*, region: str) -> GraphWorkflowSpec[Any]:
    return app.graph_workflow(nodes=[...])

regional_pipeline.add_check_case(region="us-east")
regional_pipeline.add_check_case(region="eu-west")
```

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `cases` | `list[dict[str, Any]] \| None` | No | Kwarg dicts to invoke the builder with during check. Required when the builder has parameters without defaults. |

**Errors:**

<!-- members: HorsiesErrorCode subset -->
| Code | When |
|------|------|
| HRS-027 | Parameterized builder missing `cases=` |
| HRS-029 | Builder raises an exception, returns non-`GraphWorkflowSpec`, or returns a spec missing required validation like `definition_key`, or `build_with()` returned a spec that this call did not build |
| HRS-030 | Function returns `GraphWorkflowSpec` but lacks `@app.check_workflow_builder` |

For the guarantee model and CI usage, see [Startup Validation](/horsies/configuration/app-config/#startup-validation-appcheck).
