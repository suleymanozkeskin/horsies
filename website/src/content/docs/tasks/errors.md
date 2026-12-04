---
title: Errors Reference
section: shared
summary: The error codes of horsies - the codes a task can end with, the codes of the client calls, and the HRS codes of config and definition errors.
related: [error-handling, error-types, ../rust/tasks/errors, ../concepts/result-handling]
tags: [errors, BuiltInTaskCode, HorsiesErrorCode, reference]
---

# Errors Reference

Horsies has two kinds of error codes: the **task error codes** that a task ends with, and the **HRS codes** of config, task definition and workflow definition errors, which stop an app before it runs. The client calls (send, workflow start, workflow handle) have their own code catalogs. The three clients use the same codes and names.

The API of the error types is on the client pages: [Error Types](/horsies/tasks/error-types/) (Python) and [Task Errors](/horsies/rust/tasks/errors/) (Rust), and [Errors](/horsies/typescript/tasks/errors/) (TypeScript).

## Task Error Codes

A task ends with its own code or with a built-in code. A task that ends `FAILED` stores its error code with its record, so a task info read returns it. Each execution attempt is recorded with its own error code, message and outcome. See [Retrieving Results](/horsies/tasks/retrieving-results/#task-metadata-and-attempt-history).

### BuiltInTaskCode (4-Family Split)

All built-in error codes are grouped into four families. The umbrella type alias `BuiltInTaskCode` is the union of all four enums. User code should handle these explicitly.

#### OperationalCode

Errors from task execution, broker, and worker internals.

<!-- members: OperationalCode -->
| Code | Description | Auto-Retry? |
| ---- | ----------- | ----------- |
| `UNHANDLED_EXCEPTION` | Uncaught exception in task code, wrapped to `UNHANDLED_EXCEPTION` by library  | Yes, if in `retry_for` |
| `TASK_EXCEPTION` | The worker caught an exception outside the task wrapper, or a validator raised on a default | Yes, if in `retry_for` |
| `WORKER_CRASHED` | Worker process died during execution | Yes, if in `retry_for` |
| `DATABASE_ERROR` | Database or broker failure during operation | No |
| `WORKER_RESOLUTION_ERROR` | Failed to resolve task by name | No |
| `WORKER_SERIALIZATION_ERROR` | Failed to serialize/deserialize task data: the stored arguments, a stored timeout (or the stored cancel grace of a `SHARED_ASYNC` row) that the worker cannot use, a stored `retry_policy` that does not validate as `RetryPolicy` (this failure does not retry), or an `args_from` result whose stored error holds a custom code that the upstream task does not declare. No user code ran. A stored-data cause does not clear on a retry | Yes, if in `retry_for` |
| `RESULT_DESERIALIZATION_ERROR` | A stored result or a stored workflow error is corrupt or could not be deserialized | No |
| `RUN_ENQUEUE_FAILED` | Workflow node failed after it went to ENQUEUED, while its task was built or enqueued | No |
| `CHILD_GRAPH_LOAD_FAILED` | Subworkflow definition could not be loaded | No |
| `RUN_RECOVERY_LIMIT_REACHED` | Workflow recovery raised a persistent error in `workflow_recovery_failure_limit` reaper passes, so the workflow failed closed | No |
| `CHILD_GRAPH_DEPTH_LIMIT_REACHED` | The engine did not start a child workflow, because its depth would pass 32 | No |
| `TASK_BLOCKED_LOOP` | The task held the event loop of its shared async child for the block limit (5 s) or longer, before its `timeout_ms`. The worker killed the child. The encode of a returned result does not count toward the limit. The retry runs in an isolated child. See [Shared Async Tasks](/horsies/workers/shared-async-tasks/#a-blocked-event-loop) | Yes, if in `retry_for` |
| `NEIGHBOUR_BLOCKED_LOOP` | Another task held the event loop of this task's shared async child for the block limit (5 s) or longer, before this task's `timeout_ms`. The worker killed the child, with this task in it. The encode of a returned result does not count toward the limit. See [Shared Async Tasks](/horsies/workers/shared-async-tasks/#a-blocked-event-loop) | Yes, if in `retry_for` |
| `RUN_START_INCOMPLETE` | An ACTIVE workflow has no node rows: its start did not finish. Recovery fails the workflow with this code | No |
| `START_REFUSED` | The database ran the start of the attempt and refused it with a permanent SQLSTATE, or its answer did not decode. No task code ran; the worker charges the attempt. A start that never reached the server (a failed connection or login, a closed pool) or that a read-only server refused is not charged | Yes, if in `retry_for` |

#### ContractCode

Errors from type/schema validation and structural contracts.

<!-- members: ContractCode -->
| Code | Description | Auto-Retry? |
| ---- | ----------- | ----------- |
| `RETURN_TYPE_MISMATCH` | The task returned a value that does not fit its declared type, or something that is not a task result (in Python: not an `Ok` or an `Err`), including `None` | Yes, if in `retry_for` |
| `NO_TYPE_AVAILABLE` | A successful result could not be decoded because the caller does not have the task's or workflow's declared success type locally registered | No |
| `GRAPH_CONTEXT_MISSING_ID` | A workflow context read got a node that has no `node_id` | No |
| `NODE_NOT_IN_CONTEXT` | A workflow context read got a node that has an id, but the context holds no entry for it: the node is not in `graph_context_from`, or its dependency did not finish | No |

A return that is not a task result has `variant` `'not_a_task_result'`, an empty `validation_errors` and a count of 0. It no longer goes through `exception_mapper` or `default_unhandled_error_code`, so it is not retried unless a policy lists `RETURN_TYPE_MISMATCH`.

`RETURN_TYPE_MISMATCH` does not store the returned value. `message` names the variant, the actual type, the expected type and the failing fields. `data` holds `variant`, `expected_type`, `actual_type`, `validation_errors` (at most 10 entries, each with `loc`, `msg` and `type`) and `validation_error_count`. `exception` is `None`. A validator whose error text holds a lone surrogate gives one `validation_errors` entry of type `lone_surrogate`, because pydantic cannot build that text.

#### RetrievalCode

Codes of the read errors of `handle.get()` / `get_async()`, `result_for()` and the result reads of the app. A read error says that the read gave no outcome. It is not a failure of the task. In Python, a read returns each code as `Err(read_error)`, with one `ReadError` class per code: see [Read Errors](/horsies/tasks/error-types/#read-errors-readresult).

<!-- members: RetrievalCode -->
| Code | Description | Auto-Retry? |
| ---- | ----------- | ----------- |
| `WAIT_TIMEOUT` | `get()` timed out; task may still be running | No |
| `TASK_NOT_FOUND` | Task ID doesn't exist in database | No |
| `RUN_NOT_FOUND` | Workflow ID doesn't exist in database, or retention removed the workflow after `get()` read its terminal status | No |
| `NODE_NOT_FOUND` | The workflow exists and has no node of the id that `result_for()` asked for | No |
| `RESULT_NOT_AVAILABLE` | Result cache was never set | No |
| `RESULT_NOT_READY` | Result not yet available; the task or the workflow node is still running | No |
| `ASYNC_CONTEXT` | Sync `get()` / `result_for()` was called on a thread that runs an event loop; nothing ran; not cached. Call `await handle.get_async()` / `result_for_async()` | No |
| `INVALID_INPUT` | An argument of `get()` / `get_async()` was refused before any read, for example a `wait_ms` that is negative, not an int, or above `MAX_TASK_TIMEOUT_MS` (4,294,967,295 ms); not cached | No |
| `WAIT_INSIDE_TASK` | A result wait was called inside a worker child, where task bodies run; it waited for nothing; not cached. Compose the tasks with a workflow: see [Waiting for a Result Inside a Task](/horsies/concepts/result-handling/#waiting-for-a-result-inside-a-task) | No |
| `UNKNOWN_CUSTOM_CODE` | The stored error has a custom code that the declared code type of the task does not name; the same read gives the same error | No |

#### OutcomeCode

Terminal outcome codes for tasks and workflows.

<!-- members: OutcomeCode -->
| Code | Description | Auto-Retry? |
| ---- | ----------- | ----------- |
| `TASK_CANCELLED` | Task was cancelled before completion | No |
| `TASK_EXPIRED` | Task's `good_until` deadline passed before execution started (PENDING or CLAIMED) | No |
| `TASK_TIMEOUT` | Task exceeded its `timeout_ms` execution limit: the worker killed its child process, or, for a `SHARED_ASYNC` task on a shared async child, cancelled it and ended its work. `data` has `task_id` and `timeout_ms`; a `SHARED_ASYNC` task on a shared async child also has `cancel_end`: `RETURNED_AFTER_SIGNAL`, `DROPPED_AFTER_GRACE` or `KILLED_WITH_CHILD` ([The Timeout](/horsies/workers/shared-async-tasks/#the-timeout)) | Yes, if in `retry_for` |
| `RUN_PAUSED` | Workflow was paused | No |
| `RUN_EXPIRED` | A paused workflow passed `paused_workflow_cancel_after` and expired; `data` holds the policy name and the age | No |
| `RUN_FAILED` | Workflow failed | No |
| `RUN_CANCELLED` | Workflow was cancelled | No |
| `UPSTREAM_SKIPPED` | Upstream task in workflow was skipped | No |
| `CHILD_RUN_FAILED` | Subworkflow failed | No |
| `RUN_SUCCESS_CASE_NOT_MET` | Workflow success condition was not satisfied | No |
| `RUN_OUTPUT_SKIPPED` | A `COMPLETED` workflow has no output: its output node is SKIPPED, and a success case does not require that node; `data` names the workflow and the node | No |

#### Workflow Errors

Workflow-specific error codes are distributed across the four families above:

- **OperationalCode**: `RUN_ENQUEUE_FAILED`, `CHILD_GRAPH_LOAD_FAILED`, `RUN_RECOVERY_LIMIT_REACHED`, `CHILD_GRAPH_DEPTH_LIMIT_REACHED`
- **ContractCode**: `GRAPH_CONTEXT_MISSING_ID`, `NODE_NOT_IN_CONTEXT`
- **RetrievalCode**: `RUN_NOT_FOUND`, `NODE_NOT_FOUND`
- **OutcomeCode**: `RUN_PAUSED`, `RUN_EXPIRED`, `RUN_FAILED`, `RUN_CANCELLED`, `UPSTREAM_SKIPPED`, `CHILD_RUN_FAILED`, `RUN_SUCCESS_CASE_NOT_MET`, `RUN_OUTPUT_SKIPPED`

### Reserved Codes

Every code of the four families is reserved: a task's own code must not have the name of a built-in code. `WORKFLOW_STOPPED` is reserved too; it is not a task code. A client refuses a reserved name as a task's own code, as a `retry_for` entry of a custom code, and in the config. A built-in code is stored in a tagged form, `{"__builtin_task_code__": "DATABASE_ERROR"}`, and a task's own code as plain text, so a stored code reads back as the same kind. The client rules: [Python](/horsies/tasks/error-types/#reserved-built-in-code-enforcement), [Rust](/horsies/rust/tasks/errors/#the-code-type), [TypeScript](/horsies/typescript/tasks/errors/#the-kind-and-the-code).

### Declared Error Codes

A task can declare its own error codes. The declared codes close the set of values of the `error_code` label of the task's worker metrics:

- each built-in code, by its value (`DATABASE_ERROR`);
- each code that the task declares (`CARD_DECLINED`);
- `undeclared`, for every other custom code of the task.

A declared set has no size limit. The label holds the first 100,000 declared codes of the app, in text order; a code after them counts as `undeclared` there ([Label Rules](/horsies/observability/metrics/#a-name-that-cannot-be-a-label-value)). Only the label folds a code into `undeclared`: the task's error, its attempt record, its events, traces and logs keep the exact code. `horsies check` lists the declared codes of each task that declares some.

Each client refuses a bad set when the task is defined:

| Refusal | Code |
| ------- | ---- |
| A built-in code or a reserved name (`WORKFLOW_STOPPED`) | `HRS-212` |
| An empty code, a code that is not `UPPER_SNAKE_CASE`, or an exception class name (`TimeoutError`) | `HRS-112` |
| A code given twice | `HRS-113` |

Declaring is optional. The client APIs: [Python](/horsies/tasks/defining-tasks/#declare-error-codes) (`error_codes=` of `@app.task`, plus the values of the task's and the app's exception mappers, with no second declaration), [Rust](/horsies/rust/tasks/errors/#the-code-type) (`CustomErrorCode::CODES` of the task's code type, with no other user work), [TypeScript](/horsies/typescript/tasks/errors/#declared-codes).

## Call Error Codes

The codes of the client calls. The error types that carry them are on the client pages.

### Send Error Codes

<!-- members: TaskSendErrorCode -->
| Code | Description | Resend methods |
| ---- | ----------- | ------------- |
| `SEND_SUPPRESSED` | Send suppressed during worker import/discovery to prevent side effects | Refused |
| `ASYNC_CONTEXT` | Sync send (or sync resend) called inside a running event loop -- the blocking enqueue would stall the loop; `resend_async(err)` completes the same dispatch (or call the `*_async` entry point with the original args) | Accepted |
| `VALIDATION_FAILED` | Argument serialization or validation failed before enqueue, the broker refused the input before the write (`INVALID_INPUT`, `INVALID_TASK_OPTIONS`), a resend method refused the payload (the error of another task), or the app that a Rust send names does not register the task | Refused |
| `ENQUEUE_FAILED` | Broker/database failure during enqueue, or the core of the process could not run the send ([Python: Calls That Run on the Core](/horsies/tasks/error-types/#calls-that-run-on-the-core)); the row may or may not exist | Accepted |
| `PAYLOAD_MISMATCH` | The task id exists, and the command or the idempotency key differs from the original send -- the payload was altered between send and resend | Refused |
| `PAYLOAD_TOO_LARGE` | The serialized input exceeds `payload.reject_bytes` bytes of UTF-8 text; nothing was enqueued | Refused |
| `IDEMPOTENCY_KEY_CONFLICT` | The idempotency key is reserved by another task with a different command; nothing was enqueued. `owner_task_id` names the owner task. Send the same command as the owner task, or use another key. A send with the key after the reservation ends starts a new task | Refused |
| `RELEASE_LINE_NEWER` | The database is at a release line above this build's; nothing was enqueued. Not retryable for this build: a build of the database's line sends. `stored` is the stored line as text; `own_line` is this build's line | Refused |
| `RELEASE_LINE_SUPERSEDED` | An advance away from this build's line is migrating; nothing was enqueued. Not retryable for this build: run a build of the target line. `own_line` is this build's line; `to_line` is the target line | Refused |
| `RELEASE_LINE_NOT_YET_ADVANCED` | The database does not admit this build's release line yet (an older line, or an advance to this line that has not settled); nothing was enqueued. Retryable: the resend succeeds after the advance settles | Accepted |
| `RELEASE_LINE_MIGRATION_FAILED` | `horsies upgrade` recorded an advance migration that the server refused with a permanent SQLSTATE; nothing was enqueued. Not retryable: the resend refuses it. Fix the cause that `version`, `sqlstate` and `failure` name, then run `horsies upgrade` with a build of `to_line`. The error has `from_line`, `to_line`, `own_line`, `version`, `sqlstate`, `failure` and `failed_at` | Refused |

### Workflow Start Error Codes

<!-- members: RunStartErrorCode -->
| Code | Retryable | When |
|---|---|---|
| `DATABASE_NOT_CONFIGURED` | No | `spec.start()` called without broker |
| `VALIDATION_FAILED` | No | A start check (`GraphWorkflowValidationError`) refused the start, or a retry of another workflow's error. Any other exception in the start checks is a defect and propagates. In the start transaction, an exception that is not a database or driver error is a defect and propagates, also a `SerializationError` |
| `WORKFLOW_ID_CONFLICT` | No | The workflow id exists for another workflow name; nothing was written. Use another id |
| `WORKFLOW_COMMAND_CONFLICT` | No | The workflow id holds a workflow of the same name that another start command started, or a sub-workflow; nothing was written. Send the same start command, or use another id. See [Start a Workflow Once per Entity](/horsies/guides/start-workflow-once/) |
| `ENQUEUE_FAILED` | Maybe | Schema init or the start transaction failed with a database or driver error. Any other exception in the start transaction propagates |
| `ASYNC_CONTEXT` | No | Sync `spec.start()` / `resend_start()` was called on a thread that runs an event loop; nothing was written. Call `await spec.resend_start_async(err)` to complete the start with the error's id |
| `RELEASE_LINE_NEWER` | No | The database is at a release line above this build's. Nothing was written. A build of the database's line starts it. `stored` is the stored line as text; `own_line` is this build's line |
| `RELEASE_LINE_SUPERSEDED` | No | An advance away from this build's line is migrating. Nothing was written. Run a build of the target line. `own_line` is this build's line; `to_line` is the target line |
| `RELEASE_LINE_NOT_YET_ADVANCED` | Yes | The database does not admit this build's release line yet: it is at an older line, or the advance to this line has not settled. Nothing was written. `resend_start` succeeds after the advance settles |
| `RELEASE_LINE_MIGRATION_FAILED` | No | `horsies upgrade` recorded an advance migration that the server refused with a permanent SQLSTATE. Nothing was written. Fix the cause that `version`, `sqlstate` and `failure` name, then run `horsies upgrade` with a build of `to_line`. The error has `from_line`, `to_line`, `own_line`, `version`, `sqlstate`, `failure` and `failed_at` |

### Workflow Handle Error Codes

<!-- members: RunHandleErrorCode -->
| Code | Variant | Other fields | Retryable | When |
|---|---|---|---|---|
| `RUN_NOT_FOUND` | `RunHandleNotFound` | – | No | No workflow has this id; nothing changed |
| `DATABASE_OPERATION_FAILED` | `RunHandleDatabaseOperationFailed` | `cause: BaseException` | The core's classification of the cause | A database or driver error. A read changed nothing; `cancel()`, `pause()` and `resume()` before its commit rolled back, or the commit outcome is unknown |
| `STORED_DATA_INVALID` | `RunHandleStoredDataInvalid` | `cause: BaseException` | No | A stored workflow status that is not a `RunState` (`status()`, `cancel()`), or a subworkflow summary that is not valid (`tasks()`); nothing changed, and a repeat returns the same error |
| `RESUME_RECOVERY_FAILED` | `RunHandleResumeRecoveryFailed` | `cause: BaseException` | No | `resume()` committed, and the recovery pass for the workflow tree, which runs after the commit, failed with a database error. The workflow is `RUNNING`; the worker reaper runs the same pass over all workflows. A repeated `resume()` returns `Ok(False)` |
| `ASYNC_CONTEXT` | `RunHandleAsyncContext` | – | No | A sync handle method or `pause_workflow` / `resume_workflow` called on a thread that runs an event loop; nothing ran. Call the `*_async` form (sync `get()` / `result_for()` return the read error `ASYNC_CONTEXT` instead) |
| `INVALID_RUN_ID` | `WorkflowHandleInvalidWorkflowId` | `workflow_id_text: str`, `cause: BaseException` | No | The workflow id text of `Horsies.workflow_handle(workflow_id)` is not a UUID; no handle was built, and the same text is refused again. It is not in the `RunHandleError` union |

`get()` returns a status read failure as a read error. `RUN_NOT_FOUND` becomes `Err(ReadWorkflowNotFound(...))`. `DATABASE_OPERATION_FAILED` and `STORED_DATA_INVALID` become `Err(ReadDatabaseError(...))`.

## Config Error Codes (HorsiesError)

A config, task definition or workflow definition that breaks a rule stops the app before it runs: the worker or the scheduler does not start and takes no task. Each refusal carries an `HorsiesErrorCode` (`HRS-xxx`), its category, a message, notes and help text.

### PgBouncer Configuration Errors

These startup and operator messages usually mean the deployment is using
transaction-pooled PgBouncer without a direct/session-capable URL.

```text
a separate session_database is required when pgbouncer_transaction_mode=True
```

Set `PostgresConfig.session_database` to a separate direct/session-capable
Postgres URL. Managed providers, such as PlanetScale Postgres, may expose
separate pooled and direct connection strings; verify the current ports and URLs
in your provider dashboard or docs.

```text
session URL check failed: LISTEN on <session URL> received no NOTIFY within 2000 ms
```

The session check of the worker start found that the session URL does not keep
session state. Workers do not support PgBouncer-only transaction-pool deployment.

```text
LISTEN unavailable; falling back to polling
```

Producer-side result waits can poll when notifications are unavailable. This is
not the supported worker dispatch mode.

```text
the session_database URL appears to be transaction-pooled; LISTEN notification was not delivered
```

`horsies check --live` accepted the session URL at the SQL level, but a
`LISTEN` + `NOTIFY` behavior probe did not deliver a notification. Use a direct
Postgres URL or a session-pooling URL for the separate `session_database`.

See [PgBouncer Troubleshooting](/horsies/troubleshooting/pgbouncer/) for the full
deployment pattern.

### HorsiesErrorCode Categories

| Range | Category | Description |
| ----- | -------- | ----------- |
| HRS-001-HRS-099 | Workflow Validation | Invalid workflow specification |
| HRS-100-HRS-199 | Task Definition | Invalid task decorator usage |
| HRS-200-HRS-299 | Configuration | Invalid app/broker configuration |
| HRS-300-HRS-399 | Registry | Task registration failures |

### Workflow Validation (HRS-001-HRS-099)

<!-- members: HorsiesErrorCode part -->
| Code | Name | Description |
| ---- | ---- | ----------- |
| HRS-001 | `GRAPH_BUILDER_NO_NAME` | Workflow has no name |
| HRS-002 | `GRAPH_NO_NODES` | Workflow has no nodes |
| HRS-003 | `GRAPH_INVALID_NODE_ID` | Invalid node ID reference, or `key()` on a node with no `node_id` |
| HRS-004 | `GRAPH_DUPLICATE_NODE_ID` | Duplicate node ID |
| HRS-005 | `GRAPH_NO_ROOT_NODES` | No root tasks in workflow |
| HRS-006 | `GRAPH_INVALID_DEPENDENCY` | Invalid dependency reference |
| HRS-007 | `GRAPH_CYCLE_DETECTED` | Cycle detected in workflow DAG |
| HRS-008 | `GRAPH_INVALID_ARGS_FROM` | Invalid args_from reference |
| HRS-009 | `GRAPH_INVALID_CONTEXT_FROM` | Invalid ctx_from reference |
| HRS-010 | `GRAPH_CONTEXT_PARAMETER_MISSING` | Context parameter missing |
| HRS-011 | `GRAPH_INVALID_OUTPUT` | Invalid output specification |
| HRS-012 | `GRAPH_INVALID_SUCCESS_POLICY` | Invalid success policy |
| HRS-013 | `GRAPH_INVALID_JOIN` | Invalid join configuration |
| HRS-014 | `GRAPH_UNRESOLVED_QUEUE` | Queue name not resolved |
| HRS-015 | `GRAPH_UNRESOLVED_PRIORITY` | Priority not resolved |
| HRS-016 | `WORKFLOW_NO_DEFINITION_KEY` | Workflow definition/spec missing `definition_key` |
| HRS-017 | `WORKFLOW_DUPLICATE_DEFINITION_KEY` | Two definitions share the same `definition_key` |
| HRS-018 | `GRAPH_CHILD_BUILDER_APP_MISSING` | Subworkflow app reference missing |
| HRS-019 | `GRAPH_UNKNOWN_INPUT` | Unknown kwargs or args_from key for callable |
| HRS-020 | `GRAPH_MISSING_REQUIRED_INPUT` | Missing required parameters for task or subworkflow |
| HRS-021 | `GRAPH_INPUT_ARGS_FROM_OVERLAP` | kwargs and args_from share one or more keys |
| HRS-022 | `WORKFLOW_SUBWORKFLOW_PARAMS_REQUIRE_BUILD_WITH` | Subworkflow params passed but build_with is not overridden |
| HRS-024 | `GRAPH_ARGS_FROM_TYPE_MISMATCH` | args_from source result type doesn't match target parameter |
| HRS-025 | `GRAPH_OUTPUT_TYPE_MISMATCH` | Output node type doesn't match WorkflowSpec generic |
| HRS-026 | `GRAPH_POSITIONAL_INPUT_NOT_SUPPORTED` | Positional args are not supported for workflow nodes |
| HRS-027 | `GRAPH_CHECK_CASES_REQUIRED` | Parameterized workflow builder missing test cases |
| HRS-028 | `GRAPH_CHECK_CASE_INVALID` | Workflow builder test case is invalid |
| HRS-029 | `GRAPH_BUILDER_EXCEPTION` | A graph workflow builder fails in a way that is not a check finding: its signature does not read, it raises an exception, it returns a value that is not a `GraphWorkflowSpec`, or it returns a spec that its own call did not build |
| HRS-030 | `GRAPH_SPEC_OUTSIDE_BUILDER` | `app.graph_workflow(...)` runs outside a registered graph workflow builder, or a start gets a spec that no builder built |
| HRS-031 | `GRAPH_INPUT_NOT_SERIALIZABLE` | kwargs value fails JSON serialization, also a lone surrogate in a string or a dict key |
| HRS-032 | `WORKFLOW_INVALID_ID` | supplied `workflow_id` is not a UUID |
| HRS-033 | `WORKFLOW_INVALID_DEFINITION_CONFIG` | A `WorkflowDefinition` class defines `Meta`, or sets `config` to a value that is not a `WorkflowDefinitionConfig`; raised when the class is created |
| HRS-034 | `GRAPH_INVALID_PRIORITY` | A `TaskNode` sets a `priority` outside 1–100; raised when the spec is built |
| HRS-035 | `GRAPH_NAIVE_GOOD_UNTIL` | A `TaskNode` sets a naive `good_until` (no `tzinfo`); raised when the spec is built |
| HRS-036 | `GRAPH_CHILD_GRAPH_DEPTH_LIMIT` | `horsies check`: a subworkflow nesting with no `waits_for` on its path would start a child workflow deeper than 32 |
| HRS-037 | `GRAPH_CHILD_GRAPH_SELF_NESTING` | `horsies check`: a subworkflow includes itself with the same kwargs and with no `waits_for` between, so its nesting never ends |
| HRS-038 | `GRAPH_TOO_MANY_NODES` | A `GraphWorkflowSpec` has more than 10,000 nodes; raised when the spec is built |
| HRS-039 | `GRAPH_CHECK_BUILD_LIMIT` | `horsies check`: the nesting walk of one root workflow built 320,000 child workflows (`MAX_CHECK_CHILD_GRAPH_BUILDS`, 10,000 nodes times a depth of 32) and stopped, so part of its nesting is not checked |
| HRS-040 | `GRAPH_ALLOW_FAILED_ONLY_REQUIRES_JOIN_ALL` | `AllowFailed.ONLY` on a node whose join is not `all` |
| HRS-041 | `GRAPH_ALLOW_FAILED_ONLY_NOT_A_DEPENDENCY` | A node that `AllowFailed.ONLY` lists is not a direct dependency of the node |
| HRS-042 | `GRAPH_ALLOW_FAILED_ONLY_EMPTY` | `AllowFailed.ONLY` with an empty dependency list |

### Task Definition (HRS-100-HRS-199)

<!-- members: HorsiesErrorCode part -->
| Code | Name | Description |
| ---- | ---- | ----------- |
| HRS-100 | `TASK_NO_RETURN_TYPE` | Task function missing return type |
| HRS-101 | `TASK_INVALID_RETURN_TYPE` | Return type is not `Result[T, TaskError]` |
| HRS-102 | `TASK_INVALID_OPTIONS` | Invalid task options |
| HRS-103 | `TASK_INVALID_QUEUE` | Invalid queue specification |
| HRS-104 | `TASK_PREDECORATED_NOT_SUPPORTED` | Task function is pre-decorated: it has a `__wrapped__` chain. Apply `@app.task()` to the raw function |
| HRS-105 | `TASK_STRICT_SIGNATURE_VIOLATION` | Task signature fails the strict check: a parameter that is not keyword-only (`*args`, `**kwargs`, positional), a type that is not allowed (for example `Any`, a bare container, `set`, `bytes`), or a return type that is not `Result[OkT, TaskError]` |
| HRS-107 | `TASK_SHARED_ASYNC_REQUIRES_ASYNC_DEF` | `execution=Execution.SHARED_ASYNC` on a function defined with `def`. Define it with `async def`, or use `SHARED_THREAD` |
| HRS-108 | `TASK_SHARED_THREAD_REQUIRES_DEF` | `execution=Execution.SHARED_THREAD` on a function defined with `async def`. Define it with `def`, or use `SHARED_ASYNC` |
| HRS-109 | `TASK_SHARED_EXECUTION_REQUIRES_TIMEOUT` | `SHARED_ASYNC` or `SHARED_THREAD` without `timeout_ms` |
| HRS-110 | `TASK_CANCEL_GRACE_REQUIRES_SHARED_ASYNC` | `cancel_grace_ms` with the execution class `SHARED_THREAD` |
| HRS-111 | `TASK_CANCEL_GRACE_OUT_OF_RANGE` | `cancel_grace_ms` outside `MIN_CANCEL_GRACE_MS` (100) to `MAX_CANCEL_GRACE_MS` (10,000) |
| HRS-112 | `TASK_INVALID_ERROR_CODE` | A declared error code is empty, not `UPPER_SNAKE_CASE`, or an exception class name. See [Declared Error Codes](#declared-error-codes) |
| HRS-113 | `TASK_DUPLICATE_ERROR_CODE` | A task declares one error code more than once |

### Configuration (HRS-200-HRS-299)

<!-- members: HorsiesErrorCode part -->
| Code | Name | Description |
| ---- | ---- | ----------- |
| HRS-200 | `CONFIG_INVALID_QUEUE_MODE` | Invalid queue mode or custom queue list: `custom_queues` in `DEFAULT` mode, missing or duplicate `custom_queues` in `CUSTOM` mode, or a `CustomQueueConfig.name` that is empty, has whitespace at the start or the end, is longer than 52 bytes of UTF-8 text (`QUEUE_NAME_MAX_BYTES`), or has no UTF-8 text |
| HRS-201 | `CONFIG_INVALID_CLUSTER_CAP` | Invalid cluster capacity |
| HRS-202 | `CONFIG_INVALID_PREFETCH` | Invalid prefetch setting |
| HRS-203 | `DATABASE_INVALID_URL` | Invalid broker URL |
| HRS-204 | `CONFIG_INVALID_RECOVERY` | Invalid recovery configuration |
| HRS-205 | `CONFIG_INVALID_SCHEDULE` | Invalid schedule configuration |
| HRS-206 | `CLI_INVALID_ARGS` | Invalid CLI arguments |
| HRS-207 | `WORKER_INVALID_LOCATOR` | Invalid worker locator |
| HRS-208 | `CONFIG_INVALID_RESILIENCE` | Invalid resilience configuration |
| HRS-209 | `CONFIG_INVALID_EXCEPTION_MAPPER` | Invalid exception mapper |
| HRS-210 | `MODULE_IMPORT_ERROR` | Module raised an error during import |
| HRS-211 | `DATABASE_INIT_FAILED` | Broker failed to initialize |
| HRS-212 | `CHECK_RESERVED_CODE_COLLISION` | User config value collides with a reserved built-in error code, or a task declares a built-in code or a reserved name as its own error code |
| HRS-213 | `CONFIG_INVALID_DATABASE_POOL` | A `PostgresConfig` pool value outside its range: `pool_size` outside 1 to 10,000, `max_overflow` outside 0 to 10,000, `pool_timeout_seconds` outside 0 to 4,294,967,295 s, or the `seconds` of `pool_recycle` outside 0 to 4,294,967,295 s. `pool_size=0` and `max_overflow=-1` (no limit in SQLAlchemy) are refused, and the help says to give a number. Also a `PostgresConfig` that sets a pool field removed in 0.7.0: `worker_pool_size` or `worker_max_overflow` (the help names `WorkerProfile.pool`), or `worker_child_pool_min_size`, `worker_child_pool_max_size` or `worker_child_pool_check` (the help names the `pool` field of each child kind that replaces it) |
| HRS-214 | `CONFIG_INVALID_CHILD_HOOK` | `on_child_start` or `on_handler_child_start` received a value that is not callable, or an async function |
| HRS-215 | `CONFIG_INVALID_KEEPALIVE` | A TCP value outside its range: with keepalives on, `tcp_keepalives.idle_seconds` or `tcp_keepalives.interval_seconds` outside 1 to 32,767 s, or `tcp_keepalives.probes` outside 1 to 127; or `tcp_user_timeout.milliseconds` outside 1 to 2,147,483,647 ms. The first value out of range is refused, in field order. Rust: `Horsies::new` refuses it |
| HRS-216 | `CONFIG_INVALID_RETENTION` | Invalid retention configuration |
| HRS-217 | `CHECK_LIVE_ASYNC_CONTEXT` | `check(live=True)` was called on a thread that runs an event loop; the live check did not run |
| HRS-218 | `CONFIG_INVALID_WORKER_PROFILE` | A worker profile in `AppConfig.worker_profiles` is not valid: a name a `--profile` argument cannot carry, a profile with no children, a claim limit above the capacity of the worker, a child pool whose `min_size` is above its resolved `max_size`, or a `PoolSize` below 3 (`PARENT_POOL_MIN_CONNECTIONS`) for the pool of the worker process (`ParentPool.max_size`). The message names the profile and the field path |
| HRS-219 | `CHECK_WORKER_CONNECTIONS` | `check(live=True)`: one worker of a profile opens more Postgres connections itself than the server has usable slots (the error also states what task code that sends adds: the `task_send_pool` of each child kind), or the server limit could not be read |
| HRS-220 | `CONFIG_OTEL_API_MISSING` | `AppConfig(tracing=OtelTracing())` and the OpenTelemetry API is not installed. The help names the extra: `pip install 'horsies[otel]'` |
| HRS-221 | `CONFIG_INVALID_TRACE_LINK` | A `TraceLinkTemplate` of `MonitoringUIConfig` that the core refuses: not an `http` or `https` URL with a host, not exactly one `{trace_id}`, a brace outside it, a byte outside printable ASCII, or more than 2,048 bytes. The note names the rule |
| HRS-222 | `EVENT_HANDLER_UNKNOWN_EVENT_TYPE` | An event handler registration names a value that is not an event type: in Python, `app.on_event(value)` with a class of another kind, the union `AnyEvent`, a name or an event instance. The Rust registration takes the event type as a type parameter |
| HRS-223 | `EVENT_HANDLER_INVALID_SIGNATURE` | An event handler cannot take the events of its type: in Python, a value that is not a function or a bound method, a generator function, a function that does not take a call with one event, or an event parameter annotated with another event type. The Rust compiler checks the handler |
| HRS-224 | `EVENT_HANDLER_DUPLICATE_NAME` | An earlier event handler of the app has the same name. In Python the name is `module.qualname` of the function: the same function registered twice, or two lambdas of one scope |
| HRS-225 | `EVENT_HANDLER_INVALID_NAME` | The name of an event handler is empty, longer than 255 characters, or `(unknown)`; in Python, also a function with no module name |
| HRS-226 | `EVENT_HANDLER_LIMIT` | The app has 32 event handlers already, the most that a handler child runs |
| HRS-227 | `CONFIG_INVALID_PAYLOAD` | A payload size bound (`warn_bytes` or `reject_bytes`) is not valid. Only the Rust and TypeScript clients raise it; in Python, `PayloadPolicy` refuses the value through its field bounds (a pydantic `ValidationError`) |
| HRS-228 | `OUTAGE_TOLERANCE_ABOVE_MAXIMUM` | The declared outage duration is above the largest value that the worker's heartbeat window and liveness regain bound allow. The message names the maximum. A worker raises it at its start |
| HRS-229 | `WINDOW_BELOW_REGAIN_FLOOR` | With `fail_stale_running` on, half of `running_stale_threshold_ms` is below the regain overhead of the liveness lock, so no outage tolerance is valid. The message names the smallest `running_stale_threshold_ms`. A worker raises it at its start |
| HRS-230 | `OUTAGE_TOLERANCE_INVALID` | An outage duration or a held results budget is outside its bound: a duration that is not a whole number of milliseconds, below 1 ms or above 3,600,000 ms; a budget of 0 bytes or above 16 GiB |
| HRS-231 | `HELD_RESULTS_BUDGET_WITHOUT_TOLERANCE` | A worker profile sets `held_results_budget` while the app declares `OutageTolerance.none()` |
| HRS-232 | `CHECK_INSTALLATION_READ_FAILED` | The live check could not read the installation id after the connection check passed: the statement failed (the cause is in the note), or the row does not decode |
| HRS-233 | `KEY_HORIZON_INVALID` | An idempotency key horizon (of the app, a task or a key) is outside 1 microsecond to 1825 days |
| HRS-234 | `KEY_HORIZON_ABOVE_RETENTION` | The key horizon of a task (its own, else the app's) is above the retention period of the task's history record: its queue's `queue_retention`, else the 30-day default |
| HRS-235 | `CONFIG_INVALID_APP_DATABASES` | An `app_databases` entry of the app config is not valid: a name that is not 1 to 63 bytes of `[a-z][a-z0-9_]*`, or more than 64 entries |

### Registry (HRS-300-HRS-399)

<!-- members: HorsiesErrorCode part -->
| Code | Name | Description |
| ---- | ---- | ----------- |
| HRS-300 | `TASK_NOT_REGISTERED` | Task not found in registry |
| HRS-301 | `TASK_DUPLICATE_NAME` | Duplicate task name |
| HRS-302 | `GRAPH_UNREGISTERED_TASK` | A workflow node names a task that the app of its workflow builder does not register. The Rust client raises it: `builder.task(node)` on a builder of an app that does not register the task, or registers it with another input or output type. The node is not added |
| HRS-303 | `GRAPH_BUILDER_DUPLICATE_NAME` | Two graph workflow builders are registered under one name |
| HRS-304 | `GRAPH_BUILDER_NOT_REGISTERED` | A child node or a schedule names a graph workflow builder that the app does not register |
