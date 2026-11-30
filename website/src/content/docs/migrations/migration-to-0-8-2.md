---
title: Migrating to 0.8.2
section: site
summary: What to change to upgrade from 0.8.1 to 0.8.2 - the upgrade order (stop every process, drain tasks and workflows, three database migrations), then the renamed names by area - errors and codes, results and reads, tasks and sends, retry policy, workflows, config, health reads, monitoring and the web mount, schedules, reruns and events - and the stored rows that fail closed.
related: [../changelog, migration-to-0-8-0, ../tasks/error-types, ../tasks/errors, ../configuration/app-config, ../monitoring/web-ui-mount, ../concepts/workflows/workflow-api]
tags: [migration, 0.8.2, breaking-changes, renames, database-migrations, drain, fail-closed]
---

0.8.2 renames public names so that one concept has one name in every client. No old name stays as an alias. An old name fails at import, at call or at parse. This page lists each rename by area, then the stored rows that fail closed, then the database migrations. The full list of changes is in the [Changelog](/horsies/changelog/).

## Upgrade order

1. Stop every worker, scheduler and producer of 0.8.1.
2. Drain the tasks and the workflows before the upgrade. A stored row that holds an old key or an old code text fails closed in 0.8.2. See [Stored rows that fail closed](#stored-rows-that-fail-closed).
3. Change the code with the tables below. Run `horsies check <app>` and fix each refusal.
4. Upgrade every process together. The first start applies the database migrations. See [Database migrations](#database-migrations).
5. Start the workers, the scheduler and the producers on 0.8.2.

A process of an earlier build that starts after a migration is refused. A database that a migration changed does not go back to an earlier build.

## Errors and codes

| 0.8.1 | 0.8.2 |
|---|---|
| `ErrorCode` (the `HRS-nnn` codes) | `HorsiesErrorCode` |
| `format_rust_style()` of `HorsiesError`, `ValidationReport`, `MultipleValidationErrors` | `format_diagnostic()` |
| `BrokerOperationError`, `BrokerErrorCode`, `BrokerOperationFailedCode` | `DatabaseOperationError`, `DatabaseErrorCode`, `DatabaseOperationFailedCode` |
| `BrokerResult` | `DatabaseResult` |
| each `Broker*` class, for example `BrokerOperationFailed`, `BrokerEnqueueFailed`, `BrokerPayloadMismatch` | the `Database*` class of the same name, for example `DatabaseOperationFailed` |
| `BrokerError` (read failure) | `ReadDatabaseError` |
| `HandleOperationError`, `HandleErrorCode` | `WorkflowHandleError`, `WorkflowHandleErrorCode` |
| `Handle<Variant>`, for example `HandleWorkflowNotFound` | `WorkflowHandle<Variant>`, for example `WorkflowHandleNotFound` |
| `OperationalErrorCode` | `OperationalCode` |
| `SubWorkflowError` | `SubWorkflowFailure` |
| `FlattenedException` | `ExceptionRecord` |
| `WorkflowContextMissingIdError` | `WorkflowContextMissingId` |
| `CoreStartFailed` | `RuntimeStartFailed` |
| `TaskActionWorkflowTask` | `TaskActionIsWorkflowTask` |
| `TaskActionDbOperationFailed`, `MonitoringQueryDbOperationFailed` | `TaskActionDatabaseOperationFailed`, `MonitoringQueryDatabaseOperationFailed` |
| field `exception` of a catalog error class | `cause` |
| `broker_error_cause(error)` | the method `error.failure_cause()` |
| `TaskError.error_code` | `TaskError.code` |

Code texts:

| 0.8.1 | 0.8.2 |
|---|---|
| `DB_OPERATION_FAILED` | `DATABASE_OPERATION_FAILED` |
| `DB_PING_FAILED` | `DATABASE_PING_FAILED` |
| `BROKER_ERROR` | `DATABASE_ERROR` |
| `BROKER_INVALID_URL` | `DATABASE_INVALID_URL` |
| `BROKER_INIT_FAILED` | `DATABASE_INIT_FAILED` |
| `CONFIG_INVALID_BROKER_POOL` | `CONFIG_INVALID_DATABASE_POOL` |
| `NO_BROKER` | `NO_DATABASE` |
| `MODULE_EXEC_ERROR` | `MODULE_IMPORT_ERROR` |
| `WORKFLOW_INVALID_CTX_FROM` | `WORKFLOW_INVALID_CONTEXT_FROM` |
| `WORKFLOW_CTX_PARAM_MISSING` | `WORKFLOW_CONTEXT_PARAMETER_MISSING` |
| `WORKFLOW_CTX_MISSING_ID` | `WORKFLOW_CONTEXT_MISSING_ID` |
| `SUBWORKFLOW_FAILED` | `SUB_WORKFLOW_FAILED` |
| `QUERY_REFUSED` | `INVALID_INPUT` |

The `HRS-nnn` numbers do not change. The generated code enums (`OperationalCode`, `ContractCode`, `RetrievalCode`, `OutcomeCode`, `HorsiesErrorCode`, `DatabaseErrorCode` and the other generated ones) are `StrEnum`. `str(code)` and `f"{code}"` give the code text, for example `DATABASE_ERROR`. Matching, comparison and the stored text do not change.

New:

- `UNKNOWN_CUSTOM_CODE` in `RetrievalCode`. A read of a stored error whose custom code the declared code type does not name gives it, in place of `RESULT_DESERIALIZATION_ERROR`. A task cannot declare this text as its own code.
- `TaskActionOutcomeUnknown` with the code `OUTCOME_UNKNOWN`, a new outcome of a cancel.
- `TaskSendAsyncContext.retryable` is `False`.
- `TaskSendIdempotencyKeyConflict.retryable` is `False`. A repeat of the same send does not complete it, and `resend` refuses it.

## Results and reads

| 0.8.1 | 0.8.2 |
|---|---|
| `TaskResult` as the return type of a task body | `Result[T, TaskError]` (`Ok(value)` or `Err(TaskError(...))`) |
| `TaskResult` as the value of a read | `ReadResult[T, TaskError]`: `Ok[Succeeded[T]]`, `Ok[Failed[TaskError]]` or `Err[ReadError]` |
| `TaskResult` as an `args_from` parameter | `TaskOutcome[T, TaskError]` (`Succeeded(value)` or `Failed(task_error)`) |
| `timeout_ms` on `TaskHandle.get`, `Horsies.get_result`, `get_raw_result`, `WorkflowHandle.get` and their `_async` forms | `wait_ms` |
| `TaskInfo.raw_result`, `TaskInfo.decoded_result`, `TaskInfo.result_decoded` | `TaskInfo.result`: `ResultSlotNotRequested()`, `ResultSlotNotStored()` or `ResultSlotStored(value)` |
| `RawResultRecord` | `StoredResult` |
| `StoredResult.raw_result` | `StoredResult.envelope` |
| `TaskInfo.queue_name` | `TaskInfo.queue` |
| `TaskInfo.enqueued_at` | `TaskInfo.due_at` |
| `e` parameter of `unwrap_or_raise` | `exception` |

`Horsies.task(timeout_ms=...)`, the run time limit, keeps its name.

The read error classes take the prefix `Read`: `ReadWaitTimeout`, `ReadTaskNotFound`, `ReadWorkflowNotFound`, `ReadResultNotAvailable`, `ReadResultNotReady`, `ReadWaitInsideTask`, `ReadAsyncContext`, `ReadInvalidInput`, `ReadResultDeserializationError`, `ReadUnknownCustomCode`, `ReadNoTypeAvailable`, `ReadWorkflowContextMissingId`, `ReadDatabaseError`. `ReadError` is the union.

A node result read of an id that no workflow has gives `WORKFLOW_NOT_FOUND`. A node id that the workflow does not have gives `NODE_NOT_FOUND`. `RESULT_NOT_READY` now means a node that exists and stores no result yet.

`TaskError[C]` is generic in the type of its custom code, with the default `str`. A task that declares `error_codes=E` and returns `Result[T, TaskError[E]]` passes members of `E`. A `str` code in such a task is `RETURN_TYPE_MISMATCH`.

## Tasks and sends

| 0.8.1 | 0.8.2 |
|---|---|
| `Horsies.task(task_name, func)` | `Horsies.task(name, function)` |
| `Horsies.task(queue_name=...)`, `TaskOptions.queue_name` | `queue=`, `TaskOptions.queue` |
| `TaskFunction.task_queue_name` | `TaskFunction.queue` |
| `TaskFunction.task_error_codes` | `TaskFunction.error_codes` |
| `TaskNode.fn`, `NodeFactory(fn)`, `SourceLocation.from_function(fn)` | `function` |
| `TaskFunction.retry_send`, `retry_send_async` | `resend`, `resend_async` |
| `TaskSendRetryable`, `WorkflowStartRetryable` | `TaskSendResendable`, `WorkflowStartResendable` |
| `TaskSendOptions` (the object `with_options()` returns) | `TaskFunctionWithOptions` |
| `RetentionChoice` | `SendRetention` |
| `TaskSendSubject.queue_name` | `TaskSendSubject.queue` |
| `resend_on_transient_err` | `resend_on_transient_error` |

Removed: `TaskFunction.schedule`, `schedule_async`, `retry_schedule`, `retry_schedule_async`, and the `schedule` and `schedule_async` methods of the `with_options()` object. A delayed send is a send option: `task.with_options(delay_seconds=N).send(...)`. `delay_seconds` is a whole number of seconds, 0 or more. `None`, the default, sends now.

A send refuses a `timeout_ms` that no worker accepts (not an int, below 1000 ms or above 4294967295 ms) with `VALIDATION_FAILED`, and writes nothing. A send of a `SHARED_ASYNC` or `SHARED_THREAD` task with no `timeout_ms` is refused the same way.

## Retry policy

| 0.8.1 | 0.8.2 |
|---|---|
| `RetryPolicy.intervals` | `intervals_seconds` |
| `RetryPolicy.fixed(intervals)` | `RetryPolicy.fixed(intervals_seconds)` |
| `auto_retry_for` | `retry_for` |

An entry of `retry_for` is a member of a built-in code enum (`OperationalCode`, `ContractCode`, `RetrievalCode`, `OutcomeCode`) or a member of the `Enum` class that the task declares with `error_codes=`. `@app.task` refuses a plain `str`, a member of another `Enum` class, and a custom member of a task with no `error_codes=` enum, with `TASK_INVALID_OPTIONS` (`HRS-102`). A task that retries on its own code declares the code in an `Enum` class.

## Workflows

| 0.8.1 | 0.8.2 |
|---|---|
| `app.workflow(name=..., tasks=[...])`, `WorkflowSpec.tasks` | `nodes` |
| `WorkflowHandle.tasks()`, `tasks_async()` | `nodes()`, `nodes_async()` |
| `WorkflowTaskInfo` | `WorkflowNodeInfo` |
| `WorkflowTaskStatus`, `WORKFLOW_TASK_TERMINAL_STATES` | `WorkflowNodeStatus`, `WORKFLOW_NODE_TERMINAL_STATES` |
| `task_index` on `WorkflowContext` and `WorkflowMeta` | `node_index` |
| `results_by_id`, `summaries_by_id` parameters of `WorkflowContext.from_serialized` | `results_by_node_id`, `summaries_by_node_id` |
| `SubWorkflowSummary.total_tasks`, `completed_tasks`, `failed_tasks`, `skipped_tasks` | `total_nodes`, `completed_nodes`, `failed_nodes`, `skipped_nodes` |
| `WorkflowMeta` | `WorkflowMetadata` |
| the task parameter `workflow_ctx` | `workflow_context` |
| `allow_failed_deps` | `allow_failed_dependencies` |
| `workflow_ctx_from` | `workflow_context_from` |
| `workflow_def`, `workflow_def_cls` | `workflow_definition` |
| `WorkflowHandle.out_type` | `WorkflowHandle.output_type` |
| `slugify` | `node_id_from_text` |
| `@app.workflow_builder(cases=...)`, `get_workflow_builders()` | `@app.check_workflow_builder(cases=...)`, `get_check_workflow_builders()` |
| `TaskNode.name`, `SubWorkflowNode.name` | `TaskNode.task_name`, `SubWorkflowNode.workflow_name` |
| `build_with(app, **params)` | `build_with(app, **parameters)` |
| `WorkflowHandle.for_id(text, broker)` | `Horsies.workflow_handle(workflow_id)` |
| `WorkflowSpec.retry_start`, `retry_start_async` | `resend_start`, `resend_start_async` |
| `pause_workflow()` and `resume_workflow()` as async calls | blocking calls; the async forms are `pause_workflow_async()` and `resume_workflow_async()` |
| `pause_workflow_sync()`, `resume_workflow_sync()` | removed |

`Horsies.workflow_handle(workflow_id)` returns `Err(WorkflowHandleInvalidWorkflowId)` for text that is not a UUID.

A workflow with no output node declares `WorkflowDefinition[NoWorkflowOutput]`. `WorkflowDefinition[None]` or `WorkflowDefinition[Any]` with no `config.output` raises `HRS-025` (`WORKFLOW_OUTPUT_TYPE_MISMATCH`). `get()` of its handle, and the outcome of its sub-workflow node, give `NoWorkflowOutput`. The terminal-node map `WorkflowTerminalResults` is removed. Read the nodes with `results()`, `nodes()` and `result_for()`.

A workflow start refuses a shared-class task node with no `timeout_ms`, and names the node.

## App and config

| 0.8.1 | 0.8.2 |
|---|---|
| `AppConfig.broker` | `AppConfig.database` |
| `Horsies(config, run_schema_migrations=..., assume_initialized=...)` and `PostgresBroker(...)` with the same flags | `schema_mode=SchemaMode.MIGRATE_AND_VALIDATE`, `OBSERVE_ONLY` or `ASSUME_INITIALIZED` |
| `on_child_process_start` | `on_child_start` |
| `ChildProcessStartHook`, `get_child_process_start_hooks` | `ChildStartHook`, `get_child_start_hooks` |
| `Horsies.list_tasks()` | `Horsies.registered_task_names()` |
| `validate_queue_name(queue_name)` | `validate_queue(queue)` |
| `PostgresConfig.session_database_url` | `session_database`: `SessionDatabaseSameAsDatabaseUrl()` (default) or `SessionDatabaseSeparate(url)` |
| `tcp_keepalives` switch with `tcp_keepalives_idle`, `tcp_keepalives_interval`, `tcp_keepalives_count` | `tcp_keepalives`: `TcpKeepalivesOn(idle_seconds, interval_seconds, probes)` or `TcpKeepalivesOff()` |
| `tcp_user_timeout_ms` (`0` meant the system default) | `tcp_user_timeout`: `TcpUserTimeoutAfter(milliseconds)` or `TcpUserTimeoutSystemDefault()` |
| `pool_recycle` (`-1` meant never) | `PoolRecycleAfterSeconds(seconds)` or `PoolRecycleNever()` |
| `pool_timeout` | `pool_timeout_seconds` |
| `AppConfig.cluster_wide_cap` as an int or `None` | `ClusterCap(tasks)` or `NoClusterCap()` (default) |
| `RecoveryConfig.auto_requeue_stale_claimed`, `auto_terminate_orphaned_workflow_tasks`, `auto_fail_stale_running` | `requeue_stale_claimed`, `terminate_orphaned_workflow_tasks`, `fail_stale_running` |
| `RecoveryConfig.phase2_quarantine_after_attempts` | `finalization_quarantine_after_attempts` |
| `RetentionConfig.paused_workflow_auto_cancel_after` | `paused_workflow_cancel_after` |
| `partition_maintenance_interval_s`, `retention_sweep_interval_s` | `partition_maintenance_interval_seconds`, `retention_sweep_interval_seconds` |
| `RetentionConfig.queue_class(queue_name)` | `resolve_queue_retention_class(queue)` |
| `RetentionConfig.registrable_classes()` | `registrable_periods()` |
| `WorkerResilienceConfig.db_retry_initial_ms`, `db_retry_max_ms`, `db_retry_max_attempts` | `database_retry_initial_ms`, `database_retry_max_ms`, `database_retry_max_attempts` |
| `check` of `IsolatedPool`, `SharedPool`, `ResolvedPool` | `pre_ping` |
| `ChildPreload.NONE` | `ChildPreload.NO_PRELOAD` |
| `PostgresBroker.get_raw_result_record(timeout_ms)` | `wait_ms` |
| `PostgresBroker.enqueue(enqueue_delay_seconds)` | `delay_seconds` |

`set_role` takes an `AppRole`: `AppRole.PRODUCER`, `AppRole.WORKER` or `AppRole.SCHEDULER`.

An old config key fails at parse, and the error names the key. `check()` returns a `ValidationReport`. An empty report is a pass. `MultipleValidationErrors` is still the exception that carries a report.

CLI: `--loglevel` is `--log-level` on every command. `horsies metrics --listen` is `--metrics-listen`. `horsies web --auth` is `--authorization`. An old flag exits with code 2.

The error code `BROKER_INVALID_URL` (`HRS-203`) is `DATABASE_INVALID_URL`.

## Health reads

| 0.8.1 | 0.8.2 |
|---|---|
| `ping_workers(target_worker_id=..., timeout_seconds=..., min_responses=None)` | `ping_workers(target=PingTargetEveryWorker() \| PingTargetWorker(worker_id), wait_ms=2000, min_responses=MinResponsesFullWindow() \| MinResponsesAtLeast(count))` |
| `get_worker_state_history(limit=None)` | `limit=WorkerHistoryLimitAllRetained()` or `WorkerHistoryLimitNewest(count)` |
| `PostgresBroker.get_stale_tasks`, `get_expired_tasks` returning `list[dict]` | `Horsies.get_stale_tasks(threshold_minutes)` and `get_expired_tasks()` returning a `BoundedTaskList` (`BoundedTaskListComplete` or `BoundedTaskListTruncated`) of `StaleTaskRow` or `ExpiredTaskRow` |
| `get_class_coverage`, `get_class_report` | `get_execution_class_coverage`, `get_execution_class_report` |
| `ClassCoverage`, `ClassReport`, `ClassBudget`, `ClassBudgets`, `WorkerClassLoad` | `ExecutionClassCoverage`, `ExecutionClassReport`, `ExecutionClassBudget`, `ExecutionClassBudgets`, `WorkerExecutionClassLoad` |
| `ClassCapacity` | removed |
| `WorkerStateSnapshot.processes` | `child_count` |
| `max_claim_batch`, `max_claim_per_worker` | `claim_limits: ClaimLimits` |
| `class_capacity` | `execution_class_budgets` |
| `LivenessReport.db_latency_ms`, `db_reachable` | `LivenessReport.database`: `DatabasePing` or `DatabaseUnreachable` |
| `WORKER_STATE_LIVE_WINDOW_S` | `WORKER_STATE_LIVE_WINDOW_SECONDS` |
| `WorkerPingInfo`, `DownSlotInfo`, `BudgetLoadInfo`, `ClassReportInfo` and the other `*Info` copies of the health types | the health types of `horsies.monitoring`: `WorkerPong`, `DownSlot`, `BudgetLoad`, `ExecutionClassReport` |

The variant classes of the health unions take the prefix of their union: `SnapshotProfileNamed`, `SnapshotProfileNotRecorded`, `SlotHealthAllServing`, `SlotHealthSlotsDown`, `StreamCoverageStateServed`, `StreamCoverageStateNoCapacity`, `StreamCoverageStateUnserved`, `StreamWaitDue`, `StreamWaitNoneDue`.

## Monitoring and the web mount

| 0.8.1 | 0.8.2 |
|---|---|
| each `horsies.monitoring` function with `broker: PostgresBroker` first | `app: Horsies` first |
| `list_tasks(sort_by=..., sort_dir='asc' \| 'desc')` | `sort_field=...`, `sort_direction=SortDirection.ASCENDING \| DESCENDING` |
| `list_workflow_runs(name=...)` | `workflow_name=...` |
| `get_workflow_node(broker, workflow_id, task_index)` | `get_workflow_node(app, workflow_id, node_index)` |
| `task_stats()` | `task_status_counts()` |
| `elapsed_s()`, `span_s()`, `nz()` | `elapsed_seconds()`, `duration_seconds()`, `none_if_blank()` |
| monitoring `TaskAttemptInfo` | `TaskAttemptDetail` |
| `LeafTaskInfo`, field `leaf` | `TaskRowInfo`, field `task_row` |
| monitoring `WorkflowNodeInfo` | `WorkflowNodeSummary` |
| `WorkflowTaskDetail` | `WorkflowNodeDetail` |
| `cancel_task(broker, task_id, include_running=...)` | `cancel_task(app, task_id, policy=CancelPolicy.INCLUDE_RUNNING)`; the default is `CancelPolicy.PENDING_OR_CLAIMED_ONLY` |
| `ErrorCategory.DOMAIN` | `ErrorCategory.CUSTOM` |
| `horsies.web.auth` | `horsies.web.authorization` |
| `create_monitoring_app(app, auth_policy=..., config=..., actions_enabled=...)` | `create_monitoring_app(app, *, authorization_policy, ui=None, actions=Actions.ENABLED)` |
| `MonitoringAuthPolicy` | `MonitoringAuthorizationPolicy` |
| `TrustedHeader(header_name, allow_actions=...)` | `TrustedHeader(header_name, *, actions=Actions.ENABLED \| DISABLED)` |
| `NoTraceLink` | `TraceLinkText`; `TraceLink` is the union `TraceLinkTemplate \| TraceLinkText` |

The variant classes of the monitoring timing unions take the prefix of their union, for example `AttemptClaimsCountedInfo` (was `ClaimsCountedInfo`), `SegmentEndClosedInfo`, `SegmentSourceNodeInfo`, `NodeEndpointTerminalInfo`, `TimingConflictClockOrderInfo`, `PauseEndResumedInfo`, `BreakdownGroupValue`, `BreakdownGroupUnclaimed`. A timing segment that has an end is `closed`, in place of `ended`.

Web API clients:

- `POST /api/tasks/{id}/cancel` takes the body `{"policy": "PENDING_OR_CLAIMED_ONLY" | "INCLUDE_RUNNING"}`. The key `include_running` gets 422. The pause, resume and workflow cancel routes take no key. A key that a route does not know gets 422.
- A query parameter that a route does not know gets 422. A route that reads no query parameter ignores a parameter, as before.
- Query parameters: `sort_field` (was `sort_by`), `sort_direction` with `ASCENDING` or `DESCENDING` (was `sort_dir` with `asc` or `desc`), `workflow_name` on `GET /api/workflows` (was `name`). `error_category=DOMAIN` gets 400; use `CUSTOM`.
- Routes: `GET /api/tasks/status-counts` replaces `GET /api/tasks/stats`. The segment `{node_index}` replaces `{task_index}` in `GET /api/workflows/{workflow_id}/tasks/{node_index}`.
- JSON keys: `task_id` and `workflow_id` (were `id`), `workflow_name` (was `name`), `queue` (was `queue_name`), `node_index` (was `task_index`), `workflow_node_index` (was `workflow_task_index`), `is_sub_workflow` (was `is_subworkflow`), `task_row` (was `leaf`), `execution_seconds`, `queue_seconds`, `wall_seconds`, `snapshot_age_seconds`, `uptime_seconds` (were `exec_s`, `queue_s`, `wall_s`, `snapshot_age_s`, `uptime_s`). The sort values of `GET /api/tasks` are `queue`, `queue_seconds` and `execution_seconds`.
- `GET /api/meta` sends `"actions": "ENABLED" | "DISABLED"` in place of `"actions_enabled"`.
- Worker and class routes: `processes` is `child_count`; `queue_name` is `queue`; `live_window_s` is `live_window_seconds`; `slot_health` is `{kind, slots}` and `down_slots` is removed; the wait kind `waiting` is `due` with `wait_seconds`.
- Error code texts of a failed read or action are the new texts from [Errors and codes](#errors-and-codes).

The web UI of the same build reads the new form. A reader outside the build must change.

## Schedules

| 0.8.1 | 0.8.2 |
|---|---|
| `TaskSchedule.queue_name` | `queue` |
| the tag `type` of a pattern | `kind` |
| `WeeklySchedule.days` | `weekdays` |
| `MonthlySchedule.day` | `day_of_month` |
| `IntervalSchedule(seconds=, minutes=, hours=, days=)` | `IntervalSchedule(every=timedelta(...))` |
| `IntervalSchedule.total_seconds()` | removed |

`every` is a whole number of seconds from 1 second to 365 days. A fraction of a second, a length of zero or less, and a length above 365 days are refused.

The stored schedule hash keeps its form. An interval that the earlier build held in another split of its length gets a new hash, for example `seconds=90` (now `PT1M30S`). At the first start, `next_run_at` of that schedule resets one time to the next slot after the database time. `run_count`, `last_run_at` and `last_task_id` stay. The slots between the old `next_run_at` and the start do not fire, also with `catch_up_missed`.

## Reruns

| 0.8.1 | 0.8.2 |
|---|---|
| `Horsies.rerun_task`, `rerun_task_async` | `Horsies.rerun_task_in`, `rerun_task_in_async` |
| the free function `rerun_task` | `rerun_task_in_async` |
| `RerunTask` | `RerunCommand` |
| `RerunTask.deadline` | `RerunCommand.good_until` |
| `RerunTask.caller_key` | `RerunCommand.idempotency_key` |
| `RerunKeyConflict.reserved_by_task_id` | `owner_task_id` |
| `RerunSourceCorrupt.exception` | `RerunSourceCorrupt.detail` (the text) |
| the rerun code `CALLER_KEY_REFUSED` | `IDEMPOTENCY_KEY_REFUSED` |

A rerun checks the `retry_for` codes of the stored options of its source against the declared custom codes of the tasks that the calling app registers. A custom code that the task does not declare is refused with `RETRY_CODE_NOT_DECLARED`. A custom code of a task that the app does not register is refused with `TASK_NOT_REGISTERED`. Neither refusal is retryable, and neither writes. A stored list of built-in codes only, or no retry policy, needs no registered task.

## Events and metrics

| 0.8.1 | 0.8.2 |
|---|---|
| `child_kind` of the events `AttemptPlaced`, `ChildStarted`, `ChildReplaced`, `SlotDown`, `SlotRecovered` | `child_execution` |
| `AttemptErrorCodeUser`, `AttemptErrorCodeUserOverBound` | `AttemptErrorCodeCustom`, `AttemptErrorCodeCustomOverBound` |
| `ResourceShortage.errno_name` | `ResourceShortage.errno` |
| `EventHandler.kind` | `EventHandler.handler_kind` |

`EVENT_CONTRACT_VERSION` is 9. The label `kind` of the metrics `horsies.worker.children.started`, `horsies.worker.children.replaced`, `horsies.worker.child.boot.duration` and `horsies.worker.slots.down` is `execution`. The attribute `horsies.child.kind` is `horsies.child.execution`. The Grafana dashboard uses the new label. A query or an alert rule of your own that groups by `kind` must change. The values of the label `error_code` change with the code texts above.

## Stored rows that fail closed

A row that an earlier build stored is not rewritten, except where [Database migrations](#database-migrations) say so. These rows fail closed. Drain them before the upgrade.

| Stored row | Effect in 0.8.2 |
|---|---|
| A task input with the context key `workflow_ctx` (now `workflow_context`) | The task fails closed. |
| A task or workflow node with `intervals` or `auto_retry_for` in its stored retry policy | The worker refuses the task before its body runs (`WORKER_SERIALIZATION_ERROR`). A workflow node with such options fails at promotion. |
| A stored task error with the old code text `DATABASE_ERROR`, `WORKFLOW_CONTEXT_MISSING_ID` or `SUB_WORKFLOW_FAILED` in its old form | A read of the stored result, node result or workflow error gives `RESULT_DESERIALIZATION_ERROR`. The monitoring node detail gives `HISTORY_CONTRACT_VIOLATION`. Lists, counts and facets show the old text as a `DOMAIN` code. A stored `retry_for` text with an old code matches no code. |
| A stored `SubWorkflowSummary` with the keys `total_tasks`, `completed_tasks`, `failed_tasks` or `skipped_tasks` | The read raises `ValueError` that names the key. |
| A stored error with the plain custom code text `UNKNOWN_CUSTOM_CODE` | The read gives `RESULT_DESERIALIZATION_ERROR`. |
| A `COMPLETED` workflow with no output node, stored in the old form (envelope with `__h_outputless_terminals__`) | Every client reads it as `RESULT_DESERIALIZATION_ERROR`. A parent node that takes it as the result of a child fails with `RESULT_DESERIALIZATION_ERROR`. |

The stored form of a task error keeps the code under the key `error_code`. The stored retry policy holds the text of each code, as before. The table `horsies_workflow_tasks`, its columns, and the SQL function parameters keep their names.

## Database migrations

The first start of 0.8.2 applies these migrations:

| Migration | Effect |
|---|---|
| 1007 | Writes the code text `SUB_WORKFLOW_FAILED` in `horsies_task_error_envelope` and `horsies_workflow_child_node_result`. It writes no row. |
| 1008 | Replaces nine functions in place and writes no row. The four validation functions of the retry policy of a workflow node read `intervals_seconds` and `retry_for`. The five monitoring functions that hold the code category take `CUSTOM`; a `DOMAIN` argument gets SQLSTATE `22023`. |
| 1009 | Replaces four functions in place, drops `horsies_workflow_outputless_result` and writes no row. The result of a `COMPLETED` workflow with no output node is the plain envelope `{"__h_task_result__":true,"ok":null,"err":null}`. |

The database does not go back to an earlier build after these migrations.

## Things to Avoid

**Do not start a process of 0.8.1 after the first start of 0.8.2.** The core refuses it.

**Do not upgrade the processes one by one.** Stop all of them, then upgrade all of them together.

**Do not upgrade with live tasks or workflows in the queue.** A stored row with an old key or an old code text fails closed. Drain them first.
