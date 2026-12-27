---
title: Switching to 0.8.2
summary: What to change to move a horsies 0.8.1 Rust app to 0.8.2 - the upgrade order (stop every process, drain tasks and workflows, three database migrations), the renamed Rust names by area, the new minimum Rust and sqlx versions, and the stored rows that fail closed.
related: [../configuration/app-config, ../tasks/errors, ../tasks/retrieving-results, ../concepts/workflows/workflow-api, ../monitoring/web-ui-mount, ../operations/rerun-in-your-transaction, ../../migrations/migration-to-0-8-2, ../../changelog]
tags: [rust, migration, 0.8.2, 0.8.1, breaking-changes, renames, drain, fail-closed]
---

# Switching to 0.8.2

0.8.2 renames public names so that one concept has one name in every client. No old name stays as an alias. This page lists the Rust renames by area. The Python names are on [Migrating to 0.8.2](/perennial/migrations/migration-to-0-8-2/). The full list is in the [Changelog](/perennial/changelog/).

## Switch Order

1. Stop every worker, scheduler and producer of 0.8.1.
2. Drain the tasks and the workflows before the upgrade. A stored row with an old key or an old code text fails closed. See [Stored Rows That Fail Closed](#stored-rows-that-fail-closed).
3. Change the code of the app by the tables below, and build it.
4. Upgrade every process together. The first start applies the migrations 1007, 1008 and 1009. These migrations are the same for every client; the Python page lists their effects.
5. Start the workers, the scheduler and the producers on 0.8.2.

A process of an earlier build that starts after a migration is refused. A database that a migration changed does not go back to an earlier build.

## Build

| 0.8.1 | 0.8.2 |
|-------|-------|
| `rust-version = "1.91"` | `rust-version = "1.95"`; the repository pins Rust 1.95.0 |
| The feature `sqlx` builds against sqlx 0.8 | sqlx 0.9 |

## Errors and Codes

| 0.8.1 | 0.8.2 |
|-------|-------|
| `ErrorCategory` (family of an `HRS-nnn` error) | `HorsiesErrorCategory`; the monitoring `ErrorCategory` keeps its name |
| `CheckReport` | removed; `check()` and `check_live()` carry a `ValidationReport` |
| `Horsies::new`, `with_schema_mode`, `with_core_connection` returning a `CheckReport` error | `Result<Horsies, ValidationReport>`; `ValidationReport` converts into `HorsiesError` |
| `AppConfigError::Broker` | `AppConfigError::DatabaseInvalidUrl` |
| `WorkflowHandleError::WorkflowNotFound` | `NotFound` |
| `TaskSendError::SendSuppressed` | `Suppressed`; the code `SEND_SUPPRESSED` does not change |
| `MonitoringQueryError::DatabaseOperationFailed.source`, `HistoryContractViolation.source` | `cause` |
| `MonitoringQueryError::QueryRefused` | `InvalidInput` |
| `TaskErrorCode::User`, `Library` | `TaskErrorCode::Custom`, `BuiltIn` |
| `TaskError::user`, `library` | `TaskError::custom`, `built_in` |
| `UserErrorCode` (trait and derive), `code()` | `CustomErrorCode`, `as_str()` |
| `UserCode`, `UserCodeRefused`, `events::UserCodeText` | `CustomCode`, `CustomCodeRefused`, `events::CustomCodeText` |
| `TaskErrorCode::text()`, `BuiltInTaskCode::value()` (a `String`) | `as_str()` (a `&str`) |
| `AttemptErrorCode::User`, `UserOverBound` | `Custom`, `CustomOverBound` |

Code texts:

| 0.8.1 | 0.8.2 |
|-------|-------|
| `DB_OPERATION_FAILED` | `DATABASE_OPERATION_FAILED` |
| `DB_PING_FAILED` | `DATABASE_PING_FAILED` |
| `BROKER_ERROR` | `DATABASE_ERROR` |
| `BROKER_INVALID_URL` (`HRS-203`) | `DATABASE_INVALID_URL` |
| `BROKER_INIT_FAILED` | `DATABASE_INIT_FAILED` |
| `CONFIG_INVALID_BROKER_POOL` | `CONFIG_INVALID_DATABASE_POOL` |
| `NO_BROKER` | `NO_DATABASE` |
| `MODULE_EXEC_ERROR` | `MODULE_IMPORT_ERROR` |
| `WORKFLOW_INVALID_CTX_FROM` | `WORKFLOW_INVALID_CONTEXT_FROM` |
| `WORKFLOW_CTX_PARAM_MISSING` | `WORKFLOW_CONTEXT_PARAMETER_MISSING` |
| `WORKFLOW_CTX_MISSING_ID` | `WORKFLOW_CONTEXT_MISSING_ID` |
| `SUBWORKFLOW_FAILED` | `SUB_WORKFLOW_FAILED` |
| `QUERY_REFUSED` | `INVALID_INPUT` |
| `CALLER_KEY_REFUSED` | `IDEMPOTENCY_KEY_REFUSED` |

New: the code `UNKNOWN_CUSTOM_CODE` in `RetrievalCode`. A read of a stored error whose custom code the declared code type does not name gives it, in place of `RESULT_DESERIALIZATION_ERROR`.

## Reads

| 0.8.1 | 0.8.2 |
|-------|-------|
| `ReadError`, `WorkflowReadError`: `WaitTimedOut` | `WaitTimeout` |
| `StoredResultUnreadable` | `ResultDeserializationError` |
| `UnknownUserCode` (variant and struct) | `UnknownCustomCode`; its field `code` is `stored_code` |
| `Database` | `DatabaseError`; its field `code` is `database_code` |
| `WorkflowContextError::Unreadable` | `ResultDeserializationError` |
| the parameter `limit` of the reads and their blocking views | `wait` |
| `Horsies::task_handle_of` | `Horsies::task_handle` |
| `TaskInfo::result: Option<R>` | `ResultSlot<R>`: `NotRequested`, `NotStored`, `Stored(R)` |
| `TaskInfo.queue_name`, `enqueued_at` | `queue`, `due_at` |

A node result read of an id that no workflow has gives `WORKFLOW_NOT_FOUND`. A node id that the workflow does not have gives `NODE_NOT_FOUND`. `RESULT_NOT_READY` now means a node that exists and stores no result yet.

## Tasks, Sends and Retry

| 0.8.1 | 0.8.2 |
|-------|-------|
| `TaskFunction::retry_send`, `blocking::TaskFunctionView::retry_send` | `resend` |
| `TaskFunctionSendOptions`, `blocking::TaskFunctionSendOptionsView`, the generated `<task>::SendOptions` | `TaskFunctionWithOptions`, `blocking::TaskFunctionWithOptionsView`, `<task>::WithOptions`; the options value `TaskSendOptions` keeps its name |
| `TaskFunction::queue_name()` | `queue()` |
| `#[task(workflow_ctx)]` | `#[task(workflow_context)]` |
| `TaskFunction::accepts_workflow_ctx`, `RegisteredTask::accepts_workflow_ctx` | `accepts_workflow_context` |
| the generated `<task>::handle`, `<task>::params::<name>()` | `<task>::function`, `<task>::fields::<name>()` |
| `TaskRuntime::task_handle` | `TaskRuntime::task_function` |
| `RetryPolicy::fixed(intervals)`, `intervals` | `fixed(intervals_seconds)`, `intervals_seconds` |
| `#[task(auto_retry_for = [...])]` | `#[task(retry_for = [...])]` |
| `CancelGraceMs` | a plain `u32`; `DEFAULT_CANCEL_GRACE_MS` is the default. `Horsies::register` refuses a grace outside 100 to 10,000 ms (`HRS-111`) |

`retry_send` of an idempotency key conflict returns `Err(TaskSendError::ValidationFailed)`. The conflict is not retryable.

## Config

| 0.8.1 | 0.8.2 |
|-------|-------|
| `AppConfig.broker` (and a `[broker]` table in a TOML or JSON config) | `AppConfig.database` (`[database]`) |
| `AppConfig::for_database_url`, `PostgresConfig::from_url` | `from_database_url` |
| `session_database_url` | `session_database`: `SessionDatabase::SameAsDatabaseUrl` or `Separate { url }` |
| `PostgresConfigError::MissingSessionDatabaseUrl` | `MissingSessionDatabase` |
| `KeepaliveSeconds`, `KeepaliveProbes`, `TcpUserTimeoutMs` | removed; the values are plain `u32` numbers, and `Horsies::new` refuses a value outside its bound with `CONFIG_INVALID_KEEPALIVE` |
| `cluster_wide_cap` | `ClusterCapSetting::ClusterCap { tasks }` or `NoClusterCap` |
| `RetentionConfig::resolve_queue_class` | `resolve_queue_retention_class` |
| `WorkerStart` | `WorkerRunOptions` |
| `with_metrics_endpoint` | `with_metrics_listen` |
| `CoreHandle`, `Horsies::with_handle` | `CoreConnection`, `with_core_connection` (its `profile` is `pool_profile`) |
| `cli::LogFormat::Text`, `Json` | `TextLogs`, `JsonLogs` |
| `WorkerRunError::RuntimeUnavailable`, `SchedulerRunError::RuntimeUnavailable` | `RuntimeStartFailed` |
| `ChildHostExit::code` | `exit_code` |
| `HANDLER_STATS_INTERVAL` | `HANDLER_STATISTICS_INTERVAL` |
| pool `check`, `preload = "none"` in TOML | `pre_ping`, `preload = "no_preload"` |

A config key that the config does not know fails at parse, and the error names the key. The same holds for the file of `horsies web CONFIG`.

CLI: `--loglevel` is `--log-level` on every command. `horsies metrics --listen` is `--metrics-listen`. `horsies web --auth` is `--authorization`. An old flag exits with code 2.

## Workflows

| 0.8.1 | 0.8.2 |
|-------|-------|
| `WorkflowHandle::tasks`, `blocking::WorkflowHandleView::tasks` | `nodes` |
| `WorkflowTaskStatus` | `WorkflowNodeStatus` |
| `WorkflowContext::task_index()`, `WorkflowMetadata.task_index` | `node_index()`, `node_index` |
| `WorkflowMeta`, `TaskMeta`, `meta` | `WorkflowMetadata`, `TaskMetadata`, `metadata` |
| `WorkflowDefConfig` | `WorkflowDefinitionConfig` |
| `workflow_template` | `register_workflow_definition_with` |
| `SubWorkflowParams`, `Params`, `set_params` | `SubWorkflowParameters`, `Parameters`, `set_parameters` |
| `allow_failed_deps`, `workflow_ctx_from` | `allow_failed_dependencies`, `workflow_context_from` |
| `WorkflowFunction::retry_start` | `resend_start` |

`app.workflow_builder(name)` keeps its name. A workflow with no output node declares `type Output = NoWorkflowOutput`. `OutputlessResults` is removed. Read the nodes with `results()`, `nodes()` and `result_for()`.

## Monitoring and Web Mount

| 0.8.1 | 0.8.2 |
|-------|-------|
| `monitoring::task_stats`, `TaskStatsQuery` | `task_status_counts`, `TaskStatusCountsQuery` |
| `PaginationRefused` | `PageRefused` |
| `HistoryWindow` | `MonitoringWindow` |
| `WorkflowRunsQuery::with_name` | `with_workflow_name` |
| `TaskSortField::QueueName` | `Queue` |
| `monitoring::span` | `monitoring::duration` |
| `cancel_task(&app, task_id, include_running)` | `cancel_task(&app, task_id, CancelPolicy::PendingOrClaimedOnly \| IncludeRunning)`; the same for `cancel_task_action` |
| `LeafTaskInfo`, `leaf` | `TaskRowInfo`, `task_row` |
| `TaskActionError::WorkflowTask` | `IsWorkflowTask` |
| `SegmentEndInfo::Ended` | `Closed`; the JSON tag is `"closed"` |
| `StreamWait::OldestWaiting` | `StreamWait::Due` |
| `get_class_coverage`, `get_class_report` and the `Class*` types | `get_execution_class_coverage`, `get_execution_class_report` and the `ExecutionClass*` types |
| `MonitoringAuthPolicy` | `MonitoringAuthorizationPolicy` |
| `TrustedHeader::new(header_name, allow_actions: bool)`, `allows_actions()` | `TrustedHeader::new(header_name, actions: Actions)`, `actions()` |
| `TraceLink::NoTraceLink` | `TraceLink::Text` |

The web API names and the JSON keys are the same for every client. They are listed on [Migrating to 0.8.2](/perennial/migrations/migration-to-0-8-2/#monitoring-and-the-web-mount).

## Rerun and Events

| 0.8.1 | 0.8.2 |
|-------|-------|
| `RerunTask` | `RerunCommand::new(source_task_id, good_until, idempotency_key)` |
| `RerunOutcome::KeyConflict.reserved_by_task_id` | `owner_task_id` |
| `CallerRerunError::CallerKeyRefused` | `IdempotencyKeyRefused` |
| `CallerRerunError::Driver` | `DriverFailed` |
| `AppRerunError::Connect` | `ConnectFailed` |
| `RerunEnqueuePolicy::new` with a class key text | `new` with `retention: EnqueueRetention` (`Default`, `Forever`, `Period(RetentionDays)`) |
| `rerun::rerun_task_in(transaction, &command, &policy, sent_at)` | `rerun_task_in(transaction, &command, &policy, &codes, sent_at)` with `&app.registered_task_codes()` |
| `child_kind` of the lifecycle events | `child_execution` |
| `horsies_core::events::Event` | `horsies::events::AnyEvent` |

A rerun checks the `retry_for` codes of the stored options of its source. A custom code that the task does not declare gives `RetryCodeNotDeclared`. A custom code of a task that the app does not register gives `TaskNotRegistered`. Neither is retryable, and neither writes.

The label `kind` of the child metrics is `execution`. A query or an alert rule of your own that groups by `kind` must change.

## Stored Rows That Fail Closed

Drain these rows before the upgrade:

- A task input with the context key `workflow_ctx` (now `workflow_context`).
- A task or workflow node with `intervals` or `auto_retry_for` in its stored retry policy. The worker refuses the task with `WORKER_SERIALIZATION_ERROR`. A workflow node with such options fails at promotion.
- A stored task error with an old code text (`DATABASE_ERROR`, `WORKFLOW_CONTEXT_MISSING_ID`, `SUB_WORKFLOW_FAILED` in the old form). A read gives `RESULT_DESERIALIZATION_ERROR`.
- A stored `SubWorkflowSummary` with the keys `total_tasks`, `completed_tasks`, `failed_tasks` or `skipped_tasks`. The core refuses it with `SummaryRefused::BadCount`.
- A `COMPLETED` workflow with no output node, stored in the old form. A read gives `RESULT_DESERIALIZATION_ERROR`.

## Things to Avoid

**Do not start a process of 0.8.1 after the first start of 0.8.2.** The core refuses it.

**Do not upgrade the processes one by one.** Stop all of them, then upgrade all of them together.
