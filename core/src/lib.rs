#![cfg_attr(test, allow(clippy::unwrap_used))]

// `#[derive(horsies_core_derive::CodeCatalog)]` names `::horsies_core::catalog`,
// `#[derive(horsies_core_derive::ManifestSchema)]` names
// `::horsies_core::manifest_schema`, and
// `#[derive(horsies_core_derive::EventSchema)]` names `::horsies_core::events`;
// this crate reaches them through its own name.
extern crate self as horsies_core;

// Internal modules (merged from formerly separate crates).
// `core` is `pub` (rather than `pub(crate)`) because the clients name some of
// its items by module path (`horsies_core::core::…`).
pub(crate) mod broker;
pub mod catalog;
#[doc(hidden)]
pub mod core;
pub mod db;
pub mod error_catalog;
// The public lifecycle events of the core worker and their wire codec.
pub mod events;
pub mod failure_cause;
// The compile-time build variants of the fault harness; unset in every
// published build.
pub(crate) mod fault_harness_build;
pub mod handle;
pub mod log_targets;
pub mod manifest;
pub mod manifest_schema;
pub mod monitoring;
pub mod process_exit;
pub mod process_runtime;
pub mod scheduler_manifest;
#[cfg(test)]
mod sql_tests;
#[cfg(test)]
mod stored_form_vectors;
pub mod telemetry;
#[cfg(test)]
pub(crate) mod test_support;
#[cfg(feature = "web")]
pub mod web;
pub(crate) mod worker;
pub mod worker_manifest;
pub(crate) mod workflow_engine;

// ---------------------------------------------------------------------------
// Public re-exports
// ---------------------------------------------------------------------------

// core re-exports
pub use crate::core::RegisteredTask;
pub use crate::core::{
    check_cancel_grace_ms, error_code_label, mask_database_url, AnyNode, AppConfigError,
    BackoffStrategy, BuiltInTaskCode, ByteSize, CancelGraceOutOfRange, ContractCode, CronEnumTerm,
    CronNumericTerm, CronOrdinal, CronSchedule, CustomCode, CustomCodeRefused, CustomQueueConfig,
    CustomQueueConfigError, DailySchedule, DaySelector, DeclaredCodeRefusal, DeclaredCodesRefused,
    DeclaredErrorCode, DeclaredErrorCodes, EnqueueFailureCause, EnqueueRetention, ErrorCodeLabel,
    Execution, ExecutionClass, FailedDependencyTolerance, HandleOperation, HandleResult,
    HeldResultsBudget, HeldResultsBudgetOverride, HorsiesErrorCategory, HorsiesErrorCode,
    HourlySchedule, IntervalSchedule, JoinType, Month, MonthlySchedule, NodeKey, OnError,
    OperationalCode, OutageDuration, OutageLimit, OutageTolerance, OutageToleranceInvalid,
    OutcomeCode, PausedAgeRefused, PausedWorkflowAge, PayloadPolicy, PostgresConfig,
    PostgresConfigError, QueueMode, RecoveryConfig, RecoveryConfigError, ResilienceConfigError,
    ResolvedHeldResults, ResultSlot, RetentionChoice, RetentionClassKeyRefused, RetentionConfig,
    RetentionConfigError, RetrievalCode, RetryPolicy, RetryPolicyError, RunState, ScheduleConfig,
    SchedulePattern, SentKey, StartRefusalCause, StoredToleranceRefused, SubWorkflowFailure,
    SubWorkflowParameters, SubWorkflowSummary, SuccessCase, SuccessPolicy, TaskAttemptInfo,
    TaskAttemptOutcome, TaskError, TaskErrorCode, TaskErrorKind, TaskInfo, TaskOptions,
    TaskRegistry, TaskResult, TaskSchedule, TaskSendError, TaskSendErrorCode, TaskSendPayload,
    TaskSendResult, TaskStatus, ToleratedDependencies, ValidationReport, Weekday, WeeklySchedule,
    WorkerResilienceConfig, WorkflowContext, WorkflowHandleError, WorkflowHandleErrorCode,
    WorkflowMetadata, WorkflowNodeStatus, WorkflowSpec, WorkflowStartError, WorkflowStartErrorCode,
    WorkflowStartResult, DEFAULT_CANCEL_GRACE_MS, TASK_TERMINAL_STATES, UNDECLARED_LABEL,
    WF_TASK_TERMINAL_VALUES, WORKFLOW_NODE_TERMINAL_STATES, WORKFLOW_TERMINAL_STATES,
};
pub use crate::core::{AppConfig, HorsiesError};
// A user value kept as its stored text: a sub-workflow summary output, the `data` of a task error.
pub use crate::core::codec::{JsonText, JsonTextRefused};

// broker re-exports
pub use crate::broker::{
    expected_schema_version, BrokerCheckCause, BrokerError, BrokerOperationSource,
    BrokerRefusalCause, CheckInterruption, CheckedSend, ConnectivityRefusal, DatabaseErrorCode,
    DatabaseOperationError, DatabaseOperationFailedCode, DatabasePing, DatabaseResult,
    ExpiredTaskRow, HeartbeatRow, ListenError, ListenProbeFailure, ListenerPlanError,
    PostgresBroker, RawResultRead, RawResultRecord, SchemaInitializationMode, SessionCheckFailure,
    StaleTaskRow, StoredEnvelopeRefused, StoredEnvelopeText, TaskAttemptRow, TaskInfoRead,
    TaskInfoRow, WorkerPingRequest, WorkerPingStep, WorkerPong, WorkerPongPayload,
    WorkerStateSnapshot, WorkflowRow, WorkflowTaskRow, MIGRATIONS_TABLE, WORKER_PING_CHANNEL,
};
pub use crate::broker::{PoolProfile, PoolSettingsError, RowDecodeError};
// The release line of a build and of a database (`BrokerError::ReleaseLineNewer`,
// `BrokerError::ReleaseLineSuperseded`, `BrokerError::ReleaseLine`).
pub use crate::broker::release_line::{
    upgrade_connect_failed_report, upgrade_report, withdraw_report, AdvanceRequester, AdvanceState,
    AdvanceWithdrawn, CustomCodeFinding, CustomCodeFindings, CustomCodePlace, HeldCustomCode,
    LineStage, LivenessLock, ReleaseLine, ReleaseLineMigrationFailed, ReleaseLineRefusal,
    StoredLine, UnreadAttemptArchive, UpgradeCancel, UpgradeError, UpgradeOutcome, UpgradeReport,
    WaitedRecord, WaitedWorker, WithdrawError, WorkerListReach, RELEASE_LINE,
};
// The node read of a task by its id: the workflow facts of the span of an
// attempt that the worker ended, read in the handler child.
pub use crate::broker::{
    TaskWorkflowNode, TASK_WORKFLOW_NODE_CHECKOUT_WAIT, TASK_WORKFLOW_NODE_READ_END,
    TASK_WORKFLOW_NODE_STATEMENT_BOUND,
};
// The bounded limit of a result wait; a client checks it before the read.
pub use crate::broker::wait_limit::{WaitLimit, WaitLimitRefused, MAX_WAIT_LIMIT_MS};

// partition maintenance of a client handle (`PostgresBroker::ensure_partition_coverage`,
// `PostgresBroker::prune_expired_partitions`)
pub use crate::broker::{CoveragePassError, PrunePassError};
pub use crate::core::history::errors::HistoryError;
pub use crate::core::history::maintenance::coverage::{
    CoverageEnsureFailed, CoverageEnsured, CoverageFailureStage, CoverageOutcome, CoverageRequest,
    CoverageSerialization, HistoryCoverage,
};
pub use crate::core::history::maintenance::pruning::{PrunePass, PruneReach};
pub use crate::core::history::periods::RetentionDays;

// The baseline SQL files, which horsies._core hands to the Python install,
// and every SQL file of the migration chain, for the test harnesses. The
// versions of the migrations that run only in an advance, for the contract
// snapshot.
pub use crate::broker::migrations::{
    advance_migration_versions, migration_sql_file_texts, InstallThroughError,
    BASELINE_SQL_FILE_TEXTS,
};
// The payload of the gap notice of a channel, for the contract check, which
// ties it to its protocol item.
#[doc(hidden)]
pub use crate::db::listener::GAP_NOTICE_PAYLOAD;

// lifecycle operations of a client handle (`PostgresBroker::release_claims`,
// `PostgresBroker::requeue_stale_claimed`, `PostgresBroker::cancel_task`)
pub use crate::broker::attempt_writes::{
    AttemptFailure, AttemptFailureKind, FinishFailedAttempt, FinishWorkflowSuccess, RetryPlacement,
    RetryRequest,
};
pub use crate::broker::child_writes::{
    CANCELLED_WRITE_END, CHILD_REFUSAL_WRITES_BOUND, CHILD_STATEMENT_BOUND,
    CHILD_WRITE_CHECKOUT_WAIT, FINALIZING_MARKER_BOUND, FINALIZING_MARKER_END,
    PRE_START_CONFIRM_ATTEMPTS, START_ATTEMPT_BOUND, START_ATTEMPT_END,
};
pub use crate::broker::claims::{
    ClaimClasses, ClaimPass, ClaimPassRequest, ClaimRead, ClaimTake, ClaimedRow, LocalTaken,
    QueueStartCheck, QueueStarts, ReleaseBatch, ReleaseBatchError, ReleaseClaims, ReleaseOutcome,
    ReleasePlacement, RunWorkflow, SkippedTaskNames, StartAttempt, StartMiss, StartOutcome,
    StartWindow, UnheldBudget, WindowedStart, WorkflowNodeIndex, MAX_RELEASED_CLAIMS,
    MAX_WORKFLOW_NODE_INDEX,
};
pub use crate::broker::expiry_and_orphans::{
    OrphanAuditPage, PendingExpiryFailed, PendingExpiryPass, TaskRowEnd, ORPHAN_AUDIT_PAGE_ROWS,
    PENDING_EXPIRY_BATCH_ROWS, PENDING_EXPIRY_MAX_BATCHES_PER_PASS,
};
pub use crate::broker::stale_recovery::{
    StaleClaimsRequeueFailed, StaleClaimsRequeuePass, StaleRunningPass, StaleRunningThresholds,
    ThresholdMs, ThresholdOutOfRange, STALE_CLAIMED_REQUEUE_MAX_BATCHES_PER_PASS,
};
pub use crate::broker::start_failure::StartFailureKind;
pub use crate::broker::{
    CancelAnswer, CancelTaskError, EnqueueRefusal, EnqueueRefusalCause, OrphanSelfHeal, SendKind,
    StopBeforeStart, StopMove, WorkflowRetentionFailed, WorkflowRetentionPass,
};
pub use crate::core::history::enqueue::SendPart;
pub use crate::worker::execution::FinalizingMark;
/// The origin of a claimed task row ([`ClaimedRow::task_origin`]).
pub use crate::worker::executor::protocol::{TaskOrigin, UnknownTaskOrigin};
pub use crate::worker::finalize_batch::{
    BatchOutcomes, BatchWriteError, PlainSuccess, SuccessBatch, SuccessBatchError,
    FUSED_BATCH_MAX_ROWS,
};

// Child mode of a Rust worker binary: the entry checks `child_mode` first
// and, in child mode, exits with the code of `run_child_host`. Task bodies
// start work that belongs to their run with `spawn_in_run`, read the
// cancel signal of their run with `run_cancel_signal` and its cause with
// `run_cancel_state`, and read the fencing token of their run with
// `run_fencing_token`. A host program that runs task code outside the Rust
// runtime takes the handle of a run with `current_run` and registers that
// code as host-held work (`RunHandle::register_host_work`), which the cancel
// rounds ask to stop (`HostWork::stop_requested`); a host that runs it on an
// event loop of its own gives the child its `HostLoop`
// (`ChildApp::event_loop`). Each start hook of a child gets the kind and
// the seats of the child (`ChildStartFacts`). A result wait reads
// `process_role` first: a process that runs task bodies refuses it. The
// event handlers of the app (`EventHandlerSet`) run in the handler child of
// the same binary (`HandlerChildApp`), which also makes the span of each
// attempt that the worker ended through the client's `EndedSpanMaker`. A
// host that reads the parent's frames itself (the Python child) reads them
// through `start_host_frame_link`, which keeps the run lease native, and
// takes the text of the over-bound result error from
// `core::task::result_over_bound_envelope_text`.
pub use crate::worker::executor::child_host::{
    child_command, child_handle_setup, child_mode, child_producer, current_run, end_path_step,
    enter_end_path, in_end_path, process_role, run_cancel_signal, run_cancel_state, run_child_host,
    run_fencing_token, run_task_attempt, spawn_in_run, start_host_frame_link, thread_role,
    wait_inside_task_message, with_test_blocking_run_scope, with_test_run_scope, BodyCarrier,
    BodyOutcome, BodyRun, BodyRunKey, BodyScope, BodySpans, CancelCause, ChildApp, ChildArgs,
    ChildArgsError, ChildHandleSetup, ChildHookFailure, ChildHostExit, ChildLogSetup, ChildMode,
    ChildProducer, ChildStartFacts, ChildStartFuture, ChildStartHook, EndPathEntry, EndPathRefused,
    EndPathStep, EndedAttempt, EndedSpanMaker, EndedSpanScope, EndedWorkflow, EventHandlerRefused,
    EventHandlerSet, EventLoopWatch, HandlerChildApp, HandlerChildHasNoHandle, HandlerError,
    HostCoreRead, HostCoreState, HostCoreStop, HostCoreWatch, HostFrameLink, HostLinkEnd,
    HostLinkItem, HostLoop, HostStopState, HostWork, HostWorkRefused, LoopSpanDefect,
    NamedChildStartHook, NoItemWithin, NoRunHeld, ProcessRole, RunCancelSignal, RunCancelState,
    RunHandle, RunHandleRefused, RunSignalRefused, RunSpawnRefused, TestRunCancel, TestRunFacts,
    ThreadRole, WorkStopCause, CHILD_MODE_ARGUMENT, CHILD_START_HOOK_BOUND,
    CORE_STOPPED_FLUSH_BOUND, HANDLER_DRAIN, HANDLER_ERROR_LOG_EVERY, HANDLER_LAST_STATS_BOUND,
    HANDLER_QUEUE_EVENTS, HANDLER_STATISTICS_INTERVAL, HOST_LINK_FRAME_BOUND, HOST_LOOP_TURN_TICK,
    MAX_RUN_WORK, NODE_READER_STOP_BOUND, NODE_READ_QUEUE_SPANS,
};
// The fencing token of a run, which `run_fencing_token` gives, and the
// attempt facts, which `run_task_attempt` gives.
pub use crate::core::task::{FencingToken, FencingTokenRefused, TaskAttempt, TaskAttemptRefused};

// The parent-child frame codec, for the Python child program and the
// preload process: they speak it through `horsies._core`.
pub use crate::worker::executor::protocol as frame_protocol;

// The waits of the parent for a child: the ready frame of a booting child,
// the exit after the end of its socket, the exit after a stop frame. A host
// whose child process ends after `run_child_host` returns puts its own exit
// bounds inside them.
pub use crate::worker::executor::supervisor::{
    CHANNEL_LOST_GRACE, CHILD_READY_TIMEOUT, CHILD_STOP_TIMEOUT,
};

// How the core ends the process from its own threads (a child at the end of
// its parent, a worker that fails closed): `ChildApp::exit` and
// `Worker::from_plan` take it.
pub use crate::process_exit::{ExitDrain, ProcessExit, EXIT_DRAIN_BOUND};

// worker re-exports
// The exit codes of the worker process (the codes of a child are in
// `frame_protocol`): `horsies-codegen` renders every exit code into the
// Python `_catalog`.
pub use crate::worker::liveness::{
    RideThrough, LIVENESS_LOCK_LOST_EXIT_CODE, RELEASE_LINE_SUPERSEDED_EXIT_CODE,
};
pub use crate::worker::runner_beats::RUNNER_HEARTBEAT_LOST_EXIT_CODE;
// The bounds of a task's `timeout_ms`: the check of a declared task
// (`core::task::declared_options`) and a client's text of its refusal.
pub use crate::worker::retry::{MAX_TASK_TIMEOUT_MS, MIN_TASK_TIMEOUT_MS};
// The default route of a task, the idempotency key bound, the longest
// reservation window of a rerun's key and the schedule defaults: each is
// read by the clients from here (Python and TypeScript through the
// generated `_catalog`).
pub use crate::core::config::queue::{DEFAULT_QUEUE_NAME, DEFAULT_QUEUE_PRIORITY};
pub use crate::core::config::schedule::{
    DEFAULT_MAX_CATCH_UP_RUNS, DEFAULT_SCHEDULE_CHECK_INTERVAL_SECONDS, DEFAULT_SCHEDULE_ENABLED,
    DEFAULT_SCHEDULE_TIMEZONE,
};
pub use crate::core::history::identity::keys::{
    IDEMPOTENCY_KEY_MAX_BYTES, IDEMPOTENCY_WINDOW_MAX_DAYS,
};
// The key horizon of a keyed send: its bounds, its levels and the check
// against the retention of the send's class.
pub use crate::core::history::identity::key_horizon::{
    check_key_horizon, retention_cap, EffectiveKeyHorizon, KeyHorizon, KeyHorizonAboveRetention,
    KeyHorizonInvalid, KeyHorizonSource, SendKey, KEY_HORIZON_MAX_DAYS, KEY_HORIZON_MAX_MICROS,
    KEY_HORIZON_MIN_MICROS,
};
// The worker connection check of a client's live check (`check --live`):
// on a connected broker (the Rust client), and on a lazy handle (the Python
// bridge).
pub use crate::worker::connection_fit::{
    check_handle_worker_connections, check_worker_connections,
};
pub use crate::worker::from_manifest::{MetricsEndpointPlan, WorkerPlan, WorkerPlanRefused};
pub use crate::worker::run_end::{
    run_end_of, RunPhase, SupersededReason, WorkerBootCause, WorkerExit, WorkerFailCause,
    WorkerRunCompleted, WorkerRunEnd,
};
pub use crate::worker::{
    cli::LogLevel,
    config::WorkerConfig,
    scheduler::service::{
        ActiveScheduler, SchedulerService, SchedulerStartEnd, SchedulerStartError,
        SchedulerStarted, SchedulerStop, SchedulerTickError,
    },
    worker::{OnStarted, Worker, WorkerStop},
    WorkerError,
};

// worker state snapshot values
pub use crate::broker::{
    checked_history_limit, checked_history_rows, checked_ping_wait, history_fetch_limit,
    ping_listener_disabled, ping_min_responses_refused, ping_wait_over_bound, ping_wait_refused,
    worker_history_limit_over_bound, worker_history_limit_refused, worker_history_over_bound,
    ClearableBootCause, DownSlot, DownSlots, ExecutionClassBudget, ExecutionClassBudgets,
    ShortageErrno, SlotHealth, SnapshotProfile, MAX_BOOT_FAILURE_DETAIL_CHARS,
    WORKER_HISTORY_ROW_BOUND, WORKER_PING_WAIT_BOUND,
};

// fleet check and class report
pub use crate::broker::{
    BudgetLoad, ExecutionClassCoverage, ExecutionClassReport, PendingStream, StreamCoverage,
    StreamCoverageState, StreamWait, WorkerExecutionClassLoad, LIVE_SNAPSHOT_ROW_LIMIT,
    PENDING_HEAD_LIMIT, PENDING_STREAM_LIMIT,
};

// the stale and expired task lists of a client handle
pub use crate::broker::task_lists::{
    BoundedTaskList, StaleMinutes, StaleThresholdRefusal, MAX_STALE_THRESHOLD_MINUTES,
    TASK_LIST_BOUND,
};

pub use crate::broker::client_family::{
    ClientFamily, FamilyCheckFailure, RecordedFamily, UnknownStoredFamily,
};
pub use crate::broker::installation::{
    InstallationId, InstallationQueryFailure, InstallationRecheck, InstallationReset,
    RecordedInstallation, ResetAfterFailure,
};
pub use crate::broker::migrations::SchemaRefusal;
// The send of a task in a transaction that the caller owns, and the answers
// of commands.
pub use crate::broker::SendInStatement;
pub use crate::core::config::app_databases::{
    AppDatabaseLocation, AppDatabaseName, AppDatabaseNameRefused, AppDatabaseNotDeclared,
    AppDatabases, AppDatabasesRefused, DeclaredAppDatabase,
};
pub use crate::core::history::identity::uuid7::{mint_task_id, Uuid7Error};
pub use crate::core::history::reads::detail::TaskAbsenceReason;
pub use crate::core::history::rerun::{
    DeclaredCodes, NotEligibleReason, RegisteredTaskCodes, RerunCommand, RerunEnqueuePolicy,
    RerunError, RerunErrorCode, RerunOutcome,
};
// The rerun of a terminal task in the caller's transaction, as a command.
pub use crate::core::history::rerun::{
    rerun_command_result, rerun_in_read, InputDisposition, RecordedRerunCommand, RefusalDetail,
    RerunApplied, RerunInError, RerunInErrorCode, RerunInRead, RerunInStop, RerunInWrite,
    RerunRefused, REFUSAL_DETAIL_MAX_BYTES,
};
pub use crate::core::task::send_in::{
    classify_send_in_failure, statement_retry, CallerStatementFailure, CallerTransactionAfter,
    CommandId, CommandIdInvalid, CommandReadError, CommandReadErrorCode, CommandReadHandleError,
    CommandResult, FoundInstallation, LineAdvanceSeen, LineReadFailure, SendInFailure,
    SendInHandleError, SendInRefusal, SendInRetry, TaskSendApplied, TaskSendInError,
    TaskSendInErrorCode, TaskSendRefused, TransactionNotUsableReason,
};
// One core statement in a transaction that the caller owns: the Rust
// client's adapters implement `CallerTransaction`.
pub use crate::core::history::rerun::{
    named_bind, named_bind_sql, positional_sql, CallerColumn, CallerCommit, CallerRow,
    CallerRowRefused, CallerStatement, CallerStatementRefused, CallerTransaction, CallerType,
    OwnTransactionError, SqlStateCode, SqlStateCodeRefused, SqlStateOf, StatementValue,
};
// A row that does not fit a rerun statement (`RerunError::CallerRow`).
pub use crate::core::history::identity::keys::IdempotencyKeyError;
pub use crate::core::history::rerun::RerunRowError;
// The child spec source of a client that keeps its workflow DSL in its own
// language, and the spec data it sends.
pub use crate::broker::workflow_phase2::{NodeFinishForm, NodeFinished, ParentAdvanceStopped};
pub use crate::broker::workflow_start::{
    ClientStartError, ClientStartOutcome, ExistingRun, IdHolder,
};
pub use crate::workflow_engine::child_spec::{
    ChildSpecFuture, ChildSpecRequest, ChildSpecSource, ChildSpecUnavailable, ChildStartSource,
    ClientChildSpec, ClientSpec,
};

// The steps that a client's child spec source runs around its own builder:
// the builder input of a request, and the node failures with Python's error
// envelopes.
pub use crate::workflow_engine::args_merge::ChildBuildInput;
pub use crate::workflow_engine::start::ChildSpecError;
// The bound of the builds in the nesting walk of a client's `check`; Python gets it
// from the generated `_catalog`.
pub use crate::workflow_engine::start::{MAX_CHECK_SUBWORKFLOW_BUILDS, MAX_SUBWORKFLOW_DEPTH};
pub use crate::workflow_engine::start_statement::{
    build_failed_error, merged_child_input, node_failure_result, params_decode_failed_error,
    params_refused_error, subworkflow_load_failed_error, NodeInput, RefusedMember,
};

pub use crate::workflow_engine::engine::{
    on_workflow_task_complete, WorkflowTaskCompletion, WorkflowTaskCompletionError,
};
pub use crate::workflow_engine::error::WorkflowError;
// the cause of a failed operation, which a client names to its user
pub use crate::failure_cause::{FailureCause, ServerErrorFacts};
pub use crate::workflow_engine::lifecycle::{cancel_workflow, pause_workflow};
pub use crate::workflow_engine::phase2_recovery::Phase2RecoverySummary;
pub use crate::workflow_engine::query::{
    NodeResultRead, NodeResultsRead, NodesRead, StoredNode, StoredNodeResult, TerminalErrorStatus,
    WorkflowEnd, WorkflowWait,
};
pub use crate::workflow_engine::recovery::recover_stuck_workflows;
pub use crate::workflow_engine::recovery::{
    RecoveryCaseMetrics, RecoveryMetrics, RecoveryPassFailure, RecoveryReport,
};
pub use crate::workflow_engine::spec_data::{
    parse_workflow_spec_data, SpecDataRefused, WorkflowSpecData, WORKFLOW_SPEC_DATA_VERSION,
};
