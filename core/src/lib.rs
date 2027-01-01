#![cfg_attr(test, allow(clippy::unwrap_used))]
// Keep async futures on production paths under the clippy.toml threshold
// (`future-size-threshold = 16384`) so nested futures cannot regrow stack overflows.
#![cfg_attr(not(test), deny(clippy::large_futures))]
// A function that awaits many futures of a few kilobytes passes that check and
// still has a frame of hundreds of kilobytes in a debug build
// (`stack-size-threshold`). `own_frame::in_own_frame` keeps such a frame small.
#![cfg_attr(not(test), deny(clippy::large_stack_frames))]
// Production library code denies wildcard arms on enums; unit tests allow
// `other => panic!(...)`. Integration tests under `core/tests/` are separate
// crates that this attribute does not reach.
#![cfg_attr(not(test), deny(clippy::wildcard_enum_match_arm))]
// Temporary while task-path, workflow-engine, and observability modules are deferred.
#![allow(dead_code, unused_imports)]
// The futures of `serve` nest deeply: the layout of a test that awaits it passes the default limit.
#![recursion_limit = "256"]

// `#[derive(perennial_core_derive::CodeCatalog)]` names `::perennial_core::catalog`,
// `#[derive(perennial_core_derive::ManifestSchema)]` names
// `::perennial_core::manifest_schema`, and
// `#[derive(perennial_core_derive::EventSchema)]` names `::perennial_core::events`;
// this crate reaches them through its own name.
extern crate self as perennial_core;

// Internal modules (merged from formerly separate crates).
pub use perennial_core_model::catalog;
pub mod check;
pub mod client;
pub use perennial_core_db::db;
pub mod definitions;
// The public lifecycle events of the core worker and their wire codec.
pub use perennial_core_model::events;

/// The module of `perennial_core_durable`, with the public paths whose code stands higher.
pub mod host {
    pub use perennial_core_durable::host::*;
    pub use perennial_core_worker::worker::executor::child_host::args::child_mode;
    pub use perennial_core_worker::worker::executor::child_host::args::report_boot_failure_on;
    pub use perennial_core_worker::worker::executor::child_host::args::ChildArgs;
    pub use perennial_core_worker::worker::executor::child_host::args::ChildArgsError;
    pub use perennial_core_worker::worker::executor::child_host::args::ChildMode;
    pub use perennial_core_worker::worker::executor::child_host::args::CHILD_MODE_ARGUMENT;
    pub use perennial_core_worker::worker::executor::child_host::body_scope::BodyCarrier;
    pub use perennial_core_worker::worker::executor::child_host::body_scope::BodyOutcome;
    pub use perennial_core_worker::worker::executor::child_host::body_scope::BodyRun;
    pub use perennial_core_worker::worker::executor::child_host::body_scope::BodyRunKey;
    pub use perennial_core_worker::worker::executor::child_host::body_scope::BodyScope;
    pub use perennial_core_worker::worker::executor::child_host::body_scope::BodyScopeSource;
    pub use perennial_core_worker::worker::executor::child_host::body_scope::BodySpans;
    pub use perennial_core_worker::worker::executor::child_host::ended_spans::EndedAttempt;
    pub use perennial_core_worker::worker::executor::child_host::ended_spans::EndedSpanMaker;
    pub use perennial_core_worker::worker::executor::child_host::ended_spans::EndedSpanScope;
    pub use perennial_core_worker::worker::executor::child_host::ended_spans::HandlerSpanSource;
    pub use perennial_core_worker::worker::executor::child_host::event_loop::EventLoopWatch;
    pub use perennial_core_worker::worker::executor::child_host::event_loop::HostLoop;
    pub use perennial_core_worker::worker::executor::child_host::event_loop::HostLoopProgram;
    pub use perennial_core_worker::worker::executor::child_host::event_loop::LoopSpanDefect;
    pub use perennial_core_worker::worker::executor::child_host::handlers::EventHandlerRefused;
    pub use perennial_core_worker::worker::executor::child_host::handlers::EventHandlerSet;
    pub use perennial_core_worker::worker::executor::child_host::handlers::HandlerChildApp;
    pub use perennial_core_worker::worker::executor::child_host::handlers::HandlerError;
    pub use perennial_core_worker::worker::executor::child_host::holder_cell::HolderCell;
    pub use perennial_core_worker::worker::executor::child_host::holder_cell::HolderCode;
    pub use perennial_core_worker::worker::executor::child_host::holder_cell::HOLDER_VERSION_STEP;
    pub use perennial_core_worker::worker::executor::child_host::host::child_command;
    pub use perennial_core_worker::worker::executor::child_host::host::child_runtime_shape;
    pub use perennial_core_worker::worker::executor::child_host::host::default_child_runtime_shape;
    pub use perennial_core_worker::worker::executor::child_host::host::run_child_host;
    pub use perennial_core_worker::worker::executor::child_host::host::ChildApp;
    pub use perennial_core_worker::worker::executor::child_host::host::ChildHostExit;
    pub use perennial_core_worker::worker::executor::child_host::host::ChildHostFacts;
    pub use perennial_core_worker::worker::executor::child_host::host::ChildLogSetup;
    pub use perennial_core_worker::worker::executor::child_host::host::CHILD_START_HOOK_BOUND;
    pub use perennial_core_worker::worker::executor::child_host::host_core::HostCoreRead;
    pub use perennial_core_worker::worker::executor::child_host::host_core::HostCoreState;
    pub use perennial_core_worker::worker::executor::child_host::host_core::HostCoreStop;
    pub use perennial_core_worker::worker::executor::child_host::host_core::HostCoreWatch;
    pub use perennial_core_worker::worker::executor::child_host::run_lease::LeaseEndLog;
    pub use perennial_core_worker::worker::executor::protocol::run_workflow::RunWorkflow;
    pub use perennial_core_worker::worker::otlp::OtlpBodySpans;
    pub use perennial_core_worker::worker::otlp::OtlpEndedSpanMaker;
    pub use perennial_core_worker::worker::otlp::OtlpTraceError;
}
// Deferred to task-path phase
// pub mod handle;
pub(crate) mod cluster_gauges;
pub(crate) mod live_check;
pub use perennial_core_model::manifest;
pub use perennial_core_model::manifest_schema;
/// The module of `perennial_core_operations`, with the public paths whose code stands higher.
pub mod operations {
    pub use crate::client::operation_list as list;
    pub use perennial_core_operations::operations::*;
    pub mod ops {
        pub use crate::live_check::call as check_live;
        pub use crate::live_check::replay_test;
        pub use perennial_core_operations::operations::ops::*;
    }
    pub mod wire {
        pub use perennial_core_durable::durable::wire_context as context;
        pub use perennial_core_operations::operations::wire::*;
    }
}
pub mod ops_cli;
pub use perennial_core_db::process_runtime;
pub use perennial_core_model::process_exit;
/// The module of `perennial_core_model`, with the public paths whose code stands higher.
pub mod refusal {
    /// The module of `perennial_core_operations`, with the public paths whose code stands higher.
    pub mod convert {
        pub use perennial_core_operations::client_calls::refusal_of::*;
        pub use perennial_core_worker::worker::start_refusals as worker_start;
    }
    pub use perennial_core_model::refusal::*;
}
pub use perennial_core_model::scheduler_manifest;
pub use perennial_core_model::thread_end;
#[cfg(test)]
mod sql_tests;
#[cfg(test)]
mod stored_form_vectors;
/// The module of `perennial_core_telemetry`, with the public paths whose code stands higher.
pub mod telemetry {
    pub use crate::cluster_gauges::fleet;
    pub use perennial_core_telemetry::telemetry::*;
    pub use perennial_core_worker::worker::otlp;
    pub use perennial_core_worker::worker::telemetry as worker;
}
pub(crate) mod test_runtime;
pub mod testing;
/// The module of `perennial_core_store`, with the public paths whose code stands higher.
pub mod text_forms {
    pub use perennial_core_operations::client_calls::refusal_of::text_form as convert;
    pub use perennial_core_store::text_forms::*;
}
pub mod values;
#[cfg(feature = "web")]
pub mod web;
pub use perennial_core_model::worker_manifest;

// ---------------------------------------------------------------------------
// Public re-exports
// ---------------------------------------------------------------------------

// core re-exports
pub(crate) use perennial_core_model::core::lifecycle::{
    decide_solo_probation, AttemptEndDecodeError, AttemptEndOutcome, AttemptFence,
    AttemptFenceError, AttemptQueueState, ExitFacts, ExitFactsError, SoloProbationDecision,
    MAX_SUSPECT_COUNT, MAX_TASK_ATTEMPTS,
};
pub(crate) use perennial_core_model::core::RegisteredTask;
pub(crate) use perennial_core_model::core::{
    check_cancel_grace_micros, check_max_attempts, error_code_label, mask_database_url,
    AppConfigError, BackoffStrategy, BuiltInTaskCode, ByteSize, CancelGraceOutOfRange, Cap,
    CapError, ContractCode, CronEnumTerm, CronNumericTerm, CronOrdinal, CronSchedule, CustomCode,
    CustomCodeRefused, CustomQueueConfig, CustomQueueConfigError, DailySchedule, DaySelector,
    DeadlineScope, DeclaredCodeRefusal, DeclaredCodesRefused, DeclaredErrorCode,
    DeclaredErrorCodes, EngineErrorCategory, EngineErrorCode, EnqueueRetention, ErrorCodeLabel,
    ExecutionMode, HourlySchedule, IntervalSchedule, InvocationKind, JoinType, Month,
    MonthlySchedule, NodeKey, OperationalCode, OutcomeCode, PayloadPolicy, PostgresConfig,
    PostgresConfigError, QueueMode, RecoveryConfig, RecoveryConfigError, ResultSlot,
    RetentionChoice, RetentionClassKeyRefused, RetentionConfig, RetentionConfigError, RetryPolicy,
    RetryPolicyError, RunState, ScheduleConfig, SchedulePattern, SendOnce, SendOnceError,
    SubWorkflowFailure, SubWorkflowParameters, SubWorkflowSummary, TaskAttemptInfo,
    TaskAttemptOutcome, TaskError, TaskErrorCode, TaskErrorKind, TaskInfo, TaskOptions,
    TaskRegistry, TaskResult, TaskRunOrigin, TaskSchedule, TaskSendErrorCode, TaskStatus,
    ValidationReport, Weekday, WeeklySchedule, WorkflowMetadata, WorkflowNodeStatus,
    DEFAULT_CANCEL_GRACE_MICROS, DEFAULT_FIXED_JITTER_PERCENT, MAX_MAX_ATTEMPTS, MIN_MAX_ATTEMPTS,
    TASK_TERMINAL_STATES, UNDECLARED_LABEL, WF_TASK_TERMINAL_VALUES, WORKFLOW_NODE_TERMINAL_STATES,
    WORKFLOW_TERMINAL_STATES,
};
pub(crate) use perennial_core_model::core::{AppConfig, PerennialError};
// A user value kept as its stored text: a sub-workflow summary output, the `data` of a task error.
pub(crate) use perennial_core_model::core::codec::{JsonText, JsonTextRefused};
// Stored value codec boundary, framing constants, and pre-codec digests.
pub(crate) use perennial_core_model::core::defaults::STORED_VALUE_MAXIMUM;
pub(crate) use perennial_core_model::core::value_codec::{
    decode_stored_bytes, decode_stored_bytes_borrowed, digest_plain_bytes, encode_stored_bytes,
    CodecContext, CodecOperation, CodecRole, NoValueCodec, ValueCodec, ValueCodecError,
    ValueErased, CODEC_HEADER_CUSTOM, CODEC_HEADER_PLAIN, KEY_TEXT_PLAIN_MAXIMUM,
    KEY_TEXT_STORED_MAXIMUM, MATCH_KEY_PLAIN_MAXIMUM, MATCH_KEY_STORED_MAXIMUM,
    OUTPUT_CHUNK_BYTES_MAXIMUM, RECORDED_VALUE_MAXIMUM, STORED_VALUE_WRAPPER_MARGIN,
    STORED_WRAPPER_MAXIMUM, VALUE_CODEC_HEADER_LENGTH,
};

// broker re-exports
pub(crate) use perennial_core_db::db::row_decode::RowDecodeError;
pub(crate) use perennial_core_model::catalog::database_error_code::DatabaseErrorCode;
pub(crate) use perennial_core_model::core::cut_text::truncate_utf8_to_bytes;
pub(crate) use perennial_core_model::events::feed_codes::ScheduleRefusalCause;
pub(crate) use perennial_core_store::broker::attempt_writes::{
    FinishAttemptFailure, FinishAttemptSuccess,
};
pub(crate) use perennial_core_store::broker::enqueue_task::{
    RerunLineage, ScheduleFireLineage, SendTaskLineage,
};
pub(crate) use perennial_core_store::broker::history_reads::TaskReadError;
pub(crate) use perennial_core_store::broker::output_chunks::{
    AppendOutputChunkRequest, AppendOutputOutcome, OutputChunkData, OutputChunkError,
    OutputChunkKind, OutputChunkRow, ReadOutputChunksRequest, ReadOutputOutcome,
};
pub(crate) use perennial_core_store::broker::published_values::{
    PublishTaskValueOutcome, PublishTaskValueRequest, PublishedValueData, PublishedValueError,
    ReadPublishedValueOutcome, TaskPublishedValue,
};
pub(crate) use perennial_core_store::broker::queue_pauses::{
    PausedQueueInfo, QueuePauseError, QueuePauseOutcome, QueuePauseRequest, QueuePauseState,
    QueueResumeOutcome, QueueResumeRequest, OPERATOR_COMMAND_QUEUE_PAUSE,
    OPERATOR_COMMAND_QUEUE_RESUME, QUEUE_PAUSE_NOTICE_CHANNEL,
};
pub(crate) use perennial_core_store::broker::schedules::{
    CreateDataScheduleOutcome, CreateDataScheduleRequest, FireCursorEntry, FireIssuer,
    FireScheduleNowOutcome, FireScheduleNowRequest, FireScheduleSlotOutcome, FireSlotOutcome,
    FiredRun, FiredRunState, PauseScheduleOutcome, PauseScheduleRequest, RemoveDataScheduleOutcome,
    RemoveDataScheduleRequest, ResumeScheduleOutcome, ResumeScheduleRequest, ScheduleError,
    ScheduleFireEntry, ScheduleFireEntryKind, ScheduleFiredBy, ScheduleFiresCursor,
    ScheduleFiresPage, ScheduleFiresPageRequest, ScheduleFiringState, ScheduleListCursor,
    ScheduleListPage, ScheduleListPageRequest, ScheduleOwner, ScheduleRecord, ScheduleTarget,
    UpdateDataScheduleOutcome, UpdateDataScheduleRequest, DEFAULT_SCHEDULE_FIRE_BATCH,
    FEED_EVENT_SCHEDULE_FIRE_REFUSED, MAX_SCHEDULE_FIRE_BATCH, OPERATOR_COMMAND_SCHEDULE_CHANGE,
    OPERATOR_COMMAND_SCHEDULE_CREATE, OPERATOR_COMMAND_SCHEDULE_FIRE_SLOT,
    OPERATOR_COMMAND_SCHEDULE_PAUSE, OPERATOR_COMMAND_SCHEDULE_REMOVE,
    OPERATOR_COMMAND_SCHEDULE_RESUME,
};
pub(crate) use perennial_core_store::broker::task_run_cancel::{
    CancelTaskRunCause, CancelTaskRunError, CancelTaskRunOutcome,
};
pub(crate) use perennial_core_store::broker::task_waits::{
    TaskWaitError, TaskWaitOptions, TaskWaitOutcome, DEFAULT_TASK_WAIT_REPOLL_SLICE,
    MIN_TASK_WAIT_REPOLL_SLICE,
};
pub(crate) use perennial_core_store::broker::terminalization::{
    EndBatchOptions, EndTaskRunBatchOutcome, EndTaskRunItem, EndTaskRunItemOutcome, EndTaskRunKind,
    EndTaskRunRetry, TerminalizationError,
};
pub(crate) use perennial_core_store::broker::{
    BrokerError, CheckInterruption, HeartbeatRow, ListenError, ListenerPlanError, PoolProfile,
    PoolSettingsError, SessionCheckFailure, StoredEnvelopeRefused, StoredEnvelopeText, TaskInfoRow,
};
// The wait limit of a result wait; a client checks it before the read.
pub(crate) use perennial_core_store::broker::wait_limit::WaitLimit;

pub(crate) use perennial_core_model::core::periods::RetentionDays;
pub(crate) use perennial_core_store::history::errors::HistoryError;

// The payload of the gap notice of a channel, for the contract check, which
// ties it to its protocol item.
pub(crate) use perennial_core_db::db::listener::GAP_NOTICE_PAYLOAD;

pub(crate) use perennial_core_store::history::enqueue::SendPart;

// The fencing token of a run and the attempt facts.
pub(crate) use perennial_core_model::core::task::{
    FencingToken, FencingTokenRefused, TaskAttempt, TaskAttemptRefused,
};

// The parent-child frame codec, for the Python child program and the
// preload process: they speak it through `perennial._core`.
pub use perennial_core_worker::worker::executor::protocol as frame_protocol;

// How the core ends the process from its own threads.
pub(crate) use perennial_core_model::process_exit::{ExitDrain, ProcessExit, EXIT_DRAIN_BOUND};

// The bounds of a task's `timeout_micros`: the check of a declared task
// (`core::task::declared_options`) and a client's text of its refusal.
pub(crate) use perennial_core_model::core::task::retry::{
    MAX_TASK_TIMEOUT_MICROS, MIN_TASK_TIMEOUT_MICROS,
};
// The default route of a task, the idempotency key bound, the longest
// reservation window of a rerun's key and the schedule defaults.
pub(crate) use perennial_core_model::core::config::queue::{
    DEFAULT_QUEUE_NAME, DEFAULT_QUEUE_PRIORITY,
};
pub(crate) use perennial_core_model::core::config::schedule::{
    DEFAULT_MAX_CATCH_UP_RUNS, DEFAULT_SCHEDULE_CHECK_INTERVAL_SECONDS, DEFAULT_SCHEDULE_ENABLED,
    DEFAULT_SCHEDULE_TIMEZONE,
};
pub(crate) use perennial_core_model::core::keys::IDEMPOTENCY_KEY_MAX_BYTES;
pub(crate) use perennial_core_store::history::identity::keys::{
    IdempotencyKeyError, IDEMPOTENCY_WINDOW_MAX_DAYS,
};
// The key horizon of a keyed send: its bounds, its levels and the check
// against the retention of the send's class.
pub(crate) use perennial_core_model::core::keys::key_horizon::{
    check_key_horizon, retention_cap, EffectiveKeyHorizon, KeyHorizon, KeyHorizonAboveRetention,
    KeyHorizonInvalid, KeyHorizonSource, KeyKeepWindow, KeyKeepWindowError, KEY_HORIZON_MAX_DAYS,
    KEY_HORIZON_MAX_MICROS, KEY_HORIZON_MIN_MICROS,
};

pub(crate) use perennial_core_model::catalog::{
    AttemptEndedBy, BuiltInCode, CancelCause, ChildProcessExitKind, DeadlineCause,
    DeployCausePasses, DeployCode, EndingTaskPolicy, GraphBuildStage, InvalidCallCode, LimitPlace,
    PauseReason, QuarantineReason, RetryCondition, RunEndKind, SeatEndCode, TaskRunStateCode,
    TransientCode, UnknownCatalogCode, WakeUpQueueState, WorkflowCommand, WorkflowEventKind,
    WorkflowFailureCause, WorkflowOrigin, WorkflowRunState, WorkflowRunStateCode,
    WorkflowStateChangeCause, PROCESS_LOSS_CODES, TIMEOUT_CODES,
};
pub(crate) use perennial_core_model::core::client_family::ClientFamily;
pub(crate) use perennial_core_model::core::config::app_databases::{
    AppDatabaseLocation, AppDatabaseName, AppDatabaseNameRefused, AppDatabaseNotDeclared,
    AppDatabases, AppDatabasesRefused, DeclaredAppDatabase, OutboxSchema, OutboxSchemaRefused,
    RelayPollEvery, RelayPollEveryRefused, RelayWake, SeparateAppDatabase, DEFAULT_OUTBOX_SCHEMA,
    OUTBOX_SCHEMA_MAX_BYTES, RELAY_POLL_EVERY_MIN,
};
pub(crate) use perennial_core_model::core::rerun_error_code::RerunErrorCode;
pub(crate) use perennial_core_model::core::sql_state::{
    SqlStateCode, SqlStateCodeRefused, SqlStateOf,
};
pub(crate) use perennial_core_store::broker::client_family::{FamilyCheckFailure, RecordedFamily};
pub(crate) use perennial_core_store::broker::installation::{
    InstallationId, InstallationQueryFailure, InstallationRecheck, InstallationReset,
    RecordedInstallation, ResetAfterFailure,
};
pub(crate) use perennial_core_store::broker::migrations::{
    expected_schema_version, migration_sql_file_texts, BaselineForm, SchemaContent,
    SchemaInstallError, SchemaRefusal, BASELINE_MIGRATION_VERSION, MIGRATIONS_TABLE,
    READABLE_BASELINE_SQL_FILE_TEXTS,
};
pub(crate) use perennial_core_store::broker::repeat::{
    OutcomeUnknownWorkflowStart, OutcomeUnknownWorkflowStartBatch,
};
pub(crate) use perennial_core_store::broker::workflow_reads::{
    KeyedWorkflowRunRead, LiveWakeUpFacts, WorkflowAbsenceReason, WorkflowListCursor,
    WorkflowListEntry, WorkflowListPage, WorkflowListPageRequest, WorkflowReadError,
    WorkflowReadOutcome, WorkflowRunDetail, WorkflowRunEventRecord, WorkflowRunInputRead,
    WorkflowRunRecord,
};
pub(crate) use perennial_core_store::history::identity::fingerprint::{
    schedule_codec_root, schedule_task_request_digest, schedule_workflow_request_digest,
};
pub(crate) use perennial_core_store::history::identity::uuid7::{
    mint_engine_v8_id, mint_schedule_fire_id, mint_task_id, mint_workflow_id,
    try_mint_engine_v8_id, try_mint_schedule_fire_id, Uuid7Error,
};
pub(crate) use perennial_core_store::history::reads::{
    classify_covering_ranges, validate_page_size, DecodedValue, LiveAttemptFacts, PageRequestError,
    RangeAbsenceObservation, TaskAbsenceReason, TaskAttemptEntryStatus, TaskAttemptsRead,
    TaskEndRead, TaskInputRead, TaskListCursor, TaskListEntry, TaskListPage, TaskListPageRequest,
    TaskOutputRead, TaskPublishedValueRead, TaskReadOutcome, TaskRunAttemptEntry, TaskRunDetail,
    TaskRunEndRecord, TaskRunLifecycleState, TaskRunRecord,
};
pub(crate) use perennial_core_store::history::rerun::{
    disposition_of, named_bind, named_bind_sql, outcome_task_run_id, positional_sql,
    prepare_task_rerun_from_source, validate_operator_reason, CallerColumn, CallerCommit,
    CallerRerunOutcome, CallerRow, CallerRowRefused, CallerStatement, CallerStatementRefused,
    CallerTransaction, CallerType, OutboxRerunOutcome, OwnTransactionError,
    PrepareTaskRerunOutcome, PreparedTaskRerun, RerunFieldDisposition, RerunFieldProvenance,
    RerunSourceSnapshot, StatementValue, TaskRerunAnswer, TaskRerunError, TaskRerunRefusal,
    TaskRerunRequest, OPERATOR_ANSWER_RUN_CREATED, OPERATOR_COMMAND_TASK_RERUN,
    RERUN_FIELD_PROVENANCE,
};
pub(crate) use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, prepare_workflow_start_batch, PrepareWorkflowStartConfig,
    PreparedWorkflowStart, PreparedWorkflowStartBatch, WorkflowStartBatch, WorkflowStartDeadline,
    WorkflowStartDue, WorkflowStartItem, WorkflowStartTrace, WorkflowStartValidationError,
};
pub(crate) use perennial_core_store::workflow_engine::start_statement::{
    StartLimitDisposition, StartMode, StartWorkflowAnswer, StartWorkflowBatchAnswer,
    StartWorkflowError, StartWorkflowItemOutcome,
};
// The calls of a caller's transaction, the separate app database outbox and
// the answers of held calls.
pub(crate) use perennial_core_db::db::failure_cause::{FailureCause, ServerErrorFacts};
pub(crate) use perennial_core_model::core::workflow::{
    WorkflowCancelGrace, WorkflowDefinitionDecl, WorkflowDefinitionError, WorkflowEndWindow,
    WorkflowHookDeadline, WorkflowKind, WorkflowTimerDuration, WorkflowVersionNumber,
    WorkflowWakeUpPolicy, MAX_WAKE_UP_PRIORITY, MAX_WORKFLOW_VERSION, MIN_WAKE_UP_PRIORITY,
    MIN_WORKFLOW_VERSION,
};
pub(crate) use perennial_core_store::broker::outbox::{
    app_outbox_insert_statement, held_caller_command_statement, AppOutbox, AppliedCommandOutcome,
    BatchAppliedItem, CallAnswerOutcome, CallRefusedAtApply, CallerBatchOutcome,
    CallerCommandAnswerCode, CallerCommandKind, CallerSendOutcome, DeferredCallRecord,
    DeferredCallStorage, HeldSignalCallError, OutboxError, OutboxNotice, OutcomeUnknowableReason,
    SignalRefusedAtApply, APP_OUTBOX_INSERT_COLUMNS, APP_OUTBOX_NOTICE_CHANNEL, APP_OUTBOX_TABLE,
    CALLER_COMMAND_PAYLOAD_MAXIMUM, HELD_CALLER_COMMAND_COLUMNS, HELD_CALLER_COMMAND_INSERT,
};
// The worker entry: one worker process from its manifest and the app's
// definitions. `ClientCore::serve` builds it.
pub(crate) use perennial_core_model::core::declarations::{AppCodec, AppDefinitions};
pub(crate) use perennial_core_worker::worker::from_manifest::{
    BootStep, RegistrationRefused, ServiceLoop, ServiceLoopCause, ServiceLoopDeath,
    StoppedDuringBoot, WakeUpPolicyRefused, WorkerRunEnd, WorkerStart, WorkerStartRefused,
    WorkerStopped, WORKER_BOOT,
};
pub(crate) use perennial_core_worker::worker::runner_beats::{
    ProcessExitSelfStopHook, SelfStopHook, SelfStopTrigger,
};
// The registration input of the worker entry (`AppDefinitions`).
pub(crate) use perennial_core_durable::durable::{
    compute_durable_input_digest, compute_sleep_input_digest, decode_recorded_id,
    decode_recorded_now, encode_recorded_id, encode_recorded_now, is_patch_marker_payload,
    DatabaseStepBodyError, DatabaseStepConfig, DatabaseStepOutcome, DatabaseStepRequest,
    DurableBodyError, DurableBodyResult, DurableChildRequest, DurableHandle, DurableReplayOp,
    DurableSleepRequest, DurableStepOutcome, DurableSuspendReason, DurableSuspendSignal,
    DurableTaskRequest, DurableTurnOutcome, DurableWakeUpReport, HeldRunNotActive,
    InlineStepBodyError, InlineStepConfig, InlineStepOutcome, InlineStepRequest,
    LostInlineRecoveryReport, NewSegmentError, NewSegmentRequest, RecordedStepRow,
    RecordedStepValue, RecordedValue, ReplayCursor, ReplayDecision, ReplayMismatch, SegmentLoad,
    SegmentTransitionOutcome, ERROR_CODE_CANCELLED_BY_WORKFLOW_ENDING,
    ERROR_CODE_STOPPED_BY_WORKFLOW_CODE,
};
pub(crate) use perennial_core_model::catalog::{
    ERROR_CODE_VALUE_TOO_LARGE_TO_PUBLISH, ERROR_CODE_VALUE_TOO_LARGE_TO_RECORD,
};
pub(crate) use perennial_core_model::core::declarations::{
    ClusterCapDeclaration, ClusterSettingsDeclaration, CodeScheduleDeclaration, CodeSchedules,
    EndHookDeadline, HookTargetSpec, PlaceReuse, PlaceReuseStart, RetentionClassDeclaration,
    RetentionFamily, RetentionKind, RunLimitBinding, RunLimitDeclaration, RunLimitScope,
    RunLimitWhenFull, ScheduleSetDeclaration, ScheduleTargetSpec, SegmentStepLimit,
    SegmentStepLimitOutOfRange, SignalDeclaration, TaskDeclaration, TaskKind, TaskOptionsSpec,
    TaskPlacement, WaitTarget, WorkflowDeclaration, WorkflowForm, WorkflowRunDeadline,
    WorkflowVersionBody, WorkflowVersionDeclaration,
};
pub(crate) use perennial_core_model::core::worker_bounds::MAX_INCIDENT_SUSPECTS;
pub(crate) use perennial_core_model::scheduler_manifest::{
    MAX_CHECK_INTERVAL_SECONDS, MIN_CHECK_INTERVAL_SECONDS,
};
pub(crate) use perennial_core_store::broker::incident_suspects::{
    IncidentSuspectGroup, IncidentSuspectsPayload,
};
pub(crate) use perennial_core_store::workflow_engine::error::WorkflowError;
pub(crate) use perennial_core_store::workflow_engine::graph_runtime::{
    ChildAtParentEnd, GraphTimerTarget,
};
pub(crate) use perennial_core_store::workflow_engine::stored_run::{
    DurableRecordSubtype, DurableStepKind, DurableStepMetadata, DurableStepState,
};
pub(crate) use perennial_core_worker::worker::probation::{
    classify_child_exit, encode_incident_suspects, needs_fresh_isolated_process,
    ChildExitClassification, ChildExitTrigger, ChildOccupantFacts, ChildProcessIncidentDraft,
    ProbationError, ProbationVerdict, RecordedIncident, MIN_INCIDENT_SUSPECTS,
};
pub(crate) use perennial_core_worker::worker::relay::{
    AppOutboxListenStopped, AppOutboxRelayRefusal, AppOutboxRelayRefused, AppOutboxRelays,
    AppOutboxRow, OutboxApplyOutcome, RelayError, RelayFailedStep, RelayFailure, RelayPassReport,
    RELAY_LISTEN_SAFETY_PASS_EVERY,
};
pub(crate) use perennial_core_worker::worker::scheduler::service::{
    SchedulerConfig, SchedulerConfigError, SchedulerService, SchedulerStop, SchedulerTickFailure,
    SchedulerTickReport, DEFAULT_MAX_SCHEDULES_PER_TICK,
};
pub(crate) use perennial_core_worker::worker::scheduler::state::{
    DueScheduleCursor, DueScheduleEntry, DEFAULT_DUE_SCAN_BATCH, MAX_DUE_SCAN_BATCH,
};

// The worker entry of a process. A client starts its worker with
// `ClientCore::serve`, which builds the `WorkerStart`.
pub(crate) use perennial_core_worker::worker::from_manifest::run_worker;
// The baseline SQL texts, for the schema guard suites of `tests/`, and the
// texts of the whole install chain, for the contract check of `tools/`.
pub use perennial_core_store::broker::migrations::{
    install_chain_sql_texts, InstallChainText, BASELINE_SQL_FILE_TEXTS,
};

/// The allocator of the test program of this crate.
#[cfg(test)]
#[global_allocator]
static GLOBAL_ALLOCATOR: perennial_core_model::model_test_support::allocator::CountingAllocator =
    perennial_core_model::model_test_support::allocator::CountingAllocator;
