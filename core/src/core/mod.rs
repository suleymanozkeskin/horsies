#![cfg_attr(test, allow(clippy::unwrap_used))]

pub mod boot_failure;
pub mod codec;
pub mod config;
pub mod defaults;
pub mod error;
pub(crate) mod history;
pub mod lifecycle;
pub mod python_text;
pub mod registry;
pub mod task;
pub mod types;
pub mod value_codec;
pub mod workflow;

// Re-exports for convenience.
pub use config::{
    mask_database_url, AppConfig, AppConfigError, ByteSize, Cap, CapError, ClusterCapSetting,
    CronEnumTerm, CronNumericTerm, CronOrdinal, CronSchedule, CustomQueueConfig,
    CustomQueueConfigError, DailySchedule, DaySelector, EnqueueRetention, HeldResultsBudget,
    HeldResultsBudgetOverride, HourlySchedule, IntervalSchedule, Month, MonthlySchedule,
    OutageDuration, OutageLimit, OutageTolerance, OutageToleranceInvalid, PayloadPolicy,
    PostgresConfig, PostgresConfigError, QueueMode, RecoveryConfig, RecoveryConfigError,
    ResilienceConfigError, ResolvedHeldResults, RetentionChoice, RetentionClassKeyRefused,
    RetentionConfig, RetentionConfigError, ScheduleConfig, SchedulePattern, SessionDatabase,
    TaskSchedule, Weekday, WeeklySchedule, WorkerResilienceConfig,
};
pub use error::{HorsiesError, HorsiesErrorCategory, HorsiesErrorCode, ValidationReport};
pub use registry::TaskRegistry;
pub use task::{
    check_cancel_grace_ms, check_explicit_execution_mode, check_max_attempts, error_code_label,
    AsyncTaskFn, BackoffStrategy, BlockingTaskFn, BuiltInTaskCode, CancelGraceOutOfRange,
    ContractCode, CustomCode, CustomCodeRefused, DeadlineScope, DeclaredCodeRefusal,
    DeclaredCodesRefused, DeclaredErrorCode, DeclaredErrorCodes, EnqueueFailureCause,
    ErrorCodeLabel, ExceptionRecord, Execution, ExecutionClass, ExplicitExecutionMode,
    InvocationKind, MissingExecutionMode, OperationalCode, OutcomeCode, ProcessLossRetryCoverage,
    RegisteredTask, ResultSlot, RetrievalCode, RetryConfig, RetryConfigError, RetryPolicy,
    RetryPolicyError, SendOnce, SendOnceError, SentKey, StoredErrorRefused, SubWorkflowFailure,
    SupersededAttemptFacts, TaskAttemptInfo, TaskEndFacts, TaskError, TaskErrorCode, TaskErrorKind,
    TaskInfo, TaskOptions, TaskResult, TaskRunOrigin, TaskSendError, TaskSendErrorCode,
    TaskSendPayload, TaskSendResult, DEFAULT_CANCEL_GRACE_MS, DEFAULT_FIXED_JITTER_PERCENT,
    MAX_MAX_ATTEMPTS, MIN_MAX_ATTEMPTS, UNDECLARED_LABEL,
};
pub use types::{TaskAttemptOutcome, TaskStatus, TASK_TERMINAL_STATES, TASK_TERMINAL_VALUES};
pub use value_codec::{
    decode_stored_bytes, digest_plain_bytes, encode_stored_bytes, CodecContext, CodecOperation,
    CodecRole, NoValueCodec, ValueCodec, ValueCodecError, ValueErased, CODEC_HEADER_CUSTOM,
    CODEC_HEADER_PLAIN, KEY_TEXT_PLAIN_MAXIMUM, KEY_TEXT_STORED_MAXIMUM, MATCH_KEY_PLAIN_MAXIMUM,
    MATCH_KEY_STORED_MAXIMUM, OUTPUT_CHUNK_BYTES_MAXIMUM, RECORDED_VALUE_MAXIMUM,
    STORED_VALUE_MAXIMUM, STORED_VALUE_WRAPPER_MARGIN, STORED_WRAPPER_MAXIMUM,
    VALUE_CODEC_HEADER_LENGTH,
};
pub use workflow::{
    AnyNode, JoinType, NodeKey, OnError, RunState, SubWorkflowParameters, SubWorkflowSummary,
    SuccessCase, SuccessPolicy, WorkflowCancelGrace, WorkflowContext, WorkflowDefinitionDecl,
    WorkflowDefinitionError, WorkflowEndWindow, WorkflowHookDeadline, WorkflowKind,
    WorkflowMetadata, WorkflowNodeStatus, WorkflowSpec, WorkflowTimerDuration,
    WorkflowVersionNumber, WorkflowWakeUpPolicy, DEFAULT_WAKE_UP_CRASH_LIMIT, MAX_WAKE_UP_PRIORITY,
    MAX_WORKFLOW_VERSION, MIN_WAKE_UP_PRIORITY, MIN_WORKFLOW_VERSION, WF_TASK_TERMINAL_VALUES,
    WORKFLOW_NODE_TERMINAL_STATES, WORKFLOW_TERMINAL_STATES,
};
