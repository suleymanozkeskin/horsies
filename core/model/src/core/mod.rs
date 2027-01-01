#![cfg_attr(test, allow(clippy::unwrap_used))]

pub mod boot_failure;
pub mod child_command;
pub mod client_family;
pub mod codec;
pub mod config;
pub mod cut_text;
pub mod declarations;
pub mod defaults;
pub mod error;

pub mod body_in_process;
pub mod bounded_values;
pub mod call_name;
pub mod call_site;
pub mod child_start;
pub mod crash_points;
pub mod fault_seam;
pub mod faults_not_met;
pub mod fire_deferral;
pub mod frame_bounds;
pub mod frame_values;
pub mod id_texts;
pub mod keys;
pub mod length;
pub mod lifecycle;
pub mod listen_address;
pub mod logged_step;
pub mod operation_form;
pub mod periods;
pub mod python_text;
pub mod registry;
pub mod reported_work;
pub mod rerun_error_code;
pub mod schedule_digest;
pub mod schedule_times;
pub mod served_app;
pub mod sql_state;
pub mod task;
pub mod trace_carrier;
pub mod types;
pub mod value_codec;
pub mod wake_up_fence;
pub mod width;
pub mod worker_bounds;
pub mod worker_liveness;
pub mod workflow;

// Re-exports for convenience.
pub use crate::core::defaults::STORED_VALUE_MAXIMUM;
pub use config::{
    mask_database_url, AppConfig, AppConfigError, ByteSize, Cap, CapError, ClusterCapSetting,
    CronEnumTerm, CronNumericTerm, CronOrdinal, CronSchedule, CustomQueueConfig,
    CustomQueueConfigError, DailySchedule, DaySelector, EnqueueRetention, HourlySchedule,
    IntervalSchedule, Month, MonthlySchedule, PayloadPolicy, PostgresConfig, PostgresConfigError,
    QueueMode, RecoveryConfig, RecoveryConfigError, RetentionChoice, RetentionClassKeyRefused,
    RetentionConfig, RetentionConfigError, ScheduleConfig, SchedulePattern, SessionDatabase,
    TaskSchedule, Weekday, WeeklySchedule,
};
pub use error::{EngineErrorCategory, EngineErrorCode, PerennialError, ValidationReport};
pub use registry::TaskRegistry;
pub use task::{
    check_cancel_grace_micros, check_max_attempts, error_code_label, AsyncTaskFn, BackoffStrategy,
    BlockingTaskFn, BuiltInTaskCode, CancelGraceOutOfRange, ContractCode, CustomCode,
    CustomCodeRefused, DeadlineScope, DeclaredCodeRefusal, DeclaredCodesRefused, DeclaredErrorCode,
    DeclaredErrorCodes, ErrorCodeLabel, ExceptionRecord, ExecutionMode, InvocationKind,
    OperationalCode, OutcomeCode, RegisteredTask, ReportedExecution, ResultSlot, RetryPolicy,
    RetryPolicyError, SendOnce, SendOnceError, StoredErrorRefused, SubWorkflowFailure,
    TaskAttemptInfo, TaskError, TaskErrorCode, TaskErrorKind, TaskInfo, TaskOptions, TaskResult,
    TaskRunOrigin, TaskSendErrorCode, DEFAULT_CANCEL_GRACE_MICROS, DEFAULT_FIXED_JITTER_PERCENT,
    MAX_MAX_ATTEMPTS, MIN_MAX_ATTEMPTS, UNDECLARED_LABEL,
};
pub use types::{TaskAttemptOutcome, TaskStatus, TASK_TERMINAL_STATES, TASK_TERMINAL_VALUES};
pub use value_codec::{
    decode_stored_bytes, decode_stored_bytes_borrowed, digest_plain_bytes, encode_stored_bytes,
    CodecContext, CodecOperation, CodecRole, CodecRoot, NoValueCodec, ValueCodec, ValueCodecError,
    ValueErased, CODEC_HEADER_CUSTOM, CODEC_HEADER_PLAIN, KEY_TEXT_PLAIN_MAXIMUM,
    KEY_TEXT_STORED_MAXIMUM, MATCH_KEY_PLAIN_MAXIMUM, MATCH_KEY_STORED_MAXIMUM,
    OUTPUT_CHUNK_BYTES_MAXIMUM, RECORDED_VALUE_MAXIMUM, STORED_VALUE_WRAPPER_MARGIN,
    STORED_WRAPPER_MAXIMUM, VALUE_CODEC_HEADER_LENGTH,
};
pub use workflow::{
    JoinType, NodeKey, RunState, SubWorkflowParameters, SubWorkflowSummary, WorkflowCancelGrace,
    WorkflowDefinitionDecl, WorkflowDefinitionError, WorkflowEndWindow, WorkflowHookDeadline,
    WorkflowKind, WorkflowMetadata, WorkflowNodeStatus, WorkflowTimerDuration,
    WorkflowVersionNumber, WorkflowWakeUpPolicy, MAX_WAKE_UP_PRIORITY, MAX_WORKFLOW_VERSION,
    MIN_WAKE_UP_PRIORITY, MIN_WORKFLOW_VERSION, WF_TASK_TERMINAL_VALUES,
    WORKFLOW_NODE_TERMINAL_STATES, WORKFLOW_TERMINAL_STATES,
};

#[cfg(test)]
mod sha2_vectors_tests;
