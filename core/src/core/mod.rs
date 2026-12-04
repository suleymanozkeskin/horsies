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
pub mod workflow;

// Re-exports for convenience.
pub use config::{
    mask_database_url, AppConfig, AppConfigError, ByteSize, ClusterCapSetting, CronEnumTerm,
    CronNumericTerm, CronOrdinal, CronSchedule, CustomQueueConfig, CustomQueueConfigError,
    DailySchedule, DaySelector, EnqueueRetention, HeldResultsBudget, HeldResultsBudgetOverride,
    HourlySchedule, IntervalSchedule, Month, MonthlySchedule, OutageDuration, OutageLimit,
    OutageTolerance, OutageToleranceInvalid, PausedAgeRefused, PausedWorkflowAge, PayloadPolicy,
    PostgresConfig, PostgresConfigError, QueueMode, RecoveryConfig, RecoveryConfigError,
    ResilienceConfigError, ResolvedHeldResults, RetentionChoice, RetentionClassKeyRefused,
    RetentionConfig, RetentionConfigError, ScheduleConfig, SchedulePattern, SessionDatabase,
    TaskSchedule, Weekday, WeeklySchedule, WorkerResilienceConfig,
};
pub use error::{HorsiesError, HorsiesErrorCategory, HorsiesErrorCode, ValidationReport};
pub use registry::TaskRegistry;
pub use task::{
    check_cancel_grace_ms, error_code_label, AsyncTaskFn, BackoffStrategy, BlockingTaskFn,
    BuiltInTaskCode, CancelGraceOutOfRange, ContractCode, CustomCode, CustomCodeRefused,
    DeclaredCodeRefusal, DeclaredCodesRefused, DeclaredErrorCode, DeclaredErrorCodes,
    EnqueueFailureCause, ErrorCodeLabel, ExceptionRecord, Execution, ExecutionClass,
    OperationalCode, OutcomeCode, RegisteredTask, ResultSlot, RetrievalCode, RetryPolicy,
    RetryPolicyError, SentKey, StoredErrorRefused, SubWorkflowFailure, TaskAttemptInfo, TaskError,
    TaskErrorCode, TaskErrorKind, TaskInfo, TaskOptions, TaskResult, TaskSendError,
    TaskSendErrorCode, TaskSendPayload, TaskSendResult, DEFAULT_CANCEL_GRACE_MS, UNDECLARED_LABEL,
};
pub use types::{TaskAttemptOutcome, TaskStatus, TASK_TERMINAL_STATES, TASK_TERMINAL_VALUES};
pub use workflow::{
    AnyNode, FailedDependencyTolerance, HandleOperation, HandleResult, JoinType, NodeKey, OnError,
    RunState, StartRefusalCause, StoredToleranceRefused, SubWorkflowParameters, SubWorkflowSummary,
    SuccessCase, SuccessPolicy, ToleratedDependencies, WorkflowContext, WorkflowHandleError,
    WorkflowHandleErrorCode, WorkflowMetadata, WorkflowNodeStatus, WorkflowSpec,
    WorkflowStartError, WorkflowStartErrorCode, WorkflowStartResult, WF_TASK_TERMINAL_VALUES,
    WORKFLOW_NODE_TERMINAL_STATES, WORKFLOW_TERMINAL_STATES,
};
