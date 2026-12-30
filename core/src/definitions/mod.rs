//! The registration data of an app: its definitions and their declarations.
//!
//! The types live where the registration reads them; this module is the one
//! public path.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub use crate::core::declarations::AppDefinitions;
pub use crate::core::declarations::{
    ClusterCapDeclaration, QueueDeclaration, SegmentStepLimitOutOfRange,
};
pub use crate::core::declarations::{
    ClusterSettingsDeclaration, CodeScheduleDeclaration, CodeSchedules, EndHookDeadline,
    HookTargetSpec, PlaceReuse, PlaceReuseStart, RetentionClassDeclaration, RetentionFamily,
    RetentionKind, RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
    ScheduleSetDeclaration, ScheduleTargetSpec, SegmentStepLimit, SignalDeclaration,
    TaskDeclaration, TaskKind, TaskOptionsSpec, TaskPlacement, WaitTarget, WorkflowDeclaration,
    WorkflowForm, WorkflowRunDeadline, WorkflowVersionBody, WorkflowVersionDeclaration,
};
pub use crate::core::task::execution::ExecutionMode;
// The task options that a client declares, the stored options that
// `TaskOptionsSpec::of_declared` makes of them, and their refusals.
pub use crate::core::task::declared_options::{
    DeclaredDatabaseStepOptions, DeclaredMaxDelay, DeclaredMicroseconds, DeclaredOptionRefusal,
    DeclaredRetry, DeclaredTaskOptions, RetryCodeScope,
};
pub use crate::core::task::error::CodeTextRefusal;
pub use crate::core::task::error::{ErrorCodeText, ErrorCodeTextRefusal};
pub use crate::core::task::options::{
    retries_of_attempts, RETRY_POLICY_ATTEMPTS_MAXIMUM, RETRY_POLICY_ATTEMPTS_MINIMUM,
};
pub use crate::core::task::{GraceUse, OnStopRequest, RetryPolicyError, TimeoutUse};
pub use crate::core::task::{OutputLimit, TaskOutputLimit};
// The pattern of a schedule.
pub use crate::core::config::schedule::{
    CronEnumTerm, CronNumericTerm, CronSchedule, DailySchedule, DaySelector, HourlySchedule,
    IntervalSchedule, Month, MonthlySchedule, SchedulePattern, Weekday, WeeklySchedule,
};
// The fire times of a schedule pattern, from the start of a call or from the
// anchor of a stored schedule.
pub use crate::core::schedule_times::{
    fire_times_after_anchor, fire_times_between, parse_schedule_pattern, FireTimesError,
    SchedulePatternTextError,
};
