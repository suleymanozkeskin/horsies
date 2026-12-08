//! Frozen 0.9.0 closed code catalogs and explicit database-code bijections.
//!
//! Every enum in this module is closed and defines:
//! - `ALL`: every variant in declaration order.
//! - `as_str(self) -> &'static str`: canonical SCREAMING_SNAKE_CASE wire text.
//! - `from_str_code(&str) -> Option<Self>` and `std::str::FromStr`: exact round-trip parser.
//! - `to_db_code(self) -> i16` and `from_db_code(i16) -> Option<Self>` where the
//!   enum maps to a `smallint` database column (always via explicit `match`,
//!   never discriminant casting).

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// Error returned when parsing a closed catalog code from an unknown string.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unknown {catalog} code: {value:?}")]
pub struct UnknownCatalogCode {
    pub catalog: &'static str,
    pub value: String,
}

macro_rules! impl_str_code_boilerplate {
    ($ty:ty, $catalog_name:literal) => {
        impl fmt::Display for $ty {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.as_str())
            }
        }

        impl FromStr for $ty {
            type Err = UnknownCatalogCode;

            fn from_str(s: &str) -> Result<Self, Self::Err> {
                Self::from_str_code(s).ok_or_else(|| UnknownCatalogCode {
                    catalog: $catalog_name,
                    value: s.to_owned(),
                })
            }
        }
    };
}

// ---------------------------------------------------------------------------
// 1. BuiltInCode (25 variants) + PROCESS_LOSS_CODES (8 variants)
// ---------------------------------------------------------------------------

/// Built-in failure codes written by horsies for task runs, attempts, and steps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum BuiltInCode {
    UnhandledException,
    ReturnTypeMismatch,
    ReturnNotATaskResult,
    StoredInputUnreadable,
    ResultTooLarge,
    TaskTimeout,
    TaskStuck,
    InlineStepStoppedByWakeUpTimeLimit,
    AttemptCrashedItsChildProcess,
    AttemptLostWithSharedChildProcess,
    AttemptLostWhenReusedChildProcessDied,
    AttemptLostWithWorker,
    AttemptLostAtWorkerShutdown,
    AttemptLostSeatLeaseExpired,
    AttemptLostSeatDefect,
    NeighbourBlockedLoop,
    NeighbourStuck,
    TaskBlockedEventLoop,
    DeadlinePassedBeforeAttempt,
    DeadlinePassedWaitingForLimitPlace,
    DeadlinePassedWhileQueuePaused,
    StepInputRefused,
    RunLimitFull,
    ChildDepthLimitReached,
    SignalWaitTimedOut,
}

/// The 8 codes of an attempt that a process loss ended and that the attempt did
/// not cause.
pub const PROCESS_LOSS_CODES: [BuiltInCode; 8] = [
    BuiltInCode::AttemptLostWithSharedChildProcess,
    BuiltInCode::AttemptLostWhenReusedChildProcessDied,
    BuiltInCode::AttemptLostWithWorker,
    BuiltInCode::AttemptLostAtWorkerShutdown,
    BuiltInCode::AttemptLostSeatLeaseExpired,
    BuiltInCode::AttemptLostSeatDefect,
    BuiltInCode::NeighbourBlockedLoop,
    BuiltInCode::NeighbourStuck,
];

impl BuiltInCode {
    pub const ALL: [Self; 25] = [
        Self::UnhandledException,
        Self::ReturnTypeMismatch,
        Self::ReturnNotATaskResult,
        Self::StoredInputUnreadable,
        Self::ResultTooLarge,
        Self::TaskTimeout,
        Self::TaskStuck,
        Self::InlineStepStoppedByWakeUpTimeLimit,
        Self::AttemptCrashedItsChildProcess,
        Self::AttemptLostWithSharedChildProcess,
        Self::AttemptLostWhenReusedChildProcessDied,
        Self::AttemptLostWithWorker,
        Self::AttemptLostAtWorkerShutdown,
        Self::AttemptLostSeatLeaseExpired,
        Self::AttemptLostSeatDefect,
        Self::NeighbourBlockedLoop,
        Self::NeighbourStuck,
        Self::TaskBlockedEventLoop,
        Self::DeadlinePassedBeforeAttempt,
        Self::DeadlinePassedWaitingForLimitPlace,
        Self::DeadlinePassedWhileQueuePaused,
        Self::StepInputRefused,
        Self::RunLimitFull,
        Self::ChildDepthLimitReached,
        Self::SignalWaitTimedOut,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::UnhandledException => "UNHANDLED_EXCEPTION",
            Self::ReturnTypeMismatch => "RETURN_TYPE_MISMATCH",
            Self::ReturnNotATaskResult => "RETURN_NOT_A_TASK_RESULT",
            Self::StoredInputUnreadable => "STORED_INPUT_UNREADABLE",
            Self::ResultTooLarge => "RESULT_TOO_LARGE",
            Self::TaskTimeout => "TASK_TIMEOUT",
            Self::TaskStuck => "TASK_STUCK",
            Self::InlineStepStoppedByWakeUpTimeLimit => "INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT",
            Self::AttemptCrashedItsChildProcess => "ATTEMPT_CRASHED_ITS_CHILD_PROCESS",
            Self::AttemptLostWithSharedChildProcess => "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS",
            Self::AttemptLostWhenReusedChildProcessDied => {
                "ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED"
            }
            Self::AttemptLostWithWorker => "ATTEMPT_LOST_WITH_WORKER",
            Self::AttemptLostAtWorkerShutdown => "ATTEMPT_LOST_AT_WORKER_SHUTDOWN",
            Self::AttemptLostSeatLeaseExpired => "ATTEMPT_LOST_SEAT_LEASE_EXPIRED",
            Self::AttemptLostSeatDefect => "ATTEMPT_LOST_SEAT_DEFECT",
            Self::NeighbourBlockedLoop => "NEIGHBOUR_BLOCKED_LOOP",
            Self::NeighbourStuck => "NEIGHBOUR_STUCK",
            Self::TaskBlockedEventLoop => "TASK_BLOCKED_EVENT_LOOP",
            Self::DeadlinePassedBeforeAttempt => "DEADLINE_PASSED_BEFORE_ATTEMPT",
            Self::DeadlinePassedWaitingForLimitPlace => "DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE",
            Self::DeadlinePassedWhileQueuePaused => "DEADLINE_PASSED_WHILE_QUEUE_PAUSED",
            Self::StepInputRefused => "STEP_INPUT_REFUSED",
            Self::RunLimitFull => "RUN_LIMIT_FULL",
            Self::ChildDepthLimitReached => "CHILD_DEPTH_LIMIT_REACHED",
            Self::SignalWaitTimedOut => "SIGNAL_WAIT_TIMED_OUT",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "UNHANDLED_EXCEPTION" => Some(Self::UnhandledException),
            "RETURN_TYPE_MISMATCH" => Some(Self::ReturnTypeMismatch),
            "RETURN_NOT_A_TASK_RESULT" => Some(Self::ReturnNotATaskResult),
            "STORED_INPUT_UNREADABLE" => Some(Self::StoredInputUnreadable),
            "RESULT_TOO_LARGE" => Some(Self::ResultTooLarge),
            "TASK_TIMEOUT" => Some(Self::TaskTimeout),
            "TASK_STUCK" => Some(Self::TaskStuck),
            "INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT" => {
                Some(Self::InlineStepStoppedByWakeUpTimeLimit)
            }
            "ATTEMPT_CRASHED_ITS_CHILD_PROCESS" => Some(Self::AttemptCrashedItsChildProcess),
            "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS" => {
                Some(Self::AttemptLostWithSharedChildProcess)
            }
            "ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED" => {
                Some(Self::AttemptLostWhenReusedChildProcessDied)
            }
            "ATTEMPT_LOST_WITH_WORKER" => Some(Self::AttemptLostWithWorker),
            "ATTEMPT_LOST_AT_WORKER_SHUTDOWN" => Some(Self::AttemptLostAtWorkerShutdown),
            "ATTEMPT_LOST_SEAT_LEASE_EXPIRED" => Some(Self::AttemptLostSeatLeaseExpired),
            "ATTEMPT_LOST_SEAT_DEFECT" => Some(Self::AttemptLostSeatDefect),
            "NEIGHBOUR_BLOCKED_LOOP" => Some(Self::NeighbourBlockedLoop),
            "NEIGHBOUR_STUCK" => Some(Self::NeighbourStuck),
            "TASK_BLOCKED_EVENT_LOOP" => Some(Self::TaskBlockedEventLoop),
            "DEADLINE_PASSED_BEFORE_ATTEMPT" => Some(Self::DeadlinePassedBeforeAttempt),
            "DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE" => {
                Some(Self::DeadlinePassedWaitingForLimitPlace)
            }
            "DEADLINE_PASSED_WHILE_QUEUE_PAUSED" => Some(Self::DeadlinePassedWhileQueuePaused),
            "STEP_INPUT_REFUSED" => Some(Self::StepInputRefused),
            "RUN_LIMIT_FULL" => Some(Self::RunLimitFull),
            "CHILD_DEPTH_LIMIT_REACHED" => Some(Self::ChildDepthLimitReached),
            "SIGNAL_WAIT_TIMED_OUT" => Some(Self::SignalWaitTimedOut),
            _ => None,
        }
    }

    /// Whether this code belongs to [`PROCESS_LOSS_CODES`] (an attempt lost to
    /// external process/worker/neighbour death without blaming the attempt).
    pub const fn is_process_loss(self) -> bool {
        matches!(
            self,
            Self::AttemptLostWithSharedChildProcess
                | Self::AttemptLostWhenReusedChildProcessDied
                | Self::AttemptLostWithWorker
                | Self::AttemptLostAtWorkerShutdown
                | Self::AttemptLostSeatLeaseExpired
                | Self::AttemptLostSeatDefect
                | Self::NeighbourBlockedLoop
                | Self::NeighbourStuck
        )
    }

    /// Whether a task retry policy may list and retry this code.
    ///
    /// Pre-attempt deadlines, unreadable stored inputs, and workflow-step
    /// pre-execution refusals are never retried by a task retry policy.
    pub const fn is_retryable_by_policy(self) -> bool {
        !matches!(
            self,
            Self::StoredInputUnreadable
                | Self::DeadlinePassedBeforeAttempt
                | Self::DeadlinePassedWaitingForLimitPlace
                | Self::DeadlinePassedWhileQueuePaused
                | Self::StepInputRefused
                | Self::RunLimitFull
                | Self::ChildDepthLimitReached
                | Self::SignalWaitTimedOut
        )
    }
}

impl_str_code_boilerplate!(BuiltInCode, "BuiltInCode");

// ---------------------------------------------------------------------------
// 2. WorkflowFailureCause (3 variants)
// ---------------------------------------------------------------------------

/// Why a workflow run failed when its code returned no declared error.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkflowFailureCause {
    FailedByOperator,
    FailedByRun,
    EndJoinNotMet,
}

impl WorkflowFailureCause {
    pub const ALL: [Self; 3] = [
        Self::FailedByOperator,
        Self::FailedByRun,
        Self::EndJoinNotMet,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FailedByOperator => "FAILED_BY_OPERATOR",
            Self::FailedByRun => "FAILED_BY_RUN",
            Self::EndJoinNotMet => "END_JOIN_NOT_MET",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "FAILED_BY_OPERATOR" => Some(Self::FailedByOperator),
            "FAILED_BY_RUN" => Some(Self::FailedByRun),
            "END_JOIN_NOT_MET" => Some(Self::EndJoinNotMet),
            _ => None,
        }
    }
}

impl_str_code_boilerplate!(WorkflowFailureCause, "WorkflowFailureCause");

// ---------------------------------------------------------------------------
// 3. CancelCause (11 variants)
// ---------------------------------------------------------------------------

/// Why a run ended cancelled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CancelCause {
    TaskRunCancelledByOperator,
    CancelledByWorkflowEnding,
    StoppedByWorkflowCode,
    CancelledByOperator,
    CancelledByRun,
    CancelledByParent,
    EndRequestAcceptedByCode,
    EndWindowPassed,
    EndWindowPassedWaitingForLimitPlace,
    EndWindowPassedWhileQueuePaused,
    RefusedByRunLimit,
}

impl CancelCause {
    pub const ALL: [Self; 11] = [
        Self::TaskRunCancelledByOperator,
        Self::CancelledByWorkflowEnding,
        Self::StoppedByWorkflowCode,
        Self::CancelledByOperator,
        Self::CancelledByRun,
        Self::CancelledByParent,
        Self::EndRequestAcceptedByCode,
        Self::EndWindowPassed,
        Self::EndWindowPassedWaitingForLimitPlace,
        Self::EndWindowPassedWhileQueuePaused,
        Self::RefusedByRunLimit,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TaskRunCancelledByOperator => "TASK_RUN_CANCELLED_BY_OPERATOR",
            Self::CancelledByWorkflowEnding => "CANCELLED_BY_WORKFLOW_ENDING",
            Self::StoppedByWorkflowCode => "STOPPED_BY_WORKFLOW_CODE",
            Self::CancelledByOperator => "CANCELLED_BY_OPERATOR",
            Self::CancelledByRun => "CANCELLED_BY_RUN",
            Self::CancelledByParent => "CANCELLED_BY_PARENT",
            Self::EndRequestAcceptedByCode => "END_REQUEST_ACCEPTED_BY_CODE",
            Self::EndWindowPassed => "END_WINDOW_PASSED",
            Self::EndWindowPassedWaitingForLimitPlace => {
                "END_WINDOW_PASSED_WAITING_FOR_LIMIT_PLACE"
            }
            Self::EndWindowPassedWhileQueuePaused => "END_WINDOW_PASSED_WHILE_QUEUE_PAUSED",
            Self::RefusedByRunLimit => "REFUSED_BY_RUN_LIMIT",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "TASK_RUN_CANCELLED_BY_OPERATOR" => Some(Self::TaskRunCancelledByOperator),
            "CANCELLED_BY_WORKFLOW_ENDING" => Some(Self::CancelledByWorkflowEnding),
            "STOPPED_BY_WORKFLOW_CODE" => Some(Self::StoppedByWorkflowCode),
            "CANCELLED_BY_OPERATOR" => Some(Self::CancelledByOperator),
            "CANCELLED_BY_RUN" => Some(Self::CancelledByRun),
            "CANCELLED_BY_PARENT" => Some(Self::CancelledByParent),
            "END_REQUEST_ACCEPTED_BY_CODE" => Some(Self::EndRequestAcceptedByCode),
            "END_WINDOW_PASSED" => Some(Self::EndWindowPassed),
            "END_WINDOW_PASSED_WAITING_FOR_LIMIT_PLACE" => {
                Some(Self::EndWindowPassedWaitingForLimitPlace)
            }
            "END_WINDOW_PASSED_WHILE_QUEUE_PAUSED" => Some(Self::EndWindowPassedWhileQueuePaused),
            "REFUSED_BY_RUN_LIMIT" => Some(Self::RefusedByRunLimit),
            _ => None,
        }
    }
}

impl_str_code_boilerplate!(CancelCause, "CancelCause");

// ---------------------------------------------------------------------------
// 4. DeadlineCause (6 variants)
// ---------------------------------------------------------------------------

/// Where a run waited when its deadline passed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DeadlineCause {
    DeadlinePassedBeforeAttempt,
    DeadlinePassedWaitingForLimitPlace,
    DeadlinePassedWhileQueuePaused,
    WorkflowRunDeadlinePassed,
    WorkflowRunDeadlinePassedWaitingForLimitPlace,
    WorkflowRunDeadlinePassedWhileQueuePaused,
}

impl DeadlineCause {
    pub const ALL: [Self; 6] = [
        Self::DeadlinePassedBeforeAttempt,
        Self::DeadlinePassedWaitingForLimitPlace,
        Self::DeadlinePassedWhileQueuePaused,
        Self::WorkflowRunDeadlinePassed,
        Self::WorkflowRunDeadlinePassedWaitingForLimitPlace,
        Self::WorkflowRunDeadlinePassedWhileQueuePaused,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DeadlinePassedBeforeAttempt => "DEADLINE_PASSED_BEFORE_ATTEMPT",
            Self::DeadlinePassedWaitingForLimitPlace => "DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE",
            Self::DeadlinePassedWhileQueuePaused => "DEADLINE_PASSED_WHILE_QUEUE_PAUSED",
            Self::WorkflowRunDeadlinePassed => "WORKFLOW_RUN_DEADLINE_PASSED",
            Self::WorkflowRunDeadlinePassedWaitingForLimitPlace => {
                "WORKFLOW_RUN_DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE"
            }
            Self::WorkflowRunDeadlinePassedWhileQueuePaused => {
                "WORKFLOW_RUN_DEADLINE_PASSED_WHILE_QUEUE_PAUSED"
            }
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "DEADLINE_PASSED_BEFORE_ATTEMPT" => Some(Self::DeadlinePassedBeforeAttempt),
            "DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE" => {
                Some(Self::DeadlinePassedWaitingForLimitPlace)
            }
            "DEADLINE_PASSED_WHILE_QUEUE_PAUSED" => Some(Self::DeadlinePassedWhileQueuePaused),
            "WORKFLOW_RUN_DEADLINE_PASSED" => Some(Self::WorkflowRunDeadlinePassed),
            "WORKFLOW_RUN_DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE" => {
                Some(Self::WorkflowRunDeadlinePassedWaitingForLimitPlace)
            }
            "WORKFLOW_RUN_DEADLINE_PASSED_WHILE_QUEUE_PAUSED" => {
                Some(Self::WorkflowRunDeadlinePassedWhileQueuePaused)
            }
            _ => None,
        }
    }
}

impl_str_code_boilerplate!(DeadlineCause, "DeadlineCause");

// ---------------------------------------------------------------------------
// 5. QuarantineReason (16 variants, explicit DB smallint 1..=16 bijection)
// ---------------------------------------------------------------------------

/// Why the engine quarantined a workflow run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum QuarantineReason {
    WorkflowCodeRaised,
    JournalMismatch,
    StepInputChanged,
    WakeUpCrashLimitReached,
    StepNotInDefinitions,
    SentRunNotInDefinitions,
    ObservedRunNotInDefinitions,
    SegmentFull,
    RecordUnreadable,
    GraphBuilderNotOnWorker,
    GraphBuildRefused,
    WakeUpEndNotRecorded,
    EndHookTargetNotInEndHooks,
    NewSegmentVersionNotRegistered,
    DurableSuspendSwallowed,
    StepStartDeploymentProblem,
}

impl QuarantineReason {
    pub const ALL: [Self; 16] = [
        Self::WorkflowCodeRaised,
        Self::JournalMismatch,
        Self::StepInputChanged,
        Self::WakeUpCrashLimitReached,
        Self::StepNotInDefinitions,
        Self::SentRunNotInDefinitions,
        Self::ObservedRunNotInDefinitions,
        Self::SegmentFull,
        Self::RecordUnreadable,
        Self::GraphBuilderNotOnWorker,
        Self::GraphBuildRefused,
        Self::WakeUpEndNotRecorded,
        Self::EndHookTargetNotInEndHooks,
        Self::NewSegmentVersionNotRegistered,
        Self::DurableSuspendSwallowed,
        Self::StepStartDeploymentProblem,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WorkflowCodeRaised => "WORKFLOW_CODE_RAISED",
            Self::JournalMismatch => "JOURNAL_MISMATCH",
            Self::StepInputChanged => "STEP_INPUT_CHANGED",
            Self::WakeUpCrashLimitReached => "WAKE_UP_CRASH_LIMIT_REACHED",
            Self::StepNotInDefinitions => "STEP_NOT_IN_DEFINITIONS",
            Self::SentRunNotInDefinitions => "SENT_RUN_NOT_IN_DEFINITIONS",
            Self::ObservedRunNotInDefinitions => "OBSERVED_RUN_NOT_IN_DEFINITIONS",
            Self::SegmentFull => "SEGMENT_FULL",
            Self::RecordUnreadable => "RECORD_UNREADABLE",
            Self::GraphBuilderNotOnWorker => "GRAPH_BUILDER_NOT_ON_WORKER",
            Self::GraphBuildRefused => "GRAPH_BUILD_REFUSED",
            Self::WakeUpEndNotRecorded => "WAKE_UP_END_NOT_RECORDED",
            Self::EndHookTargetNotInEndHooks => "END_HOOK_TARGET_NOT_IN_END_HOOKS",
            Self::NewSegmentVersionNotRegistered => "NEW_SEGMENT_VERSION_NOT_REGISTERED",
            Self::DurableSuspendSwallowed => "DURABLE_SUSPEND_SWALLOWED",
            Self::StepStartDeploymentProblem => "STEP_START_DEPLOYMENT_PROBLEM",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "WORKFLOW_CODE_RAISED" => Some(Self::WorkflowCodeRaised),
            "JOURNAL_MISMATCH" => Some(Self::JournalMismatch),
            "STEP_INPUT_CHANGED" => Some(Self::StepInputChanged),
            "WAKE_UP_CRASH_LIMIT_REACHED" => Some(Self::WakeUpCrashLimitReached),
            "STEP_NOT_IN_DEFINITIONS" => Some(Self::StepNotInDefinitions),
            "SENT_RUN_NOT_IN_DEFINITIONS" => Some(Self::SentRunNotInDefinitions),
            "OBSERVED_RUN_NOT_IN_DEFINITIONS" => Some(Self::ObservedRunNotInDefinitions),
            "SEGMENT_FULL" => Some(Self::SegmentFull),
            "RECORD_UNREADABLE" => Some(Self::RecordUnreadable),
            "GRAPH_BUILDER_NOT_ON_WORKER" => Some(Self::GraphBuilderNotOnWorker),
            "GRAPH_BUILD_REFUSED" => Some(Self::GraphBuildRefused),
            "WAKE_UP_END_NOT_RECORDED" => Some(Self::WakeUpEndNotRecorded),
            "END_HOOK_TARGET_NOT_IN_END_HOOKS" => Some(Self::EndHookTargetNotInEndHooks),
            "NEW_SEGMENT_VERSION_NOT_REGISTERED" => Some(Self::NewSegmentVersionNotRegistered),
            "DURABLE_SUSPEND_SWALLOWED" => Some(Self::DurableSuspendSwallowed),
            "STEP_START_DEPLOYMENT_PROBLEM" => Some(Self::StepStartDeploymentProblem),
            _ => None,
        }
    }

    /// Explicit database `smallint` code (`1..=16`) matching `horsies_workflow_runs.quarantine_reason`.
    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::WorkflowCodeRaised => 1,
            Self::JournalMismatch => 2,
            Self::StepInputChanged => 3,
            Self::WakeUpCrashLimitReached => 4,
            Self::StepNotInDefinitions => 5,
            Self::SegmentFull => 6,
            Self::RecordUnreadable => 7,
            Self::GraphBuilderNotOnWorker => 8,
            Self::WakeUpEndNotRecorded => 9,
            Self::NewSegmentVersionNotRegistered => 10,
            Self::GraphBuildRefused => 11,
            Self::DurableSuspendSwallowed => 12,
            Self::EndHookTargetNotInEndHooks => 13,
            Self::StepStartDeploymentProblem => 14,
            Self::ObservedRunNotInDefinitions => 15,
            Self::SentRunNotInDefinitions => 16,
        }
    }

    /// Decode a database `smallint` code (`1..=16`) into [`QuarantineReason`].
    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::WorkflowCodeRaised),
            2 => Some(Self::JournalMismatch),
            3 => Some(Self::StepInputChanged),
            4 => Some(Self::WakeUpCrashLimitReached),
            5 => Some(Self::StepNotInDefinitions),
            6 => Some(Self::SegmentFull),
            7 => Some(Self::RecordUnreadable),
            8 => Some(Self::GraphBuilderNotOnWorker),
            9 => Some(Self::WakeUpEndNotRecorded),
            10 => Some(Self::NewSegmentVersionNotRegistered),
            11 => Some(Self::GraphBuildRefused),
            12 => Some(Self::DurableSuspendSwallowed),
            13 => Some(Self::EndHookTargetNotInEndHooks),
            14 => Some(Self::StepStartDeploymentProblem),
            15 => Some(Self::ObservedRunNotInDefinitions),
            16 => Some(Self::SentRunNotInDefinitions),
            _ => None,
        }
    }
}

impl_str_code_boilerplate!(QuarantineReason, "QuarantineReason");

// ---------------------------------------------------------------------------
// 6. TransientCode (15 variants)
// ---------------------------------------------------------------------------

/// Causes of a transient infrastructure failure (retry later).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TransientCode {
    DatabaseUnreachable,
    DatabaseConnectionLost,
    DatabasePoolWaitTimedOut,
    DatabaseConnectionLimitReached,
    DatabaseServerResourcesExhausted,
    DatabaseServerOutOfMemory,
    DatabaseTransactionConflict,
    DatabaseTransactionRolledBack,
    DatabaseLockWaitTimedOut,
    DatabaseStatementTimedOut,
    DatabaseServerUnavailable,
    DatabaseStatementCompletionUnknown,
    IdRangeNotOpen,
    KeyMovedDuringCall,
    AppDatabaseUnreachable,
}

impl TransientCode {
    pub const ALL: [Self; 15] = [
        Self::DatabaseUnreachable,
        Self::DatabaseConnectionLost,
        Self::DatabasePoolWaitTimedOut,
        Self::DatabaseConnectionLimitReached,
        Self::DatabaseServerResourcesExhausted,
        Self::DatabaseServerOutOfMemory,
        Self::DatabaseTransactionConflict,
        Self::DatabaseTransactionRolledBack,
        Self::DatabaseLockWaitTimedOut,
        Self::DatabaseStatementTimedOut,
        Self::DatabaseServerUnavailable,
        Self::DatabaseStatementCompletionUnknown,
        Self::IdRangeNotOpen,
        Self::KeyMovedDuringCall,
        Self::AppDatabaseUnreachable,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DatabaseUnreachable => "DATABASE_UNREACHABLE",
            Self::DatabaseConnectionLost => "DATABASE_CONNECTION_LOST",
            Self::DatabasePoolWaitTimedOut => "DATABASE_POOL_WAIT_TIMED_OUT",
            Self::DatabaseConnectionLimitReached => "DATABASE_CONNECTION_LIMIT_REACHED",
            Self::DatabaseServerResourcesExhausted => "DATABASE_SERVER_RESOURCES_EXHAUSTED",
            Self::DatabaseServerOutOfMemory => "DATABASE_SERVER_OUT_OF_MEMORY",
            Self::DatabaseTransactionConflict => "DATABASE_TRANSACTION_CONFLICT",
            Self::DatabaseTransactionRolledBack => "DATABASE_TRANSACTION_ROLLED_BACK",
            Self::DatabaseLockWaitTimedOut => "DATABASE_LOCK_WAIT_TIMED_OUT",
            Self::DatabaseStatementTimedOut => "DATABASE_STATEMENT_TIMED_OUT",
            Self::DatabaseServerUnavailable => "DATABASE_SERVER_UNAVAILABLE",
            Self::DatabaseStatementCompletionUnknown => "DATABASE_STATEMENT_COMPLETION_UNKNOWN",
            Self::IdRangeNotOpen => "ID_RANGE_NOT_OPEN",
            Self::KeyMovedDuringCall => "KEY_MOVED_DURING_CALL",
            Self::AppDatabaseUnreachable => "APP_DATABASE_UNREACHABLE",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "DATABASE_UNREACHABLE" => Some(Self::DatabaseUnreachable),
            "DATABASE_CONNECTION_LOST" => Some(Self::DatabaseConnectionLost),
            "DATABASE_POOL_WAIT_TIMED_OUT" => Some(Self::DatabasePoolWaitTimedOut),
            "DATABASE_CONNECTION_LIMIT_REACHED" => Some(Self::DatabaseConnectionLimitReached),
            "DATABASE_SERVER_RESOURCES_EXHAUSTED" => Some(Self::DatabaseServerResourcesExhausted),
            "DATABASE_SERVER_OUT_OF_MEMORY" => Some(Self::DatabaseServerOutOfMemory),
            "DATABASE_TRANSACTION_CONFLICT" => Some(Self::DatabaseTransactionConflict),
            "DATABASE_TRANSACTION_ROLLED_BACK" => Some(Self::DatabaseTransactionRolledBack),
            "DATABASE_LOCK_WAIT_TIMED_OUT" => Some(Self::DatabaseLockWaitTimedOut),
            "DATABASE_STATEMENT_TIMED_OUT" => Some(Self::DatabaseStatementTimedOut),
            "DATABASE_SERVER_UNAVAILABLE" => Some(Self::DatabaseServerUnavailable),
            "DATABASE_STATEMENT_COMPLETION_UNKNOWN" => {
                Some(Self::DatabaseStatementCompletionUnknown)
            }
            "ID_RANGE_NOT_OPEN" => Some(Self::IdRangeNotOpen),
            "KEY_MOVED_DURING_CALL" => Some(Self::KeyMovedDuringCall),
            "APP_DATABASE_UNREACHABLE" => Some(Self::AppDatabaseUnreachable),
            _ => None,
        }
    }
}

impl_str_code_boilerplate!(TransientCode, "TransientCode");

// ---------------------------------------------------------------------------
// 7. DeployCode (29 variants)
// ---------------------------------------------------------------------------

/// Causes of a deployment failure (retry after deployment change).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DeployCode {
    DatabaseServerDiskFull,
    DatabaseAuthenticationRefused,
    DatabasePermissionDenied,
    DatabaseSchemaObjectMissing,
    DatabaseSchemaNewerThanClient,
    DatabaseSchemaOlderThanClient,
    DatabaseReadOnly,
    DatabaseConfigurationLimitReached,
    DatabaseDropped,
    TaskNotRegistered,
    WorkflowVersionNotRegistered,
    NameNeverRegistered,
    QueueNotRegistered,
    QueueNotServedForTaskMode,
    RetentionClassNotRegistered,
    RunLimitNotRegistered,
    RunLimitOfDefinitionDiffers,
    ScheduleNotRegistered,
    ScheduleTargetNotRegistered,
    ClusterSettingsNotRegistered,
    SendsAndStartsTurnedOff,
    ClientClockSkewTooLarge,
    ValueOverRegisteredLimit,
    BatchTooLarge,
    CallerConnectionOtherDatabase,
    AppDatabaseReadRefused,
    RunValueUnreadable,
    RunErrorCodeUnknown,
    ValueCodecRefused,
}

impl DeployCode {
    pub const ALL: [Self; 29] = [
        Self::DatabaseServerDiskFull,
        Self::DatabaseAuthenticationRefused,
        Self::DatabasePermissionDenied,
        Self::DatabaseSchemaObjectMissing,
        Self::DatabaseSchemaNewerThanClient,
        Self::DatabaseSchemaOlderThanClient,
        Self::DatabaseReadOnly,
        Self::DatabaseConfigurationLimitReached,
        Self::DatabaseDropped,
        Self::TaskNotRegistered,
        Self::WorkflowVersionNotRegistered,
        Self::NameNeverRegistered,
        Self::QueueNotRegistered,
        Self::QueueNotServedForTaskMode,
        Self::RetentionClassNotRegistered,
        Self::RunLimitNotRegistered,
        Self::RunLimitOfDefinitionDiffers,
        Self::ScheduleNotRegistered,
        Self::ScheduleTargetNotRegistered,
        Self::ClusterSettingsNotRegistered,
        Self::SendsAndStartsTurnedOff,
        Self::ClientClockSkewTooLarge,
        Self::ValueOverRegisteredLimit,
        Self::BatchTooLarge,
        Self::CallerConnectionOtherDatabase,
        Self::AppDatabaseReadRefused,
        Self::RunValueUnreadable,
        Self::RunErrorCodeUnknown,
        Self::ValueCodecRefused,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DatabaseServerDiskFull => "DATABASE_SERVER_DISK_FULL",
            Self::DatabaseAuthenticationRefused => "DATABASE_AUTHENTICATION_REFUSED",
            Self::DatabasePermissionDenied => "DATABASE_PERMISSION_DENIED",
            Self::DatabaseSchemaObjectMissing => "DATABASE_SCHEMA_OBJECT_MISSING",
            Self::DatabaseSchemaNewerThanClient => "DATABASE_SCHEMA_NEWER_THAN_CLIENT",
            Self::DatabaseSchemaOlderThanClient => "DATABASE_SCHEMA_OLDER_THAN_CLIENT",
            Self::DatabaseReadOnly => "DATABASE_READ_ONLY",
            Self::DatabaseConfigurationLimitReached => "DATABASE_CONFIGURATION_LIMIT_REACHED",
            Self::DatabaseDropped => "DATABASE_DROPPED",
            Self::TaskNotRegistered => "TASK_NOT_REGISTERED",
            Self::WorkflowVersionNotRegistered => "WORKFLOW_VERSION_NOT_REGISTERED",
            Self::NameNeverRegistered => "NAME_NEVER_REGISTERED",
            Self::QueueNotRegistered => "QUEUE_NOT_REGISTERED",
            Self::QueueNotServedForTaskMode => "QUEUE_NOT_SERVED_FOR_TASK_MODE",
            Self::RetentionClassNotRegistered => "RETENTION_CLASS_NOT_REGISTERED",
            Self::RunLimitNotRegistered => "RUN_LIMIT_NOT_REGISTERED",
            Self::RunLimitOfDefinitionDiffers => "RUN_LIMIT_OF_DEFINITION_DIFFERS",
            Self::ScheduleNotRegistered => "SCHEDULE_NOT_REGISTERED",
            Self::ScheduleTargetNotRegistered => "SCHEDULE_TARGET_NOT_REGISTERED",
            Self::ClusterSettingsNotRegistered => "CLUSTER_SETTINGS_NOT_REGISTERED",
            Self::SendsAndStartsTurnedOff => "SENDS_AND_STARTS_TURNED_OFF",
            Self::ClientClockSkewTooLarge => "CLIENT_CLOCK_SKEW_TOO_LARGE",
            Self::ValueOverRegisteredLimit => "VALUE_OVER_REGISTERED_LIMIT",
            Self::BatchTooLarge => "BATCH_TOO_LARGE",
            Self::CallerConnectionOtherDatabase => "CALLER_CONNECTION_OTHER_DATABASE",
            Self::AppDatabaseReadRefused => "APP_DATABASE_READ_REFUSED",
            Self::RunValueUnreadable => "RUN_VALUE_UNREADABLE",
            Self::RunErrorCodeUnknown => "RUN_ERROR_CODE_UNKNOWN",
            Self::ValueCodecRefused => "VALUE_CODEC_REFUSED",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "DATABASE_SERVER_DISK_FULL" => Some(Self::DatabaseServerDiskFull),
            "DATABASE_AUTHENTICATION_REFUSED" => Some(Self::DatabaseAuthenticationRefused),
            "DATABASE_PERMISSION_DENIED" => Some(Self::DatabasePermissionDenied),
            "DATABASE_SCHEMA_OBJECT_MISSING" => Some(Self::DatabaseSchemaObjectMissing),
            "DATABASE_SCHEMA_NEWER_THAN_CLIENT" => Some(Self::DatabaseSchemaNewerThanClient),
            "DATABASE_SCHEMA_OLDER_THAN_CLIENT" => Some(Self::DatabaseSchemaOlderThanClient),
            "DATABASE_READ_ONLY" => Some(Self::DatabaseReadOnly),
            "DATABASE_CONFIGURATION_LIMIT_REACHED" => Some(Self::DatabaseConfigurationLimitReached),
            "DATABASE_DROPPED" => Some(Self::DatabaseDropped),
            "TASK_NOT_REGISTERED" => Some(Self::TaskNotRegistered),
            "WORKFLOW_VERSION_NOT_REGISTERED" => Some(Self::WorkflowVersionNotRegistered),
            "NAME_NEVER_REGISTERED" => Some(Self::NameNeverRegistered),
            "QUEUE_NOT_REGISTERED" => Some(Self::QueueNotRegistered),
            "QUEUE_NOT_SERVED_FOR_TASK_MODE" => Some(Self::QueueNotServedForTaskMode),
            "RETENTION_CLASS_NOT_REGISTERED" => Some(Self::RetentionClassNotRegistered),
            "RUN_LIMIT_NOT_REGISTERED" => Some(Self::RunLimitNotRegistered),
            "RUN_LIMIT_OF_DEFINITION_DIFFERS" => Some(Self::RunLimitOfDefinitionDiffers),
            "SCHEDULE_NOT_REGISTERED" => Some(Self::ScheduleNotRegistered),
            "SCHEDULE_TARGET_NOT_REGISTERED" => Some(Self::ScheduleTargetNotRegistered),
            "CLUSTER_SETTINGS_NOT_REGISTERED" => Some(Self::ClusterSettingsNotRegistered),
            "SENDS_AND_STARTS_TURNED_OFF" => Some(Self::SendsAndStartsTurnedOff),
            "CLIENT_CLOCK_SKEW_TOO_LARGE" => Some(Self::ClientClockSkewTooLarge),
            "VALUE_OVER_REGISTERED_LIMIT" => Some(Self::ValueOverRegisteredLimit),
            "BATCH_TOO_LARGE" => Some(Self::BatchTooLarge),
            "CALLER_CONNECTION_OTHER_DATABASE" => Some(Self::CallerConnectionOtherDatabase),
            "APP_DATABASE_READ_REFUSED" => Some(Self::AppDatabaseReadRefused),
            "RUN_VALUE_UNREADABLE" => Some(Self::RunValueUnreadable),
            "RUN_ERROR_CODE_UNKNOWN" => Some(Self::RunErrorCodeUnknown),
            "VALUE_CODEC_REFUSED" => Some(Self::ValueCodecRefused),
            _ => None,
        }
    }
}

impl_str_code_boilerplate!(DeployCode, "DeployCode");

// ---------------------------------------------------------------------------
// 8. InvalidCallCode (33 variants)
// ---------------------------------------------------------------------------

/// Causes of an invalid call rejected at the client boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum InvalidCallCode {
    InputRefused,
    PayloadRefused,
    ValueTooLarge,
    DeadlineNotAfterDueTime,
    DueTimeOverMaximum,
    CountOutOfRange,
    TextSizeOutOfRange,
    DurationOutOfRange,
    ByteSizeOutOfRange,
    TimeZoneMissing,
    NameInvalid,
    TextFormMalformed,
    TextOfAnotherKind,
    TextFromNewerFormat,
    TextOfAnotherDefinition,
    SignalNotDeclared,
    PublishedValueNotDeclared,
    CallerTransactionNotOpen,
    NotAFireTimeOfPattern,
    WorkerConfigMissing,
    TestDatabaseIsProduction,
    DurationOverMaximum,
    TimeZonePresent,
    TextOfAnotherList,
    StepOfAnotherDefinition,
    NodeIdOnDurableFunctionRun,
    NoNodeNamed,
    GraphBuildRefused,
    AppDatabaseNotInConfig,
    CursorOfAnotherList,
    KeyRepeatedInBatch,
    BatchItemOfAnotherDefinition,
    CallOfAnotherDatabase,
}

impl InvalidCallCode {
    pub const ALL: [Self; 33] = [
        Self::InputRefused,
        Self::PayloadRefused,
        Self::ValueTooLarge,
        Self::DeadlineNotAfterDueTime,
        Self::DueTimeOverMaximum,
        Self::CountOutOfRange,
        Self::TextSizeOutOfRange,
        Self::DurationOutOfRange,
        Self::ByteSizeOutOfRange,
        Self::TimeZoneMissing,
        Self::NameInvalid,
        Self::TextFormMalformed,
        Self::TextOfAnotherKind,
        Self::TextFromNewerFormat,
        Self::TextOfAnotherDefinition,
        Self::SignalNotDeclared,
        Self::PublishedValueNotDeclared,
        Self::CallerTransactionNotOpen,
        Self::NotAFireTimeOfPattern,
        Self::WorkerConfigMissing,
        Self::TestDatabaseIsProduction,
        Self::DurationOverMaximum,
        Self::TimeZonePresent,
        Self::TextOfAnotherList,
        Self::StepOfAnotherDefinition,
        Self::NodeIdOnDurableFunctionRun,
        Self::NoNodeNamed,
        Self::GraphBuildRefused,
        Self::AppDatabaseNotInConfig,
        Self::CursorOfAnotherList,
        Self::KeyRepeatedInBatch,
        Self::BatchItemOfAnotherDefinition,
        Self::CallOfAnotherDatabase,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InputRefused => "INPUT_REFUSED",
            Self::PayloadRefused => "PAYLOAD_REFUSED",
            Self::ValueTooLarge => "VALUE_TOO_LARGE",
            Self::DeadlineNotAfterDueTime => "DEADLINE_NOT_AFTER_DUE_TIME",
            Self::DueTimeOverMaximum => "DUE_TIME_OVER_MAXIMUM",
            Self::CountOutOfRange => "COUNT_OUT_OF_RANGE",
            Self::TextSizeOutOfRange => "TEXT_SIZE_OUT_OF_RANGE",
            Self::DurationOutOfRange => "DURATION_OUT_OF_RANGE",
            Self::ByteSizeOutOfRange => "BYTE_SIZE_OUT_OF_RANGE",
            Self::TimeZoneMissing => "TIME_ZONE_MISSING",
            Self::NameInvalid => "NAME_INVALID",
            Self::TextFormMalformed => "TEXT_FORM_MALFORMED",
            Self::TextOfAnotherKind => "TEXT_OF_ANOTHER_KIND",
            Self::TextFromNewerFormat => "TEXT_FROM_NEWER_FORMAT",
            Self::TextOfAnotherDefinition => "TEXT_OF_ANOTHER_DEFINITION",
            Self::SignalNotDeclared => "SIGNAL_NOT_DECLARED",
            Self::PublishedValueNotDeclared => "PUBLISHED_VALUE_NOT_DECLARED",
            Self::CallerTransactionNotOpen => "CALLER_TRANSACTION_NOT_OPEN",
            Self::NotAFireTimeOfPattern => "NOT_A_FIRE_TIME_OF_PATTERN",
            Self::WorkerConfigMissing => "WORKER_CONFIG_MISSING",
            Self::TestDatabaseIsProduction => "TEST_DATABASE_IS_PRODUCTION",
            Self::DurationOverMaximum => "DURATION_OVER_MAXIMUM",
            Self::TimeZonePresent => "TIME_ZONE_PRESENT",
            Self::TextOfAnotherList => "TEXT_OF_ANOTHER_LIST",
            Self::StepOfAnotherDefinition => "STEP_OF_ANOTHER_DEFINITION",
            Self::NodeIdOnDurableFunctionRun => "NODE_ID_ON_DURABLE_FUNCTION_RUN",
            Self::NoNodeNamed => "NO_NODE_NAMED",
            Self::GraphBuildRefused => "GRAPH_BUILD_REFUSED",
            Self::AppDatabaseNotInConfig => "APP_DATABASE_NOT_IN_CONFIG",
            Self::CursorOfAnotherList => "CURSOR_OF_ANOTHER_LIST",
            Self::KeyRepeatedInBatch => "KEY_REPEATED_IN_BATCH",
            Self::BatchItemOfAnotherDefinition => "BATCH_ITEM_OF_ANOTHER_DEFINITION",
            Self::CallOfAnotherDatabase => "CALL_OF_ANOTHER_DATABASE",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "INPUT_REFUSED" => Some(Self::InputRefused),
            "PAYLOAD_REFUSED" => Some(Self::PayloadRefused),
            "VALUE_TOO_LARGE" => Some(Self::ValueTooLarge),
            "DEADLINE_NOT_AFTER_DUE_TIME" => Some(Self::DeadlineNotAfterDueTime),
            "DUE_TIME_OVER_MAXIMUM" => Some(Self::DueTimeOverMaximum),
            "COUNT_OUT_OF_RANGE" => Some(Self::CountOutOfRange),
            "TEXT_SIZE_OUT_OF_RANGE" => Some(Self::TextSizeOutOfRange),
            "DURATION_OUT_OF_RANGE" => Some(Self::DurationOutOfRange),
            "BYTE_SIZE_OUT_OF_RANGE" => Some(Self::ByteSizeOutOfRange),
            "TIME_ZONE_MISSING" => Some(Self::TimeZoneMissing),
            "NAME_INVALID" => Some(Self::NameInvalid),
            "TEXT_FORM_MALFORMED" => Some(Self::TextFormMalformed),
            "TEXT_OF_ANOTHER_KIND" => Some(Self::TextOfAnotherKind),
            "TEXT_FROM_NEWER_FORMAT" => Some(Self::TextFromNewerFormat),
            "TEXT_OF_ANOTHER_DEFINITION" => Some(Self::TextOfAnotherDefinition),
            "SIGNAL_NOT_DECLARED" => Some(Self::SignalNotDeclared),
            "PUBLISHED_VALUE_NOT_DECLARED" => Some(Self::PublishedValueNotDeclared),
            "CALLER_TRANSACTION_NOT_OPEN" => Some(Self::CallerTransactionNotOpen),
            "NOT_A_FIRE_TIME_OF_PATTERN" => Some(Self::NotAFireTimeOfPattern),
            "WORKER_CONFIG_MISSING" => Some(Self::WorkerConfigMissing),
            "TEST_DATABASE_IS_PRODUCTION" => Some(Self::TestDatabaseIsProduction),
            "DURATION_OVER_MAXIMUM" => Some(Self::DurationOverMaximum),
            "TIME_ZONE_PRESENT" => Some(Self::TimeZonePresent),
            "TEXT_OF_ANOTHER_LIST" => Some(Self::TextOfAnotherList),
            "STEP_OF_ANOTHER_DEFINITION" => Some(Self::StepOfAnotherDefinition),
            "NODE_ID_ON_DURABLE_FUNCTION_RUN" => Some(Self::NodeIdOnDurableFunctionRun),
            "NO_NODE_NAMED" => Some(Self::NoNodeNamed),
            "GRAPH_BUILD_REFUSED" => Some(Self::GraphBuildRefused),
            "APP_DATABASE_NOT_IN_CONFIG" => Some(Self::AppDatabaseNotInConfig),
            "CURSOR_OF_ANOTHER_LIST" => Some(Self::CursorOfAnotherList),
            "KEY_REPEATED_IN_BATCH" => Some(Self::KeyRepeatedInBatch),
            "BATCH_ITEM_OF_ANOTHER_DEFINITION" => Some(Self::BatchItemOfAnotherDefinition),
            "CALL_OF_ANOTHER_DATABASE" => Some(Self::CallOfAnotherDatabase),
            _ => None,
        }
    }
}

impl_str_code_boilerplate!(InvalidCallCode, "InvalidCallCode");

// ---------------------------------------------------------------------------
// 9. RetryCondition (9 variants)
// ---------------------------------------------------------------------------

/// When the same call can succeed after a refusal, and what action to take.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RetryCondition {
    AfterCallChange,
    Never,
    AfterDeploymentChange,
    Later,
    AfterTargetStateChange,
    OnlyAsRepeat,
    SameCallAgain,
    ReconcileByIds,
    AfterCallerTransactionRestart,
}

impl RetryCondition {
    pub const ALL: [Self; 9] = [
        Self::AfterCallChange,
        Self::Never,
        Self::AfterDeploymentChange,
        Self::Later,
        Self::AfterTargetStateChange,
        Self::OnlyAsRepeat,
        Self::SameCallAgain,
        Self::ReconcileByIds,
        Self::AfterCallerTransactionRestart,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AfterCallChange => "AFTER_CALL_CHANGE",
            Self::Never => "NEVER",
            Self::AfterDeploymentChange => "AFTER_DEPLOYMENT_CHANGE",
            Self::Later => "LATER",
            Self::AfterTargetStateChange => "AFTER_TARGET_STATE_CHANGE",
            Self::OnlyAsRepeat => "ONLY_AS_REPEAT",
            Self::SameCallAgain => "SAME_CALL_AGAIN",
            Self::ReconcileByIds => "RECONCILE_BY_IDS",
            Self::AfterCallerTransactionRestart => "AFTER_CALLER_TRANSACTION_RESTART",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "AFTER_CALL_CHANGE" => Some(Self::AfterCallChange),
            "NEVER" => Some(Self::Never),
            "AFTER_DEPLOYMENT_CHANGE" => Some(Self::AfterDeploymentChange),
            "LATER" => Some(Self::Later),
            "AFTER_TARGET_STATE_CHANGE" => Some(Self::AfterTargetStateChange),
            "ONLY_AS_REPEAT" => Some(Self::OnlyAsRepeat),
            "SAME_CALL_AGAIN" => Some(Self::SameCallAgain),
            "RECONCILE_BY_IDS" => Some(Self::ReconcileByIds),
            "AFTER_CALLER_TRANSACTION_RESTART" => Some(Self::AfterCallerTransactionRestart),
            _ => None,
        }
    }
}

impl_str_code_boilerplate!(RetryCondition, "RetryCondition");

// ---------------------------------------------------------------------------
// 10. RunEndKind (4 variants, DB smallint 1..=4)
// ---------------------------------------------------------------------------

/// How a run ended (`horsies_task_run_ends.outcome`, `horsies_idempotency_keys.end_kind`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RunEndKind {
    Completed,
    Failed,
    Cancelled,
    DeadlinePassed,
}

impl RunEndKind {
    pub const ALL: [Self; 4] = [
        Self::Completed,
        Self::Failed,
        Self::Cancelled,
        Self::DeadlinePassed,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "COMPLETED",
            Self::Failed => "FAILED",
            Self::Cancelled => "CANCELLED",
            Self::DeadlinePassed => "DEADLINE_PASSED",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "COMPLETED" => Some(Self::Completed),
            "FAILED" => Some(Self::Failed),
            "CANCELLED" => Some(Self::Cancelled),
            "DEADLINE_PASSED" => Some(Self::DeadlinePassed),
            _ => None,
        }
    }

    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::Completed => 1,
            Self::Failed => 2,
            Self::Cancelled => 3,
            Self::DeadlinePassed => 4,
        }
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::Completed),
            2 => Some(Self::Failed),
            3 => Some(Self::Cancelled),
            4 => Some(Self::DeadlinePassed),
            _ => None,
        }
    }
}

impl_str_code_boilerplate!(RunEndKind, "RunEndKind");

// ---------------------------------------------------------------------------
// 11. TaskRunStateCode (6 variants)
// ---------------------------------------------------------------------------

/// Public lifecycle state of a task run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TaskRunStateCode {
    Waiting,
    WaitsForWorkflowRun,
    Claimed,
    Running,
    Cancelling,
    Ended,
}

impl TaskRunStateCode {
    pub const ALL: [Self; 6] = [
        Self::Waiting,
        Self::WaitsForWorkflowRun,
        Self::Claimed,
        Self::Running,
        Self::Cancelling,
        Self::Ended,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Waiting => "WAITING",
            Self::WaitsForWorkflowRun => "WAITS_FOR_WORKFLOW_RUN",
            Self::Claimed => "CLAIMED",
            Self::Running => "RUNNING",
            Self::Cancelling => "CANCELLING",
            Self::Ended => "ENDED",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "WAITING" => Some(Self::Waiting),
            "WAITS_FOR_WORKFLOW_RUN" => Some(Self::WaitsForWorkflowRun),
            "CLAIMED" => Some(Self::Claimed),
            "RUNNING" => Some(Self::Running),
            "CANCELLING" => Some(Self::Cancelling),
            "ENDED" => Some(Self::Ended),
            _ => None,
        }
    }

    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Ended)
    }
}

impl_str_code_boilerplate!(TaskRunStateCode, "TaskRunStateCode");

// ---------------------------------------------------------------------------
// 12. LimitPlace (4 variants)
// ---------------------------------------------------------------------------

/// Where a limited run stands with its run limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum LimitPlace {
    NoRunLimit,
    HoldsPlace,
    WaitsForPlace,
    ArrivesWhenDue,
}

impl LimitPlace {
    pub const ALL: [Self; 4] = [
        Self::NoRunLimit,
        Self::HoldsPlace,
        Self::WaitsForPlace,
        Self::ArrivesWhenDue,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NoRunLimit => "NO_RUN_LIMIT",
            Self::HoldsPlace => "HOLDS_PLACE",
            Self::WaitsForPlace => "WAITS_FOR_PLACE",
            Self::ArrivesWhenDue => "ARRIVES_WHEN_DUE",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "NO_RUN_LIMIT" => Some(Self::NoRunLimit),
            "HOLDS_PLACE" => Some(Self::HoldsPlace),
            "WAITS_FOR_PLACE" => Some(Self::WaitsForPlace),
            "ARRIVES_WHEN_DUE" => Some(Self::ArrivesWhenDue),
            _ => None,
        }
    }
}

impl_str_code_boilerplate!(LimitPlace, "LimitPlace");

// ---------------------------------------------------------------------------
// 13. AttemptEndedBy (8 variants, DB smallint 1..=8)
// ---------------------------------------------------------------------------

/// Which writer/path ended a task run (`horsies_task_run_ends.ended_by`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AttemptEndedBy {
    Worker,
    Recovery,
    TaskRunCancel,
    WorkflowRunEnding,
    DeadlineExpiry,
    StoppedByWorkflowCode,
    TaskRunCancelByRun,
    RefusedByRunLimit,
}

impl AttemptEndedBy {
    pub const ALL: [Self; 8] = [
        Self::Worker,
        Self::Recovery,
        Self::TaskRunCancel,
        Self::WorkflowRunEnding,
        Self::DeadlineExpiry,
        Self::StoppedByWorkflowCode,
        Self::TaskRunCancelByRun,
        Self::RefusedByRunLimit,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Worker => "WORKER",
            Self::Recovery => "RECOVERY",
            Self::TaskRunCancel => "TASK_RUN_CANCEL",
            Self::WorkflowRunEnding => "WORKFLOW_RUN_ENDING",
            Self::DeadlineExpiry => "DEADLINE_EXPIRY",
            Self::StoppedByWorkflowCode => "STOPPED_BY_WORKFLOW_CODE",
            Self::TaskRunCancelByRun => "TASK_RUN_CANCEL_BY_RUN",
            Self::RefusedByRunLimit => "REFUSED_BY_RUN_LIMIT",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "WORKER" => Some(Self::Worker),
            "RECOVERY" => Some(Self::Recovery),
            "TASK_RUN_CANCEL" => Some(Self::TaskRunCancel),
            "WORKFLOW_RUN_ENDING" => Some(Self::WorkflowRunEnding),
            "DEADLINE_EXPIRY" => Some(Self::DeadlineExpiry),
            "STOPPED_BY_WORKFLOW_CODE" => Some(Self::StoppedByWorkflowCode),
            "TASK_RUN_CANCEL_BY_RUN" => Some(Self::TaskRunCancelByRun),
            "REFUSED_BY_RUN_LIMIT" => Some(Self::RefusedByRunLimit),
            _ => None,
        }
    }

    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::Worker => 1,
            Self::Recovery => 2,
            Self::TaskRunCancel => 3,
            Self::WorkflowRunEnding => 4,
            Self::DeadlineExpiry => 5,
            Self::StoppedByWorkflowCode => 6,
            Self::TaskRunCancelByRun => 7,
            Self::RefusedByRunLimit => 8,
        }
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::Worker),
            2 => Some(Self::Recovery),
            3 => Some(Self::TaskRunCancel),
            4 => Some(Self::WorkflowRunEnding),
            5 => Some(Self::DeadlineExpiry),
            6 => Some(Self::StoppedByWorkflowCode),
            7 => Some(Self::TaskRunCancelByRun),
            8 => Some(Self::RefusedByRunLimit),
            _ => None,
        }
    }

    /// Whether this code is a valid `stop_cause` for a state-5 stop-requested entry.
    pub const fn is_stop_cause(self) -> bool {
        matches!(
            self,
            Self::TaskRunCancel
                | Self::WorkflowRunEnding
                | Self::StoppedByWorkflowCode
                | Self::TaskRunCancelByRun
        )
    }

    /// Whether this code forces `RunEndKind::Cancelled` on terminal writes.
    pub const fn forces_cancelled(self) -> bool {
        matches!(
            self,
            Self::TaskRunCancel
                | Self::WorkflowRunEnding
                | Self::StoppedByWorkflowCode
                | Self::TaskRunCancelByRun
                | Self::RefusedByRunLimit
        )
    }
}

impl_str_code_boilerplate!(AttemptEndedBy, "AttemptEndedBy");

// ---------------------------------------------------------------------------
// 14. SeatEndCode (25 variants, DB smallint 1..=25)
// ---------------------------------------------------------------------------

/// How a seat occupant (attempt or wake-up) ended on its seat (`ended_how`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SeatEndCode {
    Suspended,
    ReArmed,
    Yielded,
    WorkflowRunEnded,
    QuarantinedWorkflowRun,
    NewSegment,
    WorkerShutdownDrainBound,
    CrashedAloneInFreshChildProcess,
    TimeLimitAloneInOwnCode,
    WorkerLost,
    LostWithSharedChildProcess,
    KilledAsNeighbourOfBlockedLoop,
    BlockedSharedEventLoop,
    StuckChildKilled,
    EndNotRecorded,
    LostInReusedChildProcess,
    TimeLimitOnSharedSeat,
    TimeLimitInDatabaseCall,
    BodyEnded,
    StoppedAtStopRequest,
    KilledAsNeighbourOfStuckOccupant,
    InlineStepStoppedByWakeUpTimeLimit,
    StoredInputUnreadable,
    SeatOccupantLeaseExpired,
    SeatDefect,
}

impl SeatEndCode {
    pub const ALL: [Self; 25] = [
        Self::Suspended,
        Self::ReArmed,
        Self::Yielded,
        Self::WorkflowRunEnded,
        Self::QuarantinedWorkflowRun,
        Self::NewSegment,
        Self::WorkerShutdownDrainBound,
        Self::CrashedAloneInFreshChildProcess,
        Self::TimeLimitAloneInOwnCode,
        Self::WorkerLost,
        Self::LostWithSharedChildProcess,
        Self::KilledAsNeighbourOfBlockedLoop,
        Self::BlockedSharedEventLoop,
        Self::StuckChildKilled,
        Self::EndNotRecorded,
        Self::LostInReusedChildProcess,
        Self::TimeLimitOnSharedSeat,
        Self::TimeLimitInDatabaseCall,
        Self::BodyEnded,
        Self::StoppedAtStopRequest,
        Self::KilledAsNeighbourOfStuckOccupant,
        Self::InlineStepStoppedByWakeUpTimeLimit,
        Self::StoredInputUnreadable,
        Self::SeatOccupantLeaseExpired,
        Self::SeatDefect,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Suspended => "SUSPENDED",
            Self::ReArmed => "RE_ARMED",
            Self::Yielded => "YIELDED",
            Self::WorkflowRunEnded => "WORKFLOW_RUN_ENDED",
            Self::QuarantinedWorkflowRun => "QUARANTINED_WORKFLOW_RUN",
            Self::NewSegment => "NEW_SEGMENT",
            Self::WorkerShutdownDrainBound => "WORKER_SHUTDOWN_DRAIN_BOUND",
            Self::CrashedAloneInFreshChildProcess => "CRASHED_ALONE_IN_FRESH_CHILD_PROCESS",
            Self::TimeLimitAloneInOwnCode => "TIME_LIMIT_ALONE_IN_OWN_CODE",
            Self::WorkerLost => "WORKER_LOST",
            Self::LostWithSharedChildProcess => "LOST_WITH_SHARED_CHILD_PROCESS",
            Self::KilledAsNeighbourOfBlockedLoop => "KILLED_AS_NEIGHBOUR_OF_BLOCKED_LOOP",
            Self::BlockedSharedEventLoop => "BLOCKED_SHARED_EVENT_LOOP",
            Self::StuckChildKilled => "STUCK_CHILD_KILLED",
            Self::EndNotRecorded => "END_NOT_RECORDED",
            Self::LostInReusedChildProcess => "LOST_IN_REUSED_CHILD_PROCESS",
            Self::TimeLimitOnSharedSeat => "TIME_LIMIT_ON_SHARED_SEAT",
            Self::TimeLimitInDatabaseCall => "TIME_LIMIT_IN_DATABASE_CALL",
            Self::BodyEnded => "BODY_ENDED",
            Self::StoppedAtStopRequest => "STOPPED_AT_STOP_REQUEST",
            Self::KilledAsNeighbourOfStuckOccupant => "KILLED_AS_NEIGHBOUR_OF_STUCK_OCCUPANT",
            Self::InlineStepStoppedByWakeUpTimeLimit => "INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT",
            Self::StoredInputUnreadable => "STORED_INPUT_UNREADABLE",
            Self::SeatOccupantLeaseExpired => "SEAT_OCCUPANT_LEASE_EXPIRED",
            Self::SeatDefect => "SEAT_DEFECT",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "SUSPENDED" => Some(Self::Suspended),
            "RE_ARMED" => Some(Self::ReArmed),
            "YIELDED" => Some(Self::Yielded),
            "WORKFLOW_RUN_ENDED" => Some(Self::WorkflowRunEnded),
            "QUARANTINED_WORKFLOW_RUN" => Some(Self::QuarantinedWorkflowRun),
            "NEW_SEGMENT" => Some(Self::NewSegment),
            "WORKER_SHUTDOWN_DRAIN_BOUND" => Some(Self::WorkerShutdownDrainBound),
            "CRASHED_ALONE_IN_FRESH_CHILD_PROCESS" => Some(Self::CrashedAloneInFreshChildProcess),
            "TIME_LIMIT_ALONE_IN_OWN_CODE" => Some(Self::TimeLimitAloneInOwnCode),
            "WORKER_LOST" => Some(Self::WorkerLost),
            "LOST_WITH_SHARED_CHILD_PROCESS" => Some(Self::LostWithSharedChildProcess),
            "KILLED_AS_NEIGHBOUR_OF_BLOCKED_LOOP" => Some(Self::KilledAsNeighbourOfBlockedLoop),
            "BLOCKED_SHARED_EVENT_LOOP" => Some(Self::BlockedSharedEventLoop),
            "STUCK_CHILD_KILLED" => Some(Self::StuckChildKilled),
            "END_NOT_RECORDED" => Some(Self::EndNotRecorded),
            "LOST_IN_REUSED_CHILD_PROCESS" => Some(Self::LostInReusedChildProcess),
            "TIME_LIMIT_ON_SHARED_SEAT" => Some(Self::TimeLimitOnSharedSeat),
            "TIME_LIMIT_IN_DATABASE_CALL" => Some(Self::TimeLimitInDatabaseCall),
            "BODY_ENDED" => Some(Self::BodyEnded),
            "STOPPED_AT_STOP_REQUEST" => Some(Self::StoppedAtStopRequest),
            "KILLED_AS_NEIGHBOUR_OF_STUCK_OCCUPANT" => Some(Self::KilledAsNeighbourOfStuckOccupant),
            "INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT" => {
                Some(Self::InlineStepStoppedByWakeUpTimeLimit)
            }
            "STORED_INPUT_UNREADABLE" => Some(Self::StoredInputUnreadable),
            "SEAT_OCCUPANT_LEASE_EXPIRED" => Some(Self::SeatOccupantLeaseExpired),
            "SEAT_DEFECT" => Some(Self::SeatDefect),
            _ => None,
        }
    }

    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::Suspended => 1,
            Self::ReArmed => 2,
            Self::Yielded => 3,
            Self::WorkflowRunEnded => 4,
            Self::QuarantinedWorkflowRun => 5,
            Self::NewSegment => 6,
            Self::WorkerShutdownDrainBound => 7,
            Self::CrashedAloneInFreshChildProcess => 8,
            Self::TimeLimitAloneInOwnCode => 9,
            Self::WorkerLost => 10,
            Self::LostWithSharedChildProcess => 11,
            Self::KilledAsNeighbourOfBlockedLoop => 12,
            Self::BlockedSharedEventLoop => 13,
            Self::StuckChildKilled => 14,
            Self::EndNotRecorded => 15,
            Self::LostInReusedChildProcess => 16,
            Self::TimeLimitOnSharedSeat => 17,
            Self::TimeLimitInDatabaseCall => 18,
            Self::BodyEnded => 19,
            Self::StoppedAtStopRequest => 20,
            Self::KilledAsNeighbourOfStuckOccupant => 21,
            Self::InlineStepStoppedByWakeUpTimeLimit => 22,
            Self::StoredInputUnreadable => 23,
            Self::SeatOccupantLeaseExpired => 24,
            Self::SeatDefect => 25,
        }
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::Suspended),
            2 => Some(Self::ReArmed),
            3 => Some(Self::Yielded),
            4 => Some(Self::WorkflowRunEnded),
            5 => Some(Self::QuarantinedWorkflowRun),
            6 => Some(Self::NewSegment),
            7 => Some(Self::WorkerShutdownDrainBound),
            8 => Some(Self::CrashedAloneInFreshChildProcess),
            9 => Some(Self::TimeLimitAloneInOwnCode),
            10 => Some(Self::WorkerLost),
            11 => Some(Self::LostWithSharedChildProcess),
            12 => Some(Self::KilledAsNeighbourOfBlockedLoop),
            13 => Some(Self::BlockedSharedEventLoop),
            14 => Some(Self::StuckChildKilled),
            15 => Some(Self::EndNotRecorded),
            16 => Some(Self::LostInReusedChildProcess),
            17 => Some(Self::TimeLimitOnSharedSeat),
            18 => Some(Self::TimeLimitInDatabaseCall),
            19 => Some(Self::BodyEnded),
            20 => Some(Self::StoppedAtStopRequest),
            21 => Some(Self::KilledAsNeighbourOfStuckOccupant),
            22 => Some(Self::InlineStepStoppedByWakeUpTimeLimit),
            23 => Some(Self::StoredInputUnreadable),
            24 => Some(Self::SeatOccupantLeaseExpired),
            25 => Some(Self::SeatDefect),
            _ => None,
        }
    }

    /// Valid for `horsies_task_run_ends.ended_how` (codes 7..=14, 16, 19..=25).
    pub const fn is_attempt_code(self) -> bool {
        matches!(
            self,
            Self::WorkerShutdownDrainBound
                | Self::CrashedAloneInFreshChildProcess
                | Self::TimeLimitAloneInOwnCode
                | Self::WorkerLost
                | Self::LostWithSharedChildProcess
                | Self::KilledAsNeighbourOfBlockedLoop
                | Self::BlockedSharedEventLoop
                | Self::StuckChildKilled
                | Self::LostInReusedChildProcess
                | Self::BodyEnded
                | Self::StoppedAtStopRequest
                | Self::KilledAsNeighbourOfStuckOccupant
                | Self::InlineStepStoppedByWakeUpTimeLimit
                | Self::StoredInputUnreadable
                | Self::SeatOccupantLeaseExpired
                | Self::SeatDefect
        )
    }

    /// Valid for `horsies_task_run_superseded_attempts.ended_how` (attempt codes
    /// excluding 20 `StoppedAtStopRequest` and 23 `StoredInputUnreadable`).
    pub const fn is_superseded_attempt_code(self) -> bool {
        self.is_attempt_code()
            && !matches!(
                self,
                Self::StoppedAtStopRequest | Self::StoredInputUnreadable
            )
    }

    /// Valid for `horsies_workflow_run_wake_ups.ended_how` (codes 1..=18, 21, 24, 25).
    pub const fn is_wake_up_code(self) -> bool {
        matches!(
            self,
            Self::Suspended
                | Self::ReArmed
                | Self::Yielded
                | Self::WorkflowRunEnded
                | Self::QuarantinedWorkflowRun
                | Self::NewSegment
                | Self::WorkerShutdownDrainBound
                | Self::CrashedAloneInFreshChildProcess
                | Self::TimeLimitAloneInOwnCode
                | Self::WorkerLost
                | Self::LostWithSharedChildProcess
                | Self::KilledAsNeighbourOfBlockedLoop
                | Self::BlockedSharedEventLoop
                | Self::StuckChildKilled
                | Self::EndNotRecorded
                | Self::LostInReusedChildProcess
                | Self::TimeLimitOnSharedSeat
                | Self::TimeLimitInDatabaseCall
                | Self::KilledAsNeighbourOfStuckOccupant
                | Self::SeatOccupantLeaseExpired
                | Self::SeatDefect
        )
    }

    /// Whether this seat end counts as a blamed culprit verdict (codes 8, 9, 13, 14
    /// on wake-ups; see [`Self::is_blamed_attempt`] for attempts).
    pub const fn is_blamed(self) -> bool {
        matches!(
            self,
            Self::CrashedAloneInFreshChildProcess
                | Self::TimeLimitAloneInOwnCode
                | Self::BlockedSharedEventLoop
                | Self::StuckChildKilled
        )
    }

    /// Whether an attempt ending with this code is blamed as the culprit and
    /// routed to `ISOLATED` for the rest of its task run (codes 8, 13, 14).
    pub const fn is_blamed_attempt(self) -> bool {
        matches!(
            self,
            Self::CrashedAloneInFreshChildProcess
                | Self::BlockedSharedEventLoop
                | Self::StuckChildKilled
        )
    }

    /// Whether database CHECK constraints require `exit_kind IS NOT NULL`.
    pub const fn requires_exit_facts(self) -> bool {
        matches!(
            self,
            Self::WorkerShutdownDrainBound
                | Self::CrashedAloneInFreshChildProcess
                | Self::LostWithSharedChildProcess
                | Self::KilledAsNeighbourOfBlockedLoop
                | Self::BlockedSharedEventLoop
                | Self::StuckChildKilled
                | Self::LostInReusedChildProcess
                | Self::KilledAsNeighbourOfStuckOccupant
                | Self::SeatOccupantLeaseExpired
                | Self::SeatDefect
        )
    }

    /// Whether database CHECK constraints allow `exit_kind IS NOT NULL`.
    pub const fn allows_exit_facts(self) -> bool {
        self.requires_exit_facts() || matches!(self, Self::StoppedAtStopRequest)
    }

    /// Built-in failure code written by the engine for this attempt seat end,
    /// when applicable.
    pub const fn attempt_built_in_code(self) -> Option<BuiltInCode> {
        match self {
            Self::WorkerShutdownDrainBound => Some(BuiltInCode::AttemptLostAtWorkerShutdown),
            Self::CrashedAloneInFreshChildProcess => {
                Some(BuiltInCode::AttemptCrashedItsChildProcess)
            }
            Self::TimeLimitAloneInOwnCode => Some(BuiltInCode::TaskTimeout),
            Self::WorkerLost => Some(BuiltInCode::AttemptLostWithWorker),
            Self::LostWithSharedChildProcess => {
                Some(BuiltInCode::AttemptLostWithSharedChildProcess)
            }
            Self::KilledAsNeighbourOfBlockedLoop => Some(BuiltInCode::NeighbourBlockedLoop),
            Self::BlockedSharedEventLoop => Some(BuiltInCode::TaskBlockedEventLoop),
            Self::StuckChildKilled => Some(BuiltInCode::TaskStuck),
            Self::LostInReusedChildProcess => {
                Some(BuiltInCode::AttemptLostWhenReusedChildProcessDied)
            }
            Self::KilledAsNeighbourOfStuckOccupant => Some(BuiltInCode::NeighbourStuck),
            Self::InlineStepStoppedByWakeUpTimeLimit => {
                Some(BuiltInCode::InlineStepStoppedByWakeUpTimeLimit)
            }
            Self::StoredInputUnreadable => Some(BuiltInCode::StoredInputUnreadable),
            Self::SeatOccupantLeaseExpired => Some(BuiltInCode::AttemptLostSeatLeaseExpired),
            Self::SeatDefect => Some(BuiltInCode::AttemptLostSeatDefect),
            Self::Suspended
            | Self::ReArmed
            | Self::Yielded
            | Self::WorkflowRunEnded
            | Self::QuarantinedWorkflowRun
            | Self::NewSegment
            | Self::EndNotRecorded
            | Self::TimeLimitOnSharedSeat
            | Self::TimeLimitInDatabaseCall
            | Self::BodyEnded
            | Self::StoppedAtStopRequest => None,
        }
    }
}

impl_str_code_boilerplate!(SeatEndCode, "SeatEndCode");

// ---------------------------------------------------------------------------
// 15. ChildProcessExitKind (5 variants, DB smallint 1..=5)
// ---------------------------------------------------------------------------

/// How a worker child process exited (`exit_kind` on attempt ends, superseded
/// attempts, wake-ups, and child process incidents).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ChildProcessExitKind {
    OsSignal,
    CoreStopped,
    ExitCode,
    ProtocolViolation,
    NotSeen,
}

impl ChildProcessExitKind {
    pub const ALL: [Self; 5] = [
        Self::OsSignal,
        Self::CoreStopped,
        Self::ExitCode,
        Self::ProtocolViolation,
        Self::NotSeen,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OsSignal => "OS_SIGNAL",
            Self::CoreStopped => "CORE_STOPPED",
            Self::ExitCode => "EXIT_CODE",
            Self::ProtocolViolation => "PROTOCOL_VIOLATION",
            Self::NotSeen => "NOT_SEEN",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "OS_SIGNAL" => Some(Self::OsSignal),
            "CORE_STOPPED" => Some(Self::CoreStopped),
            "EXIT_CODE" => Some(Self::ExitCode),
            "PROTOCOL_VIOLATION" => Some(Self::ProtocolViolation),
            "NOT_SEEN" => Some(Self::NotSeen),
            _ => None,
        }
    }

    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::OsSignal => 1,
            Self::CoreStopped => 2,
            Self::ExitCode => 3,
            Self::ProtocolViolation => 4,
            Self::NotSeen => 5,
        }
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::OsSignal),
            2 => Some(Self::CoreStopped),
            3 => Some(Self::ExitCode),
            4 => Some(Self::ProtocolViolation),
            5 => Some(Self::NotSeen),
            _ => None,
        }
    }

    /// Whether database CHECK constraints require `exit_value IS NOT NULL`.
    pub const fn requires_exit_value(self) -> bool {
        matches!(self, Self::OsSignal | Self::CoreStopped | Self::ExitCode)
    }
}

impl_str_code_boilerplate!(ChildProcessExitKind, "ChildProcessExitKind");

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    fn assert_str_round_trip<T>(
        all: &[T],
        as_str: fn(T) -> &'static str,
        parse: fn(&str) -> Option<T>,
    ) where
        T: Copy + Eq + fmt::Debug + fmt::Display + FromStr<Err = UnknownCatalogCode>,
    {
        let mut seen = HashSet::new();
        for &item in all {
            let text = as_str(item);
            assert!(seen.insert(text), "duplicate wire string {text:?}");
            assert_eq!(parse(text), Some(item));
            assert_eq!(text.parse::<T>().unwrap(), item);
            assert_eq!(item.to_string(), text);
        }
        assert_eq!(parse("__UNKNOWN_CODE__"), None);
        assert!("__UNKNOWN_CODE__".parse::<T>().is_err());
    }

    #[test]
    fn exact_variant_counts_and_string_round_trips() {
        assert_eq!(BuiltInCode::ALL.len(), 25);
        assert_eq!(PROCESS_LOSS_CODES.len(), 8);
        assert_eq!(WorkflowFailureCause::ALL.len(), 3);
        assert_eq!(CancelCause::ALL.len(), 11);
        assert_eq!(DeadlineCause::ALL.len(), 6);
        assert_eq!(QuarantineReason::ALL.len(), 16);
        assert_eq!(TransientCode::ALL.len(), 15);
        assert_eq!(DeployCode::ALL.len(), 29);
        assert_eq!(InvalidCallCode::ALL.len(), 33);
        assert_eq!(RetryCondition::ALL.len(), 9);
        assert_eq!(RunEndKind::ALL.len(), 4);
        assert_eq!(TaskRunStateCode::ALL.len(), 6);
        assert_eq!(LimitPlace::ALL.len(), 4);
        assert_eq!(AttemptEndedBy::ALL.len(), 8);
        assert_eq!(SeatEndCode::ALL.len(), 25);
        assert_eq!(ChildProcessExitKind::ALL.len(), 5);

        assert_str_round_trip(
            &BuiltInCode::ALL,
            BuiltInCode::as_str,
            BuiltInCode::from_str_code,
        );
        assert_str_round_trip(
            &WorkflowFailureCause::ALL,
            WorkflowFailureCause::as_str,
            WorkflowFailureCause::from_str_code,
        );
        assert_str_round_trip(
            &CancelCause::ALL,
            CancelCause::as_str,
            CancelCause::from_str_code,
        );
        assert_str_round_trip(
            &DeadlineCause::ALL,
            DeadlineCause::as_str,
            DeadlineCause::from_str_code,
        );
        assert_str_round_trip(
            &QuarantineReason::ALL,
            QuarantineReason::as_str,
            QuarantineReason::from_str_code,
        );
        assert_str_round_trip(
            &TransientCode::ALL,
            TransientCode::as_str,
            TransientCode::from_str_code,
        );
        assert_str_round_trip(
            &DeployCode::ALL,
            DeployCode::as_str,
            DeployCode::from_str_code,
        );
        assert_str_round_trip(
            &InvalidCallCode::ALL,
            InvalidCallCode::as_str,
            InvalidCallCode::from_str_code,
        );
        assert_str_round_trip(
            &RetryCondition::ALL,
            RetryCondition::as_str,
            RetryCondition::from_str_code,
        );
        assert_str_round_trip(
            &RunEndKind::ALL,
            RunEndKind::as_str,
            RunEndKind::from_str_code,
        );
        assert_str_round_trip(
            &TaskRunStateCode::ALL,
            TaskRunStateCode::as_str,
            TaskRunStateCode::from_str_code,
        );
        assert_str_round_trip(
            &LimitPlace::ALL,
            LimitPlace::as_str,
            LimitPlace::from_str_code,
        );
        assert_str_round_trip(
            &AttemptEndedBy::ALL,
            AttemptEndedBy::as_str,
            AttemptEndedBy::from_str_code,
        );
        assert_str_round_trip(
            &SeatEndCode::ALL,
            SeatEndCode::as_str,
            SeatEndCode::from_str_code,
        );
        assert_str_round_trip(
            &ChildProcessExitKind::ALL,
            ChildProcessExitKind::as_str,
            ChildProcessExitKind::from_str_code,
        );
    }

    #[test]
    fn built_in_code_process_loss_and_retryability_rules() {
        let loss: Vec<BuiltInCode> = BuiltInCode::ALL
            .into_iter()
            .filter(|c| c.is_process_loss())
            .collect();
        assert_eq!(loss, PROCESS_LOSS_CODES);
        for code in PROCESS_LOSS_CODES {
            assert!(code.is_retryable_by_policy());
        }
        assert!(!BuiltInCode::StoredInputUnreadable.is_retryable_by_policy());
        assert!(!BuiltInCode::DeadlinePassedBeforeAttempt.is_retryable_by_policy());
        assert!(!BuiltInCode::DeadlinePassedWaitingForLimitPlace.is_retryable_by_policy());
        assert!(!BuiltInCode::DeadlinePassedWhileQueuePaused.is_retryable_by_policy());
        assert!(!BuiltInCode::StepInputRefused.is_retryable_by_policy());
        assert!(!BuiltInCode::RunLimitFull.is_retryable_by_policy());
        assert!(!BuiltInCode::ChildDepthLimitReached.is_retryable_by_policy());
        assert!(!BuiltInCode::SignalWaitTimedOut.is_retryable_by_policy());
        assert!(BuiltInCode::UnhandledException.is_retryable_by_policy());
        assert!(BuiltInCode::TaskTimeout.is_retryable_by_policy());
    }

    #[test]
    fn db_code_bijections_are_contiguous_and_exact() {
        // QuarantineReason: 1..=16 (explicit schema mapping, not variant order).
        for code in 1..=16_i16 {
            let reason = QuarantineReason::from_db_code(code).expect("valid 1..=16");
            assert_eq!(reason.to_db_code(), code);
        }
        assert_eq!(QuarantineReason::from_db_code(0), None);
        assert_eq!(QuarantineReason::from_db_code(17), None);
        assert_eq!(
            QuarantineReason::ObservedRunNotInDefinitions.to_db_code(),
            15
        );
        assert_eq!(QuarantineReason::SentRunNotInDefinitions.to_db_code(), 16);

        // RunEndKind: 1..=4
        for code in 1..=4_i16 {
            let kind = RunEndKind::from_db_code(code).expect("valid 1..=4");
            assert_eq!(kind.to_db_code(), code);
        }
        assert_eq!(RunEndKind::from_db_code(0), None);
        assert_eq!(RunEndKind::from_db_code(5), None);

        // AttemptEndedBy: 1..=8
        for code in 1..=8_i16 {
            let ended_by = AttemptEndedBy::from_db_code(code).expect("valid 1..=8");
            assert_eq!(ended_by.to_db_code(), code);
        }
        assert_eq!(AttemptEndedBy::from_db_code(0), None);
        assert_eq!(AttemptEndedBy::from_db_code(9), None);

        // SeatEndCode: 1..=25
        let mut attempt_codes = Vec::new();
        let mut wake_up_codes = Vec::new();
        let mut blamed_codes = Vec::new();
        for code in 1..=25_i16 {
            let seat = SeatEndCode::from_db_code(code).expect("valid 1..=25");
            assert_eq!(seat.to_db_code(), code);
            if seat.is_attempt_code() {
                attempt_codes.push(code);
            }
            if seat.is_wake_up_code() {
                wake_up_codes.push(code);
            }
            if seat.is_blamed() {
                blamed_codes.push(code);
            }
        }
        assert_eq!(SeatEndCode::from_db_code(0), None);
        assert_eq!(SeatEndCode::from_db_code(26), None);
        assert_eq!(
            attempt_codes,
            vec![7, 8, 9, 10, 11, 12, 13, 14, 16, 19, 20, 21, 22, 23, 24, 25]
        );
        assert_eq!(
            wake_up_codes,
            vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 21, 24, 25]
        );
        assert_eq!(blamed_codes, vec![8, 9, 13, 14]);

        // ChildProcessExitKind: 1..=5
        for code in 1..=5_i16 {
            let kind = ChildProcessExitKind::from_db_code(code).expect("valid 1..=5");
            assert_eq!(kind.to_db_code(), code);
        }
        assert_eq!(ChildProcessExitKind::from_db_code(0), None);
        assert_eq!(ChildProcessExitKind::from_db_code(6), None);
    }
}
