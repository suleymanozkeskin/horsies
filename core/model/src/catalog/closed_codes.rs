//! Frozen closed code catalogs and explicit database-code bijections.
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

use crate::catalog::CodeEnum;
use crate::core::task::error::{ContractCode, OperationalCode, OutcomeCode};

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
// 1. BuiltInCode (48 variants) + PROCESS_LOSS_CODES (12) + TIMEOUT_CODES (2)
// ---------------------------------------------------------------------------

/// Built-in failure codes written by Perennial for task runs, attempts, and steps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum BuiltInCode {
    UnhandledException,
    ReturnTypeMismatch,
    ReturnNotATaskResult,
    /// The body returned a value whose stored form reads back as another value
    /// (a class that changes a field when it is made). Nothing is stored.
    ResultDoesNotReadBack,
    /// The body returned a value, or the data of a declared error, of the
    /// declared type that has no stored form: it breaks a rule of a stored
    /// value.
    ReturnValueNotStorable,
    /// The client's writer gave text for the returned value that is not valid
    /// JSON.
    ReturnTextNotJson,
    StoredInputUnreadable,
    /// The stored record of the task run (its row, its options, its input, or
    /// the row of an earlier attempt) could not be read or used.
    TaskRunRecordUnreadable,
    /// The database refused the begin of the task run for a value of its own
    /// row, at each claim of its attempts. No attempt began.
    TaskRunBeginRefused,
    ResultTooLarge,
    TaskTimeout,
    TaskStuck,
    /// The body of the attempt returned, and the work of Perennial after the
    /// return (the encode and the send of the result) made no progress for its
    /// window, so the worker killed the child process. A retry runs a body
    /// again that had returned, so it needs this code by its name.
    TaskStuckAfterReturn,
    InlineStepStoppedByWakeUpTimeLimit,
    /// The end of an inline step was not written, because a database call of
    /// its wake-up failed.
    InlineStepStoppedByDatabaseFailure,
    /// The body of a database step went on after a refused call or a failed
    /// statement of its transaction, so its writes could only roll back.
    StepTransactionAborted,
    /// The attempt was alone in a fresh child process, and the child died for
    /// no cause that the protocol names: a signal, or an exit code that is not a
    /// code of the protocol. The attempt is blamed.
    AttemptCrashedItsChildProcess,
    /// The attempt was alone in a fresh child process, and the child went above
    /// its memory limit (`recycle_above`) and ended itself. The body ran. The
    /// attempt is blamed, so its next attempt runs alone.
    AttemptPassedChildMemoryLimit,
    AttemptLostWithSharedChildProcess,
    AttemptLostWhenReusedChildProcessDied,
    AttemptLostWithWorker,
    /// The database shows the attempt begun by a worker that lives and does not
    /// hold it: a failover lost the record of its end. The body has normally run
    /// to its end, so the code is no process loss: a retry policy retries it only
    /// when it names the code itself.
    AttemptLostNotHeldByWorker,
    AttemptLostAtWorkerShutdown,
    AttemptLostSeatLeaseExpired,
    AttemptLostSeatDefect,
    /// The seat of the run did not start within its bound: no body ran.
    AttemptLostSeatStartTimedOut,
    /// The seat of the run cannot start: no body ran.
    AttemptLostSeatStartFailed,
    /// The client process could not begin the body: its runtime was ending, or
    /// the run could not be handed to the body. No body ran. The attempt is not
    /// blamed.
    AttemptLostBeforeBodyStart,
    /// The body began, and the child process that ran it was ending, so its
    /// runtime stopped under the body: the body may have run in part, and no
    /// result is there. The attempt is not blamed.
    AttemptLostAsChildProcessEnded,
    /// The body returned, and the runtime of the client process stopped before
    /// its result went out: the result is lost. The attempt is not blamed. A
    /// retry runs a body again that had returned, so a retry policy names the
    /// code itself.
    AttemptLostAfterBodyReturned,
    /// A defect of the client library or its bridge ended the attempt, for
    /// example an answer of a shape that the bridge cannot read. The attempt is
    /// not blamed. The body can have run.
    AttemptLostClientDefect,
    NeighbourBlockedLoop,
    NeighbourStuck,
    TaskBlockedEventLoop,
    StepInputRefused,
    RunLimitFull,
    ChildDepthLimitReached,
    SignalWaitTimedOut,
    /// A client ended a task attempt or a durable run because its code never
    /// looked at a failed outcome.
    UnhandledFailedOutcome,
    /// A client ended a task attempt or a durable run because its code returned
    /// a failed outcome of one of its calls.
    FailedOutcomeReturned,
    /// A client ended a task attempt or a durable run because its code never
    /// looked at a Maybe outcome (a call whose effect is not known). A retry
    /// never names it: the forgotten call may be unkeyed, and a repeat could
    /// write twice.
    UnhandledMaybeOutcome,
    WorkerResolutionError,
    /// The body ran, and the app's value codec refused, raised, or panicked on
    /// its result.
    ResultRefusedByValueCodec,
    /// The body ran, and PostgreSQL refused a field of the attempt end
    /// (SQLSTATE class 22 or 23).
    ResultRefusedByDatabase,
    /// The body returned, and the encode of its value raised: code of the app
    /// that the encode runs (a method of a value of the app) raised.
    ResultEncodeRaised,
    TaskCancelled,
    ValueTooLargeToRecord,
    ValueTooLargeToPublish,
}

/// The 12 codes of an attempt that a process loss ended and that the attempt did
/// not cause.
pub const PROCESS_LOSS_CODES: [BuiltInCode; 12] = [
    BuiltInCode::AttemptLostWithSharedChildProcess,
    BuiltInCode::AttemptLostWhenReusedChildProcessDied,
    BuiltInCode::AttemptLostWithWorker,
    BuiltInCode::AttemptLostAtWorkerShutdown,
    BuiltInCode::AttemptLostSeatLeaseExpired,
    BuiltInCode::AttemptLostSeatDefect,
    BuiltInCode::AttemptLostSeatStartTimedOut,
    BuiltInCode::AttemptLostSeatStartFailed,
    BuiltInCode::AttemptLostBeforeBodyStart,
    BuiltInCode::AttemptLostAsChildProcessEnded,
    BuiltInCode::NeighbourBlockedLoop,
    BuiltInCode::NeighbourStuck,
];

/// The codes of an attempt that ran longer than its timeout: its body stopped
/// (`TASK_TIMEOUT`), or it did not stop and its child process was killed
/// (`TASK_STUCK`). `TASK_STUCK_AFTER_RETURN` is not one of them: that body
/// returned.
pub const TIMEOUT_CODES: [BuiltInCode; 2] = [BuiltInCode::TaskTimeout, BuiltInCode::TaskStuck];

/// The names of built-in codes that no end has any more. A new code never takes one
/// of them: a program or a log that holds the old name would take the old meaning for
/// the new one.
pub const RETIRED_BUILT_IN_CODES: [&str; 1] = ["WORKER_SERIALIZATION_ERROR"];

impl BuiltInCode {
    pub const ALL: [Self; 48] = [
        Self::UnhandledException,
        Self::ReturnTypeMismatch,
        Self::ReturnNotATaskResult,
        Self::ResultDoesNotReadBack,
        Self::ReturnValueNotStorable,
        Self::ReturnTextNotJson,
        Self::StoredInputUnreadable,
        Self::TaskRunRecordUnreadable,
        Self::TaskRunBeginRefused,
        Self::ResultTooLarge,
        Self::TaskTimeout,
        Self::TaskStuck,
        Self::TaskStuckAfterReturn,
        Self::InlineStepStoppedByWakeUpTimeLimit,
        Self::InlineStepStoppedByDatabaseFailure,
        Self::StepTransactionAborted,
        Self::AttemptCrashedItsChildProcess,
        Self::AttemptPassedChildMemoryLimit,
        Self::AttemptLostWithSharedChildProcess,
        Self::AttemptLostWhenReusedChildProcessDied,
        Self::AttemptLostWithWorker,
        Self::AttemptLostNotHeldByWorker,
        Self::AttemptLostAtWorkerShutdown,
        Self::AttemptLostSeatLeaseExpired,
        Self::AttemptLostSeatDefect,
        Self::AttemptLostSeatStartTimedOut,
        Self::AttemptLostSeatStartFailed,
        Self::AttemptLostBeforeBodyStart,
        Self::AttemptLostAsChildProcessEnded,
        Self::AttemptLostAfterBodyReturned,
        Self::AttemptLostClientDefect,
        Self::NeighbourBlockedLoop,
        Self::NeighbourStuck,
        Self::TaskBlockedEventLoop,
        Self::StepInputRefused,
        Self::RunLimitFull,
        Self::ChildDepthLimitReached,
        Self::SignalWaitTimedOut,
        Self::UnhandledFailedOutcome,
        Self::FailedOutcomeReturned,
        Self::UnhandledMaybeOutcome,
        Self::WorkerResolutionError,
        Self::ResultRefusedByValueCodec,
        Self::ResultRefusedByDatabase,
        Self::ResultEncodeRaised,
        Self::TaskCancelled,
        Self::ValueTooLargeToRecord,
        Self::ValueTooLargeToPublish,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::UnhandledException => "UNHANDLED_EXCEPTION",
            Self::ReturnTypeMismatch => "RETURN_TYPE_MISMATCH",
            Self::ReturnNotATaskResult => "RETURN_NOT_A_TASK_RESULT",
            Self::ResultDoesNotReadBack => "RESULT_DOES_NOT_READ_BACK",
            Self::ReturnValueNotStorable => "RETURN_VALUE_NOT_STORABLE",
            Self::ReturnTextNotJson => "RETURN_TEXT_NOT_JSON",
            Self::StoredInputUnreadable => "STORED_INPUT_UNREADABLE",
            Self::TaskRunRecordUnreadable => "TASK_RUN_RECORD_UNREADABLE",
            Self::TaskRunBeginRefused => "TASK_RUN_BEGIN_REFUSED",
            Self::ResultTooLarge => "RESULT_TOO_LARGE",
            Self::TaskTimeout => "TASK_TIMEOUT",
            Self::TaskStuck => "TASK_STUCK",
            Self::TaskStuckAfterReturn => "TASK_STUCK_AFTER_RETURN",
            Self::InlineStepStoppedByWakeUpTimeLimit => "INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT",
            Self::InlineStepStoppedByDatabaseFailure => "INLINE_STEP_STOPPED_BY_DATABASE_FAILURE",
            Self::StepTransactionAborted => "STEP_TRANSACTION_ABORTED",
            Self::AttemptCrashedItsChildProcess => "ATTEMPT_CRASHED_ITS_CHILD_PROCESS",
            Self::AttemptPassedChildMemoryLimit => "ATTEMPT_PASSED_CHILD_MEMORY_LIMIT",
            Self::AttemptLostWithSharedChildProcess => "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS",
            Self::AttemptLostWhenReusedChildProcessDied => {
                "ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED"
            }
            Self::AttemptLostWithWorker => "ATTEMPT_LOST_WITH_WORKER",
            Self::AttemptLostNotHeldByWorker => "ATTEMPT_LOST_NOT_HELD_BY_WORKER",
            Self::AttemptLostAtWorkerShutdown => "ATTEMPT_LOST_AT_WORKER_SHUTDOWN",
            Self::AttemptLostSeatLeaseExpired => "ATTEMPT_LOST_SEAT_LEASE_EXPIRED",
            Self::AttemptLostSeatDefect => "ATTEMPT_LOST_SEAT_DEFECT",
            Self::AttemptLostSeatStartTimedOut => "ATTEMPT_LOST_SEAT_START_TIMED_OUT",
            Self::AttemptLostSeatStartFailed => "ATTEMPT_LOST_SEAT_START_FAILED",
            Self::AttemptLostBeforeBodyStart => "ATTEMPT_LOST_BEFORE_BODY_START",
            Self::AttemptLostAsChildProcessEnded => "ATTEMPT_LOST_AS_CHILD_PROCESS_ENDED",
            Self::AttemptLostAfterBodyReturned => "ATTEMPT_LOST_AFTER_BODY_RETURNED",
            Self::AttemptLostClientDefect => "ATTEMPT_LOST_CLIENT_DEFECT",
            Self::NeighbourBlockedLoop => "NEIGHBOUR_BLOCKED_LOOP",
            Self::NeighbourStuck => "NEIGHBOUR_STUCK",
            Self::TaskBlockedEventLoop => "TASK_BLOCKED_EVENT_LOOP",
            Self::StepInputRefused => "STEP_INPUT_REFUSED",
            Self::RunLimitFull => "RUN_LIMIT_FULL",
            Self::ChildDepthLimitReached => "CHILD_DEPTH_LIMIT_REACHED",
            Self::SignalWaitTimedOut => "SIGNAL_WAIT_TIMED_OUT",
            Self::UnhandledFailedOutcome => "UNHANDLED_FAILED_OUTCOME",
            Self::FailedOutcomeReturned => "FAILED_OUTCOME_RETURNED",
            Self::UnhandledMaybeOutcome => "UNHANDLED_MAYBE_OUTCOME",
            Self::WorkerResolutionError => "WORKER_RESOLUTION_ERROR",
            Self::ResultRefusedByValueCodec => "RESULT_REFUSED_BY_VALUE_CODEC",
            Self::ResultRefusedByDatabase => "RESULT_REFUSED_BY_DATABASE",
            Self::ResultEncodeRaised => "RESULT_ENCODE_RAISED",
            Self::TaskCancelled => "TASK_CANCELLED",
            Self::ValueTooLargeToRecord => "VALUE_TOO_LARGE_TO_RECORD",
            Self::ValueTooLargeToPublish => "VALUE_TOO_LARGE_TO_PUBLISH",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "UNHANDLED_EXCEPTION" => Some(Self::UnhandledException),
            "RETURN_TYPE_MISMATCH" => Some(Self::ReturnTypeMismatch),
            "RETURN_NOT_A_TASK_RESULT" => Some(Self::ReturnNotATaskResult),
            "RESULT_DOES_NOT_READ_BACK" => Some(Self::ResultDoesNotReadBack),
            "RETURN_VALUE_NOT_STORABLE" => Some(Self::ReturnValueNotStorable),
            "RETURN_TEXT_NOT_JSON" => Some(Self::ReturnTextNotJson),
            "STORED_INPUT_UNREADABLE" => Some(Self::StoredInputUnreadable),
            "TASK_RUN_RECORD_UNREADABLE" => Some(Self::TaskRunRecordUnreadable),
            "TASK_RUN_BEGIN_REFUSED" => Some(Self::TaskRunBeginRefused),
            "RESULT_TOO_LARGE" => Some(Self::ResultTooLarge),
            "TASK_TIMEOUT" => Some(Self::TaskTimeout),
            "TASK_STUCK" => Some(Self::TaskStuck),
            "TASK_STUCK_AFTER_RETURN" => Some(Self::TaskStuckAfterReturn),
            "INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT" => {
                Some(Self::InlineStepStoppedByWakeUpTimeLimit)
            }
            "INLINE_STEP_STOPPED_BY_DATABASE_FAILURE" => {
                Some(Self::InlineStepStoppedByDatabaseFailure)
            }
            "STEP_TRANSACTION_ABORTED" => Some(Self::StepTransactionAborted),
            "ATTEMPT_CRASHED_ITS_CHILD_PROCESS" => Some(Self::AttemptCrashedItsChildProcess),
            "ATTEMPT_PASSED_CHILD_MEMORY_LIMIT" => Some(Self::AttemptPassedChildMemoryLimit),
            "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS" => {
                Some(Self::AttemptLostWithSharedChildProcess)
            }
            "ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED" => {
                Some(Self::AttemptLostWhenReusedChildProcessDied)
            }
            "ATTEMPT_LOST_WITH_WORKER" => Some(Self::AttemptLostWithWorker),
            "ATTEMPT_LOST_NOT_HELD_BY_WORKER" => Some(Self::AttemptLostNotHeldByWorker),
            "ATTEMPT_LOST_AT_WORKER_SHUTDOWN" => Some(Self::AttemptLostAtWorkerShutdown),
            "ATTEMPT_LOST_SEAT_LEASE_EXPIRED" => Some(Self::AttemptLostSeatLeaseExpired),
            "ATTEMPT_LOST_SEAT_DEFECT" => Some(Self::AttemptLostSeatDefect),
            "ATTEMPT_LOST_SEAT_START_TIMED_OUT" => Some(Self::AttemptLostSeatStartTimedOut),
            "ATTEMPT_LOST_SEAT_START_FAILED" => Some(Self::AttemptLostSeatStartFailed),
            "ATTEMPT_LOST_BEFORE_BODY_START" => Some(Self::AttemptLostBeforeBodyStart),
            "ATTEMPT_LOST_AS_CHILD_PROCESS_ENDED" => Some(Self::AttemptLostAsChildProcessEnded),
            "ATTEMPT_LOST_AFTER_BODY_RETURNED" => Some(Self::AttemptLostAfterBodyReturned),
            "ATTEMPT_LOST_CLIENT_DEFECT" => Some(Self::AttemptLostClientDefect),
            "NEIGHBOUR_BLOCKED_LOOP" => Some(Self::NeighbourBlockedLoop),
            "NEIGHBOUR_STUCK" => Some(Self::NeighbourStuck),
            "TASK_BLOCKED_EVENT_LOOP" => Some(Self::TaskBlockedEventLoop),
            "STEP_INPUT_REFUSED" => Some(Self::StepInputRefused),
            "RUN_LIMIT_FULL" => Some(Self::RunLimitFull),
            "CHILD_DEPTH_LIMIT_REACHED" => Some(Self::ChildDepthLimitReached),
            "SIGNAL_WAIT_TIMED_OUT" => Some(Self::SignalWaitTimedOut),
            "UNHANDLED_FAILED_OUTCOME" => Some(Self::UnhandledFailedOutcome),
            "FAILED_OUTCOME_RETURNED" => Some(Self::FailedOutcomeReturned),
            "UNHANDLED_MAYBE_OUTCOME" => Some(Self::UnhandledMaybeOutcome),
            "WORKER_RESOLUTION_ERROR" => Some(Self::WorkerResolutionError),
            "RESULT_REFUSED_BY_VALUE_CODEC" => Some(Self::ResultRefusedByValueCodec),
            "RESULT_REFUSED_BY_DATABASE" => Some(Self::ResultRefusedByDatabase),
            "RESULT_ENCODE_RAISED" => Some(Self::ResultEncodeRaised),
            "TASK_CANCELLED" => Some(Self::TaskCancelled),
            "VALUE_TOO_LARGE_TO_RECORD" => Some(Self::ValueTooLargeToRecord),
            "VALUE_TOO_LARGE_TO_PUBLISH" => Some(Self::ValueTooLargeToPublish),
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
                | Self::AttemptLostSeatStartTimedOut
                | Self::AttemptLostSeatStartFailed
                | Self::AttemptLostBeforeBodyStart
                | Self::AttemptLostAsChildProcessEnded
                | Self::NeighbourBlockedLoop
                | Self::NeighbourStuck
        )
    }

    /// Whether a task retry policy may list and retry this code.
    ///
    /// Unreadable stored inputs and records, refused begins, and workflow-step pre-execution refusals are
    /// never retried by a task retry policy, and neither is a result that is too large. A
    /// passed deadline is no failure: its codes are [`DeadlineCause`]s, which no policy names.
    pub const fn is_retryable_by_policy(self) -> bool {
        !matches!(
            self,
            Self::StoredInputUnreadable
                | Self::TaskRunRecordUnreadable
                | Self::TaskRunBeginRefused
                | Self::ResultTooLarge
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
// Engine-written error codes
// ---------------------------------------------------------------------------

/// The error code of the end of an attempt that a stop request reached,
/// for every stopper but a run (a run's stop writes
/// [`CancelCause::CancelledByRun`]): the end statement writes it in place of
/// the code that the worker sends.
pub const TASK_CANCELLED_CODE: &str = "TASK_CANCELLED";

/// The most codes of [`engine_written_error_codes`]: every member of the
/// catalogs that it joins, before the repeats are dropped.
const ENGINE_WRITTEN_CODES_BOUND: usize = BuiltInCode::ALL.len()
    + OperationalCode::ALL.len()
    + ContractCode::ALL.len()
    + OutcomeCode::ALL.len()
    + CancelCause::ALL.len()
    + DeadlineCause::ALL.len()
    + WorkflowFailureCause::ALL.len()
    + DURABLE_STEP_ERROR_CODES.len()
    + 1;

/// Engine error code written when a `record()` value exceeds `RECORDED_VALUE_MAXIMUM`.
pub const ERROR_CODE_VALUE_TOO_LARGE_TO_RECORD: &str = "VALUE_TOO_LARGE_TO_RECORD";
/// Engine error code written when a `publish()` value exceeds `stored_value_limit`.
pub const ERROR_CODE_VALUE_TOO_LARGE_TO_PUBLISH: &str = "VALUE_TOO_LARGE_TO_PUBLISH";

/// The codes that a durable run writes into a step that it ends itself, when a
/// value is over the stored size limit. No code catalog holds them.
const DURABLE_STEP_ERROR_CODES: [&str; 2] = [
    ERROR_CODE_VALUE_TOO_LARGE_TO_RECORD,
    ERROR_CODE_VALUE_TOO_LARGE_TO_PUBLISH,
];

/// Every error code that the engine itself writes in `perennial_error_codes`
/// references: the built-in codes of attempts, steps and losses
/// ([`BuiltInCode`]), the three families of built-in task codes
/// ([`OperationalCode`], [`ContractCode`], [`OutcomeCode`]:
/// a task end carries any of them), the cancel causes ([`CancelCause`]), the
/// deadline causes ([`DeadlineCause`]), the workflow failure causes
/// ([`WorkflowFailureCause`]), the codes of a durable step over the size
/// limit, and [`TASK_CANCELLED_CODE`]. Each code once, in that order. A worker
/// registration declares them all, so no app declares a code that only the
/// engine writes. Pure.
pub fn engine_written_error_codes() -> Vec<&'static str> {
    let mut codes: Vec<&'static str> = Vec::with_capacity(ENGINE_WRITTEN_CODES_BOUND);
    for code in each_engine_written_error_code() {
        if !codes.contains(&code) {
            codes.push(code);
        }
    }
    codes
}

/// The codes of [`engine_written_error_codes`] in the same order, with no list:
/// a code that two enums name comes twice. For a search of one code. Pure.
pub fn each_engine_written_error_code() -> impl Iterator<Item = &'static str> {
    BuiltInCode::ALL
        .iter()
        .map(|code| code.as_str())
        .chain(OperationalCode::ALL.iter().map(|code| code.wire_value()))
        .chain(ContractCode::ALL.iter().map(|code| code.wire_value()))
        .chain(OutcomeCode::ALL.iter().map(|code| code.wire_value()))
        .chain(CancelCause::ALL.iter().map(|cause| cause.as_str()))
        .chain(DeadlineCause::ALL.iter().map(|cause| cause.as_str()))
        .chain(WorkflowFailureCause::ALL.iter().map(|cause| cause.as_str()))
        .chain(DURABLE_STEP_ERROR_CODES)
        .chain(std::iter::once(TASK_CANCELLED_CODE))
}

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
// 5. QuarantineReason (an explicit DB smallint for each variant; 8 is unused)
// ---------------------------------------------------------------------------

/// Why the engine quarantined a workflow run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum QuarantineReason {
    WorkflowCodeRaised,
    JournalMismatch,
    StepInputChanged,
    /// The count of failed wake-ups of the run reached `wake_up_crash_limit` at
    /// a crash of the child process alone, a blocked event loop, the wake-up time
    /// limit in the code of the run, or a body that did not stop. Or a worker with
    /// a lower limit began a wake-up of the run, and the count was at that limit
    /// already.
    WakeUpCrashLimitReached,
    StepNotInDefinitions,
    SentRunNotInDefinitions,
    ObservedRunNotInDefinitions,
    SegmentFull,
    /// A stored record of the run cannot be read, or does not decode into its
    /// declared type: the input of the run, a step outcome, a signal payload,
    /// a reply; or a row that Perennial keeps for the run breaks its contract.
    /// The detail names the record.
    RecordUnreadable,
    GraphBuildRefused,
    WakeUpEndNotRecorded,
    EndHookTargetNotInDefinitions,
    NewSegmentVersionNotRegistered,
    DurableSuspendSwallowed,
    StepStartDeploymentProblem,
    /// The database refused a statement of Perennial for this run, for a cause
    /// that stays, in the wake-up that reached `wake_up_crash_limit`. The detail
    /// names the statement, the SQLSTATE and the text of the server.
    DatabaseStatementRefused,
    /// `new_segment` names a version whose code has no wait for a signal that
    /// the run buffers. The detail names the signal.
    NewSegmentDropsBufferedSignal,
    /// `new_segment` names a version with another run limit than the version of
    /// the run: the limit place of a run cannot change.
    NewSegmentChangesRunLimit,
    /// The function returned a value that is not of its declared type.
    ReturnTypeMismatch,
    /// The function returned something that is no result of a workflow.
    ReturnNotATaskResult,
    /// The function returned a value, or the data of a declared error, of the
    /// declared type that has no stored form: it breaks a rule of a stored
    /// value.
    ReturnValueNotStorable,
    /// The text of the returned value is no JSON, so no row can hold it. The
    /// fault is in the writer of the text, and the value of the function can be
    /// good.
    ReturnTextNotJson,
    /// The function returned a value, or the data of a declared error, whose
    /// stored form reads back as another value (a class that changes a field when
    /// it is made).
    ResultDoesNotReadBack,
    /// The value codec of the app failed on the value that ends the run, in the
    /// wake-up that reached `wake_up_crash_limit`. The detail names what the codec
    /// did.
    ResultRefusedByValueCodec,
}

impl QuarantineReason {
    pub const ALL: [Self; 24] = [
        Self::WorkflowCodeRaised,
        Self::JournalMismatch,
        Self::StepInputChanged,
        Self::WakeUpCrashLimitReached,
        Self::StepNotInDefinitions,
        Self::SentRunNotInDefinitions,
        Self::ObservedRunNotInDefinitions,
        Self::SegmentFull,
        Self::RecordUnreadable,
        Self::GraphBuildRefused,
        Self::WakeUpEndNotRecorded,
        Self::EndHookTargetNotInDefinitions,
        Self::NewSegmentVersionNotRegistered,
        Self::DurableSuspendSwallowed,
        Self::StepStartDeploymentProblem,
        Self::DatabaseStatementRefused,
        Self::NewSegmentDropsBufferedSignal,
        Self::NewSegmentChangesRunLimit,
        Self::ReturnTypeMismatch,
        Self::ReturnNotATaskResult,
        Self::ReturnValueNotStorable,
        Self::ReturnTextNotJson,
        Self::ResultDoesNotReadBack,
        Self::ResultRefusedByValueCodec,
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
            Self::GraphBuildRefused => "GRAPH_BUILD_REFUSED",
            Self::WakeUpEndNotRecorded => "WAKE_UP_END_NOT_RECORDED",
            Self::EndHookTargetNotInDefinitions => "END_HOOK_TARGET_NOT_IN_DEFINITIONS",
            Self::NewSegmentVersionNotRegistered => "NEW_SEGMENT_VERSION_NOT_REGISTERED",
            Self::DurableSuspendSwallowed => "DURABLE_SUSPEND_SWALLOWED",
            Self::StepStartDeploymentProblem => "STEP_START_DEPLOYMENT_PROBLEM",
            Self::DatabaseStatementRefused => "DATABASE_STATEMENT_REFUSED",
            Self::NewSegmentDropsBufferedSignal => "NEW_SEGMENT_DROPS_BUFFERED_SIGNAL",
            Self::NewSegmentChangesRunLimit => "NEW_SEGMENT_CHANGES_RUN_LIMIT",
            Self::ReturnTypeMismatch => "RETURN_TYPE_MISMATCH",
            Self::ReturnNotATaskResult => "RETURN_NOT_A_TASK_RESULT",
            Self::ReturnValueNotStorable => "RETURN_VALUE_NOT_STORABLE",
            Self::ReturnTextNotJson => "RETURN_TEXT_NOT_JSON",
            Self::ResultDoesNotReadBack => "RESULT_DOES_NOT_READ_BACK",
            Self::ResultRefusedByValueCodec => "RESULT_REFUSED_BY_VALUE_CODEC",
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
            "GRAPH_BUILD_REFUSED" => Some(Self::GraphBuildRefused),
            "WAKE_UP_END_NOT_RECORDED" => Some(Self::WakeUpEndNotRecorded),
            "END_HOOK_TARGET_NOT_IN_DEFINITIONS" => Some(Self::EndHookTargetNotInDefinitions),
            "NEW_SEGMENT_VERSION_NOT_REGISTERED" => Some(Self::NewSegmentVersionNotRegistered),
            "DURABLE_SUSPEND_SWALLOWED" => Some(Self::DurableSuspendSwallowed),
            "STEP_START_DEPLOYMENT_PROBLEM" => Some(Self::StepStartDeploymentProblem),
            "DATABASE_STATEMENT_REFUSED" => Some(Self::DatabaseStatementRefused),
            "NEW_SEGMENT_DROPS_BUFFERED_SIGNAL" => Some(Self::NewSegmentDropsBufferedSignal),
            "NEW_SEGMENT_CHANGES_RUN_LIMIT" => Some(Self::NewSegmentChangesRunLimit),
            "RETURN_TYPE_MISMATCH" => Some(Self::ReturnTypeMismatch),
            "RETURN_NOT_A_TASK_RESULT" => Some(Self::ReturnNotATaskResult),
            "RETURN_VALUE_NOT_STORABLE" => Some(Self::ReturnValueNotStorable),
            "RETURN_TEXT_NOT_JSON" => Some(Self::ReturnTextNotJson),
            "RESULT_DOES_NOT_READ_BACK" => Some(Self::ResultDoesNotReadBack),
            "RESULT_REFUSED_BY_VALUE_CODEC" => Some(Self::ResultRefusedByValueCodec),
            _ => None,
        }
    }

    /// Explicit database `smallint` code (from 1; 8 is unused) matching `perennial_workflow_runs.quarantine_reason`.
    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::WorkflowCodeRaised => 1,
            Self::JournalMismatch => 2,
            Self::StepInputChanged => 3,
            Self::WakeUpCrashLimitReached => 4,
            Self::StepNotInDefinitions => 5,
            Self::SegmentFull => 6,
            Self::RecordUnreadable => 7,
            Self::WakeUpEndNotRecorded => 9,
            Self::NewSegmentVersionNotRegistered => 10,
            Self::GraphBuildRefused => 11,
            Self::DurableSuspendSwallowed => 12,
            Self::EndHookTargetNotInDefinitions => 13,
            Self::StepStartDeploymentProblem => 14,
            Self::ObservedRunNotInDefinitions => 15,
            Self::SentRunNotInDefinitions => 16,
            Self::DatabaseStatementRefused => 17,
            Self::NewSegmentDropsBufferedSignal => 18,
            Self::NewSegmentChangesRunLimit => 19,
            Self::ReturnTypeMismatch => 20,
            Self::ReturnNotATaskResult => 21,
            Self::ReturnValueNotStorable => 22,
            Self::ReturnTextNotJson => 23,
            Self::ResultDoesNotReadBack => 24,
            Self::ResultRefusedByValueCodec => 25,
        }
    }

    /// Decode a database `smallint` code into [`QuarantineReason`].
    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::WorkflowCodeRaised),
            2 => Some(Self::JournalMismatch),
            3 => Some(Self::StepInputChanged),
            4 => Some(Self::WakeUpCrashLimitReached),
            5 => Some(Self::StepNotInDefinitions),
            6 => Some(Self::SegmentFull),
            7 => Some(Self::RecordUnreadable),
            9 => Some(Self::WakeUpEndNotRecorded),
            10 => Some(Self::NewSegmentVersionNotRegistered),
            11 => Some(Self::GraphBuildRefused),
            12 => Some(Self::DurableSuspendSwallowed),
            13 => Some(Self::EndHookTargetNotInDefinitions),
            14 => Some(Self::StepStartDeploymentProblem),
            15 => Some(Self::ObservedRunNotInDefinitions),
            16 => Some(Self::SentRunNotInDefinitions),
            17 => Some(Self::DatabaseStatementRefused),
            18 => Some(Self::NewSegmentDropsBufferedSignal),
            19 => Some(Self::NewSegmentChangesRunLimit),
            20 => Some(Self::ReturnTypeMismatch),
            21 => Some(Self::ReturnNotATaskResult),
            22 => Some(Self::ReturnValueNotStorable),
            23 => Some(Self::ReturnTextNotJson),
            24 => Some(Self::ResultDoesNotReadBack),
            25 => Some(Self::ResultRefusedByValueCodec),
            _ => None,
        }
    }
}

impl_str_code_boilerplate!(QuarantineReason, "QuarantineReason");

// ---------------------------------------------------------------------------
// 6. TransientCode (16 variants)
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
    TestDatabaseInUse,
    DatabaseServerInternalError,
    DatabaseConnectionException,
    DatabaseConnectionRejected,
    DatabaseConnectionClosed,
    DatabaseConnectionDiscarded,
    DatabaseProtocolViolation,
    DatabaseIdleInTransactionSessionTimeout,
    DatabaseTransactionResolutionUnknown,
    DatabaseDeadlockDetected,
    DatabaseTransactionIntegrityViolation,
    DatabaseServerAdminShutdown,
    DatabaseServerCrashShutdown,
    DatabaseObjectNotInPrerequisiteState,
    DatabaseObjectInUse,
    DatabaseStorageFailed,
    ClientCallsInFlightLimitReached,
}

impl TransientCode {
    pub const ALL: [Self; 32] = [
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
        Self::TestDatabaseInUse,
        Self::DatabaseServerInternalError,
        Self::DatabaseConnectionException,
        Self::DatabaseConnectionRejected,
        Self::DatabaseConnectionClosed,
        Self::DatabaseConnectionDiscarded,
        Self::DatabaseProtocolViolation,
        Self::DatabaseIdleInTransactionSessionTimeout,
        Self::DatabaseTransactionResolutionUnknown,
        Self::DatabaseDeadlockDetected,
        Self::DatabaseTransactionIntegrityViolation,
        Self::DatabaseServerAdminShutdown,
        Self::DatabaseServerCrashShutdown,
        Self::DatabaseObjectNotInPrerequisiteState,
        Self::DatabaseObjectInUse,
        Self::DatabaseStorageFailed,
        Self::ClientCallsInFlightLimitReached,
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
            Self::TestDatabaseInUse => "TEST_DATABASE_IN_USE",
            Self::DatabaseServerInternalError => "DATABASE_SERVER_INTERNAL_ERROR",
            Self::DatabaseConnectionException => "DATABASE_CONNECTION_EXCEPTION",
            Self::DatabaseConnectionRejected => "DATABASE_CONNECTION_REJECTED",
            Self::DatabaseConnectionClosed => "DATABASE_CONNECTION_CLOSED",
            Self::DatabaseConnectionDiscarded => "DATABASE_CONNECTION_DISCARDED",
            Self::DatabaseProtocolViolation => "DATABASE_PROTOCOL_VIOLATION",
            Self::DatabaseIdleInTransactionSessionTimeout => {
                "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
            }
            Self::DatabaseTransactionResolutionUnknown => "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN",
            Self::DatabaseDeadlockDetected => "DATABASE_DEADLOCK_DETECTED",
            Self::DatabaseTransactionIntegrityViolation => {
                "DATABASE_TRANSACTION_INTEGRITY_VIOLATION"
            }
            Self::DatabaseServerAdminShutdown => "DATABASE_SERVER_ADMIN_SHUTDOWN",
            Self::DatabaseServerCrashShutdown => "DATABASE_SERVER_CRASH_SHUTDOWN",
            Self::DatabaseObjectNotInPrerequisiteState => {
                "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE"
            }
            Self::DatabaseObjectInUse => "DATABASE_OBJECT_IN_USE",
            Self::DatabaseStorageFailed => "DATABASE_STORAGE_FAILED",
            Self::ClientCallsInFlightLimitReached => "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED",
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
            "TEST_DATABASE_IN_USE" => Some(Self::TestDatabaseInUse),
            "DATABASE_SERVER_INTERNAL_ERROR" => Some(Self::DatabaseServerInternalError),
            "DATABASE_CONNECTION_EXCEPTION" => Some(Self::DatabaseConnectionException),
            "DATABASE_CONNECTION_REJECTED" => Some(Self::DatabaseConnectionRejected),
            "DATABASE_CONNECTION_CLOSED" => Some(Self::DatabaseConnectionClosed),
            "DATABASE_CONNECTION_DISCARDED" => Some(Self::DatabaseConnectionDiscarded),
            "DATABASE_PROTOCOL_VIOLATION" => Some(Self::DatabaseProtocolViolation),
            "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT" => {
                Some(Self::DatabaseIdleInTransactionSessionTimeout)
            }
            "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" => {
                Some(Self::DatabaseTransactionResolutionUnknown)
            }
            "DATABASE_DEADLOCK_DETECTED" => Some(Self::DatabaseDeadlockDetected),
            "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" => {
                Some(Self::DatabaseTransactionIntegrityViolation)
            }
            "DATABASE_SERVER_ADMIN_SHUTDOWN" => Some(Self::DatabaseServerAdminShutdown),
            "DATABASE_SERVER_CRASH_SHUTDOWN" => Some(Self::DatabaseServerCrashShutdown),
            "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" => {
                Some(Self::DatabaseObjectNotInPrerequisiteState)
            }
            "DATABASE_OBJECT_IN_USE" => Some(Self::DatabaseObjectInUse),
            "DATABASE_STORAGE_FAILED" => Some(Self::DatabaseStorageFailed),
            "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED" => Some(Self::ClientCallsInFlightLimitReached),
            _ => None,
        }
    }
}

impl_str_code_boilerplate!(TransientCode, "TransientCode");

// ---------------------------------------------------------------------------
// 7. DeployCode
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
    SchemaMigrationBlockedByOlderWorkers,
    DatabaseSchemaNotOwnChain,
    DatabaseSchemaHasNoUpgradePath,
    DatabaseSchemaVersionDiffersFromClient,
    DatabaseOfOtherClientFamily,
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
    /// The call left an option out, and the definition has another value for it now than when the call was made. The
    /// repeat wrote nothing.
    OptionsOfDefinitionDiffer,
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
    EndHookTargetMaximumReached,
    DatabaseConnectionSettingsUnreadable,
    RunLimitDefinitionConflict,
    TaskRunLimitConflict,
    RunLimitWaitCycleWithAnotherBuild,
    WorkflowFormConflict,
    VersionDefinitionConflict,
    ScheduleNameOwnedByData,
    ScheduleNameOwnedByOtherSet,
    WorkerHostNameInvalid,
    RegistryIdRangeExhausted,
    WorkerPlacementNotOnLinux,
    WorkerAllowedCpusUnreadable,
    WorkerTooFewCoresForOwnCore,
    WorkerCpuTopologyUnreadable,
    WorkerThreadsUnlisted,
    WorkerThreadsAboveMaximum,
    WorkerThreadCpusRefused,
    ChildStartHookFailed,
    ChildBootAttemptsExhausted,
    ChildBaselineOverLimit,
    /// The preload process of the children did not load the app that they would
    /// share: its import failed, or it left a thread or a socket behind. The
    /// detail names the cause.
    AppPreloadRefused,
    SessionUrlKeepsNoSessionState,
    AppDatabaseRelayListenNotDelivered,
    ListenerSubscriptionLimitReached,
    DatabaseDataCorrupted,
    AppDatabaseIsEngineDatabase,
    AppDatabaseOutboxSchemaOld,
    AppDatabaseOutboxOfAnotherInstallation,
    DatabaseAuthorizationSpecificationInvalid,
    DatabaseTableMissing,
    DatabaseColumnMissing,
    DatabaseFunctionMissing,
    DatabaseSchemaMissing,
    DatabaseInstallationNotRecorded,
    DatabaseInstallationTableMissing,
    DatabaseServerVersionUnsupported,
    WakeUpRouteNotRegistered,
    TaskNotQueued,
    DatabaseConnectionVariableRefused,
    DatabasePasswordMissing,
    DatabaseAuthenticationFailedInClient,
    DatabaseServerCertificateRefused,
    DatabasePartitionMissing,
}

impl DeployCode {
    pub const ALL: [Self; 79] = [
        Self::DatabaseServerDiskFull,
        Self::DatabaseAuthenticationRefused,
        Self::DatabasePermissionDenied,
        Self::DatabaseSchemaObjectMissing,
        Self::DatabaseSchemaNewerThanClient,
        Self::DatabaseSchemaOlderThanClient,
        Self::SchemaMigrationBlockedByOlderWorkers,
        Self::DatabaseSchemaNotOwnChain,
        Self::DatabaseSchemaHasNoUpgradePath,
        Self::DatabaseSchemaVersionDiffersFromClient,
        Self::DatabaseOfOtherClientFamily,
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
        Self::OptionsOfDefinitionDiffer,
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
        Self::EndHookTargetMaximumReached,
        Self::DatabaseConnectionSettingsUnreadable,
        Self::RunLimitDefinitionConflict,
        Self::TaskRunLimitConflict,
        Self::RunLimitWaitCycleWithAnotherBuild,
        Self::WorkflowFormConflict,
        Self::VersionDefinitionConflict,
        Self::ScheduleNameOwnedByData,
        Self::ScheduleNameOwnedByOtherSet,
        Self::WorkerHostNameInvalid,
        Self::RegistryIdRangeExhausted,
        Self::WorkerPlacementNotOnLinux,
        Self::WorkerAllowedCpusUnreadable,
        Self::WorkerTooFewCoresForOwnCore,
        Self::WorkerCpuTopologyUnreadable,
        Self::WorkerThreadsUnlisted,
        Self::WorkerThreadsAboveMaximum,
        Self::WorkerThreadCpusRefused,
        Self::ChildStartHookFailed,
        Self::ChildBootAttemptsExhausted,
        Self::ChildBaselineOverLimit,
        Self::AppPreloadRefused,
        Self::SessionUrlKeepsNoSessionState,
        Self::AppDatabaseRelayListenNotDelivered,
        Self::ListenerSubscriptionLimitReached,
        Self::DatabaseDataCorrupted,
        Self::AppDatabaseIsEngineDatabase,
        Self::AppDatabaseOutboxSchemaOld,
        Self::AppDatabaseOutboxOfAnotherInstallation,
        Self::DatabaseAuthorizationSpecificationInvalid,
        Self::DatabaseTableMissing,
        Self::DatabaseColumnMissing,
        Self::DatabaseFunctionMissing,
        Self::DatabaseSchemaMissing,
        Self::DatabaseInstallationNotRecorded,
        Self::DatabaseInstallationTableMissing,
        Self::DatabaseServerVersionUnsupported,
        Self::WakeUpRouteNotRegistered,
        Self::TaskNotQueued,
        Self::DatabaseConnectionVariableRefused,
        Self::DatabasePasswordMissing,
        Self::DatabaseAuthenticationFailedInClient,
        Self::DatabaseServerCertificateRefused,
        Self::DatabasePartitionMissing,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DatabaseServerDiskFull => "DATABASE_SERVER_DISK_FULL",
            Self::DatabaseAuthenticationRefused => "DATABASE_AUTHENTICATION_REFUSED",
            Self::DatabasePermissionDenied => "DATABASE_PERMISSION_DENIED",
            Self::DatabaseSchemaObjectMissing => "DATABASE_SCHEMA_OBJECT_MISSING",
            Self::DatabaseSchemaNewerThanClient => "DATABASE_SCHEMA_NEWER_THAN_CLIENT",
            Self::DatabaseSchemaOlderThanClient => "DATABASE_SCHEMA_OLDER_THAN_CLIENT",
            Self::SchemaMigrationBlockedByOlderWorkers => {
                "SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS"
            }
            Self::DatabaseSchemaNotOwnChain => "DATABASE_SCHEMA_NOT_OWN_CHAIN",
            Self::DatabaseSchemaHasNoUpgradePath => "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH",
            Self::DatabaseSchemaVersionDiffersFromClient => {
                "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT"
            }
            Self::DatabaseOfOtherClientFamily => "DATABASE_OF_OTHER_CLIENT_FAMILY",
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
            Self::OptionsOfDefinitionDiffer => "OPTIONS_OF_DEFINITION_DIFFER",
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
            Self::EndHookTargetMaximumReached => "END_HOOK_TARGET_MAXIMUM_REACHED",
            Self::DatabaseConnectionSettingsUnreadable => "DATABASE_CONNECTION_SETTINGS_UNREADABLE",
            Self::RunLimitDefinitionConflict => "RUN_LIMIT_DEFINITION_CONFLICT",
            Self::TaskRunLimitConflict => "TASK_RUN_LIMIT_CONFLICT",
            Self::RunLimitWaitCycleWithAnotherBuild => "RUN_LIMIT_WAIT_CYCLE_WITH_ANOTHER_BUILD",
            Self::WorkflowFormConflict => "WORKFLOW_FORM_CONFLICT",
            Self::VersionDefinitionConflict => "VERSION_DEFINITION_CONFLICT",
            Self::ScheduleNameOwnedByData => "SCHEDULE_NAME_OWNED_BY_DATA",
            Self::ScheduleNameOwnedByOtherSet => "SCHEDULE_NAME_OWNED_BY_OTHER_SET",
            Self::WorkerHostNameInvalid => "WORKER_HOST_NAME_INVALID",
            Self::RegistryIdRangeExhausted => "REGISTRY_ID_RANGE_EXHAUSTED",
            Self::WorkerPlacementNotOnLinux => "WORKER_PLACEMENT_NOT_ON_LINUX",
            Self::WorkerAllowedCpusUnreadable => "WORKER_ALLOWED_CPUS_UNREADABLE",
            Self::WorkerTooFewCoresForOwnCore => "WORKER_TOO_FEW_CORES_FOR_OWN_CORE",
            Self::WorkerCpuTopologyUnreadable => "WORKER_CPU_TOPOLOGY_UNREADABLE",
            Self::WorkerThreadsUnlisted => "WORKER_THREADS_UNLISTED",
            Self::WorkerThreadsAboveMaximum => "WORKER_THREADS_ABOVE_MAXIMUM",
            Self::WorkerThreadCpusRefused => "WORKER_THREAD_CPUS_REFUSED",
            Self::ChildStartHookFailed => "CHILD_START_HOOK_FAILED",
            Self::ChildBootAttemptsExhausted => "CHILD_BOOT_ATTEMPTS_EXHAUSTED",
            Self::ChildBaselineOverLimit => "CHILD_BASELINE_OVER_LIMIT",
            Self::AppPreloadRefused => "APP_PRELOAD_REFUSED",
            Self::SessionUrlKeepsNoSessionState => "SESSION_URL_KEEPS_NO_SESSION_STATE",
            Self::AppDatabaseRelayListenNotDelivered => "APP_DATABASE_RELAY_LISTEN_NOT_DELIVERED",
            Self::ListenerSubscriptionLimitReached => "LISTENER_SUBSCRIPTION_LIMIT_REACHED",
            Self::DatabaseDataCorrupted => "DATABASE_DATA_CORRUPTED",
            Self::AppDatabaseIsEngineDatabase => "APP_DATABASE_IS_ENGINE_DATABASE",
            Self::AppDatabaseOutboxSchemaOld => "APP_DATABASE_OUTBOX_SCHEMA_OLD",
            Self::AppDatabaseOutboxOfAnotherInstallation => {
                "APP_DATABASE_OUTBOX_OF_ANOTHER_INSTALLATION"
            }
            Self::DatabaseAuthorizationSpecificationInvalid => {
                "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID"
            }
            Self::DatabaseTableMissing => "DATABASE_TABLE_MISSING",
            Self::DatabaseColumnMissing => "DATABASE_COLUMN_MISSING",
            Self::DatabaseFunctionMissing => "DATABASE_FUNCTION_MISSING",
            Self::DatabaseSchemaMissing => "DATABASE_SCHEMA_MISSING",
            Self::DatabaseInstallationNotRecorded => "DATABASE_INSTALLATION_NOT_RECORDED",
            Self::DatabaseInstallationTableMissing => "DATABASE_INSTALLATION_TABLE_MISSING",
            Self::DatabaseServerVersionUnsupported => "DATABASE_SERVER_VERSION_UNSUPPORTED",
            Self::WakeUpRouteNotRegistered => "WAKE_UP_ROUTE_NOT_REGISTERED",
            Self::TaskNotQueued => "TASK_NOT_QUEUED",
            Self::DatabaseConnectionVariableRefused => "DATABASE_CONNECTION_VARIABLE_REFUSED",
            Self::DatabasePasswordMissing => "DATABASE_PASSWORD_MISSING",
            Self::DatabaseAuthenticationFailedInClient => {
                "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
            }
            Self::DatabaseServerCertificateRefused => "DATABASE_SERVER_CERTIFICATE_REFUSED",
            Self::DatabasePartitionMissing => "DATABASE_PARTITION_MISSING",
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
            "SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS" => {
                Some(Self::SchemaMigrationBlockedByOlderWorkers)
            }
            "DATABASE_SCHEMA_NOT_OWN_CHAIN" => Some(Self::DatabaseSchemaNotOwnChain),
            "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH" => Some(Self::DatabaseSchemaHasNoUpgradePath),
            "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" => {
                Some(Self::DatabaseSchemaVersionDiffersFromClient)
            }
            "DATABASE_OF_OTHER_CLIENT_FAMILY" => Some(Self::DatabaseOfOtherClientFamily),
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
            "OPTIONS_OF_DEFINITION_DIFFER" => Some(Self::OptionsOfDefinitionDiffer),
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
            "END_HOOK_TARGET_MAXIMUM_REACHED" => Some(Self::EndHookTargetMaximumReached),
            "DATABASE_CONNECTION_SETTINGS_UNREADABLE" => {
                Some(Self::DatabaseConnectionSettingsUnreadable)
            }
            "RUN_LIMIT_DEFINITION_CONFLICT" => Some(Self::RunLimitDefinitionConflict),
            "TASK_RUN_LIMIT_CONFLICT" => Some(Self::TaskRunLimitConflict),
            "RUN_LIMIT_WAIT_CYCLE_WITH_ANOTHER_BUILD" => {
                Some(Self::RunLimitWaitCycleWithAnotherBuild)
            }
            "WORKFLOW_FORM_CONFLICT" => Some(Self::WorkflowFormConflict),
            "VERSION_DEFINITION_CONFLICT" => Some(Self::VersionDefinitionConflict),
            "SCHEDULE_NAME_OWNED_BY_DATA" => Some(Self::ScheduleNameOwnedByData),
            "SCHEDULE_NAME_OWNED_BY_OTHER_SET" => Some(Self::ScheduleNameOwnedByOtherSet),
            "WORKER_HOST_NAME_INVALID" => Some(Self::WorkerHostNameInvalid),
            "REGISTRY_ID_RANGE_EXHAUSTED" => Some(Self::RegistryIdRangeExhausted),
            "WORKER_PLACEMENT_NOT_ON_LINUX" => Some(Self::WorkerPlacementNotOnLinux),
            "WORKER_ALLOWED_CPUS_UNREADABLE" => Some(Self::WorkerAllowedCpusUnreadable),
            "WORKER_TOO_FEW_CORES_FOR_OWN_CORE" => Some(Self::WorkerTooFewCoresForOwnCore),
            "WORKER_CPU_TOPOLOGY_UNREADABLE" => Some(Self::WorkerCpuTopologyUnreadable),
            "WORKER_THREADS_UNLISTED" => Some(Self::WorkerThreadsUnlisted),
            "WORKER_THREADS_ABOVE_MAXIMUM" => Some(Self::WorkerThreadsAboveMaximum),
            "WORKER_THREAD_CPUS_REFUSED" => Some(Self::WorkerThreadCpusRefused),
            "CHILD_START_HOOK_FAILED" => Some(Self::ChildStartHookFailed),
            "CHILD_BOOT_ATTEMPTS_EXHAUSTED" => Some(Self::ChildBootAttemptsExhausted),
            "CHILD_BASELINE_OVER_LIMIT" => Some(Self::ChildBaselineOverLimit),
            "APP_PRELOAD_REFUSED" => Some(Self::AppPreloadRefused),
            "SESSION_URL_KEEPS_NO_SESSION_STATE" => Some(Self::SessionUrlKeepsNoSessionState),
            "APP_DATABASE_RELAY_LISTEN_NOT_DELIVERED" => {
                Some(Self::AppDatabaseRelayListenNotDelivered)
            }
            "LISTENER_SUBSCRIPTION_LIMIT_REACHED" => Some(Self::ListenerSubscriptionLimitReached),
            "DATABASE_DATA_CORRUPTED" => Some(Self::DatabaseDataCorrupted),
            "APP_DATABASE_IS_ENGINE_DATABASE" => Some(Self::AppDatabaseIsEngineDatabase),
            "APP_DATABASE_OUTBOX_SCHEMA_OLD" => Some(Self::AppDatabaseOutboxSchemaOld),
            "APP_DATABASE_OUTBOX_OF_ANOTHER_INSTALLATION" => {
                Some(Self::AppDatabaseOutboxOfAnotherInstallation)
            }
            "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" => {
                Some(Self::DatabaseAuthorizationSpecificationInvalid)
            }
            "DATABASE_TABLE_MISSING" => Some(Self::DatabaseTableMissing),
            "DATABASE_COLUMN_MISSING" => Some(Self::DatabaseColumnMissing),
            "DATABASE_FUNCTION_MISSING" => Some(Self::DatabaseFunctionMissing),
            "DATABASE_SCHEMA_MISSING" => Some(Self::DatabaseSchemaMissing),
            "DATABASE_INSTALLATION_NOT_RECORDED" => Some(Self::DatabaseInstallationNotRecorded),
            "DATABASE_INSTALLATION_TABLE_MISSING" => Some(Self::DatabaseInstallationTableMissing),
            "DATABASE_SERVER_VERSION_UNSUPPORTED" => Some(Self::DatabaseServerVersionUnsupported),
            "WAKE_UP_ROUTE_NOT_REGISTERED" => Some(Self::WakeUpRouteNotRegistered),
            "TASK_NOT_QUEUED" => Some(Self::TaskNotQueued),
            "DATABASE_CONNECTION_VARIABLE_REFUSED" => Some(Self::DatabaseConnectionVariableRefused),
            "DATABASE_PASSWORD_MISSING" => Some(Self::DatabasePasswordMissing),
            "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" => {
                Some(Self::DatabaseAuthenticationFailedInClient)
            }
            "DATABASE_SERVER_CERTIFICATE_REFUSED" => Some(Self::DatabaseServerCertificateRefused),
            "DATABASE_PARTITION_MISSING" => Some(Self::DatabasePartitionMissing),
            _ => None,
        }
    }
}

/// Whether the cause of a [`DeployCode`] can pass while the deployment stays as it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DeployCausePasses {
    /// The cause can pass by itself, for example an older worker that still runs, or a service
    /// that a start hook calls: the same worker can start later.
    WithNoChange,
    /// A person changes the deployment first: the same worker is refused again.
    AfterAChange,
}

impl DeployCode {
    /// Whether the cause of this code can pass with no change of the deployment. The exit codes of
    /// `perennial worker` and `perennial check --live` follow it. Pure.
    pub const fn cause_passes(self) -> DeployCausePasses {
        match self {
            Self::DatabaseServerDiskFull
            | Self::SchemaMigrationBlockedByOlderWorkers
            | Self::DatabaseReadOnly
            | Self::RunLimitWaitCycleWithAnotherBuild
            | Self::ChildStartHookFailed
            | Self::ChildBootAttemptsExhausted => DeployCausePasses::WithNoChange,
            Self::DatabaseAuthenticationRefused
            | Self::DatabasePermissionDenied
            | Self::DatabaseSchemaObjectMissing
            | Self::DatabaseSchemaNewerThanClient
            | Self::DatabaseSchemaOlderThanClient
            | Self::DatabaseSchemaNotOwnChain
            | Self::DatabaseSchemaHasNoUpgradePath
            | Self::DatabaseSchemaVersionDiffersFromClient
            | Self::DatabaseOfOtherClientFamily
            | Self::DatabaseConfigurationLimitReached
            | Self::DatabaseDropped
            | Self::TaskNotRegistered
            | Self::WorkflowVersionNotRegistered
            | Self::NameNeverRegistered
            | Self::QueueNotRegistered
            | Self::QueueNotServedForTaskMode
            | Self::RetentionClassNotRegistered
            | Self::RunLimitNotRegistered
            | Self::RunLimitOfDefinitionDiffers
            | Self::OptionsOfDefinitionDiffer
            | Self::ScheduleNotRegistered
            | Self::ScheduleTargetNotRegistered
            | Self::ClusterSettingsNotRegistered
            | Self::SendsAndStartsTurnedOff
            | Self::ClientClockSkewTooLarge
            | Self::ValueOverRegisteredLimit
            | Self::BatchTooLarge
            | Self::CallerConnectionOtherDatabase
            | Self::AppDatabaseReadRefused
            | Self::RunValueUnreadable
            | Self::RunErrorCodeUnknown
            | Self::ValueCodecRefused
            | Self::EndHookTargetMaximumReached
            | Self::DatabaseConnectionSettingsUnreadable
            | Self::RunLimitDefinitionConflict
            | Self::TaskRunLimitConflict
            | Self::WorkflowFormConflict
            | Self::VersionDefinitionConflict
            | Self::ScheduleNameOwnedByData
            | Self::ScheduleNameOwnedByOtherSet
            | Self::WorkerHostNameInvalid
            | Self::RegistryIdRangeExhausted
            | Self::WorkerPlacementNotOnLinux
            | Self::WorkerAllowedCpusUnreadable
            | Self::WorkerTooFewCoresForOwnCore
            | Self::WorkerCpuTopologyUnreadable
            | Self::WorkerThreadsUnlisted
            | Self::WorkerThreadsAboveMaximum
            | Self::WorkerThreadCpusRefused
            | Self::ChildBaselineOverLimit
            | Self::AppPreloadRefused
            | Self::SessionUrlKeepsNoSessionState
            | Self::AppDatabaseRelayListenNotDelivered
            | Self::ListenerSubscriptionLimitReached
            | Self::DatabaseDataCorrupted
            | Self::AppDatabaseIsEngineDatabase
            | Self::AppDatabaseOutboxSchemaOld
            | Self::AppDatabaseOutboxOfAnotherInstallation
            | Self::DatabaseAuthorizationSpecificationInvalid
            | Self::DatabaseTableMissing
            | Self::DatabaseColumnMissing
            | Self::DatabaseFunctionMissing
            | Self::DatabaseSchemaMissing
            | Self::DatabaseInstallationNotRecorded
            | Self::DatabaseInstallationTableMissing
            | Self::DatabaseServerVersionUnsupported
            | Self::DatabaseServerCertificateRefused
            | Self::WakeUpRouteNotRegistered
            | Self::TaskNotQueued
            | Self::DatabaseConnectionVariableRefused
            | Self::DatabasePasswordMissing
            | Self::DatabaseAuthenticationFailedInClient
            | Self::DatabasePartitionMissing => DeployCausePasses::AfterAChange,
        }
    }
}

impl_str_code_boilerplate!(DeployCode, "DeployCode");

// ---------------------------------------------------------------------------
// 8. InvalidCallCode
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
    NotAFireTimeOfPattern,
    WorkerConfigMissing,
    TestDatabaseIsProduction,
    DurationOverMaximum,
    StepOfAnotherDefinition,
    NodeIdOnDurableFunctionRun,
    AppDatabaseNotInConfig,
    CursorOfAnotherList,
    KeyRepeatedInBatch,
    BatchItemOfAnotherDefinition,
    CallOfAnotherDatabase,
    FeedStartPositionOutOfRange,
    RunLimitHasNoKeyField,
    RunLimitNotKeyedByCreatingRun,
    StepNotInSegment,
    RunLimitKeyMissing,
    ErrorCodeTextInvalid,
    EndHookTargetNotQueuedTask,
    RunLimitKeyOnEndHookTarget,
    WaitNeedsUntil,
    WaitAllSignalNotEarly,
    TimeBeforeMinimum,
    TimeNotWholeMicroseconds,
    DurationNotWholeMicroseconds,
    SignalNameReserved,
    WindowEndsBeforeStart,
    BatchEmpty,
    QueueNameInvalid,
    CallStorageMismatch,
    InputNotJson,
    IdGenerationFailed,
    TextHasNul,
    SignalMatchKeyMissing,
    SignalMatchKeyNotTaken,
}

impl InvalidCallCode {
    pub const ALL: [Self; 51] = [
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
        Self::NotAFireTimeOfPattern,
        Self::WorkerConfigMissing,
        Self::TestDatabaseIsProduction,
        Self::DurationOverMaximum,
        Self::StepOfAnotherDefinition,
        Self::NodeIdOnDurableFunctionRun,
        Self::AppDatabaseNotInConfig,
        Self::CursorOfAnotherList,
        Self::KeyRepeatedInBatch,
        Self::BatchItemOfAnotherDefinition,
        Self::CallOfAnotherDatabase,
        Self::FeedStartPositionOutOfRange,
        Self::RunLimitHasNoKeyField,
        Self::RunLimitNotKeyedByCreatingRun,
        Self::StepNotInSegment,
        Self::RunLimitKeyMissing,
        Self::ErrorCodeTextInvalid,
        Self::EndHookTargetNotQueuedTask,
        Self::RunLimitKeyOnEndHookTarget,
        Self::WaitNeedsUntil,
        Self::WaitAllSignalNotEarly,
        Self::TimeBeforeMinimum,
        Self::TimeNotWholeMicroseconds,
        Self::DurationNotWholeMicroseconds,
        Self::SignalNameReserved,
        Self::WindowEndsBeforeStart,
        Self::BatchEmpty,
        Self::QueueNameInvalid,
        Self::CallStorageMismatch,
        Self::InputNotJson,
        Self::IdGenerationFailed,
        Self::TextHasNul,
        Self::SignalMatchKeyMissing,
        Self::SignalMatchKeyNotTaken,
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
            Self::NotAFireTimeOfPattern => "NOT_A_FIRE_TIME_OF_PATTERN",
            Self::WorkerConfigMissing => "WORKER_CONFIG_MISSING",
            Self::TestDatabaseIsProduction => "TEST_DATABASE_IS_PRODUCTION",
            Self::DurationOverMaximum => "DURATION_OVER_MAXIMUM",
            Self::StepOfAnotherDefinition => "STEP_OF_ANOTHER_DEFINITION",
            Self::NodeIdOnDurableFunctionRun => "NODE_ID_ON_DURABLE_FUNCTION_RUN",
            Self::AppDatabaseNotInConfig => "APP_DATABASE_NOT_IN_CONFIG",
            Self::CursorOfAnotherList => "CURSOR_OF_ANOTHER_LIST",
            Self::KeyRepeatedInBatch => "KEY_REPEATED_IN_BATCH",
            Self::BatchItemOfAnotherDefinition => "BATCH_ITEM_OF_ANOTHER_DEFINITION",
            Self::CallOfAnotherDatabase => "CALL_OF_ANOTHER_DATABASE",
            Self::FeedStartPositionOutOfRange => "FEED_START_POSITION_OUT_OF_RANGE",
            Self::RunLimitHasNoKeyField => "RUN_LIMIT_HAS_NO_KEY_FIELD",
            Self::RunLimitNotKeyedByCreatingRun => "RUN_LIMIT_NOT_KEYED_BY_CREATING_RUN",
            Self::StepNotInSegment => "STEP_NOT_IN_SEGMENT",
            Self::RunLimitKeyMissing => "RUN_LIMIT_KEY_MISSING",
            Self::ErrorCodeTextInvalid => "ERROR_CODE_TEXT_INVALID",
            Self::EndHookTargetNotQueuedTask => "END_HOOK_TARGET_NOT_QUEUED_TASK",
            Self::RunLimitKeyOnEndHookTarget => "RUN_LIMIT_KEY_ON_END_HOOK_TARGET",
            Self::WaitNeedsUntil => "WAIT_NEEDS_UNTIL",
            Self::WaitAllSignalNotEarly => "WAIT_ALL_SIGNAL_NOT_EARLY",
            Self::TimeBeforeMinimum => "TIME_BEFORE_MINIMUM",
            Self::TimeNotWholeMicroseconds => "TIME_NOT_WHOLE_MICROSECONDS",
            Self::DurationNotWholeMicroseconds => "DURATION_NOT_WHOLE_MICROSECONDS",
            Self::SignalNameReserved => "SIGNAL_NAME_RESERVED",
            Self::WindowEndsBeforeStart => "WINDOW_ENDS_BEFORE_START",
            Self::BatchEmpty => "BATCH_EMPTY",
            Self::QueueNameInvalid => "QUEUE_NAME_INVALID",
            Self::CallStorageMismatch => "CALL_STORAGE_MISMATCH",
            Self::InputNotJson => "INPUT_NOT_JSON",
            Self::IdGenerationFailed => "ID_GENERATION_FAILED",
            Self::TextHasNul => "TEXT_HAS_NUL",
            Self::SignalMatchKeyMissing => "SIGNAL_MATCH_KEY_MISSING",
            Self::SignalMatchKeyNotTaken => "SIGNAL_MATCH_KEY_NOT_TAKEN",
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
            "NOT_A_FIRE_TIME_OF_PATTERN" => Some(Self::NotAFireTimeOfPattern),
            "WORKER_CONFIG_MISSING" => Some(Self::WorkerConfigMissing),
            "TEST_DATABASE_IS_PRODUCTION" => Some(Self::TestDatabaseIsProduction),
            "DURATION_OVER_MAXIMUM" => Some(Self::DurationOverMaximum),
            "STEP_OF_ANOTHER_DEFINITION" => Some(Self::StepOfAnotherDefinition),
            "NODE_ID_ON_DURABLE_FUNCTION_RUN" => Some(Self::NodeIdOnDurableFunctionRun),
            "APP_DATABASE_NOT_IN_CONFIG" => Some(Self::AppDatabaseNotInConfig),
            "CURSOR_OF_ANOTHER_LIST" => Some(Self::CursorOfAnotherList),
            "KEY_REPEATED_IN_BATCH" => Some(Self::KeyRepeatedInBatch),
            "BATCH_ITEM_OF_ANOTHER_DEFINITION" => Some(Self::BatchItemOfAnotherDefinition),
            "CALL_OF_ANOTHER_DATABASE" => Some(Self::CallOfAnotherDatabase),
            "FEED_START_POSITION_OUT_OF_RANGE" => Some(Self::FeedStartPositionOutOfRange),
            "RUN_LIMIT_HAS_NO_KEY_FIELD" => Some(Self::RunLimitHasNoKeyField),
            "RUN_LIMIT_NOT_KEYED_BY_CREATING_RUN" => Some(Self::RunLimitNotKeyedByCreatingRun),
            "STEP_NOT_IN_SEGMENT" => Some(Self::StepNotInSegment),
            "RUN_LIMIT_KEY_MISSING" => Some(Self::RunLimitKeyMissing),
            "ERROR_CODE_TEXT_INVALID" => Some(Self::ErrorCodeTextInvalid),
            "END_HOOK_TARGET_NOT_QUEUED_TASK" => Some(Self::EndHookTargetNotQueuedTask),
            "RUN_LIMIT_KEY_ON_END_HOOK_TARGET" => Some(Self::RunLimitKeyOnEndHookTarget),
            "WAIT_NEEDS_UNTIL" => Some(Self::WaitNeedsUntil),
            "WAIT_ALL_SIGNAL_NOT_EARLY" => Some(Self::WaitAllSignalNotEarly),
            "TIME_BEFORE_MINIMUM" => Some(Self::TimeBeforeMinimum),
            "TIME_NOT_WHOLE_MICROSECONDS" => Some(Self::TimeNotWholeMicroseconds),
            "DURATION_NOT_WHOLE_MICROSECONDS" => Some(Self::DurationNotWholeMicroseconds),
            "SIGNAL_NAME_RESERVED" => Some(Self::SignalNameReserved),
            "WINDOW_ENDS_BEFORE_START" => Some(Self::WindowEndsBeforeStart),
            "BATCH_EMPTY" => Some(Self::BatchEmpty),
            "QUEUE_NAME_INVALID" => Some(Self::QueueNameInvalid),
            "CALL_STORAGE_MISMATCH" => Some(Self::CallStorageMismatch),
            "INPUT_NOT_JSON" => Some(Self::InputNotJson),
            "ID_GENERATION_FAILED" => Some(Self::IdGenerationFailed),
            "TEXT_HAS_NUL" => Some(Self::TextHasNul),
            "SIGNAL_MATCH_KEY_MISSING" => Some(Self::SignalMatchKeyMissing),
            "SIGNAL_MATCH_KEY_NOT_TAKEN" => Some(Self::SignalMatchKeyNotTaken),
            _ => None,
        }
    }
}

impl_str_code_boilerplate!(InvalidCallCode, "InvalidCallCode");

// ---------------------------------------------------------------------------
// 9. RetryCondition (10 variants)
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
    SameCallReadsTheState,
    ReconcileByIds,
    AfterCallerTransactionRestart,
}

impl RetryCondition {
    pub const ALL: [Self; 10] = [
        Self::AfterCallChange,
        Self::Never,
        Self::AfterDeploymentChange,
        Self::Later,
        Self::AfterTargetStateChange,
        Self::OnlyAsRepeat,
        Self::SameCallAgain,
        Self::SameCallReadsTheState,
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
            Self::SameCallReadsTheState => "SAME_CALL_READS_THE_STATE",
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
            "SAME_CALL_READS_THE_STATE" => Some(Self::SameCallReadsTheState),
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

/// How a run ended (`perennial_task_run_ends.outcome`, `perennial_idempotency_keys.end_kind`).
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
    /// A run that had a run limit ended, and its place is free.
    PlaceReleased,
}

impl LimitPlace {
    pub const ALL: [Self; 5] = [
        Self::NoRunLimit,
        Self::HoldsPlace,
        Self::WaitsForPlace,
        Self::ArrivesWhenDue,
        Self::PlaceReleased,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NoRunLimit => "NO_RUN_LIMIT",
            Self::HoldsPlace => "HOLDS_PLACE",
            Self::WaitsForPlace => "WAITS_FOR_PLACE",
            Self::ArrivesWhenDue => "ARRIVES_WHEN_DUE",
            Self::PlaceReleased => "PLACE_RELEASED",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "NO_RUN_LIMIT" => Some(Self::NoRunLimit),
            "HOLDS_PLACE" => Some(Self::HoldsPlace),
            "WAITS_FOR_PLACE" => Some(Self::WaitsForPlace),
            "ARRIVES_WHEN_DUE" => Some(Self::ArrivesWhenDue),
            "PLACE_RELEASED" => Some(Self::PlaceReleased),
            _ => None,
        }
    }
}

impl_str_code_boilerplate!(LimitPlace, "LimitPlace");

// ---------------------------------------------------------------------------
// 13. AttemptEndedBy (9 variants, DB smallint 1..=9)
// ---------------------------------------------------------------------------

/// Which writer/path ended a task run (`perennial_task_run_ends.ended_by`).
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
    /// A claim that could not read the stored record of the run ended it. No
    /// attempt began.
    TaskRunRecordUnreadable,
    /// A claim whose begin the database refused for a value of the run's own row
    /// ended it. No attempt began.
    TaskRunBeginRefused,
}

impl AttemptEndedBy {
    pub const ALL: [Self; 10] = [
        Self::Worker,
        Self::Recovery,
        Self::TaskRunCancel,
        Self::WorkflowRunEnding,
        Self::DeadlineExpiry,
        Self::StoppedByWorkflowCode,
        Self::TaskRunCancelByRun,
        Self::RefusedByRunLimit,
        Self::TaskRunRecordUnreadable,
        Self::TaskRunBeginRefused,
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
            Self::TaskRunRecordUnreadable => "TASK_RUN_RECORD_UNREADABLE",
            Self::TaskRunBeginRefused => "TASK_RUN_BEGIN_REFUSED",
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
            "TASK_RUN_RECORD_UNREADABLE" => Some(Self::TaskRunRecordUnreadable),
            "TASK_RUN_BEGIN_REFUSED" => Some(Self::TaskRunBeginRefused),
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
            Self::TaskRunRecordUnreadable => 9,
            Self::TaskRunBeginRefused => 10,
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
            9 => Some(Self::TaskRunRecordUnreadable),
            10 => Some(Self::TaskRunBeginRefused),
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

    /// Who wrote the attempt's end in the public API: its worker, or recovery.
    pub const fn ended_by(self) -> EndedBy {
        match self {
            Self::Worker => EndedBy::Worker,
            Self::Recovery
            | Self::TaskRunCancel
            | Self::WorkflowRunEnding
            | Self::DeadlineExpiry
            | Self::StoppedByWorkflowCode
            | Self::TaskRunCancelByRun
            | Self::RefusedByRunLimit
            | Self::TaskRunRecordUnreadable
            | Self::TaskRunBeginRefused => EndedBy::Recovery,
        }
    }
}

impl_str_code_boilerplate!(AttemptEndedBy, "AttemptEndedBy");

/// Who wrote an attempt's end in the public API: its worker, or recovery (the
/// reaper, a cancel or deadline path, or the next wake-up).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum EndedBy {
    Worker,
    Recovery,
}

impl EndedBy {
    pub const ALL: [Self; 2] = [Self::Worker, Self::Recovery];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Worker => "WORKER",
            Self::Recovery => "RECOVERY",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "WORKER" => Some(Self::Worker),
            "RECOVERY" => Some(Self::Recovery),
            _ => None,
        }
    }
}

impl_str_code_boilerplate!(EndedBy, "EndedBy");

// ---------------------------------------------------------------------------
// 14. SeatEndCode (32 variants, DB smallint 1..=32)
// ---------------------------------------------------------------------------

/// How a seat occupant (attempt or wake-up) ended on its seat (`ended_how`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SeatEndCode {
    /// The run waits, and only an event starts its next wake-up. Its deadline can
    /// still end it.
    Suspended,
    /// The run waits, and its next wake-up is due at a time that this one gave.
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
    /// A database call of the wake-up failed for a cause that can clear. The
    /// wake-up is due again after a delay that grows with each failure in a row,
    /// and nobody is blamed.
    DatabaseCallFailed,
    /// The end of an inline step was not written, because a database call of
    /// its wake-up failed.
    InlineStepStoppedByDatabaseFailure,
    /// The database refused a statement of the wake-up for a cause that stays.
    /// The refused transaction writes nothing. The run is due again after a delay
    /// that grows with each failure in a row. This end counts toward
    /// `wake_up_crash_limit`. At the limit the run is quarantined with this
    /// reason.
    DatabaseStatementRefused,
    /// A stored record of the run, or an answer of the database, broke the
    /// contract of its reader. The transaction that met it writes nothing. The run
    /// is due again after a delay that grows with each failure in a row. This end
    /// counts toward `wake_up_crash_limit`. At the limit the run is quarantined
    /// with this reason.
    RecordUnreadable,
    /// The value codec of the app failed on the value that ends the run: its
    /// output, or the data of its error. The run does not end, and it is due again
    /// after the longest delay of a failed wake-up, because a key service can be
    /// away for a while. This end counts toward `wake_up_crash_limit`. At the limit
    /// the run is quarantined with this reason.
    ResultRefusedByValueCodec,
    /// The database showed the attempt or the wake-up begun, and its worker lived and did not hold
    /// it: a failover lost the record of its end.
    NotHeldByWorker,
    /// The occupant was alone in a fresh child process, and the child went
    /// above its memory limit and ended itself (exit code 81). The occupant is
    /// blamed, as for [`Self::CrashedAloneInFreshChildProcess`].
    MemoryLimitAloneInFreshChildProcess,
}

impl SeatEndCode {
    pub const ALL: [Self; 32] = [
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
        Self::DatabaseCallFailed,
        Self::InlineStepStoppedByDatabaseFailure,
        Self::DatabaseStatementRefused,
        Self::RecordUnreadable,
        Self::ResultRefusedByValueCodec,
        Self::NotHeldByWorker,
        Self::MemoryLimitAloneInFreshChildProcess,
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
            Self::DatabaseCallFailed => "DATABASE_CALL_FAILED",
            Self::InlineStepStoppedByDatabaseFailure => "INLINE_STEP_STOPPED_BY_DATABASE_FAILURE",
            Self::DatabaseStatementRefused => "DATABASE_STATEMENT_REFUSED",
            Self::RecordUnreadable => "RECORD_UNREADABLE",
            Self::ResultRefusedByValueCodec => "RESULT_REFUSED_BY_VALUE_CODEC",
            Self::NotHeldByWorker => "NOT_HELD_BY_WORKER",
            Self::MemoryLimitAloneInFreshChildProcess => {
                "MEMORY_LIMIT_ALONE_IN_FRESH_CHILD_PROCESS"
            }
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
            "DATABASE_CALL_FAILED" => Some(Self::DatabaseCallFailed),
            "INLINE_STEP_STOPPED_BY_DATABASE_FAILURE" => {
                Some(Self::InlineStepStoppedByDatabaseFailure)
            }
            "DATABASE_STATEMENT_REFUSED" => Some(Self::DatabaseStatementRefused),
            "RECORD_UNREADABLE" => Some(Self::RecordUnreadable),
            "RESULT_REFUSED_BY_VALUE_CODEC" => Some(Self::ResultRefusedByValueCodec),
            "NOT_HELD_BY_WORKER" => Some(Self::NotHeldByWorker),
            "MEMORY_LIMIT_ALONE_IN_FRESH_CHILD_PROCESS" => {
                Some(Self::MemoryLimitAloneInFreshChildProcess)
            }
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
            Self::DatabaseCallFailed => 26,
            Self::InlineStepStoppedByDatabaseFailure => 27,
            Self::DatabaseStatementRefused => 28,
            Self::RecordUnreadable => 29,
            Self::ResultRefusedByValueCodec => 30,
            Self::NotHeldByWorker => 31,
            Self::MemoryLimitAloneInFreshChildProcess => 32,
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
            26 => Some(Self::DatabaseCallFailed),
            27 => Some(Self::InlineStepStoppedByDatabaseFailure),
            28 => Some(Self::DatabaseStatementRefused),
            29 => Some(Self::RecordUnreadable),
            30 => Some(Self::ResultRefusedByValueCodec),
            31 => Some(Self::NotHeldByWorker),
            32 => Some(Self::MemoryLimitAloneInFreshChildProcess),
            _ => None,
        }
    }

    /// Valid for `perennial_task_run_ends.ended_how` (codes 7..=14, 16, 19..=25, 27, 31, 32).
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
                | Self::InlineStepStoppedByDatabaseFailure
                | Self::NotHeldByWorker
                | Self::MemoryLimitAloneInFreshChildProcess
        )
    }

    /// Valid for `perennial_task_run_superseded_attempts.ended_how` (attempt codes
    /// excluding 20 `StoppedAtStopRequest` and 23 `StoredInputUnreadable`).
    pub const fn is_superseded_attempt_code(self) -> bool {
        self.is_attempt_code()
            && !matches!(
                self,
                Self::StoppedAtStopRequest | Self::StoredInputUnreadable
            )
    }

    /// Valid for `perennial_workflow_run_wake_ups.ended_how` (codes 1..=18, 21, 24..=26,
    /// 28, 29, 30, 31, 32).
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
                | Self::DatabaseCallFailed
                | Self::DatabaseStatementRefused
                | Self::RecordUnreadable
                | Self::ResultRefusedByValueCodec
                | Self::NotHeldByWorker
                | Self::MemoryLimitAloneInFreshChildProcess
        )
    }

    /// Whether this seat end counts as a blamed culprit verdict (codes 8, 9, 13, 14,
    /// 32 on wake-ups; see [`Self::is_blamed_attempt`] for attempts). A blamed wake-up
    /// moves its run to the `ISOLATED` route. Codes 28, 29 and 30 count toward
    /// `wake_up_crash_limit` too, but no child process is their culprit, so they
    /// are not blamed.
    pub const fn is_blamed(self) -> bool {
        matches!(
            self,
            Self::CrashedAloneInFreshChildProcess
                | Self::TimeLimitAloneInOwnCode
                | Self::BlockedSharedEventLoop
                | Self::StuckChildKilled
                | Self::MemoryLimitAloneInFreshChildProcess
        )
    }

    /// Whether an attempt ending with this code is blamed as the culprit and
    /// routed to `ISOLATED` for the rest of its task run (codes 8, 13, 14, 32).
    pub const fn is_blamed_attempt(self) -> bool {
        matches!(
            self,
            Self::CrashedAloneInFreshChildProcess
                | Self::BlockedSharedEventLoop
                | Self::StuckChildKilled
                | Self::MemoryLimitAloneInFreshChildProcess
        )
    }

    /// Whether database CHECK constraints require `exit_kind IS NOT NULL`.
    pub const fn requires_exit_facts(self) -> bool {
        matches!(
            self,
            Self::WorkerShutdownDrainBound
                | Self::CrashedAloneInFreshChildProcess
                | Self::MemoryLimitAloneInFreshChildProcess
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

    /// Whether database CHECK constraints allow `exit_kind IS NOT NULL`: the
    /// codes that require it, 20 (an isolated seat killed after its cancel
    /// grace), and 9 and 17 (an occupant past its own time limit or timeout
    /// when its child was killed).
    pub const fn allows_exit_facts(self) -> bool {
        self.requires_exit_facts()
            || matches!(
                self,
                Self::StoppedAtStopRequest
                    | Self::TimeLimitAloneInOwnCode
                    | Self::TimeLimitOnSharedSeat
            )
    }

    /// Built-in failure code written by the engine for this attempt seat end,
    /// when applicable.
    pub const fn attempt_built_in_code(self) -> Option<BuiltInCode> {
        match self {
            Self::WorkerShutdownDrainBound => Some(BuiltInCode::AttemptLostAtWorkerShutdown),
            Self::CrashedAloneInFreshChildProcess => {
                Some(BuiltInCode::AttemptCrashedItsChildProcess)
            }
            Self::MemoryLimitAloneInFreshChildProcess => {
                Some(BuiltInCode::AttemptPassedChildMemoryLimit)
            }
            Self::TimeLimitAloneInOwnCode => Some(BuiltInCode::TaskTimeout),
            Self::WorkerLost => Some(BuiltInCode::AttemptLostWithWorker),
            Self::NotHeldByWorker => Some(BuiltInCode::AttemptLostNotHeldByWorker),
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
            Self::InlineStepStoppedByDatabaseFailure => {
                Some(BuiltInCode::InlineStepStoppedByDatabaseFailure)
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
            | Self::DatabaseCallFailed
            | Self::DatabaseStatementRefused
            | Self::RecordUnreadable
            | Self::ResultRefusedByValueCodec
            | Self::BodyEnded
            | Self::StoppedAtStopRequest => None,
        }
    }
}

impl_str_code_boilerplate!(SeatEndCode, "SeatEndCode");

/// How a workflow wake-up ended: the seat end codes that a wake-up can
/// hold (`perennial_workflow_run_wake_ups.ended_how`). It is a [`SeatEndCode`]
/// that no attempt ends with: the codes of a body that ended, a stop request,
/// an unreadable input and an inline step stopped by the time limit or by a
/// database failure belong to attempts only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WakeUpEndCode {
    /// The run waits, and only an event starts its next wake-up. Its deadline can
    /// still end it.
    Suspended,
    /// The run waits, and its next wake-up is due at a time that this one gave.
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
    KilledAsNeighbourOfStuckOccupant,
    SeatOccupantLeaseExpired,
    SeatDefect,
    /// A database call of the wake-up failed for a cause that can clear. The
    /// wake-up is due again after a delay that grows with each failure in a row,
    /// and nobody is blamed.
    DatabaseCallFailed,
    /// The database refused a statement of the wake-up for a cause that stays.
    /// The refused transaction writes nothing. The run is due again after a delay
    /// that grows with each failure in a row. This end counts toward
    /// `wake_up_crash_limit`. At the limit the run is quarantined with this
    /// reason.
    DatabaseStatementRefused,
    /// A stored record of the run, or an answer of the database, broke the
    /// contract of its reader. The transaction that met it writes nothing. The run
    /// is due again after a delay that grows with each failure in a row. This end
    /// counts toward `wake_up_crash_limit`. At the limit the run is quarantined
    /// with this reason.
    RecordUnreadable,
    /// The value codec of the app failed on the value that ends the run: its
    /// output, or the data of its error. The run does not end, and it is due again
    /// after the longest delay of a failed wake-up, because a key service can be
    /// away for a while. This end counts toward `wake_up_crash_limit`. At the limit
    /// the run is quarantined with this reason.
    ResultRefusedByValueCodec,
    /// The database showed the wake-up begun, and its worker lived and did not hold
    /// it: a failover lost the record of its end.
    NotHeldByWorker,
    /// The wake-up was alone in a fresh child process, and the child went above
    /// its memory limit and ended itself. The wake-up is blamed.
    MemoryLimitAloneInFreshChildProcess,
}

impl WakeUpEndCode {
    pub const ALL: [Self; 27] = [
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
        Self::KilledAsNeighbourOfStuckOccupant,
        Self::SeatOccupantLeaseExpired,
        Self::SeatDefect,
        Self::DatabaseCallFailed,
        Self::DatabaseStatementRefused,
        Self::RecordUnreadable,
        Self::ResultRefusedByValueCodec,
        Self::NotHeldByWorker,
        Self::MemoryLimitAloneInFreshChildProcess,
    ];

    /// The seat end code of this wake-up end code.
    pub const fn seat_end(self) -> SeatEndCode {
        match self {
            Self::Suspended => SeatEndCode::Suspended,
            Self::ReArmed => SeatEndCode::ReArmed,
            Self::Yielded => SeatEndCode::Yielded,
            Self::WorkflowRunEnded => SeatEndCode::WorkflowRunEnded,
            Self::QuarantinedWorkflowRun => SeatEndCode::QuarantinedWorkflowRun,
            Self::NewSegment => SeatEndCode::NewSegment,
            Self::WorkerShutdownDrainBound => SeatEndCode::WorkerShutdownDrainBound,
            Self::CrashedAloneInFreshChildProcess => SeatEndCode::CrashedAloneInFreshChildProcess,
            Self::TimeLimitAloneInOwnCode => SeatEndCode::TimeLimitAloneInOwnCode,
            Self::WorkerLost => SeatEndCode::WorkerLost,
            Self::LostWithSharedChildProcess => SeatEndCode::LostWithSharedChildProcess,
            Self::KilledAsNeighbourOfBlockedLoop => SeatEndCode::KilledAsNeighbourOfBlockedLoop,
            Self::BlockedSharedEventLoop => SeatEndCode::BlockedSharedEventLoop,
            Self::StuckChildKilled => SeatEndCode::StuckChildKilled,
            Self::EndNotRecorded => SeatEndCode::EndNotRecorded,
            Self::LostInReusedChildProcess => SeatEndCode::LostInReusedChildProcess,
            Self::TimeLimitOnSharedSeat => SeatEndCode::TimeLimitOnSharedSeat,
            Self::TimeLimitInDatabaseCall => SeatEndCode::TimeLimitInDatabaseCall,
            Self::KilledAsNeighbourOfStuckOccupant => SeatEndCode::KilledAsNeighbourOfStuckOccupant,
            Self::SeatOccupantLeaseExpired => SeatEndCode::SeatOccupantLeaseExpired,
            Self::SeatDefect => SeatEndCode::SeatDefect,
            Self::DatabaseCallFailed => SeatEndCode::DatabaseCallFailed,
            Self::DatabaseStatementRefused => SeatEndCode::DatabaseStatementRefused,
            Self::RecordUnreadable => SeatEndCode::RecordUnreadable,
            Self::ResultRefusedByValueCodec => SeatEndCode::ResultRefusedByValueCodec,
            Self::NotHeldByWorker => SeatEndCode::NotHeldByWorker,
            Self::MemoryLimitAloneInFreshChildProcess => {
                SeatEndCode::MemoryLimitAloneInFreshChildProcess
            }
        }
    }

    /// The wake-up end code of `seat_end`. `None`: the code ends attempts only.
    pub const fn of_seat_end(seat_end: SeatEndCode) -> Option<Self> {
        match seat_end {
            SeatEndCode::Suspended => Some(Self::Suspended),
            SeatEndCode::ReArmed => Some(Self::ReArmed),
            SeatEndCode::Yielded => Some(Self::Yielded),
            SeatEndCode::WorkflowRunEnded => Some(Self::WorkflowRunEnded),
            SeatEndCode::QuarantinedWorkflowRun => Some(Self::QuarantinedWorkflowRun),
            SeatEndCode::NewSegment => Some(Self::NewSegment),
            SeatEndCode::WorkerShutdownDrainBound => Some(Self::WorkerShutdownDrainBound),
            SeatEndCode::CrashedAloneInFreshChildProcess => {
                Some(Self::CrashedAloneInFreshChildProcess)
            }
            SeatEndCode::TimeLimitAloneInOwnCode => Some(Self::TimeLimitAloneInOwnCode),
            SeatEndCode::WorkerLost => Some(Self::WorkerLost),
            SeatEndCode::LostWithSharedChildProcess => Some(Self::LostWithSharedChildProcess),
            SeatEndCode::KilledAsNeighbourOfBlockedLoop => {
                Some(Self::KilledAsNeighbourOfBlockedLoop)
            }
            SeatEndCode::BlockedSharedEventLoop => Some(Self::BlockedSharedEventLoop),
            SeatEndCode::StuckChildKilled => Some(Self::StuckChildKilled),
            SeatEndCode::EndNotRecorded => Some(Self::EndNotRecorded),
            SeatEndCode::LostInReusedChildProcess => Some(Self::LostInReusedChildProcess),
            SeatEndCode::TimeLimitOnSharedSeat => Some(Self::TimeLimitOnSharedSeat),
            SeatEndCode::TimeLimitInDatabaseCall => Some(Self::TimeLimitInDatabaseCall),
            SeatEndCode::KilledAsNeighbourOfStuckOccupant => {
                Some(Self::KilledAsNeighbourOfStuckOccupant)
            }
            SeatEndCode::SeatOccupantLeaseExpired => Some(Self::SeatOccupantLeaseExpired),
            SeatEndCode::SeatDefect => Some(Self::SeatDefect),
            SeatEndCode::DatabaseCallFailed => Some(Self::DatabaseCallFailed),
            SeatEndCode::DatabaseStatementRefused => Some(Self::DatabaseStatementRefused),
            SeatEndCode::RecordUnreadable => Some(Self::RecordUnreadable),
            SeatEndCode::ResultRefusedByValueCodec => Some(Self::ResultRefusedByValueCodec),
            SeatEndCode::NotHeldByWorker => Some(Self::NotHeldByWorker),
            SeatEndCode::MemoryLimitAloneInFreshChildProcess => {
                Some(Self::MemoryLimitAloneInFreshChildProcess)
            }
            SeatEndCode::BodyEnded
            | SeatEndCode::StoppedAtStopRequest
            | SeatEndCode::InlineStepStoppedByWakeUpTimeLimit
            | SeatEndCode::InlineStepStoppedByDatabaseFailure
            | SeatEndCode::StoredInputUnreadable => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        self.seat_end().as_str()
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        SeatEndCode::from_str_code(raw).and_then(Self::of_seat_end)
    }

    pub const fn to_db_code(self) -> i16 {
        self.seat_end().to_db_code()
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match SeatEndCode::from_db_code(code) {
            Some(seat_end) => Self::of_seat_end(seat_end),
            None => None,
        }
    }
}

impl_str_code_boilerplate!(WakeUpEndCode, "WakeUpEndCode");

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

// ---------------------------------------------------------------------------
// 16. WorkflowCommand (7 variants)
// ---------------------------------------------------------------------------

/// Commands that can be issued against a workflow run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkflowCommand {
    Pause,
    Resume,
    Unblock,
    Fail,
    Cancel,
    RequestEnd,
    MoveToVersion,
}

impl WorkflowCommand {
    pub const ALL: [Self; 7] = [
        Self::Pause,
        Self::Resume,
        Self::Unblock,
        Self::Fail,
        Self::Cancel,
        Self::RequestEnd,
        Self::MoveToVersion,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pause => "PAUSE",
            Self::Resume => "RESUME",
            Self::Unblock => "UNBLOCK",
            Self::Fail => "FAIL",
            Self::Cancel => "CANCEL",
            Self::RequestEnd => "REQUEST_END",
            Self::MoveToVersion => "MOVE_TO_VERSION",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "PAUSE" => Some(Self::Pause),
            "RESUME" => Some(Self::Resume),
            "UNBLOCK" => Some(Self::Unblock),
            "FAIL" => Some(Self::Fail),
            "CANCEL" => Some(Self::Cancel),
            "REQUEST_END" => Some(Self::RequestEnd),
            "MOVE_TO_VERSION" => Some(Self::MoveToVersion),
            _ => None,
        }
    }
}

impl_str_code_boilerplate!(WorkflowCommand, "WorkflowCommand");

// ---------------------------------------------------------------------------
// 17. WorkflowRunStateCode (7 public API variants)
// ---------------------------------------------------------------------------

/// Public lifecycle state of a workflow run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkflowRunStateCode {
    Active,
    Paused,
    Quarantined,
    QuarantinedWhilePaused,
    Ending,
    QuarantinedWhileEnding,
    Ended,
}

impl WorkflowRunStateCode {
    pub const ALL: [Self; 7] = [
        Self::Active,
        Self::Paused,
        Self::Quarantined,
        Self::QuarantinedWhilePaused,
        Self::Ending,
        Self::QuarantinedWhileEnding,
        Self::Ended,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "ACTIVE",
            Self::Paused => "PAUSED",
            Self::Quarantined => "QUARANTINED",
            Self::QuarantinedWhilePaused => "QUARANTINED_WHILE_PAUSED",
            Self::Ending => "ENDING",
            Self::QuarantinedWhileEnding => "QUARANTINED_WHILE_ENDING",
            Self::Ended => "ENDED",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "ACTIVE" => Some(Self::Active),
            "PAUSED" => Some(Self::Paused),
            "QUARANTINED" => Some(Self::Quarantined),
            "QUARANTINED_WHILE_PAUSED" => Some(Self::QuarantinedWhilePaused),
            "ENDING" => Some(Self::Ending),
            "QUARANTINED_WHILE_ENDING" => Some(Self::QuarantinedWhileEnding),
            "ENDED" => Some(Self::Ended),
            _ => None,
        }
    }

    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Ended)
    }

    /// Commands accepted by a workflow run in this state (form-specific commands
    /// such as `RequestEnd` and `MoveToVersion` apply to durable functions only).
    /// Pause only in active; resume in paused and quarantined while paused;
    /// unblock in the three quarantined states; fail in every state that allows
    /// cancel and does not end yet (active, paused, quarantined, quarantined
    /// while paused); request end in active only; move to version in active,
    /// paused, quarantined and quarantined while paused; cancel in every open
    /// state.
    pub const fn allowed_commands(self, is_durable_function: bool) -> &'static [WorkflowCommand] {
        match (self, is_durable_function) {
            (Self::Active, true) => &[
                WorkflowCommand::Pause,
                WorkflowCommand::Fail,
                WorkflowCommand::Cancel,
                WorkflowCommand::RequestEnd,
                WorkflowCommand::MoveToVersion,
            ],
            (Self::Active, false) => &[
                WorkflowCommand::Pause,
                WorkflowCommand::Fail,
                WorkflowCommand::Cancel,
            ],
            (Self::Paused, true) => &[
                WorkflowCommand::Resume,
                WorkflowCommand::Fail,
                WorkflowCommand::Cancel,
                WorkflowCommand::MoveToVersion,
            ],
            (Self::Paused, false) => &[
                WorkflowCommand::Resume,
                WorkflowCommand::Fail,
                WorkflowCommand::Cancel,
            ],
            (Self::Quarantined, true) => &[
                WorkflowCommand::Unblock,
                WorkflowCommand::Fail,
                WorkflowCommand::Cancel,
                WorkflowCommand::MoveToVersion,
            ],
            (Self::Quarantined, false) => &[
                WorkflowCommand::Unblock,
                WorkflowCommand::Fail,
                WorkflowCommand::Cancel,
            ],
            (Self::QuarantinedWhilePaused, true) => &[
                WorkflowCommand::Unblock,
                WorkflowCommand::Resume,
                WorkflowCommand::Fail,
                WorkflowCommand::Cancel,
                WorkflowCommand::MoveToVersion,
            ],
            (Self::QuarantinedWhilePaused, false) => &[
                WorkflowCommand::Unblock,
                WorkflowCommand::Resume,
                WorkflowCommand::Fail,
                WorkflowCommand::Cancel,
            ],
            (Self::Ending, _) => &[WorkflowCommand::Cancel],
            (Self::QuarantinedWhileEnding, _) => {
                &[WorkflowCommand::Unblock, WorkflowCommand::Cancel]
            }
            (Self::Ended, _) => &[],
        }
    }
}

impl_str_code_boilerplate!(WorkflowRunStateCode, "WorkflowRunStateCode");

// ---------------------------------------------------------------------------
// 18. WorkflowRunState (10 variants, DB smallint 1..=10)
// ---------------------------------------------------------------------------

/// Stored workflow run state (`perennial_workflow_runs.state`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkflowRunState {
    Active,
    Paused,
    Quarantined,
    Ending,
    QuarantinedWhileEnding,
    QuarantinedWhilePaused,
    Completed,
    Failed,
    Cancelled,
    Expired,
}

impl WorkflowRunState {
    pub const ALL: [Self; 10] = [
        Self::Active,
        Self::Paused,
        Self::Quarantined,
        Self::Ending,
        Self::QuarantinedWhileEnding,
        Self::QuarantinedWhilePaused,
        Self::Completed,
        Self::Failed,
        Self::Cancelled,
        Self::Expired,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "ACTIVE",
            Self::Paused => "PAUSED",
            Self::Quarantined => "QUARANTINED",
            Self::Ending => "ENDING",
            Self::QuarantinedWhileEnding => "QUARANTINED_WHILE_ENDING",
            Self::QuarantinedWhilePaused => "QUARANTINED_WHILE_PAUSED",
            Self::Completed => "COMPLETED",
            Self::Failed => "FAILED",
            Self::Cancelled => "CANCELLED",
            Self::Expired => "EXPIRED",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "ACTIVE" => Some(Self::Active),
            "PAUSED" => Some(Self::Paused),
            "QUARANTINED" => Some(Self::Quarantined),
            "ENDING" => Some(Self::Ending),
            "QUARANTINED_WHILE_ENDING" => Some(Self::QuarantinedWhileEnding),
            "QUARANTINED_WHILE_PAUSED" => Some(Self::QuarantinedWhilePaused),
            "COMPLETED" => Some(Self::Completed),
            "FAILED" => Some(Self::Failed),
            "CANCELLED" => Some(Self::Cancelled),
            "EXPIRED" => Some(Self::Expired),
            _ => None,
        }
    }

    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::Active => 1,
            Self::Paused => 2,
            Self::Quarantined => 3,
            Self::Ending => 4,
            Self::QuarantinedWhileEnding => 5,
            Self::QuarantinedWhilePaused => 6,
            Self::Completed => 7,
            Self::Failed => 8,
            Self::Cancelled => 9,
            Self::Expired => 10,
        }
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::Active),
            2 => Some(Self::Paused),
            3 => Some(Self::Quarantined),
            4 => Some(Self::Ending),
            5 => Some(Self::QuarantinedWhileEnding),
            6 => Some(Self::QuarantinedWhilePaused),
            7 => Some(Self::Completed),
            8 => Some(Self::Failed),
            9 => Some(Self::Cancelled),
            10 => Some(Self::Expired),
            _ => None,
        }
    }

    pub const fn state_code(self) -> WorkflowRunStateCode {
        match self {
            Self::Active => WorkflowRunStateCode::Active,
            Self::Paused => WorkflowRunStateCode::Paused,
            Self::Quarantined => WorkflowRunStateCode::Quarantined,
            Self::Ending => WorkflowRunStateCode::Ending,
            Self::QuarantinedWhileEnding => WorkflowRunStateCode::QuarantinedWhileEnding,
            Self::QuarantinedWhilePaused => WorkflowRunStateCode::QuarantinedWhilePaused,
            Self::Completed | Self::Failed | Self::Cancelled | Self::Expired => {
                WorkflowRunStateCode::Ended
            }
        }
    }

    pub const fn end_kind(self) -> Option<RunEndKind> {
        match self {
            Self::Completed => Some(RunEndKind::Completed),
            Self::Failed => Some(RunEndKind::Failed),
            Self::Cancelled => Some(RunEndKind::Cancelled),
            Self::Expired => Some(RunEndKind::DeadlinePassed),
            Self::Active
            | Self::Paused
            | Self::Quarantined
            | Self::Ending
            | Self::QuarantinedWhileEnding
            | Self::QuarantinedWhilePaused => None,
        }
    }

    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Failed | Self::Cancelled | Self::Expired
        )
    }

    pub const fn is_paused(self) -> bool {
        matches!(self, Self::Paused | Self::QuarantinedWhilePaused)
    }

    pub const fn is_quarantined(self) -> bool {
        matches!(
            self,
            Self::Quarantined | Self::QuarantinedWhileEnding | Self::QuarantinedWhilePaused
        )
    }
}

impl_str_code_boilerplate!(WorkflowRunState, "WorkflowRunState");

// ---------------------------------------------------------------------------
// 19. PauseReason (3 variants, DB smallint 1..=3)
// ---------------------------------------------------------------------------

/// Why a workflow run is paused (`perennial_workflow_runs.pause_reason`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PauseReason {
    Operator,
    Run,
    Parent,
}

impl PauseReason {
    pub const ALL: [Self; 3] = [Self::Operator, Self::Run, Self::Parent];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Operator => "OPERATOR",
            Self::Run => "RUN",
            Self::Parent => "PARENT",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "OPERATOR" => Some(Self::Operator),
            "RUN" => Some(Self::Run),
            "PARENT" => Some(Self::Parent),
            _ => None,
        }
    }

    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::Operator => 1,
            Self::Run => 2,
            Self::Parent => 3,
        }
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::Operator),
            2 => Some(Self::Run),
            3 => Some(Self::Parent),
            _ => None,
        }
    }
}

impl_str_code_boilerplate!(PauseReason, "PauseReason");

// ---------------------------------------------------------------------------
// 20. WorkflowOrigin (6 variants, DB smallint 1..=6)
// ---------------------------------------------------------------------------

/// How a workflow run was started (`perennial_workflow_runs.origin`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkflowOrigin {
    CallerStart,
    ScheduleFire,
    ChildStart,
    Rerun,
    DurableStart,
    EndHook,
    StartedByTaskRun,
}

impl WorkflowOrigin {
    pub const ALL: [Self; 7] = [
        Self::CallerStart,
        Self::ScheduleFire,
        Self::ChildStart,
        Self::Rerun,
        Self::DurableStart,
        Self::EndHook,
        Self::StartedByTaskRun,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CallerStart => "CALLER_START",
            Self::ScheduleFire => "SCHEDULE_FIRE",
            Self::ChildStart => "CHILD_START",
            Self::Rerun => "RERUN",
            Self::DurableStart => "DURABLE_START",
            Self::EndHook => "END_HOOK",
            Self::StartedByTaskRun => "STARTED_BY_TASK_RUN",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "CALLER_START" => Some(Self::CallerStart),
            "SCHEDULE_FIRE" => Some(Self::ScheduleFire),
            "CHILD_START" => Some(Self::ChildStart),
            "RERUN" => Some(Self::Rerun),
            "DURABLE_START" => Some(Self::DurableStart),
            "END_HOOK" => Some(Self::EndHook),
            "STARTED_BY_TASK_RUN" => Some(Self::StartedByTaskRun),
            _ => None,
        }
    }

    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::CallerStart => 1,
            Self::ScheduleFire => 2,
            Self::ChildStart => 3,
            Self::Rerun => 4,
            Self::DurableStart => 5,
            Self::EndHook => 6,
            Self::StartedByTaskRun => 7,
        }
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::CallerStart),
            2 => Some(Self::ScheduleFire),
            3 => Some(Self::ChildStart),
            4 => Some(Self::Rerun),
            5 => Some(Self::DurableStart),
            6 => Some(Self::EndHook),
            7 => Some(Self::StartedByTaskRun),
            _ => None,
        }
    }
}

impl_str_code_boilerplate!(WorkflowOrigin, "WorkflowOrigin");

// ---------------------------------------------------------------------------
// 21. WakeUpQueueState (4 variants, DB smallint IN (1, 2, 6, 7))
// ---------------------------------------------------------------------------

/// Live state of an entry in `perennial_wake_up_queue`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WakeUpQueueState {
    Waiting,
    Claimed,
    WaitsForLimitPlace,
    ArrivesWhenDue,
}

impl WakeUpQueueState {
    pub const ALL: [Self; 4] = [
        Self::Waiting,
        Self::Claimed,
        Self::WaitsForLimitPlace,
        Self::ArrivesWhenDue,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Waiting => "WAITING",
            Self::Claimed => "CLAIMED",
            Self::WaitsForLimitPlace => "WAITS_FOR_LIMIT_PLACE",
            Self::ArrivesWhenDue => "ARRIVES_WHEN_DUE",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "WAITING" => Some(Self::Waiting),
            "CLAIMED" => Some(Self::Claimed),
            "WAITS_FOR_LIMIT_PLACE" => Some(Self::WaitsForLimitPlace),
            "ARRIVES_WHEN_DUE" => Some(Self::ArrivesWhenDue),
            _ => None,
        }
    }

    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::Waiting => 1,
            Self::Claimed => 2,
            Self::WaitsForLimitPlace => 6,
            Self::ArrivesWhenDue => 7,
        }
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::Waiting),
            2 => Some(Self::Claimed),
            6 => Some(Self::WaitsForLimitPlace),
            7 => Some(Self::ArrivesWhenDue),
            _ => None,
        }
    }
}

impl_str_code_boilerplate!(WakeUpQueueState, "WakeUpQueueState");

// ---------------------------------------------------------------------------
// 22. GraphBuildStage (2 variants, DB smallint IN (1, 2))
// ---------------------------------------------------------------------------

/// Build lifecycle stage of a graph workflow run (`perennial_workflow_runs.build_stage`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum GraphBuildStage {
    Built,
    AwaitingBuild,
}

impl GraphBuildStage {
    pub const ALL: [Self; 2] = [Self::Built, Self::AwaitingBuild];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Built => "BUILT",
            Self::AwaitingBuild => "AWAITING_BUILD",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "BUILT" => Some(Self::Built),
            "AWAITING_BUILD" => Some(Self::AwaitingBuild),
            _ => None,
        }
    }

    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::Built => 1,
            Self::AwaitingBuild => 2,
        }
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::Built),
            2 => Some(Self::AwaitingBuild),
            _ => None,
        }
    }
}

impl_str_code_boilerplate!(GraphBuildStage, "GraphBuildStage");

// ---------------------------------------------------------------------------
// 23. EndingTaskPolicy (2 variants, DB smallint IN (1, 2))
// ---------------------------------------------------------------------------

/// How open task steps are handled when a workflow enters ending (`ending_task_policy`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum EndingTaskPolicy {
    WaitingOrClaimedOnly,
    IncludeRunning,
}

impl EndingTaskPolicy {
    pub const ALL: [Self; 2] = [Self::WaitingOrClaimedOnly, Self::IncludeRunning];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WaitingOrClaimedOnly => "WAITING_OR_CLAIMED_ONLY",
            Self::IncludeRunning => "INCLUDE_RUNNING",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "WAITING_OR_CLAIMED_ONLY" => Some(Self::WaitingOrClaimedOnly),
            "INCLUDE_RUNNING" => Some(Self::IncludeRunning),
            _ => None,
        }
    }

    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::WaitingOrClaimedOnly => 1,
            Self::IncludeRunning => 2,
        }
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::WaitingOrClaimedOnly),
            2 => Some(Self::IncludeRunning),
            _ => None,
        }
    }
}

impl_str_code_boilerplate!(EndingTaskPolicy, "EndingTaskPolicy");

// ---------------------------------------------------------------------------
// 24. WorkflowEventKind (11 variants, DB smallint 1..=11)
// ---------------------------------------------------------------------------

/// Kind of a stored event in `perennial_workflow_run_events.kind`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkflowEventKind {
    StateChange,
    Quarantined,
    NonTaskStepChange,
    UnconsumedSignalAtEnd,
    DuplicateInboxDropped,
    ChildStepKeptRunning,
    NoStateChangeCommand,
    VersionMoveRefused,
    VersionMoved,
    EndHookNotStarted,
    SignalConsumed,
}

impl WorkflowEventKind {
    pub const ALL: [Self; 11] = [
        Self::StateChange,
        Self::Quarantined,
        Self::NonTaskStepChange,
        Self::UnconsumedSignalAtEnd,
        Self::DuplicateInboxDropped,
        Self::ChildStepKeptRunning,
        Self::NoStateChangeCommand,
        Self::VersionMoveRefused,
        Self::VersionMoved,
        Self::EndHookNotStarted,
        Self::SignalConsumed,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StateChange => "STATE_CHANGE",
            Self::Quarantined => "QUARANTINED",
            Self::NonTaskStepChange => "NON_TASK_STEP_CHANGE",
            Self::UnconsumedSignalAtEnd => "UNCONSUMED_SIGNAL_AT_END",
            Self::DuplicateInboxDropped => "DUPLICATE_INBOX_DROPPED",
            Self::ChildStepKeptRunning => "CHILD_STEP_KEPT_RUNNING",
            Self::NoStateChangeCommand => "NO_STATE_CHANGE_COMMAND",
            Self::VersionMoveRefused => "VERSION_MOVE_REFUSED",
            Self::VersionMoved => "VERSION_MOVED",
            Self::EndHookNotStarted => "END_HOOK_NOT_STARTED",
            Self::SignalConsumed => "SIGNAL_CONSUMED",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "STATE_CHANGE" => Some(Self::StateChange),
            "QUARANTINED" => Some(Self::Quarantined),
            "NON_TASK_STEP_CHANGE" => Some(Self::NonTaskStepChange),
            "UNCONSUMED_SIGNAL_AT_END" => Some(Self::UnconsumedSignalAtEnd),
            "DUPLICATE_INBOX_DROPPED" => Some(Self::DuplicateInboxDropped),
            "CHILD_STEP_KEPT_RUNNING" => Some(Self::ChildStepKeptRunning),
            "NO_STATE_CHANGE_COMMAND" => Some(Self::NoStateChangeCommand),
            "VERSION_MOVE_REFUSED" => Some(Self::VersionMoveRefused),
            "VERSION_MOVED" => Some(Self::VersionMoved),
            "END_HOOK_NOT_STARTED" => Some(Self::EndHookNotStarted),
            "SIGNAL_CONSUMED" => Some(Self::SignalConsumed),
            _ => None,
        }
    }

    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::StateChange => 1,
            Self::Quarantined => 2,
            Self::NonTaskStepChange => 3,
            Self::UnconsumedSignalAtEnd => 4,
            Self::DuplicateInboxDropped => 5,
            Self::ChildStepKeptRunning => 6,
            Self::NoStateChangeCommand => 7,
            Self::VersionMoveRefused => 8,
            Self::VersionMoved => 9,
            Self::EndHookNotStarted => 10,
            Self::SignalConsumed => 11,
        }
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::StateChange),
            2 => Some(Self::Quarantined),
            3 => Some(Self::NonTaskStepChange),
            4 => Some(Self::UnconsumedSignalAtEnd),
            5 => Some(Self::DuplicateInboxDropped),
            6 => Some(Self::ChildStepKeptRunning),
            7 => Some(Self::NoStateChangeCommand),
            8 => Some(Self::VersionMoveRefused),
            9 => Some(Self::VersionMoved),
            10 => Some(Self::EndHookNotStarted),
            11 => Some(Self::SignalConsumed),
            _ => None,
        }
    }
}

impl_str_code_boilerplate!(WorkflowEventKind, "WorkflowEventKind");

// ---------------------------------------------------------------------------
// 25. WorkflowStateChangeCause (25 variants, DB smallint 1..=25)
// ---------------------------------------------------------------------------

/// Cause code stored in `perennial_workflow_run_events.code` when `kind = 1`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkflowStateChangeCause {
    PausedByOperator,
    EndingByEndWindowWhileQueuePaused,
    PausedByParent,
    ResumedByOperator,
    ResumedByParent,
    UnblockedByRun,
    UnblockedByOperator,
    EndingByReturn,
    EndingByOperatorFail,
    EndingByOperatorCancel,
    EndingByParentCancel,
    ResumedByRun,
    EndingByDeadline,
    PausedByRun,
    EndingByRunFail,
    EndingByRunCancel,
    EndingByDeadlineWhileQueuePaused,
    Ended,
    EndingByEndWindow,
    EndingByCodeAfterEndRequest,
    EndingByDeadlineWaitingForLimitPlace,
    EndingByEndWindowWaitingForLimitPlace,
    RefusedByRunLimit,
    /// A cancel by an operator lifted the quarantine of a run that was
    /// quarantined while ending. The run goes on ending toward its intended end.
    QuarantineLiftedByOperatorCancel,
    /// A cancel by a run lifted the quarantine of a run that was quarantined
    /// while ending. The run goes on ending toward its intended end.
    QuarantineLiftedByRunCancel,
}

impl WorkflowStateChangeCause {
    pub const ALL: [Self; 25] = [
        Self::PausedByOperator,
        Self::EndingByEndWindowWhileQueuePaused,
        Self::PausedByParent,
        Self::ResumedByOperator,
        Self::ResumedByParent,
        Self::UnblockedByRun,
        Self::UnblockedByOperator,
        Self::EndingByReturn,
        Self::EndingByOperatorFail,
        Self::EndingByOperatorCancel,
        Self::EndingByParentCancel,
        Self::ResumedByRun,
        Self::EndingByDeadline,
        Self::PausedByRun,
        Self::EndingByRunFail,
        Self::EndingByRunCancel,
        Self::EndingByDeadlineWhileQueuePaused,
        Self::Ended,
        Self::EndingByEndWindow,
        Self::EndingByCodeAfterEndRequest,
        Self::EndingByDeadlineWaitingForLimitPlace,
        Self::EndingByEndWindowWaitingForLimitPlace,
        Self::RefusedByRunLimit,
        Self::QuarantineLiftedByOperatorCancel,
        Self::QuarantineLiftedByRunCancel,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PausedByOperator => "PAUSED_BY_OPERATOR",
            Self::EndingByEndWindowWhileQueuePaused => "ENDING_BY_END_WINDOW_WHILE_QUEUE_PAUSED",
            Self::PausedByParent => "PAUSED_BY_PARENT",
            Self::ResumedByOperator => "RESUMED_BY_OPERATOR",
            Self::ResumedByParent => "RESUMED_BY_PARENT",
            Self::UnblockedByRun => "UNBLOCKED_BY_RUN",
            Self::UnblockedByOperator => "UNBLOCKED_BY_OPERATOR",
            Self::EndingByReturn => "ENDING_BY_RETURN",
            Self::EndingByOperatorFail => "ENDING_BY_OPERATOR_FAIL",
            Self::EndingByOperatorCancel => "ENDING_BY_OPERATOR_CANCEL",
            Self::EndingByParentCancel => "ENDING_BY_PARENT_CANCEL",
            Self::ResumedByRun => "RESUMED_BY_RUN",
            Self::EndingByDeadline => "ENDING_BY_DEADLINE",
            Self::PausedByRun => "PAUSED_BY_RUN",
            Self::EndingByRunFail => "ENDING_BY_RUN_FAIL",
            Self::EndingByRunCancel => "ENDING_BY_RUN_CANCEL",
            Self::EndingByDeadlineWhileQueuePaused => "ENDING_BY_DEADLINE_WHILE_QUEUE_PAUSED",
            Self::Ended => "ENDED",
            Self::EndingByEndWindow => "ENDING_BY_END_WINDOW",
            Self::EndingByCodeAfterEndRequest => "ENDING_BY_CODE_AFTER_END_REQUEST",
            Self::EndingByDeadlineWaitingForLimitPlace => {
                "ENDING_BY_DEADLINE_WAITING_FOR_LIMIT_PLACE"
            }
            Self::EndingByEndWindowWaitingForLimitPlace => {
                "ENDING_BY_END_WINDOW_WAITING_FOR_LIMIT_PLACE"
            }
            Self::RefusedByRunLimit => "REFUSED_BY_RUN_LIMIT",
            Self::QuarantineLiftedByOperatorCancel => "QUARANTINE_LIFTED_BY_OPERATOR_CANCEL",
            Self::QuarantineLiftedByRunCancel => "QUARANTINE_LIFTED_BY_RUN_CANCEL",
        }
    }

    pub fn from_str_code(raw: &str) -> Option<Self> {
        match raw {
            "PAUSED_BY_OPERATOR" => Some(Self::PausedByOperator),
            "ENDING_BY_END_WINDOW_WHILE_QUEUE_PAUSED" => {
                Some(Self::EndingByEndWindowWhileQueuePaused)
            }
            "PAUSED_BY_PARENT" => Some(Self::PausedByParent),
            "RESUMED_BY_OPERATOR" => Some(Self::ResumedByOperator),
            "RESUMED_BY_PARENT" => Some(Self::ResumedByParent),
            "UNBLOCKED_BY_RUN" => Some(Self::UnblockedByRun),
            "UNBLOCKED_BY_OPERATOR" => Some(Self::UnblockedByOperator),
            "ENDING_BY_RETURN" => Some(Self::EndingByReturn),
            "ENDING_BY_OPERATOR_FAIL" => Some(Self::EndingByOperatorFail),
            "ENDING_BY_OPERATOR_CANCEL" => Some(Self::EndingByOperatorCancel),
            "ENDING_BY_PARENT_CANCEL" => Some(Self::EndingByParentCancel),
            "RESUMED_BY_RUN" => Some(Self::ResumedByRun),
            "ENDING_BY_DEADLINE" => Some(Self::EndingByDeadline),
            "PAUSED_BY_RUN" => Some(Self::PausedByRun),
            "ENDING_BY_RUN_FAIL" => Some(Self::EndingByRunFail),
            "ENDING_BY_RUN_CANCEL" => Some(Self::EndingByRunCancel),
            "ENDING_BY_DEADLINE_WHILE_QUEUE_PAUSED" => Some(Self::EndingByDeadlineWhileQueuePaused),
            "ENDED" => Some(Self::Ended),
            "ENDING_BY_END_WINDOW" => Some(Self::EndingByEndWindow),
            "ENDING_BY_CODE_AFTER_END_REQUEST" => Some(Self::EndingByCodeAfterEndRequest),
            "ENDING_BY_DEADLINE_WAITING_FOR_LIMIT_PLACE" => {
                Some(Self::EndingByDeadlineWaitingForLimitPlace)
            }
            "ENDING_BY_END_WINDOW_WAITING_FOR_LIMIT_PLACE" => {
                Some(Self::EndingByEndWindowWaitingForLimitPlace)
            }
            "REFUSED_BY_RUN_LIMIT" => Some(Self::RefusedByRunLimit),
            "QUARANTINE_LIFTED_BY_OPERATOR_CANCEL" => Some(Self::QuarantineLiftedByOperatorCancel),
            "QUARANTINE_LIFTED_BY_RUN_CANCEL" => Some(Self::QuarantineLiftedByRunCancel),
            _ => None,
        }
    }

    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::PausedByOperator => 1,
            Self::EndingByEndWindowWhileQueuePaused => 2,
            Self::PausedByParent => 3,
            Self::ResumedByOperator => 4,
            Self::ResumedByParent => 5,
            Self::UnblockedByRun => 6,
            Self::UnblockedByOperator => 7,
            Self::EndingByReturn => 8,
            Self::EndingByOperatorFail => 9,
            Self::EndingByOperatorCancel => 10,
            Self::EndingByParentCancel => 11,
            Self::ResumedByRun => 12,
            Self::EndingByDeadline => 13,
            Self::PausedByRun => 14,
            Self::EndingByRunFail => 15,
            Self::EndingByRunCancel => 16,
            Self::EndingByDeadlineWhileQueuePaused => 17,
            Self::Ended => 18,
            Self::EndingByEndWindow => 19,
            Self::EndingByCodeAfterEndRequest => 20,
            Self::EndingByDeadlineWaitingForLimitPlace => 21,
            Self::EndingByEndWindowWaitingForLimitPlace => 22,
            Self::RefusedByRunLimit => 23,
            Self::QuarantineLiftedByOperatorCancel => 24,
            Self::QuarantineLiftedByRunCancel => 25,
        }
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::PausedByOperator),
            2 => Some(Self::EndingByEndWindowWhileQueuePaused),
            3 => Some(Self::PausedByParent),
            4 => Some(Self::ResumedByOperator),
            5 => Some(Self::ResumedByParent),
            6 => Some(Self::UnblockedByRun),
            7 => Some(Self::UnblockedByOperator),
            8 => Some(Self::EndingByReturn),
            9 => Some(Self::EndingByOperatorFail),
            10 => Some(Self::EndingByOperatorCancel),
            11 => Some(Self::EndingByParentCancel),
            12 => Some(Self::ResumedByRun),
            13 => Some(Self::EndingByDeadline),
            14 => Some(Self::PausedByRun),
            15 => Some(Self::EndingByRunFail),
            16 => Some(Self::EndingByRunCancel),
            17 => Some(Self::EndingByDeadlineWhileQueuePaused),
            18 => Some(Self::Ended),
            19 => Some(Self::EndingByEndWindow),
            20 => Some(Self::EndingByCodeAfterEndRequest),
            21 => Some(Self::EndingByDeadlineWaitingForLimitPlace),
            22 => Some(Self::EndingByEndWindowWaitingForLimitPlace),
            23 => Some(Self::RefusedByRunLimit),
            24 => Some(Self::QuarantineLiftedByOperatorCancel),
            25 => Some(Self::QuarantineLiftedByRunCancel),
            _ => None,
        }
    }
}

impl_str_code_boilerplate!(WorkflowStateChangeCause, "WorkflowStateChangeCause");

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

    /// The state change cause of a run refused by a full run limit at its
    /// arrival has the one name of the cause of a task run that the limit
    /// refused (`REFUSED_BY_RUN_LIMIT`) and the stored code 23. The former
    /// name is not a code.
    #[test]
    fn the_deploy_causes_that_pass_with_no_change_are_these_six() {
        let passing: Vec<DeployCode> = DeployCode::ALL
            .into_iter()
            .filter(|code| code.cause_passes() == DeployCausePasses::WithNoChange)
            .collect();
        assert_eq!(
            passing,
            [
                DeployCode::DatabaseServerDiskFull,
                DeployCode::SchemaMigrationBlockedByOlderWorkers,
                DeployCode::DatabaseReadOnly,
                DeployCode::RunLimitWaitCycleWithAnotherBuild,
                DeployCode::ChildStartHookFailed,
                DeployCode::ChildBootAttemptsExhausted,
            ]
        );
    }

    #[test]
    fn the_run_limit_refusal_state_change_cause_has_the_name_of_the_refusal() {
        let cause = WorkflowStateChangeCause::RefusedByRunLimit;
        assert_eq!(cause.as_str(), "REFUSED_BY_RUN_LIMIT");
        assert_eq!(cause.to_db_code(), 23);
        assert_eq!(
            WorkflowStateChangeCause::from_str_code("REFUSED_BY_RUN_LIMIT"),
            Some(cause)
        );
        assert_eq!(
            WorkflowStateChangeCause::from_str_code("ENDING_BY_RUN_LIMIT_REFUSAL_AT_ARRIVAL"),
            None
        );
    }

    /// A retry policy matches by the text of a code, so a name that no producer
    /// writes would pass the check and never start a retry.
    #[test]
    fn a_code_that_nothing_writes_is_no_built_in_code() {
        for text in [
            "WORKER_CRASHED",
            "TASK_EXCEPTION",
            "TASK_BLOCKED_LOOP",
            "DATABASE_ERROR",
            "WAIT_TIMEOUT",
        ] {
            assert_eq!(BuiltInCode::from_str_code(text), None, "{text}");
        }
    }

    /// One list owns each end code: no text is a member of two of the lists
    /// that name the end of a run, a step or an attempt (a reader that tries
    /// them in turn can never read a code as the wrong cause).
    ///
    /// The four faults of a returned value are the exception. They end a task run or
    /// a step, and they quarantine a workflow run, which is no end: one fault
    /// has one name in both places. A reader never tries the two lists in turn,
    /// because a quarantine reason is stored as its number.
    #[test]
    fn only_the_faults_of_a_return_are_an_end_code_and_a_quarantine_reason() {
        let lists: [(&str, Vec<&str>); 5] = [
            (
                "BuiltInCode",
                BuiltInCode::ALL.iter().map(|code| code.as_str()).collect(),
            ),
            (
                "WorkflowFailureCause",
                WorkflowFailureCause::ALL
                    .iter()
                    .map(|cause| cause.as_str())
                    .collect(),
            ),
            (
                "CancelCause",
                CancelCause::ALL
                    .iter()
                    .map(|cause| cause.as_str())
                    .collect(),
            ),
            (
                "DeadlineCause",
                DeadlineCause::ALL
                    .iter()
                    .map(|cause| cause.as_str())
                    .collect(),
            ),
            (
                "QuarantineReason",
                QuarantineReason::ALL
                    .iter()
                    .map(|reason| reason.as_str())
                    .collect(),
            ),
        ];
        let mut owners: std::collections::BTreeMap<&str, Vec<&str>> =
            std::collections::BTreeMap::new();
        for (list, codes) in &lists {
            for code in codes {
                owners.entry(code).or_default().push(list);
            }
        }
        let shared: Vec<(&str, Vec<&str>)> = owners
            .into_iter()
            .filter(|(_, lists)| lists.len() > 1)
            .collect();
        let both = || vec!["BuiltInCode", "QuarantineReason"];
        assert_eq!(
            shared,
            [
                // One fault in two places: a task ends with it, and it quarantines
                // the run of a durable function.
                ("RESULT_DOES_NOT_READ_BACK", both()),
                ("RESULT_REFUSED_BY_VALUE_CODEC", both()),
                ("RETURN_NOT_A_TASK_RESULT", both()),
                ("RETURN_TEXT_NOT_JSON", both()),
                ("RETURN_TYPE_MISMATCH", both()),
                ("RETURN_VALUE_NOT_STORABLE", both()),
            ],
            "codes in two lists"
        );
    }

    #[test]
    fn exact_variant_counts_and_string_round_trips() {
        assert_eq!(BuiltInCode::ALL.len(), 48);
        assert_eq!(PROCESS_LOSS_CODES.len(), 12);
        assert_eq!(WorkflowFailureCause::ALL.len(), 3);
        assert_eq!(CancelCause::ALL.len(), 11);
        assert_eq!(DeadlineCause::ALL.len(), 6);
        assert_eq!(TransientCode::ALL.len(), 32);
        assert_eq!(DeployCode::ALL.len(), 79);
        assert_eq!(InvalidCallCode::ALL.len(), 51);
        assert_eq!(RetryCondition::ALL.len(), 10);
        assert_eq!(RunEndKind::ALL.len(), 4);
        assert_eq!(TaskRunStateCode::ALL.len(), 6);
        assert_eq!(LimitPlace::ALL.len(), 5);
        assert_eq!(AttemptEndedBy::ALL.len(), 10);
        assert_eq!(SeatEndCode::ALL.len(), 32);
        assert_eq!(ChildProcessExitKind::ALL.len(), 5);
        assert_eq!(WorkflowCommand::ALL.len(), 7);
        assert_eq!(WorkflowRunStateCode::ALL.len(), 7);
        assert_eq!(WorkflowRunState::ALL.len(), 10);
        assert_eq!(PauseReason::ALL.len(), 3);
        assert_eq!(WorkflowOrigin::ALL.len(), 7);
        assert_eq!(WakeUpQueueState::ALL.len(), 4);
        assert_eq!(GraphBuildStage::ALL.len(), 2);
        assert_eq!(EndingTaskPolicy::ALL.len(), 2);
        assert_eq!(WorkflowEventKind::ALL.len(), 11);
        assert_eq!(WorkflowStateChangeCause::ALL.len(), 25);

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
        assert_str_round_trip(
            &WorkflowCommand::ALL,
            WorkflowCommand::as_str,
            WorkflowCommand::from_str_code,
        );
        assert_str_round_trip(
            &WorkflowRunStateCode::ALL,
            WorkflowRunStateCode::as_str,
            WorkflowRunStateCode::from_str_code,
        );
        assert_str_round_trip(
            &WorkflowRunState::ALL,
            WorkflowRunState::as_str,
            WorkflowRunState::from_str_code,
        );
        assert_str_round_trip(
            &PauseReason::ALL,
            PauseReason::as_str,
            PauseReason::from_str_code,
        );
        assert_str_round_trip(
            &WorkflowOrigin::ALL,
            WorkflowOrigin::as_str,
            WorkflowOrigin::from_str_code,
        );
        assert_str_round_trip(
            &WakeUpQueueState::ALL,
            WakeUpQueueState::as_str,
            WakeUpQueueState::from_str_code,
        );
        assert_str_round_trip(
            &GraphBuildStage::ALL,
            GraphBuildStage::as_str,
            GraphBuildStage::from_str_code,
        );
        assert_str_round_trip(
            &EndingTaskPolicy::ALL,
            EndingTaskPolicy::as_str,
            EndingTaskPolicy::from_str_code,
        );
        assert_str_round_trip(
            &WorkflowEventKind::ALL,
            WorkflowEventKind::as_str,
            WorkflowEventKind::from_str_code,
        );
        assert_str_round_trip(
            &WorkflowStateChangeCause::ALL,
            WorkflowStateChangeCause::as_str,
            WorkflowStateChangeCause::from_str_code,
        );
    }

    #[test]
    fn the_timeout_codes_are_the_two_ends_of_an_attempt_over_its_timeout() {
        assert_eq!(
            TIMEOUT_CODES.map(BuiltInCode::as_str),
            ["TASK_TIMEOUT", "TASK_STUCK"]
        );
        for code in TIMEOUT_CODES {
            assert!(code.is_retryable_by_policy(), "{code:?}");
            assert!(!code.is_process_loss(), "{code:?}");
        }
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
        for retired in RETIRED_BUILT_IN_CODES {
            assert_eq!(BuiltInCode::from_str_code(retired), None, "{retired}");
        }
        assert!(!BuiltInCode::StoredInputUnreadable.is_retryable_by_policy());
        assert!(!BuiltInCode::TaskRunRecordUnreadable.is_retryable_by_policy());
        assert!(!BuiltInCode::TaskRunBeginRefused.is_retryable_by_policy());
        assert!(!BuiltInCode::ResultTooLarge.is_retryable_by_policy());
        assert!(BuiltInCode::ReturnTypeMismatch.is_retryable_by_policy());
        assert!(BuiltInCode::ReturnValueNotStorable.is_retryable_by_policy());
        assert!(BuiltInCode::ReturnTextNotJson.is_retryable_by_policy());
        assert!(BuiltInCode::ResultRefusedByValueCodec.is_retryable_by_policy());
        assert!(BuiltInCode::ResultRefusedByDatabase.is_retryable_by_policy());
        assert!(!BuiltInCode::StepInputRefused.is_retryable_by_policy());
        assert!(!BuiltInCode::RunLimitFull.is_retryable_by_policy());
        assert!(!BuiltInCode::ChildDepthLimitReached.is_retryable_by_policy());
        assert!(!BuiltInCode::SignalWaitTimedOut.is_retryable_by_policy());
        assert!(BuiltInCode::UnhandledException.is_retryable_by_policy());
        assert!(BuiltInCode::TaskTimeout.is_retryable_by_policy());
        assert!(BuiltInCode::StepTransactionAborted.is_retryable_by_policy());
    }

    fn highest_quarantine_reason() -> i16 {
        QuarantineReason::ALL
            .into_iter()
            .map(QuarantineReason::to_db_code)
            .max()
            .expect("the enum has a reason")
    }

    /// A plain SQL file cannot read the enum, so it states the highest reason as a
    /// number, four times. A bound that is behind refuses the newest reason.
    #[test]
    fn each_sql_bound_of_a_quarantine_reason_is_the_highest_reason_of_the_enum() {
        let highest = highest_quarantine_reason().to_string();
        let files = [
            (
                "core/store/baseline/0001_schema.sql",
                include_str!("../../../store/baseline/0001_schema.sql"),
            ),
            (
                "core/store/baseline/0005_workflow_functions.sql",
                include_str!("../../../store/baseline/0005_workflow_functions.sql"),
            ),
        ];
        let mut bounds = 0;
        for (file, text) in files {
            for (place, line) in text.lines().enumerate() {
                // An event of kind 2 is a quarantine: its code is the reason.
                if !line.contains("quarantine_reason") && !line.contains("kind <> 2 OR") {
                    continue;
                }
                let Some((_, bound)) = line.split_once("BETWEEN 1 AND ") else {
                    continue;
                };
                let digits = bound
                    .split(|character: char| !character.is_ascii_digit())
                    .next();
                assert_eq!(
                    digits,
                    Some(highest.as_str()),
                    "{file}:{}: this bound is the highest quarantine reason of the enum. Leave the bound of \
                     v_event_code in perennial_end_workflow_run (0005): it is the ending cause of a run, another list",
                    place + 1
                );
                bounds += 1;
            }
        }
        assert_eq!(
            bounds, 4,
            "the bounds of a quarantine reason in the SQL files"
        );
    }

    #[test]
    fn db_code_bijections_are_contiguous_and_exact() {
        // QuarantineReason: an explicit schema mapping, not the order of the variants.
        for reason in QuarantineReason::ALL {
            assert_eq!(
                QuarantineReason::from_db_code(reason.to_db_code()),
                Some(reason)
            );
        }
        let unused: Vec<i16> = (1..=highest_quarantine_reason())
            .filter(|code| QuarantineReason::from_db_code(*code).is_none())
            .collect();
        assert_eq!(unused, [8]);
        assert_eq!(QuarantineReason::from_db_code(0), None);
        assert_eq!(QuarantineReason::from_db_code(i16::MAX), None);
        assert_eq!(
            QuarantineReason::ObservedRunNotInDefinitions.to_db_code(),
            15
        );
        assert_eq!(QuarantineReason::SentRunNotInDefinitions.to_db_code(), 16);
        assert_eq!(QuarantineReason::DatabaseStatementRefused.to_db_code(), 17);
        assert_eq!(
            QuarantineReason::NewSegmentDropsBufferedSignal.to_db_code(),
            18
        );
        assert_eq!(QuarantineReason::NewSegmentChangesRunLimit.to_db_code(), 19);
        assert_eq!(QuarantineReason::ReturnTypeMismatch.to_db_code(), 20);
        assert_eq!(QuarantineReason::ReturnNotATaskResult.to_db_code(), 21);
        assert_eq!(QuarantineReason::ReturnValueNotStorable.to_db_code(), 22);
        assert_eq!(QuarantineReason::ReturnTextNotJson.to_db_code(), 23);
        assert_eq!(QuarantineReason::ResultDoesNotReadBack.to_db_code(), 24);
        assert_eq!(QuarantineReason::ResultRefusedByValueCodec.to_db_code(), 25);

        // RunEndKind: 1..=4
        for code in 1..=4_i16 {
            let kind = RunEndKind::from_db_code(code).expect("valid 1..=4");
            assert_eq!(kind.to_db_code(), code);
        }
        assert_eq!(RunEndKind::from_db_code(0), None);
        assert_eq!(RunEndKind::from_db_code(5), None);

        // AttemptEndedBy: 1..=10
        for code in 1..=10_i16 {
            let ended_by = AttemptEndedBy::from_db_code(code).expect("valid 1..=10");
            assert_eq!(ended_by.to_db_code(), code);
        }
        assert_eq!(AttemptEndedBy::from_db_code(0), None);
        assert_eq!(AttemptEndedBy::from_db_code(11), None);

        // SeatEndCode: 1..=32
        let mut attempt_codes = Vec::new();
        let mut wake_up_codes = Vec::new();
        let mut blamed_codes = Vec::new();
        for code in 1..=32_i16 {
            let seat = SeatEndCode::from_db_code(code).expect("valid 1..=32");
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
        assert_eq!(SeatEndCode::from_db_code(33), None);
        assert_eq!(
            attempt_codes,
            vec![7, 8, 9, 10, 11, 12, 13, 14, 16, 19, 20, 21, 22, 23, 24, 25, 27, 31, 32]
        );
        assert_eq!(
            wake_up_codes,
            vec![
                1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 21, 24, 25, 26, 28,
                29, 30, 31, 32
            ]
        );
        assert_eq!(blamed_codes, vec![8, 9, 13, 14, 32]);
        let memory_limit = SeatEndCode::MemoryLimitAloneInFreshChildProcess;
        assert!(memory_limit.is_blamed_attempt() && memory_limit.requires_exit_facts());
        assert_eq!(
            memory_limit.attempt_built_in_code(),
            Some(BuiltInCode::AttemptPassedChildMemoryLimit)
        );
        assert!(!BuiltInCode::AttemptPassedChildMemoryLimit.is_process_loss());
        for (code, number, name) in [
            (
                SeatEndCode::DatabaseStatementRefused,
                28,
                "DATABASE_STATEMENT_REFUSED",
            ),
            (SeatEndCode::RecordUnreadable, 29, "RECORD_UNREADABLE"),
            (
                SeatEndCode::ResultRefusedByValueCodec,
                30,
                "RESULT_REFUSED_BY_VALUE_CODEC",
            ),
        ] {
            assert_eq!(code.to_db_code(), number);
            assert_eq!(SeatEndCode::from_db_code(number), Some(code));
            assert_eq!(code.as_str(), name);
            assert_eq!(SeatEndCode::from_str_code(name), Some(code));
            assert!(!code.is_attempt_code() && !code.is_superseded_attempt_code());
            assert_eq!(code.attempt_built_in_code(), None);
        }

        // ChildProcessExitKind: 1..=5
        for code in 1..=5_i16 {
            let kind = ChildProcessExitKind::from_db_code(code).expect("valid 1..=5");
            assert_eq!(kind.to_db_code(), code);
        }
        assert_eq!(ChildProcessExitKind::from_db_code(0), None);
        assert_eq!(ChildProcessExitKind::from_db_code(6), None);

        // WorkflowRunState: 1..=10
        for code in 1..=10_i16 {
            let state = WorkflowRunState::from_db_code(code).expect("valid 1..=10");
            assert_eq!(state.to_db_code(), code);
            assert_eq!(state.is_terminal(), code >= 7);
            assert_eq!(state.end_kind().is_some(), state.is_terminal());
            assert_eq!(state.state_code().is_terminal(), state.is_terminal());
        }
        assert_eq!(WorkflowRunState::from_db_code(0), None);
        assert_eq!(WorkflowRunState::from_db_code(11), None);
        assert_eq!(
            WorkflowRunState::Completed.end_kind(),
            Some(RunEndKind::Completed)
        );
        assert_eq!(
            WorkflowRunState::Expired.end_kind(),
            Some(RunEndKind::DeadlinePassed)
        );

        // PauseReason: 1..=3
        for code in 1..=3_i16 {
            let reason = PauseReason::from_db_code(code).expect("valid 1..=3");
            assert_eq!(reason.to_db_code(), code);
        }
        assert_eq!(PauseReason::from_db_code(0), None);
        assert_eq!(PauseReason::from_db_code(4), None);

        // WorkflowOrigin: 1..=7
        for code in 1..=7_i16 {
            let origin = WorkflowOrigin::from_db_code(code).expect("valid 1..=7");
            assert_eq!(origin.to_db_code(), code);
        }
        assert_eq!(WorkflowOrigin::from_db_code(0), None);
        assert_eq!(WorkflowOrigin::from_db_code(8), None);

        // WakeUpQueueState: 1, 2, 6, 7
        for code in [1_i16, 2, 6, 7] {
            let st = WakeUpQueueState::from_db_code(code).expect("valid wake-up state");
            assert_eq!(st.to_db_code(), code);
        }
        for bad in [0_i16, 3, 4, 5, 8] {
            assert_eq!(WakeUpQueueState::from_db_code(bad), None);
        }

        // GraphBuildStage: 1, 2
        for code in [1_i16, 2] {
            let stage = GraphBuildStage::from_db_code(code).expect("valid build stage");
            assert_eq!(stage.to_db_code(), code);
        }
        assert_eq!(GraphBuildStage::from_db_code(0), None);
        assert_eq!(GraphBuildStage::from_db_code(3), None);

        // EndingTaskPolicy: 1, 2
        for code in [1_i16, 2] {
            let pol = EndingTaskPolicy::from_db_code(code).expect("valid policy");
            assert_eq!(pol.to_db_code(), code);
        }
        assert_eq!(EndingTaskPolicy::from_db_code(0), None);
        assert_eq!(EndingTaskPolicy::from_db_code(3), None);

        // WorkflowEventKind: 1..=11
        for code in 1..=11_i16 {
            let kind = WorkflowEventKind::from_db_code(code).expect("valid 1..=11");
            assert_eq!(kind.to_db_code(), code);
        }
        assert_eq!(WorkflowEventKind::from_db_code(0), None);
        assert_eq!(WorkflowEventKind::from_db_code(12), None);

        // WorkflowStateChangeCause: 1..=25
        for code in 1..=25_i16 {
            let cause = WorkflowStateChangeCause::from_db_code(code).expect("valid 1..=25");
            assert_eq!(cause.to_db_code(), code);
        }
        assert_eq!(WorkflowStateChangeCause::from_db_code(0), None);
        assert_eq!(WorkflowStateChangeCause::from_db_code(26), None);

        // Allowed commands sanity checks
        assert!(WorkflowRunStateCode::Active
            .allowed_commands(true)
            .contains(&WorkflowCommand::RequestEnd));
        assert!(!WorkflowRunStateCode::Active
            .allowed_commands(false)
            .contains(&WorkflowCommand::RequestEnd));
        assert!(WorkflowRunStateCode::Ended
            .allowed_commands(true)
            .is_empty());
    }

    #[test]
    fn the_engine_written_codes_name_each_code_of_the_engine_catalogs_once() {
        let codes = engine_written_error_codes();
        let mut seen = std::collections::HashSet::new();
        for code in &codes {
            assert!(seen.insert(*code), "{code} is listed twice");
        }
        for code in BuiltInCode::ALL {
            assert!(codes.contains(&code.as_str()), "{code}");
        }
        for cause in CancelCause::ALL {
            assert!(codes.contains(&cause.as_str()), "{cause}");
        }
        for cause in DeadlineCause::ALL {
            assert!(codes.contains(&cause.as_str()), "{cause}");
        }
        for cause in WorkflowFailureCause::ALL {
            assert!(codes.contains(&cause.as_str()), "{cause}");
        }
        assert!(codes.contains(&TASK_CANCELLED_CODE));
        assert!(codes.contains(&"CANCELLED_BY_RUN"));
    }

    /// A task end carries any code of the four families of built-in task
    /// codes (a task returns one, and the worker writes `OperationalCode`
    /// codes itself), so each one is registered.
    #[test]
    fn the_engine_written_codes_name_each_code_of_the_built_in_task_code_families() {
        let codes = engine_written_error_codes();
        let mut family_codes: Vec<&'static str> = Vec::new();
        family_codes.extend(OperationalCode::ALL.iter().map(|code| code.wire_value()));
        family_codes.extend(ContractCode::ALL.iter().map(|code| code.wire_value()));
        family_codes.extend(OutcomeCode::ALL.iter().map(|code| code.wire_value()));
        for code in family_codes {
            assert!(codes.contains(&code), "{code} is not registered");
        }
        assert!(codes.contains(&"RESULT_REFUSED_BY_VALUE_CODEC"));
        assert!(codes.contains(&"RESULT_REFUSED_BY_DATABASE"));
        assert!(codes.contains(&"RETURN_TEXT_NOT_JSON"));
        for code in DURABLE_STEP_ERROR_CODES {
            assert!(codes.contains(&code), "{code}");
        }
    }

    #[test]
    fn attempt_ended_by_projects_to_two_member_ended_by() {
        assert_eq!(EndedBy::ALL, [EndedBy::Worker, EndedBy::Recovery]);
        assert_str_round_trip(&EndedBy::ALL, EndedBy::as_str, EndedBy::from_str_code);
        assert_eq!(AttemptEndedBy::Worker.ended_by(), EndedBy::Worker);
        for other in AttemptEndedBy::ALL {
            if other != AttemptEndedBy::Worker {
                assert_eq!(other.ended_by(), EndedBy::Recovery, "{other:?}");
            }
        }
    }
}
