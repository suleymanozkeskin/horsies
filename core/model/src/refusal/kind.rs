//! The refusal classes of the public API.
//!
//! [`RefusalKind`] is the closed set of the 59 classes of v9: the three
//! database and call kinds and the 56 domain classes, each with the data of
//! its class. The code and the retry condition of a class are facts of the
//! class: [`RefusalKind::code`] and [`RefusalKind::retry`] are exhaustive
//! matches, and a test compares them with the v9 tables.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};

use crate::catalog::{
    DeployCode, InvalidCallCode, RetryCondition, RunEndKind, TaskRunStateCode, TransientCode,
    WorkflowRunStateCode,
};
use crate::core::call_site::LostCallRecord;
use crate::core::id_texts::FeedPositionText;
use crate::core::id_texts::QuarantineId;
use crate::refusal::call_field::CallField;
use crate::refusal::code::RefusalCode;
use crate::refusal::ids::{BatchIndex, KeyText, RunId, RunsToReconcile, WorkflowRunId};
use crate::refusal::subject::{NamedTarget, RegisteredName};

/// Why the outcome of a call is unknown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WhyUnknown {
    /// The reply of the call, or of its repeat, was lost. Repeat the call now, as `retry` says.
    ReplyLost,
    /// Perennial ended its work on the call before it had the answer, and the log of this
    /// process has the cause. Repeat the call now, as `retry` says.
    WorkEndedWithNoAnswer,
    /// The repeat was refused for `refusal`. The first copy did not run then, and it can
    /// still arrive. A repeat at `final_from` or later gives a final answer.
    RepeatRefusedFirstMayArrive {
        refusal: RefusalCode,
        final_from: DateTime<Utc>,
    },
    /// The repeat was refused for `refusal` while the first copy ran.
    RepeatRefusedFirstStillRuns { refusal: RefusalCode },
}

/// The state of a run of either kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RunStateCode {
    Task(TaskRunStateCode),
    Workflow(WorkflowRunStateCode),
}

/// The quarantine that a run holds now.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CurrentQuarantine {
    Quarantine(QuarantineId),
    NoQuarantine,
}

/// Why an item of a batch was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BatchItemCause {
    /// An argument of the item failed its boundary check.
    InvalidCall {
        code: InvalidCallCode,
        field: CallField,
    },
}

/// Why applying a held call was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApplyRefusedCause {
    Deploy(DeployCode),
    InvalidCall {
        code: InvalidCallCode,
        field: CallField,
    },
}

/// The code of the statement that failed on the caller connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CallerStatementCause {
    /// A statement of the call failed on the caller connection with a
    /// transient fault. The same call cannot succeed in the aborted
    /// transaction, so this is not a `Transient` refusal.
    Transient(TransientCode),
    /// A statement of the call failed on the caller connection with a
    /// deploy fault.
    Deploy(DeployCode),
    /// The caller's transaction was aborted before this call: by an earlier
    /// failed call, or by a failed statement of the caller (SQLSTATE `25P02`).
    TransactionAlreadyAborted,
    /// The server refused a statement of the call with a SQLSTATE that Perennial does
    /// not classify. The detail has the SQLSTATE.
    SqlstateNotClassified,
    /// The caller's driver failed a statement of the call and gave no SQLSTATE that can
    /// be read: the server did not answer with an error, or the driver kept no code of
    /// it. The detail has the text of the driver.
    CallerDriverFailed,
}

impl CallerStatementCause {
    /// The code of the cause in the flat catalog. Pure.
    pub fn code(self) -> RefusalCode {
        match self {
            Self::Transient(code) => RefusalCode::from(code),
            Self::Deploy(code) => RefusalCode::from(code),
            Self::TransactionAlreadyAborted => RefusalCode::TransactionAlreadyAborted,
            Self::SqlstateNotClassified => RefusalCode::SqlstateNotClassified,
            Self::CallerDriverFailed => RefusalCode::CallerDriverFailed,
        }
    }
}

/// The class of a refusal, with the data of the class.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefusalKind {
    /// The database could not serve the call. Nothing was written.
    Transient(TransientCode),
    /// The call is valid and the deployment is not ready. Nothing was written.
    Deploy(DeployCode),
    /// An argument of the call failed its boundary check. Nothing was written.
    InvalidCall {
        code: InvalidCallCode,
        field: CallField,
    },
    /// The idempotency key names a run made from another request. `existing` is that run.
    KeyConflict { existing: RunId },
    /// The run is a run of another definition than the call names: another name than the ref holds, or a graph where
    /// the call takes a run of a durable function. `found` is the definition of the run.
    RunOfAnotherDefinition { found: NamedTarget },
    /// The task run is a step of a workflow run; the call applies to the workflow run.
    TaskRunIsStepOfWorkflowRun { workflow_run: WorkflowRunId },
    /// The signal dedup key was used by another signal, sent at `first_sent_at`.
    SignalDedupKeyConflict { first_sent_at: DateTime<Utc> },
    /// A schedule with this name exists.
    ScheduleNameTaken,
    /// No run has this id.
    RunNotFound,
    /// Retention dropped the run.
    RunDroppedByRetention,
    /// Something other than retention dropped the partition of the run.
    RunDroppedOutsideRetention,
    /// The run ended with `end` at `ended_at`.
    RunAlreadyEnded {
        end: RunEndKind,
        ended_at: DateTime<Utc>,
    },
    /// The workflow run is ending and reads no signal.
    SignalRefusedWorkflowRunEnding,
    /// The attempt no longer holds its task run.
    AttemptLostClaim,
    /// The output of the attempt is past its limit.
    OutputAfterLimit,
    /// The task body runs as an inline step, which has no live output.
    InlineStepHasNoOutput,
    /// The signal was replied to, first at `replied_at`.
    SignalAlreadyReplied { replied_at: DateTime<Utc> },
    /// The schedule was removed.
    ScheduleWasRemoved,
    /// The first call of the repeat did not commit and its id window closed.
    RepeatRefusedFirstCallNotCommitted,
    /// The run limit `limit` has no free place and holds at most `max_open` runs.
    RunLimitFull {
        limit: RegisteredName,
        max_open: u32,
    },
    /// No run has this id yet, and its id window is open.
    RunNotFoundMayStillCommit,
    /// The state of the run does not allow the command.
    CommandNotAllowedInState { state: RunStateCode },
    /// The task body runs and the cancel scope refuses it.
    CancelRefusedTaskRunning,
    /// The signal buffer of the run holds `buffer_limit` signals.
    SignalBufferFull { buffer_limit: u32 },
    /// The test runtime ran `steps` steps and work is still due.
    ItemLimitReached { items: u32 },
    /// The caller transaction committed the held call and applying it was refused for `cause`.
    ApplyRefused { cause: ApplyRefusedCause },
    /// The reply was lost after the commit may have happened; `lost_call` repairs it through a repeat.
    /// `why` says what is unknown about it.
    OutcomeUnknown {
        lost_call: LostCallRecord,
        why: WhyUnknown,
    },
    /// The reply was lost; the same call again repairs it.
    OutcomeUnknownCallAgain,
    /// The reply of a command, a schedule create or a schedule fire was lost;
    /// the same call again repairs it, and its answer says which state it
    /// found.
    OutcomeUnknownReadsTheState,
    /// The record of the call is gone; reconcile with `run_ids`, or with the
    /// state of the subject when `run_ids` names no run.
    OutcomeUnknowable { run_ids: RunsToReconcile },
    /// A statement failed on the caller connection; `cause` is its code.
    CallerTransactionFailed { cause: CallerStatementCause },
    /// The rerun source is a child workflow run; its `root` is the run to rerun.
    RerunSourceIsChild { root: WorkflowRunId },
    /// The change token belongs to another run.
    TokenOfAnotherRun,
    /// The wait target runs inside the wake-up of the caller.
    WaitTargetRunsInsideWakeUp,
    /// An attempt commands its own run.
    CommandOnOwnRun,
    /// A new segment was asked for while `open_steps` steps are open.
    NewSegmentWithOpenSteps { open_steps: u32 },
    /// The version move changes the run limit of the run.
    VersionMoveChangesRunLimit,
    /// The version move drops a buffered signal.
    VersionMoveDropsBufferedSignal { signal: RegisteredName },
    /// The fire time is taken by `run`.
    FireTimeTakenByAnotherRun { run: RunId },
    /// The feed position is ahead of the reader.
    FeedPositionAheadOfReader,
    /// The schedule is owned by code.
    ScheduleOwnedByCode,
    /// Item `item` of a batch was refused for `cause`; the batch wrote nothing.
    BatchItemRefused {
        item: BatchIndex,
        cause: BatchItemCause,
    },
    /// Item `item` of a batch met the full run limit `limit`; the batch wrote nothing.
    BatchItemRunLimitFull {
        item: BatchIndex,
        limit: RegisteredName,
    },
    /// The key of item `item` of a batch names the run `existing` of another
    /// request; the batch wrote nothing. A batch item has its own code for a
    /// key conflict: the call has no single key to name.
    BatchItemKeyConflict { item: BatchIndex, existing: RunId },
    /// The run is not quarantined.
    NotQuarantined,
    /// The quarantine id is not the current one; `current` is.
    QuarantineNotCurrent { current: CurrentQuarantine },
    /// The rerun source completed.
    RerunRefusedSourceCompleted,
    /// The step is not a node of the graph.
    StepNotInGraph,
    /// Retention dropped unread feed events below `lowest_position`.
    FeedGap { lowest_position: FeedPositionText },
    /// The id range of the call is closed for new writes.
    IdRangeClosed,
    /// No worker has this id.
    WorkerNotFound,
    /// The worker was declared dead at `dead_at`.
    WorkerAlreadyDeclaredDead { dead_at: DateTime<Utc> },
    /// The stored value was erased with its codec key.
    ValueErased,
    /// The rerun source has not ended.
    RerunRefusedSourceNotEnded,
    /// The run of the key is ending.
    KeyRunEnding { run: WorkflowRunId },
    /// The run `ended_run` of the key ended and its window ends at `window_ends_at`.
    KeyRunEndedInsideWindow {
        ended_run: WorkflowRunId,
        window_ends_at: DateTime<Utc>,
    },
    /// The run `ended_run` of the key ended and the key is kept forever: only
    /// another key can start a run.
    KeyRunEndedKeyKeptForever { ended_run: WorkflowRunId },
    /// The step is not recorded yet.
    StepNotRecordedYet,
    /// The graph of the run is not built yet.
    GraphNotBuiltYet,
    /// No feed reader has this name.
    FeedReaderNotRegistered,
    /// The parent run ended and left the run `child` of a child workflow
    /// step at `parent_ended_at`; the child keeps running.
    ChildStepKeptRunning {
        child: WorkflowRunId,
        parent_ended_at: DateTime<Utc>,
    },
    /// The command id was used for another command: ids are minted for one command each.
    CommandIdReused,
}

impl RefusalKind {
    /// The code of this class in the flat catalog. Pure.
    pub fn code(&self) -> RefusalCode {
        match self {
            Self::Transient(code) => RefusalCode::from(*code),
            Self::Deploy(code) => RefusalCode::from(*code),
            Self::InvalidCall { code, .. } => RefusalCode::from(*code),
            Self::KeyConflict { .. } => RefusalCode::KeyConflict,
            Self::RunOfAnotherDefinition { .. } => RefusalCode::RunOfAnotherDefinition,
            Self::TaskRunIsStepOfWorkflowRun { .. } => RefusalCode::TaskRunIsStepOfWorkflowRun,
            Self::SignalDedupKeyConflict { .. } => RefusalCode::SignalDedupKeyConflict,
            Self::ScheduleNameTaken => RefusalCode::ScheduleNameTaken,
            Self::RunNotFound => RefusalCode::RunNotFound,
            Self::RunDroppedByRetention => RefusalCode::RunDroppedByRetention,
            Self::RunDroppedOutsideRetention => RefusalCode::RunDroppedOutsideRetention,
            Self::RunAlreadyEnded { .. } => RefusalCode::RunAlreadyEnded,
            Self::SignalRefusedWorkflowRunEnding => RefusalCode::SignalRefusedWorkflowRunEnding,
            Self::AttemptLostClaim => RefusalCode::AttemptLostClaim,
            Self::OutputAfterLimit => RefusalCode::OutputAfterLimit,
            Self::InlineStepHasNoOutput => RefusalCode::InlineStepHasNoOutput,
            Self::SignalAlreadyReplied { .. } => RefusalCode::SignalAlreadyReplied,
            Self::ScheduleWasRemoved => RefusalCode::ScheduleWasRemoved,
            Self::RepeatRefusedFirstCallNotCommitted => {
                RefusalCode::RepeatRefusedFirstCallNotCommitted
            }
            Self::RunLimitFull { .. } => RefusalCode::RunLimitFull,
            Self::RunNotFoundMayStillCommit => RefusalCode::RunNotFoundMayStillCommit,
            Self::CommandNotAllowedInState { .. } => RefusalCode::CommandNotAllowedInState,
            Self::CancelRefusedTaskRunning => RefusalCode::CancelRefusedTaskRunning,
            Self::SignalBufferFull { .. } => RefusalCode::SignalBufferFull,
            Self::ItemLimitReached { .. } => RefusalCode::ItemLimitReached,
            Self::ApplyRefused { .. } => RefusalCode::ApplyRefused,
            Self::OutcomeUnknown { .. } => RefusalCode::OutcomeUnknown,
            Self::OutcomeUnknownCallAgain => RefusalCode::OutcomeUnknownCallAgain,
            Self::OutcomeUnknownReadsTheState => RefusalCode::OutcomeUnknownReadsTheState,
            Self::OutcomeUnknowable { .. } => RefusalCode::OutcomeUnknowable,
            Self::CallerTransactionFailed { .. } => RefusalCode::CallerTransactionFailed,
            Self::RerunSourceIsChild { .. } => RefusalCode::RerunSourceIsChild,
            Self::TokenOfAnotherRun => RefusalCode::TokenOfAnotherRun,
            Self::WaitTargetRunsInsideWakeUp => RefusalCode::WaitTargetRunsInsideWakeUp,
            Self::CommandOnOwnRun => RefusalCode::CommandOnOwnRun,
            Self::NewSegmentWithOpenSteps { .. } => RefusalCode::NewSegmentWithOpenSteps,
            Self::VersionMoveChangesRunLimit => RefusalCode::VersionMoveChangesRunLimit,
            Self::VersionMoveDropsBufferedSignal { .. } => {
                RefusalCode::VersionMoveDropsBufferedSignal
            }
            Self::FireTimeTakenByAnotherRun { .. } => RefusalCode::FireTimeTakenByAnotherRun,
            Self::FeedPositionAheadOfReader => RefusalCode::FeedPositionAheadOfReader,
            Self::ScheduleOwnedByCode => RefusalCode::ScheduleOwnedByCode,
            Self::BatchItemRefused { .. } => RefusalCode::BatchItemRefused,
            Self::BatchItemRunLimitFull { .. } => RefusalCode::BatchItemRunLimitFull,
            Self::BatchItemKeyConflict { .. } => RefusalCode::BatchItemKeyConflict,
            Self::NotQuarantined => RefusalCode::NotQuarantined,
            Self::QuarantineNotCurrent { .. } => RefusalCode::QuarantineNotCurrent,
            Self::RerunRefusedSourceCompleted => RefusalCode::RerunRefusedSourceCompleted,
            Self::StepNotInGraph => RefusalCode::StepNotInGraph,
            Self::FeedGap { .. } => RefusalCode::FeedGap,
            Self::IdRangeClosed => RefusalCode::IdRangeClosed,
            Self::WorkerNotFound => RefusalCode::WorkerNotFound,
            Self::WorkerAlreadyDeclaredDead { .. } => RefusalCode::WorkerAlreadyDeclaredDead,
            Self::ValueErased => RefusalCode::ValueErased,
            Self::RerunRefusedSourceNotEnded => RefusalCode::RerunRefusedSourceNotEnded,
            Self::KeyRunEnding { .. } => RefusalCode::KeyRunEnding,
            Self::KeyRunEndedInsideWindow { .. } => RefusalCode::KeyRunEndedInsideWindow,
            Self::KeyRunEndedKeyKeptForever { .. } => RefusalCode::KeyRunEndedKeyKeptForever,
            Self::StepNotRecordedYet => RefusalCode::StepNotRecordedYet,
            Self::GraphNotBuiltYet => RefusalCode::GraphNotBuiltYet,
            Self::FeedReaderNotRegistered => RefusalCode::FeedReaderNotRegistered,
            Self::ChildStepKeptRunning { .. } => RefusalCode::ChildStepKeptRunning,
            Self::CommandIdReused => RefusalCode::CommandIdReused,
        }
    }

    /// When the same call can succeed after this refusal: the one copy of the
    /// v9 retry table. Pure.
    pub const fn retry(&self) -> RetryCondition {
        match self {
            Self::Transient(_) => RetryCondition::Later,
            Self::Deploy(_) => RetryCondition::AfterDeploymentChange,
            Self::InvalidCall { .. } => RetryCondition::AfterCallChange,
            Self::KeyConflict { .. }
            | Self::RunOfAnotherDefinition { .. }
            | Self::TaskRunIsStepOfWorkflowRun { .. }
            | Self::SignalDedupKeyConflict { .. }
            | Self::ScheduleNameTaken
            | Self::ItemLimitReached { .. }
            | Self::RerunSourceIsChild { .. }
            | Self::TokenOfAnotherRun
            | Self::WaitTargetRunsInsideWakeUp
            | Self::CommandOnOwnRun
            | Self::NewSegmentWithOpenSteps { .. }
            | Self::VersionMoveChangesRunLimit
            | Self::VersionMoveDropsBufferedSignal { .. }
            | Self::FireTimeTakenByAnotherRun { .. }
            | Self::FeedPositionAheadOfReader
            | Self::ScheduleOwnedByCode
            | Self::KeyRunEndedKeyKeptForever { .. }
            | Self::BatchItemRefused { .. }
            | Self::BatchItemKeyConflict { .. }
            | Self::FeedGap { .. } => RetryCondition::AfterCallChange,
            Self::RunNotFound
            | Self::RunDroppedByRetention
            | Self::RunDroppedOutsideRetention
            | Self::RunAlreadyEnded { .. }
            | Self::SignalRefusedWorkflowRunEnding
            | Self::AttemptLostClaim
            | Self::OutputAfterLimit
            | Self::InlineStepHasNoOutput
            | Self::SignalAlreadyReplied { .. }
            | Self::ScheduleWasRemoved
            | Self::RepeatRefusedFirstCallNotCommitted
            | Self::NotQuarantined
            | Self::QuarantineNotCurrent { .. }
            | Self::RerunRefusedSourceCompleted
            | Self::StepNotInGraph
            | Self::IdRangeClosed
            | Self::WorkerNotFound
            | Self::WorkerAlreadyDeclaredDead { .. }
            | Self::ChildStepKeptRunning { .. }
            | Self::ValueErased => RetryCondition::Never,
            Self::RunLimitFull { .. }
            | Self::RunNotFoundMayStillCommit
            | Self::CommandNotAllowedInState { .. }
            | Self::CancelRefusedTaskRunning
            | Self::SignalBufferFull { .. }
            | Self::BatchItemRunLimitFull { .. }
            | Self::RerunRefusedSourceNotEnded
            | Self::KeyRunEnding { .. }
            | Self::KeyRunEndedInsideWindow { .. }
            | Self::StepNotRecordedYet
            | Self::GraphNotBuiltYet
            | Self::FeedReaderNotRegistered => RetryCondition::AfterTargetStateChange,
            Self::CommandIdReused => RetryCondition::AfterCallChange,
            Self::ApplyRefused { .. } => RetryCondition::AfterDeploymentChange,
            Self::OutcomeUnknown { lost_call, .. } => lost_call.keying().retry(),
            Self::OutcomeUnknownCallAgain => RetryCondition::SameCallAgain,
            Self::OutcomeUnknownReadsTheState => RetryCondition::SameCallReadsTheState,
            Self::OutcomeUnknowable { .. } => RetryCondition::ReconcileByIds,
            Self::CallerTransactionFailed { .. } => RetryCondition::AfterCallerTransactionRestart,
        }
    }
}
