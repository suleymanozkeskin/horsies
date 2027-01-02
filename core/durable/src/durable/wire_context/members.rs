//! The mirror types that the context wire shares between calls and answers:
//! run locations, step handles, step outcomes, signals, timers and the closed
//! choices of the core.
//!
//! A host decodes such a value from an answer and sends the same shape back in
//! a later call (a handle to `await_step`, a received signal to `reply`).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::durable::recorded_calls::RecordedReadRefusal;
use crate::durable::waits::{OtherMembers, ReceivedSignal};
use crate::durable::wire_context::scalars::{Int32, MessageText, SignedMicros};
use crate::durable::{
    ChildStart, DurableHandle, DurableStepOutcome, DurableSuspendReason, HeldRunNotActive,
    StartedChild,
};
use perennial_core_model::catalog::{
    CancelCause, DeadlineCause, EndingTaskPolicy, RunEndKind, TaskRunStateCode, WorkflowRunState,
};
use perennial_core_model::core::defaults::{
    DECLARED_ERROR_CODE_MAX_BYTES, DEFINITION_NAME_MAX_BYTES, OPERATOR_REASON_MAXIMUM,
};
use perennial_core_model::core::value_codec::STORED_WRAPPER_MAXIMUM;
use perennial_core_model::wire::code::Code;
use perennial_core_model::wire::scalars::{Decimal, Int, RawBytes, Text, UserJson};
use perennial_core_operations::operations::wire::families::sends::values::{
    LocationRetentionWire, RetentionWire,
};
pub use perennial_core_operations::operations::wire::match_key::{MatchKeyText, MatchKeyWire};
use perennial_core_store::broker::task_run_cancel::CancelScope;
use perennial_core_store::broker::wire_forms::shared::INT2_MAXIMUM;
use perennial_core_store::broker::workflow_reads::{WorkflowAbsenceReason, WorkflowRunLocation};
use perennial_core_store::workflow_engine::change_waiters::{
    ChangeMemberRefusal, TaskEndOutcome, TokenMismatch,
};
use perennial_core_store::workflow_engine::graph_runtime::{ChildAtParentEnd, GraphTimerTarget};
use perennial_core_store::workflow_engine::lifecycle::StoredAnswer;
use perennial_core_store::workflow_engine::signals::{
    EndRequested, ReplyNotComingCause, SentSignalRef, SignalDelivery,
};
use perennial_core_store::workflow_engine::stored_run::DurableStepKind;

/// A registered name (a task, a workflow, a signal, a published value).
pub type NameText = Text<DEFINITION_NAME_MAX_BYTES>;
/// The wire text of the registered name `name`.
pub fn name_text_of(name: &perennial_core_model::refusal::RegisteredName) -> NameText {
    Text(name.as_str().to_owned())
}
/// An error code of a step or a body.
pub type ErrorCodeText = Text<DECLARED_ERROR_CODE_MAX_BYTES>;
/// The reason of an end request that a run took: the call that sent it checked it.
pub type TakenReasonText = Text<OPERATOR_REASON_MAXIMUM>;
/// An `i64` of the core that can pass `2^53 - 1`: decimal text.
pub type LongText = Decimal<{ i64::MIN }, { i64::MAX }>;
/// A value in its stored form (wrapped by the value codec): raw bytes that
/// the host decodes with its codec and the codec root next to them.
pub type StoredBytes = RawBytes<STORED_WRAPPER_MAXIMUM>;

context_choice! {
    /// The kind of a durable step.
    pub enum StepKindWire mirrors DurableStepKind {
        QueuedTask = "QUEUED_TASK",
        InlineTask = "INLINE_TASK",
        DatabaseTask = "DATABASE_TASK",
        ChildWorkflow = "CHILD_WORKFLOW",
        Sleep = "SLEEP",
        SignalWait = "SIGNAL_WAIT",
        RecordedCommand = "RECORDED_COMMAND",
        PublishedValue = "PUBLISHED_VALUE",
        RecordedValue = "RECORDED_VALUE",
        SignalReply = "SIGNAL_REPLY",
        RecordedRead = "RECORDED_READ",
        SignalOrStart = "SIGNAL_OR_START",
        WaitFirst = "WAIT_FIRST",
        WaitAll = "WAIT_ALL",
        StopSteps = "STOP_STEPS",
        Signal = "SIGNAL",
        JoinNode = "JOIN_NODE",
        Send = "SEND",
        Start = "START",
    }
}

context_choice! {
    /// The state of a workflow run.
    pub enum WorkflowRunStateWire mirrors WorkflowRunState {
        Active = "ACTIVE",
        Paused = "PAUSED",
        Quarantined = "QUARANTINED",
        Ending = "ENDING",
        QuarantinedWhileEnding = "QUARANTINED_WHILE_ENDING",
        QuarantinedWhilePaused = "QUARANTINED_WHILE_PAUSED",
        Completed = "COMPLETED",
        Failed = "FAILED",
        Cancelled = "CANCELLED",
        Expired = "EXPIRED",
    }
}

context_choice! {
    /// The state of a run under its wake-up claim that is not active.
    pub enum HeldRunNotActiveWire mirrors HeldRunNotActive {
        Paused = "PAUSED",
        Ending = "ENDING",
    }
}

context_choice! {
    /// The state of a task run.
    pub enum TaskRunStateWire mirrors TaskRunStateCode {
        Waiting = "WAITING",
        WaitsForWorkflowRun = "WAITS_FOR_WORKFLOW_RUN",
        Claimed = "CLAIMED",
        Running = "RUNNING",
        Cancelling = "CANCELLING",
        Ended = "ENDED",
    }
}

context_choice! {
    /// How a run ended.
    pub enum RunEndKindWire mirrors RunEndKind {
        Completed = "COMPLETED",
        Failed = "FAILED",
        Cancelled = "CANCELLED",
        DeadlinePassed = "DEADLINE_PASSED",
    }
}

context_choice! {
    /// What an ending run does with its running steps.
    pub enum EndingTaskPolicyWire mirrors EndingTaskPolicy {
        WaitingOrClaimedOnly = "WAITING_OR_CLAIMED_ONLY",
        IncludeRunning = "INCLUDE_RUNNING",
    }
}

context_choice! {
    /// What a cancel does to a task run whose body runs.
    pub enum CancelScopeWire mirrors CancelScope {
        StopIfRunning = "STOP_IF_RUNNING",
        OnlyIfNotRunning = "ONLY_IF_NOT_RUNNING",
    }
}

context_choice! {
    /// What a started child run does when its parent ends.
    pub enum ChildAtParentEndWire mirrors ChildAtParentEnd {
        Cancel = "CANCEL",
        KeepRunning = "KEEP_RUNNING",
    }
}

context_choice! {
    /// What the end of a wait for first does with its other members.
    pub enum OtherMembersWire mirrors OtherMembers {
        LetRun = "LET_RUN",
        Stop = "STOP",
    }
}

context_choice! {
    /// How a task run ended, as a wait member observes it.
    pub enum TaskEndOutcomeWire mirrors TaskEndOutcome {
        Completed = "COMPLETED",
        Failed = "FAILED",
        Cancelled = "CANCELLED",
        Expired = "EXPIRED",
    }
}

context_choice! {
    /// Why no reply can come to a sent signal.
    pub enum ReplyNotComingWire mirrors ReplyNotComingCause {
        SignalNotConsumed = "SIGNAL_NOT_CONSUMED",
        ConsumedWithNoReply = "CONSUMED_WITH_NO_REPLY",
    }
}

context_choice! {
    /// The answer that a recorded cancel of a task run stored.
    pub enum StoredAnswerWire mirrors StoredAnswer {
        Applied = "APPLIED",
        StopRequested = "STOP_REQUESTED",
    }
}

context_choice! {
    /// Where an accepted signal went first.
    pub enum SignalDeliveryWire mirrors SignalDelivery {
        Delivered = "DELIVERED",
        Buffered = "BUFFERED",
    }
}

context_choice! {
    /// Why a workflow run that a call names is absent.
    pub enum AbsenceWire mirrors WorkflowAbsenceReason {
        RunNotFound = "RUN_NOT_FOUND",
        RunDroppedByRetention = "RUN_DROPPED_BY_RETENTION",
        RunDroppedOutsideRetention = "RUN_DROPPED_OUTSIDE_RETENTION",
        RunNotFoundMayStillCommit = "RUN_NOT_FOUND_MAY_STILL_COMMIT",
    }
}

context_choice! {
    /// Why the token of a wait member does not belong to the member.
    pub enum TokenMismatchWire mirrors TokenMismatch {
        AnotherRun = "ANOTHER_RUN",
        OfPublishedValue = "OF_PUBLISHED_VALUE",
        OfState = "OF_STATE",
        AnotherValue = "ANOTHER_VALUE",
        NotReadable = "NOT_READABLE",
    }
}

context_union! {
    /// Why an other-run wait member was refused. A run of another definition
    /// names the definition that it has.
    pub enum ChangeRefusalWire, tag "kind" {
        RunNotFound = "run_not_found" {},
        RunNotFoundMayStillCommit = "run_not_found_may_still_commit" {},
        RunDroppedByRetention = "run_dropped_by_retention" {},
        RunDroppedOutsideRetention = "run_dropped_outside_retention" {},
        WaitTargetRunsInsideWakeUp = "wait_target_runs_inside_wake_up" {},
        RunOfAnotherDefinition = "run_of_another_definition" { found: NameText },
        PublishedValueNotDeclared = "published_value_not_declared" {
            value_name: NameText,
            definition: NameText,
        },
        TokenOfAnotherRun = "token_of_another_run" { cause: TokenMismatchWire },
    }
}

impl From<ChangeMemberRefusal> for ChangeRefusalWire {
    fn from(refusal: ChangeMemberRefusal) -> Self {
        match refusal {
            ChangeMemberRefusal::RunNotFound => Self::RunNotFound {},
            ChangeMemberRefusal::RunNotFoundMayStillCommit => Self::RunNotFoundMayStillCommit {},
            ChangeMemberRefusal::RunDroppedByRetention => Self::RunDroppedByRetention {},
            ChangeMemberRefusal::RunDroppedOutsideRetention => Self::RunDroppedOutsideRetention {},
            ChangeMemberRefusal::WaitTargetRunsInsideWakeUp => Self::WaitTargetRunsInsideWakeUp {},
            ChangeMemberRefusal::RunOfAnotherDefinition { found } => Self::RunOfAnotherDefinition {
                found: name_text_of(&found),
            },
            ChangeMemberRefusal::PublishedValueNotDeclared {
                value_name,
                definition,
            } => Self::PublishedValueNotDeclared {
                value_name: Text(value_name),
                definition: Text(definition),
            },
            ChangeMemberRefusal::TokenOfAnotherRun { cause } => Self::TokenOfAnotherRun {
                cause: cause.into(),
            },
        }
    }
}

context_union! {
    /// Why a recorded read of another run was refused. A run of another
    /// definition names the definition that it has.
    pub enum ReadRefusalWire, tag "kind" {
        RunNotFound = "run_not_found" {},
        RunNotFoundMayStillCommit = "run_not_found_may_still_commit" {},
        RunDroppedByRetention = "run_dropped_by_retention" {},
        RunDroppedOutsideRetention = "run_dropped_outside_retention" {},
        RunOfAnotherDefinition = "run_of_another_definition" { found: NameText },
    }
}

impl From<RecordedReadRefusal> for ReadRefusalWire {
    fn from(refusal: RecordedReadRefusal) -> Self {
        match refusal {
            RecordedReadRefusal::RunNotFound => Self::RunNotFound {},
            RecordedReadRefusal::RunNotFoundMayStillCommit => Self::RunNotFoundMayStillCommit {},
            RecordedReadRefusal::RunDroppedByRetention => Self::RunDroppedByRetention {},
            RecordedReadRefusal::RunDroppedOutsideRetention => Self::RunDroppedOutsideRetention {},
            RecordedReadRefusal::RunOfAnotherDefinition { found } => Self::RunOfAnotherDefinition {
                found: name_text_of(&found),
            },
        }
    }
}

context_choice! {
    /// Why a body suspended at its frontier.
    pub enum SuspendReasonWire mirrors DurableSuspendReason {
        WaitingOnStep = "WAITING_ON_STEP",
        WaitingOnChild = "WAITING_ON_CHILD",
        WaitingOnSleep = "WAITING_ON_SLEEP",
        WaitingOnStopSteps = "WAITING_ON_STOP_STEPS",
        WaitingOnInlineRetry = "WAITING_ON_INLINE_RETRY",
        WaitingOnDatabaseStepRetry = "WAITING_ON_DATABASE_STEP_RETRY",
        WaitingOnOpenWait = "WAITING_ON_OPEN_WAIT",
        StopPending = "STOP_PENDING",
    }
}

context_record! {
    /// A workflow run by its id and the retention class that names its leaves
    /// (or `not_known` for an id-only request ref).
    pub struct RunLocationWire {
        workflow_run_id: Uuid,
        retention: LocationRetentionWire,
    }
}

context_record! {
    /// A task run by its id and the retention class that names its leaves
    /// (or `not_known` for an id-only request ref).
    pub struct TaskLocationWire {
        task_run_id: Uuid,
        retention: LocationRetentionWire,
    }
}

context_record! {
    /// The receiver of a signal in an answer. A context call names it with its retention;
    /// a call of the app outside the run (`wait_reply`) names it with the class id.
    pub struct SignalReceiverWire {
        workflow_run_id: Uuid,
        retention: RetentionWire,
        retention_class_id: Int<1, INT2_MAXIMUM>,
    }
}

context_record! {
    /// The handle of a started step, child run, sleep or stop call.
    pub struct HandleWire {
        step_seq: Int32,
        kind: StepKindWire,
        task_run_id: Option<Uuid>,
        child_workflow_run_id: Option<Uuid>,
    }
}

context_record! {
    /// The failure of a child that was refused at its start.
    pub struct ChildRefusalWire {
        error_code: ErrorCodeText,
        error_message: Option<MessageText>,
        ended_at: Option<DateTime<Utc>>,
    }
}

context_record! {
    /// The handle of a started child. `refused` holds the failure of a child
    /// that began no run; `null`: its run began.
    pub struct StartedChildWire {
        step_seq: Int32,
        kind: StepKindWire,
        task_run_id: Option<Uuid>,
        child_workflow_run_id: Option<Uuid>,
        refused: Option<ChildRefusalWire>,
    }
}

impl From<StartedChild> for StartedChildWire {
    fn from(started: StartedChild) -> Self {
        let handle = HandleWire::from(started.handle);
        Self {
            step_seq: handle.step_seq,
            kind: handle.kind,
            task_run_id: handle.task_run_id,
            child_workflow_run_id: handle.child_workflow_run_id,
            refused: match started.start {
                ChildStart::Began => None,
                ChildStart::Refused(refusal) => Some(ChildRefusalWire {
                    error_code: Text(refusal.error_code),
                    error_message: refusal.error_message.map(MessageText),
                    ended_at: refusal.ended_at,
                }),
            },
        }
    }
}

impl From<DurableHandle> for HandleWire {
    fn from(handle: DurableHandle) -> Self {
        Self {
            step_seq: Int32(handle.step_seq),
            kind: handle.kind.into(),
            task_run_id: handle.task_run_id,
            child_workflow_run_id: handle.child_workflow_run_id,
        }
    }
}

impl From<HandleWire> for DurableHandle {
    fn from(wire: HandleWire) -> Self {
        Self {
            step_seq: wire.step_seq.0,
            kind: wire.kind.into(),
            task_run_id: wire.task_run_id,
            child_workflow_run_id: wire.child_workflow_run_id,
        }
    }
}

context_union! {
    /// How a step ended: its plain output, its declared failure, a cancel or a
    /// release.
    pub enum StepOutcomeWire, tag "kind" {
        Succeeded = "succeeded" { output: UserJson },
        Failed = "failed" {
            error_code: ErrorCodeText,
            error_message: Option<MessageText>,
            error_data: Option<UserJson>,
            ended_at: Option<DateTime<Utc>>,
            deadline_cause: Option<Code<DeadlineCause>>,
        },
        Cancelled = "cancelled" {
            ended_at: Option<DateTime<Utc>>,
            cancel_cause: Option<Code<CancelCause>>,
            deadline_cause: Option<Code<DeadlineCause>>,
        },
        KeptRunning = "kept_running" { child_run: Uuid, parent_ended_at: DateTime<Utc> },
    }
}

impl From<DurableStepOutcome> for StepOutcomeWire {
    fn from(outcome: DurableStepOutcome) -> Self {
        match outcome {
            DurableStepOutcome::Succeeded(output) => Self::Succeeded {
                output: UserJson(output.into()),
            },
            DurableStepOutcome::Failed {
                error_code,
                error_message,
                error_data,
                ended_at,
                deadline_cause,
            } => Self::Failed {
                error_code: Text(error_code),
                error_message: error_message.map(MessageText),
                error_data: error_data.map(|data| UserJson(data.into())),
                ended_at,
                deadline_cause: deadline_cause.map(Code),
            },
            DurableStepOutcome::Cancelled {
                ended_at,
                cancel_cause,
                deadline_cause,
            } => Self::Cancelled {
                ended_at,
                cancel_cause: cancel_cause.map(Code),
                deadline_cause: deadline_cause.map(Code),
            },
            DurableStepOutcome::KeptRunning {
                child,
                parent_ended_at,
            } => Self::KeptRunning {
                child_run: child,
                parent_ended_at,
            },
        }
    }
}

context_record! {
    /// A signal that a wait took. A reply names it.
    pub struct ReceivedSignalWire {
        signal_seq: LongText,
        payload: UserJson,
        match_key: Option<MatchKeyText>,
        sent_at: DateTime<Utc>,
        dedup_digest: Uuid,
    }
}

impl From<ReceivedSignal> for ReceivedSignalWire {
    fn from(signal: ReceivedSignal) -> Self {
        Self {
            signal_seq: Decimal(signal.signal_seq),
            payload: UserJson(signal.payload.into()),
            match_key: signal.match_key.map(Text),
            sent_at: signal.sent_at,
            dedup_digest: signal.dedup_digest,
        }
    }
}

impl From<ReceivedSignalWire> for ReceivedSignal {
    fn from(wire: ReceivedSignalWire) -> Self {
        Self {
            signal_seq: wire.signal_seq.0,
            payload: wire.payload.into_bytes(),
            match_key: wire.match_key.map(String::from),
            sent_at: wire.sent_at,
            dedup_digest: wire.dedup_digest,
        }
    }
}

context_record! {
    /// A signal that this run sent with a reply type: the receiving run and the
    /// identity of the signal in it (request form: retention may be `not_known`).
    pub struct SentSignalWire {
        receiver: RunLocationWire,
        dedup_digest: Uuid,
    }
}

context_record! {
    /// A signal returned by an answer: the receiver's retention is always known.
    pub struct KnownSentSignalWire {
        receiver: SignalReceiverWire,
        dedup_digest: Uuid,
    }
}

impl KnownSentSignalWire {
    /// `retention`: the retention of the class of the receiver.
    pub fn of(sent: SentSignalRef, retention: RetentionWire) -> Self {
        let WorkflowRunLocation {
            workflow_run_id,
            retention_class_id,
        } = sent.receiver;
        Self {
            receiver: SignalReceiverWire {
                workflow_run_id,
                retention,
                retention_class_id: Int(i64::from(retention_class_id)),
            },
            dedup_digest: sent.dedup_digest,
        }
    }
}

context_union! {
    /// The time of a sleep or of the bound of a wait: a length from the
    /// database time of the call, or an instant.
    pub enum TimerWire, tag "kind" {
        AfterDuration = "after_duration" { duration_micros: SignedMicros },
        Until = "until" { instant: DateTime<Utc> },
    }
}

impl From<TimerWire> for GraphTimerTarget {
    fn from(wire: TimerWire) -> Self {
        match wire {
            TimerWire::AfterDuration { duration_micros } => Self::AfterDuration {
                duration_micros: duration_micros.0,
            },
            TimerWire::Until { instant } => Self::Until(instant),
        }
    }
}

context_record! {
    /// The end request of the run, as a wait took it.
    pub struct EndRequestedWire {
        requested_at: DateTime<Utc>,
        window_ends_at: DateTime<Utc>,
        command_id: Uuid,
        reason: TakenReasonText,
    }
}

impl From<EndRequested> for EndRequestedWire {
    fn from(requested: EndRequested) -> Self {
        Self {
            requested_at: requested.requested_at,
            window_ends_at: requested.window_ends_at,
            command_id: requested.command_id,
            reason: Text(requested.reason),
        }
    }
}
