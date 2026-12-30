//! The answers of the context calls on the wire, part two: end requests,
//! commands, cancels, reads of other runs and waits. Each mirrors its core
//! answer type field for field; an enum is a tagged union with the tag `kind`.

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

use crate::durable::recorded_calls::{
    RecordedEndRequest, RecordedRead, RecordedTaskRunCancel, RecordedWorkflowCommand,
};
use crate::durable::waits::{ChangeAnswer, WaitAllAnswer, WaitAllMemberAnswer, WaitFirstAnswer};
use crate::durable::wire_context::members::{
    name_text_of, AbsenceWire, ChangeRefusalWire, EndRequestedWire, ErrorCodeText, LongText,
    NameText, ReadRefusalWire, ReceivedSignalWire, ReplyNotComingWire, RunEndKindWire,
    StepOutcomeWire, StoredAnswerWire, StoredBytes, TaskEndOutcomeWire, WorkflowRunStateWire,
};
use crate::durable::wire_context::scalars::{Count, Int32, MessageText, Small};
use perennial_core_model::catalog::{CancelCause, DeadlineCause};
use perennial_core_model::core::defaults::WAIT_MEMBER_MAXIMUM;
use perennial_core_model::core::value_codec::{CodecRole, CodecRoot};
use perennial_core_model::wire::code::Code;
use perennial_core_model::wire::scalars::{Decimal, Items, RawBytes, Text};
use perennial_core_store::broker::public_state::{PublicTaskRunState, PublicWorkflowRunState};
use perennial_core_store::workflow_engine::change_waiters::{
    EndFailure, FailureMessage, ObservedFact, TaskEndFailure,
};
use perennial_core_store::workflow_engine::lifecycle::{CommandAnswer, CommandRefusal};
use perennial_core_store::workflow_engine::signals::{EndRequestAnswer, EndRequestRefusal};

context_union! {
    /// The answer of an end request that the target took.
    pub enum EndRequestAnswerWire, tag "kind" {
        Recorded = "recorded" { window_ends_at: DateTime<Utc> },
        AlreadyRequested = "already_requested" { window_ends_at: DateTime<Utc> },
        AlreadyApplied = "already_applied" { window_ends_at: DateTime<Utc> },
    }
}

impl From<EndRequestAnswer> for EndRequestAnswerWire {
    fn from(answer: EndRequestAnswer) -> Self {
        match answer {
            EndRequestAnswer::Recorded { window_ends_at } => Self::Recorded { window_ends_at },
            EndRequestAnswer::AlreadyRequested { window_ends_at } => {
                Self::AlreadyRequested { window_ends_at }
            }
            EndRequestAnswer::AlreadyApplied { window_ends_at } => {
                Self::AlreadyApplied { window_ends_at }
            }
        }
    }
}

context_union! {
    /// Why the target refused an end request.
    pub enum EndRequestRefusalWire, tag "kind" {
        RunOfAnotherDefinition = "run_of_another_definition" { found: NameText },
        NotAllowedInState = "not_allowed_in_state" { state: WorkflowRunStateWire },
        RunAlreadyEnded = "run_already_ended" {
            state: WorkflowRunStateWire,
            ended_at: DateTime<Utc>,
        },
        CommandOnOwnRun = "command_on_own_run" {},
        RequestRecordLostToRetention = "request_record_lost_to_retention" {
            deleted_below: Option<DateTime<Utc>>,
        },
    }
}

impl From<EndRequestRefusal> for EndRequestRefusalWire {
    fn from(refusal: EndRequestRefusal) -> Self {
        match refusal {
            EndRequestRefusal::RunOfAnotherDefinition { found } => Self::RunOfAnotherDefinition {
                found: name_text_of(&found),
            },
            EndRequestRefusal::NotAllowedInState { state } => Self::NotAllowedInState {
                state: state.into(),
            },
            EndRequestRefusal::RunAlreadyEnded { state, ended_at } => Self::RunAlreadyEnded {
                state: state.into(),
                ended_at,
            },
            EndRequestRefusal::CommandOnOwnRun => Self::CommandOnOwnRun {},
            EndRequestRefusal::RequestRecordLostToRetention { deleted_below } => {
                Self::RequestRecordLostToRetention { deleted_below }
            }
        }
    }
}

context_union! {
    /// The recorded answer of an end request of another run.
    pub enum RecordedEndRequestWire, tag "kind" {
        Answered = "answered" { answer: EndRequestAnswerWire },
        Refused = "refused" { refusal: EndRequestRefusalWire },
        Absent = "absent" { reason: AbsenceWire },
    }
}

impl From<RecordedEndRequest> for RecordedEndRequestWire {
    fn from(recorded: RecordedEndRequest) -> Self {
        match recorded {
            RecordedEndRequest::Answered(answer) => Self::Answered {
                answer: answer.into(),
            },
            RecordedEndRequest::Refused(refusal) => Self::Refused {
                refusal: refusal.into(),
            },
            RecordedEndRequest::Absent(reason) => Self::Absent {
                reason: reason.into(),
            },
        }
    }
}

context_union! {
    /// The answer of a command that the target took.
    pub enum CommandAnswerWire, tag "kind" {
        Applied = "applied" { applied_at: DateTime<Utc> },
        AlreadyApplied = "already_applied" { applied_at: DateTime<Utc> },
        AlreadyInTargetState = "already_in_target_state" { state: WorkflowRunStateWire },
        VersionMoveRecorded = "version_move_recorded" {
            version: Small,
            applied_at: DateTime<Utc>,
        },
    }
}

impl From<CommandAnswer> for CommandAnswerWire {
    fn from(answer: CommandAnswer) -> Self {
        match answer {
            CommandAnswer::Applied { applied_at } => Self::Applied { applied_at },
            CommandAnswer::AlreadyApplied { applied_at } => Self::AlreadyApplied { applied_at },
            CommandAnswer::AlreadyInTargetState { state } => Self::AlreadyInTargetState {
                state: state.into(),
            },
            CommandAnswer::VersionMoveRecorded {
                version,
                applied_at,
            } => Self::VersionMoveRecorded {
                version: Small(version),
                applied_at,
            },
        }
    }
}

context_union! {
    /// Why the target refused a command. A quarantine id crosses as the
    /// decimal text of its event sequence.
    pub enum CommandRefusalWire, tag "kind" {
        NotAllowedInState = "not_allowed_in_state" { state: WorkflowRunStateWire },
        RunAlreadyEnded = "run_already_ended" {
            state: WorkflowRunStateWire,
            ended_at: DateTime<Utc>,
        },
        NotQuarantined = "not_quarantined" { state: WorkflowRunStateWire },
        QuarantineNotCurrent = "quarantine_not_current" { current: LongText },
        CommandOnOwnRun = "command_on_own_run" {},
        RequestRecordLostToRetention = "request_record_lost_to_retention" {
            deleted_below: DateTime<Utc>,
        },
        RunOfAnotherDefinition = "run_of_another_definition" { found: NameText },
        VersionNotRegistered = "version_not_registered" { version: Small },
        VersionMoveChangesRunLimit = "version_move_changes_run_limit" { version: Small },
        VersionMoveDropsBufferedSignal = "version_move_drops_buffered_signal" {
            version: Small,
            signal: NameText,
        },
    }
}

impl From<CommandRefusal> for CommandRefusalWire {
    fn from(refusal: CommandRefusal) -> Self {
        match refusal {
            CommandRefusal::NotAllowedInState { state } => Self::NotAllowedInState {
                state: state.into(),
            },
            CommandRefusal::RunAlreadyEnded { state, ended_at } => Self::RunAlreadyEnded {
                state: state.into(),
                ended_at,
            },
            CommandRefusal::NotQuarantined { state } => Self::NotQuarantined {
                state: state.into(),
            },
            CommandRefusal::QuarantineNotCurrent { current } => Self::QuarantineNotCurrent {
                current: Decimal(current.event_seq()),
            },
            CommandRefusal::CommandOnOwnRun => Self::CommandOnOwnRun {},
            CommandRefusal::RequestRecordLostToRetention { deleted_below } => {
                Self::RequestRecordLostToRetention { deleted_below }
            }
            CommandRefusal::RunOfAnotherDefinition { found } => Self::RunOfAnotherDefinition {
                found: name_text_of(&found),
            },
            CommandRefusal::VersionNotRegistered { version } => Self::VersionNotRegistered {
                version: Small(version),
            },
            CommandRefusal::VersionMoveChangesRunLimit { version } => {
                Self::VersionMoveChangesRunLimit {
                    version: Small(version),
                }
            }
            CommandRefusal::VersionMoveDropsBufferedSignal { version, signal } => {
                Self::VersionMoveDropsBufferedSignal {
                    version: Small(version),
                    signal: Text(signal),
                }
            }
        }
    }
}

context_union! {
    /// The recorded answer of a command on another workflow run.
    pub enum RecordedCommandWire, tag "kind" {
        Answered = "answered" { answer: CommandAnswerWire },
        Refused = "refused" { refusal: CommandRefusalWire },
        Absent = "absent" { reason: AbsenceWire },
    }
}

impl From<RecordedWorkflowCommand> for RecordedCommandWire {
    fn from(recorded: RecordedWorkflowCommand) -> Self {
        match recorded {
            RecordedWorkflowCommand::Answered(answer) => Self::Answered {
                answer: answer.into(),
            },
            RecordedWorkflowCommand::Refused(refusal) => Self::Refused {
                refusal: refusal.into(),
            },
            RecordedWorkflowCommand::Absent(reason) => Self::Absent {
                reason: reason.into(),
            },
        }
    }
}

context_union! {
    /// The recorded answer of a cancel of a task run.
    pub enum RecordedCancelWire, tag "kind" {
        Applied = "applied" { applied_at: DateTime<Utc>, answer: StoredAnswerWire },
        AlreadyCancelling = "already_cancelling" { stop_requested_at: DateTime<Utc> },
        AlreadyEnded = "already_ended" { outcome: RunEndKindWire, ended_at: DateTime<Utc> },
        RefusedTaskRunning = "refused_task_running" {},
        TaskRunIsStepOfWorkflowRun = "task_run_is_step_of_workflow_run" {
            workflow_run_id: Uuid,
        },
        RunOfAnotherDefinition = "run_of_another_definition" { found: NameText },
        Absent = "absent" { reason: AbsenceWire },
    }
}

impl From<RecordedTaskRunCancel> for RecordedCancelWire {
    fn from(recorded: RecordedTaskRunCancel) -> Self {
        match recorded {
            RecordedTaskRunCancel::Applied { applied_at, answer } => Self::Applied {
                applied_at,
                answer: answer.into(),
            },
            RecordedTaskRunCancel::AlreadyCancelling { stop_requested_at } => {
                Self::AlreadyCancelling { stop_requested_at }
            }
            RecordedTaskRunCancel::AlreadyEnded { outcome, ended_at } => Self::AlreadyEnded {
                outcome: outcome.into(),
                ended_at,
            },
            RecordedTaskRunCancel::RefusedTaskRunning => Self::RefusedTaskRunning {},
            RecordedTaskRunCancel::TaskRunIsStepOfWorkflowRun { workflow_run_id } => {
                Self::TaskRunIsStepOfWorkflowRun { workflow_run_id }
            }
            RecordedTaskRunCancel::RunOfAnotherDefinition { found } => {
                Self::RunOfAnotherDefinition {
                    found: name_text_of(&found),
                }
            }
            RecordedTaskRunCancel::Absent(reason) => Self::Absent {
                reason: reason.into(),
            },
        }
    }
}

context_union! {
    /// The recorded answer of a read of another run. State reads cross as the
    /// full public state (`PublicWorkflowRunState`, `PublicTaskRunState`); a
    /// published value stays in its stored form next to its codec root. The kind
    /// of the step that published a value of a workflow run decides its codec
    /// role; a task run publishes under one role.
    pub enum RecordedReadWire, tag "kind" {
        WorkflowState = "workflow_state" { state: Box<PublicWorkflowRunState> },
        TaskState = "task_state" { state: Box<PublicTaskRunState> },
        WorkflowPublished = "workflow_published" {
            step_seq: Int32,
            stored_value: StoredBytes,
            codec_role: Code<CodecRole>,
            codec_root: Uuid,
        },
        TaskPublished = "task_published" {
            publish_count: Int32,
            stored_value: StoredBytes,
            codec_root: CodecRoot,
        },
        NotPublished = "not_published" {},
        Refused = "refused" { refusal: ReadRefusalWire },
    }
}

impl From<RecordedRead> for RecordedReadWire {
    fn from(read: RecordedRead) -> Self {
        match read {
            RecordedRead::WorkflowState { state } => Self::WorkflowState { state },
            RecordedRead::TaskState { state } => Self::TaskState { state },
            RecordedRead::WorkflowPublished {
                step_seq,
                stored_value,
                codec_role,
                codec_root,
            } => Self::WorkflowPublished {
                step_seq: Int32(step_seq),
                stored_value: RawBytes(stored_value),
                codec_role: Code(codec_role),
                codec_root,
            },
            RecordedRead::TaskPublished {
                publish_count,
                stored_value,
                codec_root,
            } => Self::TaskPublished {
                publish_count: Int32(publish_count),
                stored_value: RawBytes(stored_value),
                codec_root,
            },
            RecordedRead::NotPublished => Self::NotPublished {},
            RecordedRead::Refused(refusal) => Self::Refused {
                refusal: refusal.into(),
            },
        }
    }
}

context_union! {
    /// A fact of another run that answered a wait member. `WorkflowState`
    /// crosses as the full public state; ended facts carry `ended_at` and
    /// `cancel_cause` / `deadline_cause`; stored values stay in their stored
    /// form next to their codec root.
    pub enum ObservedFactWire, tag "kind" {
        WorkflowEnded = "workflow_ended" {
            state: WorkflowRunStateWire,
            ended_at: DateTime<Utc>,
            cancel_cause: Option<Code<CancelCause>>,
            deadline_cause: Option<Code<DeadlineCause>>,
            failure: Option<EndFailureWire>,
            stored_result: Option<StoredBytes>,
            codec_root: Uuid,
        },
        WorkflowState = "workflow_state" {
            state: Box<PublicWorkflowRunState>,
            state_change_seq: Int32,
        },
        WorkflowPublished = "workflow_published" {
            step_seq: Int32,
            publish_count: Int32,
            value_name_id: Int32,
            stored_value: StoredBytes,
            codec_role: Code<CodecRole>,
            codec_root: Uuid,
        },
        TaskEnded = "task_ended" {
            outcome: TaskEndOutcomeWire,
            ended_at: DateTime<Utc>,
            cancel_cause: Option<Code<CancelCause>>,
            deadline_cause: Option<Code<DeadlineCause>>,
            failure: Option<TaskEndFailureWire>,
            stored_result: Option<StoredBytes>,
            codec_root: CodecRoot,
        },
        TaskPublished = "task_published" {
            publish_count: Int32,
            value_name_id: Int32,
            stored_value: StoredBytes,
            codec_root: CodecRoot,
        },
    }
}

context_union! {
    /// The message of a failed run: given, or not given by the run.
    pub enum FailureMessageWire, tag "kind" {
        Given = "given" { text: MessageText },
        NotGiven = "not_given" {},
    }
}

context_record! {
    /// Why a run ended FAILED: its code and its message.
    pub struct EndFailureWire {
        error_code: ErrorCodeText,
        message: FailureMessageWire,
    }
}

context_record! {
    /// Why a task run ended FAILED: its code, its message, and its declared
    /// error data in the stored form (absent when the run stored none).
    pub struct TaskEndFailureWire {
        error_code: ErrorCodeText,
        message: FailureMessageWire,
        stored_error_data: Option<StoredBytes>,
    }
}

impl From<TaskEndFailure> for TaskEndFailureWire {
    fn from(failure: TaskEndFailure) -> Self {
        let EndFailureWire {
            error_code,
            message,
        } = failure.failure.into();
        Self {
            error_code,
            message,
            stored_error_data: failure.stored_error_data.map(RawBytes),
        }
    }
}

impl From<EndFailure> for EndFailureWire {
    fn from(failure: EndFailure) -> Self {
        Self {
            error_code: Text(failure.code),
            message: match failure.message {
                FailureMessage::Given(text) => FailureMessageWire::Given {
                    text: MessageText(text),
                },
                FailureMessage::NotGiven => FailureMessageWire::NotGiven {},
            },
        }
    }
}

impl From<ObservedFact> for ObservedFactWire {
    fn from(fact: ObservedFact) -> Self {
        match fact {
            ObservedFact::WorkflowEnded {
                state,
                ended_at,
                cancel_cause,
                deadline_cause,
                failure,
                stored_result,
                codec_root,
            } => Self::WorkflowEnded {
                state: state.into(),
                ended_at,
                cancel_cause: cancel_cause.map(Code),
                deadline_cause: deadline_cause.map(Code),
                failure: failure.map(Into::into),
                stored_result: stored_result.map(RawBytes),
                codec_root,
            },
            ObservedFact::WorkflowState {
                state,
                state_change_seq,
            } => Self::WorkflowState {
                state,
                state_change_seq: Int32(state_change_seq),
            },
            ObservedFact::WorkflowPublished {
                step_seq,
                publish_count,
                value_name_id,
                stored_value,
                codec_role,
                codec_root,
            } => Self::WorkflowPublished {
                step_seq: Int32(step_seq),
                publish_count: Int32(publish_count),
                value_name_id: Int32(value_name_id),
                stored_value: RawBytes(stored_value),
                codec_role: Code(codec_role),
                codec_root,
            },
            ObservedFact::TaskEnded {
                outcome,
                ended_at,
                cancel_cause,
                deadline_cause,
                failure,
                stored_result,
                codec_root,
            } => Self::TaskEnded {
                outcome: outcome.into(),
                ended_at,
                cancel_cause: cancel_cause.map(Code),
                deadline_cause: deadline_cause.map(Code),
                failure: failure.map(Into::into),
                stored_result: stored_result.map(RawBytes),
                codec_root,
            },
            ObservedFact::TaskPublished {
                publish_count,
                value_name_id,
                stored_value,
                codec_root,
            } => Self::TaskPublished {
                publish_count: Int32(publish_count),
                value_name_id: Int32(value_name_id),
                stored_value: RawBytes(stored_value),
                codec_root,
            },
        }
    }
}

context_union! {
    /// The answer of an other-run member.
    pub enum ChangeAnswerWire, tag "kind" {
        Observed = "observed" { fact: ObservedFactWire },
        Refused = "refused" { refusal: ChangeRefusalWire },
        Replied = "replied" { stored_value: StoredBytes, codec_root: Uuid },
        ReplyNotComing = "reply_not_coming" {
            cause: ReplyNotComingWire,
            receiver_end: WorkflowRunStateWire,
        },
        ReplySignalNotFound = "reply_signal_not_found" {},
        EndedValueTooLarge = "ended_value_too_large" { end: RunEndKindWire },
    }
}

impl From<ChangeAnswer> for ChangeAnswerWire {
    fn from(answer: ChangeAnswer) -> Self {
        match answer {
            ChangeAnswer::Observed(fact) => Self::Observed { fact: fact.into() },
            ChangeAnswer::Refused(refusal) => Self::Refused {
                refusal: refusal.into(),
            },
            ChangeAnswer::Replied {
                stored_value,
                codec_root,
            } => Self::Replied {
                stored_value: RawBytes(stored_value),
                codec_root,
            },
            ChangeAnswer::ReplyNotComing {
                cause,
                receiver_end,
            } => Self::ReplyNotComing {
                cause: cause.into(),
                receiver_end: receiver_end.into(),
            },
            ChangeAnswer::ReplySignalNotFound => Self::ReplySignalNotFound {},
            ChangeAnswer::EndedValueTooLarge { end } => {
                Self::EndedValueTooLarge { end: end.into() }
            }
        }
    }
}

context_union! {
    /// The answer of a wait for the first of its members. `member` is the
    /// index of the member in the call.
    pub enum WaitFirstAnswerWire, tag "kind" {
        StepEnded = "step_ended" { member: Count, outcome: StepOutcomeWire },
        SignalReceived = "signal_received" { member: Count, signal: ReceivedSignalWire },
        EndRequested = "end_requested" { member: Count, requested: EndRequestedWire },
        Changed = "changed" { member: Count, answer: ChangeAnswerWire },
        TimeReached = "time_reached" { reached_at: DateTime<Utc> },
    }
}

impl From<WaitFirstAnswer> for WaitFirstAnswerWire {
    fn from(answer: WaitFirstAnswer) -> Self {
        match answer {
            WaitFirstAnswer::StepEnded { member, outcome } => Self::StepEnded {
                member: Count(member),
                outcome: outcome.into(),
            },
            WaitFirstAnswer::SignalReceived { member, signal } => Self::SignalReceived {
                member: Count(member),
                signal: signal.into(),
            },
            WaitFirstAnswer::EndRequested { member, requested } => Self::EndRequested {
                member: Count(member),
                requested: requested.into(),
            },
            WaitFirstAnswer::Changed { member, answer } => Self::Changed {
                member: Count(member),
                answer: answer.into(),
            },
            WaitFirstAnswer::TimeReached { reached_at } => Self::TimeReached { reached_at },
        }
    }
}

context_union! {
    /// The answer of one member of a wait for all.
    pub enum MemberAnswerWire, tag "kind" {
        Step = "step" { outcome: StepOutcomeWire },
        Change = "change" { answer: ChangeAnswerWire },
    }
}

impl From<WaitAllMemberAnswer> for MemberAnswerWire {
    fn from(answer: WaitAllMemberAnswer) -> Self {
        match answer {
            WaitAllMemberAnswer::Step(outcome) => Self::Step {
                outcome: outcome.into(),
            },
            WaitAllMemberAnswer::Change(answer) => Self::Change {
                answer: answer.into(),
            },
        }
    }
}

context_union! {
    /// The answer of a wait for all. `member` of an early answer is its index
    /// among the early members.
    pub enum WaitAllAnswerWire, tag "kind" {
        AllEnded = "all_ended" { members: Items<MemberAnswerWire, WAIT_MEMBER_MAXIMUM> },
        EarlySignal = "early_signal" { member: Count, signal: ReceivedSignalWire },
        EarlyEndRequest = "early_end_request" { member: Count, requested: EndRequestedWire },
        TimeReached = "time_reached" { reached_at: DateTime<Utc> },
    }
}

impl From<WaitAllAnswer> for WaitAllAnswerWire {
    fn from(answer: WaitAllAnswer) -> Self {
        match answer {
            WaitAllAnswer::AllEnded { members } => Self::AllEnded {
                members: Items(members.into_iter().map(Into::into).collect()),
            },
            WaitAllAnswer::EarlySignal { member, signal } => Self::EarlySignal {
                member: Count(member),
                signal: signal.into(),
            },
            WaitAllAnswer::EarlyEndRequest { member, requested } => Self::EarlyEndRequest {
                member: Count(member),
                requested: requested.into(),
            },
            WaitAllAnswer::TimeReached { reached_at } => Self::TimeReached { reached_at },
        }
    }
}
