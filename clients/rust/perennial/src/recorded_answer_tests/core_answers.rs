//! The core value of each recorded answer to a call of a durable body.
//!
//! The bridges of the other clients read these answers from their wire form. This client gets the core value itself, so
//! the record has to come back into it: the core reads the wire form, and [`CoreForm`] takes the core value out.

use perennial_core::host::{
    ChangeAnswer, ChangeMemberRefusal, CommandAnswer, CommandRefusal, ContextAnswer, DurableHandle,
    DurableStepOutcome, EndFailure, EndRequestAnswer, EndRequestRefusal, EndRequested,
    FailureMessage, KeptUntil, ObservedFact, RecordBegun, RecordedEndRequest, RecordedLimit,
    RecordedRead, RecordedReadRefusal, RecordedRunRefusal, RecordedSend, RecordedSignal,
    RecordedSignalOrStart, RecordedSignalOrStartRefusal, RecordedSignalRefusal, RecordedStart,
    RecordedStartWithSignalRefusal, RecordedTaskRunCancel, RecordedWorkflowCommand,
    ReplayedRunState, SignalRefusal, SignalSendAnswer, TaskEndFailure, WaitAllAnswer,
    WaitAllMemberAnswer, WaitFirstAnswer,
};
use perennial_core::operations::reads::SentSignalRef;
use perennial_core::operations::wire::context::answers::*;
use perennial_core::operations::wire::context::members::*;
use perennial_core::operations::wire::context::wait_answers::*;
use perennial_core::operations::wire::families::sends::values::RetentionWire;
use perennial_core::operations::wire::read::{ReadWire, Reader, ValueArea};
use perennial_core::operations::wire::scalars::Items;
use perennial_core::refusal::RegisteredName;
use serde_json::{Value, json};

/// The core value of a wire form.
trait CoreForm {
    type Core;
    fn core(self) -> Self::Core;
}

impl<W: CoreForm> CoreForm for Option<W> {
    type Core = Option<W::Core>;
    fn core(self) -> Option<W::Core> {
        self.map(CoreForm::core)
    }
}

/// The wire forms with a conversion of the core.
macro_rules! core_converts {
    ($($wire:ty => $core:ty),+ $(,)?) => {
        $(impl CoreForm for $wire {
            type Core = $core;
            fn core(self) -> $core {
                self.into()
            }
        })+
    };
}

core_converts! {
    HandleWire => DurableHandle,
    ReceivedSignalWire => perennial_core::host::ReceivedSignal,
}

fn name_of(text: NameText) -> RegisteredName {
    RegisteredName::new(text.into()).expect("a registered name")
}

/// From its serialized form: the core gives a client no name for the type of the receiver.
fn sent_signal(sent: &KnownSentSignalWire) -> SentSignalRef {
    let sent = json!({
        "receiver": {
            "workflow_run_id": sent.receiver.workflow_run_id,
            "retention_class_id": sent.receiver.retention_class_id.0,
        },
        "dedup_digest": sent.dedup_digest,
    });
    serde_json::from_value(sent).expect("a sent signal")
}

impl CoreForm for StepOutcomeWire {
    type Core = DurableStepOutcome;
    fn core(self) -> DurableStepOutcome {
        match self {
            Self::Succeeded { output } => DurableStepOutcome::Succeeded(output.into_bytes()),
            Self::Failed {
                error_code,
                error_message,
                error_data,
                ended_at,
                deadline_cause,
            } => DurableStepOutcome::Failed {
                error_code: error_code.into(),
                error_message: error_message.map(|text| text.0),
                error_data: error_data.map(|data| data.into_bytes()),
                ended_at,
                deadline_cause: deadline_cause.map(|code| code.0),
            },
            Self::Cancelled {
                ended_at,
                cancel_cause,
                deadline_cause,
            } => DurableStepOutcome::Cancelled {
                ended_at,
                cancel_cause: cancel_cause.map(|code| code.0),
                deadline_cause: deadline_cause.map(|code| code.0),
            },
            Self::KeptRunning {
                child_run,
                parent_ended_at,
            } => DurableStepOutcome::KeptRunning {
                child: child_run,
                parent_ended_at,
            },
        }
    }
}

impl CoreForm for EndRequestedWire {
    type Core = EndRequested;
    fn core(self) -> EndRequested {
        EndRequested {
            requested_at: self.requested_at,
            window_ends_at: self.window_ends_at,
            command_id: self.command_id,
            reason: self.reason.into(),
        }
    }
}

impl CoreForm for RecordedLimitWire {
    type Core = RecordedLimit;
    fn core(self) -> RecordedLimit {
        match self {
            Self::Unlimited {} => RecordedLimit::Unlimited,
            Self::HoldsPlace { run_limit_id } => RecordedLimit::HoldsPlace {
                run_limit_id: run_limit_id.0,
            },
            Self::WaitingForPlace {
                run_limit_id,
                wait_seq,
            } => RecordedLimit::WaitingForPlace {
                run_limit_id: run_limit_id.0,
                wait_seq: wait_seq.get(),
            },
            Self::ArrivesWhenDue {
                run_limit_id,
                arrives_at_micros,
            } => RecordedLimit::ArrivesWhenDue {
                run_limit_id: run_limit_id.0,
                arrives_at_micros: arrives_at_micros.0,
            },
        }
    }
}

impl CoreForm for ReplayedRunWire {
    type Core = ReplayedRunState;
    fn core(self) -> ReplayedRunState {
        match self {
            Self::Open {} => ReplayedRunState::Open,
            Self::Ended { end_kind, kept } => ReplayedRunState::Ended {
                end_kind: end_kind.into(),
                kept: match kept {
                    KeptUntilWire::Forever {} => KeptUntil::Forever,
                    KeptUntilWire::Until { at_micros } => KeptUntil::Until {
                        at_micros: at_micros.0,
                    },
                },
            },
        }
    }
}

impl CoreForm for RunRefusalWire {
    type Core = RecordedRunRefusal;
    fn core(self) -> RecordedRunRefusal {
        match self {
            Self::KeyConflict {
                key_digest,
                existing_run_id,
                existing,
            } => RecordedRunRefusal::KeyConflict {
                key_digest,
                existing_run_id,
                existing: existing.core(),
            },
            Self::RunLimitFull {
                run_limit_id,
                limit_name,
                max_open,
                limit_key_digest,
            } => RecordedRunRefusal::RunLimitFull {
                run_limit_id: run_limit_id.0,
                limit_name: limit_name.into(),
                limit_key_digest,
                max_open: max_open.0,
            },
            Self::InvalidCall { code, field, cause } => RecordedRunRefusal::InvalidCall {
                code: code.0,
                field: field.0,
                cause: cause.into(),
            },
        }
    }
}

impl CoreForm for StartWithSignalRefusalWire {
    type Core = RecordedStartWithSignalRefusal;
    fn core(self) -> RecordedStartWithSignalRefusal {
        match self {
            Self::RunLimitFull {
                run_limit_id,
                limit_name,
                max_open,
                limit_key_digest,
            } => RecordedStartWithSignalRefusal::RunLimitFull {
                run_limit_id: run_limit_id.0,
                limit_name: limit_name.into(),
                limit_key_digest,
                max_open: max_open.0,
            },
            Self::InvalidCall { code, field, cause } => {
                RecordedStartWithSignalRefusal::InvalidCall {
                    code: code.0,
                    field: field.0,
                    cause: cause.into(),
                }
            }
        }
    }
}

impl CoreForm for RecordedSendWire {
    type Core = RecordedSend;
    fn core(self) -> RecordedSend {
        match self {
            Self::Sent { task_run_id, limit } => RecordedSend::Sent {
                task_run_id,
                limit: limit.core(),
            },
            Self::KeyReplayed { task_run_id, run } => RecordedSend::KeyReplayed {
                task_run_id,
                run: run.core(),
            },
            Self::Refused { refusal } => RecordedSend::Refused(refusal.core()),
        }
    }
}

impl CoreForm for RecordedStartWire {
    type Core = RecordedStart;
    fn core(self) -> RecordedStart {
        match self {
            Self::Started {
                workflow_run_id,
                limit,
            } => RecordedStart::Started {
                workflow_run_id,
                limit: limit.core(),
            },
            Self::KeyReplayed {
                workflow_run_id,
                run,
            } => RecordedStart::KeyReplayed {
                workflow_run_id,
                run: run.core(),
            },
            Self::Refused { refusal } => RecordedStart::Refused(refusal.core()),
        }
    }
}

/// The core answer of an accepted signal. Its wire form has the sent signal beside it.
fn signal_answer(answer: SignalAnswerWire, sent: SentSignalRef) -> SignalSendAnswer {
    match answer {
        SignalAnswerWire::Accepted {
            signal_seq,
            delivery,
            buffered,
        } => SignalSendAnswer::Accepted {
            signal_seq: signal_seq.get(),
            delivery: delivery.into(),
            buffered: buffered.0,
            sent,
        },
        SignalAnswerWire::AlreadyApplied {
            signal_seq,
            delivery,
            buffered,
        } => SignalSendAnswer::AlreadyApplied {
            signal_seq: signal_seq.get(),
            delivery: delivery.into(),
            buffered: buffered.map(|count| count.0),
            sent,
        },
        SignalAnswerWire::Duplicate { signal_seq } => SignalSendAnswer::Duplicate {
            signal_seq: signal_seq.get(),
            sent,
        },
    }
}

impl CoreForm for SignalRefusalWire {
    type Core = SignalRefusal;
    fn core(self) -> SignalRefusal {
        match self {
            Self::RunEnding {} => SignalRefusal::RunEnding,
            Self::RunEnded { end, ended_at } => SignalRefusal::RunEnded {
                end: end.into(),
                ended_at,
            },
            Self::RunOfAnotherDefinition { found } => SignalRefusal::RunOfAnotherDefinition {
                found: name_of(found),
            },
            Self::NotDeclared {} => SignalRefusal::NotDeclared,
            Self::BufferFull { buffer_limit } => SignalRefusal::BufferFull {
                buffer_limit: buffer_limit.0,
            },
            Self::DedupKeyConflict { first_sent_at } => {
                SignalRefusal::DedupKeyConflict { first_sent_at }
            }
            Self::PayloadOverLimit {
                stored_bytes,
                limit_bytes,
            } => SignalRefusal::PayloadOverLimit {
                stored_bytes: stored_bytes.0,
                limit_bytes: limit_bytes.0,
            },
        }
    }
}

impl CoreForm for RecordedSignalWire {
    type Core = RecordedSignal;
    fn core(self) -> RecordedSignal {
        match self {
            Self::Accepted { answer, sent } => {
                let sent = sent_signal(&sent);
                RecordedSignal::Accepted {
                    answer: signal_answer(answer, sent),
                    sent,
                }
            }
            Self::Refused { refusal } => RecordedSignal::Refused(match refusal {
                RecordedSignalRefusalWire::Signal { refusal } => {
                    RecordedSignalRefusal::Signal(refusal.core())
                }
                RecordedSignalRefusalWire::Absent { reason } => {
                    RecordedSignalRefusal::Absent(reason.into())
                }
            }),
        }
    }
}

impl CoreForm for SignalOrStartRefusalWire {
    type Core = RecordedSignalOrStartRefusal;
    fn core(self) -> RecordedSignalOrStartRefusal {
        match self {
            Self::KeyRunEnding { workflow_run_id } => {
                RecordedSignalOrStartRefusal::KeyRunEnding { workflow_run_id }
            }
            Self::KeyRunEndedInsideWindow {
                workflow_run_id,
                window_ends_at,
            } => RecordedSignalOrStartRefusal::KeyRunEndedInsideWindow {
                workflow_run_id,
                window_ends_at,
            },
            Self::Signal { refusal } => RecordedSignalOrStartRefusal::Signal(refusal.core()),
            Self::Start { refusal } => RecordedSignalOrStartRefusal::Start(refusal.core()),
        }
    }
}

impl CoreForm for RecordedSignalOrStartWire {
    /// The answer, and the retention of the run that it started or signalled.
    type Core = (RecordedSignalOrStart, Option<RetentionWire>);
    fn core(self) -> Self::Core {
        match self {
            Self::StartedWithSignal {
                workflow_run_id,
                signal_seq,
                delivery,
                buffered,
                limit,
                sent,
            } => (
                RecordedSignalOrStart::StartedWithSignal {
                    workflow_run_id,
                    signal_seq: signal_seq.get(),
                    delivery: delivery.into(),
                    buffered: buffered.0,
                    limit: limit.core(),
                    sent: sent_signal(&sent),
                },
                Some(sent.receiver.retention),
            ),
            Self::SignaledOpenRun {
                workflow_run_id,
                answer,
                sent,
            } => (
                RecordedSignalOrStart::SignaledOpenRun {
                    workflow_run_id,
                    answer: signal_answer(answer, sent_signal(&sent)),
                    sent: sent_signal(&sent),
                },
                Some(sent.receiver.retention),
            ),
            Self::Refused { refusal } => (RecordedSignalOrStart::Refused(refusal.core()), None),
        }
    }
}

impl CoreForm for RecordedEndRequestWire {
    type Core = RecordedEndRequest;
    fn core(self) -> RecordedEndRequest {
        match self {
            Self::Answered { answer } => RecordedEndRequest::Answered(match answer {
                EndRequestAnswerWire::Recorded { window_ends_at } => {
                    EndRequestAnswer::Recorded { window_ends_at }
                }
                EndRequestAnswerWire::AlreadyRequested { window_ends_at } => {
                    EndRequestAnswer::AlreadyRequested { window_ends_at }
                }
                EndRequestAnswerWire::AlreadyApplied { window_ends_at } => {
                    EndRequestAnswer::AlreadyApplied { window_ends_at }
                }
            }),
            Self::Refused { refusal } => RecordedEndRequest::Refused(match refusal {
                EndRequestRefusalWire::RunOfAnotherDefinition { found } => {
                    EndRequestRefusal::RunOfAnotherDefinition {
                        found: name_of(found),
                    }
                }
                EndRequestRefusalWire::NotAllowedInState { state } => {
                    EndRequestRefusal::NotAllowedInState {
                        state: state.into(),
                    }
                }
                EndRequestRefusalWire::RunAlreadyEnded { state, ended_at } => {
                    EndRequestRefusal::RunAlreadyEnded {
                        state: state.into(),
                        ended_at,
                    }
                }
                EndRequestRefusalWire::CommandOnOwnRun {} => EndRequestRefusal::CommandOnOwnRun,
                EndRequestRefusalWire::RequestRecordLostToRetention { deleted_below } => {
                    EndRequestRefusal::RequestRecordLostToRetention { deleted_below }
                }
            }),
            Self::Absent { reason } => RecordedEndRequest::Absent(reason.into()),
        }
    }
}

impl CoreForm for CommandRefusalWire {
    type Core = CommandRefusal;
    fn core(self) -> CommandRefusal {
        match self {
            Self::NotAllowedInState { state } => CommandRefusal::NotAllowedInState {
                state: state.into(),
            },
            Self::RunAlreadyEnded { state, ended_at } => CommandRefusal::RunAlreadyEnded {
                state: state.into(),
                ended_at,
            },
            Self::NotQuarantined { state } => CommandRefusal::NotQuarantined {
                state: state.into(),
            },
            Self::QuarantineNotCurrent { current } => CommandRefusal::QuarantineNotCurrent {
                current: perennial_core::operations::reads::QuarantineId::from_event_seq(
                    current.get(),
                ),
            },
            Self::CommandOnOwnRun {} => CommandRefusal::CommandOnOwnRun,
            Self::RequestRecordLostToRetention { deleted_below } => {
                CommandRefusal::RequestRecordLostToRetention { deleted_below }
            }
            Self::RunOfAnotherDefinition { found } => CommandRefusal::RunOfAnotherDefinition {
                found: name_of(found),
            },
            Self::VersionNotRegistered { version } => {
                CommandRefusal::VersionNotRegistered { version: version.0 }
            }
            Self::VersionMoveChangesRunLimit { version } => {
                CommandRefusal::VersionMoveChangesRunLimit { version: version.0 }
            }
            Self::VersionMoveDropsBufferedSignal { version, signal } => {
                CommandRefusal::VersionMoveDropsBufferedSignal {
                    version: version.0,
                    signal: signal.into(),
                }
            }
        }
    }
}

impl CoreForm for RecordedCommandWire {
    type Core = RecordedWorkflowCommand;
    fn core(self) -> RecordedWorkflowCommand {
        match self {
            Self::Answered { answer } => RecordedWorkflowCommand::Answered(match answer {
                CommandAnswerWire::Applied { applied_at } => CommandAnswer::Applied { applied_at },
                CommandAnswerWire::AlreadyApplied { applied_at } => {
                    CommandAnswer::AlreadyApplied { applied_at }
                }
                CommandAnswerWire::AlreadyInTargetState { state } => {
                    CommandAnswer::AlreadyInTargetState {
                        state: state.into(),
                    }
                }
                CommandAnswerWire::VersionMoveRecorded {
                    version,
                    applied_at,
                } => CommandAnswer::VersionMoveRecorded {
                    version: version.0,
                    applied_at,
                },
            }),
            Self::Refused { refusal } => RecordedWorkflowCommand::Refused(refusal.core()),
            Self::Absent { reason } => RecordedWorkflowCommand::Absent(reason.into()),
        }
    }
}

impl CoreForm for RecordedCancelWire {
    type Core = RecordedTaskRunCancel;
    fn core(self) -> RecordedTaskRunCancel {
        match self {
            Self::Applied { applied_at, answer } => RecordedTaskRunCancel::Applied {
                applied_at,
                answer: answer.into(),
            },
            Self::AlreadyCancelling { stop_requested_at } => {
                RecordedTaskRunCancel::AlreadyCancelling { stop_requested_at }
            }
            Self::AlreadyEnded { outcome, ended_at } => RecordedTaskRunCancel::AlreadyEnded {
                outcome: outcome.into(),
                ended_at,
            },
            Self::RefusedTaskRunning {} => RecordedTaskRunCancel::RefusedTaskRunning,
            Self::TaskRunIsStepOfWorkflowRun { workflow_run_id } => {
                RecordedTaskRunCancel::TaskRunIsStepOfWorkflowRun { workflow_run_id }
            }
            Self::RunOfAnotherDefinition { found } => {
                RecordedTaskRunCancel::RunOfAnotherDefinition {
                    found: name_of(found),
                }
            }
            Self::Absent { reason } => RecordedTaskRunCancel::Absent(reason.into()),
        }
    }
}

impl CoreForm for RecordedReadWire {
    type Core = RecordedRead;
    fn core(self) -> RecordedRead {
        match self {
            Self::WorkflowState { state } => RecordedRead::WorkflowState { state },
            Self::TaskState { state } => RecordedRead::TaskState { state },
            Self::WorkflowPublished {
                step_seq,
                stored_value,
                codec_role,
                codec_root,
            } => RecordedRead::WorkflowPublished {
                step_seq: step_seq.0,
                stored_value: stored_value.into_bytes(),
                codec_role: codec_role.0,
                codec_root,
            },
            Self::TaskPublished {
                publish_count,
                stored_value,
                codec_root,
            } => RecordedRead::TaskPublished {
                publish_count: publish_count.0,
                stored_value: stored_value.into_bytes(),
                codec_root,
            },
            Self::NotPublished {} => RecordedRead::NotPublished,
            Self::Refused { refusal } => RecordedRead::Refused(match refusal {
                ReadRefusalWire::RunNotFound {} => RecordedReadRefusal::RunNotFound,
                ReadRefusalWire::RunNotFoundMayStillCommit {} => {
                    RecordedReadRefusal::RunNotFoundMayStillCommit
                }
                ReadRefusalWire::RunDroppedByRetention {} => {
                    RecordedReadRefusal::RunDroppedByRetention
                }
                ReadRefusalWire::RunDroppedOutsideRetention {} => {
                    RecordedReadRefusal::RunDroppedOutsideRetention
                }
                ReadRefusalWire::RunOfAnotherDefinition { found } => {
                    RecordedReadRefusal::RunOfAnotherDefinition {
                        found: name_of(found),
                    }
                }
            }),
        }
    }
}

impl CoreForm for EndFailureWire {
    type Core = EndFailure;
    fn core(self) -> EndFailure {
        EndFailure {
            code: self.error_code.into(),
            message: match self.message {
                FailureMessageWire::Given { text } => FailureMessage::Given(text.0),
                FailureMessageWire::NotGiven {} => FailureMessage::NotGiven,
            },
        }
    }
}

impl CoreForm for TaskEndFailureWire {
    type Core = TaskEndFailure;
    fn core(self) -> TaskEndFailure {
        TaskEndFailure {
            failure: EndFailureWire {
                error_code: self.error_code,
                message: self.message,
            }
            .core(),
            stored_error_data: self.stored_error_data.map(|data| data.into_bytes()),
        }
    }
}

impl CoreForm for ObservedFactWire {
    type Core = ObservedFact;
    fn core(self) -> ObservedFact {
        match self {
            Self::WorkflowEnded {
                state,
                ended_at,
                cancel_cause,
                deadline_cause,
                failure,
                stored_result,
                codec_root,
            } => ObservedFact::WorkflowEnded {
                state: state.into(),
                ended_at,
                cancel_cause: cancel_cause.map(|code| code.0),
                deadline_cause: deadline_cause.map(|code| code.0),
                failure: failure.core(),
                stored_result: stored_result.map(|value| value.into_bytes()),
                codec_root,
            },
            Self::WorkflowState {
                state,
                state_change_seq,
            } => ObservedFact::WorkflowState {
                state,
                state_change_seq: state_change_seq.0,
            },
            Self::WorkflowPublished {
                step_seq,
                publish_count,
                value_name_id,
                stored_value,
                codec_role,
                codec_root,
            } => ObservedFact::WorkflowPublished {
                step_seq: step_seq.0,
                publish_count: publish_count.0,
                value_name_id: value_name_id.0,
                stored_value: stored_value.into_bytes(),
                codec_role: codec_role.0,
                codec_root,
            },
            Self::TaskEnded {
                outcome,
                ended_at,
                cancel_cause,
                deadline_cause,
                failure,
                stored_result,
                codec_root,
            } => ObservedFact::TaskEnded {
                outcome: outcome.into(),
                ended_at,
                cancel_cause: cancel_cause.map(|code| code.0),
                deadline_cause: deadline_cause.map(|code| code.0),
                failure: failure.core(),
                stored_result: stored_result.map(|value| value.into_bytes()),
                codec_root,
            },
            Self::TaskPublished {
                publish_count,
                value_name_id,
                stored_value,
                codec_root,
            } => ObservedFact::TaskPublished {
                publish_count: publish_count.0,
                value_name_id: value_name_id.0,
                stored_value: stored_value.into_bytes(),
                codec_root,
            },
        }
    }
}

impl CoreForm for ChangeRefusalWire {
    type Core = ChangeMemberRefusal;
    fn core(self) -> ChangeMemberRefusal {
        match self {
            Self::RunNotFound {} => ChangeMemberRefusal::RunNotFound,
            Self::RunNotFoundMayStillCommit {} => ChangeMemberRefusal::RunNotFoundMayStillCommit,
            Self::RunDroppedByRetention {} => ChangeMemberRefusal::RunDroppedByRetention,
            Self::RunDroppedOutsideRetention {} => ChangeMemberRefusal::RunDroppedOutsideRetention,
            Self::WaitTargetRunsInsideWakeUp {} => ChangeMemberRefusal::WaitTargetRunsInsideWakeUp,
            Self::RunOfAnotherDefinition { found } => ChangeMemberRefusal::RunOfAnotherDefinition {
                found: name_of(found),
            },
            Self::PublishedValueNotDeclared {
                value_name,
                definition,
            } => ChangeMemberRefusal::PublishedValueNotDeclared {
                value_name: value_name.into(),
                definition: definition.into(),
            },
            Self::TokenOfAnotherRun { cause } => ChangeMemberRefusal::TokenOfAnotherRun {
                cause: cause.into(),
            },
        }
    }
}

impl CoreForm for ChangeAnswerWire {
    type Core = ChangeAnswer;
    fn core(self) -> ChangeAnswer {
        match self {
            Self::Observed { fact } => ChangeAnswer::Observed(fact.core()),
            Self::Refused { refusal } => ChangeAnswer::Refused(refusal.core()),
            Self::Replied {
                stored_value,
                codec_root,
            } => ChangeAnswer::Replied {
                stored_value: stored_value.into_bytes(),
                codec_root,
            },
            Self::ReplyNotComing {
                cause,
                receiver_end,
            } => ChangeAnswer::ReplyNotComing {
                cause: cause.into(),
                receiver_end: receiver_end.into(),
            },
            Self::ReplySignalNotFound {} => ChangeAnswer::ReplySignalNotFound,
            Self::EndedValueTooLarge { end } => {
                ChangeAnswer::EndedValueTooLarge { end: end.into() }
            }
        }
    }
}

impl CoreForm for WaitFirstAnswerWire {
    type Core = WaitFirstAnswer;
    fn core(self) -> WaitFirstAnswer {
        match self {
            Self::StepEnded { member, outcome } => WaitFirstAnswer::StepEnded {
                member: member.0,
                outcome: outcome.core(),
            },
            Self::SignalReceived { member, signal } => WaitFirstAnswer::SignalReceived {
                member: member.0,
                signal: signal.core(),
            },
            Self::EndRequested { member, requested } => WaitFirstAnswer::EndRequested {
                member: member.0,
                requested: requested.core(),
            },
            Self::Changed { member, answer } => WaitFirstAnswer::Changed {
                member: member.0,
                answer: answer.core(),
            },
            Self::TimeReached { reached_at } => WaitFirstAnswer::TimeReached { reached_at },
        }
    }
}

impl CoreForm for WaitAllAnswerWire {
    type Core = WaitAllAnswer;
    fn core(self) -> WaitAllAnswer {
        match self {
            Self::AllEnded { members } => WaitAllAnswer::AllEnded {
                members: members
                    .into_items()
                    .into_iter()
                    .map(|member| match member {
                        MemberAnswerWire::Step { outcome } => {
                            WaitAllMemberAnswer::Step(outcome.core())
                        }
                        MemberAnswerWire::Change { answer } => {
                            WaitAllMemberAnswer::Change(answer.core())
                        }
                    })
                    .collect(),
            },
            Self::EarlySignal { member, signal } => WaitAllAnswer::EarlySignal {
                member: member.0,
                signal: signal.core(),
            },
            Self::EarlyEndRequest { member, requested } => WaitAllAnswer::EarlyEndRequest {
                member: member.0,
                requested: requested.core(),
            },
            Self::TimeReached { reached_at } => WaitAllAnswer::TimeReached { reached_at },
        }
    }
}

/// The wire form `W` of `answer`, whose value slots are in `values`.
fn read<W: ReadWire>(answer: &Value, values: &[u8]) -> W {
    match W::read(&Reader::root(answer, ValueArea::new(values))) {
        Ok(wire) => wire,
        Err(failure) => panic!("the core does not read its own answer {answer}: {failure:?}"),
    }
}

/// The recorded `answer` of the context call `operation` as the core gives it to this client. `None`: the value of the
/// answer holds a slot that only the core makes (`record_begin` of a value that is not recorded yet).
pub(super) fn answer_of(operation: &str, answer: &Value, values: &[u8]) -> Option<ContextAnswer> {
    Some(match operation {
        "run_step" | "run_inline_step" | "run_database_step" | "run_child" | "record_finish" => {
            ContextAnswer::StepOutcome(read::<StepOutcomeWire>(answer, values).core())
        }
        "start_step" => ContextAnswer::Handle(read::<HandleWire>(answer, values).core()),
        // This client reads the handle only, not whether the child was refused.
        "start_child" => {
            let started = read::<StartedChildWire>(answer, values);
            let handle = HandleWire {
                step_seq: started.step_seq,
                kind: started.kind,
                task_run_id: started.task_run_id,
                child_workflow_run_id: started.child_workflow_run_id,
            };
            ContextAnswer::Handle(handle.core())
        }
        "start_steps" => ContextAnswer::Handles(
            read::<Items<HandleWire, { perennial_core::host::BATCH_ITEM_MAXIMUM }>>(answer, values)
                .into_items()
                .into_iter()
                .map(CoreForm::core)
                .collect(),
        ),
        "sleep" | "stop_steps" | "publish" | "reply" => ContextAnswer::Done,
        "record_begin" => match read::<RecordBegunWire>(answer, values) {
            RecordBegunWire::Recorded { outcome } => {
                ContextAnswer::RecordBegun(RecordBegun::Recorded(outcome.core()))
            }
            RecordBegunWire::ComputeNow { .. } => return None,
        },
        "patch_applies" => ContextAnswer::Bool(read(answer, values)),
        "now" => ContextAnswer::Time(read(answer, values)),
        "new_id" => ContextAnswer::Id(read(answer, values)),
        "send" => ContextAnswer::Sent(read::<RecordedSendWire>(answer, values).core()),
        "start" => ContextAnswer::Started(read::<RecordedStartWire>(answer, values).core()),
        "signal" => ContextAnswer::Signalled(read::<RecordedSignalWire>(answer, values).core()),
        "request_end" => {
            ContextAnswer::EndRequested(read::<RecordedEndRequestWire>(answer, values).core())
        }
        "command_workflow_run" => {
            ContextAnswer::Commanded(read::<RecordedCommandWire>(answer, values).core())
        }
        "cancel_task_run" => {
            ContextAnswer::TaskCancelled(read::<RecordedCancelWire>(answer, values).core())
        }
        "read_other_run" => ContextAnswer::Read(read::<RecordedReadWire>(answer, values).core()),
        "wait_first" => {
            ContextAnswer::WaitFirst(read::<WaitFirstAnswerWire>(answer, values).core())
        }
        "wait_all" => ContextAnswer::WaitAll(read::<WaitAllAnswerWire>(answer, values).core()),
        other => panic!("the call {other} has no core value here"),
    })
}

/// The recorded answer of `signal_or_start`, with the retention of the run that it names.
pub(super) fn signal_or_start_of(
    answer: &Value,
    values: &[u8],
) -> (RecordedSignalOrStart, Option<RetentionWire>) {
    read::<RecordedSignalOrStartWire>(answer, values).core()
}
