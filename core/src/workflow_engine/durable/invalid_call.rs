//! The causes for which a durable context call refuses an argument of its
//! body, each with its one v9 code and its argument.
//!
//! A body sees the refusal as `InvalidCall(code, field)`. Every cause has one
//! code and one argument ([`CodedArgument`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};

use crate::catalog::InvalidCallCode;
use crate::core::defaults::{FRONTIER_TARGETS_MAXIMUM, STOP_STEPS_MAXIMUM, WAIT_MEMBER_MAXIMUM};
use crate::core::task::error::ErrorCodeTextRefusal;
use crate::core::value_codec::ValueCodecError;
use crate::refusal::CallField;
use crate::workflow_engine::lifecycle::CommandValidationError;
use crate::workflow_engine::signals::{EndRequestValidationError, SignalValidationError};

use crate::broker::task_run_cancel::TaskRunCancelValidationError;

/// The code of a cause and the argument that it refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CodedArgument {
    pub code: InvalidCallCode,
    pub field: CallField,
}

/// The argument of a durable context call that holds a step handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepHandleArgument {
    /// The handle of `await_step`.
    Step,
    /// The handles of `stop_steps`.
    Pending,
    /// The members of a wait.
    Members,
}

impl StepHandleArgument {
    /// The argument as the field of an invalid call. Pure.
    pub const fn field(self) -> CallField {
        match self {
            Self::Step => CallField::Step,
            Self::Pending => CallField::Pending,
            Self::Members => CallField::Members,
        }
    }
}

/// What the refusal of a call does to the wake-up. The journal has no record
/// of a refusal, so each replay makes the call again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefusalEffect {
    /// The body sees the refusal and can go on: the cause is in the call, so a
    /// replay meets the same refusal at the same place.
    BodyGoesOn,
    /// The wake-up ends: the value codec did not encode a value, and it can
    /// encode the value later.
    CodecRefusalEndsWakeUp,
    /// The wake-up ends: a deploy can clear the cause (the stored value limit,
    /// a registered definition, the code of the step).
    DeployCauseEndsWakeUp,
}

/// One cause for which a durable context call refuses its argument.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InvalidDurableCall {
    /// A sleep for a duration of zero or below.
    #[error("a durable sleep needs a duration above zero")]
    SleepNotAboveZero,
    /// A `stop_steps` call with no handle, or with more than its maximum.
    #[error("stop_steps takes 1..={STOP_STEPS_MAXIMUM} handles, got {given}")]
    StopStepsCountOutOfRange { given: usize },
    /// The input of a step or a child is above the stored value limit.
    #[error("the step input of {actual} bytes is above the limit of {limit} bytes")]
    StepInputTooLarge { actual: usize, limit: usize },
    /// The value codec refused the input of a step or a child.
    #[error("the value codec refused the step input: {detail}")]
    StepInputRefusedByCodec { detail: String },
    /// The value of a reply is above the stored value limit.
    #[error("the reply value of {actual} bytes is above the limit of {limit} bytes")]
    ReplyValueTooLarge { actual: usize, limit: usize },
    /// The value codec refused the value of a reply.
    #[error("the value codec refused the reply value: {detail}")]
    ReplyValueRefusedByCodec { detail: String },
    /// The deadline of a step is not after the due time of the step.
    #[error("the step deadline is not after its due time {due_at}")]
    StepDeadlineNotAfterDueTime { due_at: DateTime<Utc> },
    /// The value of a publish is above the stored value limit.
    #[error("the published value of {actual} bytes is above the limit of {limit} bytes")]
    PublishedValueTooLarge { actual: usize, limit: usize },
    /// A publish of a value name that the workflow does not register.
    #[error("published value name {name:?} is not registered for workflow {workflow:?}")]
    PublishedValueNotDeclared { name: String, workflow: String },
    /// A recorded signal, or the match key of a signal member, that the
    /// signal rules refuse.
    #[error("{0}")]
    SignalRefused(SignalValidationError),
    /// A signal member that names a signal that the workflow does not declare.
    #[error("the workflow declares no signal named {name:?}")]
    SignalMemberNotDeclared { name: String },
    /// A recorded end request that the end request rules refuse.
    #[error("{0}")]
    EndRequestRefused(EndRequestValidationError),
    /// A recorded command that the command rules refuse.
    #[error("{0}")]
    CommandRefused(CommandValidationError),
    /// A recorded cancel of a task run that the cancel rules refuse.
    #[error("{0}")]
    CancelRefused(TaskRunCancelValidationError),
    /// A wait with no member or more than its maximum.
    #[error("a wait takes 1..={WAIT_MEMBER_MAXIMUM} members, got {given}")]
    WaitMemberCountOutOfRange { given: usize },
    /// A wait for all with no step or other-run member.
    #[error("a wait for all needs at least one step or other-run member")]
    WaitAllWithoutMainMember,
    /// A wait whose `until` is zero or below.
    #[error("the until of a wait is a duration above zero")]
    WaitUntilNotAboveZero,
    /// A wait that names more other runs than one frontier locks.
    #[error(
        "a wait names {targets} other runs; one frontier locks at most {FRONTIER_TARGETS_MAXIMUM}"
    )]
    WaitOtherRunsAboveFrontier { targets: usize },
    /// The end hooks of a step: more than the maximum.
    #[error("{detail}")]
    EndHooksAboveMaximum { detail: String },
    /// The end hooks of a step: a deadline that cannot be stored.
    #[error("{detail}")]
    EndHookDeadlineRefused { detail: String },
    /// A value that the wire of the call refused, with the code and the
    /// argument that the wire names.
    #[error("{detail} ({})", code.as_str())]
    WireValueRefused {
        code: InvalidCallCode,
        field: CallField,
        detail: String,
    },
    /// A step handle that names no step of the active segment: a handle of
    /// another segment or of another run.
    #[error("step handle {step_seq} does not exist in the active segment")]
    StepHandleNotInSegment {
        step_seq: i32,
        argument: StepHandleArgument,
    },
    /// A run limit keyed by a field of the input, and the input holds no key
    /// value at run time.
    #[error("run limit {limit:?} requires an input-field key value")]
    RunLimitKeyMissingAtRun { limit: String },
    /// An error code that a body or a step declares, which the code rules
    /// refuse.
    #[error("the declared error code is refused: {0}")]
    DeclaredErrorCodeRefused(ErrorCodeTextRefusal),
    /// The end hooks of a step: a task target that is not a queued task.
    #[error("{detail}")]
    EndHookTargetNotQueuedTask { detail: String },
    /// The end hooks of a step: a target whose run limit is keyed by an
    /// input field.
    #[error("{detail}")]
    EndHookTargetKeyedByInputField { detail: String },
    /// A wait with a signal or other-run member and no `until`.
    #[error("a wait with a signal or other-run member needs until")]
    WaitOutsideMemberWithoutUntil,
    /// A wait for all that takes a signal as a main member.
    #[error("a wait for all takes signals only as early members")]
    WaitAllSignalNotEarly,
}

impl InvalidDurableCall {
    /// What the refusal does to the wake-up. A cause that can clear ends it. A
    /// body that went on would record later steps, and after the cause cleared,
    /// a replay would record this call in front of them. Pure.
    pub const fn effect(&self) -> RefusalEffect {
        match self {
            Self::StepInputRefusedByCodec { .. } | Self::ReplyValueRefusedByCodec { .. } => {
                RefusalEffect::CodecRefusalEndsWakeUp
            }
            Self::StepInputTooLarge { .. }
            | Self::ReplyValueTooLarge { .. }
            | Self::SignalMemberNotDeclared { .. }
            | Self::RunLimitKeyMissingAtRun { .. }
            | Self::DeclaredErrorCodeRefused(_)
            | Self::EndHookTargetNotQueuedTask { .. }
            | Self::EndHookTargetKeyedByInputField { .. } => RefusalEffect::DeployCauseEndsWakeUp,
            // `ctx.published` answers this cause to the body, so it cannot end
            // the wake-up, although a deploy can declare the value.
            Self::PublishedValueNotDeclared { .. }
            // The journal holds a publish over the limit as a failed step.
            | Self::PublishedValueTooLarge { .. }
            | Self::SleepNotAboveZero
            | Self::StopStepsCountOutOfRange { .. }
            | Self::StepDeadlineNotAfterDueTime { .. }
            | Self::SignalRefused(_)
            | Self::EndRequestRefused(_)
            | Self::CommandRefused(_)
            | Self::CancelRefused(_)
            | Self::WaitMemberCountOutOfRange { .. }
            | Self::WaitAllWithoutMainMember
            | Self::WaitUntilNotAboveZero
            | Self::WaitOtherRunsAboveFrontier { .. }
            | Self::EndHooksAboveMaximum { .. }
            | Self::EndHookDeadlineRefused { .. }
            | Self::WireValueRefused { .. }
            | Self::StepHandleNotInSegment { .. }
            | Self::WaitOutsideMemberWithoutUntil
            | Self::WaitAllSignalNotEarly => RefusalEffect::BodyGoesOn,
        }
    }

    /// The code and the argument of the cause. Pure.
    #[expect(
        clippy::too_many_lines,
        reason = "one arm for each cause: a data table, with no logic to split"
    )]
    pub fn coded_argument(&self) -> CodedArgument {
        let coded = |code, field| CodedArgument { code, field };
        match self {
            Self::SleepNotAboveZero => coded(InvalidCallCode::DurationOutOfRange, CallField::Until),
            Self::StopStepsCountOutOfRange { .. } => {
                coded(InvalidCallCode::CountOutOfRange, CallField::Pending)
            }
            Self::StepInputTooLarge { .. } => {
                coded(InvalidCallCode::ValueTooLarge, CallField::Input)
            }
            Self::StepInputRefusedByCodec { .. } => {
                coded(InvalidCallCode::InputRefused, CallField::Input)
            }
            Self::ReplyValueTooLarge { .. } => {
                coded(InvalidCallCode::ValueTooLarge, CallField::Value)
            }
            Self::PublishedValueTooLarge { .. } => {
                coded(InvalidCallCode::ValueTooLarge, CallField::Value)
            }
            Self::ReplyValueRefusedByCodec { .. } => {
                coded(InvalidCallCode::PayloadRefused, CallField::Value)
            }
            Self::StepDeadlineNotAfterDueTime { .. } => coded(
                InvalidCallCode::DeadlineNotAfterDueTime,
                CallField::Deadline,
            ),
            Self::PublishedValueNotDeclared { .. } => coded(
                InvalidCallCode::PublishedValueNotDeclared,
                CallField::Published,
            ),
            Self::SignalRefused(refusal) => {
                let (code, field) = refusal.invalid_call();
                coded(code, field)
            }
            Self::SignalMemberNotDeclared { .. } => {
                coded(InvalidCallCode::SignalNotDeclared, CallField::Name)
            }
            Self::EndRequestRefused(refusal) => end_request_code(refusal),
            Self::CommandRefused(refusal) => command_code(refusal),
            Self::CancelRefused(refusal) => cancel_code(refusal),
            Self::WaitMemberCountOutOfRange { .. }
            | Self::WaitAllWithoutMainMember
            | Self::WaitOtherRunsAboveFrontier { .. } => {
                coded(InvalidCallCode::CountOutOfRange, CallField::Members)
            }
            Self::WaitUntilNotAboveZero => {
                coded(InvalidCallCode::DurationOutOfRange, CallField::Until)
            }
            Self::EndHooksAboveMaximum { .. } => {
                coded(InvalidCallCode::CountOutOfRange, CallField::EndHooks)
            }
            Self::EndHookDeadlineRefused { .. } => {
                coded(InvalidCallCode::DurationOutOfRange, CallField::EndHooks)
            }
            Self::WireValueRefused { code, field, .. } => coded(*code, *field),
            Self::StepHandleNotInSegment { argument, .. } => {
                coded(InvalidCallCode::StepNotInSegment, argument.field())
            }
            Self::RunLimitKeyMissingAtRun { .. } => {
                coded(InvalidCallCode::RunLimitKeyMissing, CallField::Input)
            }
            Self::DeclaredErrorCodeRefused(_) => {
                coded(InvalidCallCode::ErrorCodeTextInvalid, CallField::ErrorCode)
            }
            Self::EndHookTargetNotQueuedTask { .. } => coded(
                InvalidCallCode::EndHookTargetNotQueuedTask,
                CallField::EndHooks,
            ),
            Self::EndHookTargetKeyedByInputField { .. } => coded(
                InvalidCallCode::RunLimitKeyOnEndHookTarget,
                CallField::EndHooks,
            ),
            Self::WaitOutsideMemberWithoutUntil => {
                coded(InvalidCallCode::WaitNeedsUntil, CallField::Until)
            }
            Self::WaitAllSignalNotEarly => {
                coded(InvalidCallCode::WaitAllSignalNotEarly, CallField::Members)
            }
        }
    }

    /// The cause of a step or child input that the stored value rules refuse.
    /// Pure.
    pub fn of_step_input(error: &ValueCodecError) -> Self {
        match error {
            ValueCodecError::StoredSizeExceeded { actual, limit, .. } => Self::StepInputTooLarge {
                actual: *actual,
                limit: *limit,
            },
            other @ (ValueCodecError::KeyTextTooLong { .. }
            | ValueCodecError::RecordedValueTooLarge { .. }
            | ValueCodecError::CodecPanicked { .. }
            | ValueCodecError::CodecMissingForEncodedValue { .. }
            | ValueCodecError::MalformedHeader { .. }
            | ValueCodecError::Erased(_)) => Self::StepInputRefusedByCodec {
                detail: other.to_string(),
            },
        }
    }

    /// The cause of a reply value that the stored value rules refuse. Pure.
    pub fn of_reply_value(error: &ValueCodecError) -> Self {
        match error {
            ValueCodecError::StoredSizeExceeded { actual, limit, .. } => Self::ReplyValueTooLarge {
                actual: *actual,
                limit: *limit,
            },
            other @ (ValueCodecError::KeyTextTooLong { .. }
            | ValueCodecError::RecordedValueTooLarge { .. }
            | ValueCodecError::CodecPanicked { .. }
            | ValueCodecError::CodecMissingForEncodedValue { .. }
            | ValueCodecError::MalformedHeader { .. }
            | ValueCodecError::Erased(_)) => Self::ReplyValueRefusedByCodec {
                detail: other.to_string(),
            },
        }
    }
}

/// The code of a recorded end request that the rules refuse. A command id
/// that is not client-made cannot occur for a durable issuer; it takes the
/// code that a malformed id text takes. Pure.
fn end_request_code(refusal: &EndRequestValidationError) -> CodedArgument {
    let (code, field) = match refusal {
        EndRequestValidationError::WindowNotPositive
        | EndRequestValidationError::WindowNotRepresentable { .. } => {
            (InvalidCallCode::DurationOutOfRange, CallField::Window)
        }
        EndRequestValidationError::ReasonLength { .. } => {
            (InvalidCallCode::TextSizeOutOfRange, CallField::Reason)
        }
        EndRequestValidationError::CommandIdNotUuid7 { .. } => {
            (InvalidCallCode::TextFormMalformed, CallField::Id)
        }
    };
    CodedArgument { code, field }
}

/// The code of a recorded command that the rules refuse. Pure.
fn command_code(refusal: &CommandValidationError) -> CodedArgument {
    let (code, field) = match refusal {
        CommandValidationError::ReasonLength { .. } => {
            (InvalidCallCode::TextSizeOutOfRange, CallField::Reason)
        }
        CommandValidationError::CommandIdNotUuid7 { .. } => {
            (InvalidCallCode::TextFormMalformed, CallField::Id)
        }
        CommandValidationError::VersionNotPositive { .. } => {
            (InvalidCallCode::CountOutOfRange, CallField::Version)
        }
    };
    CodedArgument { code, field }
}

/// The code of a recorded cancel of a task run that the rules refuse. Pure.
fn cancel_code(refusal: &TaskRunCancelValidationError) -> CodedArgument {
    let (code, field) = match refusal {
        TaskRunCancelValidationError::ReasonLength { .. } => {
            (InvalidCallCode::TextSizeOutOfRange, CallField::Reason)
        }
        TaskRunCancelValidationError::CommandIdNotUuid7 { .. } => {
            (InvalidCallCode::TextFormMalformed, CallField::Id)
        }
    };
    CodedArgument { code, field }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::task::error::ErrorCodeTextRefusal;
    use crate::core::value_codec::CodecRole;

    fn coded(code: InvalidCallCode, field: CallField) -> CodedArgument {
        CodedArgument { code, field }
    }

    #[test]
    fn each_cause_with_an_invalid_call_code_names_its_code_and_its_argument() {
        let cases = [
            (
                InvalidDurableCall::SleepNotAboveZero,
                coded(InvalidCallCode::DurationOutOfRange, CallField::Until),
            ),
            (
                InvalidDurableCall::StopStepsCountOutOfRange { given: 0 },
                coded(InvalidCallCode::CountOutOfRange, CallField::Pending),
            ),
            (
                InvalidDurableCall::StepInputTooLarge {
                    actual: 2,
                    limit: 1,
                },
                coded(InvalidCallCode::ValueTooLarge, CallField::Input),
            ),
            (
                InvalidDurableCall::StepInputRefusedByCodec {
                    detail: String::new(),
                },
                coded(InvalidCallCode::InputRefused, CallField::Input),
            ),
            (
                InvalidDurableCall::ReplyValueTooLarge {
                    actual: 2,
                    limit: 1,
                },
                coded(InvalidCallCode::ValueTooLarge, CallField::Value),
            ),
            (
                InvalidDurableCall::ReplyValueRefusedByCodec {
                    detail: String::new(),
                },
                coded(InvalidCallCode::PayloadRefused, CallField::Value),
            ),
            (
                InvalidDurableCall::StepDeadlineNotAfterDueTime {
                    due_at: DateTime::UNIX_EPOCH,
                },
                coded(
                    InvalidCallCode::DeadlineNotAfterDueTime,
                    CallField::Deadline,
                ),
            ),
        ];
        for (cause, expected) in cases {
            assert_eq!(cause.coded_argument(), expected, "{cause}");
        }
    }

    #[test]
    fn each_signal_wait_and_command_cause_with_an_invalid_call_code_names_its_code_and_its_argument(
    ) {
        let cases = [
            (
                InvalidDurableCall::PublishedValueNotDeclared {
                    name: "n".to_owned(),
                    workflow: "w".to_owned(),
                },
                coded(
                    InvalidCallCode::PublishedValueNotDeclared,
                    CallField::Published,
                ),
            ),
            (
                InvalidDurableCall::SignalRefused(SignalValidationError::MatchKeyLength {
                    bytes: 0,
                }),
                coded(InvalidCallCode::TextSizeOutOfRange, CallField::MatchKey),
            ),
            (
                InvalidDurableCall::SignalMemberNotDeclared {
                    name: "s".to_owned(),
                },
                coded(InvalidCallCode::SignalNotDeclared, CallField::Name),
            ),
            (
                InvalidDurableCall::EndRequestRefused(EndRequestValidationError::WindowNotPositive),
                coded(InvalidCallCode::DurationOutOfRange, CallField::Window),
            ),
            (
                InvalidDurableCall::CommandRefused(CommandValidationError::ReasonLength {
                    bytes: 0,
                }),
                coded(InvalidCallCode::TextSizeOutOfRange, CallField::Reason),
            ),
            (
                InvalidDurableCall::CancelRefused(TaskRunCancelValidationError::ReasonLength {
                    bytes: 0,
                }),
                coded(InvalidCallCode::TextSizeOutOfRange, CallField::Reason),
            ),
            (
                InvalidDurableCall::WaitMemberCountOutOfRange { given: 0 },
                coded(InvalidCallCode::CountOutOfRange, CallField::Members),
            ),
            (
                InvalidDurableCall::WaitUntilNotAboveZero,
                coded(InvalidCallCode::DurationOutOfRange, CallField::Until),
            ),
            (
                InvalidDurableCall::EndHooksAboveMaximum {
                    detail: String::new(),
                },
                coded(InvalidCallCode::CountOutOfRange, CallField::EndHooks),
            ),
            (
                InvalidDurableCall::WireValueRefused {
                    code: InvalidCallCode::NameInvalid,
                    field: CallField::Name,
                    detail: String::new(),
                },
                coded(InvalidCallCode::NameInvalid, CallField::Name),
            ),
        ];
        for (cause, expected) in cases {
            assert_eq!(cause.coded_argument(), expected, "{cause}");
        }
    }

    #[test]
    fn each_cause_added_for_a_new_invalid_call_code_names_its_code_and_its_argument() {
        let cases = [
            (
                InvalidDurableCall::StepHandleNotInSegment {
                    step_seq: 1,
                    argument: StepHandleArgument::Step,
                },
                coded(InvalidCallCode::StepNotInSegment, CallField::Step),
            ),
            (
                InvalidDurableCall::StepHandleNotInSegment {
                    step_seq: 1,
                    argument: StepHandleArgument::Pending,
                },
                coded(InvalidCallCode::StepNotInSegment, CallField::Pending),
            ),
            (
                InvalidDurableCall::StepHandleNotInSegment {
                    step_seq: 1,
                    argument: StepHandleArgument::Members,
                },
                coded(InvalidCallCode::StepNotInSegment, CallField::Members),
            ),
            (
                InvalidDurableCall::RunLimitKeyMissingAtRun {
                    limit: "l".to_owned(),
                },
                coded(InvalidCallCode::RunLimitKeyMissing, CallField::Input),
            ),
            (
                InvalidDurableCall::DeclaredErrorCodeRefused(ErrorCodeTextRefusal::Empty),
                coded(InvalidCallCode::ErrorCodeTextInvalid, CallField::ErrorCode),
            ),
            (
                InvalidDurableCall::EndHookTargetNotQueuedTask {
                    detail: String::new(),
                },
                coded(
                    InvalidCallCode::EndHookTargetNotQueuedTask,
                    CallField::EndHooks,
                ),
            ),
            (
                InvalidDurableCall::EndHookTargetKeyedByInputField {
                    detail: String::new(),
                },
                coded(
                    InvalidCallCode::RunLimitKeyOnEndHookTarget,
                    CallField::EndHooks,
                ),
            ),
            (
                InvalidDurableCall::WaitOutsideMemberWithoutUntil,
                coded(InvalidCallCode::WaitNeedsUntil, CallField::Until),
            ),
            (
                InvalidDurableCall::WaitAllSignalNotEarly,
                coded(InvalidCallCode::WaitAllSignalNotEarly, CallField::Members),
            ),
        ];
        for (cause, expected) in cases {
            assert_eq!(cause.coded_argument(), expected, "{cause}");
        }
    }

    #[test]
    fn a_step_input_over_its_limit_and_one_that_the_codec_refuses_are_two_causes() {
        let over = ValueCodecError::StoredSizeExceeded {
            role: CodecRole::Input,
            actual: 9,
            limit: 4,
        };
        assert_eq!(
            InvalidDurableCall::of_step_input(&over),
            InvalidDurableCall::StepInputTooLarge {
                actual: 9,
                limit: 4
            }
        );
        assert_eq!(
            InvalidDurableCall::of_reply_value(&over),
            InvalidDurableCall::ReplyValueTooLarge {
                actual: 9,
                limit: 4
            }
        );
        let refused = ValueCodecError::MalformedHeader { header: None };
        assert!(matches!(
            InvalidDurableCall::of_step_input(&refused),
            InvalidDurableCall::StepInputRefusedByCodec { .. }
        ));
        assert!(matches!(
            InvalidDurableCall::of_reply_value(&refused),
            InvalidDurableCall::ReplyValueRefusedByCodec { .. }
        ));
    }
}
