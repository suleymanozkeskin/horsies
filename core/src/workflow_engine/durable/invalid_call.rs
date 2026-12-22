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
use crate::workflow_engine::durable::DurableBodyError;
use crate::workflow_engine::durable::ERROR_CODE_VALUE_TOO_LARGE_TO_PUBLISH;
use crate::workflow_engine::lifecycle::CommandValidationError;
use crate::workflow_engine::quarantine::{QuarantineDetail, StepCallKind};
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
    /// The value of a reply is above the stored value limit.
    #[error("the reply value of {actual} bytes is above the limit of {limit} bytes")]
    ReplyValueTooLarge { actual: usize, limit: usize },
    /// The deadline of a step is not after the due time of the step.
    #[error("the step deadline is not after its due time {due_at}")]
    StepDeadlineNotAfterDueTime { due_at: DateTime<Utc> },
    /// The value of a publish is above the stored value limit.
    #[error(
        "{ERROR_CODE_VALUE_TOO_LARGE_TO_PUBLISH}: the published value of {actual} bytes is above \
         the limit of {limit} bytes"
    )]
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
    /// The text of the cause, which ends with its code. Pure.
    pub fn text_with_code(&self) -> String {
        if matches!(self, Self::WireValueRefused { .. }) {
            // The text of a refused wire value ends with the code already.
            return self.to_string();
        }
        format!("{self} ({})", self.coded_argument().code.as_str())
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
            Self::ReplyValueTooLarge { .. } => {
                coded(InvalidCallCode::ValueTooLarge, CallField::Value)
            }
            Self::PublishedValueTooLarge { .. } => {
                coded(InvalidCallCode::ValueTooLarge, CallField::Value)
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
}

/// The failure of the call `call` of the step `step_seq` whose input the
/// stored value rules refuse: a refused argument for an input above the stored
/// value limit, and the quarantine of
/// [`QuarantineDetail::value_refused_by_codec`] for a refusal of the codec.
/// Pure but for the log.
pub(super) fn step_input_failure(
    step_seq: i32,
    call: StepCallKind,
    refusal: &ValueCodecError,
) -> DurableBodyError {
    match refusal {
        ValueCodecError::StoredSizeExceeded { actual, limit, .. } => {
            DurableBodyError::InvalidCall(InvalidDurableCall::StepInputTooLarge {
                actual: *actual,
                limit: *limit,
            })
        }
        ValueCodecError::KeyTextTooLong { .. }
        | ValueCodecError::RecordedValueTooLarge { .. }
        | ValueCodecError::CodecPanicked { .. }
        | ValueCodecError::CodecMissingForEncodedValue { .. }
        | ValueCodecError::MalformedHeader { .. }
        | ValueCodecError::Erased(_) => refused_by_codec(step_seq, call, refusal),
    }
}

/// The failure of the reply of the step `step_seq` whose value the stored
/// value rules refuse, by the rule of [`step_input_failure`]. Pure but for the
/// log.
pub(super) fn reply_value_failure(step_seq: i32, refusal: &ValueCodecError) -> DurableBodyError {
    match refusal {
        ValueCodecError::StoredSizeExceeded { actual, limit, .. } => {
            DurableBodyError::InvalidCall(InvalidDurableCall::ReplyValueTooLarge {
                actual: *actual,
                limit: *limit,
            })
        }
        ValueCodecError::KeyTextTooLong { .. }
        | ValueCodecError::RecordedValueTooLarge { .. }
        | ValueCodecError::CodecPanicked { .. }
        | ValueCodecError::CodecMissingForEncodedValue { .. }
        | ValueCodecError::MalformedHeader { .. }
        | ValueCodecError::Erased(_) => refused_by_codec(step_seq, StepCallKind::Reply, refusal),
    }
}

/// The quarantine of a value of the step `step_seq` that the codec refused.
/// Pure but for the log.
pub(super) fn refused_by_codec(
    step_seq: i32,
    call: StepCallKind,
    refusal: &ValueCodecError,
) -> DurableBodyError {
    DurableBodyError::Quarantine(QuarantineDetail::value_refused_by_codec(
        step_seq, call, refusal,
    ))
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
    use crate::catalog::DeployCode;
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
                InvalidDurableCall::ReplyValueTooLarge {
                    actual: 2,
                    limit: 1,
                },
                coded(InvalidCallCode::ValueTooLarge, CallField::Value),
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

    /// A size is a refused argument. A refusal of the codec holds the run with
    /// the number of the step, for an input and for a reply.
    #[test]
    fn a_value_over_its_limit_and_one_that_the_codec_refuses_are_two_causes() {
        let over = ValueCodecError::StoredSizeExceeded {
            role: CodecRole::Input,
            actual: 9,
            limit: 4,
        };
        assert!(matches!(
            step_input_failure(3, StepCallKind::RunStep, &over),
            DurableBodyError::InvalidCall(InvalidDurableCall::StepInputTooLarge {
                actual: 9,
                limit: 4
            })
        ));
        assert!(matches!(
            reply_value_failure(3, &over),
            DurableBodyError::InvalidCall(InvalidDurableCall::ReplyValueTooLarge {
                actual: 9,
                limit: 4
            })
        ));
        let refused = ValueCodecError::MalformedHeader { header: None };
        for (failure, call) in [
            (
                step_input_failure(3, StepCallKind::RunChild, &refused),
                StepCallKind::RunChild,
            ),
            (reply_value_failure(3, &refused), StepCallKind::Reply),
        ] {
            let DurableBodyError::Quarantine(detail) = failure else {
                panic!("a quarantine was expected, not {failure:?}");
            };
            assert_eq!(
                detail,
                QuarantineDetail::StepStartDeploymentProblem {
                    step_seq: 3,
                    call,
                    deploy_code: DeployCode::ValueCodecRefused,
                }
            );
        }
    }
}
