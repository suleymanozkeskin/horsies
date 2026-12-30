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

use crate::durable::{DeferredCallCause, DurableBodyError};
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::catalog::ERROR_CODE_VALUE_TOO_LARGE_TO_PUBLISH;
use perennial_core_model::core::defaults::{
    START_STEPS_ITEM_MAXIMUM, STOP_STEPS_MAXIMUM, STORED_VALUE_MAXIMUM, WAIT_MEMBER_MAXIMUM,
};
use perennial_core_model::core::task::error::ErrorCodeTextRefusal;
use perennial_core_model::core::value_codec::ValueCodecError;
use perennial_core_model::refusal::CallField;
use perennial_core_store::workflow_engine::lifecycle::CommandValidationError;
use perennial_core_store::workflow_engine::signals::{
    EndRequestValidationError, SignalValidationError,
};

use perennial_core_store::broker::task_run_cancel::TaskRunCancelValidationError;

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
    /// A `start_steps` call with no item, or a list with more than its maximum.
    #[error("start_steps takes 1..={START_STEPS_ITEM_MAXIMUM} items, got {given}")]
    StartStepsCountOutOfRange { given: usize },
    /// The value of a reply is above the stored value limit.
    #[error("the reply value of {actual} bytes is above the limit of {limit} bytes")]
    ReplyValueTooLarge { actual: usize, limit: usize },
    /// The start bound (`start_by`) of a task step is not after the due time of the step.
    #[error("the start bound of the step is not after its due time {due_at}")]
    StepDeadlineNotAfterDueTime { due_at: DateTime<Utc> },
    /// The start bound (`start_by`) of a task step is later than the latest time
    /// that every client reads.
    #[error("the start bound {deadline} of the step is later than the latest time that every client reads")]
    StepDeadlineOverMaximum { deadline: DateTime<Utc> },
    /// The `deadline` of a child run is not after the due time of the child run.
    #[error("the deadline of the child run is not after its due time {due_at}")]
    ChildDeadlineNotAfterDueTime { due_at: DateTime<Utc> },
    /// The `deadline` of a child run is later than the latest time that every
    /// client reads.
    #[error("the deadline {deadline} of the child run is later than the latest time that every client reads")]
    ChildDeadlineOverMaximum { deadline: DateTime<Utc> },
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
    /// A wait that stops its other members, with more steps than one
    /// `stop_steps` call takes.
    #[error(
        "a wait that stops its other members takes at most {STOP_STEPS_MAXIMUM} steps, got {given}"
    )]
    WaitStopsTooManySteps { given: usize },
    /// A wait for all with no step or other-run member.
    #[error("a wait for all needs at least one step or other-run member")]
    WaitAllWithoutMainMember,
    /// A wait whose `until` is zero or below.
    #[error("the until of a wait is a duration above zero")]
    WaitUntilNotAboveZero,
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
    pub fn coded_argument(&self) -> CodedArgument {
        let coded = |code, field| CodedArgument { code, field };
        let count_refused = |field| coded(InvalidCallCode::CountOutOfRange, field);
        let on_hooks = |code| coded(code, CallField::EndHooks);
        match self {
            Self::SleepNotAboveZero | Self::WaitUntilNotAboveZero => {
                coded(InvalidCallCode::DurationOutOfRange, CallField::Until)
            }
            Self::StopStepsCountOutOfRange { .. } => count_refused(CallField::Pending),
            Self::StartStepsCountOutOfRange { .. } => count_refused(CallField::Items),
            Self::ReplyValueTooLarge { .. } | Self::PublishedValueTooLarge { .. } => {
                coded(InvalidCallCode::ValueTooLarge, CallField::Value)
            }
            Self::StepDeadlineNotAfterDueTime { .. } => {
                coded(InvalidCallCode::DeadlineNotAfterDueTime, CallField::StartBy)
            }
            Self::ChildDeadlineNotAfterDueTime { .. } => coded(
                InvalidCallCode::DeadlineNotAfterDueTime,
                CallField::Deadline,
            ),
            Self::StepDeadlineOverMaximum { .. } => {
                coded(InvalidCallCode::DueTimeOverMaximum, CallField::StartBy)
            }
            Self::ChildDeadlineOverMaximum { .. } => {
                coded(InvalidCallCode::DueTimeOverMaximum, CallField::Deadline)
            }
            Self::PublishedValueNotDeclared { .. } => coded(
                InvalidCallCode::PublishedValueNotDeclared,
                CallField::Published,
            ),
            Self::SignalRefused(refusal) => signal_code(refusal),
            Self::SignalMemberNotDeclared { .. } => {
                coded(InvalidCallCode::SignalNotDeclared, CallField::Name)
            }
            Self::EndRequestRefused(refusal) => end_request_code(refusal),
            Self::CommandRefused(refusal) => command_code(refusal),
            Self::CancelRefused(refusal) => cancel_code(refusal),
            Self::WaitMemberCountOutOfRange { .. }
            | Self::WaitStopsTooManySteps { .. }
            | Self::WaitAllWithoutMainMember => count_refused(CallField::Members),
            Self::EndHooksAboveMaximum { .. } => on_hooks(InvalidCallCode::CountOutOfRange),
            Self::EndHookDeadlineRefused { .. } => on_hooks(InvalidCallCode::DurationOutOfRange),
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
            Self::EndHookTargetNotQueuedTask { .. } => {
                on_hooks(InvalidCallCode::EndHookTargetNotQueuedTask)
            }
            Self::EndHookTargetKeyedByInputField { .. } => {
                on_hooks(InvalidCallCode::RunLimitKeyOnEndHookTarget)
            }
            Self::WaitOutsideMemberWithoutUntil => {
                coded(InvalidCallCode::WaitNeedsUntil, CallField::Until)
            }
            Self::WaitAllSignalNotEarly => {
                coded(InvalidCallCode::WaitAllSignalNotEarly, CallField::Members)
            }
        }
    }
}

/// A step input that is too large to store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StepInputTooLarge {
    /// The stored form is above the stored value limit.
    AboveLimit { actual: usize, limit: usize },
    /// The client did not write the text to its end
    /// ([`AboveStoredMaximum`](super::CallInput::AboveStoredMaximum)).
    AboveStoredMaximum,
}

impl StepInputTooLarge {
    /// The message of the failed step, as a node of a graph gives it. Pure.
    pub(super) fn message(self) -> String {
        match self {
            Self::AboveLimit { actual, limit } => {
                format!("the step input of {actual} bytes is above the limit of {limit} bytes")
            }
            Self::AboveStoredMaximum => format!(
                "the step input is above {STORED_VALUE_MAXIMUM} bytes, the most that one value can have"
            ),
        }
    }
}

/// Why the input of a step or a child has no stored form.
#[derive(Debug)]
pub(super) enum StepInputNotStored {
    /// The step fails at its start with `STEP_INPUT_REFUSED`.
    TooLarge(StepInputTooLarge),
    /// The codec failed: the call ends, and no step is written.
    CallEnds(DurableBodyError),
}

/// Why the input of a call was not encoded.
#[derive(Debug)]
pub(super) enum InputNotEncoded {
    /// There is no text to encode
    /// ([`AboveStoredMaximum`](super::CallInput::AboveStoredMaximum)).
    AboveStoredMaximum,
    /// The encode gave this error.
    Codec(ValueCodecError),
}

/// What the start of step `step_seq` does when its input was not encoded because
/// of `cause`. Pure.
///
/// Panics (a defect, with the step and the cause): as [`end_of_codec_failure`].
pub(super) fn step_input_not_encoded(step_seq: i32, cause: &InputNotEncoded) -> StepInputNotStored {
    match cause {
        InputNotEncoded::AboveStoredMaximum => {
            StepInputNotStored::TooLarge(StepInputTooLarge::AboveStoredMaximum)
        }
        InputNotEncoded::Codec(ValueCodecError::StoredSizeExceeded { actual, limit, .. }) => {
            StepInputNotStored::TooLarge(StepInputTooLarge::AboveLimit {
                actual: *actual,
                limit: *limit,
            })
        }
        InputNotEncoded::Codec(error) => {
            StepInputNotStored::CallEnds(end_of_codec_failure(step_seq, error))
        }
    }
}

/// The end of the call of step `step_seq` whose reply value was not encoded
/// for storage. A failure of the codec defers the call; a value over the stored
/// value limit is a refusal of the call. Pure.
///
/// Panics (a defect, with the step and the cause): as [`end_of_codec_failure`].
pub(super) fn reply_value_not_encoded(step_seq: i32, error: &ValueCodecError) -> DurableBodyError {
    if let ValueCodecError::StoredSizeExceeded { actual, limit, .. } = error {
        return DurableBodyError::InvalidCall(InvalidDurableCall::ReplyValueTooLarge {
            actual: *actual,
            limit: *limit,
        });
    }
    end_of_codec_failure(step_seq, error)
}

/// The end of a call whose codec failed: the run is due again. Pure.
///
/// Panics (a defect, with the step and the cause): a size, which the callers
/// take first, and a cause that only a decode, a key text or a recorded value
/// has. An encode of an input or a reply gives none of them.
fn end_of_codec_failure(step_seq: i32, error: &ValueCodecError) -> DurableBodyError {
    match error {
        ValueCodecError::CodecPanicked { .. } | ValueCodecError::CodecReturnedFailure { .. } => {
            DurableBodyError::CallDeferred {
                step_seq,
                cause: DeferredCallCause::ValueCodecRefused,
            }
        }
        ValueCodecError::StoredSizeExceeded { .. }
        | ValueCodecError::KeyTextTooLong { .. }
        | ValueCodecError::RecordedValueTooLarge { .. }
        | ValueCodecError::CodecMissingForEncodedValue { .. }
        | ValueCodecError::MalformedHeader { .. }
        | ValueCodecError::Erased(_) => {
            panic!("step {step_seq}: the encode of its value gave a cause of another operation: {error}")
        }
    }
}

/// The code of a recorded signal that the rules refuse. Pure.
fn signal_code(refusal: &SignalValidationError) -> CodedArgument {
    let (code, field) = refusal.invalid_call();
    CodedArgument { code, field }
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
    use perennial_core_model::core::task::error::ErrorCodeTextRefusal;
    use perennial_core_model::core::value_codec::{
        CodecCrash, CodecOperation, CodecRole, CodecRoot,
    };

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
                InvalidDurableCall::ReplyValueTooLarge {
                    actual: 2,
                    limit: 1,
                },
                coded(InvalidCallCode::ValueTooLarge, CallField::Value),
            ),
            (
                InvalidDurableCall::StepDeadlineOverMaximum {
                    deadline: DateTime::UNIX_EPOCH,
                },
                coded(InvalidCallCode::DueTimeOverMaximum, CallField::StartBy),
            ),
            (
                InvalidDurableCall::ChildDeadlineOverMaximum {
                    deadline: DateTime::UNIX_EPOCH,
                },
                coded(InvalidCallCode::DueTimeOverMaximum, CallField::Deadline),
            ),
            (
                InvalidDurableCall::StepDeadlineNotAfterDueTime {
                    due_at: DateTime::UNIX_EPOCH,
                },
                coded(InvalidCallCode::DeadlineNotAfterDueTime, CallField::StartBy),
            ),
            (
                InvalidDurableCall::ChildDeadlineNotAfterDueTime {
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
                InvalidDurableCall::WaitStopsTooManySteps { given: 1_001 },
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

    /// An input over the limit fails its step, and a reply over the limit is a
    /// refused argument. A failure of the codec makes the run due again.
    #[test]
    fn a_value_over_its_limit_is_refused_and_one_that_the_codec_fails_on_defers_the_call() {
        let over_the_limit = || ValueCodecError::StoredSizeExceeded {
            role: CodecRole::Input,
            actual: 9,
            limit: 4,
        };
        let over = over_the_limit();
        assert!(matches!(
            step_input_not_encoded(3, &InputNotEncoded::AboveStoredMaximum),
            StepInputNotStored::TooLarge(StepInputTooLarge::AboveStoredMaximum)
        ));
        assert!(matches!(
            step_input_not_encoded(3, &InputNotEncoded::Codec(over_the_limit())),
            StepInputNotStored::TooLarge(StepInputTooLarge::AboveLimit {
                actual: 9,
                limit: 4
            })
        ));
        assert_eq!(
            refused_cause(reply_value_not_encoded(3, &over)),
            InvalidDurableCall::ReplyValueTooLarge {
                actual: 9,
                limit: 4
            }
        );
        let failed = || ValueCodecError::CodecPanicked {
            role: CodecRole::Input,
            root: CodecRoot::workflow_run(uuid::Uuid::from_u128(1)),
            operation: CodecOperation::Encode,
            crash: CodecCrash::Panicked,
        };
        let StepInputNotStored::CallEnds(input_end) =
            step_input_not_encoded(3, &InputNotEncoded::Codec(failed()))
        else {
            panic!("a failed codec ends the call");
        };
        for end in [input_end, reply_value_not_encoded(3, &failed())] {
            assert!(
                matches!(
                    end,
                    DurableBodyError::CallDeferred {
                        step_seq: 3,
                        cause: DeferredCallCause::ValueCodecRefused,
                    }
                ),
                "{end:?}"
            );
        }
    }

    fn refused_cause(end: DurableBodyError) -> InvalidDurableCall {
        let DurableBodyError::InvalidCall(cause) = end else {
            panic!("the call must be refused, got {end:?}");
        };
        cause
    }
}
