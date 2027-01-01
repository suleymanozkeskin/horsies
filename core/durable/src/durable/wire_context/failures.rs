//! The record of a context call that did not answer, and the body result that
//! `new_segment` answers.
//!
//! ```text
//! {"reply": "suspended"}
//! {"reply": "stopped"}
//! {"reply": "failed", "error": {"class": "<kind of the failure>", "detail": "...", ...}}
//! {"reply": "defect", "subject": "...", "cause_code": "<DefectCauseCode>", "cause": "..."}
//! ```
//!
//! The failure record is refusal-like: a class, a detail text and the data of
//! the class. It holds no value slot: a reply that did not answer has no value
//! area (`WireReply::Refused`).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use serde_json::Value;
use uuid::Uuid;

use crate::durable::wire_context::members::{
    ErrorCodeText, HeldRunNotActiveWire, LongText, SuspendReasonWire,
};
use crate::durable::wire_context::scalars::{
    Count, HostText, Int32, MessageText, Small, Unsigned32,
};
use crate::durable::{DeferredCallCause, DurableBodyError, DurableBodyResult, NewSegmentError};
use perennial_core_model::catalog::{CodeEnum, InvalidCallCode, QuarantineReason};
use perennial_core_model::refusal::{CallField, DefectCauseCode, PerennialDefect};
use perennial_core_model::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause};
use perennial_core_model::wire::scalars::{Decimal, Text, UserJson};
use perennial_core_model::wire::shape::{WireShape, WireType};
use perennial_core_model::wire::write::{WireOut, WriteWire};
use perennial_core_store::workflow_engine::quarantine::render_quarantine_detail;
use perennial_core_store::workflow_engine::version_move::MoveDifference;

/// The count of the reasons of a quarantine.
const QUARANTINE_REASON_COUNT: usize = QuarantineReason::ALL.len();

/// The texts of the reasons of a quarantine, in catalog order.
const QUARANTINE_REASON_TEXTS: [&str; QUARANTINE_REASON_COUNT] = {
    let mut texts = [""; QUARANTINE_REASON_COUNT];
    let mut index = 0;
    while index < QUARANTINE_REASON_COUNT {
        texts[index] = QuarantineReason::ALL[index].as_str();
        index += 1;
    }
    texts
};

/// The reason of a quarantine: one text of the catalog `QuarantineReason`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuarantineReasonWire(pub QuarantineReason);

impl WireShape for QuarantineReasonWire {
    const SHAPE: WireType = WireType::Choice(&QUARANTINE_REASON_TEXTS);
}

impl ReadWire for QuarantineReasonWire {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let text = from.text()?;
        QuarantineReason::ALL
            .iter()
            .find(|reason| reason.as_str() == text)
            .map(|reason| Self(*reason))
            .ok_or_else(|| from.shape(ShapeCause::VariantUnknown))
    }
}

impl WriteWire for QuarantineReasonWire {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.0.as_str().to_owned())
    }
}

/// The count of the causes of a defect.
const DEFECT_CAUSE_COUNT: usize = <DefectCauseCode as CodeEnum>::CATALOG.members.len();

/// The texts of the causes of a defect, in catalog order.
const DEFECT_CAUSE_TEXTS: [&str; DEFECT_CAUSE_COUNT] = {
    let members = <DefectCauseCode as CodeEnum>::CATALOG.members;
    let mut texts = [""; DEFECT_CAUSE_COUNT];
    let mut index = 0;
    while index < DEFECT_CAUSE_COUNT {
        texts[index] = members[index].value;
        index += 1;
    }
    texts
};

/// The cause of a defect: one text of the catalog `DefectCauseCode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DefectCauseWire(pub DefectCauseCode);

impl WireShape for DefectCauseWire {
    const SHAPE: WireType = WireType::Choice(&DEFECT_CAUSE_TEXTS);
}

impl ReadWire for DefectCauseWire {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let text = from.text()?;
        <DefectCauseCode as CodeEnum>::VARIANTS
            .iter()
            .find(|cause| cause.wire_value() == text)
            .map(|cause| Self(*cause))
            .ok_or_else(|| from.shape(ShapeCause::VariantUnknown))
    }
}

impl WriteWire for DefectCauseWire {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.0.wire_value().to_owned())
    }
}

/// The count of the codes of an invalid call.
const INVALID_CALL_CODE_COUNT: usize = InvalidCallCode::ALL.len();

/// The texts of the codes of an invalid call, in catalog order.
const INVALID_CALL_CODE_TEXTS: [&str; INVALID_CALL_CODE_COUNT] = {
    let mut texts = [""; INVALID_CALL_CODE_COUNT];
    let mut index = 0;
    while index < INVALID_CALL_CODE_COUNT {
        texts[index] = InvalidCallCode::ALL[index].as_str();
        index += 1;
    }
    texts
};

/// The code of an invalid call: one text of the catalog `InvalidCallCode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidCallCodeWire(pub InvalidCallCode);

impl WireShape for InvalidCallCodeWire {
    const SHAPE: WireType = WireType::Choice(&INVALID_CALL_CODE_TEXTS);
}

impl ReadWire for InvalidCallCodeWire {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let text = from.text()?;
        InvalidCallCode::ALL
            .iter()
            .find(|code| code.as_str() == text)
            .map(|code| Self(*code))
            .ok_or_else(|| from.shape(ShapeCause::VariantUnknown))
    }
}

impl WriteWire for InvalidCallCodeWire {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.0.as_str().to_owned())
    }
}

/// The count of the arguments that a call names.
const CALL_FIELD_COUNT: usize = CallField::ALL.len();

/// The texts of the arguments that a call names, in catalog order.
const CALL_FIELD_TEXTS: [&str; CALL_FIELD_COUNT] = {
    let mut texts = [""; CALL_FIELD_COUNT];
    let mut index = 0;
    while index < CALL_FIELD_COUNT {
        texts[index] = CallField::ALL[index].snake_text();
        index += 1;
    }
    texts
};

/// The argument that an invalid call names: one text of the catalog
/// `CallField`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CallFieldWire(pub CallField);

impl WireShape for CallFieldWire {
    const SHAPE: WireType = WireType::Choice(&CALL_FIELD_TEXTS);
}

impl ReadWire for CallFieldWire {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let text = from.text()?;
        CallField::ALL
            .iter()
            .find(|field| field.snake_text() == text)
            .map(|field| Self(*field))
            .ok_or_else(|| from.shape(ShapeCause::VariantUnknown))
    }
}

impl WriteWire for CallFieldWire {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.0.snake_text().to_owned())
    }
}

context_union! {
    /// Why `new_segment` refused.
    pub enum NewSegmentRefusalWire, tag "kind" {
        NewSegmentWithOpenSteps = "new_segment_with_open_steps" { open_steps: Int32 },
        CarryValueTooLarge = "carry_value_too_large" {
            stored_bytes: Count,
            limit_bytes: Count,
        },
        CarryValueAboveStoredMaximum = "carry_value_above_stored_maximum" {},
        Codec = "codec" { detail: HostText },
        Broker = "broker" { detail: HostText },
    }
}

impl From<NewSegmentError> for NewSegmentRefusalWire {
    fn from(error: NewSegmentError) -> Self {
        match error {
            NewSegmentError::NewSegmentWithOpenSteps { open_steps } => {
                Self::NewSegmentWithOpenSteps {
                    open_steps: Int32(open_steps),
                }
            }
            NewSegmentError::CarryValueTooLarge {
                stored_bytes,
                limit_bytes,
            } => Self::CarryValueTooLarge {
                stored_bytes: Count(stored_bytes),
                limit_bytes: Count(limit_bytes),
            },
            NewSegmentError::CarryValueAboveStoredMaximum => Self::CarryValueAboveStoredMaximum {},
            NewSegmentError::Codec(error) => Self::Codec {
                detail: HostText::of(&error.to_string()),
            },
            NewSegmentError::Broker(error) => Self::Broker {
                detail: HostText::of(&error.to_string()),
            },
        }
    }
}

context_union! {
    /// Why a call is deferred to the next wake-up.
    pub enum DeferredCauseWire, tag "kind" {
        KeyMovedDuringCall = "key_moved_during_call" { tries: Unsigned32 },
        IdRangeNotOpen = "id_range_not_open" {
            retention_class_id: Small,
            range_id: Option<Int32>,
        },
        TaskRunEndLeafMissing = "task_run_end_leaf_missing" { task_run_id: Uuid },
        ValueCodecRefused = "value_codec_refused" {},
        IdGenerationFailed = "id_generation_failed" {},
    }
}

impl From<DeferredCallCause> for DeferredCauseWire {
    fn from(cause: DeferredCallCause) -> Self {
        match cause {
            DeferredCallCause::KeyMovedDuringCall { tries } => Self::KeyMovedDuringCall {
                tries: Unsigned32(tries),
            },
            DeferredCallCause::IdRangeNotOpen {
                retention_class_id,
                range_id,
            } => Self::IdRangeNotOpen {
                retention_class_id: Small(retention_class_id),
                range_id: range_id.map(Int32),
            },
            DeferredCallCause::TaskRunEndLeafMissing { task_run_id } => {
                Self::TaskRunEndLeafMissing { task_run_id }
            }
            DeferredCallCause::ValueCodecRefused => Self::ValueCodecRefused {},
            DeferredCallCause::IdGenerationFailed => Self::IdGenerationFailed {},
        }
    }
}

context_union! {
    /// How the replay of a pending version move differs from the journal.
    pub enum MoveDifferenceWire, tag "kind" {
        JournalMismatch = "journal_mismatch" { step_seq: Int32 },
        StepInputChanged = "step_input_changed" { step_seq: Int32 },
        EnteredEnding = "entered_ending" {},
        BufferedSignalNotAccepted = "buffered_signal_not_accepted" { signal_name_id: Int32 },
    }
}

impl From<MoveDifference> for MoveDifferenceWire {
    fn from(difference: MoveDifference) -> Self {
        match difference {
            MoveDifference::JournalMismatch { step_seq } => Self::JournalMismatch {
                step_seq: Int32(step_seq),
            },
            MoveDifference::StepInputChanged { step_seq } => Self::StepInputChanged {
                step_seq: Int32(step_seq),
            },
            MoveDifference::EnteredEnding => Self::EnteredEnding {},
            MoveDifference::BufferedSignalNotAccepted { signal_name_id } => {
                Self::BufferedSignalNotAccepted {
                    signal_name_id: Int32(signal_name_id),
                }
            }
        }
    }
}

context_union! {
    /// The failure of a context call: [`DurableBodyError`], one class for
    /// each variant, each with the text of the failure (`detail`). The body
    /// sees `invalid_call` as the refusal `InvalidCall` of its call; every
    /// other class ends the wake-up by the engine's rule. The declared error
    /// data of `workflow_failed`, a user value, does not cross: the record has
    /// no value area, and no context call fails with that class (it is a body's
    /// own result).
    pub enum BodyErrorWire, tag "class" {
        Suspend = "suspend" {
            detail: HostText,
            step_seq: Int32,
            wake_up_generation: LongText,
            reason: SuspendReasonWire,
            next_due_at: Option<DateTime<Utc>>,
        },
        Quarantine = "quarantine" { detail: HostText, reason: QuarantineReasonWire },
        NewSegment = "new_segment" { detail: HostText, refusal: NewSegmentRefusalWire },
        WorkflowFailed = "workflow_failed" {
            detail: HostText,
            error_code: ErrorCodeText,
            error_message: Option<MessageText>,
        },
        InvalidCall = "invalid_call" {
            detail: HostText,
            code: InvalidCallCodeWire,
            field: CallFieldWire,
        },
        WakeUpTimeLimit = "wake_up_time_limit" { detail: HostText, step_seq: Int32 },
        LostClaim = "lost_claim" { detail: HostText },
        RunNotActive = "run_not_active" { detail: HostText, state: HeldRunNotActiveWire },
        RunAbsent = "run_absent" { detail: HostText },
        CallDeferred = "call_deferred" {
            detail: HostText,
            step_seq: Int32,
            cause: DeferredCauseWire,
        },
        VersionMoveRefused = "version_move_refused" {
            detail: HostText,
            difference: MoveDifferenceWire,
        },
        VersionMoveSuperseded = "version_move_superseded" { detail: HostText },
        Broker = "broker" { detail: HostText },
    }
}

impl From<DurableBodyError> for BodyErrorWire {
    fn from(error: DurableBodyError) -> Self {
        let detail = HostText::of(&error.to_string());
        match error {
            DurableBodyError::Suspend(signal) => {
                let Some(wake_up_generation) = signal.wake_up_generation else {
                    panic!(
                        "defect: a suspend signal with no wake-up claim (step {}) crossed as a \
                         context failure",
                        signal.step_seq
                    );
                };
                Self::Suspend {
                    detail,
                    step_seq: Int32(signal.step_seq),
                    wake_up_generation: Decimal(wake_up_generation),
                    reason: signal.reason.into(),
                    next_due_at: signal.next_due_at,
                }
            }
            DurableBodyError::Quarantine(quarantine) => Self::Quarantine {
                detail: HostText::of(&render_quarantine_detail(&quarantine)),
                reason: QuarantineReasonWire(quarantine.reason()),
            },
            DurableBodyError::NewSegment(refusal) => Self::NewSegment {
                detail,
                refusal: refusal.into(),
            },
            DurableBodyError::WorkflowFailed {
                error_code,
                error_message,
                error_data: _,
            } => Self::WorkflowFailed {
                detail,
                error_code: Text(error_code),
                error_message: error_message.map(MessageText),
            },
            DurableBodyError::InvalidCall(cause) => {
                let detail = HostText::of(&cause.to_string());
                let argument = cause.coded_argument();
                Self::InvalidCall {
                    detail,
                    code: InvalidCallCodeWire(argument.code),
                    field: CallFieldWire(argument.field),
                }
            }
            DurableBodyError::WakeUpTimeLimit { step_seq } => Self::WakeUpTimeLimit {
                detail,
                step_seq: Int32(step_seq),
            },
            DurableBodyError::LostClaim => Self::LostClaim { detail },
            DurableBodyError::RunNotActive { state } => Self::RunNotActive {
                detail,
                state: state.into(),
            },
            DurableBodyError::RunAbsent => Self::RunAbsent { detail },
            DurableBodyError::CallDeferred { step_seq, cause } => Self::CallDeferred {
                detail,
                step_seq: Int32(step_seq),
                cause: cause.into(),
            },
            DurableBodyError::VersionMoveRefused(difference) => Self::VersionMoveRefused {
                detail,
                difference: difference.into(),
            },
            DurableBodyError::VersionMoveSuperseded => Self::VersionMoveSuperseded { detail },
            DurableBodyError::Broker(_) | DurableBodyError::DatabaseFailureOfCall { .. } => {
                Self::Broker { detail }
            }
        }
    }
}

context_union! {
    /// The reply of a context call that did not answer.
    pub enum UnansweredReply, tag "reply" {
        /// The call ended in a suspend: the host unwinds its body.
        Suspended = "suspended" {},
        /// The context is sealed by a stop, or the body called after its
        /// suspend: the host unwinds its body.
        Stopped = "stopped" {},
        /// The call failed.
        Failed = "failed" { error: BodyErrorWire },
        /// A defect of the client library or of the core: the host raises
        /// `PerennialDefect` in the body.
        Defect = "defect" {
            subject: HostText,
            cause_code: DefectCauseWire,
            cause: HostText,
        },
    }
}

impl UnansweredReply {
    /// The record of the defect `defect`. Pure.
    pub fn of_defect(defect: &PerennialDefect) -> Self {
        Self::Defect {
            subject: HostText::of(&defect.subject.text()),
            cause_code: DefectCauseWire(defect.cause.code()),
            cause: HostText::of(&defect.cause.text()),
        }
    }
}

context_union! {
    /// The result of a durable body, as `new_segment` answers it: the host
    /// returns it at the end of its body.
    pub enum BodyResultWire, tag "kind" {
        Completed = "completed" { output: UserJson },
        Failed = "failed" {
            error_code: ErrorCodeText,
            error_message: Option<MessageText>,
            error_data: Option<UserJson>,
        },
        NewSegment = "new_segment" { carry: UserJson, target_version: Option<Small> },
        Yield = "yield" {},
        CancelledByEndRequest = "cancelled_by_end_request" { command_id: Uuid },
    }
}

impl From<DurableBodyResult> for BodyResultWire {
    fn from(result: DurableBodyResult) -> Self {
        match result {
            DurableBodyResult::Completed(output) => Self::Completed {
                output: UserJson(output.into()),
            },
            DurableBodyResult::Failed {
                error_code,
                error_message,
                error_data,
            } => Self::Failed {
                error_code: Text(error_code),
                error_message: error_message.map(MessageText),
                error_data: error_data.map(|data| UserJson(data.into())),
            },
            DurableBodyResult::NewSegment {
                carry_bytes,
                target_version,
            } => Self::NewSegment {
                carry: UserJson(carry_bytes.into()),
                target_version: target_version.map(Small),
            },
            DurableBodyResult::Yield => Self::Yield {},
            DurableBodyResult::CancelledByEndRequest(cancelled) => Self::CancelledByEndRequest {
                command_id: cancelled.command_id(),
            },
        }
    }
}

#[cfg(test)]
mod invalid_call_tests {
    use serde_json::json;

    use super::*;
    use crate::durable::{InvalidDurableCall, StepHandleArgument};

    fn written(error: DurableBodyError) -> Value {
        BodyErrorWire::from(error).write(&mut WireOut::new())
    }

    #[test]
    fn an_invalid_call_crosses_with_its_code_and_its_argument() {
        let record = written(DurableBodyError::InvalidCall(
            InvalidDurableCall::SleepNotAboveZero,
        ));
        assert_eq!(record["class"], "invalid_call");
        assert_eq!(record["code"], json!("DURATION_OUT_OF_RANGE"));
        assert_eq!(record["field"], json!("until"));
    }

    #[test]
    fn an_invalid_call_of_a_step_handle_crosses_with_the_argument_that_held_the_handle() {
        let record = written(DurableBodyError::InvalidCall(
            InvalidDurableCall::StepHandleNotInSegment {
                step_seq: 3,
                argument: StepHandleArgument::Pending,
            },
        ));
        assert_eq!(record["class"], "invalid_call");
        assert_eq!(record["code"], json!("STEP_NOT_IN_SEGMENT"));
        assert_eq!(record["field"], json!("pending"));
    }
}
