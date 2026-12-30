//! What a failure of the app's value codec does to a relayed command.
//!
//! The relay decodes the values of a command, and encodes some of them again
//! for the run that receives them. The caller committed the command, and a
//! stored refusal is its final answer. The codec is code of the app: it can
//! raise for a moment (its key service does not answer), and a worker of an
//! older deployment can miss it. Such a failure says nothing about the call,
//! so the command stays queued, the pass reports it and goes on, and every
//! later pass tries it again. A worker releases a claimed task whose input its
//! codec cannot decode in the same way.
//!
//! Only a property of the value ends the command: the key of the value was
//! destroyed, or the value is larger than its bound.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::RelayError;
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::core::value_codec::ValueCodecError;
use perennial_core_store::broker::outbox::CallRefusedAtApply;

/// What a value that the relay could not read or write does to its command.
#[derive(Debug)]
pub(super) enum ValueFailure {
    /// The answer of the command: the command row stores it.
    Refused(CallRefusedAtApply),
    /// No answer of the command: it stays queued, and the pass reports the
    /// failure.
    StaysQueued(RelayError),
}

/// What `error`, a codec failure on a value of the item `item_index`, does to
/// the command. Pure.
pub(super) fn value_failure(error: ValueCodecError, item_index: u32) -> ValueFailure {
    let deploy =
        |code| ValueFailure::Refused(CallRefusedAtApply::DeployRefused { item_index, code });
    match error {
        ValueCodecError::Erased(erased) => {
            ValueFailure::Refused(CallRefusedAtApply::ValueErased { root: erased.root })
        }
        ValueCodecError::StoredSizeExceeded { .. } => deploy(DeployCode::ValueOverRegisteredLimit),
        ValueCodecError::KeyTextTooLong { .. } | ValueCodecError::RecordedValueTooLarge { .. } => {
            deploy(DeployCode::ValueCodecRefused)
        }
        failed @ (ValueCodecError::CodecPanicked { .. }
        | ValueCodecError::CodecReturnedFailure { .. }
        | ValueCodecError::CodecMissingForEncodedValue { .. }
        | ValueCodecError::MalformedHeader { .. }) => {
            ValueFailure::StaysQueued(RelayError::ValueCodec(failed))
        }
    }
}
