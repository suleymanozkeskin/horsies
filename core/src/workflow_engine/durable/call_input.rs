//! The input that a call of a durable body gives to a step, a child or the next
//! segment.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

/// What the replay compares for an input above the stored maximum. It is no JSON
/// text, so no input of a program has it.
const ABOVE_STORED_MAXIMUM_MARK: &[u8] = b"an input above the stored maximum";

/// The plain input of a call.
///
/// A client stops the write of an input at `STORED_VALUE_MAXIMUM`, so neither the
/// text nor its full size comes to the core. Each input above that maximum is one
/// value for the replay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallInput {
    /// The canonical JSON text of the input.
    Json(Vec<u8>),
    /// The JSON text of the input is above `STORED_VALUE_MAXIMUM`: no limit of a
    /// cluster accepts it.
    AboveStoredMaximum,
}

impl CallInput {
    /// The bytes that the replay compares with the journal. Pure.
    pub fn replay_bytes(&self) -> &[u8] {
        match self {
            Self::Json(text) => text,
            Self::AboveStoredMaximum => ABOVE_STORED_MAXIMUM_MARK,
        }
    }
}

impl From<Vec<u8>> for CallInput {
    fn from(text: Vec<u8>) -> Self {
        Self::Json(text)
    }
}
