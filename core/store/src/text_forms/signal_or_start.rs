//! The text form of a lost signal-or-start: subtag
//! [`LostCallSubtag::SignalOrStart`].
//!
//! The payload holds the prepared workflow start (with its key) and the
//! prepared signal, aimed at the new run; a call that meets the key's open run
//! re-aims the signal.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::repeat::{
    read_prepared_workflow_start, read_workflow_form, write_prepared_workflow_start,
    write_workflow_form,
};
use crate::text_forms::signal::{read_prepared_signal, write_prepared_signal};
use crate::text_forms::LostCallSubtag;
use crate::workflow_engine::signals::PreparedSignal;
use crate::workflow_engine::start::PreparedWorkflowStart;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::id_texts::{
    decode_text_form, encode_text_form, BinaryReader, TextFormError, TextFormKind,
};

/// The text form of a lost signal-or-start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutcomeUnknownSignalOrStart {
    pub start: PreparedWorkflowStart,
    pub signal: PreparedSignal,
    /// The form of the workflow that the start names.
    pub form: WorkflowForm,
}

impl OutcomeUnknownSignalOrStart {
    /// The `ou_` text of the lost call.
    ///
    /// Errors: [`TextFormError::TooLarge`] above the cap of the text form kind;
    /// [`TextFormError::Malformed`] for an end request signal.
    pub fn to_text(&self) -> Result<String, TextFormError> {
        let mut buf = vec![LostCallSubtag::SignalOrStart.byte()];
        write_workflow_form(&mut buf, self.form);
        write_prepared_workflow_start(&mut buf, &self.start)?;
        write_prepared_signal(&mut buf, &self.signal)?;
        encode_text_form(TextFormKind::OutcomeUnknown, &buf)
    }

    /// Reads the text of a lost signal-or-start.
    ///
    /// Errors: [`TextFormError`] as for [`crate::text_forms::signal::OutcomeUnknownSignal::parse`].
    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let bytes = decode_text_form(TextFormKind::OutcomeUnknown, text)?;
        Self::from_payload(&bytes)
    }

    /// Reads a lost signal-or-start from an already decoded `OutcomeUnknown`
    /// payload.
    pub(crate) fn from_payload(bytes: &[u8]) -> Result<Self, TextFormError> {
        let mut reader = BinaryReader::new(bytes, TextFormKind::OutcomeUnknown);
        if reader.read_u8()? != LostCallSubtag::SignalOrStart.byte() {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::OutcomeUnknown,
                reason: "unexpected OutcomeUnknown operation tag",
            });
        }
        let form = read_workflow_form(&mut reader)?;
        let start = read_prepared_workflow_start(&mut reader)?;
        let signal = read_prepared_signal(&mut reader)?;
        reader.finish()?;
        Ok(Self {
            start,
            signal,
            form,
        })
    }
}

#[cfg(test)]
mod tests;
