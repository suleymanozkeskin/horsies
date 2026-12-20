//! The text form of a lost signal: subtag [`LostCallSubtag::Signal`].
//!
//! The payload holds the prepared signal as the caller made it: its target
//! run, the workflow name of the caller's ref, the signal name, the plain
//! payload, the match key text, the dedup digest and the request id. A repeat
//! finds the first copy by the request id and the dedup digest.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::repeat::{
    decode_text_form, encode_text_form, write_len_prefixed, BinaryReader, TextFormError,
    TextFormKind,
};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::core::history::identity::uuid7::is_client_uuid7;
use crate::text_forms::LostCallSubtag;
use crate::workflow_engine::signals::{
    prepare_match_key, validate_signal_name, HeldSignalParts, PreparedMatchKey, PreparedSignal,
    SignalMatchKey, SignalNameKind, SignalSender, SignalTargetKnowledge,
};

/// The text form of a lost signal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutcomeUnknownSignal {
    pub signal: PreparedSignal,
}

const NO_MATCH_KEY: u8 = 0;
const MATCH_KEY: u8 = 1;

fn malformed(reason: &'static str) -> TextFormError {
    TextFormError::Malformed {
        expected: TextFormKind::OutcomeUnknown,
        reason,
    }
}

/// Writes `signal` after the subtag. A signal that is not a caller's declared
/// signal (the end request) has no text form.
///
/// Errors: [`TextFormError::Malformed`] for the end request;
/// [`TextFormError::TooLarge`] for a field over the length prefix.
pub(crate) fn write_prepared_signal(
    buf: &mut Vec<u8>,
    signal: &PreparedSignal,
) -> Result<(), TextFormError> {
    let SignalNameKind::Declared(name) = &signal.name else {
        return Err(malformed("only a caller's declared signal has a text form"));
    };
    buf.extend_from_slice(signal.target.workflow_run_id.as_bytes());
    buf.extend_from_slice(&signal.target.retention_class_id.to_be_bytes());
    match &signal.expected_workflow_name {
        Some(expected_workflow_name) => {
            buf.push(1);
            write_len_prefixed(buf, expected_workflow_name.as_bytes())?;
        }
        None => buf.push(0),
    }
    write_len_prefixed(buf, name.as_bytes())?;
    write_len_prefixed(buf, &signal.payload_plain)?;
    match &signal.match_key {
        PreparedMatchKey::NoKey => buf.push(NO_MATCH_KEY),
        PreparedMatchKey::Key { text, .. } => {
            buf.push(MATCH_KEY);
            write_len_prefixed(buf, text.as_bytes())?;
        }
    }
    buf.extend_from_slice(signal.dedup_digest.as_bytes());
    buf.extend_from_slice(signal.request_id.as_bytes());
    Ok(())
}

/// Reads a signal that [`write_prepared_signal`] wrote.
///
/// Errors: [`TextFormError::Malformed`] for a field that is out of its bound.
pub(crate) fn read_prepared_signal(
    reader: &mut BinaryReader<'_>,
) -> Result<PreparedSignal, TextFormError> {
    let workflow_run_id = reader.read_uuid()?;
    let retention_class_id = reader.read_i16()?;
    let expected_workflow_name = match reader.read_u8()? {
        0 => None,
        1 => Some(reader.read_string()?),
        _ => return Err(malformed("invalid expected workflow name flag")),
    };
    let signal_name = reader.read_string()?;
    validate_signal_name(&signal_name).map_err(|_| malformed("signal name out of bounds"))?;
    let payload_plain = reader.read_bytes()?;
    let match_key = match reader.read_u8()? {
        NO_MATCH_KEY => PreparedMatchKey::NoKey,
        MATCH_KEY => prepare_match_key(SignalMatchKey::Key(reader.read_string()?))
            .map_err(|_| malformed("match key out of bounds"))?,
        _ => return Err(malformed("invalid match key flag")),
    };
    let dedup_digest = reader.read_uuid()?;
    let request_id = reader.read_uuid()?;
    if !is_client_uuid7(request_id) {
        return Err(malformed("request id is not a client UUIDv7"));
    }
    Ok(PreparedSignal::from_held(
        HeldSignalParts {
            target: WorkflowRunLocation {
                workflow_run_id,
                retention_class_id,
            },
            target_knowledge: SignalTargetKnowledge::Located,
            expected_workflow_name,
            signal_name,
            payload_plain,
            match_key,
            dedup_digest,
            request_id,
        },
        SignalSender::Caller,
    ))
}

impl OutcomeUnknownSignal {
    /// The `ou_` text of the lost signal.
    ///
    /// Errors: as [`write_prepared_signal`], and
    /// [`TextFormError::TooLarge`] above the cap of the text form kind.
    pub fn to_text(&self) -> Result<String, TextFormError> {
        let mut buf = vec![LostCallSubtag::Signal.byte()];
        write_prepared_signal(&mut buf, &self.signal)?;
        encode_text_form(TextFormKind::OutcomeUnknown, &buf)
    }

    /// Reads the text of a lost signal.
    ///
    /// Errors: [`TextFormError`] for a text over its cap (refused before
    /// decode), of another kind, from a newer format, malformed, or of
    /// another subtag.
    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let bytes = decode_text_form(TextFormKind::OutcomeUnknown, text)?;
        let mut reader = BinaryReader::new(&bytes, TextFormKind::OutcomeUnknown);
        if reader.read_u8()? != LostCallSubtag::Signal.byte() {
            return Err(malformed("unexpected OutcomeUnknown operation tag"));
        }
        let signal = read_prepared_signal(&mut reader)?;
        reader.finish()?;
        Ok(Self { signal })
    }
}

#[cfg(test)]
mod tests;
