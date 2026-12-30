//! The text form of a lost workflow rerun.
//!
//! The text holds the whole request of the rerun: the command id (the new
//! run's id), the source run and its retention class, the operator reason, the
//! key and the trace. A repeat reads the stored command by the command id, or
//! runs the same request again.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::outbox::WorkflowDefinition;
use crate::broker::repeat::{read_workflow_form, write_len_prefixed, write_workflow_form};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::history::rerun::{RerunKey, WorkflowRerunRequest};
use crate::text_forms::LostCallSubtag;
use crate::workflow_engine::start::WorkflowStartTrace;
use perennial_core_model::core::id_texts::{
    decode_text_form, encode_text_form, BinaryReader, TextFormError, TextFormKind,
};
use perennial_core_model::core::task::SendOnce;

/// A lost workflow rerun, as `app.repeat` repairs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LostWorkflowRerun {
    pub request: WorkflowRerunRequest,
    /// The workflow, version and form of the source run: what the new run is
    /// a run of.
    pub definition: WorkflowDefinition,
}

fn malformed(reason: &'static str) -> TextFormError {
    TextFormError::Malformed {
        expected: TextFormKind::OutcomeUnknown,
        reason,
    }
}

impl LostWorkflowRerun {
    /// The `OutcomeUnknown` text of the rerun.
    ///
    /// Errors: [`TextFormError::TooLarge`] when the text is over the bound of
    /// its form.
    pub fn to_text(&self) -> Result<String, TextFormError> {
        let request = &self.request;
        let mut buf = vec![LostCallSubtag::WorkflowRerun.byte()];
        write_len_prefixed(&mut buf, self.definition.workflow_name.as_bytes())?;
        buf.extend_from_slice(&self.definition.version.to_be_bytes());
        write_workflow_form(&mut buf, self.definition.form);
        buf.extend_from_slice(request.command_id.as_bytes());
        buf.extend_from_slice(request.source.workflow_run_id.as_bytes());
        buf.extend_from_slice(&request.source.retention_class_id.to_be_bytes());
        write_len_prefixed(&mut buf, request.operator_reason.as_bytes())?;
        write_key(&mut buf, &request.key)?;
        match &request.trace {
            None => buf.push(0),
            Some(trace) => {
                buf.push(1);
                buf.extend_from_slice(trace.trace_id.as_bytes());
                write_len_prefixed(&mut buf, trace.trace_carrier.as_bytes())?;
            }
        }
        encode_text_form(TextFormKind::OutcomeUnknown, &buf)
    }

    /// The rerun of `text`.
    ///
    /// Errors: [`TextFormError`] for a text of another kind, of a newer
    /// format, over its bound, or whose payload is malformed or has another
    /// subtag.
    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let bytes = decode_text_form(TextFormKind::OutcomeUnknown, text)?;
        Self::from_payload(&bytes)
    }

    /// Reads a lost workflow rerun from an already decoded `OutcomeUnknown`
    /// payload.
    pub(crate) fn from_payload(bytes: &[u8]) -> Result<Self, TextFormError> {
        let mut reader = BinaryReader::new(bytes, TextFormKind::OutcomeUnknown);
        if reader.read_u8()? != LostCallSubtag::WorkflowRerun.byte() {
            return Err(malformed("unexpected OutcomeUnknown operation tag"));
        }
        let workflow_name = reader.read_string()?;
        let version = reader.read_i16()?;
        let form = read_workflow_form(&mut reader)?;
        let command_id = reader.read_uuid()?;
        let workflow_run_id = reader.read_uuid()?;
        let retention_class_id = reader.read_i16()?;
        let operator_reason = reader.read_string()?;
        let key = read_key(&mut reader)?;
        let trace = match reader.read_u8()? {
            0 => None,
            1 => Some(WorkflowStartTrace {
                trace_id: reader.read_uuid()?,
                trace_carrier: reader.read_string()?,
            }),
            _ => return Err(malformed("invalid trace tag")),
        };
        reader.finish()?;
        Ok(Self {
            definition: WorkflowDefinition {
                workflow_name,
                version,
                form,
            },
            request: WorkflowRerunRequest {
                command_id,
                source: WorkflowRunLocation {
                    workflow_run_id,
                    retention_class_id,
                },
                operator_reason,
                key,
                trace,
            },
        })
    }
}

fn write_key(buf: &mut Vec<u8>, key: &RerunKey) -> Result<(), TextFormError> {
    match key {
        RerunKey::Unkeyed => buf.push(0),
        RerunKey::Keyed(once) => {
            buf.push(1);
            write_len_prefixed(buf, once.key.as_bytes())?;
            match once.keep_micros {
                None => buf.push(0),
                Some(micros) => {
                    buf.push(1);
                    buf.extend_from_slice(&micros.to_be_bytes());
                }
            }
        }
    }
    Ok(())
}

fn read_key(reader: &mut BinaryReader<'_>) -> Result<RerunKey, TextFormError> {
    match reader.read_u8()? {
        0 => Ok(RerunKey::Unkeyed),
        1 => {
            let key = reader.read_string()?;
            let once = match reader.read_u8()? {
                0 => SendOnce::forever(key),
                1 => SendOnce::from_micros(key, reader.read_u64()?),
                _ => return Err(malformed("invalid keep tag")),
            };
            once.map(RerunKey::Keyed)
                .map_err(|_| malformed("invalid key in rerun payload"))
        }
        _ => Err(malformed("invalid key tag")),
    }
}
