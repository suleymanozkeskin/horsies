//! The text form of a lost task rerun.
//!
//! The form holds the request of the rerun with its pre-assigned command id
//! and run id. A repeat reads the form back into the same request and runs it
//! again: the command id finds the first call, if it committed.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::repeat::{
    decode_text_form, encode_text_form, read_deadline, read_declared_limit, read_due, read_trace,
    write_deadline, write_declared_limit, write_due, write_len_prefixed, write_trace, BinaryReader,
    TextFormError, TextFormKind,
};
use crate::core::history::rerun::TaskRerunRequest;
use crate::core::SendOnce;
use crate::text_forms::LostCallSubtag;

/// The request of a lost task rerun, as its text form holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutcomeUnknownTaskRerun {
    pub request: TaskRerunRequest,
    /// The name of the task of the source run: what the new run is a run of.
    pub task_name: String,
}

fn malformed(reason: &'static str) -> TextFormError {
    TextFormError::Malformed {
        expected: TextFormKind::OutcomeUnknown,
        reason,
    }
}

fn write_option_uuid(buf: &mut Vec<u8>, value: Option<Uuid>) {
    match value {
        None => buf.push(0),
        Some(id) => {
            buf.push(1);
            buf.extend_from_slice(id.as_bytes());
        }
    }
}

fn write_option_codec_root(buf: &mut Vec<u8>, value: Option<crate::core::value_codec::CodecRoot>) {
    match value {
        None => buf.push(0),
        Some(root) => {
            let kind: u8 = match root {
                crate::core::value_codec::CodecRoot::TaskRun(_) => 1,
                crate::core::value_codec::CodecRoot::WorkflowRun(_) => 2,
                crate::core::value_codec::CodecRoot::Schedule(_) => 3,
                crate::core::value_codec::CodecRoot::HeldCall(_) => 4,
            };
            buf.push(kind);
            buf.extend_from_slice(root.uuid().as_bytes());
        }
    }
}

fn read_option_codec_root(
    reader: &mut BinaryReader<'_>,
) -> Result<Option<crate::core::value_codec::CodecRoot>, TextFormError> {
    match reader.read_u8()? {
        0 => Ok(None),
        1 => Ok(Some(crate::core::value_codec::CodecRoot::task_run(
            reader.read_uuid()?,
        ))),
        2 => Ok(Some(crate::core::value_codec::CodecRoot::workflow_run(
            reader.read_uuid()?,
        ))),
        3 => Ok(Some(crate::core::value_codec::CodecRoot::Schedule(
            reader.read_uuid()?,
        ))),
        4 => Ok(Some(crate::core::value_codec::CodecRoot::HeldCall(
            reader.read_uuid()?,
        ))),
        _ => Err(malformed("unknown codec root kind")),
    }
}

fn write_option_i16(buf: &mut Vec<u8>, value: Option<i16>) {
    match value {
        None => buf.push(0),
        Some(number) => {
            buf.push(1);
            buf.extend_from_slice(&number.to_be_bytes());
        }
    }
}

fn write_option_bytes(buf: &mut Vec<u8>, value: Option<&[u8]>) -> Result<(), TextFormError> {
    match value {
        None => buf.push(0),
        Some(bytes) => {
            buf.push(1);
            write_len_prefixed(buf, bytes)?;
        }
    }
    Ok(())
}

fn write_once(buf: &mut Vec<u8>, once: Option<&SendOnce>) -> Result<(), TextFormError> {
    match once {
        None => buf.push(0),
        Some(once) => {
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

fn read_option_uuid(reader: &mut BinaryReader<'_>) -> Result<Option<Uuid>, TextFormError> {
    match reader.read_u8()? {
        0 => Ok(None),
        1 => Ok(Some(reader.read_uuid()?)),
        _ => Err(malformed("invalid optional id tag")),
    }
}

fn read_option_i16(reader: &mut BinaryReader<'_>) -> Result<Option<i16>, TextFormError> {
    match reader.read_u8()? {
        0 => Ok(None),
        1 => Ok(Some(reader.read_i16()?)),
        _ => Err(malformed("invalid optional number tag")),
    }
}

fn read_option_bytes(reader: &mut BinaryReader<'_>) -> Result<Option<Vec<u8>>, TextFormError> {
    match reader.read_u8()? {
        0 => Ok(None),
        1 => Ok(Some(reader.read_bytes()?)),
        _ => Err(malformed("invalid optional bytes tag")),
    }
}

fn read_option_string(reader: &mut BinaryReader<'_>) -> Result<Option<String>, TextFormError> {
    match reader.read_u8()? {
        0 => Ok(None),
        1 => Ok(Some(reader.read_string()?)),
        _ => Err(malformed("invalid optional text tag")),
    }
}

fn read_once(reader: &mut BinaryReader<'_>) -> Result<Option<SendOnce>, TextFormError> {
    match reader.read_u8()? {
        0 => Ok(None),
        1 => {
            let key = reader.read_string()?;
            let once = match reader.read_u8()? {
                0 => SendOnce::forever(key),
                1 => SendOnce::from_micros(key, reader.read_u64()?),
                _ => return Err(malformed("invalid once keep tag")),
            };
            once.map(Some)
                .map_err(|_| malformed("invalid once key in rerun payload"))
        }
        _ => Err(malformed("invalid once key tag")),
    }
}

fn read_option_timestamp(
    reader: &mut BinaryReader<'_>,
) -> Result<Option<DateTime<Utc>>, TextFormError> {
    match reader.read_u8()? {
        0 => Ok(None),
        1 => Ok(Some(reader.read_timestamp()?)),
        _ => Err(malformed("invalid optional timestamp tag")),
    }
}

impl OutcomeUnknownTaskRerun {
    /// The text form of the request.
    ///
    /// Errors: [`TextFormError::TooLarge`] when the request is above the byte
    /// cap of the `OutcomeUnknown` form.
    pub fn to_text(&self) -> Result<String, TextFormError> {
        let request = &self.request;
        let mut buf = Vec::with_capacity(256);
        buf.push(LostCallSubtag::TaskRerun.byte());
        write_len_prefixed(&mut buf, self.task_name.as_bytes())?;
        write_option_uuid(&mut buf, request.command_id);
        write_option_uuid(&mut buf, request.new_task_run_id);
        buf.extend_from_slice(request.source_task_run_id.as_bytes());
        write_option_i16(&mut buf, request.source_retention_class_id);
        write_option_codec_root(&mut buf, request.source_codec_root_override);
        buf.extend_from_slice(&request.retention_class_id.to_be_bytes());
        write_len_prefixed(&mut buf, request.operator_reason.as_bytes())?;
        write_option_bytes(&mut buf, request.input_override.as_deref())?;
        write_option_bytes(
            &mut buf,
            request.queue_override.as_deref().map(str::as_bytes),
        )?;
        write_option_i16(&mut buf, request.priority);
        write_option_i16(&mut buf, request.max_attempts);
        write_due(&mut buf, request.due);
        write_deadline(&mut buf, request.deadline);
        write_once(&mut buf, request.once.as_ref())?;
        write_declared_limit(&mut buf, request.declared_run_limit.as_ref())?;
        write_trace(&mut buf, request.trace.as_ref())?;
        match request.sent_at {
            None => buf.push(0),
            Some(at) => {
                buf.push(1);
                buf.extend_from_slice(&at.timestamp_micros().to_be_bytes());
            }
        }
        encode_text_form(TextFormKind::OutcomeUnknown, &buf)
    }

    /// The request that `text` holds.
    ///
    /// Errors: [`TextFormError`] for a text over the byte cap (refused before
    /// it is decoded), of another kind, of another operation or malformed.
    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let bytes = decode_text_form(TextFormKind::OutcomeUnknown, text)?;
        let mut reader = BinaryReader::new(&bytes, TextFormKind::OutcomeUnknown);
        if reader.read_u8()? != LostCallSubtag::TaskRerun.byte() {
            return Err(malformed("unexpected OutcomeUnknown operation tag"));
        }
        let task_name = reader.read_string()?;
        let command_id = read_option_uuid(&mut reader)?;
        let new_task_run_id = read_option_uuid(&mut reader)?;
        let source_task_run_id = reader.read_uuid()?;
        let source_retention_class_id = read_option_i16(&mut reader)?;
        let source_codec_root_override = read_option_codec_root(&mut reader)?;
        let retention_class_id = reader.read_i16()?;
        let operator_reason = reader.read_string()?;
        let input_override = read_option_bytes(&mut reader)?;
        let queue_override = read_option_string(&mut reader)?;
        let priority = read_option_i16(&mut reader)?;
        let max_attempts = read_option_i16(&mut reader)?;
        let due = read_due(&mut reader)?;
        let deadline = read_deadline(&mut reader)?;
        let once = read_once(&mut reader)?;
        let declared_run_limit = read_declared_limit(&mut reader)?;
        let trace = read_trace(&mut reader)?;
        let sent_at = read_option_timestamp(&mut reader)?;
        reader.finish()?;
        Ok(Self {
            task_name,
            request: TaskRerunRequest {
                command_id,
                new_task_run_id,
                source_task_run_id,
                source_retention_class_id,
                source_codec_root_override,
                retention_class_id,
                operator_reason,
                input_override,
                queue_override,
                priority,
                max_attempts,
                due,
                deadline,
                once,
                declared_run_limit,
                trace,
                sent_at,
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::workflow_reads::WorkflowRunLocation;
    use crate::core::history::enqueue::TaskSendDue;
    use crate::core::history::rerun::{RerunKey, WorkflowRerunRequest};
    use crate::text_forms::workflow_rerun::LostWorkflowRerun;

    #[test]
    fn lost_rerun_text_forms_preserve_subsecond_once_keep_micros() {
        let once = SendOnce::from_micros("subsec-key", 1_500_000).expect("1.5 s is valid");
        let task_rerun = OutcomeUnknownTaskRerun {
            request: TaskRerunRequest {
                command_id: Some(Uuid::from_u128(1)),
                new_task_run_id: Some(Uuid::from_u128(2)),
                source_task_run_id: Uuid::from_u128(3),
                source_retention_class_id: Some(1),
                source_codec_root_override: None,
                retention_class_id: 1,
                operator_reason: "retry".to_owned(),
                input_override: None,
                queue_override: None,
                priority: None,
                max_attempts: None,
                due: TaskSendDue::Immediate,
                deadline: None,
                once: Some(once.clone()),
                declared_run_limit: None,
                trace: None,
                sent_at: None,
            },
            task_name: "billing_task".to_owned(),
        };
        let encoded_task = task_rerun.to_text().expect("encode task rerun");
        let decoded_task =
            OutcomeUnknownTaskRerun::parse(&encoded_task).expect("decode task rerun");
        assert_eq!(
            decoded_task
                .request
                .once
                .as_ref()
                .and_then(|o| o.keep_micros),
            Some(1_500_000)
        );

        let wf_rerun = LostWorkflowRerun {
            request: WorkflowRerunRequest {
                command_id: Uuid::from_u128(4),
                source: WorkflowRunLocation {
                    workflow_run_id: Uuid::from_u128(5),
                    retention_class_id: 2,
                },
                operator_reason: "retry".to_owned(),
                key: RerunKey::Keyed(once),
                trace: None,
            },
            definition: crate::broker::outbox::WorkflowDefinition {
                workflow_name: "wf.rerun".to_owned(),
                version: 1,
                form: crate::broker::registries::WorkflowForm::Graph,
            },
        };
        let encoded_wf = wf_rerun.to_text().expect("encode workflow rerun");
        let decoded_wf = LostWorkflowRerun::parse(&encoded_wf).expect("decode workflow rerun");
        assert_eq!(
            decoded_wf.request.key,
            RerunKey::Keyed(SendOnce::from_micros("subsec-key", 1_500_000).unwrap())
        );
    }
    #[test]
    fn a_lost_task_rerun_text_keeps_the_key_field_of_an_input_field_limit() {
        let limit = crate::core::history::enqueue::DeclaredRunLimitBinding::input_field(
            "per_tenant",
            "tenant",
            br#""acme""#,
        );
        let request = TaskRerunRequest {
            command_id: Some(Uuid::from_u128(1)),
            new_task_run_id: Some(Uuid::from_u128(2)),
            source_task_run_id: Uuid::from_u128(3),
            source_retention_class_id: Some(1),
            source_codec_root_override: None,
            retention_class_id: 1,
            operator_reason: "retry".to_owned(),
            input_override: None,
            queue_override: None,
            priority: None,
            max_attempts: None,
            due: TaskSendDue::Immediate,
            deadline: None,
            once: None,
            declared_run_limit: Some(limit.clone()),
            trace: None,
            sent_at: None,
        };
        let form = OutcomeUnknownTaskRerun {
            request,
            task_name: "billing_task".to_owned(),
        };
        let text = form.to_text().expect("encode");
        let parsed = OutcomeUnknownTaskRerun::parse(&text).expect("decode");
        assert_eq!(parsed, form);
        assert_eq!(parsed.request.declared_run_limit, Some(limit));
        assert_eq!(
            parsed
                .request
                .declared_run_limit
                .and_then(|limit| match limit.keying {
                    crate::core::history::enqueue::RunLimitKeying::InputField { key_field } => {
                        Some(key_field)
                    }
                    crate::core::history::enqueue::RunLimitKeying::WholeLimit
                    | crate::core::history::enqueue::RunLimitKeying::CreatingRun => None,
                }),
            Some("tenant".to_owned())
        );
    }
}
