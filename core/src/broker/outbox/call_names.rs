//! The names form of a separate app database outbox row (payload version 4):
//! names, the encoded input and the pre-assigned run id. The relay resolves the
//! names on the Perennial database when it applies the row.
//!
//! Same-database held rows keep the prepared form (`COMMAND_PAYLOAD_VERSION`,
//! version 2). The relay tells the two forms apart by the first byte alone.
//!
//! The payload version changes when the layout changes. Pre-1.0 app outboxes
//! have no migration: drain the outbox rows before you upgrade the workers and
//! producers that write and relay them. A reader of this build refuses another
//! version with [`OutboxError::UnsupportedPayloadVersion`]; the relay leaves a
//! row of a newer version queued for a newer worker.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::caller_transaction::runner::CallerRun;
use crate::broker::outbox::held_signal_calls::{read_values, write_values, HeldSignalValues};
use crate::broker::outbox::{
    write_outbox_row_in_caller, AppOutbox, CallerCommandKind, DeferredCallRecord, DeferredRunEntry,
    DeferredVerb, HeldWrite, HeldWriteError, OutboxError, RunDefinition,
    CALLER_COMMAND_PAYLOAD_MAXIMUM,
};
use crate::broker::repeat::{
    read_deadline, read_due, read_trace, write_deadline, write_due, write_len_prefixed, write_trace,
};
use crate::history::enqueue::{
    DeclaredRunLimitBinding, RunLimitKeying, TaskSendDeadline, TaskSendDue, TaskSendTrace,
};
use crate::history::rerun::CallerTransaction;
use crate::workflow_engine::start::{WorkflowStartDeadline, WorkflowStartDue, WorkflowStartTrace};
use perennial_core_db::db::WorkDeadline;
use perennial_core_model::core::declarations::{RetentionKind, WorkflowForm};
use perennial_core_model::core::defaults::BATCH_ITEM_MAXIMUM;
use perennial_core_model::core::id_texts::{BinaryReader, TextFormKind};
use perennial_core_model::core::keys::PreparedOnceKey;

/// The first byte of a names-form outbox payload. The relay reads the first
/// byte to choose the decoder, so it differs from the prepared form's
/// `COMMAND_PAYLOAD_VERSION`.
pub(crate) const OUTBOX_PAYLOAD_VERSION: u8 = 4;
const _: () = assert!(
    OUTBOX_PAYLOAD_VERSION != super::COMMAND_PAYLOAD_VERSION,
    "the names form and the prepared form of a held call need different first bytes",
);

/// The retention of an outbox item: the call's retention name, resolved to its
/// class id at the relay, or `NotSet` when the call named none (the relay then
/// takes the target's registered retention class).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OutboxRetention {
    Days(i16),
    Forever,
    NotSet,
}

impl OutboxRetention {
    /// The retention class kind of an explicit retention, or `None` when the
    /// call named none.
    pub(crate) fn kind(self) -> Option<RetentionKind> {
        match self {
            Self::Days(days) => Some(RetentionKind::Period { days }),
            Self::Forever => Some(RetentionKind::Forever),
            Self::NotSet => None,
        }
    }
}

/// The stored idempotency key of an outbox item. `key_digest` is present when
/// the name that the digest covers is known at the call (send, start); a rerun
/// stores no digest and the relay makes it from the source name and the plain
/// key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OutboxOnce {
    pub(crate) key_digest: Option<Uuid>,
    pub(crate) encoded_text: Vec<u8>,
    pub(crate) keep_micros: Option<i64>,
}

/// One task item of an outbox send or send batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OutboxTaskItem {
    pub(crate) task_run_id: Uuid,
    pub(crate) task_name: String,
    pub(crate) queue_override: Option<String>,
    pub(crate) priority: Option<i16>,
    pub(crate) retention: OutboxRetention,
    pub(crate) encoded_input: Vec<u8>,
    pub(crate) sent_at: DateTime<Utc>,
    pub(crate) due: TaskSendDue,
    pub(crate) deadline: Option<TaskSendDeadline>,
    pub(crate) once: Option<OutboxOnce>,
    pub(crate) declared_run_limit: Option<DeclaredRunLimitBinding>,
    pub(crate) trace: Option<TaskSendTrace>,
}

/// One workflow item of an outbox start or start batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OutboxStartItem {
    pub(crate) workflow_run_id: Uuid,
    pub(crate) workflow_name: String,
    pub(crate) version: i16,
    pub(crate) priority_override: Option<i16>,
    pub(crate) retention: OutboxRetention,
    pub(crate) encoded_input: Vec<u8>,
    pub(crate) started_at: DateTime<Utc>,
    pub(crate) due: WorkflowStartDue,
    pub(crate) deadline: WorkflowStartDeadline,
    pub(crate) once: Option<OutboxOnce>,
    pub(crate) declared_run_limit: Option<DeclaredRunLimitBinding>,
    pub(crate) trace: Option<WorkflowStartTrace>,
}

/// The names form of a task rerun row (kind 4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OutboxTaskRerun {
    pub(crate) new_task_run_id: Uuid,
    pub(crate) source_task_run_id: Uuid,
    pub(crate) operator_reason: String,
    pub(crate) key: Option<OutboxOnce>,
    pub(crate) trace: Option<TaskSendTrace>,
    /// `None` for an id-only run ref; the relay locates the source run by id.
    pub(crate) source_task_name: Option<String>,
}

/// The names form of a workflow rerun row (kind 8).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OutboxWorkflowRerun {
    pub(crate) new_workflow_run_id: Uuid,
    pub(crate) source_workflow_run_id: Uuid,
    pub(crate) operator_reason: String,
    pub(crate) key: Option<OutboxOnce>,
    pub(crate) trace: Option<WorkflowStartTrace>,
    /// `None` for an id-only run ref; the relay locates the source run by id.
    pub(crate) target: Option<(String, i16)>,
    pub(crate) form: WorkflowForm,
}

/// The names form of a signal-or-start row (kind 5): the start item and the
/// encoded signal values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OutboxSignalOrStart {
    pub(crate) start: OutboxStartItem,
    pub(crate) values: HeldSignalValues,
}

/// The outbox row that a caller-transaction call writes on the app database.
#[derive(Debug, Clone)]
pub(crate) struct OutboxRow {
    pub(crate) outbox: AppOutbox,
    pub(crate) command_id: Uuid,
    pub(crate) verb: DeferredVerb,
    pub(crate) payload: Vec<u8>,
    pub(crate) definition: RunDefinition,
    pub(crate) run_entries: Vec<DeferredRunEntry>,
}

impl OutboxRow {
    /// Writes the row on the caller's open transaction through `run`. Never
    /// commits and never rolls back.
    pub(crate) async fn write<T: CallerTransaction>(
        self,
        run: &mut CallerRun<'_, T>,
    ) -> Result<DeferredCallRecord, HeldWriteError> {
        let held = HeldWrite {
            command_id: self.command_id,
            verb: self.verb,
            payload: &self.payload,
            definition: self.definition,
        };
        write_outbox_row_in_caller(run, &self.outbox, &held, self.run_entries).await
    }
}

/// The entry of a run that a call pre-assigned without its class.
pub(crate) fn unclassed_entry(run_id: Uuid) -> Vec<DeferredRunEntry> {
    vec![DeferredRunEntry::NotYetFound { call_id: run_id }]
}

/// The entries of the pre-assigned runs, in call order.
pub(crate) fn unclassed_entries(run_ids: &[Uuid]) -> Vec<DeferredRunEntry> {
    run_ids
        .iter()
        .map(|id| DeferredRunEntry::NotYetFound { call_id: *id })
        .collect()
}

// ---------------------------------------------------------------------------
// The codec
// ---------------------------------------------------------------------------

fn malformed(reason: &'static str) -> OutboxError {
    OutboxError::MalformedPayload { reason }
}

fn over(bytes: usize) -> OutboxError {
    OutboxError::PayloadOverMaximum {
        actual_bytes: bytes,
        limit_bytes: CALLER_COMMAND_PAYLOAD_MAXIMUM,
    }
}

fn header(kind: CallerCommandKind) -> [u8; 2] {
    let [_, kind_byte] = kind.to_db_code().to_be_bytes();
    [OUTBOX_PAYLOAD_VERSION, kind_byte]
}

fn finish_payload(buf: Vec<u8>) -> Result<Vec<u8>, OutboxError> {
    if buf.is_empty() || buf.len() > CALLER_COMMAND_PAYLOAD_MAXIMUM {
        return Err(over(buf.len()));
    }
    Ok(buf)
}

fn write_text(buf: &mut Vec<u8>, text: &str) -> Result<(), OutboxError> {
    write_len_prefixed(buf, text.as_bytes()).map_err(|_| over(text.len()))
}

fn write_opt_text(buf: &mut Vec<u8>, text: Option<&str>) -> Result<(), OutboxError> {
    match text {
        None => {
            buf.push(0);
            Ok(())
        }
        Some(text) => {
            buf.push(1);
            write_text(buf, text)
        }
    }
}

fn read_opt_text(reader: &mut BinaryReader<'_>) -> Result<Option<String>, OutboxError> {
    match reader
        .read_u8()
        .map_err(|_| malformed("bad optional text tag"))?
    {
        0 => Ok(None),
        1 => reader
            .read_string()
            .map(Some)
            .map_err(|_| malformed("bad optional text")),
        _ => Err(malformed("bad optional text tag")),
    }
}

fn write_opt_i16(buf: &mut Vec<u8>, value: Option<i16>) {
    match value {
        None => buf.push(0),
        Some(value) => {
            buf.push(1);
            buf.extend_from_slice(&value.to_be_bytes());
        }
    }
}

fn read_opt_i16(reader: &mut BinaryReader<'_>) -> Result<Option<i16>, OutboxError> {
    match reader
        .read_u8()
        .map_err(|_| malformed("bad optional i16 tag"))?
    {
        0 => Ok(None),
        1 => reader
            .read_i16()
            .map(Some)
            .map_err(|_| malformed("bad optional i16")),
        _ => Err(malformed("bad optional i16 tag")),
    }
}

fn write_retention(buf: &mut Vec<u8>, retention: OutboxRetention) {
    match retention {
        OutboxRetention::Days(days) => {
            buf.push(1);
            buf.extend_from_slice(&days.to_be_bytes());
        }
        OutboxRetention::Forever => buf.push(2),
        OutboxRetention::NotSet => buf.push(3),
    }
}

fn read_retention(reader: &mut BinaryReader<'_>) -> Result<OutboxRetention, OutboxError> {
    match reader
        .read_u8()
        .map_err(|_| malformed("bad retention tag"))?
    {
        1 => reader
            .read_i16()
            .map(OutboxRetention::Days)
            .map_err(|_| malformed("bad retention days")),
        2 => Ok(OutboxRetention::Forever),
        3 => Ok(OutboxRetention::NotSet),
        _ => Err(malformed("bad retention tag")),
    }
}

fn write_once(buf: &mut Vec<u8>, once: &OutboxOnce) -> Result<(), OutboxError> {
    match once.key_digest {
        None => buf.push(0),
        Some(digest) => {
            buf.push(1);
            buf.extend_from_slice(digest.as_bytes());
        }
    }
    write_len_prefixed(buf, &once.encoded_text).map_err(|_| over(once.encoded_text.len()))?;
    match once.keep_micros {
        None => buf.push(0),
        Some(micros) => {
            buf.push(1);
            buf.extend_from_slice(&micros.to_be_bytes());
        }
    }
    Ok(())
}

fn read_once(reader: &mut BinaryReader<'_>) -> Result<OutboxOnce, OutboxError> {
    let key_digest = match reader.read_u8().map_err(|_| malformed("bad digest tag"))? {
        0 => None,
        1 => Some(
            reader
                .read_uuid()
                .map_err(|_| malformed("truncated key digest"))?,
        ),
        _ => return Err(malformed("bad digest tag")),
    };
    let encoded_text = reader
        .read_bytes()
        .map_err(|_| malformed("truncated stored key text"))?;
    let keep_micros = match reader.read_u8().map_err(|_| malformed("bad keep tag"))? {
        0 => None,
        1 => Some(
            reader
                .read_i64()
                .map_err(|_| malformed("truncated keep window"))?,
        ),
        _ => return Err(malformed("bad keep tag")),
    };
    Ok(OutboxOnce {
        key_digest,
        encoded_text,
        keep_micros,
    })
}

fn write_opt_once(buf: &mut Vec<u8>, once: Option<&OutboxOnce>) -> Result<(), OutboxError> {
    match once {
        None => {
            buf.push(0);
            Ok(())
        }
        Some(once) => {
            buf.push(1);
            write_once(buf, once)
        }
    }
}

fn read_opt_once(reader: &mut BinaryReader<'_>) -> Result<Option<OutboxOnce>, OutboxError> {
    match reader.read_u8().map_err(|_| malformed("bad once tag"))? {
        0 => Ok(None),
        1 => read_once(reader).map(Some),
        _ => Err(malformed("bad once tag")),
    }
}

fn write_opt_limit(
    buf: &mut Vec<u8>,
    limit: Option<&DeclaredRunLimitBinding>,
) -> Result<(), OutboxError> {
    match limit {
        None => {
            buf.push(0);
            Ok(())
        }
        Some(limit) => {
            buf.push(1);
            write_len_prefixed(buf, limit.limit_name.as_bytes())
                .map_err(|_| over(limit.limit_name.len()))?;
            buf.extend_from_slice(&limit.keying.scope().as_i16().to_be_bytes());
            match &limit.keying {
                RunLimitKeying::InputField { key_field } => {
                    write_len_prefixed(buf, key_field.as_bytes())
                        .map_err(|_| over(key_field.len()))?;
                }
                RunLimitKeying::WholeLimit | RunLimitKeying::CreatingRun => {}
            }
            buf.extend_from_slice(limit.limit_key_digest.as_bytes());
            Ok(())
        }
    }
}

fn read_opt_limit(
    reader: &mut BinaryReader<'_>,
) -> Result<Option<DeclaredRunLimitBinding>, OutboxError> {
    match reader.read_u8().map_err(|_| malformed("bad limit tag"))? {
        0 => Ok(None),
        1 => {
            let name = reader
                .read_string()
                .map_err(|_| malformed("bad limit name"))?;
            let scope = reader
                .read_i16()
                .map_err(|_| malformed("bad limit scope"))?;
            let keying =
                match perennial_core_model::core::declarations::RunLimitScope::from_i16(scope)
                    .map_err(|_| malformed("bad limit scope"))?
                {
                    perennial_core_model::core::declarations::RunLimitScope::WholeLimit => {
                        RunLimitKeying::WholeLimit
                    }
                    perennial_core_model::core::declarations::RunLimitScope::InputField => {
                        RunLimitKeying::InputField {
                            key_field: reader
                                .read_string()
                                .map_err(|_| malformed("bad limit key field"))?,
                        }
                    }
                    perennial_core_model::core::declarations::RunLimitScope::CreatingRun => {
                        RunLimitKeying::CreatingRun
                    }
                };
            let digest = reader
                .read_uuid()
                .map_err(|_| malformed("bad limit digest"))?;
            Ok(Some(DeclaredRunLimitBinding {
                limit_name: name,
                keying,
                limit_key_digest: digest,
            }))
        }
        _ => Err(malformed("bad limit tag")),
    }
}

fn write_task_item(buf: &mut Vec<u8>, item: &OutboxTaskItem) -> Result<(), OutboxError> {
    buf.extend_from_slice(item.task_run_id.as_bytes());
    write_text(buf, &item.task_name)?;
    write_opt_text(buf, item.queue_override.as_deref())?;
    write_opt_i16(buf, item.priority);
    write_retention(buf, item.retention);
    write_len_prefixed(buf, &item.encoded_input).map_err(|_| over(item.encoded_input.len()))?;
    buf.extend_from_slice(&item.sent_at.timestamp_micros().to_be_bytes());
    write_due(buf, item.due);
    write_deadline(buf, item.deadline);
    write_opt_once(buf, item.once.as_ref())?;
    write_opt_limit(buf, item.declared_run_limit.as_ref())?;
    write_trace(buf, item.trace.as_ref()).map_err(|_| malformed("bad task trace"))?;
    Ok(())
}

fn read_task_item(reader: &mut BinaryReader<'_>) -> Result<OutboxTaskItem, OutboxError> {
    let bad = |_| malformed("bad task item");
    let task_run_id = reader.read_uuid().map_err(bad)?;
    let task_name = reader.read_string().map_err(bad)?;
    let queue_override = read_opt_text(reader)?;
    let priority = read_opt_i16(reader)?;
    let retention = read_retention(reader)?;
    let encoded_input = reader.read_bytes().map_err(bad)?;
    let sent_at = reader.read_timestamp().map_err(bad)?;
    let due = read_due(reader).map_err(bad)?;
    let deadline = read_deadline(reader).map_err(bad)?;
    let once = read_opt_once(reader)?;
    let declared_run_limit = read_opt_limit(reader)?;
    let trace = read_trace(reader).map_err(bad)?;
    Ok(OutboxTaskItem {
        task_run_id,
        task_name,
        queue_override,
        priority,
        retention,
        encoded_input,
        sent_at,
        due,
        deadline,
        once,
        declared_run_limit,
        trace,
    })
}

fn write_start_item(buf: &mut Vec<u8>, item: &OutboxStartItem) -> Result<(), OutboxError> {
    buf.extend_from_slice(item.workflow_run_id.as_bytes());
    write_text(buf, &item.workflow_name)?;
    buf.extend_from_slice(&item.version.to_be_bytes());
    write_opt_i16(buf, item.priority_override);
    write_retention(buf, item.retention);
    write_len_prefixed(buf, &item.encoded_input).map_err(|_| over(item.encoded_input.len()))?;
    buf.extend_from_slice(&item.started_at.timestamp_micros().to_be_bytes());
    write_workflow_due(buf, item.due);
    write_workflow_deadline(buf, item.deadline);
    write_opt_once(buf, item.once.as_ref())?;
    write_opt_limit(buf, item.declared_run_limit.as_ref())?;
    match &item.trace {
        None => buf.push(0),
        Some(trace) => {
            buf.push(1);
            buf.extend_from_slice(trace.trace_id.as_bytes());
            write_text(buf, &trace.trace_carrier)?;
        }
    }
    Ok(())
}

fn read_start_item(reader: &mut BinaryReader<'_>) -> Result<OutboxStartItem, OutboxError> {
    let bad = |_| malformed("bad start item");
    let workflow_run_id = reader.read_uuid().map_err(bad)?;
    let workflow_name = reader.read_string().map_err(bad)?;
    let version = reader.read_i16().map_err(bad)?;
    let priority_override = read_opt_i16(reader)?;
    let retention = read_retention(reader)?;
    let encoded_input = reader.read_bytes().map_err(bad)?;
    let started_at = reader.read_timestamp().map_err(bad)?;
    let due = read_workflow_due(reader)?;
    let deadline = read_workflow_deadline(reader)?;
    let once = read_opt_once(reader)?;
    let declared_run_limit = read_opt_limit(reader)?;
    let trace = match reader.read_u8().map_err(bad)? {
        0 => None,
        1 => {
            let trace_id = reader.read_uuid().map_err(bad)?;
            let trace_carrier = reader.read_string().map_err(bad)?;
            Some(WorkflowStartTrace {
                trace_id,
                trace_carrier,
            })
        }
        _ => return Err(malformed("bad start trace tag")),
    };
    Ok(OutboxStartItem {
        workflow_run_id,
        workflow_name,
        version,
        priority_override,
        retention,
        encoded_input,
        started_at,
        due,
        deadline,
        once,
        declared_run_limit,
        trace,
    })
}

fn write_workflow_due(buf: &mut Vec<u8>, due: WorkflowStartDue) {
    match due {
        WorkflowStartDue::Immediate => buf.push(0),
        WorkflowStartDue::At(at) => {
            buf.push(1);
            buf.extend_from_slice(&at.timestamp_micros().to_be_bytes());
        }
        WorkflowStartDue::AfterDelay(delay) => {
            buf.push(2);
            buf.extend_from_slice(&delay.as_secs().to_be_bytes());
            buf.extend_from_slice(&delay.subsec_nanos().to_be_bytes());
        }
    }
}

fn read_workflow_due(reader: &mut BinaryReader<'_>) -> Result<WorkflowStartDue, OutboxError> {
    let bad = |_| malformed("bad workflow due");
    match reader.read_u8().map_err(bad)? {
        0 => Ok(WorkflowStartDue::Immediate),
        1 => reader
            .read_timestamp()
            .map(WorkflowStartDue::At)
            .map_err(bad),
        2 => reader
            .read_duration()
            .map(WorkflowStartDue::AfterDelay)
            .map_err(bad),
        _ => Err(malformed("bad workflow due tag")),
    }
}

fn write_workflow_deadline(buf: &mut Vec<u8>, deadline: WorkflowStartDeadline) {
    match deadline {
        WorkflowStartDeadline::OfVersion => buf.push(0),
        WorkflowStartDeadline::At(at) => {
            buf.push(1);
            buf.extend_from_slice(&at.timestamp_micros().to_be_bytes());
        }
        WorkflowStartDeadline::AfterDue(delay) => {
            buf.push(2);
            buf.extend_from_slice(&delay.as_secs().to_be_bytes());
            buf.extend_from_slice(&delay.subsec_nanos().to_be_bytes());
        }
        WorkflowStartDeadline::NoDeadline => buf.push(3),
    }
}

fn read_workflow_deadline(
    reader: &mut BinaryReader<'_>,
) -> Result<WorkflowStartDeadline, OutboxError> {
    let bad = |_| malformed("bad workflow deadline");
    match reader.read_u8().map_err(bad)? {
        0 => Ok(WorkflowStartDeadline::OfVersion),
        1 => reader
            .read_timestamp()
            .map(WorkflowStartDeadline::At)
            .map_err(bad),
        2 => reader
            .read_duration()
            .map(WorkflowStartDeadline::AfterDue)
            .map_err(bad),
        3 => Ok(WorkflowStartDeadline::NoDeadline),
        _ => Err(malformed("bad workflow deadline tag")),
    }
}

fn buf_with_header(kind: CallerCommandKind, extra_capacity: usize) -> Vec<u8> {
    let cap = extra_capacity
        .saturating_add(2)
        .min(CALLER_COMMAND_PAYLOAD_MAXIMUM + 1);
    let mut buf = Vec::with_capacity(cap);
    buf.extend_from_slice(&header(kind));
    buf
}

fn once_size_hint(once: Option<&OutboxOnce>) -> usize {
    match once {
        None => 1,
        Some(once) => 1 + 17 + 4 + once.encoded_text.len() + 9,
    }
}

fn limit_size_hint(limit: Option<&DeclaredRunLimitBinding>) -> usize {
    match limit {
        None => 1,
        Some(limit) => {
            let key_field_bytes = match &limit.keying {
                RunLimitKeying::InputField { key_field } => 4 + key_field.len(),
                RunLimitKeying::WholeLimit | RunLimitKeying::CreatingRun => 0,
            };
            1 + 4 + limit.limit_name.len() + 2 + key_field_bytes + 16
        }
    }
}

fn task_item_size_hint(item: &OutboxTaskItem) -> usize {
    let queue_bytes = item.queue_override.as_ref().map_or(1, |q| 5 + q.len());
    let trace_bytes = item
        .trace
        .as_ref()
        .map_or(1, |t| 1 + 16 + 4 + t.trace_carrier.len());
    16 + 4
        + item.task_name.len()
        + queue_bytes
        + 3
        + 3
        + 4
        + item.encoded_input.len()
        + 8
        + 17
        + 18
        + once_size_hint(item.once.as_ref())
        + limit_size_hint(item.declared_run_limit.as_ref())
        + trace_bytes
}

fn start_item_size_hint(item: &OutboxStartItem) -> usize {
    let trace_bytes = item
        .trace
        .as_ref()
        .map_or(1, |t| 1 + 16 + 4 + t.trace_carrier.len());
    16 + 4
        + item.workflow_name.len()
        + 2
        + 3
        + 3
        + 4
        + item.encoded_input.len()
        + 8
        + 13
        + 13
        + once_size_hint(item.once.as_ref())
        + limit_size_hint(item.declared_run_limit.as_ref())
        + trace_bytes
}

fn signal_values_size_hint(values: &HeldSignalValues) -> usize {
    let key_bytes = match &values.match_key {
        super::held_signal_calls::HeldMatchKey::NoKey => 1,
        super::held_signal_calls::HeldMatchKey::Key { stored_text } => 5 + stored_text.len(),
    };
    4 + values.signal_name.len() + 16 + 4 + values.stored_payload.len() + key_bytes
}

fn encode_items<T>(
    kind: CallerCommandKind,
    items: &[T],
    size_hint: impl Fn(&T) -> usize,
    write_item: impl Fn(&mut Vec<u8>, &T) -> Result<(), OutboxError>,
) -> Result<Vec<u8>, OutboxError> {
    if items.is_empty() || items.len() > BATCH_ITEM_MAXIMUM {
        return Err(malformed("outbox batch item count out of range"));
    }
    let is_batch = matches!(
        kind,
        CallerCommandKind::TaskSendBatch | CallerCommandKind::WorkflowStartBatch
    );
    let extra: usize = items
        .iter()
        .map(size_hint)
        .fold(if is_batch { 4 } else { 0 }, usize::saturating_add);
    let mut buf = buf_with_header(kind, extra);
    if is_batch {
        let count = u32::try_from(items.len()).map_err(|_| over(items.len()))?;
        buf.extend_from_slice(&count.to_be_bytes());
    }
    for item in items {
        write_item(&mut buf, item)?;
    }
    finish_payload(buf)
}

/// The payload of an outbox task send (kind 3).
pub(crate) fn encode_outbox_task_send(item: &OutboxTaskItem) -> Result<Vec<u8>, OutboxError> {
    encode_items(
        CallerCommandKind::TaskSend,
        &[item],
        |item| task_item_size_hint(item),
        |buf, item| write_task_item(buf, item),
    )
}

/// The payload of an outbox task send batch (kind 7).
pub(crate) fn encode_outbox_task_send_batch(
    items: &[OutboxTaskItem],
) -> Result<Vec<u8>, OutboxError> {
    encode_items(
        CallerCommandKind::TaskSendBatch,
        items,
        task_item_size_hint,
        write_task_item,
    )
}

/// The payload of an outbox workflow start (kind 1).
pub(crate) fn encode_outbox_start(item: &OutboxStartItem) -> Result<Vec<u8>, OutboxError> {
    encode_items(
        CallerCommandKind::WorkflowStart,
        &[item],
        |item| start_item_size_hint(item),
        |buf, item| write_start_item(buf, item),
    )
}

/// The payload of an outbox workflow start batch (kind 6).
pub(crate) fn encode_outbox_start_batch(items: &[OutboxStartItem]) -> Result<Vec<u8>, OutboxError> {
    encode_items(
        CallerCommandKind::WorkflowStartBatch,
        items,
        start_item_size_hint,
        write_start_item,
    )
}

/// The payload of an outbox task rerun (kind 4).
pub(crate) fn encode_outbox_task_rerun(rerun: &OutboxTaskRerun) -> Result<Vec<u8>, OutboxError> {
    let extra = 32
        + 4
        + rerun.operator_reason.len()
        + once_size_hint(rerun.key.as_ref())
        + rerun
            .trace
            .as_ref()
            .map_or(1, |t| 1 + 16 + 4 + t.trace_carrier.len())
        + rerun.source_task_name.as_ref().map_or(1, |n| 5 + n.len());
    let mut buf = buf_with_header(CallerCommandKind::TaskRerun, extra);
    buf.extend_from_slice(rerun.new_task_run_id.as_bytes());
    buf.extend_from_slice(rerun.source_task_run_id.as_bytes());
    write_text(&mut buf, &rerun.operator_reason)?;
    write_opt_once(&mut buf, rerun.key.as_ref())?;
    write_trace(&mut buf, rerun.trace.as_ref()).map_err(|_| malformed("bad task trace"))?;
    match &rerun.source_task_name {
        None => buf.push(0),
        Some(name) => {
            buf.push(1);
            write_text(&mut buf, name)?;
        }
    }
    finish_payload(buf)
}

/// The payload of an outbox workflow rerun (kind 8).
pub(crate) fn encode_outbox_workflow_rerun(
    rerun: &OutboxWorkflowRerun,
) -> Result<Vec<u8>, OutboxError> {
    let extra = 32
        + 4
        + rerun.operator_reason.len()
        + once_size_hint(rerun.key.as_ref())
        + rerun
            .trace
            .as_ref()
            .map_or(1, |t| 1 + 16 + 4 + t.trace_carrier.len())
        + rerun.target.as_ref().map_or(1, |(n, _)| 7 + n.len())
        + 1;
    let mut buf = buf_with_header(CallerCommandKind::WorkflowRerun, extra);
    buf.extend_from_slice(rerun.new_workflow_run_id.as_bytes());
    buf.extend_from_slice(rerun.source_workflow_run_id.as_bytes());
    write_text(&mut buf, &rerun.operator_reason)?;
    write_opt_once(&mut buf, rerun.key.as_ref())?;
    match &rerun.trace {
        None => buf.push(0),
        Some(trace) => {
            buf.push(1);
            buf.extend_from_slice(trace.trace_id.as_bytes());
            write_text(&mut buf, &trace.trace_carrier)?;
        }
    }
    match &rerun.target {
        None => buf.push(0),
        Some((name, version)) => {
            buf.push(1);
            write_text(&mut buf, name)?;
            buf.extend_from_slice(&version.to_be_bytes());
        }
    }
    buf.push(u8::try_from(rerun.form.as_i16()).map_err(|_| malformed("bad workflow form code"))?);
    finish_payload(buf)
}

/// The payload of an outbox signal-or-start (kind 5).
pub(crate) fn encode_outbox_signal_or_start(
    call: &OutboxSignalOrStart,
) -> Result<Vec<u8>, OutboxError> {
    let extra =
        start_item_size_hint(&call.start).saturating_add(signal_values_size_hint(&call.values));
    let mut buf = buf_with_header(CallerCommandKind::SignalOrStart, extra);
    write_start_item(&mut buf, &call.start)?;
    write_values(&mut buf, &call.values).map_err(|error| OutboxError::PayloadOverMaximum {
        actual_bytes: error.actual_bytes,
        limit_bytes: error.limit_bytes,
    })?;
    finish_payload(buf)
}

fn body_of<'a>(kind: CallerCommandKind, bytes: &'a [u8]) -> Result<BinaryReader<'a>, OutboxError> {
    let Some(&version) = bytes.first() else {
        return Err(malformed("truncated outbox payload version"));
    };
    if version != OUTBOX_PAYLOAD_VERSION {
        return Err(OutboxError::UnsupportedPayloadVersion { found: version });
    }
    let body = bytes
        .strip_prefix(header(kind).as_slice())
        .ok_or_else(|| malformed("outbox payload header does not match its kind"))?;
    Ok(BinaryReader::new(body, TextFormKind::OutcomeUnknown))
}

fn finish(reader: BinaryReader<'_>) -> Result<(), OutboxError> {
    reader
        .finish()
        .map_err(|_| malformed("trailing bytes in outbox payload"))
}

fn read_items<T>(
    kind: CallerCommandKind,
    bytes: &[u8],
    read_item: impl Fn(&mut BinaryReader<'_>) -> Result<T, OutboxError>,
) -> Result<Vec<T>, OutboxError> {
    let mut reader = body_of(kind, bytes)?;
    let count = match kind {
        CallerCommandKind::TaskSend
        | CallerCommandKind::WorkflowStart
        | CallerCommandKind::Signal
        | CallerCommandKind::TaskRerun
        | CallerCommandKind::SignalOrStart
        | CallerCommandKind::WorkflowRerun => 1,
        CallerCommandKind::TaskSendBatch | CallerCommandKind::WorkflowStartBatch => {
            let count = usize::try_from(
                reader
                    .read_u32()
                    .map_err(|_| malformed("truncated batch count"))?,
            )
            .map_err(|_| malformed("batch count overflow"))?;
            if count == 0 || count > BATCH_ITEM_MAXIMUM {
                return Err(malformed("batch count out of range"));
            }
            count
        }
    };
    let mut items = Vec::with_capacity(count);
    for _ in 0..count {
        items.push(read_item(&mut reader)?);
    }
    finish(reader)?;
    Ok(items)
}

/// Decodes an outbox task send (kind 3).
pub(crate) fn decode_outbox_task_send(bytes: &[u8]) -> Result<OutboxTaskItem, OutboxError> {
    read_items(CallerCommandKind::TaskSend, bytes, read_task_item)?
        .into_iter()
        .next()
        .ok_or_else(|| malformed("missing task item"))
}

/// Decodes an outbox task send batch (kind 7).
pub(crate) fn decode_outbox_task_send_batch(
    bytes: &[u8],
) -> Result<Vec<OutboxTaskItem>, OutboxError> {
    read_items(CallerCommandKind::TaskSendBatch, bytes, read_task_item)
}

/// Decodes an outbox workflow start (kind 1).
pub(crate) fn decode_outbox_start(bytes: &[u8]) -> Result<OutboxStartItem, OutboxError> {
    read_items(CallerCommandKind::WorkflowStart, bytes, read_start_item)?
        .into_iter()
        .next()
        .ok_or_else(|| malformed("missing start item"))
}

/// Decodes an outbox workflow start batch (kind 6).
pub(crate) fn decode_outbox_start_batch(bytes: &[u8]) -> Result<Vec<OutboxStartItem>, OutboxError> {
    read_items(
        CallerCommandKind::WorkflowStartBatch,
        bytes,
        read_start_item,
    )
}

/// Decodes an outbox task rerun (kind 4).
pub(crate) fn decode_outbox_task_rerun(bytes: &[u8]) -> Result<OutboxTaskRerun, OutboxError> {
    let mut reader = body_of(CallerCommandKind::TaskRerun, bytes)?;
    let bad = |_| malformed("bad task rerun");
    let new_task_run_id = reader.read_uuid().map_err(bad)?;
    let source_task_run_id = reader.read_uuid().map_err(bad)?;
    let operator_reason = reader.read_string().map_err(bad)?;
    let key = read_opt_once(&mut reader)?;
    let trace = read_trace(&mut reader).map_err(bad)?;
    let source_task_name = match reader.read_u8().map_err(bad)? {
        0 => None,
        1 => Some(reader.read_string().map_err(bad)?),
        _ => return Err(malformed("bad task rerun name tag")),
    };
    finish(reader)?;
    Ok(OutboxTaskRerun {
        new_task_run_id,
        source_task_run_id,
        operator_reason,
        key,
        trace,
        source_task_name,
    })
}

/// Decodes an outbox workflow rerun (kind 8).
pub(crate) fn decode_outbox_workflow_rerun(
    bytes: &[u8],
) -> Result<OutboxWorkflowRerun, OutboxError> {
    let mut reader = body_of(CallerCommandKind::WorkflowRerun, bytes)?;
    let bad = |_| malformed("bad workflow rerun");
    let new_workflow_run_id = reader.read_uuid().map_err(bad)?;
    let source_workflow_run_id = reader.read_uuid().map_err(bad)?;
    let operator_reason = reader.read_string().map_err(bad)?;
    let key = read_opt_once(&mut reader)?;
    let trace = match reader.read_u8().map_err(bad)? {
        0 => None,
        1 => {
            let trace_id = reader.read_uuid().map_err(bad)?;
            let trace_carrier = reader.read_string().map_err(bad)?;
            Some(WorkflowStartTrace {
                trace_id,
                trace_carrier,
            })
        }
        _ => return Err(malformed("bad workflow rerun trace tag")),
    };
    let target = match reader.read_u8().map_err(bad)? {
        0 => None,
        1 => {
            let workflow_name = reader.read_string().map_err(bad)?;
            let version = reader.read_i16().map_err(bad)?;
            Some((workflow_name, version))
        }
        _ => return Err(malformed("bad workflow rerun target tag")),
    };
    let form_code = reader.read_u8().map_err(bad)?;
    let form = WorkflowForm::from_i16(i16::from(form_code))
        .map_err(|_| malformed("bad workflow rerun form"))?;
    finish(reader)?;
    Ok(OutboxWorkflowRerun {
        new_workflow_run_id,
        source_workflow_run_id,
        operator_reason,
        key,
        trace,
        target,
        form,
    })
}

/// Decodes an outbox signal-or-start (kind 5).
pub(crate) fn decode_outbox_signal_or_start(
    bytes: &[u8],
) -> Result<OutboxSignalOrStart, OutboxError> {
    let mut reader = body_of(CallerCommandKind::SignalOrStart, bytes)?;
    let start = read_start_item(&mut reader)?;
    let values = read_values(&mut reader)?;
    finish(reader)?;
    Ok(OutboxSignalOrStart { start, values })
}

#[cfg(test)]
mod call_names_alloc_tests {
    use chrono::DateTime;

    use super::*;
    use crate::broker::outbox::held_signal_calls::HeldMatchKey;
    use crate::history::enqueue::TaskSendDue;
    use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;

    #[test]
    fn outbox_encode_64kib_payloads_make_one_buffer_alloc() {
        let now = DateTime::from_timestamp_micros(1_700_000_000_123_456).expect("valid timestamp");
        let task_item = OutboxTaskItem {
            task_run_id: Uuid::from_u128(1),
            task_name: "demo.task".to_owned(),
            queue_override: None,
            priority: None,
            retention: OutboxRetention::Days(7),
            encoded_input: vec![b'a'; 65_536],
            sent_at: now,
            due: TaskSendDue::Immediate,
            deadline: None,
            once: None,
            declared_run_limit: None,
            trace: None,
        };
        let before = alloc_count_of_this_thread();
        let encoded_task = encode_outbox_task_send(&task_item).expect("encode task");
        let task_allocs = alloc_count_of_this_thread() - before;
        assert_eq!(
            task_allocs, 1,
            "64 KiB encode_outbox_task_send must allocate 1 buffer (0 reallocs), got {task_allocs}"
        );
        assert_eq!(decode_outbox_task_send(&encoded_task).unwrap(), task_item);

        let start_item = OutboxStartItem {
            workflow_run_id: Uuid::from_u128(2),
            workflow_name: "demo.wf".to_owned(),
            version: 1,
            priority_override: None,
            retention: OutboxRetention::Days(7),
            encoded_input: vec![b'b'; 65_536],
            started_at: now,
            due: WorkflowStartDue::Immediate,
            deadline: WorkflowStartDeadline::OfVersion,
            once: None,
            declared_run_limit: None,
            trace: None,
        };
        let before = alloc_count_of_this_thread();
        let encoded_start = encode_outbox_start(&start_item).expect("encode start");
        let start_allocs = alloc_count_of_this_thread() - before;
        assert_eq!(
            start_allocs, 1,
            "64 KiB encode_outbox_start must allocate 1 buffer (0 reallocs), got {start_allocs}"
        );
        assert_eq!(decode_outbox_start(&encoded_start).unwrap(), start_item);

        let sos = OutboxSignalOrStart {
            start: start_item,
            values: HeldSignalValues {
                signal_name: "sig.one".to_owned(),
                dedup_digest: Uuid::from_u128(3),
                stored_payload: vec![b'c'; 32_768],
                match_key: HeldMatchKey::NoKey,
            },
        };
        let before = alloc_count_of_this_thread();
        let encoded_sos = encode_outbox_signal_or_start(&sos).expect("encode sos");
        let sos_allocs = alloc_count_of_this_thread() - before;
        assert_eq!(
            sos_allocs, 1,
            "encode_outbox_signal_or_start must allocate 1 buffer (0 reallocs), got {sos_allocs}"
        );
        assert_eq!(decode_outbox_signal_or_start(&encoded_sos).unwrap(), sos);
    }
}
