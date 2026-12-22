//! Opaque stored-bytes dataflow assembly and step error envelopes for 0.9.0
//! graph workflows.
//!
//! Design invariants:
//! - Downstream task and child inputs (`node.value()`, `values_of(...)`,
//!   `node.outcome()`, `outcomes_of(...)`, `join_outcomes_of(...)`) copy
//!   stored result bytes opaquely without decoding or re-encoding user values
//!   through `serde_json::Value` or `ValueCodec`.
//! - Plain (`0x00`) JSON stored values are spliced directly into the assembled
//!   JSON object using raw byte slices so integers outside `i64`/`u64`, float
//!   formatting, and escapes survive bit-for-bit.
//! - Custom-codec (`0x01`) stored values are copied verbatim into a binary
//!   opaque input bag (`0x01 || "HGI1"`) without calling `ValueCodec::decode`
//!   or `ValueCodec::encode`.
//! - Step errors use a compact binary envelope (`"HSTE\x01"`) matching
//!   `horsies_end_task_run_batch` (`0004_task_functions.sql`) so `error_data`
//!   remains raw codec-framed bytes.

use std::collections::{HashMap, HashSet};
use std::fmt;

use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::broker::terminalization::truncate_utf8_to_bytes;
use crate::catalog::{CancelCause, DeadlineCause};
use crate::core::codec::{check_json_text, object_members};
use crate::core::defaults::{END_JOIN_NOT_MET_CAP, ERROR_MESSAGE_MAXIMUM, STORED_VALUE_MAXIMUM};
use crate::core::value_codec::{
    decode_stored_bytes, encode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec,
    ValueCodecError, CODEC_HEADER_CUSTOM, CODEC_HEADER_PLAIN, STORED_WRAPPER_MAXIMUM,
};

/// Binary magic + version header for step error envelopes (`"HSTE\x01"`),
/// matching the byte layout written by `horsies_end_task_run_batch`.
pub const STEP_ERROR_ENVELOPE_MAGIC: &[u8; 5] = b"HSTE\x01";

/// Binary magic header (after the leading `0x01` codec header byte) for opaque
/// custom-codec graph input bags (`"HGI1"`).
pub const OPAQUE_INPUT_BAG_MAGIC: &[u8; 4] = b"HGI1";

/// Binary magic header for `EndJoinNotMet` structured detail inside
/// `StepErrorEnvelope::data_stored` (stored as plain `0x00` JSON).
pub const END_JOIN_NOT_MET_CODE: &str = "END_JOIN_NOT_MET";

/// Outcome sentinel code for a skipped upstream graph node (`NodeSkipped`).
pub const NODE_SKIPPED_CODE: &str = "NODE_SKIPPED";

/// Outcome sentinel code for a cancelled upstream graph step.
pub const STEP_CANCELLED_CODE: &str = "STEP_CANCELLED";

/// Outcome sentinel code for a released child workflow step (`ChildStepReleased`).
pub const CHILD_STEP_RELEASED_CODE: &str = "CHILD_STEP_RELEASED";

/// JSON whitespace bytes per RFC 8259.
const JSON_WHITESPACE: [char; 4] = [' ', '\t', '\n', '\r'];

/// Errors returned while encoding, decoding, or assembling opaque step inputs
/// and error envelopes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArgsMergeError {
    /// Stored byte slice is empty or starts with an unknown codec header byte.
    InvalidCodecHeader { header: Option<u8> },
    /// Plain JSON static input or stored value failed strict JSON validation or
    /// was not a JSON object where named bindings were required.
    InvalidPlainJson { reason: String },
    /// Two bindings target the same field name, or a binding collides with a
    /// static input key.
    DuplicateField { field: String },
    /// A `node.value()` / `values_of(...)` binding referenced a step whose
    /// outcome was not `Succeeded`.
    ValueBindingNotSucceeded { field: String, source_step_seq: i32 },
    /// A binding referenced an upstream step not present in the outcome map.
    MissingOutcome { field: String, source_step_seq: i32 },
    /// Assembled step input exceeded the configured stored-value byte ceiling.
    InputTooLarge { actual: usize, limit: usize },
    /// A stored value did not decode or encode with the app codec for its role.
    Codec(ValueCodecError),
    /// Malformed binary `StepErrorEnvelope` or `GraphOpaqueInputBag`.
    MalformedEnvelope { reason: String },
}

impl fmt::Display for ArgsMergeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidCodecHeader { header } => {
                write!(f, "invalid stored-value codec header: {header:?}")
            }
            Self::InvalidPlainJson { reason } => write!(f, "invalid plain JSON payload: {reason}"),
            Self::DuplicateField { field } => {
                write!(f, "input binding collides on field {field:?}")
            }
            Self::ValueBindingNotSucceeded {
                field,
                source_step_seq,
            } => write!(
                f,
                "value binding {field:?} requires succeeded step {source_step_seq}"
            ),
            Self::MissingOutcome {
                field,
                source_step_seq,
            } => write!(
                f,
                "binding {field:?} missing outcome for upstream step {source_step_seq}"
            ),
            Self::InputTooLarge { actual, limit } => {
                write!(
                    f,
                    "assembled step input size {actual} exceeds limit {limit}"
                )
            }
            Self::Codec(error) => write!(f, "stored value codec: {error}"),
            Self::MalformedEnvelope { reason } => write!(f, "malformed step envelope: {reason}"),
        }
    }
}

impl std::error::Error for ArgsMergeError {}

// ---------------------------------------------------------------------------
// Step error envelope (`"HSTE\x01"`)
// ---------------------------------------------------------------------------

/// Decoded step or workflow error envelope preserving `data_stored` opaquely.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepErrorEnvelope {
    pub code: String,
    pub message: Option<String>,
    /// Raw codec-framed error data bytes (`0x00...` or `0x01...`), never decoded
    /// through `serde_json::Value`.
    pub data_stored: Option<Vec<u8>>,
}

/// Encodes `(code, message, data_stored)` into the binary `"HSTE\x01"` layout
/// shared with `horsies_end_task_run_batch`.
///
/// A message over [`ERROR_MESSAGE_MAXIMUM`] bytes is cut on a character
/// boundary, as the end of a task run cuts it: the readers of a failed step or
/// run take no longer message.
pub fn encode_step_error_envelope(
    code: &str,
    message: Option<&str>,
    data_stored: Option<&[u8]>,
) -> Vec<u8> {
    let code_bytes = code.as_bytes();
    let stored_message = message.map(|text| truncate_utf8_to_bytes(text, ERROR_MESSAGE_MAXIMUM));
    let msg_bytes = stored_message.as_deref().map(str::as_bytes);
    let capacity = STEP_ERROR_ENVELOPE_MAGIC.len()
        + 4
        + code_bytes.len()
        + 1
        + msg_bytes.map_or(0, |b| 4 + b.len())
        + 1
        + data_stored.map_or(0, |b| 4 + b.len());

    let mut out = Vec::with_capacity(capacity);
    out.extend_from_slice(STEP_ERROR_ENVELOPE_MAGIC);
    let code_len = u32::try_from(code_bytes.len()).unwrap_or(u32::MAX);
    out.extend_from_slice(&code_len.to_be_bytes());
    out.extend_from_slice(code_bytes);

    match msg_bytes {
        Some(bytes) => {
            out.push(1);
            let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
            out.extend_from_slice(&len.to_be_bytes());
            out.extend_from_slice(bytes);
        }
        None => out.push(0),
    }

    match data_stored {
        Some(bytes) => {
            out.push(1);
            let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
            out.extend_from_slice(&len.to_be_bytes());
            out.extend_from_slice(bytes);
        }
        None => out.push(0),
    }

    out
}

/// Decodes a binary `"HSTE\x01"` step error envelope without decoding its
/// `data_stored` payload.
pub fn decode_step_error_envelope(bytes: &[u8]) -> Result<StepErrorEnvelope, ArgsMergeError> {
    if bytes.len() < STEP_ERROR_ENVELOPE_MAGIC.len()
        || &bytes[..STEP_ERROR_ENVELOPE_MAGIC.len()] != STEP_ERROR_ENVELOPE_MAGIC
    {
        return Err(ArgsMergeError::MalformedEnvelope {
            reason: "missing HSTE v1 header".to_owned(),
        });
    }
    let mut cursor = ByteCursor::new(&bytes[STEP_ERROR_ENVELOPE_MAGIC.len()..]);
    let code_raw = cursor.read_len_prefixed_bytes("error code")?;
    let code =
        String::from_utf8(code_raw.to_vec()).map_err(|_| ArgsMergeError::MalformedEnvelope {
            reason: "error code is not valid UTF-8".to_owned(),
        })?;

    let message = match cursor.read_u8("has_message")? {
        0 => None,
        1 => {
            let msg_raw = cursor.read_len_prefixed_bytes("error message")?;
            let msg = String::from_utf8(msg_raw.to_vec()).map_err(|_| {
                ArgsMergeError::MalformedEnvelope {
                    reason: "error message is not valid UTF-8".to_owned(),
                }
            })?;
            Some(msg)
        }
        flag => {
            return Err(ArgsMergeError::MalformedEnvelope {
                reason: format!("invalid has_message flag {flag}"),
            });
        }
    };

    let data_stored = match cursor.read_u8("has_data")? {
        0 => None,
        1 => Some(cursor.read_len_prefixed_bytes("error data")?.to_vec()),
        flag => {
            return Err(ArgsMergeError::MalformedEnvelope {
                reason: format!("invalid has_data flag {flag}"),
            });
        }
    };

    if !cursor.is_empty() {
        return Err(ArgsMergeError::MalformedEnvelope {
            reason: format!("trailing {} bytes in HSTE envelope", cursor.remaining()),
        });
    }

    Ok(StepErrorEnvelope {
        code,
        message,
        data_stored,
    })
}

/// Returns `true` if `bytes` carries the binary `StepErrorEnvelope` header.
pub fn is_step_error_envelope(bytes: &[u8]) -> bool {
    bytes.len() >= STEP_ERROR_ENVELOPE_MAGIC.len()
        && &bytes[..STEP_ERROR_ENVELOPE_MAGIC.len()] == STEP_ERROR_ENVELOPE_MAGIC
}

// ---------------------------------------------------------------------------
// EndJoinNotMet structured detail (capped at END_JOIN_NOT_MET_CAP = 100)
// ---------------------------------------------------------------------------

/// Structured diagnostic stored when a graph's `completes_when` end join cannot
/// be satisfied: the end join members that did not complete, with their
/// count. It holds no user text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EndJoinNotMetDetail {
    /// The node ids of the members that did not complete, in the order of
    /// their ends (members that had not ended last, in node order), at most
    /// [`END_JOIN_NOT_MET_CAP`].
    pub not_completed_node_ids: Vec<String>,
    /// How many members did not complete, past the cap too.
    pub total_not_completed: usize,
    pub primary_error_code: Option<String>,
    pub primary_error_message: Option<String>,
}

impl EndJoinNotMetDetail {
    /// Constructs a bounded diagnostic: the list is cut at
    /// [`END_JOIN_NOT_MET_CAP`] (`100`) and the total counts every member.
    pub fn bounded(
        not_completed_node_ids: Vec<String>,
        primary_error_code: Option<String>,
        primary_error_message: Option<String>,
    ) -> Self {
        let total_not_completed = not_completed_node_ids.len();
        let mut capped = not_completed_node_ids;
        capped.truncate(END_JOIN_NOT_MET_CAP);
        Self {
            not_completed_node_ids: capped,
            total_not_completed,
            primary_error_code,
            primary_error_message,
        }
    }
}

/// Encodes an [`EndJoinNotMetDetail`] inside a [`StepErrorEnvelope`] with error
/// code `END_JOIN_NOT_MET`.
pub fn encode_end_join_not_met_envelope(detail: &EndJoinNotMetDetail) -> Vec<u8> {
    let json = serde_json::to_vec(detail).unwrap_or_else(|_| b"{}".to_vec());
    let mut plain_stored = Vec::with_capacity(1 + json.len());
    plain_stored.push(CODEC_HEADER_PLAIN);
    plain_stored.extend_from_slice(&json);

    let msg = match (&detail.primary_error_code, &detail.primary_error_message) {
        (Some(code), Some(msg)) => format!("end join not met ({code}: {msg})"),
        (Some(code), None) => format!("end join not met ({code})"),
        (None, _) => format!(
            "end join not met ({} members did not complete)",
            detail.total_not_completed
        ),
    };

    encode_step_error_envelope(END_JOIN_NOT_MET_CODE, Some(&msg), Some(&plain_stored))
}

/// Decodes an [`EndJoinNotMetDetail`] from a [`StepErrorEnvelope`]'s plain JSON
/// `data_stored` payload.
pub fn decode_end_join_not_met_detail(
    envelope: &StepErrorEnvelope,
) -> Result<Option<EndJoinNotMetDetail>, ArgsMergeError> {
    if envelope.code != END_JOIN_NOT_MET_CODE {
        return Ok(None);
    }
    let Some(data) = envelope.data_stored.as_deref() else {
        return Ok(None);
    };
    if data.first().copied() != Some(CODEC_HEADER_PLAIN) {
        return Err(ArgsMergeError::InvalidCodecHeader {
            header: data.first().copied(),
        });
    }
    let detail: EndJoinNotMetDetail =
        serde_json::from_slice(&data[1..]).map_err(|err| ArgsMergeError::MalformedEnvelope {
            reason: format!("invalid EndJoinNotMet detail JSON: {err}"),
        })?;
    Ok(Some(detail))
}

// ---------------------------------------------------------------------------
// Input bindings & upstream outcomes
// ---------------------------------------------------------------------------

/// One dataflow binding attached to a graph task or child workflow node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeInputBinding {
    /// `node.value()`: copies a single succeeded upstream node's stored value.
    NodeValue { field: String, source_step_seq: i32 },
    /// `values_of([...])`: ordered list of succeeded upstream node values.
    ValuesOf {
        field: String,
        source_step_seqs: Vec<i32>,
    },
    /// `node.outcome()`: typed outcome (`ok`, `err`, `skipped`, `cancelled`,
    /// `released`, `not_ended`) of one upstream dependency.
    NodeOutcome { field: String, source_step_seq: i32 },
    /// `outcomes_of([...])`: ordered list of typed outcomes.
    OutcomesOf {
        field: String,
        source_step_seqs: Vec<i32>,
    },
    /// `join_outcomes_of([...])`: ordered list of typed outcomes for members of
    /// a join (tolerates members that have not ended yet at `input_rank_bound`).
    JoinOutcomesOf {
        field: String,
        source_step_seqs: Vec<i32>,
    },
}

impl NodeInputBinding {
    /// Target input field name injected by this binding.
    pub fn field(&self) -> &str {
        match self {
            Self::NodeValue { field, .. }
            | Self::ValuesOf { field, .. }
            | Self::NodeOutcome { field, .. }
            | Self::OutcomesOf { field, .. }
            | Self::JoinOutcomesOf { field, .. } => field,
        }
    }

    /// Upstream step sequences referenced by this binding, in order.
    pub fn source_step_seqs(&self) -> Vec<i32> {
        match self {
            Self::NodeValue {
                source_step_seq, ..
            }
            | Self::NodeOutcome {
                source_step_seq, ..
            } => vec![*source_step_seq],
            Self::ValuesOf {
                source_step_seqs, ..
            }
            | Self::OutcomesOf {
                source_step_seqs, ..
            }
            | Self::JoinOutcomesOf {
                source_step_seqs, ..
            } => source_step_seqs.clone(),
        }
    }

    /// Whether this binding requires every referenced source to have succeeded.
    pub const fn requires_succeeded(&self) -> bool {
        match self {
            Self::NodeValue { .. } | Self::ValuesOf { .. } => true,
            Self::NodeOutcome { .. } | Self::OutcomesOf { .. } | Self::JoinOutcomesOf { .. } => {
                false
            }
        }
    }
}

/// The source step of a whole-value binding: one `node.value()` binding with
/// the empty field and no static input. `None` for every other input shape.
pub fn whole_value_source(
    static_input: Option<&[u8]>,
    bindings: &[NodeInputBinding],
) -> Option<i32> {
    if static_input.is_some() {
        return None;
    }
    match bindings {
        [NodeInputBinding::NodeValue {
            field,
            source_step_seq,
        }] if field.is_empty() => Some(*source_step_seq),
        _ => None,
    }
}

/// Upstream step state and raw stored bytes seen by downstream input assembly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UpstreamStepOutcome {
    /// Upstream step succeeded; `stored_value` carries the 1-byte codec header.
    Succeeded { stored_value: Vec<u8> },
    /// Upstream step failed; `error_envelope` carries the `"HSTE\x01"` bytes.
    Failed {
        error_envelope: Vec<u8>,
        ended_at: Option<DateTime<Utc>>,
        cancel_cause: Option<CancelCause>,
        deadline_cause: Option<DeadlineCause>,
    },
    /// Upstream step was skipped (`NodeSkipped`).
    Skipped { node_id: String, step_seq: i32 },
    /// Upstream step was cancelled (`STEP_CANCELLED`).
    Cancelled {
        node_id: String,
        step_seq: i32,
        ended_at: Option<DateTime<Utc>>,
        cancel_cause: Option<CancelCause>,
        deadline_cause: Option<DeadlineCause>,
    },
    /// Upstream child workflow step was released (`ChildStepReleased`): the
    /// parent ended and the child run keeps running.
    Released {
        node_id: String,
        step_seq: i32,
        child_run: Uuid,
        released_at: DateTime<Utc>,
    },
    /// Upstream join member has not ended yet at `input_rank_bound`.
    NotEnded { node_id: String, step_seq: i32 },
}

/// Frames a plain UTF-8 JSON text with [`CODEC_HEADER_PLAIN`] (`0x00`).
pub fn encode_plain_json_bytes(json_text: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + json_text.len());
    out.push(CODEC_HEADER_PLAIN);
    out.extend_from_slice(json_text.as_bytes());
    out
}

/// Encodes plain JSON `null` (`0x00 || "null"`).
pub fn encode_plain_null_bytes() -> Vec<u8> {
    encode_plain_json_bytes("null")
}

/// Encodes an empty plain JSON object (`0x00 || "{}"`).
pub fn encode_plain_empty_object_bytes() -> Vec<u8> {
    encode_plain_json_bytes("{}")
}

// ---------------------------------------------------------------------------
// Opaque custom-codec input bag (`0x01 || "HGI1"`)
// ---------------------------------------------------------------------------

/// Binding kind discriminator in [`GraphOpaqueInputBag`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum OpaqueBindingKind {
    NodeValue = 1,
    ValuesOf = 2,
    NodeOutcome = 3,
    OutcomesOf = 4,
    JoinOutcomesOf = 5,
}

impl OpaqueBindingKind {
    #[cfg(test)]
    fn from_u8(v: u8) -> Result<Self, ArgsMergeError> {
        match v {
            1 => Ok(Self::NodeValue),
            2 => Ok(Self::ValuesOf),
            3 => Ok(Self::NodeOutcome),
            4 => Ok(Self::OutcomesOf),
            5 => Ok(Self::JoinOutcomesOf),
            other => Err(ArgsMergeError::MalformedEnvelope {
                reason: format!("unknown opaque binding kind {other}"),
            }),
        }
    }
}

/// One bound field inside a [`GraphOpaqueInputBag`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpaqueInputField {
    pub field: String,
    pub kind: OpaqueBindingKind,
    pub entries: Vec<UpstreamStepOutcome>,
}

/// Decoded representation of a custom-codec opaque graph step input bag.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphOpaqueInputBag {
    pub static_input: Option<Vec<u8>>,
    pub fields: Vec<OpaqueInputField>,
}

/// Returns `true` when `stored` is a binary opaque input bag (`0x01 || "HGI1"`).
/// The tests read the bags that the worker assembled; no served path reads one
/// back (the child decodes it).
#[cfg(test)]
pub fn is_opaque_input_bag(stored: &[u8]) -> bool {
    stored.len() > OPAQUE_INPUT_BAG_MAGIC.len()
        && stored[0] == CODEC_HEADER_CUSTOM
        && &stored[1..5] == OPAQUE_INPUT_BAG_MAGIC
}

/// Decodes a binary opaque input bag (`0x01 || "HGI1"`).
#[cfg(test)]
pub fn decode_opaque_input_bag(stored: &[u8]) -> Result<GraphOpaqueInputBag, ArgsMergeError> {
    if !is_opaque_input_bag(stored) {
        return Err(ArgsMergeError::MalformedEnvelope {
            reason: "missing opaque input bag header".to_owned(),
        });
    }
    let mut cursor = ByteCursor::new(&stored[5..]);
    let static_input = match cursor.read_u8("has_static")? {
        0 => None,
        1 => Some(cursor.read_len_prefixed_bytes("static_input")?.to_vec()),
        other => {
            return Err(ArgsMergeError::MalformedEnvelope {
                reason: format!("invalid has_static flag {other}"),
            });
        }
    };

    let field_count = cursor.read_u32("field_count")? as usize;
    let mut fields = Vec::with_capacity(field_count.min(1_024));
    for _ in 0..field_count {
        let field_bytes = cursor.read_len_prefixed_bytes("field_name")?;
        let field = String::from_utf8(field_bytes.to_vec()).map_err(|_| {
            ArgsMergeError::MalformedEnvelope {
                reason: "field name is not valid UTF-8".to_owned(),
            }
        })?;
        let kind = OpaqueBindingKind::from_u8(cursor.read_u8("binding_kind")?)?;
        let entry_count = cursor.read_u32("entry_count")? as usize;
        let mut entries = Vec::with_capacity(entry_count.min(1_024));
        for _ in 0..entry_count {
            let tag = cursor.read_u8("outcome_tag")?;
            let entry = match tag {
                1 => UpstreamStepOutcome::Succeeded {
                    stored_value: cursor.read_len_prefixed_bytes("stored_value")?.to_vec(),
                },
                2 => {
                    let error_envelope = cursor.read_len_prefixed_bytes("error_envelope")?.to_vec();
                    let (ended_at, cancel_cause, deadline_cause) =
                        read_opt_ended_meta(&mut cursor)?;
                    UpstreamStepOutcome::Failed {
                        error_envelope,
                        ended_at,
                        cancel_cause,
                        deadline_cause,
                    }
                }
                3..=6 => {
                    let node_id_bytes = cursor.read_len_prefixed_bytes("node_id")?;
                    let node_id = String::from_utf8(node_id_bytes.to_vec()).map_err(|_| {
                        ArgsMergeError::MalformedEnvelope {
                            reason: "node_id is not valid UTF-8".to_owned(),
                        }
                    })?;
                    let step_seq = cursor.read_i32("step_seq")?;
                    match tag {
                        3 => UpstreamStepOutcome::Skipped { node_id, step_seq },
                        4 => {
                            let (ended_at, cancel_cause, deadline_cause) =
                                read_opt_ended_meta(&mut cursor)?;
                            UpstreamStepOutcome::Cancelled {
                                node_id,
                                step_seq,
                                ended_at,
                                cancel_cause,
                                deadline_cause,
                            }
                        }
                        5 => {
                            let child_run = cursor.read_uuid("child_run")?;
                            let released_at = cursor.read_instant("released_at")?;
                            UpstreamStepOutcome::Released {
                                node_id,
                                step_seq,
                                child_run,
                                released_at,
                            }
                        }
                        _ => UpstreamStepOutcome::NotEnded { node_id, step_seq },
                    }
                }
                other => {
                    return Err(ArgsMergeError::MalformedEnvelope {
                        reason: format!("unknown opaque outcome tag {other}"),
                    });
                }
            };
            entries.push(entry);
        }
        fields.push(OpaqueInputField {
            field,
            kind,
            entries,
        });
    }

    if !cursor.is_empty() {
        return Err(ArgsMergeError::MalformedEnvelope {
            reason: format!("trailing {} bytes in opaque input bag", cursor.remaining()),
        });
    }

    Ok(GraphOpaqueInputBag {
        static_input,
        fields,
    })
}

fn encode_opaque_input_bag(static_input: Option<&[u8]>, fields: &[OpaqueInputField]) -> Vec<u8> {
    let mut out = Vec::new();
    out.push(CODEC_HEADER_CUSTOM);
    out.extend_from_slice(OPAQUE_INPUT_BAG_MAGIC);

    match static_input {
        Some(bytes) => {
            out.push(1);
            push_len_prefixed(&mut out, bytes);
        }
        None => out.push(0),
    }

    let field_count = u32::try_from(fields.len()).unwrap_or(u32::MAX);
    out.extend_from_slice(&field_count.to_be_bytes());
    for field in fields {
        push_len_prefixed(&mut out, field.field.as_bytes());
        out.push(field.kind as u8);
        let entry_count = u32::try_from(field.entries.len()).unwrap_or(u32::MAX);
        out.extend_from_slice(&entry_count.to_be_bytes());
        for entry in &field.entries {
            match entry {
                UpstreamStepOutcome::Succeeded { stored_value } => {
                    out.push(1);
                    push_len_prefixed(&mut out, stored_value);
                }
                UpstreamStepOutcome::Failed {
                    error_envelope,
                    ended_at,
                    cancel_cause,
                    deadline_cause,
                } => {
                    out.push(2);
                    push_len_prefixed(&mut out, error_envelope);
                    push_opt_ended_meta(&mut out, *ended_at, *cancel_cause, *deadline_cause);
                }
                UpstreamStepOutcome::Skipped { node_id, step_seq } => {
                    out.push(3);
                    push_len_prefixed(&mut out, node_id.as_bytes());
                    out.extend_from_slice(&step_seq.to_be_bytes());
                }
                UpstreamStepOutcome::Cancelled {
                    node_id,
                    step_seq,
                    ended_at,
                    cancel_cause,
                    deadline_cause,
                } => {
                    out.push(4);
                    push_len_prefixed(&mut out, node_id.as_bytes());
                    out.extend_from_slice(&step_seq.to_be_bytes());
                    push_opt_ended_meta(&mut out, *ended_at, *cancel_cause, *deadline_cause);
                }
                UpstreamStepOutcome::Released {
                    node_id,
                    step_seq,
                    child_run,
                    released_at,
                } => {
                    out.push(5);
                    push_len_prefixed(&mut out, node_id.as_bytes());
                    out.extend_from_slice(&step_seq.to_be_bytes());
                    out.extend_from_slice(child_run.as_bytes());
                    out.extend_from_slice(&released_at.timestamp_micros().to_be_bytes());
                }
                UpstreamStepOutcome::NotEnded { node_id, step_seq } => {
                    out.push(6);
                    push_len_prefixed(&mut out, node_id.as_bytes());
                    out.extend_from_slice(&step_seq.to_be_bytes());
                }
            }
        }
    }
    out
}

fn push_len_prefixed(out: &mut Vec<u8>, bytes: &[u8]) {
    let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(bytes);
}

fn push_opt_ended_meta(
    out: &mut Vec<u8>,
    ended_at: Option<DateTime<Utc>>,
    cancel_cause: Option<CancelCause>,
    deadline_cause: Option<DeadlineCause>,
) {
    match ended_at {
        Some(ts) => {
            out.push(1);
            out.extend_from_slice(&ts.timestamp_micros().to_be_bytes());
        }
        None => out.push(0),
    }
    match cancel_cause {
        Some(cause) => {
            out.push(1);
            push_len_prefixed(out, cause.as_str().as_bytes());
        }
        None => out.push(0),
    }
    match deadline_cause {
        Some(cause) => {
            out.push(1);
            push_len_prefixed(out, cause.as_str().as_bytes());
        }
        None => out.push(0),
    }
}

#[cfg(test)]
type OptEndedMeta = (
    Option<DateTime<Utc>>,
    Option<CancelCause>,
    Option<DeadlineCause>,
);

#[cfg(test)]
fn read_opt_ended_meta(cursor: &mut ByteCursor<'_>) -> Result<OptEndedMeta, ArgsMergeError> {
    let ended_at = match cursor.read_u8("has_ended_at")? {
        0 => None,
        1 => {
            let micros = cursor.read_i64("ended_at_micros")?;
            let ts = DateTime::<Utc>::from_timestamp_micros(micros).ok_or_else(|| {
                ArgsMergeError::MalformedEnvelope {
                    reason: format!("invalid ended_at_micros {micros}"),
                }
            })?;
            Some(ts)
        }
        flag => {
            return Err(ArgsMergeError::MalformedEnvelope {
                reason: format!("invalid has_ended_at flag {flag}"),
            });
        }
    };
    let cancel_cause = match cursor.read_u8("has_cancel_cause")? {
        0 => None,
        1 => {
            let bytes = cursor.read_len_prefixed_bytes("cancel_cause")?;
            let text =
                std::str::from_utf8(bytes).map_err(|_| ArgsMergeError::MalformedEnvelope {
                    reason: "cancel_cause is not UTF-8".to_owned(),
                })?;
            let cause = CancelCause::from_str_code(text).ok_or_else(|| {
                ArgsMergeError::MalformedEnvelope {
                    reason: format!("unknown cancel_cause code {text}"),
                }
            })?;
            Some(cause)
        }
        flag => {
            return Err(ArgsMergeError::MalformedEnvelope {
                reason: format!("invalid has_cancel_cause flag {flag}"),
            });
        }
    };
    let deadline_cause = match cursor.read_u8("has_deadline_cause")? {
        0 => None,
        1 => {
            let bytes = cursor.read_len_prefixed_bytes("deadline_cause")?;
            let text =
                std::str::from_utf8(bytes).map_err(|_| ArgsMergeError::MalformedEnvelope {
                    reason: "deadline_cause is not UTF-8".to_owned(),
                })?;
            let cause = DeadlineCause::from_str_code(text).ok_or_else(|| {
                ArgsMergeError::MalformedEnvelope {
                    reason: format!("unknown deadline_cause code {text}"),
                }
            })?;
            Some(cause)
        }
        flag => {
            return Err(ArgsMergeError::MalformedEnvelope {
                reason: format!("invalid has_deadline_cause flag {flag}"),
            });
        }
    };
    Ok((ended_at, cancel_cause, deadline_cause))
}

// ---------------------------------------------------------------------------
// Core step input assembler
// ---------------------------------------------------------------------------

/// The app codec and contexts of an assembled step input: the decode context
/// of a whole-value upstream result (its role and the tree root) and the root
/// under which the node input is encoded with role `Input`.
#[derive(Clone, Copy)]
pub struct StepInputEncoding<'a> {
    pub codec: Option<&'a dyn ValueCodec>,
    pub target_root: CodecRoot,
    pub upstream_role: CodecRole,
}

impl StepInputEncoding<'_> {
    /// The context of the upstream stored value that a whole-value binding
    /// decodes before it encodes the node input for the `Input` role.
    pub const fn upstream_context(&self) -> CodecContext {
        CodecContext::new(self.upstream_role, self.target_root)
    }

    /// The context of the node input that the step stores for the `Input`
    /// role.
    pub const fn input_context(&self) -> CodecContext {
        CodecContext::new(CodecRole::Input, self.target_root)
    }
}

/// Assembles a downstream task or child workflow step's stored input bytes from
/// its optional `static_input` and ordered `bindings`. Named-field plain values
/// and custom-codec values copy as opaque bytes on the graph input path; a
/// whole-value binding decodes the upstream result for its role and encodes it
/// again for the `Input` role, never copying bytes across roles.
pub fn assemble_step_input(
    static_input: Option<&[u8]>,
    bindings: &[NodeInputBinding],
    outcomes: &HashMap<i32, UpstreamStepOutcome>,
    max_stored_bytes: usize,
    encoding: StepInputEncoding<'_>,
) -> Result<Vec<u8>, ArgsMergeError> {
    assemble_step_input_with_plain(static_input, bindings, outcomes, max_stored_bytes, encoding)
        .map(|(stored, _plain)| stored)
}

/// Like [`assemble_step_input`], and on the whole-value path also returns the
/// already-decoded plain JSON bytes so callers (for example, whole-value run
/// limit key extraction) do not decode the stored input a second time.
pub(crate) fn assemble_step_input_with_plain(
    static_input: Option<&[u8]>,
    bindings: &[NodeInputBinding],
    outcomes: &HashMap<i32, UpstreamStepOutcome>,
    max_stored_bytes: usize,
    encoding: StepInputEncoding<'_>,
) -> Result<(Vec<u8>, Option<Vec<u8>>), ArgsMergeError> {
    let effective_limit = max_stored_bytes.min(STORED_VALUE_MAXIMUM);

    // No dynamic bindings: return static_input verbatim (or empty plain JSON object).
    if bindings.is_empty() {
        let out = match static_input {
            Some(bytes) => {
                validate_codec_header(bytes)?;
                bytes.to_vec()
            }
            None => encode_plain_empty_object_bytes(),
        };
        if out.len() > effective_limit {
            return Err(ArgsMergeError::InputTooLarge {
                actual: out.len(),
                limit: effective_limit,
            });
        }
        return Ok((out, None));
    }

    // A binding with an empty field is the whole input of the node: one
    // `node.value()` binding and no static input. The node decodes the
    // upstream result for its role, and stores the same plain value encoded
    // for the input role of its own tree.
    if bindings.iter().any(|binding| binding.field().is_empty()) {
        if bindings.len() != 1 || static_input.is_some() {
            return Err(ArgsMergeError::InvalidPlainJson {
                reason: "a whole input binding must be the only input of the node".to_owned(),
            });
        }
        let NodeInputBinding::NodeValue {
            source_step_seq, ..
        } = &bindings[0]
        else {
            return Err(ArgsMergeError::InvalidPlainJson {
                reason: "a whole input binding must be a node value".to_owned(),
            });
        };
        let outcome =
            outcomes
                .get(source_step_seq)
                .ok_or_else(|| ArgsMergeError::MissingOutcome {
                    field: String::new(),
                    source_step_seq: *source_step_seq,
                })?;
        let UpstreamStepOutcome::Succeeded { stored_value } = outcome else {
            return Err(ArgsMergeError::ValueBindingNotSucceeded {
                field: String::new(),
                source_step_seq: *source_step_seq,
            });
        };
        validate_codec_header(stored_value)?;
        let plain = decode_stored_bytes(encoding.codec, stored_value, &encoding.upstream_context())
            .map_err(ArgsMergeError::Codec)?;
        let plain_text =
            std::str::from_utf8(&plain).map_err(|_| ArgsMergeError::InvalidPlainJson {
                reason: "whole-value input is not valid UTF-8".to_owned(),
            })?;
        check_json_text(plain_text).map_err(|refusal| ArgsMergeError::InvalidPlainJson {
            reason: refusal.to_string(),
        })?;
        let stored = encode_stored_bytes(
            encoding.codec,
            &plain,
            &encoding.input_context(),
            Some(effective_limit),
        )
        .map_err(|error| match error {
            ValueCodecError::StoredSizeExceeded { actual, .. } => ArgsMergeError::InputTooLarge {
                actual,
                limit: effective_limit,
            },
            other @ (ValueCodecError::KeyTextTooLong { .. }
            | ValueCodecError::RecordedValueTooLarge { .. }
            | ValueCodecError::CodecPanicked { .. }
            | ValueCodecError::CodecMissingForEncodedValue { .. }
            | ValueCodecError::MalformedHeader { .. }
            | ValueCodecError::Erased(_)) => ArgsMergeError::Codec(other),
        })?;
        if stored.len() > effective_limit {
            return Err(ArgsMergeError::InputTooLarge {
                actual: stored.len(),
                limit: effective_limit,
            });
        }
        return Ok((stored, Some(plain)));
    }

    // Validate duplicate binding fields and collect resolved outcomes.
    let mut seen_fields: HashSet<&str> = HashSet::with_capacity(bindings.len());
    let mut resolved_fields: Vec<OpaqueInputField> = Vec::with_capacity(bindings.len());
    let mut uses_custom_codec = false;

    if let Some(static_bytes) = static_input {
        match validate_codec_header(static_bytes)? {
            CODEC_HEADER_CUSTOM => uses_custom_codec = true,
            CODEC_HEADER_PLAIN => {}
            _ => unreachable!(),
        }
    }

    for binding in bindings {
        let field_name = binding.field();
        if !seen_fields.insert(field_name) {
            return Err(ArgsMergeError::DuplicateField {
                field: field_name.to_owned(),
            });
        }

        let (kind, seqs) = match binding {
            NodeInputBinding::NodeValue {
                source_step_seq, ..
            } => (OpaqueBindingKind::NodeValue, vec![*source_step_seq]),
            NodeInputBinding::ValuesOf {
                source_step_seqs, ..
            } => (OpaqueBindingKind::ValuesOf, source_step_seqs.clone()),
            NodeInputBinding::NodeOutcome {
                source_step_seq, ..
            } => (OpaqueBindingKind::NodeOutcome, vec![*source_step_seq]),
            NodeInputBinding::OutcomesOf {
                source_step_seqs, ..
            } => (OpaqueBindingKind::OutcomesOf, source_step_seqs.clone()),
            NodeInputBinding::JoinOutcomesOf {
                source_step_seqs, ..
            } => (OpaqueBindingKind::JoinOutcomesOf, source_step_seqs.clone()),
        };

        let mut entries = Vec::with_capacity(seqs.len());
        for seq in seqs {
            let outcome = outcomes
                .get(&seq)
                .ok_or_else(|| ArgsMergeError::MissingOutcome {
                    field: field_name.to_owned(),
                    source_step_seq: seq,
                })?;

            match outcome {
                UpstreamStepOutcome::Succeeded { stored_value } => {
                    if validate_codec_header(stored_value)? == CODEC_HEADER_CUSTOM {
                        uses_custom_codec = true;
                    }
                }
                UpstreamStepOutcome::Failed { error_envelope, .. } => {
                    if binding.requires_succeeded() {
                        return Err(ArgsMergeError::ValueBindingNotSucceeded {
                            field: field_name.to_owned(),
                            source_step_seq: seq,
                        });
                    }
                    let decoded = decode_step_error_envelope(error_envelope)?;
                    if let Some(data) = decoded.data_stored.as_deref() {
                        if validate_codec_header(data)? == CODEC_HEADER_CUSTOM {
                            uses_custom_codec = true;
                        }
                    }
                }
                UpstreamStepOutcome::Skipped { .. }
                | UpstreamStepOutcome::Cancelled { .. }
                | UpstreamStepOutcome::Released { .. }
                | UpstreamStepOutcome::NotEnded { .. } => {
                    if binding.requires_succeeded() {
                        return Err(ArgsMergeError::ValueBindingNotSucceeded {
                            field: field_name.to_owned(),
                            source_step_seq: seq,
                        });
                    }
                }
            }

            entries.push(outcome.clone());
        }

        resolved_fields.push(OpaqueInputField {
            field: field_name.to_owned(),
            kind,
            entries,
        });
    }

    let assembled = if uses_custom_codec {
        encode_opaque_input_bag(static_input, &resolved_fields)
    } else {
        assemble_plain_json_object(static_input, &resolved_fields)?
    };

    if assembled.len() > effective_limit {
        return Err(ArgsMergeError::InputTooLarge {
            actual: assembled.len(),
            limit: effective_limit,
        });
    }

    Ok((assembled, None))
}

/// Checks whether a plain JSON static input object contains any key that
/// collides with `bindings`. Used by `validate_graph_blueprint` as well.
pub fn static_json_object_keys(static_input: &[u8]) -> Result<Option<Vec<String>>, ArgsMergeError> {
    match validate_codec_header(static_input)? {
        CODEC_HEADER_CUSTOM => Ok(None),
        CODEC_HEADER_PLAIN => {
            let text = std::str::from_utf8(&static_input[1..]).map_err(|_| {
                ArgsMergeError::InvalidPlainJson {
                    reason: "static input is not valid UTF-8".to_owned(),
                }
            })?;
            check_json_text(text).map_err(|refusal| ArgsMergeError::InvalidPlainJson {
                reason: refusal.to_string(),
            })?;
            if !text.trim_start_matches(JSON_WHITESPACE).starts_with('{') {
                return Ok(None);
            }
            let members = object_members(text).map_err(|err| ArgsMergeError::InvalidPlainJson {
                reason: err.to_string(),
            })?;
            Ok(Some(members.into_iter().map(|(k, _)| k).collect()))
        }
        _ => unreachable!(),
    }
}

fn assemble_plain_json_object(
    static_input: Option<&[u8]>,
    fields: &[OpaqueInputField],
) -> Result<Vec<u8>, ArgsMergeError> {
    let mut out = Vec::new();
    out.push(CODEC_HEADER_PLAIN);
    out.push(b'{');
    let mut first = true;
    let mut static_keys: HashSet<String> = HashSet::new();

    if let Some(static_bytes) = static_input {
        let text = std::str::from_utf8(&static_bytes[1..]).map_err(|_| {
            ArgsMergeError::InvalidPlainJson {
                reason: "static input is not valid UTF-8".to_owned(),
            }
        })?;
        check_json_text(text).map_err(|refusal| ArgsMergeError::InvalidPlainJson {
            reason: refusal.to_string(),
        })?;
        if !text.trim_start_matches(JSON_WHITESPACE).starts_with('{') {
            return Err(ArgsMergeError::InvalidPlainJson {
                reason: "static input with dynamic bindings must be a JSON object".to_owned(),
            });
        }
        let members = object_members(text).map_err(|err| ArgsMergeError::InvalidPlainJson {
            reason: err.to_string(),
        })?;
        for (key, raw_val) in members {
            if !first {
                out.push(b',');
            }
            first = false;
            write_json_string(&mut out, &key);
            out.push(b':');
            out.extend_from_slice(raw_val.as_bytes());
            static_keys.insert(key);
        }
    }

    for field in fields {
        if static_keys.contains(&field.field) {
            return Err(ArgsMergeError::DuplicateField {
                field: field.field.clone(),
            });
        }
        if !first {
            out.push(b',');
        }
        first = false;
        write_json_string(&mut out, &field.field);
        out.push(b':');

        match field.kind {
            OpaqueBindingKind::NodeValue => {
                let entry =
                    field
                        .entries
                        .first()
                        .ok_or_else(|| ArgsMergeError::MalformedEnvelope {
                            reason: "NodeValue binding had zero entries".to_owned(),
                        })?;
                write_plain_succeeded_raw(&mut out, entry)?;
            }
            OpaqueBindingKind::ValuesOf => {
                out.push(b'[');
                for (idx, entry) in field.entries.iter().enumerate() {
                    if idx > 0 {
                        out.push(b',');
                    }
                    write_plain_succeeded_raw(&mut out, entry)?;
                }
                out.push(b']');
            }
            OpaqueBindingKind::NodeOutcome => {
                let entry =
                    field
                        .entries
                        .first()
                        .ok_or_else(|| ArgsMergeError::MalformedEnvelope {
                            reason: "NodeOutcome binding had zero entries".to_owned(),
                        })?;
                write_plain_outcome_json(&mut out, entry)?;
            }
            OpaqueBindingKind::OutcomesOf | OpaqueBindingKind::JoinOutcomesOf => {
                out.push(b'[');
                for (idx, entry) in field.entries.iter().enumerate() {
                    if idx > 0 {
                        out.push(b',');
                    }
                    write_plain_outcome_json(&mut out, entry)?;
                }
                out.push(b']');
            }
        }
    }

    out.push(b'}');
    Ok(out)
}

fn write_plain_succeeded_raw(
    out: &mut Vec<u8>,
    outcome: &UpstreamStepOutcome,
) -> Result<(), ArgsMergeError> {
    match outcome {
        UpstreamStepOutcome::Succeeded { stored_value } => {
            if stored_value.first().copied() != Some(CODEC_HEADER_PLAIN) {
                return Err(ArgsMergeError::InvalidCodecHeader {
                    header: stored_value.first().copied(),
                });
            }
            let raw = &stored_value[1..];
            if raw.is_empty() {
                return Err(ArgsMergeError::InvalidPlainJson {
                    reason: "stored value payload is empty".to_owned(),
                });
            }
            // Copy stored JSON bytes directly without decoding/re-encoding.
            out.extend_from_slice(raw);
            Ok(())
        }
        UpstreamStepOutcome::Failed { .. }
        | UpstreamStepOutcome::Skipped { .. }
        | UpstreamStepOutcome::Cancelled { .. }
        | UpstreamStepOutcome::Released { .. }
        | UpstreamStepOutcome::NotEnded { .. } => Err(ArgsMergeError::MalformedEnvelope {
            reason: "expected succeeded outcome for value binding".to_owned(),
        }),
    }
}

fn write_plain_outcome_json(
    out: &mut Vec<u8>,
    outcome: &UpstreamStepOutcome,
) -> Result<(), ArgsMergeError> {
    match outcome {
        UpstreamStepOutcome::Succeeded { stored_value } => {
            if stored_value.first().copied() != Some(CODEC_HEADER_PLAIN) {
                return Err(ArgsMergeError::InvalidCodecHeader {
                    header: stored_value.first().copied(),
                });
            }
            out.extend_from_slice(br#"{"kind":"ok","value":"#);
            out.extend_from_slice(&stored_value[1..]);
            out.push(b'}');
        }
        UpstreamStepOutcome::Failed {
            error_envelope,
            ended_at,
            cancel_cause,
            deadline_cause,
        } => {
            let env = decode_step_error_envelope(error_envelope)?;
            out.extend_from_slice(br#"{"kind":"err","code":"#);
            write_json_string(out, &env.code);
            out.extend_from_slice(br#","message":"#);
            match env.message.as_deref() {
                Some(msg) => write_json_string(out, msg),
                None => out.extend_from_slice(b"null"),
            }
            out.extend_from_slice(br#","data":"#);
            match env.data_stored.as_deref() {
                Some(data) => {
                    if data.first().copied() != Some(CODEC_HEADER_PLAIN) {
                        return Err(ArgsMergeError::InvalidCodecHeader {
                            header: data.first().copied(),
                        });
                    }
                    out.extend_from_slice(&data[1..]);
                }
                None => out.extend_from_slice(b"null"),
            }
            write_ended_facts_json(out, *ended_at, *cancel_cause, *deadline_cause);
            out.push(b'}');
        }
        UpstreamStepOutcome::Skipped { node_id, step_seq } => {
            out.extend_from_slice(br#"{"kind":"skipped","code":"#);
            write_json_string(out, NODE_SKIPPED_CODE);
            out.extend_from_slice(br#","node_id":"#);
            write_json_string(out, node_id);
            out.extend_from_slice(br#","step_seq":"#);
            out.extend_from_slice(step_seq.to_string().as_bytes());
            out.push(b'}');
        }
        UpstreamStepOutcome::Cancelled {
            node_id,
            step_seq,
            ended_at,
            cancel_cause,
            deadline_cause,
        } => {
            out.extend_from_slice(br#"{"kind":"cancelled","code":"#);
            write_json_string(out, STEP_CANCELLED_CODE);
            out.extend_from_slice(br#","node_id":"#);
            write_json_string(out, node_id);
            out.extend_from_slice(br#","step_seq":"#);
            out.extend_from_slice(step_seq.to_string().as_bytes());
            write_ended_facts_json(out, *ended_at, *cancel_cause, *deadline_cause);
            out.push(b'}');
        }
        UpstreamStepOutcome::Released {
            node_id,
            step_seq,
            child_run,
            released_at,
        } => {
            out.extend_from_slice(br#"{"kind":"released","code":"#);
            write_json_string(out, CHILD_STEP_RELEASED_CODE);
            out.extend_from_slice(br#","node_id":"#);
            write_json_string(out, node_id);
            out.extend_from_slice(br#","step_seq":"#);
            out.extend_from_slice(step_seq.to_string().as_bytes());
            out.extend_from_slice(br#","child_run":"#);
            write_json_string(out, &child_run.to_string());
            out.extend_from_slice(br#","released_at":"#);
            write_json_string(
                out,
                &released_at.to_rfc3339_opts(SecondsFormat::Micros, true),
            );
            out.push(b'}');
        }
        UpstreamStepOutcome::NotEnded { node_id, step_seq } => {
            out.extend_from_slice(br#"{"kind":"not_ended","node_id":"#);
            write_json_string(out, node_id);
            out.extend_from_slice(br#","step_seq":"#);
            out.extend_from_slice(step_seq.to_string().as_bytes());
            out.push(b'}');
        }
    }
    Ok(())
}

/// Writes `ended_at`, `cancel_cause`, and `deadline_cause` fields inside a
/// plain JSON outcome object.
fn write_ended_facts_json(
    out: &mut Vec<u8>,
    ended_at: Option<DateTime<Utc>>,
    cancel_cause: Option<CancelCause>,
    deadline_cause: Option<DeadlineCause>,
) {
    out.extend_from_slice(br#","ended_at":"#);
    match ended_at {
        Some(ts) => write_json_string(out, &ts.to_rfc3339_opts(SecondsFormat::Micros, true)),
        None => out.extend_from_slice(b"null"),
    }
    out.extend_from_slice(br#","cancel_cause":"#);
    match cancel_cause {
        Some(cause) => write_json_string(out, cause.as_str()),
        None => out.extend_from_slice(b"null"),
    }
    out.extend_from_slice(br#","deadline_cause":"#);
    match deadline_cause {
        Some(cause) => write_json_string(out, cause.as_str()),
        None => out.extend_from_slice(b"null"),
    }
}

/// Writes a JSON-escaped UTF-8 string without allocating a `serde_json::Value`.
fn write_json_string(out: &mut Vec<u8>, s: &str) {
    let encoded = serde_json::to_string(s).unwrap_or_else(|_| "\"\"".to_owned());
    out.extend_from_slice(encoded.as_bytes());
}

fn validate_codec_header(bytes: &[u8]) -> Result<u8, ArgsMergeError> {
    match bytes.first().copied() {
        Some(CODEC_HEADER_PLAIN) => Ok(CODEC_HEADER_PLAIN),
        Some(CODEC_HEADER_CUSTOM) => Ok(CODEC_HEADER_CUSTOM),
        other => Err(ArgsMergeError::InvalidCodecHeader { header: other }),
    }
}

/// Bounded binary reader over an immutable byte slice.
struct ByteCursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> ByteCursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn is_empty(&self) -> bool {
        self.pos >= self.bytes.len()
    }

    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.pos)
    }

    fn read_u8(&mut self, label: &str) -> Result<u8, ArgsMergeError> {
        let Some(&b) = self.bytes.get(self.pos) else {
            return Err(ArgsMergeError::MalformedEnvelope {
                reason: format!("truncated {label}"),
            });
        };
        self.pos += 1;
        Ok(b)
    }

    fn read_u32(&mut self, label: &str) -> Result<u32, ArgsMergeError> {
        let slice = self.read_exact(4, label)?;
        let arr: [u8; 4] = slice
            .try_into()
            .map_err(|_| ArgsMergeError::MalformedEnvelope {
                reason: format!("truncated {label}"),
            })?;
        Ok(u32::from_be_bytes(arr))
    }

    #[cfg(test)]
    fn read_i32(&mut self, label: &str) -> Result<i32, ArgsMergeError> {
        let slice = self.read_exact(4, label)?;
        let arr: [u8; 4] = slice
            .try_into()
            .map_err(|_| ArgsMergeError::MalformedEnvelope {
                reason: format!("truncated {label}"),
            })?;
        Ok(i32::from_be_bytes(arr))
    }

    #[cfg(test)]
    fn read_uuid(&mut self, label: &str) -> Result<Uuid, ArgsMergeError> {
        let slice = self.read_exact(16, label)?;
        let bytes: [u8; 16] = slice
            .try_into()
            .map_err(|_| ArgsMergeError::MalformedEnvelope {
                reason: format!("truncated {label}"),
            })?;
        Ok(Uuid::from_bytes(bytes))
    }

    #[cfg(test)]
    fn read_instant(&mut self, label: &str) -> Result<DateTime<Utc>, ArgsMergeError> {
        let micros = self.read_i64(label)?;
        DateTime::<Utc>::from_timestamp_micros(micros).ok_or_else(|| {
            ArgsMergeError::MalformedEnvelope {
                reason: format!("invalid {label} micros {micros}"),
            }
        })
    }

    #[cfg(test)]
    fn read_i64(&mut self, label: &str) -> Result<i64, ArgsMergeError> {
        let slice = self.read_exact(8, label)?;
        let arr: [u8; 8] = slice
            .try_into()
            .map_err(|_| ArgsMergeError::MalformedEnvelope {
                reason: format!("truncated {label}"),
            })?;
        Ok(i64::from_be_bytes(arr))
    }

    fn read_exact(&mut self, len: usize, label: &str) -> Result<&'a [u8], ArgsMergeError> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| ArgsMergeError::MalformedEnvelope {
                reason: format!("length overflow reading {label}"),
            })?;
        if end > self.bytes.len() {
            return Err(ArgsMergeError::MalformedEnvelope {
                reason: format!("truncated {label}: need {len}, have {}", self.remaining()),
            });
        }
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn read_len_prefixed_bytes(&mut self, label: &str) -> Result<&'a [u8], ArgsMergeError> {
        let len = self.read_u32(label)? as usize;
        if len > STORED_WRAPPER_MAXIMUM {
            return Err(ArgsMergeError::MalformedEnvelope {
                reason: format!("{label} length {len} exceeds wrapper maximum"),
            });
        }
        self.read_exact(len, label)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn no_codec_encoding() -> StepInputEncoding<'static> {
        StepInputEncoding {
            codec: None,
            target_root: CodecRoot::workflow_run(Uuid::nil()),
            upstream_role: CodecRole::Output,
        }
    }

    #[test]
    fn step_error_envelope_round_trips_plain_and_custom_error_data() {
        let plain_data = encode_plain_json_bytes(r#"{"huge":12345678901234567890123456789012345}"#);
        let encoded =
            encode_step_error_envelope("PAYMENT_DECLINED", Some("card refused"), Some(&plain_data));
        assert!(is_step_error_envelope(&encoded));
        let decoded = decode_step_error_envelope(&encoded).unwrap();
        assert_eq!(decoded.code, "PAYMENT_DECLINED");
        assert_eq!(decoded.message.as_deref(), Some("card refused"));
        assert_eq!(decoded.data_stored.as_deref(), Some(plain_data.as_slice()));

        let custom_data = vec![CODEC_HEADER_CUSTOM, 0xDE, 0xAD, 0xBE, 0xEF];
        let encoded_custom = encode_step_error_envelope("ENCRYPTED_ERR", None, Some(&custom_data));
        let decoded_custom = decode_step_error_envelope(&encoded_custom).unwrap();
        assert_eq!(decoded_custom.code, "ENCRYPTED_ERR");
        assert_eq!(decoded_custom.message, None);
        assert_eq!(
            decoded_custom.data_stored.as_deref(),
            Some(custom_data.as_slice())
        );
    }

    #[test]
    fn a_step_error_envelope_holds_a_message_up_to_its_bound_and_cuts_a_longer_one() {
        let message_of = |given: &str| {
            decode_step_error_envelope(&encode_step_error_envelope("BOOM", Some(given), None))
                .expect("the envelope decodes")
                .message
                .expect("a message")
        };
        let at_the_bound = "m".repeat(ERROR_MESSAGE_MAXIMUM);
        assert_eq!(message_of(&at_the_bound), at_the_bound);
        let two_bytes_each = "é".repeat(ERROR_MESSAGE_MAXIMUM);
        let cut = message_of(&format!("a{two_bytes_each}"));
        assert_eq!(
            cut.len(),
            ERROR_MESSAGE_MAXIMUM - 1,
            "no half character at the end"
        );
        assert!(cut.starts_with("aé"));
    }

    #[test]
    fn end_join_not_met_caps_the_list_at_100_and_preserves_the_total() {
        let not_completed: Vec<String> = (0..145).map(|i| format!("n_{i}")).collect();
        let detail = EndJoinNotMetDetail::bounded(
            not_completed,
            Some("BOOM".to_owned()),
            Some("exploded".to_owned()),
        );
        assert_eq!(detail.not_completed_node_ids.len(), END_JOIN_NOT_MET_CAP);
        assert_eq!(detail.total_not_completed, 145);
        assert_eq!(detail.not_completed_node_ids[0], "n_0");

        let envelope_bytes = encode_end_join_not_met_envelope(&detail);
        let env = decode_step_error_envelope(&envelope_bytes).unwrap();
        assert_eq!(env.code, END_JOIN_NOT_MET_CODE);
        let round_trip = decode_end_join_not_met_detail(&env).unwrap().unwrap();
        assert_eq!(round_trip, detail);
    }

    #[test]
    fn plain_json_dataflow_copies_raw_bytes_without_precision_loss() {
        let static_in = encode_plain_json_bytes(r#"{"static_k":"hello"}"#);
        let big_int_raw = r#"{"big":999999999999999999999999999999999999999,"float":1.000}"#;
        let big_int_stored = encode_plain_json_bytes(big_int_raw);
        let failed_env = encode_step_error_envelope(
            "UPSTREAM_FAIL",
            Some("bad input"),
            Some(&encode_plain_json_bytes(
                r#"{"exact":18446744073709551616000}"#,
            )),
        );

        let mut outcomes = HashMap::new();
        outcomes.insert(
            1,
            UpstreamStepOutcome::Succeeded {
                stored_value: big_int_stored,
            },
        );
        outcomes.insert(
            2,
            UpstreamStepOutcome::Failed {
                error_envelope: failed_env,
                ended_at: None,
                cancel_cause: None,
                deadline_cause: None,
            },
        );
        outcomes.insert(
            3,
            UpstreamStepOutcome::Skipped {
                node_id: "step_c".to_owned(),
                step_seq: 3,
            },
        );
        outcomes.insert(
            4,
            UpstreamStepOutcome::NotEnded {
                node_id: "step_d".to_owned(),
                step_seq: 4,
            },
        );

        let bindings = vec![
            NodeInputBinding::NodeValue {
                field: "val_a".to_owned(),
                source_step_seq: 1,
            },
            NodeInputBinding::ValuesOf {
                field: "vals".to_owned(),
                source_step_seqs: vec![1, 1],
            },
            NodeInputBinding::NodeOutcome {
                field: "out_b".to_owned(),
                source_step_seq: 2,
            },
            NodeInputBinding::OutcomesOf {
                field: "outs".to_owned(),
                source_step_seqs: vec![1, 2, 3],
            },
            NodeInputBinding::JoinOutcomesOf {
                field: "join_outs".to_owned(),
                source_step_seqs: vec![1, 4],
            },
        ];

        let assembled = assemble_step_input(
            Some(&static_in),
            &bindings,
            &outcomes,
            1_048_576,
            no_codec_encoding(),
        )
        .unwrap();
        assert_eq!(assembled[0], CODEC_HEADER_PLAIN);
        let json_str = std::str::from_utf8(&assembled[1..]).unwrap();
        // Exact unrounded raw digits survive bit-for-bit!
        assert!(
            json_str.contains(big_int_raw),
            "raw JSON must survive verbatim: {json_str}"
        );
        assert!(json_str.contains("18446744073709551616000"));
        assert!(json_str.contains(r#""code":"NODE_SKIPPED""#));
        assert!(json_str.contains(r#""kind":"not_ended""#));
        // Valid strict JSON.
        check_json_text(json_str).unwrap();
    }

    #[test]
    fn custom_codec_bytes_are_copied_opaquely_without_decoding() {
        let encrypted_static = vec![CODEC_HEADER_CUSTOM, 0x10, 0x20, 0x30];
        let encrypted_a = vec![CODEC_HEADER_CUSTOM, 0xAA, 0xBB, 0xCC, 0xDD, 0x00, 0xFF];
        let mut outcomes = HashMap::new();
        outcomes.insert(
            1,
            UpstreamStepOutcome::Succeeded {
                stored_value: encrypted_a.clone(),
            },
        );
        outcomes.insert(
            2,
            UpstreamStepOutcome::Skipped {
                node_id: "skipped_branch".to_owned(),
                step_seq: 2,
            },
        );

        let bindings = vec![
            NodeInputBinding::NodeValue {
                field: "a".to_owned(),
                source_step_seq: 1,
            },
            NodeInputBinding::NodeOutcome {
                field: "b".to_owned(),
                source_step_seq: 2,
            },
        ];

        let assembled = assemble_step_input(
            Some(&encrypted_static),
            &bindings,
            &outcomes,
            1_048_576,
            no_codec_encoding(),
        )
        .unwrap();
        assert!(is_opaque_input_bag(&assembled));

        let bag = decode_opaque_input_bag(&assembled).unwrap();
        assert_eq!(
            bag.static_input.as_deref(),
            Some(encrypted_static.as_slice())
        );
        assert_eq!(bag.fields.len(), 2);
        assert_eq!(bag.fields[0].field, "a");
        assert_eq!(
            bag.fields[0].entries,
            vec![UpstreamStepOutcome::Succeeded {
                stored_value: encrypted_a
            }]
        );
        assert_eq!(bag.fields[1].field, "b");
        assert_eq!(
            bag.fields[1].entries,
            vec![UpstreamStepOutcome::Skipped {
                node_id: "skipped_branch".to_owned(),
                step_seq: 2
            }]
        );
    }

    #[test]
    fn rejects_field_collision_and_non_succeeded_value_binding() {
        let static_in = encode_plain_json_bytes(r#"{"x":1}"#);
        let mut outcomes = HashMap::new();
        outcomes.insert(
            1,
            UpstreamStepOutcome::Succeeded {
                stored_value: encode_plain_json_bytes("42"),
            },
        );
        let err = assemble_step_input(
            Some(&static_in),
            &[NodeInputBinding::NodeValue {
                field: "x".to_owned(),
                source_step_seq: 1,
            }],
            &outcomes,
            1_048_576,
            no_codec_encoding(),
        )
        .unwrap_err();
        assert_eq!(
            err,
            ArgsMergeError::DuplicateField {
                field: "x".to_owned()
            }
        );

        let mut fail_outcomes = HashMap::new();
        fail_outcomes.insert(
            1,
            UpstreamStepOutcome::Skipped {
                node_id: "n0".to_owned(),
                step_seq: 1,
            },
        );
        let err2 = assemble_step_input(
            None,
            &[NodeInputBinding::NodeValue {
                field: "v".to_owned(),
                source_step_seq: 1,
            }],
            &fail_outcomes,
            1_048_576,
            no_codec_encoding(),
        )
        .unwrap_err();
        assert_eq!(
            err2,
            ArgsMergeError::ValueBindingNotSucceeded {
                field: "v".to_owned(),
                source_step_seq: 1,
            }
        );
    }

    fn succeeded(text: &str) -> UpstreamStepOutcome {
        UpstreamStepOutcome::Succeeded {
            stored_value: encode_plain_json_bytes(text),
        }
    }

    fn value_binding(field: &str, source_step_seq: i32) -> NodeInputBinding {
        NodeInputBinding::NodeValue {
            field: field.to_owned(),
            source_step_seq,
        }
    }

    /// The assembled input holds the members of the static input first, in
    /// the order they were stored, then the bound fields in the order of the
    /// bindings. The order is part of the bytes that the body reads.
    #[test]
    fn an_assembled_input_holds_its_static_members_first_then_its_bound_fields_in_binding_order() {
        let static_in = encode_plain_json_bytes(r#"{"z": 1, "c": 2}"#);
        let outcomes = HashMap::from([(1, succeeded("10")), (2, succeeded("11"))]);
        let bindings = [value_binding("bb", 1), value_binding("a", 2)];

        let assembled = assemble_step_input(
            Some(&static_in),
            &bindings,
            &outcomes,
            1_048_576,
            no_codec_encoding(),
        )
        .unwrap();

        assert_eq!(assembled[0], CODEC_HEADER_PLAIN);
        let text = std::str::from_utf8(&assembled[1..]).unwrap();
        let position = |member: &str| {
            text.find(&format!("\"{member}\":"))
                .unwrap_or_else(|| panic!("member {member} in {text}"))
        };
        assert!(position("z") < position("c"), "{text}");
        assert!(position("c") < position("bb"), "{text}");
        assert!(position("bb") < position("a"), "{text}");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(text).unwrap(),
            serde_json::json!({"z": 1, "c": 2, "bb": 10, "a": 11})
        );
    }

    /// A static input that is not an object takes no named field: the step
    /// that binds a field to it is refused, with the reason named.
    #[test]
    fn a_static_input_that_is_not_an_object_is_refused_when_the_step_has_bindings() {
        let outcomes = HashMap::from([(1, succeeded("1"))]);
        for text in ["[1]", "null", "7"] {
            let static_in = encode_plain_json_bytes(text);
            let refused = assemble_step_input(
                Some(&static_in),
                &[value_binding("v", 1)],
                &outcomes,
                1_048_576,
                no_codec_encoding(),
            )
            .unwrap_err();
            assert!(
                matches!(&refused, ArgsMergeError::InvalidPlainJson { reason } if reason.contains("JSON object")),
                "{text}: {refused:?}"
            );
        }
    }

    /// A static input that is no JSON, or that repeats a key, is refused when
    /// it is assembled and when the blueprint is checked.
    #[test]
    fn an_invalid_static_input_is_refused_at_assembly_and_at_the_blueprint_check() {
        let outcomes = HashMap::from([(1, succeeded("1"))]);
        for text in [r#"{"existing": true"#, r#"{"a":1,"a":2}"#] {
            let static_in = encode_plain_json_bytes(text);
            let refused = assemble_step_input(
                Some(&static_in),
                &[value_binding("v", 1)],
                &outcomes,
                1_048_576,
                no_codec_encoding(),
            )
            .unwrap_err();
            assert!(
                matches!(refused, ArgsMergeError::InvalidPlainJson { .. }),
                "{text}: {refused:?}"
            );
            let checked = static_json_object_keys(&static_in).unwrap_err();
            assert!(
                matches!(checked, ArgsMergeError::InvalidPlainJson { .. }),
                "{text}: {checked:?}"
            );
        }
    }

    #[test]
    fn plain_outcome_json_and_opaque_bag_carry_ended_at_and_causes() {
        let t1 = DateTime::from_timestamp_micros(1_700_000_000_123_456).expect("t1");
        let t2 = DateTime::from_timestamp_micros(1_700_000_001_654_321).expect("t2");
        let t3 = DateTime::from_timestamp_micros(1_700_000_002_000_000).expect("t3");

        let detail = EndJoinNotMetDetail::bounded(
            vec!["branch_a".to_owned()],
            Some("TASK_FAILED".to_owned()),
            Some("boom".to_owned()),
        );
        let outcomes = HashMap::from([
            (
                1,
                UpstreamStepOutcome::Failed {
                    error_envelope: encode_step_error_envelope(
                        "DEADLINE_PASSED_BEFORE_ATTEMPT",
                        None,
                        None,
                    ),
                    ended_at: Some(t1),
                    cancel_cause: None,
                    deadline_cause: Some(DeadlineCause::DeadlinePassedBeforeAttempt),
                },
            ),
            (
                2,
                UpstreamStepOutcome::Cancelled {
                    node_id: "cancel_me".to_owned(),
                    step_seq: 2,
                    ended_at: Some(t2),
                    cancel_cause: Some(CancelCause::StoppedByWorkflowCode),
                    deadline_cause: None,
                },
            ),
            (
                3,
                UpstreamStepOutcome::Failed {
                    error_envelope: encode_end_join_not_met_envelope(&detail),
                    ended_at: Some(t3),
                    cancel_cause: None,
                    deadline_cause: None,
                },
            ),
        ]);
        let bindings = [
            NodeInputBinding::NodeOutcome {
                field: "expired".to_owned(),
                source_step_seq: 1,
            },
            NodeInputBinding::NodeOutcome {
                field: "cancelled".to_owned(),
                source_step_seq: 2,
            },
            NodeInputBinding::NodeOutcome {
                field: "join_not_met".to_owned(),
                source_step_seq: 3,
            },
        ];

        let assembled =
            assemble_step_input(None, &bindings, &outcomes, 1_048_576, no_codec_encoding())
                .unwrap();
        assert_eq!(assembled[0], CODEC_HEADER_PLAIN);
        let parsed: serde_json::Value = serde_json::from_slice(&assembled[1..]).unwrap();
        assert_eq!(parsed["expired"]["kind"], "err");
        assert_eq!(parsed["expired"]["code"], "DEADLINE_PASSED_BEFORE_ATTEMPT");
        assert_eq!(
            parsed["expired"]["ended_at"],
            t1.to_rfc3339_opts(SecondsFormat::Micros, true)
        );
        assert_eq!(parsed["expired"]["cancel_cause"], serde_json::Value::Null);
        assert_eq!(
            parsed["expired"]["deadline_cause"],
            "DEADLINE_PASSED_BEFORE_ATTEMPT"
        );

        assert_eq!(parsed["cancelled"]["kind"], "cancelled");
        assert_eq!(
            parsed["cancelled"]["ended_at"],
            t2.to_rfc3339_opts(SecondsFormat::Micros, true)
        );
        assert_eq!(
            parsed["cancelled"]["cancel_cause"],
            "STOPPED_BY_WORKFLOW_CODE"
        );
        assert_eq!(
            parsed["cancelled"]["deadline_cause"],
            serde_json::Value::Null
        );

        assert_eq!(parsed["join_not_met"]["kind"], "err");
        assert_eq!(parsed["join_not_met"]["code"], "END_JOIN_NOT_MET");
        assert_eq!(
            parsed["join_not_met"]["ended_at"],
            t3.to_rfc3339_opts(SecondsFormat::Micros, true)
        );
        assert_eq!(
            parsed["join_not_met"]["cancel_cause"],
            serde_json::Value::Null
        );
        assert_eq!(
            parsed["join_not_met"]["deadline_cause"],
            serde_json::Value::Null
        );

        let mut custom_static = vec![CODEC_HEADER_CUSTOM];
        custom_static.extend_from_slice(b"ciphertext");
        let opaque = assemble_step_input(
            Some(&custom_static),
            &bindings,
            &outcomes,
            1_048_576,
            no_codec_encoding(),
        )
        .unwrap();
        assert!(is_opaque_input_bag(&opaque));
        let bag = decode_opaque_input_bag(&opaque).unwrap();
        assert_eq!(bag.fields[0].entries[0], outcomes[&1]);
        assert_eq!(bag.fields[1].entries[0], outcomes[&2]);
        assert_eq!(bag.fields[2].entries[0], outcomes[&3]);
    }
    #[test]
    fn a_released_node_outcome_carries_its_child_run_and_release_time_in_both_forms() {
        let released_at = DateTime::from_timestamp_micros(1_700_000_003_000_007).expect("time");
        let child_run = Uuid::from_u128(0x5eed);
        let outcomes = HashMap::from([(
            1,
            UpstreamStepOutcome::Released {
                node_id: "child".to_owned(),
                step_seq: 1,
                child_run,
                released_at,
            },
        )]);
        let bindings = [NodeInputBinding::NodeOutcome {
            field: "child".to_owned(),
            source_step_seq: 1,
        }];

        let assembled =
            assemble_step_input(None, &bindings, &outcomes, 1_048_576, no_codec_encoding())
                .unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&assembled[1..]).unwrap();
        assert_eq!(parsed["child"]["kind"], "released");
        assert_eq!(parsed["child"]["child_run"], child_run.to_string());
        assert_eq!(
            parsed["child"]["released_at"],
            released_at.to_rfc3339_opts(SecondsFormat::Micros, true)
        );

        let mut custom_static = vec![CODEC_HEADER_CUSTOM];
        custom_static.extend_from_slice(b"ciphertext");
        let opaque = assemble_step_input(
            Some(&custom_static),
            &bindings,
            &outcomes,
            1_048_576,
            no_codec_encoding(),
        )
        .unwrap();
        let bag = decode_opaque_input_bag(&opaque).unwrap();
        assert_eq!(bag.fields[0].entries[0], outcomes[&1]);
    }

    struct RoleFramedCodec;

    impl ValueCodec for RoleFramedCodec {
        fn encode(&self, data: &[u8], context: &CodecContext) -> Vec<u8> {
            let mut out = context.role.as_str().as_bytes().to_vec();
            out.push(b':');
            out.extend_from_slice(data);
            out
        }

        fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>> {
            let prefix = format!("{}:", context.role.as_str());
            data.strip_prefix(prefix.as_bytes()).map(<[u8]>::to_vec)
        }
    }

    #[test]
    fn a_whole_value_binding_plain_value_is_the_node_input_verbatim() {
        let plain = vec![CODEC_HEADER_PLAIN, b'4', b'2'];
        let outcomes = HashMap::from([(
            1,
            UpstreamStepOutcome::Succeeded {
                stored_value: plain.clone(),
            },
        )]);
        let bindings = [NodeInputBinding::NodeValue {
            field: String::new(),
            source_step_seq: 1,
        }];
        let assembled =
            assemble_step_input(None, &bindings, &outcomes, 1_048_576, no_codec_encoding())
                .unwrap();
        assert_eq!(assembled, plain);
        let refused = assemble_step_input(
            Some(&plain),
            &bindings,
            &outcomes,
            1_048_576,
            no_codec_encoding(),
        )
        .unwrap_err();
        assert!(matches!(refused, ArgsMergeError::InvalidPlainJson { .. }));
        let refused = assemble_step_input(
            None,
            &[
                NodeInputBinding::NodeValue {
                    field: String::new(),
                    source_step_seq: 1,
                },
                NodeInputBinding::NodeValue {
                    field: "other".to_owned(),
                    source_step_seq: 1,
                },
            ],
            &outcomes,
            1_048_576,
            no_codec_encoding(),
        )
        .unwrap_err();
        assert!(matches!(refused, ArgsMergeError::InvalidPlainJson { .. }));
    }

    /// A whole-value binding decodes the upstream result for its own role
    /// (`Output`) and encodes the node input again for `Input`; a codec whose
    /// key includes the role therefore reads the input under the target role.
    #[test]
    fn a_whole_value_binding_reencodes_the_plain_value_for_the_input_role() {
        let codec = RoleFramedCodec;
        let root = CodecRoot::workflow_run(Uuid::from_u128(0x42));
        let upstream = encode_stored_bytes(
            Some(&codec),
            b"42",
            &CodecContext::new(CodecRole::Output, root),
            None,
        )
        .expect("the upstream result");
        let outcomes = HashMap::from([(
            1,
            UpstreamStepOutcome::Succeeded {
                stored_value: upstream.clone(),
            },
        )]);
        let bindings = [NodeInputBinding::NodeValue {
            field: String::new(),
            source_step_seq: 1,
        }];
        let assembled = assemble_step_input(
            None,
            &bindings,
            &outcomes,
            1_048_576,
            StepInputEncoding {
                codec: Some(&codec),
                target_root: root,
                upstream_role: CodecRole::Output,
            },
        )
        .expect("the role-framed whole value assembles");
        let expected = encode_stored_bytes(
            Some(&codec),
            b"42",
            &CodecContext::new(CodecRole::Input, root),
            None,
        )
        .expect("the input-role value");
        assert_eq!(assembled, expected);
        assert_ne!(assembled, upstream, "the output bytes are not copied");
    }

    #[test]
    fn a_whole_value_binding_reencodes_a_signal_payload_for_the_input_role() {
        let codec = RoleFramedCodec;
        let root = CodecRoot::workflow_run(Uuid::from_u128(0x43));
        let upstream = encode_stored_bytes(
            Some(&codec),
            br#"{"tenant":"acme"}"#,
            &CodecContext::new(CodecRole::SignalPayload, root),
            None,
        )
        .expect("the signal payload");
        let outcomes = HashMap::from([(
            1,
            UpstreamStepOutcome::Succeeded {
                stored_value: upstream.clone(),
            },
        )]);
        let bindings = [NodeInputBinding::NodeValue {
            field: String::new(),
            source_step_seq: 1,
        }];
        let assembled = assemble_step_input(
            None,
            &bindings,
            &outcomes,
            1_048_576,
            StepInputEncoding {
                codec: Some(&codec),
                target_root: root,
                upstream_role: CodecRole::SignalPayload,
            },
        )
        .expect("the signal-payload whole value assembles");
        let expected = encode_stored_bytes(
            Some(&codec),
            br#"{"tenant":"acme"}"#,
            &CodecContext::new(CodecRole::Input, root),
            None,
        )
        .expect("the input-role value");
        assert_eq!(assembled, expected);
        assert_ne!(
            assembled, upstream,
            "the signal payload bytes are not copied"
        );
    }

    #[test]
    fn a_whole_value_binding_refuses_duplicate_object_keys() {
        let mut upstream = vec![CODEC_HEADER_PLAIN];
        upstream.extend_from_slice(br#"{"tenant":"a","tenant":"b"}"#);
        let outcomes = HashMap::from([(
            1,
            UpstreamStepOutcome::Succeeded {
                stored_value: upstream,
            },
        )]);
        let bindings = [NodeInputBinding::NodeValue {
            field: String::new(),
            source_step_seq: 1,
        }];
        let refused = assemble_step_input_with_plain(
            None,
            &bindings,
            &outcomes,
            1_048_576,
            no_codec_encoding(),
        )
        .expect_err("duplicate keys must be refused");
        assert!(
            matches!(&refused, ArgsMergeError::InvalidPlainJson { reason } if reason.contains("repeats the key")),
            "unexpected error: {refused:?}"
        );
    }
}
