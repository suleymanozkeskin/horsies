//! The stored input of a graph node, made from its stored parts, and the step
//! error envelopes of graph workflows.
//!
//! Design invariants:
//! - The parts of a node input are its static input, the values of upstream
//!   steps and the data of upstream errors (`node.value()`, `values_of(...)`,
//!   `node.outcome()`, `outcomes_of(...)`, `join_outcomes_of(...)`). Each part
//!   is decoded under the codec role and the tree root that wrote it.
//! - The input is encoded once, for the `Input` role of the node's tree: the
//!   one stored form of an input, which the claim of an attempt, the first
//!   wake-up of a child run and every read of an input decode.
//! - The plain JSON text of a part goes into the input byte for byte, never
//!   through `serde_json::Value`, so integers outside `i64`/`u64`, float
//!   formatting, and escapes survive.
//! - Step errors use a compact binary envelope (`"HSTE\x01"`) matching
//!   `perennial_end_task_run_batch` (`0004_task_functions.sql`) so `error_data`
//!   remains raw codec-framed bytes.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fmt;

use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::broker::step_value_home::HeldStepError;
use crate::broker::terminalization::stored_error_message;
use perennial_core_model::catalog::{CancelCause, DeadlineCause};
use perennial_core_model::core::bounded_values::MAX_BODY_BYTES;
use perennial_core_model::core::codec::{check_json_bytes, check_json_text, object_members};
use perennial_core_model::core::defaults::{END_JOIN_NOT_MET_CAP, STORED_VALUE_MAXIMUM};
use perennial_core_model::core::value_codec::{
    decode_stored_bytes, decode_stored_bytes_borrowed, encode_stored_bytes, CodecContext,
    CodecRole, CodecRoot, ValueCodec, ValueCodecError, CODEC_HEADER_CUSTOM, CODEC_HEADER_PLAIN,
    STORED_WRAPPER_MAXIMUM,
};

/// Binary magic + version header for step error envelopes (`"HSTE\x01"`),
/// matching the byte layout written by `perennial_end_task_run_batch`.
pub const STEP_ERROR_ENVELOPE_MAGIC: &[u8; 5] = b"HSTE\x01";

/// Binary magic header for `EndJoinNotMet` structured detail inside
/// `StepErrorEnvelope::data_stored` (stored as plain `0x00` JSON).
pub const END_JOIN_NOT_MET_CODE: &str = "END_JOIN_NOT_MET";

/// Outcome sentinel code for a skipped upstream graph node (`NodeSkipped`).
pub const NODE_SKIPPED_CODE: &str = "NODE_SKIPPED";

/// Outcome sentinel code for a cancelled upstream graph step.
pub const STEP_CANCELLED_CODE: &str = "STEP_CANCELLED";

/// Outcome sentinel code for a kept child workflow step (`ChildStepKeptRunning`).
pub const CHILD_STEP_KEPT_RUNNING_CODE: &str = "CHILD_STEP_KEPT_RUNNING";

/// JSON whitespace bytes per RFC 8259.
const JSON_WHITESPACE: [char; 4] = [' ', '\t', '\n', '\r'];

/// Errors returned while assembling step inputs, and while encoding or
/// decoding error envelopes.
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
    /// The plain text of a step input that a codec encodes passed the most bytes that a
    /// body gets, before every source was read.
    PlainInputTooLarge { at_least: usize, limit: usize },
    /// A stored value did not decode or encode with the app codec for its role.
    Codec(ValueCodecError),
    /// Malformed binary `StepErrorEnvelope`.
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
            Self::PlainInputTooLarge { at_least, limit } => write!(
                f,
                "plain step input of at least {at_least} bytes exceeds limit {limit}"
            ),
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
/// shared with `perennial_end_task_run_batch`.
///
/// The message gets the stored form of every error message
/// ([`stored_error_message`]), so the envelope and the attempt row of one
/// failure hold the same text, and a reader never meets a message over its
/// bound.
pub fn encode_step_error_envelope(
    code: &str,
    message: Option<&str>,
    data_stored: Option<&[u8]>,
) -> Vec<u8> {
    let code_bytes = code.as_bytes();
    let stored_message = message.map(stored_error_message);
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
        self.sources().to_vec()
    }

    /// The upstream steps of this binding, in order.
    pub fn sources(&self) -> &[i32] {
        match self {
            Self::NodeValue {
                source_step_seq, ..
            }
            | Self::NodeOutcome {
                source_step_seq, ..
            } => std::slice::from_ref(source_step_seq),
            Self::ValuesOf {
                source_step_seqs, ..
            }
            | Self::OutcomesOf {
                source_step_seqs, ..
            }
            | Self::JoinOutcomesOf {
                source_step_seqs, ..
            } => source_step_seqs,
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

    /// Whether the field of this binding takes a list.
    const fn is_list(&self) -> bool {
        match self {
            Self::ValuesOf { .. } | Self::OutcomesOf { .. } | Self::JoinOutcomesOf { .. } => true,
            Self::NodeValue { .. } | Self::NodeOutcome { .. } => false,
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
#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
enum UpstreamStepOutcome {
    /// Upstream step succeeded; `stored_value` is its value as stored (the
    /// 1-byte codec header and the payload), encoded under `role`.
    Succeeded {
        stored_value: Vec<u8>,
        role: CodecRole,
    },
    /// Upstream step failed with this stored error.
    Failed {
        error: HeldStepError,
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
    /// Upstream child workflow step was kept running (`ChildStepKeptRunning`): the
    /// parent ended and the child run keeps running.
    KeptRunning {
        node_id: String,
        step_seq: i32,
        child_run: Uuid,
        parent_ended_at: DateTime<Utc>,
    },
    /// Upstream join member has not ended yet at `input_rank_bound`.
    NotEnded { node_id: String, step_seq: i32 },
}

/// Plain JSON `null` (`0x00 || "null"`) as a static stored-value slice.
pub const fn plain_null_stored() -> &'static [u8] {
    b"\x00null"
}

/// Borrowed view of an upstream step outcome for zero-copy input assembly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpstreamOutcomeRef<'a> {
    Succeeded {
        stored_value: &'a [u8],
        role: CodecRole,
    },
    Failed {
        error: &'a HeldStepError,
        ended_at: Option<DateTime<Utc>>,
        cancel_cause: Option<CancelCause>,
        deadline_cause: Option<DeadlineCause>,
    },
    Skipped {
        node_id: &'a str,
        step_seq: i32,
    },
    Cancelled {
        node_id: &'a str,
        step_seq: i32,
        ended_at: Option<DateTime<Utc>>,
        cancel_cause: Option<CancelCause>,
        deadline_cause: Option<DeadlineCause>,
    },
    KeptRunning {
        node_id: &'a str,
        step_seq: i32,
        child_run: Uuid,
        parent_ended_at: DateTime<Utc>,
    },
    NotEnded {
        node_id: &'a str,
        step_seq: i32,
    },
}

#[cfg(test)]
impl UpstreamStepOutcome {
    /// Borrows this outcome without copying its stored bytes or node id.
    fn as_ref(&self) -> UpstreamOutcomeRef<'_> {
        match self {
            Self::Succeeded { stored_value, role } => UpstreamOutcomeRef::Succeeded {
                stored_value: stored_value.as_slice(),
                role: *role,
            },
            Self::Failed {
                error,
                ended_at,
                cancel_cause,
                deadline_cause,
            } => UpstreamOutcomeRef::Failed {
                error,
                ended_at: *ended_at,
                cancel_cause: *cancel_cause,
                deadline_cause: *deadline_cause,
            },
            Self::Skipped { node_id, step_seq } => UpstreamOutcomeRef::Skipped {
                node_id: node_id.as_str(),
                step_seq: *step_seq,
            },
            Self::Cancelled {
                node_id,
                step_seq,
                ended_at,
                cancel_cause,
                deadline_cause,
            } => UpstreamOutcomeRef::Cancelled {
                node_id: node_id.as_str(),
                step_seq: *step_seq,
                ended_at: *ended_at,
                cancel_cause: *cancel_cause,
                deadline_cause: *deadline_cause,
            },
            Self::KeptRunning {
                node_id,
                step_seq,
                child_run,
                parent_ended_at,
            } => UpstreamOutcomeRef::KeptRunning {
                node_id: node_id.as_str(),
                step_seq: *step_seq,
                child_run: *child_run,
                parent_ended_at: *parent_ended_at,
            },
            Self::NotEnded { node_id, step_seq } => UpstreamOutcomeRef::NotEnded {
                node_id: node_id.as_str(),
                step_seq: *step_seq,
            },
        }
    }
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

// ---------------------------------------------------------------------------
// Core step input assembler
// ---------------------------------------------------------------------------

/// The plain text of the input of a node with no static input and no binding.
const EMPTY_INPUT: &[u8] = b"{}";

/// The app codec of a node input and the root of the node's run tree: every
/// part of the input is decoded, and the input is encoded, under that root.
#[derive(Clone, Copy)]
pub struct StepInputEncoding<'a> {
    pub codec: Option<&'a dyn ValueCodec>,
    pub tree_root: CodecRoot,
}

impl StepInputEncoding<'_> {
    /// The context of a value of the tree that is stored under `role`.
    const fn context(&self, role: CodecRole) -> CodecContext {
        CodecContext::new(role, self.tree_root)
    }
}

/// The text around the plain value of a succeeded step in its typed outcome.
const OK_OUTCOME_PREFIX: &[u8] = br#"{"kind":"ok","value":"#;
const OK_OUTCOME_SUFFIX: &[u8] = b"}";

/// The most bytes of plain input that a codec encodes for one node: what the frame that
/// gives the input to its body holds.
const PLAIN_INPUT_MAXIMUM: usize = MAX_BODY_BYTES as usize;

/// The stored input of a node, and its plain text when one source gives the whole of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredStepInput {
    pub stored: Vec<u8>,
    /// The plain JSON text of a whole-value input, so the read of a run limit key does not
    /// decode the stored input again. `None` for every other input.
    pub whole_value: Option<Vec<u8>>,
}

/// The stored input of a node with no binding: its static input, or `{}`.
///
/// Errors: as [`encode_static_input`].
pub fn step_input_without_bindings(
    static_input: Option<&[u8]>,
    max_stored_bytes: usize,
    encoding: StepInputEncoding<'_>,
) -> Result<StoredStepInput, ArgsMergeError> {
    let limit = max_stored_bytes.min(STORED_VALUE_MAXIMUM);
    let stored = match static_input {
        Some(static_input) => encode_static_input(static_input, limit, encoding)?,
        None => encode_input(EMPTY_INPUT, limit, encoding)?,
    };
    Ok(StoredStepInput {
        stored,
        whole_value: None,
    })
}

/// Writes the input of a node from its static input and its bindings, one source at a
/// time in the order of the bindings, so the caller holds only the source that it writes.
///
/// The input is encoded once, for the `Input` role of the tree. The text in memory is
/// bounded:
/// - Without a codec the stored input is the plain text and one byte. From the source that
///   takes it above the stored value limit, the writer counts and keeps no text
///   ([`Self::counts_only`]). [`Self::finish`] then gives the exact size.
/// - With a codec the stored size is known only after the encoding. The writer refuses a
///   plain text above [`PLAIN_INPUT_MAXIMUM`] at the source that passes it.
pub struct StepInputWriter<'a> {
    bindings: &'a [NodeInputBinding],
    encoding: StepInputEncoding<'a>,
    stored_limit: usize,
    /// The most plain bytes that a codec encodes: [`PLAIN_INPUT_MAXIMUM`].
    plain_maximum: usize,
    text: InputText,
    /// The binding of the next source, and the place of the source in it.
    next: (usize, usize),
}

enum InputText {
    /// One source gives the whole input.
    WholeValue(Option<Vec<u8>>),
    Fields(ObjectText),
}

impl<'a> StepInputWriter<'a> {
    /// The writer of the input of a node with `bindings`, stored in at most
    /// `max_stored_bytes`. `known_plain_bytes` is the least size of the values that the
    /// sources give: without a codec, a size above the limit makes the writer count from
    /// the start.
    ///
    /// Errors: [`ArgsMergeError::InvalidPlainJson`] for a whole-value binding beside
    /// another part and for a static input that is no JSON object;
    /// [`ArgsMergeError::DuplicateField`] for a field that two parts give;
    /// [`ArgsMergeError::Codec`] for a static input that does not decode.
    pub fn new(
        static_input: Option<&[u8]>,
        bindings: &'a [NodeInputBinding],
        max_stored_bytes: usize,
        encoding: StepInputEncoding<'a>,
        known_plain_bytes: usize,
    ) -> Result<Self, ArgsMergeError> {
        // A binding with an empty field is the whole input of the node.
        let text = if bindings.iter().any(|binding| binding.field().is_empty()) {
            require_one_whole_value(static_input, bindings)?;
            InputText::WholeValue(None)
        } else {
            InputText::Fields(object_of_static_input(static_input, encoding)?)
        };
        let mut writer = Self {
            bindings,
            encoding,
            stored_limit: max_stored_bytes.min(STORED_VALUE_MAXIMUM),
            plain_maximum: PLAIN_INPUT_MAXIMUM,
            text,
            next: (0, 0),
        };
        writer.count_above_the_limit(known_plain_bytes);
        writer.open_next_binding()?;
        Ok(writer)
    }

    /// The source that [`Self::write`] takes next; `None` when the input has every source.
    pub fn next_source(&self) -> Option<i32> {
        let (binding, place) = self.next;
        self.bindings.get(binding)?.sources().get(place).copied()
    }

    /// The sources that are not written yet, in the order of their use. A step that two
    /// bindings name comes twice.
    pub fn sources_left(&self) -> impl Iterator<Item = i32> + '_ {
        let (binding, place) = self.next;
        self.bindings
            .iter()
            .skip(binding)
            .flat_map(|binding| binding.sources())
            .skip(place)
            .copied()
    }

    /// Whether the input is above its limit already, so the writer needs only the size of
    /// each plain value that is left ([`Self::pass_over`]).
    pub fn counts_only(&self) -> bool {
        match &self.text {
            InputText::WholeValue(_) => false,
            InputText::Fields(object) => object.keeps == Keeps::OnlyTheSize,
        }
    }

    /// Writes the next source, whose outcome is `outcome`; `None` for a step with none.
    ///
    /// Errors: [`ArgsMergeError::MissingOutcome`];
    /// [`ArgsMergeError::ValueBindingNotSucceeded`] for a value of a step that did not
    /// succeed; [`ArgsMergeError::Codec`] for a value that does not decode;
    /// [`ArgsMergeError::InvalidPlainJson`] for one that is no JSON text;
    /// [`ArgsMergeError::PlainInputTooLarge`]; [`ArgsMergeError::DuplicateField`] for the
    /// field of the next binding.
    ///
    /// Panics: the input has every source.
    pub fn write(&mut self, outcome: Option<UpstreamOutcomeRef<'_>>) -> Result<(), ArgsMergeError> {
        let (binding, source) = self.binding_of_next_source();
        let field = binding.field();
        let outcome = outcome.ok_or_else(|| ArgsMergeError::MissingOutcome {
            field: field.to_owned(),
            source_step_seq: source,
        })?;
        let encoding = self.encoding;
        match &mut self.text {
            InputText::WholeValue(plain) => {
                *plain = Some(whole_value_text(outcome, field, source, encoding)?);
            }
            InputText::Fields(object) if binding.requires_succeeded() => {
                let (stored, role) = succeeded_value(outcome, field, source)?;
                object
                    .text
                    .extend_from_slice(&plain_part(stored, role, encoding)?);
            }
            InputText::Fields(object) => {
                write_plain_outcome_json(&mut object.text, outcome, encoding)?;
            }
        }
        self.close_source()
    }

    /// Counts the next source, a succeeded step whose plain value has `plain_bytes`.
    ///
    /// Errors: [`ArgsMergeError::DuplicateField`] for the field of the next binding.
    ///
    /// Panics: the writer keeps its text ([`Self::counts_only`]), or the input has every
    /// source.
    pub fn pass_over(&mut self, plain_bytes: usize) -> Result<(), ArgsMergeError> {
        assert!(self.counts_only(), "a source of a kept input is written");
        let (binding, _source) = self.binding_of_next_source();
        let around = match binding.requires_succeeded() {
            true => 0,
            false => OK_OUTCOME_PREFIX.len() + OK_OUTCOME_SUFFIX.len(),
        };
        match &mut self.text {
            InputText::WholeValue(_) => {}
            InputText::Fields(object) => object.counted += plain_bytes + around,
        }
        self.close_source()
    }

    /// The stored input.
    ///
    /// Errors: [`ArgsMergeError::InputTooLarge`] above the stored value limit;
    /// [`ArgsMergeError::PlainInputTooLarge`]; [`ArgsMergeError::Codec`] when the codec does
    /// not encode it.
    ///
    /// Panics: a source is not written.
    pub fn finish(self) -> Result<StoredStepInput, ArgsMergeError> {
        assert!(self.next_source().is_none(), "every source is written");
        let (limit, encoding) = (self.stored_limit, self.encoding);
        match self.text {
            InputText::WholeValue(plain) => {
                let plain = plain.unwrap_or_else(|| panic!("a whole value has one source"));
                let stored = encode_input(&plain, limit, encoding)?;
                Ok(StoredStepInput {
                    stored,
                    whole_value: Some(plain),
                })
            }
            InputText::Fields(mut object) => {
                object.text.push(b'}');
                require_plain_size(encoding, object.size(), self.plain_maximum)?;
                match object.keeps {
                    Keeps::TheText => Ok(StoredStepInput {
                        stored: encode_input(&object.text, limit, encoding)?,
                        whole_value: None,
                    }),
                    Keeps::OnlyTheSize => Err(ArgsMergeError::InputTooLarge {
                        actual: stored_bytes_of_plain(object.size()),
                        limit,
                    }),
                }
            }
        }
    }

    fn binding_of_next_source(&self) -> (&'a NodeInputBinding, i32) {
        let (binding, _place) = self.next;
        match (self.bindings.get(binding), self.next_source()) {
            (Some(binding), Some(source)) => (binding, source),
            (Some(_) | None, Some(_) | None) => panic!("the input has every source"),
        }
    }

    /// Ends the source that was written, and opens the place of the next one.
    fn close_source(&mut self) -> Result<(), ArgsMergeError> {
        let (binding, _source) = self.binding_of_next_source();
        self.next.1 += 1;
        if self.next.1 < binding.sources().len() {
            self.push(b',');
        } else {
            if binding.is_list() {
                self.push(b']');
            }
            self.next = (self.next.0 + 1, 0);
            self.open_next_binding()?;
        }
        let size = self.size();
        require_plain_size(self.encoding, size, self.plain_maximum)?;
        self.count_above_the_limit(size);
        Ok(())
    }

    /// Opens the field of the next binding with a source. The list of a binding with no
    /// source is written at once.
    fn open_next_binding(&mut self) -> Result<(), ArgsMergeError> {
        let InputText::Fields(object) = &mut self.text else {
            return Ok(());
        };
        while let Some(binding) = self.bindings.get(self.next.0) {
            let text = object.member(binding.field())?;
            if binding.is_list() {
                text.push(b'[');
            }
            if !binding.sources().is_empty() {
                break;
            }
            text.push(b']');
            self.next.0 += 1;
        }
        Ok(())
    }

    fn push(&mut self, byte: u8) {
        match &mut self.text {
            InputText::WholeValue(_) => {}
            InputText::Fields(object) => object.text.push(byte),
        }
    }

    fn size(&self) -> usize {
        match &self.text {
            InputText::WholeValue(plain) => plain.as_ref().map_or(0, Vec::len),
            InputText::Fields(object) => object.size(),
        }
    }

    /// Without a codec, keeps no text from here when `plain_bytes` do not fit.
    fn count_above_the_limit(&mut self, plain_bytes: usize) {
        let fits = stored_bytes_of_plain(plain_bytes) <= self.stored_limit;
        match &mut self.text {
            InputText::Fields(object)
                if self.encoding.codec.is_none()
                    && (object.keeps == Keeps::OnlyTheSize || !fits) =>
            {
                object.keep_only_the_size();
            }
            InputText::Fields(_) | InputText::WholeValue(_) => {}
        }
    }
}

/// Refuses a plain text of `size` bytes above `maximum` that a codec encodes. Without a
/// codec the stored value limit bounds the text. Pure.
///
/// Errors: [`ArgsMergeError::PlainInputTooLarge`].
fn require_plain_size(
    encoding: StepInputEncoding<'_>,
    size: usize,
    maximum: usize,
) -> Result<(), ArgsMergeError> {
    match encoding.codec {
        Some(_) if size > maximum => Err(ArgsMergeError::PlainInputTooLarge {
            at_least: size,
            limit: maximum,
        }),
        Some(_) | None => Ok(()),
    }
}

/// The stored size of a plain text of `plain_bytes` without a codec: its header and itself.
const fn stored_bytes_of_plain(plain_bytes: usize) -> usize {
    plain_bytes.saturating_add(1)
}

/// The text of the members of the static input of a node with bindings.
///
/// Errors: the errors of [`write_static_members`]; [`ArgsMergeError::Codec`] for a static
/// input that does not decode.
fn object_of_static_input(
    static_input: Option<&[u8]>,
    encoding: StepInputEncoding<'_>,
) -> Result<ObjectText, ArgsMergeError> {
    let mut object = ObjectText::new();
    if let Some(stored) = static_input {
        let context = encoding.context(CodecRole::Input);
        let plain = decode_stored_bytes_borrowed(encoding.codec, stored, &context)
            .map_err(ArgsMergeError::Codec)?;
        write_static_members(&mut object, &plain)?;
    }
    Ok(object)
}

/// The static input `static_input` of a node in its stored form, in at most
/// `limit` bytes: encoded for the `Input` role of the tree. A static input that
/// the codec encoded already keeps its bytes: they are of this role and tree.
///
/// Errors: [`ArgsMergeError::InputTooLarge`] above `limit`;
/// [`ArgsMergeError::Codec`] when the codec does not encode it;
/// [`ArgsMergeError::InvalidCodecHeader`] for bytes that are no stored value.
pub(crate) fn encode_static_input(
    static_input: &[u8],
    limit: usize,
    encoding: StepInputEncoding<'_>,
) -> Result<Vec<u8>, ArgsMergeError> {
    match static_input.split_first() {
        Some((&CODEC_HEADER_PLAIN, plain)) => encode_input(plain, limit, encoding),
        Some((&CODEC_HEADER_CUSTOM, _)) if static_input.len() > limit => {
            Err(ArgsMergeError::InputTooLarge {
                actual: static_input.len(),
                limit,
            })
        }
        Some((&CODEC_HEADER_CUSTOM, _)) => Ok(static_input.to_vec()),
        Some((&header, _)) => Err(ArgsMergeError::InvalidCodecHeader {
            header: Some(header),
        }),
        None => Err(ArgsMergeError::InvalidCodecHeader { header: None }),
    }
}

/// The plain input `plain` in its stored form, in at most `limit` bytes:
/// encoded for the `Input` role of the tree.
///
/// Errors: [`ArgsMergeError::InputTooLarge`] above `limit`;
/// [`ArgsMergeError::Codec`] when the codec does not encode it.
fn encode_input(
    plain: &[u8],
    limit: usize,
    encoding: StepInputEncoding<'_>,
) -> Result<Vec<u8>, ArgsMergeError> {
    let context = encoding.context(CodecRole::Input);
    encode_stored_bytes(encoding.codec, plain, &context, Some(limit)).map_err(|error| match error {
        ValueCodecError::StoredSizeExceeded { actual, limit, .. } => {
            ArgsMergeError::InputTooLarge { actual, limit }
        }
        other @ (ValueCodecError::KeyTextTooLong { .. }
        | ValueCodecError::RecordedValueTooLarge { .. }
        | ValueCodecError::CodecPanicked { .. }
        | ValueCodecError::CodecReturnedFailure { .. }
        | ValueCodecError::CodecMissingForEncodedValue { .. }
        | ValueCodecError::MalformedHeader { .. }
        | ValueCodecError::Erased(_)) => ArgsMergeError::Codec(other),
    })
}

/// Refuses a whole-value binding that is not the one part of the input of its node.
///
/// Errors: [`ArgsMergeError::InvalidPlainJson`]. Pure.
fn require_one_whole_value(
    static_input: Option<&[u8]>,
    bindings: &[NodeInputBinding],
) -> Result<(), ArgsMergeError> {
    let reason = match (static_input, bindings) {
        (None, [NodeInputBinding::NodeValue { .. }]) => return Ok(()),
        (None, [_]) => "a whole input binding must be a node value",
        (Some(_) | None, _) => "a whole input binding must be the only input of the node",
    };
    Err(ArgsMergeError::InvalidPlainJson {
        reason: reason.to_owned(),
    })
}

/// The plain text of an input that is the value of the step `source_step_seq`.
///
/// Errors: [`ArgsMergeError::InvalidPlainJson`] for a value that is not one strict JSON
/// text; [`ArgsMergeError::Codec`] for a value that does not decode; the errors of
/// [`succeeded_value`].
fn whole_value_text(
    outcome: UpstreamOutcomeRef<'_>,
    field: &str,
    source_step_seq: i32,
    encoding: StepInputEncoding<'_>,
) -> Result<Vec<u8>, ArgsMergeError> {
    let (stored, role) = succeeded_value(outcome, field, source_step_seq)?;
    let plain = decode_stored_bytes(encoding.codec, stored, &encoding.context(role))
        .map_err(ArgsMergeError::Codec)?;
    require_strict_json(&plain)?;
    Ok(plain)
}

/// Whether an [`ObjectText`] keeps its text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Keeps {
    TheText,
    /// The text is dropped after each source; its size is counted.
    OnlyTheSize,
}

/// The text of a JSON object that grows by its members: each name once.
struct ObjectText {
    text: Vec<u8>,
    /// The bytes that were counted and are not in `text`.
    counted: usize,
    keeps: Keeps,
    names: HashSet<String>,
}

impl ObjectText {
    fn new() -> Self {
        Self {
            text: vec![b'{'],
            counted: 0,
            keeps: Keeps::TheText,
            names: HashSet::new(),
        }
    }

    /// Adds the member `name` and gives the text of the object: the caller
    /// adds the JSON text of the member's value to its end.
    ///
    /// Errors: [`ArgsMergeError::DuplicateField`] for a name that the object
    /// has already.
    fn member(&mut self, name: &str) -> Result<&mut Vec<u8>, ArgsMergeError> {
        let follows_a_member = !self.names.is_empty();
        if !self.names.insert(name.to_owned()) {
            return Err(ArgsMergeError::DuplicateField {
                field: name.to_owned(),
            });
        }
        if follows_a_member {
            self.text.push(b',');
        }
        write_json_string(&mut self.text, name);
        self.text.push(b':');
        Ok(&mut self.text)
    }

    fn size(&self) -> usize {
        self.counted.saturating_add(self.text.len())
    }

    /// Counts the text and frees its memory.
    fn keep_only_the_size(&mut self) {
        self.keeps = Keeps::OnlyTheSize;
        self.counted = self.size();
        self.text = Vec::new();
    }
}

/// The plain JSON text of the stored part `stored` of an input, decoded under
/// `role`.
///
/// The writer of a part with the plain header checked its text. The text that a
/// codec gives back is checked here: a codec with another key can give bytes
/// that are no JSON, and the input must stay one JSON text.
///
/// Errors: [`ArgsMergeError::Codec`] for a part that does not decode;
/// [`ArgsMergeError::InvalidPlainJson`] for a decoded text that is not one
/// strict JSON text.
fn plain_part<'part>(
    stored: &'part [u8],
    role: CodecRole,
    encoding: StepInputEncoding<'_>,
) -> Result<Cow<'part, [u8]>, ArgsMergeError> {
    match stored.split_first() {
        Some((&CODEC_HEADER_PLAIN, plain)) if !plain.is_empty() => Ok(Cow::Borrowed(plain)),
        Some(_) | None => {
            let plain = decode_stored_bytes(encoding.codec, stored, &encoding.context(role))
                .map_err(ArgsMergeError::Codec)?;
            require_strict_json(&plain)?;
            Ok(Cow::Owned(plain))
        }
    }
}

/// Refuses a text that is not one strict JSON text
/// ([`ArgsMergeError::InvalidPlainJson`]). Pure.
fn require_strict_json(plain: &[u8]) -> Result<(), ArgsMergeError> {
    check_json_bytes(plain).map_err(|refusal| ArgsMergeError::InvalidPlainJson {
        reason: refusal.to_string(),
    })
}

/// The stored value, with its codec role, of the source step `source_step_seq`
/// that the value binding of `field` names.
///
/// Errors: [`ArgsMergeError::ValueBindingNotSucceeded`] for a step that did not
/// succeed. Pure.
fn succeeded_value<'outcome>(
    outcome: UpstreamOutcomeRef<'outcome>,
    field: &str,
    source_step_seq: i32,
) -> Result<(&'outcome [u8], CodecRole), ArgsMergeError> {
    match outcome {
        UpstreamOutcomeRef::Succeeded { stored_value, role } => Ok((stored_value, role)),
        UpstreamOutcomeRef::Failed { .. }
        | UpstreamOutcomeRef::Skipped { .. }
        | UpstreamOutcomeRef::Cancelled { .. }
        | UpstreamOutcomeRef::KeptRunning { .. }
        | UpstreamOutcomeRef::NotEnded { .. } => Err(ArgsMergeError::ValueBindingNotSucceeded {
            field: field.to_owned(),
            source_step_seq,
        }),
    }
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

/// Writes the members of the plain static input `plain`, in their order.
///
/// Errors: [`ArgsMergeError::InvalidPlainJson`] for a text that is not one
/// strict JSON object.
fn write_static_members(object: &mut ObjectText, plain: &[u8]) -> Result<(), ArgsMergeError> {
    let text = std::str::from_utf8(plain).map_err(|_| ArgsMergeError::InvalidPlainJson {
        reason: "static input is not valid UTF-8".to_owned(),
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
    for (name, value) in members {
        object.member(&name)?.extend_from_slice(value.as_bytes());
    }
    Ok(())
}

/// Writes `outcome` as a plain JSON object with its `kind` and its facts; the
/// value of a succeeded step and the data of an error are decoded under their
/// roles.
///
/// Errors: the errors of [`plain_part`].
fn write_plain_outcome_json(
    out: &mut Vec<u8>,
    outcome: UpstreamOutcomeRef<'_>,
    encoding: StepInputEncoding<'_>,
) -> Result<(), ArgsMergeError> {
    match outcome {
        UpstreamOutcomeRef::Succeeded { stored_value, role } => {
            out.extend_from_slice(OK_OUTCOME_PREFIX);
            out.extend_from_slice(&plain_part(stored_value, role, encoding)?);
            out.extend_from_slice(OK_OUTCOME_SUFFIX);
        }
        UpstreamOutcomeRef::Failed {
            error,
            ended_at,
            cancel_cause,
            deadline_cause,
        } => {
            out.extend_from_slice(br#"{"kind":"err","code":"#);
            write_json_string(out, &error.code);
            out.extend_from_slice(br#","message":"#);
            match error.message.as_deref() {
                Some(msg) => write_json_string(out, msg),
                None => out.extend_from_slice(b"null"),
            }
            out.extend_from_slice(br#","data":"#);
            match error.data.as_deref() {
                Some(data) => {
                    out.extend_from_slice(&plain_part(data, CodecRole::ErrorData, encoding)?);
                }
                None => out.extend_from_slice(b"null"),
            }
            write_ended_facts_json(out, ended_at, cancel_cause, deadline_cause);
            out.push(b'}');
        }
        UpstreamOutcomeRef::Skipped { node_id, step_seq } => {
            out.extend_from_slice(br#"{"kind":"skipped","code":"#);
            write_json_string(out, NODE_SKIPPED_CODE);
            out.extend_from_slice(br#","node_id":"#);
            write_json_string(out, node_id);
            out.extend_from_slice(br#","step_seq":"#);
            out.extend_from_slice(step_seq.to_string().as_bytes());
            out.push(b'}');
        }
        UpstreamOutcomeRef::Cancelled {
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
            write_ended_facts_json(out, ended_at, cancel_cause, deadline_cause);
            out.push(b'}');
        }
        UpstreamOutcomeRef::KeptRunning {
            node_id,
            step_seq,
            child_run,
            parent_ended_at,
        } => {
            out.extend_from_slice(br#"{"kind":"kept_running","code":"#);
            write_json_string(out, CHILD_STEP_KEPT_RUNNING_CODE);
            out.extend_from_slice(br#","node_id":"#);
            write_json_string(out, node_id);
            out.extend_from_slice(br#","step_seq":"#);
            out.extend_from_slice(step_seq.to_string().as_bytes());
            out.extend_from_slice(br#","child_run":"#);
            write_json_string(out, &child_run.to_string());
            out.extend_from_slice(br#","parent_ended_at":"#);
            write_json_string(
                out,
                &parent_ended_at.to_rfc3339_opts(SecondsFormat::Micros, true),
            );
            out.push(b'}');
        }
        UpstreamOutcomeRef::NotEnded { node_id, step_seq } => {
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
    use perennial_core_model::core::defaults::ERROR_MESSAGE_MAXIMUM;

    fn no_codec_encoding() -> StepInputEncoding<'static> {
        StepInputEncoding {
            codec: None,
            tree_root: CodecRoot::workflow_run(Uuid::nil()),
        }
    }

    /// The stored input of a node whose sources have `outcomes`, and its whole value.
    fn assemble_step_input_with_plain(
        static_input: Option<&[u8]>,
        bindings: &[NodeInputBinding],
        outcomes: &HashMap<i32, UpstreamStepOutcome>,
        max_stored_bytes: usize,
        encoding: StepInputEncoding<'_>,
    ) -> Result<(Vec<u8>, Option<Vec<u8>>), ArgsMergeError> {
        let input = if bindings.is_empty() {
            step_input_without_bindings(static_input, max_stored_bytes, encoding)?
        } else {
            let mut writer =
                StepInputWriter::new(static_input, bindings, max_stored_bytes, encoding, 0)?;
            while let Some(source) = writer.next_source() {
                writer.write(outcomes.get(&source).map(UpstreamStepOutcome::as_ref))?;
            }
            writer.finish()?
        };
        Ok((input.stored, input.whole_value))
    }

    fn assemble_step_input(
        static_input: Option<&[u8]>,
        bindings: &[NodeInputBinding],
        outcomes: &HashMap<i32, UpstreamStepOutcome>,
        max_stored_bytes: usize,
        encoding: StepInputEncoding<'_>,
    ) -> Result<Vec<u8>, ArgsMergeError> {
        assemble_step_input_with_plain(static_input, bindings, outcomes, max_stored_bytes, encoding)
            .map(|(stored, _plain)| stored)
    }

    /// Two values and a typed outcome of 11 plain bytes each, in an input that is one byte
    /// above its limit.
    #[test]
    fn an_input_above_its_limit_is_counted_to_its_exact_size_without_its_values() {
        let value = output(b"\x00\"123456789\"".to_vec());
        let outcomes = HashMap::from([(1, value.clone()), (2, value.clone()), (3, value)]);
        let bindings = [
            NodeInputBinding::ValuesOf {
                field: "all".to_owned(),
                source_step_seqs: vec![1, 2],
            },
            NodeInputBinding::NodeOutcome {
                field: "last".to_owned(),
                source_step_seq: 3,
            },
        ];
        let fits = assemble_step_input(None, &bindings, &outcomes, 1_024, no_codec_encoding())
            .expect("the input fits");
        let limit = fits.len() - 1;
        let too_large = ArgsMergeError::InputTooLarge {
            actual: fits.len(),
            limit,
        };
        let written = assemble_step_input(None, &bindings, &outcomes, limit, no_codec_encoding());
        assert_eq!(written, Err(too_large.clone()));

        let known_plain_bytes = limit;
        let mut writer = StepInputWriter::new(
            None,
            &bindings,
            limit,
            no_codec_encoding(),
            known_plain_bytes,
        )
        .expect("the writer");
        assert_eq!(writer.sources_left().collect::<Vec<_>>(), [1, 2, 3]);
        while writer.next_source().is_some() {
            assert!(writer.counts_only());
            writer.pass_over(11).expect("the size of one value");
        }
        assert_eq!(writer.finish(), Err(too_large));
    }

    /// The outcome of a step that returned the stored value `stored_value`.
    fn output(stored_value: Vec<u8>) -> UpstreamStepOutcome {
        UpstreamStepOutcome::Succeeded {
            stored_value,
            role: CodecRole::Output,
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
    fn a_step_error_envelope_holds_the_stored_form_of_a_message() {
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
        assert_eq!(message_of("a\0b"), "a\u{FFFD}b");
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
        let exact = encode_plain_json_bytes(r#"{"exact":18446744073709551616000}"#);
        let failed = HeldStepError::as_stored("UPSTREAM_FAIL", Some("bad input"), Some(exact));

        let mut outcomes = HashMap::new();
        outcomes.insert(1, output(big_int_stored));
        outcomes.insert(
            2,
            UpstreamStepOutcome::Failed {
                error: failed,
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
    fn rejects_field_collision_and_non_succeeded_value_binding() {
        let static_in = encode_plain_json_bytes(r#"{"x":1}"#);
        let mut outcomes = HashMap::new();
        outcomes.insert(1, output(encode_plain_json_bytes("42")));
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
        output(encode_plain_json_bytes(text))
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
    fn plain_outcome_json_carries_ended_at_and_causes() {
        let t1 = DateTime::from_timestamp_micros(1_700_000_000_123_456).expect("t1");
        let t2 = DateTime::from_timestamp_micros(1_700_000_001_654_321).expect("t2");
        let t3 = DateTime::from_timestamp_micros(1_700_000_002_000_000).expect("t3");

        let detail = EndJoinNotMetDetail::bounded(
            vec!["branch_a".to_owned()],
            Some("TASK_FAILED".to_owned()),
            Some("boom".to_owned()),
        );
        let stored = decode_step_error_envelope(&encode_end_join_not_met_envelope(&detail))
            .expect("the stored error of the child");
        let end_join_not_met = HeldStepError {
            code: stored.code,
            message: stored.message,
            data: stored.data_stored.map(Into::into),
        };
        let outcomes = HashMap::from([
            (
                1,
                UpstreamStepOutcome::Failed {
                    error: HeldStepError::as_stored("DEADLINE_PASSED_BEFORE_ATTEMPT", None, None),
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
                    error: end_join_not_met,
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
    }

    #[test]
    fn a_released_node_outcome_carries_its_child_run_and_release_time() {
        let parent_ended_at = DateTime::from_timestamp_micros(1_700_000_003_000_007).expect("time");
        let child_run = Uuid::from_u128(0x5eed);
        let outcomes = HashMap::from([(
            1,
            UpstreamStepOutcome::KeptRunning {
                node_id: "child".to_owned(),
                step_seq: 1,
                child_run,
                parent_ended_at,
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
        assert_eq!(parsed["child"]["kind"], "kept_running");
        assert_eq!(parsed["child"]["child_run"], child_run.to_string());
        assert_eq!(
            parsed["child"]["parent_ended_at"],
            parent_ended_at.to_rfc3339_opts(SecondsFormat::Micros, true)
        );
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
        let outcomes = HashMap::from([(1, output(plain.clone()))]);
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
        let outcomes = HashMap::from([(1, output(upstream.clone()))]);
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
                tree_root: root,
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
                role: CodecRole::SignalPayload,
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
                tree_root: root,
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
        let outcomes = HashMap::from([(1, output(upstream))]);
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

    /// A codec whose stored form says nothing about the size of the plain text.
    struct OneByteCodec;

    impl ValueCodec for OneByteCodec {
        fn encode(&self, _data: &[u8], _context: &CodecContext) -> Vec<u8> {
            vec![1]
        }

        fn decode(&self, _data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
            Some(b"\"123456789\"".to_vec())
        }
    }

    /// Each source has 11 plain bytes and 2 stored ones. The second one passes the plain
    /// maximum, and the third one is never asked for.
    #[test]
    fn a_codec_input_above_the_plain_maximum_is_refused_at_the_source_that_passes_it() {
        let bindings = [NodeInputBinding::ValuesOf {
            field: "all".to_owned(),
            source_step_seqs: vec![1, 2, 3],
        }];
        let encoding = StepInputEncoding {
            codec: Some(&OneByteCodec),
            tree_root: CodecRoot::workflow_run(Uuid::nil()),
        };
        let mut writer =
            StepInputWriter::new(None, &bindings, 1_024, encoding, 0).expect("the writer");
        writer.plain_maximum = 25;
        let value = UpstreamOutcomeRef::Succeeded {
            stored_value: &[CODEC_HEADER_CUSTOM, 1],
            role: CodecRole::Output,
        };
        writer.write(Some(value)).expect("the first value fits");
        assert!(!writer.counts_only(), "the stored size is not known");
        // `{"all":[` has 8 bytes; each value has 11 and its comma.
        let refused = ArgsMergeError::PlainInputTooLarge {
            at_least: 32,
            limit: 25,
        };
        assert_eq!(writer.write(Some(value)), Err(refused));
        assert_eq!(writer.next_source(), Some(3));
    }

    /// The whole text `{"all":["123456789"]}` has 21 bytes, and its last brace comes after
    /// the last source.
    #[test]
    fn the_last_brace_of_a_codec_input_counts_for_the_plain_maximum() {
        let bindings = [NodeInputBinding::ValuesOf {
            field: "all".to_owned(),
            source_step_seqs: vec![1],
        }];
        let encoding = StepInputEncoding {
            codec: Some(&OneByteCodec),
            tree_root: CodecRoot::workflow_run(Uuid::nil()),
        };
        let input_within = |plain_maximum: usize| {
            let mut writer = StepInputWriter::new(None, &bindings, 1_024, encoding, 0)?;
            writer.plain_maximum = plain_maximum;
            writer.write(Some(UpstreamOutcomeRef::Succeeded {
                stored_value: &[CODEC_HEADER_CUSTOM, 1],
                role: CodecRole::Output,
            }))?;
            writer.finish().map(|input| input.stored)
        };
        assert_eq!(input_within(21), Ok(vec![CODEC_HEADER_CUSTOM, 1]));
        let refused = ArgsMergeError::PlainInputTooLarge {
            at_least: 21,
            limit: 20,
        };
        assert_eq!(input_within(20), Err(refused));
    }

    /// A codec that gives back other bytes than it took, as a codec with
    /// another key can: they are no JSON.
    struct OtherKeyCodec;

    impl ValueCodec for OtherKeyCodec {
        fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
            data.to_vec()
        }

        fn decode(&self, _data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
            Some(br#"1,"added":2"#.to_vec())
        }
    }

    fn encoded_with(codec: &dyn ValueCodec) -> StepInputEncoding<'_> {
        StepInputEncoding {
            codec: Some(codec),
            tree_root: CodecRoot::workflow_run(Uuid::from_u128(0x44)),
        }
    }

    /// `plain` as the codec of `encoding` stores it under `role`.
    fn stored_under(encoding: StepInputEncoding<'_>, role: CodecRole, plain: &str) -> Vec<u8> {
        encode_stored_bytes(
            encoding.codec,
            plain.as_bytes(),
            &encoding.context(role),
            None,
        )
        .expect("the codec encodes")
    }

    /// The plain text of the stored input `stored`, as its readers decode it.
    fn input_text(encoding: StepInputEncoding<'_>, stored: &[u8]) -> String {
        let plain =
            decode_stored_bytes(encoding.codec, stored, &encoding.context(CodecRole::Input))
                .expect("the input decodes under the input role");
        String::from_utf8(plain).expect("the input is text")
    }

    /// Each part of an input has the role of its writer: the static input, an
    /// output, a signal payload and the data of an error. Each one is decoded
    /// under that role, its text goes into the input byte for byte, and the
    /// input is one value of the input role.
    #[test]
    fn each_part_of_an_input_is_decoded_under_its_role_and_the_input_is_encoded_once() {
        let encoding = encoded_with(&RoleFramedCodec);
        let big = r#"{"big":999999999999999999999999999999999999999}"#;
        let data = stored_under(encoding, CodecRole::ErrorData, r#"{"decline":"05"}"#);
        let failed = HeldStepError::as_stored("CARD_DECLINED", None, Some(data));
        let outcomes = HashMap::from([
            (1, output(stored_under(encoding, CodecRole::Output, big))),
            (
                2,
                UpstreamStepOutcome::Succeeded {
                    stored_value: stored_under(encoding, CodecRole::SignalPayload, "true"),
                    role: CodecRole::SignalPayload,
                },
            ),
            (
                3,
                UpstreamStepOutcome::Failed {
                    error: failed,
                    ended_at: None,
                    cancel_cause: None,
                    deadline_cause: None,
                },
            ),
            // A step with no codec-encoded value, as a sleep has.
            (4, succeeded("null")),
        ]);
        let bindings = [
            value_binding("value", 1),
            NodeInputBinding::ValuesOf {
                field: "values".to_owned(),
                source_step_seqs: vec![2, 1, 4],
            },
            NodeInputBinding::NodeOutcome {
                field: "outcome".to_owned(),
                source_step_seq: 3,
            },
            NodeInputBinding::JoinOutcomesOf {
                field: "outcomes".to_owned(),
                source_step_seqs: vec![2],
            },
        ];
        let static_input = stored_under(encoding, CodecRole::Input, r#"{"note":"kept"}"#);

        let assembled = assemble_step_input(
            Some(&static_input),
            &bindings,
            &outcomes,
            1_048_576,
            encoding,
        )
        .expect("every part decodes");

        assert_eq!(assembled.first().copied(), Some(CODEC_HEADER_CUSTOM));
        let error = r#"{"kind":"err","code":"CARD_DECLINED","message":null,"data":{"decline":"05"},"ended_at":null,"cancel_cause":null,"deadline_cause":null}"#;
        assert_eq!(
            input_text(encoding, &assembled),
            format!(
                r#"{{"note":"kept","value":{big},"values":[true,{big},null],"outcome":{error},"outcomes":[{{"kind":"ok","value":true}}]}}"#
            )
        );
    }

    /// The input of a node with no binding is a value of the input role too:
    /// its static input, or an empty object. A static input that the codec
    /// encoded already is that value.
    #[test]
    fn an_input_with_no_binding_is_stored_for_the_input_role() {
        let encoding = encoded_with(&RoleFramedCodec);
        let assembled = |static_input: Option<&[u8]>| {
            assemble_step_input(static_input, &[], &HashMap::new(), 1_048_576, encoding)
                .expect("an input")
        };
        let stored = stored_under(encoding, CodecRole::Input, r#"{"n":1}"#);
        assert_eq!(
            assembled(None),
            stored_under(encoding, CodecRole::Input, "{}")
        );
        assert_eq!(
            assembled(Some(&encode_plain_json_bytes(r#"{"n":1}"#))),
            stored
        );
        assert_eq!(assembled(Some(&stored)), stored);
        for (bytes, header) in [(vec![], None), (vec![0x07, b'1'], Some(0x07))] {
            let refused = encode_static_input(&bytes, 1_048_576, encoding)
                .expect_err("bytes that are no stored value");
            assert_eq!(refused, ArgsMergeError::InvalidCodecHeader { header });
        }
    }

    /// A part that does not give one JSON text refuses the input: the codec
    /// refuses the part, no codec is there to read it, or the codec gives back
    /// a text that would add a field to the input.
    #[test]
    fn a_part_that_gives_no_json_text_refuses_the_input() {
        let sealed = encoded_with(&RoleFramedCodec);
        let outcomes = HashMap::from([(
            1,
            output(stored_under(sealed, CodecRole::SignalPayload, "1")),
        )]);
        let refused = |encoding: StepInputEncoding<'_>| {
            assemble_step_input(
                None,
                &[value_binding("v", 1)],
                &outcomes,
                1_048_576,
                encoding,
            )
            .expect_err("the part gives no text")
        };
        assert!(matches!(
            refused(sealed),
            ArgsMergeError::Codec(ValueCodecError::Erased(erased)) if erased.role == CodecRole::Output
        ));
        assert!(matches!(
            refused(no_codec_encoding()),
            ArgsMergeError::Codec(ValueCodecError::CodecMissingForEncodedValue { .. })
        ));
        assert!(matches!(
            refused(encoded_with(&OtherKeyCodec)),
            ArgsMergeError::InvalidPlainJson { .. }
        ));
    }

    /// The bound of an input counts its stored bytes: the header and what the
    /// codec made of the plain text.
    #[test]
    fn an_input_above_the_limit_is_too_large_by_its_stored_bytes() {
        let encoding = encoded_with(&RoleFramedCodec);
        let outcomes = HashMap::from([(1, succeeded("10"))]);
        let whole = stored_under(encoding, CodecRole::Input, r#"{"v":10}"#);
        let static_input = encode_plain_json_bytes(r#"{"v":10}"#);
        let bound = [value_binding("v", 1)];
        let inputs: [(Option<&[u8]>, &[NodeInputBinding]); 3] = [
            (None, &bound),
            (Some(&static_input), &[]),
            (Some(&whole), &[]),
        ];
        for (static_input, bindings) in inputs {
            let assembled = |limit: usize| {
                assemble_step_input(static_input, bindings, &outcomes, limit, encoding)
            };
            assert_eq!(assembled(whole.len()), Ok(whole.clone()));
            assert_eq!(
                assembled(whole.len() - 1),
                Err(ArgsMergeError::InputTooLarge {
                    actual: whole.len(),
                    limit: whole.len() - 1,
                })
            );
        }
    }
}
