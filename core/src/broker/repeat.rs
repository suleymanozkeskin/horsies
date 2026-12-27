//! Idempotent `app.repeat` recovery after `OutcomeUnknown`, operator command
//! repeat probes, and all 9 opaque text forms with pre-decode UTF-8 byte caps.
//!
//! Opaque text form wire layout:
//! `<3-byte kind prefix><base64url_nopad(version_u8 || kind_u8 || payload || checksum4)>`
//! where `checksum4` is the first 4 bytes of
//! `SHA-256("horsies.text_form.v1\0" || version_u8 || kind_u8 || payload)`.
//!
//! Every parser checks the UTF-8 byte cap for its [`TextFormKind`] BEFORE
//! base64url decoding or allocating decode buffers.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use sha2::{Digest, Sha256};
use tokio_postgres::Row;
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    checkout_batch, column, count_column, one_row, query_on, query_unnamed_on, required_column,
    RowDecodeError, StatementLog,
};
use crate::broker::enqueue_task::{
    send_task_batch_with_lineage, send_task_with_lineage, NoticeDrain, ReplayedRunEnd,
    SendItemOutcome, SendMode, SendTaskAnswer, SendTaskBatchAnswer, SendTaskError, SendTaskLineage,
    TaskAnswerFacts,
};
use crate::broker::error::BrokerError;
use crate::broker::registries::{RunLimitScope, WorkflowForm};
use crate::broker::repeat::first_copy::{first_copy_of_call, FirstCopy};
use crate::broker::run_limits::RunLimitError;
use crate::broker::workflow_start::{
    PreparedWorkflowStart, PreparedWorkflowStartBatch, StartMode, StartWorkflowAnswer,
    StartWorkflowBatchAnswer, StartWorkflowError, StartWorkflowItemOutcome, WorkflowStartDeadline,
    WorkflowStartDue, WorkflowStartTrace, WorkflowStartValidationError,
};
use crate::broker::workflow_waits::{ChangeToken, ChangeTokenRefused};
use crate::catalog::InvalidCallCode;
use crate::core::defaults::{
    BATCH_ITEM_MAXIMUM, LOCK_NS_ROOT_START_ID, MAX_CLIENT_CLOCK_SKEW_SECS,
    TEXT_FORM_MAX_CHANGE_TOKEN, TEXT_FORM_MAX_CHILD_PROCESS_INCIDENT_ID,
    TEXT_FORM_MAX_DEFERRED_CALL, TEXT_FORM_MAX_FEED_POSITION, TEXT_FORM_MAX_OUTCOME_UNKNOWN,
    TEXT_FORM_MAX_PAGE_CURSOR, TEXT_FORM_MAX_QUARANTINE_ID, TEXT_FORM_MAX_TASK_RUN_ID,
    TEXT_FORM_MAX_WORKER_ID, TEXT_FORM_MAX_WORKFLOW_RUN_ID,
};
use crate::core::history::ddl::classes::class_partition_name;
use crate::core::history::ddl::runtime_names::period_leaf_name;
use crate::core::history::enqueue::{
    DeclaredRunLimitBinding, OptionSource, PreparedOnceKey, PreparedTaskSend,
    PreparedTaskSendBatch, RunLimitKeying, SendValidationError, TaskSendDeadline, TaskSendDue,
    TaskSendTrace,
};
use crate::core::history::identity::uuid7::{is_client_uuid7, uuid7_birth_at};
use crate::core::history::partitions::lost_rows::loss_reaches;
use crate::core::history::partitions::range_of_id::range_of_id;
use crate::core::history::periods::aligned_range_for_date;
use crate::core::task::DeadlineScope;
use crate::core::width::item_index_i32;
use crate::db::claim_of_call::is_claim_of_call_lost;
use crate::db::{
    CorePool, ParameterType, PooledConnection, RefusalCause, StatementFailure, TypedStatement,
    WorkDeadline,
};
use crate::text_forms::LostCallSubtag;
use crate::workflow_engine::start_statement::{
    start_outcome_of_answer_facts, start_workflow_batch_with_lineage, start_workflow_with_lineage,
    version_for_the_statement, StartAnswerFacts, StartLineage,
};

/// Current binary envelope version for opaque text forms other than lost-call
/// (`ou_`) tokens.
pub const TEXT_FORM_FORMAT_VERSION: u8 = 1;

/// Current binary envelope version for lost-call (`ou_`, `OutcomeUnknown`)
/// text forms. Older versions (e.g. version 1, which stored `Once` keep in
/// whole seconds, version 2, which named no workflow form, and version 3,
/// which did not say whether the options that a send or the start of one
/// workflow run left out were compared) are refused as malformed.
pub const OUTCOME_UNKNOWN_FORMAT_VERSION: u8 = 4;

const CHECKSUM_DOMAIN: &[u8] = b"horsies.text_form.v1\0";
const CHECKSUM_LEN: usize = 4;
const ENVELOPE_HEADER_LEN: usize = 2; // version_u8 + kind_u8
const PREFIX_LEN: usize = 3;

const OUTCOME_SUBTAG_TASK_SEND: u8 = LostCallSubtag::TaskSend.byte();
const OUTCOME_SUBTAG_TASK_SEND_BATCH: u8 = LostCallSubtag::TaskSendBatch.byte();
const OUTCOME_SUBTAG_WORKFLOW_START: u8 = LostCallSubtag::WorkflowStart.byte();
const OUTCOME_SUBTAG_WORKFLOW_START_BATCH: u8 = LostCallSubtag::WorkflowStartBatch.byte();

// ---------------------------------------------------------------------------
// Strict canonical RFC 4648 base64url (no padding)
// ---------------------------------------------------------------------------

const B64URL_ALPHABET: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

fn b64url_encoded_len(raw_len: usize) -> usize {
    let full_groups = raw_len / 3;
    let rem = raw_len % 3;
    full_groups * 4
        + match rem {
            0 => 0,
            1 => 2,
            2 => 3,
            _ => 0,
        }
}

/// Appends the canonical unpadded base64url encoding of `parts` in order to
/// `out`, without allocating an intermediate raw buffer or string.
fn append_base64url_nopad_parts(out: &mut Vec<u8>, parts: &[&[u8]]) {
    let mut carry = [0_u8; 3];
    let mut carry_len = 0_usize;

    for &part in parts {
        let mut slice = part;
        if carry_len > 0 {
            let take = (3 - carry_len).min(slice.len());
            carry[carry_len..carry_len + take].copy_from_slice(&slice[..take]);
            carry_len += take;
            slice = &slice[take..];
            if carry_len == 3 {
                let n =
                    (u32::from(carry[0]) << 16) | (u32::from(carry[1]) << 8) | u32::from(carry[2]);
                out.push(B64URL_ALPHABET[((n >> 18) & 0x3f) as usize]);
                out.push(B64URL_ALPHABET[((n >> 12) & 0x3f) as usize]);
                out.push(B64URL_ALPHABET[((n >> 6) & 0x3f) as usize]);
                out.push(B64URL_ALPHABET[(n & 0x3f) as usize]);
                carry_len = 0;
            }
        }
        let mut chunks = slice.chunks_exact(3);
        for chunk in &mut chunks {
            let n = (u32::from(chunk[0]) << 16) | (u32::from(chunk[1]) << 8) | u32::from(chunk[2]);
            out.push(B64URL_ALPHABET[((n >> 18) & 0x3f) as usize]);
            out.push(B64URL_ALPHABET[((n >> 12) & 0x3f) as usize]);
            out.push(B64URL_ALPHABET[((n >> 6) & 0x3f) as usize]);
            out.push(B64URL_ALPHABET[(n & 0x3f) as usize]);
        }
        let rem = chunks.remainder();
        if !rem.is_empty() {
            carry[..rem.len()].copy_from_slice(rem);
            carry_len = rem.len();
        }
    }

    match carry_len {
        0 => {}
        1 => {
            let n = u32::from(carry[0]) << 16;
            out.push(B64URL_ALPHABET[((n >> 18) & 0x3f) as usize]);
            out.push(B64URL_ALPHABET[((n >> 12) & 0x3f) as usize]);
        }
        2 => {
            let n = (u32::from(carry[0]) << 16) | (u32::from(carry[1]) << 8);
            out.push(B64URL_ALPHABET[((n >> 18) & 0x3f) as usize]);
            out.push(B64URL_ALPHABET[((n >> 12) & 0x3f) as usize]);
            out.push(B64URL_ALPHABET[((n >> 6) & 0x3f) as usize]);
        }
        _ => {}
    }
}

fn decode_b64url_char(byte: u8) -> Option<u8> {
    match byte {
        b'A'..=b'Z' => Some(byte - b'A'),
        b'a'..=b'z' => Some(byte - b'a' + 26),
        b'0'..=b'9' => Some(byte - b'0' + 52),
        b'-' => Some(62),
        b'_' => Some(63),
        _ => None,
    }
}

pub(crate) fn decode_base64url_nopad(encoded: &str) -> Result<Vec<u8>, &'static str> {
    let bytes = encoded.as_bytes();
    let rem = bytes.len() % 4;
    if rem == 1 {
        return Err("invalid base64url length");
    }
    let out_len = (bytes.len() / 4) * 3
        + match rem {
            0 => 0,
            2 => 1,
            3 => 2,
            _ => 0,
        };
    let mut out = Vec::with_capacity(out_len);

    let full_end = bytes.len() - rem;
    for chunk in bytes[..full_end].chunks_exact(4) {
        let a = decode_b64url_char(chunk[0]).ok_or("invalid base64url character")?;
        let b = decode_b64url_char(chunk[1]).ok_or("invalid base64url character")?;
        let c = decode_b64url_char(chunk[2]).ok_or("invalid base64url character")?;
        let d = decode_b64url_char(chunk[3]).ok_or("invalid base64url character")?;
        let n = (u32::from(a) << 18) | (u32::from(b) << 12) | (u32::from(c) << 6) | u32::from(d);
        out.push(((n >> 16) & 0xff) as u8);
        out.push(((n >> 8) & 0xff) as u8);
        out.push((n & 0xff) as u8);
    }

    match &bytes[full_end..] {
        [] => {}
        [c0, c1] => {
            let a = decode_b64url_char(*c0).ok_or("invalid base64url character")?;
            let b = decode_b64url_char(*c1).ok_or("invalid base64url character")?;
            if (b & 0x0f) != 0 {
                return Err("non-canonical trailing base64url bits");
            }
            out.push((a << 2) | (b >> 4));
        }
        [c0, c1, c2] => {
            let a = decode_b64url_char(*c0).ok_or("invalid base64url character")?;
            let b = decode_b64url_char(*c1).ok_or("invalid base64url character")?;
            let c = decode_b64url_char(*c2).ok_or("invalid base64url character")?;
            if (c & 0x03) != 0 {
                return Err("non-canonical trailing base64url bits");
            }
            out.push((a << 2) | (b >> 4));
            out.push((b << 4) | (c >> 2));
        }
        _ => return Err("invalid base64url length"),
    }

    Ok(out)
}

// ---------------------------------------------------------------------------
// All 9 opaque text forms
// ---------------------------------------------------------------------------

/// All 9 opaque text form wire kinds and their pre-decode UTF-8 byte caps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TextFormKind {
    TaskRunId,
    WorkflowRunId,
    QuarantineId,
    WorkerId,
    FeedPosition,
    ChangeToken,
    PageCursor,
    HeldCall,
    OutcomeUnknown,
    ChildProcessIncidentId,
}

impl TextFormKind {
    /// Every opaque text form kind in canonical order.
    pub const ALL: [Self; 10] = [
        Self::TaskRunId,
        Self::WorkflowRunId,
        Self::QuarantineId,
        Self::WorkerId,
        Self::FeedPosition,
        Self::ChangeToken,
        Self::PageCursor,
        Self::HeldCall,
        Self::OutcomeUnknown,
        Self::ChildProcessIncidentId,
    ];

    /// Three-byte ASCII prefix identifying this wire kind.
    pub const fn prefix(self) -> &'static str {
        match self {
            Self::TaskRunId => "tr_",
            Self::WorkflowRunId => "wr_",
            Self::QuarantineId => "qr_",
            Self::WorkerId => "wk_",
            Self::FeedPosition => "fp_",
            Self::ChangeToken => "ct_",
            Self::PageCursor => "pc_",
            Self::HeldCall => "dc_",
            Self::OutcomeUnknown => "ou_",
            Self::ChildProcessIncidentId => "ci_",
        }
    }

    /// Discriminant byte written inside the checksummed binary envelope.
    pub const fn kind_byte(self) -> u8 {
        match self {
            Self::TaskRunId => 1,
            Self::WorkflowRunId => 2,
            Self::QuarantineId => 3,
            Self::WorkerId => 4,
            Self::FeedPosition => 5,
            Self::ChangeToken => 6,
            Self::PageCursor => 7,
            Self::HeldCall => 8,
            Self::OutcomeUnknown => 9,
            Self::ChildProcessIncidentId => 10,
        }
    }

    /// Pre-decode UTF-8 byte cap enforced before decoding or allocating.
    pub const fn max_bytes(self) -> usize {
        match self {
            Self::TaskRunId => TEXT_FORM_MAX_TASK_RUN_ID,
            Self::WorkflowRunId => TEXT_FORM_MAX_WORKFLOW_RUN_ID,
            Self::QuarantineId => TEXT_FORM_MAX_QUARANTINE_ID,
            Self::WorkerId => TEXT_FORM_MAX_WORKER_ID,
            Self::FeedPosition => TEXT_FORM_MAX_FEED_POSITION,
            Self::ChangeToken => TEXT_FORM_MAX_CHANGE_TOKEN,
            Self::PageCursor => TEXT_FORM_MAX_PAGE_CURSOR,
            Self::HeldCall => TEXT_FORM_MAX_DEFERRED_CALL,
            Self::OutcomeUnknown => TEXT_FORM_MAX_OUTCOME_UNKNOWN,
            Self::ChildProcessIncidentId => TEXT_FORM_MAX_CHILD_PROCESS_INCIDENT_ID,
        }
    }

    /// Lookup a [`TextFormKind`] by its 3-byte prefix.
    pub fn from_prefix(text: &str) -> Option<Self> {
        let head = text.get(..PREFIX_LEN)?;
        match head {
            "tr_" => Some(Self::TaskRunId),
            "wr_" => Some(Self::WorkflowRunId),
            "qr_" => Some(Self::QuarantineId),
            "wk_" => Some(Self::WorkerId),
            "fp_" => Some(Self::FeedPosition),
            "ct_" => Some(Self::ChangeToken),
            "pc_" => Some(Self::PageCursor),
            "dc_" => Some(Self::HeldCall),
            "ou_" => Some(Self::OutcomeUnknown),
            "ci_" => Some(Self::ChildProcessIncidentId),
            _ => None,
        }
    }

    /// Current binary envelope format version for this text form kind.
    pub const fn format_version(self) -> u8 {
        match self {
            Self::OutcomeUnknown => OUTCOME_UNKNOWN_FORMAT_VERSION,
            Self::TaskRunId
            | Self::WorkflowRunId
            | Self::QuarantineId
            | Self::WorkerId
            | Self::FeedPosition
            | Self::ChangeToken
            | Self::PageCursor
            | Self::HeldCall
            | Self::ChildProcessIncidentId => TEXT_FORM_FORMAT_VERSION,
        }
    }

    /// Lookup a [`TextFormKind`] by its envelope discriminant byte.
    pub const fn from_kind_byte(byte: u8) -> Option<Self> {
        match byte {
            1 => Some(Self::TaskRunId),
            2 => Some(Self::WorkflowRunId),
            3 => Some(Self::QuarantineId),
            4 => Some(Self::WorkerId),
            5 => Some(Self::FeedPosition),
            6 => Some(Self::ChangeToken),
            7 => Some(Self::PageCursor),
            8 => Some(Self::HeldCall),
            9 => Some(Self::OutcomeUnknown),
            10 => Some(Self::ChildProcessIncidentId),
            _ => None,
        }
    }
}

/// Failure encoding or decoding one of the opaque text forms.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TextFormError {
    #[error(
        "{kind:?} text form of {actual_bytes} UTF-8 bytes exceeds maximum of {limit_bytes} bytes"
    )]
    TooLarge {
        kind: TextFormKind,
        actual_bytes: usize,
        limit_bytes: usize,
    },
    #[error("expected {expected:?} text form, got {actual:?}")]
    WrongKind {
        expected: TextFormKind,
        actual: TextFormKind,
    },
    #[error(
        "{expected:?} text form uses newer format version {version} (max supported \
         {})",
        expected.format_version()
    )]
    NewerFormat { expected: TextFormKind, version: u8 },
    #[error("malformed {expected:?} text form: {reason}")]
    Malformed {
        expected: TextFormKind,
        reason: &'static str,
    },
}

impl TextFormError {
    /// Frozen [`InvalidCallCode`] for this text form refusal.
    pub const fn invalid_call_code(&self) -> InvalidCallCode {
        match self {
            Self::TooLarge { .. } => InvalidCallCode::TextSizeOutOfRange,
            Self::WrongKind { .. } => InvalidCallCode::TextOfAnotherKind,
            Self::NewerFormat { .. } => InvalidCallCode::TextFromNewerFormat,
            Self::Malformed { .. } => InvalidCallCode::TextFormMalformed,
        }
    }
}

fn compute_text_form_checksum(header_and_payload: &[u8]) -> [u8; CHECKSUM_LEN] {
    let mut hasher = Sha256::new();
    hasher.update(CHECKSUM_DOMAIN);
    hasher.update(header_and_payload);
    let digest = hasher.finalize();
    [digest[0], digest[1], digest[2], digest[3]]
}

/// The bytes of a text form before its letters: the header, the payload and the checksum.
fn raw_text_form_len(payload_len: usize) -> usize {
    payload_len
        .saturating_add(ENVELOPE_HEADER_LEN)
        .saturating_add(CHECKSUM_LEN)
}

/// The length of the text form of `kind` with a payload of `payload_len` bytes.
///
/// Errors: `TooLarge` above `kind.max_bytes()`.
fn text_form_len(kind: TextFormKind, payload_len: usize) -> Result<usize, TextFormError> {
    let encoded_len = PREFIX_LEN.saturating_add(b64url_encoded_len(raw_text_form_len(payload_len)));
    match encoded_len > kind.max_bytes() {
        true => Err(TextFormError::TooLarge {
            kind,
            actual_bytes: encoded_len,
            limit_bytes: kind.max_bytes(),
        }),
        false => Ok(encoded_len),
    }
}

/// The payload of a text form whose length is checked. Its checksum and its letters are
/// written when the text is read: they cost most of the text.
#[derive(Debug, Clone)]
pub(crate) struct CheckedTextForm {
    kind: TextFormKind,
    payload: Vec<u8>,
    text_len: usize,
}

impl CheckedTextForm {
    /// Errors: `TooLarge` when the text of `payload` would be above the bound of `kind`,
    /// as [`encode_text_form`] answers.
    pub(crate) fn new(kind: TextFormKind, payload: Vec<u8>) -> Result<Self, TextFormError> {
        let text_len = text_form_len(kind, payload.len())?;
        Ok(Self {
            kind,
            payload,
            text_len,
        })
    }

    pub(crate) fn kind(&self) -> TextFormKind {
        self.kind
    }

    /// The text: the one that [`encode_text_form`] gives for the payload.
    pub(crate) fn to_text(&self) -> String {
        write_text_form(self.kind, &self.payload, self.text_len)
    }
}

/// Encodes `payload` into the canonical opaque text form for `kind`, enforcing
/// `kind.max_bytes()` before building the output string.
pub fn encode_text_form(kind: TextFormKind, payload: &[u8]) -> Result<String, TextFormError> {
    let encoded_len = text_form_len(kind, payload.len())?;
    Ok(write_text_form(kind, payload, encoded_len))
}

/// The text form of `payload`, whose checked length is `encoded_len`.
///
/// Streams the 2-byte header, `payload`, and 4-byte checksum straight into
/// one pre-sized output buffer without copying `payload` or building a
/// second base64 string.
fn write_text_form(kind: TextFormKind, payload: &[u8], encoded_len: usize) -> String {
    let mut out = Vec::with_capacity(encoded_len);
    write_text_form_into(kind, payload, &mut out);
    // Prefix and B64URL_ALPHABET are pure ASCII.
    String::from_utf8(out).unwrap_or_default()
}

fn write_text_form_into(kind: TextFormKind, payload: &[u8], out: &mut Vec<u8>) {
    let header = [kind.format_version(), kind.kind_byte()];
    let mut hasher = Sha256::new();
    hasher.update(CHECKSUM_DOMAIN);
    hasher.update(header);
    hasher.update(payload);
    let digest = hasher.finalize();
    let checksum = [digest[0], digest[1], digest[2], digest[3]];

    out.extend_from_slice(kind.prefix().as_bytes());
    append_base64url_nopad_parts(out, &[&header, payload, &checksum]);
}

/// Decodes an opaque text form for `expected`, enforcing the pre-decode UTF-8
/// byte cap BEFORE decoding or allocating decode buffers.
pub fn decode_text_form(expected: TextFormKind, text: &str) -> Result<Vec<u8>, TextFormError> {
    // 1. Pre-decode byte cap check (zero allocation).
    if text.len() > expected.max_bytes() {
        return Err(TextFormError::TooLarge {
            kind: expected,
            actual_bytes: text.len(),
            limit_bytes: expected.max_bytes(),
        });
    }

    // 2. Kind prefix check.
    let actual_kind = TextFormKind::from_prefix(text).ok_or(TextFormError::Malformed {
        expected,
        reason: "missing or unknown text form prefix",
    })?;
    if actual_kind != expected {
        return Err(TextFormError::WrongKind {
            expected,
            actual: actual_kind,
        });
    }

    // 3. Strict canonical base64url decode.
    let body = &text[PREFIX_LEN..];
    let raw = decode_base64url_nopad(body)
        .map_err(|reason| TextFormError::Malformed { expected, reason })?;

    if raw.len() < ENVELOPE_HEADER_LEN + CHECKSUM_LEN {
        return Err(TextFormError::Malformed {
            expected,
            reason: "truncated text form envelope",
        });
    }

    // 4. Version check.
    let version = raw[0];
    if version == 0 {
        return Err(TextFormError::Malformed {
            expected,
            reason: "format version must be >= 1",
        });
    }
    let expected_version = expected.format_version();
    if version > expected_version {
        return Err(TextFormError::NewerFormat { expected, version });
    }
    if version < expected_version {
        return Err(TextFormError::Malformed {
            expected,
            reason: "unsupported older format version",
        });
    }

    // 5. Inner kind discriminant check.
    let inner_kind_byte = raw[1];
    if inner_kind_byte != expected.kind_byte() {
        return match TextFormKind::from_kind_byte(inner_kind_byte) {
            Some(actual) => Err(TextFormError::WrongKind { expected, actual }),
            None => Err(TextFormError::Malformed {
                expected,
                reason: "unknown inner text form kind",
            }),
        };
    }

    // 6. Checksum verification.
    let split_at = raw.len() - CHECKSUM_LEN;
    let expected_checksum = compute_text_form_checksum(&raw[..split_at]);
    if raw[split_at..] != expected_checksum {
        return Err(TextFormError::Malformed {
            expected,
            reason: "checksum mismatch",
        });
    }

    Ok(raw[ENVELOPE_HEADER_LEN..split_at].to_vec())
}

// ---------------------------------------------------------------------------
// Typed wrappers for all 9 opaque text forms
// ---------------------------------------------------------------------------

/// Opaque text form for a task run identifier (`TaskRunId`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TaskRunIdText(pub Uuid);

impl TaskRunIdText {
    pub fn to_text(self) -> Result<String, TextFormError> {
        encode_text_form(TextFormKind::TaskRunId, self.0.as_bytes())
    }

    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let bytes = decode_text_form(TextFormKind::TaskRunId, text)?;
        let arr: [u8; 16] = bytes.try_into().map_err(|_| TextFormError::Malformed {
            expected: TextFormKind::TaskRunId,
            reason: "UUID payload must be 16 bytes",
        })?;
        Ok(Self(Uuid::from_bytes(arr)))
    }
}

/// Opaque text form for a workflow run identifier (`WorkflowRunId`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WorkflowRunIdText(pub Uuid);

impl WorkflowRunIdText {
    pub fn to_text(self) -> Result<String, TextFormError> {
        encode_text_form(TextFormKind::WorkflowRunId, self.0.as_bytes())
    }

    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let bytes = decode_text_form(TextFormKind::WorkflowRunId, text)?;
        let arr: [u8; 16] = bytes.try_into().map_err(|_| TextFormError::Malformed {
            expected: TextFormKind::WorkflowRunId,
            reason: "UUID payload must be 16 bytes",
        })?;
        Ok(Self(Uuid::from_bytes(arr)))
    }
}

/// Opaque text form for a workflow quarantine identifier (`QuarantineId`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct QuarantineIdText {
    pub event_seq: i64,
    pub workflow_run_id: Option<Uuid>,
}

impl QuarantineIdText {
    pub fn to_text(self) -> Result<String, TextFormError> {
        let mut buf = Vec::with_capacity(25);
        buf.extend_from_slice(&self.event_seq.to_be_bytes());
        match self.workflow_run_id {
            None => buf.push(0),
            Some(run_id) => {
                buf.push(1);
                buf.extend_from_slice(run_id.as_bytes());
            }
        }
        encode_text_form(TextFormKind::QuarantineId, &buf)
    }

    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let bytes = decode_text_form(TextFormKind::QuarantineId, text)?;
        let mut r = BinaryReader::new(&bytes, TextFormKind::QuarantineId);
        let event_seq = r.read_i64()?;
        if event_seq < 1 {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::QuarantineId,
                reason: "the event number is below 1",
            });
        }
        let has_run = r.read_u8()?;
        let workflow_run_id = match has_run {
            0 => None,
            1 => Some(r.read_uuid()?),
            _ => {
                return Err(TextFormError::Malformed {
                    expected: TextFormKind::QuarantineId,
                    reason: "invalid optional workflow_run_id tag",
                });
            }
        };
        r.finish()?;
        Ok(Self {
            event_seq,
            workflow_run_id,
        })
    }
}

/// Opaque text form for a worker identifier (`WorkerId`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WorkerIdText(pub i32);

impl WorkerIdText {
    pub fn to_text(self) -> Result<String, TextFormError> {
        encode_text_form(TextFormKind::WorkerId, &self.0.to_be_bytes())
    }

    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let bytes = decode_text_form(TextFormKind::WorkerId, text)?;
        let arr: [u8; 4] = bytes.try_into().map_err(|_| TextFormError::Malformed {
            expected: TextFormKind::WorkerId,
            reason: "worker_id payload must be 4 bytes",
        })?;
        Ok(Self(i32::from_be_bytes(arr)))
    }
}

/// Opaque text form for the id of a child process incident
/// (`ChildProcessIncidentId`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ChildProcessIncidentIdText(pub i64);

impl ChildProcessIncidentIdText {
    /// Errors: none for a number, whose text is always below the bound of its
    /// kind; the type is the one of every text form.
    pub fn to_text(self) -> Result<String, TextFormError> {
        encode_text_form(TextFormKind::ChildProcessIncidentId, &self.0.to_be_bytes())
    }

    /// Errors: a text above the bound, of another kind, of a newer format, or
    /// whose payload is no number of 8 bytes.
    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let bytes = decode_text_form(TextFormKind::ChildProcessIncidentId, text)?;
        let number: [u8; 8] = bytes.try_into().map_err(|_| TextFormError::Malformed {
            expected: TextFormKind::ChildProcessIncidentId,
            reason: "incident_id payload must be 8 bytes",
        })?;
        Ok(Self(i64::from_be_bytes(number)))
    }
}

/// How far inside its group a feed position stands.
///
/// The order is the order of the feed: every `Event` of a group comes before
/// the `EndOfGroup` of the same group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FeedPositionWithin {
    /// The event at `index` (0-based) of the group is the last one read; later
    /// events of the same group follow.
    Event { index: u16 },
    /// Every event of the group is read: the next one is in the next group.
    EndOfGroup,
}

/// Opaque text form for a sequenced event feed position (`FeedPosition`): the
/// group and the place inside it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FeedPositionText {
    pub group: i64,
    pub within: FeedPositionWithin,
}

/// The payload tag of [`FeedPositionWithin::Event`].
const FEED_POSITION_TAG_EVENT: u8 = 1;
/// The payload tag of [`FeedPositionWithin::EndOfGroup`].
const FEED_POSITION_TAG_END_OF_GROUP: u8 = 2;
/// The payload bytes of a feed position: group 8, tag 1, event index 2.
const FEED_POSITION_PAYLOAD_BYTES: usize = 11;

impl FeedPositionText {
    /// The position after the last event of `group`.
    pub const fn end_of_group(group: i64) -> Self {
        Self {
            group,
            within: FeedPositionWithin::EndOfGroup,
        }
    }

    pub fn to_text(self) -> Result<String, TextFormError> {
        let (tag, index) = match self.within {
            FeedPositionWithin::Event { index } => (FEED_POSITION_TAG_EVENT, index),
            FeedPositionWithin::EndOfGroup => (FEED_POSITION_TAG_END_OF_GROUP, 0),
        };
        let mut payload = Vec::with_capacity(FEED_POSITION_PAYLOAD_BYTES);
        payload.extend_from_slice(&self.group.to_be_bytes());
        payload.push(tag);
        payload.extend_from_slice(&index.to_be_bytes());
        encode_text_form(TextFormKind::FeedPosition, &payload)
    }

    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let malformed = |reason: &'static str| TextFormError::Malformed {
            expected: TextFormKind::FeedPosition,
            reason,
        };
        let bytes = decode_text_form(TextFormKind::FeedPosition, text)?;
        let payload: [u8; FEED_POSITION_PAYLOAD_BYTES] = bytes
            .try_into()
            .map_err(|_| malformed("feed position payload must be 11 bytes"))?;
        let mut group_bytes = [0_u8; 8];
        group_bytes.copy_from_slice(&payload[..8]);
        let index = u16::from_be_bytes([payload[9], payload[10]]);
        let within = match payload[8] {
            FEED_POSITION_TAG_EVENT => FeedPositionWithin::Event { index },
            FEED_POSITION_TAG_END_OF_GROUP if index == 0 => FeedPositionWithin::EndOfGroup,
            FEED_POSITION_TAG_END_OF_GROUP => {
                return Err(malformed(
                    "an end-of-group feed position has no event index",
                ))
            }
            _ => return Err(malformed("feed position tag is not 1 or 2")),
        };
        Ok(Self {
            group: i64::from_be_bytes(group_bytes),
            within,
        })
    }
}

/// Opaque text form for a change-wait token (`ChangeToken`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ChangeTokenText(pub Vec<u8>);

impl ChangeTokenText {
    pub fn to_text(&self) -> Result<String, TextFormError> {
        encode_text_form(TextFormKind::ChangeToken, &self.0)
    }

    /// Reads the text and checks the whole body: the envelope, then the token
    /// bytes ([`ChangeToken::from_bytes`]).
    ///
    /// Errors: [`TextFormError`] for the envelope, or `Malformed` for a body
    /// that is no token.
    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let bytes = decode_text_form(TextFormKind::ChangeToken, text)?;
        match ChangeToken::from_bytes(&bytes) {
            Ok(_) => Ok(Self(bytes)),
            Err(refused) => Err(TextFormError::Malformed {
                expected: TextFormKind::ChangeToken,
                reason: match refused {
                    ChangeTokenRefused::WrongLength { .. } => "the token has the wrong length",
                    ChangeTokenRefused::UnknownKind { .. } => "the token has an unknown kind",
                    ChangeTokenRefused::CountBelowOne { .. } => "the token count is below 1",
                    ChangeTokenRefused::StateTokenNamesAValue { .. } => {
                        "a state change token names a value"
                    }
                    ChangeTokenRefused::PublishedTokenNamesNoValue { .. } => {
                        "a published value token names no value"
                    }
                },
            }),
        }
    }
}

/// Opaque text form for a list pagination cursor (`PageCursor`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PageCursorText(pub Vec<u8>);

impl PageCursorText {
    pub fn to_text(&self) -> Result<String, TextFormError> {
        encode_text_form(TextFormKind::PageCursor, &self.0)
    }

    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        Ok(Self(decode_text_form(TextFormKind::PageCursor, text)?))
    }
}

/// Opaque text form for a held caller-transaction call (`HeldCall`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DeferredCallText(pub Vec<u8>);

impl DeferredCallText {
    pub fn to_text(&self) -> Result<String, TextFormError> {
        encode_text_form(TextFormKind::HeldCall, &self.0)
    }

    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        Ok(Self(decode_text_form(TextFormKind::HeldCall, text)?))
    }
}

/// Which options of one item of a send the definition filled, because the caller left them out.
/// The attempts of a task always come from the definition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FilledByDefinition {
    pub priority: OptionSource,
    pub retention: OptionSource,
}

/// The bit of the text byte of [`FilledByDefinition`]: the definition filled the priority.
const FILLED_PRIORITY_BIT: u8 = 0b01;
/// The bit of the text byte of [`FilledByDefinition`]: the definition filled the retention.
const FILLED_RETENTION_BIT: u8 = 0b10;

impl FilledByDefinition {
    /// The byte of the lost-call text. Pure.
    fn to_byte(self) -> u8 {
        let bit_of = |source: OptionSource, bit: u8| match source {
            OptionSource::Caller => 0,
            OptionSource::Definition => bit,
        };
        bit_of(self.priority, FILLED_PRIORITY_BIT) | bit_of(self.retention, FILLED_RETENTION_BIT)
    }

    /// The value of a byte that [`Self::to_byte`] gives. Pure.
    ///
    /// Errors: `Malformed` for a set bit that has no meaning.
    fn of_byte(byte: u8) -> Result<Self, TextFormError> {
        if byte & !(FILLED_PRIORITY_BIT | FILLED_RETENTION_BIT) != 0 {
            return Err(malformed("unknown bit in the filled options of an item"));
        }
        let source_of = |bit: u8| match byte & bit == 0 {
            true => OptionSource::Caller,
            false => OptionSource::Definition,
        };
        Ok(Self {
            priority: source_of(FILLED_PRIORITY_BIT),
            retention: source_of(FILLED_RETENTION_BIT),
        })
    }
}

/// Whether a repeat may write the options of a lost send as they are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OptionsOfLostSend {
    /// The call read its left-out options from the registry, or its caller gave them all.
    /// A repeat writes them.
    AsTheCallReadThem,
    /// The process remembered the left-out options, and no statement compared them with the
    /// registry. One entry for each item of the call, in item order. A repeat that must
    /// write compares them with the registry first.
    RememberedNotCompared(Vec<FilledByDefinition>),
}

/// Whether a repeat may write the left-out options of a lost call as they are: one byte in
/// the text of a lost send, of a lost send batch and of the lost start of one run.
///
/// The one option of a start that the definition fills and the process can remember is the
/// retention class of the workflow version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeftOutOptions {
    /// The call read them from the registry, or its caller gave them. A repeat writes them.
    AsTheCallReadThem,
    /// The process remembered them, and no statement compared them with the registry. A
    /// repeat that must write compares them with the registry first.
    RememberedNotCompared,
}

impl LeftOutOptions {
    const fn byte(self) -> u8 {
        match self {
            Self::AsTheCallReadThem => 0,
            Self::RememberedNotCompared => 1,
        }
    }

    /// Errors: `Malformed` for a byte that names no variant.
    fn read(reader: &mut BinaryReader<'_>) -> Result<Self, TextFormError> {
        match reader.read_u8()? {
            0 => Ok(Self::AsTheCallReadThem),
            1 => Ok(Self::RememberedNotCompared),
            _ => Err(malformed("invalid tag of the options of a lost call")),
        }
    }
}

impl OptionsOfLostSend {
    fn tag(&self) -> LeftOutOptions {
        match self {
            Self::AsTheCallReadThem => LeftOutOptions::AsTheCallReadThem,
            Self::RememberedNotCompared(_) => LeftOutOptions::RememberedNotCompared,
        }
    }
}

/// Writes the items of a lost send. Remembered options follow the bytes of their item.
///
/// Errors: a length that its form cannot hold. `buf` holds a part of the items after an
/// error.
///
/// Panics when `options` does not hold one entry for each item. The maker of a send takes
/// the entries from its items, and the reader of a text reads one entry after each item,
/// so another count is a defect of the core and not a fault of the request.
fn write_items_of_lost_send(
    buf: &mut Vec<u8>,
    items: &[PreparedTaskSend],
    options: &OptionsOfLostSend,
) -> Result<(), TextFormError> {
    match options {
        OptionsOfLostSend::AsTheCallReadThem => {
            for item in items {
                write_prepared_task_send(buf, item)?;
            }
        }
        OptionsOfLostSend::RememberedNotCompared(filled) => {
            assert_eq!(
                filled.len(),
                items.len(),
                "the filled options of a lost send are one for each item"
            );
            for (item, filled) in items.iter().zip(filled) {
                write_prepared_task_send(buf, item)?;
                buf.push(filled.to_byte());
            }
        }
    }
    Ok(())
}

/// Reads `count` items that [`write_items_of_lost_send`] wrote with options of `tag`.
///
/// Errors: `Malformed` for bytes that hold no item, or no entry after an item.
fn read_items_of_lost_send(
    reader: &mut BinaryReader<'_>,
    tag: LeftOutOptions,
    count: usize,
) -> Result<(Vec<PreparedTaskSend>, OptionsOfLostSend), TextFormError> {
    let mut items = Vec::with_capacity(count);
    match tag {
        LeftOutOptions::AsTheCallReadThem => {
            for _ in 0..count {
                items.push(read_prepared_task_send(reader)?);
            }
            Ok((items, OptionsOfLostSend::AsTheCallReadThem))
        }
        LeftOutOptions::RememberedNotCompared => {
            let mut filled = Vec::with_capacity(count);
            for _ in 0..count {
                items.push(read_prepared_task_send(reader)?);
                filled.push(FilledByDefinition::of_byte(reader.read_u8()?)?);
            }
            Ok((items, OptionsOfLostSend::RememberedNotCompared(filled)))
        }
    }
}

/// Opaque `OutcomeUnknown` token carrying a lost single task send for `app.repeat`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutcomeUnknownTaskSend {
    pub send: PreparedTaskSend,
    pub options: OptionsOfLostSend,
}

impl OutcomeUnknownTaskSend {
    /// Errors: as [`Self::checked_text_of`].
    pub fn to_text(&self) -> Result<String, TextFormError> {
        Self::checked_text_of(&self.send, &self.options).map(|text| text.to_text())
    }

    /// The text for a lost send of `send` with `options`, with its length checked.
    ///
    /// Errors: `TooLarge` for a text above its bound; a count or a length that its form cannot
    /// hold.
    ///
    /// Panics when remembered options are not one entry: a defect of the maker of `options`.
    pub(crate) fn checked_text_of(
        send: &PreparedTaskSend,
        options: &OptionsOfLostSend,
    ) -> Result<CheckedTextForm, TextFormError> {
        let mut buf = Vec::with_capacity(send.encoded_input.len() + 128);
        buf.push(OUTCOME_SUBTAG_TASK_SEND);
        buf.push(options.tag().byte());
        write_items_of_lost_send(&mut buf, std::slice::from_ref(send), options)?;
        CheckedTextForm::new(TextFormKind::OutcomeUnknown, buf)
    }

    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let bytes = decode_text_form(TextFormKind::OutcomeUnknown, text)?;
        Self::parse_bytes(&bytes)
    }

    /// Parses already-decoded `OutcomeUnknown` envelope bytes (single decode).
    pub(crate) fn parse_bytes(bytes: &[u8]) -> Result<Self, TextFormError> {
        let mut reader = BinaryReader::new(bytes, TextFormKind::OutcomeUnknown);
        let subtag = reader.read_u8()?;
        if subtag != OUTCOME_SUBTAG_TASK_SEND {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::OutcomeUnknown,
                reason: "unexpected OutcomeUnknown operation tag",
            });
        }
        let tag = LeftOutOptions::read(&mut reader)?;
        let (items, options) = read_items_of_lost_send(&mut reader, tag, 1)?;
        reader.finish()?;
        let send = items
            .into_iter()
            .next()
            .ok_or(malformed("a lost task send text holds no item"))?;
        Ok(Self { send, options })
    }
}

/// Opaque `OutcomeUnknown` token carrying a lost task send batch for `app.repeat`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutcomeUnknownTaskSendBatch {
    pub batch: PreparedTaskSendBatch,
    pub options: OptionsOfLostSend,
}

impl OutcomeUnknownTaskSendBatch {
    /// Errors: as [`Self::checked_text_of`].
    pub fn to_text(&self) -> Result<String, TextFormError> {
        Self::checked_text_of(&self.batch, &self.options).map(|text| text.to_text())
    }

    /// The text for a lost call of `batch` with `options`, with its length checked.
    ///
    /// Errors: `TooLarge` for a text above its bound; a count or a length that its form cannot
    /// hold.
    ///
    /// Panics when remembered options are not one entry for each item: a defect of the maker
    /// of `options`.
    pub(crate) fn checked_text_of(
        batch: &PreparedTaskSendBatch,
        options: &OptionsOfLostSend,
    ) -> Result<CheckedTextForm, TextFormError> {
        let mut buf = Vec::with_capacity(batch.total_stored_bytes + batch.items.len() * 128);
        buf.push(OUTCOME_SUBTAG_TASK_SEND_BATCH);
        buf.push(options.tag().byte());
        let count = u32::try_from(batch.items.len()).map_err(|_| TextFormError::Malformed {
            expected: TextFormKind::OutcomeUnknown,
            reason: "batch count overflow",
        })?;
        buf.extend_from_slice(&count.to_be_bytes());
        write_items_of_lost_send(&mut buf, &batch.items, options)?;
        CheckedTextForm::new(TextFormKind::OutcomeUnknown, buf)
    }

    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let bytes = decode_text_form(TextFormKind::OutcomeUnknown, text)?;
        Self::parse_bytes(&bytes)
    }

    /// Parses already-decoded `OutcomeUnknown` envelope bytes (single decode).
    pub(crate) fn parse_bytes(bytes: &[u8]) -> Result<Self, TextFormError> {
        let mut reader = BinaryReader::new(bytes, TextFormKind::OutcomeUnknown);
        let subtag = reader.read_u8()?;
        if subtag != OUTCOME_SUBTAG_TASK_SEND_BATCH {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::OutcomeUnknown,
                reason: "unexpected OutcomeUnknown operation tag",
            });
        }
        let tag = LeftOutOptions::read(&mut reader)?;
        let count = usize::try_from(reader.read_u32()?).map_err(|_| TextFormError::Malformed {
            expected: TextFormKind::OutcomeUnknown,
            reason: "batch count overflow",
        })?;
        if count == 0 || count > BATCH_ITEM_MAXIMUM {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::OutcomeUnknown,
                reason: "batch item count out of range",
            });
        }
        let (items, options) = read_items_of_lost_send(&mut reader, tag, count)?;
        reader.finish()?;
        let total_stored_bytes = items.iter().fold(0_usize, |total, item| {
            total.saturating_add(item.stored_bytes())
        });
        Ok(Self {
            batch: PreparedTaskSendBatch {
                items,
                total_stored_bytes,
            },
            options,
        })
    }
}

/// Opaque `OutcomeUnknown` token carrying a lost single root workflow start for `app.repeat`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutcomeUnknownWorkflowStart {
    pub start: PreparedWorkflowStart,
    /// The form of the workflow that the start names.
    pub form: WorkflowForm,
    /// Whether the retention class of the start was remembered and not compared.
    pub class: LeftOutOptions,
}

impl OutcomeUnknownWorkflowStart {
    pub fn to_text(&self) -> Result<String, TextFormError> {
        Self::checked_text_of(&self.start, self.form, self.class).map(|text| text.to_text())
    }

    /// Reads the text of a lost start.
    ///
    /// Errors: the refusal of [`decode_text_form`]; `Malformed` for bytes that hold no lost
    /// start, and for a remembered class of a start that names no version: a process
    /// remembers a class by its version, so no call makes such a start.
    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let bytes = decode_text_form(TextFormKind::OutcomeUnknown, text)?;
        Self::parse_bytes(&bytes)
    }

    /// Parses already-decoded `OutcomeUnknown` envelope bytes (single decode).
    pub(crate) fn parse_bytes(bytes: &[u8]) -> Result<Self, TextFormError> {
        let mut reader = BinaryReader::new(bytes, TextFormKind::OutcomeUnknown);
        let subtag = reader.read_u8()?;
        if subtag != OUTCOME_SUBTAG_WORKFLOW_START {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::OutcomeUnknown,
                reason: "unexpected OutcomeUnknown operation tag",
            });
        }
        let form = read_workflow_form(&mut reader)?;
        let class = LeftOutOptions::read(&mut reader)?;
        let start = read_prepared_workflow_start(&mut reader)?;
        reader.finish()?;
        match (class, start.version) {
            (LeftOutOptions::RememberedNotCompared, None) => Err(malformed(
                "a lost start with a remembered retention class names no version",
            )),
            (LeftOutOptions::RememberedNotCompared, Some(_))
            | (LeftOutOptions::AsTheCallReadThem, Some(_) | None) => {
                Ok(Self { start, form, class })
            }
        }
    }

    /// The text for a lost start of `start`, whose retention class is `class`, with its
    /// length checked.
    ///
    /// Errors: `TooLarge` for a text above its bound; a count or a length that its form cannot hold.
    pub(crate) fn checked_text_of(
        start: &PreparedWorkflowStart,
        form: WorkflowForm,
        class: LeftOutOptions,
    ) -> Result<CheckedTextForm, TextFormError> {
        let mut buf = Vec::with_capacity(start.encoded_input.len() + 128);
        buf.push(OUTCOME_SUBTAG_WORKFLOW_START);
        write_workflow_form(&mut buf, form);
        buf.push(class.byte());
        write_prepared_workflow_start(&mut buf, start)?;
        CheckedTextForm::new(TextFormKind::OutcomeUnknown, buf)
    }
}

/// Opaque `OutcomeUnknown` token carrying a lost root workflow start batch for `app.repeat`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutcomeUnknownWorkflowStartBatch {
    pub batch: PreparedWorkflowStartBatch,
    /// The form of the workflow that every item names.
    pub form: WorkflowForm,
}

impl OutcomeUnknownWorkflowStartBatch {
    pub fn to_text(&self) -> Result<String, TextFormError> {
        Self::checked_text_of(&self.batch, self.form).map(|text| text.to_text())
    }

    /// The text for a lost call of `batch`, with its length checked.
    ///
    /// Errors: `TooLarge` for a text above its bound; a count or a length that its form cannot hold.
    pub(crate) fn checked_text_of(
        batch: &PreparedWorkflowStartBatch,
        form: WorkflowForm,
    ) -> Result<CheckedTextForm, TextFormError> {
        let mut buf = Vec::with_capacity(batch.total_stored_bytes + batch.items.len() * 128);
        buf.push(OUTCOME_SUBTAG_WORKFLOW_START_BATCH);
        write_workflow_form(&mut buf, form);
        let count = u32::try_from(batch.items.len()).map_err(|_| TextFormError::Malformed {
            expected: TextFormKind::OutcomeUnknown,
            reason: "batch count overflow",
        })?;
        buf.extend_from_slice(&count.to_be_bytes());
        for item in &batch.items {
            write_prepared_workflow_start(&mut buf, item)?;
        }
        CheckedTextForm::new(TextFormKind::OutcomeUnknown, buf)
    }

    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let bytes = decode_text_form(TextFormKind::OutcomeUnknown, text)?;
        Self::parse_bytes(&bytes)
    }

    /// Parses already-decoded `OutcomeUnknown` envelope bytes (single decode).
    pub(crate) fn parse_bytes(bytes: &[u8]) -> Result<Self, TextFormError> {
        let mut reader = BinaryReader::new(bytes, TextFormKind::OutcomeUnknown);
        let subtag = reader.read_u8()?;
        if subtag != OUTCOME_SUBTAG_WORKFLOW_START_BATCH {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::OutcomeUnknown,
                reason: "unexpected OutcomeUnknown operation tag",
            });
        }
        let form = read_workflow_form(&mut reader)?;
        let count = usize::try_from(reader.read_u32()?).map_err(|_| TextFormError::Malformed {
            expected: TextFormKind::OutcomeUnknown,
            reason: "batch count overflow",
        })?;
        if count == 0 || count > BATCH_ITEM_MAXIMUM {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::OutcomeUnknown,
                reason: "batch item count out of range",
            });
        }
        let mut items = Vec::with_capacity(count);
        let mut total_stored_bytes: usize = 0;
        for _ in 0..count {
            let item = read_prepared_workflow_start(&mut reader)?;
            total_stored_bytes = total_stored_bytes.saturating_add(item.stored_bytes());
            items.push(item);
        }
        reader.finish()?;
        Ok(Self {
            batch: PreparedWorkflowStartBatch {
                items,
                total_stored_bytes,
            },
            form,
        })
    }
}

/// Writes the form of a workflow as one byte: 1 graph, 2 durable function.
pub(crate) fn write_workflow_form(buf: &mut Vec<u8>, form: WorkflowForm) {
    buf.push(match form {
        WorkflowForm::Graph => 1,
        WorkflowForm::DurableFunction => 2,
    });
}

/// Reads the form of a workflow.
///
/// Errors: [`TextFormError::Malformed`] for a byte that names no form.
pub(crate) fn read_workflow_form(
    reader: &mut BinaryReader<'_>,
) -> Result<WorkflowForm, TextFormError> {
    match reader.read_u8()? {
        1 => Ok(WorkflowForm::Graph),
        2 => Ok(WorkflowForm::DurableFunction),
        _ => Err(TextFormError::Malformed {
            expected: TextFormKind::OutcomeUnknown,
            reason: "invalid workflow form tag",
        }),
    }
}

pub(crate) fn write_prepared_workflow_start(
    buf: &mut Vec<u8>,
    item: &PreparedWorkflowStart,
) -> Result<(), TextFormError> {
    buf.extend_from_slice(item.workflow_run_id.as_bytes());
    write_len_prefixed(buf, item.workflow_name.as_bytes())?;
    match item.version {
        None => buf.push(0),
        Some(v) => {
            buf.push(1);
            buf.extend_from_slice(&v.to_be_bytes());
        }
    }
    match item.priority_override {
        None => buf.push(0),
        Some(p) => {
            buf.push(1);
            buf.extend_from_slice(&p.to_be_bytes());
        }
    }
    buf.extend_from_slice(&item.retention_class_id.to_be_bytes());
    buf.extend_from_slice(item.request_digest.as_bytes());
    write_len_prefixed(buf, &item.encoded_input)?;
    buf.extend_from_slice(&item.started_at.timestamp_micros().to_be_bytes());
    match item.due {
        WorkflowStartDue::Immediate => buf.push(0),
        WorkflowStartDue::At(at) => {
            buf.push(1);
            buf.extend_from_slice(&at.timestamp_micros().to_be_bytes());
        }
        WorkflowStartDue::AfterDelay(d) => {
            buf.push(2);
            buf.extend_from_slice(&d.as_secs().to_be_bytes());
            buf.extend_from_slice(&d.subsec_nanos().to_be_bytes());
        }
    }
    match item.deadline {
        WorkflowStartDeadline::OfVersion => buf.push(0),
        WorkflowStartDeadline::At(instant) => {
            buf.push(1);
            buf.extend_from_slice(&instant.timestamp_micros().to_be_bytes());
        }
        WorkflowStartDeadline::AfterDue(duration) => {
            buf.push(2);
            buf.extend_from_slice(&duration.as_secs().to_be_bytes());
            buf.extend_from_slice(&duration.subsec_nanos().to_be_bytes());
        }
        WorkflowStartDeadline::NoDeadline => buf.push(3),
    }
    match &item.once {
        None => buf.push(0),
        Some(once) => {
            buf.push(1);
            buf.extend_from_slice(once.key_digest.as_bytes());
            write_len_prefixed(buf, &once.encoded_key_text)?;
            match once.keep_micros {
                None => buf.push(0),
                Some(micros) => {
                    buf.push(1);
                    buf.extend_from_slice(&micros.to_be_bytes());
                }
            }
        }
    }
    write_declared_limit(buf, item.declared_run_limit.as_ref())?;
    match &item.trace {
        None => buf.push(0),
        Some(trace) => {
            buf.push(1);
            buf.extend_from_slice(trace.trace_id.as_bytes());
            write_len_prefixed(buf, trace.trace_carrier.as_bytes())?;
        }
    }
    Ok(())
}

pub(crate) fn read_prepared_workflow_start(
    reader: &mut BinaryReader<'_>,
) -> Result<PreparedWorkflowStart, TextFormError> {
    let workflow_run_id = reader.read_uuid()?;
    let workflow_name = reader.read_string()?;
    let version = match reader.read_u8()? {
        0 => None,
        1 => Some(reader.read_i16()?),
        _ => {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::OutcomeUnknown,
                reason: "invalid workflow version tag",
            });
        }
    };
    let priority_override = match reader.read_u8()? {
        0 => None,
        1 => Some(reader.read_i16()?),
        _ => {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::OutcomeUnknown,
                reason: "invalid priority_override tag",
            });
        }
    };
    let retention_class_id = reader.read_i16()?;
    let request_digest = reader.read_uuid()?;
    let encoded_input = reader.read_bytes()?;
    let started_at = reader.read_timestamp()?;
    let due = match reader.read_u8()? {
        0 => WorkflowStartDue::Immediate,
        1 => WorkflowStartDue::At(reader.read_timestamp()?),
        2 => WorkflowStartDue::AfterDelay(reader.read_duration()?),
        _ => {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::OutcomeUnknown,
                reason: "invalid WorkflowStartDue tag",
            });
        }
    };
    let deadline = match reader.read_u8()? {
        0 => WorkflowStartDeadline::OfVersion,
        1 => WorkflowStartDeadline::At(reader.read_timestamp()?),
        2 => WorkflowStartDeadline::AfterDue(reader.read_duration()?),
        3 => WorkflowStartDeadline::NoDeadline,
        _ => {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::OutcomeUnknown,
                reason: "invalid WorkflowStartDeadline tag",
            });
        }
    };
    let once = match reader.read_u8()? {
        0 => None,
        1 => {
            let key_digest = reader.read_uuid()?;
            let encoded_key_text = reader.read_bytes()?;
            let keep_micros = match reader.read_u8()? {
                0 => None,
                1 => Some(reader.read_i64()?),
                _ => {
                    return Err(TextFormError::Malformed {
                        expected: TextFormKind::OutcomeUnknown,
                        reason: "invalid once keep tag",
                    });
                }
            };
            Some(PreparedOnceKey {
                key_digest,
                encoded_key_text,
                keep_micros,
            })
        }
        _ => {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::OutcomeUnknown,
                reason: "invalid once key tag",
            });
        }
    };
    let declared_run_limit = read_declared_limit(reader)?;
    let trace = match reader.read_u8()? {
        0 => None,
        1 => {
            let trace_id = reader.read_uuid()?;
            let trace_carrier = reader.read_string()?;
            Some(WorkflowStartTrace {
                trace_id,
                trace_carrier,
            })
        }
        _ => {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::OutcomeUnknown,
                reason: "invalid trace tag",
            });
        }
    };

    Ok(PreparedWorkflowStart {
        workflow_run_id,
        workflow_name,
        version,
        priority_override,
        retention_class_id,
        request_digest,
        encoded_input,
        started_at,
        due,
        deadline,
        once,
        declared_run_limit,
        trace,
    })
}

pub(crate) fn write_len_prefixed(buf: &mut Vec<u8>, bytes: &[u8]) -> Result<(), TextFormError> {
    let len = u32::try_from(bytes.len()).map_err(|_| TextFormError::TooLarge {
        kind: TextFormKind::OutcomeUnknown,
        actual_bytes: bytes.len(),
        limit_bytes: TextFormKind::OutcomeUnknown.max_bytes(),
    })?;
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(bytes);
    Ok(())
}

pub(crate) fn write_prepared_task_send(
    buf: &mut Vec<u8>,
    item: &PreparedTaskSend,
) -> Result<(), TextFormError> {
    buf.extend_from_slice(item.task_run_id.as_bytes());
    write_len_prefixed(buf, item.task_name.as_bytes())?;
    match &item.queue_override {
        None => buf.push(0),
        Some(q) => {
            buf.push(1);
            write_len_prefixed(buf, q.as_bytes())?;
        }
    }
    buf.extend_from_slice(&item.priority.to_be_bytes());
    buf.extend_from_slice(&item.max_attempts.to_be_bytes());
    buf.extend_from_slice(&item.retention_class_id.to_be_bytes());
    buf.extend_from_slice(item.request_digest.as_bytes());
    write_len_prefixed(buf, &item.encoded_input)?;
    buf.extend_from_slice(&item.sent_at.timestamp_micros().to_be_bytes());
    write_due(buf, item.due);
    write_deadline(buf, item.deadline);
    match &item.once {
        None => buf.push(0),
        Some(once) => {
            buf.push(1);
            buf.extend_from_slice(once.key_digest.as_bytes());
            write_len_prefixed(buf, &once.encoded_key_text)?;
            match once.keep_micros {
                None => buf.push(0),
                Some(micros) => {
                    buf.push(1);
                    buf.extend_from_slice(&micros.to_be_bytes());
                }
            }
        }
    }
    write_declared_limit(buf, item.declared_run_limit.as_ref())?;
    write_trace(buf, item.trace.as_ref())?;
    Ok(())
}

/// Writes a due time: a tag byte and its value.
pub(crate) fn write_due(buf: &mut Vec<u8>, due: TaskSendDue) {
    match due {
        TaskSendDue::Immediate => buf.push(0),
        TaskSendDue::At(at) => {
            buf.push(1);
            buf.extend_from_slice(&at.timestamp_micros().to_be_bytes());
        }
        TaskSendDue::AfterDelay(d) => {
            buf.push(2);
            buf.extend_from_slice(&d.as_secs().to_be_bytes());
            buf.extend_from_slice(&d.subsec_nanos().to_be_bytes());
        }
    }
}

/// Writes a deadline: a tag byte, its scope and its value.
pub(crate) fn write_deadline(buf: &mut Vec<u8>, deadline: Option<TaskSendDeadline>) {
    match deadline {
        None => buf.push(0),
        Some(TaskSendDeadline::At { instant, scope }) => {
            buf.push(1);
            buf.extend_from_slice(&scope.to_db_code().to_be_bytes());
            buf.extend_from_slice(&instant.timestamp_micros().to_be_bytes());
        }
        Some(TaskSendDeadline::AfterDue { duration, scope }) => {
            buf.push(2);
            buf.extend_from_slice(&scope.to_db_code().to_be_bytes());
            buf.extend_from_slice(&duration.as_secs().to_be_bytes());
            buf.extend_from_slice(&duration.subsec_nanos().to_be_bytes());
        }
    }
}

/// Writes a declared run limit: a presence byte, the limit name, the scope
/// code, the key field of an input-field limit, and the key digest.
pub(crate) fn write_declared_limit(
    buf: &mut Vec<u8>,
    declared: Option<&DeclaredRunLimitBinding>,
) -> Result<(), TextFormError> {
    match declared {
        None => buf.push(0),
        Some(limit) => {
            buf.push(1);
            write_len_prefixed(buf, limit.limit_name.as_bytes())?;
            buf.extend_from_slice(&limit.keying.scope().as_i16().to_be_bytes());
            match &limit.keying {
                RunLimitKeying::InputField { key_field } => {
                    write_len_prefixed(buf, key_field.as_bytes())?;
                }
                RunLimitKeying::WholeLimit | RunLimitKeying::CreatingRun => {}
            }
            buf.extend_from_slice(limit.limit_key_digest.as_bytes());
        }
    }
    Ok(())
}

/// Writes a producer trace: a presence byte and its fields.
pub(crate) fn write_trace(
    buf: &mut Vec<u8>,
    trace: Option<&TaskSendTrace>,
) -> Result<(), TextFormError> {
    match trace {
        None => buf.push(0),
        Some(trace) => {
            buf.push(1);
            buf.extend_from_slice(trace.trace_id.as_bytes());
            write_len_prefixed(buf, trace.trace_carrier.as_bytes())?;
        }
    }
    Ok(())
}

pub(crate) struct BinaryReader<'a> {
    buf: &'a [u8],
    pos: usize,
    expected: TextFormKind,
}

impl<'a> BinaryReader<'a> {
    pub(crate) fn new(buf: &'a [u8], expected: TextFormKind) -> Self {
        Self {
            buf,
            pos: 0,
            expected,
        }
    }

    pub(crate) fn take(&mut self, n: usize) -> Result<&'a [u8], TextFormError> {
        let end = self.pos.checked_add(n).ok_or(TextFormError::Malformed {
            expected: self.expected,
            reason: "length overflow",
        })?;
        if end > self.buf.len() {
            return Err(TextFormError::Malformed {
                expected: self.expected,
                reason: "unexpected end of payload",
            });
        }
        let slice = &self.buf[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    pub(crate) fn read_u8(&mut self) -> Result<u8, TextFormError> {
        Ok(self.take(1)?[0])
    }

    pub(crate) fn read_i16(&mut self) -> Result<i16, TextFormError> {
        let s = self.take(2)?;
        Ok(i16::from_be_bytes([s[0], s[1]]))
    }

    pub(crate) fn read_u16(&mut self) -> Result<u16, TextFormError> {
        let s = self.take(2)?;
        Ok(u16::from_be_bytes([s[0], s[1]]))
    }

    pub(crate) fn read_i32(&mut self) -> Result<i32, TextFormError> {
        let s = self.take(4)?;
        Ok(i32::from_be_bytes([s[0], s[1], s[2], s[3]]))
    }

    pub(crate) fn read_u32(&mut self) -> Result<u32, TextFormError> {
        let s = self.take(4)?;
        Ok(u32::from_be_bytes([s[0], s[1], s[2], s[3]]))
    }

    pub(crate) fn read_i64(&mut self) -> Result<i64, TextFormError> {
        let s = self.take(8)?;
        Ok(i64::from_be_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }

    pub(crate) fn read_u64(&mut self) -> Result<u64, TextFormError> {
        let s = self.take(8)?;
        Ok(u64::from_be_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }

    pub(crate) fn read_uuid(&mut self) -> Result<Uuid, TextFormError> {
        let s = self.take(16)?;
        let mut arr = [0_u8; 16];
        arr.copy_from_slice(s);
        Ok(Uuid::from_bytes(arr))
    }

    pub(crate) fn read_bytes(&mut self) -> Result<Vec<u8>, TextFormError> {
        let len = usize::try_from(self.read_u32()?).map_err(|_| TextFormError::Malformed {
            expected: self.expected,
            reason: "field length overflow",
        })?;
        Ok(self.take(len)?.to_vec())
    }

    pub(crate) fn read_string(&mut self) -> Result<String, TextFormError> {
        let bytes = self.read_bytes()?;
        String::from_utf8(bytes).map_err(|_| TextFormError::Malformed {
            expected: self.expected,
            reason: "invalid UTF-8 string in payload",
        })
    }

    pub(crate) fn read_timestamp(&mut self) -> Result<DateTime<Utc>, TextFormError> {
        let micros = self.read_i64()?;
        Utc.timestamp_micros(micros)
            .single()
            .ok_or(TextFormError::Malformed {
                expected: self.expected,
                reason: "out-of-range timestamp",
            })
    }

    pub(crate) fn read_duration(&mut self) -> Result<Duration, TextFormError> {
        let secs = self.read_u64()?;
        let nanos = self.read_u32()?;
        if nanos >= 1_000_000_000 {
            return Err(TextFormError::Malformed {
                expected: self.expected,
                reason: "invalid duration subsec nanos",
            });
        }
        Ok(Duration::new(secs, nanos))
    }

    pub(crate) fn finish(self) -> Result<(), TextFormError> {
        if self.pos != self.buf.len() {
            return Err(TextFormError::Malformed {
                expected: self.expected,
                reason: "trailing bytes in payload",
            });
        }
        Ok(())
    }
}

fn malformed(reason: &'static str) -> TextFormError {
    TextFormError::Malformed {
        expected: TextFormKind::OutcomeUnknown,
        reason,
    }
}

/// Reads a due time written by [`write_due`].
pub(crate) fn read_due(reader: &mut BinaryReader<'_>) -> Result<TaskSendDue, TextFormError> {
    match reader.read_u8()? {
        0 => Ok(TaskSendDue::Immediate),
        1 => Ok(TaskSendDue::At(reader.read_timestamp()?)),
        2 => Ok(TaskSendDue::AfterDelay(reader.read_duration()?)),
        _ => Err(malformed("invalid TaskSendDue tag")),
    }
}

fn read_deadline_scope(reader: &mut BinaryReader<'_>) -> Result<DeadlineScope, TextFormError> {
    let scope_code = reader.read_i16()?;
    DeadlineScope::from_db_code(scope_code).ok_or(malformed("invalid deadline scope code"))
}

/// Reads a deadline written by [`write_deadline`].
pub(crate) fn read_deadline(
    reader: &mut BinaryReader<'_>,
) -> Result<Option<TaskSendDeadline>, TextFormError> {
    match reader.read_u8()? {
        0 => Ok(None),
        1 => {
            let scope = read_deadline_scope(reader)?;
            let instant = reader.read_timestamp()?;
            Ok(Some(TaskSendDeadline::At { instant, scope }))
        }
        2 => {
            let scope = read_deadline_scope(reader)?;
            let duration = reader.read_duration()?;
            Ok(Some(TaskSendDeadline::AfterDue { duration, scope }))
        }
        _ => Err(malformed("invalid TaskSendDeadline tag")),
    }
}

/// Reads a declared run limit written by [`write_declared_limit`].
pub(crate) fn read_declared_limit(
    reader: &mut BinaryReader<'_>,
) -> Result<Option<DeclaredRunLimitBinding>, TextFormError> {
    match reader.read_u8()? {
        0 => Ok(None),
        1 => {
            let limit_name = reader.read_string()?;
            let keying = match reader.read_i16()? {
                1 => RunLimitKeying::WholeLimit,
                2 => RunLimitKeying::InputField {
                    key_field: reader.read_string()?,
                },
                3 => RunLimitKeying::CreatingRun,
                _ => return Err(malformed("invalid run limit scope code")),
            };
            let limit_key_digest = reader.read_uuid()?;
            Ok(Some(DeclaredRunLimitBinding {
                limit_name,
                keying,
                limit_key_digest,
            }))
        }
        _ => Err(malformed("invalid declared_run_limit tag")),
    }
}

/// Reads a producer trace written by [`write_trace`].
pub(crate) fn read_trace(
    reader: &mut BinaryReader<'_>,
) -> Result<Option<TaskSendTrace>, TextFormError> {
    match reader.read_u8()? {
        0 => Ok(None),
        1 => {
            let trace_id = reader.read_uuid()?;
            let trace_carrier = reader.read_string()?;
            Ok(Some(TaskSendTrace {
                trace_id,
                trace_carrier,
            }))
        }
        _ => Err(malformed("invalid trace tag")),
    }
}

pub(crate) fn read_prepared_task_send(
    reader: &mut BinaryReader<'_>,
) -> Result<PreparedTaskSend, TextFormError> {
    let task_run_id = reader.read_uuid()?;
    let task_name = reader.read_string()?;
    let queue_override = match reader.read_u8()? {
        0 => None,
        1 => Some(reader.read_string()?),
        _ => {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::OutcomeUnknown,
                reason: "invalid queue_override tag",
            });
        }
    };
    let priority = reader.read_i16()?;
    let max_attempts = reader.read_i16()?;
    let retention_class_id = reader.read_i16()?;
    let request_digest = reader.read_uuid()?;
    let encoded_input = reader.read_bytes()?;
    let sent_at = reader.read_timestamp()?;
    let due = read_due(reader)?;
    let deadline = read_deadline(reader)?;
    let once = match reader.read_u8()? {
        0 => None,
        1 => {
            let key_digest = reader.read_uuid()?;
            let encoded_key_text = reader.read_bytes()?;
            let keep_micros = match reader.read_u8()? {
                0 => None,
                1 => Some(reader.read_i64()?),
                _ => {
                    return Err(TextFormError::Malformed {
                        expected: TextFormKind::OutcomeUnknown,
                        reason: "invalid once keep tag",
                    });
                }
            };
            Some(PreparedOnceKey {
                key_digest,
                encoded_key_text,
                keep_micros,
            })
        }
        _ => {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::OutcomeUnknown,
                reason: "invalid once key tag",
            });
        }
    };
    let declared_run_limit = read_declared_limit(reader)?;
    let trace = read_trace(reader)?;

    Ok(PreparedTaskSend {
        task_run_id,
        task_name,
        queue_override,
        priority,
        max_attempts,
        retention_class_id,
        request_digest,
        encoded_input,
        sent_at,
        due,
        deadline,
        once,
        declared_run_limit,
        trace,
    })
}

// ---------------------------------------------------------------------------
// Repeat protocol for task sends, send batches, and operator commands
// ---------------------------------------------------------------------------

static LOAD_REPEAT_RETENTION_CLASSES: TypedStatement = TypedStatement::new(
    "repeat_load_retention_classes",
    "SELECT retention_class_id, family, kind, leaf_days \
     FROM horsies.horsies_retention_classes \
     WHERE retention_class_id = ANY($1::smallint[])",
    &[ParameterType::Int2Array],
);

static PROBE_PARTITION_RANGES_FOR_REPEAT: TypedStatement = TypedStatement::new(
    "repeat_probe_partition_ranges",
    concat!(
        "SELECT u.item_index, u.task_run_id AS run_id, p.range_id, p.state, p.purged_at, \
            p.run_rows_lost_at, \
            (u.run_leaf IS NOT NULL AND to_regclass('horsies.' || u.run_leaf) IS NULL) \
                AS run_leaf_missing \
     FROM unnest($1::integer[], $2::smallint[], $3::uuid[], $4::text[]) \
          AS u(item_index, retention_class_id, task_run_id, run_leaf) \
     LEFT JOIN ",
        range_of_id!("u.retention_class_id", "u.task_run_id"),
        ""
    ),
    &[
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::UuidArray,
        ParameterType::TextArray,
    ],
);

/// What the id range of one item says about a run that has no row, from a row of
/// [`PROBE_PARTITION_RANGES_FOR_REPEAT`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RangeOfRepeat {
    /// Rows of the range are gone, by retention or by a drop outside it: whether the
    /// first call committed cannot be known.
    RowsRemoved { range_id: i32 },
    /// The range is closed and keeps its rows: the first call did not commit.
    Closed { range_id: i32 },
    /// The range is open and keeps its rows.
    Open,
    /// No range is recorded for the id.
    NotRecorded,
}

/// Reads the item index of `row`, and what its range says.
///
/// Errors: a column does not decode, or a state outside its set.
fn range_of_repeat(row: &Row) -> Result<(usize, RangeOfRepeat), BrokerError> {
    let statement = &PROBE_PARTITION_RANGES_FOR_REPEAT;
    let stored_index: i32 = column(row, statement, "item_index")?;
    let index: usize = count_column(statement.name(), "item_index", stored_index)?;
    let run_id: Uuid = column(row, statement, "run_id")?;
    let range_id: Option<i32> = column(row, statement, "range_id")?;
    let state: Option<i16> = column(row, statement, "state")?;
    let purged_at: Option<DateTime<Utc>> = column(row, statement, "purged_at")?;
    let lost_at: Option<DateTime<Utc>> = column(row, statement, "run_rows_lost_at")?;
    let run_leaf_missing: bool = column(row, statement, "run_leaf_missing")?;
    let rows_removed = purged_at.is_some() || run_leaf_missing || loss_reaches(run_id, lost_at);
    let range = match (range_id, state) {
        (Some(range_id), Some(3..=5)) => RangeOfRepeat::RowsRemoved { range_id },
        (Some(range_id), Some(1 | 2)) if rows_removed => RangeOfRepeat::RowsRemoved { range_id },
        (Some(range_id), Some(2)) => RangeOfRepeat::Closed { range_id },
        (Some(_), Some(1)) => RangeOfRepeat::Open,
        (None, _) => RangeOfRepeat::NotRecorded,
        (Some(range_id), other) => {
            return Err(BrokerError::RowDecode(RowDecodeError::Shape {
                statement: statement.name(),
                reason: format!("unexpected range_id={range_id} state={other:?}"),
            }))
        }
    };
    Ok((index, range))
}

/// The name of the leaf of `table` that holds `run_id` in the period class
/// `class_id`; `None` for a forever class and for an id with no time.
///
/// Errors: the name does not fit an identifier.
fn period_run_leaf(
    table: &str,
    class_id: i16,
    run_id: Uuid,
    meta: Option<&ClassMeta>,
) -> Result<Option<String>, ContractBreach> {
    match (meta, uuid7_birth_at(run_id)) {
        (Some(ClassMeta::Period { leaf_days }), Some(birth)) => {
            let (lower_date, _) = aligned_range_for_date(birth.date_naive(), *leaf_days);
            period_leaf_name(table, class_id, lower_date).map(|leaf| Some(leaf.as_str().to_owned()))
        }
        (Some(ClassMeta::Forever) | None, _) | (Some(ClassMeta::Period { .. }), None) => Ok(None),
    }
}

static LOOKUP_REPLAYED_KEYS: TypedStatement = TypedStatement::new(
    "repeat_lookup_replayed_keys",
    "SELECT key_digest, subject_id, request_digest, state, end_kind, \
            CASE WHEN expires_at IS NOT NULL AND isfinite(expires_at) \
                 THEN expires_at \
                 ELSE NULL \
            END AS expires_at \
     FROM horsies.horsies_idempotency_keys \
     WHERE key_digest = ANY($1::uuid[])",
    &[ParameterType::UuidArray],
);

static REPEAT_COMMIT_WAITS_FOR_REPLICATION: TypedStatement = TypedStatement::new(
    "repeat_commit_waits_for_replication",
    "SELECT horsies.horsies_commit_waits_for_replication()",
    &[],
);

/// Waits until no transaction holds the root start id lock of one of the
/// ids: a start holds that lock until its transaction ends. The locks end
/// with the statement.
static WAIT_FOR_OPEN_STARTS: TypedStatement = TypedStatement::new(
    "repeat_wait_for_open_starts",
    "WITH sorted AS MATERIALIZED ( \
         SELECT DISTINCT horsies.horsies_workflow_run_lock_key(u.id) AS k \
         FROM unnest($2::uuid[]) AS u(id) \
         ORDER BY k \
     ) \
     SELECT pg_advisory_xact_lock_shared($1, k) FROM sorted",
    &[ParameterType::Int4, ParameterType::UuidArray],
);

static PROBE_OPERATOR_COMMAND_REPEAT: TypedStatement = TypedStatement::new(
    "repeat_probe_operator_command",
    "SELECT \
         c.command_id, \
         c.kind, \
         c.subject_id, \
         c.subject_number, \
         c.answer, \
         c.applied_at, \
         c.answer_detail, \
         CASE WHEN m.deleted_below IS NOT NULL AND isfinite(m.deleted_below) \
              THEN m.deleted_below \
              ELSE NULL \
         END AS deleted_below, \
         coalesce( \
             horsies.horsies_uuid_time($1) - ($2::bigint * interval '1 second') < m.deleted_below, \
             false \
         ) AS lost_to_retention \
     FROM (SELECT 1) AS _probe \
     LEFT JOIN horsies.horsies_operator_commands c ON c.command_id = $1 \
     LEFT JOIN horsies.horsies_sweep_marks m ON m.record_kind = 2",
    &[ParameterType::Uuid, ParameterType::Int8],
);

/// Result of repeating a send or send batch after an unknown commit outcome.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RepeatOutcome<T> {
    /// Request resolved: `first_call_committed = true` when the original call
    /// had already committed; `false` when this repeat committed it now.
    Repaired {
        first_call_committed: bool,
        answer: T,
    },
    /// First call definitely did not commit, and this repeat wrote nothing.
    RefusedFirstCallNotCommitted { cause: NotCommittedCause },
    /// A record that the repeat needs is gone, by retention or by a drop outside it:
    /// it can no longer know whether the first call committed, or what it answered.
    OutcomeUnknowable { removed: RemovedRecord },
}

/// Why a repeat of a call whose first copy did not commit wrote nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotCommittedCause {
    /// The partition range of a run is closed with no purged rows, and the
    /// record is absent.
    RangeClosed {
        retention_class_id: i16,
        range_id: i32,
    },
    /// The process remembered options of the definition, and the registry has
    /// other ones now. No first copy can commit any more. Only a send and the
    /// start of one workflow run have this cause.
    OptionsOfDefinitionDiffer,
}

/// The refusal text of [`NotCommittedCause::OptionsOfDefinitionDiffer`].
pub(crate) const NOT_COMMITTED_AND_OPTIONS_DIFFER: &str =
    "the first call did not commit, and the definition has other options now than when the \
     call was made";

/// Whether a repeat may write its call when it finds no first copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RepeatWrite {
    /// The options are the ones that the call read from the registry, or the registry still
    /// has the remembered ones.
    Allowed,
    /// The process remembered options of the definition, and the registry has other ones
    /// now. The repeat writes nothing.
    OptionsOfDefinitionDiffer,
}

/// The record that is gone, or that retention started to remove.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemovedRecord {
    /// The rows of the id range that covers a run of the call: the range is
    /// detaching, dropped, pinned or purged, or its partition was dropped outside
    /// retention.
    IdRange {
        retention_class_id: i16,
        range_id: i32,
    },
    /// The key row of an item that the first call answered with the run of
    /// its key: the row is deleted, or names the run of a later request.
    KeyOfItem { key_digest: Uuid },
}

/// Probe result for repeating an operator command by its `command_id`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OperatorCommandRepeatProbe {
    /// Command already committed and recorded its answer.
    AlreadyApplied {
        command_id: Uuid,
        kind: i16,
        subject_id: Option<Uuid>,
        subject_number: Option<i32>,
        answer: i16,
        applied_at: DateTime<Utc>,
        answer_detail: Option<Vec<u8>>,
    },
    /// Record is absent and newer than the sweep mark minus clock skew: the
    /// first call did not commit and may be applied now.
    NotCommitted,
    /// Record is absent and older than the sweep mark minus clock skew:
    /// retention may have swept the record.
    LostToRetention {
        command_id: Uuid,
        deleted_below: DateTime<Utc>,
    },
}

struct ReplayedKeyRow {
    subject_id: Uuid,
    request_digest: Uuid,
    state: i16,
    end_kind: ReplayedRunEnd,
    expires_at: Option<DateTime<Utc>>,
}

impl ReplayedKeyRow {
    /// How the run of the key ended, and until when the key names it: both
    /// only for a key whose run ended.
    fn end_and_window(&self) -> (ReplayedRunEnd, Option<DateTime<Utc>>) {
        match self.state == 2 {
            true => (self.end_kind, self.expires_at),
            false => (ReplayedRunEnd::NotEnded, None),
        }
    }
}

struct ProbedTaskRun {
    request_digest: Option<Uuid>,
    answer: TaskAnswerFacts,
}

#[derive(Debug, Clone, Copy)]
enum ClassMeta {
    Period { leaf_days: u16 },
    Forever,
}

/// Repeats a single prepared task send after an `OutcomeUnknown` failure.
/// `write` and the answers are as in [`repeat_task_send_batch`].
pub async fn repeat_task_send(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    item: &PreparedTaskSend,
    write: RepeatWrite,
) -> Result<RepeatOutcome<SendTaskAnswer>, RepeatSendError> {
    repeat_task_send_with_lineage(pool, log, drain, item, None, write).await
}

/// Repeats a single prepared task send with explicit lineage after an
/// `OutcomeUnknown` failure. `write` and the answers are as in
/// [`repeat_task_send_batch`].
pub async fn repeat_task_send_with_lineage(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    item: &PreparedTaskSend,
    lineage: Option<SendTaskLineage>,
    write: RepeatWrite,
) -> Result<RepeatOutcome<SendTaskAnswer>, RepeatSendError> {
    match look_for_first_copy_of_send_items(pool, log, std::slice::from_ref(item)).await? {
        FirstCopyLook::Answered(outcome) => outcome_of_one_send(outcome),
        FirstCopyLook::MustWrite(absent) => {
            write_of_repeated_send(pool, log, drain, item, lineage, (absent, write)).await
        }
    }
}

/// The batch that repeats the single send of `item`. Pure.
pub fn batch_of_one_send(item: &PreparedTaskSend) -> PreparedTaskSendBatch {
    PreparedTaskSendBatch {
        total_stored_bytes: item.stored_bytes(),
        items: vec![item.clone()],
    }
}

/// The outcome of the repeat of one send, from the outcome of its batch of one item
/// ([`batch_of_one_send`]). Pure.
///
/// Errors: a row decode error for a repaired answer that holds no item.
pub fn outcome_of_one_send(
    outcome: RepeatOutcome<SendTaskBatchAnswer>,
) -> Result<RepeatOutcome<SendTaskAnswer>, RepeatSendError> {
    match outcome {
        RepeatOutcome::Repaired {
            first_call_committed,
            answer,
        } => {
            let outcome = answer.items.into_iter().next().ok_or_else(|| {
                BrokerError::RowDecode(RowDecodeError::Shape {
                    statement: "repeat_task_send",
                    reason: "single-item repeat produced no item outcome".to_owned(),
                })
            })?;
            Ok(RepeatOutcome::Repaired {
                first_call_committed,
                answer: SendTaskAnswer { item: outcome },
            })
        }
        RepeatOutcome::RefusedFirstCallNotCommitted { cause } => {
            Ok(RepeatOutcome::RefusedFirstCallNotCommitted { cause })
        }
        RepeatOutcome::OutcomeUnknowable { removed } => {
            Ok(RepeatOutcome::OutcomeUnknowable { removed })
        }
    }
}

/// Repeats a prepared task send batch after an `OutcomeUnknown` failure.
///
/// Protocol:
/// 1. Leaf-named probe against `horsies_task_runs` leaves in autocommit
///    (handling SQLSTATE `42P01` cleanly without aborting any transaction).
/// 2. If found: verifies `request_digest`, answers an item with no run of its
///    own from its key row, waits for synchronous replication, and returns
///    `Repaired { first_call_committed: true, answer }`; `OutcomeUnknowable`
///    when retention removed the record of an item.
/// 3. If absent: probes `horsies_partition_ranges` for every period item.
///    Checks `Detaching (3)` / `Dropped (4)` / `Pinned (5)` / purged ranges
///    (`OutcomeUnknowable`) BEFORE `Closed (2)`, which looks for the runs
///    once more, then answers `RefusedFirstCallNotCommitted`.
/// 4. If all period ranges are `Open (1)` (or Forever): executes
///    [`send_task_batch`] with [`SendMode::Repeat`] (skipping
///    `MAX_CLIENT_CLOCK_SKEW`). The send waits for a first copy that still
///    commits: at the lock of a limit key, at a key row, or at a run id. A
///    send that is refused looks for the runs once more, so the refusal of a
///    limit that the first copy filled, or of a run id that it took, answers
///    `first_call_committed = true`.
/// 5. With [`RepeatWrite::OptionsOfDefinitionDiffer`] it does not send. It goes
///    on as after a send that was refused with
///    [`SendTaskError::OptionsOfDefinitionDiffer`]: the runs of the first copy
///    answer the call; with no run and a first copy that can still commit it
///    answers [`RepeatSendError::RefusedWhileFirstCanCommit`]; else it answers
///    `RefusedFirstCallNotCommitted`.
///
/// This function does not read the options of the definition: the caller
/// compares them and gives `write`.
///
/// Limit: a deadline that passed refuses the send before it waits, so a first
/// copy with no run limit can commit after that refusal. Its run ends at the
/// deadline, with no attempt.
pub async fn repeat_task_send_batch(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    batch: &PreparedTaskSendBatch,
    write: RepeatWrite,
) -> Result<RepeatOutcome<SendTaskBatchAnswer>, RepeatSendError> {
    repeat_task_send_batch_with_lineage(pool, log, drain, batch, None, write).await
}

/// Repeats a prepared task send batch with explicit lineage after an
/// `OutcomeUnknown` failure, as [`repeat_task_send_batch`].
pub async fn repeat_task_send_batch_with_lineage(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    batch: &PreparedTaskSendBatch,
    lineage: Option<SendTaskLineage>,
    write: RepeatWrite,
) -> Result<RepeatOutcome<SendTaskBatchAnswer>, RepeatSendError> {
    match look_for_first_copy_of_sends(pool, log, batch).await? {
        FirstCopyLook::Answered(outcome) => Ok(outcome),
        FirstCopyLook::MustWrite(absent) => {
            write_of_repeated_sends(pool, log, drain, batch, lineage, (absent, write)).await
        }
    }
}

/// What a repeat of a send or of a start found when it looked for the first copy of its
/// call.
pub enum FirstCopyLook<A> {
    /// The call has its answer with no write of the repeat: from the runs of the
    /// first copy, or from the state of the id ranges of its runs.
    Answered(RepeatOutcome<A>),
    /// No leaf holds a run of the call, and each id range is open: the repeat must
    /// write ([`write_of_repeated_sends`], [`write_of_repeated_starts`]).
    MustWrite(AbsentFirstCopy),
}

/// What the look of a repeat keeps for its write: the retention classes of the items.
pub struct AbsentFirstCopy {
    class_meta: HashMap<i16, ClassMeta>,
}

/// Looks for the first copy of the send of `batch`: the steps 1 to 3 of
/// [`repeat_task_send_batch`]. It writes nothing and reads no option of the
/// definition, so a caller that must compare options with the registry does that
/// only after [`FirstCopyLook::MustWrite`].
///
/// Errors: a batch with no item or with too many; the failure of the look.
pub async fn look_for_first_copy_of_sends(
    pool: &CorePool,
    log: StatementLog,
    batch: &PreparedTaskSendBatch,
) -> Result<FirstCopyLook<SendTaskBatchAnswer>, RepeatSendError> {
    look_for_first_copy_of_send_items(pool, log, &batch.items).await
}

/// As [`look_for_first_copy_of_sends`], borrowing `items` directly so a single
/// send repeat does not clone the item into a one-element batch.
pub(crate) async fn look_for_first_copy_of_send_items(
    pool: &CorePool,
    log: StatementLog,
    items: &[PreparedTaskSend],
) -> Result<FirstCopyLook<SendTaskBatchAnswer>, RepeatSendError> {
    if items.is_empty() {
        return Err(SendTaskError::from(SendValidationError::BatchEmpty).into());
    }
    if items.len() > BATCH_ITEM_MAXIMUM {
        let over = SendValidationError::BatchOverMaximum {
            count: items.len(),
            maximum: BATCH_ITEM_MAXIMUM,
        };
        return Err(SendTaskError::from(over).into());
    }

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &LOAD_REPEAT_RETENTION_CLASSES, deadline).await?;

    let class_meta = load_repeat_classes(&mut conn, log, items, deadline).await?;
    let found = first_copy_of_sends(&mut conn, log, items, &class_meta, deadline).await?;
    if let Some(outcome) = found {
        return Ok(FirstCopyLook::Answered(outcome));
    }
    let absent = answer_of_absent_sends(&mut conn, log, items, &class_meta, deadline).await?;
    match absent {
        Some(outcome) => Ok(FirstCopyLook::Answered(outcome)),
        None => Ok(FirstCopyLook::MustWrite(AbsentFirstCopy { class_meta })),
    }
}

/// Single-item form of [`write_of_repeated_sends`] that writes `item` without
/// cloning it into a [`PreparedTaskSendBatch`].
pub(crate) async fn write_of_repeated_send(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    item: &PreparedTaskSend,
    lineage: Option<SendTaskLineage>,
    (absent, write): (AbsentFirstCopy, RepeatWrite),
) -> Result<RepeatOutcome<SendTaskAnswer>, RepeatSendError> {
    let written = match write {
        RepeatWrite::Allowed => {
            send_task_with_lineage(pool, log, drain, item, lineage, SendMode::Repeat).await
        }
        RepeatWrite::OptionsOfDefinitionDiffer => Err(SendTaskError::OptionsOfDefinitionDiffer {
            task_name: item.task_name.clone(),
        }),
    };
    match written {
        Ok(answer) => Ok(RepeatOutcome::Repaired {
            first_call_committed: false,
            answer,
        }),
        Err(ended) => {
            let outcome = after_ended_sends(
                pool,
                log,
                std::slice::from_ref(item),
                &absent.class_meta,
                ended,
            )
            .await?;
            outcome_of_one_send(outcome)
        }
    }
}

/// The write of a repeat whose look found no first copy (`absent`): the steps 4
/// and 5 of [`repeat_task_send_batch`]. The look gave its connection back, so
/// the write does not hold two connections of a tight pool.
///
/// Errors: as [`repeat_task_send_batch`].
pub async fn write_of_repeated_sends(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    batch: &PreparedTaskSendBatch,
    lineage: Option<SendTaskLineage>,
    (absent, write): (AbsentFirstCopy, RepeatWrite),
) -> Result<RepeatOutcome<SendTaskBatchAnswer>, RepeatSendError> {
    let Some(first_item) = batch.items.first() else {
        return Err(SendTaskError::from(SendValidationError::BatchEmpty).into());
    };
    let written = match write {
        RepeatWrite::Allowed => {
            send_task_batch_with_lineage(pool, log, drain, batch, lineage, SendMode::Repeat).await
        }
        RepeatWrite::OptionsOfDefinitionDiffer => Err(SendTaskError::OptionsOfDefinitionDiffer {
            task_name: first_item.task_name.clone(),
        }),
    };
    match written {
        Ok(answer) => Ok(RepeatOutcome::Repaired {
            first_call_committed: false,
            answer,
        }),
        Err(ended) => after_ended_sends(pool, log, &batch.items, &absent.class_meta, ended).await,
    }
}

/// Why a repeat of a send gave no answer of the send.
#[derive(Debug, thiserror::Error)]
pub enum RepeatSendError {
    /// The send of the repeat was refused, and no first copy can commit any more; or the
    /// repeat itself failed, which says nothing about the first copy.
    #[error(transparent)]
    Send(#[from] SendTaskError),
    /// The send of the repeat was refused and wrote nothing. The first copy can still commit.
    #[error("the repeat was refused, and the first copy can still commit: {refusal}")]
    RefusedWhileFirstCanCommit {
        refusal: SendTaskError,
        first: UnsettledFirstCopy,
    },
}

impl From<BrokerError> for RepeatSendError {
    fn from(error: BrokerError) -> Self {
        Self::Send(error.into())
    }
}

/// What the end of a repeat's own write says about the first copy of the call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EndOfRepeat {
    /// The write was refused. A first copy that committed while the write
    /// waited for it can be the cause: it fills the limit, holds the place or
    /// has the run id. So does a repeat of an attempt that lost its claim: the
    /// first copy of the same attempt can have committed before.
    Refused,
    /// The id range of a run is not open.
    RangeNotOpen,
    /// A fault of the database, or the lost reply of the write itself: it says
    /// nothing about the first copy.
    SaysNothing,
}

/// What the end `ended` of the repeat's own send says. Pure.
pub(crate) fn end_of_send(ended: &SendTaskError) -> EndOfRepeat {
    match ended {
        SendTaskError::Broker(error) if is_unique_violation(error) || is_claim_lost(error) => {
            EndOfRepeat::Refused
        }
        SendTaskError::Broker(_) | SendTaskError::OutcomeUnknown { .. } => EndOfRepeat::SaysNothing,
        SendTaskError::IdRangeNotOpen { .. } => EndOfRepeat::RangeNotOpen,
        SendTaskError::Validation(_)
        | SendTaskError::ClusterSettingsNotRegistered
        | SendTaskError::ValueOverRegisteredLimit { .. }
        | SendTaskError::BatchTooLarge { .. }
        | SendTaskError::ClientClockSkewTooLarge { .. }
        | SendTaskError::DueTimeOverMaximum { .. }
        | SendTaskError::DeadlineNotAfterDueTime { .. }
        | SendTaskError::DeadlineOverMaximum { .. }
        | SendTaskError::RetentionClassNotRegistered { .. }
        | SendTaskError::TaskNotRegistered { .. }
        | SendTaskError::TaskNotQueued { .. }
        | SendTaskError::QueueNotRegistered { .. }
        | SendTaskError::QueueNotServedForTaskMode { .. }
        | SendTaskError::RunLimitOfDefinitionDiffers { .. }
        | SendTaskError::OptionsOfDefinitionDiffer { .. }
        | SendTaskError::KeyConflict { .. }
        | SendTaskError::RunLimitFull { .. }
        | SendTaskError::TaskRunIdConflict { .. } => EndOfRepeat::Refused,
    }
}

/// Whether a row met a unique index (SQLSTATE 23505): the run of the first copy
/// holds a place of the run limit, or waits for one. Pure.
fn is_unique_violation(error: &BrokerError) -> bool {
    matches!(
        error,
        BrokerError::Statement(StatementFailure::StatementRefused {
            cause: RefusalCause::Server(server),
            ..
        }) if server.code().code() == "23505"
    )
}

/// Whether the attempt that makes the repeat no longer holds its claim. Pure.
fn is_claim_lost(error: &BrokerError) -> bool {
    matches!(error, BrokerError::Statement(failure) if is_claim_of_call_lost(failure))
}

/// The answer of a repeat whose own send ended with `ended`: a refusal looks
/// for the runs of the first copy once more, and they answer the call.
///
/// Errors: [`RepeatSendError::RefusedWhileFirstCanCommit`], when no leaf holds a run of the
/// call, each id range is open and a first copy can still commit; the error of
/// [`answer_of_final_refusal`] when none can; the failure of the second look.
async fn after_ended_sends(
    pool: &CorePool,
    log: StatementLog,
    items: &[PreparedTaskSend],
    class_meta: &HashMap<i16, ClassMeta>,
    ended: SendTaskError,
) -> Result<RepeatOutcome<SendTaskBatchAnswer>, RepeatSendError> {
    let end = end_of_send(&ended);
    if end == EndOfRepeat::SaysNothing {
        return Err(ended.into());
    }
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &LOAD_REPEAT_RETENTION_CLASSES, deadline).await?;
    let ids: Vec<Uuid> = items.iter().map(|item| item.task_run_id).collect();
    // The lock before the look: a copy that ended before it has committed its runs by then.
    let first = first_copy_of_call(&mut conn, log, &ids, deadline).await?;
    let found = first_copy_of_sends(&mut conn, log, items, class_meta, deadline).await?;
    if let Some(outcome) = found {
        return Ok(outcome);
    }
    if end == EndOfRepeat::RangeNotOpen {
        let absent = classify_absent_batch_ranges(&mut conn, log, items, class_meta, deadline);
        if let Some(outcome) = absent.await? {
            return Ok(outcome);
        }
    }
    let options_differ = matches!(ended, SendTaskError::OptionsOfDefinitionDiffer { .. });
    match first {
        FirstCopy::CannotCommit => answer_of_final_refusal(ended, options_differ),
        FirstCopy::Unsettled(first) => Err(RepeatSendError::RefusedWhileFirstCanCommit {
            refusal: ended,
            first,
        }),
    }
}

/// The answer of a repeat of a send or of a start that `refusal` stopped, when the call has
/// no run and no first copy can commit any more. `options_differ` says that `refusal` is the
/// one of options that differ: they stopped the repeat before its write, so the answer is
/// that the first call did not commit. Pure.
///
/// Errors: every other `refusal`.
fn answer_of_final_refusal<A, R, E: From<R>>(
    refusal: R,
    options_differ: bool,
) -> Result<RepeatOutcome<A>, E> {
    match options_differ {
        true => Ok(RepeatOutcome::RefusedFirstCallNotCommitted {
            cause: NotCommittedCause::OptionsOfDefinitionDiffer,
        }),
        false => Err(refusal.into()),
    }
}

/// The outcome of the first copy, from the runs of the call that their leaves
/// hold. `None`: no leaf holds a run of the call.
async fn first_copy_of_sends(
    conn: &mut PooledConnection,
    log: StatementLog,
    items: &[PreparedTaskSend],
    class_meta: &HashMap<i16, ClassMeta>,
    deadline: WorkDeadline,
) -> Result<Option<RepeatOutcome<SendTaskBatchAnswer>>, SendTaskError> {
    // Leaf-named lookup (handles 42P01 cleanly in autocommit).
    let mut found = probe_task_runs_by_leaf(conn, log, items, class_meta, deadline).await?;
    if found.is_empty() {
        return Ok(None);
    }
    // Each leaf is a read of its own: a first copy that committed between two
    // of them shows only its later runs. A second pass shows all of them.
    if found.len() < items.len() {
        found = probe_task_runs_by_leaf(conn, log, items, class_meta, deadline).await?;
    }
    let outcome =
        reconstruct_committed_batch(conn, log, items, &found, class_meta, deadline).await?;
    confirm_replication(conn, log, deadline).await?;
    Ok(Some(outcome))
}

/// What the id ranges say about a call that no leaf holds a run of. `None`:
/// every range is open, so the call may be written now.
///
/// A range closes only when no copy of the call is open, so the runs of a
/// first copy that committed after the first look are there by then: a closed
/// range looks for them once more.
async fn answer_of_absent_sends(
    conn: &mut PooledConnection,
    log: StatementLog,
    items: &[PreparedTaskSend],
    class_meta: &HashMap<i16, ClassMeta>,
    deadline: WorkDeadline,
) -> Result<Option<RepeatOutcome<SendTaskBatchAnswer>>, SendTaskError> {
    let absent = classify_absent_batch_ranges(conn, log, items, class_meta, deadline).await?;
    match absent {
        Some(RepeatOutcome::RefusedFirstCallNotCommitted { .. }) => {
            let found = first_copy_of_sends(conn, log, items, class_meta, deadline).await?;
            Ok(found.or(absent))
        }
        Some(RepeatOutcome::OutcomeUnknowable { .. } | RepeatOutcome::Repaired { .. }) | None => {
            Ok(absent)
        }
    }
}

/// Waits until the commit that an answer reports reached the synchronous
/// standbys.
async fn confirm_replication(
    conn: &mut PooledConnection,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let statement = REPEAT_COMMIT_WAITS_FOR_REPLICATION.bind().finish();
    let _waited = query_on(conn, log, &statement, deadline).await?;
    Ok(())
}

/// Probes `horsies_operator_commands` and `horsies_sweep_marks (record_kind = 2)`
/// for a repeated operator command.
pub async fn probe_operator_command_repeat(
    pool: &CorePool,
    log: StatementLog,
    command_id: Uuid,
) -> Result<OperatorCommandRepeatProbe, RunLimitError> {
    if !is_client_uuid7(command_id) {
        return Err(RunLimitError::InvalidCommandId { command_id });
    }

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &PROBE_OPERATOR_COMMAND_REPEAT, deadline).await?;
    let rows = query_on(
        &mut conn,
        log,
        &PROBE_OPERATOR_COMMAND_REPEAT
            .bind()
            .value(&command_id)
            .value(&MAX_CLIENT_CLOCK_SKEW_SECS)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let row = one_row(rows, &PROBE_OPERATOR_COMMAND_REPEAT).map_err(BrokerError::from)?;

    let found_id: Option<Uuid> =
        column(&row, &PROBE_OPERATOR_COMMAND_REPEAT, "command_id").map_err(BrokerError::from)?;
    if let Some(cid) = found_id {
        let kind: i16 =
            column(&row, &PROBE_OPERATOR_COMMAND_REPEAT, "kind").map_err(BrokerError::from)?;
        let subject_id: Option<Uuid> = column(&row, &PROBE_OPERATOR_COMMAND_REPEAT, "subject_id")
            .map_err(BrokerError::from)?;
        let subject_number: Option<i32> =
            column(&row, &PROBE_OPERATOR_COMMAND_REPEAT, "subject_number")
                .map_err(BrokerError::from)?;
        let answer: i16 =
            column(&row, &PROBE_OPERATOR_COMMAND_REPEAT, "answer").map_err(BrokerError::from)?;
        let applied_at: DateTime<Utc> = column(&row, &PROBE_OPERATOR_COMMAND_REPEAT, "applied_at")
            .map_err(BrokerError::from)?;
        let answer_detail: Option<Vec<u8>> =
            column(&row, &PROBE_OPERATOR_COMMAND_REPEAT, "answer_detail")
                .map_err(BrokerError::from)?;

        let _ = query_on(
            &mut conn,
            log,
            &REPEAT_COMMIT_WAITS_FOR_REPLICATION.bind().finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;

        return Ok(OperatorCommandRepeatProbe::AlreadyApplied {
            command_id: cid,
            kind,
            subject_id,
            subject_number,
            answer,
            applied_at,
            answer_detail,
        });
    }

    let lost_to_retention: bool = column(&row, &PROBE_OPERATOR_COMMAND_REPEAT, "lost_to_retention")
        .map_err(BrokerError::from)?;
    let deleted_below: Option<DateTime<Utc>> =
        column(&row, &PROBE_OPERATOR_COMMAND_REPEAT, "deleted_below").map_err(BrokerError::from)?;
    if lost_to_retention {
        return Ok(OperatorCommandRepeatProbe::LostToRetention {
            command_id,
            deleted_below: required_column(
                PROBE_OPERATOR_COMMAND_REPEAT.name(),
                "deleted_below",
                deleted_below,
            )
            .map_err(BrokerError::RowDecode)?,
        });
    }

    Ok(OperatorCommandRepeatProbe::NotCommitted)
}

async fn load_repeat_classes(
    conn: &mut PooledConnection,
    log: StatementLog,
    items: &[PreparedTaskSend],
    deadline: WorkDeadline,
) -> Result<HashMap<i16, ClassMeta>, SendTaskError> {
    let unique_classes: Vec<i16> = items
        .iter()
        .map(|item| item.retention_class_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let rows = query_on(
        conn,
        log,
        &LOAD_REPEAT_RETENTION_CLASSES
            .bind()
            .value(&unique_classes)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;

    let mut map = HashMap::with_capacity(rows.len());
    for row in &rows {
        let cid: i16 = column(row, &LOAD_REPEAT_RETENTION_CLASSES, "retention_class_id")
            .map_err(BrokerError::from)?;
        let family: i16 =
            column(row, &LOAD_REPEAT_RETENTION_CLASSES, "family").map_err(BrokerError::from)?;
        let kind: i16 =
            column(row, &LOAD_REPEAT_RETENTION_CLASSES, "kind").map_err(BrokerError::from)?;
        let leaf_days: Option<i16> =
            column(row, &LOAD_REPEAT_RETENTION_CLASSES, "leaf_days").map_err(BrokerError::from)?;
        if family != 1 {
            continue;
        }
        match (kind, leaf_days) {
            (1, Some(ld)) if ld >= 1 => {
                map.insert(
                    cid,
                    ClassMeta::Period {
                        leaf_days: u16::try_from(ld).unwrap_or(1),
                    },
                );
            }
            (2, None) => {
                map.insert(cid, ClassMeta::Forever);
            }
            _ => {
                return Err(BrokerError::RowDecode(RowDecodeError::Shape {
                    statement: LOAD_REPEAT_RETENTION_CLASSES.name(),
                    reason: format!(
                        "retention class {cid} has invalid kind={kind} leaf_days={leaf_days:?}"
                    ),
                })
                .into());
            }
        }
    }

    for (idx, item) in items.iter().enumerate() {
        if !map.contains_key(&item.retention_class_id) {
            return Err(SendTaskError::RetentionClassNotRegistered {
                item_index: idx,
                retention_class_id: item.retention_class_id,
            });
        }
    }
    Ok(map)
}

async fn probe_task_runs_by_leaf(
    conn: &mut PooledConnection,
    log: StatementLog,
    items: &[PreparedTaskSend],
    class_meta: &HashMap<i16, ClassMeta>,
    deadline: WorkDeadline,
) -> Result<HashMap<Uuid, ProbedTaskRun>, SendTaskError> {
    let mut by_leaf: BTreeMap<(i16, String), Vec<Uuid>> = BTreeMap::new();
    for item in items {
        let meta = class_meta.get(&item.retention_class_id).copied().ok_or(
            SendTaskError::RetentionClassNotRegistered {
                item_index: 0,
                retention_class_id: item.retention_class_id,
            },
        )?;
        let leaf_ident = match meta {
            ClassMeta::Forever => {
                class_partition_name("horsies_task_runs", item.retention_class_id)?
            }
            ClassMeta::Period { leaf_days } => {
                let id_time = uuid7_birth_at(item.task_run_id).ok_or(
                    SendValidationError::InvalidTaskRunId {
                        id: item.task_run_id,
                    },
                )?;
                let (lower_date, _) = aligned_range_for_date(id_time.date_naive(), leaf_days);
                period_leaf_name("horsies_task_runs", item.retention_class_id, lower_date)?
            }
        };
        by_leaf
            .entry((item.retention_class_id, leaf_ident.as_str().to_owned()))
            .or_default()
            .push(item.task_run_id);
    }

    let mut found: HashMap<Uuid, ProbedTaskRun> = HashMap::new();
    for ((retention_class_id, leaf_name), ids) in by_leaf {
        let sql = format!(
            "SELECT \
                 t.id, \
                 t.request_digest, \
                 t.answer_due_at, \
                 t.deadline, \
                 t.route_id, \
                 t.run_limit_id, \
                 t.answer_limit_kind, \
                 t.answer_limit_wait_seq, \
                 t.answer_limit_arrives_at \
             FROM horsies.{leaf_name} t \
             WHERE t.id = ANY($1::uuid[]) \
               AND t.retention_class_id = $2"
        );
        let result = query_unnamed_on(
            conn,
            log,
            "repeat_probe_task_run_leaf",
            &sql,
            &[ParameterType::UuidArray, ParameterType::Int2],
            &[&ids, &retention_class_id],
            deadline,
        )
        .await;

        let rows = match result {
            Ok(rows) => rows,
            Err(failure) if is_undefined_table(&failure) => {
                // Leaf relation was dropped (or not yet attached): fall through
                // cleanly to horsies_partition_ranges without erroring.
                continue;
            }
            Err(failure) => return Err(BrokerError::from(failure).into()),
        };

        for row in &rows {
            let id: Uuid = row.try_get("id").map_err(|cause| {
                BrokerError::RowDecode(RowDecodeError::Column {
                    statement: "repeat_probe_task_run_leaf",
                    column: "id",
                    cause,
                })
            })?;
            let request_digest: Option<Uuid> = row.try_get("request_digest").map_err(|cause| {
                BrokerError::RowDecode(RowDecodeError::Column {
                    statement: "repeat_probe_task_run_leaf",
                    column: "request_digest",
                    cause,
                })
            })?;
            let answer = TaskAnswerFacts {
                answer_due_at: row.try_get("answer_due_at").map_err(|cause| {
                    BrokerError::RowDecode(RowDecodeError::Column {
                        statement: "repeat_probe_task_run_leaf",
                        column: "answer_due_at",
                        cause,
                    })
                })?,
                deadline: row.try_get("deadline").map_err(|cause| {
                    BrokerError::RowDecode(RowDecodeError::Column {
                        statement: "repeat_probe_task_run_leaf",
                        column: "deadline",
                        cause,
                    })
                })?,
                route_id: row.try_get("route_id").map_err(|cause| {
                    BrokerError::RowDecode(RowDecodeError::Column {
                        statement: "repeat_probe_task_run_leaf",
                        column: "route_id",
                        cause,
                    })
                })?,
                run_limit_id: row.try_get("run_limit_id").map_err(|cause| {
                    BrokerError::RowDecode(RowDecodeError::Column {
                        statement: "repeat_probe_task_run_leaf",
                        column: "run_limit_id",
                        cause,
                    })
                })?,
                answer_limit_kind: row.try_get("answer_limit_kind").map_err(|cause| {
                    BrokerError::RowDecode(RowDecodeError::Column {
                        statement: "repeat_probe_task_run_leaf",
                        column: "answer_limit_kind",
                        cause,
                    })
                })?,
                answer_limit_wait_seq: row.try_get("answer_limit_wait_seq").map_err(|cause| {
                    BrokerError::RowDecode(RowDecodeError::Column {
                        statement: "repeat_probe_task_run_leaf",
                        column: "answer_limit_wait_seq",
                        cause,
                    })
                })?,
                answer_limit_arrives_at: row.try_get("answer_limit_arrives_at").map_err(
                    |cause| {
                        BrokerError::RowDecode(RowDecodeError::Column {
                            statement: "repeat_probe_task_run_leaf",
                            column: "answer_limit_arrives_at",
                            cause,
                        })
                    },
                )?,
            };

            found.insert(
                id,
                ProbedTaskRun {
                    request_digest,
                    answer,
                },
            );
        }
    }

    Ok(found)
}

/// The answer of a committed batch: the stored first answer of each run that
/// its leaf holds, and the run of its key for an item that the first call
/// replayed. `OutcomeUnknowable` when retention removed the record of an item.
///
/// Errors: the id of a run with another request, a run that is missing while
/// its range is there (stored data out of contract), and failed statements.
async fn reconstruct_committed_batch(
    conn: &mut PooledConnection,
    log: StatementLog,
    items: &[PreparedTaskSend],
    found: &HashMap<Uuid, ProbedTaskRun>,
    class_meta: &HashMap<i16, ClassMeta>,
    deadline: WorkDeadline,
) -> Result<RepeatOutcome<SendTaskBatchAnswer>, SendTaskError> {
    let mut without_run: Vec<ItemWithoutRun<'_>> = Vec::new();
    for item in items {
        match found.get(&item.task_run_id) {
            Some(row) if row.request_digest != Some(item.request_digest) => {
                return Err(SendTaskError::TaskRunIdConflict {
                    task_run_id: item.task_run_id,
                });
            }
            Some(_) => {}
            None => without_run.push(ItemWithoutRun {
                run_id: item.task_run_id,
                retention_class_id: item.retention_class_id,
                request_digest: item.request_digest,
                once: item.once.as_ref(),
                run_leaf: period_run_leaf(
                    "horsies_task_runs",
                    item.retention_class_id,
                    item.task_run_id,
                    class_meta.get(&item.retention_class_id),
                )
                .map_err(BrokerError::from)?,
            }),
        }
    }
    let replays = match replays_of_first_call(conn, log, &without_run, deadline).await? {
        FirstReplays::Known(replays) => replays,
        FirstReplays::Removed(removed) => return Ok(RepeatOutcome::OutcomeUnknowable { removed }),
    };

    let mut outcomes = Vec::with_capacity(items.len());
    for item in items {
        outcomes.push(match found.get(&item.task_run_id) {
            Some(row) => crate::broker::enqueue_task::send_outcome_of_answer_facts(
                item.task_run_id,
                row.answer,
            )?,
            None => {
                let key = replay_of(&replays, item.task_run_id)?;
                let (end_kind, kept_until) = key.end_and_window();
                SendItemOutcome::Replayed {
                    task_run_id: key.subject_id,
                    end_kind,
                    kept_until,
                }
            }
        });
    }
    Ok(RepeatOutcome::Repaired {
        first_call_committed: true,
        answer: SendTaskBatchAnswer { items: outcomes },
    })
}

/// An item of a committed batch whose run no leaf holds.
struct ItemWithoutRun<'a> {
    run_id: Uuid,
    retention_class_id: i16,
    request_digest: Uuid,
    /// `None` for an item with no key.
    once: Option<&'a PreparedOnceKey>,
    /// The leaf that must hold the run; `None` in a class with no period.
    run_leaf: Option<String>,
}

/// What the first call answered for the items whose run no leaf holds.
enum FirstReplays {
    /// Each item was answered with the run of its key: the key row by the run
    /// id of the item.
    Known(HashMap<Uuid, ReplayedKeyRow>),
    /// The record of an item is removed.
    Removed(RemovedRecord),
}

/// The runs that the first call of a committed batch answered for `items`,
/// whose own runs no leaf holds. An item with a key row of its request, which
/// names another run, was replayed. Every other item lost its record: its key
/// row, or its run with the id range.
///
/// Errors: an item whose run is missing while its id range keeps its rows (a
/// batch commits whole, so the stored data is out of contract), and failed
/// statements.
async fn replays_of_first_call(
    conn: &mut PooledConnection,
    log: StatementLog,
    items: &[ItemWithoutRun<'_>],
    deadline: WorkDeadline,
) -> Result<FirstReplays, BrokerError> {
    let mut keys = replayed_key_rows(conn, log, items, deadline).await?;
    let mut replays = HashMap::with_capacity(items.len());
    let mut missing_runs = Vec::new();
    for item in items {
        let Some(once) = item.once else {
            missing_runs.push(item);
            continue;
        };
        match keys.remove(&once.key_digest) {
            Some(key) if key.request_digest == item.request_digest => {
                match key.subject_id == item.run_id {
                    true => missing_runs.push(item),
                    false => {
                        let _earlier: Option<ReplayedKeyRow> = replays.insert(item.run_id, key);
                    }
                }
            }
            Some(_) | None => {
                return Ok(FirstReplays::Removed(RemovedRecord::KeyOfItem {
                    key_digest: once.key_digest,
                }));
            }
        }
    }
    match removed_range_of(conn, log, &missing_runs, deadline).await? {
        Some(removed) => Ok(FirstReplays::Removed(removed)),
        None => Ok(FirstReplays::Known(replays)),
    }
}

/// The key row that answers the item with the run id `run_id`.
///
/// Errors: `replays` holds none.
fn replay_of(
    replays: &HashMap<Uuid, ReplayedKeyRow>,
    run_id: Uuid,
) -> Result<&ReplayedKeyRow, ContractBreach> {
    replays.get(&run_id).ok_or_else(|| {
        ContractBreach::fact_missing(
            format!("the item of run {run_id} of a committed batch"),
            "run and no key row",
        )
    })
}

/// The key rows of the keyed items, by key digest.
async fn replayed_key_rows(
    conn: &mut PooledConnection,
    log: StatementLog,
    items: &[ItemWithoutRun<'_>],
    deadline: WorkDeadline,
) -> Result<HashMap<Uuid, ReplayedKeyRow>, BrokerError> {
    let digests: Vec<Uuid> = items
        .iter()
        .filter_map(|item| item.once.map(|once| once.key_digest))
        .collect();
    if digests.is_empty() {
        return Ok(HashMap::new());
    }
    let statement = &LOOKUP_REPLAYED_KEYS;
    let bound = statement.bind().value(&digests).finish();
    let rows = query_on(conn, log, &bound, deadline).await?;
    let mut keys = HashMap::with_capacity(rows.len());
    for row in &rows {
        let end_kind: Option<i16> = column(row, statement, "end_kind")?;
        let key = ReplayedKeyRow {
            subject_id: column(row, statement, "subject_id")?,
            request_digest: column(row, statement, "request_digest")?,
            state: column(row, statement, "state")?,
            end_kind: ReplayedRunEnd::decode_row(statement.name(), end_kind)?,
            expires_at: column(row, statement, "expires_at")?,
        };
        let _earlier: Option<ReplayedKeyRow> =
            keys.insert(column(row, statement, "key_digest")?, key);
    }
    Ok(keys)
}

/// The id range that explains why a run of a committed batch is missing: the
/// range is detaching, dropped, pinned or purged, or its partition was dropped outside
/// retention. `None` for no items.
///
/// Errors: [`BrokerError::ReadContract`] when no range explains a
/// missing run, and failed statements.
async fn removed_range_of(
    conn: &mut PooledConnection,
    log: StatementLog,
    items: &[&ItemWithoutRun<'_>],
    deadline: WorkDeadline,
) -> Result<Option<RemovedRecord>, BrokerError> {
    let Some(first) = items.first() else {
        return Ok(None);
    };
    let indexes: Vec<i32> = (0..items.len()).map(item_index_i32).collect();
    let classes: Vec<i16> = items.iter().map(|item| item.retention_class_id).collect();
    let run_ids: Vec<Uuid> = items.iter().map(|item| item.run_id).collect();
    let run_leaves: Vec<Option<&str>> = items.iter().map(|item| item.run_leaf.as_deref()).collect();
    let statement = &PROBE_PARTITION_RANGES_FOR_REPEAT;
    let bound = statement
        .bind()
        .value(&indexes)
        .value(&classes)
        .value(&run_ids)
        .value(&run_leaves)
        .finish();
    let rows = query_on(conn, log, &bound, deadline).await?;
    for row in &rows {
        match range_of_repeat(row)? {
            (index, RangeOfRepeat::RowsRemoved { range_id }) => {
                return Ok(Some(RemovedRecord::IdRange {
                    retention_class_id: items[index].retention_class_id,
                    range_id,
                }));
            }
            (
                _,
                RangeOfRepeat::Closed { .. } | RangeOfRepeat::Open | RangeOfRepeat::NotRecorded,
            ) => {}
        }
    }
    Err(ContractBreach::impossible(
        format!("run {} of a committed batch", first.run_id),
        "it has no row, and its id range keeps its rows",
    )
    .into())
}

async fn classify_absent_batch_ranges(
    conn: &mut PooledConnection,
    log: StatementLog,
    items: &[PreparedTaskSend],
    class_meta: &HashMap<i16, ClassMeta>,
    deadline: WorkDeadline,
) -> Result<Option<RepeatOutcome<SendTaskBatchAnswer>>, SendTaskError> {
    let mut period_indexes: Vec<i32> = Vec::new();
    let mut period_classes: Vec<i16> = Vec::new();
    let mut period_ids: Vec<Uuid> = Vec::new();
    let mut run_leaves: Vec<Option<String>> = Vec::new();
    for (idx, item) in items.iter().enumerate() {
        if matches!(
            class_meta.get(&item.retention_class_id),
            Some(ClassMeta::Period { .. })
        ) {
            period_indexes.push(item_index_i32(idx));
            period_classes.push(item.retention_class_id);
            period_ids.push(item.task_run_id);
            run_leaves.push(
                period_run_leaf(
                    "horsies_task_runs",
                    item.retention_class_id,
                    item.task_run_id,
                    class_meta.get(&item.retention_class_id),
                )
                .map_err(BrokerError::from)?,
            );
        }
    }

    if period_indexes.is_empty() {
        // Forever classes only: always open.
        return Ok(None);
    }

    let rows = query_on(
        conn,
        log,
        &PROBE_PARTITION_RANGES_FOR_REPEAT
            .bind()
            .value(&period_indexes)
            .value(&period_classes)
            .value(&period_ids)
            .value(&run_leaves)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;

    let mut first_closed: Option<(i16, i32)> = None;
    let mut first_missing: Option<(usize, i16)> = None;

    // A range that lost rows stands before one that is closed with all its rows.
    for row in &rows {
        let (item_index, range) = range_of_repeat(row)?;
        let retention_class_id = items[item_index].retention_class_id;
        match range {
            RangeOfRepeat::RowsRemoved { range_id } => {
                return Ok(Some(RepeatOutcome::OutcomeUnknowable {
                    removed: RemovedRecord::IdRange {
                        retention_class_id,
                        range_id,
                    },
                }));
            }
            RangeOfRepeat::Closed { range_id } => {
                let _first = first_closed.get_or_insert((retention_class_id, range_id));
            }
            RangeOfRepeat::Open => {}
            RangeOfRepeat::NotRecorded => {
                let _first = first_missing.get_or_insert((item_index, retention_class_id));
            }
        }
    }

    if let Some((retention_class_id, range_id)) = first_closed {
        return Ok(Some(RepeatOutcome::RefusedFirstCallNotCommitted {
            cause: NotCommittedCause::RangeClosed {
                retention_class_id,
                range_id,
            },
        }));
    }

    if let Some((item_index, retention_class_id)) = first_missing {
        return Err(SendTaskError::IdRangeNotOpen {
            item_index,
            retention_class_id,
            range_id: None,
        });
    }

    Ok(None)
}

fn is_undefined_table(failure: &StatementFailure) -> bool {
    matches!(
        failure,
        StatementFailure::StatementRefused {
            cause: RefusalCause::Server(db_err),
            ..
        } if db_err.code().code() == "42P01"
    )
}

// ---------------------------------------------------------------------------
// Repeat protocol for root workflow starts and start batches
// ---------------------------------------------------------------------------

struct ProbedWorkflowRun {
    request_digest: Uuid,
    workflow_version_id: i32,
    version: i16,
    form: WorkflowForm,
    answer: StartAnswerFacts,
}

/// Repeats a single prepared root workflow start after an `OutcomeUnknown` failure.
pub async fn repeat_workflow_start(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    item: &PreparedWorkflowStart,
) -> Result<RepeatOutcome<StartWorkflowAnswer>, RepeatStartError> {
    repeat_workflow_start_with_lineage(pool, log, drain, item, StartLineage::Caller).await
}

/// Repeats a single prepared root workflow start with explicit lineage after
/// an `OutcomeUnknown` failure.
pub async fn repeat_workflow_start_with_lineage(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    item: &PreparedWorkflowStart,
    lineage: StartLineage,
) -> Result<RepeatOutcome<StartWorkflowAnswer>, RepeatStartError> {
    match look_for_first_copy_of_start_items(pool, log, std::slice::from_ref(item)).await? {
        FirstCopyLook::Answered(outcome) => outcome_of_one_start(outcome),
        FirstCopyLook::MustWrite(absent) => {
            let write = (absent, RepeatWrite::Allowed);
            write_of_repeated_start(pool, log, drain, item, lineage, write).await
        }
    }
}

/// The batch that repeats the single start of `item`. Pure.
pub fn batch_of_one_start(item: &PreparedWorkflowStart) -> PreparedWorkflowStartBatch {
    PreparedWorkflowStartBatch {
        total_stored_bytes: item.stored_bytes(),
        items: vec![item.clone()],
    }
}

/// The outcome of the repeat of one start, from the outcome of its batch of one item
/// ([`batch_of_one_start`]). Pure.
///
/// Errors: a row decode error for a repaired answer that holds no item.
pub fn outcome_of_one_start(
    outcome: RepeatOutcome<StartWorkflowBatchAnswer>,
) -> Result<RepeatOutcome<StartWorkflowAnswer>, RepeatStartError> {
    match outcome {
        RepeatOutcome::Repaired {
            first_call_committed,
            answer,
        } => {
            let outcome = answer.items.into_iter().next().ok_or_else(|| {
                BrokerError::RowDecode(RowDecodeError::Shape {
                    statement: "repeat_workflow_start",
                    reason: "single-item repeat produced no item outcome".to_owned(),
                })
            })?;
            Ok(RepeatOutcome::Repaired {
                first_call_committed,
                answer: StartWorkflowAnswer { item: outcome },
            })
        }
        RepeatOutcome::RefusedFirstCallNotCommitted { cause } => {
            Ok(RepeatOutcome::RefusedFirstCallNotCommitted { cause })
        }
        RepeatOutcome::OutcomeUnknowable { removed } => {
            Ok(RepeatOutcome::OutcomeUnknowable { removed })
        }
    }
}

/// Repeats a prepared root workflow start batch after an `OutcomeUnknown` failure.
///
/// Protocol mirrors [`repeat_task_send_batch`]:
/// 1. Leaf-named probe against `horsies_workflow_runs` leaves in autocommit
///    (handling SQLSTATE `42P01` cleanly without aborting any transaction).
/// 2. If found: verifies `request_digest`, answers an item with no run of its
///    own from its key row, waits for synchronous replication, and returns
///    `Repaired { first_call_committed: true, answer }`; `OutcomeUnknowable`
///    when retention removed the record of an item.
/// 3. If absent: inspects `horsies_partition_ranges` for period classes
///    (`Detaching/Dropped/Pinned/purged` -> `OutcomeUnknowable` before
///    `Closed`, which looks for the runs once more, then answers
///    `RefusedFirstCallNotCommitted`).
/// 4. If all period ranges are `Open` (or Forever): runs
///    [`start_workflow_batch`] with [`StartMode::Repeat`]. A start that is
///    refused waits until no copy of the call is open (each copy holds the
///    root start id locks of its runs), then looks for the runs once more: a
///    first copy that committed meanwhile answers
///    `first_call_committed = true`. When no run is there, the refusal is
///    final only if no first copy can commit any more
///    ([`RepeatStartError::RefusedWhileFirstCanCommit`]).
///
/// The items hold options that the call read or that its caller gave: this
/// function compares none with the registry. A caller whose call was made with
/// a remembered option takes [`look_for_first_copy_of_starts`] and
/// [`write_of_repeated_starts`], and compares between them.
pub async fn repeat_workflow_start_batch(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    batch: &PreparedWorkflowStartBatch,
) -> Result<RepeatOutcome<StartWorkflowBatchAnswer>, RepeatStartError> {
    repeat_workflow_start_batch_with_lineage(pool, log, drain, batch, StartLineage::Caller).await
}

/// Repeats a prepared root workflow start batch with explicit lineage after an
/// `OutcomeUnknown` failure.
pub async fn repeat_workflow_start_batch_with_lineage(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    batch: &PreparedWorkflowStartBatch,
    lineage: StartLineage,
) -> Result<RepeatOutcome<StartWorkflowBatchAnswer>, RepeatStartError> {
    match look_for_first_copy_of_starts(pool, log, batch).await? {
        FirstCopyLook::Answered(outcome) => Ok(outcome),
        FirstCopyLook::MustWrite(absent) => {
            let write = (absent, RepeatWrite::Allowed);
            write_of_repeated_starts(pool, log, drain, batch, lineage, write).await
        }
    }
}

/// Looks for the first copy of the start of `batch`: the steps 1 to 3 of
/// [`repeat_workflow_start_batch`]. It writes nothing and reads no option of the
/// definition, so a caller that must compare options with the registry does that
/// only after [`FirstCopyLook::MustWrite`].
///
/// Errors: a batch with no item or with too many; the failure of the look.
pub async fn look_for_first_copy_of_starts(
    pool: &CorePool,
    log: StatementLog,
    batch: &PreparedWorkflowStartBatch,
) -> Result<FirstCopyLook<StartWorkflowBatchAnswer>, RepeatStartError> {
    look_for_first_copy_of_start_items(pool, log, &batch.items).await
}

/// As [`look_for_first_copy_of_starts`], borrowing `items` directly so a
/// single start repeat does not clone the item into a one-element batch.
pub(crate) async fn look_for_first_copy_of_start_items(
    pool: &CorePool,
    log: StatementLog,
    items: &[PreparedWorkflowStart],
) -> Result<FirstCopyLook<StartWorkflowBatchAnswer>, RepeatStartError> {
    if items.is_empty() {
        return Err(StartWorkflowError::from(WorkflowStartValidationError::BatchEmpty).into());
    }
    if items.len() > BATCH_ITEM_MAXIMUM {
        let over = WorkflowStartValidationError::BatchOverMaximum {
            count: items.len(),
            maximum: BATCH_ITEM_MAXIMUM,
        };
        return Err(StartWorkflowError::from(over).into());
    }

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &LOAD_REPEAT_RETENTION_CLASSES, deadline).await?;

    let class_meta = load_repeat_workflow_classes(&mut conn, log, items, deadline).await?;
    let found = first_copy_of_starts(&mut conn, log, items, &class_meta, deadline).await?;
    if let Some(outcome) = found {
        return Ok(FirstCopyLook::Answered(outcome));
    }
    let absent = answer_of_absent_starts(&mut conn, log, items, &class_meta, deadline).await?;
    match absent {
        Some(outcome) => Ok(FirstCopyLook::Answered(outcome)),
        None => Ok(FirstCopyLook::MustWrite(AbsentFirstCopy { class_meta })),
    }
}

/// Single-item form of [`write_of_repeated_starts`] that writes `item` without
/// cloning it into a [`PreparedWorkflowStartBatch`].
pub(crate) async fn write_of_repeated_start(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    item: &PreparedWorkflowStart,
    lineage: StartLineage,
    (absent, write): (AbsentFirstCopy, RepeatWrite),
) -> Result<RepeatOutcome<StartWorkflowAnswer>, RepeatStartError> {
    let written = match write {
        RepeatWrite::Allowed => {
            start_workflow_with_lineage(pool, log, drain, item, lineage, StartMode::Repeat).await
        }
        RepeatWrite::OptionsOfDefinitionDiffer => {
            Err(StartWorkflowError::OptionsOfDefinitionDiffer {
                workflow_name: item.workflow_name.clone(),
                version: item.version,
            })
        }
    };
    match written {
        Ok(answer) => Ok(RepeatOutcome::Repaired {
            first_call_committed: false,
            answer,
        }),
        Err(ended) => {
            let call = (std::slice::from_ref(item), lineage);
            let outcome = after_ended_starts(pool, log, call, &absent.class_meta, ended).await?;
            outcome_of_one_start(outcome)
        }
    }
}

/// The write of a repeat whose look found no first copy (`absent`): the step 4 of
/// [`repeat_workflow_start_batch`]. The look gave its connection back, so the write
/// does not hold two connections of a tight pool.
///
/// With [`RepeatWrite::OptionsOfDefinitionDiffer`] it does not start. It goes on as
/// after a start that was refused with
/// [`StartWorkflowError::OptionsOfDefinitionDiffer`]: the runs of the first copy
/// answer the call; with no run and a first copy that can still commit it answers
/// [`RepeatStartError::RefusedWhileFirstCanCommit`]; else it answers
/// `RefusedFirstCallNotCommitted`.
///
/// Errors: as [`repeat_workflow_start_batch`].
pub async fn write_of_repeated_starts(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    batch: &PreparedWorkflowStartBatch,
    lineage: StartLineage,
    (absent, write): (AbsentFirstCopy, RepeatWrite),
) -> Result<RepeatOutcome<StartWorkflowBatchAnswer>, RepeatStartError> {
    let Some(first_item) = batch.items.first() else {
        return Err(StartWorkflowError::from(WorkflowStartValidationError::BatchEmpty).into());
    };
    let mode = StartMode::Repeat;
    let written = match write {
        RepeatWrite::Allowed => {
            start_workflow_batch_with_lineage(pool, log, drain, batch, lineage, mode).await
        }
        RepeatWrite::OptionsOfDefinitionDiffer => {
            Err(StartWorkflowError::OptionsOfDefinitionDiffer {
                workflow_name: first_item.workflow_name.clone(),
                version: first_item.version,
            })
        }
    };
    match written {
        Ok(answer) => Ok(RepeatOutcome::Repaired {
            first_call_committed: false,
            answer,
        }),
        Err(ended) => {
            let call = (batch.items.as_slice(), lineage);
            after_ended_starts(pool, log, call, &absent.class_meta, ended).await
        }
    }
}

/// Why a repeat of a start gave no answer of the start.
#[derive(Debug, thiserror::Error)]
pub enum RepeatStartError {
    /// The start of the repeat was refused, and no first copy can commit any more; or the
    /// repeat itself failed, which says nothing about the first copy.
    #[error(transparent)]
    Start(#[from] StartWorkflowError),
    /// The start of the repeat was refused and wrote nothing. The first copy can still commit.
    #[error("the repeat was refused, and the first copy can still commit: {refusal}")]
    RefusedWhileFirstCanCommit {
        refusal: StartWorkflowError,
        first: UnsettledFirstCopy,
    },
}

impl From<BrokerError> for RepeatStartError {
    fn from(error: BrokerError) -> Self {
        Self::Start(error.into())
    }
}

/// What the call lock and the clock say about the first copy of the start of `items` with
/// `lineage`. A start of one run that its first copy may have written in one statement
/// commits by itself, so its copy can arrive late ([`first_copy_of_call`]). Every other
/// start took the transaction, which needs a `COMMIT` of its client: no copy of it
/// commits after its client gave up.
///
/// Errors: the statement of the look failed.
async fn first_copy_of_start(
    conn: &mut PooledConnection,
    log: StatementLog,
    (items, lineage): (&[PreparedWorkflowStart], StartLineage),
    deadline: WorkDeadline,
) -> Result<FirstCopy, BrokerError> {
    match items {
        [item] if version_for_the_statement(item, lineage).is_ok() => {
            first_copy_of_call(conn, log, &[item.workflow_run_id], deadline).await
        }
        _ => Ok(FirstCopy::CannotCommit),
    }
}

/// What the end `ended` of the repeat's own start says. Pure.
pub(crate) fn end_of_start(ended: &StartWorkflowError) -> EndOfRepeat {
    match ended {
        StartWorkflowError::Broker(error) if is_unique_violation(error) || is_claim_lost(error) => {
            EndOfRepeat::Refused
        }
        StartWorkflowError::Broker(_) | StartWorkflowError::OutcomeUnknown { .. } => {
            EndOfRepeat::SaysNothing
        }
        StartWorkflowError::IdRangeNotOpen { .. } => EndOfRepeat::RangeNotOpen,
        StartWorkflowError::Validation(_)
        | StartWorkflowError::ClusterSettingsNotRegistered
        | StartWorkflowError::ValueOverRegisteredLimit { .. }
        | StartWorkflowError::BatchTooLarge { .. }
        | StartWorkflowError::ClientClockSkewTooLarge { .. }
        | StartWorkflowError::DeadlineNotAfterDueTime { .. }
        | StartWorkflowError::DueTimeOverMaximum { .. }
        | StartWorkflowError::DeadlineOverMaximum { .. }
        | StartWorkflowError::RetentionClassNotRegistered { .. }
        | StartWorkflowError::WorkflowVersionNotRegistered { .. }
        | StartWorkflowError::WakeUpRouteNotRegistered { .. }
        | StartWorkflowError::RunLimitOfDefinitionDiffers { .. }
        | StartWorkflowError::OptionsOfDefinitionDiffer { .. }
        | StartWorkflowError::KeyConflict { .. }
        | StartWorkflowError::RunLimitFull { .. }
        | StartWorkflowError::WorkflowRunIdConflict { .. } => EndOfRepeat::Refused,
    }
}

/// The answer of a repeat whose own start of `items` with `lineage` ended with
/// `ended`: a refusal waits until no copy of the call is open and looks for the
/// runs of the first copy once more, and they answer the call.
///
/// Errors: [`RepeatStartError::RefusedWhileFirstCanCommit`], when no leaf holds a
/// run of the call, each id range is open and a first copy can still commit; the
/// error of [`answer_of_final_refusal`] when none can; the failure of the second
/// look.
async fn after_ended_starts(
    pool: &CorePool,
    log: StatementLog,
    (items, lineage): (&[PreparedWorkflowStart], StartLineage),
    class_meta: &HashMap<i16, ClassMeta>,
    ended: StartWorkflowError,
) -> Result<RepeatOutcome<StartWorkflowBatchAnswer>, RepeatStartError> {
    let end = end_of_start(&ended);
    if end == EndOfRepeat::SaysNothing {
        return Err(ended.into());
    }
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &WAIT_FOR_OPEN_STARTS, deadline).await?;
    let run_ids: Vec<Uuid> = items.iter().map(|item| item.workflow_run_id).collect();
    let wait = WAIT_FOR_OPEN_STARTS
        .bind()
        .value(&LOCK_NS_ROOT_START_ID)
        .value(&run_ids)
        .finish();
    let _waited = query_on(&mut conn, log, &wait, deadline)
        .await
        .map_err(BrokerError::from)?;
    // The lock before the look: a copy that ended before it has committed its run by then.
    let first = first_copy_of_start(&mut conn, log, (items, lineage), deadline).await?;
    let found = first_copy_of_starts(&mut conn, log, items, class_meta, deadline).await?;
    if let Some(outcome) = found {
        return Ok(outcome);
    }
    if end == EndOfRepeat::RangeNotOpen {
        let absent =
            classify_absent_workflow_batch_ranges(&mut conn, log, items, class_meta, deadline);
        if let Some(outcome) = absent.await? {
            return Ok(outcome);
        }
    }
    let options_differ = matches!(ended, StartWorkflowError::OptionsOfDefinitionDiffer { .. });
    match first {
        FirstCopy::CannotCommit => answer_of_final_refusal(ended, options_differ),
        FirstCopy::Unsettled(first) => Err(RepeatStartError::RefusedWhileFirstCanCommit {
            refusal: ended,
            first,
        }),
    }
}

/// The outcome of the first copy, from the runs of the call that their leaves
/// hold. `None`: no leaf holds a run of the call.
async fn first_copy_of_starts(
    conn: &mut PooledConnection,
    log: StatementLog,
    items: &[PreparedWorkflowStart],
    class_meta: &HashMap<i16, ClassMeta>,
    deadline: WorkDeadline,
) -> Result<Option<RepeatOutcome<StartWorkflowBatchAnswer>>, StartWorkflowError> {
    let mut found = probe_workflow_runs_by_leaf(conn, log, items, class_meta, deadline).await?;
    if found.is_empty() {
        return Ok(None);
    }
    // As in `first_copy_of_sends`: a second pass shows every run of a copy
    // that committed between the reads of two leaves.
    if found.len() < items.len() {
        found = probe_workflow_runs_by_leaf(conn, log, items, class_meta, deadline).await?;
    }
    let outcome =
        reconstruct_committed_workflow_batch(conn, log, items, &found, class_meta, deadline)
            .await?;
    confirm_replication(conn, log, deadline).await?;
    Ok(Some(outcome))
}

/// What the id ranges say about a call that no leaf holds a run of, as
/// [`answer_of_absent_sends`].
async fn answer_of_absent_starts(
    conn: &mut PooledConnection,
    log: StatementLog,
    items: &[PreparedWorkflowStart],
    class_meta: &HashMap<i16, ClassMeta>,
    deadline: WorkDeadline,
) -> Result<Option<RepeatOutcome<StartWorkflowBatchAnswer>>, StartWorkflowError> {
    let absent =
        classify_absent_workflow_batch_ranges(conn, log, items, class_meta, deadline).await?;
    match absent {
        Some(RepeatOutcome::RefusedFirstCallNotCommitted { .. }) => {
            let found = first_copy_of_starts(conn, log, items, class_meta, deadline).await?;
            Ok(found.or(absent))
        }
        Some(RepeatOutcome::OutcomeUnknowable { .. } | RepeatOutcome::Repaired { .. }) | None => {
            Ok(absent)
        }
    }
}

async fn load_repeat_workflow_classes(
    conn: &mut PooledConnection,
    log: StatementLog,
    items: &[PreparedWorkflowStart],
    deadline: WorkDeadline,
) -> Result<HashMap<i16, ClassMeta>, StartWorkflowError> {
    let unique_classes: Vec<i16> = items
        .iter()
        .map(|item| item.retention_class_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let rows = query_on(
        conn,
        log,
        &LOAD_REPEAT_RETENTION_CLASSES
            .bind()
            .value(&unique_classes)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;

    let mut map = HashMap::with_capacity(rows.len());
    for row in &rows {
        let cid: i16 = column(row, &LOAD_REPEAT_RETENTION_CLASSES, "retention_class_id")
            .map_err(BrokerError::from)?;
        let family: i16 =
            column(row, &LOAD_REPEAT_RETENTION_CLASSES, "family").map_err(BrokerError::from)?;
        let kind: i16 =
            column(row, &LOAD_REPEAT_RETENTION_CLASSES, "kind").map_err(BrokerError::from)?;
        let leaf_days: Option<i16> =
            column(row, &LOAD_REPEAT_RETENTION_CLASSES, "leaf_days").map_err(BrokerError::from)?;
        if family != 2 {
            continue;
        }
        match (kind, leaf_days) {
            (1, Some(ld)) if ld >= 1 => {
                map.insert(
                    cid,
                    ClassMeta::Period {
                        leaf_days: u16::try_from(ld).unwrap_or(1),
                    },
                );
            }
            (2, None) => {
                map.insert(cid, ClassMeta::Forever);
            }
            _ => {
                return Err(BrokerError::RowDecode(RowDecodeError::Shape {
                    statement: LOAD_REPEAT_RETENTION_CLASSES.name(),
                    reason: format!(
                        "retention class {cid} has invalid kind={kind} leaf_days={leaf_days:?}"
                    ),
                })
                .into());
            }
        }
    }

    for (idx, item) in items.iter().enumerate() {
        if !map.contains_key(&item.retention_class_id) {
            return Err(StartWorkflowError::RetentionClassNotRegistered {
                item_index: idx,
                retention_class_id: item.retention_class_id,
            });
        }
    }
    Ok(map)
}

async fn probe_workflow_runs_by_leaf(
    conn: &mut PooledConnection,
    log: StatementLog,
    items: &[PreparedWorkflowStart],
    class_meta: &HashMap<i16, ClassMeta>,
    deadline: WorkDeadline,
) -> Result<HashMap<Uuid, ProbedWorkflowRun>, StartWorkflowError> {
    let mut by_leaf: BTreeMap<(i16, String), Vec<Uuid>> = BTreeMap::new();
    for item in items {
        let meta = class_meta.get(&item.retention_class_id).copied().ok_or(
            StartWorkflowError::RetentionClassNotRegistered {
                item_index: 0,
                retention_class_id: item.retention_class_id,
            },
        )?;
        let leaf_ident = match meta {
            ClassMeta::Forever => {
                class_partition_name("horsies_workflow_runs", item.retention_class_id)?
            }
            ClassMeta::Period { leaf_days } => {
                let id_time = uuid7_birth_at(item.workflow_run_id).ok_or(
                    WorkflowStartValidationError::InvalidWorkflowRunId {
                        id: item.workflow_run_id,
                    },
                )?;
                let (lower_date, _) = aligned_range_for_date(id_time.date_naive(), leaf_days);
                period_leaf_name("horsies_workflow_runs", item.retention_class_id, lower_date)?
            }
        };
        by_leaf
            .entry((item.retention_class_id, leaf_ident.as_str().to_owned()))
            .or_default()
            .push(item.workflow_run_id);
    }

    let mut found: HashMap<Uuid, ProbedWorkflowRun> = HashMap::new();
    for ((retention_class_id, leaf_name), ids) in by_leaf {
        let sql = format!(
            "SELECT \
                 w.id, \
                 w.request_digest, \
                 w.workflow_version_id, \
                 wv.version, \
                 w.form, \
                 w.deadline, \
                 w.answer_due_at, \
                 w.answer_route_id, \
                 w.run_limit_id, \
                 w.answer_limit_kind, \
                 w.answer_limit_wait_seq, \
                 w.answer_limit_arrives_at \
             FROM horsies.{leaf_name} w \
             JOIN horsies.horsies_workflow_versions wv ON wv.workflow_version_id = w.workflow_version_id \
             WHERE w.id = ANY($1::uuid[]) \
               AND w.retention_class_id = $2"
        );
        let result = query_unnamed_on(
            conn,
            log,
            "repeat_probe_workflow_run_leaf",
            &sql,
            &[ParameterType::UuidArray, ParameterType::Int2],
            &[&ids, &retention_class_id],
            deadline,
        )
        .await;

        let rows = match result {
            Ok(rows) => rows,
            Err(failure) if is_undefined_table(&failure) => continue,
            Err(failure) => return Err(BrokerError::from(failure).into()),
        };

        for row in &rows {
            let id: Uuid = row.try_get("id").map_err(|cause| {
                BrokerError::RowDecode(RowDecodeError::Column {
                    statement: "repeat_probe_workflow_run_leaf",
                    column: "id",
                    cause,
                })
            })?;
            let request_digest: Uuid = row.try_get("request_digest").map_err(|cause| {
                BrokerError::RowDecode(RowDecodeError::Column {
                    statement: "repeat_probe_workflow_run_leaf",
                    column: "request_digest",
                    cause,
                })
            })?;
            let workflow_version_id: i32 = row.try_get("workflow_version_id").map_err(|cause| {
                BrokerError::RowDecode(RowDecodeError::Column {
                    statement: "repeat_probe_workflow_run_leaf",
                    column: "workflow_version_id",
                    cause,
                })
            })?;
            let version: i16 = row.try_get("version").map_err(|cause| {
                BrokerError::RowDecode(RowDecodeError::Column {
                    statement: "repeat_probe_workflow_run_leaf",
                    column: "version",
                    cause,
                })
            })?;
            let form_code: i16 = row.try_get("form").map_err(|cause| {
                BrokerError::RowDecode(RowDecodeError::Column {
                    statement: "repeat_probe_workflow_run_leaf",
                    column: "form",
                    cause,
                })
            })?;
            let form = match form_code {
                1 => WorkflowForm::Graph,
                2 => WorkflowForm::DurableFunction,
                other => {
                    return Err(BrokerError::RowDecode(RowDecodeError::Shape {
                        statement: "repeat_probe_workflow_run_leaf",
                        reason: format!("unknown workflow form code {other}"),
                    })
                    .into());
                }
            };
            let answer = StartAnswerFacts {
                answer_due_at: row.try_get("answer_due_at").map_err(|cause| {
                    BrokerError::RowDecode(RowDecodeError::Column {
                        statement: "repeat_probe_workflow_run_leaf",
                        column: "answer_due_at",
                        cause,
                    })
                })?,
                answer_route_id: row.try_get("answer_route_id").map_err(|cause| {
                    BrokerError::RowDecode(RowDecodeError::Column {
                        statement: "repeat_probe_workflow_run_leaf",
                        column: "answer_route_id",
                        cause,
                    })
                })?,
                deadline: row.try_get("deadline").map_err(|cause| {
                    BrokerError::RowDecode(RowDecodeError::Column {
                        statement: "repeat_probe_workflow_run_leaf",
                        column: "deadline",
                        cause,
                    })
                })?,
                run_limit_id: row.try_get("run_limit_id").map_err(|cause| {
                    BrokerError::RowDecode(RowDecodeError::Column {
                        statement: "repeat_probe_workflow_run_leaf",
                        column: "run_limit_id",
                        cause,
                    })
                })?,
                answer_limit_kind: row.try_get("answer_limit_kind").map_err(|cause| {
                    BrokerError::RowDecode(RowDecodeError::Column {
                        statement: "repeat_probe_workflow_run_leaf",
                        column: "answer_limit_kind",
                        cause,
                    })
                })?,
                answer_limit_wait_seq: row.try_get("answer_limit_wait_seq").map_err(|cause| {
                    BrokerError::RowDecode(RowDecodeError::Column {
                        statement: "repeat_probe_workflow_run_leaf",
                        column: "answer_limit_wait_seq",
                        cause,
                    })
                })?,
                answer_limit_arrives_at: row.try_get("answer_limit_arrives_at").map_err(
                    |cause| {
                        BrokerError::RowDecode(RowDecodeError::Column {
                            statement: "repeat_probe_workflow_run_leaf",
                            column: "answer_limit_arrives_at",
                            cause,
                        })
                    },
                )?,
            };

            found.insert(
                id,
                ProbedWorkflowRun {
                    request_digest,
                    workflow_version_id,
                    version,
                    form,
                    answer,
                },
            );
        }
    }

    Ok(found)
}

/// The answer of a committed start batch, as [`reconstruct_committed_batch`].
async fn reconstruct_committed_workflow_batch(
    conn: &mut PooledConnection,
    log: StatementLog,
    items: &[PreparedWorkflowStart],
    found: &HashMap<Uuid, ProbedWorkflowRun>,
    class_meta: &HashMap<i16, ClassMeta>,
    deadline: WorkDeadline,
) -> Result<RepeatOutcome<StartWorkflowBatchAnswer>, StartWorkflowError> {
    let mut without_run: Vec<ItemWithoutRun<'_>> = Vec::new();
    for item in items {
        match found.get(&item.workflow_run_id) {
            Some(row) if row.request_digest != item.request_digest => {
                return Err(StartWorkflowError::WorkflowRunIdConflict {
                    workflow_run_id: item.workflow_run_id,
                });
            }
            Some(_) => {}
            None => without_run.push(ItemWithoutRun {
                run_id: item.workflow_run_id,
                retention_class_id: item.retention_class_id,
                request_digest: item.request_digest,
                once: item.once.as_ref(),
                run_leaf: period_run_leaf(
                    "horsies_workflow_runs",
                    item.retention_class_id,
                    item.workflow_run_id,
                    class_meta.get(&item.retention_class_id),
                )
                .map_err(BrokerError::from)?,
            }),
        }
    }
    let replays = match replays_of_first_call(conn, log, &without_run, deadline).await? {
        FirstReplays::Known(replays) => replays,
        FirstReplays::Removed(removed) => return Ok(RepeatOutcome::OutcomeUnknowable { removed }),
    };

    let mut outcomes = Vec::with_capacity(items.len());
    for item in items {
        outcomes.push(match found.get(&item.workflow_run_id) {
            Some(row) => start_outcome_of_answer_facts(
                item.workflow_run_id,
                row.workflow_version_id,
                row.version,
                row.form,
                row.answer,
            )?,
            None => {
                let key = replay_of(&replays, item.workflow_run_id)?;
                let (end_kind, kept_until) = key.end_and_window();
                StartWorkflowItemOutcome::Replayed {
                    workflow_run_id: key.subject_id,
                    end_kind,
                    kept_until,
                }
            }
        });
    }
    Ok(RepeatOutcome::Repaired {
        first_call_committed: true,
        answer: StartWorkflowBatchAnswer { items: outcomes },
    })
}

async fn classify_absent_workflow_batch_ranges(
    conn: &mut PooledConnection,
    log: StatementLog,
    items: &[PreparedWorkflowStart],
    class_meta: &HashMap<i16, ClassMeta>,
    deadline: WorkDeadline,
) -> Result<Option<RepeatOutcome<StartWorkflowBatchAnswer>>, StartWorkflowError> {
    let mut period_indexes: Vec<i32> = Vec::new();
    let mut period_classes: Vec<i16> = Vec::new();
    let mut period_ids: Vec<Uuid> = Vec::new();
    let mut run_leaves: Vec<Option<String>> = Vec::new();
    for (idx, item) in items.iter().enumerate() {
        if matches!(
            class_meta.get(&item.retention_class_id),
            Some(ClassMeta::Period { .. })
        ) {
            period_indexes.push(item_index_i32(idx));
            period_classes.push(item.retention_class_id);
            period_ids.push(item.workflow_run_id);
            run_leaves.push(
                period_run_leaf(
                    "horsies_workflow_runs",
                    item.retention_class_id,
                    item.workflow_run_id,
                    class_meta.get(&item.retention_class_id),
                )
                .map_err(BrokerError::from)?,
            );
        }
    }

    if period_indexes.is_empty() {
        return Ok(None);
    }

    let rows = query_on(
        conn,
        log,
        &PROBE_PARTITION_RANGES_FOR_REPEAT
            .bind()
            .value(&period_indexes)
            .value(&period_classes)
            .value(&period_ids)
            .value(&run_leaves)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;

    let mut first_closed: Option<(i16, i32)> = None;
    let mut first_missing: Option<(usize, i16)> = None;

    for row in &rows {
        let (item_index, range) = range_of_repeat(row)?;
        let retention_class_id = items[item_index].retention_class_id;
        match range {
            RangeOfRepeat::RowsRemoved { range_id } => {
                return Ok(Some(RepeatOutcome::OutcomeUnknowable {
                    removed: RemovedRecord::IdRange {
                        retention_class_id,
                        range_id,
                    },
                }));
            }
            RangeOfRepeat::Closed { range_id } => {
                let _first = first_closed.get_or_insert((retention_class_id, range_id));
            }
            RangeOfRepeat::Open => {}
            RangeOfRepeat::NotRecorded => {
                let _first = first_missing.get_or_insert((item_index, retention_class_id));
            }
        }
    }

    if let Some((retention_class_id, range_id)) = first_closed {
        return Ok(Some(RepeatOutcome::RefusedFirstCallNotCommitted {
            cause: NotCommittedCause::RangeClosed {
                retention_class_id,
                range_id,
            },
        }));
    }

    if let Some((item_index, retention_class_id)) = first_missing {
        return Err(StartWorkflowError::IdRangeNotOpen {
            item_index,
            retention_class_id,
            range_id: None,
        });
    }

    Ok(None)
}

pub use first_copy::UnsettledFirstCopy;

mod first_copy;

#[cfg(test)]
fn encode_base64url_nopad(input: &[u8]) -> String {
    let mut out = Vec::with_capacity(b64url_encoded_len(input.len()));
    append_base64url_nopad_parts(&mut out, &[input]);
    // Every pushed byte is guaranteed ASCII from B64URL_ALPHABET.
    String::from_utf8(out).unwrap_or_default()
}

#[cfg(test)]
mod batch_record_tests;
#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::broker::enqueue_task::send_task;
    use crate::broker::partition_maintenance::{close_eligible_ranges, drop_expired_ranges};
    use crate::broker::run_limits::{set_max_open, SetMaxOpenOutcome, SetMaxOpenRequest};
    use crate::broker::workflow_start::{
        prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
    };
    use crate::core::history::commands::{CloseOptions, DropOptions};
    use crate::core::history::enqueue::{
        prepare_task_send, prepare_task_send_batch, PrepareSendConfig, TaskSendBatch, TaskSendItem,
    };
    use crate::core::history::identity::uuid7::{mint_task_id, mint_task_id_at};
    use crate::core::task::SendOnce;
    use crate::test_support::sql;
    use crate::test_support::task_send_fixture::TaskSendFixture;

    #[test]
    fn an_input_field_limit_keeps_its_key_field_through_the_outcome_unknown_text_form() {
        let mut item =
            TaskSendItem::new("wait_per_field_task", 1, br#"{"tenant":"acme"}"#.to_vec());
        item.declared_run_limit = Some(DeclaredRunLimitBinding::input_field(
            "wait_per_field",
            "tenant",
            br#""acme""#,
        ));
        let prep = prepare_task_send(&item, &PrepareSendConfig::default()).unwrap();
        let text = OutcomeUnknownTaskSend {
            send: prep.clone(),
            options: OptionsOfLostSend::AsTheCallReadThem,
        }
        .to_text()
        .unwrap();
        let parsed = OutcomeUnknownTaskSend::parse(&text).unwrap();
        assert_eq!(
            parsed
                .send
                .declared_run_limit
                .as_ref()
                .map(|limit| &limit.keying),
            Some(&RunLimitKeying::InputField {
                key_field: "tenant".to_owned()
            })
        );
        assert_eq!(parsed.send, prep);
    }

    const BY_CALLER: FilledByDefinition = FilledByDefinition {
        priority: OptionSource::Caller,
        retention: OptionSource::Caller,
    };
    const PRIORITY_FILLED: FilledByDefinition = FilledByDefinition {
        priority: OptionSource::Definition,
        retention: OptionSource::Caller,
    };
    const RETENTION_FILLED: FilledByDefinition = FilledByDefinition {
        priority: OptionSource::Caller,
        retention: OptionSource::Definition,
    };
    const BOTH_FILLED: FilledByDefinition = FilledByDefinition {
        priority: OptionSource::Definition,
        retention: OptionSource::Definition,
    };

    fn lost_send(options: OptionsOfLostSend) -> OutcomeUnknownTaskSend {
        let item = TaskSendItem::new("plain_task", 1, b"one".to_vec());
        OutcomeUnknownTaskSend {
            send: prepare_task_send(&item, &PrepareSendConfig::default()).unwrap(),
            options,
        }
    }

    fn lost_batch_of_three(options: OptionsOfLostSend) -> OutcomeUnknownTaskSendBatch {
        let items = [b"one".as_slice(), b"two", b"three"]
            .map(|input| TaskSendItem::new("plain_task", 1, input.to_vec()));
        OutcomeUnknownTaskSendBatch {
            batch: prepare_task_send_batch(
                &TaskSendBatch::new(Vec::from(items)),
                &PrepareSendConfig::default(),
            )
            .unwrap(),
            options,
        }
    }

    /// The text of `text` after `change` changed its payload. Its checksum is correct.
    fn with_changed_payload(text: &str, change: impl FnOnce(&mut Vec<u8>)) -> String {
        let mut payload = decode_text_form(TextFormKind::OutcomeUnknown, text).unwrap();
        change(&mut payload);
        encode_text_form(TextFormKind::OutcomeUnknown, &payload).unwrap()
    }

    #[test]
    fn the_text_of_a_lost_send_reads_back_with_the_same_options() {
        for options in [
            OptionsOfLostSend::AsTheCallReadThem,
            OptionsOfLostSend::RememberedNotCompared(vec![BY_CALLER]),
            OptionsOfLostSend::RememberedNotCompared(vec![PRIORITY_FILLED]),
            OptionsOfLostSend::RememberedNotCompared(vec![RETENTION_FILLED]),
            OptionsOfLostSend::RememberedNotCompared(vec![BOTH_FILLED]),
        ] {
            let lost = lost_send(options);
            let text = lost.to_text().unwrap();
            assert_eq!(OutcomeUnknownTaskSend::parse(&text), Ok(lost));
        }
    }

    #[test]
    fn the_text_of_a_lost_batch_reads_back_with_the_options_of_each_item() {
        for options in [
            OptionsOfLostSend::AsTheCallReadThem,
            OptionsOfLostSend::RememberedNotCompared(vec![
                PRIORITY_FILLED,
                BOTH_FILLED,
                RETENTION_FILLED,
            ]),
        ] {
            let lost = lost_batch_of_three(options);
            let text = lost.to_text().unwrap();
            assert_eq!(OutcomeUnknownTaskSendBatch::parse(&text), Ok(lost));
        }
    }

    #[test]
    fn a_lost_send_text_with_an_unknown_options_tag_is_malformed() {
        let options = OptionsOfLostSend::AsTheCallReadThem;
        let refused = malformed("invalid tag of the options of a lost call");
        let send = lost_send(options.clone()).to_text().unwrap();
        let send = with_changed_payload(&send, |payload| payload[1] = 2);
        assert_eq!(OutcomeUnknownTaskSend::parse(&send), Err(refused.clone()));
        let batch = lost_batch_of_three(options).to_text().unwrap();
        let batch = with_changed_payload(&batch, |payload| payload[1] = 2);
        assert_eq!(OutcomeUnknownTaskSendBatch::parse(&batch), Err(refused));
    }

    /// The last byte of a text with remembered options is the entry of the last item.
    #[test]
    fn a_lost_send_text_with_an_unknown_bit_in_an_entry_is_malformed() {
        let refused = malformed("unknown bit in the filled options of an item");
        let set_third_bit = |payload: &mut Vec<u8>| {
            let last = payload.last_mut().expect("the entry of the last item");
            *last |= 0b100;
        };
        let options = OptionsOfLostSend::RememberedNotCompared(vec![BOTH_FILLED]);
        let send = lost_send(options).to_text().unwrap();
        let send = with_changed_payload(&send, set_third_bit);
        assert_eq!(OutcomeUnknownTaskSend::parse(&send), Err(refused.clone()));
        let options = OptionsOfLostSend::RememberedNotCompared(vec![BY_CALLER; 3]);
        let batch = lost_batch_of_three(options).to_text().unwrap();
        let batch = with_changed_payload(&batch, set_third_bit);
        assert_eq!(OutcomeUnknownTaskSendBatch::parse(&batch), Err(refused));
    }

    #[test]
    fn a_lost_send_text_with_an_entry_too_few_or_too_many_is_malformed() {
        let too_few = malformed("unexpected end of payload");
        let too_many = malformed("trailing bytes in payload");
        let remove_entry = |payload: &mut Vec<u8>| {
            let entry = payload.pop();
            assert_eq!(entry, Some(BOTH_FILLED.to_byte()));
        };
        let add_entry = |payload: &mut Vec<u8>| payload.push(BOTH_FILLED.to_byte());

        let options = OptionsOfLostSend::RememberedNotCompared(vec![BOTH_FILLED]);
        let send = lost_send(options).to_text().unwrap();
        for (text, refused) in [
            (with_changed_payload(&send, remove_entry), &too_few),
            (with_changed_payload(&send, add_entry), &too_many),
        ] {
            assert_eq!(OutcomeUnknownTaskSend::parse(&text).as_ref(), Err(refused));
        }

        let options = OptionsOfLostSend::RememberedNotCompared(vec![BOTH_FILLED; 3]);
        let batch = lost_batch_of_three(options).to_text().unwrap();
        for (text, refused) in [
            (with_changed_payload(&batch, remove_entry), &too_few),
            (with_changed_payload(&batch, add_entry), &too_many),
        ] {
            assert_eq!(
                OutcomeUnknownTaskSendBatch::parse(&text).as_ref(),
                Err(refused)
            );
        }
    }

    /// A send whose options are more entries than its items is a defect of its maker: the
    /// writer stops the process and gives no refusal of the request.
    #[test]
    #[should_panic(expected = "the filled options of a lost send are one for each item")]
    fn the_text_of_a_send_with_more_filled_options_than_items_is_a_defect() {
        let options = OptionsOfLostSend::RememberedNotCompared(vec![BOTH_FILLED; 2]);
        let _never: Result<String, TextFormError> = lost_send(options).to_text();
    }

    /// The same for a batch whose options are fewer entries than its items.
    #[test]
    #[should_panic(expected = "the filled options of a lost send are one for each item")]
    fn the_text_of_a_batch_with_fewer_filled_options_than_items_is_a_defect() {
        let options = OptionsOfLostSend::RememberedNotCompared(vec![BOTH_FILLED; 2]);
        let _never: Result<String, TextFormError> = lost_batch_of_three(options).to_text();
    }

    /// A text of version 3 has no options tag. The version refuses it, before the payload
    /// is read.
    #[test]
    fn a_lost_send_text_of_version_three_is_refused_as_an_older_version() {
        let lost = lost_send(OptionsOfLostSend::AsTheCallReadThem);
        let mut raw = vec![
            3_u8,
            TextFormKind::OutcomeUnknown.kind_byte(),
            OUTCOME_SUBTAG_TASK_SEND,
        ];
        write_prepared_task_send(&mut raw, &lost.send).unwrap();
        let checksum = compute_text_form_checksum(&raw);
        raw.extend_from_slice(&checksum);
        let text = format!("ou_{}", encode_base64url_nopad(&raw));
        assert_eq!(
            OutcomeUnknownTaskSend::parse(&text),
            Err(malformed("unsupported older format version"))
        );
    }

    fn lost_start(class: LeftOutOptions) -> OutcomeUnknownWorkflowStart {
        let item = WorkflowStartItem::new("flow", Some(1), 3, b"{}".to_vec());
        OutcomeUnknownWorkflowStart {
            start: prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).unwrap(),
            form: WorkflowForm::Graph,
            class,
        }
    }

    #[test]
    fn the_text_of_a_lost_start_says_whether_its_class_was_remembered() {
        for class in [
            LeftOutOptions::AsTheCallReadThem,
            LeftOutOptions::RememberedNotCompared,
        ] {
            let lost = lost_start(class);
            let text = lost.to_text().unwrap();
            assert_eq!(OutcomeUnknownWorkflowStart::parse(&text), Ok(lost));
        }
    }

    /// The flag of the class follows the operation tag and the form of the workflow.
    #[test]
    fn a_lost_start_text_with_an_unknown_flag_of_its_class_is_malformed() {
        let text = lost_start(LeftOutOptions::AsTheCallReadThem)
            .to_text()
            .unwrap();
        let text = with_changed_payload(&text, |payload| payload[2] = 2);
        assert_eq!(
            OutcomeUnknownWorkflowStart::parse(&text),
            Err(malformed("invalid tag of the options of a lost call"))
        );
    }

    /// A process remembers a class by its version. The control is the same start whose class
    /// was given or read: it needs no version.
    #[test]
    fn a_lost_start_text_with_a_remembered_class_and_no_version_is_malformed() {
        let with_no_version = |class| {
            let mut lost = lost_start(class);
            lost.start.version = None;
            lost
        };
        let remembered = with_no_version(LeftOutOptions::RememberedNotCompared);
        assert_eq!(
            OutcomeUnknownWorkflowStart::parse(&remembered.to_text().unwrap()),
            Err(malformed(
                "a lost start with a remembered retention class names no version"
            ))
        );
        let read = with_no_version(LeftOutOptions::AsTheCallReadThem);
        let text = read.to_text().unwrap();
        assert_eq!(OutcomeUnknownWorkflowStart::parse(&text), Ok(read));
    }

    /// A text of version 3 has no flag of the class of a start. The version refuses it,
    /// before the payload is read.
    #[test]
    fn a_lost_start_text_of_version_three_is_refused_as_an_older_version() {
        let lost = lost_start(LeftOutOptions::AsTheCallReadThem);
        let mut raw = vec![
            3_u8,
            TextFormKind::OutcomeUnknown.kind_byte(),
            OUTCOME_SUBTAG_WORKFLOW_START,
        ];
        write_workflow_form(&mut raw, lost.form);
        write_prepared_workflow_start(&mut raw, &lost.start).unwrap();
        let checksum = compute_text_form_checksum(&raw);
        raw.extend_from_slice(&checksum);
        let text = format!("ou_{}", encode_base64url_nopad(&raw));
        assert_eq!(
            OutcomeUnknownWorkflowStart::parse(&text),
            Err(malformed("unsupported older format version"))
        );
    }

    /// A checked form refuses exactly what the encoding refuses, with the same error, and
    /// gives the same text. The page cursor has the smallest bound, so the test is cheap.
    #[test]
    fn a_checked_text_form_refuses_and_gives_what_the_encoding_does() {
        let kind = TextFormKind::PageCursor;
        let mut refused = 0;
        for length in 0..=kind.max_bytes() {
            let payload = vec![7u8; length];
            let checked = CheckedTextForm::new(kind, payload.clone()).map(|form| form.to_text());
            refused += u32::from(checked.is_err());
            assert_eq!(checked, encode_text_form(kind, &payload), "{length} bytes");
        }
        assert!(refused > 0, "the bound was reached");
    }

    #[test]
    fn all_opaque_text_forms_round_trip_and_enforce_pre_decode_caps_and_errors() {
        assert_eq!(TextFormKind::ALL.len(), 10);

        // 1. TaskRunId
        let tr = TaskRunIdText(mint_task_id().unwrap());
        let tr_text = tr.to_text().unwrap();
        assert!(tr_text.starts_with("tr_"));
        assert_eq!(TaskRunIdText::parse(&tr_text).unwrap(), tr);

        // 2. WorkflowRunId
        let wr = WorkflowRunIdText(mint_task_id().unwrap());
        let wr_text = wr.to_text().unwrap();
        assert!(wr_text.starts_with("wr_"));
        assert_eq!(WorkflowRunIdText::parse(&wr_text).unwrap(), wr);

        // 3. QuarantineId (both with and without workflow_run_id)
        let qr1 = QuarantineIdText {
            event_seq: 42_000,
            workflow_run_id: Some(wr.0),
        };
        assert_eq!(
            QuarantineIdText::parse(&qr1.to_text().unwrap()).unwrap(),
            qr1
        );
        let qr2 = QuarantineIdText {
            event_seq: 7,
            workflow_run_id: None,
        };
        assert_eq!(
            QuarantineIdText::parse(&qr2.to_text().unwrap()).unwrap(),
            qr2
        );
        for event_seq in [0, -1, i64::MIN] {
            let no_event = QuarantineIdText {
                event_seq,
                workflow_run_id: None,
            };
            assert!(
                matches!(
                    QuarantineIdText::parse(&no_event.to_text().unwrap()),
                    Err(TextFormError::Malformed { .. })
                ),
                "the feed counts its events from 1, not from {event_seq}"
            );
        }

        // 4. WorkerId
        let wk = WorkerIdText(12345);
        let wk_text = wk.to_text().unwrap();
        assert!(wk_text.starts_with("wk_"));
        assert_eq!(WorkerIdText::parse(&wk_text).unwrap(), wk);

        // The id of a child process incident
        for number in [1, i64::MAX] {
            let incident = ChildProcessIncidentIdText(number);
            let text = incident.to_text().unwrap();
            assert!(text.starts_with("ci_"));
            assert_eq!(ChildProcessIncidentIdText::parse(&text).unwrap(), incident);
        }
        let short_payload =
            encode_text_form(TextFormKind::ChildProcessIncidentId, &[0; 4]).unwrap();
        assert!(matches!(
            ChildProcessIncidentIdText::parse(&short_payload),
            Err(TextFormError::Malformed { .. })
        ));

        // 5. FeedPosition
        let fp = FeedPositionText::end_of_group(987_654_321);
        let fp_text = fp.to_text().unwrap();
        assert!(fp_text.starts_with("fp_"));
        assert_eq!(FeedPositionText::parse(&fp_text).unwrap(), fp);

        // 6. ChangeToken
        let ct = ChangeTokenText(
            ChangeToken::of_state_change_seq(Uuid::from_u128(8), 3)
                .to_bytes()
                .to_vec(),
        );
        let ct_text = ct.to_text().unwrap();
        assert!(ct_text.starts_with("ct_"));
        assert_eq!(ChangeTokenText::parse(&ct_text).unwrap(), ct);

        // 7. PageCursor
        let pc = PageCursorText(b"page-cursor-payload-bytes".to_vec());
        let pc_text = pc.to_text().unwrap();
        assert!(pc_text.starts_with("pc_"));
        assert_eq!(PageCursorText::parse(&pc_text).unwrap(), pc);

        // 8. HeldCall
        let dc = DeferredCallText(vec![0xaa; 1024]);
        let dc_text = dc.to_text().unwrap();
        assert!(dc_text.starts_with("dc_"));
        assert_eq!(DeferredCallText::parse(&dc_text).unwrap(), dc);

        // 9. OutcomeUnknown (single send + batch with all optional fields)
        let mut rich = TaskSendItem::new("wait_whole_task", 1, br#"{"amount":100}"#.to_vec());
        rich.queue_override = Some("secondary".to_owned());
        rich.priority = 12;
        rich.max_attempts = 5;
        rich.due = TaskSendDue::AfterDelay(Duration::from_secs(45));
        rich.deadline = Some(TaskSendDeadline::AfterDue {
            duration: Duration::from_secs(120),
            scope: DeadlineScope::BeforeEveryAttempt,
        });
        rich.once = Some(SendOnce::new("inv-123", 3_600).unwrap());
        rich.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wait_whole"));
        rich.trace = Some(TaskSendTrace {
            trace_id: Uuid::new_v4(),
            trace_carrier: r#"{"traceparent":"00-1111-2222-01"}"#.to_owned(),
        });

        let prep = prepare_task_send(&rich, &PrepareSendConfig::default()).unwrap();
        let ou_single = OutcomeUnknownTaskSend {
            send: prep.clone(),
            options: OptionsOfLostSend::AsTheCallReadThem,
        };
        let ou_single_text = ou_single.to_text().unwrap();
        assert!(ou_single_text.starts_with("ou_"));
        assert_eq!(
            OutcomeUnknownTaskSend::parse(&ou_single_text).unwrap(),
            ou_single
        );

        // Subtag mismatch between single send and batch -> Malformed.
        assert!(matches!(
            OutcomeUnknownTaskSendBatch::parse(&ou_single_text),
            Err(TextFormError::Malformed { .. })
        ));

        let batch = prepare_task_send_batch(
            &TaskSendBatch::new(vec![
                {
                    let mut forever_item = TaskSendItem::new("plain_task", 1, b"one".to_vec());
                    forever_item.once = Some(SendOnce::forever("forever-inv").unwrap());
                    forever_item
                },
                rich,
            ]),
            &PrepareSendConfig::default(),
        )
        .unwrap();
        let ou_batch = OutcomeUnknownTaskSendBatch {
            batch,
            options: OptionsOfLostSend::AsTheCallReadThem,
        };
        let ou_batch_text = ou_batch.to_text().unwrap();
        let parsed_batch = OutcomeUnknownTaskSendBatch::parse(&ou_batch_text).unwrap();
        assert_eq!(parsed_batch, ou_batch);
        assert_eq!(
            parsed_batch.batch.items[0]
                .once
                .as_ref()
                .unwrap()
                .keep_micros,
            None
        );

        // Pre-decode UTF-8 byte cap enforcement across all small & medium kinds.
        for kind in [
            TextFormKind::TaskRunId,
            TextFormKind::WorkflowRunId,
            TextFormKind::QuarantineId,
            TextFormKind::WorkerId,
            TextFormKind::FeedPosition,
            TextFormKind::ChangeToken,
            TextFormKind::PageCursor,
            TextFormKind::HeldCall,
            TextFormKind::ChildProcessIncidentId,
        ] {
            let oversized = format!("{}{}", kind.prefix(), "A".repeat(kind.max_bytes()));
            assert!(oversized.len() > kind.max_bytes());
            let err = decode_text_form(kind, &oversized).unwrap_err();
            assert!(matches!(err, TextFormError::TooLarge { .. }));
            assert_eq!(err.invalid_call_code(), InvalidCallCode::TextSizeOutOfRange);
        }
        assert_eq!(TextFormKind::OutcomeUnknown.max_bytes(), 360_710_144);

        // WrongKind -> TextOfAnotherKind.
        let wrong_kind = WorkflowRunIdText::parse(&tr_text).unwrap_err();
        assert_eq!(
            wrong_kind,
            TextFormError::WrongKind {
                expected: TextFormKind::WorkflowRunId,
                actual: TextFormKind::TaskRunId,
            }
        );
        assert_eq!(
            wrong_kind.invalid_call_code(),
            InvalidCallCode::TextOfAnotherKind
        );

        // NewerFormat -> TextFromNewerFormat.
        let mut newer_raw = vec![
            TEXT_FORM_FORMAT_VERSION + 1,
            TextFormKind::WorkerId.kind_byte(),
        ];
        newer_raw.extend_from_slice(&42_i32.to_be_bytes());
        let newer_chk = compute_text_form_checksum(&newer_raw);
        newer_raw.extend_from_slice(&newer_chk);
        let newer_text = format!("wk_{}", encode_base64url_nopad(&newer_raw));
        let newer_err = WorkerIdText::parse(&newer_text).unwrap_err();
        assert_eq!(
            newer_err,
            TextFormError::NewerFormat {
                expected: TextFormKind::WorkerId,
                version: 2,
            }
        );
        assert_eq!(
            newer_err.invalid_call_code(),
            InvalidCallCode::TextFromNewerFormat
        );

        // Malformed cases -> TextFormMalformed.
        // 1) Corrupted checksum (flip last char).
        let mut corrupted = wk_text.clone();
        let last = corrupted.pop().unwrap();
        corrupted.push(if last == 'A' { 'B' } else { 'A' });
        let chk_err = WorkerIdText::parse(&corrupted).unwrap_err();
        assert!(matches!(chk_err, TextFormError::Malformed { .. }));
        assert_eq!(
            chk_err.invalid_call_code(),
            InvalidCallCode::TextFormMalformed
        );

        // Older OutcomeUnknown format version (v1) -> Malformed (TextFormMalformed).
        let mut old_ou_raw = vec![1_u8, TextFormKind::OutcomeUnknown.kind_byte(), 1, 2, 3];
        let old_ou_chk = compute_text_form_checksum(&old_ou_raw);
        old_ou_raw.extend_from_slice(&old_ou_chk);
        let old_ou_text = format!("ou_{}", encode_base64url_nopad(&old_ou_raw));
        let old_ou_err = decode_text_form(TextFormKind::OutcomeUnknown, &old_ou_text).unwrap_err();
        assert!(
            matches!(
                old_ou_err,
                TextFormError::Malformed {
                    expected: TextFormKind::OutcomeUnknown,
                    reason: "unsupported older format version",
                }
            ),
            "expected Malformed for v1 ou_ text, got {old_ou_err:?}"
        );
        assert_eq!(
            old_ou_err.invalid_call_code(),
            InvalidCallCode::TextFormMalformed
        );

        // Newer OutcomeUnknown format version (v3) -> NewerFormat (TextFromNewerFormat).
        let mut newer_ou_raw = vec![
            OUTCOME_UNKNOWN_FORMAT_VERSION + 1,
            TextFormKind::OutcomeUnknown.kind_byte(),
            1,
        ];
        let newer_ou_chk = compute_text_form_checksum(&newer_ou_raw);
        newer_ou_raw.extend_from_slice(&newer_ou_chk);
        let newer_ou_text = format!("ou_{}", encode_base64url_nopad(&newer_ou_raw));
        let newer_ou_err =
            decode_text_form(TextFormKind::OutcomeUnknown, &newer_ou_text).unwrap_err();
        assert_eq!(
            newer_ou_err,
            TextFormError::NewerFormat {
                expected: TextFormKind::OutcomeUnknown,
                version: OUTCOME_UNKNOWN_FORMAT_VERSION + 1,
            }
        );

        // 2) Padding '=' rejected.
        assert!(matches!(
            WorkerIdText::parse(&format!("{wk_text}==")),
            Err(TextFormError::Malformed { .. })
        ));

        // 3) Unknown prefix rejected.
        assert!(matches!(
            WorkerIdText::parse("xx_AAAA"),
            Err(TextFormError::Malformed { .. })
        ));

        // 4) Non-canonical base64url trailing bits rejected.
        assert!(decode_base64url_nopad("AB").is_err());
    }

    #[tokio::test]
    async fn repeat_task_send_and_batch_handle_committed_uncommitted_closed_detaching_and_dropped_ranges(
    ) {
        let fx = TaskSendFixture::new().await;
        let cfg = PrepareSendConfig::default();
        let t0 = fx.db_now().await;

        // 1. Committed first call: send task A, then repeat -> first_call_committed = true.
        let mut item_a =
            TaskSendItem::new("plain_task", fx.period_14d_class, br#"{"a":1}"#.to_vec());
        item_a.task_run_id = Some(mint_task_id_at(t0.timestamp_millis()).unwrap());
        let prep_a = prepare_task_send(&item_a, &cfg).unwrap();
        let _ = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep_a,
            SendMode::Fresh,
        )
        .await
        .expect("commit item A");

        let token_a = OutcomeUnknownTaskSend {
            send: prep_a.clone(),
            options: OptionsOfLostSend::AsTheCallReadThem,
        }
        .to_text()
        .unwrap();
        let parsed_a = OutcomeUnknownTaskSend::parse(&token_a).unwrap();
        let rep_a = repeat_task_send(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &parsed_a.send,
            RepeatWrite::Allowed,
        )
        .await
        .expect("repeat committed item A");
        assert!(matches!(
            rep_a,
            RepeatOutcome::Repaired {
                first_call_committed: true,
                answer: SendTaskAnswer {
                    item: SendItemOutcome::Sent { task_run_id, .. }
                }
            } if task_run_id == prep_a.task_run_id
        ));

        // 2. Uncommitted first call in OPEN range with OLD timestamp (> 5 min skew):
        //    Mint IDs at T0, then advance DB clock by 10 minutes so Fresh refuses with
        //    ClientClockSkewTooLarge, while repeat skips skew and commits cleanly!
        let mut item_b =
            TaskSendItem::new("plain_task", fx.period_14d_class, br#"{"b":2}"#.to_vec());
        item_b.task_run_id = Some(mint_task_id_at(t0.timestamp_millis() + 10).unwrap());
        let prep_b = prepare_task_send(&item_b, &cfg).unwrap();

        let mut batch_items = Vec::new();
        for idx in 0..3_i64 {
            let mut bi = TaskSendItem::new(
                "plain_task",
                fx.period_14d_class,
                format!(r#"{{"batch":{idx}}}"#).into_bytes(),
            );
            bi.task_run_id = Some(mint_task_id_at(t0.timestamp_millis() + 20 + idx).unwrap());
            batch_items.push(bi);
        }
        let prep_batch = prepare_task_send_batch(&TaskSendBatch::new(batch_items), &cfg).unwrap();

        // Also prepare an uncommitted ID in T0's leaf for Closed / Detaching / Dropped tests.
        let mut item_closed =
            TaskSendItem::new("plain_task", fx.period_14d_class, br#"{"c":3}"#.to_vec());
        item_closed.task_run_id = Some(mint_task_id_at(t0.timestamp_millis() + 50).unwrap());
        let prep_closed = prepare_task_send(&item_closed, &cfg).unwrap();

        // Advance clock by 10 minutes (> MAX_CLIENT_CLOCK_SKEW = 5 minutes).
        fx.advance_clock(Duration::from_secs(600)).await;

        // Fresh send fails skew check.
        assert!(matches!(
            send_task(
                &fx.core,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &prep_b,
                SendMode::Fresh
            )
            .await,
            Err(SendTaskError::ClientClockSkewTooLarge { .. })
        ));

        // Repeat skips skew check and commits item B (first_call_committed = false).
        let token_b = OutcomeUnknownTaskSend {
            send: prep_b.clone(),
            options: OptionsOfLostSend::AsTheCallReadThem,
        }
        .to_text()
        .unwrap();
        let parsed_b = OutcomeUnknownTaskSend::parse(&token_b).unwrap();
        let rep_b1 = repeat_task_send(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &parsed_b.send,
            RepeatWrite::Allowed,
        )
        .await
        .expect("repeat uncommitted item B in open range");
        assert!(matches!(
            rep_b1,
            RepeatOutcome::Repaired {
                first_call_committed: false,
                answer: SendTaskAnswer {
                    item: SendItemOutcome::Sent { task_run_id, .. }
                }
            } if task_run_id == prep_b.task_run_id
        ));

        // Second repeat finds committed item B (first_call_committed = true).
        let rep_b2 = repeat_task_send(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &parsed_b.send,
            RepeatWrite::Allowed,
        )
        .await
        .expect("second repeat finds committed item B");
        assert!(matches!(
            rep_b2,
            RepeatOutcome::Repaired {
                first_call_committed: true,
                ..
            }
        ));

        // Batch repeat: first commits (false), second finds committed (true).
        let token_batch = OutcomeUnknownTaskSendBatch {
            batch: prep_batch.clone(),
            options: OptionsOfLostSend::AsTheCallReadThem,
        }
        .to_text()
        .unwrap();
        let parsed_batch = OutcomeUnknownTaskSendBatch::parse(&token_batch).unwrap();
        let rep_batch_1 = repeat_task_send_batch(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &parsed_batch.batch,
            RepeatWrite::Allowed,
        )
        .await
        .expect("first batch repeat commits");
        assert!(matches!(
            rep_batch_1,
            RepeatOutcome::Repaired {
                first_call_committed: false,
                ref answer,
            } if answer.items.len() == 3
        ));
        let rep_batch_2 = repeat_task_send_batch(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &parsed_batch.batch,
            RepeatWrite::Allowed,
        )
        .await
        .expect("second batch repeat sees committed");
        assert!(matches!(
            rep_batch_2,
            RepeatOutcome::Repaired {
                first_call_committed: true,
                ref answer,
            } if answer.items.len() == 3
        ));

        // End all 5 committed runs so T0's partition range can close cleanly.
        fx.end_task_run_completed(prep_a.task_run_id, fx.period_14d_class)
            .await;
        fx.end_task_run_completed(prep_b.task_run_id, fx.period_14d_class)
            .await;
        for bi in &prep_batch.items {
            fx.end_task_run_completed(bi.task_run_id, fx.period_14d_class)
                .await;
        }

        // Advance clock by 2 days and close T0's range (state = 2, purged_at = NULL).
        fx.advance_clock(Duration::from_secs(2 * 86_400)).await;
        let close_rep =
            close_eligible_ranges(&fx.core, StatementLog::Off, &CloseOptions::default())
                .await
                .expect("close T0 range");
        assert!(close_rep.closed_count() >= 1);

        // Even while CLOSED, repeating committed item A STILL returns first_call_committed = true!
        let rep_a_closed = repeat_task_send(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep_a,
            RepeatWrite::Allowed,
        )
        .await
        .expect("repeat committed item A in closed range");
        assert!(matches!(
            rep_a_closed,
            RepeatOutcome::Repaired {
                first_call_committed: true,
                ..
            }
        ));

        // 3. Uncommitted item in CLOSED range -> RefusedFirstCallNotCommitted!
        let rep_closed = repeat_task_send(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep_closed,
            RepeatWrite::Allowed,
        )
        .await
        .expect("repeat uncommitted item in closed range");
        let closed_range_id = match rep_closed {
            RepeatOutcome::RefusedFirstCallNotCommitted {
                cause:
                    NotCommittedCause::RangeClosed {
                        retention_class_id,
                        range_id,
                    },
            } => {
                assert_eq!(retention_class_id, fx.period_14d_class);
                range_id
            }
            other => panic!("expected RefusedFirstCallNotCommitted, got {other:?}"),
        };

        // 4a. DETACHING range (state = 3) -> OutcomeUnknowable (NOT RefusedFirstCallNotCommitted)!
        sql::query("UPDATE horsies.horsies_partition_ranges SET state = 3 WHERE range_id = $1")
            .bind(closed_range_id)
            .execute(&fx.pool)
            .await
            .unwrap();
        let rep_detaching = repeat_task_send(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep_closed,
            RepeatWrite::Allowed,
        )
        .await
        .expect("repeat in detaching range");
        assert_eq!(
            rep_detaching,
            RepeatOutcome::OutcomeUnknowable {
                removed: RemovedRecord::IdRange {
                    retention_class_id: fx.period_14d_class,
                    range_id: closed_range_id,
                },
            }
        );

        // 4b. DROPPED range (state = 4, physical leaf dropped -> SQLSTATE 42P01!) -> OutcomeUnknowable!
        sql::query("UPDATE horsies.horsies_partition_ranges SET state = 2 WHERE range_id = $1")
            .bind(closed_range_id)
            .execute(&fx.pool)
            .await
            .unwrap();
        fx.advance_clock(Duration::from_secs(15 * 86_400)).await;
        let drop_rep = drop_expired_ranges(&fx.core, StatementLog::Off, &DropOptions::default())
            .await
            .expect("drop T0 range");
        assert!(
            drop_rep.fact_outcomes.iter().any(|o| matches!(
                o,
                crate::core::history::outcomes::RangeDropOutcome::Dropped { .. }
                    | crate::core::history::outcomes::RangeDropOutcome::FinalizedAndDropped { .. }
            )),
            "expected dropped range in {:?}",
            drop_rep.fact_outcomes
        );

        // Confirm the physical leaf is genuinely gone (42P01 path exercised).
        let (lower_date, _) = aligned_range_for_date(t0.date_naive(), 1);
        let leaf_ident =
            period_leaf_name("horsies_task_runs", fx.period_14d_class, lower_date).unwrap();
        let leaf_exists: bool =
            sql::query_scalar("SELECT to_regclass('horsies.' || $1) IS NOT NULL")
                .bind(leaf_ident.as_str())
                .fetch_one(&fx.pool)
                .await
                .unwrap();
        assert!(
            !leaf_exists,
            "expected leaf {leaf_ident} to be physically dropped"
        );

        let rep_dropped = repeat_task_send(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep_closed,
            RepeatWrite::Allowed,
        )
        .await
        .expect("repeat after leaf drop handles 42P01 cleanly");
        assert_eq!(
            rep_dropped,
            RepeatOutcome::OutcomeUnknowable {
                removed: RemovedRecord::IdRange {
                    retention_class_id: fx.period_14d_class,
                    range_id: closed_range_id,
                },
            }
        );
    }

    #[tokio::test]
    async fn probe_operator_command_repeat_covers_not_committed_already_applied_and_lost_to_retention(
    ) {
        let fx = TaskSendFixture::new().await;
        let cmd_id = mint_task_id().unwrap();

        // 1. Before apply -> NotCommitted.
        assert_eq!(
            probe_operator_command_repeat(&fx.core, StatementLog::Off, cmd_id)
                .await
                .unwrap(),
            OperatorCommandRepeatProbe::NotCommitted
        );

        // 2. After apply -> AlreadyApplied.
        let req = SetMaxOpenRequest {
            command_id: cmd_id,
            limit_name: "wait_whole".to_owned(),
            new_max_open: 5,
            operator_reason: "probe test".to_owned(),
        };
        assert!(matches!(
            set_max_open(&fx.core, StatementLog::Off, &req)
                .await
                .unwrap(),
            SetMaxOpenOutcome::Applied { .. }
        ));
        let found = probe_operator_command_repeat(&fx.core, StatementLog::Off, cmd_id)
            .await
            .unwrap();
        assert!(matches!(
            found,
            OperatorCommandRepeatProbe::AlreadyApplied {
                command_id,
                kind: 19,
                answer: 1,
                ..
            } if command_id == cmd_id
        ));

        // 3. Sweep mark past unseen command_id - 5 min -> LostToRetention.
        sql::query(
            "INSERT INTO horsies.horsies_sweep_marks (deleted_below, record_kind) \
             VALUES (horsies.horsies_now() + interval '1 hour', 2) \
             ON CONFLICT (record_kind) DO UPDATE SET deleted_below = EXCLUDED.deleted_below",
        )
        .execute(&fx.pool)
        .await
        .unwrap();
        let unseen = mint_task_id().unwrap();
        let lost = probe_operator_command_repeat(&fx.core, StatementLog::Off, unseen)
            .await
            .unwrap();
        assert!(matches!(
            lost,
            OperatorCommandRepeatProbe::LostToRetention { command_id, .. } if command_id == unseen
        ));
    }

    #[test]
    fn a_change_token_text_with_a_valid_envelope_and_a_body_that_is_no_token_is_malformed() {
        let wrong_length = encode_text_form(TextFormKind::ChangeToken, &[1, 2, 3, 4, 5, 6, 7, 8])
            .expect("a short body encodes");
        let error = ChangeTokenText::parse(&wrong_length).unwrap_err();
        assert!(
            matches!(error, TextFormError::Malformed { .. }),
            "{error:?}"
        );
        assert_eq!(
            error.invalid_call_code(),
            InvalidCallCode::TextFormMalformed
        );
        let mut unknown_kind = ChangeToken::of_state_change_seq(Uuid::from_u128(8), 3)
            .to_bytes()
            .to_vec();
        unknown_kind[16] = 9;
        let text = encode_text_form(TextFormKind::ChangeToken, &unknown_kind)
            .expect("a token body encodes");
        let error = ChangeTokenText::parse(&text).unwrap_err();
        assert_eq!(
            error.invalid_call_code(),
            InvalidCallCode::TextFormMalformed
        );
    }

    #[test]
    fn write_text_form_streams_into_one_buffer_matching_reference_encoding() {
        let kinds = [
            (TextFormKind::ChangeToken, 128_usize),
            (TextFormKind::OutcomeUnknown, 4096_usize),
            (TextFormKind::HeldCall, 1024_usize),
        ];
        for (kind, large_len) in kinds {
            for len in [0_usize, 1, 2, 3, 4, 5, 6, 7, 15, 16, 17, large_len] {
                let payload: Vec<u8> = (0..len)
                    .map(|i| (i.wrapping_mul(37) & 0xff) as u8)
                    .collect();
                let encoded_len = text_form_len(kind, payload.len()).expect("fits");

                let mut raw = Vec::with_capacity(raw_text_form_len(payload.len()));
                raw.push(kind.format_version());
                raw.push(kind.kind_byte());
                raw.extend_from_slice(&payload);
                raw.extend_from_slice(&compute_text_form_checksum(&raw));
                let reference = format!("{}{}", kind.prefix(), encode_base64url_nopad(&raw));

                let mut out = Vec::with_capacity(encoded_len);
                let initial_ptr = out.as_ptr();
                write_text_form_into(kind, &payload, &mut out);

                assert_eq!(out.as_ptr(), initial_ptr, "no reallocation for len={len}");
                assert_eq!(out.capacity(), encoded_len);
                assert_eq!(out.len(), encoded_len);
                let streamed = String::from_utf8(out).expect("ascii");
                assert_eq!(streamed, reference);
                assert_eq!(
                    decode_text_form(kind, &streamed).expect("round-trip"),
                    payload
                );
            }
        }
    }
}
