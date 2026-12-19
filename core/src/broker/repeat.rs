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
use uuid::Uuid;

use crate::broker::core_rows::{
    checkout_batch, column, one_row, query_on, query_unnamed_on, RowDecodeError, StatementLog,
};
use crate::broker::enqueue_task::{
    send_task_batch_with_lineage, NoticeDrain, ReplayedRunEnd, SendItemOutcome,
    SendLimitDisposition, SendMode, SendTaskAnswer, SendTaskBatchAnswer, SendTaskError,
    SendTaskLineage,
};
use crate::broker::error::BrokerError;
use crate::broker::registries::{RunLimitScope, WorkflowForm};
use crate::broker::run_limits::RunLimitError;
use crate::broker::workflow_start::{
    PreparedWorkflowStart, PreparedWorkflowStartBatch, StartLimitDisposition, StartMode,
    StartWorkflowAnswer, StartWorkflowBatchAnswer, StartWorkflowError, StartWorkflowItemOutcome,
    WorkflowStartDeadline, WorkflowStartDue, WorkflowStartTrace, WorkflowStartValidationError,
};
use crate::broker::workflow_waits::{ChangeToken, ChangeTokenRefused};
use crate::catalog::InvalidCallCode;
use crate::core::defaults::{
    BATCH_ITEM_MAXIMUM, MAX_CLIENT_CLOCK_SKEW_SECS, TEXT_FORM_MAX_CHANGE_TOKEN,
    TEXT_FORM_MAX_DEFERRED_CALL, TEXT_FORM_MAX_FEED_POSITION, TEXT_FORM_MAX_OUTCOME_UNKNOWN,
    TEXT_FORM_MAX_PAGE_CURSOR, TEXT_FORM_MAX_QUARANTINE_ID, TEXT_FORM_MAX_TASK_RUN_ID,
    TEXT_FORM_MAX_WORKER_ID, TEXT_FORM_MAX_WORKFLOW_RUN_ID,
};
use crate::core::history::ddl::classes::class_partition_name;
use crate::core::history::ddl::runtime_names::period_leaf_name;
use crate::core::history::enqueue::{
    DeclaredRunLimit, PreparedOnceKey, PreparedTaskSend, PreparedTaskSendBatch,
    SendValidationError, TaskSendDeadline, TaskSendDue, TaskSendTrace,
};
use crate::core::history::identity::uuid7::{is_client_uuid7, uuid7_birth_at};
use crate::core::history::periods::aligned_range_for_date;
use crate::core::task::DeadlineScope;
use crate::db::{
    CorePool, ParameterType, PooledConnection, RefusalCause, StatementFailure, TypedStatement,
    WorkDeadline,
};
use crate::text_forms::LostCallSubtag;
use crate::workflow_engine::start_statement::{start_workflow_batch_with_lineage, StartLineage};

/// Current binary envelope version for opaque text forms other than lost-call
/// (`ou_`) tokens.
pub const TEXT_FORM_FORMAT_VERSION: u8 = 1;

/// Current binary envelope version for lost-call (`ou_`, `OutcomeUnknown`)
/// text forms. Older versions (e.g. version 1, which stored `Once` keep in
/// whole seconds, and version 2, which named no workflow form) are refused as
/// malformed.
pub const OUTCOME_UNKNOWN_FORMAT_VERSION: u8 = 3;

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

fn encode_base64url_nopad(input: &[u8]) -> String {
    let mut out = Vec::with_capacity(b64url_encoded_len(input.len()));
    let mut chunks = input.chunks_exact(3);
    for chunk in &mut chunks {
        let n = (u32::from(chunk[0]) << 16) | (u32::from(chunk[1]) << 8) | u32::from(chunk[2]);
        out.push(B64URL_ALPHABET[((n >> 18) & 0x3f) as usize]);
        out.push(B64URL_ALPHABET[((n >> 12) & 0x3f) as usize]);
        out.push(B64URL_ALPHABET[((n >> 6) & 0x3f) as usize]);
        out.push(B64URL_ALPHABET[(n & 0x3f) as usize]);
    }
    match chunks.remainder() {
        [] => {}
        [a] => {
            let n = u32::from(*a) << 16;
            out.push(B64URL_ALPHABET[((n >> 18) & 0x3f) as usize]);
            out.push(B64URL_ALPHABET[((n >> 12) & 0x3f) as usize]);
        }
        [a, b] => {
            let n = (u32::from(*a) << 16) | (u32::from(*b) << 8);
            out.push(B64URL_ALPHABET[((n >> 18) & 0x3f) as usize]);
            out.push(B64URL_ALPHABET[((n >> 12) & 0x3f) as usize]);
            out.push(B64URL_ALPHABET[((n >> 6) & 0x3f) as usize]);
        }
        _ => {}
    }
    // Every pushed byte is guaranteed ASCII from B64URL_ALPHABET.
    String::from_utf8(out).unwrap_or_default()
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

fn decode_base64url_nopad(encoded: &str) -> Result<Vec<u8>, &'static str> {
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
    DeferredCall,
    OutcomeUnknown,
}

impl TextFormKind {
    /// Every opaque text form kind in canonical order.
    pub const ALL: [Self; 9] = [
        Self::TaskRunId,
        Self::WorkflowRunId,
        Self::QuarantineId,
        Self::WorkerId,
        Self::FeedPosition,
        Self::ChangeToken,
        Self::PageCursor,
        Self::DeferredCall,
        Self::OutcomeUnknown,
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
            Self::DeferredCall => "dc_",
            Self::OutcomeUnknown => "ou_",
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
            Self::DeferredCall => 8,
            Self::OutcomeUnknown => 9,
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
            Self::DeferredCall => TEXT_FORM_MAX_DEFERRED_CALL,
            Self::OutcomeUnknown => TEXT_FORM_MAX_OUTCOME_UNKNOWN,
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
            "dc_" => Some(Self::DeferredCall),
            "ou_" => Some(Self::OutcomeUnknown),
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
            | Self::DeferredCall => TEXT_FORM_FORMAT_VERSION,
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
            8 => Some(Self::DeferredCall),
            9 => Some(Self::OutcomeUnknown),
            _ => None,
        }
    }
}

/// Failure encoding or decoding one of the 9 opaque text forms.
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

/// Encodes `payload` into the canonical opaque text form for `kind`, enforcing
/// `kind.max_bytes()` before building the output string.
pub fn encode_text_form(kind: TextFormKind, payload: &[u8]) -> Result<String, TextFormError> {
    let raw_len = payload
        .len()
        .saturating_add(ENVELOPE_HEADER_LEN)
        .saturating_add(CHECKSUM_LEN);
    let encoded_len = PREFIX_LEN.saturating_add(b64url_encoded_len(raw_len));
    if encoded_len > kind.max_bytes() {
        return Err(TextFormError::TooLarge {
            kind,
            actual_bytes: encoded_len,
            limit_bytes: kind.max_bytes(),
        });
    }

    let mut raw = Vec::with_capacity(raw_len);
    raw.push(kind.format_version());
    raw.push(kind.kind_byte());
    raw.extend_from_slice(payload);
    let checksum = compute_text_form_checksum(&raw);
    raw.extend_from_slice(&checksum);

    let mut out = String::with_capacity(encoded_len);
    out.push_str(kind.prefix());
    out.push_str(&encode_base64url_nopad(&raw));
    Ok(out)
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

/// Opaque text form for a deferred caller-transaction call (`DeferredCall`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DeferredCallText(pub Vec<u8>);

impl DeferredCallText {
    pub fn to_text(&self) -> Result<String, TextFormError> {
        encode_text_form(TextFormKind::DeferredCall, &self.0)
    }

    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        Ok(Self(decode_text_form(TextFormKind::DeferredCall, text)?))
    }
}

/// Opaque `OutcomeUnknown` token carrying a lost single task send for `app.repeat`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutcomeUnknownTaskSend {
    pub send: PreparedTaskSend,
}

impl OutcomeUnknownTaskSend {
    pub fn to_text(&self) -> Result<String, TextFormError> {
        let mut buf = Vec::with_capacity(self.send.encoded_input.len() + 128);
        buf.push(OUTCOME_SUBTAG_TASK_SEND);
        write_prepared_task_send(&mut buf, &self.send)?;
        encode_text_form(TextFormKind::OutcomeUnknown, &buf)
    }

    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let bytes = decode_text_form(TextFormKind::OutcomeUnknown, text)?;
        let mut reader = BinaryReader::new(&bytes, TextFormKind::OutcomeUnknown);
        let subtag = reader.read_u8()?;
        if subtag != OUTCOME_SUBTAG_TASK_SEND {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::OutcomeUnknown,
                reason: "unexpected OutcomeUnknown operation tag",
            });
        }
        let send = read_prepared_task_send(&mut reader)?;
        reader.finish()?;
        Ok(Self { send })
    }
}

/// Opaque `OutcomeUnknown` token carrying a lost task send batch for `app.repeat`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutcomeUnknownTaskSendBatch {
    pub batch: PreparedTaskSendBatch,
}

impl OutcomeUnknownTaskSendBatch {
    pub fn to_text(&self) -> Result<String, TextFormError> {
        let mut buf =
            Vec::with_capacity(self.batch.total_stored_bytes + self.batch.items.len() * 128);
        buf.push(OUTCOME_SUBTAG_TASK_SEND_BATCH);
        let count =
            u32::try_from(self.batch.items.len()).map_err(|_| TextFormError::Malformed {
                expected: TextFormKind::OutcomeUnknown,
                reason: "batch count overflow",
            })?;
        buf.extend_from_slice(&count.to_be_bytes());
        for item in &self.batch.items {
            write_prepared_task_send(&mut buf, item)?;
        }
        encode_text_form(TextFormKind::OutcomeUnknown, &buf)
    }

    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let bytes = decode_text_form(TextFormKind::OutcomeUnknown, text)?;
        let mut reader = BinaryReader::new(&bytes, TextFormKind::OutcomeUnknown);
        let subtag = reader.read_u8()?;
        if subtag != OUTCOME_SUBTAG_TASK_SEND_BATCH {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::OutcomeUnknown,
                reason: "unexpected OutcomeUnknown operation tag",
            });
        }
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
            let item = read_prepared_task_send(&mut reader)?;
            total_stored_bytes = total_stored_bytes.saturating_add(item.stored_bytes());
            items.push(item);
        }
        reader.finish()?;
        Ok(Self {
            batch: PreparedTaskSendBatch {
                items,
                total_stored_bytes,
            },
        })
    }
}

/// Opaque `OutcomeUnknown` token carrying a lost single root workflow start for `app.repeat`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutcomeUnknownWorkflowStart {
    pub start: PreparedWorkflowStart,
    /// The form of the workflow that the start names.
    pub form: WorkflowForm,
}

impl OutcomeUnknownWorkflowStart {
    pub fn to_text(&self) -> Result<String, TextFormError> {
        let mut buf = Vec::with_capacity(self.start.encoded_input.len() + 128);
        buf.push(OUTCOME_SUBTAG_WORKFLOW_START);
        write_workflow_form(&mut buf, self.form);
        write_prepared_workflow_start(&mut buf, &self.start)?;
        encode_text_form(TextFormKind::OutcomeUnknown, &buf)
    }

    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let bytes = decode_text_form(TextFormKind::OutcomeUnknown, text)?;
        let mut reader = BinaryReader::new(&bytes, TextFormKind::OutcomeUnknown);
        let subtag = reader.read_u8()?;
        if subtag != OUTCOME_SUBTAG_WORKFLOW_START {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::OutcomeUnknown,
                reason: "unexpected OutcomeUnknown operation tag",
            });
        }
        let form = read_workflow_form(&mut reader)?;
        let start = read_prepared_workflow_start(&mut reader)?;
        reader.finish()?;
        Ok(Self { start, form })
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
        let mut buf =
            Vec::with_capacity(self.batch.total_stored_bytes + self.batch.items.len() * 128);
        buf.push(OUTCOME_SUBTAG_WORKFLOW_START_BATCH);
        write_workflow_form(&mut buf, self.form);
        let count =
            u32::try_from(self.batch.items.len()).map_err(|_| TextFormError::Malformed {
                expected: TextFormKind::OutcomeUnknown,
                reason: "batch count overflow",
            })?;
        buf.extend_from_slice(&count.to_be_bytes());
        for item in &self.batch.items {
            write_prepared_workflow_start(&mut buf, item)?;
        }
        encode_text_form(TextFormKind::OutcomeUnknown, &buf)
    }

    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let bytes = decode_text_form(TextFormKind::OutcomeUnknown, text)?;
        let mut reader = BinaryReader::new(&bytes, TextFormKind::OutcomeUnknown);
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
    match &item.declared_run_limit {
        None => buf.push(0),
        Some(limit) => {
            buf.push(1);
            write_len_prefixed(buf, limit.limit_name.as_bytes())?;
            buf.extend_from_slice(&limit.scope.as_i16().to_be_bytes());
            buf.extend_from_slice(limit.limit_key_digest.as_bytes());
            match &limit.key_field {
                None => buf.push(0),
                Some(field) => {
                    buf.push(1);
                    write_len_prefixed(buf, field.as_bytes())?;
                }
            }
        }
    }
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
    let declared_run_limit = match reader.read_u8()? {
        0 => None,
        1 => {
            let limit_name = reader.read_string()?;
            let scope_code = reader.read_i16()?;
            let scope = match scope_code {
                1 => RunLimitScope::WholeLimit,
                2 => RunLimitScope::InputField,
                3 => RunLimitScope::CreatingRun,
                _ => {
                    return Err(TextFormError::Malformed {
                        expected: TextFormKind::OutcomeUnknown,
                        reason: "invalid run limit scope code",
                    });
                }
            };
            let limit_key_digest = reader.read_uuid()?;
            let key_field = match reader.read_u8()? {
                0 => None,
                1 => Some(reader.read_string()?),
                _ => {
                    return Err(TextFormError::Malformed {
                        expected: TextFormKind::OutcomeUnknown,
                        reason: "invalid run limit key field tag",
                    });
                }
            };
            Some(DeclaredRunLimit {
                limit_name,
                scope,
                limit_key_digest,
                key_field,
            })
        }
        _ => {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::OutcomeUnknown,
                reason: "invalid declared_run_limit tag",
            });
        }
    };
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

/// Writes a declared run limit: a presence byte and its fields.
pub(crate) fn write_declared_limit(
    buf: &mut Vec<u8>,
    declared: Option<&DeclaredRunLimit>,
) -> Result<(), TextFormError> {
    match declared {
        None => buf.push(0),
        Some(limit) => {
            buf.push(1);
            write_len_prefixed(buf, limit.limit_name.as_bytes())?;
            buf.extend_from_slice(&limit.scope.as_i16().to_be_bytes());
            buf.extend_from_slice(limit.limit_key_digest.as_bytes());
            match &limit.key_field {
                None => buf.push(0),
                Some(field) => {
                    buf.push(1);
                    write_len_prefixed(buf, field.as_bytes())?;
                }
            }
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
) -> Result<Option<DeclaredRunLimit>, TextFormError> {
    match reader.read_u8()? {
        0 => Ok(None),
        1 => {
            let limit_name = reader.read_string()?;
            let scope = match reader.read_i16()? {
                1 => RunLimitScope::WholeLimit,
                2 => RunLimitScope::InputField,
                3 => RunLimitScope::CreatingRun,
                _ => return Err(malformed("invalid run limit scope code")),
            };
            let limit_key_digest = reader.read_uuid()?;
            let key_field = match reader.read_u8()? {
                0 => None,
                1 => Some(reader.read_string()?),
                _ => return Err(malformed("invalid run limit key field tag")),
            };
            Ok(Some(DeclaredRunLimit {
                limit_name,
                scope,
                limit_key_digest,
                key_field,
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
    "SELECT u.item_index, p.range_id, p.state, p.purged_at \
     FROM unnest($1::integer[], $2::smallint[], $3::uuid[]) \
          AS u(item_index, retention_class_id, task_run_id) \
     LEFT JOIN horsies.horsies_partition_ranges p \
       ON p.retention_class_id = u.retention_class_id \
      AND p.lower_id <= u.task_run_id \
      AND p.upper_id > u.task_run_id",
    &[
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::UuidArray,
    ],
);

static LOOKUP_REPLAYED_KEYS: TypedStatement = TypedStatement::new(
    "repeat_lookup_replayed_keys",
    "SELECT key_digest, subject_id, state, end_kind, \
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
    /// First call definitely did not commit because its partition range is
    /// closed with no purged rows and the record is absent.
    RefusedFirstCallNotCommitted {
        retention_class_id: i16,
        range_id: i32,
    },
    /// Retention started detaching, dropped, or purged the partition range
    /// covering the original ID, so commitment can no longer be proven.
    OutcomeUnknowable {
        retention_class_id: i16,
        range_id: i32,
    },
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
    state: i16,
    end_kind: ReplayedRunEnd,
    expires_at: Option<DateTime<Utc>>,
}

struct ProbedTaskRun {
    request_digest: Option<Uuid>,
    due_at: DateTime<Utc>,
    deadline: Option<DateTime<Utc>>,
    route_id: Option<i32>,
    run_limit_id: Option<i32>,
    queue_state: Option<i16>,
    queue_due_at: Option<DateTime<Utc>>,
    limit_wait_seq: Option<i64>,
    arrives_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Copy)]
enum ClassMeta {
    Period { leaf_days: u16 },
    Forever,
}

/// Repeats a single prepared task send after an `OutcomeUnknown` failure.
pub async fn repeat_task_send(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    item: &PreparedTaskSend,
) -> Result<RepeatOutcome<SendTaskAnswer>, SendTaskError> {
    repeat_task_send_with_lineage(pool, log, drain, item, None).await
}

/// Repeats a single prepared task send with explicit lineage after an
/// `OutcomeUnknown` failure.
pub async fn repeat_task_send_with_lineage(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    item: &PreparedTaskSend,
    lineage: Option<SendTaskLineage>,
) -> Result<RepeatOutcome<SendTaskAnswer>, SendTaskError> {
    let batch = PreparedTaskSendBatch {
        total_stored_bytes: item.stored_bytes(),
        items: vec![item.clone()],
    };
    match repeat_task_send_batch_with_lineage(pool, log, drain, &batch, lineage).await? {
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
        RepeatOutcome::RefusedFirstCallNotCommitted {
            retention_class_id,
            range_id,
        } => Ok(RepeatOutcome::RefusedFirstCallNotCommitted {
            retention_class_id,
            range_id,
        }),
        RepeatOutcome::OutcomeUnknowable {
            retention_class_id,
            range_id,
        } => Ok(RepeatOutcome::OutcomeUnknowable {
            retention_class_id,
            range_id,
        }),
    }
}

/// Repeats a prepared task send batch after an `OutcomeUnknown` failure.
///
/// Protocol:
/// 1. Leaf-named probe against `horsies_task_runs` leaves in autocommit
///    (handling SQLSTATE `42P01` cleanly without aborting any transaction).
/// 2. If found: verifies `request_digest`, waits for synchronous replication,
///    and returns `Repaired { first_call_committed: true, answer }`.
/// 3. If absent: probes `horsies_partition_ranges` for every period item.
///    Checks `Detaching (3)` / `Dropped (4)` / `Pinned (5)` / purged ranges
///    (`OutcomeUnknowable`) BEFORE `Closed (2)` (`RefusedFirstCallNotCommitted`).
/// 4. If all period ranges are `Open (1)` (or Forever): executes
///    [`send_task_batch`] with [`SendMode::Repeat`] (skipping
///    `MAX_CLIENT_CLOCK_SKEW`). If a concurrent late commit causes a duplicate
///    PK race, re-probes once and returns `first_call_committed = true`.
pub async fn repeat_task_send_batch(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    batch: &PreparedTaskSendBatch,
) -> Result<RepeatOutcome<SendTaskBatchAnswer>, SendTaskError> {
    repeat_task_send_batch_with_lineage(pool, log, drain, batch, None).await
}

/// Repeats a prepared task send batch with explicit lineage after an
/// `OutcomeUnknown` failure.
pub async fn repeat_task_send_batch_with_lineage(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    batch: &PreparedTaskSendBatch,
    lineage: Option<SendTaskLineage>,
) -> Result<RepeatOutcome<SendTaskBatchAnswer>, SendTaskError> {
    if batch.items.is_empty() {
        return Err(SendValidationError::BatchEmpty.into());
    }
    if batch.items.len() > BATCH_ITEM_MAXIMUM {
        return Err(SendValidationError::BatchOverMaximum {
            count: batch.items.len(),
            maximum: BATCH_ITEM_MAXIMUM,
        }
        .into());
    }

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &LOAD_REPEAT_RETENTION_CLASSES, deadline).await?;

    let class_meta = load_repeat_classes(&mut conn, log, &batch.items, deadline).await?;

    // 1. Leaf-named lookup (handles 42P01 cleanly in autocommit).
    let found =
        probe_task_runs_by_leaf(&mut conn, log, &batch.items, &class_meta, deadline).await?;
    if !found.is_empty() {
        let answer =
            reconstruct_committed_batch(&mut conn, log, &batch.items, &found, deadline).await?;
        let _ = query_on(
            &mut conn,
            log,
            &REPEAT_COMMIT_WAITS_FOR_REPLICATION.bind().finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        return Ok(RepeatOutcome::Repaired {
            first_call_committed: true,
            answer,
        });
    }

    // 2. Absent from leaves: inspect horsies_partition_ranges for period classes.
    if let Some(terminal_outcome) =
        classify_absent_batch_ranges(&mut conn, log, &batch.items, &class_meta, deadline).await?
    {
        return Ok(terminal_outcome);
    }

    // Release our probe connection before invoking send_task_batch so we do
    // not hold two connections from a tight pool.
    drop(conn);

    // 3. Open range(s): execute send_task_batch_with_lineage with SendMode::Repeat.
    match send_task_batch_with_lineage(pool, log, drain, batch, lineage, SendMode::Repeat).await {
        Ok(answer) => Ok(RepeatOutcome::Repaired {
            first_call_committed: false,
            answer,
        }),
        Err(SendTaskError::TaskRunIdConflict { .. }) => {
            // A late commit of the original call won the race: re-probe once.
            let mut retry_conn =
                checkout_batch(pool, &LOAD_REPEAT_RETENTION_CLASSES, deadline).await?;
            let retry_found =
                probe_task_runs_by_leaf(&mut retry_conn, log, &batch.items, &class_meta, deadline)
                    .await?;
            if retry_found.is_empty() {
                return Err(SendTaskError::TaskRunIdConflict {
                    task_run_id: batch.items[0].task_run_id,
                });
            }
            let answer = reconstruct_committed_batch(
                &mut retry_conn,
                log,
                &batch.items,
                &retry_found,
                deadline,
            )
            .await?;
            let _ = query_on(
                &mut retry_conn,
                log,
                &REPEAT_COMMIT_WAITS_FOR_REPLICATION.bind().finish(),
                deadline,
            )
            .await
            .map_err(BrokerError::from)?;
            Ok(RepeatOutcome::Repaired {
                first_call_committed: true,
                answer,
            })
        }
        Err(SendTaskError::IdRangeNotOpen { .. }) => {
            // Range closed between step 2 and step 3: re-classify precisely.
            let mut retry_conn =
                checkout_batch(pool, &LOAD_REPEAT_RETENTION_CLASSES, deadline).await?;
            if let Some(outcome) = classify_absent_batch_ranges(
                &mut retry_conn,
                log,
                &batch.items,
                &class_meta,
                deadline,
            )
            .await?
            {
                return Ok(outcome);
            }
            Err(SendTaskError::IdRangeNotOpen {
                item_index: 0,
                retention_class_id: batch.items[0].retention_class_id,
                range_id: None,
            })
        }
        Err(other) => Err(other),
    }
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
    let skew_secs = i64::try_from(MAX_CLIENT_CLOCK_SKEW_SECS).unwrap_or(300);
    let rows = query_on(
        &mut conn,
        log,
        &PROBE_OPERATOR_COMMAND_REPEAT
            .bind()
            .value(&command_id)
            .value(&skew_secs)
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
            deleted_below: deleted_below.unwrap_or(DateTime::<Utc>::MAX_UTC),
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
                class_partition_name("horsies_task_runs", item.retention_class_id)
                    .map_err(|e| BrokerError::HistoryReadContract(e.to_string()))?
            }
            ClassMeta::Period { leaf_days } => {
                let id_time = uuid7_birth_at(item.task_run_id).ok_or(
                    SendValidationError::InvalidTaskRunId {
                        id: item.task_run_id,
                    },
                )?;
                let (lower_date, _) = aligned_range_for_date(id_time.date_naive(), leaf_days);
                period_leaf_name("horsies_task_runs", item.retention_class_id, lower_date)
                    .map_err(|e| BrokerError::HistoryReadContract(e.to_string()))?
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
                 t.due_at, \
                 t.deadline, \
                 t.route_id, \
                 t.run_limit_id, \
                 q.state AS queue_state, \
                 q.due_at AS queue_due_at, \
                 q.limit_wait_seq, \
                 q.arrives_at \
             FROM horsies.{leaf_name} t \
             LEFT JOIN horsies.horsies_attempt_queue q ON q.task_run_id = t.id \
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
            let due_at: DateTime<Utc> = row.try_get("due_at").map_err(|cause| {
                BrokerError::RowDecode(RowDecodeError::Column {
                    statement: "repeat_probe_task_run_leaf",
                    column: "due_at",
                    cause,
                })
            })?;
            let item_deadline: Option<DateTime<Utc>> =
                row.try_get("deadline").map_err(|cause| {
                    BrokerError::RowDecode(RowDecodeError::Column {
                        statement: "repeat_probe_task_run_leaf",
                        column: "deadline",
                        cause,
                    })
                })?;
            let route_id: Option<i32> = row.try_get("route_id").map_err(|cause| {
                BrokerError::RowDecode(RowDecodeError::Column {
                    statement: "repeat_probe_task_run_leaf",
                    column: "route_id",
                    cause,
                })
            })?;
            let run_limit_id: Option<i32> = row.try_get("run_limit_id").map_err(|cause| {
                BrokerError::RowDecode(RowDecodeError::Column {
                    statement: "repeat_probe_task_run_leaf",
                    column: "run_limit_id",
                    cause,
                })
            })?;
            let queue_state: Option<i16> = row.try_get("queue_state").map_err(|cause| {
                BrokerError::RowDecode(RowDecodeError::Column {
                    statement: "repeat_probe_task_run_leaf",
                    column: "queue_state",
                    cause,
                })
            })?;
            let queue_due_at: Option<DateTime<Utc>> =
                row.try_get("queue_due_at").map_err(|cause| {
                    BrokerError::RowDecode(RowDecodeError::Column {
                        statement: "repeat_probe_task_run_leaf",
                        column: "queue_due_at",
                        cause,
                    })
                })?;
            let limit_wait_seq: Option<i64> = row.try_get("limit_wait_seq").map_err(|cause| {
                BrokerError::RowDecode(RowDecodeError::Column {
                    statement: "repeat_probe_task_run_leaf",
                    column: "limit_wait_seq",
                    cause,
                })
            })?;
            let arrives_at: Option<DateTime<Utc>> = row.try_get("arrives_at").map_err(|cause| {
                BrokerError::RowDecode(RowDecodeError::Column {
                    statement: "repeat_probe_task_run_leaf",
                    column: "arrives_at",
                    cause,
                })
            })?;

            found.insert(
                id,
                ProbedTaskRun {
                    request_digest,
                    due_at,
                    deadline: item_deadline,
                    route_id,
                    run_limit_id,
                    queue_state,
                    queue_due_at,
                    limit_wait_seq,
                    arrives_at,
                },
            );
        }
    }

    Ok(found)
}

async fn reconstruct_committed_batch(
    conn: &mut PooledConnection,
    log: StatementLog,
    items: &[PreparedTaskSend],
    found: &HashMap<Uuid, ProbedTaskRun>,
    deadline: WorkDeadline,
) -> Result<SendTaskBatchAnswer, SendTaskError> {
    // Verify request_digest on every found task run row first.
    let mut missing_key_digests: Vec<Uuid> = Vec::new();
    for item in items {
        if let Some(row) = found.get(&item.task_run_id) {
            if row.request_digest != Some(item.request_digest) {
                return Err(SendTaskError::TaskRunIdConflict {
                    task_run_id: item.task_run_id,
                });
            }
        } else if let Some(once) = &item.once {
            missing_key_digests.push(once.key_digest);
        } else {
            return Err(BrokerError::HistoryReadContract(format!(
                "committed batch is missing unkeyed task run {}",
                item.task_run_id
            ))
            .into());
        }
    }

    let mut replayed_keys: HashMap<Uuid, ReplayedKeyRow> = HashMap::new();
    if !missing_key_digests.is_empty() {
        let key_rows = query_on(
            conn,
            log,
            &LOOKUP_REPLAYED_KEYS
                .bind()
                .value(&missing_key_digests)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        for row in &key_rows {
            let kd: Uuid =
                column(row, &LOOKUP_REPLAYED_KEYS, "key_digest").map_err(BrokerError::from)?;
            let sid: Uuid =
                column(row, &LOOKUP_REPLAYED_KEYS, "subject_id").map_err(BrokerError::from)?;
            let st: i16 = column(row, &LOOKUP_REPLAYED_KEYS, "state").map_err(BrokerError::from)?;
            let ek: Option<i16> =
                column(row, &LOOKUP_REPLAYED_KEYS, "end_kind").map_err(BrokerError::from)?;
            let exp: Option<DateTime<Utc>> =
                column(row, &LOOKUP_REPLAYED_KEYS, "expires_at").map_err(BrokerError::from)?;
            replayed_keys.insert(
                kd,
                ReplayedKeyRow {
                    subject_id: sid,
                    state: st,
                    end_kind: ReplayedRunEnd::decode_row(LOOKUP_REPLAYED_KEYS.name(), ek)?,
                    expires_at: exp,
                },
            );
        }
    }

    let mut outcomes = Vec::with_capacity(items.len());
    for item in items {
        if let Some(row) = found.get(&item.task_run_id) {
            let effective_due = row.queue_due_at.unwrap_or(row.due_at);
            let limit = match row.run_limit_id {
                None => SendLimitDisposition::Unlimited,
                Some(run_limit_id) => match row.queue_state {
                    Some(6) => SendLimitDisposition::WaitingForPlace {
                        run_limit_id,
                        wait_seq: row.limit_wait_seq.unwrap_or(0),
                    },
                    Some(7) => SendLimitDisposition::ArrivesWhenDue {
                        run_limit_id,
                        arrives_at: row.arrives_at.unwrap_or(row.due_at),
                    },
                    _ => SendLimitDisposition::HoldsPlace {
                        run_limit_id,
                        may_run_from: effective_due,
                    },
                },
            };
            outcomes.push(SendItemOutcome::Sent {
                task_run_id: item.task_run_id,
                due_at: effective_due,
                deadline: row.deadline,
                route_id: row.route_id.unwrap_or(0),
                limit,
            });
        } else if let Some(once) = &item.once {
            let Some(rk) = replayed_keys.get(&once.key_digest) else {
                return Err(BrokerError::HistoryReadContract(format!(
                    "replayed keyed item {} has no key row",
                    once.key_digest
                ))
                .into());
            };
            outcomes.push(SendItemOutcome::Replayed {
                task_run_id: rk.subject_id,
                end_kind: if rk.state == 2 {
                    rk.end_kind
                } else {
                    ReplayedRunEnd::NotEnded
                },
                kept_until: if rk.state == 2 { rk.expires_at } else { None },
            });
        }
    }

    Ok(SendTaskBatchAnswer { items: outcomes })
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
    for (idx, item) in items.iter().enumerate() {
        if matches!(
            class_meta.get(&item.retention_class_id),
            Some(ClassMeta::Period { .. })
        ) {
            period_indexes.push(i32::try_from(idx).unwrap_or(0));
            period_classes.push(item.retention_class_id);
            period_ids.push(item.task_run_id);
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
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;

    let mut first_closed: Option<(i16, i32)> = None;
    let mut first_missing: Option<(usize, i16)> = None;

    // Pass 1: check Detaching (3), Dropped (4), Pinned (5), or purged Closed (2)
    // FIRST so retention loss ALWAYS takes precedence over RefusedFirstCallNotCommitted.
    for row in &rows {
        let item_idx_i32: i32 = column(row, &PROBE_PARTITION_RANGES_FOR_REPEAT, "item_index")
            .map_err(BrokerError::from)?;
        let item_idx = usize::try_from(item_idx_i32).unwrap_or(0);
        let retention_class_id = items[item_idx].retention_class_id;
        let range_id: Option<i32> = column(row, &PROBE_PARTITION_RANGES_FOR_REPEAT, "range_id")
            .map_err(BrokerError::from)?;
        let state: Option<i16> =
            column(row, &PROBE_PARTITION_RANGES_FOR_REPEAT, "state").map_err(BrokerError::from)?;
        let purged_at: Option<DateTime<Utc>> =
            column(row, &PROBE_PARTITION_RANGES_FOR_REPEAT, "purged_at")
                .map_err(BrokerError::from)?;

        match (range_id, state) {
            (Some(rid), Some(3..=5)) => {
                return Ok(Some(RepeatOutcome::OutcomeUnknowable {
                    retention_class_id,
                    range_id: rid,
                }));
            }
            (Some(rid), Some(2)) if purged_at.is_some() => {
                return Ok(Some(RepeatOutcome::OutcomeUnknowable {
                    retention_class_id,
                    range_id: rid,
                }));
            }
            (Some(rid), Some(2)) => {
                if first_closed.is_none() {
                    first_closed = Some((retention_class_id, rid));
                }
            }
            (Some(_), Some(1)) => {}
            (None, _) => {
                if first_missing.is_none() {
                    first_missing = Some((item_idx, retention_class_id));
                }
            }
            (rid, other) => {
                return Err(BrokerError::RowDecode(RowDecodeError::Shape {
                    statement: PROBE_PARTITION_RANGES_FOR_REPEAT.name(),
                    reason: format!("unexpected range_id={rid:?} state={other:?}"),
                })
                .into());
            }
        }
    }

    if let Some((retention_class_id, range_id)) = first_closed {
        return Ok(Some(RepeatOutcome::RefusedFirstCallNotCommitted {
            retention_class_id,
            range_id,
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
    due_at: DateTime<Utc>,
    deadline: Option<DateTime<Utc>>,
    route_id: i32,
    run_limit_id: Option<i32>,
    queue_state: Option<i16>,
    queue_due_at: Option<DateTime<Utc>>,
    limit_wait_seq: Option<i64>,
    arrives_at: Option<DateTime<Utc>>,
}

/// Repeats a single prepared root workflow start after an `OutcomeUnknown` failure.
pub async fn repeat_workflow_start(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    item: &PreparedWorkflowStart,
) -> Result<RepeatOutcome<StartWorkflowAnswer>, StartWorkflowError> {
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
) -> Result<RepeatOutcome<StartWorkflowAnswer>, StartWorkflowError> {
    let batch = PreparedWorkflowStartBatch {
        total_stored_bytes: item.stored_bytes(),
        items: vec![item.clone()],
    };
    match repeat_workflow_start_batch_with_lineage(pool, log, drain, &batch, lineage).await? {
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
        RepeatOutcome::RefusedFirstCallNotCommitted {
            retention_class_id,
            range_id,
        } => Ok(RepeatOutcome::RefusedFirstCallNotCommitted {
            retention_class_id,
            range_id,
        }),
        RepeatOutcome::OutcomeUnknowable {
            retention_class_id,
            range_id,
        } => Ok(RepeatOutcome::OutcomeUnknowable {
            retention_class_id,
            range_id,
        }),
    }
}

/// Repeats a prepared root workflow start batch after an `OutcomeUnknown` failure.
///
/// Protocol mirrors [`repeat_task_send_batch`]:
/// 1. Leaf-named probe against `horsies_workflow_runs` leaves in autocommit
///    (handling SQLSTATE `42P01` cleanly without aborting any transaction).
/// 2. If found: verifies `request_digest`, waits for synchronous replication,
///    and returns `Repaired { first_call_committed: true, answer }`.
/// 3. If absent: inspects `horsies_partition_ranges` for period classes
///    (`Detaching/Dropped/Pinned/purged` -> `OutcomeUnknowable` before
///    `Closed` -> `RefusedFirstCallNotCommitted`).
/// 4. If all period ranges are `Open` (or Forever): runs
///    [`start_workflow_batch`] with [`StartMode::Repeat`]. On a concurrent late
///    commit PK conflict, re-probes once and returns `first_call_committed = true`.
pub async fn repeat_workflow_start_batch(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    batch: &PreparedWorkflowStartBatch,
) -> Result<RepeatOutcome<StartWorkflowBatchAnswer>, StartWorkflowError> {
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
) -> Result<RepeatOutcome<StartWorkflowBatchAnswer>, StartWorkflowError> {
    if batch.items.is_empty() {
        return Err(WorkflowStartValidationError::BatchEmpty.into());
    }
    if batch.items.len() > BATCH_ITEM_MAXIMUM {
        return Err(WorkflowStartValidationError::BatchOverMaximum {
            count: batch.items.len(),
            maximum: BATCH_ITEM_MAXIMUM,
        }
        .into());
    }

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &LOAD_REPEAT_RETENTION_CLASSES, deadline).await?;

    let class_meta = load_repeat_workflow_classes(&mut conn, log, &batch.items, deadline).await?;

    let found =
        probe_workflow_runs_by_leaf(&mut conn, log, &batch.items, &class_meta, deadline).await?;
    if !found.is_empty() {
        let answer =
            reconstruct_committed_workflow_batch(&mut conn, log, &batch.items, &found, deadline)
                .await?;
        let _ = query_on(
            &mut conn,
            log,
            &REPEAT_COMMIT_WAITS_FOR_REPLICATION.bind().finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        return Ok(RepeatOutcome::Repaired {
            first_call_committed: true,
            answer,
        });
    }

    if let Some(terminal_outcome) =
        classify_absent_workflow_batch_ranges(&mut conn, log, &batch.items, &class_meta, deadline)
            .await?
    {
        return Ok(terminal_outcome);
    }

    drop(conn);

    match start_workflow_batch_with_lineage(pool, log, drain, batch, lineage, StartMode::Repeat)
        .await
    {
        Ok(answer) => Ok(RepeatOutcome::Repaired {
            first_call_committed: false,
            answer,
        }),
        Err(StartWorkflowError::WorkflowRunIdConflict { .. }) => {
            let mut retry_conn =
                checkout_batch(pool, &LOAD_REPEAT_RETENTION_CLASSES, deadline).await?;
            let retry_found = probe_workflow_runs_by_leaf(
                &mut retry_conn,
                log,
                &batch.items,
                &class_meta,
                deadline,
            )
            .await?;
            if retry_found.is_empty() {
                return Err(StartWorkflowError::WorkflowRunIdConflict {
                    workflow_run_id: batch.items[0].workflow_run_id,
                });
            }
            let answer = reconstruct_committed_workflow_batch(
                &mut retry_conn,
                log,
                &batch.items,
                &retry_found,
                deadline,
            )
            .await?;
            let _ = query_on(
                &mut retry_conn,
                log,
                &REPEAT_COMMIT_WAITS_FOR_REPLICATION.bind().finish(),
                deadline,
            )
            .await
            .map_err(BrokerError::from)?;
            Ok(RepeatOutcome::Repaired {
                first_call_committed: true,
                answer,
            })
        }
        Err(StartWorkflowError::IdRangeNotOpen { .. }) => {
            let mut retry_conn =
                checkout_batch(pool, &LOAD_REPEAT_RETENTION_CLASSES, deadline).await?;
            if let Some(outcome) = classify_absent_workflow_batch_ranges(
                &mut retry_conn,
                log,
                &batch.items,
                &class_meta,
                deadline,
            )
            .await?
            {
                return Ok(outcome);
            }
            Err(StartWorkflowError::IdRangeNotOpen {
                item_index: 0,
                retention_class_id: batch.items[0].retention_class_id,
                range_id: None,
            })
        }
        Err(other) => Err(other),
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
                class_partition_name("horsies_workflow_runs", item.retention_class_id)
                    .map_err(|e| BrokerError::HistoryReadContract(e.to_string()))?
            }
            ClassMeta::Period { leaf_days } => {
                let id_time = uuid7_birth_at(item.workflow_run_id).ok_or(
                    WorkflowStartValidationError::InvalidWorkflowRunId {
                        id: item.workflow_run_id,
                    },
                )?;
                let (lower_date, _) = aligned_range_for_date(id_time.date_naive(), leaf_days);
                period_leaf_name("horsies_workflow_runs", item.retention_class_id, lower_date)
                    .map_err(|e| BrokerError::HistoryReadContract(e.to_string()))?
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
                 w.due_at, \
                 w.deadline, \
                 coalesce(q.route_id, cr.route_id, 0) AS route_id, \
                 w.run_limit_id, \
                 q.state AS queue_state, \
                 q.due_at AS queue_due_at, \
                 q.limit_wait_seq, \
                 q.arrives_at \
             FROM horsies.{leaf_name} w \
             JOIN horsies.horsies_workflow_versions wv ON wv.workflow_version_id = w.workflow_version_id \
             LEFT JOIN horsies.horsies_wake_up_queue q ON q.workflow_run_id = w.id \
             LEFT JOIN horsies.horsies_claim_routes cr \
               ON cr.kind = 2 \
              AND cr.workflow_version_id = w.workflow_version_id \
              AND cr.execution_mode = wv.execution_mode \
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
            let due_at: DateTime<Utc> = row.try_get("due_at").map_err(|cause| {
                BrokerError::RowDecode(RowDecodeError::Column {
                    statement: "repeat_probe_workflow_run_leaf",
                    column: "due_at",
                    cause,
                })
            })?;
            let item_deadline: Option<DateTime<Utc>> =
                row.try_get("deadline").map_err(|cause| {
                    BrokerError::RowDecode(RowDecodeError::Column {
                        statement: "repeat_probe_workflow_run_leaf",
                        column: "deadline",
                        cause,
                    })
                })?;
            let route_id: i32 = row.try_get("route_id").map_err(|cause| {
                BrokerError::RowDecode(RowDecodeError::Column {
                    statement: "repeat_probe_workflow_run_leaf",
                    column: "route_id",
                    cause,
                })
            })?;
            let run_limit_id: Option<i32> = row.try_get("run_limit_id").map_err(|cause| {
                BrokerError::RowDecode(RowDecodeError::Column {
                    statement: "repeat_probe_workflow_run_leaf",
                    column: "run_limit_id",
                    cause,
                })
            })?;
            let queue_state: Option<i16> = row.try_get("queue_state").map_err(|cause| {
                BrokerError::RowDecode(RowDecodeError::Column {
                    statement: "repeat_probe_workflow_run_leaf",
                    column: "queue_state",
                    cause,
                })
            })?;
            let queue_due_at: Option<DateTime<Utc>> =
                row.try_get("queue_due_at").map_err(|cause| {
                    BrokerError::RowDecode(RowDecodeError::Column {
                        statement: "repeat_probe_workflow_run_leaf",
                        column: "queue_due_at",
                        cause,
                    })
                })?;
            let limit_wait_seq: Option<i64> = row.try_get("limit_wait_seq").map_err(|cause| {
                BrokerError::RowDecode(RowDecodeError::Column {
                    statement: "repeat_probe_workflow_run_leaf",
                    column: "limit_wait_seq",
                    cause,
                })
            })?;
            let arrives_at: Option<DateTime<Utc>> = row.try_get("arrives_at").map_err(|cause| {
                BrokerError::RowDecode(RowDecodeError::Column {
                    statement: "repeat_probe_workflow_run_leaf",
                    column: "arrives_at",
                    cause,
                })
            })?;

            found.insert(
                id,
                ProbedWorkflowRun {
                    request_digest,
                    workflow_version_id,
                    version,
                    form,
                    due_at,
                    deadline: item_deadline,
                    route_id,
                    run_limit_id,
                    queue_state,
                    queue_due_at,
                    limit_wait_seq,
                    arrives_at,
                },
            );
        }
    }

    Ok(found)
}

async fn reconstruct_committed_workflow_batch(
    conn: &mut PooledConnection,
    log: StatementLog,
    items: &[PreparedWorkflowStart],
    found: &HashMap<Uuid, ProbedWorkflowRun>,
    deadline: WorkDeadline,
) -> Result<StartWorkflowBatchAnswer, StartWorkflowError> {
    let mut missing_key_digests: Vec<Uuid> = Vec::new();
    for item in items {
        if let Some(row) = found.get(&item.workflow_run_id) {
            if row.request_digest != item.request_digest {
                return Err(StartWorkflowError::WorkflowRunIdConflict {
                    workflow_run_id: item.workflow_run_id,
                });
            }
        } else if let Some(once) = &item.once {
            missing_key_digests.push(once.key_digest);
        } else {
            return Err(BrokerError::HistoryReadContract(format!(
                "committed workflow batch is missing unkeyed workflow run {}",
                item.workflow_run_id
            ))
            .into());
        }
    }

    let mut replayed_keys: HashMap<Uuid, ReplayedKeyRow> = HashMap::new();
    if !missing_key_digests.is_empty() {
        let key_rows = query_on(
            conn,
            log,
            &LOOKUP_REPLAYED_KEYS
                .bind()
                .value(&missing_key_digests)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        for row in &key_rows {
            let kd: Uuid =
                column(row, &LOOKUP_REPLAYED_KEYS, "key_digest").map_err(BrokerError::from)?;
            let sid: Uuid =
                column(row, &LOOKUP_REPLAYED_KEYS, "subject_id").map_err(BrokerError::from)?;
            let st: i16 = column(row, &LOOKUP_REPLAYED_KEYS, "state").map_err(BrokerError::from)?;
            let ek: Option<i16> =
                column(row, &LOOKUP_REPLAYED_KEYS, "end_kind").map_err(BrokerError::from)?;
            let exp: Option<DateTime<Utc>> =
                column(row, &LOOKUP_REPLAYED_KEYS, "expires_at").map_err(BrokerError::from)?;
            replayed_keys.insert(
                kd,
                ReplayedKeyRow {
                    subject_id: sid,
                    state: st,
                    end_kind: ReplayedRunEnd::decode_row(LOOKUP_REPLAYED_KEYS.name(), ek)?,
                    expires_at: exp,
                },
            );
        }
    }

    let mut outcomes = Vec::with_capacity(items.len());
    for item in items {
        if let Some(row) = found.get(&item.workflow_run_id) {
            let effective_due = row.queue_due_at.unwrap_or(row.due_at);
            let limit = match row.run_limit_id {
                None => StartLimitDisposition::Unlimited,
                Some(run_limit_id) => match row.queue_state {
                    Some(6) => StartLimitDisposition::WaitingForPlace {
                        run_limit_id,
                        wait_seq: row.limit_wait_seq.unwrap_or(0),
                    },
                    Some(7) => StartLimitDisposition::ArrivesWhenDue {
                        run_limit_id,
                        arrives_at: row.arrives_at.unwrap_or(row.due_at),
                    },
                    _ => StartLimitDisposition::HoldsPlace {
                        run_limit_id,
                        may_run_from: effective_due,
                    },
                },
            };
            outcomes.push(StartWorkflowItemOutcome::Started {
                workflow_run_id: item.workflow_run_id,
                workflow_version_id: row.workflow_version_id,
                version: row.version,
                form: row.form,
                due_at: effective_due,
                deadline: row.deadline,
                route_id: row.route_id,
                limit,
            });
        } else if let Some(once) = &item.once {
            let Some(rk) = replayed_keys.get(&once.key_digest) else {
                return Err(BrokerError::HistoryReadContract(format!(
                    "replayed keyed workflow item {} has no key row",
                    once.key_digest
                ))
                .into());
            };
            outcomes.push(StartWorkflowItemOutcome::Replayed {
                workflow_run_id: rk.subject_id,
                end_kind: if rk.state == 2 {
                    rk.end_kind
                } else {
                    ReplayedRunEnd::NotEnded
                },
                kept_until: if rk.state == 2 { rk.expires_at } else { None },
            });
        }
    }

    Ok(StartWorkflowBatchAnswer { items: outcomes })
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
    for (idx, item) in items.iter().enumerate() {
        if matches!(
            class_meta.get(&item.retention_class_id),
            Some(ClassMeta::Period { .. })
        ) {
            period_indexes.push(i32::try_from(idx).unwrap_or(0));
            period_classes.push(item.retention_class_id);
            period_ids.push(item.workflow_run_id);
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
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;

    let mut first_closed: Option<(i16, i32)> = None;
    let mut first_missing: Option<(usize, i16)> = None;

    for row in &rows {
        let item_idx_i32: i32 = column(row, &PROBE_PARTITION_RANGES_FOR_REPEAT, "item_index")
            .map_err(BrokerError::from)?;
        let item_idx = usize::try_from(item_idx_i32).unwrap_or(0);
        let retention_class_id = items[item_idx].retention_class_id;
        let range_id: Option<i32> = column(row, &PROBE_PARTITION_RANGES_FOR_REPEAT, "range_id")
            .map_err(BrokerError::from)?;
        let state: Option<i16> =
            column(row, &PROBE_PARTITION_RANGES_FOR_REPEAT, "state").map_err(BrokerError::from)?;
        let purged_at: Option<DateTime<Utc>> =
            column(row, &PROBE_PARTITION_RANGES_FOR_REPEAT, "purged_at")
                .map_err(BrokerError::from)?;

        match (range_id, state) {
            (Some(rid), Some(3..=5)) => {
                return Ok(Some(RepeatOutcome::OutcomeUnknowable {
                    retention_class_id,
                    range_id: rid,
                }));
            }
            (Some(rid), Some(2)) if purged_at.is_some() => {
                return Ok(Some(RepeatOutcome::OutcomeUnknowable {
                    retention_class_id,
                    range_id: rid,
                }));
            }
            (Some(rid), Some(2)) => {
                if first_closed.is_none() {
                    first_closed = Some((retention_class_id, rid));
                }
            }
            (Some(_), Some(1)) => {}
            (None, _) => {
                if first_missing.is_none() {
                    first_missing = Some((item_idx, retention_class_id));
                }
            }
            (rid, other) => {
                return Err(BrokerError::RowDecode(RowDecodeError::Shape {
                    statement: PROBE_PARTITION_RANGES_FOR_REPEAT.name(),
                    reason: format!("unexpected range_id={rid:?} state={other:?}"),
                })
                .into());
            }
        }
    }

    if let Some((retention_class_id, range_id)) = first_closed {
        return Ok(Some(RepeatOutcome::RefusedFirstCallNotCommitted {
            retention_class_id,
            range_id,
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::broker::enqueue_task::send_task;
    use crate::broker::partition_maintenance::{close_eligible_ranges, drop_expired_ranges};
    use crate::broker::run_limits::{set_max_open, SetMaxOpenOutcome, SetMaxOpenRequest};
    use crate::core::history::commands::{CloseOptions, DropOptions};
    use crate::core::history::enqueue::{
        prepare_task_send, prepare_task_send_batch, PrepareSendConfig, TaskSendBatch, TaskSendItem,
    };
    use crate::core::history::identity::uuid7::{mint_task_id, mint_task_id_at};
    use crate::core::task::SendOnce;
    use crate::test_support::sql;
    use crate::test_support::task_send_fixture::TaskSendFixture;

    #[test]
    fn all_nine_opaque_text_forms_round_trip_and_enforce_pre_decode_caps_and_errors() {
        assert_eq!(TextFormKind::ALL.len(), 9);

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

        // 4. WorkerId
        let wk = WorkerIdText(12345);
        let wk_text = wk.to_text().unwrap();
        assert!(wk_text.starts_with("wk_"));
        assert_eq!(WorkerIdText::parse(&wk_text).unwrap(), wk);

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

        // 8. DeferredCall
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
        rich.declared_run_limit = Some(DeclaredRunLimit::whole("wait_whole"));
        rich.trace = Some(TaskSendTrace {
            trace_id: Uuid::new_v4(),
            trace_carrier: r#"{"traceparent":"00-1111-2222-01"}"#.to_owned(),
        });

        let prep = prepare_task_send(&rich, &PrepareSendConfig::default()).unwrap();
        let ou_single = OutcomeUnknownTaskSend { send: prep.clone() };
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
        let ou_batch = OutcomeUnknownTaskSendBatch { batch };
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
            TextFormKind::DeferredCall,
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
        }
        .to_text()
        .unwrap();
        let parsed_a = OutcomeUnknownTaskSend::parse(&token_a).unwrap();
        let rep_a = repeat_task_send(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &parsed_a.send,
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
        }
        .to_text()
        .unwrap();
        let parsed_b = OutcomeUnknownTaskSend::parse(&token_b).unwrap();
        let rep_b1 = repeat_task_send(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &parsed_b.send,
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
        }
        .to_text()
        .unwrap();
        let parsed_batch = OutcomeUnknownTaskSendBatch::parse(&token_batch).unwrap();
        let rep_batch_1 = repeat_task_send_batch(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &parsed_batch.batch,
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
        )
        .await
        .expect("repeat uncommitted item in closed range");
        let closed_range_id = match rep_closed {
            RepeatOutcome::RefusedFirstCallNotCommitted {
                retention_class_id,
                range_id,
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
        )
        .await
        .expect("repeat in detaching range");
        assert_eq!(
            rep_detaching,
            RepeatOutcome::OutcomeUnknowable {
                retention_class_id: fx.period_14d_class,
                range_id: closed_range_id,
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
        )
        .await
        .expect("repeat after leaf drop handles 42P01 cleanly");
        assert_eq!(
            rep_dropped,
            RepeatOutcome::OutcomeUnknowable {
                retention_class_id: fx.period_14d_class,
                range_id: closed_range_id,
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
}
