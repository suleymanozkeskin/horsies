//! The checked envelope of every opaque text form: a prefix, then the version, the
//! kind, the payload and a checksum in base64url.
//!
//! Opaque text form wire layout:
//! `<3-byte kind prefix><base64url_nopad(version_u8 || kind_u8 || payload || checksum4)>`
//! where `checksum4` is the first 4 bytes of
//! `SHA-256("perennial.text_form.v1\0" || version_u8 || kind_u8 || payload)`.
//!
//! Every parser checks the UTF-8 byte cap for its [`TextFormKind`] BEFORE
//! base64url decoding or allocating decode buffers.

use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::base64url::{
    append_base64url_nopad_parts, b64url_encoded_len, decode_base64url_nopad, B64URL_ALPHABET,
};
use crate::catalog::InvalidCallCode;
use crate::core::defaults::{
    TEXT_FORM_MAX_CHANGE_TOKEN, TEXT_FORM_MAX_CHILD_PROCESS_INCIDENT_ID,
    TEXT_FORM_MAX_DEFERRED_CALL, TEXT_FORM_MAX_FEED_POSITION, TEXT_FORM_MAX_OUTCOME_UNKNOWN,
    TEXT_FORM_MAX_PAGE_CURSOR, TEXT_FORM_MAX_QUARANTINE_ID, TEXT_FORM_MAX_TASK_RUN_ID,
    TEXT_FORM_MAX_WORKER_ID, TEXT_FORM_MAX_WORKFLOW_RUN_ID,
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

const CHECKSUM_DOMAIN: &[u8] = b"perennial.text_form.v1\0";
const CHECKSUM_LEN: usize = 4;
const ENVELOPE_HEADER_LEN: usize = 2; // version_u8 + kind_u8
const PREFIX_LEN: usize = 3;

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

pub(crate) fn compute_text_form_checksum(header_and_payload: &[u8]) -> [u8; CHECKSUM_LEN] {
    let mut hasher = Sha256::new();
    hasher.update(CHECKSUM_DOMAIN);
    hasher.update(header_and_payload);
    let digest = hasher.finalize();
    [digest[0], digest[1], digest[2], digest[3]]
}

/// The bytes of a run id.
const RUN_ID_LEN: usize = 16;

/// The bytes of the text of a run id: its prefix and the base64url text of the header, the id
/// and the checksum.
pub(crate) const RUN_ID_TEXT_LEN: usize =
    PREFIX_LEN + (ENVELOPE_HEADER_LEN + RUN_ID_LEN + CHECKSUM_LEN).div_ceil(3) * 4 - 2;

/// Writes the text form of the run id `id` of `kind` (a task run id or a workflow run id)
/// into `out`, with no allocation: the text that `to_text` of that id gives. Pure.
pub(crate) fn write_run_id_text(
    kind: TextFormKind,
    id: Uuid,
    out: &mut [u8; RUN_ID_TEXT_LEN],
) -> &str {
    const CHECKED_LEN: usize = ENVELOPE_HEADER_LEN + RUN_ID_LEN;
    let mut raw = [0_u8; CHECKED_LEN + CHECKSUM_LEN];
    raw[0] = kind.format_version();
    raw[1] = kind.kind_byte();
    raw[ENVELOPE_HEADER_LEN..CHECKED_LEN].copy_from_slice(id.as_bytes());
    let checksum = compute_text_form_checksum(&raw[..CHECKED_LEN]);
    raw[CHECKED_LEN..].copy_from_slice(&checksum);

    out[..PREFIX_LEN].copy_from_slice(kind.prefix().as_bytes());
    for (group, text) in raw.chunks(3).zip(out[PREFIX_LEN..].chunks_mut(4)) {
        let byte = |index: usize| u32::from(group.get(index).copied().unwrap_or_default());
        let bits = (byte(0) << 16) | (byte(1) << 8) | byte(2);
        for (place, letter) in text.iter_mut().enumerate() {
            *letter = B64URL_ALPHABET[((bits >> (18 - 6 * place)) & 0x3f) as usize];
        }
    }
    std::str::from_utf8(out).expect("the prefix and the alphabet are ASCII")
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::id_texts::encode_base64url_nopad;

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
