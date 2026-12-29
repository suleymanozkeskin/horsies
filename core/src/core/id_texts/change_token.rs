//! The token of a change that a wait on a workflow run saw, and its text form.

use uuid::Uuid;

use super::envelope::{decode_text_form, encode_text_form, TextFormError, TextFormKind};

/// The bytes of a [`ChangeToken`]: the run id (16), a kind byte (1), the count
/// (4) and the value name id (4; 0 for a state token).
pub const CHANGE_TOKEN_BYTES: usize = 25;

const KIND_STATE: u8 = 1;
const KIND_PUBLISHED: u8 = 2;

/// What a [`ChangeToken`] saw of the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeSeen {
    /// A state wait saw this `state_change_seq` (at least 1).
    StateChangeSeq(i32),
    /// A published value wait saw this `publish_count` (at least 1) of the
    /// value with this registered name id (at least 1).
    Published {
        value_name_id: i32,
        publish_count: i32,
    },
}

/// The version of a workflow run that a change wait answered: the next wait
/// of the same fact passes it as `after`. It names its run and, for a
/// published value, its value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChangeToken {
    workflow_run_id: Uuid,
    seen: ChangeSeen,
}

/// Why the bytes of a token do not read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ChangeTokenRefused {
    #[error("a change token is {CHANGE_TOKEN_BYTES} bytes, got {actual}")]
    WrongLength { actual: usize },
    #[error("a change token has the unknown kind byte {kind}")]
    UnknownKind { kind: u8 },
    #[error("a change token names the count {count}, which is below 1")]
    CountBelowOne { count: i32 },
    #[error("a state change token names the value name id {value_name_id}; it names none")]
    StateTokenNamesAValue { value_name_id: i32 },
    #[error("a published value token names the value name id {value_name_id}, which is below 1")]
    PublishedTokenNamesNoValue { value_name_id: i32 },
}

impl ChangeToken {
    /// The token of the `state_change_seq` that a state wait saw.
    pub const fn of_state_change_seq(workflow_run_id: Uuid, state_change_seq: i32) -> Self {
        Self {
            workflow_run_id,
            seen: ChangeSeen::StateChangeSeq(state_change_seq),
        }
    }

    /// The token of the publish that a published value wait saw.
    pub const fn of_published(
        workflow_run_id: Uuid,
        value_name_id: i32,
        publish_count: i32,
    ) -> Self {
        Self {
            workflow_run_id,
            seen: ChangeSeen::Published {
                value_name_id,
                publish_count,
            },
        }
    }

    /// The run that the token names.
    pub const fn workflow_run_id(&self) -> Uuid {
        self.workflow_run_id
    }

    /// What the token saw.
    pub const fn seen(&self) -> ChangeSeen {
        self.seen
    }

    /// The bytes of the token (the payload of its opaque text form).
    pub fn to_bytes(self) -> [u8; CHANGE_TOKEN_BYTES] {
        let (kind, count, value_name_id) = match self.seen {
            ChangeSeen::StateChangeSeq(seq) => (KIND_STATE, seq, 0),
            ChangeSeen::Published {
                value_name_id,
                publish_count,
            } => (KIND_PUBLISHED, publish_count, value_name_id),
        };
        let mut bytes = [0_u8; CHANGE_TOKEN_BYTES];
        bytes[..16].copy_from_slice(self.workflow_run_id.as_bytes());
        bytes[16] = kind;
        bytes[17..21].copy_from_slice(&count.to_be_bytes());
        bytes[21..].copy_from_slice(&value_name_id.to_be_bytes());
        bytes
    }

    /// Reads the bytes of a token.
    ///
    /// Errors: a wrong length, an unknown kind byte, a count below 1, a state
    /// token that names a value, a published value token that names none.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ChangeTokenRefused> {
        let Ok(fixed) = <[u8; CHANGE_TOKEN_BYTES]>::try_from(bytes) else {
            return Err(ChangeTokenRefused::WrongLength {
                actual: bytes.len(),
            });
        };
        let mut id_bytes = [0_u8; 16];
        id_bytes.copy_from_slice(&fixed[..16]);
        let mut count_bytes = [0_u8; 4];
        count_bytes.copy_from_slice(&fixed[17..21]);
        let mut name_bytes = [0_u8; 4];
        name_bytes.copy_from_slice(&fixed[21..]);
        let count = i32::from_be_bytes(count_bytes);
        let value_name_id = i32::from_be_bytes(name_bytes);
        let workflow_run_id = Uuid::from_bytes(id_bytes);
        if count < 1 {
            return Err(ChangeTokenRefused::CountBelowOne { count });
        }
        match fixed[16] {
            KIND_STATE if value_name_id == 0 => {
                Ok(Self::of_state_change_seq(workflow_run_id, count))
            }
            KIND_STATE => Err(ChangeTokenRefused::StateTokenNamesAValue { value_name_id }),
            KIND_PUBLISHED if value_name_id >= 1 => {
                Ok(Self::of_published(workflow_run_id, value_name_id, count))
            }
            KIND_PUBLISHED => Err(ChangeTokenRefused::PublishedTokenNamesNoValue { value_name_id }),
            kind => Err(ChangeTokenRefused::UnknownKind { kind }),
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::InvalidCallCode;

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
