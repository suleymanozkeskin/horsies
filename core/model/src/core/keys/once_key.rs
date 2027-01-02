//! The idempotency key of a send or a start, as the database stores it.

use uuid::Uuid;

/// The most UTF-8 bytes of an idempotency key; a key has at least one.
pub const IDEMPOTENCY_KEY_MAX_BYTES: usize = 255;

/// Codec-encoded idempotency key facts ready for database persistence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedOnceKey {
    pub key_digest: Uuid,
    pub encoded_key_text: Vec<u8>,
    /// Keep window in whole microseconds (`Some(m)` for finite `>= 0`; `None` for forever).
    pub keep_micros: Option<i64>,
}
