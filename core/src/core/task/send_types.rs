//! The deadline scope and the key of a send, and the codes of a failed send.

use crate::catalog::InvalidCallCode;
use crate::refusal::TextHasNul;

/// When a task run's deadline applies (`perennial_task_runs.deadline_scope`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DeadlineScope {
    /// Scope 1: deadline applies only before attempt 1 begins; beginning attempt
    /// 1 clears the queue entry's deadline for retries.
    BeforeFirstAttempt,
    /// Scope 2: deadline applies before every attempt (including retries).
    BeforeEveryAttempt,
}

impl DeadlineScope {
    pub const ALL: [Self; 2] = [Self::BeforeFirstAttempt, Self::BeforeEveryAttempt];

    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::BeforeFirstAttempt => 1,
            Self::BeforeEveryAttempt => 2,
        }
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::BeforeFirstAttempt),
            2 => Some(Self::BeforeEveryAttempt),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BeforeFirstAttempt => "BEFORE_FIRST_ATTEMPT",
            Self::BeforeEveryAttempt => "BEFORE_EVERY_ATTEMPT",
        }
    }
}

/// Idempotency specification for a keyed send.
///
/// - `keep_micros: Some(us)` keeps the key active for `us` microseconds after
///   the run ends (`us >= 0`, up to `i64::MAX` microseconds; zero is permitted).
/// - `keep_micros: None` ([`SendOnce::forever`]) keeps the key indefinitely
///   (`perennial_idempotency_keys.keep IS NULL`, closing with
///   `expires_at = 'infinity'`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct SendOnce {
    pub key: String,
    pub keep_micros: Option<u64>,
}

/// Validation failure constructing [`SendOnce`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SendOnceError {
    #[error("idempotency key must be 1..=255 UTF-8 bytes, got {actual} bytes")]
    KeyLengthOutOfRange { actual: usize },
    #[error("the idempotency key: {0}")]
    KeyHasNul(TextHasNul),
    #[error("send-once keep window of {actual} overflows 64-bit microsecond interval")]
    KeepOverflow { actual: u64 },
}

impl SendOnceError {
    /// The `InvalidCall` code of the refusal. Pure.
    pub const fn invalid_call(&self) -> InvalidCallCode {
        match self {
            Self::KeyLengthOutOfRange { .. } => InvalidCallCode::TextSizeOutOfRange,
            Self::KeyHasNul(refused) => refused.invalid_call(),
            Self::KeepOverflow { .. } => InvalidCallCode::DurationOutOfRange,
        }
    }
}

/// Checks the text of an idempotency key: 1 to 255 bytes, with no NUL
/// character. Pure.
///
/// Errors: [`SendOnceError::KeyLengthOutOfRange`]; [`SendOnceError::KeyHasNul`].
fn check_key(key: &str) -> Result<(), SendOnceError> {
    match key.len() {
        1..=crate::core::value_codec::KEY_TEXT_PLAIN_MAXIMUM => {
            TextHasNul::check(key).map_err(SendOnceError::KeyHasNul)
        }
        actual => Err(SendOnceError::KeyLengthOutOfRange { actual }),
    }
}

impl SendOnce {
    /// Validate and build a finite [`SendOnce`] idempotency key specification
    /// from whole microseconds.
    ///
    /// `keep_micros == 0` is allowed: the key prevents duplicates while the run
    /// is open and immediately expires upon run end. Any finite duration up to
    /// `i64::MAX` microseconds is accepted.
    pub fn from_micros(key: impl Into<String>, keep_micros: u64) -> Result<Self, SendOnceError> {
        let key = key.into();
        check_key(&key)?;
        if keep_micros > i64::MAX as u64 {
            return Err(SendOnceError::KeepOverflow {
                actual: keep_micros,
            });
        }
        Ok(Self {
            key,
            keep_micros: Some(keep_micros),
        })
    }

    /// Validate and build a finite [`SendOnce`] idempotency key specification
    /// from whole seconds.
    pub fn new(key: impl Into<String>, keep_secs: u64) -> Result<Self, SendOnceError> {
        let keep_micros = keep_secs
            .checked_mul(1_000_000)
            .filter(|micros| *micros <= i64::MAX as u64)
            .ok_or(SendOnceError::KeepOverflow { actual: keep_secs })?;
        Self::from_micros(key, keep_micros)
    }

    /// Validate and build a forever [`SendOnce`] idempotency key specification:
    /// keeps the key indefinitely (`keep IS NULL`, closing with
    /// `expires_at = 'infinity'`).
    pub fn forever(key: impl Into<String>) -> Result<Self, SendOnceError> {
        let key = key.into();
        check_key(&key)?;
        Ok(Self {
            key,
            keep_micros: None,
        })
    }

    /// Whether this idempotency key is kept forever (`keep IS NULL`).
    pub const fn is_forever(&self) -> bool {
        self.keep_micros.is_none()
    }
}

/// Categorized task send failure codes.
#[derive(Debug, Clone, PartialEq, Eq, Hash, perennial_core_derive::CodeCatalog)]
#[code_catalog(module = "task_send", values = "equal_text")]
pub enum TaskSendErrorCode {
    /// Send called while suppression is active (worker/scheduler import phase,
    /// `check()`, or `PERENNIAL_SUPPRESS_SENDS=1`). Non-retryable.
    SendSuppressed,
    /// A sync or blocking send or resend was called
    /// on a thread that runs an event loop or a tokio runtime;
    /// the blocking enqueue would stall it, so nothing was written.
    /// A blocking resend on the same thread returns this code again; the
    /// async forms complete the dispatch with the same task id.
    #[code_catalog(blocking_form_only)]
    AsyncContext,
    /// Programmer error (bad args, serialization failure, unresolved queue).
    ValidationFailed,
    /// Infrastructure error (schema init, DB transaction). Conditionally retryable.
    EnqueueFailed,
    /// The task id exists with a different command or idempotency key.
    /// Nothing was written. The resend methods refuse it.
    PayloadMismatch,
    /// The idempotency key is reserved by another task with a different
    /// command. Nothing was written. Non-retryable: send the same command, or
    /// use another key. The resend methods refuse it.
    IdempotencyKeyConflict,
    /// Serialized payload exceeded `payload.reject_bytes`; nothing was
    /// written. Non-retryable — shrink the payload (pass a reference to
    /// external storage) or raise the configured limit.
    PayloadTooLarge,
}

impl std::fmt::Display for TaskSendErrorCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SendSuppressed => write!(f, "SEND_SUPPRESSED"),
            Self::AsyncContext => write!(f, "ASYNC_CONTEXT"),
            Self::ValidationFailed => write!(f, "VALIDATION_FAILED"),
            Self::EnqueueFailed => write!(f, "ENQUEUE_FAILED"),
            Self::PayloadMismatch => write!(f, "PAYLOAD_MISMATCH"),
            Self::IdempotencyKeyConflict => write!(f, "IDEMPOTENCY_KEY_CONFLICT"),
            Self::PayloadTooLarge => write!(f, "PAYLOAD_TOO_LARGE"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_code_display() {
        assert_eq!(
            TaskSendErrorCode::SendSuppressed.to_string(),
            "SEND_SUPPRESSED"
        );
        assert_eq!(
            TaskSendErrorCode::EnqueueFailed.to_string(),
            "ENQUEUE_FAILED"
        );
    }
}
