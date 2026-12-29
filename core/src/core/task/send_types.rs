/// Typed error types for task send operations.
///
/// Mirrors Python's `clients/python/perennial/core/models/task_send_types.py`: one variant per
/// code.
use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::{BrokerError, BrokerRefusalCause};
use crate::catalog::InvalidCallCode;
use crate::core::config::EnqueueRetention;
use crate::core::history::identity::key_horizon::{KeyHorizon, SendKey};
use crate::error_catalog::{
    ErrorEnum, ExceptionCause, ExceptionValue, RecordFieldValue, RecordValue,
};
use crate::refusal::TextHasNul;
use crate::FailureCause;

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
///
/// [`TaskSendError`] has one variant per member.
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

/// Serialized envelope for an idempotent resend.
///
/// All value fields are pre-serialized to avoid round-trip issues.
/// The resend methods extract this payload directly — no user input needed.
/// A replay carries the same command and `sent_at`, so the exact-id resend
/// check accepts it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskSendPayload {
    pub task_name: String,
    pub queue: String,
    pub priority: i32,
    /// The encoded task input as one JSON value.
    pub input_json: String,
    pub sent_at: DateTime<Utc>,
    pub good_until: Option<DateTime<Utc>>,
    pub enqueue_delay_seconds: Option<i64>,
    pub task_options: Option<String>,
    /// The idempotency key of the send and its resolved horizon, or `None`
    /// for an unkeyed send. A resend claims with the same key and horizon.
    pub idempotency_key: Option<SentKey>,
    /// The retention of the send: the default class, forever or a period.
    pub retention: crate::core::config::EnqueueRetention,
}

/// The idempotency key of a sent task and the horizon that its send
/// resolved (the key's, else the task's, else the app's). Frozen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SentKey {
    pub key: String,
    pub horizon: KeyHorizon,
}

impl TaskSendPayload {
    /// The key of the send, as [`crate::CheckedSend::check`] takes it.
    pub fn send_key(&self) -> SendKey<'_> {
        match &self.idempotency_key {
            None => SendKey::Unkeyed,
            Some(sent) => SendKey::Keyed {
                key: &sent.key,
                horizon: sent.horizon,
            },
        }
    }

    /// The fields of the Python record `TaskSendPayload`
    /// (`error_catalog::TASK_SEND_PAYLOAD`), by name, in the record's order.
    /// The input is its text (Python's `None` stores the same `{}`), and
    /// the retention is its class key, or `None` for forever. Pure.
    pub fn record_values(&self) -> Vec<RecordFieldValue<'_>> {
        fn field<'a>(name: &'static str, value: RecordValue<'a>) -> RecordFieldValue<'a> {
            RecordFieldValue { name, value }
        }
        let retention_class_key = match self.retention {
            EnqueueRetention::Forever => None,
            EnqueueRetention::Default | EnqueueRetention::Period(_) => {
                Some(self.retention.class_key())
            }
        };
        vec![
            field("task_name", RecordValue::Str(&self.task_name)),
            field("queue", RecordValue::Str(&self.queue)),
            field("priority", RecordValue::Int(i64::from(self.priority))),
            field(
                "input_json",
                RecordValue::OptionalStr(Some(self.input_json.as_str())),
            ),
            field("sent_at", RecordValue::DateTime(self.sent_at)),
            field("good_until", RecordValue::OptionalDateTime(self.good_until)),
            field(
                "enqueue_delay_seconds",
                RecordValue::OptionalInt(self.enqueue_delay_seconds),
            ),
            field(
                "task_options",
                RecordValue::OptionalStr(self.task_options.as_deref()),
            ),
            field(
                "idempotency_key",
                RecordValue::OptionalStr(
                    self.idempotency_key.as_ref().map(|sent| sent.key.as_str()),
                ),
            ),
            field(
                "idempotency_key_horizon_micros",
                RecordValue::OptionalInt(
                    self.idempotency_key
                        .as_ref()
                        .map(|sent| sent.horizon.micros_as_i64()),
                ),
            ),
            field(
                "retention_class_key",
                RecordValue::OptionalRetentionClassKey(retention_class_key),
            ),
        ]
    }
}

/// Error from task send operations: one variant per
/// [`TaskSendErrorCode`] that the core or a client's blocking form
/// produces, each with only the facts of its state (Python
/// `clients/python/perennial/core/models/task_send_types.py`).
///
/// The `///` lines of each variant are the docstring of its generated
/// Python class (`perennial._catalog.task_send_errors`); Rust notes are `//`
/// comments.
#[derive(
    Debug, Clone, perennial_core_derive::ErrorCatalog, perennial_core_derive::ErrorClassValues,
)]
#[error_catalog(
    module = "task_send_errors",
    code = "TaskSendErrorCode",
    union = "TaskSendCoreError",
    union_doc = "Every failure of a send that the core records."
)]
pub enum TaskSendError {
    /// Sends are suppressed in this process. Nothing was serialized or written.
    ///
    /// Suppression is active during the worker and scheduler import phase,
    /// during ``check()``, and under ``PERENNIAL_SUPPRESS_SENDS=1``. The resend
    /// methods refuse this error.
    #[error_class(class = "TaskSendSuppressed", code = "SendSuppressed")]
    Suppressed {
        #[error_slot(slot_type = "Str", hidden)]
        message: String,
    },
    /// A sync send ran inside a running event loop. Nothing was written.
    ///
    /// The payload is prepared. the async resend completes the same
    /// dispatch with the same task id. A sync resend from the same loop returns
    /// this error again.
    // The Rust client's blocking forms give it on a thread that runs a tokio
    // runtime; the core's enqueue never does.
    #[error_class(class = "TaskSendAsyncContext", code = "AsyncContext", never_retryable)]
    AsyncContext {
        #[error_slot(slot_type = "Uuid")]
        task_id: Uuid,
        #[error_slot(slot_type = "TaskSendPayload", hidden)]
        payload: Box<TaskSendPayload>,
        #[error_slot(slot_type = "Str", hidden)]
        message: String,
    },
    /// The input was refused before anything was written.
    ///
    /// ``cause`` is the exception of the cause, or ``NoCause`` when a check refused the
    /// input without an exception. The resend methods refuse this error.
    // `cause` is what refused it.
    #[error_class(
        class = "TaskSendValidationFailed",
        code = "ValidationFailed",
        cause = "optional"
    )]
    ValidationFailed {
        #[error_slot(slot_type = "Str", hidden)]
        message: String,
        /// What refused the input: a rule, a text that does not read as JSON,
        /// or a check of the core.
        #[error_slot(cause)]
        cause: BrokerRefusalCause,
    },
    /// The broker or the database failed during enqueue. The row may or may not exist.
    ///
    /// ``retryable`` is the core's classification of the cause. ``resend(err)``
    /// sends the same task id and payload again; the broker returns the existing
    /// task for a duplicate. ``cause`` is ``NoCause`` when the broker found
    /// the failure by a data check.
    // `cause` is what the enqueue met.
    #[error_class(
        class = "TaskSendEnqueueFailed",
        code = "EnqueueFailed",
        cause = "optional"
    )]
    EnqueueFailed {
        #[error_slot(slot_type = "Uuid")]
        task_id: Uuid,
        #[error_slot(slot_type = "TaskSendPayload", hidden)]
        payload: Box<TaskSendPayload>,
        #[error_slot(slot_type = "Str", hidden)]
        message: String,
        #[error_slot(slot_type = "Bool")]
        retryable: bool,
        /// The exception of the failure.
        #[error_slot(cause)]
        cause: Box<EnqueueFailureCause>,
    },
    /// The task id exists with a different command or idempotency key. Nothing was written.
    ///
    /// The message names which one differs. The resend methods refuse this error.
    #[error_class(class = "TaskSendPayloadMismatch", code = "PayloadMismatch")]
    PayloadMismatch {
        #[error_slot(slot_type = "Uuid")]
        task_id: Uuid,
        #[error_slot(slot_type = "TaskSendPayload", hidden)]
        payload: Box<TaskSendPayload>,
        #[error_slot(slot_type = "Str", hidden)]
        message: String,
    },
    /// The serialized kwargs exceed ``payload.reject_bytes``. Nothing was written.
    ///
    /// ``size_bytes`` is the length of the serialized kwargs and ``limit_bytes``
    /// the configured limit. The resend methods refuse this error.
    #[error_class(class = "TaskSendPayloadTooLarge", code = "PayloadTooLarge")]
    PayloadTooLarge {
        #[error_slot(slot_type = "Str", hidden)]
        message: String,
        #[error_slot(slot_type = "Int")]
        size_bytes: u64,
        #[error_slot(slot_type = "Int")]
        limit_bytes: u64,
    },
    /// The idempotency key is reserved by another task with a different command.
    ///
    /// Nothing was written. ``owner_task_id`` names the task that holds the key.
    /// ``retryable`` is ``False``: a repeat of the same send does not complete
    /// it. While the owner task is live, the repeat meets the same conflict.
    /// After the reservation ends, the repeat starts a second task under the
    /// key. To complete the send, send the same command as the owner task, or
    /// use another key. The resend methods refuse this error.
    #[error_class(
        class = "TaskSendIdempotencyKeyConflict",
        code = "IdempotencyKeyConflict",
        never_retryable
    )]
    IdempotencyKeyConflict {
        #[error_slot(slot_type = "Uuid")]
        task_id: Uuid,
        #[error_slot(slot_type = "TaskSendPayload", hidden)]
        payload: Box<TaskSendPayload>,
        #[error_slot(slot_type = "Str", hidden)]
        message: String,
        #[error_slot(slot_type = "Uuid")]
        owner_task_id: Uuid,
    },
}

/// What a resend needs: the task id and the payload of the first send.
#[derive(Debug, Clone, Copy)]
pub struct ResendTarget<'a> {
    pub task_id: Uuid,
    pub payload: &'a TaskSendPayload,
}

impl TaskSendError {
    /// The code of this variant (the derive's one mapping,
    /// [`ErrorEnum::error_code`]).
    pub fn code(&self) -> TaskSendErrorCode {
        ErrorEnum::error_code(self)
    }

    /// Whether the condition may clear, so the same send can succeed later.
    /// Only an enqueue failure carries a driver classification; every
    /// refusal, the key conflict included, stays. An async context does
    /// not clear on its thread (its class has `retryable = False`): the
    /// async forms complete the send.
    pub fn retryable(&self) -> bool {
        match self {
            Self::EnqueueFailed { retryable, .. } => *retryable,
            Self::AsyncContext { .. }
            | Self::IdempotencyKeyConflict { .. }
            | Self::Suppressed { .. }
            | Self::ValidationFailed { .. }
            | Self::PayloadMismatch { .. }
            | Self::PayloadTooLarge { .. } => false,
        }
    }

    /// The human-readable description. It never holds input values.
    pub fn message(&self) -> &str {
        match self {
            Self::Suppressed { message }
            | Self::AsyncContext { message, .. }
            | Self::ValidationFailed { message, .. }
            | Self::EnqueueFailed { message, .. }
            | Self::PayloadMismatch { message, .. }
            | Self::PayloadTooLarge { message, .. }
            | Self::IdempotencyKeyConflict { message, .. } => message.as_str(),
        }
    }

    /// What the send met. A variant without `cause` has the cause of its
    /// state: a refusal of the call, an existing row or a held key is a
    /// failed precondition. Pure.
    pub fn failure_cause(&self) -> FailureCause {
        match self {
            Self::EnqueueFailed { cause, .. } => cause.failure_cause(),
            Self::Suppressed { .. }
            | Self::ValidationFailed { .. }
            | Self::AsyncContext { .. }
            | Self::PayloadMismatch { .. }
            | Self::PayloadTooLarge { .. }
            | Self::IdempotencyKeyConflict { .. } => FailureCause::PreconditionFailed,
        }
    }

    /// The task id of the send, when the send got one.
    pub fn task_id(&self) -> Option<Uuid> {
        match self {
            Self::AsyncContext { task_id, .. }
            | Self::EnqueueFailed { task_id, .. }
            | Self::PayloadMismatch { task_id, .. }
            | Self::IdempotencyKeyConflict { task_id, .. } => Some(*task_id),
            Self::Suppressed { .. }
            | Self::ValidationFailed { .. }
            | Self::PayloadTooLarge { .. } => None,
        }
    }

    /// The task id and payload when the resend methods accept this error,
    /// else `None`. Python's accepted set (`TaskSendResendable`,
    /// `clients/python/perennial/core/models/task_send_types.py`): an async
    /// context and an enqueue failure. A refusal is never replayed, because
    /// the same input meets the same refusal. A key conflict is a refusal: a
    /// repeat of the same send meets the same conflict, or starts a second
    /// task under the key once the reservation ends.
    pub fn resend_target(&self) -> Option<ResendTarget<'_>> {
        match self {
            Self::AsyncContext {
                task_id, payload, ..
            }
            | Self::EnqueueFailed {
                task_id, payload, ..
            } => Some(ResendTarget {
                task_id: *task_id,
                payload: payload.as_ref(),
            }),
            Self::Suppressed { .. }
            | Self::ValidationFailed { .. }
            | Self::PayloadMismatch { .. }
            | Self::PayloadTooLarge { .. }
            | Self::IdempotencyKeyConflict { .. } => None,
        }
    }
}

impl std::fmt::Display for TaskSendError {
    /// Redacted display — never leak the input in logs.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "TaskSendError(code={}, retryable={}, task_id={:?})",
            self.code(),
            self.retryable(),
            self.task_id(),
        )
    }
}

impl std::error::Error for TaskSendError {}

/// The cause of `ENQUEUE_FAILED`: the `exception` of the generated class
/// `TaskSendEnqueueFailed`.
///
/// Python stores the exception of the broker class of the failure
/// ([`crate::DatabaseOperationError::enqueue_error`]). Its two forms are the
/// core's class of the error and `NoCause()`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EnqueueFailureCause {
    /// An error of the enqueue: the core's class of what it met, with the
    /// error's own text and retry rule. The clients set
    /// `text` to the `message` of the send error and `retryable` to its
    /// `retryable`.
    Error {
        text: String,
        retryable: bool,
        failure: FailureCause,
    },
    /// A check of the core found the failure; no error was raised: a
    /// conflict whose row was gone before the compare
    /// ([`BrokerError::EnqueueConflictUnverifiable`]).
    Check,
}

impl EnqueueFailureCause {
    /// What the enqueue met; a check is a failed precondition. Pure.
    pub fn failure_cause(&self) -> FailureCause {
        match self {
            Self::Error { failure, .. } => failure.clone(),
            Self::Check => FailureCause::PreconditionFailed,
        }
    }

    /// The cause of the failed enqueue `error`: its text, its retry rule and
    /// its [`BrokerError::failure_cause`]. Pure.
    fn of_error(error: &BrokerError) -> Self {
        Self::Error {
            text: error.to_string(),
            retryable: error.is_retryable(),
            failure: error.failure_cause(),
        }
    }
}

/// An error of the enqueue is the core's class of its cause, with its text
/// and its retry rule; a check of the core is `NoCause()`.
impl ExceptionCause for EnqueueFailureCause {
    fn exception_value(&self) -> ExceptionValue {
        match self {
            Self::Error {
                text,
                retryable,
                failure,
            } => ExceptionValue::CoreFailure {
                text: text.clone(),
                retryable: *retryable,
                cause: failure.clone(),
            },
            Self::Check => ExceptionValue::NoCause,
        }
    }
}

/// Result type for task send operations.
///
/// `Ok(T)` on success (typically a client's task handle),
/// `Err(TaskSendError)` on failure.
pub type TaskSendResult<T> = Result<T, TaskSendError>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error_catalog::{ErrorClassValues, ErrorEnum, SlotData};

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

    fn sample_payload() -> TaskSendPayload {
        TaskSendPayload {
            task_name: "my_task".to_owned(),
            queue: "default".to_owned(),
            priority: 100,
            input_json: "\"sensitive data\"".to_owned(),
            sent_at: Utc::now(),
            good_until: None,
            enqueue_delay_seconds: None,
            task_options: None,
            idempotency_key: None,
            retention: crate::core::config::EnqueueRetention::Default,
        }
    }

    #[test]
    fn task_send_error_display_redacted() {
        let err = TaskSendError::EnqueueFailed {
            task_id: Uuid::nil(),
            payload: Box::new(sample_payload()),
            message: "connection refused".to_owned(),
            retryable: true,
            cause: Box::new(EnqueueFailureCause::Error {
                text: "connection refused".to_owned(),
                retryable: true,
                failure: FailureCause::Connection,
            }),
        };
        let display = format!("{}", err);
        // Must NOT contain the sensitive input
        assert!(!display.contains("sensitive data"));
        assert!(display.contains("ENQUEUE_FAILED"));
        assert!(display.contains("00000000-0000-0000-0000-000000000000"));
    }

    #[test]
    fn idempotency_key_conflict_has_python_wire_name() {
        assert_eq!(
            TaskSendErrorCode::IdempotencyKeyConflict.to_string(),
            "IDEMPOTENCY_KEY_CONFLICT"
        );
    }

    /// The instance slot names of the class `class` in the catalog, in
    /// order. The class values (`code` of one member, the fixed
    /// `retryable` of a class) are not instance slots.
    fn catalog_slot_names(class: &str) -> Vec<&'static str> {
        use crate::error_catalog::ErrorSlot;

        let found = TaskSendError::ERROR_CATALOG
            .classes
            .iter()
            .find(|candidate| candidate.type_name == class)
            .expect("the class is in the catalog");
        found
            .slots
            .iter()
            .filter_map(|slot| match slot {
                ErrorSlot::CodeMember { .. }
                | ErrorSlot::NeverRetryable
                | ErrorSlot::AlwaysRetryable => None,
                ErrorSlot::CodeSubset { .. } => Some("code"),
                ErrorSlot::Field { name, .. } => Some(*name),
                ErrorSlot::Exception { .. } => Some("cause"),
            })
            .collect()
    }

    /// The slot values of `error` by name, after a check that the names
    /// and their order are the catalog's slots of its class.
    fn named_slots(error: &TaskSendError) -> Vec<(&'static str, SlotData<'_>)> {
        let named: Vec<(&'static str, SlotData<'_>)> = error
            .slot_values()
            .into_iter()
            .map(|slot| (slot.name, slot.value))
            .collect();
        let names: Vec<&'static str> = named.iter().map(|(name, _)| *name).collect();
        assert_eq!(names, catalog_slot_names(error.type_name()));
        named
    }

    /// A server error: the cause that no broker error of these tests gives.
    fn server_cause() -> FailureCause {
        FailureCause::Server(crate::ServerErrorFacts::of_code(
            "40001",
            "could not serialize access".to_owned(),
        ))
    }

    #[test]
    fn a_suppressed_send_has_its_message() {
        let error = TaskSendError::Suppressed {
            message: "sends are suppressed".to_owned(),
        };

        assert_eq!(
            named_slots(&error),
            [("message", SlotData::Str("sends are suppressed"))]
        );
    }

    #[test]
    fn an_async_context_has_its_task_id_payload_and_message() {
        let payload = sample_payload();
        let error = TaskSendError::AsyncContext {
            task_id: Uuid::from_u128(3),
            payload: Box::new(payload.clone()),
            message: "inside a runtime".to_owned(),
        };

        assert_eq!(
            named_slots(&error),
            [
                ("task_id", SlotData::Uuid(Uuid::from_u128(3))),
                ("payload", SlotData::TaskSendPayload(&payload)),
                ("message", SlotData::Str("inside a runtime")),
            ]
        );
    }

    /// The cause of a refusal is the form of Python's `exception`: `NoCause()`
    /// for a check, the client's `SerializationError` with the reader's text,
    /// the client's `ValueError` with the rule's text.
    #[test]
    fn a_validation_failure_has_the_exception_of_its_refusal_cause() {
        for (cause, exception) in [
            (BrokerRefusalCause::Check, ExceptionValue::NoCause),
            (
                BrokerRefusalCause::JsonUnreadable("EOF at 1".to_owned()),
                ExceptionValue::ClientClass {
                    class: crate::error_catalog::ClientExceptionClass::SerializationError,
                    text: "EOF at 1".to_owned(),
                },
            ),
            (
                BrokerRefusalCause::ValueRule("a rule".to_owned()),
                ExceptionValue::ClientClass {
                    class: crate::error_catalog::ClientExceptionClass::ValueError,
                    text: "a rule".to_owned(),
                },
            ),
        ] {
            let error = TaskSendError::ValidationFailed {
                message: "refused".to_owned(),
                cause: cause.clone(),
            };
            assert_eq!(
                named_slots(&error),
                [
                    ("message", SlotData::Str("refused")),
                    ("cause", SlotData::Exception(exception)),
                ],
                "{cause:?}"
            );
            assert_eq!(error.failure_cause(), FailureCause::PreconditionFailed);
        }
    }
}
