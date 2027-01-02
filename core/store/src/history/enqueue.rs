//! Task send and batch preparation, validation, pre-codec digest derivation,
//! and stored-value codec framing.
//!
//! All send paths operate on plain canonical input bytes and plain UTF-8
//! key text: digests (`request_digest`, `key_digest`) are computed strictly on
//! plain bytes BEFORE [`perennial_core_model::core::value_codec::ValueCodec`] encoding, and user payloads never
//! pass through `serde_json::Value`.

use std::collections::HashMap;
use std::ops::Deref;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{Map, Value};
use uuid::Uuid;

use super::ddl::classes::resolve_retention_class_key;
use super::identity::fingerprint::{
    fingerprint_enqueue_command_v1, task_request_digest, FingerprintError,
    COMMAND_FINGERPRINT_VERSION,
};
use super::identity::keys::{
    creating_run_limit_key_digest, input_field_limit_key_digest, no_creating_run_limit_key_digest,
    task_key_digest, whole_limit_key_digest, IdempotencyKeyError, ScopedIdempotencyKey,
};
use super::identity::placement_group::IdPlacement;
use super::identity::uuid7::{is_client_uuid7, mint_task_id_placed, uuid7_birth_at, Uuid7Error};
use super::rerun::input_envelope::{end_of_number, end_of_string};
use perennial_core_model::catalog::{DeployCode, InvalidCallCode};
use perennial_core_model::core::codec::{check_json_text, StrictJsonError};
use perennial_core_model::core::declarations::RunLimitScope;
use perennial_core_model::core::defaults::{
    BATCH_ITEM_MAXIMUM, DEFAULT_STORED_VALUE_LIMIT_BYTES, DEFINITION_NAME_MAX_BYTES,
    KEY_TEXT_PLAIN_MAXIMUM, KEY_TEXT_STORED_MAXIMUM, MAX_ATTEMPTS_MAX, MAX_ATTEMPTS_MIN,
    QUEUE_NAME_MAX_BYTES, STORED_VALUE_MAXIMUM, TRACE_CARRIER_MAXIMUM,
};
use perennial_core_model::core::keys::key_horizon::{KeyKeepWindow, KeyKeepWindowError};
use perennial_core_model::core::keys::PreparedOnceKey;
use perennial_core_model::core::task::execution::{
    check_shared_timeout, stored_execution, ExecutionMode, InvalidExecution,
};
use perennial_core_model::core::task::{DeadlineScope, SendOnce};
use perennial_core_model::core::value_codec::{
    encode_stored_bytes, value_tree_root, CodecContext, CodecRole, ValueCodec, ValueCodecError,
};

/// When a task run becomes due to be claimed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskSendDue {
    /// Claimable from the time of the call on the database clock.
    Immediate,
    /// Claimable at an explicit UTC timestamp.
    At(DateTime<Utc>),
    /// Claimable after a non-negative delay from the time of the call on the
    /// database clock.
    AfterDelay(Duration),
}

/// Optional expiration deadline for a task run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum TaskSendDeadline {
    /// Absolute UTC instant (`must be strictly after effective due_at`).
    At {
        instant: DateTime<Utc>,
        scope: DeadlineScope,
    },
    /// Positive duration after the resolved `due_at`, computed on the database clock.
    AfterDue {
        duration: Duration,
        scope: DeadlineScope,
    },
}

impl TaskSendDeadline {
    pub const fn scope(self) -> DeadlineScope {
        match self {
            Self::At { scope, .. } | Self::AfterDue { scope, .. } => scope,
        }
    }
}

/// How a run limit keys its runs: its scope, with the key field of a limit
/// keyed by an input field (`perennial_run_limits.key_field`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunLimitKeying {
    /// One key for the whole limit (`run_limit_scope = 1`).
    WholeLimit,
    /// One key per value of the top-level input field `key_field`
    /// (`run_limit_scope = 2`).
    InputField { key_field: String },
    /// One key per creating run (`run_limit_scope = 3`).
    CreatingRun,
}

impl RunLimitKeying {
    /// The stored scope of this keying. Pure.
    pub const fn scope(&self) -> RunLimitScope {
        match self {
            Self::WholeLimit => RunLimitScope::WholeLimit,
            Self::InputField { .. } => RunLimitScope::InputField,
            Self::CreatingRun => RunLimitScope::CreatingRun,
        }
    }
}

/// Caller's declared run-limit binding for a task definition, verified against
/// `perennial_task_names` in the deciding transaction: the name, the keying
/// (with the key field of an input-field limit) and the key digest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredRunLimitBinding {
    pub limit_name: String,
    pub keying: RunLimitKeying,
    pub limit_key_digest: Uuid,
}

impl DeclaredRunLimitBinding {
    /// Construct a whole-limit scope binding (`run_limit_scope = 1`).
    pub fn whole(limit_name: impl Into<String>) -> Self {
        let limit_name = limit_name.into();
        let limit_key_digest = whole_limit_key_digest(&limit_name);
        Self {
            limit_name,
            keying: RunLimitKeying::WholeLimit,
            limit_key_digest,
        }
    }

    /// Construct an input-field scope binding (`run_limit_scope = 2`) from the
    /// plain canonical bytes of the selected top-level input field.
    pub fn input_field(
        limit_name: impl Into<String>,
        field_name: &str,
        plain_canonical_field_bytes: &[u8],
    ) -> Self {
        let limit_name = limit_name.into();
        let limit_key_digest =
            input_field_limit_key_digest(&limit_name, field_name, plain_canonical_field_bytes);
        Self {
            limit_name,
            keying: RunLimitKeying::InputField {
                key_field: field_name.to_owned(),
            },
            limit_key_digest,
        }
    }

    /// Construct a creating-run scope binding (`run_limit_scope = 3`).
    pub fn creating_run(limit_name: impl Into<String>, creating_run_id: Option<Uuid>) -> Self {
        let limit_name = limit_name.into();
        let limit_key_digest = match creating_run_id {
            Some(run_id) => creating_run_limit_key_digest(run_id),
            None => no_creating_run_limit_key_digest(),
        };
        Self {
            limit_name,
            keying: RunLimitKeying::CreatingRun,
            limit_key_digest,
        }
    }

    /// Whether this binding names the limit `limit_name` keyed by `keying`, as
    /// the target registers it: one name and one keying (an input-field limit
    /// with the key field the limit stores). Pure.
    pub fn binds(&self, limit_name: &str, keying: &RunLimitKeying) -> bool {
        self.limit_name == limit_name && self.keying == *keying
    }
}

/// Producer trace context attached to a task send.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskSendTrace {
    pub trace_id: Uuid,
    pub trace_carrier: String,
}

/// Who gave an option of a send or of a start.
///
/// The request digest covers only the options of the caller: a deploy that
/// changes a default leaves the same keyed request the same request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OptionSource {
    /// The call names the option.
    Caller,
    /// The call leaves the option out: its value is the one of the definition.
    Definition,
}

impl OptionSource {
    /// The source of an option: `given` says that the call names it.
    pub const fn of(given: bool) -> Self {
        if given {
            Self::Caller
        } else {
            Self::Definition
        }
    }
}

/// Unvalidated task send input supplied at the client boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskSendItem {
    /// Optional client-minted UUIDv7. When `None`, [`prepare_task_send`] mints
    /// a process-monotonic UUIDv7.
    pub task_run_id: Option<Uuid>,
    pub task_name: String,
    pub queue_override: Option<String>,
    pub priority: i16,
    pub priority_source: OptionSource,
    pub max_attempts: i16,
    pub retention_class_id: i16,
    pub retention_source: OptionSource,
    /// Plain canonical input bytes (before any [`ValueCodec`] wrapping).
    pub plain_input: Vec<u8>,
    pub due: TaskSendDue,
    pub deadline: Option<TaskSendDeadline>,
    /// Optional `Once(key, keep)` or `Once.forever(key)` idempotency key specification.
    pub once: Option<SendOnce>,
    /// Run limit declared on the caller's task definition, if any.
    pub declared_run_limit: Option<DeclaredRunLimitBinding>,
    /// Optional producer trace context (`trace_carrier <= 4,096` UTF-8 bytes).
    pub trace: Option<TaskSendTrace>,
    /// Optional explicit send timestamp; defaults to the UUIDv7 birth timestamp.
    pub sent_at: Option<DateTime<Utc>>,
}

impl TaskSendItem {
    /// Construct a minimal immediate, unkeyed, unlimited task send item with
    /// priority 50 and `max_attempts = 1`, whose caller gave no option.
    pub fn new(
        task_name: impl Into<String>,
        retention_class_id: i16,
        plain_input: Vec<u8>,
    ) -> Self {
        Self {
            task_run_id: None,
            task_name: task_name.into(),
            queue_override: None,
            priority: 50,
            priority_source: OptionSource::Definition,
            max_attempts: 1,
            retention_class_id,
            retention_source: OptionSource::Definition,
            plain_input,
            due: TaskSendDue::Immediate,
            deadline: None,
            once: None,
            declared_run_limit: None,
            trace: None,
            sent_at: None,
        }
    }
}

/// Unvalidated batch of task send items (`1..=BATCH_ITEM_MAXIMUM`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskSendBatch {
    pub items: Vec<TaskSendItem>,
}

impl TaskSendBatch {
    pub fn new(items: Vec<TaskSendItem>) -> Self {
        Self { items }
    }
}

/// Process-local configuration used when preparing task sends prior to database I/O.
pub struct PrepareSendConfig<'a> {
    pub codec: Option<&'a dyn ValueCodec>,
    pub stored_value_limit: usize,
    pub sends_and_starts_enabled: bool,
}

impl Default for PrepareSendConfig<'_> {
    fn default() -> Self {
        Self {
            codec: None,
            stored_value_limit: DEFAULT_STORED_VALUE_LIMIT_BYTES as usize,
            sends_and_starts_enabled: true,
        }
    }
}

impl<'a> PrepareSendConfig<'a> {
    pub fn with_codec(mut self, codec: &'a dyn ValueCodec) -> Self {
        self.codec = Some(codec);
        self
    }

    pub fn with_stored_value_limit(mut self, limit_bytes: usize) -> Self {
        self.stored_value_limit = limit_bytes;
        self
    }

    pub fn with_sends_and_starts_enabled(mut self, enabled: bool) -> Self {
        self.sends_and_starts_enabled = enabled;
        self
    }
}

/// Validated, pre-digested, codec-encoded task send ready for the broker
/// send transaction or `OutcomeUnknown` serialization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedTaskSend {
    pub task_run_id: Uuid,
    pub task_name: String,
    pub queue_override: Option<String>,
    pub priority: i16,
    pub max_attempts: i16,
    pub retention_class_id: i16,
    pub request_digest: Uuid,
    pub encoded_input: Vec<u8>,
    pub sent_at: DateTime<Utc>,
    pub due: TaskSendDue,
    pub deadline: Option<TaskSendDeadline>,
    pub once: Option<PreparedOnceKey>,
    pub declared_run_limit: Option<DeclaredRunLimitBinding>,
    pub trace: Option<TaskSendTrace>,
}

impl PreparedTaskSend {
    /// Total encoded user bytes carried by this item (`input` + optional `key_text`).
    pub fn stored_bytes(&self) -> usize {
        self.encoded_input.len()
            + self
                .once
                .as_ref()
                .map_or(0, |key| key.encoded_key_text.len())
    }
}

/// Validated, pre-digested, codec-encoded batch of task sends ready for a
/// single atomic broker transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedTaskSendBatch {
    pub items: Vec<PreparedTaskSend>,
    pub total_stored_bytes: usize,
}

/// Client-boundary validation failure preparing a task send or batch.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SendValidationError {
    #[error("sends and starts are turned off in this process")]
    SendsAndStartsTurnedOff,
    #[error("priority {priority} is outside 1..=100")]
    PriorityOutOfRange { priority: i16 },
    #[error("max_attempts {max_attempts} is outside {MAX_ATTEMPTS_MIN}..={MAX_ATTEMPTS_MAX}")]
    MaxAttemptsOutOfRange { max_attempts: i16 },
    #[error("task name {name:?} must be 1..={DEFINITION_NAME_MAX_BYTES} UTF-8 bytes")]
    InvalidTaskName { name: String },
    #[error("queue name {name:?} must be 1..={QUEUE_NAME_MAX_BYTES} UTF-8 bytes")]
    InvalidQueueName { name: String },
    #[error("retention_class_id {retention_class_id} must be positive")]
    InvalidRetentionClassId { retention_class_id: i16 },
    #[error("client task_run_id {id} must be a valid RFC 9562 UUIDv7")]
    InvalidTaskRunId { id: Uuid },
    #[error("task send batch must contain at least 1 item")]
    BatchEmpty,
    #[error("task send batch of {count} items exceeds maximum of {maximum}")]
    BatchOverMaximum { count: usize, maximum: usize },
    #[error(
        "idempotency key is repeated in batch at item indexes {first_index} and {second_index}"
    )]
    KeyRepeatedInBatch {
        first_index: usize,
        second_index: usize,
        key_digest: Uuid,
    },
    #[error(
        "idempotency key of {actual_bytes} bytes is outside 1..={KEY_TEXT_PLAIN_MAXIMUM} plain / \
         1..={KEY_TEXT_STORED_MAXIMUM} stored bytes"
    )]
    InvalidKey { actual_bytes: usize },
    #[error("idempotency keep window of {keep_micros}us overflows representable interval")]
    KeyWindowOutOfRange { keep_micros: u64 },
    #[error("a due time {delay_secs}s after the call is later than the latest time that every client reads")]
    DueTimeOverMaximum { delay_secs: u64 },
    #[error("start_by must be strictly after due time")]
    DeadlineNotAfterDueTime,
    #[error("trace carrier of {actual_bytes} bytes exceeds maximum of {limit_bytes} bytes")]
    TraceCarrierTooLarge {
        actual_bytes: usize,
        limit_bytes: usize,
    },
    #[error(
        "item {item_index} stored input of {actual_bytes} bytes exceeds limit of {limit_bytes} bytes"
    )]
    ValueOverRegisteredLimit {
        item_index: usize,
        actual_bytes: usize,
        limit_bytes: usize,
    },
    #[error(
        "batch total stored payload of {total_bytes} bytes exceeds limit of {limit_bytes} bytes"
    )]
    BatchTooLarge {
        total_bytes: usize,
        limit_bytes: usize,
    },
    #[error("item {item_index} value codec failed: {source}")]
    ValueCodecRefused {
        item_index: usize,
        source: ValueCodecError,
    },
    #[error("failed to mint task UUIDv7: {0}")]
    IdGenerationFailed(#[from] Uuid7Error),
    /// The item `item_index` of a batch, from 0, fails the check `source`.
    #[error("item {item_index}: {source}")]
    BatchItemRefused {
        item_index: usize,
        source: Box<SendValidationError>,
    },
}

/// Stack buffer capacity for [`SendOptionsFingerprint`] before spilling to a
/// `Vec`. Fixed fields take at most 43 bytes (`1 + 3 + 3 + 17 + 19`), so 128
/// bytes fits queue overrides up to 80 bytes with zero heap allocation.
pub const SEND_OPTIONS_INLINE_BYTES: usize = 128;

/// Binary form of a task send's caller-given options: stack-backed for common
/// sends, spilling to a `Vec` only for long queue override names.
pub enum SendOptionsFingerprint {
    Inline {
        buf: [u8; SEND_OPTIONS_INLINE_BYTES],
        len: usize,
    },
    Heap(Vec<u8>),
}

impl SendOptionsFingerprint {
    fn with_capacity(capacity: usize) -> Self {
        if capacity <= SEND_OPTIONS_INLINE_BYTES {
            Self::Inline {
                buf: [0; SEND_OPTIONS_INLINE_BYTES],
                len: 0,
            }
        } else {
            Self::Heap(Vec::with_capacity(capacity))
        }
    }

    fn push(&mut self, byte: u8) {
        match self {
            Self::Inline { buf, len } if *len < SEND_OPTIONS_INLINE_BYTES => {
                buf[*len] = byte;
                *len += 1;
            }
            Self::Inline { buf, len } => {
                let mut vec = Vec::with_capacity(*len + 1);
                vec.extend_from_slice(&buf[..*len]);
                vec.push(byte);
                *self = Self::Heap(vec);
            }
            Self::Heap(vec) => vec.push(byte),
        }
    }

    fn extend(&mut self, bytes: &[u8]) {
        match self {
            Self::Inline { buf, len } if *len + bytes.len() <= SEND_OPTIONS_INLINE_BYTES => {
                let end = *len + bytes.len();
                buf[*len..end].copy_from_slice(bytes);
                *len = end;
            }
            Self::Inline { buf, len } => {
                let mut vec = Vec::with_capacity(*len + bytes.len());
                vec.extend_from_slice(&buf[..*len]);
                vec.extend_from_slice(bytes);
                *self = Self::Heap(vec);
            }
            Self::Heap(vec) => vec.extend_from_slice(bytes),
        }
    }

    fn push_given_option(&mut self, value: i16, source: OptionSource) {
        match source {
            OptionSource::Caller => {
                self.push(1);
                self.extend(&value.to_be_bytes());
            }
            OptionSource::Definition => self.push(0),
        }
    }
}

impl Deref for SendOptionsFingerprint {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            Self::Inline { buf, len } => &buf[..*len],
            Self::Heap(vec) => vec.as_slice(),
        }
    }
}

/// Encodes caller-given task send options directly from borrowed parts into
/// stack storage without requiring a `TaskSendItem`.
pub fn encode_send_options_parts(
    queue_override: Option<&str>,
    priority: i16,
    priority_source: OptionSource,
    retention_class_id: i16,
    retention_source: OptionSource,
    due: TaskSendDue,
    deadline: Option<TaskSendDeadline>,
) -> SendOptionsFingerprint {
    let queue_bytes = queue_override.map_or(0, |q| 4 + q.len());
    let mut out = SendOptionsFingerprint::with_capacity(43 + queue_bytes);
    match queue_override {
        None => out.push(0),
        Some(queue) => {
            out.push(1);
            out.extend(&(queue.len() as u32).to_be_bytes());
            out.extend(queue.as_bytes());
        }
    }
    out.push_given_option(priority, priority_source);
    out.push_given_option(retention_class_id, retention_source);
    match due {
        TaskSendDue::Immediate => out.push(0),
        TaskSendDue::At(at) => {
            out.push(1);
            out.extend(&at.timestamp_micros().to_be_bytes());
        }
        TaskSendDue::AfterDelay(delay) => {
            out.push(2);
            out.extend(&delay.as_micros().to_be_bytes());
        }
    }
    match deadline {
        None => out.push(0),
        Some(TaskSendDeadline::At { instant, scope }) => {
            out.push(1);
            out.extend(&scope.to_db_code().to_be_bytes());
            out.extend(&instant.timestamp_micros().to_be_bytes());
        }
        Some(TaskSendDeadline::AfterDue { duration, scope }) => {
            out.push(2);
            out.extend(&scope.to_db_code().to_be_bytes());
            out.extend(&duration.as_micros().to_be_bytes());
        }
    }
    out
}

/// The binary form of the options that the caller of a send gave. Each option
/// that the caller left out has its own mark. The attempts and the run limit
/// come from the definition of the task, so they are not in it; nor are the
/// facts of one call (`task_run_id`, `sent_at`, `trace`).
pub(crate) fn encode_send_options_fingerprint(item: &TaskSendItem) -> SendOptionsFingerprint {
    encode_send_options_parts(
        item.queue_override.as_deref(),
        item.priority,
        item.priority_source,
        item.retention_class_id,
        item.retention_source,
        item.due,
        item.deadline,
    )
}

/// The idempotency key of a send after its checks, before the encoding of its
/// text: the digest places the run id, and the encoding needs the run id.
#[derive(Clone, Copy)]
struct CheckedSendKey<'item> {
    text: &'item str,
    digest: Uuid,
    keep: KeyKeepWindow,
}

/// Checks the key `once` of a send of `task_name` and makes its digest. Pure.
///
/// Errors: [`SendValidationError::InvalidKey`] for an empty key or one above
/// [`KEY_TEXT_PLAIN_MAXIMUM`] bytes; [`SendValidationError::KeyWindowOutOfRange`]
/// for a keep window that is not a whole number of microseconds or overflows.
fn checked_send_key<'item>(
    task_name: &str,
    once: &'item SendOnce,
) -> Result<CheckedSendKey<'item>, SendValidationError> {
    let plain_len = once.key.len();
    if plain_len == 0 || plain_len > KEY_TEXT_PLAIN_MAXIMUM {
        return Err(SendValidationError::InvalidKey {
            actual_bytes: plain_len,
        });
    }
    let keep = KeyKeepWindow::from_send_once(once).map_err(|err| match err {
        KeyKeepWindowError::MicrosOverflow | KeyKeepWindowError::NotWholeMicroseconds { .. } => {
            SendValidationError::KeyWindowOutOfRange {
                keep_micros: once.keep_micros.unwrap_or(u64::MAX),
            }
        }
    })?;
    Ok(CheckedSendKey {
        text: &once.key,
        digest: task_key_digest(task_name, &once.key),
        keep,
    })
}

/// The stored form of the checked key `key` of item `item_index`: its text
/// encoded with the run `task_run_id` as codec root.
///
/// Errors: [`SendValidationError::InvalidKey`] for an encoded text above
/// [`KEY_TEXT_STORED_MAXIMUM`]; [`SendValidationError::ValueCodecRefused`] for a
/// codec that refuses it.
fn encoded_send_key(
    config: &PrepareSendConfig<'_>,
    item_index: usize,
    key: CheckedSendKey<'_>,
    task_run_id: Uuid,
) -> Result<PreparedOnceKey, SendValidationError> {
    let key_ctx = CodecContext::new(CodecRole::KeyText, value_tree_root(None, None, task_run_id));
    let encoded_key_text = encode_stored_bytes(
        config.codec,
        key.text.as_bytes(),
        &key_ctx,
        Some(KEY_TEXT_STORED_MAXIMUM),
    )
    .map_err(|err| match err {
        ValueCodecError::KeyTextTooLong { actual, .. } => SendValidationError::InvalidKey {
            actual_bytes: actual,
        },
        other @ (ValueCodecError::StoredSizeExceeded { .. }
        | ValueCodecError::RecordedValueTooLarge { .. }
        | ValueCodecError::CodecPanicked { .. }
        | ValueCodecError::CodecReturnedFailure { .. }
        | ValueCodecError::CodecMissingForEncodedValue { .. }
        | ValueCodecError::MalformedHeader { .. }
        | ValueCodecError::Erased(_)) => SendValidationError::ValueCodecRefused {
            item_index,
            source: other,
        },
    })?;
    Ok(PreparedOnceKey {
        key_digest: key.digest,
        encoded_key_text,
        keep_micros: key.keep.micros_as_i64(),
    })
}

fn prepare_single_item(
    item: &TaskSendItem,
    item_index: usize,
    config: &PrepareSendConfig<'_>,
) -> Result<PreparedTaskSend, SendValidationError> {
    if item.task_name.is_empty() || item.task_name.len() > DEFINITION_NAME_MAX_BYTES {
        return Err(SendValidationError::InvalidTaskName {
            name: item.task_name.clone(),
        });
    }
    if let Some(queue) = &item.queue_override {
        if queue.is_empty() || queue.len() > QUEUE_NAME_MAX_BYTES {
            return Err(SendValidationError::InvalidQueueName {
                name: queue.clone(),
            });
        }
    }
    if !(1..=100).contains(&item.priority) {
        return Err(SendValidationError::PriorityOutOfRange {
            priority: item.priority,
        });
    }
    if !(i16::try_from(MAX_ATTEMPTS_MIN).unwrap_or(1)
        ..=i16::try_from(MAX_ATTEMPTS_MAX).unwrap_or(i16::MAX))
        .contains(&item.max_attempts)
    {
        return Err(SendValidationError::MaxAttemptsOutOfRange {
            max_attempts: item.max_attempts,
        });
    }
    if item.retention_class_id <= 0 {
        return Err(SendValidationError::InvalidRetentionClassId {
            retention_class_id: item.retention_class_id,
        });
    }

    // Validate relative delay fits signed duration arithmetic (no artificial upper cap).
    if let TaskSendDue::AfterDelay(delay) = item.due {
        if chrono::Duration::from_std(delay).is_err() {
            return Err(SendValidationError::DueTimeOverMaximum {
                delay_secs: delay.as_secs(),
            });
        }
    }

    // Validate deadline ordering when decidable without database clock.
    if let Some(deadline) = item.deadline {
        match deadline {
            TaskSendDeadline::AfterDue { duration, .. } => {
                if duration.is_zero() {
                    return Err(SendValidationError::DeadlineNotAfterDueTime);
                }
            }
            TaskSendDeadline::At { instant, .. } => {
                if let TaskSendDue::At(due_at) = item.due {
                    if instant <= due_at {
                        return Err(SendValidationError::DeadlineNotAfterDueTime);
                    }
                }
            }
        }
    }

    // Validate trace carrier byte ceiling (<= 4,096 bytes).
    if let Some(trace) = &item.trace {
        if trace.trace_carrier.len() > TRACE_CARRIER_MAXIMUM {
            return Err(SendValidationError::TraceCarrierTooLarge {
                actual_bytes: trace.trace_carrier.len(),
                limit_bytes: TRACE_CARRIER_MAXIMUM,
            });
        }
    }

    let given_run_id = match item.task_run_id {
        Some(id) if is_client_uuid7(id) => Some(id),
        Some(id) => return Err(SendValidationError::InvalidTaskRunId { id }),
        None => None,
    };
    // The key is checked and digested before the run id: its digest places a
    // new run id in the group of the key. A given run id stays as it is.
    let key = match &item.once {
        None => None,
        Some(once) => Some(checked_send_key(&item.task_name, once)?),
    };
    let task_run_id = match given_run_id {
        Some(id) => id,
        None => mint_task_id_placed(IdPlacement::of_key(key.as_ref().map(|key| key.digest)))?,
    };
    let sent_at = item
        .sent_at
        .or_else(|| uuid7_birth_at(task_run_id))
        .unwrap_or_else(Utc::now);

    // 1. Compute request digest strictly on PLAIN canonical bytes BEFORE ValueCodec!
    let options_fp = encode_send_options_fingerprint(item);
    let request_digest = task_request_digest(&item.task_name, &item.plain_input, &options_fp);

    // 2. Encode the checked key text: its codec root is the run id.
    let once = match key {
        None => None,
        Some(key) => Some(encoded_send_key(config, item_index, key, task_run_id)?),
    };

    // 3. Encode input bytes through ValueCodec with role Input and effective stored limit.
    let effective_limit = config.stored_value_limit.min(STORED_VALUE_MAXIMUM);
    let input_ctx = CodecContext::new(CodecRole::Input, value_tree_root(None, None, task_run_id));
    let encoded_input = encode_stored_bytes(
        config.codec,
        &item.plain_input,
        &input_ctx,
        Some(effective_limit),
    )
    .map_err(|err| match err {
        ValueCodecError::StoredSizeExceeded { actual, limit, .. } => {
            SendValidationError::ValueOverRegisteredLimit {
                item_index,
                actual_bytes: actual,
                limit_bytes: limit,
            }
        }
        other @ (ValueCodecError::KeyTextTooLong { .. }
        | ValueCodecError::RecordedValueTooLarge { .. }
        | ValueCodecError::CodecPanicked { .. }
        | ValueCodecError::CodecReturnedFailure { .. }
        | ValueCodecError::CodecMissingForEncodedValue { .. }
        | ValueCodecError::MalformedHeader { .. }
        | ValueCodecError::Erased(_)) => SendValidationError::ValueCodecRefused {
            item_index,
            source: other,
        },
    })?;

    Ok(PreparedTaskSend {
        task_run_id,
        task_name: item.task_name.clone(),
        queue_override: item.queue_override.clone(),
        priority: item.priority,
        max_attempts: item.max_attempts,
        retention_class_id: item.retention_class_id,
        request_digest,
        encoded_input,
        sent_at,
        due: item.due,
        deadline: item.deadline,
        once,
        declared_run_limit: item.declared_run_limit.clone(),
        trace: item.trace.clone(),
    })
}

/// Validate, digest on plain bytes, and codec-encode a single task send.
pub fn prepare_task_send(
    item: &TaskSendItem,
    config: &PrepareSendConfig<'_>,
) -> Result<PreparedTaskSend, SendValidationError> {
    if !config.sends_and_starts_enabled {
        return Err(SendValidationError::SendsAndStartsTurnedOff);
    }
    prepare_single_item(item, 0, config)
}

/// Validate, digest on plain bytes, check duplicate keys and combined payload
/// size, and codec-encode a batch of 1..=[`BATCH_ITEM_MAXIMUM`] task sends.
pub fn prepare_task_send_batch(
    batch: &TaskSendBatch,
    config: &PrepareSendConfig<'_>,
) -> Result<PreparedTaskSendBatch, SendValidationError> {
    if !config.sends_and_starts_enabled {
        return Err(SendValidationError::SendsAndStartsTurnedOff);
    }
    if batch.items.is_empty() {
        return Err(SendValidationError::BatchEmpty);
    }
    if batch.items.len() > BATCH_ITEM_MAXIMUM {
        return Err(SendValidationError::BatchOverMaximum {
            count: batch.items.len(),
            maximum: BATCH_ITEM_MAXIMUM,
        });
    }

    let effective_limit = config.stored_value_limit.min(STORED_VALUE_MAXIMUM);
    let mut prepared = Vec::with_capacity(batch.items.len());
    let mut seen_keys: HashMap<Uuid, usize> = HashMap::new();
    let mut total_stored_bytes: usize = 0;

    for (index, item) in batch.items.iter().enumerate() {
        let ready = prepare_single_item(item, index, config).map_err(|refused| {
            SendValidationError::BatchItemRefused {
                item_index: index,
                source: Box::new(refused),
            }
        })?;
        if let Some(once) = &ready.once {
            if let Some(&first_index) = seen_keys.get(&once.key_digest) {
                return Err(SendValidationError::KeyRepeatedInBatch {
                    first_index,
                    second_index: index,
                    key_digest: once.key_digest,
                });
            }
            seen_keys.insert(once.key_digest, index);
        }
        total_stored_bytes = total_stored_bytes.saturating_add(ready.stored_bytes());
        if total_stored_bytes > effective_limit {
            return Err(SendValidationError::BatchTooLarge {
                total_bytes: total_stored_bytes,
                limit_bytes: effective_limit,
            });
        }
        prepared.push(ready);
    }

    Ok(PreparedTaskSendBatch {
        items: prepared,
        total_stored_bytes,
    })
}

// ---------------------------------------------------------------------------
// Enqueue preparation: the checked facts of a send and their bounds
// ---------------------------------------------------------------------------

/// The smallest integer that task options may hold (`i64::MIN`).
pub const MIN_OPTIONS_INTEGER: i64 = i64::MIN;
/// The largest integer that task options may hold (`u64::MAX`).
pub const MAX_OPTIONS_INTEGER: u64 = u64::MAX;

/// Facts of a task row that a send, a schedule slot or a rerun writes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedEnqueueFacts {
    pub command_fingerprint_version: i16,
    pub command_fingerprint: [u8; 32],
    pub retention_class_key: String,
    pub idempotency_key_digest: Option<[u8; 32]>,
    pub retain_rerun_input: bool,
    pub execution: ExecutionMode,
}

/// Facts of a task node that workflow start stores on the node row, and that the
/// task row minted from the node carries.
///
/// An engine-minted task row has no command fingerprint, no idempotency key and
/// no retained input (`perennial_tasks_command_fingerprint_by_origin`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowTaskFacts {
    pub retention_class_key: String,
    pub execution: ExecutionMode,
}

/// The part of a send that a refusal names (Python's `INVALID_INPUT` and
/// `INVALID_TASK_OPTIONS`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendPart {
    /// The input, and the facts of the call that the input carries: the
    /// start, the sent instant, the idempotency key, the retention class
    /// key and the command fingerprint.
    Input,
    /// The task options.
    TaskOptions,
}

impl SendPart {
    /// The field name in a refusal message: `input` or `task_options`.
    pub const fn field_name(self) -> &'static str {
        match self {
            Self::Input => "input",
            Self::TaskOptions => "task_options",
        }
    }
}

impl std::fmt::Display for SendPart {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.field_name())
    }
}

#[derive(Debug, thiserror::Error)]
pub enum EnqueuePreparationError {
    /// The text breaks the core's strict JSON read rule (`check_json_text`).
    #[error("{field} JSON is refused: {source}")]
    StrictJson {
        field: SendPart,
        source: StrictJsonError,
    },
    #[error("{field} JSON is corrupt: {source}")]
    Json {
        field: SendPart,
        source: serde_json::Error,
    },
    /// The task options hold an integer outside [`MIN_OPTIONS_INTEGER`] to
    /// [`MAX_OPTIONS_INTEGER`]. No count, delay or limit of that size has a
    /// meaning.
    #[error(
        "task_options JSON holds an integer outside {MIN_OPTIONS_INTEGER} to {MAX_OPTIONS_INTEGER}"
    )]
    OptionsIntegerOutOfRange,
    #[error("task_options JSON must encode an object")]
    InvalidTaskOptions,
    #[error("task_options refused: {0}")]
    InvalidExecution(#[from] InvalidExecution),
    #[error("command fingerprint failed: {0}")]
    Fingerprint(#[from] FingerprintError),
    #[error("idempotency key is invalid: {0}")]
    Idempotency(#[from] IdempotencyKeyError),
}

/// Facts of a first-run send.
///
/// `input_json` is the encoded input as one JSON value. Any JSON value that
/// passes the strict read rule is accepted; the text is stored and
/// fingerprinted byte for byte. The task options must fit the class rules
/// (`stored_execution`); a refusal is
/// [`EnqueuePreparationError::InvalidExecution`]. The `timeout_micros` of a
/// shared class is not checked here: a schedule and a rerun take options
/// without one, and only a new send refuses them (`CheckedSend::check`).
#[allow(clippy::too_many_arguments)]
pub fn prepare_enqueue_facts(
    task_name: &str,
    queue_name: &str,
    priority: i32,
    input_json: &str,
    good_until: Option<DateTime<Utc>>,
    enqueue_delay_seconds: Option<i64>,
    task_options_json: Option<&str>,
    retention_class_key: Option<&str>,
    retain_rerun_input: bool,
    idempotency_key: Option<&str>,
) -> Result<PreparedEnqueueFacts, EnqueuePreparationError> {
    prepare_enqueue_facts_with_lineage(
        task_name,
        queue_name,
        priority,
        input_json,
        good_until,
        enqueue_delay_seconds,
        task_options_json,
        retention_class_key,
        retain_rerun_input,
        idempotency_key,
        None,
        None,
    )
}

/// Facts of a send with an optional rerun lineage (source and root together).
#[allow(clippy::too_many_arguments)]
pub(crate) fn prepare_enqueue_facts_with_lineage(
    task_name: &str,
    queue_name: &str,
    priority: i32,
    input_json: &str,
    good_until: Option<DateTime<Utc>>,
    enqueue_delay_seconds: Option<i64>,
    task_options_json: Option<&str>,
    retention_class_key: Option<&str>,
    retain_rerun_input: bool,
    idempotency_key: Option<&str>,
    rerun_of_task_id: Option<Uuid>,
    rerun_root_task_id: Option<Uuid>,
) -> Result<PreparedEnqueueFacts, EnqueuePreparationError> {
    check_input(input_json)?;
    let options = parse_optional_object(task_options_json)?;
    let execution = stored_execution(options.as_ref())?;
    let retention_class_key = resolve_retention_class_key(retention_class_key).to_owned();
    // The version-1 command fingerprint keeps Python's field list. The one
    // input text takes the keyword slot and the positional slot is null: the
    // field values a Python send fingerprints for its keyword input. Streamed
    // directly into SHA-256 without copying `input_json` or building a JSON DOM.
    let command_fingerprint = fingerprint_enqueue_command_v1(
        task_name,
        queue_name,
        priority,
        None,
        Some(input_json),
        good_until,
        enqueue_delay_seconds,
        task_options_json,
        &retention_class_key,
        retain_rerun_input,
        rerun_of_task_id,
        rerun_root_task_id,
    )?;
    let idempotency_key_digest = idempotency_key
        .map(|key| ScopedIdempotencyKey::new(task_name, key).map(|scoped| scoped.digest()))
        .transpose()?;

    Ok(PreparedEnqueueFacts {
        command_fingerprint_version: COMMAND_FINGERPRINT_VERSION,
        command_fingerprint,
        retention_class_key,
        idempotency_key_digest,
        retain_rerun_input,
        execution,
    })
}

/// Facts of a task node and of the task row that the engine mints from it.
///
/// A workflow start is a new send of its task nodes: the options must fit
/// the class rules (`stored_execution`), and a shared class needs a
/// `timeout_micros` (`check_shared_timeout`), absent and `null` refused. A
/// refusal is [`EnqueuePreparationError::InvalidExecution`]. Does no I/O.
pub fn prepare_workflow_task_facts(
    input_json: &str,
    task_options_json: Option<&str>,
    retention_class_key: Option<&str>,
) -> Result<WorkflowTaskFacts, EnqueuePreparationError> {
    check_input(input_json)?;
    let options = parse_optional_object(task_options_json)?;
    let execution = stored_execution(options.as_ref())?;
    check_shared_timeout(
        execution,
        options
            .as_ref()
            .and_then(|object| object.get("timeout_micros")),
    )?;
    Ok(WorkflowTaskFacts {
        retention_class_key: resolve_retention_class_key(retention_class_key).to_owned(),
        execution,
    })
}

/// Refuse input text that breaks the strict read rule, so a refused text
/// never reaches storage. The text is stored as written, so integers keep
/// every digit.
fn check_input(input_json: &str) -> Result<(), EnqueuePreparationError> {
    check_json_text(input_json).map_err(|source| EnqueuePreparationError::StrictJson {
        field: SendPart::Input,
        source,
    })
}

/// The task options as a JSON object, read with the strict rule; `None`
/// for no options or `null`. Refusals, in this order: text that breaks the
/// strict read rule; an integer outside [`MIN_OPTIONS_INTEGER`] to
/// [`MAX_OPTIONS_INTEGER`] (Python's send checks the same range after its
/// parse); text that does not decode; a value that is not an object.
pub(crate) fn parse_optional_object(
    value: Option<&str>,
) -> Result<Option<Map<String, Value>>, EnqueuePreparationError> {
    let Some(value) = value else {
        return Ok(None);
    };
    check_json_text(value).map_err(|source| EnqueuePreparationError::StrictJson {
        field: SendPart::TaskOptions,
        source,
    })?;
    // Checked before the decode, which without `arbitrary-precision` rounds an
    // integer outside this range or refuses it with a serde_json error.
    if holds_integer_out_of_range(value) {
        return Err(EnqueuePreparationError::OptionsIntegerOutOfRange);
    }
    // `check_json_text` above already validated strict JSON and bounded depth,
    // so decode directly with serde_json's recursion limit disabled without
    // running a second strict-read pass.
    let mut deserializer = serde_json::Deserializer::from_str(value);
    deserializer.disable_recursion_limit();
    let parsed = Value::deserialize(&mut deserializer).and_then(|val| {
        deserializer.end()?;
        Ok(val)
    });
    let parsed: Value = parsed.map_err(|source| EnqueuePreparationError::Json {
        field: SendPart::TaskOptions,
        source,
    })?;
    match parsed {
        Value::Object(object) => Ok(Some(object)),
        Value::Null => Ok(None),
        Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Array(_) => {
            Err(EnqueuePreparationError::InvalidTaskOptions)
        }
    }
}

/// Whether a JSON text holds an integer literal outside
/// [`MIN_OPTIONS_INTEGER`] to [`MAX_OPTIONS_INTEGER`]. A number with a
/// fraction or an exponent is a float, not an integer.
///
/// Precondition: the text passed the strict read rule, so it is one JSON
/// value and a number token starts only where this scan looks for one. Each
/// step moves forward, so the scan ends within the text. Pure.
fn holds_integer_out_of_range(text: &str) -> bool {
    let bytes = text.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'"' => index = end_of_string(bytes, index),
            b'-' | b'0'..=b'9' => {
                let start = index;
                index = end_of_number(bytes, index);
                let lexeme = &text[start..index];
                let is_integer = !lexeme.contains(['.', 'e', 'E']);
                let in_range = lexeme.parse::<i64>().is_ok() || lexeme.parse::<u64>().is_ok();
                if is_integer && !in_range {
                    return true;
                }
            }
            _ => index += 1,
        }
    }
    false
}

pub(crate) mod resolve;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_integer_is_kept_in_input_and_refused_in_options() {
        // The input is stored as written, so every digit is kept (Python's
        // limit is 4300 digits). An integer of that size in the options has
        // no meaning, so the send refuses it, with or without
        // `arbitrary-precision`.
        let big = "123456789012345678901234567890";
        let input = format!("{{\"k\":{big}}}");
        prepare_enqueue_facts(
            "task",
            "default",
            50,
            &input,
            None,
            None,
            Some("{}"),
            Some("standard_30d"),
            true,
            None,
        )
        .expect("a long integer in the input is stored as written");
        let options = format!("{{\"k\":{big}}}");
        let error = prepare_enqueue_facts(
            "task",
            "default",
            50,
            "{}",
            None,
            None,
            Some(&options),
            Some("standard_30d"),
            true,
            None,
        )
        .expect_err("an integer outside the options range must be refused");
        assert!(
            matches!(error, EnqueuePreparationError::OptionsIntegerOutOfRange),
            "{error}"
        );
        assert_eq!(
            error.to_string(),
            "task_options JSON holds an integer outside -9223372036854775808 to \
             18446744073709551615"
        );
    }

    /// The range is `i64::MIN` to `u64::MAX`, at any depth; a float, and an
    /// integer in a string, are not judged. An integer of 400 digits is the
    /// named refusal, not a decode error.
    #[test]
    fn the_options_integer_range_is_i64_min_to_u64_max() {
        let accepted = [
            r#"{"retry_policy":{"max_retries":1,"intervals_micros":[1000000],"max_delay_micros":18446744073709551615,"retry_for":["X"]}}"#,
            r#"{"a":[-9223372036854775808,18446744073709551615,-0]}"#,
            r#"{"a":1.8446744073709551616e19,"b":-1e300,"c":0.5}"#,
            r#"{"123456789012345678901234567890":"123456789012345678901234567890"}"#,
            r#"{"a":"escaped quote \" then 123456789012345678901234567890"}"#,
        ];
        for options in accepted {
            assert!(parse_optional_object(Some(options)).is_ok(), "{options}");
        }
        let long = "9".repeat(400);
        let refused = [
            r#"{"retry_policy":{"max_retries":1,"intervals_micros":[1000000],"max_delay_micros":18446744073709551616,"retry_for":["X"]}}"#.to_owned(),
            r#"{"a":[1,{"b":-9223372036854775809}]}"#.to_owned(),
            format!(r#"{{"k":{long}}}"#),
            "18446744073709551616".to_owned(),
        ];
        for options in &refused {
            assert!(
                matches!(
                    parse_optional_object(Some(options.as_str())),
                    Err(EnqueuePreparationError::OptionsIntegerOutOfRange)
                ),
                "{options}"
            );
        }
    }

    /// A text that breaks the strict read rule is refused as such before
    /// its integers are judged.
    #[test]
    fn the_strict_read_rule_comes_before_the_integer_range() {
        let options = r#"{"a":18446744073709551616,"a":1}"#;
        assert!(matches!(
            parse_optional_object(Some(options)),
            Err(EnqueuePreparationError::StrictJson {
                field: SendPart::TaskOptions,
                ..
            })
        ));
    }

    #[test]
    fn ordinary_facts_pin_fingerprint_key_class_and_forever() {
        let keyed = prepare_enqueue_facts(
            "task",
            "default",
            50,
            "{\"z\":1}",
            None,
            None,
            Some("{}"),
            Some("standard_30d"),
            true,
            Some("request-1"),
        )
        .unwrap();
        assert_eq!(keyed.command_fingerprint_version, 1);
        assert_eq!(keyed.retention_class_key, "standard_30d");
        assert_eq!(keyed.command_fingerprint.len(), 32);
        assert!(keyed.idempotency_key_digest.is_some());
        assert!(keyed.retain_rerun_input);
        assert_eq!(keyed.execution, ExecutionMode::Isolated);

        let forever = prepare_enqueue_facts(
            "task", "default", 50, "null", None, None, None, None, false, None,
        )
        .unwrap();
        assert_eq!(forever.retention_class_key, "forever");
        assert!(!forever.retain_rerun_input);
    }

    #[test]
    fn input_text_that_breaks_the_strict_read_rule_is_refused() {
        for input in ["", "{", "[1] [2]", "NaN", "{\"a\":1,\"a\":2}", "[1e400]"] {
            let error = prepare_enqueue_facts(
                "task", "default", 50, input, None, None, None, None, false, None,
            )
            .expect_err("refused input text must not reach storage");
            assert!(
                matches!(
                    error,
                    EnqueuePreparationError::StrictJson {
                        field: SendPart::Input,
                        ..
                    }
                ),
                "{input:?}: {error}"
            );
        }
    }

    #[test]
    fn task_options_that_break_the_strict_read_rule_are_refused() {
        let error = prepare_enqueue_facts(
            "task",
            "default",
            50,
            "{}",
            None,
            None,
            Some("{\"execution\":\"ISOLATED\",\"execution\":\"SHARED_THREAD\"}"),
            None,
            false,
            None,
        )
        .expect_err("a repeated options key must be refused");
        assert!(matches!(
            error,
            EnqueuePreparationError::StrictJson {
                field: SendPart::TaskOptions,
                ..
            }
        ));
    }

    /// Python `test_broker_postgres.py::TestEnqueueAsync::test_empty_task_options_text_is_refused`:
    /// an empty options text is not JSON and is not "no options": the send
    /// refuses it before any statement.
    #[test]
    fn an_empty_task_options_text_is_refused() {
        let error = prepare_enqueue_facts(
            "task",
            "default",
            50,
            "{}",
            None,
            None,
            Some(""),
            None,
            false,
            None,
        )
        .expect_err("an empty options text must not reach storage");
        assert!(
            matches!(
                error,
                EnqueuePreparationError::StrictJson {
                    field: SendPart::TaskOptions,
                    ..
                }
            ),
            "{error}"
        );
    }

    #[test]
    fn null_and_empty_object_inputs_fingerprint_differently() {
        let null_input = prepare_enqueue_facts(
            "task", "default", 50, "null", None, None, None, None, false, None,
        )
        .unwrap();
        let empty_object = prepare_enqueue_facts(
            "task", "default", 50, "{}", None, None, None, None, false, None,
        )
        .unwrap();
        assert_ne!(
            null_input.command_fingerprint,
            empty_object.command_fingerprint
        );
    }

    #[test]
    fn workflow_facts_carry_class_and_execution() {
        let facts = prepare_workflow_task_facts(
            "[1]",
            Some("{\"execution\":\"SHARED_THREAD\",\"timeout_micros\":5000}"),
            Some("standard_7d"),
        )
        .unwrap();
        assert_eq!(facts.retention_class_key, "standard_7d");
        assert_eq!(facts.execution, ExecutionMode::SharedThread);
    }

    #[test]
    fn a_workflow_node_of_a_shared_class_without_a_timeout_is_refused() {
        for options in [
            "{\"execution\":\"SHARED_ASYNC\",\"cancel_grace_micros\":1000}",
            "{\"execution\":\"SHARED_ASYNC\",\"cancel_grace_micros\":1000,\"timeout_micros\":null}",
            "{\"execution\":\"SHARED_THREAD\"}",
            "{\"execution\":\"SHARED_THREAD\",\"timeout_micros\":null}",
        ] {
            let error = prepare_workflow_task_facts("[1]", Some(options), None)
                .expect_err("a shared class without a timeout must be refused");
            assert!(
                matches!(error, EnqueuePreparationError::InvalidExecution(_)),
                "{options}: {error}"
            );
            assert!(
                error
                    .to_string()
                    .contains("timeout_micros is absent for execution"),
                "{options}: {error}"
            );
        }
    }

    /// A task options text with a key of a length in whole milliseconds is
    /// refused at the send and at the workflow start, never read as
    /// microseconds.
    #[test]
    fn a_task_options_text_with_a_millisecond_key_is_refused() {
        for options in [
            "{\"timeout_ms\":5000}",
            "{\"execution\":\"SHARED_ASYNC\",\"timeout_ms\":5000,\"cancel_grace_micros\":1000000}",
            "{\"cancel_grace_ms\":1000}",
        ] {
            let error = prepare_workflow_task_facts("[1]", Some(options), None)
                .expect_err("an option under the old name is refused");
            assert!(
                matches!(error, EnqueuePreparationError::InvalidExecution(_)),
                "{options}: {error}"
            );
            assert!(
                error.to_string().contains("microseconds"),
                "{options}: {error}"
            );
        }
    }

    #[test]
    fn a_workflow_node_of_the_isolated_class_without_a_timeout_is_accepted() {
        for options in [None, Some("{}"), Some("{\"execution\":\"ISOLATED\"}")] {
            let facts = prepare_workflow_task_facts("[1]", options, None).unwrap();
            assert_eq!(facts.execution, ExecutionMode::Isolated);
        }
    }

    #[test]
    fn an_unknown_execution_class_is_refused() {
        let error = prepare_enqueue_facts(
            "task",
            "default",
            50,
            "{}",
            None,
            None,
            Some("{\"execution\":\"PARALLEL\"}"),
            None,
            false,
            None,
        )
        .expect_err("an unknown execution class must be refused");
        assert!(matches!(
            error,
            EnqueuePreparationError::InvalidExecution(_)
        ));
    }

    struct XorTestCodec(u8);

    impl ValueCodec for XorTestCodec {
        fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
            data.iter().map(|b| b ^ self.0).collect()
        }

        fn decode(&self, data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
            Some(data.iter().map(|b| b ^ self.0).collect())
        }
    }

    #[test]
    fn prepare_task_send_computes_digests_before_value_codec() {
        let mut item = TaskSendItem::new("billing.charge", 1, br#"{"amount":999}"#.to_vec());
        item.once = Some(SendOnce::new("order-123", 0).unwrap());

        let plain_cfg = PrepareSendConfig::default();
        let codec = XorTestCodec(0x5A);
        let custom_cfg = PrepareSendConfig::default().with_codec(&codec);

        let prepared_plain = prepare_task_send(&item, &plain_cfg).unwrap();
        let prepared_custom = prepare_task_send(&item, &custom_cfg).unwrap();

        // Request and key digests are computed on plain bytes before ValueCodec.
        assert_eq!(
            prepared_plain.request_digest,
            prepared_custom.request_digest
        );
        assert_eq!(
            prepared_plain.once.as_ref().unwrap().key_digest,
            prepared_custom.once.as_ref().unwrap().key_digest
        );
        assert_eq!(prepared_plain.once.as_ref().unwrap().keep_micros, Some(0));
        // Encoded wire bytes differ between plain (0x00) and custom (0x01) headers.
        assert_eq!(prepared_plain.encoded_input[0], 0x00);
        assert_eq!(prepared_custom.encoded_input[0], 0x01);
        assert_ne!(prepared_plain.encoded_input, prepared_custom.encoded_input);
        assert_ne!(
            prepared_plain.once.as_ref().unwrap().encoded_key_text,
            prepared_custom.once.as_ref().unwrap().encoded_key_text
        );
    }

    /// The option bytes of a send, written here from their framing: the mark of each option,
    /// then its value, big-endian. They go into the request digest, so another byte turns the
    /// repeat of a stored keyed send into a conflict after a deploy.
    #[test]
    fn each_option_of_a_send_keeps_its_bytes() {
        /// 1_800_000_000_123_456 microseconds.
        const AT: [u8; 8] = [0x00, 0x06, 0x65, 0x17, 0x28, 0x9a, 0x62, 0x40];
        /// 30_000_000 microseconds.
        const HALF_A_MINUTE: [u8; 16] =
            [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x01, 0xc9, 0xc3, 0x80];
        /// 60_000_000 microseconds.
        const A_MINUTE: [u8; 16] = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x03, 0x93, 0x87, 0x00];
        let at = DateTime::<Utc>::from_timestamp_micros(1_800_000_000_123_456).expect("a time");
        // Longer than the place on the stack, so its bytes are on the heap.
        let long_queue = "q".repeat(100);
        let bytes_of = |change: &dyn Fn(&mut TaskSendItem)| {
            let mut item = TaskSendItem::new("orders.charge", 1, br#"{"id":1}"#.to_vec());
            change(&mut item);
            encode_send_options_fingerprint(&item).to_vec()
        };

        assert_eq!(bytes_of(&|_none_given| {}), [0, 0, 0, 0, 0]);
        assert_eq!(
            bytes_of(&|item| item.queue_override = Some("pay".to_owned())),
            [1, 0, 0, 0, 3, b'p', b'a', b'y', 0, 0, 0, 0]
        );
        assert_eq!(
            bytes_of(&|item| item.queue_override = Some(long_queue.clone())),
            [&[1, 0, 0, 0, 100][..], &[b'q'; 100], &[0, 0, 0, 0]].concat()
        );
        assert_eq!(
            bytes_of(&|item| {
                item.priority = 300;
                item.priority_source = OptionSource::Caller;
            }),
            [0, 1, 0x01, 0x2c, 0, 0, 0]
        );
        assert_eq!(
            bytes_of(&|item| {
                item.retention_class_id = 7;
                item.retention_source = OptionSource::Caller;
            }),
            [0, 0, 1, 0, 7, 0, 0]
        );
        assert_eq!(
            bytes_of(&|item| item.due = TaskSendDue::At(at)),
            [&[0, 0, 0, 1][..], &AT, &[0]].concat()
        );
        assert_eq!(
            bytes_of(&|item| item.due = TaskSendDue::AfterDelay(Duration::from_secs(30))),
            [&[0, 0, 0, 2][..], &HALF_A_MINUTE, &[0]].concat()
        );
        assert_eq!(
            bytes_of(&|item| {
                item.deadline = Some(TaskSendDeadline::At {
                    instant: at,
                    scope: DeadlineScope::BeforeFirstAttempt,
                });
            }),
            [&[0, 0, 0, 0, 1, 0, 1][..], &AT].concat()
        );
        assert_eq!(
            bytes_of(&|item| {
                item.deadline = Some(TaskSendDeadline::AfterDue {
                    duration: Duration::from_secs(60),
                    scope: DeadlineScope::BeforeEveryAttempt,
                });
            }),
            [&[0, 0, 0, 0, 2, 0, 2][..], &A_MINUTE].concat()
        );
    }

    #[test]
    fn send_options_fingerprint_makes_zero_heap_allocs_for_normal_queue_names() {
        use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;

        let mut item = TaskSendItem::new("orders.charge", 1, br#"{"id":1}"#.to_vec());
        item.queue_override = Some("payments".to_owned());
        item.due = TaskSendDue::AfterDelay(Duration::from_secs(30));

        let before = alloc_count_of_this_thread();
        let fp = encode_send_options_fingerprint(&item);
        let allocs = alloc_count_of_this_thread() - before;
        assert_eq!(
            allocs, 0,
            "encode_send_options_fingerprint must use stack storage with 0 heap allocs, got {allocs}"
        );
        assert!(!fp.is_empty());
    }

    /// Keys and their groups, computed outside this crate from the framing of
    /// `digest_plain_bytes` (SHA-256 with Python's `hashlib`; the digest of
    /// "inv-42" is the one that `keys.rs` pins): bits 50 to 61 of the first 16
    /// bytes of the digest.
    const TASK_KEY_GROUPS: [(&str, &str, u16); 5] = [
        ("billing.charge", "inv-42", 623),
        ("billing.charge", "inv-43", 1_021),
        ("billing.charge", "order-1", 723),
        ("billing.charge", "tenant-7:invoice-9", 2_640),
        ("billing.charge", "k\u{e9}y-\u{fc}", 3_802),
    ];

    fn keyed_send(task: &str, key: &str) -> TaskSendItem {
        let mut item = TaskSendItem::new(task, 1, b"{}".to_vec());
        item.once = Some(SendOnce::forever(key).expect("a key"));
        item
    }

    use crate::history::identity::placement_group::PlacementGroup;
    use crate::history::identity::uuid7::mint_task_id_at_placed;

    fn group_number(id: Uuid) -> u16 {
        PlacementGroup::of_id(id).number()
    }

    #[test]
    fn a_keyed_send_mints_its_run_id_in_the_group_of_its_key() {
        let config = PrepareSendConfig::default();
        for (task, key, group) in TASK_KEY_GROUPS {
            let first = prepare_task_send(&keyed_send(task, key), &config).expect("a send");
            let again = prepare_task_send(&keyed_send(task, key), &config).expect("a send");
            assert_ne!(first.task_run_id, again.task_run_id, "two mints, two ids");
            for prepared in [&first, &again] {
                assert_eq!(
                    group_number(prepared.task_run_id),
                    group,
                    "the run id of key {key}"
                );
                let digest = prepared.once.as_ref().expect("a key").key_digest;
                assert_eq!(group_number(digest), group, "the digest of key {key}");
            }
        }
        let batch = TaskSendBatch::new(
            TASK_KEY_GROUPS
                .iter()
                .map(|(task, key, _)| keyed_send(task, key))
                .collect(),
        );
        let prepared = prepare_task_send_batch(&batch, &config).expect("a batch");
        let groups: Vec<u16> = prepared
            .items
            .iter()
            .map(|item| group_number(item.task_run_id))
            .collect();
        let expected: Vec<u16> = TASK_KEY_GROUPS.iter().map(|(_, _, group)| *group).collect();
        assert_eq!(
            groups, expected,
            "each item of a batch in the group of its own key"
        );
    }

    #[test]
    fn a_keyed_send_keeps_a_given_run_id_and_a_send_with_no_key_takes_any_group() {
        let config = PrepareSendConfig::default();
        let given =
            mint_task_id_at_placed(1_796_688_123_456, IdPlacement::AnyGroup).expect("an id");
        let mut item = keyed_send("billing.charge", "inv-42");
        item.task_run_id = Some(given);
        let prepared = prepare_task_send(&item, &config).expect("a send");
        assert_eq!(prepared.task_run_id, given, "a given run id stays as it is");

        let mut not_a_client_id = keyed_send("billing.charge", "inv-42");
        not_a_client_id.task_run_id = Some(Uuid::from_u128(1));
        assert!(matches!(
            prepare_task_send(&not_a_client_id, &config),
            Err(SendValidationError::InvalidTaskRunId { .. })
        ));

        let unkeyed = TaskSendItem::new("billing.charge", 1, b"{}".to_vec());
        let prepared = prepare_task_send(&unkeyed, &config).expect("a send");
        assert!(is_client_uuid7(prepared.task_run_id));
    }

    #[test]
    fn a_refused_key_refuses_the_send_before_an_id_is_made() {
        let config = PrepareSendConfig::default();
        let mut empty = keyed_send("billing.charge", "inv-42");
        empty.once = Some(SendOnce {
            key: String::new(),
            keep_micros: None,
        });
        assert!(matches!(
            prepare_task_send(&empty, &config),
            Err(SendValidationError::InvalidKey { actual_bytes: 0 })
        ));
    }
}
