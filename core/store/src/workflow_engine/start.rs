//! Root workflow start and start-batch preparation, validation, pre-codec
//! digest derivation, and `ValueCodec` framing.
//!
//! Mirrors `core/store/src/history/enqueue.rs`:
//! - All digests (`request_digest`, `key_digest`) are computed strictly on plain
//!   canonical bytes BEFORE [`ValueCodec`] encoding.
//! - User payloads never pass through `serde_json::Value`.
//! - Supports `Once(key, keep >= 0)` and `Once.forever(key)` (`keep_micros = None`).
//! - Enforces `1..=1,000` batch size, intra-batch key uniqueness, and cluster
//!   stored-value bounds.

use std::collections::HashMap;
use std::time::Duration;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::history::enqueue::{DeclaredRunLimitBinding, OptionSource};
use crate::history::identity::keys::workflow_key_digest;
use crate::history::identity::placement_group::IdPlacement;
use crate::history::identity::uuid7::{
    is_client_uuid7, mint_workflow_id_placed, uuid7_birth_at, Uuid7Error,
};
use crate::workflow_engine::start_fingerprint::compute_workflow_start_digest;
use perennial_core_model::catalog::{DeployCode, InvalidCallCode};
use perennial_core_model::core::defaults::{
    BATCH_ITEM_MAXIMUM, DEFAULT_STORED_VALUE_LIMIT_BYTES, DEFINITION_NAME_MAX_BYTES,
    KEY_TEXT_PLAIN_MAXIMUM, KEY_TEXT_STORED_MAXIMUM, STORED_VALUE_MAXIMUM, TRACE_CARRIER_MAXIMUM,
};
use perennial_core_model::core::keys::key_horizon::{KeyKeepWindow, KeyKeepWindowError};
use perennial_core_model::core::keys::PreparedOnceKey;
use perennial_core_model::core::task::SendOnce;
use perennial_core_model::core::value_codec::{
    encode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec, ValueCodecError,
};
use perennial_core_model::core::workflow::definition::{
    MAX_WAKE_UP_PRIORITY, MAX_WORKFLOW_VERSION, MIN_WAKE_UP_PRIORITY, MIN_WORKFLOW_VERSION,
};

/// When a workflow run's first wake-up becomes due.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkflowStartDue {
    /// Claimable from the time of the call on the database clock.
    Immediate,
    /// Claimable at an explicit UTC timestamp.
    At(DateTime<Utc>),
    /// Claimable after a non-negative delay from the time of the call on the
    /// database clock.
    AfterDelay(Duration),
}

/// The deadline that a start names (strictly after `due_at`). A named
/// deadline is the run's deadline, earlier or later than the version's run
/// deadline; with none named, the run takes the version's. `NoDeadline` is
/// the caller's choice of no deadline: the run has none, also when its
/// version declares one.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum WorkflowStartDeadline {
    /// The run deadline of the started version (its row): its due time plus
    /// the version's length, or no deadline.
    #[default]
    OfVersion,
    /// Absolute UTC instant (`must be strictly after effective due_at`).
    At(DateTime<Utc>),
    /// Positive duration after the resolved `due_at`, computed on the database clock.
    AfterDue(Duration),
    /// The run has no deadline, whatever its version declares.
    NoDeadline,
}

/// The deadline that the start of a child workflow run names: the rule of
/// [`WorkflowStartDeadline`], but it names no instant. The code of the parent
/// chooses the deadline, and a retry or a wait for a place can start the child
/// later than an instant that the code names.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ChildRunDeadline {
    /// The run deadline of the child version.
    #[default]
    OfVersion,
    /// Positive duration after the due time of the child.
    AfterDue(Duration),
    /// The child has no deadline, whatever its version declares.
    NoDeadline,
}

/// Producer trace context attached to a root workflow start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowStartTrace {
    pub trace_id: Uuid,
    pub trace_carrier: String,
}

/// Unvalidated root workflow start request supplied at the client boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowStartItem {
    /// Optional client-minted UUIDv7. When `None`, [`prepare_workflow_start`]
    /// mints a process-monotonic UUIDv7.
    pub workflow_run_id: Option<Uuid>,
    pub workflow_name: String,
    /// Explicit registered version (`>= 1`), or `None` to bind the newest
    /// registered version at start time.
    pub version: Option<i16>,
    /// Optional wake-up priority override (`1..=100`); defaults to the
    /// registered version's `wake_up_priority`.
    pub priority_override: Option<i16>,
    pub retention_class_id: i16,
    pub retention_source: OptionSource,
    /// Plain canonical input bytes (before any [`ValueCodec`] framing).
    pub plain_input: Vec<u8>,
    pub due: WorkflowStartDue,
    pub deadline: WorkflowStartDeadline,
    /// Optional `Once(key, keep)` or `Once.forever(key)` idempotency key specification.
    pub once: Option<SendOnce>,
    /// Run limit declared on the caller's workflow definition, if any.
    pub declared_run_limit: Option<DeclaredRunLimitBinding>,
    /// Optional producer trace context (`trace_carrier <= 4,096` UTF-8 bytes).
    pub trace: Option<WorkflowStartTrace>,
    /// Optional explicit start timestamp; defaults to the UUIDv7 birth timestamp.
    pub started_at: Option<DateTime<Utc>>,
}

impl WorkflowStartItem {
    /// Construct a minimal immediate, unkeyed, unlimited root workflow start,
    /// whose caller gave no option.
    pub fn new(
        workflow_name: impl Into<String>,
        version: Option<i16>,
        retention_class_id: i16,
        plain_input: Vec<u8>,
    ) -> Self {
        Self {
            workflow_run_id: None,
            workflow_name: workflow_name.into(),
            version,
            priority_override: None,
            retention_class_id,
            retention_source: OptionSource::Definition,
            plain_input,
            due: WorkflowStartDue::Immediate,
            deadline: WorkflowStartDeadline::OfVersion,
            once: None,
            declared_run_limit: None,
            trace: None,
            started_at: None,
        }
    }
}

/// Unvalidated batch of root workflow start items (`1..=BATCH_ITEM_MAXIMUM`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowStartBatch {
    pub items: Vec<WorkflowStartItem>,
}

impl WorkflowStartBatch {
    pub fn new(items: Vec<WorkflowStartItem>) -> Self {
        Self { items }
    }
}

/// Process-local configuration used when preparing workflow starts prior to DB I/O.
pub struct PrepareWorkflowStartConfig<'a> {
    pub codec: Option<&'a dyn ValueCodec>,
    pub stored_value_limit: usize,
    pub sends_and_starts_enabled: bool,
}

impl Default for PrepareWorkflowStartConfig<'_> {
    fn default() -> Self {
        Self {
            codec: None,
            stored_value_limit: DEFAULT_STORED_VALUE_LIMIT_BYTES as usize,
            sends_and_starts_enabled: true,
        }
    }
}

impl<'a> PrepareWorkflowStartConfig<'a> {
    pub fn with_codec(mut self, codec: &'a dyn ValueCodec) -> Self {
        self.codec = Some(codec);
        self
    }

    pub fn with_stored_value_limit(mut self, limit_bytes: usize) -> Self {
        self.stored_value_limit = limit_bytes;
        self
    }
}

/// Validated, pre-digested, codec-encoded root workflow start ready for the
/// broker start transaction or `OutcomeUnknown` serialization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedWorkflowStart {
    pub workflow_run_id: Uuid,
    pub workflow_name: String,
    pub version: Option<i16>,
    pub priority_override: Option<i16>,
    pub retention_class_id: i16,
    pub request_digest: Uuid,
    pub encoded_input: Vec<u8>,
    pub started_at: DateTime<Utc>,
    pub due: WorkflowStartDue,
    pub deadline: WorkflowStartDeadline,
    pub once: Option<PreparedOnceKey>,
    pub declared_run_limit: Option<DeclaredRunLimitBinding>,
    pub trace: Option<WorkflowStartTrace>,
}

impl PreparedWorkflowStart {
    /// Total encoded user bytes carried by this item (`input` + optional `key_text`).
    pub fn stored_bytes(&self) -> usize {
        self.encoded_input.len()
            + self
                .once
                .as_ref()
                .map_or(0, |key| key.encoded_key_text.len())
    }
}

/// Validated, pre-digested, codec-encoded batch of root workflow starts ready
/// for a single atomic broker transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedWorkflowStartBatch {
    pub items: Vec<PreparedWorkflowStart>,
    pub total_stored_bytes: usize,
}

/// Client-boundary validation failure preparing a workflow start or start batch.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WorkflowStartValidationError {
    #[error("sends and starts are turned off in this process")]
    SendsAndStartsTurnedOff,
    #[error("workflow name {name:?} must be 1..={DEFINITION_NAME_MAX_BYTES} UTF-8 bytes")]
    InvalidWorkflowName { name: String },
    #[error(
        "workflow version {version} is outside {MIN_WORKFLOW_VERSION}..={MAX_WORKFLOW_VERSION}"
    )]
    VersionOutOfRange { version: i16 },
    #[error("priority {priority} is outside {MIN_WAKE_UP_PRIORITY}..={MAX_WAKE_UP_PRIORITY}")]
    PriorityOutOfRange { priority: i16 },
    #[error("retention_class_id {retention_class_id} must be positive")]
    InvalidRetentionClassId { retention_class_id: i16 },
    #[error("client workflow_run_id {id} must be a valid RFC 9562 UUIDv7")]
    InvalidWorkflowRunId { id: Uuid },
    #[error("workflow start batch must contain at least 1 item")]
    BatchEmpty,
    #[error("workflow start batch of {count} items exceeds maximum of {maximum}")]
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
    #[error("deadline must be strictly after due time")]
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
    #[error("failed to mint workflow UUIDv7: {0}")]
    IdGenerationFailed(#[from] Uuid7Error),
    /// The item `item_index` of a batch, from 0, fails the check `source`.
    #[error("item {item_index}: {source}")]
    BatchItemRefused {
        item_index: usize,
        source: Box<WorkflowStartValidationError>,
    },
}

/// The idempotency key of a start after its checks, before the encoding of its
/// text: the digest places the run id, and the encoding needs the run id.
#[derive(Clone, Copy)]
struct CheckedStartKey<'item> {
    text: &'item str,
    digest: Uuid,
    keep: KeyKeepWindow,
}

/// Checks the key `once` of a start of `workflow_name` and makes its digest.
/// Pure.
///
/// Errors: [`WorkflowStartValidationError::InvalidKey`] for an empty key or one
/// above [`KEY_TEXT_PLAIN_MAXIMUM`] bytes;
/// [`WorkflowStartValidationError::KeyWindowOutOfRange`] for a keep window that
/// is not a whole number of microseconds or overflows.
fn checked_start_key<'item>(
    workflow_name: &str,
    once: &'item SendOnce,
) -> Result<CheckedStartKey<'item>, WorkflowStartValidationError> {
    let plain_len = once.key.len();
    if plain_len == 0 || plain_len > KEY_TEXT_PLAIN_MAXIMUM {
        return Err(WorkflowStartValidationError::InvalidKey {
            actual_bytes: plain_len,
        });
    }
    let keep = KeyKeepWindow::from_send_once(once).map_err(|err| match err {
        KeyKeepWindowError::MicrosOverflow | KeyKeepWindowError::NotWholeMicroseconds { .. } => {
            WorkflowStartValidationError::KeyWindowOutOfRange {
                keep_micros: once.keep_micros.unwrap_or(u64::MAX),
            }
        }
    })?;
    Ok(CheckedStartKey {
        text: &once.key,
        digest: workflow_key_digest(workflow_name, &once.key),
        keep,
    })
}

/// The stored form of the checked key `key` of item `item_index`: its text
/// encoded with the run `workflow_run_id` as codec root.
///
/// Errors: [`WorkflowStartValidationError::InvalidKey`] for an encoded text above
/// [`KEY_TEXT_STORED_MAXIMUM`]; [`WorkflowStartValidationError::ValueCodecRefused`]
/// for a codec that refuses it.
fn encoded_start_key(
    config: &PrepareWorkflowStartConfig<'_>,
    item_index: usize,
    key: CheckedStartKey<'_>,
    workflow_run_id: Uuid,
) -> Result<PreparedOnceKey, WorkflowStartValidationError> {
    let key_ctx = CodecContext::new(CodecRole::KeyText, CodecRoot::workflow_run(workflow_run_id));
    let encoded_key_text = encode_stored_bytes(
        config.codec,
        key.text.as_bytes(),
        &key_ctx,
        Some(KEY_TEXT_STORED_MAXIMUM),
    )
    .map_err(|err| match err {
        ValueCodecError::KeyTextTooLong { actual, .. } => {
            WorkflowStartValidationError::InvalidKey {
                actual_bytes: actual,
            }
        }
        other @ (ValueCodecError::StoredSizeExceeded { .. }
        | ValueCodecError::RecordedValueTooLarge { .. }
        | ValueCodecError::CodecPanicked { .. }
        | ValueCodecError::CodecReturnedFailure { .. }
        | ValueCodecError::CodecMissingForEncodedValue { .. }
        | ValueCodecError::MalformedHeader { .. }
        | ValueCodecError::Erased(_)) => WorkflowStartValidationError::ValueCodecRefused {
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
    item: &WorkflowStartItem,
    item_index: usize,
    config: &PrepareWorkflowStartConfig<'_>,
) -> Result<PreparedWorkflowStart, WorkflowStartValidationError> {
    if item.workflow_name.is_empty() || item.workflow_name.len() > DEFINITION_NAME_MAX_BYTES {
        return Err(WorkflowStartValidationError::InvalidWorkflowName {
            name: item.workflow_name.clone(),
        });
    }
    if let Some(version) = item.version {
        if !(MIN_WORKFLOW_VERSION..=MAX_WORKFLOW_VERSION).contains(&version) {
            return Err(WorkflowStartValidationError::VersionOutOfRange { version });
        }
    }
    if let Some(priority) = item.priority_override {
        if !(MIN_WAKE_UP_PRIORITY..=MAX_WAKE_UP_PRIORITY).contains(&priority) {
            return Err(WorkflowStartValidationError::PriorityOutOfRange { priority });
        }
    }
    if item.retention_class_id <= 0 {
        return Err(WorkflowStartValidationError::InvalidRetentionClassId {
            retention_class_id: item.retention_class_id,
        });
    }

    if let WorkflowStartDue::AfterDelay(delay) = item.due {
        if chrono::Duration::from_std(delay).is_err() {
            return Err(WorkflowStartValidationError::DueTimeOverMaximum {
                delay_secs: delay.as_secs(),
            });
        }
    }

    match item.deadline {
        WorkflowStartDeadline::OfVersion | WorkflowStartDeadline::NoDeadline => {}
        WorkflowStartDeadline::AfterDue(duration) => {
            if duration.is_zero() || chrono::Duration::from_std(duration).is_err() {
                return Err(WorkflowStartValidationError::DeadlineNotAfterDueTime);
            }
        }
        WorkflowStartDeadline::At(instant) => {
            if let WorkflowStartDue::At(due_at) = item.due {
                if instant <= due_at {
                    return Err(WorkflowStartValidationError::DeadlineNotAfterDueTime);
                }
            }
        }
    }

    if let Some(trace) = &item.trace {
        if trace.trace_carrier.len() > TRACE_CARRIER_MAXIMUM {
            return Err(WorkflowStartValidationError::TraceCarrierTooLarge {
                actual_bytes: trace.trace_carrier.len(),
                limit_bytes: TRACE_CARRIER_MAXIMUM,
            });
        }
    }

    let given_run_id = match item.workflow_run_id {
        Some(id) if is_client_uuid7(id) => Some(id),
        Some(id) => return Err(WorkflowStartValidationError::InvalidWorkflowRunId { id }),
        None => None,
    };
    // The key is checked and digested before the run id: its digest places a
    // new run id in the group of the key. A given run id stays as it is.
    let key = match &item.once {
        None => None,
        Some(once) => Some(checked_start_key(&item.workflow_name, once)?),
    };
    let workflow_run_id = match given_run_id {
        Some(id) => id,
        None => mint_workflow_id_placed(IdPlacement::of_key(key.as_ref().map(|key| key.digest)))?,
    };
    let started_at = item
        .started_at
        .or_else(|| uuid7_birth_at(workflow_run_id))
        .unwrap_or_else(Utc::now);

    // 1. Compute request digest strictly on PLAIN canonical bytes BEFORE ValueCodec.
    let request_digest = compute_workflow_start_digest(item);

    // 2. Encode the checked key text: its codec root is the run id.
    let once = match key {
        None => None,
        Some(key) => Some(encoded_start_key(config, item_index, key, workflow_run_id)?),
    };

    // 3. Encode input bytes through ValueCodec with role Input and root = workflow_run_id.
    let effective_limit = config.stored_value_limit.min(STORED_VALUE_MAXIMUM);
    let input_ctx = CodecContext::new(CodecRole::Input, CodecRoot::workflow_run(workflow_run_id));
    let encoded_input = encode_stored_bytes(
        config.codec,
        &item.plain_input,
        &input_ctx,
        Some(effective_limit),
    )
    .map_err(|err| match err {
        ValueCodecError::StoredSizeExceeded { actual, limit, .. } => {
            WorkflowStartValidationError::ValueOverRegisteredLimit {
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
        | ValueCodecError::Erased(_)) => WorkflowStartValidationError::ValueCodecRefused {
            item_index,
            source: other,
        },
    })?;

    Ok(PreparedWorkflowStart {
        workflow_run_id,
        workflow_name: item.workflow_name.clone(),
        version: item.version,
        priority_override: item.priority_override,
        retention_class_id: item.retention_class_id,
        request_digest,
        encoded_input,
        started_at,
        due: item.due,
        deadline: item.deadline,
        once,
        declared_run_limit: item.declared_run_limit.clone(),
        trace: item.trace.clone(),
    })
}

/// Validate, pre-digest, and codec-encode a single root workflow start.
pub fn prepare_workflow_start(
    item: &WorkflowStartItem,
    config: &PrepareWorkflowStartConfig<'_>,
) -> Result<PreparedWorkflowStart, WorkflowStartValidationError> {
    if !config.sends_and_starts_enabled {
        return Err(WorkflowStartValidationError::SendsAndStartsTurnedOff);
    }
    prepare_single_item(item, 0, config)
}

/// Validate, pre-digest, and codec-encode a batch of `1..=1,000` root workflow starts.
pub fn prepare_workflow_start_batch(
    batch: &WorkflowStartBatch,
    config: &PrepareWorkflowStartConfig<'_>,
) -> Result<PreparedWorkflowStartBatch, WorkflowStartValidationError> {
    if !config.sends_and_starts_enabled {
        return Err(WorkflowStartValidationError::SendsAndStartsTurnedOff);
    }
    if batch.items.is_empty() {
        return Err(WorkflowStartValidationError::BatchEmpty);
    }
    if batch.items.len() > BATCH_ITEM_MAXIMUM {
        return Err(WorkflowStartValidationError::BatchOverMaximum {
            count: batch.items.len(),
            maximum: BATCH_ITEM_MAXIMUM,
        });
    }

    let effective_limit = config.stored_value_limit.min(STORED_VALUE_MAXIMUM);
    let mut prepared_items = Vec::with_capacity(batch.items.len());
    let mut seen_keys: HashMap<Uuid, usize> = HashMap::new();
    let mut total_stored_bytes: usize = 0;

    for (idx, item) in batch.items.iter().enumerate() {
        let prepared = prepare_single_item(item, idx, config).map_err(|refused| {
            WorkflowStartValidationError::BatchItemRefused {
                item_index: idx,
                source: Box::new(refused),
            }
        })?;
        if let Some(once) = &prepared.once {
            if let Some(&first_index) = seen_keys.get(&once.key_digest) {
                return Err(WorkflowStartValidationError::KeyRepeatedInBatch {
                    first_index,
                    second_index: idx,
                    key_digest: once.key_digest,
                });
            }
            seen_keys.insert(once.key_digest, idx);
        }
        total_stored_bytes = total_stored_bytes.saturating_add(prepared.stored_bytes());
        if total_stored_bytes > effective_limit {
            return Err(WorkflowStartValidationError::BatchTooLarge {
                total_bytes: total_stored_bytes,
                limit_bytes: effective_limit,
            });
        }
        prepared_items.push(prepared);
    }

    Ok(PreparedWorkflowStartBatch {
        items: prepared_items,
        total_stored_bytes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    use perennial_core_model::core::value_codec::decode_stored_bytes;

    struct XorCodec(u8);
    impl ValueCodec for XorCodec {
        fn encode(&self, plain: &[u8], _ctx: &CodecContext) -> Vec<u8> {
            plain.iter().map(|b| b ^ self.0).collect()
        }
        fn decode(&self, stored: &[u8], _ctx: &CodecContext) -> Option<Vec<u8>> {
            Some(stored.iter().map(|b| b ^ self.0).collect())
        }
    }

    #[test]
    fn prepares_single_and_batch_with_pre_codec_digest_and_once_forever() {
        let mut item = WorkflowStartItem::new("wf.order", Some(1), 2, br#"{"x":1}"#.to_vec());
        item.once = Some(SendOnce::forever("order-1").unwrap());

        let plain_cfg = PrepareWorkflowStartConfig::default();
        let p_plain = prepare_workflow_start(&item, &plain_cfg).unwrap();

        let codec = XorCodec(0x5a);
        let codec_cfg = PrepareWorkflowStartConfig::default().with_codec(&codec);
        let p_codec = prepare_workflow_start(&item, &codec_cfg).unwrap();

        // Pre-codec request_digest and key_digest are identical regardless of ValueCodec.
        assert_eq!(p_plain.request_digest, p_codec.request_digest);
        let k_plain = p_plain.once.as_ref().unwrap();
        let k_codec = p_codec.once.as_ref().unwrap();
        assert_eq!(k_plain.key_digest, k_codec.key_digest);
        assert_eq!(k_plain.keep_micros, None);
        assert_eq!(k_codec.keep_micros, None);
        assert_ne!(p_plain.encoded_input, p_codec.encoded_input);

        let ctx = CodecContext::new(
            CodecRole::Input,
            CodecRoot::workflow_run(p_codec.workflow_run_id),
        );
        let decoded = decode_stored_bytes(Some(&codec), &p_codec.encoded_input, &ctx).unwrap();
        assert_eq!(decoded, br#"{"x":1}"#);
    }

    #[test]
    fn accepts_very_long_delay_without_artificial_upper_cap() {
        let mut item = WorkflowStartItem::new("wf.long", Some(1), 1, b"{}".to_vec());
        item.due = WorkflowStartDue::AfterDelay(Duration::from_secs(86_400 * 365 * 5));
        let cfg = PrepareWorkflowStartConfig::default();
        assert!(prepare_workflow_start(&item, &cfg).is_ok());
    }

    use crate::history::identity::placement_group::PlacementGroup;

    /// Keys and their groups, computed outside this crate from the framing of
    /// `digest_plain_bytes` (SHA-256 with Python's `hashlib`): bits 50 to 61 of
    /// the first 16 bytes of the digest.
    const WORKFLOW_KEY_GROUPS: [(&str, &str, u16); 5] = [
        ("checkout.order", "inv-42", 39),
        ("checkout.order", "inv-43", 3_334),
        ("checkout.order", "order-1", 3_969),
        ("checkout.order", "tenant-7:invoice-9", 2_381),
        ("checkout.order", "k\u{e9}y-\u{fc}", 1_587),
    ];

    fn keyed_start(workflow: &str, key: &str) -> WorkflowStartItem {
        let mut item = WorkflowStartItem::new(workflow, Some(1), 2, b"{}".to_vec());
        item.once = Some(SendOnce::forever(key).expect("a key"));
        item
    }

    fn group_number(id: Uuid) -> u16 {
        PlacementGroup::of_id(id).number()
    }

    #[test]
    fn a_keyed_start_mints_its_run_id_in_the_group_of_its_key() {
        let config = PrepareWorkflowStartConfig::default();
        for (workflow, key, group) in WORKFLOW_KEY_GROUPS {
            let first =
                prepare_workflow_start(&keyed_start(workflow, key), &config).expect("a start");
            let again =
                prepare_workflow_start(&keyed_start(workflow, key), &config).expect("a start");
            assert_ne!(
                first.workflow_run_id, again.workflow_run_id,
                "two mints, two ids"
            );
            for prepared in [&first, &again] {
                assert_eq!(
                    group_number(prepared.workflow_run_id),
                    group,
                    "the run id of key {key}"
                );
                let digest = prepared.once.as_ref().expect("a key").key_digest;
                assert_eq!(group_number(digest), group, "the digest of key {key}");
            }
        }
        let batch = WorkflowStartBatch {
            items: WORKFLOW_KEY_GROUPS
                .iter()
                .map(|(workflow, key, _)| keyed_start(workflow, key))
                .collect(),
        };
        let prepared = prepare_workflow_start_batch(&batch, &config).expect("a batch");
        let groups: Vec<u16> = prepared
            .items
            .iter()
            .map(|item| group_number(item.workflow_run_id))
            .collect();
        let expected: Vec<u16> = WORKFLOW_KEY_GROUPS
            .iter()
            .map(|(_, _, group)| *group)
            .collect();
        assert_eq!(
            groups, expected,
            "each item of a batch in the group of its own key"
        );
    }

    #[test]
    fn a_keyed_start_keeps_a_given_run_id() {
        let config = PrepareWorkflowStartConfig::default();
        let given = Uuid::from_u128(0x01a2_52f5_1640_7000_8000_0000_0000_0001);
        let mut item = keyed_start("checkout.order", "inv-42");
        item.workflow_run_id = Some(given);
        let prepared = prepare_workflow_start(&item, &config).expect("a start");
        assert_eq!(
            prepared.workflow_run_id, given,
            "a given run id stays as it is"
        );
    }
}
