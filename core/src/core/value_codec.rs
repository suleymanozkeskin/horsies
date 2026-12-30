//! Stored value codec boundary, one-byte header framing, and pre-codec
//! domain-separated digests.
//!
//! Every user-originated value column stores bytes prefixed with a 1-byte codec
//! header:
//! - [`CODEC_HEADER_PLAIN`] (`0x00`): unencoded canonical bytes (no custom codec
//!   applied). Readable even when a custom [`ValueCodec`] is configured, enabling
//!   rolling transitions from plain to custom encoding.
//! - [`CODEC_HEADER_CUSTOM`] (`0x01`): bytes produced by the configured
//!   [`ValueCodec`]. Decoding without a custom codec refuses with
//!   [`ValueCodecError::CodecMissingForEncodedValue`].
//!
//! Engine paths never decode or compare stored value bytes directly: equality
//! digests are computed on plain canonical bytes via [`digest_plain_bytes`]
//! before codec wrapping.

use std::borrow::Cow;
use std::fmt;
use std::panic::{catch_unwind, AssertUnwindSafe};

use bytes::Bytes;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::core::id_texts::{TaskRunIdText, WorkflowRunIdText};
use crate::refusal::{TaskRunId, WorkflowRunId};

/// Length in bytes of the leading stored-value codec header.
pub const VALUE_CODEC_HEADER_LENGTH: usize = 1;

/// Leading header byte for unencoded canonical bytes.
pub const CODEC_HEADER_PLAIN: u8 = 0x00;

/// Leading header byte for bytes encoded by a custom [`ValueCodec`].
pub const CODEC_HEADER_CUSTOM: u8 = 0x01;

/// Maximum stored byte length for a raw user value column (256 MiB).
use crate::core::defaults::STORED_VALUE_MAXIMUM;

/// Extra byte margin for engine wrapper columns around a stored user value (1 MiB).
pub const STORED_VALUE_WRAPPER_MARGIN: usize = 1_048_576;

/// Maximum stored byte length for engine wrapper columns (`error_data`, envelopes).
pub const STORED_WRAPPER_MAXIMUM: usize = STORED_VALUE_MAXIMUM + STORED_VALUE_WRAPPER_MARGIN;

/// Maximum plain UTF-8 byte length of an idempotency key text.
pub const KEY_TEXT_PLAIN_MAXIMUM: usize = 255;

/// Maximum stored byte length of a codec-wrapped idempotency key text.
pub const KEY_TEXT_STORED_MAXIMUM: usize = 1_024;

/// Maximum plain UTF-8 byte length of a signal match key text.
pub const MATCH_KEY_PLAIN_MAXIMUM: usize = 255;

/// Maximum stored byte length of a codec-wrapped signal match key text.
pub const MATCH_KEY_STORED_MAXIMUM: usize = 1_024;

/// Maximum stored byte length of one attempt output chunk (64 KiB).
pub const OUTPUT_CHUNK_BYTES_MAXIMUM: usize = 65_536;

/// Maximum stored byte length of a workflow recorded value (1 MiB).
pub const RECORDED_VALUE_MAXIMUM: usize = 1_048_576;

/// What a stored value is, for the value codec.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CodecRole {
    Input,
    Output,
    ErrorData,
    SignalPayload,
    Reply,
    PublishedValue,
    RecordedValue,
    OutputChunk,
    StoredScheduleInput,
    KeyText,
    MatchKeyText,
}

impl CodecRole {
    /// Every codec role in declaration order.
    pub const ALL: [Self; 11] = [
        Self::Input,
        Self::Output,
        Self::ErrorData,
        Self::SignalPayload,
        Self::Reply,
        Self::PublishedValue,
        Self::RecordedValue,
        Self::OutputChunk,
        Self::StoredScheduleInput,
        Self::KeyText,
        Self::MatchKeyText,
    ];

    /// Stable SCREAMING_SNAKE_CASE wire text of this role.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Input => "INPUT",
            Self::Output => "OUTPUT",
            Self::ErrorData => "ERROR_DATA",
            Self::SignalPayload => "SIGNAL_PAYLOAD",
            Self::Reply => "REPLY",
            Self::PublishedValue => "PUBLISHED_VALUE",
            Self::RecordedValue => "RECORDED_VALUE",
            Self::OutputChunk => "OUTPUT_CHUNK",
            Self::StoredScheduleInput => "STORED_SCHEDULE_INPUT",
            Self::KeyText => "KEY_TEXT",
            Self::MatchKeyText => "MATCH_KEY_TEXT",
        }
    }

    /// Parse a role from its stable SCREAMING_SNAKE_CASE text.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "INPUT" => Some(Self::Input),
            "OUTPUT" => Some(Self::Output),
            "ERROR_DATA" => Some(Self::ErrorData),
            "SIGNAL_PAYLOAD" => Some(Self::SignalPayload),
            "REPLY" => Some(Self::Reply),
            "PUBLISHED_VALUE" => Some(Self::PublishedValue),
            "RECORDED_VALUE" => Some(Self::RecordedValue),
            "OUTPUT_CHUNK" => Some(Self::OutputChunk),
            "STORED_SCHEDULE_INPUT" => Some(Self::StoredScheduleInput),
            "KEY_TEXT" => Some(Self::KeyText),
            "MATCH_KEY_TEXT" => Some(Self::MatchKeyText),
            _ => None,
        }
    }

    /// Maximum stored byte length (including the 1-byte header) permitted by
    /// the database schema for this role.
    pub const fn max_stored_bytes(self) -> usize {
        match self {
            Self::Input
            | Self::Output
            | Self::SignalPayload
            | Self::PublishedValue
            | Self::StoredScheduleInput => STORED_VALUE_MAXIMUM,
            Self::ErrorData | Self::Reply => STORED_WRAPPER_MAXIMUM,
            Self::RecordedValue => RECORDED_VALUE_MAXIMUM,
            Self::OutputChunk => OUTPUT_CHUNK_BYTES_MAXIMUM + VALUE_CODEC_HEADER_LENGTH,
            Self::KeyText => KEY_TEXT_STORED_MAXIMUM,
            Self::MatchKeyText => MATCH_KEY_STORED_MAXIMUM,
        }
    }

    /// Maximum plain byte length enforced prior to custom encoding, if the role
    /// carries an explicit plain-length ceiling separate from its stored limit.
    pub const fn max_plain_bytes(self) -> Option<usize> {
        match self {
            Self::KeyText => Some(KEY_TEXT_PLAIN_MAXIMUM),
            Self::MatchKeyText => Some(MATCH_KEY_PLAIN_MAXIMUM),
            Self::RecordedValue => Some(RECORDED_VALUE_MAXIMUM - VALUE_CODEC_HEADER_LENGTH),
            Self::Input
            | Self::Output
            | Self::ErrorData
            | Self::SignalPayload
            | Self::Reply
            | Self::PublishedValue
            | Self::OutputChunk
            | Self::StoredScheduleInput => None,
        }
    }
}

impl fmt::Display for CodecRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The root of the tree whose key protects a value. [`CodecRoot::to_text`] is
/// one text form for a codec that derives one key id and does not branch on
/// the kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum CodecRoot {
    /// A task run (or the first task run of a rerun chain).
    TaskRun(TaskRunId),
    /// A root workflow run (owning itself, its child workflows, its steps and
    /// its end hooks).
    WorkflowRun(WorkflowRunId),
    /// The root of a `StoredScheduleInput`: the schedule's id, before any run
    /// exists.
    Schedule(Uuid),
    /// The root of the `SignalPayload` and `MatchKeyText` of a signal or
    /// signal-or-start held in a caller transaction until relay.
    HeldCall(Uuid),
}

impl CodecRoot {
    /// A task run codec root from its raw UUID.
    pub const fn task_run(id: Uuid) -> Self {
        Self::TaskRun(TaskRunId::new(id))
    }

    /// A workflow run codec root from its raw UUID.
    pub const fn workflow_run(id: Uuid) -> Self {
        Self::WorkflowRun(WorkflowRunId::new(id))
    }

    /// The underlying UUID of this root.
    pub const fn uuid(self) -> Uuid {
        match self {
            Self::TaskRun(id) => id.uuid(),
            Self::WorkflowRun(id) => id.uuid(),
            Self::Schedule(id) | Self::HeldCall(id) => id,
        }
    }

    /// One deterministic, kind-separated text form across all four root kinds.
    /// Task runs and workflow runs use their opaque run-id text (`tr_...`,
    /// `wr_...`); schedules and held calls use `sc_<uuid>` and `hc_<uuid>`.
    pub fn to_text(&self) -> String {
        match self {
            Self::TaskRun(id) => TaskRunIdText(id.uuid())
                .to_text()
                .expect("a 16-byte task run id always encodes inside its text bound"),
            Self::WorkflowRun(id) => WorkflowRunIdText(id.uuid())
                .to_text()
                .expect("a 16-byte workflow run id always encodes inside its text bound"),
            Self::Schedule(id) => format!("sc_{id}"),
            Self::HeldCall(id) => format!("hc_{id}"),
        }
    }
}

impl fmt::Display for CodecRoot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_text())
    }
}

/// Context passed to [`ValueCodec`] for one stored value: its role and the
/// root of its tree (or schedule / held call).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CodecContext {
    pub role: CodecRole,
    pub root: CodecRoot,
}

impl CodecContext {
    /// Construct a codec context for `role` and `root`.
    pub const fn new(role: CodecRole, root: CodecRoot) -> Self {
        Self { role, root }
    }
}

/// The codec root of a value that belongs to a run tree: the only rule for
/// it, for every write and every read.
///
/// The root is the first of these that exists:
/// 1. `root_workflow_run_id`: the root workflow run of the tree that owns the
///    run (a task run of a step or a hook, a workflow run of any depth);
/// 2. `rerun_root_task_run_id`: the first task run of the rerun chain of the
///    run;
/// 3. `own_run_id`: the run itself, which is then the root of its own tree.
///
/// The erasure of a run tree destroys the key of this one root. So all values
/// of the tree (inputs, outputs, errors, chunks, published values) become
/// [`ValueErased`] together only when every writer and every reader takes the
/// root from this function. A reader that takes the owning workflow run (a
/// child workflow is not the root) or the run itself cannot decode a value
/// that the tree root encoded, and a writer that does so leaves a value that
/// survives the erasure.
///
/// Pure. It does not check that the arguments belong to one run.
pub const fn value_tree_root(
    root_workflow_run_id: Option<Uuid>,
    rerun_root_task_run_id: Option<Uuid>,
    own_run_id: Uuid,
) -> CodecRoot {
    match (root_workflow_run_id, rerun_root_task_run_id) {
        (Some(root), _) => CodecRoot::WorkflowRun(WorkflowRunId::new(root)),
        (None, Some(chain_root)) => CodecRoot::TaskRun(TaskRunId::new(chain_root)),
        (None, None) => CodecRoot::TaskRun(TaskRunId::new(own_run_id)),
    }
}

/// A value codec (for example encryption or compression).
///
/// `decode` returns `None` when the key for the run tree was destroyed
/// ([`ValueErased`]). Panics in `encode` or `decode` are caught at the engine
/// boundary and reported as [`ValueCodecError::CodecPanicked`].
pub trait ValueCodec: Send + Sync + 'static {
    /// Encode plain canonical bytes into custom-encoded payload bytes (without
    /// the leading 1-byte header).
    fn encode(&self, data: &[u8], context: &CodecContext) -> Vec<u8>;

    /// Decode custom-encoded payload bytes (with the leading 1-byte header
    /// already stripped), returning `None` if the value's key was erased.
    fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>>;

    /// Whether this codec represents the built-in no-op plain mode (`0x00`).
    /// Only [`NoValueCodec`] returns `true`.
    fn is_plain_noop(&self) -> bool {
        false
    }
}

/// Default no-op codec used when no custom [`ValueCodec`] is configured.
///
/// Stored values encoded with `NoValueCodec` carry header [`CODEC_HEADER_PLAIN`]
/// (`0x00`). Attempting to decode a [`CODEC_HEADER_CUSTOM`] (`0x01`) value with
/// `NoValueCodec` returns [`ValueCodecError::CodecMissingForEncodedValue`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NoValueCodec;

impl ValueCodec for NoValueCodec {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
        data.to_vec()
    }

    fn decode(&self, data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        Some(data.to_vec())
    }

    fn is_plain_noop(&self) -> bool {
        true
    }
}

/// Which codec hook panicked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodecOperation {
    Encode,
    Decode,
}

impl fmt::Display for CodecOperation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Encode => f.write_str("encode"),
            Self::Decode => f.write_str("decode"),
        }
    }
}

/// How a custom codec ended with no answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodecCrash {
    /// The codec panicked. The text of the panic is not here: it can hold a
    /// part of the value.
    Panicked,
    /// The codec of a host language raised an exception of the type
    /// `error_type`. The text of the exception is not here: it can hold a part
    /// of the value.
    Raised { error_type: String },
}

impl fmt::Display for CodecCrash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Panicked => f.write_str("panicked"),
            Self::Raised { error_type } => write!(f, "raised {error_type}"),
        }
    }
}

/// The panic payload of a host language whose codec raised an exception
/// ([`std::panic::resume_unwind`]). The refusal of the codec then names the
/// type ([`CodecCrash::Raised`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodecRaised {
    /// The name of the type of the exception.
    pub error_type: String,
}

/// The panic payload of a host language whose codec returned a failure
/// ([`std::panic::resume_unwind`], so no panic hook runs). The refusal of the
/// codec then holds the message ([`ValueCodecError::CodecReturnedFailure`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodecReturnedFailure {
    /// The message that the codec gave.
    pub message: String,
}

/// The stored value was erased: the codec returned `None` during decode because
/// the key for its run tree was destroyed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("stored value for role {role} in run tree {root} was erased")]
pub struct ValueErased {
    pub role: CodecRole,
    pub root: CodecRoot,
}

/// Failure encoding or decoding stored value bytes at the codec boundary.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ValueCodecError {
    /// Encoded bytes (including the 1-byte header) exceeded the stored byte bound.
    #[error("stored {role} value of {actual} bytes exceeds limit of {limit} bytes")]
    StoredSizeExceeded {
        role: CodecRole,
        actual: usize,
        limit: usize,
    },
    /// Key text or match key text exceeded its plain (255) or stored (1024) limit.
    #[error("{role} of {actual} bytes exceeds limit of {limit} bytes")]
    KeyTextTooLong {
        role: CodecRole,
        actual: usize,
        limit: usize,
    },
    /// Recorded value exceeded `RECORDED_VALUE_MAXIMUM`.
    #[error("recorded value of {actual} bytes exceeds limit of {limit} bytes")]
    RecordedValueTooLarge { actual: usize, limit: usize },
    /// Custom codec panicked or raised during encode or decode.
    #[error("value codec {crash} during {operation} for role {role} in run tree {root}")]
    CodecPanicked {
        role: CodecRole,
        root: CodecRoot,
        operation: CodecOperation,
        crash: CodecCrash,
    },
    /// Custom codec returned a failure during encode or decode. The author of
    /// the codec wrote `message` for this refusal.
    #[error(
        "value codec returned a failure during {operation} for role {role} in run tree {root}: \
         {message}"
    )]
    CodecReturnedFailure {
        role: CodecRole,
        root: CodecRoot,
        operation: CodecOperation,
        message: String,
    },
    /// Stored value has custom header `0x01`, but no custom codec is configured.
    #[error(
        "stored {role} value in run tree {root} requires a custom value codec (header 0x01), \
         but none is configured"
    )]
    CodecMissingForEncodedValue { role: CodecRole, root: CodecRoot },
    /// Stored byte slice was empty or carried an unrecognized leading header byte.
    #[error("malformed stored value codec header: {header:?}")]
    MalformedHeader { header: Option<u8> },
    /// Custom codec indicated the value was erased (`decode` returned `None`).
    #[error(transparent)]
    Erased(#[from] ValueErased),
}

/// Where a codec refusal belongs when a call meets it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ValueCodecRefusalClass {
    /// The deployment is not ready: the codec or the registered stored limit
    /// of the app refuses the value.
    Deploy(crate::catalog::DeployCode),
    /// The key for the run tree of the value was destroyed.
    Erased,
    /// A key text or a recorded value is over its bound.
    BoundExceeded,
}

impl ValueCodecError {
    /// Whether the codec of the app failed or is not configured, and not the
    /// value: the same value can pass when the codec works again. Pure.
    pub(crate) const fn is_failure_of_the_codec(&self) -> bool {
        match self {
            Self::CodecPanicked { .. }
            | Self::CodecReturnedFailure { .. }
            | Self::CodecMissingForEncodedValue { .. } => true,
            Self::StoredSizeExceeded { .. }
            | Self::KeyTextTooLong { .. }
            | Self::RecordedValueTooLarge { .. }
            | Self::MalformedHeader { .. }
            | Self::Erased(_) => false,
        }
    }

    /// The class of this refusal. Pure.
    pub(crate) const fn refusal_class(&self) -> ValueCodecRefusalClass {
        match self {
            Self::CodecPanicked { .. }
            | Self::CodecReturnedFailure { .. }
            | Self::CodecMissingForEncodedValue { .. }
            | Self::MalformedHeader { .. } => {
                ValueCodecRefusalClass::Deploy(crate::catalog::DeployCode::ValueCodecRefused)
            }
            Self::StoredSizeExceeded { .. } => {
                ValueCodecRefusalClass::Deploy(crate::catalog::DeployCode::ValueOverRegisteredLimit)
            }
            Self::Erased(_) => ValueCodecRefusalClass::Erased,
            Self::KeyTextTooLong { .. } | Self::RecordedValueTooLarge { .. } => {
                ValueCodecRefusalClass::BoundExceeded
            }
        }
    }
}

/// The plain bytes of one value in their plain stored form: the header byte
/// [`CODEC_HEADER_PLAIN`], then the value, in one buffer. Without a custom
/// codec the stored form is these bytes, so a write borrows them and copies
/// nothing. A clone shares the buffer.
#[derive(Clone, PartialEq, Eq)]
pub struct PlainStoredValue(Bytes);

/// The bytes are not a plain stored form: they are empty, or their first byte
/// is not [`CODEC_HEADER_PLAIN`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the bytes of a plain stored value start with {header:?}, not with the plain header byte")]
pub struct NotAPlainStoredValue {
    pub header: Option<u8>,
}

impl PlainStoredValue {
    /// The plain stored form of `plain`. Copies `plain` once.
    pub fn of_plain(plain: &[u8]) -> Self {
        let mut stored = Vec::with_capacity(VALUE_CODEC_HEADER_LENGTH.saturating_add(plain.len()));
        stored.push(CODEC_HEADER_PLAIN);
        stored.extend_from_slice(plain);
        Self(Bytes::from(stored))
    }

    /// The value whose plain stored form is `stored`. Copies nothing.
    ///
    /// Errors: [`NotAPlainStoredValue`] when `stored` has no plain header byte.
    pub fn of_stored(stored: Vec<u8>) -> Result<Self, NotAPlainStoredValue> {
        match stored.first() {
            Some(&CODEC_HEADER_PLAIN) => Ok(Self(Bytes::from(stored))),
            other => Err(NotAPlainStoredValue {
                header: other.copied(),
            }),
        }
    }

    /// The value, without the header byte.
    pub fn plain(&self) -> &[u8] {
        &self.0[VALUE_CODEC_HEADER_LENGTH..]
    }

    /// The header byte and the value.
    pub fn stored(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Debug for PlainStoredValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("PlainStoredValue")
            .field(&self.plain())
            .finish()
    }
}

/// The stored form of `value` for `context`: borrowed from `value` without a
/// custom codec, else the new bytes of the codec.
///
/// Errors: those of [`encode_stored_bytes`].
pub(crate) fn encode_plain_stored<'value>(
    codec: Option<&dyn ValueCodec>,
    value: &'value PlainStoredValue,
    context: &CodecContext,
    stored_limit: Option<usize>,
) -> Result<Cow<'value, [u8]>, ValueCodecError> {
    match codec.filter(|codec| !codec.is_plain_noop()) {
        Some(custom) => {
            encode_stored_bytes(Some(custom), value.plain(), context, stored_limit).map(Cow::Owned)
        }
        None => {
            check_plain_len(context.role, value.plain().len())?;
            check_stored_len(context.role, value.stored().len(), stored_limit)?;
            Ok(Cow::Borrowed(value.stored()))
        }
    }
}

/// Check the plain-size bound of `role`, if it has one. Pure.
fn check_plain_len(role: CodecRole, actual: usize) -> Result<(), ValueCodecError> {
    if let Some(plain_limit) = role.max_plain_bytes() {
        if actual > plain_limit {
            return Err(match role {
                CodecRole::KeyText | CodecRole::MatchKeyText => ValueCodecError::KeyTextTooLong {
                    role,
                    actual,
                    limit: plain_limit,
                },
                CodecRole::RecordedValue => ValueCodecError::RecordedValueTooLarge {
                    actual,
                    limit: plain_limit,
                },
                CodecRole::Input
                | CodecRole::Output
                | CodecRole::ErrorData
                | CodecRole::SignalPayload
                | CodecRole::Reply
                | CodecRole::PublishedValue
                | CodecRole::OutputChunk
                | CodecRole::StoredScheduleInput => ValueCodecError::StoredSizeExceeded {
                    role,
                    actual,
                    limit: plain_limit,
                },
            });
        }
    }
    Ok(())
}

/// Check stored-size bounds for `role` against an optional cluster/caller
/// `stored_limit` override (clamped to `role.max_stored_bytes()`).
fn check_stored_len(
    role: CodecRole,
    actual: usize,
    stored_limit: Option<usize>,
) -> Result<(), ValueCodecError> {
    let schema_limit = role.max_stored_bytes();
    let effective_limit = match stored_limit {
        Some(limit) => limit.min(schema_limit),
        None => schema_limit,
    };
    if actual > effective_limit {
        return Err(match role {
            CodecRole::KeyText | CodecRole::MatchKeyText => ValueCodecError::KeyTextTooLong {
                role,
                actual,
                limit: effective_limit,
            },
            CodecRole::RecordedValue => ValueCodecError::RecordedValueTooLarge {
                actual,
                limit: effective_limit,
            },
            CodecRole::Input
            | CodecRole::Output
            | CodecRole::ErrorData
            | CodecRole::SignalPayload
            | CodecRole::Reply
            | CodecRole::PublishedValue
            | CodecRole::OutputChunk
            | CodecRole::StoredScheduleInput => ValueCodecError::StoredSizeExceeded {
                role,
                actual,
                limit: effective_limit,
            },
        });
    }
    Ok(())
}

/// The error of a codec call that panicked with `payload`. A [`CodecRaised`]
/// payload gives the type of the exception of a host language, and a
/// [`CodecReturnedFailure`] payload gives the message of the codec.
///
/// A [`PerennialDefect`] payload is no refusal of the codec: it is a defect of
/// the core or of the host (for example `HostCallbackTimedOut`), so it goes on
/// unwinding to the supervisor of the thread that runs the call.
fn codec_panic(
    payload: Box<dyn std::any::Any + Send>,
    role: CodecRole,
    root: CodecRoot,
    operation: CodecOperation,
) -> ValueCodecError {
    if payload.is::<crate::refusal::PerennialDefect>() {
        std::panic::resume_unwind(payload);
    }
    let crash = match payload.downcast::<CodecRaised>() {
        Ok(raised) => CodecCrash::Raised {
            error_type: raised.error_type,
        },
        Err(other_payload) => match other_payload.downcast::<CodecReturnedFailure>() {
            Ok(failed) => {
                return ValueCodecError::CodecReturnedFailure {
                    role,
                    root,
                    operation,
                    message: failed.message,
                }
            }
            Err(_other_payload) => CodecCrash::Panicked,
        },
    };
    ValueCodecError::CodecPanicked {
        role,
        root,
        operation,
        crash,
    }
}

/// Encode `plain` canonical bytes into the stored 1-byte-header wire form.
///
/// - When `codec` is `None` (or [`NoValueCodec`]), prepends
///   [`CODEC_HEADER_PLAIN`] (`0x00`) without invoking custom encoding.
/// - When a custom `codec` is supplied, invokes `codec.encode` inside
///   `catch_unwind`, maps any panic to [`ValueCodecError::CodecPanicked`], and
///   prepends [`CODEC_HEADER_CUSTOM`] (`0x01`).
/// - Enforces plain-length ceilings for key texts and recorded values, and the
///   effective stored byte limit (`stored_limit`, bounded by the schema ceiling
///   for `context.role`).
pub fn encode_stored_bytes(
    codec: Option<&dyn ValueCodec>,
    plain: &[u8],
    context: &CodecContext,
    stored_limit: Option<usize>,
) -> Result<Vec<u8>, ValueCodecError> {
    check_plain_len(context.role, plain.len())?;

    let custom_codec = codec.filter(|c| !c.is_plain_noop());
    let (header, payload) = match custom_codec {
        None => {
            let total = VALUE_CODEC_HEADER_LENGTH.saturating_add(plain.len());
            check_stored_len(context.role, total, stored_limit)?;
            let mut out = Vec::with_capacity(total);
            out.push(CODEC_HEADER_PLAIN);
            out.extend_from_slice(plain);
            return Ok(out);
        }
        Some(custom) => {
            let encoded = catch_unwind(AssertUnwindSafe(|| custom.encode(plain, context)))
                .map_err(|payload| {
                    codec_panic(payload, context.role, context.root, CodecOperation::Encode)
                })?;
            (CODEC_HEADER_CUSTOM, encoded)
        }
    };

    let total = VALUE_CODEC_HEADER_LENGTH.saturating_add(payload.len());
    check_stored_len(context.role, total, stored_limit)?;

    let mut out = Vec::with_capacity(total);
    out.push(header);
    out.extend_from_slice(&payload);
    Ok(out)
}

/// Decode stored 1-byte-header bytes back to plain canonical bytes without
/// copying when the value carries [`CODEC_HEADER_PLAIN`] (`0x00`).
///
/// - Header [`CODEC_HEADER_PLAIN`] (`0x00`) returns `Cow::Borrowed` pointing
///   directly at `stored[1..]`, even when a custom `codec` is configured
///   (supporting rolling deploys from plain to custom encoding).
/// - Header [`CODEC_HEADER_CUSTOM`] (`0x01`) requires a non-noop custom `codec`;
///   otherwise returns [`ValueCodecError::CodecMissingForEncodedValue`].
/// - Panics inside `codec.decode` map to [`ValueCodecError::CodecPanicked`].
/// - `codec.decode` returning `None` maps to [`ValueCodecError::Erased`].
pub fn decode_stored_bytes_borrowed<'a>(
    codec: Option<&dyn ValueCodec>,
    stored: &'a [u8],
    context: &CodecContext,
) -> Result<Cow<'a, [u8]>, ValueCodecError> {
    let Some((&header, body)) = stored.split_first() else {
        return Err(ValueCodecError::MalformedHeader { header: None });
    };

    match header {
        CODEC_HEADER_PLAIN => Ok(Cow::Borrowed(body)),
        CODEC_HEADER_CUSTOM => {
            let Some(custom) = codec.filter(|c| !c.is_plain_noop()) else {
                return Err(ValueCodecError::CodecMissingForEncodedValue {
                    role: context.role,
                    root: context.root,
                });
            };
            let decoded = catch_unwind(AssertUnwindSafe(|| custom.decode(body, context))).map_err(
                |payload| codec_panic(payload, context.role, context.root, CodecOperation::Decode),
            )?;
            match decoded {
                Some(plain) => Ok(Cow::Owned(plain)),
                None => Err(ValueCodecError::Erased(ValueErased {
                    role: context.role,
                    root: context.root,
                })),
            }
        }
        other => Err(ValueCodecError::MalformedHeader {
            header: Some(other),
        }),
    }
}

/// Decode stored 1-byte-header bytes back to owned plain canonical bytes.
///
/// Callers that only inspect or parse `&[u8]` should prefer
/// [`decode_stored_bytes_borrowed`] to avoid copying plain-header payloads.
pub fn decode_stored_bytes(
    codec: Option<&dyn ValueCodec>,
    stored: &[u8],
    context: &CodecContext,
) -> Result<Vec<u8>, ValueCodecError> {
    decode_stored_bytes_borrowed(codec, stored, context).map(Cow::into_owned)
}

/// Decode the owned stored 1-byte-header bytes `stored` to plain canonical
/// bytes. A plain-header value keeps its allocation: its header byte goes out
/// and its body moves one byte forward in place. A custom-header value is what
/// `codec` answers. Errors: those of [`decode_stored_bytes_borrowed`].
pub(crate) fn decode_owned_stored_bytes(
    codec: Option<&dyn ValueCodec>,
    mut stored: Vec<u8>,
    context: &CodecContext,
) -> Result<Vec<u8>, ValueCodecError> {
    if let Cow::Owned(plain) = decode_stored_bytes_borrowed(codec, &stored, context)? {
        return Ok(plain);
    }
    stored.drain(..1);
    Ok(stored)
}

/// Compute a domain-separated 128-bit digest (`Uuid`) strictly over plain
/// canonical byte parts before codec wrapping.
///
/// Length-prefixed framing (`u64` big-endian lengths for `domain`, part count,
/// and each part) ensures unambiguous boundaries between domain and parts.
pub fn digest_plain_bytes(domain: &[u8], parts: &[&[u8]]) -> Uuid {
    let mut hasher = Sha256::new();
    hasher.update((domain.len() as u64).to_be_bytes());
    hasher.update(domain);
    hasher.update((parts.len() as u64).to_be_bytes());
    for part in parts {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part);
    }
    let full = hasher.finalize();
    let mut out = [0_u8; 16];
    out.copy_from_slice(&full[..16]);
    Uuid::from_bytes(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct XorCodec {
        key: u8,
        erased_root: Option<CodecRoot>,
    }

    impl ValueCodec for XorCodec {
        fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
            data.iter().map(|b| b ^ self.key).collect()
        }

        fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>> {
            if self.erased_root == Some(context.root) {
                return None;
            }
            Some(data.iter().map(|b| b ^ self.key).collect())
        }
    }

    struct ExpandingCodec {
        extra_bytes: usize,
    }

    impl ValueCodec for ExpandingCodec {
        fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
            let mut out = Vec::with_capacity(data.len() + self.extra_bytes);
            out.extend_from_slice(data);
            out.resize(data.len() + self.extra_bytes, 0xEE);
            out
        }

        fn decode(&self, data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
            let len = data.len().checked_sub(self.extra_bytes)?;
            Some(data[..len].to_vec())
        }
    }

    struct PanickingCodec {
        panic_on_encode: bool,
        panic_on_decode: bool,
    }

    impl ValueCodec for PanickingCodec {
        fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
            if self.panic_on_encode {
                panic!("boom on encode");
            }
            data.to_vec()
        }

        fn decode(&self, data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
            if self.panic_on_decode {
                panic!("boom on decode");
            }
            Some(data.to_vec())
        }
    }

    #[test]
    fn the_tree_root_is_the_root_workflow_run_then_the_chain_root_then_the_run_itself() {
        let own = Uuid::from_u128(1);
        let chain = Uuid::from_u128(2);
        let workflow_root = Uuid::from_u128(3);
        assert_eq!(
            value_tree_root(Some(workflow_root), Some(chain), own),
            CodecRoot::workflow_run(workflow_root)
        );
        assert_eq!(
            value_tree_root(Some(workflow_root), None, own),
            CodecRoot::workflow_run(workflow_root)
        );
        assert_eq!(
            value_tree_root(None, Some(chain), own),
            CodecRoot::task_run(chain)
        );
        assert_eq!(value_tree_root(None, None, own), CodecRoot::task_run(own));
    }

    #[test]
    fn codec_root_text_forms_are_distinct_across_all_four_kinds() {
        let id = Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0001);
        let task = CodecRoot::task_run(id);
        let workflow = CodecRoot::workflow_run(id);
        let schedule = CodecRoot::Schedule(id);
        let held = CodecRoot::HeldCall(id);
        let texts = [
            task.to_text(),
            workflow.to_text(),
            schedule.to_text(),
            held.to_text(),
        ];
        assert!(texts[0].starts_with("tr_"));
        assert!(texts[1].starts_with("wr_"));
        assert!(texts[2].starts_with("sc_"));
        assert!(texts[3].starts_with("hc_"));
        let unique: std::collections::BTreeSet<&String> = texts.iter().collect();
        assert_eq!(unique.len(), 4);
    }

    #[test]
    fn codec_role_has_all_eleven_variants_and_round_trips() {
        assert_eq!(CodecRole::ALL.len(), 11);
        for role in CodecRole::ALL {
            assert_eq!(CodecRole::parse(role.as_str()), Some(role));
            assert_eq!(role.to_string(), role.as_str());
        }
        assert_eq!(CodecRole::parse("UNKNOWN_ROLE"), None);
    }

    #[test]
    fn plain_header_round_trips_with_none_and_no_value_codec() {
        let root = CodecRoot::task_run(Uuid::new_v4());
        let ctx = CodecContext::new(CodecRole::Input, root);
        let plain = br#"{"amount":42}"#;

        let encoded_none = encode_stored_bytes(None, plain, &ctx, None).unwrap();
        assert_eq!(encoded_none[0], CODEC_HEADER_PLAIN);
        assert_eq!(&encoded_none[1..], plain);

        let noop = NoValueCodec;
        let encoded_noop = encode_stored_bytes(Some(&noop), plain, &ctx, None).unwrap();
        assert_eq!(encoded_noop, encoded_none);

        assert_eq!(
            decode_stored_bytes(None, &encoded_none, &ctx).unwrap(),
            plain
        );
        assert_eq!(
            decode_stored_bytes(Some(&noop), &encoded_noop, &ctx).unwrap(),
            plain
        );
    }

    #[test]
    fn custom_header_round_trips_and_allows_rolling_plain_reads() {
        let root = CodecRoot::task_run(Uuid::new_v4());
        let ctx = CodecContext::new(CodecRole::Output, root);
        let plain = br#"{"ok":true}"#;
        let codec = XorCodec {
            key: 0xA5,
            erased_root: None,
        };

        let encoded_custom = encode_stored_bytes(Some(&codec), plain, &ctx, None).unwrap();
        assert_eq!(encoded_custom[0], CODEC_HEADER_CUSTOM);
        assert_ne!(&encoded_custom[1..], plain);
        assert_eq!(
            decode_stored_bytes(Some(&codec), &encoded_custom, &ctx).unwrap(),
            plain
        );

        // Plain 0x00 rows written before custom codec rollout still decode cleanly.
        let encoded_plain = encode_stored_bytes(None, plain, &ctx, None).unwrap();
        assert_eq!(encoded_plain[0], CODEC_HEADER_PLAIN);
        assert_eq!(
            decode_stored_bytes(Some(&codec), &encoded_plain, &ctx).unwrap(),
            plain
        );
    }

    #[test]
    fn custom_header_without_codec_returns_codec_missing_error() {
        let root = CodecRoot::workflow_run(Uuid::new_v4());
        let ctx = CodecContext::new(CodecRole::SignalPayload, root);
        let codec = XorCodec {
            key: 0x5A,
            erased_root: None,
        };
        let encoded = encode_stored_bytes(Some(&codec), b"secret", &ctx, None).unwrap();

        assert_eq!(
            decode_stored_bytes(None, &encoded, &ctx),
            Err(ValueCodecError::CodecMissingForEncodedValue {
                role: CodecRole::SignalPayload,
                root,
            })
        );
        let noop = NoValueCodec;
        assert_eq!(
            decode_stored_bytes(Some(&noop), &encoded, &ctx),
            Err(ValueCodecError::CodecMissingForEncodedValue {
                role: CodecRole::SignalPayload,
                root,
            })
        );
    }

    #[test]
    fn empty_or_unknown_header_returns_malformed_header() {
        let ctx = CodecContext::new(CodecRole::Input, CodecRoot::task_run(Uuid::new_v4()));
        assert_eq!(
            decode_stored_bytes(None, &[], &ctx),
            Err(ValueCodecError::MalformedHeader { header: None })
        );
        assert_eq!(
            decode_stored_bytes(None, &[0x02, 1, 2, 3], &ctx),
            Err(ValueCodecError::MalformedHeader { header: Some(0x02) })
        );
    }

    #[test]
    fn decode_returning_none_maps_to_value_erased() {
        let root = CodecRoot::task_run(Uuid::new_v4());
        let ctx = CodecContext::new(CodecRole::PublishedValue, root);
        let codec = XorCodec {
            key: 0x33,
            erased_root: Some(root),
        };
        let encoded = encode_stored_bytes(Some(&codec), b"sensitive", &ctx, None).unwrap();
        assert_eq!(
            decode_stored_bytes(Some(&codec), &encoded, &ctx),
            Err(ValueCodecError::Erased(ValueErased {
                role: CodecRole::PublishedValue,
                root,
            }))
        );
    }

    #[test]
    fn panics_in_encode_and_decode_are_caught_as_codec_panicked() {
        let root = CodecRoot::task_run(Uuid::new_v4());
        let ctx = CodecContext::new(CodecRole::ErrorData, root);

        let panic_encode = PanickingCodec {
            panic_on_encode: true,
            panic_on_decode: false,
        };
        assert_eq!(
            encode_stored_bytes(Some(&panic_encode), b"payload", &ctx, None),
            Err(ValueCodecError::CodecPanicked {
                role: CodecRole::ErrorData,
                root,
                operation: CodecOperation::Encode,
                crash: CodecCrash::Panicked,
            })
        );

        let panic_decode = PanickingCodec {
            panic_on_encode: false,
            panic_on_decode: true,
        };
        let encoded = encode_stored_bytes(Some(&panic_decode), b"payload", &ctx, None).unwrap();
        assert_eq!(
            decode_stored_bytes(Some(&panic_decode), &encoded, &ctx),
            Err(ValueCodecError::CodecPanicked {
                role: CodecRole::ErrorData,
                root,
                operation: CodecOperation::Decode,
                crash: CodecCrash::Panicked,
            })
        );
    }

    /// A codec of a host language that raises on every call.
    struct RaisingCodec;

    impl ValueCodec for RaisingCodec {
        fn encode(&self, _data: &[u8], _context: &CodecContext) -> Vec<u8> {
            std::panic::resume_unwind(Box::new(CodecRaised {
                error_type: "KeyError".to_owned(),
            }))
        }

        fn decode(&self, _data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
            std::panic::resume_unwind(Box::new(CodecRaised {
                error_type: "KeyError".to_owned(),
            }))
        }
    }

    #[test]
    fn the_refusal_of_a_codec_that_raised_names_the_type_of_the_exception() {
        let root = CodecRoot::Schedule(Uuid::from_u128(1));
        let ctx = CodecContext::new(CodecRole::Input, root);
        let stored = [CODEC_HEADER_CUSTOM, b'x'];
        for (refused, operation) in [
            (
                encode_stored_bytes(Some(&RaisingCodec), b"payload", &ctx, None),
                "encode",
            ),
            (
                decode_stored_bytes(Some(&RaisingCodec), &stored, &ctx),
                "decode",
            ),
        ] {
            let error = refused.expect_err("the codec raises");
            assert_eq!(
                error.to_string(),
                format!(
                    "value codec raised KeyError during {operation} for role INPUT in run tree \
                     sc_00000000-0000-0000-0000-000000000001"
                )
            );
            assert_eq!(
                error.refusal_class(),
                ValueCodecRefusalClass::Deploy(crate::catalog::DeployCode::ValueCodecRefused)
            );
        }
    }

    /// A codec of a host language that returns a failure on every call.
    struct FailingCodec;

    impl ValueCodec for FailingCodec {
        fn encode(&self, _data: &[u8], _context: &CodecContext) -> Vec<u8> {
            std::panic::resume_unwind(Box::new(CodecReturnedFailure {
                message: "the key service is away".to_owned(),
            }))
        }

        fn decode(&self, _data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
            std::panic::resume_unwind(Box::new(CodecReturnedFailure {
                message: "the key service is away".to_owned(),
            }))
        }
    }

    #[test]
    fn the_refusal_of_a_codec_that_returned_a_failure_holds_its_message() {
        let root = CodecRoot::Schedule(Uuid::from_u128(1));
        let ctx = CodecContext::new(CodecRole::Input, root);
        let stored = [CODEC_HEADER_CUSTOM, b'x'];
        for (refused, operation) in [
            (
                encode_stored_bytes(Some(&FailingCodec), b"payload", &ctx, None),
                "encode",
            ),
            (
                decode_stored_bytes(Some(&FailingCodec), &stored, &ctx),
                "decode",
            ),
        ] {
            let error = refused.expect_err("the codec fails");
            assert_eq!(
                error.to_string(),
                format!(
                    "value codec returned a failure during {operation} for role INPUT in run tree \
                     sc_00000000-0000-0000-0000-000000000001: the key service is away"
                )
            );
            assert_eq!(
                error.refusal_class(),
                ValueCodecRefusalClass::Deploy(crate::catalog::DeployCode::ValueCodecRefused)
            );
        }
    }

    #[test]
    fn size_limits_enforce_plain_and_stored_bounds_per_role() {
        let root = CodecRoot::task_run(Uuid::new_v4());

        // KeyText plain max = 255, stored max = 1024.
        let key_ctx = CodecContext::new(CodecRole::KeyText, root);
        let too_long_plain = vec![b'a'; KEY_TEXT_PLAIN_MAXIMUM + 1];
        assert_eq!(
            encode_stored_bytes(None, &too_long_plain, &key_ctx, None),
            Err(ValueCodecError::KeyTextTooLong {
                role: CodecRole::KeyText,
                actual: KEY_TEXT_PLAIN_MAXIMUM + 1,
                limit: KEY_TEXT_PLAIN_MAXIMUM,
            })
        );

        let expanding = ExpandingCodec { extra_bytes: 900 };
        let ok_plain = vec![b'k'; 200];
        // 1 header + 200 + 900 = 1101 > 1024.
        assert_eq!(
            encode_stored_bytes(Some(&expanding), &ok_plain, &key_ctx, None),
            Err(ValueCodecError::KeyTextTooLong {
                role: CodecRole::KeyText,
                actual: 1101,
                limit: KEY_TEXT_STORED_MAXIMUM,
            })
        );

        // RecordedValue bound.
        let rec_ctx = CodecContext::new(CodecRole::RecordedValue, root);
        let too_large_rec = vec![b'x'; RECORDED_VALUE_MAXIMUM];
        assert_eq!(
            encode_stored_bytes(None, &too_large_rec, &rec_ctx, None),
            Err(ValueCodecError::RecordedValueTooLarge {
                actual: RECORDED_VALUE_MAXIMUM,
                limit: RECORDED_VALUE_MAXIMUM - VALUE_CODEC_HEADER_LENGTH,
            })
        );

        // StoredSizeExceeded with explicit caller/cluster stored_limit.
        let input_ctx = CodecContext::new(CodecRole::Input, root);
        assert_eq!(
            encode_stored_bytes(None, &[0_u8; 64], &input_ctx, Some(32)),
            Err(ValueCodecError::StoredSizeExceeded {
                role: CodecRole::Input,
                actual: 65,
                limit: 32,
            })
        );
    }

    #[test]
    fn digest_plain_bytes_is_codec_invariant_and_domain_separated() {
        let root = CodecRoot::task_run(Uuid::new_v4());
        let ctx = CodecContext::new(CodecRole::Input, root);
        let plain = br#"{"customer":"c1","total":100}"#;

        let d_before_plain = digest_plain_bytes(b"perennial:request", &[b"charge", plain]);
        let codec_a = XorCodec {
            key: 0x11,
            erased_root: None,
        };
        let codec_b = XorCodec {
            key: 0x77,
            erased_root: None,
        };

        let stored_plain = encode_stored_bytes(None, plain, &ctx, None).unwrap();
        let stored_a = encode_stored_bytes(Some(&codec_a), plain, &ctx, None).unwrap();
        let stored_b = encode_stored_bytes(Some(&codec_b), plain, &ctx, None).unwrap();
        assert_ne!(stored_plain, stored_a);
        assert_ne!(stored_a, stored_b);

        // Round-tripping back to plain bytes produces the exact same digest.
        let dec_a = decode_stored_bytes(Some(&codec_a), &stored_a, &ctx).unwrap();
        let dec_b = decode_stored_bytes(Some(&codec_b), &stored_b, &ctx).unwrap();
        assert_eq!(
            digest_plain_bytes(b"perennial:request", &[b"charge", &dec_a]),
            d_before_plain
        );
        assert_eq!(
            digest_plain_bytes(b"perennial:request", &[b"charge", &dec_b]),
            d_before_plain
        );

        // Domain separation and length-prefixed framing prevent boundary collisions.
        assert_ne!(
            digest_plain_bytes(b"domain_a", &[b"x"]),
            digest_plain_bytes(b"domain_b", &[b"x"])
        );
        assert_ne!(
            digest_plain_bytes(b"dom", &[b"ab", b"c"]),
            digest_plain_bytes(b"dom", &[b"a", b"bc"])
        );
    }

    /// Plain-header decoding via `decode_stored_bytes_borrowed` returns a
    /// `Cow::Borrowed` slice pointing directly into `stored[1..]` (0 B copied).
    #[test]
    fn decode_stored_bytes_borrowed_borrows_plain_bytes_without_copying() {
        let root = CodecRoot::task_run(Uuid::new_v4());
        let ctx = CodecContext::new(CodecRole::Output, root);
        let plain = vec![b'x'; 64 * 1024];
        let stored_plain = encode_stored_bytes(None, &plain, &ctx, None).unwrap();

        let decoded_plain = decode_stored_bytes_borrowed(None, &stored_plain, &ctx).unwrap();
        assert!(
            matches!(decoded_plain, Cow::Borrowed(_)),
            "plain header must borrow without allocating"
        );
        assert_eq!(
            decoded_plain.as_ptr(),
            stored_plain[1..].as_ptr(),
            "borrowed slice must point directly into stored[1..]"
        );
        assert_eq!(&*decoded_plain, plain.as_slice());

        // Custom codec still decodes into Cow::Owned.
        let codec = XorCodec {
            key: 0x5A,
            erased_root: None,
        };
        let stored_custom = encode_stored_bytes(Some(&codec), &plain, &ctx, None).unwrap();
        let decoded_custom =
            decode_stored_bytes_borrowed(Some(&codec), &stored_custom, &ctx).unwrap();
        assert!(matches!(decoded_custom, Cow::Owned(_)));
        assert_eq!(&*decoded_custom, plain.as_slice());

        // Plain-header values still borrow even when a custom codec is configured.
        let rolling = decode_stored_bytes_borrowed(Some(&codec), &stored_plain, &ctx).unwrap();
        assert!(matches!(rolling, Cow::Borrowed(_)));
        assert_eq!(rolling.as_ptr(), stored_plain[1..].as_ptr());
    }

    /// The owned decode of a plain-header value keeps the allocation of the
    /// stored bytes and holds no second block; a custom-header value and a
    /// refused value answer as the borrowed decode does.
    #[test]
    fn an_owned_plain_value_decodes_in_its_own_allocation() {
        use crate::model_test_support::allocator::{
            held_bytes_of_this_thread, peak_bytes_of_this_thread, start_peak_of_this_thread,
        };
        let ctx = CodecContext::new(CodecRole::Input, CodecRoot::task_run(Uuid::new_v4()));
        let plain = vec![b'x'; 64 * 1024];
        let stored = encode_stored_bytes(None, &plain, &ctx, None).unwrap();
        let address = stored.as_ptr();

        let held = held_bytes_of_this_thread();
        start_peak_of_this_thread();
        let decoded = decode_owned_stored_bytes(None, stored, &ctx).unwrap();
        assert_eq!(peak_bytes_of_this_thread() - held, 0);
        assert_eq!(decoded.as_ptr(), address);
        assert_eq!(decoded, plain);

        let codec = XorCodec {
            key: 0x5A,
            erased_root: None,
        };
        let custom = encode_stored_bytes(Some(&codec), &plain, &ctx, None).unwrap();
        assert_eq!(
            decode_owned_stored_bytes(Some(&codec), custom, &ctx).unwrap(),
            plain
        );
        assert!(matches!(
            decode_owned_stored_bytes(None, Vec::new(), &ctx),
            Err(ValueCodecError::MalformedHeader { header: None })
        ));
    }
}
