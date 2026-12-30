//! Deterministic replay cursor, pre-codec input digesting, divergence
//! classification, and `record` / `patch` / `now` / `new_id` replay helpers
//! for durable functions.
//!
//! Replay invariants:
//! - Only steps in the active segment (`step_seq > segment_first_seq`) are
//!   loaded into the cursor, bounding replay memory and CPU to `O(segment)`.
//! - Every durable call advances `next_seq` strictly in sequence order:
//!   - If a persisted step exists at `next_seq`, the cursor validates kind,
//!     target identity (`DurableStepMetadata` / wait member list), and
//!     pre-codec `input_digest`:
//!     - Kind, target identity, patch ID, record name/subtype, or wait member
//!       list mismatch -> [`QuarantineReason::JournalMismatch`] (`2`).
//!     - Same kind and identity with different `input_digest` ->
//!       [`QuarantineReason::StepInputChanged`] (`3`).
//!   - If no persisted step exists at `next_seq`, the cursor enforces the
//!     active segment's step ceiling (`max_steps_per_segment`, default `1,000`,
//!     cap `10,000`) -> [`QuarantineReason::SegmentFull`] (`6`).
//! - Once a suspension signal is armed, calling any further durable context
//!   operation or returning normally without propagating the suspension
//!   triggers [`QuarantineReason::DurableSuspendSwallowed`] (`12`).
//! - Returning normally while unconsumed recorded steps remain in the active
//!   segment triggers [`QuarantineReason::JournalMismatch`] (`2`).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::durable::codec_failure::deferred_by_codec;
use crate::durable::replay_words::{another_call, another_input, code_at_step, returned_at};
use crate::durable::{DurableBodyError, DurableStepOutcome, DurableSuspendSignal};
use perennial_core_model::catalog::{CancelCause, DeadlineCause, QuarantineReason};
use perennial_core_model::core::defaults::{
    DEFAULT_MAX_STEPS_PER_SEGMENT, MAX_STEPS_PER_SEGMENT_MAXIMUM,
};
use perennial_core_model::core::value_codec::{
    decode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec, ValueCodecError,
};
use perennial_core_store::broker::run_counters::StepForCounters;
use perennial_core_store::workflow_engine::args_merge::decode_step_error_envelope;
use perennial_core_store::workflow_engine::graph_runtime::GraphTimerTarget;
use perennial_core_store::workflow_engine::quarantine::live_call::CodeAtStep;
use perennial_core_store::workflow_engine::quarantine::{
    render_quarantine_detail, NextCall, QuarantineDetail, UnreadableRecord,
};
use perennial_core_store::workflow_engine::stored_run::{
    DurableRecordSubtype, DurableStepKind, DurableStepMetadata, DurableStepState,
};

pub(super) const DURABLE_INPUT_DIGEST_DOMAIN: &[u8] = b"perennial:0.9:durable_input:v1";
const DURABLE_SLEEP_DIGEST_DOMAIN: &[u8] = b"perennial:0.9:durable_sleep:v1";

// ---------------------------------------------------------------------------
// Pre-codec deterministic digests
// ---------------------------------------------------------------------------

/// Computes a domain-separated 128-bit UUID digest over a durable step's
/// canonical plain input bytes BEFORE `ValueCodec` framing.
pub fn compute_durable_input_digest(
    kind: DurableStepKind,
    identity: &str,
    plain_bytes: &[u8],
) -> Uuid {
    let mut hasher = Sha256::new();
    hasher.update(DURABLE_INPUT_DIGEST_DOMAIN);
    hasher.update(kind.to_db_code().to_be_bytes());
    let id_len = u32::try_from(identity.len()).unwrap_or(u32::MAX);
    hasher.update(id_len.to_be_bytes());
    hasher.update(identity.as_bytes());
    let val_len = u64::try_from(plain_bytes.len()).unwrap_or(u64::MAX);
    hasher.update(val_len.to_be_bytes());
    hasher.update(plain_bytes);
    let hash = hasher.finalize();
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&hash[..16]);
    Uuid::from_bytes(bytes)
}

/// Computes a deterministic 128-bit digest for a durable `sleep` target.
///
/// Relative sleeps hash their duration in microseconds (never the wall-clock
/// `now + duration`), so replaying `ctx.sleep(Duration::from_secs(60))` later
/// produces the exact same digest.
pub fn compute_sleep_input_digest(target: &GraphTimerTarget) -> Uuid {
    let mut hasher = Sha256::new();
    hasher.update(DURABLE_SLEEP_DIGEST_DOMAIN);
    match *target {
        GraphTimerTarget::AfterDuration { duration_micros } => {
            hasher.update(b"after");
            hasher.update(duration_micros.to_be_bytes());
        }
        GraphTimerTarget::Until(ts) => {
            hasher.update(b"until");
            hasher.update(ts.timestamp_micros().to_be_bytes());
        }
    }
    let hash = hasher.finalize();
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&hash[..16]);
    Uuid::from_bytes(bytes)
}

// ---------------------------------------------------------------------------
// Canonical value codecs for `patch`, `now`, and `new_id`
// ---------------------------------------------------------------------------

/// The identity of a recorded value of `record`: the call has no name, so every
/// one has this target name in its metadata.
pub const USER_RECORD_NAME: &str = "record";

/// The identity of a recorded time of `now`.
pub const NOW_NAME: &str = "now";

/// The identity of a recorded id of `new_id`.
pub const NEW_ID_NAME: &str = "new_id";

/// The plain payload of a recorded patch marker: the patch applies to the
/// run that recorded it.
pub const PATCH_MARKER_PAYLOAD: &[u8] = b"true";

/// Whether `plain_bytes` is the payload of a patch marker.
pub fn is_patch_marker_payload(plain_bytes: &[u8]) -> bool {
    plain_bytes == PATCH_MARKER_PAYLOAD
}

/// Canonical plain payload for a recorded `now()` UTC timestamp (microseconds).
pub fn encode_recorded_now(ts: DateTime<Utc>) -> Vec<u8> {
    ts.timestamp_micros().to_string().into_bytes()
}

/// The name that the record of a refused `new_segment` call carries.
pub const SEGMENT_REFUSAL_NAME: &str = "new_segment_refused";

/// Why `new_segment` refused. The record of the call holds it, so each replay
/// gives the same answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentRefusal {
    /// Steps, children or waits of the segment were open at the call.
    OpenSteps { open_steps: i32 },
    /// The stored form of the input was above the stored value limit.
    InputTooLarge {
        stored_bytes: usize,
        limit_bytes: usize,
    },
    /// The client did not write the input to its end
    /// ([`CallInput::AboveStoredMaximum`]).
    ///
    /// [`CallInput::AboveStoredMaximum`]: super::CallInput::AboveStoredMaximum
    InputAboveStoredMaximum,
}

/// The payload of [`SegmentRefusal::InputAboveStoredMaximum`].
const SEGMENT_INPUT_ABOVE_STORED_MAXIMUM: &str = "above_stored_maximum";

/// The plain payload of a recorded refusal of `new_segment`: the number of
/// open steps, the two sizes with a slash between them, or
/// [`SEGMENT_INPUT_ABOVE_STORED_MAXIMUM`].
pub fn encode_segment_refusal(refusal: SegmentRefusal) -> Vec<u8> {
    match refusal {
        SegmentRefusal::OpenSteps { open_steps } => open_steps.to_string(),
        SegmentRefusal::InputTooLarge {
            stored_bytes,
            limit_bytes,
        } => format!("{stored_bytes}/{limit_bytes}"),
        SegmentRefusal::InputAboveStoredMaximum => SEGMENT_INPUT_ABOVE_STORED_MAXIMUM.to_owned(),
    }
    .into_bytes()
}

/// Decodes the payload of [`encode_segment_refusal`]; `None` for other bytes.
pub fn decode_segment_refusal(plain_bytes: &[u8]) -> Option<SegmentRefusal> {
    let text = std::str::from_utf8(plain_bytes).ok()?;
    if text == SEGMENT_INPUT_ABOVE_STORED_MAXIMUM {
        return Some(SegmentRefusal::InputAboveStoredMaximum);
    }
    match text.split_once('/') {
        Some((stored, limit)) => Some(SegmentRefusal::InputTooLarge {
            stored_bytes: stored.parse().ok()?,
            limit_bytes: limit.parse().ok()?,
        }),
        None => Some(SegmentRefusal::OpenSteps {
            open_steps: text.parse().ok()?,
        }),
    }
}

/// Decodes a recorded `now()` UTC timestamp.
pub fn decode_recorded_now(plain_bytes: &[u8]) -> Option<DateTime<Utc>> {
    let text = std::str::from_utf8(plain_bytes).ok()?;
    let micros: i64 = text.parse().ok()?;
    DateTime::<Utc>::from_timestamp_micros(micros)
}

/// Canonical plain payload for a recorded `new_id()` UUID.
pub fn encode_recorded_id(id: Uuid) -> Vec<u8> {
    id.hyphenated().to_string().into_bytes()
}

/// Decodes a recorded `new_id()` UUID.
pub fn decode_recorded_id(plain_bytes: &[u8]) -> Option<Uuid> {
    let text = std::str::from_utf8(plain_bytes).ok()?;
    Uuid::parse_str(text).ok()
}

// ---------------------------------------------------------------------------
// Loaded active-segment step & outcome rows
// ---------------------------------------------------------------------------

/// Persisted row loaded from `perennial_workflow_run_steps_<leaf>` for the active
/// segment (`step_seq > segment_first_seq`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedStepRow {
    pub step_seq: i32,
    pub kind: DurableStepKind,
    pub state: DurableStepState,
    pub segment: i32,
    pub task_run_id: Option<Uuid>,
    pub child_workflow_run_id: Option<Uuid>,
    pub input_digest: Option<Uuid>,
    pub due_at: Option<DateTime<Utc>>,
    pub started_at: Option<DateTime<Utc>>,
    pub ended_at: Option<DateTime<Utc>>,
    pub ended_rank: Option<i32>,
    pub wait_member_step_seqs: Option<Vec<i32>>,
    pub remaining_members: Option<i32>,
    pub inline_attempt_claimed_at: Option<DateTime<Utc>>,
    pub inline_attempt_began_at: Option<DateTime<Utc>>,
    pub inline_attempt_claim_generation: Option<i64>,
    pub metadata: Option<DurableStepMetadata>,
}

impl RecordedStepRow {
    /// What the counters of the run read of this step. Pure.
    pub(crate) fn for_counters(&self) -> StepForCounters {
        match (self.ended_rank, self.inline_attempt_claim_generation) {
            (Some(rank), _) => StepForCounters::Ended { rank },
            (None, Some(_)) => StepForCounters::OpenWithLiveAttempt,
            (None, None) => StepForCounters::Open,
        }
    }
}

/// Persisted outcome row loaded from `perennial_workflow_run_step_outcomes_<leaf>`.
/// Immutable shared byte buffer for recorded step outcomes so linger turns
/// clone a reference count rather than copying multi-kilobyte payloads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedBytes(std::sync::Arc<Vec<u8>>);

impl SharedBytes {
    pub fn new(bytes: Vec<u8>) -> Self {
        Self(std::sync::Arc::new(bytes))
    }

    pub fn as_slice(&self) -> &[u8] {
        self.0.as_slice()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn as_ptr(&self) -> *const u8 {
        self.0.as_ptr()
    }
}

impl std::ops::Deref for SharedBytes {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        self.0.as_slice()
    }
}

impl From<Vec<u8>> for SharedBytes {
    fn from(bytes: Vec<u8>) -> Self {
        Self::new(bytes)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedStepOutcomeRow {
    pub step_seq: i32,
    pub outcome_kind: i16,
    pub error_code_id: Option<i32>,
    pub error_code: Option<String>,
    pub envelope: Option<SharedBytes>,
    /// The signal that answered the wait; `None` for an outcome in `envelope`.
    pub signal: Option<OutcomeSignal>,
}

/// The signal that an outcome row names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutcomeSignal {
    /// Read together with the outcome row, in the statement that loads the
    /// record of the segment, or by the write that took it from the buffer.
    Read(std::sync::Arc<StoredSignal>),
    /// Only its sequence is known: the load found no signal row of this sequence, so
    /// the record is unreadable.
    Named { signal_seq: i64 },
}

/// The stored values of a received signal, as the signal row holds them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredSignal {
    pub signal_seq: i64,
    pub name: String,
    pub payload: Vec<u8>,
    pub match_key_text: Option<Vec<u8>>,
    pub match_key_digest: Option<Uuid>,
    pub arrived_at: DateTime<Utc>,
    pub dedup_digest: Uuid,
}

// ---------------------------------------------------------------------------
// Replay operation descriptors & mismatch diagnostics
// ---------------------------------------------------------------------------

/// Operation descriptor presented to [`ReplayCursor::advance`] by each durable
/// context call. Borrows target names and step lists so replayed steps allocate
/// nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurableReplayOp<'a> {
    TaskStep {
        task_name: &'a str,
        input_digest: Uuid,
    },
    ChildWorkflow {
        workflow_name: &'a str,
        version: Option<i16>,
        input_digest: Uuid,
    },
    Sleep {
        input_digest: Uuid,
    },
    InlineStep {
        task_name: &'a str,
        input_digest: Uuid,
    },
    DatabaseStep {
        task_name: &'a str,
        input_digest: Uuid,
    },
    /// A recorded value of `record`: it has no name.
    Record,
    Patch {
        patch_id: &'a str,
    },
    Now,
    NewId,
    /// The recorded refusal of a `new_segment` call.
    SegmentRefusal,
    Publish {
        name: &'a str,
        input_digest: Uuid,
    },
    StopSteps {
        member_step_seqs: &'a [i32],
    },
    /// Extensible replay slots for multi-member waits, signal operations, and
    /// recorded cross-run calls.
    WaitFirst {
        input_digest: Uuid,
    },
    WaitAll {
        input_digest: Uuid,
    },
    RecordedCall {
        kind: DurableStepKind,
        target: &'a str,
        input_digest: Option<Uuid>,
    },
}

impl DurableReplayOp<'_> {
    pub const fn step_kind(&self) -> DurableStepKind {
        match self {
            Self::TaskStep { .. } => DurableStepKind::QueuedTask,
            Self::ChildWorkflow { .. } => DurableStepKind::ChildWorkflow,
            Self::Sleep { .. } => DurableStepKind::Sleep,
            Self::InlineStep { .. } => DurableStepKind::InlineTask,
            Self::DatabaseStep { .. } => DurableStepKind::DatabaseTask,
            Self::Record | Self::Patch { .. } | Self::Now | Self::NewId | Self::SegmentRefusal => {
                DurableStepKind::RecordedValue
            }
            Self::Publish { .. } => DurableStepKind::PublishedValue,
            Self::StopSteps { .. } => DurableStepKind::StopSteps,
            Self::WaitFirst { .. } => DurableStepKind::WaitFirst,
            Self::WaitAll { .. } => DurableStepKind::WaitAll,
            Self::RecordedCall { kind, .. } => *kind,
        }
    }

    /// The digest of what the call carries. `None`: the call has nothing but
    /// its kind and its name.
    pub const fn input_digest(&self) -> Option<Uuid> {
        match self {
            Self::TaskStep { input_digest, .. }
            | Self::ChildWorkflow { input_digest, .. }
            | Self::Sleep { input_digest }
            | Self::InlineStep { input_digest, .. }
            | Self::DatabaseStep { input_digest, .. }
            | Self::Publish { input_digest, .. }
            | Self::WaitFirst { input_digest }
            | Self::WaitAll { input_digest } => Some(*input_digest),
            Self::RecordedCall { input_digest, .. } => *input_digest,
            Self::Record
            | Self::Patch { .. }
            | Self::Now
            | Self::NewId
            | Self::SegmentRefusal
            | Self::StopSteps { .. } => None,
        }
    }
}

/// What the recorded history holds at the cursor when the body asks whether
/// a patch applies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PatchAtCursor {
    /// The marker of this patch: the patch applies, and the call replays it.
    Marker,
    /// Another record: the history was recorded before the patch, so the
    /// patch does not apply, and the call consumes nothing.
    OtherRecord,
    /// The end of the history: a new execution, which records the marker.
    EndOfHistory,
}

/// The answer of a patch for the whole segment: its first call decides it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PatchAnswer {
    /// The body takes the code of the patch.
    Applies,
    /// The body keeps the code from before the patch.
    DoesNotApply,
}

/// Outcome of advancing [`ReplayCursor`] by one durable call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplayDecision {
    /// Matched the persisted step at `step.step_seq`; do NOT re-execute side effects.
    Replayed(Arc<RecordedStepRow>),
    /// Past the recorded frontier; execute live and persist at `step_seq`.
    NewStep { step_seq: i32 },
}

impl ReplayDecision {
    /// The step at which the call starts work in this wake-up: a new step, or
    /// an open inline or database step, whose next attempt runs in the call.
    /// `None` for a call that only reads its record: a step that ended, and an
    /// open step of a kind whose work runs outside the wake-up. Pure.
    pub(crate) fn starts_work_at(&self) -> Option<i32> {
        let row = match self {
            Self::NewStep { step_seq } => return Some(*step_seq),
            Self::Replayed(row) => row,
        };
        match row.kind {
            DurableStepKind::InlineTask | DurableStepKind::DatabaseTask => {
                (!row.state.is_ended()).then_some(row.step_seq)
            }
            DurableStepKind::QueuedTask
            | DurableStepKind::ChildWorkflow
            | DurableStepKind::Sleep
            | DurableStepKind::SignalWait
            | DurableStepKind::RecordedCommand
            | DurableStepKind::PublishedValue
            | DurableStepKind::RecordedValue
            | DurableStepKind::SignalReply
            | DurableStepKind::RecordedRead
            | DurableStepKind::SignalOrStart
            | DurableStepKind::WaitFirst
            | DurableStepKind::WaitAll
            | DurableStepKind::StopSteps
            | DurableStepKind::Signal
            | DurableStepKind::JoinNode
            | DurableStepKind::Send
            | DurableStepKind::Start => None,
        }
    }
}

/// Replay invariant violation requiring quarantine of the workflow run: the
/// step where the replay stopped and the quarantine's detail.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("durable replay violation at step {step_seq}: {}", render_quarantine_detail(.detail))]
pub struct ReplayMismatch {
    pub step_seq: i32,
    pub detail: QuarantineDetail,
}

impl ReplayMismatch {
    /// The mismatch at `step_seq` with its detail. Pure.
    pub const fn of(step_seq: i32, detail: QuarantineDetail) -> Self {
        Self { step_seq, detail }
    }

    /// The quarantine reason of the mismatch: its detail's. Pure.
    pub const fn reason(&self) -> QuarantineReason {
        self.detail.reason()
    }
}

/// Why the outcome of an ended step was not decoded.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum OutcomeNotDecoded {
    /// The record of the step does not read: its run is quarantined.
    #[error(transparent)]
    RecordUnreadable(#[from] ReplayMismatch),
    /// The codec of this worker failed or is not configured: the same outcome
    /// can decode in a later wake-up.
    #[error("the value codec failed on the outcome of step {step_seq}: {cause}")]
    CodecFailed {
        step_seq: i32,
        cause: ValueCodecError,
    },
}

impl OutcomeNotDecoded {
    /// The class of `cause`, which stopped the decode of `what` of the step
    /// `step_seq`. Pure.
    fn of(step_seq: i32, what: &str, cause: ValueCodecError) -> Self {
        match cause.is_failure_of_the_codec() {
            true => Self::CodecFailed { step_seq, cause },
            false => Self::RecordUnreadable(ReplayMismatch::of(
                step_seq,
                QuarantineDetail::record_unreadable(
                    UnreadableRecord::StepOutcome,
                    &format!("failed to decode {what} of step {step_seq}: {cause}"),
                ),
            )),
        }
    }

    /// What the call that needs the outcome gives its body: the quarantine of the
    /// run, or the deferral of the call. Writes a log line for a failed codec.
    pub(super) fn into_body_error(self) -> DurableBodyError {
        match self {
            Self::RecordUnreadable(mismatch) => DurableBodyError::Quarantine(mismatch.detail),
            Self::CodecFailed { step_seq, cause } => {
                deferred_by_codec(step_seq, "a stored outcome", &cause)
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Deterministic active-segment ReplayCursor
// ---------------------------------------------------------------------------

/// Active-segment step-by-step replay cursor for one durable function wake-up.
#[derive(Debug, Clone)]
pub struct ReplayCursor {
    segment: i32,
    segment_first_seq: i32,
    next_seq: i32,
    /// The steps that the segment can hold.
    max_steps_per_segment: i32,
    /// The steps that the body is told of ([`Self::segment_steps_left`]): the
    /// same number in each replay of the segment.
    told_step_limit: i32,
    recorded_steps: BTreeMap<i32, Arc<RecordedStepRow>>,
    recorded_outcomes: HashMap<i32, RecordedStepOutcomeRow>,
    cancelled_step_causes: HashMap<i32, (Option<CancelCause>, Option<DeadlineCause>)>,
    /// The answer of each patch that the body asked for in this wake-up. The
    /// first call reads it from the record, so each replay gives the same one.
    patch_answers: HashMap<String, PatchAnswer>,
    armed_suspend: Option<DurableSuspendSignal>,
    /// The body stands at an inline step whose retry is not due yet.
    before_inline_retry: bool,
    new_steps_recorded: i32,
}

impl ReplayCursor {
    /// Creates a cursor over active-segment rows (`step_seq > segment_first_seq`).
    pub fn new(
        segment: i32,
        segment_first_seq: i32,
        max_steps_per_segment: Option<i32>,
        steps: Vec<RecordedStepRow>,
        outcomes: Vec<RecordedStepOutcomeRow>,
    ) -> Self {
        let cap = max_steps_per_segment
            .unwrap_or(DEFAULT_MAX_STEPS_PER_SEGMENT as i32)
            .clamp(1, MAX_STEPS_PER_SEGMENT_MAXIMUM as i32);
        let mut recorded_steps = BTreeMap::new();
        for step in steps {
            if step.step_seq > segment_first_seq {
                recorded_steps.insert(step.step_seq, Arc::new(step));
            }
        }
        let mut recorded_outcomes = HashMap::with_capacity(outcomes.len());
        for outcome in outcomes {
            if outcome.step_seq > segment_first_seq {
                recorded_outcomes.insert(outcome.step_seq, outcome);
            }
        }
        Self {
            segment,
            segment_first_seq,
            next_seq: segment_first_seq.saturating_add(1),
            max_steps_per_segment: cap,
            told_step_limit: cap,
            recorded_steps,
            recorded_outcomes,
            cancelled_step_causes: HashMap::new(),
            patch_answers: HashMap::new(),
            armed_suspend: None,
            before_inline_retry: false,
            new_steps_recorded: 0,
        }
    }

    /// Applies the step limit `stored` that the segment got when its body ran
    /// first. The segment can hold the larger one of it and the declared limit,
    /// and the body counts the steps left by the stored one.
    pub fn keep_stored_step_limit(&mut self, stored: i32) {
        self.told_step_limit = stored;
        self.max_steps_per_segment = self.max_steps_per_segment.max(stored);
    }

    pub const fn segment(&self) -> i32 {
        self.segment
    }

    pub const fn segment_first_seq(&self) -> i32 {
        self.segment_first_seq
    }

    pub const fn next_seq(&self) -> i32 {
        self.next_seq
    }

    pub const fn max_steps_per_segment(&self) -> i32 {
        self.max_steps_per_segment
    }

    /// Number of active-segment steps currently loaded in the cursor.
    pub fn loaded_step_count(&self) -> usize {
        self.recorded_steps.len()
    }

    /// Number of steps of the active segment at the replay position: the
    /// steps before `next_seq`, whether replayed or newly written.
    pub fn segment_steps_used(&self) -> i32 {
        self.next_seq
            .saturating_sub(self.segment_first_seq)
            .saturating_sub(1)
            .max(0)
    }

    /// Remaining step capacity in the active segment, by the limit that the
    /// segment got when its body ran first.
    pub fn segment_steps_left(&self) -> i32 {
        self.told_step_limit
            .saturating_sub(self.segment_steps_used())
            .max(0)
    }

    /// Highest persisted step sequence in the active segment (or `segment_first_seq`
    /// if no step has been written in this segment yet).
    pub fn last_recorded_seq(&self) -> i32 {
        self.recorded_steps
            .keys()
            .next_back()
            .copied()
            .unwrap_or(self.segment_first_seq)
    }

    pub const fn new_steps_recorded(&self) -> i32 {
        self.new_steps_recorded
    }

    /// Looks up a step row in the active segment by sequence number.
    pub fn step(&self, step_seq: i32) -> Option<&RecordedStepRow> {
        self.recorded_steps.get(&step_seq).map(Arc::as_ref)
    }

    /// Iterates over all loaded steps in the active segment in sequence order.
    pub fn steps(&self) -> impl Iterator<Item = &RecordedStepRow> {
        self.recorded_steps.values().map(Arc::as_ref)
    }

    /// Looks up a raw step outcome row in the active segment.
    pub fn raw_outcome(&self, step_seq: i32) -> Option<&RecordedStepOutcomeRow> {
        self.recorded_outcomes.get(&step_seq)
    }

    /// Returns the currently armed suspend signal, if any.
    pub fn armed_suspend(&self) -> Option<&DurableSuspendSignal> {
        self.armed_suspend.as_ref()
    }

    /// Arms a suspension signal; any subsequent durable call or normal body
    /// return will be detected as `DURABLE_SUSPEND_SWALLOWED`.
    pub fn arm_suspend(&mut self, signal: DurableSuspendSignal) {
        self.armed_suspend = Some(signal);
    }

    /// Arms the suspension of a body that stands at an inline step whose retry
    /// is not due yet.
    pub(super) fn arm_suspend_before_inline_retry(&mut self, signal: DurableSuspendSignal) {
        self.before_inline_retry = true;
        self.arm_suspend(signal);
    }

    /// Whether the body stands at an inline step whose retry is not due yet.
    pub(super) fn stands_before_inline_retry(&self) -> bool {
        self.before_inline_retry
    }

    /// Verifies that no suspension signal was previously armed and swallowed.
    pub fn guard_not_suspended(&self) -> Result<(), ReplayMismatch> {
        if let Some(sig) = &self.armed_suspend {
            return Err(ReplayMismatch::of(
                sig.step_seq,
                QuarantineDetail::DurableSuspendSwallowed {
                    suspended_step: sig.step_seq,
                    next_call: NextCall::ContextCall {
                        step_seq: self.next_seq,
                    },
                },
            ));
        }
        Ok(())
    }

    /// Whether the recorded history holds the record of a refused
    /// `new_segment` call at the cursor. Pure.
    pub fn is_segment_refusal_at_cursor(&self) -> bool {
        self.recorded_steps
            .get(&self.next_seq)
            .and_then(|recorded| recorded.metadata.as_ref())
            .is_some_and(|meta| meta.record_subtype == DurableRecordSubtype::SegmentRefusal)
    }

    /// The answer that an earlier call for the patch `patch_id` got in this
    /// segment. `None` before the first call. Pure.
    pub fn patch_answer(&self, patch_id: &str) -> Option<PatchAnswer> {
        self.patch_answers.get(patch_id).copied()
    }

    /// Keeps the answer of the first call for the patch `patch_id`.
    pub fn keep_patch_answer(&mut self, patch_id: &str, answer: PatchAnswer) {
        let earlier = self.patch_answers.insert(patch_id.to_owned(), answer);
        debug_assert!(earlier.is_none(), "patch {patch_id:?} has two first calls");
    }

    /// What the recorded history holds at the cursor for the patch
    /// `patch_id`. Pure.
    pub fn patch_at_cursor(&self, patch_id: &str) -> PatchAtCursor {
        match self.recorded_steps.get(&self.next_seq) {
            None => PatchAtCursor::EndOfHistory,
            Some(recorded) => match is_patch_marker_of(recorded, patch_id) {
                true => PatchAtCursor::Marker,
                false => PatchAtCursor::OtherRecord,
            },
        }
    }

    /// Advances the cursor for the next live durable operation.
    pub fn advance(&mut self, op: &DurableReplayOp<'_>) -> Result<ReplayDecision, ReplayMismatch> {
        self.guard_not_suspended()?;

        let seq = self.next_seq;
        if let Some(recorded) = self.recorded_steps.get(&seq) {
            verify_replay_match(seq, op, recorded)?;
            self.next_seq = seq.saturating_add(1);
            return Ok(ReplayDecision::Replayed(Arc::clone(recorded)));
        }

        // New live step beyond the recorded journal: check segment step cap.
        let steps_in_segment = seq.saturating_sub(self.segment_first_seq);
        if steps_in_segment > self.max_steps_per_segment {
            return Err(ReplayMismatch::of(
                seq,
                QuarantineDetail::SegmentFull {
                    step_seq: seq,
                    segment: self.segment,
                    step_limit: self.max_steps_per_segment,
                },
            ));
        }

        self.next_seq = seq.saturating_add(1);
        Ok(ReplayDecision::NewStep { step_seq: seq })
    }

    /// Checks that the segment has room for `later` steps after the ones that the cursor
    /// passed. Pure.
    ///
    /// Errors: `SEGMENT_FULL` at the first step that has no room.
    pub fn check_room_for(&self, later: usize) -> Result<(), ReplayMismatch> {
        let used = self.next_seq.saturating_sub(self.segment_first_seq) - 1;
        let later = i32::try_from(later).unwrap_or(i32::MAX);
        match used.saturating_add(later) <= self.max_steps_per_segment {
            true => Ok(()),
            false => {
                let step_seq = self.segment_first_seq + self.max_steps_per_segment + 1;
                Err(ReplayMismatch::of(
                    step_seq,
                    QuarantineDetail::SegmentFull {
                        step_seq,
                        segment: self.segment,
                        step_limit: self.max_steps_per_segment,
                    },
                ))
            }
        }
    }

    /// Records a newly persisted step (and optional outcome) into the in-memory
    /// cursor view so subsequent operations in the same wake-up see it.
    pub fn register_persisted_step(
        &mut self,
        step: RecordedStepRow,
        outcome: Option<RecordedStepOutcomeRow>,
    ) {
        self.register_persisted_step_shared(Arc::new(step), outcome);
    }

    /// Records a shared newly persisted step (and optional outcome) without
    /// cloning the step row.
    pub(super) fn register_persisted_step_shared(
        &mut self,
        step: Arc<RecordedStepRow>,
        outcome: Option<RecordedStepOutcomeRow>,
    ) {
        let seq = step.step_seq;
        self.recorded_steps.insert(seq, step);
        if let Some(out) = outcome {
            self.recorded_outcomes.insert(seq, out);
        }
        self.new_steps_recorded = self.new_steps_recorded.saturating_add(1);
    }

    /// Updates an existing in-memory step row (for example after an inline step
    /// or `stop_steps` transitions from `Started` to an ended state).
    pub fn update_step_state(
        &mut self,
        step_seq: i32,
        new_state: DurableStepState,
        ended_at: Option<DateTime<Utc>>,
        ended_rank: Option<i32>,
        outcome: Option<RecordedStepOutcomeRow>,
    ) {
        if let Some(step) = self.recorded_steps.get_mut(&step_seq) {
            let step = Arc::make_mut(step);
            step.state = new_state;
            step.ended_at = ended_at;
            step.ended_rank = ended_rank;
            step.inline_attempt_claimed_at = None;
            step.inline_attempt_began_at = None;
            step.inline_attempt_claim_generation = None;
        }
        if let Some(out) = outcome {
            self.recorded_outcomes.insert(step_seq, out);
        }
    }

    /// Installs resolved cancel/deadline causes for cancelled active-segment steps.
    pub fn set_cancelled_step_causes(
        &mut self,
        causes: HashMap<i32, (Option<CancelCause>, Option<DeadlineCause>)>,
    ) {
        self.cancelled_step_causes = causes;
    }

    /// Records the cancel or deadline cause for one cancelled step in memory.
    pub fn record_step_cancel_cause(
        &mut self,
        step_seq: i32,
        cancel_cause: Option<CancelCause>,
        deadline_cause: Option<DeadlineCause>,
    ) {
        self.cancelled_step_causes
            .insert(step_seq, (cancel_cause, deadline_cause));
    }

    /// Whether every recorded step of the active segment was replayed: no
    /// recorded step is at or after the next step number.
    pub fn journal_replayed(&self) -> bool {
        self.recorded_steps.range(self.next_seq..).next().is_none()
    }

    /// Validates that a durable body returning normally (completion, failure,
    /// `new_segment`, or yield) neither swallowed a suspend signal nor stopped
    /// early with unconsumed recorded steps still in the active segment.
    pub fn verify_body_return_complete(&self) -> Result<(), ReplayMismatch> {
        if let Some(sig) = &self.armed_suspend {
            return Err(ReplayMismatch::of(
                sig.step_seq,
                QuarantineDetail::DurableSuspendSwallowed {
                    suspended_step: sig.step_seq,
                    next_call: NextCall::BodyReturned,
                },
            ));
        }
        if let Some((&unconsumed_seq, step)) = self.recorded_steps.range(self.next_seq..).next() {
            return Err(ReplayMismatch::of(
                unconsumed_seq,
                QuarantineDetail::journal_mismatch(
                    unconsumed_seq,
                    &returned_at(step),
                    CodeAtStep::Returned,
                ),
            ));
        }
        Ok(())
    }

    /// Decodes the persisted outcome of the ended step `step_seq` through
    /// `ValueCodec` or error envelope framing. Every caller reads the step as
    /// ended (or as a replayed record, which is written ended), so a step
    /// that is not in the segment or has not ended is a record that does not
    /// read, never an outcome by default.
    ///
    /// Errors: [`OutcomeNotDecoded::RecordUnreadable`] naming the step when the
    /// step is not in the active segment, has not ended, or its stored payload
    /// does not read; [`OutcomeNotDecoded::CodecFailed`] when the codec failed.
    pub fn decode_outcome(
        &self,
        step_seq: i32,
        codec: &dyn ValueCodec,
        root_workflow_run_id: Uuid,
        success_role: CodecRole,
    ) -> Result<DurableStepOutcome, OutcomeNotDecoded> {
        let Some(step) = self.recorded_steps.get(&step_seq) else {
            return Err(ReplayMismatch::of(
                step_seq,
                QuarantineDetail::record_unreadable(
                    UnreadableRecord::StepOutcome,
                    &format!("step {step_seq} is not in the active segment: it has no outcome"),
                ),
            )
            .into());
        };
        match step.state {
            DurableStepState::Pending | DurableStepState::Ready | DurableStepState::Started => {
                return Err(ReplayMismatch::of(
                    step_seq,
                    QuarantineDetail::record_unreadable(
                        UnreadableRecord::StepOutcome,
                        &format!(
                            "step {step_seq} ({}) has not ended (state {}): it has no outcome",
                            step.kind.label(),
                            step.state.to_db_code()
                        ),
                    ),
                )
                .into());
            }
            DurableStepState::Cancelled => {
                let Some((cancel_cause, deadline_cause)) =
                    self.cancelled_step_causes.get(&step_seq).copied()
                else {
                    if step.kind.carries_cancel_cause() {
                        return Err(ReplayMismatch::of(
                            step_seq,
                            QuarantineDetail::record_unreadable(
                                UnreadableRecord::StepOutcome,
                                &format!(
                                    "cancelled step {step_seq} ({}) has no cancel cause",
                                    step.kind.label()
                                ),
                            ),
                        )
                        .into());
                    }
                    return Ok(DurableStepOutcome::Cancelled {
                        ended_at: step.ended_at,
                        cancel_cause: None,
                        deadline_cause: None,
                    });
                };
                return Ok(DurableStepOutcome::Cancelled {
                    ended_at: step.ended_at,
                    cancel_cause,
                    deadline_cause,
                });
            }
            DurableStepState::Skipped => {
                return Ok(DurableStepOutcome::Cancelled {
                    ended_at: step.ended_at,
                    cancel_cause: None,
                    deadline_cause: None,
                });
            }
            DurableStepState::KeptRunning => {
                let (Some(child), Some(parent_ended_at)) =
                    (step.child_workflow_run_id, step.ended_at)
                else {
                    return Err(ReplayMismatch::of(
                        step_seq,
                        QuarantineDetail::record_unreadable(
                            UnreadableRecord::StepOutcome,
                            &format!("kept step {step_seq} names no child run or no end time of its parent"),
                        ),
                    )
                    .into());
                };
                return Ok(DurableStepOutcome::KeptRunning {
                    child,
                    parent_ended_at,
                });
            }
            DurableStepState::Succeeded | DurableStepState::Failed => {}
        }

        let Some(raw) = self.recorded_outcomes.get(&step_seq) else {
            // Sleeps and stop_steps succeed with no outcome payload row required.
            if step.state == DurableStepState::Succeeded && step.kind.succeeds_without_outcome_row()
            {
                return Ok(DurableStepOutcome::Succeeded(Vec::new()));
            }
            return Err(ReplayMismatch::of(
                step_seq,
                QuarantineDetail::record_unreadable(
                    UnreadableRecord::StepOutcome,
                    &format!(
                        "ended step {} ({}) is missing its step outcome row",
                        step_seq,
                        step.kind.label()
                    ),
                ),
            )
            .into());
        };

        let Some(envelope) = raw.envelope.as_deref() else {
            return Err(ReplayMismatch::of(
                step_seq,
                QuarantineDetail::record_unreadable(
                    UnreadableRecord::StepOutcome,
                    &format!(
                        "step {} outcome has NULL envelope without signal payload",
                        step_seq
                    ),
                ),
            )
            .into());
        };

        match raw.outcome_kind {
            1 => {
                let plain = decode_stored_bytes(
                    Some(codec),
                    envelope,
                    &CodecContext {
                        root: CodecRoot::workflow_run(root_workflow_run_id),
                        role: success_role,
                    },
                )
                .map_err(|cause| OutcomeNotDecoded::of(step_seq, "the stored outcome", cause))?;
                Ok(DurableStepOutcome::Succeeded(plain))
            }
            2 => {
                let decoded_err = decode_step_error_envelope(envelope).map_err(|err| {
                    ReplayMismatch::of(
                        step_seq,
                        QuarantineDetail::record_unreadable(
                            UnreadableRecord::StepOutcome,
                            &format!("failed to decode error envelope of step {step_seq}: {err}"),
                        ),
                    )
                })?;
                let error_data = match decoded_err.data_stored {
                    Some(stored_data) => Some(
                        decode_stored_bytes(
                            Some(codec),
                            &stored_data,
                            &CodecContext {
                                root: CodecRoot::workflow_run(root_workflow_run_id),
                                role: CodecRole::ErrorData,
                            },
                        )
                        .map_err(|cause| {
                            OutcomeNotDecoded::of(step_seq, "the error data", cause)
                        })?,
                    ),
                    None => None,
                };
                let error_code = raw.error_code.clone().unwrap_or(decoded_err.code);
                let deadline_cause = DeadlineCause::from_str_code(&error_code);
                Ok(DurableStepOutcome::Failed {
                    error_code,
                    error_message: decoded_err.message,
                    error_data,
                    ended_at: step.ended_at,
                    deadline_cause,
                })
            }
            other => Err(ReplayMismatch::of(
                step_seq,
                QuarantineDetail::record_unreadable(
                    UnreadableRecord::StepOutcome,
                    &format!("unknown step outcome_kind {other} on step {step_seq}"),
                ),
            )
            .into()),
        }
    }
}

/// Whether `recorded` is the marker of the patch `patch_id`. Pure.
fn is_patch_marker_of(recorded: &RecordedStepRow, patch_id: &str) -> bool {
    recorded.kind == DurableStepKind::RecordedValue
        && recorded.metadata.as_ref().is_some_and(|meta| {
            meta.record_subtype == DurableRecordSubtype::Patch && meta.target_name == patch_id
        })
}

/// Checks one live durable call against its persisted journal row at `seq`:
/// `JournalMismatch` (`2`) for another call, and `StepInputChanged` (`3`) for
/// the same call with another input. The words of both are in
/// [`super::replay_words`].
fn verify_replay_match(
    seq: i32,
    op: &DurableReplayOp<'_>,
    recorded: &RecordedStepRow,
) -> Result<(), ReplayMismatch> {
    if !is_recorded_call(seq, op, recorded)? {
        return Err(ReplayMismatch::of(
            seq,
            QuarantineDetail::journal_mismatch(seq, &another_call(recorded, op), code_at_step(op)),
        ));
    }
    match op.input_digest() {
        Some(live) if recorded.input_digest != Some(live) => Err(ReplayMismatch::of(
            seq,
            QuarantineDetail::step_input_changed(seq, &another_input(op), code_at_step(op)),
        )),
        Some(_) | None => Ok(()),
    }
}

/// Whether the record at `seq` is the call `op`: its kind, the name that the
/// code gave it, the version of a child run, what a recorded value is, and the
/// steps of a stop. A record with no name of the call says nothing about the
/// name: the input digest, which covers it, decides.
///
/// Errors: `RecordUnreadable` for a recorded value with no metadata.
fn is_recorded_call(
    seq: i32,
    op: &DurableReplayOp<'_>,
    recorded: &RecordedStepRow,
) -> Result<bool, ReplayMismatch> {
    if recorded.kind != op.step_kind() {
        return Ok(false);
    }
    let meta = recorded.metadata.as_ref();
    let has_name = |name: &str| meta.is_none_or(|meta| meta.target_name == name);
    match op {
        DurableReplayOp::TaskStep { task_name, .. }
        | DurableReplayOp::InlineStep { task_name, .. }
        | DurableReplayOp::DatabaseStep { task_name, .. } => Ok(has_name(task_name)),
        DurableReplayOp::ChildWorkflow {
            workflow_name,
            version,
            ..
        } => Ok(has_name(workflow_name) && meta.is_none_or(|meta| meta.target_version == *version)),
        DurableReplayOp::Publish { name, .. } => Ok(has_name(name)),
        DurableReplayOp::RecordedCall { target, .. } => Ok(has_name(target)),
        DurableReplayOp::Sleep { .. }
        | DurableReplayOp::WaitFirst { .. }
        | DurableReplayOp::WaitAll { .. } => Ok(true),
        DurableReplayOp::StopSteps { member_step_seqs } => {
            Ok(recorded.wait_member_step_seqs.as_deref() == Some(*member_step_seqs))
        }
        DurableReplayOp::Record => is_record_of(
            seq,
            DurableRecordSubtype::UserRecord,
            USER_RECORD_NAME,
            recorded,
        ),
        DurableReplayOp::Patch { patch_id } => {
            is_record_of(seq, DurableRecordSubtype::Patch, patch_id, recorded)
        }
        DurableReplayOp::Now => is_record_of(seq, DurableRecordSubtype::Now, NOW_NAME, recorded),
        DurableReplayOp::NewId => {
            is_record_of(seq, DurableRecordSubtype::NewId, NEW_ID_NAME, recorded)
        }
        DurableReplayOp::SegmentRefusal => is_record_of(
            seq,
            DurableRecordSubtype::SegmentRefusal,
            SEGMENT_REFUSAL_NAME,
            recorded,
        ),
    }
}

/// Whether the recorded value at `seq` is a `subtype` with the name `name`.
fn is_record_of(
    seq: i32,
    subtype: DurableRecordSubtype,
    name: &str,
    recorded: &RecordedStepRow,
) -> Result<bool, ReplayMismatch> {
    let Some(meta) = &recorded.metadata else {
        return Err(ReplayMismatch::of(
            seq,
            QuarantineDetail::record_unreadable(
                UnreadableRecord::RecordedValue,
                &format!("recorded value step {seq} is missing step metadata"),
            ),
        ));
    };
    Ok(meta.record_subtype == subtype && meta.target_name == name)
}

#[cfg(test)]
mod released_step_tests {
    use super::*;
    use perennial_core_model::core::value_codec::NoValueCodec;

    fn released_step(
        child_workflow_run_id: Option<Uuid>,
        ended_at: Option<DateTime<Utc>>,
    ) -> RecordedStepRow {
        step_in(
            DurableStepState::KeptRunning,
            child_workflow_run_id,
            ended_at,
        )
    }

    fn step_in(
        state: DurableStepState,
        child_workflow_run_id: Option<Uuid>,
        ended_at: Option<DateTime<Utc>>,
    ) -> RecordedStepRow {
        RecordedStepRow {
            step_seq: 1,
            kind: DurableStepKind::ChildWorkflow,
            state,
            segment: 1,
            task_run_id: None,
            child_workflow_run_id,
            input_digest: None,
            due_at: None,
            started_at: None,
            ended_at,
            ended_rank: None,
            wait_member_step_seqs: None,
            remaining_members: None,
            inline_attempt_claimed_at: None,
            inline_attempt_began_at: None,
            inline_attempt_claim_generation: None,
            metadata: None,
        }
    }

    fn decode(step: RecordedStepRow) -> Result<DurableStepOutcome, OutcomeNotDecoded> {
        let cursor = ReplayCursor::new(1, 0, None, vec![step], Vec::new());
        cursor.decode_outcome(1, &NoValueCodec, Uuid::nil(), CodecRole::Output)
    }

    fn unreadable_cause(refused: OutcomeNotDecoded) -> String {
        let OutcomeNotDecoded::RecordUnreadable(mismatch) = refused else {
            panic!("expected an unreadable record, got {refused:?}");
        };
        match mismatch.detail {
            QuarantineDetail::RecordUnreadable {
                record: UnreadableRecord::StepOutcome,
                cause,
            } => cause.as_str().to_owned(),
            other => panic!("expected an unreadable step outcome, got {other:?}"),
        }
    }

    #[test]
    fn a_released_step_decodes_with_its_child_run_and_its_release_time() {
        let child = Uuid::from_u128(7);
        let at = DateTime::<Utc>::from_timestamp_micros(1_700_000_000_000_001).expect("a time");
        assert_eq!(
            decode(released_step(Some(child), Some(at))).expect("decodes"),
            DurableStepOutcome::KeptRunning {
                child,
                parent_ended_at: at
            }
        );
    }

    /// A caller asks the outcome of a step that it read as ended; a step that
    /// has not ended quarantines the run, never answers a cancelled step.
    #[test]
    fn a_step_that_has_not_ended_is_an_unreadable_record_not_a_cancelled_step() {
        for state in [
            DurableStepState::Pending,
            DurableStepState::Ready,
            DurableStepState::Started,
        ] {
            let cause = unreadable_cause(decode(step_in(state, None, None)).expect_err("refused"));
            assert!(cause.contains("has not ended"), "{cause}");
            assert!(cause.contains("step 1"), "{cause}");
        }
    }

    /// A replayed record names its step; a step outside the active segment
    /// quarantines the run, never answers an empty successful value.
    #[test]
    fn a_step_outside_the_segment_is_an_unreadable_record_not_an_empty_success() {
        let cursor = ReplayCursor::new(1, 0, None, Vec::new(), Vec::new());
        let cause = unreadable_cause(
            cursor
                .decode_outcome(1, &NoValueCodec, Uuid::nil(), CodecRole::RecordedValue)
                .expect_err("refused"),
        );
        assert!(cause.contains("not in the active segment"), "{cause}");
    }

    #[test]
    fn a_released_step_without_its_child_run_or_release_time_is_an_unreadable_record() {
        let at = DateTime::<Utc>::from_timestamp_micros(1_700_000_000_000_001).expect("a time");
        for step in [
            released_step(None, Some(at)),
            released_step(Some(Uuid::from_u128(7)), None),
        ] {
            let _cause = unreadable_cause(decode(step).expect_err("a refusal"));
        }
    }
}
