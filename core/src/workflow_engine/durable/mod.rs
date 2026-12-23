//! Durable function execution engine: frontier state, deterministic replay,
//! segments, `record` / `patch`, in-process inline steps, transactional
//! database steps (a body past its time gets a cancel request), `stop_steps`,
//! durable publish, and durable child workflow runs.
//!
//! Locking & transaction invariants:
//! - Every workflow-run state mutation acquires locks in global order:
//!   1. `horsies_workflow_runs_<leaf>` row `FOR UPDATE` naming both primary-key
//!      columns `(id, retention_class_id)`.
//!   2. Workflow run advisory lock `X(R)` (`1213354823`).
//!   3. Run-limit key advisory locks (`1213354828`) in ascending key order.
//!   4. In-flight queue / open-wait / inbox rows.
//! - Every task-run attempt end and superseded attempt (including inline
//!   `invocation = 2` and database `invocation = 3` steps) flows exclusively
//!   through `horsies_end_task_run_batch`.
//! - Every workflow-run terminal end flows exclusively through
//!   `horsies_end_workflow_run`.
//! - Every `INSERT INTO horsies_task_runs`, `horsies_workflow_runs`, and
//!   `horsies_workflow_run_events` pairs atomically with `horsies_feed_pending`
//!   in the same SQL statement.

mod body_panic;
#[cfg(test)]
mod broken_row_tests;
#[cfg(test)]
mod changed_input_tests;
#[cfg(test)]
mod claim_fence_tests;
#[cfg(test)]
mod context_wire_not_known_tests;
#[cfg(test)]
mod context_wire_tests;
pub mod database_step;
#[cfg(test)]
mod database_step_fault_tests;
#[cfg(test)]
mod end_cause_tests;
#[cfg(test)]
mod end_statement_tests;
#[cfg(test)]
mod engine_failure_tests;
#[cfg(test)]
mod exactly_once_tests;
pub mod frontier;
#[cfg(test)]
mod host_contract_tests;
#[cfg(test)]
mod hosted_step_tests;
#[cfg(test)]
mod inline_attempt_work_tests;
#[cfg(test)]
mod inline_end_rules_tests;
pub mod inline_step;
#[cfg(test)]
mod inline_step_app_tests;
mod input_change;
pub mod invalid_call;
pub(crate) mod journal_state;
pub(crate) mod linger;
#[cfg(test)]
mod linger_due_time_tests;
#[cfg(test)]
mod lost_inline_end_tests;
pub(crate) mod observed_definitions;
pub(crate) mod origin;
#[cfg(test)]
mod part4_facts_tests;
#[cfg(test)]
mod pause_new_work_tests;
#[cfg(test)]
mod paused_queue_timer_tests;
pub mod recorded_calls;
#[cfg(test)]
mod refused_calls_tests;
pub(crate) mod registry_cache;
pub mod replay;
#[cfg(test)]
mod replay_test_op_tests;
mod replay_words;
#[cfg(test)]
mod return_settle_tests;
#[cfg(test)]
mod run_end_tests;
pub mod segments;
#[cfg(test)]
mod semantics_tests;
#[cfg(test)]
mod started_step_tests;
#[cfg(test)]
mod step_attempt_tests;
#[cfg(test)]
mod step_cancel_tests;
#[cfg(test)]
mod step_change_tests;
pub(crate) mod step_deadline;
pub(crate) mod step_definitions;
mod step_ends;
pub(crate) mod step_hooks;
#[cfg(test)]
mod step_pool_tests;
mod step_retry;
#[cfg(test)]
mod step_run_lock_tests;
#[cfg(test)]
mod step_run_read_tests;
#[cfg(test)]
mod step_set_tests;
pub(crate) mod step_without_body;
#[cfg(test)]
mod step_without_body_tests;
mod steps_between_attempts;
#[cfg(test)]
mod steps_page_tests;
pub use step_retry::StepRetry;
#[cfg(test)]
pub use step_retry::StepRetryPolicy;
pub mod version_move;
pub mod waits;
#[cfg(test)]
mod wake_up_work_tests;

#[cfg(test)]
mod tests;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    column, execute_in, execute_unnamed_in, query_in, query_unnamed_in, RowDecodeError,
    StatementLog,
};
use crate::broker::error::BrokerError;
use crate::catalog::{QuarantineReason, WorkflowEventKind, WorkflowRunState};
use crate::core::task::error::ErrorCodeText;
use crate::core::value_codec::{
    encode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec, ValueCodecError,
};
use crate::db::{ParameterType, StatementFailure, Transaction, TypedStatement, WorkDeadline};
use crate::workflow_engine::args_merge::encode_step_error_envelope;
use crate::workflow_engine::graph_runtime::ChildAtParentEnd;
use crate::workflow_engine::quarantine::{
    render_quarantine_detail, QuarantineDetail, UnreadableRecord,
};
use crate::workflow_engine::step_events::{record_durable_step_change_in, StepEventScope};

pub(crate) use database_step::{
    database_step_app_database, execute_database_step, DatabaseStepTarget, DatabaseStepTx, StepPool,
};
pub use database_step::{
    DatabaseStepBodyError, DatabaseStepConfig, DatabaseStepOutcome, DatabaseStepRequest,
};
pub(crate) use frontier::{
    drive_hosted_wake_up, run_durable_wake_up, run_hosted_wake_up, DurableContext,
    DurableRunOptions, DurableTurnEnd, KeptFront, RunEndNote,
};
pub use frontier::{
    DurableChildRequest, DurableSleepRequest, DurableTaskRequest, DurableWakeUpReport, RecordBegun,
    RecordComputed, RecordSlot, SegmentLoad,
};
pub(crate) use inline_step::{execute_inline_step, reconcile_lost_inline_steps_in_tx};
pub use inline_step::{
    InlineAttemptFacts, InlineStepBodyError, InlineStepConfig, InlineStepOutcome,
    InlineStepRequest, LostInlineRecoveryReport,
};
pub use invalid_call::{CodedArgument, InvalidDurableCall, StepHandleArgument};
pub(crate) use linger::{LingerWait, LingerWindow, NextDue};
pub use origin::{HookSubject, WorkflowRunOrigin};
pub(crate) use origin::{OriginFacts, RunLineage};
pub use replay::{
    compute_durable_input_digest, compute_sleep_input_digest, decode_recorded_id,
    decode_recorded_now, encode_recorded_id, encode_recorded_now, is_patch_marker_payload,
    DurableReplayOp, RecordedStepOutcomeRow, RecordedStepRow, ReplayCursor, ReplayDecision,
    ReplayMismatch, USER_RECORD_NAME,
};
pub(crate) use segments::commit_new_segment;
pub use segments::{
    check_segment_capacity, NewSegmentError, NewSegmentRequest, SegmentTransitionOutcome,
};
pub use version_move::MoveDifference;

/// Magic prefix for engine-encoded durable step metadata stored in
/// `horsies_workflow_run_steps.static_input` (`segment IS NOT NULL`).
const DURABLE_STEP_META_MAGIC: &[u8; 4] = b"HDS1";

/// Engine error code written when a task run is cancelled via `stop_steps`.
pub const ERROR_CODE_STOPPED_BY_WORKFLOW_CODE: &str = "STOPPED_BY_WORKFLOW_CODE";
/// Engine error code written when a task run is cancelled by its workflow ending.
pub const ERROR_CODE_CANCELLED_BY_WORKFLOW_ENDING: &str = "CANCELLED_BY_WORKFLOW_ENDING";
/// Engine error code written when a `record()` value exceeds `RECORDED_VALUE_MAXIMUM`.
pub const ERROR_CODE_VALUE_TOO_LARGE_TO_RECORD: &str = "VALUE_TOO_LARGE_TO_RECORD";
/// Engine error code written when a `publish()` value exceeds `stored_value_limit`.
pub const ERROR_CODE_VALUE_TOO_LARGE_TO_PUBLISH: &str = "VALUE_TOO_LARGE_TO_PUBLISH";

// ---------------------------------------------------------------------------
// Step kind & state codes matching `horsies_workflow_run_steps` CHECKs verbatim
// ---------------------------------------------------------------------------

/// Step kind codes matching `horsies_workflow_run_steps.kind` (`1..=19`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i16)]
pub enum DurableStepKind {
    QueuedTask = 1,
    InlineTask = 2,
    DatabaseTask = 3,
    ChildWorkflow = 4,
    Sleep = 5,
    SignalWait = 6,
    RecordedCommand = 7,
    PublishedValue = 8,
    RecordedValue = 9,
    SignalReply = 10,
    RecordedRead = 11,
    SignalOrStart = 12,
    WaitFirst = 13,
    WaitAll = 14,
    StopSteps = 15,
    Signal = 16,
    JoinNode = 17,
    Send = 18,
    Start = 19,
}

impl DurableStepKind {
    pub const fn to_db_code(self) -> i16 {
        self as i16
    }

    /// Whether a step of this kind succeeds with no outcome row: a sleep and
    /// a `stop_steps` end with no value. Pure.
    pub const fn succeeds_without_outcome_row(self) -> bool {
        match self {
            Self::Sleep | Self::StopSteps => true,
            Self::QueuedTask
            | Self::InlineTask
            | Self::DatabaseTask
            | Self::ChildWorkflow
            | Self::SignalWait
            | Self::RecordedCommand
            | Self::PublishedValue
            | Self::RecordedValue
            | Self::SignalReply
            | Self::RecordedRead
            | Self::SignalOrStart
            | Self::WaitFirst
            | Self::WaitAll
            | Self::Signal
            | Self::JoinNode
            | Self::Send
            | Self::Start => false,
        }
    }

    /// Whether the step row holds its [`DurableStepMetadata`] `"HDS1"` record
    /// in `static_input`. The wait steps hold their stored members there
    /// instead, and the sleeps and the stop hold none. Pure.
    pub const fn carries_metadata(self) -> bool {
        match self {
            Self::QueuedTask
            | Self::InlineTask
            | Self::DatabaseTask
            | Self::ChildWorkflow
            | Self::RecordedCommand
            | Self::PublishedValue
            | Self::RecordedValue
            | Self::SignalReply
            | Self::RecordedRead
            | Self::SignalOrStart
            | Self::Signal
            | Self::Send
            | Self::Start => true,
            Self::Sleep
            | Self::SignalWait
            | Self::WaitFirst
            | Self::WaitAll
            | Self::StopSteps
            | Self::JoinNode => false,
        }
    }

    /// Whether a cancelled step of this kind always names its cancel cause:
    /// the kinds whose work ended cancelled with a stopper, or a sleep stopped
    /// by workflow code. The other kinds carry none by design. Pure.
    pub const fn carries_cancel_cause(self) -> bool {
        match self {
            Self::QueuedTask
            | Self::InlineTask
            | Self::DatabaseTask
            | Self::ChildWorkflow
            | Self::Sleep => true,
            Self::SignalWait
            | Self::RecordedCommand
            | Self::PublishedValue
            | Self::RecordedValue
            | Self::SignalReply
            | Self::RecordedRead
            | Self::SignalOrStart
            | Self::WaitFirst
            | Self::WaitAll
            | Self::StopSteps
            | Self::Signal
            | Self::JoinNode
            | Self::Send
            | Self::Start => false,
        }
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::QueuedTask),
            2 => Some(Self::InlineTask),
            3 => Some(Self::DatabaseTask),
            4 => Some(Self::ChildWorkflow),
            5 => Some(Self::Sleep),
            6 => Some(Self::SignalWait),
            7 => Some(Self::RecordedCommand),
            8 => Some(Self::PublishedValue),
            9 => Some(Self::RecordedValue),
            10 => Some(Self::SignalReply),
            11 => Some(Self::RecordedRead),
            12 => Some(Self::SignalOrStart),
            13 => Some(Self::WaitFirst),
            14 => Some(Self::WaitAll),
            15 => Some(Self::StopSteps),
            16 => Some(Self::Signal),
            17 => Some(Self::JoinNode),
            18 => Some(Self::Send),
            19 => Some(Self::Start),
            _ => None,
        }
    }

    /// Whether a task run carries the state of a step of this kind: the step
    /// ends when its task run ends, and the task run has its own feed events.
    /// Every other kind is a step with no task run: it writes its own step
    /// change event.
    pub const fn carries_task_run(self) -> bool {
        match self {
            Self::QueuedTask | Self::InlineTask | Self::DatabaseTask => true,
            Self::ChildWorkflow
            | Self::Sleep
            | Self::SignalWait
            | Self::RecordedCommand
            | Self::PublishedValue
            | Self::RecordedValue
            | Self::SignalReply
            | Self::RecordedRead
            | Self::SignalOrStart
            | Self::WaitFirst
            | Self::WaitAll
            | Self::StopSteps
            | Self::Signal
            | Self::JoinNode
            | Self::Send
            | Self::Start => false,
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::QueuedTask => "queued_task",
            Self::InlineTask => "inline_task",
            Self::DatabaseTask => "database_task",
            Self::ChildWorkflow => "child_workflow",
            Self::Sleep => "sleep",
            Self::SignalWait => "signal_wait",
            Self::RecordedCommand => "recorded_command",
            Self::PublishedValue => "published_value",
            Self::RecordedValue => "recorded_value",
            Self::SignalReply => "signal_reply",
            Self::RecordedRead => "recorded_read",
            Self::SignalOrStart => "signal_or_start",
            Self::WaitFirst => "wait_first",
            Self::WaitAll => "wait_all",
            Self::StopSteps => "stop_steps",
            Self::Signal => "signal",
            Self::JoinNode => "join_node",
            Self::Send => "send",
            Self::Start => "start",
        }
    }
}

/// Step state codes matching `horsies_workflow_run_steps.state` (`1..=8`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i16)]
pub enum DurableStepState {
    Pending = 1,
    Ready = 2,
    Started = 3,
    Succeeded = 4,
    Failed = 5,
    Skipped = 6,
    Cancelled = 7,
    Released = 8,
}

impl DurableStepState {
    pub const fn to_db_code(self) -> i16 {
        self as i16
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::Pending),
            2 => Some(Self::Ready),
            3 => Some(Self::Started),
            4 => Some(Self::Succeeded),
            5 => Some(Self::Failed),
            6 => Some(Self::Skipped),
            7 => Some(Self::Cancelled),
            8 => Some(Self::Released),
            _ => None,
        }
    }

    pub const fn is_ended(self) -> bool {
        (self as i16) >= 4
    }
}

/// Sub-classification for `kind = 9` (`RecordedValue`) durable steps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(u8)]
pub enum DurableRecordSubtype {
    #[default]
    UserRecord = 0,
    Patch = 1,
    Now = 2,
    NewId = 3,
    /// The refusal of a `new_segment` call: it names the open steps that
    /// the call met, so a replay gives the same refusal.
    SegmentRefusal = 4,
}

impl DurableRecordSubtype {
    pub const fn to_u8(self) -> u8 {
        self as u8
    }

    pub const fn from_u8(raw: u8) -> Option<Self> {
        match raw {
            0 => Some(Self::UserRecord),
            1 => Some(Self::Patch),
            2 => Some(Self::Now),
            3 => Some(Self::NewId),
            4 => Some(Self::SegmentRefusal),
            _ => None,
        }
    }
}

/// Compact engine metadata stored in `horsies_workflow_run_steps.static_input`
/// for durable function steps (`segment IS NOT NULL`).
///
/// Allows replay verification to distinguish `JOURNAL_MISMATCH` (target name,
/// version, patch ID, or record subtype changed) from `STEP_INPUT_CHANGED`
/// (same operation & target identity, changed `input_digest`), and lets
/// `ENDING` drain determine `ChildAtParentEnd` without replaying user code.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableStepMetadata {
    pub target_name: String,
    pub target_version: Option<i16>,
    pub when_parent_ends: ChildAtParentEnd,
    pub record_subtype: DurableRecordSubtype,
}

impl DurableStepMetadata {
    pub fn for_target(target_name: impl Into<String>) -> Self {
        Self {
            target_name: target_name.into(),
            target_version: None,
            when_parent_ends: ChildAtParentEnd::Cancel,
            record_subtype: DurableRecordSubtype::UserRecord,
        }
    }

    pub fn for_child(
        workflow_name: impl Into<String>,
        version: Option<i16>,
        when_parent_ends: ChildAtParentEnd,
    ) -> Self {
        Self {
            target_name: workflow_name.into(),
            target_version: version,
            when_parent_ends,
            record_subtype: DurableRecordSubtype::UserRecord,
        }
    }

    pub fn for_record(name: impl Into<String>, subtype: DurableRecordSubtype) -> Self {
        Self {
            target_name: name.into(),
            target_version: None,
            when_parent_ends: ChildAtParentEnd::Cancel,
            record_subtype: subtype,
        }
    }

    /// Encodes metadata into compact `"HDS1"` binary framing.
    pub fn encode(&self) -> Vec<u8> {
        let name_bytes = self.target_name.as_bytes();
        let name_len = u32::try_from(name_bytes.len()).unwrap_or(u32::MAX);
        let mut out = Vec::with_capacity(4 + 1 + 1 + 1 + 2 + 4 + name_bytes.len());
        out.extend_from_slice(DURABLE_STEP_META_MAGIC);
        let policy_byte: u8 = match self.when_parent_ends {
            ChildAtParentEnd::Cancel => 0,
            ChildAtParentEnd::KeepRunning => 1,
        };
        out.push(policy_byte);
        out.push(self.record_subtype.to_u8());
        match self.target_version {
            Some(ver) => {
                out.push(1);
                out.extend_from_slice(&ver.to_be_bytes());
            }
            None => {
                out.push(0);
            }
        }
        out.extend_from_slice(&name_len.to_be_bytes());
        out.extend_from_slice(&name_bytes[..name_len as usize]);
        out
    }

    /// Decodes compact `"HDS1"` metadata bytes.
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < 4 + 1 + 1 + 1 + 4 {
            return None;
        }
        if &bytes[0..4] != DURABLE_STEP_META_MAGIC {
            return None;
        }
        let when_parent_ends = match bytes[4] {
            0 => ChildAtParentEnd::Cancel,
            1 => ChildAtParentEnd::KeepRunning,
            _ => return None,
        };
        let record_subtype = DurableRecordSubtype::from_u8(bytes[5])?;
        let mut pos = 6;
        let target_version = match bytes[pos] {
            0 => {
                pos += 1;
                None
            }
            1 => {
                pos += 1;
                if bytes.len() < pos + 2 {
                    return None;
                }
                let ver = i16::from_be_bytes([bytes[pos], bytes[pos + 1]]);
                pos += 2;
                Some(ver)
            }
            _ => return None,
        };
        if bytes.len() < pos + 4 {
            return None;
        }
        let name_len =
            u32::from_be_bytes([bytes[pos], bytes[pos + 1], bytes[pos + 2], bytes[pos + 3]])
                as usize;
        pos += 4;
        if bytes.len() != pos.checked_add(name_len)? {
            return None;
        }
        let target_name = std::str::from_utf8(&bytes[pos..]).ok()?.to_owned();
        Some(Self {
            target_name,
            target_version,
            when_parent_ends,
            record_subtype,
        })
    }
}

// ---------------------------------------------------------------------------
// Suspension signal, handles, body outcomes, and turn outcomes
// ---------------------------------------------------------------------------

/// Reason a durable function body suspended at its frontier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurableSuspendReason {
    WaitingOnStep,
    WaitingOnChild,
    WaitingOnSleep,
    WaitingOnStopSteps,
    WaitingOnInlineRetry,
    WaitingOnDatabaseStepRetry,
    WaitingOnOpenWait,
    /// A new recorded call of a run whose cancel, fail or deadline it accepted:
    /// the body suspends, and the next wake-up applies the stop.
    StopPending,
}

/// Internal suspension signal returned when a durable function awaits an
/// unfinished step, child, sleep, or `stop_steps` call.
///
/// User code must propagate this signal unmodified (never swallow it and keep
/// executing or return normally); swallowing triggers quarantine with
/// [`QuarantineReason::DurableSuspendSwallowed`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("durable function suspended at step {step_seq} ({reason:?})")]
pub struct DurableSuspendSignal {
    pub step_seq: i32,
    /// The claim generation of the wake-up that suspended; `None` for a dry
    /// replay, which holds no wake-up claim.
    pub wake_up_generation: Option<i64>,
    pub reason: DurableSuspendReason,
    pub next_due_at: Option<DateTime<Utc>>,
}

/// Handle to a started durable task step, child workflow, sleep, or stop call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DurableHandle {
    pub step_seq: i32,
    pub kind: DurableStepKind,
    pub task_run_id: Option<Uuid>,
    pub child_workflow_run_id: Option<Uuid>,
}

/// Decoded outcome of a completed, failed, cancelled, or released durable step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DurableStepOutcome {
    Succeeded(Vec<u8>),
    Failed {
        error_code: String,
        error_message: Option<String>,
        error_data: Option<Vec<u8>>,
        ended_at: Option<DateTime<Utc>>,
        deadline_cause: Option<crate::catalog::DeadlineCause>,
    },
    Cancelled {
        ended_at: Option<DateTime<Utc>>,
        cancel_cause: Option<crate::catalog::CancelCause>,
        deadline_cause: Option<crate::catalog::DeadlineCause>,
    },
    /// The parent run ended and left the child run running.
    Released {
        child: Uuid,
        released_at: DateTime<Utc>,
    },
}

/// The state of a run whose wake-up holds its claim, but which is not active.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeldRunNotActive {
    /// A pause command moved the run while its body ran.
    Paused,
    /// A cancel or fail command moved the run into its ending while its body ran.
    Ending,
}

/// Error returned by durable context operations or durable function bodies.
#[derive(Debug, thiserror::Error)]
pub enum DurableBodyError {
    /// Normal suspension unwinding out of the durable body to the wake-up host.
    #[error(transparent)]
    Suspend(#[from] DurableSuspendSignal),
    /// The run must be quarantined with this detail (a replay divergence, a
    /// swallowed suspension, a full segment, an unreadable record, a step
    /// outside its definitions, a deployment cause); its reason is the
    /// detail's.
    #[error("durable run quarantined: {}", render_quarantine_detail(.0))]
    Quarantine(QuarantineDetail),
    /// `new_segment(...)` refusal returned to user code (e.g. open steps remain).
    #[error(transparent)]
    NewSegment(#[from] NewSegmentError),
    /// Declared failure returned by user workflow code.
    #[error("durable workflow failed with {error_code}")]
    WorkflowFailed {
        error_code: String,
        error_message: Option<String>,
        error_data: Option<Vec<u8>>,
    },
    /// An argument of a durable context method that the call refuses, for one
    /// cause (for example a sleep of zero, or an empty `stop_steps` list).
    #[error("invalid durable call argument: {0}")]
    InvalidCall(InvalidDurableCall),
    /// Wake-up time limit or cancellation fired during an inline or database step.
    #[error("durable wake-up time limit fired during step {step_seq}")]
    WakeUpTimeLimit { step_seq: i32 },
    /// Wake-up generation fence was lost during a synchronous step commit.
    #[error("wake-up claim fence lost")]
    LostClaim,
    /// The wake-up holds its claim, but the run is not active: a pause was
    /// recorded under the held claim for a call that starts new work, or an
    /// ending was recorded for any call. Nothing of the call is written.
    #[error("the durable run is {state:?} while its wake-up holds the claim")]
    RunNotActive { state: HeldRunNotActive },
    /// Workflow run row or partition leaf no longer exists.
    #[error("workflow run or retention leaf absent")]
    RunAbsent,
    /// A call could not complete for a cause that can clear; nothing of the
    /// call is recorded, and the next wake-up replays to the call and makes it
    /// again.
    #[error("the call of step {step_seq} is deferred to the next wake-up: {cause:?}")]
    CallDeferred {
        step_seq: i32,
        cause: DeferredCallCause,
    },
    /// The replay of a pending version move differs from the recorded steps:
    /// nothing of the replay is written, and the wake-up refuses the move.
    #[error("the replay of the pending version differs from the recorded steps: {0:?}")]
    VersionMoveRefused(MoveDifference),
    /// Another version move committed while this wake-up replayed a pending
    /// version: its code is neither the run's version nor its pending one, so
    /// it writes nothing more and yields.
    #[error("another version move committed during the replay of the pending version")]
    VersionMoveSuperseded,
    /// Database / broker failure.
    #[error(transparent)]
    Broker(#[from] BrokerError),
    /// The database failure of a context call, as the body sees it: the text
    /// of the failure. The [`BrokerError`] itself stays in the seal of the
    /// context, which ends the wake-up with it. The engine reads this
    /// variant nowhere: a body that returns it ends under the seal.
    #[error("{}", .detail.as_str())]
    DatabaseFailureOfCall { detail: crate::refusal::BoundedText },
}

impl From<StatementFailure> for DurableBodyError {
    fn from(err: StatementFailure) -> Self {
        Self::Broker(BrokerError::from(err))
    }
}

impl From<RowDecodeError> for DurableBodyError {
    fn from(err: RowDecodeError) -> Self {
        Self::Broker(BrokerError::from(err))
    }
}

impl From<ContractBreach> for DurableBodyError {
    fn from(breach: ContractBreach) -> Self {
        Self::Broker(BrokerError::from(breach))
    }
}

/// Why a call of the body, or the start of the body, is deferred to the next
/// wake-up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeferredCallCause {
    /// The key of a signal-or-start named another run at each of `tries` tries.
    KeyMovedDuringCall { tries: u32 },
    /// The id range of the new run's id is not open in its retention class.
    IdRangeNotOpen {
        retention_class_id: i16,
        range_id: Option<i32>,
    },
    /// The end leaf of the task run that a cancel would end is not created
    /// yet; the partition maintenance creates it.
    TaskRunEndLeafMissing { task_run_id: Uuid },
    /// The value codec of this worker did not encode a value of the call, or
    /// did not decode the input of the run. The codec is code of the app: a
    /// later wake-up, or another worker, can have one that works.
    ValueCodecRefused,
}

/// Value returned by a durable function body closure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DurableBodyResult {
    /// Workflow completed with canonical plain output bytes.
    Completed(Vec<u8>),
    /// Workflow failed with a registered error code and optional message/data.
    Failed {
        error_code: String,
        error_message: Option<String>,
        error_data: Option<Vec<u8>>,
    },
    /// Workflow requested transition to the next segment with carried state.
    NewSegment {
        carry_bytes: Vec<u8>,
        target_version: Option<i16>,
    },
    /// Workflow explicitly yielded its seat back to the immediate queue.
    Yield,
    /// The code ends its run cancelled after a wait took the run's end request.
    CancelledByEndRequest(crate::workflow_engine::signals::EndRunCancelled),
}

/// Top-level result produced by [`run_durable_wake_up`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DurableTurnOutcome {
    /// The engine committed the suspend: the claim is gone.
    Suspend {
        steps_recorded: i32,
        next_due_at: Option<DateTime<Utc>>,
    },
    /// The body suspended at awaited steps and the engine kept the claim:
    /// nothing of the end is committed. The host lingers for `wait`, then
    /// runs the engine again in the same wake-up, or commits the suspend
    /// with `next_due_at` at the end of its linger time.
    Lingering {
        steps_recorded: i32,
        next_due_at: Option<DateTime<Utc>>,
        wait: LingerWait,
    },
    Yield {
        steps_recorded: i32,
    },
    /// The body asked for a new segment while a pause command had moved the
    /// run to paused: nothing of the segment is written, and the engine
    /// yielded the wake-up.
    RunPausedAtNewSegment {
        steps_recorded: i32,
    },
    /// A new-work call found the run paused under the held claim: nothing of
    /// the call is written, and the engine yielded the wake-up.
    RunPausedAtCall {
        steps_recorded: i32,
    },
    Completed {
        steps_recorded: i32,
    },
    Failed {
        steps_recorded: i32,
    },
    /// The run ended cancelled by its code after an end request.
    Cancelled {
        steps_recorded: i32,
    },
    Ending {
        steps_recorded: i32,
        open_steps_remaining: i32,
    },
    Quarantined {
        reason: QuarantineReason,
        steps_recorded: i32,
    },
    NewSegment {
        new_segment: i32,
        new_segment_first_seq: i32,
        steps_recorded: i32,
    },
    WakeUpTimeLimit {
        steps_recorded: i32,
    },
    /// The replay of the pending version differed: the move is cleared and the
    /// wake-up yielded to the route of the run's own version.
    VersionMoveRefused {
        difference: MoveDifference,
        steps_recorded: i32,
    },
    /// Another version move committed during the replay: nothing of either
    /// move was written, and the wake-up yielded.
    VersionMoveSuperseded {
        steps_recorded: i32,
    },
    LostClaim,
    /// The end of the run found it ended before, in another state than the
    /// end of this wake-up: nothing of this end is written.
    RunEndedInAnotherState,
    /// The release of the wake-up found its entry gone.
    WakeUpAbsent,
    /// The release of the wake-up found the run ended: it deleted the
    /// claimed entry and returned its permits.
    RunEndedAtRelease,
    RunAbsent,
}

// ---------------------------------------------------------------------------
// Durable published value persistence (kind = 8)
// ---------------------------------------------------------------------------

/// Result of recording a durable `publish(name, value)` step (`kind = 8`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DurablePublishOutcome {
    Published {
        step_seq: i32,
    },
    ValueTooLarge {
        step_seq: i32,
        stored_bytes: usize,
        limit_bytes: usize,
    },
}

static LOOKUP_WORKFLOW_VALUE_NAME: TypedStatement = TypedStatement::new(
    "durable_lookup_workflow_value_name",
    "SELECT value_name_id \
     FROM horsies.horsies_value_names \
     WHERE owner_kind = 2 AND workflow_id = $1 AND name = $2",
    &[ParameterType::Int4, ParameterType::Text],
);

static LOOKUP_ERROR_CODE_ID: TypedStatement = TypedStatement::new(
    "durable_lookup_error_code_id",
    "SELECT error_code_id FROM horsies.horsies_error_codes WHERE code = $1",
    &[ParameterType::Text],
);

static EMIT_DURABLE_PUBLISH_NOTICE: TypedStatement = TypedStatement::new(
    "durable_emit_publish_change_notice",
    "INSERT INTO horsies.horsies_run_change_notices ( \
         target_id, noticed_at, value_name_id, target_kind, fact_kind \
     ) \
     SELECT DISTINCT w.target_id, $2, w.value_name_id, 2::smallint, 3::smallint \
     FROM horsies.horsies_run_change_waiters w \
     WHERE w.target_id = $1 \
       AND w.target_kind = 2 \
       AND w.fact_kind = 3 \
       AND w.value_name_id = $3 \
     ON CONFLICT (target_id, fact_kind, value_name_id) DO NOTHING",
    &[
        ParameterType::Uuid,
        ParameterType::Timestamptz,
        ParameterType::Int4,
    ],
);

static OWE_DURABLE_RUN_CHANGE: TypedStatement = TypedStatement::new(
    "durable_owe_run_change",
    "SELECT horsies.horsies_owe_run_change($1)",
    &[ParameterType::Uuid],
);

/// Registers a code with the id after the highest one. It writes nothing, and
/// gives no row, when another writer holds the code or that id: the statement
/// waits for the end of that writer first.
static ENSURE_ERROR_CODE_ID: TypedStatement = TypedStatement::new(
    "durable_ensure_error_code_id",
    "INSERT INTO horsies.horsies_error_codes (error_code_id, code) \
     SELECT (coalesce(max(error_code_id), 0) + 1)::integer, $1 \
     FROM horsies.horsies_error_codes \
     ON CONFLICT DO NOTHING \
     RETURNING error_code_id",
    &[ParameterType::Text],
);

/// Resolves or registers the code of an engine catalog (a built-in code, a
/// cancel or deadline cause) in `horsies_error_codes`. Panics when `code` is
/// not an [`ErrorCodeText`] (see [`ErrorCodeText::engine_written`]).
pub(crate) async fn lookup_engine_error_code_id_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    code: &'static str,
    deadline: WorkDeadline,
) -> Result<i32, BrokerError> {
    lookup_error_code_id_in(tx, log, &ErrorCodeText::engine_written(code), deadline).await
}

/// The error code that a durable body or a step declares, or the refusal as
/// the [`DurableBodyError::InvalidCall`] of the call (the durable body is
/// quarantined as every invalid call is). Pure.
pub(crate) fn declared_error_code_of(code: &str) -> Result<ErrorCodeText, DurableBodyError> {
    ErrorCodeText::parse(code).map_err(|refusal| {
        DurableBodyError::InvalidCall(InvalidDurableCall::DeclaredErrorCodeRefused(refusal))
    })
}

/// The end of a durable body, with the refusal of its declared error code: a
/// body that ends failed with a code that is not an [`ErrorCodeText`] (as a
/// returned [`DurableBodyResult::Failed`] or as [`DurableBodyError::WorkflowFailed`])
/// ends as [`DurableBodyError::InvalidCall`], which quarantines the run. Any
/// other end is unchanged. Pure.
pub(crate) fn refuse_undeclarable_end_code(
    end: Result<DurableBodyResult, DurableBodyError>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let (Ok(DurableBodyResult::Failed {
        error_code: code, ..
    })
    | Err(DurableBodyError::WorkflowFailed {
        error_code: code, ..
    })) = &end
    else {
        return end;
    };
    declared_error_code_of(code)?;
    end
}

/// The error code `code` of the stored error of `holder`. Pure.
///
/// Errors: `code` breaks the rules of an error code.
pub(crate) fn stored_error_code_of(
    code: &str,
    holder: &str,
) -> Result<ErrorCodeText, ContractBreach> {
    ErrorCodeText::parse(code).map_err(|refusal| {
        ContractBreach::does_not_decode(
            format!("the error code of {holder}"),
            format!("its {} bytes are refused: {refusal}", code.len()),
        )
    })
}

/// Resolves or registers an error code name in `horsies_error_codes`, in a
/// READ COMMITTED transaction.
///
/// Two writers that register two new codes at once compute the same id. The
/// later one waits for the earlier one, writes nothing, and computes its id
/// again in a new snapshot. So each pass after the first one follows a commit
/// of another writer, and the deadline of the unit bounds the passes: a
/// statement after it fails.
pub(crate) async fn lookup_error_code_id_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    code: &ErrorCodeText,
    deadline: WorkDeadline,
) -> Result<i32, BrokerError> {
    let code = code.as_str();
    loop {
        for statement in [&LOOKUP_ERROR_CODE_ID, &ENSURE_ERROR_CODE_ID] {
            let bound = statement.bind().value(&code).finish();
            let rows = query_in(tx, log, &bound, deadline).await?;
            if let Some(row) = rows.first() {
                return Ok(column(row, statement, "error_code_id")?);
            }
        }
    }
}

/// Parameters for persisting a durable `publish` step (`kind = 8`).
pub(crate) struct DurablePublishWrite<'a> {
    pub workflow_run_id: Uuid,
    pub root_workflow_run_id: Uuid,
    pub workflow_id: i32,
    pub retention_class_id: i16,
    pub segment: i32,
    pub step_seq: i32,
    pub ended_rank: i32,
    pub name: &'a str,
    pub plain_value: &'a [u8],
    pub input_digest: Uuid,
    pub stored_value_limit: usize,
    pub steps_leaf: &'a str,
    pub outcomes_leaf: &'a str,
    pub published_leaf: &'a str,
    pub events_leaf: &'a str,
    /// The claim generation of the wake-up that writes the step.
    pub wake_up_generation: i64,
    pub now: DateTime<Utc>,
    pub codec: &'a dyn ValueCodec,
}

impl DurablePublishWrite<'_> {
    fn step_event_scope(&self) -> StepEventScope<'_> {
        StepEventScope {
            events_leaf: self.events_leaf,
            workflow_run_id: self.workflow_run_id,
            retention_class_id: self.retention_class_id,
            wake_up_generation: self.wake_up_generation,
        }
    }
}

/// The third value of a recorded publish when the commit owes the notice `run_change`: a caller
/// wait on the run listens for it, so every recorded publish owes it.
const NOTICE_OWED: bool = true;

/// Atomically records a durable `publish(name, value)` step (`kind = 8`), its
/// outcome row, its `horsies_workflow_run_published_values` upsert (the publish count of the
/// value rises by 1), the change notice for durable waiters (`fact_kind = 3`) when a waiter row
/// exists, and the notice `run_change` (always).
///
/// Returns `Ok(None)` if `name` is not registered for this workflow in
/// `horsies_value_names` (caller should quarantine / reject).
pub(crate) async fn persist_durable_publish_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    write: &DurablePublishWrite<'_>,
    deadline: WorkDeadline,
) -> Result<Option<(DurablePublishOutcome, Vec<u8>, bool)>, DurableBodyError> {
    let val_rows = query_in(
        tx,
        log,
        &LOOKUP_WORKFLOW_VALUE_NAME
            .bind()
            .value(&write.workflow_id)
            .value(&write.name)
            .finish(),
        deadline,
    )
    .await?;
    let Some(val_row) = val_rows.first() else {
        return Ok(None);
    };
    let value_name_id: i32 = column(val_row, &LOOKUP_WORKFLOW_VALUE_NAME, "value_name_id")?;

    let meta_bytes = DurableStepMetadata::for_target(write.name).encode();
    let encoded_res = encode_stored_bytes(
        Some(write.codec),
        write.plain_value,
        &CodecContext {
            root: CodecRoot::workflow_run(write.root_workflow_run_id),
            role: CodecRole::PublishedValue,
        },
        Some(write.stored_value_limit),
    );

    match encoded_res {
        Ok(stored_bytes) => {
            let insert_step_sql = format!(
                "INSERT INTO horsies.{} ( \
                     workflow_run_id, step_seq, retention_class_id, \
                     span_id, kind, state, segment, input_digest, \
                     started_at, ended_at, recorded_at, ended_rank, static_input, wake_up_span_id \
                 ) VALUES ( \
                     $1, $2, $3, \
                     horsies.horsies_step_span_id($1, $2), 8::smallint, 4::smallint, $4, $5, \
                     $6, $6, $6, $7, $8, horsies.horsies_active_wake_up_span_id($1, $3) \
                 )",
                write.steps_leaf
            );
            execute_unnamed_in(
                tx,
                log,
                "durable_insert_publish_step",
                &insert_step_sql,
                &[
                    ParameterType::Uuid,
                    ParameterType::Int4,
                    ParameterType::Int2,
                    ParameterType::Int4,
                    ParameterType::Uuid,
                    ParameterType::Timestamptz,
                    ParameterType::Int4,
                    ParameterType::Bytea,
                ],
                &[
                    &write.workflow_run_id,
                    &write.step_seq,
                    &write.retention_class_id,
                    &write.segment,
                    &write.input_digest,
                    &write.now,
                    &write.ended_rank,
                    &meta_bytes,
                ],
                deadline,
            )
            .await?;
            record_durable_step_change_in(
                tx,
                log,
                write.step_event_scope(),
                DurableStepKind::PublishedValue,
                write.step_seq,
                DurableStepState::Succeeded,
                write.now,
                deadline,
            )
            .await?;

            let insert_outcome_sql = format!(
                "INSERT INTO horsies.{} ( \
                     workflow_run_id, recorded_at, signal_seq, step_seq, \
                     error_code_id, outcome_kind, retention_class_id, envelope \
                 ) VALUES ($1, $2, NULL, $3, NULL, 1::smallint, $4, $5)",
                write.outcomes_leaf
            );
            execute_unnamed_in(
                tx,
                log,
                "durable_insert_publish_outcome",
                &insert_outcome_sql,
                &[
                    ParameterType::Uuid,
                    ParameterType::Timestamptz,
                    ParameterType::Int4,
                    ParameterType::Int2,
                    ParameterType::Bytea,
                ],
                &[
                    &write.workflow_run_id,
                    &write.now,
                    &write.step_seq,
                    &write.retention_class_id,
                    &stored_bytes,
                ],
                deadline,
            )
            .await?;

            let upsert_pub_sql = format!(
                "INSERT INTO horsies.{} AS pv ( \
                     workflow_run_id, set_at, value_name_id, step_seq, publish_count, retention_class_id \
                 ) VALUES ($1, $2, $3, $4, 1, $5) \
                 ON CONFLICT (workflow_run_id, value_name_id, retention_class_id) \
                 DO UPDATE SET set_at = EXCLUDED.set_at, step_seq = EXCLUDED.step_seq, \
                               publish_count = pv.publish_count + 1",
                write.published_leaf
            );
            execute_unnamed_in(
                tx,
                log,
                "durable_upsert_published_value",
                &upsert_pub_sql,
                &[
                    ParameterType::Uuid,
                    ParameterType::Timestamptz,
                    ParameterType::Int4,
                    ParameterType::Int4,
                    ParameterType::Int2,
                ],
                &[
                    &write.workflow_run_id,
                    &write.now,
                    &value_name_id,
                    &write.step_seq,
                    &write.retention_class_id,
                ],
                deadline,
            )
            .await?;

            let _noticed_durable_waiters = execute_in(
                tx,
                log,
                &EMIT_DURABLE_PUBLISH_NOTICE
                    .bind()
                    .value(&write.workflow_run_id)
                    .value(&write.now)
                    .value(&value_name_id)
                    .finish(),
                deadline,
            )
            .await?;
            let _owed = query_in(
                tx,
                log,
                &OWE_DURABLE_RUN_CHANGE
                    .bind()
                    .value(&write.workflow_run_id)
                    .finish(),
                deadline,
            )
            .await?;

            Ok(Some((
                DurablePublishOutcome::Published {
                    step_seq: write.step_seq,
                },
                stored_bytes,
                NOTICE_OWED,
            )))
        }
        Err(ValueCodecError::StoredSizeExceeded {
            actual: stored_bytes,
            limit: limit_bytes,
            ..
        }) => {
            let code_str = ERROR_CODE_VALUE_TOO_LARGE_TO_PUBLISH;
            let err_id = lookup_engine_error_code_id_in(tx, log, code_str, deadline).await?;
            let msg = format!(
                "published value {:?} size {} exceeds limit {}",
                write.name, stored_bytes, limit_bytes
            );
            let env = encode_step_error_envelope(code_str, Some(&msg), None);

            let insert_step_sql = format!(
                "INSERT INTO horsies.{} ( \
                     workflow_run_id, step_seq, retention_class_id, \
                     span_id, kind, state, segment, input_digest, \
                     started_at, ended_at, recorded_at, ended_rank, static_input, wake_up_span_id \
                 ) VALUES ( \
                     $1, $2, $3, \
                     horsies.horsies_step_span_id($1, $2), 8::smallint, 5::smallint, $4, $5, \
                     $6, $6, $6, $7, $8, horsies.horsies_active_wake_up_span_id($1, $3) \
                 )",
                write.steps_leaf
            );
            execute_unnamed_in(
                tx,
                log,
                "durable_insert_publish_failed_step",
                &insert_step_sql,
                &[
                    ParameterType::Uuid,
                    ParameterType::Int4,
                    ParameterType::Int2,
                    ParameterType::Int4,
                    ParameterType::Uuid,
                    ParameterType::Timestamptz,
                    ParameterType::Int4,
                    ParameterType::Bytea,
                ],
                &[
                    &write.workflow_run_id,
                    &write.step_seq,
                    &write.retention_class_id,
                    &write.segment,
                    &write.input_digest,
                    &write.now,
                    &write.ended_rank,
                    &meta_bytes,
                ],
                deadline,
            )
            .await?;
            record_durable_step_change_in(
                tx,
                log,
                write.step_event_scope(),
                DurableStepKind::PublishedValue,
                write.step_seq,
                DurableStepState::Failed,
                write.now,
                deadline,
            )
            .await?;

            let insert_outcome_sql = format!(
                "INSERT INTO horsies.{} ( \
                     workflow_run_id, recorded_at, signal_seq, step_seq, \
                     error_code_id, outcome_kind, retention_class_id, envelope \
                 ) VALUES ($1, $2, NULL, $3, $4, 2::smallint, $5, $6)",
                write.outcomes_leaf
            );
            execute_unnamed_in(
                tx,
                log,
                "durable_insert_publish_failed_outcome",
                &insert_outcome_sql,
                &[
                    ParameterType::Uuid,
                    ParameterType::Timestamptz,
                    ParameterType::Int4,
                    ParameterType::Int4,
                    ParameterType::Int2,
                    ParameterType::Bytea,
                ],
                &[
                    &write.workflow_run_id,
                    &write.now,
                    &write.step_seq,
                    &err_id,
                    &write.retention_class_id,
                    &env,
                ],
                deadline,
            )
            .await?;

            Ok(Some((
                DurablePublishOutcome::ValueTooLarge {
                    step_seq: write.step_seq,
                    stored_bytes,
                    limit_bytes,
                },
                env,
                false,
            )))
        }
        Err(other) => Err(DurableBodyError::Quarantine(
            QuarantineDetail::record_unreadable(
                UnreadableRecord::ValueToStore,
                &format!("failed to encode published value {:?}: {other}", write.name),
            ),
        )),
    }
}

/// The time of the stored event that records a signal taken out of the signal
/// table (consumed, or left not consumed at the end of the run).
///
/// History orders a stored event before a signal accepted at the same time
/// (`HistorySource` order). `resolved_at` is read under the run lock after the
/// signal committed, so it is later than the arrival. When the database clock
/// gives the same microsecond again, or steps back, the resolved event takes
/// the next microsecond after the arrival. Any later time is kept.
pub(crate) fn resolved_signal_event_at(
    resolved_at: DateTime<Utc>,
    arrived_at: DateTime<Utc>,
) -> DateTime<Utc> {
    if resolved_at > arrived_at {
        resolved_at
    } else {
        arrived_at + chrono::TimeDelta::microseconds(1)
    }
}

/// One workflow run event that a durable path writes: its kind, code, step,
/// data and, for a state change, the stored state that the run has after it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DurableWorkflowEvent<'data> {
    pub at: DateTime<Utc>,
    pub kind: WorkflowEventKind,
    pub code: Option<i16>,
    pub step_seq: Option<i32>,
    pub data: Option<&'data [u8]>,
    /// The state after the event: `Some` exactly for a state change event.
    pub state_after: Option<WorkflowRunState>,
}

/// Inserts a workflow event row and its paired `horsies_feed_pending` row
/// atomically in the same SQL statement. The packed event carries the step and
/// the state after the event in its trailer.
pub(crate) async fn insert_durable_workflow_event_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    events_leaf: &str,
    run: (Uuid, i16),
    event: &DurableWorkflowEvent<'_>,
    deadline: WorkDeadline,
) -> Result<i64, BrokerError> {
    let (workflow_run_id, retention_class_id) = run;
    let kind = event.kind.to_db_code();
    let state_after: Option<i16> = event.state_after.map(WorkflowRunState::to_db_code);
    let sql = format!(
        "WITH ins AS ( \
             INSERT INTO horsies.{events_leaf} ( \
                 workflow_run_id, seq, at, step_seq, kind, code, retention_class_id, data \
             ) VALUES ( \
                 $1, nextval('horsies.horsies_workflow_run_event_seq'), $2, $3, $4, $5, $6, $7 \
             ) \
             RETURNING workflow_run_id, seq, kind, code, at, data, step_seq \
         ), \
         feed AS ( \
             INSERT INTO horsies.horsies_feed_pending (xact_id, seq, event_count, events) \
             SELECT \
                 pg_current_xact_id()::text::bigint, \
                 nextval('horsies.horsies_feed_pending_seq'), \
                 1::smallint, \
                 horsies.horsies_feed_event( \
                     8::smallint, \
                     ins.workflow_run_id, \
                     NULL::uuid, \
                     ins.kind, \
                     ins.code, \
                     ins.seq, \
                     ins.at, \
                     horsies.horsies_feed_workflow_event_data(ins.data, ins.step_seq, $8::smallint), \
                     NULL::text \
                 ) \
             FROM ins \
         ) \
         SELECT seq FROM ins"
    );
    let rows = query_unnamed_in(
        tx,
        log,
        "durable_insert_workflow_event_with_feed",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Timestamptz,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Bytea,
            ParameterType::Int2,
        ],
        &[
            &workflow_run_id,
            &event.at,
            &event.step_seq,
            &kind,
            &event.code,
            &retention_class_id,
            &event.data,
            &state_after,
        ],
        deadline,
    )
    .await?;
    let Some(row) = rows.first() else {
        return Err(ContractBreach::impossible(
            format!("the event of workflow run {workflow_run_id}"),
            "its insert answered no row",
        )
        .into());
    };
    row.try_get("seq").map_err(|cause| {
        BrokerError::RowDecode(crate::broker::core_rows::RowDecodeError::Column {
            statement: "durable_insert_workflow_event_with_feed",
            column: "seq",
            cause,
        })
    })
}
