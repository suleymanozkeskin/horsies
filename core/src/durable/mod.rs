//! Durable function execution engine: frontier state, deterministic replay,
//! segments, `record` / `patch`, in-process inline steps, transactional
//! database steps (a body past its time gets a cancel request), `stop_steps`,
//! durable publish, and durable child workflow runs.
//!
//! Locking & transaction invariants:
//! - Every workflow-run state mutation acquires locks in global order:
//!   1. `perennial_workflow_runs_<leaf>` row `FOR UPDATE` naming both primary-key
//!      columns `(id, retention_class_id)`.
//!   2. Workflow run advisory lock `X(R)` (`1213354823`).
//!   3. Run-limit key advisory locks (`1213354828`) in ascending key order.
//!   4. In-flight queue / open-wait / inbox rows.
//! - Every task-run attempt end and superseded attempt (including inline
//!   `invocation = 2` and database `invocation = 3` steps) flows exclusively
//!   through `perennial_end_task_run_batch`.
//! - Every workflow-run terminal end flows exclusively through
//!   `perennial_end_workflow_run`.
//! - Every `INSERT INTO perennial_task_runs`, `perennial_workflow_runs`, and
//!   `perennial_workflow_run_events` pairs atomically with `perennial_feed_pending`
//!   in the same SQL statement.

#[cfg(test)]
mod absent_run_tests;
mod body_panic;
#[cfg(test)]
mod broken_row_tests;
mod call_input;
#[cfg(test)]
mod changed_input_tests;
#[cfg(any(test, feature = "test-support"))]
pub(crate) mod claim_fence_tests;
mod codec_failure;
mod context_database;
#[cfg(test)]
mod context_wire_not_known_tests;
#[cfg(test)]
mod context_wire_tests;
pub mod database_step;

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
mod frontier_row_read_tests;
#[cfg(test)]
mod host_contract_tests;
#[cfg(any(test, feature = "test-support"))]
pub(crate) mod hosted_step_tests;
#[cfg(test)]
mod inline_attempt_work_tests;
#[cfg(test)]
mod inline_end_rules_tests;
pub mod inline_step;

#[cfg(test)]
mod inline_step_count_tests;
mod input_change;
pub mod invalid_call;
pub(crate) mod journal_state;
#[cfg(test)]
mod leaf_gone_tests;
pub(crate) mod linger;
#[cfg(test)]
mod linger_due_time_tests;
#[cfg(test)]
mod lost_inline_end_tests;
pub(crate) mod observed_definitions;
#[cfg(test)]
mod part4_facts_tests;
#[cfg(test)]
mod pause_new_work_tests;
#[cfg(test)]
mod paused_queue_timer_tests;
#[cfg(test)]
mod phase1_round_trip_tests;
#[cfg(test)]
mod record_count_tests;
pub mod recorded_calls;
#[cfg(test)]
mod refused_calls_tests;
pub(crate) mod registry_cache;
pub mod replay;

mod replay_words;
#[cfg(test)]
mod return_encode_count_tests;
#[cfg(test)]
mod return_settle_tests;
#[cfg(test)]
mod run_end_tests;
#[cfg(test)]
mod run_leaf_plan_tests;
#[cfg(test)]
mod run_stop_tests;
mod run_stop_watch;
pub mod segments;
#[cfg(test)]
mod semantics_tests;
#[cfg(any(test, feature = "test-support"))]
pub(crate) mod started_step_tests;
#[cfg(test)]
mod step_attempt_tests;
#[cfg(test)]
mod step_batch_count_tests;
#[cfg(test)]
mod step_batch_tests;

#[cfg(test)]
mod step_change_tests;
pub(crate) mod step_deadline;
pub(crate) mod step_definitions;
mod step_ends;
pub(crate) mod step_hooks;
#[cfg(test)]
mod step_pool_tests;
pub(crate) mod step_retry;
#[cfg(test)]
mod step_round_trip_tests;
#[cfg(test)]
mod step_run_lock_tests;
#[cfg(test)]
mod step_run_read_tests;
#[cfg(test)]
mod step_session_tests;
#[cfg(test)]
mod step_set_tests;
#[cfg(test)]
mod step_settings_tests;
pub(crate) mod step_without_body;
#[cfg(test)]
mod step_without_body_tests;
mod steps_between_attempts;
#[cfg(test)]
mod steps_page_tests;
#[cfg(test)]
mod stop_in_the_begin_tests;
#[cfg(test)]
mod trace_of_the_run_tests;
pub use step_retry::StepRetry;
#[cfg(any(test, feature = "test-support"))]
pub use step_retry::StepRetryPolicy;
pub mod version_move;
pub mod waits;
#[cfg(test)]
mod wake_up_span_tests;
#[cfg(test)]
mod wake_up_work_tests;

pub(crate) mod child_cascade;
#[cfg(test)]
mod default_priority_tests;
pub(crate) mod engine_failure;
#[cfg(test)]
mod error_code_text_tests;
#[cfg(test)]
mod graph_engine_tests;
pub(crate) mod graph_steps;
#[cfg(test)]
mod history_tests;
#[cfg(test)]
mod hook_tests;
#[cfg(any(test, feature = "test-support"))]
pub(crate) mod operation_tests;
#[cfg(test)]
mod purge_tests;
#[cfg(test)]
mod signal_tests;
#[cfg(test)]
mod span_sink_tests;
#[cfg(test)]
mod store_call_tests;
#[cfg(any(test, feature = "test-support"))]
pub(crate) mod tests;
pub(crate) mod wake_up;
pub mod wire_context;
#[cfg(test)]
mod workflow_state_tests;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    ParameterType, StatementFailure, Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::catalog::QuarantineReason;
use perennial_core_model::core::task::error::ErrorCodeText;
use perennial_core_model::core::value_codec::{
    encode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec, ValueCodecError,
};
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{
    column, execute_in, execute_unnamed_in, query_in, StatementLog,
};
use perennial_core_store::broker::error::BrokerError;
#[cfg(any(test, feature = "test-support"))]
use perennial_core_store::workflow_engine::graph_runtime::ChildAtParentEnd;
use perennial_core_store::workflow_engine::quarantine::{
    render_quarantine_detail, QuarantineDetail, UnreadableRecord,
};
use perennial_core_store::workflow_engine::step_events::{
    record_durable_step_change_in, StepEventScope,
};

use perennial_core_store::workflow_engine::call_candidates::CallCandidates;

use perennial_core_store::workflow_engine::run_events::{
    lookup_error_code_id_in, stored_error_code_of,
};
use perennial_core_store::workflow_engine::run_origin as origin;
use perennial_core_store::workflow_engine::run_origin::WorkflowRunOrigin;

pub use call_input::CallInput;
pub(crate) use database_step::{
    database_step_app_database, execute_database_step, DatabaseStepTarget, DatabaseStepTx, StepPool,
};
pub use database_step::{
    DatabaseStepBodyError, DatabaseStepConfig, DatabaseStepOutcome, DatabaseStepRequest,
    StepStopCause,
};
pub use frontier::step_batch::{DurableTaskBatch, DurableTaskBatchItem};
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
use perennial_core_store::workflow_engine::stored_run::{
    DurableRecordSubtype, DurableStepKind, DurableStepMetadata, DurableStepState,
};
use perennial_core_store::workflow_engine::version_move::MoveDifference;
pub use replay::{
    compute_durable_input_digest, compute_sleep_input_digest, decode_recorded_id,
    decode_recorded_now, encode_recorded_id, encode_recorded_now, is_patch_marker_payload,
    DurableReplayOp, RecordedStepOutcomeRow, RecordedStepRow, ReplayCursor, ReplayDecision,
    ReplayMismatch, USER_RECORD_NAME,
};
pub(crate) use segments::commit_new_segment;
pub use segments::{NewSegmentError, NewSegmentRequest, SegmentTransitionOutcome};

use perennial_core_model::catalog::{
    ERROR_CODE_VALUE_TOO_LARGE_TO_PUBLISH, ERROR_CODE_VALUE_TOO_LARGE_TO_RECORD,
};

/// Engine error code written when a task run is cancelled via `stop_steps`.
pub const ERROR_CODE_STOPPED_BY_WORKFLOW_CODE: &str = "STOPPED_BY_WORKFLOW_CODE";
/// Engine error code written when a task run is cancelled by its workflow ending.
pub const ERROR_CODE_CANCELLED_BY_WORKFLOW_ENDING: &str = "CANCELLED_BY_WORKFLOW_ENDING";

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

/// A child whose start a body asked for: its handle, and whether a run began.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartedChild {
    pub handle: DurableHandle,
    pub start: ChildStart,
}

/// Whether the start of a child began a run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChildStart {
    Began,
    /// The child was refused at its start (its full run limit, the nesting
    /// depth): its step ended failed with this failure and has no run.
    Refused(ChildRefusal),
}

/// The failure of a child that was refused at its start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildRefusal {
    pub error_code: String,
    pub error_message: Option<String>,
    pub ended_at: Option<DateTime<Utc>>,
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
        deadline_cause: Option<perennial_core_model::catalog::DeadlineCause>,
    },
    Cancelled {
        ended_at: Option<DateTime<Utc>>,
        cancel_cause: Option<perennial_core_model::catalog::CancelCause>,
        deadline_cause: Option<perennial_core_model::catalog::DeadlineCause>,
    },
    /// The parent run ended and left the child run running.
    KeptRunning {
        child: Uuid,
        parent_ended_at: DateTime<Utc>,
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
    DatabaseFailureOfCall {
        detail: perennial_core_model::refusal::BoundedText,
    },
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
    /// The value codec of this worker did not encode a value of the call or the
    /// value that the body returned, or did not decode a stored value of the run. The codec is code of the app: a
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
    CancelledByEndRequest(perennial_core_store::workflow_engine::signals::EndRunCancelled),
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

static LOOKUP_WORKFLOW_VALUE_NAME: TypedStatement = TypedStatement::new(
    "durable_lookup_workflow_value_name",
    "SELECT value_name_id \
     FROM perennial.perennial_value_names \
     WHERE owner_kind = 2 AND workflow_id = $1 AND name = $2",
    &[ParameterType::Int4, ParameterType::Text],
);

static EMIT_DURABLE_PUBLISH_NOTICE: TypedStatement = TypedStatement::new(
    "durable_emit_publish_change_notice",
    "INSERT INTO perennial.perennial_run_change_notices ( \
         target_id, noticed_at, value_name_id, target_kind, fact_kind \
     ) \
     SELECT DISTINCT w.target_id, $2, w.value_name_id, 2::smallint, 3::smallint \
     FROM perennial.perennial_run_change_waiters w \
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
    "SELECT perennial.perennial_owe_run_change($1)",
    &[ParameterType::Uuid],
);

/// Resolves or registers the code of an engine catalog (a built-in code, a
/// cancel or deadline cause) in `perennial_error_codes`. Panics when `code` is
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
    /// The span of the wake-up that writes the step, which the row of the
    /// step stores.
    pub wake_up_span_id: i64,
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

/// Atomically records a durable `publish(name, value)` step (`kind = 8`), its
/// outcome row, its `perennial_workflow_run_published_values` upsert (the publish count of the
/// value rises by 1), the change notice for durable waiters (`fact_kind = 3`) when a waiter row
/// exists, and the notice `run_change`: a caller wait on the run listens for it, so the commit of
/// every publish owes it. The answer is the stored value.
///
/// Errors: [`InvalidDurableCall::PublishedValueTooLarge`] for a value above the stored value limit.
/// The caller rolls back then, so no step records the publish: a replay after a deploy that raises
/// the limit publishes the value.
///
/// Returns `Ok(None)` if `name` is not registered for this workflow in
/// `perennial_value_names` (caller should quarantine / reject).
pub(crate) async fn persist_durable_publish_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    write: &DurablePublishWrite<'_>,
    deadline: WorkDeadline,
) -> Result<Option<Vec<u8>>, DurableBodyError> {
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
                "INSERT INTO perennial.{} ( \
                     workflow_run_id, step_seq, retention_class_id, \
                     span_id, kind, state, segment, input_digest, \
                     started_at, ended_at, recorded_at, ended_rank, static_input, wake_up_span_id \
                 ) VALUES ( \
                     $1, $2, $3, \
                     perennial.perennial_step_span_id($1, $2), 8::smallint, 4::smallint, $4, $5, \
                     $6, $6, $6, $7, $8, $9 \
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
                    ParameterType::Int8,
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
                    &write.wake_up_span_id,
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
                "INSERT INTO perennial.{} ( \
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
                "INSERT INTO perennial.{} AS pv ( \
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

            Ok(Some(stored_bytes))
        }
        Err(ValueCodecError::StoredSizeExceeded { actual, limit, .. }) => {
            Err(DurableBodyError::InvalidCall(
                InvalidDurableCall::PublishedValueTooLarge { actual, limit },
            ))
        }
        Err(other) => Err(codec_failure::end_of_codec_refusal(
            write.step_seq,
            UnreadableRecord::ValueToStore,
            &format!("the published value {:?}", write.name),
            &other,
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
