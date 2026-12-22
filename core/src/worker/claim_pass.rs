//! 0.9.0 worker claim -> missing-body check -> pre-begin input read & codec
//! decode -> parent batch `begin` pass.
//!
//! Each pass executes strictly in the worker parent before any frame is sent to
//! a child process:
//! 1. Claim due attempts from `horsies_attempt_queue` via [`claim_attempts`].
//! 2. Release any attempt whose `task_name_id` has no body registered on this
//!    worker (`NO_BODY_RELEASE_DELAY_SECS`, zero attempt charged) so the caller
//!    records it in [`crate::worker::claim_skips::LearnedSkips`].
//! 3. Read `horsies_task_runs` input bytes and options from exact leaf tables
//!    via [`read_task_run_inputs`] and decode with [`ValueCodec`] BEFORE `begin`:
//!    - Codec refusal (`CodecMissingForEncodedValue` / `CodecPanicked` /
//!      `MalformedHeader`): do NOT begin; release unstarted with backoff delay
//!      so zero attempt is charged.
//!    - [`ValueCodecError::Erased`]: mark `erased_input = true`, proceed through
//!      `begin`, and return in `erased_input_begun` for immediate finalization
//!      with `ended_how = 23` (`STORED_INPUT_UNREADABLE`) without launching a child.
//! 4. Run synchronous parent batch `begin` via [`begin_attempt_batch`] (Group A
//!    and Group B) for the attempts that a seat takes now ([`BeginRoom`]). An
//!    attempt claimed beyond the free seats (claim-ahead) is not begun: it stays
//!    claimed and is returned in `claimed_ahead`, to be begun by
//!    [`begin_claimed_ahead`] once a seat takes it.
//! 5. Deliver begun attempts ready for Protocol v11 hand-off to child seats
//!    (and route any `AlreadyBegun` with `state = 5` stop request directly to
//!    `stopped_before_launch` without running user code).

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::broker::claims::{
    begin_attempt_batch, claim_attempts, claim_wake_ups, read_replaced_wake_ups,
    read_task_run_inputs, release_attempt, BeginAttemptItem, BeginAttemptOutcome,
    ClaimAttemptsRequest, ClaimWakeUpsRequest, ClaimedAttempt, ClaimedWakeUp, ReplacedAttempt,
    ReplacedWakeUpKey, ReplacedWakeUpRead, StopRequestFacts, TaskRunInputKey, TaskRunInputRow,
    UnbegunClassification,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::NoticeDrain;
use crate::broker::error::BrokerError;
use crate::broker::registries::{ExecutionMode, WorkflowForm};
use crate::catalog::WorkflowRunState;
use crate::core::defaults::NO_BODY_RELEASE_DELAY_SECS;
use crate::core::task::{AttemptLineage, TaskRunOrigin};
use crate::core::value_codec::{
    decode_stored_bytes, CodecContext, CodecRoot, ValueCodec, ValueCodecError,
};
use crate::db::CorePool;
use crate::telemetry::labels::ClaimReleaseReason;
use crate::telemetry::logged_step::LoggedStep;
use crate::test_runtime::{crash_site, CrashPoint};
use crate::worker::executor::slots::route::{ClaimPlan, ClaimRoute};
use crate::worker::executor::slots::AttemptLog;
use crate::worker::probation::needs_fresh_isolated_process;
use crate::workflow_engine::hooks::input_text::EndHookInputTextError;
use crate::workflow_engine::hooks::resolve::resolve_end_hook_input_text;
use crate::workflow_engine::stored_input::{StoredInputForm, StoredTaskInputOwner};
use crate::workflow_engine::wake_up::{
    begin_wake_up, release_wake_up_unhosted, BeginWakeUpOutcome, BeginWakeUpRequest,
};

#[cfg(test)]
mod tests;

/// Delay applied when releasing an attempt whose task body is absent or whose
/// value codec temporarily refused decoding before `begin`.
pub const UNHOSTED_OR_CODEC_RELEASE_DELAY: Duration =
    Duration::from_secs(NO_BODY_RELEASE_DELAY_SECS);

/// Set of `task_name_id`s whose bodies are registered in this worker process.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RegisteredTaskBodies {
    by_id: HashMap<i32, ExecutionMode>,
}

impl RegisteredTaskBodies {
    pub fn from_ids(ids: impl IntoIterator<Item = (i32, ExecutionMode)>) -> Self {
        Self {
            by_id: ids.into_iter().collect(),
        }
    }

    pub fn contains(&self, task_name_id: i32) -> bool {
        self.by_id.contains_key(&task_name_id)
    }
}

/// One attempt that committed `begin` (`state = 3` or `5`) in the worker parent
/// and is ready for either child hand-off or immediate parent finalization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedBegunAttempt {
    pub task_run_id: Uuid,
    pub worker_id: i32,
    pub claim_generation: i64,
    pub attempt: i16,
    pub max_attempts: i16,
    /// The attempt that this attempt replaces, as its superseded attempt
    /// row stores it.
    pub replaced_attempt: ReplacedAttempt,
    pub origin: i16,
    pub retention_class_id: i16,
    pub route_id: i32,
    pub queue_id: i16,
    pub execution_mode: ExecutionMode,
    pub task_name_id: i32,
    pub task_name: String,
    pub priority: i16,
    pub claims: i16,
    pub suspect_count: i16,
    /// When the attempt was due: the start of its queue wait, which ends at
    /// `claimed_at` (both on the database clock).
    pub due_at: DateTime<Utc>,
    pub claimed_at: DateTime<Utc>,
    pub begun_at: DateTime<Utc>,
    pub lease_until: DateTime<Utc>,
    pub deadline: Option<DateTime<Utc>>,
    pub workflow_run_id: Option<Uuid>,
    pub step_seq: Option<i32>,
    pub trace_id: Option<Uuid>,
    pub trace_carrier: Option<String>,
    pub rerun_root_task_run_id: Option<Uuid>,
    /// The rerun epoch, the origin and the root origin of the task run.
    pub lineage: AttemptLineage,
    /// The codec root of the task run's tree
    /// ([`crate::core::value_codec::value_tree_root`]): every value that the
    /// attempt writes is encoded under it.
    pub tree_root: CodecRoot,
    /// Plain decoded input bytes (`None` when `ValueCodec` reported `ValueErased`).
    pub decoded_input: Option<Vec<u8>>,
    pub options_encoded: Vec<u8>,
    /// Present when `AlreadyBegun` observed `state = 5` before launch.
    pub stop_requested_before_launch: Option<StopRequestFacts>,
}

impl PreparedBegunAttempt {
    /// The log fields of this attempt.
    pub fn log(&self) -> AttemptLog {
        let step = LoggedStep::of_columns(self.workflow_run_id, self.step_seq);
        AttemptLog::of_columns(self.attempt, step, self.trace_id)
    }

    /// Whether this attempt runs alone in a fresh isolated child: it is the
    /// fresh-process confirmation of an attempt lost in a reused child
    /// (seat end 16, read from the stored superseded attempt rows behind
    /// the worker losses, so any worker keeps the rule, also after a
    /// restart of the worker that saw the loss), or the last try of a task
    /// with retries on the `ISOLATED` route of its queue (its route's mode,
    /// `execution_mode`). Pure.
    pub fn needs_fresh_isolated_child(&self) -> bool {
        needs_fresh_isolated_process(
            self.replaced_attempt.needs_fresh_process_confirmation(),
            self.attempt,
            self.max_attempts,
            self.execution_mode,
        )
    }
}

/// A claimed attempt with its task run read before its begin: the facts
/// that its begun attempt takes from the read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadAttempt {
    pub claimed: ClaimedAttempt,
    pub options_encoded: Vec<u8>,
    pub max_attempts: i16,
    pub deadline_scope: Option<i16>,
    pub trace_id: Option<Uuid>,
    pub trace_carrier: Option<String>,
    pub rerun_root_task_run_id: Option<Uuid>,
    /// The rerun epoch, the origin and the root origin of the task run.
    pub lineage: AttemptLineage,
    /// The codec root of the task run's tree.
    pub tree_root: CodecRoot,
    pub step_seq: Option<i32>,
    /// The attempt that this attempt replaces, as its superseded attempt
    /// row stores it.
    pub replaced_attempt: ReplacedAttempt,
}

impl ReadAttempt {
    /// The log fields of this attempt.
    pub fn log(&self) -> AttemptLog {
        let step = LoggedStep::of_columns(self.claimed.workflow_run_id, self.step_seq);
        AttemptLog::of_columns(self.claimed.attempt, step, self.trace_id)
    }
}

/// The fresh-process confirmation of an attempt lost in a reused child
/// (the walk back over the superseded rows of the attempts it replaces
/// finds seat end 16 behind the worker losses, or reaches its bound),
/// claimed by this worker and not begun: it is begun only once its fresh
/// isolated child is ready ([`begin_attempt_confirmation`]). Its decoded
/// input is UTF-8 text, so a child can take it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptConfirmation {
    pub read: ReadAttempt,
    pub input: String,
}

/// What the begin of a task confirmation gave.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttemptConfirmationBegun {
    /// The attempt began: it goes to its fresh child.
    Begun(PreparedBegunAttempt),
    /// The attempt was already begun with a stop request on it: it ends
    /// stopped before its launch, with no child.
    StoppedBeforeLaunch(PreparedBegunAttempt),
    /// The begin began no attempt and wrote what its case owes (the claim
    /// was lost, the lease or the deadline passed, the run is paused,
    /// quarantined or ending, the leaf is missing, ...).
    NotBegun(BeginAttemptOutcome),
}

/// An attempt claimed beyond the free seats of its class (claim-ahead): its
/// task run is read and its input decoded, and it is claimed, not begun. It
/// begins when a seat takes it ([`begin_claimed_ahead`]), so its task run
/// reads `claimed` while it waits and its dispatch phase (claim to begin)
/// covers the wait.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedAheadAttempt {
    pub read: ReadAttempt,
    /// The decoded input: an attempt whose input was erased is never held
    /// ahead (it reaches no child).
    pub input: Vec<u8>,
}

/// The attempts that the seats of each serving budget take now: the free
/// seats of the pools when a claim pass runs, paired with the worker's
/// [`ClaimPlan`]. Each claimed attempt that reaches a child routes through
/// [`ClaimPlan::route`] and takes one place of its serving budget; one with
/// no place left is returned claimed, not begun ([`ClaimedAheadAttempt`]),
/// and one whose mode has no serving budget is released unstarted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BeginRoom {
    pub isolated: usize,
    pub shared_async: usize,
    pub shared_thread: usize,
    pub plan: ClaimPlan,
}

/// Whether a place of a [`BeginRoom`] was taken.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PlaceTaken {
    Taken,
    NoPlaceLeft,
    NotServed,
}

impl BeginRoom {
    /// The free places of each budget under `plan`.
    pub const fn for_plan(
        isolated: usize,
        shared_async: usize,
        shared_thread: usize,
        plan: ClaimPlan,
    ) -> Self {
        Self {
            isolated,
            shared_async,
            shared_thread,
            plan,
        }
    }

    /// Free places where every mode runs directly in its own budget.
    pub fn for_direct_modes(isolated: usize, shared_async: usize, shared_thread: usize) -> Self {
        Self::for_plan(
            isolated,
            shared_async,
            shared_thread,
            ClaimPlan::for_children(1, 1, 1),
        )
    }

    /// A room that every claimed attempt fits: the pass begins them all.
    #[cfg(test)]
    pub fn unbounded() -> Self {
        Self::for_direct_modes(usize::MAX, usize::MAX, usize::MAX)
    }

    /// Takes one place of the budget serving `mode` under `self.plan`.
    fn take(&mut self, mode: ExecutionMode) -> PlaceTaken {
        let budget = match self.plan.route(mode) {
            ClaimRoute::ServedBy(budget) => budget,
            ClaimRoute::NotServed => return PlaceTaken::NotServed,
        };
        let places = match budget {
            ExecutionMode::Isolated => &mut self.isolated,
            ExecutionMode::SharedAsync => &mut self.shared_async,
            ExecutionMode::SharedThread => &mut self.shared_thread,
        };
        match places.checked_sub(1) {
            Some(left) => {
                *places = left;
                PlaceTaken::Taken
            }
            None => PlaceTaken::NoPlaceLeft,
        }
    }
}

/// What a claim pass reads besides its claim request: the task bodies of
/// the worker, the value codec and the places that the seats give now.
#[derive(Clone, Copy)]
pub(crate) struct ClaimPassScope<'a> {
    pub(crate) registered_bodies: &'a RegisteredTaskBodies,
    pub(crate) codec: Option<&'a dyn ValueCodec>,
    pub(crate) begin_room: BeginRoom,
}

/// Why the worker dropped a claim at its begin without a child. Each cause
/// is an answer of the end statement that no claim fence loss explains.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DroppedClaimCause {
    /// The task run is in a state that forbids the end that the begin owed.
    SourceStateConflict,
    /// No task run and no end row exist for the id.
    TaskAbsent,
}

impl DroppedClaimCause {
    /// The cause that `outcome` names; `None` for an outcome that is not a
    /// dropped claim of this kind. Pure.
    pub fn of(outcome: &BeginAttemptOutcome) -> Option<Self> {
        match outcome {
            BeginAttemptOutcome::SourceStateConflict => Some(Self::SourceStateConflict),
            BeginAttemptOutcome::TaskAbsent => Some(Self::TaskAbsent),
            BeginAttemptOutcome::Begun { .. }
            | BeginAttemptOutcome::AlreadyBegun { .. }
            | BeginAttemptOutcome::LostClaim
            | BeginAttemptOutcome::AlreadyEnded { .. }
            | BeginAttemptOutcome::MissingLeaf { .. }
            | BeginAttemptOutcome::LeaseExpired
            | BeginAttemptOutcome::NotDue { .. }
            | BeginAttemptOutcome::DeadlinePassed { .. }
            | BeginAttemptOutcome::RunPaused
            | BeginAttemptOutcome::RunQuarantined
            | BeginAttemptOutcome::RunEnding { .. } => None,
        }
    }

    /// The value of the `reason` label of `horsies.task.claims.released`, and
    /// the name that the log line of the drop carries.
    pub const fn reason(self) -> ClaimReleaseReason {
        match self {
            Self::SourceStateConflict => ClaimReleaseReason::SourceStateConflict,
            Self::TaskAbsent => ClaimReleaseReason::TaskAbsent,
        }
    }
}

/// One claim that the worker dropped at its begin.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DroppedClaim {
    pub task_run_id: Uuid,
    /// The log fields of the claimed attempt.
    pub log: AttemptLog,
    pub cause: DroppedClaimCause,
}

/// Complete outcome of one [`run_claim_and_begin_pass`] call.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClaimPassOutcome {
    /// Begun attempts with decoded input ready for Protocol v11 child dispatch.
    pub ready_to_dispatch: Vec<PreparedBegunAttempt>,
    /// The claimed fresh-process confirmations, not begun: each begins only
    /// once its fresh isolated child is ready.
    pub confirmations: Vec<AttemptConfirmation>,
    /// The attempts claimed beyond the free seats, with their input read
    /// and decoded, not begun: each begins once a seat takes it
    /// ([`begin_claimed_ahead`]).
    pub claimed_ahead: Vec<ClaimedAheadAttempt>,
    /// Begun attempts whose stored input was erased (`ValueErased`); finalize
    /// immediately with `ended_how = 23` (`STORED_INPUT_UNREADABLE`), no child launch.
    pub erased_input_begun: Vec<PreparedBegunAttempt>,
    /// Attempts already in `state = 5` before child launch; finalize immediately
    /// with `ended_how = 20`, no child launch.
    pub stopped_before_launch: Vec<PreparedBegunAttempt>,
    /// Distinct `task_name_id`s released because this worker has no body for them.
    pub missing_body_task_name_ids: Vec<i32>,
    /// `task_run_id`s released unstarted because `ValueCodec` refused decoding.
    pub codec_refused_task_run_ids: Vec<Uuid>,
    /// `(task_run_id, leaf_name)` entries whose partitioned leaf table was missing.
    pub missing_leaf_task_run_ids: Vec<(Uuid, String)>,
    /// Entries reconciled cleanly without dispatch (lost claim, expired, paused, etc.).
    pub reconciled_without_dispatch: usize,
    /// The claims that the worker dropped at their begin because the end
    /// statement answered a state conflict or an absent task run. Each is
    /// also counted in `reconciled_without_dispatch`.
    pub dropped_claims: Vec<DroppedClaim>,
    /// Attempts whose begin batch begun others but failed to classify them
    /// (the failure is logged). They stay claimed and not begun, and their
    /// claims expire without a spent attempt.
    pub left_claimed_after_failed_classification: usize,
    pub worker_live: bool,
    pub cluster_permits_exhausted: bool,
    pub exhausted_queue_ids: Vec<i16>,
    pub claimed_count: usize,
    pub cut_at_stop: bool,
}

/// An attempt ready for the batch begin: its read and its decoded input
/// (none when the codec erased it).
struct ReadyForBegin {
    read: ReadAttempt,
    decoded_input: Option<Vec<u8>>,
}

/// Runs one claim -> body check -> pre-begin input/codec check -> batch `begin` pass.
pub(crate) async fn run_claim_and_begin_pass(
    pool: &CorePool,
    log: StatementLog,
    request: &ClaimAttemptsRequest,
    scope: ClaimPassScope<'_>,
    drain: NoticeDrain<'_>,
    stop: &CancellationToken,
) -> Result<ClaimPassOutcome, BrokerError> {
    let ClaimPassScope {
        registered_bodies,
        codec,
        mut begin_room,
    } = scope;
    if stop.is_cancelled() {
        return Ok(ClaimPassOutcome {
            worker_live: true,
            cut_at_stop: true,
            ..Default::default()
        });
    }

    let claim = claim_attempts(pool, log, request).await?;
    if !claim.claimed.is_empty() {
        crash_site(CrashPoint::AfterClaimCommit);
    }
    let mut outcome = ClaimPassOutcome {
        worker_live: claim.worker_live,
        cluster_permits_exhausted: claim.cluster_permits_exhausted,
        exhausted_queue_ids: claim.exhausted_queue_ids,
        claimed_count: claim.claimed.len(),
        ..Default::default()
    };

    if claim.claimed.is_empty() {
        return Ok(outcome);
    }

    if stop.is_cancelled() {
        outcome.cut_at_stop = true;
        return Ok(outcome);
    }

    // 1. Release any claimed attempts whose task_name_id is not registered on this worker.
    let mut hosted: Vec<ClaimedAttempt> = Vec::with_capacity(claim.claimed.len());
    let mut missing_body_seen: HashSet<i32> = HashSet::new();

    for entry in claim.claimed {
        if !registered_bodies.contains(entry.task_name_id) {
            let _ = release_attempt(
                pool,
                log,
                entry.task_run_id,
                request.worker_id,
                entry.claim_generation,
                Some(UNHOSTED_OR_CODEC_RELEASE_DELAY),
                drain,
            )
            .await?;
            if missing_body_seen.insert(entry.task_name_id) {
                outcome.missing_body_task_name_ids.push(entry.task_name_id);
            }
            continue;
        }
        hosted.push(entry);
    }

    if hosted.is_empty() {
        return Ok(outcome);
    }

    if stop.is_cancelled() {
        outcome.cut_at_stop = true;
        return Ok(outcome);
    }

    // 2. Read task run inputs & options from exact leaf partitions BEFORE begin.
    let read_keys: Vec<TaskRunInputKey> = hosted.iter().map(TaskRunInputKey::of_claimed).collect();
    let input_read = read_task_run_inputs(pool, log, &read_keys).await?;

    let mut ready_for_begin: Vec<ReadyForBegin> = Vec::with_capacity(hosted.len());

    for entry in hosted {
        if let Some(leaf_name) = input_read.missing_leaves.get(&entry.task_run_id) {
            outcome
                .missing_leaf_task_run_ids
                .push((entry.task_run_id, leaf_name.clone()));
            outcome.reconciled_without_dispatch += 1;
            continue;
        }

        let Some(input_row) = input_read.found.get(&entry.task_run_id) else {
            outcome.reconciled_without_dispatch += 1;
            continue;
        };

        let decoded_input = match claimed_input(pool, log, &entry, input_row, codec).await? {
            ClaimedInput::Decoded(plain) => Some(plain),
            ClaimedInput::Erased => None,
            ClaimedInput::NotDecoded(err) => {
                let step = LoggedStep::of_columns(entry.workflow_run_id, input_row.step_seq);
                let named = AttemptLog::of_columns(entry.attempt, step, input_row.trace_id);
                tracing::warn!(
                    task_run_id = %entry.task_run_id,
                    attempt = named.attempt.get(),
                    workflow_run_id = named.step.run_field(),
                    step_seq = named.step.seq_field(),
                    trace_id = named.trace_id.log_field(),
                    error = %err,
                    "ValueCodec refused input before begin ({err}); releasing claim unstarted"
                );
                let _ = release_attempt(
                    pool,
                    log,
                    entry.task_run_id,
                    request.worker_id,
                    entry.claim_generation,
                    Some(UNHOSTED_OR_CODEC_RELEASE_DELAY),
                    drain,
                )
                .await?;
                outcome.codec_refused_task_run_ids.push(entry.task_run_id);
                continue;
            }
        };

        let read = ReadAttempt {
            claimed: entry,
            options_encoded: input_row.options_encoded.clone(),
            max_attempts: input_row.max_attempts,
            deadline_scope: input_row.deadline_scope,
            trace_id: input_row.trace_id,
            trace_carrier: input_row.trace_carrier.clone(),
            rerun_root_task_run_id: input_row.rerun_root_task_run_id,
            lineage: input_row.lineage.clone(),
            tree_root: input_row.tree_root,
            step_seq: input_row.step_seq,
            replaced_attempt: input_row.replaced_attempt,
        };
        match begin_form_of(read, decoded_input) {
            BeginForm::Confirmation(confirmation) => outcome.confirmations.push(confirmation),
            BeginForm::Batch {
                read,
                decoded_input,
            } => match (decoded_input, begin_room.take(read.claimed.execution_mode)) {
                (_, PlaceTaken::NotServed) => {
                    let named = read.log();
                    tracing::warn!(
                        task_run_id = %read.claimed.task_run_id,
                        attempt = named.attempt.get(),
                        workflow_run_id = named.step.run_field(),
                        step_seq = named.step.seq_field(),
                        trace_id = named.trace_id.log_field(),
                        execution_mode = %read.claimed.execution_mode,
                        "claimed attempt mode has no serving budget on this worker; releasing claim unstarted"
                    );
                    let _ = release_attempt(
                        pool,
                        log,
                        read.claimed.task_run_id,
                        request.worker_id,
                        read.claimed.claim_generation,
                        Some(UNHOSTED_OR_CODEC_RELEASE_DELAY),
                        drain,
                    )
                    .await?;
                    outcome.reconciled_without_dispatch += 1;
                }
                (Some(input), PlaceTaken::NoPlaceLeft) => {
                    outcome
                        .claimed_ahead
                        .push(ClaimedAheadAttempt { read, input });
                }
                (decoded_input @ Some(_), PlaceTaken::Taken)
                | (decoded_input @ None, PlaceTaken::Taken | PlaceTaken::NoPlaceLeft) => {
                    ready_for_begin.push(ReadyForBegin {
                        read,
                        decoded_input,
                    });
                }
            },
        }
    }

    if ready_for_begin.is_empty() {
        return Ok(outcome);
    }

    if stop.is_cancelled() {
        outcome.cut_at_stop = true;
        return Ok(outcome);
    }

    begin_and_route(
        pool,
        log,
        request.worker_id,
        ready_for_begin,
        drain,
        &mut outcome,
    )
    .await?;

    Ok(outcome)
}

/// Begins `ready` in one batch and routes each outcome into `outcome`:
/// begun attempts with a decoded input to dispatch, erased inputs and stop
/// requests before launch to their immediate end, every other case to the
/// reconciled count.
async fn begin_and_route(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    ready: Vec<ReadyForBegin>,
    drain: NoticeDrain<'_>,
    outcome: &mut ClaimPassOutcome,
) -> Result<(), BrokerError> {
    let begin_items: Vec<BeginAttemptItem> = ready
        .iter()
        .map(|r| BeginAttemptItem::from_claimed(&r.read.claimed, r.read.deadline_scope))
        .collect();
    let begun_batch = begin_attempt_batch(pool, log, worker_id, &begin_items, drain).await?;
    if let UnbegunClassification::Failed(failures) = &begun_batch.unbegun {
        for failure in failures {
            tracing::warn!(
                worker_id,
                not_classified = failure.not_classified.len(),
                error = %failure.cause,
                "a begin batch left {} attempt(s) without an outcome ({}); \
                 the begun attempts run, the others stay claimed and not begun, and their claims expire",
                failure.not_classified.len(),
                failure.cause
            );
            outcome.left_claimed_after_failed_classification += failure.not_classified.len();
        }
    }
    if !begin_items.is_empty() {
        crash_site(CrashPoint::AfterBeginCommit);
    }
    let failed_ids: HashSet<Uuid> = match &begun_batch.unbegun {
        UnbegunClassification::Complete => HashSet::new(),
        UnbegunClassification::Failed(failures) => failures
            .iter()
            .flat_map(|failure| failure.not_classified.iter().copied())
            .collect(),
    };
    for item in ready {
        let id = item.read.claimed.task_run_id;
        let answer = match begun_batch.outcomes.get(&id) {
            Some(begin) => BeginAnswer::Answered(begin),
            None if failed_ids.contains(&id) => BeginAnswer::NotClassified,
            None => BeginAnswer::Unanswered,
        };
        route_begin_answer(worker_id, item, answer, outcome);
    }
    Ok(())
}

/// What the begin batch said of one item.
#[derive(Debug, Clone, Copy)]
enum BeginAnswer<'a> {
    /// The batch gave the item an outcome.
    Answered(&'a BeginAttemptOutcome),
    /// The batch left the item without an outcome and said so in its
    /// failure (logged by the caller): the item stays claimed and not begun.
    NotClassified,
    /// The batch gave no outcome and no failure names the item.
    Unanswered,
}

/// Routes the answer `answer` of the begin batch for `item` into `outcome`:
/// a begun attempt to dispatch (or to an immediate end), a missing leaf and a
/// dropped claim to their lists, every other case to the reconciled count.
/// It does no I/O.
fn route_begin_answer(
    worker_id: i32,
    item: ReadyForBegin,
    answer: BeginAnswer<'_>,
    outcome: &mut ClaimPassOutcome,
) {
    let id = item.read.claimed.task_run_id;
    match answer {
        BeginAnswer::Answered(BeginAttemptOutcome::Begun {
            begun_at,
            effective_deadline,
        }) => {
            let begin = BeginFacts {
                begun_at: *begun_at,
                effective_deadline: *effective_deadline,
                stop_requested_before_launch: None,
            };
            let prepared = build_prepared(worker_id, item.read, begin, item.decoded_input);
            if prepared.decoded_input.is_some() {
                outcome.ready_to_dispatch.push(prepared);
            } else {
                outcome.erased_input_begun.push(prepared);
            }
        }
        BeginAnswer::Answered(BeginAttemptOutcome::AlreadyBegun {
            begun_at,
            effective_deadline,
            stop_requested,
        }) => {
            let begin = BeginFacts {
                begun_at: *begun_at,
                effective_deadline: *effective_deadline,
                stop_requested_before_launch: *stop_requested,
            };
            let prepared = build_prepared(worker_id, item.read, begin, item.decoded_input);
            if prepared.stop_requested_before_launch.is_some() {
                outcome.stopped_before_launch.push(prepared);
            } else if prepared.decoded_input.is_some() {
                outcome.ready_to_dispatch.push(prepared);
            } else {
                outcome.erased_input_begun.push(prepared);
            }
        }
        BeginAnswer::Answered(BeginAttemptOutcome::MissingLeaf { leaf_name }) => {
            outcome
                .missing_leaf_task_run_ids
                .push((id, leaf_name.clone()));
            outcome.reconciled_without_dispatch += 1;
        }
        BeginAnswer::Answered(BeginAttemptOutcome::SourceStateConflict) => {
            outcome.dropped_claims.push(DroppedClaim {
                task_run_id: id,
                log: item.read.log(),
                cause: DroppedClaimCause::SourceStateConflict,
            });
            outcome.reconciled_without_dispatch += 1;
        }
        BeginAnswer::Answered(BeginAttemptOutcome::TaskAbsent) => {
            outcome.dropped_claims.push(DroppedClaim {
                task_run_id: id,
                log: item.read.log(),
                cause: DroppedClaimCause::TaskAbsent,
            });
            outcome.reconciled_without_dispatch += 1;
        }
        BeginAnswer::Answered(
            BeginAttemptOutcome::LostClaim
            | BeginAttemptOutcome::AlreadyEnded { .. }
            | BeginAttemptOutcome::LeaseExpired
            | BeginAttemptOutcome::NotDue { .. }
            | BeginAttemptOutcome::DeadlinePassed { .. }
            | BeginAttemptOutcome::RunPaused
            | BeginAttemptOutcome::RunQuarantined
            | BeginAttemptOutcome::RunEnding { .. },
        ) => {
            outcome.reconciled_without_dispatch += 1;
        }
        BeginAnswer::NotClassified => {}
        BeginAnswer::Unanswered => {
            outcome.reconciled_without_dispatch += 1;
        }
    }
}

/// Begins the attempts `attempts` that were claimed ahead of the free
/// seats, now that seats take them, in one batch of the worker `worker_id`.
/// A case that begins no attempt (the claim was lost, the lease or the
/// deadline passed, the run is paused, ...) wrote what it owes and is
/// counted in `reconciled_without_dispatch`.
///
/// Errors: the begin failed ([`BrokerError`]); every attempt stays claimed
/// and not begun, for its claim lease.
pub(crate) async fn begin_claimed_ahead(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    attempts: &[ClaimedAheadAttempt],
    drain: NoticeDrain<'_>,
) -> Result<ClaimPassOutcome, BrokerError> {
    let ready = attempts
        .iter()
        .map(|attempt| ReadyForBegin {
            read: attempt.read.clone(),
            decoded_input: Some(attempt.input.clone()),
        })
        .collect();
    let mut outcome = ClaimPassOutcome {
        worker_live: true,
        claimed_count: attempts.len(),
        ..Default::default()
    };
    begin_and_route(pool, log, worker_id, ready, drain, &mut outcome).await?;
    Ok(outcome)
}

/// The input of a claimed attempt, as its host receives it.
enum ClaimedInput {
    /// The plain input value; for a hook task run, its end hook input text.
    Decoded(Vec<u8>),
    /// The codec erased the input, or a value of a hook's subject: the input
    /// can never be read.
    Erased,
    /// The codec cannot decode the input now; the cause, for the log.
    NotDecoded(String),
}

/// The input of `entry` from its stored input, by the one rule of
/// [`crate::workflow_engine::stored_input`]. A hook task run (origins 5 and
/// 6) stores a reference to its subject: its input is the end hook input
/// text that the reference resolves to, each value decoded with `codec`
/// ([`crate::workflow_engine::hooks::input_text`]). A scheduled task run
/// (origin 2) stores its schedule's input, decoded under the schedule's
/// synthetic root. Any other task run's input is its stored value decoded
/// under its tree's root. Reads only.
///
/// Panics on an origin outside its CHECK, and on a scheduled task run with
/// no schedule name (its CHECK pairs origin 2 with its schedule).
async fn claimed_input(
    pool: &CorePool,
    log: StatementLog,
    entry: &ClaimedAttempt,
    input_row: &TaskRunInputRow,
    codec: Option<&dyn ValueCodec>,
) -> Result<ClaimedInput, BrokerError> {
    let stored = input_row.input.as_slice();
    let Some(origin) = TaskRunOrigin::from_db_code(entry.origin) else {
        panic!(
            "claimed task run {} has origin {}, outside its CHECK",
            entry.task_run_id, entry.origin
        );
    };
    let owner = StoredTaskInputOwner {
        task_run_id: entry.task_run_id,
        origin,
        tree_root: input_row.tree_root,
        schedule_name: input_row.schedule_name.as_deref(),
    };
    match owner.input_form() {
        StoredInputForm::SubjectReference => {
            let text = resolve_end_hook_input_text(pool, log, stored, codec).await?;
            Ok(match text {
                Ok(text) => ClaimedInput::Decoded(text),
                Err(EndHookInputTextError::ValueErased { .. }) => ClaimedInput::Erased,
                Err(cause @ EndHookInputTextError::ValueNotDecoded { .. }) => {
                    ClaimedInput::NotDecoded(cause.to_string())
                }
            })
        }
        StoredInputForm::Value(ctx) => Ok(decoded_claimed_input(codec, stored, &ctx)),
    }
}

/// The claimed input of a stored value decoded under `ctx`. Pure.
fn decoded_claimed_input(
    codec: Option<&dyn ValueCodec>,
    stored: &[u8],
    ctx: &CodecContext,
) -> ClaimedInput {
    match decode_stored_bytes(codec, stored, ctx) {
        Ok(plain) => ClaimedInput::Decoded(plain),
        Err(ValueCodecError::Erased(_)) => ClaimedInput::Erased,
        Err(err) => ClaimedInput::NotDecoded(err.to_string()),
    }
}

/// How a claimed attempt is begun.
enum BeginForm {
    /// In the batch begin of the claim pass, with its decoded input.
    Batch {
        read: ReadAttempt,
        decoded_input: Option<Vec<u8>>,
    },
    /// As a fresh-process confirmation, on its ready fresh child.
    Confirmation(AttemptConfirmation),
}

/// The begin form of `read`: a confirmation when its replaced attempts need
/// a fresh-process confirmation and its decoded input is UTF-8 text; else the
/// batch begin (an erased input or one that is not text reaches no child,
/// so it needs no fresh child). Pure.
fn begin_form_of(read: ReadAttempt, decoded_input: Option<Vec<u8>>) -> BeginForm {
    match (
        read.replaced_attempt.needs_fresh_process_confirmation(),
        decoded_input,
    ) {
        (true, Some(bytes)) => match String::from_utf8(bytes) {
            Ok(input) => BeginForm::Confirmation(AttemptConfirmation { read, input }),
            Err(not_text) => BeginForm::Batch {
                read,
                decoded_input: Some(not_text.into_bytes()),
            },
        },
        (true, None) => BeginForm::Batch {
            read,
            decoded_input: None,
        },
        (false, decoded_input) => BeginForm::Batch {
            read,
            decoded_input,
        },
    }
}

/// The facts that the begin of an attempt committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct BeginFacts {
    begun_at: DateTime<Utc>,
    effective_deadline: Option<DateTime<Utc>>,
    stop_requested_before_launch: Option<StopRequestFacts>,
}

/// The begun attempt of `read` that the worker `worker_id` began with
/// `begin`, with its decoded input `decoded_input`. Pure.
fn build_prepared(
    worker_id: i32,
    read: ReadAttempt,
    begin: BeginFacts,
    decoded_input: Option<Vec<u8>>,
) -> PreparedBegunAttempt {
    let ReadAttempt {
        claimed,
        options_encoded,
        max_attempts,
        deadline_scope: _,
        trace_id,
        trace_carrier,
        rerun_root_task_run_id,
        lineage,
        tree_root,
        step_seq,
        replaced_attempt,
    } = read;
    let BeginFacts {
        begun_at,
        effective_deadline,
        stop_requested_before_launch,
    } = begin;
    PreparedBegunAttempt {
        task_run_id: claimed.task_run_id,
        worker_id,
        claim_generation: claimed.claim_generation,
        attempt: claimed.attempt,
        max_attempts,
        replaced_attempt,
        origin: claimed.origin,
        retention_class_id: claimed.retention_class_id,
        route_id: claimed.route_id,
        queue_id: claimed.queue_id,
        execution_mode: claimed.execution_mode,
        task_name_id: claimed.task_name_id,
        task_name: claimed.task_name,
        priority: claimed.priority,
        claims: claimed.claims,
        suspect_count: claimed.suspect_count,
        due_at: claimed.due_at,
        claimed_at: claimed.claimed_at,
        begun_at,
        lease_until: claimed.lease_until,
        deadline: effective_deadline,
        workflow_run_id: claimed.workflow_run_id,
        step_seq,
        trace_id,
        trace_carrier,
        rerun_root_task_run_id,
        lineage,
        tree_root,
        decoded_input,
        options_encoded,
        stop_requested_before_launch,
    }
}

/// Begins the claimed task confirmation `confirmation` of the worker
/// `worker_id` in its own begin transaction: the isolated slot calls it once
/// the fresh child of the confirmation is ready.
///
/// Errors: the begin failed ([`BrokerError`]); the entry stays claimed and
/// not begun, for its claim lease.
///
/// # Panics
///
/// When the begin batch of the one item gives no outcome for it: the batch
/// answers each item.
pub(crate) async fn begin_attempt_confirmation(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    confirmation: &AttemptConfirmation,
    drain: NoticeDrain<'_>,
) -> Result<AttemptConfirmationBegun, BrokerError> {
    let read = &confirmation.read;
    let item = BeginAttemptItem::from_claimed(&read.claimed, read.deadline_scope);
    let id = read.claimed.task_run_id;
    let batch =
        begin_attempt_batch(pool, log, worker_id, std::slice::from_ref(&item), drain).await?;
    if let UnbegunClassification::Failed(mut failures) = batch.unbegun {
        if let Some(failure) = failures.drain(..).next() {
            return Err(failure.cause);
        }
    }
    let Some(outcome) = batch.outcomes.get(&id) else {
        panic!("the begin of the task confirmation of task run {id} gave no outcome for it");
    };
    let input = Some(confirmation.input.clone().into_bytes());
    let begun = |begin: BeginFacts| build_prepared(worker_id, read.clone(), begin, input.clone());
    Ok(match outcome {
        BeginAttemptOutcome::Begun {
            begun_at,
            effective_deadline,
        }
        | BeginAttemptOutcome::AlreadyBegun {
            begun_at,
            effective_deadline,
            stop_requested: None,
        } => AttemptConfirmationBegun::Begun(begun(BeginFacts {
            begun_at: *begun_at,
            effective_deadline: *effective_deadline,
            stop_requested_before_launch: None,
        })),
        BeginAttemptOutcome::AlreadyBegun {
            begun_at,
            effective_deadline,
            stop_requested: stop @ Some(_),
        } => AttemptConfirmationBegun::StoppedBeforeLaunch(begun(BeginFacts {
            begun_at: *begun_at,
            effective_deadline: *effective_deadline,
            stop_requested_before_launch: *stop,
        })),
        other @ (BeginAttemptOutcome::LostClaim
        | BeginAttemptOutcome::SourceStateConflict
        | BeginAttemptOutcome::TaskAbsent
        | BeginAttemptOutcome::AlreadyEnded { .. }
        | BeginAttemptOutcome::MissingLeaf { .. }
        | BeginAttemptOutcome::LeaseExpired
        | BeginAttemptOutcome::NotDue { .. }
        | BeginAttemptOutcome::DeadlinePassed { .. }
        | BeginAttemptOutcome::RunPaused
        | BeginAttemptOutcome::RunQuarantined
        | BeginAttemptOutcome::RunEnding { .. }) => {
            AttemptConfirmationBegun::NotBegun(other.clone())
        }
    })
}

// ---------------------------------------------------------------------------
// Wake-up claim -> version check -> begin pass
// ---------------------------------------------------------------------------

/// Set of `workflow_version_id`s served by this worker process.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RegisteredWorkflowVersions {
    by_id: HashMap<i32, ExecutionMode>,
}

impl RegisteredWorkflowVersions {
    pub fn from_ids(ids: impl IntoIterator<Item = (i32, ExecutionMode)>) -> Self {
        Self {
            by_id: ids.into_iter().collect(),
        }
    }

    pub fn contains(&self, workflow_version_id: i32) -> bool {
        self.by_id.contains_key(&workflow_version_id)
    }

    pub fn version_ids(&self) -> Vec<i32> {
        let mut ids: Vec<i32> = self.by_id.keys().copied().collect();
        ids.sort_unstable();
        ids
    }

    pub fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }
}

/// One claimed and begun workflow wake-up ready for child wake-up seat hand-off.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedBegunWakeUp {
    pub workflow_run_id: Uuid,
    pub worker_id: i32,
    pub claim_generation: i64,
    pub retention_class_id: i16,
    pub route_id: i32,
    pub queue_id: i16,
    pub execution_mode: ExecutionMode,
    pub workflow_version_id: i32,
    pub pending_version_id: Option<i32>,
    pub workflow_name: String,
    pub workflow_version: i16,
    pub form: WorkflowForm,
    pub run_state: WorkflowRunState,
    pub priority: i16,
    pub claimed_at: DateTime<Utc>,
    pub began_at: DateTime<Utc>,
    pub wake_up_placement: i16,
    pub wake_up_crash_count: i16,
    pub wake_up_suspect_count: i16,
    pub deadline: Option<DateTime<Utc>>,
    pub end_window_ends_at: Option<DateTime<Utc>>,
    pub had_older_running_defect: bool,
    pub run_trace_id: Uuid,
    pub run_span_id: i64,
    pub wake_up_span_id: i64,
}

/// Complete outcome of one [`run_wake_up_claim_and_begin_pass`] call.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WakeUpClaimPassOutcome {
    pub ready_to_dispatch: Vec<PreparedBegunWakeUp>,
    /// The claimed fresh-process confirmations (the record of the run's last
    /// begun wake-up has seat end 16), not begun: each begins only once its
    /// fresh isolated child is ready.
    pub confirmations: Vec<ClaimedWakeUp>,
    pub released_unserved_version_ids: Vec<i32>,
    pub reconciled_without_dispatch: usize,
    pub worker_live: bool,
    pub cluster_permits_exhausted: bool,
    pub exhausted_queue_ids: Vec<i16>,
    pub claimed_count: usize,
    pub cut_at_stop: bool,
}

/// Runs one wake-up claim -> version check -> probe of the replaced wake-up
/// -> synchronous `begin_wake_up` pass.
///
/// Zero prefetch: callers set `request.limit` to the exact number of currently
/// free wake-up seats of the routes' execution mode. Before the begins, one
/// probe per pair of leaves reads the record of each claimed run's last
/// begun wake-up ([`read_replaced_wake_ups`]): the stored fact of the
/// fresh-process rule. A claimed entry whose replaced wake-ups need a
/// fresh-process confirmation (seat end 16 behind the worker losses, or the
/// bound of the walk reached) is not begun here: it goes to
/// `confirmations`, and begins only once its fresh isolated child is
/// ready.
///
/// Errors: the claim, the probe, a release or a begin failed
/// ([`BrokerError`]); the entries claimed and not yet begun stay claimed by
/// the worker. The worker reconciles them at the start of its next claim
/// pass, after a listener reconnect, or the reaper releases them.
pub async fn run_wake_up_claim_and_begin_pass(
    pool: &CorePool,
    log: StatementLog,
    request: &ClaimWakeUpsRequest,
    registered_versions: &RegisteredWorkflowVersions,
    crash_limit: Option<i16>,
    stop: &CancellationToken,
) -> Result<WakeUpClaimPassOutcome, BrokerError> {
    if stop.is_cancelled() {
        return Ok(WakeUpClaimPassOutcome {
            worker_live: true,
            cut_at_stop: true,
            ..Default::default()
        });
    }

    let claim = claim_wake_ups(pool, log, request).await?;
    if !claim.claimed.is_empty() {
        crash_site(CrashPoint::AfterWakeUpClaimCommit);
    }
    let mut outcome = WakeUpClaimPassOutcome {
        worker_live: claim.worker_live,
        cluster_permits_exhausted: claim.cluster_permits_exhausted,
        exhausted_queue_ids: claim.exhausted_queue_ids,
        claimed_count: claim.claimed.len(),
        ..Default::default()
    };
    if claim.claimed.is_empty() {
        return Ok(outcome);
    }
    if stop.is_cancelled() {
        outcome.cut_at_stop = true;
        return Ok(outcome);
    }
    let keys: Vec<ReplacedWakeUpKey> = claim
        .claimed
        .iter()
        .map(|entry| ReplacedWakeUpKey {
            workflow_run_id: entry.workflow_run_id,
            retention_class_id: entry.retention_class_id,
        })
        .collect();
    let replaced = read_replaced_wake_ups(pool, log, &keys).await?;
    let begins = WakeUpBegins {
        pool,
        log,
        worker_id: request.worker_id,
        registered_versions,
        crash_limit,
        replaced: &replaced,
    };
    let mut unserved_seen: HashSet<i32> = HashSet::new();
    for entry in claim.claimed {
        if stop.is_cancelled() {
            outcome.cut_at_stop = true;
            break;
        }
        begins
            .begin_claimed(entry, &mut unserved_seen, &mut outcome)
            .await?;
    }
    Ok(outcome)
}

/// What the begins of one wake-up claim pass share.
struct WakeUpBegins<'a> {
    pool: &'a CorePool,
    log: StatementLog,
    worker_id: i32,
    registered_versions: &'a RegisteredWorkflowVersions,
    crash_limit: Option<i16>,
    /// The probe of the replaced wake-ups of the claimed entries.
    replaced: &'a ReplacedWakeUpRead,
}

impl WakeUpBegins<'_> {
    /// Begins the claimed `entry` into `outcome`: a fresh-process
    /// confirmation of a served version is kept not begun; an entry of a
    /// version that this worker does not serve is released unhosted; a
    /// begun one is ready to dispatch; every other answer of the begin is
    /// counted as reconciled without dispatch.
    ///
    /// Errors: a release or the begin failed ([`BrokerError`]).
    async fn begin_claimed(
        &self,
        entry: ClaimedWakeUp,
        unserved_seen: &mut HashSet<i32>,
        outcome: &mut WakeUpClaimPassOutcome,
    ) -> Result<(), BrokerError> {
        let versions = self.registered_versions;
        let confirmation = self
            .replaced
            .found
            .get(&entry.workflow_run_id)
            .is_some_and(|replaced| replaced.needs_fresh_process_confirmation());
        if confirmation && (versions.is_empty() || versions.contains(entry.workflow_version_id)) {
            outcome.confirmations.push(entry);
            return Ok(());
        }
        if !versions.is_empty() && !versions.contains(entry.workflow_version_id) {
            let _released = release_wake_up_unhosted(
                self.pool,
                self.log,
                entry.workflow_run_id,
                entry.retention_class_id,
                self.worker_id,
                entry.claim_generation,
                None,
                None,
            )
            .await?;
            if unserved_seen.insert(entry.workflow_version_id) {
                outcome
                    .released_unserved_version_ids
                    .push(entry.workflow_version_id);
            }
            outcome.reconciled_without_dispatch += 1;
            return Ok(());
        }
        let served_ids = match versions.is_empty() {
            true => None,
            false => Some(versions.version_ids()),
        };
        let begin_res = begin_wake_up(
            self.pool,
            self.log,
            &BeginWakeUpRequest {
                workflow_run_id: entry.workflow_run_id,
                retention_class_id: entry.retention_class_id,
                worker_id: self.worker_id,
                claim_generation: entry.claim_generation,
                served_version_ids: served_ids,
                crash_limit: self.crash_limit,
            },
        )
        .await?;
        crash_site(CrashPoint::AfterWakeUpBeginCommit);
        self.note_begin(entry, begin_res, unserved_seen, outcome);
        Ok(())
    }

    /// Notes the answer `begin_res` of the begin of `entry` in `outcome`.
    fn note_begin(
        &self,
        entry: ClaimedWakeUp,
        begin_res: BeginWakeUpOutcome,
        unserved_seen: &mut HashSet<i32>,
        outcome: &mut WakeUpClaimPassOutcome,
    ) {
        match begin_res {
            BeginWakeUpOutcome::Begun(begun) | BeginWakeUpOutcome::AlreadyBegun(begun) => {
                outcome
                    .ready_to_dispatch
                    .push(prepared_wake_up_of(entry, &begun));
            }
            BeginWakeUpOutcome::ReleasedToVersionRoute { target_version_id } => {
                if unserved_seen.insert(target_version_id) {
                    outcome
                        .released_unserved_version_ids
                        .push(target_version_id);
                }
                outcome.reconciled_without_dispatch += 1;
            }
            BeginWakeUpOutcome::EndedOwedE2 { .. }
            | BeginWakeUpOutcome::StoppedNoWakeUp { .. }
            | BeginWakeUpOutcome::QuarantinedAtCrashLimit { .. }
            | BeginWakeUpOutcome::LostClaim
            | BeginWakeUpOutcome::RunAbsent
            | BeginWakeUpOutcome::Defect => {
                outcome.reconciled_without_dispatch += 1;
            }
        }
    }
}

/// The begun wake-up of the claimed entry `claimed`, whose begin answered
/// `begun`. Pure.
pub fn prepared_wake_up_of(
    claimed: ClaimedWakeUp,
    begun: &crate::workflow_engine::wake_up::BegunWakeUp,
) -> PreparedBegunWakeUp {
    PreparedBegunWakeUp {
        workflow_run_id: claimed.workflow_run_id,
        worker_id: begun.worker_id,
        claim_generation: claimed.claim_generation,
        retention_class_id: claimed.retention_class_id,
        route_id: claimed.route_id,
        run_trace_id: begun.run_trace_id,
        run_span_id: begun.run_span_id,
        wake_up_span_id: begun.wake_up_span_id,
        queue_id: claimed.queue_id,
        execution_mode: claimed.execution_mode,
        workflow_version_id: begun.workflow_version_id,
        pending_version_id: begun.pending_version_id,
        workflow_name: claimed.workflow_name,
        workflow_version: claimed.workflow_version,
        form: begun.form,
        run_state: begun.run_state,
        priority: claimed.priority,
        claimed_at: claimed.claimed_at,
        began_at: begun.began_at,
        wake_up_placement: begun.wake_up_placement,
        wake_up_crash_count: begun.wake_up_crash_count,
        wake_up_suspect_count: begun.wake_up_suspect_count,
        deadline: begun.deadline,
        end_window_ends_at: begun.end_window_ends_at,
        had_older_running_defect: begun.had_older_running_defect,
    }
}
