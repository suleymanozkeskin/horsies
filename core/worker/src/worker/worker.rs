//! Worker coordinator wiring claim -> parent batch begin -> the one
//! settle of a child exit (probation, incident) -> unified 64-item end batch
//! -> dead-worker recovery & task maintenance passes.

use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant as StdInstant};

use chrono::{DateTime, Utc};
use tokio::time::Instant as TokioInstant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::worker::cancel_router::LiveWakeUps;
use crate::worker::children::SnapshotClock;
use crate::worker::claim_pass::{
    begin_claimed_ahead, run_claim_and_begin_pass, run_wake_up_claim_and_begin_pass,
    AttemptConfirmation, BeginRoom, BegunForChild, ClaimPassEnd, ClaimPassOutcome, ClaimPassScope,
    ClaimedAheadAttempt, DroppedClaim, PreparedBegunAttempt, PreparedBegunWakeUp,
    RegisteredTaskBodies, RegisteredWorkflowVersions, UnbegunClaim,
};
use crate::worker::claim_skips::{LearnedSkips, MissingBodySnapshot};
use crate::worker::end_write_span::{write_held_end, HeldEndWrite};
use crate::worker::executor::slots::outcome::compute_retry_delay;
use crate::worker::executor::slots::{
    BlockedLoopCause, ClaimedTask, ExitDecision, WakeUpSettlement, STOPPED_AT_STOP_REQUEST_CODE,
};
use crate::worker::finalize_batch::{
    CloseReport, CoreEndBatchWriter, EndBatchWriteError, FinalizeBatcher,
    FINALIZE_BATCH_CLOSE_TIMEOUT,
};
use crate::worker::held_claims::HeldClaims;
use crate::worker::held_ends::{ClaimGate, HeldEnds};
use crate::worker::liveness::EndPathStop;
use crate::worker::locked_runs::{KeptClaims, LockedRuns, WakeUpClaim};
use crate::worker::own_stop::{write_own_stop, OwnStopWrite};
use crate::worker::probation::{
    classify_child_exit_with_wake_ups, record_child_process_incident, ChildExitTrigger,
    ChildOccupantFacts, ChildProcessIncidentDraft, ProbationError, ProbationVerdict,
    WakeUpOccupantFacts,
};
use crate::worker::recovery::{
    run_reaper_pass, NextSettlement, ReaperPassContext, ReaperPassMemory, ReaperPassOptions,
    ReaperPassReport, ReaperRelayInputs, TaskEndDeadWorkerReleaser,
};
use crate::worker::relay::{
    log_relay_failures, relay_held_commands, AppOutboxListenStopped, AppOutboxRelays, PassLimits,
    RelayError, RelayInputs, RelayLoopInputs, RelayPassReport, RelaySource, RelayWalk,
    RELAY_LISTEN_SAFETY_PASS_EVERY,
};
use crate::worker::waiting_runs::{RoundEnd, WaitingRunPasses, WaitingRuns};
use perennial_core_db::db::{CorePool, WORST_END_AFTER_DEADLINE};
use perennial_core_durable::durable::wake_up::{
    release_unheld_wake_ups, release_unreached_wake_up, ReconciledWorkerWakeUps,
    ReleasedUnheldWakeUps, ReleasesEnd, WakeUpPolicy,
};
use perennial_core_model::catalog::{BuiltInCode, SeatEndCode};
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::defaults::RELAY_BATCH;
use perennial_core_model::core::lifecycle::AttemptFence;
#[cfg(any(test, feature = "test-support"))]
use perennial_core_model::core::lifecycle::ExitFacts;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::value_codec::ValueCodec;
use perennial_core_model::events::SpanEndState;
use perennial_core_store::broker::claims::{
    has_due_unclaimed_attempt, has_due_unclaimed_wake_up, renew_attempt_leases,
    ClaimAttemptsRequest, ClaimRouteInput, ClaimWakeUpsRequest, ClaimedWakeUp, LeftInRoutes,
    NextDue, WakeUpClaimRouteInput,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::owed_notices::NoticePump;
use perennial_core_store::broker::pools::OpenPools;
use perennial_core_store::broker::registries::WorkerRegistration;
use perennial_core_store::broker::terminalization::{
    EndBatchOptions, EndTaskRunItem, EndTaskRunItemOutcome, EndTaskRunRetry, LostWorkCause,
};
use perennial_core_store::broker::worker_state::{
    write_worker_state_snapshot, AppDatabaseWithoutListen, WorkerStateError, WorkerStateSnapshot,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::{
    give_back_unbegun_wake_up, WakeUpReleaseOutcome,
};

/// How many renewals of a held claim fit in its claim lease.
const CLAIM_RENEWALS_PER_LEASE: u32 = 3;

/// What one renewal turn of the held claims did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimRenewalReport {
    /// The held claims that the turn asked to renew.
    pub asked: usize,
    /// The claims that the statement renewed.
    pub renewed: usize,
    /// The held claims past the renewal age bound, left to expire.
    pub left_to_expire: usize,
}

/// Configuration for constructing a [`WorkerCoordinator`].
#[derive(Debug, Clone)]
pub struct WorkerCoordinatorConfig {
    pub registration: WorkerRegistration,
    pub routes: Vec<ClaimRouteInput>,
    /// Mapping from `queue_id` to its `ISOLATED` claim `route_id` for solo-at-once probation.
    pub isolated_routes: HashMap<i16, i32>,
    pub registered_bodies: RegisteredTaskBodies,
    /// Wake-up claim routes served by this worker (empty for task-only workers).
    pub wake_up_routes: Vec<WakeUpClaimRouteInput>,
    /// Workflow versions served by this worker.
    pub registered_workflow_versions: RegisteredWorkflowVersions,
    /// The segment step limit of each durable function version, from its
    /// checked declaration.
    pub segment_limits:
        HashMap<(String, i16), perennial_core_model::core::declarations::SegmentStepLimit>,
    /// Validated wake-up timing & crash-limit policy (`None` for task-only workers).
    pub wake_up_policy: Option<WakeUpPolicy>,
    pub claim_limit: ClaimLimit,
    pub claim_lease: Duration,
    /// The oldest claimed, not begun attempt whose lease the worker renews.
    pub max_claim_renew_age: Duration,
    pub end_batch_flushers: NonZeroUsize,
    pub end_batch_queue_capacity: usize,
    pub end_batch_options: EndBatchOptions,
    /// The held end store of the worker: every end write of the coordinator
    /// is held in it and sent by the one resend rule of the end path; its
    /// confirmations of liveness after a loss are the end batcher's.
    pub held_ends: HeldEnds,
    /// The death span of this worker: a begun attempt that it lost sight of for
    /// so long is ended by the worker itself
    /// ([`WorkerCoordinator::end_unsettled_attempts`]). The reaper judges each
    /// other worker by the span which that worker registered.
    pub owner_death_span: Duration,
    pub reaper_options: ReaperPassOptions,
    /// The wake-ups that the children of the worker hold, the registry that
    /// the beats renew the leases of.
    pub live_wake_ups: LiveWakeUps,
}

/// Logs that a claim turn gave back wake-ups of the workflow versions
/// `version_ids`, which this worker does not serve. A run that was moved to
/// such a version waits until a worker that serves it claims the run.
fn log_released_unserved_versions(version_ids: &[i32]) {
    if version_ids.is_empty() {
        return;
    }
    tracing::info!(
        ?version_ids,
        "the worker gave back wake-ups of workflow versions that it does not serve; their runs \
         wait for a worker that serves these versions"
    );
}

/// Outcome of one [`WorkerCoordinator::run_wake_up_claim_turn`] execution.
///
/// Each begun wake-up is handed to the caller's receiver as soon as its own
/// begin answers, so this summary holds only the remaining claims and counts.
#[derive(Debug, Clone, Default)]
pub struct WorkerWakeUpClaimTurn {
    /// The claimed fresh-process confirmations, not begun: each begins on a
    /// fresh isolated child once that child is ready.
    pub confirmations: Vec<ClaimedWakeUp>,
    /// The claimed wake-ups that the turn did not begin because the worker
    /// stops: each is to release
    /// ([`WorkerCoordinator::release_unbegun_claim`]).
    pub unbegun: Vec<ClaimedWakeUp>,
    pub reconciled_without_dispatch: usize,
    /// The claims that the turn settled with nothing to run and nothing that is
    /// due again at once ([`WakeUpClaimPassOutcome::settled_without_dispatch`]).
    ///
    /// [`WakeUpClaimPassOutcome::settled_without_dispatch`]: crate::worker::claim_pass::WakeUpClaimPassOutcome::settled_without_dispatch
    pub settled_without_dispatch: usize,
    pub worker_live: bool,
    /// What the claim of the turn left in its routes.
    pub left: LeftInRoutes,
    /// How the turn ended after its claim.
    pub end: ClaimPassEnd,
}

/// What the claim loop sees in [`WorkerWakeUpClaimTurn::left`]. When a
/// clearable failure left claims in the database alongside at least one begun
/// wake-up, `MoreCanBeDue` runs the next claim step immediately to reconcile
/// the remaining claims; when zero wake-ups began, `NotRead` lets the loop
/// back off without spinning. Pure.
const fn wake_up_turn_left(
    left_claimed: bool,
    begun_count: usize,
    claimed_left: LeftInRoutes,
) -> LeftInRoutes {
    match (left_claimed, begun_count > 0) {
        (true, true) => LeftInRoutes::MoreCanBeDue,
        (true, false) => LeftInRoutes::NotRead,
        (false, _) => claimed_left,
    }
}

/// How one give-back of a claimed wake-up ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GiveBackEnd {
    /// The database answered: the claim went back, or it was no longer the
    /// claim of this worker.
    Answered,
    /// The give-back failed: it waited in the server until its bound, behind a
    /// lock of the entry, or it met another failure (a lost connection, a
    /// checkout that failed, a deadlock). The worker keeps the claim for its
    /// next try.
    Kept,
}

/// Dispatchable attempt returned by [`WorkerCoordinator::run_claim_turn`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchableAttempt {
    pub attempt: PreparedBegunAttempt,
    /// The decoded input, for the child.
    pub input: Vec<u8>,
    /// True when the attempt must run alone in a fresh isolated child
    /// (`occupants_done == 0`), e.g. code-16 fresh confirmation or final try.
    pub requires_fresh_isolated_process: bool,
}

/// Why no child runs a begun attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoLaunchCause {
    /// The value codec reported the stored input erased.
    InputErased,
    /// The decoded input is not UTF-8 text, the form that a child takes.
    InputNotText,
    /// A stop request reached the attempt before its launch.
    StopRequested,
}

/// A begun attempt that no child runs: the worker owes its end
/// ([`WorkerCoordinator::settle_before_launch`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndBeforeLaunch {
    pub attempt: PreparedBegunAttempt,
    pub cause: NoLaunchCause,
}

/// The execution modes whose routes one claim turn takes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimedModes<'a> {
    /// Every mode that the worker serves.
    EveryServedMode,
    /// Only the routes of these modes.
    Only(&'a [ExecutionMode]),
}

impl ClaimedModes<'_> {
    /// Whether the routes of `mode` are taken. Pure.
    pub fn names(self, mode: ExecutionMode) -> bool {
        match self {
            Self::EveryServedMode => true,
            Self::Only(modes) => modes.contains(&mode),
        }
    }
}

/// Outcome of one [`WorkerCoordinator::run_claim_turn`] execution.
#[derive(Debug, Clone, Default)]
pub struct WorkerClaimTurn {
    pub ready_to_dispatch: Vec<DispatchableAttempt>,
    /// The claimed fresh-process confirmations of attempts lost in a reused
    /// child, not begun: each begins only once its fresh isolated child is
    /// ready ([`WorkerCoordinator::begin_attempt_confirmation`]).
    pub confirmations: Vec<AttemptConfirmation>,
    /// The attempts claimed beyond the free seats, not begun: each begins
    /// once a seat takes it ([`WorkerCoordinator::begin_claimed_ahead`]).
    pub claimed_ahead: Vec<ClaimedAheadAttempt>,
    /// The attempts whose begin got no reply and may have committed: the same
    /// begin is sent again ([`WorkerCoordinator::begin_claimed_ahead`]).
    pub begin_unanswered: Vec<ClaimedAheadAttempt>,
    /// The claims that the turn did not begin: each is to release
    /// ([`crate::worker::executor::slots::OutcomeWriter::release_unreached`]).
    pub unbegun: Vec<UnbegunClaim>,
    /// The begun attempts that no child runs. The turn writes no end: a write
    /// can wait as long as `T_self`, and the attempts to dispatch wait for the
    /// turn.
    pub ends_before_launch: Vec<EndBeforeLaunch>,
    /// The claims that the turn released to the `ISOLATED` route of their queue,
    /// due as before: the next turn of the isolated children can take them.
    pub moved_to_isolated_route: usize,
    pub codec_refused_task_run_ids: Vec<Uuid>,
    /// The task runs whose stored record cannot be read
    /// ([`ClaimPassOutcome::unreadable_task_run_ids`]).
    pub unreadable_task_run_ids: Vec<Uuid>,
    /// The claims that the turn settled with nothing to run and nothing that is
    /// due again at once ([`ClaimPassOutcome::settled_without_dispatch`]).
    pub settled_without_dispatch: usize,
    pub worker_live: bool,
    pub end: ClaimPassEnd,
    /// What the claim of the turn left in its routes.
    pub left: LeftInRoutes,
}

/// One occupant of an exited child: the facts of the exit about it, its
/// begun attempt, and its claimed task (its retry facts and stored retry
/// policy).
#[derive(Debug, Clone)]
pub struct ExitedOccupant {
    pub facts: ChildOccupantFacts,
    pub attempt: PreparedBegunAttempt,
    pub task: ClaimedTask,
}

/// One wake-up of an exited child: its facts for the probation and the
/// begun wake-up that the worker dispatched.
#[derive(Debug, Clone)]
pub struct ExitedWakeUp {
    pub facts: WakeUpOccupantFacts,
    pub wake_up: PreparedBegunWakeUp,
}

/// The exit of one child, as [`WorkerCoordinator::settle_child_exit`]
/// takes it: the execution mode of the child, the occupants it finished
/// before, the trigger of the exit, and every occupant that it ended: the
/// task attempts and the wake-ups.
#[derive(Debug, Clone, Copy)]
pub struct ChildExitInput<'a> {
    pub execution_mode: ExecutionMode,
    pub occupants_done: u64,
    pub trigger: ChildExitTrigger,
    pub occupants: &'a [ExitedOccupant],
    pub wake_ups: &'a [ExitedWakeUp],
    /// What the worker saw of the loss of the child: the fallback error
    /// message of each occupant's end.
    pub loss: &'a str,
    /// Holder location and blocked duration when the child was killed for a
    /// blocked shared event loop.
    pub blocked_loop: Option<&'a BlockedLoopCause>,
}

/// Whether the settlement of a child exit recorded its incident.
#[derive(Debug)]
pub enum IncidentRecord {
    /// The exit owes no incident: fewer than 2 shared suspects.
    NotOwed,
    Recorded,
    /// The record failed; the ends were written all the same.
    NotWritten,
}

/// Outcome of settling a dead or killed child process via
/// [`WorkerCoordinator::settle_child_exit`]: each attempt's end write, each
/// wake-up's end, and the incident record.
#[derive(Debug)]
pub struct ChildExitSettlement {
    pub outcomes: Vec<(Uuid, HeldEndWrite)>,
    /// The seat end and the code that the coordinator decided for each
    /// attempt occupant.
    pub decisions: Vec<(Uuid, ExitDecision)>,
    pub wake_up_outcomes: Vec<(Uuid, WakeUpSettlement)>,
    pub incident: IncidentRecord,
}

/// The occupant `task_run_id` of `occupants`.
///
/// # Panics
///
/// When no occupant has that id: the classification gives one verdict per
/// occupant it was given, so a verdict for another task run is a defect.
#[cfg(any(test, feature = "test-support"))]
fn exited_occupant(occupants: &[ExitedOccupant], task_run_id: Uuid) -> &ExitedOccupant {
    let by_id: HashMap<Uuid, &ExitedOccupant> = occupants
        .iter()
        .map(|occupant| (occupant.facts.task_run_id, occupant))
        .collect();
    exited_occupant_in(&by_id, task_run_id)
}

/// Looks up `task_run_id` in the pre-indexed occupant map in O(1).
fn exited_occupant_in<'a>(
    occupants: &HashMap<Uuid, &'a ExitedOccupant>,
    task_run_id: Uuid,
) -> &'a ExitedOccupant {
    match occupants.get(&task_run_id) {
        Some(occupant) => occupant,
        None => panic!("the verdict of an exited child names task run {task_run_id}, which no occupant of the exit is"),
    }
}

/// The stored error message of an exited child occupant: blocked-loop kills
/// carry the culprit's holder location and blocked duration (or the neighbour
/// message), an occupant that was stuck after the return of its body says so,
/// and every other seat end stores the child loss detail.
fn child_exit_error_message(
    seat_end: SeatEndCode,
    code: BuiltInCode,
    loss: &str,
    blocked_loop: Option<&BlockedLoopCause>,
) -> String {
    if code == BuiltInCode::TaskStuckAfterReturn {
        return format!(
            "the body returned, and the encode and the send of its result made no progress; {loss}"
        );
    }
    match seat_end {
        SeatEndCode::BlockedSharedEventLoop => match blocked_loop {
            Some(cause) if !cause.location.as_str().is_empty() => format!(
                "blocked shared event loop for {} microseconds at {}",
                cause.blocked_micros, cause.location
            ),
            Some(cause) => format!(
                "blocked shared event loop for {} microseconds",
                cause.blocked_micros
            ),
            None => loss.to_owned(),
        },
        SeatEndCode::KilledAsNeighbourOfBlockedLoop => match blocked_loop {
            Some(cause) => format!(
                "killed because another occupant blocked the shared event loop for {} microseconds",
                cause.blocked_micros
            ),
            None => "killed because another occupant blocked the shared event loop".to_owned(),
        },
        SeatEndCode::Suspended
        | SeatEndCode::ReArmed
        | SeatEndCode::Yielded
        | SeatEndCode::WorkflowRunEnded
        | SeatEndCode::QuarantinedWorkflowRun
        | SeatEndCode::NewSegment
        | SeatEndCode::WorkerShutdownDrainBound
        | SeatEndCode::CrashedAloneInFreshChildProcess
        | SeatEndCode::MemoryLimitAloneInFreshChildProcess
        | SeatEndCode::TimeLimitAloneInOwnCode
        | SeatEndCode::WorkerLost
        | SeatEndCode::NotHeldByWorker
        | SeatEndCode::LostWithSharedChildProcess
        | SeatEndCode::StuckChildKilled
        | SeatEndCode::EndNotRecorded
        | SeatEndCode::LostInReusedChildProcess
        | SeatEndCode::TimeLimitOnSharedSeat
        | SeatEndCode::TimeLimitInDatabaseCall
        | SeatEndCode::BodyEnded
        | SeatEndCode::StoppedAtStopRequest
        | SeatEndCode::KilledAsNeighbourOfStuckOccupant
        | SeatEndCode::InlineStepStoppedByWakeUpTimeLimit
        | SeatEndCode::StoredInputUnreadable
        | SeatEndCode::SeatOccupantLeaseExpired
        | SeatEndCode::SeatDefect
        | SeatEndCode::DatabaseCallFailed
        | SeatEndCode::DatabaseStatementRefused
        | SeatEndCode::RecordUnreadable
        | SeatEndCode::ResultRefusedByValueCodec
        | SeatEndCode::InlineStepStoppedByDatabaseFailure => loss.to_owned(),
    }
}

/// Errors returned by [`WorkerCoordinator`] operations.
#[derive(Debug, thiserror::Error)]
pub enum WorkerCoordinatorError {
    #[error(transparent)]
    Broker(#[from] BrokerError),
    #[error(transparent)]
    Probation(#[from] ProbationError),
    /// A step of a recovery pass failed. Only the in-process test runtime
    /// raises it: it stops at a failed step that the worker only logs.
    #[error("recovery step {} failed ({failed_steps} failed): {cause}", step.name())]
    RecoveryStepFailed {
        step: crate::worker::recovery::RecoveryStep,
        cause: String,
        failed_steps: usize,
    },
    #[error("invalid attempt fence for task_run_id {task_run_id}: {detail}")]
    InvalidFence { task_run_id: Uuid, detail: String },
    /// A send of the end failed with an error that no resend can clear;
    /// the row waits for recovery.
    #[error(
        "the end write of task_run_id {task_run_id} was refused after {sends} sends \
         ({left:?}): {error}"
    )]
    EndWriteFailed {
        task_run_id: Uuid,
        error: EndBatchWriteError,
        sends: u32,
        left: SpanEndState,
    },
    /// The end was held for `T_self` and no send applied: the worker stops
    /// by the liveness rule, and the reaper recovers the row.
    #[error(
        "the end of task_run_id {task_run_id} was not written after {sends} sends ({left:?}); \
         the worker stops: {stop}"
    )]
    EndHeldPastSelfStop {
        task_run_id: Uuid,
        stop: EndPathStop,
        sends: u32,
        left: SpanEndState,
    },
    /// The end batcher closed at the worker stop before a send applied.
    #[error(
        "the end batcher closed before the end of task_run_id {task_run_id} was written \
         ({sends} sends, {left:?})"
    )]
    EndBatcherClosed {
        task_run_id: Uuid,
        sends: u32,
        left: SpanEndState,
    },
    /// The last send did not write the end, and the held end store could not
    /// keep it for a resend: the worker stops by the liveness rule, and the
    /// reaper recovers the row.
    #[error(
        "the end of task_run_id {task_run_id} was not held after {sends} sends ({left:?}); the \
         worker stops: {stop}"
    )]
    HeldEndsAtBound {
        task_run_id: Uuid,
        stop: EndPathStop,
        sends: u32,
        left: SpanEndState,
    },
    /// A send of a wake-up end failed with an error that no resend can
    /// clear; the entry stays claimed by this worker for the reaper.
    #[error(
        "the end write of the wake-up of workflow run {workflow_run_id} was refused after \
         {sends} sends: {error}"
    )]
    WakeUpEndRefused {
        workflow_run_id: Uuid,
        error: BrokerError,
        sends: u32,
    },
    /// The wake-up end was held for `T_self` and no send applied: the
    /// worker stops by the liveness rule, and the reaper recovers the entry.
    #[error(
        "the end of the wake-up of workflow run {workflow_run_id} was not written after \
         {sends} sends; the worker stops: {stop}"
    )]
    WakeUpEndHeldPastSelfStop {
        workflow_run_id: Uuid,
        stop: EndPathStop,
        sends: u32,
    },
    /// The last send did not write the wake-up end, and the held end store
    /// could not keep it for a resend: the worker stops by the liveness rule,
    /// and the reaper recovers the entry.
    #[error(
        "the end of the wake-up of workflow run {workflow_run_id} was not held after {sends} \
         sends; the worker stops: {stop}"
    )]
    WakeUpEndNotHeld {
        workflow_run_id: Uuid,
        stop: EndPathStop,
        sends: u32,
    },
}

impl WorkerCoordinatorError {
    /// Whether a statement waited in the server until its end
    /// ([`BrokerError::waited_in_the_server`]). Pure.
    pub(crate) fn waited_in_the_server(&self) -> bool {
        matches!(self, Self::Broker(error) if error.waited_in_the_server())
    }
}

/// Cohesive worker parent coordinator wiring claim -> parent batch begin
/// -> the one settle of a child exit -> unified 64-item end batch -> recovery.
mod attempt_confirmations;
mod isolated_routes;
pub(crate) mod lost_ends;
mod refused_wake_ups;
mod unsettled_attempts;
mod wake_up_ends;
mod withdrawn_versions;

pub use attempt_confirmations::{AttemptConfirmationBegin, ConfirmationBeginError};
pub(crate) use isolated_routes::WaitingIsolatedRoute;
pub use wake_up_ends::KeptWakeUpBegin;
pub(crate) use withdrawn_versions::VersionWithdrawn;
use withdrawn_versions::WithdrawnVersions;

/// Records that errors after committed wake-up claims, begins or end
/// writes left claimed entries to reconcile at the start of a claim pass,
/// and which claimed entries a reconcile must not release.
///
/// An error of a held wake-up begin or end write leaves the run still held
/// by this worker until its settle task forgets it. The flag is set only
/// when that run is forgotten, so the reconcile sees the entry unheld.
#[derive(Default)]
struct WakeUpReconcile {
    pending_after_forget: Mutex<HashSet<Uuid>>,
    /// The runs whose wake-up a killed child may still run, because its exit
    /// was not seen. Bounded by the seats of the worker: a run comes here only
    /// at the stop of its pool, or at a defect of its slot.
    may_still_run: Mutex<HashSet<Uuid>>,
    needed: AtomicBool,
}

impl WakeUpReconcile {
    /// Notes an error after a committed wake-up claim pass, with no locally
    /// held run to forget first.
    fn note_claim_pass_error(&self) {
        self.needed.store(true, Ordering::Release);
    }

    /// Notes an error of a held wake-up begin or end write for `run`: the
    /// reconcile waits until the worker forgets the run.
    fn note_held_error(&self, run: Uuid) {
        let mut pending = self
            .pending_after_forget
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let _new = pending.insert(run);
    }

    /// Notes that the worker forgot the held wake-up of `run`: when an error
    /// left it claimed, the next claim pass reconciles it.
    fn run_forgotten(&self, run: Uuid) {
        let pending = self
            .pending_after_forget
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&run);
        if pending {
            self.note_claim_pass_error();
        }
    }

    /// Consumes whether the next claim pass reconciles claimed wake-ups.
    fn take_needed(&self) -> bool {
        self.needed.swap(false, Ordering::AcqRel)
    }

    /// Notes that a killed child may still run the wake-up of `run`.
    fn note_may_still_run(&self, run: Uuid) {
        let _new = self
            .may_still_run
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(run);
    }

    /// The runs whose entries a reconcile keeps: `held_runs`, and the runs
    /// whose wake-up may still run.
    fn kept_runs(&self, held_runs: &HashSet<Uuid>) -> HashSet<Uuid> {
        let may_still_run = self
            .may_still_run
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        held_runs.union(&may_still_run).copied().collect()
    }
}

pub struct WorkerCoordinator {
    worker_id: i32,
    /// `perennial_workers.booted_at` of the registration of this worker.
    booted_at: DateTime<Utc>,
    main_pool: Arc<CorePool>,
    session_pool: Arc<CorePool>,
    log: StatementLog,
    codec: Option<Arc<dyn ValueCodec>>,
    notice_pump: Arc<OpenPools>,
    /// The relays of the app's separate app databases (each its pool, its
    /// outbox and its wake); their pools close at shutdown.
    app_outboxes: AppOutboxRelays,
    routes: Vec<ClaimRouteInput>,
    isolated_routes: HashMap<i16, i32>,
    registered_bodies: RegisteredTaskBodies,
    wake_up_routes: Vec<WakeUpClaimRouteInput>,
    /// The workflow versions whose code a child of this worker does not have:
    /// the worker claims no wake-up of them any more.
    withdrawn_versions: WithdrawnVersions,
    registered_workflow_versions: RegisteredWorkflowVersions,
    segment_limits:
        HashMap<(String, i16), perennial_core_model::core::declarations::SegmentStepLimit>,
    wake_up_policy: Option<WakeUpPolicy>,
    claim_limit: ClaimLimit,
    claim_lease: Duration,
    max_claim_renew_age: Duration,
    /// The claims that the worker holds, each from its claim until its end
    /// or its release, and those that it lost sight of.
    held_claims: HeldClaims,
    /// `T_dead`: how long after its hold dropped a begun attempt counts as
    /// lost ([`WorkerCoordinator::end_unsettled_attempts`]).
    owner_death_span: Duration,
    held_ends: HeldEnds,
    batcher: FinalizeBatcher<CoreEndBatchWriter>,
    releaser: TaskEndDeadWorkerReleaser,
    /// Asks the recovery loop for a look for lost ends ([`lost_ends`]).
    lost_end_look: tokio::sync::Notify,
    learned_skips: Mutex<LearnedSkips>,
    live_wake_ups: LiveWakeUps,
    /// The errors after committed wake-up claims, begins or end writes that
    /// the next claim pass reconciles.
    wake_up_reconcile: WakeUpReconcile,
    /// The runs whose claimed wake-ups this worker gave back because another
    /// session holds them.
    locked_runs: LockedRuns,
    /// The claimed wake-ups whose give-back failed: the worker tries each again
    /// at its first claim step after the delay of the run.
    kept_claims: KeptClaims,
    pass_memory: Mutex<ReaperPassMemory>,
    reaper_options: ReaperPassOptions,
}

impl WorkerCoordinator {
    /// Creates a new [`WorkerCoordinator`] backed by a unified 64-item
    /// [`FinalizeBatcher`] and [`TaskEndDeadWorkerReleaser`]. The coordinator
    /// owns `app_outboxes`, started with their wakes
    /// ([`AppOutboxRelays::start`]): [`WorkerCoordinator::run_app_outbox_relays`]
    /// relays their outboxes, and [`WorkerCoordinator::shutdown`] closes their
    /// pools.
    pub fn new(
        main_pool: Arc<CorePool>,
        session_pool: Arc<CorePool>,
        log: StatementLog,
        codec: Option<Arc<dyn ValueCodec>>,
        notice_pump: Arc<OpenPools>,
        app_outboxes: AppOutboxRelays,
        config: WorkerCoordinatorConfig,
    ) -> Self {
        perennial_core_model::refusal::install_defect_panic_hook();
        let regains = config.held_ends.regains().clone();
        let writer = CoreEndBatchWriter::new(
            Arc::clone(&main_pool),
            log,
            codec.clone(),
            config.end_batch_options,
            Arc::clone(&notice_pump),
        );
        let batcher = FinalizeBatcher::new(
            writer,
            config.end_batch_flushers,
            config.end_batch_queue_capacity,
            regains,
        );
        let releaser = TaskEndDeadWorkerReleaser::new(Arc::clone(&notice_pump));

        Self {
            worker_id: config.registration.worker_id,
            booted_at: config.registration.booted_at,
            main_pool,
            session_pool,
            log,
            codec,
            notice_pump,
            app_outboxes,
            routes: config.routes,
            isolated_routes: config.isolated_routes,
            registered_bodies: config.registered_bodies,
            wake_up_routes: config.wake_up_routes,
            withdrawn_versions: WithdrawnVersions::default(),
            registered_workflow_versions: config.registered_workflow_versions,
            segment_limits: config.segment_limits,
            wake_up_policy: config.wake_up_policy,
            claim_limit: config.claim_limit,
            claim_lease: config.claim_lease,
            max_claim_renew_age: config.max_claim_renew_age,
            held_claims: HeldClaims::default(),
            owner_death_span: config.owner_death_span,
            held_ends: config.held_ends,
            batcher,
            releaser,
            lost_end_look: tokio::sync::Notify::new(),
            learned_skips: Mutex::new(LearnedSkips::new()),
            live_wake_ups: config.live_wake_ups,
            wake_up_reconcile: WakeUpReconcile::default(),
            locked_runs: LockedRuns::default(),
            kept_claims: KeptClaims::default(),
            pass_memory: Mutex::new(ReaperPassMemory::new()),
            reaper_options: config.reaper_options,
        }
    }

    /// Notes that a wake-up claim pass error followed its committed claim:
    /// the next claim pass reconciles this worker's claimed-but-unheld
    /// wake-ups. A give-back that failed does not come here: the reconcile
    /// waits for the lock of the run, which another session holds
    /// ([`Self::give_back_kept_wake_up_claims`]).
    pub(crate) fn note_wake_up_claim_reconcile_needed(&self) {
        self.wake_up_reconcile.note_claim_pass_error();
    }

    /// Notes that a reconcile of the claim loop failed with `error`: the next claim pass
    /// tries again. One that waited in the server until its end is not tried by the next
    /// pass: the claim loop waited with it, and the session that it waited for can hold
    /// its lock for long. The regular look for lost ends asks for the next one.
    fn note_failed_reconcile(&self, error: &WorkerCoordinatorError) {
        if !error.waited_in_the_server() {
            self.note_wake_up_claim_reconcile_needed();
        }
    }

    /// Notes an error of a held wake-up begin or end write for `run`: the
    /// reconcile waits until the worker forgets the run.
    pub(crate) fn note_wake_up_held_error(&self, run: Uuid) {
        self.wake_up_reconcile.note_held_error(run);
    }

    /// Notes that the worker forgot the held wake-up of `run`: when an error
    /// left it claimed, the next claim pass reconciles it.
    pub(super) fn note_wake_up_run_forgotten(&self, run: Uuid) {
        self.wake_up_reconcile.run_forgotten(run);
    }

    /// Notes that the end of the wake-up of `run` is not known: a killed
    /// child may still run it. Its entry stays claimed by this worker, and no
    /// reconcile releases it: the reaper does, once the worker is declared
    /// dead.
    pub(super) fn note_wake_up_may_still_run(&self, run: Uuid) {
        self.wake_up_reconcile.note_may_still_run(run);
    }

    /// Consumes whether an error left claimed wake-ups to reconcile at the
    /// start of this claim pass.
    pub(crate) fn take_wake_up_claim_reconcile_needed(&self) -> bool {
        self.wake_up_reconcile.take_needed()
    }

    pub fn batcher(&self) -> &FinalizeBatcher<CoreEndBatchWriter> {
        &self.batcher
    }

    /// Resolves with the text of the panic when a task of the notice pump
    /// of the worker's pools panicked.
    pub async fn notice_pump_died(&self) -> String {
        self.notice_pump.notices().died().await
    }

    /// Pokes the pump of the owed notices of the worker's pools: a drain
    /// sends every committed owed notice, of any process. A write of the worker
    /// that can owe a notice is followed by this call. The claim loop also calls
    /// it once in each claim poll interval, for a notice that no other drain sent
    /// (a caller's transaction that committed after its watch ended, or whose
    /// client closed). Never waits.
    pub fn poke_owed_notices(&self) {
        NoticePump::poke(&self.notice_pump);
    }

    /// The interval of the lease renewals of the held claims: a third of
    /// the claim lease, so two renewals can fail before a lease ends.
    pub fn claim_renewal_interval(&self) -> Duration {
        self.claim_lease / CLAIM_RENEWALS_PER_LEASE
    }

    /// The longest time a claimed, not-begun attempt may be held before its
    /// claim is released instead of renewed.
    pub fn max_claim_renew_age(&self) -> Duration {
        self.max_claim_renew_age
    }

    /// Renews the lease of every held claim that waits for its begin and is
    /// not older than the renewal age bound, in one statement. A claim that
    /// the statement did not renew has ended (its lease passed, or its entry
    /// left the worker) or began (a begin committed and its reply was lost);
    /// the next begin of that attempt tells which.
    ///
    /// Errors: [`WorkerCoordinatorError::Broker`] when the statement
    /// failed; no lease changed that the error does not name, and the next
    /// turn renews again.
    pub async fn renew_held_claims(
        &self,
        now: StdInstant,
    ) -> Result<ClaimRenewalReport, WorkerCoordinatorError> {
        let set = self.held_claims.renewal_set(now, self.max_claim_renew_age);
        let renewed = renew_attempt_leases(
            &self.main_pool,
            self.log,
            self.worker_id,
            &set.renew,
            self.claim_lease,
        )
        .await?;
        Ok(ClaimRenewalReport {
            asked: set.renew.len(),
            renewed,
            left_to_expire: set.left_to_expire,
        })
    }

    /// Whether a claim turn may claim now: closed while the liveness gate
    /// is closed or the held ends reach the worker's bounds
    /// ([`HeldEnds::claim_gate`]). The claim loop reads it before each
    /// turn. Never waits.
    pub fn claim_gate(&self) -> ClaimGate {
        self.held_ends.claim_gate()
    }

    /// The longest that one database step of a claim turn takes: the deadline
    /// of a unit of the worker parent, then the end of its statement after it.
    pub fn longest_claim_statement(&self) -> Duration {
        self.main_pool
            .worker_parent_work_deadline()
            .bound()
            .saturating_add(WORST_END_AFTER_DEADLINE)
    }

    /// [`Self::run_claim_turn_of`] over the routes of every execution mode
    /// that the worker serves.
    pub async fn run_claim_turn(
        &self,
        stop: &CancellationToken,
        room: NonZeroUsize,
        begin_room: BeginRoom,
    ) -> Result<WorkerClaimTurn, WorkerCoordinatorError> {
        self.run_claim_turn_of(stop, ClaimedModes::EveryServedMode, room, begin_room)
            .await
    }

    /// Executes one claim -> missing-body check -> pre-begin input decode ->
    /// parent batch begin pass. It gives back the begun attempts that no child
    /// runs (an erased input, a stop before the launch) with the end that the
    /// caller is to write ([`WorkerClaimTurn::ends_before_launch`]).
    /// The pass claims at most `room` attempts of the routes that `modes`
    /// names, and never more than the claim limit of the coordinator: the
    /// claim loop gives the seats that take a task at once. It begins the
    /// claimed attempts only into `begin_room` (the free seats of each
    /// mode); the others stay claimed in `claimed_ahead`. When no route of
    /// the worker is named by `modes`, it claims nothing and returns an empty
    /// turn. The claim skips the runs whose claims this worker holds: each
    /// attempt of a turn is held while a value of the turn stands for it
    /// ([`crate::worker::held_claims`]).
    ///
    /// Errors: the claim failed ([`WorkerCoordinatorError::Broker`]). A failure
    /// after the claim does not fail the turn ([`ClaimPassEnd::Failed`]).
    pub async fn run_claim_turn_of(
        &self,
        stop: &CancellationToken,
        modes: ClaimedModes<'_>,
        room: NonZeroUsize,
        begin_room: BeginRoom,
    ) -> Result<WorkerClaimTurn, WorkerCoordinatorError> {
        let routes: Vec<ClaimRouteInput> = self
            .routes
            .iter()
            .filter(|route| modes.names(route.execution_mode))
            .copied()
            .collect();
        if routes.is_empty() {
            return Ok(WorkerClaimTurn {
                left: LeftInRoutes::NoneDue(NextDue::NoneWaits),
                ..WorkerClaimTurn::default()
            });
        }
        let now_tokio = TokioInstant::now();
        let skipped = {
            let mut skips = self
                .learned_skips
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            skips.current(now_tokio, modes)
        };

        let request = ClaimAttemptsRequest {
            registration: self.registration(),
            routes,
            limit: self.claim_limit.min_usize(room),
            lease: self.claim_lease,
            skipped_task_name_ids: skipped,
            runs_held_by_worker: self.held_claims.runs(),
        };

        let pass = run_claim_and_begin_pass(
            &self.main_pool,
            self.log,
            &request,
            ClaimPassScope {
                registered_bodies: &self.registered_bodies,
                codec: self.codec.as_deref(),
                begin_room,
                held_claims: &self.held_claims,
            },
            NoticeDrain::Pump(&self.notice_pump),
            stop,
        )
        .await?;
        Ok(self.turn_of(pass))
    }

    /// Whether at least one due, unclaimed wake-up of the wake-up routes whose
    /// execution mode is one of `modes` is ready to claim, but for the runs
    /// `runs_held_by_worker`, which the claim skips.
    ///
    /// Errors: the statement failed; nothing was written.
    pub async fn has_due_unclaimed_wake_up(
        &self,
        modes: &[ExecutionMode],
        runs_held_by_worker: &[Uuid],
    ) -> Result<bool, WorkerCoordinatorError> {
        let routes: Vec<WakeUpClaimRouteInput> = self
            .wake_up_routes
            .iter()
            .filter(|route| modes.contains(&route.execution_mode))
            .copied()
            .collect();
        Ok(
            has_due_unclaimed_wake_up(&self.main_pool, self.log, &routes, runs_held_by_worker)
                .await?,
        )
    }

    /// Whether at least one due, unclaimed attempt of the routes that `modes`
    /// names is ready to claim (ignoring currently skipped task names, paused
    /// queues, parked rows, expired deadlines, and the task runs whose claims
    /// this worker holds, which its claim skips).
    pub async fn has_due_unclaimed_attempt(
        &self,
        modes: ClaimedModes<'_>,
    ) -> Result<bool, WorkerCoordinatorError> {
        let routes: Vec<ClaimRouteInput> = self
            .routes
            .iter()
            .filter(|route| modes.names(route.execution_mode))
            .copied()
            .collect();
        if routes.is_empty() {
            return Ok(false);
        }
        let now_tokio = TokioInstant::now();
        let skipped = {
            let mut skips = self
                .learned_skips
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            skips.current(now_tokio, modes)
        };
        Ok(has_due_unclaimed_attempt(
            &self.main_pool,
            self.log,
            &routes,
            skipped.as_slice(),
            &self.held_claims.runs(),
        )
        .await?)
    }

    /// Begins the attempts `attempts`, claimed ahead of the free seats or
    /// left with no reply by an earlier begin, now that seats take them, and
    /// finishes the pass as a claim turn does. The begin of an attempt that
    /// began already gives it to dispatch. The attempts of a begin that failed
    /// are in `begin_unanswered` or in `unbegun`.
    pub async fn begin_claimed_ahead(
        &self,
        attempts: Vec<ClaimedAheadAttempt>,
        stop: &CancellationToken,
    ) -> WorkerClaimTurn {
        let pass = begin_claimed_ahead(
            &self.main_pool,
            self.log,
            self.worker_id,
            attempts,
            NoticeDrain::Pump(&self.notice_pump),
            stop,
        )
        .await;
        self.turn_of(pass)
    }

    /// Logs and counts one claim that the worker dropped at its begin: the
    /// log line and the `reason` label of `perennial.task.claims.released`
    /// carry the same name. Effects: one log line and one count; no
    /// database write (the end statement wrote nothing).
    fn note_dropped_claim(&self, claim: &DroppedClaim) {
        tracing::warn!(
            task_run_id = %claim.task_run_id,
            attempt = claim.log.attempt.get(),
            workflow_run_id = claim.log.step.run_field(),
            step_seq = claim.log.step.seq_field(),
            trace_id = claim.log.trace_id.log_field(),
            cause = claim.cause.reason().as_str(),
            "the claim of the task run is dropped at its begin: the end statement answered {}",
            claim.cause.reason().as_str()
        );
        self.held_ends.telemetry().claim_dropped(claim.cause);
    }

    /// The claim turn of a claim pass: learns the missing bodies and the tasks
    /// with no seat, names the end of each attempt that no child runs, and tags
    /// each attempt to dispatch. Sends no statement.
    fn turn_of(&self, pass: ClaimPassOutcome) -> WorkerClaimTurn {
        for dropped in &pass.dropped_claims {
            self.note_dropped_claim(dropped);
        }
        for (sqlstate, attempts) in &pass.refused_begins {
            self.held_ends
                .telemetry()
                .begins_refused(sqlstate, *attempts);
        }
        for reason in &pass.released {
            self.held_ends.telemetry().released(*reason);
        }
        if !pass.missing_body_task_name_ids.is_empty() || !pass.tasks_without_seat.is_empty() {
            let now = TokioInstant::now();
            let mut skips = self
                .learned_skips
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let _ = skips.learn_missing_bodies(&pass.missing_body_task_name_ids, now);
            let _ = skips.learn_tasks_without_seat(&pass.tasks_without_seat, now);
        }

        let not_launched = |cause: NoLaunchCause| {
            move |attempt: PreparedBegunAttempt| EndBeforeLaunch { attempt, cause }
        };
        let ends_before_launch = pass
            .erased_input_begun
            .into_iter()
            .map(not_launched(NoLaunchCause::InputErased))
            .chain(
                pass.stopped_before_launch
                    .into_iter()
                    .map(not_launched(NoLaunchCause::StopRequested)),
            )
            .collect();

        // Tag each dispatchable attempt with whether it runs alone in a fresh
        // isolated child, by the stored seat end of the attempt it replaces.
        let ready_to_dispatch = pass
            .ready_to_dispatch
            .into_iter()
            .map(|BegunForChild { attempt, input }| DispatchableAttempt {
                requires_fresh_isolated_process: attempt.needs_fresh_isolated_child(),
                attempt,
                input,
            })
            .collect();

        WorkerClaimTurn {
            ready_to_dispatch,
            confirmations: pass.confirmations,
            claimed_ahead: pass.claimed_ahead,
            begin_unanswered: pass.begin_unanswered,
            unbegun: pass.unbegun,
            ends_before_launch,
            moved_to_isolated_route: pass.moved_to_isolated_route,
            codec_refused_task_run_ids: pass.codec_refused_task_run_ids,
            unreadable_task_run_ids: pass.unreadable_task_run_ids,
            settled_without_dispatch: pass.settled_without_dispatch,
            worker_live: pass.worker_live,
            end: pass.end,
            left: pass.left,
        }
    }

    /// Settles the exit of a child that ended `exit.occupants` and
    /// `exit.wake_ups`, once for all of them: classifies the exit under
    /// solo-at-once probation and the certain-culprit blame rules over the
    /// occupants of both kinds ([`classify_child_exit_with_wake_ups`]: a
    /// shared child holds task attempts and wake-ups at once), records the
    /// one child process incident when 2 or more shared suspects of either
    /// kind died unexplained (`perennial_child_process_incidents`), notes each
    /// wake-up verdict in the wake-up probation tracker, and writes each
    /// end: an attempt's through the held end path, with the retry that its
    /// stored retry policy admits for its code (its seat end, stored on its
    /// superseded attempt row, decides the fresh-process rule of the retry
    /// on any worker: [`PreparedBegunAttempt::needs_fresh_isolated_child`]);
    /// a wake-up's by the release statement, or the keep of its entry for a
    /// fresh confirmation ([`WakeUpSettlement`]).
    ///
    /// Never fails: an incident record that could not be written is logged
    /// with its cause and reported ([`IncidentRecord::NotWritten`]); each
    /// end write reports how its sends ended.
    ///
    /// # Panics
    ///
    /// When a verdict names no occupant of `exit`: the classification gives
    /// one verdict per occupant.
    #[compiled_once]
    pub async fn settle_child_exit(&self, exit: &ChildExitInput<'_>) -> ChildExitSettlement {
        let attempts: Vec<ChildOccupantFacts> = exit
            .occupants
            .iter()
            .map(|occupant| occupant.facts.clone())
            .collect();
        let wake_ups: Vec<WakeUpOccupantFacts> = exit
            .wake_ups
            .iter()
            .map(|wake_up| wake_up.facts.clone())
            .collect();
        let classification = classify_child_exit_with_wake_ups(
            exit.execution_mode,
            exit.occupants_done,
            exit.trigger,
            &attempts,
            &wake_ups,
        );
        let incident = self.record_incident(classification.incident.as_ref()).await;
        let decisions = classification
            .attempts
            .iter()
            .map(|verdict| {
                (
                    verdict.task_run_id,
                    ExitDecision {
                        seat_end: verdict.seat_end,
                        error_code: verdict.built_in_code,
                    },
                )
            })
            .collect();
        let outcomes = self
            .settle_attempt_verdicts(exit, classification.attempts)
            .await;
        let wake_up_outcomes = self
            .settle_wake_up_verdicts(exit, &classification.wake_ups)
            .await;
        ChildExitSettlement {
            outcomes,
            decisions,
            wake_up_outcomes,
            incident,
        }
    }

    /// Writes the end of each occupant of an exit by its verdict, through
    /// the held end path; gives how each write ended.
    async fn settle_attempt_verdicts(
        &self,
        exit: &ChildExitInput<'_>,
        verdicts: Vec<ProbationVerdict>,
    ) -> Vec<(Uuid, HeldEndWrite)> {
        let occupants_by_id: HashMap<Uuid, &ExitedOccupant> = exit
            .occupants
            .iter()
            .map(|occupant| (occupant.facts.task_run_id, occupant))
            .collect();
        let mut handles = Vec::with_capacity(verdicts.len());
        for verdict in verdicts {
            let occupant = exited_occupant_in(&occupants_by_id, verdict.task_run_id);
            let item = self.child_exit_end_item(occupant, &verdict, exit.loss, exit.blocked_loop);
            let batcher = self.batcher.clone();
            let held_ends = self.held_ends.clone();
            let id = verdict.task_run_id;
            handles.push(tokio::spawn(async move {
                (id, write_held_end(&batcher, &held_ends, item).await)
            }));
        }
        let mut outcomes = Vec::with_capacity(handles.len());
        for handle in handles {
            match handle.await {
                Ok(pair) => outcomes.push(pair),
                Err(join) => {
                    panic!("the end write of an occupant of an exited child did not finish: {join}")
                }
            }
        }
        outcomes
    }

    /// Records the incident `draft` of a child exit, when the exit owes one.
    /// A failed record is logged with its cause.
    async fn record_incident(&self, draft: Option<&ChildProcessIncidentDraft>) -> IncidentRecord {
        let Some(draft) = draft else {
            return IncidentRecord::NotOwed;
        };
        match record_child_process_incident(&self.main_pool, self.log, self.worker_id, draft).await
        {
            Ok(_recorded) => IncidentRecord::Recorded,
            Err(error) => {
                tracing::error!(
                    worker_id = self.worker_id,
                    suspects = draft.suspect_count,
                    %error,
                    "the child process incident of {} suspects was not recorded ({error}); \
                     their ends are written",
                    draft.suspect_count
                );
                IncidentRecord::NotWritten
            }
        }
    }

    /// The end of `occupant` of an exited child by `verdict`: its seat end,
    /// the exit facts, its built-in code, and the retry that its stored
    /// retry policy admits for the code (on the queue's `ISOLATED` route
    /// when the probation routes it there), unless a stop request reached
    /// it. Its error message is `loss`.
    fn child_exit_end_item(
        &self,
        occupant: &ExitedOccupant,
        verdict: &ProbationVerdict,
        loss: &str,
        blocked_loop: Option<&BlockedLoopCause>,
    ) -> EndTaskRunItem {
        let attempt = &occupant.attempt;
        let fence = match attempt_fence_of(attempt) {
            Ok(fence) => fence,
            Err(refused) => panic!("a begun attempt of an exited child has no fence: {refused}"),
        };
        let code = verdict.built_in_code.as_str();
        let delay = match verdict.retry_eligible_by_state {
            true => compute_retry_delay(&occupant.task, Some(code)),
            false => None,
        };
        let retry = delay.map(|delay| EndTaskRunRetry {
            delay,
            retry_route_id: match verdict.routing.uses_isolated_route() {
                true => self.isolated_routes.get(&attempt.queue_id).copied(),
                false => None,
            },
            next_suspect_count: Some(i16::from(verdict.routing.next_suspect_count())),
        });
        let error_message =
            child_exit_error_message(verdict.seat_end, verdict.built_in_code, loss, blocked_loop);
        EndTaskRunItem::worker_failed(
            fence,
            attempt.retention_class_id,
            verdict.seat_end,
            Some(verdict.exit_facts),
            code,
            Some(error_message),
            None,
            retry,
        )
        .with_codec_root(Some(attempt.tree_root))
        .with_key(attempt.key)
    }

    /// Executes one wake-up claim -> version check -> begin pass on the
    /// wake-up routes whose execution mode is one of `modes` (the routes that
    /// one seat budget serves), strictly up to `free_seats` (zero prefetch).
    /// The claim skips `runs_held_by_worker`, the runs whose earlier wake-up
    /// this worker still holds ([`ClaimWakeUpsRequest::runs_held_by_worker`]).
    /// Each begun wake-up clears its locked-run delay and goes to `on_begun`
    /// as soon as its begin answers.
    pub async fn run_wake_up_claim_turn(
        &self,
        modes: &[ExecutionMode],
        free_seats: usize,
        runs_held_by_worker: Vec<Uuid>,
        stop: &CancellationToken,
        mut on_begun: impl FnMut(PreparedBegunWakeUp),
    ) -> Result<WorkerWakeUpClaimTurn, WorkerCoordinatorError> {
        let routes: Vec<WakeUpClaimRouteInput> = self
            .wake_up_routes
            .iter()
            .filter(|route| modes.contains(&route.execution_mode))
            .filter(|route| !self.withdrawn_versions.holds(route.workflow_version_id))
            .cloned()
            .collect();
        let Some(free_seats_nz) = NonZeroUsize::new(free_seats) else {
            return Ok(WorkerWakeUpClaimTurn {
                worker_live: true,
                ..Default::default()
            });
        };
        if routes.is_empty() {
            return Ok(WorkerWakeUpClaimTurn {
                worker_live: true,
                left: LeftInRoutes::NoneDue(NextDue::NoneWaits),
                ..Default::default()
            });
        }
        let req = ClaimWakeUpsRequest {
            registration: self.registration(),
            routes,
            limit: self.claim_limit.min_usize(free_seats_nz),
            runs_held_by_worker,
        };
        let crash_limit = self.wake_up_policy.map(|p| p.wake_up_crash_limit);
        let pass = run_wake_up_claim_and_begin_pass(
            &self.main_pool,
            self.log,
            &req,
            &self.registered_workflow_versions,
            crash_limit,
            stop,
            |wake_up| {
                self.locked_runs.began(wake_up.workflow_run_id);
                on_begun(wake_up);
            },
        )
        .await
        .inspect_err(|_| {
            self.note_wake_up_claim_reconcile_needed();
        })?;
        let failed = pass.left_claimed();
        if failed {
            self.note_wake_up_claim_reconcile_needed();
        }
        self.give_back_wake_ups_behind_a_lock(&pass.behind_a_lock)
            .await;
        self.settle_refused_wake_ups(&pass).await;
        log_released_unserved_versions(&pass.released_unserved_version_ids);

        Ok(WorkerWakeUpClaimTurn {
            confirmations: pass.confirmations,
            unbegun: pass.unbegun,
            reconciled_without_dispatch: pass.reconciled_without_dispatch,
            settled_without_dispatch: pass.settled_without_dispatch,
            worker_live: pass.worker_live,
            left: wake_up_turn_left(failed, pass.begun_count, pass.left),
            end: pass.end,
        })
    }

    /// Gives back the claimed wake-ups `claimed`, whose runs another session
    /// holds: each is due again after the delay of its run ([`LockedRuns`]).
    /// A claim whose give-back failed is kept, and the worker tries it again at
    /// its first claim step after the same delay
    /// ([`Self::give_back_kept_wake_up_claims`]).
    async fn give_back_wake_ups_behind_a_lock(&self, claimed: &[ClaimedWakeUp]) {
        for entry in claimed {
            let claim = WakeUpClaim {
                run: entry.workflow_run_id,
                claim_generation: entry.claim_generation,
            };
            let delay = self.locked_runs.delay_of(claim.run, StdInstant::now());
            let _end: GiveBackEnd = self.give_back_or_keep(claim, delay).await;
        }
        if !claimed.is_empty() {
            self.poke_owed_notices();
        }
    }

    /// Tries the give-back of each kept claim that is due when the call starts,
    /// one after the other, each at most once. The claim loop calls it at the
    /// start of each claim step. With no claim due it sends no statement.
    ///
    /// Each try waits at most 1 s for the lock of its entry (the lock bound of
    /// `perennial_give_back_unbegun_wake_up`) and takes no lock of the run. The
    /// call sends no more try once `stop` is cancelled, or after a try that
    /// failed. A try that waited in the server until its bound took that time
    /// from the claims of this step, and the session that holds one entry can
    /// hold the others too; another failure says that the database or the
    /// connection is in trouble. So one call ends at most one try at its lock
    /// bound. A claim that was not tried stays kept and due: the next claim step
    /// tries it, or the stop of the worker releases it.
    pub(crate) async fn give_back_kept_wake_up_claims(&self, stop: &CancellationToken) {
        let due_at = StdInstant::now();
        let mut one_answered = false;
        // Each try takes its claim out of the due ones: an answer forgets it, and
        // a failure keeps it until a time after `due_at`.
        while !stop.is_cancelled() {
            let Some(claim) = self.kept_claims.first_due(due_at) else {
                break;
            };
            let delay = self.locked_runs.delay_of(claim.run, StdInstant::now());
            match self.give_back_or_keep(claim, delay).await {
                GiveBackEnd::Answered => one_answered = true,
                GiveBackEnd::Kept => break,
            }
        }
        if one_answered {
            self.poke_owed_notices();
        }
    }

    /// Whether the worker keeps a claimed wake-up whose give-back failed: its
    /// entry can still be claimed by this worker. Changes nothing.
    pub(crate) fn keeps_a_wake_up_claim(&self) -> bool {
        !self.kept_claims.is_empty()
    }

    /// Gives `claim` back, whose wake-up did not begin: another session held its
    /// run, or the database refused a statement of it. The wake-up is due again
    /// after `delay`, the delay of its run ([`LockedRuns`]).
    ///
    /// When the give-back fails, the entry can stay claimed by this worker, and
    /// the claim lease does not end it while the worker gives beats. So the
    /// worker keeps the claim and tries again at its first claim step after that
    /// delay, counted from the failure. A reconcile
    /// ([`Self::reconcile_claimed_wake_ups`]) that runs for another cause
    /// releases the entry too; the next try then finds the claim lost, and the
    /// worker forgets it. Such a try notes a delay for a run that no longer needs
    /// one: a later give-back of that run can wait one step longer.
    async fn give_back_or_keep(&self, claim: WakeUpClaim, delay: Duration) -> GiveBackEnd {
        let WakeUpClaim {
            run,
            claim_generation,
        } = claim;
        let (pool, log, worker_id) = (&self.main_pool, self.log, self.worker_id);
        let given =
            give_back_unbegun_wake_up(pool, log, run, worker_id, claim_generation, delay).await;
        match given {
            Ok(answer) => {
                self.kept_claims.forget(claim);
                tracing::warn!(
                    workflow_run_id = %run,
                    wake_up_generation = claim_generation,
                    ?answer,
                    "the claimed wake-up of workflow run {run} did not run: another session held \
                     the run, or the database refused a statement; a claim that was given back is \
                     due again in {delay:?}"
                );
                GiveBackEnd::Answered
            }
            Err(error) => {
                self.kept_claims
                    .keep_until(claim, StdInstant::now() + delay);
                tracing::warn!(
                    workflow_run_id = %run,
                    wake_up_generation = claim_generation,
                    %error,
                    "the claimed wake-up of workflow run {run} did not run, and its claim was not \
                     given back ({error}); the worker tries the give-back again at its first claim \
                     step after {delay:?}"
                );
                GiveBackEnd::Kept
            }
        }
    }

    /// Releases the begun wake-up `wake_up` that no child took: back to
    /// waiting, due at once on its route, with no wake-up record
    /// ([`release_unreached_wake_up`]), held and sent by the resend rule of
    /// the end path.
    ///
    /// Errors: the errors of the held wake-up end write; the entry stays
    /// claimed by this worker for the reaper.
    pub async fn release_unhosted_wake_up(
        &self,
        wake_up: &PreparedBegunWakeUp,
    ) -> Result<WakeUpReleaseOutcome, WorkerCoordinatorError> {
        let (pool, log, worker_id) = (&self.main_pool, self.log, self.worker_id);
        let (run, class, generation) = (
            wake_up.workflow_run_id,
            wake_up.retention_class_id,
            wake_up.claim_generation,
        );
        self.held_wake_up_end(run, move || {
            release_unreached_wake_up(pool, log, run, class, worker_id, generation)
        })
        .await
    }

    /// Reconciles the wake-up entries that this worker claimed under its
    /// registration: each entry
    /// of a run that `held_runs` does not name (no seat, no wait for a seat
    /// and no keep for a fresh confirmation of this worker holds it) is
    /// released, due again at once; the entries of the held runs stay
    /// untouched, and so do the entries of the wake-ups that a killed child
    /// may still run ([`Self::note_wake_up_may_still_run`]). Runs after a
    /// listener reconnect and at the start of a claim pass after an error
    /// following a committed wake-up claim, begin or end write, and at the stop
    /// of the worker. It also releases a claim whose give-back failed
    /// ([`Self::keeps_a_wake_up_claim`]). After the last release, the steps in
    /// the records of the released wake-ups go to the metric
    /// ([`Self::count_recorded_steps`]).
    ///
    /// Errors: the read or a release failed ([`WorkerCoordinatorError`]);
    /// the entries not yet released stay claimed by this worker.
    pub async fn reconcile_claimed_wake_ups(
        &self,
        held_runs: &HashSet<Uuid>,
    ) -> Result<ReconciledWorkerWakeUps, WorkerCoordinatorError> {
        self.release_unheld_wake_ups(held_runs, LostWorkCause::NotHeldByWorker)
            .await
    }

    /// [`Self::reconcile_claimed_wake_ups`] of a worker that serves. It also leaves the
    /// claims whose give-back failed: another session can hold their runs, a release
    /// waits for that session until its deadline, and the claim loop waits with it. Each
    /// of them has tries of its own, which wait 1 s at most
    /// ([`Self::give_back_kept_wake_up_claims`]).
    ///
    /// Errors: as [`Self::reconcile_claimed_wake_ups`]. The worker notes when the next one
    /// runs ([`Self::note_failed_reconcile`]).
    pub(crate) async fn reconcile_claimed_wake_ups_while_serving(
        &self,
        mut held_runs: HashSet<Uuid>,
    ) -> Result<ReconciledWorkerWakeUps, WorkerCoordinatorError> {
        held_runs.extend(self.kept_claims.runs());
        self.reconcile_claimed_wake_ups(&held_runs)
            .await
            .inspect_err(|error| self.note_failed_reconcile(error))
    }

    /// [`Self::reconcile_claimed_wake_ups`], where a begun wake-up ends for
    /// `cause`. When the time ended before each claim had its turn, and others were
    /// released, the next claim pass goes on with the rest.
    pub async fn release_unheld_wake_ups(
        &self,
        held_runs: &HashSet<Uuid>,
        cause: LostWorkCause,
    ) -> Result<ReconciledWorkerWakeUps, WorkerCoordinatorError> {
        let kept = self.wake_up_reconcile.kept_runs(held_runs);
        let (pool, log) = (&self.main_pool, self.log);
        let ReleasedUnheldWakeUps { reconciled, end } =
            release_unheld_wake_ups(pool, log, self.registration(), &kept, cause)
                .await
                .map_err(WorkerCoordinatorError::from)?;
        // Also after a release that failed: the others are committed.
        self.count_recorded_steps(&reconciled.released).await;
        // Each such reconcile releases at least one claim, so a next one comes to an end.
        if reconciled.not_tried > 0 && reconciled.released_unhosted > 0 {
            self.note_wake_up_claim_reconcile_needed();
        }
        match end {
            ReleasesEnd::WithoutAFailure => Ok(reconciled),
            ReleasesEnd::StoppedBy(error) => Err(WorkerCoordinatorError::from(error)),
        }
    }

    /// Writes the stop of this worker about itself ([`write_own_stop`]): the
    /// last write of a clean stop, after its beats ended. Writes
    /// `stopped_at` only when the worker holds no claimed or begun entry.
    pub async fn write_own_stop(&self) -> OwnStopWrite {
        write_own_stop(&self.main_pool, self.log, self.registration()).await
    }

    /// The registration of this worker. Pure.
    const fn registration(&self) -> WorkerRegistration {
        WorkerRegistration {
            worker_id: self.worker_id,
            booted_at: self.booted_at,
        }
    }

    /// The id of this worker in `perennial_workers`.
    pub fn worker_id(&self) -> i32 {
        self.worker_id
    }

    /// The task names that this worker released since its start because it holds no body for them.
    pub fn tasks_without_body(&self) -> MissingBodySnapshot {
        self.learned_skips
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .tasks_without_body_snapshot()
    }

    /// Writes one snapshot of this worker to `perennial_worker_states`.
    ///
    /// Errors: [`WorkerStateError`] when the snapshot fails validation or
    /// the statement fails. Nothing is written then.
    pub async fn write_worker_state(
        &self,
        snapshot: &WorkerStateSnapshot,
    ) -> Result<chrono::DateTime<chrono::Utc>, WorkerStateError> {
        write_worker_state_snapshot(&self.main_pool, self.log, snapshot).await
    }

    /// Executes one full recovery & maintenance turn using this worker's
    /// [`ReaperPassMemory`] and [`TaskEndDeadWorkerReleaser`]. Each step of
    /// the turn runs on its own; the report names the steps that failed.
    /// The turn runs no further step once `stop` is cancelled. The pump of
    /// the worker sends the notices that the steps owe after the turn.
    pub async fn run_recovery_turn(
        &self,
        now: StdInstant,
        stop: &CancellationToken,
    ) -> ReaperPassReport {
        let mut memory_snapshot = self.pass_memory_snapshot();

        let report = run_reaper_pass(
            ReaperPassContext {
                main_pool: &self.main_pool,
                session_pool: &self.session_pool,
                log: self.log,
                self_worker_id: Some(self.worker_id),
                release_hook: &self.releaser,
                relay_inputs: ReaperRelayInputs {
                    codec: self.codec.as_deref(),
                },
                stop,
            },
            &mut memory_snapshot,
            now,
            &self.reaper_options,
        )
        .await;
        self.poke_owed_notices();
        self.held_ends.telemetry().reaper_pass(&report);
        self.keep_pass_memory(memory_snapshot);

        report
    }

    /// Executes one purge turn
    /// ([`run_purge_turn`](crate::worker::recovery::run_purge_turn)) on the
    /// session pool, with the memory of the purge loop. Starts nothing once
    /// `stop` is cancelled.
    pub(crate) async fn run_purge_turn(
        &self,
        memory: &mut crate::worker::recovery::PurgeTurnMemory,
        stop: &CancellationToken,
    ) -> ReaperPassReport {
        let report = crate::worker::recovery::run_purge_turn(
            &self.session_pool,
            self.log,
            memory,
            &self.reaper_options.purge,
            stop,
        )
        .await;
        self.poke_owed_notices();
        self.held_ends.telemetry().reaper_pass(&report);
        report
    }

    /// The wait of the purge loop between two turns.
    pub fn purge_every(&self) -> Duration {
        self.reaper_options.purge_every
    }

    /// When the settle span of a dead peer ends next after `now`, as this worker
    /// counts it. Never waits.
    pub(crate) fn next_settlement_after(&self, now: StdInstant) -> NextSettlement {
        self.pass_memory
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .dead_worker_clock
            .next_settlement_after(now)
    }

    fn pass_memory_snapshot(&self) -> ReaperPassMemory {
        self.pass_memory
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn keep_pass_memory(&self, memory: ReaperPassMemory) {
        *self
            .pass_memory
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = memory;
    }

    /// One bounded pass of `walk` over the held commands of the Perennial
    /// database (at most [`RELAY_BATCH`] tries): the pass that a relay notice, a
    /// reconnect of the listener or the safety pass of the relay loop runs.
    /// The pass reads `stop` before each command and ends when it is cancelled.
    /// The notices that the applied commands owe (the doorbells of their sends
    /// and starts) are sent after their commits by the pump of the worker.
    /// Each command that stays queued is logged.
    ///
    /// Errors: [`RelayError`] when the pass failed before a command row was
    /// locked; each command answered before it is committed.
    pub(crate) async fn relay_held_commands(
        &self,
        stop: &CancellationToken,
        walk: &mut RelayWalk,
    ) -> Result<RelayPassReport, RelayError> {
        let inputs = RelayInputs {
            log: self.log,
            notice_pump: Some(&self.notice_pump),
            codec: self.codec.as_deref(),
        };
        let limits = PassLimits {
            stop,
            most_tries: RELAY_BATCH,
        };
        let report = relay_held_commands(&self.main_pool, inputs, limits, walk).await?;
        log_relay_failures(RelaySource::PerennialDatabase, &report);
        self.held_ends.telemetry().relay_pass(
            perennial_core_telemetry::telemetry::labels::RelaySource::PerennialDatabase,
            &report,
        );
        Ok(report)
    }

    /// Runs one round of the passes that wake the runs `waiting`
    /// ([`WaitingRunPasses::run_round`]), with the batches of the recovery
    /// turn.
    pub(crate) async fn wake_waiting_runs(&self, waiting: WaitingRuns) -> RoundEnd {
        let passes = WaitingRunPasses {
            pool: &self.main_pool,
            log: self.log,
            notice_pump: &self.notice_pump,
            telemetry: self.held_ends.telemetry(),
            arrival_batch: self.reaper_options.arrival_batch,
            workflow_arrival_batch: self.reaper_options.workflow_arrival_batch,
        };
        passes.run_round(waiting).await
    }

    /// Relays the outbox of each separate app database until `stop` is
    /// cancelled, each database on its own, woken as its relay wake says: at
    /// each notice and every [`RELAY_LISTEN_SAFETY_PASS_EVERY`] with no
    /// notice for a listening relay, at each interval for a polling one. Each
    /// relay starts with one pass. Failures of a pass are logged and leave
    /// their rows in the outbox.
    ///
    /// Errors: [`AppOutboxListenStopped`] when the listener of a relay stopped
    /// while the relays ran; every relay ended then.
    pub async fn run_app_outbox_relays(
        &self,
        stop: &CancellationToken,
    ) -> Result<(), AppOutboxListenStopped> {
        let inputs = RelayLoopInputs {
            perennial_pool: Arc::clone(&self.main_pool),
            log: self.log,
            notice_pump: Arc::clone(&self.notice_pump),
            codec: self.codec.clone(),
            safety_pass_every: RELAY_LISTEN_SAFETY_PASS_EVERY,
            telemetry: self.held_ends.telemetry().clone(),
        };
        self.app_outboxes
            .run_until_stopped(inputs, stop.clone())
            .await
    }

    /// The app databases whose relay should listen and has no LISTEN now, in
    /// name order: such a relay polls.
    pub fn app_databases_without_listen(&self) -> Vec<AppDatabaseWithoutListen> {
        let clock = SnapshotClock::now();
        self.app_outboxes
            .without_listen()
            .into_iter()
            .map(|relay| AppDatabaseWithoutListen {
                name: relay.database.as_str().to_owned(),
                since: clock.wall_time_of(relay.since),
            })
            .collect()
    }

    /// The relays of the app's separate app databases, for the tests that
    /// read the report of each pass.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn app_outbox_relays(&self) -> &AppOutboxRelays {
        &self.app_outboxes
    }

    /// Writes the end of the begun `attempt` that a stop request reached
    /// before its launch: seat end 20, with no child.
    ///
    /// Errors: the fence of the attempt does not build
    /// ([`WorkerCoordinatorError::InvalidFence`]).
    async fn write_stopped_before_launch(
        &self,
        attempt: &PreparedBegunAttempt,
    ) -> Result<HeldEndWrite, WorkerCoordinatorError> {
        let item = end_before_launch_item(attempt, NoLaunchCause::StopRequested)?;
        Ok(self.write_end_of(attempt, item).await)
    }

    /// Writes the end of the begun attempt of `owed`, which no child runs
    /// ([`end_before_launch_item`]), held and sent by the one resend rule of
    /// the end path.
    ///
    /// Errors: [`WorkerCoordinatorError::InvalidFence`] for an attempt with
    /// no fence; the end path errors of [`Self::submit_checked`]: refused
    /// for good, held past the self-stop, the batcher closed, or the held
    /// end store at its bound.
    pub async fn settle_before_launch(
        &self,
        owed: &EndBeforeLaunch,
    ) -> Result<EndTaskRunItemOutcome, WorkerCoordinatorError> {
        let item = end_before_launch_item(&owed.attempt, owed.cause)?;
        self.submit_checked(&owed.attempt, item).await
    }

    /// Holds and sends `item`, the end of `attempt`, which no child runs, by
    /// the one resend rule of the end path. The claim of the attempt is
    /// settled when a send got its answer, except the answer that the leaf of
    /// the run is missing: it wrote nothing, and the entry stays begun.
    async fn write_end_of(
        &self,
        attempt: &PreparedBegunAttempt,
        item: EndTaskRunItem,
    ) -> HeldEndWrite {
        let written = write_held_end(&self.batcher, &self.held_ends, item).await;
        match &written {
            HeldEndWrite::Written(answer) | HeldEndWrite::ReplacementWritten(answer) => {
                match answer {
                    EndTaskRunItemOutcome::Applied { .. }
                    | EndTaskRunItemOutcome::AlreadyApplied { .. }
                    | EndTaskRunItemOutcome::LostClaim { .. }
                    | EndTaskRunItemOutcome::SourceStateConflict { .. }
                    | EndTaskRunItemOutcome::TaskAbsent => attempt.hold.settled(),
                    EndTaskRunItemOutcome::LeafNotMade { .. }
                    | EndTaskRunItemOutcome::LeafGone { .. } => {}
                }
            }
            HeldEndWrite::Refused { .. }
            | HeldEndWrite::ReachedSelfStop { .. }
            | HeldEndWrite::BatcherClosed { .. }
            | HeldEndWrite::StoreAtBound { .. } => {}
        }
        written
    }

    /// Gracefully stops the end path: waits until no attempt end is in
    /// flight ([`HeldEnds::ends_in_flight`]: held, or handed over to its
    /// writer) or until `T_self` ([`HeldEnds::self_stop_after`]) passed,
    /// polling every [`ENDS_IN_FLIGHT_POLL`]; then drains and closes the
    /// unified end batcher, then closes the relay pools of the separate app
    /// databases: a later checkout on them fails with `PoolClosed`. Each held
    /// end is resent at most until `T_self` after its hold, so the wait ends
    /// with every end written, refused, or past its self-stop bound.
    pub async fn shutdown(&self) -> CoordinatorStopped {
        let ends = self.wait_for_ends_in_flight().await;
        let batcher = self.batcher.close(FINALIZE_BATCH_CLOSE_TIMEOUT).await;
        self.app_outboxes.close();
        CoordinatorStopped { ends, batcher }
    }

    /// Waits until no end is in flight, at most `T_self`.
    async fn wait_for_ends_in_flight(&self) -> EndsAtStop {
        let deadline = TokioInstant::now() + self.held_ends.self_stop_after();
        loop {
            let in_flight = self.held_ends.ends_in_flight();
            if in_flight == 0 {
                return EndsAtStop::AllSettled;
            }
            if TokioInstant::now() >= deadline {
                return EndsAtStop::StillInFlight { count: in_flight };
            }
            tokio::time::sleep(ENDS_IN_FLIGHT_POLL).await;
        }
    }

    /// Writes `item`, the end of `attempt` ([`Self::write_end_of`]); every
    /// outcome but a written one is an error with the task run and its cause.
    async fn submit_checked(
        &self,
        attempt: &PreparedBegunAttempt,
        item: EndTaskRunItem,
    ) -> Result<EndTaskRunItemOutcome, WorkerCoordinatorError> {
        let task_run_id = attempt.task_run_id;
        match self.write_end_of(attempt, item).await {
            HeldEndWrite::Written(outcome) | HeldEndWrite::ReplacementWritten(outcome) => {
                Ok(outcome)
            }
            HeldEndWrite::Refused { error, sends, left } => {
                Err(WorkerCoordinatorError::EndWriteFailed {
                    task_run_id,
                    error,
                    sends,
                    left,
                })
            }
            HeldEndWrite::ReachedSelfStop { stop, sends, left } => {
                Err(WorkerCoordinatorError::EndHeldPastSelfStop {
                    task_run_id,
                    stop,
                    sends,
                    left,
                })
            }
            HeldEndWrite::BatcherClosed { sends, left } => {
                Err(WorkerCoordinatorError::EndBatcherClosed {
                    task_run_id,
                    sends,
                    left,
                })
            }
            HeldEndWrite::StoreAtBound { stop, sends, left } => {
                Err(WorkerCoordinatorError::HeldEndsAtBound {
                    task_run_id,
                    stop,
                    sends,
                    left,
                })
            }
        }
    }
}

/// How often the graceful stop reads the ends in flight.
pub const ENDS_IN_FLIGHT_POLL: Duration = Duration::from_millis(20);

/// The attempt ends at the graceful stop of the end path, before the
/// batcher closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndsAtStop {
    /// No end was in flight: every end was written, refused, or past its
    /// self-stop bound (which asked the liveness self-stop).
    AllSettled,
    /// `T_self` passed with `count` ends still in flight; the closed batcher
    /// ends their sends, and their rows wait for recovery.
    StillInFlight { count: usize },
}

/// What the graceful stop of the end path did.
#[derive(Debug)]
pub struct CoordinatorStopped {
    pub ends: EndsAtStop,
    pub batcher: CloseReport,
}

/// The end of `attempt`, which no child runs for `cause`, with no retry: an
/// input that cannot reach a child ends it as `STORED_INPUT_UNREADABLE` (seat
/// end 23), a stop request as stopped at it (seat end 20).
///
/// Errors: [`WorkerCoordinatorError::InvalidFence`].
fn end_before_launch_item(
    attempt: &PreparedBegunAttempt,
    cause: NoLaunchCause,
) -> Result<EndTaskRunItem, WorkerCoordinatorError> {
    let unreadable = BuiltInCode::StoredInputUnreadable.as_str();
    let (seat_end, code, message) = match cause {
        NoLaunchCause::InputErased => (
            SeatEndCode::StoredInputUnreadable,
            unreadable,
            Some("stored task input was erased before execution".to_owned()),
        ),
        NoLaunchCause::InputNotText => (
            SeatEndCode::StoredInputUnreadable,
            unreadable,
            Some("stored task input is not UTF-8 text".to_owned()),
        ),
        NoLaunchCause::StopRequested => (
            SeatEndCode::StoppedAtStopRequest,
            STOPPED_AT_STOP_REQUEST_CODE,
            None,
        ),
    };
    Ok(EndTaskRunItem::worker_failed(
        attempt_fence_of(attempt)?,
        attempt.retention_class_id,
        seat_end,
        None,
        code,
        message,
        None,
        None,
    )
    .with_key(attempt.key))
}

fn attempt_fence_of(
    attempt: &PreparedBegunAttempt,
) -> Result<AttemptFence, WorkerCoordinatorError> {
    AttemptFence::new(
        attempt.task_run_id,
        attempt.claim_generation,
        attempt.worker_id,
        attempt.attempt,
    )
    .map_err(|err| WorkerCoordinatorError::InvalidFence {
        task_run_id: attempt.task_run_id,
        detail: err.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::probation::{AttemptStuck, BlockedLoopCulprit};
    use perennial_core_model::catalog::{ChildProcessExitKind, RunEndKind};
    use perennial_core_model::core::task::retry::read_stored_options;
    use perennial_core_model::core::value_codec::CodecRoot;
    use perennial_core_store::broker::enqueue_task::{
        send_task, NoticeDrain, SendItemOutcome, SendMode,
    };
    use perennial_core_store::broker::output_chunks::{
        append_output_chunk, read_output_chunks, AppendOutputChunkRequest, OutputChunkData,
        ReadOutputChunksRequest, ReadOutputOutcome,
    };
    use perennial_core_store::broker::pools::session_core_pool_for_test_url;
    use perennial_core_store::broker::published_values::{
        publish_task_value, read_published_value, PublishTaskValueRequest, PublishedValueData,
        ReadPublishedValueOutcome,
    };
    use perennial_core_store::history::enqueue::{
        prepare_task_send, PrepareSendConfig, TaskSendItem,
    };
    use perennial_core_store::test_support::sql;
    use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

    /// A wake-up whose begin or end write failed while the worker still
    /// held it is reconciled only after the worker forgets the run: the
    /// reconcile sees the run unheld.
    #[test]
    fn a_failed_held_wake_up_write_reconciles_after_the_run_is_forgotten() {
        let reconcile = WakeUpReconcile::default();
        let run = Uuid::from_u128(11);
        reconcile.note_held_error(run);
        assert!(
            !reconcile.take_needed(),
            "no reconcile while the run is held"
        );
        reconcile.run_forgotten(run);
        assert!(
            reconcile.take_needed(),
            "one reconcile after the run is forgotten"
        );
        assert!(!reconcile.take_needed(), "the reconcile runs once");
    }

    /// A reconcile keeps the entry of a wake-up that a killed child may still
    /// run, also when the worker holds its run no more.
    #[test]
    fn a_reconcile_keeps_a_wake_up_that_a_killed_child_may_still_run() {
        let reconcile = WakeUpReconcile::default();
        let (held, may_still_run) = (Uuid::from_u128(11), Uuid::from_u128(12));
        reconcile.note_may_still_run(may_still_run);
        assert_eq!(
            reconcile.kept_runs(&HashSet::from([held])),
            HashSet::from([held, may_still_run])
        );
    }

    /// The settle of a child exit writes one end per verdict, and a verdict
    /// that names no occupant of the exit fails loud with the task run it
    /// names: it is never skipped.
    #[test]
    #[should_panic(
        expected = "the verdict of an exited child names task run 00000000-0000-0000-0000-000000000007, which no occupant of the exit is"
    )]
    fn a_verdict_that_names_no_occupant_of_the_exit_fails_loud() {
        let _occupant = exited_occupant(&[], Uuid::from_u128(7));
    }

    #[tokio::test]
    async fn worker_coordinator_end_to_end_claim_output_publish_probation_and_settle() {
        let fx = TaskSendFixture::new().await;
        for (i, code) in BuiltInCode::ALL.iter().enumerate() {
            sql::query(
                "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
                 VALUES ($1, $2) ON CONFLICT (code) DO NOTHING",
            )
            .bind(7000 + i as i32)
            .bind(code.as_str())
            .execute(&fx.pool)
            .await
            .unwrap();
        }
        sql::query(
            "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
             VALUES (7999, 'TASK_CANCELLED') ON CONFLICT (code) DO NOTHING",
        )
        .execute(&fx.pool)
        .await
        .unwrap();

        let queue_id = fx.ids.queues["default"];
        let plain_task_id = fx.ids.task_names["plain_task"];
        let isolated_route_id = fx.ids.attempt_routes[&(queue_id, ExecutionMode::Isolated)];
        let shared_route_id = fx.ids.attempt_routes[&(queue_id, ExecutionMode::SharedAsync)];

        // Register a published value name for plain_task.
        let value_name_id: i32 = sql::query_scalar(
            "INSERT INTO perennial.perennial_value_names (value_name_id, owner_kind, task_name_id, name) \
             VALUES (7701, 1, $1, 'status') RETURNING value_name_id",
        )
        .bind(plain_task_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();

        let main_pool = Arc::new(session_core_pool_for_test_url(fx.pool.url(), 6));
        let session_pool = Arc::new(session_core_pool_for_test_url(fx.pool.url(), 2));

        let mut isolated_routes = HashMap::new();
        isolated_routes.insert(queue_id, isolated_route_id);

        let coord = WorkerCoordinator::new(
            Arc::clone(&main_pool),
            session_pool,
            StatementLog::Off,
            None,
            perennial_core_store::broker::pools::open_pools_for_test_url(fx.pool.url()),
            AppOutboxRelays::none(),
            WorkerCoordinatorConfig {
                registration: perennial_core_store::test_support::registries::registration_of(
                    &fx.core,
                    fx.ids.worker_id,
                )
                .await,
                routes: vec![
                    ClaimRouteInput {
                        route_id: isolated_route_id,
                        queue_id,
                        queue_priority: 50,
                        execution_mode: ExecutionMode::Isolated,
                    },
                    ClaimRouteInput {
                        route_id: shared_route_id,
                        queue_id,
                        queue_priority: 50,
                        execution_mode: ExecutionMode::SharedAsync,
                    },
                ],
                isolated_routes,
                registered_bodies: RegisteredTaskBodies::from_ids([(
                    plain_task_id,
                    ExecutionMode::Isolated,
                )]),
                wake_up_routes: Vec::new(),
                registered_workflow_versions: RegisteredWorkflowVersions::default(),
                segment_limits: HashMap::new(),
                wake_up_policy: None,
                claim_limit: ClaimLimit::from_constant(16),
                claim_lease: Duration::from_secs(60),
                max_claim_renew_age: Duration::from_secs(180),
                end_batch_flushers: NonZeroUsize::new(2).unwrap(),
                end_batch_queue_capacity: 128,
                end_batch_options: EndBatchOptions::default(),
                held_ends: crate::worker::held_ends::test_held_ends(),
                owner_death_span: Duration::from_secs(30),
                reaper_options: ReaperPassOptions::default(),
                live_wake_ups: LiveWakeUps::default(),
            },
        );

        // Send 3 tasks: task 0 completes after output chunk + publish; tasks 1 & 2 hit shared child death.
        let cfg = PrepareSendConfig::default();
        let mut ids = Vec::new();
        for i in 0..3 {
            let mut item = TaskSendItem::new(
                "plain_task",
                fx.period_14d_class,
                format!("{{\"i\":{i}}}").into_bytes(),
            );
            item.max_attempts = 3;
            let prepared = prepare_task_send(&item, &cfg).unwrap();
            let id = match send_task(
                &fx.core,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &prepared,
                SendMode::Fresh,
            )
            .await
            .unwrap()
            .item
            {
                SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
                other => panic!("expected Sent, got {other:?}"),
            };
            ids.push(id);
        }

        let stop = CancellationToken::new();
        let turn = coord
            .run_claim_turn(
                &stop,
                NonZeroUsize::new(16).unwrap(),
                BeginRoom::unbounded(),
            )
            .await
            .unwrap();
        assert!(turn.worker_live);
        assert_eq!(turn.ready_to_dispatch.len(), 3);

        let by_id: HashMap<Uuid, PreparedBegunAttempt> = turn
            .ready_to_dispatch
            .iter()
            .map(|d| (d.attempt.task_run_id, d.attempt.clone()))
            .collect();

        // Task 0: append live output chunk, publish value, then complete via unified batcher!
        let a0 = &by_id[&ids[0]];
        let fence0 = attempt_fence_of(a0).unwrap();
        let _ = append_output_chunk(
            &fx.core,
            StatementLog::Off,
            &AppendOutputChunkRequest {
                fence: fence0,
                retention_class_id: fx.period_14d_class,
                data: b"step-1-log".to_vec(),
                codec_root: CodecRoot::task_run(fence0.task_run_id),
                limit: perennial_core_model::core::task::OutputLimit::Unlimited,
            },
            None,
        )
        .await
        .unwrap();
        let _ = publish_task_value(
            &fx.core,
            StatementLog::Off,
            perennial_core_store::broker::enqueue_task::NoticeDrain::LeaveInOutbox,
            &PublishTaskValueRequest {
                fence: fence0,
                retention_class_id: fx.period_14d_class,
                value_name_id,
                value: b"\"halfway\"".to_vec(),
                codec_root: CodecRoot::task_run(fence0.task_run_id),
                stored_value_limit: None,
            },
            None,
        )
        .await
        .unwrap();

        let completed = EndTaskRunItem::worker_completed(
            fence0,
            a0.retention_class_id,
            Some(b"\"final\"".to_vec()),
        )
        .with_codec_root(a0.rerun_root_task_run_id.map(CodecRoot::task_run));
        let ok0 = write_held_end(coord.batcher(), &coord.held_ends, completed).await;
        assert!(matches!(
            ok0,
            HeldEndWrite::Written(EndTaskRunItemOutcome::Applied {
                next_attempt: None,
                ..
            })
        ));

        // Verify live output chunk and published value remain readable after end.
        let out_read = read_output_chunks(
            &fx.core,
            StatementLog::Off,
            &ReadOutputChunksRequest {
                task_run_id: ids[0],
                retention_class_id: fx.period_14d_class,
                attempt: 1,
                after_seq: 0,
                max_chunks: 10,
                max_bytes: 1024,
                codec_root: None,
            },
            None,
        )
        .await
        .unwrap();
        match out_read {
            ReadOutputOutcome::Chunks {
                chunks,
                attempt_ended,
                ..
            } => {
                assert!(attempt_ended);
                assert_eq!(chunks.len(), 1);
                assert_eq!(
                    chunks[0].data,
                    OutputChunkData::Decoded(b"step-1-log".to_vec())
                );
            }
            other => panic!("unexpected {other:?}"),
        }

        let pub_read = read_published_value(
            &fx.core,
            StatementLog::Off,
            ids[0],
            fx.period_14d_class,
            value_name_id,
            None,
            None,
        )
        .await
        .unwrap();
        match pub_read {
            ReadPublishedValueOutcome::Found(row) => {
                assert_eq!(row.publish_count, 1);
                assert_eq!(
                    row.value,
                    PublishedValueData::Decoded(b"\"halfway\"".to_vec())
                );
            }
            other => panic!("unexpected {other:?}"),
        }

        // Tasks 1 & 2: unexplained shared child process SIGSEGV -> incident row + both retry solo on ISOLATED!
        let sigsegv = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(11)).unwrap();
        let occs = [
            ChildOccupantFacts {
                task_run_id: ids[1],
                task_name_id: plain_task_id,
                task_name: "plain_task".to_owned(),
                attempt: 1,
                max_attempts: 3,
                current_suspect_count: 0,
                stuck: AttemptStuck::NotStuck,
                is_stop_requested: false,
                own_timeout_passed: false,
            },
            ChildOccupantFacts {
                task_run_id: ids[2],
                task_name_id: plain_task_id,
                task_name: "plain_task".to_owned(),
                attempt: 1,
                max_attempts: 3,
                current_suspect_count: 0,
                stuck: AttemptStuck::NotStuck,
                is_stop_requested: false,
                own_timeout_passed: false,
            },
        ];
        // Each suspect's stored retry policy names the code of a suspect.
        let options = read_stored_options(Some(
            r#"{"retry_policy":{"max_retries":2,"intervals_micros":[1000000,2000000],"backoff_strategy":"fixed","jitter_percent":0,"retry_for":["ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS"]}}"#,
        ));
        let exited: Vec<ExitedOccupant> = occs
            .iter()
            .map(|facts| {
                let attempt = by_id[&facts.task_run_id].clone();
                let task = ClaimedTask {
                    task_id: attempt.task_run_id,
                    tree_root: attempt.tree_root,
                    key: perennial_core_store::broker::terminalization::RunKey::NotRead,
                    operation_chain_root: attempt.task_run_id,
                    lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
                    task_name: attempt.task_name.clone(),
                    queue_name: "default".to_owned(),
                    claimed_at: attempt.claimed_at,
                    claim_generation: attempt.claim_generation,
                    begun_at: attempt.begun_at,
                    retention_class_id: attempt.retention_class_id,
                    origin: attempt.origin,
                    execution: perennial_core_model::core::task::ExecutionMode::SharedAsync,
                    workflow: crate::worker::executor::protocol::RunWorkflow::NotInWorkflow,
                    retry: crate::worker::executor::slots::RetryFacts {
                        retry_count: 0,
                        max_retries: 2,
                    },
                    options: options.clone(),
                    trace: perennial_core_model::events::RunTrace::NoCarrier,
                    trace_id: perennial_core_model::core::trace_carrier::StoredTraceId::NoTraceId,
                };
                ExitedOccupant {
                    facts: facts.clone(),
                    attempt,
                    task,
                }
            })
            .collect();

        let exit_settle = coord
            .settle_child_exit(&ChildExitInput {
                execution_mode: ExecutionMode::SharedAsync,
                occupants_done: 5,
                trigger: ChildExitTrigger::UnexpectedDeath {
                    exit_facts: sigsegv,
                },
                occupants: &exited,
                wake_ups: &[],
                loss: "Worker child lost: child died: killed by signal 11",
                blocked_loop: None,
            })
            .await;
        assert!(matches!(exit_settle.incident, IncidentRecord::Recorded));
        assert_eq!(exit_settle.outcomes.len(), 2);
        // The coordinator returns the end that it decided for each occupant,
        // for the span of the attempt.
        for (id, _) in &exit_settle.outcomes {
            let decided = exit_settle
                .decisions
                .iter()
                .find(|(decided_id, _)| decided_id == id)
                .map(|(_, decision)| decision);
            assert_eq!(
                decided.map(|decision| decision.seat_end),
                Some(perennial_core_model::catalog::SeatEndCode::LostWithSharedChildProcess),
                "{id}"
            );
        }
        for (_, out) in &exit_settle.outcomes {
            assert!(matches!(
                out,
                HeldEndWrite::Written(EndTaskRunItemOutcome::Applied {
                    next_attempt: Some(2),
                    ..
                })
            ));
        }

        // Verify both suspects moved onto ISOLATED route with suspect_count = 1!
        for id in [ids[1], ids[2]] {
            let (route_id, suspect_count, attempt): (i32, i16, i16) = sql::query_as(
                "SELECT route_id, suspect_count, attempt \
                 FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            )
            .bind(id)
            .fetch_one(&fx.pool)
            .await
            .unwrap();
            assert_eq!(
                (route_id, suspect_count, attempt),
                (isolated_route_id, 1, 2)
            );
        }

        let end0_outcome: i16 = sql::query_scalar(
            "SELECT outcome FROM perennial.perennial_task_run_ends \
             WHERE task_run_id = $1 AND retention_class_id = $2",
        )
        .bind(ids[0])
        .bind(fx.period_14d_class)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(end0_outcome, RunEndKind::Completed.to_db_code());

        assert_eq!(coord.shutdown().await.batcher, CloseReport::FlushersDrained);
    }

    #[tokio::test]
    async fn worker_coordinator_wake_up_claim_probation_and_reconnect() {
        use crate::worker::cancel_router::{CancelBell, WakeUpFenceKey};
        use perennial_core_model::core::declarations::{
            ClusterSettingsDeclaration, QueueDeclaration, RetentionClassDeclaration,
            RetentionFamily, RetentionKind, WorkflowDeclaration, WorkflowForm, WorkflowVersionBody,
            WorkflowVersionDeclaration, TEST_DURABLE_SEGMENT_STEPS,
        };
        use perennial_core_store::broker::partition_maintenance::ensure_partition_coverage;
        use perennial_core_store::broker::registries::{
            register_worker, RegistrationRequest, WorkerIdentity, TEST_CLAIM_LEASE,
            TEST_DEATH_SPAN, TEST_SETTLE_SPAN,
        };
        use perennial_core_store::history::commands::CoverageOptions;
        use perennial_core_store::test_support::TestDatabase;
        use perennial_core_store::workflow_engine::start::{
            prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
        };
        use perennial_core_store::workflow_engine::start_statement::{start_workflow, StartMode};

        let db = perennial_core_store::test_support::installed_database().await;
        let mut reg_client = perennial_core_store::test_support::connect(db.url()).await;
        let rc = RetentionClassDeclaration {
            family: RetentionFamily::Workflow,
            kind: RetentionKind::Period { days: 14 },
        };
        let ids = register_worker(
            &mut reg_client,
            &RegistrationRequest {
                worker: WorkerIdentity {
                    pid: 8811,
                    hostname: "coord-wu-host".to_owned(),
                    process_name: "coord-wu-worker".to_owned(),
                    capabilities: vec![1],
                    death_span: TEST_DEATH_SPAN,
                    settle_span: TEST_SETTLE_SPAN,
                    claim_lease: TEST_CLAIM_LEASE,
                    configuration:
                        perennial_core_store::broker::registries::StartedConfiguration::NoProfile,
                },
                prefetch_buffer: 0,
                retention_classes: vec![rc],
                error_codes: vec![],
                queues: vec![QueueDeclaration {
                    name: "default".to_owned(),
                    priority: 50,
                    permit_limit: Some(4),
                    stripe_count: Some(2),
                }],
                run_limits: vec![],
                tasks: vec![],
                workflows: vec![WorkflowDeclaration {
                    name: "coord.wf".to_owned(),
                    form: WorkflowForm::DurableFunction,
                    signals: vec![],
                    published_value_names: vec![],
                }],
                workflow_versions: vec![WorkflowVersionDeclaration {
                    workflow_name: "coord.wf".to_owned(),
                    body: WorkflowVersionBody::DurableFunction {
                        segment_limit: TEST_DURABLE_SEGMENT_STEPS,
                        observed_definitions: vec![],
                        sent_definitions: vec![],
                    },
                    version: 1,
                    wake_up_queue: "default".to_owned(),
                    wake_up_priority: 50,
                    execution_mode: ExecutionMode::SharedAsync,
                    run_limit: None,
                    run_deadline:
                        perennial_core_model::core::declarations::WorkflowRunDeadline::NoDeadline,
                    run_hooks: vec![],
                    step_definitions: vec![],
                    signals: vec![],
                    retention: Some(RetentionKind::Period { days: 14 }),
                }],
                code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
                cluster_settings: ClusterSettingsDeclaration {
                    stored_value_limit: perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(8_388_608),
                    cluster_cap: None,
                    worker_snapshot_days: 7,
                    incident_record_days: 30,
                    request_record_days: 1,
                    batches_at_once: 4,
                    lock_entries_for_other_apps:
                        perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
                    suspected_tasks:
                        perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
                },
            },
        )
        .await
        .unwrap();

        let main_pool = Arc::new(session_core_pool_for_test_url(db.url(), 6));
        let session_pool = Arc::new(session_core_pool_for_test_url(db.url(), 2));
        ensure_partition_coverage(&main_pool, StatementLog::Off, &CoverageOptions::default())
            .await
            .unwrap();

        let rc_id = ids.retention_classes[&rc];
        let vid = ids.workflow_versions[&("coord.wf".to_owned(), 1)];
        let qid = ids.queues["default"];
        let shared_route: i32 = db
            .client()
            .query_one(
                "SELECT route_id FROM perennial.perennial_claim_routes \
                 WHERE kind = 2 AND workflow_version_id = $1 AND execution_mode = 2",
                &[&vid],
            )
            .await
            .unwrap()
            .get(0);
        let isolated_route: i32 = db
            .client()
            .query_one(
                "SELECT route_id FROM perennial.perennial_claim_routes \
                 WHERE kind = 2 AND workflow_version_id = $1 AND execution_mode = 1",
                &[&vid],
            )
            .await
            .unwrap()
            .get(0);

        let coord = WorkerCoordinator::new(
            Arc::clone(&main_pool),
            session_pool,
            StatementLog::Off,
            None,
            perennial_core_store::broker::pools::open_pools_for_test_url(db.url()),
            AppOutboxRelays::none(),
            WorkerCoordinatorConfig {
                registration: perennial_core_store::test_support::registries::registration_of(
                    &main_pool,
                    ids.worker_id,
                )
                .await,
                routes: Vec::new(),
                isolated_routes: HashMap::new(),
                registered_bodies: RegisteredTaskBodies::default(),
                wake_up_routes: vec![
                    WakeUpClaimRouteInput {
                        route_id: isolated_route,
                        workflow_version_id: vid,
                        queue_id: qid,
                        queue_priority: 50,
                        execution_mode: ExecutionMode::Isolated,
                    },
                    WakeUpClaimRouteInput {
                        route_id: shared_route,
                        workflow_version_id: vid,
                        queue_id: qid,
                        queue_priority: 50,
                        execution_mode: ExecutionMode::SharedAsync,
                    },
                ],
                registered_workflow_versions: RegisteredWorkflowVersions::from_ids([(
                    vid,
                    ExecutionMode::SharedAsync,
                )]),
                segment_limits: HashMap::from([(
                    ("coord.wf".to_owned(), 1),
                    TEST_DURABLE_SEGMENT_STEPS,
                )]),
                wake_up_policy: Some(WakeUpPolicy::with_crash_limit(3).unwrap()),
                claim_limit: ClaimLimit::from_constant(8),
                claim_lease: Duration::from_secs(60),
                max_claim_renew_age: Duration::from_secs(180),
                end_batch_flushers: NonZeroUsize::new(1).unwrap(),
                end_batch_queue_capacity: 64,
                end_batch_options: EndBatchOptions::default(),
                held_ends: crate::worker::held_ends::test_held_ends(),
                owner_death_span: Duration::from_secs(30),
                reaper_options: ReaperPassOptions::default(),
                live_wake_ups: LiveWakeUps::default(),
            },
        );

        // Start 3 runs; claim 3 via unified turn.
        let mut run_ids = Vec::new();
        for _ in 0..3 {
            let item = WorkflowStartItem::new("coord.wf", Some(1), rc_id, b"{}".to_vec());
            let prep =
                prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).unwrap();
            let ans = start_workflow(
                &main_pool,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &prep,
                StartMode::Fresh,
            )
            .await
            .unwrap();
            match ans.item {
                perennial_core_store::workflow_engine::start_statement::StartWorkflowItemOutcome::Started {
                    workflow_run_id,
                    ..
                } => run_ids.push(workflow_run_id),
                other => panic!("expected Started, got {other:?}"),
            }
        }

        let stop = CancellationToken::new();
        let modes = [ExecutionMode::Isolated, ExecutionMode::SharedAsync];
        let mut ready = Vec::new();
        let turn = coord
            .run_wake_up_claim_turn(&modes, 3, Vec::new(), &stop, |wake_up| {
                ready.push(wake_up);
            })
            .await
            .unwrap();
        assert!(turn.worker_live);
        assert_eq!(ready.len(), 3);

        // Hold run 0 locally in LiveWakeUps; runs 1 & 2 suffer shared child crash -> solo ISOLATED + incident!
        let by_id: HashMap<Uuid, PreparedBegunWakeUp> = ready
            .into_iter()
            .map(|wake_up| (wake_up.workflow_run_id, wake_up))
            .collect();
        let held_0 = coord
            .live_wake_ups
            .hold(
                perennial_core_model::core::task::execution::ExecutionMode::Isolated,
                WakeUpFenceKey::new(run_ids[0], by_id[&run_ids[0]].claim_generation),
                CancelBell::default(),
                None,
            )
            .unwrap();

        let sigsegv = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(11)).unwrap();
        let occs = vec![
            WakeUpOccupantFacts {
                workflow_run_id: run_ids[1],
                workflow_version_id: vid,
                workflow_name: "coord.wf".to_owned(),
                current_suspect_count: 0,
                current_placement: 1,
                stuck: crate::worker::probation::WakeUpStuck::NotStuck,
                own_time_limit_passed: false,
            },
            WakeUpOccupantFacts {
                workflow_run_id: run_ids[2],
                workflow_version_id: vid,
                workflow_name: "coord.wf".to_owned(),
                current_suspect_count: 0,
                current_placement: 1,
                stuck: crate::worker::probation::WakeUpStuck::NotStuck,
                own_time_limit_passed: false,
            },
        ];
        let exited: Vec<ExitedWakeUp> = occs
            .into_iter()
            .map(|facts| ExitedWakeUp {
                wake_up: by_id[&facts.workflow_run_id].clone(),
                facts,
            })
            .collect();
        let settled = coord
            .settle_child_exit(&ChildExitInput {
                execution_mode: ExecutionMode::SharedAsync,
                occupants_done: 5,
                trigger: ChildExitTrigger::UnexpectedDeath {
                    exit_facts: sigsegv,
                },
                occupants: &[],
                wake_ups: &exited,
                loss: "Worker child lost: child died: killed by signal 11",
                blocked_loop: None,
            })
            .await;
        assert!(matches!(settled.incident, IncidentRecord::Recorded));
        assert_eq!(settled.wake_up_outcomes.len(), 2);
        for (_, settlement) in &settled.wake_up_outcomes {
            assert_eq!(
                *settlement,
                WakeUpSettlement::Released(WakeUpReleaseOutcome::Released)
            );
        }

        // Verify runs 1 & 2 moved onto ISOLATED wake-up route with wake_up_suspect_count = 1!
        for id in [run_ids[1], run_ids[2]] {
            let route_now: i32 = db
                .client()
                .query_one(
                    "SELECT route_id FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
                    &[&id],
                )
                .await
                .unwrap()
                .get(0);
            assert_eq!(route_now, isolated_route);
            let suspect_now: i16 = db
                .client()
                .query_one(
                    "SELECT wake_up_suspect_count FROM perennial.perennial_workflow_runs \
                     WHERE id = $1 AND retention_class_id = $2",
                    &[&id, &rc_id],
                )
                .await
                .unwrap()
                .get(0);
            assert_eq!(suspect_now, 1);
        }

        // Reconnect reconciliation keeps run 0 (named held, as the serve loop names the runs
        // of its dispatched wake-ups) and releases nothing else.
        let recon = coord
            .reconcile_claimed_wake_ups(&HashSet::from([run_ids[0]]))
            .await
            .unwrap();
        assert_eq!(recon.kept_hosted, 1);
        assert_eq!(recon.released_unhosted, 0);

        // Run 0 is no longer held -> reconnect reconciliation now releases run 0!
        drop(held_0);
        let recon2 = coord
            .reconcile_claimed_wake_ups(&HashSet::new())
            .await
            .unwrap();
        assert_eq!(recon2.kept_hosted, 0);
        assert_eq!(recon2.released_unhosted, 1);

        assert_a_wake_up_that_no_child_took_leaves_no_record(&coord, &db, run_ids[0], &stop).await;
        assert_no_reconcile_releases_a_wake_up_that_may_still_run(&coord, &db, run_ids[0], &stop)
            .await;
        assert_eq!(coord.shutdown().await.batcher, CloseReport::FlushersDrained);
        main_pool.close();
        db.drop().await;
    }

    /// Claims and begins the wake-up of `run`, the only due one of the
    /// shared async seats.
    async fn begin_the_wake_up_of(
        coord: &WorkerCoordinator,
        run: Uuid,
        stop: &CancellationToken,
    ) -> PreparedBegunWakeUp {
        let mut ready = Vec::new();
        let turn = coord
            .run_wake_up_claim_turn(
                &[ExecutionMode::SharedAsync],
                1,
                Vec::new(),
                stop,
                |wake_up| {
                    ready.push(wake_up);
                },
            )
            .await
            .expect("the claim turn");
        let [begun] = ready.as_slice() else {
            panic!("one wake-up is begun: {ready:?}, {turn:?}");
        };
        assert_eq!(begun.workflow_run_id, run);
        begun.clone()
    }

    /// The begun wake-up of `run` that no child takes is released with no
    /// wake-up record, and no entry holds a permit after it.
    async fn assert_a_wake_up_that_no_child_took_leaves_no_record(
        coord: &WorkerCoordinator,
        db: &perennial_core_store::test_support::TestDatabase,
        run: Uuid,
        stop: &CancellationToken,
    ) {
        let records = || async {
            db.client()
                .query(
                    "SELECT ended_how FROM perennial.perennial_workflow_run_wake_ups \
                     WHERE workflow_run_id = $1 ORDER BY wake_up_generation",
                    &[&run],
                )
                .await
                .expect("read the records")
                .iter()
                .map(|row| row.get(0))
                .collect::<Vec<i16>>()
        };
        let before = records().await;
        let unreached = begin_the_wake_up_of(coord, run, stop).await;

        let released = coord
            .release_unhosted_wake_up(&unreached)
            .await
            .expect("the release");

        assert_eq!(released, WakeUpReleaseOutcome::Released);
        assert_eq!(
            records().await,
            before,
            "a wake-up that no child took leaves no record"
        );
        let permits_held: i64 = db
            .client()
            .query_one(
                "SELECT sum(capacity - free) FROM perennial.perennial_queue_permit_stripes",
                &[],
            )
            .await
            .expect("read the permits")
            .get(0);
        assert_eq!(permits_held, 0);
    }

    /// The begun wake-up of `run` whose killed child was never seen to exit
    /// stays claimed at a reconcile of its worker, which holds the run no
    /// more: another worker would run it beside that child.
    async fn assert_no_reconcile_releases_a_wake_up_that_may_still_run(
        coord: &WorkerCoordinator,
        db: &perennial_core_store::test_support::TestDatabase,
        run: Uuid,
        stop: &CancellationToken,
    ) {
        let begun = begin_the_wake_up_of(coord, run, stop).await;
        coord.note_wake_up_may_still_run(run);

        let reconciled = coord
            .reconcile_claimed_wake_ups(&HashSet::new())
            .await
            .expect("the reconcile");

        assert_eq!(
            (reconciled.kept_hosted, reconciled.released_unhosted),
            (1, 0),
            "the entry of a wake-up that may still run is not released"
        );
        let claimed_by: Option<i64> = db
            .client()
            .query_one(
                "SELECT claim_generation FROM perennial.perennial_wake_up_queue \
                 WHERE workflow_run_id = $1",
                &[&run],
            )
            .await
            .expect("read the entry")
            .get(0);
        assert_eq!(claimed_by, Some(begun.claim_generation));
    }

    /// A coordinator on a database that is never reached, whose held ends
    /// reach their self-stop bound after `self_stop_after`.
    fn unreached_coordinator(self_stop_after: Duration) -> WorkerCoordinator {
        let pool = || {
            Arc::new(session_core_pool_for_test_url(
                "postgresql://perennial@127.0.0.1:1/perennial",
                1,
            ))
        };
        WorkerCoordinator::new(
            pool(),
            pool(),
            StatementLog::Off,
            None,
            perennial_core_store::broker::pools::open_pools_for_test_url(
                "postgresql://perennial@127.0.0.1:1/perennial",
            ),
            AppOutboxRelays::none(),
            WorkerCoordinatorConfig {
                registration: WorkerRegistration {
                    worker_id: 1,
                    booted_at: DateTime::UNIX_EPOCH,
                },
                routes: Vec::new(),
                isolated_routes: HashMap::new(),
                registered_bodies: RegisteredTaskBodies::default(),
                wake_up_routes: Vec::new(),
                registered_workflow_versions: RegisteredWorkflowVersions::default(),
                segment_limits: HashMap::new(),
                wake_up_policy: None,
                claim_limit: ClaimLimit::from_constant(1),
                claim_lease: Duration::from_secs(60),
                max_claim_renew_age: Duration::from_secs(180),
                end_batch_flushers: NonZeroUsize::new(1).unwrap(),
                end_batch_queue_capacity: 8,
                end_batch_options: EndBatchOptions::default(),
                held_ends: crate::worker::held_ends::test_held_ends_with(
                    crate::worker::reconnect_flush::LockRegains::new(),
                    self_stop_after,
                ),
                owner_death_span: Duration::from_secs(30),
                reaper_options: ReaperPassOptions::default(),
                live_wake_ups: LiveWakeUps::default(),
            },
        )
    }

    /// The graceful stop waits for an end in flight before the end batcher
    /// closes: the stop ends once the end's write ended.
    #[tokio::test]
    async fn the_graceful_stop_waits_for_the_ends_in_flight_before_the_batcher_closes() {
        let coordinator = unreached_coordinator(Duration::from_secs(60));
        let held = coordinator.held_ends.hold(
            crate::worker::held_ends::EndSubject::TaskRun(Uuid::from_u128(1)),
            perennial_core_model::core::config::ByteSize::from_bytes(16),
        );
        let released = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            drop(held);
        });

        let stopped = coordinator.shutdown().await;

        assert_eq!(stopped.ends, EndsAtStop::AllSettled);
        assert_eq!(stopped.batcher, CloseReport::FlushersDrained);
        assert!(
            released.is_finished(),
            "the stop ended after the write ended"
        );
        assert_eq!(coordinator.held_ends.ends_in_flight(), 0);
    }

    /// An end still in flight at `T_self` after the stop began does not hold
    /// the stop: the batcher closes and the stop names the ends left.
    #[tokio::test]
    async fn the_graceful_stop_closes_the_batcher_at_t_self_with_the_ends_still_in_flight() {
        let coordinator = unreached_coordinator(Duration::from_millis(200));
        let _held = coordinator.held_ends.hold(
            crate::worker::held_ends::EndSubject::TaskRun(Uuid::from_u128(2)),
            perennial_core_model::core::config::ByteSize::from_bytes(16),
        );
        let began = std::time::Instant::now();

        let stopped = coordinator.shutdown().await;

        assert_eq!(stopped.ends, EndsAtStop::StillInFlight { count: 1 });
        assert_eq!(stopped.batcher, CloseReport::FlushersDrained);
        assert!(began.elapsed() >= Duration::from_millis(200));
    }

    async fn setup_blocked_loop_coordinator(
        fx: &TaskSendFixture,
    ) -> (WorkerCoordinator, i32, i32, i32) {
        let queue_id = fx.ids.queues["default"];
        let shared_task_id = fx.ids.task_names["shared_task"];
        let isolated_route_id: i32 = sql::query_scalar(
            "SELECT route_id FROM perennial.perennial_claim_routes \
             WHERE queue_id = $1 AND execution_mode = 1",
        )
        .bind(queue_id)
        .fetch_one(&fx.pool)
        .await
        .expect("isolated route");
        let shared_route_id: i32 = sql::query_scalar(
            "SELECT route_id FROM perennial.perennial_claim_routes \
             WHERE queue_id = $1 AND execution_mode = 2",
        )
        .bind(queue_id)
        .fetch_one(&fx.pool)
        .await
        .expect("shared async route");
        let main_pool = Arc::new(session_core_pool_for_test_url(fx.pool.url(), 4));
        let session_pool = Arc::new(session_core_pool_for_test_url(fx.pool.url(), 2));
        let mut isolated_routes = HashMap::new();
        isolated_routes.insert(queue_id, isolated_route_id);
        let coord = WorkerCoordinator::new(
            main_pool,
            session_pool,
            StatementLog::Off,
            None,
            perennial_core_store::broker::pools::open_pools_for_test_url(fx.pool.url()),
            AppOutboxRelays::none(),
            WorkerCoordinatorConfig {
                registration: perennial_core_store::test_support::registries::registration_of(
                    &fx.core,
                    fx.ids.worker_id,
                )
                .await,
                routes: vec![
                    ClaimRouteInput {
                        route_id: isolated_route_id,
                        queue_id,
                        queue_priority: 50,
                        execution_mode: ExecutionMode::Isolated,
                    },
                    ClaimRouteInput {
                        route_id: shared_route_id,
                        queue_id,
                        queue_priority: 50,
                        execution_mode: ExecutionMode::SharedAsync,
                    },
                ],
                isolated_routes,
                registered_bodies: RegisteredTaskBodies::from_ids([(
                    shared_task_id,
                    ExecutionMode::SharedAsync,
                )]),
                wake_up_routes: Vec::new(),
                registered_workflow_versions: RegisteredWorkflowVersions::default(),
                segment_limits: HashMap::new(),
                wake_up_policy: None,
                claim_limit: ClaimLimit::from_constant(16),
                claim_lease: Duration::from_secs(60),
                max_claim_renew_age: Duration::from_secs(180),
                end_batch_flushers: NonZeroUsize::new(2).expect("2 flushers"),
                end_batch_queue_capacity: 128,
                end_batch_options: EndBatchOptions::default(),
                held_ends: crate::worker::held_ends::test_held_ends(),
                owner_death_span: Duration::from_secs(30),
                reaper_options: ReaperPassOptions::default(),
                live_wake_ups: LiveWakeUps::default(),
            },
        );
        (coord, shared_task_id, isolated_route_id, shared_route_id)
    }

    async fn seed_and_begin_shared_tasks(
        fx: &TaskSendFixture,
        coord: &WorkerCoordinator,
        count: usize,
        max_attempts: i16,
    ) -> (Vec<Uuid>, HashMap<Uuid, PreparedBegunAttempt>) {
        let cfg = PrepareSendConfig::default();
        let mut ids = Vec::with_capacity(count);
        for i in 0..count {
            let mut item = TaskSendItem::new(
                "shared_task",
                fx.period_14d_class,
                format!("{{\"i\":{i}}}").into_bytes(),
            );
            item.max_attempts = max_attempts;
            let prepared = prepare_task_send(&item, &cfg).expect("prepare");
            let id = match send_task(
                &fx.core,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &prepared,
                SendMode::Fresh,
            )
            .await
            .expect("send")
            .item
            {
                SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
                other => panic!("expected Sent, got {other:?}"),
            };
            ids.push(id);
        }
        let stop = CancellationToken::new();
        let turn = coord
            .run_claim_turn(
                &stop,
                NonZeroUsize::new(16).expect("16"),
                BeginRoom::unbounded(),
            )
            .await
            .expect("claim turn");
        assert_eq!(turn.ready_to_dispatch.len(), count);
        let by_id = turn
            .ready_to_dispatch
            .into_iter()
            .map(|d| (d.attempt.task_run_id, d.attempt))
            .collect();
        (ids, by_id)
    }

    fn exited_occupant_of(
        attempt: PreparedBegunAttempt,
        plain_task_id: i32,
        max_attempts: i16,
        options_json: Option<&str>,
    ) -> ExitedOccupant {
        let facts = ChildOccupantFacts {
            task_run_id: attempt.task_run_id,
            task_name_id: plain_task_id,
            task_name: attempt.task_name.clone(),
            attempt: attempt.attempt,
            max_attempts,
            current_suspect_count: 0,
            stuck: AttemptStuck::NotStuck,
            is_stop_requested: false,
            own_timeout_passed: false,
        };
        let task = ClaimedTask {
            lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
            task_id: attempt.task_run_id,
            tree_root: perennial_core_model::core::value_codec::CodecRoot::task_run(
                attempt.task_run_id,
            ),
            key: perennial_core_store::broker::terminalization::RunKey::NotRead,
            operation_chain_root: attempt.task_run_id,
            task_name: attempt.task_name.clone(),
            queue_name: "default".to_owned(),
            claimed_at: attempt.claimed_at,
            claim_generation: attempt.claim_generation,
            begun_at: attempt.begun_at,
            retention_class_id: attempt.retention_class_id,
            origin: attempt.origin,
            execution: perennial_core_model::core::task::ExecutionMode::SharedAsync,
            workflow: crate::worker::executor::protocol::RunWorkflow::NotInWorkflow,
            retry: crate::worker::executor::slots::RetryFacts {
                retry_count: 0,
                max_retries: i32::from(max_attempts - 1),
            },
            options: read_stored_options(options_json),
            trace: perennial_core_model::events::RunTrace::NoCarrier,
            trace_id: perennial_core_model::core::trace_carrier::StoredTraceId::NoTraceId,
        };
        ExitedOccupant {
            facts,
            attempt,
            task,
        }
    }

    async fn seed_builtin_error_codes(fx: &TaskSendFixture, base_id: i32) {
        for (i, code) in BuiltInCode::ALL.iter().enumerate() {
            sql::query(
                "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
                 VALUES ($1, $2) ON CONFLICT (code) DO NOTHING",
            )
            .bind(base_id + i as i32)
            .bind(code.as_str())
            .execute(&fx.pool)
            .await
            .expect("seed error code");
        }
    }

    #[tokio::test]
    async fn a_blocked_loop_exit_fails_culprit_and_neighbour_with_their_own_codes() {
        let fx = TaskSendFixture::new().await;
        seed_builtin_error_codes(&fx, 7100).await;
        let (coord, plain_task_id, _iso, _shared) = setup_blocked_loop_coordinator(&fx).await;
        let (ids, by_id) = seed_and_begin_shared_tasks(&fx, &coord, 2, 1).await;
        let (culprit_id, neighbour_id) = (ids[0], ids[1]);
        let occupants = vec![
            exited_occupant_of(by_id[&culprit_id].clone(), plain_task_id, 1, None),
            exited_occupant_of(by_id[&neighbour_id].clone(), plain_task_id, 1, None),
        ];
        let sigkill = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(9)).expect("sigkill");

        let cause = BlockedLoopCause {
            blocked_micros: 5_200_000,
            location: perennial_core_model::core::reported_work::BlockedWhere::cut(
                "app/tasks.py:42 in spin",
            ),
        };
        let settled = coord
            .settle_child_exit(&ChildExitInput {
                execution_mode: ExecutionMode::SharedAsync,
                occupants_done: 0,
                trigger: ChildExitTrigger::BlockedEventLoop {
                    culprit: BlockedLoopCulprit::Named(culprit_id),
                    exit_facts: sigkill,
                },
                occupants: &occupants,
                wake_ups: &[],
                loss: "Worker child lost: killed by parent: signal 9",
                blocked_loop: Some(&cause),
            })
            .await;
        assert!(matches!(settled.incident, IncidentRecord::NotOwed));

        for (task_id, expected_code, expected_how, expected_needles) in [
            (
                culprit_id,
                "TASK_BLOCKED_EVENT_LOOP",
                13_i16,
                &["app/tasks.py:42 in spin", "5200000 microseconds"][..],
            ),
            (
                neighbour_id,
                "NEIGHBOUR_BLOCKED_LOOP",
                12_i16,
                &[
                    "another occupant blocked the shared event loop",
                    "5200000 microseconds",
                ][..],
            ),
        ] {
            let (outcome, ended_how, code, message): (i16, Option<i16>, String, Option<String>) =
                sql::query_as(
                    "SELECT e.outcome, e.ended_how, c.code, e.error_message \
                     FROM perennial.perennial_task_run_ends e \
                     JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id \
                     WHERE e.task_run_id = $1 AND e.retention_class_id = $2",
                )
                .bind(task_id)
                .bind(fx.period_14d_class)
                .fetch_one(&fx.pool)
                .await
                .expect("end row");
            assert_eq!(outcome, RunEndKind::Failed.to_db_code(), "{expected_code}");
            assert_eq!(ended_how, Some(expected_how), "{expected_code}");
            assert_eq!(code, expected_code);
            let message = message.expect("stored error message");
            assert!(
                !message.starts_with("Worker child lost:"),
                "{expected_code} must store its blocked-loop cause, not generic loss: {message}"
            );
            for needle in expected_needles {
                assert!(
                    message.contains(needle),
                    "{expected_code} message missing '{needle}': {message}"
                );
            }
        }
        assert_eq!(coord.shutdown().await.batcher, CloseReport::FlushersDrained);
    }

    async fn queued_route_and_attempt(fx: &TaskSendFixture, task_id: Uuid) -> (i32, i16) {
        sql::query_as(
            "SELECT route_id, attempt FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
        )
        .bind(task_id)
        .fetch_one(&fx.pool)
        .await
        .expect("queued attempt")
    }

    #[tokio::test]
    async fn a_blocked_loop_exit_retries_culprit_isolated_and_neighbour_only_for_its_own_code() {
        let fx = TaskSendFixture::new().await;
        seed_builtin_error_codes(&fx, 7200).await;
        let (coord, plain_task_id, isolated_route_id, shared_route_id) =
            setup_blocked_loop_coordinator(&fx).await;
        let (ids, by_id) = seed_and_begin_shared_tasks(&fx, &coord, 3, 3).await;
        let (culprit_id, timeout_only_neighbour, neighbour_retry_id) = (ids[0], ids[1], ids[2]);
        let policy = |code: &str| {
            format!(
                r#"{{"retry_policy":{{"max_retries":2,"intervals_micros":[1000000,2000000],"backoff_strategy":"fixed","jitter_percent":0,"retry_for":["{code}"]}}}}"#
            )
        };
        let occupants = vec![
            exited_occupant_of(
                by_id[&culprit_id].clone(),
                plain_task_id,
                3,
                Some(&policy("TASK_BLOCKED_EVENT_LOOP")),
            ),
            exited_occupant_of(
                by_id[&timeout_only_neighbour].clone(),
                plain_task_id,
                3,
                Some(&policy("TASK_TIMEOUT")),
            ),
            exited_occupant_of(
                by_id[&neighbour_retry_id].clone(),
                plain_task_id,
                3,
                Some(&policy("NEIGHBOUR_BLOCKED_LOOP")),
            ),
        ];
        let sigkill = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(9)).expect("sigkill");
        let cause = BlockedLoopCause {
            blocked_micros: 4_100_000,
            location: perennial_core_model::core::reported_work::BlockedWhere::cut(
                "app/tasks.py:99",
            ),
        };
        let _settled = coord
            .settle_child_exit(&ChildExitInput {
                execution_mode: ExecutionMode::SharedAsync,
                occupants_done: 0,
                trigger: ChildExitTrigger::BlockedEventLoop {
                    culprit: BlockedLoopCulprit::Named(culprit_id),
                    exit_facts: sigkill,
                },
                occupants: &occupants,
                wake_ups: &[],
                loss: "Worker child lost: killed by parent: signal 9",
                blocked_loop: Some(&cause),
            })
            .await;

        assert_eq!(
            queued_route_and_attempt(&fx, culprit_id).await,
            (isolated_route_id, 2)
        );
        let (outcome, code): (i16, String) = sql::query_as(
            "SELECT e.outcome, c.code \
             FROM perennial.perennial_task_run_ends e \
             JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id \
             WHERE e.task_run_id = $1 AND e.retention_class_id = $2",
        )
        .bind(timeout_only_neighbour)
        .bind(fx.period_14d_class)
        .fetch_one(&fx.pool)
        .await
        .expect("failed neighbour end");
        assert_eq!(
            (outcome, code.as_str()),
            (RunEndKind::Failed.to_db_code(), "NEIGHBOUR_BLOCKED_LOOP")
        );

        assert_eq!(
            queued_route_and_attempt(&fx, neighbour_retry_id).await,
            (shared_route_id, 2)
        );
        let sup_code: String = sql::query_scalar(
            "SELECT c.code \
             FROM perennial.perennial_task_run_superseded_attempts s \
             JOIN perennial.perennial_error_codes c ON c.error_code_id = s.error_code_id \
             WHERE s.task_run_id = $1 AND s.retention_class_id = $2",
        )
        .bind(neighbour_retry_id)
        .bind(fx.period_14d_class)
        .fetch_one(&fx.pool)
        .await
        .expect("superseded attempt");
        assert_eq!(sup_code, "NEIGHBOUR_BLOCKED_LOOP");
        assert_eq!(coord.shutdown().await.batcher, CloseReport::FlushersDrained);
    }

    #[test]
    fn wake_up_turn_left_reconciles_immediately_after_partial_progress_and_backs_off_at_zero() {
        let none_due = LeftInRoutes::NoneDue(NextDue::NoneWaits);
        assert_eq!(
            wake_up_turn_left(true, 1, none_due),
            LeftInRoutes::MoreCanBeDue
        );
        assert_eq!(
            wake_up_turn_left(true, 2, LeftInRoutes::MoreCanBeDue),
            LeftInRoutes::MoreCanBeDue
        );
        assert_eq!(
            wake_up_turn_left(true, 0, LeftInRoutes::MoreCanBeDue),
            LeftInRoutes::NotRead
        );
        assert_eq!(wake_up_turn_left(false, 0, none_due), none_due);
        assert_eq!(
            wake_up_turn_left(false, 1, LeftInRoutes::MoreCanBeDue),
            LeftInRoutes::MoreCanBeDue
        );
    }
}
