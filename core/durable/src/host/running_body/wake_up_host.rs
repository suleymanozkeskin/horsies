//! Child-side workflow wake-up host driving one claimed and begun wake-up turn
//! on an isolated or shared wake-up seat.
//!
//! Guarantees enforced by [`WakeUpHost::run_turn`]:
//! 1. **Lock-free phase tracking** ([`WakeUpPhaseTracker`]) distinguishing
//!    replay/user code, inline step execution, database-step user SQL,
//!    Perennial-owned database calls, and final commit.
//! 2. **`WAKE_UP_TIME_LIMIT` phase attribution** ([`resolve_wake_up_time_limit_code`]):
//!    - Code `9` (`TimeLimitAloneInOwnCode`, blamed) when firing in own code on
//!      an isolated / alone seat and stopping within `cancel_grace`.
//!    - Code `17` (`TimeLimitOnSharedSeat`, unblamed, routed solo once on
//!      `ISOLATED`) when firing in own code on a shared seat and stopping within
//!      `cancel_grace`.
//!    - Code `18` (`TimeLimitInDatabaseCall`, unblamed) when firing inside a
//!      Perennial database call or final commit phase.
//!    - The phase is the one at the moment of the limit, also when the body left it
//!      before the timer of the host woke ([`WakeUpPhaseTracker::at_the_time_limit`]).
//!    - Code `14` (`StuckChildKilled`, blamed) when the code of the occupant does
//!      not stop within `cancel_grace` after the limit. A database call that does
//!      not end in that time costs the child too, and keeps code `18`. A cancel of
//!      the worker makes no occupant stuck sooner: the worker kills the child at
//!      its drain deadline, and the wake-up is then lost at the shutdown (`7`,
//!      unblamed).
//! 3. **Body drop strictly before final commit**: on every exit path (clean
//!    suspend, re-arm, yield, linger expiry/preemption, time-limit cancel, or
//!    parent cancel), the body future is dropped and confirmed dropped BEFORE
//!    the final suspend/re-arm/release/end commit starts. A database step
//!    that runs at the time limit is cancelled by its own watchdog
//!    (`workflow_engine::durable::database_step`), not by the host. A wake-up
//!    that the worker cancels ends as a clean yield only when its body gave a
//!    decision without a failed database call: a body that met a database
//!    failure at its stop can leave an attempt in flight, which the next
//!    wake-up recovers by the record of this one.
//! 4. **Reconnect reconciliation on `OutcomeUnknown`**: if the final commit
//!    returns an ambiguous reply, the host calls `reconcile_lost_wake_up_reply`
//!    (`perennial_commit_waits_for_replication()` + generation fence) to avoid
//!    double-committing an already-settled turn and to safely retry a rolled-back
//!    commit.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::wake_up_report::{WakeUpCancelCause, WakeUpEndedFrame, WakeUpPhase, WakeUpStuckFrame};
use crate::durable::wake_up::{
    end_of_waiting_wake_up, rearm_wake_up, reconcile_lost_wake_up_reply,
    record_wake_up_crash_or_quarantine, suspend_wake_up, yield_wake_up, EngineStopCause,
    LostReplyResolution, RearmWakeUpRequest, SuspendWakeUpRequest, WakeUpCrashRecordRequest,
    WakeUpFailureKind, WakeUpPolicy, YieldWakeUpRequest,
};
use crate::durable::{LingerWait, LingerWindow, NextDue};
use perennial_core_db::db::{CorePool, StatementFailure};
use perennial_core_model::catalog::SeatEndCode;
use perennial_core_model::core::reported_work::DispatchNumber;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::workflow_engine::unbegun_wake_up::{StepsRecorded, WakeUpReleaseOutcome};

mod body_hosting;
mod body_task;
mod turn;

pub use body_hosting::{
    BodyFuture, BodyHosting, SeatJob, SeatThreadRefused, SeatThreads, TimedBodies,
};
pub use body_task::WakeUpBodyPlace;
use body_task::{BodyEnd, BodyTask};

// ---------------------------------------------------------------------------
// Seat kind & phase tracking
// ---------------------------------------------------------------------------

/// Whether the wake-up runs alone in its child process or shares a child with co-tenants.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WakeUpSeatKind {
    /// Isolated seat or fresh single-occupant child on an `ISOLATED` route.
    Alone,
    /// Shared async or shared thread child hosting multiple concurrent seats.
    Shared,
}

const PHASE_REPLAY_OR_USER_CODE: u8 = 0;
const PHASE_INLINE_STEP: u8 = 1;
const PHASE_DATABASE_STEP_USER_SQL: u8 = 2;
const PHASE_PERENNIAL_DB_CALL: u8 = 3;
const PHASE_FINAL_COMMIT: u8 = 4;

fn encode_phase(phase: WakeUpPhase) -> u8 {
    match phase {
        WakeUpPhase::ReplayOrUserCode => PHASE_REPLAY_OR_USER_CODE,
        WakeUpPhase::InlineStep => PHASE_INLINE_STEP,
        WakeUpPhase::DatabaseStepUserSql => PHASE_DATABASE_STEP_USER_SQL,
        WakeUpPhase::PerennialDbCall => PHASE_PERENNIAL_DB_CALL,
        WakeUpPhase::FinalCommit => PHASE_FINAL_COMMIT,
    }
}

fn decode_phase(raw: u8) -> WakeUpPhase {
    match raw {
        PHASE_REPLAY_OR_USER_CODE => WakeUpPhase::ReplayOrUserCode,
        PHASE_INLINE_STEP => WakeUpPhase::InlineStep,
        PHASE_DATABASE_STEP_USER_SQL => WakeUpPhase::DatabaseStepUserSql,
        PHASE_PERENNIAL_DB_CALL => WakeUpPhase::PerennialDbCall,
        PHASE_FINAL_COMMIT => WakeUpPhase::FinalCommit,
        _ => WakeUpPhase::ReplayOrUserCode,
    }
}

/// The time on the clock of the timers that stop a body. Each reader of the limit of a turn
/// reads this one. A test can stop and move it, apart from [`Instant::now`].
pub(crate) fn now_of_the_timers() -> Instant {
    tokio::time::Instant::now().into_std()
}

/// The time limit of the turn that a [`WakeUpPhaseTracker`] follows.
#[derive(Debug, Clone, Copy)]
enum TurnLimit {
    At(Instant),
    /// No host ends the turn at a limit.
    NoHost,
}

/// Lock-free tracker of the current [`WakeUpPhase`] for one wake-up turn. It also keeps the
/// phase in which the time limit of the turn passed.
///
/// The timer of the host and the one of a running step end at the same limit, in any order.
/// A step that stops at the limit writes its end and leaves its phase, and the host can
/// wake after that. So the first change of the phase at or after the limit keeps the phase
/// that it leaves, and the host reads that one ([`Self::at_the_time_limit`]).
#[derive(Debug, Clone)]
pub struct WakeUpPhaseTracker {
    phases: Arc<TrackedPhases>,
}

#[derive(Debug)]
struct TrackedPhases {
    current: AtomicU8,
    limit: TurnLimit,
    at_the_limit: OnceLock<WakeUpPhase>,
}

impl TrackedPhases {
    /// Changes the phase to `next`, and gives the one before it.
    fn change(&self, next: u8) -> u8 {
        let limit_is_here = match self.limit {
            TurnLimit::At(limit) => now_of_the_timers() >= limit,
            TurnLimit::NoHost => false,
        };
        if limit_is_here {
            // Before the change: a reader that sees the next phase sees this one too.
            self.keep(decode_phase(self.current.load(Ordering::SeqCst)));
        }
        self.current.swap(next, Ordering::SeqCst)
    }

    /// Keeps `phase` as the one in which the limit passed, when none is kept yet.
    fn keep(&self, phase: WakeUpPhase) {
        let _the_first_one_stays = self.at_the_limit.set(phase);
    }
}

impl Default for WakeUpPhaseTracker {
    fn default() -> Self {
        Self::new(WakeUpPhase::ReplayOrUserCode)
    }
}

impl WakeUpPhaseTracker {
    /// The tracker of a turn that no host ends at a limit.
    pub fn new(initial: WakeUpPhase) -> Self {
        Self::of(initial, TurnLimit::NoHost)
    }

    /// The tracker of a turn whose time limit passes at `limit`.
    pub fn with_limit(initial: WakeUpPhase, limit: Instant) -> Self {
        Self::of(initial, TurnLimit::At(limit))
    }

    fn of(initial: WakeUpPhase, limit: TurnLimit) -> Self {
        Self {
            phases: Arc::new(TrackedPhases {
                current: AtomicU8::new(encode_phase(initial)),
                limit,
                at_the_limit: OnceLock::new(),
            }),
        }
    }

    pub fn current(&self) -> WakeUpPhase {
        decode_phase(self.phases.current.load(Ordering::SeqCst))
    }

    /// The phase in which the time limit of the turn passed: the current one, when the phase
    /// did not change since. For a reader at or after the limit.
    pub fn at_the_time_limit(&self) -> WakeUpPhase {
        // The current phase first: a change keeps the phase that it leaves before it.
        let current = self.current();
        self.phases.at_the_limit.get().copied().unwrap_or(current)
    }

    /// Keeps `phase` as the one in which the limit passed: the limit stopped the work of this
    /// phase. For a step whose own bound is the limit rounded down, so that it stops a moment
    /// before. The step names its phase, because another call of the body can run beside it.
    pub fn stopped_by_the_limit(&self, phase: WakeUpPhase) {
        self.phases.keep(phase);
    }

    /// Enters `phase` and restores the previous phase when the returned guard drops.
    pub fn enter(&self, phase: WakeUpPhase) -> PhaseGuard {
        let previous = self.phases.change(encode_phase(phase));
        PhaseGuard {
            phases: Arc::clone(&self.phases),
            previous,
        }
    }
}

/// RAII phase restoration guard returned by [`WakeUpPhaseTracker::enter`].
#[derive(Debug)]
pub struct PhaseGuard {
    phases: Arc<TrackedPhases>,
    previous: u8,
}

impl Drop for PhaseGuard {
    fn drop(&mut self) {
        let _left = self.phases.change(self.previous);
    }
}

/// Resolves the exact [`SeatEndCode`] when `WAKE_UP_TIME_LIMIT` fires.
///
/// - If `phase` is inside a Perennial database call ([`WakeUpPhase::PerennialDbCall`]
///   or [`WakeUpPhase::FinalCommit`]), returns [`SeatEndCode::TimeLimitInDatabaseCall`]
///   (`18`, unblamed), also when the call did not end within `cancel_grace`.
/// - If the wake-up body did not stop within `cancel_grace` (`!stopped_in_grace`),
///   returns [`SeatEndCode::StuckChildKilled`] (`14`, blamed).
/// - Otherwise (user code, replay, inline step, or database-step user SQL):
///   - On [`WakeUpSeatKind::Alone`]: [`SeatEndCode::TimeLimitAloneInOwnCode`] (`9`, blamed).
///   - On [`WakeUpSeatKind::Shared`]: [`SeatEndCode::TimeLimitOnSharedSeat`] (`17`, unblamed,
///     routed once solo onto the `ISOLATED` route).
pub const fn resolve_wake_up_time_limit_code(
    seat_kind: WakeUpSeatKind,
    phase: WakeUpPhase,
    stopped_in_grace: bool,
) -> SeatEndCode {
    if phase.is_database_call_phase() {
        return SeatEndCode::TimeLimitInDatabaseCall;
    }
    if !stopped_in_grace {
        return SeatEndCode::StuckChildKilled;
    }
    match seat_kind {
        WakeUpSeatKind::Alone => SeatEndCode::TimeLimitAloneInOwnCode,
        WakeUpSeatKind::Shared => SeatEndCode::TimeLimitOnSharedSeat,
    }
}

// ---------------------------------------------------------------------------
// Body decision, signals, and committer abstraction
// ---------------------------------------------------------------------------

/// What the host does at a clean suspend before its commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SuspendLinger {
    /// Commit the suspend now: the body committed it already, or no awaited
    /// end may arrive within the linger time.
    CommitNow,
    /// The body kept the claim: linger for the wait, then run the body
    /// again in the same wake-up or commit the suspend.
    Linger(LingerWait),
}

/// Outcome returned by one invocation of a wake-up body future. Each
/// `steps_recorded` counts the steps that the whole wake-up recorded so
/// far, across the runs of its body: the host keeps the largest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WakeUpBodyDecision {
    /// The run waits: committed now or after a linger. `ended_how` is 2 with a due
    /// time and 1 without one ([`end_of_waiting_wake_up`]).
    Suspend {
        steps_recorded: i32,
        next_due_at: Option<DateTime<Utc>>,
        linger: SuspendLinger,
    },
    /// Clean re-arm (`ended_how = 2`) for an explicit next due time.
    ReArm {
        steps_recorded: i32,
        next_due_at: DateTime<Utc>,
    },
    /// Clean cooperative yield (`ended_how = 3`) back to immediate waiting.
    Yield { steps_recorded: i32 },
    /// Workflow run reached terminal state inside its own transaction (`ended_how = 4`);
    /// no separate release commit is required.
    WorkflowRunEnded { steps_recorded: i32 },
    /// Workflow run was quarantined inside its own transaction (`ended_how = 5`);
    /// no separate release commit is required.
    QuarantinedWorkflowRun { steps_recorded: i32 },
    /// Durable workflow moved to a new segment (`ended_how = 6`).
    NewSegment { steps_recorded: i32 },
    /// The engine of the body stopped with an error for `cause`, and the run is
    /// due again (`ended_how` 26, 28 or 29; never blamed). The release of the
    /// wake-up gives the delay before the next one.
    EngineStopped {
        cause: EngineStopCause,
        steps_recorded: i32,
    },
}

impl WakeUpBodyDecision {
    /// The seat end of a wake-up that ends with this decision. Pure.
    pub const fn seat_end(&self) -> SeatEndCode {
        match self {
            Self::Suspend { next_due_at, .. } => end_of_waiting_wake_up(*next_due_at),
            Self::ReArm { .. } => SeatEndCode::ReArmed,
            Self::Yield { .. } => SeatEndCode::Yielded,
            Self::WorkflowRunEnded { .. } => SeatEndCode::WorkflowRunEnded,
            Self::QuarantinedWorkflowRun { .. } => SeatEndCode::QuarantinedWorkflowRun,
            Self::NewSegment { .. } => SeatEndCode::NewSegment,
            Self::EngineStopped { cause, .. } => cause.seat_end(),
        }
    }
}

/// Control messages delivered from the worker parent to an active wake-up turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeUpControlSignal {
    /// New inbox/change work arrived for the run. A lingering wake-up runs its
    /// body again; the running body of an inline step reads whether its run
    /// stops.
    LingerWake,
    /// Preempt linger immediately so another due wake-up can use this seat.
    SuspendLingerNow,
    /// Ask the body to stop now, for `cause`.
    Cancel(WakeUpCancelCause),
}

/// Identity and configuration of one begun wake-up turn hosted in a child seat.
#[derive(Debug, Clone)]
pub struct HostedWakeUp {
    pub dispatch: Option<DispatchNumber>,
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
    pub worker_id: i32,
    pub claim_generation: i64,
    pub seat_kind: WakeUpSeatKind,
    /// Where the engine of each run of its body runs.
    pub body_place: WakeUpBodyPlace,
    /// How the child that hosts the turn runs its bodies.
    pub body_hosting: BodyHosting,
    pub policy: WakeUpPolicy,
}

/// Final commit request issued strictly AFTER the body drop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeUpCommitRequest {
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
    pub worker_id: i32,
    pub claim_generation: i64,
    pub ended_how: SeatEndCode,
    /// The steps that the runs of the engine reported, also a run that the host
    /// stopped. The record of a failure (a time limit, an engine that stopped)
    /// does not take it: a run that failed at a database call reports none, so the
    /// server counts the steps ([`StepsRecorded::at_end`]).
    pub steps_recorded: i32,
    pub next_due_at: Option<DateTime<Utc>>,
    pub next_route_id: Option<i32>,
    pub crash_limit: i16,
}

/// Result of one final wake-up commit attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WakeUpCommitOutcome {
    Committed(WakeUpReleaseOutcome),
    /// Body already committed run end / quarantine in its own transaction.
    AlreadyCommittedByBody,
}

/// Failure returned by [`WakeUpCommitter::commit`].
#[derive(Debug, thiserror::Error)]
pub enum WakeUpCommitError {
    /// Connection dropped after sending COMMIT; commit state is ambiguous and
    /// MUST be reconciled via [`WakeUpCommitter::reconcile_outcome_unknown`].
    #[error("ambiguous wake-up commit reply (outcome unknown): {detail}")]
    OutcomeUnknown { detail: String },
    /// Definitive broker error (transient or permanent).
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

/// Async commit + reconnect reconciliation port used by [`WakeUpHost`].
pub trait WakeUpCommitter: Send + Sync {
    fn commit<'a>(
        &'a self,
        request: &'a WakeUpCommitRequest,
    ) -> Pin<Box<dyn Future<Output = Result<WakeUpCommitOutcome, WakeUpCommitError>> + Send + 'a>>;

    fn reconcile_outcome_unknown<'a>(
        &'a self,
        request: &'a WakeUpCommitRequest,
    ) -> Pin<Box<dyn Future<Output = Result<LostReplyResolution, BrokerError>> + Send + 'a>>;
}

/// Live PostgreSQL [`WakeUpCommitter`] backed by a child database [`CorePool`].
#[derive(Clone)]
pub struct PostgresWakeUpCommitter {
    pool: Arc<CorePool>,
    log: StatementLog,
}

impl PostgresWakeUpCommitter {
    pub fn new(pool: Arc<CorePool>, log: StatementLog) -> Self {
        Self { pool, log }
    }

    /// Commits the end of the wake-up that `request` names, with the one
    /// statement of its way to end. A run end, a quarantine and a new segment are
    /// committed by the body already: nothing runs for them.
    async fn commit_end(
        &self,
        request: &WakeUpCommitRequest,
    ) -> Result<WakeUpCommitOutcome, WakeUpCommitError> {
        let released = match request.ended_how {
            SeatEndCode::WorkflowRunEnded
            | SeatEndCode::QuarantinedWorkflowRun
            | SeatEndCode::NewSegment => return Ok(WakeUpCommitOutcome::AlreadyCommittedByBody),
            SeatEndCode::Suspended => self.suspend(request).await,
            SeatEndCode::ReArmed => self.rearm(request).await,
            SeatEndCode::Yielded => self.yield_run(request).await,
            SeatEndCode::DatabaseCallFailed => {
                self.release_after_a_stop(request, EngineStopCause::DatabaseCallFailed)
                    .await
            }
            SeatEndCode::DatabaseStatementRefused => {
                self.release_after_a_stop(request, EngineStopCause::DatabaseStatementRefused)
                    .await
            }
            SeatEndCode::RecordUnreadable => {
                self.release_after_a_stop(request, EngineStopCause::RecordUnreadable)
                    .await
            }
            SeatEndCode::ResultRefusedByValueCodec => {
                self.release_after_a_stop(request, EngineStopCause::ResultRefusedByValueCodec)
                    .await
            }
            SeatEndCode::CrashedAloneInFreshChildProcess
            | SeatEndCode::MemoryLimitAloneInFreshChildProcess
            | SeatEndCode::TimeLimitAloneInOwnCode
            | SeatEndCode::BlockedSharedEventLoop
            | SeatEndCode::StuckChildKilled => self.record_blamed_crash(request).await,
            SeatEndCode::WorkerShutdownDrainBound
            | SeatEndCode::WorkerLost
            | SeatEndCode::NotHeldByWorker
            | SeatEndCode::LostWithSharedChildProcess
            | SeatEndCode::KilledAsNeighbourOfBlockedLoop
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
            | SeatEndCode::InlineStepStoppedByDatabaseFailure => {
                self.record_unblamed_end(request).await
            }
        };
        released
            .map(WakeUpCommitOutcome::Committed)
            .map_err(classify_commit_broker_error)
    }

    /// Suspends the run of `request` until its next due time or a wake.
    async fn suspend(
        &self,
        request: &WakeUpCommitRequest,
    ) -> Result<WakeUpReleaseOutcome, BrokerError> {
        let suspend = SuspendWakeUpRequest {
            workflow_run_id: request.workflow_run_id,
            retention_class_id: request.retention_class_id,
            worker_id: request.worker_id,
            claim_generation: request.claim_generation,
            steps_recorded: request.steps_recorded,
            next_due_at: request.next_due_at,
            next_route_id: request.next_route_id,
        };
        suspend_wake_up(&self.pool, self.log, &suspend).await
    }

    /// Arms the run of `request` again for its due time.
    ///
    /// # Panics
    ///
    /// When the request has no due time: the turn gives every re-arm one
    /// (`WakeUpBodyDecision::ReArm`).
    async fn rearm(
        &self,
        request: &WakeUpCommitRequest,
    ) -> Result<WakeUpReleaseOutcome, BrokerError> {
        let next_due_at = request.next_due_at.unwrap_or_else(|| {
            panic!(
                "the re-arm commit of workflow run {} generation {} has no due time",
                request.workflow_run_id, request.claim_generation
            )
        });
        let rearm = RearmWakeUpRequest {
            workflow_run_id: request.workflow_run_id,
            retention_class_id: request.retention_class_id,
            worker_id: request.worker_id,
            claim_generation: request.claim_generation,
            steps_recorded: request.steps_recorded,
            next_due_at,
            owed_work:
                perennial_core_store::workflow_engine::unbegun_wake_up::OwedWork::MakesTheRunDueNow,
            next_route_id: request.next_route_id,
        };
        rearm_wake_up(&self.pool, self.log, &rearm).await
    }

    /// Yields the run of `request`: another wake-up goes on with it.
    async fn yield_run(
        &self,
        request: &WakeUpCommitRequest,
    ) -> Result<WakeUpReleaseOutcome, BrokerError> {
        let yielded = YieldWakeUpRequest {
            workflow_run_id: request.workflow_run_id,
            retention_class_id: request.retention_class_id,
            worker_id: request.worker_id,
            claim_generation: request.claim_generation,
            steps_recorded: request.steps_recorded,
            next_route_id: request.next_route_id,
        };
        yield_wake_up(&self.pool, self.log, &yielded).await
    }

    /// Releases the wake-up of `request`, whose engine stopped for `cause`: the
    /// run is due again after the delay that the release gives.
    async fn release_after_a_stop(
        &self,
        request: &WakeUpCommitRequest,
        cause: EngineStopCause,
    ) -> Result<WakeUpReleaseOutcome, BrokerError> {
        let failure = WakeUpFailureKind::EngineStopped {
            cause,
            steps_recorded: StepsRecorded::at_end(request.ended_how, request.steps_recorded),
        };
        self.record_failure(request, failure).await
    }

    /// Records the end of `request` as a crash that the run is blamed for.
    async fn record_blamed_crash(
        &self,
        request: &WakeUpCommitRequest,
    ) -> Result<WakeUpReleaseOutcome, BrokerError> {
        let failure = WakeUpFailureKind::BlamedCrash {
            ended_how: request.ended_how,
            exit: None,
            steps_recorded: StepsRecorded::at_end(request.ended_how, request.steps_recorded),
            next_due_at: request.next_due_at,
            next_route_id: request.next_route_id,
        };
        self.record_failure(request, failure).await
    }

    /// Records the end of `request` as one that the run is not blamed for.
    async fn record_unblamed_end(
        &self,
        request: &WakeUpCommitRequest,
    ) -> Result<WakeUpReleaseOutcome, BrokerError> {
        let failure = WakeUpFailureKind::UnblamedSeatEnd {
            ended_how: request.ended_how,
            exit: None,
            steps_recorded: StepsRecorded::at_end(request.ended_how, request.steps_recorded),
            next_due_at: request.next_due_at,
            next_route_id: request.next_route_id,
        };
        self.record_failure(request, failure).await
    }

    /// Records `failure` for the wake-up of `request`: the run is released, or it
    /// is quarantined at its crash limit.
    async fn record_failure(
        &self,
        request: &WakeUpCommitRequest,
        failure: WakeUpFailureKind,
    ) -> Result<WakeUpReleaseOutcome, BrokerError> {
        let record = WakeUpCrashRecordRequest {
            workflow_run_id: request.workflow_run_id,
            retention_class_id: request.retention_class_id,
            worker_id: request.worker_id,
            claim_generation: request.claim_generation,
            crash_limit: request.crash_limit,
            failure,
        };
        record_wake_up_crash_or_quarantine(&self.pool, self.log, &record).await
    }
}

fn classify_commit_broker_error(err: BrokerError) -> WakeUpCommitError {
    match &err {
        BrokerError::Statement(StatementFailure::OutcomeUnknown { .. }) => {
            WakeUpCommitError::OutcomeUnknown {
                detail: err.to_string(),
            }
        }
        BrokerError::Statement(
            StatementFailure::NotSent { .. } | StatementFailure::StatementRefused { .. },
        )
        | BrokerError::InvalidWorkflowNodeStatus
        | BrokerError::Serialization(_)
        | BrokerError::InvalidStatus(_)
        | BrokerError::InvalidExecutionClass(_)
        | BrokerError::ConnectionFailed(_)
        | BrokerError::InvalidConnectionSettings(_)
        | BrokerError::ClientFamilyMismatch { .. }
        | BrokerError::SchemaRefused(_)
        | BrokerError::InstallLock(_)
        | BrokerError::ListenerClosed
        | BrokerError::TerminalizationContract(_)
        | BrokerError::ReadContract(_)
        | BrokerError::ClaimContract(_)
        | BrokerError::EndingCauseMissing { .. }
        | BrokerError::PoolSettings(_)
        | BrokerError::RowDecode(_)
        | BrokerError::EndNotEncoded(_)
        | BrokerError::ProcessRuntime(_) => WakeUpCommitError::Broker(err),
    }
}

impl WakeUpCommitter for PostgresWakeUpCommitter {
    fn commit<'a>(
        &'a self,
        request: &'a WakeUpCommitRequest,
    ) -> Pin<Box<dyn Future<Output = Result<WakeUpCommitOutcome, WakeUpCommitError>> + Send + 'a>>
    {
        Box::pin(self.commit_end(request))
    }

    fn reconcile_outcome_unknown<'a>(
        &'a self,
        request: &'a WakeUpCommitRequest,
    ) -> Pin<Box<dyn Future<Output = Result<LostReplyResolution, BrokerError>> + Send + 'a>> {
        Box::pin(async move {
            reconcile_lost_wake_up_reply(
                &self.pool,
                self.log,
                request.workflow_run_id,
                request.retention_class_id,
                request.worker_id,
                request.claim_generation,
            )
            .await
        })
    }
}

// ---------------------------------------------------------------------------
// WakeUpHost turn execution
// ---------------------------------------------------------------------------

/// Context passed into a wake-up body factory for each turn iteration.
#[derive(Debug, Clone)]
pub struct WakeUpTurnContext {
    pub phase: WakeUpPhaseTracker,
    pub cancel: CancellationToken,
    /// Rings when work came for the run while the body runs.
    pub work_came: WakeUpWorkBell,
    pub wake_up_deadline: Instant,
    /// Until when a suspend of the body may keep the claim.
    pub linger: LingerWindow,
    /// The steps that the earlier runs of the body in this wake-up recorded.
    pub steps_recorded_before: i32,
}

impl WakeUpTurnContext {
    /// Remaining wall-clock budget before `WAKE_UP_TIME_LIMIT` fires.
    pub fn remaining_wake_up_time(&self) -> Duration {
        self.wake_up_deadline
            .saturating_duration_since(now_of_the_timers())
    }
}

/// Complete outcome produced by [`WakeUpHost::run_turn`].
#[derive(Debug, Clone, PartialEq)]
pub enum WakeUpTurnOutcome {
    /// Wake-up ended cleanly or timed out within cancel grace; final commit
    /// ran strictly after body drop.
    Ended {
        frame: WakeUpEndedFrame,
        commit_outcome: Option<WakeUpCommitOutcome>,
        reconciled_after_outcome_unknown: bool,
        linger_wakes_handled: u32,
    },
    /// Wake-up did not stop within `cancel_grace` after its time limit; child
    /// must report stuck so the parent kills the child process
    /// (`SeatEndCode::StuckChildKilled`, `14`).
    Stuck(WakeUpStuckFrame),
    /// The engine panicked outside the body (the body's own panic is caught
    /// in the engine and quarantines the run): a defect of the core. Nothing
    /// was committed for the end; the child must end itself, and the worker
    /// settles the wake-up as an occupant of the exit of the child, with its
    /// exit facts.
    EnginePanicked(WakeUpEnginePanic),
}

/// A panic of the engine of one wake-up outside its body: what failed and
/// why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeUpEnginePanic {
    pub workflow_run_id: Uuid,
    pub claim_generation: i64,
    /// The panic message, or a fixed text for a payload that is not text.
    pub cause: String,
}

/// Error returned if final commit or reconciliation fails with a non-recoverable error.
#[derive(Debug, thiserror::Error)]
pub enum WakeUpHostError {
    #[error("final wake-up commit failed: {0}")]
    CommitFailed(#[from] BrokerError),
    #[error("final wake-up commit remained ambiguous after reconciliation: {detail}")]
    UnreconciledOutcomeUnknown { detail: String },
}

/// Rings when work came for the run of a wake-up while its body runs. A ring
/// that nobody waits for is kept for the next wait; two such rings are one.
#[derive(Debug, Clone, Default)]
pub struct WakeUpWorkBell {
    notify: Arc<tokio::sync::Notify>,
}

impl WakeUpWorkBell {
    pub fn ring(&self) {
        self.notify.notify_one();
    }

    /// Returns at the next ring, or at once for a kept one.
    pub async fn rung(&self) {
        self.notify.notified().await;
    }
}

/// Internal sentinel dropped alongside the body future to prove body drop
/// completed BEFORE final commit begins.
struct BodyDropSentinel {
    dropped: Arc<AtomicBool>,
}

impl Drop for BodyDropSentinel {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

/// Child-side wake-up seat host driving one begun wake-up turn.
pub struct WakeUpHost;

impl WakeUpHost {
    /// Drives one wake-up turn (including optional linger wake-up cycles) on a
    /// child seat, enforcing:
    /// - `WAKE_UP_TIME_LIMIT` phase attribution (`9` / `17` / `18` / `14`),
    /// - strict body drop BEFORE final commit,
    /// - `OutcomeUnknown` reconnect reconciliation.
    pub async fn run_turn<F, Fut>(
        hosted: &HostedWakeUp,
        committer: &dyn WakeUpCommitter,
        control_rx: &mut mpsc::Receiver<WakeUpControlSignal>,
        body_factory: F,
    ) -> Result<WakeUpTurnOutcome, WakeUpHostError>
    where
        F: FnMut(WakeUpTurnContext) -> Fut,
        Fut: Future<Output = WakeUpBodyDecision> + Send + 'static,
    {
        turn::drive_turn(hosted, committer, control_rx, body_factory).await
    }
}

/// Until when a suspend of a wake-up that started at `started` may keep the
/// claim: while the time slice has time left, and only with a linger time
/// above zero. So the wake-up's time limit (above the time slice and the linger
/// time) is never reached by a linger. Pure.
fn linger_window_of(policy: &WakeUpPolicy, started: Instant) -> LingerWindow {
    match policy.wake_up_linger.is_zero() {
        true => LingerWindow::Closed,
        false => LingerWindow::OpenUntil(started + policy.wake_up_time_slice),
    }
}

/// The linger signal of the parent that came while the body ran. A
/// suspend-now outranks a wake: an attempt waits for the seat.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PendingLinger {
    Nothing,
    Wake,
    SuspendNow,
}

impl PendingLinger {
    /// The pending signal after a wake came: a suspend-now stays. Pure.
    const fn with_wake(self) -> Self {
        match self {
            Self::SuspendNow => Self::SuspendNow,
            Self::Nothing | Self::Wake => Self::Wake,
        }
    }
}

/// The facts of a linger after a suspend that kept the claim.
struct LingerStart {
    wait: LingerWait,
    pending: PendingLinger,
    /// The linger time of the wake-up.
    window: Duration,
    /// The time left before the wake-up's time limit.
    remaining: Duration,
}

/// Why the host runs the body again in the same wake-up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RunAgainCause {
    /// The worker routed the wake of an awaited end.
    Woken,
    /// The run's inbox held an item at the suspend.
    InboxHasItems,
}

impl RunAgainCause {
    /// The linger wakes that this cause counts. Pure.
    const fn wakes(self) -> u32 {
        match self {
            Self::Woken => 1,
            Self::InboxHasItems => 0,
        }
    }
}

/// What a suspend that kept the claim does next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LingerEnd {
    RunAgain(RunAgainCause),
    /// Commit the suspend.
    Suspend,
}

/// The linger after a suspend that kept the claim: a wake that came while
/// the body ran, or an inbox item, runs the body again at once; a
/// suspend-now commits at once; otherwise the seat waits up to the linger
/// time (and the time left) for a wake, and never past the next due time of
/// the run. A cancel, a suspend-now, the end of the window or the due time
/// commits the suspend; a closed control channel commits at once (no wake
/// can come).
async fn linger_after_suspend(
    start: LingerStart,
    control_rx: &mut mpsc::Receiver<WakeUpControlSignal>,
    control_open: &mut bool,
) -> LingerEnd {
    let wait_for = start.window.min(start.remaining);
    if wait_for.is_zero() {
        return LingerEnd::Suspend;
    }
    let next_due = match (start.pending, start.wait) {
        (PendingLinger::SuspendNow, _) => return LingerEnd::Suspend,
        (PendingLinger::Wake, _) => return LingerEnd::RunAgain(RunAgainCause::Woken),
        (PendingLinger::Nothing, LingerWait::InboxHasItems) => {
            return LingerEnd::RunAgain(RunAgainCause::InboxHasItems)
        }
        (PendingLinger::Nothing, LingerWait::AwaitedInFlight { next_due }) => next_due,
    };
    if !*control_open {
        return LingerEnd::Suspend;
    }
    let wait_for = match next_due {
        NextDue::NoDueTime => wait_for,
        NextDue::DueIn(left) => wait_for.min(left),
    };
    tokio::select! {
        biased;
        signal = control_rx.recv() => match signal {
            Some(WakeUpControlSignal::LingerWake) => LingerEnd::RunAgain(RunAgainCause::Woken),
            Some(WakeUpControlSignal::SuspendLingerNow | WakeUpControlSignal::Cancel(_)) => {
                LingerEnd::Suspend
            }
            None => {
                *control_open = false;
                LingerEnd::Suspend
            }
        },
        () = tokio::time::sleep(wait_for) => LingerEnd::Suspend,
    }
}

/// How a body that the host cancelled stopped.
enum StoppedBody {
    /// It ended in the time that it had with this end, and its future was
    /// dropped.
    InTime(BodyEnd),
    /// It did not end in that time, or its future was not dropped. The phase is
    /// the one in which the host gave up: it says what held the wake-up.
    Stuck(WakeUpPhase),
}

/// Awaits the cancelled body task for at most `time`, ensuring its future and
/// [`BodyDropSentinel`] have been dropped before returning its end
/// ([`StoppedBody::InTime`]). A task that goes on for longer is aborted.
async fn stop_body_within(
    mut handle: BodyTask,
    body_dropped: &AtomicBool,
    phase: &WakeUpPhaseTracker,
    time: Duration,
) -> StoppedBody {
    let time_passed = tokio::time::sleep(time);
    tokio::pin!(time_passed);

    let ended = tokio::select! {
        biased;
        ended = &mut handle => ended,
        () = &mut time_passed => {
            // Read before the abort: the drop of the body leaves its phase.
            let held_in = phase.current();
            handle.abort();
            // Give tokio a bounded window to poll-abort and drop the task future. A body
            // that had to be aborted is stuck, dropped or not.
            let _dropped_or_not = tokio::time::timeout(Duration::from_millis(50), handle).await;
            return StoppedBody::Stuck(held_in);
        }
    };

    // Cooperative completion: ensure sentinel drop is observed.
    let spin_start = Instant::now();
    while !body_dropped.load(Ordering::SeqCst) {
        if spin_start.elapsed() > Duration::from_millis(50) {
            return StoppedBody::Stuck(phase.current());
        }
        tokio::task::yield_now().await;
    }
    StoppedBody::InTime(ended)
}

/// Executes the final commit and reconciles `OutcomeUnknown` via
/// [`WakeUpCommitter::reconcile_outcome_unknown`].
async fn commit_with_reconciliation(
    committer: &dyn WakeUpCommitter,
    req: &WakeUpCommitRequest,
) -> Result<(Option<WakeUpCommitOutcome>, bool), WakeUpHostError> {
    match committer.commit(req).await {
        Ok(outcome) => Ok((Some(outcome), false)),
        Err(WakeUpCommitError::OutcomeUnknown { detail }) => {
            let resolution = committer.reconcile_outcome_unknown(req).await?;
            match resolution {
                LostReplyResolution::AlreadySettled { .. } => Ok((None, true)),
                LostReplyResolution::StillClaimedAndBegun { .. } => {
                    // Lost commit rolled back: retry once idempotently.
                    match committer.commit(req).await {
                        Ok(outcome) => Ok((Some(outcome), true)),
                        Err(WakeUpCommitError::OutcomeUnknown {
                            detail: retry_detail,
                        }) => Err(WakeUpHostError::UnreconciledOutcomeUnknown {
                            detail: format!("{detail}; retry also ambiguous: {retry_detail}"),
                        }),
                        Err(WakeUpCommitError::Broker(err)) => {
                            Err(WakeUpHostError::CommitFailed(err))
                        }
                    }
                }
                LostReplyResolution::StillClaimedNotBegun { .. }
                | LostReplyResolution::ClaimLostOrReclaimed { .. }
                | LostReplyResolution::RunAbsent
                | LostReplyResolution::MissingLeaf { .. } => Ok((None, true)),
            }
        }
        // The worker writes the end that this process could not write.
        Err(WakeUpCommitError::Broker(err)) => Err(WakeUpHostError::CommitFailed(err)),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use chrono::Utc;
    use tokio::sync::mpsc;
    use uuid::Uuid;

    use super::*;
    use crate::durable::wake_up::{begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest};
    use crate::host::running_body::wake_up_report::{
        WakeUpCancelCause, WakeUpEndedFrame, WakeUpPhase,
    };
    use perennial_core_store::broker::claims::{
        claim_wake_ups, ClaimWakeUpsRequest, WakeUpClaimRouteInput,
    };
    use perennial_core_store::broker::core_rows::StatementLog;
    use perennial_core_store::broker::enqueue_task::NoticeDrain;
    use perennial_core_store::broker::partition_maintenance::ensure_partition_coverage;
    use perennial_core_store::broker::pools::core_pool_for_test_url;
    use perennial_core_store::broker::registries::{
        register_worker, RegistrationRequest, WorkerIdentity, TEST_CLAIM_LEASE, TEST_DEATH_SPAN,
        TEST_SETTLE_SPAN,
    };
    use perennial_core_store::history::commands::CoverageOptions;
    use perennial_core_store::test_support::registries::registration_of;
    use perennial_core_store::test_support::TestDatabase;

    use perennial_core_model::catalog::WorkflowRunState;
    use perennial_core_model::core::declarations::{
        ClusterSettingsDeclaration, QueueDeclaration, RetentionClassDeclaration, RetentionFamily,
        RetentionKind, WorkflowDeclaration, WorkflowForm, WorkflowVersionBody,
        WorkflowVersionDeclaration, TEST_DURABLE_SEGMENT_STEPS,
    };
    use perennial_core_store::workflow_engine::start::{
        prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
    };
    use perennial_core_store::workflow_engine::start_statement::StartWorkflowItemOutcome;
    use perennial_core_store::workflow_engine::start_statement::{start_workflow, StartMode};

    use perennial_core_model::core::reported_work::DispatchNumber;
    use perennial_core_model::core::task::execution::ExecutionMode;

    struct MockCommitter {
        body_dropped_flag: Arc<AtomicBool>,
        observed_body_dropped_at_commit: Arc<AtomicBool>,
        commit_calls: Arc<AtomicUsize>,
        reconcile_calls: Arc<AtomicUsize>,
        fail_first_with_outcome_unknown: bool,
        reconcile_resolution: LostReplyResolution,
    }

    impl WakeUpCommitter for MockCommitter {
        fn commit<'a>(
            &'a self,
            _request: &'a WakeUpCommitRequest,
        ) -> Pin<Box<dyn Future<Output = Result<WakeUpCommitOutcome, WakeUpCommitError>> + Send + 'a>>
        {
            Box::pin(async move {
                let was_dropped = self.body_dropped_flag.load(Ordering::SeqCst);
                self.observed_body_dropped_at_commit
                    .store(was_dropped, Ordering::SeqCst);
                assert!(
                    was_dropped,
                    "INVARIANT VIOLATION: final commit ran BEFORE wake-up body was dropped!"
                );
                let n = self.commit_calls.fetch_add(1, Ordering::SeqCst);
                if self.fail_first_with_outcome_unknown && n == 0 {
                    return Err(WakeUpCommitError::OutcomeUnknown {
                        detail: "simulated connection cut on COMMIT".to_owned(),
                    });
                }
                Ok(WakeUpCommitOutcome::Committed(
                    WakeUpReleaseOutcome::Suspended,
                ))
            })
        }

        fn reconcile_outcome_unknown<'a>(
            &'a self,
            _request: &'a WakeUpCommitRequest,
        ) -> Pin<Box<dyn Future<Output = Result<LostReplyResolution, BrokerError>> + Send + 'a>>
        {
            Box::pin(async move {
                self.reconcile_calls.fetch_add(1, Ordering::SeqCst);
                Ok(self.reconcile_resolution.clone())
            })
        }
    }

    /// A committer that notes in `observed` whether the body was dropped, as
    /// `body_dropped` says, when the commit came. Every commit is answered.
    fn committer_that_notes_the_drop(
        body_dropped: &Arc<AtomicBool>,
        observed: &Arc<AtomicBool>,
    ) -> MockCommitter {
        MockCommitter {
            body_dropped_flag: Arc::clone(body_dropped),
            observed_body_dropped_at_commit: Arc::clone(observed),
            commit_calls: Arc::new(AtomicUsize::new(0)),
            reconcile_calls: Arc::new(AtomicUsize::new(0)),
            fail_first_with_outcome_unknown: false,
            reconcile_resolution: LostReplyResolution::RunAbsent,
        }
    }

    /// The frame of a wake-up that ended, and the linger wakes that it handled.
    fn ended(outcome: WakeUpTurnOutcome) -> (WakeUpEndedFrame, u32) {
        match outcome {
            WakeUpTurnOutcome::Ended {
                frame,
                linger_wakes_handled,
                ..
            } => (frame, linger_wakes_handled),
            other @ (WakeUpTurnOutcome::Stuck(_) | WakeUpTurnOutcome::EnginePanicked(_)) => {
                panic!("expected Ended, got {other:?}")
            }
        }
    }

    struct DropRecorder(Arc<AtomicBool>);
    impl Drop for DropRecorder {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    fn test_hosted(
        seat_kind: WakeUpSeatKind,
        time_limit_ms: u64,
        linger_ms: u64,
        grace_ms: u64,
    ) -> HostedWakeUp {
        HostedWakeUp {
            dispatch: match seat_kind {
                WakeUpSeatKind::Alone => None,
                WakeUpSeatKind::Shared => Some(DispatchNumber::new(1).unwrap()),
            },
            workflow_run_id: Uuid::new_v4(),
            retention_class_id: 1,
            worker_id: 7,
            claim_generation: 42,
            seat_kind,
            body_place: WakeUpBodyPlace::RuntimeTask,
            body_hosting: BodyHosting::RuntimeTasks,
            policy: WakeUpPolicy::new(
                Duration::from_millis(time_limit_ms),
                Duration::from_millis(10),
                Duration::from_millis(linger_ms),
                Duration::from_millis(grace_ms),
                3,
            )
            .unwrap(),
        }
    }

    #[test]
    fn wake_up_time_limit_phase_attribution_matrix_codes_9_17_18_and_14() {
        for own_phase in [
            WakeUpPhase::ReplayOrUserCode,
            WakeUpPhase::InlineStep,
            WakeUpPhase::DatabaseStepUserSql,
        ] {
            assert_eq!(
                resolve_wake_up_time_limit_code(WakeUpSeatKind::Alone, own_phase, true),
                SeatEndCode::TimeLimitAloneInOwnCode
            );
            assert_eq!(
                resolve_wake_up_time_limit_code(WakeUpSeatKind::Alone, own_phase, true)
                    .to_db_code(),
                9
            );
            assert_eq!(
                resolve_wake_up_time_limit_code(WakeUpSeatKind::Shared, own_phase, true),
                SeatEndCode::TimeLimitOnSharedSeat
            );
            assert_eq!(
                resolve_wake_up_time_limit_code(WakeUpSeatKind::Shared, own_phase, true)
                    .to_db_code(),
                17
            );
            assert_eq!(
                resolve_wake_up_time_limit_code(WakeUpSeatKind::Alone, own_phase, false),
                SeatEndCode::StuckChildKilled
            );
            assert_eq!(
                resolve_wake_up_time_limit_code(WakeUpSeatKind::Shared, own_phase, false),
                SeatEndCode::StuckChildKilled
            );
        }

        for db_phase in [WakeUpPhase::PerennialDbCall, WakeUpPhase::FinalCommit] {
            assert_eq!(
                resolve_wake_up_time_limit_code(WakeUpSeatKind::Alone, db_phase, true),
                SeatEndCode::TimeLimitInDatabaseCall
            );
            assert_eq!(
                resolve_wake_up_time_limit_code(WakeUpSeatKind::Shared, db_phase, true),
                SeatEndCode::TimeLimitInDatabaseCall
            );
            assert_eq!(
                resolve_wake_up_time_limit_code(WakeUpSeatKind::Shared, db_phase, true)
                    .to_db_code(),
                18
            );
            assert_eq!(
                resolve_wake_up_time_limit_code(WakeUpSeatKind::Alone, db_phase, false),
                SeatEndCode::TimeLimitInDatabaseCall
            );
        }
    }

    /// A change before the limit keeps nothing, however near the limit is: the phase that
    /// it enters can be the one in which the limit passes. The first change at the limit
    /// keeps the phase that it leaves, and a later one does not take its place.
    #[tokio::test(start_paused = true)]
    async fn a_tracker_keeps_the_phase_that_its_turn_leaves_at_the_limit() {
        let (code, step, call) = (
            WakeUpPhase::ReplayOrUserCode,
            WakeUpPhase::InlineStep,
            WakeUpPhase::PerennialDbCall,
        );
        let a_moment = Duration::from_micros(500);
        let phases = WakeUpPhaseTracker::with_limit(code, now_of_the_timers() + a_moment);
        let in_the_call = phases.enter(call);
        assert_eq!(phases.at_the_time_limit(), call);

        tokio::time::advance(a_moment).await;
        drop(in_the_call);
        assert_eq!((phases.current(), phases.at_the_time_limit()), (code, call));
        let _step = phases.enter(step);
        assert_eq!((phases.current(), phases.at_the_time_limit()), (step, call));
    }

    /// The clock of the timers is 10 s ahead of the clock of the machine, and the limit is
    /// 5 s. The turn reads one clock, so its first change of the phase is not at the limit:
    /// the limit passes in the database call after it.
    #[tokio::test(start_paused = true)]
    async fn a_turn_reads_its_limit_on_the_clock_of_the_timers() {
        tokio::time::advance(Duration::from_secs(10)).await;
        let body_dropped = Arc::new(AtomicBool::new(false));
        let observed = Arc::new(AtomicBool::new(false));
        let committer = committer_that_notes_the_drop(&body_dropped, &observed);
        let hosted = test_hosted(WakeUpSeatKind::Alone, 5_000, 0, 1_000);
        let (_tx, mut rx) = mpsc::channel(4);
        let out = WakeUpHost::run_turn(&hosted, &committer, &mut rx, move |ctx| {
            let recorder = DropRecorder(Arc::clone(&body_dropped));
            async move {
                let _recorder = recorder;
                assert_eq!(ctx.remaining_wake_up_time(), Duration::from_secs(5));
                drop(ctx.phase.enter(WakeUpPhase::InlineStep));
                let _call = ctx.phase.enter(WakeUpPhase::PerennialDbCall);
                ctx.cancel.cancelled().await;
                WakeUpBodyDecision::Yield { steps_recorded: 0 }
            }
        })
        .await
        .expect("the turn ends in its grace");
        let (frame, _linger_wakes) = ended(out);
        assert_eq!(
            frame.ended_how,
            SeatEndCode::TimeLimitInDatabaseCall.to_db_code()
        );
    }

    /// The timer of the host comes after the change of the phase: the body holds the one
    /// thread of this runtime past the limit, changes its phase, and only then waits. The
    /// end of the wake-up says in which phase the limit passed.
    #[tokio::test]
    async fn a_time_limit_has_the_cause_of_its_moment_when_the_host_wakes_later() {
        for (seat_kind, at_the_limit, after_it, expected_code) in [
            (
                WakeUpSeatKind::Shared,
                WakeUpPhase::InlineStep,
                WakeUpPhase::PerennialDbCall,
                SeatEndCode::TimeLimitOnSharedSeat,
            ),
            (
                WakeUpSeatKind::Alone,
                WakeUpPhase::DatabaseStepUserSql,
                WakeUpPhase::PerennialDbCall,
                SeatEndCode::TimeLimitAloneInOwnCode,
            ),
            (
                WakeUpSeatKind::Alone,
                WakeUpPhase::PerennialDbCall,
                WakeUpPhase::ReplayOrUserCode,
                SeatEndCode::TimeLimitInDatabaseCall,
            ),
        ] {
            let body_dropped = Arc::new(AtomicBool::new(false));
            let observed = Arc::new(AtomicBool::new(false));
            let committer = committer_that_notes_the_drop(&body_dropped, &observed);
            let hosted = test_hosted(seat_kind, 40, 0, 1_000);
            let (_tx, mut rx) = mpsc::channel(4);
            let out = WakeUpHost::run_turn(&hosted, &committer, &mut rx, move |ctx| {
                let recorder = DropRecorder(Arc::clone(&body_dropped));
                async move {
                    let _recorder = recorder;
                    {
                        let _at_the_limit = ctx.phase.enter(at_the_limit);
                        let left = ctx
                            .wake_up_deadline
                            .saturating_duration_since(Instant::now());
                        std::thread::sleep(left + Duration::from_millis(5));
                    }
                    let _after_it = ctx.phase.enter(after_it);
                    ctx.cancel.cancelled().await;
                    WakeUpBodyDecision::Yield { steps_recorded: 0 }
                }
            })
            .await
            .expect("the turn ends in its grace");
            let (frame, _linger_wakes) = ended(out);
            assert_eq!(
                (frame.ended_how, frame.phase_at_end),
                (expected_code.to_db_code(), at_the_limit),
                "{at_the_limit:?}, then {after_it:?}"
            );
        }
    }

    /// A panic of the engine outside the body (the body's own panic is
    /// caught in the engine) commits no end of the wake-up and gives the
    /// panic to the child, which ends itself: the worker settles the
    /// wake-up by the exit of the child, with its exit facts, never as code
    /// 8 with no exit facts. The panic is raised with `resume_unwind`, which
    /// runs no panic hook, so the test prints nothing.
    #[tokio::test]
    async fn a_panic_of_the_engine_commits_no_end_and_asks_the_child_to_end() {
        let commit_calls = Arc::new(AtomicUsize::new(0));
        let committer = MockCommitter {
            body_dropped_flag: Arc::new(AtomicBool::new(false)),
            observed_body_dropped_at_commit: Arc::new(AtomicBool::new(false)),
            commit_calls: Arc::clone(&commit_calls),
            reconcile_calls: Arc::new(AtomicUsize::new(0)),
            fail_first_with_outcome_unknown: false,
            reconcile_resolution: LostReplyResolution::RunAbsent,
        };
        let hosted = test_hosted(WakeUpSeatKind::Alone, 5_000, 0, 100);
        let (_tx, mut rx) = mpsc::channel(4);

        let out = WakeUpHost::run_turn(&hosted, &committer, &mut rx, |_ctx| async {
            if std::hint::black_box(true) {
                std::panic::resume_unwind(Box::new("the engine failed the wake-up"));
            }
            WakeUpBodyDecision::Yield { steps_recorded: 0 }
        })
        .await
        .expect("a panic of the engine is an outcome, not a commit failure");

        assert_eq!(
            out,
            WakeUpTurnOutcome::EnginePanicked(WakeUpEnginePanic {
                workflow_run_id: hosted.workflow_run_id,
                claim_generation: 42,
                cause: "the engine failed the wake-up".to_owned(),
            })
        );
        assert_eq!(
            commit_calls.load(Ordering::SeqCst),
            0,
            "no end is committed"
        );
    }

    /// A turn whose time limit of 40 ms fires while its body is in `phase`: the body
    /// drops before the commit, and the wake-up ends with `expected_code`.
    async fn assert_time_limit_drops_the_body_before_the_commit(
        seat_kind: WakeUpSeatKind,
        phase: WakeUpPhase,
        expected_code: SeatEndCode,
    ) {
        let body_dropped = Arc::new(AtomicBool::new(false));
        let observed = Arc::new(AtomicBool::new(false));
        let committer = committer_that_notes_the_drop(&body_dropped, &observed);
        let hosted = test_hosted(seat_kind, 40, 0, 150);
        let (_tx, mut rx) = mpsc::channel(4);
        let bd = Arc::clone(&body_dropped);

        let out = WakeUpHost::run_turn(&hosted, &committer, &mut rx, move |ctx| {
            let recorder = DropRecorder(Arc::clone(&bd));
            async move {
                let _recorder = recorder;
                let _guard = ctx.phase.enter(phase);
                // Wait until cancel fires cooperatively.
                ctx.cancel.cancelled().await;
                WakeUpBodyDecision::Suspend {
                    steps_recorded: 0,
                    next_due_at: None,
                    linger: SuspendLinger::CommitNow,
                }
            }
        })
        .await
        .expect("time limit turn ends cleanly within grace");

        assert!(
            observed.load(Ordering::SeqCst),
            "body must drop before commit for {seat_kind:?} {phase:?}"
        );
        let (frame, _linger_wakes) = ended(out);
        assert_eq!(frame.ended_how, expected_code.to_db_code());
        assert_eq!(frame.phase_at_end, phase);
        assert!(frame.body_dropped_before_commit);
    }

    #[tokio::test]
    async fn body_is_strictly_dropped_before_final_commit_on_clean_suspend_and_time_limit() {
        // 1. Clean suspend path.
        let body_dropped = Arc::new(AtomicBool::new(false));
        let observed = Arc::new(AtomicBool::new(false));
        let committer = committer_that_notes_the_drop(&body_dropped, &observed);
        let hosted = test_hosted(WakeUpSeatKind::Alone, 500, 0, 100);
        let (_tx, mut rx) = mpsc::channel(4);
        let bd = Arc::clone(&body_dropped);

        let out = WakeUpHost::run_turn(&hosted, &committer, &mut rx, move |_ctx| {
            let recorder = DropRecorder(Arc::clone(&bd));
            async move {
                let _recorder = recorder;
                WakeUpBodyDecision::Suspend {
                    steps_recorded: 2,
                    next_due_at: None,
                    linger: SuspendLinger::CommitNow,
                }
            }
        })
        .await
        .expect("clean suspend succeeds");

        assert!(observed.load(Ordering::SeqCst));
        let (frame, _linger_wakes) = ended(out);
        assert_eq!(frame.ended_how, SeatEndCode::Suspended.to_db_code());
        assert!(frame.body_dropped_before_commit);
        assert_eq!(frame.steps_recorded, 2);

        // 2. Time limit firing in ReplayOrUserCode on Alone -> code 9, Shared -> code 17,
        //    and inside PerennialDbCall -> code 18; in ALL cases body drops strictly before commit!
        for (seat_kind, phase, expected_code) in [
            (
                WakeUpSeatKind::Alone,
                WakeUpPhase::ReplayOrUserCode,
                SeatEndCode::TimeLimitAloneInOwnCode,
            ),
            (
                WakeUpSeatKind::Shared,
                WakeUpPhase::InlineStep,
                SeatEndCode::TimeLimitOnSharedSeat,
            ),
            (
                WakeUpSeatKind::Alone,
                WakeUpPhase::PerennialDbCall,
                SeatEndCode::TimeLimitInDatabaseCall,
            ),
        ] {
            assert_time_limit_drops_the_body_before_the_commit(seat_kind, phase, expected_code)
                .await;
        }
    }

    /// The seat end of a wake-up that a failed database call ended, for a cause
    /// that may clear.
    const DATABASE_FAILURE: SeatEndCode = SeatEndCode::DatabaseCallFailed;

    /// Who stops the body of [`stopped_turn`].
    #[derive(Debug, Clone, Copy)]
    enum StoppedBy {
        /// The worker cancels the wake-up; its time limit is far away.
        Worker,
        TimeLimit,
    }

    /// Runs a turn whose body is stopped by `by` and then ends by `end`. Gives
    /// the outcome of the turn and the count of its final commits.
    async fn stopped_turn(
        by: StoppedBy,
        end: fn() -> WakeUpBodyDecision,
    ) -> (WakeUpTurnOutcome, usize) {
        let body_dropped = Arc::new(AtomicBool::new(false));
        let commit_calls = Arc::new(AtomicUsize::new(0));
        let committer = MockCommitter {
            body_dropped_flag: Arc::clone(&body_dropped),
            observed_body_dropped_at_commit: Arc::new(AtomicBool::new(false)),
            commit_calls: Arc::clone(&commit_calls),
            reconcile_calls: Arc::new(AtomicUsize::new(0)),
            fail_first_with_outcome_unknown: false,
            reconcile_resolution: LostReplyResolution::RunAbsent,
        };
        let time_limit_ms = match by {
            StoppedBy::Worker => 30_000,
            StoppedBy::TimeLimit => 40,
        };
        let hosted = test_hosted(WakeUpSeatKind::Alone, time_limit_ms, 0, 5_000);
        let (worker, mut control) = mpsc::channel(1);
        let outcome = WakeUpHost::run_turn(&hosted, &committer, &mut control, move |ctx| {
            let recorder = DropRecorder(Arc::clone(&body_dropped));
            let worker = worker.clone();
            async move {
                let _recorder = recorder;
                match by {
                    StoppedBy::Worker => worker
                        .send(WakeUpControlSignal::Cancel(WakeUpCancelCause::WorkerStop))
                        .await
                        .expect("the host reads its control channel"),
                    StoppedBy::TimeLimit => {}
                }
                ctx.cancel.cancelled().await;
                end()
            }
        })
        .await
        .expect("the turn has an outcome");
        (outcome, commit_calls.load(Ordering::SeqCst))
    }

    /// The seat end and the recorded steps of a wake-up that `outcome` ended.
    fn end_and_steps(outcome: &WakeUpTurnOutcome) -> Option<(i16, i32)> {
        match outcome {
            WakeUpTurnOutcome::Ended { frame, .. } => Some((frame.ended_how, frame.steps_recorded)),
            WakeUpTurnOutcome::Stuck(_) | WakeUpTurnOutcome::EnginePanicked(_) => None,
        }
    }

    /// A wake-up that is stopped while its body runs, and the seat end that it
    /// gets.
    struct StoppedCase {
        by: StoppedBy,
        /// What the body gives after its cancel.
        end: fn() -> WakeUpBodyDecision,
        seat_end: SeatEndCode,
    }

    /// A stopped wake-up ends by how its body stopped. The worker's cancel is
    /// a clean yield after a decision of the body, and the database failure
    /// that the body met at its stop; a panic of the engine commits no end.
    /// The time limit keeps its own code. The steps that the body recorded
    /// before the stop count in each end.
    #[tokio::test]
    async fn a_stopped_wake_up_ends_by_how_its_body_stopped() {
        let yields = || WakeUpBodyDecision::Yield { steps_recorded: 4 };
        let fails = || WakeUpBodyDecision::EngineStopped {
            cause: EngineStopCause::DatabaseCallFailed,
            steps_recorded: 4,
        };
        let is_refused = || WakeUpBodyDecision::EngineStopped {
            cause: EngineStopCause::DatabaseStatementRefused,
            steps_recorded: 4,
        };
        let cases = [
            StoppedCase {
                by: StoppedBy::Worker,
                end: yields,
                seat_end: SeatEndCode::Yielded,
            },
            StoppedCase {
                by: StoppedBy::Worker,
                end: fails,
                seat_end: DATABASE_FAILURE,
            },
            StoppedCase {
                by: StoppedBy::Worker,
                end: is_refused,
                seat_end: SeatEndCode::DatabaseStatementRefused,
            },
            StoppedCase {
                by: StoppedBy::TimeLimit,
                end: yields,
                seat_end: SeatEndCode::TimeLimitAloneInOwnCode,
            },
        ];
        for StoppedCase { by, end, seat_end } in cases {
            let (outcome, commits) = stopped_turn(by, end).await;
            assert_eq!(
                end_and_steps(&outcome),
                Some((seat_end.to_db_code(), 4)),
                "{by:?} {seat_end:?}"
            );
            assert_eq!(commits, 1, "{by:?} {seat_end:?}");
        }

        let (outcome, commits) = stopped_turn(StoppedBy::Worker, || {
            std::panic::resume_unwind(Box::new("the engine failed at its stop"))
        })
        .await;
        assert!(
            matches!(&outcome, WakeUpTurnOutcome::EnginePanicked(panicked)
                if panicked.cause == "the engine failed at its stop"),
            "{outcome:?}"
        );
        assert_eq!(commits, 0, "a panic of the engine commits no end");
    }

    /// Runs a turn of `hosted` that the worker cancels while its body runs. The
    /// body goes on for `goes_on` after the cancel, and then yields.
    async fn turn_whose_body_goes_on(
        hosted: &HostedWakeUp,
        goes_on: Duration,
    ) -> WakeUpTurnOutcome {
        let body_dropped = Arc::new(AtomicBool::new(false));
        let committer = MockCommitter {
            body_dropped_flag: Arc::clone(&body_dropped),
            observed_body_dropped_at_commit: Arc::new(AtomicBool::new(false)),
            commit_calls: Arc::new(AtomicUsize::new(0)),
            reconcile_calls: Arc::new(AtomicUsize::new(0)),
            fail_first_with_outcome_unknown: false,
            reconcile_resolution: LostReplyResolution::RunAbsent,
        };
        let (worker, mut control) = mpsc::channel(1);
        WakeUpHost::run_turn(hosted, &committer, &mut control, move |ctx| {
            let recorder = DropRecorder(Arc::clone(&body_dropped));
            let worker = worker.clone();
            async move {
                let _recorder = recorder;
                worker
                    .send(WakeUpControlSignal::Cancel(WakeUpCancelCause::WorkerStop))
                    .await
                    .expect("the host reads its control channel");
                ctx.cancel.cancelled().await;
                tokio::time::sleep(goes_on).await;
                WakeUpBodyDecision::Yield { steps_recorded: 4 }
            }
        })
        .await
        .expect("the turn has an outcome")
    }

    /// A host that stops its body, at a cancel of the worker or at the time limit,
    /// takes no control signal more: a signal that comes in the cancel grace finds the
    /// channel closed, and no queue that fills up.
    #[tokio::test]
    async fn a_wake_up_that_stops_its_body_takes_no_signal_more() {
        for by in [StoppedBy::Worker, StoppedBy::TimeLimit] {
            let time_limit_ms = match by {
                StoppedBy::Worker => 30_000,
                StoppedBy::TimeLimit => 40,
            };
            let hosted = test_hosted(WakeUpSeatKind::Alone, time_limit_ms, 0, 5_000);
            let body_dropped = Arc::new(AtomicBool::new(false));
            let committer = MockCommitter {
                body_dropped_flag: Arc::clone(&body_dropped),
                observed_body_dropped_at_commit: Arc::new(AtomicBool::new(false)),
                commit_calls: Arc::new(AtomicUsize::new(0)),
                reconcile_calls: Arc::new(AtomicUsize::new(0)),
                fail_first_with_outcome_unknown: false,
                reconcile_resolution: LostReplyResolution::RunAbsent,
            };
            let (worker, mut control) = mpsc::channel(1);
            let (seen, mut after_the_stop) = mpsc::unbounded_channel();
            let _outcome = WakeUpHost::run_turn(&hosted, &committer, &mut control, move |ctx| {
                let recorder = DropRecorder(Arc::clone(&body_dropped));
                let (worker, seen) = (worker.clone(), seen.clone());
                async move {
                    let _recorder = recorder;
                    if let StoppedBy::Worker = by {
                        worker
                            .send(WakeUpControlSignal::Cancel(WakeUpCancelCause::WorkerStop))
                            .await
                            .expect("the host reads its control channel");
                    }
                    ctx.cancel.cancelled().await;
                    seen.send(worker.try_send(WakeUpControlSignal::SuspendLingerNow))
                        .expect("the test reads");
                    WakeUpBodyDecision::Yield { steps_recorded: 0 }
                }
            })
            .await
            .expect("the turn has an outcome");
            assert!(
                matches!(
                    after_the_stop.try_recv(),
                    Ok(Err(mpsc::error::TrySendError::Closed(_)))
                ),
                "a signal in the cancel grace"
            );
        }
    }

    /// A body goes on for longer than its cancel grace after the cancel of a
    /// worker that stops: the host reports nothing stuck, and the wake-up ends
    /// as a clean yield when the body ended.
    #[tokio::test]
    async fn a_body_that_goes_on_after_a_worker_stop_is_not_stuck() {
        let hosted = test_hosted(WakeUpSeatKind::Alone, 30_000, 0, 50);
        let outcome = turn_whose_body_goes_on(&hosted, Duration::from_millis(500)).await;
        assert_eq!(
            end_and_steps(&outcome),
            Some((SeatEndCode::Yielded.to_db_code(), 4)),
            "{outcome:?}"
        );
    }

    /// A body that does not end after the cancel of a worker is stuck when a
    /// body that nobody cancelled is: at the end of the cancel grace after the
    /// time limit of its wake-up.
    #[tokio::test]
    async fn a_worker_stop_makes_no_body_stuck_before_its_time_limit_and_grace() {
        const TIME_LIMIT_MS: u64 = 400;
        const GRACE_MS: u64 = 50;
        let hosted = test_hosted(WakeUpSeatKind::Alone, TIME_LIMIT_MS, 0, GRACE_MS);
        let started = Instant::now();
        let outcome = turn_whose_body_goes_on(&hosted, Duration::from_secs(60)).await;
        let stuck_after = started.elapsed();
        assert!(
            matches!(outcome, WakeUpTurnOutcome::Stuck(_)),
            "{outcome:?}"
        );
        assert!(
            stuck_after >= Duration::from_millis(TIME_LIMIT_MS + GRACE_MS),
            "{stuck_after:?}"
        );
    }

    #[tokio::test]
    async fn linger_wake_runs_second_turn_and_suspend_linger_now_preempts_cleanly() {
        let body_dropped = Arc::new(AtomicBool::new(false));
        let observed = Arc::new(AtomicBool::new(false));
        let committer = committer_that_notes_the_drop(&body_dropped, &observed);
        let hosted = test_hosted(WakeUpSeatKind::Shared, 2_000, 500, 100);
        let (tx, mut rx) = mpsc::channel(4);

        let driver = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(25)).await;
            tx.send(WakeUpControlSignal::LingerWake).await.unwrap();
            tokio::time::sleep(Duration::from_millis(25)).await;
            tx.send(WakeUpControlSignal::SuspendLingerNow)
                .await
                .unwrap();
        });

        let bd = Arc::clone(&body_dropped);
        let out = WakeUpHost::run_turn(&hosted, &committer, &mut rx, move |ctx| {
            let recorder = DropRecorder(Arc::clone(&bd));
            async move {
                let _recorder = recorder;
                WakeUpBodyDecision::Suspend {
                    steps_recorded: ctx.steps_recorded_before + 1,
                    next_due_at: None,
                    linger: SuspendLinger::Linger(LingerWait::AwaitedInFlight {
                        next_due: NextDue::NoDueTime,
                    }),
                }
            }
        })
        .await
        .expect("linger cycle completes");
        driver.await.unwrap();

        let (frame, linger_wakes_handled) = ended(out);
        assert_eq!(linger_wakes_handled, 1);
        // Each run counts the steps of the whole wake-up: 1, then 2.
        assert_eq!(frame.steps_recorded, 2);
        assert!(frame.body_dropped_before_commit);
        assert!(observed.load(Ordering::SeqCst));
    }

    /// A linger wake that comes while the body runs is kept: the body that
    /// then suspends with its claim runs again at once, with no wait for
    /// the linger time; an inbox item at the suspend does the same.
    #[tokio::test]
    async fn a_wake_that_comes_while_the_body_runs_runs_the_body_again_at_once() {
        let body_dropped = Arc::new(AtomicBool::new(false));
        let committer = MockCommitter {
            body_dropped_flag: Arc::clone(&body_dropped),
            observed_body_dropped_at_commit: Arc::new(AtomicBool::new(false)),
            commit_calls: Arc::new(AtomicUsize::new(0)),
            reconcile_calls: Arc::new(AtomicUsize::new(0)),
            fail_first_with_outcome_unknown: false,
            reconcile_resolution: LostReplyResolution::RunAbsent,
        };
        // A linger time far above the test's bound: a wait for it would fail.
        let hosted = test_hosted(WakeUpSeatKind::Alone, 30_000, 20_000, 100);
        let (tx, mut rx) = mpsc::channel(4);
        let started = Instant::now();
        // How many times the host ran the body before this run.
        let mut runs_before: u32 = 0;
        let out = WakeUpHost::run_turn(&hosted, &committer, &mut rx, move |_ctx| {
            let tx = tx.clone();
            let recorder = DropRecorder(Arc::clone(&body_dropped));
            let run = runs_before;
            runs_before = runs_before.saturating_add(1);
            async move {
                let _recorder = recorder;
                match run {
                    0 => {
                        tx.send(WakeUpControlSignal::LingerWake).await.unwrap();
                        WakeUpBodyDecision::Suspend {
                            steps_recorded: 1,
                            next_due_at: None,
                            linger: SuspendLinger::Linger(LingerWait::AwaitedInFlight {
                                next_due: NextDue::NoDueTime,
                            }),
                        }
                    }
                    1 => WakeUpBodyDecision::Suspend {
                        steps_recorded: 2,
                        next_due_at: None,
                        linger: SuspendLinger::Linger(LingerWait::InboxHasItems),
                    },
                    _ => WakeUpBodyDecision::WorkflowRunEnded { steps_recorded: 3 },
                }
            }
        })
        .await
        .expect("the wake-up ends");
        assert!(started.elapsed() < Duration::from_secs(5), "no linger wait");
        let (frame, linger_wakes_handled) = ended(out);
        assert_eq!(linger_wakes_handled, 1);
        assert_eq!(frame.ended_how, SeatEndCode::WorkflowRunEnded.to_db_code());
        assert_eq!(frame.steps_recorded, 3);
    }

    /// The linger time of the due time tests.
    const LINGER_TIME: Duration = Duration::from_secs(20);

    /// How a linger of [`LINGER_TIME`] for a run that is due at `next_due`
    /// ends, and after what time of the paused clock. `wake_after`: when a
    /// wake comes, or none.
    async fn lingered(next_due: NextDue, wake_after: Option<Duration>) -> (LingerEnd, Duration) {
        let (control_tx, mut control_rx) = mpsc::channel(1);
        let mut control_open = true;
        let started = tokio::time::Instant::now();
        let waker = async {
            if let Some(after) = wake_after {
                tokio::time::sleep(after).await;
                control_tx
                    .send(WakeUpControlSignal::LingerWake)
                    .await
                    .expect("the linger reads its signals");
            }
            // The channel stays open: only a wake or a time ends the linger.
            std::future::pending::<()>().await;
        };
        let linger = linger_after_suspend(
            LingerStart {
                wait: LingerWait::AwaitedInFlight { next_due },
                pending: PendingLinger::Nothing,
                window: LINGER_TIME,
                remaining: 3 * LINGER_TIME,
            },
            &mut control_rx,
            &mut control_open,
        );
        tokio::select! {
            end = linger => (end, started.elapsed()),
            () = waker => unreachable!("the waker never returns"),
        }
    }

    /// A linger with no wake commits the suspend at the next due time of the
    /// run when that comes before the end of the linger time, at once when
    /// the run is due already, and else at the end of the linger time.
    #[tokio::test(start_paused = true)]
    async fn a_linger_ends_at_the_next_due_time_of_the_run_or_at_its_linger_time() {
        let seconds = Duration::from_secs;
        for (next_due, ends_after) in [
            (NextDue::DueIn(seconds(3)), seconds(3)),
            (NextDue::DueIn(seconds(30)), LINGER_TIME),
            (NextDue::NoDueTime, LINGER_TIME),
            (NextDue::DueIn(Duration::ZERO), Duration::ZERO),
        ] {
            let (end, took) = lingered(next_due, None).await;
            assert_eq!(end, LingerEnd::Suspend, "{next_due:?}");
            // The timer of the paused clock counts whole milliseconds.
            assert!(
                (ends_after..=ends_after + Duration::from_millis(1)).contains(&took),
                "{next_due:?}: ended after {took:?}, not after {ends_after:?}"
            );
        }
    }

    /// A wake that comes before the next due time runs the body again in the
    /// same wake-up.
    #[tokio::test(start_paused = true)]
    async fn a_wake_before_the_next_due_time_runs_the_body_again() {
        let (end, took) = lingered(
            NextDue::DueIn(Duration::from_secs(3)),
            Some(Duration::from_secs(1)),
        )
        .await;
        assert_eq!(end, LingerEnd::RunAgain(RunAgainCause::Woken));
        assert!(took < Duration::from_secs(3), "woken after {took:?}");
    }

    /// A suspend may keep the claim only while the time slice has time left
    /// and the linger time is above zero.
    #[test]
    fn the_linger_window_is_open_only_within_the_time_slice() {
        let policy = |linger_ms: u64| {
            WakeUpPolicy::new(
                Duration::from_millis(30_000),
                Duration::from_millis(10_000),
                Duration::from_millis(linger_ms),
                Duration::from_millis(1_000),
                3,
            )
            .unwrap()
        };
        let started = Instant::now();
        let window = linger_window_of(&policy(2_000), started);
        assert!(window.is_open_at(started + Duration::from_secs(1)));
        assert!(!window.is_open_at(started + Duration::from_secs(10)));
        let no_linger = linger_window_of(&policy(0), started);
        assert_eq!(no_linger, LingerWindow::Closed);
        assert!(!no_linger.is_open_at(started));
    }

    /// What a turn did whose first commit lost its reply.
    struct TurnAfterLostReply {
        outcome: WakeUpTurnOutcome,
        commits: usize,
        reconciles: usize,
    }

    /// A turn whose body suspends and whose first commit loses its reply. The
    /// reconcile then answers `resolution`.
    async fn turn_after_a_lost_reply(resolution: LostReplyResolution) -> TurnAfterLostReply {
        let body_dropped = Arc::new(AtomicBool::new(false));
        let committer = MockCommitter {
            fail_first_with_outcome_unknown: true,
            reconcile_resolution: resolution,
            ..committer_that_notes_the_drop(&body_dropped, &Arc::new(AtomicBool::new(false)))
        };
        let hosted = test_hosted(WakeUpSeatKind::Alone, 500, 0, 100);
        let (_tx, mut rx) = mpsc::channel(4);
        let outcome = WakeUpHost::run_turn(&hosted, &committer, &mut rx, move |_ctx| {
            let recorder = DropRecorder(Arc::clone(&body_dropped));
            async move {
                let _recorder = recorder;
                WakeUpBodyDecision::Suspend {
                    steps_recorded: 1,
                    next_due_at: None,
                    linger: SuspendLinger::CommitNow,
                }
            }
        })
        .await
        .expect("the lost reply is reconciled");
        TurnAfterLostReply {
            outcome,
            commits: committer.commit_calls.load(Ordering::SeqCst),
            reconciles: committer.reconcile_calls.load(Ordering::SeqCst),
        }
    }

    #[tokio::test]
    async fn outcome_unknown_reconciles_already_settled_and_retries_rolled_back_commit() {
        // Case A: OutcomeUnknown where DB already settled -> 1 commit, 1 reconcile, no duplicate retry.
        let settled = turn_after_a_lost_reply(LostReplyResolution::AlreadySettled {
            wake_up_ended_how: Some(SeatEndCode::Suspended),
            run_state: WorkflowRunState::Active,
            run_ended_at: None,
        })
        .await;
        assert_eq!((settled.commits, settled.reconciles), (1, 1));
        assert!(matches!(
            settled.outcome,
            WakeUpTurnOutcome::Ended {
                reconciled_after_outcome_unknown: true,
                commit_outcome: None,
                ..
            }
        ));

        // Case B: OutcomeUnknown where DB rolled back -> 2 commits (idempotent retry), 1 reconcile.
        let rolled_back = turn_after_a_lost_reply(LostReplyResolution::StillClaimedAndBegun {
            began_at: Utc::now(),
            run_state: WorkflowRunState::Active,
        })
        .await;
        assert_eq!((rolled_back.commits, rolled_back.reconciles), (2, 1));
        assert!(matches!(
            rolled_back.outcome,
            WakeUpTurnOutcome::Ended {
                reconciled_after_outcome_unknown: true,
                commit_outcome: Some(WakeUpCommitOutcome::Committed(
                    WakeUpReleaseOutcome::Suspended
                )),
                ..
            }
        ));
    }

    /// The registration of a worker that serves version 1 of the durable function
    /// `host.wf`, whose runs have the retention class `class`.
    fn registration_of_host_wf(class: RetentionClassDeclaration) -> RegistrationRequest {
        RegistrationRequest {
            worker: WorkerIdentity {
                pid: 5501,
                hostname: "host-e2e".to_owned(),
                process_name: "wu-host-e2e".to_owned(),
                capabilities: vec![1],
                death_span: TEST_DEATH_SPAN,
                settle_span: TEST_SETTLE_SPAN,
                claim_lease: TEST_CLAIM_LEASE,
                configuration:
                    perennial_core_store::broker::registries::StartedConfiguration::NoProfile,
            },
            prefetch_buffer: 0,
            retention_classes: vec![class],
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
                name: "host.wf".to_owned(),
                form: WorkflowForm::DurableFunction,
                signals: vec![],
                published_value_names: vec![],
            }],
            workflow_versions: vec![WorkflowVersionDeclaration {
                workflow_name: "host.wf".to_owned(),
                body: WorkflowVersionBody::DurableFunction {
                    segment_limit: TEST_DURABLE_SEGMENT_STEPS,
                    observed_definitions: vec![],
                    sent_definitions: vec![],
                },
                version: 1,
                wake_up_queue: "default".to_owned(),
                wake_up_priority: 50,
                execution_mode: ExecutionMode::Isolated,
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
        }
    }

    /// The registered ids of `host.wf` that a start and a claim of it name.
    struct HostWf {
        worker_id: i32,
        retention_class_id: i16,
        version_id: i32,
        queue_id: i16,
        route_id: i32,
    }

    /// Registers a worker that serves `host.wf` in `db` and opens the partitions.
    /// Answers the registered ids and the pool of the worker.
    async fn registered_host_wf(db: &TestDatabase) -> (HostWf, Arc<CorePool>) {
        let mut reg_client = perennial_core_store::test_support::connect(db.url()).await;
        let rc = RetentionClassDeclaration {
            family: RetentionFamily::Workflow,
            kind: RetentionKind::Period { days: 14 },
        };
        let ids = register_worker(&mut reg_client, &registration_of_host_wf(rc))
            .await
            .unwrap();

        let pool = Arc::new(core_pool_for_test_url(db.url()));
        ensure_partition_coverage(&pool, StatementLog::Off, &CoverageOptions::default())
            .await
            .unwrap();
        let v_id = ids.workflow_versions[&("host.wf".to_owned(), 1)];
        let route_id: i32 = db
            .client()
            .query_one(
                "SELECT route_id FROM perennial.perennial_claim_routes \
                 WHERE kind = 2 AND workflow_version_id = $1 AND execution_mode = 1",
                &[&v_id],
            )
            .await
            .unwrap()
            .get(0);
        let wf = HostWf {
            worker_id: ids.worker_id,
            retention_class_id: ids.retention_classes[&rc],
            version_id: v_id,
            queue_id: ids.queues["default"],
            route_id,
        };
        (wf, pool)
    }

    /// Starts one run of `host.wf`. Answers the id of the run.
    async fn start_host_wf(pool: &CorePool, wf: &HostWf) -> Uuid {
        let item =
            WorkflowStartItem::new("host.wf", Some(1), wf.retention_class_id, b"{}".to_vec());
        let prepared =
            prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).unwrap();
        let started = start_workflow(
            pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            StartMode::Fresh,
        )
        .await
        .unwrap();
        match started.item {
            StartWorkflowItemOutcome::Started {
                workflow_run_id, ..
            } => workflow_run_id,
            other @ StartWorkflowItemOutcome::Replayed { .. } => {
                panic!("expected Started, got {other:?}")
            }
        }
    }

    /// Claims the wake-up of the one run of `host.wf` and begins it. Answers the
    /// claim generation.
    async fn claim_and_begin(pool: &CorePool, wf: &HostWf) -> i64 {
        let claimed = claim_wake_ups(
            pool,
            StatementLog::Off,
            &ClaimWakeUpsRequest {
                registration: registration_of(pool, wf.worker_id).await,
                routes: vec![WakeUpClaimRouteInput {
                    route_id: wf.route_id,
                    workflow_version_id: wf.version_id,
                    queue_id: wf.queue_id,
                    queue_priority: 50,
                    execution_mode: ExecutionMode::Isolated,
                }],
                limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
                runs_held_by_worker: Vec::new(),
            },
        )
        .await
        .unwrap();
        let wu = &claimed.claimed[0];
        let begun = begin_wake_up(
            pool,
            StatementLog::Off,
            &BeginWakeUpRequest {
                workflow_run_id: wu.workflow_run_id,
                retention_class_id: wf.retention_class_id,
                worker_id: wf.worker_id,
                claim_generation: wu.claim_generation,
                served_version_ids: Some(vec![wf.version_id]),
                crash_limit: Some(3),
            },
        )
        .await
        .unwrap();
        assert!(matches!(begun, BeginWakeUpOutcome::Begun(_)));
        wu.claim_generation
    }

    #[tokio::test]
    async fn wake_up_host_end_to_end_postgres_commit_suspends_begun_run() {
        let db = perennial_core_store::test_support::installed_database().await;
        let (wf, pool) = registered_host_wf(&db).await;
        let run_id = start_host_wf(&pool, &wf).await;
        let claim_generation = claim_and_begin(&pool, &wf).await;

        let hosted = HostedWakeUp {
            dispatch: None,
            workflow_run_id: run_id,
            retention_class_id: wf.retention_class_id,
            worker_id: wf.worker_id,
            claim_generation,
            seat_kind: WakeUpSeatKind::Alone,
            body_place: WakeUpBodyPlace::RuntimeTask,
            body_hosting: BodyHosting::RuntimeTasks,
            policy: WakeUpPolicy::with_crash_limit(3).unwrap(),
        };
        let committer = PostgresWakeUpCommitter::new(Arc::clone(&pool), StatementLog::Off);
        let (_tx, mut rx) = mpsc::channel(4);

        let out = WakeUpHost::run_turn(&hosted, &committer, &mut rx, |_ctx| async {
            WakeUpBodyDecision::Suspend {
                steps_recorded: 4,
                next_due_at: None,
                linger: SuspendLinger::CommitNow,
            }
        })
        .await
        .expect("e2e wake-up host suspend");

        assert!(matches!(
            out,
            WakeUpTurnOutcome::Ended {
                commit_outcome: Some(WakeUpCommitOutcome::Committed(
                    WakeUpReleaseOutcome::Suspended
                )),
                ..
            }
        ));

        let wu_count: i64 = db
            .client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_workflow_run_wake_ups \
                 WHERE workflow_run_id = $1 AND ended_how = 1 AND steps_recorded = 4",
                &[&run_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(wu_count, 1);

        pool.close();
        db.drop().await;
    }
}
