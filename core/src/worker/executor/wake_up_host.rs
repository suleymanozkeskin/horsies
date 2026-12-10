//! Child-side workflow wake-up host driving one claimed and begun wake-up turn
//! on an isolated or shared wake-up seat.
//!
//! Guarantees enforced by [`WakeUpHost::run_turn`]:
//! 1. **Lock-free phase tracking** ([`WakeUpPhaseTracker`]) distinguishing
//!    replay/user code, inline step execution, database-step user SQL,
//!    horsies-owned database calls, and final commit.
//! 2. **`WAKE_UP_TIME_LIMIT` phase attribution** ([`resolve_wake_up_time_limit_code`]):
//!    - Code `9` (`TimeLimitAloneInOwnCode`, blamed) when firing in own code on
//!      an isolated / alone seat and stopping within `cancel_grace`.
//!    - Code `17` (`TimeLimitOnSharedSeat`, unblamed, routed solo once on
//!      `ISOLATED`) when firing in own code on a shared seat and stopping within
//!      `cancel_grace`.
//!    - Code `18` (`TimeLimitInDatabaseCall`, unblamed) when firing inside a
//!      horsies database call or final commit phase.
//!    - Code `14` (`StuckChildKilled`, blamed) when the occupant does not stop
//!      within `cancel_grace`.
//! 3. **Body drop strictly before final commit**: on every exit path (clean
//!    suspend, re-arm, yield, linger expiry/preemption, time-limit cancel, or
//!    parent cancel), the wake-up cursor is sealed and the body future is
//!    dropped and confirmed dropped BEFORE the final suspend/re-arm/release/end
//!    commit starts.
//! 4. **Reconnect reconciliation on `OutcomeUnknown`**: if the final commit
//!    returns an ambiguous reply, the host calls `reconcile_lost_wake_up_reply`
//!    (`horsies_commit_waits_for_replication()` + generation fence) to avoid
//!    double-committing an already-settled turn and to safely retry a rolled-back
//!    commit.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::broker::core_rows::StatementLog;
use crate::broker::error::BrokerError;
use crate::catalog::{BuiltInCode, SeatEndCode};
use crate::db::{CorePool, StatementFailure};
use crate::worker::executor::protocol::{
    ChildAfterFrame, DispatchNumber, RssReading, StuckWork, WakeUpCancelCause, WakeUpEndedFrame,
    WakeUpPhase, WakeUpStuckFrame,
};
use crate::workflow_engine::durable::{cancel_pg_backend, LingerWait, LingerWindow};
use crate::workflow_engine::wake_up::{
    is_transient_wake_up_db_error, rearm_wake_up, reconcile_lost_wake_up_reply,
    record_wake_up_crash_or_quarantine, suspend_wake_up, yield_wake_up, LostReplyResolution,
    RearmWakeUpRequest, SuspendWakeUpRequest, WakeUpCrashRecordRequest, WakeUpFailureKind,
    WakeUpPolicy, WakeUpReleaseOutcome, YieldWakeUpRequest,
};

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
const PHASE_HORSIES_DB_CALL: u8 = 3;
const PHASE_FINAL_COMMIT: u8 = 4;

fn encode_phase(phase: WakeUpPhase) -> u8 {
    match phase {
        WakeUpPhase::ReplayOrUserCode => PHASE_REPLAY_OR_USER_CODE,
        WakeUpPhase::InlineStep => PHASE_INLINE_STEP,
        WakeUpPhase::DatabaseStepUserSql => PHASE_DATABASE_STEP_USER_SQL,
        WakeUpPhase::HorsiesDbCall => PHASE_HORSIES_DB_CALL,
        WakeUpPhase::FinalCommit => PHASE_FINAL_COMMIT,
    }
}

fn decode_phase(raw: u8) -> WakeUpPhase {
    match raw {
        PHASE_REPLAY_OR_USER_CODE => WakeUpPhase::ReplayOrUserCode,
        PHASE_INLINE_STEP => WakeUpPhase::InlineStep,
        PHASE_DATABASE_STEP_USER_SQL => WakeUpPhase::DatabaseStepUserSql,
        PHASE_HORSIES_DB_CALL => WakeUpPhase::HorsiesDbCall,
        PHASE_FINAL_COMMIT => WakeUpPhase::FinalCommit,
        _ => WakeUpPhase::ReplayOrUserCode,
    }
}

/// Lock-free tracker of the current [`WakeUpPhase`] for one wake-up turn.
#[derive(Debug, Clone)]
pub struct WakeUpPhaseTracker {
    current: Arc<AtomicU8>,
}

impl Default for WakeUpPhaseTracker {
    fn default() -> Self {
        Self::new(WakeUpPhase::ReplayOrUserCode)
    }
}

impl WakeUpPhaseTracker {
    pub fn new(initial: WakeUpPhase) -> Self {
        Self {
            current: Arc::new(AtomicU8::new(encode_phase(initial))),
        }
    }

    pub fn current(&self) -> WakeUpPhase {
        decode_phase(self.current.load(Ordering::SeqCst))
    }

    pub fn set(&self, phase: WakeUpPhase) {
        self.current.store(encode_phase(phase), Ordering::SeqCst);
    }

    /// Enters `phase` and restores the previous phase when the returned guard drops.
    pub fn enter(&self, phase: WakeUpPhase) -> PhaseGuard {
        let prev = self.current.swap(encode_phase(phase), Ordering::SeqCst);
        PhaseGuard {
            current: Arc::clone(&self.current),
            previous: prev,
        }
    }
}

/// RAII phase restoration guard returned by [`WakeUpPhaseTracker::enter`].
#[derive(Debug)]
pub struct PhaseGuard {
    current: Arc<AtomicU8>,
    previous: u8,
}

impl Drop for PhaseGuard {
    fn drop(&mut self) {
        self.current.store(self.previous, Ordering::SeqCst);
    }
}

/// Resolves the exact [`SeatEndCode`] when `WAKE_UP_TIME_LIMIT` fires.
///
/// - If the wake-up body did not stop within `cancel_grace` (`!stopped_in_grace`),
///   returns [`SeatEndCode::StuckChildKilled`] (`14`, blamed).
/// - If `phase` is inside a horsies database call ([`WakeUpPhase::HorsiesDbCall`]
///   or [`WakeUpPhase::FinalCommit`]), returns [`SeatEndCode::TimeLimitInDatabaseCall`]
///   (`18`, unblamed).
/// - Otherwise (user code, replay, inline step, or database-step user SQL):
///   - On [`WakeUpSeatKind::Alone`]: [`SeatEndCode::TimeLimitAloneInOwnCode`] (`9`, blamed).
///   - On [`WakeUpSeatKind::Shared`]: [`SeatEndCode::TimeLimitOnSharedSeat`] (`17`, unblamed,
///     routed once solo onto the `ISOLATED` route).
pub const fn resolve_wake_up_time_limit_code(
    seat_kind: WakeUpSeatKind,
    phase: WakeUpPhase,
    stopped_in_grace: bool,
) -> SeatEndCode {
    if !stopped_in_grace {
        return SeatEndCode::StuckChildKilled;
    }
    if phase.is_database_call_phase() {
        return SeatEndCode::TimeLimitInDatabaseCall;
    }
    match seat_kind {
        WakeUpSeatKind::Alone => SeatEndCode::TimeLimitAloneInOwnCode,
        WakeUpSeatKind::Shared => SeatEndCode::TimeLimitOnSharedSeat,
    }
}

/// Built-in failure code and seat end code applied to an in-flight inline step
/// cancelled by its enclosing wake-up's `WAKE_UP_TIME_LIMIT`.
pub const fn inline_step_wake_up_time_limit_codes() -> (SeatEndCode, BuiltInCode) {
    (
        SeatEndCode::InlineStepStoppedByWakeUpTimeLimit,
        BuiltInCode::InlineStepStoppedByWakeUpTimeLimit,
    )
}

// ---------------------------------------------------------------------------
// Cursor seal handle (enforces no writes after seal & before body drop)
// ---------------------------------------------------------------------------

/// Error returned if workflow body code attempts to use a sealed wake-up cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("wake-up cursor is sealed; no further step writes are permitted")]
pub struct CursorSealed;

/// Shared seal handle held by the wake-up host and the running wake-up body.
#[derive(Debug, Clone, Default)]
pub struct WakeUpCursorHandle {
    sealed: Arc<AtomicBool>,
}

impl WakeUpCursorHandle {
    pub fn new() -> Self {
        Self {
            sealed: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Seals the cursor so no subsequent step writes can proceed.
    pub fn seal(&self) {
        self.sealed.store(true, Ordering::SeqCst);
    }

    pub fn is_sealed(&self) -> bool {
        self.sealed.load(Ordering::SeqCst)
    }

    /// Guards a step/cursor write operation against post-seal mutation.
    pub fn guard_writable(&self) -> Result<(), CursorSealed> {
        if self.is_sealed() {
            Err(CursorSealed)
        } else {
            Ok(())
        }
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
    /// Clean suspend (`ended_how = 1`), committed now or after a linger.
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
    /// Body encountered a transient database error (NEVER blamed / NEVER increments crash_count).
    TransientDbFailure {
        steps_recorded: i32,
        retry_due_at: Option<DateTime<Utc>>,
    },
}

/// Control messages delivered from the worker parent to an active wake-up turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeUpControlSignal {
    /// New inbox/change work arrived while the wake-up is lingering.
    LingerWake,
    /// Preempt linger immediately so another due wake-up can use this seat.
    SuspendLingerNow,
    /// Stop the wake-up immediately for `cause`.
    Cancel(WakeUpCancelCause),
}

/// Identity and configuration of one begun wake-up turn hosted in a child seat.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostedWakeUp {
    pub dispatch: Option<DispatchNumber>,
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
    pub worker_id: i32,
    pub claim_generation: i64,
    pub seat_kind: WakeUpSeatKind,
    pub policy: WakeUpPolicy,
}

/// Final commit request issued strictly AFTER cursor seal and body drop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeUpCommitRequest {
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
    pub worker_id: i32,
    pub claim_generation: i64,
    pub ended_how: SeatEndCode,
    pub steps_recorded: i32,
    pub next_due_at: Option<DateTime<Utc>>,
    pub next_route_id: Option<i32>,
    pub crash_limit: i16,
    pub is_transient_db_error: bool,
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
}

fn classify_commit_broker_error(err: BrokerError) -> WakeUpCommitError {
    match &err {
        BrokerError::Statement(StatementFailure::OutcomeUnknown { .. }) => {
            WakeUpCommitError::OutcomeUnknown {
                detail: err.to_string(),
            }
        }
        _ => WakeUpCommitError::Broker(err),
    }
}

impl WakeUpCommitter for PostgresWakeUpCommitter {
    fn commit<'a>(
        &'a self,
        request: &'a WakeUpCommitRequest,
    ) -> Pin<Box<dyn Future<Output = Result<WakeUpCommitOutcome, WakeUpCommitError>> + Send + 'a>>
    {
        Box::pin(async move {
            if matches!(
                request.ended_how,
                SeatEndCode::WorkflowRunEnded
                    | SeatEndCode::QuarantinedWorkflowRun
                    | SeatEndCode::NewSegment
            ) {
                return Ok(WakeUpCommitOutcome::AlreadyCommittedByBody);
            }

            let res = if request.is_transient_db_error {
                record_wake_up_crash_or_quarantine(
                    &self.pool,
                    self.log,
                    &WakeUpCrashRecordRequest {
                        workflow_run_id: request.workflow_run_id,
                        retention_class_id: request.retention_class_id,
                        worker_id: request.worker_id,
                        claim_generation: request.claim_generation,
                        crash_limit: request.crash_limit,
                        failure: WakeUpFailureKind::TransientDatabaseError {
                            steps_recorded: request.steps_recorded,
                            retry_due_at: request.next_due_at,
                        },
                    },
                )
                .await
            } else {
                match request.ended_how {
                    SeatEndCode::Suspended => {
                        suspend_wake_up(
                            &self.pool,
                            self.log,
                            &SuspendWakeUpRequest {
                                workflow_run_id: request.workflow_run_id,
                                retention_class_id: request.retention_class_id,
                                worker_id: request.worker_id,
                                claim_generation: request.claim_generation,
                                steps_recorded: request.steps_recorded,
                                next_due_at: request.next_due_at,
                                next_route_id: request.next_route_id,
                            },
                        )
                        .await
                    }
                    SeatEndCode::ReArmed => {
                        rearm_wake_up(
                            &self.pool,
                            self.log,
                            &RearmWakeUpRequest {
                                workflow_run_id: request.workflow_run_id,
                                retention_class_id: request.retention_class_id,
                                worker_id: request.worker_id,
                                claim_generation: request.claim_generation,
                                steps_recorded: request.steps_recorded,
                                next_due_at: request.next_due_at.unwrap_or_else(Utc::now),
                                next_route_id: request.next_route_id,
                            },
                        )
                        .await
                    }
                    SeatEndCode::Yielded => {
                        yield_wake_up(
                            &self.pool,
                            self.log,
                            &YieldWakeUpRequest {
                                workflow_run_id: request.workflow_run_id,
                                retention_class_id: request.retention_class_id,
                                worker_id: request.worker_id,
                                claim_generation: request.claim_generation,
                                steps_recorded: request.steps_recorded,
                                next_route_id: request.next_route_id,
                            },
                        )
                        .await
                    }
                    code if code.is_blamed() => {
                        record_wake_up_crash_or_quarantine(
                            &self.pool,
                            self.log,
                            &WakeUpCrashRecordRequest {
                                workflow_run_id: request.workflow_run_id,
                                retention_class_id: request.retention_class_id,
                                worker_id: request.worker_id,
                                claim_generation: request.claim_generation,
                                crash_limit: request.crash_limit,
                                failure: WakeUpFailureKind::BlamedCrash {
                                    ended_how: code,
                                    exit: None,
                                    steps_recorded: request.steps_recorded,
                                    next_due_at: request.next_due_at,
                                    next_route_id: request.next_route_id,
                                },
                            },
                        )
                        .await
                    }
                    code => {
                        record_wake_up_crash_or_quarantine(
                            &self.pool,
                            self.log,
                            &WakeUpCrashRecordRequest {
                                workflow_run_id: request.workflow_run_id,
                                retention_class_id: request.retention_class_id,
                                worker_id: request.worker_id,
                                claim_generation: request.claim_generation,
                                crash_limit: request.crash_limit,
                                failure: WakeUpFailureKind::UnblamedSeatEnd {
                                    ended_how: code,
                                    exit: None,
                                    steps_recorded: request.steps_recorded,
                                    next_due_at: request.next_due_at,
                                    next_route_id: request.next_route_id,
                                },
                            },
                        )
                        .await
                    }
                }
            };

            res.map(WakeUpCommitOutcome::Committed)
                .map_err(classify_commit_broker_error)
        })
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

/// Registered active PostgreSQL database-step backend PID + control pool so
/// [`WakeUpHost`] can immediately issue `SELECT pg_cancel_backend($pid)` when
/// `WAKE_UP_TIME_LIMIT` or external cancellation fires.
#[derive(Clone)]
pub struct ActiveDbBackendHook {
    control_pool: Arc<CorePool>,
    backend_pid: i32,
    log: StatementLog,
}

impl std::fmt::Debug for ActiveDbBackendHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActiveDbBackendHook")
            .field("backend_pid", &self.backend_pid)
            .finish()
    }
}

/// Shared slot holding the currently executing database-step backend hook (if any).
#[derive(Debug, Clone, Default)]
pub struct ActiveDbBackendSlot {
    inner: Arc<Mutex<Option<ActiveDbBackendHook>>>,
}

impl ActiveDbBackendSlot {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers an active database-step PostgreSQL backend PID and returns an
    /// RAII guard that clears the registration on drop.
    pub fn register(
        &self,
        control_pool: Arc<CorePool>,
        backend_pid: i32,
        log: StatementLog,
    ) -> ActiveDbBackendGuard {
        if let Ok(mut slot) = self.inner.lock() {
            *slot = Some(ActiveDbBackendHook {
                control_pool,
                backend_pid,
                log,
            });
        }
        ActiveDbBackendGuard {
            inner: Arc::clone(&self.inner),
        }
    }

    /// Fires `SELECT pg_cancel_backend($pid)` on the currently registered
    /// database-step backend, if any.
    pub async fn cancel_if_active(&self) -> bool {
        let hook = self.inner.lock().ok().and_then(|guard| guard.clone());
        if let Some(hook) = hook {
            cancel_pg_backend(&hook.control_pool, hook.backend_pid, hook.log)
                .await
                .unwrap_or(false)
        } else {
            false
        }
    }
}

/// RAII guard clearing [`ActiveDbBackendSlot`] when the database-step body finishes.
#[derive(Debug)]
pub struct ActiveDbBackendGuard {
    inner: Arc<Mutex<Option<ActiveDbBackendHook>>>,
}

impl Drop for ActiveDbBackendGuard {
    fn drop(&mut self) {
        if let Ok(mut slot) = self.inner.lock() {
            *slot = None;
        }
    }
}

/// Context passed into a wake-up body factory for each turn iteration.
#[derive(Debug, Clone)]
pub struct WakeUpTurnContext {
    pub workflow_run_id: Uuid,
    pub claim_generation: i64,
    pub phase: WakeUpPhaseTracker,
    pub cursor: WakeUpCursorHandle,
    pub cancel: CancellationToken,
    pub turn_index: u32,
    pub wake_up_deadline: Instant,
    pub active_db_backend: ActiveDbBackendSlot,
    /// Whether this run of the body may keep the claim at a suspend.
    pub linger: LingerWindow,
    /// The steps that the earlier runs of the body in this wake-up recorded.
    pub steps_recorded_before: i32,
}

impl WakeUpTurnContext {
    /// Remaining wall-clock budget before `WAKE_UP_TIME_LIMIT` fires.
    pub fn remaining_wake_up_time(&self) -> Duration {
        self.wake_up_deadline
            .saturating_duration_since(Instant::now())
    }

    /// Registers an in-flight database-step PostgreSQL backend PID so
    /// [`WakeUpHost`] issues `SELECT pg_cancel_backend($pid)` immediately if
    /// `WAKE_UP_TIME_LIMIT` or external cancellation fires.
    pub fn register_active_db_backend(
        &self,
        control_pool: Arc<CorePool>,
        backend_pid: i32,
        log: StatementLog,
    ) -> ActiveDbBackendGuard {
        self.active_db_backend
            .register(control_pool, backend_pid, log)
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
    /// Wake-up did not stop within `cancel_grace`; child must report stuck so
    /// the parent kills the child process (`SeatEndCode::StuckChildKilled`, `14`).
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
    /// - cursor seal + strict body drop BEFORE final commit,
    /// - `OutcomeUnknown` reconnect reconciliation.
    pub async fn run_turn<F, Fut>(
        hosted: &HostedWakeUp,
        committer: &dyn WakeUpCommitter,
        control_rx: &mut mpsc::Receiver<WakeUpControlSignal>,
        mut body_factory: F,
    ) -> Result<WakeUpTurnOutcome, WakeUpHostError>
    where
        F: FnMut(WakeUpTurnContext) -> Fut,
        Fut: Future<Output = WakeUpBodyDecision> + Send + 'static,
    {
        let turn_started = Instant::now();
        let time_limit = hosted.policy.wake_up_time_limit;
        let linger_window = hosted.policy.wake_up_linger;
        let cancel_grace = hosted.policy.cancel_grace;

        let phase = WakeUpPhaseTracker::new(WakeUpPhase::ReplayOrUserCode);
        let cursor = WakeUpCursorHandle::new();
        let active_db_backend = ActiveDbBackendSlot::new();
        let wake_up_deadline = turn_started + time_limit;
        let mut turn_index: u32 = 0;
        let mut total_steps_recorded: i32 = 0;
        let mut linger_wakes_handled: u32 = 0;
        // The parent's control channel is open until it reads `None`.
        let mut control_open = true;

        let (ended_how, phase_at_end, next_due_at, is_transient_db_error, body_dropped_flag) = loop {
            let remaining = time_limit.saturating_sub(turn_started.elapsed());
            if remaining.is_zero() {
                let p = phase.current();
                cursor.seal();
                let code = resolve_wake_up_time_limit_code(hosted.seat_kind, p, true);
                break (code, p, None, false, Arc::new(AtomicBool::new(true)));
            }

            let body_cancel = CancellationToken::new();
            let body_dropped = Arc::new(AtomicBool::new(false));
            let sentinel = BodyDropSentinel {
                dropped: Arc::clone(&body_dropped),
            };
            let ctx = WakeUpTurnContext {
                workflow_run_id: hosted.workflow_run_id,
                claim_generation: hosted.claim_generation,
                phase: phase.clone(),
                cursor: cursor.clone(),
                cancel: body_cancel.clone(),
                turn_index,
                wake_up_deadline,
                active_db_backend: active_db_backend.clone(),
                linger: linger_window_of(&hosted.policy, turn_started.elapsed()),
                steps_recorded_before: total_steps_recorded,
            };
            let raw_fut = body_factory(ctx);
            let mut body_handle: Option<tokio::task::JoinHandle<WakeUpBodyDecision>> =
                Some(tokio::spawn(async move {
                    let _sentinel = sentinel;
                    raw_fut.await
                }));

            let deadline_sleep = tokio::time::sleep(remaining);
            tokio::pin!(deadline_sleep);

            enum StepExit {
                Completed(WakeUpBodyDecision),
                /// The engine's task panicked with this message.
                Panicked(String),
                TimeLimitFired,
                ExternalCancel(WakeUpCancelCause),
            }

            // The linger signals that come while the body runs apply to the
            // linger after it.
            let mut pending = PendingLinger::Nothing;
            let step_exit = loop {
                let Some(handle_ref) = body_handle.as_mut() else {
                    panic!(
                        "the engine task of the wake-up of workflow run {} is awaited after it \
                         ended",
                        hosted.workflow_run_id
                    );
                };
                tokio::select! {
                    biased;
                    res = handle_ref => {
                        let _ = body_handle.take();
                        match res {
                            Ok(decision) => break StepExit::Completed(decision),
                            Err(join) => break StepExit::Panicked(engine_panic_text(join)),
                        }
                    }
                    () = &mut deadline_sleep => {
                        break StepExit::TimeLimitFired;
                    }
                    maybe_sig = control_rx.recv(), if control_open => {
                        match maybe_sig {
                            Some(WakeUpControlSignal::Cancel(cause)) => {
                                break StepExit::ExternalCancel(cause);
                            }
                            Some(WakeUpControlSignal::LingerWake) => pending = pending.with_wake(),
                            Some(WakeUpControlSignal::SuspendLingerNow) => {
                                pending = PendingLinger::SuspendNow;
                            }
                            None => {
                                // The parent stopped sending: the body runs to
                                // its end or its time limit.
                                control_open = false;
                            }
                        }
                    }
                }
            };

            match step_exit {
                StepExit::Completed(decision) => {
                    // Body future has already finished and dropped its sentinel!
                    debug_assert!(body_dropped.load(Ordering::SeqCst));
                    match decision {
                        WakeUpBodyDecision::Suspend {
                            steps_recorded,
                            next_due_at,
                            linger,
                        } => {
                            total_steps_recorded = total_steps_recorded.max(steps_recorded);
                            let after = match linger {
                                SuspendLinger::CommitNow => LingerEnd::Suspend,
                                SuspendLinger::Linger(wait) => {
                                    let start = LingerStart {
                                        wait,
                                        pending,
                                        window: linger_window,
                                        remaining: time_limit
                                            .saturating_sub(turn_started.elapsed()),
                                    };
                                    linger_after_suspend(start, control_rx, &mut control_open).await
                                }
                            };
                            match after {
                                LingerEnd::RunAgain(cause) => {
                                    turn_index = turn_index.saturating_add(1);
                                    linger_wakes_handled =
                                        linger_wakes_handled.saturating_add(cause.wakes());
                                    continue;
                                }
                                LingerEnd::Suspend => {
                                    cursor.seal();
                                    break (
                                        SeatEndCode::Suspended,
                                        phase.current(),
                                        next_due_at,
                                        false,
                                        body_dropped,
                                    );
                                }
                            }
                        }
                        WakeUpBodyDecision::ReArm {
                            steps_recorded,
                            next_due_at,
                        } => {
                            total_steps_recorded = total_steps_recorded.max(steps_recorded);
                            cursor.seal();
                            break (
                                SeatEndCode::ReArmed,
                                phase.current(),
                                Some(next_due_at),
                                false,
                                body_dropped,
                            );
                        }
                        WakeUpBodyDecision::Yield { steps_recorded } => {
                            total_steps_recorded = total_steps_recorded.max(steps_recorded);
                            cursor.seal();
                            break (
                                SeatEndCode::Yielded,
                                phase.current(),
                                None,
                                false,
                                body_dropped,
                            );
                        }
                        WakeUpBodyDecision::WorkflowRunEnded { steps_recorded } => {
                            total_steps_recorded = total_steps_recorded.max(steps_recorded);
                            cursor.seal();
                            break (
                                SeatEndCode::WorkflowRunEnded,
                                phase.current(),
                                None,
                                false,
                                body_dropped,
                            );
                        }
                        WakeUpBodyDecision::QuarantinedWorkflowRun { steps_recorded } => {
                            total_steps_recorded = total_steps_recorded.max(steps_recorded);
                            cursor.seal();
                            break (
                                SeatEndCode::QuarantinedWorkflowRun,
                                phase.current(),
                                None,
                                false,
                                body_dropped,
                            );
                        }
                        WakeUpBodyDecision::NewSegment { steps_recorded } => {
                            total_steps_recorded = total_steps_recorded.max(steps_recorded);
                            cursor.seal();
                            break (
                                SeatEndCode::NewSegment,
                                phase.current(),
                                None,
                                false,
                                body_dropped,
                            );
                        }
                        WakeUpBodyDecision::TransientDbFailure {
                            steps_recorded,
                            retry_due_at,
                        } => {
                            total_steps_recorded = total_steps_recorded.max(steps_recorded);
                            cursor.seal();
                            break (
                                SeatEndCode::TimeLimitInDatabaseCall,
                                WakeUpPhase::HorsiesDbCall,
                                retry_due_at,
                                true,
                                body_dropped,
                            );
                        }
                    }
                }
                StepExit::Panicked(cause) => {
                    // No end is committed: the child ends itself, and the
                    // worker settles the wake-up by the exit of the child.
                    cursor.seal();
                    return Ok(WakeUpTurnOutcome::EnginePanicked(WakeUpEnginePanic {
                        workflow_run_id: hosted.workflow_run_id,
                        claim_generation: hosted.claim_generation,
                        cause,
                    }));
                }
                StepExit::TimeLimitFired => {
                    let phase_when_fired = phase.current();
                    cursor.seal();
                    body_cancel.cancel();
                    if phase_when_fired == WakeUpPhase::DatabaseStepUserSql {
                        let _ = active_db_backend.cancel_if_active().await;
                    }

                    let stopped_in_grace = if let Some(handle) = body_handle.take() {
                        stop_body_within_grace(handle, &body_dropped, cancel_grace).await
                    } else {
                        true
                    };

                    if !stopped_in_grace {
                        let name =
                            crate::worker::executor::protocol::LeftoverName::cut("wake_up_body");
                        let Ok(work) = StuckWork::new(1, 0, vec![name]) else {
                            unreachable!("1 task with 1 name is always valid");
                        };
                        return Ok(WakeUpTurnOutcome::Stuck(WakeUpStuckFrame {
                            dispatch: hosted.dispatch,
                            workflow_run_id: hosted.workflow_run_id,
                            claim_generation: hosted.claim_generation,
                            phase: phase_when_fired,
                            work,
                        }));
                    }

                    let code =
                        resolve_wake_up_time_limit_code(hosted.seat_kind, phase_when_fired, true);
                    break (code, phase_when_fired, None, false, body_dropped);
                }
                StepExit::ExternalCancel(_cause) => {
                    let phase_when_cancelled = phase.current();
                    cursor.seal();
                    body_cancel.cancel();
                    let _ = active_db_backend.cancel_if_active().await;

                    let stopped_in_grace = if let Some(handle) = body_handle.take() {
                        stop_body_within_grace(handle, &body_dropped, cancel_grace).await
                    } else {
                        true
                    };
                    if !stopped_in_grace {
                        let name =
                            crate::worker::executor::protocol::LeftoverName::cut("wake_up_body");
                        let Ok(work) = StuckWork::new(1, 0, vec![name]) else {
                            unreachable!("1 task with 1 name is always valid");
                        };
                        return Ok(WakeUpTurnOutcome::Stuck(WakeUpStuckFrame {
                            dispatch: hosted.dispatch,
                            workflow_run_id: hosted.workflow_run_id,
                            claim_generation: hosted.claim_generation,
                            phase: phase_when_cancelled,
                            work,
                        }));
                    }
                    break (
                        SeatEndCode::Yielded,
                        phase_when_cancelled,
                        None,
                        false,
                        body_dropped,
                    );
                }
            }
        };

        // Strict invariant: body MUST be completely dropped before FinalCommit starts.
        let body_dropped_before_commit = body_dropped_flag.load(Ordering::SeqCst);
        debug_assert!(
            body_dropped_before_commit,
            "wake-up body must be dropped before final commit executes"
        );

        let _final_commit_guard = phase.enter(WakeUpPhase::FinalCommit);
        let commit_req = WakeUpCommitRequest {
            workflow_run_id: hosted.workflow_run_id,
            retention_class_id: hosted.retention_class_id,
            worker_id: hosted.worker_id,
            claim_generation: hosted.claim_generation,
            ended_how,
            steps_recorded: total_steps_recorded,
            next_due_at,
            next_route_id: None,
            crash_limit: hosted.policy.wake_up_crash_limit,
            is_transient_db_error,
        };

        let (commit_outcome, reconciled_after_outcome_unknown) =
            commit_with_reconciliation(committer, &commit_req).await?;

        Ok(WakeUpTurnOutcome::Ended {
            frame: WakeUpEndedFrame {
                dispatch: hosted.dispatch,
                workflow_run_id: hosted.workflow_run_id,
                claim_generation: hosted.claim_generation,
                ended_how: ended_how.to_db_code(),
                steps_recorded: total_steps_recorded,
                phase_at_end,
                body_dropped_before_commit,
                rss: RssReading::Unreadable,
                child: ChildAfterFrame::ServesOn,
            },
            commit_outcome,
            reconciled_after_outcome_unknown,
            linger_wakes_handled,
        })
    }
}

/// The message of the panic that ended the engine task of a wake-up
/// (`join`). The task is never aborted, so its join fails only by a panic;
/// a payload that is not text gives a fixed text.
fn engine_panic_text(join: tokio::task::JoinError) -> String {
    match join.try_into_panic() {
        Ok(payload) => match (
            payload.downcast_ref::<&str>(),
            payload.downcast_ref::<String>(),
        ) {
            (Some(text), _) => (*text).to_owned(),
            (None, Some(text)) => text.clone(),
            (None, None) => "the panic payload is not text".to_owned(),
        },
        Err(join) => format!("the engine task ended without a result: {join}"),
    }
}

/// Whether a run of the body that starts `elapsed` into the wake-up may
/// keep the claim at a suspend: only while the time slice has time left and
/// the linger time is above zero, so the wake-up's time limit (above the
/// time slice and the linger time) is never reached by a linger. Pure.
fn linger_window_of(policy: &WakeUpPolicy, elapsed: Duration) -> LingerWindow {
    match !policy.wake_up_linger.is_zero() && elapsed < policy.wake_up_time_slice {
        true => LingerWindow::Open,
        false => LingerWindow::Closed,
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
/// time (and the time left) for a wake. A cancel, a suspend-now or the end
/// of the window commits the suspend; a closed control channel commits at
/// once (no wake can come).
async fn linger_after_suspend(
    start: LingerStart,
    control_rx: &mut mpsc::Receiver<WakeUpControlSignal>,
    control_open: &mut bool,
) -> LingerEnd {
    let wait_for = start.window.min(start.remaining);
    if wait_for.is_zero() {
        return LingerEnd::Suspend;
    }
    match (start.pending, start.wait) {
        (PendingLinger::SuspendNow, _) => return LingerEnd::Suspend,
        (PendingLinger::Wake, _) => return LingerEnd::RunAgain(RunAgainCause::Woken),
        (PendingLinger::Nothing, LingerWait::InboxHasItems) => {
            return LingerEnd::RunAgain(RunAgainCause::InboxHasItems)
        }
        (PendingLinger::Nothing, LingerWait::AwaitedInFlight) => {}
    }
    if !*control_open {
        return LingerEnd::Suspend;
    }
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

/// Cancels and awaits the spawned body task within `cancel_grace`, ensuring
/// its future and [`BodyDropSentinel`] have been dropped before returning `true`.
async fn stop_body_within_grace(
    mut handle: tokio::task::JoinHandle<WakeUpBodyDecision>,
    body_dropped: &AtomicBool,
    cancel_grace: Duration,
) -> bool {
    let grace = tokio::time::sleep(cancel_grace);
    tokio::pin!(grace);

    let finished_cooperatively = tokio::select! {
        biased;
        _ = &mut handle => true,
        () = &mut grace => false,
    };

    if !finished_cooperatively {
        handle.abort();
        // Give tokio a bounded window to poll-abort and drop the task future.
        let abort_wait = tokio::time::timeout(Duration::from_millis(50), handle).await;
        if abort_wait.is_err() || !body_dropped.load(Ordering::SeqCst) {
            return false;
        }
        // Uncooperative body had to be aborted after cancel grace expired -> stuck!
        return false;
    }

    // Cooperative completion: ensure sentinel drop is observed.
    let spin_start = Instant::now();
    while !body_dropped.load(Ordering::SeqCst) {
        if spin_start.elapsed() > Duration::from_millis(50) {
            return false;
        }
        tokio::task::yield_now().await;
    }
    true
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
        Err(WakeUpCommitError::Broker(err)) => {
            // If a non-transient DB error occurred, surface cleanly; if transient
            // during final commit, caller/worker parent handles retry without blaming!
            let _ = is_transient_wake_up_db_error(&err);
            Err(WakeUpHostError::CommitFailed(err))
        }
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
    use crate::broker::core_rows::StatementLog;
    use crate::broker::partition_maintenance::ensure_partition_coverage;
    use crate::broker::pools::core_pool_for_test_url;
    use crate::broker::registries::{
        register_worker, ClusterSettingsDeclaration, ExecutionMode, QueueDeclaration,
        RegistrationRequest, RetentionClassDeclaration, RetentionFamily, RetentionKind,
        WorkerIdentity, WorkflowDeclaration, WorkflowForm, WorkflowVersionDeclaration,
    };
    use crate::broker::workflow_start::{
        prepare_workflow_start, start_workflow, PrepareWorkflowStartConfig, StartMode,
        WorkflowStartItem,
    };
    use crate::catalog::WorkflowRunState;
    use crate::core::history::commands::CoverageOptions;
    use crate::events::RunTrace;
    use crate::test_support::TestDatabase;
    use crate::worker::executor::protocol::{
        decode_child_frame, decode_parent_frame, encode_child_frame, encode_parent_frame,
        ChildAfterFrame, ChildFrame, DispatchNumber, FailureDetail, LeftoverName, ParentFrame,
        RssReading, RunLease, RunLeaseMs, StuckWork, WakeUpCancelCause, WakeUpEndNotWrittenFrame,
        WakeUpEndedFrame, WakeUpFrame, WakeUpPhase, WakeUpStuckFrame, HEADER_BYTES,
    };
    use crate::workflow_engine::wake_up::{
        begin_wake_up, claim_wake_ups, BeginWakeUpOutcome, BeginWakeUpRequest, ClaimWakeUpsRequest,
        SkippedWorkflowRunIds, WakeUpClaimRouteInput,
    };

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
    fn protocol_wake_up_frames_round_trip_cleanly() {
        let wu = WakeUpFrame {
            workflow_run_id: Uuid::new_v4(),
            retention_class_id: 2,
            workflow_version_id: 11,
            pending_version_id: Some(12),
            workflow_name: "app.flows.durable".to_owned(),
            workflow_version: 2,
            form: crate::broker::registries::WorkflowForm::DurableFunction,
            run_state: crate::catalog::WorkflowRunState::Active,
            wake_up_placement: 1,
            wake_up_crash_count: 0,
            wake_up_suspect_count: 1,
            deadline: Some(Utc::now()),
            end_window_ends_at: None,
            had_older_running_defect: false,
            worker_id: 5,
            claim_generation: 99,
            began_at: Utc::now(),
            wake_up_time_limit_ms: 60_000,
            wake_up_time_slice_ms: 10_000,
            wake_up_linger_ms: 2_000,
            cancel_grace_ms: 5_000,
            wake_up_crash_limit: 3,
            trace: RunTrace::NoCarrier,
        };
        let lease = RunLease::Until {
            remaining_ms: RunLeaseMs::new(30_000).unwrap(),
        };

        let parent_frames = vec![
            ParentFrame::RunWakeUp {
                wake_up: wu.clone(),
                run_lease: lease,
            },
            ParentFrame::SharedRunWakeUp {
                dispatch: DispatchNumber::new(4).unwrap(),
                wake_up: wu.clone(),
                run_lease: RunLease::NotEnforced,
            },
            ParentFrame::WakeUpLingerWake {
                workflow_run_id: wu.workflow_run_id,
                claim_generation: wu.claim_generation,
            },
            ParentFrame::SuspendLingerNow {
                workflow_run_id: wu.workflow_run_id,
                claim_generation: wu.claim_generation,
            },
            ParentFrame::CancelWakeUp {
                workflow_run_id: wu.workflow_run_id,
                claim_generation: wu.claim_generation,
                cause: WakeUpCancelCause::WorkerStop,
            },
        ];

        for frame in parent_frames {
            let encoded = encode_parent_frame(&frame).expect("encode parent wake-up frame");
            let meta = &encoded.head()[HEADER_BYTES..];
            let mut body = Vec::with_capacity(encoded.body_len());
            for slice in encoded.body_slices() {
                body.extend_from_slice(slice);
            }
            let decoded = decode_parent_frame(meta, body).expect("decode parent wake-up frame");
            assert_eq!(decoded, frame);
        }

        let child_frames = vec![
            ChildFrame::WakeUpEnded(WakeUpEndedFrame {
                dispatch: Some(DispatchNumber::new(4).unwrap()),
                workflow_run_id: wu.workflow_run_id,
                claim_generation: wu.claim_generation,
                ended_how: SeatEndCode::TimeLimitOnSharedSeat.to_db_code(),
                steps_recorded: 3,
                phase_at_end: WakeUpPhase::ReplayOrUserCode,
                body_dropped_before_commit: true,
                rss: RssReading::Unreadable,
                child: ChildAfterFrame::ServesOn,
            }),
            ChildFrame::WakeUpEndNotWritten(WakeUpEndNotWrittenFrame {
                dispatch: None,
                workflow_run_id: wu.workflow_run_id,
                claim_generation: wu.claim_generation,
                ended_how: SeatEndCode::TimeLimitInDatabaseCall.to_db_code(),
                steps_recorded: 2,
                detail: FailureDetail::cut("the commit of the release failed: connection lost"),
            }),
            ChildFrame::WakeUpStuck(WakeUpStuckFrame {
                dispatch: None,
                workflow_run_id: wu.workflow_run_id,
                claim_generation: wu.claim_generation,
                phase: WakeUpPhase::InlineStep,
                work: StuckWork::new(1, 0, vec![LeftoverName::cut("wake_up_body")]).unwrap(),
            }),
        ];

        for frame in child_frames {
            let encoded = encode_child_frame(&frame).expect("encode child wake-up frame");
            let meta = &encoded.head()[HEADER_BYTES..];
            let mut body = Vec::with_capacity(encoded.body_len());
            for slice in encoded.body_slices() {
                body.extend_from_slice(slice);
            }
            let decoded = decode_child_frame(meta, body).expect("decode child wake-up frame");
            assert_eq!(decoded, frame);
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

        for db_phase in [WakeUpPhase::HorsiesDbCall, WakeUpPhase::FinalCommit] {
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
                SeatEndCode::StuckChildKilled
            );
        }

        assert_eq!(
            inline_step_wake_up_time_limit_codes(),
            (
                SeatEndCode::InlineStepStoppedByWakeUpTimeLimit,
                BuiltInCode::InlineStepStoppedByWakeUpTimeLimit
            )
        );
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

    #[tokio::test]
    async fn body_is_strictly_dropped_before_final_commit_on_clean_suspend_and_time_limit() {
        // 1. Clean suspend path.
        let body_dropped = Arc::new(AtomicBool::new(false));
        let observed = Arc::new(AtomicBool::new(false));
        let committer = MockCommitter {
            body_dropped_flag: Arc::clone(&body_dropped),
            observed_body_dropped_at_commit: Arc::clone(&observed),
            commit_calls: Arc::new(AtomicUsize::new(0)),
            reconcile_calls: Arc::new(AtomicUsize::new(0)),
            fail_first_with_outcome_unknown: false,
            reconcile_resolution: LostReplyResolution::RunAbsent,
        };
        let hosted = test_hosted(WakeUpSeatKind::Alone, 500, 0, 100);
        let (_tx, mut rx) = mpsc::channel(4);
        let bd = Arc::clone(&body_dropped);

        let out = WakeUpHost::run_turn(&hosted, &committer, &mut rx, move |ctx| {
            let recorder = DropRecorder(Arc::clone(&bd));
            async move {
                let _recorder = recorder;
                assert!(ctx.cursor.guard_writable().is_ok());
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
        match out {
            WakeUpTurnOutcome::Ended { frame, .. } => {
                assert_eq!(frame.ended_how, SeatEndCode::Suspended.to_db_code());
                assert!(frame.body_dropped_before_commit);
                assert_eq!(frame.steps_recorded, 2);
            }
            other => panic!("expected Ended, got {other:?}"),
        }

        // 2. Time limit firing in ReplayOrUserCode on Alone -> code 9, Shared -> code 17,
        //    and inside HorsiesDbCall -> code 18; in ALL cases body drops strictly before commit!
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
                WakeUpPhase::HorsiesDbCall,
                SeatEndCode::TimeLimitInDatabaseCall,
            ),
        ] {
            let body_dropped = Arc::new(AtomicBool::new(false));
            let observed = Arc::new(AtomicBool::new(false));
            let committer = MockCommitter {
                body_dropped_flag: Arc::clone(&body_dropped),
                observed_body_dropped_at_commit: Arc::clone(&observed),
                commit_calls: Arc::new(AtomicUsize::new(0)),
                reconcile_calls: Arc::new(AtomicUsize::new(0)),
                fail_first_with_outcome_unknown: false,
                reconcile_resolution: LostReplyResolution::RunAbsent,
            };
            let hosted = test_hosted(seat_kind, 40, 0, 150);
            let (_tx, mut rx) = mpsc::channel(4);
            let bd = Arc::clone(&body_dropped);

            let out = WakeUpHost::run_turn(&hosted, &committer, &mut rx, move |ctx| {
                let recorder = DropRecorder(Arc::clone(&bd));
                async move {
                    let _recorder = recorder;
                    let _guard = ctx.phase.enter(phase);
                    // Wait until cancel fires cooperatively; cursor MUST be sealed once cancelled.
                    ctx.cancel.cancelled().await;
                    assert!(ctx.cursor.guard_writable().is_err());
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
            match out {
                WakeUpTurnOutcome::Ended { frame, .. } => {
                    assert_eq!(frame.ended_how, expected_code.to_db_code());
                    assert_eq!(frame.phase_at_end, phase);
                    assert!(frame.body_dropped_before_commit);
                }
                other => panic!("expected Ended({expected_code:?}), got {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn linger_wake_runs_second_turn_and_suspend_linger_now_preempts_cleanly() {
        let body_dropped = Arc::new(AtomicBool::new(false));
        let observed = Arc::new(AtomicBool::new(false));
        let committer = MockCommitter {
            body_dropped_flag: Arc::clone(&body_dropped),
            observed_body_dropped_at_commit: Arc::clone(&observed),
            commit_calls: Arc::new(AtomicUsize::new(0)),
            reconcile_calls: Arc::new(AtomicUsize::new(0)),
            fail_first_with_outcome_unknown: false,
            reconcile_resolution: LostReplyResolution::RunAbsent,
        };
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
                    linger: SuspendLinger::Linger(LingerWait::AwaitedInFlight),
                }
            }
        })
        .await
        .expect("linger cycle completes");
        driver.await.unwrap();

        match out {
            WakeUpTurnOutcome::Ended {
                frame,
                linger_wakes_handled,
                ..
            } => {
                assert_eq!(linger_wakes_handled, 1);
                // Each run counts the steps of the whole wake-up: 1, then 2.
                assert_eq!(frame.steps_recorded, 2);
                assert!(frame.body_dropped_before_commit);
                assert!(observed.load(Ordering::SeqCst));
            }
            other => panic!("expected Ended after linger, got {other:?}"),
        }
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
        let out = WakeUpHost::run_turn(&hosted, &committer, &mut rx, move |ctx| {
            let tx = tx.clone();
            let recorder = DropRecorder(Arc::clone(&body_dropped));
            async move {
                let _recorder = recorder;
                match ctx.turn_index {
                    0 => {
                        tx.send(WakeUpControlSignal::LingerWake).await.unwrap();
                        WakeUpBodyDecision::Suspend {
                            steps_recorded: 1,
                            next_due_at: None,
                            linger: SuspendLinger::Linger(LingerWait::AwaitedInFlight),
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
        match out {
            WakeUpTurnOutcome::Ended {
                frame,
                linger_wakes_handled,
                ..
            } => {
                assert_eq!(linger_wakes_handled, 1);
                assert_eq!(frame.ended_how, SeatEndCode::WorkflowRunEnded.to_db_code());
                assert_eq!(frame.steps_recorded, 3);
            }
            other => panic!("expected Ended, got {other:?}"),
        }
    }

    /// A run of the body may keep the claim only while the time slice has
    /// time left and the linger time is above zero.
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
        assert_eq!(
            linger_window_of(&policy(2_000), Duration::from_secs(1)),
            LingerWindow::Open
        );
        assert_eq!(
            linger_window_of(&policy(2_000), Duration::from_secs(10)),
            LingerWindow::Closed
        );
        assert_eq!(
            linger_window_of(&policy(0), Duration::ZERO),
            LingerWindow::Closed
        );
    }

    #[tokio::test]
    async fn outcome_unknown_reconciles_already_settled_and_retries_rolled_back_commit() {
        // Case A: OutcomeUnknown where DB already settled -> 1 commit, 1 reconcile, no duplicate retry.
        let body_dropped_a = Arc::new(AtomicBool::new(false));
        let commit_calls_a = Arc::new(AtomicUsize::new(0));
        let reconcile_calls_a = Arc::new(AtomicUsize::new(0));
        let committer_a = MockCommitter {
            body_dropped_flag: Arc::clone(&body_dropped_a),
            observed_body_dropped_at_commit: Arc::new(AtomicBool::new(false)),
            commit_calls: Arc::clone(&commit_calls_a),
            reconcile_calls: Arc::clone(&reconcile_calls_a),
            fail_first_with_outcome_unknown: true,
            reconcile_resolution: LostReplyResolution::AlreadySettled {
                wake_up_ended_how: Some(SeatEndCode::Suspended),
                run_state: WorkflowRunState::Active,
                run_ended_at: None,
            },
        };
        let hosted = test_hosted(WakeUpSeatKind::Alone, 500, 0, 100);
        let (_tx, mut rx) = mpsc::channel(4);
        let bd = Arc::clone(&body_dropped_a);

        let out_a = WakeUpHost::run_turn(&hosted, &committer_a, &mut rx, move |_ctx| {
            let r = DropRecorder(Arc::clone(&bd));
            async move {
                let _r = r;
                WakeUpBodyDecision::Suspend {
                    steps_recorded: 1,
                    next_due_at: None,
                    linger: SuspendLinger::CommitNow,
                }
            }
        })
        .await
        .expect("reconciled already settled");

        assert_eq!(commit_calls_a.load(Ordering::SeqCst), 1);
        assert_eq!(reconcile_calls_a.load(Ordering::SeqCst), 1);
        assert!(matches!(
            out_a,
            WakeUpTurnOutcome::Ended {
                reconciled_after_outcome_unknown: true,
                commit_outcome: None,
                ..
            }
        ));

        // Case B: OutcomeUnknown where DB rolled back -> 2 commits (idempotent retry), 1 reconcile.
        let body_dropped_b = Arc::new(AtomicBool::new(false));
        let commit_calls_b = Arc::new(AtomicUsize::new(0));
        let reconcile_calls_b = Arc::new(AtomicUsize::new(0));
        let committer_b = MockCommitter {
            body_dropped_flag: Arc::clone(&body_dropped_b),
            observed_body_dropped_at_commit: Arc::new(AtomicBool::new(false)),
            commit_calls: Arc::clone(&commit_calls_b),
            reconcile_calls: Arc::clone(&reconcile_calls_b),
            fail_first_with_outcome_unknown: true,
            reconcile_resolution: LostReplyResolution::StillClaimedAndBegun {
                began_at: Utc::now(),
                run_state: WorkflowRunState::Active,
            },
        };
        let (_tx2, mut rx2) = mpsc::channel(4);
        let bd2 = Arc::clone(&body_dropped_b);

        let out_b = WakeUpHost::run_turn(&hosted, &committer_b, &mut rx2, move |_ctx| {
            let r = DropRecorder(Arc::clone(&bd2));
            async move {
                let _r = r;
                WakeUpBodyDecision::Suspend {
                    steps_recorded: 1,
                    next_due_at: None,
                    linger: SuspendLinger::CommitNow,
                }
            }
        })
        .await
        .expect("reconciled rolled-back commit");

        assert_eq!(commit_calls_b.load(Ordering::SeqCst), 2);
        assert_eq!(reconcile_calls_b.load(Ordering::SeqCst), 1);
        assert!(matches!(
            out_b,
            WakeUpTurnOutcome::Ended {
                reconciled_after_outcome_unknown: true,
                commit_outcome: Some(WakeUpCommitOutcome::Committed(
                    WakeUpReleaseOutcome::Suspended
                )),
                ..
            }
        ));
    }

    #[tokio::test]
    async fn wake_up_host_end_to_end_postgres_commit_suspends_begun_run() {
        let db = TestDatabase::create().await;
        let mut reg_client = crate::test_support::connect(db.url()).await;
        let rc = RetentionClassDeclaration {
            family: RetentionFamily::Workflow,
            kind: RetentionKind::Period { days: 14 },
        };
        let ids = register_worker(
            &mut reg_client,
            &RegistrationRequest {
                worker: WorkerIdentity {
                    pid: 5501,
                    hostname: "host-e2e".to_owned(),
                    process_name: "wu-host-e2e".to_owned(),
                    capabilities: vec![1],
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
                    name: "host.wf".to_owned(),
                    form: WorkflowForm::DurableFunction,
                    signals: vec![],
                    published_value_names: vec![],
                }],
                workflow_versions: vec![WorkflowVersionDeclaration {
                    workflow_name: "host.wf".to_owned(),
                    version: 1,
                    wake_up_queue: "default".to_owned(),
                    wake_up_priority: 50,
                    execution_mode: ExecutionMode::Isolated,
                    run_limit: None,
                    run_deadline: crate::broker::registries::WorkflowRunDeadline::NoDeadline,
                    run_hooks: vec![],
                    step_definitions: vec![],
                    observed_definitions: vec![],
                    sent_definitions: vec![],
                    signals: vec![],
                }],
                code_schedules: vec![],
                cluster_settings: ClusterSettingsDeclaration {
                    stored_value_limit: 8_388_608,
                    cluster_cap: None,
                    cluster_cap_stripes: None,
                    worker_snapshot_days: 7,
                    incident_record_days: 30,
                    request_record_days: 1,
                    batches_at_once: 4,
                },
            },
        )
        .await
        .unwrap();

        let pool = Arc::new(core_pool_for_test_url(db.url()));
        ensure_partition_coverage(&pool, StatementLog::Off, &CoverageOptions::default())
            .await
            .unwrap();
        let rc_id = ids.retention_classes[&rc];
        let v_id = ids.workflow_versions[&("host.wf".to_owned(), 1)];
        let q_id = ids.queues["default"];
        let route_id: i32 = db
            .client()
            .query_one(
                "SELECT route_id FROM horsies_claim_routes \
                 WHERE kind = 2 AND workflow_version_id = $1 AND execution_mode = 1",
                &[&v_id],
            )
            .await
            .unwrap()
            .get(0);

        let item = WorkflowStartItem::new("host.wf", Some(1), rc_id, b"{}".to_vec());
        let prepared =
            prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).unwrap();
        let started = start_workflow(&pool, StatementLog::Off, None, &prepared, StartMode::Fresh)
            .await
            .unwrap();
        let run_id = match started.item {
            crate::broker::workflow_start::StartWorkflowItemOutcome::Started {
                workflow_run_id,
                ..
            } => workflow_run_id,
            other => panic!("expected Started, got {other:?}"),
        };

        let claimed = claim_wake_ups(
            &pool,
            StatementLog::Off,
            &ClaimWakeUpsRequest {
                worker_id: ids.worker_id,
                routes: vec![WakeUpClaimRouteInput {
                    route_id,
                    workflow_version_id: v_id,
                    queue_id: q_id,
                    queue_priority: 50,
                    execution_mode: ExecutionMode::Isolated,
                }],
                limit: 1,
                skipped_workflow_run_ids: SkippedWorkflowRunIds::none(),
            },
        )
        .await
        .unwrap();
        let wu = &claimed.claimed[0];
        let begun = begin_wake_up(
            &pool,
            StatementLog::Off,
            &BeginWakeUpRequest {
                workflow_run_id: wu.workflow_run_id,
                retention_class_id: rc_id,
                worker_id: ids.worker_id,
                claim_generation: wu.claim_generation,
                served_version_ids: Some(vec![v_id]),
                crash_limit: Some(3),
            },
        )
        .await
        .unwrap();
        assert!(matches!(begun, BeginWakeUpOutcome::Begun(_)));

        let hosted = HostedWakeUp {
            dispatch: None,
            workflow_run_id: run_id,
            retention_class_id: rc_id,
            worker_id: ids.worker_id,
            claim_generation: wu.claim_generation,
            seat_kind: WakeUpSeatKind::Alone,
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
                "SELECT count(*) FROM horsies_workflow_run_wake_ups \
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

    #[tokio::test]
    async fn wake_up_host_time_limit_cancels_blocked_database_step_via_pg_cancel_backend() {
        let db = TestDatabase::create().await;
        db.client()
            .batch_execute(
                "CREATE TABLE host_lock_target (id integer PRIMARY KEY, v integer NOT NULL); \
                 INSERT INTO host_lock_target (id, v) VALUES (1, 1);",
            )
            .await
            .unwrap();

        let blocker = crate::test_support::connect(db.url()).await;
        blocker.batch_execute("BEGIN").await.unwrap();
        let _: i32 = blocker
            .query_one(
                "SELECT v FROM host_lock_target WHERE id = 1 FOR UPDATE",
                &[],
            )
            .await
            .unwrap()
            .get(0);

        let control_pool = Arc::new(core_pool_for_test_url(db.url()));
        let blocked_url = db.url().to_owned();

        let body_dropped = Arc::new(AtomicBool::new(false));
        let committer = MockCommitter {
            body_dropped_flag: Arc::clone(&body_dropped),
            observed_body_dropped_at_commit: Arc::new(AtomicBool::new(false)),
            commit_calls: Arc::new(AtomicUsize::new(0)),
            reconcile_calls: Arc::new(AtomicUsize::new(0)),
            fail_first_with_outcome_unknown: false,
            reconcile_resolution: LostReplyResolution::AlreadySettled {
                wake_up_ended_how: Some(SeatEndCode::TimeLimitAloneInOwnCode),
                run_state: WorkflowRunState::Active,
                run_ended_at: None,
            },
        };
        let hosted = HostedWakeUp {
            dispatch: None,
            workflow_run_id: Uuid::new_v4(),
            retention_class_id: 1,
            worker_id: 1,
            claim_generation: 1,
            seat_kind: WakeUpSeatKind::Alone,
            policy: WakeUpPolicy::new(
                Duration::from_millis(180),
                Duration::from_millis(50),
                Duration::from_millis(20),
                Duration::from_secs(2),
                3,
            )
            .unwrap(),
        };
        let (_tx, mut rx) = mpsc::channel(4);
        let cp = Arc::clone(&control_pool);
        let bd = Arc::clone(&body_dropped);
        // The SQLSTATE that ended the body's blocked statement, read after
        // the turn: an assertion inside the body would panic in its task,
        // which the host has already stopped.
        let ended_by = Arc::new(std::sync::Mutex::new(None::<String>));
        let body_ended_by = Arc::clone(&ended_by);
        let started = Instant::now();

        let out = WakeUpHost::run_turn(&hosted, &committer, &mut rx, move |ctx| {
            let cp = Arc::clone(&cp);
            let url = blocked_url.clone();
            let drop_rec = DropRecorder(Arc::clone(&bd));
            let ended_by = Arc::clone(&body_ended_by);
            async move {
                let _drop_rec = drop_rec;
                let client = crate::test_support::connect(&url).await;
                let pid: i32 = client
                    .query_one("SELECT pg_backend_pid()", &[])
                    .await
                    .unwrap()
                    .get(0);
                let _phase = ctx.phase.enter(WakeUpPhase::DatabaseStepUserSql);
                let _hook = ctx.register_active_db_backend(cp, pid, StatementLog::Off);
                // Blocked on `blocker`'s row lock until WakeUpHost fires pg_cancel_backend!
                let code = match client
                    .execute("UPDATE host_lock_target SET v = 99 WHERE id = 1", &[])
                    .await
                {
                    Ok(rows) => format!("the blocked update ended with {rows} rows"),
                    Err(error) => match error.code() {
                        Some(code) => code.code().to_owned(),
                        None => format!("an error with no SQLSTATE: {error}"),
                    },
                };
                *ended_by.lock().expect("the ended-by slot") = Some(code);
                WakeUpBodyDecision::Yield { steps_recorded: 0 }
            }
        })
        .await
        .expect("host turn should finish cleanly within cancel_grace");
        assert_eq!(
            ended_by.lock().expect("the ended-by slot").as_deref(),
            Some("57014"),
            "the server cancelled the blocked statement (query_canceled)"
        );

        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(2),
            "pg_cancel_backend must unblock within cancel_grace, took {elapsed:?}"
        );
        assert!(matches!(
            out,
            WakeUpTurnOutcome::Ended {
                ref frame,
                ..
            } if frame.ended_how == SeatEndCode::TimeLimitAloneInOwnCode.to_db_code()
                && frame.phase_at_end == WakeUpPhase::DatabaseStepUserSql
        ));

        blocker.batch_execute("COMMIT").await.unwrap();
        control_pool.close();
        db.drop().await;
    }
}
