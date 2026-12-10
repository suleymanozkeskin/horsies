//! Worker liveness: HOT worker beat writes, strictly monotonic beat counter,
//! lock-free claim gate, drain polling, release-line watch, and seat-occupant
//! lease calculation.
//!
//! Each live worker holds one row in `horsies_workers` allocated from
//! `horsies_worker_id` at registration. Every `beat_interval`, the worker
//! increments its in-memory `beat_count` before sending a HOT update:
//!
//! ```sql
//! UPDATE horsies_workers
//! SET beat_count = $2, alive_at = horsies_now()
//! WHERE worker_id = $1 AND dead_at IS NULL
//! RETURNING drain_requested_at
//! ```
//!
//! - One returned row confirms the worker is still live (`BeatOutcome::Alive`)
//!   and delivers any operator drain request (`drain_requested_at`).
//! - Zero returned rows prove a reaper already declared this worker dead
//!   (`BeatOutcome::DeclaredDead`); the worker immediately closes its claim
//!   gate, kills held child processes, and stops itself.
//! - The local monotonic clock (`Instant`) tracks the send time of the last
//!   committed beat. If `self_stop_after` elapses without a committed beat, the
//!   watchdog closes the claim gate, kills held children, and exits before any
//!   peer's `death_span` (`self_stop_after + beat_interval + child_kill_wait +
//!   liveness_margin`) can expire.

mod line_watch;

#[cfg(test)]
mod fault_tests;
#[cfg(test)]
mod tests;

pub use line_watch::RELEASE_LINE_SUPERSEDED_EXIT_CODE;
pub(crate) use line_watch::{LineSeen, LineWatch, LineWatcher};

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::broker::core_rows::{column, first_row, RowDecodeError, StatementLog};
use crate::broker::error::is_retryable_statement_failure;
use crate::broker::release_line::{LineStage, ReleaseLine, RELEASE_LINE};
use crate::core::config::recovery::RecoveryConfig;
use crate::core::config::ByteSize;
use crate::core::defaults::{
    CHILD_KILL_WAIT_MS, DEFAULT_BEAT_INTERVAL_MS, DEFAULT_LIVENESS_MARGIN_MS,
    DEFAULT_SELF_STOP_AFTER_MS,
};
use crate::db::{
    CheckoutClass, CorePool, ParameterType, StatementFailure, TypedStatement, WorkDeadline,
};
use crate::worker::executor::protocol::{RunLeaseMs, MAX_RUN_LEASE_MS};

/// Public worker exit code when the liveness watchdog triggers a self-stop
/// (beat silence past `self_stop_after`, host suspend past `self_stop_after`,
/// or reaper declared this worker dead).
pub const SELF_STOPPED_BY_LIVENESS_EXIT_CODE: i32 = 5;

/// Default polling interval of the monotonic liveness watchdog thread (100 ms).
pub const DEFAULT_WATCH_INTERVAL: Duration = Duration::from_millis(100);

/// Default duration waiting for a killed child process to exit before marking
/// its exit `NOT_SEEN` and stopping lease frames (5 s).
pub const CHILD_KILL_WAIT: Duration = Duration::from_millis(CHILD_KILL_WAIT_MS);

/// HOT beat update on `horsies_workers`. Updates only non-indexed columns
/// (`beat_count`, `alive_at`) while `dead_at IS NULL` and returns any pending
/// `drain_requested_at`.
static WRITE_WORKER_BEAT: TypedStatement = TypedStatement::new(
    "write_worker_beat",
    "UPDATE horsies_workers \
     SET beat_count = $2, alive_at = horsies_now() \
     WHERE worker_id = $1 AND dead_at IS NULL \
     RETURNING drain_requested_at",
    &[ParameterType::Int4, ParameterType::Int8],
);

/// Read the stored release line stage without touching `pg_locks`.
static READ_RELEASE_LINE_STAGE: TypedStatement = TypedStatement::new(
    "read_release_line_stage",
    "SELECT state, settled_line, target_line FROM horsies_release_line_stage()",
    &[],
);

/// Invalid worker liveness timing configuration.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LivenessTimingError {
    #[error("beat_interval must be greater than zero")]
    ZeroBeatInterval,
    #[error("self_stop_after ({self_stop_after:?}) must strictly exceed beat_interval ({beat_interval:?})")]
    SelfStopNotAboveBeatInterval {
        self_stop_after: Duration,
        beat_interval: Duration,
    },
    #[error("liveness_margin must be greater than zero")]
    ZeroLivenessMargin,
    #[error("child_kill_wait must be greater than zero")]
    ZeroChildKillWait,
}

/// Validated worker liveness timing parameters.
///
/// The timing invariant guarantees that a silent worker stops itself and kills
/// its child processes strictly before a peer can declare it dead:
///
/// ```text
/// death_span = self_stop_after + beat_interval + child_kill_wait + liveness_margin
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerLivenessTiming {
    /// Cadence between worker beats (`T_beat`).
    pub beat_interval: Duration,
    /// Monotonic silence bound after which the worker stops itself (`T_self`).
    pub self_stop_after: Duration,
    /// Safety margin added on top of self-stop, beat interval, and kill wait (`T_margin`).
    pub liveness_margin: Duration,
    /// Bound waiting for killed child processes to exit (`T_kill`, default `CHILD_KILL_WAIT`).
    pub child_kill_wait: Duration,
}

impl Default for WorkerLivenessTiming {
    fn default() -> Self {
        Self {
            beat_interval: Duration::from_millis(DEFAULT_BEAT_INTERVAL_MS),
            self_stop_after: Duration::from_millis(DEFAULT_SELF_STOP_AFTER_MS),
            liveness_margin: Duration::from_millis(DEFAULT_LIVENESS_MARGIN_MS),
            child_kill_wait: CHILD_KILL_WAIT,
        }
    }
}

impl WorkerLivenessTiming {
    /// Constructs and validates worker liveness timing with an explicit
    /// `child_kill_wait`.
    pub fn new(
        beat_interval: Duration,
        self_stop_after: Duration,
        liveness_margin: Duration,
        child_kill_wait: Duration,
    ) -> Result<Self, LivenessTimingError> {
        if beat_interval.is_zero() {
            return Err(LivenessTimingError::ZeroBeatInterval);
        }
        if self_stop_after <= beat_interval {
            return Err(LivenessTimingError::SelfStopNotAboveBeatInterval {
                self_stop_after,
                beat_interval,
            });
        }
        if liveness_margin.is_zero() {
            return Err(LivenessTimingError::ZeroLivenessMargin);
        }
        if child_kill_wait.is_zero() {
            return Err(LivenessTimingError::ZeroChildKillWait);
        }
        Ok(Self {
            beat_interval,
            self_stop_after,
            liveness_margin,
            child_kill_wait,
        })
    }

    /// Constructs timing with the default [`CHILD_KILL_WAIT`] (5 s).
    pub fn with_default_kill_wait(
        beat_interval: Duration,
        self_stop_after: Duration,
        liveness_margin: Duration,
    ) -> Result<Self, LivenessTimingError> {
        Self::new(
            beat_interval,
            self_stop_after,
            liveness_margin,
            CHILD_KILL_WAIT,
        )
    }

    /// Derives worker liveness timing from a validated [`RecoveryConfig`].
    pub fn from_recovery_config(config: &RecoveryConfig) -> Result<Self, LivenessTimingError> {
        Self::with_default_kill_wait(
            Duration::from_millis(config.beat_interval_ms),
            Duration::from_millis(config.self_stop_after_ms),
            Duration::from_millis(config.liveness_margin_ms),
        )
    }

    /// Total monotonic span (`T_dead`) a worker's `beat_count` must remain
    /// unchanged before peers may declare it dead:
    /// `self_stop_after + beat_interval + child_kill_wait + liveness_margin`.
    pub fn death_span(&self) -> Duration {
        self.self_stop_after
            .saturating_add(self.beat_interval)
            .saturating_add(self.child_kill_wait)
            .saturating_add(self.liveness_margin)
    }
}

/// Why the end path of the worker asks the worker to stop by the liveness
/// rule: an attempt end that the worker cannot keep or cannot write within
/// its self-stop bound. The worker then stops as at a beat silence (claim
/// gate closed, children killed, exit 5), and the reaper recovers the row
/// strictly after the stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndPathStop {
    /// The end of `task_run_id` was held for `held_for`, at least
    /// `self_stop_after` (`T_self`), and no send of it applied.
    PastSelfStop {
        task_run_id: Uuid,
        held_for: Duration,
        self_stop_after: Duration,
    },
    /// The end of `task_run_id` would pass the count bound of the held end
    /// store: `held` ends are held, and `bound` is the most.
    StoreCountAtBound {
        task_run_id: Uuid,
        held: usize,
        bound: NonZeroUsize,
    },
    /// The end of `task_run_id`, of `needed` bytes, would pass the byte
    /// bound of the held end store: `held_bytes` are held, and `bound` is
    /// the most.
    StoreBytesAtBound {
        task_run_id: Uuid,
        held_bytes: ByteSize,
        needed: ByteSize,
        bound: ByteSize,
    },
}

impl std::fmt::Display for EndPathStop {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PastSelfStop {
                task_run_id,
                held_for,
                self_stop_after,
            } => write!(
                formatter,
                "the end of task run {task_run_id} was held for {:.3}s, past self_stop_after \
                 {:.3}s, and no send of it applied",
                held_for.as_secs_f64(),
                self_stop_after.as_secs_f64(),
            ),
            Self::StoreCountAtBound {
                task_run_id,
                held,
                bound,
            } => write!(
                formatter,
                "the end of task run {task_run_id} does not fit the held end store: {held} ends \
                 are held, the most is {bound}",
            ),
            Self::StoreBytesAtBound {
                task_run_id,
                held_bytes,
                needed,
                bound,
            } => write!(
                formatter,
                "the end of task run {task_run_id} ({} bytes) does not fit the held end store: \
                 {} bytes are held, the most is {} bytes",
                needed.size_bytes(),
                held_bytes.size_bytes(),
                bound.size_bytes(),
            ),
        }
    }
}

/// Whether an [`EndPathStop`] was requested on this worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndPathStopSeen {
    /// The end path asked for no stop.
    NotRequested,
    /// The end path asked for a stop; the first request is kept.
    Requested(EndPathStop),
}

/// The answer to [`LivenessGate::request_end_path_stop`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndPathStopRequest {
    /// This request is the first: its cause is the one the watchdog reads.
    First,
    /// An earlier request is kept, with its own cause.
    AlreadyRequested(EndPathStop),
}

/// Result of a single worker beat statement against `horsies_workers`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BeatOutcome {
    /// The worker row is still alive (`dead_at IS NULL`); carries any pending
    /// operator drain request timestamp.
    Alive {
        drain_requested_at: Option<DateTime<Utc>>,
    },
    /// Zero rows matched: a reaper already set `dead_at` on this worker row.
    DeclaredDead,
}

/// Errors returned by worker beat writes or release-line stage probes.
#[derive(Debug, thiserror::Error)]
pub enum BeatError {
    #[error("worker beat statement failed: {0}")]
    Statement(#[from] StatementFailure),
    #[error("worker beat row decode failed: {0}")]
    RowDecode(#[from] RowDecodeError),
    #[error("beat_count must be non-negative, got {beat_count}")]
    InvalidBeatCount { beat_count: i64 },
}

impl BeatError {
    /// Whether retrying the beat can succeed.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Statement(failure) => is_retryable_statement_failure(failure),
            Self::RowDecode(_) | Self::InvalidBeatCount { .. } => false,
        }
    }
}

/// Executes one HOT beat update on `horsies_workers` for `worker_id` with
/// strictly monotonic `beat_count`.
///
/// Returns [`BeatOutcome::Alive`] when the worker row is live (`dead_at IS
/// NULL`), carrying `drain_requested_at`, or [`BeatOutcome::DeclaredDead`]
/// when zero rows matched.
pub async fn write_worker_beat(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    beat_count: i64,
    deadline: WorkDeadline,
) -> Result<BeatOutcome, BeatError> {
    if beat_count < 0 {
        return Err(BeatError::InvalidBeatCount { beat_count });
    }
    let statement = &WRITE_WORKER_BEAT;
    let bound = statement
        .bind()
        .value(&worker_id)
        .value(&beat_count)
        .finish();
    log.log(statement);
    let rows = pool
        .query(CheckoutClass::Reserved, &bound, deadline)
        .await?;
    match rows.len() {
        0 => Ok(BeatOutcome::DeclaredDead),
        1 => {
            let row = first_row(rows).ok_or(RowDecodeError::NoRow {
                statement: statement.name(),
            })?;
            let drain_requested_at: Option<DateTime<Utc>> =
                column(&row, statement, "drain_requested_at")?;
            Ok(BeatOutcome::Alive { drain_requested_at })
        }
        other => Err(BeatError::RowDecode(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("expected 0 or 1 rows for worker_id {worker_id}, got {other}"),
        })),
    }
}

/// Reads the stored release line stage via `horsies_release_line_stage()`.
pub(crate) async fn read_release_line_stage(
    pool: &CorePool,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<LineStage, BeatError> {
    let statement = &READ_RELEASE_LINE_STAGE;
    let bound = statement.bind().finish();
    log.log(statement);
    let rows = pool
        .query(CheckoutClass::Reserved, &bound, deadline)
        .await?;
    let Some(row) = first_row(rows) else {
        return Ok(LineStage::NotSettled);
    };
    let state: String = column(&row, statement, "state")?;
    let settled_line: i32 = column(&row, statement, "settled_line")?;
    let target_line: Option<i32> = column(&row, statement, "target_line")?;
    LineStage::decode(&state, settled_line, target_line).map_err(|reason| {
        BeatError::RowDecode(RowDecodeError::Shape {
            statement: statement.name(),
            reason,
        })
    })
}

/// Probes `horsies_release_line_stage()` and feeds the stage into `watcher`.
pub(crate) async fn check_release_line_stage(
    pool: &CorePool,
    log: StatementLog,
    watcher: &LineWatcher,
    deadline: WorkDeadline,
) -> Result<LineSeen, BeatError> {
    let stage = read_release_line_stage(pool, log, deadline).await?;
    watcher.note(stage);
    Ok(watcher.seen())
}

/// Computes the remaining seat-occupant lease duration at `now` given the
/// local monotonic send instant of the last committed beat (`last_beat_sent`)
/// and the worker's `self_stop_after` bound:
///
/// `self_stop_after.checked_sub(now.saturating_duration_since(last_beat_sent))`
///
/// Returns `None` once elapsed monotonic time exceeds `self_stop_after`.
pub fn compute_seat_occupant_lease(
    now: Instant,
    last_beat_sent: Instant,
    self_stop_after: Duration,
) -> Option<Duration> {
    self_stop_after.checked_sub(now.saturating_duration_since(last_beat_sent))
}

/// Converts [`compute_seat_occupant_lease`] into a wire [`RunLeaseMs`] value,
/// rounding whole milliseconds down and clamping to [`MAX_RUN_LEASE_MS`] (0 ms
/// once expired).
pub fn seat_occupant_run_lease_ms(
    now: Instant,
    last_beat_sent: Instant,
    self_stop_after: Duration,
) -> RunLeaseMs {
    let remaining =
        compute_seat_occupant_lease(now, last_beat_sent, self_stop_after).unwrap_or(Duration::ZERO);
    let ms = u64::try_from(remaining.as_millis())
        .unwrap_or(u64::MAX)
        .min(MAX_RUN_LEASE_MS);
    RunLeaseMs::new(ms).expect("ms is clamped to MAX_RUN_LEASE_MS")
}

struct LivenessInner {
    origin: Instant,
    last_committed_beat_ns: AtomicU64,
    beat_count: AtomicI64,
    claim_allowed: AtomicBool,
    declared_dead: AtomicBool,
    drain_requested_at: OnceLock<DateTime<Utc>>,
    drain_token: CancellationToken,
    line_watcher: LineWatcher,
    end_path_stop: OnceLock<EndPathStop>,
}

impl LivenessInner {
    fn new_at(
        initial_beat_sent_at: Instant,
        release_line: ReleaseLine,
        drain_token: CancellationToken,
    ) -> Self {
        let line_watcher = LineWatcher::new(release_line, drain_token.clone());
        Self {
            origin: initial_beat_sent_at,
            last_committed_beat_ns: AtomicU64::new(0),
            beat_count: AtomicI64::new(0),
            claim_allowed: AtomicBool::new(true),
            declared_dead: AtomicBool::new(false),
            drain_requested_at: OnceLock::new(),
            drain_token,
            line_watcher,
            end_path_stop: OnceLock::new(),
        }
    }

    fn is_claim_allowed(&self) -> bool {
        self.claim_allowed.load(Ordering::Acquire)
    }

    fn close_claim_gate(&self) {
        self.claim_allowed.store(false, Ordering::Release);
    }

    fn mark_drain_requested(&self, requested_at: DateTime<Utc>) -> bool {
        let first = self.drain_requested_at.set(requested_at).is_ok();
        self.close_claim_gate();
        self.drain_token.cancel();
        first
    }

    fn drain_requested_at(&self) -> Option<DateTime<Utc>> {
        self.drain_requested_at.get().copied()
    }

    fn drain_token(&self) -> CancellationToken {
        self.drain_token.clone()
    }

    fn last_committed_beat_sent_at(&self) -> Instant {
        let offset_ns = self.last_committed_beat_ns.load(Ordering::Acquire);
        self.origin + Duration::from_nanos(offset_ns)
    }

    fn record_committed_beat(&self, sent_at: Instant) {
        let offset_ns = sent_at
            .saturating_duration_since(self.origin)
            .as_nanos()
            .min(u128::from(u64::MAX)) as u64;
        self.last_committed_beat_ns
            .fetch_max(offset_ns, Ordering::AcqRel);
    }

    fn next_beat_count(&self) -> i64 {
        let previous = self.beat_count.fetch_add(1, Ordering::AcqRel);
        previous.saturating_add(1)
    }

    fn current_beat_count(&self) -> i64 {
        self.beat_count.load(Ordering::Acquire)
    }

    fn mark_declared_dead(&self) {
        self.close_claim_gate();
        self.declared_dead.store(true, Ordering::Release);
    }

    fn is_declared_dead(&self) -> bool {
        self.declared_dead.load(Ordering::Acquire)
    }

    fn request_end_path_stop(&self, cause: EndPathStop) -> EndPathStopRequest {
        self.close_claim_gate();
        match self.end_path_stop.set(cause) {
            Ok(()) => EndPathStopRequest::First,
            Err(_not_first) => match self.end_path_stop.get() {
                Some(kept) => EndPathStopRequest::AlreadyRequested(*kept),
                None => unreachable!("a OnceLock that refused a value holds one"),
            },
        }
    }

    fn end_path_stop(&self) -> EndPathStopSeen {
        match self.end_path_stop.get() {
            Some(cause) => EndPathStopSeen::Requested(*cause),
            None => EndPathStopSeen::NotRequested,
        }
    }
}

/// Lock-free shared worker liveness state.
///
/// Tracks the strictly monotonic beat counter, the local monotonic send instant
/// of the last committed beat, the claim admission gate, operator drain state,
/// reaper death signal, and release-line watcher.
#[derive(Clone)]
pub struct LivenessState(Arc<LivenessInner>);

/// Lightweight cloneable handle to the shared lock-free claim gate and liveness
/// state, handed to the claim loop and shutdown coordinators.
#[derive(Clone)]
pub struct LivenessGate(Arc<LivenessInner>);

impl LivenessState {
    /// Creates a new liveness state anchored at `Instant::now()`, watching the
    /// build's [`RELEASE_LINE`].
    pub fn new(drain_token: CancellationToken) -> Self {
        Self::new_at(Instant::now(), RELEASE_LINE, drain_token)
    }

    /// Creates a new liveness state anchored at an explicit monotonic instant
    /// and release line.
    pub fn new_at(
        initial_beat_sent_at: Instant,
        release_line: ReleaseLine,
        drain_token: CancellationToken,
    ) -> Self {
        Self(Arc::new(LivenessInner::new_at(
            initial_beat_sent_at,
            release_line,
            drain_token,
        )))
    }

    /// Returns a cloneable [`LivenessGate`] sharing this liveness state.
    pub fn gate(&self) -> LivenessGate {
        LivenessGate(Arc::clone(&self.0))
    }

    /// Whether the worker is currently permitted to claim new attempts or
    /// wake-ups.
    pub fn is_claim_allowed(&self) -> bool {
        self.0.is_claim_allowed()
    }

    /// Immediately closes the claim gate so no further claims can start.
    pub fn close_claim_gate(&self) {
        self.0.close_claim_gate();
    }

    /// Records an operator drain request observed on a beat, closing the claim
    /// gate and cancelling the drain token. Returns `true` on the first call.
    pub fn mark_drain_requested(&self, requested_at: DateTime<Utc>) -> bool {
        self.0.mark_drain_requested(requested_at)
    }

    /// Returns the drain request timestamp if drain has been requested.
    pub fn drain_requested_at(&self) -> Option<DateTime<Utc>> {
        self.0.drain_requested_at()
    }

    /// Returns a clone of the graceful drain [`CancellationToken`].
    pub fn drain_token(&self) -> CancellationToken {
        self.0.drain_token()
    }

    /// Local monotonic instant at which the last committed beat was sent.
    pub fn last_committed_beat_sent_at(&self) -> Instant {
        self.0.last_committed_beat_sent_at()
    }

    /// Advances `last_committed_beat_sent_at` after a beat commits `Alive`.
    pub fn record_committed_beat(&self, sent_at: Instant) {
        self.0.record_committed_beat(sent_at);
    }

    /// Allocates the next strictly increasing `beat_count` value (`1, 2, 3, ...`).
    ///
    /// Call before sending each beat so a lost or ambiguous commit never
    /// repeats a counter value.
    pub fn next_beat_count(&self) -> i64 {
        self.0.next_beat_count()
    }

    /// Returns the most recently allocated `beat_count` (0 before any beat).
    pub fn current_beat_count(&self) -> i64 {
        self.0.current_beat_count()
    }

    /// Marks that a reaper declared this worker dead (0 rows on beat update)
    /// and closes the claim gate immediately.
    pub fn mark_declared_dead(&self) {
        self.0.mark_declared_dead();
    }

    /// Whether a beat observed zero rows (`BeatOutcome::DeclaredDead`).
    pub fn is_declared_dead(&self) -> bool {
        self.0.is_declared_dead()
    }

    /// Whether the end path asked the worker to stop by the liveness rule
    /// ([`LivenessGate::request_end_path_stop`]). Read by the watchdog.
    pub fn end_path_stop(&self) -> EndPathStopSeen {
        self.0.end_path_stop()
    }

    /// Returns the shared release-line watcher.
    pub(crate) fn line_watcher(&self) -> &LineWatcher {
        &self.0.line_watcher
    }
}

impl LivenessGate {
    /// Whether the worker is currently permitted to claim new work.
    pub fn is_claim_allowed(&self) -> bool {
        self.0.is_claim_allowed()
    }

    /// Immediately closes the claim gate so no further claims can start.
    pub fn close_claim_gate(&self) {
        self.0.close_claim_gate();
    }

    /// Records an operator drain request, closing the claim gate and cancelling
    /// the drain token. Returns `true` on the first transition into drain.
    pub fn mark_drain_requested(&self, requested_at: DateTime<Utc>) -> bool {
        self.0.mark_drain_requested(requested_at)
    }

    /// Returns the observed operator drain request timestamp, if any.
    pub fn drain_requested_at(&self) -> Option<DateTime<Utc>> {
        self.0.drain_requested_at()
    }

    /// Returns a clone of the graceful drain [`CancellationToken`].
    pub fn drain_token(&self) -> CancellationToken {
        self.0.drain_token()
    }

    /// Local monotonic instant at which the last committed beat was sent.
    pub fn last_committed_beat_sent_at(&self) -> Instant {
        self.0.last_committed_beat_sent_at()
    }

    /// Allocates the next strictly increasing `beat_count` value.
    pub fn next_beat_count(&self) -> i64 {
        self.0.next_beat_count()
    }

    /// Returns the most recently allocated `beat_count`.
    pub fn current_beat_count(&self) -> i64 {
        self.0.current_beat_count()
    }

    /// Marks that a reaper declared this worker dead and closes the claim gate.
    pub fn mark_declared_dead(&self) {
        self.0.mark_declared_dead();
    }

    /// Whether a beat observed zero rows (`BeatOutcome::DeclaredDead`).
    pub fn is_declared_dead(&self) -> bool {
        self.0.is_declared_dead()
    }

    /// Ask the worker to stop by the liveness rule for `cause`: closes the
    /// claim gate now and records the first cause; the watchdog reads it at
    /// its next tick and stops the worker with exit 5. Never waits.
    pub fn request_end_path_stop(&self, cause: EndPathStop) -> EndPathStopRequest {
        self.0.request_end_path_stop(cause)
    }

    /// Whether the end path asked the worker to stop by the liveness rule.
    pub fn end_path_stop(&self) -> EndPathStopSeen {
        self.0.end_path_stop()
    }
}

impl std::fmt::Debug for LivenessGate {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LivenessGate")
            .field("claim_allowed", &self.is_claim_allowed())
            .field("declared_dead", &self.is_declared_dead())
            .field("end_path_stop", &self.end_path_stop())
            .finish_non_exhaustive()
    }
}
