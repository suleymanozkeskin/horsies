//! Worker liveness: HOT worker beat writes, strictly monotonic beat counter,
//! lock-free claim gate, drain polling, and seat-occupant lease calculation.
//!
//! Each live worker holds one row in `perennial_workers` allocated from
//! `perennial_worker_id` at registration. Every `beat_interval`, the worker
//! increments its in-memory `beat_count` before sending a HOT update:
//!
//! ```sql
//! UPDATE perennial_workers
//! SET beat_count = $2, alive_at = perennial_now()
//! WHERE worker_id = $1 AND dead_at IS NULL AND stopped_at IS NULL
//! RETURNING drain_requested_at
//! ```
//!
//! - One returned row confirms the worker is still live (`BeatOutcome::Alive`)
//!   and delivers any operator drain request (`drain_requested_at`).
//! - Zero returned rows prove a reaper already declared this worker dead
//!   (`BeatOutcome::DeclaredDead`); the worker immediately closes its claim
//!   gate, kills held child processes, and stops itself.
//! - A beat commits only when every database path of the worker answers: the
//!   main URL of the beat and, when the session URL differs, a session check
//!   on the session URL. A failed path closes the claim gate until a later
//!   beat answers on both paths.
//! - The local monotonic clock (`Instant`) tracks the send time of the last
//!   committed beat. If `self_stop_after` elapses without a committed beat, the
//!   watchdog closes the claim gate, kills held children, and exits before its
//!   own `death_span` (`self_stop_after + beat_interval + child_kill_wait +
//!   liveness_margin`) can expire. The worker registers that span, and every
//!   peer judges it by it.

#[cfg(test)]
mod fault_tests;
#[cfg(test)]
mod tests;

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use tokio_util::sync::CancellationToken;

use crate::broker::core_rows::{column, first_row, RowDecodeError, StatementLog};
use crate::broker::error::is_retryable_statement_failure;
use crate::broker::migrations::chain::minimum_admits_build;
use crate::core::config::recovery::RecoveryConfig;
use crate::core::config::ByteSize;
use crate::core::defaults::{
    CHILD_KILL_WAIT_MICROS, DEFAULT_BEAT_INTERVAL_MICROS, DEFAULT_LIVENESS_MARGIN_MICROS,
    DEFAULT_SELF_STOP_AFTER_MICROS,
};
use crate::db::{
    CheckoutClass, CorePool, ParameterType, StatementFailure, TypedStatement, WorkDeadline,
};
#[cfg(test)]
use crate::worker::executor::protocol::{RunLeaseMicros, MAX_RUN_LEASE_MICROS};
use crate::worker::held_ends::EndSubject;

/// Public worker exit code when the liveness watchdog triggers a self-stop
/// (beat silence past `self_stop_after`, host suspend past `self_stop_after`,
/// or reaper declared this worker dead).
pub const SELF_STOPPED_BY_LIVENESS_EXIT_CODE: i32 = 5;

/// Default polling interval of the monotonic liveness watchdog thread (100 ms).
pub const DEFAULT_WATCH_INTERVAL: Duration = Duration::from_millis(100);

/// Default duration waiting for a killed child process to exit before marking
/// its exit `NOT_SEEN` and stopping lease frames (5 s).
pub const CHILD_KILL_WAIT: Duration = Duration::from_micros(CHILD_KILL_WAIT_MICROS);

/// HOT beat update on `perennial_workers`. Updates only non-indexed columns
/// (`beat_count`, `alive_at`) while `dead_at IS NULL AND stopped_at IS NULL` and returns any pending
/// `drain_requested_at`, and the newest version and the highest
/// `min_compatible_version` of `perennial_migrations` (two scalar reads of a
/// table of a few rows, in the same round trip).
static WRITE_WORKER_BEAT: TypedStatement = TypedStatement::new(
    "write_worker_beat",
    "UPDATE perennial.perennial_workers \
     SET beat_count = $2, alive_at = perennial.perennial_now() \
     WHERE worker_id = $1 AND dead_at IS NULL AND stopped_at IS NULL \
     RETURNING drain_requested_at, \
         (SELECT max(version) FROM perennial.perennial_migrations) AS newest_version, \
         (SELECT max(min_compatible_version) FROM perennial.perennial_migrations) AS newest_minimum",
    &[ParameterType::Int4, ParameterType::Int8],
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
            beat_interval: Duration::from_micros(DEFAULT_BEAT_INTERVAL_MICROS),
            self_stop_after: Duration::from_micros(DEFAULT_SELF_STOP_AFTER_MICROS),
            liveness_margin: Duration::from_micros(DEFAULT_LIVENESS_MARGIN_MICROS),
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
            Duration::from_micros(config.beat_interval_micros),
            Duration::from_micros(config.self_stop_after_micros),
            Duration::from_micros(config.liveness_margin_micros),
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

    /// The span between the declaration of the death of this worker and the
    /// settlement of its begun work: `beat_interval + child_kill_wait`. A worker
    /// that still runs, because its clocks did not show how long it stood still,
    /// learns of its death at its next beat and then kills its children. So no
    /// retry of its work begins beside them.
    pub fn settle_span(&self) -> Duration {
        self.beat_interval.saturating_add(self.child_kill_wait)
    }
}

/// The wait of the recovery loop between two turns: the shortest of the check
/// interval, the claim lease and the beat interval, all above zero (the config
/// bounds are one second and up). A claim lease that passes is then seen
/// within one more lease. A beat count changes at most once per beat interval,
/// so a turn at that rate sees each change ([`LostWorkerTimes`] says when a dead
/// worker is recovered). Pure.
pub fn recovery_turn_interval(
    check_interval: Duration,
    claim_lease: Duration,
    beat_interval: Duration,
) -> Duration {
    check_interval.min(claim_lease).min(beat_interval)
}

/// The recovery turns that [`LostWorkerTimes::recovered_within`] counts: one until
/// a reaper reads the last beat count, one until the turn that declares the death,
/// and one for the run time of the turns themselves.
pub const RECOVERY_TURNS_OF_A_LOST_WORKER: u32 = 3;

/// The times from the last beat of a lost worker to the recovery of its work, as
/// a worker with the same settings recovers it. The one home of the bound that
/// `check` prints and that the page on heartbeats states.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LostWorkerTimes {
    pub timing: WorkerLivenessTiming,
    /// The wait between two recovery turns ([`recovery_turn_interval`]).
    pub recovery_turn: Duration,
}

impl LostWorkerTimes {
    /// The times of a worker of the validated `config`.
    ///
    /// Errors: the liveness timing of the config is refused.
    pub fn from_recovery_config(config: &RecoveryConfig) -> Result<Self, LivenessTimingError> {
        let timing = WorkerLivenessTiming::from_recovery_config(config)?;
        Ok(Self {
            timing,
            recovery_turn: recovery_turn_interval(
                Duration::from_micros(config.check_interval_micros),
                Duration::from_micros(config.claim_lease_micros),
                timing.beat_interval,
            ),
        })
    }

    /// The longest time from the last beat to the recovery of the running work:
    /// the death span, the settle span and
    /// [`RECOVERY_TURNS_OF_A_LOST_WORKER`] recovery turns.
    ///
    /// The turns before the death do not add up, because each one reads the clock:
    /// the first read of the last count and the declaration each wait for one turn
    /// at most. The reaper wakes at the end of the settle span, so no turn waits
    /// there. The third turn covers the run time of the three turns that count, so
    /// the bound holds while a turn takes at most a third of its interval. It also
    /// needs a live worker with these settings that reaches the database. With a
    /// `self_stop_after` of 150 s and a `liveness_margin` of 10 s the bound is 320 s;
    /// measured: 276 s after a cut of the network, so at most 306 s after the last beat,
    /// which is up to one beat interval older than the cut. Pure.
    pub fn recovered_within(&self) -> Duration {
        self.timing
            .death_span()
            .saturating_add(self.timing.settle_span())
            .saturating_add(
                self.recovery_turn
                    .saturating_mul(RECOVERY_TURNS_OF_A_LOST_WORKER),
            )
    }
}

/// Why the end path of the worker asks the worker to stop by the liveness
/// rule: an attempt end or a wake-up end that the worker cannot keep or
/// cannot write within its self-stop bound. The worker then stops as at a
/// beat silence (claim gate closed, children killed, exit 5), and the
/// reaper recovers the row strictly after the stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndPathStop {
    /// The end of `subject` was held for `held_for`, no send of it applied,
    /// and the database gave no answer about it for `self_stop_after`
    /// (`T_self`).
    PastSelfStop {
        subject: EndSubject,
        held_for: Duration,
        self_stop_after: Duration,
    },
    /// A send did not write the end of `subject`, of `needed` bytes, and the
    /// end would pass the byte bound of the held end store: ends of
    /// `kept_bytes` wait for a resend, and `bound` is the most.
    StoreAtByteBound {
        subject: EndSubject,
        kept_bytes: ByteSize,
        needed: ByteSize,
        bound: ByteSize,
    },
}

impl std::fmt::Display for EndPathStop {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PastSelfStop {
                subject,
                held_for,
                self_stop_after,
            } => write!(
                formatter,
                "the end of {subject} was held for {:.3}s and no send of it applied; the \
                 database gave no answer about it for self_stop_after {:.3}s",
                held_for.as_secs_f64(),
                self_stop_after.as_secs_f64(),
            ),
            Self::StoreAtByteBound {
                subject,
                kept_bytes,
                needed,
                bound,
            } => write!(
                formatter,
                "a send did not write the end of {subject} ({} bytes), and the end does not fit \
                 the held end store: ends of {} bytes wait for a resend, the most is {} bytes",
                needed.size_bytes(),
                kept_bytes.size_bytes(),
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

/// What a beat read of the schema chain: the newest version and the highest
/// `min_compatible_version` of `perennial_migrations`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchemaRead {
    pub newest_version: i64,
    pub newest_minimum: i64,
}

/// A worker that must stop because the schema chain of its database serves
/// only builds of `minimum_compatible` and newer, and this build is
/// `own_version`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchemaStop {
    /// The newest version of the stored chain.
    pub newest_version: i64,
    /// The schema version of this build.
    pub own_version: i64,
    /// The oldest build version that the stored chain serves.
    pub minimum_compatible: i64,
}

impl SchemaStop {
    /// The stop that `read` asks of a build of `own_version`, if any: the
    /// highest minimum is above the build's version. Pure.
    pub const fn of_read(read: SchemaRead, own_version: i64) -> Option<SchemaStop> {
        match minimum_admits_build(read.newest_minimum, own_version) {
            false => Some(SchemaStop {
                newest_version: read.newest_version,
                own_version,
                minimum_compatible: read.newest_minimum,
            }),
            true => None,
        }
    }
}

impl std::fmt::Display for SchemaStop {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "the database schema is at version {} and serves builds of schema version {} and \
             newer; this build is schema version {}",
            self.newest_version, self.minimum_compatible, self.own_version,
        )
    }
}

/// Result of a single worker beat statement against `perennial_workers`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BeatOutcome {
    /// The worker row is still alive (`dead_at IS NULL`); carries any pending
    /// operator drain request timestamp and what the beat read of the schema
    /// chain.
    Alive {
        drain_requested_at: Option<DateTime<Utc>>,
        schema: SchemaRead,
    },
    /// Zero rows matched: a reaper already set `dead_at` on this worker row.
    DeclaredDead,
}

/// Errors returned by worker beat writes.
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

/// Executes one HOT beat update on `perennial_workers` for `worker_id` with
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
            let schema = SchemaRead {
                newest_version: column(&row, statement, "newest_version")?,
                newest_minimum: column(&row, statement, "newest_minimum")?,
            };
            Ok(BeatOutcome::Alive {
                drain_requested_at,
                schema,
            })
        }
        other => Err(BeatError::RowDecode(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("expected 0 or 1 rows for worker_id {worker_id}, got {other}"),
        })),
    }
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

#[cfg(test)]
/// Converts [`compute_seat_occupant_lease`] into a wire [`RunLeaseMicros`] value,
/// rounding whole microseconds down and clamping to [`MAX_RUN_LEASE_MICROS`] (0
/// once expired).
pub fn seat_occupant_run_lease_micros(
    now: Instant,
    last_beat_sent: Instant,
    self_stop_after: Duration,
) -> RunLeaseMicros {
    let remaining =
        compute_seat_occupant_lease(now, last_beat_sent, self_stop_after).unwrap_or(Duration::ZERO);
    let micros = u64::try_from(remaining.as_micros())
        .unwrap_or(u64::MAX)
        .min(MAX_RUN_LEASE_MICROS);
    RunLeaseMicros::new(micros).expect("micros is clamped to MAX_RUN_LEASE_MICROS")
}

struct LivenessInner {
    origin: Instant,
    last_committed_beat_ns: AtomicU64,
    beat_count: AtomicI64,
    /// Closed for good: drain, death declaration, schema stop, end-path stop
    /// or the watchdog. Nothing opens it again.
    claim_allowed: AtomicBool,
    /// The last beat did not answer on every database path of the worker
    /// (main and session). The gate is closed until a beat answers on both.
    liveness_lost: AtomicBool,
    declared_dead: AtomicBool,
    drain_requested_at: OnceLock<DateTime<Utc>>,
    drain_token: CancellationToken,
    end_path_stop: OnceLock<EndPathStop>,
    /// The first schema stop that a beat asked for.
    schema_stop: OnceLock<SchemaStop>,
    /// Cancelled after the children were killed for a schema stop: the serve
    /// loops end and `serve` answers the schema refusal.
    schema_stop_token: CancellationToken,
    /// The beats that failed to commit.
    failed_beats: AtomicU64,
}

impl LivenessInner {
    fn new_at(initial_beat_sent_at: Instant, drain_token: CancellationToken) -> Self {
        Self {
            origin: initial_beat_sent_at,
            last_committed_beat_ns: AtomicU64::new(0),
            beat_count: AtomicI64::new(0),
            claim_allowed: AtomicBool::new(true),
            liveness_lost: AtomicBool::new(false),
            declared_dead: AtomicBool::new(false),
            drain_requested_at: OnceLock::new(),
            drain_token,
            end_path_stop: OnceLock::new(),
            schema_stop: OnceLock::new(),
            schema_stop_token: CancellationToken::new(),
            failed_beats: AtomicU64::new(0),
        }
    }

    fn is_claim_allowed(&self) -> bool {
        self.claim_allowed.load(Ordering::Acquire) && !self.liveness_lost.load(Ordering::Acquire)
    }

    fn note_lost_beat(&self) {
        self.liveness_lost.store(true, Ordering::Release);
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
        self.liveness_lost.store(false, Ordering::Release);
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

    /// Records the first schema stop and closes the claim gate.
    fn request_schema_stop(&self, stop: SchemaStop) {
        self.close_claim_gate();
        let _first_wins = self.schema_stop.set(stop);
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
/// and reaper death signal.
#[derive(Clone)]
pub struct LivenessState(Arc<LivenessInner>);

/// Lightweight cloneable handle to the shared lock-free claim gate and liveness
/// state, handed to the claim loop and shutdown coordinators.
#[derive(Clone)]
pub struct LivenessGate(Arc<LivenessInner>);

impl LivenessState {
    /// Creates a new liveness state anchored at `Instant::now()`.
    pub fn new(drain_token: CancellationToken) -> Self {
        Self::new_at(Instant::now(), drain_token)
    }

    /// Creates a new liveness state anchored at an explicit monotonic instant.
    pub fn new_at(initial_beat_sent_at: Instant, drain_token: CancellationToken) -> Self {
        Self(Arc::new(LivenessInner::new_at(
            initial_beat_sent_at,
            drain_token,
        )))
    }

    /// Notes one beat that failed to commit.
    pub fn note_failed_beat(&self) {
        let _before = self.0.failed_beats.fetch_add(1, Ordering::Relaxed);
    }

    /// Closes the claim gate because a beat did not answer on every database
    /// path of the worker. A later beat that answers on every path opens it
    /// again, unless the gate is closed for good.
    pub(crate) fn note_lost_beat(&self) {
        self.0.note_lost_beat();
    }

    /// The beats that failed to commit since the worker started.
    pub fn failed_beats(&self) -> u64 {
        self.0.failed_beats.load(Ordering::Relaxed)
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

    /// Asks the worker to stop because the schema chain of its database
    /// serves only newer builds: closes the claim gate now and keeps the
    /// first stop. The watchdog reads it at its next tick, kills the held
    /// children and raises [`LivenessState::schema_stop_token`]. Never waits.
    pub fn request_schema_stop(&self, stop: SchemaStop) {
        self.0.request_schema_stop(stop);
    }

    /// The schema stop that a beat asked for, if any.
    pub fn schema_stop(&self) -> Option<SchemaStop> {
        self.0.schema_stop.get().copied()
    }

    /// Cancels [`LivenessState::schema_stop_token`]: the watchdog calls it
    /// once the held children were killed for a schema stop.
    pub fn raise_schema_stop(&self) {
        self.0.schema_stop_token.cancel();
    }

    /// The token that the watchdog cancels after it killed the held children
    /// for a schema stop. The serve loops end on it.
    pub fn schema_stop_token(&self) -> CancellationToken {
        self.0.schema_stop_token.clone()
    }
}

impl LivenessGate {
    /// Whether the worker is currently permitted to claim new work.
    pub fn is_claim_allowed(&self) -> bool {
        self.0.is_claim_allowed()
    }

    /// Returns the observed operator drain request timestamp, if any.
    #[cfg(test)]
    pub fn drain_requested_at(&self) -> Option<DateTime<Utc>> {
        self.0.drain_requested_at()
    }

    /// Allocates the next strictly increasing `beat_count` value.
    #[cfg(test)]
    pub fn next_beat_count(&self) -> i64 {
        self.0.next_beat_count()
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
