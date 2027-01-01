//! Two-read monotonic beat-count worker death declaration and crash-resumable
//! unreaped worker reaper.
//!
//! - [`OwnerDeathTracker`] judges worker death purely on the reaper's local
//!   monotonic clock (`Instant`), making it completely immune to PostgreSQL
//!   clock steps. A live worker whose `beat_count` remains unchanged across
//!   reads spanning at least the death span that this worker registered
//!   (`perennial_workers.death_span`) is declared dead via a compare-and-swap on
//!   `perennial_workers`. The settings of the reaping worker play no part: a
//!   worker with slow beats is healthy beside a reaper with fast ones. A worker
//!   is one registration: its number and its start time (`booted_at`), because a
//!   failover can lose a registration and give its number to another process.
//!   `UPDATE perennial_workers SET dead_at = greatest(perennial_now(), alive_at)
//!    WHERE worker_id = $1 AND booted_at = $3 AND dead_at IS NULL AND stopped_at IS NULL
//!    AND beat_count = $2 RETURNING dead_at`. A stopped worker (`stopped_at` set) is not
//!    read and not declared.
//! - [`reap_unreaped_workers`] reads `perennial_workers_unreaped`
//!   (`dead_at IS NOT NULL AND reaped_at IS NULL`) and releases the claimed
//!   `perennial_attempt_queue` entries at once (atomically returning held queue
//!   and cluster permits, and owing the notice of each released route). The
//!   begun work of the dead worker waits for the settle span that this worker
//!   registered (`perennial_workers.settle_span`), counted by [`DeadWorkerClock`]:
//!   a worker that still runs has that time to learn of its death and to kill
//!   its children, so no retry begins beside them. Then the pass delegates the
//!   begun and stop-requested attempts (`state IN (3, 5)`) to an optional
//!   [`DeadWorkerEntryReleaser`] hook and releases the wake-ups. (A wake-up that
//!   was claimed and never began goes back at once, in the claim expiry pass.)
//!   Once zero entries remain for the dead worker it atomically deletes its
//!   `perennial_worker_workflow_versions` rows and marks
//!   `reaped_at = greatest(perennial_now(), dead_at)`. One pass reaps every dead
//!   worker, each on its own: a release that fails keeps its entries with the
//!   dead worker for the next pass and stops no other release.

use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use uuid::Uuid;

use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CheckoutClass, CorePool, IsolationLevel, NotSentCause, ParameterType, Row, StatementFailure,
    Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::core::defaults::END_BATCH_MAXIMUM;
use perennial_core_store::broker::core_rows::{
    column, count_column, execute_in, first_row, one_row, query_in, StatementLog,
};
use perennial_core_store::broker::registries::WorkerRegistration;
use perennial_core_store::broker::BrokerError;
use perennial_core_store::workflow_engine::unbegun_wake_up::{
    decode_release_outcome, WakeUpReleaseOutcome,
};

#[cfg(test)]
mod tests;

/// Default maximum unreaped dead workers that one read takes. Engine tuning:
/// a pass reads until no dead worker is left, whatever the size of a read.
pub const DEFAULT_REAP_WORKERS_PER_READ: i64 = 16;

/// Default maximum queue entries that one step of a reap takes: one read, or
/// one release transaction. Engine tuning: a smaller count holds the row locks
/// of a release for less time and takes more round trips.
pub const DEFAULT_REAP_ENTRIES_PER_STEP: i64 = 256;

/// Upper bound on workers remembered by one [`OwnerDeathTracker`]. If exceeded,
/// memory is cleared so judgement is only delayed, never accelerated.
const MAX_TRACKED_WORKERS: usize = 100_000;

static READ_LIVE_WORKERS: TypedStatement = TypedStatement::new(
    "read_live_workers",
    "SELECT worker_id, booted_at, beat_count, \
            extract(epoch FROM death_span)::float8 AS death_span_seconds \
     FROM perennial.perennial_workers \
     WHERE dead_at IS NULL AND stopped_at IS NULL \
     ORDER BY worker_id",
    &[],
);

/// The compare-and-swap of one death: of the registration that the reaper saw
/// stand still, not of a later one with its number. It owes the notice to the
/// dead worker: a worker that still runs then sends a beat at once, which tells
/// it that it is dead.
static DECLARE_WORKER_DEAD_CAS: TypedStatement = TypedStatement::new(
    "declare_worker_dead_cas",
    "WITH dead AS ( \
         UPDATE perennial.perennial_workers \
         SET dead_at = greatest(perennial.perennial_now(), alive_at) \
         WHERE worker_id = $1 AND booted_at = $3 AND dead_at IS NULL AND stopped_at IS NULL \
           AND beat_count = $2 \
         RETURNING worker_id, dead_at \
     ) \
     SELECT dead.dead_at, \
            perennial.perennial_owe_notice('perennial_worker_' || dead.worker_id::text, 'declared_dead') \
     FROM dead",
    &[
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Timestamptz,
    ],
);

static SELECT_UNREAPED_WORKERS: TypedStatement = TypedStatement::new(
    "select_unreaped_workers",
    "SELECT worker_id, extract(epoch FROM settle_span)::float8 AS settle_span_seconds \
     FROM perennial.perennial_workers \
     WHERE dead_at IS NOT NULL AND reaped_at IS NULL AND worker_id > $1 \
     ORDER BY worker_id \
     LIMIT $2",
    &[ParameterType::Int4, ParameterType::Int8],
);

/// Picks up to `$2` claimed (`state = 2`) attempts belonging to dead worker
/// `$1` via the unbounded lease index (`claimed_at IS NOT NULL`) and locks
/// them in ascending `task_run_id` order.
static LOCK_DEAD_WORKER_CLAIMED_ATTEMPTS: TypedStatement = TypedStatement::new(
    "lock_dead_worker_claimed_attempts",
    "SELECT q.task_run_id, q.route_id, q.queue_stripe, q.cluster_stripe \
     FROM perennial.perennial_attempt_queue q \
     WHERE q.task_run_id = ANY(ARRAY( \
         SELECT a.task_run_id \
         FROM perennial.perennial_attempt_queue a \
         WHERE a.claimed_at IS NOT NULL \
           AND a.lease_until >= '-infinity'::timestamptz \
           AND a.lease_until <= 'infinity'::timestamptz \
           AND a.worker_id = $1 \
           AND a.state = 2 \
         ORDER BY a.lease_until, a.task_run_id \
         LIMIT $2 \
     )) \
       AND q.worker_id = $1 \
       AND q.state = 2 \
     ORDER BY q.task_run_id \
     FOR UPDATE OF q",
    &[ParameterType::Int4, ParameterType::Int8],
);

static RELEASE_DEAD_WORKER_CLAIMED_ATTEMPTS: TypedStatement = TypedStatement::new(
    "release_dead_worker_claimed_attempts",
    "UPDATE perennial.perennial_attempt_queue \
     SET state = 1, \
         worker_id = NULL, \
         claimed_at = NULL, \
         claim_generation = NULL, \
         lease_until = NULL, \
         queue_stripe = NULL, \
         cluster_stripe = NULL \
     WHERE task_run_id = ANY($1) \
       AND worker_id = $2 \
       AND state = 2",
    &[ParameterType::UuidArray, ParameterType::Int4],
);

/// Scans up to `$2` begun or stop-requested (`state IN (3, 5)`) attempt entries
/// held by dead worker `$1` via the unbounded lease index, without the task
/// runs `$3`.
static SCAN_DEAD_WORKER_BEGUN_ATTEMPTS: TypedStatement = TypedStatement::new(
    "scan_dead_worker_begun_attempts",
    "SELECT task_run_id, workflow_run_id, state, attempt, claim_generation, route_id, \
            task_name_id, origin, stop_cause, retention_class_id, queue_stripe, \
            cluster_stripe, run_limit_id, limit_key_digest \
     FROM perennial.perennial_attempt_queue \
     WHERE claimed_at IS NOT NULL \
       AND lease_until >= '-infinity'::timestamptz \
       AND lease_until <= 'infinity'::timestamptz \
       AND worker_id = $1 \
       AND state IN (3, 5) \
       AND task_run_id <> ALL($3::uuid[]) \
     ORDER BY lease_until, task_run_id \
     LIMIT $2",
    &[
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::UuidArray,
    ],
);

/// Reads the begun or stop-requested (`state IN (3, 5)`) attempt entries of
/// the task runs `$2` that worker `$1` holds, by their key.
static READ_BEGUN_ATTEMPTS_OF_RUNS: TypedStatement = TypedStatement::new(
    "read_begun_attempts_of_runs",
    "SELECT task_run_id, workflow_run_id, state, attempt, claim_generation, route_id, \
            task_name_id, origin, stop_cause, retention_class_id, queue_stripe, \
            cluster_stripe, run_limit_id, limit_key_digest \
     FROM perennial.perennial_attempt_queue \
     WHERE task_run_id = ANY($2) \
       AND worker_id = $1 \
       AND state IN (3, 5) \
     ORDER BY task_run_id",
    &[ParameterType::Int4, ParameterType::UuidArray],
);

/// Reads up to `$2` begun or stop-requested (`state IN (3, 5)`) attempt entries
/// that worker `$1` holds, via the unbounded lease index, while the row of the
/// worker has the start time `$3`.
static READ_BEGUN_ATTEMPTS_OF_REGISTRATION: TypedStatement = TypedStatement::new(
    "read_begun_attempts_of_registration",
    "SELECT task_run_id, workflow_run_id, state, attempt, claim_generation, route_id, \
            task_name_id, origin, stop_cause, retention_class_id, queue_stripe, \
            cluster_stripe, run_limit_id, limit_key_digest \
     FROM perennial.perennial_attempt_queue \
     WHERE claimed_at IS NOT NULL \
       AND lease_until >= '-infinity'::timestamptz \
       AND lease_until <= 'infinity'::timestamptz \
       AND worker_id = $1 \
       AND state IN (3, 5) \
       AND EXISTS ( \
           SELECT 1 FROM perennial.perennial_workers w \
           WHERE w.worker_id = $1 AND w.booted_at = $3 \
       ) \
     ORDER BY lease_until, task_run_id \
     LIMIT $2",
    &[
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Timestamptz,
    ],
);

/// Scans up to `$2` claimed (`state = 2`) wake-ups belonging to dead worker
/// `$1` via `perennial_wake_up_queue_claimed_by_worker` in ascending
/// `workflow_run_id` order, after the workflow run `$3`.
static SCAN_DEAD_WORKER_CLAIMED_WAKE_UPS: TypedStatement = TypedStatement::new(
    "scan_dead_worker_claimed_wake_ups",
    "SELECT workflow_run_id, retention_class_id, claim_generation, \
            route_id, queue_stripe, cluster_stripe \
     FROM perennial.perennial_wake_up_queue \
     WHERE worker_id = $1 AND state = 2 AND workflow_run_id > $3 \
     ORDER BY workflow_run_id \
     LIMIT $2",
    &[
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Uuid,
    ],
);

static REAPER_RELEASE_WAKE_UP: TypedStatement = TypedStatement::new(
    "reaper_release_wake_up",
    "SELECT perennial.perennial_release_wake_up($1, $2, $3, $4, 10::smallint) AS status",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Int8,
    ],
);

static RELEASE_DEAD_WORKER_CLAIMED_WAKE_UPS: TypedStatement = TypedStatement::new(
    "release_dead_worker_claimed_wake_ups",
    "UPDATE perennial.perennial_wake_up_queue \
     SET state = 1, \
         worker_id = NULL, \
         claimed_at = NULL, \
         claim_generation = NULL, \
         queue_stripe = NULL, \
         cluster_stripe = NULL \
     WHERE workflow_run_id = ANY($1) \
       AND worker_id = $2 \
       AND state = 2",
    &[ParameterType::UuidArray, ParameterType::Int4],
);

/// Returns the permits that released entries held (their route, queue stripe
/// and cluster stripe) and answers how many.
static RETURN_HELD_PERMITS: TypedStatement = TypedStatement::new(
    "return_held_permits",
    "WITH held(route_id, queue_stripe, cluster_stripe) AS ( \
         SELECT * FROM unnest($1::int4[], $2::int2[], $3::int2[]) \
     ), \
     permits AS MATERIALIZED ( \
         SELECT s.pool_id, s.stripe, count(*)::int4 AS returned \
         FROM ( \
             SELECT p.pool_id, h.queue_stripe AS stripe \
             FROM held h \
             JOIN perennial.perennial_claim_routes r ON r.route_id = h.route_id \
             JOIN perennial.perennial_queue_permit_pools p ON p.kind = 1 AND p.queue_id = r.queue_id \
             WHERE h.queue_stripe IS NOT NULL \
             UNION ALL \
             SELECT p.pool_id, h.cluster_stripe AS stripe \
             FROM held h \
             JOIN perennial.perennial_queue_permit_pools p ON p.kind = 2 \
             WHERE h.cluster_stripe IS NOT NULL \
         ) s \
         GROUP BY s.pool_id, s.stripe \
     ) \
     SELECT coalesce(sum(m.returned), 0)::int8 AS returned, \
            perennial.perennial_return_permits( \
                pg_catalog.array_agg(m.pool_id), pg_catalog.array_agg(m.stripe), pg_catalog.array_agg(m.returned) \
            ) \
     FROM permits m",
    &[
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
    ],
);

/// Owes one notice for each route in `$1`: its entries wait again, and a
/// returned permit is a capacity change.
static OWE_ROUTE_NOTICES: TypedStatement = TypedStatement::new(
    "owe_released_route_notices",
    "SELECT perennial.perennial_owe_notice('perennial_route_' || r.route_id::text, r.route_id::text) \
     FROM (SELECT DISTINCT u.route_id FROM pg_catalog.unnest($1::int4[]) AS u(route_id) ORDER BY 1) r",
    &[ParameterType::Int4Array],
);

static MARK_WORKER_REAPED_IF_EMPTY: TypedStatement = TypedStatement::new(
    "mark_worker_reaped_if_empty",
    "UPDATE perennial.perennial_workers \
     SET reaped_at = greatest(perennial.perennial_now(), dead_at) \
     WHERE worker_id = $1 \
       AND dead_at IS NOT NULL \
       AND reaped_at IS NULL \
       AND NOT EXISTS ( \
           SELECT 1 FROM perennial.perennial_attempt_queue \
           WHERE claimed_at IS NOT NULL AND worker_id = $1 \
       ) \
       AND NOT EXISTS ( \
           SELECT 1 FROM perennial.perennial_wake_up_queue \
           WHERE worker_id = $1 \
       ) \
     RETURNING reaped_at",
    &[ParameterType::Int4],
);

static DELETE_REAPED_WORKER_WORKFLOW_VERSIONS: TypedStatement = TypedStatement::new(
    "delete_reaped_worker_workflow_versions",
    "DELETE FROM perennial.perennial_worker_workflow_versions \
     WHERE worker_id = $1",
    &[ParameterType::Int4],
);

/// What a tracker remembers of one worker number: the registration that it saw
/// last under that number, its beat count, and when that pair was first seen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ObservedWorker {
    booted_at: DateTime<Utc>,
    beat_count: i64,
    first_observed_at: Instant,
}

/// One live worker as a reaper reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LiveWorker {
    pub registration: WorkerRegistration,
    pub beat_count: i64,
    /// The time that `beat_count` may stand still before the worker is dead, as
    /// the worker registered it.
    pub death_span: Duration,
}

/// A live worker whose beat count stood still for its death span: the
/// registration and the count that the declaration compares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StalledWorker {
    pub registration: WorkerRegistration,
    pub beat_count: i64,
}

/// Pure local monotonic clock tracker judging live workers stalled past
/// their own death span.
///
/// Completely immune to PostgreSQL wall-clock steps: only a change of a
/// worker's integer `beat_count`, or a new registration under its number,
/// resets its observation timer.
#[derive(Debug, Clone, Default)]
pub struct OwnerDeathTracker {
    observed: BTreeMap<i32, ObservedWorker>,
}

impl OwnerDeathTracker {
    /// A tracker that observed no worker yet. It takes a worker as stalled once
    /// its `beat_count` stays unchanged for at least the death span of that
    /// worker on the local monotonic clock.
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of live peer workers currently tracked.
    pub fn tracked_count(&self) -> usize {
        self.observed.len()
    }

    /// Removes `worker_id` from the observation map (for example after it has
    /// been declared dead).
    pub fn forget_worker(&mut self, worker_id: i32) {
        let _removed = self.observed.remove(&worker_id);
    }

    /// Feeds one snapshot of the live workers read at local monotonic instant
    /// `now`, excluding `self_worker_id`.
    ///
    /// - Updates `(booted_at, beat_count, first_observed_at = now)` whenever a
    ///   worker number is newly seen, holds another registration (a failover
    ///   gave the number again), or its `beat_count` changed.
    /// - Prunes any worker no longer present in `live_rows`.
    /// - Returns every live peer whose registration and `beat_count` have
    ///   stayed unchanged for at least its `death_span`, by worker number.
    pub fn observe_live_workers(
        &mut self,
        live_rows: &[LiveWorker],
        now: Instant,
        self_worker_id: Option<i32>,
    ) -> Vec<StalledWorker> {
        let live_ids: HashSet<i32> = live_rows
            .iter()
            .map(|live| live.registration.worker_id)
            .filter(|&worker_id| self_worker_id != Some(worker_id))
            .collect();
        self.observed
            .retain(|worker_id, _| live_ids.contains(worker_id));

        if self.observed.len().saturating_add(live_ids.len()) > MAX_TRACKED_WORKERS {
            self.observed.clear();
        }

        let mut stalled = Vec::new();
        for &LiveWorker {
            registration,
            beat_count,
            death_span,
        } in live_rows
        {
            if self_worker_id == Some(registration.worker_id) {
                continue;
            }
            let seen_now = ObservedWorker {
                booted_at: registration.booted_at,
                beat_count,
                first_observed_at: now,
            };
            match self.observed.get_mut(&registration.worker_id) {
                Some(entry)
                    if entry.booted_at == registration.booted_at
                        && entry.beat_count == beat_count =>
                {
                    if now.saturating_duration_since(entry.first_observed_at) >= death_span {
                        stalled.push(StalledWorker {
                            registration,
                            beat_count,
                        });
                    }
                }
                Some(entry) => *entry = seen_now,
                None => {
                    let _first = self.observed.insert(registration.worker_id, seen_now);
                }
            }
        }
        stalled.sort_unstable_by_key(|stalled| stalled.registration.worker_id);
        stalled
    }
}

/// One dead worker that no reaper finished, as a reaper reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct UnreapedWorker {
    worker_id: i32,
    /// The time from the declaration of the death to the settlement of the
    /// begun work, as the worker registered it.
    settle_span: Duration,
}

/// Since when one reaper knows each dead worker, on its own monotonic clock.
///
/// The count starts at the first read that finds the worker dead, so at or after
/// the declaration: a step of a database clock never shortens the settle span.
/// Each reaper counts on its own; one that starts later settles later.
#[derive(Debug, Clone, Default)]
pub struct DeadWorkerClock {
    known: BTreeMap<i32, KnownDeadWorker>,
}

/// One dead worker that a reaper knows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct KnownDeadWorker {
    /// When the first read that found it dead answered.
    first_read_at: Instant,
    settle_span: Duration,
}

/// When the settle span of a dead worker ends next, as one reaper counts it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NextSettlement {
    /// No settle span is open.
    NoneOpen,
    /// The earliest end of an open settle span.
    At(Instant),
}

impl DeadWorkerClock {
    /// A clock that knows no dead worker yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// Notes that a read which answered at `read_at` found `worker` dead, and
    /// gives whether its begun work is settled now.
    fn begun_work_at(&mut self, worker: UnreapedWorker, read_at: Instant) -> BegunWork {
        let known = *self
            .known
            .entry(worker.worker_id)
            .or_insert(KnownDeadWorker {
                first_read_at: read_at,
                settle_span: worker.settle_span,
            });
        match read_at.saturating_duration_since(known.first_read_at) >= known.settle_span {
            true => BegunWork::Settled,
            false => BegunWork::WaitsForTheSettleSpan,
        }
    }

    /// The earliest end of a settle span that is open at `now`. A span that ended
    /// is not named again: when its pass failed, the next regular pass settles the
    /// work. A span past the range of the clock never ends. Pure.
    pub fn next_settlement_after(&self, now: Instant) -> NextSettlement {
        self.known
            .values()
            .filter_map(|known| known.first_read_at.checked_add(known.settle_span))
            .filter(|ends_at| *ends_at > now)
            .min()
            .map_or(NextSettlement::NoneOpen, NextSettlement::At)
    }

    /// Forgets each worker that is not in `unreaped`: its entries are gone.
    fn keep_only(&mut self, unreaped: &HashSet<i32>) {
        self.known
            .retain(|worker_id, _| unreaped.contains(worker_id));
    }
}

/// What a pass does with the begun work of a dead worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BegunWork {
    /// The settle span of the worker did not pass yet: its begun attempts and
    /// wake-ups stay with it.
    WaitsForTheSettleSpan,
    /// The settle span passed: the pass ends its begun attempts and releases
    /// its wake-ups.
    Settled,
}

/// When a reap pass settles the begun work of a dead worker.
pub enum SettleRule<'a> {
    /// After the settle span of the worker, counted by `clock`. `now` is the
    /// instant at which the pass starts.
    AfterTheSettleSpan {
        clock: &'a mut DeadWorkerClock,
        now: Instant,
    },
    /// At once, as if the settle span of every dead worker had passed.
    #[cfg(any(test, feature = "test-support"))]
    AtOnce,
}

impl SettleRule<'_> {
    /// Whether the begun work of `worker`, found dead by a read that answered
    /// `after_start` after the pass started, is settled now.
    fn begun_work_of(&mut self, worker: UnreapedWorker, after_start: Duration) -> BegunWork {
        match self {
            Self::AfterTheSettleSpan { clock, now } => {
                clock.begun_work_at(worker, *now + after_start)
            }
            #[cfg(any(test, feature = "test-support"))]
            Self::AtOnce => BegunWork::Settled,
        }
    }

    /// Ends a pass that read every dead worker: `unreaped`.
    fn end_pass(&mut self, unreaped: &HashSet<i32>) {
        match self {
            Self::AfterTheSettleSpan { clock, .. } => clock.keep_only(unreaped),
            #[cfg(any(test, feature = "test-support"))]
            Self::AtOnce => {}
        }
    }
}

/// Record of one worker declared dead by the reaper compare-and-swap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeadWorkerDeclared {
    pub worker_id: i32,
    pub stalled_beat_count: i64,
    pub dead_at: DateTime<Utc>,
}

/// Reads all live workers (`dead_at IS NULL AND stopped_at IS NULL`), feeds `tracker` at local
/// monotonic instant `now`, and runs the compare-and-swap death declaration
/// for every peer stalled past its own death span, each on its own.
///
/// Errors: the read failed; or a declaration failed: the first failure, after
/// every stalled peer was tried. The peers declared before and after it stay
/// declared, and the tracker keeps the peer that was not declared.
pub async fn declare_stalled_workers_dead(
    pool: &CorePool,
    log: StatementLog,
    tracker: &mut OwnerDeathTracker,
    now: Instant,
    self_worker_id: Option<i32>,
) -> Result<Vec<DeadWorkerDeclared>, BrokerError> {
    let read_stmt = &READ_LIVE_WORKERS;
    let read_bound = read_stmt.bind().finish();
    log.log(read_stmt);
    let rows = pool
        .query(
            CheckoutClass::Reserved,
            &read_bound,
            pool.worker_parent_work_deadline(),
        )
        .await?;

    let mut live_rows = Vec::with_capacity(rows.len());
    for row in &rows {
        let worker_id: i32 = column(row, read_stmt, "worker_id")?;
        let booted_at: DateTime<Utc> = column(row, read_stmt, "booted_at")?;
        let beat_count: i64 = column(row, read_stmt, "beat_count")?;
        let death_span: f64 = column(row, read_stmt, "death_span_seconds")?;
        live_rows.push(LiveWorker {
            registration: WorkerRegistration {
                worker_id,
                booted_at,
            },
            beat_count,
            // A span past the range of a duration holds for ever.
            death_span: Duration::try_from_secs_f64(death_span).unwrap_or(Duration::MAX),
        });
    }

    let stalled = tracker.observe_live_workers(&live_rows, now, self_worker_id);
    let mut declared = Vec::new();
    let mut first_failure = None;
    for worker in stalled {
        match declare_dead(pool, log, worker).await {
            Ok(Some(dead)) => {
                tracker.forget_worker(worker.registration.worker_id);
                declared.push(dead);
            }
            Ok(None) => {}
            Err(error) if reaches_no_database(&error) => return Err(error),
            Err(error) => {
                let _first = first_failure.get_or_insert(error);
            }
        }
    }
    match first_failure {
        None => Ok(declared),
        Some(error) => Err(error),
    }
}

/// The compare-and-swap of one death: `None` when the worker wrote a beat, was
/// declared dead or stopped meanwhile, or its number holds another registration
/// now.
async fn declare_dead(
    pool: &CorePool,
    log: StatementLog,
    stalled: StalledWorker,
) -> Result<Option<DeadWorkerDeclared>, BrokerError> {
    let StalledWorker {
        registration: WorkerRegistration {
            worker_id,
            booted_at,
        },
        beat_count: stalled_beat_count,
    } = stalled;
    let statement = &DECLARE_WORKER_DEAD_CAS;
    let bound = statement
        .bind()
        .value(&worker_id)
        .value(&stalled_beat_count)
        .value(&booted_at)
        .finish();
    log.log(statement);
    let rows = pool
        .query(
            CheckoutClass::Reserved,
            &bound,
            pool.worker_parent_work_deadline(),
        )
        .await?;
    let Some(row) = first_row(rows) else {
        return Ok(None);
    };
    let dead_at: DateTime<Utc> = column(&row, statement, "dead_at")?;
    tracing::warn!(
        worker_id,
        stalled_beat_count,
        dead_at = %dead_at,
        "reaper declared worker {worker_id} dead at beat_count {stalled_beat_count}",
    );
    Ok(Some(DeadWorkerDeclared {
        worker_id,
        stalled_beat_count,
        dead_at,
    }))
}

/// Whether `error` says that no statement reaches the database, so the next
/// worker of a pass meets it too. Every other failure belongs to the rows of
/// its own statement. Pure.
fn reaches_no_database(error: &BrokerError) -> bool {
    matches!(
        error,
        BrokerError::Statement(StatementFailure::NotSent {
            cause: NotSentCause::Checkout(_) | NotSentCause::ConnectionClosed,
            ..
        })
    )
}

/// The sizes of the reads and of the release transactions of a reap pass. A
/// pass reads and releases until nothing is left, whatever the sizes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReapWorkersOptions {
    /// The most unreaped dead workers that one read takes.
    pub max_workers_per_read: i64,
    /// The most queue entries of a dead worker that one step takes: one read,
    /// or one release transaction of claimed attempts.
    pub max_entries_per_step: i64,
}

impl Default for ReapWorkersOptions {
    fn default() -> Self {
        Self {
            max_workers_per_read: DEFAULT_REAP_WORKERS_PER_READ,
            max_entries_per_step: DEFAULT_REAP_ENTRIES_PER_STEP,
        }
    }
}

/// Begun (`state = 3`) or stop-requested (`state = 5`) attempt entry owned by
/// a dead worker, passed to [`DeadWorkerEntryReleaser`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeadWorkerBegunAttempt {
    pub task_run_id: Uuid,
    pub workflow_run_id: Option<Uuid>,
    pub worker_id: i32,
    pub state: i16,
    pub attempt: i16,
    pub claim_generation: i64,
    pub route_id: i32,
    pub task_name_id: i32,
    pub origin: i16,
    pub stop_cause: Option<i16>,
    pub retention_class_id: i16,
    pub queue_stripe: Option<i16>,
    pub cluster_stripe: Option<i16>,
    pub run_limit_id: Option<i32>,
    pub limit_key_digest: Option<Uuid>,
}

/// Extension hook invoked by [`reap_unreaped_workers`] for begun or
/// stop-requested (`state IN (3, 5)`) attempt entries owned by a dead worker.
///
/// The attempt end-batch writer plugs in here to terminalize or retry lost
/// attempts (and return their permits and limit places) while leaving claimed
/// attempt and wake-up release to the reaper core.
pub trait DeadWorkerEntryReleaser: Send + Sync {
    fn release_begun_attempts<'a>(
        &'a self,
        pool: &'a CorePool,
        log: StatementLog,
        worker_id: i32,
        entries: &'a [DeadWorkerBegunAttempt],
    ) -> Pin<Box<dyn Future<Output = Result<u64, BrokerError>> + Send + 'a>>;
}

/// What a pass did for a single dead worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerReapOutcome {
    pub worker_id: i32,
    pub begun_work: BegunWork,
    pub claimed_attempts_released: u64,
    pub begun_attempts_handled: u64,
    pub claimed_wake_ups_released: u64,
    pub permits_returned: u64,
    pub workflow_versions_deleted: u64,
    /// Set once no entries remain for `worker_id` and `reaped_at` committed.
    pub reaped_at: Option<DateTime<Utc>>,
}

impl WorkerReapOutcome {
    const fn nothing_done(worker_id: i32, begun_work: BegunWork) -> Self {
        Self {
            worker_id,
            begun_work,
            claimed_attempts_released: 0,
            begun_attempts_handled: 0,
            claimed_wake_ups_released: 0,
            permits_returned: 0,
            workflow_versions_deleted: 0,
            reaped_at: None,
        }
    }

    /// Whether the pass changed a row of the worker. Pure.
    pub const fn did_work(&self) -> bool {
        self.claimed_attempts_released > 0
            || self.begun_attempts_handled > 0
            || self.claimed_wake_ups_released > 0
            || self.reaped_at.is_some()
    }
}

/// Aggregate report of one [`reap_unreaped_workers`] pass.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReapWorkersReport {
    pub workers: Vec<WorkerReapOutcome>,
    /// The releases that failed: their entries stay with their dead worker,
    /// and the next pass tries them again.
    pub failed_releases: FailedReleases,
}

/// The releases of a pass that failed for a cause of their own: how many, and
/// the first one.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FailedReleases {
    count: u64,
    first: Option<FailedRelease>,
}

/// One release that failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailedRelease {
    pub worker_id: i32,
    /// What was not released, and why.
    pub cause: String,
}

impl FailedReleases {
    /// How many releases failed.
    pub const fn count(&self) -> u64 {
        self.count
    }

    /// The first release that failed.
    pub const fn first(&self) -> Option<&FailedRelease> {
        self.first.as_ref()
    }

    /// Records that the release of `entries` of the dead worker `worker_id`
    /// failed. The pass goes on with the other entries and workers.
    ///
    /// Errors: `error`, when no statement reaches the database: every later
    /// release meets it too.
    fn record(
        &mut self,
        worker_id: i32,
        entries: &str,
        error: BrokerError,
    ) -> Result<(), BrokerError> {
        if reaches_no_database(&error) {
            return Err(error);
        }
        self.count = self.count.saturating_add(1);
        if self.first.is_none() {
            self.first = Some(FailedRelease {
                worker_id,
                cause: format!("{entries}: {error}"),
            });
        }
        Ok(())
    }
}

impl ReapWorkersReport {
    pub fn total_reaped_workers(&self) -> usize {
        self.workers
            .iter()
            .filter(|outcome| outcome.reaped_at.is_some())
            .count()
    }

    pub fn total_claimed_attempts_released(&self) -> u64 {
        self.workers
            .iter()
            .map(|outcome| outcome.claimed_attempts_released)
            .sum()
    }

    pub fn total_begun_attempts_handled(&self) -> u64 {
        self.workers
            .iter()
            .map(|outcome| outcome.begun_attempts_handled)
            .sum()
    }

    pub fn total_claimed_wake_ups_released(&self) -> u64 {
        self.workers
            .iter()
            .map(|outcome| outcome.claimed_wake_ups_released)
            .sum()
    }

    pub fn total_permits_returned(&self) -> u64 {
        self.workers
            .iter()
            .map(|outcome| outcome.permits_returned)
            .sum()
    }
}

/// What the reap of every dead worker of a pass shares.
#[derive(Clone, Copy)]
struct Reaper<'a> {
    pool: &'a CorePool,
    log: StatementLog,
    /// The most entries that one step takes, 1 or more.
    max_entries_per_step: i64,
    release_hook: Option<&'a dyn DeadWorkerEntryReleaser>,
}

/// Reaps every dead worker of `perennial_workers_unreaped`, in ascending worker
/// id: its claimed attempts wait again at once; when `settle` says that its
/// begun work is settled, its begun attempts end through `release_hook` and its
/// wake-ups wait again; and a worker that holds no entry any more is marked
/// reaped.
///
/// Each worker is reaped on its own, and so is each release: one that fails is
/// in [`ReapWorkersReport::failed_releases`] and the pass goes on. A dead worker
/// gains no entry (its claims and its death are serial on its worker row), so
/// the pass ends. A pass that is cut loses nothing: the next pass of any
/// worker reads the same rows.
///
/// Errors: the read of the dead workers failed, or no statement reaches the
/// database. The releases before it stay.
pub async fn reap_dead_workers(
    pool: &CorePool,
    log: StatementLog,
    options: ReapWorkersOptions,
    release_hook: Option<&dyn DeadWorkerEntryReleaser>,
    mut settle: SettleRule<'_>,
) -> Result<ReapWorkersReport, BrokerError> {
    let started = Instant::now();
    let workers_per_read = options.max_workers_per_read.max(1);
    let reaper = Reaper {
        pool,
        log,
        max_entries_per_step: options.max_entries_per_step.max(1),
        release_hook,
    };
    let mut report = ReapWorkersReport::default();
    // The first worker id of the sequence is 1.
    let mut after = 0;
    let mut unreaped = HashSet::new();
    loop {
        let workers = read_unreaped_workers(pool, log, after, workers_per_read).await?;
        let after_start = started.elapsed();
        for &worker in &workers {
            let _new = unreaped.insert(worker.worker_id);
            let begun_work = settle.begun_work_of(worker, after_start);
            let outcome = WorkerReapOutcome::nothing_done(worker.worker_id, begun_work);
            let outcome = reap_dead_worker(reaper, outcome, &mut report.failed_releases).await?;
            report.workers.push(outcome);
        }
        match workers.last() {
            Some(last) if read_was_full(workers.len(), workers_per_read) => after = last.worker_id,
            Some(_) | None => {
                settle.end_pass(&unreaped);
                return Ok(report);
            }
        }
    }
}

/// [`reap_dead_workers`] for workers whose settle span passed.
#[cfg(any(test, feature = "test-support"))]
pub async fn reap_unreaped_workers(
    pool: &CorePool,
    log: StatementLog,
    options: ReapWorkersOptions,
    release_hook: Option<&dyn DeadWorkerEntryReleaser>,
) -> Result<ReapWorkersReport, BrokerError> {
    reap_dead_workers(pool, log, options, release_hook, SettleRule::AtOnce).await
}

/// Whether a read of at most `limit` rows that gave `rows` rows can have left
/// rows behind. Pure.
fn read_was_full(rows: usize, limit: i64) -> bool {
    i64::try_from(rows).is_ok_and(|rows| rows >= limit)
}

/// The next `limit` unreaped dead workers after the worker id `after`.
async fn read_unreaped_workers(
    pool: &CorePool,
    log: StatementLog,
    after: i32,
    limit: i64,
) -> Result<Vec<UnreapedWorker>, BrokerError> {
    let statement = &SELECT_UNREAPED_WORKERS;
    let bound = statement.bind().value(&after).value(&limit).finish();
    log.log(statement);
    let rows = pool
        .query(
            CheckoutClass::Reserved,
            &bound,
            pool.worker_parent_work_deadline(),
        )
        .await?;
    let mut workers = Vec::with_capacity(rows.len());
    for row in &rows {
        let settle_span: f64 = column(row, statement, "settle_span_seconds")?;
        workers.push(UnreapedWorker {
            worker_id: column(row, statement, "worker_id")?,
            // A span past the range of a duration holds for ever.
            settle_span: Duration::try_from_secs_f64(settle_span).unwrap_or(Duration::MAX),
        });
    }
    Ok(workers)
}

/// Reaps the dead worker of `outcome`: its claimed attempts, its begun work when
/// that is settled, then the reaped mark, which matches only a worker with no
/// entry.
///
/// Errors: no statement reaches the database. Every other failure is recorded
/// in `failed` and the next part runs.
async fn reap_dead_worker(
    reaper: Reaper<'_>,
    mut outcome: WorkerReapOutcome,
    failed: &mut FailedReleases,
) -> Result<WorkerReapOutcome, BrokerError> {
    let worker_id = outcome.worker_id;
    release_claimed_attempts(reaper, &mut outcome, failed).await?;
    match outcome.begun_work {
        BegunWork::WaitsForTheSettleSpan => {}
        BegunWork::Settled => {
            settle_begun_attempts(reaper, &mut outcome, failed).await?;
            release_claimed_wake_ups(reaper, &mut outcome, failed).await?;
        }
    }
    match finalize_reaped_worker_if_empty(reaper.pool, reaper.log, worker_id).await {
        Ok((reaped_at, workflow_versions_deleted)) => {
            outcome.reaped_at = reaped_at;
            outcome.workflow_versions_deleted = workflow_versions_deleted;
        }
        Err(error) => failed.record(worker_id, "the reaped mark", error)?,
    }
    Ok(outcome)
}

/// Returns the claimed (`state = 2`) attempts of the dead worker to waiting,
/// one transaction for each read, until a read finds the last of them.
async fn release_claimed_attempts(
    reaper: Reaper<'_>,
    outcome: &mut WorkerReapOutcome,
    failed: &mut FailedReleases,
) -> Result<(), BrokerError> {
    let worker_id = outcome.worker_id;
    loop {
        let released = release_claimed_attempts_batch(
            reaper.pool,
            reaper.log,
            worker_id,
            reaper.max_entries_per_step,
        )
        .await;
        let batch = match released {
            Ok(batch) => batch,
            Err(error) => return failed.record(worker_id, "the claimed attempts", error),
        };
        outcome.claimed_attempts_released = outcome
            .claimed_attempts_released
            .saturating_add(batch.released);
        outcome.permits_returned = outcome.permits_returned.saturating_add(batch.permits);
        if !read_was_full(batch.read, reaper.max_entries_per_step) {
            return Ok(());
        }
    }
}

/// Hands the begun and stop-requested (`state IN (3, 5)`) attempts of the dead
/// worker to the hook, at most [`END_BATCH_MAXIMUM`] in one call. An attempt that
/// the hook did not end is not read again in this pass.
async fn settle_begun_attempts(
    reaper: Reaper<'_>,
    outcome: &mut WorkerReapOutcome,
    failed: &mut FailedReleases,
) -> Result<(), BrokerError> {
    let worker_id = outcome.worker_id;
    let mut tried: Vec<Uuid> = Vec::new();
    loop {
        let scanned = scan_begun_attempts_batch(
            reaper.pool,
            reaper.log,
            worker_id,
            reaper.max_entries_per_step,
            &tried,
        )
        .await;
        let entries = match scanned {
            Ok(entries) => entries,
            Err(error) => return failed.record(worker_id, "the read of the begun attempts", error),
        };
        let Some(hook) = reaper.release_hook else {
            if !entries.is_empty() {
                tracing::debug!(
                    worker_id,
                    begun_count = entries.len(),
                    "dead worker {worker_id} still holds {} begun/stop-requested attempt(s) \
                     with no entry releaser attached; keeping reaped_at NULL",
                    entries.len(),
                );
            }
            return Ok(());
        };
        for batch in entries.chunks(END_BATCH_MAXIMUM) {
            settle_begun_batch(reaper, hook, batch, outcome, failed).await?;
        }
        if !read_was_full(entries.len(), reaper.max_entries_per_step) {
            return Ok(());
        }
        tried.extend(entries.iter().map(|entry| entry.task_run_id));
    }
}

/// Ends the begun attempts in `batch` through `hook`. A batch that is refused
/// for good is ended one attempt at a time, so one attempt that no end
/// accepts keeps no other attempt begun.
async fn settle_begun_batch(
    reaper: Reaper<'_>,
    hook: &dyn DeadWorkerEntryReleaser,
    batch: &[DeadWorkerBegunAttempt],
    outcome: &mut WorkerReapOutcome,
    failed: &mut FailedReleases,
) -> Result<(), BrokerError> {
    let worker_id = outcome.worker_id;
    let whole = hook
        .release_begun_attempts(reaper.pool, reaper.log, worker_id, batch)
        .await;
    match whole {
        Ok(handled) => {
            outcome.begun_attempts_handled = outcome.begun_attempts_handled.saturating_add(handled);
            return Ok(());
        }
        Err(error) if batch.len() > 1 && !error.is_retryable() && !reaches_no_database(&error) => {}
        Err(error) => {
            let entries = format!("{} begun attempt(s)", batch.len());
            return failed.record(worker_id, &entries, error);
        }
    }
    for entry in batch {
        let alone = hook
            .release_begun_attempts(
                reaper.pool,
                reaper.log,
                worker_id,
                std::slice::from_ref(entry),
            )
            .await;
        match alone {
            Ok(handled) => {
                outcome.begun_attempts_handled =
                    outcome.begun_attempts_handled.saturating_add(handled);
            }
            Err(error) => {
                let entry = format!("the begun attempt of task run {}", entry.task_run_id);
                failed.record(worker_id, &entry, error)?;
            }
        }
    }
    Ok(())
}

/// Releases the claimed (`state = 2`) wake-ups of the dead worker, one
/// transaction for each, in ascending run id.
async fn release_claimed_wake_ups(
    reaper: Reaper<'_>,
    outcome: &mut WorkerReapOutcome,
    failed: &mut FailedReleases,
) -> Result<(), BrokerError> {
    let worker_id = outcome.worker_id;
    let mut after = Uuid::nil();
    loop {
        let scanned = scan_claimed_wake_ups(reaper, worker_id, after).await;
        let claimed = match scanned {
            Ok(claimed) => claimed,
            Err(error) => {
                return failed.record(worker_id, "the read of the claimed wake-ups", error)
            }
        };
        for wake_up in &claimed {
            match release_claimed_wake_up(reaper, worker_id, wake_up).await {
                Ok(done) => {
                    outcome.claimed_wake_ups_released = outcome
                        .claimed_wake_ups_released
                        .saturating_add(done.released);
                    outcome.permits_returned =
                        outcome.permits_returned.saturating_add(done.permits);
                }
                Err(error) => {
                    let run = format!("the wake-up of workflow run {}", wake_up.workflow_run_id);
                    failed.record(worker_id, &run, error)?;
                }
            }
        }
        match claimed.last() {
            Some(last) if read_was_full(claimed.len(), reaper.max_entries_per_step) => {
                after = last.workflow_run_id;
            }
            Some(_) | None => return Ok(()),
        }
    }
}

/// One release transaction of claimed attempts.
struct ClaimedAttemptsBatch {
    /// The entries that the transaction locked.
    read: usize,
    released: u64,
    permits: u64,
}

async fn release_claimed_attempts_batch(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    limit: i64,
) -> Result<ClaimedAttemptsBatch, BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_reserved(pool, &LOCK_DEAD_WORKER_CLAIMED_ATTEMPTS, deadline).await?;
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await?;

    let lock_stmt = &LOCK_DEAD_WORKER_CLAIMED_ATTEMPTS;
    let lock_bound = lock_stmt.bind().value(&worker_id).value(&limit).finish();
    let locked = query_in(&mut tx, log, &lock_bound, deadline).await?;

    if locked.is_empty() {
        tx.commit(deadline).await?;
        return Ok(ClaimedAttemptsBatch {
            read: 0,
            released: 0,
            permits: 0,
        });
    }

    let mut ids = Vec::with_capacity(locked.len());
    let mut route_ids = Vec::with_capacity(locked.len());
    let mut queue_stripes: Vec<Option<i16>> = Vec::with_capacity(locked.len());
    let mut cluster_stripes: Vec<Option<i16>> = Vec::with_capacity(locked.len());
    for row in &locked {
        ids.push(column::<Uuid>(row, lock_stmt, "task_run_id")?);
        route_ids.push(column::<i32>(row, lock_stmt, "route_id")?);
        queue_stripes.push(column::<Option<i16>>(row, lock_stmt, "queue_stripe")?);
        cluster_stripes.push(column::<Option<i16>>(row, lock_stmt, "cluster_stripe")?);
    }

    let rel_stmt = &RELEASE_DEAD_WORKER_CLAIMED_ATTEMPTS;
    let rel_bound = rel_stmt.bind().value(&ids).value(&worker_id).finish();
    let released = execute_in(&mut tx, log, &rel_bound, deadline).await?;

    let permits = return_held_permits_in(
        &mut tx,
        log,
        &route_ids,
        &queue_stripes,
        &cluster_stripes,
        deadline,
    )
    .await?;
    owe_route_notices_in(&mut tx, log, &route_ids, deadline).await?;

    tx.commit(deadline).await?;
    Ok(ClaimedAttemptsBatch {
        read: locked.len(),
        released,
        permits,
    })
}

async fn scan_begun_attempts_batch(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    limit: i64,
    without: &[Uuid],
) -> Result<Vec<DeadWorkerBegunAttempt>, BrokerError> {
    let stmt = &SCAN_DEAD_WORKER_BEGUN_ATTEMPTS;
    let bound = stmt
        .bind()
        .value(&worker_id)
        .value(&limit)
        .value(&without)
        .finish();
    log.log(stmt);
    let rows = pool
        .query(
            CheckoutClass::Reserved,
            &bound,
            pool.worker_parent_work_deadline(),
        )
        .await?;

    begun_attempts_of_rows(&rows, stmt, worker_id)
}

/// The begun and stop-requested attempt entries of the task runs `runs` that
/// `worker_id` holds. Reads only.
///
/// Errors: [`BrokerError`] when the statement or the decode of a row failed.
pub(crate) async fn read_begun_attempts_of_runs(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    runs: &[Uuid],
) -> Result<Vec<DeadWorkerBegunAttempt>, BrokerError> {
    let stmt = &READ_BEGUN_ATTEMPTS_OF_RUNS;
    let bound = stmt.bind().value(&worker_id).value(&runs).finish();
    log.log(stmt);
    let rows = pool
        .query(
            CheckoutClass::Reserved,
            &bound,
            pool.worker_parent_work_deadline(),
        )
        .await?;
    begun_attempts_of_rows(&rows, stmt, worker_id)
}

/// At most `limit` begun and stop-requested attempt entries of the worker
/// `worker_id` that registered at `booted_at`; none when its row is gone or
/// belongs to another registration. Reads only.
///
/// Errors: [`BrokerError`] when the statement or the decode of a row failed.
pub(crate) async fn read_begun_attempts_of_registration(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    booted_at: DateTime<Utc>,
    limit: i64,
) -> Result<Vec<DeadWorkerBegunAttempt>, BrokerError> {
    let stmt = &READ_BEGUN_ATTEMPTS_OF_REGISTRATION;
    let bound = stmt
        .bind()
        .value(&worker_id)
        .value(&limit)
        .value(&booted_at)
        .finish();
    log.log(stmt);
    let rows = pool
        .query(
            CheckoutClass::Reserved,
            &bound,
            pool.worker_parent_work_deadline(),
        )
        .await?;
    begun_attempts_of_rows(&rows, stmt, worker_id)
}

/// The begun attempts in `rows` of the statement `stmt`, held by `worker_id`.
fn begun_attempts_of_rows(
    rows: &[Row],
    stmt: &TypedStatement,
    worker_id: i32,
) -> Result<Vec<DeadWorkerBegunAttempt>, BrokerError> {
    let mut entries = Vec::with_capacity(rows.len());
    for row in rows {
        entries.push(DeadWorkerBegunAttempt {
            task_run_id: column(row, stmt, "task_run_id")?,
            workflow_run_id: column(row, stmt, "workflow_run_id")?,
            worker_id,
            state: column(row, stmt, "state")?,
            attempt: column(row, stmt, "attempt")?,
            claim_generation: column(row, stmt, "claim_generation")?,
            route_id: column(row, stmt, "route_id")?,
            task_name_id: column(row, stmt, "task_name_id")?,
            origin: column(row, stmt, "origin")?,
            stop_cause: column(row, stmt, "stop_cause")?,
            retention_class_id: column(row, stmt, "retention_class_id")?,
            queue_stripe: column(row, stmt, "queue_stripe")?,
            cluster_stripe: column(row, stmt, "cluster_stripe")?,
            run_limit_id: column(row, stmt, "run_limit_id")?,
            limit_key_digest: column(row, stmt, "limit_key_digest")?,
        });
    }
    Ok(entries)
}

/// One claimed wake-up entry of a dead worker.
struct DeadWorkerClaimedWakeUp {
    workflow_run_id: Uuid,
    retention_class_id: i16,
    claim_generation: i64,
    route_id: i32,
    queue_stripe: Option<i16>,
    cluster_stripe: Option<i16>,
}

/// What the release of one claimed wake-up did.
struct WakeUpReleased {
    /// The entries released: 1, or 0 when the entry left the dead worker
    /// meanwhile or the release answered `QUARANTINED` or `DEFECT`.
    released: u64,
    permits: u64,
}

/// The next claimed wake-ups of the dead worker after the run `after`.
async fn scan_claimed_wake_ups(
    reaper: Reaper<'_>,
    worker_id: i32,
    after: Uuid,
) -> Result<Vec<DeadWorkerClaimedWakeUp>, BrokerError> {
    let statement = &SCAN_DEAD_WORKER_CLAIMED_WAKE_UPS;
    let bound = statement
        .bind()
        .value(&worker_id)
        .value(&reaper.max_entries_per_step)
        .value(&after)
        .finish();
    reaper.log.log(statement);
    let rows = reaper
        .pool
        .query(
            CheckoutClass::Reserved,
            &bound,
            reaper.pool.worker_parent_work_deadline(),
        )
        .await?;
    let mut claimed = Vec::with_capacity(rows.len());
    for row in &rows {
        let workflow_run_id: Uuid = column(row, statement, "workflow_run_id")?;
        let claim_generation: Option<i64> = column(row, statement, "claim_generation")?;
        // A claimed entry holds its generation (CHECK
        // perennial_wake_up_queue_generation_by_state).
        let Some(claim_generation) = claim_generation else {
            return Err(RowDecodeError::Shape {
                statement: statement.name(),
                reason: format!(
                    "the claimed wake-up entry of workflow run {workflow_run_id} has no claim \
                     generation"
                ),
            }
            .into());
        };
        claimed.push(DeadWorkerClaimedWakeUp {
            workflow_run_id,
            retention_class_id: column(row, statement, "retention_class_id")?,
            claim_generation,
            route_id: column(row, statement, "route_id")?,
            queue_stripe: column(row, statement, "queue_stripe")?,
            cluster_stripe: column(row, statement, "cluster_stripe")?,
        });
    }
    Ok(claimed)
}

/// Releases one claimed wake-up in a transaction of its own.
///
/// Errors: a failed statement; nothing of the release committed, unless the
/// commit has an unknown outcome.
async fn release_claimed_wake_up(
    reaper: Reaper<'_>,
    worker_id: i32,
    wake_up: &DeadWorkerClaimedWakeUp,
) -> Result<WakeUpReleased, BrokerError> {
    let Reaper { pool, log, .. } = reaper;
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_reserved(pool, &REAPER_RELEASE_WAKE_UP, deadline).await?;
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await?;
    tx.watch_spans(wake_up.workflow_run_id, wake_up.retention_class_id);

    let release = REAPER_RELEASE_WAKE_UP
        .bind()
        .value(&wake_up.workflow_run_id)
        .value(&wake_up.retention_class_id)
        .value(&worker_id)
        .value(&wake_up.claim_generation)
        .finish();
    let answered = query_in(&mut tx, log, &release, deadline).await?;
    // A select of one function call: one row always.
    let status: String = column(
        &one_row(answered, &REAPER_RELEASE_WAKE_UP)?,
        &REAPER_RELEASE_WAKE_UP,
        "status",
    )?;
    let done = match decode_release_outcome(REAPER_RELEASE_WAKE_UP.name(), &status)? {
        WakeUpReleaseOutcome::Released
        | WakeUpReleaseOutcome::Suspended
        | WakeUpReleaseOutcome::AlreadyEnded => WakeUpReleased {
            released: 1,
            permits: u64::from(wake_up.queue_stripe.is_some())
                + u64::from(wake_up.cluster_stripe.is_some()),
        },
        WakeUpReleaseOutcome::RunAbsent => {
            release_wake_up_of_absent_run_in(&mut tx, log, worker_id, wake_up, deadline).await?
        }
        // Not counted as a release of this pass: another claim holds the
        // entry or it is gone; `QUARANTINED` and `DEFECT` keep what the
        // release function wrote.
        WakeUpReleaseOutcome::Quarantined
        | WakeUpReleaseOutcome::LostClaim
        | WakeUpReleaseOutcome::WakeUpAbsent
        | WakeUpReleaseOutcome::Defect => WakeUpReleased {
            released: 0,
            permits: 0,
        },
    };
    tx.commit(deadline).await?;
    Ok(done)
}

/// Returns the entry of a wake-up whose run row is absent (a synthetic entry,
/// or one whose leaf was purged) to waiting, with its permits and its notice.
async fn release_wake_up_of_absent_run_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    worker_id: i32,
    wake_up: &DeadWorkerClaimedWakeUp,
    deadline: WorkDeadline,
) -> Result<WakeUpReleased, BrokerError> {
    let ids = [wake_up.workflow_run_id];
    let ids: &[Uuid] = &ids;
    let release = RELEASE_DEAD_WORKER_CLAIMED_WAKE_UPS
        .bind()
        .value(&ids)
        .value(&worker_id)
        .finish();
    let released = execute_in(tx, log, &release, deadline).await?;
    if released == 0 {
        return Ok(WakeUpReleased {
            released: 0,
            permits: 0,
        });
    }
    let permits = return_held_permits_in(
        tx,
        log,
        &[wake_up.route_id],
        &[wake_up.queue_stripe],
        &[wake_up.cluster_stripe],
        deadline,
    )
    .await?;
    owe_route_notices_in(tx, log, &[wake_up.route_id], deadline).await?;
    Ok(WakeUpReleased { released, permits })
}

/// Returns the queue and cluster permits that released entries held, inside
/// `tx`: entry `i` has the route `route_ids[i]` and the stripes at `i`. Answers
/// how many.
async fn return_held_permits_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    route_ids: &[i32],
    queue_stripes: &[Option<i16>],
    cluster_stripes: &[Option<i16>],
    deadline: WorkDeadline,
) -> Result<u64, BrokerError> {
    let has_any_permit =
        queue_stripes.iter().any(Option::is_some) || cluster_stripes.iter().any(Option::is_some);
    if !has_any_permit {
        return Ok(0);
    }
    let statement = &RETURN_HELD_PERMITS;
    let bound = statement
        .bind()
        .value(&route_ids)
        .value(&queue_stripes)
        .value(&cluster_stripes)
        .finish();
    let row = one_row(query_in(tx, log, &bound, deadline).await?, statement)?;
    let returned: i64 = column(&row, statement, "returned")?;
    Ok(count_column(statement.name(), "returned", returned)?)
}

/// Owes the claim wake of each route in `route_ids` inside `tx`.
async fn owe_route_notices_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    route_ids: &[i32],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let bound = OWE_ROUTE_NOTICES.bind().value(&route_ids).finish();
    let _owed = query_in(tx, log, &bound, deadline).await?;
    Ok(())
}

/// Atomically verifies zero attempt/wake-up entries remain for `worker_id`,
/// marks `reaped_at = greatest(perennial_now(), dead_at)`, and deletes the
/// worker's rows from `perennial_worker_workflow_versions` inside one
/// transaction.
async fn finalize_reaped_worker_if_empty(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
) -> Result<(Option<DateTime<Utc>>, u64), BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_reserved(pool, &MARK_WORKER_REAPED_IF_EMPTY, deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;

    let mark_stmt = &MARK_WORKER_REAPED_IF_EMPTY;
    let mark_bound = mark_stmt.bind().value(&worker_id).finish();
    let rows = query_in(&mut tx, log, &mark_bound, deadline).await?;

    let Some(row) = first_row(rows) else {
        tx.commit(deadline).await?;
        return Ok((None, 0));
    };
    let reaped_at: DateTime<Utc> = column(&row, mark_stmt, "reaped_at")?;

    let del_stmt = &DELETE_REAPED_WORKER_WORKFLOW_VERSIONS;
    let del_bound = del_stmt.bind().value(&worker_id).finish();
    let deleted = execute_in(&mut tx, log, &del_bound, deadline).await?;

    tx.commit(deadline).await?;
    tracing::info!(
        worker_id,
        workflow_versions_deleted = deleted,
        reaped_at = %reaped_at,
        "reaper finished reaping dead worker {worker_id}",
    );
    Ok((Some(reaped_at), deleted))
}

async fn checkout_reserved(
    pool: &CorePool,
    first: &TypedStatement,
    deadline: WorkDeadline,
) -> Result<perennial_core_db::db::PooledConnection, BrokerError> {
    pool.checkout_before(CheckoutClass::Reserved, deadline)
        .await
        .map_err(|cause| {
            BrokerError::Statement(StatementFailure::NotSent {
                statement: first.name(),
                cause: NotSentCause::Checkout(cause),
            })
        })
}
