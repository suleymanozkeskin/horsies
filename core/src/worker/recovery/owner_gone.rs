//! Two-read monotonic beat-count worker death declaration and crash-resumable
//! unreaped worker reaper.
//!
//! - [`OwnerDeathTracker`] judges worker death purely on the reaper's local
//!   monotonic clock (`Instant`), making it completely immune to PostgreSQL
//!   clock steps. A live worker whose `beat_count` remains unchanged across
//!   reads spanning at least `death_span` (`T_dead`) is declared dead via a
//!   compare-and-swap on `horsies_workers`:
//!   `UPDATE horsies_workers SET dead_at = greatest(horsies_now(), alive_at)
//!    WHERE worker_id = $1 AND dead_at IS NULL AND stopped_at IS NULL AND beat_count = $2
//!    RETURNING dead_at`. A stopped worker (`stopped_at` set) is not read and not declared.
//! - [`reap_unreaped_workers`] reads `horsies_workers_unreaped`
//!   (`dead_at IS NOT NULL AND reaped_at IS NULL`), releases claimed
//!   `horsies_attempt_queue` and `horsies_wake_up_queue` entries (atomically
//!   returning held queue and cluster permit stripes to
//!   `horsies_queue_permit_stripes`), delegates begun/stop-requested attempts
//!   (`state IN (3, 5)`) to an optional [`DeadWorkerEntryReleaser`] hook, and
//!   once zero entries remain for the dead worker atomically deletes its
//!   `horsies_worker_workflow_versions` rows and marks
//!   `reaped_at = greatest(horsies_now(), dead_at)`.

use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{
    column, count_column, execute_in, first_row, one_row, query_in, RowDecodeError, StatementLog,
};
use crate::broker::BrokerError;
use crate::db::{
    CheckoutClass, CorePool, IsolationLevel, NotSentCause, ParameterType, Row, StatementFailure,
    Transaction, TypedStatement, WorkDeadline,
};
use crate::workflow_engine::wake_up::{decode_release_outcome, WakeUpReleaseOutcome};

#[cfg(test)]
mod tests;

/// Default maximum unreaped dead workers processed per reaper pass.
pub const DEFAULT_REAP_WORKERS: i64 = 16;

/// Default maximum queue entries released or inspected per worker per pass step.
pub const DEFAULT_REAP_ENTRIES_PER_STEP: i64 = 256;

/// Upper bound on workers remembered by one [`OwnerDeathTracker`]. If exceeded,
/// memory is cleared so judgement is only delayed, never accelerated.
const MAX_TRACKED_WORKERS: usize = 100_000;

static READ_LIVE_WORKERS: TypedStatement = TypedStatement::new(
    "read_live_workers",
    "SELECT worker_id, beat_count \
     FROM horsies.horsies_workers \
     WHERE dead_at IS NULL AND stopped_at IS NULL \
     ORDER BY worker_id",
    &[],
);

static DECLARE_WORKER_DEAD_CAS: TypedStatement = TypedStatement::new(
    "declare_worker_dead_cas",
    "UPDATE horsies.horsies_workers \
     SET dead_at = greatest(horsies.horsies_now(), alive_at) \
     WHERE worker_id = $1 AND dead_at IS NULL AND stopped_at IS NULL AND beat_count = $2 \
     RETURNING dead_at",
    &[ParameterType::Int4, ParameterType::Int8],
);

static SELECT_UNREAPED_WORKERS: TypedStatement = TypedStatement::new(
    "select_unreaped_workers",
    "SELECT worker_id \
     FROM horsies.horsies_workers \
     WHERE dead_at IS NOT NULL AND reaped_at IS NULL \
     ORDER BY worker_id \
     LIMIT $1",
    &[ParameterType::Int8],
);

/// Picks up to `$2` claimed (`state = 2`) attempts belonging to dead worker
/// `$1` via the unbounded lease index (`claimed_at IS NOT NULL`) and locks
/// them in ascending `task_run_id` order.
static LOCK_DEAD_WORKER_CLAIMED_ATTEMPTS: TypedStatement = TypedStatement::new(
    "lock_dead_worker_claimed_attempts",
    "SELECT q.task_run_id, q.route_id, q.queue_stripe, q.cluster_stripe \
     FROM horsies.horsies_attempt_queue q \
     WHERE q.task_run_id = ANY(ARRAY( \
         SELECT a.task_run_id \
         FROM horsies.horsies_attempt_queue a \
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
    "UPDATE horsies.horsies_attempt_queue \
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
/// held by dead worker `$1` via the unbounded lease index.
static SCAN_DEAD_WORKER_BEGUN_ATTEMPTS: TypedStatement = TypedStatement::new(
    "scan_dead_worker_begun_attempts",
    "SELECT task_run_id, workflow_run_id, state, attempt, claim_generation, route_id, \
            task_name_id, origin, stop_cause, retention_class_id, queue_stripe, \
            cluster_stripe, run_limit_id, limit_key_digest \
     FROM horsies.horsies_attempt_queue \
     WHERE claimed_at IS NOT NULL \
       AND lease_until >= '-infinity'::timestamptz \
       AND lease_until <= 'infinity'::timestamptz \
       AND worker_id = $1 \
       AND state IN (3, 5) \
     ORDER BY lease_until, task_run_id \
     LIMIT $2",
    &[ParameterType::Int4, ParameterType::Int8],
);

/// Reads the begun or stop-requested (`state IN (3, 5)`) attempt entries of
/// the task runs `$2` that worker `$1` holds, by their key.
static READ_BEGUN_ATTEMPTS_OF_RUNS: TypedStatement = TypedStatement::new(
    "read_begun_attempts_of_runs",
    "SELECT task_run_id, workflow_run_id, state, attempt, claim_generation, route_id, \
            task_name_id, origin, stop_cause, retention_class_id, queue_stripe, \
            cluster_stripe, run_limit_id, limit_key_digest \
     FROM horsies.horsies_attempt_queue \
     WHERE task_run_id = ANY($2) \
       AND worker_id = $1 \
       AND state IN (3, 5) \
     ORDER BY task_run_id",
    &[ParameterType::Int4, ParameterType::UuidArray],
);

/// Scans up to `$2` claimed (`state = 2`) wake-ups belonging to dead worker
/// `$1` via `horsies_wake_up_queue_claimed_by_worker` in ascending
/// `workflow_run_id` order.
static SCAN_DEAD_WORKER_CLAIMED_WAKE_UPS: TypedStatement = TypedStatement::new(
    "scan_dead_worker_claimed_wake_ups",
    "SELECT workflow_run_id, retention_class_id, claim_generation, \
            route_id, queue_stripe, cluster_stripe \
     FROM horsies.horsies_wake_up_queue \
     WHERE worker_id = $1 AND state = 2 \
     ORDER BY workflow_run_id \
     LIMIT $2",
    &[ParameterType::Int4, ParameterType::Int8],
);

static REAPER_RELEASE_WAKE_UP: TypedStatement = TypedStatement::new(
    "reaper_release_wake_up",
    "SELECT horsies.horsies_release_wake_up($1, $2, $3, $4, 10::smallint) AS status",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Int8,
    ],
);

static RELEASE_DEAD_WORKER_CLAIMED_WAKE_UPS: TypedStatement = TypedStatement::new(
    "release_dead_worker_claimed_wake_ups",
    "UPDATE horsies.horsies_wake_up_queue \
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

/// Aggregates held queue and cluster permit stripes for released entries in
/// deterministic ascending `(pool_id, stripe)` order.
static AGGREGATE_PERMIT_RETURNS: TypedStatement = TypedStatement::new(
    "aggregate_permit_returns",
    "WITH held(route_id, queue_stripe, cluster_stripe) AS ( \
         SELECT * FROM unnest($1::int4[], $2::int2[], $3::int2[]) \
     ), \
     raw_returns AS ( \
         SELECT p.pool_id, h.queue_stripe AS stripe, count(*)::int4 AS returned \
         FROM held h \
         JOIN horsies.horsies_claim_routes r ON r.route_id = h.route_id \
         JOIN horsies.horsies_queue_permit_pools p ON p.kind = 1 AND p.queue_id = r.queue_id \
         WHERE h.queue_stripe IS NOT NULL \
         GROUP BY p.pool_id, h.queue_stripe \
         UNION ALL \
         SELECT p.pool_id, h.cluster_stripe AS stripe, count(*)::int4 AS returned \
         FROM held h \
         JOIN horsies.horsies_queue_permit_pools p ON p.kind = 2 \
         WHERE h.cluster_stripe IS NOT NULL \
         GROUP BY p.pool_id, h.cluster_stripe \
     ) \
     SELECT pool_id, stripe, sum(returned)::int4 AS returned \
     FROM raw_returns \
     GROUP BY pool_id, stripe \
     ORDER BY pool_id ASC, stripe ASC",
    &[
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
    ],
);

static RETURN_PERMIT_STRIPE: TypedStatement = TypedStatement::new(
    "return_permit_stripe",
    "UPDATE horsies.horsies_queue_permit_stripes \
     SET free = free + $3 \
     WHERE pool_id = $1 AND stripe = $2",
    &[
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int4,
    ],
);

static MARK_WORKER_REAPED_IF_EMPTY: TypedStatement = TypedStatement::new(
    "mark_worker_reaped_if_empty",
    "UPDATE horsies.horsies_workers \
     SET reaped_at = greatest(horsies.horsies_now(), dead_at) \
     WHERE worker_id = $1 \
       AND dead_at IS NOT NULL \
       AND reaped_at IS NULL \
       AND NOT EXISTS ( \
           SELECT 1 FROM horsies.horsies_attempt_queue \
           WHERE claimed_at IS NOT NULL AND worker_id = $1 \
       ) \
       AND NOT EXISTS ( \
           SELECT 1 FROM horsies.horsies_wake_up_queue \
           WHERE worker_id = $1 \
       ) \
     RETURNING reaped_at",
    &[ParameterType::Int4],
);

static DELETE_REAPED_WORKER_WORKFLOW_VERSIONS: TypedStatement = TypedStatement::new(
    "delete_reaped_worker_workflow_versions",
    "DELETE FROM horsies.horsies_worker_workflow_versions \
     WHERE worker_id = $1",
    &[ParameterType::Int4],
);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ObservedWorker {
    beat_count: i64,
    first_observed_at: Instant,
}

/// Pure local monotonic clock tracker judging live workers stalled past
/// `death_span` (`T_dead`).
///
/// Completely immune to PostgreSQL wall-clock steps: only changes in a
/// worker's integer `beat_count` reset its observation timer.
#[derive(Debug, Clone)]
pub struct OwnerDeathTracker {
    death_span: Duration,
    observed: BTreeMap<i32, ObservedWorker>,
}

impl OwnerDeathTracker {
    /// Creates a tracker declaring a worker stalled once its `beat_count`
    /// stays unchanged for at least `death_span` on the local monotonic clock.
    pub fn new(death_span: Duration) -> Self {
        Self {
            death_span,
            observed: BTreeMap::new(),
        }
    }

    /// Configured death span (`T_dead`).
    pub const fn death_span(&self) -> Duration {
        self.death_span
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

    /// Feeds one live-worker snapshot (`(worker_id, beat_count)`) read at
    /// local monotonic instant `now`, excluding `self_worker_id`.
    ///
    /// - Updates `(beat_count, first_observed_at = now)` whenever a worker is
    ///   newly seen or its `beat_count` changed.
    /// - Prunes any worker no longer present in `live_rows`.
    /// - Returns `(worker_id, stalled_beat_count)` for every live peer whose
    ///   `beat_count` has stayed unchanged for `>= death_span`.
    pub fn observe_live_workers(
        &mut self,
        live_rows: &[(i32, i64)],
        now: Instant,
        self_worker_id: Option<i32>,
    ) -> Vec<(i32, i64)> {
        let live_ids: HashSet<i32> = live_rows
            .iter()
            .map(|&(worker_id, _)| worker_id)
            .filter(|&worker_id| self_worker_id != Some(worker_id))
            .collect();
        self.observed
            .retain(|worker_id, _| live_ids.contains(worker_id));

        if self.observed.len().saturating_add(live_ids.len()) > MAX_TRACKED_WORKERS {
            self.observed.clear();
        }

        let mut stalled = Vec::new();
        for &(worker_id, beat_count) in live_rows {
            if self_worker_id == Some(worker_id) {
                continue;
            }
            match self.observed.get_mut(&worker_id) {
                Some(entry) if entry.beat_count == beat_count => {
                    if now.saturating_duration_since(entry.first_observed_at) >= self.death_span {
                        stalled.push((worker_id, beat_count));
                    }
                }
                Some(entry) => {
                    entry.beat_count = beat_count;
                    entry.first_observed_at = now;
                }
                None => {
                    self.observed.insert(
                        worker_id,
                        ObservedWorker {
                            beat_count,
                            first_observed_at: now,
                        },
                    );
                }
            }
        }
        stalled.sort_unstable_by_key(|&(worker_id, _)| worker_id);
        stalled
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
/// for every peer stalled past `tracker.death_span()`.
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
        let beat_count: i64 = column(row, read_stmt, "beat_count")?;
        live_rows.push((worker_id, beat_count));
    }

    let stalled = tracker.observe_live_workers(&live_rows, now, self_worker_id);
    let mut declared = Vec::new();
    for (worker_id, stalled_beat_count) in stalled {
        let cas_stmt = &DECLARE_WORKER_DEAD_CAS;
        let cas_bound = cas_stmt
            .bind()
            .value(&worker_id)
            .value(&stalled_beat_count)
            .finish();
        log.log(cas_stmt);
        let cas_rows = pool
            .query(
                CheckoutClass::Reserved,
                &cas_bound,
                pool.worker_parent_work_deadline(),
            )
            .await?;
        if let Some(row) = first_row(cas_rows) {
            let dead_at: DateTime<Utc> = column(&row, cas_stmt, "dead_at")?;
            tracker.forget_worker(worker_id);
            tracing::warn!(
                worker_id,
                stalled_beat_count,
                dead_at = %dead_at,
                "reaper declared worker {worker_id} dead at beat_count {stalled_beat_count}",
            );
            declared.push(DeadWorkerDeclared {
                worker_id,
                stalled_beat_count,
                dead_at,
            });
        }
    }
    Ok(declared)
}

/// Batch limits controlling one unreaped-worker reap pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReapWorkersOptions {
    /// Maximum unreaped dead workers examined in one pass (`LIMIT $1` on
    /// `horsies_workers_unreaped`).
    pub max_workers_per_pass: i64,
    /// Maximum queue entries processed for a single dead worker during one
    /// pass step. Lower values bound transaction size and let a crash resume
    /// cleanly from `horsies_workers_unreaped`.
    pub max_entries_per_step: i64,
}

impl Default for ReapWorkersOptions {
    fn default() -> Self {
        Self {
            max_workers_per_pass: DEFAULT_REAP_WORKERS,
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

/// Outcome of one reap step for a single dead worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerReapOutcome {
    pub worker_id: i32,
    pub claimed_attempts_released: u64,
    pub begun_attempts_handled: u64,
    pub claimed_wake_ups_released: u64,
    pub permits_returned: u64,
    pub workflow_versions_deleted: u64,
    /// Set once no entries remain for `worker_id` and `reaped_at` committed.
    pub reaped_at: Option<DateTime<Utc>>,
}

/// Aggregate report of one [`reap_unreaped_workers`] pass.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReapWorkersReport {
    pub workers: Vec<WorkerReapOutcome>,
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

/// Scans `horsies_workers_unreaped` and reaps up to
/// `options.max_workers_per_pass` dead workers, bounding each worker step to
/// `options.max_entries_per_step` queue entries so a crash mid-reap resumes
/// cleanly on the next pass.
pub async fn reap_unreaped_workers(
    pool: &CorePool,
    log: StatementLog,
    options: ReapWorkersOptions,
    release_hook: Option<&dyn DeadWorkerEntryReleaser>,
) -> Result<ReapWorkersReport, BrokerError> {
    let worker_limit = options.max_workers_per_pass.max(1);
    let entry_limit = options.max_entries_per_step.max(1);

    let scan_stmt = &SELECT_UNREAPED_WORKERS;
    let scan_bound = scan_stmt.bind().value(&worker_limit).finish();
    log.log(scan_stmt);
    let worker_rows = pool
        .query(
            CheckoutClass::Reserved,
            &scan_bound,
            pool.worker_parent_work_deadline(),
        )
        .await?;

    let mut worker_ids = Vec::with_capacity(worker_rows.len());
    for row in &worker_rows {
        worker_ids.push(column::<i32>(row, scan_stmt, "worker_id")?);
    }

    let mut report = ReapWorkersReport::default();
    for worker_id in worker_ids {
        let outcome =
            reap_single_dead_worker(pool, log, worker_id, entry_limit, release_hook).await?;
        report.workers.push(outcome);
    }
    Ok(report)
}

async fn reap_single_dead_worker(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    max_entries_per_step: i64,
    release_hook: Option<&dyn DeadWorkerEntryReleaser>,
) -> Result<WorkerReapOutcome, BrokerError> {
    let mut remaining = max_entries_per_step.max(1);
    let mut permits_returned: u64 = 0;

    // Step 1: Release claimed (state = 2) attempt entries and return their permits.
    let (claimed_attempts_released, attempt_permits) =
        release_claimed_attempts_batch(pool, log, worker_id, remaining).await?;
    permits_returned = permits_returned.saturating_add(attempt_permits);
    remaining =
        remaining.saturating_sub(i64::try_from(claimed_attempts_released).unwrap_or(i64::MAX));

    // Step 2: Handle begun / stop-requested (state IN (3, 5)) attempts via optional hook.
    let mut begun_attempts_handled: u64 = 0;
    if remaining > 0 {
        let begun_entries = scan_begun_attempts_batch(pool, log, worker_id, remaining).await?;
        if !begun_entries.is_empty() {
            match release_hook {
                Some(hook) => {
                    let handled = hook
                        .release_begun_attempts(pool, log, worker_id, &begun_entries)
                        .await?;
                    begun_attempts_handled = handled;
                    remaining =
                        remaining.saturating_sub(i64::try_from(handled).unwrap_or(i64::MAX));
                }
                None => {
                    tracing::debug!(
                        worker_id,
                        begun_count = begun_entries.len(),
                        "dead worker {worker_id} still holds {} begun/stop-requested attempt(s) \
                         with no entry releaser attached; keeping reaped_at NULL",
                        begun_entries.len(),
                    );
                }
            }
        }
    }

    // Step 3: Release claimed (state = 2) wake-up entries and return their permits.
    let mut claimed_wake_ups_released: u64 = 0;
    if remaining > 0 {
        let (wake_ups_released, wake_up_permits) =
            release_claimed_wake_ups_batch(pool, log, worker_id, remaining).await?;
        claimed_wake_ups_released = wake_ups_released;
        permits_returned = permits_returned.saturating_add(wake_up_permits);
    }

    // Step 4: Finalization transaction — verify zero attempt/wake-up entries remain,
    // then atomically mark reaped_at and delete horsies_worker_workflow_versions rows.
    let (reaped_at, workflow_versions_deleted) =
        finalize_reaped_worker_if_empty(pool, log, worker_id).await?;

    Ok(WorkerReapOutcome {
        worker_id,
        claimed_attempts_released,
        begun_attempts_handled,
        claimed_wake_ups_released,
        permits_returned,
        workflow_versions_deleted,
        reaped_at,
    })
}

async fn release_claimed_attempts_batch(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    limit: i64,
) -> Result<(u64, u64), BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_reserved(pool, &LOCK_DEAD_WORKER_CLAIMED_ATTEMPTS, deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;

    let lock_stmt = &LOCK_DEAD_WORKER_CLAIMED_ATTEMPTS;
    let lock_bound = lock_stmt.bind().value(&worker_id).value(&limit).finish();
    let locked = query_in(&mut tx, log, &lock_bound, deadline).await?;

    if locked.is_empty() {
        tx.commit(deadline).await?;
        return Ok((0, 0));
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

    let permits = return_permit_stripes_in_tx(
        &mut tx,
        log,
        &route_ids,
        &queue_stripes,
        &cluster_stripes,
        deadline,
    )
    .await?;

    tx.commit(deadline).await?;
    Ok((released, permits))
}

async fn scan_begun_attempts_batch(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    limit: i64,
) -> Result<Vec<DeadWorkerBegunAttempt>, BrokerError> {
    let stmt = &SCAN_DEAD_WORKER_BEGUN_ATTEMPTS;
    let bound = stmt.bind().value(&worker_id).value(&limit).finish();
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

async fn release_claimed_wake_ups_batch(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    limit: i64,
) -> Result<(u64, u64), BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_reserved(pool, &SCAN_DEAD_WORKER_CLAIMED_WAKE_UPS, deadline).await?;

    let scan_stmt = &SCAN_DEAD_WORKER_CLAIMED_WAKE_UPS;
    let scan_bound = scan_stmt.bind().value(&worker_id).value(&limit).finish();
    let scanned = crate::broker::core_rows::query_on(&mut conn, log, &scan_bound, deadline).await?;

    if scanned.is_empty() {
        return Ok((0, 0));
    }

    let mut total_released: u64 = 0;
    let mut total_permits: u64 = 0;

    for row in &scanned {
        let workflow_run_id: Uuid = column(row, scan_stmt, "workflow_run_id")?;
        let retention_class_id: i16 = column(row, scan_stmt, "retention_class_id")?;
        let claim_generation: Option<i64> = column(row, scan_stmt, "claim_generation")?;
        let route_id: i32 = column(row, scan_stmt, "route_id")?;
        let queue_stripe: Option<i16> = column(row, scan_stmt, "queue_stripe")?;
        let cluster_stripe: Option<i16> = column(row, scan_stmt, "cluster_stripe")?;

        let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
        tx.watch_spans(workflow_run_id, retention_class_id);

        // A claimed entry holds its generation (CHECK
        // horsies_wake_up_queue_generation_by_state).
        let Some(gen_id) = claim_generation else {
            return Err(RowDecodeError::Shape {
                statement: scan_stmt.name(),
                reason: format!(
                    "the claimed wake-up entry of workflow run {workflow_run_id} has no claim \
                     generation"
                ),
            }
            .into());
        };
        let status = {
            let rel_rows = query_in(
                &mut tx,
                log,
                &REAPER_RELEASE_WAKE_UP
                    .bind()
                    .value(&workflow_run_id)
                    .value(&retention_class_id)
                    .value(&worker_id)
                    .value(&gen_id)
                    .finish(),
                deadline,
            )
            .await?;
            // A select of one function call: one row always.
            let raw: String = column(
                &one_row(rel_rows, &REAPER_RELEASE_WAKE_UP)?,
                &REAPER_RELEASE_WAKE_UP,
                "status",
            )?;
            decode_release_outcome(REAPER_RELEASE_WAKE_UP.name(), &raw)?
        };

        match status {
            WakeUpReleaseOutcome::Released
            | WakeUpReleaseOutcome::Suspended
            | WakeUpReleaseOutcome::AlreadyEnded => {
                tx.commit(deadline).await?;
                total_released = total_released.saturating_add(1);
                let returned_here =
                    u64::from(queue_stripe.is_some()) + u64::from(cluster_stripe.is_some());
                total_permits = total_permits.saturating_add(returned_here);
            }
            WakeUpReleaseOutcome::RunAbsent => {
                // Synthetic or purged-leaf queue entry without a backing run row:
                // release the queue entry back to state 1 and return its permits directly.
                let ids = vec![workflow_run_id];
                let released = execute_in(
                    &mut tx,
                    log,
                    &RELEASE_DEAD_WORKER_CLAIMED_WAKE_UPS
                        .bind()
                        .value(&ids)
                        .value(&worker_id)
                        .finish(),
                    deadline,
                )
                .await?;
                let permits = if released > 0 {
                    return_permit_stripes_in_tx(
                        &mut tx,
                        log,
                        &[route_id],
                        &[queue_stripe],
                        &[cluster_stripe],
                        deadline,
                    )
                    .await?
                } else {
                    0
                };
                tx.commit(deadline).await?;
                total_released = total_released.saturating_add(released);
                total_permits = total_permits.saturating_add(permits);
            }
            // Not counted as a release of this pass: another claim holds the
            // entry or it is gone; `QUARANTINED` and `DEFECT` keep what the
            // release function wrote.
            WakeUpReleaseOutcome::Quarantined
            | WakeUpReleaseOutcome::LostClaim
            | WakeUpReleaseOutcome::WakeUpAbsent
            | WakeUpReleaseOutcome::Defect => {
                tx.commit(deadline).await?;
            }
        }
    }

    Ok((total_released, total_permits))
}

/// Returns held queue and cluster permit stripes inside `tx` in deterministic
/// ascending `(pool_id, stripe)` order.
async fn return_permit_stripes_in_tx(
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

    let agg_stmt = &AGGREGATE_PERMIT_RETURNS;
    let agg_bound = agg_stmt
        .bind()
        .value(&route_ids)
        .value(&queue_stripes)
        .value(&cluster_stripes)
        .finish();
    let agg_rows = query_in(tx, log, &agg_bound, deadline).await?;

    let mut total_returned: u64 = 0;
    let ret_stmt = &RETURN_PERMIT_STRIPE;
    for row in &agg_rows {
        let pool_id: i16 = column(row, agg_stmt, "pool_id")?;
        let stripe: i16 = column(row, agg_stmt, "stripe")?;
        let returned: i32 = column(row, agg_stmt, "returned")?;
        let ret_bound = ret_stmt
            .bind()
            .value(&pool_id)
            .value(&stripe)
            .value(&returned)
            .finish();
        let _updated = execute_in(tx, log, &ret_bound, deadline).await?;
        let returned: u64 = count_column(agg_stmt.name(), "returned", returned)?;
        total_returned = total_returned.saturating_add(returned);
    }
    Ok(total_returned)
}

/// Atomically verifies zero attempt/wake-up entries remain for `worker_id`,
/// marks `reaped_at = greatest(horsies_now(), dead_at)`, and deletes the
/// worker's rows from `horsies_worker_workflow_versions` inside one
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
) -> Result<crate::db::PooledConnection, BrokerError> {
    pool.checkout_before(CheckoutClass::Reserved, deadline)
        .await
        .map_err(|cause| {
            BrokerError::Statement(StatementFailure::NotSent {
                statement: first.name(),
                cause: NotSentCause::Checkout(cause),
            })
        })
}
