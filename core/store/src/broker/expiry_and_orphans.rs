//! Background maintenance passes for task attempts: claim-lease expiry,
//! pre-attempt deadline expiration, and run-limit pass re-exports.
//!
//! Every terminal task expiration delegates to `perennial_end_task_run_batch` so
//! feed events, idempotency key transitions, run-limit place moves/waiter
//! removals, and change notices stay strictly atomic.

use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::claims::{is_undefined_table, load_retention_classes_in, retention_leaf_name};
use crate::broker::core_rows::{
    checkout_reserved, column, count_column, first_row, one_row, query_in, query_on,
    query_unnamed_in, read_on, roll_back, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::failed_rows::FailedRows;
use crate::broker::pass_scan::{reads_on, MissingPartitions, PartitionOutlook, ScanStart};
use crate::broker::paused_queue_timers::{run_paused_queue_timer_pass, PausedQueueTimerReport};
use crate::broker::run_limits::acquire_limit_key_locks;
use crate::broker::terminalization::{
    end_task_runs_in_tx, EndBatchOptions, EndTaskRunItem, EndTaskRunItemOutcome,
};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::workflow_engine::hooks::run_end::{
    end_workflow_run_with_plan_in, read_run_hook_plan_in, EndLimitLocks, EndingWakeUp,
    WorkflowRunEnd, WorkflowRunEndWrite,
};
use crate::workflow_engine::hooks::steps::lock_limit_key_pairs_in;
use crate::workflow_engine::signals::{lock_runs_in_key_order_in, RunLockMode};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CorePool, IsolationLevel, ParameterType, PooledConnection, Transaction, TypedStatement,
    WorkDeadline,
};
use perennial_core_model::catalog::{DeadlineCause, WorkflowRunState};
use perennial_core_model::core::config::bounded::PassBatchSize;
use perennial_core_model::core::defaults::LOCK_NS_WORKFLOW_RUN;
use perennial_core_model::core::width::usize_of_u32;

static EXPIRE_ATTEMPT_CLAIMS: TypedStatement = TypedStatement::new(
    "expiry_expire_attempt_claims",
    "SELECT perennial.perennial_lease_expiry_pass($1) AS returned",
    &[ParameterType::Int4],
);

static EXPIRE_WAKE_UP_CLAIMS: TypedStatement = TypedStatement::new(
    "expiry_expire_wake_up_claims",
    "SELECT perennial.perennial_wake_up_claim_expiry_pass($1) AS returned",
    &[ParameterType::Int4],
);

static SCAN_EXPIRED_DEADLINES: TypedStatement = TypedStatement::new(
    "expiry_scan_expired_deadlines",
    "SELECT \
         task_run_id, \
         CASE WHEN origin = 4 AND workflow_run_id IS NOT NULL \
              THEN perennial.perennial_workflow_run_lock_key(workflow_run_id) \
              ELSE NULL \
         END AS wf_lock_key, \
         CASE WHEN run_limit_id IS NOT NULL AND limit_key_digest IS NOT NULL \
              THEN perennial.perennial_run_limit_lock_key(run_limit_id, limit_key_digest) \
              ELSE NULL \
         END AS limit_lock_key, \
         deadline \
     FROM perennial.perennial_attempt_queue \
     WHERE deadline IS NOT NULL \
       AND claimed_at IS NULL \
       AND deadline <= perennial.perennial_now() \
       AND (deadline, task_run_id) > ( \
             coalesce($2, '-infinity'::timestamptz), \
             coalesce($3, '00000000-0000-0000-0000-000000000000'::uuid) \
       ) \
     ORDER BY deadline, task_run_id \
     LIMIT $1",
    &[
        ParameterType::Int4,
        ParameterType::Timestamptz,
        ParameterType::Uuid,
    ],
);

static ACQUIRE_WORKFLOW_SHARED_LOCKS: TypedStatement = TypedStatement::new(
    "expiry_acquire_workflow_shared_locks",
    "WITH sorted AS MATERIALIZED ( \
         SELECT DISTINCT k \
         FROM pg_catalog.unnest($2::integer[]) AS u(k) \
         ORDER BY k \
     ) \
     SELECT pg_advisory_xact_lock_shared($1, k) FROM sorted",
    &[ParameterType::Int4, ParameterType::Int4Array],
);

static LOCK_DEADLINE_CANDIDATES: TypedStatement = TypedStatement::new(
    "expiry_lock_deadline_candidates",
    "SELECT \
         q.task_run_id, \
         q.retention_class_id, \
         q.state, \
         EXISTS ( \
             SELECT 1 \
             FROM perennial.perennial_queue_pauses qp \
             JOIN perennial.perennial_claim_routes r ON r.queue_id = qp.queue_id \
             WHERE r.route_id = q.route_id \
         ) AS queue_paused \
     FROM perennial.perennial_attempt_queue q \
     WHERE q.task_run_id = ANY($1::uuid[]) \
       AND q.state IN (1, 4, 6, 7) \
       AND q.deadline IS NOT NULL \
       AND q.deadline <= perennial.perennial_now() \
     ORDER BY q.task_run_id \
     FOR UPDATE OF q",
    &[ParameterType::UuidArray],
);

static SCAN_EXPIRED_WAKE_UP_DEADLINES: TypedStatement = TypedStatement::new(
    "expiry_scan_expired_wake_up_deadlines",
    "SELECT workflow_run_id, retention_class_id, deadline \
     FROM perennial.perennial_wake_up_queue \
     WHERE deadline IS NOT NULL \
       AND deadline <= perennial.perennial_now() \
       AND (deadline, workflow_run_id) > ( \
             coalesce($2, '-infinity'::timestamptz), \
             coalesce($3, '00000000-0000-0000-0000-000000000000'::uuid) \
       ) \
     ORDER BY deadline, workflow_run_id \
     LIMIT $1",
    &[
        ParameterType::Int4,
        ParameterType::Timestamptz,
        ParameterType::Uuid,
    ],
);

static LOCK_STATE6_WAKE_UP_DEADLINE: TypedStatement = TypedStatement::new(
    "expiry_lock_state6_wake_up_deadline",
    "SELECT state \
     FROM perennial.perennial_wake_up_queue \
     WHERE workflow_run_id = $1 \
       AND state = 6 \
       AND deadline IS NOT NULL \
       AND deadline <= perennial.perennial_now() \
     FOR UPDATE",
    &[ParameterType::Uuid],
);

/// Counts produced by one [`run_wake_up_deadline_pass`] execution.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WakeUpDeadlinePassReport {
    /// State-6 limit-waiting workflow runs ended expired (`state = 10`, cause `21`).
    pub expired_waiting_for_limit_place: usize,
    /// State-6 limit-waiting workflow runs ended cancelled by end window (`state = 9`, cause `22`).
    pub cancelled_by_end_window_waiting_for_limit_place: usize,
    /// Scanned candidates that were promoted or ended before locking.
    pub skipped: usize,
    /// Runs that did not end, because the partition of their run row is missing. They
    /// wait, and a pass ends them after the partition is there.
    pub not_ended_partition_missing: usize,
    /// Runs whose timer passed while their due wake-up waited on a paused queue.
    pub paused_queue: PausedQueueTimerReport,
}

impl WakeUpDeadlinePassReport {
    /// Total state-6 waiting workflow runs ended by this pass.
    pub const fn total_ended(&self) -> usize {
        self.expired_waiting_for_limit_place + self.cancelled_by_end_window_waiting_for_limit_place
    }
}

/// Counts produced by one [`run_deadline_pass`] execution.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DeadlinePassReport {
    /// Expired waiting/parked/arriving attempts on unpaused queues.
    pub expired_before_attempt: usize,
    /// Expired attempts whose queue was paused in the pass snapshot.
    pub expired_while_queue_paused: usize,
    /// Expired attempts waiting in a run-limit wait line (`state = 6`).
    pub expired_waiting_for_limit_place: usize,
    /// Scanned candidates that were no longer eligible when re-locked.
    pub skipped: usize,
    /// Expired attempts that did not end, because a partition of their end is missing.
    /// They wait, and a pass ends them after the partition is there.
    pub not_ended_partition_missing: usize,
}

impl DeadlinePassReport {
    /// Total task runs ended as expired by this pass.
    pub const fn total_expired(&self) -> usize {
        self.expired_before_attempt
            + self.expired_while_queue_paused
            + self.expired_waiting_for_limit_place
    }

    /// Adds the counts of `batch`.
    const fn add(&mut self, batch: Self) {
        self.expired_before_attempt += batch.expired_before_attempt;
        self.expired_while_queue_paused += batch.expired_while_queue_paused;
        self.expired_waiting_for_limit_place += batch.expired_waiting_for_limit_place;
        self.skipped += batch.skipped;
        self.not_ended_partition_missing += batch.not_ended_partition_missing;
    }
}

/// Runs one bounded claim-lease expiry pass: first the claims of attempts
/// (`perennial_lease_expiry_pass`), then the claims of wake-ups
/// (`perennial_wake_up_claim_expiry_pass`).
///
/// Returns expired claimed-not-begun (`state = 2`) attempts and wake-ups back
/// to waiting (`state = 1`), at most `batch_size` of each, without ending a
/// run or acquiring any run-limit key lock. The claim of a wake-up whose worker
/// was declared dead is expired at once. Gives how many went back, attempts and
/// wake-ups together.
///
/// Each part is one statement in autocommit. The permits that a part returns are
/// the last locks of its transaction, so the locks of the first part are gone
/// before the second part takes one.
///
/// Errors: [`BrokerError`] of the first part that failed. When the attempts fail,
/// the wake-ups are not sent. When the wake-ups fail, the attempts that went back
/// stay back, and the error does not tell how many. The pass is safe to run
/// again after each error: an entry that went back holds no claim.
pub async fn run_lease_expiry_pass(
    pool: &CorePool,
    log: StatementLog,
    batch_size: PassBatchSize,
) -> Result<usize, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_reserved(pool, &EXPIRE_ATTEMPT_CLAIMS, deadline).await?;
    let attempts =
        expire_claims_on(&mut conn, log, &EXPIRE_ATTEMPT_CLAIMS, batch_size, deadline).await?;
    let wake_ups =
        expire_claims_on(&mut conn, log, &EXPIRE_WAKE_UP_CLAIMS, batch_size, deadline).await?;
    Ok(attempts + wake_ups)
}

/// Sends `statement`, one part of [`run_lease_expiry_pass`], in autocommit.
/// Gives how many claims it gave back.
async fn expire_claims_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    statement: &'static TypedStatement,
    batch_size: PassBatchSize,
    deadline: WorkDeadline,
) -> Result<usize, BrokerError> {
    let batch_size_i32 = batch_size.as_i32();
    let bound = statement.bind().value(&batch_size_i32).finish();
    let rows = query_on(conn, log, &bound, deadline).await?;
    let row = one_row(rows, statement)?;
    let returned: i32 = column(&row, statement, "returned")?;
    Ok(count_column(statement.name(), "returned", returned)?)
}

/// Where a task run waited when its deadline passed: the end cause that the
/// deadline pass writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TaskDeadlinePlace {
    /// Waiting for a place of its run limit.
    WaitingForLimitPlace,
    /// Waiting while its queue is paused.
    WhileQueuePaused,
    /// Waiting for its first attempt.
    BeforeAttempt,
}

impl TaskDeadlinePlace {
    /// The deadline cause of the place. Pure.
    const fn cause(self) -> DeadlineCause {
        match self {
            Self::WaitingForLimitPlace => DeadlineCause::DeadlinePassedWaitingForLimitPlace,
            Self::WhileQueuePaused => DeadlineCause::DeadlinePassedWhileQueuePaused,
            Self::BeforeAttempt => DeadlineCause::DeadlinePassedBeforeAttempt,
        }
    }
}

/// The rows of one scan of [`SCAN_EXPIRED_DEADLINES`]: at least one.
struct ScannedDeadlines {
    task_run_ids: Vec<Uuid>,
    workflow_lock_keys: BTreeSet<i32>,
    limit_lock_keys: Vec<i32>,
    /// Behind the last row.
    behind: ScanStart,
}

/// Ends the task runs whose deadline passed before an attempt began, the earliest
/// deadlines first.
///
/// The pass ends a batch of at most `batch_size` runs in one transaction. A run whose end
/// needs a missing partition stays as it is and holds back no other run: the pass counts it
/// and writes one warning for each such partition. When a full batch held such a run, the pass
/// reads the next batch behind it, so each pass reaches every run that can end. The
/// waiting runs whose deadline passed bound the count of the batches.
///
/// Lock order of a batch:
/// 1. Plain scan of `perennial_attempt_queue` via the deadline partial index.
/// 2. Shared workflow run advisory locks (`LOCK_NS_WORKFLOW_RUN = 1213354823`)
///    ascending for origin-4 candidates.
/// 3. Exclusive run-limit key advisory locks (`LOCK_NS_LIMIT_KEY = 1213354828`)
///    ascending for limited candidates.
/// 4. Re-lock eligible entries `FOR UPDATE` in `task_run_id` order with a
///    snapshot check against `perennial_queue_pauses`, then end the batch via
///    `perennial_end_task_run_batch(ended_by = 5, outcome = 4)`.
///
/// Errors: a statement of a batch failed. That batch is rolled back; the batches before it
/// stay ended, and the error does not tell how many runs they held. The pass is safe to
/// run again.
pub async fn run_deadline_pass(
    pool: &CorePool,
    log: StatementLog,
    batch_size: PassBatchSize,
) -> Result<DeadlinePassReport, BrokerError> {
    let mut missing = MissingPartitions::default();
    let report = end_passed_deadlines(pool, log, batch_size, &mut missing).await;
    missing.log("deadline pass of task runs");
    report
}

/// The batches of [`run_deadline_pass`]. Counts the missing partitions in `missing`.
async fn end_passed_deadlines(
    pool: &CorePool,
    log: StatementLog,
    batch_size: PassBatchSize,
    missing: &mut MissingPartitions,
) -> Result<DeadlinePassReport, BrokerError> {
    let mut conn =
        checkout_reserved(pool, &SCAN_EXPIRED_DEADLINES, pool.caller_work_deadline()).await?;
    let mut report = DeadlinePassReport::default();
    let mut start = ScanStart::Oldest;
    loop {
        let deadline = pool.caller_work_deadline();
        let mut tx = conn
            .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
            .await?;
        let Some(scanned) =
            scan_passed_deadlines_in(&mut tx, log, start, batch_size, deadline).await?
        else {
            roll_back(tx, deadline).await?;
            return Ok(report);
        };
        let batch = end_scanned_in(&mut tx, log, &scanned, missing, deadline).await?;
        tx.commit(deadline).await?;
        report.add(batch);
        if !reads_on(
            scanned.task_run_ids.len(),
            usize_of_u32(batch_size.get()),
            batch.not_ended_partition_missing,
        ) {
            return Ok(report);
        }
        start = scanned.behind;
    }
}

/// Reads at most `batch_size` runs whose deadline passed, from `start` on, with the lock
/// keys of their ends. `None`: there is none.
async fn scan_passed_deadlines_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    start: ScanStart,
    batch_size: PassBatchSize,
    deadline: WorkDeadline,
) -> Result<Option<ScannedDeadlines>, BrokerError> {
    let batch_size_i32 = batch_size.as_i32();
    let (at, run) = start.bound();
    let scan = SCAN_EXPIRED_DEADLINES
        .bind()
        .value(&batch_size_i32)
        .value(&at)
        .value(&run)
        .finish();
    let rows = query_in(tx, log, &scan, deadline).await?;
    let mut scanned = ScannedDeadlines {
        task_run_ids: Vec::with_capacity(rows.len()),
        workflow_lock_keys: BTreeSet::new(),
        limit_lock_keys: Vec::new(),
        behind: start,
    };
    for row in &rows {
        let run: Uuid = column(row, &SCAN_EXPIRED_DEADLINES, "task_run_id")?;
        let workflow_key: Option<i32> = column(row, &SCAN_EXPIRED_DEADLINES, "wf_lock_key")?;
        let limit_key: Option<i32> = column(row, &SCAN_EXPIRED_DEADLINES, "limit_lock_key")?;
        let at: DateTime<Utc> = column(row, &SCAN_EXPIRED_DEADLINES, "deadline")?;
        scanned.task_run_ids.push(run);
        scanned.workflow_lock_keys.extend(workflow_key);
        scanned.limit_lock_keys.extend(limit_key);
        scanned.behind = ScanStart::Behind { at, run };
    }
    Ok((!scanned.task_run_ids.is_empty()).then_some(scanned))
}

/// Takes the locks of `scanned` in the order of [`run_deadline_pass`] and gives the rows of
/// the entries that still wait with a passed deadline.
async fn lock_scanned_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    scanned: &ScannedDeadlines,
    deadline: WorkDeadline,
) -> Result<Vec<tokio_postgres::Row>, BrokerError> {
    // Advisory lock order: namespace 1213354823 (workflow shared) BEFORE
    // namespace 1213354828 (limit key exclusive).
    if !scanned.workflow_lock_keys.is_empty() {
        let namespace = LOCK_NS_WORKFLOW_RUN;
        let ascending: Vec<i32> = scanned.workflow_lock_keys.iter().copied().collect();
        let lock = ACQUIRE_WORKFLOW_SHARED_LOCKS
            .bind()
            .value(&namespace)
            .value(&ascending)
            .finish();
        let _locked_rows = query_in(tx, log, &lock, deadline).await?;
    }
    if !scanned.limit_lock_keys.is_empty() {
        acquire_limit_key_locks(tx, log, &scanned.limit_lock_keys, deadline).await?;
    }
    let lock = LOCK_DEADLINE_CANDIDATES
        .bind()
        .value(&scanned.task_run_ids)
        .finish();
    Ok(query_in(tx, log, &lock, deadline).await?)
}

/// Ends the runs of `scanned` that still wait with a passed deadline, in `tx`. It does not
/// commit. Counts the missing partitions in `missing`.
async fn end_scanned_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    scanned: &ScannedDeadlines,
    missing: &mut MissingPartitions,
    deadline: WorkDeadline,
) -> Result<DeadlinePassReport, BrokerError> {
    let locked = lock_scanned_in(tx, log, scanned, deadline).await?;
    let mut report = DeadlinePassReport {
        skipped: scanned.task_run_ids.len().saturating_sub(locked.len()),
        ..DeadlinePassReport::default()
    };
    if locked.is_empty() {
        return Ok(report);
    }
    let mut items = Vec::with_capacity(locked.len());
    let mut places = Vec::with_capacity(locked.len());
    for row in &locked {
        let task_run_id: Uuid = column(row, &LOCK_DEADLINE_CANDIDATES, "task_run_id")?;
        let retention_class_id: i16 = column(row, &LOCK_DEADLINE_CANDIDATES, "retention_class_id")?;
        let state: i16 = column(row, &LOCK_DEADLINE_CANDIDATES, "state")?;
        let queue_paused: bool = column(row, &LOCK_DEADLINE_CANDIDATES, "queue_paused")?;
        let place = if state == 6 {
            TaskDeadlinePlace::WaitingForLimitPlace
        } else if queue_paused {
            TaskDeadlinePlace::WhileQueuePaused
        } else {
            TaskDeadlinePlace::BeforeAttempt
        };
        items.push(EndTaskRunItem::deadline_passed(
            task_run_id,
            retention_class_id,
            None,
            place.cause(),
        ));
        places.push(place);
    }
    let options = EndBatchOptions::default();
    let ended = end_task_runs_in_tx(tx, log, None, &items, options, deadline).await?;
    for ((task_run_id, outcome), place) in ended.results.into_iter().zip(places) {
        count_end(&mut report, missing, task_run_id, outcome, place);
    }
    Ok(report)
}

/// Counts `outcome`, the answer of the end of `task_run_id` that waited at `place`.
fn count_end(
    report: &mut DeadlinePassReport,
    missing: &mut MissingPartitions,
    task_run_id: Uuid,
    outcome: EndTaskRunItemOutcome,
    place: TaskDeadlinePlace,
) {
    match outcome {
        EndTaskRunItemOutcome::Applied { .. } => match place {
            TaskDeadlinePlace::WaitingForLimitPlace => report.expired_waiting_for_limit_place += 1,
            TaskDeadlinePlace::WhileQueuePaused => report.expired_while_queue_paused += 1,
            TaskDeadlinePlace::BeforeAttempt => report.expired_before_attempt += 1,
        },
        EndTaskRunItemOutcome::AlreadyApplied { .. }
        | EndTaskRunItemOutcome::LostClaim { .. }
        | EndTaskRunItemOutcome::SourceStateConflict { .. }
        | EndTaskRunItemOutcome::TaskAbsent => report.skipped += 1,
        EndTaskRunItemOutcome::LeafNotMade { leaf_name } => {
            report.not_ended_partition_missing += 1;
            missing.count(leaf_name, task_run_id, PartitionOutlook::MadeByMaintenance);
        }
        EndTaskRunItemOutcome::LeafGone { leaf_name } => {
            report.not_ended_partition_missing += 1;
            missing.count(
                leaf_name,
                task_run_id,
                PartitionOutlook::NotMadeByMaintenance,
            );
        }
    }
}

/// Runs one bounded deadline pass over `perennial_wake_up_queue` state-6 waiters
/// (`perennial_wake_up_queue_deadline` partial index).
///
/// Only state-6 wake-up entries (waiting in a run-limit wait line) carry a
/// non-null `deadline`. Each expired waiter is settled in its own synchronous
/// transaction following strict global lock order (`perennial_workflow_runs` leaf
/// row `FOR UPDATE` -> `1213354823` -> `1213354828` -> `perennial_wake_up_queue`)
/// and ended via `perennial_end_workflow_run` so the waiter row, idempotency key,
/// packed feed event, and run change notices stay atomic.
///
/// The same pass enters the ending of the runs whose timer passed while their
/// due wake-up waited on a paused queue ([`run_paused_queue_timer_pass`]).
pub async fn run_wake_up_deadline_pass(
    pool: &CorePool,
    log: StatementLog,
    batch_size: i32,
) -> Result<WakeUpDeadlinePassReport, BrokerError> {
    let mut report = run_limit_waiter_deadline_pass(pool, log, batch_size).await?;
    report.paused_queue = run_paused_queue_timer_pass(pool, log, batch_size).await?;
    Ok(report)
}

/// Ends the runs that wait for a limit place and whose timer passed, the earliest deadlines
/// first. A run that cannot be settled holds back no other run: after a full batch with such
/// a run, the pass reads the next batch behind it.
async fn run_limit_waiter_deadline_pass(
    pool: &CorePool,
    log: StatementLog,
    batch_size: i32,
) -> Result<WakeUpDeadlinePassReport, BrokerError> {
    let Ok(batch_rows @ 1..) = usize::try_from(batch_size) else {
        return Ok(WakeUpDeadlinePassReport::default());
    };
    let mut conn = checkout_reserved(
        pool,
        &SCAN_EXPIRED_WAKE_UP_DEADLINES,
        pool.caller_work_deadline(),
    )
    .await?;
    let mut pass = WaiterPass::default();
    let mut start = ScanStart::Oldest;
    let ended = loop {
        let deadline = pool.caller_work_deadline();
        let scanned = match scan_expired_waiters(&mut conn, log, start, batch_size, deadline).await
        {
            Ok(scanned) => scanned,
            Err(failure) => break Err(failure),
        };
        match pass.settle(&mut conn, log, &scanned, deadline).await {
            Ok(staying) if reads_on(scanned.runs.len(), batch_rows, staying) => {
                start = scanned.behind;
            }
            Ok(_) => break Ok(()),
            Err(failure) => break Err(failure),
        }
    };
    pass.missing.log(WAITER_PASS);
    ended?;
    pass.failed.finish(pass.report)
}

/// The name of the deadline pass of waiting workflow runs in the log.
const WAITER_PASS: &str = "deadline pass of waiting runs";

/// The rows of one scan of [`SCAN_EXPIRED_WAKE_UP_DEADLINES`].
struct ScannedWaiters {
    runs: Vec<WorkflowRunLocation>,
    /// Behind the last row; the start of the scan when it gave no row.
    behind: ScanStart,
}

/// Reads at most `batch_size` waiting runs whose timer passed, from `start` on.
async fn scan_expired_waiters(
    conn: &mut PooledConnection,
    log: StatementLog,
    start: ScanStart,
    batch_size: i32,
    deadline: WorkDeadline,
) -> Result<ScannedWaiters, BrokerError> {
    let (at, run) = start.bound();
    let scan = SCAN_EXPIRED_WAKE_UP_DEADLINES
        .bind()
        .value(&batch_size)
        .value(&at)
        .value(&run)
        .finish();
    let rows = read_on(conn, log, &scan, deadline).await?;
    let mut scanned = ScannedWaiters {
        runs: Vec::with_capacity(rows.len()),
        behind: start,
    };
    for row in &rows {
        let run: Uuid = column(row, &SCAN_EXPIRED_WAKE_UP_DEADLINES, "workflow_run_id")?;
        let at: DateTime<Utc> = column(row, &SCAN_EXPIRED_WAKE_UP_DEADLINES, "deadline")?;
        scanned.runs.push(WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: column(row, &SCAN_EXPIRED_WAKE_UP_DEADLINES, "retention_class_id")?,
        });
        scanned.behind = ScanStart::Behind { at, run };
    }
    Ok(scanned)
}

/// What the batches of one deadline pass of waiting runs did.
#[derive(Debug, Default)]
struct WaiterPass {
    report: WakeUpDeadlinePassReport,
    failed: FailedRows,
    missing: MissingPartitions,
}

impl WaiterPass {
    /// Settles each run of `scanned` in a transaction of its own. Gives how many of them
    /// stay as they are: their partition is missing, or their end failed.
    ///
    /// Errors: a failure that ends the pass ([`FailedRows::record`]).
    async fn settle(
        &mut self,
        conn: &mut PooledConnection,
        log: StatementLog,
        scanned: &ScannedWaiters,
        deadline: WorkDeadline,
    ) -> Result<usize, BrokerError> {
        let mut staying = 0;
        for &location in &scanned.runs {
            let run = location.workflow_run_id;
            let mut tx = conn
                .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
                .await?;
            match settle_expired_waiter_in(&mut tx, log, location, deadline).await {
                Ok(WaiterSettlement::NothingToEnd) => {
                    roll_back(tx, deadline).await?;
                    self.report.skipped += 1;
                }
                Ok(WaiterSettlement::PartitionMissing { leaf_name }) => {
                    roll_back(tx, deadline).await?;
                    self.report.not_ended_partition_missing += 1;
                    self.missing
                        .count(leaf_name, run, PartitionOutlook::NotRead);
                    staying += 1;
                }
                Ok(WaiterSettlement::EndedBefore) => {
                    tx.commit(deadline).await?;
                    self.report.skipped += 1;
                }
                Ok(WaiterSettlement::CancelledByEndWindow) => {
                    tx.commit(deadline).await?;
                    self.report.cancelled_by_end_window_waiting_for_limit_place += 1;
                }
                Ok(WaiterSettlement::Expired) => {
                    tx.commit(deadline).await?;
                    self.report.expired_waiting_for_limit_place += 1;
                }
                Err(failure) => {
                    // The failure is the answer; a refused rollback discards the connection.
                    let _rolled_back = roll_back(tx, deadline).await;
                    self.failed.record(WAITER_PASS, run, failure)?;
                    staying += 1;
                }
            }
        }
        Ok(staying)
    }
}

/// What the settle of one expired waiter found or wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
enum WaiterSettlement {
    /// The run is gone, it ended, or it waits no more: nothing was written.
    NothingToEnd,
    /// The partition of the run row is missing: nothing was written.
    PartitionMissing { leaf_name: String },
    /// The end function found the run ended.
    EndedBefore,
    /// The run ended cancelled: its end window came first.
    CancelledByEndWindow,
    /// The run ended expired: its deadline came first.
    Expired,
}

/// The facts of one waiting run that its end reads from its locked row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WaitingRun {
    deadline: Option<DateTime<Utc>>,
    end_window_ends_at: Option<DateTime<Utc>>,
    /// The run limit and the key of the run.
    limit: Option<(i32, Uuid)>,
    parent: Option<Uuid>,
}

/// What the lock of the row of one waiting run found.
#[derive(Debug, Clone, PartialEq, Eq)]
enum LockedWaitingRun {
    /// The row is locked, and the run did not end.
    Waiting(WaitingRun),
    /// The run or its class is gone, or the run ended.
    NoneWaits,
    /// The partition of the row is missing. The transaction is aborted.
    PartitionMissing { leaf_name: String },
}

const LOCK_WAITING_RUN: &str = "expiry_lock_workflow_run_leaf";

/// Reads `column` of the row that [`LOCK_WAITING_RUN`] locked.
fn waiting_run_column<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row tokio_postgres::Row,
    column: &'static str,
) -> Result<T, RowDecodeError> {
    row.try_get(column).map_err(|cause| RowDecodeError::Column {
        statement: LOCK_WAITING_RUN,
        column,
        cause,
    })
}

/// Locks the row of the run at `location` `FOR UPDATE` and reads its facts.
async fn lock_waiting_run_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    location: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<LockedWaitingRun, BrokerError> {
    let (run, class) = (location.workflow_run_id, location.retention_class_id);
    let classes = load_retention_classes_in(tx, log, &[class], deadline).await?;
    let Some(&meta) = classes.get(&class) else {
        return Ok(LockedWaitingRun::NoneWaits);
    };
    let leaf = retention_leaf_name("perennial_workflow_runs", run, class, meta)?;
    let leaf_sql = format!(
        "SELECT state, deadline, end_window_ends_at, run_limit_id, limit_key_digest, \
                parent_workflow_run_id \
         FROM perennial.{leaf} \
         WHERE id = $1 AND retention_class_id = $2 \
         FOR UPDATE"
    );
    let types = [ParameterType::Uuid, ParameterType::Int2];
    let locked = query_unnamed_in(
        tx,
        log,
        LOCK_WAITING_RUN,
        &leaf_sql,
        &types,
        &[&run, &class],
        deadline,
    )
    .await;
    let rows = match locked {
        Ok(rows) => rows,
        Err(failure) if is_undefined_table(&failure) => {
            return Ok(LockedWaitingRun::PartitionMissing { leaf_name: leaf });
        }
        Err(failure) => return Err(BrokerError::Statement(failure)),
    };
    let Some(row) = first_row(rows) else {
        return Ok(LockedWaitingRun::NoneWaits);
    };
    let state: i16 = waiting_run_column(&row, "state")?;
    if state >= WorkflowRunState::Completed.to_db_code() {
        return Ok(LockedWaitingRun::NoneWaits);
    }
    let limit_id: Option<i32> = waiting_run_column(&row, "run_limit_id")?;
    let limit_key: Option<Uuid> = waiting_run_column(&row, "limit_key_digest")?;
    Ok(LockedWaitingRun::Waiting(WaitingRun {
        deadline: waiting_run_column(&row, "deadline")?,
        end_window_ends_at: waiting_run_column(&row, "end_window_ends_at")?,
        limit: limit_id.zip(limit_key),
        parent: waiting_run_column(&row, "parent_workflow_run_id")?,
    }))
}

/// Ends one run whose entry waits for a limit place and whose timer passed,
/// with its run hooks, in `tx`. It does not commit.
///
/// Locks: the run row, then the workflow run locks of the run and of its
/// parent (its end reaches the parent) in ascending key order, then the limit
/// keys, then the entry.
///
/// Errors: a statement failed, or the end broke a rule of the stored model.
/// The caller rolls back.
async fn settle_expired_waiter_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    location: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<WaiterSettlement, BrokerError> {
    let workflow_run_id = location.workflow_run_id;
    let run = match lock_waiting_run_in(tx, log, location, deadline).await? {
        LockedWaitingRun::Waiting(run) => run,
        LockedWaitingRun::NoneWaits => return Ok(WaiterSettlement::NothingToEnd),
        LockedWaitingRun::PartitionMissing { leaf_name } => {
            return Ok(WaiterSettlement::PartitionMissing { leaf_name });
        }
    };
    let mut run_locks = vec![(workflow_run_id, RunLockMode::Exclusive)];
    run_locks.extend(run.parent.map(|parent| (parent, RunLockMode::Shared)));
    lock_runs_in_key_order_in(tx, log, &run_locks, deadline).await?;
    let Some(hook_plan) = read_run_hook_plan_in(tx, log, location, deadline).await? else {
        return Ok(WaiterSettlement::NothingToEnd);
    };
    let mut limit_pairs = hook_plan.limit_keys();
    limit_pairs.extend(run.limit);
    lock_limit_key_pairs_in(tx, log, &limit_pairs, deadline).await?;

    // The entry can have left the line before the limit key lock.
    let entry_rows = query_in(
        tx,
        log,
        &LOCK_STATE6_WAKE_UP_DEADLINE
            .bind()
            .value(&workflow_run_id)
            .finish(),
        deadline,
    )
    .await?;
    if entry_rows.is_empty() {
        return Ok(WaiterSettlement::NothingToEnd);
    }

    let is_end_window = run
        .end_window_ends_at
        .is_some_and(|ends_at| run.deadline.is_none_or(|deadline| ends_at <= deadline));
    let ending_cause: i16 = if is_end_window { 22 } else { 21 };

    let end_state = if is_end_window {
        WorkflowRunState::Cancelled
    } else {
        WorkflowRunState::Expired
    };
    let end = WorkflowRunEnd {
        run: location,
        end_state,
        wake_up: EndingWakeUp::NoWakeUp,
        steps_recorded: 0,
        result_or_error: None,
        ending_task_policy: Some(2),
        ending_cause,
        operator_reason: None,
        event_data: None,
        limit_locks: EndLimitLocks::HeldByTheCaller,
    };
    match end_workflow_run_with_plan_in(tx, log, &end, &hook_plan, deadline).await? {
        WorkflowRunEndWrite::Ended { .. } if is_end_window => {
            Ok(WaiterSettlement::CancelledByEndWindow)
        }
        WorkflowRunEndWrite::Ended { .. } => Ok(WaiterSettlement::Expired),
        WorkflowRunEndWrite::AlreadyEnded { .. }
        | WorkflowRunEndWrite::LostClaim
        | WorkflowRunEndWrite::RunAbsent => Ok(WaiterSettlement::EndedBefore),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
    use crate::history::enqueue::{
        prepare_task_send, DeclaredRunLimitBinding, PrepareSendConfig, TaskSendDeadline,
        TaskSendItem,
    };
    use crate::history::identity::uuid7::mint_task_id;
    use crate::test_support::sql;
    use crate::test_support::task_send_fixture::TaskSendFixture;
    use perennial_core_model::core::task::DeadlineScope;

    #[tokio::test]
    async fn deadline_pass_distinguishes_before_attempt_queue_paused_and_waiting_for_limit_place() {
        let fx = TaskSendFixture::new().await;
        let cfg = PrepareSendConfig::default();

        // A: plain_task on unpaused "default" queue, deadline +10s.
        let mut item_a = TaskSendItem::new("plain_task", fx.period_14d_class, b"a".to_vec());
        item_a.deadline = Some(TaskSendDeadline::AfterDue {
            duration: Duration::from_secs(10),
            scope: DeadlineScope::BeforeFirstAttempt,
        });
        let ans_a = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepare_task_send(&item_a, &cfg).unwrap(),
            SendMode::Fresh,
        )
        .await
        .unwrap();
        let id_a = match ans_a.item {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        };

        // B: capped_task on "capped" queue, pause "capped", deadline +10s.
        let capped_qid = fx.ids.queues["capped"];
        sql::query(
            "INSERT INTO perennial.perennial_queue_pauses (command_id, paused_at, queue_id) \
             VALUES ($1, perennial.perennial_now(), $2)",
        )
        .bind(mint_task_id().unwrap())
        .bind(capped_qid)
        .execute(&fx.pool)
        .await
        .unwrap();

        let mut item_b = TaskSendItem::new("capped_task", fx.period_14d_class, b"b".to_vec());
        item_b.deadline = Some(TaskSendDeadline::AfterDue {
            duration: Duration::from_secs(10),
            scope: DeadlineScope::BeforeFirstAttempt,
        });
        let ans_b = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepare_task_send(&item_b, &cfg).unwrap(),
            SendMode::Fresh,
        )
        .await
        .unwrap();
        let id_b = match ans_b.item {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        };

        // C1, C2 fill `wait_whole` (max_open = 2); C3 enters state 6 with deadline +10s.
        for tag in ["c1", "c2"] {
            let mut h = TaskSendItem::new(
                "wait_whole_task",
                fx.period_14d_class,
                tag.as_bytes().to_vec(),
            );
            h.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wait_whole"));
            let _ = send_task(
                &fx.core,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &prepare_task_send(&h, &cfg).unwrap(),
                SendMode::Fresh,
            )
            .await
            .unwrap();
        }
        let mut item_c3 = TaskSendItem::new("wait_whole_task", fx.period_14d_class, b"c3".to_vec());
        item_c3.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wait_whole"));
        item_c3.deadline = Some(TaskSendDeadline::AfterDue {
            duration: Duration::from_secs(10),
            scope: DeadlineScope::BeforeFirstAttempt,
        });
        let ans_c3 = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepare_task_send(&item_c3, &cfg).unwrap(),
            SendMode::Fresh,
        )
        .await
        .unwrap();
        let id_c3 = match ans_c3.item {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        };

        // Before deadline: 0 expired.
        let early = run_deadline_pass(
            &fx.core,
            StatementLog::Off,
            perennial_core_model::core::config::bounded::PassBatchSize::from_constant(64),
        )
        .await
        .unwrap();
        assert_eq!(early.total_expired(), 0);

        // Advance past deadline -> all 3 expire with distinct built-in codes.
        fx.advance_clock(Duration::from_secs(15)).await;
        let report = run_deadline_pass(
            &fx.core,
            StatementLog::Off,
            perennial_core_model::core::config::bounded::PassBatchSize::from_constant(64),
        )
        .await
        .unwrap();
        assert_eq!(report.expired_before_attempt, 1);
        assert_eq!(report.expired_while_queue_paused, 1);
        assert_eq!(report.expired_waiting_for_limit_place, 1);
        assert_eq!(report.total_expired(), 3);

        for (id, expected_code) in [
            (id_a, "DEADLINE_PASSED_BEFORE_ATTEMPT"),
            (id_b, "DEADLINE_PASSED_WHILE_QUEUE_PAUSED"),
            (id_c3, "DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE"),
        ] {
            let row = sql::query(
                "SELECT e.outcome, e.ended_by, ec.code \
                 FROM perennial.perennial_task_run_ends e \
                 JOIN perennial.perennial_error_codes ec ON ec.error_code_id = e.error_code_id \
                 WHERE e.task_run_id = $1 AND e.retention_class_id = $2",
            )
            .bind(id)
            .bind(fx.period_14d_class)
            .fetch_one(&fx.pool)
            .await
            .unwrap();
            assert_eq!(row.get::<_, i16>("outcome"), 4);
            assert_eq!(row.get::<_, i16>("ended_by"), 5);
            assert_eq!(row.get::<_, String>("code"), expected_code);
        }

        // Waiter row removed from wait_whole, while its 2 holders remain intact.
        let waiters_left: i64 =
            sql::query_scalar("SELECT count(*) FROM perennial.perennial_run_limit_waiters")
                .fetch_one(&fx.pool)
                .await
                .unwrap();
        assert_eq!(waiters_left, 0);
        let key_row = sql::query(
            "SELECT holders, waiters FROM perennial.perennial_run_limit_keys WHERE run_limit_id = $1",
        )
        .bind(fx.ids.run_limits["wait_whole"])
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(key_row.get::<_, i32>("holders"), 2);
        assert_eq!(key_row.get::<_, i32>("waiters"), 0);
    }

    #[tokio::test]
    async fn lease_expiry_pass_reclaims_expired_claimed_attempts_without_ending_or_releasing_limit_place(
    ) {
        let fx = TaskSendFixture::new().await;
        let cfg = PrepareSendConfig::default();

        let mut item = TaskSendItem::new(
            "capped_limited_task",
            fx.period_14d_class,
            b"lease".to_vec(),
        );
        item.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wait_whole"));
        let ans = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepare_task_send(&item, &cfg).unwrap(),
            SendMode::Fresh,
        )
        .await
        .unwrap();
        let task_run_id = match ans.item {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        };

        let pool_id = fx.ids.queue_permit_pools["capped"];
        let free_before: i32 = sql::query_scalar(
            "SELECT free FROM perennial.perennial_queue_permit_stripes WHERE pool_id = $1 AND stripe = 1",
        )
        .bind(pool_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();

        // Simulate a worker claiming the attempt (state 2, holding stripe 1, 30s lease).
        sql::query(
            "UPDATE perennial.perennial_queue_permit_stripes SET free = free - 1 \
             WHERE pool_id = $1 AND stripe = 1",
        )
        .bind(pool_id)
        .execute(&fx.pool)
        .await
        .unwrap();
        sql::query(
            "UPDATE perennial.perennial_attempt_queue \
             SET state = 2, \
                 worker_id = $2, \
                 claim_generation = nextval('perennial.perennial_claim_generation'), \
                 claimed_at = perennial.perennial_now(), \
                 lease_until = perennial.perennial_now() + interval '30 seconds', \
                 claims = 1, \
                 queue_stripe = 1 \
             WHERE task_run_id = $1",
        )
        .bind(task_run_id)
        .bind(fx.ids.worker_id)
        .execute(&fx.pool)
        .await
        .unwrap();

        // Before lease expiry: 0 reclaimed.
        assert_eq!(
            run_lease_expiry_pass(
                &fx.core,
                StatementLog::Off,
                perennial_core_model::core::config::bounded::PassBatchSize::from_constant(64)
            )
            .await
            .unwrap(),
            0
        );

        // Advance past lease_until -> reclaimed back to state 1.
        fx.advance_clock(Duration::from_secs(31)).await;
        assert_eq!(
            run_lease_expiry_pass(
                &fx.core,
                StatementLog::Off,
                perennial_core_model::core::config::bounded::PassBatchSize::from_constant(64)
            )
            .await
            .unwrap(),
            1
        );

        let q = sql::query(
            "SELECT state, worker_id, claim_generation, claimed_at, lease_until, \
                    claims, queue_stripe \
             FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
        )
        .bind(task_run_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(q.get::<_, i16>("state"), 1);
        assert_eq!(q.get::<_, Option<i32>>("worker_id"), None);
        assert_eq!(q.get::<_, Option<i64>>("claim_generation"), None);
        assert_eq!(
            q.get::<_, Option<chrono::DateTime<chrono::Utc>>>("claimed_at"),
            None
        );
        assert_eq!(
            q.get::<_, Option<chrono::DateTime<chrono::Utc>>>("lease_until"),
            None
        );
        assert_eq!(q.get::<_, i16>("claims"), 1);
        assert_eq!(q.get::<_, Option<i16>>("queue_stripe"), None);

        // Queue permit returned.
        let free_after: i32 = sql::query_scalar(
            "SELECT free FROM perennial.perennial_queue_permit_stripes WHERE pool_id = $1 AND stripe = 1",
        )
        .bind(pool_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(free_after, free_before);

        // Task run was NOT ended, and still holds its run-limit place!
        let end_count: i64 =
            sql::query_scalar("SELECT count(*) FROM perennial.perennial_task_run_ends")
                .fetch_one(&fx.pool)
                .await
                .unwrap();
        assert_eq!(end_count, 0);

        let still_holds_place: bool = sql::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM perennial.perennial_run_limit_places WHERE holder_id = $1)",
        )
        .bind(task_run_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert!(
            still_holds_place,
            "lease expiry must preserve run-limit place"
        );
    }

    async fn send_expiring(fx: &TaskSendFixture, tag: &str, deadline_seconds: u64) -> Uuid {
        send_expiring_in_class(fx, fx.period_14d_class, tag, deadline_seconds).await
    }

    async fn send_expiring_in_class(
        fx: &TaskSendFixture,
        class: i16,
        tag: &str,
        deadline_seconds: u64,
    ) -> Uuid {
        let mut item = TaskSendItem::new("plain_task", class, tag.as_bytes().to_vec());
        item.deadline = Some(TaskSendDeadline::AfterDue {
            duration: Duration::from_secs(deadline_seconds),
            scope: DeadlineScope::BeforeFirstAttempt,
        });
        let answer = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepare_task_send(&item, &PrepareSendConfig::default()).unwrap(),
            SendMode::Fresh,
        )
        .await
        .unwrap();
        match answer.item {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        }
    }

    /// Each expired pending task owes one `task_done` notice, written in the
    /// transaction of its end: a pass that ends three tasks owes three
    /// notices, each naming its task run once.
    #[tokio::test]
    async fn a_deadline_pass_owes_one_task_done_notice_for_each_task_it_ends() {
        let fx = TaskSendFixture::new().await;
        let mut sent = Vec::new();
        for (tag, seconds) in [("a", 10), ("b", 11), ("c", 12)] {
            sent.push(send_expiring(&fx, tag, seconds).await);
        }
        crate::test_support::owed_notices::send_every_owed_notice(&fx.pool).await;
        fx.advance_clock(Duration::from_secs(60)).await;

        let report = run_deadline_pass(
            &fx.core,
            StatementLog::Off,
            perennial_core_model::core::config::bounded::PassBatchSize::from_constant(64),
        )
        .await
        .unwrap();

        assert_eq!(report.total_expired(), 3);
        let mut owed: Vec<String> = sql::query_scalar(
            "SELECT payload FROM perennial.perennial_notice_outbox WHERE channel = 'task_done'",
        )
        .fetch_all(&fx.pool)
        .await
        .unwrap();
        owed.sort();
        let mut expected: Vec<String> = sent.iter().map(Uuid::to_string).collect();
        expected.sort();
        assert_eq!(owed, expected);
    }

    /// An expired end takes its end time from the database clock.
    #[tokio::test]
    async fn an_expired_end_takes_its_end_time_from_the_database_clock() {
        let fx = TaskSendFixture::new().await;
        let task = send_expiring(&fx, "clock", 10).await;
        fx.advance_clock(Duration::from_secs(3_600)).await;
        let before = fx.db_now().await;

        let report = run_deadline_pass(
            &fx.core,
            StatementLog::Off,
            perennial_core_model::core::config::bounded::PassBatchSize::from_constant(64),
        )
        .await
        .unwrap();
        let after = fx.db_now().await;

        assert_eq!(report.total_expired(), 1);
        let ended_at: chrono::DateTime<chrono::Utc> = sql::query_scalar(
            "SELECT ended_at FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
        )
        .bind(task)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert!(
            before <= ended_at && ended_at <= after,
            "{before} <= {ended_at} <= {after}: the clock of the database, one hour ahead of the caller's"
        );
    }

    /// A deadline pass ends at most its batch size of tasks, the earliest
    /// deadlines first; the next pass ends the rest.
    #[tokio::test]
    async fn a_deadline_pass_ends_the_earliest_deadlines_first_and_no_more_than_its_batch() {
        let fx = TaskSendFixture::new().await;
        // Sent latest deadline first, so the order of the sends is not the order of the deadlines.
        let mut by_deadline = Vec::new();
        for seconds in [50, 40, 30, 20, 10] {
            by_deadline.push((
                seconds,
                send_expiring(&fx, &format!("d{seconds}"), seconds).await,
            ));
        }
        by_deadline.sort();
        fx.advance_clock(Duration::from_secs(120)).await;
        let ended_ids = || async {
            let mut ids: Vec<Uuid> =
                sql::query_scalar("SELECT task_run_id FROM perennial.perennial_task_run_ends")
                    .fetch_all(&fx.pool)
                    .await
                    .unwrap();
            ids.sort();
            ids
        };
        let sorted = |ids: &[(u64, Uuid)]| {
            let mut ids: Vec<Uuid> = ids.iter().map(|(_, id)| *id).collect();
            ids.sort();
            ids
        };

        let first = run_deadline_pass(
            &fx.core,
            StatementLog::Off,
            perennial_core_model::core::config::bounded::PassBatchSize::from_constant(2),
        )
        .await
        .unwrap();
        assert_eq!(first.total_expired(), 2);
        assert_eq!(ended_ids().await, sorted(&by_deadline[..2]));

        let second = run_deadline_pass(
            &fx.core,
            StatementLog::Off,
            perennial_core_model::core::config::bounded::PassBatchSize::from_constant(64),
        )
        .await
        .unwrap();
        assert_eq!(second.total_expired(), 3);
        assert_eq!(ended_ids().await, sorted(&by_deadline));
    }

    /// A pass that ends its batch leaves what expires after it to the next
    /// pass: a task that arrived and expired after the first pass is ended by
    /// the second, with the one that the first left.
    #[tokio::test]
    async fn a_pass_at_its_batch_leaves_the_tasks_that_expire_after_it_to_the_next_pass() {
        let fx = TaskSendFixture::new().await;
        let mut sent = Vec::new();
        for tag in ["a", "b", "c"] {
            sent.push(send_expiring(&fx, tag, 10).await);
        }
        fx.advance_clock(Duration::from_secs(120)).await;
        let first = run_deadline_pass(
            &fx.core,
            StatementLog::Off,
            perennial_core_model::core::config::bounded::PassBatchSize::from_constant(2),
        )
        .await
        .unwrap();
        assert_eq!(first.total_expired(), 2);

        sent.push(send_expiring(&fx, "d", 10).await);
        fx.advance_clock(Duration::from_secs(120)).await;
        let second = run_deadline_pass(
            &fx.core,
            StatementLog::Off,
            perennial_core_model::core::config::bounded::PassBatchSize::from_constant(64),
        )
        .await
        .unwrap();
        assert_eq!(second.total_expired(), 2);

        let mut ended: Vec<Uuid> =
            sql::query_scalar("SELECT task_run_id FROM perennial.perennial_task_run_ends")
                .fetch_all(&fx.pool)
                .await
                .unwrap();
        ended.sort();
        sent.sort();
        assert_eq!(ended, sent);
    }

    async fn claim_one_each(fx: &TaskSendFixture, count: usize) {
        use crate::broker::claims::{
            claim_attempts, ClaimAttemptsRequest, ClaimRouteInput, SkippedTaskNameIds,
        };
        use crate::test_support::registries::registration_of;
        use perennial_core_model::core::task::execution::ExecutionMode;
        let queue_id = fx.ids.queues["default"];
        let route_id: i32 = sql::query_scalar(
            "SELECT route_id FROM perennial.perennial_claim_routes \
             WHERE kind = 1 AND queue_id = $1 AND execution_mode = 1",
        )
        .bind(queue_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        let pass = claim_attempts(
            &fx.core,
            StatementLog::Off,
            &ClaimAttemptsRequest {
                registration: registration_of(&fx.core, fx.ids.worker_id).await,
                routes: vec![ClaimRouteInput {
                    route_id,
                    queue_id,
                    queue_priority: 50,
                    execution_mode: ExecutionMode::Isolated,
                }],
                limit: perennial_core_model::core::config::bounded::ClaimLimit::try_from(count)
                    .expect("positive claim count"),
                lease: Duration::from_secs(30),
                skipped_task_name_ids: SkippedTaskNameIds::none(),
                runs_held_by_worker: Vec::new(),
            },
        )
        .await
        .unwrap();
        assert_eq!(pass.claimed.len(), count);
    }

    /// A lease expiry pass returns at most its batch size of claimed
    /// attempts to waiting; the next pass returns the rest. A pass is two
    /// statements: one for the claims of attempts, one for those of wake-ups.
    #[tokio::test]
    async fn a_lease_expiry_pass_returns_no_more_than_its_batch_in_two_statements() {
        let fx = TaskSendFixture::new().await;
        for tag in ["a", "b", "c"] {
            send_expiring(&fx, tag, 3_600).await;
        }
        claim_one_each(&fx, 3).await;
        fx.advance_clock(Duration::from_secs(31)).await;
        let capture = crate::test_support::LogCapture::new();
        let _installed = capture.set_default();
        let statements_sent = || {
            capture
                .events()
                .iter()
                .filter(|event| event.target == "perennial.sql")
                .count()
        };

        let first = run_lease_expiry_pass(
            &fx.core,
            StatementLog::Info,
            perennial_core_model::core::config::bounded::PassBatchSize::from_constant(2),
        )
        .await
        .unwrap();
        let statements_of_one_pass = statements_sent();
        let rest = run_lease_expiry_pass(
            &fx.core,
            StatementLog::Off,
            perennial_core_model::core::config::bounded::PassBatchSize::from_constant(64),
        )
        .await
        .unwrap();

        assert_eq!((first, rest), (2, 1));
        assert_eq!(statements_of_one_pass, 2, "a pass is two statements");
    }

    /// Makes the function `part` of the lease expiry pass raise on each call.
    async fn break_expiry_part(fx: &TaskSendFixture, part: &str) {
        sql::raw_sql(&format!(
            "CREATE OR REPLACE FUNCTION perennial.{part}(p_batch integer) RETURNS integer \
             LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'the part is broken'; END $$"
        ))
        .execute(&fx.pool)
        .await
        .unwrap();
    }

    /// One claimed attempt whose lease passed, and a pass over it in which the
    /// function `broken_part` raises. Gives the statements that the pass sent and
    /// the state of the attempt after it.
    async fn after_a_pass_with_a_broken_part(broken_part: &str) -> (Vec<String>, i16) {
        let fx = TaskSendFixture::new().await;
        send_expiring(&fx, "a", 3_600).await;
        claim_one_each(&fx, 1).await;
        fx.advance_clock(Duration::from_secs(31)).await;
        break_expiry_part(&fx, broken_part).await;
        let capture = crate::test_support::LogCapture::new();
        let _installed = capture.set_default();

        let failed = run_lease_expiry_pass(
            &fx.core,
            StatementLog::Info,
            perennial_core_model::core::config::bounded::PassBatchSize::from_constant(64),
        )
        .await;

        assert!(failed.is_err(), "the broken part fails the pass");
        let sent = capture
            .events()
            .iter()
            .filter(|event| event.target == "perennial.sql")
            .filter_map(|event| event.field("statement").map(str::to_owned))
            .collect();
        let state = sql::query_scalar("SELECT state FROM perennial.perennial_attempt_queue")
            .fetch_one(&fx.pool)
            .await
            .unwrap();
        (sent, state)
    }

    #[tokio::test]
    async fn a_lease_expiry_pass_that_fails_on_the_attempts_does_not_send_the_wake_ups() {
        let (sent, state) = after_a_pass_with_a_broken_part("perennial_lease_expiry_pass").await;

        assert_eq!(sent, [EXPIRE_ATTEMPT_CLAIMS.name()]);
        assert_eq!(state, 2, "the attempt is claimed as before");
    }

    #[tokio::test]
    async fn a_lease_expiry_pass_that_fails_on_the_wake_ups_keeps_the_attempts_that_went_back() {
        let (sent, state) =
            after_a_pass_with_a_broken_part("perennial_wake_up_claim_expiry_pass").await;

        assert_eq!(
            sent,
            [EXPIRE_ATTEMPT_CLAIMS.name(), EXPIRE_WAKE_UP_CLAIMS.name()]
        );
        assert_eq!(state, 1, "the attempt waits again");
    }

    /// Expiring 20 tasks in one deadline pass sends one batch end statement
    /// instead of 20 single-item end statements.
    #[tokio::test]
    async fn deadline_pass_ends_a_batch_of_expired_tasks_in_one_statement() {
        let fx = TaskSendFixture::new().await;
        for i in 0..20 {
            send_expiring(&fx, &format!("batch-exp-{i}"), 10).await;
        }
        fx.advance_clock(Duration::from_secs(20)).await;

        let capture = crate::test_support::LogCapture::new();
        let _installed = capture.set_default();
        let report = run_deadline_pass(
            &fx.core,
            StatementLog::Info,
            PassBatchSize::from_constant(64),
        )
        .await
        .expect("deadline pass succeeds");

        assert_eq!(report.expired_before_attempt, 20);
        assert_eq!(report.skipped, 0);
        let end_statements = capture
            .events()
            .iter()
            .filter(|event| event.target == "perennial.sql")
            .filter(|event| {
                event.field("statement") == Some("terminalization_call_end_task_run_batch")
            })
            .count();
        assert_eq!(
            end_statements, 1,
            "all 20 expired tasks must end in one batch statement"
        );
    }

    /// The partition of the end rows that holds the run `run` of `class`.
    async fn ends_partition_of(fx: &TaskSendFixture, class: i16, run: Uuid) -> String {
        sql::query_scalar(
            "SELECT perennial.perennial_task_fact_leaf_name('perennial_task_run_ends', $1, $2)",
        )
        .bind(class)
        .bind(run)
        .fetch_one(&fx.pool)
        .await
        .expect("the name of the partition")
    }

    /// Gives the table `from` the name `to`: no statement finds it by its own name.
    async fn rename(fx: &TaskSendFixture, from: &str, to: &str) {
        let rename = format!("ALTER TABLE perennial.{from} RENAME TO {to}");
        sql::query(&rename)
            .execute(&fx.pool)
            .await
            .expect("rename the partition");
    }

    /// The task runs that ended, in ascending id order.
    async fn ended_runs(fx: &TaskSendFixture) -> Vec<Uuid> {
        sql::query_scalar(
            "SELECT task_run_id FROM perennial.perennial_task_run_ends ORDER BY task_run_id",
        )
        .fetch_all(&fx.pool)
        .await
        .expect("read the ends")
    }

    /// Two runs of a missing partition have the earliest deadlines, and the batch holds one
    /// run: the pass still ends the run behind them, in one warning it names the partition,
    /// and the two runs end at the next pass after the partition is there.
    #[tokio::test]
    async fn runs_with_a_missing_ends_partition_do_not_hold_back_the_deadline_of_the_others() {
        let fx = TaskSendFixture::new().await;
        let waiting = [
            send_expiring(&fx, "missing-1", 10).await,
            send_expiring(&fx, "missing-2", 11).await,
        ];
        let healthy = send_expiring_in_class(&fx, fx.period_30d_class, "healthy", 12).await;
        let partition = ends_partition_of(&fx, fx.period_14d_class, waiting[0]).await;
        rename(&fx, &partition, "partition_set_aside").await;
        fx.advance_clock(Duration::from_secs(60)).await;
        let capture = crate::test_support::LogCapture::new();
        let guard = capture.set_default();

        let batch_of_one = PassBatchSize::from_constant(1);
        let report = run_deadline_pass(&fx.core, StatementLog::Off, batch_of_one)
            .await
            .expect("a missing partition is no failure of the pass");

        drop(guard);
        let expected = DeadlinePassReport {
            expired_before_attempt: 1,
            not_ended_partition_missing: 2,
            ..DeadlinePassReport::default()
        };
        assert_eq!(report, expected);
        assert_eq!(ended_runs(&fx).await, vec![healthy]);
        let lines = capture.lines_starting(
            tracing::Level::WARN,
            &format!("the partition perennial.{partition} is missing, and 2 run(s)"),
        );
        assert_eq!(lines.len(), 1, "{:?}", capture.events());
        let first = waiting[0].to_string();
        assert_eq!(lines[0].field("first_run"), Some(first.as_str()));

        rename(&fx, "partition_set_aside", &partition).await;
        let whole_batch = PassBatchSize::from_constant(64);
        let after = run_deadline_pass(&fx.core, StatementLog::Off, whole_batch)
            .await
            .expect("the pass after the partition is there");
        assert_eq!(after.total_expired(), 2);
        let mut all = vec![waiting[0], waiting[1], healthy];
        all.sort_unstable();
        assert_eq!(ended_runs(&fx).await, all);
    }

    /// A healthy run and a run of a missing partition in one batch: the batch commits the
    /// end of the healthy one.
    #[tokio::test]
    async fn a_batch_with_a_missing_ends_partition_ends_its_other_runs() {
        let fx = TaskSendFixture::new().await;
        let waiting = send_expiring(&fx, "missing", 10).await;
        let healthy = send_expiring_in_class(&fx, fx.period_30d_class, "healthy", 11).await;
        let partition = ends_partition_of(&fx, fx.period_14d_class, waiting).await;
        rename(&fx, &partition, "partition_set_aside").await;
        fx.advance_clock(Duration::from_secs(60)).await;

        let whole_batch = PassBatchSize::from_constant(64);
        let report = run_deadline_pass(&fx.core, StatementLog::Off, whole_batch)
            .await
            .expect("a missing partition is no failure of the pass");

        assert_eq!(
            (report.total_expired(), report.not_ended_partition_missing),
            (1, 1)
        );
        assert_eq!(ended_runs(&fx).await, vec![healthy]);
    }
}
