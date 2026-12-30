//! The pass for a workflow run whose timer passed while its due wake-up waited
//! on a paused queue.
//!
//! The workflow run deadline and the end window are timers of the run. A due
//! wake-up that waits on a paused queue cannot begin, so the begin of a wake-up
//! cannot act on the timer. This pass enters the ending of such a run with the
//! cause of the paused queue: cause 17 for the deadline, cause 2 for the end
//! window. The wake-up entry stays in the queue; the run drains its ending in
//! the wake-up that begins after the queue resumes.
//!
//! "Waited on a paused queue" is the fact that the deadline pass of task runs
//! reads: a row of `perennial_queue_pauses` for the queue of the entry's route,
//! read in the statement that selects the entry, with no lock on the pause row.
//! A pause that commits after that statement's snapshot gives the cause of an
//! unpaused queue, when the begin of the wake-up enters the ending.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::claims::{is_undefined_table, load_retention_classes_in, retention_leaf_name};
use crate::broker::core_rows::{
    checkout_reserved, column, first_row, query_in, query_unnamed_in, read_on, roll_back,
    StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::failed_rows::FailedRows;
use crate::broker::pass_scan::{reads_on, MissingPartitions, PartitionOutlook, ScanStart};
use crate::workflow_engine::run_ending::EnterEndingAnswer;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CorePool, IsolationLevel, ParameterType, PooledConnection, Transaction, TypedStatement,
    WorkDeadline,
};
use perennial_core_model::catalog::{EndingTaskPolicy, WorkflowRunState, WorkflowStateChangeCause};
use perennial_core_model::core::defaults::LOCK_NS_WORKFLOW_RUN;

/// The name of the statement that locks the run row of its leaf.
const LOCK_RUN_LEAF_STATEMENT: &str = "paused_queue_timers_lock_run_leaf";

/// The due waiting wake-ups on paused queues whose run has a timer that passed.
///
/// The statement has one way to read: the paused queues, their routes, the due
/// entries of each route, and the run of each entry. `OFFSET 0` keeps the planner
/// on that way; a plan that starts from the runs would read every run that is
/// kept, also the ended ones. A wake-up in state 1 is neither claimed nor parked
/// (CHECKs of the table); the statement says both, because that is the predicate
/// of the claim index.
static SCAN_PAUSED_QUEUE_TIMERS: TypedStatement = TypedStatement::new(
    "paused_queue_timers_scan",
    "SELECT e.workflow_run_id, e.retention_class_id, e.due_at \
     FROM perennial.perennial_queue_pauses qp \
     JOIN perennial.perennial_claim_routes cr ON cr.queue_id = qp.queue_id \
     CROSS JOIN LATERAL ( \
         SELECT q.workflow_run_id, q.retention_class_id, q.due_at \
         FROM perennial.perennial_wake_up_queue q \
         WHERE q.route_id = cr.route_id \
           AND q.claimed_at IS NULL \
           AND q.parked_at IS NULL \
           AND q.state = 1 \
           AND q.due_at <= perennial.perennial_now() \
           AND (q.due_at, q.workflow_run_id) > ( \
                 coalesce($2, '-infinity'::timestamptz), \
                 coalesce($3, '00000000-0000-0000-0000-000000000000'::uuid) \
           ) \
         OFFSET 0 \
     ) e \
     CROSS JOIN LATERAL ( \
         SELECT 1 \
         FROM perennial.perennial_workflow_runs r \
         WHERE r.id = e.workflow_run_id \
           AND r.retention_class_id = e.retention_class_id \
           AND r.state IN (1, 2, 3, 6) \
           AND least(r.deadline, r.end_window_ends_at) <= perennial.perennial_now() \
         OFFSET 0 \
     ) passed \
     ORDER BY e.due_at, e.workflow_run_id \
     LIMIT $1",
    &[
        ParameterType::Int4,
        ParameterType::Timestamptz,
        ParameterType::Uuid,
    ],
);

static ACQUIRE_WORKFLOW_RUN_LOCK: TypedStatement = TypedStatement::new(
    "paused_queue_timers_acquire_run_lock",
    "SELECT pg_advisory_xact_lock($1, perennial.perennial_workflow_run_lock_key($2))",
    &[ParameterType::Int4, ParameterType::Uuid],
);

static LOCK_PAUSED_ENTRY: TypedStatement = TypedStatement::new(
    "paused_queue_timers_lock_entry",
    "SELECT e.workflow_run_id \
     FROM perennial.perennial_wake_up_queue e \
     WHERE e.workflow_run_id = $1 \
       AND e.state = 1 \
       AND e.due_at <= perennial.perennial_now() \
       AND EXISTS ( \
             SELECT 1 \
             FROM perennial.perennial_queue_pauses qp \
             JOIN perennial.perennial_claim_routes cr ON cr.queue_id = qp.queue_id \
             WHERE cr.route_id = e.route_id \
       ) \
     FOR UPDATE OF e",
    &[ParameterType::Uuid],
);

static ENTER_ENDING: TypedStatement = TypedStatement::new(
    "paused_queue_timers_enter_ending",
    "SELECT perennial.perennial_enter_workflow_ending($1, $2, $3, $4, $5) AS status",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
    ],
);

/// Counts of one [`run_paused_queue_timer_pass`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PausedQueueTimerReport {
    /// Runs that entered ending by the end window (cause 2).
    pub entered_ending_by_end_window: usize,
    /// Runs that entered ending by the workflow run deadline (cause 17).
    pub entered_ending_by_deadline: usize,
    /// Scanned candidates that no longer qualified when locked: the queue
    /// resumed, the run changed state, or the wake-up left its entry.
    pub skipped: usize,
    /// Runs that did not enter ending, because the partition of their run row is
    /// missing. They wait, and a pass enters them after the partition is there.
    pub not_entered_partition_missing: usize,
}

/// The timer of a run that passed, and so the cause of its ending.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PassedTimer {
    EndWindow,
    Deadline,
}

impl PassedTimer {
    /// The earlier timer decides; the end window wins a tie (the rule of the
    /// begin of a wake-up). `None` when the run has neither timer.
    pub(crate) fn earlier_of(
        deadline: Option<DateTime<Utc>>,
        end_window_ends_at: Option<DateTime<Utc>>,
    ) -> Option<Self> {
        match (deadline, end_window_ends_at) {
            (None, None) => None,
            (Some(_), None) => Some(Self::Deadline),
            (None, Some(_)) => Some(Self::EndWindow),
            (Some(deadline), Some(end_window)) if end_window <= deadline => Some(Self::EndWindow),
            (Some(_), Some(_)) => Some(Self::Deadline),
        }
    }

    const fn intended_end(self) -> WorkflowRunState {
        match self {
            Self::EndWindow => WorkflowRunState::Cancelled,
            Self::Deadline => WorkflowRunState::Expired,
        }
    }

    const fn cause(self) -> WorkflowStateChangeCause {
        match self {
            Self::EndWindow => WorkflowStateChangeCause::EndingByEndWindowWhileQueuePaused,
            Self::Deadline => WorkflowStateChangeCause::EndingByDeadlineWhileQueuePaused,
        }
    }
}

/// What the locked run row says about its timers.
struct LockedRunTimers {
    state: i16,
    deadline: Option<DateTime<Utc>>,
    end_window_ends_at: Option<DateTime<Utc>>,
    timer_passed: bool,
}

/// How one candidate ended.
enum CandidateOutcome {
    Entered(PassedTimer),
    Skipped,
    /// The partition of the run row is missing: nothing was written.
    PartitionMissing {
        leaf_name: String,
    },
}

/// Enters the ending of the runs whose timer passed while their due wake-up waited on
/// a paused queue, the earliest due wake-ups first.
///
/// The pass reads at most `batch_size` runs at a time. A run that cannot be settled
/// holds back no other run: after a full batch with such a run, the pass reads the
/// next batch behind it. The due wake-ups on paused queues bound the count of the batches.
///
/// Each run is settled in its own transaction, in the lock order of the
/// engine: the run row, the workflow run lock, the wake-up entry. The pass
/// takes no run limit key lock: entering ending releases no place. It
/// writes the state change event and its feed event through
/// `perennial_enter_workflow_ending`. It does not end the run and does not
/// touch the wake-up entry.
///
/// A failure leaves the runs of the earlier transactions entered and the run of
/// the failed transaction unchanged. A rerun of the pass finds the rest.
pub async fn run_paused_queue_timer_pass(
    pool: &CorePool,
    log: StatementLog,
    batch_size: i32,
) -> Result<PausedQueueTimerReport, BrokerError> {
    let Ok(batch_rows @ 1..) = usize::try_from(batch_size) else {
        return Ok(PausedQueueTimerReport::default());
    };
    let mut conn = checkout_reserved(
        pool,
        &SCAN_PAUSED_QUEUE_TIMERS,
        pool.worker_parent_work_deadline(),
    )
    .await?;
    let mut pass = TimerPass::default();
    let mut start = ScanStart::Oldest;
    let ended = loop {
        let deadline = pool.worker_parent_work_deadline();
        let scanned = match scan_passed_timers(&mut conn, log, start, batch_size, deadline).await {
            Ok(scanned) => scanned,
            Err(failure) => break Err(failure),
        };
        match pass.settle(pool, &mut conn, log, &scanned).await {
            Ok(staying) if reads_on(scanned.candidates.len(), batch_rows, staying) => {
                start = scanned.behind;
            }
            Ok(_) => break Ok(()),
            Err(failure) => break Err(failure),
        }
    };
    pass.missing.log(TIMER_PASS);
    ended?;
    pass.failed.finish(pass.report)
}

/// The name of the pass in the log.
const TIMER_PASS: &str = "timer pass of paused queues";

/// The rows of one scan of [`SCAN_PAUSED_QUEUE_TIMERS`].
struct ScannedTimers {
    /// The run and its retention class.
    candidates: Vec<(Uuid, i16)>,
    /// Behind the last row; the start of the scan when it gave no row.
    behind: ScanStart,
}

/// Reads at most `batch_size` runs whose timer passed, from `start` on.
async fn scan_passed_timers(
    conn: &mut PooledConnection,
    log: StatementLog,
    start: ScanStart,
    batch_size: i32,
    deadline: WorkDeadline,
) -> Result<ScannedTimers, BrokerError> {
    let (at, run) = start.bound();
    let scan = SCAN_PAUSED_QUEUE_TIMERS
        .bind()
        .value(&batch_size)
        .value(&at)
        .value(&run)
        .finish();
    let rows = read_on(conn, log, &scan, deadline).await?;
    let mut scanned = ScannedTimers {
        candidates: Vec::with_capacity(rows.len()),
        behind: start,
    };
    for row in &rows {
        let run: Uuid = column(row, &SCAN_PAUSED_QUEUE_TIMERS, "workflow_run_id")?;
        let class: i16 = column(row, &SCAN_PAUSED_QUEUE_TIMERS, "retention_class_id")?;
        let at: DateTime<Utc> = column(row, &SCAN_PAUSED_QUEUE_TIMERS, "due_at")?;
        scanned.candidates.push((run, class));
        scanned.behind = ScanStart::Behind { at, run };
    }
    Ok(scanned)
}

/// What the batches of one pass did.
#[derive(Debug, Default)]
struct TimerPass {
    report: PausedQueueTimerReport,
    failed: FailedRows,
    missing: MissingPartitions,
}

impl TimerPass {
    /// Settles each run of `scanned` in a transaction of its own. Gives how many of them
    /// stay as they are: their partition is missing, or their settle failed.
    ///
    /// Errors: a failure that ends the pass ([`FailedRows::record`]).
    async fn settle(
        &mut self,
        pool: &CorePool,
        conn: &mut PooledConnection,
        log: StatementLog,
        scanned: &ScannedTimers,
    ) -> Result<usize, BrokerError> {
        let mut staying = 0;
        for &(run, class) in &scanned.candidates {
            match settle_candidate(pool, conn, log, run, class).await {
                Ok(CandidateOutcome::Entered(PassedTimer::EndWindow)) => {
                    self.report.entered_ending_by_end_window += 1;
                }
                Ok(CandidateOutcome::Entered(PassedTimer::Deadline)) => {
                    self.report.entered_ending_by_deadline += 1;
                }
                Ok(CandidateOutcome::Skipped) => self.report.skipped += 1,
                Ok(CandidateOutcome::PartitionMissing { leaf_name }) => {
                    self.report.not_entered_partition_missing += 1;
                    self.missing
                        .count(leaf_name, run, PartitionOutlook::NotRead);
                    staying += 1;
                }
                Err(failure) => {
                    self.failed.record(TIMER_PASS, run, failure)?;
                    staying += 1;
                }
            }
        }
        Ok(staying)
    }
}

/// What the lock of the run row of one candidate found.
enum LockedRun {
    Locked(LockedRunTimers),
    /// The run or its class is gone.
    Gone,
    /// The partition of the row is missing. The transaction is aborted.
    PartitionMissing {
        leaf_name: String,
    },
}

/// Locks the run row of `run` `FOR UPDATE` in its leaf and reads its timers.
async fn lock_run_timers(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: Uuid,
    class: i16,
    deadline: WorkDeadline,
) -> Result<LockedRun, BrokerError> {
    let classes = load_retention_classes_in(tx, log, &[class], deadline).await?;
    let Some(&meta) = classes.get(&class) else {
        return Ok(LockedRun::Gone);
    };
    let leaf = retention_leaf_name("perennial_workflow_runs", run, class, meta)?;
    let leaf_sql = format!(
        "SELECT state, deadline, end_window_ends_at, \
                coalesce(least(deadline, end_window_ends_at) <= perennial.perennial_now(), false) \
                    AS timer_passed \
         FROM perennial.{leaf} \
         WHERE id = $1 AND retention_class_id = $2 \
         FOR UPDATE"
    );
    let rows = match query_unnamed_in(
        tx,
        log,
        LOCK_RUN_LEAF_STATEMENT,
        &leaf_sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&run, &class],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(failure) if is_undefined_table(&failure) => {
            return Ok(LockedRun::PartitionMissing { leaf_name: leaf });
        }
        Err(failure) => return Err(BrokerError::Statement(failure)),
    };
    match first_row(rows) {
        Some(row) => Ok(LockedRun::Locked(decode_locked_run(&row)?)),
        None => Ok(LockedRun::Gone),
    }
}

/// Settles one candidate in a transaction of its own, which every failure
/// rolls back.
async fn settle_candidate(
    pool: &CorePool,
    conn: &mut PooledConnection,
    log: StatementLog,
    run: Uuid,
    class: i16,
) -> Result<CandidateOutcome, BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    match enter_ending_of_candidate_in(&mut tx, log, run, class, deadline).await {
        Ok(CandidateOutcome::Entered(passed)) => {
            tx.commit(deadline).await?;
            Ok(CandidateOutcome::Entered(passed))
        }
        Ok(CandidateOutcome::Skipped) => {
            roll_back(tx, deadline).await?;
            Ok(CandidateOutcome::Skipped)
        }
        Ok(CandidateOutcome::PartitionMissing { leaf_name }) => {
            roll_back(tx, deadline).await?;
            Ok(CandidateOutcome::PartitionMissing { leaf_name })
        }
        Err(failure) => {
            // The failure is the answer; a refused rollback discards the connection.
            let _rolled_back = roll_back(tx, deadline).await;
            Err(failure)
        }
    }
}

/// Moves `run` into its ending when its timer passed while its due wake-up
/// waits on a paused queue. It does not commit; a skipped run wrote nothing.
async fn enter_ending_of_candidate_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: Uuid,
    class: i16,
    deadline: WorkDeadline,
) -> Result<CandidateOutcome, BrokerError> {
    let timers = match lock_run_timers(tx, log, run, class, deadline).await? {
        LockedRun::Locked(timers) => timers,
        LockedRun::Gone => return Ok(CandidateOutcome::Skipped),
        LockedRun::PartitionMissing { leaf_name } => {
            return Ok(CandidateOutcome::PartitionMissing { leaf_name });
        }
    };
    let ns = LOCK_NS_WORKFLOW_RUN;
    let lock = ACQUIRE_WORKFLOW_RUN_LOCK
        .bind()
        .value(&ns)
        .value(&run)
        .finish();
    let _ = query_in(tx, log, &lock, deadline).await?;
    let entry = LOCK_PAUSED_ENTRY.bind().value(&run).finish();
    let entry_rows = query_in(tx, log, &entry, deadline).await?;

    let passed = PassedTimer::earlier_of(timers.deadline, timers.end_window_ends_at);
    let enterable = matches!(timers.state, 1 | 2 | 3 | 6);
    let (Some(passed), true, false, true) = (
        passed,
        enterable,
        entry_rows.is_empty(),
        timers.timer_passed,
    ) else {
        return Ok(CandidateOutcome::Skipped);
    };

    let intended_end = passed.intended_end().to_db_code();
    let task_policy = EndingTaskPolicy::IncludeRunning.to_db_code();
    let cause = passed.cause().to_db_code();
    let enter = ENTER_ENDING
        .bind()
        .value(&run)
        .value(&class)
        .value(&intended_end)
        .value(&task_policy)
        .value(&cause)
        .finish();
    let status_rows = query_in(tx, log, &enter, deadline).await?;
    match EnterEndingAnswer::of_rows(status_rows, &ENTER_ENDING, run)? {
        EnterEndingAnswer::Entered => Ok(CandidateOutcome::Entered(passed)),
        EnterEndingAnswer::RunAbsent
        | EnterEndingAnswer::AlreadyEnded
        | EnterEndingAnswer::AlreadyEnding
        | EnterEndingAnswer::PolicyWidened => Ok(CandidateOutcome::Skipped),
    }
}

/// Reads one column of the locked run row of the leaf statement.
fn leaf_column<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row tokio_postgres::Row,
    column: &'static str,
) -> Result<T, RowDecodeError> {
    row.try_get(column).map_err(|cause| RowDecodeError::Column {
        statement: LOCK_RUN_LEAF_STATEMENT,
        column,
        cause,
    })
}

fn decode_locked_run(row: &tokio_postgres::Row) -> Result<LockedRunTimers, RowDecodeError> {
    Ok(LockedRunTimers {
        state: leaf_column(row, "state")?,
        deadline: leaf_column(row, "deadline")?,
        end_window_ends_at: leaf_column(row, "end_window_ends_at")?,
        timer_passed: leaf_column(row, "timer_passed")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::queue_plans::{
        fill_wake_up_queue, plan_in_a_core_session, reads_index,
    };
    use crate::test_support::task_send_fixture::TaskSendFixture;

    /// The scan reads the entries of the paused queues by the claim index and the run
    /// of each entry by its id: neither the whole wake-up queue nor every kept run,
    /// also when the plan is made while the tables of the runs are empty.
    #[tokio::test]
    async fn the_timer_scan_reads_the_paused_queues_by_the_claim_index() {
        let fx = TaskSendFixture::new().await;
        let client = crate::test_support::connect(fx.pool.url()).await;
        fill_wake_up_queue(&client).await;

        let plan = plan_in_a_core_session(&client, SCAN_PAUSED_QUEUE_TIMERS.sql()).await;

        assert!(
            reads_index(&plan, "perennial_wake_up_queue_claim"),
            "{plan:#?}"
        );
        assert!(
            !reads_index(&plan, "perennial_wake_up_queue_pkey"),
            "{plan:#?}"
        );
        assert!(
            plan.iter()
                .any(|line| line.contains("Index Cond: ((id = q.workflow_run_id)")),
            "{plan:#?}"
        );
    }
}
