//! Worker recovery and reaper orchestration: two-read monotonic worker death
//! declaration, crash-resumable unreaped worker reaping (including
//! [`TaskEndDeadWorkerReleaser`] for `state IN (3, 5)`), claim-lease expiry,
//! deadline expiry, run-limit arrival & grow passes, operational table sweeps,
//! partition maintenance integration, the pinned-leaf purge step, and bounded
//! failure logging.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::worker::executor::slots::AttemptLog;
use crate::worker::relay::{
    log_relay_failures, relay_held_commands, PassLimits, RelayError, RelayInputs, RelayPassReport,
    RelaySource,
};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CheckoutClass, CorePool, FromSql, ParameterType, Row, TypedStatement};
use perennial_core_model::catalog::SeatEndCode;
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::defaults::{
    END_BATCH_MAXIMUM, PURGE_MAX_BATCHES_PER_PASS, PURGE_PASS_INTERVAL_SECS, RELAY_BATCH,
};
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_model::core::logged_step::LoggedStep;
use perennial_core_model::core::task::retry::{
    evaluate_retry, RetryDecision, StoredOptionsCache, RECLAIM_FLOOR,
};
use perennial_core_model::core::value_codec::ValueCodec;
use perennial_core_store::broker::claims::{load_retention_classes_on, retention_leaf_name};
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{column, one_row, read_unnamed_on, StatementLog};
use perennial_core_store::broker::expiry_and_orphans::{
    run_deadline_pass, run_lease_expiry_pass, run_wake_up_deadline_pass, DeadlinePassReport,
    WakeUpDeadlinePassReport,
};
use perennial_core_store::broker::partition_maintenance::run_partition_maintenance_pass;
use perennial_core_store::broker::pools::OpenPools;
use perennial_core_store::broker::run_limits::{
    run_arrival_pass, run_grow_pass, run_workflow_arrival_pass, sweep_idle_limit_keys,
    ArrivalPassReport, GrowPassReport, DEFAULT_GROW_BATCH,
};
use perennial_core_store::broker::task_placements::{read_tasks_not_shared, TaskNotShared};
use perennial_core_store::broker::terminalization::{
    end_task_run_batch, EndBatchOptions, EndTaskRunItem, EndTaskRunItemOutcome, EndTaskRunRetry,
    LostWorkCause,
};
use perennial_core_store::broker::BrokerError;
use perennial_core_store::history::commands::{
    AnalyzeOptions, CloseOptions, CoverageOptions, DropOptions,
};
use perennial_core_store::history::errors::HistoryError;
use perennial_core_store::history::outcomes::{
    MaintenancePassReport, PartitionUnitFailure, SubStepOutcome,
};
use perennial_core_store::history::periods::sql_days;
use perennial_core_store::history::purge::{run_purge_pass, PurgeOptions, PurgePassReport};
use perennial_core_store::workflow_engine::change_waiters::{
    run_change_waiter_pass, ChangeWaiterPassReport,
};
use perennial_core_store::workflow_engine::graph_shape_sweep::{
    sweep_graph_shapes, GraphShapeSweepPosition,
};
use perennial_core_telemetry::log_targets::STALE_RUNNING_PASS;

pub mod failure_log;
pub mod owner_gone;
pub mod pass_memory;
pub(crate) mod purge_turns;
#[cfg(test)]
mod retention_ports;
pub mod step;

pub use failure_log::{log_failure_lines, FailureLogLine, FailureStreaks};
#[cfg(any(test, feature = "test-support"))]
pub use owner_gone::reap_unreaped_workers;
pub use owner_gone::{
    declare_stalled_workers_dead, reap_dead_workers, BegunWork, DeadWorkerBegunAttempt,
    DeadWorkerClock, DeadWorkerDeclared, DeadWorkerEntryReleaser, NextSettlement,
    ReapWorkersOptions, ReapWorkersReport, SettleRule,
};
pub(crate) use owner_gone::{read_begun_attempts_of_registration, read_begun_attempts_of_runs};
pub use pass_memory::{PurgeTurnMemory, ReaperPassMemory};
use step::StepPoolClosed;
pub use step::{PassEnd, RecoveryStep, RecoveryStepFailure, StepOutcome};

/// Default maximum rows deleted per operational table per sweep call.
pub const DEFAULT_OPERATIONAL_SWEEP_BATCH: i64 = 500;

/// The most batches of expired key rows that one pass deletes. Engine tuning:
/// the count of [`PURGE_MAX_BATCHES_PER_PASS`]. A larger count clears a backlog
/// in fewer passes and holds the later steps of the pass longer; no answer
/// depends on it, since every read takes an expired key row for no row.
pub const EXPIRED_KEY_BATCHES_PER_PASS: u32 = PURGE_MAX_BATCHES_PER_PASS;

/// Default batch size for claim-lease expiry, deadline expiry, and state-7
/// arrival passes inside [`run_reaper_pass`].
pub const DEFAULT_TASK_MAINTENANCE_BATCH: i32 = 256;

static SWEEP_WORKER_STATES: TypedStatement = TypedStatement::new(
    "sweep_worker_states",
    concat!(
        "WITH settings AS ( \
             SELECT worker_snapshot_days FROM perennial.perennial_cluster_settings LIMIT 1 \
         ), \
         victim AS ( \
             SELECT ws.worker_id, ws.snapshot_at \
             FROM perennial.perennial_worker_states ws, settings s \
             WHERE ws.snapshot_at < perennial.perennial_now() - ",
        sql_days!("s.worker_snapshot_days"),
        " ORDER BY ws.snapshot_at ASC \
             LIMIT $1 \
         ) \
         DELETE FROM perennial.perennial_worker_states ws \
         USING victim v \
         WHERE ws.worker_id = v.worker_id AND ws.snapshot_at = v.snapshot_at",
    ),
    &[ParameterType::Int8],
);

static SWEEP_CHILD_PROCESS_INCIDENTS: TypedStatement = TypedStatement::new(
    "sweep_child_process_incidents",
    concat!(
        "WITH settings AS ( \
             SELECT incident_record_days FROM perennial.perennial_cluster_settings LIMIT 1 \
         ), \
         victim AS ( \
             SELECT i.incident_id \
             FROM perennial.perennial_child_process_incidents i, settings s \
             WHERE i.at < perennial.perennial_now() - ",
        sql_days!("s.incident_record_days"),
        " ORDER BY i.at ASC \
             LIMIT $1 \
         ) \
         DELETE FROM perennial.perennial_child_process_incidents i \
         USING victim v \
         WHERE i.incident_id = v.incident_id",
    ),
    &[ParameterType::Int8],
);

static SWEEP_CALLER_COMMANDS: TypedStatement = TypedStatement::new(
    "sweep_caller_commands",
    concat!(
        "WITH settings AS ( \
             SELECT perennial.perennial_now() - ",
        sql_days!("request_record_days"),
        " AS cutoff \
             FROM perennial.perennial_cluster_settings \
             LIMIT 1 \
         ), \
         victim AS ( \
             SELECT c.command_id \
             FROM perennial.perennial_caller_commands c, settings s \
             WHERE c.applied_at IS NOT NULL AND c.applied_at < s.cutoff \
             ORDER BY c.applied_at ASC \
             LIMIT $1 \
         ), \
         deleted AS ( \
             DELETE FROM perennial.perennial_caller_commands c \
             USING victim v \
             WHERE c.command_id = v.command_id \
             RETURNING c.command_id \
         ), \
         marked AS ( \
             INSERT INTO perennial.perennial_sweep_marks (record_kind, deleted_below) \
             SELECT 1::smallint, s.cutoff \
             FROM settings s \
             ON CONFLICT (record_kind) DO UPDATE \
             SET deleted_below = greatest(perennial_sweep_marks.deleted_below, EXCLUDED.deleted_below) \
             RETURNING deleted_below \
         ) \
         SELECT (SELECT count(*)::bigint FROM deleted) AS deleted_count, \
                (SELECT deleted_below FROM marked) AS sweep_mark",
    ),
    &[ParameterType::Int8],
);

static SWEEP_OPERATOR_COMMANDS: TypedStatement = TypedStatement::new(
    "sweep_operator_commands",
    concat!(
        "WITH settings AS ( \
             SELECT perennial.perennial_now() - ",
        sql_days!("request_record_days"),
        " AS cutoff \
             FROM perennial.perennial_cluster_settings \
             LIMIT 1 \
         ), \
         victim AS ( \
             SELECT o.command_id \
             FROM perennial.perennial_operator_commands o, settings s \
             WHERE o.applied_at < s.cutoff \
             ORDER BY o.applied_at ASC \
             LIMIT $1 \
         ), \
         deleted AS ( \
             DELETE FROM perennial.perennial_operator_commands o \
             USING victim v \
             WHERE o.command_id = v.command_id \
             RETURNING o.command_id \
         ), \
         marked AS ( \
             INSERT INTO perennial.perennial_sweep_marks (record_kind, deleted_below) \
             SELECT 2::smallint, s.cutoff \
             FROM settings s \
             ON CONFLICT (record_kind) DO UPDATE \
             SET deleted_below = greatest(perennial_sweep_marks.deleted_below, EXCLUDED.deleted_below) \
             RETURNING deleted_below \
         ) \
         SELECT (SELECT count(*)::bigint FROM deleted) AS deleted_count, \
                (SELECT deleted_below FROM marked) AS sweep_mark",
    ),
    &[ParameterType::Int8],
);

static SWEEP_SCHEDULE_FIRE_REFUSALS: TypedStatement = TypedStatement::new(
    "sweep_schedule_fire_refusals",
    concat!(
        "WITH victim AS ( \
             SELECT r.schedule_name_id, r.fire_time \
             FROM perennial.perennial_schedule_fire_refusals r \
             WHERE r.refused_at < perennial.perennial_now() - ",
        sql_days!("30"),
        " ORDER BY r.refused_at ASC \
             LIMIT $1 \
         ) \
         DELETE FROM perennial.perennial_schedule_fire_refusals r \
         USING victim v \
         WHERE r.schedule_name_id = v.schedule_name_id AND r.fire_time = v.fire_time",
    ),
    &[ParameterType::Int8],
);

/// Deletes key rows whose run ended and whose keep window passed longer ago
/// than the window of the request records, oldest first: a repeat of a keyed
/// batch reads the row of a key that its first call met. A key kept forever
/// expires at infinity and the key of an open run has no expiry, so neither is
/// one. A row that a keyed call holds locked is skipped: the call moves the
/// key to its new run.
static SWEEP_EXPIRED_KEYS: TypedStatement = TypedStatement::new(
    "sweep_expired_idempotency_keys",
    concat!(
        "WITH settings AS ( \
             SELECT perennial.perennial_now() - ",
        sql_days!("request_record_days"),
        " AS cutoff \
             FROM perennial.perennial_cluster_settings \
             LIMIT 1 \
         ), \
         victim AS ( \
             SELECT k.key_digest \
             FROM perennial.perennial_idempotency_keys k \
             WHERE k.expires_at IS NOT NULL AND k.expires_at < (SELECT s.cutoff FROM settings s) \
             ORDER BY k.expires_at ASC \
             LIMIT $1 \
             FOR UPDATE SKIP LOCKED \
         ) \
         DELETE FROM perennial.perennial_idempotency_keys k \
         USING victim v \
         WHERE k.key_digest = v.key_digest",
    ),
    &[ParameterType::Int8],
);

static READ_LOST_TASK_RUNS_MARKER: TypedStatement =
    TypedStatement::new("recovery_read_lost_task_runs", "SELECT 1", &[]);

/// The name of the statement that reads the lost task runs of one leaf.
const READ_LOST_TASK_RUNS_LEAF: &str = "recovery_read_lost_task_runs_leaf";

/// The state code of a queue entry whose attempt began and has no stop
/// request. A begun entry of a dead worker is in this state or in state 5
/// (stop requested).
const BEGUN: i16 = 3;

// ---------------------------------------------------------------------------
// DeadWorkerEntryReleaser implementation for state IN (3, 5)
// ---------------------------------------------------------------------------

/// Concrete [`DeadWorkerEntryReleaser`] that settles begun (`state = 3`) and
/// stop-requested (`state = 5`) attempts belonging to a dead worker through
/// the unified 64-item [`end_task_run_batch`] (`perennial_end_task_run`).
///
/// - `state = 5` entries end with `retry = false`; `perennial_end_task_run`
///   applies the state-5 cancel override using `stop_cause` and returns held
///   permits and run-limit places.
/// - `state = 3` entries inspect the task run's `max_attempts` and stored
///   options to admit a retry for `ATTEMPT_LOST_WITH_WORKER` when configured
///   and within budget, or else finalize as failed with `ended_by = Recovery`
///   (`2`) and `ended_how = WorkerLost` (`10`).
#[derive(Clone)]
pub struct TaskEndDeadWorkerReleaser {
    notice_pump: Arc<OpenPools>,
}

impl TaskEndDeadWorkerReleaser {
    /// Creates a [`TaskEndDeadWorkerReleaser`] with the pool handle of the
    /// [`NoticePump`] that it pokes after committed end batches.
    pub fn new(notice_pump: Arc<OpenPools>) -> Self {
        Self { notice_pump }
    }
}

/// What the end of a dead worker's attempt needs of its task run: the retry
/// facts, and the step and the trace that its log record names.
struct LostTaskRun {
    max_attempts: i16,
    options_id: i32,
    options_encoded: Vec<u8>,
    step_seq: Option<i32>,
    trace_id: Option<Uuid>,
}

/// The task runs of `entries`, by id. A task run whose leaf or row is gone is
/// left out.
async fn read_lost_task_runs(
    pool: &CorePool,
    log: StatementLog,
    entries: &[DeadWorkerBegunAttempt],
) -> Result<HashMap<Uuid, LostTaskRun>, BrokerError> {
    let class_ids: Vec<i16> = entries
        .iter()
        .map(|e| e.retention_class_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    let deadline = pool.worker_parent_work_deadline();
    let mut conn = pool
        .checkout_before(CheckoutClass::Reserved, deadline)
        .await
        .map_err(|cause| {
            BrokerError::Statement(perennial_core_db::db::StatementFailure::NotSent {
                statement: READ_LOST_TASK_RUNS_MARKER.name(),
                cause: perennial_core_db::db::NotSentCause::Checkout(cause),
            })
        })?;
    let class_meta = load_retention_classes_on(&mut conn, log, &class_ids, deadline).await?;

    let mut by_leaf: BTreeMap<(i16, String), Vec<Uuid>> = BTreeMap::new();
    for entry in entries {
        if let Some(&meta) = class_meta.get(&entry.retention_class_id) {
            let leaf = retention_leaf_name(
                "perennial_task_runs",
                entry.task_run_id,
                entry.retention_class_id,
                meta,
            )?;
            by_leaf
                .entry((entry.retention_class_id, leaf))
                .or_default()
                .push(entry.task_run_id);
        }
    }

    let mut result = HashMap::with_capacity(entries.len());
    for ((retention_class_id, leaf_name), ids) in by_leaf {
        let sql = format!(
            "SELECT t.id, t.max_attempts, t.options_id, o.options AS options_encoded, t.step_seq, t.trace_id \
             FROM perennial.{leaf_name} t \
             JOIN perennial.perennial_task_options o ON o.options_id = t.options_id \
             WHERE t.id = ANY($1::uuid[]) \
               AND t.retention_class_id = $2"
        );
        let rows = match read_unnamed_on(
            &mut conn,
            log,
            READ_LOST_TASK_RUNS_LEAF,
            &sql,
            &[ParameterType::UuidArray, ParameterType::Int2],
            &[&ids, &retention_class_id],
            deadline,
        )
        .await
        {
            Ok(rows) => rows,
            Err(failure) if perennial_core_store::broker::claims::is_undefined_table(&failure) => {
                continue
            }
            Err(failure) => return Err(BrokerError::from(failure)),
        };

        for row in &rows {
            result.insert(
                lost_column(row, "id")?,
                LostTaskRun {
                    max_attempts: lost_column(row, "max_attempts")?,
                    options_id: lost_column(row, "options_id")?,
                    options_encoded: lost_column(row, "options_encoded")?,
                    step_seq: lost_column(row, "step_seq")?,
                    trace_id: lost_column(row, "trace_id")?,
                },
            );
        }
    }

    Ok(result)
}

/// The column `name` of a row of [`READ_LOST_TASK_RUNS_LEAF`].
fn lost_column<'row, T: FromSql<'row>>(
    row: &'row Row,
    name: &'static str,
) -> Result<T, RowDecodeError> {
    row.try_get(name).map_err(|cause| RowDecodeError::Column {
        statement: READ_LOST_TASK_RUNS_LEAF,
        column: name,
        cause,
    })
}

/// Evaluates whether a lost `state = 3` attempt should retry with the code of
/// `cause` based on stored `retry_policy` task options.
fn compute_recovery_retry(
    attempt: i16,
    lost: Option<&LostTaskRun>,
    options_cache: &StoredOptionsCache,
    cause: LostWorkCause,
) -> Option<EndTaskRunRetry> {
    let meta = lost?;
    if meta.max_attempts <= 1 || attempt >= meta.max_attempts {
        return None;
    }
    let code = cause.code().as_str();
    let stored = options_cache.get_or_read(meta.options_id, &meta.options_encoded);
    match evaluate_retry(
        stored.retry(),
        attempt,
        meta.max_attempts,
        cause.seat_end(),
        code,
        None,
        Utc::now(),
        None,
    ) {
        RetryDecision::Retry { delay, .. } => Some(EndTaskRunRetry {
            delay: delay.max(RECLAIM_FLOOR),
            retry_route_id: None,
            next_suspect_count: None,
        }),
        RetryDecision::Terminal(_) => None,
    }
}

/// The ends of the begun attempts `entries` of the worker `worker_id`, lost for
/// `cause`, with the retry that the policy of each task run in `lost_runs` gives.
///
/// Errors: an entry whose columns make no fence.
fn lost_attempt_items(
    entries: &[DeadWorkerBegunAttempt],
    lost_runs: &HashMap<Uuid, LostTaskRun>,
    options_cache: &StoredOptionsCache,
    worker_id: i32,
    cause: LostWorkCause,
) -> Result<Vec<EndTaskRunItem>, BrokerError> {
    let mut items = Vec::with_capacity(entries.len());
    for entry in entries {
        let fence = AttemptFence::new(
            entry.task_run_id,
            entry.claim_generation,
            worker_id,
            entry.attempt,
        )
        .map_err(|cause| {
            let attempt = format!(
                "the attempt of task run {} on the worker {worker_id}",
                entry.task_run_id
            );
            ContractBreach::does_not_decode(attempt, cause)
        })?;

        // State 5 (StopRequested) never retries; perennial_end_task_run overrides
        // to Cancelled using stop_cause.
        let retry = if entry.state == BEGUN {
            compute_recovery_retry(
                entry.attempt,
                lost_runs.get(&entry.task_run_id),
                options_cache,
                cause,
            )
        } else {
            None
        };

        items.push(EndTaskRunItem::lost_attempt(
            fence,
            entry.retention_class_id,
            retry,
            cause,
        ));
    }
    Ok(items)
}

impl TaskEndDeadWorkerReleaser {
    /// Ends the begun attempts `entries` of the worker `worker_id` as lost for
    /// `cause`, by the retry policy of each task, in batches, and gives how
    /// many it ended. An entry that another actor ended meanwhile is passed by.
    ///
    /// Errors: [`BrokerError`] of a read or a batch; the batches before it stay.
    #[compiled_once]
    pub(crate) async fn end_lost_attempts(
        &self,
        pool: &CorePool,
        log: StatementLog,
        worker_id: i32,
        entries: &[DeadWorkerBegunAttempt],
        cause: LostWorkCause,
    ) -> Result<u64, BrokerError> {
        if entries.is_empty() {
            return Ok(0);
        }

        let lost_runs = read_lost_task_runs(pool, log, entries).await?;
        let mut total_handled: u64 = 0;
        let options_cache = StoredOptionsCache::default();

        for chunk in entries.chunks(END_BATCH_MAXIMUM) {
            let items = lost_attempt_items(chunk, &lost_runs, &options_cache, worker_id, cause)?;
            let batch_outcome = end_task_run_batch(
                pool,
                log,
                None,
                &items,
                EndBatchOptions::default(),
                Some(&self.notice_pump),
            )
            .await?;

            for (entry, (task_run_id, outcome)) in chunk.iter().zip(&batch_outcome.results) {
                debug_assert_eq!(entry.task_run_id, *task_run_id);
                match outcome {
                    EndTaskRunItemOutcome::Applied { next_attempt, .. }
                    | EndTaskRunItemOutcome::AlreadyApplied { next_attempt, .. } => {
                        total_handled += 1;
                        if next_attempt.is_none() {
                            log_lost_attempt_ended(entry, lost_runs.get(task_run_id));
                        }
                    }
                    EndTaskRunItemOutcome::LostClaim { .. }
                    | EndTaskRunItemOutcome::SourceStateConflict { .. }
                    | EndTaskRunItemOutcome::TaskAbsent
                    | EndTaskRunItemOutcome::LeafNotMade { .. }
                    | EndTaskRunItemOutcome::LeafGone { .. } => {}
                }
            }
        }

        Ok(total_handled)
    }
}

impl DeadWorkerEntryReleaser for TaskEndDeadWorkerReleaser {
    fn release_begun_attempts<'a>(
        &'a self,
        pool: &'a CorePool,
        log: StatementLog,
        worker_id: i32,
        entries: &'a [DeadWorkerBegunAttempt],
    ) -> Pin<Box<dyn Future<Output = Result<u64, BrokerError>> + Send + 'a>> {
        let cause = LostWorkCause::WorkerDied;
        Box::pin(self.end_lost_attempts(pool, log, worker_id, entries, cause))
    }
}

/// Counts and sweep marks of the operational sweeps of one pass:
/// [`sweep_operational_tables`], then the sweep of the graph shapes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OperationalSweepReport {
    pub worker_states_deleted: u64,
    pub child_incidents_deleted: u64,
    pub caller_commands_deleted: u64,
    pub caller_commands_sweep_mark: Option<DateTime<Utc>>,
    pub operator_commands_deleted: u64,
    pub operator_commands_sweep_mark: Option<DateTime<Utc>>,
    pub schedule_fire_refusals_deleted: u64,
    pub expired_keys_deleted: u64,
    /// The graph shapes that no workflow run named.
    pub graph_shapes_deleted: u64,
}

/// Deletes the key rows that [`SWEEP_EXPIRED_KEYS`] names in batches of `batch_size`
/// rows, each its own transaction, until a batch is short or
/// [`EXPIRED_KEY_BATCHES_PER_PASS`] batches ran; the next pass goes on with
/// the rest. Returns the count of deleted rows.
///
/// Errors: a failed statement; the batches before it stay deleted.
pub async fn sweep_expired_keys(
    pool: &CorePool,
    log: StatementLog,
    batch_size: i64,
) -> Result<u64, BrokerError> {
    let limit = batch_size.max(1);
    let statement = &SWEEP_EXPIRED_KEYS;
    let mut deleted = 0_u64;
    for _batch in 0..EXPIRED_KEY_BATCHES_PER_PASS {
        log.log(statement);
        let batch = pool
            .execute(
                CheckoutClass::Reserved,
                &statement.bind().value(&limit).finish(),
                pool.worker_parent_work_deadline(),
            )
            .await?;
        deleted = deleted.saturating_add(batch);
        if batch < limit.unsigned_abs() {
            break;
        }
    }
    Ok(deleted)
}

/// Prunes bounded batches from all six unpartitioned operational tables.
pub async fn sweep_operational_tables(
    pool: &CorePool,
    log: StatementLog,
    batch_size: i64,
) -> Result<OperationalSweepReport, BrokerError> {
    let limit = batch_size.max(1);

    let ws_stmt = &SWEEP_WORKER_STATES;
    let ws_bound = ws_stmt.bind().value(&limit).finish();
    log.log(ws_stmt);
    let worker_states_deleted = pool
        .execute(
            CheckoutClass::Reserved,
            &ws_bound,
            pool.worker_parent_work_deadline(),
        )
        .await?;

    let inc_stmt = &SWEEP_CHILD_PROCESS_INCIDENTS;
    let inc_bound = inc_stmt.bind().value(&limit).finish();
    log.log(inc_stmt);
    let child_incidents_deleted = pool
        .execute(
            CheckoutClass::Reserved,
            &inc_bound,
            pool.worker_parent_work_deadline(),
        )
        .await?;

    let cc_stmt = &SWEEP_CALLER_COMMANDS;
    let cc_bound = cc_stmt.bind().value(&limit).finish();
    log.log(cc_stmt);
    let cc_rows = pool
        .query(
            CheckoutClass::Reserved,
            &cc_bound,
            pool.worker_parent_work_deadline(),
        )
        .await?;
    let (caller_commands_deleted, caller_commands_sweep_mark) = sweep_answer_of(cc_stmt, cc_rows)?;

    let oc_stmt = &SWEEP_OPERATOR_COMMANDS;
    let oc_bound = oc_stmt.bind().value(&limit).finish();
    log.log(oc_stmt);
    let oc_rows = pool
        .query(
            CheckoutClass::Reserved,
            &oc_bound,
            pool.worker_parent_work_deadline(),
        )
        .await?;
    let (operator_commands_deleted, operator_commands_sweep_mark) =
        sweep_answer_of(oc_stmt, oc_rows)?;

    let sfr_stmt = &SWEEP_SCHEDULE_FIRE_REFUSALS;
    let sfr_bound = sfr_stmt.bind().value(&limit).finish();
    log.log(sfr_stmt);
    let schedule_fire_refusals_deleted = pool
        .execute(
            CheckoutClass::Reserved,
            &sfr_bound,
            pool.worker_parent_work_deadline(),
        )
        .await?;

    let expired_keys_deleted = sweep_expired_keys(pool, log, limit).await?;

    Ok(OperationalSweepReport {
        worker_states_deleted,
        child_incidents_deleted,
        caller_commands_deleted,
        caller_commands_sweep_mark,
        operator_commands_deleted,
        operator_commands_sweep_mark,
        schedule_fire_refusals_deleted,
        expired_keys_deleted,
        graph_shapes_deleted: 0,
    })
}

/// The operational sweeps of one pass: [`sweep_operational_tables`], then the
/// unused ones of the next `batch_size` graph shapes from `position` on.
async fn run_operational_sweeps(
    pool: &CorePool,
    log: StatementLog,
    position: &mut GraphShapeSweepPosition,
    batch_size: i64,
) -> Result<OperationalSweepReport, BrokerError> {
    let mut report = sweep_operational_tables(pool, log, batch_size).await?;
    let shapes = usize::try_from(batch_size.max(1)).unwrap_or(usize::MAX);
    report.graph_shapes_deleted = sweep_graph_shapes(pool, log, position, shapes).await?;
    Ok(report)
}

/// The deleted count and the sweep mark that the command sweep `statement`
/// answered in `rows`. The statement selects two subqueries with no `FROM`,
/// so it answers one row always, and `count(*)` is never negative. Pure.
///
/// Errors: [`RowDecodeError`] naming `statement` when the answer has no row,
/// a column does not decode, or the count is negative.
fn sweep_answer_of(
    statement: &TypedStatement,
    rows: Vec<perennial_core_db::db::Row>,
) -> Result<(u64, Option<DateTime<Utc>>), RowDecodeError> {
    let row = one_row(rows, statement)?;
    let count: i64 = column(&row, statement, "deleted_count")?;
    let mark: Option<DateTime<Utc>> = column(&row, statement, "sweep_mark")?;
    let deleted = u64::try_from(count).map_err(|_| RowDecodeError::Shape {
        statement: statement.name(),
        reason: format!("the deleted count {count} is negative"),
    })?;
    Ok((deleted, mark))
}

/// Options controlling one unified [`run_reaper_pass`] execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReaperPassOptions {
    pub reap: ReapWorkersOptions,
    pub operational_sweep_batch: i64,
    pub run_lease_expiry: bool,
    pub lease_expiry_batch: perennial_core_model::core::config::bounded::PassBatchSize,
    pub run_deadline_expiry: bool,
    pub deadline_expiry_batch: perennial_core_model::core::config::bounded::PassBatchSize,
    pub run_wake_up_deadline_pass: bool,
    pub wake_up_deadline_batch: i32,
    pub run_arrival_pass: bool,
    pub arrival_batch: i32,
    pub run_workflow_arrival_pass: bool,
    pub workflow_arrival_batch: i32,
    pub run_grow_pass: bool,
    pub grow_batch: usize,
    /// The sweep of the run limit keys whose `idle_from` passed, oldest
    /// first, at most `idle_key_sweep_batch` keys a turn.
    pub run_idle_key_sweep: bool,
    pub idle_key_sweep_batch: i32,
    pub run_partition_maintenance: bool,
    /// The bounded relay of the held commands of the Perennial database. Off in
    /// the recovery turns of a served worker, whose held commands have their
    /// own relay loop ([`Self::of_a_served_worker`]). The outbox of each
    /// separate app database has its own relay, woken as its relay wake says
    /// (`WorkerCoordinator::run_app_outbox_relays`).
    pub run_relay: bool,
    /// The most held commands that the relay step tries in one pass.
    pub relay_batch: usize,
    pub run_change_waiter_pass: bool,
    /// The pinned-leaf purge step, the last step of the pass. Off in the
    /// recovery turns of a served worker, whose purge has its own loop
    /// ([`Self::of_a_served_worker`]).
    pub run_purge: bool,
    /// The purge step runs at most once in this time on the monotonic clock
    /// of the worker, and a purge loop waits for this time after a turn (the
    /// interval of [`PURGE_PASS_INTERVAL_SECS`]).
    pub purge_every: Duration,
    pub purge: PurgeOptions,
    pub coverage: CoverageOptions,
    pub close: CloseOptions,
    pub drop: DropOptions,
    pub analyze: AnalyzeOptions,
}

impl Default for ReaperPassOptions {
    fn default() -> Self {
        Self {
            reap: ReapWorkersOptions::default(),
            operational_sweep_batch: DEFAULT_OPERATIONAL_SWEEP_BATCH,
            run_lease_expiry: true,
            lease_expiry_batch:
                perennial_core_model::core::config::bounded::PassBatchSize::from_constant(
                    DEFAULT_TASK_MAINTENANCE_BATCH as u32,
                ),
            run_deadline_expiry: true,
            deadline_expiry_batch:
                perennial_core_model::core::config::bounded::PassBatchSize::from_constant(
                    DEFAULT_TASK_MAINTENANCE_BATCH as u32,
                ),
            run_wake_up_deadline_pass: true,
            wake_up_deadline_batch: DEFAULT_TASK_MAINTENANCE_BATCH,
            run_arrival_pass: true,
            arrival_batch: DEFAULT_TASK_MAINTENANCE_BATCH,
            run_workflow_arrival_pass: true,
            workflow_arrival_batch: DEFAULT_TASK_MAINTENANCE_BATCH,
            run_grow_pass: true,
            grow_batch: DEFAULT_GROW_BATCH,
            run_idle_key_sweep: true,
            idle_key_sweep_batch: DEFAULT_TASK_MAINTENANCE_BATCH,
            run_partition_maintenance: true,
            run_relay: true,
            relay_batch: RELAY_BATCH,
            run_change_waiter_pass: true,
            run_purge: true,
            purge_every: Duration::from_secs(PURGE_PASS_INTERVAL_SECS),
            purge: PurgeOptions::default(),
            coverage: CoverageOptions::default(),
            close: CloseOptions::default(),
            drop: DropOptions::default(),
            analyze: AnalyzeOptions::default(),
        }
    }
}

impl ReaperPassOptions {
    /// The options of the recovery turns of a served worker: every step but the
    /// purge and the relay. The purge of a large backlog, the build of an index,
    /// and the held commands whose value codec does not answer run for longer
    /// than the other steps may wait (the recovery of a dead worker is one of
    /// them). So the purge has its own loop ([`purge_turns::purge_turns`]), and
    /// the relay loop of the worker alone relays the held commands.
    pub fn of_a_served_worker() -> Self {
        Self {
            run_purge: false,
            run_relay: false,
            ..Self::default()
        }
    }
}

/// Combined outcome of [`run_reaper_pass`]. Every step holds its own
/// [`StepOutcome`] (`Off`, `NotDue`, `NotReached`, `Failed(TypedError)`, or
/// `Done(Facts)`), so an empty field never stands for four distinct states.
#[derive(Debug, Default)]
pub struct ReaperPassReport {
    pub declared_dead: StepOutcome<Vec<DeadWorkerDeclared>, BrokerError>,
    pub reaped: StepOutcome<ReapWorkersReport, BrokerError>,
    pub lease_expired_returned: StepOutcome<usize, BrokerError>,
    pub deadline_pass: StepOutcome<DeadlinePassReport, BrokerError>,
    pub wake_up_deadline_pass: StepOutcome<WakeUpDeadlinePassReport, BrokerError>,
    pub arrival_pass: StepOutcome<ArrivalPassReport, BrokerError>,
    pub workflow_arrival_pass: StepOutcome<ArrivalPassReport, BrokerError>,
    pub grow_pass: StepOutcome<GrowPassReport, BrokerError>,
    /// The idle run limit keys that the sweep deleted.
    pub idle_keys_swept: StepOutcome<usize, BrokerError>,
    /// The tasks whose attempts do not all share a process.
    pub tasks_not_shared: StepOutcome<Vec<TaskNotShared>, BrokerError>,
    /// The four partition steps, each with its own [`SubStepOutcome`].
    pub partition_maintenance: StepOutcome<MaintenancePassReport, HistoryError>,
    pub operational_sweep: StepOutcome<OperationalSweepReport, BrokerError>,
    pub relay: StepOutcome<RelayPassReport, RelayError>,
    pub change_waiter_pass: StepOutcome<ChangeWaiterPassReport, BrokerError>,
    /// The purge step: `Off` when disabled, `NotDue` when its cadence has not elapsed.
    pub purge: StepOutcome<PurgePassReport, HistoryError>,
    /// Why the pass ended.
    pub end: PassEnd,
}

fn collect_step<T, E: std::fmt::Display>(
    step: RecoveryStep,
    outcome: &StepOutcome<T, E>,
    failures: &mut Vec<RecoveryStepFailure>,
    succeeded: &mut Vec<RecoveryStep>,
) {
    match outcome {
        StepOutcome::Done(_) => succeeded.push(step),
        StepOutcome::Failed(error) => failures.push(RecoveryStepFailure {
            step,
            cause: error.to_string(),
        }),
        StepOutcome::Off | StepOutcome::NotDue | StepOutcome::NotReached => {}
    }
}

/// The reap step: it fails also when a release of a dead worker failed on its
/// own, although the pass reaped the others.
fn collect_reap_step(
    outcome: &StepOutcome<ReapWorkersReport, BrokerError>,
    failures: &mut Vec<RecoveryStepFailure>,
    succeeded: &mut Vec<RecoveryStep>,
) {
    let step = RecoveryStep::ReapDeadWorkers;
    let failed_releases = outcome.done().map(|report| &report.failed_releases);
    match failed_releases.and_then(|failed| Some((failed.count(), failed.first()?))) {
        Some((count, first)) => failures.push(RecoveryStepFailure {
            step,
            cause: format!(
                "failed releases of dead workers: {count}; the first, of worker {}: {}",
                first.worker_id, first.cause
            ),
        }),
        None => collect_step(step, outcome, failures, succeeded),
    }
}

fn collect_partition_sub_step<T>(
    step: RecoveryStep,
    outcome: &SubStepOutcome<T>,
    unit_failures: impl FnOnce(&T) -> &[PartitionUnitFailure],
    failures: &mut Vec<RecoveryStepFailure>,
    succeeded: &mut Vec<RecoveryStep>,
) {
    match outcome {
        SubStepOutcome::NotReached => {}
        SubStepOutcome::Failed(error) => failures.push(RecoveryStepFailure {
            step,
            cause: error.to_string(),
        }),
        SubStepOutcome::Done(report) => {
            collect_units(step, unit_failures(report), failures, succeeded);
        }
    }
}

/// A step that ran failed when a unit of it failed: the failures of `units`,
/// or a success when none failed.
fn collect_units(
    step: RecoveryStep,
    units: &[PartitionUnitFailure],
    failures: &mut Vec<RecoveryStepFailure>,
    succeeded: &mut Vec<RecoveryStep>,
) {
    match units.first() {
        Some(unit) => failures.push(RecoveryStepFailure {
            step,
            cause: format!(
                "{} of its units failed; the first, {:?}: {}",
                units.len(),
                unit.unit,
                unit.error
            ),
        }),
        None => succeeded.push(step),
    }
}

impl ReaperPassReport {
    /// Collects the failed steps (with formatted causes) and succeeded steps
    /// in pass order, derived directly from the typed [`StepOutcome`] and
    /// [`SubStepOutcome`] fields.
    pub fn step_summaries(&self) -> (Vec<RecoveryStepFailure>, Vec<RecoveryStep>) {
        let mut failures = Vec::new();
        let mut succeeded = Vec::new();
        collect_step(
            RecoveryStep::DeclareDead,
            &self.declared_dead,
            &mut failures,
            &mut succeeded,
        );
        collect_reap_step(&self.reaped, &mut failures, &mut succeeded);
        collect_step(
            RecoveryStep::LeaseExpiry,
            &self.lease_expired_returned,
            &mut failures,
            &mut succeeded,
        );
        collect_step(
            RecoveryStep::TaskDeadlines,
            &self.deadline_pass,
            &mut failures,
            &mut succeeded,
        );
        collect_step(
            RecoveryStep::WakeUpDeadlines,
            &self.wake_up_deadline_pass,
            &mut failures,
            &mut succeeded,
        );
        collect_step(
            RecoveryStep::TaskArrivals,
            &self.arrival_pass,
            &mut failures,
            &mut succeeded,
        );
        collect_step(
            RecoveryStep::WorkflowArrivals,
            &self.workflow_arrival_pass,
            &mut failures,
            &mut succeeded,
        );
        collect_step(
            RecoveryStep::LimitGrow,
            &self.grow_pass,
            &mut failures,
            &mut succeeded,
        );
        collect_step(
            RecoveryStep::IdleLimitKeys,
            &self.idle_keys_swept,
            &mut failures,
            &mut succeeded,
        );
        collect_step(
            RecoveryStep::TaskPlacements,
            &self.tasks_not_shared,
            &mut failures,
            &mut succeeded,
        );
        self.collect_partition_summaries(&mut failures, &mut succeeded);
        collect_step(
            RecoveryStep::OperationalSweeps,
            &self.operational_sweep,
            &mut failures,
            &mut succeeded,
        );
        collect_step(
            RecoveryStep::Relay,
            &self.relay,
            &mut failures,
            &mut succeeded,
        );
        collect_step(
            RecoveryStep::ChangeWaiters,
            &self.change_waiter_pass,
            &mut failures,
            &mut succeeded,
        );
        self.collect_purge_summary(&mut failures, &mut succeeded);
        (failures, succeeded)
    }

    fn collect_purge_summary(
        &self,
        failures: &mut Vec<RecoveryStepFailure>,
        succeeded: &mut Vec<RecoveryStep>,
    ) {
        let step = RecoveryStep::Purge;
        match &self.purge {
            StepOutcome::Done(report) => {
                collect_units(step, &report.failures, failures, succeeded);
            }
            StepOutcome::Off
            | StepOutcome::NotDue
            | StepOutcome::NotReached
            | StepOutcome::Failed(_) => collect_step(step, &self.purge, failures, succeeded),
        }
    }

    fn collect_partition_summaries(
        &self,
        failures: &mut Vec<RecoveryStepFailure>,
        succeeded: &mut Vec<RecoveryStep>,
    ) {
        match &self.partition_maintenance {
            StepOutcome::Off | StepOutcome::NotDue | StepOutcome::NotReached => {}
            StepOutcome::Failed(error) => failures.push(RecoveryStepFailure {
                step: RecoveryStep::PartitionCoverage,
                cause: error.to_string(),
            }),
            StepOutcome::Done(maint) => {
                collect_partition_sub_step(
                    RecoveryStep::PartitionCoverage,
                    &maint.coverage,
                    |r| &r.failures,
                    failures,
                    succeeded,
                );
                collect_partition_sub_step(
                    RecoveryStep::PartitionClose,
                    &maint.close,
                    |r| &r.failures,
                    failures,
                    succeeded,
                );
                collect_partition_sub_step(
                    RecoveryStep::PartitionDrop,
                    &maint.drop,
                    |r| &r.failures,
                    failures,
                    succeeded,
                );
                collect_partition_sub_step(
                    RecoveryStep::PartitionAnalyze,
                    &maint.analyze,
                    |r| &r.failures,
                    failures,
                    succeeded,
                );
            }
        }
    }

    /// The steps that ran and failed, in pass order.
    pub fn failures(&self) -> Vec<RecoveryStepFailure> {
        self.step_summaries().0
    }

    /// The steps that ran and succeeded, in pass order.
    pub fn succeeded_steps(&self) -> Vec<RecoveryStep> {
        self.step_summaries().1
    }
}

#[cfg(any(test, feature = "test-support"))]
impl ReaperPassReport {
    /// The report itself, after a check that no step failed and the pass
    /// completed. Panics with the failures otherwise.
    pub(crate) fn expect_no_failed_step(self) -> Self {
        let failures = self.failures();
        assert!(
            failures.is_empty() && self.end == PassEnd::Completed,
            "a step failed or the pass ended early: {:?}, {:?}",
            failures,
            self.end
        );
        self
    }
}

/// What one [`run_reaper_pass`] reads and calls besides its options and its
/// memory.
#[derive(Clone, Copy)]
pub struct ReaperPassContext<'a> {
    pub main_pool: &'a CorePool,
    pub session_pool: &'a CorePool,
    pub log: StatementLog,
    /// The worker that runs the pass; the death tracker never judges it.
    pub self_worker_id: Option<i32>,
    pub release_hook: &'a dyn DeadWorkerEntryReleaser,
    pub relay_inputs: ReaperRelayInputs<'a>,
    /// The stop of the worker: the pass runs no further step once it is
    /// cancelled.
    pub stop: &'a CancellationToken,
}

/// What the relay step of a reaper pass uses besides the pool.
#[derive(Clone, Copy)]
pub struct ReaperRelayInputs<'a> {
    /// The app's value codec: the relay decodes a held signal's values from
    /// the call's synthetic root and encodes them for the receiving run.
    pub codec: Option<&'a dyn ValueCodec>,
}

/// The state of one pass while it runs its steps: the stop that it reads
/// before a step, and the results that it collects.
struct PassRun<'a> {
    stop: &'a CancellationToken,
    report: ReaperPassReport,
}

impl PassRun<'_> {
    /// Whether the pass goes on with a step: it ended no earlier, and the
    /// worker stop is not cancelled. Sets the end of the pass when the stop
    /// is cancelled.
    fn may_run(&mut self) -> bool {
        if self.report.end != PassEnd::Completed {
            return false;
        }
        if self.stop.is_cancelled() {
            self.report.end = PassEnd::StoppedByWorker;
            return false;
        }
        true
    }

    /// Settles one step's `Result` into a [`StepOutcome`]: `Done(value)` on
    /// success, `NotReached` (with `end = PassEnd::PoolClosed`) when the pool
    /// is closed, or `Failed(error)` carrying the typed error so the next step
    /// runs.
    fn settle<T, E: StepPoolClosed>(&mut self, result: Result<T, E>) -> StepOutcome<T, E> {
        match result {
            Ok(value) => StepOutcome::Done(value),
            Err(error) if error.is_pool_closed() => {
                self.report.end = PassEnd::PoolClosed;
                StepOutcome::NotReached
            }
            Err(error) => StepOutcome::Failed(error),
        }
    }
}

/// Runs the death declaration and the reap of the dead workers' entries. The
/// worker stop cuts the reap, which can hold many releases: the next pass of
/// any worker goes on with the rest.
async fn run_worker_steps(
    context: &ReaperPassContext<'_>,
    memory: &mut ReaperPassMemory,
    now: Instant,
    options: &ReaperPassOptions,
    run: &mut PassRun<'_>,
) {
    let started = Instant::now();
    if run.may_run() {
        let declared = declare_stalled_workers_dead(
            context.main_pool,
            context.log,
            &mut memory.death_tracker,
            now,
            context.self_worker_id,
        )
        .await;
        run.report.declared_dead = run.settle(declared);
    }
    if run.may_run() {
        let reap = reap_dead_workers(
            context.main_pool,
            context.log,
            options.reap,
            Some(context.release_hook),
            SettleRule::AfterTheSettleSpan {
                clock: &mut memory.dead_worker_clock,
                now: now + started.elapsed(),
            },
        );
        tokio::select! {
            biased;
            () = context.stop.cancelled() => run.report.end = PassEnd::StoppedByWorker,
            reaped = reap => run.report.reaped = run.settle(reaped),
        }
    }
}

/// Runs the lease expiry, deadline and arrival steps that `options` turns on,
/// in pass order. The worker stop cuts the deadline passes, which can hold many batches:
/// the next pass of any worker goes on with the rest.
async fn run_task_steps(
    main_pool: &CorePool,
    log: StatementLog,
    options: &ReaperPassOptions,
    run: &mut PassRun<'_>,
) {
    if !options.run_lease_expiry {
        run.report.lease_expired_returned = StepOutcome::Off;
    } else if run.may_run() {
        let result = run_lease_expiry_pass(main_pool, log, options.lease_expiry_batch).await;
        run.report.lease_expired_returned = run.settle(result);
    }
    if !options.run_deadline_expiry {
        run.report.deadline_pass = StepOutcome::Off;
    } else if run.may_run() {
        let stop = run.stop;
        let pass = run_deadline_pass(main_pool, log, options.deadline_expiry_batch);
        tokio::select! {
            biased;
            () = stop.cancelled() => run.report.end = PassEnd::StoppedByWorker,
            ended = pass => run.report.deadline_pass = run.settle(ended),
        }
    }
    if !options.run_wake_up_deadline_pass {
        run.report.wake_up_deadline_pass = StepOutcome::Off;
    } else if run.may_run() {
        let stop = run.stop;
        let pass = run_wake_up_deadline_pass(main_pool, log, options.wake_up_deadline_batch);
        tokio::select! {
            biased;
            () = stop.cancelled() => run.report.end = PassEnd::StoppedByWorker,
            ended = pass => run.report.wake_up_deadline_pass = run.settle(ended),
        }
    }
    if !options.run_arrival_pass {
        run.report.arrival_pass = StepOutcome::Off;
    } else if run.may_run() {
        let result = run_arrival_pass(main_pool, log, options.arrival_batch).await;
        run.report.arrival_pass = run.settle(result);
    }
    if !options.run_workflow_arrival_pass {
        run.report.workflow_arrival_pass = StepOutcome::Off;
    } else if run.may_run() {
        let result =
            run_workflow_arrival_pass(main_pool, log, options.workflow_arrival_batch).await;
        run.report.workflow_arrival_pass = run.settle(result);
    }
}

/// Runs the run limit grow and idle key steps that `options` turns on. The
/// worker stop cuts the grow pass, which can hold many batches: the next pass of
/// any worker goes on with the rest.
async fn run_limit_steps(
    main_pool: &CorePool,
    log: StatementLog,
    options: &ReaperPassOptions,
    run: &mut PassRun<'_>,
) {
    if !options.run_grow_pass {
        run.report.grow_pass = StepOutcome::Off;
    } else if run.may_run() {
        let stop = run.stop;
        let grow = run_grow_pass(main_pool, log, options.grow_batch);
        tokio::select! {
            biased;
            () = stop.cancelled() => run.report.end = PassEnd::StoppedByWorker,
            grown = grow => run.report.grow_pass = run.settle(grown),
        }
    }
    if !options.run_idle_key_sweep {
        run.report.idle_keys_swept = StepOutcome::Off;
    } else if run.may_run() {
        let result = sweep_idle_limit_keys(main_pool, log, options.idle_key_sweep_batch).await;
        run.report.idle_keys_swept = run.settle(result);
    }
    if run.may_run() {
        let result = read_tasks_not_shared(main_pool, log).await;
        run.report.tasks_not_shared = run.settle(result);
    }
}

/// Runs the purge step when `options` turn it on and it is due on the
/// monotonic/wall clock `now`, and records the pass in `memory`. The pass is
/// recorded only when it ended without an error, so a failed pass is tried
/// again at the next turn.
async fn run_purge_step(
    session_pool: &CorePool,
    log: StatementLog,
    memory: &mut ReaperPassMemory,
    now: Instant,
    options: &ReaperPassOptions,
    run: &mut PassRun<'_>,
) {
    if !options.run_purge {
        run.report.purge = StepOutcome::Off;
        return;
    }
    if !memory.purge_cadence.is_due(now, options.purge_every) {
        run.report.purge = StepOutcome::NotDue;
        return;
    }
    if !run.may_run() {
        return;
    }
    let places = &mut memory.purge_places;
    let result = run_purge_pass(session_pool, log, &options.purge, places).await;
    let settled = run.settle(result);
    if settled.is_done() {
        memory.record_purge_pass(now);
    }
    run.report.purge = settled;
}

/// Runs the relay step when `options` turn it on: one pass over the held
/// commands, which goes on where the pass before it ended.
async fn run_relay_step(
    context: &ReaperPassContext<'_>,
    memory: &mut ReaperPassMemory,
    options: &ReaperPassOptions,
    run: &mut PassRun<'_>,
) {
    if !options.run_relay {
        run.report.relay = StepOutcome::Off;
        return;
    }
    if !run.may_run() {
        return;
    }
    let inputs = RelayInputs {
        log: context.log,
        notice_pump: None,
        codec: context.relay_inputs.codec,
    };
    let limits = PassLimits {
        stop: context.stop,
        most_tries: options.relay_batch,
    };
    let walk = &mut memory.relay_walk;
    let result = relay_held_commands(context.main_pool, inputs, limits, walk).await;
    let settled = run.settle(result);
    if let Some(report) = settled.done() {
        log_relay_failures(RelaySource::PerennialDatabase, report);
    }
    run.report.relay = settled;
}

/// Runs the partition, sweep, relay, change-waiter and purge steps that
/// `options` turns on, in pass order.
async fn run_closing_steps(
    context: &ReaperPassContext<'_>,
    memory: &mut ReaperPassMemory,
    now: Instant,
    options: &ReaperPassOptions,
    run: &mut PassRun<'_>,
) {
    let ReaperPassContext {
        main_pool,
        session_pool,
        log,
        ..
    } = *context;
    if !options.run_partition_maintenance {
        run.report.partition_maintenance = StepOutcome::Off;
    } else if run.may_run() {
        let result = run_partition_maintenance_pass(
            session_pool,
            log,
            &options.coverage,
            &options.close,
            &options.drop,
            &options.analyze,
        )
        .await;
        run.report.partition_maintenance = run.settle(result);
    }
    if run.may_run() {
        let position = &mut memory.graph_shape_sweep;
        let batch = options.operational_sweep_batch;
        let result = run_operational_sweeps(main_pool, log, position, batch).await;
        run.report.operational_sweep = run.settle(result);
    }
    run_relay_step(context, memory, options, run).await;
    if !options.run_change_waiter_pass {
        run.report.change_waiter_pass = StepOutcome::Off;
    } else if run.may_run() {
        let result = run_change_waiter_pass(main_pool, log).await;
        run.report.change_waiter_pass = run.settle(result);
    }
    run_purge_step(session_pool, log, memory, now, options, run).await;
}

/// Executes one complete reaper pass combining:
/// 1. Two-read monotonic worker death declaration ([`declare_stalled_workers_dead`])
/// 2. Crash-resumable unreaped worker reaping ([`reap_unreaped_workers`]) — through
///    `release_hook` (the worker passes a [`TaskEndDeadWorkerReleaser`]) so both
///    `state = 2` claims and `state IN (3, 5)` begun/cancelling attempts are handled
/// 3. Claim-lease expiry (`run_lease_expiry_pass`)
/// 4. Pre-attempt deadline expiry (`run_deadline_pass`)
/// 5. Delayed/transactional state-7 run-limit arrival (`run_arrival_pass`)
/// 6. Run-limit grow pass (`run_grow_pass`), then the sweep of idle run
///    limit keys (`sweep_idle_limit_keys`)
/// 7. Partition maintenance (`run_partition_maintenance_pass`) when enabled:
///    coverage, close, drop and analyze, each on its own; no gate holds one
///    worker's pass apart from another's (each DDL unit tries its own lock)
/// 8. Operational table retention sweeps ([`sweep_operational_tables`]) and the
///    sweep of the graph shapes that no workflow run names
/// 9. One bounded relay pass over the held caller commands of the Perennial
///    database ([`relay_held_commands`]) when enabled; it goes on where the
///    pass before it ended. A served worker turns it off here and relays them
///    in its own loop
/// 10. One bounded change-waiter pass ([`run_change_waiter_pass`]) when enabled
/// 11. The pinned-leaf purge ([`run_purge_pass`]) when enabled and due, on
///     the session pool; the last step, after the close of step 7. A served
///     worker turns it off here and runs it in its own loop
///     ([`run_purge_turn`])
///
/// Each step runs on its own. A step that fails is recorded in
/// [`ReaperPassReport::failures`] and the next step runs, whatever the cause
/// of the failure (a statement, a stored row, a lock, a decode, a codec, a
/// connection). The pass ends early only when the worker stop is cancelled
/// ([`PassEnd::StoppedByWorker`]) or a pool is closed ([`PassEnd::PoolClosed`]).
/// The steps before the end committed their own work.
///
/// The failures feed the log cadence of `memory`: the pass logs the lines
/// that [`FailureStreaks::record_pass`] returns.
pub async fn run_reaper_pass(
    context: ReaperPassContext<'_>,
    memory: &mut ReaperPassMemory,
    now: Instant,
    options: &ReaperPassOptions,
) -> ReaperPassReport {
    let mut run = PassRun {
        stop: context.stop,
        report: ReaperPassReport::default(),
    };
    run_worker_steps(&context, memory, now, options, &mut run).await;
    run_task_steps(context.main_pool, context.log, options, &mut run).await;
    run_limit_steps(context.main_pool, context.log, options, &mut run).await;
    run_closing_steps(&context, memory, now, options, &mut run).await;

    let report = run.report;
    let (failures, succeeded) = report.step_summaries();
    let lines = memory.failure_streaks.record_pass(&failures, &succeeded);
    log_failure_lines(&lines);
    report
}

/// Executes only the purge step of a reaper pass ([`run_purge_pass`]), on the
/// session pool, with the memory of the purge loop. The caller keeps the time
/// between two turns.
///
/// The report and the log cadence are those of [`run_reaper_pass`]. A caller
/// can drop the turn at a stop: the server cancels a running index build or
/// `VACUUM` and rolls an open delete back, and the work that is committed stays.
pub async fn run_purge_turn(
    session_pool: &CorePool,
    log: StatementLog,
    memory: &mut PurgeTurnMemory,
    options: &PurgeOptions,
    stop: &CancellationToken,
) -> ReaperPassReport {
    let mut run = PassRun {
        stop,
        report: ReaperPassReport::default(),
    };
    if run.may_run() {
        let result = run_purge_pass(session_pool, log, options, &mut memory.places).await;
        run.report.purge = run.settle(result);
    }
    let report = run.report;
    let (failures, succeeded) = report.step_summaries();
    let lines = memory.failure_streaks.record_pass(&failures, &succeeded);
    log_failure_lines(&lines);
    report
}

/// Logs that recovery ended the task run of a dead worker's attempt `entry`
/// for good. A begun attempt with no retry left ends as failed; the stop of a
/// stop-requested attempt ends it as cancelled. `lost` is absent when the
/// leaf of the task run is gone: the record then names no step and no trace.
fn log_lost_attempt_ended(entry: &DeadWorkerBegunAttempt, lost: Option<&LostTaskRun>) {
    let step = LoggedStep::of_columns(entry.workflow_run_id, lost.and_then(|run| run.step_seq));
    let named = AttemptLog::of_columns(entry.attempt, step, lost.and_then(|run| run.trace_id));
    match entry.state == BEGUN {
        true => tracing::info!(
            target: STALE_RUNNING_PASS,
            task_run_id = %entry.task_run_id,
            attempt = named.attempt.get(),
            workflow_run_id = named.step.run_field(),
            step_seq = named.step.seq_field(),
            trace_id = named.trace_id.log_field(),
            "stale RUNNING task marked FAILED",
        ),
        false => tracing::info!(
            target: STALE_RUNNING_PASS,
            task_run_id = %entry.task_run_id,
            attempt = named.attempt.get(),
            workflow_run_id = named.step.run_field(),
            step_seq = named.step.seq_field(),
            trace_id = named.trace_id.log_field(),
            "stale stop-requested task marked CANCELLED",
        ),
    }
}

#[cfg(test)]
mod step_containment_tests;

#[cfg(test)]
mod sweep_answer_tests {
    use super::*;

    /// A command sweep answers one row always; none once read as nothing swept.
    #[test]
    fn a_sweep_answer_without_its_row_is_a_defect_not_nothing_swept() {
        for statement in [&SWEEP_CALLER_COMMANDS, &SWEEP_OPERATOR_COMMANDS] {
            match sweep_answer_of(statement, Vec::new()) {
                Err(RowDecodeError::NoRow { statement: name }) => {
                    assert_eq!(name, statement.name());
                }
                other => panic!("expected no row, got {other:?}"),
            }
        }
    }
}

#[cfg(test)]
mod dead_worker_releaser_tests {
    use super::*;
    use perennial_core_model::catalog::{AttemptEndedBy, BuiltInCode, RunEndKind};
    use perennial_core_store::broker::enqueue_task::{
        send_task, NoticeDrain, SendItemOutcome, SendMode,
    };
    use perennial_core_store::history::enqueue::{
        prepare_task_send, PrepareSendConfig, TaskSendItem,
    };
    use perennial_core_store::test_support::sql;
    use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
    use perennial_core_store::test_support::LogCapture;

    #[tokio::test]
    async fn dead_worker_releaser_reaps_claimed_begun_retry_and_cancelling_entries() {
        let fx = TaskSendFixture::new().await;
        let releaser = TaskEndDeadWorkerReleaser::new(
            perennial_core_store::broker::pools::open_pools_with_held_pump_for_test_url(
                fx.pool.url(),
            ),
        );
        for (id, code) in [
            (6101_i32, "TASK_CANCELLED"),
            (6102_i32, BuiltInCode::AttemptLostWithWorker.as_str()),
        ] {
            sql::query(
                "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
                 VALUES ($1, $2) ON CONFLICT (code) DO NOTHING",
            )
            .bind(id)
            .bind(code)
            .execute(&fx.pool)
            .await
            .unwrap();
        }

        // Register a peer worker that will stall and die.
        let dead_worker_id: i32 = sql::query_scalar(
            "INSERT INTO perennial.perennial_workers ( \
                 worker_id, booted_at, alive_at, beat_count, pid, hostname, process_name, capabilities, \
                 schema_version, death_span, settle_span, claim_lease \
             ) VALUES ( \
                 pg_catalog.nextval('perennial.perennial_worker_id'::regclass), perennial.perennial_now(), perennial.perennial_now(), 1, 7777, \
                 'dead-host', 'dead-worker', E'\\\\x01'::bytea, 1, interval '185 seconds', interval '35 seconds', interval '60 seconds' \
             ) RETURNING worker_id",
        )
        .fetch_one(&fx.pool)
        .await
        .unwrap();

        // Insert a retryable options row admitting ATTEMPT_LOST_WITH_WORKER.
        let retry_opts_json = r#"{"retry_policy":{"max_retries":2,"intervals_micros":[2000000],"backoff_strategy":"exponential","jitter_percent":0,"max_delay_micros":60000000,"retry_for":["ATTEMPT_LOST_WITH_WORKER"]}}"#;
        let retry_options_id: i32 = sql::query_scalar(
            "INSERT INTO perennial.perennial_task_options (options_id, options_digest, options) \
             VALUES (9101, md5($1)::uuid, $2) RETURNING options_id",
        )
        .bind(retry_opts_json)
        .bind(retry_opts_json.as_bytes())
        .fetch_one(&fx.pool)
        .await
        .unwrap();

        let cfg = PrepareSendConfig::default();

        // Helper to send a task and return its task_run_id.
        let send_one = |tag: &str, max_attempts: i16| {
            let core = &fx.core;
            let rc = fx.period_14d_class;
            let mut item = TaskSendItem::new("plain_task", rc, tag.as_bytes().to_vec());
            item.max_attempts = max_attempts;
            let prepared = prepare_task_send(&item, &cfg).unwrap();
            async move {
                match send_task(
                    core,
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
                }
            }
        };

        let id_claimed = send_one("dead-claimed", 1).await;
        let id_begun_term = send_one("dead-begun-term", 1).await;
        let id_begun_retry = send_one("dead-begun-retry", 3).await;
        let id_cancelling = send_one("dead-cancelling", 3).await;

        // Point id_begun_retry at retry_options_id so recovery retries it.
        sql::query(
            "UPDATE perennial.perennial_task_runs SET options_id = $1 \
             WHERE id = $2 AND retention_class_id = $3",
        )
        .bind(retry_options_id)
        .bind(id_begun_retry)
        .bind(fx.period_14d_class)
        .execute(&fx.pool)
        .await
        .unwrap();

        // Assign all 4 entries to dead_worker_id in states 2, 3, 3, 5.
        sql::query(
            "UPDATE perennial.perennial_attempt_queue \
             SET state = 2, worker_id = $2, \
                 claim_generation = pg_catalog.nextval('perennial.perennial_claim_generation'::regclass), \
                 claimed_at = perennial.perennial_now(), lease_until = perennial.perennial_now() + interval '60 seconds', \
                 claims = 1 \
             WHERE task_run_id = $1",
        )
        .bind(id_claimed)
        .bind(dead_worker_id)
        .execute(&fx.pool)
        .await
        .unwrap();

        for id in [id_begun_term, id_begun_retry] {
            sql::query(
                "UPDATE perennial.perennial_attempt_queue \
                 SET state = 3, worker_id = $2, \
                     claim_generation = pg_catalog.nextval('perennial.perennial_claim_generation'::regclass), \
                     claimed_at = perennial.perennial_now(), begun_at = perennial.perennial_now(), \
                     lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
                 WHERE task_run_id = $1",
            )
            .bind(id)
            .bind(dead_worker_id)
            .execute(&fx.pool)
            .await
            .unwrap();
        }

        sql::query(
            "UPDATE perennial.perennial_attempt_queue \
             SET state = 5, stop_cause = 3, worker_id = $2, \
                 claim_generation = pg_catalog.nextval('perennial.perennial_claim_generation'::regclass), \
                 claimed_at = perennial.perennial_now(), begun_at = perennial.perennial_now(), \
                 stop_requested_at = perennial.perennial_now(), \
                 lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
             WHERE task_run_id = $1",
        )
        .bind(id_cancelling)
        .bind(dead_worker_id)
        .execute(&fx.pool)
        .await
        .unwrap();

        perennial_core_store::test_support::set_death_spans(
            fx.pool.url(),
            Duration::from_millis(50),
        )
        .await;
        let mut memory = ReaperPassMemory::new();
        let t0 = Instant::now();
        let opts = ReaperPassOptions {
            run_partition_maintenance: false,
            run_relay: false,
            ..Default::default()
        };

        // Pass 1 observes dead_worker_id.
        let p1 = run_reaper_pass(
            ReaperPassContext {
                main_pool: &fx.core,
                session_pool: &fx.core,
                log: StatementLog::Off,
                self_worker_id: Some(fx.ids.worker_id),
                release_hook: &releaser,
                relay_inputs: ReaperRelayInputs { codec: None },
                stop: &CancellationToken::new(),
            },
            &mut memory,
            t0,
            &opts,
        )
        .await
        .expect_no_failed_step();
        assert!(p1.declared_dead.expect_done().is_empty());

        // Pass 2 declares dead_worker_id dead and gives its claimed entry back. The begun entries
        // stay with it: a worker that still runs did not learn of its death yet.
        let p2 = run_reaper_pass(
            ReaperPassContext {
                main_pool: &fx.core,
                session_pool: &fx.core,
                log: StatementLog::Off,
                self_worker_id: Some(fx.ids.worker_id),
                release_hook: &releaser,
                relay_inputs: ReaperRelayInputs { codec: None },
                stop: &CancellationToken::new(),
            },
            &mut memory,
            t0 + Duration::from_millis(100),
            &opts,
        )
        .await
        .expect_no_failed_step();
        assert_eq!(p2.declared_dead.expect_done().len(), 1);
        assert_eq!(p2.declared_dead.expect_done()[0].worker_id, dead_worker_id);
        assert_eq!(p2.reaped.expect_done().total_reaped_workers(), 0);
        assert_eq!(p2.reaped.expect_done().total_claimed_attempts_released(), 1);
        assert_eq!(p2.reaped.expect_done().total_begun_attempts_handled(), 0);
        let still_begun: i64 = sql::query_scalar(
            "SELECT count(*) FROM perennial.perennial_attempt_queue \
             WHERE worker_id = $1 AND attempt = 1 AND state IN (3, 5)",
        )
        .bind(dead_worker_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(
            still_begun, 3,
            "no retry begins before the settle span passed"
        );

        // Pass 3 runs after the settle span (35 s) and settles the 3 begun entries.
        let capture = LogCapture::new();
        let capturing = capture.set_default();
        let p3 = run_reaper_pass(
            ReaperPassContext {
                main_pool: &fx.core,
                session_pool: &fx.core,
                log: StatementLog::Off,
                self_worker_id: Some(fx.ids.worker_id),
                release_hook: &releaser,
                relay_inputs: ReaperRelayInputs { codec: None },
                stop: &CancellationToken::new(),
            },
            &mut memory,
            Instant::now() + Duration::from_secs(36),
            &opts,
        )
        .await
        .expect_no_failed_step();
        drop(capturing);
        assert_eq!(p3.reaped.expect_done().total_reaped_workers(), 1);
        assert_eq!(p3.reaped.expect_done().total_begun_attempts_handled(), 3);

        // 1. State-2 claimed returned to state = 1, worker_id = NULL.
        let (s_claimed, w_claimed): (i16, Option<i32>) = sql::query_as(
            "SELECT state, worker_id FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
        )
        .bind(id_claimed)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!((s_claimed, w_claimed), (1, None));

        // 2. State-3 terminal ended as Failed(Recovery, WorkerLost, ATTEMPT_LOST_WITH_WORKER).
        let (out_t, by_t, how_t, code_t): (i16, i16, i16, String) = sql::query_as(
            "SELECT e.outcome, e.ended_by, e.ended_how, c.code \
             FROM perennial.perennial_task_run_ends e \
             JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id \
             WHERE e.task_run_id = $1 AND e.retention_class_id = $2",
        )
        .bind(id_begun_term)
        .bind(fx.period_14d_class)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(out_t, RunEndKind::Failed.to_db_code());
        assert_eq!(by_t, AttemptEndedBy::Recovery.to_db_code());
        assert_eq!(how_t, SeatEndCode::WorkerLost.to_db_code());
        assert_eq!(code_t, BuiltInCode::AttemptLostWithWorker.as_str());

        // 3. State-3 retryable moved to attempt 2 (state = 1, worker_id = NULL) + superseded attempt 1.
        let (s_retry, att_retry, w_retry): (i16, i16, Option<i32>) = sql::query_as(
            "SELECT state, attempt, worker_id FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
        )
        .bind(id_begun_retry)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!((s_retry, att_retry, w_retry), (1, 2, None));

        // 4. State-5 cancelling ended as Cancelled(TaskRunCancel, TASK_CANCELLED) with zero retry.
        let (out_c, by_c, code_c): (i16, i16, String) = sql::query_as(
            "SELECT e.outcome, e.ended_by, c.code \
             FROM perennial.perennial_task_run_ends e \
             JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id \
             WHERE e.task_run_id = $1 AND e.retention_class_id = $2",
        )
        .bind(id_cancelling)
        .bind(fx.period_14d_class)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(out_c, RunEndKind::Cancelled.to_db_code());
        assert_eq!(by_c, AttemptEndedBy::TaskRunCancel.to_db_code());
        assert_eq!(code_c, "TASK_CANCELLED");

        // The record of each end names the end that its row has. The attempt
        // that waits for its retry has no end and no record.
        let ended = |message: &str| -> Vec<Option<String>> {
            capture
                .lines_starting(tracing::Level::INFO, message)
                .iter()
                .map(|line| line.field("task_run_id").map(str::to_owned))
                .collect()
        };
        assert_eq!(
            ended("stale RUNNING task marked FAILED"),
            vec![Some(id_begun_term.to_string())]
        );
        assert_eq!(
            ended("stale stop-requested task marked CANCELLED"),
            vec![Some(id_cancelling.to_string())]
        );

        // 5. Dead worker has reaped_at stamped!
        let reaped_at: Option<DateTime<Utc>> = sql::query_scalar(
            "SELECT reaped_at FROM perennial.perennial_workers WHERE worker_id = $1",
        )
        .bind(dead_worker_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert!(reaped_at.is_some());
    }

    #[tokio::test]
    async fn dead_worker_wake_up_reaping_holds_reaped_at_until_released_and_peer_claims_it() {
        use perennial_core_durable::durable::wake_up::{
            begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest,
        };
        use perennial_core_model::core::declarations::{
            ClusterSettingsDeclaration, QueueDeclaration, RetentionClassDeclaration,
            RetentionFamily, RetentionKind, WorkflowDeclaration, WorkflowForm, WorkflowVersionBody,
            WorkflowVersionDeclaration, TEST_DURABLE_SEGMENT_STEPS,
        };
        use perennial_core_model::core::task::execution::ExecutionMode;
        use perennial_core_store::broker::claims::{
            claim_wake_ups, ClaimWakeUpsRequest, WakeUpClaimRouteInput,
        };
        use perennial_core_store::broker::partition_maintenance::ensure_partition_coverage;
        use perennial_core_store::broker::pools::core_pool_for_test_url;
        use perennial_core_store::broker::registries::{
            register_worker, RegistrationRequest, WorkerIdentity, TEST_CLAIM_LEASE,
            TEST_DEATH_SPAN, TEST_SETTLE_SPAN,
        };
        use perennial_core_store::test_support::registries::registration_of;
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
        let make_reg = |pid: i32, name: &str| {
            RegistrationRequest {
            worker: WorkerIdentity {
                pid,
                hostname: "reap-wu-host".to_owned(),
                process_name: name.to_owned(),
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
                name: "capped".to_owned(),
                priority: 50,
                permit_limit: Some(2),
                stripe_count: Some(1),
            }],
            run_limits: vec![],
            tasks: vec![],
            workflows: vec![WorkflowDeclaration {
                name: "reap.wf".to_owned(),
                form: WorkflowForm::DurableFunction,
                signals: vec![],
                published_value_names: vec![],
            }],
            workflow_versions: vec![WorkflowVersionDeclaration {
                workflow_name: "reap.wf".to_owned(),
                body: WorkflowVersionBody::DurableFunction {
                    segment_limit: TEST_DURABLE_SEGMENT_STEPS,
                    observed_definitions: vec![],
                    sent_definitions: vec![],
                },
                version: 1,
                wake_up_queue: "capped".to_owned(),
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
        }
        };

        let dead = register_worker(&mut reg_client, &make_reg(9101, "dead-wu-worker"))
            .await
            .unwrap();
        let peer = register_worker(&mut reg_client, &make_reg(9102, "peer-wu-worker"))
            .await
            .unwrap();

        let pool = Arc::new(core_pool_for_test_url(db.url()));
        let releaser = TaskEndDeadWorkerReleaser::new(
            perennial_core_store::broker::pools::open_pools_with_held_pump_for_test_url(db.url()),
        );
        ensure_partition_coverage(&pool, StatementLog::Off, &CoverageOptions::default())
            .await
            .unwrap();

        let rc_id = dead.retention_classes[&rc];
        let vid = dead.workflow_versions[&("reap.wf".to_owned(), 1)];
        let qid = dead.queues["capped"];
        let route_id: i32 = db
            .client()
            .query_one(
                "SELECT route_id FROM perennial.perennial_claim_routes \
                 WHERE kind = 2 AND workflow_version_id = $1 AND execution_mode = 2",
                &[&vid],
            )
            .await
            .unwrap()
            .get(0);

        let mut run_ids = Vec::new();
        for _ in 0..2 {
            let item = WorkflowStartItem::new("reap.wf", Some(1), rc_id, b"{}".to_vec());
            let prep =
                prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).unwrap();
            let ans = start_workflow(
                &pool,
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

        let route = WakeUpClaimRouteInput {
            route_id,
            workflow_version_id: vid,
            queue_id: qid,
            queue_priority: 50,
            execution_mode: ExecutionMode::SharedAsync,
        };
        let claimed = claim_wake_ups(
            &pool,
            StatementLog::Off,
            &ClaimWakeUpsRequest {
                registration: registration_of(&pool, dead.worker_id).await,
                routes: vec![route],
                limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(2),
                runs_held_by_worker: Vec::new(),
            },
        )
        .await
        .unwrap();
        assert_eq!(claimed.claimed.len(), 2);

        for c in &claimed.claimed {
            let b = begin_wake_up(
                &pool,
                StatementLog::Off,
                &BeginWakeUpRequest {
                    workflow_run_id: c.workflow_run_id,
                    retention_class_id: rc_id,
                    worker_id: dead.worker_id,
                    claim_generation: c.claim_generation,
                    served_version_ids: Some(vec![vid]),
                    crash_limit: Some(3),
                },
            )
            .await
            .unwrap();
            assert!(matches!(b, BeginWakeUpOutcome::Begun(_)));
        }

        // Permits are exhausted (0 free).
        let free_before: i64 = db
            .client()
            .query_one(
                "SELECT sum(s.free) FROM perennial.perennial_queue_permit_stripes s \
                 JOIN perennial.perennial_queue_permit_pools p ON p.pool_id = s.pool_id \
                 WHERE p.kind = 1 AND p.queue_id = $1",
                &[&qid],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(free_before, 0);

        // Observe the dead worker, then advance past its death span, then past its settle span. The
        // reap reads one entry at a time, and one pass releases both wake-ups and stamps reaped_at.
        perennial_core_store::test_support::set_death_spans(db.url(), Duration::from_millis(50))
            .await;
        let mut memory = ReaperPassMemory::new();
        let t0 = Instant::now();
        let mut opts = ReaperPassOptions {
            run_partition_maintenance: false,
            run_relay: false,
            ..ReaperPassOptions::default()
        };
        opts.reap.max_entries_per_step = 1;

        let _ = run_reaper_pass(
            ReaperPassContext {
                main_pool: &pool,
                session_pool: &pool,
                log: StatementLog::Off,
                self_worker_id: Some(peer.worker_id),
                release_hook: &releaser,
                relay_inputs: ReaperRelayInputs { codec: None },
                stop: &CancellationToken::new(),
            },
            &mut memory,
            t0,
            &opts,
        )
        .await
        .expect_no_failed_step();

        let p2 = run_reaper_pass(
            ReaperPassContext {
                main_pool: &pool,
                session_pool: &pool,
                log: StatementLog::Off,
                self_worker_id: Some(peer.worker_id),
                release_hook: &releaser,
                relay_inputs: ReaperRelayInputs { codec: None },
                stop: &CancellationToken::new(),
            },
            &mut memory,
            t0 + Duration::from_millis(100),
            &opts,
        )
        .await
        .expect_no_failed_step();
        assert_eq!(p2.declared_dead.expect_done().len(), 1);
        let waits = p2.reaped.expect_done().workers[0];
        assert_eq!(waits.begun_work, BegunWork::WaitsForTheSettleSpan);
        assert_eq!(waits.claimed_wake_ups_released, 0);
        assert_eq!(p2.lease_expired_returned.expect_done(), &0, "both began");

        let p3 = run_reaper_pass(
            ReaperPassContext {
                main_pool: &pool,
                session_pool: &pool,
                log: StatementLog::Off,
                self_worker_id: Some(peer.worker_id),
                release_hook: &releaser,
                relay_inputs: ReaperRelayInputs { codec: None },
                stop: &CancellationToken::new(),
            },
            &mut memory,
            Instant::now() + TEST_SETTLE_SPAN + Duration::from_secs(1),
            &opts,
        )
        .await
        .expect_no_failed_step();
        let settled = p3.reaped.expect_done().workers[0];
        assert_eq!(settled.claimed_wake_ups_released, 2);
        assert!(settled.reaped_at.is_some());

        // All permits returned, wake-up facts recorded with ended_how = 10, wake_up_state reset to 1.
        let free_after: i64 = db
            .client()
            .query_one(
                "SELECT sum(s.free) FROM perennial.perennial_queue_permit_stripes s \
                 JOIN perennial.perennial_queue_permit_pools p ON p.pool_id = s.pool_id \
                 WHERE p.kind = 1 AND p.queue_id = $1",
                &[&qid],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(free_after, 2);

        let facts_10: i64 = db
            .client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_workflow_run_wake_ups \
                 WHERE workflow_run_id = ANY($1) AND ended_how = 10",
                &[&run_ids],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(facts_10, 2);

        // Live peer worker immediately claims and begins both released wake-ups!
        let peer_claim = claim_wake_ups(
            &pool,
            StatementLog::Off,
            &ClaimWakeUpsRequest {
                registration: registration_of(&pool, peer.worker_id).await,
                routes: vec![route],
                limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(2),
                runs_held_by_worker: Vec::new(),
            },
        )
        .await
        .unwrap();
        assert_eq!(peer_claim.claimed.len(), 2);
        for c in &peer_claim.claimed {
            let b = begin_wake_up(
                &pool,
                StatementLog::Off,
                &BeginWakeUpRequest {
                    workflow_run_id: c.workflow_run_id,
                    retention_class_id: rc_id,
                    worker_id: peer.worker_id,
                    claim_generation: c.claim_generation,
                    served_version_ids: Some(vec![vid]),
                    crash_limit: Some(3),
                },
            )
            .await
            .unwrap();
            assert!(matches!(b, BeginWakeUpOutcome::Begun(_)));
        }

        pool.close();
        db.drop().await;
    }

    /// The recovery turn deletes a run limit key once its `idle_from`
    /// passed: no holder, no waiter, and the place reuse delay over.
    #[tokio::test]
    async fn a_recovery_turn_sweeps_a_run_limit_key_whose_idle_time_passed() {
        use perennial_core_store::history::enqueue::DeclaredRunLimitBinding;

        let fx = TaskSendFixture::new().await;
        let releaser = TaskEndDeadWorkerReleaser::new(
            perennial_core_store::broker::pools::open_pools_with_held_pump_for_test_url(
                fx.pool.url(),
            ),
        );
        let mut item = TaskSendItem::new("wait_reuse_task", fx.period_14d_class, b"w".to_vec());
        item.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wait_reuse"));
        let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).unwrap();
        let sent = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            SendMode::Fresh,
        )
        .await
        .unwrap();
        let SendItemOutcome::Sent { task_run_id, .. } = sent.item else {
            panic!("expected Sent, got {:?}", sent.item);
        };
        fx.end_task_run_completed(task_run_id, fx.period_14d_class)
            .await;
        let options = ReaperPassOptions {
            run_partition_maintenance: false,
            run_relay: false,
            ..ReaperPassOptions::default()
        };
        let turn = |at: Instant| {
            let mut memory = ReaperPassMemory::new();
            let fx = &fx;
            let options = &options;
            let releaser = &releaser;
            async move {
                run_reaper_pass(
                    ReaperPassContext {
                        main_pool: &fx.core,
                        session_pool: &fx.core,
                        log: StatementLog::Off,
                        self_worker_id: Some(fx.ids.worker_id),
                        release_hook: releaser,
                        relay_inputs: ReaperRelayInputs { codec: None },
                        stop: &CancellationToken::new(),
                    },
                    &mut memory,
                    at,
                    options,
                )
                .await
                .expect_no_failed_step()
            }
        };

        let before = turn(Instant::now()).await;
        assert_eq!(
            *before.idle_keys_swept.expect_done(),
            0,
            "the reuse delay holds the key"
        );
        fx.advance_clock(Duration::from_secs(65)).await;
        let after = turn(Instant::now()).await;
        assert_eq!(*after.idle_keys_swept.expect_done(), 1);
        let keys: i64 = sql::query_scalar(
            "SELECT count(*) FROM perennial.perennial_run_limit_places WHERE run_limit_id = $1",
        )
        .bind(fx.ids.run_limits["wait_reuse"])
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(keys, 0, "the key's free places went with it");
    }

    async fn seed_stalled_worker_with_begun_attempt(fx: &TaskSendFixture) -> (i32, Uuid) {
        sql::query(
            "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
             VALUES ($1, $2) ON CONFLICT (code) DO NOTHING",
        )
        .bind(6199_i32)
        .bind(BuiltInCode::AttemptLostWithWorker.as_str())
        .execute(&fx.pool)
        .await
        .expect("seed error code");

        let worker_id: i32 = sql::query_scalar(
            "INSERT INTO perennial.perennial_workers ( \
                 worker_id, booted_at, alive_at, beat_count, pid, hostname, process_name, capabilities, \
                 schema_version, death_span, settle_span, claim_lease \
             ) VALUES ( \
                 pg_catalog.nextval('perennial.perennial_worker_id'::regclass), perennial.perennial_now(), perennial.perennial_now(), 1, 7788, \
                 'stalled-host', 'stalled-worker', E'\\\\x01'::bytea, 1, interval '185 seconds', interval '35 seconds', interval '60 seconds' \
             ) RETURNING worker_id",
        )
        .fetch_one(&fx.pool)
        .await
        .expect("insert peer worker");

        let mut item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
        item.max_attempts = 1;
        let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
        let task_run_id = match send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            SendMode::Fresh,
        )
        .await
        .expect("send task")
        .item
        {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        };

        sql::query(
            "UPDATE perennial.perennial_attempt_queue \
             SET state = 3, worker_id = $2, \
                 claim_generation = pg_catalog.nextval('perennial.perennial_claim_generation'::regclass), \
                 claimed_at = perennial.perennial_now(), begun_at = perennial.perennial_now(), \
                 lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
             WHERE task_run_id = $1",
        )
        .bind(task_run_id)
        .bind(worker_id)
        .execute(&fx.pool)
        .await
        .expect("mark begun");

        (worker_id, task_run_id)
    }

    fn reserved_reaper_test_pool(url: &str) -> CorePool {
        let env = perennial_core_db::db::ConnectionEnvironment::isolated();
        let settings = perennial_core_db::db::parse_connection_url(url, &env).expect("url");
        let connect = perennial_core_db::db::ConnectPlan::load(
            &settings,
            &env,
            &perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS,
            perennial_core_db::db::ConnectPurpose::Writes,
        )
        .expect("connect plan");
        CorePool::on_checkout_runtime(
            perennial_core_db::db::PoolPlan {
                role: perennial_core_db::db::PoolRole::WorkerProfile,
                sizing: perennial_core_db::db::PoolSizing::new(
                    3,
                    perennial_core_db::db::Reserve::KeepFree(
                        perennial_core_model::core::config::child_sizing::WORKER_RESERVED_CONNECTIONS,
                    ),
                )
                .expect("sizing"),
                // It also bounds the opening of a connection, on a loaded machine too.
                checkout_wait: Duration::from_secs(5),
                idle_ping: perennial_core_db::db::IdlePing::Off,
                max_age: perennial_core_db::db::ConnectionAge::Unlimited,
                idle_close: perennial_core_model::core::config::idle_close::IdleClose::Never,
                protocol: perennial_core_db::db::StatementProtocol::PreparedPerConnection,
            },
            Arc::new(connect),
        )
    }

    /// Every step of a reaper pass (death declaration, dead-worker reaping,
    /// lease/deadline/wake-up expiry, run-limit arrivals/grow/idle sweep,
    /// paused-queue timers, operational sweeps, same-db relay, change waiters,
    /// and session-pool partition maintenance/purge) completes on the pool's
    /// reserved connections while batch checkouts hold all non-reserved
    /// connections on the main pool.
    #[tokio::test]
    async fn a_reaper_pass_completes_on_the_reserve_while_batch_checkouts_hold_the_pool() {
        let fx = TaskSendFixture::new().await;
        let (stalled_worker_id, task_run_id) = seed_stalled_worker_with_begun_attempt(&fx).await;
        let pool = reserved_reaper_test_pool(fx.pool.url());
        let session_pool =
            perennial_core_store::broker::pools::session_core_pool_for_test_url(fx.pool.url(), 2);
        let releaser = TaskEndDeadWorkerReleaser::new(
            perennial_core_store::broker::pools::open_pools_with_held_pump_for_test_url(
                fx.pool.url(),
            ),
        );
        let held_batch = pool
            .checkout_before(CheckoutClass::Batch, pool.worker_parent_work_deadline())
            .await
            .expect("hold the single batch connection");

        let options = ReaperPassOptions::default();
        let mut memory = ReaperPassMemory::new();
        let stop = CancellationToken::new();
        let t0 = Instant::now();
        let ctx = ReaperPassContext {
            main_pool: &pool,
            session_pool: &session_pool,
            log: StatementLog::Off,
            self_worker_id: Some(fx.ids.worker_id),
            release_hook: &releaser,
            relay_inputs: ReaperRelayInputs { codec: None },
            stop: &stop,
        };

        let pass1 = run_reaper_pass(ctx, &mut memory, t0, &options)
            .await
            .expect_no_failed_step();
        assert!(pass1.declared_dead.expect_done().is_empty());

        let after_the_death_span = t0 + Duration::from_secs(186);
        let pass2 = run_reaper_pass(ctx, &mut memory, after_the_death_span, &options)
            .await
            .expect_no_failed_step();
        assert_eq!(pass2.declared_dead.expect_done().len(), 1);
        assert_eq!(
            pass2.declared_dead.expect_done()[0].worker_id,
            stalled_worker_id
        );
        let after_the_settle_span = Instant::now() + Duration::from_secs(186 + 36);
        let pass3 = run_reaper_pass(ctx, &mut memory, after_the_settle_span, &options)
            .await
            .expect_no_failed_step();
        assert_eq!(pass3.reaped.expect_done().workers.len(), 1);
        assert_eq!(
            pass3.reaped.expect_done().workers[0].begun_attempts_handled,
            1
        );
        assert!(pass3.reaped.expect_done().workers[0].reaped_at.is_some());
        assert!(pass2.deadline_pass.is_done());
        assert!(pass2.wake_up_deadline_pass.is_done());
        assert!(pass2.arrival_pass.is_done());
        assert!(pass2.workflow_arrival_pass.is_done());
        assert!(pass2.grow_pass.is_done());
        assert!(pass2.idle_keys_swept.is_done());
        assert!(pass2.relay.is_done());
        assert!(pass2.change_waiter_pass.is_done());

        let paused =
            perennial_core_store::broker::paused_queue_timers::run_paused_queue_timer_pass(
                &pool,
                StatementLog::Off,
                16,
            )
            .await
            .expect("paused queue timer pass completes on the reserve");
        assert_eq!(paused.entered_ending_by_deadline, 0);

        let live: i64 = sql::query_scalar(
            "SELECT count(*) FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
        )
        .bind(task_run_id)
        .fetch_one(&fx.pool)
        .await
        .expect("count live");
        assert_eq!(live, 0);

        drop(held_batch);
        session_pool.close();
        pool.close();
    }
}
