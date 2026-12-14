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

use crate::broker::claims::{load_retention_classes_on, retention_leaf_name};
use crate::broker::core_rows::{column, first_row, query_unnamed_on, RowDecodeError, StatementLog};
use crate::broker::expiry_and_orphans::{
    run_arrival_pass, run_deadline_pass, run_grow_pass, run_lease_expiry_pass,
    run_wake_up_deadline_pass, run_workflow_arrival_pass, sweep_idle_limit_keys, ArrivalPassReport,
    DeadlinePassReport, GrowPassReport, WakeUpDeadlinePassReport, DEFAULT_GROW_BATCH,
};
use crate::broker::partition_maintenance::run_partition_maintenance_pass;
use crate::broker::pools::OpenPools;
use crate::broker::terminalization::{
    end_task_run_batch, EndBatchOptions, EndTaskRunItem, EndTaskRunItemOutcome, EndTaskRunRetry,
    TerminalizationError,
};
use crate::broker::BrokerError;
use crate::catalog::{BuiltInCode, SeatEndCode};
use crate::core::defaults::{END_BATCH_MAXIMUM, PURGE_PASS_INTERVAL_SECS, RELAY_BATCH};
use crate::core::history::commands::{AnalyzeOptions, CloseOptions, CoverageOptions, DropOptions};
use crate::core::history::errors::HistoryError;
use crate::core::history::outcomes::{MaintenancePassReport, PartitionSubStep};
use crate::core::history::purge::{run_purge_pass, PurgeOptions, PurgePassReport};
use crate::core::lifecycle::AttemptFence;
use crate::core::task::options::RetryConfig;
use crate::core::value_codec::ValueCodec;
use crate::db::{CheckoutClass, CorePool, ParameterType, TypedStatement};
use crate::log_targets::STALE_RUNNING_PASS;
use crate::worker::relay::{
    log_relay_failures, relay_same_db_commands, RelayError, RelayPassReport, RelaySource,
};
use crate::worker::retry::{
    admit_retry, evaluate_retry_config, read_stored_options, RetryAdmission, RetryConfigDecision,
    RECLAIM_FLOOR,
};
use crate::workflow_engine::change_waiters::{run_change_waiter_pass, ChangeWaiterPassReport};

pub mod failure_log;
pub mod owner_gone;
pub mod pass_memory;
#[cfg(test)]
mod retention_ports;
pub mod step;

pub use failure_log::{log_failure_lines, FailureLogLine, FailureStreaks};
pub use owner_gone::{
    declare_stalled_workers_dead, reap_unreaped_workers, DeadWorkerBegunAttempt,
    DeadWorkerDeclared, DeadWorkerEntryReleaser, ReapWorkersOptions, ReapWorkersReport,
};
pub use pass_memory::ReaperPassMemory;
use step::StepError;
pub use step::{PassEnd, RecoveryStep, RecoveryStepFailure};

/// Default maximum rows deleted per operational table per sweep call.
pub const DEFAULT_OPERATIONAL_SWEEP_BATCH: i64 = 500;

/// Default batch size for claim-lease expiry, deadline expiry, and state-7
/// arrival passes inside [`run_reaper_pass`].
pub const DEFAULT_TASK_MAINTENANCE_BATCH: i32 = 256;

static SWEEP_WORKER_STATES: TypedStatement = TypedStatement::new(
    "sweep_worker_states",
    "WITH settings AS ( \
         SELECT worker_snapshot_days FROM horsies.horsies_cluster_settings LIMIT 1 \
     ), \
     victim AS ( \
         SELECT ws.worker_id, ws.snapshot_at \
         FROM horsies.horsies_worker_states ws, settings s \
         WHERE ws.snapshot_at < horsies.horsies_now() - make_interval(days => s.worker_snapshot_days::integer) \
         ORDER BY ws.snapshot_at ASC \
         LIMIT $1 \
     ) \
     DELETE FROM horsies.horsies_worker_states ws \
     USING victim v \
     WHERE ws.worker_id = v.worker_id AND ws.snapshot_at = v.snapshot_at",
    &[ParameterType::Int8],
);

static SWEEP_CHILD_PROCESS_INCIDENTS: TypedStatement = TypedStatement::new(
    "sweep_child_process_incidents",
    "WITH settings AS ( \
         SELECT incident_record_days FROM horsies.horsies_cluster_settings LIMIT 1 \
     ), \
     victim AS ( \
         SELECT i.incident_id \
         FROM horsies.horsies_child_process_incidents i, settings s \
         WHERE i.at < horsies.horsies_now() - make_interval(days => s.incident_record_days::integer) \
         ORDER BY i.at ASC \
         LIMIT $1 \
     ) \
     DELETE FROM horsies.horsies_child_process_incidents i \
     USING victim v \
     WHERE i.incident_id = v.incident_id",
    &[ParameterType::Int8],
);

static SWEEP_CALLER_COMMANDS: TypedStatement = TypedStatement::new(
    "sweep_caller_commands",
    "WITH settings AS ( \
         SELECT horsies.horsies_now() - make_interval(days => request_record_days::integer) AS cutoff \
         FROM horsies.horsies_cluster_settings \
         LIMIT 1 \
     ), \
     victim AS ( \
         SELECT c.command_id \
         FROM horsies.horsies_caller_commands c, settings s \
         WHERE c.applied_at IS NOT NULL AND c.applied_at < s.cutoff \
         ORDER BY c.applied_at ASC \
         LIMIT $1 \
     ), \
     deleted AS ( \
         DELETE FROM horsies.horsies_caller_commands c \
         USING victim v \
         WHERE c.command_id = v.command_id \
         RETURNING c.command_id \
     ), \
     marked AS ( \
         INSERT INTO horsies.horsies_sweep_marks (record_kind, deleted_below) \
         SELECT 1::smallint, s.cutoff \
         FROM settings s \
         ON CONFLICT (record_kind) DO UPDATE \
         SET deleted_below = greatest(horsies_sweep_marks.deleted_below, EXCLUDED.deleted_below) \
         RETURNING deleted_below \
     ) \
     SELECT (SELECT count(*)::bigint FROM deleted) AS deleted_count, \
            (SELECT deleted_below FROM marked) AS sweep_mark",
    &[ParameterType::Int8],
);

static SWEEP_OPERATOR_COMMANDS: TypedStatement = TypedStatement::new(
    "sweep_operator_commands",
    "WITH settings AS ( \
         SELECT horsies.horsies_now() - make_interval(days => request_record_days::integer) AS cutoff \
         FROM horsies.horsies_cluster_settings \
         LIMIT 1 \
     ), \
     victim AS ( \
         SELECT o.command_id \
         FROM horsies.horsies_operator_commands o, settings s \
         WHERE o.applied_at < s.cutoff \
         ORDER BY o.applied_at ASC \
         LIMIT $1 \
     ), \
     deleted AS ( \
         DELETE FROM horsies.horsies_operator_commands o \
         USING victim v \
         WHERE o.command_id = v.command_id \
         RETURNING o.command_id \
     ), \
     marked AS ( \
         INSERT INTO horsies.horsies_sweep_marks (record_kind, deleted_below) \
         SELECT 2::smallint, s.cutoff \
         FROM settings s \
         ON CONFLICT (record_kind) DO UPDATE \
         SET deleted_below = greatest(horsies_sweep_marks.deleted_below, EXCLUDED.deleted_below) \
         RETURNING deleted_below \
     ) \
     SELECT (SELECT count(*)::bigint FROM deleted) AS deleted_count, \
            (SELECT deleted_below FROM marked) AS sweep_mark",
    &[ParameterType::Int8],
);

static SWEEP_SCHEDULE_FIRE_REFUSALS: TypedStatement = TypedStatement::new(
    "sweep_schedule_fire_refusals",
    "WITH victim AS ( \
         SELECT r.schedule_name_id, r.fire_time \
         FROM horsies.horsies_schedule_fire_refusals r \
         WHERE r.refused_at < horsies.horsies_now() - interval '30 days' \
         ORDER BY r.refused_at ASC \
         LIMIT $1 \
     ) \
     DELETE FROM horsies.horsies_schedule_fire_refusals r \
     USING victim v \
     WHERE r.schedule_name_id = v.schedule_name_id AND r.fire_time = v.fire_time",
    &[ParameterType::Int8],
);

static READ_TASK_RETRY_META_MARKER: TypedStatement =
    TypedStatement::new("recovery_read_task_retry_meta", "SELECT 1", &[]);

// ---------------------------------------------------------------------------
// DeadWorkerEntryReleaser implementation for state IN (3, 5)
// ---------------------------------------------------------------------------

/// Concrete [`DeadWorkerEntryReleaser`] that settles begun (`state = 3`) and
/// stop-requested (`state = 5`) attempts belonging to a dead worker through
/// the unified 64-item [`end_task_run_batch`] (`horsies_end_task_run`).
///
/// - `state = 5` entries end with `retry = false`; `horsies_end_task_run`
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

struct TaskRetryMeta {
    max_attempts: i16,
    options_encoded: Vec<u8>,
}

async fn load_task_retry_metadata(
    pool: &CorePool,
    log: StatementLog,
    entries: &[DeadWorkerBegunAttempt],
) -> Result<HashMap<Uuid, TaskRetryMeta>, BrokerError> {
    let begun_only: Vec<&DeadWorkerBegunAttempt> =
        entries.iter().filter(|e| e.state == 3).collect();
    if begun_only.is_empty() {
        return Ok(HashMap::new());
    }

    let class_ids: Vec<i16> = begun_only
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
            BrokerError::Statement(crate::db::StatementFailure::NotSent {
                statement: READ_TASK_RETRY_META_MARKER.name(),
                cause: crate::db::NotSentCause::Checkout(cause),
            })
        })?;
    let class_meta = load_retention_classes_on(&mut conn, log, &class_ids, deadline).await?;

    let mut by_leaf: BTreeMap<(i16, String), Vec<Uuid>> = BTreeMap::new();
    for entry in &begun_only {
        if let Some(&meta) = class_meta.get(&entry.retention_class_id) {
            let leaf = retention_leaf_name(
                "horsies_task_runs",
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

    let mut result = HashMap::with_capacity(begun_only.len());
    for ((retention_class_id, leaf_name), ids) in by_leaf {
        let sql = format!(
            "SELECT t.id, t.max_attempts, o.options AS options_encoded \
             FROM horsies.{leaf_name} t \
             JOIN horsies.horsies_task_options o ON o.options_id = t.options_id \
             WHERE t.id = ANY($1::uuid[]) \
               AND t.retention_class_id = $2"
        );
        let rows = match query_unnamed_on(
            &mut conn,
            log,
            "recovery_read_task_retry_meta_leaf",
            &sql,
            &[ParameterType::UuidArray, ParameterType::Int2],
            &[&ids, &retention_class_id],
            deadline,
        )
        .await
        {
            Ok(rows) => rows,
            Err(failure) if crate::broker::claims::is_undefined_table(&failure) => continue,
            Err(failure) => return Err(BrokerError::from(failure)),
        };

        for row in &rows {
            let id: Uuid = row.try_get("id").map_err(|cause| RowDecodeError::Column {
                statement: "recovery_read_task_retry_meta_leaf",
                column: "id",
                cause,
            })?;
            let max_attempts: i16 =
                row.try_get("max_attempts")
                    .map_err(|cause| RowDecodeError::Column {
                        statement: "recovery_read_task_retry_meta_leaf",
                        column: "max_attempts",
                        cause,
                    })?;
            let options_encoded: Vec<u8> =
                row.try_get("options_encoded")
                    .map_err(|cause| RowDecodeError::Column {
                        statement: "recovery_read_task_retry_meta_leaf",
                        column: "options_encoded",
                        cause,
                    })?;
            result.insert(
                id,
                TaskRetryMeta {
                    max_attempts,
                    options_encoded,
                },
            );
        }
    }

    Ok(result)
}

/// Evaluates whether a dead worker's `state = 3` attempt should retry with
/// `ATTEMPT_LOST_WITH_WORKER` based on stored task options (supporting both
/// 0.9.0 `RetryConfig` JSON and stored `retry_policy` JSON).
fn compute_recovery_retry(attempt: i16, meta: Option<&TaskRetryMeta>) -> Option<EndTaskRunRetry> {
    let meta = meta?;
    if meta.max_attempts <= 1 || attempt >= meta.max_attempts {
        return None;
    }
    let text = std::str::from_utf8(&meta.options_encoded).ok()?;
    let code = BuiltInCode::AttemptLostWithWorker.as_str();

    #[derive(serde::Deserialize)]
    struct StoredRetryWrapper {
        retry: Option<RetryConfig>,
    }

    // 1. Check 0.9.0 `retry` / `RetryConfig` structure if present.
    if let Ok(wrapper) = serde_json::from_str::<StoredRetryWrapper>(text) {
        if let Some(cfg) = wrapper.retry {
            return match evaluate_retry_config(
                &cfg,
                attempt,
                meta.max_attempts,
                SeatEndCode::WorkerLost,
                code,
                None,
                Utc::now(),
                None,
            ) {
                RetryConfigDecision::Retry { delay, .. } => Some(EndTaskRunRetry {
                    delay: delay.max(RECLAIM_FLOOR),
                    retry_route_id: None,
                    next_suspect_count: None,
                }),
                RetryConfigDecision::Terminal(_) => None,
            };
        }
    }

    // 2. Fall back to `StoredOptions` (`retry_policy`) reader.
    let stored = read_stored_options(Some(text));
    let retry_count = i32::from(attempt).saturating_sub(1);
    let max_retries = i32::from(meta.max_attempts).saturating_sub(1);
    match admit_retry(retry_count, max_retries, stored.retry(), Some(code)) {
        RetryAdmission::Admitted(rule) => {
            let next_retry = u32::try_from(retry_count).unwrap_or(0).saturating_add(1);
            let secs = rule.delay_seconds(next_retry);
            let delay = if secs.is_finite() && secs > 0.0 {
                Duration::from_secs_f64(secs).max(RECLAIM_FLOOR)
            } else {
                RECLAIM_FLOOR
            };
            Some(EndTaskRunRetry {
                delay,
                retry_route_id: None,
                next_suspect_count: None,
            })
        }
        RetryAdmission::RetriesSpent | RetryAdmission::NoPolicy | RetryAdmission::CodeNotListed => {
            None
        }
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
        Box::pin(async move {
            if entries.is_empty() {
                return Ok(0);
            }

            let meta_by_id = load_task_retry_metadata(pool, log, entries).await?;
            let mut total_handled: u64 = 0;

            for chunk in entries.chunks(END_BATCH_MAXIMUM) {
                let mut items = Vec::with_capacity(chunk.len());
                for entry in chunk {
                    let fence = match AttemptFence::new(
                        entry.task_run_id,
                        entry.claim_generation,
                        worker_id,
                        entry.attempt,
                    ) {
                        Ok(f) => f,
                        Err(err) => {
                            return Err(BrokerError::HistoryReadContract(format!(
                                "dead worker {worker_id} attempt {} has invalid fence: {err}",
                                entry.task_run_id
                            )));
                        }
                    };

                    // State 5 (StopRequested) never retries; horsies_end_task_run overrides
                    // to Cancelled using stop_cause.
                    let retry = if entry.state == 3 {
                        compute_recovery_retry(entry.attempt, meta_by_id.get(&entry.task_run_id))
                    } else {
                        None
                    };

                    items.push(EndTaskRunItem::recovery_worker_lost(
                        fence,
                        entry.retention_class_id,
                        retry,
                    ));
                }

                let batch_outcome = end_task_run_batch(
                    pool,
                    log,
                    None,
                    &items,
                    EndBatchOptions::default(),
                    Some(&self.notice_pump),
                )
                .await
                .map_err(|err| match err {
                    TerminalizationError::Broker(broker) => broker,
                    other => BrokerError::HistoryReadContract(other.to_string()),
                })?;

                for (task_run_id, outcome) in &batch_outcome.results {
                    match outcome {
                        EndTaskRunItemOutcome::Applied { next_attempt, .. }
                        | EndTaskRunItemOutcome::AlreadyApplied { next_attempt, .. } => {
                            total_handled += 1;
                            if next_attempt.is_none() {
                                if let Some(entry) =
                                    chunk.iter().find(|e| e.task_run_id == *task_run_id)
                                {
                                    log_stale_running_task_failed(
                                        *task_run_id,
                                        u32::try_from(entry.attempt).unwrap_or(1),
                                        None,
                                    );
                                }
                            }
                        }
                        EndTaskRunItemOutcome::LostClaim { .. }
                        | EndTaskRunItemOutcome::SourceStateConflict { .. }
                        | EndTaskRunItemOutcome::TaskAbsent
                        | EndTaskRunItemOutcome::MissingLeaf { .. } => {}
                    }
                }
            }

            Ok(total_handled)
        })
    }
}

/// Counts and sweep marks produced by [`sweep_operational_tables`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OperationalSweepReport {
    pub worker_states_deleted: u64,
    pub child_incidents_deleted: u64,
    pub caller_commands_deleted: u64,
    pub caller_commands_sweep_mark: Option<DateTime<Utc>>,
    pub operator_commands_deleted: u64,
    pub operator_commands_sweep_mark: Option<DateTime<Utc>>,
    pub schedule_fire_refusals_deleted: u64,
}

/// Prunes bounded batches from all five unpartitioned operational tables.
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
    let (caller_commands_deleted, caller_commands_sweep_mark) = match first_row(cc_rows) {
        Some(row) => {
            let count: i64 = column(&row, cc_stmt, "deleted_count")?;
            let mark: Option<DateTime<Utc>> = column(&row, cc_stmt, "sweep_mark")?;
            (u64::try_from(count).unwrap_or(0), mark)
        }
        None => (0, None),
    };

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
    let (operator_commands_deleted, operator_commands_sweep_mark) = match first_row(oc_rows) {
        Some(row) => {
            let count: i64 = column(&row, oc_stmt, "deleted_count")?;
            let mark: Option<DateTime<Utc>> = column(&row, oc_stmt, "sweep_mark")?;
            (u64::try_from(count).unwrap_or(0), mark)
        }
        None => (0, None),
    };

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

    Ok(OperationalSweepReport {
        worker_states_deleted,
        child_incidents_deleted,
        caller_commands_deleted,
        caller_commands_sweep_mark,
        operator_commands_deleted,
        operator_commands_sweep_mark,
        schedule_fire_refusals_deleted,
    })
}

/// Options controlling one unified [`run_reaper_pass`] execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReaperPassOptions {
    pub reap: ReapWorkersOptions,
    pub operational_sweep_batch: i64,
    pub run_lease_expiry: bool,
    pub lease_expiry_batch: i32,
    pub run_deadline_expiry: bool,
    pub deadline_expiry_batch: i32,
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
    /// The bounded relay of the held commands of the horsies database. The
    /// outbox of each separate app database has its own relay, woken as its
    /// relay wake says (`WorkerCoordinator::run_app_outbox_relays`).
    pub run_relay: bool,
    pub relay_batch: usize,
    pub run_change_waiter_pass: bool,
    /// The pinned-leaf purge step, the last step of the pass.
    pub run_purge: bool,
    /// The purge step runs at most once in this time on the monotonic clock
    /// of the worker (the interval of [`PURGE_PASS_INTERVAL_SECS`]).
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
            lease_expiry_batch: DEFAULT_TASK_MAINTENANCE_BATCH,
            run_deadline_expiry: true,
            deadline_expiry_batch: DEFAULT_TASK_MAINTENANCE_BATCH,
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

/// Combined outcome of [`run_reaper_pass`]. Each step runs on its own, so a
/// field is empty (`None`, zero or the default report) when its step is off,
/// is not due, did not run, or failed; `failures`, `succeeded` and `end` tell
/// which.
#[derive(Debug, Default)]
pub struct ReaperPassReport {
    pub declared_dead: Vec<DeadWorkerDeclared>,
    pub reaped: ReapWorkersReport,
    pub lease_expired_returned: usize,
    pub deadline_pass: Option<DeadlinePassReport>,
    pub wake_up_deadline_pass: Option<WakeUpDeadlinePassReport>,
    pub arrival_pass: Option<ArrivalPassReport>,
    pub workflow_arrival_pass: Option<ArrivalPassReport>,
    pub grow_pass: Option<GrowPassReport>,
    /// The idle run limit keys that the sweep deleted.
    pub idle_keys_swept: Option<usize>,
    /// The four partition steps. Its own `failed_sub_steps` and the
    /// `failures` of its reports hold the causes of their failures.
    pub partition_maintenance: Option<MaintenancePassReport>,
    pub operational_sweep: OperationalSweepReport,
    pub relay: Option<RelayPassReport>,
    pub change_waiter_pass: Option<ChangeWaiterPassReport>,
    /// The purge step: `None` when it was off or not due.
    pub purge: Option<PurgePassReport>,
    /// The steps that ran and failed, in pass order, one entry for each.
    pub failures: Vec<RecoveryStepFailure>,
    /// The steps that ran and succeeded, in pass order.
    pub succeeded: Vec<RecoveryStep>,
    /// Why the pass ended.
    pub end: PassEnd,
}

#[cfg(test)]
impl ReaperPassReport {
    /// The report itself, after a check that no step failed and the pass
    /// completed. Panics with the failures otherwise.
    pub(crate) fn expect_no_failed_step(self) -> Self {
        assert!(
            self.failures.is_empty() && self.end == PassEnd::Completed,
            "a step failed or the pass ended early: {:?}, {:?}",
            self.failures,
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

    /// Takes the outcome of `step`: its value on success. A failure is
    /// recorded and gives `None`, so the next step runs. A closed pool ends
    /// the pass.
    fn settle<T, E: Into<StepError>>(
        &mut self,
        step: RecoveryStep,
        result: Result<T, E>,
    ) -> Option<T> {
        match result {
            Ok(value) => {
                self.report.succeeded.push(step);
                Some(value)
            }
            Err(error) => {
                let error: StepError = error.into();
                match error.pool_is_closed() {
                    true => self.report.end = PassEnd::PoolClosed,
                    false => self.report.failures.push(RecoveryStepFailure {
                        step,
                        cause: error.to_string(),
                    }),
                }
                None
            }
        }
    }

    /// Takes the outcome of the four partition steps. A sub-step is failed
    /// when its own run failed or when a unit of it failed.
    fn settle_partition(
        &mut self,
        result: Result<MaintenancePassReport, HistoryError>,
    ) -> Option<MaintenancePassReport> {
        let report = match result {
            Ok(report) => report,
            Err(error) => {
                self.settle::<(), _>(RecoveryStep::PartitionCoverage, Err::<(), _>(error));
                return None;
            }
        };
        let sub_steps = [
            (
                PartitionSubStep::Coverage,
                RecoveryStep::PartitionCoverage,
                &report.coverage.failures,
            ),
            (
                PartitionSubStep::Close,
                RecoveryStep::PartitionClose,
                &report.close.failures,
            ),
            (
                PartitionSubStep::Drop,
                RecoveryStep::PartitionDrop,
                &report.drop.failures,
            ),
            (
                PartitionSubStep::Analyze,
                RecoveryStep::PartitionAnalyze,
                &report.analyze.failures,
            ),
        ];
        for (sub_step, step, units) in sub_steps {
            let own = report
                .failed_sub_steps
                .iter()
                .find(|failure| failure.sub_step == sub_step);
            match (own, units.first()) {
                (Some(failure), _) => self.report.failures.push(RecoveryStepFailure {
                    step,
                    cause: failure.cause.clone(),
                }),
                (None, Some(unit)) => self.report.failures.push(RecoveryStepFailure {
                    step,
                    cause: format!(
                        "{} of its units failed; the first, {:?}: {}",
                        units.len(),
                        unit.unit,
                        unit.cause
                    ),
                }),
                (None, None) => self.report.succeeded.push(step),
            }
        }
        Some(report)
    }
}

/// Runs the death declaration and the reap of the dead workers' entries.
async fn run_worker_steps(
    context: &ReaperPassContext<'_>,
    memory: &mut ReaperPassMemory,
    now: Instant,
    options: &ReaperPassOptions,
    run: &mut PassRun<'_>,
) {
    if run.may_run() {
        let declared = declare_stalled_workers_dead(
            context.main_pool,
            context.log,
            &mut memory.death_tracker,
            now,
            context.self_worker_id,
        )
        .await;
        if let Some(declared) = run.settle(RecoveryStep::DeclareDead, declared) {
            run.report.declared_dead = declared;
        }
    }
    if run.may_run() {
        let reaped = reap_unreaped_workers(
            context.main_pool,
            context.log,
            options.reap,
            Some(context.release_hook),
        )
        .await;
        if let Some(reaped) = run.settle(RecoveryStep::ReapDeadWorkers, reaped) {
            run.report.reaped = reaped;
        }
    }
}

/// Runs the lease expiry, deadline and arrival steps that `options` turns on,
/// in pass order.
async fn run_task_steps(
    main_pool: &CorePool,
    log: StatementLog,
    options: &ReaperPassOptions,
    run: &mut PassRun<'_>,
) {
    if options.run_lease_expiry && run.may_run() {
        let result = run_lease_expiry_pass(main_pool, log, options.lease_expiry_batch).await;
        if let Some(returned) = run.settle(RecoveryStep::LeaseExpiry, result) {
            run.report.lease_expired_returned = returned;
        }
    }
    if options.run_deadline_expiry && run.may_run() {
        let result = run_deadline_pass(main_pool, log, options.deadline_expiry_batch).await;
        run.report.deadline_pass = run.settle(RecoveryStep::TaskDeadlines, result);
    }
    if options.run_wake_up_deadline_pass && run.may_run() {
        let result =
            run_wake_up_deadline_pass(main_pool, log, options.wake_up_deadline_batch).await;
        run.report.wake_up_deadline_pass = run.settle(RecoveryStep::WakeUpDeadlines, result);
    }
    if options.run_arrival_pass && run.may_run() {
        let result = run_arrival_pass(main_pool, log, options.arrival_batch).await;
        run.report.arrival_pass = run.settle(RecoveryStep::TaskArrivals, result);
    }
    if options.run_workflow_arrival_pass && run.may_run() {
        let result =
            run_workflow_arrival_pass(main_pool, log, options.workflow_arrival_batch).await;
        run.report.workflow_arrival_pass = run.settle(RecoveryStep::WorkflowArrivals, result);
    }
}

/// Runs the run limit grow and idle key steps that `options` turns on.
async fn run_limit_steps(
    main_pool: &CorePool,
    log: StatementLog,
    options: &ReaperPassOptions,
    run: &mut PassRun<'_>,
) {
    if options.run_grow_pass && run.may_run() {
        let result = run_grow_pass(main_pool, log, options.grow_batch).await;
        run.report.grow_pass = run.settle(RecoveryStep::LimitGrow, result);
    }
    if options.run_idle_key_sweep && run.may_run() {
        let result = sweep_idle_limit_keys(main_pool, log, options.idle_key_sweep_batch).await;
        run.report.idle_keys_swept = run.settle(RecoveryStep::IdleLimitKeys, result);
    }
}

/// Runs the purge step when `options` turn it on and it is due on the
/// monotonic clock `now`, and records the pass in `memory`. The pass is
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
    if !options.run_purge || !memory.purge_cadence.is_due(now, options.purge_every) {
        return;
    }
    if !run.may_run() {
        return;
    }
    let result = run_purge_pass(session_pool, log, &options.purge).await;
    if let Some(report) = run.settle(RecoveryStep::Purge, result) {
        memory.record_purge_pass(now);
        run.report.purge = Some(report);
    }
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
        relay_inputs,
        ..
    } = *context;
    if options.run_partition_maintenance && run.may_run() {
        let result = run_partition_maintenance_pass(
            session_pool,
            log,
            &options.coverage,
            &options.close,
            &options.drop,
            &options.analyze,
        )
        .await;
        run.report.partition_maintenance = run.settle_partition(result);
    }
    if run.may_run() {
        let result =
            sweep_operational_tables(main_pool, log, options.operational_sweep_batch).await;
        if let Some(swept) = run.settle(RecoveryStep::OperationalSweeps, result) {
            run.report.operational_sweep = swept;
        }
    }
    if options.run_relay && run.may_run() {
        let result = relay_same_db_commands(
            main_pool,
            log,
            None,
            relay_inputs.codec,
            options.relay_batch,
        )
        .await;
        if let Some(report) = run.settle(RecoveryStep::Relay, result) {
            log_relay_failures(RelaySource::HorsiesDatabase, &report);
            run.report.relay = Some(report);
        }
    }
    if options.run_change_waiter_pass && run.may_run() {
        let result = run_change_waiter_pass(main_pool, log).await;
        run.report.change_waiter_pass = run.settle(RecoveryStep::ChangeWaiters, result);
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
/// 8. Operational table retention sweeps ([`sweep_operational_tables`])
/// 9. Bounded relay of the held caller commands of the horsies database
///    ([`relay_same_db_commands`]) when enabled
/// 10. One bounded change-waiter pass ([`run_change_waiter_pass`]) when enabled
/// 11. The pinned-leaf purge ([`run_purge_pass`]) when enabled and due, on
///     the session pool; the last step, after the close of step 7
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
    let lines = memory
        .failure_streaks
        .record_pass(&report.failures, &report.succeeded);
    log_failure_lines(&lines);
    report
}

/// Emits the structured attempt-scoped log event when recovery marks a stale
/// running attempt as failed.
pub(crate) fn log_stale_running_task_failed(task_id: Uuid, attempt: u32, trace_id: Option<Uuid>) {
    tracing::info!(
        target: STALE_RUNNING_PASS,
        %task_id,
        attempt,
        trace_id = trace_id.map(tracing::field::display),
        "stale RUNNING task marked FAILED",
    );
}

#[cfg(test)]
mod step_containment_tests;

#[cfg(test)]
mod dead_worker_releaser_tests {
    use super::*;
    use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
    use crate::catalog::{AttemptEndedBy, RunEndKind};
    use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
    use crate::test_support::sql;
    use crate::test_support::task_send_fixture::TaskSendFixture;

    #[tokio::test]
    async fn dead_worker_releaser_reaps_claimed_begun_retry_and_cancelling_entries() {
        let fx = TaskSendFixture::new().await;
        let releaser = TaskEndDeadWorkerReleaser::new(
            crate::broker::pools::open_pools_with_held_pump_for_test_url(fx.pool.url()),
        );
        for (id, code) in [
            (6101_i32, "TASK_CANCELLED"),
            (6102_i32, BuiltInCode::AttemptLostWithWorker.as_str()),
        ] {
            sql::query(
                "INSERT INTO horsies.horsies_error_codes (error_code_id, code) \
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
            "INSERT INTO horsies.horsies_workers ( \
                 worker_id, booted_at, alive_at, beat_count, pid, hostname, process_name, capabilities, \
                 schema_version \
             ) VALUES ( \
                 nextval('horsies.horsies_worker_id'), horsies.horsies_now(), horsies.horsies_now(), 1, 7777, \
                 'dead-host', 'dead-worker', E'\\\\x01'::bytea, 1 \
             ) RETURNING worker_id",
        )
        .fetch_one(&fx.pool)
        .await
        .unwrap();

        // Insert a retryable options row admitting ATTEMPT_LOST_WITH_WORKER.
        let retry_opts_json = r#"{"retry":{"Exponential":{"base_seconds":2,"max_attempts":3,"jitter_percent":0,"max_delay_seconds":60,"codes":["ATTEMPT_LOST_WITH_WORKER"]}}}"#;
        let retry_options_id: i32 = sql::query_scalar(
            "INSERT INTO horsies.horsies_task_options (options_id, options_digest, options) \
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
            "UPDATE horsies.horsies_task_runs SET options_id = $1 \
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
            "UPDATE horsies.horsies_attempt_queue \
             SET state = 2, worker_id = $2, \
                 claim_generation = nextval('horsies.horsies_claim_generation'), \
                 claimed_at = horsies.horsies_now(), lease_until = horsies.horsies_now() + interval '60 seconds', \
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
                "UPDATE horsies.horsies_attempt_queue \
                 SET state = 3, worker_id = $2, \
                     claim_generation = nextval('horsies.horsies_claim_generation'), \
                     claimed_at = horsies.horsies_now(), begun_at = horsies.horsies_now(), \
                     lease_until = horsies.horsies_now() + interval '60 seconds', claims = 1 \
                 WHERE task_run_id = $1",
            )
            .bind(id)
            .bind(dead_worker_id)
            .execute(&fx.pool)
            .await
            .unwrap();
        }

        sql::query(
            "UPDATE horsies.horsies_attempt_queue \
             SET state = 5, stop_cause = 3, worker_id = $2, \
                 claim_generation = nextval('horsies.horsies_claim_generation'), \
                 claimed_at = horsies.horsies_now(), begun_at = horsies.horsies_now(), \
                 stop_requested_at = horsies.horsies_now(), \
                 lease_until = horsies.horsies_now() + interval '60 seconds', claims = 1 \
             WHERE task_run_id = $1",
        )
        .bind(id_cancelling)
        .bind(dead_worker_id)
        .execute(&fx.pool)
        .await
        .unwrap();

        let mut memory = ReaperPassMemory::new(Duration::from_millis(50));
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
        assert!(p1.declared_dead.is_empty());

        // Pass 2 declares dead_worker_id dead and reaps ALL 4 entries via default TaskEndDeadWorkerReleaser!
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
        assert_eq!(p2.declared_dead.len(), 1);
        assert_eq!(p2.declared_dead[0].worker_id, dead_worker_id);
        assert_eq!(p2.reaped.total_reaped_workers(), 1);
        assert_eq!(p2.reaped.total_claimed_attempts_released(), 1);

        // 1. State-2 claimed returned to state = 1, worker_id = NULL.
        let (s_claimed, w_claimed): (i16, Option<i32>) = sql::query_as(
            "SELECT state, worker_id FROM horsies.horsies_attempt_queue WHERE task_run_id = $1",
        )
        .bind(id_claimed)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!((s_claimed, w_claimed), (1, None));

        // 2. State-3 terminal ended as Failed(Recovery, WorkerLost, ATTEMPT_LOST_WITH_WORKER).
        let (out_t, by_t, how_t, code_t): (i16, i16, i16, String) = sql::query_as(
            "SELECT e.outcome, e.ended_by, e.ended_how, c.code \
             FROM horsies.horsies_task_run_ends e \
             JOIN horsies.horsies_error_codes c ON c.error_code_id = e.error_code_id \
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
            "SELECT state, attempt, worker_id FROM horsies.horsies_attempt_queue WHERE task_run_id = $1",
        )
        .bind(id_begun_retry)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!((s_retry, att_retry, w_retry), (1, 2, None));

        // 4. State-5 cancelling ended as Cancelled(TaskRunCancel, TASK_CANCELLED) with zero retry.
        let (out_c, by_c, code_c): (i16, i16, String) = sql::query_as(
            "SELECT e.outcome, e.ended_by, c.code \
             FROM horsies.horsies_task_run_ends e \
             JOIN horsies.horsies_error_codes c ON c.error_code_id = e.error_code_id \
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

        // 5. Dead worker has reaped_at stamped!
        let reaped_at: Option<DateTime<Utc>> =
            sql::query_scalar("SELECT reaped_at FROM horsies.horsies_workers WHERE worker_id = $1")
                .bind(dead_worker_id)
                .fetch_one(&fx.pool)
                .await
                .unwrap();
        assert!(reaped_at.is_some());
    }

    #[tokio::test]
    async fn dead_worker_wake_up_reaping_holds_reaped_at_until_released_and_peer_claims_it() {
        use crate::broker::claims::{claim_wake_ups, ClaimWakeUpsRequest, WakeUpClaimRouteInput};
        use crate::broker::partition_maintenance::ensure_partition_coverage;
        use crate::broker::pools::core_pool_for_test_url;
        use crate::broker::registries::{
            register_worker, ClusterSettingsDeclaration, ExecutionMode, QueueDeclaration,
            RegistrationRequest, RetentionClassDeclaration, RetentionFamily, RetentionKind,
            WorkerIdentity, WorkflowDeclaration, WorkflowForm, WorkflowVersionBody,
            WorkflowVersionDeclaration, TEST_DURABLE_SEGMENT_STEPS,
        };
        use crate::broker::workflow_start::{
            prepare_workflow_start, start_workflow, PrepareWorkflowStartConfig, StartMode,
            WorkflowStartItem,
        };
        use crate::test_support::TestDatabase;
        use crate::workflow_engine::wake_up::{
            begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest,
        };

        let db = TestDatabase::create().await;
        let mut reg_client = crate::test_support::connect(db.url()).await;
        let rc = RetentionClassDeclaration {
            family: RetentionFamily::Workflow,
            kind: RetentionKind::Period { days: 14 },
        };
        let make_reg = |pid: i32, name: &str| RegistrationRequest {
            worker: WorkerIdentity {
                pid,
                hostname: "reap-wu-host".to_owned(),
                process_name: name.to_owned(),
                capabilities: vec![1],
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
                run_deadline: crate::broker::registries::WorkflowRunDeadline::NoDeadline,
                run_hooks: vec![],
                step_definitions: vec![],
                signals: vec![],
            }],
            code_schedules: vec![],
            cluster_settings: ClusterSettingsDeclaration {
                stored_value_limit: 8_388_608,
                cluster_cap: None,
                worker_snapshot_days: 7,
                incident_record_days: 30,
                request_record_days: 1,
                batches_at_once: 4,
                lock_entries_for_other_apps:
                    crate::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            },
        };

        let dead = register_worker(&mut reg_client, &make_reg(9101, "dead-wu-worker"))
            .await
            .unwrap();
        let peer = register_worker(&mut reg_client, &make_reg(9102, "peer-wu-worker"))
            .await
            .unwrap();

        let pool = Arc::new(core_pool_for_test_url(db.url()));
        let releaser = TaskEndDeadWorkerReleaser::new(
            crate::broker::pools::open_pools_with_held_pump_for_test_url(db.url()),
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
                "SELECT route_id FROM horsies.horsies_claim_routes \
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
                crate::broker::workflow_start::StartWorkflowItemOutcome::Started {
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
                worker_id: dead.worker_id,
                routes: vec![route],
                limit: 2,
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
                "SELECT sum(s.free) FROM horsies.horsies_queue_permit_stripes s \
                 JOIN horsies.horsies_queue_permit_pools p ON p.pool_id = s.pool_id \
                 WHERE p.kind = 1 AND p.queue_id = $1",
                &[&qid],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(free_before, 0);

        // Observe dead worker, then advance past death_span with max_entries_per_step = 1
        // so first reap pass releases ONLY 1 of 2 wake-ups and MUST keep reaped_at NULL!
        let mut memory = ReaperPassMemory::new(Duration::from_millis(50));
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
        assert_eq!(p2.declared_dead.len(), 1);
        assert_eq!(p2.reaped.workers[0].claimed_wake_ups_released, 1);
        assert!(
            p2.reaped.workers[0].reaped_at.is_none(),
            "reaped_at MUST remain NULL while dead worker still owns a state-2 wake-up"
        );

        // Second reap pass releases the remaining wake-up and stamps reaped_at!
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
            t0 + Duration::from_millis(200),
            &opts,
        )
        .await
        .expect_no_failed_step();
        assert_eq!(p3.reaped.workers[0].claimed_wake_ups_released, 1);
        assert!(p3.reaped.workers[0].reaped_at.is_some());

        // All permits returned, wake-up facts recorded with ended_how = 10, wake_up_state reset to 1.
        let free_after: i64 = db
            .client()
            .query_one(
                "SELECT sum(s.free) FROM horsies.horsies_queue_permit_stripes s \
                 JOIN horsies.horsies_queue_permit_pools p ON p.pool_id = s.pool_id \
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
                "SELECT count(*) FROM horsies.horsies_workflow_run_wake_ups \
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
                worker_id: peer.worker_id,
                routes: vec![route],
                limit: 2,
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
        use crate::core::history::enqueue::DeclaredRunLimit;

        let fx = TaskSendFixture::new().await;
        let releaser = TaskEndDeadWorkerReleaser::new(
            crate::broker::pools::open_pools_with_held_pump_for_test_url(fx.pool.url()),
        );
        let mut item = TaskSendItem::new("wait_reuse_task", fx.period_14d_class, b"w".to_vec());
        item.declared_run_limit = Some(DeclaredRunLimit::whole("wait_reuse"));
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
            let mut memory = ReaperPassMemory::new(Duration::from_secs(30));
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
            before.idle_keys_swept,
            Some(0),
            "the reuse delay holds the key"
        );
        fx.advance_clock(Duration::from_secs(65)).await;
        let after = turn(Instant::now()).await;
        assert_eq!(after.idle_keys_swept, Some(1));
        let keys: i64 = sql::query_scalar(
            "SELECT count(*) FROM horsies.horsies_run_limit_places WHERE run_limit_id = $1",
        )
        .bind(fx.ids.run_limits["wait_reuse"])
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(keys, 0, "the key's free places went with it");
    }

    async fn seed_stalled_worker_with_begun_attempt(fx: &TaskSendFixture) -> (i32, Uuid) {
        sql::query(
            "INSERT INTO horsies.horsies_error_codes (error_code_id, code) \
             VALUES ($1, $2) ON CONFLICT (code) DO NOTHING",
        )
        .bind(6199_i32)
        .bind(BuiltInCode::AttemptLostWithWorker.as_str())
        .execute(&fx.pool)
        .await
        .expect("seed error code");

        let worker_id: i32 = sql::query_scalar(
            "INSERT INTO horsies.horsies_workers ( \
                 worker_id, booted_at, alive_at, beat_count, pid, hostname, process_name, capabilities, \
                 schema_version \
             ) VALUES ( \
                 nextval('horsies.horsies_worker_id'), horsies.horsies_now(), horsies.horsies_now(), 1, 7788, \
                 'stalled-host', 'stalled-worker', E'\\\\x01'::bytea, 1 \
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
            "UPDATE horsies.horsies_attempt_queue \
             SET state = 3, worker_id = $2, \
                 claim_generation = nextval('horsies.horsies_claim_generation'), \
                 claimed_at = horsies.horsies_now(), begun_at = horsies.horsies_now(), \
                 lease_until = horsies.horsies_now() + interval '60 seconds', claims = 1 \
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
        let env = crate::db::ConnectionEnvironment::isolated();
        let settings = crate::db::parse_connection_url(url, &env).expect("url");
        let connect = crate::db::ConnectPlan::load(
            &settings,
            &env,
            &crate::db::DEFAULT_SOCKET_SETTINGS,
            crate::db::ConnectPurpose::Writes,
        )
        .expect("connect plan");
        CorePool::on_checkout_runtime(
            crate::db::PoolPlan {
                role: crate::db::PoolRole::WorkerProfile,
                sizing: crate::db::PoolSizing::new(
                    3,
                    crate::db::Reserve::KeepFree(crate::db::WORKER_RESERVED_CONNECTIONS),
                )
                .expect("sizing"),
                checkout_wait: Duration::from_millis(250),
                idle_ping: crate::db::IdlePing::Off,
                max_age: crate::db::ConnectionAge::Unlimited,
                protocol: crate::db::StatementProtocol::PreparedPerConnection,
            },
            Arc::new(connect),
        )
    }

    /// The reserved steps of a reaper pass (death declaration, dead-worker
    /// reaping including begun-attempt metadata lookup and end batch, and
    /// operational sweeps) complete on the pool's reserved connections while
    /// batch checkouts hold all non-reserved connections.
    #[tokio::test]
    async fn a_reaper_pass_completes_on_the_reserve_while_batch_checkouts_hold_the_pool() {
        let fx = TaskSendFixture::new().await;
        let (stalled_worker_id, task_run_id) = seed_stalled_worker_with_begun_attempt(&fx).await;
        let pool = reserved_reaper_test_pool(fx.pool.url());
        let releaser = TaskEndDeadWorkerReleaser::new(
            crate::broker::pools::open_pools_with_held_pump_for_test_url(fx.pool.url()),
        );
        let held_batch = pool
            .checkout_before(CheckoutClass::Batch, pool.worker_parent_work_deadline())
            .await
            .expect("hold the single batch connection");

        let options = ReaperPassOptions {
            run_lease_expiry: false,
            run_deadline_expiry: false,
            run_wake_up_deadline_pass: false,
            run_arrival_pass: false,
            run_workflow_arrival_pass: false,
            run_grow_pass: false,
            run_idle_key_sweep: false,
            run_partition_maintenance: false,
            run_relay: false,
            run_change_waiter_pass: false,
            run_purge: false,
            ..ReaperPassOptions::default()
        };
        let mut memory = ReaperPassMemory::new(Duration::from_secs(30));
        let stop = CancellationToken::new();
        let t0 = Instant::now();
        let ctx = ReaperPassContext {
            main_pool: &pool,
            session_pool: &pool,
            log: StatementLog::Off,
            self_worker_id: Some(fx.ids.worker_id),
            release_hook: &releaser,
            relay_inputs: ReaperRelayInputs { codec: None },
            stop: &stop,
        };

        let pass1 = run_reaper_pass(ctx, &mut memory, t0, &options)
            .await
            .expect_no_failed_step();
        assert!(pass1.declared_dead.is_empty());

        let pass2 = run_reaper_pass(ctx, &mut memory, t0 + Duration::from_secs(31), &options)
            .await
            .expect_no_failed_step();
        assert_eq!(pass2.declared_dead.len(), 1);
        assert_eq!(pass2.declared_dead[0].worker_id, stalled_worker_id);
        assert_eq!(pass2.reaped.workers.len(), 1);
        assert_eq!(pass2.reaped.workers[0].begun_attempts_handled, 1);
        assert!(pass2.reaped.workers[0].reaped_at.is_some());

        let live: i64 = sql::query_scalar(
            "SELECT count(*) FROM horsies.horsies_attempt_queue WHERE task_run_id = $1",
        )
        .bind(task_run_id)
        .fetch_one(&fx.pool)
        .await
        .expect("count live");
        assert_eq!(live, 0);

        drop(held_batch);
        pool.close();
    }
}
