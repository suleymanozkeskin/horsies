//! Worker recovery and reaper orchestration: two-read monotonic worker death
//! declaration, crash-resumable unreaped worker reaping, operational table
//! sweeps, partition maintenance integration, pass fencing, cluster-wide
//! reaper gate, and bounded failure logging.

use std::time::Instant;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{column, first_row, StatementLog};
use crate::broker::partition_maintenance::run_partition_maintenance_pass;
use crate::broker::BrokerError;
use crate::core::defaults::RELAY_BATCH;
use crate::core::history::commands::{AnalyzeOptions, CloseOptions, CoverageOptions, DropOptions};
use crate::core::history::errors::HistoryError;
use crate::core::history::outcomes::MaintenancePassReport;
use crate::db::{CheckoutClass, CorePool, ParameterType, TypedStatement};
use crate::log_targets::STALE_RUNNING_PASS;
use crate::worker::relay::{relay_same_db_commands, RelayError, RelayPassReport};

pub(crate) mod early_coverage;
pub(crate) mod failure_log;
pub(crate) mod fence;
pub(crate) mod gate;
pub(crate) mod maintenance_due;
pub mod owner_gone;

pub use owner_gone::{
    declare_stalled_workers_dead, reap_unreaped_workers, DeadWorkerBegunAttempt,
    DeadWorkerDeclared, DeadWorkerEntryReleaser, OwnerDeathTracker, ReapWorkersOptions,
    ReapWorkersReport, WorkerReapOutcome, DEFAULT_REAP_ENTRIES_PER_STEP, DEFAULT_REAP_WORKERS,
};

/// Default maximum rows deleted per operational table per sweep call.
pub const DEFAULT_OPERATIONAL_SWEEP_BATCH: i64 = 500;

static SWEEP_WORKER_STATES: TypedStatement = TypedStatement::new(
    "sweep_worker_states",
    "WITH settings AS ( \
         SELECT worker_snapshot_days FROM horsies_cluster_settings LIMIT 1 \
     ), \
     victim AS ( \
         SELECT ws.worker_id, ws.snapshot_at \
         FROM horsies_worker_states ws, settings s \
         WHERE ws.snapshot_at < horsies_now() - make_interval(days => s.worker_snapshot_days::integer) \
         ORDER BY ws.snapshot_at ASC \
         LIMIT $1 \
     ) \
     DELETE FROM horsies_worker_states ws \
     USING victim v \
     WHERE ws.worker_id = v.worker_id AND ws.snapshot_at = v.snapshot_at",
    &[ParameterType::Int8],
);

static SWEEP_CHILD_PROCESS_INCIDENTS: TypedStatement = TypedStatement::new(
    "sweep_child_process_incidents",
    "WITH settings AS ( \
         SELECT incident_record_days FROM horsies_cluster_settings LIMIT 1 \
     ), \
     victim AS ( \
         SELECT i.incident_id \
         FROM horsies_child_process_incidents i, settings s \
         WHERE i.at < horsies_now() - make_interval(days => s.incident_record_days::integer) \
         ORDER BY i.at ASC \
         LIMIT $1 \
     ) \
     DELETE FROM horsies_child_process_incidents i \
     USING victim v \
     WHERE i.incident_id = v.incident_id",
    &[ParameterType::Int8],
);

static SWEEP_CALLER_COMMANDS: TypedStatement = TypedStatement::new(
    "sweep_caller_commands",
    "WITH settings AS ( \
         SELECT horsies_now() - make_interval(days => request_record_days::integer) AS cutoff \
         FROM horsies_cluster_settings \
         LIMIT 1 \
     ), \
     victim AS ( \
         SELECT c.command_id \
         FROM horsies_caller_commands c, settings s \
         WHERE c.applied_at IS NOT NULL AND c.applied_at < s.cutoff \
         ORDER BY c.applied_at ASC \
         LIMIT $1 \
     ), \
     deleted AS ( \
         DELETE FROM horsies_caller_commands c \
         USING victim v \
         WHERE c.command_id = v.command_id \
         RETURNING c.command_id \
     ), \
     marked AS ( \
         INSERT INTO horsies_sweep_marks (record_kind, deleted_below) \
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
         SELECT horsies_now() - make_interval(days => request_record_days::integer) AS cutoff \
         FROM horsies_cluster_settings \
         LIMIT 1 \
     ), \
     victim AS ( \
         SELECT o.command_id \
         FROM horsies_operator_commands o, settings s \
         WHERE o.applied_at < s.cutoff \
         ORDER BY o.applied_at ASC \
         LIMIT $1 \
     ), \
     deleted AS ( \
         DELETE FROM horsies_operator_commands o \
         USING victim v \
         WHERE o.command_id = v.command_id \
         RETURNING o.command_id \
     ), \
     marked AS ( \
         INSERT INTO horsies_sweep_marks (record_kind, deleted_below) \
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
         FROM horsies_schedule_fire_refusals r \
         WHERE r.refused_at < horsies_now() - interval '30 days' \
         ORDER BY r.refused_at ASC \
         LIMIT $1 \
     ) \
     DELETE FROM horsies_schedule_fire_refusals r \
     USING victim v \
     WHERE r.schedule_name_id = v.schedule_name_id AND r.fire_time = v.fire_time",
    &[ParameterType::Int8],
);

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

/// Prunes bounded batches from all five unpartitioned operational tables:
///
/// - `horsies_worker_states` (`worker_snapshot_days` from `horsies_cluster_settings`)
/// - `horsies_child_process_incidents` (`incident_record_days`)
/// - `horsies_caller_commands` (`request_record_days`, atomically raising
///   `horsies_sweep_marks` for `record_kind = 1`)
/// - `horsies_operator_commands` (`request_record_days`, atomically raising
///   `horsies_sweep_marks` for `record_kind = 2`)
/// - `horsies_schedule_fire_refusals` (fixed 30-day window)
///
/// Each statement reads its retention window directly from
/// `horsies_cluster_settings`.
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
    pub run_partition_maintenance: bool,
    pub run_same_db_relay: bool,
    pub relay_batch: usize,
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
            run_partition_maintenance: true,
            run_same_db_relay: true,
            relay_batch: RELAY_BATCH,
            coverage: CoverageOptions::default(),
            close: CloseOptions::default(),
            drop: DropOptions::default(),
            analyze: AnalyzeOptions::default(),
        }
    }
}

/// Combined outcome of [`run_reaper_pass`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReaperPassReport {
    pub declared_dead: Vec<DeadWorkerDeclared>,
    pub reaped: ReapWorkersReport,
    pub partition_maintenance: Option<MaintenancePassReport>,
    pub operational_sweep: OperationalSweepReport,
    pub relay: Option<RelayPassReport>,
}

/// Errors produced by [`run_reaper_pass`].
#[derive(Debug, thiserror::Error)]
pub enum ReaperPassError {
    #[error("reaper database step failed: {0}")]
    Broker(#[from] BrokerError),
    #[error("reaper partition maintenance failed: {0}")]
    History(#[from] HistoryError),
    #[error("reaper relay pass failed: {0}")]
    Relay(#[from] RelayError),
}

/// Executes one complete reaper pass combining:
/// 1. Two-read monotonic worker death declaration ([`declare_stalled_workers_dead`])
/// 2. Crash-resumable unreaped worker reaping ([`reap_unreaped_workers`])
/// 3. Partition maintenance (`run_partition_maintenance_pass`) when enabled
/// 4. Operational table retention sweeps ([`sweep_operational_tables`])
/// 5. Bounded same-DB held caller-command relay ([`relay_same_db_commands`]) when enabled
#[allow(clippy::too_many_arguments)]
pub async fn run_reaper_pass(
    main_pool: &CorePool,
    session_pool: &CorePool,
    log: StatementLog,
    tracker: &mut OwnerDeathTracker,
    now: Instant,
    self_worker_id: Option<i32>,
    options: &ReaperPassOptions,
    release_hook: Option<&dyn DeadWorkerEntryReleaser>,
) -> Result<ReaperPassReport, ReaperPassError> {
    let declared_dead =
        declare_stalled_workers_dead(main_pool, log, tracker, now, self_worker_id).await?;
    let reaped = reap_unreaped_workers(main_pool, log, options.reap, release_hook).await?;
    let partition_maintenance = if options.run_partition_maintenance {
        Some(
            run_partition_maintenance_pass(
                session_pool,
                log,
                &options.coverage,
                &options.close,
                &options.drop,
                &options.analyze,
            )
            .await?,
        )
    } else {
        None
    };
    let operational_sweep =
        sweep_operational_tables(main_pool, log, options.operational_sweep_batch).await?;
    let relay = if options.run_same_db_relay {
        Some(relay_same_db_commands(main_pool, log, None, options.relay_batch).await?)
    } else {
        None
    };

    Ok(ReaperPassReport {
        declared_dead,
        reaped,
        partition_maintenance,
        operational_sweep,
        relay,
    })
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
