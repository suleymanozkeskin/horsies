//! Non-blocking range close (`pg_try_advisory_xact_lock`) and concurrent
//! expired-range / expired-feed-leaf detach and drop.
//!
//! - Close pass (`close_eligible_ranges`):
//!   Queries `perennial_partition_ranges` in `state IN (1, 5)` whose `upper_id`
//!   plus `max_id_skew` (5 minutes) has passed. For each range in its own
//!   `READ COMMITTED` transaction, tries `pg_try_advisory_xact_lock(1213354825,
//!   range_id)` with zero wait. On `false`, returns [`RangeCloseOutcome::Busy`]
//!   immediately without queueing an exclusive request. On `true`, runs all
//!   live-work probes and the `state = 2, closed_at = perennial_clock_timestamp()`
//!   update in one single SQL statement (one post-lock snapshot).
//! - Drop pass (`drop_expired_ranges` / `drop_expired_feed_leaves`):
//!   Finalizes `state = 3` fact ranges (and `state = 2` feed leaves) first via
//!   `DETACH PARTITION ... FINALIZE` when `pg_inherits.inhdetachpending` is set.
//!   For closed expired fact ranges (`closed_at <= perennial_retention_cutoff(period)`),
//!   moves `state 2 -> 3`, re-probes live work, detaches each leaf with
//!   `DETACH PARTITION ... CONCURRENTLY` under a session `lock_timeout` and
//!   `statement_timeout` (yielding `DetachDeferred` on SQLSTATE `55P03` or
//!   `57014` while leaving `inhdetachpending = true` for the next pass),
//!   re-probes live work after detach, drops all leaves, and transitions the
//!   permanent catalog row to `state = 4` with
//!   `dropped_at = perennial_clock_timestamp()`.

use std::time::Duration;

use tokio_postgres::error::SqlState;
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    column, execute_in, first_row, one_row, query_in, query_unnamed_in, read_on, run_ddl_in,
    run_ddl_on, StatementLog,
};
use crate::history::commands::{CloseOptions, DropOptions};
use crate::history::ddl::classes::{built_identifier, class_partition_name};
use crate::history::ddl::runtime_names::{feed_leaf_name, period_leaf_name};
use crate::history::errors::HistoryError;
use crate::history::names::{
    fact_tables_for_family, run_rows_table, FEED_EVENTS, WORKFLOW_RUNS_TABLE,
};
use crate::history::outcomes::{
    contain_unit, ClosePassReport, DropPassReport, FeedLeafDropOutcome, FeedLeavesDropped,
    PartitionUnit, RangeCloseOutcome, RangeDropOutcome,
};
use crate::history::partitions::call_ranges::RunOfCall;
use crate::history::partitions::catalog::{
    checkout_maintenance, family_of_class, feed_counter_exists, inspect_leaf_attachment_on,
    pending_detach_leaves_of_parent_on, relation_exists_in, unnamed_column, LeafAttachState,
};
use crate::history::partitions::ddl_lock::{
    release_ddl_session_lock_on, try_ddl_session_lock_on, DdlLockAnswer,
};
use crate::history::partitions::session_timeouts::{
    reset_session_timeouts_on, set_session_timeouts_on, StatementTimeouts,
};
use crate::history::periods::{first_day_of_range, sql_days};
use crate::history::retention_clock::count_time_of_retention;
use perennial_core_db::db::{
    CorePool, IsolationLevel, ParameterType, PartitionDdl, PartitionDdlBound, PooledConnection,
    SqlIdentifier, StatementFailure, TypedStatement, WorkDeadline, PERENNIAL_SCHEMA,
    WORST_END_AFTER_DEADLINE,
};
use perennial_core_model::core::declarations::RetentionFamily;
use perennial_core_model::core::defaults::LOCK_NS_ID_RANGE;

/// Default upper bound on feed drop decision calls per pass when the caller
/// specifies no explicit cap.
const DEFAULT_MAX_FEED_LEAVES_PER_PASS: usize = 64;

static CLOSE_CANDIDATES: TypedStatement = TypedStatement::new(
    "partition_close_candidates",
    "SELECT r.range_id, r.retention_class_id, r.lower_id, r.upper_id, c.family \
     FROM perennial.perennial_partition_ranges r \
     JOIN perennial.perennial_retention_classes c ON c.retention_class_id = r.retention_class_id \
     WHERE r.state IN (1, 5) \
       AND perennial.perennial_uuid_time(r.upper_id) + make_interval(secs => $1::double precision) <= perennial.perennial_now() \
     ORDER BY r.range_id",
    &[ParameterType::Float8],
);

static TRY_ID_RANGE_LOCK: TypedStatement = TypedStatement::new(
    "partition_try_id_range_lock",
    "SELECT pg_try_advisory_xact_lock($1::integer, $2::integer) AS got",
    &[ParameterType::Int4, ParameterType::Int4],
);

static CLOSE_TASK_RANGE_ONE_STMT: TypedStatement = TypedStatement::new(
    "partition_close_task_range",
    "WITH live AS ( \
         SELECT EXISTS ( \
             SELECT 1 FROM perennial.perennial_attempt_queue \
             WHERE task_run_id >= $1 AND task_run_id < $2 AND retention_class_id = $3 \
         ) AS attempts \
     ), \
     closed AS ( \
         UPDATE perennial.perennial_partition_ranges p \
         SET state = 2, closed_at = perennial.perennial_clock_timestamp() \
         FROM live \
         WHERE p.range_id = $4 AND p.state IN (1, 5) AND NOT live.attempts \
         RETURNING p.range_id \
     ) \
     SELECT live.attempts AS has_live, \
            EXISTS (SELECT 1 FROM closed) AS did_close \
     FROM live",
    &[
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int4,
    ],
);

static CLOSE_WORKFLOW_RANGE_FALLBACK: TypedStatement = TypedStatement::new(
    "partition_close_workflow_range_fallback",
    "WITH live AS ( \
         SELECT EXISTS ( \
             SELECT 1 FROM perennial.perennial_attempt_queue \
             WHERE task_run_id >= $1 AND task_run_id < $2 AND retention_class_id = $3 \
         ) AS attempts, \
         EXISTS ( \
             SELECT 1 FROM perennial.perennial_wake_up_queue \
             WHERE workflow_run_id >= $1 AND workflow_run_id < $2 AND retention_class_id = $3 \
         ) AS wake_ups, \
         EXISTS ( \
             SELECT 1 FROM perennial.perennial_workflow_runs \
             WHERE id >= $1 AND id < $2 AND retention_class_id = $3 AND ended_at IS NULL \
         ) AS open_runs \
     ), \
     closed AS ( \
         UPDATE perennial.perennial_partition_ranges p \
         SET state = 2, closed_at = perennial.perennial_clock_timestamp() \
         FROM live \
         WHERE p.range_id = $4 \
           AND p.state IN (1, 5) \
           AND NOT live.attempts \
           AND NOT live.wake_ups \
           AND NOT live.open_runs \
         RETURNING p.range_id \
     ) \
     SELECT (live.attempts OR live.wake_ups OR live.open_runs) AS has_live, \
            EXISTS (SELECT 1 FROM closed) AS did_close \
     FROM live",
    &[
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int4,
    ],
);

static DROP_CANDIDATES: TypedStatement = TypedStatement::new(
    "partition_drop_candidates",
    concat!(
        "SELECT r.range_id, r.retention_class_id, r.lower_id, r.upper_id, r.state, c.family \
         FROM perennial.perennial_partition_ranges r \
         JOIN perennial.perennial_retention_classes c ON c.retention_class_id = r.retention_class_id \
         WHERE r.state = 3 \
            OR (r.state = 2 \
                AND c.kind = 1 \
                AND r.closed_at <= perennial.perennial_retention_cutoff(",
        sql_days!("c.period_days"),
        ")) \
         ORDER BY (r.state = 3) DESC, r.range_id ASC",
    ),
    &[],
);

static MARK_RANGE_DETACHING: TypedStatement = TypedStatement::new(
    "partition_mark_range_detaching",
    "UPDATE perennial.perennial_partition_ranges \
     SET state = 3, \
         run_rows_lost_at = CASE WHEN purged_at IS NULL AND to_regclass($2) IS NULL \
                                 THEN perennial.perennial_clock_timestamp() \
                                 ELSE run_rows_lost_at END \
     WHERE range_id = $1 AND state = 2",
    &[ParameterType::Int4, ParameterType::Text],
);

static REVERT_RANGE_OPEN: TypedStatement = TypedStatement::new(
    "partition_revert_range_open",
    "UPDATE perennial.perennial_partition_ranges \
     SET state = CASE WHEN purged_at IS NULL THEN 1 ELSE 5 END, \
         closed_at = NULL \
     WHERE range_id = $1 AND state = 3",
    &[ParameterType::Int4],
);

static MARK_RANGE_DROPPED: TypedStatement = TypedStatement::new(
    "partition_mark_range_dropped",
    "UPDATE perennial.perennial_partition_ranges \
     SET state = 4, dropped_at = perennial.perennial_clock_timestamp() \
     WHERE range_id = $1 AND state = 3",
    &[ParameterType::Int4],
);

static PROBE_LIVE_TASK_RANGE: TypedStatement = TypedStatement::new(
    "partition_probe_live_task_range",
    "SELECT EXISTS ( \
         SELECT 1 FROM perennial.perennial_attempt_queue \
         WHERE task_run_id >= $1 AND task_run_id < $2 AND retention_class_id = $3 \
     ) AS has_live",
    &[
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Int2,
    ],
);

static PROBE_LIVE_WORKFLOW_QUEUES: TypedStatement = TypedStatement::new(
    "partition_probe_live_workflow_queues",
    "SELECT ( \
         EXISTS ( \
             SELECT 1 FROM perennial.perennial_attempt_queue \
             WHERE task_run_id >= $1 AND task_run_id < $2 AND retention_class_id = $3 \
         ) OR EXISTS ( \
             SELECT 1 FROM perennial.perennial_wake_up_queue \
             WHERE workflow_run_id >= $1 AND workflow_run_id < $2 AND retention_class_id = $3 \
         ) \
     ) AS has_live",
    &[
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Int2,
    ],
);

static LIST_DETACHING_FEED_LEAVES: TypedStatement = TypedStatement::new(
    "partition_list_detaching_feed_leaves",
    "SELECT lower_position, upper_position \
     FROM perennial.perennial_feed_leaves \
     WHERE state = 2 \
     ORDER BY lower_position",
    &[],
);

static FEED_DROP_DECISION: TypedStatement = TypedStatement::new(
    "partition_feed_drop_decision",
    "SELECT perennial.perennial_feed_drop_decision(make_interval(secs => $1::double precision)) AS lower_position",
    &[ParameterType::Float8],
);

static MARK_FEED_LEAF_DROPPED: TypedStatement = TypedStatement::new(
    "partition_mark_feed_leaf_dropped",
    "UPDATE perennial.perennial_feed_leaves \
     SET state = 3, dropped_at = perennial.perennial_clock_timestamp() \
     WHERE lower_position = $1 AND state = 2",
    &[ParameterType::Int8],
);

struct CloseCandidate {
    range_id: i32,
    retention_class_id: i16,
    lower_id: Uuid,
    upper_id: Uuid,
    family: RetentionFamily,
}

/// Which of the eligible ranges a close pass closes.
#[derive(Debug, Clone, Copy)]
pub enum RangesToClose<'a> {
    Each,
    /// The ranges that hold one of `runs` and none of `runs_to_come`.
    WithOneOf {
        runs: &'a [RunOfCall],
        runs_to_come: &'a [RunOfCall],
    },
}

impl RangesToClose<'_> {
    /// Whether `range` is one of these ranges. Pure.
    fn has(self, range: &CloseCandidate) -> bool {
        let is_in_range = |run: &RunOfCall| {
            run.retention_class_id == range.retention_class_id
                && range.lower_id <= run.run_id
                && run.run_id < range.upper_id
        };
        match self {
            Self::Each => true,
            Self::WithOneOf { runs, runs_to_come } => {
                runs.iter().any(is_in_range) && !runs_to_come.iter().any(is_in_range)
            }
        }
    }
}

struct DropCandidate {
    range_id: i32,
    retention_class_id: i16,
    lower_id: Uuid,
    upper_id: Uuid,
    state: i16,
    family: RetentionFamily,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DetachStepOutcome {
    Detached,
    Deferred,
}

/// Closes eligible open (`state = 1`) and pinned (`state = 5`) ranges past
/// `upper_id + max_id_skew` whose non-blocking tried advisory lock succeeds
/// and whose single post-lock probe finds no live work.
pub async fn close_eligible_ranges(
    pool: &CorePool,
    log: StatementLog,
    options: &CloseOptions,
) -> Result<ClosePassReport, HistoryError> {
    close_ranges(pool, log, options, RangesToClose::Each).await
}

/// [`close_eligible_ranges`] over the ranges `which` alone.
pub async fn close_ranges(
    pool: &CorePool,
    log: StatementLog,
    options: &CloseOptions,
    which: RangesToClose<'_>,
) -> Result<ClosePassReport, HistoryError> {
    let deadline = pool.worker_parent_work_deadline();
    let skew_secs = options.max_id_skew.as_secs_f64();
    let mut conn = checkout_maintenance(pool, CLOSE_CANDIDATES.name(), deadline).await?;
    let bound = CLOSE_CANDIDATES.bind().value(&skew_secs).finish();
    let rows = read_on(&mut conn, log, &bound, deadline).await?;
    drop(conn);

    let mut candidates = Vec::with_capacity(rows.len());
    for row in &rows {
        let range_id: i32 = column(row, &CLOSE_CANDIDATES, "range_id")?;
        let retention_class_id: i16 = column(row, &CLOSE_CANDIDATES, "retention_class_id")?;
        let lower_id: Uuid = column(row, &CLOSE_CANDIDATES, "lower_id")?;
        let upper_id: Uuid = column(row, &CLOSE_CANDIDATES, "upper_id")?;
        let family = family_of_class(row, &CLOSE_CANDIDATES, retention_class_id)?;
        candidates.push(CloseCandidate {
            range_id,
            retention_class_id,
            lower_id,
            upper_id,
            family,
        });
    }
    candidates.retain(|range| which.has(range));
    if let Some(limit) = options.max_ranges_per_pass {
        candidates.truncate(limit);
    }

    let mut report = ClosePassReport {
        candidates_checked: candidates.len(),
        outcomes: Vec::with_capacity(candidates.len()),
        failures: Vec::new(),
    };

    for candidate in candidates {
        let closed = close_one_range(pool, log, &candidate).await;
        let unit = PartitionUnit::Range {
            range_id: candidate.range_id,
            retention_class_id: candidate.retention_class_id,
        };
        if let Some(outcome) = contain_unit(&mut report.failures, unit, closed)? {
            report.outcomes.push(outcome);
        }
    }

    Ok(report)
}

async fn close_one_range(
    pool: &CorePool,
    log: StatementLog,
    candidate: &CloseCandidate,
) -> Result<RangeCloseOutcome, HistoryError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, TRY_ID_RANGE_LOCK.name(), deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;

    let lock_ns = LOCK_NS_ID_RANGE;
    let lock_bound = TRY_ID_RANGE_LOCK
        .bind()
        .value(&lock_ns)
        .value(&candidate.range_id)
        .finish();
    let lock_rows = query_in(&mut tx, log, &lock_bound, deadline).await?;
    let lock_row = one_row(lock_rows, &TRY_ID_RANGE_LOCK)?;
    let got: bool = column(&lock_row, &TRY_ID_RANGE_LOCK, "got")?;

    if !got {
        let _rolled = tx.rollback(deadline).await;
        return Ok(RangeCloseOutcome::Busy {
            range_id: candidate.range_id,
            retention_class_id: candidate.retention_class_id,
        });
    }

    let (has_live, did_close) = match candidate.family {
        RetentionFamily::Task => {
            let bound = CLOSE_TASK_RANGE_ONE_STMT
                .bind()
                .value(&candidate.lower_id)
                .value(&candidate.upper_id)
                .value(&candidate.retention_class_id)
                .value(&candidate.range_id)
                .finish();
            let rows = query_in(&mut tx, log, &bound, deadline).await?;
            let row = one_row(rows, &CLOSE_TASK_RANGE_ONE_STMT)?;
            let has_live: bool = column(&row, &CLOSE_TASK_RANGE_ONE_STMT, "has_live")?;
            let did_close: bool = column(&row, &CLOSE_TASK_RANGE_ONE_STMT, "did_close")?;
            (has_live, did_close)
        }
        RetentionFamily::Workflow => {
            let range = format!("id range {}", candidate.range_id);
            let lower_date = first_day_of_range(&range, candidate.lower_id)?;
            let wf_leaf = period_leaf_name(
                WORKFLOW_RUNS_TABLE,
                candidate.retention_class_id,
                lower_date,
            )?;
            let leaf_exists = relation_exists_in(&mut tx, log, wf_leaf.as_str(), deadline).await?;
            if leaf_exists {
                let sql = format!(
                    "WITH live AS ( \
                         SELECT EXISTS ( \
                             SELECT 1 FROM perennial.perennial_attempt_queue \
                             WHERE task_run_id >= $1 AND task_run_id < $2 AND retention_class_id = $3 \
                         ) AS attempts, \
                         EXISTS ( \
                             SELECT 1 FROM perennial.perennial_wake_up_queue \
                             WHERE workflow_run_id >= $1 AND workflow_run_id < $2 AND retention_class_id = $3 \
                         ) AS wake_ups, \
                         EXISTS ( \
                             SELECT 1 FROM perennial.{wf_leaf} WHERE ended_at IS NULL \
                         ) AS open_runs \
                     ), \
                     closed AS ( \
                         UPDATE perennial.perennial_partition_ranges p \
                         SET state = 2, closed_at = perennial.perennial_clock_timestamp() \
                         FROM live \
                         WHERE p.range_id = $4 \
                           AND p.state IN (1, 5) \
                           AND NOT live.attempts \
                           AND NOT live.wake_ups \
                           AND NOT live.open_runs \
                         RETURNING p.range_id \
                     ) \
                     SELECT (live.attempts OR live.wake_ups OR live.open_runs) AS has_live, \
                            EXISTS (SELECT 1 FROM closed) AS did_close \
                     FROM live"
                );
                let stmt_name = "partition_close_workflow_range_leaf";
                let rows = query_unnamed_in(
                    &mut tx,
                    log,
                    stmt_name,
                    &sql,
                    &[
                        ParameterType::Uuid,
                        ParameterType::Uuid,
                        ParameterType::Int2,
                        ParameterType::Int4,
                    ],
                    &[
                        &candidate.lower_id,
                        &candidate.upper_id,
                        &candidate.retention_class_id,
                        &candidate.range_id,
                    ],
                    deadline,
                )
                .await?;
                let row = first_row(rows).ok_or_else(|| {
                    ContractBreach::impossible(
                        format!("the close of {range}"),
                        "it answered no row",
                    )
                })?;
                let has_live: bool = unnamed_column(&row, stmt_name, "has_live")?;
                let did_close: bool = unnamed_column(&row, stmt_name, "did_close")?;
                (has_live, did_close)
            } else {
                let bound = CLOSE_WORKFLOW_RANGE_FALLBACK
                    .bind()
                    .value(&candidate.lower_id)
                    .value(&candidate.upper_id)
                    .value(&candidate.retention_class_id)
                    .value(&candidate.range_id)
                    .finish();
                let rows = query_in(&mut tx, log, &bound, deadline).await?;
                let row = one_row(rows, &CLOSE_WORKFLOW_RANGE_FALLBACK)?;
                let has_live: bool = column(&row, &CLOSE_WORKFLOW_RANGE_FALLBACK, "has_live")?;
                let did_close: bool = column(&row, &CLOSE_WORKFLOW_RANGE_FALLBACK, "did_close")?;
                (has_live, did_close)
            }
        }
    };

    tx.commit(deadline).await?;

    if did_close {
        Ok(RangeCloseOutcome::Closed {
            range_id: candidate.range_id,
            retention_class_id: candidate.retention_class_id,
        })
    } else if has_live {
        Ok(RangeCloseOutcome::LiveWorkRemaining {
            range_id: candidate.range_id,
            retention_class_id: candidate.retention_class_id,
        })
    } else {
        Ok(RangeCloseOutcome::AlreadyNotOpen {
            range_id: candidate.range_id,
            retention_class_id: candidate.retention_class_id,
        })
    }
}

/// Refuses a detach that waits for its lock with no bound: PostgreSQL reads a
/// `lock_timeout` of zero as none. Pure.
fn refuse_an_unbounded_detach(options: &DropOptions) -> Result<(), ContractBreach> {
    match options.detach_lock_timeout_micros {
        0 => Err(ContractBreach::impossible(
            "the lock wait of a partition detach",
            "it is zero, which PostgreSQL reads as no bound",
        )),
        _bounded => Ok(()),
    }
}

/// Drops expired closed fact ranges (`state 2 -> 3 -> 4`), finalizes any
/// pending `state = 3` detaches first, and drops expired feed leaves. It first
/// writes the clock of retention ([`count_time_of_retention`]), from which the
/// server computes each cutoff.
pub async fn drop_expired_ranges(
    pool: &CorePool,
    log: StatementLog,
    options: &DropOptions,
) -> Result<DropPassReport, HistoryError> {
    refuse_an_unbounded_detach(options)?;

    count_time_of_retention(pool, log, options.feed_keep).await?;
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, DROP_CANDIDATES.name(), deadline).await?;
    let rows = read_on(&mut conn, log, &DROP_CANDIDATES.bind().finish(), deadline).await?;
    drop(conn);

    let mut candidates = Vec::with_capacity(rows.len());
    for row in &rows {
        let range_id: i32 = column(row, &DROP_CANDIDATES, "range_id")?;
        let retention_class_id: i16 = column(row, &DROP_CANDIDATES, "retention_class_id")?;
        let lower_id: Uuid = column(row, &DROP_CANDIDATES, "lower_id")?;
        let upper_id: Uuid = column(row, &DROP_CANDIDATES, "upper_id")?;
        let state: i16 = column(row, &DROP_CANDIDATES, "state")?;
        let family = family_of_class(row, &DROP_CANDIDATES, retention_class_id)?;
        candidates.push(DropCandidate {
            range_id,
            retention_class_id,
            lower_id,
            upper_id,
            state,
            family,
        });
    }
    if let Some(limit) = options.max_ranges_per_pass {
        candidates.truncate(limit);
    }

    let mut report = DropPassReport::default();

    for candidate in candidates {
        let dropped = drop_one_fact_range(pool, log, &candidate, options).await;
        let unit = PartitionUnit::Range {
            range_id: candidate.range_id,
            retention_class_id: candidate.retention_class_id,
        };
        if let Some(Some(outcome)) = contain_unit(&mut report.failures, unit, dropped)? {
            report.fact_outcomes.push(outcome);
        }
    }

    let feed_leaves = drop_expired_feed_leaves(pool, log, options).await;
    let feed_unit = PartitionUnit::FeedLeaves;
    if let Some(feed) = contain_unit(&mut report.failures, feed_unit, feed_leaves)? {
        report.feed_outcomes = feed.outcomes;
        report.failures.extend(feed.failures);
    }

    Ok(report)
}

/// What the first step of a range drop did.
enum DetachingStart {
    /// The range is in `state = 3` and holds no live work: the leaves may
    /// detach.
    Started,
    /// The range left `state = 2` before this pass: nothing to do.
    NotClosedAnymore,
    /// A probe found live work after the transition; the range was reopened.
    ReopenedDueToLiveWork,
    /// Another session holds the id range lock (a purge batch of the range,
    /// or another drop); this pass wrote nothing.
    HeldByAnotherWorker,
}

/// What the detach of every leaf of a range did.
enum LeavesDetached {
    /// Every leaf is detached; `leaves_finalized` of them by a finalize.
    All {
        leaves_finalized: usize,
        detached_leaves: Vec<(SqlIdentifier, SqlIdentifier)>,
    },
    /// A detach timed out on its lock; the leaf stays detach-pending.
    Deferred { pending_leaf: String },
    /// Another session holds the DDL lock of this leaf.
    HeldByAnotherWorker,
}

async fn drop_one_fact_range(
    pool: &CorePool,
    log: StatementLog,
    candidate: &DropCandidate,
    options: &DropOptions,
) -> Result<Option<RangeDropOutcome>, HistoryError> {
    let lower_date = first_day_of_range(
        &format!("id range {}", candidate.range_id),
        candidate.lower_id,
    )?;
    let held_by_another_worker = Some(RangeDropOutcome::HeldByAnotherWorker {
        range_id: candidate.range_id,
        retention_class_id: candidate.retention_class_id,
    });
    let reopened = Some(RangeDropOutcome::ReopenedDueToLiveWork {
        range_id: candidate.range_id,
        retention_class_id: candidate.retention_class_id,
    });

    if candidate.state == 2 {
        match start_detaching(pool, log, candidate, lower_date).await? {
            DetachingStart::Started => {}
            DetachingStart::NotClosedAnymore => return Ok(None),
            DetachingStart::ReopenedDueToLiveWork => return Ok(reopened),
            DetachingStart::HeldByAnotherWorker => return Ok(held_by_another_worker),
        }
    }

    let (leaves_finalized, detached_leaves) =
        match detach_leaves(pool, log, candidate, lower_date, options).await? {
            LeavesDetached::All {
                leaves_finalized,
                detached_leaves,
            } => (leaves_finalized, detached_leaves),
            LeavesDetached::Deferred { pending_leaf } => {
                return Ok(Some(RangeDropOutcome::DetachDeferred {
                    range_id: candidate.range_id,
                    retention_class_id: candidate.retention_class_id,
                    pending_leaf,
                }));
            }
            LeavesDetached::HeldByAnotherWorker => return Ok(held_by_another_worker),
        };

    // Post-detach safety probe. If live work is unexpectedly present,
    // re-attach the detached leaves and reopen the range.
    if has_live_work_in_range(pool, log, candidate, lower_date).await? {
        reattach_leaves_and_reopen(pool, log, candidate, &detached_leaves).await?;
        return Ok(reopened);
    }

    let leaves_dropped = drop_detached_leaves(pool, log, candidate, detached_leaves).await?;
    let outcome = match leaves_finalized {
        0 => RangeDropOutcome::Dropped {
            range_id: candidate.range_id,
            retention_class_id: candidate.retention_class_id,
            leaves_dropped,
        },
        leaves_finalized => RangeDropOutcome::FinalizedAndDropped {
            range_id: candidate.range_id,
            retention_class_id: candidate.retention_class_id,
            leaves_finalized,
            leaves_dropped,
        },
    };
    Ok(Some(outcome))
}

/// Moves a closed range to `state = 3` under the tried id range lock (which
/// a purge batch of the range holds too), then probes live work again. A leaf of the
/// run rows that is missing before the drop is recorded with the state: retention
/// did not drop it.
async fn start_detaching(
    pool: &CorePool,
    log: StatementLog,
    candidate: &DropCandidate,
    lower_date: chrono::NaiveDate,
) -> Result<DetachingStart, HistoryError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, MARK_RANGE_DETACHING.name(), deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    if !try_id_range_lock_in(&mut tx, log, candidate.range_id, deadline).await? {
        let _rolled = tx.rollback(deadline).await;
        return Ok(DetachingStart::HeldByAnotherWorker);
    }
    let run_leaf = period_leaf_name(
        run_rows_table(candidate.family),
        candidate.retention_class_id,
        lower_date,
    )?;
    let run_leaf = format!("{PERENNIAL_SCHEMA}.{}", run_leaf.as_str());
    let bound = MARK_RANGE_DETACHING
        .bind()
        .value(&candidate.range_id)
        .value(&run_leaf)
        .finish();
    let updated = execute_in(&mut tx, log, &bound, deadline).await?;
    tx.commit(deadline).await?;
    drop(conn);
    if updated == 0 {
        return Ok(DetachingStart::NotClosedAnymore);
    }

    if has_live_work_in_range(pool, log, candidate, lower_date).await? {
        revert_range_to_open(pool, log, candidate.range_id).await?;
        return Ok(DetachingStart::ReopenedDueToLiveWork);
    }
    Ok(DetachingStart::Started)
}

/// Tries the id range lock of `range_id` inside `tx`. `true`: held.
pub(crate) async fn try_id_range_lock_in(
    tx: &mut perennial_core_db::db::Transaction<'_>,
    log: StatementLog,
    range_id: i32,
    deadline: WorkDeadline,
) -> Result<bool, HistoryError> {
    let lock_ns = LOCK_NS_ID_RANGE;
    let lock_bound = TRY_ID_RANGE_LOCK
        .bind()
        .value(&lock_ns)
        .value(&range_id)
        .finish();
    let lock_rows = query_in(tx, log, &lock_bound, deadline).await?;
    let lock_row = one_row(lock_rows, &TRY_ID_RANGE_LOCK)?;
    Ok(column::<bool>(&lock_row, &TRY_ID_RANGE_LOCK, "got")?)
}

/// Finalizes a pending detach or runs `DETACH ... CONCURRENTLY` for each leaf
/// of the range, each under the tried DDL lock of its leaf.
async fn detach_leaves(
    pool: &CorePool,
    log: StatementLog,
    candidate: &DropCandidate,
    lower_date: chrono::NaiveDate,
    options: &DropOptions,
) -> Result<LeavesDetached, HistoryError> {
    let mut leaves_finalized = 0_usize;
    let mut detached_leaves: Vec<(SqlIdentifier, SqlIdentifier)> = Vec::new();

    for &spec in fact_tables_for_family(candidate.family) {
        let class_partition = class_partition_name(spec.table_name, candidate.retention_class_id)?;
        let leaf = period_leaf_name(spec.table_name, candidate.retention_class_id, lower_date)?;

        let deadline = pool.worker_parent_work_deadline();
        let mut conn = checkout_maintenance(pool, "partition_inspect_for_drop", deadline).await?;
        let step = detach_leaf_under_lock(
            &mut conn,
            log,
            &class_partition,
            &leaf,
            options.detach_lock_timeout_micros,
        )
        .await?;
        match step {
            LeafDetach::Gone => {}
            LeafDetach::AlreadyDetached => detached_leaves.push((class_partition, leaf)),
            LeafDetach::Detached { finalized } => {
                leaves_finalized += usize::from(finalized);
                detached_leaves.push((class_partition, leaf));
            }
            LeafDetach::Deferred { pending_leaf } => {
                return Ok(LeavesDetached::Deferred { pending_leaf });
            }
            LeafDetach::HeldByAnotherWorker => return Ok(LeavesDetached::HeldByAnotherWorker),
        }
    }
    Ok(LeavesDetached::All {
        leaves_finalized,
        detached_leaves,
    })
}

/// Drops the detached leaves and moves the range row to `state = 4`, in one
/// transaction. Returns the count of leaves dropped.
async fn drop_detached_leaves(
    pool: &CorePool,
    log: StatementLog,
    candidate: &DropCandidate,
    detached_leaves: Vec<(SqlIdentifier, SqlIdentifier)>,
) -> Result<usize, HistoryError> {
    let drop_deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, MARK_RANGE_DROPPED.name(), drop_deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, drop_deadline)
        .await?;
    let mut leaves_dropped = 0_usize;
    for (_parent, leaf) in detached_leaves {
        let ddl = PartitionDdl::DropTableIfExists { table: leaf };
        run_ddl_in(&mut tx, log, &ddl, drop_deadline).await?;
        leaves_dropped += 1;
    }
    let mark_bound = MARK_RANGE_DROPPED
        .bind()
        .value(&candidate.range_id)
        .finish();
    let _updated = execute_in(&mut tx, log, &mark_bound, drop_deadline).await?;
    tx.commit(drop_deadline).await?;
    Ok(leaves_dropped)
}

async fn has_live_work_in_range(
    pool: &CorePool,
    log: StatementLog,
    candidate: &DropCandidate,
    lower_date: chrono::NaiveDate,
) -> Result<bool, HistoryError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, "partition_probe_live_work", deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;

    let live = match candidate.family {
        RetentionFamily::Task => {
            let bound = PROBE_LIVE_TASK_RANGE
                .bind()
                .value(&candidate.lower_id)
                .value(&candidate.upper_id)
                .value(&candidate.retention_class_id)
                .finish();
            let rows = query_in(&mut tx, log, &bound, deadline).await?;
            let row = one_row(rows, &PROBE_LIVE_TASK_RANGE)?;
            column::<bool>(&row, &PROBE_LIVE_TASK_RANGE, "has_live")?
        }
        RetentionFamily::Workflow => {
            let queue_bound = PROBE_LIVE_WORKFLOW_QUEUES
                .bind()
                .value(&candidate.lower_id)
                .value(&candidate.upper_id)
                .value(&candidate.retention_class_id)
                .finish();
            let queue_rows = query_in(&mut tx, log, &queue_bound, deadline).await?;
            let queue_row = one_row(queue_rows, &PROBE_LIVE_WORKFLOW_QUEUES)?;
            let queue_live: bool = column(&queue_row, &PROBE_LIVE_WORKFLOW_QUEUES, "has_live")?;
            if queue_live {
                true
            } else {
                let wf_leaf = period_leaf_name(
                    WORKFLOW_RUNS_TABLE,
                    candidate.retention_class_id,
                    lower_date,
                )?;
                let leaf_exists =
                    relation_exists_in(&mut tx, log, wf_leaf.as_str(), deadline).await?;
                if leaf_exists {
                    let sql = format!(
                        "SELECT EXISTS (SELECT 1 FROM perennial.{wf_leaf} WHERE ended_at IS NULL) AS has_live"
                    );
                    let stmt_name = "partition_probe_live_workflow_leaf";
                    let rows =
                        query_unnamed_in(&mut tx, log, stmt_name, &sql, &[], &[], deadline).await?;
                    let row = first_row(rows).ok_or_else(|| {
                        ContractBreach::impossible(
                            format!(
                                "the read of the open runs of id range {}",
                                candidate.range_id
                            ),
                            "it answered no row",
                        )
                    })?;
                    unnamed_column::<bool>(&row, stmt_name, "has_live")?
                } else {
                    false
                }
            }
        }
    };

    tx.commit(deadline).await?;
    Ok(live)
}

async fn revert_range_to_open(
    pool: &CorePool,
    log: StatementLog,
    range_id: i32,
) -> Result<(), HistoryError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, REVERT_RANGE_OPEN.name(), deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    let bound = REVERT_RANGE_OPEN.bind().value(&range_id).finish();
    let _updated = execute_in(&mut tx, log, &bound, deadline).await?;
    tx.commit(deadline).await?;
    Ok(())
}

async fn reattach_leaves_and_reopen(
    pool: &CorePool,
    log: StatementLog,
    candidate: &DropCandidate,
    detached_leaves: &[(SqlIdentifier, SqlIdentifier)],
) -> Result<(), HistoryError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, REVERT_RANGE_OPEN.name(), deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    for (class_partition, leaf) in detached_leaves {
        let ddl = PartitionDdl::AttachPartitionRange {
            class_partition: class_partition.clone(),
            leaf: leaf.clone(),
            lower_id: candidate.lower_id,
            upper_id: candidate.upper_id,
        };
        run_ddl_in(&mut tx, log, &ddl, deadline).await?;
    }
    let bound = REVERT_RANGE_OPEN.bind().value(&candidate.range_id).finish();
    let _updated = execute_in(&mut tx, log, &bound, deadline).await?;
    tx.commit(deadline).await?;
    Ok(())
}

/// Runs `perennial_feed_drop_decision`, finalizes or concurrently detaches all
/// `state = 2` feed leaves, drops them, and marks `perennial_feed_leaves.state = 3`.
/// Each detach runs under the tried DDL lock of its leaf.
///
/// A leaf whose detach or drop fails is recorded in
/// [`FeedLeavesDropped::failures`], and the pass goes on with the others.
pub async fn drop_expired_feed_leaves(
    pool: &CorePool,
    log: StatementLog,
    options: &DropOptions,
) -> Result<FeedLeavesDropped, HistoryError> {
    refuse_an_unbounded_detach(options)?;
    if !feed_counter_exists(pool, log, pool.worker_parent_work_deadline()).await? {
        return Ok(FeedLeavesDropped::default());
    }

    let max_leaves = options
        .max_feed_leaves_per_pass
        .unwrap_or(DEFAULT_MAX_FEED_LEAVES_PER_PASS);
    let keep_secs = options.feed_keep.as_secs_f64();

    // Advance eligible attached feed leaves (state 1 -> 2) via the database
    // decision function, one transaction per decision.
    for _ in 0..max_leaves {
        let deadline = pool.worker_parent_work_deadline();
        let mut conn = checkout_maintenance(pool, FEED_DROP_DECISION.name(), deadline).await?;
        let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
        let bound = FEED_DROP_DECISION.bind().value(&keep_secs).finish();
        let rows = query_in(&mut tx, log, &bound, deadline).await?;
        let row = one_row(rows, &FEED_DROP_DECISION)?;
        let decided: Option<i64> = column(&row, &FEED_DROP_DECISION, "lower_position")?;
        tx.commit(deadline).await?;
        if decided.is_none() {
            break;
        }
    }

    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, LIST_DETACHING_FEED_LEAVES.name(), deadline).await?;
    let rows = read_on(
        &mut conn,
        log,
        &LIST_DETACHING_FEED_LEAVES.bind().finish(),
        deadline,
    )
    .await?;
    drop(conn);

    let mut detaching = Vec::with_capacity(rows.len());
    for row in &rows {
        let lower_position: i64 = column(row, &LIST_DETACHING_FEED_LEAVES, "lower_position")?;
        let upper_position: i64 = column(row, &LIST_DETACHING_FEED_LEAVES, "upper_position")?;
        detaching.push((lower_position, upper_position));
    }
    detaching.truncate(max_leaves);

    let mut dropped = FeedLeavesDropped::default();
    for (lower_position, upper_position) in detaching {
        let leaf =
            detach_and_drop_feed_leaf(pool, log, options, lower_position, upper_position).await;
        let unit = PartitionUnit::FeedLeaf { lower_position };
        if let Some(outcome) = contain_unit(&mut dropped.failures, unit, leaf)? {
            dropped.outcomes.push(outcome);
        }
    }
    Ok(dropped)
}

/// Detaches one `state = 2` feed leaf under its tried DDL lock, drops it, and
/// marks it dropped.
async fn detach_and_drop_feed_leaf(
    pool: &CorePool,
    log: StatementLog,
    options: &DropOptions,
    lower_position: i64,
    upper_position: i64,
) -> Result<FeedLeafDropOutcome, HistoryError> {
    let feed_parent = built_identifier("feed table", FEED_EVENTS)?;
    let leaf = feed_leaf_name(lower_position)?;
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, "partition_inspect_feed_leaf", deadline).await?;
    let step = detach_leaf_under_lock(
        &mut conn,
        log,
        &feed_parent,
        &leaf,
        options.detach_lock_timeout_micros,
    )
    .await?;
    let finalized = match step {
        LeafDetach::Gone | LeafDetach::AlreadyDetached => false,
        LeafDetach::Detached { finalized } => finalized,
        LeafDetach::Deferred { pending_leaf } => {
            return Ok(FeedLeafDropOutcome::DetachDeferred {
                lower_position,
                leaf_name: pending_leaf,
            });
        }
        LeafDetach::HeldByAnotherWorker => {
            return Ok(FeedLeafDropOutcome::HeldByAnotherWorker {
                lower_position,
                leaf_name: leaf.as_str().to_owned(),
            });
        }
    };
    drop(conn);

    let drop_deadline = pool.worker_parent_work_deadline();
    let mut drop_conn =
        checkout_maintenance(pool, MARK_FEED_LEAF_DROPPED.name(), drop_deadline).await?;
    let mut tx = drop_conn
        .begin(IsolationLevel::ReadCommitted, drop_deadline)
        .await?;
    let drop_ddl = PartitionDdl::DropTableIfExists {
        table: leaf.clone(),
    };
    run_ddl_in(&mut tx, log, &drop_ddl, drop_deadline).await?;
    let mark_bound = MARK_FEED_LEAF_DROPPED
        .bind()
        .value(&lower_position)
        .finish();
    let _updated = execute_in(&mut tx, log, &mark_bound, drop_deadline).await?;
    tx.commit(drop_deadline).await?;

    Ok(FeedLeafDropOutcome::Dropped {
        lower_position,
        upper_position,
        leaf_name: leaf.as_str().to_owned(),
        finalized,
    })
}

/// What the detach of one leaf under its lock did.
#[derive(Debug, Clone, PartialEq, Eq)]
enum LeafDetach {
    /// The leaf does not exist.
    Gone,
    /// The leaf exists and no partition holds it (another worker detached it).
    AlreadyDetached,
    /// This call detached the leaf (`finalized`: by finishing a pending
    /// detach).
    Detached { finalized: bool },
    /// A detach hit the session lock timeout and stays pending for the next
    /// pass. `pending_leaf` is the leaf that stays pending: the leaf of this
    /// call, or another leaf of the same parent that had to finish first.
    Deferred { pending_leaf: String },
    /// Another session holds the DDL lock of the parent; nothing ran.
    HeldByAnotherWorker,
}

/// Detaches `leaf` from `parent` under the tried session DDL lock of
/// `parent`. The server allows one pending detach for each parent, so the
/// lock covers the parent and not the leaf: two leaves of one parent never
/// detach at the same time. The attachment is read after the lock is held,
/// so the statement fits the state that no other worker can change
/// meanwhile: a leaf that another worker detached already is not detached
/// again, and a pending detach of another leaf of the parent is finished
/// before this leaf detaches.
async fn detach_leaf_under_lock(
    conn: &mut PooledConnection,
    log: StatementLog,
    parent: &SqlIdentifier,
    leaf: &SqlIdentifier,
    lock_timeout_micros: u64,
) -> Result<LeafDetach, HistoryError> {
    let lock_bound = || {
        WorkDeadline::partition_ddl(PartitionDdlBound::ServerStatementTimeout(
            Duration::from_micros(lock_timeout_micros),
        ))
    };
    match try_ddl_session_lock_on(conn, log, parent.as_str(), lock_bound()).await {
        Ok(DdlLockAnswer::Held) => {}
        Ok(DdlLockAnswer::HeldByAnotherSession) => return Ok(LeafDetach::HeldByAnotherWorker),
        Err(error) => {
            conn.discard();
            return Err(error);
        }
    }
    let outcome = detach_inspected_leaf(conn, log, parent, leaf, lock_timeout_micros).await;
    release_ddl_session_lock_on(conn, log, parent.as_str(), lock_bound()).await;
    outcome
}

async fn detach_inspected_leaf(
    conn: &mut PooledConnection,
    log: StatementLog,
    parent: &SqlIdentifier,
    leaf: &SqlIdentifier,
    lock_timeout_micros: u64,
) -> Result<LeafDetach, HistoryError> {
    let inspect_deadline = WorkDeadline::partition_ddl(PartitionDdlBound::ServerStatementTimeout(
        Duration::from_micros(lock_timeout_micros),
    ));
    let state = inspect_leaf_attachment_on(conn, log, leaf.as_str(), inspect_deadline).await?;
    let detach_pending = match state {
        LeafAttachState::Absent => return Ok(LeafDetach::Gone),
        LeafAttachState::Detached => return Ok(LeafDetach::AlreadyDetached),
        LeafAttachState::Attached { detach_pending, .. } => detach_pending,
    };
    if let Some(other_leaf) = other_pending_leaf(
        conn,
        log,
        parent,
        leaf,
        inspect_deadline_of(lock_timeout_micros),
    )
    .await?
    {
        let finish_other = PartitionDdl::DetachFinalize {
            parent: parent.clone(),
            leaf: other_leaf.clone(),
        };
        match run_detach_with_timeouts(conn, log, &finish_other, lock_timeout_micros).await? {
            DetachStepOutcome::Detached => {}
            DetachStepOutcome::Deferred => {
                return Ok(LeafDetach::Deferred {
                    pending_leaf: other_leaf.as_str().to_owned(),
                })
            }
        }
    }
    let ddl = match detach_pending {
        true => PartitionDdl::DetachFinalize {
            parent: parent.clone(),
            leaf: leaf.clone(),
        },
        false => PartitionDdl::DetachConcurrently {
            parent: parent.clone(),
            leaf: leaf.clone(),
        },
    };
    match run_detach_with_timeouts(conn, log, &ddl, lock_timeout_micros).await? {
        DetachStepOutcome::Detached => Ok(LeafDetach::Detached {
            finalized: detach_pending,
        }),
        DetachStepOutcome::Deferred => Ok(LeafDetach::Deferred {
            pending_leaf: leaf.as_str().to_owned(),
        }),
    }
}

fn inspect_deadline_of(lock_timeout_micros: u64) -> WorkDeadline {
    WorkDeadline::partition_ddl(PartitionDdlBound::ServerStatementTimeout(
        Duration::from_micros(lock_timeout_micros),
    ))
}

/// The leaf of `parent`, other than `leaf`, whose concurrent detach is
/// pending. The caller holds the DDL lock of `parent`, so only a session
/// that took the lock before can have left it.
async fn other_pending_leaf(
    conn: &mut PooledConnection,
    log: StatementLog,
    parent: &SqlIdentifier,
    leaf: &SqlIdentifier,
    deadline: WorkDeadline,
) -> Result<Option<SqlIdentifier>, HistoryError> {
    let pending = pending_detach_leaves_of_parent_on(conn, log, parent.as_str(), deadline).await?;
    let other = pending.into_iter().find(|name| name != leaf.as_str());
    other
        .map(|name| {
            SqlIdentifier::parse(&name).map_err(|cause| {
                let leaf = format!("the name {name:?} of a leaf with a pending detach");
                ContractBreach::does_not_decode(leaf, cause).into()
            })
        })
        .transpose()
}

/// Runs `DETACH PARTITION ... CONCURRENTLY` or `FINALIZE` in autocommit under
/// its own `lock_timeout` (`lock_timeout_micros`) and `statement_timeout`, and
/// resets both after it. A detach takes its locks one after the other and
/// commits its pending mark between them, so the whole statement has more time
/// than one lock wait: [`WORST_END_AFTER_DEADLINE`] beside it. A detach that a
/// timeout ends goes on at the next pass.
async fn run_detach_with_timeouts(
    conn: &mut PooledConnection,
    log: StatementLog,
    ddl: &PartitionDdl,
    lock_timeout_micros: u64,
) -> Result<DetachStepOutcome, HistoryError> {
    let lock_wait = Duration::from_micros(lock_timeout_micros);
    let timeouts = StatementTimeouts {
        lock_wait,
        run: lock_wait.saturating_add(WORST_END_AFTER_DEADLINE),
    };
    set_session_timeouts_on(conn, log, timeouts).await?;
    let ddl_result = run_ddl_on(conn, log, ddl, timeouts.deadline()).await;
    reset_session_timeouts_on(conn, log, timeouts).await;

    match ddl_result {
        Ok(()) => Ok(DetachStepOutcome::Detached),
        Err(StatementFailure::StatementRefused { cause, .. })
            if *cause.server_error().code() == SqlState::LOCK_NOT_AVAILABLE
                || *cause.server_error().code() == SqlState::QUERY_CANCELED =>
        {
            Ok(DetachStepOutcome::Deferred)
        }
        Err(failure) => Err(HistoryError::Statement(failure)),
    }
}
