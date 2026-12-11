//! Non-blocking range close (`pg_try_advisory_xact_lock`) and concurrent
//! expired-range / expired-feed-leaf detach and drop.
//!
//! - Close pass (`close_eligible_ranges`):
//!   Queries `horsies_partition_ranges` in `state IN (1, 5)` whose `upper_id`
//!   plus `max_id_skew` (5 minutes) has passed. For each range in its own
//!   `READ COMMITTED` transaction, tries `pg_try_advisory_xact_lock(1213354825,
//!   range_id)` with zero wait. On `false`, returns [`RangeCloseOutcome::Busy`]
//!   immediately without queueing an exclusive request. On `true`, runs all
//!   live-work probes and the `state = 2, closed_at = horsies_clock_timestamp()`
//!   update in one single SQL statement (one post-lock snapshot).
//! - Drop pass (`drop_expired_ranges` / `drop_expired_feed_leaves`):
//!   Finalizes `state = 3` fact ranges (and `state = 2` feed leaves) first via
//!   `DETACH PARTITION ... FINALIZE` when `pg_inherits.inhdetachpending` is set.
//!   For closed expired fact ranges (`horsies_now() >= closed_at + period_days`),
//!   moves `state 2 -> 3`, re-probes live work, detaches each leaf with
//!   `DETACH PARTITION ... CONCURRENTLY` under a session `lock_timeout`
//!   (yielding `DetachDeferred` on SQLSTATE `55P03` while leaving
//!   `inhdetachpending = true` for the next pass), re-probes live work after
//!   detach, drops all leaves, and transitions the permanent catalog row to
//!   `state = 4` with `dropped_at = horsies_clock_timestamp()`.

use std::time::Duration;

use tokio_postgres::error::SqlState;
use uuid::Uuid;

use crate::broker::core_rows::{
    column, execute_in, first_row, one_row, query_in, query_on, query_unnamed_in, run_ddl_in,
    run_ddl_on, StatementLog,
};
use crate::broker::registries::RetentionFamily;
use crate::core::defaults::LOCK_NS_ID_RANGE;
use crate::core::history::commands::{CloseOptions, DropOptions};
use crate::core::history::ddl::classes::class_partition_name;
use crate::core::history::ddl::runtime_names::{feed_leaf_name, period_leaf_name};
use crate::core::history::errors::HistoryError;
use crate::core::history::names::{fact_tables_for_family, FEED_EVENTS, WORKFLOW_RUNS_TABLE};
use crate::core::history::outcomes::{
    ClosePassReport, DropPassReport, FeedLeafDropOutcome, RangeCloseOutcome, RangeDropOutcome,
};
use crate::core::history::partitions::catalog::{
    checkout_maintenance, decode_family, feed_counter_exists, inspect_leaf_attachment_on,
    relation_exists_in, unnamed_column, LeafAttachState,
};
use crate::core::history::periods::uuid_utc_date;
use crate::db::{
    CorePool, IsolationLevel, ParameterType, PartitionDdl, PartitionDdlBound, PooledConnection,
    SqlIdentifier, StatementFailure, TypedStatement, WorkDeadline,
};
use crate::worker::recovery::fence::{Fenced, PassFence, PassUnit, Unfenced};

/// Default upper bound on feed drop decision calls per pass when the caller
/// specifies no explicit cap.
const DEFAULT_MAX_FEED_LEAVES_PER_PASS: usize = 64;

static CLOSE_CANDIDATES: TypedStatement = TypedStatement::new(
    "partition_close_candidates",
    "SELECT r.range_id, r.retention_class_id, r.lower_id, r.upper_id, c.family \
     FROM horsies.horsies_partition_ranges r \
     JOIN horsies.horsies_retention_classes c ON c.retention_class_id = r.retention_class_id \
     WHERE r.state IN (1, 5) \
       AND horsies.horsies_uuid_time(r.upper_id) + make_interval(secs => $1::double precision) <= horsies.horsies_now() \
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
             SELECT 1 FROM horsies.horsies_attempt_queue \
             WHERE task_run_id >= $1 AND task_run_id < $2 AND retention_class_id = $3 \
         ) AS attempts \
     ), \
     closed AS ( \
         UPDATE horsies.horsies_partition_ranges p \
         SET state = 2, closed_at = horsies.horsies_clock_timestamp() \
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
             SELECT 1 FROM horsies.horsies_attempt_queue \
             WHERE task_run_id >= $1 AND task_run_id < $2 AND retention_class_id = $3 \
         ) AS attempts, \
         EXISTS ( \
             SELECT 1 FROM horsies.horsies_wake_up_queue \
             WHERE workflow_run_id >= $1 AND workflow_run_id < $2 AND retention_class_id = $3 \
         ) AS wake_ups, \
         EXISTS ( \
             SELECT 1 FROM horsies.horsies_workflow_runs \
             WHERE id >= $1 AND id < $2 AND retention_class_id = $3 AND ended_at IS NULL \
         ) AS open_runs \
     ), \
     closed AS ( \
         UPDATE horsies.horsies_partition_ranges p \
         SET state = 2, closed_at = horsies.horsies_clock_timestamp() \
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
    "SELECT r.range_id, r.retention_class_id, r.lower_id, r.upper_id, r.state, c.family \
     FROM horsies.horsies_partition_ranges r \
     JOIN horsies.horsies_retention_classes c ON c.retention_class_id = r.retention_class_id \
     WHERE r.state = 3 \
        OR (r.state = 2 \
            AND c.kind = 1 \
            AND r.closed_at + make_interval(days => c.period_days) <= horsies.horsies_now()) \
     ORDER BY (r.state = 3) DESC, r.range_id ASC",
    &[],
);

static MARK_RANGE_DETACHING: TypedStatement = TypedStatement::new(
    "partition_mark_range_detaching",
    "UPDATE horsies.horsies_partition_ranges \
     SET state = 3 \
     WHERE range_id = $1 AND state = 2",
    &[ParameterType::Int4],
);

static REVERT_RANGE_OPEN: TypedStatement = TypedStatement::new(
    "partition_revert_range_open",
    "UPDATE horsies.horsies_partition_ranges \
     SET state = CASE WHEN purged_at IS NULL THEN 1 ELSE 5 END, \
         closed_at = NULL \
     WHERE range_id = $1 AND state = 3",
    &[ParameterType::Int4],
);

static MARK_RANGE_DROPPED: TypedStatement = TypedStatement::new(
    "partition_mark_range_dropped",
    "UPDATE horsies.horsies_partition_ranges \
     SET state = 4, dropped_at = horsies.horsies_clock_timestamp() \
     WHERE range_id = $1 AND state = 3",
    &[ParameterType::Int4],
);

static PROBE_LIVE_TASK_RANGE: TypedStatement = TypedStatement::new(
    "partition_probe_live_task_range",
    "SELECT EXISTS ( \
         SELECT 1 FROM horsies.horsies_attempt_queue \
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
             SELECT 1 FROM horsies.horsies_attempt_queue \
             WHERE task_run_id >= $1 AND task_run_id < $2 AND retention_class_id = $3 \
         ) OR EXISTS ( \
             SELECT 1 FROM horsies.horsies_wake_up_queue \
             WHERE workflow_run_id >= $1 AND workflow_run_id < $2 AND retention_class_id = $3 \
         ) \
     ) AS has_live",
    &[
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Int2,
    ],
);

static SET_SESSION_LOCK_TIMEOUT: TypedStatement = TypedStatement::new(
    "partition_set_session_lock_timeout",
    "SELECT set_config('lock_timeout', $1, false)",
    &[ParameterType::Text],
);

static RESET_SESSION_LOCK_TIMEOUT: TypedStatement = TypedStatement::new(
    "partition_reset_session_lock_timeout",
    "RESET lock_timeout",
    &[],
);

static LIST_DETACHING_FEED_LEAVES: TypedStatement = TypedStatement::new(
    "partition_list_detaching_feed_leaves",
    "SELECT lower_position, upper_position \
     FROM horsies.horsies_feed_leaves \
     WHERE state = 2 \
     ORDER BY lower_position",
    &[],
);

static FEED_DROP_DECISION: TypedStatement = TypedStatement::new(
    "partition_feed_drop_decision",
    "SELECT horsies.horsies_feed_drop_decision(make_interval(secs => $1::double precision)) AS lower_position",
    &[ParameterType::Float8],
);

static MARK_FEED_LEAF_DROPPED: TypedStatement = TypedStatement::new(
    "partition_mark_feed_leaf_dropped",
    "UPDATE horsies.horsies_feed_leaves \
     SET state = 3, dropped_at = horsies.horsies_clock_timestamp() \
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
    close_eligible_ranges_under(pool, log, options, &Unfenced)
        .await
        .map(Fenced::ran)
}

pub(crate) async fn close_eligible_ranges_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    options: &CloseOptions,
    fence: &F,
) -> Result<Fenced<ClosePassReport, F::Refusal>, HistoryError> {
    if let Err(refusal) = fence.admit(PassUnit::WorkerParentWork) {
        return Ok(Fenced::Stopped(refusal));
    }
    let deadline = pool.worker_parent_work_deadline();
    let skew_secs = options.max_id_skew.as_secs_f64();
    let mut conn = checkout_maintenance(pool, CLOSE_CANDIDATES.name(), deadline).await?;
    let bound = CLOSE_CANDIDATES.bind().value(&skew_secs).finish();
    let rows = query_on(&mut conn, log, &bound, deadline).await?;
    drop(conn);

    let mut candidates = Vec::with_capacity(rows.len());
    for row in &rows {
        let range_id: i32 = column(row, &CLOSE_CANDIDATES, "range_id")?;
        let retention_class_id: i16 = column(row, &CLOSE_CANDIDATES, "retention_class_id")?;
        let lower_id: Uuid = column(row, &CLOSE_CANDIDATES, "lower_id")?;
        let upper_id: Uuid = column(row, &CLOSE_CANDIDATES, "upper_id")?;
        let family_code: i16 = column(row, &CLOSE_CANDIDATES, "family")?;
        let family = decode_family(family_code)?;
        candidates.push(CloseCandidate {
            range_id,
            retention_class_id,
            lower_id,
            upper_id,
            family,
        });
    }
    if let Some(limit) = options.max_ranges_per_pass {
        candidates.truncate(limit);
    }

    let mut report = ClosePassReport {
        candidates_checked: candidates.len(),
        outcomes: Vec::with_capacity(candidates.len()),
    };

    for candidate in candidates {
        if let Err(refusal) = fence.admit(PassUnit::WorkerParentWork) {
            return Ok(Fenced::Stopped(refusal));
        }
        let outcome = close_one_range(pool, log, &candidate).await?;
        report.outcomes.push(outcome);
    }

    Ok(Fenced::Ran(report))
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
            let lower_date = uuid_utc_date(candidate.lower_id).ok_or_else(|| {
                HistoryError::contract(format!(
                    "range {} has non-timestamp lower_id {}",
                    candidate.range_id, candidate.lower_id
                ))
            })?;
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
                             SELECT 1 FROM horsies.horsies_attempt_queue \
                             WHERE task_run_id >= $1 AND task_run_id < $2 AND retention_class_id = $3 \
                         ) AS attempts, \
                         EXISTS ( \
                             SELECT 1 FROM horsies.horsies_wake_up_queue \
                             WHERE workflow_run_id >= $1 AND workflow_run_id < $2 AND retention_class_id = $3 \
                         ) AS wake_ups, \
                         EXISTS ( \
                             SELECT 1 FROM horsies.{wf_leaf} WHERE ended_at IS NULL \
                         ) AS open_runs \
                     ), \
                     closed AS ( \
                         UPDATE horsies.horsies_partition_ranges p \
                         SET state = 2, closed_at = horsies.horsies_clock_timestamp() \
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
                    HistoryError::contract("workflow close statement returned no row")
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

/// Drops expired closed fact ranges (`state 2 -> 3 -> 4`), finalizes any
/// pending `state = 3` detaches first, and drops expired feed leaves.
pub async fn drop_expired_ranges(
    pool: &CorePool,
    log: StatementLog,
    options: &DropOptions,
) -> Result<DropPassReport, HistoryError> {
    drop_expired_ranges_under(pool, log, options, &Unfenced)
        .await
        .map(Fenced::ran)
}

pub(crate) async fn drop_expired_ranges_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    options: &DropOptions,
    fence: &F,
) -> Result<Fenced<DropPassReport, F::Refusal>, HistoryError> {
    if options.detach_lock_timeout_ms == 0 {
        return Err(HistoryError::contract(
            "detach_lock_timeout_ms must be positive",
        ));
    }
    if let Err(refusal) = fence.admit(PassUnit::WorkerParentWork) {
        return Ok(Fenced::Stopped(refusal));
    }

    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, DROP_CANDIDATES.name(), deadline).await?;
    let rows = query_on(&mut conn, log, &DROP_CANDIDATES.bind().finish(), deadline).await?;
    drop(conn);

    let mut candidates = Vec::with_capacity(rows.len());
    for row in &rows {
        let range_id: i32 = column(row, &DROP_CANDIDATES, "range_id")?;
        let retention_class_id: i16 = column(row, &DROP_CANDIDATES, "retention_class_id")?;
        let lower_id: Uuid = column(row, &DROP_CANDIDATES, "lower_id")?;
        let upper_id: Uuid = column(row, &DROP_CANDIDATES, "upper_id")?;
        let state: i16 = column(row, &DROP_CANDIDATES, "state")?;
        let family_code: i16 = column(row, &DROP_CANDIDATES, "family")?;
        let family = decode_family(family_code)?;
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
        match drop_one_fact_range_under(pool, log, &candidate, options, fence).await? {
            Fenced::Ran(Some(outcome)) => report.fact_outcomes.push(outcome),
            Fenced::Ran(None) => {}
            Fenced::Stopped(refusal) => return Ok(Fenced::Stopped(refusal)),
        }
    }

    match drop_expired_feed_leaves_under(pool, log, options, fence).await? {
        Fenced::Ran(feed_outcomes) => report.feed_outcomes = feed_outcomes,
        Fenced::Stopped(refusal) => return Ok(Fenced::Stopped(refusal)),
    }

    Ok(Fenced::Ran(report))
}

async fn drop_one_fact_range_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    candidate: &DropCandidate,
    options: &DropOptions,
    fence: &F,
) -> Result<Fenced<Option<RangeDropOutcome>, F::Refusal>, HistoryError> {
    let lower_date = uuid_utc_date(candidate.lower_id).ok_or_else(|| {
        HistoryError::contract(format!(
            "range {} has non-timestamp lower_id {}",
            candidate.range_id, candidate.lower_id
        ))
    })?;
    let tables = fact_tables_for_family(candidate.family);

    // Step 1: transition state 2 -> 3 and re-probe live work before detaching.
    if candidate.state == 2 {
        if let Err(refusal) = fence.admit(PassUnit::WorkerParentWork) {
            return Ok(Fenced::Stopped(refusal));
        }
        let deadline = pool.worker_parent_work_deadline();
        let mut conn = checkout_maintenance(pool, MARK_RANGE_DETACHING.name(), deadline).await?;
        let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
        let bound = MARK_RANGE_DETACHING
            .bind()
            .value(&candidate.range_id)
            .finish();
        let updated = execute_in(&mut tx, log, &bound, deadline).await?;
        tx.commit(deadline).await?;
        drop(conn);
        if updated == 0 {
            return Ok(Fenced::Ran(None));
        }

        if let Err(refusal) = fence.admit(PassUnit::WorkerParentWork) {
            return Ok(Fenced::Stopped(refusal));
        }
        if has_live_work_in_range(pool, log, candidate, lower_date).await? {
            revert_range_to_open(pool, log, candidate.range_id).await?;
            return Ok(Fenced::Ran(Some(RangeDropOutcome::ReopenedDueToLiveWork {
                range_id: candidate.range_id,
                retention_class_id: candidate.retention_class_id,
            })));
        }
    }

    // Step 2: finalize pending detaches or run DETACH CONCURRENTLY per leaf.
    let mut leaves_finalized = 0_usize;
    let mut detached_leaves: Vec<(SqlIdentifier, SqlIdentifier)> = Vec::new();

    for &spec in tables {
        let class_partition = class_partition_name(spec.table_name, candidate.retention_class_id)?;
        let leaf = period_leaf_name(spec.table_name, candidate.retention_class_id, lower_date)?;

        if let Err(refusal) = fence.admit(PassUnit::DetachStatement) {
            return Ok(Fenced::Stopped(refusal));
        }
        let inspect_deadline = pool.worker_parent_work_deadline();
        let mut conn =
            checkout_maintenance(pool, "partition_inspect_for_drop", inspect_deadline).await?;
        let state =
            inspect_leaf_attachment_on(&mut conn, log, leaf.as_str(), inspect_deadline).await?;

        match state {
            LeafAttachState::Absent => {}
            LeafAttachState::Detached => {
                detached_leaves.push((class_partition, leaf));
            }
            LeafAttachState::Attached { detach_pending, .. } => {
                let ddl = if detach_pending {
                    PartitionDdl::DetachFinalize {
                        parent: class_partition.clone(),
                        leaf: leaf.clone(),
                    }
                } else {
                    PartitionDdl::DetachConcurrently {
                        parent: class_partition.clone(),
                        leaf: leaf.clone(),
                    }
                };
                match run_detach_with_lock_timeout(
                    &mut conn,
                    log,
                    &ddl,
                    options.detach_lock_timeout_ms,
                )
                .await?
                {
                    DetachStepOutcome::Detached => {
                        if detach_pending {
                            leaves_finalized += 1;
                        }
                        detached_leaves.push((class_partition, leaf));
                    }
                    DetachStepOutcome::Deferred => {
                        return Ok(Fenced::Ran(Some(RangeDropOutcome::DetachDeferred {
                            range_id: candidate.range_id,
                            retention_class_id: candidate.retention_class_id,
                            pending_leaf: leaf.as_str().to_owned(),
                        })));
                    }
                }
            }
        }
    }

    // Step 3: post-detach safety probe. If live work is unexpectedly present,
    // re-attach the detached leaves and reopen the range.
    if let Err(refusal) = fence.admit(PassUnit::WorkerParentWork) {
        return Ok(Fenced::Stopped(refusal));
    }
    if has_live_work_in_range(pool, log, candidate, lower_date).await? {
        reattach_leaves_and_reopen(pool, log, candidate, &detached_leaves).await?;
        return Ok(Fenced::Ran(Some(RangeDropOutcome::ReopenedDueToLiveWork {
            range_id: candidate.range_id,
            retention_class_id: candidate.retention_class_id,
        })));
    }

    // Step 4: drop all detached leaves and move range catalog row to state 4.
    if let Err(refusal) = fence.admit(PassUnit::WorkerParentWork) {
        return Ok(Fenced::Stopped(refusal));
    }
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

    let outcome = if leaves_finalized > 0 {
        RangeDropOutcome::FinalizedAndDropped {
            range_id: candidate.range_id,
            retention_class_id: candidate.retention_class_id,
            leaves_finalized,
            leaves_dropped,
        }
    } else {
        RangeDropOutcome::Dropped {
            range_id: candidate.range_id,
            retention_class_id: candidate.retention_class_id,
            leaves_dropped,
        }
    };
    Ok(Fenced::Ran(Some(outcome)))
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
                        "SELECT EXISTS (SELECT 1 FROM horsies.{wf_leaf} WHERE ended_at IS NULL) AS has_live"
                    );
                    let stmt_name = "partition_probe_live_workflow_leaf";
                    let rows =
                        query_unnamed_in(&mut tx, log, stmt_name, &sql, &[], &[], deadline).await?;
                    let row = first_row(rows).ok_or_else(|| {
                        HistoryError::contract("workflow leaf live probe returned no row")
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

/// Runs `horsies_feed_drop_decision`, finalizes or concurrently detaches all
/// `state = 2` feed leaves, drops them, and marks `horsies_feed_leaves.state = 3`.
pub async fn drop_expired_feed_leaves(
    pool: &CorePool,
    log: StatementLog,
    options: &DropOptions,
) -> Result<Vec<FeedLeafDropOutcome>, HistoryError> {
    drop_expired_feed_leaves_under(pool, log, options, &Unfenced)
        .await
        .map(Fenced::ran)
}

pub(crate) async fn drop_expired_feed_leaves_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    options: &DropOptions,
    fence: &F,
) -> Result<Fenced<Vec<FeedLeafDropOutcome>, F::Refusal>, HistoryError> {
    if options.detach_lock_timeout_ms == 0 {
        return Err(HistoryError::contract(
            "detach_lock_timeout_ms must be positive",
        ));
    }
    if let Err(refusal) = fence.admit(PassUnit::WorkerParentWork) {
        return Ok(Fenced::Stopped(refusal));
    }
    if !feed_counter_exists(pool, log, pool.worker_parent_work_deadline()).await? {
        return Ok(Fenced::Ran(Vec::new()));
    }

    let max_leaves = options
        .max_feed_leaves_per_pass
        .unwrap_or(DEFAULT_MAX_FEED_LEAVES_PER_PASS);
    let keep_secs = options.feed_keep.as_secs_f64();

    // Advance eligible attached feed leaves (state 1 -> 2) via the database
    // decision function, one transaction per decision.
    for _ in 0..max_leaves {
        if let Err(refusal) = fence.admit(PassUnit::WorkerParentWork) {
            return Ok(Fenced::Stopped(refusal));
        }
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

    if let Err(refusal) = fence.admit(PassUnit::WorkerParentWork) {
        return Ok(Fenced::Stopped(refusal));
    }
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, LIST_DETACHING_FEED_LEAVES.name(), deadline).await?;
    let rows = query_on(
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

    let feed_parent = SqlIdentifier::parse(FEED_EVENTS).map_err(|error| {
        HistoryError::contract(format!("invalid feed parent identifier: {error}"))
    })?;
    let mut outcomes = Vec::with_capacity(detaching.len());

    for (lower_position, upper_position) in detaching {
        if let Err(refusal) = fence.admit(PassUnit::DetachStatement) {
            return Ok(Fenced::Stopped(refusal));
        }
        let leaf = feed_leaf_name(lower_position)?;
        let inspect_deadline = pool.worker_parent_work_deadline();
        let mut conn =
            checkout_maintenance(pool, "partition_inspect_feed_leaf", inspect_deadline).await?;
        let state =
            inspect_leaf_attachment_on(&mut conn, log, leaf.as_str(), inspect_deadline).await?;

        let mut finalized = false;
        match state {
            LeafAttachState::Absent | LeafAttachState::Detached => {}
            LeafAttachState::Attached { detach_pending, .. } => {
                let ddl = if detach_pending {
                    PartitionDdl::DetachFinalize {
                        parent: feed_parent.clone(),
                        leaf: leaf.clone(),
                    }
                } else {
                    PartitionDdl::DetachConcurrently {
                        parent: feed_parent.clone(),
                        leaf: leaf.clone(),
                    }
                };
                match run_detach_with_lock_timeout(
                    &mut conn,
                    log,
                    &ddl,
                    options.detach_lock_timeout_ms,
                )
                .await?
                {
                    DetachStepOutcome::Detached => {
                        finalized = detach_pending;
                    }
                    DetachStepOutcome::Deferred => {
                        outcomes.push(FeedLeafDropOutcome::DetachDeferred {
                            lower_position,
                            leaf_name: leaf.as_str().to_owned(),
                        });
                        continue;
                    }
                }
            }
        }
        drop(conn);

        if let Err(refusal) = fence.admit(PassUnit::WorkerParentWork) {
            return Ok(Fenced::Stopped(refusal));
        }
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

        outcomes.push(FeedLeafDropOutcome::Dropped {
            lower_position,
            upper_position,
            leaf_name: leaf.as_str().to_owned(),
            finalized,
        });
    }

    Ok(Fenced::Ran(outcomes))
}

/// Runs `DETACH PARTITION ... CONCURRENTLY` or `FINALIZE` in autocommit under
/// a session-level `lock_timeout`, always resetting `lock_timeout` afterwards
/// (or discarding the connection if resetting fails).
async fn run_detach_with_lock_timeout(
    conn: &mut PooledConnection,
    log: StatementLog,
    ddl: &PartitionDdl,
    lock_timeout_ms: u64,
) -> Result<DetachStepOutcome, HistoryError> {
    let timeout_text = format!("{lock_timeout_ms}ms");
    let setup_deadline = WorkDeadline::partition_ddl(PartitionDdlBound::ServerStatementTimeout(
        Duration::from_millis(lock_timeout_ms),
    ));
    let set_bound = SET_SESSION_LOCK_TIMEOUT
        .bind()
        .value(&timeout_text)
        .finish();
    let _rows = query_on(conn, log, &set_bound, setup_deadline).await?;

    let ddl_deadline = WorkDeadline::partition_ddl(PartitionDdlBound::ServerStatementTimeout(
        Duration::from_millis(lock_timeout_ms),
    ));
    let ddl_result = run_ddl_on(conn, log, ddl, ddl_deadline).await;

    // Always restore session lock_timeout before returning the connection to
    // the pool; discard the connection if RESET fails.
    let reset_deadline = WorkDeadline::partition_ddl(PartitionDdlBound::ServerStatementTimeout(
        Duration::from_millis(lock_timeout_ms),
    ));
    if query_on(
        conn,
        log,
        &RESET_SESSION_LOCK_TIMEOUT.bind().finish(),
        reset_deadline,
    )
    .await
    .is_err()
    {
        conn.discard();
    }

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
