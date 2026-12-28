//! The purge of the ended plain task runs of a task-family range.
//!
//! One pass reads pages of ended task runs in `(ended_at, task_run_id)` order
//! from the leaf-local ends index and deletes each page in one transaction
//! under the tried id range lock. A task run stays when a queue entry, a run
//! limit place or waiter, a change waiter or notice that names it, or an open
//! idempotency key remains, or when its end is inside the retention period. A
//! task run whose rows are too many for one statement is deleted in parts.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashSet;
use std::num::NonZeroU32;

use uuid::Uuid;

use crate::broker::core_rows::{query_unnamed_in, query_unnamed_on};
use crate::core::history::errors::HistoryError;
use crate::core::history::outcomes::PartitionUnitFailure;
use crate::core::history::partitions::catalog::{checkout_maintenance, unnamed_column};
use crate::core::history::partitions::retirement::try_id_range_lock_in;
use crate::core::history::periods::sql_days;
use crate::core::history::purge::deletes::{delete_runs_in, RowLimit, RunIds, RunRows};
use crate::core::history::purge::family_two::{range_is_purging_in, set_statement_timeout};
use crate::core::history::purge::leaf_sql::{TASK_RUNS, TASK_RUN_ENDS};
use crate::core::history::purge::places::{PageCursor, PurgePlaces};
use crate::core::history::purge::range::RangeJob;
use crate::core::history::purge::report::{PurgeEnd, PurgedCounts};
use crate::core::history::purge::walk::{
    DeleteSize, EndedRun, FamilyOutcome, HalfBatch, RangeWalk,
};
use crate::db::{IsolationLevel, ParameterType, Transaction, WorkDeadline};

const END_PAGE: &str = "purge_read_end_page";
const ELIGIBLE_TASKS: &str = "purge_check_eligible_task_runs";

/// How one delete transaction of a page ended.
enum PageEnd {
    Committed { counts: PurgedCounts, rows: RunRows },
    RangeLockHeldByAnotherSession,
    RangeLeftPurgeStates,
}

/// The page statement of ended task runs past the cutoff. `$1`: the period
/// in days; `$2`: the page size; with a cursor, `$3` and `$4`: the end time
/// and id of the last run of the page before. Pure.
fn end_page_statement(leaf: &str, cursor: PageCursor) -> String {
    let after = match cursor {
        PageCursor::Start => "",
        PageCursor::After { .. } => " AND (ended_at, task_run_id) > ($3::timestamptz, $4::uuid)",
    };
    let period = sql_days!("$1");
    format!(
        "SELECT task_run_id AS id, ended_at FROM perennial.{leaf} \
         WHERE ended_at <= perennial.perennial_now() - {period}{after} \
         ORDER BY ended_at, task_run_id LIMIT $2::bigint"
    )
}

/// The ids among `$1` (class `$2`, period in days `$3`) whose end is past the
/// cutoff and that no live row names. Pure.
fn eligible_tasks_statement(ends: &str, task_runs: &str) -> String {
    let period = sql_days!("$3");
    format!(
        "SELECT u.id FROM unnest($1::uuid[]) AS u(id) \
         JOIN perennial.{ends} e ON e.task_run_id = u.id AND e.retention_class_id = $2::smallint \
          AND e.ended_at <= perennial.perennial_now() - {period} \
         LEFT JOIN perennial.{task_runs} t ON t.id = u.id AND t.retention_class_id = $2::smallint \
         WHERE NOT EXISTS (SELECT 1 FROM perennial.perennial_attempt_queue q WHERE q.task_run_id = u.id) \
           AND NOT EXISTS (SELECT 1 FROM perennial.perennial_run_limit_places q WHERE q.holder_id = u.id) \
           AND NOT EXISTS (SELECT 1 FROM perennial.perennial_run_limit_waiters q WHERE q.subject_id = u.id) \
           AND NOT EXISTS (SELECT 1 FROM perennial.perennial_run_change_waiters q WHERE q.target_id = u.id) \
           AND NOT EXISTS (SELECT 1 FROM perennial.perennial_run_change_notices q WHERE q.target_id = u.id) \
           AND NOT EXISTS (SELECT 1 FROM perennial.perennial_idempotency_keys k \
                           WHERE t.key_digest IS NOT NULL AND k.key_digest = t.key_digest \
                             AND k.subject_id = u.id AND k.state = 1)"
    )
}

/// The bounds below a refused page of `runs` task runs. Pure.
fn half_of_page(runs: usize) -> HalfBatch<NonZeroU32> {
    let half = u32::try_from(runs / 2).ok().and_then(NonZeroU32::new);
    HalfBatch {
        of_runs: half,
        of_work: half,
    }
}

/// Purges the ended plain task runs of one task-family range from its place in
/// `places`, within the bounds of the options. A task run that cannot be
/// deleted alone is recorded in `failures`, and the pass goes on behind it.
///
/// Errors: a statement failed for a cause that is not of a page
/// ([`HistoryError::Statement`]); the failed page rolled back, and the pages
/// before it are committed.
pub(super) async fn purge_task_family(
    job: RangeJob<'_>,
    places: &mut PurgePlaces,
    failures: &mut Vec<PartitionUnitFailure>,
) -> Result<FamilyOutcome, HistoryError> {
    let runs = job.options.plain_task_runs_per_batch;
    let mut walk = RangeWalk::new(job, places, failures, runs, NonZeroU32::MIN);

    for _page in 0..job.options.max_batches_per_pass.get() {
        let page_size = match walk.size {
            DeleteSize::Runs(runs) => runs,
            DeleteSize::RowsOfOneRun(_) => NonZeroU32::MIN,
        };
        let page = read_end_page(job, walk.place(), page_size).await?;
        let Some(last) = page.last().copied() else {
            return Ok(walk.reached_the_last_run());
        };
        match delete_page(job, &page, walk.size.row_limit()).await {
            Ok(PageEnd::Committed { counts, rows }) => {
                walk.committed(counts);
                match rows {
                    RunRows::AllDeleted => walk.move_behind(last),
                    RunRows::MoreLeft => continue,
                }
            }
            Ok(PageEnd::RangeLockHeldByAnotherSession) => {
                return Ok(walk.ended(PurgeEnd::RangeLockHeldByAnotherSession));
            }
            Ok(PageEnd::RangeLeftPurgeStates) => {
                return Ok(walk.ended(PurgeEnd::RangeLeftPurgeStates));
            }
            Err(error) => {
                walk.delete_failed(error, half_of_page(page.len()), last)?;
                continue;
            }
        }
        if page.len() < usize::try_from(page_size.get()).unwrap_or(usize::MAX) {
            return Ok(walk.reached_the_last_run());
        }
    }
    Ok(walk.ended(PurgeEnd::BoundSpent))
}

async fn read_end_page(
    job: RangeJob<'_>,
    cursor: PageCursor,
    page_size: NonZeroU32,
) -> Result<Vec<EndedRun>, HistoryError> {
    let ends = job.leaves.leaf(TASK_RUN_ENDS)?;
    let sql = end_page_statement(ends, cursor);
    let deadline = job.pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(job.pool, END_PAGE, deadline).await?;
    let (period, limit) = (job.period_days(), i64::from(page_size.get()));
    let rows = match cursor {
        PageCursor::Start => {
            query_unnamed_on(
                &mut conn,
                job.log,
                END_PAGE,
                &sql,
                &[ParameterType::Int4, ParameterType::Int8],
                &[&period, &limit],
                deadline,
            )
            .await?
        }
        PageCursor::After { ended_at, id } => {
            query_unnamed_on(
                &mut conn,
                job.log,
                END_PAGE,
                &sql,
                &[
                    ParameterType::Int4,
                    ParameterType::Int8,
                    ParameterType::Timestamptz,
                    ParameterType::Uuid,
                ],
                &[&period, &limit, &ended_at, &id],
                deadline,
            )
            .await?
        }
    };
    let mut page = Vec::with_capacity(rows.len());
    for row in &rows {
        page.push(EndedRun {
            id: unnamed_column(row, END_PAGE, "id")?,
            ended_at: unnamed_column(row, END_PAGE, "ended_at")?,
        });
    }
    Ok(page)
}

async fn delete_page(
    job: RangeJob<'_>,
    page: &[EndedRun],
    limit: RowLimit,
) -> Result<PageEnd, HistoryError> {
    let deadline = job.batch_deadline();
    let mut conn = checkout_maintenance(job.pool, "purge_delete_task_runs", deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    match delete_page_in(&mut tx, job, page, limit, deadline).await {
        Ok(PageEnd::Committed { counts, rows }) => {
            tx.commit(deadline).await?;
            Ok(PageEnd::Committed { counts, rows })
        }
        Ok(ended_without_delete) => {
            let _rolled = tx.rollback(deadline).await;
            Ok(ended_without_delete)
        }
        Err(error) => {
            let _rolled = tx.rollback(deadline).await;
            Err(error)
        }
    }
}

async fn delete_page_in(
    tx: &mut Transaction<'_>,
    job: RangeJob<'_>,
    page: &[EndedRun],
    limit: RowLimit,
    deadline: WorkDeadline,
) -> Result<PageEnd, HistoryError> {
    set_statement_timeout(tx, job, deadline).await?;
    if !try_id_range_lock_in(tx, job.log, job.range.range_id, deadline).await? {
        return Ok(PageEnd::RangeLockHeldByAnotherSession);
    }
    if !range_is_purging_in(tx, job, deadline).await? {
        return Ok(PageEnd::RangeLeftPurgeStates);
    }

    let ends = job.leaves.leaf(TASK_RUN_ENDS)?;
    let task_runs = job.leaves.leaf(TASK_RUNS)?;
    let ids: Vec<Uuid> = page.iter().map(|row| row.id).collect();
    let (class, period) = (job.range.retention_class_id, job.period_days());
    let rows = query_unnamed_in(
        tx,
        job.log,
        ELIGIBLE_TASKS,
        &eligible_tasks_statement(ends, task_runs),
        &[
            ParameterType::UuidArray,
            ParameterType::Int2,
            ParameterType::Int4,
        ],
        &[&ids, &class, &period],
        deadline,
    )
    .await?;
    let mut eligible = Vec::with_capacity(rows.len());
    let mut seen = HashSet::with_capacity(rows.len());
    for row in &rows {
        let id: Uuid = unnamed_column(row, ELIGIBLE_TASKS, "id")?;
        if seen.insert(id) {
            eligible.push(id);
        }
    }

    let runs = RunIds {
        workflow_runs: &[],
        task_runs: &eligible,
    };
    let (deleted, rows) = delete_runs_in(tx, job, runs, limit, deadline).await?;
    let counts = match rows {
        RunRows::AllDeleted => PurgedCounts {
            plain_task_runs: eligible.len(),
            rows: deleted,
            kept: page.len().saturating_sub(eligible.len()),
            ..PurgedCounts::default()
        },
        // The run is counted by the transaction that deletes its last rows.
        RunRows::MoreLeft => PurgedCounts {
            rows: deleted,
            ..PurgedCounts::default()
        },
    };
    Ok(PageEnd::Committed { counts, rows })
}
