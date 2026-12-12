//! The purge of the ended plain task runs of a task-family range.
//!
//! One pass reads pages of ended task runs in `(ended_at, task_run_id)` order
//! from the leaf-local ends index and deletes each page in one transaction
//! under the tried id range lock. A task run stays when a queue entry, a run
//! limit place or waiter, a change waiter or notice that names it, or an open
//! idempotency key remains, or when its end is inside the retention period.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{query_unnamed_in, query_unnamed_on};
use crate::core::history::errors::HistoryError;
use crate::core::history::partitions::catalog::{checkout_maintenance, unnamed_column};
use crate::core::history::partitions::retirement::try_id_range_lock_in;
use crate::core::history::purge::family_two::{
    delete_from, range_is_purging_in, set_statement_timeout, FamilyOutcome,
};
use crate::core::history::purge::leaf_sql::{TASK_RUNS, TASK_RUN_ENDS, TASK_TABLES_CHILDREN_FIRST};
use crate::core::history::purge::range::RangeJob;
use crate::core::history::purge::report::{PurgeEnd, PurgedCounts};
use crate::db::{IsolationLevel, ParameterType, Transaction, WorkDeadline};

const END_PAGE: &str = "purge_read_end_page";
const ELIGIBLE_TASKS: &str = "purge_check_eligible_task_runs";

/// How one delete transaction of a page ended.
enum PageEnd {
    Committed(PurgedCounts),
    RangeLockHeldByAnotherSession,
    RangeLeftPurgeStates,
}

#[derive(Debug, Clone, Copy)]
struct EndRow {
    id: Uuid,
    ended_at: DateTime<Utc>,
}

/// The page statement of ended task runs past the cutoff. `$1`: the period
/// in days; `$2`: the page size; with a cursor, `$3` and `$4`: the end time
/// and id of the last run of the page before. Pure.
fn end_page_statement(leaf: &str, after_cursor: bool) -> String {
    let after = match after_cursor {
        false => "",
        true => " AND (ended_at, task_run_id) > ($3::timestamptz, $4::uuid)",
    };
    format!(
        "SELECT task_run_id AS id, ended_at FROM horsies.{leaf} \
         WHERE ended_at <= horsies.horsies_now() - make_interval(days => $1::integer){after} \
         ORDER BY ended_at, task_run_id LIMIT $2::bigint"
    )
}

/// The ids among `$1` (class `$2`, period in days `$3`) whose end is past the
/// cutoff and that no live row names. Pure.
fn eligible_tasks_statement(ends: &str, task_runs: &str) -> String {
    format!(
        "SELECT u.id FROM unnest($1::uuid[]) AS u(id) \
         JOIN horsies.{ends} e ON e.task_run_id = u.id AND e.retention_class_id = $2::smallint \
          AND e.ended_at <= horsies.horsies_now() - make_interval(days => $3::integer) \
         LEFT JOIN horsies.{task_runs} t ON t.id = u.id AND t.retention_class_id = $2::smallint \
         WHERE NOT EXISTS (SELECT 1 FROM horsies.horsies_attempt_queue q WHERE q.task_run_id = u.id) \
           AND NOT EXISTS (SELECT 1 FROM horsies.horsies_run_limit_places q WHERE q.holder_id = u.id) \
           AND NOT EXISTS (SELECT 1 FROM horsies.horsies_run_limit_waiters q WHERE q.subject_id = u.id) \
           AND NOT EXISTS (SELECT 1 FROM horsies.horsies_run_change_waiters q WHERE q.target_id = u.id) \
           AND NOT EXISTS (SELECT 1 FROM horsies.horsies_run_change_notices q WHERE q.target_id = u.id) \
           AND NOT EXISTS (SELECT 1 FROM horsies.horsies_idempotency_keys k \
                           WHERE t.key_digest IS NOT NULL AND k.key_digest = t.key_digest \
                             AND k.subject_id = u.id AND k.state = 1)"
    )
}

/// Purges the ended plain task runs of one task-family range, within the
/// bounds of the options.
///
/// Errors: a statement failed ([`HistoryError::Statement`]); the failed page
/// rolled back, and the pages before it are committed.
pub(super) async fn purge_task_family(job: RangeJob<'_>) -> Result<FamilyOutcome, HistoryError> {
    let page_size = job.options.plain_task_runs_per_batch.get();
    let mut outcome = FamilyOutcome {
        counts: PurgedCounts::default(),
        batches_committed: 0,
        end: PurgeEnd::BoundSpent,
    };
    let mut cursor: Option<EndRow> = None;

    for _page in 0..job.options.max_batches_per_pass.get() {
        let page = read_end_page(job, cursor, page_size).await?;
        let Some(last) = page.last().copied() else {
            outcome.end = PurgeEnd::CandidatesExhausted;
            return Ok(outcome);
        };
        cursor = Some(last);
        match delete_page(job, &page).await? {
            PageEnd::Committed(counts) => {
                outcome.counts = outcome.counts.plus(counts);
                outcome.batches_committed += 1;
            }
            PageEnd::RangeLockHeldByAnotherSession => {
                outcome.end = PurgeEnd::RangeLockHeldByAnotherSession;
                return Ok(outcome);
            }
            PageEnd::RangeLeftPurgeStates => {
                outcome.end = PurgeEnd::RangeLeftPurgeStates;
                return Ok(outcome);
            }
        }
        if page.len() < usize::try_from(page_size).unwrap_or(usize::MAX) {
            outcome.end = PurgeEnd::CandidatesExhausted;
            return Ok(outcome);
        }
    }
    Ok(outcome)
}

async fn read_end_page(
    job: RangeJob<'_>,
    cursor: Option<EndRow>,
    page_size: u32,
) -> Result<Vec<EndRow>, HistoryError> {
    let ends = job.leaves.leaf(TASK_RUN_ENDS)?;
    let deadline = job.pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(job.pool, END_PAGE, deadline).await?;
    let (period, limit) = (job.period_days(), i64::from(page_size));
    let rows = match cursor {
        None => {
            query_unnamed_on(
                &mut conn,
                job.log,
                END_PAGE,
                &end_page_statement(ends, false),
                &[ParameterType::Int4, ParameterType::Int8],
                &[&period, &limit],
                deadline,
            )
            .await?
        }
        Some(last) => {
            query_unnamed_on(
                &mut conn,
                job.log,
                END_PAGE,
                &end_page_statement(ends, true),
                &[
                    ParameterType::Int4,
                    ParameterType::Int8,
                    ParameterType::Timestamptz,
                    ParameterType::Uuid,
                ],
                &[&period, &limit, &last.ended_at, &last.id],
                deadline,
            )
            .await?
        }
    };
    let mut page = Vec::with_capacity(rows.len());
    for row in &rows {
        page.push(EndRow {
            id: unnamed_column(row, END_PAGE, "id")?,
            ended_at: unnamed_column(row, END_PAGE, "ended_at")?,
        });
    }
    Ok(page)
}

async fn delete_page(job: RangeJob<'_>, page: &[EndRow]) -> Result<PageEnd, HistoryError> {
    let deadline = job.batch_deadline();
    let mut conn = checkout_maintenance(job.pool, "purge_delete_task_runs", deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    match delete_page_in(&mut tx, job, page, deadline).await {
        Ok(PageEnd::Committed(counts)) => {
            tx.commit(deadline).await?;
            Ok(PageEnd::Committed(counts))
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
    page: &[EndRow],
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

    let mut deleted = 0_u64;
    if !eligible.is_empty() {
        for (table, id_column) in TASK_TABLES_CHILDREN_FIRST {
            deleted += delete_from(tx, job, table, id_column, &eligible, deadline).await?;
        }
    }
    Ok(PageEnd::Committed(PurgedCounts {
        plain_task_runs: eligible.len(),
        rows: deleted,
        kept: page.len().saturating_sub(eligible.len()),
        ..PurgedCounts::default()
    }))
}
