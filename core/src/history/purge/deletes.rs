//! The delete statements of one purge transaction: the rows of whole runs, or
//! a bounded count of the rows of one run.
//!
//! The rows of a run go children first and the run itself last. A delete in
//! parts keeps the end and the run itself for the transaction that found no
//! other row, so a run with rows left is still found by the next page and
//! still passes the eligibility check.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::num::NonZeroU32;

use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{count_column, query_unnamed_in};
use crate::history::errors::HistoryError;
use crate::history::partitions::catalog::unnamed_column;
use crate::history::purge::leaf_sql::{
    delete_some_statement, delete_statement, holds_one_row_per_run, TASK_TABLES_CHILDREN_FIRST,
    WORKFLOW_TABLES_CHILDREN_FIRST,
};
use crate::history::purge::range::RangeJob;
use perennial_core_db::db::{ParameterType, Transaction, WorkDeadline};

const DELETE_ROWS: &str = "purge_delete_rows";
const DELETE_SOME_ROWS: &str = "purge_delete_some_rows";

/// The runs whose rows a transaction deletes.
#[derive(Debug, Clone, Copy)]
pub(super) struct RunIds<'a> {
    pub(super) workflow_runs: &'a [Uuid],
    pub(super) task_runs: &'a [Uuid],
}

/// The bound on the rows of one transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RowLimit {
    /// Every row of the runs.
    EveryRow,
    /// At most this many rows.
    AtMost(NonZeroU32),
}

/// What a transaction left of its runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RunRows {
    /// No row of the runs is left.
    AllDeleted,
    /// The transaction deleted its bound of rows, and more can be left.
    MoreLeft,
}

/// One fact table of a delete: its name, its id column, and the ids of the runs
/// whose rows go.
type TableRows<'a> = (&'static str, &'static str, &'a [Uuid]);

impl<'a> RunIds<'a> {
    /// The fact tables that hold rows of the runs, children first: the tables
    /// of the task runs, then the tables of the workflow runs. Pure.
    fn tables(self) -> Vec<TableRows<'a>> {
        let of_tasks = TASK_TABLES_CHILDREN_FIRST
            .iter()
            .map(|(table, id_column)| (*table, *id_column, self.task_runs));
        let of_workflows = WORKFLOW_TABLES_CHILDREN_FIRST
            .iter()
            .map(|(table, id_column)| (*table, *id_column, self.workflow_runs));
        of_tasks
            .chain(of_workflows)
            .filter(|(_table, _id_column, ids)| !ids.is_empty())
            .collect()
    }
}

/// Deletes the rows of `runs` inside `tx`, within `limit`. Returns the count of
/// the rows deleted and what is left.
///
/// Errors: a statement failed ([`HistoryError::Statement`]); the caller rolls
/// the transaction back.
pub(super) async fn delete_runs_in(
    tx: &mut Transaction<'_>,
    job: RangeJob<'_>,
    runs: RunIds<'_>,
    limit: RowLimit,
    deadline: WorkDeadline,
) -> Result<(u64, RunRows), HistoryError> {
    let mut deleted = 0_u64;
    match limit {
        RowLimit::EveryRow => {
            for table in runs.tables() {
                deleted += delete_every_row_in(tx, job, table, deadline).await?;
            }
        }
        RowLimit::AtMost(most) => {
            let most = u64::from(most.get());
            let (own_rows, child_rows): (Vec<TableRows<'_>>, Vec<TableRows<'_>>) = runs
                .tables()
                .into_iter()
                .partition(|(table, _id_column, _ids)| holds_one_row_per_run(table));
            for table in child_rows {
                deleted += delete_some_rows_in(tx, job, table, most - deleted, deadline).await?;
                if deleted >= most {
                    return Ok((deleted, RunRows::MoreLeft));
                }
            }
            for table in own_rows {
                deleted += delete_every_row_in(tx, job, table, deadline).await?;
            }
        }
    }
    Ok((deleted, RunRows::AllDeleted))
}

/// Deletes every row of `table` for its ids. Returns the count.
async fn delete_every_row_in(
    tx: &mut Transaction<'_>,
    job: RangeJob<'_>,
    table: TableRows<'_>,
    deadline: WorkDeadline,
) -> Result<u64, HistoryError> {
    let (table, id_column, ids) = table;
    let sql = delete_statement(job.leaves, table, id_column)?;
    let ids_value = ids.to_vec();
    let class = job.range.retention_class_id;
    let rows = query_unnamed_in(
        tx,
        job.log,
        DELETE_ROWS,
        &sql,
        &[ParameterType::UuidArray, ParameterType::Int2],
        &[&ids_value, &class],
        deadline,
    )
    .await?;
    removed_of(&rows, DELETE_ROWS)
}

/// Deletes at most `most` rows of `table` for its ids. Returns the count.
async fn delete_some_rows_in(
    tx: &mut Transaction<'_>,
    job: RangeJob<'_>,
    table: TableRows<'_>,
    most: u64,
    deadline: WorkDeadline,
) -> Result<u64, HistoryError> {
    let (table, id_column, ids) = table;
    let sql = delete_some_statement(job.leaves, table, id_column)?;
    let ids_value = ids.to_vec();
    let class = job.range.retention_class_id;
    let most = i64::try_from(most).unwrap_or(i64::MAX);
    let rows = query_unnamed_in(
        tx,
        job.log,
        DELETE_SOME_ROWS,
        &sql,
        &[
            ParameterType::UuidArray,
            ParameterType::Int2,
            ParameterType::Int8,
        ],
        &[&ids_value, &class, &most],
        deadline,
    )
    .await?;
    removed_of(&rows, DELETE_SOME_ROWS)
}

/// The count of the one row that a delete statement answers.
fn removed_of(
    rows: &[perennial_core_db::db::Row],
    statement: &'static str,
) -> Result<u64, HistoryError> {
    let row = rows.first().ok_or_else(|| {
        ContractBreach::impossible(
            format!("the statement {statement}"),
            "it answered no count of the rows that it deleted",
        )
    })?;
    let removed: i64 = unnamed_column(row, statement, "removed")?;
    Ok(count_column(statement, "removed", removed)?)
}
