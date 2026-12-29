//! The names of the fact tables that purge statements address, and the
//! statement texts that name a leaf of one range.
//!
//! A statement that names rows of one range names their leaf, with every
//! column of the leaf's primary key. The leaf names come from
//! [`super::range::RangeLeaves`], which builds them from validated
//! identifiers, so the text carries no value of the caller.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::core::history::errors::HistoryError;
use crate::core::history::names::WORKFLOW_RUNS_TABLE;
use crate::core::history::purge::range::RangeLeaves;

pub(super) const TASK_RUNS: &str = "perennial_task_runs";
pub(super) const TASK_RUN_ENDS: &str = "perennial_task_run_ends";

/// The task fact tables with their id columns, children first: the order of
/// a delete.
pub(super) const TASK_TABLES_CHILDREN_FIRST: [(&str, &str); 6] = [
    ("perennial_task_run_output", "task_run_id"),
    ("perennial_task_run_published_values", "task_run_id"),
    ("perennial_task_run_superseded_attempts", "task_run_id"),
    ("perennial_attempt_drain_releases", "task_run_id"),
    (TASK_RUN_ENDS, "task_run_id"),
    (TASK_RUNS, "id"),
];

/// The workflow fact tables with their id columns, children first, the
/// workflow runs last.
pub(super) const WORKFLOW_TABLES_CHILDREN_FIRST: [(&str, &str); 8] = [
    ("perennial_workflow_run_signal_replies", "workflow_run_id"),
    ("perennial_workflow_run_signals", "workflow_run_id"),
    ("perennial_workflow_run_published_values", "workflow_run_id"),
    ("perennial_workflow_run_step_outcomes", "workflow_run_id"),
    ("perennial_workflow_run_steps", "workflow_run_id"),
    ("perennial_workflow_run_wake_ups", "workflow_run_id"),
    ("perennial_workflow_run_events", "workflow_run_id"),
    (WORKFLOW_RUNS_TABLE, "id"),
];

/// Whether `table` holds one row for each run: the run itself, or its end. The
/// other fact tables hold any count of rows for one run. Pure.
pub(super) fn holds_one_row_per_run(table: &str) -> bool {
    [TASK_RUN_ENDS, TASK_RUNS, WORKFLOW_RUNS_TABLE].contains(&table)
}

/// The name suffix of the leaf-local index of the roots of ended trees (on
/// the workflow runs leaf).
pub(super) const INDEX_ROOTS_SUFFIX: &str = "_purge_roots";
/// The name suffix of the leaf-local index that expands a root to its
/// descendants (on the workflow runs leaf).
pub(super) const INDEX_TREE_SUFFIX: &str = "_purge_tree";
/// The name suffix of the leaf-local index of the task runs that a workflow
/// run owns (on the task runs leaf).
pub(super) const INDEX_OWNER_SUFFIX: &str = "_purge_owner";
/// The name suffix of the leaf-local index of the ended plain task runs (on
/// the task run ends leaf).
pub(super) const INDEX_ENDED_SUFFIX: &str = "_purge_ended";

/// One leaf-local index that a purge builds on a leaf of a pinned range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct LeafIndex {
    pub(super) name: String,
    /// The leaf that carries the index.
    pub(super) leaf: String,
    pub(super) create_sql: String,
}

/// The leaf-local indexes of a workflow-family range: two on the workflow
/// runs leaf and one on the task runs leaf. Pure.
///
/// Errors: the range has no workflow leaves (a defect of the caller).
pub(super) fn workflow_family_indexes(
    leaves: &RangeLeaves,
) -> Result<Vec<LeafIndex>, HistoryError> {
    let workflow_runs = leaves.leaf(WORKFLOW_RUNS_TABLE)?;
    let task_runs = leaves.leaf(TASK_RUNS)?;
    let roots = format!("{workflow_runs}{INDEX_ROOTS_SUFFIX}");
    let tree = format!("{workflow_runs}{INDEX_TREE_SUFFIX}");
    let owner = format!("{task_runs}{INDEX_OWNER_SUFFIX}");
    Ok(vec![
        LeafIndex {
            create_sql: format!(
                "CREATE INDEX CONCURRENTLY {roots} ON perennial.{workflow_runs} (ended_at, id) \
                 WHERE depth = 0 AND ended_at IS NOT NULL"
            ),
            leaf: workflow_runs.to_owned(),
            name: roots,
        },
        LeafIndex {
            create_sql: format!(
                "CREATE INDEX CONCURRENTLY {tree} ON perennial.{workflow_runs} \
                 (root_workflow_run_id, id) WHERE depth > 0"
            ),
            leaf: workflow_runs.to_owned(),
            name: tree,
        },
        LeafIndex {
            create_sql: format!(
                "CREATE INDEX CONCURRENTLY {owner} ON perennial.{task_runs} (workflow_run_id, id) \
                 WHERE workflow_run_id IS NOT NULL"
            ),
            leaf: task_runs.to_owned(),
            name: owner,
        },
    ])
}

/// The leaf-local index of a task-family range: one on the task run ends
/// leaf. Pure.
///
/// Errors: the range has no task run ends leaf (a defect of the caller).
pub(super) fn task_family_indexes(leaves: &RangeLeaves) -> Result<Vec<LeafIndex>, HistoryError> {
    let ends = leaves.leaf(TASK_RUN_ENDS)?;
    let ended = format!("{ends}{INDEX_ENDED_SUFFIX}");
    Ok(vec![LeafIndex {
        create_sql: format!(
            "CREATE INDEX CONCURRENTLY {ended} ON perennial.{ends} (ended_at, task_run_id)"
        ),
        leaf: ends.to_owned(),
        name: ended,
    }])
}

/// The delete statement of one fact table of a range, as the count of the
/// rows that it removed. `$1`: the ids; `$2`: the retention class. Pure.
///
/// Errors: the range has no leaf of `table` (a defect of the caller).
pub(super) fn delete_statement(
    leaves: &RangeLeaves,
    table: &'static str,
    id_column: &'static str,
) -> Result<String, HistoryError> {
    let leaf = leaves.leaf(table)?;
    Ok(format!(
        "WITH removed AS ( \
             DELETE FROM perennial.{leaf} \
             WHERE {id_column} = ANY($1::uuid[]) AND retention_class_id = $2::smallint \
             RETURNING 1 \
         ) SELECT count(*)::bigint AS removed FROM removed"
    ))
}

/// As [`delete_statement`], for at most `$3` rows. The rows are found by their
/// place in the leaf (`ctid`), which has no other writer: every run of `$1`
/// ended. Pure.
///
/// Errors: the range has no leaf of `table` (a defect of the caller).
pub(super) fn delete_some_statement(
    leaves: &RangeLeaves,
    table: &'static str,
    id_column: &'static str,
) -> Result<String, HistoryError> {
    let leaf = leaves.leaf(table)?;
    Ok(format!(
        "WITH removed AS ( \
             DELETE FROM perennial.{leaf} \
             WHERE ctid = ANY (ARRAY( \
                 SELECT d.ctid FROM perennial.{leaf} d \
                 WHERE d.{id_column} = ANY($1::uuid[]) \
                   AND d.retention_class_id = $2::smallint \
                 LIMIT $3::bigint)) \
             RETURNING 1 \
         ) SELECT count(*)::bigint AS removed FROM removed"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::history::names::ALL_FACT_TABLES;

    #[test]
    fn the_delete_order_names_every_fact_table_once_and_ends_with_the_runs() {
        let mut ordered: Vec<&str> = TASK_TABLES_CHILDREN_FIRST
            .iter()
            .chain(WORKFLOW_TABLES_CHILDREN_FIRST.iter())
            .map(|(table, _column)| *table)
            .collect();
        assert_eq!(TASK_TABLES_CHILDREN_FIRST[5].0, TASK_RUNS);
        assert_eq!(WORKFLOW_TABLES_CHILDREN_FIRST[7].0, WORKFLOW_RUNS_TABLE);
        ordered.sort_unstable();
        let mut expected: Vec<&str> = ALL_FACT_TABLES.iter().map(|spec| spec.table_name).collect();
        expected.sort_unstable();
        assert_eq!(ordered, expected);
    }

    /// A delete of the rows of one run in parts keeps the end and the run
    /// itself for its last transaction.
    #[test]
    fn only_the_runs_and_their_ends_hold_one_row_for_each_run() {
        let one_row: Vec<&str> = TASK_TABLES_CHILDREN_FIRST
            .iter()
            .chain(WORKFLOW_TABLES_CHILDREN_FIRST.iter())
            .map(|(table, _column)| *table)
            .filter(|table| holds_one_row_per_run(table))
            .collect();
        assert_eq!(one_row, [TASK_RUN_ENDS, TASK_RUNS, WORKFLOW_RUNS_TABLE]);
    }

    #[test]
    fn the_id_column_of_each_table_is_the_column_of_its_spec() {
        for (table, column) in TASK_TABLES_CHILDREN_FIRST
            .iter()
            .chain(WORKFLOW_TABLES_CHILDREN_FIRST.iter())
        {
            let spec = ALL_FACT_TABLES
                .iter()
                .find(|spec| spec.table_name == *table)
                .expect("a fact table");
            assert_eq!(spec.id_column, *column, "{table}");
        }
    }
}
