//! Canonical PostgreSQL table names, partition key columns, and leaf storage
//! profiles for all partitioned fact tables, catalog tables, and event feed
//! tables.

use perennial_core_db::db::LeafStorageProfile;
use perennial_core_model::core::declarations::RetentionFamily;

/// The workflow run table name.
pub const WORKFLOW_RUNS_TABLE: &str = "perennial_workflow_runs";

/// The sequenced event feed table name.
pub const FEED_EVENTS: &str = "perennial_feed_events";

/// Specification of one partitioned fact table: its parent relation name,
/// UUID range partition key column, and leaf storage parameter profile.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FactTableSpec {
    pub table_name: &'static str,
    pub id_column: &'static str,
    pub storage: LeafStorageProfile,
}

/// The fact table of `family` that holds the run rows themselves. Pure.
pub(crate) const fn run_rows_table(family: RetentionFamily) -> &'static str {
    match family {
        RetentionFamily::Task => "perennial_task_runs",
        RetentionFamily::Workflow => "perennial_workflow_runs",
    }
}

/// Whether `table` holds the run rows of its family. Pure.
pub(crate) fn holds_run_rows(table: &str) -> bool {
    [RetentionFamily::Task, RetentionFamily::Workflow]
        .into_iter()
        .any(|family| run_rows_table(family) == table)
}

/// The 6 task fact tables partitioned by `LIST (retention_class_id)` then
/// `RANGE (<id_column>)`.
pub const TASK_FACT_TABLES: [FactTableSpec; 6] = [
    FactTableSpec {
        table_name: "perennial_task_runs",
        id_column: "id",
        storage: LeafStorageProfile::AppendOnly,
    },
    FactTableSpec {
        table_name: "perennial_task_run_ends",
        id_column: "task_run_id",
        storage: LeafStorageProfile::AppendOnly,
    },
    FactTableSpec {
        table_name: "perennial_task_run_superseded_attempts",
        id_column: "task_run_id",
        storage: LeafStorageProfile::AppendOnly,
    },
    FactTableSpec {
        table_name: "perennial_task_run_output",
        id_column: "task_run_id",
        storage: LeafStorageProfile::AppendOnly,
    },
    FactTableSpec {
        table_name: "perennial_task_run_published_values",
        id_column: "task_run_id",
        storage: LeafStorageProfile::AppendOnly,
    },
    FactTableSpec {
        table_name: "perennial_attempt_drain_releases",
        id_column: "task_run_id",
        storage: LeafStorageProfile::AppendOnly,
    },
];

/// The 7 workflow fact tables partitioned by `LIST (retention_class_id)` then
/// `RANGE (<id_column>)`.
pub const WORKFLOW_FACT_TABLES: [FactTableSpec; 7] = [
    FactTableSpec {
        table_name: "perennial_workflow_runs",
        id_column: "id",
        storage: LeafStorageProfile::WorkflowRuns,
    },
    FactTableSpec {
        table_name: "perennial_workflow_run_steps",
        id_column: "workflow_run_id",
        storage: LeafStorageProfile::WorkflowRunSteps,
    },
    FactTableSpec {
        table_name: "perennial_workflow_run_signals",
        id_column: "workflow_run_id",
        storage: LeafStorageProfile::WorkflowRunSignals,
    },
    FactTableSpec {
        table_name: "perennial_workflow_run_signal_replies",
        id_column: "workflow_run_id",
        storage: LeafStorageProfile::AppendOnly,
    },
    FactTableSpec {
        table_name: "perennial_workflow_run_published_values",
        id_column: "workflow_run_id",
        storage: LeafStorageProfile::AppendOnly,
    },
    FactTableSpec {
        table_name: "perennial_workflow_run_wake_ups",
        id_column: "workflow_run_id",
        storage: LeafStorageProfile::AppendOnly,
    },
    FactTableSpec {
        table_name: "perennial_workflow_run_events",
        id_column: "workflow_run_id",
        storage: LeafStorageProfile::AppendOnly,
    },
];

/// All 13 fact tables (the 6 task fact tables followed by the 7 workflow fact
/// tables).
pub const ALL_FACT_TABLES: [FactTableSpec; 13] = [
    TASK_FACT_TABLES[0],
    TASK_FACT_TABLES[1],
    TASK_FACT_TABLES[2],
    TASK_FACT_TABLES[3],
    TASK_FACT_TABLES[4],
    TASK_FACT_TABLES[5],
    WORKFLOW_FACT_TABLES[0],
    WORKFLOW_FACT_TABLES[1],
    WORKFLOW_FACT_TABLES[2],
    WORKFLOW_FACT_TABLES[3],
    WORKFLOW_FACT_TABLES[4],
    WORKFLOW_FACT_TABLES[5],
    WORKFLOW_FACT_TABLES[6],
];

/// The fact table whose leaf the drop of an id range takes first, in both families. A
/// transaction that holds this leaf of a range holds off the drop before it takes any leaf.
pub const FIRST_TABLE_OF_A_DROP: &str = ALL_FACT_TABLES[0].table_name;

/// Returns the fact tables that carry partitions for a retention class of
/// `family`.
///
/// - [`RetentionFamily::Task`] covers the 6 task fact tables.
/// - [`RetentionFamily::Workflow`] covers all 13 fact tables: the 7 workflow
///   fact tables plus the 6 task fact tables for workflow-owned step task runs
///   and hook task runs that inherit their root workflow's retention class.
pub const fn fact_tables_for_family(family: RetentionFamily) -> &'static [FactTableSpec] {
    match family {
        RetentionFamily::Task => &TASK_FACT_TABLES,
        RetentionFamily::Workflow => &ALL_FACT_TABLES,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fact_table_counts_and_storage_profiles_are_exact() {
        assert_eq!(TASK_FACT_TABLES.len(), 6);
        assert_eq!(WORKFLOW_FACT_TABLES.len(), 7);
        assert_eq!(ALL_FACT_TABLES.len(), 13);
        assert_eq!(fact_tables_for_family(RetentionFamily::Task).len(), 6);
        assert_eq!(fact_tables_for_family(RetentionFamily::Workflow).len(), 13);

        for spec in TASK_FACT_TABLES {
            assert_eq!(spec.storage, LeafStorageProfile::AppendOnly);
        }
        assert_eq!(
            WORKFLOW_FACT_TABLES[0].storage,
            LeafStorageProfile::WorkflowRuns
        );
        assert_eq!(
            WORKFLOW_FACT_TABLES[1].storage,
            LeafStorageProfile::WorkflowRunSteps
        );
        assert_eq!(
            WORKFLOW_FACT_TABLES[2].storage,
            LeafStorageProfile::WorkflowRunSignals
        );
        assert_eq!(WORKFLOW_FACT_TABLES[1].storage.fillfactor(), 63);
    }
}
