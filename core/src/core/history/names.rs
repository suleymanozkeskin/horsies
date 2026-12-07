//! Canonical PostgreSQL table names, partition key columns, and leaf storage
//! profiles for all partitioned fact tables, catalog tables, and event feed
//! tables.

use crate::broker::registries::RetentionFamily;
use crate::db::{LeafStorageProfile, MAX_IDENTIFIER_BYTES};

/// PostgreSQL `NAMEDATALEN - 1`. Longer names are silently truncated.
pub const POSTGRES_IDENTIFIER_LIMIT: usize = MAX_IDENTIFIER_BYTES;

/// Retention catalog and queue table names.
pub const RETENTION_CLASSES: &str = "horsies_retention_classes";
pub const PARTITION_RANGES: &str = "horsies_partition_ranges";
pub const ATTEMPT_QUEUE: &str = "horsies_attempt_queue";
pub const WAKE_UP_QUEUE: &str = "horsies_wake_up_queue";
pub const WORKFLOW_RUNS_TABLE: &str = "horsies_workflow_runs";

/// Sequenced event feed table names.
pub const FEED_EVENTS: &str = "horsies_feed_events";
pub const FEED_LEAVES: &str = "horsies_feed_leaves";
pub const FEED_COUNTER: &str = "horsies_feed_counter";
pub const FEED_READERS: &str = "horsies_feed_readers";

/// Specification of one partitioned fact table: its parent relation name,
/// UUID range partition key column, and leaf storage parameter profile.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FactTableSpec {
    pub table_name: &'static str,
    pub id_column: &'static str,
    pub storage: LeafStorageProfile,
}

/// The 5 task fact tables partitioned by `LIST (retention_class_id)` then
/// `RANGE (<id_column>)`.
pub const TASK_FACT_TABLES: [FactTableSpec; 5] = [
    FactTableSpec {
        table_name: "horsies_task_runs",
        id_column: "id",
        storage: LeafStorageProfile::AppendOnly,
    },
    FactTableSpec {
        table_name: "horsies_task_run_ends",
        id_column: "task_run_id",
        storage: LeafStorageProfile::AppendOnly,
    },
    FactTableSpec {
        table_name: "horsies_task_run_superseded_attempts",
        id_column: "task_run_id",
        storage: LeafStorageProfile::AppendOnly,
    },
    FactTableSpec {
        table_name: "horsies_task_run_output",
        id_column: "task_run_id",
        storage: LeafStorageProfile::AppendOnly,
    },
    FactTableSpec {
        table_name: "horsies_task_run_published_values",
        id_column: "task_run_id",
        storage: LeafStorageProfile::AppendOnly,
    },
];

/// The 8 workflow fact tables partitioned by `LIST (retention_class_id)` then
/// `RANGE (<id_column>)`.
pub const WORKFLOW_FACT_TABLES: [FactTableSpec; 8] = [
    FactTableSpec {
        table_name: "horsies_workflow_runs",
        id_column: "id",
        storage: LeafStorageProfile::WorkflowRuns,
    },
    FactTableSpec {
        table_name: "horsies_workflow_run_steps",
        id_column: "workflow_run_id",
        storage: LeafStorageProfile::WorkflowRunSteps,
    },
    FactTableSpec {
        table_name: "horsies_workflow_run_step_outcomes",
        id_column: "workflow_run_id",
        storage: LeafStorageProfile::AppendOnly,
    },
    FactTableSpec {
        table_name: "horsies_workflow_run_signals",
        id_column: "workflow_run_id",
        storage: LeafStorageProfile::WorkflowRunSignals,
    },
    FactTableSpec {
        table_name: "horsies_workflow_run_signal_replies",
        id_column: "workflow_run_id",
        storage: LeafStorageProfile::AppendOnly,
    },
    FactTableSpec {
        table_name: "horsies_workflow_run_published_values",
        id_column: "workflow_run_id",
        storage: LeafStorageProfile::AppendOnly,
    },
    FactTableSpec {
        table_name: "horsies_workflow_run_wake_ups",
        id_column: "workflow_run_id",
        storage: LeafStorageProfile::AppendOnly,
    },
    FactTableSpec {
        table_name: "horsies_workflow_run_events",
        id_column: "workflow_run_id",
        storage: LeafStorageProfile::AppendOnly,
    },
];

/// All 13 fact tables (the 5 task fact tables followed by the 8 workflow fact
/// tables).
pub const ALL_FACT_TABLES: [FactTableSpec; 13] = [
    TASK_FACT_TABLES[0],
    TASK_FACT_TABLES[1],
    TASK_FACT_TABLES[2],
    TASK_FACT_TABLES[3],
    TASK_FACT_TABLES[4],
    WORKFLOW_FACT_TABLES[0],
    WORKFLOW_FACT_TABLES[1],
    WORKFLOW_FACT_TABLES[2],
    WORKFLOW_FACT_TABLES[3],
    WORKFLOW_FACT_TABLES[4],
    WORKFLOW_FACT_TABLES[5],
    WORKFLOW_FACT_TABLES[6],
    WORKFLOW_FACT_TABLES[7],
];

/// Returns the fact tables that carry partitions for a retention class of
/// `family`.
///
/// - [`RetentionFamily::Task`] covers the 5 task fact tables.
/// - [`RetentionFamily::Workflow`] covers all 13 fact tables: the 8 workflow
///   fact tables plus the 5 task fact tables for workflow-owned step task runs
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
        assert_eq!(TASK_FACT_TABLES.len(), 5);
        assert_eq!(WORKFLOW_FACT_TABLES.len(), 8);
        assert_eq!(ALL_FACT_TABLES.len(), 13);
        assert_eq!(fact_tables_for_family(RetentionFamily::Task).len(), 5);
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
            WORKFLOW_FACT_TABLES[3].storage,
            LeafStorageProfile::WorkflowRunSignals
        );
        assert_eq!(WORKFLOW_FACT_TABLES[1].storage.fillfactor(), 63);
    }
}
