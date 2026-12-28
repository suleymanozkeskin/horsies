//! What already stands when a coverage pass begins, read in two statements for all classes.
//!
//! The pass uses it only to leave out work: a class partition or a window that stands needs no
//! statement of its own. A part that is not in this read goes the full way, which reads its
//! state again under the DDL lock. So a read that is out of date creates nothing: a part that
//! went away after it is made by the next pass.

use std::collections::{HashMap, HashSet};

use chrono::NaiveDate;
use uuid::Uuid;

use crate::broker::core_rows::{column, query_on, StatementLog};
use crate::core::history::ddl::classes::{class_partition_name, ClassPartitionPlan};
use crate::core::history::ddl::runtime_names::period_leaf_name;
use crate::core::history::errors::HistoryError;
use crate::core::history::names::{fact_tables_for_family, FactTableSpec};
use crate::core::history::outcomes::RangeState;
use crate::core::history::partitions::catalog::{
    checkout_maintenance, decode_partition_range_row, RetentionClassRow,
};
use crate::core::history::periods::boundary_uuid;
use crate::db::{CorePool, ParameterType, TypedStatement, WorkDeadline, PERENNIAL_SCHEMA};

static READ_ATTACHED_PARTITIONS: TypedStatement = TypedStatement::new(
    "partition_read_attached_partitions",
    "SELECT c.relname::text AS partition_name, p.relname::text AS parent_name \
     FROM unnest($1::text[]) AS q(name) \
     JOIN pg_namespace n ON n.nspname = $2 \
     JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = q.name \
     JOIN pg_inherits i ON i.inhrelid = c.oid \
     JOIN pg_class p ON p.oid = i.inhparent",
    &[ParameterType::TextArray, ParameterType::Text],
);

static READ_RANGES_OF_WINDOWS: TypedStatement = TypedStatement::new(
    "partition_read_ranges_of_windows",
    "SELECT r.range_id, r.retention_class_id, r.lower_id, r.upper_id, \
            r.state, r.closed_at, r.purged_at, r.dropped_at \
     FROM unnest($1::int2[], $2::uuid[]) AS w(retention_class_id, lower_id) \
     JOIN perennial.perennial_partition_ranges r \
       ON r.retention_class_id = w.retention_class_id AND r.lower_id = w.lower_id",
    &[ParameterType::Int2Array, ParameterType::UuidArray],
);

/// A window of a period class, named by its first day.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ClassWindowStart {
    pub(super) class: RetentionClassRow,
    pub(super) lower_date: NaiveDate,
}

/// The attached partitions and the ranges that take leaves, at one moment.
#[derive(Debug, Default)]
pub(super) struct StandingPartitions {
    /// The name of each attached partition, with the name of its parent.
    parent_of: HashMap<String, String>,
    /// The recorded ranges in the state open or pinned: class and lower id.
    ranges_with_leaves: HashSet<(i16, Uuid)>,
}

impl StandingPartitions {
    /// Knows no partition: every part goes the full way.
    pub(super) fn unknown() -> Self {
        Self::default()
    }

    /// Reads the class partitions of `classes`, and the leaves and the ranges of `windows`.
    /// Writes nothing and takes no lock on a table of the engine beyond the read.
    ///
    /// Errors: a statement failed, or a range row has a state outside its set.
    pub(super) async fn read(
        pool: &CorePool,
        log: StatementLog,
        classes: &[RetentionClassRow],
        windows: &[ClassWindowStart],
        deadline: WorkDeadline,
    ) -> Result<Self, HistoryError> {
        if classes.is_empty() {
            return Ok(Self::unknown());
        }
        let names = partition_names(classes, windows);
        let schema = PERENNIAL_SCHEMA;
        let mut conn =
            checkout_maintenance(pool, READ_ATTACHED_PARTITIONS.name(), deadline).await?;
        let bound = READ_ATTACHED_PARTITIONS
            .bind()
            .value(&names)
            .value(&schema)
            .finish();
        let mut parent_of = HashMap::with_capacity(names.len());
        for row in &query_on(&mut conn, log, &bound, deadline).await? {
            let _same_name: Option<String> = parent_of.insert(
                column(row, &READ_ATTACHED_PARTITIONS, "partition_name")?,
                column(row, &READ_ATTACHED_PARTITIONS, "parent_name")?,
            );
        }
        let class_ids: Vec<i16> = windows
            .iter()
            .map(|window| window.class.retention_class_id)
            .collect();
        let lower_ids: Vec<Uuid> = windows
            .iter()
            .map(|window| boundary_uuid(window.lower_date))
            .collect();
        let bound = READ_RANGES_OF_WINDOWS
            .bind()
            .value(&class_ids)
            .value(&lower_ids)
            .finish();
        let mut ranges_with_leaves = HashSet::with_capacity(windows.len());
        for row in &query_on(&mut conn, log, &bound, deadline).await? {
            let range = decode_partition_range_row(row, &READ_RANGES_OF_WINDOWS)?;
            match range.state {
                RangeState::Open | RangeState::Pinned { .. } => {
                    let _new =
                        ranges_with_leaves.insert((range.retention_class_id, range.lower_id));
                }
                RangeState::Closed { .. }
                | RangeState::Detaching { .. }
                | RangeState::Dropped { .. } => {}
            }
        }
        Ok(Self {
            parent_of,
            ranges_with_leaves,
        })
    }

    /// Whether the class partition of `plan` is attached to its fact table. Pure.
    pub(super) fn has_class_partition(&self, plan: &ClassPartitionPlan) -> bool {
        self.is_attached(plan.class_partition.as_str(), plan.parent.as_str())
    }

    /// Whether the range of the window is recorded and takes leaves, and the leaf of each table
    /// of `tables` is attached. Pure.
    pub(super) fn has_window(&self, window: ClassWindowStart, tables: &[FactTableSpec]) -> bool {
        let class_id = window.class.retention_class_id;
        self.ranges_with_leaves
            .contains(&(class_id, boundary_uuid(window.lower_date)))
            && tables.iter().all(|spec| {
                let leaf = period_leaf_name(spec.table_name, class_id, window.lower_date);
                let parent = class_partition_name(spec.table_name, class_id);
                match (leaf, parent) {
                    (Ok(leaf), Ok(parent)) => self.is_attached(leaf.as_str(), parent.as_str()),
                    (Err(_), _) | (_, Err(_)) => false,
                }
            })
    }

    fn is_attached(&self, partition: &str, parent: &str) -> bool {
        self.parent_of
            .get(partition)
            .is_some_and(|found| found == parent)
    }
}

/// The names of the class partitions of `classes` and of the leaves of `windows`. A name that
/// cannot be built is left out: the full way of its part reports why. Pure.
fn partition_names(classes: &[RetentionClassRow], windows: &[ClassWindowStart]) -> Vec<String> {
    let of_classes = classes.iter().flat_map(|class| {
        fact_tables_for_family(class.family)
            .iter()
            .map(|spec| class_partition_name(spec.table_name, class.retention_class_id))
    });
    let of_windows = windows.iter().flat_map(|window| {
        fact_tables_for_family(window.class.family)
            .iter()
            .map(|spec| {
                period_leaf_name(
                    spec.table_name,
                    window.class.retention_class_id,
                    window.lower_date,
                )
            })
    });
    of_classes
        .chain(of_windows)
        .filter_map(Result::ok)
        .map(|name| name.as_str().to_owned())
        .collect()
}
