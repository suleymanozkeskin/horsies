//! The ranges that a purge pass may purge, and the leaf names of one range.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, NaiveDate, Utc};
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{column, query_on, StatementLog};
use crate::broker::registries::RetentionFamily;
use crate::core::history::ddl::runtime_names::period_leaf_name;
use crate::core::history::errors::HistoryError;
use crate::core::history::names::fact_tables_for_family;
use crate::core::history::outcomes::RangeState;
use crate::core::history::partitions::catalog::{checkout_maintenance, family_of_class};
use crate::core::history::periods::{first_day_of_range, sql_days};
use crate::core::history::purge::options::PurgeOptions;
use crate::db::{CorePool, PartitionDdlBound, SqlIdentifier, TypedStatement, WorkDeadline};

/// The ranges of period classes that qualify for a purge now: open or pinned
/// ranges past `upper + period` (the period of their class has passed since
/// the end of the range), and closed ranges past the same point whose own
/// drop is more than one leaf width away (`closed_at + period > now +
/// leaf`). Oldest range first.
static PURGE_CANDIDATE_RANGES: TypedStatement = TypedStatement::new(
    "purge_candidate_ranges",
    concat!(
        "SELECT p.range_id, p.retention_class_id, p.lower_id, p.upper_id, \
                p.state, p.closed_at, p.purged_at, p.dropped_at, \
                c.family, c.period_days \
         FROM perennial.perennial_partition_ranges p \
         JOIN perennial.perennial_retention_classes c \
           ON c.retention_class_id = p.retention_class_id \
         WHERE c.kind = 1 \
           AND perennial.perennial_now() >= perennial.perennial_uuid_time(p.upper_id) + ",
        sql_days!("c.period_days"),
        " AND (p.state IN (1, 5) \
                OR (p.state = 2 AND p.closed_at + ",
        sql_days!("c.period_days"),
        " > perennial.perennial_now() + ",
        sql_days!("c.leaf_days"),
        ")) ORDER BY p.range_id",
    ),
    &[],
);

/// One range that qualifies for a purge, as the candidate read found it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct PurgeRange {
    pub(super) range_id: i32,
    pub(super) retention_class_id: i16,
    pub(super) lower_id: Uuid,
    pub(super) upper_id: Uuid,
    pub(super) lower_date: NaiveDate,
    pub(super) state: RangeState,
    pub(super) family: RetentionFamily,
    pub(super) period_days: i16,
}

/// Reads every range that qualifies for a purge, oldest first.
pub(super) async fn list_purge_ranges(
    pool: &CorePool,
    log: StatementLog,
) -> Result<Vec<PurgeRange>, HistoryError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, PURGE_CANDIDATE_RANGES.name(), deadline).await?;
    let bound = PURGE_CANDIDATE_RANGES.bind().finish();
    let rows = query_on(&mut conn, log, &bound, deadline).await?;
    drop(conn);

    let statement = &PURGE_CANDIDATE_RANGES;
    let mut ranges = Vec::with_capacity(rows.len());
    for row in &rows {
        let range_id: i32 = column(row, statement, "range_id")?;
        let retention_class_id: i16 = column(row, statement, "retention_class_id")?;
        let state_code: i16 = column(row, statement, "state")?;
        let closed_at: Option<DateTime<Utc>> = column(row, statement, "closed_at")?;
        let purged_at: Option<DateTime<Utc>> = column(row, statement, "purged_at")?;
        let dropped_at: Option<DateTime<Utc>> = column(row, statement, "dropped_at")?;
        let lower_id: Uuid = column(row, statement, "lower_id")?;
        ranges.push(PurgeRange {
            range_id,
            retention_class_id,
            lower_id,
            upper_id: column(row, statement, "upper_id")?,
            lower_date: first_day_of_range(&format!("id range {range_id}"), lower_id)?,
            state: RangeState::from_stored(range_id, state_code, closed_at, purged_at, dropped_at)?,
            family: family_of_class(row, statement, retention_class_id)?,
            period_days: column(row, statement, "period_days")?,
        });
    }
    Ok(ranges)
}

/// The leaf names of one range, one per fact table of its family.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RangeLeaves {
    leaves: Vec<(&'static str, SqlIdentifier)>,
}

impl RangeLeaves {
    /// The leaves of `range`: six for a task class, fourteen for a workflow
    /// class.
    ///
    /// Errors: a leaf name that is not a valid identifier.
    pub(super) fn of(range: &PurgeRange) -> Result<RangeLeaves, HistoryError> {
        let mut leaves = Vec::new();
        for spec in fact_tables_for_family(range.family) {
            let leaf =
                period_leaf_name(spec.table_name, range.retention_class_id, range.lower_date)?;
            leaves.push((spec.table_name, leaf));
        }
        Ok(RangeLeaves { leaves })
    }

    /// The leaf of `table`.
    ///
    /// Errors: the family of the range has no such table (a defect of the
    /// caller).
    pub(super) fn leaf(&self, table: &'static str) -> Result<&str, ContractBreach> {
        self.leaves
            .iter()
            .find(|(name, _leaf)| *name == table)
            .map(|(_name, leaf)| leaf.as_str())
            .ok_or_else(|| {
                ContractBreach::fact_missing("an id range in a purge", format!("leaf of {table}"))
            })
    }

    /// Every leaf name of the range, in the order of the fact tables.
    pub(super) fn names(&self) -> Vec<&str> {
        self.leaves
            .iter()
            .map(|(_name, leaf)| leaf.as_str())
            .collect()
    }
}

/// The inputs that every step of one range pass shares.
#[derive(Clone, Copy)]
pub(super) struct RangeJob<'a> {
    pub(super) pool: &'a CorePool,
    pub(super) log: StatementLog,
    pub(super) range: &'a PurgeRange,
    pub(super) leaves: &'a RangeLeaves,
    pub(super) options: &'a PurgeOptions,
}

impl RangeJob<'_> {
    /// The retention period of the range's class, in days, as the integer that
    /// the statements bind.
    pub(super) fn period_days(&self) -> i32 {
        i32::from(self.range.period_days)
    }

    /// The deadline of one delete transaction. Reads the clock.
    pub(super) fn batch_deadline(&self) -> WorkDeadline {
        WorkDeadline::partition_ddl(PartitionDdlBound::ServerStatementTimeout(
            self.options.batch_unit_bound(),
        ))
    }
}
