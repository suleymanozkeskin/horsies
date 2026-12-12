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

use crate::broker::core_rows::{column, query_on, StatementLog};
use crate::broker::registries::RetentionFamily;
use crate::core::history::ddl::runtime_names::period_leaf_name;
use crate::core::history::errors::HistoryError;
use crate::core::history::names::fact_tables_for_family;
use crate::core::history::outcomes::RangeState;
use crate::core::history::partitions::catalog::{checkout_maintenance, decode_family};
use crate::core::history::periods::uuid_utc_date;
use crate::core::history::purge::options::PurgeOptions;
use crate::db::{
    CorePool, ParameterType, PartitionDdlBound, SqlIdentifier, TypedStatement, WorkDeadline,
};

/// The ranges of period classes that qualify for a purge now: open or pinned
/// ranges past `upper + period` (the period of their class has passed since
/// the end of the range), and closed ranges past the same point whose own
/// drop is more than one leaf width away (`closed_at + period > now +
/// leaf`). Oldest range first. `$1`: the most ranges.
static PURGE_CANDIDATE_RANGES: TypedStatement = TypedStatement::new(
    "purge_candidate_ranges",
    "SELECT p.range_id, p.retention_class_id, p.lower_id, p.upper_id, \
            p.state, p.closed_at, p.purged_at, p.dropped_at, \
            c.family, c.period_days \
     FROM horsies.horsies_partition_ranges p \
     JOIN horsies.horsies_retention_classes c ON c.retention_class_id = p.retention_class_id \
     WHERE c.kind = 1 \
       AND horsies.horsies_now() >= horsies.horsies_uuid_time(p.upper_id) \
                                    + make_interval(days => c.period_days::integer) \
       AND (p.state IN (1, 5) \
            OR (p.state = 2 \
                AND p.closed_at + make_interval(days => c.period_days::integer) \
                    > horsies.horsies_now() + make_interval(days => c.leaf_days::integer))) \
     ORDER BY p.range_id \
     LIMIT $1::bigint",
    &[ParameterType::Int8],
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

/// Reads the ranges that qualify for a purge, oldest first, at most `limit`.
pub(super) async fn list_purge_ranges(
    pool: &CorePool,
    log: StatementLog,
    limit: u32,
) -> Result<Vec<PurgeRange>, HistoryError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, PURGE_CANDIDATE_RANGES.name(), deadline).await?;
    let limit = i64::from(limit);
    let bound = PURGE_CANDIDATE_RANGES.bind().value(&limit).finish();
    let rows = query_on(&mut conn, log, &bound, deadline).await?;
    drop(conn);

    let statement = &PURGE_CANDIDATE_RANGES;
    let mut ranges = Vec::with_capacity(rows.len());
    for row in &rows {
        let state_code: i16 = column(row, statement, "state")?;
        let closed_at: Option<DateTime<Utc>> = column(row, statement, "closed_at")?;
        let purged_at: Option<DateTime<Utc>> = column(row, statement, "purged_at")?;
        let dropped_at: Option<DateTime<Utc>> = column(row, statement, "dropped_at")?;
        let lower_id: Uuid = column(row, statement, "lower_id")?;
        let lower_date = uuid_utc_date(lower_id).ok_or_else(|| {
            HistoryError::contract(format!("range lower_id {lower_id} is not a timestamp id"))
        })?;
        ranges.push(PurgeRange {
            range_id: column(row, statement, "range_id")?,
            retention_class_id: column(row, statement, "retention_class_id")?,
            lower_id,
            upper_id: column(row, statement, "upper_id")?,
            lower_date,
            state: RangeState::from_stored(state_code, closed_at, purged_at, dropped_at)?,
            family: decode_family(column(row, statement, "family")?)?,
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
    /// The leaves of `range`: five for a task class, thirteen for a workflow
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
    /// Errors: [`HistoryError::Contract`] when the family of the range has
    /// no such table (a defect of the caller).
    pub(super) fn leaf(&self, table: &'static str) -> Result<&str, HistoryError> {
        self.leaves
            .iter()
            .find(|(name, _leaf)| *name == table)
            .map(|(_name, leaf)| leaf.as_str())
            .ok_or_else(|| {
                HistoryError::contract(format!("the range has no leaf of table {table}"))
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
