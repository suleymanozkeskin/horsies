//! The reads of the operator health surface that the purge needs: the ranges
//! that live runs pin, and the leaf horizon of each class.
//!
//! A range is pinned when its class period has passed since its end and it
//! is still open (`state = 1`) or pinned (`state = 5`): a run of it lives
//! longer than the class period. The read names the oldest open run of each
//! such range, so an operator sees the run that causes the pin.
//!
//! The leaf horizon of a period class is the count of open ranges whose
//! lower bound is still in the future: the ranges that a write of the coming
//! days finds ready (the coverage pass keeps `LEAF_LEAD_TIME_LEAVES` of
//! them).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use crate::broker::core_rows::{column, count_column, query_on, query_unnamed_on, StatementLog};
use crate::broker::registries::RetentionFamily;
use crate::core::history::ddl::runtime_names::period_leaf_name;
use crate::core::history::errors::HistoryError;
use crate::core::history::names::WORKFLOW_RUNS_TABLE;
use crate::core::history::partitions::catalog::{
    checkout_maintenance, decode_family, unnamed_column,
};
use crate::core::history::periods::uuid_utc_date;
use crate::db::{CorePool, ParameterType, TypedStatement};

static READ_PINNED_RANGES: TypedStatement = TypedStatement::new(
    "purge_read_pinned_ranges",
    "SELECT p.range_id, p.retention_class_id, p.lower_id, p.upper_id, p.state, c.family \
     FROM horsies.horsies_partition_ranges p \
     JOIN horsies.horsies_retention_classes c ON c.retention_class_id = p.retention_class_id \
     WHERE c.kind = 1 AND p.state IN (1, 5) \
       AND horsies.horsies_now() >= horsies.horsies_uuid_time(p.upper_id) \
                                    + make_interval(days => c.period_days::integer) \
     ORDER BY p.range_id",
    &[],
);

static READ_LEAF_HORIZON: TypedStatement = TypedStatement::new(
    "purge_read_leaf_horizon",
    "SELECT c.retention_class_id, c.family, \
            count(p.range_id) FILTER (WHERE horsies.horsies_uuid_time(p.lower_id) > horsies.horsies_now()) \
                AS ranges_ahead \
     FROM horsies.horsies_retention_classes c \
     LEFT JOIN horsies.horsies_partition_ranges p \
       ON p.retention_class_id = c.retention_class_id AND p.state = 1 \
     WHERE c.kind = 1 \
     GROUP BY c.retention_class_id, c.family \
     ORDER BY c.retention_class_id",
    &[],
);

/// Whether a pinned range still admits creators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PinnedRangeAdmission {
    /// `state = 1`: the purge has not sealed the range yet; it admits.
    Admitting,
    /// `state = 5`: the purge sealed the range; it admits no creator.
    Sealed,
}

/// One range that a run keeps open past its class period.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PinnedRange {
    pub range_id: i32,
    pub retention_class_id: i16,
    pub family: RetentionFamily,
    pub admission: PinnedRangeAdmission,
    /// The id of the oldest open run of the range (a workflow run of a
    /// workflow class, a task run with a queue entry of a task class), or
    /// `None` when no run is open at the read (the close pass closes the
    /// range at its next pass).
    pub oldest_open_run: Option<Uuid>,
}

/// The ranges ahead of one period class.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeafHorizon {
    pub retention_class_id: i16,
    pub family: RetentionFamily,
    /// Open ranges whose lower bound is later than now.
    pub ranges_ahead: u32,
}

/// Reads the pinned ranges, oldest first.
///
/// Errors: a statement failed ([`HistoryError::Statement`]).
pub async fn read_pinned_ranges(
    pool: &CorePool,
    log: StatementLog,
) -> Result<Vec<PinnedRange>, HistoryError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, READ_PINNED_RANGES.name(), deadline).await?;
    let rows = query_on(
        &mut conn,
        log,
        &READ_PINNED_RANGES.bind().finish(),
        deadline,
    )
    .await?;
    let mut pinned = Vec::with_capacity(rows.len());
    for row in &rows {
        let range_id: i32 = column(row, &READ_PINNED_RANGES, "range_id")?;
        let class: i16 = column(row, &READ_PINNED_RANGES, "retention_class_id")?;
        let lower_id: Uuid = column(row, &READ_PINNED_RANGES, "lower_id")?;
        let upper_id: Uuid = column(row, &READ_PINNED_RANGES, "upper_id")?;
        let state_code: i16 = column(row, &READ_PINNED_RANGES, "state")?;
        let family = decode_family(column(row, &READ_PINNED_RANGES, "family")?)?;
        let admission = match state_code {
            1 => PinnedRangeAdmission::Admitting,
            5 => PinnedRangeAdmission::Sealed,
            other => {
                return Err(HistoryError::contract(format!(
                    "the pinned range read answered state {other}"
                )));
            }
        };
        let oldest_open_run =
            oldest_open_run_of(&mut conn, log, family, class, lower_id, upper_id).await?;
        pinned.push(PinnedRange {
            range_id,
            retention_class_id: class,
            family,
            admission,
            oldest_open_run,
        });
    }
    Ok(pinned)
}

/// The oldest open run of the range `[lower_id, upper_id)` of `class`.
async fn oldest_open_run_of(
    conn: &mut crate::db::PooledConnection,
    log: StatementLog,
    family: RetentionFamily,
    class: i16,
    lower_id: Uuid,
    upper_id: Uuid,
) -> Result<Option<Uuid>, HistoryError> {
    let deadline = crate::db::WorkDeadline::partition_ddl(
        crate::db::PartitionDdlBound::ServerStatementTimeout(std::time::Duration::from_secs(10)),
    );
    let lower_date = uuid_utc_date(lower_id).ok_or_else(|| {
        HistoryError::contract(format!("range lower_id {lower_id} is not a timestamp id"))
    })?;
    let name = "purge_read_oldest_open_run";
    let sql = match family {
        RetentionFamily::Workflow => {
            let leaf = period_leaf_name(WORKFLOW_RUNS_TABLE, class, lower_date)?;
            format!(
                "SELECT id AS oldest FROM horsies.{leaf} WHERE ended_at IS NULL \
                 ORDER BY id LIMIT 1"
            )
        }
        RetentionFamily::Task => "SELECT task_run_id AS oldest \
             FROM horsies.horsies_attempt_queue \
             WHERE task_run_id >= $1 AND task_run_id < $2 AND retention_class_id = $3 \
             ORDER BY task_run_id LIMIT 1"
            .to_owned(),
    };
    let rows = match family {
        RetentionFamily::Workflow => {
            query_unnamed_on(conn, log, name, &sql, &[], &[], deadline).await?
        }
        RetentionFamily::Task => {
            query_unnamed_on(
                conn,
                log,
                name,
                &sql,
                &[
                    ParameterType::Uuid,
                    ParameterType::Uuid,
                    ParameterType::Int2,
                ],
                &[&lower_id, &upper_id, &class],
                deadline,
            )
            .await?
        }
    };
    match rows.first() {
        Some(row) => Ok(Some(unnamed_column::<Uuid>(row, name, "oldest")?)),
        None => Ok(None),
    }
}

/// Reads the leaf horizon of every period class.
///
/// Errors: a statement failed ([`HistoryError::Statement`]).
pub async fn read_leaf_horizon(
    pool: &CorePool,
    log: StatementLog,
) -> Result<Vec<LeafHorizon>, HistoryError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, READ_LEAF_HORIZON.name(), deadline).await?;
    let rows = query_on(&mut conn, log, &READ_LEAF_HORIZON.bind().finish(), deadline).await?;
    let mut horizon = Vec::with_capacity(rows.len());
    for row in &rows {
        horizon.push(LeafHorizon {
            retention_class_id: column(row, &READ_LEAF_HORIZON, "retention_class_id")?,
            family: decode_family(column(row, &READ_LEAF_HORIZON, "family")?)?,
            ranges_ahead: count_column(
                READ_LEAF_HORIZON.name(),
                "ranges_ahead",
                column::<i64>(row, &READ_LEAF_HORIZON, "ranges_ahead")?,
            )?,
        });
    }
    Ok(horizon)
}
