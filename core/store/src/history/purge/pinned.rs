//! The reads of the operator health surface that the purge needs: the ranges
//! that live runs pin, and the leaf horizon of each class.
//!
//! A range is pinned when its class period has passed since its end and it
//! is still open (`state = 1`) or pinned (`state = 5`): a run of it lives
//! longer than the class period. The read names the oldest open run of each
//! such range, so an operator sees the run that causes the pin.
//!
//! The leaf horizon of a class is what a write of the coming days finds ready.
//! For a period class it is the count of open ranges whose lower bound is still
//! in the future (the coverage pass keeps `LEAF_LEAD_TIME_LEAVES` of them). For a
//! forever class it is its permanent partitions, which the coverage pass
//! creates once.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{column, count_column, read_on, read_unnamed_on, StatementLog};
use crate::history::ddl::runtime_names::period_leaf_name;
use crate::history::errors::HistoryError;
use crate::history::names::WORKFLOW_RUNS_TABLE;
use crate::history::partitions::catalog::{checkout_maintenance, family_of_class, unnamed_column};
use crate::history::partitions::forever::{fact_table_names, sql_missing_class_partitions};
use crate::history::periods::{first_day_of_range, sql_days};
use perennial_core_db::db::{CorePool, ParameterType, Row, TypedStatement};
use perennial_core_model::core::declarations::RetentionFamily;

static READ_PINNED_RANGES: TypedStatement = TypedStatement::new(
    "purge_read_pinned_ranges",
    concat!(
        "SELECT p.range_id, p.retention_class_id, p.lower_id, p.upper_id, p.state, c.family \
         FROM perennial.perennial_partition_ranges p \
         JOIN perennial.perennial_retention_classes c \
           ON c.retention_class_id = p.retention_class_id \
         WHERE c.kind = 1 AND p.state IN (1, 5) \
           AND perennial.perennial_uuid_time(p.upper_id) <= perennial.perennial_retention_cutoff(",
        sql_days!("c.period_days"),
        ") ORDER BY p.range_id",
    ),
    &[],
);

/// `$1`: the fact tables of a task class; `$2`: those of a workflow class.
static READ_LEAF_HORIZON: TypedStatement = TypedStatement::new(
    "purge_read_leaf_horizon",
    concat!(
        "SELECT c.retention_class_id, c.family, c.kind, \
                pg_catalog.count(p.range_id) FILTER (WHERE perennial.perennial_uuid_time(p.lower_id) > perennial.perennial_now()) \
                    AS ranges_ahead, \
                CASE WHEN c.kind = 2 AND c.family = 1 THEN ",
        sql_missing_class_partitions!("$1", "c.retention_class_id"),
        " WHEN c.kind = 2 THEN ",
        sql_missing_class_partitions!("$2", "c.retention_class_id"),
        " ELSE 0 END AS missing_partitions \
         FROM perennial.perennial_retention_classes c \
         LEFT JOIN perennial.perennial_partition_ranges p \
           ON p.retention_class_id = c.retention_class_id AND p.state = 1 \
         GROUP BY c.retention_class_id, c.family, c.kind \
         ORDER BY c.retention_class_id",
    ),
    &[ParameterType::TextArray, ParameterType::TextArray],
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

/// The partitions that one class has ready for the runs to come.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeafHorizon {
    pub retention_class_id: i16,
    pub family: RetentionFamily,
    pub ready: ReadyPartitions,
}

/// What a class has ready for the runs to come.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadyPartitions {
    /// A period class: the open ranges whose lower bound is later than now.
    RangesAhead(u32),
    /// A forever class whose permanent partitions exist.
    Permanent,
    /// A forever class with this many permanent partitions still to create: it
    /// admits no run until the next coverage pass creates them.
    PermanentMissing(u32),
}

/// Reads the pinned ranges, oldest first.
///
/// Errors: a statement failed ([`HistoryError::Statement`]); a range row in
/// another state, or a class of an unknown family
/// ([`HistoryError::ReadContract`]).
pub async fn read_pinned_ranges(
    pool: &CorePool,
    log: StatementLog,
) -> Result<Vec<PinnedRange>, HistoryError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, READ_PINNED_RANGES.name(), deadline).await?;
    let rows = read_on(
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
        let family = family_of_class(row, &READ_PINNED_RANGES, class)?;
        let admission = match state_code {
            1 => PinnedRangeAdmission::Admitting,
            5 => PinnedRangeAdmission::Sealed,
            other => {
                return Err(ContractBreach::impossible(
                    format!("id range {range_id}"),
                    format!("the read of the pinned ranges answered it with the state {other}"),
                )
                .into());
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
    conn: &mut perennial_core_db::db::PooledConnection,
    log: StatementLog,
    family: RetentionFamily,
    class: i16,
    lower_id: Uuid,
    upper_id: Uuid,
) -> Result<Option<Uuid>, HistoryError> {
    let deadline = perennial_core_db::db::WorkDeadline::partition_ddl(
        perennial_core_db::db::PartitionDdlBound::ServerStatementTimeout(
            std::time::Duration::from_secs(10),
        ),
    );
    let lower_date = first_day_of_range(
        &format!("a pinned id range of retention class {class}"),
        lower_id,
    )?;
    let name = "purge_read_oldest_open_run";
    let sql = match family {
        RetentionFamily::Workflow => {
            let leaf = period_leaf_name(WORKFLOW_RUNS_TABLE, class, lower_date)?;
            format!(
                "SELECT id AS oldest FROM perennial.{leaf} WHERE ended_at IS NULL \
                 ORDER BY id LIMIT 1"
            )
        }
        RetentionFamily::Task => "SELECT task_run_id AS oldest \
             FROM perennial.perennial_attempt_queue \
             WHERE task_run_id >= $1 AND task_run_id < $2 AND retention_class_id = $3 \
             ORDER BY task_run_id LIMIT 1"
            .to_owned(),
    };
    let rows = match family {
        RetentionFamily::Workflow => {
            read_unnamed_on(conn, log, name, &sql, &[], &[], deadline).await?
        }
        RetentionFamily::Task => {
            read_unnamed_on(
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

/// Reads the leaf horizon of every class.
///
/// Errors: a statement failed ([`HistoryError::Statement`]); a class row of an
/// unknown kind or family ([`HistoryError::ReadContract`]).
pub async fn read_leaf_horizon(
    pool: &CorePool,
    log: StatementLog,
) -> Result<Vec<LeafHorizon>, HistoryError> {
    let statement = &READ_LEAF_HORIZON;
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, statement.name(), deadline).await?;
    let task_tables = fact_table_names(RetentionFamily::Task);
    let workflow_tables = fact_table_names(RetentionFamily::Workflow);
    let bound = statement
        .bind()
        .value(&task_tables)
        .value(&workflow_tables)
        .finish();
    let rows = read_on(&mut conn, log, &bound, deadline).await?;
    let mut horizon = Vec::with_capacity(rows.len());
    for row in &rows {
        let retention_class_id: i16 = column(row, statement, "retention_class_id")?;
        horizon.push(LeafHorizon {
            retention_class_id,
            family: family_of_class(row, statement, retention_class_id)?,
            ready: ready_partitions_of(row, retention_class_id)?,
        });
    }
    Ok(horizon)
}

/// The ready partitions of the class `retention_class_id`, from its row of
/// [`READ_LEAF_HORIZON`].
fn ready_partitions_of(
    row: &Row,
    retention_class_id: i16,
) -> Result<ReadyPartitions, HistoryError> {
    let statement = &READ_LEAF_HORIZON;
    match column::<i16>(row, statement, "kind")? {
        1 => {
            let stored: i64 = column(row, statement, "ranges_ahead")?;
            let ahead: u32 = count_column(statement.name(), "ranges_ahead", stored)?;
            Ok(ReadyPartitions::RangesAhead(ahead))
        }
        2 => {
            let stored: i32 = column(row, statement, "missing_partitions")?;
            let missing: u32 = count_column(statement.name(), "missing_partitions", stored)?;
            Ok(match missing {
                0 => ReadyPartitions::Permanent,
                missing => ReadyPartitions::PermanentMissing(missing),
            })
        }
        other => Err(ContractBreach::outside_its_set(
            format!("retention class {retention_class_id}"),
            "kind",
            other,
        )
        .into()),
    }
}
