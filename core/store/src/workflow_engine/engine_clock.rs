//! The database clock and the cluster's stored value limit, as the writers of
//! a workflow run read them in their transaction.
//!
//! One rule gives every stored time of a workflow run: an operation that takes
//! the run's lock (`LOCK_NS_WORKFLOW_RUN`) reads the wall clock once, after it
//! holds the lock, and writes that one time in every row of the operation. The
//! history of a run is ordered by time, so two operations that wait for the
//! lock together get times in the order in which they held it. `perennial_now()`
//! is the start of the transaction, before the wait for the lock: no
//! run-locked write takes it. The functions of the schema that take the lock
//! themselves follow the same rule with `perennial_clock_timestamp()`; a caller
//! that holds the lock already passes its time to them.

use chrono::{DateTime, Utc};

use crate::broker::cluster_value_limit::{
    cluster_value_limit, value_limit_columns, ClusterValueLimit,
};
use crate::broker::core_rows::{checkout_batch, column, one_row, query_in, read_on, StatementLog};
use crate::broker::error::BrokerError;
use perennial_core_db::db::read_ahead::AheadRead;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CorePool, Transaction, TypedStatement, WorkDeadline};
use perennial_core_model::compiled_once::compiled_once;

/// The clock and the limit in one statement. The cluster settings table holds
/// one row at most (its unique index on `true`).
static READ_CLOCK_AND_STORED_VALUE_LIMIT: TypedStatement = TypedStatement::new(
    "engine_read_clock_and_stored_value_limit",
    concat!(
        "SELECT perennial.perennial_clock_timestamp() AS db_now, ",
        value_limit_columns!("cs"),
        " FROM (SELECT 1) AS _probe LEFT JOIN perennial.perennial_cluster_settings cs ON true"
    ),
    &[],
);

/// The read of [`read_clock_and_stored_value_limit_in`], for a transaction that reads it ahead.
pub fn clock_and_stored_value_limit_read() -> AheadRead<'static> {
    AheadRead::of(&READ_CLOCK_AND_STORED_VALUE_LIMIT.bind().finish())
}

/// The clock alone, for an operation under the run lock that needs no limit.
static READ_RUN_LOCKED_CLOCK: TypedStatement = TypedStatement::new(
    "engine_read_run_locked_clock",
    "SELECT perennial.perennial_clock_timestamp() AS db_now",
    &[],
);

/// The start of the transaction, for a read that holds no run lock.
pub static READ_ENGINE_CLOCK: TypedStatement = TypedStatement::new(
    "engine_read_clock",
    "SELECT perennial.perennial_now() AS db_now",
    &[],
);

/// Reads the engine time on a connection of `pool`, in no transaction: the time
/// that the due time of a wake-up is compared with.
///
/// Errors: no connection, or the statement failed.
pub async fn read_engine_time(
    pool: &CorePool,
    log: StatementLog,
) -> Result<DateTime<Utc>, BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &READ_ENGINE_CLOCK, deadline).await?;
    let statement = READ_ENGINE_CLOCK.bind().finish();
    let rows = read_on(&mut conn, log, &statement, deadline).await?;
    // A select with no `FROM`: one row always.
    let row = one_row(rows, &READ_ENGINE_CLOCK)?;
    Ok(column(&row, &READ_ENGINE_CLOCK, "db_now")?)
}

/// Reads the time of an operation on a workflow run in `tx`. The caller holds
/// the run's lock, calls this once, and writes the time in every row of the
/// operation. Reads only.
///
/// Errors: [`BrokerError`] for a statement that failed or a row that does not
/// decode.
#[compiled_once]
pub async fn read_run_locked_clock_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<DateTime<Utc>, BrokerError> {
    let statement = &READ_RUN_LOCKED_CLOCK;
    let rows = query_in(tx, log, &statement.bind().finish(), deadline).await?;
    // A select with no `FROM`: one row always.
    Ok(column(&one_row(rows, statement)?, statement, "db_now")?)
}

/// As [`read_run_locked_clock_in`], with the stored value limit of the cluster
/// in the same statement. Reads only.
///
/// Errors: [`BrokerError`] for a statement that failed, and
/// [`BrokerError::RowDecode`] for a limit outside its CHECK (see
/// [`cluster_value_limit`]).
pub(crate) async fn read_run_locked_clock_and_limit_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(DateTime<Utc>, ClusterValueLimit), BrokerError> {
    let statement = &READ_CLOCK_AND_STORED_VALUE_LIMIT;
    let rows = query_in(tx, log, &statement.bind().finish(), deadline).await?;
    // A left join of one row to at most one: one row always.
    let row = one_row(rows, statement)?;
    let db_now: DateTime<Utc> = column(&row, statement, "db_now")?;
    Ok((db_now, cluster_value_limit(&row, statement)?))
}

/// Reads the time of a wake-up's operation and the registered stored value
/// limit (bytes) in `tx`: [`read_run_locked_clock_and_limit_in`] for a caller
/// that runs in a wake-up. Reads only.
///
/// Errors: as [`read_run_locked_clock_and_limit_in`], and
/// [`BrokerError::RowDecode`] for a cluster with no settings row (every worker
/// writes it at its registration, before its first claim, so a wake-up always
/// finds it).
pub async fn read_clock_and_stored_value_limit_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(DateTime<Utc>, usize), BrokerError> {
    match read_run_locked_clock_and_limit_in(tx, log, deadline).await? {
        (db_now, ClusterValueLimit::Registered { bytes }) => Ok((db_now, bytes)),
        (_, ClusterValueLimit::NoSettingsRow) => Err(RowDecodeError::Shape {
            statement: READ_CLOCK_AND_STORED_VALUE_LIMIT.name(),
            reason: "the cluster has no settings row: every worker writes it at its \
                     registration, before its first claim"
                .to_owned(),
        }
        .into()),
    }
}
