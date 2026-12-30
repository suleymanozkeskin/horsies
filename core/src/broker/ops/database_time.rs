//! The database clock (`perennial_now()`): the bound that a repair loop reads
//! and gives to a list as its time bound. A time written by the engine and
//! this time come from one clock.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};

use crate::broker::core_rows::{checkout_batch, column, one_row, read_on, StatementLog};
use crate::broker::error::BrokerError;
use perennial_core_db::db::{CorePool, TypedStatement};

pub(crate) static DATABASE_TIME: TypedStatement = TypedStatement::new(
    "database_time_read",
    "SELECT perennial.perennial_now() AS database_time",
    &[],
);

/// The database time: the bound that a repair loop reads after its fix is
/// deployed and gives as a list's time bound. A quarantine time is
/// `perennial_now()` of its transaction, so the bound and the times come from
/// one clock. Writes nothing.
///
/// Errors: a failed statement or a row that does not decode.
pub async fn read_database_time(
    pool: &CorePool,
    log: StatementLog,
) -> Result<DateTime<Utc>, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &DATABASE_TIME, deadline).await?;
    let rows = read_on(&mut conn, log, &DATABASE_TIME.bind().finish(), deadline).await?;
    let row = one_row(rows, &DATABASE_TIME)?;
    Ok(column(&row, &DATABASE_TIME, "database_time")?)
}
