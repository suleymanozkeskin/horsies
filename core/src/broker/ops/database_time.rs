//! The database clock: `horsies_now()` read in one statement.
//!
//! A time that the engine writes is `horsies_now()` of its transaction, so a
//! bound that a caller reads here and a time that the engine wrote come from
//! one clock.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};

use crate::broker::core_rows::{checkout_batch, column, one_row, query_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::db::{CorePool, TypedStatement};

static DATABASE_TIME: TypedStatement = TypedStatement::new(
    "quarantined_runs_database_time",
    "SELECT horsies.horsies_now() AS database_time",
    &[],
);

/// The database clock: the bound that a repair loop reads after its fix is
/// deployed and gives as a time bound of a list. A quarantine time is
/// `horsies_now()` of its transaction, so the bound and the times come from
/// one clock.
///
/// Errors: a failed statement or a row that does not decode.
pub async fn read_database_time(
    pool: &CorePool,
    log: StatementLog,
) -> Result<DateTime<Utc>, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &DATABASE_TIME, deadline).await?;
    let rows = query_on(&mut conn, log, &DATABASE_TIME.bind().finish(), deadline).await?;
    let row = one_row(rows, &DATABASE_TIME)?;
    Ok(column(&row, &DATABASE_TIME, "database_time")?)
}
