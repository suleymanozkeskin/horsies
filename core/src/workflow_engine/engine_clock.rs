//! The database clock and the cluster's stored value limit, as a wake-up of
//! either engine reads them in its transaction.

use chrono::{DateTime, Utc};

use crate::broker::core_rows::{column, one_row, query_in, RowDecodeError, StatementLog};
use crate::broker::error::BrokerError;
use crate::core::defaults::{STORED_VALUE_MAXIMUM, STORED_VALUE_MIN_BYTES};
use crate::db::{Transaction, TypedStatement, WorkDeadline};

/// The clock and the limit in one statement. The cluster settings table holds
/// one row at most (its unique index on `true`).
static READ_CLOCK_AND_STORED_VALUE_LIMIT: TypedStatement = TypedStatement::new(
    "engine_read_clock_and_stored_value_limit",
    "SELECT \
         horsies.horsies_now() AS db_now, \
         (SELECT stored_value_limit FROM horsies.horsies_cluster_settings) AS stored_value_limit",
    &[],
);

/// The database clock alone, for a read that needs no limit.
pub(crate) static READ_ENGINE_CLOCK: TypedStatement = TypedStatement::new(
    "engine_read_clock",
    "SELECT horsies.horsies_now() AS db_now",
    &[],
);

/// Reads the database clock and the registered stored value limit (bytes)
/// in `tx`. Reads only.
///
/// Errors: [`BrokerError`] for a statement that failed, and
/// [`BrokerError::RowDecode`] for a cluster with no settings row (every
/// worker writes it at its registration, before its first claim, so a
/// wake-up always finds it) or for a limit outside its CHECK (see
/// [`stored_value_limit_bytes`]).
pub(crate) async fn read_clock_and_stored_value_limit_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(DateTime<Utc>, usize), BrokerError> {
    let statement = &READ_CLOCK_AND_STORED_VALUE_LIMIT;
    let rows = query_in(tx, log, &statement.bind().finish(), deadline).await?;
    // A select with no `FROM`: one row always.
    let row = one_row(rows, statement)?;
    let db_now: DateTime<Utc> = column(&row, statement, "db_now")?;
    let stored: Option<i64> = column(&row, statement, "stored_value_limit")?;
    let Some(stored) = stored else {
        return Err(RowDecodeError::Shape {
            statement: statement.name(),
            reason: "the cluster has no settings row: every worker writes it at its \
                     registration, before its first claim"
                .to_owned(),
        }
        .into());
    };
    Ok((db_now, stored_value_limit_bytes(statement.name(), stored)?))
}

/// The stored value limit `stored` of the cluster settings row, read by
/// `statement`, in bytes. Pure.
///
/// Errors: [`RowDecodeError::Shape`] naming the statement and the value for a
/// limit outside `STORED_VALUE_MIN_BYTES..=STORED_VALUE_MAXIMUM` (CHECK
/// `horsies_cluster_settings_stored_value_limit_range`).
pub(crate) fn stored_value_limit_bytes(
    statement: &'static str,
    stored: i64,
) -> Result<usize, RowDecodeError> {
    let in_range = u64::try_from(stored)
        .is_ok_and(|bytes| (STORED_VALUE_MIN_BYTES..=STORED_VALUE_MAXIMUM as u64).contains(&bytes));
    match (in_range, usize::try_from(stored)) {
        (true, Ok(bytes)) => Ok(bytes),
        (true, Err(_)) | (false, _) => Err(RowDecodeError::Shape {
            statement,
            reason: format!(
                "the stored value limit of the cluster is {stored} bytes, outside \
                 {STORED_VALUE_MIN_BYTES}..={STORED_VALUE_MAXIMUM} (CHECK \
                 horsies_cluster_settings_stored_value_limit_range)"
            ),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stored_value_limit_inside_its_check_reads_as_its_bytes() {
        let minimum = i64::try_from(STORED_VALUE_MIN_BYTES).expect("the minimum is an i64");
        let maximum = i64::try_from(STORED_VALUE_MAXIMUM).expect("the maximum is an i64");
        assert!(matches!(
            stored_value_limit_bytes("read", minimum),
            Ok(1_024)
        ));
        assert!(matches!(
            stored_value_limit_bytes("read", maximum),
            Ok(268_435_456)
        ));
    }

    #[test]
    fn a_stored_value_limit_outside_its_check_is_a_shape_error_never_another_limit() {
        let minimum = i64::try_from(STORED_VALUE_MIN_BYTES).expect("the minimum is an i64");
        let maximum = i64::try_from(STORED_VALUE_MAXIMUM).expect("the maximum is an i64");
        for stored in [i64::MIN, -1, 0, 1, minimum - 1, maximum + 1, i64::MAX] {
            assert!(
                matches!(
                    stored_value_limit_bytes("read", stored),
                    Err(RowDecodeError::Shape {
                        statement: "read",
                        ..
                    })
                ),
                "{stored} must be refused"
            );
        }
    }
}
