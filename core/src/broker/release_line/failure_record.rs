//! Reading a recorded migration failure on `horsies_release_line`.
//!
//! When a release-line advance records a permanent SQLSTATE refusal on the
//! stored line (`horsies_release_line_records()`), readers report it as
//! [`crate::broker::release_line::ReleaseLineMigrationFailed`].

use std::fmt;

use chrono::{DateTime, Utc};

use crate::broker::core_rows::{column, RowDecodeError};
use crate::broker::release_line::{names_a_missing_object, LineReadError};
use crate::db::{CheckoutClass, CorePool, Row, TypedStatement, WorkDeadline};
use crate::SqlStateCode;

/// The longest text of a recorded refused migration: the column CHECK of
/// `horsies_release_line.migration_failure`.
pub(crate) const MIGRATION_FAILURE_TEXT_MAX_CHARS: usize = 1024;

/// `horsies_release_line_records()`: the failure record of the stored line.
/// No row: no line has settled.
static READ_MIGRATION_FAILURE: TypedStatement = TypedStatement::new(
    "read_migration_failure",
    "SELECT migration_failed_at, migration_failed_version, migration_failed_sqlstate, \
            migration_failure \
     FROM horsies_release_line_records()",
    &[],
);

/// A migration that the server refused with a permanent SQLSTATE, as the
/// stored line records it. Frozen.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MigrationFailure {
    version: i64,
    sqlstate: SqlStateCode,
    failure: String,
}

impl MigrationFailure {
    /// The failure of migration `version` that the server refused with
    /// `sqlstate`: the text of `failure`, cut to
    /// [`MIGRATION_FAILURE_TEXT_MAX_CHARS`] characters. Pure.
    #[allow(dead_code)]
    pub(crate) fn of_refusal(version: i64, sqlstate: SqlStateCode, failure: &str) -> Self {
        Self {
            version,
            sqlstate,
            failure: failure
                .chars()
                .take(MIGRATION_FAILURE_TEXT_MAX_CHARS)
                .collect(),
        }
    }

    /// The failure of the columns of a stored record. Pure.
    pub(crate) fn of_stored(version: i64, sqlstate: SqlStateCode, failure: String) -> Self {
        Self {
            version,
            sqlstate,
            failure,
        }
    }

    pub(crate) fn version(&self) -> i64 {
        self.version
    }

    pub(crate) fn sqlstate(&self) -> SqlStateCode {
        self.sqlstate
    }

    pub(crate) fn failure(&self) -> &str {
        &self.failure
    }
}

impl fmt::Display for MigrationFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "schema migration {} was refused with SQLSTATE {}: {}",
            self.version, self.sqlstate, self.failure
        )
    }
}

/// Whether the stored line records a refused migration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum MigrationFailureRecord {
    NotRecorded,
    /// Recorded at `failed_at`.
    Recorded {
        failed_at: DateTime<Utc>,
        failure: MigrationFailure,
    },
}

/// One read of the failure record of the stored line on `pool` before
/// `deadline` ([`READ_MIGRATION_FAILURE`]): the read of the check at the
/// first operation, and of a producer write that the fence refused while
/// the line migrates. A database with no `horsies_release_line_records()`
/// (SQLSTATE `42883` or `42P01`) records no failure. Reads only.
///
/// Errors: [`LineReadError`].
pub(crate) async fn read_failure_record(
    pool: &CorePool,
    deadline: WorkDeadline,
) -> Result<MigrationFailureRecord, LineReadError> {
    let statement = &READ_MIGRATION_FAILURE;
    let bound = statement.bind().finish();
    let rows = match pool.query(CheckoutClass::Batch, &bound, deadline).await {
        Ok(rows) => rows,
        Err(failure) if names_a_missing_object(&failure) => {
            return Ok(MigrationFailureRecord::NotRecorded);
        }
        Err(failure) => return Err(LineReadError::Statement(failure)),
    };
    failure_record_of_rows(&rows, statement).map_err(LineReadError::RowDecode)
}

/// The failure record of the rows of `statement`
/// ([`READ_MIGRATION_FAILURE`]): no row (no line has settled) records no
/// failure. Pure.
///
/// Errors: more than one row, or a row that [`migration_failure_of_row`]
/// refuses.
pub(crate) fn failure_record_of_rows(
    rows: &[Row],
    statement: &TypedStatement,
) -> Result<MigrationFailureRecord, RowDecodeError> {
    match rows {
        [] => Ok(MigrationFailureRecord::NotRecorded),
        [row] => migration_failure_of_row(row, statement),
        _ => Err(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("{} rows; the function returns at most one", rows.len()),
        }),
    }
}

/// The failure record of a row of [`READ_MIGRATION_FAILURE`]. Pure.
///
/// Errors: a column that does not decode; some of the four columns NULL
/// and some not (the table CHECK records all or none); a SQLSTATE that is
/// not five ASCII digits or uppercase letters (the column CHECK refuses
/// it).
pub(crate) fn migration_failure_of_row(
    row: &Row,
    statement: &TypedStatement,
) -> Result<MigrationFailureRecord, RowDecodeError> {
    let failed_at: Option<DateTime<Utc>> = column(row, statement, "migration_failed_at")?;
    let version: Option<i64> = column(row, statement, "migration_failed_version")?;
    let sqlstate: Option<String> = column(row, statement, "migration_failed_sqlstate")?;
    let failure: Option<String> = column(row, statement, "migration_failure")?;
    match (failed_at, version, sqlstate, failure) {
        (None, None, None, None) => Ok(MigrationFailureRecord::NotRecorded),
        (Some(failed_at), Some(version), Some(sqlstate), Some(failure)) => {
            let sqlstate =
                SqlStateCode::parse(&sqlstate).map_err(|refused| RowDecodeError::Shape {
                    statement: statement.name(),
                    reason: format!(
                        "migration_failed_sqlstate {sqlstate:?} is not a SQLSTATE: {refused}"
                    ),
                })?;
            Ok(MigrationFailureRecord::Recorded {
                failed_at,
                failure: MigrationFailure::of_stored(version, sqlstate, failure),
            })
        }
        (failed_at, version, sqlstate, failure) => Err(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!(
                "a partly recorded migration failure: at {failed_at:?}, version {version:?}, \
                 SQLSTATE {sqlstate:?}, text {failure:?}"
            ),
        }),
    }
}
