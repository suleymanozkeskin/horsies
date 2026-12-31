//! A failed call leaves the caller's transaction able only to roll back.
//!
//! Mechanism: after a call in the caller's transaction fails, the core runs
//! one statement on that transaction that fails on purpose:
//! `SELECT 1 / 0 AS result` (SQLSTATE `22012`). PostgreSQL puts the transaction in the aborted state.
//! Every later statement of the caller fails (`25P02`), and a `COMMIT` of the
//! aborted transaction performs a rollback. The rows that the caller wrote
//! and the held call of the core are stored together or not at all, also
//! when the caller forgets the failure.
//!
//! A savepoint that the caller set before the call still works: `ROLLBACK TO
//! SAVEPOINT` leaves the aborted state, and the caller goes on.
//!
//! The core never commits and never rolls back the caller's transaction. It
//! only makes sure that the commit of the caller cannot store a half.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::history::rerun::{
    CallerColumn, CallerStatement, CallerStatementRefused, CallerTransaction, CallerType,
};
use perennial_core_db::db::{TypedStatement, IN_FAILED_SQL_TRANSACTION};
use perennial_core_model::core::sql_state::SqlStateOf;
use perennial_core_model::refusal::{
    AbortNotConfirmed, BoundedText, DefectCause, DefectSubject, PerennialDefect, RefusalSubject,
};

/// The statement that fails on purpose. Its column has the name that
/// [`ABORT_COLUMNS`] declares: a driver that prepares it reads the columns
/// before the division fails.
const ABORT_STATEMENT: TypedStatement =
    TypedStatement::new("caller_transaction_abort", "SELECT 1 / 0 AS result", &[]);

/// The one column that the statement would give, were it to run.
const ABORT_COLUMNS: &[CallerColumn] = &[CallerColumn {
    name: "result",
    value_type: CallerType::Int4,
}];

/// The SQLSTATE of the division by zero that the statement raises.
const DIVISION_BY_ZERO: &str = "22012";

/// Where the caller's transaction is after the failed call. Every variant
/// is a confirmed abort: a transaction that is not confirmed is the defect
/// `CallerTransactionNotAborted`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RollbackOnly {
    /// The statement failed with a division by zero: the transaction is
    /// aborted by it.
    AbortedByStatement,
    /// The transaction was aborted before: the failed call was a statement
    /// error of PostgreSQL.
    AbortedBefore,
    /// The server answered the statement with another error. PostgreSQL
    /// aborts a transaction block on any server error.
    AbortedByServerError(SqlStateOf),
    /// The connection of the transaction is gone: the server rolls the
    /// transaction back.
    ConnectionGone,
}

#[cfg(any(test, feature = "test-support"))]
/// The caller statement of the failed call's rollback-only end, for the
/// declared-column check of the test adapter.
pub fn caller_statements_for_column_check() -> Vec<CallerStatement> {
    vec![crate::history::rerun::caller::with_ignored_parameters(
        &ABORT_STATEMENT,
        ABORT_COLUMNS,
        crate::history::rerun::RowShape::One,
    )
    .unwrap_or_else(|refused| panic!("statement `{}` builds: {refused}", ABORT_STATEMENT.name()))]
}

/// Why the abort of the caller's transaction is not confirmed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NotConfirmed {
    /// The statement could not be built.
    StatementNotBuilt(CallerStatementRefused),
    /// The statement gave a result: the transaction is still open.
    StatementSucceeded,
    /// The driver failed the statement and the server gave no answer that
    /// proves the aborted state: the transaction may be open. `driver` is the
    /// text of the driver.
    NoServerAnswer { driver: String },
}

impl NotConfirmed {
    /// The cause of the defect that this raises. Pure.
    fn defect_cause(&self) -> AbortNotConfirmed {
        match self {
            Self::StatementNotBuilt(_) => AbortNotConfirmed::StatementNotBuilt,
            Self::StatementSucceeded => AbortNotConfirmed::StatementSucceeded,
            Self::NoServerAnswer { driver } => AbortNotConfirmed::NoServerAnswer {
                driver: BoundedText::new(driver),
            },
        }
    }
}

/// What the driver error `error` of the abort statement, with the state
/// `state`, says about the transaction. Any server error confirms the abort;
/// an error with no server answer does not. Pure.
fn rollback_only_of(
    state: SqlStateOf,
    error: &impl std::fmt::Display,
) -> Result<RollbackOnly, NotConfirmed> {
    match state {
        SqlStateOf::Database(code) => Ok(match code.as_str() {
            DIVISION_BY_ZERO => RollbackOnly::AbortedByStatement,
            IN_FAILED_SQL_TRANSACTION => RollbackOnly::AbortedBefore,
            _ => RollbackOnly::AbortedByServerError(state),
        }),
        SqlStateOf::ConnectionLost => Ok(RollbackOnly::ConnectionGone),
        SqlStateOf::DatabaseCodeAbsent | SqlStateOf::DatabaseCodeMalformed => {
            Ok(RollbackOnly::AbortedByServerError(state))
        }
        SqlStateOf::NotADatabaseError => Err(NotConfirmed::NoServerAnswer {
            driver: error.to_string(),
        }),
    }
}

/// Runs the abort statement on `caller` after the call at `subject` failed.
/// The call's own refusal stays the answer; this only changes the state of
/// the transaction. It commits nothing and rolls nothing back.
///
/// Errors: [`NotConfirmed`] when the statement was not built, gave a result,
/// or failed with no answer of the server: the transaction may be able to
/// commit.
pub async fn make_rollback_only<T: CallerTransaction>(
    caller: &mut T,
) -> Result<RollbackOnly, NotConfirmed> {
    let statement = CallerStatement::new(&ABORT_STATEMENT, Vec::new(), ABORT_COLUMNS)
        .map_err(NotConfirmed::StatementNotBuilt)?;
    match caller.run(&statement).await {
        Ok(_result) => Err(NotConfirmed::StatementSucceeded),
        Err(error) => rollback_only_of(T::sql_state(&error), &error),
    }
}

/// Makes the caller's transaction able only to roll back after the call at
/// `subject` failed, or raises the defect `CallerTransactionNotAborted` with
/// the call as its subject.
pub async fn end_failed_call<T: CallerTransaction>(
    caller: &mut T,
    subject: &RefusalSubject,
) -> RollbackOnly {
    match make_rollback_only(caller).await {
        Ok(confirmed) => confirmed,
        Err(unconfirmed) => {
            tracing::error!(
                call = ?subject.call,
                target = ?subject.target,
                cause = ?unconfirmed,
                "the caller transaction of a failed call is not confirmed as rollback only"
            );
            PerennialDefect {
                subject: DefectSubject::Call(subject.call),
                cause: DefectCause::CallerTransactionNotAborted {
                    cause: unconfirmed.defect_cause(),
                },
            }
            .raise()
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
