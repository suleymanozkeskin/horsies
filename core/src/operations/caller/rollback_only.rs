//! A failed call leaves the caller's transaction able only to roll back.
//!
//! Mechanism: after a call in the caller's transaction fails, the core runs
//! one statement on that transaction that fails on purpose: `SELECT 1 / 0`
//! (SQLSTATE `22012`). PostgreSQL puts the transaction in the aborted state.
//! Every later statement of the caller fails (`25P02`), and a `COMMIT` of the
//! aborted transaction performs a rollback. The rows that the caller wrote
//! and the deferred call of the core are stored together or not at all, also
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

use crate::core::history::rerun::{
    CallerColumn, CallerStatement, CallerStatementRefused, CallerTransaction, CallerType,
    SqlStateOf,
};
use crate::db::TypedStatement;
use crate::refusal::RefusalSubject;

/// The statement that fails on purpose.
const ABORT_STATEMENT: TypedStatement =
    TypedStatement::new("caller_transaction_abort", "SELECT 1 / 0", &[]);

/// The one column that the statement would give, were it to run.
const ABORT_COLUMNS: &[CallerColumn] = &[CallerColumn {
    name: "result",
    value_type: CallerType::Int4,
}];

/// The SQLSTATE of the division by zero that the statement raises.
const DIVISION_BY_ZERO: &str = "22012";

/// The SQLSTATE of a statement in an aborted transaction.
const IN_FAILED_TRANSACTION: &str = "25P02";

/// Where the caller's transaction is after the failed call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RollbackOnly {
    /// The statement failed with a division by zero: the transaction is
    /// aborted by it.
    AbortedByStatement,
    /// The transaction was aborted before: the failed call was a statement
    /// error of PostgreSQL.
    AbortedBefore,
    /// The connection of the transaction is gone: the server rolls the
    /// transaction back.
    ConnectionGone,
    /// The core cannot say that the transaction is aborted.
    NotConfirmed(NotConfirmed),
}

/// Why the abort of the caller's transaction is not confirmed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum NotConfirmed {
    /// The statement could not be built.
    StatementNotBuilt(CallerStatementRefused),
    /// The statement gave a result: the transaction is still open.
    StatementSucceeded,
    /// The driver failed the statement and its SQLSTATE is neither of the two
    /// that prove the aborted state, so the transaction may be open.
    OtherDriverFailure(SqlStateOf),
}

/// What the driver error of the abort statement says about the transaction.
/// Pure.
fn rollback_only_of(state: SqlStateOf) -> RollbackOnly {
    match state {
        SqlStateOf::Database(code) => match code.as_str() {
            DIVISION_BY_ZERO => RollbackOnly::AbortedByStatement,
            IN_FAILED_TRANSACTION => RollbackOnly::AbortedBefore,
            _ => RollbackOnly::NotConfirmed(NotConfirmed::OtherDriverFailure(state)),
        },
        SqlStateOf::ConnectionLost => RollbackOnly::ConnectionGone,
        SqlStateOf::DatabaseCodeAbsent
        | SqlStateOf::DatabaseCodeMalformed
        | SqlStateOf::NotADatabaseError => {
            RollbackOnly::NotConfirmed(NotConfirmed::OtherDriverFailure(state))
        }
    }
}

/// Runs the abort statement on `caller` after the call at `subject` failed.
/// The call's own refusal stays the answer; this only changes the state of
/// the transaction. It commits nothing and rolls nothing back.
///
/// An outcome that is not confirmed is logged as an error with the subject
/// and the cause: the transaction may be able to commit.
pub(crate) async fn make_rollback_only<T: CallerTransaction>(
    caller: &mut T,
    subject: &RefusalSubject,
) -> RollbackOnly {
    let statement = match CallerStatement::new(&ABORT_STATEMENT, Vec::new(), ABORT_COLUMNS) {
        Ok(statement) => statement,
        Err(refused) => {
            return log_unconfirmed(subject, NotConfirmed::StatementNotBuilt(refused));
        }
    };
    match caller.run(&statement).await {
        Ok(_result) => log_unconfirmed(subject, NotConfirmed::StatementSucceeded),
        Err(error) => match rollback_only_of(T::sql_state(&error)) {
            RollbackOnly::NotConfirmed(cause) => log_unconfirmed(subject, cause),
            RollbackOnly::AbortedByStatement => RollbackOnly::AbortedByStatement,
            RollbackOnly::AbortedBefore => RollbackOnly::AbortedBefore,
            RollbackOnly::ConnectionGone => RollbackOnly::ConnectionGone,
        },
    }
}

/// Logs a transaction that the core could not abort, and answers it.
fn log_unconfirmed(subject: &RefusalSubject, cause: NotConfirmed) -> RollbackOnly {
    tracing::error!(
        call = ?subject.call,
        target = ?subject.target,
        cause = ?cause,
        "the caller transaction of a failed call is not confirmed as rollback only"
    );
    RollbackOnly::NotConfirmed(cause)
}

#[cfg(test)]
pub(crate) mod tests;
