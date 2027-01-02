//! The statements of a call on the caller's transaction.
//!
//! [`CallerRun`] runs one [`CallerStatement`] on a [`CallerTransaction`] and
//! gives its result in the shape that the statement declares. Its failure,
//! [`CallerTxError`], is one type for every driver: the driver's error is read
//! into its SQLSTATE and its text at the one place that runs the statement.
//! It never commits and never rolls back.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::connected::{CallerInstallation, Connected};
use crate::broker::installation::{InstallationId, InstallationQueryFailure, RecordedInstallation};
use crate::history::rerun::{
    BoundedRows, CallerResult, CallerRow, CallerRowRefused, CallerStatement,
    CallerStatementRefused, CallerTransaction, RowBoundRefused,
};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_model::core::sql_state::SqlStateOf;

/// The text before the driver's own text in [`CallerTxError::Driver`].
pub const DRIVER_FAILED_TEXT: &str = "the caller's driver failed the statement: ";

/// Why a statement on the caller's transaction gave no result, or why a call
/// goes no further on that transaction.
#[derive(Debug, thiserror::Error)]
pub enum CallerTxError {
    /// The driver failed the statement. `sqlstate` is what the driver says
    /// about the server's answer; `message` is the driver's own text.
    #[error("{}{message}", DRIVER_FAILED_TEXT)]
    Driver {
        sqlstate: SqlStateOf,
        message: String,
    },
    /// The core built a statement that does not fit its declaration: a
    /// defect of the core code that builds it.
    #[error(transparent)]
    StatementBuild(#[from] CallerStatementRefused),
    /// The driver's answer or a row of it does not fit the declared shape or
    /// columns: a defect of the adapter that wraps the driver.
    #[error(transparent)]
    Row(#[from] CallerRowRefused),
    /// The row bound of a statement is not a bound that a statement may
    /// declare: a defect of the core code that builds it.
    #[error(transparent)]
    RowBound(#[from] RowBoundRefused),
    /// A column that the reader requires holds SQL `NULL`.
    #[error("statement `{statement}` column `{column}` is NULL; the reader requires a value")]
    NullInRequiredColumn {
        statement: &'static str,
        column: &'static str,
    },
    /// The columns of a stored row do not fit together: a row that the CHECKs of
    /// its table refuse, or one that a later release wrote.
    #[error(transparent)]
    StoredRow(#[from] RowDecodeError),
    /// The transaction is on another Perennial database than the client that
    /// makes the call. The call ran the one read that found it.
    #[error(
        "the caller's connection is on another Perennial database than the client: \
         its installation id is {found}"
    )]
    OtherInstallation { found: RecordedInstallation },
    /// The transaction is on an installation that the client does not know,
    /// and the read that tells whether an operator gave the client's own
    /// database this id failed. The call wrote nothing.
    #[error("the installation id of the client's own database was not read again: {0}")]
    InstallationNotRead(#[from] InstallationQueryFailure),
}

/// Who makes a call on a transaction.
#[derive(Clone, Copy)]
pub(super) enum MadeBy<'t> {
    /// The core on its own transaction, or a call that writes only the outbox
    /// of a separate app database: there is no installation to check.
    Core,
    /// This client, on a connection that its caller chose.
    Client(&'t Connected),
}

impl MadeBy<'_> {
    /// Checks that a call may go on in the database that records the
    /// installation `found`.
    ///
    /// Errors: [`CallerTxError::OtherInstallation`];
    /// [`CallerTxError::InstallationNotRead`].
    pub async fn admits(self, found: RecordedInstallation) -> Result<(), CallerTxError> {
        match self {
            Self::Core => Ok(()),
            Self::Client(client) => match client.caller_installation(found).await? {
                CallerInstallation::Own => Ok(()),
                CallerInstallation::Other => Err(CallerTxError::OtherInstallation { found }),
            },
        }
    }
}

/// The caller's transaction, as one call uses it.
pub struct CallerRun<'t, T: CallerTransaction> {
    transaction: &'t mut T,
    made_by: MadeBy<'t>,
}

impl<'t, T: CallerTransaction> CallerRun<'t, T> {
    /// A run on `transaction`, a transaction of the core's own pool or of a
    /// separate app database. A call of a client on a connection of its caller
    /// uses [`CallerRun::of_client`].
    pub fn new(transaction: &'t mut T) -> Self {
        Self {
            transaction,
            made_by: MadeBy::Core,
        }
    }

    /// A run of a call of `client` on `transaction`, on a connection that the
    /// caller chose: the first statement of the call checks that it is on the
    /// Perennial database of `client` ([`CallerRun::read_clock`]).
    pub fn of_client(transaction: &'t mut T, client: &'t Connected) -> Self {
        Self {
            transaction,
            made_by: MadeBy::Client(client),
        }
    }

    /// Who makes the call.
    pub(super) fn made_by(&self) -> MadeBy<'t> {
        self.made_by
    }

    /// The installation of the client that makes the call, when the client has read it. `None`
    /// also for a call of the core on its own transaction, which has no installation to check.
    pub(crate) fn installation_of_client(&self) -> Option<InstallationId> {
        match self.made_by {
            MadeBy::Core => None,
            MadeBy::Client(client) => client.installation_that_it_read(),
        }
    }

    /// Runs `statement` and gives its result in its declared shape.
    ///
    /// Errors: [`CallerTxError::Driver`] when the driver fails the statement;
    /// [`CallerTxError::Row`] when its answer is of another shape.
    pub async fn run(
        &mut self,
        statement: &CallerStatement,
    ) -> Result<CallerResult, CallerTxError> {
        let answer =
            self.transaction
                .run(statement)
                .await
                .map_err(|error| CallerTxError::Driver {
                    sqlstate: T::sql_state(&error),
                    message: error.to_string(),
                })?;
        Ok(answer.in_shape_of(statement)?)
    }

    /// Runs a statement of shape [`RowShape::NoRows`]: the count of rows it
    /// affected.
    ///
    /// Errors: as [`CallerRun::run`]; a statement of another shape is
    /// [`CallerRowRefused::ResultOfAnotherShape`].
    pub async fn execute(&mut self, statement: &CallerStatement) -> Result<u64, CallerTxError> {
        match self.run(statement).await? {
            CallerResult::Affected(count) => Ok(count),
            CallerResult::One(_)
            | CallerResult::OneRowStatementGaveNoRow
            | CallerResult::OneRowStatementGaveRows { .. }
            | CallerResult::Rows(_) => Err(another_shape(statement)),
        }
    }

    /// Runs a statement of shape [`RowShape::One`]: its row.
    ///
    /// Errors: as [`CallerRun::execute`].
    pub async fn one(&mut self, statement: &CallerStatement) -> Result<CallerRow, CallerTxError> {
        match self.run(statement).await? {
            CallerResult::One(row) => Ok(row),
            // `run` refuses a wrong count of rows of a one-row statement with its own cause first.
            CallerResult::Affected(_)
            | CallerResult::OneRowStatementGaveNoRow
            | CallerResult::OneRowStatementGaveRows { .. }
            | CallerResult::Rows(_) => Err(another_shape(statement)),
        }
    }

    /// Runs a statement of shape [`RowShape::AtMost`]: its rows.
    ///
    /// Errors: as [`CallerRun::execute`].
    pub async fn rows(
        &mut self,
        statement: &CallerStatement,
    ) -> Result<BoundedRows, CallerTxError> {
        match self.run(statement).await? {
            CallerResult::Rows(rows) => Ok(rows),
            CallerResult::Affected(_)
            | CallerResult::One(_)
            | CallerResult::OneRowStatementGaveNoRow
            | CallerResult::OneRowStatementGaveRows { .. } => Err(another_shape(statement)),
        }
    }
}

/// The refusal of a result whose shape is not the one that the reader of the
/// statement expects.
fn another_shape(statement: &CallerStatement) -> CallerTxError {
    CallerTxError::Row(CallerRowRefused::ResultOfAnotherShape {
        statement: statement.name(),
        declared: statement.shape(),
    })
}
