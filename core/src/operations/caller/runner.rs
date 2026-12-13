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

use crate::core::history::rerun::{
    BoundedRows, CallerResult, CallerRow, CallerRowRefused, CallerStatement,
    CallerStatementRefused, CallerTransaction, RowBoundRefused, SqlStateOf,
};

/// Why a statement on the caller's transaction gave no result.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CallerTxError {
    /// The driver failed the statement. `sqlstate` is what the driver says
    /// about the server's answer; `message` is the driver's own text.
    #[error("the caller's driver failed the statement: {message}")]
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
}

/// The caller's transaction, as one call uses it.
pub struct CallerRun<'t, T: CallerTransaction> {
    transaction: &'t mut T,
}

impl<'t, T: CallerTransaction> CallerRun<'t, T> {
    /// A run on `transaction`.
    pub fn new(transaction: &'t mut T) -> Self {
        Self { transaction }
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
            CallerResult::One(_) | CallerResult::Rows(_) => Err(another_shape(statement)),
        }
    }

    /// Runs a statement of shape [`RowShape::One`]: its row.
    ///
    /// Errors: as [`CallerRun::execute`].
    pub async fn one(&mut self, statement: &CallerStatement) -> Result<CallerRow, CallerTxError> {
        match self.run(statement).await? {
            CallerResult::One(row) => Ok(row),
            CallerResult::Affected(_) | CallerResult::Rows(_) => Err(another_shape(statement)),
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
            CallerResult::Affected(_) | CallerResult::One(_) => Err(another_shape(statement)),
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
