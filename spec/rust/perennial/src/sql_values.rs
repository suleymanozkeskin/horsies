//! The values, the answer and the failure of a statement that a database step body runs.

use crate::runs::Timestamp;

/// One value of a database step statement: a parameter, or a value of an answered row.
///
/// A parameter goes to the server with the type of its variant. `Null` goes as a `text` with no value: a statement that
/// compares it with a column of another type casts it (`$1::bigint`). An answered `smallint` or `integer` is an `Int64`,
/// a `real` a `Float64`, and a `json` a `Json`.
#[derive(Debug, Clone, PartialEq)]
pub enum SqlValue {
    Null,
    Text(String),
    /// Raw bytes (`bytea`).
    Bytes(Vec<u8>),
    Int64(i64),
    Float64(f64),
    Bool(bool),
    /// JSON text (`jsonb`).
    Json(String),
    Timestamp(Timestamp),
    Uuid(uuid::Uuid),
}

macro_rules! sql_value_of {
    ($($given:ty),+ $(,)?) => {
        $(impl From<$given> for SqlValue {
            fn from(_value: $given) -> SqlValue {
                unimplemented!("API design crate")
            }
        })+
    };
}

sql_value_of!(
    String,
    &str,
    Vec<u8>,
    i64,
    i32,
    f64,
    bool,
    Timestamp,
    uuid::Uuid,
);

/// `None` is `Null`.
impl<V: Into<SqlValue>> From<Option<V>> for SqlValue {
    fn from(_value: Option<V>) -> SqlValue {
        unimplemented!("API design crate")
    }
}

/// What a statement of a database step answers.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct StatementAnswer {
    /// Each row holds its values in column order. A statement with no result set answers no row.
    pub rows: Vec<Vec<SqlValue>>,
    /// The rows that the command read or wrote, also when it answers none of them (`UPDATE` with no `RETURNING`). `None`:
    /// the command has no count (`CREATE TABLE`, `SET`).
    pub row_count: Option<u64>,
}

/// A statement of a database step that the database or Perennial refused, or that a lost connection ended.
///
/// `cause` says which of the three it is.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct DatabaseStatementFailed {
    pub cause: StatementFailureCause,
    pub message: String,
}

/// Why a statement of a database step failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StatementFailureCause {
    /// The database refused the statement. The transaction of the step can only roll back.
    RefusedByDatabase {
        /// The SQLSTATE that the database gave.
        sqlstate: String,
    },
    /// The connection of the step was lost. Nothing of the transaction of the step
    /// commits, whatever the body does next. The step is not recorded and uses no attempt of its retry policy: the next
    /// wake-up runs its body again.
    ConnectionLost,
    /// Perennial refused the statement, or the answer of a statement that ran.
    RefusedByEngine {
        /// The rule that the statement or its answer broke.
        code: StatementRefusalCode,
    },
}

/// The rules of Perennial for a statement of a database step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatementRefusalCode {
    /// The statement starts with a word that controls the transaction (`COMMIT`, `ROLLBACK`, `SAVEPOINT`). It did not run.
    TransactionControl,
    /// An earlier statement of the transaction failed, or an earlier call in it was refused, so the transaction can only
    /// roll back. The statement did not run.
    TransactionAborted,
    /// The timeout of the step passed before the statement. It did not run, and the attempt ends with `TASK_TIMEOUT`.
    StepTimeoutPassed,
    /// The wake-up that runs the step passed its time limit, or its worker stopped it. The statement did not run. The
    /// next wake-up runs the body again, and this uses no attempt.
    WakeUpStopped,
    /// The run ends with its running steps (a cancel, a fail or its deadline). The statement did not run.
    WorkflowRunEnding,
    /// The statement ran and answered more than 10,000 rows.
    AnswerTooLarge,
    /// The statement ran and answered a column of a type that no value holds. Cast the column in the statement
    /// (`ids::text`).
    ColumnTypeNotSupported,
}

impl std::fmt::Display for DatabaseStatementFailed {
    fn fmt(&self, _f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        unimplemented!("API design crate")
    }
}

impl std::error::Error for DatabaseStatementFailed {}
