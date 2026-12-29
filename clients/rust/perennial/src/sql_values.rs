//! The values, the answer and the failure of a statement that a database step body runs.

use perennial_core::db::CommandCount;
use perennial_core::host::{
    StepParam, StepRow, StepStatementOutcome, StepStatementRefusal, StepStopCause, StepValue,
};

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
    ($($given:ty => |$value:ident| $made:expr),+ $(,)?) => {
        $(impl From<$given> for SqlValue {
            fn from($value: $given) -> SqlValue {
                $made
            }
        })+
    };
}

sql_value_of! {
    String => |text| SqlValue::Text(text),
    &str => |text| SqlValue::Text(text.to_owned()),
    Vec<u8> => |bytes| SqlValue::Bytes(bytes),
    i64 => |number| SqlValue::Int64(number),
    i32 => |number| SqlValue::Int64(i64::from(number)),
    f64 => |number| SqlValue::Float64(number),
    bool => |flag| SqlValue::Bool(flag),
    Timestamp => |instant| SqlValue::Timestamp(instant),
    uuid::Uuid => |id| SqlValue::Uuid(id),
}

/// `None` is `Null`.
impl<V: Into<SqlValue>> From<Option<V>> for SqlValue {
    fn from(value: Option<V>) -> SqlValue {
        value.map_or(SqlValue::Null, Into::into)
    }
}

impl SqlValue {
    pub(crate) fn to_core(&self) -> StepParam {
        match self {
            SqlValue::Null => StepParam::Null,
            SqlValue::Text(text) => StepParam::Text(text.clone()),
            SqlValue::Bytes(bytes) => StepParam::Bytes(bytes.clone()),
            SqlValue::Int64(number) => StepParam::Int64(*number),
            SqlValue::Float64(number) => StepParam::Float64(*number),
            SqlValue::Bool(flag) => StepParam::Bool(*flag),
            SqlValue::Json(text) => StepParam::Json(text.clone()),
            SqlValue::Timestamp(instant) => StepParam::Timestamp(*instant),
            SqlValue::Uuid(id) => StepParam::Uuid(*id),
        }
    }

    fn of_core(value: StepValue) -> SqlValue {
        match value {
            StepValue::Null => SqlValue::Null,
            StepValue::Text(text) => SqlValue::Text(text),
            StepValue::Bytes(bytes) => SqlValue::Bytes(bytes),
            StepValue::Int64(number) => SqlValue::Int64(number),
            StepValue::Float64(number) => SqlValue::Float64(number),
            StepValue::Bool(flag) => SqlValue::Bool(flag),
            StepValue::Json(text) => SqlValue::Json(text),
            StepValue::Timestamp(instant) => SqlValue::Timestamp(instant),
            StepValue::Uuid(id) => SqlValue::Uuid(id),
        }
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
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.cause {
            StatementFailureCause::RefusedByDatabase { sqlstate } => {
                write!(f, "{sqlstate}: {}", self.message)
            }
            StatementFailureCause::ConnectionLost
            | StatementFailureCause::RefusedByEngine { .. } => f.write_str(&self.message),
        }
    }
}

impl std::error::Error for DatabaseStatementFailed {}

/// The answer of a statement that did not fail in the database.
pub(crate) fn statement_answer_of(
    outcome: StepStatementOutcome,
) -> Result<StatementAnswer, DatabaseStatementFailed> {
    match outcome {
        StepStatementOutcome::Rows { rows, count } => Ok(StatementAnswer {
            rows: rows.into_iter().map(values_of_row).collect(),
            row_count: match count {
                CommandCount::Rows(rows) => Some(rows),
                CommandCount::NoCount => None,
            },
        }),
        StepStatementOutcome::Refused(refusal) => Err(DatabaseStatementFailed {
            cause: StatementFailureCause::RefusedByEngine {
                code: refusal_code_of(&refusal),
            },
            message: refusal.to_string(),
        }),
        StepStatementOutcome::Failed(failure) => crate::link::defect(
            "database step statement".to_owned(),
            format!("the core gave a failure as an answer: {failure:?}"),
        ),
    }
}

fn refusal_code_of(refusal: &StepStatementRefusal) -> StatementRefusalCode {
    match refusal {
        StepStatementRefusal::TransactionControl { .. } => StatementRefusalCode::TransactionControl,
        StepStatementRefusal::TransactionAborted { .. } => StatementRefusalCode::TransactionAborted,
        StepStatementRefusal::StepStopped { by } => match by {
            StepStopCause::StepTimeout => StatementRefusalCode::StepTimeoutPassed,
            StepStopCause::WakeUpStopped => StatementRefusalCode::WakeUpStopped,
            StepStopCause::RunEnding => StatementRefusalCode::WorkflowRunEnding,
        },
        StepStatementRefusal::AnswerTooLarge { .. } => StatementRefusalCode::AnswerTooLarge,
        StepStatementRefusal::ColumnTypeNotSupported { .. } => {
            StatementRefusalCode::ColumnTypeNotSupported
        }
        StepStatementRefusal::NoOpenStep => crate::link::defect(
            "database step statement".to_owned(),
            "the core ran a statement of a step that is not open".to_owned(),
        ),
    }
}

fn values_of_row(row: StepRow) -> Vec<SqlValue> {
    row.values.into_iter().map(SqlValue::of_core).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_absent_value_is_null_and_a_present_one_keeps_its_type() {
        assert_eq!(SqlValue::from(None::<i64>), SqlValue::Null);
        assert_eq!(SqlValue::from(Some("x")), SqlValue::Text("x".to_owned()));
        assert_eq!(SqlValue::from(7_i32), SqlValue::Int64(7));
        assert_eq!(SqlValue::from(true).to_core(), StepParam::Bool(true));
    }

    #[test]
    fn a_command_with_no_count_has_no_row_count_and_a_refusal_has_its_code() {
        let answered = |count| StepStatementOutcome::Rows {
            rows: vec![StepRow {
                values: vec![StepValue::Int64(1), StepValue::Null],
            }],
            count,
        };
        let answer = statement_answer_of(answered(CommandCount::Rows(3))).expect("an answer");
        assert_eq!(answer.rows, [[SqlValue::Int64(1), SqlValue::Null]]);
        assert_eq!(answer.row_count, Some(3));
        let none = statement_answer_of(answered(CommandCount::NoCount)).expect("an answer");
        assert_eq!(none.row_count, None);

        let refused = statement_answer_of(StepStatementOutcome::Refused(
            StepStatementRefusal::TransactionControl { word: "COMMIT" },
        ))
        .expect_err("a refusal");
        assert_eq!(
            refused.cause,
            StatementFailureCause::RefusedByEngine {
                code: StatementRefusalCode::TransactionControl,
            }
        );
        assert!(refused.message.contains("COMMIT"), "{refused}");
    }

    #[test]
    fn a_statement_after_the_stop_of_its_step_names_the_stop() {
        let cases = [
            (
                StepStopCause::StepTimeout,
                StatementRefusalCode::StepTimeoutPassed,
            ),
            (
                StepStopCause::WakeUpStopped,
                StatementRefusalCode::WakeUpStopped,
            ),
            (
                StepStopCause::RunEnding,
                StatementRefusalCode::WorkflowRunEnding,
            ),
        ];
        for (by, code) in cases {
            let refused = statement_answer_of(StepStatementOutcome::Refused(
                StepStatementRefusal::StepStopped { by },
            ))
            .expect_err("a refusal");
            assert_eq!(
                refused.cause,
                StatementFailureCause::RefusedByEngine { code }
            );
        }
    }
}
