//! A `sqlx::Transaction<'_, Postgres>` as the caller's transaction of a
//! rerun or of a send.

use horsies_core::{
    CallerColumn, CallerRow, CallerStatement, CallerTransaction, CallerType, SqlStateOf,
    StatementValue,
};
use sqlx::postgres::{PgArguments, PgRow};
use sqlx::query::Query;
use sqlx::{Postgres, Row, Transaction};

/// The caller's `sqlx` transaction, for [`super::rerun_task_in`] and for
/// `TaskFunction::send_in` (through `AppTransaction`). Each
/// statement runs with its positional text, each value bound with its own
/// Rust type (the text casts every parameter), and each column is read as
/// its declared type. Nothing commits: the caller commits or rolls back
/// `transaction`.
pub struct SqlxCaller<'a, 'c> {
    transaction: &'a mut Transaction<'c, Postgres>,
}

impl<'a, 'c> SqlxCaller<'a, 'c> {
    pub fn new(transaction: &'a mut Transaction<'c, Postgres>) -> Self {
        Self { transaction }
    }
}

impl CallerTransaction for SqlxCaller<'_, '_> {
    /// The driver's error: the statement failed, it gave no row, or a
    /// column did not decode as its declared type.
    type Error = sqlx::Error;

    async fn query_one(&mut self, statement: &CallerStatement) -> Result<CallerRow, sqlx::Error> {
        // An unnamed statement: no prepared statement outlives the call, so
        // a PgBouncer transaction pool with `max_prepared_statements = 0`
        // serves it.
        // The text is the statement text of the library with positional
        // parameters; every value is bound, none is spliced into the text.
        let text = sqlx::AssertSqlSafe(statement.sql().to_owned());
        let query = statement
            .parameters()
            .iter()
            .fold(sqlx::query(text).persistent(false), bind);
        let row = query.fetch_one(&mut **self.transaction).await?;
        statement
            .columns()
            .iter()
            .enumerate()
            .map(|(index, column)| column_value(&row, index, column))
            .collect::<Result<Vec<StatementValue>, sqlx::Error>>()
            .map(CallerRow::new)
    }

    fn sql_state(error: &sqlx::Error) -> SqlStateOf {
        match error {
            sqlx::Error::Database(database_error) => {
                SqlStateOf::of_database_error_code(database_error.code().as_deref())
            }
            // An I/O error on the connection's socket, or a crashed worker
            // of the connection: the connection is gone.
            sqlx::Error::Io(_) | sqlx::Error::WorkerCrashed => SqlStateOf::ConnectionLost,
            // `sqlx::Error` is non_exhaustive, so a wildcard is required.
            // Every other variant (protocol, decode, pool, ...) is not a
            // server reply; `BeginFailed` and `Migrate` cannot occur on
            // `query_one` inside the caller's open transaction.
            _ => SqlStateOf::NotADatabaseError,
        }
    }
}

/// `query` with `value` bound as the next parameter. Pure.
fn bind<'q>(
    query: Query<'q, Postgres, PgArguments>,
    value: &'q StatementValue,
) -> Query<'q, Postgres, PgArguments> {
    match value {
        StatementValue::Bool(value) => query.bind(*value),
        StatementValue::Int2(value) => query.bind(*value),
        StatementValue::Int4(value) => query.bind(*value),
        StatementValue::Int8(value) => query.bind(*value),
        StatementValue::Text(value) => query.bind(value.as_str()),
        StatementValue::Bytea(value) => query.bind(value.as_slice()),
        StatementValue::Uuid(value) => query.bind(*value),
        StatementValue::Timestamptz(value) => query.bind(*value),
        StatementValue::Null(value_type) => bind_null(query, *value_type),
    }
}

/// `query` with SQL `NULL` of `value_type` bound as the next parameter.
/// Pure.
fn bind_null(
    query: Query<'_, Postgres, PgArguments>,
    value_type: CallerType,
) -> Query<'_, Postgres, PgArguments> {
    match value_type {
        CallerType::Bool => query.bind(None::<bool>),
        CallerType::Int2 => query.bind(None::<i16>),
        CallerType::Int4 => query.bind(None::<i32>),
        CallerType::Int8 => query.bind(None::<i64>),
        CallerType::Text => query.bind(None::<String>),
        CallerType::Bytea => query.bind(None::<Vec<u8>>),
        CallerType::Uuid => query.bind(None::<uuid::Uuid>),
        CallerType::Timestamptz => query.bind(None::<chrono::DateTime<chrono::Utc>>),
    }
}

/// The value of column `index` read as the declared type of `column`.
///
/// Errors: the driver's error for a column that the row does not have, or
/// that does not decode as the declared type.
fn column_value(
    row: &PgRow,
    index: usize,
    column: &CallerColumn,
) -> Result<StatementValue, sqlx::Error> {
    let value_type = column.value_type;
    let null = StatementValue::Null(value_type);
    Ok(match value_type {
        CallerType::Bool => row
            .try_get::<Option<bool>, _>(index)?
            .map_or(null, StatementValue::Bool),
        CallerType::Int2 => row
            .try_get::<Option<i16>, _>(index)?
            .map_or(null, StatementValue::Int2),
        CallerType::Int4 => row
            .try_get::<Option<i32>, _>(index)?
            .map_or(null, StatementValue::Int4),
        CallerType::Int8 => row
            .try_get::<Option<i64>, _>(index)?
            .map_or(null, StatementValue::Int8),
        CallerType::Text => row
            .try_get::<Option<String>, _>(index)?
            .map_or(null, StatementValue::Text),
        CallerType::Bytea => row
            .try_get::<Option<Vec<u8>>, _>(index)?
            .map_or(null, StatementValue::Bytea),
        CallerType::Uuid => row
            .try_get::<Option<uuid::Uuid>, _>(index)?
            .map_or(null, StatementValue::Uuid),
        CallerType::Timestamptz => row
            .try_get::<Option<chrono::DateTime<chrono::Utc>>, _>(index)?
            .map_or(null, StatementValue::Timestamptz),
    })
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;
    use std::fmt;

    use sqlx::error::{DatabaseError, ErrorKind};

    use super::*;

    /// A server error with a chosen code.
    #[derive(Debug)]
    struct ServerError(Option<&'static str>);

    impl fmt::Display for ServerError {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("scripted server error")
        }
    }

    impl std::error::Error for ServerError {}

    impl DatabaseError for ServerError {
        fn message(&self) -> &str {
            "scripted server error"
        }

        fn code(&self) -> Option<Cow<'_, str>> {
            self.0.map(Cow::Borrowed)
        }

        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }

        fn kind(&self) -> ErrorKind {
            ErrorKind::Other
        }
    }

    fn database_error(code: Option<&'static str>) -> sqlx::Error {
        sqlx::Error::Database(Box::new(ServerError(code)))
    }

    /// A server error gives its SQLSTATE; a server error without a valid
    /// code and an error that is no server reply are distinct answers.
    #[test]
    fn sql_state_classifies_each_kind_of_error() {
        let missing = horsies_core::SqlStateCode::parse("42P01").unwrap();
        assert_eq!(
            SqlxCaller::sql_state(&database_error(Some("42P01"))),
            SqlStateOf::Database(missing)
        );
        assert_eq!(
            SqlxCaller::sql_state(&database_error(None)),
            SqlStateOf::DatabaseCodeAbsent
        );
        assert_eq!(
            SqlxCaller::sql_state(&database_error(Some("not a code"))),
            SqlStateOf::DatabaseCodeMalformed
        );
        assert_eq!(
            SqlxCaller::sql_state(&sqlx::Error::PoolClosed),
            SqlStateOf::NotADatabaseError
        );
        // A connection that is gone is a lost connection, not a plain
        // driver error.
        assert_eq!(
            SqlxCaller::sql_state(&sqlx::Error::Io(std::io::Error::from(
                std::io::ErrorKind::ConnectionReset
            ))),
            SqlStateOf::ConnectionLost
        );
        assert_eq!(
            SqlxCaller::sql_state(&sqlx::Error::WorkerCrashed),
            SqlStateOf::ConnectionLost
        );
    }
}
