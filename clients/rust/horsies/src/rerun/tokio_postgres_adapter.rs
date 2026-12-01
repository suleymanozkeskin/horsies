//! A `tokio_postgres::Transaction` as the caller's transaction of a rerun
//! or of a send.

use horsies_core::{
    CallerColumn, CallerRow, CallerStatement, CallerTransaction, CallerType, SqlStateOf,
    StatementValue,
};
use tokio_postgres::types::{FromSql, ToSql, Type};
use tokio_postgres::{Row, Transaction};

/// The caller's `tokio_postgres` transaction, for [`super::rerun_task_in`]
/// and for `TaskFunction::send_in` (through `AppTransaction`).
/// Each statement runs with its positional text, each value with its own
/// Rust type and the PostgreSQL type of its declared type (the text casts
/// every parameter), and each column is read as its declared type. The
/// statement is unnamed and runs in one round trip
/// (`Transaction::query_typed_one`: parse, bind, describe, execute, sync):
/// no prepared statement outlives the call, so a PgBouncer transaction pool
/// with `max_prepared_statements = 0` serves it. Nothing commits: the
/// caller commits or rolls back `transaction`.
pub struct TokioPostgresCaller<'a, 't> {
    transaction: &'a mut Transaction<'t>,
}

impl<'a, 't> TokioPostgresCaller<'a, 't> {
    pub fn new(transaction: &'a mut Transaction<'t>) -> Self {
        Self { transaction }
    }
}

impl CallerTransaction for TokioPostgresCaller<'_, '_> {
    /// The driver's error: the statement failed, it gave no row or more
    /// than one, or a column did not decode as its declared type.
    type Error = tokio_postgres::Error;

    async fn query_one(
        &mut self,
        statement: &CallerStatement,
    ) -> Result<CallerRow, tokio_postgres::Error> {
        let parameters: Vec<(&(dyn ToSql + Sync), Type)> = statement
            .parameters()
            .iter()
            .map(|value| (sql_value(value), sql_type(value.caller_type())))
            .collect();
        let row = self
            .transaction
            .query_typed_one(statement.sql(), &parameters)
            .await?;
        statement
            .columns()
            .iter()
            .enumerate()
            .map(|(index, column)| column_value(&row, index, column))
            .collect::<Result<Vec<StatementValue>, tokio_postgres::Error>>()
            .map(CallerRow::new)
    }

    fn sql_state(error: &tokio_postgres::Error) -> SqlStateOf {
        let connection = match error.is_closed() {
            true => ConnectionAfterError::Closed,
            false => ConnectionAfterError::Open,
        };
        state_of_code(error.code(), connection)
    }
}

/// Whether `tokio_postgres` reports the connection of an error closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConnectionAfterError {
    Open,
    Closed,
}

/// The classification of the code that `tokio_postgres` gives for an
/// error: a code only when the server replied with an error; with no code,
/// a closed connection is a lost connection. Pure.
fn state_of_code(
    code: Option<&tokio_postgres::error::SqlState>,
    connection: ConnectionAfterError,
) -> SqlStateOf {
    match (code, connection) {
        (Some(code), _) => SqlStateOf::of_database_error_code(Some(code.code())),
        (None, ConnectionAfterError::Closed) => SqlStateOf::ConnectionLost,
        (None, ConnectionAfterError::Open) => SqlStateOf::NotADatabaseError,
    }
}

static NULL_BOOL: Option<bool> = None;
static NULL_INT2: Option<i16> = None;
static NULL_INT4: Option<i32> = None;
static NULL_INT8: Option<i64> = None;
static NULL_TEXT: Option<String> = None;
static NULL_BYTEA: Option<Vec<u8>> = None;
static NULL_UUID: Option<uuid::Uuid> = None;
static NULL_TIMESTAMPTZ: Option<chrono::DateTime<chrono::Utc>> = None;

/// The driver value of one parameter. Pure.
fn sql_value(value: &StatementValue) -> &(dyn ToSql + Sync) {
    match value {
        StatementValue::Bool(value) => value,
        StatementValue::Int2(value) => value,
        StatementValue::Int4(value) => value,
        StatementValue::Int8(value) => value,
        StatementValue::Text(value) => value,
        StatementValue::Bytea(value) => value,
        StatementValue::Uuid(value) => value,
        StatementValue::Timestamptz(value) => value,
        StatementValue::Null(value_type) => null_of(*value_type),
    }
}

/// The PostgreSQL type of `value_type`, sent with the parameter so that
/// the statement needs no prepare round trip. Pure.
fn sql_type(value_type: CallerType) -> Type {
    match value_type {
        CallerType::Bool => Type::BOOL,
        CallerType::Int2 => Type::INT2,
        CallerType::Int4 => Type::INT4,
        CallerType::Int8 => Type::INT8,
        CallerType::Text => Type::TEXT,
        CallerType::Bytea => Type::BYTEA,
        CallerType::Uuid => Type::UUID,
        CallerType::Timestamptz => Type::TIMESTAMPTZ,
    }
}

/// SQL `NULL` of `value_type`. Pure.
fn null_of(value_type: CallerType) -> &'static (dyn ToSql + Sync) {
    match value_type {
        CallerType::Bool => &NULL_BOOL,
        CallerType::Int2 => &NULL_INT2,
        CallerType::Int4 => &NULL_INT4,
        CallerType::Int8 => &NULL_INT8,
        CallerType::Text => &NULL_TEXT,
        CallerType::Bytea => &NULL_BYTEA,
        CallerType::Uuid => &NULL_UUID,
        CallerType::Timestamptz => &NULL_TIMESTAMPTZ,
    }
}

/// The value of column `index` read as the declared type of `column`.
///
/// Errors: the driver's error for a column that the row does not have, or
/// that does not decode as the declared type.
fn column_value(
    row: &Row,
    index: usize,
    column: &CallerColumn,
) -> Result<StatementValue, tokio_postgres::Error> {
    let value_type = column.value_type;
    match value_type {
        CallerType::Bool => read(row, index, value_type, StatementValue::Bool),
        CallerType::Int2 => read(row, index, value_type, StatementValue::Int2),
        CallerType::Int4 => read(row, index, value_type, StatementValue::Int4),
        CallerType::Int8 => read(row, index, value_type, StatementValue::Int8),
        CallerType::Text => read(row, index, value_type, StatementValue::Text),
        CallerType::Bytea => read(row, index, value_type, StatementValue::Bytea),
        CallerType::Uuid => read(row, index, value_type, StatementValue::Uuid),
        CallerType::Timestamptz => read(row, index, value_type, StatementValue::Timestamptz),
    }
}

/// Column `index` as `T`, wrapped by `wrap`; SQL `NULL` is the null of
/// `value_type`.
fn read<T>(
    row: &Row,
    index: usize,
    value_type: CallerType,
    wrap: fn(T) -> StatementValue,
) -> Result<StatementValue, tokio_postgres::Error>
where
    T: for<'a> FromSql<'a>,
{
    let value: Option<T> = row.try_get(index)?;
    Ok(match value {
        Some(value) => wrap(value),
        None => StatementValue::Null(value_type),
    })
}

#[cfg(test)]
mod tests {
    use tokio_postgres::types::IsNull;

    use super::*;

    /// A server code gives its SQLSTATE; an error that is no server reply
    /// gives none. (`tokio_postgres` builds a server error only from a
    /// server reply, so the code path takes the driver's own constants.)
    #[test]
    fn sql_state_classifies_each_kind_of_error() {
        use tokio_postgres::error::SqlState as DriverState;

        assert_eq!(
            state_of_code(
                Some(&DriverState::UNDEFINED_TABLE),
                ConnectionAfterError::Open
            ),
            SqlStateOf::Database(horsies_core::SqlStateCode::parse("42P01").unwrap())
        );
        // A server code wins over a closed connection: class 08 has its own
        // rule.
        assert_eq!(
            state_of_code(
                Some(&DriverState::CONNECTION_FAILURE),
                ConnectionAfterError::Closed
            ),
            SqlStateOf::Database(horsies_core::SqlStateCode::parse("08006").unwrap())
        );
        assert_eq!(
            state_of_code(None, ConnectionAfterError::Open),
            SqlStateOf::NotADatabaseError
        );
        assert_eq!(
            state_of_code(None, ConnectionAfterError::Closed),
            SqlStateOf::ConnectionLost
        );
        assert_eq!(
            // `__private_api_timeout` is doc-hidden: it exists in the
            // `=0.7.18` pin of this crate; a bump must re-check it.
            TokioPostgresCaller::sql_state(&tokio_postgres::Error::__private_api_timeout()),
            SqlStateOf::NotADatabaseError
        );
    }

    /// The text of an encode answer for an assertion message: `IsNull` has
    /// no `Debug`.
    fn encoded_text(encoded: &Result<IsNull, Box<dyn std::error::Error + Sync + Send>>) -> String {
        match encoded {
            Ok(IsNull::No) => "Ok(IsNull::No)".to_owned(),
            Ok(IsNull::Yes) => "Ok(IsNull::Yes)".to_owned(),
            Err(error) => format!("Err({error})"),
        }
    }

    /// Each value is sent as the type that its cast names, and encodes as
    /// that type; a null encodes as SQL `NULL`.
    #[test]
    fn each_value_encodes_as_its_declared_type() {
        let values = [
            (StatementValue::Bool(true), Type::BOOL),
            (StatementValue::Int2(2), Type::INT2),
            (StatementValue::Int4(4), Type::INT4),
            (StatementValue::Int8(8), Type::INT8),
            (StatementValue::Text("text".to_owned()), Type::TEXT),
            (StatementValue::Bytea(vec![1, 2]), Type::BYTEA),
            (StatementValue::Uuid(uuid::Uuid::nil()), Type::UUID),
            (
                StatementValue::Timestamptz(chrono::Utc::now()),
                Type::TIMESTAMPTZ,
            ),
        ];
        for (value, sql_type) in values {
            assert_eq!(super::sql_type(value.caller_type()), sql_type, "{value:?}");
            let mut written = bytes::BytesMut::new();
            let encoded = sql_value(&value).to_sql_checked(&sql_type, &mut written);
            assert!(
                matches!(encoded, Ok(IsNull::No)),
                "{value:?}: {}",
                encoded_text(&encoded)
            );
            let null = null_of(value.caller_type()).to_sql_checked(&sql_type, &mut written);
            assert!(
                matches!(null, Ok(IsNull::Yes)),
                "{value:?}: {}",
                encoded_text(&null)
            );
        }
    }
}
