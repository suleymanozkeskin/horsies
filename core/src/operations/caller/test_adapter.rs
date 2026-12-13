//! A driver adapter for the tests: the caller's transaction on its own
//! connection.
//!
//! [`TestCallerTransaction`] is what a client's adapter of a driver is: it
//! runs the text of a [`CallerStatement`] with its values on a connection that
//! the core does not own, inside a transaction that the test begins and ends.
//! The core never commits and never rolls back it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, Row};
use uuid::Uuid;

use crate::core::history::rerun::{
    BoundedRows, CallerColumn, CallerResult, CallerRow, CallerStatement, CallerTransaction,
    CallerType, RowShape, SqlStateOf, StatementValue,
};

/// The error of the test driver.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(crate) struct TestDriverError(tokio_postgres::Error);

/// A transaction on a connection of its own, as the test of a caller keeps it.
pub(crate) struct TestCallerTransaction {
    client: Client,
}

impl TestCallerTransaction {
    /// A connection to `url` with a transaction begun on it.
    pub(crate) async fn begin(url: &str) -> Self {
        let client = crate::test_support::connect(url).await;
        client
            .batch_execute("BEGIN ISOLATION LEVEL READ COMMITTED")
            .await
            .expect("begin the caller's transaction");
        Self { client }
    }

    /// Commits the caller's transaction, as the caller does.
    pub(crate) async fn commit(&self) {
        self.client
            .batch_execute("COMMIT")
            .await
            .expect("commit the caller's transaction");
    }

    /// Rolls the caller's transaction back, as the caller does.
    pub(crate) async fn rollback(&self) {
        self.client
            .batch_execute("ROLLBACK")
            .await
            .expect("roll back the caller's transaction");
    }

    /// The connection, for the reads of a test.
    pub(crate) fn client(&self) -> &Client {
        &self.client
    }
}

fn boxed(value: &StatementValue) -> Box<dyn ToSql + Sync + Send> {
    match value {
        StatementValue::Bool(v) => Box::new(*v),
        StatementValue::Int2(v) => Box::new(*v),
        StatementValue::Int4(v) => Box::new(*v),
        StatementValue::Int8(v) => Box::new(*v),
        StatementValue::Text(v) => Box::new(v.clone()),
        StatementValue::Bytea(v) => Box::new(v.clone()),
        StatementValue::Uuid(v) => Box::new(*v),
        StatementValue::Timestamptz(v) => Box::new(*v),
        StatementValue::Int2Array(v) => Box::new(v.clone()),
        StatementValue::Int4Array(v) => Box::new(v.clone()),
        StatementValue::Int8Array(v) => Box::new(v.clone()),
        StatementValue::TextArray(v) => Box::new(v.clone()),
        StatementValue::ByteaArray(v) => Box::new(v.clone()),
        StatementValue::UuidArray(v) => Box::new(v.clone()),
        StatementValue::TimestamptzArray(v) => Box::new(v.clone()),
        StatementValue::Null(value_type) => null_of(*value_type),
    }
}

fn null_of(value_type: CallerType) -> Box<dyn ToSql + Sync + Send> {
    match value_type {
        CallerType::Bool => Box::new(None::<bool>),
        CallerType::Int2 => Box::new(None::<i16>),
        CallerType::Int4 => Box::new(None::<i32>),
        CallerType::Int8 => Box::new(None::<i64>),
        CallerType::Text => Box::new(None::<String>),
        CallerType::Bytea => Box::new(None::<Vec<u8>>),
        CallerType::Uuid => Box::new(None::<Uuid>),
        CallerType::Timestamptz => Box::new(None::<DateTime<Utc>>),
        CallerType::Int2Array => Box::new(None::<Vec<i16>>),
        CallerType::Int4Array => Box::new(None::<Vec<i32>>),
        CallerType::Int8Array => Box::new(None::<Vec<i64>>),
        CallerType::TextArray => Box::new(None::<Vec<String>>),
        CallerType::ByteaArray => Box::new(None::<Vec<Vec<u8>>>),
        CallerType::UuidArray => Box::new(None::<Vec<Uuid>>),
        CallerType::TimestamptzArray => Box::new(None::<Vec<DateTime<Utc>>>),
    }
}

fn column_value(row: &Row, column: &CallerColumn) -> Result<StatementValue, TestDriverError> {
    macro_rules! get {
        ($rust:ty, $variant:ident) => {
            row.try_get::<_, Option<$rust>>(column.name)
                .map_err(TestDriverError)?
                .map(StatementValue::$variant)
        };
    }
    let value = match column.value_type {
        CallerType::Bool => get!(bool, Bool),
        CallerType::Int2 => get!(i16, Int2),
        CallerType::Int4 => get!(i32, Int4),
        CallerType::Int8 => get!(i64, Int8),
        CallerType::Text => get!(String, Text),
        CallerType::Bytea => get!(Vec<u8>, Bytea),
        CallerType::Uuid => get!(Uuid, Uuid),
        CallerType::Timestamptz => get!(DateTime<Utc>, Timestamptz),
        CallerType::Int2Array => get!(Vec<i16>, Int2Array),
        CallerType::Int4Array => get!(Vec<i32>, Int4Array),
        CallerType::Int8Array => get!(Vec<i64>, Int8Array),
        CallerType::TextArray => get!(Vec<String>, TextArray),
        CallerType::ByteaArray => get!(Vec<Vec<u8>>, ByteaArray),
        CallerType::UuidArray => get!(Vec<Uuid>, UuidArray),
        CallerType::TimestamptzArray => get!(Vec<DateTime<Utc>>, TimestamptzArray),
    };
    Ok(value.unwrap_or(StatementValue::Null(column.value_type)))
}

fn caller_row(row: &Row, statement: &CallerStatement) -> Result<CallerRow, TestDriverError> {
    let mut values = Vec::with_capacity(statement.columns().len());
    for column in statement.columns() {
        values.push(column_value(row, column)?);
    }
    Ok(CallerRow::new(values))
}

impl CallerTransaction for TestCallerTransaction {
    type Error = TestDriverError;

    async fn run(&mut self, statement: &CallerStatement) -> Result<CallerResult, TestDriverError> {
        let boxed_values: Vec<Box<dyn ToSql + Sync + Send>> =
            statement.parameters().iter().map(boxed).collect();
        let references: Vec<&(dyn ToSql + Sync)> = boxed_values
            .iter()
            .map(|value| {
                let reference: &(dyn ToSql + Sync) = value.as_ref();
                reference
            })
            .collect();
        match statement.shape() {
            RowShape::NoRows => {
                let affected = self
                    .client
                    .execute(statement.sql(), &references)
                    .await
                    .map_err(TestDriverError)?;
                Ok(CallerResult::Affected(affected))
            }
            RowShape::One => {
                let row = self
                    .client
                    .query_one(statement.sql(), &references)
                    .await
                    .map_err(TestDriverError)?;
                Ok(CallerResult::One(caller_row(&row, statement)?))
            }
            RowShape::AtMost(bound) => {
                let rows = self
                    .client
                    .query(statement.sql(), &references)
                    .await
                    .map_err(TestDriverError)?;
                let mut decoded = Vec::with_capacity(rows.len());
                for row in &rows {
                    decoded.push(caller_row(row, statement)?);
                }
                let bounded = BoundedRows::new(statement.name(), bound, decoded)
                    .expect("the test server gives at most the bound of the statement");
                Ok(CallerResult::Rows(bounded))
            }
        }
    }

    fn sql_state(error: &TestDriverError) -> SqlStateOf {
        match error.0.as_db_error() {
            Some(server) => SqlStateOf::of_database_error_code(Some(server.code().code())),
            None => match error.0.is_closed() {
                true => SqlStateOf::ConnectionLost,
                false => SqlStateOf::NotADatabaseError,
            },
        }
    }
}
