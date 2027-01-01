//! A driver adapter for the tests: the caller's transaction on its own
//! connection.
//!
//! [`TestCallerTransaction`] is what a client's adapter of a driver is: it
//! runs the text of a [`CallerStatement`] with its values on a connection that
//! the core does not own, inside a transaction that the test begins and ends.
//! The core never commits and never rolls back it.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]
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
use tokio_postgres::{Client, Column, Row, Statement};
use uuid::Uuid;

use perennial_core_model::core::sql_state::SqlStateOf;
use perennial_core_store::history::rerun::{
    BoundedRows, CallerColumn, CallerResult, CallerRow, CallerStatement, CallerTransaction,
    CallerType, RowShape, StatementValue,
};

/// The error of the test driver.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct TestDriverError(tokio_postgres::Error);

/// A transaction on a connection of its own, as the test of a caller keeps it.
pub struct TestCallerTransaction {
    client: Client,
}

impl TestCallerTransaction {
    /// A connection to `url` with a transaction begun on it.
    pub async fn begin(url: &str) -> Self {
        let client = perennial_core_store::test_support::connect(url).await;
        client
            .batch_execute("BEGIN ISOLATION LEVEL READ COMMITTED")
            .await
            .expect("begin the caller's transaction");
        Self { client }
    }

    /// Commits the caller's transaction, as the caller does.
    pub async fn commit(&self) {
        self.client
            .batch_execute("COMMIT")
            .await
            .expect("commit the caller's transaction");
    }

    /// Rolls the caller's transaction back, as the caller does.
    pub async fn rollback(&self) {
        self.client
            .batch_execute("ROLLBACK")
            .await
            .expect("roll back the caller's transaction");
    }

    /// The connection, for the reads of a test.
    pub fn client(&self) -> &Client {
        &self.client
    }

    /// Checks that `statement` declares every column of its row in order:
    /// prepares it on the connection and compares the prepared columns with
    /// its declaration ([`assert_declared_columns`]). A statement of no rows
    /// declares no column, so it prepares with none. That is the check of
    /// every caller statement, whether or not a test runs it.
    pub(crate) async fn check_declared_columns(
        &self,
        statement: &CallerStatement,
    ) -> Result<(), TestDriverError> {
        let _prepared = self.prepared(statement).await?;
        Ok(())
    }

    /// `statement` prepared on the connection, after the check that it
    /// declares every column of its row in order
    /// ([`assert_declared_columns`]).
    async fn prepared(&self, statement: &CallerStatement) -> Result<Statement, TestDriverError> {
        let prepared = self
            .client
            .prepare(statement.sql())
            .await
            .map_err(TestDriverError)?;
        assert_declared_columns(&prepared, statement);
        Ok(prepared)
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

/// Asserts that `statement` declares every column of its prepared form
/// `prepared`, in the order of the row. The driver adapters of the clients
/// read a row by position, so a declaration that leaves a column out, adds
/// one or moves one makes them refuse the row or read a column as another;
/// this adapter reads by name and would hide it. A mismatch is a defect of
/// the core's statement.
fn assert_declared_columns(prepared: &Statement, statement: &CallerStatement) {
    let returned: Vec<&str> = prepared.columns().iter().map(Column::name).collect();
    let declared: Vec<&str> = statement
        .columns()
        .iter()
        .map(|column| column.name)
        .collect();
    assert_eq!(
        returned,
        declared,
        "the caller statement `{}` declares other columns than its row has, in order",
        statement.name()
    );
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
                let prepared = self.prepared(statement).await?;
                let rows = self
                    .client
                    .query(&prepared, &references)
                    .await
                    .map_err(TestDriverError)?;
                Ok(CallerResult::of_one_row_statement(rows, |row| {
                    caller_row(&row, statement)
                })?)
            }
            RowShape::AtMost(bound) => {
                let prepared = self.prepared(statement).await?;
                let rows = self
                    .client
                    .query(&prepared, &references)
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

/// Every caller statement of the core, listed by name here and built by the
/// module that owns it, prepares through the test adapter with the columns
/// that it declares. The source scan counts the construction sites of the
/// listed files: a statement that is added to one of them without a row here
/// fails this test, as does a declaration that leaves out, adds or moves a
/// column of its row.
#[cfg(test)]
const EXPECTED_CALLER_STATEMENTS: &[&str] = &[
    "app_outbox_insert",
    "app_outbox_insert_notify",
    "caller_read_clock",
    "caller_transaction_abort",
    "enqueue_admit_id_ranges",
    "enqueue_caller_insert_task_runs_queue_and_feed",
    "enqueue_caller_owe_notices",
    "enqueue_load_attempt_routes",
    "enqueue_load_queues_by_name",
    "enqueue_load_retention_classes",
    "enqueue_load_task_registrations",
    "enqueue_resolve_period_ranges",
    "enqueue_send_one_item_by_function",
    "outbox_held_caller_command_insert",
    "outbox_held_start_resolve_ranges",
    "signal_held_resolve_class_ranges",
    "signal_held_resolve_range",
    "wf_start_admit_id_ranges",
    "wf_start_insert_runs_wake_ups_and_feed",
    "wf_start_load_retention_classes",
    "wf_start_load_workflow_version",
    "wf_start_owe_notices",
    "wf_start_resolve_period_ranges",
];
#[cfg(test)]
const CALLER_STATEMENT_SOURCES: &[&str] = &[
    include_str!("../../../../store/src/broker/enqueue_task/caller_tx.rs"),
    include_str!("../../../../store/src/broker/outbox.rs"),
    include_str!("../../../../store/src/broker/outbox/held_workflow_calls.rs"),
    include_str!("../../../../store/src/broker/caller_transaction/clock.rs"),
    include_str!("../../../../store/src/broker/caller_transaction/held_signal.rs"),
    include_str!("../../../../store/src/broker/caller_transaction/rollback_only.rs"),
    include_str!("../../../../store/src/broker/send_in_one_statement/by_function.rs"),
    include_str!("../../../../store/src/workflow_engine/start_statement/inline.rs"),
    include_str!("../../../../store/src/workflow_engine/start_statement/insert.rs"),
];

#[tokio::test]
async fn every_caller_statement_declares_its_prepared_columns_in_order() {
    let fixture =
        perennial_core_store::test_support::task_send_fixture::TaskSendFixture::new().await;
    let caller = TestCallerTransaction::begin(fixture.pool.url()).await;
    let outbox = perennial_core_store::broker::outbox::AppOutbox::new(
        perennial_core_model::core::config::app_databases::AppDatabaseName::parse(
            "caller_column_check",
        )
        .expect("a valid app database name"),
        perennial_core_model::core::config::app_databases::OutboxSchema::public(),
        perennial_core_store::broker::outbox::OutboxNotice::NoNotice,
    );
    caller
        .client()
        .batch_execute(&outbox.install_sql())
        .await
        .expect("the test transaction creates the outbox table");
    let mut statements = Vec::new();
    statements.extend(
        perennial_core_store::broker::enqueue_task::caller_tx_statements_for_column_check(),
    );
    statements.extend(perennial_core_store::broker::outbox::caller_statements_for_column_check());
    statements.extend(
        perennial_core_store::broker::caller_transaction::clock::caller_statements_for_column_check(
        ),
    );
    statements.extend(
        perennial_core_store::broker::caller_transaction::held_signal::caller_statements_for_column_check(),
    );
    statements.extend(
        perennial_core_store::broker::caller_transaction::rollback_only::caller_statements_for_column_check(),
    );
    statements.extend(
        perennial_core_store::workflow_engine::start_statement::inline::caller_statements_for_column_check(),
    );
    statements.extend(
        perennial_core_store::workflow_engine::start_statement::insert_statements_for_column_check(
        ),
    );
    let mut names: Vec<&str> = statements.iter().map(CallerStatement::name).collect();
    names.sort_unstable();
    let mut expected = EXPECTED_CALLER_STATEMENTS.to_vec();
    expected.sort_unstable();
    assert_eq!(names, expected, "the list of every caller statement");
    let sites: usize = CALLER_STATEMENT_SOURCES
        .iter()
        .map(|source| {
            source.matches("CallerStatement::with_shape(").count()
                + source.matches("CallerStatement::new(").count()
        })
        .sum();
    assert_eq!(
        sites, 22,
        "each caller statement construction site of the core has a row in this test"
    );
    for statement in &statements {
        caller
            .check_declared_columns(statement)
            .await
            .unwrap_or_else(|error| {
                panic!(
                    "the caller statement `{}` does not declare its prepared columns: {error}",
                    statement.name()
                )
            });
    }
    caller.rollback().await;
}
