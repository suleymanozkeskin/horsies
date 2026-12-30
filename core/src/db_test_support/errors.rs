//! A refusal that a server gives, and the deadline of a test.

use crate::db::WorkDeadline;
use crate::db_test_support::databases::TestDatabase;
use std::time::Duration;

/// The time that a test gives one unit of work on a healthy test database.
pub(crate) const TEST_WORK_BOUND: Duration = Duration::from_secs(60);

/// The deadline of a unit of work in a test, from now.
pub(crate) fn test_deadline() -> WorkDeadline {
    WorkDeadline::caller_work(TEST_WORK_BOUND)
}

/// The server error of a statement that raises SQLSTATE `code` with the
/// primary message `message`, on the test database of this test. `code` is
/// five characters of `[0-9A-Z]` and `message` holds no quote.
///
/// # Panics
///
/// When the server does not raise: the test cannot run.
pub(crate) async fn raised_server_error(
    code: &str,
    message: &str,
) -> tokio_postgres::error::DbError {
    let database = TestDatabase::create_empty().await;
    let refused = database
        .client()
        .batch_execute(&format!(
            "DO $$ BEGIN RAISE EXCEPTION '{message}' USING ERRCODE = '{code}'; END $$"
        ))
        .await
        .expect_err("the server raises the SQLSTATE");
    let error = refused
        .as_db_error()
        .expect("the refusal is a server error")
        .clone();
    database.drop().await;
    error
}
