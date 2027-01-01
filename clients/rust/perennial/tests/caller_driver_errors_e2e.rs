//! End-to-end test of the two driver adapters of a caller transaction (`tokio-postgres` and `sqlx`): both give the
//! same SQLSTATE and the same text for a statement that the server refuses.
//!
//! The test makes its own database on the server of `PERENNIAL_TEST_DATABASE_URL`
//! (`perennial_test_support::database::TestDatabase`, named with the prefix of `PERENNIAL_TEST_DATABASE_PREFIX`) and drops
//! it at the end.
#![cfg(all(feature = "sqlx", feature = "tokio-postgres"))]

use perennial::{CallerConnection, CallerStatementError, DriverFailureCause, SqlState};
use perennial_test_support::database::TestDatabase;
use sqlx::Connection;

const REFUSED: &str = "DO $$ BEGIN \
    RAISE EXCEPTION 'no seat is free' \
    USING ERRCODE = 'P0002', DETAIL = 'Seat 7 is taken.', HINT = 'Choose another seat.'; \
    END $$";

fn refused_with(sqlstate: &str) -> DriverFailureCause {
    DriverFailureCause::RefusedByDatabase {
        sqlstate: SqlState::parse(sqlstate).expect("a SQLSTATE"),
    }
}

fn expected() -> CallerStatementError {
    CallerStatementError {
        cause: refused_with("P0002"),
        message: "no seat is free\nDETAIL: Seat 7 is taken.\nHINT: Choose another seat.".to_owned(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_statement_gives_the_message_the_detail_and_the_hint_through_each_driver() {
    let database = TestDatabase::create().await;

    let mut client = database.connect().await;
    let mut transaction = client.transaction().await.expect("begin");
    let refused = CallerConnection::execute(&mut transaction, REFUSED, &[])
        .await
        .expect_err("the server refuses the statement");
    assert_eq!(refused, expected());

    let mut connection = sqlx::PgConnection::connect(database.url())
        .await
        .expect("the sqlx connection");
    let mut transaction = connection.begin().await.expect("begin");
    let refused = CallerConnection::execute(&mut transaction, REFUSED, &[])
        .await
        .expect_err("the server refuses the statement");
    assert_eq!(refused, expected());
}

/// A parameter text that does not fit its type, as the contract of `CallerConnection` states: the server refuses it through
/// `tokio-postgres` and the transaction is aborted; the `sqlx` adapter refuses it before the statement, and the
/// transaction goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_parameter_text_that_does_not_fit_its_type_is_refused_as_the_contract_states() {
    const READ_NUMBER: &str = "SELECT $1::bigint AS n";
    let database = TestDatabase::create().await;

    let mut client = database.connect().await;
    let mut transaction = client.transaction().await.expect("begin");
    let refused = CallerConnection::query(&mut transaction, READ_NUMBER, &["seven"])
        .await
        .expect_err("the server refuses the text");
    assert_eq!(refused.cause, refused_with("22P02"));
    let after = CallerConnection::query(&mut transaction, READ_NUMBER, &["7"])
        .await
        .expect_err("the transaction is aborted");
    assert_eq!(after.cause, refused_with("25P02"));

    let mut connection = sqlx::PgConnection::connect(database.url())
        .await
        .expect("the sqlx connection");
    let mut transaction = connection.begin().await.expect("begin");
    let refused = CallerConnection::query(&mut transaction, READ_NUMBER, &["seven"])
        .await
        .expect_err("the adapter refuses the text");
    assert_eq!(refused.cause, DriverFailureCause::DriverFailed);
    let after = CallerConnection::query(&mut transaction, READ_NUMBER, &["7"])
        .await
        .expect("the transaction goes on");
    assert_eq!(after, vec![vec![Some("7".to_owned())]]);
}

/// The statement that ends the server process of its own connection, and the next statement on that connection.
const END_THE_SESSION: &str = "SELECT pg_terminate_backend(pg_backend_pid())::text";

/// The connection is gone after the server ended the session: each adapter says so for the next statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_statement_on_a_connection_that_the_server_ended_is_a_lost_connection_through_each_driver()
 {
    let database = TestDatabase::create().await;

    let mut client = database.connect().await;
    let mut transaction = client.transaction().await.expect("begin");
    CallerConnection::query(&mut transaction, END_THE_SESSION, &[])
        .await
        .expect_err("the session ends");
    let after = CallerConnection::query(&mut transaction, "SELECT 1", &[])
        .await
        .expect_err("the connection is gone");
    assert_eq!(after.cause, DriverFailureCause::ConnectionLost, "{after:?}");

    let mut connection = sqlx::PgConnection::connect(database.url())
        .await
        .expect("the sqlx connection");
    let mut transaction = connection.begin().await.expect("begin");
    CallerConnection::query(&mut transaction, END_THE_SESSION, &[])
        .await
        .expect_err("the session ends");
    let after = CallerConnection::query(&mut transaction, "SELECT 1", &[])
        .await
        .expect_err("the connection is gone");
    assert_eq!(after.cause, DriverFailureCause::ConnectionLost, "{after:?}");
}

#[test]
fn a_text_that_is_no_sqlstate_is_refused_with_its_cause() {
    use perennial::SqlStateRefused;
    assert_eq!(
        SqlState::parse("23505").map(|state| state.to_string()),
        Ok("23505".to_owned())
    );
    assert_eq!(
        SqlState::parse(""),
        Err(SqlStateRefused::WrongLength { given_bytes: 0 })
    );
    assert_eq!(
        SqlState::parse("2350a"),
        Err(SqlStateRefused::InvalidByte { position: 4 })
    );
}
