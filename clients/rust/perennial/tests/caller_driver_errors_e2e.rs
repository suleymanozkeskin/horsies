//! End-to-end test of the two driver adapters of a caller transaction (`tokio-postgres` and `sqlx`): both give the
//! same SQLSTATE and the same text for a statement that the server refuses.
//!
//! The test makes its own database on the server of `PERENNIAL_TEST_DATABASE_URL`
//! (`perennial_test_support::database::TestDatabase`, named with the prefix of `PERENNIAL_TEST_DATABASE_PREFIX`) and drops
//! it at the end.
#![cfg(all(feature = "sqlx", feature = "tokio-postgres"))]

use perennial::{CallerConnection, CallerStatementError};
use perennial_test_support::database::TestDatabase;
use sqlx::Connection;

const REFUSED: &str = "DO $$ BEGIN \
    RAISE EXCEPTION 'no seat is free' \
    USING ERRCODE = 'P0002', DETAIL = 'Seat 7 is taken.', HINT = 'Choose another seat.'; \
    END $$";

fn expected() -> CallerStatementError {
    CallerStatementError {
        sqlstate: "P0002".to_owned(),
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
    assert_eq!(
        (refused.sqlstate, refused.message),
        (expected().sqlstate, expected().message)
    );

    let mut connection = sqlx::PgConnection::connect(database.url())
        .await
        .expect("the sqlx connection");
    let mut transaction = connection.begin().await.expect("begin");
    let refused = CallerConnection::execute(&mut transaction, REFUSED, &[])
        .await
        .expect_err("the server refuses the statement");
    assert_eq!(
        (refused.sqlstate, refused.message),
        (expected().sqlstate, expected().message)
    );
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
    assert_eq!(refused.sqlstate, "22P02");
    let after = CallerConnection::query(&mut transaction, READ_NUMBER, &["7"])
        .await
        .expect_err("the transaction is aborted");
    assert_eq!(after.sqlstate, "25P02");

    let mut connection = sqlx::PgConnection::connect(database.url())
        .await
        .expect("the sqlx connection");
    let mut transaction = connection.begin().await.expect("begin");
    let refused = CallerConnection::query(&mut transaction, READ_NUMBER, &["seven"])
        .await
        .expect_err("the adapter refuses the text");
    assert_eq!(refused.sqlstate, "");
    let after = CallerConnection::query(&mut transaction, READ_NUMBER, &["7"])
        .await
        .expect("the transaction goes on");
    assert_eq!(after, vec![vec![Some("7".to_owned())]]);
}
