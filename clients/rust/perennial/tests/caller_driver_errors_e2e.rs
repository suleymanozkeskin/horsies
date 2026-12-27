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
