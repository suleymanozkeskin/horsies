//! The tests of `broker::caller_transaction::rollback_only` that use the layer operations.

use crate::operations::caller::test_adapter::TestCallerTransaction;
use crate::operations_test_support::caller_transaction_rollback_only::{
    fixture_with_rows_table, insert, rows,
};
use perennial_core_store::broker::caller_transaction::rollback_only::{
    make_rollback_only, RollbackOnly,
};

#[tokio::test]
async fn a_failed_call_leaves_a_transaction_that_commits_nothing() {
    let fixture = fixture_with_rows_table().await;
    let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
    insert(&caller, 1).await;
    let outcome = make_rollback_only(&mut caller).await;
    assert_eq!(outcome, Ok(RollbackOnly::AbortedByStatement));
    let later = caller.client().batch_execute("SELECT 1").await;
    let error = later.expect_err("a later statement fails in the aborted transaction");
    assert_eq!(error.code().map(|code| code.code()), Some("25P02"));
    caller.commit().await;
    assert_eq!(rows(&fixture).await, Vec::<i32>::new());
}

#[tokio::test]
async fn a_savepoint_set_before_the_call_still_lets_the_caller_go_on() {
    let fixture = fixture_with_rows_table().await;
    let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
    insert(&caller, 1).await;
    caller
        .client()
        .batch_execute("SAVEPOINT before_call")
        .await
        .expect("set the savepoint");
    insert(&caller, 2).await;
    let outcome = make_rollback_only(&mut caller).await;
    assert_eq!(outcome, Ok(RollbackOnly::AbortedByStatement));
    caller
        .client()
        .batch_execute("ROLLBACK TO SAVEPOINT before_call")
        .await
        .expect("roll back to the savepoint");
    insert(&caller, 3).await;
    caller.commit().await;
    assert_eq!(rows(&fixture).await, vec![1, 3]);
}

#[tokio::test]
async fn a_transaction_that_an_earlier_statement_aborted_is_already_rollback_only() {
    let fixture = fixture_with_rows_table().await;
    let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
    insert(&caller, 1).await;
    let _duplicate = caller
        .client()
        .execute("INSERT INTO caller_rows (id) VALUES (1)", &[])
        .await
        .expect_err("the duplicate key aborts the transaction");
    let outcome = make_rollback_only(&mut caller).await;
    assert_eq!(outcome, Ok(RollbackOnly::AbortedBefore));
    caller.commit().await;
    assert_eq!(rows(&fixture).await, Vec::<i32>::new());
}
