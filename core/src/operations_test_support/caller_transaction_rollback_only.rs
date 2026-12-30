//! Helpers of the tests of `broker::caller_transaction::rollback_only`.

use crate::operations::caller::test_adapter::TestCallerTransaction;
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

pub(crate) async fn fixture_with_rows_table() -> TaskSendFixture {
    let fixture = TaskSendFixture::new().await;
    sql::query("CREATE TABLE caller_rows (id int PRIMARY KEY)")
        .execute(&fixture.pool)
        .await
        .expect("create the table of the caller");
    fixture
}

pub(crate) async fn insert(caller: &TestCallerTransaction, id: i32) {
    caller
        .client()
        .execute("INSERT INTO caller_rows (id) VALUES ($1)", &[&id])
        .await
        .expect("insert a row in the caller's transaction");
}

pub(crate) async fn rows(fixture: &TaskSendFixture) -> Vec<i32> {
    sql::query_scalar::<i32>("SELECT id FROM caller_rows ORDER BY id")
        .fetch_all(&fixture.pool)
        .await
        .expect("read the rows of the caller")
}
