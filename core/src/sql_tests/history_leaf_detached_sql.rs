//! The leaf check of a move to history after migration 1023
//! (`horsies_require_history_leaf`), through its case file
//! (`cases/history_leaf_detached_cases.sql`): an attached leaf passes, a
//! detached leaf refuses the single and the batch move with 55H01 before
//! the insert and keeps the live rows, and the leaf attached again passes.
//! The file runs in one transaction that is rolled back.

use super::harness::{assert_passed_cases, BaselineDatabase, PASSED_PREFIX};

const CASES_SQL: &str = include_str!("cases/history_leaf_detached_cases.sql");

/// The checks of `history_leaf_detached_cases.sql`. A check added to the
/// file changes it.
const PASSED_CASES: usize = 5;

/// A failed case raises `case failed: <name>`, which fails this test with the
/// case name in the error.
#[tokio::test]
async fn history_leaf_detached_cases_pass() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    session
        .run_script_rolled_back("history_leaf_detached_cases.sql", CASES_SQL)
        .await;
    assert_passed_cases(&session.notices_after(PASSED_PREFIX), PASSED_CASES);
}
