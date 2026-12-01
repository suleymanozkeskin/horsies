//! The rerun in the caller's transaction of migration 1021: the
//! single-session cases (`cases/rerun_in_cases.sql`): each outcome of
//! `horsies_rerun_in_read`, `horsies_rerun_in` and
//! `horsies_rerun_in_refusal`, the fence before every other check, the
//! answers of kind `TASK_RERUN`, `horsies_rerun_command_result` for each
//! source, and the answer shape CHECK.

use super::harness::BaselineDatabase;

const CASES_SQL: &str = include_str!("cases/rerun_in_cases.sql");

/// A failed case raises with its label, which fails this test with the case
/// in the error.
#[tokio::test]
async fn rerun_in_single_session_cases() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    session
        .run_script_rolled_back("rerun_in_cases.sql", CASES_SQL)
        .await;
}
