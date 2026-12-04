//! The failure tolerance `ONLY` of migration 1038
//! (`core/migrations/1038_allow_failed_only.sql`).
//!
//! The case file `cases/allow_failed_only_cases.sql` runs with the helpers of
//! `cases/baseline_workflow_fixtures.sql`, in one transaction that is rolled
//! back: the readiness of a join `ALL` node per tolerated dependency, the
//! `SKIPPED` cascade per edge, a sub-workflow node with `ONLY`, the kind and
//! the list that the start writes, the run end against `ALL`, and the
//! refusals of the start.

use super::baseline_workflow_functions::FIXTURES_SQL;
use super::harness::BaselineDatabase;

const CASES_SQL: &str = include_str!("cases/allow_failed_only_cases.sql");

#[tokio::test]
async fn allow_failed_only_cases_pass() {
    let database = BaselineDatabase::create(&[FIXTURES_SQL]).await;
    let session = database.session().await;
    session
        .run_script_rolled_back("allow_failed_only_cases.sql", CASES_SQL)
        .await;
}
