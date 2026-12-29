//! `create` on the programs of the wait edge tests: the registration reads the edges that the client sent and
//! answers the same code as `check`.
//!
//! Each test makes its own database (`perennial_test_support::database::TestDatabase`) and drops it at the end.

use perennial::{
    CheckProblemCode, Definitions, TestRuntime, TestSettings, sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;

// The module is shared with the unit tests of the crate, which use programs that this test does not.
#[allow(dead_code)]
#[path = "support/wait_edge_programs.rs"]
mod programs;

/// The problem codes that `create` answers, none when it accepts the definitions.
async fn create_answer(definitions: Definitions) -> Vec<CheckProblemCode> {
    let database = TestDatabase::create().await;
    let answer: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions,
        TestSettings::new(database.url().to_owned()),
        async |_runtime| Ok(()),
    )
    .await;
    match answer {
        Ok(()) => Vec::new(),
        Err(TestRuntimeReason::InvalidConfig(invalid)) => invalid
            .problems
            .iter()
            .map(|problem| problem.code)
            .collect(),
        Err(other) => panic!("create answered {other:?}, not InvalidConfig"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_accepts_a_durable_parent_with_no_limit_that_runs_a_limited_durable_child() {
    assert_eq!(
        create_answer(programs::unlimited_durable_parent()).await,
        []
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_accepts_a_graph_parent_with_no_limit_that_starts_a_limited_durable_child() {
    assert_eq!(create_answer(programs::unlimited_graph_parent()).await, []);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_refuses_two_limited_durable_functions_that_run_each_other_with_run_limit_wait_cycle()
 {
    assert_eq!(
        create_answer(programs::limit_cycle()).await,
        [CheckProblemCode::RunLimitWaitCycle; 2]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_refuses_a_limited_durable_function_that_runs_an_unlimited_one_that_runs_it_back() {
    assert_eq!(
        create_answer(programs::limit_cycle_through_unlimited()).await,
        [CheckProblemCode::RunLimitWaitCycle]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_refuses_an_unnameable_child_and_accepts_it_with_its_candidates() {
    assert_eq!(
        create_answer(programs::dynamic_parent()).await,
        [CheckProblemCode::WaitTargetsNotDeclared]
    );
    assert_eq!(
        create_answer(programs::dynamic_parent_with_among()).await,
        []
    );
}
