//! `create` on the programs of the wait edge tests: the registration reads the edges that the client sent and
//! answers the same code as `check`.
//!
//! Each test makes its own database, named with the prefix of `HORSIES_TEST_DATABASE_PREFIX`, and drops it at the end.

use horsies::{CheckProblemCode, Definitions, TestRuntime, TestRuntimeReason, TestSettings};

// The module is shared with the unit tests of the crate, which use programs that this test does not.
#[allow(dead_code)]
#[path = "support/wait_edge_programs.rs"]
mod programs;

const PSQL: &str = "/Applications/Postgres.app/Contents/Versions/18/bin/psql";
const DEFAULT_PREFIX: &str = "horsies_rs_";

struct ScratchDatabase {
    admin_url: String,
    name: String,
    url: String,
}

impl ScratchDatabase {
    fn create(suffix: &str) -> ScratchDatabase {
        let admin_url = std::env::var("HORSIES_TEST_DATABASE_URL")
            .expect("HORSIES_TEST_DATABASE_URL must be set");
        let prefix = std::env::var("HORSIES_TEST_DATABASE_PREFIX")
            .unwrap_or_else(|_| DEFAULT_PREFIX.to_owned());
        let name = format!("{prefix}we_{suffix}");
        let (server, _) = admin_url
            .rsplit_once('/')
            .expect("the URL ends with a database name");
        let scratch = ScratchDatabase {
            url: format!("{server}/{name}"),
            admin_url,
            name,
        };
        scratch.statement(&format!("DROP DATABASE IF EXISTS {}", scratch.name));
        scratch.statement(&format!("CREATE DATABASE {}", scratch.name));
        scratch
    }

    fn statement(&self, sql: &str) {
        let status = std::process::Command::new(PSQL)
            .args([self.admin_url.as_str(), "-v", "ON_ERROR_STOP=1", "-qc", sql])
            .status()
            .expect("psql starts");
        assert!(status.success(), "{sql} failed");
    }
}

impl Drop for ScratchDatabase {
    fn drop(&mut self) {
        self.statement(&format!("DROP DATABASE IF EXISTS {}", self.name));
    }
}

/// The problem codes that `create` answers, none when it accepts the definitions.
async fn create_answer(suffix: &str, definitions: Definitions) -> Vec<CheckProblemCode> {
    let database = ScratchDatabase::create(suffix);
    let answer: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions,
        TestSettings::new(database.url.clone()),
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
        create_answer("durable_parent", programs::unlimited_durable_parent()).await,
        []
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_accepts_a_graph_parent_with_no_limit_that_starts_a_limited_durable_child() {
    assert_eq!(
        create_answer("graph_parent", programs::unlimited_graph_parent()).await,
        []
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_refuses_two_limited_durable_functions_that_run_each_other_with_run_limit_wait_cycle()
 {
    assert_eq!(
        create_answer("cycle", programs::limit_cycle()).await,
        [CheckProblemCode::RunLimitWaitCycle; 2]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_refuses_a_limited_durable_function_that_runs_an_unlimited_one_that_runs_it_back() {
    assert_eq!(
        create_answer(
            "through_unlimited",
            programs::limit_cycle_through_unlimited()
        )
        .await,
        [CheckProblemCode::RunLimitWaitCycle]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_refuses_an_unnameable_child_without_waits_on_and_accepts_it_with_waits_on() {
    assert_eq!(
        create_answer("dynamic_parent", programs::dynamic_parent()).await,
        [CheckProblemCode::WaitTargetsNotDeclared]
    );
    assert_eq!(
        create_answer(
            "dynamic_parent_with_waits_on",
            programs::dynamic_parent_with_waits_on()
        )
        .await,
        []
    );
}
