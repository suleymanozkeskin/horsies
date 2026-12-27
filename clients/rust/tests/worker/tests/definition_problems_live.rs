//! A live worker whose definitions the core refuses: each problem is listed once, with the core's code, subject and
//! text, and the worker writes nothing (v0.9.0).

use std::path::Path;

use perennial_test_support::process::TestProcess;
use perennial_test_worker::harness::{Must, READY_LIMIT, Suite};
use perennial_test_worker::instance::{INSTANCE_ENV, Instance, Profile};
use perennial_test_worker::tasks::problems::{
    BAD_CRON_SCHEDULE, NAMED_TWICE, SIGNAL_LIMITS_WORKFLOW, SIGNAL_NAME,
};
use serial_test::serial;

const BIN: &str = env!("CARGO_BIN_EXE_perennial-test-worker");

/// Definitions with a signal of two buffer limits on two versions of one workflow, a task name declared twice and a
/// schedule with a cron text of three fields: the worker exits with the core's three problems, each once, in the
/// order of the catalog (spec `spec/model/catalog.toml`). The texts are the core's (`core/src/check/rules/names.rs`,
/// `core/src/worker/scheduler/calculator.rs`). No schema is written, and the database then serves a worker of valid
/// definitions.
#[tokio::test]
#[serial]
async fn test_refused_definitions_give_each_core_problem_once() {
    let suite = Suite::start(BIN, Instance::CustomQueues).await;
    let refused_env: Vec<(&'static str, String)> = suite
        .process_env()
        .into_iter()
        .map(|(name, value)| match name {
            INSTANCE_ENV => (name, Instance::DefinitionProblems.name().to_owned()),
            _ => (name, value),
        })
        .collect();
    let mut refused = TestProcess::spawn(
        "worker of refused definitions",
        Path::new(BIN),
        ["worker", "--profile", Profile::Isolated1.name()],
        &refused_env,
    );
    let status = match refused.wait_exit_with_output(READY_LIMIT).await {
        Some(status) => status,
        None => panic!(
            "the refused worker did not exit within {READY_LIMIT:?}\n{}",
            refused.report()
        ),
    };
    assert_eq!(status.code(), Some(1), "{}", refused.report());

    let expected = format!(
        "invalid Perennial config (3 item(s)); \
         TASK_NAME_REPEATED [tasks]: `{NAMED_TWICE}` is declared more than once; \
         SIGNAL_BUFFER_LIMIT_CONFLICT [workflow {SIGNAL_LIMITS_WORKFLOW}]: signal `{SIGNAL_NAME}` is declared with \
         the buffer limits [8, 16]; \
         CRON_EXPRESSION_MALFORMED [schedule {BAD_CRON_SCHEDULE}]: invalid schedule pattern: expected 5 \
         whitespace-separated cron fields, got 3"
    );
    assert!(refused.logs_contain(&expected), "{}", refused.report());
    for code in [
        "TASK_NAME_REPEATED",
        "SIGNAL_BUFFER_LIMIT_CONFLICT",
        "CRON_EXPRESSION_MALFORMED",
    ] {
        let found: usize = refused
            .logs()
            .iter()
            .map(|line| line.matches(code).count())
            .sum();
        assert_eq!(found, 1, "{code}\n{}", refused.report());
    }

    let perennial_schemas: i64 = suite
        .client()
        .await
        .query_one(
            "SELECT count(*) FROM pg_namespace WHERE nspname = 'perennial'",
            &[],
        )
        .await
        .must("count the Perennial schema")
        .get(0);
    assert_eq!(perennial_schemas, 0, "the refused worker wrote nothing");

    let _worker = suite.worker(Profile::Isolated1).await;
}
