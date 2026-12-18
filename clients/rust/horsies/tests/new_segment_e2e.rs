//! End-to-end tests of `new_segment` on the test runtime, for the async and the blocking durable function: the
//! first segment rolls the run over into version 2 of the same workflow name, and the run completes there.
//!
//! Each test makes its own database named with the prefix of `HORSIES_TEST_DATABASE_PREFIX` (default `horsies_l3n_`) and drops it at the end.

use std::time::Duration;

use horsies::{
    BlockingDurableFunction, BlockingDurableFunctionSpec, Definitions, DurableFunction,
    DurableFunctionSpec, Execution, NoError, Queue, Retention, RunStop, TestRuntime,
    TestRuntimeReason, TestSettings, WaitAnswer, WorkflowContext, blocking,
};

const PSQL: &str = "/Applications/Postgres.app/Contents/Versions/18/bin/psql";
const Q: Queue = Queue::new("segment_q", 1);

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
            .unwrap_or_else(|_| "horsies_l3n_".to_owned());
        let name = format!("{prefix}{suffix}");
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

struct RollV1;

#[horsies::workflow]
impl DurableFunction for RollV1 {
    const NAME: &'static str = "segment_roll";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, horsies::RunDeadline::NoDeadline)
            .queue(Q)
            .retention(Retention::days(1))
    }

    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        match ctx.new_segment::<RollV2>(format!("{input}>v2")) {
            Ok(segment) => Err(segment.into()),
            Err(open) => panic!("no step is open: {open:?}"),
        }
    }
}

struct RollV2;

#[horsies::workflow]
impl DurableFunction for RollV2 {
    const NAME: &'static str = "segment_roll";
    const VERSION: u16 = 2;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, horsies::RunDeadline::NoDeadline)
            .queue(Q)
            .retention(Retention::days(1))
    }

    async fn run(_ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        Ok(format!("done:{input}"))
    }
}

struct BlockingRollV1;

#[horsies::workflow]
impl BlockingDurableFunction for BlockingRollV1 {
    const NAME: &'static str = "segment_roll_blocking";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> BlockingDurableFunctionSpec<Self> {
        BlockingDurableFunctionSpec::new(Execution::Shared, horsies::RunDeadline::NoDeadline)
            .queue(Q)
            .retention(Retention::days(1))
    }

    fn run(ctx: blocking::WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        match ctx.new_segment::<BlockingRollV2>(format!("{input}>v2")) {
            Ok(segment) => Err(segment.into()),
            Err(open) => panic!("no step is open: {open:?}"),
        }
    }
}

struct BlockingRollV2;

#[horsies::workflow]
impl BlockingDurableFunction for BlockingRollV2 {
    const NAME: &'static str = "segment_roll_blocking";
    const VERSION: u16 = 2;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> BlockingDurableFunctionSpec<Self> {
        BlockingDurableFunctionSpec::new(Execution::Shared, horsies::RunDeadline::NoDeadline)
            .queue(Q)
            .retention(Retention::days(1))
    }

    fn run(_ctx: blocking::WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        Ok(format!("done:{input}"))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_async_durable_function_rolls_over_into_its_next_version_and_completes_there() {
    let database = ScratchDatabase::create("segment_async");
    let definitions = Definitions::new()
        .durable_function::<RollV1>()
        .durable_function::<RollV2>();
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions,
        TestSettings::new(database.url.clone()),
        async |runtime| {
            let app = runtime.app();
            let started = match app.start(RollV1::call("x".to_owned())).await {
                horsies::StartOutcome::Started(started) => started,
                other => panic!("start: {other:?}"),
            };
            runtime.run_until_idle(100).await.expect("the segments run");
            match app
                .wait(&started.run, Duration::from_secs(5))
                .await
                .expect("the run completes")
            {
                WaitAnswer::Completed(output) => assert_eq!(output, "done:x>v2"),
                WaitAnswer::StillOpen(open) => panic!("the run is still open: {open:?}"),
            }
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime runs");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blocking_durable_function_rolls_over_into_its_next_version_and_completes_there() {
    let database = ScratchDatabase::create("segment_blocking");
    let definitions = Definitions::new()
        .blocking_durable_function::<BlockingRollV1>()
        .blocking_durable_function::<BlockingRollV2>();
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions,
        TestSettings::new(database.url.clone()),
        async |runtime| {
            let app = runtime.app();
            let started = match app.start(BlockingRollV1::call("y".to_owned())).await {
                horsies::StartOutcome::Started(started) => started,
                other => panic!("start: {other:?}"),
            };
            runtime.run_until_idle(100).await.expect("the segments run");
            match app
                .wait(&started.run, Duration::from_secs(5))
                .await
                .expect("the run completes")
            {
                WaitAnswer::Completed(output) => assert_eq!(output, "done:y>v2"),
                WaitAnswer::StillOpen(open) => panic!("the run is still open: {open:?}"),
            }
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime runs");
}
