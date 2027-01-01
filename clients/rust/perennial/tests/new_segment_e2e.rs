//! End-to-end tests of `new_segment` on the test runtime, for the async and the blocking durable function: the
//! first segment rolls the run over into version 2 of the same workflow name, and the run completes there.
//!
//! Each test makes its own database (`perennial_test_support::database::TestDatabase`) and drops it at the end.

use std::time::Duration;

use perennial::{
    BlockingDurableFunction, BlockingDurableFunctionSpec, Definitions, DurableFunction,
    DurableFunctionSpec, Execution, NoError, Queue, Retention, RunStop, TestRuntime, TestSettings,
    WaitAnswer, WorkflowContext, blocking, sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;

const Q: Queue = Queue::new("segment_q", 1);

struct RollV1;

#[perennial::workflow]
impl DurableFunction for RollV1 {
    const NAME: &'static str = "segment_roll";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, perennial::RunDeadline::NoDeadline)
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

#[perennial::workflow]
impl DurableFunction for RollV2 {
    const NAME: &'static str = "segment_roll";
    const VERSION: u16 = 2;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, perennial::RunDeadline::NoDeadline)
            .queue(Q)
            .retention(Retention::days(1))
    }

    async fn run(_ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        Ok(format!("done:{input}"))
    }
}

/// Goes on with itself until its input is long enough.
struct RollSelf;

#[perennial::workflow]
impl DurableFunction for RollSelf {
    const NAME: &'static str = "segment_roll_self";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, perennial::RunDeadline::NoDeadline)
            .queue(Q)
            .retention(Retention::days(1))
    }

    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        if input.len() == 3 {
            return Ok(input);
        }
        match ctx.new_segment::<Self>(format!("{input}+")) {
            Ok(segment) => Err(segment.into()),
            Err(open) => panic!("no step is open: {open:?}"),
        }
    }
}

struct BlockingRollV1;

#[perennial::workflow]
impl BlockingDurableFunction for BlockingRollV1 {
    const NAME: &'static str = "segment_roll_blocking";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> BlockingDurableFunctionSpec<Self> {
        BlockingDurableFunctionSpec::new(Execution::Shared, perennial::RunDeadline::NoDeadline)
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

#[perennial::workflow]
impl BlockingDurableFunction for BlockingRollV2 {
    const NAME: &'static str = "segment_roll_blocking";
    const VERSION: u16 = 2;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> BlockingDurableFunctionSpec<Self> {
        BlockingDurableFunctionSpec::new(Execution::Shared, perennial::RunDeadline::NoDeadline)
            .queue(Q)
            .retention(Retention::days(1))
    }

    fn run(_ctx: blocking::WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        Ok(format!("done:{input}"))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_async_durable_function_rolls_over_into_its_next_version_and_completes_there() {
    let database = TestDatabase::create().await;
    let definitions = Definitions::new()
        .durable_function::<RollV1>()
        .durable_function::<RollV2>();
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions,
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let app = runtime.app();
            let started = match app.start(RollV1::call("x".to_owned())).await {
                perennial::StartOutcome::Started(started) => started,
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
async fn a_durable_function_goes_on_in_a_new_segment_of_self() {
    let database = TestDatabase::create().await;
    let definitions = Definitions::new().durable_function::<RollSelf>();
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions,
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let app = runtime.app();
            let started = match app.start(RollSelf::call("x".to_owned())).await {
                perennial::StartOutcome::Started(started) => started,
                other => panic!("start: {other:?}"),
            };
            runtime.run_until_idle(100).await.expect("the segments run");
            match app
                .wait(&started.run, Duration::from_secs(5))
                .await
                .expect("the run completes")
            {
                WaitAnswer::Completed(output) => assert_eq!(output, "x++"),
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
    let database = TestDatabase::create().await;
    let definitions = Definitions::new()
        .blocking_durable_function::<BlockingRollV1>()
        .blocking_durable_function::<BlockingRollV2>();
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions,
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let app = runtime.app();
            let started = match app.start(BlockingRollV1::call("y".to_owned())).await {
                perennial::StartOutcome::Started(started) => started,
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
