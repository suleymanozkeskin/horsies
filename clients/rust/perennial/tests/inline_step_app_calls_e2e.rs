//! End-to-end test of the calls that the body of an inline step makes on its app (`attempt.app()`), in a
//! `TestRuntime`: it sends a task and reads the state of the new run.
//!
//! The test makes its own database on the server of `PERENNIAL_TEST_DATABASE_URL`
//! (`perennial_test_support::database::TestDatabase`, named with the prefix of `PERENNIAL_TEST_DATABASE_PREFIX`) and drops
//! it at the end.

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionSpec, Execution, NoError,
    Origin, Retry, RunDeadline, RunId, RunStop, SendOutcome, StartOutcome, Task, TaskRunId,
    TaskSpec, TestRuntime, TestSettings, WaitAnswer, WorkflowContext, sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;
use serde::{Deserialize, Serialize};

/// The task that the step sends: it gives its input back.
struct Echo;

#[perennial::task]
impl Task for Echo {
    const NAME: &'static str = "inline_app_echo";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30)).retry(Retry::none())
    }
    async fn run(_attempt: Attempt, input: String) -> Result<String, AttemptStop<NoError>> {
        Ok(input)
    }
}

/// What the body of the step saw of the run that it sent.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct SentByStep {
    run: TaskRunId,
    /// The state of the run, as its text.
    state: String,
    /// Whether the origin of the run is the task run of the step.
    origin_is_the_step: bool,
}

/// Sends [`Echo`] and reads the state of the new run.
struct SendAndRead;

#[perennial::task]
impl Task for SendAndRead {
    const NAME: &'static str = "inline_app_send_and_read";
    type Input = String;
    type Output = SentByStep;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30)).retry(Retry::none())
    }
    async fn run(attempt: Attempt, input: String) -> Result<SentByStep, AttemptStop<NoError>> {
        let app = attempt.app();
        let sent = match app.send(Echo::call(input)).await {
            SendOutcome::Sent(sent) => sent.run,
            other => panic!("the send of the step commits: {other:?}"),
        };
        let state = app
            .state(&sent)
            .await
            .expect("the state read of the step is answered");
        let step = Origin::SentByRun {
            run_id: RunId::Task(attempt.run_id().clone()),
            step: None,
        };
        Ok(SentByStep {
            run: sent.id().clone(),
            state: state.state.to_string(),
            origin_is_the_step: state.origin == step,
        })
    }
}

/// Runs [`SendAndRead`] as an inline step, and gives what its body saw.
struct InlineFlow;

#[perennial::workflow]
impl DurableFunction for InlineFlow {
    const NAME: &'static str = "inline_app_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = SentByStep;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }
    async fn run(ctx: WorkflowContext, input: String) -> Result<SentByStep, RunStop<NoError>> {
        Ok(ctx.run_inline_step(SendAndRead::inline_call(input)).await?)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_body_of_an_inline_step_sends_a_task_and_reads_its_state() {
    let database = TestDatabase::create().await;
    let scope: Result<(SentByStep, String), TestRuntimeReason> = TestRuntime::run(
        Definitions::new()
            .task::<Echo>()
            .task::<SendAndRead>()
            .durable_function::<InlineFlow>(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let app = runtime.app();
            let run = match app.start(InlineFlow::call("x".to_owned())).await {
                StartOutcome::Started(started) => started.run,
                other => panic!("the start commits: {other:?}"),
            };
            let _steps = runtime
                .run_until_idle(100)
                .await
                .expect("the engine is idle");
            let sent = match app.wait(&run, Duration::ZERO).await {
                Ok(WaitAnswer::Completed(sent)) => sent,
                other => panic!("the durable function completes: {other:?}"),
            };
            let echo = Echo::ref_of(sent.run.clone());
            let echoed = match app.wait(&echo, Duration::ZERO).await {
                Ok(WaitAnswer::Completed(echoed)) => echoed,
                other => panic!("the run that the step sent completes: {other:?}"),
            };
            Ok((sent, echoed))
        },
    )
    .await;
    let (sent, echoed) = scope.expect("the test runtime opens and closes");
    assert!(sent.state.starts_with("OPEN"), "{sent:?}");
    assert!(sent.origin_is_the_step, "{sent:?}");
    assert_eq!(echoed, "x");
}
