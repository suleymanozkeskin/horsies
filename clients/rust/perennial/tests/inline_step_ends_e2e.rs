//! End-to-end tests of the end of an inline step whose task body ends with a built-in code: the step has the code of
//! its body, as a step that runs the same task on the queue.
//!
//! Each test makes its own database on the server of `PERENNIAL_TEST_DATABASE_URL`
//! (`perennial_test_support::database::TestDatabase`, named with the prefix of `PERENNIAL_TEST_DATABASE_PREFIX`) and drops
//! it at the end.

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionSpec, Execution, NoError,
    PerennialError, Retry, RunDeadline, RunLimit, RunStop, SendOutcome, StartOutcome, StepError,
    Task, TaskSpec, TestRuntime, TestSettings, WaitAnswer, WhenFull, WorkflowContext,
    sets::{StepEndReason, TestRuntimeReason},
};
use perennial_test_support::database::TestDatabase;

const ONE_OPEN: RunLimit = RunLimit::new("inline_ends_one_open", 1, WhenFull::Refuse);

/// A task whose limit has one place.
struct Limited;

#[perennial::task]
impl Task for Limited {
    const NAME: &'static str = "inline_ends_limited";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .retry(Retry::none())
            .run_limit(ONE_OPEN)
    }
    async fn run(_attempt: Attempt, input: String) -> Result<String, AttemptStop<NoError>> {
        Ok(input)
    }
}

/// Sends [`Limited`] twice, and returns the refusal of the second send.
struct SendTwice;

#[perennial::task]
impl Task for SendTwice {
    const NAME: &'static str = "inline_ends_send_twice";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30)).retry(Retry::none())
    }
    async fn run(attempt: Attempt, input: String) -> Result<String, AttemptStop<NoError>> {
        for _ in 0..2 {
            match attempt.app().send(Limited::call(input.clone())).await {
                SendOutcome::Sent(_sent) => {}
                SendOutcome::NotSent(reason) => return Err(reason.into()),
                SendOutcome::MaybeSent(maybe) => panic!("no reply is lost here: {maybe:?}"),
            }
        }
        Ok("both sent".to_owned())
    }
}

/// The end of a step as one text.
fn described<T: std::fmt::Debug, E: PerennialError>(outcome: &Result<T, StepError<E>>) -> String {
    match outcome {
        Ok(output) => format!("completed {output:?}"),
        Err(StepError::Failed(error)) => error.code().to_owned(),
        Err(StepError::NotCompleted(not_completed)) => match &not_completed.reason {
            StepEndReason::BuiltInFailure(reason) => reason.code.text().to_owned(),
            StepEndReason::FailedOutcomeReturned(reason) => {
                format!(
                    "{}: {:?}",
                    perennial::Reason::code(reason).text(),
                    reason.cause
                )
            }
            StepEndReason::Cancelled(reason) => reason.code.text().to_owned(),
            StepEndReason::DeadlinePassed(reason) => reason.code.text().to_owned(),
        },
    }
}

/// Runs [`SendTwice`] as an inline step.
struct InlineFlow;

#[perennial::workflow]
impl DurableFunction for InlineFlow {
    const NAME: &'static str = "inline_ends_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }
    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        Ok(described(
            &ctx.run_inline_step(SendTwice::inline_call(input)).await,
        ))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_inline_step_whose_body_returns_a_failed_outcome_ends_with_that_code_and_its_cause() {
    let database = TestDatabase::create().await;
    let scope: Result<String, TestRuntimeReason> = TestRuntime::run(
        Definitions::new()
            .task::<Limited>()
            .task::<SendTwice>()
            .durable_function::<InlineFlow>(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let run = match runtime.app().start(InlineFlow::call("x".to_owned())).await {
                StartOutcome::Started(started) => started.run,
                other => panic!("the start commits: {other:?}"),
            };
            let _steps = runtime
                .run_until_idle(100)
                .await
                .expect("the engine is idle");
            match runtime.app().wait(&run, Duration::ZERO).await {
                Ok(WaitAnswer::Completed(end)) => Ok(end),
                other => panic!("the run completes: {other:?}"),
            }
        },
    )
    .await;
    let end = scope.expect("the test runtime opens and closes");
    assert!(
        end.starts_with("FAILED_OUTCOME_RETURNED: ") && end.contains("RunLimitFull"),
        "{end}"
    );
}
