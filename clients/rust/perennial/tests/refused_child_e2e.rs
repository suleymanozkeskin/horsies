//! End-to-end PostgreSQL tests (`TestRuntime`) of a child run that its run limit refuses at the start: `run_child` and
//! `start_child` give the same end, and the run goes on.
//!
//! Each test makes its own database (`perennial_test_support::database::TestDatabase`) and drops it at the end.

use std::time::Duration;

use perennial::{
    ChildAtParentEnd, Definitions, DurableFunction, DurableFunctionSpec, Execution, NoError,
    RunDeadline, RunLimit, RunStop, StartOutcome, StepError, TestRuntime, TestSettings, WaitAnswer,
    WhenFull, WorkflowContext, sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;

const HOUR: Duration = Duration::from_secs(3_600);
const ONE_AT_ONCE: RunLimit = RunLimit::new("refused_child_limit", 1, WhenFull::Refuse);

/// Holds the only place of its limit for an hour.
struct Holder;

#[perennial::workflow]
impl DurableFunction for Holder {
    const NAME: &'static str = "refused_child_holder";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline).run_limit(ONE_AT_ONCE)
    }

    async fn run(ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        ctx.sleep(HOUR).await;
        Ok(input)
    }
}

/// The reason code of a child that did not complete.
fn text_of<N: perennial::Reason + std::fmt::Debug>(
    ended: Result<i64, StepError<NoError, N>>,
) -> String {
    match ended {
        Ok(value) => format!("completed {value}"),
        Err(StepError::NotCompleted(failure)) => {
            perennial::Reason::code(&failure.reason).text().to_owned()
        }
        Err(StepError::Failed(never)) => match never {},
    }
}

/// Runs and starts a child that the limit refuses, before and after a sleep, so a replay reads each recorded refusal.
struct Asks;

#[perennial::workflow]
impl DurableFunction for Asks {
    const NAME: &'static str = "refused_child_asks";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = Vec<String>;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .other_target(Holder::definition())
    }

    async fn run(ctx: WorkflowContext, input: i64) -> Result<Vec<String>, RunStop<NoError>> {
        let ran = text_of(ctx.run_child(Holder::child_call(input)).await);
        let pending = ctx
            .start_child(Holder::child_call(input), ChildAtParentEnd::Cancel)
            .await;
        let child = pending.run.id().to_string();
        ctx.sleep(Duration::from_secs(60)).await;
        let (started,) = ctx.wait_all((pending,)).await;
        let state = match ctx
            .state(&Holder::ref_of(child.parse().expect("a workflow run id")))
            .await
        {
            Ok(state) => format!("{}", state.state),
            Err(reason) => perennial::Reason::code(&reason).text().to_owned(),
        };
        Ok(vec![ran, text_of(started), state])
    }
}

fn started<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: StartOutcome<R, N, M>,
) -> R {
    match outcome {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start did not start: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_started_child_that_its_full_run_limit_refuses_gives_its_refusal_to_the_wait() {
    let database = TestDatabase::create().await;
    let answer: Result<Vec<String>, TestRuntimeReason> = TestRuntime::run(
        Definitions::new()
            .durable_function::<Holder>()
            .durable_function::<Asks>(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let _holder = started(runtime.app().start(Holder::call(1)).await);
            let _steps = runtime.run_until_idle(100).await.expect("idle");
            let run = started(runtime.app().start(Asks::call(2)).await);
            let _steps = runtime.run_until_idle(100).await.expect("idle");
            let _now = runtime
                .clock()
                .advance(Duration::from_secs(60))
                .await
                .expect("advance");
            let _steps = runtime.run_until_idle(100).await.expect("idle");
            match runtime.app().wait(&run, Duration::from_secs(1)).await {
                Ok(WaitAnswer::Completed(answers)) => Ok(answers),
                other => panic!(
                    "the run did not complete: {other:?}; {:?}",
                    runtime.app().state(&run).await.expect("a state").state
                ),
            }
        },
    )
    .await;
    assert_eq!(
        answer.expect("scope"),
        [
            "RUN_LIMIT_FULL",
            "RUN_LIMIT_FULL",
            "RUN_NOT_FOUND_MAY_STILL_COMMIT"
        ]
    );
}
