//! End-to-end PostgreSQL tests (`TestRuntime`) of an input over the stored value limit: it is an answer of the call that
//! gives it, and the run goes on. A step and a child end with `STEP_INPUT_REFUSED`, and `new_segment` answers
//! `VALUE_TOO_LARGE`.
//!
//! Each test makes its own database (`perennial_test_support::database::TestDatabase`) and drops it at the end.

use std::time::Duration;

use perennial::{
    AttemptStop, ChildAtParentEnd, Cluster, Definitions, DurableFunction, DurableFunctionSpec,
    Execution, NoError, RunDeadline, RunStop, StartOutcome, StepError, StoredValueLimit, Task,
    TaskSpec, TestRuntime, TestSettings, WaitAnswer, WorkflowContext, sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;

const LIMIT_BYTES: u64 = 65_536;
const PAUSE: Duration = Duration::from_secs(60);

fn large_text() -> String {
    "x".repeat(70_000)
}

struct TakesText;

#[perennial::task]
impl Task for TakesText {
    const NAME: &'static str = "input_refused_task";
    type Input = String;
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(
        _attempt: perennial::Attempt,
        _input: String,
    ) -> Result<i64, AttemptStop<NoError>> {
        Ok(0)
    }
}

struct ChildTakesText;

#[perennial::workflow]
impl DurableFunction for ChildTakesText {
    const NAME: &'static str = "input_refused_child";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }

    async fn run(_ctx: WorkflowContext, _input: String) -> Result<i64, RunStop<NoError>> {
        Ok(0)
    }
}

/// The reason code of a step or a child that did not complete.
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

/// Gives a text over the limit to a step and to a child in both forms. The sleep makes a second wake-up, which replays
/// each refusal.
struct GivesLargeInputs;

#[perennial::workflow]
impl DurableFunction for GivesLargeInputs {
    const NAME: &'static str = "input_refused_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = Vec<String>;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .other_target(TakesText::definition())
            .other_target(ChildTakesText::definition())
    }

    async fn run(ctx: WorkflowContext, _input: String) -> Result<Vec<String>, RunStop<NoError>> {
        let step = text_of(ctx.run_step(TakesText::step_call(large_text())).await);
        let child = text_of(
            ctx.run_child(ChildTakesText::child_call(large_text()))
                .await,
        );
        let pending = ctx
            .start_child(
                ChildTakesText::child_call(large_text()),
                ChildAtParentEnd::Cancel,
            )
            .await;
        ctx.sleep(PAUSE).await;
        let (started,) = ctx.wait_all((pending,)).await;
        Ok(vec![step, child, text_of(started)])
    }
}

struct RollsWithALargeInput;

#[perennial::workflow]
impl DurableFunction for RollsWithALargeInput {
    const NAME: &'static str = "input_refused_segment";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = Vec<String>;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }

    async fn run(ctx: WorkflowContext, _input: String) -> Result<Vec<String>, RunStop<NoError>> {
        match ctx.new_segment::<RollsWithALargeInput>(large_text()) {
            Ok(segment) => Err(segment.into()),
            Err(refused) => Ok(vec![perennial::Reason::code(&refused).text().to_owned()]),
        }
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

/// Runs `call` past its sleep and gives its output.
macro_rules! output_of {
    ($call:expr) => {{
        let database = TestDatabase::create().await;
        let answer: Result<Vec<String>, TestRuntimeReason> = TestRuntime::run(
            Definitions::new()
                .task::<TakesText>()
                .durable_function::<ChildTakesText>()
                .durable_function::<GivesLargeInputs>()
                .durable_function::<RollsWithALargeInput>()
                .cluster(
                    Cluster::new().stored_value_limit(StoredValueLimit::AtMostBytes(LIMIT_BYTES)),
                ),
            TestSettings::new(database.url().to_owned()),
            async |runtime| {
                let run = started(runtime.app().start($call).await);
                let _steps = runtime.run_until_idle(100).await.expect("idle");
                let _now = runtime.clock().advance(PAUSE).await.expect("advance");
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
        answer.expect("scope")
    }};
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_step_and_a_child_with_an_input_over_the_limit_end_with_the_refusal() {
    assert_eq!(
        output_of!(GivesLargeInputs::call(String::new())),
        ["STEP_INPUT_REFUSED"; 3]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_segment_with_an_input_over_the_limit_answers_the_call() {
    assert_eq!(
        output_of!(RollsWithALargeInput::call(String::new())),
        ["VALUE_TOO_LARGE"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_largest_storable_value_takes_an_input_above_the_default_limit() {
    let above_the_default_limit = "x".repeat(9 * 1024 * 1024);
    let database = TestDatabase::create().await;
    let answer: Result<i64, TestRuntimeReason> = TestRuntime::run(
        Definitions::new()
            .durable_function::<ChildTakesText>()
            .cluster(Cluster::new().stored_value_limit(StoredValueLimit::LargestStorable)),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let call = ChildTakesText::call(above_the_default_limit);
            let run = started(runtime.app().start(call).await);
            let _steps = runtime.run_until_idle(100).await.expect("idle");
            match runtime.app().wait(&run, Duration::from_secs(1)).await {
                Ok(WaitAnswer::Completed(answer)) => Ok(answer),
                other => panic!("the run did not complete: {other:?}"),
            }
        },
    )
    .await;
    assert_eq!(answer.expect("scope"), 0);
}
