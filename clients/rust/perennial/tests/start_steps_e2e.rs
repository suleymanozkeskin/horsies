//! End-to-end PostgreSQL tests (`TestRuntime`) of `WorkflowContext::start_steps`: one call starts a queued step for each
//! of its calls, in their order. A call that is refused is a step that failed, and a list that the engine or the client
//! refuses starts no step.
//!
//! Each test makes its own database (`perennial_test_support::database::TestDatabase`) and drops it at the end.

use std::time::Duration;

use chrono::{TimeZone, Utc};
use perennial::{
    AttemptStop, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec, Execution,
    NoError, PerennialError, RunDeadline, RunStop, StartBy, StepCall, StepError, Task, TaskSpec,
    TestRuntime, TestSettings, Value, WorkflowContext, WorkflowRunState, sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;
use serde::{Deserialize, Serialize};

/// One call more than one call to the engine takes, so the client makes two.
const ABOVE_ONE_CALL: i64 = 1_001;

/// The error of an odd number.
#[derive(Debug, Clone, PartialEq, PerennialError, Serialize, Deserialize)]
enum NotEven {
    #[perennial(code = "START_STEPS_ODD")]
    Odd { number: i64 },
}

struct Halve;

#[perennial::task]
impl Task for Halve {
    const NAME: &'static str = "start_steps_halve";
    type Input = i64;
    type Output = i64;
    type Error = NotEven;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: perennial::Attempt, number: i64) -> Result<i64, AttemptStop<NotEven>> {
        match number % 2 {
            0 => Ok(number / 2),
            _ => Err(NotEven::Odd { number }.into()),
        }
    }
}

/// A task with the types of [`Halve`] and another name.
struct Third;

#[perennial::task]
impl Task for Third {
    const NAME: &'static str = "start_steps_third";
    type Input = i64;
    type Output = i64;
    type Error = NotEven;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: perennial::Attempt, number: i64) -> Result<i64, AttemptStop<NotEven>> {
        Ok(number / 3)
    }
}

fn text_of(outcome: Result<i64, StepError<NotEven>>) -> String {
    match outcome {
        Ok(half) => half.to_string(),
        Err(StepError::Failed(NotEven::Odd { number })) => format!("odd:{number}"),
        Err(StepError::NotCompleted(failure)) => {
            perennial::Reason::code(&failure.reason).text().to_owned()
        }
    }
}

/// Halves the numbers below its input; the last call has a deadline that passed long ago.
struct FanOut;

#[perennial::workflow]
impl DurableFunction for FanOut {
    const NAME: &'static str = "start_steps_fan_out";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = Vec<String>;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }

    async fn run(ctx: WorkflowContext, count: i64) -> Result<Vec<String>, RunStop<NoError>> {
        let long_ago = Utc
            .with_ymd_and_hms(2020, 1, 1, 0, 0, 0)
            .single()
            .expect("one time");
        let late = Halve::step_call(count).start_by(StartBy::FirstAttempt(long_ago));
        let pending = ctx
            .start_steps((0..count - 1).map(Halve::step_call).chain([late]).collect())
            .await;
        let outcomes = ctx.wait_all_list(pending).await;
        Ok(outcomes.into_iter().map(text_of).collect())
    }
}

/// Starts as many steps as its input says, and ends with the count of their `Pending`.
struct StartAndCount;

#[perennial::workflow]
impl DurableFunction for StartAndCount {
    const NAME: &'static str = "start_steps_count";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = usize;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .max_steps_per_segment(2_000)
    }

    async fn run(ctx: WorkflowContext, count: i64) -> Result<usize, RunStop<NoError>> {
        Ok(ctx
            .start_steps((0..count).map(Halve::step_call).collect())
            .await
            .len())
    }
}

/// Gives calls of two tasks to one list.
struct MixesTwoTasks;

#[perennial::workflow]
impl DurableFunction for MixesTwoTasks {
    const NAME: &'static str = "start_steps_mixed";
    const VERSION: u16 = 1;
    type Input = ();
    type Output = usize;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }

    async fn run(ctx: WorkflowContext, _input: ()) -> Result<usize, RunStop<NoError>> {
        let calls: Vec<StepCall<i64, i64, NotEven>> =
            vec![Halve::step_call(2), Third::step_call(3)];
        Ok(ctx.start_steps(calls).await.len())
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .task::<Halve>()
        .task::<Third>()
        .durable_function::<FanOut>()
        .durable_function::<StartAndCount>()
        .durable_function::<MixesTwoTasks>()
}

/// Runs `call` to its end, and gives its output as text, or the detail of its quarantine.
async fn end_of<In: Value, T: Value + std::fmt::Debug>(
    call: DurableFunctionCall<In, T, NoError>,
) -> String {
    let database = TestDatabase::create().await;
    let end: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let run = match runtime.app().start(call).await {
                perennial::StartOutcome::Started(started) => started.run,
                other => panic!("the start did not start: {other:?}"),
            };
            let _steps = runtime.run_until_idle(5_000).await.expect("idle");
            Ok(
                match runtime.app().state(&run).await.expect("a state").state {
                    WorkflowRunState::Quarantined(quarantined) => quarantined.quarantine.detail,
                    _ => format!(
                        "{:?}",
                        runtime.app().wait(&run, Duration::from_secs(5)).await
                    ),
                },
            )
        },
    )
    .await;
    end.expect("the scope of the runtime")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_answers_stand_in_the_order_of_the_calls_and_a_refused_call_stops_no_other() {
    let end = end_of(FanOut::call(6)).await;
    let expected = r#"["0", "odd:1", "1", "odd:3", "2", "DEADLINE_PASSED_BEFORE_ATTEMPT"]"#;
    assert!(end.contains(expected), "{end}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_above_the_items_of_one_call_starts_each_step() {
    let end = end_of(StartAndCount::call(ABOVE_ONE_CALL)).await;
    assert!(
        end.contains(&format!("Completed({ABOVE_ONE_CALL})")),
        "{end}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_empty_list_is_an_invalid_call() {
    let end = end_of(StartAndCount::call(0)).await;
    assert!(
        end.contains("start_steps takes 1..=10000 items, got 0"),
        "{end}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_with_calls_of_two_tasks_is_a_defect_that_names_the_call() {
    let end = end_of(MixesTwoTasks::call(())).await;
    assert!(
        end.contains("call 1 is of the task start_steps_third")
            && end.contains("the first one is of start_steps_halve"),
        "{end}"
    );
}
