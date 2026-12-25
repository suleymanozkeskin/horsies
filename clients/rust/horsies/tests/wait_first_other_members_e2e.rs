//! End-to-end tests of `wait_first_and_stop_others` on the test runtime, for the async and the blocking durable
//! function: the members that did not come first have ended when the wait answers, and `wait_first` lets them go on.
//!
//! Each test makes its own database (`horsies_test_support::database::TestDatabase`) and drops it at the end.

use std::time::Duration;

use horsies::{
    Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec, ChildAtParentEnd,
    ChildOutcome, Definitions, DurableFunction, DurableFunctionSpec, DurableRunRef, Execution,
    FirstOf1, FirstOf2, FirstOfList, NoError, Reason, RunStop, StepError, Task, TaskSpec,
    TestRuntime, TestRuntimeReason, TestSettings, WaitAnswer, WorkflowContext, blocking,
};
use horsies_test_support::database::TestDatabase;

const BOUND: Duration = Duration::from_secs(600);
const DAY: Duration = Duration::from_secs(86_400);

struct Quick;

#[horsies::task]
impl Task for Quick {
    const NAME: &'static str = "others_quick";
    type Input = u32;
    type Output = u32;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, input: u32) -> Result<u32, AttemptStop<NoError>> {
        Ok(input)
    }
}

struct Sleeper;

#[horsies::workflow]
impl DurableFunction for Sleeper {
    const NAME: &'static str = "others_sleeper";
    const VERSION: u16 = 1;
    type Input = u32;
    type Output = u32;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, 2 * DAY)
    }

    async fn run(ctx: WorkflowContext, input: u32) -> Result<u32, RunStop<NoError>> {
        ctx.sleep(DAY).await;
        Ok(input)
    }
}

type SleeperEnd = ChildOutcome<DurableRunRef<u32, u32, NoError>>;

/// How the sleeping child ended, or that it is open one second after the race.
fn child_word(after: FirstOf1<SleeperEnd>) -> String {
    match after {
        FirstOf1::First(Err(StepError::NotCompleted(end))) => end.reason.code().text().to_owned(),
        FirstOf1::First(_) => "another end".to_owned(),
        FirstOf1::TimeReached(_) => "open".to_owned(),
    }
}

/// The races of the async and the blocking body, by their input.
const STEP_AND_STOP: &str = "a step comes first, stop";
const TIME_AND_STOP: &str = "the time comes first, stop";
const LIST_AND_STOP: &str = "a list, the time comes first, stop";
const STEP_AND_LET_RUN: &str = "a step comes first, let run";

struct Race;

#[horsies::workflow]
impl DurableFunction for Race {
    const NAME: &'static str = "others_race";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, 2 * DAY)
    }

    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        let child = ctx
            .start_child(Sleeper::child_call(1), ChildAtParentEnd::Cancel)
            .await;
        let answer = match input.as_str() {
            STEP_AND_STOP => {
                let step = ctx.start_step(Quick::step_call(7)).await;
                let members = (child.clone(), step);
                match ctx.wait_first_and_stop_others(members, BOUND).await {
                    FirstOf2::First(_) => "child",
                    FirstOf2::Second(_) => "step",
                    FirstOf2::TimeReached(_) => "time",
                }
            }
            TIME_AND_STOP => {
                match ctx
                    .wait_first_and_stop_others((child.clone(),), BOUND)
                    .await
                {
                    FirstOf1::First(_) => "child",
                    FirstOf1::TimeReached(_) => "time",
                }
            }
            LIST_AND_STOP => {
                match ctx
                    .wait_first_list_and_stop_others(vec![child.clone()], BOUND)
                    .await
                {
                    FirstOfList::First { .. } => "child",
                    FirstOfList::TimeReached(_) => "time",
                }
            }
            _ => {
                let step = ctx.start_step(Quick::step_call(7)).await;
                match ctx.wait_first((child.clone(), step), BOUND).await {
                    FirstOf2::First(_) => "child",
                    FirstOf2::Second(_) => "step",
                    FirstOf2::TimeReached(_) => "time",
                }
            }
        };
        let after = ctx.wait_first((child,), Duration::from_secs(1)).await;
        Ok(format!("{answer}: {}", child_word(after)))
    }
}

struct BlockingRace;

#[horsies::workflow]
impl BlockingDurableFunction for BlockingRace {
    const NAME: &'static str = "others_race_blocking";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> BlockingDurableFunctionSpec<Self> {
        BlockingDurableFunctionSpec::new(Execution::Shared, 2 * DAY)
    }

    fn run(ctx: blocking::WorkflowContext, _input: String) -> Result<String, RunStop<NoError>> {
        let child = ctx.start_child(Sleeper::child_call(1), ChildAtParentEnd::Cancel);
        let step = ctx.start_step(Quick::step_call(7));
        let answer = match ctx.wait_first_and_stop_others((child.clone(), step), BOUND) {
            FirstOf2::First(_) => "child",
            FirstOf2::Second(_) => "step",
            FirstOf2::TimeReached(_) => "time",
        };
        let after = ctx.wait_first((child,), Duration::from_secs(1));
        Ok(format!("{answer}: {}", child_word(after)))
    }
}

/// Runs the race `input` to its end, past the time bound of its wait and the second after it.
async fn race_of(input: &str, blocking_body: bool) -> String {
    let database = TestDatabase::create().await;
    let definitions = Definitions::new()
        .task::<Quick>()
        .durable_function::<Sleeper>()
        .durable_function::<Race>()
        .blocking_durable_function::<BlockingRace>();
    let ended: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions,
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let app = runtime.app();
            let started = match blocking_body {
                false => app.start(Race::call(input.to_owned())).await,
                true => app.start(BlockingRace::call(input.to_owned())).await,
            };
            let run = match started {
                horsies::StartOutcome::Started(started) => started.run,
                other => panic!("start: {other:?}"),
            };
            runtime.run_until_idle(500).await.expect("the race runs");
            for _bound in 0..2 {
                let _now = runtime
                    .clock()
                    .advance(BOUND + Duration::from_secs(1))
                    .await
                    .expect("the clock moves");
                runtime.run_until_idle(500).await.expect("the race runs");
            }
            match app
                .wait(&run, Duration::from_secs(5))
                .await
                .expect("the run completes")
            {
                WaitAnswer::Completed(output) => Ok(output),
                WaitAnswer::StillOpen(open) => panic!("the run is still open: {open:?}"),
            }
        },
    )
    .await;
    ended.expect("the test runtime runs")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_child_that_did_not_come_first_has_ended_when_the_wait_answers() {
    let ended = race_of(STEP_AND_STOP, false).await;
    assert_eq!(ended, "step: CANCELLED_BY_PARENT");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_member_has_ended_when_the_time_came_first() {
    let ended = race_of(TIME_AND_STOP, false).await;
    assert_eq!(ended, "time: CANCELLED_BY_PARENT");
    let ended = race_of(LIST_AND_STOP, false).await;
    assert_eq!(ended, "time: CANCELLED_BY_PARENT");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blocking_body_stops_the_members_that_did_not_come_first() {
    let ended = race_of(STEP_AND_STOP, true).await;
    assert_eq!(ended, "step: CANCELLED_BY_PARENT");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plain_wait_lets_the_other_members_go_on() {
    let ended = race_of(STEP_AND_LET_RUN, false).await;
    assert_eq!(ended, "step: open");
}
