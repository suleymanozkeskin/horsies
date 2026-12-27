//! End-to-end tests of the option `unfinished` of `wait` and `wait_first!` on the test runtime, for the async and the blocking durable
//! function: the members that did not come first have ended when the wait answers, and `Unfinished::LetRun` lets them go on.
//!
//! Each test makes its own database (`perennial_test_support::database::TestDatabase`) and drops it at the end.

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec, BoundedWaitAnswer,
    ChildAtParentEnd, ChildOutcome, Definitions, DurableFunction, DurableFunctionSpec,
    DurableRunRef, Execution, FirstOfList, NoError, Reason, RunStop, StepError, Task, TaskSpec,
    TestRuntime, TestSettings, Unfinished, WaitAnswer, WorkflowContext, blocking,
    sets::TestRuntimeReason, wait_first,
};
use perennial_test_support::database::TestDatabase;

const BOUND: Duration = Duration::from_secs(600);
const DAY: Duration = Duration::from_secs(86_400);

struct Quick;

#[perennial::task]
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

#[perennial::workflow]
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
fn child_word(after: BoundedWaitAnswer<SleeperEnd>) -> String {
    match after {
        BoundedWaitAnswer::Member(Err(StepError::NotCompleted(end))) => {
            end.reason.code().text().to_owned()
        }
        BoundedWaitAnswer::Member(_) => "another end".to_owned(),
        BoundedWaitAnswer::TimeReached(_) => "open".to_owned(),
    }
}

/// The races of the async and the blocking body, by their input.
const STEP_AND_STOP: &str = "a step comes first, stop";
const TIME_AND_STOP: &str = "the time comes first, stop";
const LIST_AND_STOP: &str = "a list, the time comes first, stop";
const STEP_AND_LET_RUN: &str = "a step comes first, let run";

struct Race;

#[perennial::workflow]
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
                wait_first!(ctx, until = BOUND, unfinished = Unfinished::Stop, {
                    _child = child.clone() => "child",
                    _step = step => "step",
                    timeout => "time",
                })
            }
            TIME_AND_STOP => {
                match ctx
                    .unfinished(Unfinished::Stop)
                    .wait(child.clone(), BOUND)
                    .await
                {
                    BoundedWaitAnswer::Member(_) => "child",
                    BoundedWaitAnswer::TimeReached(_) => "time",
                }
            }
            LIST_AND_STOP => {
                match ctx
                    .unfinished(Unfinished::Stop)
                    .wait_first_list(vec![child.clone()], BOUND)
                    .await
                {
                    FirstOfList::First { .. } => "child",
                    FirstOfList::TimeReached(_) => "time",
                }
            }
            _ => {
                let step = ctx.start_step(Quick::step_call(7)).await;
                wait_first!(ctx, until = BOUND, {
                    _child = child.clone() => "child",
                    _step = step => "step",
                    timeout => "time",
                })
            }
        };
        let after = ctx.wait(child, Duration::from_secs(1)).await;
        Ok(format!("{answer}: {}", child_word(after)))
    }
}

struct BlockingRace;

#[perennial::workflow]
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
        let answer = blocking::wait_first!(ctx, until = BOUND, unfinished = Unfinished::Stop, {
            _child = child.clone() => "child",
            _step = step => "step",
            timeout => "time",
        });
        let after = ctx.wait(child, Duration::from_secs(1));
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
                perennial::StartOutcome::Started(started) => started.run,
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
