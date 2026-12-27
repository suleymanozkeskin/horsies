//! End-to-end PostgreSQL tests (`TestRuntime`) of a durable function that waits for the end of another run
//! (`ChangeOf::end`) or runs it as a child (`run_child`): the body reads the end that `Client::wait` reads, for each
//! way that a run can fail.
//!
//! Each test makes its own database (`perennial_test_support::database::TestDatabase`) and drops it at the end.

use std::time::Duration;

use perennial::{
    AllOf, AttemptStop, BoundedWaitAnswer, ChangeOf, Definitions, DurableFunction,
    DurableFunctionSpec, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, NoError,
    PerennialError, RunDeadline, RunEndAnswer, RunRef, RunStop, RunningSteps, StartOutcome,
    StepError, Task, TaskSpec, TestRuntime, TestSettings, WaitAnswer, WaitError, WorkflowContext,
    sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;
use serde::{Deserialize, Serialize};

const DAY: Duration = Duration::from_secs(86_400);

#[derive(Debug, Clone, PartialEq, PerennialError, Serialize, Deserialize)]
enum Declined {
    #[perennial(code = "CARD_DECLINED")]
    CardDeclined { reason: String, cents: i64 },
}

fn declined() -> Declined {
    Declined::CardDeclined {
        reason: "no funds".to_owned(),
        cents: 1_250,
    }
}

/// How a run of the test ends.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
enum Ending {
    Completes,
    DeclaresAnError,
    Panics,
    ReturnsAFailedCall,
    Sleeps,
}

struct Charge;

#[perennial::task]
impl Task for Charge {
    const NAME: &'static str = "watched_charge";
    type Input = Ending;
    type Output = i64;
    type Error = Declined;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(attempt: perennial::Attempt, input: Ending) -> Result<i64, AttemptStop<Declined>> {
        match input {
            Ending::Completes | Ending::Sleeps => Ok(7),
            Ending::DeclaresAnError => Err(declined().into()),
            Ending::Panics => panic!("the card reader broke"),
            Ending::ReturnsAFailedCall => {
                let own = Charge::ref_of(attempt.run_id().clone());
                match attempt
                    .app()
                    .cancel(&own, perennial::CancelScope::StopIfRunning, "own run")
                    .await
                {
                    perennial::CommandOutcome::NotApplied(reason) => Err(reason.into()),
                    other => panic!("a run cannot cancel itself: {other:?}"),
                }
            }
        }
    }
}

struct Settle;

#[perennial::workflow]
impl DurableFunction for Settle {
    const NAME: &'static str = "watched_settle";
    const VERSION: u16 = 1;
    type Input = Ending;
    type Output = i64;
    type Error = Declined;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }

    async fn run(ctx: WorkflowContext, input: Ending) -> Result<i64, RunStop<Declined>> {
        match input {
            Ending::Completes | Ending::Panics => Ok(7),
            Ending::DeclaresAnError => Err(declined().into()),
            Ending::ReturnsAFailedCall => {
                match ctx.run_step(Charge::step_call(Ending::Panics)).await {
                    Err(StepError::NotCompleted(failure)) => Err(failure.into()),
                    other => panic!("the step panics: {other:?}"),
                }
            }
            Ending::Sleeps => {
                ctx.sleep(DAY).await;
                Ok(7)
            }
        }
    }
}

/// A graph whose end join does not hold when its first node fails.
struct Checkout;

#[perennial::workflow]
impl Graph for Checkout {
    const NAME: &'static str = "watched_checkout";
    const VERSION: u16 = 1;
    type Input = Ending;
    type Output = i64;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            RunDeadline::NoDeadline,
            Ending::Completes,
        )
    }

    fn build(g: &mut GraphBuilder, input: Ending) -> GraphEnd<i64> {
        let first = g.task("first", Charge::node_call(input));
        let second = g.task("second", Charge::node_call(Ending::Completes));
        g.end(&second, AllOf::new().completed(&first).completed(&second))
    }
}

/// The run that a watcher watches.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
enum Watched {
    Task(String),
    Durable(String),
    Graph(String),
}

/// The text of an end: the stored form of a failure (its code, its data, its message and its time), or the value.
fn text_of_end<R: RunRef>(end: Result<R::Output, StepError<R::Error, R::EndReason>>) -> String
where
    R::Output: std::fmt::Debug,
    StepError<R::Error, R::EndReason>: Serialize,
{
    match end {
        Ok(value) => format!("completed {value:?}"),
        Err(failure) => serde_json::to_string(&failure).expect("a step error writes"),
    }
}

fn text_of_answer<R: RunRef, N: std::fmt::Debug>(
    answer: BoundedWaitAnswer<Result<RunEndAnswer<R>, N>>,
) -> String
where
    R::Output: std::fmt::Debug,
    StepError<R::Error, R::EndReason>: Serialize,
{
    match answer {
        BoundedWaitAnswer::Member(Ok(RunEndAnswer::Ended(end))) => text_of_end::<R>(end),
        BoundedWaitAnswer::Member(Ok(RunEndAnswer::RunEndedValueTooLarge(too_large))) => {
            format!("{too_large:?}")
        }
        BoundedWaitAnswer::Member(Err(reason)) => format!("not read: {reason:?}"),
        BoundedWaitAnswer::TimeReached(reached) => format!("{reached:?}"),
    }
}

/// Waits for the end of the run that its input names. Its output is the text of the end.
struct Watcher;

#[perennial::workflow]
impl DurableFunction for Watcher {
    const NAME: &'static str = "watched_watcher";
    const VERSION: u16 = 1;
    type Input = Watched;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .other_target(Charge::definition())
            .other_target(Settle::definition())
            .other_target(Checkout::definition())
    }

    async fn run(ctx: WorkflowContext, input: Watched) -> Result<String, RunStop<NoError>> {
        Ok(match input {
            Watched::Task(id) => {
                let run = Charge::ref_of(id.parse().expect("a task run id"));
                text_of_answer(ctx.wait(ChangeOf::end(&run), DAY).await)
            }
            Watched::Durable(id) => {
                let run = Settle::ref_of(id.parse().expect("a workflow run id"));
                text_of_answer(ctx.wait(ChangeOf::end(&run), DAY).await)
            }
            Watched::Graph(id) => {
                let run = Checkout::ref_of(id.parse().expect("a workflow run id"));
                text_of_answer(ctx.wait(ChangeOf::end(&run), DAY).await)
            }
        })
    }
}

/// Runs a child of the kind that its input names. Its output is the text of the end of the child.
struct Parent;

#[perennial::workflow]
impl DurableFunction for Parent {
    const NAME: &'static str = "watched_parent";
    const VERSION: u16 = 1;
    type Input = Ending;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }

    async fn run(ctx: WorkflowContext, input: Ending) -> Result<String, RunStop<NoError>> {
        let settled = match ctx.run_child(Settle::child_call(input)).await {
            Ok(value) => format!("completed {value}"),
            Err(failure) => serde_json::to_string(&failure).expect("a step error writes"),
        };
        let checked_out = match ctx.run_child(Checkout::child_call(input)).await {
            Ok(value) => format!("completed {value}"),
            Err(failure) => serde_json::to_string(&failure).expect("a step error writes"),
        };
        Ok(format!("{settled}\n{checked_out}"))
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .task::<Charge>()
        .durable_function::<Settle>()
        .graph::<Checkout>()
        .durable_function::<Watcher>()
        .durable_function::<Parent>()
}

fn started<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: StartOutcome<R, N, M>,
) -> R {
    match outcome {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start did not start: {other:?}"),
    }
}

async fn idle(runtime: &TestRuntime) {
    let _steps = runtime.run_until_idle(500).await.expect("idle");
}

/// The end of `run` as `Client::wait` reads it.
async fn waited<R: RunRef>(runtime: &TestRuntime, run: &R) -> String
where
    R::Output: std::fmt::Debug,
    R::Error: std::fmt::Debug,
    R::EndReason: std::fmt::Debug,
    R::StateCode: std::fmt::Debug,
    StepError<R::Error, R::EndReason>: Serialize,
{
    match runtime.app().wait(run, Duration::from_secs(5)).await {
        Ok(WaitAnswer::Completed(value)) => text_of_end::<R>(Ok(value)),
        Err(WaitError::Failed(error)) => text_of_end::<R>(Err(StepError::Failed(error))),
        Err(WaitError::NotCompleted(failure)) => {
            text_of_end::<R>(Err(StepError::NotCompleted(failure)))
        }
        other => panic!("the run has no end: {other:?}"),
    }
}

/// The end of `watched` as a durable function reads it.
async fn watched_text(runtime: &TestRuntime, watched: Watched) -> String {
    let watcher = started(runtime.app().start(Watcher::call(watched)).await);
    idle(runtime).await;
    let state = runtime.app().state(&watcher).await.expect("a state");
    match runtime.app().wait(&watcher, Duration::from_secs(1)).await {
        Ok(WaitAnswer::Completed(text)) => text,
        other => panic!(
            "the watcher did not complete: {other:?}; state: {:?}",
            state.state
        ),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wait_on_the_end_of_a_task_run_gives_each_failure_that_the_client_reads() {
    let database = TestDatabase::create().await;
    let answer: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            for ending in [
                Ending::Completes,
                Ending::DeclaresAnError,
                Ending::Panics,
                Ending::ReturnsAFailedCall,
            ] {
                let sent = match runtime.app().send(Charge::call(ending)).await {
                    perennial::SendOutcome::Sent(sent) => sent.run,
                    other => panic!("send: {other:?}"),
                };
                idle(runtime).await;
                let expected = waited(runtime, &sent).await;
                let found = watched_text(runtime, Watched::Task(sent.id().to_string())).await;
                assert_eq!(found, expected, "{ending:?}");
            }
            Ok(())
        },
    )
    .await;
    answer.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wait_on_the_end_of_a_durable_run_gives_each_failure_that_the_client_reads() {
    let database = TestDatabase::create().await;
    let answer: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            for ending in [
                Ending::Completes,
                Ending::DeclaresAnError,
                Ending::ReturnsAFailedCall,
                Ending::Sleeps,
            ] {
                let run = started(runtime.app().start(Settle::call(ending)).await);
                idle(runtime).await;
                if ending == Ending::Sleeps {
                    let failed = runtime
                        .app()
                        .fail(&run, RunningSteps::StopRunningSteps, "the operator ends it")
                        .await;
                    assert!(
                        matches!(failed, perennial::CommandOutcome::Applied { .. }),
                        "{failed:?}"
                    );
                    idle(runtime).await;
                }
                let expected = waited(runtime, &run).await;
                let found = watched_text(runtime, Watched::Durable(run.id().to_string())).await;
                assert_eq!(found, expected, "{ending:?}");
            }
            Ok(())
        },
    )
    .await;
    answer.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wait_on_the_end_of_a_graph_run_gives_the_nodes_of_an_end_join_that_did_not_hold() {
    let database = TestDatabase::create().await;
    let answer: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            for ending in [Ending::Completes, Ending::DeclaresAnError] {
                let run = started(runtime.app().start(Checkout::call(ending)).await);
                idle(runtime).await;
                let expected = waited(runtime, &run).await;
                let found = watched_text(runtime, Watched::Graph(run.id().to_string())).await;
                assert_eq!(found, expected, "{ending:?}");
            }
            Ok(())
        },
    )
    .await;
    answer.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_run_gives_its_parent_each_failure_that_the_client_reads() {
    let database = TestDatabase::create().await;
    let answer: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            for ending in [
                Ending::Completes,
                Ending::DeclaresAnError,
                Ending::ReturnsAFailedCall,
            ] {
                let run = started(runtime.app().start(Parent::call(ending)).await);
                idle(runtime).await;
                let text = match runtime.app().wait(&run, Duration::from_secs(1)).await {
                    Ok(WaitAnswer::Completed(text)) => text,
                    other => panic!(
                        "{ending:?}: the parent did not complete: {other:?}; {:?}",
                        runtime.app().state(&run).await.expect("a state").state
                    ),
                };
                let lines: Vec<&str> = text.lines().collect();
                match ending {
                    Ending::Completes => assert_eq!(lines, ["completed 7", "completed 7"]),
                    Ending::DeclaresAnError => {
                        assert!(lines[0].contains("CARD_DECLINED"), "{text}");
                        assert!(lines[0].contains("1250"), "{text}");
                        assert!(lines[1].contains("END_JOIN_NOT_MET"), "{text}");
                        assert!(lines[1].contains("\"first\""), "{text}");
                    }
                    Ending::ReturnsAFailedCall => {
                        assert!(lines[0].contains("FAILED_OUTCOME_RETURNED"), "{text}");
                        assert!(lines[0].contains("UNHANDLED_EXCEPTION"), "{text}");
                        assert!(lines[1].contains("END_JOIN_NOT_MET"), "{text}");
                    }
                    Ending::Panics | Ending::Sleeps => unreachable!("not in the list"),
                }
            }
            Ok(())
        },
    )
    .await;
    answer.expect("scope");
}
