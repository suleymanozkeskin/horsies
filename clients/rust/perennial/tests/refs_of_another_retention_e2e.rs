//! End-to-end PostgreSQL tests (`TestRuntime`) of the calls of a durable function on a run whose retention is not the
//! retention of its definition: a run whose start or send named another retention, and a child run, which lives in the
//! retention class of its root.
//!
//! Each test makes its own database (`perennial_test_support::database::TestDatabase`) and drops it at the end.

use std::time::Duration;

use perennial::{
    AttemptStop, BoundedWaitAnswer, ChangeOf, ChildAtParentEnd, Definitions, DurableFunction,
    DurableFunctionSpec, Execution, NoError, Retention, RunDeadline, RunStop, Signal, StartOutcome,
    Task, TaskSpec, TestRuntime, TestSettings, Value, WaitAnswer, WorkflowContext,
    sets::{RecordedSignalReason, TestRuntimeReason},
};
use perennial_test_support::database::TestDatabase;

const DAY: Duration = Duration::from_secs(86_400);
const GO: Signal<String, String> = Signal::new("retention_go", 4);

struct Echo;

#[perennial::task]
impl Task for Echo {
    const NAME: &'static str = "retention_echo";
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30)).retention(Retention::days(7))
    }

    async fn run(_attempt: perennial::Attempt, input: i64) -> Result<i64, AttemptStop<NoError>> {
        Ok(input)
    }
}

/// A task whose definition names the other retention, so the database has that retention class for task runs.
struct EchoKept;

#[perennial::task]
impl Task for EchoKept {
    const NAME: &'static str = "retention_echo_kept";
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30)).retention(Retention::days(30))
    }

    async fn run(_attempt: perennial::Attempt, input: i64) -> Result<i64, AttemptStop<NoError>> {
        Ok(input)
    }
}

/// Waits for the signal, replies, and completes with the payload.
struct Target;

#[perennial::workflow]
impl DurableFunction for Target {
    const NAME: &'static str = "retention_target";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .retention(Retention::days(7))
            .signal(GO)
    }

    async fn run(ctx: WorkflowContext, _input: i64) -> Result<String, RunStop<NoError>> {
        match ctx.wait(GO.arrival(), DAY).await {
            BoundedWaitAnswer::Member(received) => {
                ctx.reply(&received, format!("ack {}", received.payload))
                    .await;
                Ok(received.payload)
            }
            BoundedWaitAnswer::TimeReached(_) => Ok("no signal".to_owned()),
        }
    }
}

/// Starts the target with another retention, then reads it, signals it and waits for its end.
struct StartsWithAnotherRetention;

#[perennial::workflow]
impl DurableFunction for StartsWithAnotherRetention {
    const NAME: &'static str = "retention_starts";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .retention(Retention::days(30))
            .other_target(Target::definition())
    }

    async fn run(ctx: WorkflowContext, input: i64) -> Result<String, RunStop<NoError>> {
        let run = ctx
            .start(Target::call(input).retention(Retention::days(30)))
            .await?
            .run;
        let state = match ctx.state(&run).await {
            Ok(_) => "state",
            Err(reason) => return Ok(format!("state: {reason:?}")),
        };
        let signaled = match ctx.signal(&run, GO.with("hello".to_owned())).await {
            Ok(_) => "signaled",
            Err(reason) => return Ok(format!("signal: {reason:?}")),
        };
        let ended = match ctx.wait(ChangeOf::end(&run), DAY).await {
            BoundedWaitAnswer::Member(Ok(_)) => "ended",
            other => return Ok(format!("end: {other:?}")),
        };
        Ok(format!("{state} {signaled} {ended}"))
    }
}

/// Sends the task with another retention, then reads it and waits for its end.
struct SendsWithAnotherRetention;

#[perennial::workflow]
impl DurableFunction for SendsWithAnotherRetention {
    const NAME: &'static str = "retention_sends";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .retention(Retention::days(30))
            .other_target(Echo::definition())
    }

    async fn run(ctx: WorkflowContext, input: i64) -> Result<String, RunStop<NoError>> {
        let run = ctx
            .send(Echo::call(input).retention(Retention::days(30)))
            .await?
            .run;
        let state = match ctx.state(&run).await {
            Ok(_) => "state",
            Err(reason) => return Ok(format!("state: {reason:?}")),
        };
        let ended = match ctx.wait(ChangeOf::end(&run), DAY).await {
            BoundedWaitAnswer::Member(Ok(_)) => "ended",
            other => return Ok(format!("end: {other:?}")),
        };
        Ok(format!("{state} {ended}"))
    }
}

/// Starts the target as a child, signals the child through its run ref and waits for the child.
struct ForwardsToItsChild;

#[perennial::workflow]
impl DurableFunction for ForwardsToItsChild {
    const NAME: &'static str = "retention_parent";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .retention(Retention::days(30))
    }

    async fn run(ctx: WorkflowContext, input: i64) -> Result<String, RunStop<NoError>> {
        let child = ctx
            .start_child(Target::child_call(input), ChildAtParentEnd::Cancel)
            .await;
        let signaled = match ctx
            .signal(&child.run, GO.with("to the child".to_owned()))
            .await
        {
            Ok(_) => "signaled",
            Err(reason) => return Ok(format!("signal: {reason:?}")),
        };
        let (ended,) = ctx.wait_all((child,)).await;
        match ended {
            Ok(value) => Ok(format!("{signaled} {value}")),
            Err(failure) => Ok(format!("child: {failure:?}")),
        }
    }
}

/// Reads the run that its input names through a ref of its definition.
struct ReadsById;

#[perennial::workflow]
impl DurableFunction for ReadsById {
    const NAME: &'static str = "retention_reads_by_id";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .retention(Retention::days(30))
            .other_target(Target::definition())
    }

    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        let run = Target::ref_of(input.parse().expect("a workflow run id"));
        match ctx.state(&run).await {
            Ok(_) => Ok("state".to_owned()),
            Err(reason) => Ok(format!("state: {reason:?}")),
        }
    }
}

/// A workflow that the definitions of this program do not list. The program knows only its name and its version.
struct Unlisted;

#[perennial::workflow]
impl DurableFunction for Unlisted {
    const NAME: &'static str = "retention_unlisted";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline).signal(GO)
    }

    async fn run(_ctx: WorkflowContext, _input: i64) -> Result<String, RunStop<NoError>> {
        Ok("never run".to_owned())
    }
}

/// Signals the run that its input names through a ref of the workflow that the definitions do not list.
struct SignalsUnlisted;

#[perennial::workflow]
impl DurableFunction for SignalsUnlisted {
    const NAME: &'static str = "retention_signals_unlisted";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }

    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        let run = Unlisted::ref_of(input.parse().expect("a workflow run id"));
        match ctx.signal(&run, GO.with("hello".to_owned())).await {
            Ok(_) => Ok("signaled".to_owned()),
            Err(RecordedSignalReason::RunOfAnotherDefinition(_)) => Ok("found".to_owned()),
            Err(reason) => Ok(format!("signal: {reason:?}")),
        }
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .task::<Echo>()
        .task::<EchoKept>()
        .durable_function::<Target>()
        .durable_function::<StartsWithAnotherRetention>()
        .durable_function::<SendsWithAnotherRetention>()
        .durable_function::<ForwardsToItsChild>()
        .durable_function::<ReadsById>()
        .durable_function::<SignalsUnlisted>()
}

fn started<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: StartOutcome<R, N, M>,
) -> R {
    match outcome {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start did not start: {other:?}"),
    }
}

/// Runs the due work, then gives the output of `run`.
async fn output_of<In: Value>(
    runtime: &TestRuntime,
    run: &perennial::DurableRunRef<In, String, NoError>,
) -> String {
    let _steps = runtime.run_until_idle(300).await.expect("idle");
    match runtime.app().wait(run, Duration::from_secs(1)).await {
        Ok(WaitAnswer::Completed(text)) => text,
        other => panic!(
            "the run did not complete: {other:?}; {:?}",
            runtime.app().state(run).await.expect("a state").state
        ),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_function_reads_signals_and_awaits_a_run_that_it_started_with_another_retention()
{
    let database = TestDatabase::create().await;
    let answer: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let run = started(
                runtime
                    .app()
                    .start(StartsWithAnotherRetention::call(1))
                    .await,
            );
            Ok(output_of(runtime, &run).await)
        },
    )
    .await;
    assert_eq!(answer.expect("scope"), "state signaled ended");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_function_reads_and_awaits_a_task_run_that_it_sent_with_another_retention() {
    let database = TestDatabase::create().await;
    let answer: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let run = started(
                runtime
                    .app()
                    .start(SendsWithAnotherRetention::call(1))
                    .await,
            );
            Ok(output_of(runtime, &run).await)
        },
    )
    .await;
    assert_eq!(answer.expect("scope"), "state ended");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signal_to_a_child_whose_definition_names_another_retention_than_its_parent_arrives() {
    let database = TestDatabase::create().await;
    let answer: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let run = started(runtime.app().start(ForwardsToItsChild::call(1)).await);
            Ok(output_of(runtime, &run).await)
        },
    )
    .await;
    assert_eq!(answer.expect("scope"), "signaled to the child");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_ref_of_the_definition_reads_a_run_that_a_caller_started_with_another_retention() {
    let database = TestDatabase::create().await;
    let answer: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let target = started(
                runtime
                    .app()
                    .start(Target::call(1).retention(Retention::days(30)))
                    .await,
            );
            let _steps = runtime.run_until_idle(100).await.expect("idle");
            let _client_reads = runtime
                .app()
                .state(&target)
                .await
                .expect("the client reads");
            let run = started(
                runtime
                    .app()
                    .start(ReadsById::call(target.id().to_string()))
                    .await,
            );
            Ok(output_of(runtime, &run).await)
        },
    )
    .await;
    assert_eq!(answer.expect("scope"), "state");
}

/// The program has no retention for a workflow that it does not list, so only the id of the run says where the run lives.
/// The core finds the run and compares the names: the ref names another workflow than the run has.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_ref_of_a_workflow_that_the_definitions_do_not_list_finds_its_run() {
    let database = TestDatabase::create().await;
    let answer: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let target = started(runtime.app().start(Target::call(1)).await);
            let _steps = runtime.run_until_idle(100).await.expect("idle");
            let run = started(
                runtime
                    .app()
                    .start(SignalsUnlisted::call(target.id().to_string()))
                    .await,
            );
            Ok(output_of(runtime, &run).await)
        },
    )
    .await;
    assert_eq!(answer.expect("scope"), "found");
}
