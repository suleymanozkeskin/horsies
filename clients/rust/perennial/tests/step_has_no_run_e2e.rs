//! End-to-end tests of the run of an ended step on the test runtime: a task step and a child step that their full run
//! limit refused have no run and read as `StepHasNoRun`.
//!
//! Each test makes its own database (`perennial_test_support::database::TestDatabase`) and drops it at the end.

use std::time::Duration;

use perennial::{
    AttemptStop, Definitions, DurableFunction, DurableFunctionSpec, Execution, NoError,
    PageRequest, Queue, Retention, RunLimit, RunStop, StepFacts, StepKind, StepRun, StepStateCode,
    Task, TaskSpec, TestRuntime, TestSettings, WaitAnswer, WhenFull, WorkflowContext,
    sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;

const Q: Queue = Queue::new("norun_q", 1);
const HELD_Q: Queue = Queue::new("norun_held_q", 1);
const CHILD_Q: Queue = Queue::new("norun_child_q", 1);
const TASK_LIMIT: RunLimit = RunLimit::new("norun_task_limit", 1, WhenFull::Refuse);
const CHILD_LIMIT: RunLimit = RunLimit::new("norun_child_limit", 1, WhenFull::Refuse);

struct Limited;

#[perennial::task]
impl Task for Limited {
    const NAME: &'static str = "norun_limited";
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(HELD_Q)
            .retention(Retention::days(1))
            .run_limit(TASK_LIMIT)
    }

    async fn run(_attempt: perennial::Attempt, input: i64) -> Result<i64, AttemptStop<NoError>> {
        Ok(input)
    }
}

struct TaskStepWorkflow;

#[perennial::workflow]
impl DurableFunction for TaskStepWorkflow {
    const NAME: &'static str = "norun_task_step";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, perennial::RunDeadline::NoDeadline)
            .queue(Q)
            .retention(Retention::days(1))
    }

    async fn run(ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        match ctx.run_step(Limited::step_call(input)).await {
            Ok(value) => Ok(value),
            Err(_refused) => Ok(-1),
        }
    }
}

struct LimitedChild;

#[perennial::workflow]
impl DurableFunction for LimitedChild {
    const NAME: &'static str = "norun_limited_child";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, perennial::RunDeadline::NoDeadline)
            .queue(CHILD_Q)
            .retention(Retention::days(1))
            .run_limit(CHILD_LIMIT)
    }

    async fn run(_ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        Ok(input)
    }
}

struct ChildStepWorkflow;

#[perennial::workflow]
impl DurableFunction for ChildStepWorkflow {
    const NAME: &'static str = "norun_child_step";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, perennial::RunDeadline::NoDeadline)
            .queue(Q)
            .retention(Retention::days(1))
    }

    async fn run(ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        match ctx.run_child(LimitedChild::child_call(input)).await {
            Ok(value) => Ok(value),
            Err(_refused) => Ok(-1),
        }
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .task::<Limited>()
        .durable_function::<TaskStepWorkflow>()
        .durable_function::<LimitedChild>()
        .durable_function::<ChildStepWorkflow>()
}

/// The command that was applied; any other outcome fails the test with its facts.
fn assert_applied<T: std::fmt::Debug>(outcome: perennial::CommandOutcome<T>) {
    match outcome {
        perennial::CommandOutcome::Applied { .. } => {}
        other => panic!("the command was not applied: {other:?}"),
    }
}

/// The one step of a workflow run, as the read gives it.
async fn only_step(
    app: &perennial::Client,
    run: &perennial::DurableRunRef<i64, i64, NoError>,
) -> StepFacts {
    let page = app
        .steps(run, PageRequest::first(10))
        .await
        .expect("the steps read");
    assert_eq!(page.items.len(), 1, "{:?}", page.items);
    page.items.into_iter().next().expect("one step")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_step_that_its_full_run_limit_refused_reads_as_ended_with_no_run() {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let app = runtime.app();
            // A run of the limit that stays open (its queue is paused) holds the only place.
            assert_applied(app.queues().pause("norun_held_q", "hold the place").await);
            let holder = app.send(Limited::call(0)).await;
            assert!(
                matches!(holder, perennial::SendOutcome::Sent(_)),
                "{holder:?}"
            );
            let started = match app.start(TaskStepWorkflow::call(7)).await {
                perennial::StartOutcome::Started(started) => started,
                other => panic!("start: {other:?}"),
            };
            runtime
                .run_until_idle(100)
                .await
                .expect("the workflow runs");
            match app
                .wait(&started.run, Duration::from_secs(5))
                .await
                .expect("the run completes")
            {
                WaitAnswer::Completed(output) => assert_eq!(output, -1, "the step was refused"),
                WaitAnswer::StillOpen(open) => panic!("the run is still open: {open:?}"),
            }
            let step = only_step(app, &started.run).await;
            assert_eq!(step.kind(), StepKind::Task);
            assert_eq!(step.state(), StepStateCode::Failed);
            match step {
                StepFacts::Ended(ended) => {
                    assert!(matches!(ended.run, StepRun::StepHasNoRun), "{ended:?}");
                }
                other => panic!("the step ended: {other:?}"),
            }
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime runs");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_step_that_its_full_run_limit_refused_reads_as_ended_with_no_run() {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let app = runtime.app();
            assert_applied(app.queues().pause("norun_child_q", "hold the place").await);
            let holder = app.start(LimitedChild::call(0)).await;
            assert!(
                matches!(holder, perennial::StartOutcome::Started(_)),
                "{holder:?}"
            );
            let started = match app.start(ChildStepWorkflow::call(7)).await {
                perennial::StartOutcome::Started(started) => started,
                other => panic!("start: {other:?}"),
            };
            runtime
                .run_until_idle(100)
                .await
                .expect("the workflow runs");
            match app
                .wait(&started.run, Duration::from_secs(5))
                .await
                .expect("the run completes")
            {
                WaitAnswer::Completed(output) => {
                    assert_eq!(output, -1, "the child step was refused");
                }
                WaitAnswer::StillOpen(open) => {
                    let state = app.state(&started.run).await;
                    panic!("the run is still open: {open:?} {state:?}")
                }
            }
            let step = only_step(app, &started.run).await;
            assert_eq!(step.kind(), StepKind::Child);
            assert_eq!(step.state(), StepStateCode::Failed);
            match step {
                StepFacts::Ended(ended) => {
                    assert!(matches!(ended.run, StepRun::StepHasNoRun), "{ended:?}");
                }
                other => panic!("the step ended: {other:?}"),
            }
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime runs");
}
