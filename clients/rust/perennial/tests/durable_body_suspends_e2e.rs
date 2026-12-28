//! End-to-end PostgreSQL tests (`TestRuntime`) of the end of a wake-up whose body is an `async fn`: a context call
//! that has to wait suspends the run, whatever the body does with the future of the call.
//!
//! Each test makes its own database (`perennial_test_support::database::TestDatabase`) and drops it at the end.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;
use std::time::Duration;

use perennial::{
    AttemptStop, Definitions, DurableFunction, DurableFunctionSpec, Execution, NoError,
    RunDeadline, RunStop, StartOutcome, Task, TaskSpec, TestRuntime, TestSettings, WaitAnswer,
    WorkflowContext, sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;

const HOUR: Duration = Duration::from_secs(3_600);

/// The bound of one pass of the engine in these tests: a pass that hangs fails the test and does not block it.
const PASS_BOUND: Duration = Duration::from_secs(20);

struct Echo;

#[perennial::task]
impl Task for Echo {
    const NAME: &'static str = "suspends_echo";
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: perennial::Attempt, input: i64) -> Result<i64, AttemptStop<NoError>> {
        Ok(input)
    }
}

/// The tasks that the bodies of `CallsInAnotherTask` started and that have not ended.
static OPEN_TASKS: AtomicUsize = AtomicUsize::new(0);

/// Counts its task in [`OPEN_TASKS`] until the task ends.
struct OpenTask;

impl OpenTask {
    fn begin() -> OpenTask {
        let _before = OPEN_TASKS.fetch_add(1, Ordering::SeqCst);
        OpenTask
    }
}

impl Drop for OpenTask {
    fn drop(&mut self) {
        let _before = OPEN_TASKS.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Runs the sleep of the run in another task and waits for that task.
async fn sleep_in_another_task(ctx: Arc<WorkflowContext>) {
    let task = OpenTask::begin();
    let sleeping = tokio::task::spawn(async move {
        let _open = task;
        ctx.sleep(HOUR).await;
    });
    sleeping.await.expect("the task ends");
}

/// Runs a step in another task and waits for that task.
async fn step_in_another_task(ctx: Arc<WorkflowContext>, input: i64) -> i64 {
    let task = OpenTask::begin();
    let running = tokio::task::spawn(async move {
        let _open = task;
        ctx.run_step(Echo::step_call(input)).await
    });
    running
        .await
        .expect("the task ends")
        .expect("the step completes")
}

/// Sleeps in another task, then runs a step in another task.
struct CallsInAnotherTask;

#[perennial::workflow]
impl DurableFunction for CallsInAnotherTask {
    const NAME: &'static str = "suspends_calls_in_another_task";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .other_target(Echo::definition())
    }

    async fn run(ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        let ctx = Arc::new(ctx);
        sleep_in_another_task(Arc::clone(&ctx)).await;
        Ok(step_in_another_task(ctx, input).await)
    }
}

/// Polls `call` once, then drops it: the call runs on with no one that waits for its answer.
async fn begin_and_drop(call: impl Future<Output = ()>) {
    let mut call = Box::pin(call);
    std::future::poll_fn(|context| {
        let first = call.as_mut().poll(context);
        assert!(first.is_pending(), "the call needs the database");
        Poll::Ready(())
    })
    .await;
}

/// Drops the future of a sleep and waits for something that never comes.
struct DropsItsCall;

#[perennial::workflow]
impl DurableFunction for DropsItsCall {
    const NAME: &'static str = "suspends_drops_its_call";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }

    async fn run(ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        begin_and_drop(ctx.sleep(HOUR)).await;
        std::future::pending::<()>().await;
        Ok(input)
    }
}

/// Waits for a sleep of the run or for a timer of the process, whichever comes first.
async fn sleep_or_timer(ctx: &WorkflowContext) -> &'static str {
    tokio::select! {
        () = ctx.sleep(HOUR) => "slept",
        () = tokio::time::sleep(Duration::from_secs(600)) => "timer",
    }
}

struct SelectsWithATimer;

#[perennial::workflow]
impl DurableFunction for SelectsWithATimer {
    const NAME: &'static str = "suspends_selects_with_a_timer";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .other_target(Echo::definition())
    }

    async fn run(ctx: WorkflowContext, _input: i64) -> Result<String, RunStop<NoError>> {
        Ok(sleep_or_timer(&ctx).await.to_owned())
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .task::<Echo>()
        .durable_function::<CallsInAnotherTask>()
        .durable_function::<DropsItsCall>()
        .durable_function::<SelectsWithATimer>()
}

fn started<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: StartOutcome<R, N, M>,
) -> R {
    match outcome {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start did not start: {other:?}"),
    }
}

/// Runs the due work until none is due. A body that keeps its wake-up open fails the test with `what`.
async fn idle(runtime: &TestRuntime, what: &str) {
    let _steps = tokio::time::timeout(PASS_BOUND, runtime.run_until_idle(200))
        .await
        .unwrap_or_else(|_| panic!("{what}: the wake-up did not end within {PASS_BOUND:?}"))
        .expect("idle");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_context_call_that_runs_in_another_task_of_the_body_suspends_the_run() {
    let database = TestDatabase::create().await;
    let answer: Result<i64, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let run = started(runtime.app().start(CallsInAnotherTask::call(5)).await);
            idle(runtime, "the sleep in another task").await;
            let _now = runtime.clock().advance(HOUR).await.expect("advance");
            idle(runtime, "the step in another task").await;
            let value = match runtime.app().wait(&run, Duration::from_secs(1)).await {
                Ok(WaitAnswer::Completed(value)) => value,
                other => panic!("the run did not complete: {other:?}"),
            };
            every_task_ends().await;
            Ok(value)
        },
    )
    .await;
    assert_eq!(answer.expect("scope"), 5);
}

/// Waits until each task of a suspended body has ended: the process keeps no task of a wake-up that is over.
async fn every_task_ends() {
    let ended = async {
        while OPEN_TASKS.load(Ordering::SeqCst) > 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    if tokio::time::timeout(PASS_BOUND, ended).await.is_err() {
        panic!(
            "{} task(s) of a suspended body are still open",
            OPEN_TASKS.load(Ordering::SeqCst)
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_context_call_whose_future_the_body_dropped_suspends_the_run() {
    let database = TestDatabase::create().await;
    let answer: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let run = started(runtime.app().start(DropsItsCall::call(5)).await);
            idle(runtime, "the dropped sleep").await;
            let state = runtime.app().state(&run).await.expect("a state");
            assert_eq!(state.state.to_string(), "OPEN ACTIVE");
            Ok(())
        },
    )
    .await;
    answer.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_context_call_beside_a_timer_in_a_select_suspends_the_run_and_answers_after_the_replay() {
    let database = TestDatabase::create().await;
    let answer: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let run = started(runtime.app().start(SelectsWithATimer::call(5)).await);
            idle(runtime, "the sleep beside a timer").await;
            let _now = runtime.clock().advance(HOUR).await.expect("advance");
            idle(runtime, "the replay of the sleep").await;
            match runtime.app().wait(&run, Duration::from_secs(1)).await {
                Ok(WaitAnswer::Completed(value)) => Ok(value),
                other => panic!("the run did not complete: {other:?}"),
            }
        },
    )
    .await;
    assert_eq!(answer.expect("scope"), "slept");
}
