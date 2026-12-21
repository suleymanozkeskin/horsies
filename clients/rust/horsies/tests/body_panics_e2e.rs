//! End-to-end tests of the panics of task and database-step bodies on `TestRuntime`: a defect payload of a task body
//! keeps its text (`HorsiesDefect: subject: cause`), and a panic of a database-step body ends the step as
//! `UNHANDLED_EXCEPTION` with its message instead of quarantining the run.
//!
//! Each test makes its own database on the server of `HORSIES_TEST_DATABASE_URL` (`horsies_test_support::database::TestDatabase`,
//! named with the prefix of `HORSIES_TEST_DATABASE_PREFIX`) and drops it at the end.

use std::time::Duration;

use horsies::{
    AttemptStop, BlockingDatabaseStepSpec, BlockingDatabaseStepTask, DatabaseStepSpec,
    DatabaseStepTask, Definitions, DurableFunction, DurableFunctionSpec, Execution, HorsiesDefect,
    NoError, Retry, RunStop, StepEndReason, StepError, Task, TaskSpec, TestRuntime,
    TestRuntimeReason, TestSettings, WaitAnswer, WorkflowContext, blocking,
};
use horsies_test_support::database::TestDatabase;

fn describe<T, E: horsies::HorsiesError>(outcome: &Result<T, StepError<E>>) -> String {
    match outcome {
        Ok(_) => "COMPLETED".to_owned(),
        Err(StepError::Failed(error)) => error.code().to_owned(),
        Err(StepError::NotCompleted(not_completed)) => match &not_completed.reason {
            StepEndReason::SystemFailure(reason) => match &reason.detail {
                Some(detail) => format!("{}|{}", reason.code.text(), detail),
                None => reason.code.text().to_owned(),
            },
            StepEndReason::FailedOutcomeReturned(reason) => {
                format!("{}|{}", horsies::Reason::code(reason).text(), reason.detail)
            }
            StepEndReason::Cancelled(reason) => reason.code.text().to_owned(),
            StepEndReason::DeadlinePassed(reason) => reason.code.text().to_owned(),
        },
    }
}

async fn output_of_flow(
    runtime: &TestRuntime,
    run: &horsies::DurableRunRef<String, String, NoError>,
) -> String {
    runtime.run_until_idle(200).await.expect("run");
    match runtime
        .app()
        .wait(run, Duration::from_secs(5))
        .await
        .expect("flow completes")
    {
        WaitAnswer::Completed(output) => output,
        WaitAnswer::StillOpen(open) => panic!("the flow is still open: {open:?}"),
    }
}

fn started<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: horsies::StartOutcome<R, N, M>,
    what: &str,
) -> horsies::Started<R> {
    match outcome {
        horsies::StartOutcome::Started(started) => started,
        other => panic!("{what}: {other:?}"),
    }
}

struct DefectBody;

#[horsies::task]
impl Task for DefectBody {
    const NAME: &'static str = "panic_defect_body";
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(
        _attempt: horsies::Attempt,
        _input: String,
    ) -> Result<String, AttemptStop<NoError>> {
        std::panic::panic_any(HorsiesDefect {
            subject: "ctx.PAUSE".to_owned(),
            cause: "the pause was refused".to_owned(),
        })
    }
}

struct DefectFlow;

#[horsies::workflow]
impl DurableFunction for DefectFlow {
    const NAME: &'static str = "panic_defect_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, horsies::RunDeadline::NoDeadline)
    }

    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        let outcome = ctx.run_inline_step(DefectBody::inline_call(input)).await;
        Ok(describe(&outcome))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_defect_payload_of_an_inline_task_body_keeps_its_text() {
    let database = TestDatabase::create().await;
    let definitions = Definitions::new()
        .task::<DefectBody>()
        .durable_function::<DefectFlow>();
    let output: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions,
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let started = started(
                runtime.app().start(DefectFlow::call("x".to_owned())).await,
                "start",
            );
            Ok(output_of_flow(runtime, &started.run).await)
        },
    )
    .await;
    assert_eq!(
        output.expect("scope"),
        "UNHANDLED_EXCEPTION|HorsiesDefect: ctx.PAUSE: the pause was refused"
    );
}

struct BadAsyncStep;

impl DatabaseStepTask for BadAsyncStep {
    const NAME: &'static str = "panic_bad_async_step";
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> DatabaseStepSpec<Self> {
        DatabaseStepSpec::new(Duration::from_secs(10)).retry(Retry::none())
    }

    async fn run(
        _tx: &mut horsies::CallerTransaction<'_>,
        input: String,
    ) -> Result<String, NoError> {
        panic!("{input} raises on purpose");
    }
}

struct AsyncPanicFlow;

#[horsies::workflow]
impl DurableFunction for AsyncPanicFlow {
    const NAME: &'static str = "panic_async_step_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, horsies::RunDeadline::NoDeadline)
    }

    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        let outcome = ctx.run_database_step(BadAsyncStep::call(input)).await;
        Ok(describe(&outcome))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panic_of_an_async_database_step_body_ends_the_step_as_unhandled_exception() {
    let database = TestDatabase::create().await;
    let definitions = Definitions::new()
        .database_step_task::<BadAsyncStep>()
        .durable_function::<AsyncPanicFlow>();
    let output: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions,
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let started = started(
                runtime
                    .app()
                    .start(AsyncPanicFlow::call("bad".to_owned()))
                    .await,
                "start",
            );
            Ok(output_of_flow(runtime, &started.run).await)
        },
    )
    .await;
    assert_eq!(
        output.expect("scope"),
        "UNHANDLED_EXCEPTION|bad raises on purpose"
    );
}

struct BadBlockingStep;

impl BlockingDatabaseStepTask for BadBlockingStep {
    const NAME: &'static str = "panic_bad_blocking_step";
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> BlockingDatabaseStepSpec<Self> {
        BlockingDatabaseStepSpec::new(Duration::from_secs(10)).retry(Retry::none())
    }

    fn run(_tx: &mut blocking::CallerTransaction<'_>, input: String) -> Result<String, NoError> {
        panic!("{input} raises on purpose");
    }
}

struct BlockingPanicFlow;

#[horsies::workflow]
impl DurableFunction for BlockingPanicFlow {
    const NAME: &'static str = "panic_blocking_step_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, horsies::RunDeadline::NoDeadline)
    }

    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        let outcome = ctx.run_database_step(BadBlockingStep::call(input)).await;
        Ok(describe(&outcome))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panic_of_a_blocking_database_step_body_ends_the_step_as_unhandled_exception() {
    let database = TestDatabase::create().await;
    let definitions = Definitions::new()
        .blocking_database_step_task::<BadBlockingStep>()
        .durable_function::<BlockingPanicFlow>();
    let output: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions,
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let started = started(
                runtime
                    .app()
                    .start(BlockingPanicFlow::call("bad".to_owned()))
                    .await,
                "start",
            );
            Ok(output_of_flow(runtime, &started.run).await)
        },
    )
    .await;
    assert_eq!(
        output.expect("scope"),
        "UNHANDLED_EXCEPTION|bad raises on purpose"
    );
}
