//! End-to-end tests of the panics of task and database-step bodies on `TestRuntime`: a defect payload of a task body
//! keeps its text (`HorsiesDefect: subject: cause`), and a panic of a database-step body ends the step as
//! `UNHANDLED_EXCEPTION` with its message instead of quarantining the run.
//!
//! Each test makes its own database, named with the prefix of `HORSIES_TEST_DATABASE_PREFIX`, and drops it at the end.

use std::time::Duration;

use horsies::{
    AttemptStop, BlockingDatabaseStepSpec, BlockingDatabaseStepTask, DatabaseStepSpec,
    DatabaseStepTask, Definitions, DurableFunction, DurableFunctionSpec, Execution, HorsiesDefect,
    NoError, Retry, RunStop, StepEndReason, StepError, Task, TaskSpec, TestRuntime,
    TestRuntimeReason, TestSettings, WaitAnswer, WorkflowContext, blocking,
};

const PSQL: &str = "psql";
const DEFAULT_PREFIX: &str = "horsies_l3m_";

struct ScratchDatabase {
    admin_url: String,
    name: String,
    url: String,
}

impl ScratchDatabase {
    fn create(suffix: &str) -> ScratchDatabase {
        let admin_url = std::env::var("HORSIES_TEST_DATABASE_URL")
            .expect("HORSIES_TEST_DATABASE_URL must be set");
        let prefix = std::env::var("HORSIES_TEST_DATABASE_PREFIX")
            .unwrap_or_else(|_| DEFAULT_PREFIX.to_owned());
        let name = format!("{prefix}{suffix}");
        let (server, _) = admin_url
            .rsplit_once('/')
            .expect("the URL ends with a database name");
        let scratch = ScratchDatabase {
            url: format!("{server}/{name}"),
            admin_url,
            name,
        };
        scratch.statement(&format!("DROP DATABASE IF EXISTS {}", scratch.name));
        scratch.statement(&format!("CREATE DATABASE {}", scratch.name));
        scratch
    }

    fn statement(&self, sql: &str) {
        let status = std::process::Command::new(PSQL)
            .args([self.admin_url.as_str(), "-v", "ON_ERROR_STOP=1", "-qc", sql])
            .status()
            .expect("psql starts");
        assert!(status.success(), "{sql} failed");
    }
}

impl Drop for ScratchDatabase {
    fn drop(&mut self) {
        self.statement(&format!("DROP DATABASE IF EXISTS {}", self.name));
    }
}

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
    let database = ScratchDatabase::create("defect_body");
    let definitions = Definitions::new()
        .task::<DefectBody>()
        .durable_function::<DefectFlow>();
    let output: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions,
        TestSettings::new(database.url.clone()),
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
    let database = ScratchDatabase::create("async_step_panic");
    let definitions = Definitions::new()
        .database_step_task::<BadAsyncStep>()
        .durable_function::<AsyncPanicFlow>();
    let output: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions,
        TestSettings::new(database.url.clone()),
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
    let database = ScratchDatabase::create("blocking_step_panic");
    let definitions = Definitions::new()
        .blocking_database_step_task::<BadBlockingStep>()
        .durable_function::<BlockingPanicFlow>();
    let output: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions,
        TestSettings::new(database.url.clone()),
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
