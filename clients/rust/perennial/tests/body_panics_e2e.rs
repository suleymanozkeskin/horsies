//! End-to-end tests of the panics of task and database-step bodies on `TestRuntime`: a defect payload of a task body
//! keeps its text (`PerennialDefect: subject: cause`), and a panic of a database-step body ends the step as
//! `UNHANDLED_EXCEPTION` with its message instead of quarantining the run.
//!
//! Each test makes its own database on the server of `PERENNIAL_TEST_DATABASE_URL` (`perennial_test_support::database::TestDatabase`,
//! named with the prefix of `PERENNIAL_TEST_DATABASE_PREFIX`) and drops it at the end.

use std::time::Duration;

use perennial::{
    AttemptStop, BlockingDatabaseStepSpec, BlockingDatabaseStepTask, DatabaseStepSpec,
    DatabaseStepStop, DatabaseStepTask, Definitions, DurableFunction, DurableFunctionSpec,
    Execution, NoError, PerennialDefect, Retry, RunStop, StepError, Task, TaskSpec, TestRuntime,
    TestSettings, WaitAnswer, WorkflowContext, blocking,
    sets::{StepEndReason, TestRuntimeReason},
};
use perennial_test_support::database::TestDatabase;
use serde::{Deserialize, Serialize};

fn describe<T, E: perennial::PerennialError>(outcome: &Result<T, StepError<E>>) -> String {
    match outcome {
        Ok(_) => "COMPLETED".to_owned(),
        Err(StepError::Failed(error)) => error.code().to_owned(),
        Err(StepError::NotCompleted(not_completed)) => match &not_completed.reason {
            StepEndReason::BuiltInFailure(reason) => match &reason.detail {
                Some(detail) => format!("{}|{}", reason.code.text(), detail),
                None => reason.code.text().to_owned(),
            },
            StepEndReason::FailedOutcomeReturned(reason) => {
                format!(
                    "{}|{}",
                    perennial::Reason::code(reason).text(),
                    reason.detail
                )
            }
            StepEndReason::Cancelled(reason) => reason.code.text().to_owned(),
            StepEndReason::DeadlinePassed(reason) => reason.code.text().to_owned(),
        },
    }
}

async fn output_of_flow(
    runtime: &TestRuntime,
    run: &perennial::DurableRunRef<String, String, NoError>,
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
    outcome: perennial::StartOutcome<R, N, M>,
    what: &str,
) -> perennial::Started<R> {
    match outcome {
        perennial::StartOutcome::Started(started) => started,
        other => panic!("{what}: {other:?}"),
    }
}

struct DefectBody;

#[perennial::task]
impl Task for DefectBody {
    const NAME: &'static str = "panic_defect_body";
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(
        _attempt: perennial::Attempt,
        _input: String,
    ) -> Result<String, AttemptStop<NoError>> {
        std::panic::panic_any(PerennialDefect {
            subject: "ctx.PAUSE".to_owned(),
            cause: "the pause was refused".to_owned(),
        })
    }
}

struct DefectFlow;

#[perennial::workflow]
impl DurableFunction for DefectFlow {
    const NAME: &'static str = "panic_defect_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, perennial::RunDeadline::NoDeadline)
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
        "UNHANDLED_EXCEPTION|PerennialDefect: ctx.PAUSE: the pause was refused"
    );
}

/// A task whose body is a plain function that gives a future: its defect comes before the future exists.
struct EagerDefectBody;

#[perennial::task]
impl Task for EagerDefectBody {
    const NAME: &'static str = "panic_eager_defect_body";
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    fn run(
        _attempt: perennial::Attempt,
        input: String,
    ) -> impl Future<Output = Result<String, AttemptStop<NoError>>> + Send {
        if input == "x" {
            std::panic::panic_any(PerennialDefect {
                subject: "ctx.PAUSE".to_owned(),
                cause: "the pause was refused".to_owned(),
            });
        }
        std::future::ready(Ok(input))
    }
}

struct EagerDefectFlow;

#[perennial::workflow]
impl DurableFunction for EagerDefectFlow {
    const NAME: &'static str = "panic_eager_defect_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, perennial::RunDeadline::NoDeadline)
    }

    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        let outcome = ctx
            .run_inline_step(EagerDefectBody::inline_call(input))
            .await;
        Ok(describe(&outcome))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_defect_payload_of_a_body_that_is_a_plain_function_keeps_its_text() {
    let database = TestDatabase::create().await;
    let definitions = Definitions::new()
        .task::<EagerDefectBody>()
        .durable_function::<EagerDefectFlow>();
    let output: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions,
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let started = started(
                runtime
                    .app()
                    .start(EagerDefectFlow::call("x".to_owned()))
                    .await,
                "start",
            );
            Ok(output_of_flow(runtime, &started.run).await)
        },
    )
    .await;
    assert_eq!(
        output.expect("scope"),
        "UNHANDLED_EXCEPTION|PerennialDefect: ctx.PAUSE: the pause was refused"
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
        _tx: &mut perennial::CallerTransaction<'_>,
        input: String,
    ) -> Result<String, DatabaseStepStop<NoError>> {
        panic!("{input} raises on purpose");
    }
}

struct AsyncPanicFlow;

#[perennial::workflow]
impl DurableFunction for AsyncPanicFlow {
    const NAME: &'static str = "panic_async_step_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, perennial::RunDeadline::NoDeadline)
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

    fn run(
        _tx: &mut blocking::CallerTransaction<'_>,
        input: String,
    ) -> Result<String, DatabaseStepStop<NoError>> {
        panic!("{input} raises on purpose");
    }
}

struct BlockingPanicFlow;

#[perennial::workflow]
impl DurableFunction for BlockingPanicFlow {
    const NAME: &'static str = "panic_blocking_step_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, perennial::RunDeadline::NoDeadline)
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

/// Where a database step panics outside of the future of its body.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum PanicPlace {
    ReadOfTheInput,
    /// The body is a plain function: it runs before its future exists.
    CallOfTheBody,
    EncodeOfTheOutput,
}

const PANIC_PLACES: [(PanicPlace, &str); 3] = [
    (PanicPlace::ReadOfTheInput, "the read of the input raises"),
    (PanicPlace::CallOfTheBody, "the call of the body raises"),
    (
        PanicPlace::EncodeOfTheOutput,
        "the encode of the output raises",
    ),
];

#[derive(Debug, Clone, Serialize)]
struct FragileInput(PanicPlace);

impl<'de> Deserialize<'de> for FragileInput {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let place = PanicPlace::deserialize(deserializer)?;
        assert!(
            place != PanicPlace::ReadOfTheInput,
            "the read of the input raises"
        );
        Ok(FragileInput(place))
    }
}

#[derive(Debug, Clone, Deserialize)]
struct FragileOutput(PanicPlace);

impl Serialize for FragileOutput {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        assert!(
            self.0 != PanicPlace::EncodeOfTheOutput,
            "the encode of the output raises"
        );
        self.0.serialize(serializer)
    }
}

fn fragile_output_of(input: &FragileInput) -> FragileOutput {
    assert!(
        input.0 != PanicPlace::CallOfTheBody,
        "the call of the body raises"
    );
    FragileOutput(input.0)
}

/// A database step whose body is a plain function that gives a future.
struct FragileStep;

impl DatabaseStepTask for FragileStep {
    const NAME: &'static str = "panic_fragile_step";
    type Input = FragileInput;
    type Output = FragileOutput;
    type Error = NoError;

    fn spec() -> DatabaseStepSpec<Self> {
        DatabaseStepSpec::new(Duration::from_secs(10)).retry(Retry::none())
    }

    fn run(
        _tx: &mut perennial::CallerTransaction<'_>,
        input: FragileInput,
    ) -> impl Future<Output = Result<FragileOutput, DatabaseStepStop<NoError>>> + Send {
        std::future::ready(Ok(fragile_output_of(&input)))
    }
}

struct BlockingFragileStep;

impl BlockingDatabaseStepTask for BlockingFragileStep {
    const NAME: &'static str = "panic_blocking_fragile_step";
    type Input = FragileInput;
    type Output = FragileOutput;
    type Error = NoError;

    fn spec() -> BlockingDatabaseStepSpec<Self> {
        BlockingDatabaseStepSpec::new(Duration::from_secs(10)).retry(Retry::none())
    }

    fn run(
        _tx: &mut blocking::CallerTransaction<'_>,
        input: FragileInput,
    ) -> Result<FragileOutput, DatabaseStepStop<NoError>> {
        Ok(fragile_output_of(&input))
    }
}

/// Runs both steps with a panic at the place of its input, and gives how each one ended.
struct FragileFlow;

#[perennial::workflow]
impl DurableFunction for FragileFlow {
    const NAME: &'static str = "panic_fragile_flow";
    const VERSION: u16 = 1;
    type Input = PanicPlace;
    type Output = (String, String);
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, perennial::RunDeadline::NoDeadline)
    }

    async fn run(
        ctx: WorkflowContext,
        input: PanicPlace,
    ) -> Result<(String, String), RunStop<NoError>> {
        let ended = ctx
            .run_database_step(FragileStep::call(FragileInput(input)))
            .await;
        let blocking_ended = ctx
            .run_database_step(BlockingFragileStep::call(FragileInput(input)))
            .await;
        Ok((describe(&ended), describe(&blocking_ended)))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panic_outside_of_the_future_of_a_database_step_body_ends_the_step_and_not_the_run() {
    let database = TestDatabase::create().await;
    let definitions = Definitions::new()
        .database_step_task::<FragileStep>()
        .blocking_database_step_task::<BlockingFragileStep>()
        .durable_function::<FragileFlow>();
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions,
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            for (place, text) in PANIC_PLACES {
                let flow = started(
                    runtime.app().start(FragileFlow::call(place)).await,
                    "start the flow",
                )
                .run;
                runtime.run_until_idle(200).await.expect("run");
                // A panic of the encode of the output is not a panic of the body: it has its own code, and its text is
                // the one of the Python and TypeScript clients.
                let expected = match place {
                    PanicPlace::EncodeOfTheOutput => {
                        format!(
                            "RESULT_ENCODE_RAISED|the encode of the returned value raised {text}"
                        )
                    }
                    PanicPlace::ReadOfTheInput | PanicPlace::CallOfTheBody => {
                        format!("UNHANDLED_EXCEPTION|{text}")
                    }
                };
                match runtime.app().wait(&flow, Duration::ZERO).await {
                    Ok(WaitAnswer::Completed(ends)) => {
                        assert_eq!(ends, (expected.clone(), expected), "{place:?}");
                    }
                    other => panic!(
                        "the flow completes after a panic at {place:?}: {other:?}, {:?}",
                        runtime.app().state(&flow).await
                    ),
                }
            }
            Ok(())
        },
    )
    .await;
    scope.expect("scope");
}
