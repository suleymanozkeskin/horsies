//! The test runtime.
//!
//! A test runtime runs the real engine on a real PostgreSQL test database, in this process. It fakes only the clock
//! (every statement reads time through the database's `horsies_now()`, which the test moves) and the faults that a
//! test injects (a crash point, a lost reply).

use std::future::{Future, IntoFuture};
use std::pin::Pin;
use std::time::Duration;

use chrono::{DateTime, Utc};

use crate::app::{CallerTransaction, Client, InfrastructureRefusal, InvalidConfig, ServiceRefusal};
use crate::blocking;
use crate::context::Attempt;
use crate::definitions::{
    BlockingDatabaseStepTask, BlockingTask, DatabaseStepTask, Definitions, HorsiesError, Task,
};
use crate::results::{
    refusal_enum, CallName, DeployError, InvalidCall, StepLimitReached, TransientError,
};

/// Where the next run of the engine dies, as a process crash would.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrashPoint {
    /// Immediately after a run-creating call commits (`send`, `send_batch`, `start`, `start_batch`, `signal_or_start`, or `rerun`).
    AfterSendCommit,
    AfterClaimCommit,
    AfterBeginCommit,
    ChildProcessDiesInBody,
    BeforeEndCommit,
    AfterEndCommit,
    AfterWakeUpClaimCommit,
    AfterWakeUpBeginCommit,
    BeforeWakeUpSliceCommit,
    AfterWakeUpSliceCommit,
    /// After the workflow run's step frontier commits.
    AfterFrontierCommit,
    BeforeDatabaseStepCommit,
    AfterQuarantineCommit,
    /// After the run's end commits and before local notice delivery.
    AfterRunEndBeforeNotice,
}

/// What `TestRuntime::create` can give instead of a runtime. `InvalidConfig` is a list of check problems, not a refusal.
#[derive(Debug, Clone)]
pub enum TestRuntimeError {
    InvalidConfig(InvalidConfig),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

#[derive(Debug, Clone)]
pub enum RunUntilIdleError {
    StepLimitReached(StepLimitReached),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(RunUntilIdleError {
    StepLimitReached,
    DeployError,
    TransientError
});

/// The database clock of a test runtime.
pub struct TestClock {
    runtime: std::sync::Arc<horsies_core::testing::TestRuntime>,
}

fn test_subject() -> crate::results::RefusalSubject {
    crate::results::RefusalSubject {
        call: CallName::TestRuntime,
        target: None,
    }
}

fn transient(code: crate::results::TransientCode, detail: String) -> TransientError {
    TransientError {
        code,
        subject: test_subject(),
        detail,
    }
}

/// The refusal of a clock call that the database did not serve.
fn clock_failure(error: &horsies_core::testing::ClockError) -> TransientError {
    transient(
        crate::results::TransientCode::DatabaseConnectionLost,
        error.to_string(),
    )
}

impl TestClock {
    /// Moves the clock forward by `by` (above 0); answers the new time. Timers that are now due fire at the next step.
    pub async fn advance(&self, by: Duration) -> Result<DateTime<Utc>, InfrastructureRefusal> {
        use horsies_core::testing::ClockError;
        match crate::link::with_v9_defects(self.runtime.clock().advance(by)).await {
            Ok(now) => Ok(now),
            Err(
                error @ (ClockError::NoAdvance
                | ClockError::AdvanceOverMaximum { .. }
                | ClockError::AdvanceHasPartBelowMicrosecond { .. }),
            ) => Err(InfrastructureRefusal::InvalidCall(
                crate::wire::invalid_call(
                    CallName::TestRuntime,
                    crate::results::InvalidCallCode::DurationOutOfRange,
                    "by",
                    error.to_string(),
                ),
            )),
            Err(
                error @ (ClockError::Statement { .. }
                | ClockError::Coverage { .. }
                | ClockError::Answer(_)),
            ) => Err(InfrastructureRefusal::TransientError(clock_failure(&error))),
        }
    }
    pub async fn now(&self) -> Result<DateTime<Utc>, ServiceRefusal> {
        match crate::link::with_v9_defects(self.runtime.clock().now()).await {
            Ok(now) => Ok(now),
            Err(error) => Err(ServiceRefusal::TransientError(clock_failure(&error))),
        }
    }
}

/// The creation of a test runtime: `TestRuntime::create(definitions, url).await`. Its in-process worker uses the
/// engine defaults and a test wake-up crash limit of 3 (a test value, not a production default);
/// `.wake_up_crash_limit(n)` changes it (1 to 1,000).
#[derive(Debug)]
#[must_use]
pub struct CreateTestRuntime {
    definitions: Definitions,
    url: String,
    wake_up_crash_limit: u32,
}

impl CreateTestRuntime {
    pub fn wake_up_crash_limit(mut self, limit: u32) -> CreateTestRuntime {
        self.wake_up_crash_limit = limit;
        self
    }
}

impl IntoFuture for CreateTestRuntime {
    type Output = Result<TestRuntime, TestRuntimeError>;
    type IntoFuture = Pin<Box<dyn Future<Output = Result<TestRuntime, TestRuntimeError>> + Send>>;
    fn into_future(self) -> Self::IntoFuture {
        Box::pin(crate::link::with_v9_defects(create_runtime(self)))
    }
}

/// A test runtime. `close` drops its schema.
pub struct TestRuntime {
    app: Client,
    clock: TestClock,
    runtime: std::sync::Arc<horsies_core::testing::TestRuntime>,
}

/// The v9 refusal of a runtime that did not start.
fn creation_failure(error: horsies_core::testing::TestRuntimeError) -> TestRuntimeError {
    use horsies_core::testing::TestRuntimeError as Core;
    let invalid = |code, detail: String| {
        TestRuntimeError::InvalidCall(crate::wire::invalid_call(
            CallName::TestRuntime,
            code,
            "url",
            detail,
        ))
    };
    let deploy = |code, detail: String| {
        TestRuntimeError::DeployError(DeployError {
            code,
            subject: test_subject(),
            detail,
        })
    };
    let later = |code, detail: String| TestRuntimeError::TransientError(transient(code, detail));
    let detail = error.to_string();
    match error {
        Core::InvalidConfig(invalid_config) => TestRuntimeError::InvalidConfig(
            crate::checks::invalid_config_of(invalid_config.problems.problems()),
        ),
        Core::DatabaseIsProduction(_) => invalid(
            crate::results::InvalidCallCode::TestDatabaseIsProduction,
            detail,
        ),
        Core::DatabaseInUse(_) => {
            invalid(crate::results::InvalidCallCode::TestDatabaseInUse, detail)
        }
        Core::Connection(horsies_core::testing::ConnectionRefused::SettingsUnreadable {
            ..
        }) => deploy(
            crate::results::DeployCode::DatabaseConnectionSettingsUnreadable,
            detail,
        ),
        Core::Connection(horsies_core::testing::ConnectionRefused::ConnectFailed { .. }) => {
            later(crate::results::TransientCode::DatabaseUnreachable, detail)
        }
        Core::WorkflowBodyMissing { .. } => deploy(
            crate::results::DeployCode::WorkflowVersionNotRegistered,
            detail,
        ),
        Core::Boot(_) => deploy(
            crate::results::DeployCode::DatabaseSchemaObjectMissing,
            detail,
        ),
        Core::SchemaInstall(_) => deploy(
            crate::results::DeployCode::DatabaseSchemaObjectMissing,
            detail,
        ),
        Core::Guard(_) | Core::Server { .. } | Core::Pools(_) => later(
            crate::results::TransientCode::DatabaseConnectionLost,
            detail,
        ),
        Core::WakeUpCrashLimitOutOfRange { .. } => {
            invalid(crate::results::InvalidCallCode::CountOutOfRange, detail)
        }
    }
}

async fn create_runtime(request: CreateTestRuntime) -> Result<TestRuntime, TestRuntimeError> {
    let CreateTestRuntime {
        definitions,
        url,
        wake_up_crash_limit,
    } = request;
    let cluster = crate::app::Cluster::new();
    let compiled = crate::compile::compile(definitions.registry(), &cluster, None, None);
    let mut inputs = horsies_core::testing::TestRuntimeInputs::new(
        horsies_core::client::ClientFamily::Rust,
        compiled.definitions,
        compiled.parts,
    );
    if !compiled.refusals.is_empty() {
        return Err(TestRuntimeError::InvalidConfig(
            crate::checks::invalid_config_of(&compiled.refusals),
        ));
    }
    inputs.host_problems = compiled.client_problems;
    inputs.task_checks = compiled.task_checks;
    inputs.blueprints = compiled.blueprints;
    inputs.queues = definitions
        .registry()
        .queues()
        .iter()
        .map(crate::compile::queue_declaration)
        .collect();
    let created = horsies_core::testing::TestRuntime::create(inputs, &url)
        .wake_up_crash_limit(wake_up_crash_limit)
        .await;
    let runtime = std::sync::Arc::new(created.map_err(creation_failure)?);
    let link = crate::link::Link::of_runtime(
        std::sync::Arc::clone(&runtime),
        horsies_core::client::CallForm::Async,
    );
    let app = Client::over(link, std::sync::Arc::new(definitions.into_registry()));
    Ok(TestRuntime {
        clock: TestClock {
            runtime: std::sync::Arc::clone(&runtime),
        },
        app,
        runtime,
    })
}

impl TestRuntime {
    /// Makes a fresh horsies schema in the test database at `url` and registers `definitions`. Refuses a database that
    /// holds a production schema (`TestDatabaseIsProduction`), and a test database that another live runtime holds
    /// (`TestDatabaseInUse`): run parallel tests on separate test databases.
    pub fn create(definitions: Definitions, url: &str) -> CreateTestRuntime {
        CreateTestRuntime {
            definitions,
            url: url.to_owned(),
            wake_up_crash_limit: horsies_core::testing::DEFAULT_WAKE_UP_CRASH_LIMIT,
        }
    }
    pub fn app(&self) -> &Client {
        &self.app
    }
    pub fn clock(&self) -> &TestClock {
        &self.clock
    }
    /// The next engine pass that reaches `point` dies there; the runtime then recovers as a new worker would.
    pub fn crash_at(&self, point: CrashPoint) {
        self.runtime.crash_at(crash_point_to_core(point));
    }
    /// The next call of this name commits and then answers `OutcomeUnknown` (or `OutcomeUnknownCallAgain` for value-setting and feed reader calls).
    pub fn lose_next_reply(&self, call: CallName) {
        crate::link::with_v9_defects_sync(|| {
            self.runtime
                .lose_next_reply(crate::mirror::call_name_to_core(call));
        });
    }
    /// Runs due work until none is due; answers the step count. `max_steps`: 1 to 1,000,000.
    pub async fn run_until_idle(&self, max_steps: u32) -> Result<u32, RunUntilIdleError> {
        use horsies_core::testing::RunUntilIdleError as Core;
        match crate::link::with_v9_defects(self.runtime.run_until_idle(max_steps)).await {
            Ok(steps) => Ok(steps),
            Err(Core::StepLimitReached { max_steps }) => {
                Err(RunUntilIdleError::StepLimitReached(StepLimitReached {
                    steps: max_steps,
                    subject: test_subject(),
                    detail: format!("{max_steps} steps ran and work was still due"),
                }))
            }
            Err(error @ Core::MaxStepsOutOfRange { .. }) => {
                crate::link::defect("run_until_idle".to_owned(), error.to_string())
            }
            Err(Core::Step { cause, .. }) => Err(RunUntilIdleError::TransientError(transient(
                crate::results::TransientCode::DatabaseConnectionLost,
                cause.to_string(),
            ))),
        }
    }
    /// Runs one step of due work; answers whether a step ran.
    pub async fn step(&self) -> Result<bool, ServiceRefusal> {
        match crate::link::with_v9_defects(self.runtime.step()).await {
            Ok(ran) => Ok(ran),
            Err(cause) => Err(ServiceRefusal::TransientError(transient(
                crate::results::TransientCode::DatabaseConnectionLost,
                cause.to_string(),
            ))),
        }
    }
    /// The runtime's worker dies, as a lost host would; recovery runs as it would for a dead worker.
    pub async fn lose_worker(&self) -> Result<(), ServiceRefusal> {
        match crate::link::with_v9_defects(self.runtime.lose_worker()).await {
            Ok(()) => Ok(()),
            Err(cause) => Err(ServiceRefusal::TransientError(transient(
                crate::results::TransientCode::DatabaseConnectionLost,
                cause.to_string(),
            ))),
        }
    }
    /// Runs `stand_in` in place of the body of async task `D` (a fake of an outside call, never of horsies).
    pub fn with_body<D: Task, F, Fut>(&self, stand_in: F)
    where
        F: Fn(Attempt, D::Input) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<D::Output, D::Error>> + Send,
    {
        let stand_in = std::sync::Arc::new(stand_in);
        let specs = std::sync::Arc::clone(&self.app.shared.specs);
        let body: horsies_core::testing::AsyncStandIn =
            std::sync::Arc::new(move |handle, view: horsies_core::testing::AttemptView| {
                let stand_in = std::sync::Arc::clone(&stand_in);
                let specs = std::sync::Arc::clone(&specs);
                Box::pin(async move {
                    let input = match serde_json::from_slice::<D::Input>(&view.input) {
                        Ok(input) => input,
                        Err(cause) => {
                            return stand_in_failure(
                                "STORED_INPUT_UNREADABLE",
                                cause.to_string(),
                                None,
                            )
                        }
                    };
                    let attempt = Attempt::of_stand_in(handle, &view, specs);
                    match stand_in(attempt, input).await {
                        Ok(output) => match serde_json::to_vec(&output) {
                            Ok(bytes) => horsies_core::testing::StandInResult::Completed(bytes),
                            Err(cause) => {
                                stand_in_failure("RETURN_TYPE_MISMATCH", cause.to_string(), None)
                            }
                        },
                        Err(error) => stand_in_failure(
                            error.code(),
                            format!("the stand-in failed with {}", error.code()),
                            serde_json::to_string(&error).ok(),
                        ),
                    }
                })
            });
        match self.runtime.with_body(D::NAME, body) {
            Ok(()) => {}
            Err(refused) => crate::link::defect("test runtime".to_owned(), refused.to_string()),
        }
    }
    /// Runs `stand_in` in place of the body of blocking task `D`.
    pub fn with_blocking_body<D: BlockingTask, F>(&self, stand_in: F)
    where
        F: Fn(blocking::Attempt, D::Input) -> Result<D::Output, D::Error> + Send + Sync + 'static,
    {
        let stand_in = std::sync::Arc::new(stand_in);
        let specs = std::sync::Arc::clone(&self.app.shared.specs);
        let body: horsies_core::testing::BlockingStandIn =
            std::sync::Arc::new(move |handle, view: horsies_core::testing::AttemptView| {
                let input = match serde_json::from_slice::<D::Input>(&view.input) {
                    Ok(input) => input,
                    Err(cause) => {
                        return stand_in_failure("STORED_INPUT_UNREADABLE", cause.to_string(), None)
                    }
                };
                let attempt =
                    blocking::Attempt::of_stand_in(handle, &view, std::sync::Arc::clone(&specs));
                match stand_in(attempt, input) {
                    Ok(output) => match serde_json::to_vec(&output) {
                        Ok(bytes) => horsies_core::testing::StandInResult::Completed(bytes),
                        Err(cause) => {
                            stand_in_failure("RETURN_TYPE_MISMATCH", cause.to_string(), None)
                        }
                    },
                    Err(error) => stand_in_failure(
                        error.code(),
                        format!("the stand-in failed with {}", error.code()),
                        serde_json::to_string(&error).ok(),
                    ),
                }
            });
        match self.runtime.with_blocking_body(D::NAME, body) {
            Ok(()) => {}
            Err(refused) => crate::link::defect("test runtime".to_owned(), refused.to_string()),
        }
    }
    /// Runs `stand_in` in place of the body of async database step task `D`.
    pub fn with_database_step_body<D: DatabaseStepTask, F>(&self, stand_in: F)
    where
        F: for<'c> Fn(
                &'c mut CallerTransaction<'c>,
                D::Input,
            )
                -> Pin<Box<dyn Future<Output = Result<D::Output, D::Error>> + Send + 'c>>
            + Send
            + Sync
            + 'static,
    {
        let body: horsies_core::testing::DatabaseStepStandIn =
            std::sync::Arc::new(AsyncStepStandIn::<D, F> {
                specs: std::sync::Arc::clone(&self.app.shared.specs),
                stand_in: std::sync::Arc::new(stand_in),
                definition: std::marker::PhantomData,
            });
        match self.runtime.with_database_step_body(D::NAME, body) {
            Ok(()) => {}
            Err(refused) => crate::link::defect("test runtime".to_owned(), refused.to_string()),
        }
    }
    /// Runs `stand_in` in place of the body of blocking database step task `D`.
    pub fn with_blocking_database_step_body<D: BlockingDatabaseStepTask, F>(&self, stand_in: F)
    where
        F: Fn(&mut blocking::CallerTransaction<'_>, D::Input) -> Result<D::Output, D::Error>
            + Send
            + Sync
            + 'static,
    {
        let body: horsies_core::testing::DatabaseStepStandIn =
            std::sync::Arc::new(BlockingStepStandIn::<D, F> {
                specs: std::sync::Arc::clone(&self.app.shared.specs),
                stand_in: std::sync::Arc::new(stand_in),
                definition: std::marker::PhantomData,
            });
        match self.runtime.with_database_step_body(D::NAME, body) {
            Ok(()) => {}
            Err(refused) => crate::link::defect("test runtime".to_owned(), refused.to_string()),
        }
    }
    pub async fn close(self) {
        let TestRuntime {
            app,
            clock,
            runtime,
        } = self;
        drop(app);
        drop(clock);
        match std::sync::Arc::try_unwrap(runtime) {
            Ok(runtime) => {
                if let Err(error) = crate::link::with_v9_defects(runtime.close()).await {
                    crate::link::defect(
                        "test runtime".to_owned(),
                        format!("the close did not drop the test schema: {error}"),
                    );
                }
            }
            Err(_shared) => crate::link::defect(
                "test runtime".to_owned(),
                "the runtime is closed while a client of it is in use".to_owned(),
            ),
        }
    }
}

fn crash_point_to_core(point: CrashPoint) -> horsies_core::testing::CrashPoint {
    use horsies_core::testing::CrashPoint as Core;
    match point {
        CrashPoint::AfterSendCommit => Core::AfterSendCommit,
        CrashPoint::AfterClaimCommit => Core::AfterClaimCommit,
        CrashPoint::AfterBeginCommit => Core::AfterBeginCommit,
        CrashPoint::ChildProcessDiesInBody => Core::ChildProcessDiesInBody,
        CrashPoint::BeforeEndCommit => Core::BeforeEndCommit,
        CrashPoint::AfterEndCommit => Core::AfterEndCommit,
        CrashPoint::AfterWakeUpClaimCommit => Core::AfterWakeUpClaimCommit,
        CrashPoint::AfterWakeUpBeginCommit => Core::AfterWakeUpBeginCommit,
        CrashPoint::BeforeWakeUpSliceCommit => Core::BeforeWakeUpSliceCommit,
        CrashPoint::AfterWakeUpSliceCommit => Core::AfterWakeUpSliceCommit,
        CrashPoint::AfterFrontierCommit => Core::AfterFrontierCommit,
        CrashPoint::BeforeDatabaseStepCommit => Core::BeforeDatabaseStepCommit,
        CrashPoint::AfterQuarantineCommit => Core::AfterQuarantineCommit,
        CrashPoint::AfterRunEndBeforeNotice => Core::AfterRunEndBeforeNotice,
    }
}

impl std::fmt::Debug for TestClock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TestClock")
    }
}

impl std::fmt::Debug for TestRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TestRuntime")
    }
}

fn stand_in_failure(
    code: &str,
    message: String,
    data: Option<String>,
) -> horsies_core::testing::StandInResult {
    horsies_core::testing::StandInResult::Failed(horsies_core::testing::StandInFailure {
        error_code: code.to_owned(),
        error_message: Some(message),
        error_data: data.map(String::into_bytes),
    })
}

/// The stand-in of an async database step: the caller's closure runs on a caller transaction over the step.
struct AsyncStepStandIn<D, F> {
    specs: std::sync::Arc<crate::registry::CallSpecs>,
    stand_in: std::sync::Arc<F>,
    definition: std::marker::PhantomData<fn() -> D>,
}

impl<D, F> horsies_core::host::DatabaseStepBody for AsyncStepStandIn<D, F>
where
    D: DatabaseStepTask,
    F: for<'c> Fn(
            &'c mut CallerTransaction<'c>,
            D::Input,
        )
            -> Pin<Box<dyn Future<Output = Result<D::Output, D::Error>> + Send + 'c>>
        + Send
        + Sync
        + 'static,
{
    fn run<'a, 'tx>(
        &self,
        tx: horsies_core::host::DatabaseStepTx<'a, 'tx>,
        plain_input: Vec<u8>,
    ) -> horsies_core::host::DatabaseStepFuture<'a> {
        let stand_in = std::sync::Arc::clone(&self.stand_in);
        crate::bodies::run_async_step::<D::Input, D::Output, D::Error, _>(
            std::sync::Arc::clone(&self.specs),
            tx,
            plain_input,
            move |transaction, input| stand_in(transaction, input),
        )
    }
}

/// The stand-in of a blocking database step: the caller's closure runs on a blocking caller transaction over the step.
struct BlockingStepStandIn<D, F> {
    specs: std::sync::Arc<crate::registry::CallSpecs>,
    stand_in: std::sync::Arc<F>,
    definition: std::marker::PhantomData<fn() -> D>,
}

impl<D, F> horsies_core::host::DatabaseStepBody for BlockingStepStandIn<D, F>
where
    D: BlockingDatabaseStepTask,
    F: Fn(&mut blocking::CallerTransaction<'_>, D::Input) -> Result<D::Output, D::Error>
        + Send
        + Sync
        + 'static,
{
    fn run<'a, 'tx>(
        &self,
        tx: horsies_core::host::DatabaseStepTx<'a, 'tx>,
        plain_input: Vec<u8>,
    ) -> horsies_core::host::DatabaseStepFuture<'a> {
        let stand_in = std::sync::Arc::clone(&self.stand_in);
        crate::bodies::run_blocking_step::<D::Input, D::Output, D::Error, _>(
            std::sync::Arc::clone(&self.specs),
            tx,
            plain_input,
            move |transaction, input| stand_in(transaction, input),
        )
    }
}
