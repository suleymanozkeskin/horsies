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
use crate::definitions::{BlockingDatabaseStepTask, BlockingTask, DatabaseStepTask, Definitions, Task};
use crate::results::{refusal_enum, CallName, DeployError, InvalidCall, StepLimitReached, TransientError};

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

refusal_enum!(RunUntilIdleError { StepLimitReached, DeployError, TransientError });

/// The database clock of a test runtime.
#[derive(Debug)]
pub struct TestClock {
    runtime: (),
}

impl TestClock {
    /// Moves the clock forward by `by` (above 0); answers the new time. Timers that are now due fire at the next step.
    pub async fn advance(&self, by: Duration) -> Result<DateTime<Utc>, InfrastructureRefusal> { todo!() }
    pub async fn now(&self) -> Result<DateTime<Utc>, ServiceRefusal> { todo!() }
}

/// The creation of a test runtime: `TestRuntime::create(definitions, url).await`. Its in-process worker uses the
/// engine defaults and a test wake-up crash limit of 3 (a test value, not a production default);
/// `.wake_up_crash_limit(n)` changes it.
#[derive(Debug)]
pub struct CreateTestRuntime {
    url: String,
    wake_up_crash_limit: u32,
}

impl CreateTestRuntime {
    pub fn wake_up_crash_limit(self, limit: u32) -> CreateTestRuntime {
        todo!()
    }
}

impl IntoFuture for CreateTestRuntime {
    type Output = Result<TestRuntime, TestRuntimeError>;
    type IntoFuture = Pin<Box<dyn Future<Output = Result<TestRuntime, TestRuntimeError>> + Send>>;
    fn into_future(self) -> Self::IntoFuture {
        todo!()
    }
}

/// A test runtime. `close` drops its schema.
#[derive(Debug)]
pub struct TestRuntime {
    app: Client,
    clock: TestClock,
}

impl TestRuntime {
    /// Makes a fresh horsies schema in the test database at `url` and registers `definitions`. Refuses a database that
    /// holds a production schema (`TestDatabaseIsProduction`), and a test database that another live runtime holds
    /// (`TestDatabaseInUse`): run parallel tests on separate test databases.
    pub fn create(definitions: Definitions, url: &str) -> CreateTestRuntime {
        todo!()
    }
    pub fn app(&self) -> &Client {
        &self.app
    }
    pub fn clock(&self) -> &TestClock {
        &self.clock
    }
    /// The next engine pass that reaches `point` dies there; the runtime then recovers as a new worker would.
    pub fn crash_at(&self, point: CrashPoint) {
        todo!()
    }
    /// The next call of this name commits and then answers `OutcomeUnknown` (or `OutcomeUnknownCallAgain` for value-setting and feed reader calls).
    pub fn lose_next_reply(&self, call: CallName) { todo!() }
    /// Runs due work until none is due; answers the step count. `max_steps`: 1 to 1,000,000.
    pub async fn run_until_idle(&self, max_steps: u32) -> Result<u32, RunUntilIdleError> { todo!() }
    /// Runs one step of due work; answers whether a step ran.
    pub async fn step(&self) -> Result<bool, ServiceRefusal> { todo!() }
    /// The runtime's worker dies, as a lost host would; recovery runs as it would for a dead worker.
    pub async fn lose_worker(&self) -> Result<(), ServiceRefusal> { todo!() }
    /// Runs `stand_in` in place of the body of async task `D` (a fake of an outside call, never of horsies).
    pub fn with_body<D: Task, F, Fut>(&self, stand_in: F)
    where
        F: Fn(Attempt, D::Input) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<D::Output, D::Error>> + Send,
    { todo!() }
    /// Runs `stand_in` in place of the body of blocking task `D`.
    pub fn with_blocking_body<D: BlockingTask, F>(&self, stand_in: F)
    where
        F: Fn(blocking::Attempt, D::Input) -> Result<D::Output, D::Error> + Send + Sync + 'static,
    { todo!() }
    /// Runs `stand_in` in place of the body of async database step task `D`.
    pub fn with_database_step_body<D: DatabaseStepTask, F>(&self, stand_in: F)
    where
        F: for<'c> Fn(&'c mut CallerTransaction<'c, D::Connection>, D::Input) -> Pin<Box<dyn Future<Output = Result<D::Output, D::Error>> + Send + 'c>> + Send + Sync + 'static,
    { todo!() }
    /// Runs `stand_in` in place of the body of blocking database step task `D`.
    pub fn with_blocking_database_step_body<D: BlockingDatabaseStepTask, F>(&self, stand_in: F)
    where
        F: Fn(&mut blocking::CallerTransaction<'_, D::Connection>, D::Input) -> Result<D::Output, D::Error> + Send + Sync + 'static,
    { todo!() }
    pub async fn close(self) { todo!() }
}
