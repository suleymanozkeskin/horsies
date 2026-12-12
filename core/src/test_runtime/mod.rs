//! The test runtime: the production engine on a real PostgreSQL test
//! database, in this process.
//!
//! A runtime fakes only the clock (every statement reads time through the
//! database's `horsies_now()`, which the test moves) and the faults that a
//! test injects: a crash point, a lost reply, a lost worker. It claims,
//! begins and ends every attempt and every wake-up through the production
//! coordinator, claim passes, end path and workflow engines
//! ([`engine::Worker`]); the body of an attempt runs in this process, in
//! place of a child process.
//!
//! - One runtime for each database ([`guard`]): a second runtime on the
//!   same database is refused ([`TestRuntimeError::DatabaseInUse`]).
//! - A database that holds a production schema is refused
//!   ([`TestRuntimeError::DatabaseIsProduction`]); a leftover test schema
//!   (the marker comment of the schema) that no runtime holds is dropped.
//! - [`TestRuntime::close`] drops the schema `horsies`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod bodies;
mod calls;
mod clock;
mod connection;
mod crash;
mod engine;
mod feed_calls;
#[cfg(test)]
mod feed_tests;
mod guard;
mod recovery;
pub mod replay_test;
#[cfg(test)]
mod retention_tests;
mod stepping;

use std::future::{Future, IntoFuture};
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};

use uuid::Uuid;

pub use bodies::{
    AsyncStandIn, AttemptView, BlockingStandIn, DatabaseStepStandIn, DurableBody,
    RuntimeEnvironment, StandInFailure, StandInResult, StandIns, WorkflowCode,
};
use calls::LostReplyForm;
pub use calls::{CallError, CallName, LoseReplyRefused};
pub(crate) use clock::INSTALL_TEST_CLOCK_SQL;
use clock::TEST_SCHEMA_MARKER;
pub use clock::{ClockError, TestClock};
pub(crate) use crash::{crash_site, is_crash_payload};
pub use crash::{CrashPlan, CrashPoint, CrashUnwind};
pub use feed_calls::{
    FeedEventRead, FeedReaderRegistered, FeedReaderRemoved, FeedStartAt, FeedWindowRead,
};
pub use stepping::StepError;

use connection::{plan_of, DirectConnection};
use engine::{BootInputs, Worker, WorkerBootRefused};
use guard::{hold_database, read_schema_state, DatabaseGuard, GuardRefusal, SchemaState};

use crate::broker::client_family::ClientFamily;
use crate::broker::core_rows::StatementLog;
#[cfg(test)]
use crate::broker::enqueue_task::SendItemOutcome;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendMode, SendTaskAnswer};
use crate::broker::migrations::{install_schema_on, InstallLockPlan};
use crate::broker::pools::{CoreHandle, PoolProfile};
use crate::broker::registries::{QueueDeclaration, TaskKind, WorkflowForm};
use crate::broker::workflow_start::{
    prepare_workflow_start, start_workflow, PrepareWorkflowStartConfig, StartMode,
    StartWorkflowAnswer, WorkflowStartItem,
};
use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::core::history::identity::uuid7::mint_task_id_at;
use crate::core::PostgresConfig;
use crate::db::{ConnectPlan, LoopWork, HORSIES_SCHEMA};
use crate::worker::from_manifest::AppDefinitions;

/// The wake-up crash limit of a test runtime that does not set one: a test
/// value, not a production default.
pub const DEFAULT_WAKE_UP_CRASH_LIMIT: u32 = 3;

/// The fewest steps that `run_until_idle` takes.
pub const RUN_UNTIL_IDLE_STEPS_MINIMUM: u32 = 1;

/// The most steps that `run_until_idle` takes: a bound on the test's
/// own loop, which the runtime guards so a test that never goes idle ends.
pub const RUN_UNTIL_IDLE_STEPS_MAXIMUM: u32 = 1_000_000;

/// What a test runtime runs: the app's definitions (the registration
/// input), the queues, the stand-in bodies and the workflow code.
pub struct TestDefinitions {
    pub app: AppDefinitions,
    /// The queues of the in-process worker. Empty: one queue `default`
    /// with priority 50.
    pub queues: Vec<QueueDeclaration>,
    pub stand_ins: StandIns,
    pub code: WorkflowCode,
}

/// What `TestRuntime::create` can give instead of a runtime. Each variant
/// names its step; nothing but what the step names was changed.
#[derive(Debug, thiserror::Error)]
pub enum TestRuntimeError {
    /// The database holds a production schema. Nothing was changed.
    #[error("TEST_DATABASE_IS_PRODUCTION: {0}")]
    DatabaseIsProduction(GuardRefusal),
    /// Another live runtime holds the database. Nothing was changed.
    #[error("TEST_DATABASE_IN_USE: {0}")]
    DatabaseInUse(GuardRefusal),
    /// The URL or the connection was refused.
    #[error("{0}")]
    Connection(connection::ConnectionRefused),
    /// A step of the guard failed.
    #[error("{0}")]
    Guard(GuardRefusal),
    /// The install of the schema failed; the schema may be part installed.
    #[error("the install of the test schema failed: {0}")]
    Install(String),
    /// The install of the test clock failed; the schema is installed and
    /// carries no marker.
    #[error("the install of the test clock failed: {0}")]
    ClockInstall(String),
    /// The in-process worker did not boot.
    #[error("{0}")]
    Boot(WorkerBootRefused),
    /// A declared queued task has no stand-in body.
    #[error("the queued task `{task_name}` has no body: give it a stand-in body")]
    TaskBodyMissing { task_name: String },
    /// A declared durable function version has no body.
    #[error("the durable function `{name}` version {version} has no body")]
    WorkflowBodyMissing { name: String, version: i16 },
    /// The wake-up crash limit is outside `1..=32767`.
    #[error("the wake-up crash limit {limit} is outside 1..=32767")]
    WakeUpCrashLimitOutOfRange { limit: u32 },
}

/// Why `run_until_idle` gave no step count.
#[derive(Debug, thiserror::Error)]
pub enum RunUntilIdleError {
    /// `max_steps` is outside `1..=1,000,000`. Nothing ran.
    #[error("max_steps {max_steps} is outside {RUN_UNTIL_IDLE_STEPS_MINIMUM}..={RUN_UNTIL_IDLE_STEPS_MAXIMUM}")]
    MaxStepsOutOfRange { max_steps: u32 },
    /// `max_steps` steps ran and the last one still did work.
    #[error("{max_steps} steps ran and work was still due")]
    StepLimitReached { max_steps: u32 },
    /// A step failed; `steps_run` steps had run before it.
    #[error("a step failed after {steps_run} steps: {cause}")]
    Step { steps_run: u32, cause: StepFailure },
}

/// Why a step gave no answer.
#[derive(Debug, thiserror::Error)]
pub enum StepFailure {
    #[error("{0}")]
    Engine(StepError),
    /// The recovery after a crash of the step failed.
    #[error("the recovery after the crash at {point:?} failed: {cause}")]
    RecoveryFailed { point: CrashPoint, cause: String },
}

/// Why a stand-in body was not set.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StandInRefused {
    /// The definitions declare no queued task of this name.
    #[error("the definitions declare no queued task `{task_name}`")]
    NoQueuedTask { task_name: String },
    /// The definitions declare no database step task of this name.
    #[error("the definitions declare no database step task `{task_name}`")]
    NoDatabaseStepTask { task_name: String },
}

/// The creation of a test runtime: `TestRuntime::create(definitions, url).await`.
pub struct CreateTestRuntime {
    definitions: TestDefinitions,
    url: String,
    wake_up_crash_limit: u32,
}

impl CreateTestRuntime {
    /// Sets the wake-up crash limit of the in-process worker (`1..=32767`).
    pub fn wake_up_crash_limit(mut self, limit: u32) -> CreateTestRuntime {
        self.wake_up_crash_limit = limit;
        self
    }
}

impl IntoFuture for CreateTestRuntime {
    type Output = Result<TestRuntime, TestRuntimeError>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(TestRuntime::build(self))
    }
}

/// The engine state of a runtime: the in-process worker, replaced after a
/// crash or a lost worker.
struct EngineState {
    worker: Worker,
}

/// A test runtime. [`TestRuntime::close`] drops its schema.
pub struct TestRuntime {
    url: String,
    plan: Arc<ConnectPlan>,
    /// The runtime lock of the database, held while the runtime lives.
    _guard: DatabaseGuard,
    /// The pools of the calls and the clock; they outlive every worker.
    control: CoreHandle,
    clock: TestClock,
    state: tokio::sync::Mutex<EngineState>,
    crash: CrashPlan,
    lost_reply: Mutex<Option<CallName>>,
    stand_ins: StandIns,
    code: Mutex<WorkflowCode>,
    environment: RuntimeEnvironment,
    definitions: AppDefinitions,
    queues: Vec<QueueDeclaration>,
    wake_up_crash_limit: i16,
}

impl TestRuntime {
    /// Makes a fresh horsies schema in the test database at `url` and
    /// registers `definitions`. Refuses a database that holds a production
    /// schema and a database that another live runtime holds.
    pub fn create(definitions: TestDefinitions, url: &str) -> CreateTestRuntime {
        CreateTestRuntime {
            definitions,
            url: url.to_owned(),
            wake_up_crash_limit: DEFAULT_WAKE_UP_CRASH_LIMIT,
        }
    }

    async fn build(request: CreateTestRuntime) -> Result<TestRuntime, TestRuntimeError> {
        let CreateTestRuntime {
            definitions,
            url,
            wake_up_crash_limit,
        } = request;
        let limit = i16::try_from(wake_up_crash_limit)
            .ok()
            .filter(|limit| *limit >= 1)
            .ok_or(TestRuntimeError::WakeUpCrashLimitOutOfRange {
                limit: wake_up_crash_limit,
            })?;
        check_bodies(&definitions)?;
        let plan = Arc::new(plan_of(&url).map_err(TestRuntimeError::Connection)?);
        let guard = hold_database(&plan)
            .await
            .map_err(|refusal| match refusal {
                GuardRefusal::InUse => TestRuntimeError::DatabaseInUse(refusal),
                GuardRefusal::IsProduction | GuardRefusal::Failed { .. } => {
                    TestRuntimeError::Guard(refusal)
                }
            })?;
        let control = install_test_schema(&url, &plan).await?;
        let pool = control
            .pools()
            .map_err(|error| TestRuntimeError::Install(error.to_string()))?
            .pools()
            .main_shared();
        let queues = queues_of(&definitions);
        let worker = boot_worker(&plan, &url, &definitions.app, &queues, limit).await?;
        let stand_ins = definitions.stand_ins.clone();
        let environment = RuntimeEnvironment::new(Arc::clone(&pool), stand_ins.clone());
        Ok(TestRuntime {
            url,
            plan,
            _guard: guard,
            control,
            clock: TestClock::on(pool),
            state: tokio::sync::Mutex::new(EngineState { worker }),
            crash: CrashPlan::new(),
            lost_reply: Mutex::new(None),
            stand_ins,
            code: Mutex::new(definitions.code),
            environment,
            definitions: definitions.app,
            queues,
            wake_up_crash_limit: limit,
        })
    }

    /// The database clock.
    pub fn clock(&self) -> &TestClock {
        &self.clock
    }

    /// The URL of the test database.
    pub fn database_url(&self) -> &str {
        &self.url
    }

    /// The ids that the registration of the current worker gave (the
    /// retention classes, the queues, the routes).
    pub async fn registered_ids(&self) -> crate::broker::registries::RegisteredIds {
        self.state.lock().await.worker.ids.clone()
    }

    /// The next engine pass that reaches `point` dies there; the runtime
    /// then recovers as a new worker would.
    pub fn crash_at(&self, point: CrashPoint) {
        self.crash.arm(point);
    }

    /// The point that is still armed: `None` once a pass reached it.
    pub fn crash_armed(&self) -> Option<CrashPoint> {
        self.crash.armed()
    }

    /// The next call of this name commits and then answers
    /// `OutcomeUnknown`.
    ///
    /// Errors: [`LoseReplyRefused::CallNotServed`] for a call that this
    /// runtime does not wrap; nothing is armed then.
    pub fn lose_next_reply(&self, call: CallName) -> Result<(), LoseReplyRefused> {
        if !call.lost_reply_served() {
            return Err(LoseReplyRefused::CallNotServed { call });
        }
        *self
            .lost_reply
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(call);
        Ok(())
    }

    /// Runs `body` in place of the body of the async task `task_name`.
    ///
    /// Errors: [`StandInRefused::NoQueuedTask`].
    pub fn with_body(&self, task_name: &str, body: AsyncStandIn) -> Result<(), StandInRefused> {
        self.check_queued(task_name)?;
        self.stand_ins.set_async(task_name, body);
        Ok(())
    }

    /// Runs `body` in place of the body of the blocking task `task_name`.
    ///
    /// Errors: [`StandInRefused::NoQueuedTask`].
    pub fn with_blocking_body(
        &self,
        task_name: &str,
        body: BlockingStandIn,
    ) -> Result<(), StandInRefused> {
        self.check_queued(task_name)?;
        self.stand_ins.set_blocking(task_name, body);
        Ok(())
    }

    /// Runs `body` in place of the body of the database step `task_name`.
    ///
    /// Errors: [`StandInRefused::NoDatabaseStepTask`].
    pub fn with_database_step_body(
        &self,
        task_name: &str,
        body: DatabaseStepStandIn,
    ) -> Result<(), StandInRefused> {
        let declared = self
            .definitions
            .tasks
            .iter()
            .any(|task| task.name == task_name && task.kind == TaskKind::DatabaseStep);
        if !declared {
            return Err(StandInRefused::NoDatabaseStepTask {
                task_name: task_name.to_owned(),
            });
        }
        self.stand_ins.set_database_step(task_name, body);
        Ok(())
    }

    fn check_queued(&self, task_name: &str) -> Result<(), StandInRefused> {
        let declared = self
            .definitions
            .tasks
            .iter()
            .any(|task| task.name == task_name && task.kind == TaskKind::Queued);
        match declared {
            true => Ok(()),
            false => Err(StandInRefused::NoQueuedTask {
                task_name: task_name.to_owned(),
            }),
        }
    }

    /// Runs one step of due work; answers whether a step ran. A crash at an
    /// armed point ends the step, recovers the runtime as a new worker
    /// would, and counts as a step that ran.
    ///
    /// Errors: [`StepFailure`]; what the failed step committed stays.
    pub async fn step(&self) -> Result<bool, StepFailure> {
        let mut state = self.state.lock().await;
        let code = self
            .code
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let stepper = stepping::Stepper {
            worker: &state.worker,
            stand_ins: &self.stand_ins,
            code: &code,
            environment: &self.environment,
            definitions: &self.definitions,
        };
        let outcome = crash::run_with_plan(self.crash.clone(), stepper.step()).await;
        match outcome {
            Ok(Ok(work)) => Ok(work == stepping::StepWork::Ran),
            Ok(Err(error)) => Err(StepFailure::Engine(error)),
            Err(crash) => {
                self.replace_worker(&mut state).await.map_err(|cause| {
                    StepFailure::RecoveryFailed {
                        point: crash.point,
                        cause,
                    }
                })?;
                Ok(true)
            }
        }
    }

    /// Runs due work until none is due; answers the step count.
    ///
    /// Errors: [`RunUntilIdleError::MaxStepsOutOfRange`] (nothing ran),
    /// [`RunUntilIdleError::StepLimitReached`] and
    /// [`RunUntilIdleError::Step`].
    pub async fn run_until_idle(&self, max_steps: u32) -> Result<u32, RunUntilIdleError> {
        if !(RUN_UNTIL_IDLE_STEPS_MINIMUM..=RUN_UNTIL_IDLE_STEPS_MAXIMUM).contains(&max_steps) {
            return Err(RunUntilIdleError::MaxStepsOutOfRange { max_steps });
        }
        for steps_run in 0..max_steps {
            let ran = self
                .step()
                .await
                .map_err(|cause| RunUntilIdleError::Step { steps_run, cause })?;
            if !ran {
                return Ok(steps_run);
            }
        }
        Err(RunUntilIdleError::StepLimitReached { max_steps })
    }

    /// The runtime's worker dies, as a lost host would; a new worker
    /// registers and its reaper recovers the dead one.
    ///
    /// Errors: [`StepFailure::RecoveryFailed`] is not used here; the
    /// failure of the recovery is [`StepError::Engine`].
    pub async fn lose_worker(&self) -> Result<(), StepError> {
        let mut state = self.state.lock().await;
        self.replace_worker(&mut state)
            .await
            .map_err(|cause| StepError::Engine {
                stage: "recovery of the lost worker",
                cause,
                retryable: false,
            })
    }

    /// Ends the old worker without a stop, boots a new one and runs the
    /// recovery of the dead one.
    async fn replace_worker(&self, state: &mut EngineState) -> Result<(), String> {
        let fresh = boot_worker(
            &self.plan,
            &self.url,
            &self.definitions,
            &self.queues,
            self.wake_up_crash_limit,
        )
        .await
        .map_err(|error| error.to_string())?;
        let old = std::mem::replace(&mut state.worker, fresh);
        old.abandon().await;
        recovery::recover_dead_peers(&state.worker)
            .await
            .map_err(|error| error.to_string())
    }

    /// Sends one prepared task. Fires the crash point `AfterSendCommit`
    /// after the commit, and the lost reply armed for `CallName::Send`.
    ///
    /// Errors: [`CallError`].
    pub async fn send_task(
        &self,
        item: &TaskSendItem,
        mode: SendMode,
    ) -> Result<SendTaskAnswer, CallError> {
        let call = CallName::Send;
        let mut item = item.clone();
        if item.task_run_id.is_none() {
            item.task_run_id = Some(self.id_at_test_time(call).await?);
        }
        let prepared =
            prepare_task_send(&item, &PrepareSendConfig::default()).map_err(|error| {
                CallError::Refused {
                    call,
                    cause: error.to_string(),
                }
            })?;
        let pools = self.control_pools(call)?;
        let outcome = crash::run_with_plan(self.crash.clone(), async {
            let answer = send_task(
                pools.pools().main(),
                StatementLog::Off,
                NoticeDrain::Pump(&pools),
                &prepared,
                mode,
            )
            .await
            .map_err(|error| error.to_string());
            if answer.is_ok() {
                crash_site(CrashPoint::AfterSendCommit);
            }
            answer
        })
        .await;
        self.call_answer_of(call, LostReplyForm::RepeatFindsApplied, outcome)
            .await
    }

    /// Starts one workflow. As [`TestRuntime::send_task`], for
    /// `CallName::Start`.
    ///
    /// Errors: [`CallError`].
    pub async fn start_workflow(
        &self,
        item: &WorkflowStartItem,
        mode: StartMode,
    ) -> Result<StartWorkflowAnswer, CallError> {
        let call = CallName::Start;
        let mut item = item.clone();
        if item.workflow_run_id.is_none() {
            item.workflow_run_id = Some(self.id_at_test_time(call).await?);
        }
        let prepared = prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default())
            .map_err(|error| CallError::Refused {
                call,
                cause: error.to_string(),
            })?;
        let pools = self.control_pools(call)?;
        let outcome = crash::run_with_plan(self.crash.clone(), async {
            let answer = start_workflow(
                pools.pools().main(),
                StatementLog::Off,
                NoticeDrain::Pump(&pools),
                &prepared,
                mode,
            )
            .await
            .map_err(|error| error.to_string());
            if answer.is_ok() {
                crash_site(CrashPoint::AfterSendCommit);
            }
            answer
        })
        .await;
        self.call_answer_of(call, LostReplyForm::RepeatFindsApplied, outcome)
            .await
    }

    /// A run id whose birth time is the test clock's time, so a send after a
    /// clock move passes the check of the client clock skew.
    async fn id_at_test_time(&self, call: CallName) -> Result<Uuid, CallError> {
        let refused = |cause: String| CallError::Refused { call, cause };
        let now = self
            .clock
            .now()
            .await
            .map_err(|error| refused(error.to_string()))?;
        mint_task_id_at(now.timestamp_millis()).map_err(|error| refused(error.to_string()))
    }

    fn control_pools(
        &self,
        call: CallName,
    ) -> Result<Arc<crate::broker::pools::OpenPools>, CallError> {
        self.control.pools().map_err(|error| CallError::Refused {
            call,
            cause: error.to_string(),
        })
    }

    /// The answer of a wrapped call: a crash recovers the runtime, an armed
    /// lost reply for `call` replaces the answer of a committed call.
    async fn call_answer_of<T>(
        &self,
        call: CallName,
        form: LostReplyForm,
        outcome: Result<Result<T, String>, CrashUnwind>,
    ) -> Result<T, CallError> {
        match outcome {
            Err(crash) => {
                let mut state = self.state.lock().await;
                self.replace_worker(&mut state)
                    .await
                    .map_err(|cause| CallError::RecoveryFailed { call, cause })?;
                Err(CallError::Crashed {
                    call,
                    point: crash.point,
                })
            }
            Ok(Err(cause)) => Err(CallError::Refused { call, cause }),
            Ok(Ok(answer)) => match (self.take_lost_reply(call), form) {
                (true, LostReplyForm::RepeatFindsApplied) => {
                    Err(CallError::OutcomeUnknown { call })
                }
                (true, LostReplyForm::CallAgain) => {
                    Err(CallError::OutcomeUnknownCallAgain { call })
                }
                (false, LostReplyForm::RepeatFindsApplied | LostReplyForm::CallAgain) => Ok(answer),
            },
        }
    }

    /// Disarms the lost reply when it is armed for `call`; true when it was.
    fn take_lost_reply(&self, call: CallName) -> bool {
        let mut armed = self
            .lost_reply
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match *armed == Some(call) {
            true => {
                *armed = None;
                true
            }
            false => false,
        }
    }

    /// Runs the durable function code of this runtime over the recorded
    /// journals of the live runs, with no side effect.
    ///
    /// Errors: [`replay_test::ReplayTestError`].
    pub async fn replay_test(
        &self,
        max_runs: u32,
    ) -> Result<replay_test::ReplayReport, replay_test::ReplayTestError> {
        let code = self
            .code
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        replay_test::replay_test(&self.url, &code, &self.definitions, max_runs).await
    }

    /// A deploy: from now on the runtime runs `code`. The live runs keep
    /// their journals; the next wake-up of each replays them with `code`.
    pub fn deploy(&self, code: WorkflowCode) {
        *self.code.lock().unwrap_or_else(PoisonError::into_inner) = code;
    }

    /// Stops the worker, closes the pools and drops the schema `horsies`;
    /// the database is left clean.
    ///
    /// Errors: [`TestRuntimeError::Install`] names a failed drop; the schema
    /// stays, marked, and the next runtime on the database drops it.
    pub async fn close(self) -> Result<(), TestRuntimeError> {
        let TestRuntime {
            plan,
            control,
            state,
            _guard,
            ..
        } = self;
        state.into_inner().worker.stop().await;
        let _closed = control.close().await;
        let direct = DirectConnection::open(&plan)
            .await
            .map_err(TestRuntimeError::Connection)?;
        direct
            .client()
            .batch_execute(&format!("DROP SCHEMA {HORSIES_SCHEMA} CASCADE"))
            .await
            .map_err(|error| TestRuntimeError::Install(format!("drop of the schema: {error}")))
    }
}

/// The queues of `definitions`: its own, or the one `default` queue.
fn queues_of(definitions: &TestDefinitions) -> Vec<QueueDeclaration> {
    match definitions.queues.is_empty() {
        true => vec![QueueDeclaration {
            name: "default".to_owned(),
            priority: 50,
            permit_limit: None,
            stripe_count: None,
        }],
        false => definitions.queues.clone(),
    }
}

/// Checks that every queued task and every durable function version has a
/// body. Pure.
fn check_bodies(definitions: &TestDefinitions) -> Result<(), TestRuntimeError> {
    let stand_ins = definitions.stand_ins.task_names();
    for task in &definitions.app.tasks {
        let has_body = stand_ins.iter().any(|name| name == &task.name);
        if task.kind == TaskKind::Queued && !has_body {
            return Err(TestRuntimeError::TaskBodyMissing {
                task_name: task.name.clone(),
            });
        }
    }
    for declared in &definitions.app.workflow_versions {
        let form = definitions
            .app
            .workflows
            .iter()
            .find(|workflow| workflow.name == declared.workflow_name)
            .map(|workflow| workflow.form);
        let missing = form == Some(WorkflowForm::DurableFunction)
            && definitions
                .code
                .durable_body(&declared.workflow_name, declared.version)
                .is_none();
        if missing {
            return Err(TestRuntimeError::WorkflowBodyMissing {
                name: declared.workflow_name.clone(),
                version: declared.version,
            });
        }
    }
    Ok(())
}

/// Decides the fate of the schema, installs a fresh test schema with the
/// clock, and opens the control pools.
async fn install_test_schema(
    url: &str,
    plan: &ConnectPlan,
) -> Result<CoreHandle, TestRuntimeError> {
    let direct = DirectConnection::open(plan)
        .await
        .map_err(TestRuntimeError::Connection)?;
    match read_schema_state(&direct)
        .await
        .map_err(TestRuntimeError::Guard)?
    {
        SchemaState::ProductionSchema => {
            return Err(TestRuntimeError::DatabaseIsProduction(
                GuardRefusal::IsProduction,
            ))
        }
        SchemaState::TestSchema => {
            direct
                .client()
                .batch_execute(&format!("DROP SCHEMA {HORSIES_SCHEMA} CASCADE"))
                .await
                .map_err(|error| {
                    TestRuntimeError::Install(format!("drop of the leftover: {error}"))
                })?;
        }
        SchemaState::Absent | SchemaState::Empty => {}
    }
    mark_test_schema(&direct).await?;
    let control = CoreHandle::open(
        &PostgresConfig::from_database_url(url),
        PoolProfile::Producer,
        LoopWork::NoLoops,
    )
    .map_err(|error| TestRuntimeError::Install(error.to_string()))?;
    let pools = control
        .pools()
        .map_err(|error| TestRuntimeError::Install(error.to_string()))?;
    install_schema_on(
        pools.pools().session_work(),
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .map_err(|error| TestRuntimeError::Install(error.to_string()))?;
    direct
        .client()
        .batch_execute(INSTALL_TEST_CLOCK_SQL)
        .await
        .map_err(|error| TestRuntimeError::ClockInstall(error.to_string()))?;
    Ok(control)
}

/// Creates the schema `horsies` when it is absent and sets its marker
/// comment, in one statement batch (one transaction): the install that
/// follows applies the chain into this empty schema, so no crash leaves an
/// installed schema without the marker.
async fn mark_test_schema(direct: &DirectConnection) -> Result<(), TestRuntimeError> {
    let batch = format!(
        "CREATE SCHEMA IF NOT EXISTS {HORSIES_SCHEMA}; \
         COMMENT ON SCHEMA {HORSIES_SCHEMA} IS '{TEST_SCHEMA_MARKER}'"
    );
    direct
        .client()
        .batch_execute(&batch)
        .await
        .map_err(|error| TestRuntimeError::Install(format!("the marker of the schema: {error}")))
}

async fn boot_worker(
    plan: &ConnectPlan,
    url: &str,
    definitions: &AppDefinitions,
    queues: &[QueueDeclaration],
    wake_up_crash_limit: i16,
) -> Result<Worker, TestRuntimeError> {
    Worker::boot(&BootInputs {
        plan,
        url,
        definitions,
        queues,
        wake_up_crash_limit,
    })
    .await
    .map_err(TestRuntimeError::Boot)
}

#[cfg(test)]
mod crash_tests;
#[cfg(test)]
mod replay_tests;
#[cfg(test)]
mod tests;
