//! The test runtime: the production engine on a real PostgreSQL test
//! database, in this process.
//!
//! A runtime fakes only the clock (every statement reads time through the
//! database's `perennial_now()`, which the test moves) and the faults that a
//! test injects: a crash point, a lost reply, a lost worker. It claims,
//! begins and ends every attempt and every wake-up through the production
//! coordinator, claim passes, end path and workflow engines
//! ([`engine::Worker`]). The body of an attempt runs on the seat of a child, by
//! the code of the child host; the child lives in this process, on a tokio
//! runtime of its own ([`attempts`]). A timeout and a grace pass in real time.
//!
//! - `TestRuntime::app` is a full client ([`ClientCore`]) on the same
//!   database. Every call of it passes the one fault seam of `dispatch`, so
//!   every call can lose its reply or crash ([`faults`]).
//! - A task runs the body that the app registers. [`TestRuntime::with_body`]
//!   replaces it with a stand-in ([`bodies`]).
//! - One runtime for each database ([`guard`]): a second runtime on the
//!   same database is refused ([`TestRuntimeError::DatabaseInUse`]).
//! - A database that holds a production schema is refused
//!   ([`TestRuntimeError::DatabaseIsProduction`]); a leftover test schema
//!   (the marker comment of the schema) that no runtime holds is dropped.
//! - The schema is installed with the family of the client.
//! - [`TestRuntime::close`] drops the schema `perennial`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod attempts;
pub mod bodies;
mod clock;
mod connection;

mod day_ranges;
mod engine;
#[cfg(test)]
mod failed_step_tests;
mod faults;

#[cfg(test)]
mod feed_tests;
mod guard;
mod recovery;
#[cfg(test)]
mod retention_tests;
#[cfg(test)]
mod schedule_tests;
mod stepping;

use std::collections::BTreeMap;
use std::future::{Future, IntoFuture};
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};

pub use bodies::{
    AsyncStandIn, AttemptView, BlockingStandIn, DatabaseStepStandIn, StandInFailure, StandInResult,
    StandIns,
};
use clock::TEST_SCHEMA_MARKER;
pub use clock::{ClockError, TestClock};
pub(crate) use perennial_core_model::core::crash_points::{
    crash_site, current_crash_plan, is_crash_payload, with_crash_plan,
};
pub use perennial_core_model::core::crash_points::{CrashPlan, CrashPoint, CrashUnwind};
use perennial_core_operations::operations::CallName;
use perennial_core_store::broker::test_clock::INSTALL_TEST_CLOCK_SQL;
pub use stepping::StepError;

use bodies::{overridable_task, OverridableDatabaseStep};
pub use connection::ConnectionRefused;
use connection::{plan_of, DirectConnection};
pub use engine::WorkerBootRefused;
use engine::{BootInputs, Worker};
use faults::{
    BootFacts, EngineState, LostReplyReach, LostReplyTable, RuntimeShared, LOST_REPLY_NOT_ARMABLE,
};
pub use guard::GuardRefusal;
use guard::{hold_database, read_schema_state, DatabaseGuard, SchemaState};
pub use perennial_core_model::core::faults_not_met::{FaultNotMet, FaultsNotMet};

use crate::check::{
    check_client, BuiltBlueprint, CheckProblem, CheckedClient, ClientInputs, DeclaredDefinitions,
    DurableBodyScan, InvalidConfig, RecordUnionDeclaration,
};
use crate::client::SchedulerSettings;
use crate::client::{
    CallForm, ClientConfigData, ClientCore, FaultSeam, IdClock, LogFormat, MetricsEndpoint,
    OtlpEndpoint, SendsAndStarts, TelemetrySettings, WorkerChoice,
};
use crate::live_check::replay_test::{ReplayReport, ReplayTest};
use perennial_core_db::db::{ConnectPlan, LoopWork, PERENNIAL_SCHEMA};
use perennial_core_durable::host::{
    AppCode, AppCodeParts, DatabaseStepBody, StoredValueOwner, StoredValueTypeCheck, WorkflowCode,
    WorkflowCodeKey,
};
use perennial_core_model::core::child_start::ChildStartHook;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::config::queue::DEFAULT_QUEUE_PRIORITY;
use perennial_core_model::core::config::recovery::{
    WAKE_UP_CRASH_LIMIT_MAX, WAKE_UP_CRASH_LIMIT_MIN,
};
use perennial_core_model::core::declarations::{AppCodec, AppDefinitions};
use perennial_core_model::core::declarations::{QueueDeclaration, TaskKind, WorkflowForm};
use perennial_core_model::core::PostgresConfig;
use perennial_core_model::own_frame::EntryFuture;
use perennial_core_model::refusal::{Refusal, RegisteredName};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::migrations::SchemaInstallError;
use perennial_core_store::broker::migrations::{install_schema_on, InstallLockPlan};
use perennial_core_store::broker::pools::{CoreHandle, PoolProfile, PoolSettingsError};

/// The wake-up crash limit of a test runtime that does not set one: a test
/// value, not a production default.
pub const DEFAULT_WAKE_UP_CRASH_LIMIT: u32 = 3;

/// The fewest steps that `run_until_idle` takes.
pub const RUN_UNTIL_IDLE_ITEMS_MINIMUM: u32 = 1;

/// The most steps that `run_until_idle` takes: a bound on the test's
/// own loop, which the runtime guards so a test that never goes idle ends.
pub const RUN_UNTIL_IDLE_ITEMS_MAXIMUM: u32 = 1_000_000;

/// What `TestRuntime::create` takes: the inputs of a client, with the code
/// of the app as its parts (the runtime wraps the bodies of the database
/// steps so that a test can replace them). The in-process worker serves the
/// queues of `definitions` (none: one queue `default` at
/// [`DEFAULT_QUEUE_PRIORITY`]).
pub struct TestRuntimeInputs {
    pub family: ClientFamily,
    /// The definitions as the client declares them.
    pub definitions: DeclaredDefinitions,
    pub code: AppCodeParts,
    /// The problems of the checks that only the host can run.
    pub host_problems: Vec<crate::check::ClientCheckProblem>,
    pub blueprints: Vec<BuiltBlueprint>,
    pub body_scans: Vec<DurableBodyScan>,
    pub record_unions: Vec<RecordUnionDeclaration>,
}

impl TestRuntimeInputs {
    /// The inputs of the client family `family` with `definitions` and
    /// `code`, the default queue and no host check.
    pub fn new(family: ClientFamily, definitions: DeclaredDefinitions, code: AppCodeParts) -> Self {
        Self {
            family,
            definitions,
            code,
            host_problems: Vec::new(),
            blueprints: Vec::new(),
            body_scans: Vec::new(),
            record_unions: Vec::new(),
        }
    }
}

/// What `TestRuntime::create` can give instead of a runtime. Each variant
/// names its step; nothing but what the step names was changed.
#[derive(Debug, thiserror::Error)]
pub enum TestRuntimeError {
    /// The static check of the definitions or the inputs found problems.
    /// Nothing was changed.
    #[error("the definitions did not pass the check: {} problems", .0.problems.problems().len())]
    InvalidConfig(InvalidConfig),
    /// The database holds a production schema. Nothing was changed.
    #[error("TEST_DATABASE_IS_PRODUCTION: {0}")]
    DatabaseIsProduction(GuardRefusal),
    /// Another live runtime holds the database. Nothing was changed.
    #[error("TEST_DATABASE_IN_USE: {0}")]
    DatabaseInUse(GuardRefusal),
    /// The URL or the connection was refused.
    #[error("{0}")]
    Connection(ConnectionRefused),
    /// A step of the guard failed.
    #[error("{0}")]
    Guard(GuardRefusal),
    /// The install of the schema failed; the schema may be part installed.
    #[error("the install of the test schema failed: {0}")]
    SchemaInstall(SchemaInstallError),
    /// A statement of the schema work failed at `step` (the marker, the drop
    /// of a leftover, the install of the clock, the drop at close).
    #[error("the test schema work failed at {step}: {error}")]
    Server {
        step: &'static str,
        error: tokio_postgres::Error,
    },
    /// The control pools did not open.
    #[error("the control pools of the test runtime did not open: {0}")]
    Pools(PoolSettingsError),
    /// The in-process worker did not boot.
    #[error("{0}")]
    Boot(WorkerBootRefused),
    /// A declared durable function version has no body.
    #[error("the durable function `{name}` version {version} has no body")]
    WorkflowBodyMissing { name: String, version: i16 },
    /// The wake-up crash limit is outside `1..=1000`
    /// ([`WAKE_UP_CRASH_LIMIT_MIN`]..=[`WAKE_UP_CRASH_LIMIT_MAX`]).
    #[error("the wake-up crash limit {limit} is outside 1..=1000")]
    WakeUpCrashLimitOutOfRange { limit: u32 },
}

/// Why `run_until_idle` gave no step count.
#[derive(Debug, thiserror::Error)]
pub enum RunUntilIdleError {
    /// `max_items` is outside `1..=1,000,000`. Nothing ran.
    #[error("max_items {max_items} is outside {RUN_UNTIL_IDLE_ITEMS_MINIMUM}..={RUN_UNTIL_IDLE_ITEMS_MAXIMUM}")]
    MaxItemsOutOfRange { max_items: u32 },
    /// `max_items` items ran and the last one still did work.
    #[error("{max_items} items ran and work was still due")]
    ItemLimitReached { max_items: u32 },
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

/// The creation of a test runtime: `TestRuntime::create(inputs, url).await`.
pub struct CreateTestRuntime {
    inputs: TestRuntimeInputs,
    url: String,
    wake_up_crash_limit: u32,
    give_up_after: crate::client::GiveUpAfter,
}

impl CreateTestRuntime {
    /// Sets the wake-up crash limit of the in-process worker (`1..=1000`, the
    /// bound of the workflow policy of a worker).
    pub fn wake_up_crash_limit(mut self, limit: u32) -> CreateTestRuntime {
        self.wake_up_crash_limit = limit;
        self
    }

    /// Sets the `give_up_after` of the runtime's client. Default:
    /// [`GiveUpAfter::default`](crate::client::GiveUpAfter::default).
    pub fn give_up_after(mut self, bound: crate::client::GiveUpAfter) -> CreateTestRuntime {
        self.give_up_after = bound;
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

/// The parts of the code of an app that a deploy keeps: everything but the
/// workflow code.
struct CodeKit {
    tasks: perennial_core_model::core::TaskRegistry,
    database_steps: BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>>,
    value_types: BTreeMap<StoredValueOwner, Arc<dyn StoredValueTypeCheck>>,
    codec: AppCodec,
}

impl CodeKit {
    /// The kit of `parts`.
    fn of(parts: &AppCodeParts) -> Self {
        Self {
            tasks: parts.tasks.clone(),
            database_steps: parts.database_steps.clone(),
            value_types: parts.value_types.clone(),
            codec: parts.codec.clone(),
        }
    }

    /// The code of the app with `workflows`. The runtime runs no start hook:
    /// there is no child process.
    fn code_with(&self, workflows: WorkflowCode) -> Arc<AppCode> {
        Arc::new(AppCode::new(AppCodeParts {
            tasks: self.tasks.clone(),
            database_steps: self.database_steps.clone(),
            workflows,
            value_types: self.value_types.clone(),
            child_start: ChildStartHook::NoHook,
            codec: self.codec.clone(),
        }))
    }
}

/// A test runtime. [`TestRuntime::close`] drops its schema.
pub struct TestRuntime {
    url: String,
    plan: Arc<ConnectPlan>,
    /// The runtime lock of the database, held while the runtime lives.
    _guard: DatabaseGuard,
    /// The pools of the clock; they outlive every worker.
    control: CoreHandle,
    clock: TestClock,
    app: Arc<ClientCore>,
    shared: Arc<RuntimeShared>,
    stand_ins: StandIns,
    kit: CodeKit,
    /// The code that the in-process worker runs now: the code of the app,
    /// or the code of the last [`TestRuntime::deploy`].
    code: Mutex<Arc<AppCode>>,
    definitions: Arc<AppDefinitions>,
}

/// The configuration of a test runtime's client on `url`: no worker, no
/// scheduler and no app database.
fn client_config_of(
    url: &str,
    codec: AppCodec,
    give_up_after: crate::client::GiveUpAfter,
) -> ClientConfigData {
    ClientConfigData {
        database: crate::client::DatabaseSettings::with_defaults(
            perennial_core_model::manifest::core_database_url(url),
        ),
        app_databases: BTreeMap::new(),
        worker: WorkerChoice::NoWorker,
        scheduler: SchedulerSettings::NoScheduler,
        telemetry: TelemetrySettings {
            logs: LogFormat::Text,
            metrics: MetricsEndpoint::NoMetricsEndpoint,
            otlp_trace: OtlpEndpoint::Off,
        },
        codec,
        sends_and_starts: SendsAndStarts::Allowed,
        process_exit: perennial_core_model::process_exit::ProcessExit::default(),
        give_up_after,
        sites: crate::client::ConfigSites::not_captured(),
    }
}

/// Wraps the body of each database step of the definitions, so that a
/// stand-in of the test comes first.
fn wrap_database_steps(
    parts: &mut AppCodeParts,
    definitions: &DeclaredDefinitions,
    stand_ins: &StandIns,
) {
    for task in &definitions.tasks {
        if task.kind() != TaskKind::DatabaseStep {
            continue;
        }
        let Ok(name) = RegisteredName::new(task.name.clone()) else {
            continue;
        };
        let registered = parts.database_steps.remove(&name);
        let wrapped = OverridableDatabaseStep::new(&task.name, registered, stand_ins.clone());
        parts.database_steps.insert(name, Arc::new(wrapped));
    }
}

/// Wraps the body of each task of `parts`, so that a stand-in of the test
/// comes first where a queued attempt or an inline step runs the task.
fn wrap_tasks(parts: &mut AppCodeParts, stand_ins: &StandIns) {
    let mut wrapped = perennial_core_model::core::TaskRegistry::new();
    for (name, registered) in parts.tasks.iter() {
        let body = overridable_task(name, registered, stand_ins);
        if let Err(refused) = wrapped.register(name, body) {
            unreachable!("a registry holds each name once: {refused}");
        }
    }
    parts.tasks = wrapped;
}

impl TestRuntime {
    /// Makes a fresh Perennial schema in the test database at `url` and
    /// registers the definitions of `inputs`. Refuses inputs that do not pass
    /// the check, a database that holds a production schema and a database
    /// that another live runtime holds.
    pub fn create(inputs: TestRuntimeInputs, url: &str) -> CreateTestRuntime {
        CreateTestRuntime {
            inputs,
            url: url.to_owned(),
            wake_up_crash_limit: DEFAULT_WAKE_UP_CRASH_LIMIT,
            give_up_after: crate::client::GiveUpAfter::default(),
        }
    }

    async fn build(request: CreateTestRuntime) -> Result<TestRuntime, TestRuntimeError> {
        let CreateTestRuntime {
            inputs,
            url,
            wake_up_crash_limit,
            give_up_after,
        } = request;
        let limit = i16::try_from(wake_up_crash_limit)
            .ok()
            .filter(|_| {
                (WAKE_UP_CRASH_LIMIT_MIN..=WAKE_UP_CRASH_LIMIT_MAX).contains(&wake_up_crash_limit)
            })
            .ok_or(TestRuntimeError::WakeUpCrashLimitOutOfRange {
                limit: wake_up_crash_limit,
            })?;
        let stand_ins = StandIns::new();
        let checked_inputs = checked_inputs_of(inputs, &url, &stand_ins, give_up_after)?;
        let CheckedInputs {
            checked,
            kit,
            workflows,
        } = checked_inputs;
        let queues = queues_of(checked.definitions().queues.clone());
        check_bodies(checked.definitions(), &workflows)?;
        let plan = Arc::new(plan_of(&url).map_err(TestRuntimeError::Connection)?);
        let guard = hold(&plan).await?;
        let control = install_test_schema(&url, &plan, checked.family()).await?;
        let pool = control
            .pools()
            .map_err(TestRuntimeError::Pools)?
            .pools()
            .main_shared();
        let definitions = Arc::clone(checked.definitions());
        let codec = coordinator_codec_of(&kit.codec);
        let worker = boot_worker(&plan, &url, &definitions, &queues, limit, codec.clone()).await?;
        let shared = Arc::new(RuntimeShared {
            crash: CrashPlan::new(),
            lost_replies: LostReplyTable::default(),
            engine: tokio::sync::Mutex::new(EngineState { worker }),
            boot: BootFacts {
                family: checked.family(),
                plan: Arc::clone(&plan),
                url: url.clone(),
                definitions: Arc::clone(&definitions),
                queues,
                wake_up_crash_limit: limit,
                codec,
            },
        });
        let hooks: Arc<dyn crate::client::TestFaultHooks> = Arc::clone(&shared) as _;
        let app = Arc::new(ClientCore::create_with(
            checked,
            FaultSeam::TestRuntime(hooks),
            IdClock::DatabaseClock,
        ));
        let current = kit.code_with(workflows);
        Ok(TestRuntime {
            url,
            plan,
            _guard: guard,
            control,
            clock: TestClock::on(pool),
            app,
            shared,
            stand_ins,
            kit,
            code: Mutex::new(current),
            definitions,
        })
    }

    /// The client of the app on the database of this runtime. Every call of
    /// it can lose its reply or crash.
    pub fn app(&self) -> &ClientCore {
        &self.app
    }

    /// A shared handle to the client of the app on the database of this runtime.
    pub fn app_arc(&self) -> Arc<ClientCore> {
        Arc::clone(&self.app)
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
    pub async fn registered_ids(&self) -> perennial_core_store::broker::registries::RegisteredIds {
        self.shared.engine.lock().await.worker.ids.clone()
    }

    /// The next engine pass that reaches `point` dies there; the runtime
    /// then recovers as a new worker would. `AfterSendCommit` fires in the
    /// next call of the app that sends or starts runs.
    pub fn crash_at(&self, point: CrashPoint) {
        self.shared.crash.arm(point);
    }

    /// The point that is still armed: `None` once a pass reached it.
    pub fn crash_armed(&self) -> Option<CrashPoint> {
        self.shared.crash.armed()
    }

    /// The next call of this name commits and then loses its reply once. Each
    /// arm stands for one call: armed twice, the next two calls of this name
    /// lose a reply.
    /// The in-call repair of the app judges the lost reply as it judges a
    /// real one: a write is repeated (or called again, with a key), a read
    /// is retried, and the app sees the success. A call that no repair
    /// covers (a call in the caller's transaction, a call of an attempt)
    /// answers its lost reply form: `OutcomeUnknown` for a call that a
    /// repeat repairs, `OutcomeUnknownCallAgain` for a call that is safe to
    /// call again, `OutcomeUnknownReadsTheState` for a command, a schedule
    /// create and a schedule fire, the answer of a lost read for a read, and
    /// `CallerTransactionFailed` for a call in the caller's transaction.
    ///
    /// A defect, not a refusal: `LostReplyNotArmable` for the calls `PARSE`,
    /// `TEST_RUNTIME` and `SERVE`, which run under no fault seam. Nothing is
    /// armed then.
    pub fn lose_next_reply(&self, call: CallName) {
        self.arm_lost_reply(call, LostReplyReach::NextReply);
    }

    /// The next call of this name loses the reply of every try until its
    /// `give_up_after` passes: the app sees the Maybe outcome (`OutcomeUnknown`
    /// for a write, the transient fault for a read). The arm ends with the
    /// call.
    ///
    /// A defect, not a refusal: as [`TestRuntime::lose_next_reply`].
    pub fn lose_reply_until_give_up(&self, call: CallName) {
        self.arm_lost_reply(call, LostReplyReach::UntilGiveUp);
    }

    fn arm_lost_reply(&self, call: CallName, reach: LostReplyReach) {
        if LOST_REPLY_NOT_ARMABLE.contains(&call) {
            perennial_core_model::refusal::PerennialDefect {
                subject: perennial_core_model::refusal::DefectSubject::Call(call),
                cause: perennial_core_model::refusal::DefectCause::LostReplyNotArmable,
            }
            .raise();
        }
        self.shared.lost_replies.arm(call, reach);
    }

    /// The call of the first lost reply that is still armed: `None` once the calls
    /// used each arm.
    pub fn lost_reply_armed(&self) -> Option<CallName> {
        self.shared.lost_replies.armed()
    }

    /// The faults that the test armed and that did not happen: the point that
    /// is still armed, each armed call whose reply was not lost, and each
    /// crash point that another one replaced before it happened. A client reads it at the end
    /// of the test; `None` when each armed fault happened.
    pub fn faults_not_met(&self) -> Option<FaultsNotMet> {
        self.shared.faults_not_met()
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
            .any(|task| task.name == task_name && task.kind() == TaskKind::DatabaseStep);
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
            .any(|task| task.name == task_name && task.kind() == TaskKind::Queued);
        match declared {
            true => Ok(()),
            false => Err(StandInRefused::NoQueuedTask {
                task_name: task_name.to_owned(),
            }),
        }
    }

    /// The control pools of the runtime, for a test that runs a pass of its own.
    #[cfg(test)]
    pub(crate) fn control_pools(
        &self,
    ) -> Result<Arc<perennial_core_store::broker::pools::OpenPools>, PoolSettingsError> {
        self.control.pools()
    }

    /// The code that the worker runs now.
    fn current_code(&self) -> Arc<AppCode> {
        Arc::clone(&self.code.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Runs one step of due work; answers whether a step ran. A crash at an
    /// armed point ends the step, recovers the runtime as a new worker
    /// would, and counts as a step that ran.
    ///
    /// Errors: [`StepFailure`]; what the failed step committed stays.
    pub async fn step(&self) -> Result<bool, StepFailure> {
        let mut state = self.shared.engine.lock().await;
        let code = self.current_code();
        let stepper = stepping::Stepper {
            worker: &state.worker,
            code: &code,
            shared: &self.shared,
            app_facts: self.app.attempt_app_facts(),
        };
        let outcome = perennial_core_model::core::crash_points::run_with_plan(
            self.shared.crash.clone(),
            stepper.step(),
        )
        .await;
        match outcome {
            Ok(Ok(work)) => Ok(work == stepping::StepWork::Ran),
            Ok(Err(error)) => Err(StepFailure::Engine(error)),
            Err(crash) => {
                Box::pin(self.shared.replace_worker(&mut state))
                    .await
                    .map_err(|cause| StepFailure::RecoveryFailed {
                        point: crash.point,
                        cause,
                    })?;
                Ok(true)
            }
        }
    }

    /// Runs due work until none is due; answers the step count.
    ///
    /// Errors: [`RunUntilIdleError::MaxItemsOutOfRange`] (nothing ran),
    /// [`RunUntilIdleError::ItemLimitReached`] and
    /// [`RunUntilIdleError::Step`].
    pub async fn run_until_idle(&self, max_items: u32) -> Result<u32, RunUntilIdleError> {
        if !(RUN_UNTIL_IDLE_ITEMS_MINIMUM..=RUN_UNTIL_IDLE_ITEMS_MAXIMUM).contains(&max_items) {
            return Err(RunUntilIdleError::MaxItemsOutOfRange { max_items });
        }
        for steps_run in 0..max_items {
            let ran = Box::pin(self.step())
                .await
                .map_err(|cause| RunUntilIdleError::Step { steps_run, cause })?;
            if !ran {
                return Ok(steps_run);
            }
        }
        Err(RunUntilIdleError::ItemLimitReached { max_items })
    }

    /// The runtime's worker dies, as a lost host would; a new worker
    /// registers and its reaper recovers the dead one.
    ///
    /// Errors: [`StepError::Engine`] names a failed recovery.
    pub async fn lose_worker(&self) -> Result<(), StepError> {
        let mut state = self.shared.engine.lock().await;
        Box::pin(self.shared.replace_worker(&mut state))
            .await
            .map_err(|cause| StepError::Engine {
                stage: "recovery of the lost worker",
                cause,
                retryable: false,
            })
    }

    /// Runs the durable function code of this runtime over the recorded
    /// journals of the live runs, with no side effect: the operation
    /// `ReplayTest` of the app, over the code that the runtime runs now.
    ///
    /// Errors: the refusal of the call.
    pub fn replay_test(&self, max_runs: u32) -> EntryFuture<'_, Result<ReplayReport, Refusal>> {
        Box::pin(self.replay_live_runs(max_runs))
    }

    /// The body of [`Self::replay_test`].
    async fn replay_live_runs(&self, max_runs: u32) -> Result<ReplayReport, Refusal> {
        let operation = ReplayTest::new(
            self.current_code(),
            Arc::clone(&self.shared.boot.definitions),
            max_runs,
        );
        self.app.run(operation, CallForm::Async).await
    }

    /// A deploy: from now on the runtime runs `workflows`. The live runs
    /// keep their journals; the next wake-up of each replays them with the
    /// new code. The client of the app keeps the code of its creation.
    pub fn deploy(&self, workflows: WorkflowCode) {
        let code = self.kit.code_with(workflows);
        let earlier = std::mem::replace(
            &mut *self.code.lock().unwrap_or_else(PoisonError::into_inner),
            code,
        );
        // The lock is free here. The drop of a body can run code of its host,
        // which can call this runtime again or wait for a thread that does.
        drop(earlier);
    }

    /// Closes the client, stops the worker, closes the pools and drops the
    /// schema `perennial`; the database is left clean.
    ///
    /// Errors: [`TestRuntimeError::Server`] names a failed drop; the schema
    /// stays, marked, and the next runtime on the database drops it.
    pub fn close(self) -> EntryFuture<'static, Result<(), TestRuntimeError>> {
        Box::pin(self.close_and_drop_the_schema())
    }

    /// The body of [`Self::close`].
    async fn close_and_drop_the_schema(self) -> Result<(), TestRuntimeError> {
        let TestRuntime {
            plan,
            control,
            app,
            shared,
            _guard,
            ..
        } = self;
        let _closed = app.close().await;
        shared.engine.lock().await.worker.stop().await;
        let _closed = control.close().await;
        let direct = DirectConnection::open(&plan)
            .await
            .map_err(TestRuntimeError::Connection)?;
        direct
            .client()
            .batch_execute(&format!("DROP SCHEMA {PERENNIAL_SCHEMA} CASCADE"))
            .await
            .map_err(|error| TestRuntimeError::Server {
                step: "the drop of the schema at close",
                error,
            })
    }
}

/// Takes the runtime lock of the database of `plan`.
///
/// Errors: [`TestRuntimeError::DatabaseInUse`] when another runtime holds it,
/// else [`TestRuntimeError::Guard`].
async fn hold(plan: &ConnectPlan) -> Result<DatabaseGuard, TestRuntimeError> {
    hold_database(plan).await.map_err(|refusal| match refusal {
        GuardRefusal::InUse => TestRuntimeError::DatabaseInUse(refusal),
        GuardRefusal::IsProduction
        | GuardRefusal::LockNotTaken(_)
        | GuardRefusal::StateNotRead(_)
        | GuardRefusal::StateMalformed { .. } => TestRuntimeError::Guard(refusal),
    })
}

/// The inputs of a runtime after the check.
struct CheckedInputs {
    checked: CheckedClient,
    kit: CodeKit,
    /// The workflow code of the inputs: what the in-process worker runs first.
    workflows: WorkflowCode,
}

/// Wraps the task bodies and the database step bodies of `inputs`, checks them
/// as the inputs of a client on `url`, and keeps the parts that a deploy needs.
///
/// Errors: [`TestRuntimeError::InvalidConfig`] with the problems of the check.
fn checked_inputs_of(
    inputs: TestRuntimeInputs,
    url: &str,
    stand_ins: &StandIns,
    give_up_after: crate::client::GiveUpAfter,
) -> Result<CheckedInputs, TestRuntimeError> {
    let TestRuntimeInputs {
        family,
        definitions,
        mut code,
        host_problems,
        blueprints,
        body_scans,
        record_unions,
    } = inputs;
    wrap_database_steps(&mut code, &definitions, stand_ins);
    wrap_tasks(&mut code, stand_ins);
    let kit = CodeKit::of(&code);
    let workflows = code.workflows.clone();
    let checked = check_client(ClientInputs {
        family,
        config: client_config_of(url, code.codec.clone(), give_up_after),
        definitions,
        code: AppCode::new(code),
        host_problems,
        blueprints,
        body_scans,
        record_unions,
    })
    .map_err(TestRuntimeError::InvalidConfig)?;
    Ok(CheckedInputs {
        checked,
        kit,
        workflows,
    })
}

/// The queues of a runtime: `queues`, or the one `default` queue.
fn queues_of(queues: Vec<QueueDeclaration>) -> Vec<QueueDeclaration> {
    match queues.is_empty() {
        true => vec![QueueDeclaration {
            name: "default".to_owned(),
            priority: i16::try_from(DEFAULT_QUEUE_PRIORITY)
                .expect("the default queue priority is within 1 to 100"),
            permit_limit: None,
            stripe_count: None,
        }],
        false => queues,
    }
}

/// Checks that every durable function version has a body. Pure.
///
/// Runs after the check of the inputs: a program that the check refuses (a
/// workflow name under two forms, a version with no implementation) gets the
/// refusal of the check, as `check` gives it. After a passed check a missing
/// body is a defect of the client.
fn check_bodies(
    definitions: &AppDefinitions,
    workflows: &WorkflowCode,
) -> Result<(), TestRuntimeError> {
    for declared in &definitions.workflow_versions {
        let form = definitions
            .workflows
            .iter()
            .find(|workflow| workflow.name == declared.workflow_name)
            .map(|workflow| workflow.form);
        let has_body = match (
            RegisteredName::new(declared.workflow_name.clone()),
            perennial_core_model::core::workflow::WorkflowVersionNumber::new(declared.version),
        ) {
            (Ok(name), Ok(version)) => workflows
                .durable_body(&WorkflowCodeKey { name, version })
                .is_some(),
            (Err(_), _) | (_, Err(_)) => false,
        };
        if form == Some(WorkflowForm::DurableFunction) && !has_body {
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
    family: ClientFamily,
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
                .batch_execute(&format!("DROP SCHEMA {PERENNIAL_SCHEMA} CASCADE"))
                .await
                .map_err(|error| TestRuntimeError::Server {
                    step: "the drop of a leftover schema",
                    error,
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
    .map_err(TestRuntimeError::Pools)?;
    let pools = control.pools().map_err(TestRuntimeError::Pools)?;
    install_schema_on(
        pools.pools().session_work(),
        family,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .map_err(TestRuntimeError::SchemaInstall)?;
    direct
        .client()
        .batch_execute(INSTALL_TEST_CLOCK_SQL)
        .await
        .map_err(|error| TestRuntimeError::Server {
            step: "the install of the test clock",
            error,
        })?;
    Ok(control)
}

/// Creates the schema `perennial` when it is absent and sets its marker
/// comment, in one statement batch (one transaction): the install that
/// follows applies the chain into this empty schema, so no crash leaves an
/// installed schema without the marker.
async fn mark_test_schema(direct: &DirectConnection) -> Result<(), TestRuntimeError> {
    let batch = format!(
        "CREATE SCHEMA IF NOT EXISTS {PERENNIAL_SCHEMA}; \
         COMMENT ON SCHEMA {PERENNIAL_SCHEMA} IS '{TEST_SCHEMA_MARKER}'"
    );
    direct
        .client()
        .batch_execute(&batch)
        .await
        .map_err(|error| TestRuntimeError::Server {
            step: "the marker of the schema",
            error,
        })
}

/// The codec that the claim of the in-process worker decodes the inputs
/// with: the codec of the app, or none for plain values. Pure.
fn coordinator_codec_of(
    codec: &AppCodec,
) -> Option<Arc<dyn perennial_core_model::core::value_codec::ValueCodec>> {
    match codec {
        AppCodec::PlainValues => None,
        AppCodec::Codec(codec) => Some(Arc::clone(codec)),
    }
}

async fn boot_worker(
    plan: &ConnectPlan,
    url: &str,
    definitions: &Arc<AppDefinitions>,
    queues: &[QueueDeclaration],
    wake_up_crash_limit: i16,
    codec: Option<Arc<dyn perennial_core_model::core::value_codec::ValueCodec>>,
) -> Result<Worker, TestRuntimeError> {
    Worker::boot(&BootInputs {
        plan,
        url,
        definitions,
        queues,
        wake_up_crash_limit,
        codec,
    })
    .await
    .map_err(TestRuntimeError::Boot)
}

#[cfg(test)]
mod app_tests;
#[cfg(test)]
mod boot_statement_tests;
#[cfg(test)]
mod crash_tests;
#[cfg(test)]
mod inline_step_app_tests;
#[cfg(test)]
mod limit_deadline_tests;
#[cfg(test)]
mod lost_reply_tests;
#[cfg(test)]
mod parity_tests;
#[cfg(test)]
mod replay_tests;
#[cfg(test)]
mod seat_tests;
#[cfg(test)]
mod start_time_tests;
#[cfg(test)]
mod tests;
