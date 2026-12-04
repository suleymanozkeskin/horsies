//! The app: its configuration, its task registrations, its state, and the
//! core connection that connects at the first operation.
//!
//! Every process of a horsies deployment builds the same app in `main`: a
//! producer, the worker, each worker child and the scheduler. Building it does
//! no I/O.

use std::any::{type_name, Any, TypeId};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use horsies_core::handle::CoreConnection;
use horsies_core::manifest::ProducerManifest;
use horsies_core::worker_manifest::WorkerEndedSpans;
use horsies_core::{
    ClientFamily, CoverageRequest, EventHandlerSet, NamedChildStartHook, PoolProfile,
    RegisteredTask, TaskRegistry,
};

pub use horsies_core::manifest::SchemaMode;
use horsies_core::manifest::{producer_manifest, DatabaseSettingRefused};

use crate::config::rust_config_refusals;
use crate::registry::{check_queue, queue_priority, register_task, valid_queue_names, QueueSource};
use crate::send::TaskFunctions;
use crate::workflow::WorkflowRegistry;
use crate::{AppConfig, HorsiesError, TaskRuntime, ValidationReport};

/// The environment variable that suppresses sends in this process when its
/// value is `1`, with surrounding whitespace ignored (Python
/// `HORSIES_SUPPRESS_SENDS`).
pub const SUPPRESS_SENDS_ENV: &str = "HORSIES_SUPPRESS_SENDS";

/// What the process of an app does (Python's role text `producer`, `worker`,
/// `scheduler`).
///
/// A worker skips the schedule checks: it never sends a scheduled task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppRole {
    /// Sends tasks and reads their state. The role of a new app.
    Producer,
    /// Runs a worker.
    Worker,
    /// Runs the scheduler.
    Scheduler,
}

impl AppRole {
    /// Python's role text.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Producer => "producer",
            Self::Worker => "worker",
            Self::Scheduler => "scheduler",
        }
    }
}

/// The horsies app.
///
/// ```ignore
/// let mut app = horsies::Horsies::new(config)?;
/// send_email::register(&mut app)?;
/// app.provide(Mailer::from_env())?;
/// let handle = send_email::send(&app, address).await?;
/// ```
///
/// Each send, workflow builder and workflow start names its app. Two apps
/// in one process share no registration.
///
/// # Panics
///
/// Every method that runs on the core, async or blocking, panics in a
/// process that was forked without `exec` after the core's process runtime
/// started in its parent: a fork is a state of the process, never an error
/// value of a call. Nothing ran.
pub struct Horsies {
    config: AppConfig,
    handle: Arc<CoreConnection>,
    tasks: TaskRegistry,
    state: Arc<AppState>,
    role: AppRole,
    sends: SendSuppression,
    functions: Arc<TaskFunctions>,
    workflows: Arc<WorkflowRegistry>,
    child_start_hooks: Vec<ChildStartFn>,
    event_handlers: EventHandlerSet,
    handler_child_start_hooks: Vec<ChildStartFn>,
    /// Whether the handler child makes the span of each attempt that the
    /// worker ended: `MakeSpans` by default with the feature `otel`
    /// (`Horsies::set_worker_ended_spans`), `NoSpans` without it.
    worker_ended_spans: WorkerEndedSpans,
}

/// One start hook of a worker child, with its name, called once in the
/// child.
pub(crate) type ChildStartFn = NamedChildStartHook;

/// What child mode takes from the app: the tasks, the start hooks of a task
/// child in registration order, the producer manifest of the app's handle,
/// and what a handler child runs: the event handlers, the start hooks of
/// the handler child, and the worker-ended span switch.
pub(crate) struct ChildParts {
    pub(crate) tasks: TaskRegistry,
    pub(crate) start_hooks: Vec<ChildStartFn>,
    pub(crate) producer_manifest: ProducerManifest,
    pub(crate) event_handlers: EventHandlerSet,
    pub(crate) handler_child_start_hooks: Vec<ChildStartFn>,
    pub(crate) worker_ended_spans: WorkerEndedSpans,
}

impl Horsies {
    /// An app whose handle installs the schema at its first operation, or at
    /// [`Horsies::install_schema`]
    /// ([`SchemaMode::MigrateAndValidate`], Python's default).
    ///
    /// Validates `config` and builds the producer manifest, with the app
    /// databases of `config.app_databases`. No I/O: the handle connects at
    /// the first operation.
    ///
    /// Errors: a [`ValidationReport`] of the phase `config` with every
    /// refusal of the validation. Nothing was built.
    pub fn new(config: AppConfig) -> Result<Self, ValidationReport> {
        Self::with_schema_mode(config, SchemaMode::MigrateAndValidate)
    }

    /// An app whose handle has the schema mode `mode`. `ObserveOnly` and
    /// `AssumeInitialized` never run schema DDL (monitoring tools); the
    /// second also uses no listener. The schema install of a
    /// `MigrateAndValidate` handle ends with the coverage pass of the
    /// config's retention ([`CoverageRequest::of_retention`]): the history
    /// leaves of every class that the app's sends can stamp exist for the
    /// current UTC day and the lookahead, with or without a worker.
    ///
    /// Errors: a [`ValidationReport`] of the phase `config`, as
    /// [`Self::new`].
    pub fn with_schema_mode(config: AppConfig, mode: SchemaMode) -> Result<Self, ValidationReport> {
        Self::with_schema_mode_and_profile(config, mode, PoolProfile::Producer)
    }

    /// The app of a monitoring command (`web`, `metrics`): a handle of
    /// schema mode `mode` with the pools of [`PoolProfile::Monitoring`],
    /// whose connections are monitoring reads: a URL with no
    /// `target_session_attrs` connects to the first host that answers, a
    /// read replica included. Only those commands build it; every library
    /// handle writes.
    ///
    /// Errors: a [`ValidationReport`] of the phase `config`, as
    /// [`Self::new`].
    #[cfg(feature = "cli")]
    pub(crate) fn for_monitoring_command(
        config: AppConfig,
        mode: SchemaMode,
    ) -> Result<Self, ValidationReport> {
        Self::with_schema_mode_and_profile(config, mode, PoolProfile::Monitoring)
    }

    /// An app whose handle has the schema mode `mode` and the pools of
    /// `profile`.
    ///
    /// Errors: a [`ValidationReport`] of the phase `config`, as
    /// [`Self::new`].
    fn with_schema_mode_and_profile(
        config: AppConfig,
        mode: SchemaMode,
        profile: PoolProfile,
    ) -> Result<Self, ValidationReport> {
        validate_config(&config)?;
        let manifest = producer_manifest(&config.database, mode, &config.app_databases)
            .map_err(|refusals| broker_refusals_report(&refusals))?;
        let install_coverage =
            CoverageRequest::of_retention(&config.retention).map_err(|refused| {
                config_report(HorsiesError::new(format!(
                    "invalid retention config: {refused}"
                )))
            })?;
        let connection = CoreConnection::new(manifest, profile, ClientFamily::Rust)
            .with_install_coverage(install_coverage);
        Ok(Self::from_parts(config, Arc::new(connection)))
    }

    /// An app that uses `connection`, a core connection that another app or
    /// the caller shares. Validates `config`; the schema mode, the
    /// connection settings and the app databases
    /// ([`Self::app_database`]) are those that `connection` was built with.
    ///
    /// Errors: a [`ValidationReport`] of the phase `config`, as
    /// [`Self::new`].
    pub fn with_core_connection(
        config: AppConfig,
        connection: Arc<CoreConnection>,
    ) -> Result<Self, ValidationReport> {
        validate_config(&config)?;
        Ok(Self::from_parts(config, connection))
    }

    fn from_parts(config: AppConfig, handle: Arc<CoreConnection>) -> Self {
        Self {
            workflows: Arc::new(WorkflowRegistry::new(config.clone())),
            config,
            handle,
            tasks: TaskRegistry::new(),
            state: Arc::new(AppState::new()),
            role: AppRole::Producer,
            sends: SendSuppression::new(),
            functions: Arc::new(TaskFunctions::new()),
            child_start_hooks: Vec::new(),
            event_handlers: EventHandlerSet::new(),
            handler_child_start_hooks: Vec::new(),
            worker_ended_spans: crate::telemetry::DEFAULT_WORKER_ENDED_SPANS,
        }
    }

    /// The validated configuration.
    pub fn config(&self) -> &AppConfig {
        &self.config
    }

    /// The role of this process.
    pub fn role(&self) -> AppRole {
        self.role
    }

    /// Set the role of this process and log it. The CLI runner sets
    /// `Worker` or `Scheduler` before it starts the service.
    pub fn set_role(&mut self, role: AppRole) {
        self.role = role;
        tracing::info!(role = role.as_str(), "horsies running as {}", role.as_str());
    }

    /// Suppress the sends of this process (`true`) or stop suppressing them
    /// (`false`). A suppressed send returns its suppression outcome and
    /// writes nothing.
    pub fn suppress_sends(&self, value: bool) {
        self.sends.set(value);
    }

    /// Whether the sends of this process are suppressed: by
    /// [`Self::suppress_sends`], or by [`SUPPRESS_SENDS_ENV`] set to `1`. The
    /// variable is read at each call, so a change takes effect at the next
    /// send.
    pub fn are_sends_suppressed(&self) -> bool {
        self.sends.is_active()
    }

    /// The queue names that the app admits: `default` in `Default` mode, the
    /// configured queues in `Custom` mode.
    pub fn get_valid_queue_names(&self) -> Vec<String> {
        valid_queue_names(&self.config)
    }

    /// Whether the app admits `queue` as the queue of a send. Refuses with
    /// `TaskInvalidQueue` and the valid names.
    pub fn validate_queue(&self, queue: &str) -> Result<(), HorsiesError> {
        check_queue(&self.config, queue)
    }

    /// The priority of a send to `queue_name`: `task_priority` when given,
    /// else the configured priority of the queue, else 100.
    pub fn effective_priority(&self, queue_name: &str, task_priority: Option<u32>) -> u32 {
        task_priority.unwrap_or_else(|| queue_priority(&self.config, queue_name))
    }

    /// Register `task` as `name`, with the queue that its options name.
    /// `async_task_fn!` and `blocking_task_fn!` build the task; the
    /// `#[horsies::task]` attribute generates a `register` function that
    /// calls this.
    ///
    /// Refuses an empty or repeated name, a definition-time `good_until`, a
    /// `cancel_grace_ms` outside its bounds (`TaskCancelGraceOutOfRange`), and
    /// a queue that the queue mode does not admit. After a refusal nothing is
    /// registered.
    pub fn register(
        &mut self,
        name: impl Into<String>,
        task: RegisteredTask,
    ) -> Result<(), HorsiesError> {
        register_task(
            &mut self.tasks,
            &self.config,
            name.into(),
            task,
            QueueSource::TaskOptions,
        )
    }

    /// Register `task` as `name` on `queue`, in place of the queue that its
    /// options name. The refusals are those of [`Self::register`].
    pub fn register_with_queue(
        &mut self,
        name: impl Into<String>,
        task: RegisteredTask,
        queue: &str,
    ) -> Result<(), HorsiesError> {
        register_task(
            &mut self.tasks,
            &self.config,
            name.into(),
            task,
            QueueSource::Named(queue),
        )
    }

    /// Provide a value of type `T` to task bodies, which read it with
    /// `TaskRuntime::state::<T>()`.
    ///
    /// Each process builds its own value: every worker child runs `main`
    /// again. Refuses a second value of the same type (wrap it in a newtype)
    /// and a value provided after a task body read the state.
    pub fn provide<T>(&mut self, value: T) -> Result<(), HorsiesError>
    where
        T: Send + Sync + 'static,
    {
        self.state
            .provide(value)
            .map_err(|refused| HorsiesError::new(refused.to_string()))
    }

    /// Run each registrar on the app, in order, and stop at the first
    /// refusal. A registrar registers tasks and workflows of one module.
    pub fn discover<I, F>(&mut self, registrars: I) -> Result<(), HorsiesError>
    where
        I: IntoIterator<Item = F>,
        F: Fn(&mut Self) -> Result<(), HorsiesError>,
    {
        registrars
            .into_iter()
            .try_for_each(|registrar| registrar(self))
    }

    /// The runtime that task bodies of this app take as their first
    /// parameter: it reads the app's state. The `#[horsies::task]` attribute
    /// calls it when the task registers.
    pub fn task_runtime(&self) -> TaskRuntime {
        TaskRuntime::new(
            Arc::clone(self.state()),
            Arc::clone(&self.functions),
            crate::workflow::WorkflowStarter::of(self),
        )
    }

    /// The core connection of the app.
    pub(crate) fn handle(&self) -> &Arc<CoreConnection> {
        &self.handle
    }

    /// The registered tasks.
    pub(crate) fn tasks(&self) -> &TaskRegistry {
        &self.tasks
    }

    /// The state that task bodies read.
    pub(crate) fn state(&self) -> &Arc<AppState> {
        &self.state
    }

    /// The typed functions that the task attributes registered on this app:
    /// the sends, the task runtime and the workflow builders of the app read
    /// them.
    pub(crate) fn functions(&self) -> &Arc<TaskFunctions> {
        &self.functions
    }

    /// The workflow definitions registered on this app.
    pub(crate) fn workflows(&self) -> &Arc<WorkflowRegistry> {
        &self.workflows
    }

    /// The findings of the workflow check (Python's check of the registered
    /// graph workflow builders): each builder without input and each check
    /// case, built, checked against the registered builders and the app's
    /// queues, and walked into its child graphs; a nesting is reported only
    /// when it reaches the depth limit for certain. A builder with input and
    /// no check case is `HRS-027`. Empty when every builder passes.
    ///
    /// The sends of this process are suppressed while the check runs, so a
    /// check case that sends writes nothing (Python
    /// `_check_workflow_builders`). The flag is then set back to its value
    /// before the check; a set [`SUPPRESS_SENDS_ENV`] does not change it.
    pub(crate) fn workflow_check_findings(&self) -> Vec<HorsiesError> {
        let before = self.sends.flag.load(Ordering::Relaxed);
        self.sends.set(true);
        let findings = self.workflows.check_findings();
        self.sends.set(before);
        findings
    }

    /// The suppression of this process's sends, for a send path that lives
    /// apart from the app.
    pub(crate) fn send_suppression(&self) -> SendSuppression {
        self.sends.clone()
    }

    /// Keep `hook` as the last start hook of each worker child.
    pub(crate) fn add_child_start_hook(&mut self, hook: ChildStartFn) {
        self.child_start_hooks.push(hook);
    }

    /// The number of child start hooks.
    #[cfg(test)]
    pub(crate) fn child_start_hook_count(&self) -> usize {
        self.child_start_hooks.len()
    }

    /// The event handlers of the app.
    pub(crate) fn event_handlers(&self) -> &EventHandlerSet {
        &self.event_handlers
    }

    /// The event handlers of the app, to register one.
    pub(crate) fn event_handlers_mut(&mut self) -> &mut EventHandlerSet {
        &mut self.event_handlers
    }

    /// Keep `hook` as the last start hook of each handler child.
    pub(crate) fn add_handler_child_start_hook(&mut self, hook: ChildStartFn) {
        self.handler_child_start_hooks.push(hook);
    }

    /// The worker-ended span switch: the `worker_ended_spans` of the worker
    /// manifest, and the span scope of the handler child.
    pub(crate) fn worker_ended_spans(&self) -> WorkerEndedSpans {
        self.worker_ended_spans
    }

    /// Keep `spans` as the worker-ended span switch
    /// (`Horsies::set_worker_ended_spans`, feature `otel`).
    #[cfg(feature = "otel")]
    pub(crate) fn put_worker_ended_spans(&mut self, spans: WorkerEndedSpans) {
        self.worker_ended_spans = spans;
    }

    /// The parts of the app that child mode serves from. Consumes the app:
    /// a child process serves until its end.
    pub(crate) fn into_child_parts(self) -> ChildParts {
        ChildParts {
            producer_manifest: self.handle.manifest().clone(),
            tasks: self.tasks,
            start_hooks: self.child_start_hooks,
            event_handlers: self.event_handlers,
            handler_child_start_hooks: self.handler_child_start_hooks,
            worker_ended_spans: self.worker_ended_spans,
        }
    }
}

impl std::fmt::Debug for Horsies {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Horsies")
            .field("role", &self.role)
            .field("queues", &self.get_valid_queue_names())
            .field("tasks", &self.tasks.len())
            .field("workflows", &self.workflows)
            .field("child_start_hooks", &self.child_start_hooks.len())
            .field("event_handlers", &self.event_handlers.len())
            .field(
                "handler_child_start_hooks",
                &self.handler_child_start_hooks.len(),
            )
            .field("worker_ended_spans", &self.worker_ended_spans)
            .finish()
    }
}

/// The phase name of the refusals of `Horsies::new`.
const CONFIG_PHASE: &str = "config";

/// Validate `config` with the core's rules and the Rust rules: every refusal
/// in one report of the phase `config`. Pure.
fn validate_config(config: &AppConfig) -> Result<(), ValidationReport> {
    let mut report = ValidationReport::new(CONFIG_PHASE);
    for refusal in config.validate() {
        report.add(refusal.to_horsies_error());
    }
    for refusal in rust_config_refusals(config) {
        report.add(refusal);
    }
    report.into_checked()
}

/// The report of the phase `config` that holds `refusal` alone. Pure.
fn config_report(refusal: HorsiesError) -> ValidationReport {
    ValidationReport::of(CONFIG_PHASE, vec![refusal])
}

/// The report of the phase `config` that holds every refusal of the broker
/// settings, each with its catalog code. Pure.
fn broker_refusals_report(refusals: &[DatabaseSettingRefused]) -> ValidationReport {
    ValidationReport::of(CONFIG_PHASE, broker_refusal_errors(refusals))
}

/// One error per refusal of the broker settings, each with its catalog code,
/// in the order the core gives them. Pure.
pub(crate) fn broker_refusal_errors(refusals: &[DatabaseSettingRefused]) -> Vec<HorsiesError> {
    refusals
        .iter()
        .map(|refused| {
            HorsiesError::new(format!("invalid database config: {refused}"))
                .with_code(refused.code())
        })
        .collect()
}

/// Whether the sends of this process are suppressed. Clones share one flag.
#[derive(Debug, Clone)]
pub(crate) struct SendSuppression {
    flag: Arc<AtomicBool>,
}

impl SendSuppression {
    fn new() -> Self {
        Self {
            flag: Arc::new(AtomicBool::new(false)),
        }
    }

    fn set(&self, value: bool) {
        self.flag.store(value, Ordering::Relaxed);
    }

    /// The flag is set, or [`SUPPRESS_SENDS_ENV`] is `1`. Reads the
    /// environment at each call.
    pub(crate) fn is_active(&self) -> bool {
        self.flag.load(Ordering::Relaxed)
            || suppression_requested(std::env::var(SUPPRESS_SENDS_ENV).ok().as_deref())
    }
}

/// Whether a value of [`SUPPRESS_SENDS_ENV`] asks for suppression: `1`, with
/// surrounding whitespace ignored. No value, a value that is not UTF-8, and
/// any other value do not.
fn suppression_requested(value: Option<&str>) -> bool {
    value.map(str::trim) == Some("1")
}

type StateValue = Arc<dyn Any + Send + Sync>;

/// The values that the app provides to task bodies, one per type.
///
/// The set is open until the first read; the first read freezes it, so every
/// body of a process sees the same set.
#[derive(Debug)]
pub(crate) struct AppState {
    stage: Mutex<StateStage>,
}

#[derive(Debug)]
enum StateStage {
    /// `provide` adds values.
    Open(HashMap<TypeId, StateValue>),
    /// A body read the state; the set no longer changes.
    Frozen(Arc<HashMap<TypeId, StateValue>>),
}

/// Why `provide` did not add a value.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum StateRefused {
    #[error(
        "app state of type {type_name} is already provided; wrap the second value in a newtype"
    )]
    AlreadyProvided { type_name: &'static str },
    #[error(
        "app state of type {type_name} is provided after a task body read the state; provide \
         every value before the app runs"
    )]
    AfterFirstRead { type_name: &'static str },
}

/// The app provides no value of the asked type.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the app provides no state of type {type_name}; call app.provide(value) in main")]
pub struct StateNotProvided {
    /// The type that was asked for.
    pub type_name: &'static str,
}

impl AppState {
    fn new() -> Self {
        Self {
            stage: Mutex::new(StateStage::Open(HashMap::new())),
        }
    }

    fn provide<T>(&self, value: T) -> Result<(), StateRefused>
    where
        T: Send + Sync + 'static,
    {
        let mut stage = self.lock();
        match &mut *stage {
            StateStage::Frozen(_) => Err(StateRefused::AfterFirstRead {
                type_name: type_name::<T>(),
            }),
            StateStage::Open(values) => match values.contains_key(&TypeId::of::<T>()) {
                true => Err(StateRefused::AlreadyProvided {
                    type_name: type_name::<T>(),
                }),
                false => {
                    let _previous = values.insert(TypeId::of::<T>(), Arc::new(value));
                    Ok(())
                }
            },
        }
    }

    /// The value of type `T`. The first read freezes the set.
    pub(crate) fn get<T>(&self) -> Result<Arc<T>, StateNotProvided>
    where
        T: Send + Sync + 'static,
    {
        let value = self.frozen().get(&TypeId::of::<T>()).cloned();
        match value {
            None => Err(StateNotProvided {
                type_name: type_name::<T>(),
            }),
            Some(value) => Ok(Arc::downcast::<T>(value)
                .unwrap_or_else(|_| unreachable!("app state is keyed by the TypeId of its value"))),
        }
    }

    fn frozen(&self) -> Arc<HashMap<TypeId, StateValue>> {
        let mut stage = self.lock();
        let values = match &mut *stage {
            StateStage::Frozen(values) => return Arc::clone(values),
            StateStage::Open(values) => Arc::new(std::mem::take(values)),
        };
        *stage = StateStage::Frozen(Arc::clone(&values));
        values
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, StateStage> {
        // No code that holds the lock can panic: it inserts into or moves a
        // map. A poisoned lock is a defect.
        self.stage
            .lock()
            .expect("the app state lock is never held across a panic")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ChildPreload, HorsiesErrorCode, PostgresConfig, WorkerProfile};

    fn config() -> AppConfig {
        AppConfig::from_database_url(
            "postgresql://localhost/horsies",
            crate::OutageTolerance::none(),
            crate::TEST_KEY_HORIZON,
        )
    }

    #[derive(Debug, PartialEq)]
    struct Settings(u32);

    /// The app's handle installs with the coverage request of the app's
    /// retention config: a declared period is among its classes.
    #[test]
    fn the_handle_installs_with_the_coverage_of_the_retention_config() {
        let mut declared = config();
        declared.retention.retention_periods = vec![chrono::Duration::days(7)];
        let app = Horsies::new(declared.clone()).unwrap();

        assert_eq!(
            app.handle().install_coverage(),
            &CoverageRequest::of_retention(&declared.retention).unwrap()
        );
        assert_ne!(
            app.handle().install_coverage(),
            &CoverageRequest::of_retention(&config().retention).unwrap()
        );
    }

    /// A library app writes; the app of a monitoring command has the pools
    /// of the monitoring profile.
    #[cfg(feature = "cli")]
    #[test]
    fn only_the_app_of_a_monitoring_command_has_monitoring_pools() {
        let library = Horsies::with_schema_mode(config(), SchemaMode::ObserveOnly).unwrap();
        assert_eq!(library.handle().pool_profile(), PoolProfile::Producer);
        for mode in [SchemaMode::ObserveOnly, SchemaMode::AssumeInitialized] {
            let monitoring = Horsies::for_monitoring_command(config(), mode).unwrap();
            assert_eq!(monitoring.handle().pool_profile(), PoolProfile::Monitoring);
            assert_eq!(monitoring.handle().schema_mode(), mode);
        }
    }

    #[test]
    fn a_new_app_is_a_producer_with_no_task() {
        let app = Horsies::new(config()).unwrap();
        assert_eq!(app.role(), AppRole::Producer);
        assert!(app.tasks().is_empty());
        assert_eq!(app.get_valid_queue_names(), vec!["default"]);
    }

    #[test]
    fn an_invalid_config_is_refused_with_every_refusal() {
        let mut invalid = AppConfig {
            database: PostgresConfig::from_database_url("mysql://localhost/horsies"),
            ..config()
        };
        invalid.worker_profiles.insert(
            "web".to_owned(),
            WorkerProfile {
                preload: ChildPreload::App,
                ..WorkerProfile::default()
            },
        );
        let refused = Horsies::new(invalid).unwrap_err();
        // Every refusal stays one typed entry of the report.
        assert_eq!(refused.phase_name(), "config");
        assert!(refused.refusals().len() >= 2, "{refused}");
        assert!(refused
            .refusals()
            .iter()
            .any(|refusal| refusal.message.contains("preload")));
    }

    #[test]
    fn a_pool_size_outside_the_manifest_bounds_refuses_the_app() {
        let invalid = AppConfig {
            database: PostgresConfig {
                pool_size: 0,
                ..PostgresConfig::from_database_url("postgresql://localhost/horsies")
            },
            ..config()
        };
        let refused = Horsies::new(invalid).unwrap_err();
        assert_eq!(refused.refusals().len(), 1, "{refused}");
        assert!(
            refused.refusals()[0].message.contains("database.pool_size"),
            "{refused}"
        );
    }

    #[test]
    fn with_core_connection_shares_one_connection() {
        let first = Horsies::new(config()).unwrap();
        let second = Horsies::with_core_connection(config(), Arc::clone(first.handle())).unwrap();
        assert!(Arc::ptr_eq(first.handle(), second.handle()));
    }

    #[test]
    fn set_role_changes_the_role() {
        let mut app = Horsies::new(config()).unwrap();
        app.set_role(AppRole::Worker);
        assert_eq!(app.role(), AppRole::Worker);
        assert_eq!(AppRole::Scheduler.as_str(), "scheduler");
    }

    #[test]
    fn suppress_sends_reaches_every_clone_of_the_suppression() {
        let app = Horsies::new(config()).unwrap();
        let suppression = app.send_suppression();
        app.suppress_sends(true);
        assert!(suppression.is_active());
        app.suppress_sends(false);
        assert!(!suppression.flag.load(Ordering::Relaxed));
    }

    #[test]
    fn only_the_value_1_requests_suppression() {
        for value in ["1", " 1 ", "1\n", " 1\n"] {
            assert!(suppression_requested(Some(value)), "{value:?}");
        }
        for value in [
            None,
            Some(""),
            Some("0"),
            Some("true"),
            Some("yes"),
            Some("11"),
        ] {
            assert!(!suppression_requested(value), "{value:?}");
        }
    }

    #[test]
    fn effective_priority_prefers_the_task_priority() {
        let app = Horsies::new(config()).unwrap();
        assert_eq!(app.effective_priority("default", Some(7)), 7);
        assert_eq!(app.effective_priority("default", None), 100);
    }

    #[test]
    fn provided_state_is_read_by_type() {
        let mut app = Horsies::new(config()).unwrap();
        app.provide(Settings(3)).unwrap();
        assert_eq!(*app.state().get::<Settings>().unwrap(), Settings(3));
    }

    #[test]
    fn a_second_value_of_one_type_is_refused() {
        let mut app = Horsies::new(config()).unwrap();
        app.provide(Settings(1)).unwrap();
        let refused = app.provide(Settings(2)).unwrap_err();
        assert!(refused.message.contains("already provided"));
        assert_eq!(*app.state().get::<Settings>().unwrap(), Settings(1));
    }

    #[test]
    fn a_value_after_the_first_read_is_refused() {
        let mut app = Horsies::new(config()).unwrap();
        let missing = app.state().get::<Settings>().unwrap_err();
        assert!(missing.type_name.contains("Settings"));
        let refused = app.provide(Settings(1)).unwrap_err();
        assert!(refused.message.contains("after a task body read"));
    }

    #[test]
    fn discover_stops_at_the_first_refusal() {
        let mut app = Horsies::new(config()).unwrap();
        let calls = std::cell::Cell::new(0);
        let registrar =
            |app: &mut Horsies| {
                calls.set(calls.get() + 1);
                match calls.get() {
                    2 => Err(HorsiesError::new("refused")
                        .with_code(HorsiesErrorCode::TaskInvalidOptions)),
                    _ => app.provide(calls.get()),
                }
            };
        let refused = app
            .discover([&registrar, &registrar, &registrar])
            .unwrap_err();
        assert_eq!(refused.code, Some(HorsiesErrorCode::TaskInvalidOptions));
        assert_eq!(calls.get(), 2);
    }
}
