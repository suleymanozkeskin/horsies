//! The async client, its configuration, `perennial::check`, the caller transactions, and the sub-surfaces
//! (`schedules`, `queues`, `limits`, `feed`, `ops`).
//!
//! Every call names its target first (`app.wait(&run, ..)`). A write repeats a lost reply and retries a passing
//! fault by itself inside `give_up_after` (5 s by default), always with the same run id; only after that does it give
//! `Not…` (no try can have written) or `Maybe…` (one may have). A call that only works or fails gives `Ok(value)` or
//! `Err(reason)`: `Client::create`, `serve`, `perennial::check`. The blocking client is [`crate::blocking::Client`].

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use crate::client_shared::ClientShared;
use crate::link::Link;
use crate::registry::{CallSpecs, Registry};

use crate::code_sets::*;
use crate::definitions::{
    Cap, DefinitionRef, Definitions, Once, PerennialError, PublishedValue, Schedule, SignalCall,
    StartCall, StoredValueLimit, TaskCall, Value,
};
use crate::outcomes::{
    BatchSendOutcome, BatchSentOnCommit, BatchStartOutcome, BatchStartedOnCommit, ChangeWaitAnswer,
    CloseOutcome, CommandOutcome, EncodedWorkflowRunRef, EndHooksReadAnswer, FeedReadOutcome,
    FeedRegisterOutcome, FeedUnregisterOutcome, HeldAnswer, HeldBatchSend, HeldBatchStart,
    HeldCall, HeldKeyedBatchSend, HeldKeyedBatchStart, HeldKeyedRerun, HeldKeyedSend,
    HeldKeyedStart, HeldRerun, HeldSend, HeldSignal, HeldSignalOrStart, HeldStart,
    KeyedBatchSendOutcome, KeyedBatchStartOutcome, KeyedRerunOutcome, KeyedSendOutcome,
    KeyedStartOutcome, LimitSetMaxOpenOutcome, LiveCheckAnswer, OutboxInstallOutcome,
    OutputWaitAnswer, PublishedReadAnswer, PublishedWaitAnswer, Repeatable, ReplayAnswer,
    ReplyWaitAnswer, RequestEndOutcome, RerunHeld, RerunOnCommit, RerunOutcome, RunForKeyAnswer,
    ScheduleChangeOutcome, ScheduleCreateOutcome, ScheduleFireOutcome, SendBatchHeld, SendHeld,
    SendOutcome, SentOnCommit, SignalHeld, SignalOrStartHeld, SignalOrStartOutcome, Signaled,
    StartBatchHeld, StartHeld, StartOutcome, StartedOnCommit, VersionMoveOutcome, WaitAnswer,
    WaitError, WorkerStopped,
};
use crate::reasons::*;
use crate::run_filters::RunFilter;
use crate::run_ops::{IntoStepAddress, WorkflowOps as _};
use crate::runs::{
    AttemptFacts, ChangeToken, DurableRunRef, FeedEvent, FeedPosition, FeedStart, Fire,
    HealthReport, HistoryRow, LimitRole, OutputPosition, Page, PageCursor, QuarantineId,
    QueueState, RegisteredWorkflow, RunLimitState, RunPage, RunRef, RunningSteps, ScheduleState,
    StepFacts, StepReadDefinition, StepState, TaskRunId, TaskRunRef, TaskState, Timestamp,
    TraceLink, WorkerId, WorkflowRef, WorkflowRunFacts, WorkflowRunId,
};
use crate::sql_values::{DatabaseStatementFailed, SqlValue, StatementAnswer};

// ---------------------------------------------------------------------------------------------------------------------
// Configuration. `Client::create` checks every value; a bad value is a config problem, not a panic.
// ---------------------------------------------------------------------------------------------------------------------

/// The URL of a database. It can hold a password, so `Debug` does not show it.
#[derive(Clone)]
pub(crate) struct SecretUrl(String);

impl SecretUrl {
    pub(crate) fn new(url: impl Into<String>) -> SecretUrl {
        SecretUrl(url.into())
    }

    /// The URL text, for the connection settings only. Never log it.
    pub(crate) fn expose(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for SecretUrl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SecretUrl(..)")
    }
}

/// When a pool closes a connection that no call takes: never, or after a wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IdleClose {
    Never,
    After(Duration),
}

/// The Perennial database; Perennial never logs `url`. Defaults: `pool_size` 15 (the most connections of the pool of the process); `acquire_timeout` 30 s; `recycle_after`
/// 30 minutes; `close_idle_after` 10 minutes; `tcp_user_timeout` 30 s; no transaction pooler; no statement log.
#[derive(Debug, Clone)]
pub struct Database {
    pub(crate) url: SecretUrl,
    pub(crate) pool_size: Option<u32>,
    pub(crate) acquire_timeout: Option<Duration>,
    pub(crate) recycle_after: Option<Duration>,
    pub(crate) close_idle_after: Option<IdleClose>,
    pub(crate) tcp_user_timeout: Option<Duration>,
    pub(crate) pooler_session_url: Option<SecretUrl>,
    pub(crate) log_statements: bool,
}

impl Database {
    pub fn new(url: impl Into<String>) -> Database {
        Database {
            url: SecretUrl::new(url),
            pool_size: None,
            acquire_timeout: None,
            recycle_after: None,
            close_idle_after: None,
            tcp_user_timeout: None,
            pooler_session_url: None,
            log_statements: false,
        }
    }
    pub fn pool_size(mut self, size: u32) -> Database {
        self.pool_size = Some(size);
        self
    }
    pub fn acquire_timeout(mut self, timeout: Duration) -> Database {
        self.acquire_timeout = Some(timeout);
        self
    }
    pub fn recycle_after(mut self, age: Duration) -> Database {
        self.recycle_after = Some(age);
        self
    }
    /// When the pool closes a connection that no call takes.
    pub fn close_idle_after(mut self, idle_close: IdleClose) -> Database {
        self.close_idle_after = Some(idle_close);
        self
    }
    pub fn tcp_user_timeout(mut self, timeout: Duration) -> Database {
        self.tcp_user_timeout = Some(timeout);
        self
    }
    /// A transaction pooler is in front of the database; `url` is the pooler, and this is a session-mode URL for
    /// the statements that need a session (advisory locks, notices).
    pub fn pooler_session_url(mut self, url: impl Into<String>) -> Database {
        self.pooler_session_url = Some(SecretUrl::new(url));
        self
    }
    /// Log each SQL statement of the client as one INFO record on the `perennial.sql` logger. Default: off.
    pub fn log_statements(mut self, enabled: bool) -> Database {
        self.log_statements = enabled;
        self
    }
}

/// A separate app database for caller transactions (`transaction_in`); every call there is held in its outbox.
/// Perennial uses `url` to relay outbox rows and run live checks (never logged). The name is `[a-z][a-z0-9_]{0,62}`; an
/// app declares at most 64 app databases.
#[derive(Debug, Clone)]
pub struct AppDatabase {
    pub(crate) name: String,
    pub(crate) url: SecretUrl,
    pub(crate) relay_wake: RelayWake,
    pub(crate) schema: Option<String>,
}

impl AppDatabase {
    /// The outbox table lives in schema `public` unless [`AppDatabase::schema`] names another.
    pub fn new(
        name: impl Into<String>,
        url: impl Into<String>,
        relay_wake: RelayWake,
    ) -> AppDatabase {
        AppDatabase {
            name: name.into(),
            url: SecretUrl::new(url),
            relay_wake,
            schema: None,
        }
    }
    /// The schema of the app database that holds the outbox table (1 to 63 bytes).
    pub fn schema(mut self, schema: impl Into<String>) -> AppDatabase {
        self.schema = Some(schema.into());
        self
    }
}

/// How a worker learns that an app database's outbox has new rows. Required.
/// A relay that listens polls until its LISTEN works, when the database does not answer.
#[derive(Clone)]
pub enum RelayWake {
    /// LISTEN through the app database URL; a worker refuses to start when that URL goes through a transaction pooler.
    ListenOnDatabaseUrl,
    /// LISTEN through a session-mode URL of the same database (never logged).
    ListenOnSessionUrl(String),
    /// No LISTEN; read the outbox at this interval (at least 100 ms).
    Poll(Duration),
}

/// Does not show the session URL: it can hold a password.
impl std::fmt::Debug for RelayWake {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RelayWake::ListenOnDatabaseUrl => f.write_str("ListenOnDatabaseUrl"),
            RelayWake::ListenOnSessionUrl(_url) => f.write_str("ListenOnSessionUrl(..)"),
            RelayWake::Poll(interval) => f.debug_tuple("Poll").field(interval).finish(),
        }
    }
}

/// What becomes of a task that stood in an incident of a shared child process: the process died, and no task of it was
/// the known cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SuspectedTasks {
    /// The next attempts of each suspected task run alone. A task that crashes there runs alone until 100 of its attempts
    /// in sequence end without a crash, or until `tasks().share_again`.
    TestAlone,
    /// Only the retry of a suspected run runs alone. A new run of the same task shares a process.
    KeepShared,
}

/// Settings of the whole database, given once with [`Definitions::cluster`]. Defaults: `stored_value_limit`
/// `StoredValueLimit::AtMostBytes(8_388_608)` (8 MiB);
/// `repeat_records` 1 day; `worker_snapshots` 7 days; `incident_records` 30 days; `batches_at_once` 4;
/// `lock_entries_for_other_apps` 1,000; `suspected_tasks` `SuspectedTasks::TestAlone`; `cluster_cap` `Cap::Unlimited`. Bounds: the record
/// lengths are whole days, 1 to 1,825; `batches_at_once` 0 to 10,000.
#[derive(Debug, Clone)]
pub struct Cluster {
    pub(crate) stored_value_limit: StoredValueLimit,
    pub(crate) repeat_records: Duration,
    pub(crate) worker_snapshots: Duration,
    pub(crate) incident_records: Duration,
    pub(crate) batches_at_once: u32,
    pub(crate) lock_entries_for_other_apps: u32,
    pub(crate) suspected_tasks: SuspectedTasks,
    pub(crate) cluster_cap: Cap,
}

impl Cluster {
    pub fn new() -> Cluster {
        const DAY: Duration = Duration::from_secs(24 * 60 * 60);
        Cluster {
            stored_value_limit: StoredValueLimit::AtMostBytes(
                perennial_core::client::CLIENT_DEFAULTS
                    .cluster
                    .stored_value_limit_bytes,
            ),
            repeat_records: DAY,
            worker_snapshots: 7 * DAY,
            incident_records: 30 * DAY,
            batches_at_once: 4,
            lock_entries_for_other_apps: 1_000,
            suspected_tasks: SuspectedTasks::TestAlone,
            cluster_cap: Cap::Unlimited,
        }
    }
    pub fn stored_value_limit(mut self, limit: StoredValueLimit) -> Cluster {
        self.stored_value_limit = limit;
        self
    }
    pub fn repeat_records(mut self, keep: Duration) -> Cluster {
        self.repeat_records = keep;
        self
    }
    pub fn worker_snapshots(mut self, keep: Duration) -> Cluster {
        self.worker_snapshots = keep;
        self
    }
    pub fn incident_records(mut self, keep: Duration) -> Cluster {
        self.incident_records = keep;
        self
    }
    pub fn batches_at_once(mut self, count: u32) -> Cluster {
        self.batches_at_once = count;
        self
    }
    pub fn lock_entries_for_other_apps(mut self, count: u32) -> Cluster {
        self.lock_entries_for_other_apps = count;
        self
    }
    pub fn suspected_tasks(mut self, tasks: SuspectedTasks) -> Cluster {
        self.suspected_tasks = tasks;
        self
    }
    pub fn cluster_cap(mut self, cap: Cap) -> Cluster {
        self.cluster_cap = cap;
        self
    }
}

/// The settings of a worker of an app with workflows. `wake_up_crash_limit` (1 to 1,000) has no built-in value: the
/// count of failed wake-ups that quarantines a run. These count: a crash of the child process alone, a blocked event
/// loop, the wake-up time limit in the code of the run, a body that does not stop, a statement that the database refuses
/// for a cause that stays, a stored row or an answer of the database that breaks its contract, and a value codec that
/// fails on the value that ends the run. A stop, a lost worker and a database failure that can clear do not count. A
/// wake-up that ran well starts the count again.
/// Defaults: `wake_up_time_limit` 60 s; `wake_up_time_slice` 10 s; `linger` 2 s.
/// `linger` is how long a wake-up keeps its seat for a task step, a child run or a signal. A due run or task that
/// finds no free seat takes the seat at once.
#[derive(Debug, Clone)]
pub struct WorkflowPolicy {
    pub(crate) wake_up_crash_limit: u32,
    pub(crate) wake_up_time_limit: Duration,
    pub(crate) wake_up_time_slice: Duration,
    pub(crate) linger: Duration,
}

impl WorkflowPolicy {
    pub fn new(wake_up_crash_limit: u32) -> WorkflowPolicy {
        WorkflowPolicy {
            wake_up_crash_limit,
            wake_up_time_limit: Duration::from_secs(60),
            wake_up_time_slice: Duration::from_secs(10),
            linger: Duration::from_secs(2),
        }
    }
    pub fn wake_up_time_limit(mut self, limit: Duration) -> WorkflowPolicy {
        self.wake_up_time_limit = limit;
        self
    }
    pub fn wake_up_time_slice(mut self, slice: Duration) -> WorkflowPolicy {
        self.wake_up_time_slice = slice;
        self
    }
    pub fn linger(mut self, linger: Duration) -> WorkflowPolicy {
        self.linger = linger;
        self
    }
}

/// The required capacity and drain bound of a worker's shared child processes (no built-in defaults). Bounds:
/// `count` 1 to 1,024; `seats_per_process` 1 to 1,000 on async seats and 1 to 256 on thread seats.
#[derive(Debug, Clone, Copy)]
pub struct SharedProcessSpec {
    pub count: u32,
    pub seats_per_process: u32,
    pub max_drain_time: Duration,
}

/// The shared child processes of a worker with async seats (`async fn` bodies). Defaults:
/// `database_step_connections` from the definitions; no recycle.
#[derive(Debug, Clone)]
pub struct SharedAsyncProcesses {
    pub(crate) spec: SharedProcessSpec,
    pub(crate) database_step_connections: Option<u32>,
    pub(crate) recycle_after_count: Option<u32>,
    pub(crate) recycle_above_memory_bytes: Option<u64>,
}

impl SharedAsyncProcesses {
    pub fn new(spec: SharedProcessSpec) -> SharedAsyncProcesses {
        SharedAsyncProcesses {
            spec,
            database_step_connections: None,
            recycle_after_count: None,
            recycle_above_memory_bytes: None,
        }
    }
    /// Connections of each child process for database steps. Not set: as many as the pool of the wake-ups has, when a
    /// workflow of the mode of the group runs a database step. 0 disables database steps: the check refuses such a
    /// workflow.
    pub fn database_step_connections(mut self, per_process: u32) -> SharedAsyncProcesses {
        self.database_step_connections = Some(per_process);
        self
    }
    pub fn recycle_after_count(mut self, attempts: u32) -> SharedAsyncProcesses {
        self.recycle_after_count = Some(attempts);
        self
    }
    pub fn recycle_above_memory_bytes(mut self, bytes: u64) -> SharedAsyncProcesses {
        self.recycle_above_memory_bytes = Some(bytes);
        self
    }
}

/// The shared child processes of a worker with thread seats (blocking `fn` bodies). Defaults:
/// `database_step_connections` from the definitions; no recycle.
#[derive(Debug, Clone)]
pub struct SharedThreadProcesses {
    pub(crate) spec: SharedProcessSpec,
    pub(crate) database_step_connections: Option<u32>,
    pub(crate) recycle_after_count: Option<u32>,
    pub(crate) recycle_above_memory_bytes: Option<u64>,
}

impl SharedThreadProcesses {
    pub fn new(spec: SharedProcessSpec) -> SharedThreadProcesses {
        SharedThreadProcesses {
            spec,
            database_step_connections: None,
            recycle_after_count: None,
            recycle_above_memory_bytes: None,
        }
    }
    /// Connections of each child process for database steps. Not set: as many as the pool of the wake-ups has, when a
    /// workflow of the mode of the group runs a database step. 0 disables database steps: the check refuses such a
    /// workflow.
    pub fn database_step_connections(mut self, per_process: u32) -> SharedThreadProcesses {
        self.database_step_connections = Some(per_process);
        self
    }
    pub fn recycle_after_count(mut self, attempts: u32) -> SharedThreadProcesses {
        self.recycle_after_count = Some(attempts);
        self
    }
    pub fn recycle_above_memory_bytes(mut self, bytes: u64) -> SharedThreadProcesses {
        self.recycle_above_memory_bytes = Some(bytes);
        self
    }
}

/// The isolated child processes of a worker: each runs one attempt or wake-up at a time, and stays for the next one
/// (`count`: 1 to 1,024). Default: no recycle.
#[derive(Debug, Clone)]
pub struct IsolatedProcesses {
    pub(crate) count: u32,
    pub(crate) recycle_after_count: Option<u32>,
    pub(crate) recycle_above_memory_bytes: Option<u64>,
}

impl IsolatedProcesses {
    pub fn new(count: u32) -> IsolatedProcesses {
        IsolatedProcesses {
            count,
            recycle_after_count: None,
            recycle_above_memory_bytes: None,
        }
    }
    pub fn recycle_after_count(mut self, attempts: u32) -> IsolatedProcesses {
        self.recycle_after_count = Some(attempts);
        self
    }
    pub fn recycle_above_memory_bytes(mut self, bytes: u64) -> IsolatedProcesses {
        self.recycle_above_memory_bytes = Some(bytes);
        self
    }
}

/// Why the start function of a child process did not make the child ready. The `ChildStartHookFailed` of the child holds
/// `message`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildStartFailure {
    pub message: String,
}

impl std::fmt::Display for ChildStartFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ChildStartFailure {}

/// A function that runs once in each new child process before any work, within `max_duration`. A
/// [`ChildStartFailure`], a timeout or a panic (a defect of the function) keeps the child from taking work:
/// `DeployError` `ChildStartHookFailed`.
#[derive(Clone)]
pub struct ChildProcessStart {
    pub(crate) function: std::sync::Arc<dyn Fn() -> Result<(), ChildStartFailure> + Send + Sync>,
    pub(crate) max_duration: Duration,
}

impl ChildProcessStart {
    pub fn new(
        function: impl Fn() -> Result<(), ChildStartFailure> + Send + Sync + 'static,
        max_duration: Duration,
    ) -> ChildProcessStart {
        ChildProcessStart {
            function: std::sync::Arc::new(function),
            max_duration,
        }
    }
}

impl std::fmt::Debug for ChildProcessStart {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChildProcessStart")
            .field("max_duration", &self.max_duration)
            .finish()
    }
}

/// A worker: what this process runs when `serve` is called. Defaults: `claim_lease` 60 s;
/// `beat_interval` 30 s; `self_stop_after` 120 s; `liveness_margin` 30 s; `shutdown_wait_limit` 25 s; no prefetch; no
/// child process start; `parent_cpu` [`ParentCpu::Shared`]. A worker needs at least one group of child processes; an
/// app with workflows gives `workflows` (`WorkflowPolicyMissing`).
#[derive(Debug, Clone)]
pub struct Worker {
    pub(crate) name: String,
    pub(crate) shared_async: Option<SharedAsyncProcesses>,
    pub(crate) shared_thread: Option<SharedThreadProcesses>,
    pub(crate) isolated: Option<IsolatedProcesses>,
    pub(crate) workflows: Option<WorkflowPolicy>,
    pub(crate) prefetch_buffer: u32,
    pub(crate) child_process_start: Option<ChildProcessStart>,
    pub(crate) claim_lease: Duration,
    pub(crate) beat_interval: Duration,
    pub(crate) self_stop_after: Duration,
    pub(crate) liveness_margin: Duration,
    pub(crate) shutdown_wait_limit: Duration,
    pub(crate) parent_cpu: ParentCpu,
}

impl Worker {
    pub fn new(name: impl Into<String>) -> Worker {
        Worker {
            name: name.into(),
            shared_async: None,
            shared_thread: None,
            isolated: None,
            workflows: None,
            prefetch_buffer: 0,
            child_process_start: None,
            claim_lease: Duration::from_secs(60),
            beat_interval: Duration::from_secs(30),
            self_stop_after: Duration::from_secs(120),
            liveness_margin: Duration::from_secs(30),
            shutdown_wait_limit: Duration::from_secs(25),
            parent_cpu: ParentCpu::Shared,
        }
    }
    pub fn shared_async(mut self, processes: SharedAsyncProcesses) -> Worker {
        self.shared_async = Some(processes);
        self
    }
    pub fn shared_thread(mut self, processes: SharedThreadProcesses) -> Worker {
        self.shared_thread = Some(processes);
        self
    }
    pub fn isolated(mut self, processes: IsolatedProcesses) -> Worker {
        self.isolated = Some(processes);
        self
    }
    pub fn workflows(mut self, policy: WorkflowPolicy) -> Worker {
        self.workflows = Some(policy);
        self
    }
    /// Attempts claimed ahead (never with a cluster cap).
    pub fn prefetch_buffer(mut self, attempts: u32) -> Worker {
        self.prefetch_buffer = attempts;
        self
    }
    pub fn child_process_start(mut self, start: ChildProcessStart) -> Worker {
        self.child_process_start = Some(start);
        self
    }
    pub fn claim_lease(mut self, lease: Duration) -> Worker {
        self.claim_lease = lease;
        self
    }
    pub fn beat_interval(mut self, interval: Duration) -> Worker {
        self.beat_interval = interval;
        self
    }
    pub fn self_stop_after(mut self, after: Duration) -> Worker {
        self.self_stop_after = after;
        self
    }
    pub fn liveness_margin(mut self, margin: Duration) -> Worker {
        self.liveness_margin = margin;
        self
    }
    pub fn shutdown_wait_limit(mut self, limit: Duration) -> Worker {
        self.shutdown_wait_limit = limit;
        self
    }
    pub fn parent_cpu(mut self, placement: ParentCpu) -> Worker {
        self.parent_cpu = placement;
        self
    }
}

/// Where the worker's parent process runs. `Shared` (default): any CPU. `OwnCore`: on Linux, a CPU core of its own,
/// so its beats and claims stay on time while task bodies use the other cores.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ParentCpu {
    Shared,
    OwnCore,
}

/// The scheduler of this process. Several schedulers never fire a fire time twice. `check_interval`: whole seconds,
/// 1 to 60 (default 1 s). A worker fires schedules, the ones of its [`Definitions`] and the data schedules of the
/// database (`schedules().create`), only when its config has `Config::scheduler`. The command `check` gives the finding
/// `WorkerHasNoScheduler` for a worker that lists schedules and has none.
#[derive(Debug, Clone)]
pub struct Scheduler {
    pub(crate) check_interval: Duration,
}

impl Scheduler {
    pub fn new() -> Scheduler {
        Scheduler {
            check_interval: Duration::from_secs(1),
        }
    }
    pub fn check_interval(mut self, interval: Duration) -> Scheduler {
        self.check_interval = interval;
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LogFormat {
    Text,
    Json,
}

/// Where a worker serves its Prometheus metrics and its health probes (`/metrics`, `/livez`, `/readyz`): a TCP port, 1
/// to 65535, and the host that it listens on. The host is `localhost` when none is given: only the same machine or
/// container reaches it. `0.0.0.0` listens on every IPv4 address, for a Prometheus or a Kubernetes probe that comes
/// from outside. The endpoint has no authentication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetricsEndpoint {
    pub(crate) port: u16,
    pub(crate) host: String,
}

impl MetricsEndpoint {
    pub fn new(port: u16) -> MetricsEndpoint {
        MetricsEndpoint {
            port,
            host: "localhost".to_owned(),
        }
    }
    /// A host name or an IP address, 1 to 253 bytes; an IPv6 address without brackets.
    pub fn host(mut self, host: impl Into<String>) -> MetricsEndpoint {
        self.host = host.into();
        self
    }
}

/// Logs, metrics and traces. Defaults: text logs, no metrics endpoint, no trace export.
#[derive(Debug, Clone)]
pub struct Telemetry {
    pub(crate) logs: LogFormat,
    pub(crate) metrics: Option<MetricsEndpoint>,
    pub(crate) otlp_trace_endpoint: Option<String>,
}

impl Telemetry {
    pub fn new() -> Telemetry {
        Telemetry {
            logs: LogFormat::Text,
            metrics: None,
            otlp_trace_endpoint: None,
        }
    }
    pub fn logs(mut self, format: LogFormat) -> Telemetry {
        self.logs = format;
        self
    }
    /// The worker serves its metrics and its health probes at `endpoint`.
    pub fn metrics(mut self, endpoint: MetricsEndpoint) -> Telemetry {
        self.metrics = Some(endpoint);
        self
    }
    pub fn otlp_trace_endpoint(mut self, endpoint: impl Into<String>) -> Telemetry {
        self.otlp_trace_endpoint = Some(endpoint.into());
        self
    }
}

/// What a stored value is, for the value codec.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CodecRole {
    Input,
    Output,
    ErrorData,
    SignalPayload,
    Reply,
    PublishedValue,
    RecordedValue,
    OutputChunk,
    StoredScheduleInput,
    KeyText,
    MatchKeyText,
}

/// The root of the tree whose key protects a value. `Display` gives one text form for a codec that derives one key
/// id and does not branch on the kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodecRoot {
    TaskRun(TaskRunId),
    WorkflowRun(WorkflowRunId),
    /// The root of a `StoredScheduleInput`: the schedule's id, before any run exists.
    Schedule(uuid::Uuid),
    /// The root of the payload and the match key of a signal held in a caller transaction, until the relay delivers
    /// it.
    HeldCall(uuid::Uuid),
}

impl std::fmt::Display for CodecRoot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let core = match self {
            CodecRoot::TaskRun(id) => perennial_core::values::CodecRoot::TaskRun(id.to_core()),
            CodecRoot::WorkflowRun(id) => {
                perennial_core::values::CodecRoot::WorkflowRun(id.to_core())
            }
            CodecRoot::Schedule(id) => perennial_core::values::CodecRoot::Schedule(*id),
            CodecRoot::HeldCall(id) => perennial_core::values::CodecRoot::HeldCall(*id),
        };
        f.write_str(&core.to_text())
    }
}

/// What the codec knows of one value: its role and the root of its tree (one key per tree: an erasure of a tree is
/// one key destroyed).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct CodecContext {
    pub role: CodecRole,
    pub root: CodecRoot,
}

/// What a value codec gives back when it decodes.
#[derive(Debug, Clone)]
pub enum Decoded {
    Bytes(Vec<u8>),
    /// The key of the value's tree was destroyed: a read answers `ValueErased`.
    KeyDestroyed,
}

/// Why a value codec did not encode or decode a value (a key service that is away, an authentication tag that does not
/// match). The refusal of the call holds `message`, and a log can hold it too: write no part of the value into it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodecFailure {
    pub message: String,
}

impl std::fmt::Display for CodecFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for CodecFailure {}

/// A value codec (encryption, compression). A [`CodecFailure`] refuses the call with `DeployError`
/// (`ValueCodecRefused`), whose detail holds the message. A panic is a defect of the codec: it refuses with the same
/// code, and the detail says only that the codec panicked. Every process of the app declares the same codec.
// `decode` answers `Decoded::KeyDestroyed`, a named fact (not `None`).
pub trait ValueCodec: Send + Sync + 'static {
    fn encode(&self, data: &[u8], context: &CodecContext) -> Result<Vec<u8>, CodecFailure>;
    fn decode(&self, data: &[u8], context: &CodecContext) -> Result<Decoded, CodecFailure>;
}

/// The configuration of a client: the database, and what `serve` runs (no worker: a sender-only process). Defaults:
/// `give_up_after` 5 s, no scheduler, no app database, the [`Telemetry`] defaults, no value codec, sends and starts
/// allowed.
pub struct Config {
    pub(crate) database: Database,
    pub(crate) give_up_after: Option<Duration>,
    pub(crate) worker: Option<Worker>,
    pub(crate) scheduler: Option<Scheduler>,
    pub(crate) app_databases: Vec<AppDatabase>,
    pub(crate) telemetry: Telemetry,
    pub(crate) value_codec: Option<std::sync::Arc<dyn ValueCodec>>,
    pub(crate) sends_and_starts_allowed: bool,
}

impl Config {
    pub fn new(database: Database) -> Config {
        Config {
            database,
            give_up_after: None,
            worker: None,
            scheduler: None,
            app_databases: Vec::new(),
            telemetry: Telemetry::new(),
            value_codec: None,
            sends_and_starts_allowed: true,
        }
    }
    /// A write repeats a lost reply and retries a passing fault for at most this long, always with the same run id.
    /// Zero is one try, with no repeat. No call: 5 seconds.
    pub fn give_up_after(mut self, bound: Duration) -> Config {
        self.give_up_after = Some(bound);
        self
    }
    pub fn worker(mut self, worker: Worker) -> Config {
        self.worker = Some(worker);
        self
    }
    pub fn scheduler(mut self, scheduler: Scheduler) -> Config {
        self.scheduler = Some(scheduler);
        self
    }
    pub fn app_database(mut self, database: AppDatabase) -> Config {
        self.app_databases.push(database);
        self
    }
    pub fn telemetry(mut self, telemetry: Telemetry) -> Config {
        self.telemetry = telemetry;
        self
    }
    pub fn value_codec(mut self, codec: impl ValueCodec) -> Config {
        self.value_codec = Some(std::sync::Arc::new(codec));
        self
    }
    /// Every send and start of this client gives `NotSent` / `NotStarted` with `DeployError`
    /// `SendsAndStartsTurnedOff`, for a rolling deploy.
    pub fn refuse_sends_and_starts(mut self) -> Config {
        self.sends_and_starts_allowed = false;
        self
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Checks
// ---------------------------------------------------------------------------------------------------------------------

/// The closed list of configuration, static-check and live-check problem codes.
// The list follows the model: no `AppCallInsideWorkerChildProcess`,
// `SignalPayloadIsEndRequest`, `SignalReplyOnGraph`, `InlineStepHasDeadline`, `InlineStepHasPriority`,
// `BuilderBranchNotRunByCheckInputs`; new `BodyScanBoundReached`
// (findings of `perennial check`, never a refusal at `create`), `GraphCheckInputDoesNotEncode`. A client-only code of the
// model is in the list of its clients only (`catalog_client_only`, with the reason): Rust has
// `BlockingDurableBodyNeedsPanicUnwind` and `ScheduleOptionNotForTarget`, and no code of a mistake that does not compile
// in Rust.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CheckProblemCode {
    NodeIdRepeated,
    NodeIdInvalid,
    NodeValueUsedOutsideInput,
    /// A node reads the outcome or value of a node that is not in its `waits_for`.
    NodeInputNotADependency,
    /// A node reads the value of a node that its `waits_for` does not require to complete.
    NodeValueNotRequiredByWaitsFor,
    NodeOfAnotherBuilder,
    QuorumAboveDependencyCount,
    QuorumNotAboveZero,
    GraphTooManyNodes,
    GraphJoinTreeTooDeep,
    GraphJoinTreeTooLarge,
    GraphBuilderRaisedOnCheckInput,
    SinkNodeNotInEndJoin,
    OutputNodeNotRequiredByEndJoin,
    RunLimitKeyOfAnotherInput,
    RunLimitKeyFieldNotTextOrInteger,
    RunLimitWaitCycle,
    LimitedWorkflowWithoutDeadline,
    SignalNameReserved,
    GraphSignalWaitOfEndRequest,
    SignalMatchKeySizeOutOfRange,
    ErrorCodeTextInvalid,
    ErrorCodeReserved,
    RetryCodeNotDeclaredByTask,
    RetryCodeNamedTwice,
    RetryOnUnhandledMaybeOutcome,
    ValueOutOfBound,
    DurationNotWholeMicroseconds,
    NameInvalid,
    DefinitionReferencedNotListed,
    EndHookTargetNotQueuedTask,
    DefinitionListAboveMaximum,
    DatabaseUrlMalformed,
    PoolerSessionUrlEqualsDatabaseUrl,
    WorkflowPolicyMissing,
    WorkerHasNoChildProcesses,
    WorkerServesNoQueue,
    WakeUpSliceAndLingerNotBelowTimeLimit,
    SelfStopNotAboveBeatInterval,
    ClusterCapWithPrefetch,
    TaskNameRepeated,
    WorkflowVersionListedTwice,
    QueueNameRepeated,
    SignalNameRepeated,
    SignalBufferLimitConflict,
    SignalMatchKeyRuleConflict,
    PublishedValueNameRepeated,
    RunLimitNameRepeated,
    ScheduleNameRepeated,
    WorkflowFormMismatch,
    ScheduleInputDoesNotFit,
    EndHookCountAboveMaximum,
    SignalNotDeclared,
    PublishedValueNotDeclared,
    SleepLongerThanDeadline,
    NodeDefinitionNotInDefinitions,
    NodeDefinitionNotInCandidates,
    NodeQueueNotInDefinitions,
    GraphNestsItselfWithoutWaitsFor,
    ChildNestingCannotEnd,
    RunLimitKeyIsNodeReference,
    NodeInputTooLarge,
    DurationNotAboveZero,
    CertainCrashRetryWithoutLossCodes,
    RetryPolicyHasNoCodes,
    /// (Rust only) The build uses `panic = "abort"`. A blocking durable body suspends by unwinding, and a builder or a
    /// task panic must not end the process.
    // The panic-strategy check covers every Rust app; the model keeps the name.
    BlockingDurableBodyNeedsPanicUnwind,
    /// The program is built with `panic = "abort"`: a panic of a body ends the process, so Perennial cannot record it.
    PanicStrategyIsAbort,
    InlineStepTimeoutNotBelowWakeUpTimeLimit,
    InlineStepOfLimitedTask,
    StepCallNotInDefinitions,
    InlineStepIsolationRefused,
    SentRunNotInDefinitions,
    EndHookCycle,
    EndHookTargetMaximumReached,
    RunLimitKeyOnEndHookTarget,
    PatchNotDeclared,
    InlineStepTaskPublishesValue,
    ScheduleInputTooLarge,
    VersionDefinitionConflict,
    WorkflowFormConflict,
    VersionWithOpenRunsRemoved,
    IdleTransactionTimeoutNotBelowWakeUpTimeLimit,
    StoredOutcomeTypeChanged,
    AwaitedSignalRemoved,
    SignalMatchKeyRuleChanged,
    ReferencedTaskRemoved,
    BuilderWithPendingChildChanged,
    AppDatabaseOutboxMissing,
    AppDatabaseOutboxSchemaOld,
    AppDatabaseOutboxOfAnotherInstallation,
    ConnectionsAboveServerLimit,
    WorkersDisagreeOnTaskMode,
    WorkersDisagreeOnTaskQueueOrOptions,
    WaitingWorkOnUnservedRoute,
    WorkersDisagreeOnClusterSettings,
    WorkersDisagreeOnSchedules,
    RunLimitDefinitionConflict,
    RunLimitLiveMaxOpenDiffersFromInitial,
    TaskRunLimitConflict,
    ScheduleNameOwnedByData,
    ScheduleNameOwnedByOtherSet,
    ChildProcessExitNotSeen,
    SynchronousReplicationOff,
    StatementTimeoutOff,
    PooledSessionLacksPlannerSettings,
    DatabaseServerIdentityNotVerified,
    ServerDefaultIsolationNotReadCommitted,
    ValueCompressionWithoutLz4,
    IdleTransactionTimeoutOff,
    SharedLockTableSmallForBatches,
    ValueCodecCannotDecode,
    TaskRunsWithoutLiveWorker,
    TaskRunsAlone,
    ScheduleStoredInputDoesNotFit,
    /// Live check: this build has no graph builder for a version that still has runs whose graph is not built.
    GraphBuilderRemovedWithUnbuiltRuns,
    /// Live check: an `AppDatabase` is the Perennial database itself.
    AppDatabaseIsEngineDatabase,
    /// Live check: an `AppDatabase` cannot be read, so its outbox cannot be checked.
    AppDatabaseUnreadable,
    /// Live check, a finding: the relay of an `AppDatabase` on a live worker should listen and has no LISTEN now.
    AppDatabaseRelayWithoutListen,
    /// Live check: the server's connection limit cannot be read.
    ServerConnectionLimitUnreadable,
    /// A finding of `perennial check`: a body is above the scan bound (source size or nesting depth).
    BodyScanBoundReached,
    /// A check input of a graph does not encode, so the builder could not run on it.
    GraphCheckInputDoesNotEncode,
    /// A cancel grace on a blocking task with `Execution::Shared`: a thread seat cannot be cancelled. A check of the
    /// core: every client gives it.
    CancelGraceOnBlockingSharedTask,
    /// The worker config has no seat for the execution mode of a task of the definitions, and no isolated seat that
    /// serves it. A core check of the worker config: `create` gives it in every client.
    WorkerHasNoSeatForTaskMode,
    WorkerHasNoDatabaseStepConnections,
    WorkerHasNoScheduler,
    /// The cron expression of a schedule is malformed (a wrong number of fields, an empty term, or a term that is no
    /// number, range or step).
    CronExpressionMalformed,
    /// A duration is not a whole number of seconds (the interval of a schedule).
    DurationNotWholeSeconds,
    /// A join of a graph has no member (a join node with no `waits_for`, or an empty join in a `waits_for`, a nested
    /// join or the end join).
    GraphJoinWithoutMembers,
    /// One level of a join of a graph (a `waits_for` or the end join) names the same node twice.
    GraphJoinMemberRepeated,
    /// The output of the end of a graph is a node that gives no value (a sleep or a join).
    OutputNodeHasNoValue,
    /// A node input reads the value of a node that gives no value (a sleep or a join).
    NodeValueOfNodeWithoutValue,
    /// A window of the cluster settings is not a whole number of days.
    DurationNotWholeDays,
    /// A schedule names an option that its target does not take: an option of the target call (a schedule takes
    /// none), or `priority` or `start_within` on a workflow target.
    ScheduleOptionNotForTarget,
    /// The configuration lists one app database name twice.
    AppDatabaseNameRepeated,
    /// A union of records has two members that a decoder cannot tell apart: one input fits both, and the decoder takes
    /// the first member. The Python and TypeScript clients send the shapes of their record unions to the core check;
    /// the Rust client cannot inspect serde types, so a Rust `#[serde(untagged)]` enum of structs keeps its variants'
    /// required fields disjoint or adds a required literal tag field with different values.
    RecordUnionMembersOverlap,
    /// A code schedule whose input lacks the field that the target's run limit takes its key from
    /// (`InputField`), or holds a value there that is not a canonical key text (or is not a strict JSON object).
    /// The subject names the schedule and the key field.
    ScheduleLimitKeyInvalid,
    /// A durable body or a graph builder has an unnameable step, child or node target, an unreadable body, or passes its
    /// context or its builder on, or a durable body observes another run, without declaring the possible targets in
    /// `.other_target`.
    WaitTargetsNotDeclared,
    /// A name has a character, or a first character, that its form does not allow (a worker name, the name of an app database).
    NameTextInvalid,
    /// A shared task names what it does at a stop request (`on_stop_request`): only an isolated task has the choice.
    OnStopRequestOnSharedTask,
    /// A node of a graph waits for the end of another node (`ended`), and the end join needs that other node to
    /// complete: when it does not complete, the run ends and the waiting node never runs.
    EndedNodeRequiredByEndJoin,
    /// A body or a graph builder declares `.other_target` and has a call whose step, child or node target the check cannot
    /// name: a finding that names the call, because a missing entry of `.other_target` quarantines the run.
    WaitTargetNotNamed,
    /// A task leaves a stop request to its body (`OnStopRequest::LeaveToBody`), and the check finds no `stop_request`
    /// call in the body: a finding, because such a body runs to its end after a cancel.
    StopRequestNotRead,
    /// Held calls were refused at their apply in the last 24 hours: a finding of the live check with the count of each code.
    HeldCallsRefused,
}

impl CheckProblemCode {
    /// The stable UPPER_SNAKE_CASE code text.
    pub fn text(self) -> &'static str {
        crate::mirror::check_problem_code_to_core(self).as_text()
    }
}

/// The severity of a check item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CheckSeverity {
    /// Blocks the start or the deploy.
    Problem,
    /// An advisory finding.
    Finding,
}

/// Why a problem has no place in the user's source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NoSourceCause {
    /// A setting of the database server.
    ServerSetting,
    /// A fact of live workers or runs.
    RuntimeState,
    /// A definition that this build no longer declares.
    RemovedFromThisBuild,
    /// A setting of the build (the Cargo panic strategy).
    BuildSetting,
    /// The client could not read the site.
    NotCaptured,
}

/// A place in a source file of the user's program; `line` and `column` count from 1.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SourceLocation {
    pub file: String,
    pub line: u32,
    pub column: u32,
}

/// A problem with no place in the user's source; `cause` says why.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct NoSourceLocation {
    pub cause: NoSourceCause,
}

/// Where a problem is in the user's source, or why it has no source location.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ProblemLocation {
    /// The place in a source file where the user changes the code.
    AtSource(SourceLocation),
    /// No place in the source; the cause says why.
    NoSource(NoSourceCause),
}

/// One problem or finding: its code, its severity, its subject (a definition or a setting), what happened and where.
/// `remedy` is derived from `code`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ConfigProblem {
    pub code: CheckProblemCode,
    pub severity: CheckSeverity,
    pub subject: CheckSubject,
    pub detail: String,
    pub location: ProblemLocation,
}

/// What a problem or a finding of `create`, `check` or the live check is about (a task, a workflow version, a
/// schedule, a queue, a run limit, a setting), as perennial writes it: `task charge`, `workflow order version 2`,
/// `schedule nightly`. 1 to 1,024 bytes; a longer text is cut and ends with the truncation mark.
// One subject type for problems and findings; its text only (the
// core writes text).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct CheckSubject {
    pub text: String,
}

impl std::fmt::Display for CheckSubject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.text)
    }
}

/// An option of a definition that has a default.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DefaultedOption {
    Queue,
    Retry,
    Retention,
    CancelGrace,
    OutputLimit,
}

impl DefaultedOption {
    /// The text of the option as `check` prints it: `queue`, `retry`, `retention`, `cancel_grace`,
    /// `output_limit`.
    pub fn text(self) -> &'static str {
        match self {
            DefaultedOption::Queue => "queue",
            DefaultedOption::Retry => "retry",
            DefaultedOption::Retention => "retention",
            DefaultedOption::CancelGrace => "cancel_grace",
            DefaultedOption::OutputLimit => "output_limit",
        }
    }
}

impl std::fmt::Display for DefaultedOption {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.text())
    }
}

/// A default that a definition uses: the option, and its value as `check` prints it (`default (priority 50)`,
/// `none (at most one attempt)`, `7 days`, `forever`, `5 s`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct UsedDefault {
    pub option: DefaultedOption,
    pub value: String,
}

/// The defaults that one definition uses: at least one.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct DefinitionDefaults {
    /// The task or the workflow version.
    pub subject: CheckSubject,
    pub used: Vec<UsedDefault>,
}

impl DefinitionDefaults {
    /// The line that `check` prints for one default of this definition: `[DEFAULT] queue (task charge): default
    /// (priority 50)`. The three clients print the same line.
    pub(crate) fn line_of(&self, used: &UsedDefault) -> String {
        format!(
            "[DEFAULT] {} ({}): {}",
            used.option, self.subject, used.value
        )
    }
}

/// `check` passed: the definitions checked and the graph builders run on their check inputs. `findings` lists what does
/// not block (each with `CheckSeverity::Finding`): a body that the check could not read to its end, a target that the
/// check cannot name beside an `.other_target`, and a stop request that a body does not ask for. `defaults` lists the
/// defaults that each definition uses (queue, retry, retention, cancel grace), in the order of the definitions;
/// `Display` prints them, one line each: `[DEFAULT] queue (task charge): default (priority 50)`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct CheckPassed {
    pub definitions: u32,
    pub builders_run: u32,
    pub findings: Vec<ConfigProblem>,
    pub defaults: Vec<DefinitionDefaults>,
}

impl std::fmt::Display for CheckPassed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "check passed: {} definition(s), {} graph builder(s) run",
            self.definitions, self.builders_run
        )?;
        for finding in &self.findings {
            write!(
                f,
                "\n  finding {} [{}]: {}",
                finding.code.text(),
                finding.subject,
                finding.detail
            )?;
        }
        for definition in &self.defaults {
            for used in &definition.used {
                write!(f, "\n{}", definition.line_of(used))?;
            }
        }
        Ok(())
    }
}

/// The checks of `perennial check`, from code, with no worker and no database. A Rust registry is code, so this runs
/// as a test of the app (`definitions_pass_the_check`). A test build unwinds whatever the profile sets, so a test
/// never reports `PANIC_STRATEGY_IS_ABORT` or `BLOCKING_DURABLE_BODY_NEEDS_PANIC_UNWIND`: `Client::create` and the
/// `check` command of the program's own binary read the panic strategy of that binary.
pub fn check(definitions: &Definitions) -> Result<CheckPassed, InvalidConfig> {
    crate::checks::check_definitions_only(
        definitions.registry(),
        crate::compile::PanicStrategy::of_this_build(),
    )
}

// ---------------------------------------------------------------------------------------------------------------------
// Caller transactions
// ---------------------------------------------------------------------------------------------------------------------

/// A statement that failed on the caller's connection, as its driver adapter reports it. `cause` says what is known of
/// the server, and Perennial decides by it whether the call can run again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallerStatementError {
    pub cause: DriverFailureCause,
    /// The text of the server or of the driver.
    pub message: String,
}

/// What the driver knows of a statement that failed on the caller's connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DriverFailureCause {
    /// The database refused the statement. The transaction can only roll back.
    RefusedByDatabase {
        /// The SQLSTATE that the database gave.
        sqlstate: SqlState,
    },
    /// The connection is lost: nothing of its transaction commits. The call answers the cause
    /// `DATABASE_CONNECTION_LOST`.
    ConnectionLost,
    /// The driver failed with no answer of the database, and its connection is not known to be lost: a parameter that it
    /// cannot encode, a cell that it cannot read. The transaction can still be open. The call answers the cause
    /// `CALLER_DRIVER_FAILED`.
    DriverFailed,
}

/// A SQLSTATE of PostgreSQL: five ASCII digits or uppercase letters, such as `23505`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SqlState(perennial_core::client::SqlStateCode);

impl SqlState {
    /// The SQLSTATE that `text` is.
    pub fn parse(text: &str) -> Result<SqlState, SqlStateRefused> {
        use perennial_core::client::SqlStateCodeRefused;
        match perennial_core::client::SqlStateCode::parse(text) {
            Ok(code) => Ok(SqlState(code)),
            Err(SqlStateCodeRefused::WrongLength { given_bytes }) => {
                Err(SqlStateRefused::WrongLength { given_bytes })
            }
            Err(SqlStateCodeRefused::InvalidByte { position }) => {
                Err(SqlStateRefused::InvalidByte { position })
            }
        }
    }

    /// The five characters.
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }

    pub(crate) fn code(self) -> perennial_core::client::SqlStateCode {
        self.0
    }
}

impl std::fmt::Display for SqlState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Why a text is no [`SqlState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlStateRefused {
    /// The text is not five bytes long.
    WrongLength { given_bytes: usize },
    /// The byte at `position` (from 0) is not an ASCII digit or an uppercase letter.
    InvalidByte { position: usize },
}

impl std::fmt::Display for SqlStateRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SqlStateRefused::WrongLength { given_bytes } => {
                write!(f, "a SQLSTATE has 5 bytes; the text has {given_bytes}")
            }
            SqlStateRefused::InvalidByte { position } => write!(
                f,
                "byte {position} of a SQLSTATE must be an ASCII digit or an uppercase letter"
            ),
        }
    }
}

impl std::error::Error for SqlStateRefused {}

/// The caller's own async driver connection, in an open transaction. Parameters use PostgreSQL `$1, $2, ...`.
///
/// The server reads each parameter text by the type that the statement gives it. It refuses a text that does not fit the
/// type with its SQLSTATE (`22P02` for a text that is no number), and the transaction is then aborted: it can only roll back. The
/// adapter for `sqlx` reads the text before it sends the statement: its failure is [`DriverFailureCause::DriverFailed`],
/// and the transaction goes on. A call of Perennial on the connection that meets such a failure answers
/// `CALLER_DRIVER_FAILED`, and the transaction can only roll back.
pub trait CallerConnection: Send {
    /// Executes a statement and answers the number of rows affected.
    fn execute(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> impl Future<Output = Result<u64, CallerStatementError>> + Send;
    /// Runs a query and answers rows of column text values (`None` for SQL NULL).
    fn query(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> impl Future<Output = Result<Vec<Vec<Option<String>>>, CallerStatementError>> + Send;
}

/// The connection of a database step body: its statements and its caller-transaction calls run in the transaction
/// of the step, which commits or rolls back with the step. A statement that controls the transaction (`COMMIT`,
/// `ROLLBACK`, `SAVEPOINT`) is refused: the end of the step owns the transaction.
///
/// A statement whose future the body drops (a timer around it fired) runs to its end when it had started, and its
/// writes commit with the step. A dropped statement that had not started when the body ends does not run.
///
/// Each parameter goes to the server with its own type ([`SqlValue`]). A value of an answered row has one of the types of
/// [`SqlValue`]: cast a column of another type in the statement (`SELECT balance::text ...`, `ids::text`). One statement
/// answers at most 10,000 rows.
#[derive(Debug)]
pub struct StepConnection {
    requests: crate::step_connection::StepRequests,
}

impl StepConnection {
    /// The connection that serves its statements and caller calls through `requests`.
    pub(crate) fn of_requests(requests: crate::step_connection::StepRequests) -> StepConnection {
        StepConnection { requests }
    }

    /// The channel of the service loop of this step.
    pub(crate) fn requests(&self) -> &crate::step_connection::StepRequests {
        &self.requests
    }
}

impl StepConnection {
    /// Runs one statement and answers its rows and the row count of its command.
    pub async fn execute(
        &mut self,
        statement: &str,
        params: &[SqlValue],
    ) -> Result<StatementAnswer, DatabaseStatementFailed> {
        self.requests.run_statement(statement, params).await
    }
}

/// The connection of a [`CallerTransaction`]: the connection of a driver ([`CallerConnection`]), or the
/// [`StepConnection`] of a database step. Sealed: an application implements `CallerConnection` for its driver.
pub trait TransactionConnection: transaction_connection::Sealed + Send {}

impl<C: CallerConnection> TransactionConnection for C {}
impl TransactionConnection for StepConnection {}

pub(crate) mod transaction_connection {
    use super::{CallerConnection, StepConnection};

    // The driver of a transaction whose calls run on a connection of the caller.
    pub trait Sealed {
        type Driver: CallerConnection;
        /// The driver connection. `None`: the calls run on the transaction of a database step.
        fn driver(&mut self) -> Option<&mut Self::Driver>;
    }

    impl<C: CallerConnection> Sealed for C {
        type Driver = C;
        fn driver(&mut self) -> Option<&mut C> {
            Some(self)
        }
    }

    impl Sealed for StepConnection {
        type Driver = NoDriver;
        fn driver(&mut self) -> Option<&mut NoDriver> {
            None
        }
    }

    /// The driver that a database step does not have. No value of it exists.
    #[derive(Debug)]
    pub enum NoDriver {}

    impl CallerConnection for NoDriver {
        async fn execute(
            &mut self,
            _statement: &str,
            _params: &[&str],
        ) -> Result<u64, super::CallerStatementError> {
            match *self {}
        }
        async fn query(
            &mut self,
            _statement: &str,
            _params: &[&str],
        ) -> Result<Vec<Vec<Option<String>>>, super::CallerStatementError> {
            match *self {}
        }
    }
}

/// The caller's own transaction on the Perennial database. Its two objects say when a call takes effect:
/// [`now`](CallerTransaction::now) writes the call in the transaction, and
/// [`after_commit`](CallerTransaction::after_commit) holds the call, which Perennial applies after the commit. There is no
/// `Maybe…`: the caller's commit decides. A failed call leaves the transaction able only to roll back (Perennial runs a
/// statement that fails on purpose), so the row and the run are stored together, or not at all. It has no `Drop`: the
/// caller's driver transaction commits or rolls back, and the borrow ends at the last call.
pub struct CallerTransaction<'c, C: TransactionConnection = StepConnection> {
    // Always a borrow. The transaction of a driver has a destructor: a field that can own a `C` would make it a part
    // of the destructor of this type, and the borrow would then last until the end of the scope.
    connection: &'c mut C,
    route: TransactionRoute,
}

/// Where the caller operations of a [`CallerTransaction`] run.
#[derive(Clone)]
pub(crate) enum TransactionRoute {
    /// On the caller's connection, through the link of the client.
    Client(Arc<ClientShared>),
    /// On the transaction of a database step, through the service loop of the step.
    Step {
        specs: Arc<CallSpecs>,
        requests: crate::step_connection::StepRequests,
    },
}

impl<C: TransactionConnection> CallerTransaction<'_, C> {
    /// The route of the next call: the caller's connection or the transaction of the step.
    fn route(&mut self) -> crate::caller_calls::Route<'_, C::Driver> {
        match &self.route {
            TransactionRoute::Client(shared) => match self.connection.driver() {
                Some(connection) => crate::caller_calls::Route::Client { shared, connection },
                None => crate::link::defect(
                    "caller transaction".to_owned(),
                    "a transaction of the client has the connection of a database step".to_owned(),
                ),
            },
            TransactionRoute::Step { specs, requests } => {
                crate::caller_calls::Route::Step { specs, requests }
            }
        }
    }
}

// The constructors that only the crate uses. They sit in blocks that the generator of the blocking forms
// (`scripts/gen_blocking.py`) does not copy.
impl<'c, K: TransactionConnection> CallerTransaction<'c, K> {
    /// The transaction over `connection`, whose calls take `route`.
    pub(crate) fn over(connection: &'c mut K, route: TransactionRoute) -> CallerTransaction<'c, K> {
        CallerTransaction { connection, route }
    }
}

impl<'c> CallerTransaction<'c, StepConnection> {
    /// The transaction of a database step body: its calls run on the transaction of the step, which commits or rolls
    /// back with the step. `connection` is the connection of the step.
    pub(crate) fn of_step(
        specs: Arc<CallSpecs>,
        connection: &'c mut StepConnection,
    ) -> CallerTransaction<'c, StepConnection> {
        let requests = connection.requests().clone();
        CallerTransaction::over(connection, TransactionRoute::Step { specs, requests })
    }
}

impl<'c, C: TransactionConnection> CallerTransaction<'c, C> {
    /// The driver connection of this open transaction.
    pub fn connection(&mut self) -> &mut C {
        self.connection
    }
    /// The calls that are written in this transaction: `send`, `start`, `send_batch`, `start_batch` and `rerun`.
    pub fn now(&mut self) -> CallsNow<'_, C> {
        CallsNow {
            route: self.route(),
        }
    }
    /// The calls that Perennial applies after this transaction commits: every keyed call and every signal.
    pub fn after_commit(&mut self) -> CallsAfterCommit<'_, C> {
        CallsAfterCommit {
            route: self.route(),
        }
    }
}

/// `tx.now()`: the calls that Perennial writes in the caller's transaction (`…OnCommit`). The run exists if and only if the
/// transaction commits, and a refusal comes before the commit. A new run with no key is written there: a send, a start, a
/// batch of each, and a rerun. Every other call is in `tx.after_commit()`. Nothing of the run executes at the call: a
/// worker takes it after the commit.
pub struct CallsNow<'t, C: TransactionConnection = StepConnection> {
    route: crate::caller_calls::Route<'t, C::Driver>,
}

impl<'t, C: TransactionConnection> CallsNow<'t, C> {
    pub async fn send<In: Value, T: Value, E: PerennialError>(
        &mut self,
        call: TaskCall<In, T, E>,
    ) -> Result<SentOnCommit<TaskRunRef<In, T, E>>, TxSendReason> {
        let run = crate::caller_calls::send_written::<C::Driver, In, T, E, TxSendReason>(
            &mut self.route,
            &call,
        )
        .await?;
        Ok(SentOnCommit { run })
    }
    /// 1 to 1,000 unkeyed sends.
    pub async fn send_batch<In: Value, T: Value, E: PerennialError>(
        &mut self,
        calls: Vec<TaskCall<In, T, E>>,
    ) -> Result<BatchSentOnCommit<TaskRunRef<In, T, E>>, TxBatchSendReason> {
        let items: Vec<(&TaskCall<In, T, E>, Option<&Once>)> =
            calls.iter().map(|call| (call, None)).collect();
        let runs =
            crate::caller_calls::send_batch_written::<C::Driver, In, T, E, TxBatchSendReason>(
                &mut self.route,
                &items,
            )
            .await?;
        Ok(BatchSentOnCommit { runs })
    }
    pub async fn start<S: StartCall>(
        &mut self,
        call: S,
    ) -> Result<StartedOnCommit<S::Run>, TxStartReason> {
        let run = crate::caller_calls::start_written::<C::Driver, S, TxStartReason>(
            &mut self.route,
            &call,
        )
        .await?;
        Ok(StartedOnCommit { run })
    }
    /// 1 to 1,000 unkeyed starts.
    pub async fn start_batch<S: StartCall>(
        &mut self,
        calls: Vec<S>,
    ) -> Result<BatchStartedOnCommit<S::Run>, TxBatchStartReason> {
        let items: Vec<(&S, Option<&Once>)> = calls.iter().map(|call| (call, None)).collect();
        let runs = crate::caller_calls::start_batch_written::<C::Driver, S, TxBatchStartReason>(
            &mut self.route,
            &items,
        )
        .await?;
        Ok(BatchStartedOnCommit { runs })
    }
    pub async fn rerun<R: RunRef>(
        &mut self,
        source: &R,
        reason: &str,
    ) -> Result<RerunOnCommit<R>, R::TransactionRerunReason> {
        let run = crate::caller_calls::rerun_written::<C::Driver, R, R::TransactionRerunReason>(
            &mut self.route,
            source,
            reason,
        )
        .await?;
        Ok(RerunOnCommit { run })
    }
}

/// `tx.after_commit()`: the held calls (`…Held`). The transaction stores the call, and Perennial applies it after the commit.
/// The apply can refuse the call when the transaction has already committed: `held_answer` reads its answer. A rollback
/// leaves no call.
pub struct CallsAfterCommit<'t, C: TransactionConnection = StepConnection> {
    route: crate::caller_calls::Route<'t, C::Driver>,
}

impl<'t, C: TransactionConnection> CallsAfterCommit<'t, C> {
    pub async fn send_keyed<In: Value, T: Value, E: PerennialError>(
        &mut self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> Result<
        SendHeld<TaskRunRef<In, T, E>, HeldKeyedSend<TaskRunRef<In, T, E>>>,
        TxKeyedSendReason,
    > {
        let (run, text) = crate::caller_calls::send_held::<C::Driver, In, T, E, TxKeyedSendReason>(
            &mut self.route,
            perennial_core::operations::wire::families::caller::database::CallerDatabaseWire::Engine,
            &call,
            Some(&key),
        )
        .await?;
        Ok(SendHeld {
            call: HeldKeyedSend::of_text(text, Some(run.clone())),
            run,
        })
    }
    /// 1 to 1,000 keyed sends.
    pub async fn send_batch_keyed<In: Value, T: Value, E: PerennialError>(
        &mut self,
        items: Vec<(TaskCall<In, T, E>, Once)>,
    ) -> Result<
        SendBatchHeld<TaskRunRef<In, T, E>, HeldKeyedBatchSend<TaskRunRef<In, T, E>>>,
        TxKeyedBatchSendReason,
    > {
        let refs: Vec<(&TaskCall<In, T, E>, Option<&Once>)> =
            items.iter().map(|(call, key)| (call, Some(key))).collect();
        let (runs, text) = crate::caller_calls::send_batch_held::<
            C::Driver,
            In,
            T,
            E,
            TxKeyedBatchSendReason,
        >(
            &mut self.route,
            perennial_core::operations::wire::families::caller::database::CallerDatabaseWire::Engine,
            &refs,
        )
        .await?;
        Ok(SendBatchHeld {
            call: HeldKeyedBatchSend::of_text(text, runs.first().cloned()),
            runs,
        })
    }
    pub async fn start_keyed<S: StartCall>(
        &mut self,
        call: S,
        key: Once,
    ) -> Result<StartHeld<S::Run, HeldKeyedStart<S::Run>>, TxKeyedStartReason> {
        let (run, text) = crate::caller_calls::start_held::<C::Driver, S, TxKeyedStartReason>(
            &mut self.route,
            perennial_core::operations::wire::families::caller::database::CallerDatabaseWire::Engine,
            &call,
            Some(&key),
        )
        .await?;
        Ok(StartHeld {
            call: HeldKeyedStart::of_text(text, Some(run.clone())),
            run,
        })
    }
    pub async fn start_batch_keyed<S: StartCall>(
        &mut self,
        items: Vec<(S, Once)>,
    ) -> Result<StartBatchHeld<S::Run, HeldKeyedBatchStart<S::Run>>, TxBatchStartReason> {
        let refs: Vec<(&S, Option<&Once>)> =
            items.iter().map(|(call, key)| (call, Some(key))).collect();
        let (runs, text) = crate::caller_calls::start_batch_held::<
            C::Driver,
            S,
            TxBatchStartReason,
        >(
            &mut self.route,
            perennial_core::operations::wire::families::caller::database::CallerDatabaseWire::Engine,
            &refs,
        )
        .await?;
        Ok(StartBatchHeld {
            call: HeldKeyedBatchStart::of_text(text, runs.first().cloned()),
            runs,
        })
    }
    /// The signal finds its run at the apply, so a signal to a run that this transaction starts arrives after
    /// the commit.
    pub async fn signal<W: WorkflowRef, P: Value, R: Send + 'static, K: SignalRepair>(
        &mut self,
        run: &W,
        signal: SignalCall<P, R, K>,
    ) -> Result<SignalHeld<R>, TxSignalReason> {
        let text = crate::caller_calls::signal_held::<C::Driver, W, P, R, K, TxSignalReason>(
            &mut self.route,
            perennial_core::operations::wire::families::caller::database::CallerDatabaseWire::Engine,
            run,
            signal,
        )
        .await?;
        Ok(SignalHeld {
            call: HeldSignal::of_text(text),
        })
    }
    /// Held: signals the key's open run, or starts a run with the key and the signal when the key names no run, after
    /// the commit. The dedup key is optional here: the commit decides whether the call exists, and `app.held_answer`
    /// reads it.
    pub async fn signal_or_start<S: StartCall, P: Value, R: Send + 'static, K: SignalRepair>(
        &mut self,
        call: S,
        key: Once,
        signal: SignalCall<P, R, K>,
    ) -> Result<SignalOrStartHeld<S::Run, R>, TxSignalOrStartReason> {
        let (run, text) = crate::caller_calls::signal_or_start_held::<
            C::Driver,
            S,
            P,
            R,
            K,
            TxSignalOrStartReason,
        >(
            &mut self.route,
            perennial_core::operations::wire::families::caller::database::CallerDatabaseWire::Engine,
            &call,
            &key,
            signal,
        )
        .await?;
        Ok(SignalOrStartHeld {
            call: HeldSignalOrStart::of_text(text, Some(run.clone())),
            run,
        })
    }
    pub async fn rerun_keyed<R: RunRef>(
        &mut self,
        source: &R,
        key: Once,
        reason: &str,
    ) -> Result<RerunHeld<R, HeldKeyedRerun<R>>, TxKeyedRerunReason> {
        let (run, text) = crate::caller_calls::rerun_held::<C::Driver, R, TxKeyedRerunReason>(
            &mut self.route,
            perennial_core::operations::wire::families::caller::database::CallerDatabaseWire::Engine,
            source,
            Some(&key),
            reason,
        )
        .await?;
        Ok(RerunHeld {
            call: HeldKeyedRerun::of_text(text, Some(run.clone())),
            run,
        })
    }
}

/// The caller's own transaction on a separate [`AppDatabase`] (`transaction_in`). It has only
/// [`after_commit`](OutboxTransaction::after_commit): no call can be a part of the commit of another database. Nothing is
/// written when the caller rolls back.
pub struct OutboxTransaction<'c, C: CallerConnection> {
    // Always a borrow, as in [`CallerTransaction`].
    connection: &'c mut C,
    shared: Arc<ClientShared>,
    app_database: String,
}

// The constructor that only the crate uses, in a block that the generator of the blocking forms does not copy.
impl<'c, K: CallerConnection> OutboxTransaction<'c, K> {
    /// The transaction over `connection`, whose calls are held in the outbox of `app_database`.
    pub(crate) fn over(
        connection: &'c mut K,
        shared: Arc<ClientShared>,
        app_database: String,
    ) -> OutboxTransaction<'c, K> {
        OutboxTransaction {
            connection,
            shared,
            app_database,
        }
    }
}

/// The database of an outbox transaction as the caller operations of the core name it.
fn app_database_wire(
    name: &str,
) -> perennial_core::operations::wire::families::caller::database::CallerDatabaseWire {
    perennial_core::operations::wire::families::caller::database::CallerDatabaseWire::App(
        name.to_owned(),
    )
}

impl<'c, C: CallerConnection> OutboxTransaction<'c, C> {
    /// The driver connection of this open transaction.
    pub fn connection(&mut self) -> &mut C {
        self.connection
    }
    /// The calls that Perennial applies after this transaction commits.
    pub fn after_commit(&mut self) -> OutboxCallsAfterCommit<'_, C> {
        OutboxCallsAfterCommit {
            route: crate::caller_calls::Route::Client {
                shared: &self.shared,
                connection: &mut *self.connection,
            },
            app_database: &self.app_database,
        }
    }
}

/// `tx.after_commit()` of a transaction on an app database: every call writes one outbox row and is held (`…Held`). Perennial
/// applies it on the Perennial database after the commit. The apply can refuse the call: `held_answer` reads its answer.
pub struct OutboxCallsAfterCommit<'t, C: CallerConnection> {
    route: crate::caller_calls::Route<'t, C>,
    app_database: &'t str,
}

impl<'t, C: CallerConnection> OutboxCallsAfterCommit<'t, C> {
    pub async fn send<In: Value, T: Value, E: PerennialError>(
        &mut self,
        call: TaskCall<In, T, E>,
    ) -> Result<SendHeld<TaskRunRef<In, T, E>>, OutboxCallReason> {
        let database = app_database_wire(self.app_database);
        let (run, text) = crate::caller_calls::send_held::<C, In, T, E, OutboxCallReason>(
            &mut self.route,
            database,
            &call,
            None,
        )
        .await?;
        Ok(SendHeld {
            call: HeldSend::of_text(text, Some(run.clone())),
            run,
        })
    }
    pub async fn send_keyed<In: Value, T: Value, E: PerennialError>(
        &mut self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> Result<SendHeld<TaskRunRef<In, T, E>, HeldKeyedSend<TaskRunRef<In, T, E>>>, OutboxCallReason>
    {
        let database = app_database_wire(self.app_database);
        let (run, text) = crate::caller_calls::send_held::<C, In, T, E, OutboxCallReason>(
            &mut self.route,
            database,
            &call,
            Some(&key),
        )
        .await?;
        Ok(SendHeld {
            call: HeldKeyedSend::of_text(text, Some(run.clone())),
            run,
        })
    }
    pub async fn send_batch<In: Value, T: Value, E: PerennialError>(
        &mut self,
        calls: Vec<TaskCall<In, T, E>>,
    ) -> Result<SendBatchHeld<TaskRunRef<In, T, E>>, OutboxBatchReason> {
        let database = app_database_wire(self.app_database);
        let items: Vec<(&TaskCall<In, T, E>, Option<&Once>)> =
            calls.iter().map(|call| (call, None)).collect();
        let (runs, text) = crate::caller_calls::send_batch_held::<C, In, T, E, OutboxBatchReason>(
            &mut self.route,
            database,
            &items,
        )
        .await?;
        Ok(SendBatchHeld {
            call: HeldBatchSend::of_text(text, runs.first().cloned()),
            runs,
        })
    }
    pub async fn send_batch_keyed<In: Value, T: Value, E: PerennialError>(
        &mut self,
        items: Vec<(TaskCall<In, T, E>, Once)>,
    ) -> Result<
        SendBatchHeld<TaskRunRef<In, T, E>, HeldKeyedBatchSend<TaskRunRef<In, T, E>>>,
        OutboxBatchReason,
    > {
        let database = app_database_wire(self.app_database);
        let refs: Vec<(&TaskCall<In, T, E>, Option<&Once>)> =
            items.iter().map(|(call, key)| (call, Some(key))).collect();
        let (runs, text) = crate::caller_calls::send_batch_held::<C, In, T, E, OutboxBatchReason>(
            &mut self.route,
            database,
            &refs,
        )
        .await?;
        Ok(SendBatchHeld {
            call: HeldKeyedBatchSend::of_text(text, runs.first().cloned()),
            runs,
        })
    }
    pub async fn start<S: StartCall>(
        &mut self,
        call: S,
    ) -> Result<StartHeld<S::Run>, OutboxCallReason> {
        let database = app_database_wire(self.app_database);
        let (run, text) = crate::caller_calls::start_held::<C, S, OutboxCallReason>(
            &mut self.route,
            database,
            &call,
            None,
        )
        .await?;
        Ok(StartHeld {
            call: HeldStart::of_text(text, Some(run.clone())),
            run,
        })
    }
    pub async fn start_keyed<S: StartCall>(
        &mut self,
        call: S,
        key: Once,
    ) -> Result<StartHeld<S::Run, HeldKeyedStart<S::Run>>, OutboxCallReason> {
        let database = app_database_wire(self.app_database);
        let (run, text) = crate::caller_calls::start_held::<C, S, OutboxCallReason>(
            &mut self.route,
            database,
            &call,
            Some(&key),
        )
        .await?;
        Ok(StartHeld {
            call: HeldKeyedStart::of_text(text, Some(run.clone())),
            run,
        })
    }
    pub async fn start_batch<S: StartCall>(
        &mut self,
        calls: Vec<S>,
    ) -> Result<StartBatchHeld<S::Run>, OutboxBatchReason> {
        let database = app_database_wire(self.app_database);
        let items: Vec<(&S, Option<&Once>)> = calls.iter().map(|call| (call, None)).collect();
        let (runs, text) = crate::caller_calls::start_batch_held::<C, S, OutboxBatchReason>(
            &mut self.route,
            database,
            &items,
        )
        .await?;
        Ok(StartBatchHeld {
            call: HeldBatchStart::of_text(text, runs.first().cloned()),
            runs,
        })
    }
    pub async fn start_batch_keyed<S: StartCall>(
        &mut self,
        items: Vec<(S, Once)>,
    ) -> Result<StartBatchHeld<S::Run, HeldKeyedBatchStart<S::Run>>, OutboxBatchReason> {
        let database = app_database_wire(self.app_database);
        let refs: Vec<(&S, Option<&Once>)> =
            items.iter().map(|(call, key)| (call, Some(key))).collect();
        let (runs, text) = crate::caller_calls::start_batch_held::<C, S, OutboxBatchReason>(
            &mut self.route,
            database,
            &refs,
        )
        .await?;
        Ok(StartBatchHeld {
            call: HeldKeyedBatchStart::of_text(text, runs.first().cloned()),
            runs,
        })
    }
    pub async fn signal<W: WorkflowRef, P: Value, R: Send + 'static, K: SignalRepair>(
        &mut self,
        run: &W,
        signal: SignalCall<P, R, K>,
    ) -> Result<SignalHeld<R>, OutboxCallReason> {
        let database = app_database_wire(self.app_database);
        let text = crate::caller_calls::signal_held::<C, W, P, R, K, OutboxCallReason>(
            &mut self.route,
            database,
            run,
            signal,
        )
        .await?;
        Ok(SignalHeld {
            call: HeldSignal::of_text(text),
        })
    }
    /// Held: signals the key's open run, or starts a run with the key and the signal when the key names no run, after
    /// the commit. The dedup key is optional here: the commit decides whether the call exists, and `app.held_answer`
    /// reads it.
    pub async fn signal_or_start<S: StartCall, P: Value, R: Send + 'static, K: SignalRepair>(
        &mut self,
        call: S,
        key: Once,
        signal: SignalCall<P, R, K>,
    ) -> Result<SignalOrStartHeld<S::Run, R>, OutboxCallReason> {
        let database = app_database_wire(self.app_database);
        let (run, text) = crate::caller_calls::signal_or_start_held::<
            C,
            S,
            P,
            R,
            K,
            OutboxCallReason,
        >(&mut self.route, database, &call, &key, signal)
        .await?;
        Ok(SignalOrStartHeld {
            call: HeldSignalOrStart::of_text(text, Some(run.clone())),
            run,
        })
    }
    pub async fn rerun<R: RunRef>(
        &mut self,
        source: &R,
        reason: &str,
    ) -> Result<RerunHeld<R>, OutboxCallReason> {
        let database = app_database_wire(self.app_database);
        let (run, text) = crate::caller_calls::rerun_held::<C, R, OutboxCallReason>(
            &mut self.route,
            database,
            source,
            None,
            reason,
        )
        .await?;
        Ok(RerunHeld {
            call: HeldRerun::of_text(text, Some(run.clone())),
            run,
        })
    }
    pub async fn rerun_keyed<R: RunRef>(
        &mut self,
        source: &R,
        key: Once,
        reason: &str,
    ) -> Result<RerunHeld<R, HeldKeyedRerun<R>>, OutboxCallReason> {
        let database = app_database_wire(self.app_database);
        let (run, text) = crate::caller_calls::rerun_held::<C, R, OutboxCallReason>(
            &mut self.route,
            database,
            source,
            Some(&key),
            reason,
        )
        .await?;
        Ok(RerunHeld {
            call: HeldKeyedRerun::of_text(text, Some(run.clone())),
            run,
        })
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Sub-surfaces
// ---------------------------------------------------------------------------------------------------------------------

/// The page that a list call asks for: the first page, or the page after a cursor. `size`: 1 to 1,000.
#[derive(Debug, Clone)]
pub struct PageRequest {
    size: u32,
    after: Option<PageCursor>,
}

impl PageRequest {
    /// The size that the page asks for.
    pub(crate) fn size(&self) -> u32 {
        self.size
    }
    /// The cursor that the page starts after; `None` for the first page.
    pub(crate) fn after_cursor(&self) -> Option<&PageCursor> {
        self.after.as_ref()
    }
    pub fn first(size: u32) -> PageRequest {
        PageRequest { size, after: None }
    }
    pub fn after(cursor: PageCursor, size: u32) -> PageRequest {
        PageRequest {
            size,
            after: Some(cursor),
        }
    }
}

/// Schedules at run time. A schedule is declared in code (`Definitions::schedules`) or made at run time with
/// `schedules().create` (owned by data). `reason`: 1 to 1,024 bytes, kept with the command.
#[derive(Debug, Clone)]
pub struct Schedules {
    shared: Arc<ClientShared>,
}

impl Schedules {
    /// Creates a schedule that data owns. The schedule value is the same as a code schedule.
    pub async fn create(&self, schedule: Schedule, reason: &str) -> ScheduleCreateOutcome {
        crate::surfaces::schedule_create(&self.shared, schedule, reason).await
    }
    /// Changes a schedule that data owns to `schedule` (found by its name).
    // `change` takes the same `Schedule` value as `create` (v9: every field as an argument).
    pub async fn change(
        &self,
        schedule: Schedule,
        reason: &str,
    ) -> ScheduleChangeOutcome<ScheduleChangeReason> {
        crate::surfaces::schedule_change(&self.shared, schedule, reason).await
    }
    pub async fn remove(
        &self,
        name: &str,
        reason: &str,
    ) -> ScheduleChangeOutcome<ScheduleRemoveReason> {
        crate::surfaces::schedule_remove(&self.shared, name, reason).await
    }
    /// Pauses the schedule: it fires no run until `resume`.
    pub async fn pause(&self, name: &str, reason: &str) -> CommandOutcome<SchedulePauseReason> {
        crate::surfaces::schedule_pause(&self.shared, name, reason).await
    }
    /// Resumes a paused schedule. The fire times that passed during the pause follow the schedule's `catch_up`: the
    /// newest `catch_up` of them fire once each, oldest first; the older ones are skipped and counted
    /// (`skipped_before` of the next fire).
    pub async fn resume(&self, name: &str, reason: &str) -> CommandOutcome<SchedulePauseReason> {
        crate::surfaces::schedule_resume(&self.shared, name, reason).await
    }
    /// Fires one fire time by hand; the manual fire and the scheduled fire of that time are one run.
    pub async fn fire(
        &self,
        name: &str,
        fire_time: Timestamp,
        reason: &str,
    ) -> ScheduleFireOutcome {
        crate::surfaces::schedule_fire(&self.shared, name, fire_time, reason).await
    }
    pub async fn state(&self, name: &str) -> Result<ScheduleState, ScheduleReadReason> {
        crate::surfaces::schedule_state(&self.shared, name).await
    }
    /// The fire history of a schedule, bounded to `[from, to]` when given.
    pub async fn fires(
        &self,
        name: &str,
        from: Option<Timestamp>,
        to: Option<Timestamp>,
        page: PageRequest,
    ) -> Result<Page<Fire>, ScheduleFiresReadReason> {
        crate::surfaces::schedule_fires(&self.shared, name, from, to, page).await
    }
}

/// Queues at run time.
#[derive(Debug, Clone)]
pub struct Queues {
    shared: Arc<ClientShared>,
}

impl Queues {
    pub async fn state(&self, name: &str) -> Result<QueueState, QueueReadReason> {
        crate::commands::queue_state(&self.shared, name).await
    }
    pub async fn pause(&self, name: &str, reason: &str) -> CommandOutcome<QueueCommandReason> {
        crate::commands::queue_pause(&self.shared, name, reason).await
    }
    pub async fn resume(&self, name: &str, reason: &str) -> CommandOutcome<QueueCommandReason> {
        crate::commands::queue_resume(&self.shared, name, reason).await
    }
}

/// Where the attempts of a task run. A task that crashes shared child processes is found by the engine and runs alone.
#[derive(Debug, Clone)]
pub struct Tasks {
    shared: Arc<ClientShared>,
}

impl Tasks {
    /// Where the attempts of the task run.
    pub async fn state(&self, name: &str) -> Result<TaskState, TaskStateReadReason> {
        crate::commands::task_state(&self.shared, name).await
    }
    /// Every new attempt of the task runs alone in an isolated child process, until `share_again`. Attempts that run now
    /// go on where they are.
    pub async fn run_alone(&self, name: &str, reason: &str) -> CommandOutcome<TaskCommandReason> {
        crate::commands::task_run_alone(&self.shared, name, reason).await
    }
    /// The attempts of the task share a process again, and nothing is known against it. For use after a repair.
    pub async fn share_again(&self, name: &str, reason: &str) -> CommandOutcome<TaskCommandReason> {
        crate::commands::task_share_again(&self.shared, name, reason).await
    }
}

/// Which key of a run limit `limits().list_runs` reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LimitKey<'a> {
    /// Every key of the limit (or the whole unkeyed limit).
    All,
    /// A text key of a limit keyed by an input field (`RunLimit::per_key`).
    Text(&'a str),
    /// An integer key of a limit keyed by an input field (`RunLimit::per_key`).
    Int(i64),
    /// The runs made by one run (`RunLimit::per_creating_run`).
    CreatingRun(RunId),
    /// The runs made outside every run: top-level, scheduled and rerun runs (`RunLimit::per_creating_run`).
    CreatedByNoRun,
}

/// Run limits at run time.
#[derive(Debug, Clone)]
pub struct Limits {
    shared: Arc<ClientShared>,
}

impl Limits {
    pub async fn set_max_open(
        &self,
        name: &str,
        max_open: u32,
        reason: &str,
    ) -> LimitSetMaxOpenOutcome {
        crate::commands::limit_set_max_open(&self.shared, name, max_open, reason).await
    }
    pub async fn state(&self, name: &str) -> Result<RunLimitState, LimitReadReason> {
        crate::commands::limit_state(&self.shared, name).await
    }
    /// The runs that hold or wait for places of `name`, by `key`, and by `role` (`None`: both roles). A key of the
    /// wrong kind for the limit gives `InvalidCall` (`RunLimitHasNoKeyField`, `RunLimitNotKeyedByCreatingRun`).
    pub async fn list_runs(
        &self,
        name: &str,
        key: LimitKey<'_>,
        role: Option<LimitRole>,
        page: PageRequest,
    ) -> Result<RunPage, LimitRunsReadReason> {
        crate::commands::limit_list_runs(&self.shared, name, key, role, page).await
    }
}

/// The event feed: every run event in transaction order, for registered readers.
#[derive(Debug, Clone)]
pub struct Feed {
    shared: Arc<ClientShared>,
}

impl Feed {
    /// Registers a feed reader. A `FeedStart::After` position is exclusive. Retention keeps unread events up to
    /// `max_lag` (1 minute or more, no maximum); after that `acknowledge_and_read` can answer `FeedGap`.
    pub async fn register(
        &self,
        name: &str,
        start: FeedStart,
        max_lag: Duration,
    ) -> FeedRegisterOutcome {
        crate::surfaces::feed_register(&self.shared, name, start, max_lag).await
    }
    pub async fn unregister(&self, name: &str) -> FeedUnregisterOutcome {
        crate::surfaces::feed_unregister(&self.shared, name).await
    }
    /// Acknowledges the events up to `acknowledge_to`, then reads at most 1,000 events after it, in feed order.
    /// Retention may drop every event up to `acknowledge_to`: pass only the position of the last event that you
    /// processed. Every event has its own position: a reader that saves the position of an event and crashes passes it as `acknowledge_to` and goes
    /// on at the next event, with no event lost or repeated.
    /// `max_wait`: 0 or above, no maximum. Zero gives what is there now.
    pub async fn acknowledge_and_read(
        &self,
        name: &str,
        acknowledge_to: &FeedPosition,
        max_wait: Duration,
    ) -> FeedReadOutcome {
        crate::surfaces::feed_read(&self.shared, name, acknowledge_to, max_wait).await
    }
    pub async fn current_position(&self) -> Result<FeedPosition, OpsReadReason> {
        crate::surfaces::feed_current_position(&self.shared).await
    }
}

/// What one caller of the web UI may do.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WebAccessLevel {
    /// The answer is 403, and it tells nothing about the database.
    NoAccess,
    /// The caller reads the runs and their values, and gives no command.
    View,
    /// The caller also gives commands, when the web UI was made with `allow_commands` true.
    ViewAndCommand,
}

/// The rule of [`WebAccess::checked_by`] could not decide, for example because a session store is down. The caller gets 503
/// `ACCESS_RULE_FAILED`. The log gets `cause` once, and the caller never.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccessRuleFailed {
    pub cause: String,
}

/// One request of the web UI, for the rule of [`WebAccess::checked_by`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebAccessRequest {
    pub method: String,
    /// The path below the mount, such as `/api/tasks`, percent-encoded and with no query.
    pub path: String,
    /// Each name is in lower case. The values of a name that the request gives more than once are joined.
    pub headers: BTreeMap<String, String>,
}

/// Who reaches the web UI: [`WebAccess::checked_by`] or [`WebAccess::open_to_every_caller`]. The page itself holds no
/// fact of a run, so each caller gets it; the rule decides about every read and every command.
#[derive(Clone)]
pub struct WebAccess {
    pub(crate) callers: crate::web_access::Callers,
}

impl std::fmt::Debug for WebAccess {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.callers.fmt(f)
    }
}

impl WebAccess {
    /// `rule` answers for each read and each command: a level, or [`AccessRuleFailed`] when it cannot decide. The caller of
    /// a failed rule gets 503 and no fact of a run. A panic of the rule is a defect: it goes to the server, and the caller
    /// gets nothing. A rule that gives `View` must read a credential that another site
    /// cannot send (a cookie, a token); a rule that reads none must check the header `host`, as `open_to_every_caller`
    /// does.
    pub fn checked_by<F, Answer>(rule: F) -> WebAccess
    where
        F: Fn(WebAccessRequest) -> Answer + Send + Sync + 'static,
        Answer: Future<Output = Result<WebAccessLevel, AccessRuleFailed>> + Send + 'static,
    {
        let callers = crate::web_access::Callers::checked_by(rule);
        WebAccess { callers }
    }
    /// Each caller that reaches the server reads every run, and gives commands with `allow_commands` true: for a server
    /// that checks its callers itself, or that only trusted callers reach. `hosts`: the names under which the page is
    /// served, such as `localhost`, with no port; a request to another host gets 421. An empty list, or a text that is no
    /// host name, is a defect of `web_ui` (a panic with `PerennialDefect`).
    pub fn open_to_every_caller(hosts: impl IntoIterator<Item = impl Into<String>>) -> WebAccess {
        let hosts = hosts.into_iter().map(Into::into).collect();
        let callers = crate::web_access::Callers::Every { hosts };
        WebAccess { callers }
    }
}

/// One HTTP request for a [`WebUi`]: `WebUiRequest::get(path)`, with its public fields for the rest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebUiRequest {
    pub method: String,
    /// The path and the query as the client sent them, percent-encoded. It has the mount path or not: both are served.
    pub path: String,
    /// A command needs the headers `x-perennial-intent` and `content-type`. The case of a name does not matter.
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    /// The path under which the server mounts the web UI, such as `/ops`; empty at the root.
    pub base_path: String,
}

impl WebUiRequest {
    /// A `GET` of `path` at the root, with no header and no body.
    pub fn get(path: impl Into<String>) -> WebUiRequest {
        WebUiRequest {
            method: "GET".to_owned(),
            path: path.into(),
            headers: Vec::new(),
            body: Vec::new(),
            base_path: String::new(),
        }
    }
}

/// The answer of a [`WebUi`] for the server to send.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebUiResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

/// A mountable web UI: live state and history, and the commands when `allow_commands` is true. Its [`WebAccess`] says who
/// reaches it.
#[must_use]
pub struct WebUi {
    shared: Arc<ClientShared>,
    access: WebAccess,
    allow_commands: bool,
    page: perennial_core::web::WebUiConfig,
    handler: perennial_core::web::WebHandler,
}

impl std::fmt::Debug for WebUi {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebUi")
            .field("access", &self.access)
            .field("allow_commands", &self.allow_commands)
            .field("page", &self.page)
            .finish_non_exhaustive()
    }
}

impl WebUi {
    fn of(
        shared: Arc<ClientShared>,
        access: WebAccess,
        allow_commands: bool,
        page: perennial_core::web::WebUiConfig,
    ) -> WebUi {
        let handler =
            crate::web_access::handler(&shared, &access.callers, allow_commands, page.clone());
        WebUi {
            shared,
            access,
            allow_commands,
            page,
            handler,
        }
    }

    /// Links the trace id in a task detail with `link`. With no link the page shows the trace id as text.
    pub fn trace_link(self, link: &TraceLink) -> WebUi {
        let trace_link = perennial_core::web::TraceLink::Template(link.template.clone());
        let page = perennial_core::web::WebUiConfig {
            trace_link,
            ..self.page
        };
        WebUi::of(self.shared, self.access, self.allow_commands, page)
    }
    /// Adds the style sheet at `url` to the page, after its own. `url` is a path of the own site or an `http` or
    /// `https` URL. A URL that the content policy of the page cannot allow (a user name, an IPv6 address, another scheme)
    /// is a defect (a panic with `PerennialDefect`).
    pub fn style_sheet_url(self, url: impl Into<String>) -> WebUi {
        let style_sheet = match perennial_core::web::StyleSheetUrl::parse(&url.into()) {
            Ok(style_sheet) => style_sheet,
            Err(refused) => {
                crate::link::defect("WebUi::style_sheet_url".to_owned(), refused.to_string())
            }
        };
        let page = perennial_core::web::WebUiConfig {
            custom_css_url: Some(style_sheet),
            ..self.page
        };
        WebUi::of(self.shared, self.access, self.allow_commands, page)
    }
    /// Handles one HTTP request.
    pub async fn handle(&self, request: WebUiRequest) -> WebUiResponse {
        crate::web_access::handle(
            &self.handler,
            &self.access.callers,
            self.allow_commands,
            request,
        )
        .await
    }
}

/// Operator, monitoring and deploy calls.
#[derive(Debug, Clone)]
pub struct Ops {
    shared: Arc<ClientShared>,
}

impl Ops {
    pub async fn list_runs(
        &self,
        filter: impl Into<RunFilter>,
        page: PageRequest,
    ) -> Result<RunPage, ListRunsReason> {
        crate::surfaces::list_runs(&self.shared, filter.into(), page).await
    }
    /// The health checks of the cluster and the live worker snapshots.
    pub async fn health(&self) -> Result<HealthReport, OpsReadReason> {
        crate::surfaces::health(&self.shared).await
    }
    /// Asks a worker on any host to drain: it takes no new work and lets running work finish.
    pub async fn drain_worker(
        &self,
        worker: &WorkerId,
        reason: &str,
    ) -> CommandOutcome<WorkerDrainReason> {
        crate::surfaces::drain_worker(&self.shared, worker, reason).await
    }
    /// The registered versions of workflow `name` (every version when `version` is `None`).
    pub async fn registered_workflow(
        &self,
        name: &str,
        version: Option<u16>,
    ) -> Result<RegisteredWorkflow, RegisteredWorkflowReason> {
        crate::surfaces::registered_workflow(&self.shared, name, version).await
    }
    pub async fn database_time(&self) -> Result<Timestamp, OpsReadReason> {
        crate::surfaces::database_time(&self.shared).await
    }
    /// The checks of `perennial check --live`: this build against the live database.
    pub async fn check_live(&self) -> Result<LiveCheckAnswer, OpsReadReason> {
        crate::surfaces::check_live(&self.shared).await
    }
    /// Installs the outbox table and its queue index in the separate app database `database` (idempotent; one
    /// transaction). The schema must exist. The answer is `OutboxInstalled`, `OutboxAlreadyCurrent` or
    /// `OutboxNotInstalled(reason)`.
    pub async fn install_outbox(&self, database: &str) -> OutboxInstallOutcome {
        crate::surfaces::install_outbox(&self.shared, database).await
    }
    /// Runs this build's durable-function code against the records of its open runs, with no side effect.
    /// `max_runs`: 1 to 1,000,000.
    pub async fn replay_test(&self, max_runs: u32) -> Result<ReplayAnswer, ReplayTestReason> {
        crate::surfaces::replay_test(&self.shared, max_runs).await
    }
    /// Calls `handler` in the handler child process of this worker (a child that the worker starts from this same
    /// binary) for each event that this worker writes (local telemetry; use `feed` for durable reads). At most 32
    /// handlers; a call with no `Worker`, after `serve()` started, or past the 32nd handler is a defect (a panic with
    /// `PerennialDefect`).
    pub fn on_notice(&self, handler: impl Fn(&FeedEvent) + Send + Sync + 'static) {
        crate::surfaces::on_notice(&self.shared, handler);
    }
    /// The monitoring web UI. `access` says who reaches it. `allow_commands` false: read only, whatever `access` grants. Its
    /// other options are builders of [`WebUi`].
    pub fn web_ui(&self, access: WebAccess, allow_commands: bool) -> WebUi {
        WebUi::of(
            Arc::clone(&self.shared),
            access,
            allow_commands,
            perennial_core::web::WebUiConfig::default(),
        )
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The client
// ---------------------------------------------------------------------------------------------------------------------

/// The async client. `reason` of a command: 1 to 1,024 bytes, kept in the run's history. Every wait is bounded by
/// `max_wait` (zero or more, no maximum): a length of zero reads the current answer once and does not wait (`wait`
/// then gives `StillOpen` for an open run). A call of the client inside a worker child process is a defect (a panic with
/// `PerennialDefect`): a body uses `attempt.app()` or its context.
// Zero is a length, not a sentinel; a durable wait in a body keeps
// "above 0".
#[derive(Debug)]
pub struct Client {
    pub(crate) shared: Arc<ClientShared>,
    schedules: Schedules,
    queues: Queues,
    tasks: Tasks,
    limits: Limits,
    feed: Feed,
    ops: Ops,
}

/// The state of the host that all clients made by `with_give_up_after` share.
pub(crate) struct HostState {
    pub(crate) notice_counter: std::sync::atomic::AtomicUsize,
    notice_handlers: std::sync::Mutex<perennial_core::host::EventHandlerSet>,
    pending_child: std::sync::Mutex<Option<crate::child::PendingChild>>,
}

impl HostState {
    fn new(pending_child: Option<crate::child::PendingChild>) -> HostState {
        HostState {
            notice_counter: std::sync::atomic::AtomicUsize::new(0),
            notice_handlers: std::sync::Mutex::new(perennial_core::host::EventHandlerSet::new()),
            pending_child: std::sync::Mutex::new(pending_child),
        }
    }

    pub(crate) fn take_pending_child(&self) -> Option<crate::child::PendingChild> {
        self.pending_child
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take()
    }

    pub(crate) fn take_notice_handlers(&self) -> perennial_core::host::EventHandlerSet {
        let mut guard = self
            .notice_handlers
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        std::mem::replace(&mut *guard, perennial_core::host::EventHandlerSet::new())
    }

    pub(crate) fn with_notice_handlers<R>(
        &self,
        body: impl FnOnce(&mut perennial_core::host::EventHandlerSet) -> R,
    ) -> R {
        let mut guard = self
            .notice_handlers
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        body(&mut guard)
    }

    pub(crate) fn serve_started(&self) -> bool {
        self.pending_child
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .is_none()
    }
}

impl Client {
    /// Checks the configuration and the definitions, with no I/O. It reads no file (`DatabaseConnectionSettingsUnreadable`
    /// shows at the first connect).
    ///
    /// A worker starts this program again for each child process, so `create` runs there too. In a child it registers an
    /// exit handler: a child that ends after its first `create` and before it serves tells its worker the problems of the
    /// refused `create`, the last panic, or that the program ended. An end by a signal, by `abort` or by `_exit`, or
    /// before the first `create`, gives the worker the exit status only.
    pub fn create(definitions: Definitions, config: Config) -> Result<Client, InvalidConfig> {
        Client::create_in_form(
            definitions,
            &config,
            perennial_core::client::CallForm::Async,
            crate::compile::PanicStrategy::of_this_build(),
        )
    }
    /// Closes the connections of the client. Takes `&self`, so a client held by reference (a `static` or an `Arc`) can
    /// close. It waits up to 5 seconds for the calls in flight that write. A call after it is a defect, and a call that
    /// is still in flight then can be one. There is no close on drop (a drop cannot wait for I/O).
    /// When the only caller drops the future, the close rests: the next close of a client that shares the connections
    /// goes on with it, and the drop of the last such client closes the connections with no wait for the writes.
    /// A worker of the client that still drains has connections of its own: the calls of its running attempts go on.
    pub async fn close(&self) -> CloseOutcome {
        match crate::link::with_defects(self.shared.link.core().close()).await {
            perennial_core::client::CloseOutcome::NeverConnected => CloseOutcome::NeverConnected,
            perennial_core::client::CloseOutcome::AlreadyClosed => CloseOutcome::AlreadyClosed,
            perennial_core::client::CloseOutcome::Closed => CloseOutcome::Closed,
            perennial_core::client::CloseOutcome::ClosedWithWritesUnfinished { unfinished } => {
                CloseOutcome::ClosedWithWritesUnfinished { unfinished }
            }
        }
    }
    /// The same client with another `give_up_after`: how long its calls repeat a lost or failed database call (zero is
    /// one try). It shares the connections.
    ///
    /// It does not limit the whole call. A try that has started is not cut, and each of its steps can take 30 seconds,
    /// or `acquire_timeout` when that is longer, for its wait for a connection and its statements together, and then 10
    /// seconds for the cancel of a statement.
    // The Rust form of the per-call `give_up_after` of the model (Rust has no keyword arguments).
    ///
    /// Refused as `Config::give_up_after` is by `create`: a bound with a part below a microsecond
    /// (`DURATION_NOT_WHOLE_MICROSECONDS`), and a bound above `u64::MAX` microseconds (`VALUE_OUT_OF_BOUND`).
    pub fn with_give_up_after(&self, bound: Duration) -> Result<Client, InvalidConfig> {
        let bound =
            crate::config_data::give_up_after_of(bound).map_err(crate::checks::refused_config)?;
        Ok(Client::over(Arc::new(ClientShared {
            link: self.shared.link.with_give_up_after(bound),
            registry: Arc::clone(&self.shared.registry),
            specs: Arc::clone(&self.shared.specs),
            host: Arc::clone(&self.shared.host),
            logs: self.shared.logs,
        })))
    }
    pub fn schedules(&self) -> &Schedules {
        &self.schedules
    }
    pub fn queues(&self) -> &Queues {
        &self.queues
    }
    pub fn tasks(&self) -> &Tasks {
        &self.tasks
    }
    pub fn limits(&self) -> &Limits {
        &self.limits
    }
    pub fn feed(&self) -> &Feed {
        &self.feed
    }
    pub fn ops(&self) -> &Ops {
        &self.ops
    }
    /// Sends one task run.
    pub async fn send<In: Value, T: Value, E: PerennialError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> SendOutcome<TaskRunRef<In, T, E>> {
        crate::calls::send(&self.runner(), &self.shared.specs, call).await
    }
    /// Sends one task run guarded by an idempotency key.
    pub async fn send_keyed<In: Value, T: Value, E: PerennialError>(
        &self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> KeyedSendOutcome<TaskRunRef<In, T, E>> {
        crate::calls::send_keyed(&self.runner(), &self.shared.specs, call, key).await
    }
    /// Sends 1 to 1,000 unkeyed task runs of one task in one transaction. A keyed item goes to `send_batch_keyed`.
    pub async fn send_batch<In: Value, T: Value, E: PerennialError>(
        &self,
        calls: Vec<TaskCall<In, T, E>>,
    ) -> BatchSendOutcome<TaskRunRef<In, T, E>> {
        crate::calls::send_batch(&self.runner(), &self.shared.specs, calls).await
    }
    /// Sends 1 to 1,000 keyed task runs of one task in one transaction.
    pub async fn send_batch_keyed<In: Value, T: Value, E: PerennialError>(
        &self,
        items: Vec<(TaskCall<In, T, E>, Once)>,
    ) -> KeyedBatchSendOutcome<TaskRunRef<In, T, E>> {
        crate::calls::send_batch_keyed(&self.runner(), &self.shared.specs, items).await
    }
    /// Starts one workflow run (a durable function or a graph).
    pub async fn start<S: StartCall>(&self, call: S) -> StartOutcome<S::Run> {
        crate::calls::start(&self.runner(), &self.shared.specs, call).await
    }
    /// Starts one workflow run guarded by an idempotency key.
    pub async fn start_keyed<S: StartCall>(&self, call: S, key: Once) -> KeyedStartOutcome<S::Run> {
        crate::calls::start_keyed(&self.runner(), &self.shared.specs, call, key).await
    }
    /// Starts 1 to 1,000 unkeyed runs of one workflow in one transaction.
    pub async fn start_batch<S: StartCall>(&self, calls: Vec<S>) -> BatchStartOutcome<S::Run> {
        crate::calls::start_batch(&self.runner(), &self.shared.specs, calls).await
    }
    /// Starts 1 to 1,000 keyed runs of one workflow in one transaction.
    pub async fn start_batch_keyed<S: StartCall>(
        &self,
        items: Vec<(S, Once)>,
    ) -> KeyedBatchStartOutcome<S::Run> {
        crate::calls::start_batch_keyed(&self.runner(), &self.shared.specs, items).await
    }
    /// Sends a signal to an open workflow run. A signal with a reply type goes to a durable-function run only.
    pub async fn signal<W: WorkflowRef, P: Value, R: Send + 'static, K: SignalRepair>(
        &self,
        run: &W,
        signal: SignalCall<P, R, K>,
    ) -> K::Outcome<R, SignalReason> {
        crate::calls::signal(&self.runner(), run, signal).await
    }
    /// Signals the key's open run, or starts a run with the key and the signal when the key names no run, in one
    /// transaction. After a lost reply, `repeat` repairs a call whose signal has no dedup key; with one, the same call
    /// again does.
    pub async fn signal_or_start<S: StartCall, P: Value, R: Send + 'static, K: SignalRepair>(
        &self,
        call: S,
        key: Once,
        signal: SignalCall<P, R, K>,
    ) -> SignalOrStartOutcome<S::Run, R, SignalOrStartReason, LostReply<K>> {
        crate::calls::signal_or_start(&self.runner(), &self.shared.specs, call, key, signal).await
    }
    /// Starts a new run from the input of a failed, cancelled or deadline-passed run (`Origin::RerunOf`).
    pub async fn rerun<R: RunRef>(
        &self,
        source: &R,
        reason: &str,
    ) -> RerunOutcome<R, R::RerunReason> {
        crate::calls::rerun(self, source, reason).await
    }
    pub async fn rerun_keyed<R: RunRef>(
        &self,
        source: &R,
        key: Once,
        reason: &str,
    ) -> KeyedRerunOutcome<R, R::KeyedRerunReason> {
        crate::calls::rerun_keyed(self, source, key, reason).await
    }
    /// Repairs a lost write, with the same run id: it answers the first call if it committed, else it makes the same
    /// request now. The same call again repairs a lost write with a key too, and its repeat can name the run of another
    /// call.
    pub async fn repeat<M: Repeatable>(&self, maybe: M) -> M::Outcome {
        crate::run_ops::RepeatOps::<M::Outcome>::repeat_with(maybe, &self.runner()).await
    }
    /// The ref of the form that a workflow run has, from its id alone (values left encoded).
    pub async fn workflow_run(
        &self,
        id: &WorkflowRunId,
    ) -> Result<EncodedWorkflowRunRef, WorkflowRunReadReason> {
        crate::reads::workflow_run(&self.runner(), id).await
    }
    /// The run that an idempotency key of `definition` names now.
    pub async fn run_for_key<R>(
        &self,
        definition: DefinitionRef<R>,
        key: &str,
    ) -> Result<RunForKeyAnswer<R>, RunForKeyReason> {
        crate::reads::run_for_key(&self.shared, definition, key).await
    }
    /// Wraps the caller's connection to the Perennial database, in an open transaction. No I/O.
    pub fn transaction<'c, C: CallerConnection>(
        &self,
        connection: &'c mut C,
    ) -> CallerTransaction<'c, C> {
        CallerTransaction::over(
            connection,
            TransactionRoute::Client(Arc::clone(&self.shared)),
        )
    }
    /// Wraps the caller's connection to the separate app database `app_database` (every call is held in its outbox).
    /// No I/O.
    pub fn transaction_in<'c, C: CallerConnection>(
        &self,
        connection: &'c mut C,
        app_database: &str,
    ) -> OutboxTransaction<'c, C> {
        OutboxTransaction::over(
            connection,
            Arc::clone(&self.shared),
            app_database.to_owned(),
        )
    }
    /// Reads the answer of the apply of a held call (`held.call`).
    pub async fn held_answer<D: HeldCall>(
        &self,
        call: &D,
    ) -> Result<HeldAnswer<D::ApplyOutcome>, HeldAnswerReadReason> {
        crate::caller_calls::held_answer(&self.shared.link, call).await
    }
    /// Waits until the run ends, up to `max_wait`. A pause is not an end.
    pub async fn wait<R: RunRef>(
        &self,
        run: &R,
        max_wait: Duration,
    ) -> Result<WaitAnswer<R::Output, R::StateCode>, WaitError<R::Error, R::EndReason>> {
        R::wait(&self.shared, run, max_wait).await
    }
    /// Answers a workflow run's state at once, with its change token (for a later `wait_change_after`). A task run
    /// has no state wait: wait for its end, a published value or its output.
    pub async fn wait_change<W: WorkflowRef>(
        &self,
        run: &W,
        max_wait: Duration,
    ) -> Result<ChangeWaitAnswer<WorkflowRunFacts>, ChangeWaitReason> {
        crate::reads::wait_change(&self.shared, run.id(), run.named_workflow(), max_wait).await
    }
    /// Waits up to `max_wait` for the next state change of a workflow run after `after`.
    pub async fn wait_change_after<W: WorkflowRef>(
        &self,
        run: &W,
        after: &ChangeToken,
        max_wait: Duration,
    ) -> Result<ChangeWaitAnswer<WorkflowRunFacts>, TokenChangeWaitReason> {
        crate::reads::wait_change_after(
            &self.shared,
            run.id(),
            run.named_workflow(),
            after,
            max_wait,
        )
        .await
    }
    /// Answers the latest published value at once if one exists, else waits up to `max_wait` for the first one.
    pub async fn wait_published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
        max_wait: Duration,
    ) -> Result<PublishedWaitAnswer<V, R::StateCode>, PublishedWaitReason> {
        R::wait_published(&self.shared, run, value, max_wait).await
    }
    /// Waits up to `max_wait` for the next published value after `after`.
    pub async fn wait_published_after<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
        after: &ChangeToken,
        max_wait: Duration,
    ) -> Result<PublishedWaitAnswer<V, R::StateCode>, TokenPublishedWaitReason> {
        R::wait_published_after(&self.shared, run, value, after, max_wait).await
    }
    /// Waits up to `max_wait` for the reply to a signal whose reply type crosses the wire.
    pub async fn wait_reply<R: Value>(
        &self,
        signaled: &Signaled<R>,
        max_wait: Duration,
    ) -> Result<ReplyWaitAnswer<R>, ReplyWaitReason> {
        crate::reads::wait_reply(&self.shared, signaled, max_wait).await
    }
    /// Waits for live output chunks after `after` (`None`: chunk 1 of the newest attempt). Chunk numbers start again
    /// at 1 in every attempt; a position of an earlier attempt starts the newest attempt at chunk 1.
    pub async fn wait_output<In, T, E>(
        &self,
        run: &TaskRunRef<In, T, E>,
        after: Option<OutputPosition>,
        max_wait: Duration,
    ) -> Result<OutputWaitAnswer, OutputWaitReason> {
        crate::reads::wait_output(&self.shared, run.id(), run.task_name_str(), after, max_wait)
            .await
    }
    /// Reads the state of a run. One failed fact: `Err(reason)`.
    pub async fn state<R: RunRef>(&self, run: &R) -> Result<R::Facts, ReadReason> {
        R::state(&self.runner(), run).await
    }
    pub async fn input<R: RunRef>(&self, run: &R) -> Result<R::Input, InputReadReason> {
        R::input(&self.shared, run).await
    }
    /// Reads the latest value that the run published under this name.
    pub async fn published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
    ) -> Result<PublishedReadAnswer<V>, PublishedReadReason> {
        R::published(&self.runner(), run, value).await
    }
    /// The attempts of a task run, in attempt order.
    pub async fn attempts<In, T, E>(
        &self,
        run: &TaskRunRef<In, T, E>,
    ) -> Result<Vec<AttemptFacts>, ReadReason> {
        crate::reads::attempts(&self.shared, run.id(), run.task_name_str()).await
    }
    pub async fn steps<W: WorkflowRef>(
        &self,
        run: &W,
        page: PageRequest,
    ) -> Result<Page<StepFacts>, W::StepsReadReason> {
        crate::reads::steps::<W::StepsReadReason>(
            &self.shared,
            run.id(),
            run.named_workflow(),
            page,
        )
        .await
    }
    /// One step read with the definition that it runs, or one signal wait node of a graph read with the signal that it
    /// waits for. A step of another definition: `InvalidCall` (`StepOfAnotherDefinition`).
    pub async fn step<W: WorkflowRef, D: StepReadDefinition<W>>(
        &self,
        run: &W,
        step: impl Into<W::Step>,
        definition: D,
    ) -> Result<StepState<D::Outcome>, W::StepReadReason> {
        crate::reads::step(&self.shared, run, step.into().into_address(), definition).await
    }
    /// The runs that the run end hooks started.
    pub async fn end_hooks<W: WorkflowRef>(
        &self,
        run: &W,
    ) -> Result<EndHooksReadAnswer, ReadReason> {
        crate::reads::end_hooks(&self.shared, run.id(), run.named_workflow()).await
    }
    /// The runs that the end hooks of one step started (`step`: a 1-based step number or a node id).
    pub async fn step_end_hooks<W: WorkflowRef>(
        &self,
        run: &W,
        step: impl Into<W::Step>,
    ) -> Result<EndHooksReadAnswer, W::StepEndHooksReadReason> {
        crate::reads::step_end_hooks::<W::StepEndHooksReadReason>(
            &self.shared,
            run.id(),
            run.named_workflow(),
            step.into().into_address(),
        )
        .await
    }
    /// The run's events with their times, in order (the feed gives positions; a history row has none).
    pub async fn history<W: WorkflowRef>(
        &self,
        run: &W,
        page: PageRequest,
    ) -> Result<Page<HistoryRow>, PageReadReason> {
        crate::reads::history(&self.shared, run.id(), run.named_workflow(), page).await
    }
    /// Cancels a run. A workflow run cancels its open steps and child runs. A cancel of a run quarantined while
    /// ending lifts the quarantine and keeps the run's intended end.
    pub async fn cancel<R: RunRef>(
        &self,
        run: &R,
        how: R::CancelHow,
        reason: &str,
    ) -> CommandOutcome<R::CancelReason> {
        R::cancel::<R::CancelReason>(&self.runner(), run, how, reason).await
    }
    pub async fn pause<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> CommandOutcome<WorkflowCommandReason> {
        crate::commands::pause_workflow(&self.runner(), run.id(), run.named_workflow(), reason)
            .await
    }
    pub async fn resume<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> CommandOutcome<WorkflowCommandReason> {
        crate::commands::resume_workflow(&self.runner(), run.id(), run.named_workflow(), reason)
            .await
    }
    /// Lets a quarantined run go on after its cause is fixed; `quarantine` names the quarantine that the fix answers.
    pub async fn unblock<W: WorkflowRef>(
        &self,
        run: &W,
        quarantine: &QuarantineId,
        reason: &str,
    ) -> CommandOutcome<UnblockReason> {
        crate::commands::unblock_workflow(
            &self.runner(),
            run.id(),
            run.named_workflow(),
            quarantine,
            reason,
        )
        .await
    }
    /// Ends the workflow run as failed (`FailedByOperator`) and cancels its open steps.
    pub async fn fail<W: WorkflowRef>(
        &self,
        run: &W,
        running_steps: RunningSteps,
        reason: &str,
    ) -> CommandOutcome<WorkflowCommandReason> {
        crate::commands::fail_workflow(
            &self.runner(),
            run.id(),
            run.named_workflow(),
            running_steps,
            reason,
        )
        .await
    }
    /// Asks a durable-function run to end (`window` above 0): its code decides; after `window` it ends cancelled. It
    /// takes only a `DurableRunRef`, so a graph run here fails the build.
    pub async fn request_end<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        window: Duration,
        reason: &str,
    ) -> RequestEndOutcome<RequestEndReason> {
        crate::commands::request_end(
            &self.runner(),
            run.id(),
            run.named_workflow(),
            window,
            reason,
        )
        .await
    }
    /// Moves an open durable-function run to `version` (checked by replay); a refused move leaves the run unchanged.
    pub async fn move_to_version<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        version: u16,
        reason: &str,
    ) -> VersionMoveOutcome<VersionMoveReason> {
        crate::commands::move_to_version(
            &self.runner(),
            run.id(),
            run.named_workflow(),
            version,
            reason,
        )
        .await
    }
    /// Registers the definitions and runs the worker (and the scheduler, when configured) until a stop signal or a
    /// drain request. No worker configured: `InvalidCall` (`WorkerConfigMissing`). A worker that runs when a
    /// migration commits whose oldest served schema version is above this build stops at once and gives `DeployError`
    /// `DatabaseSchemaNewerThanClient` with `ReasonTarget::SchemaVersions`. Keep the future until it ends: a drop of it
    /// gives the worker no drain. To stop the worker, send the process a stop signal or drain the worker.
    pub async fn serve(&self) -> Result<WorkerStopped, ServeReason> {
        crate::calls::serve(self).await
    }
}

// The internal constructors of the client. They sit in a second block so that the generator of the blocking forms
// (`scripts/gen_blocking.py`), which copies the first block, does not copy them.
impl Client {
    /// The client of `definitions` and `config`, whose calls have the form `form`, in a build with the panic strategy
    /// `panic_strategy`.
    pub(crate) fn create_in_form(
        definitions: Definitions,
        config: &Config,
        form: perennial_core::client::CallForm,
        panic_strategy: crate::compile::PanicStrategy,
    ) -> Result<Client, InvalidConfig> {
        let pending_child = crate::child::detect_child_mode(definitions.registry(), config);
        let checked = crate::checks::check_config(definitions.registry(), config, panic_strategy)
            .inspect_err(crate::child_boot::note_create_refused)?;
        let core = Arc::new(perennial_core::client::ClientCore::create(checked));
        let registry = Arc::new(definitions.into_registry());
        let specs = registry.call_specs(crate::compile::stored_value_limit_of(&registry.cluster));
        let client = Client::over(Arc::new(ClientShared {
            link: Link::new(core, form),
            registry,
            specs,
            host: Arc::new(HostState::new(pending_child)),
            logs: config.telemetry.logs,
        }));
        crate::child_boot::note_create_passed();
        Ok(client)
    }

    /// What the calls of a durable body know of the definitions.
    #[cfg(test)]
    pub(crate) fn call_specs(&self) -> Arc<crate::registry::CallSpecs> {
        Arc::clone(&self.shared.specs)
    }

    /// This client with a link whose calls all read `reply`.
    #[cfg(test)]
    pub(crate) fn with_recorded_reply(
        &self,
        reply: perennial_core::operations::wire::WireReply,
    ) -> Client {
        Client::over(Arc::new(ClientShared {
            link: Link::recorded(reply),
            registry: Arc::clone(&self.shared.registry),
            specs: Arc::clone(&self.shared.specs),
            host: Arc::clone(&self.shared.host),
            logs: self.shared.logs,
        }))
    }

    /// The client over `shared`, with its sub-surfaces.
    pub(crate) fn over(shared: Arc<ClientShared>) -> Client {
        crate::panics::install_defect_panic_hook();
        Client {
            schedules: Schedules {
                shared: Arc::clone(&shared),
            },
            queues: Queues {
                shared: Arc::clone(&shared),
            },
            tasks: Tasks {
                shared: Arc::clone(&shared),
            },
            limits: Limits {
                shared: Arc::clone(&shared),
            },
            feed: Feed {
                shared: Arc::clone(&shared),
            },
            ops: Ops {
                shared: Arc::clone(&shared),
            },
            shared,
        }
    }
    /// The runner of this client's calls: the one place that the app calls of a client, a no-wait app and a recorded
    /// call of a workflow context share.
    pub(crate) fn runner(&self) -> crate::link::CallRunner {
        crate::link::CallRunner::client(self.shared.link.clone())
    }
}

impl Client {
    /// The client of a test runtime: its calls run on the runtime's core, and repair a lost reply within
    /// `give_up_after`.
    pub(crate) fn over_test_runtime(
        link: Link,
        registry: Arc<Registry>,
        specs: Arc<CallSpecs>,
    ) -> Client {
        Client::over(Arc::new(ClientShared {
            link,
            registry,
            specs,
            host: Arc::new(HostState::new(None)),
            logs: LogFormat::Text,
        }))
    }
}
