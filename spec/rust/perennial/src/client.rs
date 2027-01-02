//! The async client, its configuration, `perennial::check`, the caller transactions, and the sub-surfaces
//! (`schedules`, `queues`, `limits`, `feed`, `ops`).
//!
//! Every call names its target first (`app.wait(&run, ..)`). A write repeats a lost reply and retries a passing
//! fault by itself inside `give_up_after` (5 s by default), always with the same run id; only after that does it give
//! `Not…` (no try can have written) or `Maybe…` (one may have). A call that only works or fails gives `Ok(value)` or
//! `Err(reason)`: `Client::create`, `serve`, `perennial::check`. The blocking client is [`crate::blocking::Client`].

use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;

use crate::code_sets::*;
use crate::definitions::{
    Cap, DefinitionRef, Definitions, Once, PerennialError, PublishedValue, Schedule, SignalCall,
    StartCall, StoredValueLimit, TaskCall, Value,
};
use crate::outcomes::{
    BatchSendOutcome, BatchSentOnCommit, BatchStartOutcome, BatchStartedOnCommit, ChangeWaitAnswer,
    CloseOutcome, CommandOutcome, EncodedWorkflowRunRef, EndHooksReadAnswer, FeedReadOutcome,
    FeedRegisterOutcome, FeedUnregisterOutcome, HeldAnswer, HeldCall, HeldKeyedBatchSend,
    HeldKeyedBatchStart, HeldKeyedRerun, HeldKeyedSend, HeldKeyedStart, KeyedBatchSendOutcome,
    KeyedBatchStartOutcome, KeyedRerunOutcome, KeyedSendOutcome, KeyedStartOutcome,
    LimitSetMaxOpenOutcome, LiveCheckAnswer, OutboxInstallOutcome, OutputWaitAnswer,
    PublishedReadAnswer, PublishedWaitAnswer, Repeatable, ReplayAnswer, ReplyWaitAnswer,
    RequestEndOutcome, RerunHeld, RerunOnCommit, RerunOutcome, RunForKeyAnswer,
    ScheduleChangeOutcome, ScheduleCreateOutcome, ScheduleFireOutcome, SendBatchHeld, SendHeld,
    SendOutcome, SentOnCommit, SignalHeld, SignalOrStartHeld, SignalOrStartOutcome, Signaled,
    StartBatchHeld, StartHeld, StartOutcome, StartedOnCommit, VersionMoveOutcome, WaitAnswer,
    WaitError, WorkerStopped,
};
use crate::reasons::*;
use crate::runs::{
    AttemptFacts, ChangeToken, DurableRunRef, FeedEvent, FeedPosition, FeedStart, Fire,
    HealthReport, HistoryRow, LimitRole, OutputPosition, Page, PageCursor, QuarantineId,
    QuarantineReason, QueueState, RegisteredWorkflow, RunEndKind, RunLimitState, RunPage, RunRef,
    RunningSteps, ScheduleState, StepFacts, StepReadDefinition, StepState, TaskRunId,
    TaskRunOpenCode, TaskRunRef, TaskState, Timestamp, TraceLink, WorkerId, WorkflowRef,
    WorkflowRunFacts, WorkflowRunId,
};
use crate::sql_values::{DatabaseStatementFailed, SqlValue, StatementAnswer};

// ---------------------------------------------------------------------------------------------------------------------
// Configuration. `Client::create` checks every value; a bad value is a config problem, not a panic.
// ---------------------------------------------------------------------------------------------------------------------

/// When a pool closes a connection that no call takes: never, or after a wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IdleClose {
    Never,
    After(Duration),
}

/// The Perennial database; Perennial never logs `url`. Defaults: `pool_size` 15 (the most connections of the pool of the
/// process); `acquire_timeout` 30 s; `recycle_after` 30 minutes; `close_idle_after` 10 minutes;
/// `tcp_user_timeout` 30 s; no transaction pooler; no statement log.
#[derive(Debug, Clone)]
pub struct Database {
    url: String,
}

impl Database {
    pub fn new(url: impl Into<String>) -> Database {
        unimplemented!("API design crate")
    }
    pub fn pool_size(self, size: u32) -> Database {
        unimplemented!("API design crate")
    }
    pub fn acquire_timeout(self, timeout: Duration) -> Database {
        unimplemented!("API design crate")
    }
    pub fn recycle_after(self, age: Duration) -> Database {
        unimplemented!("API design crate")
    }
    /// When the pool closes a connection that no call takes.
    pub fn close_idle_after(self, idle_close: IdleClose) -> Database {
        unimplemented!("API design crate")
    }
    pub fn tcp_user_timeout(self, timeout: Duration) -> Database {
        unimplemented!("API design crate")
    }
    /// A transaction pooler is in front of the database; `url` is the pooler, and this is a session-mode URL for
    /// the statements that need a session (advisory locks, notices).
    pub fn pooler_session_url(self, url: impl Into<String>) -> Database {
        unimplemented!("API design crate")
    }
    /// Log each SQL statement of the client as one INFO record on the `perennial.sql` logger. Default: off.
    pub fn log_statements(self, enabled: bool) -> Database {
        unimplemented!("API design crate")
    }
}

/// A separate app database for caller transactions (`transaction_in`); every call there is held in its outbox.
/// Perennial uses `url` to relay outbox rows and run live checks (never logged). The name is `[a-z][a-z0-9_]{0,62}`; an
/// app declares at most 64 app databases.
#[derive(Debug, Clone)]
pub struct AppDatabase {
    name: String,
}

impl AppDatabase {
    /// The outbox table lives in schema `public` unless [`AppDatabase::schema`] names another.
    pub fn new(
        name: impl Into<String>,
        url: impl Into<String>,
        relay_wake: RelayWake,
    ) -> AppDatabase {
        unimplemented!("API design crate")
    }
    /// The schema of the app database that holds the outbox table (1 to 63 bytes).
    pub fn schema(self, schema: impl Into<String>) -> AppDatabase {
        unimplemented!("API design crate")
    }
}

/// How a worker learns that an app database's outbox has new rows. Required.
/// A relay that listens polls until its LISTEN works, when the database does not answer.
#[derive(Debug, Clone)]
pub enum RelayWake {
    /// LISTEN through the app database URL; a worker refuses to start when that URL goes through a transaction pooler.
    ListenOnDatabaseUrl,
    /// LISTEN through a session-mode URL of the same database (never logged).
    ListenOnSessionUrl(String),
    /// No LISTEN; read the outbox at this interval (at least 100 ms).
    Poll(Duration),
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
    stored_value_limit: StoredValueLimit,
}

impl Cluster {
    pub fn new() -> Cluster {
        unimplemented!("API design crate")
    }
    pub fn stored_value_limit(self, limit: StoredValueLimit) -> Cluster {
        unimplemented!("API design crate")
    }
    pub fn repeat_records(self, keep: Duration) -> Cluster {
        unimplemented!("API design crate")
    }
    pub fn worker_snapshots(self, keep: Duration) -> Cluster {
        unimplemented!("API design crate")
    }
    pub fn incident_records(self, keep: Duration) -> Cluster {
        unimplemented!("API design crate")
    }
    pub fn batches_at_once(self, count: u32) -> Cluster {
        unimplemented!("API design crate")
    }
    pub fn lock_entries_for_other_apps(self, count: u32) -> Cluster {
        unimplemented!("API design crate")
    }
    pub fn suspected_tasks(self, tasks: SuspectedTasks) -> Cluster {
        unimplemented!("API design crate")
    }
    pub fn cluster_cap(self, cap: Cap) -> Cluster {
        unimplemented!("API design crate")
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
    wake_up_crash_limit: u32,
}

impl WorkflowPolicy {
    pub fn new(wake_up_crash_limit: u32) -> WorkflowPolicy {
        unimplemented!("API design crate")
    }
    pub fn wake_up_time_limit(self, limit: Duration) -> WorkflowPolicy {
        unimplemented!("API design crate")
    }
    pub fn wake_up_time_slice(self, slice: Duration) -> WorkflowPolicy {
        unimplemented!("API design crate")
    }
    pub fn linger(self, linger: Duration) -> WorkflowPolicy {
        unimplemented!("API design crate")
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
    spec: SharedProcessSpec,
}

impl SharedAsyncProcesses {
    pub fn new(spec: SharedProcessSpec) -> SharedAsyncProcesses {
        unimplemented!("API design crate")
    }
    /// Connections of each child process for database steps. Not set: as many as the pool of the wake-ups has, when a
    /// workflow of the mode of the group runs a database step. 0 disables database steps: the check refuses such a
    /// workflow.
    pub fn database_step_connections(self, per_process: u32) -> SharedAsyncProcesses {
        unimplemented!("API design crate")
    }
    pub fn recycle_after_count(self, attempts: u32) -> SharedAsyncProcesses {
        unimplemented!("API design crate")
    }
    pub fn recycle_above_memory_bytes(self, bytes: u64) -> SharedAsyncProcesses {
        unimplemented!("API design crate")
    }
}

/// The shared child processes of a worker with thread seats (blocking `fn` bodies). Defaults:
/// `database_step_connections` from the definitions; no recycle.
#[derive(Debug, Clone)]
pub struct SharedThreadProcesses {
    spec: SharedProcessSpec,
}

impl SharedThreadProcesses {
    pub fn new(spec: SharedProcessSpec) -> SharedThreadProcesses {
        unimplemented!("API design crate")
    }
    /// Connections of each child process for database steps. Not set: as many as the pool of the wake-ups has, when a
    /// workflow of the mode of the group runs a database step. 0 disables database steps: the check refuses such a
    /// workflow.
    pub fn database_step_connections(self, per_process: u32) -> SharedThreadProcesses {
        unimplemented!("API design crate")
    }
    pub fn recycle_after_count(self, attempts: u32) -> SharedThreadProcesses {
        unimplemented!("API design crate")
    }
    pub fn recycle_above_memory_bytes(self, bytes: u64) -> SharedThreadProcesses {
        unimplemented!("API design crate")
    }
}

/// The isolated child processes of a worker: each runs one attempt or wake-up at a time, and stays for the next one
/// (`count`: 1 to 1,024). Default: no recycle.
#[derive(Debug, Clone)]
pub struct IsolatedProcesses {
    count: u32,
}

impl IsolatedProcesses {
    pub fn new(count: u32) -> IsolatedProcesses {
        unimplemented!("API design crate")
    }
    pub fn recycle_after_count(self, attempts: u32) -> IsolatedProcesses {
        unimplemented!("API design crate")
    }
    pub fn recycle_above_memory_bytes(self, bytes: u64) -> IsolatedProcesses {
        unimplemented!("API design crate")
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
        unimplemented!("API design crate")
    }
}

impl std::error::Error for ChildStartFailure {}

/// A function that runs once in each new child process before any work, within `max_duration`. A
/// [`ChildStartFailure`], a timeout or a panic (a defect of the function) keeps the child from taking work:
/// `DeployError` `ChildStartHookFailed`.
#[derive(Debug, Clone)]
pub struct ChildProcessStart {
    max_duration: Duration,
}

impl ChildProcessStart {
    pub fn new(
        function: impl Fn() -> Result<(), ChildStartFailure> + Send + Sync + 'static,
        max_duration: Duration,
    ) -> ChildProcessStart {
        unimplemented!("API design crate")
    }
}

/// A worker: what this process runs when `serve` is called. Defaults: `claim_lease` 60 s;
/// `beat_interval` 30 s; `self_stop_after` 120 s; `liveness_margin` 30 s; `shutdown_wait_limit` 25 s; no prefetch; no
/// child process start; `parent_cpu` [`ParentCpu::Shared`]. A worker needs at least one group of child processes; an
/// app with workflows gives `workflows` (`WorkflowPolicyMissing`).
#[derive(Debug, Clone)]
pub struct Worker {
    name: String,
}

impl Worker {
    pub fn new(name: impl Into<String>) -> Worker {
        unimplemented!("API design crate")
    }
    pub fn shared_async(self, processes: SharedAsyncProcesses) -> Worker {
        unimplemented!("API design crate")
    }
    pub fn shared_thread(self, processes: SharedThreadProcesses) -> Worker {
        unimplemented!("API design crate")
    }
    pub fn isolated(self, processes: IsolatedProcesses) -> Worker {
        unimplemented!("API design crate")
    }
    pub fn workflows(self, policy: WorkflowPolicy) -> Worker {
        unimplemented!("API design crate")
    }
    /// Attempts claimed ahead (never with a cluster cap).
    pub fn prefetch_buffer(self, attempts: u32) -> Worker {
        unimplemented!("API design crate")
    }
    pub fn child_process_start(self, start: ChildProcessStart) -> Worker {
        unimplemented!("API design crate")
    }
    pub fn claim_lease(self, lease: Duration) -> Worker {
        unimplemented!("API design crate")
    }
    pub fn beat_interval(self, interval: Duration) -> Worker {
        unimplemented!("API design crate")
    }
    pub fn self_stop_after(self, after: Duration) -> Worker {
        unimplemented!("API design crate")
    }
    pub fn liveness_margin(self, margin: Duration) -> Worker {
        unimplemented!("API design crate")
    }
    pub fn shutdown_wait_limit(self, limit: Duration) -> Worker {
        unimplemented!("API design crate")
    }
    pub fn parent_cpu(self, placement: ParentCpu) -> Worker {
        unimplemented!("API design crate")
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
    check_interval: Duration,
}

impl Scheduler {
    pub fn new() -> Scheduler {
        unimplemented!("API design crate")
    }
    pub fn check_interval(self, interval: Duration) -> Scheduler {
        unimplemented!("API design crate")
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
    port: u16,
}

impl MetricsEndpoint {
    pub fn new(port: u16) -> MetricsEndpoint {
        unimplemented!("API design crate")
    }
    /// A host name or an IP address, 1 to 253 bytes; an IPv6 address without brackets.
    pub fn host(self, host: impl Into<String>) -> MetricsEndpoint {
        unimplemented!("API design crate")
    }
}

/// Logs, metrics and traces. Defaults: text logs, no metrics endpoint, no trace export.
#[derive(Debug, Clone)]
pub struct Telemetry {
    logs: LogFormat,
}

impl Telemetry {
    pub fn new() -> Telemetry {
        unimplemented!("API design crate")
    }
    pub fn logs(self, format: LogFormat) -> Telemetry {
        unimplemented!("API design crate")
    }
    /// The worker serves its metrics and its health probes at `endpoint`.
    pub fn metrics(self, endpoint: MetricsEndpoint) -> Telemetry {
        unimplemented!("API design crate")
    }
    pub fn otlp_trace_endpoint(self, endpoint: impl Into<String>) -> Telemetry {
        unimplemented!("API design crate")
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
        unimplemented!("API design crate")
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
        unimplemented!("API design crate")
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
    database: Database,
}

impl Config {
    pub fn new(database: Database) -> Config {
        unimplemented!("API design crate")
    }
    /// A write repeats a lost reply and retries a passing fault for at most this long, always with the same run id.
    /// Zero is one try, with no repeat. No call: 5 seconds.
    pub fn give_up_after(self, bound: Duration) -> Config {
        unimplemented!("API design crate")
    }
    pub fn worker(self, worker: Worker) -> Config {
        unimplemented!("API design crate")
    }
    pub fn scheduler(self, scheduler: Scheduler) -> Config {
        unimplemented!("API design crate")
    }
    pub fn app_database(self, database: AppDatabase) -> Config {
        unimplemented!("API design crate")
    }
    pub fn telemetry(self, telemetry: Telemetry) -> Config {
        unimplemented!("API design crate")
    }
    pub fn value_codec(self, codec: impl ValueCodec) -> Config {
        unimplemented!("API design crate")
    }
    /// Every send and start of this client gives `NotSent` / `NotStarted` with `DeployError`
    /// `SendsAndStartsTurnedOff`, for a rolling deploy.
    pub fn refuse_sends_and_starts(self) -> Config {
        unimplemented!("API design crate")
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Checks
// ---------------------------------------------------------------------------------------------------------------------

/// The closed list of configuration, static-check and live-check problem codes.
// The list holds no `AppCallInsideWorkerChildProcess`, `SignalPayloadIsEndRequest`, `SignalReplyOnGraph`,
// `InlineStepHasDeadline`, `InlineStepHasPriority`, `NodeInputTypeMismatch` or `BuilderBranchNotRunByCheckInputs`
// (typed code cannot write them); it adds `BodyScanBoundReached` (a finding of `perennial check`, never a refusal at
// `create`) and `GraphCheckInputDoesNotEncode`. A client-only code of the model is in the list of its clients only:
// Rust has `BlockingDurableBodyNeedsPanicUnwind` and `ScheduleOptionNotForTarget`, and no code of a mistake that does not
// compile in Rust (`catalog_client_only` of the model, with the reason of each).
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
        unimplemented!("API design crate")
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
#[derive(Debug, Clone)]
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
// One subject type for problems and findings; its text only (the core writes text).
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
        unimplemented!("API design crate")
    }
}

impl std::fmt::Display for DefaultedOption {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        unimplemented!("API design crate")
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

/// `check` passed: the definitions checked and the graph builders run on their check inputs. `findings` lists what does
/// not block (each with `CheckSeverity::Finding`): a body that the check could not read to its end, a target that the
/// check cannot name beside an `.other_target`, and a stop request that a body does not ask for. `defaults` lists the
/// defaults that each definition uses (queue, retry, retention, cancel grace), in the order of the definitions;
/// `Display` prints them, one line each: `[DEFAULT] queue (task charge): default (priority 50)`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct CheckPassed {
    pub definitions: u32,
    pub builders_run: u32,
    pub findings: Vec<ConfigProblem>,
    pub defaults: Vec<DefinitionDefaults>,
}

impl std::fmt::Display for CheckPassed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        unimplemented!("API design crate")
    }
}

/// The checks of `perennial check`, from code, with no worker and no database. A Rust registry is code, so this runs
/// as a test of the app (`definitions_pass_the_check`). A test build unwinds whatever the profile sets, so a test
/// never reports `PANIC_STRATEGY_IS_ABORT` or `BLOCKING_DURABLE_BODY_NEEDS_PANIC_UNWIND`: `Client::create` and the
/// `check` command of the program's own binary read the panic strategy of that binary.
pub fn check(definitions: &Definitions) -> Result<CheckPassed, InvalidConfig> {
    unimplemented!("API design crate")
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
pub struct SqlState {
    _private: (),
}

impl SqlState {
    /// The SQLSTATE that `text` is.
    pub fn parse(_text: &str) -> Result<SqlState, SqlStateRefused> {
        unimplemented!("API design crate")
    }

    /// The five characters.
    pub fn as_str(&self) -> &str {
        unimplemented!("API design crate")
    }
}

impl std::fmt::Display for SqlState {
    fn fmt(&self, _f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        unimplemented!("API design crate")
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
    fn fmt(&self, _f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        unimplemented!("API design crate")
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

#[cfg(feature = "tokio-postgres")]
impl CallerConnection for tokio_postgres::Transaction<'_> {
    async fn execute(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<u64, CallerStatementError> {
        unimplemented!("API design crate")
    }
    async fn query(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, CallerStatementError> {
        unimplemented!("API design crate")
    }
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
    _private: (),
}

impl StepConnection {
    /// Runs one statement and answers its rows and the row count of its command.
    pub async fn execute(
        &mut self,
        statement: &str,
        params: &[SqlValue],
    ) -> Result<StatementAnswer, DatabaseStatementFailed> {
        unimplemented!("API design crate")
    }
}

/// The connection of a [`CallerTransaction`]: the connection of a driver ([`CallerConnection`]), or the
/// [`StepConnection`] of a database step. Sealed: an application implements `CallerConnection` for its driver.
pub trait TransactionConnection: transaction_connection::Sealed + Send {}

impl<C: CallerConnection> TransactionConnection for C {}
impl TransactionConnection for StepConnection {}

mod transaction_connection {
    pub trait Sealed {}
    impl<C: super::CallerConnection> Sealed for C {}
    impl Sealed for super::StepConnection {}
}

/// The caller's own transaction on the Perennial database. Its two objects say when a call takes effect:
/// [`now`](CallerTransaction::now) writes the call in the transaction, and
/// [`after_commit`](CallerTransaction::after_commit) holds the call, which Perennial applies after the commit. There is no
/// `Maybe…`: the caller's commit decides. A failed call leaves the transaction able only to roll back (Perennial runs a
/// statement that fails on purpose), so the row and the run are stored together, or not at all. It has no `Drop`: the
/// caller's driver transaction commits or rolls back, and the borrow ends at the last call.
pub struct CallerTransaction<'c, C: TransactionConnection = StepConnection> {
    connection: &'c mut C,
}

impl<'c, C: TransactionConnection> CallerTransaction<'c, C> {
    /// The driver connection of this open transaction.
    pub fn connection(&mut self) -> &mut C {
        self.connection
    }
    /// The calls that are written in this transaction: `send`, `start`, `send_batch`, `start_batch` and `rerun`.
    pub fn now(&mut self) -> CallsNow<'_, C> {
        unimplemented!("API design crate")
    }
    /// The calls that Perennial applies after this transaction commits: every keyed call and every signal.
    pub fn after_commit(&mut self) -> CallsAfterCommit<'_, C> {
        unimplemented!("API design crate")
    }
}

/// `tx.now()`: the calls that Perennial writes in the caller's transaction (`…OnCommit`). The run exists if and only if the
/// transaction commits, and a refusal comes before the commit. A new run with no key is written there: a send, a start, a
/// batch of each, and a rerun. Every other call is in `tx.after_commit()`. Nothing of the run executes at the call: a
/// worker takes it after the commit.
pub struct CallsNow<'t, C: TransactionConnection = StepConnection> {
    connection: &'t mut C,
}

impl<'t, C: TransactionConnection> CallsNow<'t, C> {
    pub async fn send<In: Value, T: Value, E: PerennialError>(
        &mut self,
        call: TaskCall<In, T, E>,
    ) -> Result<SentOnCommit<TaskRunRef<In, T, E>>, TxSendReason> {
        unimplemented!("API design crate")
    }
    /// 1 to 1,000 unkeyed sends.
    pub async fn send_batch<In: Value, T: Value, E: PerennialError>(
        &mut self,
        calls: Vec<TaskCall<In, T, E>>,
    ) -> Result<BatchSentOnCommit<TaskRunRef<In, T, E>>, TxBatchSendReason> {
        unimplemented!("API design crate")
    }
    pub async fn start<S: StartCall>(
        &mut self,
        call: S,
    ) -> Result<StartedOnCommit<S::Run>, TxStartReason> {
        unimplemented!("API design crate")
    }
    /// 1 to 1,000 unkeyed starts.
    pub async fn start_batch<S: StartCall>(
        &mut self,
        calls: Vec<S>,
    ) -> Result<BatchStartedOnCommit<S::Run>, TxBatchStartReason> {
        unimplemented!("API design crate")
    }
    pub async fn rerun<R: RunRef>(
        &mut self,
        source: &R,
        reason: &str,
    ) -> Result<RerunOnCommit<R>, R::TransactionRerunReason> {
        unimplemented!("API design crate")
    }
}

/// `tx.after_commit()`: the held calls (`…Held`). The transaction stores the call, and Perennial applies it after the commit.
/// The apply can refuse the call when the transaction has already committed: `held_answer` reads its answer. A rollback
/// leaves no call.
pub struct CallsAfterCommit<'t, C: TransactionConnection = StepConnection> {
    connection: &'t mut C,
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
        unimplemented!("API design crate")
    }
    /// 1 to 1,000 keyed sends.
    pub async fn send_batch_keyed<In: Value, T: Value, E: PerennialError>(
        &mut self,
        items: Vec<(TaskCall<In, T, E>, Once)>,
    ) -> Result<
        SendBatchHeld<TaskRunRef<In, T, E>, HeldKeyedBatchSend<TaskRunRef<In, T, E>>>,
        TxKeyedBatchSendReason,
    > {
        unimplemented!("API design crate")
    }
    pub async fn start_keyed<S: StartCall>(
        &mut self,
        call: S,
        key: Once,
    ) -> Result<StartHeld<S::Run, HeldKeyedStart<S::Run>>, TxKeyedStartReason> {
        unimplemented!("API design crate")
    }
    pub async fn start_batch_keyed<S: StartCall>(
        &mut self,
        items: Vec<(S, Once)>,
    ) -> Result<StartBatchHeld<S::Run, HeldKeyedBatchStart<S::Run>>, TxBatchStartReason> {
        unimplemented!("API design crate")
    }
    /// The signal finds its run at the apply, so a signal to a run that this transaction starts arrives after
    /// the commit.
    pub async fn signal<W: WorkflowRef, P: Value, R: Send + 'static, K: SignalRepair>(
        &mut self,
        run: &W,
        signal: SignalCall<P, R, K>,
    ) -> Result<SignalHeld<R>, TxSignalReason> {
        unimplemented!("API design crate")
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
        unimplemented!("API design crate")
    }
    pub async fn rerun_keyed<R: RunRef>(
        &mut self,
        source: &R,
        key: Once,
        reason: &str,
    ) -> Result<RerunHeld<R, HeldKeyedRerun<R>>, TxKeyedRerunReason> {
        unimplemented!("API design crate")
    }
}

/// The caller's own transaction on a separate [`AppDatabase`] (`transaction_in`). It has only
/// [`after_commit`](OutboxTransaction::after_commit): no call can be a part of the commit of another database. Nothing is
/// written when the caller rolls back.
pub struct OutboxTransaction<'c, C: CallerConnection> {
    connection: &'c mut C,
}

impl<'c, C: CallerConnection> OutboxTransaction<'c, C> {
    /// The driver connection of this open transaction.
    pub fn connection(&mut self) -> &mut C {
        self.connection
    }
    /// The calls that Perennial applies after this transaction commits.
    pub fn after_commit(&mut self) -> OutboxCallsAfterCommit<'_, C> {
        unimplemented!("API design crate")
    }
}

/// `tx.after_commit()` of a transaction on an app database: every call writes one outbox row and is held (`…Held`). Perennial
/// applies it on the Perennial database after the commit. The apply can refuse the call: `held_answer` reads its answer.
pub struct OutboxCallsAfterCommit<'t, C: CallerConnection> {
    connection: &'t mut C,
}

impl<'t, C: CallerConnection> OutboxCallsAfterCommit<'t, C> {
    pub async fn send<In: Value, T: Value, E: PerennialError>(
        &mut self,
        call: TaskCall<In, T, E>,
    ) -> Result<SendHeld<TaskRunRef<In, T, E>>, OutboxCallReason> {
        unimplemented!("API design crate")
    }
    pub async fn send_keyed<In: Value, T: Value, E: PerennialError>(
        &mut self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> Result<SendHeld<TaskRunRef<In, T, E>, HeldKeyedSend<TaskRunRef<In, T, E>>>, OutboxCallReason>
    {
        unimplemented!("API design crate")
    }
    pub async fn send_batch<In: Value, T: Value, E: PerennialError>(
        &mut self,
        calls: Vec<TaskCall<In, T, E>>,
    ) -> Result<SendBatchHeld<TaskRunRef<In, T, E>>, OutboxBatchReason> {
        unimplemented!("API design crate")
    }
    pub async fn send_batch_keyed<In: Value, T: Value, E: PerennialError>(
        &mut self,
        items: Vec<(TaskCall<In, T, E>, Once)>,
    ) -> Result<
        SendBatchHeld<TaskRunRef<In, T, E>, HeldKeyedBatchSend<TaskRunRef<In, T, E>>>,
        OutboxBatchReason,
    > {
        unimplemented!("API design crate")
    }
    pub async fn start<S: StartCall>(
        &mut self,
        call: S,
    ) -> Result<StartHeld<S::Run>, OutboxCallReason> {
        unimplemented!("API design crate")
    }
    pub async fn start_keyed<S: StartCall>(
        &mut self,
        call: S,
        key: Once,
    ) -> Result<StartHeld<S::Run, HeldKeyedStart<S::Run>>, OutboxCallReason> {
        unimplemented!("API design crate")
    }
    pub async fn start_batch<S: StartCall>(
        &mut self,
        calls: Vec<S>,
    ) -> Result<StartBatchHeld<S::Run>, OutboxBatchReason> {
        unimplemented!("API design crate")
    }
    pub async fn start_batch_keyed<S: StartCall>(
        &mut self,
        items: Vec<(S, Once)>,
    ) -> Result<StartBatchHeld<S::Run, HeldKeyedBatchStart<S::Run>>, OutboxBatchReason> {
        unimplemented!("API design crate")
    }
    pub async fn signal<W: WorkflowRef, P: Value, R: Send + 'static, K: SignalRepair>(
        &mut self,
        run: &W,
        signal: SignalCall<P, R, K>,
    ) -> Result<SignalHeld<R>, OutboxCallReason> {
        unimplemented!("API design crate")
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
        unimplemented!("API design crate")
    }
    pub async fn rerun<R: RunRef>(
        &mut self,
        source: &R,
        reason: &str,
    ) -> Result<RerunHeld<R>, OutboxCallReason> {
        unimplemented!("API design crate")
    }
    pub async fn rerun_keyed<R: RunRef>(
        &mut self,
        source: &R,
        key: Once,
        reason: &str,
    ) -> Result<RerunHeld<R, HeldKeyedRerun<R>>, OutboxCallReason> {
        unimplemented!("API design crate")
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
    pub fn first(size: u32) -> PageRequest {
        unimplemented!("API design crate")
    }
    pub fn after(cursor: PageCursor, size: u32) -> PageRequest {
        unimplemented!("API design crate")
    }
}

/// The ends of a run that did not complete.
pub const NOT_COMPLETED_ENDS: &[RunEndKind] = &[
    RunEndKind::Failed,
    RunEndKind::Cancelled,
    RunEndKind::DeadlinePassed,
];

/// The state of a workflow run that did not end and is not quarantined.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OpenWorkflowRunState {
    Active,
    Paused,
    Ending,
}

/// Whether a list of ended workflow runs holds the child runs too.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ChildRuns {
    Included,
    LeftOut,
}

/// The filter of `ops().list_runs`: one list for each question. Each list has a type of its own with the narrowings
/// that it takes. A set of states, ends or reasons that is not given is every one; an empty set is an `InvalidCall`.
#[derive(Debug, Clone)]
pub struct RunFilter {
    list: u8,
}

impl RunFilter {
    /// The task runs that did not end, the newest first, the runs of steps included.
    pub fn open_task_runs() -> OpenTaskRuns {
        unimplemented!("API design crate")
    }
    /// The task runs that ended, the last end first. The runs of steps are left out: `steps_of` lists them.
    pub fn ended_task_runs() -> EndedTaskRuns {
        unimplemented!("API design crate")
    }
    /// The workflow runs that did not end and are not quarantined, the newest first, child runs included.
    pub fn open_workflow_runs() -> OpenWorkflowRuns {
        unimplemented!("API design crate")
    }
    /// The workflow runs that ended, the last end first. `children`: whether the list holds the child runs too.
    pub fn ended_workflow_runs(children: ChildRuns) -> EndedWorkflowRuns {
        unimplemented!("API design crate")
    }
    /// The quarantined workflow runs, also the ones that were paused or ending, child runs included.
    pub fn quarantined_workflow_runs() -> QuarantinedWorkflowRuns {
        unimplemented!("API design crate")
    }
    /// The child runs of a workflow run, in step order.
    pub fn children_of<W: WorkflowRef>(run: &W) -> RunFilter {
        unimplemented!("API design crate")
    }
    /// The task runs of the steps of a workflow run, in step order.
    pub fn steps_of<W: WorkflowRef>(run: &W) -> RunFilter {
        unimplemented!("API design crate")
    }
    /// The reruns of a run, the newest first.
    pub fn reruns_of<R: RunRef>(run: &R) -> RunFilter {
        unimplemented!("API design crate")
    }
}

/// The list of [`RunFilter::open_task_runs`].
#[derive(Debug, Clone)]
pub struct OpenTaskRuns {
    list: u8,
}

impl OpenTaskRuns {
    /// Only the runs of this task definition. The last call of `definition` or `name` counts.
    pub fn definition<In, T, E>(
        self,
        definition: DefinitionRef<TaskRunRef<In, T, E>>,
    ) -> OpenTaskRuns {
        unimplemented!("API design crate")
    }
    /// Only the runs of the task with this registered name.
    pub fn name(self, name: &str) -> OpenTaskRuns {
        unimplemented!("API design crate")
    }
    /// Only runs in one of `states`.
    pub fn states(self, states: &[TaskRunOpenCode]) -> OpenTaskRuns {
        unimplemented!("API design crate")
    }
    /// Only runs whose id was made before `at`.
    pub fn before(self, at: Timestamp) -> OpenTaskRuns {
        unimplemented!("API design crate")
    }
}

impl From<OpenTaskRuns> for RunFilter {
    fn from(filter: OpenTaskRuns) -> RunFilter {
        unimplemented!("API design crate")
    }
}

/// The list of [`RunFilter::ended_task_runs`].
#[derive(Debug, Clone)]
pub struct EndedTaskRuns {
    list: u8,
}

impl EndedTaskRuns {
    /// Only the runs of this task definition. The last call of `definition` or `name` counts.
    pub fn definition<In, T, E>(
        self,
        definition: DefinitionRef<TaskRunRef<In, T, E>>,
    ) -> EndedTaskRuns {
        unimplemented!("API design crate")
    }
    /// Only the runs of the task with this registered name.
    pub fn name(self, name: &str) -> EndedTaskRuns {
        unimplemented!("API design crate")
    }
    /// Only runs with one of `ends`. [`NOT_COMPLETED_ENDS`]: the runs that did not complete.
    pub fn ends(self, ends: &[RunEndKind]) -> EndedTaskRuns {
        unimplemented!("API design crate")
    }
    /// Only runs that ended before `at`.
    pub fn before(self, at: Timestamp) -> EndedTaskRuns {
        unimplemented!("API design crate")
    }
}

impl From<EndedTaskRuns> for RunFilter {
    fn from(filter: EndedTaskRuns) -> RunFilter {
        unimplemented!("API design crate")
    }
}

/// The list of [`RunFilter::open_workflow_runs`].
#[derive(Debug, Clone)]
pub struct OpenWorkflowRuns {
    list: u8,
}

impl OpenWorkflowRuns {
    /// Only the runs of this workflow definition: its version. The last call of `definition` or `name` counts.
    pub fn definition<W: WorkflowRef>(self, definition: DefinitionRef<W>) -> OpenWorkflowRuns {
        unimplemented!("API design crate")
    }
    /// Only the runs of the workflow with this registered name: every version.
    pub fn name(self, name: &str) -> OpenWorkflowRuns {
        unimplemented!("API design crate")
    }
    /// Only runs in one of `states`.
    pub fn states(self, states: &[OpenWorkflowRunState]) -> OpenWorkflowRuns {
        unimplemented!("API design crate")
    }
    /// Only runs whose id was made before `at`.
    pub fn before(self, at: Timestamp) -> OpenWorkflowRuns {
        unimplemented!("API design crate")
    }
}

impl From<OpenWorkflowRuns> for RunFilter {
    fn from(filter: OpenWorkflowRuns) -> RunFilter {
        unimplemented!("API design crate")
    }
}

/// The list of [`RunFilter::ended_workflow_runs`].
#[derive(Debug, Clone)]
pub struct EndedWorkflowRuns {
    list: u8,
}

impl EndedWorkflowRuns {
    /// Only the runs of this workflow definition: its version. The last call of `definition` or `name` counts.
    pub fn definition<W: WorkflowRef>(self, definition: DefinitionRef<W>) -> EndedWorkflowRuns {
        unimplemented!("API design crate")
    }
    /// Only the runs of the workflow with this registered name: every version.
    pub fn name(self, name: &str) -> EndedWorkflowRuns {
        unimplemented!("API design crate")
    }
    /// Only runs with one of `ends`. [`NOT_COMPLETED_ENDS`]: the runs that did not complete.
    pub fn ends(self, ends: &[RunEndKind]) -> EndedWorkflowRuns {
        unimplemented!("API design crate")
    }
    /// Only runs that ended before `at`.
    pub fn before(self, at: Timestamp) -> EndedWorkflowRuns {
        unimplemented!("API design crate")
    }
}

impl From<EndedWorkflowRuns> for RunFilter {
    fn from(filter: EndedWorkflowRuns) -> RunFilter {
        unimplemented!("API design crate")
    }
}

/// The list of [`RunFilter::quarantined_workflow_runs`].
#[derive(Debug, Clone)]
pub struct QuarantinedWorkflowRuns {
    list: u8,
}

impl QuarantinedWorkflowRuns {
    /// Only the runs of this workflow definition: its version. The last call of `definition` or `name` counts.
    pub fn definition<W: WorkflowRef>(
        self,
        definition: DefinitionRef<W>,
    ) -> QuarantinedWorkflowRuns {
        unimplemented!("API design crate")
    }
    /// Only the runs of the workflow with this registered name: every version.
    pub fn name(self, name: &str) -> QuarantinedWorkflowRuns {
        unimplemented!("API design crate")
    }
    /// Only runs with one of `reasons`.
    pub fn reasons(self, reasons: &[QuarantineReason]) -> QuarantinedWorkflowRuns {
        unimplemented!("API design crate")
    }
    /// Only runs whose quarantine began before `at`.
    pub fn before(self, at: Timestamp) -> QuarantinedWorkflowRuns {
        unimplemented!("API design crate")
    }
}

impl From<QuarantinedWorkflowRuns> for RunFilter {
    fn from(filter: QuarantinedWorkflowRuns) -> RunFilter {
        unimplemented!("API design crate")
    }
}

/// Schedules at run time. A schedule is declared in code (`Definitions::schedules`) or made at run time with
/// `schedules().create` (owned by data). `reason`: 1 to 1,024 bytes, kept with the command.
#[derive(Debug)]
pub struct Schedules {
    client: (),
}

impl Schedules {
    /// Creates a schedule that data owns. The schedule value is the same as a code schedule.
    pub async fn create(&self, schedule: Schedule, reason: &str) -> ScheduleCreateOutcome {
        unimplemented!("API design crate")
    }
    /// Changes a schedule that data owns to `schedule` (found by its name).
    // `change` takes the same `Schedule` value as `create` (not one argument per field).
    pub async fn change(
        &self,
        schedule: Schedule,
        reason: &str,
    ) -> ScheduleChangeOutcome<ScheduleChangeReason> {
        unimplemented!("API design crate")
    }
    pub async fn remove(
        &self,
        name: &str,
        reason: &str,
    ) -> ScheduleChangeOutcome<ScheduleRemoveReason> {
        unimplemented!("API design crate")
    }
    /// Pauses the schedule: it fires no run until `resume`.
    pub async fn pause(&self, name: &str, reason: &str) -> CommandOutcome<SchedulePauseReason> {
        unimplemented!("API design crate")
    }
    /// Resumes a paused schedule. The fire times that passed during the pause follow the schedule's `catch_up`: the
    /// newest `catch_up` of them fire once each, oldest first; the older ones are skipped and counted
    /// (`skipped_before` of the next fire).
    pub async fn resume(&self, name: &str, reason: &str) -> CommandOutcome<SchedulePauseReason> {
        unimplemented!("API design crate")
    }
    /// Fires one fire time by hand; the manual fire and the scheduled fire of that time are one run.
    pub async fn fire(
        &self,
        name: &str,
        fire_time: Timestamp,
        reason: &str,
    ) -> ScheduleFireOutcome {
        unimplemented!("API design crate")
    }
    pub async fn state(&self, name: &str) -> Result<ScheduleState, ScheduleReadReason> {
        unimplemented!("API design crate")
    }
    /// The fire history of a schedule, bounded to `[from, to]` when given.
    pub async fn fires(
        &self,
        name: &str,
        from: Option<Timestamp>,
        to: Option<Timestamp>,
        page: PageRequest,
    ) -> Result<Page<Fire>, ScheduleFiresReadReason> {
        unimplemented!("API design crate")
    }
}

/// Queues at run time.
#[derive(Debug)]
pub struct Queues {
    client: (),
}

impl Queues {
    pub async fn state(&self, name: &str) -> Result<QueueState, QueueReadReason> {
        unimplemented!("API design crate")
    }
    pub async fn pause(&self, name: &str, reason: &str) -> CommandOutcome<QueueCommandReason> {
        unimplemented!("API design crate")
    }
    pub async fn resume(&self, name: &str, reason: &str) -> CommandOutcome<QueueCommandReason> {
        unimplemented!("API design crate")
    }
}

/// Where the attempts of a task run. A task that crashes shared child processes is found by the engine and runs alone.
#[derive(Debug)]
pub struct Tasks {
    client: (),
}

impl Tasks {
    /// Where the attempts of the task run.
    pub async fn state(&self, name: &str) -> Result<TaskState, TaskStateReadReason> {
        unimplemented!("API design crate")
    }
    /// Every new attempt of the task runs alone in an isolated child process, until `share_again`. Attempts that run now
    /// go on where they are.
    pub async fn run_alone(&self, name: &str, reason: &str) -> CommandOutcome<TaskCommandReason> {
        unimplemented!("API design crate")
    }
    /// The attempts of the task share a process again, and nothing is known against it. For use after a repair.
    pub async fn share_again(&self, name: &str, reason: &str) -> CommandOutcome<TaskCommandReason> {
        unimplemented!("API design crate")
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
#[derive(Debug)]
pub struct Limits {
    client: (),
}

impl Limits {
    pub async fn set_max_open(
        &self,
        name: &str,
        max_open: u32,
        reason: &str,
    ) -> LimitSetMaxOpenOutcome {
        unimplemented!("API design crate")
    }
    pub async fn state(&self, name: &str) -> Result<RunLimitState, LimitReadReason> {
        unimplemented!("API design crate")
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
        unimplemented!("API design crate")
    }
}

/// The event feed: every run event in transaction order, for registered readers.
#[derive(Debug)]
pub struct Feed {
    client: (),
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
        unimplemented!("API design crate")
    }
    pub async fn unregister(&self, name: &str) -> FeedUnregisterOutcome {
        unimplemented!("API design crate")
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
        unimplemented!("API design crate")
    }
    pub async fn current_position(&self) -> Result<FeedPosition, OpsReadReason> {
        unimplemented!("API design crate")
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
#[derive(Debug, Clone)]
pub struct WebAccess {
    callers: (),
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
        unimplemented!("API design crate")
    }
    /// Each caller that reaches the server reads every run, and gives commands with `allow_commands` true: for a server
    /// that checks its callers itself, or that only trusted callers reach. `hosts`: the names under which the page is
    /// served, such as `localhost`, with no port; a request to another host gets 421. An empty list, or a text that is no
    /// host name, is a defect of `web_ui` (a panic with `PerennialDefect`).
    pub fn open_to_every_caller(hosts: impl IntoIterator<Item = impl Into<String>>) -> WebAccess {
        unimplemented!("API design crate")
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
        unimplemented!("API design crate")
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
#[derive(Debug)]
#[must_use]
pub struct WebUi {
    allow_commands: bool,
}

impl WebUi {
    /// Links the trace id in a task detail with `link`. With no link the page shows the trace id as text.
    pub fn trace_link(self, link: &TraceLink) -> WebUi {
        unimplemented!("API design crate")
    }
    /// Adds the style sheet at `url` to the page, after its own. `url` is a path of the own site or an `http` or
    /// `https` URL. A URL that the content policy of the page cannot allow (a user name, an IPv6 address, another scheme)
    /// is a defect (a panic with `PerennialDefect`).
    pub fn style_sheet_url(self, url: impl Into<String>) -> WebUi {
        unimplemented!("API design crate")
    }
    /// Handles one HTTP request.
    pub async fn handle(&self, request: WebUiRequest) -> WebUiResponse {
        unimplemented!("API design crate")
    }
}

/// Operator, monitoring and deploy calls.
#[derive(Debug)]
pub struct Ops {
    client: (),
}

impl Ops {
    pub async fn list_runs(
        &self,
        filter: impl Into<RunFilter>,
        page: PageRequest,
    ) -> Result<RunPage, ListRunsReason> {
        unimplemented!("API design crate")
    }
    /// The health checks of the cluster and the live worker snapshots.
    pub async fn health(&self) -> Result<HealthReport, OpsReadReason> {
        unimplemented!("API design crate")
    }
    /// Asks a worker on any host to drain: it takes no new work and lets running work finish.
    pub async fn drain_worker(
        &self,
        worker: &WorkerId,
        reason: &str,
    ) -> CommandOutcome<WorkerDrainReason> {
        unimplemented!("API design crate")
    }
    /// The registered versions of workflow `name` (every version when `version` is `None`).
    pub async fn registered_workflow(
        &self,
        name: &str,
        version: Option<u16>,
    ) -> Result<RegisteredWorkflow, RegisteredWorkflowReason> {
        unimplemented!("API design crate")
    }
    pub async fn database_time(&self) -> Result<Timestamp, OpsReadReason> {
        unimplemented!("API design crate")
    }
    /// The checks of `perennial check --live`: this build against the live database.
    pub async fn check_live(&self) -> Result<LiveCheckAnswer, OpsReadReason> {
        unimplemented!("API design crate")
    }
    /// Installs the outbox table and its queue index in the separate app database `database` (idempotent; one
    /// transaction). The schema must exist. The answer is `OutboxInstalled`, `OutboxAlreadyCurrent` or
    /// `OutboxNotInstalled(reason)`.
    pub async fn install_outbox(&self, database: &str) -> OutboxInstallOutcome {
        unimplemented!("API design crate")
    }
    /// Runs this build's durable-function code against the records of its open runs, with no side effect.
    /// `max_runs`: 1 to 1,000,000.
    pub async fn replay_test(&self, max_runs: u32) -> Result<ReplayAnswer, ReplayTestReason> {
        unimplemented!("API design crate")
    }
    /// Calls `handler` in the handler child process of this worker (a child that the worker starts from this same
    /// binary) for each event that this worker writes (local telemetry; use `feed` for durable reads). At most 32
    /// handlers; a call with no `Worker`, after `serve()` started, or past the 32nd handler is a defect (a panic with
    /// `PerennialDefect`).
    pub fn on_notice(&self, handler: impl Fn(&FeedEvent) + Send + Sync + 'static) {
        unimplemented!("API design crate")
    }
    /// The monitoring web UI. `access` says who reaches it. `allow_commands` false: read only, whatever `access` grants. Its
    /// other options are builders of [`WebUi`].
    pub fn web_ui(&self, access: WebAccess, allow_commands: bool) -> WebUi {
        unimplemented!("API design crate")
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The client
// ---------------------------------------------------------------------------------------------------------------------

/// The async client. `reason` of a command: 1 to 1,024 bytes, kept in the run's history. Every wait is bounded by
/// `max_wait` (zero or more, no maximum): a length of zero reads the current answer once and does not wait (`wait`
/// then gives `StillOpen` for an open run). A call of the client inside a worker child process is a defect (a panic with
/// `PerennialDefect`): a body uses `attempt.app()` or its context.
// zero is a length, not a sentinel; a durable wait in a body keeps "above 0".
#[derive(Debug)]
pub struct Client {
    schedules: Schedules,
    queues: Queues,
    tasks: Tasks,
    limits: Limits,
    feed: Feed,
    ops: Ops,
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
        unimplemented!("API design crate")
    }
    /// Closes the connections of the client. Takes `&self`, so a client held by reference (a `static` or an `Arc`) can
    /// close. It waits up to 5 seconds for the calls in flight that write. A call after it is a defect, and a call that
    /// is still in flight then can be one. There is no close on drop (a drop cannot wait for I/O).
    /// When the only caller drops the future, the close rests: the next close of a client that shares the connections
    /// goes on with it, and the drop of the last such client closes the connections with no wait for the writes.
    /// A worker of the client that still drains has connections of its own: the calls of its running attempts go on.
    pub async fn close(&self) -> CloseOutcome {
        unimplemented!("API design crate")
    }
    /// The same client with another `give_up_after`: how long its calls repeat a lost or failed database call (zero is
    /// one try). It shares the connections.
    ///
    /// It does not limit the whole call. A try that has started is not cut, and each of its steps can take 30 seconds,
    /// or `acquire_timeout` when that is longer, for its wait for a connection and its statements together, and then 10
    /// seconds for the cancel of a statement.
    // The Rust form of the per-call `give_up_after` of the model (Rust has no keyword arguments).
    /// Refused as `Config::give_up_after` is by `create`: a bound with a part below a microsecond
    /// (`DURATION_NOT_WHOLE_MICROSECONDS`), and a bound above `u64::MAX` microseconds (`VALUE_OUT_OF_BOUND`).
    pub fn with_give_up_after(&self, bound: Duration) -> Result<Client, InvalidConfig> {
        unimplemented!("API design crate")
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
        unimplemented!("API design crate")
    }
    /// Sends one task run guarded by an idempotency key.
    pub async fn send_keyed<In: Value, T: Value, E: PerennialError>(
        &self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> KeyedSendOutcome<TaskRunRef<In, T, E>> {
        unimplemented!("API design crate")
    }
    /// Sends 1 to 1,000 unkeyed task runs of one task in one transaction. A keyed item goes to `send_batch_keyed`.
    pub async fn send_batch<In: Value, T: Value, E: PerennialError>(
        &self,
        calls: Vec<TaskCall<In, T, E>>,
    ) -> BatchSendOutcome<TaskRunRef<In, T, E>> {
        unimplemented!("API design crate")
    }
    /// Sends 1 to 1,000 keyed task runs of one task in one transaction.
    pub async fn send_batch_keyed<In: Value, T: Value, E: PerennialError>(
        &self,
        items: Vec<(TaskCall<In, T, E>, Once)>,
    ) -> KeyedBatchSendOutcome<TaskRunRef<In, T, E>> {
        unimplemented!("API design crate")
    }
    /// Starts one workflow run (a durable function or a graph).
    pub async fn start<S: StartCall>(&self, call: S) -> StartOutcome<S::Run> {
        unimplemented!("API design crate")
    }
    /// Starts one workflow run guarded by an idempotency key.
    pub async fn start_keyed<S: StartCall>(&self, call: S, key: Once) -> KeyedStartOutcome<S::Run> {
        unimplemented!("API design crate")
    }
    /// Starts 1 to 1,000 unkeyed runs of one workflow in one transaction.
    pub async fn start_batch<S: StartCall>(&self, calls: Vec<S>) -> BatchStartOutcome<S::Run> {
        unimplemented!("API design crate")
    }
    /// Starts 1 to 1,000 keyed runs of one workflow in one transaction.
    pub async fn start_batch_keyed<S: StartCall>(
        &self,
        items: Vec<(S, Once)>,
    ) -> KeyedBatchStartOutcome<S::Run> {
        unimplemented!("API design crate")
    }
    /// Sends a signal to an open workflow run. A signal with a reply type goes to a durable-function run only.
    pub async fn signal<W: WorkflowRef, P: Value, R: Send + 'static, K: SignalRepair>(
        &self,
        run: &W,
        signal: SignalCall<P, R, K>,
    ) -> K::Outcome<R, SignalReason> {
        unimplemented!("API design crate")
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
        unimplemented!("API design crate")
    }
    /// Starts a new run from the input of a failed, cancelled or deadline-passed run (`Origin::RerunOf`).
    pub async fn rerun<R: RunRef>(
        &self,
        source: &R,
        reason: &str,
    ) -> RerunOutcome<R, R::RerunReason> {
        unimplemented!("API design crate")
    }
    pub async fn rerun_keyed<R: RunRef>(
        &self,
        source: &R,
        key: Once,
        reason: &str,
    ) -> KeyedRerunOutcome<R, R::KeyedRerunReason> {
        unimplemented!("API design crate")
    }
    /// Repairs a lost write, with the same run id: it answers the first call if it committed, else it makes the same
    /// request now. The same call again repairs a lost write with a key too, and its repeat can name the run of another
    /// call.
    pub async fn repeat<M: Repeatable>(&self, maybe: M) -> M::Outcome {
        unimplemented!("API design crate")
    }
    /// The ref of the form that a workflow run has, from its id alone (values left encoded).
    pub async fn workflow_run(
        &self,
        id: &WorkflowRunId,
    ) -> Result<EncodedWorkflowRunRef, WorkflowRunReadReason> {
        unimplemented!("API design crate")
    }
    /// The run that an idempotency key of `definition` names now.
    pub async fn run_for_key<R>(
        &self,
        definition: DefinitionRef<R>,
        key: &str,
    ) -> Result<RunForKeyAnswer<R>, RunForKeyReason> {
        unimplemented!("API design crate")
    }
    /// Wraps the caller's connection to the Perennial database, in an open transaction. No I/O.
    pub fn transaction<'c, C: CallerConnection>(
        &self,
        connection: &'c mut C,
    ) -> CallerTransaction<'c, C> {
        unimplemented!("API design crate")
    }
    /// Wraps the caller's connection to the separate app database `app_database` (every call is held in its outbox).
    /// No I/O.
    pub fn transaction_in<'c, C: CallerConnection>(
        &self,
        connection: &'c mut C,
        app_database: &str,
    ) -> OutboxTransaction<'c, C> {
        unimplemented!("API design crate")
    }
    /// Reads the answer of the apply of a held call (`held.call`).
    pub async fn held_answer<D: HeldCall>(
        &self,
        call: &D,
    ) -> Result<HeldAnswer<D::ApplyOutcome>, HeldAnswerReadReason> {
        unimplemented!("API design crate")
    }
    /// Waits until the run ends, up to `max_wait`. A pause is not an end.
    pub async fn wait<R: RunRef>(
        &self,
        run: &R,
        max_wait: Duration,
    ) -> Result<WaitAnswer<R::Output, R::StateCode>, WaitError<R::Error, R::EndReason>> {
        unimplemented!("API design crate")
    }
    /// Answers a workflow run's state at once, with its change token (for a later `wait_change_after`). A task run
    /// has no state wait: wait for its end, a published value or its output.
    pub async fn wait_change<W: WorkflowRef>(
        &self,
        run: &W,
        max_wait: Duration,
    ) -> Result<ChangeWaitAnswer<WorkflowRunFacts>, ChangeWaitReason> {
        unimplemented!("API design crate")
    }
    /// Waits up to `max_wait` for the next state change of a workflow run after `after`.
    pub async fn wait_change_after<W: WorkflowRef>(
        &self,
        run: &W,
        after: &ChangeToken,
        max_wait: Duration,
    ) -> Result<ChangeWaitAnswer<WorkflowRunFacts>, TokenChangeWaitReason> {
        unimplemented!("API design crate")
    }
    /// Answers the latest published value at once if one exists, else waits up to `max_wait` for the first one.
    pub async fn wait_published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
        max_wait: Duration,
    ) -> Result<PublishedWaitAnswer<V, R::StateCode>, PublishedWaitReason> {
        unimplemented!("API design crate")
    }
    /// Waits up to `max_wait` for the next published value after `after`.
    pub async fn wait_published_after<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
        after: &ChangeToken,
        max_wait: Duration,
    ) -> Result<PublishedWaitAnswer<V, R::StateCode>, TokenPublishedWaitReason> {
        unimplemented!("API design crate")
    }
    /// Waits up to `max_wait` for the reply to a signal whose reply type crosses the wire.
    pub async fn wait_reply<R: Value>(
        &self,
        signaled: &Signaled<R>,
        max_wait: Duration,
    ) -> Result<ReplyWaitAnswer<R>, ReplyWaitReason> {
        unimplemented!("API design crate")
    }
    /// Waits for live output chunks after `after` (`None`: chunk 1 of the newest attempt). Chunk numbers start again
    /// at 1 in every attempt; a position of an earlier attempt starts the newest attempt at chunk 1.
    pub async fn wait_output<In, T, E>(
        &self,
        run: &TaskRunRef<In, T, E>,
        after: Option<OutputPosition>,
        max_wait: Duration,
    ) -> Result<OutputWaitAnswer, OutputWaitReason> {
        unimplemented!("API design crate")
    }
    /// Reads the state of a run. One failed fact: `Err(reason)`.
    pub async fn state<R: RunRef>(&self, run: &R) -> Result<R::Facts, ReadReason> {
        unimplemented!("API design crate")
    }
    pub async fn input<R: RunRef>(&self, run: &R) -> Result<R::Input, InputReadReason> {
        unimplemented!("API design crate")
    }
    /// Reads the latest value that the run published under this name.
    pub async fn published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
    ) -> Result<PublishedReadAnswer<V>, PublishedReadReason> {
        unimplemented!("API design crate")
    }
    /// The attempts of a task run, in attempt order.
    pub async fn attempts<In, T, E>(
        &self,
        run: &TaskRunRef<In, T, E>,
    ) -> Result<Vec<AttemptFacts>, ReadReason> {
        unimplemented!("API design crate")
    }
    pub async fn steps<W: WorkflowRef>(
        &self,
        run: &W,
        page: PageRequest,
    ) -> Result<Page<StepFacts>, W::StepsReadReason> {
        unimplemented!("API design crate")
    }
    /// One step read with the definition that it runs, or one signal wait node of a graph read with the signal that it
    /// waits for. A step of another definition: `InvalidCall` (`StepOfAnotherDefinition`).
    pub async fn step<W: WorkflowRef, D: StepReadDefinition<W>>(
        &self,
        run: &W,
        step: impl Into<W::Step>,
        definition: D,
    ) -> Result<StepState<D::Outcome>, W::StepReadReason> {
        unimplemented!("API design crate")
    }
    /// The runs that the run end hooks started.
    pub async fn end_hooks<W: WorkflowRef>(
        &self,
        run: &W,
    ) -> Result<EndHooksReadAnswer, ReadReason> {
        unimplemented!("API design crate")
    }
    /// The runs that the end hooks of one step started (`step`: a 1-based step number or a node id).
    pub async fn step_end_hooks<W: WorkflowRef>(
        &self,
        run: &W,
        step: impl Into<W::Step>,
    ) -> Result<EndHooksReadAnswer, W::StepEndHooksReadReason> {
        unimplemented!("API design crate")
    }
    /// The run's events with their times, in order (the feed gives positions; a history row has none).
    pub async fn history<W: WorkflowRef>(
        &self,
        run: &W,
        page: PageRequest,
    ) -> Result<Page<HistoryRow>, PageReadReason> {
        unimplemented!("API design crate")
    }
    /// Cancels a run. A workflow run cancels its open steps and child runs. A cancel of a run quarantined while
    /// ending lifts the quarantine and keeps the run's intended end.
    pub async fn cancel<R: RunRef>(
        &self,
        run: &R,
        how: R::CancelHow,
        reason: &str,
    ) -> CommandOutcome<R::CancelReason> {
        unimplemented!("API design crate")
    }
    pub async fn pause<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> CommandOutcome<WorkflowCommandReason> {
        unimplemented!("API design crate")
    }
    pub async fn resume<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> CommandOutcome<WorkflowCommandReason> {
        unimplemented!("API design crate")
    }
    /// Lets a quarantined run go on after its cause is fixed; `quarantine` names the quarantine that the fix answers.
    pub async fn unblock<W: WorkflowRef>(
        &self,
        run: &W,
        quarantine: &QuarantineId,
        reason: &str,
    ) -> CommandOutcome<UnblockReason> {
        unimplemented!("API design crate")
    }
    /// Ends the workflow run as failed (`FailedByOperator`) and cancels its open steps.
    pub async fn fail<W: WorkflowRef>(
        &self,
        run: &W,
        running_steps: RunningSteps,
        reason: &str,
    ) -> CommandOutcome<WorkflowCommandReason> {
        unimplemented!("API design crate")
    }
    /// Asks a durable-function run to end (`window` above 0): its code decides; after `window` it ends cancelled. It
    /// takes only a `DurableRunRef`, so a graph run here fails the build.
    pub async fn request_end<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        window: Duration,
        reason: &str,
    ) -> RequestEndOutcome<RequestEndReason> {
        unimplemented!("API design crate")
    }
    /// Moves an open durable-function run to `version` (checked by replay); a refused move leaves the run unchanged.
    pub async fn move_to_version<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        version: u16,
        reason: &str,
    ) -> VersionMoveOutcome<VersionMoveReason> {
        unimplemented!("API design crate")
    }
    /// Registers the definitions and runs the worker (and the scheduler, when configured) until a stop signal or a
    /// drain request. No worker configured: `InvalidCall` (`WorkerConfigMissing`). A worker that runs when a
    /// migration commits whose oldest served schema version is above this build stops at once and gives `DeployError`
    /// `DatabaseSchemaNewerThanClient` with `ReasonTarget::SchemaVersions`. Keep the future until it ends: a drop of it
    /// gives the worker no drain. To stop the worker, send the process a stop signal or drain the worker.
    pub async fn serve(&self) -> Result<WorkerStopped, ServeReason> {
        unimplemented!("API design crate")
    }
}
