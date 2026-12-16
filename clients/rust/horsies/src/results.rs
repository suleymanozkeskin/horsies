//! Refusals: the three kinds, the domain refusals, the retry conditions and the codes.
//!
//! - Three infrastructure kinds hold the causes of the database, the deployment and the input check:
//!   [`TransientError`] (retry `Later`), [`DeployError`] (retry `AfterDeploymentChange`), [`InvalidCall`] (retry
//!   `AfterCallChange`). Each cause keeps its own code inside its kind.
//! - Every other refusal is a domain or recovery struct of its own, never wrapped in a kind.
//! - Every refusal struct states its retry condition as the constant `RETRY` and its code as `CODE` (a kind's code is
//!   per value: its `code` field). The table at the end of this file gives both for every struct.
//! - A refusal is built only by horsies (`#[non_exhaustive]`); a program reads its public fields.

use chrono::{DateTime, Utc};

use crate::runs::{
    EncodedValue, FeedPosition, QuarantineId, RunEndKind, RunKey, TaskRunId, TaskRunStateCode,
    WorkflowRunId, WorkflowRunStateCode,
};

/// The panic payload of a programmer defect or a catastrophic failure. It is never returned. Examples: a call of the
/// outer client inside a worker child process, a node value used outside a node input, a corrupt stored byte, or an
/// unrecognized PostgreSQL SQLSTATE.
#[derive(Debug, Clone)]
pub struct HorsiesDefect {
    /// The call, definition, or component where the defect occurred.
    pub subject: String,
    /// Human-readable description of the defect.
    pub cause: String,
}

impl std::fmt::Display for HorsiesDefect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.subject, self.cause)
    }
}

/// When the same call can succeed after a refusal, and what to do. Each value has one meaning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryCondition {
    /// The same call is refused again. Change the call or its input.
    AfterCallChange,
    /// The target is gone for good. Drop the call.
    Never,
    /// The same call can succeed after an operator changes the deployment.
    AfterDeploymentChange,
    /// Nothing was written. The same call later can succeed with no other change.
    Later,
    /// Nothing was written. The target's state refuses the call now; the same call can succeed after it changes.
    AfterTargetStateChange,
    /// The reply was lost after the commit may have happened. Repair it with `repeat`, never with a new call.
    OnlyAsRepeat,
    /// The reply was lost after the commit may have happened. The call sets a value, so the same call again repairs it.
    SameCallAgain,
    /// No call can tell whether the first call committed. Reconcile with the ids that the refusal holds.
    ReconcileByIds,
    /// The caller's own transaction is aborted. Roll it back; the whole transaction can run again when the cause clears.
    AfterCallerTransactionRestart,
}

impl RetryCondition {
    /// The stable text (`"LATER"`).
    pub fn as_text(&self) -> &'static str {
        crate::mirror::retry_condition_to_core(*self).as_str()
    }
}

impl std::fmt::Display for RetryCondition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_text())
    }
}

/// The causes of a [`TransientError`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransientCode {
    DatabaseUnreachable,
    DatabaseConnectionLost,
    DatabasePoolWaitTimedOut,
    DatabaseConnectionLimitReached,
    DatabaseServerResourcesExhausted,
    DatabaseServerOutOfMemory,
    DatabaseTransactionConflict,
    DatabaseTransactionRolledBack,
    DatabaseLockWaitTimedOut,
    DatabaseStatementTimedOut,
    DatabaseServerUnavailable,
    /// Only on read-only calls that receive PostgreSQL SQLSTATE 40003 (`statement_completion_unknown`).
    DatabaseStatementCompletionUnknown,
    IdRangeNotOpen,
    KeyMovedDuringCall,
    AppDatabaseUnreachable,
}

/// The causes of a [`DeployError`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeployCode {
    DatabaseServerDiskFull,
    DatabaseAuthenticationRefused,
    DatabasePermissionDenied,
    DatabaseSchemaObjectMissing,
    DatabaseSchemaNewerThanClient,
    DatabaseSchemaOlderThanClient,
    SchemaMigrationBlockedByOlderWorkers,
    DatabaseSchemaNotOwnChain,
    DatabaseSchemaVersionDiffersFromClient,
    DatabaseOfOtherClientFamily,
    DatabaseReadOnly,
    DatabaseConfigurationLimitReached,
    DatabaseDropped,
    TaskNotRegistered,
    WorkflowVersionNotRegistered,
    NameNeverRegistered,
    QueueNotRegistered,
    QueueNotServedForTaskMode,
    RetentionClassNotRegistered,
    RunLimitNotRegistered,
    RunLimitOfDefinitionDiffers,
    ScheduleNotRegistered,
    ScheduleTargetNotRegistered,
    ClusterSettingsNotRegistered,
    SendsAndStartsTurnedOff,
    ClientClockSkewTooLarge,
    ValueOverRegisteredLimit,
    BatchTooLarge,
    CallerConnectionOtherDatabase,
    AppDatabaseReadRefused,
    RunValueUnreadable,
    RunErrorCodeUnknown,
    ValueCodecRefused,
    /// The cluster has the maximum number of distinct end hook targets (task and deadline, or workflow version); a
    /// deadline computed per call adds one each time.
    EndHookTargetMaximumReached,
    /// `PGPASSWORD`, a TLS file, `~/.pgpass`, or the user name cannot be read. `Client::create` parses the settings and
    /// reads no file; the files are read at the first connect, so this shows at the first call that needs the database.
    /// `detail` names the source.
    DatabaseConnectionSettingsUnreadable,
    /// A run limit of the definitions differs from the run limit that the database stores under its name (reuse
    /// time, behavior when full, key field or scope). `detail` names the field.
    RunLimitDefinitionConflict,
    /// A task is registered with another run limit or another scope than the database stores for its name.
    TaskRunLimitConflict,
    /// A workflow is registered in the other form (graph or durable function) than the database stores for its
    /// name.
    WorkflowFormConflict,
    /// A workflow version differs from the definition that the database stores under its number. `detail` names the
    /// field.
    VersionDefinitionConflict,
    /// A code schedule has the name of a schedule that data owns. Code does not take the name over.
    ScheduleNameOwnedByData,
    /// The host name of the worker process is empty or longer than the registry stores. The worker registers with
    /// its host name.
    WorkerHostNameInvalid,
    /// A registry table of the database has no free id left. `detail` names the table.
    RegistryIdRangeExhausted,
    /// The profile asks for `OWN_CORE` placement and the platform is not Linux.
    WorkerPlacementNotOnLinux,
    /// The CPUs that the worker process may use cannot be read, so `OWN_CORE` placement cannot be planned.
    WorkerAllowedCpusUnreadable,
    /// The profile asks for `OWN_CORE` placement and the CPUs that the worker may use hold fewer than 2 physical
    /// cores.
    WorkerTooFewCoresForOwnCore,
    /// The sibling threads of a CPU cannot be read, so `OWN_CORE` placement cannot be planned.
    WorkerCpuTopologyUnreadable,
    /// The threads of the worker process cannot be listed, so they cannot be placed on their CPUs.
    WorkerThreadsUnlisted,
    /// The worker process has more threads than the placement handles.
    WorkerThreadsAboveMaximum,
    /// The operating system refused to set the CPUs of a worker thread.
    WorkerThreadCpusRefused,
    /// The `ChildProcessStart` hook of a child process failed or ran past its `max_duration`. The worker stops and
    /// does not restart the child.
    ChildStartHookFailed,
    /// A child process slot used all its boot attempts and no child came up. `detail` names the last failure.
    ChildBootAttemptsExhausted,
    /// A child process slot met a defect again and again, with no finished task between them. `detail` names the
    /// last one.
    ChildSlotDefectsRepeated,
    /// The settled memory of a ready child process is at or above the memory limit of its kind. The app does not
    /// fit the per-child budget.
    ChildBaselineOverLimit,
    /// `LISTEN` on the session URL was accepted and the `NOTIFY` did not arrive in time. The URL does not keep
    /// session state (for example a transaction pooler). Set a direct or session-pooled session URL.
    SessionUrlKeepsNoSessionState,
    /// `LISTEN` on the relay of an app database was accepted and a `NOTIFY` through the app database URL did not
    /// arrive in time. The URL goes through a transaction pooler or reaches another database.
    AppDatabaseRelayListenNotDelivered,
    /// The process listener holds the most subscriptions it takes, so the worker cannot subscribe the channels of
    /// its served routes.
    ListenerSubscriptionLimitReached,
}

/// The causes of an [`InvalidCall`]: a value refused at the boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvalidCallCode {
    InputRefused,
    PayloadRefused,
    ValueTooLarge,
    DeadlineNotAfterDueTime,
    DueTimeOverMaximum,
    CountOutOfRange,
    TextSizeOutOfRange,
    DurationOutOfRange,
    ByteSizeOutOfRange,
    TimeZoneMissing,
    NameInvalid,
    TextFormMalformed,
    TextOfAnotherKind,
    TextFromNewerFormat,
    TextOfAnotherDefinition,
    SignalNotDeclared,
    PublishedValueNotDeclared,
    CallerTransactionNotOpen,
    NotAFireTimeOfPattern,
    WorkerConfigMissing,
    TestDatabaseIsProduction,
    TestDatabaseInUse,
    FeedStartPositionOutOfRange,
    DurationOverMaximum,
    TimeZonePresent,
    TextOfAnotherList,
    StepOfAnotherDefinition,
    NodeIdOnDurableFunctionRun,
    NoNodeNamed,
    GraphBuildRefused,
    AppDatabaseNotInConfig,
    CursorOfAnotherList,
    KeyRepeatedInBatch,
    BatchItemOfAnotherDefinition,
    CallOfAnotherDatabase,
    RunLimitHasNoKeyField,
    RunLimitNotKeyedByCreatingRun,
    StepNotInSegment,
    RunLimitKeyMissing,
    ErrorCodeTextInvalid,
    EndHookTargetNotQueuedTask,
    RunLimitKeyOnEndHookTarget,
    WaitNeedsUntil,
    WaitAllSignalNotEarly,
    TimeBeforeMinimum,
    TimeNotWholeMicroseconds,
    DurationNotWholeMicroseconds,
}

/// Every refusal code. A kind's causes live in the kind's own enum, so each code has one home.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefusalCode {
    Transient(TransientCode),
    Deploy(DeployCode),
    InvalidCall(InvalidCallCode),
    KeyConflict,
    RunOfAnotherDefinition,
    TaskRunIsStepOfWorkflowRun,
    GraphRunRefusesEndRequest,
    SignalDedupKeyConflict,
    ScheduleNameTaken,
    StepLimitReached,
    RerunSourceIsChild,
    TokenOfAnotherRun,
    WaitTargetRunsInsideWakeUp,
    CommandOnOwnRun,
    NewSegmentWithOpenSteps,
    VersionMoveOfGraphRun,
    VersionMoveChangesRunLimit,
    VersionMoveDropsBufferedSignal,
    FireTimeTakenByAnotherRun,
    FeedPositionAheadOfReader,
    ScheduleOwnedByCode,
    BatchItemRefused,
    RunNotFound,
    RunDroppedByRetention,
    RunAlreadyEnded,
    SignalRefusedWorkflowRunEnding,
    SignalRefusedWorkflowRunEnded,
    AttemptLostClaim,
    OutputAfterLimit,
    InlineStepHasNoOutput,
    SignalAlreadyReplied,
    ScheduleWasRemoved,
    RepeatRefusedFirstCallNotCommitted,
    NotQuarantined,
    QuarantineNotCurrent,
    RerunRefusedSourceCompleted,
    StepNotInGraph,
    FeedGap,
    IdRangeClosed,
    WorkerNotFound,
    WorkerAlreadyDeclaredDead,
    ValueErased,
    RunLimitFull,
    RunNotFoundMayStillCommit,
    CommandNotAllowedInState,
    CancelRefusedTaskRunning,
    SignalBufferFull,
    BatchItemRunLimitFull,
    RerunRefusedSourceNotEnded,
    KeyRunEnding,
    KeyRunEndedInsideWindow,
    KeyRunEndedKeyKeptForever,
    StepNotRecordedYet,
    GraphNotBuiltYet,
    FeedReaderNotRegistered,
    ApplyRefused,
    OutcomeUnknownCallAgain,
    OutcomeUnknowable,
    CallerTransactionFailed,
    TransactionAlreadyAborted,
    OutcomeUnknown,
}

impl RefusalCode {
    /// The stable code text (`"KEY_CONFLICT"`, `"DATABASE_UNREACHABLE"`).
    pub fn as_text(&self) -> &'static str {
        horsies_core::catalog::CodeEnum::wire_value(&crate::mirror::refusal_code_to_core(*self))
    }
}

impl std::fmt::Display for RefusalCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_text())
    }
}

/// The call that a refusal names, and the call whose next reply a test runtime loses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallName {
    Send,
    SendBatch,
    Start,
    StartBatch,
    Signal,
    SignalOrStart,
    Rerun,
    Repeat,
    RunForKey,
    CallAnswer,
    Wait,
    WaitChange,
    WaitPublished,
    WaitReply,
    WaitOutput,
    State,
    Input,
    Published,
    Attempts,
    Steps,
    Step,
    EndHooks,
    History,
    CancelRun,
    PauseWorkflowRun,
    ResumeWorkflowRun,
    UnblockWorkflowRun,
    FailWorkflowRun,
    RequestWorkflowEnd,
    MoveWorkflowToVersion,
    Publish,
    ReadPublished,
    WriteOutput,
    Reply,
    CreateSchedule,
    ChangeSchedule,
    RemoveSchedule,
    PauseSchedule,
    ResumeSchedule,
    FireSchedule,
    ScheduleState,
    ScheduleFires,
    QueueState,
    PauseQueue,
    ResumeQueue,
    SetMaxOpen,
    LimitState,
    LimitRuns,
    RegisterFeedReader,
    UnregisterFeedReader,
    ReadFeed,
    FeedPosition,
    ListRuns,
    Health,
    DrainWorker,
    RegisteredWorkflow,
    DatabaseTime,
    CheckLive,
    ReplayTest,
    Serve,
    Parse,
    TestRuntime,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NameKind {
    Task,
    Workflow,
    Schedule,
    Queue,
    RunLimit,
}

/// A target named by its registered name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamedTarget {
    pub kind: NameKind,
    pub name: String,
}

/// A run named by its id, of either kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunId {
    Task(TaskRunId),
    Workflow(WorkflowRunId),
}

impl RunId {
    pub fn to_text(&self) -> String {
        match self {
            RunId::Task(id) => id.to_text(),
            RunId::Workflow(id) => id.to_text(),
        }
    }
}

impl std::fmt::Display for RunId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.to_text())
    }
}

impl std::str::FromStr for RunId {
    type Err = InvalidCall;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let task_err = match TaskRunId::parse(s) {
            Ok(id) => return Ok(RunId::Task(id)),
            Err(err) => err,
        };
        match WorkflowRunId::parse(s) {
            Ok(id) => Ok(RunId::Workflow(id)),
            Err(_) => Err(task_err),
        }
    }
}

/// Schema versions carried as the refusal target on schema refusals (`DATABASE_SCHEMA_NEWER_THAN_CLIENT`,
/// `DATABASE_SCHEMA_OLDER_THAN_CLIENT`, `SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchemaVersions {
    pub found: i64,
    pub build: i64,
    pub oldest_served: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefusalTarget {
    Run(RunId),
    Named(NamedTarget),
    SchemaVersions(SchemaVersions),
}

/// What was refused: the call, and the target that it named (`None`: the call names no target).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefusalSubject {
    pub call: CallName,
    pub target: Option<RefusalTarget>,
}

/// What every refusal says: its code, its retry condition, what was refused, and text for a log line. Every refusal
/// struct and every enum whose variants are all refusals implements it, so one `Err(other) => ..` arm reads any.
pub trait Refusal {
    fn code(&self) -> RefusalCode;
    fn retry(&self) -> RetryCondition;
    fn subject(&self) -> &RefusalSubject;
    fn detail(&self) -> &str;
}

/// The state of a run (task or workflow).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunStateCode {
    Task(TaskRunStateCode),
    Workflow(WorkflowRunStateCode),
}

impl std::fmt::Display for RunStateCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Task(s) => write!(f, "{s}"),
            Self::Workflow(s) => write!(f, "{s}"),
        }
    }
}

/// The database cause of a failed statement on the caller's connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallerStatementCause {
    Transient(TransientCode),
    Deploy(DeployCode),
    /// The caller's transaction was aborted before the call: by an earlier failed call or by a
    /// failed statement of the caller.
    TransactionAlreadyAborted,
}

/// Why a deferred call's apply was refused outside domain refusals: deployment problem or call validation.
#[derive(Debug, Clone)]
pub enum ApplyRefusedCause {
    DeployError(DeployError),
    InvalidCall(InvalidCall),
}

/// The cause of a refused batch item.
#[derive(Debug, Clone)]
pub enum BatchItemCause {
    KeyConflict(KeyConflict),
    InvalidCall(InvalidCall),
}

// ---------------------------------------------------------------------------------------------------------------------
// The three infrastructure kinds
// ---------------------------------------------------------------------------------------------------------------------

/// The database could not serve the call. Nothing was written. The same call later can succeed.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TransientError {
    pub code: TransientCode,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// The call is right, but the deployment is not ready for it. Nothing was written. The same call can succeed after a deployment change.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct DeployError {
    pub code: DeployCode,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// A value of the call is refused at the boundary. Nothing was written. `field` names the argument.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct InvalidCall {
    pub code: InvalidCallCode,
    pub field: String,
    pub subject: RefusalSubject,
    pub detail: String,
}

// ---------------------------------------------------------------------------------------------------------------------
// Domain and recovery refusals (their CODE and RETRY: the table at the end of this file)
// ---------------------------------------------------------------------------------------------------------------------

/// The idempotency key names a run made from another request; `existing` is that run.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct KeyConflict {
    pub existing: RunId,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// A typed ref names a run of another definition.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RunOfAnotherDefinition {
    pub found: NamedTarget,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// (task run cancel) The task run is a step of a workflow run; command the workflow run.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TaskRunIsStepOfWorkflowRun {
    pub workflow_run: WorkflowRunId,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// (`request_end`) A graph takes no end request; stop it with `cancel(.., RunningSteps::LetRunningStepsFinish, ..)`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct GraphRunRefusesEndRequest {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// The run holds a signal with this dedup key and another payload.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SignalDedupKeyConflict {
    pub first_sent_at: DateTime<Utc>,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// A schedule of this name exists (owned by code or by data).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ScheduleNameTaken {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// (test runtime) `run_until_idle` ran `max_steps` steps and work is still due. Steps already run remain committed.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StepLimitReached {
    pub steps: u32,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// A child workflow run is rerun through its root run.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RerunSourceIsChild {
    pub root: WorkflowRunId,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// The [`ChangeToken`](crate::ChangeToken) belongs to a different run than the target run.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TokenOfAnotherRun {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// (`ChangeOf`) The target is an inline or database step task run: it runs inside a wake-up.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct WaitTargetRunsInsideWakeUp {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// Code commanded its own run; return from the code instead.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct CommandOnOwnRun {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// (`new_segment`) Steps of this segment are still open.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct NewSegmentWithOpenSteps {
    pub open_steps: u32,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// (`move_to_version`) A graph run cannot move between versions.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct VersionMoveOfGraphRun {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// (`move_to_version`) The target version names another run limit.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct VersionMoveChangesRunLimit {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// (`move_to_version`) The target version does not declare a signal that the run holds in its buffer.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct VersionMoveDropsBufferedSignal {
    pub signal: String,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// (`fire`) Another run took this fire time.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct FireTimeTakenByAnotherRun {
    pub run: RunId,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// (feed read) The position is ahead of what the reader has read.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct FeedPositionAheadOfReader {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// (`change`, `remove`) Only a code change changes a code schedule.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ScheduleOwnedByCode {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// One item of a batch was refused, so the batch wrote nothing; `item` is its 0-based index.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct BatchItemRefused {
    pub item: u32,
    pub cause: BatchItemCause,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// No run has this id, and its time-bounded id range is closed for new writes.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RunNotFound {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// The run's time-bounded id range was dropped by retention: if the run existed, its record is gone.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RunDroppedByRetention {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// (a command) The run has already ended. Commands are refused even if the run ended in the requested state.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RunAlreadyEnded {
    pub end: RunEndKind,
    pub ended_at: DateTime<Utc>,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// The run is ending; it will never read this signal.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SignalRefusedWorkflowRunEnding {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// The run has ended; `run_key` is its idempotency key (`None`: none; `RunKey::Erased`: its codec key was destroyed).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SignalRefusedWorkflowRunEnded {
    pub run_key: Option<RunKey>,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// A newer attempt holds the task run; this attempt's write is refused. Stop the body.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct AttemptLostClaim {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// The attempt's live output reached its bound.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct OutputAfterLimit {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// The task body runs as an inline step of a workflow wake-up, which has no live output; the write is refused.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct InlineStepHasNoOutput {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// (`reply`) The signal has a reply; the first reply stays.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SignalAlreadyReplied {
    pub replied_at: DateTime<Utc>,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// The schedule of this name was removed; it never fires again.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ScheduleWasRemoved {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// `repeat` found no record of the first call, and its id can no longer be written. Make a new call.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RepeatRefusedFirstCallNotCommitted {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// (`unblock`) The run is in no quarantine now.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct NotQuarantined {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// (`unblock`) The quarantine named is not the run's current one.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct QuarantineNotCurrent {
    pub current: Option<QuarantineId>,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// (`rerun`) The source run completed.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RerunRefusedSourceCompleted {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// The built graph of this run has no node with this id.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StepNotInGraph {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// The position is below a dropped range; go on from `lowest_position`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct FeedGap {
    pub lowest_position: FeedPosition,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// (`fire`) The time-bounded id range of that fire time is closed for new writes.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct IdRangeClosed {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// No worker has this id.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct WorkerNotFound {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// The worker was declared dead; the reaper takes over its work.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct WorkerAlreadyDeclaredDead {
    pub dead_at: DateTime<Utc>,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// The stored value was erased: the codec key of its run tree was destroyed.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ValueErased {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// The run's limit key has no free place, and the limit declares `WhenFull::Refuse`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RunLimitFull {
    pub limit: String,
    pub max_open: u32,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// No run has this id yet, and its time-bounded id range can still accept commits.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RunNotFoundMayStillCommit {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// The run's state does not allow the command.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct CommandNotAllowedInState {
    pub state: RunStateCode,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// The body runs and the scope is `CancelScope::OnlyIfNotRunning`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct CancelRefusedTaskRunning {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// The run's buffer for this signal name is full.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SignalBufferFull {
    pub buffer_limit: u32,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// One item of a batch met a full run limit (`WhenFull::Refuse`); the batch wrote nothing (`item`: 0-based index).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct BatchItemRunLimitFull {
    pub item: u32,
    pub limit: String,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// (`rerun`) The source run has not ended.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RerunRefusedSourceNotEnded {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// (`signal_or_start`) The key's run is ending.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct KeyRunEnding {
    pub run: WorkflowRunId,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// (`signal_or_start`) The key's run ended inside its key window.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct KeyRunEndedInsideWindow {
    pub ended_run: WorkflowRunId,
    pub window_ends_at: DateTime<Utc>,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// (`signal_or_start`) `Once::forever(key)` keeps the key forever, and the key names a run that ended. Only another key can start a run.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct KeyRunEndedKeyKeptForever {
    pub ended_run: WorkflowRunId,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// The durable function has not recorded this step yet.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StepNotRecordedYet {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// The graph of this run waits for its first wake-up to build it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct GraphNotBuiltYet {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// No feed reader has this name.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct FeedReaderNotRegistered {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// (`call_answer`) The deferred call committed, and the deployment or call validation refused its apply.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ApplyRefused {
    pub cause: ApplyRefusedCause,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// The reply was lost after the commit may have happened; value-setting and feed reader calls repair by calling again.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct OutcomeUnknownCallAgain {
    pub subject: RefusalSubject,
    pub detail: String,
}

/// Retention removed the record that `repeat` or `call_answer` reads; reconcile by `run_ids`. `run_ids` is empty for a
/// lost command that names no run (a queue, limit, schedule or worker command); then reconcile by reading the
/// command's `subject`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct OutcomeUnknowable {
    pub run_ids: Vec<RunId>,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// A statement failed on the caller's connection; roll the transaction back.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct CallerTransactionFailed {
    pub cause: CallerStatementCause,
    pub subject: RefusalSubject,
    pub detail: String,
}

/// The reply was lost after the commit may have happened. Repair it with `repeat(lost)`, never with a new call. `S` is
/// the success value of the repair. `to_text()` stores it as private data (it holds the request's input).
#[non_exhaustive]
pub struct OutcomeUnknown<S> {
    /// Pre-assigned ids of runs the lost call may have created (empty for commands and signals).
    pub new_runs: Vec<RunId>,
    pub subject: RefusalSubject,
    pub detail: String,
    /// How the answer of the repeat becomes `S`; absent only on a lost call read from its text as no typed call.
    pub(crate) repair: Option<crate::repair::Repair<S>>,
    pub(crate) lost_text: String,
}

impl<S> Clone for OutcomeUnknown<S> {
    fn clone(&self) -> Self {
        OutcomeUnknown {
            new_runs: self.new_runs.clone(),
            subject: self.subject.clone(),
            detail: self.detail.clone(),
            repair: self.repair.clone(),
            lost_text: self.lost_text.clone(),
        }
    }
}

impl<S> std::fmt::Debug for OutcomeUnknown<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OutcomeUnknown")
            .field("new_runs", &self.new_runs)
            .field("subject", &self.subject)
            .field("detail", &self.detail)
            .finish_non_exhaustive()
    }
}

impl<S> OutcomeUnknown<S> {
    /// The refusal of a lost call: the runs it may have created and the text that repairs it.
    pub(crate) fn of_lost_call(
        new_runs: Vec<RunId>,
        subject: RefusalSubject,
        detail: String,
        lost_text: String,
    ) -> OutcomeUnknown<S> {
        OutcomeUnknown {
            new_runs,
            subject,
            detail,
            repair: None,
            lost_text,
        }
    }

    /// The same lost call with the repair of the call that answered it.
    pub(crate) fn repairable_by<T>(
        self,
        repair: Option<crate::repair::Repair<T>>,
    ) -> OutcomeUnknown<T> {
        OutcomeUnknown {
            new_runs: self.new_runs,
            subject: self.subject,
            detail: self.detail,
            repair,
            lost_text: self.lost_text,
        }
    }

    pub const CODE: RefusalCode = RefusalCode::OutcomeUnknown;
    pub const RETRY: RetryCondition = RetryCondition::OnlyAsRepeat;
    pub fn to_text(&self) -> String {
        self.lost_text.clone()
    }
}

impl OutcomeUnknown<EncodedValue> {
    /// Reads any stored lost reply (a signal, a command), its answer left encoded. `Task`/`BlockingTask::parse_lost_send`
    /// and `DurableFunction`/`BlockingDurableFunction`/`Graph::parse_lost_start` read typed sends or starts.
    pub fn parse(text: &str) -> Result<OutcomeUnknown<EncodedValue>, InvalidCall> {
        crate::repair::parse_lost_call_encoded(text)
    }
}

impl<S> Refusal for OutcomeUnknown<S> {
    fn code(&self) -> RefusalCode {
        Self::CODE
    }
    fn retry(&self) -> RetryCondition {
        Self::RETRY
    }
    fn subject(&self) -> &RefusalSubject {
        &self.subject
    }
    fn detail(&self) -> &str {
        &self.detail
    }
}

impl<S> std::fmt::Display for OutcomeUnknown<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", Self::CODE.as_text(), self.detail)
    }
}

impl<S> std::error::Error for OutcomeUnknown<S> where Self: std::fmt::Debug {}

/// The retry condition of a kind is a constant; its code is per value.
macro_rules! refusal_kind {
    ($($name:ident: $variant:ident => $retry:ident),* $(,)?) => {$(
        impl $name {
            pub const RETRY: RetryCondition = RetryCondition::$retry;
        }
        impl Refusal for $name {
            fn code(&self) -> RefusalCode { RefusalCode::$variant(self.code) }
            fn retry(&self) -> RetryCondition { Self::RETRY }
            fn subject(&self) -> &RefusalSubject { &self.subject }
            fn detail(&self) -> &str { &self.detail }
        }
        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{}: {}", Refusal::code(self).as_text(), self.detail) }
        }
        impl std::error::Error for $name {}
    )*};
}

refusal_kind!(
    TransientError: Transient => Later,
    DeployError: Deploy => AfterDeploymentChange,
    InvalidCall: InvalidCall => AfterCallChange,
);

/// The table of the domain and recovery refusals: each struct, its code and its retry condition. It writes the
/// constants `CODE` and `RETRY` of each struct and its `Refusal` impl.
macro_rules! refusal_table {
    ($($name:ident => $retry:ident),* $(,)?) => {$(
        impl $name {
            pub const CODE: RefusalCode = RefusalCode::$name;
            pub const RETRY: RetryCondition = RetryCondition::$retry;
        }
        impl Refusal for $name {
            fn code(&self) -> RefusalCode { Self::CODE }
            fn retry(&self) -> RetryCondition { Self::RETRY }
            fn subject(&self) -> &RefusalSubject { &self.subject }
            fn detail(&self) -> &str { &self.detail }
        }
        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{}: {}", Self::CODE.as_text(), self.detail) }
        }
        impl std::error::Error for $name {}
    )*};
}

refusal_table!(
    KeyConflict => AfterCallChange,
    RunOfAnotherDefinition => AfterCallChange,
    TaskRunIsStepOfWorkflowRun => AfterCallChange,
    GraphRunRefusesEndRequest => AfterCallChange,
    SignalDedupKeyConflict => AfterCallChange,
    ScheduleNameTaken => AfterCallChange,
    StepLimitReached => AfterCallChange,
    RerunSourceIsChild => AfterCallChange,
    TokenOfAnotherRun => AfterCallChange,
    WaitTargetRunsInsideWakeUp => AfterCallChange,
    CommandOnOwnRun => AfterCallChange,
    NewSegmentWithOpenSteps => AfterCallChange,
    VersionMoveOfGraphRun => AfterCallChange,
    VersionMoveChangesRunLimit => AfterCallChange,
    VersionMoveDropsBufferedSignal => AfterCallChange,
    FireTimeTakenByAnotherRun => AfterCallChange,
    FeedPositionAheadOfReader => AfterCallChange,
    ScheduleOwnedByCode => AfterCallChange,
    BatchItemRefused => AfterCallChange,
    RunNotFound => Never,
    RunDroppedByRetention => Never,
    RunAlreadyEnded => Never,
    SignalRefusedWorkflowRunEnding => Never,
    SignalRefusedWorkflowRunEnded => Never,
    AttemptLostClaim => Never,
    OutputAfterLimit => Never,
    InlineStepHasNoOutput => Never,
    SignalAlreadyReplied => Never,
    ScheduleWasRemoved => Never,
    RepeatRefusedFirstCallNotCommitted => Never,
    NotQuarantined => Never,
    QuarantineNotCurrent => Never,
    RerunRefusedSourceCompleted => Never,
    StepNotInGraph => Never,
    FeedGap => Never,
    IdRangeClosed => Never,
    WorkerNotFound => Never,
    WorkerAlreadyDeclaredDead => Never,
    ValueErased => Never,
    RunLimitFull => AfterTargetStateChange,
    RunNotFoundMayStillCommit => AfterTargetStateChange,
    CommandNotAllowedInState => AfterTargetStateChange,
    CancelRefusedTaskRunning => AfterTargetStateChange,
    SignalBufferFull => AfterTargetStateChange,
    BatchItemRunLimitFull => AfterTargetStateChange,
    RerunRefusedSourceNotEnded => AfterTargetStateChange,
    KeyRunEnding => AfterTargetStateChange,
    KeyRunEndedInsideWindow => AfterTargetStateChange,
    KeyRunEndedKeyKeptForever => AfterCallChange,
    StepNotRecordedYet => AfterTargetStateChange,
    GraphNotBuiltYet => AfterTargetStateChange,
    FeedReaderNotRegistered => AfterTargetStateChange,
    ApplyRefused => AfterDeploymentChange,
    OutcomeUnknownCallAgain => SameCallAgain,
    OutcomeUnknowable => ReconcileByIds,
    CallerTransactionFailed => AfterCallerTransactionRestart,
);

/// Implements [`Refusal`], [`std::fmt::Display`] and [`std::error::Error`] for an enum whose variants each hold one refusal.
macro_rules! refusal_enum {
    ($name:ident $(<$($param:ident $(: $bound:path)?),*>)? { $($variant:ident),* $(,)? }) => {
        impl$(<$($param $(: $bound)?),*>)? $crate::results::Refusal for $name$(<$($param),*>)? {
            fn code(&self) -> $crate::results::RefusalCode { match self { $(Self::$variant(r) => $crate::results::Refusal::code(r),)* } }
            fn retry(&self) -> $crate::results::RetryCondition { match self { $(Self::$variant(r) => $crate::results::Refusal::retry(r),)* } }
            fn subject(&self) -> &$crate::results::RefusalSubject { match self { $(Self::$variant(r) => $crate::results::Refusal::subject(r),)* } }
            fn detail(&self) -> &str { match self { $(Self::$variant(r) => $crate::results::Refusal::detail(r),)* } }
        }
        impl$(<$($param $(: $bound)?),*>)? std::fmt::Display for $name$(<$($param),*>)? {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "{}: {}", $crate::results::Refusal::code(self).as_text(), $crate::results::Refusal::detail(self))
            }
        }
        impl$(<$($param: 'static $(+ $bound + $crate::refusal_map::FromAnyRefusal)?),*>)? $crate::refusal_map::FromAnyRefusal for $name$(<$($param),*>)? {
            fn from_any(any: $crate::refusal_map::AnyRefusal, repairs: &$crate::refusal_map::Repairs<'_>) -> Result<Self, $crate::refusal_map::AnyRefusal> {
                $(
                    let any = match $crate::refusal_map::FromAnyRefusal::from_any(any, repairs) {
                        Ok(found) => return Ok(Self::$variant(found)),
                        Err(rest) => rest,
                    };
                )*
                Err(any)
            }
        }
        impl$(<$($param $(: $bound)?),*>)? std::error::Error for $name$(<$($param),*>)? where Self: std::fmt::Debug {}
    };
}

pub(crate) use refusal_enum;

refusal_enum!(BatchItemCause {
    KeyConflict,
    InvalidCall
});
refusal_enum!(ApplyRefusedCause {
    DeployError,
    InvalidCall
});
