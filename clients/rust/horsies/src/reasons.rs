//! Reasons: what must change before a second try can work, the codes, and the reason sets of the calls.
//!
//! - Every reason implements [`Reason`]: `code()`, `retry()`, `subject()`, `detail()`.
//! - A reason set is one closed enum per call (for example [`StartReason`]); each variant holds one reason struct. A
//!   reason set implements [`Reason`] too, so one function can answer every reason of every call (`reply_for`).
//! - An outcome enum (`SendError`, `StartError`, ...) is not a reason. A fact that is not a failure (`KeyConflict`,
//!   `ScheduleNameTaken`) is not a reason either.
//! - No enum here is `#[non_exhaustive]`: a `match` with no wildcard fails the build when a variant is added.
//! - A reason is built only by horsies (`#[non_exhaustive]` structs); a program reads its public fields.

use std::fmt;

use crate::definitions::BuiltInCode;
use crate::runs::{FeedPosition, QuarantineId, RunEndKind, RunStateCode, TaskRunId, Timestamp, WorkflowRunId};

/// What must change before a second try of the same call can work. Each value has one meaning. A `match` on it has
/// no wildcard, so a new value fails the build.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RetryCondition {
    /// The same call is refused again. Change the call or its input.
    AfterCallChange,
    /// The target is gone for good, or the run ended. A second try never helps.
    Never,
    /// The same call can work after a deployment change (registration, grant, schema, setting, build).
    AfterDeploymentChange,
    /// Nothing was written. The same call later can work with no other change.
    Later,
    /// Nothing was written. The state of the target refuses the call now; the same call can work after it changes.
    AfterTargetStateChange,
    /// The write may have happened and the call had no key. Only `app.repeat(maybe)` with the same run id is safe.
    OnlyAsRepeat,
    /// The write may have happened and the call had a key (a key, a dedup key, a schedule name, a command). The same
    /// call again is safe.
    SameCallAgain,
    /// No call can tell whether the first call committed. Reconcile by the run ids that the reason holds.
    ReconcileByIds,
    /// The caller transaction can only roll back. Run the whole transaction again.
    AfterCallerTransactionRestart,
}

impl RetryCondition {
    /// The stable text (`"LATER"`).
    pub fn text(self) -> &'static str {
        unimplemented!("API v10 design crate")
    }
}

impl fmt::Display for RetryCondition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.text())
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The code lists of the three infrastructure kinds (the core catalog)
// ---------------------------------------------------------------------------------------------------------------------

/// The causes of a [`TransientError`]: the database could not serve the call, and nothing was written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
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

/// The causes of a [`DeployError`]: the call is right, but the deployment is not ready for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DeployCode {
    DatabaseServerDiskFull,
    DatabaseAuthenticationRefused,
    DatabasePermissionDenied,
    DatabaseSchemaObjectMissing,
    /// The target of the reason is `ReasonTarget::SchemaVersions`.
    DatabaseSchemaNewerThanClient,
    /// The target of the reason is `ReasonTarget::SchemaVersions`.
    DatabaseSchemaOlderThanClient,
    /// A migration waits until the older workers stop. `detail` names them. The target of the reason is
    /// `ReasonTarget::SchemaVersions`.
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
    /// `PGPASSWORD`, a TLS file, `~/.pgpass`, or the user name cannot be read. `Client::create` reads no file; the
    /// files are read at the first connect, so this shows at the first call that needs the database. `detail` names
    /// the source.
    DatabaseConnectionSettingsUnreadable,
    /// A run limit of the definitions differs from the run limit that the database stores under its name. `detail`
    /// names the field.
    RunLimitDefinitionConflict,
    /// A task is registered with another run limit or another scope than the database stores for its name.
    TaskRunLimitConflict,
    /// A workflow is registered in the other form (graph or durable function) than the database stores for its name.
    WorkflowFormConflict,
    /// A workflow version differs from the definition that the database stores under its number. `detail` names the
    /// field.
    VersionDefinitionConflict,
    /// A code schedule has the name of a schedule that data owns. Code does not take the name over.
    ScheduleNameOwnedByData,
    /// The host name of the worker process is empty or longer than the registry stores.
    WorkerHostNameInvalid,
    /// A registry table of the database has no free id left. `detail` names the table.
    RegistryIdRangeExhausted,
    /// The worker asks for `ParentCpu::OwnCore` and the platform is not Linux.
    WorkerPlacementNotOnLinux,
    /// The CPUs that the worker process may use cannot be read.
    WorkerAllowedCpusUnreadable,
    /// The CPUs that the worker may use hold fewer than 2 physical cores.
    WorkerTooFewCoresForOwnCore,
    /// The sibling threads of a CPU cannot be read.
    WorkerCpuTopologyUnreadable,
    /// The threads of the worker process cannot be listed.
    WorkerThreadsUnlisted,
    /// The worker process has more threads than the placement handles.
    WorkerThreadsAboveMaximum,
    /// The operating system refused to set the CPUs of a worker thread.
    WorkerThreadCpusRefused,
    /// The `ChildProcessStart` function of a child process failed or ran past its `max_duration`.
    ChildStartHookFailed,
    /// A child process slot used all its boot attempts and no child came up. `detail` names the last failure.
    ChildBootAttemptsExhausted,
    /// A child process slot met a defect again and again, with no finished task between them.
    ChildSlotDefectsRepeated,
    /// The settled memory of a ready child process is at or above the memory limit of its kind.
    ChildBaselineOverLimit,
    /// `LISTEN` on the session URL was accepted and the `NOTIFY` did not arrive in time.
    SessionUrlKeepsNoSessionState,
    /// `LISTEN` on the relay of an app database was accepted and a `NOTIFY` did not arrive in time.
    AppDatabaseRelayListenNotDelivered,
    /// The process listener holds the most subscriptions it takes.
    ListenerSubscriptionLimitReached,
}

/// The causes of an [`InvalidCall`]: a value refused at the boundary. Nothing was written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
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
    FeedStartPositionOutOfRange,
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

/// Every reason code. A coded reason class carries a code of its own catalog (`Transient`, `Deploy`, `InvalidCall`,
/// `SystemFailure`, `Cancelled`, `DeadlinePassed`); every other reason has one code.
///
/// Compared with v9: `OutcomeUnknown` and `OutcomeUnknownCallAgain` became `LostReply` (the reason of the `Maybe…`
/// outcomes); `KeyConflict` and `ScheduleNameTaken` are answers, not reasons; `SignalRefusedWorkflowRunEnded` became
/// `RunAlreadyEnded`; `GraphRunRefusesEndRequest` and `VersionMoveOfGraphRun` are gone, because a graph run has its
/// own ref type; `SignalAlreadyReplied` is a defect (a panic); `AttemptLostClaim`, `OutputAfterLimit` and
/// `InlineStepHasNoOutput` are gone, because `publish` and `output.write` give no outcome. `InvalidConfig`,
/// `BatchItemKeyConflict` and the ends of a step or a run that did not complete are new.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReasonCode {
    Transient(TransientCode),
    Deploy(DeployCode),
    InvalidCall(InvalidCallCode),
    SystemFailure(FailureCause),
    Cancelled(CancelCause),
    DeadlinePassed(DeadlineCause),
    InvalidConfig,
    LostReply,
    OutcomeUnknowable,
    CallerTransactionFailed,
    ApplyRefused,
    RunLimitFull,
    RunNotFound,
    RunDroppedByRetention,
    RunNotFoundMayStillCommit,
    RunOfAnotherDefinition,
    RunAlreadyEnded,
    SignalRefusedWorkflowRunEnding,
    SignalBufferFull,
    SignalDedupKeyConflict,
    CommandNotAllowedInState,
    CancelRefusedTaskRunning,
    TaskRunIsStepOfWorkflowRun,
    CommandOnOwnRun,
    NotQuarantined,
    QuarantineNotCurrent,
    VersionMoveChangesRunLimit,
    VersionMoveDropsBufferedSignal,
    ValueErased,
    IdRangeClosed,
    BatchItemRefused,
    BatchItemKeyConflict,
    BatchItemRunLimitFull,
    RepeatRefusedFirstCallNotCommitted,
    RerunSourceIsChild,
    RerunRefusedSourceCompleted,
    RerunRefusedSourceNotEnded,
    KeyRunEnding,
    KeyRunEndedInsideWindow,
    KeyRunEndedKeyKeptForever,
    TokenOfAnotherRun,
    WaitTargetRunsInsideWakeUp,
    NewSegmentWithOpenSteps,
    FireTimeTakenByAnotherRun,
    ScheduleOwnedByCode,
    ScheduleWasRemoved,
    StepNotInGraph,
    StepNotRecordedYet,
    GraphNotBuiltYet,
    FeedGap,
    FeedReaderNotRegistered,
    FeedPositionAheadOfReader,
    WorkerNotFound,
    WorkerAlreadyDeclaredDead,
    StepLimitReached,
    EndJoinNotMet,
    NodeSkipped,
    ChildStepReleased,
}

impl ReasonCode {
    /// The stable code text (`"RUN_NOT_FOUND"`, `"DATABASE_UNREACHABLE"`).
    pub fn text(self) -> &'static str {
        unimplemented!("API v10 design crate")
    }
}

code_text!(TransientCode, DeployCode, InvalidCallCode, FailureCause, CancelCause, DeadlineCause);

impl fmt::Display for ReasonCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.text())
    }
}

/// The call that a reason names, and the call whose next reply a test runtime loses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NameKind {
    Task,
    Workflow,
    Schedule,
    Queue,
    RunLimit,
}

/// A target named by its registered name.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct NamedTarget {
    pub kind: NameKind,
    pub name: String,
}

/// A run named by its id, of either kind.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum RunId {
    Task(TaskRunId),
    Workflow(WorkflowRunId),
}

impl fmt::Display for RunId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Task(id) => write!(f, "{id}"),
            Self::Workflow(id) => write!(f, "{id}"),
        }
    }
}

/// The schema versions that a schema reason names: the version found in the database, the version of this build,
/// and the oldest version that live workers serve (`None`: no live worker).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchemaVersions {
    pub found: i64,
    pub build: i64,
    pub oldest_served: Option<i64>,
}

/// The target that a reason names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReasonTarget {
    Run(RunId),
    Named(NamedTarget),
    SchemaVersions(SchemaVersions),
}

/// What a reason is about: the call, and the target that it named (`None`: the call names no target).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReasonSubject {
    pub call: CallName,
    pub target: Option<ReasonTarget>,
}

impl serde::Serialize for ReasonSubject {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        unimplemented!("wire form of this type is not built")
    }
}
impl<'de> serde::Deserialize<'de> for ReasonSubject {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        unimplemented!("wire form of this type is not built")
    }
}

/// What every reason says: its code, what must change before a second try can work, what it is about, and text for a
/// log line. Every reason struct and every reason set implements it. An outcome enum does not.
pub trait Reason: fmt::Debug + fmt::Display {
    fn code(&self) -> ReasonCode;
    fn retry(&self) -> RetryCondition;
    fn subject(&self) -> &ReasonSubject;
    fn detail(&self) -> &str;
}

// ---------------------------------------------------------------------------------------------------------------------
// The three infrastructure kinds
// ---------------------------------------------------------------------------------------------------------------------

/// The database could not serve the call. Nothing was written. The same call later can work.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TransientError {
    pub code: TransientCode,
    pub subject: ReasonSubject,
    pub detail: String,
}

/// The call is right, but the deployment is not ready for it. Nothing was written.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct DeployError {
    pub code: DeployCode,
    pub subject: ReasonSubject,
    pub detail: String,
}

/// A value of the call is refused at the boundary. Nothing was written. `field` names the argument.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct InvalidCall {
    pub code: InvalidCallCode,
    pub field: String,
    pub subject: ReasonSubject,
    pub detail: String,
}

macro_rules! reason_kind {
    ($($name:ident: $variant:ident => $retry:ident),* $(,)?) => {$(
        impl Reason for $name {
            fn code(&self) -> ReasonCode { ReasonCode::$variant(self.code) }
            fn retry(&self) -> RetryCondition { RetryCondition::$retry }
            fn subject(&self) -> &ReasonSubject { &self.subject }
            fn detail(&self) -> &str { &self.detail }
        }
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}: {}", Reason::code(self), self.detail)
            }
        }
        impl std::error::Error for $name {}
    )*};
}

reason_kind!(
    TransientError: Transient => Later,
    DeployError: Deploy => AfterDeploymentChange,
    InvalidCall: InvalidCall => AfterCallChange,
);

/// `create`, `check` or a test runtime found problems in the configuration or the definitions. `problems` lists every
/// item found: at least one with `CheckSeverity::Problem`, and the findings (`CheckSeverity::Finding`) of the same
/// run.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct InvalidConfig {
    pub problems: Vec<crate::client::ConfigProblem>,
    pub subject: ReasonSubject,
    pub detail: String,
}

impl Reason for InvalidConfig {
    fn code(&self) -> ReasonCode {
        ReasonCode::InvalidConfig
    }
    fn retry(&self) -> RetryCondition {
        RetryCondition::AfterCallChange
    }
    fn subject(&self) -> &ReasonSubject {
        &self.subject
    }
    fn detail(&self) -> &str {
        &self.detail
    }
}

impl fmt::Display for InvalidConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", ReasonCode::InvalidConfig, self.detail)
    }
}

impl std::error::Error for InvalidConfig {}

/// The database cause of a failed statement on the caller's connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallerStatementCause {
    Transient(TransientCode),
    Deploy(DeployCode),
}

/// Why the apply of a deferred call was refused outside the domain reasons: the deployment or the call check.
#[derive(Debug, Clone)]
pub enum ApplyRefusedCause {
    DeployError(DeployError),
    InvalidCall(InvalidCall),
}

// ---------------------------------------------------------------------------------------------------------------------
// Domain reasons. Each struct has its own code and its own retry condition.
// ---------------------------------------------------------------------------------------------------------------------

macro_rules! domain_reasons {
    ($($(#[$doc:meta])* $name:ident { $($(#[$field_doc:meta])* $field:ident: $ty:ty),* $(,)? } => $retry:ident;)*) => {$(
        $(#[$doc])*
        #[derive(Debug, Clone)]
        #[non_exhaustive]
        pub struct $name {
            $($(#[$field_doc])* pub $field: $ty,)*
            pub subject: ReasonSubject,
            pub detail: String,
        }
        impl Reason for $name {
            fn code(&self) -> ReasonCode { ReasonCode::$name }
            fn retry(&self) -> RetryCondition { RetryCondition::$retry }
            fn subject(&self) -> &ReasonSubject { &self.subject }
            fn detail(&self) -> &str { &self.detail }
        }
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}: {}", ReasonCode::$name, self.detail)
            }
        }
        impl std::error::Error for $name {}
    )*};
}

domain_reasons! {
    /// A typed ref names a run of another definition.
    RunOfAnotherDefinition { found: NamedTarget } => AfterCallChange;
    /// (task run cancel) The task run is a step of a workflow run; command the workflow run.
    TaskRunIsStepOfWorkflowRun { workflow_run: WorkflowRunId } => AfterCallChange;
    /// The run holds a signal with this dedup key and another payload.
    SignalDedupKeyConflict { first_sent_at: Timestamp } => AfterCallChange;
    /// (test runtime) `run_until_idle` ran `max_steps` steps and work is still due. Steps already run stay committed.
    StepLimitReached { steps: u32 } => AfterCallChange;
    /// A child workflow run is rerun through its root run.
    RerunSourceIsChild { root: WorkflowRunId } => AfterCallChange;
    /// The [`ChangeToken`](crate::ChangeToken) belongs to another run than the target run.
    TokenOfAnotherRun {} => AfterCallChange;
    /// (`ChangeOf`) The target is an inline or database step task run: it runs inside a wake-up.
    WaitTargetRunsInsideWakeUp {} => AfterCallChange;
    /// Code commanded its own run; return from the code instead.
    CommandOnOwnRun {} => AfterCallChange;
    /// (`new_segment`) Steps of this segment are still open.
    NewSegmentWithOpenSteps { open_steps: u32 } => AfterCallChange;
    /// (`move_to_version`) The target version names another run limit.
    VersionMoveChangesRunLimit {} => AfterCallChange;
    /// (`move_to_version`) The target version does not declare a signal that the run holds in its buffer.
    VersionMoveDropsBufferedSignal { signal: String } => AfterCallChange;
    /// (`fire`) Another run took this fire time.
    FireTimeTakenByAnotherRun { run: RunId } => AfterCallChange;
    /// (feed read) The position is ahead of what the reader has read.
    FeedPositionAheadOfReader {} => AfterCallChange;
    /// (`change`, `remove`) Only a code change changes a code schedule.
    ScheduleOwnedByCode {} => AfterCallChange;
    /// One item of a batch failed its check, so the batch wrote nothing. `item`: its 0-based index.
    BatchItemRefused { item: u32, cause: InvalidCall } => AfterCallChange;
    /// The key of one item names a run of another request, so the batch wrote nothing. `item`: 0-based; `existing`:
    /// that run.
    BatchItemKeyConflict { item: u32, existing: RunId } => AfterCallChange;
    /// `Once::forever(key)` keeps the key forever, and the key names a run that ended. Only another key can start a
    /// run.
    KeyRunEndedKeyKeptForever { ended_run: WorkflowRunId } => AfterCallChange;
    /// No run has this id, and its time-bounded id range is closed for new writes.
    RunNotFound {} => Never;
    /// The run's id range was dropped by retention: if the run existed, its record is gone.
    RunDroppedByRetention {} => Never;
    /// The run has ended. The one name for an ended run, for commands and signals alike. Commands are refused also
    /// when the run ended in the state that the command asks for.
    RunAlreadyEnded { end: RunEndKind, ended_at: Timestamp } => Never;
    /// The run is ending; it will never read this signal.
    SignalRefusedWorkflowRunEnding {} => Never;
    /// The schedule of this name was removed; it never fires again.
    ScheduleWasRemoved {} => Never;
    /// `repeat` found no record of the first call, and its id can no longer be written. Make a new call.
    RepeatRefusedFirstCallNotCommitted {} => Never;
    /// (`unblock`) The run is in no quarantine now.
    NotQuarantined {} => Never;
    /// (`unblock`) The quarantine named is no longer current; `current` is the run's current one (`None`: none).
    QuarantineNotCurrent { current: Option<QuarantineId> } => Never;
    /// (`rerun`) The source run completed.
    RerunRefusedSourceCompleted {} => Never;
    /// The built graph of this run has no node with this id.
    StepNotInGraph {} => Never;
    /// The position is below a dropped range; go on from `lowest_position`.
    FeedGap { lowest_position: FeedPosition } => Never;
    /// (`fire`) The time-bounded id range of that fire time is closed for new writes.
    IdRangeClosed {} => Never;
    /// No worker has this id.
    WorkerNotFound {} => Never;
    /// The worker was declared dead; the reaper takes over its work.
    WorkerAlreadyDeclaredDead { dead_at: Timestamp } => Never;
    /// The stored value was erased: the codec key of its run tree was destroyed.
    ValueErased {} => Never;
    /// The run's limit key has no free place, and the limit declares `WhenFull::Refuse`. Nothing was written.
    RunLimitFull { limit: String, max_open: u32 } => AfterTargetStateChange;
    /// No run has this id yet, and its id range can still accept commits.
    RunNotFoundMayStillCommit {} => AfterTargetStateChange;
    /// The run's state does not allow the command.
    CommandNotAllowedInState { state: RunStateCode } => AfterTargetStateChange;
    /// The body runs and the scope is `CancelScope::OnlyIfNotRunning`.
    CancelRefusedTaskRunning {} => AfterTargetStateChange;
    /// The run's buffer for this signal name is full.
    SignalBufferFull { buffer_limit: u32 } => AfterTargetStateChange;
    /// One item of a batch met a full run limit (`WhenFull::Refuse`); the batch wrote nothing. `item`: 0-based.
    BatchItemRunLimitFull { item: u32, limit: String } => AfterTargetStateChange;
    /// (`rerun`) The source run has not ended.
    RerunRefusedSourceNotEnded {} => AfterTargetStateChange;
    /// (`signal_or_start`) The key's run is ending.
    KeyRunEnding { run: WorkflowRunId } => AfterTargetStateChange;
    /// (`signal_or_start`) The key's run ended inside its key window.
    KeyRunEndedInsideWindow { ended_run: WorkflowRunId, window_ends_at: Timestamp } => AfterTargetStateChange;
    /// The durable function has not recorded this step yet.
    StepNotRecordedYet {} => AfterTargetStateChange;
    /// The graph of this run waits for its first wake-up to build it.
    GraphNotBuiltYet {} => AfterTargetStateChange;
    /// No feed reader has this name.
    FeedReaderNotRegistered {} => AfterTargetStateChange;
    /// (`call_answer`) The deferred call committed, and the deployment or the call check refused its apply.
    ApplyRefused { cause: ApplyRefusedCause } => AfterDeploymentChange;
    /// No call can tell whether the first call committed: retention removed the record that `repeat` or
    /// `call_answer` reads. Reconcile by `run_ids` (empty for a lost command that names no run: read the command's
    /// `subject`).
    OutcomeUnknowable { run_ids: Vec<RunId> } => ReconcileByIds;
    /// A statement failed on the caller's connection. The transaction can only roll back now; run it again.
    CallerTransactionFailed { cause: CallerStatementCause } => AfterCallerTransactionRestart;
}

/// The reply of a write was lost after the commit may have happened, and `give_up_after` ran out. Its `retry()`
/// follows the key: `SameCallAgain` when the same call again is safe (a key, a dedup key, a schedule name, a
/// command), `OnlyAsRepeat` when it is not (only `app.repeat(maybe)` with the same run id).
///
/// `K` says how the lost write is repaired, by type: [`RepairByRepeat`] (a write with no key, and a signal, whose
/// dedup key is a value) or [`RepairBySameCall`] (a keyed write, a command, a schedule write, a feed write). Only a
/// maybe with `LostReply<RepairByRepeat>` is [`Repeatable`](crate::Repeatable).
// v10 decision (lead 2026-12-16 (9): repeat is typed per maybe kind; a keyed maybe has no repeat): the marker `K`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct LostReply<K = RepairByRepeat> {
    pub subject: ReasonSubject,
    pub detail: String,
    retry: RetryCondition,
    repair: std::marker::PhantomData<fn() -> K>,
}

/// The repair of a lost write with no key (and of a signal): `app.repeat(maybe)` with the same run id.
#[derive(Debug, Clone, Copy)]
pub struct RepairByRepeat;

/// The repair of a lost keyed write, command, schedule write or feed write: the same call again.
#[derive(Debug, Clone, Copy)]
pub struct RepairBySameCall;

impl<K: fmt::Debug> Reason for LostReply<K> {
    fn code(&self) -> ReasonCode {
        ReasonCode::LostReply
    }
    fn retry(&self) -> RetryCondition {
        self.retry
    }
    fn subject(&self) -> &ReasonSubject {
        &self.subject
    }
    fn detail(&self) -> &str {
        &self.detail
    }
}

impl<K> fmt::Display for LostReply<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", ReasonCode::LostReply, self.detail)
    }
}

impl<K: fmt::Debug> std::error::Error for LostReply<K> {}

// ---------------------------------------------------------------------------------------------------------------------
// The ends of a step or a run that did not complete: the reasons of `NotCompleted`. They cross the wire in a node
// outcome and in an end hook input, so they are values.
// ---------------------------------------------------------------------------------------------------------------------

/// Why a run failed when its code returned no declared error.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FailureCause {
    /// horsies ended the run with a built-in code (a task run, or a workflow run with `ResultTooLarge`).
    BuiltIn(BuiltInCode),
    FailedByOperator,
    FailedByRun,
}

/// Why a run ended cancelled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CancelCause {
    TaskRunCancelledByOperator,
    CancelledByWorkflowEnding,
    StoppedByWorkflowCode,
    CancelledByOperator,
    CancelledByRun,
    CancelledByParent,
    EndRequestAcceptedByCode,
    EndWindowPassed,
    EndWindowPassedWaitingForLimitPlace,
    EndWindowPassedWhileQueuePaused,
    /// A run of a `WhenFull::Refuse` limit that arrived after a delay or a caller's commit found its key full.
    RefusedByRunLimit,
}

/// Where a run waited when its deadline passed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DeadlineCause {
    DeadlinePassedBeforeAttempt,
    DeadlinePassedWaitingForLimitPlace,
    DeadlinePassedWhileQueuePaused,
    WorkflowRunDeadlinePassed,
    WorkflowRunDeadlinePassedWaitingForLimitPlace,
    WorkflowRunDeadlinePassedWhileQueuePaused,
}

macro_rules! end_reasons {
    ($($(#[$doc:meta])* $name:ident { $($field:ident: $ty:ty),* $(,)? } => $retry:ident;)*) => {$(
        $(#[$doc])*
        #[derive(Debug, Clone)]
        #[non_exhaustive]
        pub struct $name {
            $(pub $field: $ty,)*
            pub subject: ReasonSubject,
            pub detail: String,
        }
        impl Reason for $name {
            fn code(&self) -> ReasonCode { end_reason_code!($name, self) }
            fn retry(&self) -> RetryCondition { RetryCondition::$retry }
            fn subject(&self) -> &ReasonSubject { &self.subject }
            fn detail(&self) -> &str { &self.detail }
        }
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}: {}", Reason::code(self), self.detail)
            }
        }
        impl std::error::Error for $name {}
        impl serde::Serialize for $name {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        unimplemented!("wire form of this type is not built")
    }
}
        impl<'de> serde::Deserialize<'de> for $name {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        unimplemented!("wire form of this type is not built")
    }
}
    )*};
}

/// A coded end class takes the code of its cause; the other end reasons have one code.
macro_rules! end_reason_code {
    (SystemFailure, $reason:expr) => { ReasonCode::SystemFailure($reason.cause) };
    (Cancelled, $reason:expr) => { ReasonCode::Cancelled($reason.cause) };
    (DeadlinePassed, $reason:expr) => { ReasonCode::DeadlinePassed($reason.cause) };
    ($name:ident, $reason:expr) => { ReasonCode::$name };
}

end_reasons! {
    /// The step or run failed with a cause that horsies wrote. A second try of the same work never helps by itself.
    SystemFailure { cause: FailureCause, ended_at: Timestamp } => Never;
    /// The step or run ended cancelled. Work done before the stop stays done; horsies undoes nothing.
    Cancelled { cause: CancelCause, ended_at: Timestamp } => Never;
    /// The deadline passed before the step or run ended.
    DeadlinePassed { cause: DeadlineCause, ended_at: Timestamp } => Never;
    /// (graph run) Every node ended and the end join did not hold. `not_completed`: the node ids that it needed and
    /// that did not complete, in end order (at most 100); `total` counts all of them.
    EndJoinNotMet { not_completed: Vec<String>, total: u32, ended_at: Timestamp } => Never;
    /// (graph node) The node never ran: its `waits_for` join can no longer hold.
    NodeSkipped { node: String } => Never;
    /// (child workflow step) The parent run ended and released the child run (`ChildAtParentEnd::KeepRunning`), which
    /// keeps running.
    ChildStepReleased { child: WorkflowRunId, released_at: Timestamp } => Never;
}

// ---------------------------------------------------------------------------------------------------------------------
// Reason sets: one closed enum per call. Each set lists what its call can give, and nothing else.
// ---------------------------------------------------------------------------------------------------------------------

macro_rules! reason_set {
    ($($(#[$doc:meta])* $name:ident { $($variant:ident),* $(,)? })*) => {$(
        $(#[$doc])*
        #[derive(Debug, Clone)]
        pub enum $name {
            $($variant($variant),)*
        }
        impl Reason for $name {
            fn code(&self) -> ReasonCode { match self { $(Self::$variant(reason) => reason.code(),)* } }
            fn retry(&self) -> RetryCondition { match self { $(Self::$variant(reason) => reason.retry(),)* } }
            fn subject(&self) -> &ReasonSubject { match self { $(Self::$variant(reason) => reason.subject(),)* } }
            fn detail(&self) -> &str { match self { $(Self::$variant(reason) => reason.detail(),)* } }
        }
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}: {}", self.code(), self.detail())
            }
        }
        impl std::error::Error for $name {}
    )*};
}

reason_set! {

    // --- Sends, starts, batches, signals, reruns and repeats of the client and of a task body's no-wait app

    /// `send`, `send_keyed`: why nothing was sent.
    SendReason { InvalidCall, RunLimitFull, DeployError, TransientError }
    /// `start`, `start_keyed`: why nothing was started.
    StartReason { InvalidCall, RunLimitFull, DeployError, TransientError }
    /// `send_batch`: why no item was sent.
    BatchSendReason { BatchItemRefused, BatchItemRunLimitFull, InvalidCall, DeployError, TransientError }
    /// `send_batch_keyed`: why no item was sent.
    KeyedBatchSendReason { BatchItemRefused, BatchItemKeyConflict, BatchItemRunLimitFull, InvalidCall, DeployError, TransientError }
    /// `start_batch`: why no item was started.
    BatchStartReason { BatchItemRefused, BatchItemRunLimitFull, InvalidCall, DeployError, TransientError }
    /// `start_batch_keyed`: why no item was started.
    KeyedBatchStartReason { BatchItemRefused, BatchItemKeyConflict, BatchItemRunLimitFull, InvalidCall, DeployError, TransientError }
    /// `signal`: why the signal was not written. An ended run gives `RunAlreadyEnded`.
    SignalReason { RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, RunAlreadyEnded, SignalRefusedWorkflowRunEnding, SignalBufferFull, SignalDedupKeyConflict, InvalidCall, DeployError, TransientError }
    /// `signal_or_start`: why nothing was signaled and nothing was started.
    SignalOrStartReason { KeyRunEnding, KeyRunEndedInsideWindow, KeyRunEndedKeyKeptForever, RunLimitFull, SignalBufferFull, SignalDedupKeyConflict, InvalidCall, DeployError, TransientError }
    /// `rerun`, `rerun_keyed` of a task run: why no rerun was made.
    TaskRerunReason { RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RunLimitFull, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError }
    /// `rerun`, `rerun_keyed` of a workflow run: why no rerun was made.
    WorkflowRerunReason { RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RerunSourceIsChild, RunLimitFull, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError }
    /// `repeat` of a `MaybeSent`: the first call did not commit, and the same request now was refused.
    RepeatSendReason { RepeatRefusedFirstCallNotCommitted, RunLimitFull, DeployError, TransientError }
    /// `repeat` of a `MaybeBatchSent`.
    RepeatBatchSendReason { RepeatRefusedFirstCallNotCommitted, BatchItemRunLimitFull, DeployError, TransientError }
    /// `repeat` of a `MaybeStarted`.
    RepeatStartReason { RepeatRefusedFirstCallNotCommitted, RunLimitFull, DeployError, TransientError }
    /// `repeat` of a `MaybeBatchStarted`.
    RepeatBatchStartReason { RepeatRefusedFirstCallNotCommitted, BatchItemRunLimitFull, DeployError, TransientError }
    /// `repeat` of a `MaybeSignaled`.
    RepeatSignalReason { RepeatRefusedFirstCallNotCommitted, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, RunAlreadyEnded, SignalRefusedWorkflowRunEnding, SignalBufferFull, SignalDedupKeyConflict, DeployError, TransientError }
    /// `repeat` of the `MaybeRerun` of a task run.
    RepeatTaskRerunReason { RepeatRefusedFirstCallNotCommitted, RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RunLimitFull, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, DeployError, TransientError }
    /// `repeat` of the `MaybeRerun` of a workflow run.
    RepeatWorkflowRerunReason { RepeatRefusedFirstCallNotCommitted, RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RerunSourceIsChild, RunLimitFull, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, DeployError, TransientError }
    /// The reason of a `Maybe…` that `repeat` gives: its reply was lost too, or no call can tell (retention removed the record).
    MaybeReason { LostReply, OutcomeUnknowable }
    /// `run_for_key`: why the key was not read.
    RunForKeyReason { InvalidCall, DeployError, TransientError }

    // --- Commands of the client

    /// `cancel` of a task run.
    TaskCancelReason { CancelRefusedTaskRunning, TaskRunIsStepOfWorkflowRun, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError }
    /// `cancel` of a workflow run, `pause`, `resume`, `fail`, `request_end`.
    WorkflowCommandReason { CommandNotAllowedInState, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError }
    /// `unblock`.
    UnblockReason { CommandNotAllowedInState, NotQuarantined, QuarantineNotCurrent, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError }
    /// `move_to_version` (durable-function runs only, so no graph refusal).
    VersionMoveReason { CommandNotAllowedInState, VersionMoveChangesRunLimit, VersionMoveDropsBufferedSignal, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError }

    // --- Commands of a task body's no-wait app: as the client, and `CommandOnOwnRun`

    /// `attempt.app().cancel` of a task run.
    NoWaitTaskCancelReason { CancelRefusedTaskRunning, TaskRunIsStepOfWorkflowRun, CommandOnOwnRun, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError }
    /// `attempt.app()` workflow commands: `cancel`, `pause`, `resume`, `fail`, `request_end`.
    NoWaitWorkflowCommandReason { CommandNotAllowedInState, CommandOnOwnRun, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError }
    /// `attempt.app().unblock`.
    NoWaitUnblockReason { CommandNotAllowedInState, NotQuarantined, QuarantineNotCurrent, CommandOnOwnRun, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError }
    /// `attempt.app().move_to_version`.
    NoWaitVersionMoveReason { CommandNotAllowedInState, VersionMoveChangesRunLimit, VersionMoveDropsBufferedSignal, CommandOnOwnRun, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError }

    // --- Recorded calls of a durable body: a replay gives the recorded answer, so no lost reply, no deployment and no
    // --- transient reason (a deployment cause quarantines the run instead)

    /// `ctx.send`, `ctx.send_keyed`.
    RecordedSendReason { InvalidCall, RunLimitFull }
    /// `ctx.start`, `ctx.start_keyed`.
    RecordedStartReason { InvalidCall, RunLimitFull }
    /// `ctx.signal`.
    RecordedSignalReason { RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, RunAlreadyEnded, SignalRefusedWorkflowRunEnding, SignalBufferFull, SignalDedupKeyConflict, InvalidCall }
    /// `ctx.signal_or_start`.
    RecordedSignalOrStartReason { KeyRunEnding, KeyRunEndedInsideWindow, KeyRunEndedKeyKeptForever, RunLimitFull, SignalBufferFull, SignalDedupKeyConflict, InvalidCall }
    /// `ctx.state`.
    RecordedReadReason { RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall }
    /// `ctx.published`.
    RecordedValueReadReason { RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, ValueErased, InvalidCall }
    /// `ctx.cancel` of a task run.
    RecordedTaskCancelReason { CancelRefusedTaskRunning, TaskRunIsStepOfWorkflowRun, CommandOnOwnRun, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall }
    /// `ctx` workflow commands: `cancel`, `pause`, `resume`, `fail`, `request_end`.
    RecordedWorkflowCommandReason { CommandNotAllowedInState, CommandOnOwnRun, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall }
    /// `ctx.unblock`.
    RecordedUnblockReason { CommandNotAllowedInState, NotQuarantined, QuarantineNotCurrent, CommandOnOwnRun, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall }
    /// `ctx.move_to_version`.
    RecordedVersionMoveReason { CommandNotAllowedInState, VersionMoveChangesRunLimit, VersionMoveDropsBufferedSignal, CommandOnOwnRun, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall }
    /// `ChangeOf::end` of a task run: why its end was not read.
    ChangeOfTaskEndReason { WaitTargetRunsInsideWakeUp, ValueErased, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall }
    /// `ChangeOf::end` of a workflow run.
    ChangeOfWorkflowEndReason { ValueErased, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall }
    /// `ChangeOf::state`.
    ChangeOfStateReason { RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall }
    /// `ChangeOf::state_after`.
    ChangeOfStateAfterReason { TokenOfAnotherRun, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall }
    /// `ChangeOf::published`.
    ChangeOfPublishedReason { WaitTargetRunsInsideWakeUp, ValueErased, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall }
    /// `ChangeOf::published_after`.
    ChangeOfPublishedAfterReason { TokenOfAnotherRun, WaitTargetRunsInsideWakeUp, ValueErased, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall }
    /// `ChangeOf::reply`.
    ChangeOfReplyReason { RunDroppedByRetention, ValueErased }

    // --- Reads and waits

    /// `state`, `attempts`, `history`, `steps` of a durable-function run, `end_hooks` of a run, `wait_change`: why the run was not read.
    ReadReason { RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError }
    /// `workflow_run`: why the run of the id was not read.
    WorkflowRunReadReason { RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, DeployError, TransientError }
    /// `input`, `published`, `wait_published`, `wait_output`, and `NotRead` of `wait`: why the value was not read.
    ValueReadReason { RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, ValueErased, InvalidCall, DeployError, TransientError }
    /// `wait_change_after`.
    ChangeReadReason { TokenOfAnotherRun, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError }
    /// `wait_published_after`.
    ChangeValueReadReason { TokenOfAnotherRun, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, ValueErased, InvalidCall, DeployError, TransientError }
    /// `wait_reply`: why the reply was not read.
    ReplyReadReason { RunDroppedByRetention, ValueErased, InvalidCall, DeployError, TransientError }
    /// `steps` of a graph run.
    GraphStepsReadReason { GraphNotBuiltYet, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError }
    /// `step` of a durable-function run.
    DurableStepReadReason { StepNotRecordedYet, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, ValueErased, InvalidCall, DeployError, TransientError }
    /// `step` (a node) of a graph run.
    GraphStepReadReason { StepNotInGraph, GraphNotBuiltYet, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, ValueErased, InvalidCall, DeployError, TransientError }
    /// `step_end_hooks` of a durable-function run: it reads no value, so no `ValueErased`.
    DurableStepEndHooksReadReason { StepNotRecordedYet, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError }
    /// `step_end_hooks` (a node) of a graph run.
    GraphStepEndHooksReadReason { StepNotInGraph, GraphNotBuiltYet, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError }
    /// `attempt.read_published`: the task run's own published value.
    AttemptReadReason { ValueErased, InvalidCall, DeployError, TransientError }

    // --- Caller transactions: no `Maybe…`, the commit of the caller decides. After a failed call the transaction can
    // --- only roll back

    /// `tx.send`, `tx.send_keyed`, `tx.start`, `tx.start_keyed`, `tx.signal`, `tx.signal_or_start`, `tx.rerun_keyed`, and the calls of an outbox transaction except the batches and the reruns.
    TransactionCallReason { CallerTransactionFailed, InvalidCall, DeployError, TransientError }
    /// The batches of a caller or outbox transaction (a run limit decides at the apply, never in the caller transaction).
    TransactionBatchReason { BatchItemRefused, CallerTransactionFailed, InvalidCall, DeployError, TransientError }
    /// `tx.rerun` of a task run (written in the caller transaction).
    TransactionTaskRerunReason { RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, CallerTransactionFailed, InvalidCall, DeployError, TransientError }
    /// `tx.rerun` of a workflow run (written in the caller transaction).
    TransactionWorkflowRerunReason { RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RerunSourceIsChild, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, CallerTransactionFailed, InvalidCall, DeployError, TransientError }

    // --- The apply of a held call, as `call_answer` reads it: the call was checked when it was held, so these reasons
    // --- carry no call-time codes

    /// A held send or keyed send.
    HeldSendReason { RunLimitFull, IdRangeClosed, ApplyRefused }
    /// A held send batch.
    HeldBatchSendReason { BatchItemRunLimitFull, IdRangeClosed, ApplyRefused }
    /// A held keyed send batch.
    HeldKeyedBatchSendReason { BatchItemKeyConflict, BatchItemRunLimitFull, IdRangeClosed, ApplyRefused }
    /// A held start or keyed start.
    HeldStartReason { RunLimitFull, IdRangeClosed, ApplyRefused }
    /// A held start batch.
    HeldBatchStartReason { BatchItemRunLimitFull, IdRangeClosed, ApplyRefused }
    /// A held keyed start batch.
    HeldKeyedBatchStartReason { BatchItemKeyConflict, BatchItemRunLimitFull, IdRangeClosed, ApplyRefused }
    /// A held signal: it finds its run at the apply.
    HeldSignalReason { RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, RunAlreadyEnded, SignalRefusedWorkflowRunEnding, SignalBufferFull, SignalDedupKeyConflict, ValueErased, ApplyRefused }
    /// A held `signal_or_start`.
    HeldSignalOrStartReason { KeyRunEnding, KeyRunEndedInsideWindow, KeyRunEndedKeyKeptForever, RunLimitFull, SignalBufferFull, SignalDedupKeyConflict, IdRangeClosed, ValueErased, ApplyRefused }
    /// A held rerun or keyed rerun.
    HeldRerunReason { RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RerunSourceIsChild, RunLimitFull, RunNotFound, RunDroppedByRetention, RunOfAnotherDefinition, IdRangeClosed, ApplyRefused }
    /// `call_answer`: why the answer of the held call was not read.
    CallAnswerReadReason { InvalidCall, DeployError, TransientError }

    // --- Schedules, queues, limits, the feed, operations, the client

    /// `schedules().create`: why nothing was created.
    ScheduleCreateReason { InvalidCall, DeployError, TransientError }
    /// `schedules().change`, `schedules().remove`.
    ScheduleChangeReason { ScheduleOwnedByCode, ScheduleWasRemoved, InvalidCall, DeployError, TransientError }
    /// `schedules().pause`, `schedules().resume`.
    SchedulePauseReason { ScheduleWasRemoved, InvalidCall, DeployError, TransientError }
    /// `schedules().fire`: why the fire time made no run.
    ScheduleFireReason { FireTimeTakenByAnotherRun, RunLimitFull, IdRangeClosed, ScheduleWasRemoved, InvalidCall, DeployError, TransientError }
    /// `schedules().state`, `schedules().fires`.
    ScheduleReadReason { ScheduleWasRemoved, InvalidCall, DeployError, TransientError }
    /// `queues().state`.
    QueueReadReason { InvalidCall, DeployError, TransientError }
    /// `queues().pause`, `queues().resume`.
    QueueCommandReason { InvalidCall, DeployError, TransientError }
    /// `limits().state`, `limits().list_runs`.
    LimitReadReason { InvalidCall, DeployError, TransientError }
    /// `limits().set_max_open`.
    LimitCommandReason { InvalidCall, DeployError, TransientError }
    /// `feed().register`.
    FeedRegisterReason { InvalidCall, DeployError, TransientError }
    /// `feed().unregister`.
    FeedUnregisterReason { InvalidCall, DeployError, TransientError }
    /// `feed().read`.
    FeedReadReason { FeedGap, FeedReaderNotRegistered, FeedPositionAheadOfReader, InvalidCall, DeployError, TransientError }
    /// `feed().current_position`.
    FeedPositionReason { DeployError, TransientError }
    /// `ops().list_runs`.
    ListRunsReason { InvalidCall, DeployError, TransientError }
    /// `ops().health`.
    HealthReason { DeployError, TransientError }
    /// `ops().drain_worker`.
    DrainReason { WorkerNotFound, WorkerAlreadyDeclaredDead, InvalidCall, DeployError, TransientError }
    /// `ops().registered_workflow`.
    RegisteredWorkflowReason { InvalidCall, DeployError, TransientError }
    /// `ops().database_time`.
    DatabaseTimeReason { DeployError, TransientError }
    /// `ops().check_live`: why the live check did not run.
    CheckLiveReason { DeployError, TransientError }
    /// `ops().replay_test`: why no run was tested.
    ReplayTestReason { InvalidCall, DeployError, TransientError }
    /// `serve`: why the worker did not serve. A start that the deployment cannot give is a `DeployError` whose code names the cause (the registry, the served queues, the placement of the worker and its children, the session URL).
    ServeReason { InvalidCall, DeployError, TransientError }

    // --- The test runtime

    /// `TestRuntime::run`: why no test runtime was made, or why it was not closed.
    TestRuntimeReason { InvalidConfig, InvalidCall, DeployError, TransientError }
    /// `run_until_idle`.
    RunUntilIdleReason { StepLimitReached, InvalidCall, DeployError, TransientError }
    /// `step`, `lose_worker`, `clock().now`.
    TestServiceReason { DeployError, TransientError }
    /// `clock().advance`.
    ClockAdvanceReason { InvalidCall, DeployError, TransientError }

    // --- The reasons of `NotCompleted`: how a step, a run or a node ended with no output and no declared error

    /// A step, a task run, a durable-function run, or a durable child.
    EndReason { SystemFailure, Cancelled, DeadlinePassed }
    /// A graph run, or a graph child of a durable function.
    GraphEndReason { SystemFailure, Cancelled, DeadlinePassed, EndJoinNotMet }
    /// A graph node that runs a task or a durable function, and a task step as `app.step` reads it.
    NodeEndReason { SystemFailure, Cancelled, DeadlinePassed, NodeSkipped }
    /// A graph node that runs a child graph.
    GraphNodeEndReason { SystemFailure, Cancelled, DeadlinePassed, EndJoinNotMet, NodeSkipped }
    /// A durable child step as `app.step` reads it: also released by its parent.
    ChildStepEndReason { SystemFailure, Cancelled, DeadlinePassed, NodeSkipped, ChildStepReleased }
    /// A graph child step as `app.step` reads it.
    GraphChildStepEndReason { SystemFailure, Cancelled, DeadlinePassed, EndJoinNotMet, NodeSkipped, ChildStepReleased }
}

macro_rules! end_reason_values {
    ($($name:ident),*) => {$(
        impl serde::Serialize for $name {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        unimplemented!("wire form of this type is not built")
    }
}
        impl<'de> serde::Deserialize<'de> for $name {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        unimplemented!("wire form of this type is not built")
    }
}
    )*};
}

end_reason_values!(EndReason, GraphEndReason, NodeEndReason, GraphNodeEndReason, ChildStepEndReason, GraphChildStepEndReason);
