//! Reasons: what must change before a second try can work, the codes, and the reason sets of the calls.
//!
//! - Every reason implements [`Reason`]: `code()`, `retry()`, `subject()`, `detail()`.
//! - A reason set is one closed enum per call (for example [`StartReason`]); each variant holds one reason struct. A
//!   reason set implements [`Reason`] too, so one function can answer every reason of every call (`reply_for`).
//! - An outcome enum (`SendError`, `StartError`, ...) is not a reason. A fact that is not a failure (`KeyConflict`,
//!   `ScheduleNameTaken`) is not a reason either.
//! - No enum here is `#[non_exhaustive]`: a `match` with no wildcard fails the build when a variant is added.
//! - A reason is built only by Perennial (`#[non_exhaustive]` structs); a program reads its public fields.

use std::fmt;

use crate::code_sets::*;
use crate::outcomes::{KeyedSignalOutcome, SignalOutcome};
use crate::runs::{
    EncodedValue, FeedPosition, QuarantineId, RunEndKind, RunStateCode, TaskRunId, Timestamp,
    WorkflowRunId,
};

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
    /// The write may have happened and the call had no key. Only `app.repeat(maybe)` is safe: it keeps the ids of the
    /// first call.
    OnlyAsRepeat,
    /// The write may have happened and the call had a key (a key, a dedup key, a feed reader name). The same call
    /// again is safe.
    SameCallAgain,
    /// The write may have happened (a command, a schedule create, a schedule fire). The same call again is safe: it
    /// finds the state that the first call set, or sets it now, and its answer says which state it found. `app.repeat`
    /// does not take it.
    SameCallReadsTheState,
    /// No call can tell whether the first call committed. Reconcile by the run ids that the reason holds.
    ReconcileByIds,
    /// The caller transaction can only roll back. Run the whole transaction again.
    AfterCallerTransactionRestart,
}

impl RetryCondition {
    /// The stable text (`"LATER"`).
    pub fn text(self) -> &'static str {
        match self {
            Self::AfterCallChange => "AFTER_CALL_CHANGE",
            Self::Never => "NEVER",
            Self::AfterDeploymentChange => "AFTER_DEPLOYMENT_CHANGE",
            Self::Later => "LATER",
            Self::AfterTargetStateChange => "AFTER_TARGET_STATE_CHANGE",
            Self::OnlyAsRepeat => "ONLY_AS_REPEAT",
            Self::SameCallAgain => "SAME_CALL_AGAIN",
            Self::SameCallReadsTheState => "SAME_CALL_READS_THE_STATE",
            Self::ReconcileByIds => "RECONCILE_BY_IDS",
            Self::AfterCallerTransactionRestart => "AFTER_CALLER_TRANSACTION_RESTART",
        }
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
    DatabaseServerInternalError,
    DatabaseConnectionException,
    DatabaseConnectionRejected,
    DatabaseConnectionClosed,
    DatabaseConnectionDiscarded,
    DatabaseProtocolViolation,
    DatabaseIdleInTransactionSessionTimeout,
    DatabaseTransactionResolutionUnknown,
    DatabaseDeadlockDetected,
    DatabaseTransactionIntegrityViolation,
    DatabaseServerAdminShutdown,
    DatabaseServerCrashShutdown,
    DatabaseObjectNotInPrerequisiteState,
    DatabaseObjectInUse,
    DatabaseStorageFailed,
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
    DatabaseSchemaHasNoUpgradePath,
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
    /// The call left an option out, and the definition has another value for it now than when the call was made. The
    /// repeat wrote nothing.
    OptionsOfDefinitionDiffer,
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
    /// A run limit of these definitions waits for itself together with the workflow versions that another live worker serves. `detail` names the cycle.
    RunLimitWaitCycleWithAnotherBuild,
    /// A workflow is registered in the other form (graph or durable function) than the database stores for its name.
    WorkflowFormConflict,
    /// A workflow version differs from the definition that the database stores under its number. `detail` names the
    /// field.
    VersionDefinitionConflict,
    /// A code schedule has the name of a schedule that data owns. Code does not take the name over.
    ScheduleNameOwnedByData,
    ScheduleNameOwnedByOtherSet,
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
    /// The preload process of the children did not load the app that they would share. Only a Python worker with
    /// `child_preload=ChildPreload.APP` meets it. `detail` names the cause.
    AppPreloadRefused,
    /// `LISTEN` on the session URL was accepted and the `NOTIFY` did not arrive in time.
    SessionUrlKeepsNoSessionState,
    /// `LISTEN` on the relay of an app database was accepted and a `NOTIFY` did not arrive in time.
    AppDatabaseRelayListenNotDelivered,
    /// The process listener holds the most subscriptions it takes.
    ListenerSubscriptionLimitReached,
    DatabaseDataCorrupted,
    /// The separate app database points to the Perennial database itself.
    AppDatabaseIsEngineDatabase,
    /// The outbox table of the app database is not the table of this build (pre-1.0: no migration).
    AppDatabaseOutboxSchemaOld,
    /// The outbox table of the app database belongs to another Perennial installation: a second service takes another schema.
    AppDatabaseOutboxOfAnotherInstallation,
    DatabaseAuthorizationSpecificationInvalid,
    DatabaseTableMissing,
    DatabaseColumnMissing,
    DatabaseFunctionMissing,
    DatabaseSchemaMissing,
    DatabaseInstallationNotRecorded,
    DatabaseInstallationTableMissing,
    WorkerStoppedDuringCheck,
    /// The PostgreSQL server is older than the minimum supported version, PostgreSQL 16.
    DatabaseServerVersionUnsupported,
    /// The wake-up route of a registered workflow version is not registered.
    WakeUpRouteNotRegistered,
    /// The task is registered and is not a queued task (an inline task or a database step task): it cannot be sent.
    TaskNotQueued,
    /// A libpq variable of the environment is set (such as `PGSSLMODE`) and Perennial does not apply it. The detail names the variable and what to do.
    DatabaseConnectionVariableRefused,
    /// The server asks for a password and the connection has none. The detail names the database URL.
    DatabasePasswordMissing,
    /// The client could not complete the login exchange the server asked for. The detail names what to check.
    DatabaseAuthenticationFailedInClient,
    /// The client refused the certificate of the server: an unknown authority, another host name, or a time outside its
    /// validity. The detail names the cause.
    DatabaseServerCertificateRefused,
    /// A required partition of a live run's window is missing and partition maintenance does not cover that window.
    DatabasePartitionMissing,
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
    NotAFireTimeOfPattern,
    WorkerConfigMissing,
    TestDatabaseIsProduction,
    TestDatabaseInUse,
    DurationOverMaximum,
    StepOfAnotherDefinition,
    NodeIdOnDurableFunctionRun,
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
    /// The name is the reserved signal name of the end request. A name of illegal length stays `NameInvalid`.
    SignalNameReserved,
    /// The window of `fire_times` ends before it starts. An anchor whose fire times overflow stays `DurationOutOfRange`.
    WindowEndsBeforeStart,
    /// The batch holds no item. A batch over the maximum stays `CountOutOfRange`.
    BatchEmpty,
    /// The queue name of a rerun is not a registered-name text. A task name that is not one stays `NameInvalid`.
    QueueNameInvalid,
    /// A held call whose storage is not the storage of its `held_answer` path. A call of another app database stays `CallOfAnotherDatabase`.
    CallStorageMismatch,
    /// The input text is not strict JSON. A JSON text that is no user value stays `InputRefused`.
    InputNotJson,
    /// The client could not mint a run id.
    IdGenerationFailed,
    /// A key, a name or a reason has a NUL character (U+0000), which PostgreSQL stores in no text.
    TextHasNul,
    /// The declaration of the signal requires a match key, and the send or the wait gives none. The type of a Rust
    /// signal refuses such a call at compile time.
    SignalMatchKeyMissing,
    /// The declaration of the signal takes no match key, and the send or the wait gives one. The type of a Rust
    /// signal refuses such a call at compile time.
    SignalMatchKeyNotTaken,
}

code_text!(
    TransientCode,
    DeployCode,
    InvalidCallCode,
    CancelCause,
    DeadlineCause
);

/// The call that a reason names, and the call whose next reply a test runtime loses. A refusal of `create` or
/// `check` names `Create` or `Check`, never `Parse`.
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
    HeldAnswer,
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
    TaskState,
    RunTaskAlone,
    ShareTaskAgain,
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
    InstallOutbox,
    Serve,
    Create,
    Check,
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

impl CallName {
    /// Every call name.
    pub(crate) const ALL: &'static [CallName] = &[
        CallName::Send,
        CallName::SendBatch,
        CallName::Start,
        CallName::StartBatch,
        CallName::Signal,
        CallName::SignalOrStart,
        CallName::Rerun,
        CallName::Repeat,
        CallName::RunForKey,
        CallName::HeldAnswer,
        CallName::Wait,
        CallName::WaitChange,
        CallName::WaitPublished,
        CallName::WaitReply,
        CallName::WaitOutput,
        CallName::State,
        CallName::Input,
        CallName::Published,
        CallName::Attempts,
        CallName::Steps,
        CallName::Step,
        CallName::EndHooks,
        CallName::History,
        CallName::CancelRun,
        CallName::PauseWorkflowRun,
        CallName::ResumeWorkflowRun,
        CallName::UnblockWorkflowRun,
        CallName::FailWorkflowRun,
        CallName::RequestWorkflowEnd,
        CallName::MoveWorkflowToVersion,
        CallName::Publish,
        CallName::ReadPublished,
        CallName::WriteOutput,
        CallName::Reply,
        CallName::CreateSchedule,
        CallName::ChangeSchedule,
        CallName::RemoveSchedule,
        CallName::PauseSchedule,
        CallName::ResumeSchedule,
        CallName::FireSchedule,
        CallName::ScheduleState,
        CallName::ScheduleFires,
        CallName::QueueState,
        CallName::PauseQueue,
        CallName::ResumeQueue,
        CallName::TaskState,
        CallName::RunTaskAlone,
        CallName::ShareTaskAgain,
        CallName::SetMaxOpen,
        CallName::LimitState,
        CallName::LimitRuns,
        CallName::RegisterFeedReader,
        CallName::UnregisterFeedReader,
        CallName::ReadFeed,
        CallName::FeedPosition,
        CallName::ListRuns,
        CallName::Health,
        CallName::DrainWorker,
        CallName::RegisteredWorkflow,
        CallName::DatabaseTime,
        CallName::CheckLive,
        CallName::ReplayTest,
        CallName::InstallOutbox,
        CallName::Serve,
        CallName::Create,
        CallName::Check,
        CallName::Parse,
        CallName::TestRuntime,
    ];

    /// The stable text of the name in its wire form (`"SEND_BATCH"`).
    pub(crate) fn wire_text(self) -> String {
        screaming_snake(&format!("{self:?}"))
    }

    pub(crate) fn from_wire_text(text: &str) -> Option<CallName> {
        CallName::ALL
            .iter()
            .copied()
            .find(|call| call.wire_text() == text)
    }
}

impl NameKind {
    pub(crate) const ALL: &'static [NameKind] = &[
        NameKind::Task,
        NameKind::Workflow,
        NameKind::Schedule,
        NameKind::Queue,
        NameKind::RunLimit,
    ];

    pub(crate) fn wire_text(self) -> String {
        screaming_snake(&format!("{self:?}"))
    }

    pub(crate) fn from_wire_text(text: &str) -> Option<NameKind> {
        NameKind::ALL
            .iter()
            .copied()
            .find(|kind| kind.wire_text() == text)
    }
}

/// `"SendBatch"` as `"SEND_BATCH"`.
fn screaming_snake(camel: &str) -> String {
    let mut text = String::with_capacity(camel.len() + 4);
    for (index, letter) in camel.chars().enumerate() {
        if letter.is_ascii_uppercase() && index > 0 {
            text.push('_');
        }
        text.push(letter.to_ascii_uppercase());
    }
    text
}

/// The flat code of a wire text. A text that no code has is refused with the text.
pub(crate) fn reason_code_of_text(text: &str) -> Option<ReasonCode> {
    ReasonCode::ALL
        .iter()
        .copied()
        .find(|code| code.text() == text)
}

/// The wire form of a target: one key names its kind (`{"task_run": "..."}`).
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum TargetWire {
    TaskRun(TaskRunId),
    WorkflowRun(WorkflowRunId),
    Named {
        kind: String,
        name: String,
    },
    SchemaVersions {
        found: i64,
        build: i64,
        oldest_served: Option<i64>,
    },
}

/// The wire form of a subject: `{"call": "SEND", "target": null}`.
#[derive(serde::Serialize, serde::Deserialize)]
struct SubjectWire {
    call: String,
    target: Option<TargetWire>,
}

impl SubjectWire {
    fn of(subject: &ReasonSubject) -> SubjectWire {
        let target = subject.target.as_ref().map(|target| match target {
            ReasonTarget::Run(RunId::Task(id)) => TargetWire::TaskRun(id.clone()),
            ReasonTarget::Run(RunId::Workflow(id)) => TargetWire::WorkflowRun(id.clone()),
            ReasonTarget::Named(named) => TargetWire::Named {
                kind: named.kind.wire_text(),
                name: named.name.clone(),
            },
            ReasonTarget::SchemaVersions(versions) => TargetWire::SchemaVersions {
                found: versions.found,
                build: versions.build,
                oldest_served: versions.oldest_served,
            },
        });
        SubjectWire {
            call: subject.call.wire_text(),
            target,
        }
    }

    fn read(self) -> Result<ReasonSubject, String> {
        let call = CallName::from_wire_text(&self.call)
            .ok_or_else(|| format!("{} is not a call name", self.call))?;
        let target = match self.target {
            None => None,
            Some(TargetWire::TaskRun(id)) => Some(ReasonTarget::Run(RunId::Task(id))),
            Some(TargetWire::WorkflowRun(id)) => Some(ReasonTarget::Run(RunId::Workflow(id))),
            Some(TargetWire::Named { kind, name }) => {
                let kind = NameKind::from_wire_text(&kind)
                    .ok_or_else(|| format!("{kind} is not a name kind"))?;
                Some(ReasonTarget::Named(NamedTarget { kind, name }))
            }
            Some(TargetWire::SchemaVersions {
                found,
                build,
                oldest_served,
            }) => Some(ReasonTarget::SchemaVersions(SchemaVersions {
                found,
                build,
                oldest_served,
            })),
        };
        Ok(ReasonSubject { call, target })
    }
}

/// The code text and the retry text of a reason that was read must be the ones of its type.
fn check_reason_texts(
    code: &str,
    retry: &str,
    want_code: ReasonCode,
    want_retry: &str,
) -> Result<(), String> {
    match reason_code_of_text(code) {
        None => Err(format!("{code} is not a reason code")),
        Some(found) if found != want_code => Err(format!(
            "the code {code} is not the code {}",
            want_code.text()
        )),
        Some(_) if retry != want_retry => {
            Err(format!("the retry {retry} is not the retry {want_retry}"))
        }
        Some(_) => Ok(()),
    }
}

impl serde::Serialize for ReasonSubject {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        SubjectWire::of(self).serialize(serializer)
    }
}
impl<'de> serde::Deserialize<'de> for ReasonSubject {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = <SubjectWire as serde::Deserialize>::deserialize(deserializer)?;
        wire.read().map_err(serde::de::Error::custom)
    }
}

/// What every reason says: its code, what must change before a second try can work, what it is about, and text for a
/// log line. Every reason struct and every reason set implements it. An outcome enum does not.
pub trait Reason: fmt::Debug + fmt::Display {
    fn code(&self) -> ReasonCode;
    fn retry(&self) -> RetryCondition;
    fn subject(&self) -> &ReasonSubject;
    fn detail(&self) -> Option<&str>;
    /// The typed returned outcome of a `FailedOutcomeReturned` reason; `None` for every other reason.
    fn returned_outcome(&self) -> Option<ReturnedOutcome> {
        None
    }
}

/// A closed set of codes of one coded reason class: a catalog (`TransientCode`) or the exact codes that one call can
/// give (`SendTransient`). Each converts into its catalog and into [`ReasonCode`]. Sealed: only Perennial defines one.
pub trait CodeSet:
    Copy + fmt::Debug + fmt::Display + Into<ReasonCode> + crate::sealed::Sealed
{
    /// The catalog of the class (`TransientCode` for `SendTransient`).
    type Catalog;
    /// The code as a member of its catalog.
    fn catalog(self) -> Self::Catalog;
}

/// A code that a call cannot give: the core gave a code that the exact code set of the call does not list. It is a
/// defect of the core or of the model, never an answer of the call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CodeOutsideSet {
    /// The code that the core gave.
    pub code: ReasonCode,
    /// The exact code set that does not list it.
    pub set: &'static str,
}

impl fmt::Display for CodeOutsideSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the code {} is outside the code set {}",
            self.code, self.set
        )
    }
}

impl std::error::Error for CodeOutsideSet {}

// ---------------------------------------------------------------------------------------------------------------------
// The three infrastructure kinds
// ---------------------------------------------------------------------------------------------------------------------

/// The database could not serve the call. Nothing was written. The same call later can work. `C`: the exact codes
/// of the call (`SendTransient`); the default is the whole catalog.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct TransientError<C = TransientCode> {
    pub code: C,
    pub subject: ReasonSubject,
    pub detail: String,
}

/// The call is right, but the deployment is not ready for it. Nothing was written. `C`: the exact codes of the call.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct DeployError<C = DeployCode> {
    pub code: C,
    pub subject: ReasonSubject,
    pub detail: String,
}

/// A value of the call is refused at the boundary. Nothing was written. `field` names the argument. `C`: the exact
/// codes of the call.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct InvalidCall<C = InvalidCallCode> {
    pub code: C,
    pub field: String,
    pub subject: ReasonSubject,
    pub detail: String,
}

macro_rules! reason_kind {
    ($($name:ident => $retry:ident),* $(,)?) => {$(
        impl<C: CodeSet> Reason for $name<C> {
            fn code(&self) -> ReasonCode { self.code.into() }
            fn retry(&self) -> RetryCondition { RetryCondition::$retry }
            fn subject(&self) -> &ReasonSubject { &self.subject }
            fn detail(&self) -> Option<&str> { Some(&self.detail) }
        }
        impl<C: CodeSet> fmt::Display for $name<C> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}: {}", self.code, self.detail)
            }
        }
        impl<C: CodeSet> std::error::Error for $name<C> {}
    )*};
}

reason_kind!(TransientError => Later, DeployError => AfterDeploymentChange, InvalidCall => AfterCallChange);

macro_rules! narrow_reason {
    ($($name:ident { $($field:ident),* }),* $(,)?) => {$(
        impl<C: CodeSet> $name<C> {
            /// The same reason with a code of a narrower set. A code that the narrower set does not list gives the
            /// reason back unchanged.
            pub(crate) fn narrow<N: CodeSet + TryFrom<C>>(self) -> Result<$name<N>, $name<C>> {
                match N::try_from(self.code) {
                    Ok(code) => Ok($name { code, $($field: self.$field,)* subject: self.subject, detail: self.detail }),
                    Err(_) => Err(self),
                }
            }
        }
    )*};
}

narrow_reason!(TransientError {}, DeployError {}, InvalidCall { field });

/// `create`, `check` or a test runtime found problems in the configuration or the definitions. `problems` lists every
/// item found: at least one with `CheckSeverity::Problem`, and the findings (`CheckSeverity::Finding`) of the same
/// run.
#[derive(Debug, Clone, PartialEq)]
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
    fn detail(&self) -> Option<&str> {
        Some(&self.detail)
    }
}

impl fmt::Display for InvalidConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", ReasonCode::InvalidConfig, self.detail)
    }
}

impl std::error::Error for InvalidConfig {}

/// Why the apply of a held call was refused outside the domain reasons: the deployment or the call check.
#[derive(Debug, Clone, PartialEq)]
pub enum ApplyRefusedCause {
    DeployError(DeployError<ApplyRefusedDeploy>),
    InvalidCall(InvalidCall<ApplyRefusedInvalid>),
}

// ---------------------------------------------------------------------------------------------------------------------
// Domain reasons. Each struct has its own code and its own retry condition.
// ---------------------------------------------------------------------------------------------------------------------

macro_rules! domain_reasons {
    ($($(#[$doc:meta])* $name:ident { $($(#[$field_doc:meta])* $field:ident: $ty:ty),* $(,)? } => $retry:ident;)*) => {$(
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq)]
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
            fn detail(&self) -> Option<&str> { Some(&self.detail) }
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
    /// The ref names a run of another definition, or of the other workflow form.
    RunOfAnotherDefinition { found: NamedTarget } => AfterCallChange;
    /// (task run cancel) The task run is a step of a workflow run; command the workflow run.
    TaskRunIsStepOfWorkflowRun { workflow_run: WorkflowRunId } => AfterCallChange;
    /// The run holds a signal with this dedup key and another payload.
    SignalDedupKeyConflict { first_sent_at: Timestamp } => AfterCallChange;
    /// (test runtime) `run_until_idle` ran `max_items` items and work is still due. Items that ran stay committed.
    ItemLimitReached { items: u32 } => AfterCallChange;
    /// A child workflow run is rerun through its root run.
    RerunSourceIsChild { root: WorkflowRunId } => AfterCallChange;
    /// The [`ChangeToken`](crate::ChangeToken) belongs to another run than the target run.
    TokenOfAnotherRun {} => AfterCallChange;
    /// (`ChangeOf`) The target is an inline or database step task run: it runs inside a wake-up.
    WaitTargetRunsInsideWakeUp {} => AfterCallChange;
    /// Code commanded its own run; return from the code instead.
    CommandOnOwnRun {} => AfterCallChange;
    /// Only from `attempt.app`: the attempt that made the call ended or lost its claim before the call committed. Nothing
    /// was written.
    AttemptLostClaim {} => Never;
    /// (`new_segment`) Steps of this segment are still open.
    NewSegmentWithOpenSteps { open_steps: u32 } => AfterCallChange;
    /// (`move_to_version`) The target version names another run limit.
    VersionMoveChangesRunLimit {} => AfterCallChange;
    /// (`move_to_version`) The target version does not declare a signal that the run holds in its buffer.
    VersionMoveDropsBufferedSignal { signal: String } => AfterCallChange;
    /// (`fire`) Another run took this fire time.
    FireTimeTakenByAnotherRun { run_id: RunId } => AfterCallChange;
    /// (feed read) The position is ahead of what the reader has read.
    FeedPositionAheadOfReader {} => AfterCallChange;
    /// (`change`, `remove`) Only a code change changes a code schedule.
    ScheduleOwnedByCode {} => AfterCallChange;
    /// One item of a batch failed its check, so the batch wrote nothing. `item`: its 0-based index.
    BatchItemRefused { item: u32, cause: Box<InvalidCall> } => AfterCallChange;
    /// The key of one item names a run of another request, so the batch wrote nothing. `item`: 0-based; `existing`:
    /// that run.
    BatchItemKeyConflict { item: u32, existing: RunId } => AfterCallChange;
    /// `Once::forever(key)` keeps the key forever, and the key names a run that ended. Only another key can start a
    /// run.
    KeyRunEndedKeyKeptForever { ended_run: WorkflowRunId } => AfterCallChange;
    /// No run has this id, and its time-bounded id range is closed for new writes.
    RunNotFound {} => Never;
    /// Retention removed the run, or a part of its record that this read needs.
    RunDroppedByRetention {} => Never;
    /// Something other than retention dropped the partition of the run; if the run existed, its record is gone.
    RunDroppedOutsideRetention {} => Never;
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
    KeyRunEnding { run_id: WorkflowRunId } => AfterTargetStateChange;
    /// (`signal_or_start`) The key's run ended inside its key window.
    KeyRunEndedInsideWindow { ended_run: WorkflowRunId, window_ends_at: Timestamp } => AfterTargetStateChange;
    /// The durable function has not recorded this step yet.
    StepNotRecordedYet {} => AfterTargetStateChange;
    /// The graph of this run waits for its first wake-up to build it.
    GraphNotBuiltYet {} => AfterTargetStateChange;
    /// No feed reader has this name.
    FeedReaderNotRegistered {} => AfterTargetStateChange;
    /// (`held_answer`) The held call committed, and the deployment or the call check refused its apply.
    ApplyRefused { cause: Box<ApplyRefusedCause> } => AfterDeploymentChange;
    /// No call can tell whether the first call committed: retention removed the record that `repeat` or
    /// `held_answer` reads. Reconcile by `run_ids` (empty for a lost command that names no run: read the command's
    /// `subject`).
    OutcomeUnknowable { run_ids: Vec<RunId> } => ReconcileByIds;
}

/// A statement failed on the caller's connection. The transaction can only roll back now; run it again. `C`: the exact
/// causes of the call (`TxSendCallerCause`); the default is every transient and deployment code.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct CallerTransactionFailed<C = CallerStatementCause> {
    pub cause: C,
    pub subject: ReasonSubject,
    pub detail: String,
}

impl<C: CodeSet> Reason for CallerTransactionFailed<C> {
    fn code(&self) -> ReasonCode {
        ReasonCode::CallerTransactionFailed
    }
    fn retry(&self) -> RetryCondition {
        RetryCondition::AfterCallerTransactionRestart
    }
    fn subject(&self) -> &ReasonSubject {
        &self.subject
    }
    fn detail(&self) -> Option<&str> {
        Some(&self.detail)
    }
}

impl<C: CodeSet> fmt::Display for CallerTransactionFailed<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}: {}: {}",
            ReasonCode::CallerTransactionFailed,
            self.cause,
            self.detail
        )
    }
}

impl<C: CodeSet> std::error::Error for CallerTransactionFailed<C> {}

impl<C: CodeSet> CallerTransactionFailed<C> {
    /// The same reason with a cause of a narrower set. A cause that the narrower set does not list gives the reason
    /// back unchanged.
    pub(crate) fn narrow<N: CodeSet + TryFrom<C>>(
        self,
    ) -> Result<CallerTransactionFailed<N>, CallerTransactionFailed<C>> {
        match N::try_from(self.cause) {
            Ok(cause) => Ok(CallerTransactionFailed {
                cause,
                subject: self.subject,
                detail: self.detail,
            }),
            Err(_) => Err(self),
        }
    }
}

/// What refused a repeat while the first copy could still commit: a reason code, or a key conflict.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RepeatRefusalCode {
    /// The repeat was refused with a reason of this code.
    Reason(ReasonCode),
    /// Another run holds the key of the call with another request; a repeat after `final_from` gives a final answer.
    KeyConflict,
}

impl fmt::Display for RepeatRefusalCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Reason(code) => fmt::Display::fmt(code, f),
            Self::KeyConflict => f.write_str("KEY_CONFLICT"),
        }
    }
}

impl From<ReasonCode> for RepeatRefusalCode {
    fn from(code: ReasonCode) -> Self {
        Self::Reason(code)
    }
}

/// Why the outcome of a write is unknown.
#[derive(Debug, Clone, PartialEq)]
pub enum WhyUnknown {
    /// The reply of the call, or of its repeat, was lost. Repeat the call now, as `retry` says.
    ReplyLost,
    /// Perennial ended its work on the call before it had the answer. The log of this process has the cause. Repeat the
    /// call now, as `retry` says.
    WorkEndedWithNoAnswer,
    /// The repeat was refused with the code `refusal` and wrote nothing. The first call did not run then, and it can
    /// still arrive and write. A repeat at `final_from` or later gives a final answer.
    RepeatRefusedFirstMayArrive {
        refusal: RepeatRefusalCode,
        final_from: Timestamp,
    },
    /// The repeat was refused with the code `refusal` and wrote nothing, while the first call ran. Repeat it again.
    RepeatRefusedFirstStillRuns { refusal: RepeatRefusalCode },
}

/// The outcome of a write is unknown, and `give_up_after` ran out: its reply was lost after the commit may have
/// happened, or Perennial ended its work on the call before it had the answer. Its `retry()` says the repair:
/// `SameCallAgain` for a call with a key (a key, a dedup key, a feed reader name), `OnlyAsRepeat` for a send, a start, a
/// signal, a `signal_or_start` or a rerun without one, `SameCallReadsTheState` for a command, a schedule create and a
/// schedule fire.
///
/// `K` marks the retry value by type: [`RepairByRepeat`] (`OnlyAsRepeat`: a write with no key),
/// [`RepairByReadingTheState`] (`SameCallReadsTheState`: a command, a schedule create, a schedule fire) or [`RepairBySameCall`]
/// (`SameCallAgain`: a keyed write, a signal with a dedup key, a feed write). Each maybe type states its repair, and
/// whether it is [`Repeatable`](crate::Repeatable).
// The marker `K`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct LostReply<K = RepairByRepeat> {
    pub subject: ReasonSubject,
    pub detail: String,
    retry: RetryCondition,
    why: WhyUnknown,
    /// The stored text of the lost call, when the core gave one (`Maybe…::to_text`, `repeat`).
    lost_text: Option<String>,
    repair: std::marker::PhantomData<fn() -> K>,
}

impl<K> LostReply<K> {
    /// A lost reply with its retry value. Only the base layer makes one, from a core refusal.
    pub(crate) fn new(
        subject: ReasonSubject,
        detail: String,
        retry: RetryCondition,
    ) -> LostReply<K> {
        LostReply {
            subject,
            detail,
            retry,
            why: WhyUnknown::ReplyLost,
            lost_text: None,
            repair: std::marker::PhantomData,
        }
    }

    /// What is unknown: after a refused repeat it holds the refusal, and from when a repeat gives
    /// a final answer.
    pub fn why(&self) -> &WhyUnknown {
        &self.why
    }

    /// The same lost reply, for the reason `why`.
    pub(crate) fn because(self, why: WhyUnknown) -> LostReply<K> {
        LostReply { why, ..self }
    }

    /// The same lost reply, holding the stored text of the lost call.
    pub(crate) fn with_lost_text(self, text: String) -> LostReply<K> {
        LostReply {
            lost_text: Some(text),
            ..self
        }
    }

    /// The stored text of the lost call, when the core gave one.
    pub(crate) fn lost_text(&self) -> Option<&str> {
        self.lost_text.as_deref()
    }

    /// The lost reply of a keyed call: the same call again or `repeat` repairs it.
    /// The core records the keying with the lost call; a lost reply with another keying is a defect here.
    pub(crate) fn into_same_call(self) -> LostReply<RepairBySameCall> {
        if self.retry != RetryCondition::SameCallAgain {
            crate::link::defect(
                "lost reply".to_owned(),
                format!(
                    "a keyed call got a lost reply that the core did not record as keyed (retry {:?})",
                    self.retry
                ),
            );
        }
        LostReply {
            subject: self.subject,
            detail: self.detail,
            retry: RetryCondition::SameCallAgain,
            why: self.why,
            lost_text: self.lost_text,
            repair: std::marker::PhantomData,
        }
    }

    /// The same lost reply with another repair marker, checked against the marker's expected retry condition.
    pub(crate) fn retyped_checked<K2: LostReplyRepair>(self, subject: &str) -> LostReply<K2> {
        if self.retry != K2::RETRY {
            crate::link::defect(
                subject.to_owned(),
                format!(
                    "expected a lost reply with retry {:?}, got {:?}",
                    K2::RETRY,
                    self.retry
                ),
            );
        }
        LostReply {
            subject: self.subject,
            detail: self.detail,
            retry: self.retry,
            why: self.why,
            lost_text: self.lost_text,
            repair: std::marker::PhantomData,
        }
    }
}

/// The marker of a lost send, batch send, start, batch start, signal or rerun with no key (`OnlyAsRepeat`). Only
/// `app.repeat(maybe)` repairs it, with the ids of the first call.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RepairByRepeat;

/// The marker of a lost command, schedule create or schedule fire (`SameCallReadsTheState`): the same call again is
/// safe, and its answer says which state it found. `app.repeat` does not take their maybe.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RepairByReadingTheState;

/// The repair of a lost keyed write (a signal or a `signal_or_start` with a dedup key too) or feed write: the same
/// call again.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RepairBySameCall;

/// The three repairs of a lost write: [`RepairByRepeat`], [`RepairByReadingTheState`] and [`RepairBySameCall`]. Sealed.
pub trait LostReplyRepair: fmt::Debug + crate::sealed::Sealed {
    const RETRY: RetryCondition;
}
impl crate::sealed::Sealed for RepairByRepeat {}
impl crate::sealed::Sealed for RepairByReadingTheState {}
impl crate::sealed::Sealed for RepairBySameCall {}
impl LostReplyRepair for RepairByRepeat {
    const RETRY: RetryCondition = RetryCondition::OnlyAsRepeat;
}
impl LostReplyRepair for RepairByReadingTheState {
    const RETRY: RetryCondition = RetryCondition::SameCallReadsTheState;
}
impl LostReplyRepair for RepairBySameCall {
    const RETRY: RetryCondition = RetryCondition::SameCallAgain;
}

/// The two repairs of a lost signal: [`RepairByRepeat`] with no dedup key, [`RepairBySameCall`] with one. Sealed.
pub trait SignalRepair: LostReplyRepair {
    /// The outcome of a signal with this repair, with the reasons `N`: a dedup key gives a keyed outcome.
    type Outcome<R, N>;
    /// The outcome of the facts of a signal.
    #[doc(hidden)]
    fn outcome_of<R, N>(facts: crate::run_ops::SignalFacts<R, N>) -> Self::Outcome<R, N>;
}
impl SignalRepair for RepairByRepeat {
    type Outcome<R, N> = SignalOutcome<R, N>;
    fn outcome_of<R, N>(facts: crate::run_ops::SignalFacts<R, N>) -> SignalOutcome<R, N> {
        facts.unkeyed()
    }
}
impl SignalRepair for RepairBySameCall {
    type Outcome<R, N> = KeyedSignalOutcome<R, N>;
    fn outcome_of<R, N>(facts: crate::run_ops::SignalFacts<R, N>) -> KeyedSignalOutcome<R, N> {
        facts.keyed()
    }
}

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
    fn detail(&self) -> Option<&str> {
        Some(&self.detail)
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
        #[derive(Debug, Clone, PartialEq)]
        #[non_exhaustive]
        pub struct $name {
            $(pub $field: $ty,)*
            pub subject: ReasonSubject,
            pub detail: String,
        }
        impl Reason for $name {
            fn code(&self) -> ReasonCode { ReasonCode::$name }
            fn retry(&self) -> RetryCondition { RetryCondition::$retry }
            fn subject(&self) -> &ReasonSubject { &self.subject }
            fn detail(&self) -> Option<&str> { Some(&self.detail) }
        }
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}: {}", ReasonCode::$name, self.detail)
            }
        }
        impl std::error::Error for $name {}
        impl serde::Serialize for $name {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                #[derive(serde::Serialize)]
                struct Wire<'a> {
                    code: &'static str,
                    retry: &'static str,
                    subject: &'a ReasonSubject,
                    detail: &'a str,
                    $($field: &'a $ty,)*
                }
                Wire {
                    code: ReasonCode::$name.text(),
                    retry: RetryCondition::$retry.text(),
                    subject: &self.subject,
                    detail: &self.detail,
                    $($field: &self.$field,)*
                }
                .serialize(serializer)
            }
        }
        impl<'de> serde::Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                #[derive(serde::Deserialize)]
                struct Wire {
                    code: String,
                    retry: String,
                    subject: ReasonSubject,
                    detail: String,
                    $($field: $ty,)*
                }
                let wire = <Wire as serde::Deserialize>::deserialize(deserializer)?;
                check_reason_texts(&wire.code, &wire.retry, ReasonCode::$name, RetryCondition::$retry.text())
                    .map_err(serde::de::Error::custom)?;
                Ok($name { $($field: wire.$field,)* subject: wire.subject, detail: wire.detail })
            }
        }
    )*};
}

/// A coded end class: its code is one of the code set `C` (the exact codes of the run's or the step's kind).
macro_rules! coded_end_reasons {
    ($($(#[$doc:meta])* $name:ident<$default:ident> { $($field:ident: $ty:ty),* $(,)? };)*) => {$(
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq)]
        #[non_exhaustive]
        pub struct $name<C = $default> {
            pub code: C,
            $(pub $field: $ty,)*
            pub subject: ReasonSubject,
            pub detail: String,
        }
        impl<C: CodeSet> Reason for $name<C> {
            fn code(&self) -> ReasonCode { self.code.into() }
            fn retry(&self) -> RetryCondition { RetryCondition::Never }
            fn subject(&self) -> &ReasonSubject { &self.subject }
            fn detail(&self) -> Option<&str> { Some(&self.detail) }
        }
        impl<C: CodeSet> fmt::Display for $name<C> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}: {}", self.code, self.detail)
            }
        }
        impl<C: CodeSet> std::error::Error for $name<C> {}
        impl<C: CodeSet> serde::Serialize for $name<C> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                #[derive(serde::Serialize)]
                struct Wire<'a> {
                    code: &'static str,
                    retry: &'static str,
                    subject: &'a ReasonSubject,
                    detail: &'a str,
                    $($field: &'a $ty,)*
                }
                let code: ReasonCode = self.code.into();
                Wire {
                    code: code.text(),
                    retry: RetryCondition::Never.text(),
                    subject: &self.subject,
                    detail: &self.detail,
                    $($field: &self.$field,)*
                }
                .serialize(serializer)
            }
        }
        impl<'de, C: CodeSet + TryFrom<ReasonCode, Error = CodeOutsideSet>> serde::Deserialize<'de> for $name<C> {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                #[derive(serde::Deserialize)]
                struct Wire {
                    code: String,
                    retry: String,
                    subject: ReasonSubject,
                    detail: String,
                    $($field: $ty,)*
                }
                let wire = <Wire as serde::Deserialize>::deserialize(deserializer)?;
                let flat = reason_code_of_text(&wire.code)
                    .ok_or_else(|| serde::de::Error::custom(format!("{} is not a reason code", wire.code)))?;
                let code = C::try_from(flat).map_err(serde::de::Error::custom)?;
                if wire.retry != RetryCondition::Never.text() {
                    return Err(serde::de::Error::custom(format!("the retry {} is not NEVER", wire.retry)));
                }
                Ok($name { code, $($field: wire.$field,)* subject: wire.subject, detail: wire.detail })
            }
        }
    )*};
}

/// The step or run failed with a cause that Perennial wrote. Its code is never `FAILED_OUTCOME_RETURNED`: that code
/// is the separate reason [`FailedOutcomeReturned`]. A second try of the same work never helps by itself.
/// `detail` is `None` when the core gave no message.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct BuiltInFailure<C = FailureCause> {
    pub code: C,
    pub ended_at: Timestamp,
    pub subject: ReasonSubject,
    pub detail: Option<String>,
}

impl<C: CodeSet> Reason for BuiltInFailure<C> {
    fn code(&self) -> ReasonCode {
        self.code.into()
    }
    fn retry(&self) -> RetryCondition {
        RetryCondition::Never
    }
    fn subject(&self) -> &ReasonSubject {
        &self.subject
    }
    fn detail(&self) -> Option<&str> {
        self.detail.as_deref()
    }
}

impl<C: CodeSet> fmt::Display for BuiltInFailure<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.detail {
            Some(detail) => write!(f, "{}: {}", self.code, detail),
            None => write!(f, "{}", self.code),
        }
    }
}

impl<C: CodeSet> std::error::Error for BuiltInFailure<C> {}

impl<C: CodeSet> serde::Serialize for BuiltInFailure<C> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(serde::Serialize)]
        struct Wire<'a> {
            code: &'static str,
            retry: &'static str,
            subject: &'a ReasonSubject,
            #[serde(skip_serializing_if = "Option::is_none")]
            detail: Option<&'a str>,
            ended_at: &'a Timestamp,
        }
        let code: ReasonCode = self.code.into();
        Wire {
            code: code.text(),
            retry: RetryCondition::Never.text(),
            subject: &self.subject,
            detail: self.detail.as_deref(),
            ended_at: &self.ended_at,
        }
        .serialize(serializer)
    }
}

impl<'de, C: CodeSet + TryFrom<ReasonCode, Error = CodeOutsideSet>> serde::Deserialize<'de>
    for BuiltInFailure<C>
{
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(serde::Deserialize)]
        struct Wire {
            code: String,
            retry: String,
            subject: ReasonSubject,
            #[serde(default)]
            detail: Option<String>,
            ended_at: Timestamp,
        }
        let wire = <Wire as serde::Deserialize>::deserialize(deserializer)?;
        let flat = reason_code_of_text(&wire.code).ok_or_else(|| {
            serde::de::Error::custom(format!("{} is not a reason code", wire.code))
        })?;
        let code = C::try_from(flat).map_err(serde::de::Error::custom)?;
        if wire.retry != RetryCondition::Never.text() {
            return Err(serde::de::Error::custom(format!(
                "the retry {} is not NEVER",
                wire.retry
            )));
        }
        Ok(BuiltInFailure {
            code,
            ended_at: wire.ended_at,
            subject: wire.subject,
            detail: wire.detail,
        })
    }
}

coded_end_reasons! {
    /// The step or run ended cancelled. Work done before the stop stays done; Perennial undoes nothing.
    Cancelled<CancelCause> { ended_at: Timestamp };
    /// The deadline passed before the step or run ended.
    DeadlinePassed<DeadlineCause> { ended_at: Timestamp };
}

end_reasons! {
    /// (graph run) Every node ended and the end join did not hold. `not_completed`: the node ids that it needed and
    /// that did not complete, in end order (at most 100); `total` counts all of them.
    EndJoinNotMet { not_completed: Vec<String>, total: u32, ended_at: Timestamp } => Never;
    /// (graph node) The node never ran: its `waits_for` join can no longer hold.
    NodeSkipped { node: String } => Never;
    /// (child workflow step) The parent run ended and left the child run (`ChildAtParentEnd::KeepRunning`), which
    /// keeps running.
    ChildStepKeptRunning { child: WorkflowRunId, parent_ended_at: Timestamp } => Never;
}

/// The outcome that a body returned in a `FAILED_OUTCOME_RETURNED` end.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReturnedOutcome {
    ReturnedDeclaredError(ReturnedDeclaredError),
    FailedOutcome(FailedOutcome),
    FailedOutcomeWithCause(FailedOutcomeWithCause),
}

/// A declared error that a body returned, left encoded: its code and its encoded data.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ReturnedDeclaredError {
    pub code: String,
    pub data: EncodedValue,
}

/// A failed outcome that a body returned: the reason code of the failed outcome (never `FAILED_OUTCOME_RETURNED`) and
/// the text of the reason.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct FailedOutcome {
    pub code: ReasonCode,
    pub detail: Option<String>,
}

/// A failed outcome whose own code is `FAILED_OUTCOME_RETURNED`: its text and the nested returned outcome.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct FailedOutcomeWithCause {
    pub detail: Option<String>,
    pub cause: Box<ReturnedOutcome>,
}

impl serde::Serialize for ReturnedOutcome {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(serde::Serialize)]
        #[serde(tag = "kind")]
        enum Wire<'a> {
            #[serde(rename = "DECLARED_ERROR")]
            ReturnedDeclaredError {
                code: &'a str,
                data: &'a EncodedValue,
            },
            #[serde(rename = "FAILED_OUTCOME")]
            FailedOutcome {
                code: &'static str,
                detail: &'a Option<String>,
            },
            #[serde(rename = "FAILED_OUTCOME_RETURNED")]
            FailedOutcomeWithCause {
                detail: &'a Option<String>,
                cause: &'a ReturnedOutcome,
            },
        }
        match self {
            ReturnedOutcome::ReturnedDeclaredError(error) => Wire::ReturnedDeclaredError {
                code: &error.code,
                data: &error.data,
            },
            ReturnedOutcome::FailedOutcome(outcome) => Wire::FailedOutcome {
                code: outcome.code.text(),
                detail: &outcome.detail,
            },
            ReturnedOutcome::FailedOutcomeWithCause(outcome) => Wire::FailedOutcomeWithCause {
                detail: &outcome.detail,
                cause: &outcome.cause,
            },
        }
        .serialize(serializer)
    }
}

impl<'de> serde::Deserialize<'de> for ReturnedOutcome {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(serde::Deserialize)]
        #[serde(tag = "kind")]
        enum Wire {
            #[serde(rename = "DECLARED_ERROR")]
            ReturnedDeclaredError { code: String, data: EncodedValue },
            #[serde(rename = "FAILED_OUTCOME")]
            FailedOutcome {
                code: String,
                #[serde(default)]
                detail: Option<String>,
            },
            #[serde(rename = "FAILED_OUTCOME_RETURNED")]
            FailedOutcomeWithCause {
                #[serde(default)]
                detail: Option<String>,
                cause: Box<ReturnedOutcome>,
            },
        }
        Ok(
            match <Wire as serde::Deserialize>::deserialize(deserializer)? {
                Wire::ReturnedDeclaredError { code, data } => {
                    ReturnedOutcome::ReturnedDeclaredError(ReturnedDeclaredError { code, data })
                }
                Wire::FailedOutcome { code, detail } => {
                    let code = reason_code_of_text(&code).ok_or_else(|| {
                        serde::de::Error::custom(format!("{code} is not a reason code"))
                    })?;
                    ReturnedOutcome::FailedOutcome(FailedOutcome { code, detail })
                }
                Wire::FailedOutcomeWithCause { detail, cause } => {
                    ReturnedOutcome::FailedOutcomeWithCause(FailedOutcomeWithCause {
                        detail,
                        cause,
                    })
                }
            },
        )
    }
}

/// The body returned the failed outcome of one of its calls. Its fixed code is `FAILED_OUTCOME_RETURNED` and
/// `cause` is the typed returned outcome. No other reason has this field.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct FailedOutcomeReturned {
    pub cause: Box<ReturnedOutcome>,
    pub ended_at: Timestamp,
    pub subject: ReasonSubject,
    pub detail: String,
}

impl Reason for FailedOutcomeReturned {
    fn code(&self) -> ReasonCode {
        ReasonCode::FailedOutcomeReturned
    }
    fn retry(&self) -> RetryCondition {
        RetryCondition::Never
    }
    fn subject(&self) -> &ReasonSubject {
        &self.subject
    }
    fn detail(&self) -> Option<&str> {
        Some(&self.detail)
    }
    fn returned_outcome(&self) -> Option<ReturnedOutcome> {
        Some(ReturnedOutcome::clone(&self.cause))
    }
}

impl fmt::Display for FailedOutcomeReturned {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", ReasonCode::FailedOutcomeReturned, self.detail)
    }
}

impl std::error::Error for FailedOutcomeReturned {}

impl serde::Serialize for FailedOutcomeReturned {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(serde::Serialize)]
        struct Wire<'a> {
            code: &'static str,
            retry: &'static str,
            subject: &'a ReasonSubject,
            detail: &'a str,
            cause: &'a ReturnedOutcome,
            ended_at: &'a Timestamp,
        }
        Wire {
            code: ReasonCode::FailedOutcomeReturned.text(),
            retry: RetryCondition::Never.text(),
            subject: &self.subject,
            detail: &self.detail,
            cause: &self.cause,
            ended_at: &self.ended_at,
        }
        .serialize(serializer)
    }
}

impl<'de> serde::Deserialize<'de> for FailedOutcomeReturned {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(serde::Deserialize)]
        struct Wire {
            code: String,
            retry: String,
            subject: ReasonSubject,
            detail: String,
            cause: Box<ReturnedOutcome>,
            ended_at: Timestamp,
        }
        let wire = <Wire as serde::Deserialize>::deserialize(deserializer)?;
        check_reason_texts(
            &wire.code,
            &wire.retry,
            ReasonCode::FailedOutcomeReturned,
            RetryCondition::Never.text(),
        )
        .map_err(serde::de::Error::custom)?;
        Ok(FailedOutcomeReturned {
            cause: wire.cause,
            ended_at: wire.ended_at,
            subject: wire.subject,
            detail: wire.detail,
        })
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Reason sets: generated into code_sets.rs (`tools/gen_code_sets.py`), one closed enum per failure fact of a call.
// ---------------------------------------------------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::code_sets::{REASON_SET_USES, SendTransient, exact_code_sets};

    fn subject() -> ReasonSubject {
        ReasonSubject {
            call: CallName::Send,
            target: None,
        }
    }

    #[test]
    fn every_reason_code_has_one_distinct_screaming_snake_text() {
        let mut seen = std::collections::HashSet::new();
        for code in ReasonCode::ALL {
            let text = code.text();
            assert!(
                text.chars()
                    .all(|c| c.is_ascii_uppercase() || c == '_' || c.is_ascii_digit()),
                "{text}"
            );
            assert!(seen.insert(text), "two codes have the text {text}");
        }
    }

    #[test]
    fn every_code_of_the_core_text_matches_the_flat_code_text() {
        // A code that the core lists has the text of the flat code: no code is renamed between the two.
        for code in ReasonCode::ALL {
            if let Some(core) = crate::mirror::reason_code_to_core(*code) {
                assert_eq!(
                    perennial_core::catalog::CodeEnum::wire_value(&core),
                    code.text()
                );
            }
        }
    }

    #[test]
    fn every_exact_code_set_lists_each_code_once_and_names_a_known_code() {
        let sets = exact_code_sets();
        assert!(sets.len() > 80);
        for (name, codes) in sets {
            assert!(!codes.is_empty(), "{name} is empty");
            let unique: std::collections::HashSet<_> = codes.iter().collect();
            assert_eq!(unique.len(), codes.len(), "{name} lists a code twice");
            for code in codes {
                assert!(ReasonCode::ALL.contains(&code), "{name}: {code:?}");
            }
        }
    }

    #[test]
    fn a_code_of_the_catalog_in_the_exact_set_narrows() {
        let narrowed = SendTransient::try_from(TransientCode::DatabaseUnreachable);
        assert_eq!(narrowed, Ok(SendTransient::DatabaseUnreachable));
    }

    #[test]
    fn a_code_of_the_catalog_outside_the_exact_set_is_refused_with_its_code_and_the_set() {
        let refused = SendTransient::try_from(TransientCode::AppDatabaseUnreachable);
        assert_eq!(
            refused,
            Err(CodeOutsideSet {
                code: ReasonCode::AppDatabaseUnreachable,
                set: "SendTransient"
            })
        );
    }

    #[test]
    fn an_exact_code_widens_to_the_catalog_and_to_the_flat_code_with_one_text() {
        let code = SendTransient::DatabaseConnectionLost;
        assert_eq!(
            TransientCode::from(code),
            TransientCode::DatabaseConnectionLost
        );
        assert_eq!(ReasonCode::from(code), ReasonCode::DatabaseConnectionLost);
        assert_eq!(code.to_string(), "DATABASE_CONNECTION_LOST");
        assert_eq!(
            TransientCode::DatabaseConnectionLost.text(),
            "DATABASE_CONNECTION_LOST"
        );
    }

    #[test]
    fn a_coded_reason_gives_the_flat_code_of_its_exact_code() {
        let reason = TransientError {
            code: SendTransient::DatabaseUnreachable,
            subject: subject(),
            detail: "x".into(),
        };
        assert_eq!(reason.code(), ReasonCode::DatabaseUnreachable);
        assert_eq!(reason.retry(), RetryCondition::Later);
        assert_eq!(reason.to_string(), "DATABASE_UNREACHABLE: x");
    }

    #[test]
    fn narrowing_a_reason_keeps_its_subject_and_detail_and_gives_a_refused_reason_back() {
        let wide = TransientError {
            code: TransientCode::DatabaseUnreachable,
            subject: subject(),
            detail: "d".into(),
        };
        let narrow: TransientError<SendTransient> = wide.narrow().expect("in the set");
        assert_eq!(narrow.detail, "d");
        let outside = TransientError {
            code: TransientCode::AppDatabaseUnreachable,
            subject: subject(),
            detail: "e".into(),
        };
        let back = outside
            .narrow::<SendTransient>()
            .expect_err("outside the set");
        assert_eq!(back.detail, "e");
    }

    #[test]
    fn the_retry_text_is_the_stable_text_of_each_condition() {
        assert_eq!(
            RetryCondition::AfterCallerTransactionRestart.text(),
            "AFTER_CALLER_TRANSACTION_RESTART"
        );
        assert_eq!(RetryCondition::Never.to_string(), "NEVER");
    }

    #[test]
    fn the_reason_set_registry_names_each_set_once_with_its_calls() {
        let mut names = std::collections::HashSet::new();
        for (name, uses) in REASON_SET_USES {
            assert!(names.insert(*name), "{name} twice");
            assert!(!uses.is_empty());
        }
        assert!(
            REASON_SET_USES
                .iter()
                .any(|(name, uses)| *name == "SendReason" && uses.contains(&"app.send:NotSent"))
        );
    }

    // --- the wire form of a subject and of a reason

    fn task_id() -> TaskRunId {
        TaskRunId::of_core(perennial_core::refusal::TaskRunId::new(
            uuid::Uuid::from_u128(7),
        ))
    }

    fn subject_round_trip(subject: ReasonSubject) -> ReasonSubject {
        let text = serde_json::to_string(&subject).expect("a subject writes");
        serde_json::from_str(&text).expect("a subject reads back")
    }

    #[test]
    fn every_call_name_has_one_distinct_wire_text_that_reads_back() {
        let mut seen = std::collections::HashSet::new();
        for call in CallName::ALL {
            let text = call.wire_text();
            assert!(
                seen.insert(text.clone()),
                "two call names have the text {text}"
            );
            assert_eq!(CallName::from_wire_text(&text), Some(*call));
        }
        assert_eq!(CallName::SendBatch.wire_text(), "SEND_BATCH");
    }

    #[test]
    fn a_subject_with_each_kind_of_target_reads_back_equal() {
        let targets = [
            None,
            Some(ReasonTarget::Run(RunId::Task(task_id()))),
            Some(ReasonTarget::Named(NamedTarget {
                kind: NameKind::RunLimit,
                name: "payments".to_owned(),
            })),
            Some(ReasonTarget::SchemaVersions(SchemaVersions {
                found: 3,
                build: 4,
                oldest_served: Some(2),
            })),
            Some(ReasonTarget::SchemaVersions(SchemaVersions {
                found: 3,
                build: 4,
                oldest_served: None,
            })),
        ];
        for target in targets {
            let subject = ReasonSubject {
                call: CallName::Wait,
                target,
            };
            assert_eq!(subject_round_trip(subject.clone()), subject);
        }
    }

    #[test]
    fn a_subject_with_a_call_name_that_does_not_exist_is_refused_with_the_name() {
        let refused =
            serde_json::from_str::<ReasonSubject>(r#"{"call":"NO_SUCH_CALL","target":null}"#)
                .expect_err("refused");
        assert!(refused.to_string().contains("NO_SUCH_CALL"), "{refused}");
    }

    #[test]
    fn an_end_reason_writes_its_code_retry_subject_detail_and_fields_and_reads_back() {
        let reason = EndJoinNotMet {
            not_completed: vec!["a".to_owned(), "b".to_owned()],
            total: 2,
            ended_at: chrono::DateTime::parse_from_rfc3339("2026-12-17T10:00:00Z")
                .expect("a time")
                .to_utc(),
            subject: subject(),
            detail: "join".to_owned(),
        };
        let value = serde_json::to_value(&reason).expect("a reason writes");
        assert_eq!(value["code"], "END_JOIN_NOT_MET");
        assert_eq!(value["retry"], "NEVER");
        assert_eq!(value["total"], 2);
        assert_eq!(value["subject"]["call"], "SEND");
        let read: EndJoinNotMet = serde_json::from_value(value).expect("a reason reads back");
        assert_eq!(
            (
                read.not_completed.as_slice(),
                read.total,
                read.detail.as_str()
            ),
            (&["a".to_owned(), "b".to_owned()][..], 2, "join")
        );
        assert_eq!((read.ended_at, read.subject), (reason.ended_at, subject()));
    }

    #[test]
    fn an_end_reason_with_the_code_of_another_reason_is_refused_with_the_codes() {
        let reason = NodeSkipped {
            node: "n".to_owned(),
            subject: subject(),
            detail: String::new(),
        };
        let mut value = serde_json::to_value(&reason).expect("a reason writes");
        value["code"] = serde_json::Value::String("END_JOIN_NOT_MET".to_owned());
        let refused = serde_json::from_value::<NodeSkipped>(value).expect_err("refused");
        assert!(
            refused.to_string().contains("END_JOIN_NOT_MET")
                && refused.to_string().contains("NODE_SKIPPED"),
            "{refused}"
        );
    }

    #[test]
    fn an_end_reason_with_a_code_text_that_no_code_has_is_refused_with_the_text() {
        let reason = NodeSkipped {
            node: "n".to_owned(),
            subject: subject(),
            detail: String::new(),
        };
        let mut value = serde_json::to_value(&reason).expect("a reason writes");
        value["code"] = serde_json::Value::String("NO_SUCH_CODE".to_owned());
        let refused = serde_json::from_value::<NodeSkipped>(value).expect_err("refused");
        assert!(refused.to_string().contains("NO_SUCH_CODE"), "{refused}");
    }

    #[test]
    fn an_end_reason_with_the_retry_of_another_reason_is_refused() {
        let reason = NodeSkipped {
            node: "n".to_owned(),
            subject: subject(),
            detail: String::new(),
        };
        let mut value = serde_json::to_value(&reason).expect("a reason writes");
        value["retry"] = serde_json::Value::String("LATER".to_owned());
        let refused = serde_json::from_value::<NodeSkipped>(value).expect_err("refused");
        assert!(refused.to_string().contains("retry"), "{refused}");
    }

    #[test]
    fn a_coded_end_reason_writes_its_code_and_reads_back_into_its_code_set() {
        let ended_at = chrono::DateTime::parse_from_rfc3339("2026-12-17T10:00:00Z")
            .expect("a time")
            .to_utc();
        let reason = Cancelled {
            code: CancelCause::CancelledByOperator,
            ended_at,
            subject: subject(),
            detail: "stop".to_owned(),
        };
        let value = serde_json::to_value(&reason).expect("a reason writes");
        assert_eq!(value["code"], "CANCELLED_BY_OPERATOR");
        assert_eq!(value["retry"], "NEVER");
        let read: Cancelled = serde_json::from_value(value).expect("a reason reads back");
        assert_eq!(
            (read.code, read.ended_at, read.detail.as_str()),
            (CancelCause::CancelledByOperator, ended_at, "stop")
        );
    }

    #[test]
    fn a_coded_end_reason_with_a_code_outside_its_set_is_refused_with_the_code() {
        let ended_at = chrono::DateTime::parse_from_rfc3339("2026-12-17T10:00:00Z")
            .expect("a time")
            .to_utc();
        let reason = Cancelled {
            code: CancelCause::CancelledByOperator,
            ended_at,
            subject: subject(),
            detail: String::new(),
        };
        let mut value = serde_json::to_value(&reason).expect("a reason writes");
        value["code"] = serde_json::Value::String("DEADLINE_PASSED_BEFORE_ATTEMPT".to_owned());
        let refused = serde_json::from_value::<Cancelled>(value).expect_err("refused");
        assert!(
            refused
                .to_string()
                .contains("DEADLINE_PASSED_BEFORE_ATTEMPT"),
            "{refused}"
        );
    }
}
