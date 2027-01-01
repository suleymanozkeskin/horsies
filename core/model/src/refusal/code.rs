//! The flat catalog of every refusal code.
//!
//! One code names one cause: no two causes share a code. The catalog is
//! equal to the v9 `RefusalCode` of the three clients, member by member and
//! in the same order. [`TransientCode`](crate::catalog::TransientCode),
//! [`DeployCode`](crate::catalog::DeployCode) and
//! [`InvalidCallCode`](crate::catalog::InvalidCallCode) are the three
//! catalogs of the first three groups; the domain codes follow them.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::catalog::{CodeEnum, DeployCode, InvalidCallCode, TransientCode};

/// Every refusal code of the public API.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, perennial_core_derive::CodeCatalog)]
#[code_catalog(module = "refusal", values = "equal_text")]
pub enum RefusalCode {
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabaseUnreachable,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabaseConnectionLost,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabasePoolWaitTimedOut,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabaseConnectionLimitReached,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabaseServerResourcesExhausted,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabaseServerOutOfMemory,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabaseTransactionConflict,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabaseTransactionRolledBack,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabaseLockWaitTimedOut,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabaseStatementTimedOut,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabaseServerUnavailable,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabaseStatementCompletionUnknown,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    IdRangeNotOpen,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    KeyMovedDuringCall,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    AppDatabaseUnreachable,
    DatabaseServerInternalError,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabaseConnectionException,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabaseConnectionRejected,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabaseConnectionClosed,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabaseConnectionDiscarded,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabaseProtocolViolation,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabaseIdleInTransactionSessionTimeout,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabaseTransactionResolutionUnknown,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabaseDeadlockDetected,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabaseTransactionIntegrityViolation,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabaseServerAdminShutdown,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabaseServerCrashShutdown,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabaseObjectNotInPrerequisiteState,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabaseObjectInUse,
    /// The code of a `TransientError` refusal: the database could not serve the call.
    DatabaseStorageFailed,
    ClientCallsInFlightLimitReached,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    DatabaseServerDiskFull,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    DatabaseAuthenticationRefused,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    DatabasePermissionDenied,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    DatabaseSchemaObjectMissing,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    DatabaseSchemaNewerThanClient,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    DatabaseSchemaOlderThanClient,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    SchemaMigrationBlockedByOlderWorkers,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    DatabaseSchemaNotOwnChain,
    DatabaseSchemaHasNoUpgradePath,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    DatabaseSchemaVersionDiffersFromClient,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    DatabaseOfOtherClientFamily,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    DatabaseReadOnly,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    DatabaseConfigurationLimitReached,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    DatabaseDropped,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    NameNeverRegistered,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    TaskNotRegistered,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    WorkflowVersionNotRegistered,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    QueueNotRegistered,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    QueueNotServedForTaskMode,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    RetentionClassNotRegistered,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    RunLimitNotRegistered,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    RunLimitOfDefinitionDiffers,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    OptionsOfDefinitionDiffer,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    ScheduleNotRegistered,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    ScheduleTargetNotRegistered,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    ClusterSettingsNotRegistered,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    SendsAndStartsTurnedOff,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    ClientClockSkewTooLarge,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    ValueOverRegisteredLimit,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    BatchTooLarge,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    CallerConnectionOtherDatabase,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    AppDatabaseReadRefused,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    RunValueUnreadable,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    RunErrorCodeUnknown,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    ValueCodecRefused,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    EndHookTargetMaximumReached,
    /// `PGPASSWORD`, a TLS file, `~/.pgpass`, or the user name cannot be read. `create` parses the settings and reads none of these files; they are read at the first connect, so this shows at the first call that needs the database. `detail` names the source.
    DatabaseConnectionSettingsUnreadable,
    /// A run limit of the definitions differs from the run limit that the database stores under its name (reuse time, behavior when full, key field or scope). `detail` names the field.
    RunLimitDefinitionConflict,
    /// A task is registered with another run limit or another scope than the database stores for its name.
    TaskRunLimitConflict,
    /// A run limit of these definitions waits for itself together with the workflow versions that another live worker serves. `detail` names the cycle.
    RunLimitWaitCycleWithAnotherBuild,
    /// A workflow is registered in the other form (graph or durable function) than the database stores for its name.
    WorkflowFormConflict,
    /// A workflow version differs from the definition that the database stores under its number. `detail` names the field.
    VersionDefinitionConflict,
    /// A code schedule has the name of a schedule that data owns. Code does not take the name over.
    ScheduleNameOwnedByData,
    ScheduleNameOwnedByOtherSet,
    /// A graph workflow version declares a segment step limit. Only a durable function has segments.
    /// A durable function version declares no segment step limit.
    /// The host name of the worker process is empty or longer than the registry stores. The worker registers with its host name.
    WorkerHostNameInvalid,
    /// A registry table of the database has no free id left. `detail` names the table.
    RegistryIdRangeExhausted,
    /// A queued task declares no queue name. `detail` names the task.
    /// A queued task declares no execution mode. `detail` names the task.
    /// A database step task declares a queue name or an execution mode. A database step runs inside its workflow step and has neither.
    /// A database step task declares a run limit. A database step has none.
    /// A run hook names a task that is not a queued task. `detail` names the task.
    /// A code schedule names a task that is not a queued task as its target. `detail` names the schedule.
    /// A code schedule of a task has a retention class that is not a task retention class. `detail` names the schedule.
    /// A code schedule of a workflow has a retention class that is not a workflow retention class. `detail` names the schedule.
    /// A code schedule of a task has a priority outside the priority range. `detail` names the schedule.
    /// A graph workflow version declares observed or sent runs. A graph declares only its step definitions.
    /// The worker config lists custom queues and the list is empty. A worker serves at least one queue.
    /// A custom queue of the worker config has an empty name. `detail` gives its position.
    /// A custom queue of the worker config has a name that is longer than the registry stores. `detail` gives its position.
    /// A custom queue of the worker config has a cap of 0 tasks. A cap is at least 1; pause the queue to stop its claims.
    /// The profile asks for `OWN_CORE` placement and the platform is not Linux.
    WorkerPlacementNotOnLinux,
    /// The CPUs that the worker process may use cannot be read, so `OWN_CORE` placement cannot be planned.
    WorkerAllowedCpusUnreadable,
    /// The profile asks for `OWN_CORE` placement and the CPUs that the worker may use hold fewer than 2 physical cores.
    WorkerTooFewCoresForOwnCore,
    /// The sibling threads of a CPU cannot be read, so `OWN_CORE` placement cannot be planned.
    WorkerCpuTopologyUnreadable,
    /// The threads of the worker process cannot be listed, so they cannot be placed on their CPUs.
    WorkerThreadsUnlisted,
    /// The worker process has more threads than the placement handles.
    WorkerThreadsAboveMaximum,
    /// The operating system refused to set the CPUs of a worker thread.
    WorkerThreadCpusRefused,
    /// The `ChildProcessStart` hook of a child process failed or ran past its `max_duration`. The worker stops and does not restart the child.
    ChildStartHookFailed,
    /// A child process slot used all its boot attempts and no child came up. `detail` names the last failure.
    ChildBootAttemptsExhausted,
    /// A child process slot met a defect again and again, with no finished task between them. `detail` names the last one.
    ChildSlotDefectsRepeated,
    /// The settled memory of a ready child process is at or above the memory limit of its kind. The app does not fit the per-child budget.
    ChildBaselineOverLimit,
    AppPreloadRefused,
    /// `LISTEN` on the session URL was accepted and the `NOTIFY` did not arrive in time. The URL does not keep session state (for example a transaction pooler). Set a direct or session-pooled session URL.
    SessionUrlKeepsNoSessionState,
    /// `LISTEN` on the relay of an app database was accepted and a `NOTIFY` through the app database URL did not arrive in time. The URL goes through a transaction pooler or reaches another database.
    AppDatabaseRelayListenNotDelivered,
    /// The process listener holds the most subscriptions it takes, so the worker cannot subscribe the channels of its served routes.
    ListenerSubscriptionLimitReached,
    DatabaseDataCorrupted,
    /// The separate app database points to the Perennial database itself.
    AppDatabaseIsEngineDatabase,
    /// The outbox table of the app database is not the table of this build (pre-1.0: no migration).
    AppDatabaseOutboxSchemaOld,
    /// The outbox table of the app database belongs to another Perennial installation: a second service takes another schema.
    AppDatabaseOutboxOfAnotherInstallation,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    DatabaseAuthorizationSpecificationInvalid,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    DatabaseTableMissing,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    DatabaseColumnMissing,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    DatabaseFunctionMissing,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    DatabaseSchemaMissing,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    DatabaseInstallationNotRecorded,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    DatabaseInstallationTableMissing,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    WorkerStoppedDuringCheck,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    DatabaseServerVersionUnsupported,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    WakeUpRouteNotRegistered,
    /// The code of a `DeployError` refusal: the call is valid and the deployment is not ready.
    TaskNotQueued,
    /// A libpq variable of the process environment is set, libpq would apply it to a connection, and Perennial does not apply it. `detail` names the variable and what to do.
    DatabaseConnectionVariableRefused,
    /// The server asks for a password and the connection has none. `detail` names the URL with its password masked.
    DatabasePasswordMissing,
    /// The client could not complete the login exchange the server asked for. `detail` names what to check.
    DatabaseAuthenticationFailedInClient,
    /// The client refused the certificate of the server: an unknown authority, another host name, or a time outside its
    /// validity. `detail` names the cause.
    DatabaseServerCertificateRefused,
    /// A required partition of a live run's window is missing and partition maintenance does not cover that window.
    DatabasePartitionMissing,
    /// Two workflow declarations have the same name. A workflow is declared once.
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    InputRefused,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    PayloadRefused,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    ValueTooLarge,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    DeadlineNotAfterDueTime,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    DueTimeOverMaximum,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    CountOutOfRange,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    TextSizeOutOfRange,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    DurationOutOfRange,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    ByteSizeOutOfRange,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    TimeZoneMissing,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    NameInvalid,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    TextFormMalformed,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    TextOfAnotherKind,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    TextFromNewerFormat,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    TextOfAnotherDefinition,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    SignalNotDeclared,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    PublishedValueNotDeclared,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    NotAFireTimeOfPattern,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    WorkerConfigMissing,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    TestDatabaseIsProduction,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    TestDatabaseInUse,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    FeedStartPositionOutOfRange,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    DurationOverMaximum,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    StepOfAnotherDefinition,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    NodeIdOnDurableFunctionRun,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    AppDatabaseNotInConfig,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    CursorOfAnotherList,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    KeyRepeatedInBatch,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    BatchItemOfAnotherDefinition,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    CallOfAnotherDatabase,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    RunLimitHasNoKeyField,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    RunLimitNotKeyedByCreatingRun,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    StepNotInSegment,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    RunLimitKeyMissing,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    ErrorCodeTextInvalid,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    EndHookTargetNotQueuedTask,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    RunLimitKeyOnEndHookTarget,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    WaitNeedsUntil,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    WaitAllSignalNotEarly,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    TimeBeforeMinimum,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    TimeNotWholeMicroseconds,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    DurationNotWholeMicroseconds,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    SignalNameReserved,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    WindowEndsBeforeStart,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    BatchEmpty,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    QueueNameInvalid,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    CallStorageMismatch,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    InputNotJson,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    IdGenerationFailed,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    TextHasNul,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    SignalMatchKeyMissing,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    SignalMatchKeyNotTaken,
    /// The code of a domain or recovery class of refusal.
    KeyConflict,
    /// The code of a domain or recovery class of refusal.
    RunLimitFull,
    /// The code of a domain or recovery class of refusal.
    RunOfAnotherDefinition,
    /// The code of a domain or recovery class of refusal.
    TaskRunIsStepOfWorkflowRun,
    /// The code of a domain or recovery class of refusal.
    SignalDedupKeyConflict,
    /// The code of a domain or recovery class of refusal.
    ScheduleNameTaken,
    /// The code of a domain or recovery class of refusal.
    RunNotFound,
    /// The code of a domain or recovery class of refusal.
    RunDroppedByRetention,
    /// The code of a domain or recovery class of refusal.
    RunDroppedOutsideRetention,
    /// The code of a domain or recovery class of refusal.
    RunAlreadyEnded,
    /// The code of a domain or recovery class of refusal.
    SignalRefusedWorkflowRunEnding,
    /// The code of a domain or recovery class of refusal.
    AttemptLostClaim,
    /// The code of a domain or recovery class of refusal.
    OutputAfterLimit,
    /// The code of a domain or recovery class of refusal.
    InlineStepHasNoOutput,
    /// The code of a domain or recovery class of refusal.
    SignalAlreadyReplied,
    /// The code of a domain or recovery class of refusal.
    ScheduleWasRemoved,
    /// The code of a domain or recovery class of refusal.
    RepeatRefusedFirstCallNotCommitted,
    /// The code of a domain or recovery class of refusal.
    RunNotFoundMayStillCommit,
    /// The code of a domain or recovery class of refusal.
    CommandNotAllowedInState,
    /// The code of a domain or recovery class of refusal.
    CancelRefusedTaskRunning,
    /// The code of a domain or recovery class of refusal.
    SignalBufferFull,
    /// The code of a domain or recovery class of refusal.
    ApplyRefused,
    /// The code of a domain or recovery class of refusal.
    ItemLimitReached,
    /// The code of a domain or recovery class of refusal.
    RerunSourceIsChild,
    /// The code of a domain or recovery class of refusal.
    TokenOfAnotherRun,
    /// The code of a domain or recovery class of refusal.
    WaitTargetRunsInsideWakeUp,
    /// The code of a domain or recovery class of refusal.
    CommandOnOwnRun,
    /// The code of a domain or recovery class of refusal.
    NewSegmentWithOpenSteps,
    /// The code of a domain or recovery class of refusal.
    VersionMoveChangesRunLimit,
    /// The code of a domain or recovery class of refusal.
    VersionMoveDropsBufferedSignal,
    /// The code of a domain or recovery class of refusal.
    FireTimeTakenByAnotherRun,
    /// The code of a domain or recovery class of refusal.
    FeedPositionAheadOfReader,
    /// The code of a domain or recovery class of refusal.
    ScheduleOwnedByCode,
    /// The code of a domain or recovery class of refusal.
    BatchItemRefused,
    /// The code of a domain or recovery class of refusal.
    BatchItemKeyConflict,
    /// The code of a domain or recovery class of refusal.
    BatchItemRunLimitFull,
    /// The code of a domain or recovery class of refusal.
    NotQuarantined,
    /// The code of a domain or recovery class of refusal.
    QuarantineNotCurrent,
    /// The code of a domain or recovery class of refusal.
    RerunRefusedSourceCompleted,
    /// The code of a domain or recovery class of refusal.
    StepNotInGraph,
    /// The code of a domain or recovery class of refusal.
    FeedGap,
    /// The code of a domain or recovery class of refusal.
    IdRangeClosed,
    /// The code of a domain or recovery class of refusal.
    WorkerNotFound,
    /// The code of a domain or recovery class of refusal.
    WorkerAlreadyDeclaredDead,
    /// The code of a domain or recovery class of refusal.
    ValueErased,
    /// The code of a domain or recovery class of refusal.
    RerunRefusedSourceNotEnded,
    /// The code of a domain or recovery class of refusal.
    KeyRunEnding,
    /// The code of a domain or recovery class of refusal.
    KeyRunEndedInsideWindow,
    /// The code of a domain or recovery class of refusal.
    KeyRunEndedKeyKeptForever,
    /// The code of a domain or recovery class of refusal.
    StepNotRecordedYet,
    /// The code of a domain or recovery class of refusal.
    GraphNotBuiltYet,
    /// The code of a domain or recovery class of refusal.
    FeedReaderNotRegistered,
    /// The code of a domain or recovery class of refusal.
    ChildStepKeptRunning,
    /// The code of a domain or recovery class of refusal.
    OutcomeUnknown,
    /// The code of a domain or recovery class of refusal.
    OutcomeUnknownCallAgain,
    /// The code of a domain or recovery class of refusal.
    OutcomeUnknownReadsTheState,
    /// The code of a domain or recovery class of refusal.
    OutcomeUnknowable,
    /// The code of a domain or recovery class of refusal.
    CallerTransactionFailed,
    /// The cause of a `CallerTransactionFailed` refusal: the caller's
    /// transaction was aborted before this call, by an earlier failed call or
    /// by a failed statement of the caller.
    TransactionAlreadyAborted,
    /// The cause of a `CallerTransactionFailed` refusal: the server refused a statement
    /// with a SQLSTATE that Perennial does not classify.
    SqlstateNotClassified,
    /// The cause of a `CallerTransactionFailed` refusal: the caller's driver failed a
    /// statement and gave no SQLSTATE that can be read.
    CallerDriverFailed,
    /// The code of a domain or recovery class of refusal.
    CommandIdReused,
}

impl RefusalCode {
    /// The code of the wire text `text`; `None` for any other text. Pure.
    pub fn from_wire_value(text: &str) -> Option<Self> {
        Self::VARIANTS
            .iter()
            .copied()
            .find(|code| code.wire_value() == text)
    }
}

impl From<TransientCode> for RefusalCode {
    /// The code of `code` in the flat catalog. Pure.
    fn from(code: TransientCode) -> Self {
        match code {
            TransientCode::DatabaseUnreachable => Self::DatabaseUnreachable,
            TransientCode::DatabaseConnectionLost => Self::DatabaseConnectionLost,
            TransientCode::DatabasePoolWaitTimedOut => Self::DatabasePoolWaitTimedOut,
            TransientCode::DatabaseConnectionLimitReached => Self::DatabaseConnectionLimitReached,
            TransientCode::DatabaseServerResourcesExhausted => {
                Self::DatabaseServerResourcesExhausted
            }
            TransientCode::DatabaseServerOutOfMemory => Self::DatabaseServerOutOfMemory,
            TransientCode::DatabaseTransactionConflict => Self::DatabaseTransactionConflict,
            TransientCode::DatabaseTransactionRolledBack => Self::DatabaseTransactionRolledBack,
            TransientCode::DatabaseLockWaitTimedOut => Self::DatabaseLockWaitTimedOut,
            TransientCode::DatabaseStatementTimedOut => Self::DatabaseStatementTimedOut,
            TransientCode::DatabaseServerUnavailable => Self::DatabaseServerUnavailable,
            TransientCode::DatabaseStatementCompletionUnknown => {
                Self::DatabaseStatementCompletionUnknown
            }
            TransientCode::IdRangeNotOpen => Self::IdRangeNotOpen,
            TransientCode::KeyMovedDuringCall => Self::KeyMovedDuringCall,
            TransientCode::AppDatabaseUnreachable => Self::AppDatabaseUnreachable,
            TransientCode::DatabaseServerInternalError => Self::DatabaseServerInternalError,
            TransientCode::DatabaseConnectionException => Self::DatabaseConnectionException,
            TransientCode::DatabaseConnectionRejected => Self::DatabaseConnectionRejected,
            TransientCode::DatabaseConnectionClosed => Self::DatabaseConnectionClosed,
            TransientCode::DatabaseConnectionDiscarded => Self::DatabaseConnectionDiscarded,
            TransientCode::DatabaseProtocolViolation => Self::DatabaseProtocolViolation,
            TransientCode::DatabaseIdleInTransactionSessionTimeout => {
                Self::DatabaseIdleInTransactionSessionTimeout
            }
            TransientCode::DatabaseTransactionResolutionUnknown => {
                Self::DatabaseTransactionResolutionUnknown
            }
            TransientCode::DatabaseDeadlockDetected => Self::DatabaseDeadlockDetected,
            TransientCode::DatabaseTransactionIntegrityViolation => {
                Self::DatabaseTransactionIntegrityViolation
            }
            TransientCode::DatabaseServerAdminShutdown => Self::DatabaseServerAdminShutdown,
            TransientCode::DatabaseServerCrashShutdown => Self::DatabaseServerCrashShutdown,
            TransientCode::DatabaseObjectNotInPrerequisiteState => {
                Self::DatabaseObjectNotInPrerequisiteState
            }
            TransientCode::DatabaseObjectInUse => Self::DatabaseObjectInUse,
            TransientCode::DatabaseStorageFailed => Self::DatabaseStorageFailed,
            TransientCode::ClientCallsInFlightLimitReached => Self::ClientCallsInFlightLimitReached,
        }
    }
}

macro_rules! deploy_code_arms {
    ($code:expr) => {
        match $code {
            DeployCode::DatabaseServerDiskFull => Self::DatabaseServerDiskFull,
            DeployCode::DatabaseAuthenticationRefused => Self::DatabaseAuthenticationRefused,
            DeployCode::DatabasePermissionDenied => Self::DatabasePermissionDenied,
            DeployCode::DatabaseSchemaObjectMissing => Self::DatabaseSchemaObjectMissing,
            DeployCode::DatabaseSchemaNewerThanClient => Self::DatabaseSchemaNewerThanClient,
            DeployCode::DatabaseSchemaOlderThanClient => Self::DatabaseSchemaOlderThanClient,
            DeployCode::SchemaMigrationBlockedByOlderWorkers => {
                Self::SchemaMigrationBlockedByOlderWorkers
            }
            DeployCode::DatabaseSchemaNotOwnChain => Self::DatabaseSchemaNotOwnChain,
            DeployCode::DatabaseSchemaHasNoUpgradePath => Self::DatabaseSchemaHasNoUpgradePath,
            DeployCode::DatabaseSchemaVersionDiffersFromClient => {
                Self::DatabaseSchemaVersionDiffersFromClient
            }
            DeployCode::DatabaseOfOtherClientFamily => Self::DatabaseOfOtherClientFamily,
            DeployCode::DatabaseReadOnly => Self::DatabaseReadOnly,
            DeployCode::DatabaseConfigurationLimitReached => {
                Self::DatabaseConfigurationLimitReached
            }
            DeployCode::DatabaseDropped => Self::DatabaseDropped,
            DeployCode::NameNeverRegistered => Self::NameNeverRegistered,
            DeployCode::TaskNotRegistered => Self::TaskNotRegistered,
            DeployCode::WorkflowVersionNotRegistered => Self::WorkflowVersionNotRegistered,
            DeployCode::QueueNotRegistered => Self::QueueNotRegistered,
            DeployCode::QueueNotServedForTaskMode => Self::QueueNotServedForTaskMode,
            DeployCode::RetentionClassNotRegistered => Self::RetentionClassNotRegistered,
            DeployCode::RunLimitNotRegistered => Self::RunLimitNotRegistered,
            DeployCode::RunLimitOfDefinitionDiffers => Self::RunLimitOfDefinitionDiffers,
            DeployCode::OptionsOfDefinitionDiffer => Self::OptionsOfDefinitionDiffer,
            DeployCode::ScheduleNotRegistered => Self::ScheduleNotRegistered,
            DeployCode::ScheduleTargetNotRegistered => Self::ScheduleTargetNotRegistered,
            DeployCode::ClusterSettingsNotRegistered => Self::ClusterSettingsNotRegistered,
            DeployCode::SendsAndStartsTurnedOff => Self::SendsAndStartsTurnedOff,
            DeployCode::ClientClockSkewTooLarge => Self::ClientClockSkewTooLarge,
            DeployCode::ValueOverRegisteredLimit => Self::ValueOverRegisteredLimit,
            DeployCode::BatchTooLarge => Self::BatchTooLarge,
            DeployCode::CallerConnectionOtherDatabase => Self::CallerConnectionOtherDatabase,
            DeployCode::AppDatabaseReadRefused => Self::AppDatabaseReadRefused,
            DeployCode::RunValueUnreadable => Self::RunValueUnreadable,
            DeployCode::RunErrorCodeUnknown => Self::RunErrorCodeUnknown,
            DeployCode::ValueCodecRefused => Self::ValueCodecRefused,
            DeployCode::EndHookTargetMaximumReached => Self::EndHookTargetMaximumReached,
            DeployCode::DatabaseConnectionSettingsUnreadable => {
                Self::DatabaseConnectionSettingsUnreadable
            }
            DeployCode::RunLimitDefinitionConflict => Self::RunLimitDefinitionConflict,
            DeployCode::TaskRunLimitConflict => Self::TaskRunLimitConflict,
            DeployCode::RunLimitWaitCycleWithAnotherBuild => {
                Self::RunLimitWaitCycleWithAnotherBuild
            }
            DeployCode::WorkflowFormConflict => Self::WorkflowFormConflict,
            DeployCode::VersionDefinitionConflict => Self::VersionDefinitionConflict,
            DeployCode::ScheduleNameOwnedByData => Self::ScheduleNameOwnedByData,
            DeployCode::ScheduleNameOwnedByOtherSet => Self::ScheduleNameOwnedByOtherSet,
            DeployCode::WorkerHostNameInvalid => Self::WorkerHostNameInvalid,
            DeployCode::RegistryIdRangeExhausted => Self::RegistryIdRangeExhausted,
            DeployCode::WorkerPlacementNotOnLinux => Self::WorkerPlacementNotOnLinux,
            DeployCode::WorkerAllowedCpusUnreadable => Self::WorkerAllowedCpusUnreadable,
            DeployCode::WorkerTooFewCoresForOwnCore => Self::WorkerTooFewCoresForOwnCore,
            DeployCode::WorkerCpuTopologyUnreadable => Self::WorkerCpuTopologyUnreadable,
            DeployCode::WorkerThreadsUnlisted => Self::WorkerThreadsUnlisted,
            DeployCode::WorkerThreadsAboveMaximum => Self::WorkerThreadsAboveMaximum,
            DeployCode::WorkerThreadCpusRefused => Self::WorkerThreadCpusRefused,
            DeployCode::ChildStartHookFailed => Self::ChildStartHookFailed,
            DeployCode::ChildBootAttemptsExhausted => Self::ChildBootAttemptsExhausted,
            DeployCode::ChildSlotDefectsRepeated => Self::ChildSlotDefectsRepeated,
            DeployCode::ChildBaselineOverLimit => Self::ChildBaselineOverLimit,
            DeployCode::AppPreloadRefused => Self::AppPreloadRefused,
            DeployCode::SessionUrlKeepsNoSessionState => Self::SessionUrlKeepsNoSessionState,
            DeployCode::AppDatabaseRelayListenNotDelivered => {
                Self::AppDatabaseRelayListenNotDelivered
            }
            DeployCode::ListenerSubscriptionLimitReached => Self::ListenerSubscriptionLimitReached,
            DeployCode::DatabaseDataCorrupted => Self::DatabaseDataCorrupted,
            DeployCode::AppDatabaseIsEngineDatabase => Self::AppDatabaseIsEngineDatabase,
            DeployCode::AppDatabaseOutboxSchemaOld => Self::AppDatabaseOutboxSchemaOld,
            DeployCode::AppDatabaseOutboxOfAnotherInstallation => {
                Self::AppDatabaseOutboxOfAnotherInstallation
            }
            DeployCode::DatabaseAuthorizationSpecificationInvalid => {
                Self::DatabaseAuthorizationSpecificationInvalid
            }
            DeployCode::DatabaseTableMissing => Self::DatabaseTableMissing,
            DeployCode::DatabaseColumnMissing => Self::DatabaseColumnMissing,
            DeployCode::DatabaseFunctionMissing => Self::DatabaseFunctionMissing,
            DeployCode::DatabaseSchemaMissing => Self::DatabaseSchemaMissing,
            DeployCode::DatabaseInstallationNotRecorded => Self::DatabaseInstallationNotRecorded,
            DeployCode::DatabaseInstallationTableMissing => Self::DatabaseInstallationTableMissing,
            DeployCode::WorkerStoppedDuringCheck => Self::WorkerStoppedDuringCheck,
            DeployCode::DatabaseServerVersionUnsupported => Self::DatabaseServerVersionUnsupported,
            DeployCode::WakeUpRouteNotRegistered => Self::WakeUpRouteNotRegistered,
            DeployCode::TaskNotQueued => Self::TaskNotQueued,
            DeployCode::DatabaseConnectionVariableRefused => {
                Self::DatabaseConnectionVariableRefused
            }
            DeployCode::DatabasePasswordMissing => Self::DatabasePasswordMissing,
            DeployCode::DatabaseAuthenticationFailedInClient => {
                Self::DatabaseAuthenticationFailedInClient
            }
            DeployCode::DatabaseServerCertificateRefused => Self::DatabaseServerCertificateRefused,
            DeployCode::DatabasePartitionMissing => Self::DatabasePartitionMissing,
        }
    };
}

impl From<DeployCode> for RefusalCode {
    /// The code of `code` in the flat catalog. Pure.
    fn from(code: DeployCode) -> Self {
        deploy_code_arms!(code)
    }
}

impl From<InvalidCallCode> for RefusalCode {
    /// The code of `code` in the flat catalog. Pure.
    fn from(code: InvalidCallCode) -> Self {
        match code {
            InvalidCallCode::InputRefused => Self::InputRefused,
            InvalidCallCode::PayloadRefused => Self::PayloadRefused,
            InvalidCallCode::ValueTooLarge => Self::ValueTooLarge,
            InvalidCallCode::DeadlineNotAfterDueTime => Self::DeadlineNotAfterDueTime,
            InvalidCallCode::DueTimeOverMaximum => Self::DueTimeOverMaximum,
            InvalidCallCode::CountOutOfRange => Self::CountOutOfRange,
            InvalidCallCode::TextSizeOutOfRange => Self::TextSizeOutOfRange,
            InvalidCallCode::DurationOutOfRange => Self::DurationOutOfRange,
            InvalidCallCode::ByteSizeOutOfRange => Self::ByteSizeOutOfRange,
            InvalidCallCode::TimeZoneMissing => Self::TimeZoneMissing,
            InvalidCallCode::NameInvalid => Self::NameInvalid,
            InvalidCallCode::TextFormMalformed => Self::TextFormMalformed,
            InvalidCallCode::TextOfAnotherKind => Self::TextOfAnotherKind,
            InvalidCallCode::TextFromNewerFormat => Self::TextFromNewerFormat,
            InvalidCallCode::TextOfAnotherDefinition => Self::TextOfAnotherDefinition,
            InvalidCallCode::SignalNotDeclared => Self::SignalNotDeclared,
            InvalidCallCode::PublishedValueNotDeclared => Self::PublishedValueNotDeclared,
            InvalidCallCode::NotAFireTimeOfPattern => Self::NotAFireTimeOfPattern,
            InvalidCallCode::WorkerConfigMissing => Self::WorkerConfigMissing,
            InvalidCallCode::TestDatabaseIsProduction => Self::TestDatabaseIsProduction,
            InvalidCallCode::TestDatabaseInUse => Self::TestDatabaseInUse,
            InvalidCallCode::FeedStartPositionOutOfRange => Self::FeedStartPositionOutOfRange,
            InvalidCallCode::DurationOverMaximum => Self::DurationOverMaximum,
            InvalidCallCode::StepOfAnotherDefinition => Self::StepOfAnotherDefinition,
            InvalidCallCode::NodeIdOnDurableFunctionRun => Self::NodeIdOnDurableFunctionRun,
            InvalidCallCode::AppDatabaseNotInConfig => Self::AppDatabaseNotInConfig,
            InvalidCallCode::CursorOfAnotherList => Self::CursorOfAnotherList,
            InvalidCallCode::KeyRepeatedInBatch => Self::KeyRepeatedInBatch,
            InvalidCallCode::BatchItemOfAnotherDefinition => Self::BatchItemOfAnotherDefinition,
            InvalidCallCode::CallOfAnotherDatabase => Self::CallOfAnotherDatabase,
            InvalidCallCode::RunLimitHasNoKeyField => Self::RunLimitHasNoKeyField,
            InvalidCallCode::RunLimitNotKeyedByCreatingRun => Self::RunLimitNotKeyedByCreatingRun,
            InvalidCallCode::StepNotInSegment => Self::StepNotInSegment,
            InvalidCallCode::RunLimitKeyMissing => Self::RunLimitKeyMissing,
            InvalidCallCode::ErrorCodeTextInvalid => Self::ErrorCodeTextInvalid,
            InvalidCallCode::EndHookTargetNotQueuedTask => Self::EndHookTargetNotQueuedTask,
            InvalidCallCode::RunLimitKeyOnEndHookTarget => Self::RunLimitKeyOnEndHookTarget,
            InvalidCallCode::WaitNeedsUntil => Self::WaitNeedsUntil,
            InvalidCallCode::WaitAllSignalNotEarly => Self::WaitAllSignalNotEarly,
            InvalidCallCode::TimeBeforeMinimum => Self::TimeBeforeMinimum,
            InvalidCallCode::TimeNotWholeMicroseconds => Self::TimeNotWholeMicroseconds,
            InvalidCallCode::DurationNotWholeMicroseconds => Self::DurationNotWholeMicroseconds,
            InvalidCallCode::SignalNameReserved => Self::SignalNameReserved,
            InvalidCallCode::WindowEndsBeforeStart => Self::WindowEndsBeforeStart,
            InvalidCallCode::BatchEmpty => Self::BatchEmpty,
            InvalidCallCode::QueueNameInvalid => Self::QueueNameInvalid,
            InvalidCallCode::CallStorageMismatch => Self::CallStorageMismatch,
            InvalidCallCode::InputNotJson => Self::InputNotJson,
            InvalidCallCode::IdGenerationFailed => Self::IdGenerationFailed,
            InvalidCallCode::TextHasNul => Self::TextHasNul,
            InvalidCallCode::SignalMatchKeyMissing => Self::SignalMatchKeyMissing,
            InvalidCallCode::SignalMatchKeyNotTaken => Self::SignalMatchKeyNotTaken,
        }
    }
}
