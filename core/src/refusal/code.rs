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

use crate::catalog::{DeployCode, InvalidCallCode, TransientCode};

/// Every refusal code of the public API.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, horsies_core_derive::CodeCatalog)]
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
    DatabaseSchemaNotOwnChain,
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
    /// `PGPASSWORD`, a TLS file, `~/.pgpass`, or the user name cannot be read. `create` parses the settings and reads no file; the files are read at the first connect, so this shows at the first call that needs the database. `detail` names the source.
    DatabaseConnectionSettingsUnreadable,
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
    CallerTransactionNotOpen,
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
    TimeZonePresent,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    TextOfAnotherList,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    StepOfAnotherDefinition,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    NodeIdOnDurableFunctionRun,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    NoNodeNamed,
    /// The code of an `InvalidCall` refusal: a call argument failed its boundary check.
    GraphBuildRefused,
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
    /// The code of a domain or recovery class of refusal.
    KeyConflict,
    /// The code of a domain or recovery class of refusal.
    RunLimitFull,
    /// The code of a domain or recovery class of refusal.
    RunOfAnotherDefinition,
    /// The code of a domain or recovery class of refusal.
    TaskRunIsStepOfWorkflowRun,
    /// The code of a domain or recovery class of refusal.
    GraphRunRefusesEndRequest,
    /// The code of a domain or recovery class of refusal.
    SignalDedupKeyConflict,
    /// The code of a domain or recovery class of refusal.
    ScheduleNameTaken,
    /// The code of a domain or recovery class of refusal.
    RunNotFound,
    /// The code of a domain or recovery class of refusal.
    RunDroppedByRetention,
    /// The code of a domain or recovery class of refusal.
    RunAlreadyEnded,
    /// The code of a domain or recovery class of refusal.
    SignalRefusedWorkflowRunEnding,
    /// The code of a domain or recovery class of refusal.
    SignalRefusedWorkflowRunEnded,
    /// The code of a domain or recovery class of refusal.
    AttemptLostClaim,
    /// The code of a domain or recovery class of refusal.
    OutputAfterLimit,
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
    StepLimitReached,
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
    VersionMoveOfGraphRun,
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
    OutcomeUnknown,
    /// The code of a domain or recovery class of refusal.
    OutcomeUnknownCallAgain,
    /// The code of a domain or recovery class of refusal.
    OutcomeUnknowable,
    /// The code of a domain or recovery class of refusal.
    CallerTransactionFailed,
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
        }
    }
}

impl From<DeployCode> for RefusalCode {
    /// The code of `code` in the flat catalog. Pure.
    fn from(code: DeployCode) -> Self {
        match code {
            DeployCode::DatabaseServerDiskFull => Self::DatabaseServerDiskFull,
            DeployCode::DatabaseAuthenticationRefused => Self::DatabaseAuthenticationRefused,
            DeployCode::DatabasePermissionDenied => Self::DatabasePermissionDenied,
            DeployCode::DatabaseSchemaObjectMissing => Self::DatabaseSchemaObjectMissing,
            DeployCode::DatabaseSchemaNewerThanClient => Self::DatabaseSchemaNewerThanClient,
            DeployCode::DatabaseSchemaOlderThanClient => Self::DatabaseSchemaOlderThanClient,
            DeployCode::DatabaseSchemaNotOwnChain => Self::DatabaseSchemaNotOwnChain,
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
        }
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
            InvalidCallCode::CallerTransactionNotOpen => Self::CallerTransactionNotOpen,
            InvalidCallCode::NotAFireTimeOfPattern => Self::NotAFireTimeOfPattern,
            InvalidCallCode::WorkerConfigMissing => Self::WorkerConfigMissing,
            InvalidCallCode::TestDatabaseIsProduction => Self::TestDatabaseIsProduction,
            InvalidCallCode::TestDatabaseInUse => Self::TestDatabaseInUse,
            InvalidCallCode::FeedStartPositionOutOfRange => Self::FeedStartPositionOutOfRange,
            InvalidCallCode::DurationOverMaximum => Self::DurationOverMaximum,
            InvalidCallCode::TimeZonePresent => Self::TimeZonePresent,
            InvalidCallCode::TextOfAnotherList => Self::TextOfAnotherList,
            InvalidCallCode::StepOfAnotherDefinition => Self::StepOfAnotherDefinition,
            InvalidCallCode::NodeIdOnDurableFunctionRun => Self::NodeIdOnDurableFunctionRun,
            InvalidCallCode::NoNodeNamed => Self::NoNodeNamed,
            InvalidCallCode::GraphBuildRefused => Self::GraphBuildRefused,
            InvalidCallCode::AppDatabaseNotInConfig => Self::AppDatabaseNotInConfig,
            InvalidCallCode::CursorOfAnotherList => Self::CursorOfAnotherList,
            InvalidCallCode::KeyRepeatedInBatch => Self::KeyRepeatedInBatch,
            InvalidCallCode::BatchItemOfAnotherDefinition => Self::BatchItemOfAnotherDefinition,
            InvalidCallCode::CallOfAnotherDatabase => Self::CallOfAnotherDatabase,
            InvalidCallCode::RunLimitHasNoKeyField => Self::RunLimitHasNoKeyField,
            InvalidCallCode::RunLimitNotKeyedByCreatingRun => Self::RunLimitNotKeyedByCreatingRun,
        }
    }
}
