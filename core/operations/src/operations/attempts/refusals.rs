//! The refusal sets of the attempt operations: the v9 union of each call, as
//! the codes of its classes.
//!
//! `TransientError`, `DeployError` and `InvalidCall` are classes of v9: each
//! call lists the whole class, so a code that the database rule gives is
//! never a defect of the call.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_model::refusal::RefusalCode;

/// The codes of the class `TransientError`.
pub(super) const TRANSIENT_CODES: &[RefusalCode] = &[
    RefusalCode::DatabaseUnreachable,
    RefusalCode::DatabaseConnectionLost,
    RefusalCode::DatabasePoolWaitTimedOut,
    RefusalCode::DatabaseConnectionLimitReached,
    RefusalCode::DatabaseServerResourcesExhausted,
    RefusalCode::DatabaseServerOutOfMemory,
    RefusalCode::DatabaseTransactionConflict,
    RefusalCode::DatabaseTransactionRolledBack,
    RefusalCode::DatabaseLockWaitTimedOut,
    RefusalCode::DatabaseStatementTimedOut,
    RefusalCode::DatabaseServerUnavailable,
    RefusalCode::DatabaseStatementCompletionUnknown,
    RefusalCode::IdRangeNotOpen,
    RefusalCode::KeyMovedDuringCall,
    RefusalCode::AppDatabaseUnreachable,
    RefusalCode::DatabaseServerInternalError,
    RefusalCode::DatabaseConnectionException,
    RefusalCode::DatabaseConnectionRejected,
    RefusalCode::DatabaseConnectionClosed,
    RefusalCode::DatabaseConnectionDiscarded,
    RefusalCode::DatabaseProtocolViolation,
    RefusalCode::DatabaseIdleInTransactionSessionTimeout,
    RefusalCode::DatabaseTransactionResolutionUnknown,
    RefusalCode::DatabaseDeadlockDetected,
    RefusalCode::DatabaseTransactionIntegrityViolation,
    RefusalCode::DatabaseServerAdminShutdown,
    RefusalCode::DatabaseServerCrashShutdown,
    RefusalCode::DatabaseObjectNotInPrerequisiteState,
    RefusalCode::DatabaseObjectInUse,
    RefusalCode::DatabaseStorageFailed,
    RefusalCode::ClientCallsInFlightLimitReached,
];

/// The codes of the class `DeployError`.
pub(super) const DEPLOY_CODES: &[RefusalCode] = &[
    RefusalCode::DatabaseServerDiskFull,
    RefusalCode::DatabaseAuthenticationRefused,
    RefusalCode::DatabasePermissionDenied,
    RefusalCode::DatabaseSchemaObjectMissing,
    RefusalCode::DatabaseSchemaNewerThanClient,
    RefusalCode::DatabaseSchemaOlderThanClient,
    RefusalCode::SchemaMigrationBlockedByOlderWorkers,
    RefusalCode::DatabaseSchemaNotOwnChain,
    RefusalCode::DatabaseSchemaHasNoUpgradePath,
    RefusalCode::DatabaseSchemaVersionDiffersFromClient,
    RefusalCode::DatabaseOfOtherClientFamily,
    RefusalCode::DatabaseReadOnly,
    RefusalCode::DatabaseConfigurationLimitReached,
    RefusalCode::DatabaseDropped,
    RefusalCode::TaskNotRegistered,
    RefusalCode::WorkflowVersionNotRegistered,
    RefusalCode::NameNeverRegistered,
    RefusalCode::QueueNotRegistered,
    RefusalCode::QueueNotServedForTaskMode,
    RefusalCode::RetentionClassNotRegistered,
    RefusalCode::RunLimitNotRegistered,
    RefusalCode::RunLimitOfDefinitionDiffers,
    RefusalCode::OptionsOfDefinitionDiffer,
    RefusalCode::ScheduleNotRegistered,
    RefusalCode::ScheduleTargetNotRegistered,
    RefusalCode::ClusterSettingsNotRegistered,
    RefusalCode::SendsAndStartsTurnedOff,
    RefusalCode::ClientClockSkewTooLarge,
    RefusalCode::ValueOverRegisteredLimit,
    RefusalCode::BatchTooLarge,
    RefusalCode::CallerConnectionOtherDatabase,
    RefusalCode::AppDatabaseReadRefused,
    RefusalCode::RunValueUnreadable,
    RefusalCode::RunErrorCodeUnknown,
    RefusalCode::ValueCodecRefused,
    RefusalCode::EndHookTargetMaximumReached,
    RefusalCode::DatabaseConnectionSettingsUnreadable,
    RefusalCode::RunLimitDefinitionConflict,
    RefusalCode::TaskRunLimitConflict,
    RefusalCode::RunLimitWaitCycleWithAnotherBuild,
    RefusalCode::WorkflowFormConflict,
    RefusalCode::VersionDefinitionConflict,
    RefusalCode::ScheduleNameOwnedByData,
    RefusalCode::ScheduleNameOwnedByOtherSet,
    RefusalCode::WorkerHostNameInvalid,
    RefusalCode::RegistryIdRangeExhausted,
    RefusalCode::WorkerPlacementNotOnLinux,
    RefusalCode::WorkerAllowedCpusUnreadable,
    RefusalCode::WorkerTooFewCoresForOwnCore,
    RefusalCode::WorkerCpuTopologyUnreadable,
    RefusalCode::WorkerThreadsUnlisted,
    RefusalCode::WorkerThreadsAboveMaximum,
    RefusalCode::WorkerThreadCpusRefused,
    RefusalCode::ChildStartHookFailed,
    RefusalCode::ChildBootAttemptsExhausted,
    RefusalCode::ChildSlotDefectsRepeated,
    RefusalCode::ChildBaselineOverLimit,
    RefusalCode::AppPreloadRefused,
    RefusalCode::SessionUrlKeepsNoSessionState,
    RefusalCode::AppDatabaseRelayListenNotDelivered,
    RefusalCode::ListenerSubscriptionLimitReached,
    RefusalCode::DatabaseDataCorrupted,
    RefusalCode::AppDatabaseIsEngineDatabase,
    RefusalCode::AppDatabaseOutboxSchemaOld,
    RefusalCode::AppDatabaseOutboxOfAnotherInstallation,
    RefusalCode::DatabaseAuthorizationSpecificationInvalid,
    RefusalCode::DatabaseTableMissing,
    RefusalCode::DatabaseColumnMissing,
    RefusalCode::DatabaseFunctionMissing,
    RefusalCode::DatabaseSchemaMissing,
    RefusalCode::DatabaseInstallationNotRecorded,
    RefusalCode::DatabaseInstallationTableMissing,
    RefusalCode::WorkerStoppedDuringCheck,
    RefusalCode::DatabaseServerVersionUnsupported,
    RefusalCode::WakeUpRouteNotRegistered,
    RefusalCode::TaskNotQueued,
    RefusalCode::DatabaseConnectionVariableRefused,
    RefusalCode::DatabasePasswordMissing,
    RefusalCode::DatabaseAuthenticationFailedInClient,
    RefusalCode::DatabaseServerCertificateRefused,
    RefusalCode::DatabasePartitionMissing,
];

/// The codes of the class `InvalidCall`.
pub(super) const INVALID_CALL_CODES: &[RefusalCode] = &[
    RefusalCode::InputRefused,
    RefusalCode::PayloadRefused,
    RefusalCode::ValueTooLarge,
    RefusalCode::DeadlineNotAfterDueTime,
    RefusalCode::DueTimeOverMaximum,
    RefusalCode::CountOutOfRange,
    RefusalCode::TextSizeOutOfRange,
    RefusalCode::DurationOutOfRange,
    RefusalCode::ByteSizeOutOfRange,
    RefusalCode::TimeZoneMissing,
    RefusalCode::NameInvalid,
    RefusalCode::TextFormMalformed,
    RefusalCode::TextOfAnotherKind,
    RefusalCode::TextFromNewerFormat,
    RefusalCode::TextOfAnotherDefinition,
    RefusalCode::SignalNotDeclared,
    RefusalCode::PublishedValueNotDeclared,
    RefusalCode::NotAFireTimeOfPattern,
    RefusalCode::WorkerConfigMissing,
    RefusalCode::TestDatabaseIsProduction,
    RefusalCode::TestDatabaseInUse,
    RefusalCode::FeedStartPositionOutOfRange,
    RefusalCode::DurationOverMaximum,
    RefusalCode::StepOfAnotherDefinition,
    RefusalCode::NodeIdOnDurableFunctionRun,
    RefusalCode::AppDatabaseNotInConfig,
    RefusalCode::CursorOfAnotherList,
    RefusalCode::KeyRepeatedInBatch,
    RefusalCode::BatchItemOfAnotherDefinition,
    RefusalCode::CallOfAnotherDatabase,
    RefusalCode::RunLimitHasNoKeyField,
    RefusalCode::RunLimitNotKeyedByCreatingRun,
    RefusalCode::StepNotInSegment,
    RefusalCode::RunLimitKeyMissing,
    RefusalCode::ErrorCodeTextInvalid,
    RefusalCode::EndHookTargetNotQueuedTask,
    RefusalCode::RunLimitKeyOnEndHookTarget,
    RefusalCode::WaitNeedsUntil,
    RefusalCode::WaitAllSignalNotEarly,
    RefusalCode::TimeBeforeMinimum,
    RefusalCode::TimeNotWholeMicroseconds,
    RefusalCode::DurationNotWholeMicroseconds,
    RefusalCode::SignalNameReserved,
    RefusalCode::WindowEndsBeforeStart,
    RefusalCode::BatchEmpty,
    RefusalCode::QueueNameInvalid,
    RefusalCode::CallStorageMismatch,
    RefusalCode::InputNotJson,
    RefusalCode::IdGenerationFailed,
    RefusalCode::TextHasNul,
    RefusalCode::SignalMatchKeyMissing,
    RefusalCode::SignalMatchKeyNotTaken,
];

/// The number of codes in `parts`.
const fn total(parts: &[&[RefusalCode]]) -> usize {
    let mut count = 0;
    let mut part = 0;
    while part < parts.len() {
        count += parts[part].len();
        part += 1;
    }
    count
}

/// The codes of `parts`, one after the other. `N` is `total(parts)`.
const fn joined<const N: usize>(parts: &[&[RefusalCode]]) -> [RefusalCode; N] {
    let mut codes = [RefusalCode::DatabaseUnreachable; N];
    let mut filled = 0;
    let mut part = 0;
    while part < parts.len() {
        let members = parts[part];
        let mut index = 0;
        while index < members.len() {
            codes[filled] = members[index];
            filled += 1;
            index += 1;
        }
        part += 1;
    }
    assert!(filled == N);
    codes
}

/// The refusals of `attempt.output.write`: `InvalidCall` only. A progress
/// write that fails for any other cause is recorded, and the call answers
/// success ([`crate::operations::CoreOperation::PROGRESS_WRITE_ANSWER`]).
pub(super) const WRITE_OUTPUT_REFUSALS: &[RefusalCode] = INVALID_CALL_CODES;

const PUBLISH_PARTS: &[&[RefusalCode]] = &[INVALID_CALL_CODES, DEPLOY_CODES];
const PUBLISH_ARRAY: [RefusalCode; total(PUBLISH_PARTS)] = joined(PUBLISH_PARTS);

/// The refusals of `attempt.publish`: `InvalidCall` and `DeployError`. Only
/// the value over its registered limit (a `DeployError` code) and the refusals
/// of `InvalidCall` come back; a progress write that fails for any other cause
/// is recorded, and the call answers success.
pub(super) const PUBLISH_REFUSALS: &[RefusalCode] = &PUBLISH_ARRAY;

const READ_PUBLISHED_PARTS: &[&[RefusalCode]] = &[
    &[RefusalCode::ValueErased],
    TRANSIENT_CODES,
    DEPLOY_CODES,
    INVALID_CALL_CODES,
];
const READ_PUBLISHED_ARRAY: [RefusalCode; total(READ_PUBLISHED_PARTS)] =
    joined(READ_PUBLISHED_PARTS);

/// The refusals of `attempt.read_published`: `ValueErased`, `InvalidCall`,
/// `DeployError`, `TransientError`.
pub(super) const READ_PUBLISHED_REFUSALS: &[RefusalCode] = &READ_PUBLISHED_ARRAY;
