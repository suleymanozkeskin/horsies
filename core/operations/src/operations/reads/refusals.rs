//! The refusal codes that the reads and the waits can answer.
//!
//! A call that reads the database can meet any transient or deployment code:
//! the groups here list them once. [`refusal_set!`] joins groups and single
//! codes into the `REFUSALS` constant of one operation.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_model::refusal::RefusalCode;

/// Every code of the `TransientError` class.
pub(super) const TRANSIENT_CODES: [RefusalCode; 31] = [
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

/// Every code of the `DeployError` class.
pub(super) const DEPLOY_CODES: [RefusalCode; 81] = [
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
    RefusalCode::NameNeverRegistered,
    RefusalCode::TaskNotRegistered,
    RefusalCode::WorkflowVersionNotRegistered,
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

/// The three answers of a run that is not there.
pub(super) const ABSENT_RUN_CODES: [RefusalCode; 4] = [
    RefusalCode::RunNotFound,
    RefusalCode::RunDroppedByRetention,
    RefusalCode::RunDroppedOutsideRetention,
    RefusalCode::RunNotFoundMayStillCommit,
];

/// The refusals of a read or a wait of one run by its ref: the run is absent,
/// it is a run of another definition, the name of the expected definition is
/// no name (`NAME_INVALID`) or has a NUL character (`TEXT_HAS_NUL`), or the
/// database could not serve the call.
pub(super) const READ_REFUSAL_CODES: [RefusalCode;
    ABSENT_RUN_CODES.len() + 1 + 2 + TRANSIENT_CODES.len() + DEPLOY_CODES.len()] = join_codes(&[
    &ABSENT_RUN_CODES as &[RefusalCode],
    &[RefusalCode::RunOfAnotherDefinition] as &[RefusalCode],
    &[RefusalCode::NameInvalid, RefusalCode::TextHasNul] as &[RefusalCode],
    &TRANSIENT_CODES as &[RefusalCode],
    &DEPLOY_CODES as &[RefusalCode],
]);

/// Joins groups of codes into one array of the length `N`. Evaluated at
/// compile time: a wrong `N` does not compile.
pub(super) const fn join_codes<const N: usize>(parts: &[&[RefusalCode]]) -> [RefusalCode; N] {
    let mut joined = [RefusalCode::RunNotFound; N];
    let mut at = 0;
    let mut part = 0;
    while part < parts.len() {
        let codes = parts[part];
        let mut index = 0;
        while index < codes.len() {
            joined[at] = codes[index];
            at += 1;
            index += 1;
        }
        part += 1;
    }
    assert!(at == N, "the length of a joined refusal set is wrong");
    joined
}

/// The `REFUSALS` constant of an operation: the groups and codes given, joined
/// in one array, as a slice.
macro_rules! refusal_set {
    ($($part:expr),+ $(,)?) => {
        &$crate::operations::reads::refusals::join_codes::<{ 0 $(+ $part.len())+ }>(
            &[$(&$part as &[perennial_core_model::refusal::RefusalCode]),+],
        )
    };
}
pub(super) use refusal_set;
