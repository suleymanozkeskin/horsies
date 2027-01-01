//! The refusal code sets that the v9 unions of the commands, the feed and the
//! ops calls are made of.
//!
//! A v9 union is a list of domain classes plus a group of the three
//! infrastructure kinds: `InvalidCall | DeployError | TransientError`
//! ([`INFRASTRUCTURE_CODES`]) or `DeployError | TransientError`
//! ([`SERVICE_CODES`]). [`command_refusals`] joins a list of domain codes and a
//! group into one constant slice for `CoreOperation::REFUSALS`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_model::refusal::RefusalCode;

/// The codes of a `TransientError`: the database could not serve the call.
const TRANSIENT_CODES: [RefusalCode; 31] = [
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

/// The codes of a `DeployError`: the call is valid and the deployment is not
/// ready.
const DEPLOY_CODES: [RefusalCode; 81] = [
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

/// The codes of an `InvalidCall`: an argument failed its boundary check.
const INVALID_CALL_CODES: [RefusalCode; 52] = [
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

/// Joins two code lists into one array of length `N`. Evaluated at compile
/// time: a length that is not the sum of the two lists fails the build.
pub const fn join<const N: usize>(
    first: &[RefusalCode],
    second: &[RefusalCode],
) -> [RefusalCode; N] {
    assert!(
        first.len() + second.len() == N,
        "the joined length is the sum of the parts"
    );
    let mut joined = [RefusalCode::DatabaseUnreachable; N];
    let mut at = 0;
    while at < first.len() {
        joined[at] = first[at];
        at += 1;
    }
    let mut next = 0;
    while next < second.len() {
        joined[first.len() + next] = second[next];
        next += 1;
    }
    joined
}

const SERVICE_JOINED: [RefusalCode; TRANSIENT_CODES.len() + DEPLOY_CODES.len()] =
    join(&TRANSIENT_CODES, &DEPLOY_CODES);

const INFRASTRUCTURE_JOINED: [RefusalCode; SERVICE_JOINED.len() + INVALID_CALL_CODES.len()] =
    join(&SERVICE_JOINED, &INVALID_CALL_CODES);

/// `DeployError | TransientError`: the refusals of a call with no validated
/// input.
pub const SERVICE_CODES: &[RefusalCode] = &SERVICE_JOINED;

/// `InvalidCall | DeployError | TransientError`: the three kinds.
pub const INFRASTRUCTURE_CODES: &[RefusalCode] = &INFRASTRUCTURE_JOINED;

/// The `REFUSALS` slice of an operation: the domain codes listed, then the
/// group `$group` of the three kinds.
///
/// ```ignore
/// const REFUSALS: &'static [RefusalCode] =
///     command_refusals!(INFRASTRUCTURE_CODES; RunAlreadyEnded, CommandNotAllowedInState);
/// ```
#[macro_export]
macro_rules! command_refusals {
    ($group:expr; $($code:ident),* $(,)?) => {{
        const DOMAIN: &[perennial_core_model::refusal::RefusalCode] = &[$(perennial_core_model::refusal::RefusalCode::$code),*];
        const JOINED: [perennial_core_model::refusal::RefusalCode; DOMAIN.len() + $group.len()] =
            $crate::operations::commands::refusal_sets::join(DOMAIN, $group);
        &JOINED
    }};
}

pub use command_refusals;

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;
    use perennial_core_model::catalog::{DeployCode, InvalidCallCode, TransientCode};

    #[test]
    fn the_groups_hold_exactly_the_codes_of_the_three_catalogs() {
        let transient: HashSet<RefusalCode> = TransientCode::ALL
            .iter()
            .map(|code| RefusalCode::from(*code))
            .collect();
        let deploy: HashSet<RefusalCode> = DeployCode::ALL
            .iter()
            .map(|code| RefusalCode::from(*code))
            .collect();
        let invalid: HashSet<RefusalCode> = InvalidCallCode::ALL
            .iter()
            .map(|code| RefusalCode::from(*code))
            .collect();
        assert_eq!(
            TRANSIENT_CODES.iter().copied().collect::<HashSet<_>>(),
            transient
        );
        assert_eq!(DEPLOY_CODES.iter().copied().collect::<HashSet<_>>(), deploy);
        assert_eq!(
            INVALID_CALL_CODES.iter().copied().collect::<HashSet<_>>(),
            invalid
        );
        assert_eq!(SERVICE_CODES.len(), transient.len() + deploy.len());
        assert_eq!(
            INFRASTRUCTURE_CODES.len(),
            SERVICE_CODES.len() + invalid.len()
        );
    }

    #[test]
    fn a_refusal_set_lists_its_domain_codes_then_its_group() {
        let set: &[RefusalCode] = command_refusals!(SERVICE_CODES; RunNotFound, RunAlreadyEnded);
        assert_eq!(set[0], RefusalCode::RunNotFound);
        assert_eq!(set[1], RefusalCode::RunAlreadyEnded);
        assert_eq!(&set[2..], SERVICE_CODES);
    }
}
