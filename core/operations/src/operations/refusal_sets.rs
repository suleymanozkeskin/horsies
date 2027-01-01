//! The refusal codes of one v9 class, and the union of several classes of
//! a call.
//!
//! A v9 per-call union names classes (`TransientError`, `DeployError`,
//! `InvalidCall`, and the domain classes). `CoreOperation::REFUSALS` lists
//! the codes of those classes. [`refusal_set!`] joins the code lists of the
//! classes of one call into one constant.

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
pub const TRANSIENT_CODES: &[RefusalCode] = &[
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
pub const DEPLOY_CODES: &[RefusalCode] = &[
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

/// The codes of the class `InvalidCall`.
pub const INVALID_CALL_CODES: &[RefusalCode] = &[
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

/// The number of codes in the parts of a union.
pub const fn union_len(parts: &[&[RefusalCode]]) -> usize {
    let mut total = 0;
    let mut part = 0;
    while part < parts.len() {
        total += parts[part].len();
        part += 1;
    }
    total
}

/// The codes of `parts`, one after the other. `LEN` is [`union_len`] of
/// `parts`: a different length stops the build.
pub const fn union_of<const LEN: usize>(parts: &[&[RefusalCode]]) -> [RefusalCode; LEN] {
    assert!(
        union_len(parts) == LEN,
        "LEN is the number of codes in parts"
    );
    let mut out = [RefusalCode::KeyConflict; LEN];
    let mut at = 0;
    let mut part = 0;
    while part < parts.len() {
        let codes = parts[part];
        let mut code = 0;
        while code < codes.len() {
            out[at] = codes[code];
            at += 1;
            code += 1;
        }
        part += 1;
    }
    out
}

/// The codes of the given lists, joined in one `&'static [RefusalCode]`.
/// A code that two lists share stays twice: the lists of one call are
/// disjoint.
///
/// ```ignore
/// const REFUSALS: &'static [RefusalCode] = refusal_set![
///     &[RefusalCode::RunLimitFull, RefusalCode::OutcomeUnknown],
///     INVALID_CALL_CODES, DEPLOY_CODES, TRANSIENT_CODES,
/// ];
/// ```
#[macro_export]
macro_rules! refusal_set {
    ($($part:expr),+ $(,)?) => {{
        const PARTS: &[&[perennial_core_model::refusal::RefusalCode]] = &[$($part),+];
        const LEN: usize = $crate::operations::refusal_sets::union_len(PARTS);
        const JOINED: [perennial_core_model::refusal::RefusalCode; LEN] =
            $crate::operations::refusal_sets::union_of::<LEN>(PARTS);
        &JOINED
    }};
}

#[cfg(test)]
mod tests {
    use super::*;
    use perennial_core_model::catalog::{DeployCode, InvalidCallCode, TransientCode};

    #[test]
    fn each_class_list_has_the_members_of_its_catalog() {
        let transient: Vec<RefusalCode> = TransientCode::ALL
            .iter()
            .copied()
            .map(RefusalCode::from)
            .collect();
        let deploy: Vec<RefusalCode> = DeployCode::ALL
            .iter()
            .copied()
            .map(RefusalCode::from)
            .collect();
        let invalid: Vec<RefusalCode> = InvalidCallCode::ALL
            .iter()
            .copied()
            .map(RefusalCode::from)
            .collect();
        let as_set = |codes: &[RefusalCode]| -> std::collections::HashSet<RefusalCode> {
            codes.iter().copied().collect()
        };
        for (listed, catalog) in [
            (TRANSIENT_CODES, &transient),
            (DEPLOY_CODES, &deploy),
            (INVALID_CALL_CODES, &invalid),
        ] {
            assert_eq!(listed.len(), catalog.len());
            assert_eq!(as_set(listed), as_set(catalog));
        }
    }

    #[test]
    fn a_union_holds_the_codes_of_its_parts_in_order() {
        const JOINED: &[RefusalCode] = refusal_set![&[RefusalCode::KeyConflict], TRANSIENT_CODES,];
        assert_eq!(JOINED.len(), 1 + TRANSIENT_CODES.len());
        assert_eq!(JOINED[0], RefusalCode::KeyConflict);
        assert_eq!(&JOINED[1..], TRANSIENT_CODES);
    }
}
