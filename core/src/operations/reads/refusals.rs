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

use crate::refusal::RefusalCode;

/// Every code of the `TransientError` class (15).
pub(super) const TRANSIENT_CODES: [RefusalCode; 15] = [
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
];

/// Every code of the `DeployError` class (72).
pub(super) const DEPLOY_CODES: [RefusalCode; 72] = [
    RefusalCode::DatabaseServerDiskFull,
    RefusalCode::DatabaseAuthenticationRefused,
    RefusalCode::DatabasePermissionDenied,
    RefusalCode::DatabaseSchemaObjectMissing,
    RefusalCode::DatabaseSchemaNewerThanClient,
    RefusalCode::DatabaseSchemaOlderThanClient,
    RefusalCode::DatabaseSchemaNotOwnChain,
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
    RefusalCode::WorkflowFormConflict,
    RefusalCode::VersionDefinitionConflict,
    RefusalCode::ScheduleNameOwnedByData,
    RefusalCode::SegmentLimitOnGraphVersion,
    RefusalCode::SegmentLimitMissing,
    RefusalCode::WorkerHostNameInvalid,
    RefusalCode::RegistryIdRangeExhausted,
    RefusalCode::QueuedTaskWithoutQueueName,
    RefusalCode::QueuedTaskWithoutExecutionMode,
    RefusalCode::DatabaseStepTaskWithQueueOrExecutionMode,
    RefusalCode::DatabaseStepTaskWithRunLimit,
    RefusalCode::EndHookTargetNotQueuedTask,
    RefusalCode::ScheduleTargetNotQueuedTask,
    RefusalCode::TaskScheduleRetentionClassNotOfTasks,
    RefusalCode::WorkflowScheduleRetentionClassNotOfWorkflows,
    RefusalCode::SchedulePriorityOutOfRange,
    RefusalCode::GraphVersionDeclaresObservedOrSentRuns,
    RefusalCode::WorkerServesNoQueue,
    RefusalCode::ServedQueueNameEmpty,
    RefusalCode::ServedQueueNameTooLong,
    RefusalCode::ServedQueueCapOfZero,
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
    RefusalCode::SessionUrlKeepsNoSessionState,
    RefusalCode::AppDatabaseRelayListenNotDelivered,
    RefusalCode::ListenerSubscriptionLimitReached,
    RefusalCode::WorkflowListedTwice,
];

/// The three answers of a run that is not there.
pub(super) const ABSENT_RUN_CODES: [RefusalCode; 3] = [
    RefusalCode::RunNotFound,
    RefusalCode::RunDroppedByRetention,
    RefusalCode::RunNotFoundMayStillCommit,
];

/// The refusals of a read or a wait of one run by its ref: the run is absent,
/// it is a run of another definition, the name of the expected definition is
/// no name (`NAME_INVALID`, the one `InvalidCall` code of the request), or the
/// database could not serve the call.
pub(super) const READ_REFUSAL_CODES: [RefusalCode; 3 + 1 + 1 + 15 + 72] = join_codes(&[
    &ABSENT_RUN_CODES as &[RefusalCode],
    &[RefusalCode::RunOfAnotherDefinition] as &[RefusalCode],
    &[RefusalCode::NameInvalid] as &[RefusalCode],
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
            &[$(&$part as &[$crate::refusal::RefusalCode]),+],
        )
    };
}
pub(super) use refusal_set;
