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

use crate::refusal::RefusalCode;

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
];

/// The codes of the class `DeployError`.
pub(super) const DEPLOY_CODES: &[RefusalCode] = &[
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
    RefusalCode::CallerTransactionNotOpen,
    RefusalCode::NotAFireTimeOfPattern,
    RefusalCode::WorkerConfigMissing,
    RefusalCode::TestDatabaseIsProduction,
    RefusalCode::TestDatabaseInUse,
    RefusalCode::FeedStartPositionOutOfRange,
    RefusalCode::DurationOverMaximum,
    RefusalCode::TimeZonePresent,
    RefusalCode::TextOfAnotherList,
    RefusalCode::StepOfAnotherDefinition,
    RefusalCode::NodeIdOnDurableFunctionRun,
    RefusalCode::NoNodeNamed,
    RefusalCode::GraphBuildRefused,
    RefusalCode::AppDatabaseNotInConfig,
    RefusalCode::CursorOfAnotherList,
    RefusalCode::KeyRepeatedInBatch,
    RefusalCode::BatchItemOfAnotherDefinition,
    RefusalCode::CallOfAnotherDatabase,
    RefusalCode::RunLimitHasNoKeyField,
    RefusalCode::RunLimitNotKeyedByCreatingRun,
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

const WRITE_OUTPUT_PARTS: &[&[RefusalCode]] = &[
    &[
        RefusalCode::AttemptLostClaim,
        RefusalCode::OutputAfterLimit,
        RefusalCode::OutcomeUnknownCallAgain,
    ],
    TRANSIENT_CODES,
    DEPLOY_CODES,
    INVALID_CALL_CODES,
];
const WRITE_OUTPUT_ARRAY: [RefusalCode; total(WRITE_OUTPUT_PARTS)] = joined(WRITE_OUTPUT_PARTS);

/// The refusals of `attempt.output.write`: `AttemptLostClaim`,
/// `OutputAfterLimit`, `OutcomeUnknownCallAgain`, `InvalidCall`,
/// `DeployError`, `TransientError`.
pub(super) const WRITE_OUTPUT_REFUSALS: &[RefusalCode] = &WRITE_OUTPUT_ARRAY;

const PUBLISH_PARTS: &[&[RefusalCode]] = &[
    &[
        RefusalCode::AttemptLostClaim,
        RefusalCode::OutcomeUnknownCallAgain,
    ],
    TRANSIENT_CODES,
    DEPLOY_CODES,
    INVALID_CALL_CODES,
];
const PUBLISH_ARRAY: [RefusalCode; total(PUBLISH_PARTS)] = joined(PUBLISH_PARTS);

/// The refusals of `attempt.publish`: `AttemptLostClaim`,
/// `OutcomeUnknownCallAgain`, `InvalidCall`, `DeployError`, `TransientError`.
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
