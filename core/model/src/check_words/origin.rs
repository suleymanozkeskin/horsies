//! Who produces each check problem code: the static rules of the core, the
//! checks of a client, or the live check of the core.
//!
//! Every code has exactly one origin. [`CheckProblemCode::origin`] is an
//! exhaustive match, so a new code fails to compile until it has one.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::check_words::problem_code::CheckProblemCode;

/// Who produces a check problem code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CheckOrigin {
    /// The static rules of the core, over the definitions and the config.
    CoreStatic,
    /// A check needs the language runtime of a client; the client
    /// passes its problems to the core.
    Client,
    /// The live check of the core, against the database.
    Live,
}

/// The kind of place that a check problem of a code points to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LocationKind {
    /// The site of a declared definition: a decorator, `define*` call, macro item or constructor call.
    Definition,
    /// The node-making call in a graph builder.
    Node,
    /// A line inside a durable body, a graph builder or a `record` function.
    Body,
    /// The constructor call of a configuration part.
    Configuration,
    /// The call that builds the definitions list.
    DefinitionsList,
    /// The line that raised during the import of an app module.
    Import,
    /// A setting of the database server.
    ServerSetting,
    /// A fact of live workers or runs.
    RuntimeState,
    /// A definition that this build no longer declares.
    RemovedFromThisBuild,
    /// A setting of the build.
    BuildSetting,
}

impl CheckProblemCode {
    /// The kind of place that a problem of this code points to. Pure.
    #[expect(
        clippy::too_many_lines,
        reason = "one arm for each code of the closed catalog"
    )]
    pub const fn location_kind(self) -> LocationKind {
        use CheckProblemCode as C;
        use LocationKind as K;
        match self {
            C::NodeIdRepeated
            | C::NodeIdInvalid
            | C::NodeInputTypeMismatch
            | C::NodeInputNotADependency
            | C::NodeValueNotRequiredByWaitsFor
            | C::QuorumAboveDependencyCount
            | C::QuorumNotAboveZero
            | C::GraphJoinTreeTooDeep
            | C::GraphJoinTreeTooLarge
            | C::SinkNodeNotInEndJoin
            | C::OutputNodeNotRequiredByEndJoin
            | C::EndedNodeRequiredByEndJoin
            | C::GraphSignalWaitOfEndRequest
            | C::SignalMatchKeyMissing
            | C::SignalMatchKeyNotTaken
            | C::SignalMatchKeySizeOutOfRange
            | C::SleepLongerThanDeadline
            | C::NodeDefinitionNotInDefinitions
            | C::NodeDefinitionNotInCandidates
            | C::NodeQueueNotInDefinitions
            | C::GraphNestsItselfWithoutWaitsFor
            | C::RunLimitKeyIsNodeReference
            | C::NodeInputTooLarge
            | C::GraphJoinWithoutMembers
            | C::GraphJoinMemberRepeated
            | C::OutputNodeHasNoValue
            | C::NodeValueOfNodeWithoutValue => K::Node,
            C::NodeValueUsedOutsideInput
            | C::NodeOfAnotherBuilder
            | C::GraphBuilderReadsClock
            | C::GraphBuilderRaisedOnCheckInput
            | C::DurableBodyReadsClock
            | C::DurableBodyReadsRandomness
            | C::DurableBodyCallsNetwork
            | C::DurableBodyCallsDatabase
            | C::DurableBodyReadsEnvironment
            | C::DurableBodyReadsFile
            | C::DurableBodyUnorderedIteration
            | C::DurableBodyConcurrencyPrimitive
            | C::DurableBodySwallowsSuspend
            | C::InlineStepOfLimitedTask
            | C::StepCallNotInDefinitions
            | C::InlineStepIsolationRefused
            | C::ObservedRunNotInDefinitions
            | C::SentRunNotInDefinitions
            | C::RecordFunctionCallsEngine
            | C::RecordFunctionDoesIo
            | C::PatchNotDeclared
            | C::NewSegmentOfAnotherWorkflow
            | C::InlineStepTaskPublishesValue
            | C::OutcomeDiscardedWithoutIgnore
            | C::WaitTargetsNotDeclared
            | C::WaitTargetNotNamed
            | C::StopRequestNotRead
            | C::WaitMemberNameRepeated
            | C::WaitMemberNameNotLiteral
            | C::WaitMemberNameEmpty
            | C::WaitMemberNameNotIdentifier
            | C::WaitMemberCountAboveMaximum
            | C::WaitMemberListNotLiteral => K::Body,
            C::GraphTooManyNodes
            | C::GraphTooLarge
            | C::RunLimitKeyOfAnotherInput
            | C::RunLimitKeyFieldNotTextOrInteger
            | C::RunLimitWaitCycle
            | C::LimitedWorkflowWithoutDeadline
            | C::SignalNameReserved
            | C::ErrorCodeTextInvalid
            | C::ErrorCodeRepeated
            | C::ErrorCodeReserved
            | C::ErrorDataMemberReserved
            | C::TypeCannotCrossWire
            | C::RetryCodeNotDeclaredByTask
            | C::RetryCodeNamedTwice
            | C::RetryOnUnhandledMaybeOutcome
            | C::ValueOutOfBound
            | C::DurationNotWholeMicroseconds
            | C::NameInvalid
            | C::EndHookTargetNotQueuedTask
            | C::ScheduleTargetNotQueuedTask
            | C::TaskNameRepeated
            | C::QueueNameRepeated
            | C::SignalNameRepeated
            | C::SignalBufferLimitConflict
            | C::SignalMatchKeyRuleConflict
            | C::PublishedValueNameRepeated
            | C::RunLimitNameRepeated
            | C::ScheduleNameRepeated
            | C::WorkflowNameRepeated
            | C::WorkflowFormMismatch
            | C::ScheduleInputDoesNotFit
            | C::EndHookInputTypeMismatch
            | C::EndHookCountAboveMaximum
            | C::SignalNotDeclared
            | C::PublishedValueNotDeclared
            | C::ExecutionModeNotSupportedByClient
            | C::ChildNestingCannotEnd
            | C::RunLimitScopeInvalid
            | C::DurationNotAboveZero
            | C::ExecutionModeBodyKindMismatch
            | C::CertainCrashRetryWithoutLossCodes
            | C::RetryPolicyHasNoCodes
            | C::DefinitionNotListed
            | C::ImplementationNotListed
            | C::BlockingDurableBodyNeedsPanicUnwind
            | C::InlineStepTimeoutNotBelowWakeUpTimeLimit
            | C::EndHookCycle
            | C::RunLimitKeyOnEndHookTarget
            | C::ScheduleInputTooLarge
            | C::VersionDefinitionConflict
            | C::WorkflowFormConflict
            | C::StoredOutcomeTypeChanged
            | C::BuilderWithPendingChildChanged
            | C::WorkersDisagreeOnTaskMode
            | C::WorkersDisagreeOnTaskQueueOrOptions
            | C::WorkersDisagreeOnSchedules
            | C::RunLimitDefinitionConflict
            | C::RunLimitLiveMaxOpenDiffersFromInitial
            | C::SignalMatchKeyRuleChanged
            | C::TaskRunLimitConflict
            | C::ScheduleNameOwnedByData
            | C::ScheduleNameOwnedByOtherSet
            | C::ScheduleStoredInputDoesNotFit
            | C::BodySourceNotAvailable
            | C::BodyScanBoundReached
            | C::GraphCheckInputDoesNotEncode
            | C::DeclaredErrorIsFinal
            | C::CancelGraceOnBlockingSharedTask
            | C::OnStopRequestOnSharedTask
            | C::TimeZoneUnknown
            | C::CronExpressionMalformed
            | C::DurationNotWholeSeconds
            | C::RetryWaitCountMismatch
            | C::ScheduleOptionNotForTarget
            | C::TextNotUtf8
            | C::RecordUnionMembersOverlap
            | C::UnionMembersShareJsonForm
            | C::ScheduleLimitKeyInvalid => K::Definition,
            C::DatabaseUrlMalformed
            | C::PoolerSessionUrlEqualsDatabaseUrl
            | C::WorkflowPolicyMissing
            | C::WorkerHasNoChildProcesses
            | C::WorkerServesNoQueue
            | C::WakeUpSliceAndLingerNotBelowTimeLimit
            | C::SelfStopNotAboveBeatInterval
            | C::ClusterCapWithPrefetch
            | C::AppDatabaseOutboxMissing
            | C::AppDatabaseOutboxSchemaOld
            | C::AppDatabaseOutboxOfAnotherInstallation
            | C::ConnectionsAboveServerLimit
            | C::WorkersDisagreeOnClusterSettings
            | C::SharedLockTableSmallForBatches
            | C::ValueCodecCannotDecode
            | C::AppDatabaseIsEngineDatabase
            | C::AppDatabaseUnreadable
            | C::DatabaseServerIdentityNotVerified
            | C::WorkerHasNoSeatForTaskMode
            | C::WorkerHasNoDatabaseStepConnections
            | C::WorkerHasNoScheduler
            | C::AppDatabaseNameRepeated
            | C::ConfigKeyUnknown
            | C::NameTextInvalid
            | C::DurationNotWholeDays => K::Configuration,
            C::DefinitionReferencedNotListed
            | C::DefinitionListAboveMaximum
            | C::WorkflowVersionListedTwice
            | C::EndHookTargetMaximumReached => K::DefinitionsList,
            C::AppImportRaised => K::Import,
            C::IdleTransactionTimeoutNotBelowWakeUpTimeLimit
            | C::SynchronousReplicationOff
            | C::StatementTimeoutOff
            | C::PooledSessionLacksPlannerSettings
            | C::ServerDefaultIsolationNotReadCommitted
            | C::ValueCompressionWithoutLz4
            | C::IdleTransactionTimeoutOff
            | C::ServerConnectionLimitUnreadable => K::ServerSetting,
            C::WaitingWorkOnUnservedRoute
            | C::ChildProcessExitNotSeen
            | C::AppDatabaseRelayWithoutListen
            | C::TaskRunsWithoutLiveWorker
            | C::TaskRunsAlone
            | C::HeldCallsRefused => K::RuntimeState,
            C::VersionWithOpenRunsRemoved
            | C::AwaitedSignalRemoved
            | C::ReferencedTaskRemoved
            | C::GraphBuilderRemovedWithUnbuiltRuns => K::RemovedFromThisBuild,
            C::PanicStrategyIsAbort => K::BuildSetting,
        }
    }

    /// The origin of this code. Pure.
    #[expect(
        clippy::too_many_lines,
        reason = "one arm for each code of the closed catalog"
    )]
    pub const fn origin(self) -> CheckOrigin {
        match self {
            CheckProblemCode::NodeIdRepeated => CheckOrigin::CoreStatic,
            CheckProblemCode::NodeIdInvalid => CheckOrigin::CoreStatic,
            CheckProblemCode::NodeInputNotADependency => CheckOrigin::CoreStatic,
            CheckProblemCode::QuorumAboveDependencyCount => CheckOrigin::CoreStatic,
            CheckProblemCode::GraphTooManyNodes => CheckOrigin::CoreStatic,
            CheckProblemCode::GraphTooLarge => CheckOrigin::CoreStatic,
            CheckProblemCode::GraphJoinTreeTooDeep => CheckOrigin::CoreStatic,
            CheckProblemCode::GraphJoinTreeTooLarge => CheckOrigin::CoreStatic,
            CheckProblemCode::SinkNodeNotInEndJoin => CheckOrigin::CoreStatic,
            CheckProblemCode::OutputNodeNotRequiredByEndJoin => CheckOrigin::CoreStatic,
            CheckProblemCode::RunLimitWaitCycle => CheckOrigin::CoreStatic,
            CheckProblemCode::LimitedWorkflowWithoutDeadline => CheckOrigin::CoreStatic,
            CheckProblemCode::SignalNameReserved => CheckOrigin::CoreStatic,
            CheckProblemCode::GraphSignalWaitOfEndRequest => CheckOrigin::CoreStatic,
            CheckProblemCode::SignalMatchKeyMissing => CheckOrigin::CoreStatic,
            CheckProblemCode::SignalMatchKeyNotTaken => CheckOrigin::CoreStatic,
            CheckProblemCode::SignalMatchKeySizeOutOfRange => CheckOrigin::CoreStatic,
            CheckProblemCode::ErrorCodeTextInvalid => CheckOrigin::CoreStatic,
            CheckProblemCode::ErrorCodeRepeated => CheckOrigin::CoreStatic,
            CheckProblemCode::ErrorCodeReserved => CheckOrigin::CoreStatic,
            CheckProblemCode::RetryCodeNotDeclaredByTask => CheckOrigin::CoreStatic,
            CheckProblemCode::RetryCodeNamedTwice => CheckOrigin::CoreStatic,
            CheckProblemCode::RetryOnUnhandledMaybeOutcome => CheckOrigin::CoreStatic,
            CheckProblemCode::ValueOutOfBound => CheckOrigin::CoreStatic,
            CheckProblemCode::NameInvalid => CheckOrigin::CoreStatic,
            CheckProblemCode::DefinitionReferencedNotListed => CheckOrigin::CoreStatic,
            CheckProblemCode::DefinitionListAboveMaximum => CheckOrigin::CoreStatic,
            CheckProblemCode::DatabaseUrlMalformed => CheckOrigin::CoreStatic,
            CheckProblemCode::WorkflowPolicyMissing => CheckOrigin::CoreStatic,
            CheckProblemCode::WorkerHasNoChildProcesses => CheckOrigin::CoreStatic,
            CheckProblemCode::WakeUpSliceAndLingerNotBelowTimeLimit => CheckOrigin::CoreStatic,
            CheckProblemCode::SelfStopNotAboveBeatInterval => CheckOrigin::CoreStatic,
            CheckProblemCode::ClusterCapWithPrefetch => CheckOrigin::CoreStatic,
            CheckProblemCode::TaskNameRepeated => CheckOrigin::CoreStatic,
            CheckProblemCode::WorkflowVersionListedTwice => CheckOrigin::CoreStatic,
            CheckProblemCode::QueueNameRepeated => CheckOrigin::CoreStatic,
            CheckProblemCode::SignalNameRepeated => CheckOrigin::CoreStatic,
            CheckProblemCode::PublishedValueNameRepeated => CheckOrigin::CoreStatic,
            CheckProblemCode::RunLimitNameRepeated => CheckOrigin::CoreStatic,
            CheckProblemCode::ScheduleNameRepeated => CheckOrigin::CoreStatic,
            CheckProblemCode::ScheduleInputTooLarge => CheckOrigin::CoreStatic,
            CheckProblemCode::EndHookCountAboveMaximum => CheckOrigin::CoreStatic,
            CheckProblemCode::SignalNotDeclared => CheckOrigin::CoreStatic,
            CheckProblemCode::PublishedValueNotDeclared => CheckOrigin::CoreStatic,
            CheckProblemCode::SleepLongerThanDeadline => CheckOrigin::CoreStatic,
            CheckProblemCode::ExecutionModeNotSupportedByClient => CheckOrigin::CoreStatic,
            CheckProblemCode::NodeDefinitionNotInDefinitions => CheckOrigin::CoreStatic,
            CheckProblemCode::NodeDefinitionNotInCandidates => CheckOrigin::CoreStatic,
            CheckProblemCode::NodeQueueNotInDefinitions => CheckOrigin::CoreStatic,
            CheckProblemCode::GraphNestsItselfWithoutWaitsFor => CheckOrigin::CoreStatic,
            CheckProblemCode::ChildNestingCannotEnd => CheckOrigin::Client,
            CheckProblemCode::RunLimitScopeInvalid => CheckOrigin::CoreStatic,
            CheckProblemCode::RunLimitKeyIsNodeReference => CheckOrigin::CoreStatic,
            CheckProblemCode::NodeInputTooLarge => CheckOrigin::CoreStatic,
            CheckProblemCode::DurationNotAboveZero => CheckOrigin::CoreStatic,
            CheckProblemCode::ExecutionModeBodyKindMismatch => CheckOrigin::CoreStatic,
            CheckProblemCode::CertainCrashRetryWithoutLossCodes => CheckOrigin::CoreStatic,
            CheckProblemCode::DefinitionNotListed => CheckOrigin::CoreStatic,
            CheckProblemCode::ImplementationNotListed => CheckOrigin::CoreStatic,
            CheckProblemCode::InlineStepTimeoutNotBelowWakeUpTimeLimit => CheckOrigin::CoreStatic,
            CheckProblemCode::InlineStepOfLimitedTask => CheckOrigin::CoreStatic,
            CheckProblemCode::RetryPolicyHasNoCodes => CheckOrigin::CoreStatic,
            CheckProblemCode::SignalBufferLimitConflict => CheckOrigin::CoreStatic,
            CheckProblemCode::SignalMatchKeyRuleConflict => CheckOrigin::CoreStatic,
            CheckProblemCode::StepCallNotInDefinitions => CheckOrigin::CoreStatic,
            CheckProblemCode::InlineStepIsolationRefused => CheckOrigin::CoreStatic,
            CheckProblemCode::ObservedRunNotInDefinitions => CheckOrigin::CoreStatic,
            CheckProblemCode::SentRunNotInDefinitions => CheckOrigin::CoreStatic,
            CheckProblemCode::EndHookCycle => CheckOrigin::CoreStatic,
            CheckProblemCode::RunLimitKeyOnEndHookTarget => CheckOrigin::CoreStatic,
            CheckProblemCode::InlineStepTaskPublishesValue => CheckOrigin::CoreStatic,
            CheckProblemCode::NodeValueUsedOutsideInput => CheckOrigin::Client,
            CheckProblemCode::NodeOfAnotherBuilder => CheckOrigin::Client,
            CheckProblemCode::GraphBuilderReadsClock => CheckOrigin::Client,
            CheckProblemCode::GraphBuilderRaisedOnCheckInput => CheckOrigin::Client,
            CheckProblemCode::GraphCheckInputDoesNotEncode => CheckOrigin::Client,
            CheckProblemCode::NodeInputTypeMismatch => CheckOrigin::Client,
            CheckProblemCode::TypeCannotCrossWire => CheckOrigin::Client,
            CheckProblemCode::RunLimitKeyOfAnotherInput => CheckOrigin::Client,
            CheckProblemCode::RunLimitKeyFieldNotTextOrInteger => CheckOrigin::Client,
            CheckProblemCode::ScheduleInputDoesNotFit => CheckOrigin::Client,
            CheckProblemCode::EndHookInputTypeMismatch => CheckOrigin::Client,
            CheckProblemCode::DurableBodyReadsClock => CheckOrigin::Client,
            CheckProblemCode::DurableBodyReadsRandomness => CheckOrigin::Client,
            CheckProblemCode::DurableBodyCallsNetwork => CheckOrigin::Client,
            CheckProblemCode::DurableBodyCallsDatabase => CheckOrigin::Client,
            CheckProblemCode::DurableBodyReadsEnvironment => CheckOrigin::Client,
            CheckProblemCode::DurableBodyReadsFile => CheckOrigin::Client,
            CheckProblemCode::DurableBodyUnorderedIteration => CheckOrigin::Client,
            CheckProblemCode::DurableBodyConcurrencyPrimitive => CheckOrigin::Client,
            CheckProblemCode::BodySourceNotAvailable => CheckOrigin::Client,
            CheckProblemCode::BodyScanBoundReached => CheckOrigin::Client,
            CheckProblemCode::DurableBodySwallowsSuspend => CheckOrigin::Client,
            CheckProblemCode::RecordFunctionCallsEngine => CheckOrigin::Client,
            CheckProblemCode::RecordFunctionDoesIo => CheckOrigin::Client,
            CheckProblemCode::BlockingDurableBodyNeedsPanicUnwind => CheckOrigin::Client,
            CheckProblemCode::PanicStrategyIsAbort => CheckOrigin::Client,
            CheckProblemCode::PatchNotDeclared => CheckOrigin::Client,
            CheckProblemCode::NewSegmentOfAnotherWorkflow => CheckOrigin::Client,
            CheckProblemCode::AppImportRaised => CheckOrigin::Client,
            CheckProblemCode::VersionWithOpenRunsRemoved => CheckOrigin::Live,
            CheckProblemCode::AwaitedSignalRemoved => CheckOrigin::Live,
            CheckProblemCode::SignalMatchKeyRuleChanged => CheckOrigin::Live,
            CheckProblemCode::ReferencedTaskRemoved => CheckOrigin::Live,
            CheckProblemCode::BuilderWithPendingChildChanged => CheckOrigin::Live,
            CheckProblemCode::StoredOutcomeTypeChanged => CheckOrigin::Live,
            CheckProblemCode::AppDatabaseOutboxMissing => CheckOrigin::Live,
            CheckProblemCode::AppDatabaseOutboxSchemaOld => CheckOrigin::Live,
            CheckProblemCode::AppDatabaseOutboxOfAnotherInstallation => CheckOrigin::Live,
            CheckProblemCode::ConnectionsAboveServerLimit => CheckOrigin::Live,
            CheckProblemCode::WorkersDisagreeOnTaskMode => CheckOrigin::Live,
            CheckProblemCode::WorkersDisagreeOnTaskQueueOrOptions => CheckOrigin::Live,
            CheckProblemCode::WaitingWorkOnUnservedRoute => CheckOrigin::Live,
            CheckProblemCode::WorkersDisagreeOnClusterSettings => CheckOrigin::Live,
            CheckProblemCode::WorkersDisagreeOnSchedules => CheckOrigin::Live,
            CheckProblemCode::RunLimitDefinitionConflict => CheckOrigin::Live,
            CheckProblemCode::RunLimitLiveMaxOpenDiffersFromInitial => CheckOrigin::Live,
            CheckProblemCode::TaskRunLimitConflict => CheckOrigin::Live,
            CheckProblemCode::ScheduleNameOwnedByData => CheckOrigin::Live,
            CheckProblemCode::ScheduleNameOwnedByOtherSet => CheckOrigin::Live,
            CheckProblemCode::VersionDefinitionConflict => CheckOrigin::Live,
            CheckProblemCode::WorkflowFormConflict => CheckOrigin::Live,
            CheckProblemCode::EndHookTargetMaximumReached => CheckOrigin::Live,
            CheckProblemCode::ChildProcessExitNotSeen => CheckOrigin::Live,
            CheckProblemCode::SynchronousReplicationOff => CheckOrigin::Live,
            CheckProblemCode::StatementTimeoutOff => CheckOrigin::Live,
            CheckProblemCode::PooledSessionLacksPlannerSettings => CheckOrigin::Live,
            CheckProblemCode::DatabaseServerIdentityNotVerified => CheckOrigin::Live,
            CheckProblemCode::ServerDefaultIsolationNotReadCommitted => CheckOrigin::Live,
            CheckProblemCode::ValueCompressionWithoutLz4 => CheckOrigin::Live,
            CheckProblemCode::IdleTransactionTimeoutOff => CheckOrigin::Live,
            CheckProblemCode::IdleTransactionTimeoutNotBelowWakeUpTimeLimit => CheckOrigin::Live,
            CheckProblemCode::SharedLockTableSmallForBatches => CheckOrigin::Live,
            CheckProblemCode::ValueCodecCannotDecode => CheckOrigin::Live,
            CheckProblemCode::TaskRunsWithoutLiveWorker => CheckOrigin::Live,
            CheckProblemCode::TaskRunsAlone => CheckOrigin::Live,
            CheckProblemCode::HeldCallsRefused => CheckOrigin::Live,
            CheckProblemCode::ScheduleStoredInputDoesNotFit => CheckOrigin::Live,
            CheckProblemCode::GraphBuilderRemovedWithUnbuiltRuns => CheckOrigin::Live,
            CheckProblemCode::AppDatabaseIsEngineDatabase => CheckOrigin::Live,
            CheckProblemCode::AppDatabaseUnreadable => CheckOrigin::Live,
            CheckProblemCode::AppDatabaseRelayWithoutListen => CheckOrigin::Live,
            CheckProblemCode::ServerConnectionLimitUnreadable => CheckOrigin::Live,
            CheckProblemCode::OutcomeDiscardedWithoutIgnore => CheckOrigin::Client,
            CheckProblemCode::DeclaredErrorIsFinal => CheckOrigin::Client,
            CheckProblemCode::CancelGraceOnBlockingSharedTask => CheckOrigin::CoreStatic,
            CheckProblemCode::RetryWaitCountMismatch => CheckOrigin::CoreStatic,
            CheckProblemCode::DurationNotWholeDays => CheckOrigin::CoreStatic,
            CheckProblemCode::ScheduleOptionNotForTarget => CheckOrigin::Client,
            CheckProblemCode::TextNotUtf8 => CheckOrigin::Client,
            CheckProblemCode::AppDatabaseNameRepeated => CheckOrigin::CoreStatic,
            CheckProblemCode::ConfigKeyUnknown => CheckOrigin::Client,
            CheckProblemCode::WorkerHasNoSeatForTaskMode => CheckOrigin::CoreStatic,
            CheckProblemCode::WorkerHasNoDatabaseStepConnections => CheckOrigin::CoreStatic,
            CheckProblemCode::WorkerHasNoScheduler => CheckOrigin::CoreStatic,
            CheckProblemCode::TimeZoneUnknown => CheckOrigin::CoreStatic,
            CheckProblemCode::CronExpressionMalformed => CheckOrigin::CoreStatic,
            CheckProblemCode::DurationNotWholeSeconds => CheckOrigin::CoreStatic,
            CheckProblemCode::GraphJoinWithoutMembers => CheckOrigin::CoreStatic,
            CheckProblemCode::GraphJoinMemberRepeated => CheckOrigin::CoreStatic,
            CheckProblemCode::OutputNodeHasNoValue => CheckOrigin::CoreStatic,
            CheckProblemCode::NodeValueOfNodeWithoutValue => CheckOrigin::CoreStatic,
            CheckProblemCode::ScheduleLimitKeyInvalid => CheckOrigin::CoreStatic,
            CheckProblemCode::NodeValueNotRequiredByWaitsFor => CheckOrigin::CoreStatic,
            CheckProblemCode::QuorumNotAboveZero => CheckOrigin::CoreStatic,
            CheckProblemCode::PoolerSessionUrlEqualsDatabaseUrl => CheckOrigin::CoreStatic,
            CheckProblemCode::DurationNotWholeMicroseconds => CheckOrigin::CoreStatic,
            CheckProblemCode::WorkerServesNoQueue => CheckOrigin::CoreStatic,
            CheckProblemCode::EndHookTargetNotQueuedTask => CheckOrigin::CoreStatic,
            CheckProblemCode::ScheduleTargetNotQueuedTask => CheckOrigin::CoreStatic,
            CheckProblemCode::WorkflowNameRepeated => CheckOrigin::CoreStatic,
            CheckProblemCode::WorkflowFormMismatch => CheckOrigin::CoreStatic,
            CheckProblemCode::RecordUnionMembersOverlap => CheckOrigin::Client,
            CheckProblemCode::UnionMembersShareJsonForm => CheckOrigin::Client,
            CheckProblemCode::WaitTargetsNotDeclared => CheckOrigin::Client,
            CheckProblemCode::OnStopRequestOnSharedTask => CheckOrigin::CoreStatic,
            CheckProblemCode::NameTextInvalid => CheckOrigin::CoreStatic,
            CheckProblemCode::ErrorDataMemberReserved => CheckOrigin::Client,
            CheckProblemCode::EndedNodeRequiredByEndJoin => CheckOrigin::CoreStatic,
            CheckProblemCode::WaitTargetNotNamed => CheckOrigin::Client,
            CheckProblemCode::StopRequestNotRead => CheckOrigin::Client,
            CheckProblemCode::WaitMemberNameRepeated => CheckOrigin::Client,
            CheckProblemCode::WaitMemberNameNotLiteral => CheckOrigin::Client,
            CheckProblemCode::WaitMemberNameEmpty => CheckOrigin::Client,
            CheckProblemCode::WaitMemberNameNotIdentifier => CheckOrigin::Client,
            CheckProblemCode::WaitMemberCountAboveMaximum => CheckOrigin::Client,
            CheckProblemCode::WaitMemberListNotLiteral => CheckOrigin::Client,
        }
    }
}
