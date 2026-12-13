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

use crate::check::problem_code::CheckProblemCode;

/// Who produces a check problem code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CheckOrigin {
    /// The static rules of the core, over the definitions and the config.
    CoreStatic,
    /// A check that needs the language runtime of a client; the client
    /// passes its problems to the core.
    Client,
    /// The live check of the core, against the database.
    Live,
}

impl CheckProblemCode {
    /// The origin of this code. Pure.
    #[expect(
        clippy::too_many_lines,
        reason = "one arm for each of the 125 codes of the closed catalog"
    )]
    pub const fn origin(self) -> CheckOrigin {
        match self {
            CheckProblemCode::NodeIdRepeated => CheckOrigin::CoreStatic,
            CheckProblemCode::NodeIdInvalid => CheckOrigin::CoreStatic,
            CheckProblemCode::NodeInputNotADependency => CheckOrigin::CoreStatic,
            CheckProblemCode::QuorumAboveDependencyCount => CheckOrigin::CoreStatic,
            CheckProblemCode::GraphTooManyNodes => CheckOrigin::CoreStatic,
            CheckProblemCode::SinkNodeNotInEndJoin => CheckOrigin::CoreStatic,
            CheckProblemCode::OutputNodeNotRequiredByEndJoin => CheckOrigin::CoreStatic,
            CheckProblemCode::RunLimitWaitCycle => CheckOrigin::CoreStatic,
            CheckProblemCode::LimitedWorkflowWithoutDeadline => CheckOrigin::CoreStatic,
            CheckProblemCode::SignalNameReserved => CheckOrigin::CoreStatic,
            CheckProblemCode::SignalReplyOnGraph => CheckOrigin::Client,
            CheckProblemCode::GraphSignalWaitOfEndRequest => CheckOrigin::CoreStatic,
            CheckProblemCode::ErrorCodeTextInvalid => CheckOrigin::CoreStatic,
            CheckProblemCode::ErrorCodeRepeated => CheckOrigin::CoreStatic,
            CheckProblemCode::ErrorCodeReserved => CheckOrigin::CoreStatic,
            CheckProblemCode::RetryCodeNotDeclaredByTask => CheckOrigin::CoreStatic,
            CheckProblemCode::RetryCodeNamedTwice => CheckOrigin::CoreStatic,
            CheckProblemCode::ValueOutOfBound => CheckOrigin::CoreStatic,
            CheckProblemCode::NameInvalid => CheckOrigin::CoreStatic,
            CheckProblemCode::DefinitionReferencedNotListed => CheckOrigin::CoreStatic,
            CheckProblemCode::DefinitionListAboveMaximum => CheckOrigin::CoreStatic,
            CheckProblemCode::DatabaseUrlMalformed => CheckOrigin::CoreStatic,
            CheckProblemCode::WorkflowPolicyMissing => CheckOrigin::CoreStatic,
            CheckProblemCode::WorkerHasNoChildProcesses => CheckOrigin::CoreStatic,
            CheckProblemCode::WakeUpSliceAndLingerNotBelowTimeLimit => CheckOrigin::CoreStatic,
            CheckProblemCode::SelfStopNotAboveBeatInterval => CheckOrigin::CoreStatic,
            // No rule produces it: the definitions of an app are shared by
            // processes that run no scheduler, so a scheduler that is not
            // configured is never a problem of the definitions or the config.
            CheckProblemCode::SchedulerConfigMissing => CheckOrigin::CoreStatic,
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
            CheckProblemCode::DatabaseStepConnectionsAbovePoolSize => CheckOrigin::CoreStatic,
            CheckProblemCode::WorkerProfileNameRepeated => CheckOrigin::Client,
            CheckProblemCode::StepCallNotInDefinitions => CheckOrigin::CoreStatic,
            CheckProblemCode::InlineStepIsolationRefused => CheckOrigin::CoreStatic,
            CheckProblemCode::ObservedRunNotInDefinitions => CheckOrigin::CoreStatic,
            CheckProblemCode::SentRunNotInDefinitions => CheckOrigin::CoreStatic,
            CheckProblemCode::EndHookCycle => CheckOrigin::CoreStatic,
            CheckProblemCode::RunLimitKeyOnEndHookTarget => CheckOrigin::CoreStatic,
            CheckProblemCode::InlineStepTaskPublishesValue => CheckOrigin::CoreStatic,
            CheckProblemCode::SignalPayloadIsEndRequest => CheckOrigin::Client,
            CheckProblemCode::NodeInputTypeMismatch => CheckOrigin::Client,
            CheckProblemCode::NodeValueUsedOutsideInput => CheckOrigin::Client,
            CheckProblemCode::NodeOfAnotherBuilder => CheckOrigin::Client,
            CheckProblemCode::GraphBuilderReadsClock => CheckOrigin::Client,
            CheckProblemCode::GraphBuilderRaisedOnCheckInput => CheckOrigin::Client,
            CheckProblemCode::BuilderBranchNotRunByCheckInputs => CheckOrigin::Client,
            CheckProblemCode::TypeCannotCrossWire => CheckOrigin::Client,
            CheckProblemCode::RunLimitKeyOfAnotherInput => CheckOrigin::Client,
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
            CheckProblemCode::DurableBodySwallowsSuspend => CheckOrigin::Client,
            CheckProblemCode::RecordFunctionCallsHorsies => CheckOrigin::Client,
            CheckProblemCode::RecordFunctionDoesIo => CheckOrigin::Client,
            CheckProblemCode::AppCallInsideWorkerChildProcess => CheckOrigin::Client,
            CheckProblemCode::BlockingDurableBodyNeedsPanicUnwind => CheckOrigin::Client,
            CheckProblemCode::PatchNotDeclared => CheckOrigin::Client,
            CheckProblemCode::NewSegmentOfAnotherWorkflow => CheckOrigin::Client,
            CheckProblemCode::AppImportRaised => CheckOrigin::Client,
            CheckProblemCode::VersionWithOpenRunsRemoved => CheckOrigin::Live,
            CheckProblemCode::AwaitedSignalRemoved => CheckOrigin::Live,
            CheckProblemCode::ReferencedTaskRemoved => CheckOrigin::Live,
            CheckProblemCode::BuilderWithPendingChildChanged => CheckOrigin::Live,
            CheckProblemCode::StoredOutcomeTypeChanged => CheckOrigin::Live,
            CheckProblemCode::AppDatabaseOutboxMissing => CheckOrigin::Live,
            CheckProblemCode::AppDatabaseOutboxSchemaOld => CheckOrigin::Live,
            CheckProblemCode::ConnectionsAboveServerLimit => CheckOrigin::Live,
            CheckProblemCode::WorkersDisagreeOnTaskMode => CheckOrigin::Live,
            CheckProblemCode::WorkersDisagreeOnTaskQueueOrOptions => CheckOrigin::Live,
            CheckProblemCode::WaitingWorkOnUnservedRoute => CheckOrigin::Live,
            CheckProblemCode::WorkersDisagreeOnClusterSettings => CheckOrigin::Live,
            CheckProblemCode::RunLimitDefinitionConflict => CheckOrigin::Live,
            CheckProblemCode::RunLimitLiveMaxOpenDiffersFromInitial => CheckOrigin::Live,
            CheckProblemCode::TaskRunLimitConflict => CheckOrigin::Live,
            CheckProblemCode::ScheduleNameOwnedByData => CheckOrigin::Live,
            CheckProblemCode::VersionDefinitionConflict => CheckOrigin::Live,
            CheckProblemCode::EndHookTargetMaximumReached => CheckOrigin::Live,
            CheckProblemCode::ChildProcessExitNotSeen => CheckOrigin::Live,
            CheckProblemCode::SynchronousReplicationOff => CheckOrigin::Live,
            CheckProblemCode::IdleTransactionTimeoutOff => CheckOrigin::Live,
            CheckProblemCode::IdleTransactionTimeoutNotBelowWakeUpTimeLimit => CheckOrigin::Live,
            CheckProblemCode::SharedLockTableSmallForBatches => CheckOrigin::Live,
            CheckProblemCode::ValueCodecCannotDecode => CheckOrigin::Live,
            CheckProblemCode::TaskRunsWithoutLiveWorker => CheckOrigin::Live,
            CheckProblemCode::AutovacuumNaptimeAboveOneSecond => CheckOrigin::Live,
            CheckProblemCode::ScheduleStoredInputDoesNotFit => CheckOrigin::Live,
            CheckProblemCode::GraphBuilderRemovedWithUnbuiltRuns => CheckOrigin::Live,
            CheckProblemCode::AppDatabaseIsHorsiesDatabase => CheckOrigin::Live,
            CheckProblemCode::AppDatabaseUnreadable => CheckOrigin::Live,
            CheckProblemCode::ServerConnectionLimitUnreadable => CheckOrigin::Live,
            CheckProblemCode::NodeValueNotRequiredByWaitsFor => CheckOrigin::CoreStatic,
            CheckProblemCode::QuorumNotAboveZero => CheckOrigin::CoreStatic,
            CheckProblemCode::PoolerSessionUrlEqualsDatabaseUrl => CheckOrigin::CoreStatic,
            CheckProblemCode::DurationNotWholeMicroseconds => CheckOrigin::CoreStatic,
        }
    }
}
