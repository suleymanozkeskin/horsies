//! The conversion of the refusals of a worker start ([`WorkerStartRefused`])
//! into the answers of `serve`: `InvalidCall`, `DeployError`,
//! `TransientError`, or a defect.
//!
//! One rule decides each cause:
//! - a cause that the deployment or its environment makes has its own
//!   `DeployError` code, and no code names two causes;
//! - a value that the check of the client refuses first is the defect
//!   `WorkerSettingsRefusedAfterCheck` (or `SettingsRefusedAfterCheck` for the
//!   database settings);
//! - a host thread that the operating system does not start, and a refusal
//!   that only code can make, are defects.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::process_listener::ChannelSubscriptionRefused;
use crate::broker::registries::RegistrationError;
use crate::catalog::{DeployCode, TransientCode};
use crate::core::history::errors::HistoryError;
use crate::operations::CallSite;
use crate::refusal::convert::database::{database_failure, defect};
use crate::refusal::convert::worker_boot::{interruption_failure, refused_after_the_check};
use crate::refusal::convert::{Failure, RefusalOf};
use crate::refusal::{ContractDefect, CoreComponent, DefectCause, RefusalKind, StoredWhat};
use crate::worker::backoff::DatabaseStartFailed;
use crate::worker::config::ServedQueuesRefused;
use crate::worker::executor::placement::{PlacementRefused, WorkerNotPlaced};
use crate::worker::executor::slots::board::PoolFailure;
use crate::worker::executor::slots::start::ChildrenStartFailed;
use crate::worker::from_manifest::{
    RegistrationRefused, StartRelaysRefused, WakeUpPolicyRefused, WorkerStartRefused,
};
use crate::worker::relay::AppOutboxRelayRefusal;
use crate::worker::scheduler::service::SchedulerConfigError;

/// The refusal of the deploy `code`.
fn deploy(code: DeployCode, detail: &str) -> Failure {
    Failure::refused(RefusalKind::Deploy(code), detail)
}

/// The defect of the database settings that the check passed.
fn database_settings_after_the_check() -> Failure {
    defect(
        DefectCause::ContractBroken {
            what: ContractDefect::SettingsRefusedAfterCheck,
        },
        CoreComponent::ClientHandle,
    )
}

impl RefusalOf for RegistrationError {
    #[expect(
        clippy::too_many_lines,
        reason = "one arm for each refusal of the registry"
    )]
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            RegistrationError::Statement(failure) => database_failure(&failure, site),
            RegistrationError::StoredCodeUnexpected { .. } => defect(
                DefectCause::StoredValueCorrupt {
                    what: StoredWhat::RegistryCode,
                },
                CoreComponent::Conversion,
            ),
            RegistrationError::InvariantBroken(_) => contract_defect(
                ContractDefect::RegistryInvariantBroken,
                CoreComponent::Conversion,
            ),
            RegistrationError::WorkerNotRegistered { .. }
            | RegistrationError::WorkerNotLive { .. } => contract_defect(
                ContractDefect::TakeoverRefusedAtRegistration,
                CoreComponent::Conversion,
            ),
            // Each of these is refused first by a rule of the client check.
            RegistrationError::ReservedSignalName { .. }
            | RegistrationError::SignalOnGraphWorkflow { .. }
            | RegistrationError::RunLimitWaitCycle { .. }
            | RegistrationError::ClusterCapWithPrefetch
            | RegistrationError::EndHookTargetRunLimitKeyedByInputField { .. }
            | RegistrationError::RunLimitBindingScopeConflict { .. }
            | RegistrationError::InvalidDeclaration(_) => refused_after_the_check(),
            RegistrationError::RunLimitDefinitionConflict { .. } => {
                deploy(DeployCode::RunLimitDefinitionConflict, &detail)
            }
            RegistrationError::TaskRunLimitConflict { .. } => {
                deploy(DeployCode::TaskRunLimitConflict, &detail)
            }
            RegistrationError::WorkflowFormConflict { .. } => {
                deploy(DeployCode::WorkflowFormConflict, &detail)
            }
            RegistrationError::VersionDefinitionConflict { .. } => {
                deploy(DeployCode::VersionDefinitionConflict, &detail)
            }
            RegistrationError::ScheduleNameOwnedByData { .. } => {
                deploy(DeployCode::ScheduleNameOwnedByData, &detail)
            }
            RegistrationError::SegmentLimitOnGraphVersion { .. } => {
                deploy(DeployCode::SegmentLimitOnGraphVersion, &detail)
            }
            RegistrationError::SegmentLimitMissing { .. } => {
                deploy(DeployCode::SegmentLimitMissing, &detail)
            }
            RegistrationError::EndHookTargetMaximumReached { .. } => {
                deploy(DeployCode::EndHookTargetMaximumReached, &detail)
            }
            RegistrationError::HostNameInvalid { .. } => {
                deploy(DeployCode::WorkerHostNameInvalid, &detail)
            }
            RegistrationError::RegistryIdRangeExhausted { .. } => {
                deploy(DeployCode::RegistryIdRangeExhausted, &detail)
            }
            RegistrationError::WorkflowListedTwice { .. } => {
                deploy(DeployCode::WorkflowListedTwice, &detail)
            }
            RegistrationError::QueueNotRegistered { .. } => {
                deploy(DeployCode::QueueNotRegistered, &detail)
            }
            RegistrationError::QueuedTaskWithoutQueueName { .. } => {
                deploy(DeployCode::QueuedTaskWithoutQueueName, &detail)
            }
            RegistrationError::QueuedTaskWithoutExecutionMode { .. } => {
                deploy(DeployCode::QueuedTaskWithoutExecutionMode, &detail)
            }
            RegistrationError::DatabaseStepTaskWithQueueOrExecutionMode { .. } => deploy(
                DeployCode::DatabaseStepTaskWithQueueOrExecutionMode,
                &detail,
            ),
            RegistrationError::DatabaseStepTaskWithRunLimit { .. } => {
                deploy(DeployCode::DatabaseStepTaskWithRunLimit, &detail)
            }
            RegistrationError::EndHookTargetNotQueuedTask { .. } => {
                deploy(DeployCode::EndHookTargetNotQueuedTask, &detail)
            }
            RegistrationError::ScheduleTargetNotQueuedTask { .. } => {
                deploy(DeployCode::ScheduleTargetNotQueuedTask, &detail)
            }
            RegistrationError::TaskScheduleRetentionClassNotOfTasks { .. } => {
                deploy(DeployCode::TaskScheduleRetentionClassNotOfTasks, &detail)
            }
            RegistrationError::WorkflowScheduleRetentionClassNotOfWorkflows { .. } => deploy(
                DeployCode::WorkflowScheduleRetentionClassNotOfWorkflows,
                &detail,
            ),
            RegistrationError::SchedulePriorityOutOfRange { .. } => {
                deploy(DeployCode::SchedulePriorityOutOfRange, &detail)
            }
            RegistrationError::GraphVersionDeclaresObservedOrSentRuns { .. } => {
                deploy(DeployCode::GraphVersionDeclaresObservedOrSentRuns, &detail)
            }
        }
    }
}

impl RefusalOf for RegistrationRefused {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            RegistrationRefused::Checkout(checkout) => checkout.failure(site),
            RegistrationRefused::TimeLimitPassed { .. } => Failure::refused(
                RefusalKind::Transient(TransientCode::DatabaseStatementTimedOut),
                &detail,
            ),
            RegistrationRefused::Refused(error) => error.failure(site),
        }
    }
}

impl RefusalOf for DatabaseStartFailed {
    fn failure(self, site: &CallSite) -> Failure {
        match self {
            DatabaseStartFailed::NotRetryable { cause, .. } => cause.failure(site),
            DatabaseStartFailed::RetriesUsed { last, .. } => last.failure(site),
        }
    }
}

impl RefusalOf for AppOutboxRelayRefusal {
    fn failure(self, site: &CallSite) -> Failure {
        let self_text = self.to_string();
        match self {
            AppOutboxRelayRefusal::PoolSettings(error) => error.failure(site),
            AppOutboxRelayRefusal::ListenNotSetUp(error) => error.failure(site),
            AppOutboxRelayRefusal::ListenNotDelivered { .. } => {
                deploy(DeployCode::AppDatabaseRelayListenNotDelivered, &self_text)
            }
            AppOutboxRelayRefusal::ProbeNotifyFailed(failure) => database_failure(&failure, site),
            AppOutboxRelayRefusal::ProbeInterrupted(interruption) => {
                interruption_failure(interruption)
            }
        }
    }
}

impl RefusalOf for StartRelaysRefused {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            StartRelaysRefused::Environment(_) => {
                deploy(DeployCode::DatabaseConnectionSettingsUnreadable, &detail)
            }
            StartRelaysRefused::Relay(refused) => refused.cause.failure(site),
        }
    }
}

impl RefusalOf for ChannelSubscriptionRefused {
    fn failure(self, site: &CallSite) -> Failure {
        self.cause.failure(site)
    }
}

impl RefusalOf for HistoryError {
    fn failure(self, site: &CallSite) -> Failure {
        match self {
            HistoryError::Statement(failure) => database_failure(&failure, site),
            HistoryError::RowDecode(error) => error.failure(site),
            HistoryError::Contract(_) | HistoryError::LeafLockNotHeld => defect(
                DefectCause::ContractBroken {
                    what: ContractDefect::HistoryReadContract,
                },
                CoreComponent::Conversion,
            ),
        }
    }
}

impl RefusalOf for PoolFailure {
    fn failure(self, _site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            PoolFailure::ChildHookFailed => deploy(DeployCode::ChildStartHookFailed, &detail),
            PoolFailure::BootAttemptsExhausted { .. } => {
                deploy(DeployCode::ChildBootAttemptsExhausted, &detail)
            }
            PoolFailure::SlotDefectsRepeated { .. } => {
                deploy(DeployCode::ChildSlotDefectsRepeated, &detail)
            }
        }
    }
}

impl RefusalOf for WorkerNotPlaced {
    fn failure(self, _site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            WorkerNotPlaced::ThreadsUnlisted { .. } => {
                deploy(DeployCode::WorkerThreadsUnlisted, &detail)
            }
            WorkerNotPlaced::TooManyThreads => {
                deploy(DeployCode::WorkerThreadsAboveMaximum, &detail)
            }
            WorkerNotPlaced::ThreadRefused { .. } => {
                deploy(DeployCode::WorkerThreadCpusRefused, &detail)
            }
        }
    }
}

impl RefusalOf for PlacementRefused {
    fn failure(self, _site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            PlacementRefused::NotLinux { .. } => {
                deploy(DeployCode::WorkerPlacementNotOnLinux, &detail)
            }
            PlacementRefused::AllowedUnreadable { .. } => {
                deploy(DeployCode::WorkerAllowedCpusUnreadable, &detail)
            }
            PlacementRefused::TooFewCores(_) => {
                deploy(DeployCode::WorkerTooFewCoresForOwnCore, &detail)
            }
            PlacementRefused::TopologyUnreadable(_) => {
                deploy(DeployCode::WorkerCpuTopologyUnreadable, &detail)
            }
        }
    }
}

impl RefusalOf for ServedQueuesRefused {
    fn failure(self, _site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            ServedQueuesRefused::NoQueue => deploy(DeployCode::WorkerServesNoQueue, &detail),
            ServedQueuesRefused::NameEmpty { .. } => {
                deploy(DeployCode::ServedQueueNameEmpty, &detail)
            }
            ServedQueuesRefused::NameTooLong { .. } => {
                deploy(DeployCode::ServedQueueNameTooLong, &detail)
            }
            ServedQueuesRefused::CapOfZero { .. } => {
                deploy(DeployCode::ServedQueueCapOfZero, &detail)
            }
            // The client check refuses a repeated queue name first
            // (`QUEUE_NAME_REPEATED`).
            ServedQueuesRefused::NameRepeated { .. } => refused_after_the_check(),
        }
    }
}

impl RefusalOf for SchedulerConfigError {
    /// Every bound of the scheduler settings holds for a manifest: the check
    /// interval is a bounded manifest type, and the other settings are the
    /// defaults of the scheduler. A refusal is a defect.
    fn failure(self, _site: &CallSite) -> Failure {
        match self {
            SchedulerConfigError::CheckIntervalOutOfRange { .. }
            | SchedulerConfigError::DueScanBatchOutOfRange { .. }
            | SchedulerConfigError::FireBatchOutOfRange { .. }
            | SchedulerConfigError::MaxSchedulesPerTickZero { .. } => refused_after_the_check(),
        }
    }
}

impl RefusalOf for ChildrenStartFailed {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            ChildrenStartFailed::Pool(failure) => failure.failure(site),
            ChildrenStartFailed::WorkerNotPlaced(refused) => refused.failure(site),
            ChildrenStartFailed::BaselineOverLimit(_) => {
                deploy(DeployCode::ChildBaselineOverLimit, &detail)
            }
        }
    }
}

/// The defect of a host thread that the operating system did not start: the
/// supervisor of the process restarts the worker. The cause of the system is
/// logged, because a defect holds no free text.
fn host_thread_defect(what: ContractDefect, cause: &dyn std::fmt::Display) -> Failure {
    tracing::error!(defect = ?what, %cause, "the operating system did not start a thread of the worker");
    contract_defect(what, CoreComponent::Conversion)
}

/// A contract defect `what` at the part `component`.
fn contract_defect(what: ContractDefect, component: CoreComponent) -> Failure {
    defect(DefectCause::ContractBroken { what }, component)
}

impl RefusalOf for WakeUpPolicyRefused {
    fn failure(self, _site: &CallSite) -> Failure {
        match self {
            WakeUpPolicyRefused::CrashLimitNotSet { .. } | WakeUpPolicyRefused::Policy(_) => {
                refused_after_the_check()
            }
        }
    }
}

impl RefusalOf for WorkerStartRefused {
    fn failure(self, site: &CallSite) -> Failure {
        match self {
            WorkerStartRefused::Profile(_)
            | WorkerStartRefused::LivenessTiming(_)
            | WorkerStartRefused::StoredValueLimit { .. } => refused_after_the_check(),
            WorkerStartRefused::ChildConnectionSettings(_)
            | WorkerStartRefused::ConnectionSettings(_) => database_settings_after_the_check(),
            WorkerStartRefused::WakeUpPolicy(refused) => refused.failure(site),
            WorkerStartRefused::ServedQueues(refused) => refused.failure(site),
            WorkerStartRefused::Scheduler(refused) => refused.failure(site),
            WorkerStartRefused::DatabaseStart(failed) => failed.failure(site),
            WorkerStartRefused::Registration(refused) => refused.failure(site),
            WorkerStartRefused::BeatPool(error) => error.failure(site),
            WorkerStartRefused::BeatThreads(cause) => {
                host_thread_defect(ContractDefect::BeatThreadsNotStarted, &cause)
            }
            WorkerStartRefused::PartitionCoverage(error) => error.failure(site),
            WorkerStartRefused::AppOutboxRelays(refused) => refused.failure(site),
            WorkerStartRefused::Notices(refused) => refused.failure(site),
            WorkerStartRefused::Spawner(cause) => {
                host_thread_defect(ContractDefect::ChildSpawnerNotStarted, &cause)
            }
            WorkerStartRefused::Placement(refused) => refused.failure(site),
            WorkerStartRefused::ChildrenStart(failed) => failed.failure(site),
        }
    }
}
