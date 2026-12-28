//! The conversion of the refusals of a worker start ([`WorkerStartRefused`]),
//! and of the failure of the children of a serving worker
//! ([`ChildrenServeFailed`]), into the answers of `serve`: `InvalidCall`,
//! `DeployError`, `TransientError`, or a defect.
//!
//! One rule decides each cause:
//! - a cause that the deployment or its environment makes has its own
//!   `DeployError` code, and no code names two causes;
//! - a value that the check of the client refuses first is the defect
//!   `WorkerSettingsRefusedAfterCheck` (or `SettingsRefusedAfterCheck` for the
//!   database settings);
//! - a host thread that the operating system does not start, and a refusal
//!   that only code can make, are defects.
//!
//! A contract defect holds no free text, so the answer of `serve` for one is
//! [`DefectCause::WorkerStartRefused`] with the text of the refusal. The log
//! has the name of the contract with the same text.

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
use crate::refusal::{
    BoundedText, ContractDefect, CoreComponent, DefectCause, PerennialDefect, RefusalKind,
    StoredWhat,
};
use crate::worker::backoff::DatabaseStartFailed;
use crate::worker::config::ServedQueuesRefused;
use crate::worker::executor::placement::{PlacementRefused, WorkerNotPlaced};
use crate::worker::executor::slots::board::PoolFailure;
use crate::worker::executor::slots::start::{
    BaselineOverLimit, ChildrenServeFailed, ChildrenStartFailed,
};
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
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        let refused = |code: DeployCode| deploy(code, &detail);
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
            | RegistrationError::ClusterCapWithPrefetch
            | RegistrationError::EndHookTargetRunLimitKeyedByInputField { .. }
            | RegistrationError::RunLimitBindingScopeConflict { .. }
            | RegistrationError::RefusedByCheckRule { .. }
            | RegistrationError::InvalidDeclaration(_) => refused_after_the_check(),
            RegistrationError::RunLimitDefinitionConflict { .. } => {
                refused(DeployCode::RunLimitDefinitionConflict)
            }
            RegistrationError::TaskRunLimitConflict { .. } => {
                refused(DeployCode::TaskRunLimitConflict)
            }
            // The check of the client refuses first each cycle that the definitions
            // of this build have alone.
            RegistrationError::RunLimitWaitCycle { .. } => {
                refused(DeployCode::RunLimitWaitCycleWithAnotherBuild)
            }
            RegistrationError::WorkflowFormConflict { .. } => {
                refused(DeployCode::WorkflowFormConflict)
            }
            RegistrationError::VersionDefinitionConflict { .. } => {
                refused(DeployCode::VersionDefinitionConflict)
            }
            RegistrationError::ScheduleNameOwnedByData { .. } => {
                refused(DeployCode::ScheduleNameOwnedByData)
            }
            RegistrationError::ScheduleNameOwnedByOtherSet { .. } => {
                refused(DeployCode::ScheduleNameOwnedByOtherSet)
            }
            RegistrationError::EndHookTargetMaximumReached { .. } => {
                refused(DeployCode::EndHookTargetMaximumReached)
            }
            RegistrationError::HostNameInvalid { .. } => refused(DeployCode::WorkerHostNameInvalid),
            RegistrationError::RegistryIdRangeExhausted { .. } => {
                refused(DeployCode::RegistryIdRangeExhausted)
            }
            RegistrationError::QueueNotRegistered { .. } => refused(DeployCode::QueueNotRegistered),
            RegistrationError::RetentionClassNotRegistered { .. } => {
                refused(DeployCode::RetentionClassNotRegistered)
            }
            RegistrationError::SchemaIncompatible {
                found,
                client,
                minimum_compatible,
            } => schema_newer_than_the_client(found, client, minimum_compatible, &detail),
        }
    }
}

/// The refusal of a database of the schema version `found`, which this build of the version `client` cannot serve: the
/// oldest build that it serves has the version `minimum_compatible`.
fn schema_newer_than_the_client(
    found: i64,
    client: i64,
    minimum_compatible: i64,
    detail: &str,
) -> Failure {
    let versions = crate::refusal::SchemaVersions {
        found,
        build: client,
        oldest_served: Some(minimum_compatible),
    };
    Failure::refused_with_target(
        RefusalKind::Deploy(DeployCode::DatabaseSchemaNewerThanClient),
        detail,
        crate::refusal::SubjectTarget::SchemaVersions(versions),
    )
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
            HistoryError::ReadContract(_) | HistoryError::LeafLockNotHeld => defect(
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
            PoolFailure::ChildHookFailed { .. } => {
                deploy(DeployCode::ChildStartHookFailed, &detail)
            }
            PoolFailure::BootAttemptsExhausted { .. } => {
                deploy(DeployCode::ChildBootAttemptsExhausted, &detail)
            }
            PoolFailure::SlotDefectsRepeated { .. } => {
                deploy(DeployCode::ChildSlotDefectsRepeated, &detail)
            }
            PoolFailure::SlotTaskPanicked { .. } => contract_defect(
                ContractDefect::WorkerServiceLoopDied,
                CoreComponent::Conversion,
            ),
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
        match self {
            // Each of these is refused first by a rule of the client check:
            // `WORKER_SERVES_NO_QUEUE`, `NAME_INVALID` (an empty or a too long
            // name), `QUEUE_NAME_REPEATED` and `VALUE_OUT_OF_BOUND` (a cap of
            // 0).
            ServedQueuesRefused::NoQueue
            | ServedQueuesRefused::NameEmpty { .. }
            | ServedQueuesRefused::NameTooLong { .. }
            | ServedQueuesRefused::NameRepeated { .. }
            | ServedQueuesRefused::CapOfZero { .. } => refused_after_the_check(),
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

impl RefusalOf for BaselineOverLimit {
    fn failure(self, _site: &CallSite) -> Failure {
        deploy(DeployCode::ChildBaselineOverLimit, &self.to_string())
    }
}

impl RefusalOf for ChildrenStartFailed {
    fn failure(self, site: &CallSite) -> Failure {
        match self {
            ChildrenStartFailed::Pool(failure) => failure.failure(site),
            ChildrenStartFailed::WorkerNotPlaced(refused) => refused.failure(site),
            ChildrenStartFailed::BaselineOverLimit(over) => over.failure(site),
        }
    }
}

impl RefusalOf for ChildrenServeFailed {
    fn failure(self, site: &CallSite) -> Failure {
        match self {
            ChildrenServeFailed::Pool(failure) => failure.failure(site),
            ChildrenServeFailed::BaselineOverLimit(over) => over.failure(site),
        }
    }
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
    /// The answer of `serve` for this refusal. When the answer is a defect, the
    /// text of the refusal is logged: it names the setting, the declaration or
    /// the cause of the system. A contract defect gives that text to the caller
    /// too ([`cause_with_text`]).
    fn failure(self, site: &CallSite) -> Failure {
        let refusal = self.to_string();
        match start_failure(self, site) {
            Failure::Defect(defect) => {
                tracing::error!(
                    defect = ?defect.cause,
                    cause = %refusal,
                    "the worker did not start, and no code of serve names the cause"
                );
                Failure::Defect(PerennialDefect {
                    subject: defect.subject,
                    cause: cause_with_text(defect.cause, &refusal),
                })
            }
            refused @ Failure::Refused { .. } => refused,
        }
    }
}

/// The cause of the defect of a refused start. The name of a contract does not
/// say what refused the start, so the text of the refusal takes its place. A
/// cause of the database (an unknown SQLSTATE, a corrupt stored value) names
/// itself and stays. Pure.
fn cause_with_text(cause: DefectCause, refusal: &str) -> DefectCause {
    match matches!(cause, DefectCause::ContractBroken { .. }) {
        true => DefectCause::WorkerStartRefused {
            refusal: BoundedText::new(refusal),
        },
        false => cause,
    }
}

/// The answer for the step of the start that refused.
pub(super) fn start_failure(refusal: WorkerStartRefused, site: &CallSite) -> Failure {
    match refusal {
        WorkerStartRefused::Profile(_)
        | WorkerStartRefused::LivenessTiming(_)
        | WorkerStartRefused::StoredValueLimit { .. } => refused_after_the_check(),
        WorkerStartRefused::PreloadOfTheApp { .. } => {
            deploy(DeployCode::AppPreloadRefused, &refusal.to_string())
        }
        WorkerStartRefused::ChildConnectionSettings(_)
        | WorkerStartRefused::ConnectionSettings(_) => database_settings_after_the_check(),
        WorkerStartRefused::WakeUpPolicy(refused) => refused.failure(site),
        WorkerStartRefused::ServedQueues(refused) => refused.failure(site),
        WorkerStartRefused::Scheduler(refused) => refused.failure(site),
        WorkerStartRefused::DatabaseStart(failed) => failed.failure(site),
        WorkerStartRefused::Registration(refused) => refused.failure(site),
        WorkerStartRefused::BeatPool(error) => error.failure(site),
        // The supervisor of the process restarts a worker whose thread the
        // operating system did not start.
        WorkerStartRefused::BeatThreads(_) => contract_defect(
            ContractDefect::BeatThreadsNotStarted,
            CoreComponent::Conversion,
        ),
        WorkerStartRefused::Spawner(_) => contract_defect(
            ContractDefect::ChildSpawnerNotStarted,
            CoreComponent::Conversion,
        ),
        WorkerStartRefused::PartitionCoverage(error) => error.failure(site),
        WorkerStartRefused::AppOutboxRelays(refused) => refused.failure(site),
        WorkerStartRefused::SeparateAppDatabaseIsEngineDatabase { .. } => deploy(
            DeployCode::AppDatabaseIsEngineDatabase,
            &refusal.to_string(),
        ),
        WorkerStartRefused::AppOutboxOfAnotherInstallation { .. } => deploy(
            DeployCode::AppDatabaseOutboxOfAnotherInstallation,
            &refusal.to_string(),
        ),
        WorkerStartRefused::Notices(refused) => refused.failure(site),
        WorkerStartRefused::Placement(refused) => refused.failure(site),
        WorkerStartRefused::ChildrenStart(failed) => failed.failure(site),
    }
}
