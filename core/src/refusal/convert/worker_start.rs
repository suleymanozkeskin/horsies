//! The conversion of the refusals of a worker start ([`WorkerStartRefused`])
//! into the answers of `serve`: `InvalidCall`, `DeployError`,
//! `TransientError`, or a defect.
//!
//! One rule decides each cause:
//! - a cause with an exact code of the catalog has it;
//! - a value that the check of the client refuses first is the defect
//!   `WorkerSettingsRefusedAfterCheck` (or `SettingsRefusedAfterCheck` for the
//!   database settings);
//! - a cause with neither is the defect `RefusalOutsideCallContract` with an
//!   [`UncodedServeRefusal`]: it is never mapped to a near code.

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
use crate::refusal::convert::worker_boot::{
    interruption_failure, refused_after_the_check, uncoded,
};
use crate::refusal::convert::{Failure, RefusalOf};
use crate::refusal::{
    ContractDefect, CoreComponent, DefectCause, RefusalKind, UncodedServeRefusal,
};
use crate::worker::backoff::DatabaseStartFailed;
use crate::worker::executor::slots::start::ChildrenStartFailed;
use crate::worker::from_manifest::{
    RegistrationRefused, StartRelaysRefused, WakeUpPolicyRefused, WorkerStartRefused,
};
use crate::worker::relay::AppOutboxRelayRefusal;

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
    fn failure(self, _site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            RegistrationError::EndHookTargetMaximumReached { .. } => {
                deploy(DeployCode::EndHookTargetMaximumReached, &detail)
            }
            RegistrationError::ReservedSignalName { .. }
            | RegistrationError::SignalOnGraphWorkflow { .. }
            | RegistrationError::RunLimitWaitCycle { .. }
            | RegistrationError::ClusterCapWithPrefetch
            | RegistrationError::EndHookTargetRunLimitKeyedByInputField { .. } => {
                refused_after_the_check()
            }
            RegistrationError::RunLimitDefinitionConflict { .. } => {
                uncoded(UncodedServeRefusal::RunLimitDefinitionConflict)
            }
            RegistrationError::TaskRunLimitConflict { .. } => {
                uncoded(UncodedServeRefusal::TaskRunLimitConflict)
            }
            RegistrationError::RunLimitBindingScopeConflict { .. } => {
                uncoded(UncodedServeRefusal::RunLimitBindingScopeConflict)
            }
            RegistrationError::WorkflowFormConflict { .. } => {
                uncoded(UncodedServeRefusal::WorkflowFormConflict)
            }
            RegistrationError::VersionDefinitionConflict { .. } => {
                uncoded(UncodedServeRefusal::VersionDefinitionConflict)
            }
            RegistrationError::SegmentLimitOnGraphVersion { .. } => {
                uncoded(UncodedServeRefusal::SegmentLimitOnGraphVersion)
            }
            RegistrationError::SegmentLimitMissing { .. } => {
                uncoded(UncodedServeRefusal::SegmentLimitMissing)
            }
            RegistrationError::ScheduleNameOwnedByData { .. } => {
                uncoded(UncodedServeRefusal::ScheduleNameOwnedByData)
            }
            RegistrationError::InvalidDeclaration(_) => {
                uncoded(UncodedServeRefusal::InvalidRegistrationDeclaration)
            }
            RegistrationError::WorkerNotRegistered { .. } => {
                uncoded(UncodedServeRefusal::TakeoverWorkerNotRegistered)
            }
            RegistrationError::WorkerNotLive { .. } => {
                uncoded(UncodedServeRefusal::TakeoverWorkerNotLive)
            }
            RegistrationError::Database(_) => {
                uncoded(UncodedServeRefusal::RegistrationStatementFailed)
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
        match self {
            AppOutboxRelayRefusal::PoolSettings(error) => error.failure(site),
            AppOutboxRelayRefusal::ListenNotSetUp(error) => error.failure(site),
            AppOutboxRelayRefusal::ListenNotDelivered { .. } => {
                uncoded(UncodedServeRefusal::AppRelayListenNotDelivered)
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

impl RefusalOf for ChildrenStartFailed {
    fn failure(self, _site: &CallSite) -> Failure {
        match self {
            ChildrenStartFailed::Pool(_) => uncoded(UncodedServeRefusal::ChildrenNotStarted),
            ChildrenStartFailed::WorkerNotPlaced(_) => {
                uncoded(UncodedServeRefusal::WorkerThreadsNotPlaced)
            }
            ChildrenStartFailed::BaselineOverLimit(_) => {
                uncoded(UncodedServeRefusal::ChildBaselineOverLimit)
            }
        }
    }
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
            WorkerStartRefused::ServedQueues(_) => uncoded(UncodedServeRefusal::ServedQueues),
            WorkerStartRefused::Scheduler(_) => uncoded(UncodedServeRefusal::SchedulerSettings),
            WorkerStartRefused::DatabaseStart(failed) => failed.failure(site),
            WorkerStartRefused::Registration(refused) => refused.failure(site),
            WorkerStartRefused::BeatPool(error) => error.failure(site),
            WorkerStartRefused::BeatThreads(_) => {
                uncoded(UncodedServeRefusal::BeatThreadsNotStarted)
            }
            WorkerStartRefused::PartitionCoverage(error) => error.failure(site),
            WorkerStartRefused::AppOutboxRelays(refused) => refused.failure(site),
            WorkerStartRefused::Notices(refused) => refused.failure(site),
            WorkerStartRefused::Spawner(_) => uncoded(UncodedServeRefusal::SpawnerNotStarted),
            WorkerStartRefused::Placement(_) => uncoded(UncodedServeRefusal::WorkerPlacement),
            WorkerStartRefused::ChildrenStart(failed) => failed.failure(site),
        }
    }
}
