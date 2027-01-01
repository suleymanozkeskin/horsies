//! The conversion of the boot errors that a worker meets and an app never
//! does: the schema install, the session check, the listener and the registration.
//!
//! The v9 answer of `serve` holds `InvalidCall`, `DeployError` and
//! `TransientError`. A cause that the deployment or its environment makes has
//! its own code; a cause that the client check refuses first is a defect.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::refusal_of::database::{
    connect_error_failure, database_failure, defect, driver_error_failure, transient_refusal,
};
use crate::client_calls::refusal_of::{Failure, RefusalOf};
use crate::operations::CallSite;
use perennial_core_db::db::{ListenerStartFailure, SubscribeError};
use perennial_core_model::catalog::{DeployCode, TransientCode};
use perennial_core_model::refusal::{
    ContractDefect, CoreComponent, DefectCause, RefusalKind, SchemaVersions, StoredWhat,
    SubjectTarget,
};
use perennial_core_store::broker::migrations::SchemaInstallError;
use perennial_core_store::broker::process_listener::{
    ChannelSubscriptionRefused, CheckInterruption, ListenError, ListenerPlanError,
    SessionCheckFailure,
};
use perennial_core_store::broker::registries::RegistrationError;
use perennial_core_store::history::errors::HistoryError;

/// The defect of a worker setting that the check of the client passed and
/// the worker start refused.
pub fn refused_after_the_check() -> Failure {
    defect(
        DefectCause::ContractBroken {
            what: ContractDefect::WorkerSettingsRefusedAfterCheck,
        },
        CoreComponent::ClientHandle,
    )
}

/// The refusal `code` with the detail `detail`.
fn deploy(code: DeployCode, detail: &str) -> Failure {
    Failure::refused(RefusalKind::Deploy(code), detail)
}

/// The refusal of a listener or a connection that was lost.
pub(crate) fn connection_lost(detail: &str) -> Failure {
    Failure::refused(
        RefusalKind::Transient(TransientCode::DatabaseConnectionLost),
        detail,
    )
}

impl RefusalOf for SchemaInstallError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            SchemaInstallError::Refused(refusal) => match refusal.schema_versions() {
                Some(versions) => Failure::refused_with_target(
                    RefusalKind::Deploy(refusal.deploy_code()),
                    &detail,
                    SubjectTarget::SchemaVersions(versions),
                ),
                None => Failure::refused(RefusalKind::Deploy(refusal.deploy_code()), &detail),
            },
            SchemaInstallError::OtherFamily { .. } => {
                deploy(DeployCode::DatabaseOfOtherClientFamily, &detail)
            }
            SchemaInstallError::Lock(failure) => failure.failure(site),
            SchemaInstallError::Statement(failure)
            | SchemaInstallError::InMigration { failure, .. }
            | SchemaInstallError::LockWaitExhausted { failure, .. } => {
                database_failure(&failure, site)
            }
            SchemaInstallError::RowDecode(error) => error.failure(site),
        }
    }
}

impl RefusalOf for ListenError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            ListenError::NoSessionUrl => refused_after_the_check(),
            ListenError::PlanRefused(
                ListenerPlanError::Environment(_)
                | ListenerPlanError::Url(_)
                | ListenerPlanError::Plan(_)
                | ListenerPlanError::LoadCancelled,
            ) => deploy(DeployCode::DatabaseConnectionSettingsUnreadable, &detail),
            ListenError::PlanRefused(ListenerPlanError::LibpqVariable(_)) => {
                deploy(DeployCode::DatabaseConnectionVariableRefused, &detail)
            }
            ListenError::Subscribe(refused) => refused.failure(site),
        }
    }
}

impl RefusalOf for SubscribeError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            SubscribeError::ListenerStopped => connection_lost(&detail),
            SubscribeError::SubscriptionLimit { .. } => {
                deploy(DeployCode::ListenerSubscriptionLimitReached, &detail)
            }
            SubscribeError::StartFailed { cause } => listener_start_failure(&cause, site),
            SubscribeError::TimedOut { .. } => {
                transient_refusal(TransientCode::DatabaseStatementTimedOut, &detail)
            }
        }
    }
}

/// The failure of a listener that could not start for a subscription: its
/// connection, its `LISTEN` statement, or the bound of that statement.
fn listener_start_failure(cause: &ListenerStartFailure, site: &CallSite) -> Failure {
    let detail = cause.to_string();
    match cause {
        ListenerStartFailure::Connect(error) => connect_error_failure(error, site),
        ListenerStartFailure::Listen(error) => driver_error_failure(error, site, &detail),
        ListenerStartFailure::ListenTimedOut { .. } => {
            transient_refusal(TransientCode::DatabaseStatementTimedOut, &detail)
        }
    }
}

/// The failure of a listener that was interrupted in its probe: its connection was lost, or it
/// was closed. The stop of a worker is no failure: it ends the start before this answer.
pub fn interruption_failure(interruption: CheckInterruption) -> Failure {
    match interruption {
        CheckInterruption::Reconnected => {
            connection_lost("the listener lost its connection before its probe ended")
        }
        CheckInterruption::Stopped => {
            connection_lost("the listener was closed before its probe ended")
        }
    }
}

impl RefusalOf for SessionCheckFailure {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            SessionCheckFailure::NotCapable { .. } => {
                deploy(DeployCode::SessionUrlKeepsNoSessionState, &detail)
            }
            SessionCheckFailure::PoolSettings(error) => error.failure(site),
            SessionCheckFailure::SessionPool(failure) | SessionCheckFailure::Notify(failure) => {
                database_failure(&failure, site)
            }
            SessionCheckFailure::Subscribe(error) => error.failure(site),
            SessionCheckFailure::Interrupted(interruption) => interruption_failure(interruption),
            SessionCheckFailure::NoAnswer { .. } => {
                transient_refusal(TransientCode::DatabaseStatementTimedOut, &detail)
            }
        }
    }
}

pub fn contract_defect(what: ContractDefect, component: CoreComponent) -> Failure {
    defect(DefectCause::ContractBroken { what }, component)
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
            RegistrationError::ScheduleInputOverLimit { .. } => {
                refused(DeployCode::ValueOverRegisteredLimit)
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
    let versions = SchemaVersions {
        found,
        build: client,
        oldest_served: Some(minimum_compatible),
    };
    Failure::refused_with_target(
        RefusalKind::Deploy(DeployCode::DatabaseSchemaNewerThanClient),
        detail,
        SubjectTarget::SchemaVersions(versions),
    )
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
