//! The conversion of the boot errors that a worker meets and an app never
//! does: the schema install, the session check and the listener.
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

use crate::broker::migrations::SchemaInstallError;
use crate::broker::process_listener::{
    CheckInterruption, ListenError, ListenerPlanError, SessionCheckFailure,
};
use crate::catalog::{DeployCode, TransientCode};
use crate::db::{ListenerStartFailure, SubscribeError};
use crate::operations::CallSite;
use crate::refusal::convert::database::{
    connect_error_failure, database_failure, defect, driver_error_failure, transient_refusal,
};
use crate::refusal::convert::{Failure, RefusalOf};
use crate::refusal::{ContractDefect, CoreComponent, DefectCause, RefusalKind, SubjectTarget};

/// The defect of a worker setting that the check of the client passed and
/// the worker start refused.
pub(crate) fn refused_after_the_check() -> Failure {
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

/// The failure of a listener that was interrupted: its connection was lost.
pub(crate) fn interruption_failure(interruption: CheckInterruption) -> Failure {
    match interruption {
        CheckInterruption::Reconnected => {
            connection_lost("the listener lost its connection before its probe ended")
        }
        CheckInterruption::Stopped => deploy(
            DeployCode::WorkerStoppedDuringCheck,
            "the worker stopped before its listener probe ended",
        ),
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
        }
    }
}
