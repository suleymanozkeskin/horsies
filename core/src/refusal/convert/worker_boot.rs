//! The conversion of the boot errors that a worker meets and an app never
//! does: the schema install, the session check and the listener.
//!
//! The v9 answer of `serve` holds `InvalidCall`, `DeployError` and
//! `TransientError`. A cause with an exact code in that catalog gets it. A
//! cause with none is the defect `RefusalOutsideCallContract` with its
//! [`UncodedServeRefusal`]: no cause is mapped to a near code.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::migrations::SchemaInstallError;
use crate::broker::process_listener::{CheckInterruption, ListenError, SessionCheckFailure};
use crate::catalog::{DeployCode, TransientCode};
use crate::operations::CallSite;
use crate::refusal::convert::database::{database_failure, defect};
use crate::refusal::convert::{Failure, RefusalOf};
use crate::refusal::{
    ContractDefect, CoreComponent, DefectCause, OutsideContract, RefusalKind, UncodedServeRefusal,
};

/// The defect of a refusal of `serve` that the catalog has no code for.
pub(crate) fn uncoded(cause: UncodedServeRefusal) -> Failure {
    defect(
        DefectCause::RefusalOutsideCallContract {
            refusal: OutsideContract::Uncoded(cause),
        },
        CoreComponent::Conversion,
    )
}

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
            SchemaInstallError::Refused(refusal) => deploy(refusal.deploy_code(), &detail),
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
    fn failure(self, _site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            ListenError::NoSessionUrl => refused_after_the_check(),
            ListenError::PlanRefused(_) => {
                deploy(DeployCode::DatabaseConnectionSettingsUnreadable, &detail)
            }
            ListenError::Subscribe(_) => uncoded(UncodedServeRefusal::ListenerSubscriptionRefused),
        }
    }
}

/// The failure of a listener that was interrupted: its connection was lost.
pub(crate) fn interruption_failure(interruption: CheckInterruption) -> Failure {
    match interruption {
        CheckInterruption::Reconnected | CheckInterruption::Stopped => {
            connection_lost("the listener lost its connection before its probe ended")
        }
    }
}

impl RefusalOf for SessionCheckFailure {
    fn failure(self, site: &CallSite) -> Failure {
        match self {
            SessionCheckFailure::NotCapable { .. } => {
                uncoded(UncodedServeRefusal::SessionUrlKeepsNoSessionState)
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
