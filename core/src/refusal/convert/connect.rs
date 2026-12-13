//! The conversion of a failed connect of an app ([`ProcessConnectError`]).
//!
//! An app connect checks the family, the chain and the installation id. The
//! steps of a worker (the schema install and the session check) never run on
//! the path of an app; their errors are defects there.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::client_family::FamilyCheckFailure;
use crate::broker::connect::ProcessConnectError;
use crate::broker::installation::InstallationQueryFailure;
use crate::catalog::{DeployCode, TransientCode};
use crate::operations::CallSite;
use crate::refusal::convert::database::{database_failure, defect};
use crate::refusal::convert::{Failure, RefusalOf};
use crate::refusal::{ContractDefect, CoreComponent, DefectCause, RefusalKind, StoredWhat};

/// The deploy refusal `code` with the detail `detail`.
fn deploy(code: DeployCode, detail: &str) -> Failure {
    Failure::refused(RefusalKind::Deploy(code), detail)
}

/// The defect of a worker-only connect step on the path of an app.
fn not_a_step_of_an_app() -> Failure {
    defect(
        DefectCause::ContractBroken {
            what: ContractDefect::ConnectStepNotOfAnApp,
        },
        CoreComponent::ClientHandle,
    )
}

impl RefusalOf for FamilyCheckFailure {
    fn failure(self, site: &CallSite) -> Failure {
        match self {
            FamilyCheckFailure::Statement(failure) => database_failure(&failure, site),
            FamilyCheckFailure::PoolsNotReopened(error) => error.failure(site),
            FamilyCheckFailure::FamilyColumnUndecodable(_) => defect(
                DefectCause::StoredValueCorrupt {
                    what: StoredWhat::ClientFamilyColumn,
                },
                CoreComponent::Conversion,
            ),
        }
    }
}

impl RefusalOf for InstallationQueryFailure {
    fn failure(self, site: &CallSite) -> Failure {
        match self {
            InstallationQueryFailure::Statement(failure) => database_failure(&failure, site),
            InstallationQueryFailure::PoolsNotReopened(error) => error.failure(site),
            InstallationQueryFailure::RowUndecodable(_) => defect(
                DefectCause::StoredValueCorrupt {
                    what: StoredWhat::InstallationRow,
                },
                CoreComponent::Conversion,
            ),
        }
    }
}

impl RefusalOf for ProcessConnectError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            ProcessConnectError::ConnectionSettingsUnreadable { .. } => {
                deploy(DeployCode::DatabaseConnectionSettingsUnreadable, &detail)
            }
            ProcessConnectError::SettingsRefusedAfterCheck(_) => defect(
                DefectCause::ContractBroken {
                    what: ContractDefect::SettingsRefusedAfterCheck,
                },
                CoreComponent::ClientHandle,
            ),
            ProcessConnectError::SchemaInstall(_) | ProcessConnectError::SessionCheck(_) => {
                not_a_step_of_an_app()
            }
            ProcessConnectError::FamilyRefused(_) => {
                deploy(DeployCode::DatabaseOfOtherClientFamily, &detail)
            }
            ProcessConnectError::NoClientFamily | ProcessConnectError::SchemaNotOwnChain { .. } => {
                deploy(DeployCode::DatabaseSchemaNotOwnChain, &detail)
            }
            ProcessConnectError::SchemaOlder { .. } => {
                deploy(DeployCode::DatabaseSchemaOlderThanClient, &detail)
            }
            ProcessConnectError::SchemaNewer { .. } => {
                deploy(DeployCode::DatabaseSchemaNewerThanClient, &detail)
            }
            ProcessConnectError::SchemaEdited { .. } => {
                deploy(DeployCode::DatabaseSchemaVersionDiffersFromClient, &detail)
            }
            ProcessConnectError::SchemaMissing
            | ProcessConnectError::InstallationNotRecorded
            | ProcessConnectError::NoInstallationTable => {
                deploy(DeployCode::DatabaseSchemaObjectMissing, &detail)
            }
            ProcessConnectError::InstallLockWaitExpired { .. } => Failure::refused(
                RefusalKind::Transient(TransientCode::DatabaseLockWaitTimedOut),
                &detail,
            ),
            ProcessConnectError::FamilyReadFailed(failure) => failure.failure(site),
            ProcessConnectError::InstallationReadFailed(failure) => failure.failure(site),
        }
    }
}
