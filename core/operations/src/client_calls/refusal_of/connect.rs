//! The conversion of a failed connect of an app ([`ProcessConnectError`]).
//!
//! A connect checks the family, the chain and the installation id. A worker
//! also installs the schema and checks its session; an app never runs those
//! two steps, and their conversions are in [`super::worker_boot`].

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::refusal_of::database::{database_failure, defect};
use crate::client_calls::refusal_of::{Failure, RefusalOf};
use crate::operations::CallSite;
use perennial_core_model::catalog::{DeployCode, TransientCode};
use perennial_core_model::refusal::{
    ContractDefect, CoreComponent, DefectCause, RefusalKind, SchemaVersions, StoredWhat,
    SubjectTarget,
};
use perennial_core_store::broker::client_family::FamilyCheckFailure;
use perennial_core_store::broker::connect::ProcessConnectError;
use perennial_core_store::broker::installation::InstallationQueryFailure;
use perennial_core_store::broker::schema_admission::SchemaStop;

/// The refusal of a build that a schema stop asks to stop using the
/// database: `DATABASE_SCHEMA_NEWER_THAN_CLIENT`, with the versions of the
/// stop as numbers. Pure.
pub fn schema_stop_failure(stop: &SchemaStop) -> Failure {
    Failure::refused_with_target(
        RefusalKind::Deploy(DeployCode::DatabaseSchemaNewerThanClient),
        &stop.to_string(),
        SubjectTarget::SchemaVersions(SchemaVersions {
            found: stop.newest_version,
            build: stop.own_version,
            oldest_served: Some(stop.minimum_compatible),
        }),
    )
}

/// The deploy refusal `code` that names the schema version `found` in the database, the
/// one of this `build`, and the oldest one that the database serves when the schema
/// states it.
fn deploy_of_versions(
    code: DeployCode,
    detail: &str,
    (found, build, oldest_served): (i64, i64, Option<i64>),
) -> Failure {
    Failure::refused_with_target(
        RefusalKind::Deploy(code),
        detail,
        SubjectTarget::SchemaVersions(SchemaVersions {
            found,
            build,
            oldest_served,
        }),
    )
}

/// The deploy refusal `code` with the detail `detail`.
fn deploy(code: DeployCode, detail: &str) -> Failure {
    Failure::refused(RefusalKind::Deploy(code), detail)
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
            ProcessConnectError::ConnectionVariableRefused { .. } => {
                deploy(DeployCode::DatabaseConnectionVariableRefused, &detail)
            }
            ProcessConnectError::SettingsRefusedAfterCheck(_) => defect(
                DefectCause::ContractBroken {
                    what: ContractDefect::SettingsRefusedAfterCheck,
                },
                CoreComponent::ClientHandle,
            ),
            ProcessConnectError::SchemaInstall(error) => error.failure(site),
            ProcessConnectError::SessionCheck(error) => error.failure(site),
            ProcessConnectError::FamilyRefused(_) => {
                deploy(DeployCode::DatabaseOfOtherClientFamily, &detail)
            }
            ProcessConnectError::NoClientFamily | ProcessConnectError::SchemaNotOwnChain { .. } => {
                deploy(DeployCode::DatabaseSchemaNotOwnChain, &detail)
            }
            ProcessConnectError::SchemaHasNoUpgradePath { stored, own } => deploy_of_versions(
                DeployCode::DatabaseSchemaHasNoUpgradePath,
                &detail,
                (stored, own, None),
            ),
            ProcessConnectError::SchemaOlder { stored, own } => deploy_of_versions(
                DeployCode::DatabaseSchemaOlderThanClient,
                &detail,
                (stored, own, None),
            ),
            ProcessConnectError::SchemaNewer {
                stored,
                own,
                minimum,
            } => deploy_of_versions(
                DeployCode::DatabaseSchemaNewerThanClient,
                &detail,
                (stored, own, Some(minimum)),
            ),
            ProcessConnectError::SchemaEdited { .. } => {
                deploy(DeployCode::DatabaseSchemaVersionDiffersFromClient, &detail)
            }
            ProcessConnectError::SchemaMissing => {
                deploy(DeployCode::DatabaseSchemaObjectMissing, &detail)
            }
            ProcessConnectError::InstallationNotRecorded => {
                deploy(DeployCode::DatabaseInstallationNotRecorded, &detail)
            }
            ProcessConnectError::NoInstallationTable => {
                deploy(DeployCode::DatabaseInstallationTableMissing, &detail)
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
