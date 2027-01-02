//! The operator entries of the command line of each client.
//!
//! [`reset_installation`] is the operator reset of a restored copy of a
//! database: two databases restored from one dump share an installation id,
//! and the operator gives the copy a new one. The subcommand
//! `installation reset --current <id>` of each client calls it. It is not an
//! operation of the call contract: no v9 library call resets an installation.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

#[cfg(test)]
mod tests;

use crate::client::ConnectInputs;
use perennial_core_db::db::LoopWork;
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::own_frame::EntryFuture;
use perennial_core_store::broker::client_family::admit_family_on;
use perennial_core_store::broker::connect::{family_error, ProcessConnectError};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::installation::{reset_installation_on, InstallationQueryFailure};
pub use perennial_core_store::broker::installation::{
    InstallationId, InstallationReset, ResetAfterFailure,
};
use perennial_core_store::broker::migrations::shipped_chain;
use perennial_core_store::broker::pools::{CoreHandle, PoolProfile, PoolSettingsError};

/// Why a reset has no answer.
#[derive(Debug, thiserror::Error)]
pub enum ResetInstallationError {
    /// The settings of the pools cannot open: a password, a TLS file or
    /// `~/.pgpass` is unreadable. Nothing was written.
    #[error("the connection settings are unreadable: {0}")]
    SettingsUnreadable(#[source] PoolSettingsError),
    /// The reset statement has no answer. [`ResetInstallationError::state_after`]
    /// says whether the new id may have been written.
    #[error("the reset has no answer: {0}")]
    NoAnswer(#[source] InstallationQueryFailure),
    /// The family admission of the database refused the reset: another
    /// client family, a schema that records no family, a database that was
    /// never installed, a chain this build does not serve, an install lock
    /// wait, or a failed read. Nothing was written.
    #[error("the database admission refused the reset: {0}")]
    FamilyAdmission(#[source] ProcessConnectError),
}

impl ResetInstallationError {
    /// What the database may hold after this error.
    pub fn state_after(&self) -> ResetAfterFailure {
        match self {
            Self::SettingsUnreadable(_) | Self::FamilyAdmission(_) => {
                ResetAfterFailure::NothingChanged
            }
            Self::NoAnswer(failure) => failure.reset_state(),
        }
    }

    /// The public refusal code of a refused family admission, when it has
    /// one: for example `DATABASE_OF_OTHER_CLIENT_FAMILY`.
    pub fn code(&self) -> Option<&'static str> {
        match self {
            Self::SettingsUnreadable(_) | Self::NoAnswer(_) => None,
            Self::FamilyAdmission(error) => match error {
                ProcessConnectError::FamilyRefused(_) => {
                    Some(DeployCode::DatabaseOfOtherClientFamily.as_str())
                }
                ProcessConnectError::NoClientFamily
                | ProcessConnectError::SchemaNotOwnChain { .. } => {
                    Some(DeployCode::DatabaseSchemaNotOwnChain.as_str())
                }
                ProcessConnectError::SchemaHasNoUpgradePath { .. } => {
                    Some(DeployCode::DatabaseSchemaHasNoUpgradePath.as_str())
                }
                ProcessConnectError::SchemaMissing => {
                    Some(DeployCode::DatabaseSchemaObjectMissing.as_str())
                }
                ProcessConnectError::InstallationNotRecorded => {
                    Some(DeployCode::DatabaseInstallationNotRecorded.as_str())
                }
                ProcessConnectError::NoInstallationTable => {
                    Some(DeployCode::DatabaseInstallationTableMissing.as_str())
                }
                ProcessConnectError::SchemaOlder { .. } => {
                    Some(DeployCode::DatabaseSchemaOlderThanClient.as_str())
                }
                ProcessConnectError::SchemaNewer { .. } => {
                    Some(DeployCode::DatabaseSchemaNewerThanClient.as_str())
                }
                ProcessConnectError::SchemaEdited { .. } => {
                    Some(DeployCode::DatabaseSchemaVersionDiffersFromClient.as_str())
                }
                ProcessConnectError::ConnectionSettingsUnreadable { .. } => {
                    Some(DeployCode::DatabaseConnectionSettingsUnreadable.as_str())
                }
                ProcessConnectError::ConnectionVariableRefused { .. } => {
                    Some(DeployCode::DatabaseConnectionVariableRefused.as_str())
                }
                ProcessConnectError::SettingsRefusedAfterCheck(_)
                | ProcessConnectError::SchemaInstall(_)
                | ProcessConnectError::SessionCheck(_)
                | ProcessConnectError::InstallLockWaitExpired { .. }
                | ProcessConnectError::FamilyReadFailed(_)
                | ProcessConnectError::InstallationReadFailed(_) => None,
            },
        }
    }
}

/// Gives the database of `inputs` a new installation id, if its stored id is
/// `current`.
///
/// Effects: opens the pools of the settings, admits a handle of family `own`
/// on the family and chain of the database, runs `perennial_reset_installation`
/// once, and closes the pools before it returns. It writes the one
/// installation row when the stored id is `current`, and nothing otherwise.
/// It never repeats the statement: after
/// [`ResetAfterFailure::MayHaveCommitted`] the operator reads the id again.
///
/// Errors: [`ResetInstallationError`]; a database of another client family
/// is refused with `DATABASE_OF_OTHER_CLIENT_FAMILY`, as every other path.
pub fn reset_installation(
    inputs: &ConnectInputs,
    current: InstallationId,
    own: ClientFamily,
) -> EntryFuture<'_, Result<InstallationReset, ResetInstallationError>> {
    Box::pin(reset_installation_once(inputs, current, own))
}

/// The body of [`reset_installation`].
async fn reset_installation_once(
    inputs: &ConnectInputs,
    current: InstallationId,
    own: ClientFamily,
) -> Result<InstallationReset, ResetInstallationError> {
    let handle = CoreHandle::open(inputs.config(), PoolProfile::Producer, LoopWork::NoLoops)
        .map_err(ResetInstallationError::SettingsUnreadable)?;
    let log = StatementLog::from_echo(inputs.config().echo);
    let answer = match handle.pools() {
        Ok(pools) => match admit_family_on(pools.main(), own, &shipped_chain(), log).await {
            Ok(()) => reset_installation_on(pools.main(), current)
                .await
                .map_err(ResetInstallationError::NoAnswer),
            Err(refusal) => Err(ResetInstallationError::FamilyAdmission(family_error(
                refusal,
            ))),
        },
        Err(error) => Err(ResetInstallationError::SettingsUnreadable(error)),
    };
    let _closed = handle.close().await;
    answer
}
