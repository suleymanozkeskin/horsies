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

use crate::broker::installation::{reset_installation_on, InstallationQueryFailure};
pub use crate::broker::installation::{InstallationId, InstallationReset, ResetAfterFailure};
use crate::broker::pools::{CoreHandle, PoolProfile, PoolSettingsError};
use crate::client::ConnectInputs;
use crate::db::LoopWork;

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
}

impl ResetInstallationError {
    /// What the database may hold after this error.
    pub fn state_after(&self) -> ResetAfterFailure {
        match self {
            Self::SettingsUnreadable(_) => ResetAfterFailure::NothingChanged,
            Self::NoAnswer(failure) => failure.reset_state(),
        }
    }
}

/// Gives the database of `inputs` a new installation id, if its stored id is
/// `current`.
///
/// Effects: opens the pools of the settings, runs `horsies_reset_installation`
/// once, and closes the pools before it returns. It writes the one
/// installation row when the stored id is `current`, and nothing otherwise.
/// It never repeats the statement: after
/// [`ResetAfterFailure::MayHaveCommitted`] the operator reads the id again.
///
/// Errors: [`ResetInstallationError`].
pub async fn reset_installation(
    inputs: &ConnectInputs,
    current: InstallationId,
) -> Result<InstallationReset, ResetInstallationError> {
    let handle = CoreHandle::open(inputs.config(), PoolProfile::Producer, LoopWork::NoLoops)
        .map_err(ResetInstallationError::SettingsUnreadable)?;
    let answer = match handle.pools() {
        Ok(pools) => reset_installation_on(pools.main(), current)
            .await
            .map_err(ResetInstallationError::NoAnswer),
        Err(error) => Err(ResetInstallationError::SettingsUnreadable(error)),
    };
    let _closed = handle.close().await;
    answer
}
