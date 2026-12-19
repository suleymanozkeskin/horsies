//! The registry refresh of a serving worker: every
//! [`REGISTRY_REFRESH_INTERVAL`], the worker writes its own declaration
//! again into each task name row and into the cluster settings row whose
//! registrant is a dead worker (`dead_at` set) and whose values differ from
//! its declaration, by a compare-and-swap on `registered_by`; of two such
//! workers one writes. A row whose registrant is live is never taken over:
//! the newest registration of a live worker stays.
//!
//! - Inputs: the main pool, the worker id, the task declarations and the
//!   cluster settings of the worker's registration.
//! - Effects: per pass, at most two transactions (the task names, the
//!   cluster settings); each re-checks that this worker is live.
//! - Not done here: the registration itself (the boot writes the newest
//!   registration unconditionally), and no process cache is read or kept.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use crate::broker::registries::{
    takeover_dead_cluster_settings, takeover_dead_task_registrations, ClusterSettingsDeclaration,
    RegistrationError, TaskDeclaration, REGISTRY_REFRESH_INTERVAL,
};
use crate::db::{CheckoutClass, CheckoutFailure, CorePool};

/// What the registry refresh of one worker writes again.
#[derive(Clone)]
pub(super) struct RegistryRefresh {
    pub(super) main: Arc<CorePool>,
    pub(super) worker_id: i32,
    pub(super) tasks: Vec<TaskDeclaration>,
    pub(super) cluster_settings: ClusterSettingsDeclaration,
}

/// What one refresh pass wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RefreshPass {
    /// The task name rows of dead registrants that this worker took over.
    pub(super) task_names_taken_over: Vec<i32>,
    /// Whether this worker took over the cluster settings row of a dead
    /// registrant.
    pub(super) cluster_settings: ClusterSettingsTakeover,
}

/// Whether one refresh pass took over the cluster settings row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ClusterSettingsTakeover {
    TakenOver,
    /// The row's registrant is live, or its values equal this worker's.
    Kept,
}

/// Why one refresh pass wrote nothing more.
#[derive(Debug, thiserror::Error)]
pub(super) enum RefreshFailed {
    #[error("no connection of the main pool for the registry refresh: {0}")]
    Checkout(CheckoutFailure),
    #[error("the registry refresh did not end within its bound of {bound:?}")]
    TimeLimitPassed { bound: Duration },
    #[error("the registry refresh was refused: {0}")]
    Refused(RegistrationError),
}

/// Runs one refresh pass of `refresh`: the takeover of the task name rows,
/// then of the cluster settings row, each in its own transaction, within
/// the caller work bound of the main pool.
///
/// Errors: [`RefreshFailed`]; a task name takeover that committed before a
/// failure of the cluster settings takeover stays committed.
pub(super) async fn refresh_registrations(
    refresh: &RegistryRefresh,
) -> Result<RefreshPass, RefreshFailed> {
    let bound = refresh.main.caller_work_bound();
    let mut connection = refresh
        .main
        .checkout(CheckoutClass::Batch)
        .await
        .map_err(RefreshFailed::Checkout)?;
    let pass = async {
        let client = connection.client_mut();
        let task_names_taken_over =
            takeover_dead_task_registrations(client, refresh.worker_id, &refresh.tasks).await?;
        let cluster_settings = match takeover_dead_cluster_settings(
            client,
            refresh.worker_id,
            &refresh.cluster_settings,
        )
        .await?
        {
            true => ClusterSettingsTakeover::TakenOver,
            false => ClusterSettingsTakeover::Kept,
        };
        Ok::<RefreshPass, RegistrationError>(RefreshPass {
            task_names_taken_over,
            cluster_settings,
        })
    };
    match tokio::time::timeout(bound, pass).await {
        Ok(Ok(pass)) => Ok(pass),
        Ok(Err(refused)) => Err(RefreshFailed::Refused(refused)),
        Err(_elapsed) => {
            // The cut may leave a transaction open on the connection.
            connection.discard();
            Err(RefreshFailed::TimeLimitPassed { bound })
        }
    }
}

/// Runs a refresh pass of `refresh` every [`REGISTRY_REFRESH_INTERVAL`]
/// until `stop` is cancelled. A pass that took a row over is logged at info
/// level; a failed pass is logged with its cause, and the next pass runs.
pub(super) async fn run_registry_refresh(refresh: &RegistryRefresh, stop: &CancellationToken) {
    loop {
        tokio::select! {
            biased;
            () = stop.cancelled() => return,
            () = tokio::time::sleep(REGISTRY_REFRESH_INTERVAL) => {}
        }
        match refresh_registrations(refresh).await {
            Ok(pass) => log_pass(refresh.worker_id, &pass),
            Err(failed) => tracing::warn!(
                worker_id = refresh.worker_id,
                error = %failed,
                "a registry refresh of the worker failed ({failed}); the next one runs after \
                 the refresh interval"
            ),
        }
    }
}

/// Logs a refresh pass that took a row over.
fn log_pass(worker_id: i32, pass: &RefreshPass) {
    let cluster_taken = match pass.cluster_settings {
        ClusterSettingsTakeover::TakenOver => true,
        ClusterSettingsTakeover::Kept => false,
    };
    if !pass.task_names_taken_over.is_empty() || cluster_taken {
        tracing::info!(
            worker_id,
            task_names = ?pass.task_names_taken_over,
            cluster_settings_taken_over = cluster_taken,
            "the worker wrote its declaration again into the registry rows of dead registrants"
        );
    }
}
