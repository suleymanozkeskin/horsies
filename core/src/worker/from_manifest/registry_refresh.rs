//! The registry refresh of a serving worker: every
//! [`REGISTRY_REFRESH_INTERVAL`], the worker reads whether the worker that
//! wrote the registry last is gone, and writes its own declaration again when
//! the registry is now its own, or the rows of its tasks and the schedules of
//! its schedule set when only those are (`broker::registries::refresh`).
//!
//! - Inputs: the main pool, the worker id, the declaration that the worker
//!   registered with, and the value codec of the app, which encodes the inputs
//!   of the code schedules.
//! - Effects: a pass that has nothing to write is one statement with no lock.
//!   A pass that writes is one transaction more, with the locks and the work
//!   bound of a registration.
//! - Not done here: the registration itself, and no process cache is read or
//!   kept.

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

use crate::broker::core_rows::StatementLog;
use crate::broker::registries::refresh::{do_registry_duty, read_registry_duty, RegistryDuty};
use crate::broker::registries::{
    RegistrationError, RegistrationRequest, REGISTRY_REFRESH_INTERVAL,
};
use crate::core::value_codec::ValueCodec;
use crate::db::{CheckoutClass, CheckoutFailure, CorePool};

/// What the registry refresh of one worker writes again.
#[derive(Clone)]
pub(super) struct RegistryRefresh {
    pub(super) main: Arc<CorePool>,
    pub(super) log: StatementLog,
    pub(super) worker_id: i32,
    /// The declaration that the worker registered with.
    pub(super) declaration: Arc<RegistrationRequest>,
    /// The value codec of the app; none when it declares no codec.
    pub(super) codec: Option<Arc<dyn ValueCodec>>,
}

/// Why one refresh pass wrote nothing.
#[derive(Debug, thiserror::Error)]
pub(super) enum RefreshFailed {
    #[error("no connection of the main pool for the registry refresh: {0}")]
    Checkout(CheckoutFailure),
    /// The bound also covers the commit, so the write may be done.
    #[error("the registry refresh did not end within its bound of {bound:?}")]
    TimeLimitPassed { bound: Duration },
    #[error("the registry refresh was refused: {0}")]
    Refused(RegistrationError),
}

/// Runs one refresh pass of `refresh` and gives the duty that it did.
///
/// Errors: [`RefreshFailed`]; the next pass reads the duty again.
pub(super) async fn refresh_registrations(
    refresh: &RegistryRefresh,
) -> Result<RegistryDuty, RefreshFailed> {
    let duty = read_registry_duty(
        &refresh.main,
        refresh.log,
        refresh.worker_id,
        &refresh.declaration,
    )
    .await
    .map_err(RefreshFailed::Refused)?;
    match duty {
        RegistryDuty::Nothing | RegistryDuty::LeftToTheNewestWorker => Ok(duty),
        RegistryDuty::WholeDeclaration
        | RegistryDuty::TaskRows(_)
        | RegistryDuty::ScheduleSet(_)
        | RegistryDuty::TaskRowsAndScheduleSet { .. } => write_again(refresh).await,
    }
}

/// Does the duty of the worker on a connection of its main pool, within the
/// caller work bound of the pool, as a registration.
async fn write_again(refresh: &RegistryRefresh) -> Result<RegistryDuty, RefreshFailed> {
    let bound = refresh.main.caller_work_bound();
    let mut connection = refresh
        .main
        .checkout(CheckoutClass::Batch)
        .await
        .map_err(RefreshFailed::Checkout)?;
    let write = do_registry_duty(
        connection.client_mut(),
        refresh.worker_id,
        &refresh.declaration,
        refresh.codec.as_deref(),
    );
    match tokio::time::timeout(bound, write).await {
        Ok(Ok(duty)) => Ok(duty),
        Ok(Err(refused)) => Err(RefreshFailed::Refused(refused)),
        Err(_elapsed) => {
            // The cut may leave a transaction open on the connection.
            connection.discard();
            Err(RefreshFailed::TimeLimitPassed { bound })
        }
    }
}

/// Runs a refresh pass of `refresh` every [`REGISTRY_REFRESH_INTERVAL`]
/// until `stop` is cancelled. A pass that wrote is logged at info level; a
/// failed pass is logged with its cause, and the next pass runs.
pub(super) async fn run_registry_refresh(refresh: &RegistryRefresh, stop: &CancellationToken) {
    loop {
        tokio::select! {
            biased;
            () = stop.cancelled() => return,
            () = tokio::time::sleep(REGISTRY_REFRESH_INTERVAL) => {}
        }
        match refresh_registrations(refresh).await {
            Ok(duty) => log_duty(refresh.worker_id, &duty),
            Err(failed) => tracing::warn!(
                worker_id = refresh.worker_id,
                error = %failed,
                "a registry refresh of the worker failed ({failed}); the next one runs after \
                 the refresh interval"
            ),
        }
    }
}

/// Logs what a refresh pass wrote.
fn log_duty(worker_id: i32, duty: &RegistryDuty) {
    match duty {
        RegistryDuty::Nothing | RegistryDuty::LeftToTheNewestWorker => {}
        RegistryDuty::WholeDeclaration => tracing::info!(
            worker_id,
            "the worker wrote its whole declaration into the registry again: the worker that \
             wrote the registry last is gone, or is older than this one"
        ),
        RegistryDuty::TaskRows(tasks) => tracing::info!(
            worker_id,
            tasks = ?tasks,
            "the worker wrote the registry rows of some of its tasks again: the workers that \
             registered them are gone, or are older than this one"
        ),
        RegistryDuty::ScheduleSet(schedule_set) => tracing::info!(
            worker_id,
            schedule_set,
            "the worker wrote the schedules of its schedule set again: the worker that \
             registered the set is gone, or is older than this one"
        ),
        RegistryDuty::TaskRowsAndScheduleSet {
            tasks,
            schedule_set,
        } => tracing::info!(
            worker_id,
            tasks = ?tasks,
            schedule_set,
            "the worker wrote the registry rows of some of its tasks and the schedules of its \
             schedule set again: the workers that registered them are gone, or are older than \
             this one"
        ),
    }
}
