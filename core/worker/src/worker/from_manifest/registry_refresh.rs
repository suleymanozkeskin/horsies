//! The registry refresh of a serving worker: every
//! [`REGISTRY_REFRESH_INTERVAL`], the worker reads whether the worker that
//! wrote the registry last is gone, and writes its own declaration again when
//! the registry is now its own, or the rows of its tasks and the schedules of
//! its schedule set when only those are (`broker::registries::refresh`).
//!
//! - Inputs: the main pool for the read of the duty, the session pool for its
//!   writes, the worker id, the declaration that the worker
//!   registered with, and the value codec of the app, which encodes the inputs
//!   of the code schedules.
//! - Effects: a pass that has nothing to write is one statement with no lock.
//!   A pass that writes is one transaction more, and a second one when the
//!   schedule set of the worker is its duty. Each has the locks and the work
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

use tokio_util::sync::CancellationToken;

use perennial_core_db::db::{CheckoutClass, CheckoutFailure, CorePool, StatementFailure};
use perennial_core_model::core::value_codec::ValueCodec;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::registries::refresh::{
    do_registry_duty, read_registry_duty, RefreshDone, RefreshFailure, RegistryDuty,
    ScheduleSetWrite, WrittenRows,
};
use perennial_core_store::broker::registries::WorkerRegistration;
use perennial_core_store::broker::registries::{
    RegistrationError, RegistrationRequest, REGISTRY_REFRESH_INTERVAL,
};

/// What the registry refresh of one worker writes again.
#[derive(Clone)]
pub(super) struct RegistryRefresh {
    /// The pool of the read that finds the duty.
    pub main: Arc<CorePool>,
    /// The pool of the write, whose connections keep their session: the write
    /// prepares its statements by name.
    pub session_work: Arc<CorePool>,
    pub log: StatementLog,
    pub registration: WorkerRegistration,
    /// The declaration that the worker registered with.
    pub declaration: Arc<RegistrationRequest>,
    /// The value codec of the app; none when it declares no codec.
    pub codec: Option<Arc<dyn ValueCodec>>,
}

/// Why one refresh pass wrote nothing.
#[derive(Debug, thiserror::Error)]
pub(super) enum RefreshFailed {
    #[error("no connection for the registry refresh: {0}")]
    Checkout(CheckoutFailure),
    /// The read of the duty failed: no transaction began.
    #[error("the registry refresh could not read its duty: {0}")]
    Read(RegistrationError),
    /// The first transaction failed. The write may be done when it passed its
    /// bound or its outcome is unknown.
    #[error("the registry refresh wrote no row: {0}")]
    Write(RefreshFailure),
}

/// Runs one refresh pass of `refresh` and gives what it did.
///
/// Errors: [`RefreshFailed`]; the next pass reads the duty again.
pub(super) async fn refresh_registrations(
    refresh: &RegistryRefresh,
) -> Result<RefreshDone, RefreshFailed> {
    let duty = read_registry_duty(
        &refresh.main,
        refresh.log,
        refresh.registration,
        &refresh.declaration,
    )
    .await
    .map_err(RefreshFailed::Read)?;
    match duty {
        RegistryDuty::Nothing => Ok(RefreshDone::Done {
            rows: WrittenRows::NoRow,
            schedule_set: ScheduleSetWrite::NotOwed,
        }),
        RegistryDuty::LeftToTheNewestWorker => Ok(RefreshDone::LeftToTheNewestWorker),
        RegistryDuty::WholeDeclaration
        | RegistryDuty::TaskRows(_)
        | RegistryDuty::ScheduleSet(_)
        | RegistryDuty::TaskRowsAndScheduleSet { .. } => write_again(refresh).await,
    }
}

/// Does the duty of the worker on a connection that keeps its session. Each
/// transaction has the caller work bound of the pool, as a registration has.
async fn write_again(refresh: &RegistryRefresh) -> Result<RefreshDone, RefreshFailed> {
    let bound = refresh.session_work.caller_work_bound();
    let mut connection = refresh
        .session_work
        .checkout(CheckoutClass::Batch)
        .await
        .map_err(RefreshFailed::Checkout)?;
    let done = do_registry_duty(
        connection.session_client_mut(),
        bound,
        refresh.registration,
        &refresh.declaration,
        refresh.codec.as_deref(),
    )
    .await;
    if passed_its_bound(&done) {
        // The cut may leave a transaction open on the connection.
        connection.discard();
    }
    if let Some(failure) = failed_statement_of(&done) {
        connection.note_failure_of_driver_work(failure);
    }
    done.map_err(RefreshFailed::Write)
}

/// The statement failure that ended one of the transactions of a refresh. Pure.
fn failed_statement_of(done: &Result<RefreshDone, RefreshFailure>) -> Option<&StatementFailure> {
    match done {
        Err(RefreshFailure::Registration(RegistrationError::Statement(failure)))
        | Ok(RefreshDone::Done {
            schedule_set:
                ScheduleSetWrite::NotWritten {
                    cause: RefreshFailure::Registration(RegistrationError::Statement(failure)),
                    ..
                },
            ..
        }) => Some(failure),
        Err(_) | Ok(_) => None,
    }
}

/// Whether one of the transactions of a refresh was cut at its bound. Pure.
fn passed_its_bound(done: &Result<RefreshDone, RefreshFailure>) -> bool {
    matches!(
        done,
        Err(RefreshFailure::TimeLimitPassed { .. })
            | Ok(RefreshDone::Done {
                schedule_set: ScheduleSetWrite::NotWritten {
                    cause: RefreshFailure::TimeLimitPassed { .. },
                    ..
                },
                ..
            })
    )
}

/// Runs a refresh pass of `refresh` every [`REGISTRY_REFRESH_INTERVAL`]
/// until `stop` is cancelled. A pass that wrote is logged at info level. A
/// failed pass, and a schedule set that a pass could not write, are logged with
/// their cause at each pass, and the next pass runs.
pub(super) async fn run_registry_refresh(refresh: &RegistryRefresh, stop: &CancellationToken) {
    loop {
        tokio::select! {
            biased;
            () = stop.cancelled() => return,
            () = tokio::time::sleep(REGISTRY_REFRESH_INTERVAL) => {}
        }
        match refresh_registrations(refresh).await {
            Ok(RefreshDone::LeftToTheNewestWorker) => {}
            Ok(RefreshDone::Done { rows, schedule_set }) => {
                log_rows(refresh.registration.worker_id, &rows);
                log_schedule_set(refresh.registration.worker_id, &schedule_set);
            }
            Err(failed) => tracing::warn!(
                worker_id = refresh.registration.worker_id,
                error = %failed,
                "a registry refresh of the worker failed ({failed}); the next one runs after \
                 the refresh interval"
            ),
        }
    }
}

/// Logs the rows that a refresh pass wrote before the schedules.
fn log_rows(worker_id: i32, rows: &WrittenRows) {
    match rows {
        WrittenRows::NoRow => {}
        WrittenRows::WholeDeclaration => tracing::info!(
            worker_id,
            "the worker wrote its whole declaration into the registry again: the worker that \
             wrote the registry last is gone, or is older than this one"
        ),
        WrittenRows::Tasks(tasks) => tracing::info!(
            worker_id,
            tasks = ?tasks,
            "the worker wrote the registry rows of some of its tasks again: the workers that \
             registered them are gone, or are older than this one"
        ),
    }
}

/// Logs what a refresh pass did with the schedule set of the worker.
fn log_schedule_set(worker_id: i32, schedule_set: &ScheduleSetWrite) {
    match schedule_set {
        ScheduleSetWrite::NotOwed => {}
        ScheduleSetWrite::Written(schedule_set) => tracing::info!(
            worker_id,
            schedule_set,
            "the worker wrote the schedules of its schedule set again: the worker that \
             registered the set is gone, or is older than this one"
        ),
        ScheduleSetWrite::NotWritten {
            schedule_set,
            cause,
        } => tracing::warn!(
            worker_id,
            schedule_set,
            error = %cause,
            "the worker could not write the schedules of its schedule set again ({cause}); the \
             other rows of the refresh are written, and the next refresh tries the set again"
        ),
    }
}
