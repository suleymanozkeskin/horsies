//! The start of a scheduler with retries ([`SchedulerService::start_with_retries`]):
//! one start rule for the scheduler command of every client.
//!
//! The rule is the rule of the worker start: an error that can clear is
//! retried after the backoff of the manifest's resilience section; an error
//! that does not clear, and every refusal of the release line, ends the
//! start at once; after the retry budget the last error ends the start; a
//! stop request ends a wait at once.

use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use crate::broker::{BrokerError, PostgresBroker};
use crate::handle::CoreConnection;
use crate::scheduler_manifest::SchedulerManifest;
use crate::worker::backoff::RetryBackoff;

use super::{
    initialize_schedules, manifest_plan, ActivePlan, ActiveScheduler, ExistenceCheckCadence,
    SchedulerService, SchedulerStartError, SchedulerStarted, SchedulerStop, StartPlan,
};

/// How a start with retries ended without an error.
pub enum SchedulerStartEnd {
    /// The start completed: the scheduler is idle or ticks.
    Started(SchedulerStarted),
    /// A stop was asked for before the start completed: before or during
    /// the connect and the schema install, or during a wait before the next
    /// attempt. No schedule state was written.
    StopRequested,
}

/// What the start does after an attempt failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AfterFailedAttempt {
    /// The error ends the start.
    EndTheStart,
    /// Wait for this time, then try again.
    RetryAfter(Duration),
}

impl SchedulerService {
    /// Start the scheduler of `manifest` on the broker of `connection`, and
    /// try again after a database error that can clear.
    ///
    /// 1. The start checks of the manifest, with no I/O: a zone that the
    ///    core does not know or a send that the command rules refuse ends
    ///    the start at once, before any connect. With the master switch off
    ///    or no schedule, the start is [`SchedulerStarted::Idle`] and
    ///    connects to nothing.
    /// 2. One attempt: the connect and the schema install once per handle
    ///    ([`CoreConnection::initialized_broker`]), the client family check,
    ///    then the state start (one read with the database time, one write
    ///    of the new and changed rows).
    /// 3. After a failed attempt: an error that does not clear, and every
    ///    refusal of the release line, ends the start; an error that can
    ///    clear is logged with one error line and tried again after the
    ///    backoff of `manifest.resilience`, while its attempt budget lasts
    ///    (no limit by default). After the budget, the last error ends the
    ///    start.
    ///
    /// A stop request before or during the connect and the schema install
    /// drops them and ends the start with [`SchedulerStartEnd::StopRequested`];
    /// so does a stop request during a wait. The client family check and the
    /// state start of an attempt run to their end.
    ///
    /// Failure exits: [`SchedulerStartError`]. A failed attempt writes no
    /// schedule state.
    pub async fn start_with_retries(
        connection: &CoreConnection,
        manifest: SchedulerManifest,
        stop: &SchedulerStop,
    ) -> Result<SchedulerStartEnd, SchedulerStartError> {
        let mut backoff = RetryBackoff::from_config(&manifest.resilience.to_config());
        let plan = match manifest_plan(manifest)? {
            StartPlan::Idle => {
                tracing::info!("scheduler disabled or no schedules configured");
                return Ok(SchedulerStartEnd::Started(SchedulerStarted::Idle));
            }
            StartPlan::Active(plan) => plan,
        };
        loop {
            let outcome = tokio::select! {
                biased;
                () = stop.requested() => return Ok(SchedulerStartEnd::StopRequested),
                connected = connection.initialized_broker() => match connected {
                    Ok(broker) => start_on(&broker, &plan).await.map(|()| broker),
                    Err(error) => Err(SchedulerStartError::Connect(error)),
                },
            };
            let error = match outcome {
                Ok(broker) => {
                    let active = active_scheduler(broker, plan, stop.token.clone());
                    tracing::info!("scheduler started");
                    return Ok(SchedulerStartEnd::Started(SchedulerStarted::Active(active)));
                }
                Err(error) => error,
            };
            let wait = match after_failed_attempt(&error, &mut backoff) {
                AfterFailedAttempt::EndTheStart => return Err(error),
                AfterFailedAttempt::RetryAfter(wait) => wait,
            };
            let attempt = backoff.attempts();
            tracing::error!(
                %error,
                attempt,
                delay_s = format!("{:.1}", wait.as_secs_f64()),
                "Scheduler start failed: {error}. Retrying in {:.1}s (attempt {attempt})",
                wait.as_secs_f64(),
            );
            tokio::select! {
                () = stop.requested() => return Ok(SchedulerStartEnd::StopRequested),
                () = tokio::time::sleep(wait) => {}
            }
        }
    }
}

/// The steps of one attempt after the connect: the client family check
/// before the first schedule-state write, then the state start on the main
/// core pool.
///
/// Errors: [`SchedulerStartError::ClientFamily`];
/// [`SchedulerStartError::ScheduleSync`] when the pools cannot open, or the
/// read or the write of the state rows failed;
/// [`SchedulerStartError::NoNextSlot`]. Nothing is written before an error.
pub(super) async fn start_on(
    broker: &PostgresBroker,
    plan: &ActivePlan,
) -> Result<(), SchedulerStartError> {
    // The state start is the first schedule-state write; the fire writes
    // the slot tasks without a second family check.
    broker
        .ensure_client_family_for_write()
        .await
        .map_err(SchedulerStartError::ClientFamily)?;
    let (open, _write) = broker
        .core_pools_for_write()
        .map_err(SchedulerStartError::ScheduleSync)?;
    initialize_schedules(
        open.main(),
        broker.statement_log(),
        &plan.configured_names,
        &plan.schedules,
    )
    .await
}

/// The started scheduler of `plan` on `broker`, which a cancel of `stop`
/// stops. Pure.
pub(super) fn active_scheduler(
    broker: Arc<PostgresBroker>,
    plan: ActivePlan,
    stop: CancellationToken,
) -> ActiveScheduler {
    ActiveScheduler {
        broker,
        schedules: plan.schedules,
        commands: plan.commands,
        check_interval_seconds: plan.check_interval_seconds,
        existence_cadence: ExistenceCheckCadence::new(plan.check_interval_seconds),
        stop,
    }
}

/// The step after a failed attempt that met `error`, with the rule of the
/// worker start: an error that does not clear ends the start; a refusal of
/// the release line ends it too, also the one that can clear (a supervisor
/// starts the scheduler again after the advance settles); an error that can
/// clear waits for the next delay of `backoff` while its budget lasts.
/// Takes one delay from `backoff` when it retries.
fn after_failed_attempt(
    error: &SchedulerStartError,
    backoff: &mut RetryBackoff,
) -> AfterFailedAttempt {
    let release_line_refusal = matches!(
        error,
        SchedulerStartError::Connect(BrokerError::ReleaseLine(_))
    );
    match (
        error.is_retryable() && !release_line_refusal,
        backoff.can_retry(),
    ) {
        (true, true) => {
            AfterFailedAttempt::RetryAfter(Duration::from_secs_f64(backoff.next_delay_seconds()))
        }
        (true, false) | (false, _) => AfterFailedAttempt::EndTheStart,
    }
}

#[cfg(test)]
mod tests;
