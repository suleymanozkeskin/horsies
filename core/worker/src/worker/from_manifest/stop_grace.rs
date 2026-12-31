//! How long the graceful stop of a worker can take: the grace that its process
//! supervisor must give it. A supervisor that kills the worker before loses its
//! running work: another worker recovers it after the death span.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use super::boot::SPAWNER_STOP_BOUND;
use crate::worker::executor::handler_child::HandlerChildBounds;
use crate::worker::executor::slots::pool::POOL_STOP_AFTER_DRAIN_DEADLINE;
use crate::worker::finalize_batch::FINALIZE_BATCH_CLOSE_TIMEOUT;
use perennial_core_db::db::WORST_END_AFTER_DEADLINE;
use perennial_core_model::core::worker_liveness::WorkerLivenessTiming;
use perennial_core_store::broker::pools::{CLOSE_NOTICE_DRAIN_BOUND, CLOSE_WRITE_BOUND};

/// The most time from the stop signal of a worker of `timing`, whose children
/// drain for `drain_timeout`, to the end of its process: the sum of the bounds of
/// the steps of its stop, in their order. A stop takes this long only when
/// running work uses its whole drain time and the database does not answer. Pure.
pub(super) fn stop_grace(timing: &WorkerLivenessTiming, drain_timeout: Duration) -> Duration {
    let one_database_step = timing.beat_interval + WORST_END_AFTER_DEADLINE;
    let steps = [
        // The service loops end the database step that they are in.
        one_database_step,
        // The children drain, then the ones that still run are killed, and the
        // slot tasks that still wait for them are aborted.
        drain_timeout,
        POOL_STOP_AFTER_DRAIN_DEADLINE,
        // The ends in flight are written, and the end batcher closes.
        timing.self_stop_after,
        FINALIZE_BATCH_CLOSE_TIMEOUT,
        HandlerChildBounds::WORKER.stop_bound(timing.child_kill_wait),
        SPAWNER_STOP_BOUND,
        // The worker writes its own stop, and the pools close.
        one_database_step,
        CLOSE_WRITE_BOUND,
        CLOSE_NOTICE_DRAIN_BOUND,
    ];
    steps.iter().sum()
}

/// Logs the stop grace of a worker at its boot.
pub(super) fn log_stop_grace(timing: &WorkerLivenessTiming, drain_timeout: Duration) {
    let seconds = stop_grace(timing, drain_timeout).as_secs();
    tracing::info!(
        target: crate::worker::from_manifest::WORKER_BOOT,
        stop_grace_seconds = seconds,
        "worker boot: a graceful stop takes at most {seconds} s; give the process supervisor a stop \
         grace of at least that, or it kills the worker with its running work",
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use perennial_core_model::core::config::worker_profile::DEFAULT_DRAIN_TIMEOUT;

    /// The page "Worker Architecture" names this number for a worker with the
    /// default times.
    #[test]
    fn the_stop_grace_of_a_worker_with_the_default_times_is_the_one_of_the_docs() {
        let grace = stop_grace(&WorkerLivenessTiming::default(), DEFAULT_DRAIN_TIMEOUT);

        assert_eq!(grace, Duration::from_secs(562));
    }

    /// A longer drain time gives the same time more to the grace.
    #[test]
    fn the_stop_grace_follows_the_drain_time() {
        let timing = WorkerLivenessTiming::default();
        let hour = Duration::from_secs(3_600);

        assert_eq!(
            stop_grace(&timing, hour) - stop_grace(&timing, Duration::ZERO),
            hour
        );
    }
}
