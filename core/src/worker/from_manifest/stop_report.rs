//! The log of a worker stop: a warning for each part that did not finish.
//!
//! A part that logs its own failure is not logged again: the relays, the
//! router of the linger wakes, the handler child, and each wake-up that is
//! left to the reaper.

use super::WorkerStopped;
use crate::worker::executor::slots::PoolStopReport;
use crate::worker::executor::supervisor::SpawnerStopReport;
use crate::worker::finalize_batch::CloseReport;
use crate::worker::own_stop::OwnStopWrite;
use crate::worker::worker::{CoordinatorStopped, EndsAtStop};
use perennial_core_store::broker::pools::CloseOutcome;

/// Logs a warning for each part of the stop that did not finish, with its
/// count or its error. A clean stop logs nothing.
pub(super) fn log_unfinished_parts(stopped: &WorkerStopped) {
    log_children(&stopped.children.report);
    log_end_path(&stopped.end_path);
    log_spawner(&stopped.spawner);
    log_own_stop(&stopped.own_stop);
    log_pools(stopped.pools);
}

fn log_children(report: &PoolStopReport) {
    match report {
        PoolStopReport::Drained => {}
        PoolStopReport::KilledAtDrainDeadline { killed } => tracing::warn!(
            killed = killed.len(),
            "the drain deadline of the worker's stop killed children that still ran tasks"
        ),
        PoolStopReport::AbortedAfterDrain { killed } => tracing::warn!(
            killed = killed.len(),
            "seats of the worker did not end after the drain deadline and its kills; the stop \
             aborted them"
        ),
    }
}

fn log_end_path(stopped: &CoordinatorStopped) {
    match stopped.ends {
        EndsAtStop::AllSettled => {}
        EndsAtStop::StillInFlight { count } => tracing::warn!(
            count,
            "the worker stopped with attempt ends that it could not write; recovery ends these \
             attempts"
        ),
    }
    match stopped.batcher {
        CloseReport::FlushersDrained => {}
        CloseReport::FlushersCancelled {
            rows_in_flight,
            rows_unsent,
        } => tracing::warn!(
            rows_in_flight,
            rows_unsent,
            "the end batcher of the worker did not finish within its close bound; the outcome of \
             its rows in flight is unknown, and its unsent rows wait for recovery"
        ),
    }
}

fn log_spawner(report: &SpawnerStopReport) {
    match report {
        SpawnerStopReport::AllReaped => {}
        SpawnerStopReport::BoundPassed => {
            tracing::warn!("the worker stopped before every child process was reaped");
        }
    }
}

fn log_own_stop(write: &OwnStopWrite) {
    match write {
        OwnStopWrite::NotAttempted | OwnStopWrite::Written { .. } | OwnStopWrite::NotMatched => {}
        OwnStopWrite::Failed(error) => tracing::warn!(
            %error,
            "the worker could not write its own stop ({error}); another worker declares it dead \
             after its death span"
        ),
    }
}

fn log_pools(outcome: CloseOutcome) {
    match outcome {
        CloseOutcome::AlreadyIdle | CloseOutcome::Closed => {}
        CloseOutcome::ClosedWithWritesUnfinished { unfinished } => tracing::warn!(
            unfinished,
            "the worker closed its connections while writes still ran; their outcome is unknown"
        ),
    }
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::super::handler_child_boot::HandlerChildEnd;
    use super::super::notices::HeldCommandRelayEnd;
    use super::super::services::AppOutboxRelaysEnd;
    use super::super::wake_ups::UnhostedWakeUps;
    use super::*;
    use crate::worker::cancel_router::StopRoutes;
    use crate::worker::children::ChildrenStopped;
    use crate::worker::linger_wakes::LingerWakeEnd;
    use perennial_core_store::broker::error::BrokerError;
    use perennial_core_store::test_support::LogCapture;

    fn clean_stop() -> WorkerStopped {
        WorkerStopped {
            wake_ups: UnhostedWakeUps::default(),
            app_outbox_relays: AppOutboxRelaysEnd::NotRun,
            held_command_relay: HeldCommandRelayEnd::NotRun,
            linger_wakes: LingerWakeEnd::NotRun,
            stop_routes: StopRoutes::default(),
            children: ChildrenStopped {
                report: PoolStopReport::Drained,
            },
            end_path: CoordinatorStopped {
                ends: EndsAtStop::AllSettled,
                batcher: CloseReport::FlushersDrained,
            },
            handler_child: HandlerChildEnd::NotRun,
            spawner: SpawnerStopReport::AllReaped,
            pools: CloseOutcome::Closed,
            own_stop: OwnStopWrite::NotMatched,
        }
    }

    /// The level and the message of each line that `stopped` logs.
    fn lines_of(stopped: &WorkerStopped) -> Vec<(tracing::Level, String)> {
        let capture = LogCapture::new();
        let _default = capture.set_default();
        log_unfinished_parts(stopped);
        capture
            .events()
            .into_iter()
            .map(|event| (event.level, event.message))
            .collect()
    }

    /// `stopped` logs one warning, and it starts with `start`.
    fn assert_one_warning(stopped: &WorkerStopped, start: &str) {
        let lines = lines_of(stopped);
        assert!(
            matches!(lines.as_slice(), [(tracing::Level::WARN, message)] if message.starts_with(start)),
            "{lines:?}"
        );
    }

    #[test]
    fn a_clean_stop_logs_nothing() {
        assert_eq!(lines_of(&clean_stop()), Vec::new());
    }

    #[test]
    fn children_that_the_stop_killed_or_aborted_are_logged() {
        let killed = vec![Uuid::nil()];
        let mut stopped = clean_stop();
        stopped.children.report = PoolStopReport::KilledAtDrainDeadline {
            killed: killed.clone(),
        };
        assert_one_warning(&stopped, "the drain deadline of the worker's stop killed");
        stopped.children.report = PoolStopReport::AbortedAfterDrain { killed };
        assert_one_warning(&stopped, "seats of the worker did not end");
    }

    #[test]
    fn ends_that_were_not_written_are_logged() {
        let mut stopped = clean_stop();
        stopped.end_path.ends = EndsAtStop::StillInFlight { count: 2 };
        assert_one_warning(&stopped, "the worker stopped with attempt ends");
        let mut stopped = clean_stop();
        stopped.end_path.batcher = CloseReport::FlushersCancelled {
            rows_in_flight: 1,
            rows_unsent: 3,
        };
        assert_one_warning(&stopped, "the end batcher of the worker did not finish");
    }

    #[test]
    fn a_child_that_was_not_reaped_is_logged() {
        let mut stopped = clean_stop();
        stopped.spawner = SpawnerStopReport::BoundPassed;
        assert_one_warning(&stopped, "the worker stopped before every child process");
    }

    #[test]
    fn an_own_stop_that_was_not_written_is_logged() {
        let mut stopped = clean_stop();
        let error = BrokerError::ConnectionFailed("the server is away".to_owned());
        stopped.own_stop = OwnStopWrite::Failed(Box::new(error));
        assert_one_warning(&stopped, "the worker could not write its own stop");
    }

    #[test]
    fn writes_that_the_close_did_not_wait_for_are_logged() {
        let mut stopped = clean_stop();
        stopped.pools = CloseOutcome::ClosedWithWritesUnfinished { unfinished: 1 };
        assert_one_warning(&stopped, "the worker closed its connections while writes");
    }

    #[test]
    fn each_part_that_did_not_finish_has_its_own_line() {
        let mut stopped = clean_stop();
        stopped.spawner = SpawnerStopReport::BoundPassed;
        stopped.pools = CloseOutcome::ClosedWithWritesUnfinished { unfinished: 1 };
        assert_eq!(lines_of(&stopped).len(), 2);
    }
}
