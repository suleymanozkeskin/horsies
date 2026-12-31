//! What a recovery turn of a test runtime did, the recovery of a lost worker,
//! and the claims that a step left.
//!
//! The runtime runs one step at a time, and a step ends each attempt and each
//! wake-up that it began. So between two steps the worker holds no work, and an
//! entry that is still begun was left by a step that failed or that its caller
//! dropped. No other worker of a test takes such an entry, so the next step
//! gives it back ([`end_left_attempts`], [`release_left_wake_ups`]), as the
//! loops of a served worker do.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashSet;
use std::time::Instant;

use super::engine::{Worker, OWNER_DEATH_SPAN, OWNER_SETTLE_SPAN};
use perennial_core_store::broker::terminalization::LostWorkCause;
use perennial_core_store::history::purge::{PurgePassReport, RangePurgeOutcome};
use tokio_util::sync::CancellationToken;

use perennial_core_worker::worker::recovery::owner_gone::WorkerReapOutcome;
use perennial_core_worker::worker::recovery::ReaperPassReport;
use perennial_core_worker::worker::worker::WorkerCoordinatorError;

/// Whether a purge pass changed a row of a range (a seal, an index, a
/// deleted row). Pure.
pub(crate) fn purge_did_work(purge: &PurgePassReport) -> bool {
    purge.ranges.iter().any(RangePurgeOutcome::did_work)
}

/// Whether `report` says that a pass changed a row. Pure.
pub(crate) fn report_did_work(report: &ReaperPassReport) -> bool {
    // A pass that asks for another can have left commands that it did not try.
    let relay_work = report.relay.done().is_some_and(|relay| {
        relay.applied + relay.replayed + relay.refused.len() > 0 || relay.asks_for_another_pass()
    });
    let grow_work = report
        .grow_pass
        .done()
        .is_some_and(|grow| grow.keys_grown + grow.waiters_promoted + grow.growths_completed > 0);
    let purge_work = report.purge.done().is_some_and(purge_did_work);
    report
        .declared_dead
        .done()
        .is_some_and(|dead| !dead.is_empty())
        || report
            .reaped
            .done()
            .is_some_and(|reaped| reaped.workers.iter().any(WorkerReapOutcome::did_work))
        || report
            .lease_expired_returned
            .done()
            .is_some_and(|&count| count > 0)
        || report
            .deadline_pass
            .done()
            .is_some_and(|pass| pass.total_expired() > 0)
        || report
            .wake_up_deadline_pass
            .done()
            .is_some_and(|pass| pass.total_ended() > 0)
        || report
            .arrival_pass
            .done()
            .is_some_and(|pass| pass.total_arrived() > 0)
        || report
            .workflow_arrival_pass
            .done()
            .is_some_and(|pass| pass.total_arrived() > 0)
        || report
            .idle_keys_swept
            .done()
            .is_some_and(|&swept| swept > 0)
        || report
            .change_waiter_pass
            .done()
            .is_some_and(|pass| pass.waiters_woken > 0)
        || relay_work
        || grow_work
        || purge_work
}

/// Declares every worker that the old worker row stands for dead, and
/// recovers its entries, as a peer's reaper does: three recovery turns of
/// `worker`, the second one a death span after the first and the third one a
/// settle span after the second. The beat count of a worker of a test runtime
/// never moves, so the second turn finds it stalled for the span, declares it
/// dead and releases its claims; the third turn ends its begun attempts.
///
/// Errors: [`WorkerCoordinatorError`] of a turn; the first turn may have
/// changed rows.
pub(crate) async fn recover_dead_peers(worker: &Worker) -> Result<(), WorkerCoordinatorError> {
    let first = Instant::now();
    let never_stopped = CancellationToken::new();
    let _observed = recovery_turn_without_failed_step(worker, first, &never_stopped).await?;
    let _declared =
        recovery_turn_without_failed_step(worker, first + OWNER_DEATH_SPAN, &never_stopped).await?;
    // The second turn took real time too, which its clock adds to the instant of
    // its start: the third turn starts from the instant after it.
    let after_both_spans = Instant::now() + OWNER_DEATH_SPAN + OWNER_SETTLE_SPAN;
    let _reaped =
        recovery_turn_without_failed_step(worker, after_both_spans, &never_stopped).await?;
    Ok(())
}

/// Ends the attempts that a step left begun, as lost with their worker, and
/// gives how many it ended. The worker runs no body between two steps, so no
/// death span has to pass, as in [`recover_dead_peers`].
///
/// Errors: as [`WorkerCoordinator::end_unsettled_attempts`]; the attempts stay
/// for the next step.
///
/// [`WorkerCoordinator::end_unsettled_attempts`]: perennial_core_worker::worker::worker::WorkerCoordinator::end_unsettled_attempts
pub(crate) async fn end_left_attempts(worker: &Worker) -> Result<u64, WorkerCoordinatorError> {
    let after_the_span = Instant::now() + OWNER_DEATH_SPAN;
    worker
        .coordinator
        .end_unsettled_attempts(after_the_span)
        .await
}

/// Releases the wake-ups that a step left claimed or begun, as lost with their
/// worker: each run is due again at once.
///
/// Errors: as [`WorkerCoordinator::reconcile_claimed_wake_ups`]; the wake-ups
/// stay for the next step.
///
/// [`WorkerCoordinator::reconcile_claimed_wake_ups`]: perennial_core_worker::worker::worker::WorkerCoordinator::reconcile_claimed_wake_ups
pub(crate) async fn release_left_wake_ups(worker: &Worker) -> Result<(), WorkerCoordinatorError> {
    let held_between_steps = HashSet::new();
    let _released = worker
        .coordinator
        .release_unheld_wake_ups(
            worker.booted_at,
            &held_between_steps,
            LostWorkCause::WorkerDied,
        )
        .await?;
    Ok(())
}

/// Runs one recovery turn of `worker` and refuses a turn in which a step
/// failed: the in-process runtime stops at it, where a served worker logs it
/// and runs the next turn.
///
/// Errors: [`WorkerCoordinatorError::RecoveryStepFailed`] with the first
/// failed step. The other steps of the turn ran.
pub(crate) async fn recovery_turn_without_failed_step(
    worker: &Worker,
    now: Instant,
    stop: &CancellationToken,
) -> Result<ReaperPassReport, WorkerCoordinatorError> {
    let report = worker.coordinator.run_recovery_turn(now, stop).await;
    let failures = report.failures();
    match failures.first() {
        Some(failure) => Err(WorkerCoordinatorError::RecoveryStepFailed {
            step: failure.step,
            cause: failure.cause.clone(),
            failed_steps: failures.len(),
        }),
        None => Ok(report),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use perennial_core_store::history::purge::{PurgeEnd, PurgedCounts, RangePurged, SealOutcome};

    fn purged_range(seal: SealOutcome, rows: u64) -> RangePurgeOutcome {
        RangePurgeOutcome::Purged(RangePurged {
            range_id: 1,
            retention_class_id: 1,
            seal,
            indexes_built: 0,
            batches_committed: 0,
            counts: PurgedCounts {
                rows,
                ..PurgedCounts::default()
            },
            leaves_vacuumed: 0,
            end: PurgeEnd::CandidatesExhausted,
        })
    }

    #[test]
    fn a_purge_pass_counts_as_work_only_when_a_range_changed() {
        let none = PurgePassReport::default();
        let of_range = |range: RangePurgeOutcome| PurgePassReport {
            ranges: vec![range],
            failures: Vec::new(),
        };
        let held = of_range(RangePurgeOutcome::SealLockHeldByAnotherSession { range_id: 1 });
        let sealed = of_range(purged_range(SealOutcome::SealedPinned, 0));
        let idle = of_range(purged_range(SealOutcome::AlreadyPurging, 0));
        let deleted = of_range(purged_range(SealOutcome::AlreadyPurging, 3));
        assert!(!purge_did_work(&none));
        assert!(!purge_did_work(&held));
        assert!(!purge_did_work(&idle));
        assert!(purge_did_work(&sealed));
        assert!(purge_did_work(&deleted));
    }
}
