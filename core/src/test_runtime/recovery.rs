//! What a recovery turn of a test runtime did, and the recovery of a lost
//! worker.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Instant;

use super::engine::{Worker, OWNER_DEATH_SPAN};
use crate::worker::recovery::ReaperPassReport;
use crate::worker::worker::WorkerCoordinatorError;

/// Whether `report` says that a pass changed a row. Pure.
pub(crate) fn report_did_work(report: &ReaperPassReport) -> bool {
    let relay_work = report
        .relay
        .as_ref()
        .is_some_and(|relay| relay.applied + relay.replayed + relay.refused > 0);
    let grow_work = report
        .grow_pass
        .as_ref()
        .is_some_and(|grow| grow.keys_grown + grow.waiters_promoted + grow.growths_completed > 0);
    !report.declared_dead.is_empty()
        || !report.reaped.workers.is_empty()
        || report.lease_expired_returned > 0
        || report
            .deadline_pass
            .as_ref()
            .is_some_and(|pass| pass.total_expired() > 0)
        || report
            .wake_up_deadline_pass
            .as_ref()
            .is_some_and(|pass| pass.total_ended() > 0)
        || report
            .arrival_pass
            .as_ref()
            .is_some_and(|pass| pass.total_arrived() > 0)
        || report
            .workflow_arrival_pass
            .as_ref()
            .is_some_and(|pass| pass.total_arrived() > 0)
        || report.idle_keys_swept.is_some_and(|swept| swept > 0)
        || report
            .change_waiter_pass
            .as_ref()
            .is_some_and(|pass| pass.waiters_woken > 0)
        || relay_work
        || grow_work
}

/// Declares every worker that the old worker row stands for dead, and
/// recovers its entries, as a peer's reaper does: two recovery turns of
/// `worker`, the second one a death span after the first. The beat count of
/// a worker of a test runtime never moves, so the second turn finds it
/// stalled for the span and declares it dead; the reap of the same turn
/// releases its claims and ends its begun attempts.
///
/// Errors: [`WorkerCoordinatorError`] of a turn; the first turn may have
/// changed rows.
pub(crate) async fn recover_dead_peers(worker: &Worker) -> Result<(), WorkerCoordinatorError> {
    let first = Instant::now();
    let _observed = worker.coordinator.run_recovery_turn(first).await?;
    let _declared = worker
        .coordinator
        .run_recovery_turn(first + OWNER_DEATH_SPAN)
        .await?;
    // The reap of a worker declared dead runs in the pass after its declaration.
    let _reaped = worker
        .coordinator
        .run_recovery_turn(first + OWNER_DEATH_SPAN)
        .await?;
    Ok(())
}
