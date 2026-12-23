//! The purge loop of a served worker.
//!
//! A purge turn can take long: it deletes the backlog of every pinned range in
//! bounded transactions, and an index build waits for every older transaction
//! of the database. The recovery turns return expired claims, end the attempts
//! of dead workers and create the partitions ahead, and must keep their
//! interval. So the purge runs beside them, in a loop of its own.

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

use crate::worker::recovery::pass_memory::PurgeTurnMemory;
use crate::worker::worker::WorkerCoordinator;

/// Runs one purge turn at once, and one more each time the purge interval of
/// `coordinator` passed since the end of the turn before, until `stop` is
/// cancelled. A failed turn is logged; the next turn goes on.
///
/// The stop drops the running turn: the server cancels an index build (its
/// invalid index is dropped by a later turn) or a `VACUUM`, and rolls an open
/// delete back. What the turn committed stays. The places in the ranges are
/// lost with the loop: the next worker reads each range from its first ended
/// run.
pub(crate) async fn purge_turns(coordinator: Arc<WorkerCoordinator>, stop: CancellationToken) {
    let mut memory = PurgeTurnMemory::default();
    loop {
        #[cfg(test)]
        crate::worker::from_manifest::loop_tasks::unit_runs(
            crate::worker::from_manifest::ServiceLoop::PurgeTurns,
        );
        tokio::select! {
            biased;
            () = stop.cancelled() => return,
            _report = Box::pin(coordinator.run_purge_turn(&mut memory, &stop)) => {}
        }
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(coordinator.purge_every()) => {}
        }
    }
}
