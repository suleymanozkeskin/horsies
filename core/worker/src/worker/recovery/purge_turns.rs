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
use crate::worker::recovery::ReaperPassReport;
use crate::worker::worker::WorkerCoordinator;
use perennial_core_store::history::purge::PurgePassReport;

/// When the purge loop runs its next turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NextTurn {
    /// The turn stopped at the bound of a range: more ended runs can wait there.
    AtOnce,
    AfterTheInterval,
}

/// The next turn after `report`. The bound of a turn keeps one range from holding
/// back the others; it is no rate of the purge. So a class that ends more runs in
/// one interval than one turn deletes does not grow without end. Pure.
fn next_turn_of(report: &ReaperPassReport) -> NextTurn {
    match report.purge.done().map(PurgePassReport::stopped_at_a_bound) {
        Some(true) => NextTurn::AtOnce,
        Some(false) | None => NextTurn::AfterTheInterval,
    }
}

/// Runs one purge turn at once. The next turn follows at once when a range had
/// more to delete than one turn takes ([`next_turn_of`]), else once the purge
/// interval of `coordinator` passed since the end of the turn, until `stop` is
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
        #[cfg(any(test, feature = "test-support"))]
        crate::worker::from_manifest::loop_tasks::unit_runs(
            crate::worker::from_manifest::ServiceLoop::PurgeTurns,
        );
        let report = tokio::select! {
            biased;
            () = stop.cancelled() => return,
            report = Box::pin(coordinator.run_purge_turn(&mut memory, &stop)) => report,
        };
        match next_turn_of(&report) {
            NextTurn::AtOnce => {}
            NextTurn::AfterTheInterval => tokio::select! {
                () = stop.cancelled() => return,
                () = tokio::time::sleep(coordinator.purge_every()) => {}
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::recovery::step::StepOutcome;
    use perennial_core_store::history::purge::SealOutcome;
    use perennial_core_store::history::purge::{
        PurgeEnd, PurgedCounts, RangePurgeOutcome, RangePurged,
    };

    fn turn_that_ended(end: PurgeEnd) -> ReaperPassReport {
        let range = RangePurgeOutcome::Purged(RangePurged {
            range_id: 7,
            retention_class_id: 1,
            seal: SealOutcome::AlreadyPurging,
            indexes_built: 0,
            batches_committed: 1,
            counts: PurgedCounts::default(),
            leaves_vacuumed: 0,
            end,
        });
        ReaperPassReport {
            purge: StepOutcome::Done(PurgePassReport {
                ranges: vec![range],
                ..PurgePassReport::default()
            }),
            ..ReaperPassReport::default()
        }
    }

    #[test]
    fn a_turn_that_stopped_at_the_bound_of_a_range_is_followed_at_once() {
        assert_eq!(
            next_turn_of(&turn_that_ended(PurgeEnd::BoundSpent)),
            NextTurn::AtOnce
        );
    }

    #[test]
    fn a_turn_with_nothing_left_or_with_no_result_waits_for_the_interval() {
        for report in [
            turn_that_ended(PurgeEnd::CandidatesExhausted),
            turn_that_ended(PurgeEnd::RangeLockHeldByAnotherSession),
            ReaperPassReport::default(),
        ] {
            assert_eq!(next_turn_of(&report), NextTurn::AfterTheInterval);
        }
    }
}
