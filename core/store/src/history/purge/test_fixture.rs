//! The fixture of the purge tests: a range pinned by an open run, with ended
//! trees around it, over real workflow trees that the graph engine writes (a
//! parent with a task step and a child workflow with one task step: two
//! workflow runs and two task runs, with their steps, outcomes, events and
//! ends).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::RangePurgeOutcome;

/// The retention class of the range that a pass purged, when it purged one.
pub(crate) fn purged_class_of(outcome: &RangePurgeOutcome) -> Option<i16> {
    match outcome {
        RangePurgeOutcome::Purged(purged) => Some(purged.retention_class_id),
        RangePurgeOutcome::SealLockHeldByAnotherSession { .. }
        | RangePurgeOutcome::ClosedWithoutLiveWork { .. }
        | RangePurgeOutcome::NoLongerEligible { .. }
        | RangePurgeOutcome::LeafNotAttached { .. }
        | RangePurgeOutcome::IndexBuildWaitedForOlderTransactions { .. }
        | RangePurgeOutcome::IndexWorkHeldByAnotherWorker { .. } => None,
    }
}
