//! The bounded purge of the ended runs of a pinned leaf.
//!
//! A range closes only when no run of it is open, so one long-lived run keeps
//! the leaf of its birth, and every run that ended in that leaf, until the
//! long-lived run ends. The purge removes the ended trees (workflow family)
//! and the ended plain task runs (task family) of such a leaf once their own
//! retention period has passed, without touching the run that pins it.
//!
//! One pass ([`run_purge_pass`]) walks every qualifying range, oldest first,
//! and gives each a bounded count of deletes, so no range waits for the work of
//! another. A range that fails is recorded, and the pass goes on with the next
//! one. A range whose bound is spent goes on behind its last handled run at the
//! next pass ([`places`]), which the purge loop of a worker runs at once. For a
//! range the pass:
//! 1. checks that every leaf is attached;
//! 2. seals it ([`seal`]): open to pinned with `purged_at` set, under the
//!    tried id range lock, before the first delete;
//! 3. builds the leaf-local indexes and sets the leaf autovacuum
//!    ([`leaf_upkeep`]);
//! 4. deletes pages of ended trees ([`family_two`]) or ended plain task runs
//!    ([`family_one`]) in bounded transactions that wait for no lock, smaller
//!    ones after a refusal of the server ([`walk`]);
//! 5. runs `VACUUM` on the leaves when enough rows went.
//!
//! The purge writes no feed event: `DROP TABLE` writes none either. It never
//! runs `VACUUM FULL` or `CLUSTER`. The statements run on a connection of the
//! session pool, because the index builds and `VACUUM` cannot run in a
//! transaction block.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod deletes;
mod family_one;
mod family_two;
pub mod leaf_sql;
pub mod leaf_upkeep;
mod options;
mod pinned;
mod places;
pub mod range;
mod report;
pub mod seal;
mod tree_sql;
mod trees;
mod walk;

#[cfg(any(test, feature = "test-support"))]
pub mod pass_tests;
#[cfg(any(test, feature = "test-support"))]
pub(crate) mod test_fixture;
#[cfg(test)]
mod upkeep_tests;

pub use options::PurgeOptions;
#[cfg(any(test, feature = "test-support"))]
pub use pinned::PinnedRangeAdmission;
pub use pinned::{
    read_leaf_horizon, read_pinned_ranges, LeafHorizon, PinnedRange, ReadyPartitions,
};
pub use places::PurgePlaces;
#[cfg(any(test, feature = "test-support"))]
pub use report::PurgedCounts;
pub use report::{PurgeEnd, PurgePassReport, RangePurgeOutcome, RangePurged, SealOutcome};

use std::collections::BTreeSet;

use crate::broker::core_rows::StatementLog;
use crate::history::commands::DropOptions;
use crate::history::errors::HistoryError;
use crate::history::outcomes::{contain_unit, PartitionUnit, PartitionUnitFailure, RangeState};
use crate::history::purge::family_one::purge_task_family;
use crate::history::purge::family_two::purge_workflow_family;
use crate::history::purge::leaf_upkeep::{
    ensure_leaf_indexes, first_unattached_leaf, tune_leaf_autovacuum, vacuum_leaves, EmptyPages,
    LeafIndexes,
};
use crate::history::purge::range::{list_purge_ranges, PurgeRange, RangeJob, RangeLeaves};
use crate::history::purge::seal::{seal_range, SealStep};
use crate::history::purge::walk::FamilyOutcome;
use crate::history::retention_clock::count_time_of_retention;
use perennial_core_db::db::CorePool;
use perennial_core_model::core::declarations::RetentionFamily;

/// Runs one purge pass on `pool`, a pool of session connections. It first writes the clock
/// of retention ([`count_time_of_retention`]), from which the server computes each cutoff.
///
/// The pass handles every range that qualifies, oldest first. Each range gets
/// at most `options.max_batches_per_pass` delete transactions and pages of
/// candidates, from its place in `places`; the pass writes the new place back,
/// so the next pass with the same `places` goes on behind it.
///
/// Effects: seals, builds indexes, deletes rows and runs `VACUUM`, each as
/// its own committed unit. It does not close, detach or drop a range. A range
/// or a run that fails is recorded in [`PurgePassReport::failures`], and the
/// pass goes on with the others: the unit that failed rolled back, so no tree
/// is deleted partly (except between the parts of a tree or a run larger than
/// one transaction, whose root goes last).
///
/// Errors: the ranges cannot be read, or the pool is closed
/// ([`HistoryError::Statement`]). A caller that drops the pass leaves each
/// committed unit; the server cancels a running index build or `VACUUM`, and
/// rolls an open delete back.
pub async fn run_purge_pass(
    pool: &CorePool,
    log: StatementLog,
    options: &PurgeOptions,
    places: &mut PurgePlaces,
) -> Result<PurgePassReport, HistoryError> {
    let clock = count_time_of_retention(pool, log, DropOptions::default().feed_keep).await?;
    let ranges = list_purge_ranges(pool, log).await?;
    let qualifying: BTreeSet<i32> = ranges.iter().map(|range| range.range_id).collect();
    places.keep_only(&qualifying);
    let mut report = PurgePassReport {
        time_not_counted: clock.not_counted,
        ..PurgePassReport::default()
    };
    for range in &ranges {
        let failures = &mut report.failures;
        let purge = purge_one_range(pool, log, range, options, places, failures);
        // Boxed: the pass is a step of the recovery turn, which holds the future of each step.
        let purged = Box::pin(purge).await;
        if let Some(outcome) = contain_unit(&mut report.failures, unit_of(range), purged)? {
            report.ranges.push(outcome);
        }
    }
    Ok(report)
}

/// The unit that a failure of `range` is recorded for. Pure.
fn unit_of(range: &PurgeRange) -> PartitionUnit {
    PartitionUnit::Range {
        range_id: range.range_id,
        retention_class_id: range.retention_class_id,
    }
}

/// How the steps before the first delete of a range ended.
enum Prepared {
    /// The range is sealed and every index is valid.
    Ready {
        seal: SealOutcome,
        indexes_built: usize,
    },
    /// The pass over the range ends before a delete.
    Ended(RangePurgeOutcome),
}

/// Checks that the leaves are attached, seals the range, builds the indexes
/// and tunes the autovacuum of the leaves.
async fn prepare_range(
    pool: &CorePool,
    log: StatementLog,
    range: &PurgeRange,
    leaves: &RangeLeaves,
    options: &PurgeOptions,
) -> Result<Prepared, HistoryError> {
    let range_id = range.range_id;
    if let Some(leaf) = first_unattached_leaf(pool, log, leaves).await? {
        return Ok(Prepared::Ended(RangePurgeOutcome::LeafNotAttached {
            range_id,
            leaf,
        }));
    }
    let seal = match seal_range(pool, log, range, leaves).await? {
        SealStep::Ready(seal) => seal,
        SealStep::Closed => {
            return Ok(Prepared::Ended(RangePurgeOutcome::ClosedWithoutLiveWork {
                range_id,
            }));
        }
        SealStep::LockHeldByAnotherSession => {
            return Ok(Prepared::Ended(
                RangePurgeOutcome::SealLockHeldByAnotherSession { range_id },
            ));
        }
        SealStep::NoLongerEligible => {
            return Ok(Prepared::Ended(RangePurgeOutcome::NoLongerEligible {
                range_id,
            }));
        }
    };
    let indexes_built = match ensure_leaf_indexes(pool, log, range, leaves, options).await? {
        LeafIndexes::Ready { built } => built,
        LeafIndexes::WaitingForOlderTransactions { built } => {
            return Ok(Prepared::Ended(
                RangePurgeOutcome::IndexBuildWaitedForOlderTransactions {
                    range_id,
                    seal,
                    indexes_built: built,
                },
            ));
        }
        LeafIndexes::HeldByAnotherWorker { built } => {
            return Ok(Prepared::Ended(
                RangePurgeOutcome::IndexWorkHeldByAnotherWorker {
                    range_id,
                    seal,
                    indexes_built: built,
                },
            ));
        }
    };
    tune_leaf_autovacuum(pool, log, leaves, options).await?;
    Ok(Prepared::Ready {
        seal,
        indexes_built,
    })
}

async fn purge_one_range(
    pool: &CorePool,
    log: StatementLog,
    range: &PurgeRange,
    options: &PurgeOptions,
    places: &mut PurgePlaces,
    failures: &mut Vec<PartitionUnitFailure>,
) -> Result<RangePurgeOutcome, HistoryError> {
    let leaves = RangeLeaves::of(range)?;
    let (seal, indexes_built) = match prepare_range(pool, log, range, &leaves, options).await? {
        Prepared::Ready {
            seal,
            indexes_built,
        } => (seal, indexes_built),
        Prepared::Ended(outcome) => return Ok(outcome),
    };
    let job = RangeJob {
        pool,
        log,
        range,
        leaves: &leaves,
        options,
    };
    let family = match range.family {
        RetentionFamily::Workflow => purge_workflow_family(job, places, failures).await?,
        RetentionFamily::Task => purge_task_family(job, places, failures).await?,
    };
    // The deletes are committed: a failed `VACUUM` does not take their report.
    let vacuumed = vacuum_when_due(job, &family).await;
    let leaves_vacuumed = contain_unit(failures, unit_of(range), vacuumed)?.unwrap_or(0);

    Ok(RangePurgeOutcome::Purged(RangePurged {
        range_id: range.range_id,
        retention_class_id: range.retention_class_id,
        seal,
        indexes_built,
        batches_committed: family.batches_committed,
        counts: family.counts,
        leaves_vacuumed,
        end: family.end,
    }))
}

/// What a vacuum does with the empty pages of a range that a pass read in `state`. Pure.
const fn empty_pages_of(state: RangeState) -> EmptyPages {
    match state {
        // The seal of an open range leaves it pinned, or the pass ends before a delete.
        RangeState::Open | RangeState::Pinned { .. } => EmptyPages::Keep,
        RangeState::Closed { .. } => EmptyPages::GiveBack,
        // The seal refuses both, so no vacuum runs; the lock on a live leaf is never taken.
        RangeState::Detaching { .. } | RangeState::Dropped { .. } => EmptyPages::Keep,
    }
}

/// Vacuums the leaves when the pass deleted at least the row threshold, or
/// read the last candidate and deleted something. Returns the leaves vacuumed.
async fn vacuum_when_due(job: RangeJob<'_>, family: &FamilyOutcome) -> Result<usize, HistoryError> {
    let rows = family.counts.rows;
    let threshold_reached = rows >= job.options.vacuum_row_threshold.get();
    let exhausted_with_deletes = family.end == PurgeEnd::CandidatesExhausted && rows > 0;
    match threshold_reached || exhausted_with_deletes {
        true => {
            let empty_pages = empty_pages_of(job.range.state);
            vacuum_leaves(job.pool, job.log, job.leaves, empty_pages, job.options).await
        }
        false => Ok(0),
    }
}
