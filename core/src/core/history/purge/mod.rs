//! The bounded purge of the ended runs of a pinned leaf.
//!
//! A range closes only when no run of it is open, so one long-lived run keeps
//! the leaf of its birth, and every run that ended in that leaf, until the
//! long-lived run ends. The purge removes the ended trees (workflow family)
//! and the ended plain task runs (task family) of such a leaf once their own
//! retention period has passed, without touching the run that pins it.
//!
//! One pass ([`run_purge_pass`]) walks the qualifying ranges oldest first
//! and stops after the first range that did work. For a range it:
//! 1. checks that every leaf is attached;
//! 2. seals it ([`seal`]): open to pinned with `purged_at` set, under the
//!    tried id range lock, before the first delete;
//! 3. builds the leaf-local indexes and sets the leaf autovacuum
//!    ([`leaf_upkeep`]);
//! 4. deletes pages of ended trees ([`family_two`]) or ended plain task runs
//!    ([`family_one`]) in bounded transactions that wait for no lock;
//! 5. runs `VACUUM (TRUNCATE ON)` on the leaves when enough rows went.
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

mod family_one;
mod family_two;
mod leaf_sql;
mod leaf_upkeep;
mod options;
mod pinned;
mod range;
mod report;
mod seal;
mod tree_sql;
mod trees;

#[cfg(test)]
mod fault_tests;
#[cfg(test)]
mod pinned_tests;
#[cfg(test)]
pub(crate) mod test_fixture;
#[cfg(test)]
mod tests;

pub use options::{
    PurgeOptions, PURGE_BATCH_STATEMENT_COUNT, PURGE_INDEX_WAIT_LIMIT, PURGE_LEAF_UPKEEP_BOUND,
    PURGE_MAX_RANGES_EXAMINED_PER_PASS,
};
pub use pinned::{
    read_leaf_horizon, read_pinned_ranges, LeafHorizon, PinnedRange, PinnedRangeAdmission,
};
pub use report::{
    PurgeEnd, PurgePassReport, PurgedCounts, RangePurgeOutcome, RangePurged, SealOutcome,
};

use crate::broker::core_rows::StatementLog;
use crate::broker::registries::RetentionFamily;
use crate::core::history::errors::HistoryError;
use crate::core::history::purge::family_one::purge_task_family;
use crate::core::history::purge::family_two::{purge_workflow_family, FamilyOutcome};
use crate::core::history::purge::leaf_upkeep::{
    ensure_leaf_indexes, first_unattached_leaf, tune_leaf_autovacuum, vacuum_leaves, LeafIndexes,
};
use crate::core::history::purge::range::{list_purge_ranges, PurgeRange, RangeJob, RangeLeaves};
use crate::core::history::purge::seal::{seal_range, SealStep};
use crate::db::CorePool;

/// Runs one purge pass on `pool`, a pool of session connections.
///
/// The pass examines at most `options.max_ranges_examined_per_pass` ranges,
/// oldest first, and stops after the first one that changed the database
/// (a seal, an index, a delete). Each range gets at most
/// `options.max_batches_per_pass` delete transactions.
///
/// Effects: seals, builds indexes, deletes rows and runs `VACUUM`, each as
/// its own committed unit. It does not close, detach or drop a range.
///
/// Errors: a statement failed ([`HistoryError::Statement`]). The units
/// before it are committed; the unit that failed rolled back, so no tree is
/// deleted partly (except between chunks of a tree larger than one
/// transaction, whose root goes last). The next pass continues.
pub async fn run_purge_pass(
    pool: &CorePool,
    log: StatementLog,
    options: &PurgeOptions,
) -> Result<PurgePassReport, HistoryError> {
    let ranges = list_purge_ranges(pool, log, options.max_ranges_examined_per_pass.get()).await?;
    let mut report = PurgePassReport::default();
    for range in &ranges {
        let outcome = purge_one_range(pool, log, range, options).await?;
        let did_work = outcome.did_work();
        report.ranges.push(outcome);
        if did_work {
            break;
        }
    }
    Ok(report)
}

async fn purge_one_range(
    pool: &CorePool,
    log: StatementLog,
    range: &PurgeRange,
    options: &PurgeOptions,
) -> Result<RangePurgeOutcome, HistoryError> {
    let leaves = RangeLeaves::of(range)?;
    if let Some(leaf) = first_unattached_leaf(pool, log, &leaves).await? {
        return Ok(RangePurgeOutcome::LeafNotAttached {
            range_id: range.range_id,
            leaf,
        });
    }
    let seal = match seal_range(pool, log, range, &leaves).await? {
        SealStep::Ready(seal) => seal,
        SealStep::Closed => {
            return Ok(RangePurgeOutcome::ClosedWithoutLiveWork {
                range_id: range.range_id,
            });
        }
        SealStep::LockHeldByAnotherSession => {
            return Ok(RangePurgeOutcome::SealLockHeldByAnotherSession {
                range_id: range.range_id,
            });
        }
        SealStep::NoLongerEligible => {
            return Ok(RangePurgeOutcome::NoLongerEligible {
                range_id: range.range_id,
            });
        }
    };

    let indexes_built = match ensure_leaf_indexes(pool, log, range, &leaves, options).await? {
        LeafIndexes::Ready { built } => built,
        LeafIndexes::WaitingForOlderTransactions { built } => {
            return Ok(RangePurgeOutcome::IndexBuildWaitedForOlderTransactions {
                range_id: range.range_id,
                seal,
                indexes_built: built,
            });
        }
    };
    tune_leaf_autovacuum(pool, log, &leaves, options.leaf_upkeep_bound).await?;

    let job = RangeJob {
        pool,
        log,
        range,
        leaves: &leaves,
        options,
    };
    let family = match range.family {
        RetentionFamily::Workflow => purge_workflow_family(job).await?,
        RetentionFamily::Task => purge_task_family(job).await?,
    };
    let leaves_vacuumed = vacuum_when_due(job, &family).await?;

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

/// Vacuums the leaves when the pass deleted at least the row threshold, or
/// read every candidate and deleted something. Returns the leaves vacuumed.
async fn vacuum_when_due(job: RangeJob<'_>, family: &FamilyOutcome) -> Result<usize, HistoryError> {
    let rows = family.counts.rows;
    let threshold_reached = rows >= job.options.vacuum_row_threshold.get();
    let exhausted_with_deletes = family.end == PurgeEnd::CandidatesExhausted && rows > 0;
    match threshold_reached || exhausted_with_deletes {
        true => vacuum_leaves(job.pool, job.log, job.leaves, job.options.leaf_upkeep_bound).await,
        false => Ok(0),
    }
}
