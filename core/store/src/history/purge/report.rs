//! What a purge pass did, per range.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use crate::history::outcomes::PartitionUnitFailure;

/// How the pass found the range before its first delete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SealOutcome {
    /// The pass moved the range from open to pinned (`state = 5`): live work
    /// keeps the range, so external admission is refused from now on.
    SealedPinned,
    /// The pass marked a long-closed range (`state = 2`) for purge.
    MarkedClosedRange,
    /// The range was already purging (`state = 5`, or `state = 2` with
    /// `purged_at` set): no seal was needed.
    AlreadyPurging,
}

/// How a range pass ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PurgeEnd {
    /// The pass read the last candidate of the range: the next pass starts at
    /// the first candidate again.
    CandidatesExhausted,
    /// The pass spent its batch or page bound; more may qualify, and the next
    /// pass goes on behind the last candidate that this one handled.
    BoundSpent,
    /// Another session holds the id range lock (a close, a drop, an
    /// admission, or another purge); a delete transaction wrote nothing.
    RangeLockHeldByAnotherSession,
    /// The range left the states that a purge handles (a drop began); a
    /// delete transaction wrote nothing.
    RangeLeftPurgeStates,
}

/// The rows that one range pass removed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PurgedCounts {
    /// Root workflow trees deleted whole, or whose last chunk was deleted.
    pub trees: usize,
    /// Workflow runs deleted.
    pub workflow_runs: usize,
    /// Workflow-owned task runs deleted.
    pub workflow_owned_task_runs: usize,
    /// Plain task runs deleted.
    pub plain_task_runs: usize,
    /// Rows deleted over all fact tables of the leaves.
    pub rows: u64,
    /// Candidate trees or task runs that stayed because a check failed (a
    /// live entry, a run inside its retention window, a lock held by
    /// another session).
    pub kept: usize,
}

impl PurgedCounts {
    /// The sum of two counts. Pure.
    pub fn plus(self, other: PurgedCounts) -> PurgedCounts {
        PurgedCounts {
            trees: self.trees + other.trees,
            workflow_runs: self.workflow_runs + other.workflow_runs,
            workflow_owned_task_runs: self.workflow_owned_task_runs
                + other.workflow_owned_task_runs,
            plain_task_runs: self.plain_task_runs + other.plain_task_runs,
            rows: self.rows + other.rows,
            kept: self.kept + other.kept,
        }
    }
}

/// What the pass did on one range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RangePurgeOutcome {
    /// The seal could not take the id range lock; nothing was written.
    SealLockHeldByAnotherSession { range_id: i32 },
    /// The seal found no live work: it closed the range (`state = 2`)
    /// instead of pinning it, and deleted nothing.
    ClosedWithoutLiveWork { range_id: i32 },
    /// The range no longer qualified when the seal ran (its state moved).
    NoLongerEligible { range_id: i32 },
    /// A leaf of the range is not attached: nothing to purge.
    LeafNotAttached { range_id: i32, leaf: String },
    /// An index build waited for an older transaction of the database
    /// longer than the wait limit and was cancelled; the range is purged at
    /// a later pass, once no old transaction is open.
    IndexBuildWaitedForOlderTransactions {
        range_id: i32,
        seal: SealOutcome,
        indexes_built: usize,
    },
    /// Another worker builds or drops an index of a leaf of the range; the
    /// range is purged at a later pass, once that work ended.
    IndexWorkHeldByAnotherWorker {
        range_id: i32,
        seal: SealOutcome,
        indexes_built: usize,
    },
    /// The pass purged the range.
    Purged(RangePurged),
}

/// The pass over one range that reached its delete step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangePurged {
    pub range_id: i32,
    pub retention_class_id: i16,
    pub seal: SealOutcome,
    /// Leaf-local indexes that the pass built (dropped first when invalid).
    pub indexes_built: usize,
    /// Delete transactions that committed.
    pub batches_committed: usize,
    pub counts: PurgedCounts,
    /// Leaves that the pass vacuumed.
    pub leaves_vacuumed: usize,
    pub end: PurgeEnd,
}

impl RangePurgeOutcome {
    /// Whether the pass changed the database for this range (a seal, an
    /// index, a deleted row). Pure.
    pub fn did_work(&self) -> bool {
        match self {
            RangePurgeOutcome::ClosedWithoutLiveWork { .. } => true,
            RangePurgeOutcome::Purged(purged) => {
                purged.seal != SealOutcome::AlreadyPurging
                    || purged.indexes_built > 0
                    || purged.counts.rows > 0
            }
            RangePurgeOutcome::IndexBuildWaitedForOlderTransactions {
                seal,
                indexes_built,
                ..
            }
            | RangePurgeOutcome::IndexWorkHeldByAnotherWorker {
                seal,
                indexes_built,
                ..
            } => *seal != SealOutcome::AlreadyPurging || *indexes_built > 0,
            RangePurgeOutcome::SealLockHeldByAnotherSession { .. }
            | RangePurgeOutcome::NoLongerEligible { .. }
            | RangePurgeOutcome::LeafNotAttached { .. } => false,
        }
    }
}

/// The report of one purge pass: the ranges that it examined, in order.
#[derive(Debug, Default)]
pub struct PurgePassReport {
    pub ranges: Vec<RangePurgeOutcome>,
    /// The length of the gaps that retention does not count at this pass.
    pub time_not_counted: Duration,
    /// The ranges, and the single runs, whose purge failed; the pass went on
    /// with the others.
    pub failures: Vec<PartitionUnitFailure>,
}

impl PurgePassReport {
    /// Whether the pass stopped at the bound of a range, so more of its ended runs
    /// can wait. Each pass goes on behind the last run that it handled, so passes
    /// that follow each other at once come to the end of the range. Pure.
    pub fn stopped_at_a_bound(&self) -> bool {
        self.ranges.iter().any(|outcome| match outcome {
            RangePurgeOutcome::Purged(purged) => match purged.end {
                PurgeEnd::BoundSpent => true,
                PurgeEnd::CandidatesExhausted
                | PurgeEnd::RangeLockHeldByAnotherSession
                | PurgeEnd::RangeLeftPurgeStates => false,
            },
            RangePurgeOutcome::SealLockHeldByAnotherSession { .. }
            | RangePurgeOutcome::ClosedWithoutLiveWork { .. }
            | RangePurgeOutcome::NoLongerEligible { .. }
            | RangePurgeOutcome::LeafNotAttached { .. }
            | RangePurgeOutcome::IndexBuildWaitedForOlderTransactions { .. }
            | RangePurgeOutcome::IndexWorkHeldByAnotherWorker { .. } => false,
        })
    }

    /// The sum of the counts of every purged range of the pass. Pure.
    pub fn totals(&self) -> PurgedCounts {
        self.ranges
            .iter()
            .fold(PurgedCounts::default(), |total, outcome| match outcome {
                RangePurgeOutcome::Purged(purged) => total.plus(purged.counts),
                RangePurgeOutcome::SealLockHeldByAnotherSession { .. }
                | RangePurgeOutcome::ClosedWithoutLiveWork { .. }
                | RangePurgeOutcome::NoLongerEligible { .. }
                | RangePurgeOutcome::LeafNotAttached { .. }
                | RangePurgeOutcome::IndexBuildWaitedForOlderTransactions { .. }
                | RangePurgeOutcome::IndexWorkHeldByAnotherWorker { .. } => total,
            })
    }
}
