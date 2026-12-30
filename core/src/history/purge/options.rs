//! The bounds of one purge pass.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::num::{NonZeroU32, NonZeroU64};
use std::time::Duration;

use perennial_core_model::core::defaults::{
    PURGE_FAMILY1_RUNS_PER_BATCH, PURGE_MAX_BATCHES_PER_PASS, PURGE_ROWS_PER_DELETE,
    PURGE_TASK_RUNS_PER_BATCH, PURGE_TREES_PER_BATCH, PURGE_TX_STATEMENT_TIMEOUT_SECS,
    PURGE_VACUUM_ROW_THRESHOLD, PURGE_WORKFLOW_RUNS_PER_BATCH,
};

/// The bound of one unit of leaf upkeep (one index build, one `VACUUM`, one
/// storage setting), and the `statement_timeout` of its statement. A build
/// that does not end within it is cancelled and leaves an invalid index, which
/// the next pass drops and builds again.
pub const PURGE_LEAF_UPKEEP_BOUND: Duration = Duration::from_secs(3_600);

/// The longest that a statement of the leaf upkeep waits for one lock (its
/// `lock_timeout`). `CREATE INDEX CONCURRENTLY` and `DROP INDEX CONCURRENTLY`
/// wait for every transaction of the database that started before them,
/// whatever table it uses; a build that waits longer is cancelled (its index
/// stays invalid) and the pass reports it, so a long transaction of the app
/// holds a pass at one range for this time at most.
pub const PURGE_INDEX_WAIT_LIMIT: Duration = Duration::from_secs(30);

/// The most statements of one purge delete transaction: the lock, the
/// verification, the member read and the deletes. The bound of the whole
/// transaction is this count times the statement timeout.
pub const PURGE_BATCH_STATEMENT_COUNT: u32 = 24;

/// A positive count from a constant of `perennial_core_model::core::defaults`. A zero
/// constant is a defect of the build: it stops the compile.
const fn positive(value: u32) -> NonZeroU32 {
    match NonZeroU32::new(value) {
        Some(count) => count,
        None => panic!("a purge bound constant must be positive"),
    }
}

/// The bounds of one purge pass. Every count is positive: a pass cannot be
/// configured to do nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PurgeOptions {
    /// The most root trees packed into one delete transaction.
    pub trees_per_batch: NonZeroU32,
    /// The most workflow runs (one advisory lock each) in one delete
    /// transaction. Also the size of a chunk of a tree that is larger.
    pub workflow_runs_per_batch: NonZeroU32,
    /// The most workflow-owned task runs in one delete transaction.
    pub task_runs_per_batch: NonZeroU32,
    /// The most plain task runs in one delete transaction.
    pub plain_task_runs_per_batch: NonZeroU32,
    /// The most rows of one run in one delete transaction, once the server
    /// cancelled the delete of the whole run.
    pub rows_per_delete: NonZeroU32,
    /// The most delete transactions, committed or refused, and the most
    /// candidate pages, that one range gets in one pass.
    pub max_batches_per_pass: NonZeroU32,
    /// The `statement_timeout` of each statement of a delete transaction.
    pub batch_statement_timeout: Duration,
    /// The bound of one unit of leaf upkeep.
    pub leaf_upkeep_bound: Duration,
    /// The longest that a statement of the leaf upkeep waits for one lock: an
    /// index build waits for older transactions.
    pub index_wait_limit: Duration,
    /// The deleted rows of a leaf after which the pass runs `VACUUM`.
    pub vacuum_row_threshold: NonZeroU64,
}

impl Default for PurgeOptions {
    fn default() -> Self {
        Self {
            trees_per_batch: positive(PURGE_TREES_PER_BATCH),
            workflow_runs_per_batch: positive(PURGE_WORKFLOW_RUNS_PER_BATCH),
            task_runs_per_batch: positive(PURGE_TASK_RUNS_PER_BATCH),
            plain_task_runs_per_batch: positive(PURGE_FAMILY1_RUNS_PER_BATCH),
            rows_per_delete: positive(PURGE_ROWS_PER_DELETE),
            max_batches_per_pass: positive(PURGE_MAX_BATCHES_PER_PASS),
            batch_statement_timeout: Duration::from_secs(PURGE_TX_STATEMENT_TIMEOUT_SECS),
            leaf_upkeep_bound: PURGE_LEAF_UPKEEP_BOUND,
            index_wait_limit: PURGE_INDEX_WAIT_LIMIT,
            vacuum_row_threshold: match NonZeroU64::new(PURGE_VACUUM_ROW_THRESHOLD) {
                Some(threshold) => threshold,
                None => panic!("the purge vacuum threshold must be positive"),
            },
        }
    }
}

impl PurgeOptions {
    /// The bound of one delete transaction: the statement timeout of each of
    /// its [`PURGE_BATCH_STATEMENT_COUNT`] statements. Pure.
    pub fn batch_unit_bound(&self) -> Duration {
        self.batch_statement_timeout
            .saturating_mul(PURGE_BATCH_STATEMENT_COUNT)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_bounds_are_the_constants_of_the_engine() {
        let options = PurgeOptions::default();
        assert_eq!(options.trees_per_batch.get(), 64);
        assert_eq!(options.workflow_runs_per_batch.get(), 256);
        assert_eq!(options.task_runs_per_batch.get(), 2_048);
        assert_eq!(options.plain_task_runs_per_batch.get(), 512);
        assert_eq!(options.rows_per_delete.get(), 100_000);
        assert_eq!(options.max_batches_per_pass.get(), 32);
        assert_eq!(options.batch_statement_timeout, Duration::from_secs(10));
        assert_eq!(options.vacuum_row_threshold.get(), 10_000);
        assert_eq!(options.batch_unit_bound(), Duration::from_secs(240));
    }
}
