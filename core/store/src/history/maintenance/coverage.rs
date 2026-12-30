//! Coverage and open-leaf analysis entry points for partition maintenance.

use std::num::NonZeroU32;
use std::time::Duration;

use crate::broker::core_rows::StatementLog;
use crate::history::commands::{AnalyzeOptions, CloseOptions, CoverageOptions, DropOptions};
use crate::history::errors::HistoryError;
#[cfg(any(test, feature = "test-support"))]
use crate::history::outcomes::AnalyzePassReport;
use crate::history::outcomes::{CoveragePassReport, MaintenancePassReport, SubStepOutcome};
use crate::history::partitions::{manager, retirement};
use perennial_core_db::db::CorePool;

/// Lock wait per lock step during leaf creation; paired with
/// [`LEAF_CREATE_LOCK_STEPS`] to bound a leaf-creation work unit.
pub(crate) const LEAF_CREATE_LOCK_WAIT: Duration = Duration::from_secs(2);

/// Number of lock steps accounted for in one leaf-creation unit bound: the DDL lock of
/// the leaf, the four DDL statements, and the row of the id range, which records the loss
/// of a leaf.
pub(crate) const LEAF_CREATE_LOCK_STEPS: NonZeroU32 = match NonZeroU32::new(6) {
    Some(steps) => steps,
    None => panic!("leaf creation lock steps must be positive"),
};

/// Runs one partition coverage pass across all registered retention classes
/// and (when initialized) the event feed.
pub async fn ensure_partition_coverage(
    pool: &CorePool,
    log: StatementLog,
    options: &CoverageOptions,
) -> Result<CoveragePassReport, HistoryError> {
    manager::ensure_partition_coverage(pool, log, options).await
}

/// Runs one partition coverage pass for worker boot, waiting up to the pool's
/// boot work deadline when another worker holds a DDL lock, then re-reading
/// the relation's attach state.
pub async fn ensure_partition_coverage_at_boot(
    pool: &CorePool,
    log: StatementLog,
    options: &CoverageOptions,
) -> Result<CoveragePassReport, HistoryError> {
    manager::ensure_partition_coverage_at_boot(pool, log, options).await
}

#[cfg(any(test, feature = "test-support"))]
/// Runs the one-time 32-page `ANALYZE` pass on attached open and forever leaves.
pub async fn analyze_grown_open_leaves(
    pool: &CorePool,
    log: StatementLog,
    options: &AnalyzeOptions,
) -> Result<AnalyzePassReport, HistoryError> {
    manager::analyze_grown_open_leaves(pool, log, options).await
}

/// Settles one sub-step of [`run_maintenance_pass`]: moves the report into
/// [`SubStepOutcome::Done`] on success or the typed error into
/// [`SubStepOutcome::Failed`] on a non-pool-closed failure.
///
/// Errors: the failure itself when its pool is closed; every later sub-step
/// would fail the same way.
fn settle_sub_step<T>(result: Result<T, HistoryError>) -> Result<SubStepOutcome<T>, HistoryError> {
    match result {
        Ok(report) => Ok(SubStepOutcome::Done(report)),
        Err(error) if error.pool_is_closed() => Err(error),
        Err(error) => Ok(SubStepOutcome::Failed(error)),
    }
}

/// Runs one full partition maintenance pass in order: coverage, close, drop,
/// and 32-page open-leaf `ANALYZE`. Each sub-step runs on its own, with
/// coverage first: a failed sub-step is stored as [`SubStepOutcome::Failed`]
/// with its typed [`HistoryError`] and the next one runs. A unit inside a
/// sub-step (a class, a leaf, a range) is contained the same way, in the
/// `failures` of its report.
///
/// Errors: [`HistoryError`] only when the pool is closed. The sub-steps
/// before it committed their own work.
pub async fn run_maintenance_pass(
    pool: &CorePool,
    log: StatementLog,
    coverage_options: &CoverageOptions,
    close_options: &CloseOptions,
    drop_options: &DropOptions,
    analyze_options: &AnalyzeOptions,
) -> Result<MaintenancePassReport, HistoryError> {
    let coverage =
        settle_sub_step(manager::ensure_partition_coverage(pool, log, coverage_options).await)?;
    let close = settle_sub_step(retirement::close_eligible_ranges(pool, log, close_options).await)?;
    let drop = settle_sub_step(retirement::drop_expired_ranges(pool, log, drop_options).await)?;
    let analyze =
        settle_sub_step(manager::analyze_grown_open_leaves(pool, log, analyze_options).await)?;

    Ok(MaintenancePassReport {
        coverage,
        close,
        drop,
        analyze,
    })
}
