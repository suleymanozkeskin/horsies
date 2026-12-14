//! Coverage and open-leaf analysis entry points for partition maintenance.

use std::num::NonZeroU32;
use std::time::Duration;

use crate::broker::core_rows::StatementLog;
use crate::core::history::commands::{AnalyzeOptions, CloseOptions, CoverageOptions, DropOptions};
use crate::core::history::errors::HistoryError;
#[cfg(test)]
use crate::core::history::outcomes::AnalyzePassReport;
use crate::core::history::outcomes::{
    CoveragePassReport, MaintenancePassReport, PartitionSubStep, SubStepFailure,
};
use crate::core::history::partitions::{manager, retirement};
use crate::db::CorePool;

/// Lock wait per lock step during leaf creation; paired with
/// [`LEAF_CREATE_LOCK_STEPS`] to bound a leaf-creation work unit.
pub(crate) const LEAF_CREATE_LOCK_WAIT: Duration = Duration::from_secs(2);

/// Number of lock steps accounted for in one leaf-creation unit bound.
pub(crate) const LEAF_CREATE_LOCK_STEPS: NonZeroU32 = match NonZeroU32::new(5) {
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

#[cfg(test)]
/// Runs the one-time 32-page `ANALYZE` pass on attached open and forever leaves.
pub async fn analyze_grown_open_leaves(
    pool: &CorePool,
    log: StatementLog,
    options: &AnalyzeOptions,
) -> Result<AnalyzePassReport, HistoryError> {
    manager::analyze_grown_open_leaves(pool, log, options).await
}

/// Keeps the report of a sub-step that ran, or records the failure of one
/// that did not and keeps its default report, so the next sub-step runs.
///
/// Errors: the failure itself when its pool is closed; every later sub-step
/// would fail the same way.
fn settle_sub_step<T: Default>(
    failed_sub_steps: &mut Vec<SubStepFailure>,
    sub_step: PartitionSubStep,
    result: Result<T, HistoryError>,
) -> Result<T, HistoryError> {
    match result {
        Ok(report) => Ok(report),
        Err(error) if error.pool_is_closed() => Err(error),
        Err(error) => {
            failed_sub_steps.push(SubStepFailure {
                sub_step,
                cause: error.to_string(),
            });
            Ok(T::default())
        }
    }
}

/// Runs one full partition maintenance pass in order: coverage, close, drop,
/// and 32-page open-leaf `ANALYZE`. Each sub-step runs on its own, with
/// coverage first: a failed sub-step is recorded in
/// [`MaintenancePassReport::failed_sub_steps`] and the next one runs. A unit
/// inside a sub-step (a class, a leaf, a range) is contained the same way, in
/// the `failures` of its report.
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
    let mut failed_sub_steps = Vec::new();
    let coverage = settle_sub_step(
        &mut failed_sub_steps,
        PartitionSubStep::Coverage,
        manager::ensure_partition_coverage(pool, log, coverage_options).await,
    )?;
    let close = settle_sub_step(
        &mut failed_sub_steps,
        PartitionSubStep::Close,
        retirement::close_eligible_ranges(pool, log, close_options).await,
    )?;
    let drop = settle_sub_step(
        &mut failed_sub_steps,
        PartitionSubStep::Drop,
        retirement::drop_expired_ranges(pool, log, drop_options).await,
    )?;
    let analyze = settle_sub_step(
        &mut failed_sub_steps,
        PartitionSubStep::Analyze,
        manager::analyze_grown_open_leaves(pool, log, analyze_options).await,
    )?;

    Ok(MaintenancePassReport {
        coverage,
        close,
        drop,
        analyze,
        failed_sub_steps,
    })
}
