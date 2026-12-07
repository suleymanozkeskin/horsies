//! Coverage and open-leaf analysis entry points for partition maintenance.

use std::num::NonZeroU32;
use std::time::Duration;

use crate::broker::core_rows::StatementLog;
use crate::core::history::commands::{AnalyzeOptions, CloseOptions, CoverageOptions, DropOptions};
use crate::core::history::errors::HistoryError;
use crate::core::history::outcomes::{
    AnalyzePassReport, CoveragePassReport, MaintenancePassReport,
};
use crate::core::history::partitions::{manager, retirement};
use crate::db::CorePool;
use crate::worker::recovery::fence::{Fenced, PassFence, Unfenced};

/// Lock wait per lock step during leaf creation; paired with
/// [`LEAF_CREATE_LOCK_STEPS`] to bound a leaf-creation work unit in the reaper
/// gate timing.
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

/// Runs one partition coverage pass under `fence`.
pub(crate) async fn ensure_partition_coverage_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    options: &CoverageOptions,
    fence: &F,
) -> Result<Fenced<CoveragePassReport, F::Refusal>, HistoryError> {
    manager::ensure_partition_coverage_under(pool, log, options, fence).await
}

/// Runs the one-time 32-page `ANALYZE` pass on attached open and forever leaves.
pub async fn analyze_grown_open_leaves(
    pool: &CorePool,
    log: StatementLog,
    options: &AnalyzeOptions,
) -> Result<AnalyzePassReport, HistoryError> {
    manager::analyze_grown_open_leaves(pool, log, options).await
}

/// Runs the one-time 32-page `ANALYZE` pass under `fence`.
pub(crate) async fn analyze_grown_open_leaves_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    options: &AnalyzeOptions,
    fence: &F,
) -> Result<Fenced<AnalyzePassReport, F::Refusal>, HistoryError> {
    manager::analyze_grown_open_leaves_under(pool, log, options, fence).await
}

/// Runs one full partition maintenance pass in order: coverage, close, drop,
/// and 32-page open-leaf `ANALYZE`.
pub async fn run_maintenance_pass(
    pool: &CorePool,
    log: StatementLog,
    coverage_options: &CoverageOptions,
    close_options: &CloseOptions,
    drop_options: &DropOptions,
    analyze_options: &AnalyzeOptions,
) -> Result<MaintenancePassReport, HistoryError> {
    run_maintenance_pass_under(
        pool,
        log,
        coverage_options,
        close_options,
        drop_options,
        analyze_options,
        &Unfenced,
    )
    .await
    .map(Fenced::ran)
}

/// Runs one full partition maintenance pass under `fence`.
pub(crate) async fn run_maintenance_pass_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    coverage_options: &CoverageOptions,
    close_options: &CloseOptions,
    drop_options: &DropOptions,
    analyze_options: &AnalyzeOptions,
    fence: &F,
) -> Result<Fenced<MaintenancePassReport, F::Refusal>, HistoryError> {
    let coverage =
        match manager::ensure_partition_coverage_under(pool, log, coverage_options, fence).await? {
            Fenced::Ran(report) => report,
            Fenced::Stopped(refusal) => return Ok(Fenced::Stopped(refusal)),
        };
    let close =
        match retirement::close_eligible_ranges_under(pool, log, close_options, fence).await? {
            Fenced::Ran(report) => report,
            Fenced::Stopped(refusal) => return Ok(Fenced::Stopped(refusal)),
        };
    let drop = match retirement::drop_expired_ranges_under(pool, log, drop_options, fence).await? {
        Fenced::Ran(report) => report,
        Fenced::Stopped(refusal) => return Ok(Fenced::Stopped(refusal)),
    };
    let analyze =
        match manager::analyze_grown_open_leaves_under(pool, log, analyze_options, fence).await? {
            Fenced::Ran(report) => report,
            Fenced::Stopped(refusal) => return Ok(Fenced::Stopped(refusal)),
        };

    Ok(Fenced::Ran(MaintenancePassReport {
        coverage,
        close,
        drop,
        analyze,
    }))
}
