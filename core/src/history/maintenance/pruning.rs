//! Range close and expired-partition drop entry points.

#[cfg(any(test, feature = "test-support"))]
use crate::broker::core_rows::StatementLog;
#[cfg(any(test, feature = "test-support"))]
use crate::history::commands::{CloseOptions, DropOptions};
#[cfg(any(test, feature = "test-support"))]
use crate::history::errors::HistoryError;
#[cfg(any(test, feature = "test-support"))]
use crate::history::outcomes::{ClosePassReport, DropPassReport, FeedLeafDropOutcome};
#[cfg(any(test, feature = "test-support"))]
use crate::history::partitions::retirement;
#[cfg(any(test, feature = "test-support"))]
use perennial_core_db::db::CorePool;

#[cfg(any(test, feature = "test-support"))]
/// Runs one non-blocking close pass across eligible open and pinned ranges.
pub async fn close_eligible_ranges(
    pool: &CorePool,
    log: StatementLog,
    options: &CloseOptions,
) -> Result<ClosePassReport, HistoryError> {
    retirement::close_eligible_ranges(pool, log, options).await
}

#[cfg(any(test, feature = "test-support"))]
/// Drops expired fact ranges and expired feed leaves, finalizing pending
/// detaches first.
pub async fn drop_expired_ranges(
    pool: &CorePool,
    log: StatementLog,
    options: &DropOptions,
) -> Result<DropPassReport, HistoryError> {
    retirement::drop_expired_ranges(pool, log, options).await
}

#[cfg(any(test, feature = "test-support"))]
/// Drops expired feed leaves alone.
///
/// Errors: the failure of the first leaf that did not drop.
pub async fn drop_expired_feed_leaves(
    pool: &CorePool,
    log: StatementLog,
    options: &DropOptions,
) -> Result<Vec<FeedLeafDropOutcome>, HistoryError> {
    let dropped = retirement::drop_expired_feed_leaves(pool, log, options).await?;
    match dropped.failures.into_iter().next() {
        Some(failure) => Err(failure.error),
        None => Ok(dropped.outcomes),
    }
}
