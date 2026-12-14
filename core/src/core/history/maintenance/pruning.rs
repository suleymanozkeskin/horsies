//! Range close and expired-partition drop entry points.

#[cfg(test)]
use crate::broker::core_rows::StatementLog;
#[cfg(test)]
use crate::core::history::commands::{CloseOptions, DropOptions};
#[cfg(test)]
use crate::core::history::errors::HistoryError;
#[cfg(test)]
use crate::core::history::outcomes::{ClosePassReport, DropPassReport, FeedLeafDropOutcome};
#[cfg(test)]
use crate::core::history::partitions::retirement;
#[cfg(test)]
use crate::db::CorePool;

#[cfg(test)]
/// Runs one non-blocking close pass across eligible open and pinned ranges.
pub async fn close_eligible_ranges(
    pool: &CorePool,
    log: StatementLog,
    options: &CloseOptions,
) -> Result<ClosePassReport, HistoryError> {
    retirement::close_eligible_ranges(pool, log, options).await
}

#[cfg(test)]
/// Drops expired fact ranges and expired feed leaves, finalizing pending
/// detaches first.
pub async fn drop_expired_ranges(
    pool: &CorePool,
    log: StatementLog,
    options: &DropOptions,
) -> Result<DropPassReport, HistoryError> {
    retirement::drop_expired_ranges(pool, log, options).await
}

#[cfg(test)]
/// Drops expired feed leaves alone.
pub async fn drop_expired_feed_leaves(
    pool: &CorePool,
    log: StatementLog,
    options: &DropOptions,
) -> Result<Vec<FeedLeafDropOutcome>, HistoryError> {
    let dropped = retirement::drop_expired_feed_leaves(pool, log, options).await?;
    match dropped.failures.first() {
        Some(failure) => Err(HistoryError::contract(format!(
            "a feed leaf failed to drop: {failure:?}"
        ))),
        None => Ok(dropped.outcomes),
    }
}
