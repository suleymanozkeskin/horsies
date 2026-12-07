//! Range close and expired-partition drop entry points.

use crate::broker::core_rows::StatementLog;
use crate::core::history::commands::{CloseOptions, DropOptions};
use crate::core::history::errors::HistoryError;
use crate::core::history::outcomes::{ClosePassReport, DropPassReport, FeedLeafDropOutcome};
use crate::core::history::partitions::retirement;
use crate::db::CorePool;
use crate::worker::recovery::fence::{Fenced, PassFence};

/// Runs one non-blocking close pass across eligible open and pinned ranges.
pub async fn close_eligible_ranges(
    pool: &CorePool,
    log: StatementLog,
    options: &CloseOptions,
) -> Result<ClosePassReport, HistoryError> {
    retirement::close_eligible_ranges(pool, log, options).await
}

/// Runs one close pass under `fence`.
pub(crate) async fn close_eligible_ranges_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    options: &CloseOptions,
    fence: &F,
) -> Result<Fenced<ClosePassReport, F::Refusal>, HistoryError> {
    retirement::close_eligible_ranges_under(pool, log, options, fence).await
}

/// Drops expired fact ranges and expired feed leaves, finalizing pending
/// detaches first.
pub async fn drop_expired_ranges(
    pool: &CorePool,
    log: StatementLog,
    options: &DropOptions,
) -> Result<DropPassReport, HistoryError> {
    retirement::drop_expired_ranges(pool, log, options).await
}

/// Drops expired fact ranges and expired feed leaves under `fence`.
pub(crate) async fn drop_expired_ranges_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    options: &DropOptions,
    fence: &F,
) -> Result<Fenced<DropPassReport, F::Refusal>, HistoryError> {
    retirement::drop_expired_ranges_under(pool, log, options, fence).await
}

/// Drops expired feed leaves alone.
pub async fn drop_expired_feed_leaves(
    pool: &CorePool,
    log: StatementLog,
    options: &DropOptions,
) -> Result<Vec<FeedLeafDropOutcome>, HistoryError> {
    retirement::drop_expired_feed_leaves(pool, log, options).await
}

/// Drops expired feed leaves under `fence`.
pub(crate) async fn drop_expired_feed_leaves_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    options: &DropOptions,
    fence: &F,
) -> Result<Fenced<Vec<FeedLeafDropOutcome>, F::Refusal>, HistoryError> {
    retirement::drop_expired_feed_leaves_under(pool, log, options, fence).await
}
