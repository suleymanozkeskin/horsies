//! Broker-layer entry points for partition maintenance on a session-capable
//! [`CorePool`].
//!
//! Covers all five partition management primitives without depending on higher-
//! level broker handles:
//! - [`ensure_partition_coverage`]: aligned fact-table leaf creation and
//!   non-blocking attach (`SHARE UPDATE EXCLUSIVE`), forever class leaves,
//!   `horsies_partition_ranges` catalog rows, and `horsies_feed_make_leaf`.
//! - [`admit_id_ranges`] / [`lookup_range_for_id`] / [`range_absence_reason`]:
//!   creator range admission (`horsies_id_range_admit`) and absence attribution.
//! - [`close_eligible_ranges`]: zero-wait tried advisory lock close
//!   (`pg_try_advisory_xact_lock`) with single post-lock probe statement.
//! - [`drop_expired_ranges`] / [`drop_expired_feed_leaves`]: concurrent detach
//!   with session `lock_timeout`, pending `DETACH FINALIZE` recovery, live-work
//!   re-probes, leaf drop, and permanent `state = 4` / `state = 3` catalog rows.
//! - [`analyze_grown_open_leaves`]: one-time `ANALYZE` on open/forever leaves
//!   once they reach at least 32 heap pages (256 KiB).

use crate::broker::core_rows::StatementLog;
use crate::core::history::commands::{AnalyzeOptions, CloseOptions, CoverageOptions, DropOptions};
use crate::core::history::errors::HistoryError;
use crate::core::history::maintenance::{coverage, pruning};
use crate::core::history::outcomes::{
    AnalyzePassReport, ClosePassReport, CoveragePassReport, DropPassReport, FeedLeafDropOutcome,
    MaintenancePassReport, PartitionRangeRow, RangeAbsenceReason,
};
use crate::core::history::partitions::catalog;
use crate::db::{CorePool, Transaction, WorkDeadline};
use crate::worker::recovery::fence::{Fenced, PassFence};

use uuid::Uuid;

#[cfg(test)]
mod tests;

/// Runs one partition coverage pass on `pool` (aligned period leaves, forever
/// class leaves, catalog rows, and feed leaves when `horsies_feed_counter` is
/// initialized).
pub async fn ensure_partition_coverage(
    pool: &CorePool,
    log: StatementLog,
    options: &CoverageOptions,
) -> Result<CoveragePassReport, HistoryError> {
    coverage::ensure_partition_coverage(pool, log, options).await
}

/// Runs one partition coverage pass on `pool` under `fence`.
pub(crate) async fn ensure_partition_coverage_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    options: &CoverageOptions,
    fence: &F,
) -> Result<Fenced<CoveragePassReport, F::Refusal>, HistoryError> {
    coverage::ensure_partition_coverage_under(pool, log, options, fence).await
}

/// Admits one or more `range_id` values inside `tx` via
/// `horsies_id_range_admit($1::integer[])`, returning any ranges not in
/// `state = 1`.
pub async fn admit_id_ranges(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    range_ids: &[i32],
    deadline: WorkDeadline,
) -> Result<Vec<i32>, HistoryError> {
    catalog::admit_id_ranges(tx, log, range_ids, deadline).await
}

/// Admits one or more `range_id` values inside a [`tokio_postgres::Transaction`].
pub async fn admit_id_ranges_in_pg_tx(
    tx: &tokio_postgres::Transaction<'_>,
    range_ids: &[i32],
) -> Result<Vec<i32>, HistoryError> {
    catalog::admit_id_ranges_in_pg_tx(tx, range_ids).await
}

/// Admits one or more `range_id` values directly on a [`tokio_postgres::Client`].
pub async fn admit_id_ranges_on_client(
    client: &tokio_postgres::Client,
    range_ids: &[i32],
) -> Result<Vec<i32>, HistoryError> {
    catalog::admit_id_ranges_on_client(client, range_ids).await
}

/// Looks up the `horsies_partition_ranges` row covering `(retention_class_id, id)`.
pub async fn lookup_range_for_id(
    pool: &CorePool,
    log: StatementLog,
    retention_class_id: i16,
    id: Uuid,
    deadline: WorkDeadline,
) -> Result<Option<PartitionRangeRow>, HistoryError> {
    catalog::lookup_range_for_id(pool, log, retention_class_id, id, deadline).await
}

/// Looks up the `horsies_partition_ranges` row covering `(retention_class_id, id)`
/// inside `tx`.
pub async fn lookup_range_for_id_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    retention_class_id: i16,
    id: Uuid,
    deadline: WorkDeadline,
) -> Result<Option<PartitionRangeRow>, HistoryError> {
    catalog::lookup_range_for_id_in(tx, log, retention_class_id, id, deadline).await
}

/// Looks up the `horsies_partition_ranges` row covering `(retention_class_id, id)`
/// on a [`tokio_postgres::Client`].
pub async fn lookup_range_for_id_on_client(
    client: &tokio_postgres::Client,
    retention_class_id: i16,
    id: Uuid,
) -> Result<Option<PartitionRangeRow>, HistoryError> {
    catalog::lookup_range_for_id_on_client(client, retention_class_id, id).await
}

/// Resolves the retention absence reason for `(retention_class_id, id)`.
pub async fn range_absence_reason(
    pool: &CorePool,
    log: StatementLog,
    retention_class_id: i16,
    id: Uuid,
    deadline: WorkDeadline,
) -> Result<RangeAbsenceReason, HistoryError> {
    catalog::range_absence_reason(pool, log, retention_class_id, id, deadline).await
}

/// Runs one non-blocking range close pass on `pool`.
pub async fn close_eligible_ranges(
    pool: &CorePool,
    log: StatementLog,
    options: &CloseOptions,
) -> Result<ClosePassReport, HistoryError> {
    pruning::close_eligible_ranges(pool, log, options).await
}

/// Runs one non-blocking range close pass on `pool` under `fence`.
pub(crate) async fn close_eligible_ranges_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    options: &CloseOptions,
    fence: &F,
) -> Result<Fenced<ClosePassReport, F::Refusal>, HistoryError> {
    pruning::close_eligible_ranges_under(pool, log, options, fence).await
}

/// Drops expired fact ranges and expired feed leaves on `pool`, finalizing
/// pending concurrent detaches first.
pub async fn drop_expired_ranges(
    pool: &CorePool,
    log: StatementLog,
    options: &DropOptions,
) -> Result<DropPassReport, HistoryError> {
    pruning::drop_expired_ranges(pool, log, options).await
}

/// Drops expired fact ranges and expired feed leaves on `pool` under `fence`.
pub(crate) async fn drop_expired_ranges_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    options: &DropOptions,
    fence: &F,
) -> Result<Fenced<DropPassReport, F::Refusal>, HistoryError> {
    pruning::drop_expired_ranges_under(pool, log, options, fence).await
}

/// Drops expired event feed leaves alone on `pool`.
pub async fn drop_expired_feed_leaves(
    pool: &CorePool,
    log: StatementLog,
    options: &DropOptions,
) -> Result<Vec<FeedLeafDropOutcome>, HistoryError> {
    pruning::drop_expired_feed_leaves(pool, log, options).await
}

/// Drops expired event feed leaves on `pool` under `fence`.
pub(crate) async fn drop_expired_feed_leaves_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    options: &DropOptions,
    fence: &F,
) -> Result<Fenced<Vec<FeedLeafDropOutcome>, F::Refusal>, HistoryError> {
    pruning::drop_expired_feed_leaves_under(pool, log, options, fence).await
}

/// Analyzes attached open and forever leaves that have grown to at least
/// `options.min_heap_pages` heap pages and have never been analyzed.
pub async fn analyze_grown_open_leaves(
    pool: &CorePool,
    log: StatementLog,
    options: &AnalyzeOptions,
) -> Result<AnalyzePassReport, HistoryError> {
    coverage::analyze_grown_open_leaves(pool, log, options).await
}

/// Analyzes grown open and forever leaves on `pool` under `fence`.
pub(crate) async fn analyze_grown_open_leaves_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    options: &AnalyzeOptions,
    fence: &F,
) -> Result<Fenced<AnalyzePassReport, F::Refusal>, HistoryError> {
    coverage::analyze_grown_open_leaves_under(pool, log, options, fence).await
}

/// Runs a complete partition maintenance pass on `pool` in order: coverage,
/// close, drop, and open-leaf analysis.
pub async fn run_partition_maintenance_pass(
    pool: &CorePool,
    log: StatementLog,
    coverage_options: &CoverageOptions,
    close_options: &CloseOptions,
    drop_options: &DropOptions,
    analyze_options: &AnalyzeOptions,
) -> Result<MaintenancePassReport, HistoryError> {
    coverage::run_maintenance_pass(
        pool,
        log,
        coverage_options,
        close_options,
        drop_options,
        analyze_options,
    )
    .await
}

/// Runs a complete partition maintenance pass on `pool` under `fence`.
pub(crate) async fn run_partition_maintenance_pass_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    coverage_options: &CoverageOptions,
    close_options: &CloseOptions,
    drop_options: &DropOptions,
    analyze_options: &AnalyzeOptions,
    fence: &F,
) -> Result<Fenced<MaintenancePassReport, F::Refusal>, HistoryError> {
    coverage::run_maintenance_pass_under(
        pool,
        log,
        coverage_options,
        close_options,
        drop_options,
        analyze_options,
        fence,
    )
    .await
}
