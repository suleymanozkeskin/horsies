//! The reads of the pinned ranges and of the leaf horizon, on PostgreSQL
//! 18.2.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use uuid::Uuid;

use super::test_fixture::PinnedLeaf;
use super::{
    read_leaf_horizon, read_pinned_ranges, PinnedRangeAdmission, PurgeOptions, ReadyPartitions,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::partition_maintenance::{close_eligible_ranges, ensure_partition_coverage};
use crate::broker::workflow_reads::{WorkflowAbsenceReason, WorkflowRunLocation};
use crate::core::history::commands::{CloseOptions, CoverageOptions};
use crate::workflow_engine::signals::{wait_for_reply, ReplyWaitError, SentSignalRef};

/// The read names the open run that pins the range, as admitting before the
/// seal and as sealed after it, and stops listing the range once the run
/// ends and the range closes.
#[tokio::test]
async fn the_pinned_range_read_names_the_run_that_pins_the_range_before_and_after_the_seal() {
    let leaf = PinnedLeaf::new(2).await;
    let class = leaf.h.workflow_class_id;

    let before = read_pinned_ranges(&leaf.pool, StatementLog::Off)
        .await
        .expect("the pinned range read");
    let range = before
        .iter()
        .find(|range| range.retention_class_id == class)
        .expect("the workflow range is pinned");
    assert_eq!(range.admission, PinnedRangeAdmission::Admitting);
    assert_eq!(range.oldest_open_run, Some(leaf.pinning));

    let _ = leaf.purge(&PurgeOptions::default()).await;
    let sealed = read_pinned_ranges(&leaf.pool, StatementLog::Off)
        .await
        .expect("the pinned range read");
    let range = sealed
        .iter()
        .find(|range| range.retention_class_id == class)
        .expect("the workflow range is still pinned");
    assert_eq!(range.admission, PinnedRangeAdmission::Sealed);
    assert_eq!(range.oldest_open_run, Some(leaf.pinning));

    leaf.end_the_pinning_run().await;
    let _ = close_eligible_ranges(&leaf.pool, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("a close pass");
    let after = read_pinned_ranges(&leaf.pool, StatementLog::Off)
        .await
        .expect("the pinned range read");
    assert!(
        after.iter().all(|range| range.retention_class_id != class),
        "{after:?}"
    );
    leaf.h.teardown().await;
}

/// The purge removes an ended run from a leaf that an open run pins. A wait on a
/// reply of that run names the retention, as a read of the run does.
#[tokio::test]
async fn a_reply_wait_on_a_receiver_that_the_purge_removed_names_the_retention() {
    let leaf = PinnedLeaf::new(1).await;
    let _ = leaf.purge(&PurgeOptions::default()).await;
    let sent = SentSignalRef {
        receiver: WorkflowRunLocation {
            workflow_run_id: leaf.ended[0],
            retention_class_id: leaf.h.workflow_class_id,
        },
        dedup_digest: Uuid::from_u128(1),
    };
    let waited = wait_for_reply(&leaf.pool, StatementLog::Off, None, sent, Duration::ZERO).await;
    assert!(
        matches!(
            waited,
            Err(ReplyWaitError::ReceiverAbsent(
                WorkflowAbsenceReason::RunDroppedByRetention
            ))
        ),
        "{waited:?}"
    );
    leaf.h.teardown().await;
}

/// The horizon of a class counts the open ranges ahead of now: none when the
/// clock passed every leaf, the leaves ahead after a coverage pass.
#[tokio::test]
async fn the_leaf_horizon_counts_the_open_ranges_ahead_of_each_class() {
    let leaf = PinnedLeaf::new(1).await;
    let class = leaf.h.workflow_class_id;
    let ahead = |horizon: Vec<super::LeafHorizon>| {
        horizon
            .into_iter()
            .find(|row| row.retention_class_id == class)
            .expect("the class has a horizon row")
            .ready
    };

    let before = read_leaf_horizon(&leaf.pool, StatementLog::Off)
        .await
        .expect("the horizon read");
    assert_eq!(
        ahead(before),
        ReadyPartitions::RangesAhead(0),
        "the clock passed every leaf"
    );

    let _ = ensure_partition_coverage(&leaf.pool, StatementLog::Off, &CoverageOptions::default())
        .await
        .expect("a coverage pass");
    let after = read_leaf_horizon(&leaf.pool, StatementLog::Off)
        .await
        .expect("the horizon read");
    assert_eq!(
        ahead(after),
        ReadyPartitions::RangesAhead(3),
        "the coverage pass keeps three leaves ahead"
    );
    leaf.h.teardown().await;
}
