//! The tests of `broker::ops::health_tests` that use the layer durable.

use crate::durable_test_support::purge_runs::PinnedLeaf;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::ops::health::{
    read_health, HealthCheckName, HealthReadSettings, HealthStatus,
};
use perennial_core_store::broker::ops::health_facts::FeedSequencerWatch;

fn settings(watch: &FeedSequencerWatch, ranges_required: u32) -> HealthReadSettings<'_> {
    HealthReadSettings {
        sequencer_watch: watch,
        ranges_required,
    }
}

/// The pinned ranges come from the retention read, with the age of the open
/// run that pins one.
#[tokio::test]
async fn a_served_health_read_names_the_pinned_range_and_the_run_that_pins_it() {
    let leaf = PinnedLeaf::new(1).await;
    let watch = FeedSequencerWatch::new();
    let report = read_health(&leaf.pool, StatementLog::Off, settings(&watch, 0))
        .await
        .expect("read the health");
    let pinned = report
        .checks
        .iter()
        .find(|check| check.name == HealthCheckName::PinnedRanges)
        .expect("the pinned range check");
    assert_eq!(pinned.status, HealthStatus::Passing, "{}", pinned.detail);
    assert!(
        pinned.detail.contains("ranges are pinned (limit 64)"),
        "{}",
        pinned.detail
    );
    assert!(
        !pinned.detail.starts_with("0 "),
        "at least one range is pinned: {}",
        pinned.detail
    );
    assert!(
        pinned
            .detail
            .contains("the oldest open run that pins one is"),
        "{}",
        pinned.detail
    );
    leaf.h.teardown().await;
}
