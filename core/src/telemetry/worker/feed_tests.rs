//! The points of the feed and of the pinned ranges, the purge rows of a
//! reaper pass, and the report of a relay pass that failed.

use std::time::Duration;

use chrono::{TimeZone, Utc};

use super::feed_points::{pending_gauge_of, FeedKindCounts, PinnedReading};
use super::recovery_points::purge_rows_of;
use super::WorkerTelemetry;
use crate::broker::registries::RetentionFamily;
use crate::core::history::identity::uuid7::mint_task_id_at;
use crate::core::history::purge::{
    PinnedRange, PinnedRangeAdmission, PurgeEnd, PurgePassReport, PurgedCounts, RangePurgeOutcome,
    RangePurged, SealOutcome,
};
use crate::feed::health::PendingGroups;
use crate::feed::packed::FeedEventKind;
use crate::telemetry::catalog::MetricId;
use crate::telemetry::labels::ReaperAction;
use crate::telemetry::registry::SampleValue;
use crate::test_support::telemetry::WatchedTelemetry;

fn counters(watched: &WatchedTelemetry, metric: MetricId) -> Vec<(Vec<String>, u64)> {
    watched
        .series(metric)
        .into_iter()
        .map(|(labels, value)| match value {
            SampleValue::Counter(count) => (labels, count),
            other => panic!("{metric:?} is a counter, got {other:?}"),
        })
        .collect()
}

fn gauge(watched: &WatchedTelemetry, metric: MetricId) -> f64 {
    match watched.series(metric).as_slice() {
        [(labels, SampleValue::Gauge(value))] if labels.is_empty() => *value,
        other => panic!("{metric:?} has one series with no label, got {other:?}"),
    }
}

#[test]
fn kind_counts_keep_the_order_of_the_kinds_sum_a_repeated_kind_and_drop_a_zero() {
    let counts = FeedKindCounts::of([
        (FeedEventKind::WakeUpEnded, 2),
        (FeedEventKind::TaskRunSent, 1),
        (FeedEventKind::WakeUpEnded, 3),
        (FeedEventKind::SignalReceived, 0),
    ]);
    assert_eq!(
        counts.entries(),
        &[
            (FeedEventKind::TaskRunSent, 1),
            (FeedEventKind::WakeUpEnded, 5)
        ]
    );
}

#[test]
fn a_moved_pass_counts_its_groups_and_the_events_of_each_kind() {
    let watched = WatchedTelemetry::new();
    let kinds = FeedKindCounts::of([
        (FeedEventKind::TaskRunSent, 7),
        (FeedEventKind::TaskRunEnded, 4),
    ]);

    watched.telemetry.feed_moved(9, &kinds);
    watched.telemetry.feed_moved(1, &FeedKindCounts::default());
    WorkerTelemetry::Off.feed_moved(100, &kinds);

    assert_eq!(
        counters(&watched, MetricId::FeedSequencerGroups),
        vec![(Vec::<String>::new(), 10)]
    );
    assert_eq!(
        counters(&watched, MetricId::FeedEvents),
        vec![
            (vec!["TASK_RUN_ENDED".to_owned()], 4),
            (vec!["TASK_RUN_SENT".to_owned()], 7),
        ]
    );
}

#[test]
fn a_pending_read_sets_the_count_and_the_stall_time_and_a_capped_count_reads_as_its_bound() {
    let watched = WatchedTelemetry::new();

    watched
        .telemetry
        .feed_pending_read(PendingGroups::Exactly(12), Duration::from_millis(2_500));
    assert_eq!(gauge(&watched, MetricId::FeedPendingGroups), 12.0);
    assert_eq!(gauge(&watched, MetricId::FeedSequencerStalledFor), 2.5);

    watched
        .telemetry
        .feed_pending_read(PendingGroups::AtLeast(100_000), Duration::ZERO);
    assert_eq!(gauge(&watched, MetricId::FeedPendingGroups), 100_000.0);
    assert_eq!(gauge(&watched, MetricId::FeedSequencerStalledFor), 0.0);
    assert_eq!(pending_gauge_of(PendingGroups::AtLeast(100_000)), 100_000);
}

fn pinned(range_id: i32, oldest_open_run: Option<uuid::Uuid>) -> PinnedRange {
    PinnedRange {
        range_id,
        retention_class_id: 1,
        family: RetentionFamily::Workflow,
        admission: PinnedRangeAdmission::Admitting,
        oldest_open_run,
    }
}

#[test]
fn the_pinned_reading_counts_the_ranges_and_ages_the_oldest_open_run_by_its_id() {
    let now = Utc.with_ymd_and_hms(2026, 12, 12, 12, 0, 0).unwrap();
    let day_ago = mint_task_id_at((now - chrono::Duration::days(1)).timestamp_millis())
        .expect("a UUIDv7 of a valid time");
    let hour_ago = mint_task_id_at((now - chrono::Duration::hours(1)).timestamp_millis())
        .expect("a UUIDv7 of a valid time");
    let ranges = [
        pinned(1, Some(hour_ago)),
        pinned(2, None),
        pinned(3, Some(day_ago)),
    ];

    let reading = PinnedReading::of(&ranges, now);

    assert_eq!(reading.ranges, 3);
    assert_eq!(reading.oldest_open_age, Duration::from_secs(86_400));
    let none_open = PinnedReading::of(&[pinned(1, None)], now);
    assert_eq!(none_open.ranges, 1);
    assert_eq!(none_open.oldest_open_age, Duration::ZERO);
    assert_eq!(PinnedReading::of(&[], now).ranges, 0);
}

#[test]
fn a_pinned_read_sets_both_retention_gauges() {
    let watched = WatchedTelemetry::new();
    watched.telemetry.pinned_ranges_read(PinnedReading {
        ranges: 2,
        oldest_open_age: Duration::from_secs(90),
    });
    assert_eq!(gauge(&watched, MetricId::RetentionPinnedRanges), 2.0);
    assert_eq!(
        gauge(&watched, MetricId::RetentionPinnedOldestOpenAge),
        90.0
    );
}

fn purged(range_id: i32, counts: PurgedCounts) -> RangePurgeOutcome {
    RangePurgeOutcome::Purged(RangePurged {
        range_id,
        retention_class_id: 1,
        seal: SealOutcome::AlreadyPurging,
        indexes_built: 0,
        batches_committed: 1,
        counts,
        leaves_vacuumed: 0,
        end: PurgeEnd::CandidatesExhausted,
    })
}

#[test]
fn the_purge_of_a_pass_counts_its_deleted_rows_by_kind_over_all_its_ranges() {
    let report = PurgePassReport {
        ranges: vec![
            purged(
                1,
                PurgedCounts {
                    trees: 2,
                    workflow_runs: 3,
                    workflow_owned_task_runs: 10,
                    plain_task_runs: 0,
                    rows: 100,
                    kept: 1,
                },
            ),
            purged(
                2,
                PurgedCounts {
                    plain_task_runs: 5,
                    rows: 20,
                    ..PurgedCounts::default()
                },
            ),
            RangePurgeOutcome::SealLockHeldByAnotherSession { range_id: 3 },
        ],
    };

    assert_eq!(
        purge_rows_of(&report),
        [
            (ReaperAction::PurgedWorkflowRuns, 3),
            (ReaperAction::PurgedWorkflowOwnedTaskRuns, 10),
            (ReaperAction::PurgedPlainTaskRuns, 5),
            (ReaperAction::PurgedFactRows, 120),
        ]
    );
}

/// A reaper pass that purged rows counts them under `horsies.recovery.rows`;
/// a purge that deleted nothing counts nothing.
#[test]
fn a_reaper_pass_with_a_purge_counts_the_purge_rows_and_one_without_rows_counts_none() {
    use crate::worker::recovery::{OperationalSweepReport, ReaperPassReport};
    let pass = |purge: Option<PurgePassReport>| ReaperPassReport {
        declared_dead: Vec::new(),
        reaped: Default::default(),
        lease_expired_returned: 0,
        deadline_pass: None,
        wake_up_deadline_pass: None,
        arrival_pass: None,
        workflow_arrival_pass: None,
        grow_pass: None,
        idle_keys_swept: None,
        partition_maintenance: None,
        operational_sweep: OperationalSweepReport::default(),
        relay: None,
        change_waiter_pass: None,
        purge,
    };
    let watched = WatchedTelemetry::new();
    watched.telemetry.reaper_pass(&pass(Some(PurgePassReport {
        ranges: vec![purged(
            1,
            PurgedCounts {
                workflow_runs: 2,
                rows: 8,
                ..PurgedCounts::default()
            },
        )],
    })));
    watched
        .telemetry
        .reaper_pass(&pass(Some(PurgePassReport::default())));
    watched.telemetry.reaper_pass(&pass(None));

    assert_eq!(
        counters(&watched, MetricId::RecoveryRows),
        vec![
            (vec!["purged_fact_rows".to_owned()], 8),
            (vec!["purged_workflow_runs".to_owned()], 2),
        ]
    );
}

/// A relay failure before a row is locked loses the report of that pass: the
/// pass counts as a failure of its part, no command is counted for it, and
/// the next pass that handles the same rows counts each of them once.
#[test]
fn a_failed_relay_pass_counts_one_failure_and_no_command_and_the_next_pass_counts_the_rows() {
    use crate::broker::error::BrokerError;
    use crate::worker::recovery::ReaperPassError;
    use crate::worker::relay::{RelayError, RelayPassReport};
    let watched = WatchedTelemetry::new();

    watched
        .telemetry
        .reaper_pass_failed(&ReaperPassError::Relay(RelayError::Broker(
            BrokerError::InvalidStatus("the relay read failed before a row lock".to_owned()),
        )));
    assert_eq!(
        counters(&watched, MetricId::RecoveryPassFailures),
        vec![(vec!["relay".to_owned()], 1)]
    );
    assert!(counters(&watched, MetricId::RelayCommands).is_empty());

    let next = RelayPassReport {
        applied: 3,
        refused: 1,
        ..RelayPassReport::default()
    };
    watched.telemetry.relay_pass(
        crate::telemetry::labels::RelaySource::HorsiesDatabase,
        &next,
    );
    assert_eq!(
        counters(&watched, MetricId::RelayCommands),
        vec![
            (vec!["horsies_database".to_owned(), "applied".to_owned()], 3),
            (vec!["horsies_database".to_owned(), "refused".to_owned()], 1),
        ]
    );
}
