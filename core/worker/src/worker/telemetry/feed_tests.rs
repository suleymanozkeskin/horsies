//! The points of the feed and of the pinned ranges, the purge rows of a
//! reaper pass, and the report of a relay pass that failed.

use std::time::Duration;

use chrono::{TimeZone, Utc};

use super::feed_points::{
    pending_gauge_of, FeedHeadRow, FeedHeaderCounts, FeedKindCounts, PinnedReading,
};
use super::recovery_points::purge_rows_of;
use super::WorkerTelemetry;
use crate::worker_test_support::telemetry::WatchedTelemetry;
use perennial_core_model::catalog::{
    QuarantineReason, RunEndKind, WorkflowEventKind, WorkflowOrigin, WorkflowRunState,
};
use perennial_core_model::core::declarations::RetentionFamily;
use perennial_core_model::core::task::TaskRunOrigin;
use perennial_core_model::events::feed_codes::FeedEventKind;
use perennial_core_model::events::feed_codes::HookNotStartedCause;
use perennial_core_store::feed::health::PendingGroups;
use perennial_core_store::history::identity::uuid7::mint_task_id_at;
use perennial_core_store::history::purge::{
    PinnedRange, PinnedRangeAdmission, PurgeEnd, PurgePassReport, PurgedCounts, RangePurgeOutcome,
    RangePurged, SealOutcome,
};
use perennial_core_telemetry::telemetry::catalog::MetricId;
use perennial_core_telemetry::telemetry::labels::{ReaperAction, RunFamily, SignalOutcome};
use perennial_core_telemetry::telemetry::registry::SampleValue;

/// The series of the counter `metric` that counted something, with their
/// counts.
fn counters(watched: &WatchedTelemetry, metric: MetricId) -> Vec<(Vec<String>, u64)> {
    watched
        .counted_series(metric)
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
    let kinds = FeedHeaderCounts {
        kinds: FeedKindCounts::of([
            (FeedEventKind::TaskRunSent, 7),
            (FeedEventKind::TaskRunEnded, 4),
        ]),
        ..FeedHeaderCounts::default()
    };

    watched.telemetry.feed_moved(9, &kinds);
    watched
        .telemetry
        .feed_moved(1, &FeedHeaderCounts::default());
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
        ..PurgePassReport::default()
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

/// A reaper pass that purged rows counts them under `perennial.recovery.rows`;
/// a purge that deleted nothing counts nothing.
#[test]
fn a_reaper_pass_with_a_purge_counts_the_purge_rows_and_one_without_rows_counts_none() {
    use crate::worker::recovery::{ReaperPassReport, StepOutcome};
    let pass = |purge: Option<PurgePassReport>| ReaperPassReport {
        purge: match purge {
            Some(report) => StepOutcome::Done(report),
            None => StepOutcome::NotDue,
        },
        ..ReaperPassReport::default()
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
        time_not_counted: std::time::Duration::from_secs(7_200),
        ..PurgePassReport::default()
    })));
    assert_eq!(gauge(&watched, MetricId::RetentionClockNotCounted), 7_200.0);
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
    use crate::worker::recovery::{ReaperPassReport, StepOutcome};
    use crate::worker::relay::{RelayError, RelayPassReport};
    use perennial_core_store::broker::BrokerError;
    let watched = WatchedTelemetry::new();

    watched.telemetry.reaper_pass(&ReaperPassReport {
        relay: StepOutcome::Failed(RelayError::Broker(BrokerError::ConnectionFailed(
            "the relay read failed before a row lock".to_owned(),
        ))),
        ..ReaperPassReport::default()
    });
    assert_eq!(
        counters(&watched, MetricId::RecoveryPassFailures),
        vec![(vec!["relay".to_owned()], 1)]
    );
    assert!(counters(&watched, MetricId::RelayCommands).is_empty());

    let next = RelayPassReport {
        applied: 3,
        replayed: 1,
        ..RelayPassReport::default()
    };
    watched.telemetry.relay_pass(
        perennial_core_telemetry::telemetry::labels::RelaySource::PerennialDatabase,
        &next,
    );
    assert_eq!(
        counters(&watched, MetricId::RelayCommands),
        vec![
            (
                vec!["perennial_database".to_owned(), "applied".to_owned()],
                3
            ),
            (
                vec!["perennial_database".to_owned(), "replayed".to_owned()],
                1
            ),
        ]
    );
}

fn head(kind: FeedEventKind, code: i16, detail: i16, state_after: i16, events: u64) -> FeedHeadRow {
    FeedHeadRow {
        kind,
        code,
        detail,
        state_after,
        events,
    }
}

fn workflow_event(
    kind: WorkflowEventKind,
    detail: i16,
    state_after: i16,
    events: u64,
) -> FeedHeadRow {
    head(
        FeedEventKind::WorkflowRunEvent,
        kind.to_db_code(),
        detail,
        state_after,
        events,
    )
}

/// The ends of task runs and of workflow runs, the quarantines by reason and
/// the end hooks that started no run come from the fixed head of each
/// event; a state change that does not end the run counts no end.
#[test]
fn the_head_of_each_event_gives_the_ends_the_quarantines_and_the_hooks_that_started_no_run() {
    let rows = [
        head(
            FeedEventKind::TaskRunEnded,
            RunEndKind::Completed.to_db_code(),
            0,
            0,
            5,
        ),
        head(
            FeedEventKind::TaskRunEnded,
            RunEndKind::Cancelled.to_db_code(),
            0,
            0,
            2,
        ),
        workflow_event(
            WorkflowEventKind::StateChange,
            0,
            WorkflowRunState::Completed.to_db_code(),
            3,
        ),
        workflow_event(
            WorkflowEventKind::StateChange,
            0,
            WorkflowRunState::Expired.to_db_code(),
            1,
        ),
        workflow_event(
            WorkflowEventKind::StateChange,
            0,
            WorkflowRunState::Paused.to_db_code(),
            9,
        ),
        workflow_event(
            WorkflowEventKind::Quarantined,
            QuarantineReason::JournalMismatch.to_db_code(),
            0,
            4,
        ),
        workflow_event(
            WorkflowEventKind::EndHookNotStarted,
            HookNotStartedCause::RunLimitFull.to_db_code(),
            0,
            6,
        ),
        workflow_event(WorkflowEventKind::VersionMoved, 0, 0, 8),
        head(
            FeedEventKind::TaskRunSent,
            TaskRunOrigin::Send.to_db_code(),
            0,
            0,
            11,
        ),
    ];

    let counts = FeedHeaderCounts::of(&rows);

    assert_eq!(
        counts.run_ends,
        vec![
            (RunFamily::Task, RunEndKind::Completed, 5),
            (RunFamily::Task, RunEndKind::Cancelled, 2),
            (RunFamily::Workflow, RunEndKind::Completed, 3),
            (RunFamily::Workflow, RunEndKind::DeadlinePassed, 1),
        ]
    );
    assert_eq!(
        counts.quarantines,
        vec![(QuarantineReason::JournalMismatch, 4)]
    );
    assert_eq!(
        counts.hooks_not_started,
        vec![(HookNotStartedCause::RunLimitFull, 6)]
    );
    assert!(counts.unrecognised.is_empty());
}

#[test]
fn a_head_with_a_code_outside_its_closed_set_is_unrecognised_and_counts_no_typed_fact() {
    let rows = [
        head(FeedEventKind::TaskRunEnded, 99, 0, 0, 2),
        workflow_event(WorkflowEventKind::Quarantined, 999, 0, 1),
        head(FeedEventKind::WorkflowRunEvent, 999, 0, 0, 1),
        head(FeedEventKind::TaskRunSent, 99, 0, 0, 1),
        head(FeedEventKind::WorkflowRunStarted, 99, 0, 0, 1),
    ];

    let counts = FeedHeaderCounts::of(&rows);

    assert!(counts.run_ends.is_empty());
    assert!(counts.quarantines.is_empty());
    assert!(counts.hooks_started.is_empty());
    assert_eq!(counts.unrecognised.len(), 5);
}

/// The origin of a sent or started run says whether an end hook started it.
#[test]
fn only_a_run_that_an_end_hook_started_counts_as_a_started_hook() {
    let mut rows: Vec<FeedHeadRow> = TaskRunOrigin::ALL
        .iter()
        .map(|origin| head(FeedEventKind::TaskRunSent, origin.to_db_code(), 0, 0, 3))
        .collect();
    rows.extend(WorkflowOrigin::ALL.iter().map(|origin| {
        head(
            FeedEventKind::WorkflowRunStarted,
            origin.to_db_code(),
            0,
            0,
            5,
        )
    }));

    let counts = FeedHeaderCounts::of(&rows);

    assert_eq!(
        counts.hooks_started,
        vec![(RunFamily::Task, 6), (RunFamily::Workflow, 5)],
        "a step hook and a run hook on a task, and one hook on a workflow"
    );
    assert!(counts.unrecognised.is_empty());
}

/// Every accepted signal has one of two events: a wait took it, or the run
/// ended first.
#[test]
fn a_signal_counts_as_consumed_or_as_not_consumed_at_the_end() {
    let counts = FeedHeaderCounts::of(&[
        workflow_event(WorkflowEventKind::SignalConsumed, 0, 0, 7),
        workflow_event(WorkflowEventKind::UnconsumedSignalAtEnd, 0, 0, 2),
        head(FeedEventKind::SignalReceived, 1, 0, 0, 9),
    ]);

    assert_eq!(
        counts.signals,
        vec![
            (SignalOutcome::Consumed, 7),
            (SignalOutcome::NotConsumedAtEnd, 2)
        ]
    );
}

#[test]
fn a_moved_pass_counts_the_typed_facts_of_its_heads() {
    let watched = WatchedTelemetry::new();
    let counts = FeedHeaderCounts::of(&[
        head(
            FeedEventKind::TaskRunEnded,
            RunEndKind::Failed.to_db_code(),
            0,
            0,
            3,
        ),
        workflow_event(
            WorkflowEventKind::Quarantined,
            QuarantineReason::SegmentFull.to_db_code(),
            0,
            2,
        ),
        workflow_event(
            WorkflowEventKind::EndHookNotStarted,
            HookNotStartedCause::DepthLimitReached.to_db_code(),
            0,
            1,
        ),
        head(
            FeedEventKind::TaskRunSent,
            TaskRunOrigin::RunHook.to_db_code(),
            0,
            0,
            4,
        ),
        workflow_event(WorkflowEventKind::UnconsumedSignalAtEnd, 0, 0, 5),
    ]);

    watched.telemetry.feed_moved(4, &counts);

    assert_eq!(
        counters(&watched, MetricId::RunsEnded),
        vec![(vec!["task".to_owned(), "FAILED".to_owned()], 3)]
    );
    assert_eq!(
        counters(&watched, MetricId::WorkflowQuarantines),
        vec![(vec!["SEGMENT_FULL".to_owned()], 2)]
    );
    assert_eq!(
        counters(&watched, MetricId::WorkflowHooksNotStarted),
        vec![(vec!["DEPTH_LIMIT_REACHED".to_owned()], 1)]
    );
    assert_eq!(
        counters(&watched, MetricId::WorkflowHooksStarted),
        vec![(vec!["task".to_owned()], 4)]
    );
    assert_eq!(
        counters(&watched, MetricId::WorkflowSignals),
        vec![(vec!["NOT_CONSUMED_AT_END".to_owned()], 5)]
    );
}
