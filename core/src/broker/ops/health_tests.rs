//! The health checks: each decision on constructed facts, and the report on a
//! live database.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use super::health::{
    build_health_report, decide_ending_runs, decide_feed_reader_lag, decide_feed_sequencer_lag,
    decide_future_id_ranges, decide_pinned_ranges, decide_schema, decide_task_body_missing,
    feed_sequencer_stall_limit, read_health, ClassHorizonFacts, EndingRunFacts, EndingScan,
    FeedHealthFacts, FeedReaderFacts, FeedSequencerFacts, HealthCheckName, HealthFacts,
    HealthInputs, HealthStatus, PinnedRangeFacts, RetentionHealthFacts, SchemaFacts,
    ENDING_RUN_DRAIN_LIMIT, END_WINDOW_OVERDUE_GRACE, FEED_READER_LAG_FAILING_PERCENT,
    PINNED_RANGES_FAILING_COUNT,
};
use super::worker_facts::WorkerFactsRead;
use crate::broker::core_rows::StatementLog;
use crate::test_support::task_send_fixture::TaskSendFixture;

fn passing_inputs() -> HealthInputs {
    HealthInputs {
        feed: FeedHealthFacts {
            sequencer: FeedSequencerFacts::NothingPending,
            readers: Vec::new(),
        },
        retention: RetentionHealthFacts {
            pinned: PinnedRangeFacts::NonePinned,
            horizon: Vec::new(),
        },
    }
}

fn reader(behind: u64, age_secs: u64, max_lag_secs: u64) -> FeedReaderFacts {
    FeedReaderFacts {
        name: "audit".to_owned(),
        positions_behind: behind,
        position_age: Duration::from_secs(age_secs),
        max_lag: Duration::from_secs(max_lag_secs),
    }
}

#[test]
fn the_schema_check_passes_on_exactly_this_builds_chain() {
    let facts = |stored: Vec<i64>| SchemaFacts {
        stored_versions: stored,
        expected_version: 1,
    };
    assert_eq!(decide_schema(&facts(vec![1])).status, HealthStatus::Passing);
    assert_eq!(decide_schema(&facts(vec![])).status, HealthStatus::Failing);
    assert_eq!(
        decide_schema(&facts(vec![1, 2])).status,
        HealthStatus::Failing
    );
    assert_eq!(decide_schema(&facts(vec![2])).status, HealthStatus::Failing);
}

#[test]
fn the_future_range_check_fails_for_each_class_short_of_its_requirement() {
    let class = |id, ahead, required| ClassHorizonFacts {
        retention_class_id: id,
        ranges_ahead: ahead,
        ranges_required: required,
    };
    let healthy = decide_future_id_ranges(&[class(1, 2, 2), class(2, 3, 2)]);
    assert_eq!(healthy.status, HealthStatus::Passing);
    let short = decide_future_id_ranges(&[class(1, 2, 2), class(4, 1, 2)]);
    assert_eq!(short.status, HealthStatus::Failing);
    assert!(
        short.detail.contains("class 4 has 1 of 2"),
        "{}",
        short.detail
    );
    assert!(!short.detail.contains("class 1"), "{}", short.detail);
    assert_eq!(decide_future_id_ranges(&[]).status, HealthStatus::Passing);
}

#[test]
fn a_reader_fails_only_when_it_is_behind_and_past_its_share_of_max_lag() {
    let max_lag = 1_000;
    let share = max_lag * u64::from(FEED_READER_LAG_FAILING_PERCENT) / 100;
    let verdict = |behind, age| decide_feed_reader_lag(&[reader(behind, age, max_lag)]).status;
    assert_eq!(
        verdict(10, share - 1),
        HealthStatus::Passing,
        "behind and young"
    );
    assert_eq!(
        verdict(10, share),
        HealthStatus::Failing,
        "behind at its share"
    );
    assert_eq!(
        verdict(0, max_lag * 10),
        HealthStatus::Passing,
        "caught up never fails"
    );
    let two = decide_feed_reader_lag(&[reader(1, share, max_lag), reader(0, 0, max_lag)]);
    assert_eq!(two.status, HealthStatus::Failing);
}

#[test]
fn the_sequencer_stall_rule_fails_at_the_limit_with_groups_pending() {
    let limit = feed_sequencer_stall_limit();
    assert_eq!(limit, Duration::from_secs(10));
    let pending = |waited| FeedSequencerFacts::Pending {
        groups: 3,
        oldest_waited: waited,
    };
    assert_eq!(
        decide_feed_sequencer_lag(&FeedSequencerFacts::NothingPending).status,
        HealthStatus::Passing
    );
    assert_eq!(
        decide_feed_sequencer_lag(&pending(limit - Duration::from_millis(1))).status,
        HealthStatus::Passing
    );
    assert_eq!(
        decide_feed_sequencer_lag(&pending(limit)).status,
        HealthStatus::Failing
    );
}

#[test]
fn the_pinned_range_check_fails_at_its_count() {
    let pinned = |ranges| PinnedRangeFacts::Pinned {
        ranges,
        oldest_open_run_age: Duration::from_secs(86_400),
    };
    assert_eq!(
        decide_pinned_ranges(&PinnedRangeFacts::NonePinned).status,
        HealthStatus::Passing
    );
    assert_eq!(
        decide_pinned_ranges(&pinned(PINNED_RANGES_FAILING_COUNT - 1)).status,
        HealthStatus::Passing
    );
    let failing = decide_pinned_ranges(&pinned(PINNED_RANGES_FAILING_COUNT));
    assert_eq!(failing.status, HealthStatus::Failing);
    assert!(failing.detail.contains("86400 s old"), "{}", failing.detail);
}

fn ending(longest: Option<u64>, overdue: u64, scan: EndingScan) -> EndingRunFacts {
    EndingRunFacts {
        scan,
        ending_runs: u64::from(longest.is_some()),
        longest_ending: longest.map(Duration::from_secs),
        overdue_end_windows: overdue,
    }
}

#[test]
fn the_ending_check_fails_for_a_stuck_ending_or_an_overdue_end_window() {
    let limit = ENDING_RUN_DRAIN_LIMIT.as_secs();
    let status = |facts| decide_ending_runs(&facts).status;
    assert_eq!(
        status(ending(None, 0, EndingScan::Complete)),
        HealthStatus::Passing
    );
    assert_eq!(
        status(ending(Some(limit - 1), 0, EndingScan::Complete)),
        HealthStatus::Passing
    );
    assert_eq!(
        status(ending(Some(limit), 0, EndingScan::Complete)),
        HealthStatus::Failing
    );
    assert_eq!(
        status(ending(None, 1, EndingScan::Complete)),
        HealthStatus::Failing
    );
    let bounded = decide_ending_runs(&ending(None, 0, EndingScan::StoppedAtBound));
    assert_eq!(bounded.status, HealthStatus::Passing);
    assert!(
        bounded.detail.contains("open runs only"),
        "{}",
        bounded.detail
    );
    assert_eq!(END_WINDOW_OVERDUE_GRACE, Duration::from_secs(60));
}

#[test]
fn no_worker_without_a_released_task_fails_the_body_check() {
    let none = WorkerFactsRead {
        reported: Vec::new(),
        not_yet_reported: Vec::new(),
    };
    assert_eq!(
        decide_task_body_missing(&none).status,
        HealthStatus::Passing
    );
}

#[test]
fn the_report_holds_every_check_once_in_the_order_of_the_names() {
    let report = build_health_report(HealthFacts {
        schema: SchemaFacts {
            stored_versions: vec![1],
            expected_version: 1,
        },
        workers: WorkerFactsRead {
            reported: Vec::new(),
            not_yet_reported: Vec::new(),
        },
        ending: ending(None, 0, EndingScan::Complete),
        inputs: passing_inputs(),
    });
    let names: Vec<HealthCheckName> = report.checks.iter().map(|check| check.name).collect();
    assert_eq!(
        names,
        [
            HealthCheckName::Schema,
            HealthCheckName::FutureIdRanges,
            HealthCheckName::FeedReaderLag,
            HealthCheckName::TaskBodyMissing,
            HealthCheckName::FeedSequencerLag,
            HealthCheckName::PinnedRanges,
            HealthCheckName::EndingRuns,
        ]
    );
    assert!(report
        .checks
        .iter()
        .all(|check| check.status == HealthStatus::Passing));
}

/// The report on a migrated database reads the schema, the workers and the
/// ending runs; the database time is a time of the database clock.
#[tokio::test]
async fn health_and_database_time() {
    let fixture = TaskSendFixture::new().await;
    let before = chrono::Utc::now();
    let report = read_health(&fixture.core, StatementLog::Off, passing_inputs())
        .await
        .expect("read the health");
    let after = chrono::Utc::now();
    assert_eq!(report.checks.len(), 7);
    assert!(
        report
            .checks
            .iter()
            .all(|check| check.status == HealthStatus::Passing),
        "{:?}",
        report.checks
    );
    assert_eq!(
        report.workers.not_yet_reported.len(),
        1,
        "the registered worker"
    );

    let database_time = super::database_time(&fixture.core, StatementLog::Off)
        .await
        .expect("read the database time");
    let slack = chrono::TimeDelta::seconds(5);
    assert!(database_time >= before - slack && database_time <= after + slack);
}

/// A declared-dead worker is listed with its state, and a feed that stalls
/// and a stuck reader fail their checks in the same report.
#[tokio::test]
async fn health_reports_dead_workers_and_the_facts_that_other_parts_read() {
    let fixture = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fixture.pool.url()).await;
    client
        .execute(
            "UPDATE horsies.horsies_workers SET dead_at = horsies.horsies_now() WHERE worker_id = $1",
            &[&fixture.ids.worker_id],
        )
        .await
        .expect("declare the worker dead");
    let mut inputs = passing_inputs();
    inputs.feed = FeedHealthFacts {
        sequencer: FeedSequencerFacts::Pending {
            groups: 9,
            oldest_waited: Duration::from_secs(60),
        },
        readers: vec![reader(5, 900, 1_000)],
    };
    inputs.retention.pinned = PinnedRangeFacts::Pinned {
        ranges: 70,
        oldest_open_run_age: Duration::from_secs(3_600),
    };

    let report = read_health(&fixture.core, StatementLog::Off, inputs)
        .await
        .expect("read the health");
    let failing: Vec<HealthCheckName> = report
        .checks
        .iter()
        .filter(|check| check.status == HealthStatus::Failing)
        .map(|check| check.name)
        .collect();
    assert_eq!(
        failing,
        [
            HealthCheckName::FeedReaderLag,
            HealthCheckName::FeedSequencerLag,
            HealthCheckName::PinnedRanges
        ]
    );
    let silent = &report.workers.not_yet_reported[0];
    assert!(matches!(
        silent.state,
        super::worker_facts::WorkerStateOfRow::DeclaredDead { .. }
    ));
}
