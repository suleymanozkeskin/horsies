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

use std::time::{Duration, Instant};

use uuid::Uuid;

use super::health::{
    build_health_report, decide_ending_runs, decide_feed_reader_lag, decide_feed_sequencer_lag,
    decide_future_id_ranges, decide_pinned_ranges, decide_schema, decide_task_body_missing,
    decide_unserved_routes, feed_sequencer_stall_limit, read_health, ClassHorizonFacts,
    EndingRunFacts, EndingScan, FeedHealthFacts, FeedReaderFacts, FeedSequencerFacts, HealthCheck,
    HealthCheckName, HealthFacts, HealthInputs, HealthReadSettings, HealthReport, HealthStatus,
    OldestOpenRun, PinnedRangeFacts, RetentionHealthFacts, SchemaAdmission, SchemaFacts,
    ENDING_RUN_DRAIN_LIMIT, END_WINDOW_OVERDUE_GRACE,
};
use super::health_facts::{feed_facts, FeedSequencerWatch};
use super::refused_calls::{RefusedHeldCalls, REFUSED_CALLS_WINDOW};
use super::value_compression::ValueCompression;
use super::worker_facts::WorkerFactsRead;
use crate::broker::class_coverage::{StreamCoverage, StreamCoverageState};
use crate::broker::core_rows::StatementLog;
use crate::broker::migrations::stored_chain::store_versions_up_to;
use crate::broker::migrations::{NewestAboveBuild, StoredVersions};
use crate::broker::worker_state_read_tests::{insert_snapshot, Snapshot};
use crate::feed::health::{FeedLagFacts, PendingGroups, PendingSnapshot, ReaderLagFact};
use crate::feed::position::FeedPosition;
use crate::feed::reader::{register_reader, FeedMaxLag, FeedReaderName, FeedStart};
use crate::feed::sequencer::{sequence_once, SequenceBatch, SequenceScope};
use crate::feed::support::{event_of, write_group};

use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_model::core::task::ExecutionMode;
use perennial_core_model::events::feed_codes::FeedEventKind;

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
    let facts = |above_build: NewestAboveBuild, admission: SchemaAdmission| SchemaFacts {
        stored_versions: StoredVersions {
            lowest: vec![1],
            above_build,
        },
        expected_version: 1,
        admission,
    };
    assert_eq!(
        decide_schema(
            &facts(NewestAboveBuild::NoVersion, SchemaAdmission::Current),
            ValueCompression::Lz4
        )
        .status,
        HealthStatus::Passing
    );
    assert_eq!(
        decide_schema(
            &facts(NewestAboveBuild::NoVersion, SchemaAdmission::NotAdmitted),
            ValueCompression::Lz4
        )
        .status,
        HealthStatus::Failing
    );
    assert_eq!(
        decide_schema(
            &facts(NewestAboveBuild::Version(2), SchemaAdmission::NotAdmitted),
            ValueCompression::Lz4
        )
        .status,
        HealthStatus::Failing
    );
    assert_eq!(
        decide_schema(
            &facts(
                NewestAboveBuild::Version(2),
                SchemaAdmission::CompatibleNewer
            ),
            ValueCompression::Lz4
        )
        .status,
        HealthStatus::Passing
    );
}

/// The health check reads the stored chain through the one rule of the
/// chain: this build's chain is current, newer rows that admit the build
/// are compatible, newer rows that do not are not admitted.
#[test]
fn the_health_check_admits_the_stored_chain_by_the_one_rule_of_the_chain() {
    use super::health::admission_of;
    use crate::broker::migrations::stored_chain::{stored_chain_in_test, StoredMigration};
    use crate::broker::migrations::{expected_schema_version, shipped_chain};

    let own = expected_schema_version();
    let stored_with = |newer: Option<i64>| -> Vec<StoredMigration> {
        let chain = shipped_chain();
        let shipped = chain.migrations().map(|one| StoredMigration {
            version: one.version,
            checksum: one.checksum.clone(),
            min_compatible_version: one.min_compatible_version,
        });
        let newer = newer.map(|minimum| StoredMigration {
            version: own + 1,
            checksum: vec![9],
            min_compatible_version: minimum,
        });
        shipped.chain(newer).collect()
    };
    let shipped = shipped_chain();
    let admission =
        |rows: &[StoredMigration]| admission_of(&stored_chain_in_test(rows, &shipped), &shipped);
    assert_eq!(admission(&stored_with(None)), SchemaAdmission::Current);
    assert_eq!(
        admission(&stored_with(Some(own))),
        SchemaAdmission::CompatibleNewer
    );
    assert_eq!(
        admission(&stored_with(Some(own + 1))),
        SchemaAdmission::NotAdmitted
    );
    assert_eq!(admission(&[]), SchemaAdmission::NotAdmitted);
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
    // The stated limit: 80 percent of max_lag, as a literal.
    let share = 800;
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
    let detail = decide_feed_sequencer_lag(&pending(limit)).detail;
    assert!(
        detail.contains("a group has waited for 10000 ms or longer"),
        "{detail}"
    );
}

#[test]
fn the_pinned_range_check_fails_at_its_count() {
    let pinned = |ranges| PinnedRangeFacts::Pinned {
        ranges,
        oldest_open_run: OldestOpenRun::Age(Duration::from_secs(86_400)),
    };
    assert_eq!(
        decide_pinned_ranges(&PinnedRangeFacts::NonePinned).status,
        HealthStatus::Passing
    );
    assert_eq!(
        decide_pinned_ranges(&pinned(63)).status,
        HealthStatus::Passing
    );
    let failing = decide_pinned_ranges(&pinned(64));
    assert_eq!(failing.status, HealthStatus::Failing);
    assert!(failing.detail.contains("86400 s old"), "{}", failing.detail);
    let none_open = decide_pinned_ranges(&PinnedRangeFacts::Pinned {
        ranges: 1,
        oldest_open_run: OldestOpenRun::NoneOpen,
    });
    assert!(
        none_open
            .detail
            .contains("no pinned range holds an open run"),
        "{}",
        none_open.detail
    );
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
        workers: Vec::new(),
    };
    assert_eq!(
        decide_task_body_missing(&none).status,
        HealthStatus::Passing
    );
}

#[test]
fn due_work_on_a_route_with_no_live_worker_or_no_seat_in_service_fails_the_route_check() {
    let route = |queue: &str, coverage| StreamCoverage {
        queue: queue.to_owned(),
        execution: ExecutionMode::Isolated,
        coverage,
    };
    let served = StreamCoverageState::Served {
        workers: 1,
        capacity: 4,
    };
    let no_seat = StreamCoverageState::NoCapacity { workers: 2 };
    for (coverage, status) in [
        (served, HealthStatus::Passing),
        (no_seat, HealthStatus::Failing),
        (StreamCoverageState::Unserved, HealthStatus::Failing),
    ] {
        let check = decide_unserved_routes(&[route("default", served), route("reports", coverage)]);
        assert_eq!(check.status, status, "{coverage:?}: {}", check.detail);
        let names_it = check.detail.contains("ISOLATED work of queue reports");
        assert_eq!(
            names_it,
            status == HealthStatus::Failing,
            "{}",
            check.detail
        );
        assert!(!check.detail.contains("queue default"), "{}", check.detail);
    }
}

/// The report sees the minimum of the newest row of a chain with many rows.
#[tokio::test]
async fn the_report_admits_seventy_versions_until_the_last_one_refuses_the_build() {
    let fixture = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fixture.pool.url()).await;
    let watch = FeedSequencerWatch::new();
    for (newest, minimum, status) in [
        (69, 1, HealthStatus::Passing),
        (70, 70, HealthStatus::Failing),
    ] {
        store_versions_up_to(&client, newest, minimum).await;
        let report = read_health(&fixture.core, StatementLog::Off, settings(&watch, 0))
            .await
            .expect("read the health");
        let check = check_named(&report, HealthCheckName::Schema);
        assert_eq!(check.status, status, "{}", check.detail);
        let names_the_newest = format!("the lowest versions 2 and the newest version {newest}");
        assert!(check.detail.contains(&names_the_newest), "{}", check.detail);
    }
}

#[test]
fn the_report_holds_every_check_once_in_the_order_of_the_names() {
    let report = build_health_report(HealthFacts {
        schema: SchemaFacts {
            stored_versions: StoredVersions {
                lowest: vec![1],
                above_build: NewestAboveBuild::NoVersion,
            },
            expected_version: 1,
            admission: SchemaAdmission::Current,
        },
        value_compression: ValueCompression::Lz4,
        workers: WorkerFactsRead {
            workers: Vec::new(),
        },
        child_exits: Vec::new(),
        refused_held_calls: RefusedHeldCalls {
            window: REFUSED_CALLS_WINDOW,
            by_code: Vec::new(),
        },
        ending: ending(None, 0, EndingScan::Complete),
        routes: Vec::new(),
        inputs: passing_inputs(),
    });
    let names: Vec<HealthCheckName> = report.checks.iter().map(|check| check.name).collect();
    assert_eq!(names, HealthCheckName::ALL);
    assert!(report
        .checks
        .iter()
        .all(|check| check.status == HealthStatus::Passing));
}

fn settings(watch: &FeedSequencerWatch, ranges_required: u32) -> HealthReadSettings<'_> {
    HealthReadSettings {
        sequencer_watch: watch,
        ranges_required,
    }
}

fn pending_group(oldest_xact_id: Option<i64>, next_xact_id: i64, groups: u64) -> PendingSnapshot {
    PendingSnapshot {
        groups: PendingGroups::Exactly(groups),
        oldest_pending_xact_id: oldest_xact_id,
        next_xact_id,
        open_xact_ids: Vec::new(),
        whole_look_due: false,
    }
}

fn waited(facts: FeedSequencerFacts) -> Duration {
    match facts {
        FeedSequencerFacts::Pending { oldest_waited, .. } => oldest_waited,
        FeedSequencerFacts::NothingPending => panic!("a group is pending"),
    }
}

/// The watch keeps a moment while a group from before it is pending, and
/// begins again when all of them have moved or nothing is pending.
#[test]
fn the_watch_measures_how_long_a_group_has_waited_at_least() {
    let watch = FeedSequencerWatch::new();
    let start = Instant::now();
    let after = |seconds| start + Duration::from_secs(seconds);
    let first = watch.observe(&pending_group(Some(7), 10, 2), start);
    assert_eq!(waited(first), Duration::ZERO, "the first sight");
    let same = watch.observe(&pending_group(Some(7), 50, 3), after(30));
    assert_eq!(waited(same), Duration::from_secs(30), "the same group");
    let moved = watch.observe(&pending_group(Some(49), 60, 1), after(31));
    assert_eq!(
        waited(moved),
        Duration::ZERO,
        "every group from before moved"
    );
    let empty = watch.observe(&pending_group(None, 70, 0), after(32));
    assert_eq!(empty, FeedSequencerFacts::NothingPending);
    let again = watch.observe(&pending_group(Some(49), 80, 1), after(70));
    assert_eq!(
        waited(again),
        Duration::ZERO,
        "an empty read forgets the moment"
    );
}

/// A transaction that was open at the first read ends later: its id is low, but its group waits
/// only since then.
#[test]
fn a_group_of_a_transaction_that_was_open_has_not_waited_since_the_first_read() {
    let watch = FeedSequencerWatch::new();
    let start = Instant::now();
    let first = PendingSnapshot {
        open_xact_ids: vec![5],
        ..pending_group(Some(7), 10, 1)
    };
    watch.observe(&first, start);
    let late = watch.observe(
        &pending_group(Some(5), 90, 1),
        start + Duration::from_secs(60),
    );
    assert_eq!(waited(late), Duration::ZERO);
    let still = watch.observe(
        &pending_group(Some(5), 95, 1),
        start + Duration::from_secs(75),
    );
    assert_eq!(waited(still), Duration::from_secs(15));
}

/// A sequencer that moves groups and still falls behind: each read finds
/// another oldest group, and each of them is older than the first read.
#[test]
fn the_check_fails_when_the_sequencer_moves_groups_more_slowly_than_they_are_written() {
    let watch = FeedSequencerWatch::new();
    let start = Instant::now();
    let read = |second: u64, oldest: i64, next: i64| {
        let at = start + Duration::from_secs(second);
        decide_feed_sequencer_lag(&watch.observe(&pending_group(Some(oldest), next, 9), at)).status
    };
    assert_eq!(read(0, 1_000, 500_000), HealthStatus::Passing);
    assert_eq!(read(5, 2_000, 600_000), HealthStatus::Passing);
    assert_eq!(read(10, 3_000, 700_000), HealthStatus::Failing);
    assert_eq!(read(60, 499_999, 800_000), HealthStatus::Failing);
    assert_eq!(
        read(61, 500_000, 900_000),
        HealthStatus::Passing,
        "every group from before the first read moved"
    );
}

/// A reader that saved the next position `n` has read the groups below
/// `n`: the groups it still has to read run from `n` to the last group.
#[test]
fn a_reader_is_behind_by_the_groups_from_its_saved_position_to_the_last_group() {
    let lag = |last: i64, saved: i64| FeedLagFacts {
        pending: pending_group(None, 1, 0),
        current_position: FeedPosition::end_of_group(last).expect("a position"),
        newest_sequenced_at: None,
        readers: vec![ReaderLagFact {
            name: "audit".to_owned(),
            next_position: saved,
            moved_at: chrono::Utc::now(),
            position_age: Duration::from_secs(3),
            max_lag: Duration::from_secs(60),
        }],
        readers_truncated: false,
    };
    let behind = |last, saved| {
        feed_facts(
            &lag(last, saved),
            &FeedSequencerWatch::new(),
            Instant::now(),
        )
        .readers[0]
            .positions_behind
    };
    assert_eq!(behind(10, 11), 0, "the reader read the last group");
    assert_eq!(behind(10, 4), 7, "groups 4 to 10 remain");
    assert_eq!(behind(0, 1), 0, "an empty feed");
    assert_eq!(
        behind(3, 9),
        0,
        "a saved position past the head is not behind"
    );
}

/// Writes the rows that the served read must find: a worker snapshot with a
/// released task, a reader three groups behind whose position is old, and
/// one more group that stays pending.
async fn seed_workers_and_feed(fixture: &TaskSendFixture) {
    let client = crate::test_support::connect(fixture.pool.url()).await;
    let queue = fixture.ids.queues["default"];
    insert_snapshot(&client, &Snapshot::of(fixture.ids.worker_id), &[queue]).await;
    for _ in 0..3 {
        let event = event_of(
            FeedEventKind::TaskRunSent,
            Uuid::new_v4(),
            chrono::Utc::now(),
        );
        write_group(&client, &[event]).await;
    }
    sequence_once(
        &fixture.core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        None,
    )
    .await
    .expect("sequence the groups");
    let name = FeedReaderName::parse("audit").expect("a name");
    let lag = FeedMaxLag::new(Duration::from_secs(60)).expect("a lag");
    register_reader(
        &fixture.core,
        StatementLog::Off,
        &name,
        FeedStart::Oldest,
        lag,
    )
    .await
    .expect("register the reader");
    client
        .batch_execute(
            "UPDATE perennial.perennial_feed_readers SET moved_at = moved_at - interval '5 minutes'; \
             UPDATE perennial.perennial_worker_states SET app_databases_without_listen = '{orders}', \
                 app_databases_without_listen_since = '{2027-01-15 08:00:00+00}'",
        )
        .await
        .expect("age the reader, and take the LISTEN of a relay away");
    let event = event_of(
        FeedEventKind::TaskRunSent,
        Uuid::new_v4(),
        chrono::Utc::now(),
    );
    write_group(&client, &[event]).await;
}

fn check_named(report: &HealthReport, name: HealthCheckName) -> &HealthCheck {
    report
        .checks
        .iter()
        .find(|check| check.name == name)
        .unwrap_or_else(|| panic!("check {name:?} in the report"))
}

/// The served read: the worker snapshot, the reader lag, the pending group
/// and the horizon come from the rows of the database.
#[tokio::test]
async fn a_served_health_read_wires_the_workers_the_feed_and_the_horizon() {
    let fixture = TaskSendFixture::new().await;
    seed_workers_and_feed(&fixture).await;
    let watch = FeedSequencerWatch::new();
    let report = read_health(&fixture.core, StatementLog::Off, settings(&watch, 1_000))
        .await
        .expect("read the health");

    let reader_lag = check_named(&report, HealthCheckName::FeedReaderLag);
    assert_eq!(
        reader_lag.status,
        HealthStatus::Failing,
        "{}",
        reader_lag.detail
    );
    assert!(reader_lag
        .detail
        .contains("reader audit is 3 positions behind"));
    let sequencer = check_named(&report, HealthCheckName::FeedSequencerLag);
    assert_eq!(
        sequencer.status,
        HealthStatus::Passing,
        "first sight of the group"
    );
    assert!(
        sequencer.detail.starts_with("1 groups are pending"),
        "{}",
        sequencer.detail
    );
    let body = check_named(&report, HealthCheckName::TaskBodyMissing);
    assert_eq!(body.status, HealthStatus::Failing, "{}", body.detail);
    let relays = check_named(&report, HealthCheckName::AppDatabaseRelays);
    assert_eq!(relays.status, HealthStatus::Failing, "{}", relays.detail);
    assert!(
        relays
            .detail
            .contains("(orders since 2027-01-15T08:00:00Z)"),
        "{}",
        relays.detail
    );
    let horizon = check_named(&report, HealthCheckName::FutureIdRanges);
    assert_eq!(horizon.status, HealthStatus::Failing, "{}", horizon.detail);
    assert!(
        horizon.detail.contains("of 1000 ranges ahead"),
        "{}",
        horizon.detail
    );
}

/// The served health report on a database with no feed row and no worker
/// snapshot passes its checks.
#[tokio::test]
async fn health_and_database_time() {
    let fixture = TaskSendFixture::new().await;
    let before = chrono::Utc::now();
    let watch = FeedSequencerWatch::new();
    let report = read_health(&fixture.core, StatementLog::Off, settings(&watch, 0))
        .await
        .expect("read the health");
    let after = chrono::Utc::now();
    assert_eq!(report.checks.len(), HealthCheckName::ALL.len());
    assert!(
        report
            .checks
            .iter()
            .all(|check| check.status == HealthStatus::Passing),
        "{:?}",
        report.checks
    );
    assert_eq!(
        report.workers.not_yet_reported().count(),
        1,
        "the registered worker"
    );
    assert!(report.child_exits.is_empty());

    let database_time = super::database_time(&fixture.core, StatementLog::Off)
        .await
        .expect("read the database time");
    let slack = chrono::TimeDelta::seconds(5);
    assert!(database_time >= before - slack && database_time <= after + slack);
}

/// A declared-dead worker that the recovery pass has already reaped is
/// listed with its state.
#[tokio::test]
async fn health_lists_a_declared_dead_worker_with_its_state() {
    let fixture = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fixture.pool.url()).await;
    client
        .execute(
            "UPDATE perennial.perennial_workers \
             SET dead_at = perennial.perennial_now(), reaped_at = perennial.perennial_now() \
             WHERE worker_id = $1",
            &[&fixture.ids.worker_id],
        )
        .await
        .expect("declare and reap the worker dead");
    let watch = FeedSequencerWatch::new();
    let report = read_health(&fixture.core, StatementLog::Off, settings(&watch, 0))
        .await
        .expect("read the health");
    let silent = report
        .workers
        .not_yet_reported()
        .next()
        .expect("the worker that never reported");
    assert!(matches!(
        silent.state,
        super::worker_facts::WorkerStateOfRow::DeclaredDead { .. }
    ));
}

#[test]
fn longest_ending_of_refuses_non_finite_values_and_clamps_finite_negative_to_zero() {
    use super::health::longest_ending_of;
    assert_eq!(
        longest_ending_of(-2.0).expect("finite negative clamps"),
        Duration::ZERO
    );
    assert_eq!(
        longest_ending_of(1.5).expect("positive duration"),
        Duration::from_millis(1_500)
    );
    for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert!(
            matches!(
                longest_ending_of(bad),
                Err(perennial_core_db::db::row_decode::RowDecodeError::Shape { .. })
            ),
            "{bad}"
        );
    }
}
