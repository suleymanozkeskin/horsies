//! When a class admits a run and when its records go, on PostgreSQL 18.2: a
//! range that a clock jump closed, the ranges ahead at a leaf boundary, the
//! partitions of a new class and of a class that is kept for ever, the length
//! of a period in a session with a clock change, and a detach in a database
//! with a short default `statement_timeout`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use tokio_postgres::Client;
use uuid::Uuid;

use super::{close_eligible_ranges, drop_expired_ranges, ensure_partition_coverage};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendMode, SendTaskError};
use crate::broker::history_reads::read_task_run_detail;
use crate::broker::ops::health::{
    read_health, HealthCheck, HealthCheckName, HealthReadSettings, HealthStatus,
};
use crate::broker::ops::health_facts::FeedSequencerWatch;
use crate::broker::pools::session_core_pool_for_test_url;
use crate::broker::workflow_reads::{
    read_workflow_run, WorkflowAbsenceReason, WorkflowReadOutcome,
};
use crate::history::commands::{CloseOptions, CoverageOptions, DropOptions};
use crate::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::history::outcomes::{CoveragePassReport, RangeDropOutcome};
use crate::history::reads::detail::{TaskAbsenceReason, TaskReadOutcome};
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;
use crate::test_support::LogCapture;
use perennial_core_db::db::CorePool;
use perennial_core_model::core::defaults::LEAF_LEAD_TIME_REQUIRED_LEAVES;

const DAY: Duration = Duration::from_secs(86_400);
/// The longest time that a test waits for a state of the server.
const STATE_WAIT_LIMIT: Duration = Duration::from_secs(30);
/// The longest time of a send that waits for no lock.
const SEND_LIMIT: Duration = Duration::from_secs(10);
/// The pause between two reads of the state of the server.
const POLL: Duration = Duration::from_millis(20);

/// Sends one plain task run of `class` whose id is born at the database clock.
async fn send_now(fx: &TaskSendFixture, class: i16) -> Result<Uuid, SendTaskError> {
    send_on(&fx.core, fx, class).await
}

/// As [`send_now`], on the connections of `pool`.
async fn send_on(pool: &CorePool, fx: &TaskSendFixture, class: i16) -> Result<Uuid, SendTaskError> {
    let id = fx.mint_id_at_db_now().await;
    let mut item = TaskSendItem::new("plain_task", class, br#"{"n":1}"#.to_vec());
    item.task_run_id = Some(id);
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
    send_task(
        pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .map(|_sent| id)
}

async fn coverage_pass(fx: &TaskSendFixture) -> CoveragePassReport {
    let report =
        ensure_partition_coverage(&fx.core, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("a coverage pass");
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    report
}

/// Sets the clock of the database back by `by`, a part of what it was moved
/// ahead before.
async fn set_the_clock_back(fx: &TaskSendFixture, by: Duration) {
    let micros = i64::try_from(by.as_micros()).expect("a short time");
    let _now: DateTime<Utc> = sql::query_scalar(
        "SELECT perennial.perennial_test_clock_advance(-($1::bigint) * interval '1 microsecond')",
    )
    .bind(micros)
    .fetch_one(&fx.pool)
    .await
    .expect("set the test clock back");
}

/// Registers the class `class` of `family` (1 task, 2 workflow) with a period
/// of three days.
async fn register_period_class(fx: &TaskSendFixture, class: i16, family: i16) {
    sql::query(
        "INSERT INTO perennial.perennial_retention_classes \
             (retention_class_id, family, kind, period_days, leaf_days) \
         VALUES ($1, $2, 1, 3, 1)",
    )
    .bind(class)
    .bind(family)
    .execute(&fx.pool)
    .await
    .expect("register a class");
}

/// The range of `class` that holds the current time of the database: its id and
/// its state.
async fn current_range(fx: &TaskSendFixture, class: i16) -> (i32, i16) {
    let row = sql::query(
        "SELECT range_id, state FROM perennial.perennial_partition_ranges \
         WHERE retention_class_id = $1 \
           AND perennial.perennial_uuid_time(lower_id) <= perennial.perennial_now() \
           AND perennial.perennial_uuid_time(upper_id) > perennial.perennial_now()",
    )
    .bind(class)
    .fetch_one(&fx.pool)
    .await
    .expect("read the current range");
    (row.get("range_id"), row.get("state"))
}

async fn state_of(fx: &TaskSendFixture, range_id: i32) -> i16 {
    sql::query_scalar("SELECT state FROM perennial.perennial_partition_ranges WHERE range_id = $1")
        .bind(range_id)
        .fetch_one(&fx.pool)
        .await
        .expect("read the state of a range")
}

/// Waits until `condition`, a query of one boolean, holds or `ended` is true.
async fn wait_until(observer: &Client, what: &str, condition: &str, ended: impl Fn() -> bool) {
    let started = Instant::now();
    loop {
        let holds: bool = observer
            .query_one(condition, &[])
            .await
            .expect("read the state of the server")
            .get(0);
        if holds || ended() {
            return;
        }
        assert!(
            started.elapsed() < STATE_WAIT_LIMIT,
            "{what}: not within {STATE_WAIT_LIMIT:?}"
        );
        tokio::time::sleep(POLL).await;
    }
}

/// Sets the default `setting` of the database for the sessions that open after
/// it.
async fn set_database_default(fx: &TaskSendFixture, setting: &str, value: &str) {
    let client = crate::test_support::connect(fx.pool.url()).await;
    client
        .batch_execute(&format!(
            "DO $$ BEGIN \
                 EXECUTE format('ALTER DATABASE %I SET {setting} = %L', current_database(), \
                                '{value}'); \
             END $$"
        ))
        .await
        .expect("set a default of the database");
}

/// The clock of the server jumps three days ahead, a close pass closes ranges
/// whose end is still ahead, and the clock is set back. The next coverage pass
/// opens them again, logs each one, and a send passes. A closed range that a
/// purge marked, and a range whose end passed, stay closed.
#[tokio::test]
async fn a_range_that_a_clock_jump_closed_is_open_again_after_the_next_coverage_pass() {
    let fx = TaskSendFixture::new().await;
    let (class, purged_class) = (fx.period_14d_class, fx.period_30d_class);
    let first_day = fx.db_now().await.date_naive();
    let (first_range, _open) = current_range(&fx, class).await;
    fx.advance_clock(3 * DAY).await;
    let _covered = coverage_pass(&fx).await;
    fx.advance_clock(3 * DAY).await;
    let closed = close_eligible_ranges(&fx.core, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("a close pass");
    assert!(closed.closed_count() >= 3, "{closed:?}");
    set_the_clock_back(&fx, 3 * DAY).await;
    let (purged_range, state) = current_range(&fx, purged_class).await;
    assert_eq!(state, 2, "the jump closed the current range");
    sql::query(
        "UPDATE perennial.perennial_partition_ranges SET purged_at = perennial.perennial_now() \
         WHERE range_id = $1",
    )
    .bind(purged_range)
    .execute(&fx.pool)
    .await
    .expect("mark a closed range for purge");
    let refused = send_now(&fx, class).await;
    assert!(
        matches!(
            refused,
            Err(SendTaskError::IdRangeNotOpen {
                range_id: Some(_),
                ..
            })
        ),
        "the current range is closed: {refused:?}"
    );

    let capture = LogCapture::new();
    let installed = capture.set_default();
    let report = coverage_pass(&fx).await;
    drop(installed);

    let sent = send_now(&fx, class).await;
    assert!(
        sent.is_ok(),
        "the range is open again: {sent:?}, {report:?}"
    );
    let lines: Vec<String> = capture
        .lines_starting(tracing::Level::WARN, "partition range")
        .into_iter()
        .map(|line| line.message)
        .collect();
    assert_eq!(lines.len(), report.ranges_reopened, "{lines:?}, {report:?}");
    assert!(report.ranges_reopened >= 1, "{report:?}");
    let of_the_first_day = CoverageOptions {
        explicit_dates: Some((first_day, first_day)),
        ..CoverageOptions::default()
    };
    let past = ensure_partition_coverage(&fx.core, StatementLog::Off, &of_the_first_day)
        .await
        .expect("a coverage pass of a day that passed");
    assert_eq!(past.ranges_reopened, 0, "{past:?}");
    assert_eq!(
        (
            state_of(&fx, purged_range).await,
            state_of(&fx, first_range).await
        ),
        (2, 2),
        "a range that a purge marked and a range whose end passed stay closed"
    );
}

/// A second after a leaf boundary the first range ahead is the current range:
/// the health check of the ranges ahead still passes before the next coverage
/// pass.
#[tokio::test]
async fn the_ranges_ahead_are_enough_after_midnight_and_before_the_next_coverage_pass() {
    let fx = TaskSendFixture::new().await;
    let now = fx.db_now().await;
    let after_midnight = (now.date_naive() + chrono::Duration::days(1))
        .and_hms_opt(0, 0, 1)
        .expect("a time")
        .and_utc();
    fx.advance_clock((after_midnight - now).to_std().expect("a time ahead"))
        .await;

    let check = future_id_ranges(&fx).await;

    assert_eq!(check.status, HealthStatus::Passing, "{}", check.detail);
}

/// The health check of the ranges ahead, with the requirement of the engine.
async fn future_id_ranges(fx: &TaskSendFixture) -> HealthCheck {
    let watch = FeedSequencerWatch::new();
    let settings = HealthReadSettings {
        sequencer_watch: &watch,
        ranges_required: u32::from(LEAF_LEAD_TIME_REQUIRED_LEAVES),
    };
    read_health(&fx.core, StatementLog::Off, settings)
        .await
        .expect("read the health")
        .checks
        .into_iter()
        .find(|check| check.name == HealthCheckName::FutureIdRanges)
        .expect("the check of the ranges ahead")
}

/// A class that is kept for ever has no id range: it is open once each of its
/// partitions exists. A send before that is refused as not open, also when only
/// a table that a later write needs has no partition, and the health check
/// names the class. The next coverage pass opens the class.
#[tokio::test]
async fn a_class_kept_for_ever_is_not_open_before_its_partitions_exist() {
    let fx = TaskSendFixture::new().await;
    let class = fx.forever_class;
    for table in ["perennial_task_runs", "perennial_task_run_ends"] {
        sql::query(&format!("DROP TABLE perennial.{table}_c{class}"))
            .execute(&fx.pool)
            .await
            .expect("drop a partition of the class");
        // A pool remembers a class that it found open: this one has found none.
        let pool = session_core_pool_for_test_url(fx.pool.url(), 4);

        let refused = send_on(&pool, &fx, class).await;
        assert!(
            matches!(
                &refused,
                Err(SendTaskError::IdRangeNotOpen {
                    item_index: 0,
                    retention_class_id,
                    range_id: None,
                }) if *retention_class_id == class
            ),
            "the class has no partition of {table}: {refused:?}"
        );
        let check = future_id_ranges(&fx).await;
        assert_eq!(check.status, HealthStatus::Failing, "{}", check.detail);
        assert!(
            check.detail.contains(&format!("class {class} has 0 of 1")),
            "{}",
            check.detail
        );

        let _covered = coverage_pass(&fx).await;
        let sent = send_on(&pool, &fx, class).await;
        assert!(sent.is_ok(), "the class is open: {sent:?}");
        let check = future_id_ranges(&fx).await;
        assert_eq!(check.status, HealthStatus::Passing, "{}", check.detail);
        pool.close();
    }
}

/// The 48 bits of an id reach the year 10889, and no leaf holds such a day. A
/// read of the last id finds no run, in the task and in the workflow form.
#[tokio::test]
async fn a_read_of_an_id_after_the_year_9999_finds_no_run() {
    let fx = TaskSendFixture::new().await;
    register_period_class(&fx, 78, 2).await;
    let _covered = coverage_pass(&fx).await;
    let last = Uuid::parse_str("ffffffff-ffff-7fff-bfff-ffffffffffff").expect("an id");

    let task = read_task_run_detail(&fx.core, StatementLog::Off, last, None, None, None).await;
    assert!(
        matches!(
            task,
            Ok(TaskReadOutcome::Absent {
                reason: TaskAbsenceReason::RunNotFound,
                ..
            })
        ),
        "{task:?}"
    );
    let workflow = read_workflow_run(&fx.core, StatementLog::Off, last, None, None).await;
    assert!(
        matches!(
            workflow,
            Ok(WorkflowReadOutcome::Absent(
                WorkflowAbsenceReason::RunNotFound
            ))
        ),
        "{workflow:?}"
    );
}

/// A backend of the database waits for a lock.
const A_BACKEND_WAITS: &str = "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
     WHERE datname = current_database() AND wait_event_type = 'Lock')";

/// The indexes of `table`.
async fn index_count(fx: &TaskSendFixture, table: &str) -> i64 {
    sql::query_scalar(
        "SELECT count(*) FROM pg_index WHERE indrelid = to_regclass('perennial.' || $1)",
    )
    .bind(table)
    .fetch_one(&fx.pool)
    .await
    .expect("count the indexes of a table")
}

/// A transaction of the app that wrote a task run is open while a worker makes
/// the partitions of a new class. The worker does not wait for its end, and no
/// send of another class waits behind the worker. The new partitions have the
/// indexes of their tables, and the class takes a send.
#[tokio::test]
async fn the_partitions_of_a_new_class_make_no_send_of_another_class_wait() {
    const NEW_CLASS: i16 = 77;
    let fx = TaskSendFixture::new().await;
    register_period_class(&fx, NEW_CLASS, 1).await;
    let writer = crate::test_support::connect(fx.pool.url()).await;
    // The lock that an insert of a task run holds until the end of its transaction.
    writer
        .batch_execute("BEGIN; LOCK TABLE perennial.perennial_task_runs IN ROW EXCLUSIVE MODE")
        .await
        .expect("open a transaction that wrote a task run");
    let observer = crate::test_support::connect(fx.pool.url()).await;

    let worker_pool = session_core_pool_for_test_url(fx.pool.url(), 4);
    let coverage = tokio::spawn(async move {
        ensure_partition_coverage(&worker_pool, StatementLog::Off, &CoverageOptions::default())
            .await
    });
    wait_until(
        &observer,
        "the coverage pass ends or waits",
        A_BACKEND_WAITS,
        || coverage.is_finished(),
    )
    .await;
    let sent = tokio::time::timeout(SEND_LIMIT, send_now(&fx, fx.period_14d_class)).await;
    writer.batch_execute("ROLLBACK").await.expect("roll back");
    let report = coverage
        .await
        .expect("the task of the coverage pass")
        .expect("a coverage pass");

    assert!(
        matches!(sent, Ok(Ok(_))),
        "a send of another class does not wait behind the new partitions: {sent:?}"
    );
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let own_partition = format!("perennial_task_runs_c{NEW_CLASS}");
    assert_eq!(
        index_count(&fx, &own_partition).await,
        index_count(&fx, "perennial_task_runs").await,
        "the attached partition has the indexes of its table"
    );
    let sent = send_now(&fx, NEW_CLASS).await;
    assert!(sent.is_ok(), "the new class takes a send: {sent:?}");
}

/// The next day of 23 hours in New York: the first hour of it.
async fn next_short_day_in_new_york(fx: &TaskSendFixture) -> DateTime<Utc> {
    sql::query_scalar(
        "SELECT day::timestamp AT TIME ZONE 'America/New_York' \
         FROM generate_series((perennial.perennial_now() + interval '30 days')::date, \
                              (perennial.perennial_now() + interval '430 days')::date, \
                              interval '1 day') AS day \
         WHERE ((day + interval '1 day')::timestamp AT TIME ZONE 'America/New_York') \
               - (day::timestamp AT TIME ZONE 'America/New_York') = interval '23 hours' \
         ORDER BY day LIMIT 1",
    )
    .fetch_one(&fx.pool)
    .await
    .expect("find a day of 23 hours")
}

/// A period of 14 days has 336 hours, also in a session whose time zone skips
/// an hour inside it: the range stays until the last of them and goes after it.
#[tokio::test]
async fn a_range_keeps_its_whole_period_in_a_session_whose_clock_changes_inside_it() {
    let fx = TaskSendFixture::new().await;
    let class = fx.period_14d_class;
    let (range_id, _open) = current_range(&fx, class).await;
    let closed_at = next_short_day_in_new_york(&fx).await - chrono::Duration::days(5);
    sql::query(
        "UPDATE perennial.perennial_partition_ranges SET state = 2, closed_at = $2 \
         WHERE range_id = $1",
    )
    .bind(range_id)
    .bind(closed_at)
    .execute(&fx.pool)
    .await
    .expect("close the range five days before the clock change");
    set_database_default(&fx, "timezone", "America/New_York").await;
    let pool = session_core_pool_for_test_url(fx.pool.url(), 4);
    let half_an_hour_before = closed_at + chrono::Duration::minutes(336 * 60 - 30);
    let ahead = half_an_hour_before - fx.db_now().await;
    fx.advance_clock(ahead.to_std().expect("a time ahead"))
        .await;

    let early = drop_expired_ranges(&pool, StatementLog::Off, &DropOptions::default())
        .await
        .expect("a drop pass inside the period");
    assert_eq!(
        state_of(&fx, range_id).await,
        2,
        "the range stays for its whole period: {early:?}"
    );

    fx.advance_clock(Duration::from_secs(3_600)).await;
    let due = drop_expired_ranges(&pool, StatementLog::Off, &DropOptions::default())
        .await
        .expect("a drop pass after the period");
    assert_eq!(state_of(&fx, range_id).await, 4, "{due:?}");
}

/// A backend of the database has run one detach for three seconds.
const DETACH_RAN_THREE_SECONDS: &str = "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
     WHERE datname = current_database() AND state = 'active' \
       AND query LIKE 'ALTER TABLE%DETACH PARTITION%CONCURRENTLY' \
       AND clock_timestamp() - query_start > interval '3 seconds')";

/// The database has a default `statement_timeout` that is shorter than the
/// wait of a detach for an older reader of the table: the detach has its own
/// timeout, and the pass drops the range once the reader ended.
#[tokio::test]
async fn a_short_default_statement_timeout_does_not_cancel_a_detach() {
    let fx = TaskSendFixture::new().await;
    fx.advance_clock(2 * DAY).await;
    let closed = close_eligible_ranges(&fx.core, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("a close pass");
    assert!(closed.closed_count() >= 1, "{closed:?}");
    fx.advance_clock(15 * DAY).await;
    let reader = crate::test_support::connect(fx.pool.url()).await;
    reader
        .batch_execute("BEGIN; SELECT count(*) FROM perennial.perennial_task_runs")
        .await
        .expect("open a reader of the table");
    let observer = crate::test_support::connect(fx.pool.url()).await;
    set_database_default(&fx, "statement_timeout", "2s").await;

    let worker_pool = session_core_pool_for_test_url(fx.pool.url(), 4);
    let pass = tokio::spawn(async move {
        drop_expired_ranges(&worker_pool, StatementLog::Off, &DropOptions::default()).await
    });
    wait_until(
        &observer,
        "the detach runs longer than the default timeout",
        DETACH_RAN_THREE_SECONDS,
        || pass.is_finished(),
    )
    .await;
    reader.batch_execute("COMMIT").await.expect("commit");
    let report = pass
        .await
        .expect("the task of the drop pass")
        .expect("a drop pass");

    assert!(
        report
            .fact_outcomes
            .iter()
            .all(|outcome| !matches!(outcome, RangeDropOutcome::DetachDeferred { .. })),
        "no detach is cancelled: {report:?}"
    );
    assert!(
        report
            .fact_outcomes
            .iter()
            .any(|outcome| matches!(outcome, RangeDropOutcome::Dropped { .. })),
        "{report:?}"
    );
}
