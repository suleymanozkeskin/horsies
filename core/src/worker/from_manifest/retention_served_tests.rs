//! The retention of a worker built by `run_worker`, on PostgreSQL 18.2: the
//! worker registers its declared class and opens the leaves of the days
//! ahead at its start; with the test clock past the end of a leaf, the
//! recovery turn closes the range; past its period, the turn detaches the
//! leaves (a reader that holds the parent makes the detach time out, leaves
//! it pending, and the next turn finishes it), drops them, and writes
//! `state = 4`. No gate holds the turn: the turn runs on its own interval.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::path::Path;
use std::time::Duration;

use serde_json::json;

use super::serve_tests::{assert_nothing_left, assert_stopped_clean, RunningWorker, ANSWER};
use super::tests::{definitions, parsed, registered_class, until, worker_document_on};
use crate::test_support::task_send_fixture::INSTALL_TEST_CLOCK_SQL;
use crate::test_support::TestDatabase;
use crate::worker::executor::slots::scripted::{child_answering_every_run, TestDir};

/// The recovery turn of the worker under test, in milliseconds (the least
/// that the manifest accepts).
const RECOVERY_EVERY_MICROS: u64 = 1_000_000;
/// The longest wait for one step of the retention of the worker.
const STEP_WAIT: Duration = Duration::from_secs(60);
/// Days that the test clock moves to pass the end of a leaf of 1 day.
const PAST_THE_LEAF_DAYS: i64 = 2;
/// Days that the test clock moves to pass the 14 day period of the class.
const PAST_THE_PERIOD_DAYS: i64 = 15;
const DAY_SECONDS: f64 = 86_400.0;

/// `(state, leaf width in days)` of the oldest range of the class `class`.
async fn oldest_range(database: &TestDatabase, class: i16) -> Option<(i16, i64)> {
    let row = database
        .client()
        .query_opt(
            "SELECT state, \
                    round(extract(epoch FROM horsies.horsies_uuid_time(upper_id) \
                                           - horsies.horsies_uuid_time(lower_id)) / 86400)::bigint \
             FROM horsies.horsies_partition_ranges \
             WHERE retention_class_id = $1 ORDER BY range_id LIMIT 1",
            &[&class],
        )
        .await
        .expect("read the oldest range");
    row.map(|row| (row.get(0), row.get(1)))
}

async fn range_count(database: &TestDatabase, class: i16) -> i64 {
    database
        .client()
        .query_one(
            "SELECT count(*) FROM horsies.horsies_partition_ranges WHERE retention_class_id = $1",
            &[&class],
        )
        .await
        .expect("count the ranges")
        .get(0)
}

async fn advance_clock_days(database: &TestDatabase, days: i64) {
    database
        .client()
        .query_one(
            "SELECT horsies.horsies_test_clock_advance(make_interval(secs => $1::float8))",
            &[&(days as f64 * DAY_SECONDS)],
        )
        .await
        .expect("advance the test clock");
}

async fn oldest_leaf_name(database: &TestDatabase, class: i16) -> Option<String> {
    database
        .client()
        .query_opt(
            "SELECT c.relname \
             FROM pg_inherits i \
             JOIN pg_class c ON c.oid = i.inhrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'horsies' AND c.relname LIKE $1 \
             ORDER BY c.relname LIMIT 1",
            &[&format!("horsies\\_task\\_runs\\_c{class}\\_%")],
        )
        .await
        .expect("read the oldest leaf name")
        .map(|row| row.get(0))
}

async fn leaf_detach_pending(database: &TestDatabase, leaf_name: &str) -> bool {
    database
        .client()
        .query_one(
            "SELECT coalesce(bool_or(i.inhdetachpending), false) \
             FROM pg_inherits i \
             JOIN pg_class c ON c.oid = i.inhrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'horsies' AND c.relname = $1",
            &[&leaf_name],
        )
        .await
        .expect("read the detach pending flag")
        .get(0)
}

/// A worker registers its class and opens the leaves ahead at its start; the
/// recovery turn closes a range past the end of its leaf, detaches its
/// leaves past the period (a timeout leaves the detach pending, the next
/// turn finishes it), drops them and writes `state = 4`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_served_worker_closes_detaches_and_drops_a_range_as_the_test_clock_passes_its_period() {
    let database = TestDatabase::create().await;
    database
        .client()
        .batch_execute(INSTALL_TEST_CLOCK_SQL)
        .await
        .expect("install the test clock");
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run(Path::new(&pid_file), ANSWER);
    let mut document = worker_document_on(database.url(), &command);
    document["recovery"]["check_interval_micros"] = json!(RECOVERY_EVERY_MICROS);
    let worker = RunningWorker::start(parsed(&document), definitions());

    let class = registered_class(&database).await;
    until("the worker opens the leaves ahead", STEP_WAIT, || async {
        range_count(&database, class).await >= 3
    })
    .await;
    assert_eq!(
        oldest_range(&database, class).await,
        Some((1, 1)),
        "an open range of a 1 day leaf"
    );

    advance_clock_days(&database, PAST_THE_LEAF_DAYS).await;
    until("the turn closes the range", STEP_WAIT, || async {
        oldest_range(&database, class).await.map(|range| range.0) == Some(2)
    })
    .await;

    let first_leaf = oldest_leaf_name(&database, class)
        .await
        .expect("the oldest leaf exists");
    let reader = database.connect().await;
    reader.batch_execute("BEGIN").await.expect("begin");
    reader
        .query_one("SELECT count(*) FROM horsies.horsies_task_runs", &[])
        .await
        .expect("hold the parent");
    advance_clock_days(&database, PAST_THE_PERIOD_DAYS).await;
    until(
        "the detach times out and stays pending",
        STEP_WAIT,
        || async {
            oldest_range(&database, class).await.map(|range| range.0) == Some(3)
                && leaf_detach_pending(&database, &first_leaf).await
        },
    )
    .await;

    reader.batch_execute("COMMIT").await.expect("commit");
    drop(reader);
    until("the next turn finishes the drop", STEP_WAIT, || async {
        oldest_range(&database, class).await.map(|range| range.0) == Some(4)
    })
    .await;
    assert!(!leaf_detach_pending(&database, &first_leaf).await);

    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    assert_nothing_left(Path::new(&pid_file), &[&database]).await;
    database.drop().await;
}
