//! The retention of a worker built by `run_worker`, on PostgreSQL 18.2: the
//! worker registers its declared class and opens the leaves of the days
//! ahead at its start; with the test clock past the end of a leaf, the
//! recovery turn closes the range; past its period, the turn detaches the
//! leaves (a reader that holds the parent makes the detach time out, leaves
//! it pending, and the next turn finishes it), drops them, and writes
//! `state = 4`. No gate holds the turn: the turn runs on its own interval.
//!
//! The purge of a pinned range runs beside the recovery turns: an index build
//! that waits for an older transaction holds neither a recovery turn nor the
//! stop of the worker. A unit that the first coverage pass could not make is
//! logged at the start.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::path::Path;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde_json::json;
use uuid::Uuid;

use super::serve_tests::{assert_nothing_left, assert_stopped_clean, RunningWorker, ANSWER};
use super::tests::{
    definitions, ended_run, registered_class, send_item_when_open, send_when_open, until,
    worker_document_on, BOOT_WAIT, TASK_NAME,
};
use super::{BootStep, WorkerManifest, WORKER_BOOT};
use crate::worker::executor::slots::scripted::child_answering_every_run;
use perennial_core_model::catalog::RunEndKind;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::broker::test_clock::INSTALL_TEST_CLOCK_SQL;
use perennial_core_store::history::enqueue::{TaskSendDue, TaskSendItem};
use perennial_core_store::test_support::{LogCapture, TestDatabase};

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
                    round(extract(epoch FROM perennial.perennial_uuid_time(upper_id) \
                                           - perennial.perennial_uuid_time(lower_id)) / 86400)::bigint \
             FROM perennial.perennial_partition_ranges \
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
            "SELECT count(*) FROM perennial.perennial_partition_ranges WHERE retention_class_id = $1",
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
            "SELECT perennial.perennial_test_clock_advance(make_interval(secs => $1::float8))",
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
             WHERE n.nspname = 'perennial' AND c.relname LIKE $1 \
             ORDER BY c.relname LIMIT 1",
            &[&format!("perennial\\_task\\_runs\\_c{class}\\_%")],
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
             WHERE n.nspname = 'perennial' AND c.relname = $1",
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
    let database = perennial_core_store::test_support::installed_database().await;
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
        .query_one("SELECT count(*) FROM perennial.perennial_task_runs", &[])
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

/// Days that the test clock moves until a leaf of 1 day is past the 14 day
/// period of its class, counted from its last instant.
const PAST_THE_PURGE_TIME_DAYS: i64 = 16;
/// The delay of the run that pins its range: longer than every clock move of a
/// test.
const PINNING_DELAY: Duration = Duration::from_secs(90 * 86_400);
/// The longest stop of a worker whose purge waits: shorter than the 30 seconds
/// after which the purge ends the wait of its index build by itself.
const STOP_BESIDE_A_PURGE: Duration = Duration::from_secs(20);
/// The longest time until the server ends a statement after its cancel request.
const CANCEL_WAIT: Duration = Duration::from_secs(10);

/// An index build that a backend runs: its process id and its start.
type RunningBuild = (i32, DateTime<Utc>);

/// A serving worker whose purge waits in an index build, which waits for the
/// end of `older`.
struct WaitingPurge {
    database: TestDatabase,
    worker: RunningWorker,
    /// The transaction that is older than the build.
    older: tokio_postgres::Client,
    /// The waiting run that pins the range.
    pinning: Uuid,
    build: RunningBuild,
}

fn manifest_of(database: &TestDatabase, pid_file: &Path) -> WorkerManifest {
    let command = child_answering_every_run(pid_file, ANSWER);
    let mut document = worker_document_on(database.url(), &command);
    document["recovery"]["check_interval_micros"] = json!(RECOVERY_EVERY_MICROS);
    parsed(&document)
}

/// The index build that a backend of the database runs, when one runs.
async fn running_build(database: &TestDatabase) -> Option<RunningBuild> {
    database
        .client()
        .query_opt(
            "SELECT pid, query_start FROM pg_stat_activity \
             WHERE datname = current_database() AND state = 'active' \
               AND query LIKE 'CREATE INDEX CONCURRENTLY%' LIMIT 1",
            &[],
        )
        .await
        .expect("read the running statements")
        .map(|row| (row.get(0), row.get(1)))
}

impl WaitingPurge {
    /// A first worker ends one run and leaves one delayed run in the same
    /// range. After its stop the clock passes the period of the range. The
    /// worker that starts then purges the range at once, and the build of its
    /// index waits for a transaction that the test holds open.
    async fn start(dir: &TestDir) -> WaitingPurge {
        let database = perennial_core_store::test_support::installed_database().await;
        database
            .client()
            .batch_execute(INSTALL_TEST_CLOCK_SQL)
            .await
            .expect("install the test clock");
        let first_pid = dir.file("first.pid");
        let first =
            RunningWorker::start(manifest_of(&database, Path::new(&first_pid)), definitions());
        let class = registered_class(&database).await;
        let pool = session_core_pool_for_test_url(database.url(), 2);
        let ended = send_when_open(&pool, class, b"{}").await;
        assert_eq!(ended_run(&pool, ended).await.outcome, RunEndKind::Completed);
        let mut delayed = TaskSendItem::new(TASK_NAME, class, b"{}".to_vec());
        delayed.due = TaskSendDue::AfterDelay(PINNING_DELAY);
        let pinning = send_item_when_open(&pool, &delayed).await;
        pool.close();
        assert_stopped_clean(&first.stop().await);

        advance_clock_days(&database, PAST_THE_PURGE_TIME_DAYS).await;
        let older = database.connect().await;
        older
            .batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM pg_class")
            .await
            .expect("open a transaction with a snapshot");
        let pid_file = dir.file("child.pid");
        let worker =
            RunningWorker::start(manifest_of(&database, Path::new(&pid_file)), definitions());
        until("the purge builds an index", STEP_WAIT, || async {
            running_build(&database).await.is_some()
        })
        .await;
        let build = running_build(&database)
            .await
            .expect("the build waits for the older transaction");
        WaitingPurge {
            database,
            worker,
            older,
            pinning,
            build,
        }
    }
}

/// The state of the queue entry of the task run `run`.
async fn queue_state(database: &TestDatabase, run: Uuid) -> i16 {
    database
        .client()
        .query_one(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the state of a queue entry")
        .get(0)
}

/// The recovery turns keep their interval while the purge waits: a claim whose
/// lease expired after the build began is returned while the same build still
/// waits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_recovery_turn_returns_an_expired_claim_while_the_purge_of_the_worker_waits() {
    let dir = TestDir::new();
    let waiting = WaitingPurge::start(&dir).await;
    let WaitingPurge {
        database,
        worker,
        older,
        pinning,
        build,
    } = waiting;
    let claimed = database
        .client()
        .execute(
            "UPDATE perennial.perennial_attempt_queue \
             SET state = 2, \
                 worker_id = (SELECT min(worker_id) FROM perennial.perennial_workers), \
                 claim_generation = nextval('perennial.perennial_claim_generation'), \
                 claimed_at = perennial.perennial_now() - interval '120 seconds', \
                 lease_until = perennial.perennial_now() - interval '60 seconds', claims = 1 \
             WHERE task_run_id = $1 AND state = 1",
            &[&pinning],
        )
        .await
        .expect("plant a claim whose lease expired");
    assert_eq!(claimed, 1, "the delayed run waited");

    until("the claim returns or the build ends", STEP_WAIT, || async {
        queue_state(&database, pinning).await == 1 || running_build(&database).await != Some(build)
    })
    .await;
    assert_eq!(
        (
            queue_state(&database, pinning).await,
            running_build(&database).await
        ),
        (1, Some(build)),
        "a recovery turn returned the claim while the purge waited"
    );

    older.batch_execute("COMMIT").await.expect("commit");
    drop(older);
    assert_stopped_clean(&worker.stop().await);
    assert_nothing_left(Path::new(&dir.file("child.pid")), &[&database]).await;
    database.drop().await;
}

/// The stop of a worker does not wait for its purge: it ends the turn, and the
/// server ends the index build of it although the older transaction is still
/// open.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_stop_of_a_worker_ends_a_purge_that_waits_and_its_index_build() {
    let dir = TestDir::new();
    let waiting = WaitingPurge::start(&dir).await;
    let WaitingPurge {
        database,
        worker,
        older,
        ..
    } = waiting;

    let asked = Instant::now();
    let stopped = worker.stop().await;
    let took = asked.elapsed();

    assert!(
        took < STOP_BESIDE_A_PURGE,
        "the stop waited for the purge: it took {took:?}"
    );
    until("the server ends the build", CANCEL_WAIT, || async {
        running_build(&database).await.is_none()
    })
    .await;
    older.batch_execute("COMMIT").await.expect("commit");
    drop(older);
    assert_stopped_clean(&stopped);
    assert_nothing_left(Path::new(&dir.file("child.pid")), &[&database]).await;
    database.drop().await;
}

/// The first coverage pass of a worker cannot make one class partition (a table
/// has its name). The worker logs the unit with its cause and serves.
#[tokio::test]
async fn a_worker_logs_each_unit_that_its_first_coverage_pass_could_not_make() {
    let capture = LogCapture::new();
    let _guard = capture.set_default();
    let database = perennial_core_store::test_support::installed_database().await;
    database
        .client()
        .batch_execute(
            "INSERT INTO perennial.perennial_retention_classes \
                 (retention_class_id, family, kind, period_days, leaf_days) \
             VALUES (1, 1, 1, 14, 1); \
             CREATE TABLE perennial.perennial_task_run_output_c1 (stray integer)",
        )
        .await
        .expect("take the name of a class partition");
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let worker = RunningWorker::start(manifest_of(&database, Path::new(&pid_file)), definitions());
    let serves = || {
        capture.events().iter().any(|event| {
            event.target == WORKER_BOOT && event.field("step") == Some(BootStep::Serving.as_str())
        })
    };
    until("the worker serves", BOOT_WAIT, || {
        let serves = serves();
        async move { serves }
    })
    .await;

    let lines: Vec<String> = capture
        .lines_starting(
            tracing::Level::WARN,
            "worker boot: the partition coverage of",
        )
        .into_iter()
        .map(|line| line.message)
        .collect();
    assert_eq!(lines.len(), 1, "one line for the failed unit: {lines:?}");
    assert!(
        lines[0].contains("perennial_task_run_output")
            && lines[0].contains("it exists already as a table that is attached to none"),
        "the line names the unit and its cause: {lines:?}"
    );
    assert_stopped_clean(&worker.stop().await);
    database.drop().await;
}
