//! A served worker with a metrics address, on PostgreSQL 18.2 with a
//! scripted child (a real process): it writes a snapshot row with its
//! seats and its child, serves `/metrics`, `/livez` and `/readyz`, and
//! counts the attempt of a task that it ran.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::net::Ipv4Addr;
use std::path::Path;
use std::time::Duration;

use serde_json::json;
use tokio::net::TcpStream;

use super::metrics_scrape::{free_port, get};
use super::serve_tests::{send_owed_notices, RunningWorker, ANSWER};
use super::test_child::{core_test_child_command, hold_the_later_boots, recorded_child_pids};
use super::tests::{
    definitions, ended_run, registered_class, send_when_open, until, worker_document_on, BOOT_WAIT,
    END_WAIT, TASK_NAME,
};
use super::wake_up_seat_tests::counter_total;
use crate::worker::executor::slots::scripted::child_answering_every_run;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::broker::worker_state::{
    read_latest_worker_states, HandlerChildSnapshotState, TelemetryState,
};
use perennial_core_store::test_support::TestDatabase;

/// The longest that the probes may take to show the stop of a worker.
const ANSWER_BOUND: Duration = Duration::from_secs(5);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_served_worker_writes_its_snapshot_serves_its_metrics_and_counts_its_attempt() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run(Path::new(&pid_file), ANSWER);
    let port = free_port();
    let mut document = worker_document_on(database.url(), &command);
    document["metrics_endpoint"] =
        json!({"kind": "LISTEN_ADDRESS", "host": "127.0.0.1", "port": port});
    let worker = RunningWorker::start(parsed(&document), definitions());
    let pool = session_core_pool_for_test_url(database.url(), 2);

    // The snapshot row: one seat, one serving child, the endpoint serving.
    // The first snapshot is written while the endpoint binds; a later one
    // shows it serving.
    until("a snapshot row of the worker", BOOT_WAIT, || async {
        read_latest_worker_states(&pool, StatementLog::Off)
            .await
            .map(|rows| {
                rows.iter().any(|row| {
                    row.child_process_count == 1 && row.telemetry_state == TelemetryState::Serving
                })
            })
            .unwrap_or(false)
    })
    .await;
    let rows = read_latest_worker_states(&pool, StatementLog::Off)
        .await
        .expect("the snapshot rows read");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].seats_isolated, 1);
    assert_eq!(rows[0].telemetry_state, TelemetryState::Serving);
    assert_eq!(rows[0].handler_child_state, HandlerChildSnapshotState::Off);

    // The probes and the scrape.
    let (head, body) = get(port, "/readyz").await;
    assert!(head.starts_with("http/1.1 200 "), "{head}: {body}");
    let (head, _body) = get(port, "/livez").await;
    assert!(head.starts_with("http/1.1 200 "), "{head}");
    let (_head, text) = get(port, "/metrics").await;
    assert!(text.contains("perennial_worker_info{"), "{text}");
    assert!(
        text.contains("perennial_worker_seats{execution=\"ISOLATED\"} 1"),
        "{text}"
    );

    // One task: its attempt is counted.
    let class = registered_class(&database).await;
    let _sent = send_when_open(&pool, class, br#"{"n":0}"#).await;
    until("an attempt in the metrics", END_WAIT, || async {
        let (_head, text) = get(port, "/metrics").await;
        text.contains(&format!(
            "perennial_task_attempts_total{{task=\"{TASK_NAME}\",execution=\"ISOLATED\",outcome=\"COMPLETED\",error_code=\"\"}} 1"
        ))
    })
    .await;

    // The same attempt is a feed event of each end, moved by the feed
    // sequencer loop of the worker, and its queue wait is observed.
    until("the feed events and the queue wait in the metrics", END_WAIT, || async {
        let (_head, text) = get(port, "/metrics").await;
        text.contains("perennial_feed_events_total{kind=\"TASK_RUN_SENT\"} 1")
            && text.contains("perennial_feed_events_total{kind=\"TASK_RUN_ENDED\"} 1")
            && text.contains("perennial_task_queue_duration_seconds_count{queue=\"default\",execution=\"ISOLATED\"} 1")
    })
    .await;
    let (_head, text) = get(port, "/metrics").await;
    assert!(
        text.contains("perennial_feed_sequencer_groups_total "),
        "{text}"
    );
    assert!(
        text.contains("perennial_retention_pinned_ranges 0"),
        "{text}"
    );
    pool.close();

    let _stopped = worker.stop().await;
    database.drop().await;
}

/// The start of a worker can take minutes. A liveness probe that got no answer
/// would kill the worker, so the endpoint answers before the children are up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_probes_answer_while_the_children_of_the_worker_start() {
    let database = TestDatabase::create_empty().await;
    let pid_directory = TestDir::new();
    hold_the_later_boots(pid_directory.path());
    let command = core_test_child_command(pid_directory.path());
    let port = free_port();
    let mut document = worker_document_on(database.url(), &command);
    document["metrics_endpoint"] =
        json!({"kind": "LISTEN_ADDRESS", "host": "127.0.0.1", "port": port});
    let worker = RunningWorker::start(parsed(&document), definitions());
    until("the first child boots", BOOT_WAIT, || async {
        !recorded_child_pids(pid_directory.path()).is_empty()
    })
    .await;

    let (head, body) = get(port, "/livez").await;
    assert!(head.starts_with("http/1.1 200 "), "{head}");
    assert_eq!(body, "live: the worker starts\n");
    let (head, body) = get(port, "/readyz").await;
    assert!(head.starts_with("http/1.1 503 "), "{head}");
    assert_eq!(body, "not ready: the worker starts\n");
    let (head, text) = get(port, "/metrics").await;
    assert!(head.starts_with("http/1.1 200 "), "{head}");
    assert!(text.contains("perennial_worker_info{"), "{text}");

    worker.request_stop();
    let _ended = worker.end_by_itself().await;
    let refused = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).await;
    assert!(refused.is_err(), "the endpoint ended with the worker");
    database.drop().await;
}

/// The claim passes of the worker at `port` that gave the result `result`.
async fn claim_passes(port: u16, result: &str) -> i64 {
    let name = format!("perennial_worker_claim_passes_total{{result=\"{result}\"}}");
    counter_total(port, &name).await
}

/// The first claim takes the one due attempt and has a seat to spare, so it saw
/// the end of the due entries: no second claim follows. The end of the attempt
/// leaves no entry, so its freed seat starts no claim either. At most one empty
/// pass belongs to the safety poll.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_with_seats_to_spare_claims_once_for_one_send() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run(Path::new(&pid_file), ANSWER);
    let port = free_port();
    let mut document = worker_document_on(database.url(), &command);
    document["metrics_endpoint"] =
        json!({"kind": "LISTEN_ADDRESS", "host": "127.0.0.1", "port": port});
    document["profiles"]["one_isolated"]["isolated"]["count"] = json!(2);
    let worker = RunningWorker::start(parsed(&document), definitions());
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let warm = send_when_open(&pool, class, br#"{"n":0}"#).await;
    send_owed_notices(&database).await;
    let _warm = ended_run(&pool, warm).await;
    until("the endpoint serves", BOOT_WAIT, || async {
        claim_passes(port, "claimed").await > 0
    })
    .await;
    // The claims for the first send and its end are over.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (claimed, empty) = (
        claim_passes(port, "claimed").await,
        claim_passes(port, "empty").await,
    );

    let second = send_when_open(&pool, class, br#"{"n":1}"#).await;
    send_owed_notices(&database).await;
    let _second = ended_run(&pool, second).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(claim_passes(port, "claimed").await - claimed, 1);
    let more_empty = claim_passes(port, "empty").await - empty;
    assert!(
        more_empty <= 1,
        "{more_empty} empty claim passes for one send"
    );
    pool.close();
    let _stopped = worker.stop().await;
    database.drop().await;
}

/// A stopping worker whose last snapshot waits for a lock: it is live and not
/// ready from its stop signal on, not only once every loop ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stopping_worker_is_not_ready_while_one_of_its_loops_still_runs() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run(Path::new(&pid_file), ANSWER);
    let port = free_port();
    let mut document = worker_document_on(database.url(), &command);
    document["metrics_endpoint"] =
        json!({"kind": "LISTEN_ADDRESS", "host": "127.0.0.1", "port": port});
    let worker = RunningWorker::start(parsed(&document), definitions());
    let _class = registered_class(&database).await;
    until("the worker is ready", BOOT_WAIT, || async {
        TcpStream::connect((Ipv4Addr::LOCALHOST, port))
            .await
            .is_ok()
            && get(port, "/readyz").await.1 == "ready\n"
    })
    .await;
    let holder = database.connect().await;
    holder
        .batch_execute("BEGIN; LOCK TABLE perennial.perennial_worker_states IN EXCLUSIVE MODE")
        .await
        .expect("lock the snapshots");

    worker.request_stop();

    until("the stopping worker is not ready", ANSWER_BOUND, || async {
        get(port, "/readyz").await.1 == "not ready: the worker stops\n"
    })
    .await;
    assert_eq!(get(port, "/livez").await.1, "live: the worker stops\n");
    holder
        .batch_execute("ROLLBACK")
        .await
        .expect("release the snapshots");
    let _stopped = worker.stop().await;
    database.drop().await;
}

/// Installs a trigger on `perennial_worker_states` that fails the first snapshot
/// INSERT and allows subsequent inserts.
async fn install_fail_first_snapshot_trigger(database: &TestDatabase) {
    database
        .client()
        .batch_execute(
            "CREATE SEQUENCE perennial.test_snapshot_tries;
             CREATE FUNCTION perennial.test_fail_first_snapshot() RETURNS trigger
             LANGUAGE plpgsql AS $body$
             BEGIN
                 IF nextval('perennial.test_snapshot_tries') = 1 THEN
                     RAISE EXCEPTION 'transient snapshot failure'
                         USING ERRCODE = 'serialization_failure';
                 END IF;
                 RETURN NEW;
             END
             $body$;
             CREATE TRIGGER test_fail_first_snapshot
                 BEFORE INSERT ON perennial.perennial_worker_states
                 FOR EACH ROW
                 EXECUTE FUNCTION perennial.test_fail_first_snapshot();",
        )
        .await
        .expect("install snapshot failure trigger");
}

/// A failed worker state snapshot write is logged and does not stop the
/// snapshot loop: the next interval writes a snapshot row.
#[tokio::test]
async fn a_failed_snapshot_write_is_logged_and_the_next_interval_writes_again() {
    let database = perennial_core_store::test_support::installed_database().await;
    install_fail_first_snapshot_trigger(&database).await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run(Path::new(&pid_file), ANSWER);
    let mut document = worker_document_on(database.url(), &command);
    document["recovery"]["worker_state_snapshot_interval_micros"] = json!(1_000_000);
    let capture = perennial_core_store::test_support::LogCapture::new();
    let guard = capture.set_default();
    let worker = RunningWorker::start(parsed(&document), definitions());
    let pool = session_core_pool_for_test_url(database.url(), 2);

    until(
        "a snapshot row written on a later interval",
        BOOT_WAIT,
        || async {
            read_latest_worker_states(&pool, StatementLog::Off)
                .await
                .map(|rows| !rows.is_empty())
                .unwrap_or(false)
        },
    )
    .await;
    pool.close();
    let _stopped = worker.stop().await;
    drop(guard);

    let tries: i64 = database
        .client()
        .query_one("SELECT last_value FROM perennial.test_snapshot_tries", &[])
        .await
        .expect("snapshot tries")
        .get(0);
    assert!(
        tries >= 2,
        "expected retry after failed first snapshot: {tries}"
    );
    assert!(
        capture
            .events()
            .iter()
            .any(|event| event.level == tracing::Level::WARN
                && event
                    .message
                    .contains("the worker state snapshot was not written")),
        "expected warning log for the failed snapshot write"
    );
    database.drop().await;
}
