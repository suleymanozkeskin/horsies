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

use std::net::{Ipv4Addr, TcpListener};
use std::path::Path;

use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use super::serve_tests::{RunningWorker, ANSWER};
use super::tests::{
    definitions, parsed, registered_class, send_when_open, until, worker_document_on, BOOT_WAIT,
    END_WAIT, TASK_NAME,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::pools::session_core_pool_for_test_url;
use crate::test_support::TestDatabase;
use crate::worker::executor::slots::scripted::{child_answering_every_run, TestDir};
use crate::worker::worker_state::{read_latest_worker_states, TelemetryState};

/// A free loopback port: bound and released.
fn free_port() -> u16 {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("a free port");
    listener.local_addr().expect("a local address").port()
}

/// The answer of `GET path`: its head in lower case, and its body.
async fn get(port: u16, path: &str) -> (String, String) {
    let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
        .await
        .expect("the endpoint accepts");
    let request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream
        .write_all(request.as_bytes())
        .await
        .expect("the request is written");
    let mut text = String::new();
    let _read = stream
        .read_to_string(&mut text)
        .await
        .expect("the answer is read");
    match text.split_once("\r\n\r\n") {
        Some((head, body)) => (head.to_ascii_lowercase(), body.to_owned()),
        None => panic!("an HTTP answer has a head and a body: {text:?}"),
    }
}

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

    // The probes and the scrape.
    let (head, body) = get(port, "/readyz").await;
    assert!(head.starts_with("http/1.1 200 "), "{head}: {body}");
    let (head, _body) = get(port, "/livez").await;
    assert!(head.starts_with("http/1.1 200 "), "{head}");
    let (_head, text) = get(port, "/metrics").await;
    assert!(text.contains("horsies_worker_info{"), "{text}");
    assert!(
        text.contains("horsies_worker_seats{execution=\"ISOLATED\"} 1"),
        "{text}"
    );

    // One task: its attempt is counted.
    let class = registered_class(&database).await;
    let _sent = send_when_open(&pool, class, br#"{"n":0}"#).await;
    until("an attempt in the metrics", END_WAIT, || async {
        let (_head, text) = get(port, "/metrics").await;
        text.contains(&format!(
            "horsies_task_attempts_total{{task=\"{TASK_NAME}\",queue=\"default\",execution=\"ISOLATED\",outcome=\"COMPLETED\",error_code=\"\"}} 1"
        ))
    })
    .await;

    // The same attempt is a feed event of each end, moved by the feed
    // sequencer loop of the worker, and its queue wait is observed.
    until("the feed events and the queue wait in the metrics", END_WAIT, || async {
        let (_head, text) = get(port, "/metrics").await;
        text.contains("horsies_feed_events_total{kind=\"TASK_RUN_SENT\"} 1")
            && text.contains("horsies_feed_events_total{kind=\"TASK_RUN_ENDED\"} 1")
            && text.contains("horsies_task_queue_duration_seconds_count{queue=\"default\",execution=\"ISOLATED\"} 1")
    })
    .await;
    let (_head, text) = get(port, "/metrics").await;
    assert!(
        text.contains("horsies_feed_sequencer_groups_total "),
        "{text}"
    );
    assert!(text.contains("horsies_retention_pinned_ranges 0"), "{text}");
    pool.close();

    let _stopped = worker.stop().await;
    database.drop().await;
}
