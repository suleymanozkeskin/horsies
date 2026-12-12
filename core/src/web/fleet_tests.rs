//! The fleet gauges on a database: the read of the fleet (`read_fleet`) and
//! `GET /metrics` of the web handler, on a migrated database that holds one
//! live worker, three queues and the task runs that a test sends.

use super::db_tests::{handler_on, send_plain_task, ALLOWED};
use super::{AccessGrant, Bytes, Method, RequestParts, StatusCode, Verdict};
use crate::telemetry::fleet::FleetReading;
use crate::telemetry::fleet::{failed_queries, read_fleet, QueryOutcome, WaitingCount};
use crate::test_support::task_send_fixture::TaskSendFixture;
use crate::web::WebHandler;

/// The text of `GET /metrics` as `grant`, with its status and content type.
async fn scrape(handler: &WebHandler, grant: AccessGrant) -> (StatusCode, String, String) {
    let request = RequestParts {
        method: Method::GET,
        path: "/metrics".to_owned(),
        raw_query: None,
        intent_header: None,
        content_type: None,
        body: Bytes::new(),
        base_path: String::new(),
    };
    let parts = handler.handle(request, grant).await;
    let content_type = parts
        .headers
        .iter()
        .find(|(name, _)| name.as_str() == "content-type")
        .map(|(_, value)| value.to_str().unwrap_or("").to_owned())
        .unwrap_or_default();
    (
        parts.status,
        String::from_utf8_lossy(&parts.body).into_owned(),
        content_type,
    )
}

fn answered<T>(outcome: &QueryOutcome<T>) -> &T {
    match outcome {
        QueryOutcome::Answered { value, .. } => value,
        QueryOutcome::Failed { cause, .. } => panic!("the query failed: {cause}"),
    }
}

fn waiting_exactly(reading: &FleetReading) -> Vec<u64> {
    answered(&reading.queue_tasks)
        .waiting
        .iter()
        .filter_map(|(_, count)| match count {
            WaitingCount::Exactly(waiting) if *waiting > 0 => Some(*waiting),
            WaitingCount::Exactly(_) | WaitingCount::PastLimit => None,
        })
        .collect()
}

#[tokio::test]
async fn the_read_of_the_fleet_gives_the_queue_names_the_waiting_task_and_the_live_worker() {
    let fx = TaskSendFixture::new().await;
    let _sent = send_plain_task(&fx).await;

    let reading = read_fleet(&fx.core).await;

    assert!(
        failed_queries(&reading).is_empty(),
        "{:?}",
        failed_queries(&reading)
    );
    assert_eq!(reading.queue_names, ["capped", "default", "secondary"]);
    assert_eq!(waiting_exactly(&reading), [1]);
    assert_eq!(answered(&reading.oldest_waiting).len(), 1);
    let workers = answered(&reading.workers);
    assert_eq!(workers.reported.len() + workers.not_yet_reported.len(), 1);
    assert!(answered(&reading.workflows).is_empty());
    assert!(answered(&reading.schedules).is_empty());
}

#[tokio::test]
async fn the_read_of_the_fleet_on_a_database_with_no_task_run_counts_no_waiting_task() {
    let fx = TaskSendFixture::new().await;

    let reading = read_fleet(&fx.core).await;

    assert!(failed_queries(&reading).is_empty());
    assert!(waiting_exactly(&reading).is_empty());
    assert!(answered(&reading.oldest_waiting).is_empty());
}

#[tokio::test]
async fn the_metrics_route_renders_the_fleet_gauges_in_the_prometheus_text_form() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let _sent = send_plain_task(&fx).await;

    let (status, text, content_type) = scrape(&handler, ALLOWED).await;

    assert_eq!(status, StatusCode::OK, "{text}");
    assert!(content_type.starts_with("text/plain"), "{content_type}");
    assert!(
        text.contains(r#"status="WAITING"} 1"#),
        "a waiting task is a series of horsies_queue_tasks: {text}"
    );
    assert!(text.contains("horsies_queue_tasks{"), "{text}");
    assert!(text.contains("horsies_fleet_workers{"), "{text}");
    assert!(
        text.contains(r#"horsies_fleet_query_failed{query="queue_tasks"} 0"#),
        "{text}"
    );
}

#[tokio::test]
async fn a_scrape_within_the_read_interval_renders_the_last_read_and_reads_nothing() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let (_status, first, _type) = scrape(&handler, ALLOWED).await;
    let _sent = send_plain_task(&fx).await;

    let (status, second, _type) = scrape(&handler, ALLOWED).await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        first, second,
        "a task sent after the first read changes no gauge before the next read"
    );
}

#[tokio::test]
async fn the_metrics_route_is_for_a_viewer_only() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let refused = AccessGrant {
        view: Verdict::Refused,
        act: Verdict::NotAsked,
    };

    let (status, text, _type) = scrape(&handler, refused).await;

    assert_eq!(status, StatusCode::FORBIDDEN, "{text}");
    assert!(!text.contains("horsies_queue_tasks"), "{text}");
}
