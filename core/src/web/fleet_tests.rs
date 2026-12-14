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

/// Sends one `task_name` task of `priority`, due `due_in_seconds` from now
/// (negative: already due).
async fn send_due_in(fx: &TaskSendFixture, task_name: &str, priority: i16, due_in_seconds: i64) {
    use crate::broker::core_rows::StatementLog;
    use crate::broker::enqueue_task::{send_task, NoticeDrain, SendMode};
    use crate::core::history::enqueue::{
        prepare_task_send, PrepareSendConfig, TaskSendDue, TaskSendItem,
    };
    let item = TaskSendItem {
        priority,
        due: TaskSendDue::At(chrono::Utc::now() + chrono::Duration::seconds(due_in_seconds)),
        ..TaskSendItem::new(task_name, fx.period_14d_class, b"{}".to_vec())
    };
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
    let _sent = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send the task");
}

/// The wait of a class is the age of its oldest due entry over every
/// priority of its route. An entry that is not due yet gives no wait.
#[tokio::test]
async fn the_oldest_due_entry_across_priorities_is_the_wait_of_its_class() {
    use crate::core::task::ExecutionMode;
    use crate::telemetry::fleet::ClassKey;
    let fx = TaskSendFixture::new().await;
    for (priority, due_in_seconds) in [(1, -30), (50, -300), (50, -100), (90, 600)] {
        send_due_in(&fx, "plain_task", priority, due_in_seconds).await;
    }
    send_due_in(&fx, "shared_task", 100, 120).await;

    let reading = read_fleet(&fx.core).await;

    assert!(
        failed_queries(&reading).is_empty(),
        "{:?}",
        failed_queries(&reading)
    );
    let ages = answered(&reading.oldest_waiting);
    let [isolated] = ages.as_slice() else {
        panic!("only the class with a due entry has an age: {ages:?}");
    };
    assert_eq!(
        isolated.class,
        ClassKey {
            queue: "default".to_owned(),
            execution: ExecutionMode::Isolated,
        }
    );
    let seconds = isolated.age.as_secs_f64();
    assert!(
        (300.0..330.0).contains(&seconds),
        "the oldest due entry is the one due 300 s ago: {seconds} s"
    );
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

/// The same gauge that a scrape renders for a failed query.
const SCHEDULES_FAILED: &str = r#"horsies_fleet_query_failed{query="schedules"}"#;

/// The count that a rendered scrape gives for the failed schedule query.
fn schedules_failed(text: &str) -> &str {
    text.lines()
        .find_map(|line| line.strip_prefix(SCHEDULES_FAILED))
        .map(str::trim)
        .unwrap_or_else(|| panic!("a series of the failed schedule query: {text}"))
}

/// Makes the schedule query of the fleet read fail in every read.
async fn break_the_schedule_query(fx: &TaskSendFixture) {
    let client = crate::test_support::connect(fx.pool.url()).await;
    client
        .batch_execute(
            "ALTER TABLE horsies.horsies_schedule_state RENAME TO horsies_schedule_state_gone",
        )
        .await
        .expect("rename the table of the schedule query");
}

#[tokio::test]
async fn two_concurrent_first_scrapes_share_one_read() {
    let fx = TaskSendFixture::new().await;
    break_the_schedule_query(&fx).await;
    let handler = handler_on(fx.pool.url());

    let (first, second, third) = tokio::join!(
        scrape(&handler, ALLOWED),
        scrape(&handler, ALLOWED),
        scrape(&handler, ALLOWED)
    );

    for (status, text, _type) in [&first, &second, &third] {
        assert_eq!(*status, StatusCode::OK, "{text}");
        assert_eq!(
            schedules_failed(text),
            "1",
            "one read ran, so the failed query is counted once"
        );
    }
    assert_eq!(first.1, second.1);
    assert_eq!(second.1, third.1);
}

#[tokio::test]
async fn a_scrape_that_ends_during_its_read_leaves_the_read_to_the_next_scrape() {
    let fx = TaskSendFixture::new().await;
    break_the_schedule_query(&fx).await;
    let handler = handler_on(fx.pool.url());

    // The first scrape is polled once, which starts its connect, and is
    // dropped before its read ends.
    tokio::select! {
        biased;
        _ = scrape(&handler, ALLOWED) => panic!("the scrape cannot end in one poll"),
        () = tokio::task::yield_now() => {}
    }
    let (status, text, _type) = scrape(&handler, ALLOWED).await;

    assert_eq!(status, StatusCode::OK, "{text}");
    assert!(text.contains("horsies_fleet_workers{"), "{text}");
    assert_eq!(
        schedules_failed(&text),
        "1",
        "the dropped scrape kept no read; the next scrape ran the one read"
    );
}
