//! The event handlers of a worker on PostgreSQL 18.2 with the core test
//! child (real processes): a worker whose manifest names a handler starts a
//! handler child, and the handler gets the feed events that the worker
//! commits. A durable function run shows the events that the wake-up
//! children commit (they reach the handler as `notice_events` frames) and a
//! task that the worker ends shows the events that the parent commits (they
//! reach it through the tap of the parent pools). A worker that names no
//! handler starts no handler child.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::path::Path;

use serde_json::{json, Value};
use uuid::Uuid;

use super::handler_child_boot::HandlerChildEnd;
use super::serve_tests::{assert_stopped_clean, RunningWorker};
use super::test_child::{core_test_child_command, recorded_handler_events, DURABLE_FLOW};
use super::tests::{
    definitions, ended_run, registered_class, send_when_open, until, worker_document_on, END_WAIT,
};
use super::wake_up_tests::{
    assert_nothing_left, durable_definitions, ended_workflow_run, start_when_open, workflow_class,
};
use super::*;
use crate::worker::executor::handler_child::HandlerChildStopped;
use perennial_core_model::catalog::{RunEndKind, WorkflowRunState};
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::broker::worker_state::{
    read_latest_worker_states, HandlerChildSnapshotState,
};
use perennial_core_store::test_support::TestDatabase;

/// The manifest document of a worker whose app has one event handler of the
/// type `FeedNotice`.
fn document_with_handler(url: &str, directory: &Path) -> Value {
    let command = core_test_child_command(directory);
    let mut document = worker_document_on(url, &command);
    document["handlers"] = json!({
        "kind": "HANDLERS",
        "handlers": [{"name": "test.record_notices", "event_type": "FeedNotice"}]
    });
    document
}

/// Whether some event of `events` has the wire text `fragment`.
fn some_event_has(events: &[String], fragment: &str) -> bool {
    events.iter().any(|event| event.contains(fragment))
}

/// Waits until the handler recorded an event with the wire text `fragment`.
async fn handler_got(directory: &Path, what: &str, fragment: &str) {
    until(what, END_WAIT, || async {
        some_event_has(&recorded_handler_events(directory), fragment)
    })
    .await;
}

/// A durable function run through a worker with a handler: the handler gets
/// the events that the wake-up children commit (the end of the run, the end
/// of each wake-up), and the events that the parent commits (the end of the
/// task run of the step). The graceful stop ends the handler child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_handler_gets_the_feed_events_of_a_durable_run_that_the_worker_commits() {
    let database = TestDatabase::create_empty().await;
    let pid_directory = TestDir::new();
    let document = document_with_handler(database.url(), pid_directory.path());
    let worker = RunningWorker::start(parsed(&document), durable_definitions());
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let run = start_when_open(&pool, DURABLE_FLOW, class, b"{}").await;

    let detail = ended_workflow_run(&pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    let ended = format!(r#"["WorkflowRun",["Ended","{run}""#);
    let wake_up_ended = format!(r#"["WorkflowRun",["WakeUpEnded","{run}""#);
    handler_got(
        pid_directory.path(),
        "the handler gets the end of the run",
        &ended,
    )
    .await;
    handler_got(
        pid_directory.path(),
        "the handler gets a wake-up end of the run",
        &wake_up_ended,
    )
    .await;
    let events = recorded_handler_events(pid_directory.path());
    assert!(
        events
            .iter()
            .all(|event| event.starts_with(r#"["FeedNotice","#)),
        "{events:?}"
    );
    let task_ended = r#"["TaskRun",["Ended","#;
    assert!(
        some_event_has(&events, task_ended),
        "the end of the task run of the step is committed by the parent: {events:?}"
    );
    pool.close();

    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    assert_eq!(
        stopped.handler_child,
        HandlerChildEnd::Stopped(HandlerChildStopped::Ended)
    );
    assert!(assert_nothing_left(pid_directory.path(), &database).await >= 2);
    database.drop().await;
}

/// A task that the worker runs ends in the parent (the finalize batcher
/// commits its end): the handler gets the end event of that task run through
/// the tap of the parent pools, with the end kind that the run has.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_handler_gets_the_end_of_a_task_that_the_parent_commits() {
    let database = TestDatabase::create_empty().await;
    let pid_directory = TestDir::new();
    let document = document_with_handler(database.url(), pid_directory.path());
    let worker = RunningWorker::start(parsed(&document), definitions());
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let task = send_when_open(&pool, class, b"{}").await;

    let end = ended_run(&pool, task).await;
    assert_eq!(end.outcome, RunEndKind::Completed);
    let fragment = format!(r#"["TaskRun",["Ended","{task}","COMPLETED""#);
    handler_got(
        pid_directory.path(),
        "the handler gets the end of the task run",
        &fragment,
    )
    .await;
    pool.close();

    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    assert_eq!(
        stopped.handler_child,
        HandlerChildEnd::Stopped(HandlerChildStopped::Ended)
    );
    database.drop().await;
}

/// A worker with a handler child writes the stage of that child in its
/// snapshot: up once the child sent its ready frame.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_snapshot_of_a_worker_with_a_handler_child_says_that_the_child_is_up() {
    let database = TestDatabase::create_empty().await;
    let pid_directory = TestDir::new();
    let document = document_with_handler(database.url(), pid_directory.path());
    let worker = RunningWorker::start(parsed(&document), definitions());
    let pool = session_core_pool_for_test_url(database.url(), 2);
    until(
        "a snapshot row with the handler child up",
        END_WAIT,
        || async {
            read_latest_worker_states(&pool, StatementLog::Off)
                .await
                .map(|rows| {
                    rows.iter()
                        .any(|row| row.handler_child_state == HandlerChildSnapshotState::Up)
                })
                .unwrap_or(false)
        },
    )
    .await;
    pool.close();

    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    database.drop().await;
}

/// The task send of an external client is not committed by the worker: the
/// handler does not get its `Sent` event, and the worker's own events of the
/// same run still reach it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_handler_does_not_get_the_events_that_a_client_process_commits() {
    let database = TestDatabase::create_empty().await;
    let pid_directory = TestDir::new();
    let document = document_with_handler(database.url(), pid_directory.path());
    let worker = RunningWorker::start(parsed(&document), definitions());
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let task: Uuid = send_when_open(&pool, class, b"{}").await;

    let _end = ended_run(&pool, task).await;
    let ended = format!(r#"["TaskRun",["Ended","{task}""#);
    handler_got(pid_directory.path(), "the handler gets the end", &ended).await;
    let events = recorded_handler_events(pid_directory.path());
    let sent = format!(r#"["TaskRun",["Sent","{task}""#);
    assert!(!some_event_has(&events, &sent), "{events:?}");
    pool.close();

    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    database.drop().await;
}

/// A worker whose manifest names no handler and no worker-ended spans
/// starts no handler child and no notice pipeline.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_with_no_handler_starts_no_handler_child() {
    let database = TestDatabase::create_empty().await;
    let pid_directory = TestDir::new();
    let command = core_test_child_command(pid_directory.path());
    let manifest = parsed(&worker_document_on(database.url(), &command));
    let worker = RunningWorker::start(manifest, definitions());
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let task = send_when_open(&pool, class, b"{}").await;

    let _end = ended_run(&pool, task).await;
    pool.close();

    let stopped = worker.stop().await;
    assert_eq!(stopped.handler_child, HandlerChildEnd::NotRun);
    assert!(recorded_handler_events(pid_directory.path()).is_empty());
    database.drop().await;
}
