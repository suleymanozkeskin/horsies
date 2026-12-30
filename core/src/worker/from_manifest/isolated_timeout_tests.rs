//! The timeout of an isolated task on a worker built from its manifest, with a
//! real process of the core test child: the stop request of the timeout reaches
//! the body in its process.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::json;

use super::test_child::loss_bodies::SHOWS_ITS_STOP_TASK;
use super::tests::{ended_run, registered_class, send_named_when_open};
use super::wake_up_seat_tests::{app_definitions, Children, TestWorker};
use perennial_core_model::catalog::{RunEndKind, SeatEndCode};
use perennial_core_model::core::declarations::TaskOptionsSpec;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::model_test_support::test_dir::TestDir;

/// The stored options of an isolated task with a timeout of one second and a
/// grace that its body does not use up.
const ONE_SECOND_LONG_GRACE: &str = r#"{"timeout_micros":1000000,"cancel_grace_micros":30000000}"#;

/// An isolated body stops at the request of its timeout. Its attempt ends as a
/// timeout, and the same process runs the next task.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_body_stops_at_the_request_of_its_timeout_and_its_child_serves_on() {
    let tasks = [(SHOWS_ITS_STOP_TASK, ExecutionMode::Isolated)];
    let mut definitions = app_definitions(&tasks, Vec::new());
    for task in &mut definitions.tasks {
        task.options = TaskOptionsSpec::from_encoded(ONE_SECOND_LONG_GRACE.as_bytes().to_vec());
    }
    let children = Children {
        isolated: 1,
        shared_async: 0,
        shared_thread: 0,
    };
    let worker = TestWorker::start_with(&children, &tasks, definitions).await;
    let class = registered_class(&worker.database).await;
    let dir = TestDir::new();
    let input = |waits: bool| json!({ "seen_file": dir.file("seen"), "waits": waits }).to_string();

    let (over_time, in_time) = (input(true), input(false));
    let stopped = send_named_when_open(
        &worker.pool,
        SHOWS_ITS_STOP_TASK,
        class,
        over_time.as_bytes(),
    )
    .await;
    let end = ended_run(&worker.pool, stopped).await;
    let next =
        send_named_when_open(&worker.pool, SHOWS_ITS_STOP_TASK, class, in_time.as_bytes()).await;
    let next_end = ended_run(&worker.pool, next).await;

    assert_eq!(
        (end.outcome, end.ended_how, end.error_code.as_deref()),
        (
            RunEndKind::Failed,
            Some(SeatEndCode::TimeLimitAloneInOwnCode),
            Some("TASK_TIMEOUT")
        )
    );
    assert_eq!(next_end.outcome, RunEndKind::Completed);
    let seen = std::fs::read_to_string(dir.path().join("seen")).expect("the bodies wrote");
    let seen: Vec<(&str, &str)> = seen
        .lines()
        .map(|line| line.split_once(' ').expect("a process id and a state"))
        .collect();
    let states: Vec<&str> = seen.iter().map(|(_process, state)| *state).collect();
    assert_eq!(states, ["Requested { cause: Deadline }", "NotRequested"]);
    assert_eq!(seen[0].0, seen[1].0, "one process ran both");
    let (_stopped, _children) = worker.stop().await;
}
