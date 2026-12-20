//! Notice handlers on a live v0.9 worker: `Instance::Handlers` registers
//! `client.ops().on_notice(...)` before `client.serve()`, and receives
//! `FeedEvent::TaskRun(TaskRunEvent::Ended { .. })` when a task completes.

use std::time::Duration;

use horsies::Task;
use horsies_test_support::poll;
use horsies_test_worker::handlers::{PANICKING_HANDLER_MARKER, TASK_ENDED_MARKER, task_ended_line};
use horsies_test_worker::harness::{Must, Suite, succeeded};
use horsies_test_worker::instance::{Instance, Profile};
use horsies_test_worker::tasks::basic::{Simple, SimpleInput};
use serial_test::serial;

const BIN: &str = env!("CARGO_BIN_EXE_horsies-test-worker");
const RESULT_WAIT: Duration = Duration::from_secs(15);
const HANDLER_WAIT: Duration = Duration::from_secs(20);

#[tokio::test]
#[serial]
async fn test_a_handler_receives_the_task_ended_notice_of_a_task() {
    let suite = Suite::start(BIN, Instance::Handlers).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let sent = suite
        .app
        .send(Simple::call(SimpleInput { x: 21 }))
        .await
        .must("send e2e_simple");
    assert_eq!(succeeded(&suite.app, &sent.run, RESULT_WAIT).await, 42);
    let expected = task_ended_line(&sent.run.id().to_string());
    poll::poll_until(
        HANDLER_WAIT,
        "notice handler records the task end",
        async || {
            let recorded = suite.markers.read(TASK_ENDED_MARKER)?;
            recorded.lines().any(|line| line == expected).then_some(())
        },
    )
    .await;
}

#[tokio::test]
#[serial]
async fn test_a_handler_that_panics_on_every_event_stops_neither_its_neighbour_nor_the_tasks() {
    let suite = Suite::start(BIN, Instance::Handlers).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let mut ended = Vec::new();
    for x in [1, 2, 3] {
        let sent = suite
            .app
            .send(Simple::call(SimpleInput { x }))
            .await
            .must("send e2e_simple");
        assert_eq!(succeeded(&suite.app, &sent.run, RESULT_WAIT).await, 2 * x);
        ended.push(task_ended_line(&sent.run.id().to_string()));
    }
    poll::poll_until(
        HANDLER_WAIT,
        "the neighbour of the panicking handler records every task end",
        async || {
            let recorded = suite.markers.read(TASK_ENDED_MARKER)?;
            ended
                .iter()
                .all(|expected| recorded.lines().any(|line| line == expected))
                .then_some(())
        },
    )
    .await;
    let panicked = suite
        .markers
        .read(PANICKING_HANDLER_MARKER)
        .unwrap_or_default()
        .lines()
        .count();
    assert!(
        panicked >= ended.len(),
        "the panicking handler took {panicked} events, fewer than the {} task ends",
        ended.len()
    );
}
