//! Notice handlers on a live v0.9 worker: `Instance::Handlers` registers
//! `client.ops().on_notice(...)` before `client.serve()`, and receives
//! `FeedEvent::TaskRun(TaskRunEvent::Ended { .. })` when a task completes and `FeedEvent::HeldCallRefused { .. }`
//! when the apply of a held call refuses it.

use std::time::Duration;

use horsies::{
    CallAnswer, CallName, HeldCallDefinition, HeldCallReason, HeldCallRefusalCode, HeldCallRun,
    KeyedSendOutcome, Once, Task,
};
use horsies_test_support::poll;
use horsies_test_worker::handlers::{
    CALL_REFUSED_MARKER, PANICKING_HANDLER_MARKER, TASK_ENDED_MARKER, call_refused_line,
    task_ended_line,
};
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
async fn test_a_handler_receives_one_notice_of_a_held_call_that_its_apply_refused() {
    let suite = Suite::start(BIN, Instance::Handlers).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let mut caller = suite.client().await;
    let mut runs = Vec::new();
    let mut answers = Vec::new();
    // The second call has the key of the first one and another input.
    for x in [1, 2] {
        let mut transaction = caller.transaction().await.expect("begin the transaction");
        let held = suite
            .app
            .transaction(&mut transaction)
            .after_commit()
            .send_keyed(
                Simple::call(SimpleInput { x }),
                Once::forever("refused-notice"),
            )
            .await
            .expect("hold the keyed send");
        transaction.commit().await.expect("commit the transaction");
        let answer =
            poll::poll_until(
                HANDLER_WAIT,
                "the answer of the held send",
                async || match suite.app.call_answer(&held.call).await.ok()? {
                    CallAnswer::Resolved(outcome) => Some(outcome),
                    CallAnswer::CallNotCommittedYet
                    | CallAnswer::CallNotYetApplied
                    | CallAnswer::CallNotCommitted => None,
                },
            )
            .await;
        runs.push(held.run.id().clone());
        answers.push(answer);
    }
    assert!(
        matches!(
            answers.as_slice(),
            [KeyedSendOutcome::Sent(_), KeyedSendOutcome::KeyConflict(_)]
        ),
        "{answers:?}"
    );
    let expected = call_refused_line(
        CallName::Send,
        &HeldCallRun::TaskRun(runs[1].clone()),
        &HeldCallDefinition::Task {
            name: Simple::NAME.to_owned(),
        },
        None,
        HeldCallRefusalCode::Reason(HeldCallReason::KeyConflict),
    );
    let recorded = poll::poll_until(
        HANDLER_WAIT,
        "notice handler records the refused call",
        async || suite.markers.read(CALL_REFUSED_MARKER),
    )
    .await;
    assert_eq!(
        recorded.lines().collect::<Vec<_>>(),
        vec![expected.as_str()]
    );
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
