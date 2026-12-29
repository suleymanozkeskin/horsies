//! Notice handlers on a live v0.9 worker: `Instance::Handlers` registers
//! `client.ops().on_notice(...)` before `client.serve()`, and receives
//! `FeedEvent::TaskRun(TaskRunEvent::Ended { .. })` when a task completes and `FeedEvent::HeldCallRefused { .. }`
//! when the apply of a held call refuses it.

use std::time::Duration;

use perennial::{
    AnyHeldCall, AppDatabase, CallName, Client, DurableFunction, DurableRunRef, HeldCallDefinition,
    HeldCallReason, HeldCallRefusalCode, HeldCallRun, KeyedSendOutcome, Once, OutboxInstallOutcome,
    RelayWake, SignalOutcome, StartOutcome, Task, WaitAnswer,
};
use perennial_test_support::database::TestDatabase;
use perennial_test_support::poll;
use perennial_test_worker::handlers::{
    CALL_REFUSED_MARKER, PANICKING_HANDLER_MARKER, TASK_ENDED_MARKER, call_refused_line,
    task_ended_line,
};
use perennial_test_worker::harness::{Must, Suite, succeeded};
use perennial_test_worker::instance::{APP_DATABASE_NAME, APP_DATABASE_URL_ENV, Instance, Profile};
use perennial_test_worker::tasks::basic::{Simple, SimpleInput};
use perennial_test_worker::tasks::definitions;
use perennial_test_worker::tasks::workflow::{
    ApprovalMsg, DurableApprovalInput, DurableApprovalWf, WF_APPROVAL, WfCode,
};
use serial_test::serial;

const BIN: &str = env!("CARGO_BIN_EXE_perennial-test-worker");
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

/// The key that the refused send and the refused batch meet.
const TAKEN_KEY: &str = "refused-notice";

/// Holds a send, a batch and a signal that the apply refuses, through the caller transaction `$transaction` of either
/// form. Gives the marker line of each: the id of the held call and the facts that its event has.
macro_rules! hold_refused_calls {
    ($transaction:expr, $ended:expr) => {{
        let mut transaction = $transaction;
        let mut calls = transaction.after_commit();
        let task = HeldCallDefinition::Task {
            name: Simple::NAME.to_owned(),
        };
        let key_conflict = HeldCallRefusalCode::Reason(HeldCallReason::KeyConflict);
        let send = calls
            .send_keyed(Simple::call(SimpleInput { x: 2 }), Once::forever(TAKEN_KEY))
            .await
            .expect("hold the keyed send");
        let batch = calls
            .send_batch_keyed(vec![
                (
                    Simple::call(SimpleInput { x: 3 }),
                    Once::forever("refused-notice-free"),
                ),
                (Simple::call(SimpleInput { x: 4 }), Once::forever(TAKEN_KEY)),
            ])
            .await
            .expect("hold the keyed batch");
        let signal = calls
            .signal(
                $ended,
                WF_APPROVAL.with(ApprovalMsg {
                    approved: true,
                    note: "late".to_owned(),
                }),
            )
            .await
            .expect("hold the signal");
        for (id, text) in [
            (send.call.id(), send.call.to_string()),
            (batch.call.id(), batch.call.to_string()),
            (signal.call.id(), signal.call.to_string()),
        ] {
            let parsed = text
                .parse::<AnyHeldCall>()
                .expect("the text of a held call reads back");
            assert_eq!(parsed.id(), id);
        }
        [
            call_refused_line(
                send.call.id(),
                CallName::Send,
                &HeldCallRun::TaskRun(send.run.id().clone()),
                &task,
                None,
                key_conflict,
            ),
            call_refused_line(
                batch.call.id(),
                CallName::SendBatch,
                &HeldCallRun::RunsOfBatch,
                &task,
                Some(1),
                key_conflict,
            ),
            call_refused_line(
                signal.call.id(),
                CallName::Signal,
                &HeldCallRun::WorkflowRun($ended.id().clone()),
                &HeldCallDefinition::WorkflowOfAnyVersion {
                    name: DurableApprovalWf::NAME.to_owned(),
                },
                None,
                HeldCallRefusalCode::Reason(HeldCallReason::RunAlreadyEnded),
            ),
        ]
    }};
}

/// A client with no worker that knows the app database `app_database`.
fn producer_of(suite: &Suite, app_database: &TestDatabase) -> Client {
    let config = suite
        .instance()
        .sender_config(suite.connection())
        .app_database(AppDatabase::new(
            APP_DATABASE_NAME,
            app_database.url(),
            RelayWake::ListenOnDatabaseUrl,
        ));
    Client::create(definitions(suite.instance()), config).expect("a valid config")
}

/// A run of the approval workflow that ended.
async fn ended_approval(app: &Client) -> DurableRunRef<DurableApprovalInput, String, WfCode> {
    let StartOutcome::Started(started) = app
        .start(DurableApprovalWf::call(DurableApprovalInput {
            token: "refused-notice".to_owned(),
            value: 1,
        }))
        .await
    else {
        panic!("the approval workflow did not start");
    };
    let signaled = app
        .signal(
            &started.run,
            WF_APPROVAL.with(ApprovalMsg {
                approved: true,
                note: "done".to_owned(),
            }),
        )
        .await;
    assert!(
        matches!(signaled, SignalOutcome::Signaled(_)),
        "{signaled:?}"
    );
    let ended = app.wait(&started.run, RESULT_WAIT).await;
    assert!(matches!(ended, Ok(WaitAnswer::Completed(_))), "{ended:?}");
    started.run
}

#[tokio::test]
#[serial]
async fn test_a_handler_receives_one_notice_of_each_refused_held_call_with_the_id_of_the_call() {
    let suite = Suite::start(BIN, Instance::Handlers).await;
    let app_database = TestDatabase::create().await;
    let producer = producer_of(&suite, &app_database);
    // A worker without the app database installs the Perennial schema, then the application installs the outbox table.
    let mut schema_worker = suite.worker(Profile::Isolated2).await;
    let installed = producer.ops().install_outbox(APP_DATABASE_NAME).await;
    assert!(
        matches!(installed, OutboxInstallOutcome::OutboxInstalled),
        "{installed:?}"
    );
    let _ended = schema_worker.stop().await;
    let _worker = suite
        .worker_with_env(
            Profile::Isolated2,
            &[(APP_DATABASE_URL_ENV, app_database.url())],
        )
        .await;
    let ended = ended_approval(&producer).await;
    let holder = producer
        .send_keyed(Simple::call(SimpleInput { x: 1 }), Once::forever(TAKEN_KEY))
        .await;
    assert!(matches!(holder, KeyedSendOutcome::Sent(_)), "{holder:?}");

    let mut expected = Vec::new();
    let mut caller = suite.client().await;
    let mut transaction = caller.transaction().await.expect("begin on Perennial");
    expected.extend(hold_refused_calls!(
        producer.transaction(&mut transaction),
        &ended
    ));
    transaction.commit().await.expect("commit on Perennial");
    let mut app_caller = app_database.connect().await;
    let mut transaction = app_caller.transaction().await.expect("begin on the app");
    expected.extend(hold_refused_calls!(
        producer.transaction_in(&mut transaction, APP_DATABASE_NAME),
        &ended
    ));
    transaction.commit().await.expect("commit on the app");

    expected.sort();
    let recorded = poll::poll_until(
        HANDLER_WAIT,
        "the notice handler records every refused call",
        async || {
            let text = suite.markers.read(CALL_REFUSED_MARKER)?;
            let mut lines: Vec<String> = text.lines().map(str::to_owned).collect();
            lines.sort();
            (lines.len() >= expected.len()).then_some(lines)
        },
    )
    .await;
    assert_eq!(recorded, expected);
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
