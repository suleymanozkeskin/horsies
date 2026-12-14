//! The calls of the client on the test runtime: batches, keys, queues, reads, commands and the repair of a lost reply.
//!
//! The test database is named by `HORSIES_TEST_DATABASE_URL`; the test fails closed without it. The tests share one
//! database, so they run one after the other.

use std::time::Duration;

use horsies::{
    BatchItem, CallName, CancelScope, Client, CommandError, Definitions, Once, QueueStateCode,
    RunFilter, SendError, Task, TaskRunStateCode, TaskWaitError, TestRuntime,
};
use horsies_standard_programs::quick_start::domain::{WelcomeEmailInput, WelcomeEmailReceipt};
use horsies_standard_programs::quick_start::tasks::{SendWelcomeEmail, EMAILS};

const WAIT: Duration = Duration::from_secs(5);

fn database_url() -> String {
    match std::env::var("HORSIES_TEST_DATABASE_URL") {
        Ok(url) => url,
        Err(_) => panic!("HORSIES_TEST_DATABASE_URL names the test database"),
    }
}

/// The tests share one database: one runs at a time. A defect of the client prints its subject and cause.
async fn one_at_a_time() -> tokio::sync::MutexGuard<'static, ()> {
    static HOOK: std::sync::Once = std::sync::Once::new();
    HOOK.call_once(|| {
        let default = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            match info.payload().downcast_ref::<horsies::HorsiesDefect>() {
                Some(defect) => eprintln!("defect of {}: {}", defect.subject, defect.cause),
                None => default(info),
            }
        }));
    });
    static LOCK: std::sync::OnceLock<tokio::sync::Mutex<()>> = std::sync::OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
        .lock()
        .await
}

fn email(name: &str) -> WelcomeEmailInput {
    WelcomeEmailInput {
        user_name: name.to_owned(),
        email_address: format!("{name}@example.com"),
    }
}

async fn runtime() -> TestRuntime {
    let runtime = match TestRuntime::create(
        Definitions::new().task::<SendWelcomeEmail>(),
        &database_url(),
    )
    .await
    {
        Ok(runtime) => runtime,
        Err(refused) => panic!("the test runtime does not start: {refused:?}"),
    };
    runtime.with_body::<SendWelcomeEmail, _, _>(|_attempt, input: WelcomeEmailInput| async move {
        Ok(WelcomeEmailReceipt {
            message_id: format!("message-{}", input.user_name),
        })
    });
    runtime
}

async fn idle(runtime: &TestRuntime) {
    if let Err(refused) = runtime.run_until_idle(200).await {
        panic!("the runtime does not go idle: {refused}");
    }
}

fn app(runtime: &TestRuntime) -> &Client {
    runtime.app()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_of_sends_stores_every_item_and_each_run_ends_with_its_receipt() {
    let _turn = one_at_a_time().await;
    let runtime = runtime().await;
    let items = vec![
        BatchItem::new(SendWelcomeEmail::call(email("ada"))),
        BatchItem::keyed(
            SendWelcomeEmail::call(email("grace")),
            Once::forever("grace-welcome"),
        ),
        BatchItem::new(SendWelcomeEmail::call(email("edsger"))),
    ];
    let sent = match app(&runtime).send_batch(items).await {
        Ok(sent) => sent,
        Err(refused) => panic!("the batch is refused: {refused}"),
    };
    assert_eq!(sent.answers.len(), 3);
    idle(&runtime).await;
    for (answer, name) in sent.answers.iter().zip(["ada", "grace", "edsger"]) {
        match app(&runtime).wait(&answer.run, WAIT).await {
            Ok(receipt) => assert_eq!(receipt.message_id, format!("message-{name}")),
            Err(error) => panic!("the wait for {name} does not give the receipt: {error:?}"),
        }
    }
    runtime.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_send_with_a_used_key_answers_the_first_run_as_replayed() {
    let _turn = one_at_a_time().await;
    let runtime = runtime().await;
    let first = match app(&runtime)
        .send_keyed(
            SendWelcomeEmail::call(email("ada")),
            Once::forever("ada-welcome"),
        )
        .await
    {
        Ok(sent) => sent,
        Err(refused) => panic!("the first send is refused: {refused}"),
    };
    let second = match app(&runtime)
        .send_keyed(
            SendWelcomeEmail::call(email("ada")),
            Once::forever("ada-welcome"),
        )
        .await
    {
        Ok(sent) => sent,
        Err(refused) => panic!("the second send is refused: {refused}"),
    };
    assert!(!first.replayed);
    assert!(second.replayed);
    assert_eq!(first.run.id().to_text(), second.run.id().to_text());
    runtime.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_reply_of_a_send_is_repaired_by_repeat_and_the_run_exists_once() {
    let _turn = one_at_a_time().await;
    let runtime = runtime().await;
    runtime.lose_next_reply(CallName::Send);
    let lost = match app(&runtime)
        .send_keyed(
            SendWelcomeEmail::call(email("ada")),
            Once::forever("ada-welcome"),
        )
        .await
    {
        Err(horsies::KeyedSendError::OutcomeUnknown(lost)) => lost,
        other => panic!("the send does not answer OutcomeUnknown: {other:?}"),
    };
    let repaired = match app(&runtime).repeat(lost).await {
        Ok(repaired) => repaired,
        Err(refused) => panic!("the repeat is refused: {refused}"),
    };
    assert!(repaired.first_call_committed);
    idle(&runtime).await;
    match app(&runtime).wait(&repaired.answer.run, WAIT).await {
        Ok(receipt) => assert_eq!(receipt.message_id, "message-ada"),
        Err(error) => panic!("the wait does not give the receipt: {error:?}"),
    }
    runtime.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_paused_queue_shows_its_state_and_a_resume_claims_again() {
    let _turn = one_at_a_time().await;
    let runtime = runtime().await;
    let sent = match app(&runtime)
        .send(SendWelcomeEmail::call(email("ada")))
        .await
    {
        Ok(sent) => sent,
        Err(refused) => panic!("the send is refused: {refused}"),
    };
    match app(&runtime).queues().state(EMAILS.name()).await {
        Ok(state) => {
            assert_eq!(state.state, QueueStateCode::Claiming);
            assert_eq!(state.waiting, 1);
        }
        Err(refused) => panic!("the queue state is refused: {refused}"),
    }
    if let Err(refused) = app(&runtime)
        .queues()
        .pause(EMAILS.name(), "a test pauses the queue")
        .await
    {
        panic!("the pause is refused: {refused}");
    }
    match app(&runtime).queues().state(EMAILS.name()).await {
        Ok(state) => assert_eq!(state.state, QueueStateCode::Paused),
        Err(refused) => panic!("the queue state is refused: {refused}"),
    }
    if let Err(refused) = app(&runtime)
        .queues()
        .resume(EMAILS.name(), "a test resumes the queue")
        .await
    {
        panic!("the resume is refused: {refused}");
    }
    idle(&runtime).await;
    match app(&runtime).wait(&sent.run, WAIT).await {
        Ok(receipt) => assert_eq!(receipt.message_id, "message-ada"),
        Err(error) => panic!("the wait does not give the receipt: {error:?}"),
    }
    runtime.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_waiting_run_is_ended_cancelled_and_a_second_cancel_is_refused_as_ended() {
    let _turn = one_at_a_time().await;
    let runtime = runtime().await;
    let sent = match app(&runtime)
        .send(SendWelcomeEmail::call(email("ada")))
        .await
    {
        Ok(sent) => sent,
        Err(refused) => panic!("the send is refused: {refused}"),
    };
    if let Err(refused) = app(&runtime)
        .cancel(
            &sent.run,
            CancelScope::OnlyIfNotRunning,
            "a test cancels the run",
        )
        .await
    {
        panic!("the cancel is refused: {refused}");
    }
    match app(&runtime).state(&sent.run).await {
        Ok(state) => {
            assert_eq!(state.state, TaskRunStateCode::Ended);
            assert_eq!(state.end, Some(horsies::RunEndKind::Cancelled));
        }
        Err(refused) => panic!("the state read is refused: {refused}"),
    }
    match app(&runtime)
        .cancel(
            &sent.run,
            CancelScope::OnlyIfNotRunning,
            "a test cancels again",
        )
        .await
    {
        Err(CommandError::RunAlreadyEnded(ended)) => {
            assert_eq!(ended.end, horsies::RunEndKind::Cancelled)
        }
        other => panic!("the second cancel is not refused as ended: {other:?}"),
    }
    runtime.close().await;
}

/// The core answers the end cause `StoppedAtStopRequest` for a task run that an operator cancelled while it waited;
/// v9 names the cause `TaskRunCancelledByOperator`. The wait reports a defect until the core audit settles it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "the core ends a cancelled waiting task run with the cause StoppedAtStopRequest (finding for the core audit)"]
async fn the_wait_of_a_cancelled_waiting_run_gives_the_operator_cancel() {
    let _turn = one_at_a_time().await;
    let runtime = runtime().await;
    let sent = match app(&runtime)
        .send(SendWelcomeEmail::call(email("ada")))
        .await
    {
        Ok(sent) => sent,
        Err(refused) => panic!("the send is refused: {refused}"),
    };
    if let Err(refused) = app(&runtime)
        .cancel(
            &sent.run,
            CancelScope::OnlyIfNotRunning,
            "a test cancels the run",
        )
        .await
    {
        panic!("the cancel is refused: {refused}");
    }
    match app(&runtime).wait(&sent.run, WAIT).await {
        Err(TaskWaitError::Cancelled(cancelled)) => assert_eq!(
            format!("{:?}", cancelled.cause),
            "TaskRunCancelledByOperator"
        ),
        other => panic!("the wait does not give the cancel: {other:?}"),
    }
    runtime.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_input_of_a_run_and_the_run_lists_read_what_the_send_stored() {
    let _turn = one_at_a_time().await;
    let runtime = runtime().await;
    let sent = match app(&runtime)
        .send(SendWelcomeEmail::call(email("ada")))
        .await
    {
        Ok(sent) => sent,
        Err(refused) => panic!("the send is refused: {refused}"),
    };
    match app(&runtime).input(&sent.run).await {
        Ok(input) => assert_eq!(input.user_name, "ada"),
        Err(refused) => panic!("the input read is refused: {refused}"),
    }
    match app(&runtime).state(&sent.run).await {
        Ok(state) => assert_eq!(state.state, TaskRunStateCode::Waiting),
        Err(refused) => panic!("the state read is refused: {refused}"),
    }
    let page = match app(&runtime)
        .ops()
        .list_runs(RunFilter::task_runs(), horsies::PageRequest::first(10))
        .await
    {
        Ok(page) => page,
        Err(refused) => panic!("the run list is refused: {refused}"),
    };
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].name, "send_welcome_email");
    match app(&runtime).ops().database_time().await {
        Ok(_time) => {}
        Err(refused) => panic!("the database time is refused: {refused}"),
    }
    runtime.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_send_with_an_unreadable_priority_is_refused_as_an_invalid_call() {
    let _turn = one_at_a_time().await;
    let runtime = runtime().await;
    match app(&runtime)
        .send(SendWelcomeEmail::call(email("ada")).priority(0))
        .await
    {
        Err(SendError::InvalidCall(invalid)) => assert_eq!(invalid.field, "priority"),
        other => panic!("the send is not refused as an invalid call: {other:?}"),
    }
    runtime.close().await;
}
