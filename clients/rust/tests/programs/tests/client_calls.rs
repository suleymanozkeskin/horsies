//! The calls of the client on the test runtime, on the quick_start program: batches, keys, queues, reads, commands.
//! Each test makes its own database named with the prefix of `PERENNIAL_TEST_DATABASE_PREFIX`.

use std::time::Duration;

use perennial::{
    BatchSendOutcome, CancelScope, CommandOutcome, DefinitionRef, KeyedBatchItemSent,
    KeyedBatchSendOutcome, KeyedRun, KeyedSendOutcome, Once, PageRequest, QueueStateCode,
    RunEndKind, RunFilter, RunForKeyAnswer, RunSummary, SendOutcome, Task, TaskRunState,
    TestRuntime, TestSettings, WaitAnswer, WaitError, sets::SendReason,
};
use perennial_program_test_support::database::ScratchDatabase;
use standard_programs::quick_start::domain::WelcomeEmailInput;
use standard_programs::quick_start::main::definitions;
use standard_programs::quick_start::tasks::{EMAILS, SendWelcomeEmail};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// The longest wait of a test on the test runtime for the end of a run.
const WAIT: Duration = Duration::from_secs(5);
const KEEP: Duration = Duration::from_secs(3_600);

fn email(name: &str) -> WelcomeEmailInput {
    WelcomeEmailInput {
        user_name: name.to_owned(),
        email_address: format!("{name}@example.com"),
    }
}

fn applied<N: std::fmt::Debug>(outcome: CommandOutcome<N>, what: &str) -> TestResult {
    match outcome {
        CommandOutcome::Applied { .. } => Ok(()),
        other => Err(format!("{what}: {other:?}").into()),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_of_sends_stores_every_item_in_order_and_each_run_ends_with_its_receipt()
-> TestResult {
    let database = ScratchDatabase::create("calls_batch").await?;
    TestRuntime::run(
        definitions(),
        TestSettings::new(database.url()),
        async |rt| -> TestResult {
            let unkeyed = match rt
                .app()
                .send_batch(vec![
                    SendWelcomeEmail::call(email("ada")),
                    SendWelcomeEmail::call(email("edsger")),
                ])
                .await
            {
                BatchSendOutcome::BatchSent(sent) => sent,
                other => return Err(format!("the unkeyed batch: {other:?}").into()),
            };
            let keyed = match rt
                .app()
                .send_batch_keyed(vec![(
                    SendWelcomeEmail::call(email("grace")),
                    Once::keep("grace-welcome", KEEP),
                )])
                .await
            {
                KeyedBatchSendOutcome::KeyedBatchSent(sent) => sent,
                other => return Err(format!("the keyed batch: {other:?}").into()),
            };
            assert_eq!(unkeyed.answers.len(), 2);
            let [KeyedBatchItemSent::Sent(grace)] = keyed.answers.as_slice() else {
                return Err(format!("one new run of the keyed batch: {keyed:?}").into());
            };
            rt.run_until_idle(200).await?;
            let runs = [
                (&unkeyed.answers[0].run, "ada"),
                (&unkeyed.answers[1].run, "edsger"),
                (&grace.run, "grace"),
            ];
            for (run, name) in runs {
                let WaitAnswer::Completed(receipt) = rt.app().wait(run, WAIT).await? else {
                    return Err(format!("the run of {name} is still open").into());
                };
                assert_eq!(receipt.message_id, format!("message-{name}"));
            }
            Ok(())
        },
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_paused_queue_holds_its_run_and_a_resume_claims_again() -> TestResult {
    let database = ScratchDatabase::create("calls_pause").await?;
    TestRuntime::run(
        definitions(),
        TestSettings::new(database.url()),
        async |rt| -> TestResult {
            let SendOutcome::Sent(sent) = rt.app().send(SendWelcomeEmail::call(email("ada"))).await
            else {
                return Err("the send is not Sent".into());
            };
            let before = rt.app().queues().state(EMAILS.name()).await?;
            assert_eq!(
                (before.state, before.waiting),
                (QueueStateCode::Claiming, 1)
            );
            applied(
                rt.app()
                    .queues()
                    .pause(EMAILS.name(), "a test pauses the queue")
                    .await,
                "pause",
            )?;
            assert_eq!(
                rt.app().queues().state(EMAILS.name()).await?.state,
                QueueStateCode::Paused
            );
            rt.run_until_idle(100).await?;
            match rt.app().wait(&sent.run, Duration::from_millis(300)).await? {
                WaitAnswer::StillOpen(_) => {}
                WaitAnswer::Completed(receipt) => {
                    return Err(format!("a paused queue ran the run: {receipt:?}").into());
                }
            }
            applied(
                rt.app()
                    .queues()
                    .resume(EMAILS.name(), "a test resumes the queue")
                    .await,
                "resume",
            )?;
            rt.run_until_idle(100).await?;
            let WaitAnswer::Completed(receipt) = rt.app().wait(&sent.run, WAIT).await? else {
                return Err("the run is still open after the resume".into());
            };
            assert_eq!(receipt.message_id, "message-ada");
            Ok(())
        },
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_waiting_run_ends_cancelled_a_second_cancel_is_refused_as_ended_and_the_wait_gives_the_operator_cancel()
-> TestResult {
    let database = ScratchDatabase::create("calls_cancel").await?;
    TestRuntime::run(
        definitions(),
        TestSettings::new(database.url()),
        async |rt| -> TestResult {
            let SendOutcome::Sent(sent) = rt.app().send(SendWelcomeEmail::call(email("ada"))).await
            else {
                return Err("the send is not Sent".into());
            };
            applied(
                rt.app()
                    .cancel(
                        &sent.run,
                        CancelScope::OnlyIfNotRunning,
                        "a test cancels the run",
                    )
                    .await,
                "cancel",
            )?;
            match rt.app().state(&sent.run).await?.state {
                TaskRunState::Ended(ended) => assert_eq!(ended.end, RunEndKind::Cancelled),
                other => return Err(format!("the cancelled run is {other}").into()),
            }
            match rt
                .app()
                .cancel(
                    &sent.run,
                    CancelScope::OnlyIfNotRunning,
                    "a test cancels again",
                )
                .await
            {
                CommandOutcome::NotApplied(perennial::sets::TaskCancelReason::RunAlreadyEnded(
                    ended,
                )) => {
                    assert_eq!(ended.end, RunEndKind::Cancelled);
                }
                other => {
                    return Err(
                        format!("the second cancel is not refused as ended: {other:?}").into(),
                    );
                }
            }
            match rt.app().wait(&sent.run, WAIT).await {
                Err(WaitError::NotCompleted(not_completed)) => {
                    assert!(
                        format!("{:?}", not_completed.reason)
                            .contains("TaskRunCancelledByOperator"),
                        "{not_completed:?}"
                    );
                }
                other => {
                    return Err(
                        format!("the wait does not give the operator cancel: {other:?}").into(),
                    );
                }
            }
            Ok(())
        },
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_input_state_and_run_lists_read_what_the_send_stored() -> TestResult {
    let database = ScratchDatabase::create("calls_reads").await?;
    TestRuntime::run(
        definitions(),
        TestSettings::new(database.url()),
        async |rt| -> TestResult {
            let SendOutcome::Sent(sent) = rt.app().send(SendWelcomeEmail::call(email("ada"))).await
            else {
                return Err("the send is not Sent".into());
            };
            assert_eq!(rt.app().input(&sent.run).await?.user_name, "ada");
            assert!(matches!(
                rt.app().state(&sent.run).await?.state,
                TaskRunState::Open(_)
            ));
            let page = rt
                .app()
                .ops()
                .list_runs(RunFilter::open_task_runs(), PageRequest::first(10))
                .await?;
            assert_eq!(page.items.len(), 1);
            match &page.items[0] {
                RunSummary::Task(row) => assert_eq!(
                    (row.name.as_str(), &row.run_id),
                    ("send_welcome_email", sent.run.id())
                ),
                other => return Err(format!("a task run lists as {other:?}").into()),
            }
            Ok(())
        },
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_for_key_names_the_run_of_a_key_and_answers_no_run_for_a_key_never_used() -> TestResult
{
    let database = ScratchDatabase::create("calls_key").await?;
    TestRuntime::run(
        definitions(),
        TestSettings::new(database.url()),
        async |rt| -> TestResult {
            let KeyedSendOutcome::Sent(sent) = rt
                .app()
                .send_keyed(
                    SendWelcomeEmail::call(email("ada")),
                    Once::keep("ada-welcome", KEEP),
                )
                .await
            else {
                return Err("the keyed send is not Sent".into());
            };
            let definition: DefinitionRef<_> = SendWelcomeEmail::definition();
            match rt.app().run_for_key(definition, "ada-welcome").await? {
                RunForKeyAnswer::Found(KeyedRun::Open(open)) => {
                    assert_eq!(open.run.id(), sent.run.id())
                }
                other => return Err(format!("the key names no open run: {other:?}").into()),
            }
            rt.run_until_idle(100).await?;
            match rt.app().run_for_key(definition, "ada-welcome").await? {
                RunForKeyAnswer::Found(KeyedRun::Ended(ended)) => {
                    assert_eq!(
                        (ended.run.id(), ended.end),
                        (sent.run.id(), RunEndKind::Completed)
                    );
                }
                other => return Err(format!("the key names no ended run: {other:?}").into()),
            }
            assert!(matches!(
                rt.app().run_for_key(definition, "never-used").await?,
                RunForKeyAnswer::NoRunForKey
            ));
            Ok(())
        },
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_send_with_an_unreadable_priority_is_refused_as_an_invalid_call_on_the_priority()
-> TestResult {
    let database = ScratchDatabase::create("calls_priority").await?;
    TestRuntime::run(
        definitions(),
        TestSettings::new(database.url()),
        async |rt| -> TestResult {
            match rt
                .app()
                .send(SendWelcomeEmail::call(email("ada")).priority(0))
                .await
            {
                SendOutcome::NotSent(SendReason::InvalidCall(invalid)) => {
                    assert_eq!(invalid.field, "priority");
                }
                other => {
                    return Err(
                        format!("the send is not refused as an invalid call: {other:?}").into(),
                    );
                }
            }
            Ok(())
        },
    )
    .await
}
