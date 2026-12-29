//! quick_start on the test runtime and on a live worker: a send, and the wait for the receipt.

mod common;

use std::time::Duration;

use perennial::{
    SendOutcome, Task, TestRuntime, TestSettings, WaitAnswer, WorkerEntry, WorkerStateCode,
};
use perennial_program_test_support::database::ScratchDatabase;
use standard_programs::quick_start::domain::WelcomeEmailInput;
use standard_programs::quick_start::main::definitions;
use standard_programs::quick_start::tasks::SendWelcomeEmail;

use common::{TestResult, start_program};

/// The longest wait of a test on the test runtime for the end of a run.
const WAIT: Duration = Duration::from_secs(5);
/// The longest wait of a live test for the end of a run.
const LIVE_WAIT: Duration = Duration::from_secs(30);

fn ada() -> WelcomeEmailInput {
    WelcomeEmailInput {
        user_name: "ada".to_owned(),
        email_address: "ada@example.com".to_owned(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_welcome_email_is_sent_and_its_receipt_is_waited_for_on_the_test_runtime() -> TestResult {
    let database = ScratchDatabase::create("quick_rt").await?;
    TestRuntime::run(
        definitions(),
        TestSettings::new(database.url()),
        async |rt| -> TestResult {
            let sent = match rt.app().send(SendWelcomeEmail::call(ada())).await {
                SendOutcome::Sent(sent) => sent,
                SendOutcome::NotSent(reason) => return Err(reason.into()),
                SendOutcome::MaybeSent(maybe) => {
                    return Err(format!("the send is not confirmed: {}", maybe.reason).into());
                }
            };
            rt.run_until_idle(100).await?;
            let WaitAnswer::Completed(receipt) = rt.app().wait(&sent.run, WAIT).await? else {
                return Err("the run is still open after the due work ran".into());
            };
            assert_eq!(receipt.message_id, "message-ada");
            Ok(())
        },
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_welcome_email_is_sent_and_its_receipt_is_waited_for_on_a_live_worker() -> TestResult {
    let live = start_program("quick_start", "quick_live", definitions()).await?;
    let sent = match live.app.send(SendWelcomeEmail::call(ada())).await {
        SendOutcome::Sent(sent) => sent,
        SendOutcome::NotSent(reason) => return Err(reason.into()),
        SendOutcome::MaybeSent(maybe) => {
            return Err(format!("the send is not confirmed: {}", maybe.reason).into());
        }
    };
    let WaitAnswer::Completed(receipt) = live.app.wait(&sent.run, LIVE_WAIT).await? else {
        return Err("the run is still open".into());
    };
    assert_eq!(receipt.message_id, "message-ada");
    live.stop().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_that_stops_cleanly_reads_stopped_in_the_health_report_at_once() -> TestResult {
    let live = start_program("quick_start", "quick_stopped", definitions()).await?;
    let stopped = live.stop_worker()?;
    let report = stopped.app.ops().health().await?;
    let states: Vec<WorkerStateCode> = report
        .workers
        .iter()
        .map(|entry| match entry {
            WorkerEntry::Reported(facts) => facts.state,
            WorkerEntry::WithoutSnapshot { state, .. } => *state,
        })
        .collect();
    assert_eq!(states, [WorkerStateCode::Stopped], "{report:?}");
    stopped.close().await;
    Ok(())
}
