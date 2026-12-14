//! The quick-start program on the test runtime: a send, the due work, and the wait for the receipt.
//!
//! The test database is named by `HORSIES_TEST_DATABASE_URL`; the test fails closed without it.

use std::time::Duration;

use horsies::{Definitions, Task, TestRuntime};
use horsies_standard_programs::quick_start::domain::{WelcomeEmailInput, WelcomeEmailReceipt};
use horsies_standard_programs::quick_start::tasks::SendWelcomeEmail;

fn database_url() -> String {
    match std::env::var("HORSIES_TEST_DATABASE_URL") {
        Ok(url) => url,
        Err(_) => panic!("HORSIES_TEST_DATABASE_URL names the test database"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_welcome_email_is_sent_and_its_receipt_is_waited_for() {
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
    let sent = match runtime
        .app()
        .send(SendWelcomeEmail::call(WelcomeEmailInput {
            user_name: "ada".to_owned(),
            email_address: "ada@example.com".to_owned(),
        }))
        .await
    {
        Ok(sent) => sent,
        Err(refused) => panic!("the send is refused: {refused}"),
    };
    if let Err(refused) = runtime.run_until_idle(100).await {
        panic!("the runtime does not go idle: {refused}");
    }
    let receipt = match runtime.app().wait(&sent.run, Duration::from_secs(5)).await {
        Ok(receipt) => receipt,
        Err(error) => panic!("the wait does not give the receipt: {error:?}"),
    };
    assert_eq!(receipt.message_id, "message-ada");
    runtime.close().await;
}
