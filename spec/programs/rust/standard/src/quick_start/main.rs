//! App builder and entry point of quick-start task.

use std::time::Duration;

use perennial::{
    Client, Config, Database, Definitions, Reason, SendOutcome, SharedAsyncProcesses,
    SharedProcessSpec, Task, WaitAnswer, WaitError, Worker,
};

use crate::quick_start::domain::WelcomeEmailInput;
use crate::quick_start::tasks::SendWelcomeEmail;

fn exit_with(message: String) -> ! {
    eprintln!("{message}");
    std::process::exit(1)
}

pub fn definitions() -> Definitions {
    Definitions::new().task::<SendWelcomeEmail>()
}

pub fn worker() -> Worker {
    let processes = SharedAsyncProcesses::new(SharedProcessSpec {
        count: 1,
        seats_per_process: 16,
        max_drain_time: Duration::from_secs(30),
    });
    Worker::new("quick-start").shared_async(processes)
}

pub fn build_app() -> Client {
    let url = match std::env::var("DATABASE_URL") {
        Ok(url) => url,
        Err(_) => exit_with("DATABASE_URL is not set".to_string()),
    };
    let config = Config::new(Database::new(url)).worker(worker());
    match Client::create(definitions(), config) {
        Ok(app) => app,
        Err(invalid) => exit_with(format!("invalid Perennial config: {:?}", invalid.problems)),
    }
}

pub async fn run(user_name: String, email_address: String) {
    let app = build_app();
    let call = SendWelcomeEmail::call(WelcomeEmailInput {
        user_name,
        email_address,
    });
    // The send repeats a lost reply inside the call; a Maybe… is left only after give_up_after.
    let run = match app.send(call).await {
        SendOutcome::Sent(sent) => sent.run,
        SendOutcome::NotSent(reason) => {
            app.close().await;
            exit_with(format!(
                "welcome email not sent: {}: {}",
                reason.code(),
                reason.detail().unwrap_or("")
            ));
        }
        SendOutcome::MaybeSent(maybe) => {
            app.close().await;
            exit_with(format!(
                "welcome email run {} not confirmed yet: {}",
                maybe.run.id(),
                maybe.reason
            ));
        }
    };

    let outcome = app.wait(&run, Duration::from_secs(10)).await;
    app.close().await;
    // The task declares no error (NoError), so WaitError::Failed has no value and needs no arm.
    match outcome {
        Ok(WaitAnswer::Completed(receipt)) => {
            println!("welcome email sent: {}", receipt.message_id)
        }
        Ok(WaitAnswer::StillOpen(open)) => {
            exit_with(format!(
                "welcome email still open after 10 s (state: {})",
                open.state
            ));
        }
        Err(WaitError::NotCompleted(failure)) => {
            exit_with(format!("welcome email not completed: {}", failure.reason));
        }
        Err(WaitError::NotRead(reason)) => {
            exit_with(format!("welcome email run not read: {reason}"))
        }
    }
}
