//! App builder and entry point of quick-start task.

use std::time::Duration;

use horsies::{
    Client, Config, Database, Definitions, SendError, SharedAsyncProcesses, SharedProcessSpec,
    Task, TaskWaitError, Worker,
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
    let database = Database::new(url);
    let config = Config::new(database).worker(worker());
    match Client::create(definitions(), config) {
        Ok(app) => app,
        Err(invalid) => exit_with(format!("invalid horsies config: {:?}", invalid.problems)),
    }
}

pub async fn run(user_name: String, email_address: String) {
    let app = build_app();
    let call = SendWelcomeEmail::call(WelcomeEmailInput {
        user_name,
        email_address,
    });
    let run = match app.send(call).await {
        Ok(sent) => sent.run,
        Err(SendError::RunLimitFull(r)) => {
            app.close().await;
            exit_with(format!("send refused, limit {} full ({r})", r.limit));
        }
        Err(SendError::OutcomeUnknown(lost)) => {
            app.close().await;
            exit_with(format!("send outcome unknown ({lost})"));
        }
        Err(
            other @ (SendError::InvalidCall(_)
            | SendError::DeployError(_)
            | SendError::TransientError(_)),
        ) => {
            app.close().await;
            exit_with(format!("send refused: {other}"));
        }
    };

    let outcome = app.wait(&run, Duration::from_secs(10)).await;
    app.close().await;
    match outcome {
        Ok(receipt) => println!("welcome email sent: {}", receipt.message_id),
        Err(TaskWaitError::Failed(never)) => match never {},
        Err(TaskWaitError::SystemFailure(failure)) => {
            exit_with(format!(
                "welcome email failed ({:?}): {}",
                failure.code, failure.detail
            ));
        }
        Err(TaskWaitError::Cancelled(cancelled)) => {
            exit_with(format!("welcome email cancelled ({:?})", cancelled.cause));
        }
        Err(TaskWaitError::DeadlinePassed(deadline)) => {
            exit_with(format!(
                "welcome email deadline passed ({:?})",
                deadline.cause
            ));
        }
        Err(TaskWaitError::WaitTimedOut(timed_out)) => {
            exit_with(format!(
                "wait timed out after 10s (state: {})",
                timed_out.state
            ));
        }
        Err(TaskWaitError::ValueErased(erased)) => {
            exit_with(format!("welcome email output erased: {erased}"))
        }
        Err(TaskWaitError::Refused(refusal)) => exit_with(format!("wait refused: {refusal}")),
    }
}
