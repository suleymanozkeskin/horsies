//! The smallest Perennial app: one task, one worker, and a demo that sends the
//! task and reads its result.
//!
//! ```text
//! cargo run -p perennial-examples --example quick_start -- worker
//! cargo run -p perennial-examples --example quick_start -- demo
//! ```

use std::process::ExitCode;
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Client, Definitions, Execution, NoError, SendOutcome, Task, TaskSpec,
    WaitAnswer, WaitError,
};
use perennial_examples::{config_with, isolated_worker, main_of, DemoFuture};

/// The task `greet`: its input is the name.
pub struct Greet;

#[perennial::task]
impl Task for Greet {
    const NAME: &'static str = "greet";
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, name: String) -> Result<String, AttemptStop<NoError>> {
        Ok(format!("hello, {name}"))
    }
}

fn definitions() -> Definitions {
    Definitions::new().task::<Greet>()
}

fn build_app() -> Result<Client, String> {
    Client::create(definitions(), config_with(isolated_worker())?)
        .map_err(|error| error.to_string())
}

fn demo(app: &Client) -> DemoFuture<'_> {
    Box::pin(async move {
        let run = match app.send(Greet::call("world".to_owned())).await {
            SendOutcome::Sent(sent) => sent.run,
            SendOutcome::NotSent(reason) => return Err(format!("not sent: {reason:?}").into()),
            SendOutcome::MaybeSent(maybe) => return Err(format!("maybe sent: {maybe:?}").into()),
        };
        match app.wait(&run, Duration::from_secs(30)).await {
            Ok(WaitAnswer::Completed(greeting)) => println!("{greeting}"),
            Ok(WaitAnswer::StillOpen(open)) => println!("still open: {}", open.state),
            Err(WaitError::Failed(_)) => println!("greet failed"),
            Err(WaitError::NotCompleted(failure)) => {
                println!("greet ended without a value: {}", failure.reason)
            }
            Err(WaitError::NotRead(reason)) => println!("wait failed: {reason:?}"),
        }
        Ok(())
    })
}

#[tokio::main]
async fn main() -> ExitCode {
    match build_app() {
        Ok(app) => main_of(app, demo).await,
        Err(error) => {
            eprintln!("the app config is refused: {error}");
            ExitCode::FAILURE
        }
    }
}
