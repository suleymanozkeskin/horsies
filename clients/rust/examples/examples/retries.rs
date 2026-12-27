//! Automatic retries: `Retry::exponential` with `.on` and `.on_built_in`. A
//! retry starts when the task ends with one of the listed codes: a code of
//! the task's own enum, or a built-in code such as `TASK_TIMEOUT`.
//!
//! ```text
//! cargo run -p perennial-examples --example retries -- worker
//! cargo run -p perennial-examples --example retries -- demo
//! ```

use std::process::ExitCode;
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, BuiltInCode, Client, Definitions, Execution, PerennialError, Retry,
    SendOutcome, Task, TaskSpec, WaitAnswer,
};
use perennial_examples::{config_with, isolated_worker, main_of, DemoFuture};
use serde::{Deserialize, Serialize};

/// The codes of `call_partner`'s own errors.
#[derive(Debug, Clone, PartialEq, PerennialError, Serialize, Deserialize)]
pub enum PartnerCode {
    /// Retried: the partner asks to try later.
    #[perennial(code = "RATE_LIMITED")]
    RateLimited { request: String },
    /// Not retried: the request is wrong.
    #[perennial(code = "REJECTED")]
    Rejected { request: String },
}

/// Fails with `RATE_LIMITED` every time, so the demo sees each retry: one
/// run and two retries, 1 s and 2 s apart, then the final failure.
pub struct CallPartner;

#[perennial::task]
impl Task for CallPartner {
    const NAME: &'static str = "call_partner";
    type Input = String;
    type Output = String;
    type Error = PartnerCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(5)).retry(
            Retry::exponential(3, Duration::from_secs(1), Duration::from_secs(2))
                .on(PartnerCode::RATE_LIMITED)
                .on_built_in(&[BuiltInCode::TaskTimeout]),
        )
    }

    async fn run(_attempt: Attempt, request: String) -> Result<String, AttemptStop<PartnerCode>> {
        match request.is_empty() {
            true => Err(PartnerCode::Rejected { request }.into()),
            false => Err(PartnerCode::RateLimited { request }.into()),
        }
    }
}

fn definitions() -> Definitions {
    Definitions::new().task::<CallPartner>()
}

fn build_app() -> Result<Client, String> {
    Client::create(definitions(), config_with(isolated_worker())?)
        .map_err(|error| error.to_string())
}

fn demo(app: &Client) -> DemoFuture<'_> {
    Box::pin(async move {
        for request in ["sync-orders", ""] {
            let run = match app.send(CallPartner::call(request.to_owned())).await {
                SendOutcome::Sent(sent) => sent.run,
                SendOutcome::NotSent(reason) => {
                    println!("{request:?}: not sent: {reason:?}");
                    continue;
                }
                SendOutcome::MaybeSent(maybe) => {
                    println!("{request:?}: maybe sent: {maybe:?}");
                    continue;
                }
            };
            match app.wait(&run, Duration::from_secs(60)).await {
                Ok(WaitAnswer::Completed(answer)) => println!("{request:?}: {answer}"),
                Ok(WaitAnswer::StillOpen(_)) => println!("{request:?}: still open"),
                Err(error) => println!("{request:?}: failed: {error}"),
            }
            let attempts = app
                .attempts(&run)
                .await
                .map_err(|error| error.to_string())?;
            println!("{request:?}: {} attempt(s) of 3 allowed", attempts.len());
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
