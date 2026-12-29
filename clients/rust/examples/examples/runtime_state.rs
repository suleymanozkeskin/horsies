//! App state and the task attempt: a process-local value is read by task
//! bodies; `ChildProcessStart` runs once in each worker child before its
//! first task; a task body sends another task through `attempt.app()`.
//!
//! Every worker child runs `main` again, so each child builds its own state.
//!
//! ```text
//! cargo run -p perennial-examples --example runtime_state -- worker
//! cargo run -p perennial-examples --example runtime_state -- demo
//! ```

use std::process::ExitCode;
use std::sync::OnceLock;
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, ChildProcessStart, Client, Definitions, Execution, NoError,
    PerennialError, SendOutcome, Task, TaskSpec, WaitAnswer,
};
use perennial_examples::{config_with, isolated_worker, main_of, DemoFuture};
use serde::{Deserialize, Serialize};

/// The state that task bodies read.
struct Greeter {
    greeting: String,
}

static GREETER: OnceLock<Greeter> = OnceLock::new();

/// The codes of `welcome`'s own errors.
#[derive(Debug, Clone, PartialEq, PerennialError, Serialize, Deserialize)]
pub enum WelcomeCode {
    #[perennial(code = "NOT_CONFIGURED")]
    NotConfigured,
    #[perennial(code = "AUDIT_NOT_SENT")]
    AuditNotSent,
}

pub struct Welcome;

#[perennial::task]
impl Task for Welcome {
    const NAME: &'static str = "welcome";
    type Input = String;
    type Output = String;
    type Error = WelcomeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
    }

    async fn run(attempt: Attempt, user: String) -> Result<String, AttemptStop<WelcomeCode>> {
        let greeter = GREETER.get().ok_or(WelcomeCode::NotConfigured)?;
        let message = format!("{}, {user}", greeter.greeting);
        let sent = attempt.app().send(Audit::call(message.clone())).await;
        match sent {
            SendOutcome::Sent(_) => Ok(message),
            SendOutcome::NotSent(_) | SendOutcome::MaybeSent(_) => {
                Err(WelcomeCode::AuditNotSent.into())
            }
        }
    }
}

pub struct Audit;

#[perennial::task]
impl Task for Audit {
    const NAME: &'static str = "audit";
    type Input = String;
    type Output = usize;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, entry: String) -> Result<usize, AttemptStop<NoError>> {
        Ok(entry.len())
    }
}

fn definitions() -> Definitions {
    Definitions::new().task::<Welcome>().task::<Audit>()
}

fn build_app() -> Result<Client, String> {
    let _ = GREETER.set(Greeter {
        greeting: "welcome".to_owned(),
    });
    let worker = isolated_worker().child_process_start(ChildProcessStart::new(
        || {
            eprintln!("worker child {} is ready", std::process::id());
            Ok(())
        },
        Duration::from_secs(10),
    ));
    Client::create(definitions(), config_with(worker)?).map_err(|error| error.to_string())
}

fn demo(app: &Client) -> DemoFuture<'_> {
    Box::pin(async move {
        let run = match app.send(Welcome::call("ada".to_owned())).await {
            SendOutcome::Sent(sent) => sent.run,
            SendOutcome::NotSent(reason) => return Err(format!("not sent: {reason:?}").into()),
            SendOutcome::MaybeSent(maybe) => return Err(format!("maybe sent: {maybe:?}").into()),
        };
        match app.wait(&run, Duration::from_secs(30)).await {
            Ok(WaitAnswer::Completed(message)) => println!("{message}"),
            Ok(WaitAnswer::StillOpen(_)) => println!("welcome: still open"),
            Err(error) => println!("welcome failed: {error}"),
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
