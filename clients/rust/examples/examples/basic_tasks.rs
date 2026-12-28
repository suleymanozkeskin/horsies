//! Async and blocking tasks, a task with codes of its own, and the reads of
//! their outcomes.
//!
//! ```text
//! cargo run -p perennial-examples --example basic_tasks -- worker
//! cargo run -p perennial-examples --example basic_tasks -- demo
//! ```

use std::process::ExitCode;
use std::time::Duration;

use perennial::blocking::Attempt as BlockingAttempt;
use perennial::{
    Attempt, AttemptStop, BlockingTask, BlockingTaskSpec, Client, Definitions, Execution, NoError,
    PerennialError, SendOutcome, Task, TaskSpec, WaitAnswer, WaitError,
};
use perennial_examples::{config_with, isolated_worker, main_of, DemoFuture};
use serde::{Deserialize, Serialize};

/// The codes of `charge`'s own errors: `OVER_LIMIT`.
#[derive(Debug, Clone, PartialEq, PerennialError, Serialize, Deserialize)]
pub enum ChargeError {
    #[perennial(code = "OVER_LIMIT")]
    OverLimit { limit_cents: u64 },
}

/// The largest charge that `charge` accepts.
const CHARGE_LIMIT_CENTS: u64 = 100_000;

/// An async task. Stored input: `[2, 3]`.
pub struct Add;

#[perennial::task]
impl Task for Add {
    const NAME: &'static str = "add";
    type Input = (i64, i64);
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, (a, b): (i64, i64)) -> Result<i64, AttemptStop<NoError>> {
        Ok(a + b)
    }
}

/// A blocking task: a `fn` on a thread of its child.
pub struct WordCount;

#[perennial::task]
impl BlockingTask for WordCount {
    const NAME: &'static str = "word_count";
    type Input = String;
    type Output = usize;
    type Error = NoError;

    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(30))
    }

    fn run(_attempt: BlockingAttempt, text: String) -> Result<usize, AttemptStop<NoError>> {
        Ok(text.split_whitespace().count())
    }
}

/// A task that fails with a code of its own and data for the reader.
pub struct Charge;

#[perennial::task]
impl Task for Charge {
    const NAME: &'static str = "charge";
    type Input = u64;
    type Output = String;
    type Error = ChargeError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, amount_cents: u64) -> Result<String, AttemptStop<ChargeError>> {
        match amount_cents > CHARGE_LIMIT_CENTS {
            true => Err(ChargeError::OverLimit {
                limit_cents: CHARGE_LIMIT_CENTS,
            }
            .into()),
            false => Ok(format!("charged {amount_cents} cents")),
        }
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .task::<Add>()
        .blocking_task::<WordCount>()
        .task::<Charge>()
}

fn build_app() -> Result<Client, String> {
    Client::create(definitions(), config_with(isolated_worker())?)
        .map_err(|error| error.to_string())
}

fn demo(app: &Client) -> DemoFuture<'_> {
    Box::pin(async move {
        let limit = Duration::from_secs(30);
        let sum = send(app, Add::call((2, 3))).await?;
        let words = send(app, WordCount::call("the quick brown fox".to_owned())).await?;
        let small = send(app, Charge::call(500)).await?;
        let large = send(app, Charge::call(500_000)).await?;

        match app.wait(&sum, limit).await {
            Ok(WaitAnswer::Completed(value)) => println!("add: {value}"),
            Ok(WaitAnswer::StillOpen(_)) => println!("add: still open"),
            Err(error) => println!("add: the read failed ({error})"),
        }
        match app.wait(&words, limit).await {
            Ok(WaitAnswer::Completed(value)) => println!("word_count: {value}"),
            Ok(WaitAnswer::StillOpen(_)) => println!("word_count: still open"),
            Err(error) => println!("word_count: the read failed ({error})"),
        }
        match app.wait(&small, limit).await {
            Ok(WaitAnswer::Completed(value)) => println!("charge 500: {value:?}"),
            Ok(WaitAnswer::StillOpen(_)) => println!("charge 500: still open"),
            Err(error) => println!("charge 500: the read failed ({error})"),
        }
        match app.wait(&large, limit).await {
            Ok(WaitAnswer::Completed(value)) => println!("charge 500000: {value:?}"),
            Ok(WaitAnswer::StillOpen(_)) => println!("charge 500000: still open"),
            Err(WaitError::Failed(ChargeError::OverLimit { limit_cents })) => {
                println!("charge 500000: data limit_cents={limit_cents}")
            }
            Err(error) => println!("charge 500000: the read failed ({error})"),
        }
        Ok(())
    })
}

async fn send<In: perennial::Value, T: perennial::Value, E: PerennialError>(
    app: &Client,
    call: perennial::TaskCall<In, T, E>,
) -> Result<perennial::TaskRunRef<In, T, E>, String> {
    match app.send(call).await {
        SendOutcome::Sent(sent) => Ok(sent.run),
        SendOutcome::NotSent(reason) => Err(format!("not sent: {reason:?}")),
        SendOutcome::MaybeSent(maybe) => Err(format!("maybe sent: {maybe:?}")),
    }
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
