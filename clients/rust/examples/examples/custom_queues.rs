//! Custom queues: each queue has a priority (1 is claimed first) and an
//! optional cap on its running tasks. A task names its queue.
//!
//! ```text
//! cargo run -p perennial-examples --example custom_queues -- worker
//! cargo run -p perennial-examples --example custom_queues -- demo
//! ```

use std::process::ExitCode;
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Cap, Client, Definitions, Execution, NoError, Queue, SendOutcome, Task,
    TaskSpec, WaitAnswer,
};
use perennial_examples::{config_with, isolated_worker, main_of, DemoFuture};

/// The `critical` queue: priority 1, no cap.
pub const CRITICAL: Queue = Queue::new("critical", 1);

/// The `bulk` queue: priority 50, at most one running task.
pub const BULK: Queue = Queue::new("bulk", 50).cap(Cap::AtMost(1));

pub struct SendAlert;

#[perennial::task]
impl Task for SendAlert {
    const NAME: &'static str = "send_alert";
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(60)).queue(CRITICAL)
    }

    async fn run(_attempt: Attempt, message: String) -> Result<String, AttemptStop<NoError>> {
        Ok(format!("alert sent: {message}"))
    }
}

pub struct RebuildIndex;

#[perennial::task]
impl Task for RebuildIndex {
    const NAME: &'static str = "rebuild_index";
    type Input = u32;
    type Output = u32;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(60)).queue(BULK)
    }

    async fn run(_attempt: Attempt, shard: u32) -> Result<u32, AttemptStop<NoError>> {
        Ok(shard)
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .task::<SendAlert>()
        .task::<RebuildIndex>()
}

fn build_app() -> Result<Client, String> {
    Client::create(definitions(), config_with(isolated_worker())?)
        .map_err(|error| error.to_string())
}

fn demo(app: &Client) -> DemoFuture<'_> {
    Box::pin(async move {
        let limit = Duration::from_secs(60);
        let mut shards = Vec::new();
        for shard in 0..4 {
            shards.push(send(app, RebuildIndex::call(shard)).await?);
        }
        // Sent last, claimed first: `critical` has the higher priority.
        let alert = send(app, SendAlert::call("disk almost full".to_owned())).await?;
        match app.wait(&alert, limit).await {
            Ok(WaitAnswer::Completed(text)) => println!("{text}"),
            Ok(WaitAnswer::StillOpen(_)) => println!("send_alert: still open"),
            Err(error) => println!("send_alert failed: {error}"),
        }
        for (shard, run) in shards.iter().enumerate() {
            match app.wait(run, limit).await {
                Ok(WaitAnswer::Completed(done)) => println!("rebuilt shard {done}"),
                Ok(WaitAnswer::StillOpen(_)) => println!("rebuild_index {shard}: still open"),
                Err(error) => println!("rebuild_index {shard} failed: {error}"),
            }
        }
        Ok(())
    })
}

async fn send<In: perennial::Value, T: perennial::Value, E: perennial::PerennialError>(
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
