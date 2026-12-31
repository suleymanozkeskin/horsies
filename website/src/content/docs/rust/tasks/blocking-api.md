---
title: Blocking API
summary: Send tasks, wait for results, start and control workflows and run the health reads from a program with no tokio runtime through the blocking client.
related: [sending-tasks, retrieving-results, ../concepts/workflows/workflow-api, ../configuration/app-config, ../guides/async-frameworks]
tags: [rust, blocking, Client, Attempt, BlockingTask, NoWaitApp]
---

# Blocking API

The module `perennial::blocking` gives the blocking forms of the client. A blocking method has the same arguments,
outcomes and reasons as its async twin; it runs the operation on the process runtime of the core, which drives the
connections of the client, and blocks the calling thread until the answer is ready.

## Send and Wait

```rust
use std::time::Duration;

use perennial::{AttemptStop, BlockingTask, BlockingTaskSpec, Config, Database, Definitions, Execution, NoError, Reason, SendOutcome, Task, WaitAnswer};

pub struct AddNumbers;

#[perennial::task]
impl Task for AddNumbers {
    const NAME: &'static str = "add_numbers";
    type Input = (i64, i64);
    type Output = i64;
    type Error = NoError;

    fn spec() -> perennial::TaskSpec<Self> {
        perennial::TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: perennial::Attempt, input: (i64, i64)) -> Result<i64, AttemptStop<NoError>> {
        Ok(input.0 + input.1)
    }
}

pub fn send_and_wait(database_url: &str) -> Result<(), String> {
    let definitions = Definitions::new().task::<AddNumbers>();
    let client = perennial::blocking::Client::create(definitions, Config::new(Database::new(database_url)))
        .map_err(|invalid| invalid.to_string())?;
    let run = match client.send(AddNumbers::call((2, 3))) {
        SendOutcome::Sent(sent) => sent.run,
        SendOutcome::NotSent(reason) => {
            client.close();
            return Err(format!("not sent: {}", reason.code()));
        }
        SendOutcome::MaybeSent(maybe) => {
            client.close();
            return Err(format!("not confirmed: {}", maybe.reason));
        }
    };
    match client.wait(&run, Duration::from_secs(30)) {
        Ok(WaitAnswer::Completed(sum)) => println!("sum = {sum}"),
        Ok(WaitAnswer::StillOpen(open)) => println!("still open: {}", open.state),
        Err(error) => println!("wait failed: {error}"),
    }
    client.close();
    Ok(())
}
```

- `perennial::blocking::Client::create(definitions, config)` takes the same arguments as `Client::create` and gives the same `Result<Client, InvalidConfig>`.
- `client.send(call)` gives `SendOutcome`; `client.start(call)`, `client.signal(..)` and the command calls give the same outcomes as the async calls.
- `client.wait(&run, max_wait)` gives `WaitAnswer` or `WaitError`.
- `client.serve()` runs the worker of a blocking client; `client.close()` closes its connections. There is no close on drop.
- A blocking task body implements `BlockingTask` and receives `perennial::blocking::Attempt`. `BlockingTaskSpec` is its spec type.

## On a Runtime Thread

A blocking call on a thread that a tokio runtime drives (an async task, or code inside `block_on`) would stall that
runtime. The call is a defect: it panics with `PerennialDefect` (subject `blocking <call>`) and runs nothing. Use the
async client there. A `spawn_blocking` thread is not driven as an async task thread, so the call works there even
though `tokio::runtime::Handle::try_current()` succeeds. The thread of a `#[perennial::task]` body for a `BlockingTask`
drives no async task. A send or a workflow start from that body goes through `attempt.app()`.

## Blocking Tasks

A `BlockingTask` has a plain `fn run(attempt: perennial::blocking::Attempt, input: Self::Input) -> Result<Self::Output, AttemptStop<Self::Error>>`.
Its impl must carry `#[perennial::task]`. The execution mode and timeout are arguments of `BlockingTaskSpec::new`:

```rust
use std::time::Duration;

use perennial::{AttemptStop, BlockingTask, BlockingTaskSpec, Execution, NoError, OnStopRequest};

pub struct ResizeImage;

#[perennial::task]
impl BlockingTask for ResizeImage {
    const NAME: &'static str = "resize_image";
    type Input = Vec<u8>;
    type Output = Vec<u8>;
    type Error = NoError;

    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(60))
            .cancel_grace(Duration::from_secs(5))
            .on_stop_request(OnStopRequest::KillAfterGrace)
    }

    fn run(_attempt: perennial::blocking::Attempt, input: Vec<u8>) -> Result<Vec<u8>, AttemptStop<NoError>> {
        Ok(input)
    }
}
```

A `BlockingTaskSpec` with `Execution::Shared` takes no `cancel_grace`: `check` refuses it
(`CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`). A shared blocking body runs on a thread seat of a shared child process.
See [Defining Tasks](/perennial/rust/tasks/defining-tasks/) for the execution modes, cancel grace and retry policy, and
[Defining Tasks](/perennial/rust/tasks/defining-tasks/#execution-modes-timeout-and-cancel-grace) for the bounds.
