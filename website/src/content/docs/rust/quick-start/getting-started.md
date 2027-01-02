---
title: Getting Started
summary: Add the Perennial crate, define a task with impl Task and #[perennial::task], build the client in your binary, run a worker and send the task.
related: [../tasks/defining-tasks, ../configuration/app-config, ../workers/worker-setup, ../tasks/sending-tasks, ../tasks/retrieving-results]
tags: [rust, quick start, install, first task, worker]
---

# Getting Started

A Rust app is one binary. Its `main` builds the `Client` from its `Definitions` and `Config`, and calls `serve()` to
run the worker. The task body, the sender and the worker all use the same `Definitions`.

## Prerequisites

- Rust 1.95 or later.
- A PostgreSQL 16 to 18 database for the app. Older servers are refused with `DATABASE_SERVER_VERSION_UNSUPPORTED`. A database belongs to one client: the core refuses a database that another client family installed (Python or TypeScript).

Start a PostgreSQL 18 server with a database `perennial` in Docker:

```bash
docker run -d --name perennial-pg -p 5432:5432 \
  -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=perennial postgres:18
```

On a PostgreSQL server that runs already, `createdb perennial` makes the database. An existing database works too: the role of the URL needs the right `CREATE` on it. See [Rights of the Database Role](/perennial/configuration/database-tls-and-rights/#rights-of-the-database-role).

## Add the Crate

```bash
cargo new perennial-start
cd perennial-start
cargo add perennial-engine@0.10
cargo add tokio --features rt-multi-thread,macros
cargo add serde --features derive
```

The crate is `perennial-engine`, and your code imports it as `perennial`. The range `0.10` takes each patch release of 0.10 and no other minor release. A minor release can break your code. See [Versions and Breaking Changes](/perennial/operations/versions-and-breaking-changes/).

A schedule takes a `chrono_tz::Tz` zone, which Perennial does not re-export. Run `cargo add chrono-tz` in an app that defines schedules.

Cargo features `tokio-postgres` and `sqlx` give the `CallerConnection` adapters of caller transactions: a send that commits in a transaction of your own database code. This page needs neither. No feature is on by default. See [Overview](/perennial/rust/).

## Write the App

```rust
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Client, Config, Database, Definitions, Execution, NoError, Reason, SendOutcome,
    SharedAsyncProcesses, SharedProcessSpec, Task, TaskSpec, WaitAnswer, WaitError, Worker,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Greeting {
    pub name: String,
}

pub struct Greet;

#[perennial::task]
impl Task for Greet {
    const NAME: &'static str = "greet";
    type Input = Greeting;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(10))
    }

    async fn run(_attempt: Attempt, input: Greeting) -> Result<String, AttemptStop<NoError>> {
        Ok(format!("hello {}", input.name))
    }
}

pub fn definitions() -> Definitions {
    Definitions::new().task::<Greet>()
}

pub fn build_app(database_url: &str) -> Result<Client, perennial::InvalidConfig> {
    let processes = SharedAsyncProcesses::new(SharedProcessSpec {
        count: 1,
        seats_per_process: 16,
        max_drain_time: Duration::from_secs(30),
    });
    let config = Config::new(Database::new(database_url))
        .worker(Worker::new("main-worker").shared_async(processes));
    Client::create(definitions(), config)
}

pub async fn send_greeting(app: &Client) -> Result<String, String> {
    let run = match app.send(Greet::call(Greeting { name: "world".to_owned() })).await {
        SendOutcome::Sent(sent) => sent.run,
        SendOutcome::NotSent(reason) => return Err(format!("not sent: {}", reason.code())),
        SendOutcome::MaybeSent(maybe) => return Err(format!("reply lost, repair with app.repeat: {}", maybe.reason)),
    };
    match app.wait(&run, Duration::from_secs(30)).await {
        Ok(WaitAnswer::Completed(greeting)) => Ok(greeting),
        Ok(WaitAnswer::StillOpen(open)) => Err(format!("still open: {}", open.state)),
        Err(WaitError::Failed(_)) => Err("greet failed".to_owned()),
        Err(WaitError::NotCompleted(failure)) => Err(format!("greet ended without a value: {}", failure.reason)),
        Err(WaitError::NotRead(reason)) => Err(format!("wait failed: {}", reason.code())),
    }
}
```

## Run the Worker and Send the Task

One `main` runs both. With the argument `send` it sends one task and prints the result. With no argument it is the worker and calls `app.serve().await`:

```rust
use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    let Ok(database_url) = std::env::var("DATABASE_URL") else {
        eprintln!("DATABASE_URL is not set");
        return ExitCode::from(perennial::WorkerExitCode::ConfigInvalid.number());
    };
    let app = match build_app(&database_url) {
        Ok(app) => app,
        Err(invalid) => {
            eprintln!("invalid config: {:?}", invalid.problems);
            return ExitCode::from(perennial::WorkerExitCode::ConfigInvalid.number());
        }
    };
    if std::env::args().nth(1).as_deref() == Some("send") {
        let answer = send_greeting(&app).await;
        app.close().await;
        return match answer {
            Ok(greeting) => {
                println!("{greeting}");
                ExitCode::SUCCESS
            }
            Err(cause) => {
                eprintln!("{cause}");
                ExitCode::FAILURE
            }
        };
    }
    let served = app.serve().await;
    app.close().await;
    match served {
        Ok(stopped) => {
            println!("worker stopped: {}", stopped.cause);
            ExitCode::SUCCESS
        }
        Err(reason) => {
            eprintln!("worker not served: {reason:?}");
            ExitCode::from(perennial::WorkerExitCode::of_serve_reason(&reason).number())
        }
    }
}
```

Start the worker first, because it installs the schema in the database:

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/perennial
cargo run
```

Then send one task from a second terminal:

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/perennial
cargo run -- send
```

The worker writes INFO lines to stderr. When its child processes run, it writes a line of the logger `perennial.worker` with the message `worker child processes ready: 1/1`. Then send the task. Another line of the start names the stop time of the worker (`worker boot: a graceful stop takes at most ... s`): a process supervisor must give the worker at least that time. See [Deploy Checklist](/perennial/operations/deploy-checklist/).

The second program prints `hello world`. Stop the worker with Ctrl+C: it drains and prints `worker stopped`.

- `#[perennial::task]` is required on `impl Task` and `impl BlockingTask`. It denies `unused_must_use` on the body `run`, so a dropped outcome fails to compile. An impl without it fails with E0046 and names the hidden item `TASK_ATTRIBUTE`; that error means the attribute is missing. See [Defining Tasks](/perennial/rust/tasks/defining-tasks/).
- `Client::create` does no I/O. It checks the settings and the definitions and returns `Ok(client)` or `Err(InvalidConfig)` with every problem at once. The client connects at its first operation. See [App Config](/perennial/rust/configuration/app-config/).
- The worker has one shared async child process with 16 seats. A task of `Execution::Shared` with `impl Task` runs in an async seat of that process. See [Worker Setup](/perennial/rust/workers/worker-setup/).
- A send before the start of a worker is refused and writes nothing. [Health Reads](/perennial/rust/monitoring/health-reads/) names the codes, and the read `app.ops().health()` that shows when a worker is ready for sends.
- `app.send(Greet::call(input))` does not wait for the result; it answers `SendOutcome`. `app.wait(&run, max_wait)` waits for the end and answers `WaitAnswer` or `WaitError`. See [Sending Tasks](/perennial/rust/tasks/sending-tasks/) and [Retrieving Results](/perennial/rust/tasks/retrieving-results/).
- A task body runs in a child process. The worker starts this binary again with child arguments, and `app.serve()` runs the child. Everything in `main` before that call runs in the worker and in every child: see [Worker Setup](/perennial/rust/workers/worker-setup/). `perennial::check(&definitions())` checks the app without a database.

## Next Steps

| Topic | Page |
|-------|------|
| The next page of this Quick Start: settings of the client and the worker | [Configuring Perennial](/perennial/rust/quick-start/01-configuring-perennial/) |
| See your runs in a browser | [Web UI Mount](/perennial/rust/monitoring/web-ui-mount/) |
| The settings to check before production | [Deploy Checklist](/perennial/operations/deploy-checklist/) |
| Task definitions, execution modes, timeout, cancel grace, retries | [Defining Tasks](/perennial/rust/tasks/defining-tasks/) |
| Errors of a task and their codes | [Task Errors](/perennial/rust/tasks/errors/) |
| Sending and waiting | [Sending Tasks](/perennial/rust/tasks/sending-tasks/) and [Retrieving Results](/perennial/rust/tasks/retrieving-results/) |
| App config and definitions | [App Config](/perennial/rust/configuration/app-config/) |
| Workflows | [Workflow API](/perennial/rust/concepts/workflows/workflow-api/) |
| Schedules | [Schedule Config](/perennial/rust/scheduling/schedule-config/) |
| A program with no tokio runtime | [Blocking API](/perennial/rust/tasks/blocking-api/) |
| Tests of task bodies | [Testing](/perennial/rust/operations/testing/) |
