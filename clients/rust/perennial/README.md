<p align="center">
  <img src="https://suleymanozkeskin.github.io/perennial/galloping-horsie.svg" alt="Perennial Logo" width="200" style="border-radius: 20px" />
</p>

# Perennial

**The Rust client of Perennial, a PostgreSQL-backed task queue and workflow engine.**

[**Documentation**](https://suleymanozkeskin.github.io/perennial/rust/) | [**crates.io**](https://crates.io/crates/perennial-engine) | [**GitHub**](https://github.com/suleymanozkeskin/perennial)

---

The crate runs on `perennial-core`, the engine of three clients: the Python package `perennial-engine`, this crate and the npm package `perennial-engine` run on one core, with one schema, one set of SQL functions, one worker parent and one scheduler. A database belongs to one client: there is no shared database between clients. The crate holds the typed API: tasks, sends and result reads, workflows, schedules, worker settings, monitoring reads and the command line runner.

- Task bodies never run in the worker process. The worker starts the app's own binary again as a child process. A worker has up to three groups of child processes: async seats (`Execution::Shared` with `Task`), thread seats (`Execution::Shared` with `BlockingTask`) and isolated child processes (`Execution::Isolated`).
- One binary is the producer, the worker, each child and the scheduler: `main` builds the app and hands the command line to `perennial::cli::run`, or calls `serve` itself.
- The core refuses a database that another client installed. It keeps its tables in the PostgreSQL schema `perennial`. It does not read the tables of a release before 0.10.0, and it does not change them.
- Supported PostgreSQL versions: 16 to 18. The install refuses an older server with `DATABASE_SERVER_VERSION_UNSUPPORTED` and writes nothing.

`perennial-engine`, `perennial-derive`, `perennial-core`, `perennial-core-derive`, the Python package and the npm package carry one version number.

## Quick Start

```bash
cargo add perennial-engine
cargo add serde --features derive
cargo add tokio --features rt-multi-thread,macros
```

Then pin the minor line in `Cargo.toml`: `perennial-engine = "~0.10.0"`. A minor release can break your code. See [Versions and Breaking Changes](https://suleymanozkeskin.github.io/perennial/operations/versions-and-breaking-changes/).

A task is a type with `#[perennial::task]` on `impl Task`. `Definitions` lists it. `Config` and `Client::create` make the app:

```rust
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Client, Config, Database, Definitions, Execution, InvalidConfig, NoError,
    SharedAsyncProcesses, SharedProcessSpec, Task, TaskSpec, Worker,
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

pub fn config(database_url: &str) -> Config {
    let processes = SharedAsyncProcesses::new(SharedProcessSpec {
        count: 1,
        seats_per_process: 16,
        max_drain_time: Duration::from_secs(30),
    });
    Config::new(Database::new(database_url)).worker(Worker::new("main-worker").shared_async(processes))
}

pub fn build_app(database_url: &str) -> Result<Client, InvalidConfig> {
    Client::create(definitions(), config(database_url))
}
```

`Client::create` does no I/O. The worker installs the schema when it starts, so start a worker before the first send.
Every call gives its outcome as a value. A send gives `Sent`, `NotSent` or `MaybeSent`. A wait gives a `WaitAnswer` or a `WaitError`:

```rust
use perennial::{Reason, SendOutcome, WaitAnswer, WaitError};

pub async fn greet_and_wait(app: &Client) -> String {
    let run = match app.send(Greet::call(Greeting { name: "Ada".to_owned() })).await {
        SendOutcome::Sent(sent) => sent.run,
        SendOutcome::NotSent(reason) => return format!("not sent: {}", reason.code()),
        SendOutcome::MaybeSent(maybe) => return format!("reply lost: repair with app.repeat ({})", maybe.reason),
    };
    match app.wait(&run, Duration::from_secs(10)).await {
        Ok(WaitAnswer::Completed(text)) => text,
        Ok(WaitAnswer::StillOpen(open)) => format!("still {}", open.state),
        Err(WaitError::NotCompleted(failure)) => format!("ended without a value: {}", failure.reason),
        Err(WaitError::NotRead(reason)) => format!("not read: {}", reason.code()),
    }
}
```

Call `greet_and_wait` from any program that builds this client. [Getting Started](https://suleymanozkeskin.github.io/perennial/rust/quick-start/getting-started/) has one binary that is the worker and the sender.

The worker is your own binary. `perennial::cli::run(client)` gives it the commands `worker`, `check` and `check --live`. It also serves the child processes of the worker. Call it from a plain `fn main` with the blocking client:

```rust
use std::process::ExitCode;

use perennial::WorkerExitCode;

fn main() -> ExitCode {
    let Ok(database_url) = std::env::var("DATABASE_URL") else {
        eprintln!("DATABASE_URL is not set");
        return ExitCode::from(WorkerExitCode::ConfigInvalid.number());
    };
    match perennial::blocking::Client::create(definitions(), config(&database_url)) {
        Ok(client) => perennial::cli::run(client),
        Err(invalid) => {
            eprintln!("invalid config: {:?}", invalid.problems);
            ExitCode::from(WorkerExitCode::ConfigInvalid.number())
        }
    }
}
```

```bash
cargo run -- worker   # the worker; it takes no flag
cargo run -- check    # checks the definitions without a database
cargo run -- check --live   # then checks the database and the deployment
```

`worker` exits 0 when it stopped. A refused start gives 1 (`ConfigInvalid`), 2 (`WorkerConfigMissing`), 3 (`DeploymentProblem`), 4 (`TransientError`) or 9 (`DeploymentProblemMayClear`: the cause can pass, so start the worker again). A worker that stopped itself after it lost its liveness gives 5 (`SelfStoppedByLiveness`). `check` exits 0 for no finding, 7 for findings only and 8 for a problem. `check --live` exits 4 when a transient fault stopped the live check, and 3 when the deployment refused it. A wrong command line exits 64.

## Cargo Features

No feature is on by default.

| Feature | Content |
| --- | --- |
| `tokio-postgres` | The `CallerConnection` adapter for a `tokio_postgres::Transaction`: a send or a rerun in the caller's transaction. |
| `sqlx` | The `CallerConnection` adapter for a `sqlx::Transaction<'_, Postgres>`. |

Minimum Rust version: 1.95.

## Documentation

- [Getting Started](https://suleymanozkeskin.github.io/perennial/rust/quick-start/getting-started/)
- [Defining Tasks](https://suleymanozkeskin.github.io/perennial/rust/tasks/defining-tasks/)
- [Sending Tasks](https://suleymanozkeskin.github.io/perennial/rust/tasks/sending-tasks/)
- [Workflow API](https://suleymanozkeskin.github.io/perennial/rust/concepts/workflows/workflow-api/)
- [Worker Setup](https://suleymanozkeskin.github.io/perennial/rust/workers/worker-setup/)
- [Schedule Config](https://suleymanozkeskin.github.io/perennial/rust/scheduling/schedule-config/)
- [Web UI Mount](https://suleymanozkeskin.github.io/perennial/rust/monitoring/web-ui-mount/)
- [Migrating to 0.10.0](https://suleymanozkeskin.github.io/perennial/migrations/migration-to-0-10-0/) from 0.9.0: a new database
- [Migrating to 0.9.0](https://suleymanozkeskin.github.io/perennial/migrations/migration-to-0-9-0/) from 0.8.2
- [Switching to 0.8.0](https://suleymanozkeskin.github.io/perennial/rust/migrations/switching-to-0-8-0/) from `0.1.0-alpha`

The changes of each release are in the [changelog](https://github.com/suleymanozkeskin/perennial/blob/main/CHANGELOG.md).

## License

MIT

## Record unions at check

The core check refuses a union of records whose members a decoder cannot tell apart (`RECORD_UNION_MEMBERS_OVERLAP`): one
JSON object fits two members and an untagged decoder takes the first. The Python and TypeScript clients send the shapes
of their record unions to the check. The Rust client cannot inspect serde types, so a Rust `#[serde(untagged)]` enum of
structs must keep its variants' required fields disjoint or add a required literal tag field with different values for
each variant (serde ignores unknown fields by default).
