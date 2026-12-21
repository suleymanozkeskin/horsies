---
name: horsies
description: Guidance for the horsies Rust client, a typed PostgreSQL task queue and durable workflow engine. Use when code has `use horsies::...`, `impl Task for`, `impl DurableFunction for`, `impl Graph for`, `#[horsies::task]`, `#[horsies::workflow]`, `#[derive(HorsiesError)]`, `Definitions`, `Client`, `TestRuntime`, `SendOutcome`, `WaitAnswer` or `AttemptStop`, or when the user works on horsies tasks, graphs, durable functions, workers, schedules, checks, tests or monitoring in Rust.
---

# horsies (Rust): quick reference

horsies is a task queue and a workflow engine on PostgreSQL. It has three parts that use one engine and one run model:

- Tasks: a typed definition that a worker runs, with retry, deadlines, queues and run limits.
- Graphs: a DAG of tasks and child workflows that a builder makes from the input of a run.
- Durable functions: code that calls steps, waits for signals and sleeps. A replay rebuilds its state from the record.

A task runs in one of three execution modes: an async seat, a thread seat, or an isolated child process.
Graphs and durable functions call each other in both directions.

All names import from the crate root: `use horsies::...`. The blocking forms are in `horsies::blocking`. Creating a client starts no connection.

| File | Open it for |
|---|---|
| `tasks.md` | Task definitions, execution modes, retry, queues, run limits, `send`, `wait`, lost replies, rerun, cancel, caller transactions |
| `workflows.md` | Graphs, durable functions, signals, steps, children, end hooks, versions, composition |
| `configs.md` | `Definitions`, `Client::create`, `Worker`, schedules, telemetry, value codec, how a worker starts, checks, the test runtime |
| `monitoring.md` | Reads, run lists, the event feed, queue and limit control, health, quarantine, the web UI |

## The model in six rules

1. Every call gives its outcome as a value. A call never panics. Only a defect of the program panics, with a `HorsiesDefect` payload.
   Do not wrap horsies calls in `catch_unwind`. Match the outcome.
2. A write has three facts: it happened (`Sent`, `Started`, `Signaled`, `Rerun`), it did not happen (`NotSent(reason)`, ...: nothing was written and nothing will be),
   or it may have happened (`MaybeSent(maybe)`, ...: the reply was lost). A `Maybe...` is repaired, never repeated blind.
   A write is one flat `#[must_use]` enum, not a `Result`: `?` cannot turn a lost reply into a failure.
3. A task body returns `Result<T, AttemptStop<E>>` and a durable body returns `Result<T, RunStop<E>>`. A declared error is an enum with `#[derive(HorsiesError)]`, and `.into()` makes the stop.
   A task with no declared error has `type Error = NoError`.
4. A reason says what to do next. `reason.code()` is a closed enum (`ReasonCode`). `reason.retry()` is a `RetryCondition` that says what must change before a second try works. Import the `Reason` trait.
5. The compiler checks that a body looks at every outcome: the outcome enums are `#[must_use]`. `#[horsies::task]` and `#[horsies::workflow]` deny `unused_must_use` on the body functions that they own. Set `unused_must_use = "deny"` and `unused_variables = "deny"` in `[lints.rust]`.
   `let _ = outcome;` is the one deliberate discard.
6. The same `Definitions` value builds the sender and the worker. `horsies::check(&definitions)` validates it with no database.

## A first program

```rust
use std::time::Duration;

use horsies::{Attempt, AttemptStop, Execution, NoError, Task, TaskSpec};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Greeting {
    pub name: String,
}

pub struct Greet;

#[horsies::task]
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
```

The sender and the worker share the registry:

```rust
use horsies::{Client, Config, Database, Definitions, InvalidConfig, SharedAsyncProcesses, SharedProcessSpec, Worker};

pub fn definitions() -> Definitions {
    Definitions::new().task::<Greet>()
}

pub fn build_app(database_url: &str) -> Result<Client, InvalidConfig> {
    let processes = SharedAsyncProcesses::new(SharedProcessSpec {
        count: 1,
        seats_per_process: 16,
        max_drain_time: Duration::from_secs(30),
    });
    let config = Config::new(Database::new(database_url)).worker(Worker::new("main-worker").shared_async(processes));
    Client::create(definitions(), config)
}
```

There is no command line tool. The worker is your own binary: its `main` builds the app and calls `serve`.
The worker starts the same binary again for each child process, so build the app first in `main`.

```rust
use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    let Ok(database_url) = std::env::var("DATABASE_URL") else {
        eprintln!("DATABASE_URL is not set");
        return ExitCode::from(2);
    };
    let app = match build_app(&database_url) {
        Ok(app) => app,
        Err(invalid) => {
            eprintln!("invalid config: {:?}", invalid.problems);
            return ExitCode::from(2);
        }
    };
    let served = app.serve().await;
    app.close().await;
    match served {
        Ok(stopped) => {
            println!("worker stopped: {}", stopped.cause);
            ExitCode::SUCCESS
        }
        Err(reason) => {
            eprintln!("worker not served: {reason:?}");
            ExitCode::from(1)
        }
    }
}
```

Send and wait from any process that has the app:

```rust
use horsies::{Reason, SendOutcome, WaitAnswer, WaitError};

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

Test it with no worker process. `TestRuntime::run` runs the engine in the test process on a real PostgreSQL test database:

```rust
use horsies::{TestRuntime, TestSettings};

pub async fn run_first_program(database_url: &str) -> Result<(), Box<dyn std::error::Error>> {
    TestRuntime::run(definitions(), TestSettings::new(database_url), async |rt| -> Result<(), Box<dyn std::error::Error>> {
        let run = match rt.app().send(Greet::call(Greeting { name: "Ada".to_owned() })).await {
            SendOutcome::Sent(sent) => sent.run,
            other => return Err(format!("expected Sent, got {other:?}").into()),
        };
        rt.run_until_idle(50).await?;
        let WaitAnswer::Completed(text) = rt.app().wait(&run, Duration::from_secs(1)).await? else {
            return Err("the run is still open".into());
        };
        assert_eq!(text, "hello Ada");
        Ok(())
    })
    .await
}
```

## Vocabulary

| Word | Meaning |
|---|---|
| `Sent`, `Started`, `Signaled`, `Rerun`, `Applied`, `Created`, `Fired` | The call worked. |
| `NotSent`, `NotStarted`, `NotSignaled`, `NotRerun`, `NotApplied`, `NotCreated`, `NotFired` | The call did not work. The payload is the reason set of the call. |
| `MaybeSent`, `MaybeStarted`, `MaybeSignaled`, `MaybeRerun`, `MaybeApplied` | The call may have worked. Repair it. |
| `WaitAnswer::Completed(value)` | A run ended with a value. |
| `WaitError::Failed(error)`, `StepError::Failed(error)` | A run or step ended with that declared error. It comes as itself. |
| `NotCompleted { reason }` | A run or step ended with no value and no declared error: `SystemFailure`, `Cancelled`, `DeadlinePassed`, `NodeSkipped`, `EndJoinNotMet`. |
| `WaitAnswer::StillOpen(open)` | `max_wait` passed, the run is open. |
| `KeyConflict(conflict)` | A keyed call named a run of another request. |
| `Err(reason)` of a read or a wait | The call gave no answer (`WaitError::NotRead`, or the reason set of the read). |

Reasons are `InvalidCall` (change the call), `DeployError` (change the deployment), `TransientError` (try later) and the named reasons of one call (`RunLimitFull`, `RunAlreadyEnded`, ...).
A reason set is one closed enum for each call. A `match` on it has no wildcard, so a new variant fails the build.

## Rust facts

- Crate `horsies`, minimum Rust 1.95. Cargo features: `tokio-postgres` and `sqlx` give the `CallerConnection` adapters of caller transactions. No feature is on by default.
- A definition is a type with a trait impl: `Task` (an `async fn` body), `BlockingTask` (an `fn` body), `DatabaseStepTask`, `DurableFunction`, `BlockingDurableFunction` and `Graph`.
  `#[horsies::task]` is required on `impl Task` and `impl BlockingTask`; it denies `unused_must_use` on the body `run`.
  `#[horsies::workflow]` is required on `impl DurableFunction`, `impl BlockingDurableFunction` and `impl Graph`; it denies `unused_must_use` on the body and scans it at compile time.
- Input, output, payload and reply types need `Serialize + DeserializeOwned + Send + Sync + 'static`. They are stored as JSON.
- Units: `std::time::Duration`, `chrono::DateTime<Utc>` (`horsies::Timestamp`) and `chrono_tz::Tz`.
- No outcome or reason enum is `#[non_exhaustive]`. `Box<dyn Error>` and `anyhow` take a reason, but not a `Maybe...`.
- Build with `panic = "unwind"` (the default). `panic = "abort"` is a check problem.

```toml
[dependencies]
horsies = { version = "0.9", features = ["tokio-postgres"] }
tokio = { version = "1", features = ["rt-multi-thread", "macros"] }
serde = { version = "1", features = ["derive"] }

[lints.rust]
unused_must_use = "deny"
unused_variables = "deny"
```

## Rules for code that you write

- Give each task one job and a typed input. Pass an outside system `attempt.operation_key()` as its idempotency key: it is the same in every attempt.
- Write a declared error variant for every failure that the caller must branch on. Return it with `.into()`. Do not panic for it.
- Use `app.send_keyed(call, Once::keep(..))` when a caller can repeat a request. The key makes the second call return the first run.
- Never call `send` again after a `MaybeSent`. Call `app.repeat(maybe)`.
- Use a durable function for control flow that depends on results, signals or time. Put every side effect in a task. The body reads no clock, randomness or network.
- Use a graph for a shape that the input decides. Make every node id unique. Give check inputs that cover the empty case and a large case.
- Test failure paths on `TestRuntime` before the happy path: a crash with `crash_at`, a lost worker, a lost reply, a retry after `clock().advance`.
- Run `horsies::check(&definitions)` as a test in CI, and `app.ops().check_live()` before a deploy.

## Deployment facts

- Use a dedicated PostgreSQL instance for the horsies database. Ownership, ends and workflow transitions are transactional state changes in it.
- A failover under asynchronous replication can lose committed sends, claims, ends and workflow progress, so a task body can run again. Use synchronous replication, or make each effect outside horsies idempotent. The live check reports `SYNCHRONOUS_REPLICATION_OFF`.
- A stored value is read strictly. Add a field with a default. Never rename a stored field, a task name, a signal name or a declared error code.
- A transaction pooler is not usable for listeners. Give `Database::pooler_session_url(..)` a direct session URL.
- The docs site has the full reference and `llms.txt`.
