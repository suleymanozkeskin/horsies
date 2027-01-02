---
name: perennial
description: Guidance for the Perennial Rust client, a typed PostgreSQL task queue and durable workflow engine. Use when code has `use perennial::...`, `impl Task for`, `impl DurableFunction for`, `impl Graph for`, `#[perennial::task]`, `#[perennial::workflow]`, `#[derive(PerennialError)]`, `Definitions`, `Client`, `TestRuntime`, `SendOutcome`, `WaitAnswer` or `AttemptStop`, or when the user works on Perennial tasks, graphs, durable functions, workers, schedules, checks, tests or monitoring in Rust.
---

# Perennial (Rust): quick reference

Perennial is a task queue and a workflow engine on PostgreSQL. It has three parts that use one engine and one run model:

- Tasks: a typed definition that a worker runs, with retry, deadlines, queues and run limits.
- Graphs: a DAG of tasks and child workflows that a builder makes from the input of a run.
- Durable functions: code that calls steps, waits for signals and sleeps. A replay rebuilds its state from the record.

A task runs in one of three execution modes: an async seat, a thread seat, or an isolated child process.
Graphs and durable functions call each other in both directions.

All names import from the crate root: `use perennial::...`. The blocking forms are in `perennial::blocking`. Creating a client starts no connection.

| File | Open it for |
|---|---|
| `tasks.md` | Task definitions, execution modes, retry, queues, run limits, `send`, `wait`, lost replies, rerun, cancel, caller transactions |
| `workflows.md` | Graphs, durable functions, signals, steps, children, end hooks, versions, composition |
| `configs.md` | `Definitions`, `Client::create`, `Worker`, schedules, telemetry, value codec, how a worker starts, checks, the test runtime |
| `monitoring.md` | Reads, run lists, the event feed, queue and limit control, health, quarantine, the web UI |

## The model in six rules

1. Every call gives its outcome as a value. A call never panics. Only a defect of the program panics, with a `PerennialDefect` payload.
   Do not wrap Perennial calls in `catch_unwind`. Match the outcome.
2. A write has three facts: it happened (`Sent`, `Started`, `Signaled`, `Rerun`), it did not happen (`NotSent(reason)`, ...: nothing was written and nothing will be),
   or it may have happened (`MaybeSent(maybe)`, ...: the reply was lost). A `Maybe...` is repaired, never repeated blind.
   A write is one flat `#[must_use]` enum, not a `Result`: `?` cannot turn a lost reply into a failure.
3. A task body returns `Result<T, AttemptStop<E>>` and a durable body returns `Result<T, RunStop<E>>`. A declared error is an enum with `#[derive(PerennialError)]`, and `.into()` makes the stop.
   A task with no declared error has `type Error = NoError`.
4. A reason says what to do next. `reason.code()` is a closed enum (`ReasonCode`). `reason.retry()` is a `RetryCondition` that says what must change before a second try works. Import the `Reason` trait.
5. The compiler checks that a body looks at every outcome: the outcome enums are `#[must_use]`. `#[perennial::task]` and `#[perennial::workflow]` deny `unused_must_use` on the body functions that they own. Set `unused_must_use = "deny"` and `unused_variables = "deny"` in `[lints.rust]`.
   `let _ = outcome;` is the one deliberate discard.
6. The same `Definitions` value builds the sender and the worker. `perennial::check(&definitions)` validates it with no database.

## A first program

```rust
use std::time::Duration;

use perennial::{Attempt, AttemptStop, Execution, NoError, Task, TaskSpec};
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
```

The sender and the worker share the registry:

```rust
use perennial::{Client, Config, Database, Definitions, InvalidConfig, SharedAsyncProcesses, SharedProcessSpec, Worker};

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

`Client::create` does no I/O. It gives `Ok(client)`, or `Err(InvalidConfig)` with every problem at once.
A worker installs the schema and registers the definitions when it starts. Its database role needs `CREATE` on the database, and every worker uses that same role. Start a worker with the same `Definitions` before the first send. A send before that gives `NotSent` with a `DeployError`: `DATABASE_SCHEMA_OBJECT_MISSING`, `TASK_NOT_REGISTERED` or `RETENTION_CLASS_NOT_REGISTERED`. A send while the first worker still makes its id ranges gives a `TransientError` with `ID_RANGE_NOT_OPEN`: repeat it later.
0.10.0 needs a new database. A worker or an app refuses a database that 0.9.0 installed (`DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH`), and nothing changes in it.
The app is ready for sends when `app.ops().health()` has the worker with its snapshot (`WorkerEntry::Reported`) and its check `FutureIdRanges` passes. Before a worker has registered its definitions, that check passes too, with 0 classes.

A Rust program is its own binary. Its `main` builds the app and starts it.
A worker runs task bodies in child processes. A child process is the same binary, started again with child arguments.
Each child runs `main` again, up to `serve` or `perennial::cli::run`, and never comes back from there: everything before that call runs in the worker and in every child. See "Worker and execution modes" in `configs.md`.
Two forms of `main` exist.

Form 1: the command line. `perennial::cli::create_and_run(definitions, config)` creates the blocking client, reads the command line of the binary and gives the exit code. It also serves the worker children: it hands a child process to the child host before it reads the command line.
Call it from a plain `fn main`. It closes the client before it returns. A refused `Client::create` is an answer of the command: it prints the problems, `check` exits 8 and `worker` exits 1.
A program that registers a notice handler creates the blocking client itself and calls `perennial::cli::run(client)`.

```rust
use std::process::ExitCode;

use perennial::WorkerExitCode;

fn main() -> ExitCode {
    let Ok(database_url) = std::env::var("DATABASE_URL") else {
        eprintln!("DATABASE_URL is not set");
        return ExitCode::from(WorkerExitCode::ConfigInvalid.number());
    };
    perennial::cli::create_and_run(definitions(), config(&database_url))
}
```

| Command | Does |
|---|---|
| `worker` | Serves until a stop signal or a drain request. The config needs a `Worker`. It takes no flag except `--help`. |
| `check` | The static check, with no database. |
| `check --live` | The static check, then the live check against the database. |
| `--help` | The usage, exit 0. Also after `worker` and `check`. |
| `--version` | The version, exit 0. Any other command line gives the usage and exit 64. |

Exit codes of `worker` (`WorkerExitCode`, and `.number()` gives the number): 0 `Stopped`, 1 `ConfigInvalid`, 2 `WorkerConfigMissing`, 3 `DeploymentProblem`, 4 `TransientError`, 5 `SelfStoppedByLiveness`, 9 `DeploymentProblemMayClear`,
6 `ModuleImportFailed` (no Rust command gives it), 64 `UsageInvalid`, 70 `WorkerDefect` (a panic of `serve`, a defect, ended the worker; `WORKER_DEFECT: <cause>` on stderr).
Exit codes of `check`: 0 nothing listed, 7 findings only, 8 a problem, 64 usage, 70 a panic stopped the check. `check --live` adds 4 when a transient fault stopped the live check, 3 when the deployment refused it, and 9 when the cause of the refusal can pass. Start a worker again after 4, 5, 9 and 70 (a defect ended the worker; when it ends the same way again, a restart does not repair it: read the log), and after a crash. A CI gate must fail on every code except 0.
Each problem prints its code, its place in the code (`-->`) and a suggested fix (`= fix:`).

Form 2: your own `main` calls `serve`. Use it when the program needs an async `main`.
`WorkerExitCode::of_serve_reason(&reason)` maps a refused `serve` to its exit code.

```rust
use std::process::ExitCode;

use perennial::WorkerExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    let Ok(database_url) = std::env::var("DATABASE_URL") else {
        eprintln!("DATABASE_URL is not set");
        return ExitCode::from(WorkerExitCode::ConfigInvalid.number());
    };
    let app = match build_app(&database_url) {
        Ok(app) => app,
        Err(invalid) => {
            eprintln!("invalid config: {:?}", invalid.problems);
            return ExitCode::from(WorkerExitCode::ConfigInvalid.number());
        }
    };
    let served = app.serve().await;
    app.close().await;
    match served {
        Ok(stopped) => {
            println!("worker stopped: {}", stopped.cause);
            ExitCode::from(WorkerExitCode::Stopped.number())
        }
        Err(reason) => {
            eprintln!("worker not served: {reason:?}");
            ExitCode::from(WorkerExitCode::of_serve_reason(&reason).number())
        }
    }
}
```

Send and wait from any process that has the app:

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

Test it with no worker process. `TestRuntime::run` runs the engine in the test process on a real PostgreSQL test database:

```rust
use perennial::{TestRuntime, TestSettings};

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
| `Sent`, `Started`, `Signaled`, `Rerun`, `Applied`, `ScheduleCreated`, `Fired` | The call worked. |
| `NotSent`, `NotStarted`, `NotSignaled`, `NotRerun`, `NotApplied`, `ScheduleNotCreated`, `NotFired` | The call did not work. The payload is the reason set of the call. |
| `MaybeSent`, `MaybeStarted`, `MaybeSignaled`, `MaybeRerun`, `MaybeKeyed...` (with a key), `MaybeApplied` | The call may have worked. `maybe.reason.retry()` says the repair. `app.repeat` does not take `MaybeApplied`: make the same command again. |
| `WaitAnswer::Completed(value)` | A run ended with a value. |
| `WaitError::Failed(error)`, `StepError::Failed(error)` | A run or step ended with that declared error. It comes as itself. |
| `NotCompleted { reason, .. }` | A run or step ended with no value and no declared error: `BuiltInFailure`, `FailedOutcomeReturned` (a body returned a failed outcome), `Cancelled`, `DeadlinePassed`, `NodeSkipped`, `EndJoinNotMet` or `ChildStepKeptRunning`. `NotCompleted` is `#[non_exhaustive]`: a pattern on it ends with `..`. |
| `WaitAnswer::StillOpen(open)` | `max_wait` passed, the run is open. |
| `AlreadySent(already)`, `AlreadyStarted(already)`, `AlreadyRerun(already)` | A keyed call named the run of an earlier, equal call: `already.run`. This call wrote nothing. |
| `KeyConflict(conflict)` | A keyed call named a run of another request. |
| `Err(reason)` of a read or a wait | The call gave no answer (`WaitError::NotRead`, or the reason set of the read). |

Reasons are `InvalidCall` (change the call), `DeployError` (change the deployment), `TransientError` (try later) and the named reasons of one call (`RunLimitFull`, `RunAlreadyEnded`, ...).
A reason set is one closed enum for each call. A `match` on it has no wildcard, so a new variant fails the build.

The types of one call have names by one rule: `[place][Keyed][Batch][target]Verb`, and then `Outcome`, `Reason` or `Answer`. `SendReason` holds the reasons of `app.send`, `KeyedBatchSendReason` those of `app.send_batch_keyed`. The place says where the call is made: `Tx` (in your transaction), `Outbox`, `Held`, `NoWait`, `Recorded` (in a durable body) or `Repeat`; no place is the app. So `start_keyed` gives a `KeyedStartOutcome`, and `signal_or_start` a `SignalOrStartOutcome`. `TxKeyedSendReason` holds the reasons of `tx.after_commit().send_keyed`. The codes of one reason have the same name with `Transient`, `Deploy` or `Invalid` (`SendDeploy`). These exact sets are in `perennial::sets` and not in the root. The outcome and answer enums (`SendOutcome`, `WaitAnswer`) stay in the root, because you match their variants.

A write that can lose its reply returns a flat outcome enum (`Sent`, `NotSent` or `MaybeSent`), never a `Result`, so `?` cannot treat an unknown outcome as a failure. A call with a certain answer that can fail (a step, a read, `app.wait`, a call in your transaction, `create`, `check`) returns a `Result`. `ctx.wait` returns an enum of its own. A task body returns `Result<T, AttemptStop<E>>`, and a durable body returns `Result<T, RunStop<E>>`. A declared error of the body goes through `E` (the variant `Failed`). In a durable body, `NotCompleted`, `NewSegment` and the error of a step or a child convert into `RunStop`, with `?` or `.into()`, when the step declares no error or the error type of the run. The error of a step that declares another error type has no conversion: match it, and decide what it means for the run.

Make a call from the definition type (`app.send(Greet::call(input))`), and list the same type in `Definitions` (`.task::<Greet>()`): it is the definition and the body in one. The sender and the worker use the same `Definitions`. The stored values are `serde` types: their `Serialize` and `Deserialize` are the schema.

## Rust facts

- Package `perennial-engine`, in code `perennial`, minimum Rust 1.95. The attribute macros are in `perennial-derive`, which it re-exports. Cargo features: `tokio-postgres` and `sqlx` give the `CallerConnection` adapters of caller transactions. No feature is on by default.
- A definition is a type with a trait impl: `Task` (an `async fn` body), `BlockingTask` (an `fn` body), `DatabaseStepTask`, `DurableFunction`, `BlockingDurableFunction` and `Graph`.
  `#[perennial::task]` is required on `impl Task` and `impl BlockingTask`; it denies `unused_must_use` on the body `run`.
  `#[perennial::workflow]` is required on `impl DurableFunction`, `impl BlockingDurableFunction` and `impl Graph`; it denies `unused_must_use` on the body and scans it at compile time.
  A file that calls a constructor imports its trait: `Task` or `BlockingTask` (`call`, `node_call`, `step_call`, `ref_of`, `definition`), `DatabaseStepTask` or `BlockingDatabaseStepTask` (`call`, `definition`), `DurableFunction` or `BlockingDurableFunction` (`call`, `child_call`, `ref_of`, `definition`), and `Graph` (`call`, `child_call`, `ref_of`, `definition`).
- `CallerConnection` (async in `perennial`, blocking in `perennial::blocking`) has two methods: `execute(&mut self, statement: &str, params: &[&str])` returning `Result<u64, CallerStatementError>`, and `query(&mut self, statement: &str, params: &[&str])` returning `Result<Vec<Vec<Option<String>>>, CallerStatementError>`.
- `WebUiRequest` has public fields `method: String`, `path: String`, `headers: Vec<(String, String)>`, `body: Vec<u8>` and `base_path: String` (and `WebUiRequest::get(path)`). `WebUiResponse` has public fields `status: u16`, `headers: Vec<(String, String)>` and `body: Vec<u8>`.
- `Client::close(&self) -> CloseOutcome` (and `blocking::Client::close(&self) -> CloseOutcome`) takes `&self`, so a client held by reference can close.
- Input, output, payload and reply types need `Serialize + DeserializeOwned + Send + Sync + 'static`. They are stored as JSON.
- Units: `std::time::Duration`, `chrono::DateTime<Utc>` (`perennial::Timestamp`) and `chrono_tz::Tz`.
- No public enum is `#[non_exhaustive]`: a `match` with no `_` arm names each new variant at compile time. A new variant comes in a minor release with a migration note. Nearly every result struct is `#[non_exhaustive]`: a pattern on its fields ends with `..`, and a program cannot build one.
  `Box<dyn Error>` and `anyhow` take a reason, but not a `Maybe...`.
- Build with `panic = "unwind"` (the default). In a build that does not unwind (`panic = "abort"`), `Client::create` and the `check` command refuse the program with `PANIC_STRATEGY_IS_ABORT`, and each blocking durable function with `BLOCKING_DURABLE_BODY_NEEDS_PANIC_UNWIND`. A test build always unwinds, so a check in a `#[test]` does not report these two codes.

### Outcome types, reason sets and repair rules

<!-- generated: rust-names-table (clients/rust/scripts/gen_skill_table.py) -->

Receivers: `app.*` = `Client`, `no_wait_app.*` = `attempt.app()` (`NoWaitApp`), `schedules.*` = `app.schedules()`, `queues.*` = `app.queues()`, `tasks.*` = `app.tasks()`, `limits.*` = `app.limits()`, `feed.*` = `app.feed()`, `ops.*` = `app.ops()`.

| Call | Outcome enum | Reason set | Maybe type and reason | Repair |
| --- | --- | --- | --- | --- |
| `app.send` | `SendOutcome` | `SendReason` | `MaybeSent` (`LostReply`) | `app.repeat` |
| `no_wait_app.send` | `SendOutcome` | `NoWaitSendReason` | `MaybeSent` (`LostReply`) | `attempt.app().repeat` |
| `app.send_keyed` | `KeyedSendOutcome` | `KeyedSendReason` | `MaybeKeyedSent` (`LostReply<RepairBySameCall>`) | same call again, or `app.repeat` |
| `no_wait_app.send_keyed` | `KeyedSendOutcome` | `NoWaitKeyedSendReason` | `MaybeKeyedSent` (`LostReply<RepairBySameCall>`) | same call again, or `attempt.app().repeat` |
| `app.send_batch` | `BatchSendOutcome` | `BatchSendReason` | `MaybeBatchSent` (`LostReply`) | `app.repeat` |
| `no_wait_app.send_batch` | `BatchSendOutcome` | `NoWaitBatchSendReason` | `MaybeBatchSent` (`LostReply`) | `attempt.app().repeat` |
| `app.send_batch_keyed` | `KeyedBatchSendOutcome` | `KeyedBatchSendReason` | `MaybeKeyedBatchSent` (`LostReply<RepairBySameCall>`) | same call again, or `app.repeat` |
| `no_wait_app.send_batch_keyed` | `KeyedBatchSendOutcome` | `NoWaitKeyedBatchSendReason` | `MaybeKeyedBatchSent` (`LostReply<RepairBySameCall>`) | same call again, or `attempt.app().repeat` |
| `app.start` | `StartOutcome` | `StartReason` | `MaybeStarted` (`LostReply`) | `app.repeat` |
| `no_wait_app.start` | `StartOutcome` | `NoWaitStartReason` | `MaybeStarted` (`LostReply`) | `attempt.app().repeat` |
| `app.start_keyed` | `KeyedStartOutcome` | `KeyedStartReason` | `MaybeKeyedStarted` (`LostReply<RepairBySameCall>`) | same call again, or `app.repeat` |
| `no_wait_app.start_keyed` | `KeyedStartOutcome` | `NoWaitKeyedStartReason` | `MaybeKeyedStarted` (`LostReply<RepairBySameCall>`) | same call again, or `attempt.app().repeat` |
| `app.start_batch` | `BatchStartOutcome` | `BatchStartReason` | `MaybeBatchStarted` (`LostReply`) | `app.repeat` |
| `no_wait_app.start_batch` | `BatchStartOutcome` | `NoWaitBatchStartReason` | `MaybeBatchStarted` (`LostReply`) | `attempt.app().repeat` |
| `app.start_batch_keyed` | `KeyedBatchStartOutcome` | `KeyedBatchStartReason` | `MaybeKeyedBatchStarted` (`LostReply<RepairBySameCall>`) | same call again, or `app.repeat` |
| `no_wait_app.start_batch_keyed` | `KeyedBatchStartOutcome` | `NoWaitKeyedBatchStartReason` | `MaybeKeyedBatchStarted` (`LostReply<RepairBySameCall>`) | same call again, or `attempt.app().repeat` |
| `app.signal` | `SignalOutcome` / `KeyedSignalOutcome` | `SignalReason` | `MaybeSignaled` (`LostReply`) / `MaybeKeyedSignaled` (`LostReply<RepairBySameCall>`) | no dedup key: `app.repeat`; dedup key: same call again, or `app.repeat` |
| `no_wait_app.signal` | `SignalOutcome` / `KeyedSignalOutcome` | `NoWaitSignalReason` | `MaybeSignaled` (`LostReply`) / `MaybeKeyedSignaled` (`LostReply<RepairBySameCall>`) | no dedup key: `attempt.app().repeat`; dedup key: same call again, or `attempt.app().repeat` |
| `app.signal_or_start` | `SignalOrStartOutcome` | `SignalOrStartReason` | `MaybeSignaledOrStarted` (`LostReply` / `LostReply<RepairBySameCall>`) | no dedup key: `app.repeat`; dedup key: same call again only |
| `no_wait_app.signal_or_start` | `SignalOrStartOutcome` | `NoWaitSignalOrStartReason` | `MaybeSignaledOrStarted` (`LostReply` / `LostReply<RepairBySameCall>`) | no dedup key: `attempt.app().repeat`; dedup key: same call again only |
| `app.rerun.task` | `RerunOutcome` | `TaskRerunReason` | `MaybeRerun` (`LostReply`) | `app.repeat` |
| `app.rerun.workflow` | `RerunOutcome` | `WorkflowRerunReason` | `MaybeRerun` (`LostReply`) | `app.repeat` |
| `app.rerun_keyed.task` | `KeyedRerunOutcome` | `KeyedTaskRerunReason` | `MaybeKeyedRerun` (`LostReply<RepairBySameCall>`) | same call again, or `app.repeat` |
| `app.rerun_keyed.workflow` | `KeyedRerunOutcome` | `KeyedWorkflowRerunReason` | `MaybeKeyedRerun` (`LostReply<RepairBySameCall>`) | same call again, or `app.repeat` |
| `app.repeat.send` | `SendOutcome` | `RepeatSendReason` | `MaybeSent` (`MaybeReason`) | on `LostReply`, repeat original `Maybe` via `app.repeat`; on `OutcomeUnknowable`, cannot repeat |
| `app.repeat.keyed_send` | `KeyedSendOutcome` | `RepeatKeyedSendReason` | `MaybeKeyedSent` (`MaybeKeyedReason`) | on `LostReply`, repeat original `Maybe` via `app.repeat` or call again; on `OutcomeUnknowable`, cannot repeat |
| `no_wait_app.repeat.send` | `SendOutcome` | `NoWaitRepeatSendReason` | `MaybeSent` (`MaybeReason`) | on `LostReply`, repeat original `Maybe` via `attempt.app().repeat`; on `OutcomeUnknowable`, cannot repeat |
| `no_wait_app.repeat.keyed_send` | `KeyedSendOutcome` | `NoWaitRepeatKeyedSendReason` | `MaybeKeyedSent` (`MaybeKeyedReason`) | on `LostReply`, repeat original `Maybe` via `attempt.app().repeat` or call again; on `OutcomeUnknowable`, cannot repeat |
| `app.repeat.send_batch` | `BatchSendOutcome` | `RepeatBatchSendReason` | `MaybeBatchSent` (`MaybeReason`) | on `LostReply`, repeat original `Maybe` via `app.repeat`; on `OutcomeUnknowable`, cannot repeat |
| `app.repeat.keyed_send_batch` | `KeyedBatchSendOutcome` | `RepeatKeyedBatchSendReason` | `MaybeKeyedBatchSent` (`MaybeKeyedReason`) | on `LostReply`, repeat original `Maybe` via `app.repeat` or call again; on `OutcomeUnknowable`, cannot repeat |
| `no_wait_app.repeat.send_batch` | `BatchSendOutcome` | `NoWaitRepeatBatchSendReason` | `MaybeBatchSent` (`MaybeReason`) | on `LostReply`, repeat original `Maybe` via `attempt.app().repeat`; on `OutcomeUnknowable`, cannot repeat |
| `no_wait_app.repeat.keyed_send_batch` | `KeyedBatchSendOutcome` | `NoWaitRepeatKeyedBatchSendReason` | `MaybeKeyedBatchSent` (`MaybeKeyedReason`) | on `LostReply`, repeat original `Maybe` via `attempt.app().repeat` or call again; on `OutcomeUnknowable`, cannot repeat |
| `app.repeat.start` | `StartOutcome` | `RepeatStartReason` | `MaybeStarted` (`MaybeReason`) | on `LostReply`, repeat original `Maybe` via `app.repeat`; on `OutcomeUnknowable`, cannot repeat |
| `app.repeat.keyed_start` | `KeyedStartOutcome` | `RepeatKeyedStartReason` | `MaybeKeyedStarted` (`MaybeKeyedReason`) | on `LostReply`, repeat original `Maybe` via `app.repeat` or call again; on `OutcomeUnknowable`, cannot repeat |
| `no_wait_app.repeat.start` | `StartOutcome` | `NoWaitRepeatStartReason` | `MaybeStarted` (`MaybeReason`) | on `LostReply`, repeat original `Maybe` via `attempt.app().repeat`; on `OutcomeUnknowable`, cannot repeat |
| `no_wait_app.repeat.keyed_start` | `KeyedStartOutcome` | `NoWaitRepeatKeyedStartReason` | `MaybeKeyedStarted` (`MaybeKeyedReason`) | on `LostReply`, repeat original `Maybe` via `attempt.app().repeat` or call again; on `OutcomeUnknowable`, cannot repeat |
| `app.repeat.start_batch` | `BatchStartOutcome` | `RepeatBatchStartReason` | `MaybeBatchStarted` (`MaybeReason`) | on `LostReply`, repeat original `Maybe` via `app.repeat`; on `OutcomeUnknowable`, cannot repeat |
| `app.repeat.keyed_start_batch` | `KeyedBatchStartOutcome` | `RepeatKeyedBatchStartReason` | `MaybeKeyedBatchStarted` (`MaybeKeyedReason`) | on `LostReply`, repeat original `Maybe` via `app.repeat` or call again; on `OutcomeUnknowable`, cannot repeat |
| `no_wait_app.repeat.start_batch` | `BatchStartOutcome` | `NoWaitRepeatBatchStartReason` | `MaybeBatchStarted` (`MaybeReason`) | on `LostReply`, repeat original `Maybe` via `attempt.app().repeat`; on `OutcomeUnknowable`, cannot repeat |
| `no_wait_app.repeat.keyed_start_batch` | `KeyedBatchStartOutcome` | `NoWaitRepeatKeyedBatchStartReason` | `MaybeKeyedBatchStarted` (`MaybeKeyedReason`) | on `LostReply`, repeat original `Maybe` via `attempt.app().repeat` or call again; on `OutcomeUnknowable`, cannot repeat |
| `app.repeat.signal` | `SignalOutcome` | `RepeatSignalReason` | `MaybeSignaled` (`MaybeReason`) | on `LostReply`, repeat original `Maybe` via `app.repeat`; on `OutcomeUnknowable`, cannot repeat |
| `app.repeat.keyed_signal` | `KeyedSignalOutcome` | `RepeatSignalReason` | `MaybeKeyedSignaled` (`MaybeKeyedReason`) | on `LostReply`, repeat original `Maybe` via `app.repeat` or call again; on `OutcomeUnknowable`, cannot repeat |
| `app.repeat.signal_or_start` | `SignalOrStartOutcome` | `RepeatSignalOrStartReason` | `MaybeSignaledOrStarted` (`MaybeReason`) | on `LostReply`, repeat original `Maybe` via `app.repeat`; on `OutcomeUnknowable`, cannot repeat |
| `no_wait_app.repeat.signal` | `SignalOutcome` | `NoWaitRepeatSignalReason` | `MaybeSignaled` (`MaybeReason`) | on `LostReply`, repeat original `Maybe` via `attempt.app().repeat`; on `OutcomeUnknowable`, cannot repeat |
| `no_wait_app.repeat.keyed_signal` | `KeyedSignalOutcome` | `NoWaitRepeatSignalReason` | `MaybeKeyedSignaled` (`MaybeKeyedReason`) | on `LostReply`, repeat original `Maybe` via `attempt.app().repeat` or call again; on `OutcomeUnknowable`, cannot repeat |
| `no_wait_app.repeat.signal_or_start` | `SignalOrStartOutcome` | `NoWaitRepeatSignalOrStartReason` | `MaybeSignaledOrStarted` (`MaybeReason`) | on `LostReply`, repeat original `Maybe` via `attempt.app().repeat`; on `OutcomeUnknowable`, cannot repeat |
| `app.repeat.rerun_task` | `RerunOutcome` | `RepeatTaskRerunReason` | `MaybeRerun` (`MaybeReason`) | on `LostReply`, repeat original `Maybe` via `app.repeat`; on `OutcomeUnknowable`, cannot repeat |
| `app.repeat.keyed_rerun_task` | `KeyedRerunOutcome` | `RepeatKeyedTaskRerunReason` | `MaybeKeyedRerun` (`MaybeKeyedReason`) | on `LostReply`, repeat original `Maybe` via `app.repeat` or call again; on `OutcomeUnknowable`, cannot repeat |
| `app.repeat.rerun_workflow` | `RerunOutcome` | `RepeatWorkflowRerunReason` | `MaybeRerun` (`MaybeReason`) | on `LostReply`, repeat original `Maybe` via `app.repeat`; on `OutcomeUnknowable`, cannot repeat |
| `app.repeat.keyed_rerun_workflow` | `KeyedRerunOutcome` | `RepeatKeyedWorkflowRerunReason` | `MaybeKeyedRerun` (`MaybeKeyedReason`) | on `LostReply`, repeat original `Maybe` via `app.repeat` or call again; on `OutcomeUnknowable`, cannot repeat |
| `app.cancel.task` | `CommandOutcome` | `TaskCancelReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `no_wait_app.cancel.task` | `CommandOutcome` | `NoWaitTaskCancelReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `app.cancel.workflow` | `CommandOutcome` | `WorkflowCommandReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `no_wait_app.cancel.workflow` | `CommandOutcome` | `NoWaitWorkflowCommandReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `app.pause` | `CommandOutcome` | `WorkflowCommandReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `no_wait_app.pause` | `CommandOutcome` | `NoWaitWorkflowCommandReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `app.resume` | `CommandOutcome` | `WorkflowCommandReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `no_wait_app.resume` | `CommandOutcome` | `NoWaitWorkflowCommandReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `app.unblock` | `CommandOutcome` | `UnblockReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `no_wait_app.unblock` | `CommandOutcome` | `NoWaitUnblockReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `app.fail` | `CommandOutcome` | `WorkflowCommandReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `no_wait_app.fail` | `CommandOutcome` | `NoWaitWorkflowCommandReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `app.request_end` | `RequestEndOutcome` | `RequestEndReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `no_wait_app.request_end` | `RequestEndOutcome` | `NoWaitRequestEndReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `app.move_to_version` | `VersionMoveOutcome` | `VersionMoveReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `no_wait_app.move_to_version` | `VersionMoveOutcome` | `NoWaitVersionMoveReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `schedules.create` | `ScheduleCreateOutcome` | `ScheduleCreateReason` | `MaybeScheduleCreated` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `schedules.change` | `ScheduleChangeOutcome` | `ScheduleChangeReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `schedules.remove` | `ScheduleChangeOutcome` | `ScheduleRemoveReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `schedules.pause` | `CommandOutcome` | `SchedulePauseReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `schedules.resume` | `CommandOutcome` | `SchedulePauseReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `schedules.fire` | `ScheduleFireOutcome` | `ScheduleFireReason` | `MaybeFired` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `queues.pause` | `CommandOutcome` | `QueueCommandReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `queues.resume` | `CommandOutcome` | `QueueCommandReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `tasks.run_alone` | `CommandOutcome` | `TaskCommandReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `tasks.share_again` | `CommandOutcome` | `TaskCommandReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `limits.set_max_open` | `LimitSetMaxOpenOutcome` | `LimitSetMaxOpenReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `feed.register` | `FeedRegisterOutcome` | `FeedRegisterReason` | `MaybeReaderRegistered` (`LostReply<RepairBySameCall>`) | same call again |
| `feed.unregister` | `FeedUnregisterOutcome` | `FeedUnregisterReason` | `MaybeReaderRemoved` (`LostReply<RepairBySameCall>`) | same call again |
| `feed.acknowledge_and_read` | `FeedReadOutcome` | `FeedReadReason` | `MaybeAcknowledged` (`LostReply<RepairBySameCall>`) | same call again |
| `ops.drain_worker` | `CommandOutcome` | `WorkerDrainReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |
| `ops.install_outbox` | `OutboxInstallOutcome` | `OutboxInstallReason` | none | none (no `Maybe`) |

<!-- generated end -->

```toml
[dependencies]
perennial-engine = { version = "~0.10.0", features = ["tokio-postgres"] }
tokio = { version = "1", features = ["rt-multi-thread", "macros"] }
serde = { version = "1", features = ["derive"] }
# A schedule names a time zone and a time. Neither crate is re-exported. Use the same minor as perennial.
chrono = "0.4"
chrono-tz = "0.10"
# A caller transaction needs the driver of the feature that you chose.
tokio-postgres = "0.7"

[lints.rust]
unused_must_use = "deny"
unused_variables = "deny"
```

Add `clippy::unused_result_ok` to the clippy lints of CI: it finds `.ok()` on a result that is dropped.

## Rules for code that you write

- Give each task one job and a typed input. Pass an outside system `attempt.operation_key()` as its idempotency key: it is the same in every attempt of the run and in every rerun of it.
- A lost worker ends its running attempts as failed: by default no body runs again. A retry policy opts in with `PROCESS_LOSS_CODES`. See `tasks.md`, `When a Worker Is Lost`.
- Write a declared error variant for every failure that the caller must branch on. Return it with `.into()`. Do not panic for it.
- Use `app.send_keyed(call, Once::keep(..))` when a caller can repeat a request. The key makes the second call return the first run, also when that run failed: see "Keyed send" in `tasks.md`.
- Never call `send` again after a `MaybeSent`. Call `app.repeat(maybe)`.
- Use a durable function for control flow that depends on results, signals or time. Put every side effect in a task. The body **and every helper that it calls** read no clock, randomness or network: the time, ids and random values come from `ctx`, and a task does the I/O. The compile-time scan reads no helper (see `workflows.md`).
- Use a graph for a shape that the input decides. Make every node id unique. Give check inputs that cover the empty case and a large case.
- Test failure paths on `TestRuntime` before the happy path: a crash with `crash_at`, a lost worker, a lost reply, a retry after `clock().advance`.
- Run `perennial::check(&definitions)` as a test in CI, and `app.ops().check_live()` before a deploy.

## Deployment facts

- Use PostgreSQL 16 or later (tested 16 to 18). A server below 16 is refused with `DATABASE_SERVER_VERSION_UNSUPPORTED`.
- One database serves one client family (`DATABASE_OF_OTHER_CLIENT_FAMILY`). A client whose clock differs from the database clock by more than 5 minutes is refused (`CLIENT_CLOCK_SKEW_TOO_LARGE`).
- Use a dedicated PostgreSQL instance for the Perennial database. Ownership, ends and workflow transitions are transactional state changes in it.
- Set `idle_in_transaction_session_timeout` above 0 and below the wake-up time limit. PostgreSQL has 0 by default. The live check reports 0 as a problem (`IDLE_TRANSACTION_TIMEOUT_OFF`).
- A failover under asynchronous replication can lose committed sends, claims, ends and workflow progress, so a task body can run again. Use synchronous replication, or make each effect outside Perennial idempotent. The live check reports `SYNCHRONOUS_REPLICATION_OFF`.
- After a failover that lost commits (to an asynchronous standby, or to a standby that was built again), restart every worker and every long-lived client: stop each with a drain and start it again. A process keeps the ids of the rows that it registered or read in memory, and the new primary can give the id of a lost row to another row. A published value can then be stored under another name, an event can show another name, and a send can take the maximum number of attempts of the lost options, with no error. After the promotion of a synchronous standby that has each commit, no restart is needed.
- A stored value is read strictly. Add a field with a default. Never rename a stored field, a task name, a signal name or a declared error code.
- A transaction pooler is not usable for listeners. Give `Database::pooler_session_url(..)` a direct session URL.
- The docs site is https://suleymanozkeskin.github.io/perennial/ . The Rust section is https://suleymanozkeskin.github.io/perennial/rust/ .
