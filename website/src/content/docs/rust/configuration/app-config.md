---
title: App Config
summary: Build the client from Definitions and Config, choose the worker process groups, queues, retention, schedules, telemetry, app databases and value codec, and install the schema.
related: [../tasks/defining-tasks, ../workers/worker-setup, ../scheduling/schedule-config, ../../configuration/broker-config, ../../configuration/retention-config]
tags: [rust, configuration, Config, Database, Definitions, Worker, Telemetry, AppDatabase, ValueCodec]
---

# App Config

`Client::create(definitions, config)` builds the client of a Rust process from two values. `Definitions` is the
plain-data registry of the tasks, workflows and code schedules. `Config` holds the database, the worker and the other
settings. Every process of a deployment builds the same pair in `main`, and the children that the worker starts do
too. See [Definitions](#definitions) and [The Worker](#the-worker).

## Build the Client

<!-- rust-check: skip partial -- ChargeCard is defined in the Definitions section below -->
```rust
use std::time::Duration;

use perennial::{
    Client, Config, Database, Definitions, Execution, InvalidConfig, Retention, SharedAsyncProcesses,
    SharedProcessSpec, Task, Worker, WorkflowPolicy,
};

pub fn build_app(database_url: &str) -> Result<Client, InvalidConfig> {
    let processes = SharedAsyncProcesses::new(SharedProcessSpec {
        count: 2,
        seats_per_process: 64,
        max_drain_time: Duration::from_secs(30),
    });
    let worker = Worker::new("main-worker")
        .shared_async(processes)
        .workflows(WorkflowPolicy::new(3));
    let config = Config::new(Database::new(database_url)).worker(worker);
    Client::create(Definitions::new().task::<ChargeCard>(), config)
}
```

- `Client::create` does no I/O. It checks the settings and the definitions, and gives `Ok(client)` or `Err(InvalidConfig)` with every problem at once in `invalid.problems`.
- `Database::new(url)` takes builder calls `.pool_size(n)`, `.acquire_timeout(duration)`, `.recycle_after(duration)`, `.close_idle_after(idle_close)`, `.tcp_user_timeout(duration)`, `.pooler_session_url(url)` and `.log_statements(bool)`. `close_idle_after` takes `IdleClose::After(duration)` (10 minutes by default) or `IdleClose::Never`: when the pool closes a connection that no call takes. `pool_size` (15 by default) is the most connections of the pool for the calls of your own code. Do not multiply it by the child processes of a worker: a child opens no connection of this pool for a task or a workflow. See [Connections of a Worker](/perennial/workers/worker-architecture/#connections-of-a-worker). A transaction pooler cannot serve a listener; give `pooler_session_url` a direct session URL.
- Perennial does not use libpq. When the URL has no password, it reads `PGPASSWORD`, then `~/.pgpass`. Another `PG*` variable that libpq would apply is refused at the first connection with `DATABASE_CONNECTION_VARIABLE_REFUSED`, and the detail names it: `PGSSLMODE` when the URL does not set `sslmode`, and `PGSERVICE` always. Set the parameter in the URL, or unset the variable.
- The parameter `sslmode` of the URL says what a connection checks. The default is `prefer`: TLS when the server offers it, else plain text, also after a server certificate that the root certificate file does not sign, as in libpq. `require` always uses TLS, does not check the host name, and checks the certificate only when a root certificate file exists. Set `verify-full` for each server that is not on the same machine, for example `Database::new("postgresql://perennial@db.example.com/perennial?sslmode=verify-full&sslrootcert=system")`. `check --live` and the start of a worker report a server that is not local and that neither `verify-full` nor `channel_binding=require` proves as `DATABASE_SERVER_IDENTITY_NOT_VERIFIED`. For each `sslmode`, `sslrootcert` and `channel_binding`, see [TLS](/perennial/configuration/database-tls-and-rights/#tls).
- Other `Config` calls are `.scheduler(..)`, `.app_database(..)`, `.telemetry(..)`, `.value_codec(..)`, `.refuse_sends_and_starts()` and `.give_up_after(5 s)`. With `.refuse_sends_and_starts()` every send and start of this client gives `NotSent` or `NotStarted` with the `DeployError` `SENDS_AND_STARTS_TURNED_OFF`.
- `app.close().await` takes `&self` and closes the connections, so a client behind a reference (a `static` or an `Arc`) closes directly. There is no close on drop. A call after it is a defect, also on a client made from this one. The close waits up to 5 seconds for the calls in flight that write, so each of them ends with its answer. A write that takes longer can end with a defect, and what it wrote may be stored. `close` returns a `CloseOutcome`: `ClosedWithWritesUnfinished { unfinished }` counts these writes, and the client logs a warning. The other members are `Closed`, `AlreadyClosed` and `NeverConnected`. When the only caller drops the future of `close`, the close rests: the next `close` goes on with it, and the drop of the last client closes the connections with no wait for the writes. The client has no limit on the calls in flight: a call is a future of your program, so your program bounds how many it starts. A read or a wait in flight can end with a defect.
- `app.with_give_up_after(bound)?` is the same client with another `give_up_after` for its calls. It shares the connections. It gives `Err(InvalidConfig)` for a bound that the config refuses: a part below a microsecond (`DURATION_NOT_WHOLE_MICROSECONDS`), or above the maximum (`VALUE_OUT_OF_BOUND`).
- `perennial::blocking::Client::create(definitions, config)` is the blocking twin with the same arguments; it has `client.close()` and `client.serve()`.

## Definitions

```rust
use perennial::{
    Attempt, AttemptStop, Definitions, Execution, NoError, Retention, Task, TaskSpec,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChargeInput {
    pub account: String,
    pub cents: i64,
}

pub struct ChargeCard;

#[perennial::task]
impl Task for ChargeCard {
    const NAME: &'static str = "charge_card";
    type Input = ChargeInput;
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, std::time::Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, input: ChargeInput) -> Result<i64, AttemptStop<NoError>> {
        Ok(input.cents)
    }
}

pub fn definitions() -> Definitions {
    Definitions::new().task::<ChargeCard>().default_retention(Retention::days(7))
}
```

- Add each definition with `.task::<T>()`, `.blocking_task::<T>()`, `.database_step_task::<T>()`, `.durable_function::<T>()`, `.graph::<T>()` and `.schedules(ScheduleSet::new(name).schedule(schedule))`. A list holds up to 10,000 definitions. Queues, run limits, signals and published values come from the definitions that name them.
- The workers of one database share one registry. Each worker writes its definitions there when it starts, and the newest start wins. See [One Registry for One Database](/perennial/tasks/defining-tasks/#one-registry-for-one-database).
- A definition that another definition uses must be listed. `check` and `create` refuse it otherwise: `STEP_CALL_NOT_IN_DEFINITIONS` for a step or child call of a durable body, `SENT_RUN_NOT_IN_DEFINITIONS` for a `ctx.send` or a `ctx.start`, `NODE_DEFINITION_NOT_IN_DEFINITIONS` for a graph node, and `DEFINITION_REFERENCED_NOT_LISTED` for an end hook, a schedule target and `.other_target`.
- Two versions of one workflow are two types with the same `NAME` and different `VERSION`, both listed.
- `default_retention` is 7 days when no call sets it. It reaches every definition that chose no retention.
- The core resolves a run's retention. A send or start that calls no `.retention(..)` carries none; the core takes the registered definition's class (`retention` or `default_retention`). A call that calls `.retention(..)` uses that class for the run. A worker registers each class that its definitions declare. A call with a class that no worker registered is refused with `RETENTION_CLASS_NOT_REGISTERED`. A schedule with no retention uses the class of its target. A worker that registers an existing workflow name and version with another declared retention updates that version's class for new runs; open runs keep the class they started with.

## The Worker

A worker has up to three groups of child processes. A task needs the group of its execution mode, or isolated children, which also serve the shared modes:

| Group | Runs | Settings |
|---|---|---|
| `SharedAsyncProcesses` | `Execution::Shared` with `impl Task` | `SharedProcessSpec { count 1 to 1,024, seats_per_process 1 to 1,000, max_drain_time }` |
| `SharedThreadProcesses` | `Execution::Shared` with `impl BlockingTask` | `SharedProcessSpec { count, seats_per_process 1 to 256, max_drain_time }` |
| `IsolatedProcesses` | `Execution::Isolated` | `IsolatedProcesses::new(count)`, count 1 to 1,024 |

```rust
use std::time::Duration;

use perennial::{
    ChildProcessStart, ChildStartFailure, IsolatedProcesses, ParentCpu, SharedAsyncProcesses,
    SharedProcessSpec, SharedThreadProcesses, Worker, WorkflowPolicy,
};

pub fn warm_up() -> Result<(), ChildStartFailure> {
    Ok(())
}

pub fn full_worker() -> Worker {
    let async_seats = SharedProcessSpec { count: 1, seats_per_process: 32, max_drain_time: Duration::from_secs(30) };
    let thread_seats = SharedProcessSpec { count: 1, seats_per_process: 8, max_drain_time: Duration::from_secs(30) };
    Worker::new("full-worker")
        .shared_async(SharedAsyncProcesses::new(async_seats).recycle_after_count(10_000))
        .shared_thread(SharedThreadProcesses::new(thread_seats))
        .isolated(IsolatedProcesses::new(2).recycle_after_count(1_000))
        .workflows(WorkflowPolicy::new(3).wake_up_time_limit(Duration::from_secs(60)))
        .child_process_start(ChildProcessStart::new(warm_up, Duration::from_secs(10)))
        .parent_cpu(ParentCpu::Shared)
}
```

- `max_drain_time`: when a body does not stop, its child process takes no new run, and the worker kills the child after this time at the latest. It kills it earlier when only stuck runs remain.
- A worker needs at least one group (`WORKER_HAS_NO_CHILD_PROCESSES`) and a group for each mode that a served task uses (`WORKER_HAS_NO_SEAT_FOR_TASK_MODE`). An isolated group serves a task of every mode. It needs `.workflows(WorkflowPolicy::new(..))` when `Definitions` holds a workflow (`WORKFLOW_POLICY_MISSING`).
- Each group has `.recycle_after_count(attempts)` and `.recycle_above_memory_bytes(bytes)`. A shared group has `.database_step_connections(per_process)`: not set, it follows the definitions; 0 disables database steps, and the check refuses a workflow that runs one on the group (`WORKER_HAS_NO_DATABASE_STEP_CONNECTIONS`).
- Worker timing, all with defaults: `claim_lease` 60 s, `beat_interval` 30 s, `self_stop_after` 120 s, `liveness_margin` 30 s, `shutdown_wait_limit` 25 s, `prefetch_buffer` 0 (none). `prefetch_buffer` is not compatible with `Cluster::cluster_cap` (`CLUSTER_CAP_WITH_PREFETCH`).
- `WorkflowPolicy::new(wake_up_crash_limit)` (required, 1 to 1,000: the count of failed wake-ups that quarantines a run, see [What Counts Toward the Crash Limit](/perennial/workers/worker-architecture/#what-counts-toward-the-crash-limit)) has `.wake_up_time_limit(..)` 60 s, `.wake_up_time_slice(..)` 10 s and `.linger(..)` 2 s. The slice plus the linger must be below the time limit. `linger` is how long a wake-up keeps its seat for a task step, a child run or a signal. A due run or task that finds no free seat takes the seat at once.
- `Definitions::cluster(Cluster::new()..)` holds the settings of the whole database: `stored_value_limit` (8 MiB; `StoredValueLimit::AtMostBytes(n)`, or `StoredValueLimit::LargestStorable` for no limit of your own), `repeat_records` 1 day, `worker_snapshots` 7 days, `incident_records` 30 days, `batches_at_once` 4, `lock_entries_for_other_apps` 1,000, `suspected_tasks` (`SuspectedTasks::TestAlone`, or `SuspectedTasks::KeepShared`) and `cluster_cap` (`Cap::Unlimited`). A live worker with other settings is a finding of the live check.
- `app.serve().await` runs the worker until a stop signal or a drain. It gives `Ok(WorkerStopped { cause, stopped_at })` or `Err(ServeReason)`. A client with no `worker` only sends, reads and commands.
- Run the deployed worker and the sender from the same `Definitions`. A worker serves every queue of its definitions.

### Registration and State

`Definitions` is passed to `Client::create`; there is no second registration step in the client. Each send and start
names its task or workflow by type (`ChargeCard::call(input)`, `FulfilOrder::call(input)`). An app that does not list
a definition that another definition uses gives `InvalidConfig` at `create`. A send
of a task that is not listed compiles and passes `create` and `check`. The core refuses it at send time with the
`DeployError` `TASK_NOT_REGISTERED` when no worker registered the task. Each process builds its own client, and every worker child runs `main` again to
build it.

`app.ops().on_notice(handler)` registers a handler for the events that this worker writes. The handler runs in a child process of the worker, not in the program that called `serve`. Register it before
`serve`; a call with no worker, after `serve` started, or as the 33rd handler is a defect. The durable event stream
is `app.feed()`. See [Event Handlers](/perennial/rust/monitoring/event-handlers/) and [Monitoring and Operations](/perennial/rust/monitoring/monitoring-queries/).

### Rules That Only a Rust App Has

- Build with `panic = "unwind"` (the default). In a build that does not unwind (`panic = "abort"`), `Client::create` and the `check` command refuse the program with `PANIC_STRATEGY_IS_ABORT`, and each blocking durable function with `BLOCKING_DURABLE_BODY_NEEDS_PANIC_UNWIND`. A test build always unwinds, so a check in a `#[test]` does not report these two codes.
- The impl of every task, durable function and graph carries `#[perennial::task]` or `#[perennial::workflow]`. `#[perennial::task]` is required on `impl Task` and `impl BlockingTask`; its missing item error is E0046 with `TASK_ATTRIBUTE`, which means the attribute is missing.
- The crate has no command-line tool. The worker is your own binary and calls `app.serve().await`, or `perennial::cli::create_and_run(definitions, config)` for its commands. See [CLI Reference](/perennial/rust/cli/).

## Queues

A queue is a `Queue::new(name, priority)`: priority 1 to 100, 1 is the highest. `.cap(Cap::AtMost(n))` bounds the
work claimed or running at once on the queue. `Cap::Unlimited` is the default. `Queue::DEFAULT` is the default queue:
name `default`, priority 50, no cap.

A task names its queue in its spec with `.queue(PAYMENTS)`. `.queue(queue)` on a task call overrides the queue for that
send; the queue must be declared by a registered task (`QueueNotRegistered` deploy problem). A schedule fires on the
queue of its target task. A worker serves every queue of its definitions; a paused queue stops new claims while
running attempts go on. See [Queues](/perennial/concepts/queue-modes/) and [Queues, Limits and Feed](/perennial/rust/monitoring/monitoring-queries/).

## Install at Startup

`Client::create` does no I/O. The first worker (`serve`) installs the schema of the core, or validates the schema that is
there. A client with no worker installs nothing. On a database with no schema, its calls give `DeployError`
`DATABASE_SCHEMA_OBJECT_MISSING`. The live check (`app.ops().check_live().await`) runs against the installed schema.

## Schema Modes

The Rust client has no separate schema-mode switch: a worker installs or validates the schema when it starts, and runs
DDL only when the schema is missing or needs an update. A client with no worker never writes the schema. The databases of the app are declared with `Config::app_database(..)`,
and their outbox is installed with `app.ops().install_outbox(name).await`. See [Send in Your Transaction](/perennial/rust/operations/send-in-your-transaction/).

## Schedules

```rust
use std::time::Duration;

use chrono_tz::Tz;
use perennial::{Definitions, Schedule, SchedulePattern, ScheduleSet};

pub fn nightly_ping() -> Schedule {
    let call = ChargeCard::call(ChargeInput { account: "db-1".to_owned(), cents: 0 });
    Schedule::new("nightly_ping", call, SchedulePattern::daily(3, 0), chrono_tz::Europe::Berlin, 3)
}

pub fn schedule_definitions() -> Definitions {
    Definitions::new()
        .task::<ChargeCard>()
        .schedules(ScheduleSet::new("billing").schedule(nightly_ping()))
}
```

- A pattern is `SchedulePattern::interval(every)`, `hourly(minute, second)`, `daily(hour, minute)`, `weekly(&[Weekday::Monday], hour, minute)`, `monthly(day, hour, minute)` or `cron("5-field expression")`. It fires in the IANA zone (`chrono_tz::Tz`) that you give.
- `catch_up` (the last argument of `Schedule::new`, 1 to 2,147,483,647): after downtime, the newest `catch_up` missed fires run once each, oldest first. Older ones are skipped and counted. A missed fire of a past UTC day fires too. Only when retention deletes that day, or deleted it, is the fire refused (`ID_RANGE_CLOSED`), and the schedule goes on.
- A schedule fires a task, a durable function or a graph (`Schedule::new(name, Target::call(input), pattern, zone, catch_up)`). The target call takes no option (`SCHEDULE_OPTION_NOT_FOR_TARGET`): `delay`, `start_by` or `deadline`, `priority`, `queue` and `retention` on it are refused. Set `.priority(n)`, `.start_within(duration)` and `.retention(..)` on the `Schedule`.
- Give the config a `.scheduler(Scheduler::new())` (or `.check_interval(..)`, 1 to 60 s) to make its worker fire schedules: the ones of the code and the ones of the database. A worker without it fires none; the command `check` gives the finding `WORKER_HAS_NO_SCHEDULER` when its definitions list one. Every worker of a service must still list every schedule of its set, because its start deletes the others. Several schedulers never fire one slot twice.
- The set name says which service owns the schedules. A worker that starts deletes only schedules of its own set. See [One Schedule Set for Each Service](/perennial/scheduling/scheduler-overview/#one-schedule-set-for-each-service).
- Code schedules come from `Definitions::schedules`. Data schedules come from `app.schedules().create(schedule, reason)`. `change`, `remove`, `pause`, `resume`, `fire`, `state` and `fires` work through `app.schedules()`. See [Schedule Config](/perennial/rust/scheduling/schedule-config/).

## Other Config Settings

| Call | Purpose |
|---|---|
| `.telemetry(Telemetry::new().logs(LogFormat::Json).metrics(MetricsEndpoint::new(9464)).otlp_trace_endpoint("http://collector:4318/v1/traces"))` | Logs, the metrics endpoint of the worker, OTLP traces. Text logs, no endpoint and no traces by default. The endpoint listens on `localhost`; `.host("0.0.0.0")` on the `MetricsEndpoint` listens on every IPv4 address. |
| `.value_codec(codec)` | A type that implements `ValueCodec`: `encode(&self, data, context)` and `decode(&self, data, context)`. It encrypts or compresses stored values. Every process must use the same codec. `decode` gives `Decoded::KeyDestroyed` when the key was destroyed: the value reads as erased. A codec that cannot do its work (a key service that is away) returns `Err(CodecFailure { message })`: the call is refused with `VALUE_CODEC_REFUSED`, and the detail holds the message. Write no part of the value into it. |
| `.app_database(AppDatabase::new("billing", url, RelayWake::ListenOnDatabaseUrl))` | A separate application database. A caller transaction on it (`app.transaction_in`) writes an outbox row, and a worker relays it after the commit. `RelayWake` is required: `ListenOnDatabaseUrl`, `ListenOnSessionUrl(url)` or `Poll(every)` (at least 100 ms). `.schema(name)` names the outbox schema. |
| `.give_up_after(Duration::from_secs(5))` | How long a call of the client repeats a lost write or retries a passing fault before it gives `NotSent` or `MaybeSent`. `Duration::ZERO` is one try. A call of `attempt.app()` is always one try. |

```rust
use perennial::{CodecContext, CodecFailure, Decoded, ValueCodec};

pub struct PassThroughCodec;

impl ValueCodec for PassThroughCodec {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Result<Vec<u8>, CodecFailure> {
        Ok(data.to_vec())
    }

    fn decode(&self, data: &[u8], _context: &CodecContext) -> Result<Decoded, CodecFailure> {
        Ok(Decoded::Bytes(data.to_vec()))
    }
}
```

## Checks

```rust
pub fn definitions_pass_the_check() -> Result<(), String> {
    match perennial::check(&definitions()) {
        Ok(passed) => {
            assert_eq!(passed.definitions, 1);
            assert!(passed.findings.is_empty());
            Ok(())
        }
        Err(invalid) => Err(invalid.problems.iter().map(|problem| problem.code.text().to_owned()).collect::<Vec<_>>().join(", ")),
    }
}
```

`perennial::check(&definitions)` is pure and checks definitions, retry policies, end hooks, run-limit keys, graphs of
check inputs and the facts that `#[perennial::workflow]` wrote. It gives `Result<CheckPassed, InvalidConfig>`. Each
problem has a `code`, a `severity`, a `subject`, a `detail` and a `location`: `ProblemLocation::AtSource(SourceLocation)`
with `file`, `line` and `column`, or `ProblemLocation::NoSource(cause)`. The `check` command also prints a suggested
fix (see [CLI Reference](/perennial/rust/cli/#commands)). Static problem codes include `RETRY_CODE_NOT_DECLARED_BY_TASK`, `CERTAIN_CRASH_RETRY_WITHOUT_LOSS_CODES`,
`RETRY_POLICY_HAS_NO_CODES`, `GRAPH_BUILDER_RAISED_ON_CHECK_INPUT`, `DEFINITION_REFERENCED_NOT_LISTED` and
`PANIC_STRATEGY_IS_ABORT`. A clock read in a durable body or a graph builder is a compile error, not a check problem.
`PANIC_STRATEGY_IS_ABORT` and `BLOCKING_DURABLE_BODY_NEEDS_PANIC_UNWIND` follow the panic strategy of the build that runs the check. A test build always unwinds, so this test does not report them; `Client::create` and the `check` command of the program's own binary do.

`app.ops().check_live().await` reads the database for the live checks and gives `LiveCheckAnswer::LiveCheckPassed` or
`LiveCheckReport { problems, findings, .. }`. `app.ops().replay_test(max_runs).await` replays the open durable-function runs
with no side effects and gives `ReplayClean`, `ReplayFoundProblems` or `ReplayIncomplete`. The test runtime is on
[Testing](/perennial/rust/operations/testing/).
