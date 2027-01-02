# Configuration, checks and the test runtime

All names import from the crate root: `use perennial::{...}`.
Open this page for: `Definitions`, `Client::create`, the `Worker` and execution modes, schedules, telemetry,
the value codec, app databases and the outbox, how to start a worker, static and live checks, and the test runtime.

## Definitions

`Definitions` is the registry of every task, workflow and code schedule. It is plain data: `perennial::check` reads it with no database.
The workers of one database share one registry in the database. The newest start wins for the options of a task and for the cluster settings.

```rust
use std::time::Duration;

use perennial::{Attempt, AttemptStop, Definitions, Execution, NoError, Retention, Task, TaskSpec};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PingInput {
    pub host: String,
}

pub struct Ping;

#[perennial::task]
impl Task for Ping {
    const NAME: &'static str = "ping";
    type Input = PingInput;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(10))
    }

    async fn run(_attempt: Attempt, input: PingInput) -> Result<String, AttemptStop<NoError>> {
        Ok(format!("pong {}", input.host))
    }
}

pub fn definitions() -> Definitions {
    Definitions::new().task::<Ping>().default_retention(Retention::days(7))
}
```

- Add each definition with `.task::<T>()`, `.blocking_task::<T>()`, `.database_step_task::<T>()`, `.blocking_database_step_task::<T>()`, `.durable_function::<T>()`, `.blocking_durable_function::<T>()`, `.graph::<T>()` and `.schedules(ScheduleSet::new(name).schedule(schedule))`.
  A list holds up to 10,000 definitions. Queues, run limits, signals and published values come from the definitions that name them.
- A definition that another definition uses must be listed. The refusals by case: `STEP_CALL_NOT_IN_DEFINITIONS` for a step or child call of a durable body, `SENT_RUN_NOT_IN_DEFINITIONS` for a `ctx.send` or a `ctx.start`, `NODE_DEFINITION_NOT_IN_DEFINITIONS` for a graph node, and `DEFINITION_REFERENCED_NOT_LISTED` for an end hook, a schedule target and `.other_target`.
- Two versions of one workflow are two types with the same `NAME` and different `VERSION`, both listed.
- `default_retention` is 7 days when no call sets it. It reaches every definition that chose no retention.

## Create the app

```rust
use perennial::{Client, Config, Database, InvalidConfig, SharedAsyncProcesses, SharedProcessSpec, Worker, WorkflowPolicy};

pub fn build_app(database_url: &str) -> Result<Client, InvalidConfig> {
    let processes = SharedAsyncProcesses::new(SharedProcessSpec {
        count: 2,
        seats_per_process: 64,
        max_drain_time: Duration::from_secs(30),
    });
    let worker = Worker::new("main-worker").shared_async(processes).workflows(WorkflowPolicy::new(3));
    Client::create(definitions(), Config::new(Database::new(database_url)).worker(worker))
}
```

- `Client::create` does no I/O. It checks the settings and the definitions and gives `Ok(client)` or `Err(InvalidConfig)` with every problem at once (`invalid.problems`), each with its place in the code.
- A client with no `worker` only sends, reads and commands. A client with a `worker` can also `serve()`.
- `Database::new(url)` has builder calls: `.pool_size(15)`, `.acquire_timeout(30 s)`, `.recycle_after(30 min)`, `.close_idle_after(IdleClose::After(10 min))`, `.tcp_user_timeout(30 s)`, `.pooler_session_url(url)`, `.log_statements(bool)` (default false: log each SQL statement of the client as one INFO record on the `perennial.sql` logger).
  `pool_size` is the most connections for the calls of your own code in this process. Do not multiply it by the children: the worker and its children have pools of their own, which follow the seats, and a child opens none when `Definitions` holds no workflow. A pool that you open yourself in a start hook exists once in each child. See https://suleymanozkeskin.github.io/perennial/workers/worker-architecture/#connections-of-a-worker
  Behind a transaction pooler, give `pooler_session_url`: a direct session URL for listeners.
  The live check reads two settings of such a pooler and reports a finding for each that is wrong: `STATEMENT_TIMEOUT_OFF` (set `statement_timeout` for the role of Perennial, or nothing ends a statement whose caller waits no more) and `POOLED_SESSION_LACKS_PLANNER_SETTINGS` (a claim can be slower; the detail has the `connect_query` for `pgbouncer.ini`).
  Run no session-level `SET` on a pool in transaction mode that Perennial shares, also not in a database step: it stays on the server session for the next client. Use `SET LOCAL`. `SET synchronous_commit = off` in a transaction of the app can lose the begin of an attempt in a crash, and its body runs twice.
  After a database step Perennial resets the user and the role, `synchronous_commit`, `client_min_messages`, `default_transaction_isolation`, `default_transaction_read_only`, `statement_timeout`, `lock_timeout` and `session_replication_role`. Another session setting of the body stays on the shared session.
  The commit of a database step takes the `synchronous_commit` of the server, also after `SET LOCAL synchronous_commit = off` in the body. For an asynchronous commit, write in a transaction of your own, outside the step.
- For a database that is not on the same machine, set `sslmode=verify-full` in the URL, with `sslrootcert=system` or the file of the authority. The default `prefer` can go on in plain text. `require` does not check the host name, and checks the certificate only when a root certificate file exists. `channel_binding=require` proves the server too. For a remote server with neither, the live check gives the finding `DATABASE_SERVER_IDENTITY_NOT_VERIFIED`, and a worker logs it at its start. Neither reads the session URL of a `RelayWake`: give it `sslmode=verify-full` too.
  A refused certificate (an unknown authority, another host name, a time outside its validity) gives the `DeployError` `DATABASE_SERVER_CERTIFICATE_REFUSED`. A new try cannot repair it: a worker ends at once with exit code 3.
- Other `Config` calls: `.scheduler(..)`, `.app_database(..)` (once for each database), `.telemetry(..)`, `.value_codec(..)`, `.refuse_sends_and_starts()` (a rolling deploy), `.give_up_after(5 s)`. With `.refuse_sends_and_starts()` every send and start of this client gives `NotSent` or `NotStarted` with the `DeployError` `SENDS_AND_STARTS_TURNED_OFF`.
- `app.close().await` closes the connections. There is no close on drop. `close` takes the client by value, and `Client` is not `Clone`: to close a client behind a reference (a `static`), close one made from it, `app.with_give_up_after(bound)?.close().await`. A call after it is a defect, also on a client made from this one. The close waits up to 5 seconds for the calls in flight that write, so each of them ends with its answer. A write that takes longer can end with a defect, and what it wrote may be stored. `close` returns a `CloseOutcome`: `NeverConnected`, `AlreadyClosed`, `Closed` or `ClosedWithWritesUnfinished { unfinished }`. After the last one, read the state of the runs of these writes before you make them again. The client has no limit on the calls in flight: your program bounds how many it starts. A read or a wait in flight can end with a defect.
- `app.with_give_up_after(bound)?` is the same client with another `give_up_after` for its calls. It shares the connections. It gives `Err(InvalidConfig)` for a bound that the config refuses: a part below a microsecond (`DURATION_NOT_WHOLE_MICROSECONDS`), or above the maximum (`VALUE_OUT_OF_BOUND`).
- `perennial::blocking::Client::create(..)` is the blocking twin with the same arguments (`client.close()`, `client.serve()`).

## Worker and execution modes

A `Worker` has up to three groups of child processes. A task needs the group of its execution mode, or isolated children, which also serve the shared modes. A worker with neither is refused (`WORKER_HAS_NO_SEAT_FOR_TASK_MODE`).

| Group | Runs | Settings |
|---|---|---|
| `SharedAsyncProcesses` | `Execution::Shared` + `Task` | `SharedProcessSpec { count 1 to 1,024, seats_per_process 1 to 1,000, max_drain_time }` |
| `SharedThreadProcesses` | `Execution::Shared` + `BlockingTask` | `SharedProcessSpec { count, seats_per_process 1 to 256, max_drain_time }` |
| `IsolatedProcesses` | `Execution::Isolated` | `IsolatedProcesses::new(count)`, `count` 1 to 1,024 |

```rust
use perennial::{ChildProcessStart, ChildStartFailure, IsolatedProcesses, ParentCpu, SharedThreadProcesses};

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
- A worker needs at least one group (`WORKER_HAS_NO_CHILD_PROCESSES`). A task needs the group of its execution mode, or isolated children, which also serve the shared modes: a worker with neither is refused (`WORKER_HAS_NO_SEAT_FOR_TASK_MODE`).
  It needs `.workflows(WorkflowPolicy::new(..))` when `Definitions` holds a workflow (`WORKFLOW_POLICY_MISSING`).
- Each group has `.recycle_after_count(attempts)` and `.recycle_above_memory_bytes(bytes)`. A shared group has `.database_step_connections(per_process)`: not set, it follows the definitions; 0 disables database steps on that group, and the check refuses a workflow that runs one (`WORKER_HAS_NO_DATABASE_STEP_CONNECTIONS`).
- The function of `ChildProcessStart` returns `Ok(())`, or `Err(ChildStartFailure { message })` when the child is not ready. A failure, a panic or a timeout keeps the child from taking work (`CHILD_START_HOOK_FAILED`).
- Worker timing, all with defaults: `claim_lease` 60 s, `beat_interval` 30 s, `self_stop_after` 120 s, `liveness_margin` 30 s, `shutdown_wait_limit` 25 s, `prefetch_buffer` 0 (none).
  `prefetch_buffer` is not compatible with `Cluster::cluster_cap` (`CLUSTER_CAP_WITH_PREFETCH`).
- At a stop the worker waits up to `shutdown_wait_limit` (25 s) for its running bodies, and then ends the ones that still run with `ATTEMPT_LOST_AT_WORKER_SHUTDOWN`. When your bodies run longer, set `shutdown_wait_limit` above the longest one (at most 1 hour).
- Give the process supervisor a stop time about 5 s longer than `shutdown_wait_limit`: 30 s with the default. Kubernetes and a Kamal role wait 30 s. Docker and Compose wait 10 s: raise that. A supervisor that kills the worker earlier loses its running attempts, and another worker ends them only minutes later. When the database does not answer, a stop takes longer: at most the time that the worker logs at its start, 287 s with the default times.
- In a container, run the worker below an init process (`docker run --init`, `init: true` in Compose, `tini` in the image). Linux drops a signal that the first process of a container has no handler for, so a `SIGTERM` in the first moments of the start is lost there. The settings of each deploy tool: https://suleymanozkeskin.github.io/perennial/operations/rolling-deploys/
- `WorkflowPolicy::new(wake_up_crash_limit)` (required, 1 to 1,000: the count of failed wake-ups that quarantines a run. These count: a crash of the child process alone, a blocked event loop, the wake-up time limit in the code of the run, a body that does not stop, a statement that the database refuses for a cause that stays, a stored row or an answer of the database that breaks its contract, a value codec that fails on the value that ends the run. A stop, a lost worker and a database failure that can clear do not count. A wake-up that ran well sets the count to 0), `wake_up_time_limit` 60 s,
  `wake_up_time_slice` 10 s, `linger` 2 s. The slice plus the linger must be below the time limit.
  `linger` is how long a wake-up keeps its seat for a task step, a child run or a signal. A due run or task that finds no free seat takes the seat at once.
- `Definitions::cluster(Cluster::new()..)` holds the settings of the whole database: `stored_value_limit` (8 MiB; `StoredValueLimit::AtMostBytes(n)` with `n` from 1,024 to 267,386,880 (255 MiB), or `StoredValueLimit::LargestStorable` for no limit of your own; a call above the limit is refused with `VALUE_OVER_REGISTERED_LIMIT`, and a larger result ends the run with `RESULT_TOO_LARGE`), `repeat_records` 1 day, `worker_snapshots` 7 days,
  `incident_records` 30 days, `batches_at_once` 4, `lock_entries_for_other_apps` 1,000, `suspected_tasks` (`SuspectedTasks::TestAlone`) (after a shared child process dies with no known cause, the next attempts of each task in it run alone; `SuspectedTasks::KeepShared` lets only the retry of such a run run alone), `cluster_cap` (`Cap::Unlimited`). A live worker with other settings is a finding of the live check.
- `app.serve().await` runs the worker until a stop signal or a drain. It gives `Ok(WorkerStopped { cause, stopped_at })` or `Err(ServeReason)`.
- Run the deployed worker and the sender from the same `Definitions`. A worker serves every queue of its definitions.

How a worker starts in Rust:

- A Rust program is its own binary. The worker is your binary, and its `main` builds the client and starts it.
- A task body never runs in the worker process. The worker starts the same binary again as a child process, with child arguments.
  `Client::create` only records that the process is a child. `serve()` runs the child. Every path of `main` that child arguments take must reach `serve()`, or `perennial::cli::run`.
  Each child runs `main` again, up to `serve` or `perennial::cli::run`, and never comes back from there. Everything before that call runs in the worker and in every child, also after `Client::create`. Put a migration into a command of its own, and run it before the worker. For work that only the worker process may do, check that the process is no child: a child has `std::env::args().nth(1).as_deref() == Some("--perennial-child")`. Code after `serve` runs only in the worker process.
- Register `app.ops().on_notice(handler)` before `serve`. A call with no worker, after `serve` started, or as the 33rd handler is a defect.
- Form 1: `perennial::cli::create_and_run(definitions, config)` is the command line of the binary (`worker`, `check`, `check --live`). It creates the blocking client and serves worker children too: it hands a child process to the child host before it reads the command line.
  Call it from a plain `fn main`. It closes the client before it returns. A refused `Client::create` prints its problems: `check` exits 8, `worker` exits 1.
  `perennial::cli::run(client)` is the same for a client that you created yourself, for example to register a notice handler.
- Form 2: your own `main` calls `serve` and maps its refusal to an exit code with `WorkerExitCode::of_serve_reason`.

```rust
use std::process::ExitCode;

use perennial::WorkerExitCode;

fn main() -> ExitCode {
    let Ok(database_url) = std::env::var("DATABASE_URL") else {
        eprintln!("DATABASE_URL is not set");
        return ExitCode::from(WorkerExitCode::ConfigInvalid.number());
    };
    let config = Config::new(Database::new(&database_url)).worker(full_worker());
    perennial::cli::create_and_run(definitions(), config)
}
```

Exit codes of `worker` (`WorkerExitCode::number()`): 0 `Stopped`, 1 `ConfigInvalid`, 2 `WorkerConfigMissing`, 3 `DeploymentProblem`, 4 `TransientError`, 5 `SelfStoppedByLiveness`, 9 `DeploymentProblemMayClear`,
64 `UsageInvalid`, 70 `WorkerDefect` (a defect ended the worker: a panic of `serve`). Code 6 (`ModuleImportFailed`) is for the Python and TypeScript commands.
Exit codes of `check`: 0 nothing listed, 7 findings only, 8 a problem. `check --live` adds 4 for a transient fault, 3 when the deployment refused the live check, and 9 when the cause of the refusal can pass. `worker` takes no flag except `--help`.
Code 9 stands for `CHILD_START_HOOK_FAILED`, `CHILD_BOOT_ATTEMPTS_EXHAUSTED`, `SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS`, `RUN_LIMIT_WAIT_CYCLE_WITH_ANOTHER_BUILD`, `DATABASE_READ_ONLY` and `DATABASE_SERVER_DISK_FULL`. When the cause does not pass, each start ends with 9: put an alert on a worker that starts again and again.
A `SIGTERM` before `serve` ends the process by the signal itself: a shell shows 143, and nothing was claimed.
Let the supervisor start the worker again after 4, 5, 9 and 70 (a defect ended the worker: start it again; when it ends the same way again, a restart does not repair it: read the log), and after a crash. After 1, 2, 3 and 64, first change the configuration, the code or the deployment.
Each problem and finding of `check` is three lines on stderr: the code with its subject and detail, the place in the code (`--> src/tasks.rs:18:1`) and a suggested fix (`= fix: ...`). A problem with no place in the code prints `--> no source:` and its cause.

The `main` of form 2:

```rust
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

## Schedules

```rust
use chrono::Datelike;
use chrono_tz::Tz;
use perennial::{Schedule, SchedulePattern, ScheduleSet, Timestamp, Weekday};

pub fn nightly_ping() -> Schedule {
    let call = Ping::call(PingInput { host: "db-1".to_owned() });
    Schedule::new("nightly_ping", call, SchedulePattern::daily(3, 0), chrono_tz::Europe::Berlin, 3)
}

pub fn schedule_definitions() -> Definitions {
    Definitions::new()
        .task::<Ping>()
        .schedules(ScheduleSet::new("monitoring").schedule(nightly_ping()))
}
```

- A pattern is `SchedulePattern::interval(every)`, `hourly(minute, second)`, `daily(hour, minute)`, `weekly(&[Weekday::Monday], hour, minute)`,
  `monthly(day, hour, minute)` or `cron("5-field expression")`. It fires in the IANA zone that you give (`chrono_tz::Tz`).
- `catch_up` (the last argument of `Schedule::new`, 1 to 2,147,483,647): after downtime, the newest `catch_up` missed fires run once each, oldest first. Older ones are skipped and counted. A missed fire of a past UTC day fires too. Only when retention deletes that day, or deleted it, is the fire refused (`ID_RANGE_CLOSED`), and the schedule goes on.
  When the worker cannot make the storage of that day, the fire is deferred: a later tick fires it, and no later fire time runs before it. So a failure that stays holds the schedule until you repair it. The log of the worker has the cause, and the metric `perennial_schedule_fires_deferred_total` counts it.
- A schedule fires a task, a durable function or a graph (`Schedule::new(name, Target::call(input), pattern, zone, catch_up)`).
  A workflow target starts the version of its type.
  Set the options on the schedule: `Schedule::new(..).priority(n).start_within(duration)` (task targets only) and `.retention(..)`.
  An option on the target call (a `delay`, a `priority`) is refused (`SCHEDULE_OPTION_NOT_FOR_TARGET`).
  A wrong code schedule is a problem of `check` and `create`: `CRON_EXPRESSION_MALFORMED`, `DURATION_NOT_WHOLE_SECONDS`, `SCHEDULE_INPUT_DOES_NOT_FIT`, `SCHEDULE_INPUT_TOO_LARGE` (the stored input has one byte more than its JSON text) or `SCHEDULE_LIMIT_KEY_INVALID`. `app.schedules().create` gives `ScheduleNotCreated` with an `InvalidCall`: `TEXT_FORM_MALFORMED` for the pattern, `INPUT_REFUSED` for an input that serde cannot encode or for an option on the target call.
  A data schedule whose target no worker registered gives a `DeployError` with `SCHEDULE_TARGET_NOT_REGISTERED`: start the worker first.
- Give the config a `.scheduler(Scheduler::new())` (or `.check_interval(..)`, 1 to 60 s) to make its worker fire schedules: the ones of the code and the ones of the database. A worker without it fires none; the command `check` gives the finding `WORKER_HAS_NO_SCHEDULER` when its definitions list one. Every worker of a service must still list every schedule of its set, because its start deletes the others. Several schedulers never fire one slot twice.
- The set name says which service owns the schedules. A worker that starts deletes only schedules of its own set. An empty set removes all of them, and definitions with no set delete nothing. A name of another set refuses the start (`SCHEDULE_NAME_OWNED_BY_OTHER_SET`).
- The list of the worker of the set that started last counts while that worker lives. After its stop, a live worker of the set writes its own list again. `perennial check --live` reports a live worker with another list (`WORKERS_DISAGREE_ON_SCHEDULES`).
- Code schedules come from `Definitions::schedules`. Data schedules come from `app.schedules().create(schedule, reason)`.
  `change(schedule, reason)` and `remove(name, reason)` work only on data schedules. `pause`, `resume`, `fire(name, fire_time, reason)`, `state(name)` and `fires(name, from, to, page)` work on both.
  A fire that made no run is a `FireRefused` with a `code` of the closed type `FireRefusalCode`.
- `SchedulePattern::fire_times(zone, start, end, limit)` lists the fire times in `[start, end)` with no database:

```rust
pub fn mondays_of_a_window() -> Result<(), Box<dyn std::error::Error>> {
    let pattern = SchedulePattern::weekly(&[Weekday::Monday], 9, 30);
    let start: Timestamp = "2027-01-01T00:00:00Z".parse()?;
    let end: Timestamp = "2027-01-20T00:00:00Z".parse()?;
    let times = pattern.fire_times(Tz::UTC, start, end, 10)?;
    let days: Vec<u32> = times.iter().map(|time| time.day()).collect();
    assert_eq!(days, vec![4, 11, 18]); // the Mondays of the window
    Ok(())
}

pub async fn enable_schedule(app: &Client, host: &str) -> Result<String, String> {
    let call = Ping::call(PingInput { host: host.to_owned() });
    let schedule = Schedule::new(format!("ping_{host}"), call, SchedulePattern::interval(Duration::from_secs(300)), Tz::UTC, 1);
    match app.schedules().create(schedule, "enabled by an operator").await {
        perennial::ScheduleCreateOutcome::ScheduleCreated { name, .. } => Ok(name),
        perennial::ScheduleCreateOutcome::ScheduleAlreadyCreated { name, .. } => Ok(name),
        perennial::ScheduleCreateOutcome::ScheduleNameTaken => Err("another schedule has this name".to_owned()),
        perennial::ScheduleCreateOutcome::ScheduleNotCreated(reason) => Err(format!("not created: {reason}")),
        perennial::ScheduleCreateOutcome::MaybeScheduleCreated(maybe) => Err(format!("not confirmed, call create again: {}", maybe.reason)),
    }
}
```

A schedule call whose reply was lost gives a `Maybe...` outcome with `SameCallReadsTheState`: the same call again is safe, and its answer says which state it found. `app.repeat` does not take it. The same `create` again answers `ScheduleAlreadyCreated` with the next fire time, and a name that has another definition answers `ScheduleNameTaken`. `next_fire_at` is `None` while the schedule is paused. A second `fire` answers `AlreadyFired` with the run of the first fire.

## Other `Config` settings

| Call | Purpose |
|---|---|
| `.telemetry(Telemetry::new().logs(LogFormat::Json).metrics(MetricsEndpoint::new(9464)).otlp_trace_endpoint("http://collector:4318/v1/traces"))` | Logs, the metrics and probe endpoint (on `localhost` unless `.host(..)` names another host), OTLP traces. The endpoint is the full URL, with its path. The default is text logs, no endpoint and no traces. |
| `.value_codec(codec)` | A type that implements `ValueCodec`: `encode(&self, data, context)` and `decode(&self, data, context)`. It encrypts or compresses stored values. Every process must use the same codec. `decode` gives `Decoded::KeyDestroyed` when the key was destroyed: the value reads as erased. A codec that cannot do its work (a key service that is away) returns `Err(CodecFailure { message })`: the call is refused with `VALUE_CODEC_REFUSED`, and the detail holds the message. Write no part of the value into it. |
| `.app_database(AppDatabase::new("billing", url, RelayWake::ListenOnDatabaseUrl))` | A separate application database. A caller transaction on it (`app.transaction_in`) writes an outbox row, and a worker relays it after the commit. Install the outbox table once with `app.ops().install_outbox("billing").await` (idempotent): without it each call is refused `DATABASE_SCHEMA_OBJECT_MISSING`. `RelayWake` is required: `ListenOnDatabaseUrl`, `ListenOnSessionUrl(url)` or `Poll(every)` (at least 100 ms). `.schema(name)` names the outbox schema. |
| `.give_up_after(Duration::from_secs(5))` | How long a call repeats a lost write or retries a passing fault before it gives `NotSent` or `MaybeSent`. `Duration::ZERO` is one try. |

```rust
use perennial::{
    AppDatabase, CodecContext, CodecFailure, Decoded, LogFormat, MetricsEndpoint, RelayWake, Scheduler, Telemetry,
    ValueCodec,
};

pub struct PassThroughCodec;

impl ValueCodec for PassThroughCodec {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Result<Vec<u8>, CodecFailure> {
        Ok(data.to_vec())
    }

    fn decode(&self, data: &[u8], _context: &CodecContext) -> Result<Decoded, CodecFailure> {
        Ok(Decoded::Bytes(data.to_vec()))
    }
}

pub fn app_with_settings(database_url: &str, billing_url: &str) -> Result<Client, InvalidConfig> {
    let telemetry = Telemetry::new()
        .logs(LogFormat::Json)
        .metrics(MetricsEndpoint::new(9464))
        .otlp_trace_endpoint("http://collector:4318/v1/traces");
    let config = Config::new(Database::new(database_url))
        .worker(full_worker())
        .scheduler(Scheduler::new().check_interval(Duration::from_secs(1)))
        .telemetry(telemetry)
        .app_database(AppDatabase::new("billing", billing_url, RelayWake::ListenOnDatabaseUrl))
        .value_codec(PassThroughCodec)
        .give_up_after(Duration::from_secs(5));
    Client::create(schedule_definitions(), config)
}
```

A real codec encrypts with a key that it derives from `context.root` (the root of the tree that holds the value).

## Commands and checks in CI

The Rust client has no installed `perennial` command. The commands come from `perennial::cli::create_and_run` in your binary (see above). A test or a program can call the library:

| Need | Call |
|---|---|
| Serve a worker | `cargo run -- worker` (form 1), or `app.serve().await` in your binary (form 2) |
| Static checks, no database | `cargo run -- check`, or `perennial::check(&definitions)` as a test of the app |
| Live checks against the database | `cargo run -- check --live`, or `app.ops().check_live().await` |
| Replay open durable runs | `app.ops().replay_test(max_runs).await` |

## Checks

`perennial::check(&definitions)` is a pure function. It runs every static rule:
definitions, retry policies, end hooks, run-limit keys, the graphs of the check inputs, and the facts that `#[perennial::workflow]` wrote for each body.
It gives `Result<CheckPassed, InvalidConfig>`.

```rust
pub fn definitions_pass_the_check() -> Result<(), String> {
    match perennial::check(&definitions()) {
        Ok(passed) => {
            assert_eq!(passed.definitions, 1);
            assert!(passed.findings.is_empty());
            Ok(())
        }
        Err(invalid) => {
            let lines: Vec<String> = invalid
                .problems
                .iter()
                .map(|problem| format!("{} [{}]: {}", problem.code.text(), problem.subject, problem.detail))
                .collect();
            Err(lines.join("\n"))
        }
    }
}
```

- `Ok(CheckPassed)` holds `definitions`, `builders_run`, `findings` and `defaults` (the options that took their default; the command prints each as a `[DEFAULT]` line). A finding is advice: it does not stop the app. Examples: `BODY_SCAN_BOUND_REACHED` (the scan could not read a body to its end), `WAIT_TARGET_NOT_NAMED` and `STOP_REQUEST_NOT_READ`. The command `check` also reads the config and adds `WORKER_HAS_NO_SCHEDULER`. A finding never refuses `create`, and the command exits with 7.
- `Err(InvalidConfig)` lists every problem in `problems`. A `ConfigProblem` has `code` (`CheckProblemCode`), `severity` (`Problem` or `Finding`), `subject`, `detail` and `location`: `ProblemLocation::AtSource(SourceLocation { file, line, column })` or `ProblemLocation::NoSource(cause)`.
- Static problems to know: `RETRY_CODE_NOT_DECLARED_BY_TASK`, `CERTAIN_CRASH_RETRY_WITHOUT_LOSS_CODES` (a policy that retries `AttemptCrashedItsChildProcess` or `AttemptPassedChildMemoryLimit` must also name `PROCESS_LOSS_CODES`),
  `RETRY_POLICY_HAS_NO_CODES`, `GRAPH_BUILDER_RAISED_ON_CHECK_INPUT`, `DEFINITION_REFERENCED_NOT_LISTED`, `WAIT_TARGETS_NOT_DECLARED`, `ERROR_CODE_RESERVED`, `SCHEDULE_OPTION_NOT_FOR_TARGET`,
  `PANIC_STRATEGY_IS_ABORT` (a build with `panic = "abort"`) and `BLOCKING_DURABLE_BODY_NEEDS_PANIC_UNWIND` (each blocking durable function under it).
  These two follow the panic strategy of the build that runs the check: a test build always unwinds, so this test does not report them; `Client::create` and the `check` command of the program's own binary do.
  A clock read in a durable body or a graph builder is a compile error in Rust, not a check problem.
- Outcomes that a body does not look at are not a check problem in Rust: the compiler refuses them. `#[perennial::task]` and `#[perennial::workflow]` deny `unused_must_use` on the body functions they own; the body scan of `#[perennial::workflow]` runs at compile time.
- `app.ops().check_live().await` reads the database: the connections of one worker against the server limit, workers that disagree on settings or modes, waiting work on an unserved route,
  the settings of a transaction pooler (`STATEMENT_TIMEOUT_OFF`, `POOLED_SESSION_LACKS_PLANNER_SETTINGS`), the identity of a remote server (`DATABASE_SERVER_IDENTITY_NOT_VERIFIED`), tasks that run alone (`TASK_RUNS_ALONE`),
  synchronous replication, idle-transaction timeout, outbox schema, schedule ownership. It gives `LiveCheckAnswer::LiveCheckPassed` or `LiveCheckReport { problems, findings, .. }`.
  Each of these four codes is a finding, so the check exits with 7 when it has no problem. A database in another container is not local for `DATABASE_SERVER_IDENTITY_NOT_VERIFIED`.
- `app.ops().replay_test(max_runs).await` replays the open durable-function runs on this build with no side effects. It gives `ReplayClean`, `ReplayFoundProblems` (runs that would quarantine, grouped by first difference) or `ReplayIncomplete`. Run it before a deploy.

## Test runtime

`TestRuntime::run` runs the engine in the test process on a real PostgreSQL test database. It has a clock that the test moves and fault switches.
A task body has the timeout, the stop request and the cancel grace that a worker gives it. These times pass in real time, not on the test clock.
Use a database that holds nothing else: `run` makes a fresh schema, refuses a production schema (`TEST_DATABASE_IS_PRODUCTION`)
and a database that another live runtime holds (`TEST_DATABASE_IN_USE`, a `TransientError`: wait until that runtime ends, or use another database). The runtime exists only inside the scope: `run` drops the schema after the body ends, also after an early `?`.
Registered task bodies run in the test process, with no child process.

| Call | Meaning |
|---|---|
| `TestRuntime::run(definitions, TestSettings::new(url), async \|rt\| { .. }).await` | The scope. It gives the answer of the body, as `Result<T, E>` with `E: From<TestRuntimeReason>`. |
| `TestSettings::new(url).wake_up_crash_limit(n).give_up_after(d)` | The settings of the runtime. |
| `rt.app()` | A `&Client`. Send, start, signal, wait and read as in production. |
| `rt.run_next().await` | Run one due item (an attempt, a wake-up, a timer, a schedule fire). `Ok(NextItem::ItemRan)` or `Ok(NextItem::NothingDue)`. |
| `rt.run_until_idle(max_items).await` | Run every due item (1 to 1,000,000 items). `Ok(steps)`. It gives `Err` with `ITEM_LIMIT_REACHED` when it ran `max_items` items and did not yet find that nothing is due: give more than the count of due items. |
| `rt.clock().advance(by).await` | Move the database clock. Due timers fire at the next step. `rt.clock().now().await?` reads it. |
| `rt.crash_at(CrashPoint::X)` | The next pass that reaches the point dies as a process crash would. A fresh worker recovers. One point is armed at a time: a second call replaces the first. |
| `rt.lose_worker().await` | Lose the worker with its claims. The next step recovers as a new worker. |
| `rt.lose_next_reply(CallName::Send)` | Commit the next call and lose its reply. The library repairs it inside the call. Each arm stands for one call: arm it again before each later call of that name. |
| `rt.lose_reply_until_give_up(CallName::Send)` | Commit the next call and lose every reply until `give_up_after` passes. The app sees the `Maybe` outcome. A fault that is armed and never happens is a defect at the end of the runtime. |
| `rt.with_body::<Task, _, _>(stand_in)` | Replace a task body in this runtime with a stand-in closure. `with_blocking_body`, `with_database_step_body` and `with_blocking_database_step_body` are the other forms. |

A crash point is a place where the engine can die: `AfterSendCommit`, `AfterClaimCommit`, `AfterBeginCommit`, `ChildProcessDiesInBody`, `BeforeEndCommit`, `AfterEndCommit`,
the commits of a wake-up, `AfterQuarantineCommit`, and others. See `CrashPoint`.
A body that panics inside the scope does not close the runtime: its schema stays in the test database. A client that the body keeps past its end is a defect.
Test the failures that production will cause: a retry after a crash, a reply lost after a commit, a timer that fires after a restart.

```rust
use perennial::{BuiltInCode, CallName, CrashPoint, PROCESS_LOSS_CODES, Retry, SendOutcome, TestRuntime, TestSettings, WaitAnswer};

pub struct Square;

#[perennial::task]
impl Task for Square {
    const NAME: &'static str = "square";
    type Input = PingInput;
    type Output = u64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        let retry = Retry::fixed(2, Duration::from_secs(1))
            // A crash can come after an effect of the body: name these codes only for a body that can run twice.
            .on_built_in(&[BuiltInCode::AttemptCrashedItsChildProcess])
            .on_built_in(PROCESS_LOSS_CODES);
        TaskSpec::new(Execution::Shared, Duration::from_secs(30)).retry(retry)
    }

    async fn run(_attempt: Attempt, input: PingInput) -> Result<u64, AttemptStop<NoError>> {
        let length = input.host.len() as u64;
        Ok(length * length)
    }
}

pub async fn run_crash_and_lost_reply_example(database_url: &str) -> Result<(), Box<dyn std::error::Error>> {
    let definitions = Definitions::new().task::<Square>();
    TestRuntime::run(definitions, TestSettings::new(database_url), async |rt| -> Result<(), Box<dyn std::error::Error>> {
        let app = rt.app();
        rt.crash_at(CrashPoint::ChildProcessDiesInBody);
        let run = match app.send(Square::call(PingInput { host: "abc".to_owned() })).await {
            SendOutcome::Sent(sent) => sent.run,
            other => return Err(format!("expected Sent, got {other:?}").into()),
        };
        rt.run_until_idle(50).await?;
        // the crashed attempt waits for its retry
        let first = app.wait(&run, Duration::ZERO).await?;
        assert!(matches!(first, WaitAnswer::StillOpen(_)));
        rt.lose_worker().await?;
        rt.clock().advance(Duration::from_secs(2)).await?;
        rt.run_until_idle(50).await?;
        let WaitAnswer::Completed(squared) = app.wait(&run, Duration::ZERO).await? else {
            return Err("the run is still open".into());
        };
        assert_eq!(squared, 9);

        rt.lose_next_reply(CallName::Send);
        // the library repeated the lost write with the same run id
        match app.send(Square::call(PingInput { host: "abcd".to_owned() })).await {
            SendOutcome::Sent(_) => {}
            other => return Err(format!("expected Sent, got {other:?}").into()),
        }
        Ok(())
    })
    .await
}
```
