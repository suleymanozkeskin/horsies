---
title: Worker Setup
summary: Configure the child process groups of a Worker, its process limits, workflow policy and child start hook, and run it with serve from your own binary.
related: [../configuration/app-config, ../cli, ../../workers/worker-architecture, ../../workers/child-process-hooks]
tags: [rust, workers, Worker, SharedAsyncProcesses, SharedThreadProcesses, IsolatedProcesses, WorkflowPolicy, serve]
---

# Worker Setup

A `Worker` is the value of `Config::worker(worker)`. It names up to three groups of child processes, the limits of the
processes and the workflow policy. `app.serve().await` runs the worker of a client that has one. A client with no
worker only sends, reads and commands.

The name of a worker is a free text of 1 to 255 bytes with no control character, such as a line feed.
`Client::create` refuses another length with `NAME_INVALID` and a control character with `NAME_TEXT_INVALID`.

## Build a Worker

```rust
use std::time::Duration;

use perennial::{
    ChildProcessStart, ChildStartFailure, IsolatedProcesses, ParentCpu, SharedAsyncProcesses,
    SharedProcessSpec, SharedThreadProcesses, Worker, WorkflowPolicy,
};

pub fn warm_up() -> Result<(), ChildStartFailure> {
    Ok(())
}

pub fn build_worker() -> Worker {
    let async_seats = SharedProcessSpec { count: 1, seats_per_process: 32, max_drain_time: Duration::from_secs(30) };
    let thread_seats = SharedProcessSpec { count: 1, seats_per_process: 8, max_drain_time: Duration::from_secs(30) };
    Worker::new("main-worker")
        .shared_async(SharedAsyncProcesses::new(async_seats).recycle_after_count(10_000))
        .shared_thread(SharedThreadProcesses::new(thread_seats))
        .isolated(IsolatedProcesses::new(2).recycle_after_count(1_000))
        .workflows(WorkflowPolicy::new(3).wake_up_time_limit(Duration::from_secs(60)))
        .child_process_start(ChildProcessStart::new(warm_up, Duration::from_secs(10)))
        .parent_cpu(ParentCpu::Shared)
}
```

| Group | Runs | Settings |
|---|---|---|
| `SharedAsyncProcesses` | `Execution::Shared` with `impl Task` | `SharedProcessSpec { count 1 to 1,024, seats_per_process 1 to 1,000, max_drain_time }` |
| `SharedThreadProcesses` | `Execution::Shared` with `impl BlockingTask` | `SharedProcessSpec { count, seats_per_process 1 to 256, max_drain_time }` |
| `IsolatedProcesses` | `Execution::Isolated` | `IsolatedProcesses::new(count)`, count 1 to 1,024 |

- `max_drain_time`: when a body does not stop, its child process takes no new run, and the worker kills the child after this time at the latest. It kills it earlier when only stuck runs remain.
- A worker needs at least one group (`WORKER_HAS_NO_CHILD_PROCESSES`) and a group for each mode that a served task uses (`WORKER_HAS_NO_SEAT_FOR_TASK_MODE`). An isolated group serves a task of every mode.
- A worker needs `.workflows(WorkflowPolicy::new(wake_up_crash_limit))` when `Definitions` holds a workflow (`WORKFLOW_POLICY_MISSING`). `wake_up_crash_limit` is the count of failed wake-ups that quarantines a run (1 to 1,000). These count: a crash of the child process alone, a blocked event loop, the wake-up time limit in the code of the run, a body that does not stop, a statement that the database refuses for a cause that stays, a stored row or an answer of the database that breaks its contract, and a value codec that fails on the value that ends the run. A stored value that does not decode into its declared type quarantines the run at once, at every limit. A stop, a lost worker and a database failure that can clear (such as 40P01 or 40001) do not count. A wake-up that ran well sets the count to 0. See [What Counts Toward the Crash Limit](/perennial/workers/worker-architecture/#what-counts-toward-the-crash-limit). `.wake_up_time_limit(..)` is 60 s, `.wake_up_time_slice(..)` 10 s and `.linger(..)` 2 s; the slice plus the linger must be below the time limit.
- Each group has `.recycle_after_count(attempts)` and `.recycle_above_memory_bytes(bytes)`. A shared group has `.database_step_connections(per_process)`: not set, it follows the definitions; 0 disables database steps, and the check refuses a workflow that runs one on the group (`WORKER_HAS_NO_DATABASE_STEP_CONNECTIONS`).
- `Definitions::cluster(Cluster::new()..)` holds the settings of the whole database: `stored_value_limit` (8 MiB; `StoredValueLimit::AtMostBytes(n)`, or `StoredValueLimit::LargestStorable` for no limit of your own), `repeat_records` 1 day, `worker_snapshots` 7 days, `incident_records` 30 days, `batches_at_once` 4, `lock_entries_for_other_apps` 1,000, `suspected_tasks` (`SuspectedTasks::TestAlone`; `SuspectedTasks::KeepShared` keeps a suspected task on shared seats) and `cluster_cap` (`Cap::Unlimited`). A live worker with other settings is a finding of the live check.
- `.parent_cpu(ParentCpu::Shared)` is the default. `ParentCpu::OwnCore` gives the parent process a CPU core of its own on Linux. With `ParentCpu::OwnCore`, give the runtime of your program 2 worker threads: `#[tokio::main(worker_threads = 2)]`, or `TOKIO_WORKER_THREADS=2` in the environment, which also works for `perennial::cli::create_and_run`. The worker runs on this runtime, and all threads of its process share that one core.

## Pools and Timing

- `Database::new(url)` takes `.pool_size(n)` (default 15): the most connections of the pool for the calls of your own code. The other builder calls are `.acquire_timeout(duration)` (30 s), `.recycle_after(duration)` (30 minutes), `.close_idle_after(idle_close)` (10 minutes), `.tcp_user_timeout(duration)` (30 s), `.pooler_session_url(url)` and `.log_statements(bool)` (off). The worker process and its child processes have their own pools: see [Connections of a Worker](/perennial/workers/worker-architecture/#connections-of-a-worker). A child process of a worker with no workflow opens no database connection: the calls of an attempt go through the worker process.
- Worker timing, all with defaults: `claim_lease` 60 s, `beat_interval` 30 s, `self_stop_after` 120 s, `liveness_margin` 30 s, `shutdown_wait_limit` 25 s and `prefetch_buffer` 0 (none). `prefetch_buffer` is not compatible with `Cluster::cluster_cap` (`CLUSTER_CAP_WITH_PREFETCH`).
- `app.ops().drain_worker(&worker_id, reason).await` asks a running worker to finish its running work and claim nothing new. The worker reads the request at its next beat, up to `beat_interval` later. Running work then has up to `shutdown_wait_limit` to finish. A body that still runs then ends with `ATTEMPT_LOST_AT_WORKER_SHUTDOWN`. An attempt is released with no failure and no retry only when its body ends with the `WorkerDraining` stop request.

## Child Start Hook

`ChildProcessStart::new(hook, max_duration)` registers one hook that runs in every child process when it starts. The
hook does quick process-local setup only and must return before `max_duration`. It returns `Ok(())` when the child is
ready, or `Err(ChildStartFailure { message })` when it is not. A hook that fails, panics or overruns fails the child
start, and the worker records the refusal (`CHILD_START_HOOK_FAILED`) with the message. The child runs `main` of your binary first, so building the client
in `main` prepares the child as every child does. See [Child-Process Hooks](/perennial/workers/child-process-hooks/).

## Run the Worker

<!-- rust-check: skip partial -- build_app is defined on the configuring page -->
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

- The Rust client has no installed command-line tool: the worker is your own binary and calls `app.serve().await`. A binary that wants the standard `worker` and `check` commands calls `perennial::cli::create_and_run(definitions, config)` in a plain `fn main`. See [CLI Reference](/perennial/rust/cli/).
- The first `SIGINT` or `SIGTERM` starts a stop: the worker drains its running work, and `serve` returns. Give the process supervisor a stop time of at least the stop grace that the worker logs at its start (287 s with the default times). For a shorter stop time, set `shutdown_wait_limit` so that the drain and the steps after it fit. The worker then ends each body that still runs with `ATTEMPT_LOST_AT_WORKER_SHUTDOWN` before the kill. See [Restart Settings](/perennial/workers/worker-architecture/#restart-settings) and the [Deploy Checklist](/perennial/operations/deploy-checklist/). From the first `serve` on, the two signals no longer end the process by themselves, also after `serve` returned. End `main` after `serve`, as above, or handle the signals in your own code.
- A task body never runs in the worker process. The worker starts the same binary again as a child process, with child arguments. `Client::create` detects child mode. Each child runs `main` again, up to `serve` or `perennial::cli::run`, and never comes back from there. Everything before that call runs in the worker and in every child, also after `Client::create`. Put a migration into a command of its own, and run it before the worker. For work that only the worker process may do, check that the process is no child: a child has `std::env::args().nth(1).as_deref() == Some("--perennial-child")`. Code after `serve` runs only in the worker process.
- A child whose `main` ends after `Client::create` and before `serve` or `perennial::cli::run` tells the worker why: the problems of a refused `Client::create`, the last panic, or that the program ended. The worker writes this cause in its log. After the last try, `serve` gives the `DeployError` `CHILD_BOOT_ATTEMPTS_EXHAUSTED` with the same cause. A child that ends by a signal, by `abort`, or before its first `Client::create` gives its exit status only.
- A program serves one client. Each child runs the program again and compares its definitions with the ones of the worker. A child that serves other definitions takes no run, and the worker names the first definitions and fields that differ in the same `DeployError`.
- Run the deployed worker and the sender from the same `Definitions`. A worker serves every queue of its definitions.
- The shared [Worker Architecture](/perennial/workers/worker-architecture/), [Choosing an Execution Mode](/perennial/workers/execution-modes/) and [Heartbeats & Recovery](/perennial/workers/heartbeats-recovery/) pages describe how the worker claims, renews and recovers runs. The client settings are on [App Config](/perennial/rust/configuration/app-config/).
