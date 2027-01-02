---
title: Configuring Perennial
summary: Build the client from Definitions and Config, define queues and retention, and choose the worker process groups of the app.
related: [getting-started, 02-producing-tasks, ../configuration/app-config, ../workers/worker-setup]
tags: [rust, quickstart, configuration, queues, Config, Definitions, Worker]
---

# Configuring Perennial

The settings of a Rust app are two values: `Definitions` lists the tasks, workflows and code schedules, and `Config`
holds the database, the worker and the other settings. `Client::create(definitions, config)` checks both without I/O
and gives a client.

## Definitions and Config

<!-- rust-check: skip partial -- SendWelcomeEmail stands for a task that the app defines -->
```rust
use std::time::Duration;

use perennial::{
    Cap, Client, Config, Database, Definitions, Execution, InvalidConfig, Queue, Retention, Task,
    SharedAsyncProcesses, SharedProcessSpec, Worker, WorkflowPolicy,
};

pub const PAYMENTS: Queue = Queue::new("payments", 10);
pub const NOTIFICATIONS: Queue = Queue::new("notifications", 30).cap(Cap::AtMost(4));

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<SendWelcomeEmail>()
        .default_retention(Retention::days(7))
}

pub fn build_app(database_url: &str) -> Result<Client, InvalidConfig> {
    let processes = SharedAsyncProcesses::new(SharedProcessSpec {
        count: 2,
        seats_per_process: 32,
        max_drain_time: Duration::from_secs(30),
    });
    let worker = Worker::new("main-worker")
        .shared_async(processes)
        .workflows(WorkflowPolicy::new(3));
    let config = Config::new(Database::new(database_url)).worker(worker);
    Client::create(definitions(), config)
}
```

- `Definitions::new().task::<T>()` adds a queued task. `.blocking_task::<T>()`, `.database_step_task::<T>()`, `.durable_function::<T>()`, `.graph::<T>()` and `.schedules(ScheduleSet::new(name).schedule(schedule))` add the other kinds. A definition that another definition uses must be listed: `check` and `create` refuse it otherwise.
- `Definitions::default_retention(Retention::days(7))` sets the retention of every definition that chose none. The default is 7 days.
- `Client::create` checks the config and the definitions and gives `Ok(client)` or `Err(InvalidConfig)` with every problem in `invalid.problems`, each with its place in the code. A client with no `worker` only sends, reads and commands; a client with a `worker` can also `serve()`.
- `Database::new(url)` accepts builder calls including `.pool_size(n)`, `.acquire_timeout(duration)`, `.recycle_after(duration)`, `.close_idle_after(idle_close)`, `.tcp_user_timeout(duration)`, `.log_statements(bool)` and `.pooler_session_url(url)` for a direct listener session URL behind a transaction pooler.
- `app.close().await` closes the connections. There is no close on drop.

## Queues and Retention

A task names its queue in its spec with `.queue(PAYMENTS)`. A queue has a name and a priority from 1 (highest) to 100;
`.cap(Cap::AtMost(n))` bounds the work claimed or running at once on it. `Queue::DEFAULT` is the default: name
`default`, priority 50, no cap.

Retention is set per definition with `Retention::days(n)` (1 to 18,250) or `Retention::forever()`. A task spec can
also set `.publish(PROGRESS)` for a named published value and `.run_limit(limit)` for an open-run bound. A send or
start with no `.retention(..)` carries none; the core takes the registered definition's class. A send or a
start with a class that no worker registered is refused (`RETENTION_CLASS_NOT_REGISTERED`). See
[Defining Tasks](/perennial/rust/tasks/defining-tasks/).

## Workers

The worker process groups are chosen by `Config::worker(worker)`:

| Group | Runs | Settings |
|---|---|---|
| `SharedAsyncProcesses` | `Execution::Shared` with `impl Task` | `SharedProcessSpec { count, seats_per_process, max_drain_time }` |
| `SharedThreadProcesses` | `Execution::Shared` with `impl BlockingTask` | `SharedProcessSpec { count, seats_per_process, max_drain_time }` |
| `IsolatedProcesses` | `Execution::Isolated` | `IsolatedProcesses::new(count)` |

`Worker::new(name).shared_async(..)` adds a shared async group; `.shared_thread(..)` and `.isolated(..)` add the
other groups. A worker needs a group for each mode that a served task uses, or an isolated group, which serves a task
of every mode (`WORKER_HAS_NO_SEAT_FOR_TASK_MODE`). When
`Definitions` holds a workflow, the worker also needs `.workflows(WorkflowPolicy::new(wake_up_crash_limit))`. A wake-up is one turn in which a worker moves a workflow run forward, and `wake_up_crash_limit` is the count of failed wake-ups in a row that quarantines one run. A quarantined run runs no wake-up until `app.unblock` after a fix of the cause.

Other `Config` calls are `.scheduler(..)`, `.telemetry(..)`, `.app_database(..)`, `.value_codec(..)`,
`.refuse_sends_and_starts()` and `.give_up_after(duration)`. A `duration` is `std::time::Duration`; all lengths are
whole microseconds. See [App Config](/perennial/rust/configuration/app-config/) for the full reference.

## The Next Step

Continue with [Producing Tasks](/perennial/rust/quick-start/02-producing-tasks/).
