---
title: Migrating to 0.9.0
section: python
summary: What to change to move a program from 0.8.2 to 0.9.0 - the new model of definitions, outcomes and workers, the renamed settings, the commands that are gone, and what happens to the database.
related: [../changelog, migration-to-0-8-2, ../quick-start/getting-started, ../workers/execution-modes, ../configuration/app-config]
tags: [migration, 0.9.0, breaking-changes, renames, database]
---

# Migrating to 0.9.0

0.9.0 is a new API on a new engine. It adds durable functions beside graphs, one engine for both forms, three execution modes per task and workflow, caller transactions with an outbox, and a test runtime. A 0.8.2 program does not run on 0.9.0 without changes. No old name stays as an alias.

## The Model Changes

| 0.8.2 | 0.9.0 |
|-------|-------|
| One `AppConfig` and a decorated app: `app = Horsies(config)`, `@app.task` | Plain definitions, `Definitions(tasks=..., workflows=...)`, and an app that is built from them: `AsyncHorsies.create(definitions, database=..., worker=...)` |
| `@app.task("name", ...)` | `@horsies.task("name", execution=, timeout=)`. The three arguments are required. |
| `TaskResult[T, TaskError]`, `TaskError` with a free code | `TaskResult[T, E]` with declared errors: `class CardDeclined(horsies.Error, code="CARD_DECLINED")`. A body returns `Ok(value)` or `Err(error)`. |
| `timeout_ms` | `timeout=timedelta(...)`, 1 s to 49.7 days |
| `execution=Execution.SHARED_ASYNC`, `SHARED_THREAD` or `ISOLATED` | `execution=Execution.SHARED` or `Execution.ISOLATED`. The kind of the body (`async def` or `def`) chooses the seat. See [Choosing an Execution Mode](/horsies/workers/execution-modes/). |
| `WorkerProfile`, `worker_profiles` | `Worker(name, shared_async=, shared_thread=, isolated=, workflows=)`. There is no `preload` option: each child process is a new process that imports the app, and no child ends with exit code 76 |
| `.send()` returns a result; `handle.get()` waits | `await app.send(...)` returns `Sent`, `NotSent` or `MaybeSent`. `await app.wait(run, max_wait=)` returns `Completed`, the declared error, `NotCompleted`, `StillOpen` or `NotRead`. |
| `RetryPolicy` | `Retry.exponential(...)`, `Retry.fixed(...)`, `Retry.none()` with `on=` |
| `TaskNode`, `WorkflowSpec` | `@horsies.graph(...)` with a builder over `GraphBuilder`, and `@horsies.durable_function(...)` |
| `PostgresConfig` | `Database(url=, pool_size=, ...)`. `pool_size` is the most connections of the pool: put `pool_size` + `max_overflow` of the old config into it (15 with the old defaults, which is the new default). See [Database Config](/horsies/configuration/broker-config/). |
| `RecoveryConfig` (`running_stale_threshold_ms`, ...) | `Worker(claim_lease=, beat_interval=, self_stop_after=, liveness_margin=)`. See [Heartbeats & Recovery](/horsies/workers/heartbeats-recovery/). |
| `queue_retention`, `AppConfig.retention` | `retention=Retention.days(n)` on a definition or a call, and `Definitions(default_retention=)`. The default is 7 days; 0.8.2 kept records 30 days (`standard_30d`). To keep 30 days, set `Definitions(default_retention=Retention.days(30))`. See [Retention Config](/horsies/configuration/retention-config/). |
| `cancel_grace_ms`; an `ISOLATED` task with none was never killed after a cancel | `cancel_grace=` (default 5 s) and `on_stop_request=`. An `ISOLATED` task is killed 5 s after a stop request (`OnStopRequest.KILL_AFTER_GRACE`). Set `on_stop_request=OnStopRequest.LEAVE_TO_BODY` to keep the cooperative cancel; the body reads the stop request. |
| `ScheduleConfig(schedules=[TaskSchedule(...)])` | `Definitions(schedules=[Schedule(...)])`. The worker runs the scheduler. See [Schedule Config](/horsies/scheduling/schedule-config/). |
| `with_options(idempotency_key=...)` | `Once(key, keep=)` or `Once.forever(key)` on a keyed send. See [Sending Tasks](/horsies/tasks/sending-tasks/). |
| `QueueMode.CUSTOM`, `max_concurrency` | `Queue(name, priority=, cap=Cap.at_most(n))`. See [Concurrency](/horsies/workers/concurrency/). |
| `cluster_wide_cap` | `Cluster(cluster_cap=Cap.at_most(n))` in `Worker` |
| `prefetch_buffer` in `AppConfig` | `Worker(prefetch_buffer=n)` |
| `@app.on_child_start` | `Worker(child_process_start=ChildProcessStart(function, max_duration=))`. See [Child-Process Hooks](/horsies/workers/child-process-hooks/). |
| `@app.on_event(EventType)` | `app.ops.on_notice(handler)` with a `def` function (an `async def` function is refused), and `app.feed` for events that must not be lost. See [Event Handlers](/horsies/workers/event-handlers/). |
| No 0.8.2 form | `app.transaction(connection)`. See [Send in Your Transaction](/horsies/operations/send-in-your-transaction/). |
| Test helpers that call a task directly | `TestRuntime`. See [Testing](/horsies/operations/testing/). |

## Commands

| 0.8.2 | 0.9.0 |
|-------|-------|
| `horsies worker <app> --profile <name>` | `horsies worker <app>`. The worker comes from `Worker` of the app. `--profile` and `--log-level` are gone. Set the log format with `Telemetry(logs=LogFormat.JSON)`. Set the log level with the Python `logging` module; see [Logs](/horsies/observability/logs/). |
| `horsies scheduler <app>` | The scheduler runs inside the worker: `AsyncHorsies.create(..., scheduler=Scheduler())`. |
| `horsies web <app>` | `app.ops.web_ui(allow_commands=False)` gives an ASGI app that you mount. |
| `horsies metrics` | `Telemetry(metrics_port=)` serves the metrics from the worker. |
| `horsies check <app>` | `horsies check <app>` and `horsies check <app> --live`. Exit codes: 0, 1 findings, 2 problems, 3 transient, 5 import raised, 64 bad arguments. |
| Worker exit codes | 0 stopped, 1 configuration or definition check failed, 2 no worker profile, 3 incompatible schema, registration or permissions, 4 database unreachable at start, 5 stopped itself before its lease expired, 6 module import failed, 64 wrong command line. A newer schema that refuses a start or stops a running worker exits 3. |

The first worker of a build installs the schema. There is no `upgrade` command.

`horsies get-docs` refuses a `.horsies-docs` folder that 0.8 wrote, because that copy has no list of its files. Remove the folder once, then run the command again.

## The Database

0.9.0 keeps its tables in the PostgreSQL schema `horsies` and uses its own migration chain. It does not read the tables of 0.8.2, and it does not change them. A database that 0.8.2 used holds no `horsies` schema, so the first 0.9.0 worker installs one next to the old tables. The install runs when the database has no `horsies` schema or an empty one.

- Drain the runs of 0.8.2 before you stop its workers. 0.9.0 does not run them.
- Use a new database for 0.9.0 when you want to drop the old tables at once.
- A schema that 0.9.0 refuses names its cause: `DATABASE_SCHEMA_NOT_OWN_CHAIN` (a `horsies` schema that is not the chain of this build), `DATABASE_SCHEMA_NEWER_THAN_CLIENT` (a build that is older than the schema), `DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT` (a migration text that was edited).
- A migration that needs a newer minimum build is refused while older workers are live: `SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS`. Nothing changes. Stop those workers, then start the new one.
- A PostgreSQL server below version 16 is refused with `DATABASE_SERVER_VERSION_UNSUPPORTED`. 0.8.2 supported 14 and 15.

## Upgrade Order

1. Upgrade PostgreSQL 14 or 15 to 16, 17 or 18.
2. Stop the producers and the schedulers of 0.8.2. A running 0.8.2 scheduler keeps sending while the workers drain.
3. Let the 0.8.2 workers finish the open runs, then stop them.
4. Change the code with the tables above. Start the worker from a script file, a module or the `horsies worker` command: `serve()` refuses `python -c`, a script from standard input and an interactive interpreter (`WORKER_ENTRY_NOT_RERUNNABLE`), because each child process runs the command line of its worker again.
5. Send the exact type that each task declares. The encode refuses a member that the type does not name, and the reader refuses `7.0` for an integer and a repeated key in stored JSON.
6. Set `idle_in_transaction_session_timeout` on the server above 0 and below the wake-up time limit (60 s by default). A frozen worker holds its locks until the server ends its session.
7. Run `horsies check <app>` and fix each refusal. Run `horsies check <app> --live` and fix each PROBLEM, for example `IDLE_TRANSACTION_TIMEOUT_OFF`.
8. Update each supervisor that reads worker exit codes. Do not restart on 1, 2, 3, 6 or 64 until the configuration, the code, the schema or the build changes.
9. Start the 0.9.0 workers. The first one installs the schema.
10. Start the 0.9.0 producers.

## TypeScript and Rust Programs

The model changes above apply to every client: `Definitions`, `create`, outcomes instead of raises, and declared errors.

- TypeScript: the `h` schemas replace zod. Rewrite each zod schema with `h`; `z.date()` becomes `h.instant()`. Declare definitions with `defineTask`, `defineError`, `defineDurableFunction`, `defineGraph` and `defineSignal`. Use `app.inTransaction(connection, body)` for a caller transaction. The lint rule `horsies/no-dropped-result` flags a dropped outcome.
- Rust: put `#[horsies::task]` above every `impl Task` and `impl BlockingTask`, and `#[horsies::workflow]` on a graph or durable function. Build the app with `Client::create`. Call `horsies::cli::run(client)` from `fn main` to get `worker` and `check`. Write a deliberate discard as `let _ = ...`.

## Next Steps

- [Getting Started](/horsies/quick-start/getting-started/)
- [Choosing an Execution Mode](/horsies/workers/execution-modes/)
- [Changelog](/horsies/changelog/)
