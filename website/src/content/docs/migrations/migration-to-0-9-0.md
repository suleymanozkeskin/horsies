---
title: Migrating to 0.9.0
section: python
summary: What to change to move a Python program from 0.8.2 to 0.9.0 - the new model of definitions, outcomes and workers, the renamed settings, the commands that are gone, and what happens to the database.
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
| `WorkerProfile`, `worker_profiles` | `Worker(name, shared_async=, shared_thread=, isolated=, workflows=)` |
| `.send()` returns a result; `handle.get()` waits | `await app.send(...)` returns `Sent`, `NotSent` or `MaybeSent`. `await app.wait(run, max_wait=)` returns `Completed`, `NotCompleted`, `StillOpen` or `NotRead`. |
| `RetryPolicy` | `Retry.exponential(...)`, `Retry.fixed(...)`, `Retry.none()` with `on=` |
| `TaskNode`, `WorkflowSpec` | `@horsies.graph(...)` with a builder over `GraphBuilder`, and `@horsies.durable_function(...)` |
| `PostgresConfig` | `Database(url=, pool_size=, ...)`. See [Database Config](/horsies/configuration/broker-config/). |
| `RecoveryConfig` (`running_stale_threshold_ms`, ...) | `Worker(claim_lease=, beat_interval=, self_stop_after=, liveness_margin=)`. See [Heartbeats & Recovery](/horsies/workers/heartbeats-recovery/). |
| `queue_retention`, `AppConfig.retention` | `retention=Retention.days(n)` on a definition or a call, and `Definitions(default_retention=)`. See [Retention Config](/horsies/configuration/retention-config/). |
| `QueueMode.CUSTOM`, `max_concurrency` | `Queue(name, priority=, cap=Cap.at_most(n))`. See [Concurrency](/horsies/workers/concurrency/). |
| `cluster_wide_cap` | `Cluster(cluster_cap=Cap.at_most(n))` in `Worker` |
| `prefetch_buffer` in `AppConfig` | `Worker(prefetch_buffer=n)` |
| `@app.on_child_start` | `Worker(child_process_start=ChildProcessStart(function, max_duration=))`. See [Child-Process Hooks](/horsies/workers/child-process-hooks/). |
| `@app.on_event(EventType)` | `app.ops.on_notice(handler)`, and `app.feed` for events that must not be lost. See [Event Handlers](/horsies/workers/event-handlers/). |
| `send_in`, `send_in_async`, `AppTransaction` | `app.transaction(connection)`. See [Send in Your Transaction](/horsies/operations/send-in-your-transaction/). |
| Test helpers that call a task directly | `TestRuntime`. See [Testing](/horsies/operations/testing/). |

## Commands

| 0.8.2 | 0.9.0 |
|-------|-------|
| `horsies worker <app> --profile <name>` | `horsies worker <app>`. The worker comes from `Worker` of the app. `--profile` and `--log-level` are gone. Set the log format with `Telemetry(logs=LogFormat.JSON)`. |
| `horsies scheduler <app>` | The scheduler runs inside the worker: `AsyncHorsies.create(..., scheduler=Scheduler())`. |
| `horsies web <app>` | `app.ops.web_ui(allow_commands=False)` gives an ASGI app that you mount. |
| `horsies check <app>` | `horsies check <app>` and `horsies check <app> --live`. Exit codes: 0, 1 findings, 2 problems, 3 transient, 4 bad arguments, 5 import raised. |
| `horsies upgrade` | None. The first worker of a build installs the schema. |

## The Database

0.9.0 keeps its tables in the PostgreSQL schema `horsies` and uses its own migration chain. It does not read the tables of 0.8.2, and it does not change them. A database that 0.8.2 used holds no `horsies` schema, so the first 0.9.0 worker installs one next to the old tables.

- Drain the runs of 0.8.2 before you stop its workers. 0.9.0 does not run them.
- Use a new database for 0.9.0 when you want to drop the old tables at once.
- A schema that 0.9.0 refuses names its cause: `DATABASE_SCHEMA_NOT_OWN_CHAIN` (a `horsies` schema that is not the chain of this build), `DATABASE_SCHEMA_NEWER_THAN_CLIENT` (a build that is older than the schema), `DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT` (a migration text that was edited).
- A migration that needs a newer minimum build waits while older workers are live: `SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS`. Stop those workers, then start the new one.

## Upgrade Order

1. Stop the producers of 0.8.2.
2. Let the 0.8.2 workers finish the open runs, then stop them.
3. Change the code with the tables above. Run `horsies check <app>` and fix each refusal.
4. Start the 0.9.0 workers. The first one installs the schema.
5. Start the 0.9.0 producers.

## Next Steps

- [Getting Started](/horsies/quick-start/getting-started/)
- [Choosing an Execution Mode](/horsies/workers/execution-modes/)
- [Changelog](/horsies/changelog/)
