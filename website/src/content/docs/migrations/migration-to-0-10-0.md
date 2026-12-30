---
title: Migrating to 0.10.0
section: site
summary: What to change to move a Python, TypeScript or Rust program from 0.9.0 to 0.10.0 - the stop of all 0.9.0 processes before the upgrade, the database migration, the new error code of an attempt that its worker does not hold, and the Rust log filters that name a module of the core.
related: [../changelog, migration-to-0-9-0, ../operations/upgrading-the-release-line, ../operations/deployment-topology, ../workers/heartbeats-recovery]
tags: [migration, 0.10.0, breaking-changes, database]
---

# Migrating to 0.10.0

0.10.0 has one database migration, and no 0.9.0 process works on the database after it. The runs, the results and the schedules in the database stay. Your definitions keep their form.

Runs that retention was removing at the time of the migration can be found again until the next retention pass removes them.

## Upgrade Order

1. Change the range of the package: `perennial-engine~=0.10.0` in Python, `"~0.10.0"` in TypeScript and Rust.
2. Add the new error code where your code lists every built-in code. See [The New Error Code](#the-new-error-code).
3. Stop every 0.9.0 worker. To drain them, see [Drain the Workers of the Old Build](/perennial/operations/upgrading-the-release-line/#drain-the-workers-of-the-old-build).
4. Stop every 0.9.0 app: each process that sends, starts, waits or reads. The migration does not check this step. See [An App That Still Runs](#an-app-that-still-runs).
5. Start one 0.10.0 worker. It installs the migration.
6. Start the other 0.10.0 workers and the apps.

An order that is not kept has these answers:

| Case | Answer |
|------|--------|
| A 0.10.0 worker starts while a 0.9.0 worker lives | It refuses to start: `SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS`. The database does not change. |
| A 0.9.0 worker or app connects after the migration | It is refused: `DATABASE_SCHEMA_NEWER_THAN_CLIENT`. |
| A 0.10.0 app that does not install connects before the migration | It is refused: `DATABASE_SCHEMA_OLDER_THAN_CLIENT`. |

**There is no way back to 0.9.0 on the same database.** Make a backup before step 5. A 0.9.0 process works on the restored backup, which does not have the runs of the time after it.

### An App That Still Runs

The migration refuses to run while a 0.9.0 worker lives. It does not see a 0.9.0 app. An app that is connected when the migration commits is stopped later:

- **A new call** reads the version of the database at its start, at most once in 30 seconds for each app. The first read after the migration refuses that call and each later call: `DATABASE_SCHEMA_NEWER_THAN_CLIENT`. The calls before that read run.
- **A call that already runs**, such as a long wait, does not read the version again. It runs to its end.

Such a call can meet a run that a 0.10.0 worker ended with the new error code `ATTEMPT_LOST_NOT_HELD_BY_WORKER`. 0.9.0 does not know this end:

| Call of the 0.9.0 app | What it gets |
|------|--------|
| The state, the attempts or the wait of the task run | A defect: `PerennialDefect` in Python and TypeScript, a panic in Rust. |
| The read of the step (`step`) | `NotRead` with the code `RUN_ERROR_CODE_UNKNOWN`. |
| A read of the event feed, with the event that the task run ended | The event, with a wrong class: the cause is a declared error of your task (`DeclaredErrorCode`) and not a built-in code. |
| A read of the event feed, with the event of an attempt that is retried or of a wake-up that ended in this way | A defect. The read gives no event. |

The run and its events are correct in the database, and a 0.10.0 app reads them.

## The New Error Code

`ATTEMPT_LOST_NOT_HELD_BY_WORKER` ends an attempt that the database shows as begun by a worker that lives and does not hold it. A failover to an asynchronous standby can leave such an attempt, when it loses the record of the end. In 0.9.0 the run stayed open until that worker stopped. See [After a Failover to an Asynchronous Standby](/perennial/operations/deployment-topology/#after-a-failover-to-an-asynchronous-standby).

- **A match over every built-in code needs the new case.** The type checker or the compiler names the place.
- **`PROCESS_LOSS_CODES` does not hold the code**, because the body has normally run to its end. To run such a body again, name the code in the retry policy beside `PROCESS_LOSS_CODES`. A policy is stored with the run at its send, so a changed policy holds for the runs that are sent after the change.
- **An inline step behaves in another way than in 0.9.0.** In this state 0.9.0 ended the step with `ATTEMPT_LOST_WITH_WORKER`, and `PROCESS_LOSS_CODES` ran its body again. In 0.10.0 the durable function gets the failure, unless the policy names the new code.

The wake-up end code `NOT_HELD_BY_WORKER` says the same of a turn of a workflow run. A match over every wake-up end code needs it too.

## Rust: Statements of a Caller Transaction

On `tokio-postgres`, the server and not the adapter refuses a parameter text that does not fit its type. The error has the SQLSTATE of the server (`22P02`), and the transaction is then aborted. Roll the transaction back after such an error. The `sqlx` adapter does not change.

## Rust: The Core Is Divided into Crates

`perennial-core` depends on seven internal crates: `perennial-core-model`, `perennial-core-telemetry`, `perennial-core-db`, `perennial-core-store`, `perennial-core-operations`, `perennial-core-durable` and `perennial-core-worker`.

- Change nothing in your `Cargo.toml`. Cargo adds the crates to your lock file.
- Do not name one of them as a dependency. They promise no stable API. Use `perennial-engine`.
- The public modules of `perennial-core` keep their paths and their names.

### Log Filters That Name a Module

The target of a log event begins with the name of its crate.

- `perennial_core=debug` still covers every event of the core.
- A filter with a module, such as `perennial_core::worker=debug`, can cover no event any more. Nothing reports it.
- The logger names, such as `perennial.worker`, do not change in any client. Python and TypeScript need no change.

| Filter in 0.9.0 | In 0.10.0 |
|-----------------|-----------|
| `perennial_core::worker` | `perennial_core_worker::worker` |
| `perennial_core::workflow_engine` | `perennial_core_durable::durable` and `perennial_core_store::workflow_engine` |
| `perennial_core::broker` | `perennial_core_store::broker` |
| `perennial_core::operations` | `perennial_core_operations::operations` and `perennial_core_store::broker` |
| `perennial_core::db` | `perennial_core_db::db` |
| `perennial_core::telemetry` | `perennial_core_telemetry::telemetry`, `perennial_core_worker::worker` and `perennial_core_db::db` |
| `perennial_core::core` | `perennial_core_store::history` and `perennial_core_model::core` |
| `perennial_core::client` | `perennial_core::client` and `perennial_core_store::broker` |
| `perennial_core::web` | `perennial_core::web`, no change |

## Idle Connections Close

A connection pool closes a connection that waited for a call longer than `close_idle_after` (TypeScript: `closeIdleAfter`). The default is 10 minutes. To keep every connection open, as 0.9.0 does, set `IdleClose.NEVER` (Rust: `IdleClose::Never`) in the database settings.

## Next Steps

- [Changelog](/perennial/changelog/)
- [Upgrading the Release Line](/perennial/operations/upgrading-the-release-line/)
- [Versions and Breaking Changes](/perennial/operations/versions-and-breaking-changes/)
