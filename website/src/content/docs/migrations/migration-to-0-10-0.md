---
title: Migrating to 0.10.0
section: site
summary: What to change to move a Python, TypeScript or Rust program from 0.9.0 to 0.10.0 - the stop of all 0.9.0 processes before the upgrade, the database migration, and the new error code of an attempt that its worker does not hold.
related: [../changelog, migration-to-0-9-0, ../operations/upgrading-the-release-line, ../operations/deployment-topology, ../workers/heartbeats-recovery]
tags: [migration, 0.10.0, breaking-changes, database]
---

# Migrating to 0.10.0

0.10.0 has one database migration, and no 0.9.0 process works on the database after it. The runs, the results and the schedules in the database stay. Your definitions keep their form.

## Upgrade Order

1. Change the range of the package: `perennial-engine~=0.10.0` in Python, `"~0.10.0"` in TypeScript and Rust.
2. Add the new error code where your code lists every built-in code. See [The New Error Code](#the-new-error-code).
3. Stop every 0.9.0 worker. To drain them, see [Drain the Workers of the Old Build](/perennial/operations/upgrading-the-release-line/#drain-the-workers-of-the-old-build).
4. Stop every 0.9.0 app: each process that sends, starts, waits or reads.
5. Start one 0.10.0 worker. It installs the migration.
6. Start the other 0.10.0 workers and the apps.

An order that is not kept has these answers:

| Case | Answer |
|------|--------|
| A 0.10.0 worker starts while a 0.9.0 worker lives | It refuses to start: `SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS`. The database does not change. |
| A 0.9.0 worker or app connects after the migration | It is refused: `DATABASE_SCHEMA_NEWER_THAN_CLIENT`. |
| A 0.10.0 app that does not install connects before the migration | It is refused: `DATABASE_SCHEMA_OLDER_THAN_CLIENT`. |

**There is no way back to 0.9.0 on the same database.** Make a backup before step 5. A 0.9.0 process works on the restored backup, which does not have the runs of the time after it.

## The New Error Code

`ATTEMPT_LOST_NOT_HELD_BY_WORKER` ends an attempt that the database shows as begun by a worker that lives and does not hold it. A failover to an asynchronous standby can leave such an attempt, when it loses the record of the end. In 0.9.0 the run stayed open until that worker stopped. See [After a Failover to an Asynchronous Standby](/perennial/operations/deployment-topology/#after-a-failover-to-an-asynchronous-standby).

- **A match over every built-in code needs the new case.** The type checker or the compiler names the place.
- **`PROCESS_LOSS_CODES` does not hold the code**, because the body has normally run to its end. To run such a body again, name the code in the retry policy beside `PROCESS_LOSS_CODES`. A policy is stored with the run at its send, so a changed policy holds for the runs that are sent after the change.
- **An inline step behaves in another way than in 0.9.0.** In this state 0.9.0 ended the step with `ATTEMPT_LOST_WITH_WORKER`, and `PROCESS_LOSS_CODES` ran its body again. In 0.10.0 the durable function gets the failure, unless the policy names the new code.

The wake-up end code `NOT_HELD_BY_WORKER` says the same of a turn of a workflow run. A match over every wake-up end code needs it too.

## Rust: Statements of a Caller Transaction

On `tokio-postgres`, the server and not the adapter refuses a parameter text that does not fit its type. The error has the SQLSTATE of the server (`22P02`), and the transaction is then aborted. Roll the transaction back after such an error. The `sqlx` adapter does not change.

## Rust: Log Filters

The core is divided into several crates, and the target of a log event begins with the name of its crate. A filter that names a module of the core covers no event any more, and nothing reports it:

| Filter in 0.9.0 | In 0.10.0 |
|-----------------|-----------|
| `perennial_core=debug` | No change: it covers every event of the core. |
| `perennial_core::worker=debug` | `perennial_core_worker::worker=debug` |

The logger names, such as `perennial.worker`, do not change in any client.

## Idle Connections Close

A connection pool closes a connection that waited for a call longer than `close_idle_after` (TypeScript: `closeIdleAfter`). The default is 10 minutes. To keep every connection open, as 0.9.0 does, set `IdleClose.NEVER` (Rust: `IdleClose::Never`) in the database settings.

## Next Steps

- [Changelog](/perennial/changelog/)
- [Upgrading the Release Line](/perennial/operations/upgrading-the-release-line/)
- [Versions and Breaking Changes](/perennial/operations/versions-and-breaking-changes/)
