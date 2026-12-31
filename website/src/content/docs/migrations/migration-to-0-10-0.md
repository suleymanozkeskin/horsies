---
title: Migrating to 0.10.0
section: site
summary: What to change to move a Python, TypeScript or Rust program from 0.9.0 to 0.10.0 - the new database, the new error code of an attempt that its worker does not hold, and the Rust log filters that name a module of the core.
related: [../changelog, migration-to-0-9-0, ../operations/upgrading-the-release-line, ../operations/deployment-topology, ../workers/heartbeats-recovery]
tags: [migration, 0.10.0, breaking-changes, database]
---

# Migrating to 0.10.0

0.10.0 needs a new database. It does not upgrade a database that 0.9.0 installed. Your definitions keep their form.

## Upgrade Order

1. Let the open runs of 0.9.0 end, and save what you need of its results. 0.10.0 does not read them.
2. Stop every 0.9.0 process: each worker, and each app that sends, starts, waits or reads. To drain the workers, see [Drain the Workers of the Old Build](/perennial/operations/upgrading-the-release-line/#drain-the-workers-of-the-old-build).
3. Change the range of the package: `perennial-engine~=0.10.0` in Python, `"~0.10.0"` in TypeScript and Rust.
4. Add the new error code where your code lists every built-in code. See [The New Error Code](#the-new-error-code).
5. Give 0.10.0 a new database. Or drop the schema of 0.9.0:

   ```sql
   DROP SCHEMA perennial CASCADE;
   ```

   **This deletes every run, result and schedule in the schema.** Make a backup first if you can need them again.
6. If an app sends in a transaction of its own, separate database: drop its two outbox tables there, because an outbox belongs to one installation of Perennial. First let the 0.9.0 workers deliver what is in it. Name the schema that your `AppDatabase` declares (default `public`):

   ```sql
   DROP TABLE public.perennial_app_outbox, public.perennial_app_outbox_owner;
   ```

   Then install the outbox again after step 7. See [Send in Your Transaction](/perennial/operations/send-in-your-transaction/).
7. Start one 0.10.0 worker. It installs the schema. Then start the other workers and the apps.

A process on a database of the other release is refused, and it changes nothing in the database:

| Case | Answer |
|------|--------|
| A 0.10.0 worker or app on a database of 0.9.0 | `DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH`. The worker exits with the code 3. |
| A 0.9.0 worker or app on a database of 0.10.0 | `DATABASE_SCHEMA_NOT_OWN_CHAIN`. |

## The New Error Code

`ATTEMPT_LOST_NOT_HELD_BY_WORKER` ends an attempt that the database shows as begun by a worker that lives and does not hold it. A failover to an asynchronous standby can leave such an attempt, when it loses the record of the end. In 0.9.0 the run stayed open until that worker stopped. See [After a Failover to an Asynchronous Standby](/perennial/operations/deployment-topology/#after-a-failover-to-an-asynchronous-standby).

- **A match over every built-in code needs the new case.** The type checker or the compiler names the place.
- **`PROCESS_LOSS_CODES` does not hold the code**, because the body has normally run to its end. To run such a body again, name the code in the retry policy beside `PROCESS_LOSS_CODES`. A policy is stored with the run at its send, so a changed policy holds for the runs that are sent after the change.
- **An inline step behaves in another way than in 0.9.0.** In this state 0.9.0 ended the step with `ATTEMPT_LOST_WITH_WORKER`, and `PROCESS_LOSS_CODES` ran its body again. In 0.10.0 the durable function gets the failure, unless the policy names the new code.

The wake-up end code `NOT_HELD_BY_WORKER` says the same of a turn of a workflow run. A match over every wake-up end code needs it too.

## The Limit of a Stored Value

The setting is a named choice now. The old name is gone:

| Client | 0.9.0 | 0.10.0 |
| --- | --- | --- |
| Python | `Cluster(stored_value_limit_bytes=n)` | `Cluster(stored_value_limit=StoredValueLimit.at_most_bytes(n))` |
| TypeScript | `cluster: { storedValueLimitBytes: n }` | `cluster: { storedValueLimit: StoredValueLimit.atMostBytes(n) }` |
| Rust | `Cluster::new().stored_value_limit_bytes(n)` | `Cluster::new().stored_value_limit(StoredValueLimit::AtMostBytes(n))` |

- `n` is at most 255 MiB, before 256 MiB. A larger number is refused by the check of the settings. The default stays 8 MiB.
- An app that wants no limit of its own takes `StoredValueLimit.LARGEST_STORABLE` (Rust: `StoredValueLimit::LargestStorable`). It is the largest value that Perennial can store, 255 MiB in this release, and it follows a later release that can store more. See [The Size Limit of a Stored Value](/perennial/internals/serialization/#the-size-limit-of-a-stored-value).

## The Names of the Limits in Bytes

A limit in a unit names its unit. A limit of a count, such as `Cap.at_most(n)`, keeps its name.

| Client | 0.9.0 | 0.10.0 |
| --- | --- | --- |
| Python | `OutputLimit.at_most(n)` | `OutputLimit.at_most_bytes(n)` |
| TypeScript | `OutputLimit.atMost(n)` | `OutputLimit.atMostBytes(n)` |
| Rust | `OutputLimit::AtMost(n)` | `OutputLimit::AtMostBytes(n)` |

The meaning of the limit does not change.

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
| `perennial_core::telemetry` | `perennial_core_telemetry::telemetry`, `perennial_core_worker::worker`, `perennial_core_db::db` and `perennial_core_model::core` |
| `perennial_core::core` | `perennial_core_store::history` and `perennial_core_model::core` |
| `perennial_core::client` | `perennial_core::client` and `perennial_core_store::broker` |
| `perennial_core::web` | `perennial_core::web`, no change |

## Idle Connections Close

A connection pool closes a connection that waited for a call longer than `close_idle_after` (TypeScript: `closeIdleAfter`). The default is 10 minutes. To keep every connection open, as 0.9.0 does, set `IdleClose.NEVER` (Rust: `IdleClose::Never`) in the database settings.

## Next Steps

- [Changelog](/perennial/changelog/)
- [Upgrading the Release Line](/perennial/operations/upgrading-the-release-line/)
- [Versions and Breaking Changes](/perennial/operations/versions-and-breaking-changes/)
