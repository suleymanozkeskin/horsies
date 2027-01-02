---
title: Upgrading the Release Line
section: shared
summary: How a new build of Perennial reaches the database - the schema install at the start of the first worker, the refusals of a schema that does not fit the build, and the drain of the workers of the old build.
related: [deploying-code-changes, deployment-topology, ../configuration/broker-config, ../workers/heartbeats-recovery]
tags: [operations, upgrade, schema, drain, deploy]
---

# Upgrading the Release Line

A build of Perennial ships its database schema with it. The first worker of a build installs the schema, and a later build of the same chain brings the migrations that it needs. 0.10.0 starts a new chain: it upgrades no database of an older release, and refuses it with `DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH`. See [Migrating to 0.10.0](/perennial/migrations/migration-to-0-10-0/). There is no separate upgrade command: the Python command `perennial` has the commands `worker`, `check`, `installation reset`, `skills install` and `get-docs`, and the flag `--version`. `installation reset` exists only in the Python command. The TypeScript command `perennial` has `worker`, `check`, `skills install` and `get-docs`, and the flag `--version`. A Rust app is its own binary: `perennial::cli::run` gives it `worker` and `check`, and the flags `--help` and `--version`.

## Client Forms

| Item | Python | TypeScript | Rust |
|------|--------|------------|------|
| Run a worker | `perennial worker <module:app>` | `perennial worker ./setup.ts` | `<binary> worker` (the binary calls `perennial::cli::run(client)`) |
| Check the build | `perennial check <module:DEFINITIONS>` | `perennial check ./setup.ts` | `<binary> check` |
| Check the build against the database | `perennial check <module:app> --live` | `perennial check ./setup.ts --live` | `<binary> check --live` |
| Read the workers | `app.ops.health()` | `app.ops.health()` | `app.ops().health()` |
| Drain a worker | `app.ops.drain_worker(worker.id, reason=)` | `app.ops.drainWorker(worker.id, { reason })` | `app.ops().drain_worker(&worker.id, reason)` |
| Reset the installation id of a restored copy | `perennial installation reset <module:app> --current <id>` | no form: the command line has no such command | no form: the command line has no such command |
| Time before a drain reaches a worker | `Worker(beat_interval=)` | `worker: { beatInterval }` | `Worker::new(name).beat_interval(..)` |
| Time that a stopping worker waits | `Worker(shutdown_wait_limit=)` | `worker: { shutdownWaitLimit }` | `Worker::new(name).shutdown_wait_limit(..)` |

The refusals, the exit codes of a refusal and the schema rules are the same in each client. A refused worker prints `worker refused (<code>)` in Python and Rust. TypeScript prints `perennial worker refused [<code>]: <detail>`. The text and the code examples of this page name the Python forms.

## What a Worker Does at Its Start

| The database holds | The worker |
|--------------------|------------|
| No schema `perennial` | Installs the schema, then registers its definitions. |
| The schema of this build | Registers its definitions. |
| A schema that a newer build raised above this build | Refuses to start: `DATABASE_SCHEMA_NEWER_THAN_CLIENT`. |
| A migration that needs a newer minimum build, and live workers of an older build | Refuses to start until those workers stop: `SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS`. The refusal names the first live workers below the minimum. |
| A `perennial` schema of an older release that this build cannot upgrade | Refuses: `DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH`. Use a new database, or drop the schema. |
| A `perennial` schema that is not the chain of this build | Refuses: `DATABASE_SCHEMA_NOT_OWN_CHAIN`. |
| A migration whose stored text differs from this build | Refuses: `DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT`. |

A refusal changes nothing in the database. The command prints `worker refused (<code>)` and exits with the code 3 (`DEPLOYMENT_PROBLEM`). `SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS` gives the code 9 (`DEPLOYMENT_PROBLEM_MAY_CLEAR`): start the worker again, and it starts when the older workers have stopped.

A running worker of an older build stops when the stored schema serves only newer builds: its `serve` ends with `DATABASE_SCHEMA_NEWER_THAN_CLIENT`, and the `worker` command exits 3 (`DEPLOYMENT_PROBLEM`), as for a start refusal. `perennial check app:app --live` reports a database that the build cannot use as a deploy error with exit code 3. An empty database gives `DATABASE_SCHEMA_OBJECT_MISSING`.

## Drain the Workers of the Old Build

A worker stops when it receives `SIGTERM` or `SIGINT`, or when an operator drains it. A drain stops the claims, lets the running work finish, and stops the worker with the cause `DRAIN_REQUEST`. The request reaches the worker with its next beat, so it takes up to `beat_interval` (30 s by default).

`drain.py` drains each worker that the health read lists:

<!-- check: skip partial -- imports DEFINITIONS from a tasks.py that another page holds -->
```python title="drain.py"
import asyncio
import os

from perennial import Applied, AsyncPerennial, Database, Err, Found, NotRead, Ok, WorkerFacts

from tasks import DEFINITIONS


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        match await app.ops.health():
            case Found(report):
                pass
            case NotRead(reason):
                raise SystemExit(f"health refused ({reason.code}): {reason.detail}")
        for worker in report.workers:
            if isinstance(worker, WorkerFacts):
                match await app.ops.drain_worker(worker.id, reason="deploy of a new build"):
                    case Applied():
                        print(f"drain requested for {worker.profile}")
                    case other:
                        print(f"drain not applied: {other}")


asyncio.run(main())
```

With a worker running, the program prints the line below, and the worker prints `worker stopped (DRAIN_REQUEST)` at its next beat and exits with the code 0:

```text
drain requested for hooks-worker
```

The work that a stopping worker cannot finish within `shutdown_wait_limit` ends `ATTEMPT_LOST_AT_WORKER_SHUTDOWN`, and its retry policy decides about a new attempt. See [Heartbeats & Recovery](/perennial/workers/heartbeats-recovery/).

## A Restored Copy of the Database

`perennial installation reset <app> --current <uuid>` resets the installation id of a database that you restored from a copy. It prints `installation reset: <previous> -> <current>` and exits with 0. It exits with 3 when the stored id differs from `--current` or when no installation is recorded, and with 4 when the outcome is unknown.

## Next Steps

- [Deploying Code Changes](/perennial/operations/deploying-code-changes/)
- [Database Config](/perennial/configuration/broker-config/)
