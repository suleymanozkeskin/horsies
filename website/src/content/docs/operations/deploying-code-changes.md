---
title: Deploying Code Changes
section: python
summary: What horsies check --live compares between the code of a build and the database before a deploy - versions with open runs, signals, tasks, builders, run limits, outcome types, workers - and the order of a safe rolling deploy with a drain.
related: [upgrading-the-release-line, deployment-topology, ../workers/heartbeats-recovery, ../configuration/app-config]
tags: [operations, deploy, rolling deploy, check, versions, drain]
---

# Deploying Code Changes

Open runs hold data that the old code wrote: task inputs, durable-function records, graph shapes, waits for signals. The new code must read that data. `horsies check app:app --live` reads the live database, compares it with the definitions of this build, and reports what the deploy would break. It reads and never writes.

## What the Live Check Compares

A problem needs a decision before the deploy. A finding is advice. The details are the texts that the command prints.

| Code | Severity | Detail |
|------|----------|--------|
| `VERSION_WITH_OPEN_RUNS_REMOVED` | PROBLEM | `workflow <name> version <n>`: `<k> open runs; this build does not declare the version`. |
| `AWAITED_SIGNAL_REMOVED` | PROBLEM | `workflow <name> signal <signal>`: `<k> runs await it; this build does not declare it`. |
| `REFERENCED_TASK_REMOVED` | PROBLEM | A workflow version with open runs waits on or hooks a task that this build does not declare. |
| `GRAPH_BUILDER_REMOVED_WITH_UNBUILT_RUNS` | PROBLEM | `<k> runs wait to be built; this build has no builder`. |
| `BUILDER_WITH_PENDING_CHILD_CHANGED` | PROBLEM | A run has a pending child and another graph shape. |
| `STORED_OUTCOME_TYPE_CHANGED` | PROBLEM | A stored outcome of an open run does not fit the type that this build declares. |
| `VERSION_DEFINITION_CONFLICT` | PROBLEM | A version that the database holds has other settings than this build declares (a field is named). |
| `RUN_LIMIT_DEFINITION_CONFLICT`, `TASK_RUN_LIMIT_CONFLICT` | PROBLEM | A run limit or the limit of a task differs from the stored one. |
| `SCHEDULE_NAME_OWNED_BY_DATA` | PROBLEM | The name belongs to a schedule that an operator made. |
| `SCHEDULE_STORED_INPUT_DOES_NOT_FIT` | PROBLEM | The stored input of a schedule does not fit the input type of its target. |
| `VALUE_CODEC_CANNOT_DECODE` | PROBLEM | The codec of this build cannot decode a stored task result (a bounded sample). |
| `APP_DATABASE_OUTBOX_MISSING`, `APP_DATABASE_OUTBOX_SCHEMA_OLD`, `APP_DATABASE_IS_HORSIES_DATABASE`, `APP_DATABASE_UNREADABLE` | PROBLEM | An app database has no outbox table, an old one, is the horsies database, or cannot be read. |
| `CONNECTIONS_ABOVE_SERVER_LIMIT` | PROBLEM | `needs <n> connections; the server allows <m>`. |
| `RUN_LIMIT_LIVE_MAX_OPEN_DIFFERS_FROM_INITIAL` | FINDING | `live max_open 2, seed of this build 1`. An operator changed the bound with `app.limits.set_max_open`. |
| `WORKERS_DISAGREE_ON_TASK_MODE`, `WORKERS_DISAGREE_ON_TASK_QUEUE_OR_OPTIONS`, `WORKERS_DISAGREE_ON_CLUSTER_SETTINGS` | FINDING | A live worker registered another mode, another queue or options, or other cluster settings than this build declares. |
| `WAITING_WORK_ON_UNSERVED_ROUTE` | FINDING | Work waits on a queue and an execution mode that no live worker serves. |
| `TASK_RUNS_WITHOUT_LIVE_WORKER` | FINDING | `<k> task runs wait, and the worker that registered the task is dead`. |
| `CHILD_PROCESS_EXIT_NOT_SEEN` | FINDING | A child process was killed and its exit was not seen. |
| `SHARED_LOCK_TABLE_SMALL_FOR_BATCHES`, `SERVER_CONNECTION_LIMIT_UNREADABLE` | FINDING | The lock table of the server is small for the batches, or the connection limit could not be read. |
| `SYNCHRONOUS_REPLICATION_OFF`, `AUTOVACUUM_NAPTIME_ABOVE_ONE_SECOND` | FINDING | Settings of the server. See [Remote PostgreSQL](/horsies/configuration/remote-postgres/). |
| `IDLE_TRANSACTION_TIMEOUT_OFF`, `IDLE_TRANSACTION_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT` | PROBLEM | `idle_in_transaction_session_timeout` is 0, or not below the wake-up time limit. |

The command exits with 2 when it prints a problem and with 1 when it prints findings only:

```text
[FINDING] RUN_LIMIT_LIVE_MAX_OPEN_DIFFERS_FROM_INITIAL (per_customer): live max_open 2, seed of this build 1
[FINDING] SYNCHRONOUS_REPLICATION_OFF (server): synchronous_standby_names names no standby: no commit waits for one
[PROBLEM] IDLE_TRANSACTION_TIMEOUT_OFF (server): idle_in_transaction_session_timeout is 0: a frozen client holds its locks
[FINDING] AUTOVACUUM_NAPTIME_ABOVE_ONE_SECOND (server): autovacuum_naptime is 60s; the limit is 1 s
```

## Workflow Versions

A durable function or a graph names its `version` (1 to 32,767). A run keeps the version that it started on. To change the code of a workflow that has open runs:

1. Add the new code as a new version, and keep the old version declared in `Definitions` until its open runs end. `horsies check --live` reports `VERSION_WITH_OPEN_RUNS_REMOVED` when an open run's version is missing.
2. Start new runs on the new version.
3. For a change that is safe inside one version, declare a `Patch("name")` and branch on `ctx.patch_applies(patch)`: it is true in runs that started after the patch.
4. `await app.move_to_version(run, version=, reason=)` moves an open durable-function run to another registered version. `await app.ops.replay_test(max_runs=)` replays the open runs on this build, with no side effects, and reports the runs that this build cannot replay.

## A Rolling Deploy

1. In CI: `horsies check app:app`.
2. Before the deploy: `horsies check app:app --live` against the database. Fix each problem.
3. Start the workers of the new build. Both builds run at once for a while.
4. Drain each worker of the old build with `app.ops.drain_worker(worker_id, reason=)`. A drained worker stops claiming, finishes its running work and stops. See [Upgrading the Release Line](/horsies/operations/upgrading-the-release-line/).
5. A producer that must make no run during the switch is built with `refuse_sends_and_starts=True`. Its sends and starts answer `SENDS_AND_STARTS_TURNED_OFF`. Reads, waits and operator calls work.

## Next Steps

- [Upgrading the Release Line](/horsies/operations/upgrading-the-release-line/)
- [Heartbeats & Recovery](/horsies/workers/heartbeats-recovery/)
