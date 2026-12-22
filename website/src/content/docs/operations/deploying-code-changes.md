---
title: Deploying Code Changes
section: shared
summary: What horsies check --live compares between the code of a build and the database before a deploy - versions with open runs, signals, tasks, builders, run limits, outcome types, workers - and the order of a safe rolling deploy with a drain.
related: [upgrading-the-release-line, deployment-topology, ../workers/heartbeats-recovery, ../configuration/app-config]
tags: [operations, deploy, rolling deploy, check, versions, drain]
---

# Deploying Code Changes

Open runs hold data that the old code wrote: task inputs, durable-function records, graph shapes, waits for signals. The new code must read that data. `horsies check app:app --live` reads the live database, compares it with the definitions of this build, and reports what the deploy would break. It reads and never writes.

## Client Forms

| Item | Python | TypeScript | Rust |
|------|--------|------------|------|
| Check the definitions (CI) | `horsies check <module:app>` | `horsies check ./setup.ts` | `<binary> check` |
| Check against the database | `horsies check <module:app> --live` | `horsies check ./setup.ts --live` | `<binary> check --live` |
| The live check as a call | `app.ops.check_live()` | `app.ops.checkLive()` | `app.ops().check_live()` |
| Declare a patch | `Patch("name")` | `Patch("name")` | `Patch::new("name")` |
| Branch on a patch | `ctx.patch_applies(patch)` | `await ctx.patchApplies(patch)` | `ctx.patch_applies(patch).await` |
| Move an open run to another version | `app.move_to_version(run, version=, reason=)` | `app.moveToVersion(run, { version, reason })` | `app.move_to_version(&run, version, reason)` |
| Replay the open runs | `app.ops.replay_test(max_runs=)` | `app.ops.replayTest({ maxRuns })` | `app.ops().replay_test(max_runs)` |
| Drain a worker | `app.ops.drain_worker(worker_id, reason=)` | `app.ops.drainWorker(workerId, { reason })` | `app.ops().drain_worker(&worker_id, reason)` |
| Change the live bound of a run limit | `app.limits.set_max_open(name, max_open=, reason=)` | `app.limits.setMaxOpen(name, { maxOpen, reason })` | `app.limits().set_max_open(name, max_open, reason)` |
| Refuse sends and starts | `refuse_sends_and_starts=True` | `refuseSendsAndStarts: true` in the options of `Horsies.create` | `Config::refuse_sends_and_starts()` |

The codes, the severities and the exit codes of the check are the same in each client. A graph or a durable function names its `version` in each client. The text of this page names the Python forms.

## What the Live Check Compares

A problem needs a decision before the deploy. A finding is advice. The details are the texts that the command prints.

| Code | Severity | Detail |
|------|----------|--------|
| `VERSION_WITH_OPEN_RUNS_REMOVED` | PROBLEM | `workflow <name> version <n>`: `<k> open runs; this build does not declare the version`. |
| `AWAITED_SIGNAL_REMOVED` | PROBLEM | `workflow <name> signal <signal>`: `<k> runs await it; this build does not declare it`. |
| `REFERENCED_TASK_REMOVED` | PROBLEM | A workflow version with open runs waits on or hooks a task that this build does not declare. |
| `GRAPH_BUILDER_REMOVED_WITH_UNBUILT_RUNS` | PROBLEM | `<k> runs wait to be built; this build has no builder`. |
| `BUILDER_WITH_PENDING_CHILD_CHANGED` | PROBLEM | A run has a pending child and another graph shape. |
| `STORED_OUTCOME_TYPE_CHANGED` | PROBLEM or FINDING | A stored outcome does not fit the type that this build declares. It is a problem when an open run reads the outcome again: the run of the step, or the parent of the workflow run. It is a finding when each run that reads it has ended: only a read of the old result fails. |
| `VERSION_DEFINITION_CONFLICT` | PROBLEM | The database holds the version with other settings, end hooks, steps or observed runs than this build declares (a field is named). No worker of this build can start. |
| `WORKFLOW_FORM_CONFLICT` | PROBLEM | The database holds the workflow in the other form: a graph workflow became a durable function under the same name, or the reverse. No worker of this build can start. Give the workflow of the other form a new name. |
| `RUN_LIMIT_DEFINITION_CONFLICT`, `TASK_RUN_LIMIT_CONFLICT` | PROBLEM | A run limit or the limit of a task differs from the stored one. |
| `END_HOOK_TARGET_MAXIMUM_REACHED` | PROBLEM | The run hooks of this build make more end hook target rows than the maximum. |
| `SCHEDULE_NAME_OWNED_BY_DATA` | PROBLEM | The name belongs to a schedule that an operator made. |
| `SCHEDULE_STORED_INPUT_DOES_NOT_FIT` | PROBLEM | The stored input of a schedule does not fit the input type of its target. |
| `VALUE_CODEC_CANNOT_DECODE` | PROBLEM | The codec of this build cannot decode a stored task result (a bounded sample). |
| `APP_DATABASE_OUTBOX_MISSING`, `APP_DATABASE_OUTBOX_SCHEMA_OLD`, `APP_DATABASE_OUTBOX_OF_ANOTHER_INSTALLATION`, `APP_DATABASE_IS_HORSIES_DATABASE`, `APP_DATABASE_UNREADABLE` | PROBLEM | An app database has no outbox table, an old one, or the one of another horsies installation, is the horsies database, or cannot be read. |
| `CONNECTIONS_ABOVE_SERVER_LIMIT` | PROBLEM | `needs <n> connections; the server allows <m>`. |
| `RUN_LIMIT_LIVE_MAX_OPEN_DIFFERS_FROM_INITIAL` | FINDING | `live max_open 2, seed of this build 1`. An operator changed the bound with `app.limits.set_max_open`. |
| `WORKERS_DISAGREE_ON_TASK_MODE`, `WORKERS_DISAGREE_ON_TASK_QUEUE_OR_OPTIONS`, `WORKERS_DISAGREE_ON_CLUSTER_SETTINGS` | FINDING | A live worker registered another mode, another queue or options, or other cluster settings than this build declares. |
| `WAITING_WORK_ON_UNSERVED_ROUTE` | FINDING | Due work waits on a queue and an execution mode that no live worker can claim: no worker serves them, or every seat is down, or a drain was requested. A delayed send and a run that sleeps are due from their time on. |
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

### The Samples of Stored Values

The live check judges the newest 100 stored values of each owner: the results of each task, the results of each workflow version, the outcomes of each step of a durable function, and the open runs of each graph version that have a pending child. The codec check decodes the newest 100 task results.

The check reads each table from its newest row on. It stops when each owner has 100 values, at the oldest row, or after 15 seconds. When the time stops it, the check judges the values that it found and goes on with the other checks. A warning line on standard error then gives the rows that it read, the time, and each owner with fewer than 100 values, with the count of its values:

```text
the live check read the newest 9650000 ended task runs and stopped at its time bound of 15s; it judges fewer than 100 stored values of: task close_books (3), task yearly_report (0)
```

The line does not change the exit code. The call `app.ops.check_live()` gives the same facts in `short_samples` of its answer (`shortSamples` in TypeScript). The outcomes of such an owner that are older were not compared with the types of this build.

## Workflow Versions

A durable function or a graph names its `version` (1 to 32,767). A run keeps the version that it started on. To change the code of a workflow that has open runs:

1. Add the new code as a new version, and keep the old version declared in `Definitions` until its open runs end. `horsies check --live` reports `VERSION_WITH_OPEN_RUNS_REMOVED` when an open run's version is missing.
2. Start new runs on the new version.
3. For a change that is safe inside one version, declare a `Patch("name")` and branch on `ctx.patch_applies(patch)`: it is true in runs that started after the patch.
4. `await app.move_to_version(run, version=, reason=)` moves an open durable-function run to another registered version. `await app.ops.replay_test(max_runs=)` replays the open runs on this build, with no side effects, and reports the runs that this build cannot replay. It runs no step. It also reports a run whose next inline or database step has no body in this build.

## A Rolling Deploy

1. In CI: `horsies check app:app`.
2. Before the deploy: `horsies check app:app --live` against the database. Fix each problem.
3. Start the workers of the new build, from their own files. Both builds run at once for a while. Do not replace the files of a running worker: a child process that starts later loads the new ones (see [Worker Architecture](/horsies/workers/worker-architecture/#the-files-of-a-running-worker)).
4. Drain each worker of the old build with `app.ops.drain_worker(worker_id, reason=)`. A drained worker stops claiming, finishes its running work and stops. See [Upgrading the Release Line](/horsies/operations/upgrading-the-release-line/).
5. A producer that must make no run during the switch is built with `refuse_sends_and_starts=True`. Its sends and starts answer `SENDS_AND_STARTS_TURNED_OFF`. Reads, waits and operator calls work.

## Next Steps

- [Upgrading the Release Line](/horsies/operations/upgrading-the-release-line/)
- [Heartbeats & Recovery](/horsies/workers/heartbeats-recovery/)
