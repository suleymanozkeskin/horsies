---
title: Deploying Code Changes
section: shared
summary: What perennial check --live compares between the code of a build and the database before a deploy - versions with open runs, signals, tasks, builders, run limits, outcome types, workers. What a change of a stored type does, how to rename a task, and the order of a safe rolling deploy with a drain.
related: [rolling-deploys, upgrading-the-release-line, deployment-topology, ../workers/heartbeats-recovery, ../configuration/app-config]
tags: [operations, deploy, rolling deploy, check, versions, stored types, rename, drain]
---

# Deploying Code Changes

Open runs hold data that the old code wrote: task inputs, durable-function records, graph shapes, waits for signals. The new code must read that data. `perennial check app:app --live` reads the live database, compares it with the definitions of this build, and reports what the deploy would break. It reads and never writes.

## Client Forms

| Item | Python | TypeScript | Rust |
|------|--------|------------|------|
| Check the definitions (CI) | `perennial check <module:app>` | `perennial check ./setup.ts` | `<binary> check` |
| Check against the database | `perennial check <module:app> --live` | `perennial check ./setup.ts --live` | `<binary> check --live` |
| The live check as a call | `app.ops.check_live()` | `app.ops.checkLive()` | `app.ops().check_live()` |
| Declare a patch | `Patch("name")`, listed in `patches=` | `Patch("name")`, listed in `patches` | `Patch::new("name")`, listed with `.patch(PATCH)` |
| Branch on a patch | `await ctx.patch_applies(patch)`; in a `def` body `ctx.patch_applies(patch)` | `await ctx.patchApplies(patch)` | `ctx.patch_applies(patch).await` |
| Move an open run to another version | `app.move_to_version(run, version=, reason=)` | `app.moveToVersion(run, { version, reason })` | `app.move_to_version(&run, version, reason)` |
| Replay the open runs | `app.ops.replay_test(max_runs=)` | `app.ops.replayTest({ maxRuns })` | `app.ops().replay_test(max_runs)` |
| Drain a worker | `app.ops.drain_worker(worker_id, reason=)` | `app.ops.drainWorker(workerId, { reason })` | `app.ops().drain_worker(&worker_id, reason)` |
| Change the live bound of a run limit | `app.limits.set_max_open(name, max_open=, reason=)` | `app.limits.setMaxOpen(name, { maxOpen, reason })` | `app.limits().set_max_open(name, max_open, reason)` |
| Refuse sends and starts | `refuse_sends_and_starts=True` | `refuseSendsAndStarts: true` in the options of `Perennial.create` | `Config::refuse_sends_and_starts()` |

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
| `STORED_OUTCOME_TYPE_CHANGED` | PROBLEM or FINDING | A stored outcome does not decode into the output type that this build declares. The check reads the newest 100 outcomes of each task, of each workflow version and of each step of a durable function version. The subject names it: `task <name>`, `workflow <name> version <n>` or `workflow <name> version <n> step <task>`. It is a problem when an open run reads the outcome again: the run of the step, or the parent of the workflow run. It is a finding when each run that reads it has ended: only a read of the old result fails. |
| `VERSION_DEFINITION_CONFLICT` | PROBLEM | The database holds the version with other settings, end hooks, steps or observed runs than this build declares (a field is named). No worker of this build can start. |
| `WORKFLOW_FORM_CONFLICT` | PROBLEM | The database holds the workflow in the other form: a graph workflow became a durable function under the same name, or the reverse. No worker of this build can start. Give the workflow of the other form a new name. |
| `RUN_LIMIT_DEFINITION_CONFLICT`, `TASK_RUN_LIMIT_CONFLICT` | PROBLEM | A run limit or the limit of a task differs from the stored one. |
| `END_HOOK_TARGET_MAXIMUM_REACHED` | PROBLEM | The run hooks of this build make more end hook target rows than the maximum. |
| `SCHEDULE_NAME_OWNED_BY_DATA` | PROBLEM | The name belongs to a schedule that an operator made. |
| `SCHEDULE_NAME_OWNED_BY_OTHER_SET` | PROBLEM | The name belongs to another schedule set. No worker of this build can start. |
| `SCHEDULE_STORED_INPUT_DOES_NOT_FIT` | PROBLEM | The stored input of a schedule does not fit the input type of its target. |
| `VALUE_CODEC_CANNOT_DECODE` | PROBLEM | The codec of this build cannot decode a stored task result (a bounded sample). |
| `APP_DATABASE_OUTBOX_MISSING`, `APP_DATABASE_OUTBOX_SCHEMA_OLD`, `APP_DATABASE_OUTBOX_OF_ANOTHER_INSTALLATION`, `APP_DATABASE_IS_ENGINE_DATABASE`, `APP_DATABASE_UNREADABLE` | PROBLEM | An app database has no outbox table, an old one, or the one of another Perennial installation, is the Perennial database, or cannot be read. |
| `CONNECTIONS_ABOVE_SERVER_LIMIT` | PROBLEM | `needs <n> connections; the server allows <m>`, with the parts of the sum. The sum is for one worker of this build. |
| `RUN_LIMIT_LIVE_MAX_OPEN_DIFFERS_FROM_INITIAL` | FINDING | `live max_open 2, seed of this build 1`. An operator changed the bound with `app.limits.set_max_open`. |
| `WORKERS_DISAGREE_ON_TASK_MODE`, `WORKERS_DISAGREE_ON_TASK_QUEUE_OR_OPTIONS`, `WORKERS_DISAGREE_ON_CLUSTER_SETTINGS` | FINDING | A live worker registered another mode, another queue or options, or other cluster settings than this build declares. |
| `SIGNAL_MATCH_KEY_RULE_CHANGED` | FINDING | `workflow <name> signal <signal>`: `the registry holds the match key rule REQUIRED, this build declares NOT_TAKEN`. Another build registered the signal with the other rule. A signal that is sent under one rule does not reach a wait of the other. In a deploy that changes the rule in every service, the finding stays until the first worker of the new build registers. |
| `WORKERS_DISAGREE_ON_SCHEDULES` | FINDING | A live worker registered other schedules of the schedule set than this build declares. The subject is the name of the set. The detail names the worker, the schedules that only that worker lists, the schedules that only this build lists, and the schedules that both list with another definition. |
| `WAITING_WORK_ON_UNSERVED_ROUTE` | FINDING | Due work waits on a queue and an execution mode that no live worker can claim: no worker serves them, or every seat is down, or a drain was requested. A delayed send and a run that sleeps are due from their time on. |
| `HELD_CALLS_REFUSED` | FINDING | `<n> held calls were refused at their apply in the last <m> minutes, and their runs were not made: <code> <count>, ...`. |
| `TASK_RUNS_WITHOUT_LIVE_WORKER` | FINDING | `<k> task runs wait, and the worker that registered the task is dead`. |
| `TASK_RUNS_ALONE` | FINDING | `it crashed its child process in run <id>, so each of its runs runs alone since <time>`, or the operator and the reason. |
| `CHILD_PROCESS_EXIT_NOT_SEEN` | FINDING | A child process was killed and its exit was not seen. |
| `APP_DATABASE_RELAY_WITHOUT_LISTEN` | FINDING | A relay of an app database on a live worker polls, because it has no `LISTEN` now: it was never set up, or its connection was lost. The finding says since when. The worker tries it again. |
| `SHARED_LOCK_TABLE_SMALL_FOR_BATCHES`, `SERVER_CONNECTION_LIMIT_UNREADABLE` | FINDING | The lock table of the server is small for the batches, or the connection limit could not be read. |
| `SERVER_DEFAULT_ISOLATION_NOT_READ_COMMITTED` | FINDING | A transaction that names no isolation level does not run at READ COMMITTED. See [Send in Your Transaction](/perennial/operations/send-in-your-transaction/#isolation-level). |
| `VALUE_COMPRESSION_WITHOUT_LZ4` | FINDING | Long stored values are compressed with pglz and not with lz4. See [Remote PostgreSQL](/perennial/configuration/remote-postgres/). |
| `STATEMENT_TIMEOUT_OFF` | FINDING | The client goes through a transaction pooler, and `statement_timeout` is 0. See [Remote PostgreSQL](/perennial/configuration/remote-postgres/). |
| `POOLED_SESSION_LACKS_PLANNER_SETTINGS` | FINDING | The client goes through a transaction pooler, and its sessions lack a planner setting of Perennial. See [PgBouncer Troubleshooting](/perennial/troubleshooting/pgbouncer/#the-entry-of-perennial). |
| `DATABASE_SERVER_IDENTITY_NOT_VERIFIED` | FINDING | A URL of the app names a server that is not local, and its `sslmode` is below `verify-full` without `channel_binding=require`: a machine in the network path can take the place of the server. See [TLS](/perennial/configuration/database-tls-and-rights/#tls). |
| `SYNCHRONOUS_REPLICATION_OFF` | FINDING | A setting of the server. See [Remote PostgreSQL](/perennial/configuration/remote-postgres/). |
| `IDLE_TRANSACTION_TIMEOUT_OFF`, `IDLE_TRANSACTION_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT` | PROBLEM | `idle_in_transaction_session_timeout` is 0, or not below the wake-up time limit. |

The live check cannot see one conflict, because it depends on the workers that serve at the time of the start. A worker start is refused with `RUN_LIMIT_WAIT_CYCLE_WITH_ANOTHER_BUILD` when the runs of a run limit would wait for each other, through the workflow versions of this build and the ones that another live worker serves. The detail names the cycle. Stop the workers of the other build first, or drop one limit or one wait.

The command prints three lines for each problem and finding: the code with its subject and detail, the place to change (`-->`) and the suggested fix (`= fix:`). The place is the definition in the code of this build. A setting of the server, a fact of the live workers or runs, and a definition that this build no longer declares have no place in the code, and the line names that cause.

The command exits with 8 when it prints a problem and with 7 when it prints findings only:

```text
[FINDING] RUN_LIMIT_LIVE_MAX_OPEN_DIFFERS_FROM_INITIAL (per_customer): live max_open 2, seed of this build 1
  --> limits.py:6:16
  = fix: An operator changed `max_open` at run time: set the definition to the live value, or set the live value back.
[FINDING] SYNCHRONOUS_REPLICATION_OFF (server): synchronous_standby_names names no standby: no commit waits for one
  --> no source: a setting of the database server
  = fix: Set `synchronous_standby_names` and `synchronous_commit` on the server when commits must survive a failover.
[PROBLEM] IDLE_TRANSACTION_TIMEOUT_OFF (server): idle_in_transaction_session_timeout is 0: a frozen client holds its locks
  --> no source: a setting of the database server
  = fix: Set `idle_in_transaction_session_timeout` on the server, below the wake-up time limit.
```

### The Samples of Stored Values

The live check judges the newest 100 stored values of each owner: the results of each task, the results of each workflow version, the outcomes of each step of a durable function, and the open runs of each graph version that have a pending child. The codec check decodes the newest 100 task results.

The check reads each table from its newest row on. It stops when each owner has 100 values, at the oldest row, or after 15 seconds. With a `pool_timeout_seconds` above 30, this time is half of that setting. When the time stops it, the check judges the values that it found and goes on with the other checks. A warning line on standard error then gives the rows that it read, the time, and each owner with fewer than 100 values, with the count of its values:

```text
the live check read the newest 9650000 ended task runs and stopped at its time bound of 15s; it judges fewer than 100 stored values of: task close_books (3), task yearly_report (0)
```

The line does not change the exit code. The call `app.ops.check_live()` gives the same facts in `short_samples` of its answer (`shortSamples` in TypeScript). The outcomes of such an owner that are older were not compared with the types of this build.

## Change a Stored Type

Perennial stores the input and the output of a run as JSON. Each read decodes the JSON into the type of the build that reads it. Runs that wait, records of workflow runs and results hold values of the build that wrote them.

| Change of the type | Python and TypeScript | Rust |
|--------------------|-----------------------|------|
| A new field with a default (a default value in Python, `h.optional(...)`, `#[serde(default)]` or an `Option`) | The new build reads the old values. A build without the field **refuses** a value that has it. | The new build reads the old values. A build without the field ignores it. |
| A new required field | The new build refuses the old values. | The new build refuses the old values. |
| A removed field | The new build refuses an old value that has the field. | The new build ignores the field. A type with `#[serde(deny_unknown_fields)]` refuses the value. |
| A renamed field | A removed field and a new field. | A removed field and a new field. With a default, the old value is lost with no error. |
| Another type of a field | The new build refuses a value that does not fit. | The new build refuses a value that does not fit. |

| The value that a build refuses | Result |
|--------------------------------|--------|
| The input of a task run | The run ends `FAILED` with `STORED_INPUT_UNREADABLE`. No retry policy can name this code. |
| The input or a recorded value of a workflow run | The run is quarantined with `RECORD_UNREADABLE`. Unblock it on a build that reads the value. |
| A result that a process reads | `NotRead` with `RUN_VALUE_UNREADABLE`. The result stays stored. |
| The input of a data schedule | The fire is refused with `STORED_INPUT_UNREADABLE`. |

`perennial check --live` reads the newest outcomes and the inputs of the data schedules. It does not read the inputs of the runs that wait.

Follow these rules:

- **Add a field with a default, and deploy its readers first.** The workers read an input, so deploy every worker, then the producers. The processes that wait for a result read an output, so deploy them before the workers.
- **Remove, rename or retype a field with a new definition.** Declare a task with a new name, or a new `version` of the workflow. Keep the old definition in `Definitions` until its runs have ended and nobody reads their results.

## Rename or Remove a Task

A run holds the name of its task. A worker that does not know the name gives the claim back, and the run waits for a worker that knows it.

1. Deploy workers whose `Definitions` list the old and the new task.
2. Deploy the producers that send the new task, and change the schedules.
3. Remove the old task when no open run has it. `app.ops.list_runs(RunFilter.open_task_runs(task="old_name"), page_size=50)` lists the open runs of a name; an empty page means that none is open.

A task that a workflow version with open runs uses must stay too: `perennial check --live` reports `REFERENCED_TASK_REMOVED`.

## Rename a Signal or an Error Code

The database stores these names too: a waiting run holds the name of its signal, and a run that ended with a declared error holds its code. Perennial has no alias for an old name. Treat a new name as a new definition: declare a new `version` of the workflow, or a task with a new name, and keep the old one in `Definitions` until its runs have ended. `perennial check --live` reports a removed signal that open runs wait for (`AWAITED_SIGNAL_REMOVED`). It does not report a renamed error code: `STORED_OUTCOME_TYPE_CHANGED` judges stored outputs only. A read of a run that ended with the old code gives `NotRead` with `RUN_ERROR_CODE_UNKNOWN`, and a durable function that meets it is quarantined with `RECORD_UNREADABLE`.

## Workflow Versions

A durable function or a graph names its `version` (1 to 32,767). A start runs the version that it names, a rerun runs the version of its source, and a schedule fire runs the version that the schedule names. A run keeps the version that it started on. To change the code of a workflow that has open runs:

1. Add the new code as a new version, and keep the old version declared in `Definitions` until its open runs end. `perennial check --live` reports `VERSION_WITH_OPEN_RUNS_REMOVED` when an open run's version is missing.
2. Start new runs on the new version.
3. For a change that is safe inside one version, declare a `Patch("name")`, list it in `patches=` of the durable function (TypeScript: `patches`, Rust: `.patch(PATCH)`), and branch on `await ctx.patch_applies(patch)`. A patch that the function does not list is the problem `PATCH_NOT_DECLARED`, and `perennial check` exits with 8. The call is true in a run that first asks for the patch on the new build, and false in a run whose record already goes past that first call. The first call decides the answer for the run, until a new segment: each later call gives the same answer and records nothing. For a second change, declare a second patch.
4. `await app.move_to_version(run, version=, reason=)` moves an open durable-function run to another registered version. The next wake-up of the run replays on that version. A quarantined run has no wake-up until you unblock it: move it first, then call `app.unblock(run, quarantine=, reason=)`. `await app.ops.replay_test(max_runs=)` replays the open durable-function runs (active or paused) on this build, with no side effects, and reports the runs that this build cannot replay. It runs no step, and it does not test graph runs. It also reports a run whose next inline or database step has no body in this build.

## A Rolling Deploy

Each worker writes its definitions to the database when it starts: the queue, the time limit, the retry policy and the retention of each task, the code schedules of its schedule set and the `Cluster` settings. The newest start wins, and the next send uses its values.

1. In CI: `perennial check app:app`.
2. Before the deploy: `perennial check app:app --live` against the database. Fix each problem.
3. Start the workers of the new build, from their own files. Both builds run at once for a while. Do not replace the files of a running worker: a child process that starts later loads the new ones (see [Worker Architecture](/perennial/workers/worker-architecture/#the-files-of-a-running-worker)). A worker of the old build that starts again deletes a code schedule of the same schedule set that only the new build lists. A live worker of the new build writes it again when that worker stops: see [One Schedule Set for Each Service](/perennial/scheduling/scheduler-overview/#one-schedule-set-for-each-service).
4. Stop each worker of the old build with its deploy tool, which sends `SIGTERM`. The worker stops claiming, finishes its running work and exits. `app.ops.drain_worker(worker_id, reason=)` does the same from another process, but a tool that always restarts then starts the old build again. [Rolling Deploys](/perennial/operations/rolling-deploys/) has the settings for Kamal, Docker, Kubernetes and systemd. A worker that is killed without a drain fails its running attempts, unless their retry policy names `PROCESS_LOSS_CODES`: see [Deploy without Failed Attempts](/perennial/tasks/retry-policy/#deploy-without-failed-attempts). See also [Upgrading the Release Line](/perennial/operations/upgrading-the-release-line/).
5. A producer that must make no run during the switch is built with `refuse_sends_and_starts=True`. Its sends, starts, `signal_or_start` calls and reruns answer `SENDS_AND_STARTS_TURNED_OFF`. Reads, waits, signals and the other operator calls work.

## Next Steps

- [Upgrading the Release Line](/perennial/operations/upgrading-the-release-line/)
- [Heartbeats & Recovery](/perennial/workers/heartbeats-recovery/)
