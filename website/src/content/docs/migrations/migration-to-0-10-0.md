---
title: Migrating to 0.10.0
section: site
summary: What to change to move a Python, TypeScript or Rust program from 0.9.0 to 0.10.0 - the new database, the renamed limits in bytes, the access of the web UI, the new codes, the definitions that the check now refuses, the check and the gauge of the feed sequencer, and the Rust log filters that name a module of the core.
related: [../changelog, migration-to-0-9-0, ../operations/upgrading-the-release-line, ../operations/deployment-topology, ../workers/heartbeats-recovery]
tags: [migration, 0.10.0, breaking-changes, database]
---

# Migrating to 0.10.0

0.10.0 needs a new database. It does not upgrade a database that 0.9.0 installed, and the runs, results, history and operator-made schedules of 0.9.0 do not move to it. 0.10.0 can run on its new database beside 0.9.0 on the old one, so the upgrade needs no full stop: see [Upgrade Order](#upgrade-order). Your definitions keep their form, except the deadline of a workflow (see [The Deadline of a Workflow](#the-deadline-of-a-workflow)) and the two limits in bytes: see [The Limit of a Stored Value](#the-limit-of-a-stored-value) and [The Names of the Limits in Bytes](#the-names-of-the-limits-in-bytes). The check of 0.10.0 also refuses some definitions that 0.9.0 took: see [Definitions That the Check Now Refuses](#definitions-that-the-check-now-refuses).

To see which release installed a database, read its migration chain:

```sql
SELECT version FROM perennial.perennial_migrations;
```

A database of 0.9.0 holds the version 1. A database of 0.10.0 holds the version 2.

## Upgrade Order

1. Change the code for 0.10.0 while 0.9.0 still runs, and check it:
   - Change the range of the package: `perennial-engine~=0.10.0` in Python, `"~0.10.0"` in TypeScript and Rust.
   - Write the two limits in bytes with their new names. See [The Limit of a Stored Value](#the-limit-of-a-stored-value) and [The Names of the Limits in Bytes](#the-names-of-the-limits-in-bytes).
   - Write the deadline of each workflow with `RunDeadline`. See [The Deadline of a Workflow](#the-deadline-of-a-workflow).
   - Give each mount of the web UI its `access`. See [The Access of the Web UI](#the-access-of-the-web-ui).
   - Add the new codes where your code lists every built-in code, every wake-up end code, every deployment code, every call name or every check problem code, and the new event where it lists every feed event. See [The New Codes](#the-new-codes).
   - Run `perennial check` with 0.10.0 on your definitions, for example in CI. It needs no database. It refuses what `create` of 0.10.0 refuses, so a definition that 0.10.0 does not take shows before you move to 0.10.0. See [Definitions That the Check Now Refuses](#definitions-that-the-check-now-refuses).
2. Write down the state that an operator made at run time on 0.9.0. The new database does not have it: the schedules made with `app.schedules.create`, the paused schedules (`app.schedules.pause`), the paused queues (`app.queues.pause`) and the changed run limits (`app.limits.set_max_open`). The schedules of your definitions come back by themselves: a worker that starts writes the schedules of its set.
3. Make a new database for 0.10.0. Keep the database of 0.9.0: its workers still need it. 0.10.0 runs beside 0.9.0, so no full stop is needed.
4. Give the process supervisor of the 0.10.0 workers at least the stop grace that a 0.10.0 worker logs at its start: 287 s with the default `shutdown_wait_limit` (25 s), `self_stop_after` (120 s) and `beat_interval` (30 s). 0.9.0 logged 557 s with its default `shutdown_wait_limit` of 300 s. The new default of 25 s ends a body that runs longer at each stop: set `shutdown_wait_limit` above your longest body, and the stop time of the supervisor above that. For a platform with a shorter stop time, see rule B of [Restart Settings](/perennial/workers/worker-architecture/#restart-settings).
5. Start one 0.10.0 worker on the new database. It installs the schema. Then start the other 0.10.0 workers, and make again the state of step 2.
6. Move each app to 0.10.0 and the new database. A process loads one release, so each app process is either of 0.9.0 or of 0.10.0. A 0.10.0 app writes to the new database, and the 0.9.0 workers go on with the open runs of the old one.

   An app that sends in a transaction of its own, separate database, has an outbox there, and an outbox belongs to one installation of Perennial. For such an app: stop its 0.9.0 processes, let the 0.9.0 workers deliver what is in the outbox, and drop the two outbox tables. Name the schema that your `AppDatabase` declares (default `public`):

   ```sql
   DROP TABLE public.perennial_app_outbox, public.perennial_app_outbox_owner;
   ```

   Then install the outbox again with 0.10.0, and start the 0.10.0 app. This app sends nothing between its stop and its start. See [Send in Your Transaction](/perennial/operations/send-in-your-transaction/).
7. Keep the 0.9.0 workers running on the old database until their open runs end. See [Open Runs, History and Operator State](#open-runs-history-and-operator-state).
8. Stop the 0.9.0 workers when no open run is left, and each 0.9.0 process that still waits or reads. To drain the workers, see [Drain the Workers of the Old Build](/perennial/operations/upgrading-the-release-line/#drain-the-workers-of-the-old-build).

To use the database of 0.9.0 for 0.10.0 instead, stop every 0.9.0 process after step 2, and drop the schema of 0.9.0:

```sql
DROP SCHEMA perennial CASCADE;
```

**This deletes every run, result and schedule in the schema.** Make a backup first if you can need them again. Then go on with steps 4 and 5, and start the apps. No app can send between the stop of 0.9.0 and the start of the first 0.10.0 worker.

A process on a database of the other release is refused, and it changes nothing in the database:

| Case | Answer |
|------|--------|
| A 0.10.0 worker or app on a database of 0.9.0 | `DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH`. The worker exits with the code 3 (`DEPLOYMENT_PROBLEM`), and a restart gives the same refusal: the cure is a new database. A call of an app gives `DeployError` with this code (retry `AFTER_DEPLOYMENT_CHANGE`), and its detail names the schema version of the database and that of the release. |
| A 0.9.0 worker or app on a database of 0.10.0 | `DATABASE_SCHEMA_NOT_OWN_CHAIN`. |

## Open Runs, History and Operator State

- **See the open runs of 0.9.0** in its web UI, or with `GET /api/tasks?live_only=true` of its web API.
- **A run that cannot end in time**, for example a workflow that waits for a signal, a long sleep, or a run on a paused queue: cancel it on 0.9.0, or let it end there. Start it again on 0.10.0 by hand if you need it, with its input.
- **Keep the history of 0.9.0**: keep its database, or make a backup of its schema `perennial` with `pg_dump`. Only 0.9.0 reads its runs and results. If 0.9.0 ran with a `stored_value_limit_bytes` of 256 MiB, `pg_dump` can refuse the schema (see [The Limit of a Stored Value](#the-limit-of-a-stored-value)): then keep the database.
- **Operator state does not move**: make again on 0.10.0 each schedule of `app.schedules.create`, each pause of a schedule or a queue, and each change of a run limit (step 2 of [Upgrade Order](#upgrade-order)).

## The New Codes

### The Error Code of an Attempt That Its Worker Does Not Hold

`ATTEMPT_LOST_NOT_HELD_BY_WORKER` ends an attempt that the database shows as begun by a worker that lives and does not hold it. A failover to an asynchronous standby can leave such an attempt, when it loses the record of the end. In 0.9.0 the run stayed open until that worker stopped. See [After a Failover to an Asynchronous Standby](/perennial/operations/deployment-topology/#after-a-failover-to-an-asynchronous-standby).

- **A match over every built-in code needs the new case.** The type checker or the compiler names the place.
- **`PROCESS_LOSS_CODES` does not hold the code**, because the body has normally run to its end. To run such a body again, name the code in the retry policy beside `PROCESS_LOSS_CODES`: `on=(*PROCESS_LOSS_CODES, BuiltInCode.ATTEMPT_LOST_NOT_HELD_BY_WORKER)` in Python, `on: [...PROCESS_LOSS_CODES, "ATTEMPT_LOST_NOT_HELD_BY_WORKER"]` in TypeScript, `.on_built_in(PROCESS_LOSS_CODES).on_built_in(&[BuiltInCode::AttemptLostNotHeldByWorker])` in Rust. A retry repeats the effects of the body, unless its calls to other systems use the operation key of the attempt (`attempt.operation_key`; TypeScript: `attempt.operationKey`; Rust: `attempt.operation_key()`). See [Fencing Token](/perennial/concepts/fencing-token/). A policy is stored with the run at its send, so a changed policy holds for the runs that are sent after the change.
- **A task and an inline step behave in another way than in 0.9.0.** In this state 0.9.0 ended the attempt with `ATTEMPT_LOST_WITH_WORKER` when its worker stopped, and `PROCESS_LOSS_CODES` ran the body again. In 0.10.0 the caller of the task or the durable function gets the failure, unless the policy names the new code.

The wake-up end code `NOT_HELD_BY_WORKER` says the same of a turn of a workflow run. 0.9.0 gave such a turn `WORKER_LOST`, so a count of `WORKER_LOST` no longer holds these turns. A match over every wake-up end code needs the new case too.

### The End of a Child Process That Ends Itself

0.9.0 ended the run of a fresh child process with `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` whenever that child died with the run alone in it. It blamed the run, also when the child ended itself for a cause that the protocol names. 0.10.0 reads the exit code of the child:

| The child | 0.9.0 | 0.10.0 |
|-----------|-------|--------|
| ends at a defect of Perennial before any body began in it (86, new), or sends a frame of another protocol version | `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`, blamed | `ATTEMPT_LOST_SEAT_DEFECT` for every run in it, not blamed |
| ends at a defect of Perennial after a body began in it: its core stopped (80), the engine of a wake-up panicked (84), the worker sent it a frame that it cannot read (72), or it sent a frame that breaks the protocol | `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`, blamed | `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`, blamed: a body can have caused it |
| TypeScript: the thread seat of the run cannot start, or ends before it is ready | `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`, blamed | `ATTEMPT_LOST_SEAT_START_FAILED`, and the child goes on |
| dies by a signal, or exits with a code that is not a code of the protocol | `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` | `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` |

- **A match over every built-in code needs the case `ATTEMPT_PASSED_CHILD_MEMORY_LIMIT`** (Rust: `BuiltInCode::AttemptPassedChildMemoryLimit`). No client of 0.10.0 gives it: the worker replaces a child above its memory limit after its runs end. A match over every wake-up end code needs `MEMORY_LIMIT_ALONE_IN_FRESH_CHILD_PROCESS`, and a match over the cause of a task that runs alone needs `PASSED_MEMORY_LIMIT_ALONE` (Python: `PassedMemoryLimitAlone`; Rust: `RunsAloneCause::PassedMemoryLimitAlone` and `TaskPlacementCause::PassedMemoryLimitAlone`).
- **`PROCESS_LOSS_CODES` now retries the runs of a defect of Perennial before any body began**, because `ATTEMPT_LOST_SEAT_DEFECT` is in the set. In 0.9.0 they ended as a crash, which the set does not hold. A defect after a body began stays a blamed crash, as in 0.9.0, so the crash limit can find a body that causes it each time.
- **A match over every child exit code needs `DEFECT_BEFORE_ANY_BODY` (86)**, if your supervisor reads the exit codes of the child processes.

### The End of an Attempt That the Client Ends

0.9.0 ended an attempt with `UNHANDLED_EXCEPTION` also when the client, and not the body, ended it. 0.10.0 gives each such cause its own code:

| Cause | 0.10.0 | In `PROCESS_LOSS_CODES` |
|-------|--------|-------------------------|
| No body ran: the runtime of the client process was ending, or the run could not be handed to the body | `ATTEMPT_LOST_BEFORE_BODY_START` | yes |
| The child process ended while the body ran: the body may have run in part | `ATTEMPT_LOST_AS_CHILD_PROCESS_ENDED` | yes |
| The body returned, and its result was lost before it went out | `ATTEMPT_LOST_AFTER_BODY_RETURNED` | no |
| The body returned, and the encode of its value raised | `RESULT_ENCODE_RAISED` | no |
| A defect of the client or its bridge | `ATTEMPT_LOST_CLIENT_DEFECT` | no |

- **A match over every built-in code needs the new cases.**
- **A policy with `PROCESS_LOSS_CODES` retries the first two causes.** A body that ran in part runs again: give each outside effect the operation key of the attempt.
- **A policy with `UNHANDLED_EXCEPTION` no longer retries these causes.** Name the codes that the policy must retry.
- **A Python or TypeScript database step whose connection is lost runs again**, as in Rust. In 0.9.0 it ended `UNHANDLED_EXCEPTION` when the body did not catch the error of the loss.

### The Deployment Code of a Database of an Older Release

`DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH` is a new member of `DeployCode` in the three clients (Rust: `DeployCode::DatabaseSchemaHasNoUpgradePath`, also in `ReasonCode` and `CallerStatementCause`). A match over every member needs the new case. The web API answers the code with HTTP 409. Its fix is a change of the deployment: a new database, or the steps of [Upgrade Order](#upgrade-order).

### A New Deployment Code of `serve` and of a Test Runtime

`VALUE_OVER_REGISTERED_LIMIT` is a new member of the deployment codes of `serve` and of the creation of a test runtime: `ServeDeploy` and `TestCreateDeploy` of `perennial.sets` in Python, of `perennial-engine/sets` in TypeScript and of `perennial::sets` in Rust. A worker gives it when a value codec makes the stored input of a code schedule larger than the stored value limit (see the third rule of [Definitions That the Check Now Refuses](#definitions-that-the-check-now-refuses)). A match over every member needs the new case.

### The Code of a Full Client

`CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED` is a new member of `TransientCode` in the Python and TypeScript clients. A client has at most 65,536 calls in flight: for each event loop in Python, for the process in TypeScript. In 0.9.0 the call past the limit raised `TooManyPendingCalls` in Python and threw a `PerennialDefect` in TypeScript. Now it answers with its own refusal, for example `NotSent(TransientError)`. Nothing was sent, and a later call can work. A match over every member needs the new case.

### The Deployment Code of a Refused Server Certificate

`DATABASE_SERVER_CERTIFICATE_REFUSED` is a new deployment code. A call or a worker gives it when it refuses the certificate of the database server: an unknown authority, a certificate for another host name, or a time outside its validity. In 0.9.0 the code was `DATABASE_UNREACHABLE`, a passing fault, and a worker tried again for minutes before it ended with exit status 4. It now ends at once with exit status 3. A match over every deployment code needs the new case. See [Database TLS and Rights](/perennial/configuration/database-tls-and-rights/#tls).

### The Feed Event of a Task That Runs Alone

`TaskPlacementChangedEvent` is a new member of `FeedEvent` in the three clients (Rust: `FeedEvent::TaskPlacementChanged`). It says that the attempts of a task began to run alone, or share a process again. A match over every feed event needs the new case. See [A Task That Crashes Shared Child Processes](/perennial/workers/execution-modes/#a-task-that-crashes-shared-child-processes).

The three calls of `app.tasks` add `TASK_STATE`, `RUN_TASK_ALONE` and `SHARE_TASK_AGAIN` to `CallName` in the three clients (Rust: `CallName::TaskState`, `CallName::RunTaskAlone`, `CallName::ShareTaskAgain`). A match over every call name needs the new cases.

### The Reason of a Send Whose Work Ended with No Answer

`WorkEndedWithNoAnswer` is a new member of `WhyUnknown` in the three clients (its `kind` in TypeScript: `WORK_ENDED_WITH_NO_ANSWER`). In 0.10.0, sends that wait for a connection go together ([Groups of Sends](/perennial/internals/performance/#groups-of-sends)). When Perennial ends its work on such a group before it has the answer, each call of the group gives `MaybeSent` with this reason, and the log of the process has the cause. The repair is that of a lost reply: `app.repeat`. A match over every member needs the new case. See [When a Repeat Is Refused](/perennial/tasks/errors/#when-a-repeat-is-refused).

### Four New Findings of `perennial check --live`

`STATEMENT_TIMEOUT_OFF`, `POOLED_SESSION_LACKS_PLANNER_SETTINGS`, `TASK_RUNS_ALONE` and `DATABASE_SERVER_IDENTITY_NOT_VERIFIED` are new members of `CheckProblemCode` in the three clients. A match over every member needs the new cases. They are findings, so a check that ended with the exit code 0 on 0.9.0 can end with 7 now. Repair what the finding names, or let the CI job accept 7. The exit numbers do not change. See [Exit Codes](/perennial/cli/#exit-codes).

### The Code and the Field of a Refused Recorded Call

In 0.9.0 a refused argument of `ctx.send`, `ctx.start` and `ctx.signal_or_start` (TypeScript: `ctx.signalOrStart`) gave `InvalidCall` with the code `INPUT_REFUSED` and the field `input`, whatever the argument was. In 0.10.0 the call and its replay give the code and the field of the refusal, the same as outside a durable body. For example, a `start_by` that is not after the due time gives `DEADLINE_NOT_AFTER_DUE_TIME` at `start_by` (TypeScript: `startBy`).

- **A body that compares the code with `INPUT_REFUSED` needs the real codes.** Read `code` and `field` of the `InvalidCall`.
- **A match over every member of the code set of the call needs new cases.** `RecordedSendInvalid`, `RecordedKeyedSendInvalid` and `RecordedSignalOrStartInvalid` get `NAME_INVALID`. `RecordedSendInvalid` and `RecordedKeyedSendInvalid` get `QUEUE_NAME_INVALID`. The type checker or the compiler names the place.
- **A run id that the worker cannot make is not recorded.** When the clock of the worker is outside the time range of an id (`ID_GENERATION_FAILED`), the wake-up ends with a warning, and the run is due again after 5 seconds. 0.9.0 recorded the call as refused.

### Two New Causes of a Failed Caller Transaction

`SQLSTATE_NOT_CLASSIFIED` and `CALLER_DRIVER_FAILED` are new members of `CallerTransactionCode` in the three clients (Rust: also in `CallerStatementCause` and `ReasonCode`). A match over every cause needs the two new cases. They are the cause of a `CallerTransactionFailed` when a statement of a call in your transaction fails and no other code names the failure:

- `SQLSTATE_NOT_CLASSIFIED`: the server refused the statement with a SQLSTATE that Perennial does not list, for example `26000` behind a pooler that keeps no prepared statements. `detail` has the SQLSTATE and the text of the server.
- `CALLER_DRIVER_FAILED`: the driver gave no SQLSTATE that can be read. `detail` has the text of the driver.

0.9.0 raised `PerennialDefect` (in Rust, a panic) for both. A program that caught the defect to roll back now gets the refusal: the transaction can only roll back, and the retry is `AFTER_CALLER_TRANSACTION_RESTART`. The defect stays for one case: the driver also fails the statement that ends the transaction, with no answer of the server.

A wrong count of rows stays a defect. When a statement of Perennial that gives one row gets no row or 2 or more rows from your driver, 0.9.0 raised `CALLER_DRIVER_FAILED` in Python and TypeScript. 0.10.0 raises `CONTRACT_BROKEN` with the cause `OneRowStatementGaveNoRow` or `OneRowStatementGaveRows`, whose text names the statement and the count, in the three clients. Before the defect goes on, the transaction can only roll back.

## Definitions That the Check Now Refuses

`perennial check` and `create` run the same rules. Three rules of 0.10.0 refuse definitions that 0.9.0 took:

- **`END_HOOK_CYCLE` finds more cycles.** An edge from a workflow W to a workflow X is a hook edge when a run hook of W, or an end hook of a node of its graph, targets X. It is a child edge when a node of the graph of W starts X. A cycle with at least one hook edge is refused, and the detail names the workflows of the cycle in their order. 0.9.0 saw only cycles of run hooks. A target that a durable function may start makes no edge: the body decides whether it starts it.
- **Python: a decorated durable body is read like a plain one.** Under a decorator with `functools.wraps`, the check of 0.9.0 looked up the names of the body in the module of the decorator. So a clock read through an alias (`import time as t`, `t.time()`) passed, and a step target could be refused as one that the check cannot name. 0.10.0 reads the names in the module of the body. A graph builder under such a decorator is read in the same way.
- **`SCHEDULE_INPUT_TOO_LARGE` counts the stored form of the input of a code schedule.** The stored form has one header byte before the JSON text, so an input of exactly the stored value limit is refused. 0.9.0 took it, and then refused each fire of the schedule. With a value codec that makes the input longer, the check passes and the worker does not start: it gives `VALUE_OVER_REGISTERED_LIMIT`. Make the input smaller, or raise the limit.

Run `perennial check` with 0.10.0 before the upgrade (step 1 of [Upgrade Order](#upgrade-order)).

## The Live Check Reports a Server That Is Not Verified

`perennial check --live` has the new finding `DATABASE_SERVER_IDENTITY_NOT_VERIFIED`: a URL of the app names a server that is not local, with an `sslmode` below `verify-full` and without `channel_binding=require`. A database in another container is not local. Set `sslmode=verify-full` or `channel_binding=require` in the URL (see [TLS](/perennial/configuration/database-tls-and-rights/#tls)), or accept the exit code 7 in the job. A worker logs the same line before it connects, and it refuses nothing. For the new member of `CheckProblemCode` and the exit code 7, see [Four New Findings of `perennial check --live`](#four-new-findings-of-perennial-check---live).

## Step Reads After Retention

Retention removes a large workflow run in parts, so the end of a task step can go before the run. 0.9.0 then answered `CANCELLED_BY_WORKFLOW_ENDING` for such a step in `app.step` and `app.steps`, a cause that the step never had. 0.10.0 gives `NotRead(RunDroppedByRetention)`, or `NotRead(RunDroppedOutsideRetention)` when another thing removed the end, and the detail names the task run. A program that matched `CANCELLED_BY_WORKFLOW_ENDING` on such a step gets this answer now. A page of steps is refused only for a step that it holds. The text of the reason is now "Retention removed the run, or a part of its record that this read needs." A cancelled child workflow step gives the cause that it stored when the child ended.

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

## The Exit Codes of the Worker

`perennial worker` gives the exit code 4 for every transient cause: an unreachable database, a deadlock, a serialization conflict and others. Its name now says that.

| Client | 0.9.0 | 0.10.0 |
| --- | --- | --- |
| Python | `WorkerExitCode.DATABASE_UNREACHABLE` | `WorkerExitCode.TRANSIENT_ERROR` |
| TypeScript | `"DATABASE_UNREACHABLE"` of `WorkerExitCode` | `"TRANSIENT_ERROR"` |
| Rust | `WorkerExitCode::DatabaseUnreachable` | `WorkerExitCode::TransientError` |

- The number stays 4. Change nothing for it in the settings of a supervisor.
- The transient code `DATABASE_UNREACHABLE` (`TransientCode`) is another thing and keeps its name.

The new exit code 9, `DEPLOYMENT_PROBLEM_MAY_CLEAR` (Rust: `WorkerExitCode::DeploymentProblemMayClear`), takes six causes out of the exit code 3. They can pass with no change of the deployment: `CHILD_START_HOOK_FAILED`, `CHILD_BOOT_ATTEMPTS_EXHAUSTED`, `SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS`, `RUN_LIMIT_WAIT_CYCLE_WITH_ANOTHER_BUILD`, `DATABASE_READ_ONLY` and `DATABASE_SERVER_DISK_FULL`. `perennial check --live` gives 9 for `DATABASE_SERVER_DISK_FULL`, the only one of them that it can meet. `perennial installation reset` gives 9 for the ones that it meets.

- Start the worker again after 4, 5, 9 and 70. In systemd, `RestartPreventExitStatus=1 2 3 6 64` stays right.
- A supervisor that lists the codes after which it starts the worker again needs 9 in its list.
- A match over every member of `WorkerExitCode` needs the new case.
- The deployment code `WORKER_STOPPED_DURING_CHECK` is gone. A listener that was closed during its probe gives the transient code `DATABASE_CONNECTION_LOST`.

A Rust `worker` command that a defect ended (a panic of `serve`, for example at repeated defects of a child process slot) now exits 70, as the Python and the TypeScript command do, after the line `WORKER_DEFECT: <cause>` on stderr. 0.9.0 ended it with 101, the exit code of Rust for a panic that leaves `main`.

- A Rust match over every member of `WorkerExitCode` needs the new case `WorkerExitCode::WorkerDefect`.
- A supervisor that starts the worker again after 101 needs 70 in its list in place of 101.

## The Deadline of a Workflow

A definition names the kind of its deadline, in the same words in the three clients:

| Client | 0.9.0 | 0.10.0 |
| --- | --- | --- |
| Python, a definition | `deadline=timedelta(hours=1)` | `deadline=RunDeadline.after(timedelta(hours=1))` |
| Python, a definition with none | `deadline=None` | `deadline=RunDeadline.NO_DEADLINE` |
| TypeScript, a definition | `deadline: Duration.hours(1)` | `deadline: RunDeadline.after(Duration.hours(1))` |
| TypeScript, a definition with none | `deadline: null` | `deadline: RunDeadline.NO_DEADLINE` |
| Rust, a definition | `RunDeadline::After(length)`, `RunDeadline::NoDeadline` | the same |
| Rust, a start | `call.deadline(RunDeadline::After(length))` | `call.deadline(length)` |

- A start takes a length, or nothing. With nothing, the run has the deadline of its version.
- In Python, leave `deadline` out of a start where you wrote `deadline=None`. The value `None` is refused: it gave the deadline of the version, and could be read as no deadline.
- No start can ask for no deadline. A Rust program that wrote `.deadline(RunDeadline::NoDeadline)` declares the workflow with `RunDeadline::NoDeadline` instead.

## The Answer of `close`

`app.close()` returns a `CloseOutcome` in the three clients; in 0.9.0 it returned nothing. Code that does not read the answer needs no change, unless a type names the old return, such as `Promise<void>` or a Rust function that ends with `client.close().await`.

| Outcome | Meaning |
|---------|---------|
| `NeverConnected` | The app made no call that needs the database. |
| `AlreadyClosed` | The app was closed before. |
| `Closed` | The connections are closed, and every call that writes ended before. |
| `ClosedWithWritesUnfinished(unfinished)` | The connections are closed. `unfinished` calls that write did not end within 5 seconds, and nobody knows whether they committed. The app logs a warning. |

A close that comes while another one runs waits for the end of that one and gives the same answer.

TypeScript gives an object with the `kind` `"NEVER_CONNECTED"`, `"ALREADY_CLOSED"`, `"CLOSED"` or `"CLOSED_WITH_WRITES_UNFINISHED"`.

## The Access of the Web UI

In 0.9.0 the web UI served every request that reached it. In 0.10.0 the mount needs the argument `access`. A mount without it does not compile in Rust and TypeScript, and fails where it is made in Python and in JavaScript.

| 0.9.0 | 0.10.0 |
|-------|--------|
| Python `app.ops.web_ui(allow_commands=False)` | `app.ops.web_ui(access=access, allow_commands=False)` |
| TypeScript `app.ops.webUi({ allowCommands: false })` | `app.ops.webUi({ access, allowCommands: false })` |
| Rust `app.ops().web_ui(false)` | `app.ops().web_ui(access, false)` |

Choose the value of `access` by what stands in front of the mount today:

- **Your server checks the callers before the mount, or only trusted callers reach it.** Keep that check, and open the mount under the host names of the page: `WebAccess.open_to_every_caller(hosts=["ops.example.com"])` in Python, `WebAccess.openToEveryCaller({ hosts: ["ops.example.com"] })` in TypeScript, `WebAccess::open_to_every_caller(["ops.example.com"])` in Rust. List each name that a browser, a proxy or a scraper of `/metrics` puts in `Host`, with no port. A request with another host gets 421 `HOST_NOT_SERVED`.
- **Nothing checks the callers.** Give a rule: `WebAccess.checked_by(rule)` in Python, `WebAccess.checkedBy(rule)` in TypeScript, `WebAccess::checked_by(rule)` in Rust. It gives `NO_ACCESS`, `VIEW` or `VIEW_AND_COMMAND` from the headers of the request, or a failure with its cause when it cannot decide.

See Web UI Mount for [Python](/perennial/monitoring/web-ui-mount/#who-reaches-the-web-ui), [TypeScript](/perennial/typescript/monitoring/web-ui-mount/#who-reaches-the-web-ui) and [Rust](/perennial/rust/monitoring/web-ui-mount/#who-reaches-the-web-ui).

## The Page of the Web UI in a Frame

The web UI of 0.10.0 sends headers that restrict the browser. See [Headers of the Answers](/perennial/monitoring/web-ui-deployment/#headers-of-the-answers).

- A page of your site shows the web UI in a frame: this works when both have the same origin. Serve them under one origin, or open the web UI in a page of its own.
- Your style sheet names fonts or pictures of a third origin: serve them from your own origin, or from the origin of the style sheet.
- The URL of your style sheet has a user name, an IPv6 address or a backslash: the mount is refused where it is made. Give a path of your site, or an `http` or `https` URL whose host is a name or an IPv4 address.

## Rust: Statements of a Caller Transaction

On `tokio-postgres`, the server and not the adapter refuses a parameter text that does not fit its type. The error has the SQLSTATE of the server (`22P02`), and the transaction is then aborted. Roll the transaction back after such an error. The `sqlx` adapter does not change.

## Rust: The Error of a Driver Adapter of Your Own

This is for an app that implements `CallerConnection` for its driver, or that reads a `CallerStatementError`. The field `sqlstate: String` is now `cause: DriverFailureCause`. Before, the empty text stood for each error with no SQLSTATE, and a lost connection had to have a SQLSTATE of class `08`.

Before:

```rust
CallerStatementError {
    sqlstate: error.code().unwrap_or_default().to_owned(),
    message: error.to_string(),
}
```

After:

```rust
CallerStatementError {
    cause: match error.code().map(SqlState::parse) {
        Some(Ok(sqlstate)) => DriverFailureCause::RefusedByDatabase { sqlstate },
        _ if error.is_connection_lost() => DriverFailureCause::ConnectionLost,
        _ => DriverFailureCause::DriverFailed,
    },
    message: error.to_string(),
}
```

`error` is the error of your driver; use the methods that it has. Give `ConnectionLost` for each error of the socket: the server rolls the transaction of a lost connection back, so the call answers a refusal with the cause `DATABASE_CONNECTION_LOST`.

## Python: A Refused Call That a Durable Body Catches

A `ctx` call with no `InvalidCall` outcome can be refused by the client before the call reaches the core: an `until` with no time zone (`ctx.sleep(datetime.now())`), an argument of another type, a member list that the wait does not take, a `ctx.cancel` with no `scope=` or `running_steps=`. In 0.9.0 an `except` around some of these calls hid the refusal: the sleep or the step did not run, and the run could end completed. Such a run is now quarantined with `WORKFLOW_CODE_RAISED`, and the detail names the call and the cause. Such an argument raises `PerennialDefect` now, also where Python raised `TypeError` or `AttributeError` before. Correct the call.

## Python: Thread Locals of a `def` Body

In 0.9.0 each `def` body began with no `threading.local` value, also when a body before it ran on the same thread. In 0.10.0 the values stay on the thread, as in every thread pool: a client that your program keeps in a thread local is made once for each thread. The same holds for the other code of your app that Perennial calls on a thread of its own: a graph builder, a value codec, an event handler. A context variable that a body sets still ends with the body. When a later body must not see a value, remove it at the end of the body.

## Rust: `with_give_up_after` Gives a `Result`

`Client::with_give_up_after(bound)` returns `Result<Client, InvalidConfig>`, also in the blocking client. Add `?`, or match on the result. 0.9.0 panicked for a bound with a part below a microsecond, and for a bound above the maximum. Now the method gives the same problem as `Config::give_up_after` for the same bound. A bound with a part below a microsecond has the code `DURATION_NOT_WHOLE_MICROSECONDS`; the config gave `VALUE_OUT_OF_BOUND` for it.

## TypeScript: A Refused Call That a Durable Body Catches

A `ctx` call with no `InvalidCall` outcome can be refused by the client before the call reaches the core: an option that the call does not take, a length with a part below one microsecond, an `until` that is no time, a member list that the wait does not take. In 0.9.0 a `catch` around the call hid the refusal, the step or the sleep did not run, and the run could end `COMPLETED`. Such a run is now quarantined with `WORKFLOW_CODE_RAISED`, and the detail names the call and the cause. The same holds for a call that has an `InvalidCall` outcome, for example `ctx.signal`, when it gets an argument of another type, such as `undefined` in place of the run. Correct the call.

## TypeScript: A Connection with an Open Transaction

`app.inTransaction` refuses a connection that already has an open transaction, with a `PerennialDefect` before its `BEGIN`. In 0.9.0 the call gave `COMMITTED`, and its `COMMIT` also committed what your program wrote before the call. Remove the `BEGIN` of your program and put its statements in the body. See [Send in Your Transaction](/perennial/typescript/operations/send-in-your-transaction/).

## TypeScript: A Stored Value with a Byte Order Mark

In 0.9.0 the TypeScript client read an output, a signal or a published value that begins with a UTF-8 byte order mark (the bytes `EF BB BF`), and dropped the mark. In 0.10.0 it refuses the value, as the core and the Python and Rust clients do: a wait gives `NOT_READ` with the code `RUN_VALUE_UNREADABLE`. The mark is no part of a JSON text, and Perennial writes none. Only a program with a `valueCodec` can meet one: when its `decode` gives bytes with the mark, remove the mark there.

## Rust: The Core Is Divided into Crates

`perennial-core` depends on seven internal crates: `perennial-core-model`, `perennial-core-telemetry`, `perennial-core-db`, `perennial-core-store`, `perennial-core-operations`, `perennial-core-durable` and `perennial-core-worker`.

- Change nothing in your `Cargo.toml`. Cargo adds the crates to your lock file.
- Do not name one of them as a dependency. They promise no stable API. Use `perennial-engine`.
- The public modules of `perennial-core` keep their paths and their names.

### A Program That Names `perennial-core`

These items of `perennial-core` and `perennial-core-derive` changed or are gone:

- The live check and the replay test run through `ClientCore::run_app_code_request`, for the trait `client::AppCodeOperation`. `ClientCore::run_request` does not take them any more.
- `InstallOutbox::of_client`, `resolve_database`, `expected_perennial_name` and `BuildCaller::App` take the checked settings of the client in place of `CheckedClient`. `CheckLive::of_client` takes the checked settings and the checked app of the client.
- The field `CallerWireRequest.core` is a `&ClientCalls` in place of a `&ClientCore`.
- Removed from `perennial-core`: `client::RegisteredNameCache`, `client::RegistryId`, `client::Remembered`, `client::AnyAnswer` and `Connected::names`. Nothing wrote into that cache, and no hook of the test runtime takes an `AnyAnswer` any more.
- The re-export `refusal::RefusalOf` is gone. Use `refusal::convert::RefusalOf`.
- `db::UnknownOutcomeCause` and `refusal::WhyUnknown` have the new member `WorkEndedWithNoAnswer`. A `match` that names every member needs it.
- Removed from the worker manifest: `partition_maintenance_interval_seconds`, `retention_sweep_interval_seconds` and `retention_delete_batch_size`, and their types `worker_manifest::MaintenanceIntervalSeconds`, `SweepIntervalSeconds` and `DeleteBatchSize`. No code read them. A manifest that sets one is refused, as with each unknown key.
- Removed from `perennial-core-derive`: the derives `ErrorCatalog` and `ErrorClassValues`, with their attributes `error_catalog`, `error_class` and `error_slot`. Their output named a private module of `perennial-core`, so no other crate could use them.

### Log Filters That Name a Module

The target of a log event begins with the name of its crate.

- `perennial_core=debug` still covers every event of the core.
- A filter with a module, such as `perennial_core::worker=debug`, can cover no event any more. Nothing reports it.
- The logger names, such as `perennial.worker`, do not change in any client. Python and TypeScript need no change.

| Filter in 0.9.0 | In 0.10.0 |
|-----------------|-----------|
| `perennial_core::worker` | `perennial_core_worker::worker` |
| `perennial_core::workflow_engine` | `perennial_core_durable::durable` and `perennial_core_store::workflow_engine` |
| `perennial_core::broker` | `perennial_core_store::broker` and `perennial_core::live_check` |
| `perennial_core::operations` | `perennial_core_operations::operations`, `perennial_core_store::broker` and `perennial_core_model::wire` |
| `perennial_core::db` | `perennial_core_db::db` |
| `perennial_core::telemetry` | `perennial_core_telemetry::telemetry`, `perennial_core_worker::worker`, `perennial_core_db::db`, `perennial_core::cluster_gauges` and `perennial_core_model::core` |
| `perennial_core::core` | `perennial_core_store::history` and `perennial_core_model::core` |
| `perennial_core::client` | `perennial_core::client` and `perennial_core_store::broker` |
| `perennial_core::refusal` | `perennial_core_worker::worker` |
| `perennial_core::web` | `perennial_core::web`, no change |

## A Task That Crashed Runs Alone

After a crash of a shared child process with no known cause, 0.10.0 runs the next attempts of each task of that process alone. A task that crashes there runs alone until 100 of its attempts in a row end without a crash. 0.9.0 ran only the retry of the same run alone.

- A worker without an isolated group runs one such attempt at a time, so the runs of such a task can wait longer. Add `IsolatedProcesses` to the worker when such runs wait. See [Execution Modes](/perennial/workers/execution-modes/).
- To keep the rule of 0.9.0, set `Cluster(suspected_tasks=SuspectedTasks.KEEP_SHARED)` (TypeScript: `suspectedTasks: "KEEP_SHARED"`, Rust: `.suspected_tasks(SuspectedTasks::KeepShared)`).

## The Check and the Gauge of the Feed Sequencer

The health check `FEED_SEQUENCER_LAG` and the gauge `perennial.feed.sequencer.stalled_for` now count the time that an event group has waited. They also report a sequencer that moves groups more slowly than they are written, a fault that 0.9.0 hid.

- In 0.9.0 the check failed only when the same group stayed the oldest for 10 seconds, and the gauge was the time since the oldest pending group last changed. A sequencer that still moved groups passed, and the gauge stayed near 0.
- A health read of `FEED_SEQUENCER_LAG` that passed with 0.9.0 can fail now.
- The shipped alert `PerennialFeedSequencerStalled` (the gauge above 60 s for 1 minute), and an alert or a dashboard of your own on the gauge, fire in this case too. Check what such an alert pages before the upgrade. See [Dashboards and Alerts](/perennial/observability/dashboards-and-alerts/).

## Database Steps Behind a Transaction Pooler

A `SET LOCAL synchronous_commit = off` in the body of a database step no longer makes the commit of that step asynchronous. The commit takes the value of the server, as it does on a direct connection. For an asynchronous commit, write in a transaction of your own, outside the step.

A session-level `SET` of the body no longer holds after the step for the settings that Perennial relies on. [No Session Settings on a Shared Connection](/perennial/troubleshooting/pgbouncer/#no-session-settings-on-a-shared-connection) names them.

## A Stop of the Whole Unit Drains

A supervisor that sends `SIGTERM` to every process of a worker, as systemd does with its default `KillMode=control-group`, no longer ends the child processes of the TypeScript and Rust clients at once. They go on, and the worker drains them, as with Python. So such a stop can now take up to the drain time. Check the stop time of the supervisor by rule A or rule B of [Restart Settings](/perennial/workers/worker-architecture/#restart-settings).

## Connections

- **Idle connections close.** A connection pool closes a connection that waited for a call longer than `close_idle_after` (TypeScript: `closeIdleAfter`). The default is 10 minutes. To keep every connection open, as 0.9.0 does, set `IdleClose.NEVER` (Rust: `IdleClose::Never`) in the database settings.
- **Perennial sets `statement_timeout` on its sessions.** A pool that keeps its session sets `statement_timeout` when the server has no limit or a longer one: the longer of `acquire_timeout` (TypeScript: `acquireTimeout`) and 30 s, or the `beat_interval` of a worker when that is longer, plus 10 s. That is 40 s with the default settings. A database step sets its own limit for its transaction. Behind PgBouncer in transaction mode the session is not its own, and the pool sets nothing: `perennial check --live` reports `STATEMENT_TIMEOUT_OFF` when `statement_timeout` is 0 there.

## The Web UI and Its API

- **A page of `GET /api/tasks` with `task_name` or `origin` can be short.** Such a page looks at 10,000 runs at most. It can hold fewer entries than `size`, or none, and still have a next page. A script of your own must read on with `after=<next_cursor>` until `has_more` is `false`. A script that stops at the first short page misses runs.
- **A base path that is no path of the site is refused with status 400.** This concerns a site that gives the web UI a base path from a request header. The rule is on [Web UI Mount](/perennial/monitoring/web-ui-mount/#paths).
- **A published value can have the kind `removed`.** Its value was the result of a task run whose record is gone. Before, `kind` was `shown`, `too_large_to_show`, `erased` or `unreadable`. A script that handles every `kind` needs the new case.

## Cancel of an Absent Task Run

`app.cancel` on a task run that it does not find now reports the reason of the absence instead of always returning `RUN_NOT_FOUND`:

- `RUN_NOT_FOUND_MAY_STILL_COMMIT` (retry `AFTER_TARGET_STATE_CHANGE`) when the id window of the run is still open,
- `RUN_NOT_FOUND` (retry `NEVER`) when the window is closed,
- `RUN_DROPPED_BY_RETENTION` or `RUN_DROPPED_OUTSIDE_RETENTION` when retention removed the run, and
- `TASK_RUN_IS_STEP_OF_WORKFLOW_RUN` with the owning workflow run when cancelling the task run of a running inline or database step.

Code that matched only `RUN_NOT_FOUND` after a cancel now needs the other absence codes.

## Test Runtime: Armed Lost Replies

Each armed `lose_next_reply` (TypeScript: `loseNextReply`, Rust: `lose_next_reply`) now stands for one call across Python, TypeScript and Rust. Arming the same call twice makes the next two calls lose a reply, and closing the runtime fails if any armed lost reply was not used. A test that armed the same call twice and made one call now needs one arm per call.

## Next Steps

- [Changelog](/perennial/changelog/)
- [Upgrading the Release Line](/perennial/operations/upgrading-the-release-line/)
- [Versions and Breaking Changes](/perennial/operations/versions-and-breaking-changes/)
