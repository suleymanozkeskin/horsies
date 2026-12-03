---
title: Upgrading the Release Line
section: shared
summary: How to deploy a release that changes the release line - the horsies upgrade command in the Python, Rust and TypeScript CLIs, the deploy order, a Kubernetes Job with retries, the one-time stop for the first upgrade and what a stopped first upgrade leaves, exit code 82 and its restart rule, the two ways out of an abandoned drain, and the stored error codes, the stored keys and the custom-code check of the advance to line 3.
related: [deployment-topology, deploying-code-changes, ../workers/worker-architecture, ../workers/heartbeats-recovery, ../cli, ../rust/cli, ../typescript/cli, ../tasks/errors]
tags: [operations, upgrade, release line, horsies upgrade, exit code 82, kubernetes job, deploy order, supervisor]
---

# Upgrading the Release Line

A release line is the number of the contract that all processes of one database share. The line is a number of the cluster, not a version of the package. A release that changes the contract has a new line. A release that does not change the contract keeps the line.

This page tells you what to run and in which order when the line changes.

## Why and When

Two builds of different lines must not run on one database. Their stored rows and their SQL functions differ. A migration that converts rows for the newer line would break a worker of the older line.

| Release | What you do |
| ------- | ----------- |
| Keeps the line (a patch release, or a minor release with no contract change) | Roll out as always. Workers of the old and the new build run side by side. Pending migrations apply at the first start of a process whose schema mode installs, beside live workers. A process of the old build that starts after them also runs: see [Older Builds of the Line](#older-builds-of-the-line). No command is needed |
| Changes the line | Run `horsies upgrade` with the new build, then roll out the new workers and producers. The rest of this page |
| First release with a release line, from a build before it | Stop every worker, scheduler and producer first. See [The First Upgrade](#the-first-upgrade) |

The release notes of a release state its line. `horsies upgrade` of a build that keeps the line ends `ALREADY_SETTLED`, applies the pending migrations of the line, and changes nothing else. It is safe to run on every deploy.

### Older Builds of the Line

A release that keeps the line can add migrations. These migrations are `Online`: they run beside live workers, and they keep the contract of the line. The contract check of CI proves this for each release of a line.

A process of an older build of the line starts on a database that holds these newer migrations, in every schema mode. For example, a pod of the old build restarts during a rolling deploy, before the rollout replaces it. With `MIGRATE_AND_VALIDATE`, the old build starts when all three conditions are true:

- The stored release line is the line of the build, and it does not migrate: it is settled at that line, or an advance from that line is requested (a drain).
- The migrations up to the newest version of the build are its own chain, each recorded as succeeded with its checksum.
- No newer migration is recorded as failed.

`OBSERVE_ONLY` and `ASSUME_INITIALIZED` run no schema statement, so only the release line decides.

The old build does not apply or change the newer migrations, and does not compare their checksums. Its install applies no migration. On a settled line its `horsies upgrade` ends `ALREADY_SETTLED`. The web UI of the old build serves reads and actions, as the web UI of the newest build does.

During a drain the release line decides first, as in [What Each Process Sees](#what-each-process-sees): a producer of the old build starts, and a worker of the old build exits 82 (`RELEASE_LINE_SUPERSEDED`) while `horsies upgrade` holds the advance.

The old build is refused in these cases:

- The stored line is another line, or an advance migrates. The first operation is refused at once by the release line check: `RELEASE_LINE_NEWER` (a line above the build's), `RELEASE_LINE_NOT_YET_ADVANCED` (a line below it), or `RELEASE_LINE_SUPERSEDED` (an advance away from its line migrates).
- No line is settled, or the migrations up to the newest version of the build are not its own chain. A process whose schema mode installs is refused by its schema install with `database schema version N is newer than this build supports (M)`.
- A newer migration is recorded as failed. A process whose schema mode installs is refused by its schema install with `schema migration N is recorded as failed`, as a process of the build that ships that migration is.

## What an Advance Does

`horsies upgrade` is the only command that advances the line. It runs these steps:

1. It takes the advance lock on a session of its own. A second run ends `ADVANCE_IN_PROGRESS`. On a database before the run tables (line 2 or a build before the release line), it then runs the [custom-code check](#stored-error-codes-in-the-advance-to-line-3), read-only.
2. It reads the stored line and decides. The table in [Outcomes](#outcomes) lists each case.
3. It writes the advance request. Workers of the older line see it within 5 seconds. Each stops claiming, drains its running tasks, ends its liveness row, releases its lock, and exits with code 82.
4. It waits until no worker of the older line holds its liveness lock. It reads the workers every 5 seconds.
5. It writes `MIGRATING`. From now on the database admits no line for writes. This step first waits until every open transaction in which a producer wrote through horsies has ended, at most `pool_timeout_seconds`. When a transaction stays open longer, the step rolls back, reads the workers again after 5 seconds and tries again. After 3 such tries the run ends `LINE_TABLE_LOCK_WAIT_EXHAUSTED`.
6. It runs the pending migrations under the install lock. The last migration settles the new line in its own transaction.

The command starts, stops and kills no process. The older workers stop by themselves, and your orchestrator starts the new ones. The command does not wait for your producers.

### What Each Process Sees

| Process | During the drain (request written) | From `MIGRATING` until the settle | After the settle |
| ------- | ---------------------------------- | --------------------------------- | ---------------- |
| Worker of the older line, running | Stops claiming, drains, exits 82 | Exits 82 at once, with no drain, if it still runs | Starts again only as the old build: exits 82 (`RELEASE_LINE_NEWER`) |
| Worker of the older line, starting | Exits 82 (`RELEASE_LINE_SUPERSEDED`) while the command holds the advance | Exits 82 | Exits 82 |
| Worker of the newer line, starting | Exits 1 (`RELEASE_LINE_NOT_YET_ADVANCED`) | Exits 1 | Starts |
| Producer of the older line | Sends succeed | Sends fail with `RELEASE_LINE_SUPERSEDED`. Nothing is written. Not retryable for this build | Sends fail with `RELEASE_LINE_NEWER` until you redeploy |
| Producer of the newer line | Sends fail with `RELEASE_LINE_NOT_YET_ADVANCED`. Retryable | Same | Sends succeed |
| Web UI | Works | Answers 503 with code `RELEASE_LINE_INCOMPATIBLE` for actions, within the 60 seconds of its cached verdict | Works with the newer build |
| Scheduler | Follows its worker | Follows its worker | Follows its worker |

Older producers keep sending during the whole drain, because the drain ends before `MIGRATING` starts. Their sends are refused only in the short time from `MIGRATING` to your redeploy of the producers. A migration can convert stored rows, so a row that an older producer writes after it would stay in the old format. The refusal prevents that.

Processing pauses from the start of the drain until the first worker of the newer line starts.

When `horsies upgrade` records a migration that the server refused with a permanent SQLSTATE, the line stays `MIGRATING` and a record of the failure stays. While the record stays, a process of the newer line gets `RELEASE_LINE_MIGRATION_FAILED` where the table says `RELEASE_LINE_NOT_YET_ADVANCED`. A process of the older line gets the same codes as in the table. See [A Failed Advance Migration](#a-failed-advance-migration).

## Run the Command

Each client has the command. All three run the same core operation, and they print the same report.

| Client | Command |
| ------ | ------- |
| Python | `horsies upgrade myapp.instance:app` |
| Rust | `./myapp upgrade` |
| TypeScript | `node main.ts upgrade` |

Each takes `--log-level LEVEL` (default `INFO`). See [`horsies upgrade`](/horsies/cli/#horsies-upgrade), [`upgrade`](/horsies/rust/cli/#upgrade) and [`upgrade`](/horsies/typescript/cli/#upgrade).

Run the command with the new build, and give it the same database settings as the app. The command needs two connections of the session pool at once: `pool_size + max_overflow` below 2 ends `SESSION_POOL_TOO_SMALL` before any write.

The report is one line: `horsies upgrade: <OUTCOME>: <text>`. The text names what stays in the database. The outcome name is also in the last log record of the run. Exit code 0 with the report on stdout when the database is at the line of the build. Exit code 1 with the report on stderr for every other outcome. Exit code 2 when the arguments do not parse.

### Outcomes

| Outcome | Meaning | Retry |
| ------- | ------- | ----- |
| `SETTLED` | The older workers drained, the migrations ran, the line is settled | Done |
| `FIRST_LINE_SETTLED` | The database had no release line and no live worker. The chain is installed and the line is settled | Done |
| `ALREADY_SETTLED` | The database is at the line of the build. The pending migrations of the line were applied. Newer migrations of the line stay as they are | Done |
| `RELEASE_LINE_NEWER` | The database is ahead of the build. Nothing was written | No, with this build. Run the build of the database's line |
| `ADVANCE_IN_PROGRESS` | Another run holds the advance. Nothing was written | Yes, after that run ends |
| `ADVANCE_CONFLICT` | An advance to another line has committed migrations. Only a build of that line finishes it. Nothing was written | No, with this build |
| `SESSION_POOL_TOO_SMALL` | The pool admits fewer than 2 connections for this work. Nothing was written | After you raise `pool_size + max_overflow` |
| `POOL_SETTINGS_REFUSED` | The pools could not open. Nothing was written | After you fix the pool settings |
| `CONNECT_FAILED` | The command did not connect. Nothing was written | After you fix the connection |
| `WORKERS_WITHOUT_RELEASE_LINE` | Workers of a build before the release line hold their lock. They never drain for an advance. The run can end this way before it writes anything, or during the drain after it wrote the request. The report names what stays | After they stop |
| `OLDER_LINE_WORKERS_LIVE` | The advance wait ended with workers of the older line still live. The request stays | Yes. A rerun continues the drain |
| `LINE_TABLE_LOCK_WAIT_EXHAUSTED` | The step that writes `MIGRATING` met a lock wait on the line table 3 times. The request stays | Yes. A rerun continues |
| `LOCK_WAIT_EXHAUSTED` | A migration waited for a lock longer than its lock wait on every run of the install. It rolled back each time. The migrations before it stay | Yes. A rerun continues |
| `INSTALL_FAILED` | A migration transaction rolled back, the install lock was not taken, or the stored schema refused the build. The migrations before it stay | When the named cause is transient. A rerun continues |
| `LINE_CHANGED` | The stored line changed while the run held the advance | Yes. A rerun reads the line again |
| `CUSTOM_CODE_CHECK_REFUSED` | Stored custom error codes have the text of a built-in code of the build, or an attempt archive has a version that the check does not read. The report names each code or archive version, its place and its row count. Nothing was written | After no stored row holds such a code or such an archive. See [Stored Error Codes in the Advance to Line 3](#stored-error-codes-in-the-advance-to-line-3) |
| `DATABASE_UNAVAILABLE` | A statement of the run failed. The report names what stays | When the named cause is transient |
| `INTERRUPTED` | `SIGTERM` or `SIGINT` cancelled the run. The report names what stays | Yes. A rerun continues |
| `LEFT` (Python) | A second signal left the run. The process ends, and its session with it. The report is on stderr | Yes. A rerun continues from the stored state |
| `ROW_DECODE` | A stored row did not have the shape that the reader requires | No |
| `CORE_CALL_REFUSED` (TypeScript and Python) | The core of the process could not run the call | Start the command again |

Every end after the request names what stays: nothing written, the advance request, or `MIGRATING`. A rerun continues from the stored state. The command does not roll back a migration that committed.

### The Advance Wait

The advance wait is the longest that the drain waits. For each worker that it reads, the command computes one bound:

```text
worker wait = 5 s
            + lock release bound of the worker
            + owner-gone span of the worker
```

The advance wait is the largest worker wait that the run has seen, plus an observation slack of `2 × 5 s + pool_timeout_seconds`. Past it, the run ends `OLDER_LINE_WORKERS_LIVE`.

| Term | Source |
| ---- | ------ |
| 5 s | The interval of the reads |
| Lock release bound | Each worker records it in its liveness row: the time from its stop until it releases its lock. It holds `drain_timeout`. See [Stop Grace of the Supervisor](/horsies/workers/worker-architecture/#stop-grace-of-the-supervisor) |
| Owner-gone span | The regain bound of the worker plus 15 s. See [Formulas of the Outage Tolerance](/horsies/workers/heartbeats-recovery/#formulas-of-the-outage-tolerance). It counts for a worker that loses its session late in its drain: it cannot take its lock again, and it exits within its regain bound |
| Slack | The last read before the bound, and the read that judges a worker gone after its span |

With the default recovery config, one host in the session URL, `drain_timeout` of 300 s, `OutageTolerance.tolerate` of 60 s and `pool_timeout_seconds` of 30 s: lock release bound 632.5 s (for a claim budget up to 1,000 tasks; read the bound that the worker logs at start for yours), owner-gone span 110 s. The worker wait is 747.5 s, and the advance wait is 787.5 s. A drain with no failure ends when the last task ends, which is much sooner.

Set the time limit of your job above the advance wait plus the time of the migrations.

## Stored Error Codes in the Advance to Line 3

Line 3 renames 14 built-in error codes, for example `WORKFLOW_FAILED` to `RUN_FAILED` and `SUB_WORKFLOW_FAILED` to `CHILD_RUN_FAILED`. The [changelog](/horsies/changelog/) lists all 14. The run-table migration of the advance writes the new text of each stored built-in code at its place:

- the result and the error of a run;
- the result and each `retry_for` element of the task options of a graph node;
- the payload of a phase-2 quarantine record, with its digest, and the digest of the pending record that names it.

The task-origin migration of the same advance writes them in the task tables:

- the input and each `retry_for` element of the task options of a live task;
- the code of each attempt row;
- in the history: the error code, the result, the code of each attempt in the attempt archive, and each `retry_for` element of a stored rerun input, each with its digest; and the digest of a phase-2 pending record that names a rewritten result.

A digest that did not match its value before the advance stays as it was. The error code of an orphan cancel (`CANCEL_ORPHAN`, `CANCEL_ORPHAN_SWEEP`) is `RUN_CHECK_FAILED` (was `WORKFLOW_CHECK_FAILED`), in the history rows of these two kinds too.

Every other byte of these values stays. horsies writes each value in compact JSON. A value in another form makes the migration roll back, and the server error names the place:

- a built-in code object with white space inside it: `a stored built-in code with its old text is left after the code rewrite`;
- a `retry_for` list with white space: `the retry_for list of the node <id> is not in the compact form that the code rewrite reads` (`of the task <id>` for a live task, `of the rerun input of the task <id>` for a stored rerun input);
- an attempt archive or a rerun input that holds an old code and is not in the form of its writer: `the attempt archive of the task <id> (version <n>) is not in the form that the code rewrite reads`, `the rerun input of the task <id> (version 1) is not in the form that the code rewrite reads`.

### The Custom-Code Check

A custom error code whose text is one of the 14 new texts would read as that built-in code after the advance. `horsies upgrade` checks for such codes before it writes anything, and the migration checks again as its first step. The check reads each code at its place: the error code of each stored task result and run error, the code columns of the attempts and of the history, the code of each attempt in an attempt archive, and each `retry_for` element of the task options and of a stored rerun input. It does not search free text: a message or a data value with such a text is not a code.

The check reads the attempt archives of versions 1 and 2, the versions that horsies writes. It cannot read an archive of another version, so it reports each such version too, for example `attempt archive version 3, which the check does not read, in horsies_task_history.attempt_snapshot (1 rows)`.

When the check finds such a code or such an archive, the run ends `CUSTOM_CODE_CHECK_REFUSED`. The report names each code or archive version, its place (the table and the column, by their names before the advance) and its row count, for example `RUN_FAILED in horsies_task_attempts.error_code (3 rows)`. Nothing is written, and the older workers keep running. Change the custom code in your task code, remove the rows that hold it or let their retention delete them, then run `horsies upgrade` again.

A process of the older build can write such a code after the check of the command and before the migration starts: a producer or a worker during the drain, or a producer that still sends during a first upgrade. The migration then refuses with SQLSTATE 23514 (`check_violation`), its server error names each finding, and the run ends `INSTALL_FAILED`:

- In the advance from line 2, the failure is recorded and the line stays `MIGRATING`. Both lines are refused until a run settles the advance: see [A Failed Advance Migration](#a-failed-advance-migration).
- In the first upgrade of a 0.8.2 database, migrations 1010 to 1029 stay applied: see [A First Upgrade That Stops](#a-first-upgrade-that-stops).

In both cases, change or remove the rows that the error names, then run `horsies upgrade` again.

The check reads every row of the run, node, task, attempt and quarantine tables and of the history once, and locks no row. In `horsies upgrade` it is one statement, bounded by `pool_timeout_seconds`. For a large history, run the command with a larger `pool_timeout_seconds`.

### A Keyed Resend Across the Advance

The fingerprint of a send holds its task options, with `retry_for`. The advance does not rewrite stored fingerprints. A keyed send, or a send with a given task id, whose `retry_for` names one of the 14 renamed codes, sent before the advance and sent again after it with the new text, answers `KEY_CONFLICT` or `PAYLOAD_MISMATCH`. Nothing runs twice. A resend with no renamed code in its `retry_for` answers as before.

## Stored Keys in the Advance to Line 3

Line 3 also renames the keys that the engine writes into stored values, for example `sub_workflow_id` to `child_run_id` in the error of a failed child, and two recovery case texts. The [changelog](/horsies/changelog/) lists all of them. The run-table migration writes the new keys at the places of the codes: the result and the error of a run, the result of a graph node, and the payload of a phase-2 quarantine record, with its digest and the digest of the pending record that names it. It also writes the new case of each stored recovery failure. The task-origin migration (1032) writes the new keys of each live task input and each history result, with the digest of the result and of a pending record that names it.

The migration changes a key only where the engine writes it:

- `sub_workflow_id` and `sub_workflow_summary` in an error object;
- a data key in the data of an error whose built-in code the engine writes with that key, when the data has the members that the engine writes, in their order;
- the `policy` of a `RUN_EXPIRED` error and the `case` of a `RUN_RECOVERY_LIMIT_REACHED` error, in the same data.

An `ok` value, the data of a custom code and data with other members keep their keys and values. A user value under a built-in engine code, in the engine data form, takes the new keys too: the rewrite cannot tell it from engine data. The migration rebuilds each object that it changes from its members, and every value keeps its text. A value in another form makes the migration roll back, and the server error names the place:

- before any write, an object that must change and is not in the compact JSON form that horsies writes: `stored values that the key rewrite cannot read in the form of the writers`, with each place and its row count;
- after the rewrite, an old engine key (`__h_workflow_ctx__`, `__h_workflow_meta__`) in one of these values, or a value that the rewrite would change again: `a stored key with its old text is left after the key rewrite`. The run-table migration names each place with its row count. The task-origin migration names the place and the first task that holds it (`horsies_tasks.input of the task <id>`, `horsies_task_history.result_payload of the task <id>`).

## Deploy Order

Do these steps in this order:

1. Build the new image of the workers, the scheduler, the producers and the web process.
2. Run `horsies upgrade` with the new build. Wait for exit code 0.
3. Roll out the new workers and the scheduler. They start only after the settle.
4. Roll out the new producers and the web process.

Order of events for your producers:

- Step 2 starts the drain. Older producers send as before.
- When the run writes `MIGRATING`, sends of older producers fail with `RELEASE_LINE_SUPERSEDED`. Nothing is written. Hold back or buffer sends that must not fail, or accept the failure in this period. The period is as long as the migrations plus your producer rollout.
- A send of a new producer before the settle fails with `RELEASE_LINE_NOT_YET_ADVANCED`. When a failed migration is recorded, it fails with `RELEASE_LINE_MIGRATION_FAILED`, and a resend does not help: see [A Failed Advance Migration](#a-failed-advance-migration). `resend_on_transient_error` makes at most 3 resends, after 200, 400 and 800 ms (about 1.4 s). A settle takes much longer, so the send still fails. Start the new producers only after the command exits 0.

If you roll out the new workers before step 2 ends, they exit 1 with `RELEASE_LINE_NOT_YET_ADVANCED`, or with `RELEASE_LINE_MIGRATION_FAILED` when a failed migration is recorded. Your supervisor starts them again with a wait, and they start after the settle. This costs only restarts.

### Run the Upgrade as a Kubernetes Job

Run the command as a Job with the new image. Set `backoffLimit` so that Kubernetes starts the command again after a failure. Every failed outcome exits 1, and every retryable outcome continues from the stored state.

```yaml
apiVersion: batch/v1
kind: Job
metadata:
  name: horsies-upgrade-2026-12-01
spec:
  backoffLimit: 6
  activeDeadlineSeconds: 7200
  ttlSecondsAfterFinished: 86400
  template:
    spec:
      restartPolicy: Never
      terminationGracePeriodSeconds: 600
      containers:
        - name: upgrade
          image: myorg/myapp:NEW_VERSION
          command: ["horsies", "upgrade", "myapp.instance:app"]
          env:
            - name: DATABASE_URL
              valueFrom:
                secretKeyRef:
                  name: myapp-database
                  key: url
```

| Field | Rule |
| ----- | ---- |
| `backoffLimit` | The number of new pods after a failed pod. A pod that ends with a retryable outcome continues the run. A pod that ends with `RELEASE_LINE_NEWER`, `ADVANCE_CONFLICT` or `ROW_DECODE` fails again at the same point. Read the outcome name in the log of the pod |
| `activeDeadlineSeconds` | Counts the whole Job, all retries included. A rerun can need another full advance wait. Set it above the advance wait plus the time of the migrations, times the runs that you allow. The default values give 787.5 s for one wait |
| `terminationGracePeriodSeconds` | The default is 30 s. A migration that started runs to its end after `SIGTERM`, and a pod that outlives the grace gets `SIGKILL`. Set the grace above your longest migration step |
| `restartPolicy: Never` | A failed pod stays for its log. Kubernetes starts a new pod for each retry |
| Name | Give each release its own Job name. A Job with the name of a finished Job is not run again |

A deleted pod gets `SIGTERM`. The first signal cancels the run at its next safe point, and the report names what stays. A migration that started runs to its end first.

Order the Job before the rollout:

- With Helm, run the Job as a `pre-upgrade` hook, and wait for it to complete.
- With a pipeline, wait for the Job, and start the rollout only when it completed. `kubectl wait --for=condition=complete` does not return when the Job fails: it ends at its `--timeout`. Run a second wait with `--for=condition=failed` at the same time, and stop the pipeline when that one returns.
- Do not start the rollout while the Job runs. The new workers would only restart until the settle.

## Exit Code 82 and the Restart Rule

A worker exits with code 82 when an advance of the release line supersedes it. See [Exit Code 82](/horsies/cli/#exit-code-82).

Start the worker again after exit code 82, with a wait, as after every other exit. See [Supervisor](/horsies/workers/worker-architecture/#supervisor). A restart does no harm:

| State of the database at the restart | What the restarted worker of the older build does |
| ------------------------------------ | -------------------------------------------------- |
| `horsies upgrade` runs and holds the advance | Exits 82 at once. It takes no lock and does not delay the advance |
| The advance request has no holder (the command died) | Exits 82 until the abandonment grace has passed, then withdraws the request and runs. See [An Abandoned Drain](#an-abandoned-drain) |
| The new line is settled | Exits 82 (`RELEASE_LINE_NEWER`) until the rollout replaces its image |

Do not set `RestartPreventExitStatus=82` in systemd. A supervisor that does not start the worker again after 82 keeps the whole older fleet stopped when the command dies.

## An Abandoned Drain

The drain is abandoned when the `horsies upgrade` process dies after it wrote the request and before it wrote `MIGRATING`. Examples are a `SIGKILL`, a lost node and a pod eviction. The request stays in the database, and no session holds the advance. Every older worker has exited with 82.

There are three ways out:

- Run `horsies upgrade` with the new build again. The run takes the advance, finds the request of its own line, and continues the drain.
- Run `horsies upgrade --withdraw`. It withdraws the request at once. The database stays at the older line, and the fleet claims again.
- Start a worker of the older line. A worker that reads a request with no holder notes the time of that first read (`holder_free_seen_at`). A read that finds a live holder clears the note. The worker withdraws the request when 10 minutes (`ADVANCE_ABANDONMENT_GRACE`) have passed from that time with no holder. Until then it exits 82. A supervisor that starts the worker again after 82 with a wait does this by itself.

`--withdraw` refuses with `MIGRATION_STARTED` after the migrations of the advance started. Those are never withdrawn: run `horsies upgrade` again.

An advance that died after `MIGRATING` has only the first way out. No worker of either line starts until a run installs the rest of the chain and settles. Run `horsies upgrade` again.

When the host of the command dies with no close of its connection (a lost node), the server keeps its session, and so the advance lock, until the server ends the session. In that time a rerun ends `ADVANCE_IN_PROGRESS`, and the older workers exit 82. The session of the command is idle between its short reads, so only a TCP setting ends it: set `tcp_keepalives_idle`, `tcp_keepalives_interval`, `tcp_keepalives_count` or `tcp_user_timeout` on the server to bound this time. `client_connection_check_interval` does not help here: the server checks the client socket only while a statement runs.

If the cause of the death repeats (for example a migration that fails), a rerun fails at the same point. Fix the cause. A failed migration leaves `MIGRATING` as it is: a failed migration transaction rolls back, and the migrations before it stay.

## A Failed Advance Migration

A migration of an advance can fail with a permanent SQLSTATE. `horsies upgrade` then records the failure. The record names the advance (`from_line` and `to_line`), the migration `version`, the five-character `sqlstate`, the `failure` text of the server, and the time (`failed_at`, UTC, as text).

While the record stays, these processes of a line above `from_line` are refused with `RELEASE_LINE_MIGRATION_FAILED`, and the error is not retryable:

- A schema install, and the first operation of a producer.
- A worker start. It exits 1, as for `RELEASE_LINE_NOT_YET_ADVANCED`. Your supervisor can start it again, and each start is refused the same way.
- A send, a workflow start and a scheduler fire that the write fence refuses (SQLSTATE `55H02`). A scheduler fire that meets the record stays due and logs the refusal. No slot is skipped.
- A send or a rerun in your own transaction that the write fence refuses as not yet advanced, while an advance from a line below this build's line migrates. The statement returns the record with its refusal, in the same snapshot. The call reads nothing more. The statement wrote nothing, and your transaction stays usable.
- A running worker whose line watch reads the line as not yet advanced (for example after a restore of a backup that was taken while the advance migrated). The worker stops claiming, drains, and fails with the cause `RELEASE_LINE_MIGRATION_FAILED`. It exits 1.

A worker that finishes an abandoned advance to its own line reads the record too.

`resend` and `resend_start` refuse the error: the same call fails again. If a read of the record fails, the refusal stays `RELEASE_LINE_NOT_YET_ADVANCED`.

Do these steps:

1. Fix the cause that the error names: the migration `version`, its `sqlstate` and its `failure` text.
2. Run `horsies upgrade` with a build of `to_line`.
3. Wait for the settle of that upgrade. The settle clears the record, and the processes start again.

## The First Upgrade

Workers and producers of a build before the release line do not record a line and do not watch for a request. The first upgrade from such a build needs one stop:

1. Stop every worker, scheduler and producer of the earlier build.
2. Run `horsies upgrade` with the new build. The database has no release line, so the command installs the chain and settles the line (`FIRST_LINE_SETTLED`).
3. Start the new workers, the scheduler, the producers and the web process.

While a worker of an earlier build is live, the command ends `WORKERS_WITHOUT_RELEASE_LINE` and names each worker id. It installs nothing, and the report names what stays. A producer of an earlier build cannot be found. Its sends fail after the migration that changes the signatures that it calls.

Later changes of the line need only the steps of [Deploy Order](#deploy-order).

### A First Upgrade That Stops

The first upgrade runs each pending migration in a transaction of its own. When the command stops (the process dies, its connection is cut, or a migration fails), the migrations that committed stay. Where it stopped decides what comes next:

| Newest migration that committed | Release line table | What happens next |
| ------------------------------- | ------------------ | ----------------- |
| 1009 or lower | No | No stored fact tells this database from a database of a release before the release line: 0.8.2 ends at migration 1009, 0.8.1 at 1006, 0.8.0 at 1000. Every process of the new build is refused with `RELEASE_LINE_NOT_YET_ADVANCED`. Run `horsies upgrade` again: it continues from the first pending migration |
| 1010 or 1011 | No | No release applies these migrations, so only a stopped first upgrade leaves them. The next process whose schema mode installs (`MIGRATE_AND_VALIDATE`: its first operation, or the install call `install_schema` / `installSchema`) completes the chain under the install lock and settles the line of its build. No command is needed |
| 1012 or later | Yes, with no row | The next process whose schema mode installs applies the rest of the chain and settles the line of its build. No command is needed |

A process that completes a stopped upgrade does what the install step of `horsies upgrade` does on a database with no release line. Under the install lock, it reads the stored line again, reads the live workers of a build before the release line, runs the pending migrations, and settles the line in the transaction of the last one. The command has no drain for a database with no release line, so this process has none either.

A worker of a build before the release line that holds its liveness lock stops the completion: the process is refused with `RELEASE_LINE_NOT_YET_ADVANCED`, and nothing is written. Stop that worker; the next start of a process of the new build completes the chain. A worker of 0.8.0, 0.8.1 or 0.8.2 that starts on the stopped database is refused at its start, before its first claim: its install finds a migration newer than its own chain (`database schema version N is newer than this build supports (M)`).

A process that does not install (`OBSERVE_ONLY`, `ASSUME_INITIALIZED`) never completes a stopped upgrade. It is refused with `RELEASE_LINE_NOT_YET_ADVANCED` until a process that installs settles the line.

## A First Install That Stops

A first install is the install into an empty database: the first start of a process whose schema mode installs (`MIGRATE_AND_VALIDATE`), or `horsies upgrade` on an empty database. It runs migrations 1000 through 1012 in one transaction. Migration 1012 creates the release line table.

| Where the first install stops | What stays | What happens next |
| ----------------------------- | ---------- | ----------------- |
| Before that transaction commits: the process dies, its connection is cut, or a statement fails | Nothing. The database is empty | The next process whose schema mode installs installs the chain and settles the line of its build |
| After that transaction, before the last migration | The migrations up to the stop, and the release line table with no row | The next process whose schema mode installs applies the rest of the chain and settles the line of its build |

No command is needed in either case. A process that does not install (`OBSERVE_ONLY`, `ASSUME_INITIALIZED`) does not complete the install: it starts after an installing process settled the line.

A first install never leaves the bookkeeping table `horsies_migrations` without the release line table. A database in that state is a database of a build before the release line, or one whose first upgrade from such a build stopped. See [The First Upgrade](#the-first-upgrade) and [A First Upgrade That Stops](#a-first-upgrade-that-stops).

## Things to Avoid

**Don't run `horsies upgrade` with the old build.** The command settles the line of its own build. An old build that meets a newer database ends `RELEASE_LINE_NEWER`.

**Don't start the rollout before the Job completes.** New workers exit 1 until the settle, and your supervisor restarts them in a loop.

**Don't exclude exit code 82 from the restart.** A dead `horsies upgrade` then keeps the older fleet down until an operator acts.

**Don't use a pooler in transaction mode for the command.** The advance lock is a session lock. Give the command a direct URL or a session-mode URL (the `session_database` of the broker config).

**Don't kill the command to cancel it.** Send `SIGTERM` or `SIGINT` once. The run ends at its next safe point and names what stays. A kill leaves the request or `MIGRATING` as it stands.
