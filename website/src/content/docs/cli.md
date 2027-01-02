---
title: CLI Reference
section: python
summary: The commands of the Perennial command line, their arguments, output, exit codes and signals.
related: [quick-start/running-a-worker, scheduling/scheduler-overview, workers/heartbeats-recovery]
tags: [cli, worker, check, installation, exit codes]
---

# CLI Reference

The package installs one command, `perennial`. It has five commands and the flag `--version`.

| Command | Does |
|---------|------|
| `perennial worker <app>` | Runs the worker of an app until a stop. The scheduler of the app runs in the same process. |
| `perennial check <app> [--live]` | Checks the definitions of an app. With `--live`, it also checks the database. |
| `perennial installation reset <app> --current <uuid>` | Gives a restored copy of a database a new installation id. |
| `perennial skills install --target DIR [--force]` | Copies the packaged skill folder to `DIR/perennial/`. `--force` replaces a copy that differs. It does not replace a symbolic link at `DIR/perennial`. |
| `perennial get-docs [--output DIR] [--ref main]` | Fetches the docs of the installed version. The default output is `.perennial-docs`. `--ref main` takes the docs of the `main` branch. It writes into a new or empty folder, or replaces a copy that it made before. It refuses each other folder and changes nothing there. |
| `perennial --version` | Prints the version. |

The exit codes of all commands are in [one table](#exit-codes).

The commands of 0.8 `scheduler`, `web`, `metrics` and `upgrade`, and the flags `--profile` and `--log-level`, do not exist. A scheduler runs inside the worker. The web UI is an ASGI app that you mount (see [Web UI Mount](/perennial/monitoring/web-ui-mount/)). Metrics come from `Telemetry(metrics=MetricsEndpoint(port=...))`.

## The App Locator

Each command takes the locator of an app: `module:attribute`. The attribute is a variable of the module, or a dotted path to one. A locator with no colon (`app`) means the variable `app` of that module.

- The current directory is put first in the import path.
- The variable is an `AsyncPerennial` or a `Perennial`. `check` also takes a `Definitions`, with no database check.
- A module that raises on import, or a missing module or variable, gives the line `APP_IMPORT_RAISED: <cause>` on stderr. When the module raises, its traceback stands before that line. The exit code is 6.

The locator can also name a function of the module. The command calls it with no argument, and the function returns the result of `AsyncPerennial.create` or `Perennial.create`:

<!-- check: skip partial -- uses DEFINITIONS of the module tasks -->
```python
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, InvalidConfig, Ok, SharedAsyncProcesses, Worker

from tasks import DEFINITIONS


def build_app() -> Ok[AsyncPerennial] | Err[InvalidConfig]:
    return AsyncPerennial.create(
        DEFINITIONS,
        database=Database(url=os.environ["DATABASE_URL"]),
        worker=Worker(
            "docs-worker",
            shared_async=SharedAsyncProcesses(count=1, seats_per_process=8, max_drain_time=timedelta(seconds=30)),
        ),
    )
```

```bash
perennial check app:build_app
perennial worker app:build_app
```

- Use this form when the configuration can be refused. The module does not raise, so `check` and `worker` print each problem with its place and its fix. `check` and `installation reset` then exit with 8, and `worker` exits with 1.
- Each child process of the worker calls the function too. One process calls it once.
- A function that returns another value, or a coroutine, is refused: 64 for `check` and `installation reset`, 1 for `worker`. An exception of the function is an exception of the import.

## Exit Codes

A number has one meaning, whichever command gives it. A supervisor or a CI job can read the number alone.

| Exit code | Meaning | Commands |
|-----------|---------|----------|
| 0 | The command did its work: the worker stopped by a stop signal or a drain request, the check found nothing, the reset or the copy is done. | all |
| 1 | `worker`: the configuration is not valid, or the object of the locator is not an app. `skills install` and `get-docs`: the command failed. | `worker`, `skills install`, `get-docs` |
| 2 | The app has no worker configuration. | `worker` |
| 3 | The deployment refused the command, and the same command again is refused too: the schema, a registration, or a setting of the database. A database with no schema gives `DATABASE_SCHEMA_OBJECT_MISSING` until a worker has installed the schema. | `worker`, `check --live`, `installation reset` |
| 4 | A transient cause stopped the command, for example an unreachable database, a deadlock or a serialization conflict, or the answer of the reset is lost. The same command again can succeed. | `worker`, `check --live`, `installation reset` |
| 5 | The liveness watchdog stopped the worker. | `worker` |
| 6 | The import of the app failed. | `worker`, `check`, `installation reset` |
| 7 | The check listed findings only. | `check` |
| 8 | The check listed at least one problem, or the function of the locator refused the app. | `check`, `installation reset` |
| 9 | The deployment refused the command for a cause that can pass with no change of the deployment, for example an older worker of a rolling deploy that still runs, a start hook that failed, or a server that takes no writes after a failover. The same command again can succeed. | `worker`, `check --live`, `installation reset` |
| 64 | The arguments are wrong (all commands), or `check` or `installation reset` does not take the object of the locator. | all |
| 70 | A defect ended the command. The traceback is on stderr. | `worker`, `check` |

- `check` never exits with 1. Python itself exits with 1 after an error that nobody caught, so a CI job that accepts findings (7) does not accept such a crash.
- Run `perennial worker` under a supervisor that starts it again after 4, 5, 9 and 70. See [Run the Worker under a Supervisor](/perennial/workers/worker-architecture/#run-the-worker-under-a-supervisor).

## `perennial worker`

```bash
perennial worker app:app
```

The command gives the locator to each child process of the worker on its command line, and the child imports the same app. Then it runs `app.serve()`:

1. The worker installs the schema if the database has none, and registers the definitions and the schedules.
2. It starts its child processes and the scheduler, if the app has one.
3. It claims and runs tasks until a stop.

A stop is `SIGINT`, `SIGTERM` or a drain request (`app.ops.drain_worker`). The worker stops claiming, waits for the running work within its drain limits, and prints one line to stdout.

A `SIGTERM` that comes before the command has imported the app ends the process at once with the exit code 143, also when it is the first process of a container. Nothing was claimed or written. This window lasts as long as the import of your app; with a small test app on a Linux server it was about 0.5 s. After that, a stop signal gives 0 at each moment of the start, also while no database answers.

```text
worker stopped (STOP_SIGNAL) at 2026-12-18T13:27:15.785842+00:00
```

The cause is `STOP_SIGNAL` or `DRAIN_REQUEST`.

The [exit code](#exit-codes) comes from `WorkerExitCode` (`WORKER_EXIT_CODE_NUMBERS`). What the worker prints for each one:

| `WorkerExitCode` | Exit code | Output |
|------------------|-----------|--------|
| `STOPPED` | 0 | The line above on stdout. |
| `CONFIG_INVALID` | 1 | The problems of a refused app or `worker refused (<CODE>): <detail>` on stderr, or `worker requires AsyncPerennial or Perennial app, got <type>`. |
| `WORKER_CONFIG_MISSING` | 2 | `worker refused (<CODE>): <detail>` on stderr. |
| `DEPLOYMENT_PROBLEM` | 3 | `worker refused (<CODE>): <detail>` on stderr. A stored schema that serves only newer builds gives it at start or while the worker runs. |
| `TRANSIENT_ERROR` | 4 | `worker transient error (<CODE>): <detail>` on stderr. `<CODE>` tells which transient cause it was, for example `DATABASE_UNREACHABLE`, `DATABASE_DEADLOCK_DETECTED` or `DATABASE_TRANSACTION_CONFLICT`. |
| `SELF_STOPPED_BY_LIVENESS` | 5 | Error line on stderr. |
| `MODULE_IMPORT_FAILED` | 6 | `APP_IMPORT_RAISED: <cause>` on stderr. |
| `DEPLOYMENT_PROBLEM_MAY_CLEAR` | 9 | `worker refused (<CODE>): <detail>` on stderr. The codes are `CHILD_START_HOOK_FAILED`, `CHILD_BOOT_ATTEMPTS_EXHAUSTED`, `SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS`, `RUN_LIMIT_WAIT_CYCLE_WITH_ANOTHER_BUILD`, `DATABASE_READ_ONLY` and `DATABASE_SERVER_DISK_FULL`. |
| `USAGE_INVALID` | 64 | The reason on stderr. |
| `WORKER_DEFECT` | 70 | The traceback, then `WORKER_DEFECT: <type>: <text>` on stderr. |

A panic in a background thread of the core is a defect of Perennial. The process then writes one line on stderr and ends with the signal `SIGABRT`, not with a code of this table.

An example of exit 3:

```text
worker refused (SCHEDULE_NAME_OWNED_BY_DATA): code schedule `digest_every_2s` conflicts with a data-owned schedule of the same name
```

After the exit code 3, change the deployment: a restart alone ends in the same way. After the exit code 9, start the worker again. A cause that does not pass gives 9 at each start, for example a start hook with a defect. So put an alert on a worker that starts again and again: the code in its output names what to repair. The default start limit of systemd (5 starts in 10 s) does not end such restarts when one start takes longer than 2 s.

### Exit Codes of a Child Process

A child process of a worker exits with a code that the worker reads to name how the child ended. The values come from the protocol of the core. After 72, 80 and 84 the worker blames a run alone in a fresh child, because its body can have caused the defect; after 86 it blames none.

| Code | Meaning |
|------|---------|
| 71 | The parent worker is gone, or a body closed the socket of its child process to the worker. |
| 72 | The parent sent a malformed frame, or a frame over the bounds, after a body began in the child. |
| 73 | The child arguments cannot be used. |
| 74 | After a stop frame, executor threads were still running when the child left. No child of this version gives it. |
| 75 | The child start failed, after a report that names the cause. |
| 76 | A child that the preload process forked did not get the worker as its parent. The worker starts another child. |
| 78 | The worker speaks another protocol version. The worker and its children come from different builds. |
| 80 | The core of the child stopped, after a body began in it. |
| 81 | A child ended itself above its memory limit. No client of 0.10.0 does this: the worker replaces such a child after its runs end. |
| 83 | The run lease of the child ended while it held a run. |
| 84 | The workflow engine panicked outside the body, after a body began in the child. |
| 85 | A seat of a thread child was lost while holding runs. |
| 86 | A defect of Perennial (the cause of 72, 80 or 84) came before any body of a run began in the child. No code of a run can have caused it, so the worker blames no run. |
| 173 | A child start hook failed or ran past its bound. |

## `perennial check`

```bash
perennial check app:app
perennial check app:app --live
```

The static check validates the definitions with no database connection. It runs each graph builder on its `check_inputs`. It reports problems and findings. For an app it also reports the finding of the configuration, `WORKER_HAS_NO_SCHEDULER`: the definitions list a schedule, and the worker has no scheduler. The check of a `Definitions` value reads no configuration.

| Output | Stream |
|--------|--------|
| `check passed: <N> definitions, <M> builders` | stdout, when the check found no problem |
| `[DEFAULT] <option> (<subject>): <value>` | stdout, after the passed line, for each default that a definition uses |
| `[WORKER] a lost worker is declared dead after <time> (<sum>); its running work is recovered within <time> (<sum>)` | stdout, the last line of a passed check of an app that has a `Worker` |
| `[PROBLEM] <CODE> (<subject>): <detail>` | stderr, the first line of each problem |
| `[FINDING] <CODE> (<subject>): <detail>` | stderr, the first line of each finding |
| `  --> <file>:<line>:<column>`, or `  --> no source: <cause>` | stderr, the second line of each problem and finding: the place where you change the code |
| `  = fix: <text>` | stderr, the third line of each problem and finding: the suggested fix of the code |

A task `charge` that retries on an error that it does not declare gives:

```text
[PROBLEM] RETRY_CODE_NOT_DECLARED_BY_TASK (task charge): `CARD_DECLINED` is not an error code that the task declares
  --> tasks.py:11:1
  = fix: Retry only on codes that the task declares, or declare the error on the task.
```

`<file>` is relative to the current directory when the file is inside it. Lines and columns count from 1. A problem with no place in the code names its cause instead:

| Cause | Meaning |
|-------|---------|
| `a setting of the database server` | Change the setting on the PostgreSQL server. |
| `a fact of live workers or runs` | The registered workers or the stored runs cause it, for example waiting work on a queue that no worker serves. |
| `a definition that this build no longer declares` | The database holds the definition, and the code of this build does not. |
| `a setting of the build` | The build of the program causes it, for example the panic strategy of a Rust program. |
| `the client could not read the site` | The place is not known. The problems that a client finds itself have this cause: a scan of a durable body or of a graph builder, or a value or type that does not fit. The subject and the detail name the definition and the call. |

A definition uses a default when it does not set the option. A value that equals the default, set by the definition, is not a default. The options are `queue` (the default queue: `default`, priority 50, no cap), `retry` (none: at most one attempt), `retention` (the `default_retention` of the `Definitions`, 7 days when it names none), `cancel_grace` (5 s, only for a task whose execution takes a grace: `SHARED` async, or `ISOLATED` unless `on_stop_request=OnStopRequest.LEAVE_TO_BODY`) and `output_limit` (1 GiB for each attempt). A definition that uses no default has no line.

```text
check passed: 2 definitions, 0 builders
[DEFAULT] queue (task charge): default (priority 50)
[DEFAULT] retry (task charge): none (at most one attempt)
[DEFAULT] retention (task charge): 7 days
[DEFAULT] cancel_grace (task charge): 5 s
[DEFAULT] output_limit (task charge): 1 GiB
[DEFAULT] queue (workflow order version 1): default (priority 50)
[DEFAULT] retention (workflow order version 1): 7 days
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
```

The `[WORKER]` line gives the [death span](/perennial/workers/heartbeats-recovery/#the-reaper) of the worker, and the longest time until its running work is recovered: an attempt ends `ATTEMPT_LOST_WITH_WORKER`, and its retry policy decides whether a new attempt follows. Both count from the last beat of the worker. A check of a `Definitions` value, and of an app with no `Worker`, has no such line.

`--live` runs the static check first. If it finds a problem, the command stops with the exit code 8 and reads nothing from the database. Otherwise it prints **no** static `check passed:`, `[DEFAULT]` or `[WORKER]` lines; it prints any static `[FINDING]` lines to stderr, then `installation id: <id>` and the `[TRANSACTION]` line to stdout, followed by either `live check passed` on stdout or the problems and findings of the database on stderr. A problem needs a change before you deploy. A finding is advice.

```text
installation id: 0193c3f2-7a3b-4c1d-8e9f-0a1b2c3d4e5f
[TRANSACTION] the oldest open transaction of the server is open for 312 s, in the database `shop`
[FINDING] SYNCHRONOUS_REPLICATION_OFF (server): synchronous_standby_names names no standby: no commit waits for one
  --> no source: a setting of the database server
  = fix: Set `synchronous_standby_names` and `synchronous_commit` on the server when commits must survive a failover.
[PROBLEM] IDLE_TRANSACTION_TIMEOUT_OFF (server): idle_in_transaction_session_timeout is 0: a frozen client holds its locks
  --> no source: a setting of the database server
  = fix: Set `idle_in_transaction_session_timeout` on the server, below the wake-up time limit.
```

The `[TRANSACTION]` line is a fact, not a problem or a finding: it does not change the exit code. It names the oldest open transaction of the whole PostgreSQL server, also in another database, because an old transaction makes the claims slower. See [Old Transactions on the Same Server](/perennial/operations/autovacuum-tuning/#old-transactions-on-the-same-server). It has three other forms: `no other transaction is open on the server`, `the oldest open transaction of the server is not visible` for a database role that is no member of `pg_read_all_stats`, and `the oldest open transaction of the server could not be read` with the cause.

A live check that cannot read the database prints the findings of the static check, if there are some, then one line on stderr, and no `installation id:` line: `transient error (<CODE>): <detail>` with the exit code 4, or `deploy error (<CODE>): <detail>` with the exit code 3, or 9 when its cause can pass with no change of the deployment.

The [exit code](#exit-codes) says the worst entry: 0 for none, 7 for findings only, 8 for at least one problem. A `Definitions` object with `--live` gives 64. An exception that stops the check gives 70, with the traceback and `CHECK_CRASHED: <type>: <text>` on stderr.

Problems and findings share one closed set of codes, `CheckProblemCode`. Examples: `DEFINITION_REFERENCED_NOT_LISTED`, `SCHEDULE_NAME_REPEATED`, `WORKER_HAS_NO_CHILD_PROCESSES`, `DURABLE_BODY_READS_CLOCK`, `GRAPH_BUILDER_RAISED_ON_CHECK_INPUT`, `SYNCHRONOUS_REPLICATION_OFF`. [Errors Reference](/perennial/tasks/errors/) lists them.

## `perennial installation reset`

```bash
perennial installation reset app:app --current <installation-id>
```

The installation id names one Perennial database. Two databases that were restored from one dump share the id. A database made with `CREATE DATABASE ... TEMPLATE` from a Perennial database also shares the id, because PostgreSQL copies every row. Run this command on the restored copy before a process of the copy starts. It writes only the installation row.

Read the stored id with SQL:

```sql
SELECT installation_id FROM perennial.perennial_installation;
```

`--current` must be the id that the database stores now. A database that stores another id is not changed.

| Result | Output | Exit code |
|--------|--------|-----------|
| The database stores `--current` | `installation reset: <previous> -> <new>` on stdout | 0 |
| The database stores another id | `installation id differs: stored <id>` on stderr | 3 |
| No installation row, or no installation table | `installation reset refused: <NOT_RECORDED or NO_INSTALLATION_TABLE>` on stderr | 3 |
| The database refused the reset with a code | `installation reset refused (<code>): <message>` on stderr | 3 |
| The statement was sent and the answer is lost | `installation reset outcome unknown: <cause>` on stderr | 4 |
| Any other failure | `installation reset failed: <cause>` on stderr | 4 |
| `--current` is not a UUID | `invalid installation UUID: <text>` on stderr | 64 |

After an unknown outcome, read the stored id. An id other than `--current` means the reset happened. A repeat of a reset that happened gives the exit code 3, because the stored id is then not `--current`.

## Signals

| Signal | Effect on `perennial worker` |
|--------|----------------------------|
| `SIGTERM` | A graceful stop. The cause is `STOP_SIGNAL`. |
| `SIGINT` | A graceful stop. The cause is `STOP_SIGNAL`. |

`SIGTERM` ends `perennial check` and `perennial installation reset` at once, with the exit code 143.

## Module Entry

`python -m perennial.core.cli` runs the same commands with the same exit codes. Use the `perennial` command in scripts and supervisors. A wrong argument gives the exit code 64 through both.
