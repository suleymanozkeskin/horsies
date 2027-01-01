---
title: CLI Reference
summary: The Perennial bin of the TypeScript package has two commands for a module and two tool commands. perennial check validates the definitions of a module, with an optional live check of the database. perennial worker runs the worker of the app that the module exports. perennial get-docs and perennial skills install copy the docs and the agent skill. Each command has fixed exit codes.
related: [quick-start/getting-started, quick-start/running-a-worker, configuration/app-config, ../workers/worker-architecture]
tags: [typescript, cli, Perennial bin, worker, check, live check, exit codes, child mode]
---

# CLI Reference

The `perennial` bin of the package has two commands for a module, and two tool commands.

| Command | Does |
|---------|------|
| `perennial check <module> [--live]` | Validates the definitions of the module. With `--live`, also checks the database. |
| `perennial worker <module>` | Runs `app.serve()` on the app that the module exports. |
| `perennial get-docs [--output DIR] [--ref main]` | Fetches the docs of this release. It writes into a new or empty folder, or replaces a copy that it made before. It refuses each other folder and changes nothing there. |
| `perennial skills install --target DIR [--force]` | Copies the agent skill folder of this release to `DIR/perennial/`. `--force` replaces a copy that differs. It does not replace a symbolic link at `DIR/perennial`. |
| `perennial --version`, `perennial -V` | Prints `perennial <version>`. |

`<module>` is the path of a TypeScript or JavaScript module, or such a path with [an export](#name-an-export-of-the-module): `app.ts:buildApp`. The command imports it. The runtime that starts the bin must run the module: Bun runs `.ts` files, and Node 26 strips the types of `.ts` files.

`perennial --help` and `perennial -h` print the usage. No command, a missing module path, a second module path, an unknown command and an unknown option print the usage and exit with 64. The command then imports no module.

`get-docs`, `skills install` and `--version` load no native addon.

The scheduler, the monitoring web UI and the metrics endpoint are not commands. The scheduler and the metrics endpoint are the `Scheduler` and `Telemetry` values of the app, and the web UI is mounted from `app.ops.webUi`. See [App Config](/perennial/typescript/configuration/app-config/).

## Exit Codes

A number has one meaning, whichever command gives it. A supervisor or a CI job can read the number alone.

| Exit code | Meaning | Commands |
|-----------|---------|----------|
| 0 | The command did its work: the worker stopped by a stop signal or a drain request (`STOPPED`), the check listed nothing, the copy is done. | all |
| 1 | `worker`: it was refused for its configuration, or the function of the module refused the app (`CONFIG_INVALID`). The other commands: they failed. | `worker`, `get-docs`, `skills install`, `--version` |
| 2 | The module has no `app`, or the app has no `worker` (`WORKER_CONFIG_MISSING`). | `worker` |
| 3 | The deployment refused the command (a `DeployError`, `DEPLOYMENT_PROBLEM`), and the same command again is refused too. For `worker`: for example a stored schema that serves only newer builds, at start or while the worker runs. For `check --live`: for example a database with no schema (`DATABASE_SCHEMA_OBJECT_MISSING`), until a worker installs it. | `worker`, `check --live` |
| 4 | A transient cause stopped the command (`TRANSIENT_ERROR`), for example an unreachable database, a deadlock or a serialization conflict. The code in the printed line tells which. The same command again can succeed. | `worker`, `check --live` |
| 5 | The worker stopped itself because its liveness check failed (`SELF_STOPPED_BY_LIVENESS`). | `worker` |
| 6 | Importing the module raised (`MODULE_IMPORT_FAILED`). For `check` also: the module has no app and no `definitions`. | `worker`, `check` |
| 7 | The check listed findings only. | `check` |
| 8 | The check listed at least one problem, or the function of the module refused the app. | `check` |
| 9 | The deployment refused the command for a cause that can pass with no change of the deployment (`DEPLOYMENT_PROBLEM_MAY_CLEAR`): `CHILD_START_HOOK_FAILED`, `CHILD_BOOT_ATTEMPTS_EXHAUSTED`, `SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS`, `RUN_LIMIT_WAIT_CYCLE_WITH_ANOTHER_BUILD`, `DATABASE_READ_ONLY` and `DATABASE_SERVER_DISK_FULL`. The same command again can succeed. | `worker`, `check --live` |
| 64 | The command line is wrong (`USAGE_INVALID`), or the module of `check --live` has `definitions` and no `app`. | all |
| 70 | A defect ended the command, for example a service loop of the worker that died. The stack and `WORKER_DEFECT: <error>` or `CHECK_CRASHED: <error>` are on stderr. | `worker`, `check` |

- `check` never exits with 1. The runtime itself exits with 1 after an error that nobody caught, so a CI job that accepts findings (7) does not accept such a crash. A module that calls `process.exit` itself ends the command with its own code.
- Start `perennial worker` again after 4, 5, 9 and 70, and after a crash. After the other codes a restart alone ends in the same way (systemd: `RestartPreventExitStatus=1 2 3 6 64`).
- A cause that does not pass gives 9 at each start, for example a start hook with a defect. So put an alert on a worker that starts again and again: the code in its output names what to repair. The default start limit of systemd (5 starts in 10 s) does not end such restarts when one start takes longer than 2 s.

A panic in a background thread of the core is a defect of Perennial. `perennial worker` then writes one line on stderr and ends with the signal `SIGABRT`, not with a code of this table.

## What the Module Exports

| Export | Read by | Meaning |
|--------|---------|---------|
| `app` | `check`, `worker`, each child process of a worker | The `Perennial` value that `Perennial.create` returned |
| `definitions` | `check`, when the module exports no app | The value that `Definitions({ ... })` returns |

A worker serves the definitions that its app was created with. So each child process of the worker and `check` read the definitions of the app too. When a module exports an app and `definitions` that are not the ones of the app, `check` names that export in one line on stderr and checks the definitions of the app.

Each command reads the export of the name above, and then the `default` export. A module with none of them prints a message and exits with a code that depends on the command:

| Command | Missing export | Message | Exit code |
|---------|----------------|---------|-----------|
| `check` | `app` and `definitions` | `no 'definitions' export found` | 6 |
| `check --live` | `app` (the module has `definitions`) | `no Perennial 'app' export found` | 64 |
| `worker` | `app` | `no Perennial 'app' export found` | 2 |

A module that throws when it is imported writes its stack, and then the line `APP_IMPORT_RAISED: <message>`, on stderr. The exit code is 6.

`tasks.ts` and `app.ts` of [Getting Started](/perennial/typescript/quick-start/getting-started/) show a module with both exports.

## Name an Export of the Module

`<module>` can end with a colon and the name of an export. The export is an app, a `Definitions` value, or a function that returns the result of `Perennial.create`. The command calls the function with no argument:

<!-- ts-check: skip partial -- uses the definitions of tasks.ts -->
```ts
import { Duration, Perennial } from "perennial-engine";

import { definitions } from "./tasks.ts";

export function buildApp() {
  return Perennial.create(definitions, {
    database: { url: process.env["DATABASE_URL"] ?? "" },
    worker: { name: "docs-worker", sharedAsync: { count: 1, seatsPerProcess: 8, maxDrainTime: Duration.seconds(30) } },
  });
}
```

```bash
perennial check app.ts:buildApp
perennial worker app.ts:buildApp
```

- Use the function when the configuration can be refused. The module does not throw, so `check` and `worker` print each problem with its place and its fix. `check` then exits with 8, and `worker` exits with 1.
- Each child process and each thread seat of the worker calls the function too.
- A function that returns another value, or a promise, is refused: 64 for `check`, 1 for `worker`. An error that the function throws is an error of the import.
- A path with no export name reads `app`, `definitions` and `default` as before. It calls no function.

## `perennial check`

```bash
perennial check app.ts
```

The check runs the definitions and the builders of the graphs on their check inputs. It opens no database connection. After the passed line, each default that a definition uses is one line on stdout: `[DEFAULT] <option> (<subject>): <value>`. A definition uses a default when it does not set the option. The options are `queue` (the default queue: `default`, priority 50, no cap), `retry` (none: at most one attempt), `retention` (the `defaultRetention` of the `Definitions`, 7 days when it names none), `cancel_grace` (5 s) and `output_limit` (1 GiB for each attempt).

```text
check passed: 1 definitions, 0 builders
[DEFAULT] queue (task charge): default (priority 50)
[DEFAULT] retry (task charge): none (at most one attempt)
[DEFAULT] retention (task charge): 7 days
[DEFAULT] cancel_grace (task charge): 5 s
[DEFAULT] output_limit (task charge): 1 GiB
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
```

The last line gives the time after which another worker declares a lost worker of this app dead, and the time after which its running work is recovered: an attempt ends `ATTEMPT_LOST_WITH_WORKER`, and its retry policy decides whether a new attempt follows. Both count from the last beat of the worker. The settings `selfStopAfter`, `beatInterval` and `livenessMargin` of the `Worker` make them. A module that exports only `definitions`, or an app with no `worker`, has no such line.

The check of an `app` also reports the finding of its configuration, `WORKER_HAS_NO_SCHEDULER`: the definitions list a schedule, and the worker has no scheduler.

Each problem and each finding is three lines on stderr:

```text
[PROBLEM] RETRY_CODE_NOT_DECLARED_BY_TASK (task charge): `CARD_DECLINED` is not an error code that the task declares
  --> tasks.ts:5:16
  = fix: Retry only on codes that the task declares, or declare the error on the task.
```

1. The severity (`PROBLEM` or `FINDING`), the code, the subject in parentheses and the detail.
2. The place where you change the code: `<file>:<line>:<column>`, with the file relative to the current directory when it is inside it. A problem with no place in the code gives `no source:` and its cause, for example `no source: a setting of the database server`. A problem of a scan of a body or a builder gives the place of the `implement(...)` call, and its detail gives the line in the body. A builder that throws gives the line that threw. `no source: the client could not read the site` comes when the runtime gives no call site.
3. The suggested fix of the code.

The [exit code](#exit-codes) says the worst entry: 0 for none, 7 for findings only, 8 for at least one problem.

### `--live`

```bash
perennial check app.ts --live
```

After a passed static check, the command calls `app.ops.checkLive()` on the exported `app`, reads the database and its server settings, and closes the app. It prints no static `check passed` or `[DEFAULT]` line when the static check passed.

```text
installation id: <id>
[TRANSACTION] no other transaction is open on the server
live check passed
```

| Result | Output | Exit code |
|--------|--------|-----------|
| Passed | `installation id: <id>`, the `[TRANSACTION]` line and `live check passed` on stdout | 0 |
| Findings only | the `installation id` line and the `[TRANSACTION]` line on stdout and three lines per finding on stderr | 7 |
| At least one problem | the `installation id` line and the `[TRANSACTION]` line on stdout and three lines per problem and finding on stderr | 8 |
| The live check did not run, for a transient cause | The findings of the static check, if there are some, then `transient error (CODE): detail` on stderr | 4 |
| The live check did not run, because the deployment refused it (for example, a database with no schema: `DATABASE_SCHEMA_OBJECT_MISSING`) | The findings of the static check, if there are some, then `deploy error (CODE): detail` on stderr | 3, or 9 when the cause can pass with no change of the deployment (`DATABASE_SERVER_DISK_FULL`) |
| No `app` export | a message on stderr | 64 |

## `perennial worker`

```bash
perennial worker app.ts
```

The command calls `app.serve()` on the exported `app`. The worker runs until it gets `SIGINT` or `SIGTERM`. Then it drains. The first signal stops the worker. A later signal does not end the stop again. A drain request (`app.ops.drainWorker`) stops it too. After the stop the command prints one line to stdout:

```text
worker stopped (STOP_SIGNAL) at 2026-12-18T13:27:15.785000+00:00
```

The cause is `STOP_SIGNAL` or `DRAIN_REQUEST`.

A `SIGTERM` that comes before the command has loaded your module and begun to serve ends the process at once with the exit code 143, also when it is the first process of a container. Nothing was claimed or written. This window lasts as long as the load of your module; with a small test app on a Linux server it was about 0.2 s. After that, a stop signal gives 0 at each moment of the start, also while no database answers.

The [exit code](#exit-codes) names the cause of every other end.

A refusal is one line on stderr:

```text
perennial worker refused [DATABASE_DROPPED]: <detail>
```

The refusal codes are in the [Errors Reference](/perennial/tasks/errors/).

## Child Processes

A worker starts each child process with the command of its own process, then the marker `--perennial-child`, the descriptor of the control socket and the pid of the worker. The bin reads the marker first. It imports the module of the `worker` command and serves the definitions of its app until the worker stops it. A child whose module exports no `app` tells it to the worker, and `serve` is refused with `CHILD_BOOT_ATTEMPTS_EXHAUSTED` after its last try.

Every line of the module runs in each child process. Build the app in the module and start nothing else there.

On Node, start the worker from built JavaScript in production, for example `perennial worker dist/app.js`. From `.ts` files, each child process also loads the code of Node that strips the types, which takes 12 MiB of memory or more in each one.

An idle child process from built JavaScript has about 32 MiB of private memory. Under load it needs more, most of it for the garbage collector of V8: about 170 MiB at 10,000 short tasks or more in a second, and about 120 MiB at 100 bodies at a time that each keep 200 KB of JSON (Node 26, Linux on x86-64, one shared async child process with 100 seats). Set the memory limit of the worker for all its child processes under load.

A worker refuses to start when its process cannot be started again: a process that runs inline code (`-e`, `-p`), reads its script from stdin, is a compiled executable, has an entry file that does not exist, or holds the `perennial-engine` package in its own bundle. A bundled worker keeps the package outside, for example with `bun build --external perennial-engine`. `serve` refuses it with the invalid-call code `WORKER_ENTRY_NOT_RERUNNABLE`, and the command exits with 1.

## Next Steps

- [Running a Worker](/perennial/typescript/quick-start/running-a-worker/): the child process groups and the stop.
- [App Config](/perennial/typescript/configuration/app-config/): `Perennial.create` and its refusals.
