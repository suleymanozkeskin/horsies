---
title: CLI Reference
summary: The horsies bin of the TypeScript package has two commands. horsies check validates the definitions of a module, with an optional live check of the database. horsies worker runs the worker of the app that the module exports. Each command has fixed exit codes.
related: [quick-start/getting-started, quick-start/running-a-worker, configuration/app-config, ../workers/worker-architecture]
tags: [typescript, cli, horsies bin, worker, check, live check, exit codes, child mode]
---

# CLI Reference

The `horsies` bin of the package has two commands.

| Command | Does |
|---------|------|
| `horsies check <module> [--live]` | Validates the definitions that the module exports. With `--live`, also checks the database. |
| `horsies worker <module>` | Runs `app.serve()` on the app that the module exports. |

`<module>` is the path of a TypeScript or JavaScript module. The command imports it. The runtime that starts the bin must run the module: Bun runs `.ts` files, and Node 26 strips the types of `.ts` files.

`horsies --help` and `horsies -h` print the usage and exit with 0. No command, a missing module path, an unknown command and an unknown option print the usage and exit with 2.

The scheduler, the monitoring web UI and the metrics endpoint are not commands. The scheduler and the metrics endpoint are the `Scheduler` and `Telemetry` values of the app, and the web UI is mounted from `app.ops.webUi`. See [App Config](/horsies/typescript/configuration/app-config/).

## What the Module Exports

| Export | Read by | Meaning |
|--------|---------|---------|
| `definitions` | `check`, each child process of a worker | The value that `Definitions({ ... })` returns |
| `app` | `check --live`, `worker` | The `Horsies` value that `Horsies.create` returned |

Each command reads the export of the name above, and then the `default` export. A module with none of them exits with 2 and the message `no 'definitions' export found` or `no Horsies 'app' export found`.

`tasks.ts` and `app.ts` of [Getting Started](/horsies/typescript/quick-start/getting-started/) show a module with both exports.

## `horsies check`

```bash
horsies check app.ts
```

```text
horsies check passed (1 definitions, 0 builders run)
```

The check runs the definitions and the builders of the graphs on their check inputs. It opens no database connection. After the passed line, each default that a definition uses is one line on stdout: `[DEFAULT] <option> (<subject>): <value>`. A definition uses a default when the value of the option is the default value. The options are `queue` (the default queue: `default`, priority 50, no cap), `retry` (none: at most one attempt), `retention` (the `defaultRetention` of the `Definitions`, 7 days when it names none) and `cancel_grace` (5 s).

```text
horsies check passed (1 definitions, 0 builders run)
[DEFAULT] queue (task charge): default (priority 50)
[DEFAULT] retry (task charge): none (at most one attempt)
[DEFAULT] retention (task charge): 7 days
[DEFAULT] cancel_grace (task charge): 5 s
```

Each finding is one line on stderr:

```text
[PROBLEM] [EXECUTION_MODE_BODY_KIND_MISMATCH] task slow: a shared thread definition needs a blocking body
```

The line has the severity, the code, the subject and the detail.

| Exit code | Meaning |
|-----------|---------|
| 0 | No finding. |
| 1 | The check found at least one finding. |
| 2 | The command line is wrong, or the module has no `definitions`. |

### `--live`

```bash
horsies check app.ts --live
```

After a passed static check, the command calls `app.ops.checkLive()` on the exported `app`, reads the database and its server settings, and closes the app. It prints no static `check passed` or `[DEFAULT]` line when the static check passed.

```text
horsies live check passed
```

| Result | Output | Exit code |
|--------|--------|-----------|
| Passed | `horsies live check passed` on stdout | 0 |
| Findings, none of severity `PROBLEM` | one line per finding on stderr | 0 |
| Findings with at least one `PROBLEM` | one line per finding on stderr | 1 |
| The live check did not run, for a transient cause | `horsies live check did not run [CODE]: detail` on stderr | 3 |
| The live check did not run, for another cause (for example, a database with no schema: `DATABASE_SCHEMA_OBJECT_MISSING`) | the same line | 1 |
| No `app` export | a message on stderr | 2 |

## `horsies worker`

```bash
horsies worker app.ts
```

The command calls `app.serve()` on the exported `app`. The worker runs until it gets `SIGINT` or `SIGTERM`. Then it drains. The first signal stops the worker. A later signal does not end the stop again.

| Exit code | Meaning |
|-----------|---------|
| 0 | The worker stopped after a stop signal or a drain request. |
| 1 | The worker was refused for its configuration, or the command threw. |
| 2 | The command line is wrong, the module has no `app`, or the app has no `worker` (`WORKER_CONFIG_MISSING`). |
| 3 | The worker was refused for its deployment (a `DeployError`), for example a missing database. |
| 4 | The database could not be reached (a transient refusal). |

A refusal is one line on stderr:

```text
horsies worker refused [DATABASE_DROPPED]: <detail>
```

The refusal codes are in the [Errors Reference](/horsies/tasks/errors/).

## Child Processes

A worker starts each child process with the command of its own process, then the marker `--horsies-child`, the descriptor of the control socket and the pid of the worker. The bin reads the marker first. It imports the module of the `worker` command, reads its `definitions` and serves the child until the worker stops it. A child that cannot read these arguments writes a message and exits with 2.

Every line of the module runs in each child process. Build the app in the module and start nothing else there.

A worker refuses to start when its process cannot be started again: a process that runs inline code (`-e`, `-p`), reads its script from stdin, is a compiled executable, or has an entry file that does not exist. `serve` answers with a deployment refusal.

## Next Steps

- [Running a Worker](/horsies/typescript/quick-start/running-a-worker/): the child process groups and the stop.
- [App Config](/horsies/typescript/configuration/app-config/): `Horsies.create` and its refusals.
