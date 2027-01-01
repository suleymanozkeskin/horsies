---
title: CLI Reference
summary: Run the worker and the static or live check from a Rust binary with perennial::cli::create_and_run(definitions, config), and read the commands, output and exit codes.
related: [configuration/app-config, workers/worker-setup, tasks/defining-tasks]
tags: [rust, cli, worker, check, live check, ExitCode]
---

# CLI Reference

The Rust client has no installed command-line tool. A Rust app is its own binary: its `main` gives the definitions and
the config to `perennial::cli::create_and_run(definitions, config)`. That call creates the blocking client, reads the
process arguments and returns the `std::process::ExitCode` of the command.

<!-- rust-check: skip partial -- uses the app definitions and config from the page text -->
```rust
use std::process::ExitCode;

fn main() -> ExitCode {
    perennial::cli::create_and_run(definitions(), config())
}
```

Call it from a plain `fn main`, not from an async runtime: the blocking client does not run on a runtime thread. The
client is closed before the call returns. The child processes of a worker start the same binary with the argument
`--perennial-child`. A process that starts in this child mode goes to the child host before the command line is read, so
this `main` is a complete worker.

A program that needs the client before the command, for example to register a notice handler, creates the blocking
client itself and calls `perennial::cli::run(client)`. Its `main` then prints a refused `Client::create` and chooses the
exit code, also for `check`.

## Commands

| Command | Does |
|---|---|
| `worker` | Serves the worker until a stop signal or a drain request. The config must have a `Worker`. |
| `check` | Checks the definitions with no database, and gives the finding `WORKER_HAS_NO_SCHEDULER` when they list a schedule and the config has a worker and no scheduler. Prints `check passed: <definitions> definitions, <builders> builders` and the used defaults on standard output, then, for a config with a `Worker`, the time after which a lost worker is declared dead and the longest time until its running work is recovered (`[WORKER]`), and three lines for each problem and finding on standard error. |
| `check --live` | Runs the static check; when it passes, runs the live check against the database. Warnings of the core go to standard error in the log format of `Telemetry`, unless the process has a global `tracing` subscriber of its own. |
| `--help`, `-h` | Prints the usage and exits 0. |
| `--version` | Prints the version and exits 0. |

Any other command line prints the usage on standard error and exits 64. Both `worker` and `check` accept `-h` or
`--help`, and `check` also accepts `--live`; any positional argument or unknown flag is refused before any command
runs. The static check is the same pure function as `perennial::check(&definitions)`; the live check is the same as
`app.ops().check_live().await`.

The three lines of a problem name what is wrong, where to change it, and the suggested fix:

```text
[PROBLEM] RETRY_CODE_NOT_DECLARED_BY_TASK (task charge): `CARD_DECLINED` is not an error code that the task declares
  --> src/tasks.rs:18:1
  = fix: Retry only on codes that the task declares, or declare the error on the task.
```

A problem with no place in the code gives `--> no source:` and its cause, for example
`no source: a setting of the database server`. `check --live` prints `installation id: <id>` and the
`[TRANSACTION]` line on standard output (see [CLI Reference](/perennial/cli/#perennial-check)), then `live check passed` or the problems and findings of the database. A live check that did not run prints the findings of the static check, if there are some, then one line on
standard error: `transient error (<CODE>): <detail>` or `deploy error (<CODE>): <detail>`.

## Exit Codes

A number has one meaning, whichever command gives it. A supervisor or a CI job can read the number alone.

| Exit | Meaning | Commands |
|---:|---|---|
| 0 | The worker stopped, or the check found nothing. | `worker`, `check` |
| 1 | The config was refused (`ConfigInvalid`). | `worker` |
| 2 | The config has no `Worker` (`WorkerConfigMissing`). | `worker` |
| 3 | The deployment refused the command (a `DeployError`, `DeploymentProblem`), and the same command again is refused too. For `worker`: for example a stored schema that serves only newer builds, at start or while the worker runs. For `check --live`: for example a database with no schema (`DATABASE_SCHEMA_OBJECT_MISSING`), until a worker installs it. | `worker`, `check --live` |
| 4 | A transient cause stopped the command (`TransientError`), for example an unreachable database, a deadlock or a serialization conflict. The code in the printed line tells which. The same command again can succeed. | `worker`, `check --live` |
| 5 | The worker stopped itself by its liveness watchdog. | `worker` |
| 7 | The check listed findings only. | `check` |
| 8 | The check listed at least one problem, or `create_and_run` got a refused `Client::create`. | `check` |
| 9 | The deployment refused the command for a cause that can pass with no change of the deployment (`DeploymentProblemMayClear`): `CHILD_START_HOOK_FAILED`, `CHILD_BOOT_ATTEMPTS_EXHAUSTED`, `SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS`, `RUN_LIMIT_WAIT_CYCLE_WITH_ANOTHER_BUILD`, `DATABASE_READ_ONLY` and `DATABASE_SERVER_DISK_FULL`. The same command again can succeed. | `worker`, `check --live` |
| 64 | The command line is wrong. | all |
| 70 | A panic stopped the check (`CHECK_CRASHED: <cause>` on stderr), or a defect ended the worker (`WorkerDefect`, `WORKER_DEFECT: <cause>` on stderr). The same command again can succeed. | `check`, `worker` |

A Rust program has no module to import, so it never gives 6, the number of the other clients for a failed import.

A defect of the worker is a panic in a Rust program, for example at repeated defects of a child process slot. `worker` catches a panic of `serve` and ends with 70 (`WorkerDefect`), as the other clients do, after the line `WORKER_DEFECT: <cause>` on stderr. A build whose panics abort ends with the signal `SIGABRT`. Start the worker again after 70, as after 4, 5 and 9; when it ends the same way again, a restart does not repair it: read the log. In systemd, `Restart=on-failure` does this.

When `Client::create` refuses the definitions or the config, `create_and_run` prints each problem on standard error:
`check` exits 8, and `worker` exits 1 (`WorkerExitCode::ConfigInvalid`). `WorkerExitCode::number()` gives the number of each code, and `WorkerExitCode::of_serve_reason` maps a
`ServeReason` to its code.

A `worker` exits when it receives a stop signal or a drain request from `app.ops().drain_worker(..)`. Its result is the
`WorkerStopped` or `ServeReason` of `app.serve().await`. A worker with no group for a task mode, or a definition that a
served definition uses but does not list, is a refused config. `Client::create` returns its problem list, with the code, the subject, the detail and the location of each problem.
See [App Config](/perennial/rust/configuration/app-config/) and [Worker Setup](/perennial/rust/workers/worker-setup/).

A `SIGTERM` that comes before the program has begun to serve ends the process by the signal itself: a shell shows 143, and nothing was claimed or written. As the first process of a container it does not end then: Linux drops a signal that the first process has no handler for. Start the program below an init process, for example with `docker run --init`. This window lasts as long as the code of your program before it serves; with a small test app on a Linux server it was about 0.05 s. After that, a stop signal gives 0 at each moment of the start, also while no database answers.

## Check Without the Command Line

A test calls the pure check directly:

<!-- rust-check: skip partial -- uses the app definitions from the page text -->
```rust
pub fn check_definitions() -> bool {
    perennial::check(&definitions()).is_ok()
}
```

`app.ops().check_live().await` gives `LiveCheckAnswer::LiveCheckPassed` or `LiveCheckReport { problems, findings, .. }`.
`app.ops().replay_test(max_runs).await` replays the open durable-function runs and gives `ReplayClean`,
`ReplayFoundProblems` or `ReplayIncomplete`. See [Testing](/perennial/rust/operations/testing/).
