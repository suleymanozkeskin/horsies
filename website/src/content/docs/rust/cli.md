---
title: CLI Reference
summary: Run the worker and the static or live check from a Rust binary with horsies::cli::run(client), and read the commands, output and exit codes.
related: [configuration/app-config, workers/worker-setup, tasks/defining-tasks]
tags: [rust, cli, worker, check, live check, ExitCode]
---

# CLI Reference

The Rust client has no installed command-line tool. A Rust app is its own binary: its `main` builds the blocking
client and hands it to `horsies::cli::run(client)`, which reads the process arguments and returns the
`std::process::ExitCode` of the command.

<!-- rust-check: skip partial -- uses the app definitions and config from the page text -->
```rust
use std::process::ExitCode;
use std::time::Duration;

fn main() -> ExitCode {
    let client = match horsies::blocking::Client::create(definitions(), config()) {
        Ok(client) => client,
        Err(_invalid) => return ExitCode::from(horsies::WorkerExitCode::ConfigInvalid.number()),
    };
    horsies::cli::run(client)
}
```

`horsies::cli::run` closes the client before it returns. Call it from a plain `fn main`, not from an async runtime:
the blocking client does not run on a runtime thread. The child processes of a worker start the same binary with the
argument `--horsies-child`. `run` hands a process that starts in this child mode to the child host before it reads the
command line, so a `cli::run` binary is a complete worker.

## Commands

| Command | Does |
|---|---|
| `worker` | Serves the worker until a stop signal or a drain request. The config must have a `Worker`. |
| `check` | Checks the definitions with no database. Prints `check passed: <definitions> definitions, <builders> builders` and the used defaults on standard output, and three lines for each problem and finding on standard error. |
| `check --live` | Runs the static check; when it passes, runs the live check against the database. Warnings of the core go to standard error in the log format of `Telemetry`, unless the process has a global `tracing` subscriber of its own. |
| `--help`, `-h` | Prints the usage and exits 0. |
| `--version` | Prints the version and exits 0. |

Any other command line prints the usage on standard error and exits 64. A command takes no word after it; an unknown
flag is refused before any command runs. The static check is the same pure function as `horsies::check(&definitions)`;
the live check is the same as `app.ops().check_live().await`.

The three lines of a problem name what is wrong, where to change it, and the suggested fix:

```text
[PROBLEM] RETRY_CODE_NOT_DECLARED_BY_TASK (task charge): `CARD_DECLINED` is not an error code that the task declares
  --> src/tasks.rs:18:1
  = fix: Retry only on codes that the task declares, or declare the error on the task.
```

A problem with no place in the code gives `--> no source:` and its cause, for example
`no source: a setting of the database server`. `check --live` prints `installation id: <id>` on standard output, then
`live check passed` or the problems and findings of the database. A live check that did not run prints one line on
standard error: `transient error (<CODE>): <detail>` or `deploy error (<CODE>): <detail>`.

## Exit Codes

| Situation | Exit |
|---|---:|
| `worker`: the worker stopped | 0 |
| `worker`: refused config | 1 |
| `worker`: the worker config is missing | 2 |
| `worker`: a deployment problem, or a stored schema that serves only newer builds (at start, or while the worker runs) | 3 |
| `worker`: the database is unreachable | 4 |
| `worker`: self-stopped by liveness | 5 |
| `check`: no problem and no finding | 0 |
| `check`: findings only | 1 |
| `check`: at least one problem | 2 |
| `check --live`: transient fault stopped the live check | 3 |
| `check --live`: deployment refused the live check | 2 |
| Wrong command line | 64 |

`Client::create` refuses an invalid config before `run` starts. The `main` above returns `WorkerExitCode::ConfigInvalid`
(exit 1) for it. `WorkerExitCode::number()` gives the number of each code, and `WorkerExitCode::of_serve_reason` maps a
`ServeReason` to its code.

A `worker` exits when it receives a stop signal or a drain request from `app.ops().drain_worker(..)`. Its result is the
`WorkerStopped` or `ServeReason` of `app.serve().await`. A worker with no group for a task mode, or a definition that a
served definition uses but does not list, is a refused config. `Client::create` returns its problem list, with the code, the subject, the detail and the location of each problem.
See [App Config](/horsies/rust/configuration/app-config/) and [Worker Setup](/horsies/rust/workers/worker-setup/).

## Check Without the Command Line

A test calls the pure check directly:

<!-- rust-check: skip partial -- uses the app definitions from the page text -->
```rust
pub fn check_definitions() -> bool {
    horsies::check(&definitions()).is_ok()
}
```

`app.ops().check_live().await` gives `LiveCheckAnswer::LiveCheckPassed` or `LiveCheckFoundProblems { problems }`.
`app.ops().replay_test(max_runs).await` replays the open durable-function runs and gives `ReplayClean`,
`ReplayFoundProblems` or `ReplayIncomplete`. See [Testing](/horsies/rust/operations/testing/).
