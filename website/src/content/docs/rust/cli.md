---
title: CLI Reference
summary: horsies::cli::run(client) runs the worker or check command of a Rust app from the app's own binary using horsies::blocking::Client, with the output and exit codes of the core.
related: [configuration/app-config, workers/worker-setup, ../workers/worker-architecture, ../workers/heartbeats-recovery]
tags: [rust, cli, worker, check, live check, exit codes, WorkerExitCode, child mode]
---

# CLI Reference

A Rust app runs its command line from its own binary through `horsies::cli::run(client)`. The function takes a `horsies::blocking::Client`, reads the process arguments, runs the requested command, closes the client, and returns `std::process::ExitCode`.

| Command | Does |
|---------|------|
| `<binary> worker` | Runs `client.serve()` until a stop signal or a drain request. |
| `<binary> check` | Checks the definitions with no database connection. |
| `<binary> check --live` | Checks the definitions; if there is no blocking problem, checks the database too. |
| `<binary> -h` / `--help` | Prints the usage on stdout and exits with `0`. |
| `<binary> --version` | Prints `horsies <version>` on stdout and exits with `0`. |

There are no `scheduler`, `metrics`, `web`, `upgrade`, or `installation reset` subcommands in `horsies::cli`, and no `--profile` or `--log-level` flags. Configure the scheduler and telemetry on `horsies::Config`, and mount the web UI with `client.ops().web_ui(...)`.

## Run the App

```rust
use std::process::ExitCode;
use std::time::Duration;

use horsies::blocking::Client;
use horsies::{
    Config, Database, Definitions, SharedAsyncProcesses, SharedProcessSpec, Worker,
};

fn build_client() -> Client {
    let url = std::env::var("DATABASE_URL").expect("DATABASE_URL must be set");
    let config = Config::new(Database::new(url)).worker(
        Worker::new("default").shared_async(SharedAsyncProcesses::new(SharedProcessSpec {
            count: 1,
            seats_per_process: 4,
            max_drain_time: Duration::from_secs(30),
        })),
    );
    Client::create(Definitions::new(), config).expect("a valid config")
}

fn main() -> ExitCode {
    let client = build_client();
    horsies::cli::run(client)
}
```

How `horsies::cli::run(client)` behaves:

1. **Child mode runs inside `Client::create`.** When a worker spawns a child process, it starts this same binary with child-mode arguments. `Client::create` inspects those arguments and captures the child host state when present; `Client::serve()` (called by `run`) then serves the child process. Bad child arguments exit immediately with code `73`.
2. **Every line of `main` before `run` runs in each child too.** Build the definitions and config there and register any notice handlers (`client.ops().on_notice(...)`). Do not start unrelated loops before `run`.
3. **Call `run` from a plain `fn main`.** `horsies::blocking::Client` owns a blocking runtime and must not be called from inside an async runtime thread.
4. **The client is closed before `run` returns.**

## Commands

### `worker`

```bash
./myapp worker
```

`worker` calls `client.serve()`. It stops on `SIGTERM`, `SIGINT`, or a drain request, drains in-flight work within the worker's drain timeout, and prints one line on stdout:

```text
worker stopped (STOP_SIGNAL) at 2026-12-18T13:27:15.785842+00:00
```

The stop cause is `STOP_SIGNAL` or `DRAIN_REQUEST` (`WorkerStopCause`).

On refusal, `worker` prints one line on stderr:

- `worker refused (<CODE>): <detail>` for `DeployError` or `InvalidCall` (`ServeReason`)
- `worker transient error (<CODE>): <detail>` for `TransientError`

`worker` returns the numeric exit status of `horsies::WorkerExitCode`:

| Code | `WorkerExitCode` | Meaning |
|------|------------------|---------|
| `0` | `Stopped` | Stopped by a stop signal or a drain request. |
| `1` | `ConfigInvalid` | Invalid configuration. |
| `2` | `WorkerConfigMissing` | The client config has no `Worker`. |
| `3` | `DeploymentProblem` | Deployment refusal (`DeployError`). |
| `4` | `DatabaseUnreachable` | Transient error (`TransientError`), such as an unreachable database. |
| `5` | `SelfStoppedByLiveness` | Self-stop triggered by the worker liveness watchdog. |
| `6` | `ModuleImportFailed` | Module import failure (used by the Python CLI). |
| `7` | `SelfStoppedBySchema` | Self-stop because the database schema moved past this build. |
| `64` | `UsageInvalid` | Invalid command-line arguments. |

### `check`

```bash
./myapp check
./myapp check --live
```

Without `--live`, `check` checks the definitions with no database connection:

| Output | Stream |
|--------|--------|
| `[PROBLEM] <CODE> (<subject>): <detail>` | stderr, for each blocking problem |
| `[FINDING] <CODE> (<subject>): <detail>` | stderr, for each advisory finding |
| `check passed: <N> definitions, <M> builders` | stdout, when there is no blocking problem |
| `[DEFAULT] <option> (<subject>): <value>` | stdout, after the passed line, for each default that a definition uses |

Example static output:

```text
check passed: 2 definitions, 0 builders
[DEFAULT] queue (task charge): default (priority 50)
[DEFAULT] retry (task charge): none (at most one attempt)
[DEFAULT] retention (task charge): 7 days
[DEFAULT] cancel_grace (task charge): 5 s
```

With `--live`, `check` runs the static check first:

- If the static check finds any blocking problem, it prints those static lines and exits with `2` without connecting to the database.
- If the static check passes, `check --live` does **not** print `check passed:` or `[DEFAULT]` lines. It prints any static `[FINDING]` lines to stderr, then prints `installation id: <installation>` to stdout, followed by either `live check passed` on stdout or the live `[PROBLEM]` and `[FINDING]` lines on stderr.
- If the live check cannot run, it prints any static `[FINDING]` lines and the refusal on stderr, exiting with `3` for a transient fault or `2` for a deployment refusal.

Exit codes of `check` and invalid CLI usage:

| Code | Meaning |
|------|---------|
| `0` | No problem and no finding (or `--help` / `--version`). |
| `1` | Findings only. |
| `2` | At least one blocking problem, or the deployment refused the live check. |
| `3` | A transient fault stopped the live check. |
| `64` | Invalid command line (no command, unknown command, unknown flag, or extra argument). |

## Child Process Exit Codes

A worker child process exits with a protocol code from the core so the worker can classify how the child ended:

| Code | Meaning |
|------|---------|
| `71` | The parent worker is gone. |
| `72` | The parent sent a malformed frame, or a frame over the bounds. |
| `73` | The child arguments cannot be used. |
| `74` | After a stop frame, executor threads were still running when the child exited. |
| `75` | Child boot failed after reporting its cause. |
| `76` | A forked child did not reparent to the worker in time. |
| `78` | The worker speaks a different protocol version. |
| `80` | The core of the child stopped. |
| `81` | A shared thread child exceeded its memory limit and exited itself. |
| `83` | The monotonic seat occupant lease expired while holding a run. |
| `84` | The workflow engine panicked outside the body. |
| `85` | A thread child seat was lost while holding runs. |
| `173` | A child start hook failed or ran past its bound. |
