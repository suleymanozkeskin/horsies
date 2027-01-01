//! The command line of a Rust app: `worker` and `check [--live]`, with the output and the exit codes of the Python
//! command `perennial`. A Rust program is its own binary; its `main` gives the definitions and the config to
//! `create_and_run`, or builds the blocking client and hands it to `run`.
//!
//! A worker starts each child process as the same binary with child arguments (`--perennial-child <fd> <pid>`).
//! `Client::create` records that the process is a child, and `run` hands such a client to the child host before it
//! reads the command line: the child host ends the process.

use crate::blocking::Client;
use crate::{Config, Definitions};

/// Runs the command that the process arguments name on `client`, and gives the exit status of the process.
///
/// - `worker`: serves until a stop signal or a drain request. Exit 0 when the worker stopped; 2 when the worker config
///   is missing; 3 for a deployment problem, which includes a stored schema that serves only newer builds, at start or
///   while the worker runs; 9 for a deployment problem whose cause can pass with no change of the deployment; 4 for a
///   transient cause (`WorkerExitCode::of_serve_reason`). A liveness self-stop ends the process with 5 from inside the worker. `Client::create` refuses an invalid config before
///   `run` starts; [`create_and_run`] reports it.
/// - `check`: checks the definitions with no database. Exit 0 for no finding, 7 for findings only, 8 for a problem.
///   It prints `check passed: <definitions> definitions, <builders> builders` and each default that a definition uses
///   (`[DEFAULT] <option> (<subject>): <value>`) and the times of a lost worker (`[WORKER]`, when the config has a
///   worker) on standard output, and each problem and finding on standard error.
/// - `check --live`: the same static check; when it passes, the live check against the database. Exit 0, 7 or 8 as
///   above, 4 when a transient fault stopped the live check, 3 or 9 when the deployment refused it. The warnings of the core
///   go to standard error, unless the process has a `tracing` subscriber of its own.
/// - A panic that goes through a check ends it with 70 and the line `CHECK_CRASHED: <cause>` on standard error.
/// - A panic that goes through `serve` (a defect, for example repeated defects of a child process slot) ends the worker
///   with 70 and the line `WORKER_DEFECT: <cause>` on standard error.
/// - Any other command line: the usage on standard error and exit 64. `--help` prints the usage and exits 0.
///
/// In a child process of a worker, `run` reads no command line: it serves the child, and the child host ends the
/// process with its own exit status.
///
/// The client is closed before `run` returns. Call it from a plain `fn main`, not from an async runtime: the blocking
/// client does not run on a runtime thread.
pub fn run(client: Client) -> std::process::ExitCode {
    unimplemented!("API design crate")
}

/// Creates the blocking client of `definitions` and `config`, and runs the command that the process arguments name on
/// it, as [`run`] does.
///
/// A refused `Client::create` is an answer of the command: `check` prints each problem on standard error and exits 8,
/// and `worker` prints them and exits 1. `--help`, `--version` and a wrong command line answer as they always do. A
/// child process of a worker whose client is refused prints the problems and exits 1, and its worker names them.
///
/// Call it from a plain `fn main`, not from an async runtime.
pub fn create_and_run(definitions: Definitions, config: Config) -> std::process::ExitCode {
    unimplemented!("API design crate")
}
