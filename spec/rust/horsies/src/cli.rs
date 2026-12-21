//! The command line of a Rust app: `worker` and `check [--live]`, with the output and the exit codes of the Python
//! command `horsies`. A Rust program is its own binary; its `main` builds the blocking client and hands it to `run`.

use crate::blocking::Client;

/// Runs the command that the process arguments name on `client`, and gives the exit status of the process.
///
/// - `worker`: serves until a stop signal or a drain request. Exit 0 when the worker stopped; the `WorkerExitCode`
///   number for a refused serve (1 refused config, 2 worker config missing, 3 deployment problem, 4 database
///   unreachable).
/// - `check`: checks the definitions with no database. Exit 0 for no finding, 1 for findings only, 2 for a problem.
///   It prints `check passed: <definitions> definitions, <builders> builders` and each default that a definition uses
///   (`[DEFAULT] <option> (<subject>): <value>`) on standard output, and each problem and finding on standard error.
/// - `check --live`: the same static check; when it passes, the live check against the database. Exit 0, 1 or 2 as
///   above, 3 when a transient fault stopped the live check, 2 when the deployment refused it.
/// - Any other command line: the usage on standard error and exit 64. `--help` prints the usage and exits 0.
///
/// The client is closed before `run` returns. Call it from a plain `fn main`, not from an async runtime.
pub fn run(client: Client) -> std::process::ExitCode {
    unimplemented!("API v10 design crate")
}
