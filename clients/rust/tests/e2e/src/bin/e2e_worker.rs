//! The live worker of the end-to-end scenarios: serves the program, the seat mode and the build that the environment
//! names, on the database of `DATABASE_URL`.
//!
//! The selection is an environment variable, not an argument, because the child processes of the worker start this
//! binary again with arguments of their own (the core intercepts them inside `Client::create` and `serve`). The
//! environment of the worker reaches its children, so a child serves the same selection.
//!
//! Exit codes are the `WorkerExitCode` numbers of the client: 0 the worker stopped; 1 the config is invalid; 2, 3, 4 or 9 a
//! refused serve (a worker setting is missing, a deployment problem, a transient cause, a deployment problem that may
//! clear); 64 the environment of this binary is wrong.

use std::process::ExitCode;

use perennial::{Reason, WorkerExitCode, sets::ServeReason};
use perennial_e2e::ledger::DATABASE_URL_VARIABLE;
use perennial_e2e::programs;
use perennial_e2e::selection::Selection;

const EXIT_STOPPED: u8 = WorkerExitCode::Stopped.number();
const EXIT_CONFIG_INVALID: u8 = WorkerExitCode::ConfigInvalid.number();
const EXIT_USAGE: u8 = WorkerExitCode::UsageInvalid.number();

#[tokio::main]
async fn main() -> ExitCode {
    let selection = match Selection::from_environment() {
        Ok(selection) => selection,
        Err(cause) => {
            eprintln!("e2e-worker: {cause}");
            return ExitCode::from(EXIT_USAGE);
        }
    };
    let url = match std::env::var(DATABASE_URL_VARIABLE) {
        Ok(url) if !url.is_empty() => url,
        Ok(_) | Err(_) => {
            eprintln!("e2e-worker: {DATABASE_URL_VARIABLE} is not set");
            return ExitCode::from(EXIT_USAGE);
        }
    };
    // A worker child process does not return from the build.
    let client = match programs::worker_client(selection, &url) {
        Ok(client) => client,
        Err(invalid) => {
            eprintln!(
                "e2e-worker: invalid Perennial config: {:?}",
                invalid.problems
            );
            return ExitCode::from(EXIT_CONFIG_INVALID);
        }
    };
    let served = client.serve().await;
    client.close().await;
    match served {
        Ok(stopped) => {
            println!("worker stopped: {}", stopped.cause);
            ExitCode::from(EXIT_STOPPED)
        }
        Err(reason) => {
            let code = reason.code();
            let detail = reason.detail().unwrap_or("");
            match &reason {
                ServeReason::DeployError(_) | ServeReason::InvalidCall(_) => {
                    eprintln!("worker refused ({code}): {detail}");
                }
                ServeReason::TransientError(_) => {
                    eprintln!("worker transient error ({code}): {detail}");
                }
            }
            ExitCode::from(WorkerExitCode::of_serve_reason(&reason).number())
        }
    }
}
