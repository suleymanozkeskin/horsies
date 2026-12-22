//! A Rust program that gives its command line to `horsies::cli::run`: the commands `worker` and `check [--live]`.
//!
//! The database is `DATABASE_URL`. `E2E_CLI_WORKER` selects the worker and the definitions
//! (`horsies_e2e::programs::command_line::WorkerChoice`): `none` builds the client with no worker, so `worker` is
//! refused; `shared_and_isolated` adds an isolated child process and an isolated task; any other value, or none,
//! builds the client with one shared async worker.
//!
//! The client is built before the arguments are read. A worker starts each child process as this binary again, with
//! child arguments and the same variables: `Client::create` records the child, and `run` hands the client to the child
//! host before it reads the command line.

use std::process::ExitCode;

use horsies::WorkerExitCode;
use horsies_e2e::ledger::DATABASE_URL_VARIABLE;
use horsies_e2e::programs::command_line::{self, WORKER_VARIABLE, WorkerChoice};

fn main() -> ExitCode {
    let url = match std::env::var(DATABASE_URL_VARIABLE) {
        Ok(url) if !url.is_empty() => url,
        Ok(_) | Err(_) => {
            eprintln!("e2e-cli: {DATABASE_URL_VARIABLE} is not set");
            return ExitCode::from(WorkerExitCode::UsageInvalid.number());
        }
    };
    let value = std::env::var(WORKER_VARIABLE).ok();
    let choice = WorkerChoice::of_value(value.as_deref());
    let config = command_line::config(choice, &url);
    let definitions = command_line::definitions(choice);
    match horsies::blocking::Client::create(definitions, config) {
        Ok(client) => horsies::cli::run(client),
        Err(invalid) => {
            eprintln!("e2e-cli: invalid horsies config: {:?}", invalid.problems);
            ExitCode::from(WorkerExitCode::ConfigInvalid.number())
        }
    }
}
