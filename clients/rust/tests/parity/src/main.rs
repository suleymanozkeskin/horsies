//! The Rust scenario binary of the parity runs (v0.9.0).
//!
//! - `horsies-parity send <scenario>`: send the scenario on `HORSIES_PARITY_DATABASE_URL`.
//! - `horsies-parity worker --profile <name>`: serve a worker of `<name>`.
//! - `horsies-parity scheduler`: serve a scheduler.
//! - Worker child processes are intercepted automatically inside `Client::create`.

use std::process::ExitCode;

use horsies_parity_tests::{
    build_scheduler_client, build_sender_client, build_worker_client, run_sends, scenario_named,
    DATABASE_URL_ENV, ISOLATED,
};

fn build_runtime() -> Result<tokio::runtime::Runtime, String> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("the tokio runtime did not start: {e}"))
}

fn main() -> ExitCode {
    let Some(database_url) = std::env::var(DATABASE_URL_ENV)
        .ok()
        .filter(|url| !url.is_empty())
    else {
        eprintln!("horsies-parity: {DATABASE_URL_ENV} is not set");
        return ExitCode::FAILURE;
    };
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    match arguments
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["send", scenario] => {
            let Some(scenario) = scenario_named(scenario) else {
                eprintln!("horsies-parity: no scenario {scenario}");
                return ExitCode::from(2);
            };
            let client = match build_sender_client(&database_url) {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("horsies-parity: {e}");
                    return ExitCode::FAILURE;
                }
            };
            let runtime = match build_runtime() {
                Ok(rt) => rt,
                Err(e) => {
                    eprintln!("horsies-parity: {e}");
                    return ExitCode::FAILURE;
                }
            };
            match runtime.block_on(run_sends(&client, scenario)) {
                Ok(lines) => {
                    for line in lines {
                        println!("{line}");
                    }
                    ExitCode::SUCCESS
                }
                Err(refused) => {
                    eprintln!("horsies-parity: {}", refused.0);
                    ExitCode::FAILURE
                }
            }
        }
        ["worker", "--profile", profile, ..] => {
            let client = match build_worker_client(&database_url, profile) {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("horsies-parity: {e}");
                    return ExitCode::FAILURE;
                }
            };
            let runtime = match build_runtime() {
                Ok(rt) => rt,
                Err(e) => {
                    eprintln!("horsies-parity: {e}");
                    return ExitCode::FAILURE;
                }
            };
            match runtime.block_on(client.serve()) {
                Ok(_) => ExitCode::SUCCESS,
                Err(e) => {
                    eprintln!("horsies-parity: {e}");
                    ExitCode::FAILURE
                }
            }
        }
        ["scheduler", ..] => {
            let client = match build_scheduler_client(&database_url) {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("horsies-parity: {e}");
                    return ExitCode::FAILURE;
                }
            };
            let runtime = match build_runtime() {
                Ok(rt) => rt,
                Err(e) => {
                    eprintln!("horsies-parity: {e}");
                    return ExitCode::FAILURE;
                }
            };
            match runtime.block_on(client.serve()) {
                Ok(_) => ExitCode::SUCCESS,
                Err(e) => {
                    eprintln!("horsies-parity: {e}");
                    ExitCode::FAILURE
                }
            }
        }
        _ => {
            // Child processes pass core child arguments; `Client::create` enters child mode
            // and never returns. Any other unknown invocation falls through with exit 2.
            let _ = build_worker_client(&database_url, ISOLATED);
            eprintln!("horsies-parity: usage: horsies-parity send <scenario> | worker --profile <name> | scheduler");
            ExitCode::from(2)
        }
    }
}
