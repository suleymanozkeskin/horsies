//! The test worker binary: serves workers, worker children, schedulers, and
//! live checks for the Rust E2E suite (v0.9.0).
//!
//! - `horsies-test-worker worker --profile <name>`
//! - `horsies-test-worker scheduler`
//! - `horsies-test-worker check-live`
//! - Worker child processes pass core child arguments and are intercepted
//!   automatically inside `Client::create`.

use std::process::ExitCode;

use horsies_test_worker::instance::{Connection, Instance, Profile};
use horsies_test_worker::{build_scheduler_client, build_sender_client, build_worker_client};

fn build_runtime() -> Result<tokio::runtime::Runtime, String> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("the tokio runtime did not start: {error}"))
}

fn main() -> ExitCode {
    let instance = match Instance::from_env() {
        Ok(instance) => instance,
        Err(cause) => {
            eprintln!("horsies-test-worker: {cause}");
            return ExitCode::FAILURE;
        }
    };
    let connection = match Connection::from_env() {
        Ok(connection) => connection,
        Err(cause) => {
            eprintln!("horsies-test-worker: {cause}");
            return ExitCode::FAILURE;
        }
    };

    let arguments: Vec<String> = std::env::args().skip(1).collect();
    match arguments
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["worker", "--profile", profile_name, ..] => {
            let profile = match Profile::parse(profile_name) {
                Ok(p) => p,
                Err(cause) => {
                    eprintln!("horsies-test-worker: {cause}");
                    return ExitCode::from(2);
                }
            };
            let client = match build_worker_client(instance, profile, &connection) {
                Ok(client) => client,
                Err(error) => {
                    eprintln!("horsies-test-worker: {error}");
                    return ExitCode::FAILURE;
                }
            };
            let runtime = match build_runtime() {
                Ok(rt) => rt,
                Err(cause) => {
                    eprintln!("horsies-test-worker: {cause}");
                    return ExitCode::FAILURE;
                }
            };
            match runtime.block_on(client.serve()) {
                Ok(_) => ExitCode::SUCCESS,
                Err(error) => {
                    eprintln!("horsies-test-worker: {error}");
                    ExitCode::FAILURE
                }
            }
        }
        ["scheduler", ..] => {
            let client = match build_scheduler_client(instance, &connection) {
                Ok(client) => client,
                Err(error) => {
                    eprintln!("horsies-test-worker: {error}");
                    return ExitCode::FAILURE;
                }
            };
            let runtime = match build_runtime() {
                Ok(rt) => rt,
                Err(cause) => {
                    eprintln!("horsies-test-worker: {cause}");
                    return ExitCode::FAILURE;
                }
            };
            match runtime.block_on(client.serve()) {
                Ok(_) => ExitCode::SUCCESS,
                Err(error) => {
                    eprintln!("horsies-test-worker: {error}");
                    ExitCode::FAILURE
                }
            }
        }
        ["check-live", ..] => {
            let client = match build_sender_client(instance, &connection) {
                Ok(client) => client,
                Err(error) => {
                    eprintln!("horsies-test-worker: {error}");
                    return ExitCode::FAILURE;
                }
            };
            let runtime = match build_runtime() {
                Ok(rt) => rt,
                Err(cause) => {
                    eprintln!("horsies-test-worker: {cause}");
                    return ExitCode::FAILURE;
                }
            };
            match runtime.block_on(client.ops().check_live()) {
                Ok(horsies::LiveCheckAnswer::LiveCheckPassed { .. }) => {
                    println!("ok: all validations passed");
                    ExitCode::SUCCESS
                }
                Ok(horsies::LiveCheckAnswer::LiveCheckFoundProblems { problems, .. }) => {
                    let mut has_problem = false;
                    for problem in &problems {
                        if problem.severity == horsies::CheckSeverity::Problem {
                            has_problem = true;
                        }
                        eprintln!(
                            "{:?} [{:?}] {}: {}",
                            problem.severity, problem.code, problem.subject, problem.detail
                        );
                    }
                    if has_problem {
                        ExitCode::FAILURE
                    } else {
                        println!("ok: all validations passed");
                        ExitCode::SUCCESS
                    }
                }
                Err(error) => {
                    eprintln!("broker connectivity check failed: {error}");
                    ExitCode::FAILURE
                }
            }
        }
        ["--horsies-child", ..] => {
            // Core child processes (task/workflow/handler children) register handlers
            // and enter child mode inside `Client::serve()`.
            let client = match build_worker_client(instance, Profile::Isolated1, &connection) {
                Ok(client) => client,
                Err(error) => {
                    eprintln!("horsies-test-worker: {error}");
                    return ExitCode::FAILURE;
                }
            };
            let runtime = match build_runtime() {
                Ok(rt) => rt,
                Err(cause) => {
                    eprintln!("horsies-test-worker: {cause}");
                    return ExitCode::FAILURE;
                }
            };
            match runtime.block_on(client.serve()) {
                Ok(_) => ExitCode::SUCCESS,
                Err(error) => {
                    eprintln!("horsies-test-worker: {error}");
                    ExitCode::FAILURE
                }
            }
        }
        _ => {
            eprintln!(
                "horsies-test-worker: usage: worker --profile <name> | scheduler | check-live"
            );
            ExitCode::from(2)
        }
    }
}
