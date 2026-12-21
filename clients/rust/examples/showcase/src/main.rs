//! The `acme` binary: the showcase's own command line.
//!
//! `acme seed` creates the Acme tables and catalog. `acme worker` serves the
//! worker of the app; its children are this binary again in child mode.
//! `acme check` runs the static check, and `acme demo` starts one order
//! workflow.

use std::process::ExitCode;

use acme_showcase::app::{build_app_from_settings, definitions, WORKER_PROFILE};
use acme_showcase::scenarios;

fn main() -> ExitCode {
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("acme: the runtime did not start: {error}");
            return ExitCode::FAILURE;
        }
    };
    runtime.block_on(run())
}

async fn run() -> ExitCode {
    let command = std::env::args().nth(1).unwrap_or_default();
    if command == "seed" {
        return match scenarios::seed().await {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("acme: {error}");
                ExitCode::FAILURE
            }
        };
    }
    let app = match build_app_from_settings() {
        Ok(app) => app,
        Err(error) => {
            eprintln!("acme: {error}");
            return ExitCode::FAILURE;
        }
    };
    let code = match command.as_str() {
        "demo" => match scenarios::demo_order(&app).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("acme: {error}");
                ExitCode::FAILURE
            }
        },
        "check" => match horsies::check(&definitions()) {
            Ok(passed) => {
                println!("{passed}");
                ExitCode::SUCCESS
            }
            Err(invalid) => {
                eprintln!("acme: invalid: {invalid:?}");
                ExitCode::FAILURE
            }
        },
        _ => {
            let served = app.serve().await;
            match served {
                Ok(stopped) => {
                    println!("worker stopped: {}", stopped.cause);
                    ExitCode::SUCCESS
                }
                Err(reason) => {
                    eprintln!("acme: worker {WORKER_PROFILE} not served: {reason:?}");
                    ExitCode::FAILURE
                }
            }
        }
    };
    app.close().await;
    code
}
