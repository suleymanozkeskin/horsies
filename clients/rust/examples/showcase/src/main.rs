//! The `acme` binary: the showcase's own command line.
//!
//! `acme seed` creates the Acme tables and catalog. `acme worker` serves the
//! worker and the scheduler of the app; its children are this binary again
//! in child mode. `acme check` runs the static check, `acme demo` starts one
//! order workflow, and each scenario command places work on the same app.

use std::process::ExitCode;

use acme_showcase::app::{build_app, definitions, WORKER_PROFILE};
use acme_showcase::scenarios;

enum Command {
    Seed,
    Worker,
    Check,
    Demo,
    Steady {
        orders: Option<usize>,
        cover_errors: bool,
        pace: f64,
    },
    Rush,
    ProblemChild,
    DecideReturns,
    BulkImport,
    FlashSale,
    Chaos,
    Maintenance,
    Simulate,
}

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
    if std::env::args()
        .nth(1)
        .is_some_and(|argument| argument == "--perennial-child")
    {
        return serve_worker().await;
    }
    let command = match parse_command() {
        Ok(command) => command,
        Err(error) => {
            eprintln!("acme: {error}");
            return ExitCode::FAILURE;
        }
    };
    match command {
        Command::Seed => report(scenarios::seed::run().await),
        Command::Check => match perennial::check(&definitions()) {
            Ok(passed) => {
                println!("{passed}");
                ExitCode::SUCCESS
            }
            Err(invalid) => {
                eprintln!("acme: invalid: {invalid:?}");
                ExitCode::FAILURE
            }
        },
        Command::Simulate => {
            println!(
                "demand factor: {:.3}; catalog={} products; rush={} orders",
                acme_showcase::simulate::demand_factor(0.0),
                acme_showcase::tuning::CATALOG_SIZE,
                acme_showcase::tuning::RUSH_ORDER_COUNT,
            );
            ExitCode::SUCCESS
        }
        Command::Worker => serve_worker().await,
        Command::Demo => match build_app() {
            Ok(showcase) => {
                let result = scenarios::demo_order(&showcase.app).await;
                showcase.app.close().await;
                report(result)
            }
            Err(error) => {
                eprintln!("acme: {error}");
                ExitCode::FAILURE
            }
        },
        Command::Steady {
            orders,
            cover_errors,
            pace,
        } => run_scenario(scenarios::steady::run(orders, cover_errors, pace)).await,
        Command::Rush => run_scenario(scenarios::rush::run()).await,
        Command::ProblemChild => run_scenario(scenarios::problem_child::run()).await,
        Command::DecideReturns => run_scenario(scenarios::decide_returns::run()).await,
        Command::BulkImport => run_scenario(scenarios::bulk_import::run()).await,
        Command::FlashSale => run_scenario(scenarios::flash_sale::run()).await,
        Command::Chaos => run_scenario(scenarios::chaos::run()).await,
        Command::Maintenance => run_scenario(scenarios::maintenance::run()).await,
    }
}

fn report(result: Result<(), String>) -> ExitCode {
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("acme: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run_scenario<F>(future: F) -> ExitCode
where
    F: std::future::Future<Output = Result<(), String>>,
{
    report(future.await)
}

async fn serve_worker() -> ExitCode {
    let showcase = match build_app() {
        Ok(showcase) => showcase,
        Err(error) => {
            eprintln!("acme: {error}");
            return ExitCode::FAILURE;
        }
    };
    let served = showcase.app.serve().await;
    showcase.app.close().await;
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

fn parse_command() -> Result<Command, String> {
    let mut arguments = std::env::args().skip(1);
    let command = arguments.next().unwrap_or_else(|| "help".to_owned());
    match command.as_str() {
        "seed" => Ok(Command::Seed),
        "worker" => Ok(Command::Worker),
        "check" => Ok(Command::Check),
        "demo" => Ok(Command::Demo),
        "rush" => Ok(Command::Rush),
        "problem-child" => Ok(Command::ProblemChild),
        "decide-returns" => Ok(Command::DecideReturns),
        "bulk-import" => Ok(Command::BulkImport),
        "flash-sale" => Ok(Command::FlashSale),
        "chaos" => Ok(Command::Chaos),
        "maintenance" => Ok(Command::Maintenance),
        "simulate" => Ok(Command::Simulate),
        "steady" => parse_steady(arguments),
        other => Err(format!(
            "unknown command {other:?}: the commands are seed, worker, check, demo, steady, rush, problem-child, decide-returns, bulk-import, flash-sale, chaos, maintenance and simulate"
        )),
    }
}

fn parse_steady(arguments: impl Iterator<Item = String>) -> Result<Command, String> {
    let mut arguments = arguments.peekable();
    let mut orders = None;
    let mut cover_errors = false;
    let mut pace = 1.0;
    while let Some(argument) = arguments.next() {
        match argument.as_str() {
            "--orders" => {
                let value = arguments
                    .next()
                    .ok_or_else(|| "--orders needs a count".to_owned())?;
                orders = Some(
                    value
                        .parse::<usize>()
                        .map_err(|error| format!("--orders: {error}"))?,
                );
            }
            "--cover-errors" => cover_errors = true,
            "--pace" => {
                let value = arguments
                    .next()
                    .ok_or_else(|| "--pace needs a number".to_owned())?;
                pace = value
                    .parse::<f64>()
                    .map_err(|error| format!("--pace: {error}"))?;
            }
            other => return Err(format!("unknown steady option {other:?}")),
        }
    }
    Ok(Command::Steady {
        orders,
        cover_errors,
        pace,
    })
}
