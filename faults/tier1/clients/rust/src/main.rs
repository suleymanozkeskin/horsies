//! Entrypoint for the Rust Tier 1 fault worker and black-box control CLI.
//!
//! - `horsies-fault-rust ctl <subcommand> ...`: drives public `Horsies` send
//!   and `monitoring::get_task_detail` APIs against `FAULT_DIRECT_DB_URL` and
//!   prints one JSON document on stdout.
//! - Any other arguments go directly to `horsies::cli::run(app)`:
//!   `worker --profile fault-worker`, `worker --profile fault-reaper`, and
//!   worker child invocations.

use std::process::ExitCode;

use horsies_fault_worker::{build_app, run_ctl};

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let Some((first, rest)) = args.split_first() {
        if first == "ctl" {
            let direct = std::env::var("FAULT_DIRECT_DB_URL")
                .ok()
                .filter(|s| !s.is_empty());
            let built = match build_app(direct.as_deref()) {
                Ok(b) => b,
                Err(error) => {
                    eprintln!("horsies-fault-rust ctl build_app failed: {error}");
                    return ExitCode::FAILURE;
                }
            };
            let runtime = match tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(error) => {
                    eprintln!("horsies-fault-rust ctl runtime failed: {error}");
                    return ExitCode::FAILURE;
                }
            };
            return match runtime.block_on(run_ctl(&built, rest)) {
                Ok(value) => {
                    println!("{value}");
                    ExitCode::SUCCESS
                }
                Err(error) => {
                    eprintln!("horsies-fault-rust ctl failed: {error}");
                    ExitCode::FAILURE
                }
            };
        }
    }

    let built = match build_app(None) {
        Ok(b) => b,
        Err(error) => {
            eprintln!("horsies-fault-rust build_app failed: {error}");
            return ExitCode::FAILURE;
        }
    };
    horsies::cli::run(built.app)
}
