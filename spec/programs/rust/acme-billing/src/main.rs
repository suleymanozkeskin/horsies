//! The worker process: replay-test the open workflow runs against this build, then serve.

use std::process::ExitCode;

use billing::app::create_worker_app;
use perennial::{
    Client, DeployError, Reason, ReplayAnswer,
    sets::{ServeDeploy, ServeReason},
};

const REPLAY_MAX_RUNS: u32 = 1_000_000;
const EXIT_STOPPED: u8 = 0;
const EXIT_FAILED: u8 = 1;
/// The deploy tool starts the worker again later when it exits with this code (EX_TEMPFAIL).
const EXIT_TRY_AGAIN_LATER: u8 = 75;

#[tokio::main]
async fn main() -> ExitCode {
    let database_url = match std::env::var("DATABASE_URL") {
        Ok(url) => url,
        Err(missing) => {
            eprintln!("DATABASE_URL: {missing}");
            return ExitCode::from(EXIT_FAILED);
        }
    };
    let app = match create_worker_app(&database_url) {
        Ok(app) => app,
        Err(invalid) => {
            eprintln!("invalid Perennial config of the worker app: {invalid}");
            return ExitCode::from(EXIT_FAILED);
        }
    };
    let exit = replay_test_then_serve(&app).await;
    app.close().await;
    ExitCode::from(exit)
}

// replay_test gives its three answers on Ok (ReplayAnswer) and the reason that it did not run on
// Err; serve gives Ok(stopped) or ServeReason, an enum of reasons.
async fn replay_test_then_serve(app: &Client) -> u8 {
    match app.ops().replay_test(REPLAY_MAX_RUNS).await {
        // ReplayClean: every open run replays on this build with no problem.
        Ok(ReplayAnswer::ReplayClean { .. }) => serve(app).await,
        Ok(ReplayAnswer::ReplayFoundProblems { groups, .. }) => {
            eprintln!("this build would quarantine open runs: {groups:?}");
            EXIT_FAILED
        }
        Ok(ReplayAnswer::ReplayIncomplete { report }) => {
            // A run that was not tested can be one that this build would quarantine, so the
            // worker does not serve.
            eprintln!(
                "replay test incomplete: {} groups could not be tested, {} runs were above \
                 max_runs",
                report.could_not_test.len(),
                report.not_tested,
            );
            EXIT_FAILED
        }
        Err(reason) => {
            eprintln!(
                "replay test not run: {}: {}",
                reason.code(),
                reason.detail().unwrap_or("")
            );
            EXIT_FAILED
        }
    }
}

/// Serves until the worker stops, and gives the deploy tool an exit code for the end.
async fn serve(app: &Client) -> u8 {
    match app.serve().await {
        Ok(stopped) => {
            println!("worker stopped: {}", stopped.cause);
            EXIT_STOPPED
        }
        Err(ServeReason::DeployError(
            blocked @ DeployError {
                code: ServeDeploy::SchemaMigrationBlockedByOlderWorkers,
                ..
            },
        )) => {
            // Older workers still run (the detail names them). The deploy tool tries again after
            // they stop.
            eprintln!(
                "schema migration waits for older workers: {}",
                blocked.detail
            );
            EXIT_TRY_AGAIN_LATER
        }
        Err(reason) => {
            eprintln!(
                "worker not served: {}: {}",
                reason.code(),
                reason.detail().unwrap_or("")
            );
            EXIT_FAILED
        }
    }
}
