//! The worker process: replay-test the live workflow runs against this build, then serve.

use horsies::Refusal;

use crate::app::{build_worker_app, exit_with};

const REPLAY_MAX_RUNS: u32 = 1_000_000;

/// The worker's main function (an async runtime of the program's choice runs it).
pub async fn run_worker() {
    let app = build_worker_app();
    match app.ops().replay_test(REPLAY_MAX_RUNS).await {
        Ok(report) if report.clean() => {}
        Ok(report) => exit_with(format!(
            "replay found runs that this build would quarantine: {:?}",
            report.groups
        )),
        Err(refusal) => exit_with(format!(
            "replay test refused: {}: {}",
            refusal.code().as_text(),
            refusal.detail()
        )),
    }
    match app.serve().await {
        Ok(stopped) => println!("worker stopped: {:?}", stopped.cause),
        Err(refusal) => exit_with(format!(
            "worker refused: {}: {}",
            refusal.code().as_text(),
            refusal.detail()
        )),
    }
    app.close().await;
}
