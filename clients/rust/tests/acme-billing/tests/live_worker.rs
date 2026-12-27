//! The worker process of acme-billing: it replays the open runs against this build, then serves.

mod common;

use std::path::Path;
use std::time::Duration;

use perennial_program_test_support::worker::{WorkerProcess, wait_for_workers};

use common::{TestResult, start_billing_worker};

/// The worker of acme-billing: replays the open runs, then serves. It needs a database that a worker has served
/// before.
const WORKER_BINARY: &str = env!("CARGO_BIN_EXE_billing-worker");

const SECOND_WORKER_WAIT: Duration = Duration::from_secs(30);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_billing_worker_replays_a_served_database_then_serves_and_stops_on_sigterm()
-> TestResult {
    // The first worker makes the schema; the worker under test starts on that database.
    let live = start_billing_worker("acme_worker_live").await?;
    let second = WorkerProcess::spawn(Path::new(WORKER_BINARY), live.database_url(), &[])?;
    if let Err(error) = wait_for_workers(&live.app, 2, SECOND_WORKER_WAIT).await {
        return Err(format!("{error}; the worker wrote:\n{}", second.log_tail()).into());
    }
    let status = second.stop()?;
    assert!(status.success(), "the worker exited with {status}");
    live.stop().await?;
    Ok(())
}
