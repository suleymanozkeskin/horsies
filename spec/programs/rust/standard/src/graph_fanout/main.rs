//! Caller of graph fan-out: start process_batch with a file list and wait at most 60 s.

use std::time::Duration;

use perennial::{Client, Graph, Reason, StartOutcome, WaitAnswer, WaitError, sets::StartReason};

use crate::graph_fanout::app::{build_app, exit_with};
use crate::graph_fanout::domain::BatchInput;
use crate::graph_fanout::workflow::ProcessBatch;

pub async fn run_batch(app: &Client, files: Vec<String>) -> Result<(), String> {
    let call = ProcessBatch::call(BatchInput { files });
    let run = match app.start(call).await {
        StartOutcome::Started(started) => started.run,
        StartOutcome::NotStarted(StartReason::RunLimitFull(full)) => {
            return Err(format!("batch not started: limit {} full", full.limit));
        }
        StartOutcome::NotStarted(reason) => {
            return Err(format!(
                "batch not started: {}: {}",
                reason.code(),
                reason.detail().unwrap_or("")
            ));
        }
        // A start with no key: only app.repeat(maybe) with the same run id is safe.
        StartOutcome::MaybeStarted(maybe) => {
            return Err(format!(
                "batch run {} not confirmed yet: {}",
                maybe.run.id(),
                maybe.reason
            ));
        }
    };

    // A graph declares no error (WaitError::Failed has no value); its NotCompleted reasons add EndJoinNotMet.
    match app.wait(&run, Duration::from_secs(60)).await {
        Ok(WaitAnswer::Completed(summary)) => {
            println!(
                "batch completed: good={}, corrupt={}, unfinished={}, total_bytes={}",
                summary.good_files,
                summary.corrupt_files,
                summary.unfinished_files,
                summary.total_bytes,
            );
            Ok(())
        }
        Ok(WaitAnswer::StillOpen(open)) => Err(format!(
            "batch run {} still open after 60 s (state: {})",
            run.id(),
            open.state
        )),
        Err(WaitError::NotCompleted(failure)) => {
            Err(format!("batch not completed: {}", failure.reason))
        }
        Err(WaitError::NotRead(reason)) => Err(format!("batch run not read: {reason}")),
    }
}

pub async fn run(files: Vec<String>) {
    let app = build_app();
    let result = run_batch(&app, files).await;
    app.close().await;
    match result {
        Ok(()) => {}
        Err(message) => exit_with(message),
    }
}
