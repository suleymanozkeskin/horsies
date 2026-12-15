//! Caller of graph fan-out: start process_batch with a file list and wait at most 60 s.

use std::time::Duration;

use horsies::{Client, Graph, SendError, WorkflowWaitError};

use crate::graph_fanout::app::{build_app, exit_with};
use crate::graph_fanout::domain::BatchInput;
use crate::graph_fanout::workflow::ProcessBatch;

pub async fn run_batch(app: &Client, files: Vec<String>) -> Result<(), String> {
    let call = ProcessBatch::call(BatchInput { files });
    let run = match app.start(call).await {
        Ok(started) => started.run,
        Err(SendError::RunLimitFull(r)) => {
            return Err(format!("start refused, limit {} full ({r})", r.limit))
        }
        Err(other) => return Err(format!("start refused: {other}")),
    };

    match app.wait(&run, Duration::from_secs(60)).await {
        Ok(summary) => {
            println!(
                "batch completed: good={}, corrupt={}, unfinished={}, total_bytes={}",
                summary.good_files,
                summary.corrupt_files,
                summary.unfinished_files,
                summary.total_bytes,
            );
            Ok(())
        }
        Err(WorkflowWaitError::Failed(never)) => match never {},
        Err(WorkflowWaitError::SystemFailure(failure)) => Err(format!(
            "batch failed ({:?}): {}",
            failure.code, failure.detail
        )),
        Err(WorkflowWaitError::Cancelled(cancelled)) => {
            Err(format!("batch cancelled ({:?})", cancelled.cause))
        }
        Err(WorkflowWaitError::DeadlinePassed(deadline)) => {
            Err(format!("batch deadline passed ({:?})", deadline.cause))
        }
        Err(WorkflowWaitError::EndJoinNotMet(not_met)) => Err(format!(
            "batch end join not met ({} incomplete: {:?})",
            not_met.total, not_met.not_completed
        )),
        Err(WorkflowWaitError::WaitTimedOut(timed_out)) => Err(format!(
            "batch wait timed out after 60s for run {} (state: {})",
            run.id(),
            timed_out.state
        )),
        Err(WorkflowWaitError::ValueErased(erased)) => {
            Err(format!("batch output erased: {erased}"))
        }
        Err(WorkflowWaitError::Refused(refusal)) => Err(format!("batch wait refused: {refusal}")),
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
