//! Keyed sender and a bounded wait. The send repeats a lost reply by itself inside give_up_after; with a key, a
//! send that may have happened is repaired by the same keyed send again.

use std::time::Duration;

use perennial::{
    Client, KeyedSendOutcome, Once, PerennialError, Reason, Task, WaitAnswer, WaitError,
};

use crate::keyed_send::app::{build_app, exit_with};
use crate::keyed_send::domain::{ReportFormat, ReportInput};
use crate::keyed_send::tasks::{GenerateReport, ReportError};

const DAY: Duration = Duration::from_secs(24 * 3_600);

pub async fn request_report(
    app: &Client,
    report_id: String,
    format: ReportFormat,
) -> Result<(), String> {
    let key = Once::keep(format!("report-{report_id}"), DAY);
    let call = GenerateReport::call(ReportInput { report_id, format });
    let run = match app.send_keyed(call, key).await {
        KeyedSendOutcome::Sent(sent) => {
            println!("sent report run {}", sent.run.id());
            sent.run
        }
        KeyedSendOutcome::AlreadySent(already) => {
            println!("an earlier equal send made report run {}", already.run.id());
            already.run
        }
        KeyedSendOutcome::KeyConflict(conflict) => {
            return Err(format!(
                "key conflict: the key names run {} of another request",
                conflict.run.id()
            ));
        }
        KeyedSendOutcome::NotSent(reason) => {
            return Err(format!(
                "report not sent: {}: {}",
                reason.code(),
                reason.detail().unwrap_or("")
            ));
        }
        // The key makes the same send again safe (retry SameCallAgain); the caller sends again.
        KeyedSendOutcome::MaybeKeyedSent(maybe) => {
            return Err(format!(
                "report run {} not confirmed yet ({}); send again",
                maybe.run.id(),
                maybe.reason
            ));
        }
    };

    match app.wait(&run, Duration::from_secs(30)).await {
        Ok(WaitAnswer::Completed(report)) => {
            println!("report download URL: {}", report.download_url);
            Ok(())
        }
        Ok(WaitAnswer::StillOpen(open)) => Err(format!(
            "report run {} still open after 30 s (state: {})",
            run.id(),
            open.state
        )),
        Err(WaitError::Failed(error)) => match error {
            ReportError::SourceUnavailable { ref source } => Err(format!(
                "report failed with error code {} (source: {source})",
                error.code()
            )),
        },
        Err(WaitError::NotCompleted(failure)) => {
            Err(format!("report run not completed: {}", failure.reason))
        }
        Err(WaitError::NotRead(reason)) => Err(format!("report run not read: {reason}")),
    }
}

pub async fn run(report_id: String, format: ReportFormat) {
    let app = build_app();
    let result = request_report(&app, report_id, format).await;
    app.close().await;
    match result {
        Ok(()) => {}
        Err(message) => exit_with(message),
    }
}
