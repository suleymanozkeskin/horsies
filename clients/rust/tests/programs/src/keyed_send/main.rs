//! Keyed sender with one lost-reply repair and bounded wait.

use std::time::Duration;

use horsies::{
    Client, HorsiesError, KeyedSendError, Once, RepeatError, RepeatRefusal, Task, TaskWaitError,
};

use crate::keyed_send::app::{build_app, exit_with};
use crate::keyed_send::domain::{ReportFormat, ReportInput};
use crate::keyed_send::tasks::{GenerateReport, ReportError};

const DAY_SECS: u64 = 24 * 3_600;

pub async fn request_report(
    app: &Client,
    report_id: String,
    format: ReportFormat,
) -> Result<(), String> {
    let key = Once::new(format!("report-{report_id}"), Duration::from_secs(DAY_SECS));
    let call = GenerateReport::call(ReportInput { report_id, format });
    let run = match app.send_keyed(call, key).await {
        Ok(sent) => {
            if sent.replayed {
                println!("replayed existing report run {}", sent.run.id());
            } else {
                println!("sent report run {}", sent.run.id());
            }
            sent.run
        }
        Err(KeyedSendError::KeyConflict(conflict)) => {
            return Err(format!(
                "key conflict: key already names run {}",
                conflict.existing
            ));
        }
        Err(KeyedSendError::OutcomeUnknown(lost)) => match app.repeat(lost).await {
            Ok(repaired) => {
                if repaired.answer.replayed {
                    println!(
                        "replayed existing report run {} (after repair)",
                        repaired.answer.run.id()
                    );
                } else {
                    println!(
                        "sent report run {} (repaired, first_call_committed={})",
                        repaired.answer.run.id(),
                        repaired.first_call_committed,
                    );
                }
                repaired.answer.run
            }
            Err(RepeatError::Refused(RepeatRefusal::KeyConflict(conflict))) => {
                return Err(format!(
                    "key conflict after repair: key already names run {}",
                    conflict.existing
                ));
            }
            Err(RepeatError::Refused(RepeatRefusal::RunLimitFull(r))) => {
                return Err(format!("repair refused, limit {} full ({r})", r.limit));
            }
            Err(RepeatError::OutcomeUnknowable(r)) => {
                return Err(format!(
                    "send outcome unknowable (runs {:?}): {r}",
                    r.run_ids
                ));
            }
            Err(other) => return Err(format!("repair refused: {other}")),
        },
        Err(KeyedSendError::RunLimitFull(r)) => {
            return Err(format!("send refused, limit {} full ({r})", r.limit));
        }
        Err(
            other @ (KeyedSendError::InvalidCall(_)
            | KeyedSendError::DeployError(_)
            | KeyedSendError::TransientError(_)),
        ) => {
            return Err(format!("send refused: {other}"));
        }
    };

    match app.wait(&run, Duration::from_secs(30)).await {
        Ok(report) => {
            println!("report download URL: {}", report.download_url);
            Ok(())
        }
        Err(TaskWaitError::Failed(error)) => match error {
            ReportError::SourceUnavailable { ref source } => Err(format!(
                "report failed with error code {} (source: {source})",
                error.code()
            )),
        },
        Err(TaskWaitError::SystemFailure(failure)) => Err(format!(
            "report failed with system failure ({:?}): {}",
            failure.code, failure.detail
        )),
        Err(TaskWaitError::WaitTimedOut(timed_out)) => Err(format!(
            "wait timed out for run {} (state: {})",
            run.id(),
            timed_out.state
        )),
        Err(TaskWaitError::Cancelled(cancelled)) => {
            Err(format!("report run cancelled ({:?})", cancelled.cause))
        }
        Err(TaskWaitError::DeadlinePassed(deadline)) => {
            Err(format!("report run deadline passed ({:?})", deadline.cause))
        }
        Err(TaskWaitError::ValueErased(erased)) => Err(format!("report output erased: {erased}")),
        Err(TaskWaitError::Refused(refusal)) => Err(format!("wait refused: {refusal}")),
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
