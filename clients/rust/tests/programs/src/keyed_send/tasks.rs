//! Queue, declared error and report generation task.

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Execution, PROCESS_LOSS_CODES, PerennialError, Queue, Retention, Retry,
    Task, TaskSpec,
};
use serde::{Deserialize, Serialize};

use crate::keyed_send::clients::REPORT_GENERATOR;
use crate::keyed_send::domain::{ReportInput, ReportOutput};

pub const REPORTS: Queue = Queue::new("reports", 1);

#[derive(Debug, Clone, PerennialError, Serialize, Deserialize)]
pub enum ReportError {
    #[perennial(code = "SOURCE_UNAVAILABLE")]
    SourceUnavailable { source: String },
}

pub struct GenerateReport;

#[perennial::task]
impl Task for GenerateReport {
    const NAME: &'static str = "generate_report";
    type Input = ReportInput;
    type Output = ReportOutput;
    type Error = ReportError;

    fn spec() -> TaskSpec<Self> {
        // The first try and up to 3 retries on an unavailable source and on a process loss.
        let retry = Retry::exponential(4, Duration::from_secs(1), Duration::from_secs(60))
            .jitter_pct(20)
            .on(ReportError::SOURCE_UNAVAILABLE)
            .on_built_in(PROCESS_LOSS_CODES);
        TaskSpec::new(Execution::Shared, Duration::from_secs(60))
            .queue(REPORTS)
            .retry(retry)
            .retention(Retention::days(14))
            .cancel_grace(Duration::from_secs(2))
    }

    async fn run(
        attempt: Attempt,
        input: ReportInput,
    ) -> Result<ReportOutput, AttemptStop<ReportError>> {
        let outcome = REPORT_GENERATOR
            .generate(&input.report_id, input.format, attempt.operation_key())
            .await;
        if outcome.unavailable {
            return Err(AttemptStop::Failed(ReportError::SourceUnavailable {
                source: outcome.source_name,
            }));
        }
        Ok(ReportOutput {
            download_url: outcome.download_url,
        })
    }
}
