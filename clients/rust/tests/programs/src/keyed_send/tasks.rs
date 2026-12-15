//! Queue, declared error and report generation task.

use std::time::Duration;

use horsies::{
    Attempt, Execution, HorsiesError, Queue, Retention, Retry, Task, TaskDefinitionSpec,
    PROCESS_LOSS_CODES,
};
use serde::{Deserialize, Serialize};

use crate::keyed_send::clients::REPORT_GENERATOR;
use crate::keyed_send::domain::{ReportInput, ReportOutput};

pub const REPORTS: Queue = Queue::new("reports", 1);

#[derive(Debug, Clone, HorsiesError, Serialize, Deserialize)]
pub enum ReportError {
    #[horsies(code = "SOURCE_UNAVAILABLE")]
    SourceUnavailable { source: String },
}

pub struct GenerateReport;

impl Task for GenerateReport {
    const NAME: &'static str = "generate_report";
    type Input = ReportInput;
    type Output = ReportOutput;
    type Error = ReportError;

    fn spec() -> TaskDefinitionSpec<Self> {
        // Initial try plus up to 3 retries on source unavailable and process loss.
        let retry = Retry::exponential(4, Duration::from_secs(1), Duration::from_secs(60), 20)
            .on_error(ReportError::SOURCE_UNAVAILABLE)
            .on_built_in(PROCESS_LOSS_CODES);
        let execution = Execution::shared_async(REPORTS, Duration::from_secs(2));
        let retention = Retention::days(14);
        TaskDefinitionSpec::new(execution, Duration::from_secs(60), retry, retention)
    }

    async fn run(attempt: Attempt, input: ReportInput) -> Result<ReportOutput, ReportError> {
        let outcome = REPORT_GENERATOR
            .generate(&input.report_id, input.format, attempt.operation_key())
            .await;
        if outcome.unavailable {
            return Err(ReportError::SourceUnavailable {
                source: outcome.source_name,
            });
        }
        Ok(ReportOutput {
            download_url: outcome.download_url,
        })
    }
}
