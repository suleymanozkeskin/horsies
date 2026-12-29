use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Execution, PROCESS_LOSS_CODES, PerennialError, Queue, Retention, Retry,
    StopCause, StopRequestAnswer, Task, TaskSpec,
};
use serde::{Deserialize, Serialize};

use super::clients::{CrmExportClient, CrmStorageError};
use super::domain::{ExportReceipt, ExportRequest};

pub const EXPORT_QUEUE: Queue = Queue::new("crm.exports", 60);

#[derive(Debug, Clone, Serialize, Deserialize, PerennialError)]
pub enum ExportError {
    #[perennial(code = "STORAGE_UNAVAILABLE")]
    StorageUnavailable { message: String },
    #[perennial(code = "IO_FAILURE")]
    IoFailure { message: String },
    #[perennial(code = "STOPPED_AFTER_CLEANUP")]
    StoppedAfterCleanup { cause: String },
}

fn map_storage_error(error: CrmStorageError) -> ExportError {
    match error {
        CrmStorageError::DatabaseUnavailable(message) => {
            ExportError::StorageUnavailable { message }
        }
        CrmStorageError::IoFailure(message) => ExportError::IoFailure { message },
    }
}

fn stop_cause_label(cause: StopCause) -> &'static str {
    match cause {
        StopCause::TaskRunCancel => "task_run_cancel",
        StopCause::TaskRunCancelByRun => "task_run_cancel_by_run",
        StopCause::WorkflowRunEnding => "workflow_run_ending",
        StopCause::StoppedByWorkflowCode => "stopped_by_workflow_code",
        StopCause::TimeoutPassed => "timeout_passed",
        StopCause::WakeUpTimeLimit => "wake_up_time_limit",
        StopCause::WorkerDraining => "worker_draining",
        StopCause::ClaimLost => "claim_lost",
    }
}

pub struct ExportCrmData;

#[perennial::task]
impl Task for ExportCrmData {
    const NAME: &'static str = "crm.export_data";
    type Input = ExportRequest;
    type Output = ExportReceipt;
    type Error = ExportError;

    fn spec() -> TaskSpec<Self> {
        let retry = Retry::exponential(3, Duration::from_secs(10), Duration::from_secs(120))
            .jitter_pct(20)
            .on(ExportError::STORAGE_UNAVAILABLE)
            .on_built_in(PROCESS_LOSS_CODES);
        // After a stop request the body has 30 s to reach its next page boundary and remove the temp file.
        TaskSpec::new(Execution::Shared, Duration::from_secs(1800))
            .queue(EXPORT_QUEUE)
            .retry(retry)
            .retention(Retention::days(30))
            .cancel_grace(Duration::from_secs(30))
    }

    async fn run(
        attempt: Attempt,
        input: Self::Input,
    ) -> Result<Self::Output, AttemptStop<Self::Error>> {
        let client = CrmExportClient::connect();
        let op_key = attempt.operation_key();
        let mut handle = client
            .create_temp_file(&input.account_id, op_key)
            .await
            .map_err(map_storage_error)?;

        for page in 0..input.max_pages {
            if let StopRequestAnswer::StopRequested(stop) = attempt.stop_request() {
                client.remove_temp_file(&handle.temp_path).await;
                return Err(ExportError::StoppedAfterCleanup {
                    cause: stop_cause_label(stop.cause).to_string(),
                }
                .into());
            }
            if let Err(error) = client
                .export_page(&mut handle, &input.table_name, page)
                .await
            {
                client.remove_temp_file(&handle.temp_path).await;
                return Err(map_storage_error(error).into());
            }
        }

        if let StopRequestAnswer::StopRequested(stop) = attempt.stop_request() {
            client.remove_temp_file(&handle.temp_path).await;
            return Err(ExportError::StoppedAfterCleanup {
                cause: stop_cause_label(stop.cause).to_string(),
            }
            .into());
        }

        let published = client
            .publish_export(&input.account_id, &handle, op_key)
            .await;
        client.remove_temp_file(&handle.temp_path).await;
        published.map_err(|error| map_storage_error(error).into())
    }
}
