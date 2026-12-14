//! Tasks for the process_batch graph nodes.

use std::convert::Infallible;
use std::time::Duration;

use horsies::{
    Attempt, Execution, NodeOutcome, Retention, Retry, Task, TaskDefinitionSpec, PROCESS_LOSS_CODES,
};

use crate::graph_fanout::clients::FILE_PROCESSOR;
use crate::graph_fanout::domain::{BatchSummary, FileProcessed, ProcessFileInput};
use crate::graph_fanout::shared::{FileError, SummarizeInput, BATCH};

pub struct ProcessFile;

impl Task for ProcessFile {
    const NAME: &'static str = "process_file";
    type Input = ProcessFileInput;
    type Output = FileProcessed;
    type Error = FileError;

    fn spec() -> TaskDefinitionSpec<Self> {
        let retry = Retry::fixed(2, Duration::from_secs(5)).on_built_in(PROCESS_LOSS_CODES);
        let execution = Execution::shared_async(BATCH, Duration::from_secs(2));
        let retention = Retention::days(14);
        TaskDefinitionSpec::new(execution, Duration::from_secs(30), retry, retention)
    }

    async fn run(_attempt: Attempt, input: ProcessFileInput) -> Result<FileProcessed, FileError> {
        let outcome = FILE_PROCESSOR.process(&input.file_name).await;
        if outcome.corrupt {
            return Err(FileError::FileCorrupt {
                file_name: input.file_name,
                reason: outcome.reason,
            });
        }
        Ok(FileProcessed {
            byte_count: outcome.byte_count,
        })
    }
}

pub struct Summarize;

impl Task for Summarize {
    const NAME: &'static str = "summarize";
    type Input = SummarizeInput;
    type Output = BatchSummary;
    type Error = Infallible;

    fn spec() -> TaskDefinitionSpec<Self> {
        let retry = Retry::fixed(2, Duration::from_secs(5)).on_built_in(PROCESS_LOSS_CODES);
        let execution = Execution::shared_async(BATCH, Duration::from_secs(1));
        let retention = Retention::days(14);
        TaskDefinitionSpec::new(execution, Duration::from_secs(30), retry, retention)
    }

    async fn run(_attempt: Attempt, input: SummarizeInput) -> Result<BatchSummary, Infallible> {
        let mut good_files = 0;
        let mut corrupt_files = 0;
        let mut unfinished_files = 0;
        let mut total_bytes = 0;
        for outcome in input.outcomes {
            match outcome {
                NodeOutcome::Completed(file) => {
                    good_files += 1;
                    total_bytes += file.byte_count;
                }
                NodeOutcome::Failed(FileError::FileCorrupt { .. }) => {
                    corrupt_files += 1;
                }
                NodeOutcome::SystemFailure(_)
                | NodeOutcome::Cancelled(_)
                | NodeOutcome::DeadlinePassed(_)
                | NodeOutcome::NodeSkipped(_) => {
                    unfinished_files += 1;
                }
            }
        }
        Ok(BatchSummary {
            good_files,
            corrupt_files,
            unfinished_files,
            total_bytes,
        })
    }
}
