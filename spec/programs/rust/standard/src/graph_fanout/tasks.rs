//! Tasks for the process_batch graph nodes.

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Execution, NoError, NodeOutcome, PROCESS_LOSS_CODES, Retention, Retry,
    Task, TaskSpec,
};

use crate::graph_fanout::clients::FILE_PROCESSOR;
use crate::graph_fanout::domain::{BatchSummary, FileProcessed, ProcessFileInput};
use crate::graph_fanout::shared::{BATCH, FileError, SummarizeInput};

pub struct ProcessFile;

#[perennial::task]
impl Task for ProcessFile {
    const NAME: &'static str = "process_file";
    type Input = ProcessFileInput;
    type Output = FileProcessed;
    type Error = FileError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(BATCH)
            .retry(Retry::fixed(2, Duration::from_secs(5)).on_built_in(PROCESS_LOSS_CODES))
            .retention(Retention::days(14))
            .cancel_grace(Duration::from_secs(2))
    }

    async fn run(
        _attempt: Attempt,
        input: ProcessFileInput,
    ) -> Result<FileProcessed, AttemptStop<FileError>> {
        let outcome = FILE_PROCESSOR.process(&input.file_name).await;
        if outcome.corrupt {
            return Err(AttemptStop::Failed(FileError::FileCorrupt {
                file_name: input.file_name,
                reason: outcome.reason,
            }));
        }
        Ok(FileProcessed {
            byte_count: outcome.byte_count,
        })
    }
}

pub struct Summarize;

#[perennial::task]
impl Task for Summarize {
    const NAME: &'static str = "summarize";
    type Input = SummarizeInput;
    type Output = BatchSummary;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(BATCH)
            .retry(Retry::fixed(2, Duration::from_secs(5)).on_built_in(PROCESS_LOSS_CODES))
            .retention(Retention::days(14))
    }

    async fn run(
        _attempt: Attempt,
        input: SummarizeInput,
    ) -> Result<BatchSummary, AttemptStop<NoError>> {
        let mut good_files = 0;
        let mut corrupt_files = 0;
        let mut unfinished_files = 0;
        let mut total_bytes = 0;
        for outcome in input.outcomes {
            // A skipped node is NotCompleted with NodeSkipped. The summary waits for every node to end, so
            // NodeNotEnded does not happen here; it counts as unfinished.
            match outcome.into_inner() {
                NodeOutcome::Completed(file) => {
                    good_files += 1;
                    total_bytes += file.byte_count;
                }
                NodeOutcome::Failed(FileError::FileCorrupt { .. }) => corrupt_files += 1,
                NodeOutcome::NotCompleted(_) | NodeOutcome::NodeNotEnded(_) => {
                    unfinished_files += 1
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
