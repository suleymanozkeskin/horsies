//! Graph process_batch: run-time fan-out over input files and fan-in to summarize.

use std::time::Duration;

use perennial::{
    AllOf, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, Retention, Task, outcomes_of,
};

use crate::graph_fanout::domain::{BatchInput, BatchSummary, ProcessFileInput};
use crate::graph_fanout::shared::{BATCH, SummarizeInput};
use crate::graph_fanout::tasks::{ProcessFile, Summarize};

pub struct ProcessBatch;

#[perennial::workflow]
impl Graph for ProcessBatch {
    const NAME: &'static str = "process_batch";
    const VERSION: u16 = 1;
    type Input = BatchInput;
    type Output = BatchSummary;

    fn spec() -> GraphSpec<Self> {
        let two_files = BatchInput {
            files: vec!["a.csv".to_string(), "b.csv".to_string()],
        };
        GraphSpec::new(Execution::Shared, Duration::from_secs(3_600), two_files)
            .check_input(BatchInput { files: Vec::new() })
            .queue(BATCH)
            .retention(Retention::days(14))
    }

    fn build(g: &mut GraphBuilder, input: BatchInput) -> GraphEnd<BatchSummary> {
        let file_nodes: Vec<_> = input
            .files
            .into_iter()
            .enumerate()
            .map(|(i, file_name)| {
                g.task(
                    format!("file_{i}"),
                    ProcessFile::node_call(ProcessFileInput { file_name }),
                )
            })
            .collect();
        let summarize_call = Summarize::node_call(SummarizeInput {
            outcomes: outcomes_of(&file_nodes),
        });
        let summary = if file_nodes.is_empty() {
            g.task("summarize", summarize_call)
        } else {
            let all_files_ended = AllOf::new().all_ended(&file_nodes);
            g.task_after("summarize", summarize_call, all_files_ended)
        };
        g.end(&summary, AllOf::new().completed(&summary))
    }
}
