//! Graph process_batch: run-time fan-out over input files and fan-in to summarize.

use std::time::Duration;

use horsies::{
    outcomes_of, AllOf, Execution, Graph, GraphBuilder, GraphDefinitionSpec, GraphEnd, Retention,
    Task,
};

use crate::graph_fanout::domain::{BatchInput, BatchSummary, ProcessFileInput};
use crate::graph_fanout::shared::{SummarizeInput, BATCH};
use crate::graph_fanout::tasks::{ProcessFile, Summarize};

pub struct ProcessBatch;

impl Graph for ProcessBatch {
    const NAME: &'static str = "process_batch";
    const VERSION: u16 = 1;
    type Input = BatchInput;
    type Output = BatchSummary;

    fn spec() -> GraphDefinitionSpec<Self> {
        let check_inputs = (
            BatchInput {
                files: vec!["a.csv".to_string(), "b.csv".to_string()],
            },
            vec![BatchInput { files: Vec::new() }],
        );
        let execution = Execution::shared_async(BATCH, Duration::from_secs(1));
        let retention = Retention::days(14);
        GraphDefinitionSpec::new(
            execution,
            Some(Duration::from_secs(3_600)),
            retention,
            check_inputs,
        )
    }

    fn build(g: &mut GraphBuilder, input: BatchInput) -> GraphEnd<BatchSummary> {
        let file_nodes: Vec<_> = input
            .files
            .into_iter()
            .enumerate()
            .map(|(i, file_name)| {
                g.task(
                    format!("file_{i}"),
                    ProcessFile::call(ProcessFileInput { file_name }),
                )
            })
            .collect();
        let summarize_call = Summarize::call(SummarizeInput {
            outcomes: outcomes_of(&file_nodes),
        });
        let summary = if file_nodes.is_empty() {
            g.task("summarize", summarize_call)
        } else {
            let all_files_ended = AllOf::new().all_ended(&file_nodes);
            g.task_after("summarize", summarize_call, all_files_ended)
        };
        let end_join = AllOf::new().completed(&summary);
        g.end(&summary, end_join)
    }
}
