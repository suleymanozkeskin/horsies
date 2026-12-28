//! Shared Perennial declarations of graph fan-out: queue, declared error and fan-in input.

use perennial::{NodeOutcomeValue, PerennialError, Queue};
use serde::{Deserialize, Serialize};

use crate::graph_fanout::domain::FileProcessed;

pub const BATCH: Queue = Queue::new("batch", 1);

#[derive(Debug, Clone, PerennialError, Serialize, Deserialize)]
pub enum FileError {
    #[perennial(code = "FILE_CORRUPT")]
    FileCorrupt { file_name: String, reason: String },
}

/// The fan-in input: the outcome of every file node. The builder puts stand-ins here; Perennial puts the real outcomes
/// here before the summarize node runs.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SummarizeInput {
    pub outcomes: Vec<NodeOutcomeValue<FileProcessed, FileError>>,
}
