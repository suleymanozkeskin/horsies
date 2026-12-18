//! Shared horsies declarations of graph fan-out: queue, declared error and fan-in input.

use horsies::{HorsiesError, NodeOutcomeValue, Queue};
use serde::{Deserialize, Serialize};

use crate::graph_fanout::domain::FileProcessed;

pub const BATCH: Queue = Queue::new("batch", 1);

#[derive(Debug, Clone, HorsiesError, Serialize, Deserialize)]
pub enum FileError {
    #[horsies(code = "FILE_CORRUPT")]
    FileCorrupt { file_name: String, reason: String },
}

/// The fan-in input: the outcome of every file node. The builder puts stand-ins here; horsies puts the real outcomes
/// here before the summarize node runs.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SummarizeInput {
    pub outcomes: Vec<NodeOutcomeValue<FileProcessed, FileError>>,
}
