//! Shared horsies declarations of graph fan-out: queue, declared error and fan-in input.

use horsies::{HorsiesError, NodeOutcome, Queue};
use serde::{Deserialize, Serialize};

use crate::graph_fanout::domain::FileProcessed;

pub const BATCH: Queue = Queue::new("batch", 1);

#[derive(Debug, Clone, HorsiesError, Serialize, Deserialize)]
pub enum FileError {
    #[horsies(code = "FILE_CORRUPT")]
    FileCorrupt { file_name: String, reason: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SummarizeInput {
    pub outcomes: Vec<NodeOutcome<FileProcessed, FileError>>,
}
