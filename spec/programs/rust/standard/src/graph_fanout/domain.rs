//! Plain domain records of graph fan-out and fan-in. No Perennial name.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchInput {
    pub files: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProcessFileInput {
    pub file_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileProcessed {
    pub byte_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchSummary {
    pub good_files: u32,
    pub corrupt_files: u32,
    pub unfinished_files: u32,
    pub total_bytes: u64,
}
