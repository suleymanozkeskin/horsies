//! Outside file processor client. Declared, not implemented. No Perennial name.

#[derive(Debug, Clone)]
pub struct FileReadOutcome {
    pub byte_count: u64,
    pub corrupt: bool,
    pub reason: String,
}

pub struct FileProcessorClient;

impl FileProcessorClient {
    pub async fn process(&self, file_name: &str) -> FileReadOutcome {
        let _ = file_name;
        todo!("outside client")
    }
}

pub static FILE_PROCESSOR: FileProcessorClient = FileProcessorClient;
