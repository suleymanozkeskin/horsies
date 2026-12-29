//! Outside file processor client. The test double answers from its argument alone: a file name that contains `bad` is corrupt;
//! every other file has 128 bytes. No Perennial name.

#[derive(Debug, Clone)]
pub struct FileReadOutcome {
    pub byte_count: u64,
    pub corrupt: bool,
    pub reason: String,
}

pub struct FileProcessorClient;

impl FileProcessorClient {
    pub async fn process(&self, file_name: &str) -> FileReadOutcome {
        if file_name.contains("bad") {
            return FileReadOutcome {
                byte_count: 0,
                corrupt: true,
                reason: "checksum mismatch".to_string(),
            };
        }
        FileReadOutcome {
            byte_count: 128,
            corrupt: false,
            reason: String::new(),
        }
    }
}

pub static FILE_PROCESSOR: FileProcessorClient = FileProcessorClient;
