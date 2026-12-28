use chrono::{DateTime, Utc};
use perennial::CommandApplied;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExportRequest {
    pub account_id: String,
    pub requested_by: String,
    pub table_name: String,
    pub max_pages: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExportReceipt {
    pub account_id: String,
    pub rows_written: u64,
    pub artifact_uri: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExportLifecycle {
    Waiting,
    Running,
    /// A stop was sent, and the worker has not finished its cleanup yet. Never shown as "Stopped".
    StoppingInProgress,
    Stopped,
    Completed,
    Failed,
    Expired,
}

#[derive(Debug, Clone)]
pub struct ActiveExportItem {
    pub run_id_text: String,
    pub lifecycle: ExportLifecycle,
    pub sent_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct ExportStatusView {
    pub run_id_text: String,
    pub lifecycle: ExportLifecycle,
    /// The queue of the export run (`None` only for a step task run, which has no queue).
    pub queue: Option<String>,
    pub sent_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub enum StopExportResult {
    /// The cancel is recorded (or was in progress already). A waiting export never starts; a running export stays
    /// `StoppingInProgress` until its body exits.
    StopRecorded { applied: CommandApplied },
    /// The export had reached one clear end (for example it finished in the same second).
    AlreadyFinished {
        final_status: ExportLifecycle,
        ended_at: DateTime<Utc>,
    },
}

#[derive(Debug, Clone)]
pub struct ExportOpsError {
    pub code: String,
    pub retry_guidance: String,
    pub detail: Option<String>,
}
