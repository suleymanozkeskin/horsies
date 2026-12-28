use perennial::CommandApplied;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TelemetryPingInput {
    pub device_id: String,
    pub firmware_version: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TelemetryPingOutput {
    pub device_id: String,
    pub acknowledged: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FirmwareSignInput {
    pub release_id: String,
    pub image_sha256: String,
    pub hardware_model: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FirmwareSignOutput {
    pub release_id: String,
    pub signature_hex: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeltaCompressInput {
    pub release_id: String,
    pub from_version: String,
    pub to_version: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeltaCompressOutput {
    pub release_id: String,
    pub delta_uri: String,
    pub compressed_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrashCauseCategory {
    Completed,
    DeclaredTaskError,
    NativeTaskCrashedOwnProcess,
    CollateralSharedProcessLoss,
    WorkerOrHostLost,
    TimeoutOrBlockedLoop,
    OtherBuiltInFailure,
    /// The run was cancelled while this attempt ran (an operator, a workflow end, an end window).
    Cancelled,
    StillRunning,
    /// The worker drained and gave the attempt back after its body began. The attempt is not ended: a worker claims it
    /// again, so it is no crash.
    ReleasedAtDrain,
}

#[derive(Debug, Clone)]
pub struct AttemptCrashEntry {
    pub attempt_number: u32,
    pub worker_id: String,
    pub category: CrashCauseCategory,
    pub detail: String,
    pub ended_by_recovery: bool,
}

#[derive(Debug, Clone)]
pub struct WorkerDrainStatus {
    pub worker_id: String,
    pub drain_applied: CommandApplied,
    pub observed_state: String,
    pub seats_busy: u32,
    pub seats_total: u32,
}

#[derive(Debug, Clone)]
pub struct HealthCheckSummary {
    pub name: String,
    pub passing: bool,
    pub detail: String,
}

#[derive(Debug, Clone)]
pub struct FleetHealthSnapshot {
    pub live_workers: u32,
    pub draining_workers: u32,
    pub stopped_workers: u32,
    pub dead_workers: u32,
    pub checks: Vec<HealthCheckSummary>,
    pub mode_disagreements: Vec<String>,
    pub other_live_problems: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct FleetOpsError {
    pub code: String,
    pub retry_guidance: String,
    pub detail: Option<String>,
}
