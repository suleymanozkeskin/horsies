use perennial::CommandApplied;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShipmentRouteInput {
    pub shipment_id: String,
    pub origin_country: String,
    pub destination_country: String,
    pub weight_grams: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CustomsClearanceInput {
    pub shipment_id: String,
    pub origin_country: String,
    pub destination_country: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CustomsClearance {
    pub declaration_id: String,
    pub tariff_code: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CarrierBookingInput {
    pub shipment_id: String,
    pub destination_country: String,
    pub weight_grams: u64,
    pub customs_declaration_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CarrierBooking {
    pub booking_id: String,
    pub carrier_code: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubDispatchInput {
    pub shipment_id: String,
    pub booking_id: String,
    pub declaration_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubDispatchReceipt {
    pub hub_code: String,
    pub waybill_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShipmentRouteOutput {
    pub shipment_id: String,
    pub declaration_id: String,
    pub booking_id: String,
    pub waybill_id: String,
}

#[derive(Debug, Clone)]
pub struct ReplayMismatchSummary {
    pub workflow_name: String,
    pub workflow_version: u16,
    pub first_difference: String,
    pub affected_total: u32,
    pub sample_run_ids: Vec<String>,
}

/// What the replay test of this build found against the open runs.
#[derive(Debug, Clone)]
pub enum ReplayVerdict {
    /// Every open run replays with no problem.
    Clean { tested: u32 },
    /// This build would quarantine open runs.
    FoundProblems {
        mismatches: Vec<ReplayMismatchSummary>,
    },
    /// No problem found, but some open runs were not tested.
    Incomplete {
        tested: u32,
        not_tested: u32,
        could_not_test: u32,
    },
}

#[derive(Debug, Clone)]
pub struct PreDeployCheckReport {
    pub safe_to_deploy: bool,
    pub dropped_version_problems: Vec<String>,
    pub other_live_problems: Vec<String>,
    pub replay: ReplayVerdict,
    pub registered_versions: Vec<u16>,
}

#[derive(Debug, Clone)]
pub enum PerRunUnblockStatus {
    Unblocked {
        applied: CommandApplied,
    },
    AlreadyEnded,
    SkippedNotCurrentQuarantine,
    Refused {
        code: String,
        detail: Option<String>,
    },
}

#[derive(Debug, Clone)]
pub struct BulkUnblockEntry {
    pub run_id_text: String,
    pub status: PerRunUnblockStatus,
}

#[derive(Debug, Clone)]
pub struct BulkUnblockReport {
    /// The database time before the fix was deployed: only runs quarantined before it were unblocked.
    pub cutoff_text: String,
    pub results: Vec<BulkUnblockEntry>,
}

#[derive(Debug, Clone)]
pub enum VersionMoveStatus {
    PendingNextWakeUp {
        target_version: u16,
    },
    Moved {
        active_version: u16,
    },
    RefusedByReplay {
        target_version: u16,
        diff_detail: String,
    },
}

#[derive(Debug, Clone)]
pub struct QuarantineSummary {
    pub run_id_text: String,
    pub workflow_version: u16,
    pub quarantine_id_text: Option<String>,
    pub reason_label: Option<String>,
    pub detail: Option<String>,
}

#[derive(Debug, Clone)]
pub struct LogisticsOpsError {
    pub code: String,
    pub retry_guidance: String,
    pub detail: Option<String>,
}
