//! The suspect list that a row of `perennial_child_process_incidents` stores: the
//! worker writes it, and the event feed reads it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Grouped suspects serialized into `perennial_child_process_incidents.suspects`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IncidentSuspectGroup {
    pub task_name_id: i32,
    pub task_name: String,
    pub count: u32,
    pub already_suspects: u32,
    pub task_run_ids: Vec<Uuid>,
    pub omitted_ids: u32,
}

/// Grouped wake-up suspects serialized into `perennial_child_process_incidents.suspects`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeUpIncidentSuspectGroup {
    pub workflow_version_id: i32,
    pub workflow_name: String,
    pub count: u32,
    pub already_suspects: u32,
    pub workflow_run_ids: Vec<Uuid>,
    pub omitted_ids: u32,
}

/// Complete suspect payload stored in `perennial_child_process_incidents.suspects`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IncidentSuspectsPayload {
    pub groups: Vec<IncidentSuspectGroup>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workflow_groups: Vec<WakeUpIncidentSuspectGroup>,
}
