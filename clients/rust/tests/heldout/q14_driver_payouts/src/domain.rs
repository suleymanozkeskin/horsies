use chrono::{DateTime, Datelike, Utc};
use chrono_tz::Tz;
use perennial::CommandApplied;
use serde::{Deserialize, Serialize};

use crate::zones::local_date;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WeeklyPayoutBatchInput {
    pub region: String,
    pub timezone_name: String,
}

/// The payout key of a driver and week names a run of another request (for example another amount).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DriverKeyConflictRecord {
    pub driver_id: String,
    pub week_id: String,
    pub existing_run_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WeeklyPayoutBatchOutput {
    pub week_id: String,
    pub sent_new: u32,
    pub replayed_existing: u32,
    pub conflicts: Vec<DriverKeyConflictRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DriverPayoutInput {
    pub driver_id: String,
    pub week_id: String,
    pub amount_cents: u64,
    pub currency: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DriverPayoutReceipt {
    pub driver_id: String,
    pub week_id: String,
    pub transfer_id: String,
}

#[derive(Debug, Clone)]
pub struct DriverWeeklyEarnings {
    pub driver_id: String,
    pub amount_cents: u64,
    pub currency: String,
}

/// A fire time in the schedule's history that made no run.
#[derive(Debug, Clone)]
pub struct RefusedScheduleSlot {
    pub fire_time: DateTime<Utc>,
    pub week_id: String,
    pub refusal_code: String,
    pub skipped_before: u32,
}

/// A backfill fire that Perennial refused and that the backfill skipped.
#[derive(Debug, Clone)]
pub struct RefusedBackfillSlot {
    pub fire_time: DateTime<Utc>,
    pub week_id: String,
    pub refusal_code: String,
    pub retry_guidance: String,
    pub detail: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuditResumeRule {
    /// Leave the weeks inside the finance audit pause skipped.
    KeepAuditWeeksSkipped,
    /// Fire every Monday 06:00 fire time inside the audit pause by hand.
    BackfillAuditWeeks,
}

#[derive(Debug, Clone)]
pub struct AuditResumeReport {
    pub resumed: CommandApplied,
    pub backfilled_slots: Vec<DateTime<Utc>>,
    pub already_taken_slots: Vec<DateTime<Utc>>,
    pub refused_slots: Vec<RefusedBackfillSlot>,
}

#[derive(Debug, Clone)]
pub struct PayoutOpsError {
    pub code: String,
    pub retry_guidance: String,
    pub detail: Option<String>,
}

/// The ISO week ("2026-W51") of a planned fire time in the payout time zone.
pub fn iso_week_from_slot(planned_utc: DateTime<Utc>, timezone: Tz) -> String {
    let iso = local_date(planned_utc, timezone).iso_week();
    format!("{:04}-W{:02}", iso.year(), iso.week())
}

pub fn driver_payout_key(driver_id: &str, week_id: &str) -> String {
    format!("driver-payout:{driver_id}:{week_id}")
}
