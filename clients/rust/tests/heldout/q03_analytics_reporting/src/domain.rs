use chrono::{DateTime, NaiveDate, Utc};
use chrono_tz::Tz;
use serde::{Deserialize, Serialize};

use crate::zones::local_date;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SalesReportInput {
    pub company_id: String,
    pub timezone_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SalesReportOutput {
    pub company_id: String,
    pub report_day: NaiveDate,
    pub total_orders: u64,
    pub gross_revenue_cents: i64,
    pub storage_uri: String,
}

#[derive(Debug, Clone)]
pub struct CompanyScheduleConfig {
    pub schedule_name: String,
    pub company_id: String,
    pub timezone: Tz,
    pub hour: u8,
    pub minute: u8,
    pub catch_up_days: u32,
}

/// One entry of a schedule's fire history: the report run that a fire time started, or why it started none.
#[derive(Debug, Clone)]
pub enum FireOutcomeView {
    Started {
        fire_time: DateTime<Utc>,
        run_id_text: String,
        skipped_before: u32,
    },
    Refused {
        fire_time: DateTime<Utc>,
        reason_code: String,
        skipped_before: u32,
    },
}

#[derive(Debug, Clone)]
pub struct ScheduleAuditView {
    pub schedule_name: String,
    pub is_paused: bool,
    pub owned_by_code: bool,
    pub target_name: String,
    pub next_fire_at: Option<DateTime<Utc>>,
    pub recent_fires: Vec<FireOutcomeView>,
}

#[derive(Debug, Clone)]
pub struct ReportingOpsError {
    pub code: String,
    pub retry_guidance: String,
    pub detail: Option<String>,
}

/// Derives the sales report calendar day from the schedule's planned UTC fire time, converted into the company's
/// IANA time zone. Never reads the system clock.
pub fn report_day_from_slot(planned_fire_time: DateTime<Utc>, timezone: Tz) -> NaiveDate {
    local_date(planned_fire_time, timezone)
}
