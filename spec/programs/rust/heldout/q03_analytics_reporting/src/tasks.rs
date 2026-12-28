use std::time::Duration;

use chrono::{DateTime, Utc};
use perennial::{
    Attempt, AttemptStop, Execution, Origin, PROCESS_LOSS_CODES, PerennialError, Queue, Retention,
    Retry, Task, TaskSpec,
};
use serde::{Deserialize, Serialize};

use super::clients::{AnalyticsWarehouse, WarehouseError};
use super::domain::{SalesReportInput, SalesReportOutput, report_day_from_slot};
use super::zones::parse_zone;

pub const REPORTING_QUEUE: Queue = Queue::new("analytics.reporting", 50);

#[derive(Debug, Clone, Serialize, Deserialize, PerennialError)]
pub enum SalesReportError {
    #[perennial(code = "INVALID_TIMEZONE")]
    InvalidTimezone { timezone_name: String },
    #[perennial(code = "MISSING_SCHEDULE_SLOT")]
    MissingScheduleSlot { detail: String },
    #[perennial(code = "COMPANY_NOT_FOUND")]
    CompanyNotFound { company_id: String },
    #[perennial(code = "WAREHOUSE_UNAVAILABLE")]
    WarehouseUnavailable { message: String },
}

/// The planned fire time of the schedule fire that made this run, directly or at the root of its lineage (a rerun
/// of a scheduled run keeps its day).
fn planned_slot_from_origin(origin: &Origin, root_origin: &Origin) -> Option<DateTime<Utc>> {
    match origin {
        Origin::ScheduledFire { fire_time, .. } => Some(*fire_time),
        Origin::RerunOf { .. }
        | Origin::SentByCaller
        | Origin::SentByRun { .. }
        | Origin::EndHookOf { .. } => match root_origin {
            Origin::ScheduledFire { fire_time, .. } => Some(*fire_time),
            Origin::SentByCaller
            | Origin::SentByRun { .. }
            | Origin::RerunOf { .. }
            | Origin::EndHookOf { .. } => None,
        },
    }
}

fn from_warehouse(error: WarehouseError) -> SalesReportError {
    match error {
        WarehouseError::Unavailable(message) => SalesReportError::WarehouseUnavailable { message },
        WarehouseError::CompanyNotFound(company_id) => {
            SalesReportError::CompanyNotFound { company_id }
        }
    }
}

pub struct BuildSalesReport;

#[perennial::task]
impl Task for BuildSalesReport {
    const NAME: &'static str = "analytics.build_sales_report";
    type Input = SalesReportInput;
    type Output = SalesReportOutput;
    type Error = SalesReportError;

    fn spec() -> TaskSpec<Self> {
        let retry = Retry::exponential(5, Duration::from_secs(15), Duration::from_secs(300))
            .jitter_pct(20)
            .on(SalesReportError::WAREHOUSE_UNAVAILABLE)
            .on_built_in(PROCESS_LOSS_CODES);
        TaskSpec::new(Execution::Shared, Duration::from_secs(600))
            .queue(REPORTING_QUEUE)
            .retry(retry)
            .retention(Retention::days(90))
            .cancel_grace(Duration::from_secs(30))
    }

    async fn run(
        attempt: Attempt,
        input: Self::Input,
    ) -> Result<Self::Output, AttemptStop<Self::Error>> {
        let timezone =
            parse_zone(&input.timezone_name).ok_or_else(|| SalesReportError::InvalidTimezone {
                timezone_name: input.timezone_name.clone(),
            })?;
        let planned_time = planned_slot_from_origin(attempt.origin(), attempt.root_origin())
            .ok_or_else(|| SalesReportError::MissingScheduleSlot {
                detail: "BuildSalesReport requires a scheduled fire slot".to_string(),
            })?;
        let report_day = report_day_from_slot(planned_time, timezone);
        let warehouse = AnalyticsWarehouse::connect();
        let totals = warehouse
            .query_daily_sales(&input.company_id, report_day)
            .await
            .map_err(from_warehouse)?;
        // The operation key is the same in every attempt, so a retry never publishes two reports.
        let report = warehouse
            .publish_report(
                &input.company_id,
                report_day,
                &totals,
                attempt.operation_key(),
            )
            .await
            .map_err(from_warehouse)?;
        Ok(report)
    }
}
