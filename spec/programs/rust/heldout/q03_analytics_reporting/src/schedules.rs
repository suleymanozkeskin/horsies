use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use horsies::{
    Client, CommandApplied, CommandOutcome, Fire, FireRefusalCode, PageRequest, Reason, Schedule,
    ScheduleCreateOutcome, ScheduleOwner, SchedulePattern, ScheduleStateCode, Task,
};

use super::domain::{
    CompanyScheduleConfig, FireOutcomeView, ReportingOpsError, SalesReportInput, ScheduleAuditView,
};
use super::tasks::BuildSalesReport;
use super::zones::zone_name;

fn to_ops_error(reason: &impl Reason) -> ReportingOpsError {
    ReportingOpsError {
        code: reason.code().text().to_string(),
        retry_guidance: reason.retry().text().to_string(),
        detail: reason.detail().unwrap_or_default().to_string(),
    }
}

fn format_fire_refusal(code: FireRefusalCode) -> &'static str {
    match code {
        FireRefusalCode::IdRangeClosed => "ID_RANGE_CLOSED",
        FireRefusalCode::RunLimitFull => "RUN_LIMIT_FULL",
        FireRefusalCode::QueueNotServedForTaskMode => "QUEUE_NOT_SERVED_FOR_TASK_MODE",
        FireRefusalCode::ValueOverRegisteredLimit => "VALUE_OVER_REGISTERED_LIMIT",
        FireRefusalCode::FireTimeTakenByAnotherRun => "FIRE_TIME_TAKEN_BY_ANOTHER_RUN",
        FireRefusalCode::LimitKeyInvalid => "LIMIT_KEY_INVALID",
        FireRefusalCode::StoredInputUnreadable => "STORED_INPUT_UNREADABLE",
        FireRefusalCode::TargetIsNotAQueuedTask => "TARGET_IS_NOT_A_QUEUED_TASK",
    }
}

/// The report schedule of one company at `hour:minute`, as data owns it.
fn company_schedule(cfg: &CompanyScheduleConfig, hour: u8, minute: u8) -> Schedule {
    let input = SalesReportInput {
        company_id: cfg.company_id.clone(),
        timezone_name: zone_name(cfg.timezone).to_string(),
    };
    let pattern = SchedulePattern::daily(hour, minute);
    Schedule::new(
        cfg.schedule_name.clone(),
        BuildSalesReport::call(input),
        pattern,
        cfg.timezone,
        cfg.catch_up_days,
    )
}

/// What a company schedule create answered. The schedule exists after both.
#[derive(Debug, Clone)]
pub enum CompanyScheduleCreation {
    Created { first_fire_at: DateTime<Utc> },
    AlreadyExisted,
}

/// Registers a company's nightly sales report schedule as a data-owned schedule, so the team can move its time
/// (from 02:00 to 03:00) without a deploy. `catch_up_days >= 1` runs the missed report of a day once after downtime.
/// A schedule of this name is an outcome (`ScheduleAlreadyCreated` or `ScheduleNameTaken`), not a failure. The name is the key of the create, so
/// a create whose reply was lost is made again once.
pub async fn create_company_schedule(
    app: &Client,
    cfg: &CompanyScheduleConfig,
) -> Result<CompanyScheduleCreation, ReportingOpsError> {
    let reason = format!(
        "Create daily sales report for {} at {:02}:{:02} {}",
        cfg.company_id,
        cfg.hour,
        cfg.minute,
        zone_name(cfg.timezone)
    );
    let first = app
        .schedules()
        .create(company_schedule(cfg, cfg.hour, cfg.minute), &reason)
        .await;
    let outcome = match first {
        ScheduleCreateOutcome::MaybeScheduleCreated(_) => {
            app.schedules()
                .create(company_schedule(cfg, cfg.hour, cfg.minute), &reason)
                .await
        }
        other => other,
    };
    match outcome {
        ScheduleCreateOutcome::ScheduleCreated { first_fire_at, .. } => {
            Ok(CompanyScheduleCreation::Created { first_fire_at })
        }
        ScheduleCreateOutcome::ScheduleAlreadyCreated { .. }
        | ScheduleCreateOutcome::ScheduleNameTaken => Ok(CompanyScheduleCreation::AlreadyExisted),
        ScheduleCreateOutcome::ScheduleNotCreated(reason) => Err(to_ops_error(&reason)),
        ScheduleCreateOutcome::MaybeScheduleCreated(maybe) => Err(to_ops_error(&maybe.reason)),
    }
}

/// Moves an existing company schedule to a new daily time (02:00 -> 03:00). A change is a command: safe to make again
/// once when its reply was lost.
pub async fn move_schedule_time(
    app: &Client,
    cfg: &CompanyScheduleConfig,
    new_hour: u8,
    new_minute: u8,
    reason: &str,
) -> Result<CommandApplied, ReportingOpsError> {
    let first = app
        .schedules()
        .change(company_schedule(cfg, new_hour, new_minute), reason)
        .await;
    let outcome = match first {
        CommandOutcome::MaybeApplied(_) => {
            app.schedules()
                .change(company_schedule(cfg, new_hour, new_minute), reason)
                .await
        }
        other => other,
    };
    match outcome {
        CommandOutcome::Applied { applied_at } => Ok(CommandApplied::Applied { applied_at }),
        CommandOutcome::AlreadyInTargetState => Ok(CommandApplied::AlreadyInTargetState),
        CommandOutcome::NotApplied(reason) => Err(to_ops_error(&reason)),
        CommandOutcome::MaybeApplied(maybe) => Err(to_ops_error(&maybe.reason)),
    }
}

/// Previews the next UTC fire times of a proposed daily time before the change is applied.
pub fn preview_daily_slots(
    hour: u8,
    minute: u8,
    timezone: Tz,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    limit: u32,
) -> Result<Vec<DateTime<Utc>>, ReportingOpsError> {
    SchedulePattern::daily(hour, minute)
        .fire_times(timezone, start, end, limit)
        .map_err(|invalid| to_ops_error(&invalid))
}

/// Reads the current schedule state and its recent fire history (skipped and refused fire times too).
pub async fn read_schedule_audit(
    app: &Client,
    schedule_name: &str,
    page_size: u32,
) -> Result<ScheduleAuditView, ReportingOpsError> {
    let state = app
        .schedules()
        .state(schedule_name)
        .await
        .map_err(|reason| to_ops_error(&reason))?;
    let page = app
        .schedules()
        .fires(schedule_name, None, None, PageRequest::first(page_size))
        .await
        .map_err(|reason| to_ops_error(&reason))?;

    let recent_fires = page
        .items
        .into_iter()
        .map(|fire| match fire {
            Fire::Fired {
                fire_time,
                run_id: run,
                skipped_before,
            } => FireOutcomeView::Started {
                fire_time,
                run_id_text: run.to_string(),
                skipped_before,
            },
            Fire::Refused(refused) => FireOutcomeView::Refused {
                fire_time: refused.fire_time,
                reason_code: format_fire_refusal(refused.code).to_string(),
                skipped_before: refused.skipped_before,
            },
        })
        .collect();

    let is_paused = match state.state {
        ScheduleStateCode::Firing => false,
        ScheduleStateCode::Paused => true,
    };
    let owned_by_code = match state.owner {
        ScheduleOwner::Code => true,
        ScheduleOwner::Data => false,
    };

    Ok(ScheduleAuditView {
        schedule_name: schedule_name.to_string(),
        is_paused,
        owned_by_code,
        target_name: state.target,
        next_fire_at: state.next_fire_at,
        recent_fires,
    })
}
