use chrono::{DateTime, Utc};
use perennial::{
    Client, CommandApplied, CommandOutcome, Fire, FireRefusalCode, PageRequest, Reason,
    ScheduleFireOutcome, sets::ScheduleFireReason,
};

use super::domain::{
    AuditResumeReport, AuditResumeRule, PayoutOpsError, RefusedBackfillSlot, RefusedScheduleSlot,
    iso_week_from_slot,
};
use super::schedules::{PAYOUT_TIMEZONE, WEEKLY_PAYOUT_SCHEDULE_NAME, weekly_payout_pattern};

/// The most Mondays that one backfill fires (one year).
pub const MAX_BACKFILL_WEEKS: u32 = 52;
const FIRES_PAGE_SIZE: u32 = 100;

/// What the backfill fire of one fire time gave.
enum BackfillSlot {
    Backfilled(DateTime<Utc>),
    AlreadyTaken(DateTime<Utc>),
    Refused(RefusedBackfillSlot),
}

fn to_ops_error(reason: &impl Reason) -> PayoutOpsError {
    PayoutOpsError {
        code: reason.code().text().to_string(),
        retry_guidance: reason.retry().text().to_string(),
        detail: reason.detail().unwrap_or_default().to_string(),
    }
}

fn fire_refusal_label(code: FireRefusalCode) -> &'static str {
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

fn command_result<N: Reason>(outcome: CommandOutcome<N>) -> Result<CommandApplied, PayoutOpsError> {
    match outcome {
        CommandOutcome::Applied { applied_at } => Ok(CommandApplied::Applied { applied_at }),
        CommandOutcome::AlreadyInTargetState => Ok(CommandApplied::AlreadyInTargetState),
        CommandOutcome::NotApplied(reason) => Err(to_ops_error(&reason)),
        CommandOutcome::MaybeApplied(maybe) => Err(to_ops_error(&maybe.reason)),
    }
}

/// Lists every refused fire time of the payout schedule, so an operator sees which week was refused and why (for
/// example `FIRE_TIME_TAKEN_BY_ANOTHER_RUN` when a payout for that fire time existed already).
pub async fn list_refused_payout_weeks(
    app: &Client,
) -> Result<Vec<RefusedScheduleSlot>, PayoutOpsError> {
    let mut refused = Vec::new();
    let mut page_request = PageRequest::first(FIRES_PAGE_SIZE);
    loop {
        let page = app
            .schedules()
            .fires(WEEKLY_PAYOUT_SCHEDULE_NAME, None, None, page_request)
            .await
            .map_err(|reason| to_ops_error(&reason))?;
        for fire in page.items {
            match fire {
                Fire::Fired { .. } => {}
                Fire::Refused(slot) => refused.push(RefusedScheduleSlot {
                    fire_time: slot.fire_time,
                    week_id: iso_week_from_slot(slot.fire_time, PAYOUT_TIMEZONE),
                    refusal_code: fire_refusal_label(slot.code).to_string(),
                    skipped_before: slot.skipped_before,
                }),
            }
        }
        match page.next_page {
            Some(cursor) => page_request = PageRequest::after(cursor, FIRES_PAGE_SIZE),
            None => break,
        }
    }
    Ok(refused)
}

/// Finance pauses the weekly payout schedule for an audit. A pause is a command: safe to make again once when its
/// reply was lost.
pub async fn pause_payouts_for_audit(
    app: &Client,
    audit_ticket: &str,
) -> Result<CommandApplied, PayoutOpsError> {
    let reason = format!("Finance audit pause ({audit_ticket})");
    let first = app
        .schedules()
        .pause(WEEKLY_PAYOUT_SCHEDULE_NAME, &reason)
        .await;
    let outcome = match first {
        CommandOutcome::MaybeApplied(_) => {
            app.schedules()
                .pause(WEEKLY_PAYOUT_SCHEDULE_NAME, &reason)
                .await
        }
        other => other,
    };
    command_result(outcome)
}

/// Fires one fire time of the audit window by hand. The schedule name and the fire time make the same call again
/// safe, so a fire whose reply was lost is made again once. A full run limit skips the week; every other refusal
/// stops the backfill.
async fn backfill_one_slot(
    app: &Client,
    slot: DateTime<Utc>,
    reason: &str,
) -> Result<BackfillSlot, PayoutOpsError> {
    let first = app
        .schedules()
        .fire(WEEKLY_PAYOUT_SCHEDULE_NAME, slot, reason)
        .await;
    let outcome = match first {
        ScheduleFireOutcome::MaybeFired(_) => {
            app.schedules()
                .fire(WEEKLY_PAYOUT_SCHEDULE_NAME, slot, reason)
                .await
        }
        other => other,
    };
    match outcome {
        ScheduleFireOutcome::Fired { fire_time, .. } => Ok(BackfillSlot::Backfilled(fire_time)),
        ScheduleFireOutcome::AlreadyFired { fire_time, .. } => {
            Ok(BackfillSlot::AlreadyTaken(fire_time))
        }
        ScheduleFireOutcome::NotFired(ScheduleFireReason::FireTimeTakenByAnotherRun(_)) => {
            Ok(BackfillSlot::AlreadyTaken(slot))
        }
        ScheduleFireOutcome::NotFired(ScheduleFireReason::RunLimitFull(full)) => {
            Ok(BackfillSlot::Refused(RefusedBackfillSlot {
                fire_time: slot,
                week_id: iso_week_from_slot(slot, PAYOUT_TIMEZONE),
                refusal_code: full.code().text().to_string(),
                retry_guidance: full.retry().text().to_string(),
                detail: full.detail().unwrap_or_default().to_string(),
            }))
        }
        ScheduleFireOutcome::NotFired(other) => Err(to_ops_error(&other)),
        ScheduleFireOutcome::MaybeFired(maybe) => Err(to_ops_error(&maybe.reason)),
    }
}

/// Finance resumes the weekly payout schedule after an audit, with an explicit rule for the weeks inside the pause
/// window (`paused_at` to `resumed_at`).
pub async fn resume_payouts_after_audit(
    app: &Client,
    paused_at: DateTime<Utc>,
    resumed_at: DateTime<Utc>,
    rule: AuditResumeRule,
    audit_ticket: &str,
) -> Result<AuditResumeReport, PayoutOpsError> {
    let reason = format!("Finance audit completed ({audit_ticket})");
    let first = app
        .schedules()
        .resume(WEEKLY_PAYOUT_SCHEDULE_NAME, &reason)
        .await;
    let outcome = match first {
        CommandOutcome::MaybeApplied(_) => {
            app.schedules()
                .resume(WEEKLY_PAYOUT_SCHEDULE_NAME, &reason)
                .await
        }
        other => other,
    };
    let mut report = AuditResumeReport {
        resumed: command_result(outcome)?,
        backfilled_slots: Vec::new(),
        already_taken_slots: Vec::new(),
        refused_slots: Vec::new(),
    };

    match rule {
        AuditResumeRule::KeepAuditWeeksSkipped => {}
        AuditResumeRule::BackfillAuditWeeks => {
            let missed_slots = weekly_payout_pattern()
                .fire_times(PAYOUT_TIMEZONE, paused_at, resumed_at, MAX_BACKFILL_WEEKS)
                .map_err(|invalid| to_ops_error(&invalid))?;
            let backfill_reason = format!("Backfill audit-window payout ({audit_ticket})");
            for slot in missed_slots {
                match backfill_one_slot(app, slot, &backfill_reason).await? {
                    BackfillSlot::Backfilled(fire_time) => report.backfilled_slots.push(fire_time),
                    BackfillSlot::AlreadyTaken(fire_time) => {
                        report.already_taken_slots.push(fire_time)
                    }
                    BackfillSlot::Refused(refused) => report.refused_slots.push(refused),
                }
            }
        }
    }
    Ok(report)
}
