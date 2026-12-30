//! Helpers of the tests of `broker::schedules::id_range_tests`.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]

use crate::broker::core_rows::StatementLog;
use crate::broker::schedules::{fire_schedule_slot, FireScheduleSlotOutcome, FireSlotOutcome};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use perennial_core_db::db::CorePool;
use perennial_core_model::core::config::{IntervalSchedule, SchedulePattern};
use std::time::Duration;

pub(crate) const DAY: Duration = Duration::from_secs(86_400);

pub(crate) fn every(length: Duration) -> SchedulePattern {
    SchedulePattern::Interval(IntervalSchedule { every: length })
}

pub(crate) fn days(count: i64) -> ChronoDuration {
    ChronoDuration::days(count)
}

/// What one fire transaction of the scheduler did: each fire time that it
/// decided, the next fire time, and whether more fire times are due.
pub(crate) async fn fire(
    pool: &CorePool,
    schedule: i32,
) -> (Vec<FireSlotOutcome>, DateTime<Utc>, bool) {
    match fire_schedule_slot(pool, StatementLog::Off, None, schedule, 32)
        .await
        .expect("a fire transaction")
    {
        FireScheduleSlotOutcome::Processed {
            slots,
            next_fire_at,
            has_more_due,
            ..
        } => (slots, next_fire_at, has_more_due),
        other @ (FireScheduleSlotOutcome::NotFoundOrRemoved
        | FireScheduleSlotOutcome::NotDueYet { .. }
        | FireScheduleSlotOutcome::Paused { .. }) => {
            panic!("expected a processed fire, got {other:?}")
        }
    }
}

/// The fire time that a fire made a run for.
pub(crate) fn fired_at(slot: &FireSlotOutcome) -> Option<DateTime<Utc>> {
    match slot {
        FireSlotOutcome::Fired { fire_time, .. } => Some(*fire_time),
        FireSlotOutcome::Refused { .. }
        | FireSlotOutcome::AlreadyFired { .. }
        | FireSlotOutcome::Deferred { .. } => None,
    }
}
