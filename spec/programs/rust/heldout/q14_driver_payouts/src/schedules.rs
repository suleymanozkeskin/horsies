use chrono_tz::{America, Tz};
use perennial::{Schedule, SchedulePattern, Task, Weekday};

use super::domain::WeeklyPayoutBatchInput;
use super::tasks::DispatchWeeklyPayouts;
use super::zones::zone_name;

pub const WEEKLY_PAYOUT_SCHEDULE_NAME: &str = "rideshare.weekly_driver_payouts";
pub const PAYOUT_TIMEZONE: Tz = America::New_York;
/// After a long outage, at most 8 missed Mondays fire, each week once.
pub const MAX_CATCH_UP_WEEKS: u32 = 8;

pub fn weekly_payout_pattern() -> SchedulePattern {
    SchedulePattern::weekly(&[Weekday::Monday], 6, 0)
}

pub fn weekly_payout_schedule() -> Schedule {
    let input = WeeklyPayoutBatchInput {
        region: "us-east".to_string(),
        timezone_name: zone_name(PAYOUT_TIMEZONE).to_string(),
    };
    Schedule::new(
        WEEKLY_PAYOUT_SCHEDULE_NAME,
        DispatchWeeklyPayouts::call(input),
        weekly_payout_pattern(),
        PAYOUT_TIMEZONE,
        MAX_CATCH_UP_WEEKS,
    )
}
