//! The id ranges of a clock move.
//!
//! A run is stored in the id range of the day of its id, and the id of a
//! scheduled run holds its fire time. A worker that runs all the time opens the
//! range of each day ahead of it, and closes the range of a day that is over. A
//! clock move passes many days at once. So it does for them what the
//! maintenance of a worker did on these days, as far as a schedule can see it
//! ([`follow_the_clock`]):
//! - the range of each day that a due schedule fires in is there;
//! - the range of a day that is over is closed for the fire times that passed
//!   while their schedule was paused. A range that a due schedule fires in
//!   stays open until a later move.
//!
//! The other days that passed get no range, because no run takes an id of
//! them. So the cost of a move does not grow with its length.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;

use chrono::{DateTime, NaiveDate, Utc};
use tokio_postgres::Row;

use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CheckoutClass, CorePool, TypedStatement};
use perennial_core_model::core::schedule_times::{compute_due_slots, parse_schedule_pattern};
use perennial_core_model::core::SchedulePattern;
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{column, StatementLog};
use perennial_core_store::broker::partition_maintenance::ensure_partition_coverage;
use perennial_core_store::broker::schedules::ScheduleFiringState;
use perennial_core_store::history::commands::{CloseOptions, CoverageOptions};
use perennial_core_store::history::errors::HistoryError;
use perennial_core_store::history::outcomes::PartitionUnitFailure;
use perennial_core_store::history::partitions::call_ranges::{make_ranges_of_runs, RunOfCall};
use perennial_core_store::history::partitions::retirement::{close_ranges, RangesToClose};
use perennial_core_store::history::periods::boundary_uuid;

/// The fire times that are planned at once. Engine tuning: a larger number
/// takes more memory, a smaller one plans the same fire times in more parts.
const PLANNED_AT_ONCE: usize = 10_000;

static SCHEDULES_WITH_A_PASSED_FIRE_TIME: TypedStatement = TypedStatement::new(
    "test_clock_schedules_with_a_passed_fire_time",
    "SELECT d.pattern, d.time_zone, d.catch_up, d.retention_class_id, \
            s.next_fire_at, s.fire_deferred, s.firing_state, perennial.perennial_now() AS db_now \
     FROM perennial.perennial_schedule_state s \
     JOIN perennial.perennial_schedule_definitions d ON d.schedule_name_id = s.schedule_name_id \
     WHERE s.next_fire_at <= perennial.perennial_now()",
    &[],
);

/// Brings the id ranges to the time of the database clock after a move.
///
/// Errors: a failed statement, or the first range that was not made or not
/// closed. What was done before it stays.
pub(super) async fn follow_the_clock(pool: &CorePool) -> Result<(), HistoryError> {
    let log = StatementLog::Off;
    let covered = ensure_partition_coverage(pool, log, &CoverageOptions::default()).await?;
    first_failure(covered.failures)?;
    let passed = PassedFireDays::read(pool).await?;
    let fired = runs_in(&passed.of_firing_schedules);
    let _made = make_ranges_of_runs(pool, log, &fired).await?;
    let paused = runs_in(&passed.of_paused_schedules);
    if paused.is_empty() {
        return Ok(());
    }
    let which = RangesToClose::WithOneOf {
        runs: &paused,
        runs_to_come: &fired,
    };
    let closed = close_ranges(pool, log, &CloseOptions::default(), which).await?;
    first_failure(closed.failures)
}

/// Errors: the error of the first of `failures`.
fn first_failure(failures: Vec<PartitionUnitFailure>) -> Result<(), HistoryError> {
    match failures.into_iter().next() {
        Some(failure) => Err(failure.error),
        None => Ok(()),
    }
}

/// A day of a retention class: a scheduled run is stored in the range of the
/// day of its fire time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct ClassDay {
    retention_class_id: i16,
    day: NaiveDate,
}

/// One run with an id of each day of `days`. Pure.
fn runs_in(days: &BTreeSet<ClassDay>) -> Vec<RunOfCall> {
    days.iter()
        .map(|day| RunOfCall {
            retention_class_id: day.retention_class_id,
            run_id: boundary_uuid(day.day),
        })
        .collect()
}

/// The days of the fire times that passed and that no scheduler tick decided.
#[derive(Debug, Default)]
struct PassedFireDays {
    /// The next ticks fire in these days.
    of_firing_schedules: BTreeSet<ClassDay>,
    /// The first tick after a resume plans the fire times of these days.
    of_paused_schedules: BTreeSet<ClassDay>,
}

impl PassedFireDays {
    async fn read(pool: &CorePool) -> Result<Self, HistoryError> {
        let schedules = pool
            .query(
                CheckoutClass::Reserved,
                &SCHEDULES_WITH_A_PASSED_FIRE_TIME.bind().finish(),
                pool.worker_parent_work_deadline(),
            )
            .await?;
        let mut passed = Self::default();
        for row in &schedules {
            let schedule = PassedSchedule::of_row(row)?;
            let days = match schedule.firing_state {
                ScheduleFiringState::Firing => &mut passed.of_firing_schedules,
                ScheduleFiringState::Paused => &mut passed.of_paused_schedules,
            };
            days.append(&mut schedule.planned_days()?);
        }
        Ok(passed)
    }
}

/// A schedule whose next fire time passed.
#[derive(Debug)]
struct PassedSchedule {
    pattern: SchedulePattern,
    time_zone: String,
    catch_up: i32,
    retention_class_id: i16,
    next_fire_at: DateTime<Utc>,
    /// The fire at `next_fire_at` waits for its id range.
    fire_deferred: bool,
    firing_state: ScheduleFiringState,
    db_now: DateTime<Utc>,
}

impl PassedSchedule {
    /// Errors: a column, a pattern or a firing state that does not read.
    fn of_row(row: &Row) -> Result<Self, HistoryError> {
        let statement = &SCHEDULES_WITH_A_PASSED_FIRE_TIME;
        let shape = |reason: String| RowDecodeError::Shape {
            statement: statement.name(),
            reason,
        };
        let pattern: String = column(row, statement, "pattern")?;
        let firing_state: i16 = column(row, statement, "firing_state")?;
        Ok(Self {
            pattern: parse_schedule_pattern(&pattern)
                .map_err(|refused| shape(refused.to_string()))?,
            time_zone: column(row, statement, "time_zone")?,
            catch_up: column(row, statement, "catch_up")?,
            retention_class_id: column(row, statement, "retention_class_id")?,
            next_fire_at: column(row, statement, "next_fire_at")?,
            fire_deferred: column(row, statement, "fire_deferred")?,
            firing_state: ScheduleFiringState::from_db_code(firing_state)
                .ok_or_else(|| shape(format!("unknown schedule firing_state {firing_state}")))?,
            db_now: column(row, statement, "db_now")?,
        })
    }

    /// The days of the fire times that a scheduler tick plans now
    /// ([`compute_due_slots`]): the newest `catch_up` of those that passed, and
    /// a deferred one. Pure.
    ///
    /// Errors: the time zone is none.
    fn planned_days(&self) -> Result<BTreeSet<ClassDay>, ContractBreach> {
        let day_of = |fire_time: &DateTime<Utc>| ClassDay {
            retention_class_id: self.retention_class_id,
            day: fire_time.date_naive(),
        };
        let mut days = BTreeSet::new();
        if self.fire_deferred {
            days.insert(day_of(&self.next_fire_at));
        }
        let mut from = self.next_fire_at;
        while let Some(plan) = compute_due_slots(
            &self.pattern,
            &self.time_zone,
            from,
            self.catch_up,
            self.db_now,
            PLANNED_AT_ONCE,
        )
        .map_err(|refused| {
            let zone = format!("the time zone {:?} of a schedule", self.time_zone);
            ContractBreach::does_not_decode(zone, refused)
        })? {
            days.extend(plan.slots_to_fire.iter().map(day_of));
            if plan.next_fire_at <= from {
                break;
            }
            from = plan.next_fire_at;
        }
        Ok(days)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use perennial_core_model::core::IntervalSchedule;

    const CLASS: i16 = 3;

    fn day(days: i64) -> NaiveDate {
        DateTime::<Utc>::UNIX_EPOCH.date_naive() + chrono::Duration::days(days)
    }

    fn noon_of(days: i64) -> DateTime<Utc> {
        DateTime::<Utc>::UNIX_EPOCH + chrono::Duration::days(days) + chrono::Duration::hours(12)
    }

    /// A schedule that fires each `hours` hours. Its next fire time was the
    /// noon of day 100, and the noon of day 107 is now.
    fn passed(hours: u64, catch_up: i32, fire_deferred: bool) -> PassedSchedule {
        PassedSchedule {
            pattern: SchedulePattern::Interval(IntervalSchedule {
                every: Duration::from_secs(hours * 3_600),
            }),
            time_zone: "UTC".to_owned(),
            catch_up,
            retention_class_id: CLASS,
            next_fire_at: noon_of(100),
            fire_deferred,
            firing_state: ScheduleFiringState::Firing,
            db_now: noon_of(107),
        }
    }

    fn days_of(schedule: &PassedSchedule) -> Vec<NaiveDate> {
        schedule
            .planned_days()
            .expect("the time zone is known")
            .into_iter()
            .map(|day| day.day)
            .collect()
    }

    #[test]
    fn the_newest_fire_times_of_the_catch_up_name_their_days() {
        assert_eq!(days_of(&passed(24, 1, false)), vec![day(107)]);
        assert_eq!(
            days_of(&passed(24, 3, false)),
            vec![day(105), day(106), day(107)]
        );
        let every_day: Vec<NaiveDate> = (100..=107).map(day).collect();
        assert_eq!(days_of(&passed(24, i32::MAX, false)), every_day);
        assert_eq!(days_of(&passed(1, i32::MAX, false)), every_day);
    }

    #[test]
    fn a_deferred_fire_time_names_its_day_beside_the_newest() {
        assert_eq!(days_of(&passed(24, 1, true)), vec![day(100), day(107)]);
    }
}
