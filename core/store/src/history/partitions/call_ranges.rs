//! The id ranges of the runs that a committed caller command makes.
//!
//! The id of a run holds the time of its call, and the run is written into the
//! id range of that time. A relay applies a committed call later: days later
//! after a stop of all workers. By then the range can be closed, because it
//! ended and held no open run, or missing, because no worker ran at that time
//! and a coverage pass makes no range of the past. Neither says anything about
//! the call, and its caller committed it. So the relay gets the range back:
//!
//! - [`open_closed_ranges_in`] opens the closed ranges of the runs again, in
//!   the transaction that applies the call;
//! - [`make_ranges_of_runs`] makes the ranges that are missing.
//!
//! Only a closed range that no purge marked opens again. It holds every run
//! that was ever written into it, so a call that was applied before meets its
//! own run and never makes a second one. In a purged, detaching or dropped
//! range that run can be gone, so such a range stays as it is.
//!
//! A range that opened again closes as every range does: at the next close
//! pass that finds no open run in it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;

use chrono::NaiveDate;
use uuid::Uuid;

use crate::broker::core_rows::{column, one_row, query_in, StatementLog};
use crate::history::commands::CoverageOptions;
use crate::history::errors::HistoryError;
use crate::history::outcomes::CoveragePassReport;
use crate::history::partitions::catalog::{
    current_utc_date, list_retention_classes, RetentionClassKind, RetentionClassRow,
};
use crate::history::partitions::manager::{cover_class, CoverageLockMode};
use crate::history::partitions::range_of_id::range_of_id;
use crate::history::partitions::standing::{ClassWindowStart, StandingPartitions};
use crate::history::periods::{aligned_range_for_date, uuid_utc_date, EPOCH_DATE};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CorePool, ParameterType, Transaction, TypedStatement, WorkDeadline};
use perennial_core_model::compiled_once::compiled_once;

/// Takes the shared id range locks of the ranges that hold the runs (`$1` the
/// class, `$2` the id of each run), as every creator of a run does, and gives
/// the ranges among them that are not open.
static ADMIT_RANGES_OF_RUNS: TypedStatement = TypedStatement::new(
    "call_ranges_admit_ranges_of_runs",
    concat!(
        "SELECT perennial.perennial_id_range_admit(coalesce(pg_catalog.array_agg(p.range_id), '{}')) AS not_open \
     FROM unnest($1::smallint[], $2::uuid[]) AS run(retention_class_id, run_id) \
     JOIN ",
        range_of_id!("run.retention_class_id", "run.run_id"),
        ""
    ),
    &[ParameterType::Int2Array, ParameterType::UuidArray],
);

/// Opens the closed ranges of `$1` that no purge marked. The rows are locked in
/// the order of their ids, and the condition is tested on the locked rows: a
/// range that another transaction opened in between gives no row.
static OPEN_CLOSED_RANGES: TypedStatement = TypedStatement::new(
    "call_ranges_open_closed_ranges",
    "WITH closed AS MATERIALIZED ( \
         SELECT p.range_id \
         FROM perennial.perennial_partition_ranges p \
         WHERE p.range_id = ANY($1::integer[]) AND p.state = 2 AND p.purged_at IS NULL \
         ORDER BY p.range_id \
         FOR UPDATE \
     ) \
     UPDATE perennial.perennial_partition_ranges p \
     SET state = 1, closed_at = NULL \
     FROM closed \
     WHERE p.range_id = closed.range_id \
     RETURNING p.range_id",
    &[ParameterType::Int4Array],
);

/// One run that a caller command makes. A clock move of a test runtime names
/// the runs of the fire times that it passed in this form too.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunOfCall {
    pub retention_class_id: i16,
    pub run_id: Uuid,
}

/// Opens the closed ranges that hold `runs` again, inside `tx`, and returns
/// the ranges that this call opened, in ascending order. It opens none when the
/// ranges are open (another transaction opened them first), when a purge marked
/// them, and when they are detaching or dropped.
///
/// Takes the shared id range locks first and the rows of the closed ranges
/// after them, both in ascending order. A close, a drop and a purge only try
/// the lock exclusively, so none of them works on a range while `tx` is open.
/// A second transaction that opens the same range waits for the end of the
/// first one.
///
/// Errors: a statement failed ([`HistoryError::Statement`]): `tx` is aborted. A
/// row does not decode ([`HistoryError::RowDecode`]).
pub async fn open_closed_ranges_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    runs: &[RunOfCall],
    deadline: WorkDeadline,
) -> Result<Vec<i32>, HistoryError> {
    let classes: Vec<i16> = runs.iter().map(|run| run.retention_class_id).collect();
    let ids: Vec<Uuid> = runs.iter().map(|run| run.run_id).collect();
    let admit = ADMIT_RANGES_OF_RUNS
        .bind()
        .value(&classes)
        .value(&ids)
        .finish();
    let row = one_row(
        query_in(tx, log, &admit, deadline).await?,
        &ADMIT_RANGES_OF_RUNS,
    )?;
    let not_open: Vec<i32> = column(&row, &ADMIT_RANGES_OF_RUNS, "not_open")?;
    if not_open.is_empty() {
        return Ok(Vec::new());
    }
    let open = OPEN_CLOSED_RANGES.bind().value(&not_open).finish();
    let mut opened = query_in(tx, log, &open, deadline)
        .await?
        .iter()
        .map(|row| column(row, &OPEN_CLOSED_RANGES, "range_id"))
        .collect::<Result<Vec<i32>, RowDecodeError>>()?;
    opened.sort_unstable();
    Ok(opened)
}

/// What [`make_ranges_of_runs`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangesOfRuns {
    /// Each time window of the runs that began has its range.
    Made,
    /// Another worker makes a part of a window at this moment: a range can still be
    /// missing. The parts that no other worker made are committed.
    LeftToAnotherWorker,
    /// No time window of the runs began: their ids are ahead of the clock of
    /// the database. Nothing was made; the coverage passes make a range before
    /// its window begins.
    NoneBegan,
}

/// Makes the missing ranges of `runs`: for each time window that holds a run
/// and that began, what a coverage pass makes for the windows ahead (the leaves
/// of the class, then the range row). A window that has its range is left as it
/// is, in every state. Each part commits on its own, and a part that another
/// worker makes at this moment is left to that worker.
///
/// A window that did not begin is not made here: only a clock that is ahead
/// gives an id of such a window, and its range would stay open until the
/// window ends.
///
/// Errors: the date or the class list cannot be read, or a part of a window
/// failed (the first failure). The parts before it are committed.
#[compiled_once]
pub async fn make_ranges_of_runs(
    pool: &CorePool,
    log: StatementLog,
    runs: &[RunOfCall],
) -> Result<RangesOfRuns, HistoryError> {
    let deadline = pool.worker_parent_work_deadline();
    let today = current_utc_date(pool, log, deadline).await?;
    let classes = list_retention_classes(pool, log, deadline).await?;
    let windows = windows_that_began(&classes, runs, today);
    if windows.is_empty() {
        return Ok(RangesOfRuns::NoneBegan);
    }
    let (window_classes, window_starts): (Vec<RetentionClassRow>, Vec<ClassWindowStart>) = windows
        .iter()
        .map(|window| {
            let start = ClassWindowStart {
                class: window.class,
                lower_date: window.first_day,
            };
            (window.class, start)
        })
        .unzip();
    let standing =
        StandingPartitions::read(pool, log, &window_classes, &window_starts, deadline).await?;
    let mut report = CoveragePassReport::default();
    for window in windows {
        let of_window = CoverageOptions {
            explicit_dates: Some((window.first_day, window.first_day)),
            ..CoverageOptions::default()
        };
        cover_class(
            pool,
            log,
            window.class,
            today,
            &of_window,
            &standing,
            CoverageLockMode::TrySkip,
            &mut report,
        )
        .await?;
    }
    if report.ranges_recorded > 0 {
        let made = report.ranges_recorded;
        tracing::info!(
            ranges = made,
            "made {made} id ranges of the past for runs that are written late"
        );
    }
    let left_to_another = report.units_held_by_another_worker + report.units_wait_timed_out > 0;
    match report.failures.into_iter().next() {
        Some(failure) => Err(failure.error),
        None if left_to_another => Ok(RangesOfRuns::LeftToAnotherWorker),
        None => Ok(RangesOfRuns::Made),
    }
}

/// One time window of a retention class, named by its first day.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ClassWindow {
    class: RetentionClassRow,
    first_day: NaiveDate,
}

/// The time windows that hold `runs` and that began by `today`, each once, in
/// the order of the class and the first day. The one window of a forever class
/// has no end, so it began. A run of a class that is not registered has no
/// window: the apply of its call refuses the class. Pure.
fn windows_that_began(
    classes: &[RetentionClassRow],
    runs: &[RunOfCall],
    today: NaiveDate,
) -> Vec<ClassWindow> {
    let mut windows: BTreeMap<(i16, NaiveDate), RetentionClassRow> = BTreeMap::new();
    for run in runs {
        let class = classes
            .iter()
            .find(|class| class.retention_class_id == run.retention_class_id);
        let (Some(class), Some(day)) = (class, uuid_utc_date(run.run_id)) else {
            continue;
        };
        let first_day = match class.kind {
            RetentionClassKind::Period { leaf_days, .. } => {
                let (first_day, _day_after) = aligned_range_for_date(day, leaf_days);
                first_day
            }
            RetentionClassKind::Forever => EPOCH_DATE,
        };
        if first_day <= today {
            windows.insert((class.retention_class_id, first_day), *class);
        }
    }
    windows
        .into_iter()
        .map(|((_class_id, first_day), class)| ClassWindow { class, first_day })
        .collect()
}

#[cfg(test)]
mod pure_tests {
    use super::*;
    use crate::history::periods::boundary_uuid;
    use perennial_core_model::core::declarations::RetentionFamily;

    const DAILY: i16 = 3;
    const EVERY_TWO_DAYS: i16 = 4;
    const FOREVER: i16 = 5;

    fn class(retention_class_id: i16, kind: RetentionClassKind) -> RetentionClassRow {
        RetentionClassRow {
            retention_class_id,
            family: RetentionFamily::Task,
            kind,
        }
    }

    fn classes() -> [RetentionClassRow; 3] {
        let period = |period_days, leaf_days| RetentionClassKind::Period {
            period_days,
            leaf_days,
        };
        [
            class(DAILY, period(14, 1)),
            class(EVERY_TWO_DAYS, period(30, 2)),
            class(FOREVER, RetentionClassKind::Forever),
        ]
    }

    /// The day `days` days after the epoch.
    fn day(days: i64) -> NaiveDate {
        EPOCH_DATE + chrono::Duration::days(days)
    }

    fn run(retention_class_id: i16, born: NaiveDate) -> RunOfCall {
        RunOfCall {
            retention_class_id,
            run_id: boundary_uuid(born),
        }
    }

    fn began(runs: &[RunOfCall], today: NaiveDate) -> Vec<(i16, NaiveDate)> {
        windows_that_began(&classes(), runs, today)
            .iter()
            .map(|window| (window.class.retention_class_id, window.first_day))
            .collect()
    }

    #[test]
    fn each_window_that_began_is_named_once_by_its_first_day() {
        let runs = [
            run(EVERY_TWO_DAYS, day(101)),
            run(DAILY, day(101)),
            run(EVERY_TWO_DAYS, day(100)),
            run(DAILY, day(100)),
            run(DAILY, day(101)),
        ];
        assert_eq!(
            began(&runs, day(103)),
            vec![
                (DAILY, day(100)),
                (DAILY, day(101)),
                (EVERY_TWO_DAYS, day(100)),
            ]
        );
    }

    #[test]
    fn a_window_that_did_not_begin_is_not_named() {
        let runs = [
            run(DAILY, day(104)),
            run(EVERY_TWO_DAYS, day(104)),
            run(EVERY_TWO_DAYS, day(103)),
        ];
        assert_eq!(began(&runs, day(103)), vec![(EVERY_TWO_DAYS, day(102))]);
    }

    #[test]
    fn a_forever_class_has_one_window_and_an_unknown_class_has_none() {
        let runs = [
            run(FOREVER, day(100)),
            run(FOREVER, day(300)),
            run(99, day(100)),
        ];
        assert_eq!(began(&runs, day(103)), vec![(FOREVER, EPOCH_DATE)]);
    }
}
