//! The fire times of days that are over.
//!
//! The id of a run holds its fire time, so the run is written into the id range
//! of the day of that time. A schedule that was paused, or that no worker fired
//! for a while, meets a fire time whose day ended: its range is closed, or no
//! worker ever made it. Neither says anything about the fire. So the fire gets the
//! range back, as the relay does for a committed call
//! ([`crate::history::partitions::call_ranges`]): a closed range opens
//! again, and a missing one is made. A range that retention purges or dropped
//! stays as it is, because the run of the fire time can have been in it: that
//! fire time is refused.
//!
//! The fire transaction that meets such a day writes nothing. The caller makes the
//! missing ranges with no transaction open, and fires once more in a transaction
//! that opens the closed ranges. When a range could not be made (a statement failed,
//! or another worker makes it at this moment), its fire time waits: it is deferred, and
//! the next tick tries again. So a failure of the database never loses a fire time.
//!
//! The second transaction can meet a day that the first one did not name: the first one ran
//! out of time before it, the day ended in between, or another scheduler moved the schedule
//! on. Nobody asked for the range of that day, so the second transaction does not refuse the
//! fire time. It ends before it, and the next transaction names it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::{BrokerError, ContractBreach, ScheduleError, StatementLog, Transaction, WorkDeadline};
use crate::broker::core_rows::{column, query_in};
use crate::history::errors::HistoryError;
use crate::history::partitions::call_ranges::{
    make_ranges_of_runs, open_closed_ranges_in, RangesOfRuns, RunOfCall,
};
use crate::history::partitions::range_of_id::range_of_id;
use perennial_core_db::db::{CorePool, ParameterType, TypedStatement};
use perennial_core_model::core::fire_deferral::FireDeferralCause;

/// The runs (`$1` the class, `$2` the id of each run) whose id no range holds.
static RUNS_WITH_NO_RANGE: TypedStatement = TypedStatement::new(
    "schedule_fire_runs_with_no_range",
    concat!(
        "SELECT run.run_id FROM unnest($1::smallint[], $2::uuid[]) \
         AS run(retention_class_id, run_id) LEFT JOIN ",
        range_of_id!("run.retention_class_id", "run.run_id"),
        " WHERE p.range_id IS NULL"
    ),
    &[ParameterType::Int2Array, ParameterType::UuidArray],
);

/// What a fire transaction does with the days that are over.
#[derive(Debug, Clone, Copy)]
pub(super) enum OverDays<'a> {
    /// It commits no refusal of such a day: it names the runs of these days.
    Name,
    /// It opens the closed ranges of these runs again. A fire time of `runs` that still
    /// has no open range waits when `storage` did not finish and no range holds it. Else
    /// it is refused for good. A run that is not in `runs` is left to the next transaction.
    Open {
        runs: &'a [RunOfCall],
        storage: &'a DayStorage,
    },
}

impl OverDays<'_> {
    /// Whether this transaction leaves `run`, whose day is over and takes no run, to the
    /// next one: nobody asked for the range of that day. Pure.
    pub(super) fn leaves_to_the_next(&self, run: &RunOfCall) -> bool {
        match self {
            Self::Name => false,
            Self::Open { runs, .. } => !runs.contains(run),
        }
    }
}

/// How the making of the missing ranges ended.
#[derive(Debug)]
pub(super) enum DayStorage {
    /// Each day that began has its range.
    Finished,
    /// Another worker makes a part of a day at this moment.
    LeftToAnotherWorker,
    /// A statement failed, or the connection was lost. A range can be missing.
    Failed(BrokerError),
}

impl DayStorage {
    /// Why a fire time whose day still has no range waits; none when it does not wait.
    const fn deferral(&self) -> Option<FireDeferralCause> {
        match self {
            Self::Finished => None,
            Self::LeftToAnotherWorker => Some(FireDeferralCause::DayStorageMadeByAnotherWorker),
            Self::Failed(_) => Some(FireDeferralCause::DayStorageNotMade),
        }
    }
}

/// The fire times of a transaction that wait for the storage of their day.
#[derive(Debug)]
pub(super) enum WaitingDays {
    /// No fire time waits for it.
    None,
    /// The runs of `run_ids` wait for `cause`.
    Of {
        run_ids: Vec<Uuid>,
        cause: FireDeferralCause,
    },
}

impl WaitingDays {
    /// Why the fire time of the run `run_id` waits, or none when it does not wait. Pure.
    pub(super) fn deferral_of(&self, run_id: Uuid) -> Option<FireDeferralCause> {
        match self {
            Self::None => None,
            Self::Of { run_ids, cause } => run_ids.contains(&run_id).then_some(*cause),
        }
    }
}

/// Makes the missing ranges of `runs`. A failure is logged and is no error of the fire:
/// the fire that follows defers the fire times whose day still has no range.
pub(super) async fn make_ranges(
    pool: &CorePool,
    log: StatementLog,
    runs: &[RunOfCall],
) -> DayStorage {
    match make_ranges_of_runs(pool, log, runs).await {
        Ok(RangesOfRuns::Made | RangesOfRuns::NoneBegan) => DayStorage::Finished,
        Ok(RangesOfRuns::LeftToAnotherWorker) => DayStorage::LeftToAnotherWorker,
        Err(error) => {
            tracing::warn!(
                %error,
                "the id ranges of missed fire times could not be made ({error}); the fire times \
                 whose day has no range wait for a later tick"
            );
            DayStorage::Failed(broker_error_of(error))
        }
    }
}

/// Opens the closed ranges of `days` in the fire transaction `tx`, and gives the fire
/// times that wait for the storage of their day.
///
/// Errors: a failed statement; `tx` is aborted.
pub(super) async fn open_ranges_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    days: OverDays<'_>,
    deadline: WorkDeadline,
) -> Result<WaitingDays, ScheduleError> {
    let (runs, storage) = match days {
        OverDays::Name => return Ok(WaitingDays::None),
        OverDays::Open { runs, storage } => (runs, storage),
    };
    let opened = open_closed_ranges_in(tx, log, runs, deadline)
        .await
        .map_err(|error| ScheduleError::Broker(broker_error_of(error)))?;
    if !opened.is_empty() {
        tracing::info!(
            ranges = ?opened,
            "the missed fire times of a schedule open the closed id ranges {opened:?} again"
        );
    }
    match storage.deferral() {
        None => Ok(WaitingDays::None),
        Some(cause) => Ok(WaitingDays::Of {
            run_ids: runs_with_no_range_in(tx, log, runs, deadline).await?,
            cause,
        }),
    }
}

/// The ids of `runs` that no id range holds. A range that retention purged or dropped
/// keeps its row, so its run is not among them.
///
/// Errors: a failed statement; `tx` is aborted. A row does not decode.
async fn runs_with_no_range_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    runs: &[RunOfCall],
    deadline: WorkDeadline,
) -> Result<Vec<Uuid>, ScheduleError> {
    let classes: Vec<i16> = runs.iter().map(|run| run.retention_class_id).collect();
    let ids: Vec<Uuid> = runs.iter().map(|run| run.run_id).collect();
    let statement = RUNS_WITH_NO_RANGE
        .bind()
        .value(&classes)
        .value(&ids)
        .finish();
    let rows = query_in(tx, log, &statement, deadline)
        .await
        .map_err(BrokerError::from)?;
    rows.iter()
        .map(|row| {
            column(row, &RUNS_WITH_NO_RANGE, "run_id")
                .map_err(|error| ScheduleError::Broker(BrokerError::from(error)))
        })
        .collect()
}

/// `error` as the schedules report a failure of the database. Pure.
fn broker_error_of(error: HistoryError) -> BrokerError {
    match error {
        HistoryError::Statement(failure) => BrokerError::from(failure),
        HistoryError::RowDecode(row) => BrokerError::RowDecode(row),
        HistoryError::ReadContract(breach) => breach.into(),
        HistoryError::LeafLockNotHeld => ContractBreach::impossible(
            "the id ranges of missed fire times",
            "their opening asked for the lock of a leaf, which it does not take",
        )
        .into(),
    }
}
