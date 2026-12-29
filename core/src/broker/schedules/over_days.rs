//! The fire times of days that are over.
//!
//! The id of a run holds its fire time, so the run is written into the id range
//! of the day of that time. A schedule that was paused, or that no worker fired
//! for a while, meets a fire time whose day ended: its range is closed, or no
//! worker ever made it. Neither says anything about the fire. So the fire gets the
//! range back, as the relay does for a committed call
//! ([`crate::core::history::partitions::call_ranges`]): a closed range opens
//! again, and a missing one is made. A range that retention purges or dropped
//! stays as it is, because the run of the fire time can have been in it: that
//! fire time is refused.
//!
//! The fire transaction that meets such a day writes nothing. The caller makes the
//! missing ranges with no transaction open, and fires once more in a transaction
//! that opens the closed ranges.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::{BrokerError, ContractBreach, ScheduleError, StatementLog, Transaction, WorkDeadline};
use crate::core::history::errors::HistoryError;
use crate::core::history::partitions::call_ranges::{
    make_ranges_of_runs, open_closed_ranges_in, RunOfCall,
};
use crate::db::CorePool;

/// What a fire transaction does with the days that are over.
#[derive(Debug, Clone, Copy)]
pub(super) enum OverDays<'a> {
    /// It commits no refusal of such a day: it names the runs of these days.
    Name,
    /// It opens the closed ranges of these runs again. A fire time that still has
    /// no open range is refused for good.
    Open(&'a [RunOfCall]),
}

/// Makes the missing ranges of `runs`. A failure is logged and is no error: the
/// fire that follows refuses the days that it could not get back, and the schedule
/// goes on with its newer fire times.
pub(super) async fn make_ranges(pool: &CorePool, log: StatementLog, runs: &[RunOfCall]) {
    match make_ranges_of_runs(pool, log, runs).await {
        Ok(_made_or_not_begun) => {}
        Err(error) => tracing::warn!(
            %error,
            "the id ranges of missed fire times could not be made ({error}); the fire times \
             whose day has no range are refused"
        ),
    }
}

/// Opens the closed ranges of `days` in the fire transaction `tx`.
///
/// Errors: a failed statement; `tx` is aborted.
pub(super) async fn open_ranges_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    days: OverDays<'_>,
    deadline: WorkDeadline,
) -> Result<(), ScheduleError> {
    let runs = match days {
        OverDays::Name => return Ok(()),
        OverDays::Open(runs) => runs,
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
    Ok(())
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
