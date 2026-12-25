//! Why a run is absent, from the id ranges that cover its id: the read of a range row
//! next to the look at its leaf, and the judge inside an open transaction.
//!
//! A drop by retention commits its state on the range before it touches the leaf. So a
//! missing leaf with no such state is a loss outside retention, when the range is read
//! after the look in a newer snapshot. A transaction above `READ COMMITTED` keeps its
//! older snapshot, and there the two look alike. [`absence_in`] then locks the range row:
//! PostgreSQL gives the lock when the row did not change since the snapshot, and
//! refuses with `40001` when it did.

use tokio_postgres::Row;
use uuid::Uuid;

use crate::broker::core_rows::{column, query_in, StatementLog};
use crate::broker::BrokerError;
use crate::core::history::partitions::lost_rows::loss_reaches;
use crate::core::history::reads::{
    classify_covering_ranges, RangeAbsenceObservation, TaskAbsenceReason,
};
use crate::db::{ParameterType, Transaction, TypedStatement, WorkDeadline};

/// The columns that [`RangeSeen::of_row`] reads from the range `p`: the one list for
/// each statement that asks why a run is absent.
macro_rules! range_absence_columns {
    () => {
        concat!(
            "p.range_id, p.retention_class_id, p.state, p.purged_at, p.run_rows_lost_at, ",
            crate::db::runs_at_read_committed!(),
            " AS at_read_committed"
        )
    };
}

pub(crate) use range_absence_columns;

static HOLD_RANGE_OF_AN_OLDER_SNAPSHOT: TypedStatement = TypedStatement::new(
    "range_absence_hold_range",
    "SELECT range_id FROM horsies.horsies_partition_ranges WHERE range_id = $1 FOR SHARE",
    &[ParameterType::Int4],
);

/// One range that covers the id of a run, as a statement read it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RangeSeen {
    range_id: i32,
    at_read_committed: bool,
    observation: RangeAbsenceObservation,
}

impl RangeSeen {
    /// Reads `row` of `statement`, which selects [`range_absence_columns`] for the range
    /// of `run_id`. `is_leaf_missing` says for a class whether the look at its leaf got
    /// `42P01`.
    ///
    /// Errors: a column does not decode.
    pub(crate) fn of_row(
        row: &Row,
        statement: &TypedStatement,
        run_id: Uuid,
        is_leaf_missing: impl FnOnce(i16) -> bool,
    ) -> Result<Self, BrokerError> {
        let retention_class_id: i16 = column(row, statement, "retention_class_id")?;
        let lost_at = column(row, statement, "run_rows_lost_at")?;
        Ok(Self {
            range_id: column(row, statement, "range_id")?,
            at_read_committed: column(row, statement, "at_read_committed")?,
            observation: RangeAbsenceObservation {
                retention_class_id,
                state: column(row, statement, "state")?,
                purged_at: column(row, statement, "purged_at")?,
                loss_reaches_the_run: loss_reaches(run_id, lost_at),
                leaf_missing_42p01: is_leaf_missing(retention_class_id),
            },
        })
    }
}

/// Why a run is absent, from ranges that a statement of its own read after the look, so
/// in a newer snapshot. Pure.
pub(crate) fn absence_after_the_look(ranges: &[RangeSeen]) -> TaskAbsenceReason {
    let observations: Vec<RangeAbsenceObservation> =
        ranges.iter().map(|range| range.observation).collect();
    classify_covering_ranges(&observations)
}

/// Why a run is absent, from ranges that a statement of the open transaction `tx` read
/// after the look. Above `READ COMMITTED`, a range that only its missing leaf shows as lost
/// is locked first (`FOR SHARE`, up to the end of `tx`): one round trip for each such
/// range, and none in every other case.
///
/// Errors: a failed statement. `40001` says that the range changed after the snapshot of
/// `tx`: `tx` is aborted, and a new run of it sees why the leaf is gone.
pub(crate) async fn absence_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    ranges: &[RangeSeen],
    deadline: WorkDeadline,
) -> Result<TaskAbsenceReason, BrokerError> {
    for range in ranges {
        if !range.at_read_committed && range.observation.only_its_leaf_shows_a_loss() {
            let hold = HOLD_RANGE_OF_AN_OLDER_SNAPSHOT
                .bind()
                .value(&range.range_id)
                .finish();
            let _held = query_in(tx, log, &hold, deadline).await?;
        }
    }
    Ok(absence_after_the_look(ranges))
}

#[cfg(test)]
mod tests;
