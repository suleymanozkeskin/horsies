//! One pass over the ended runs of one range: where its next page starts, how
//! much its next delete takes, and what it did.
//!
//! A pass starts at the bounds of its options. A delete that the server
//! refuses halves them for the rest of the pass over the range, down to one
//! run, so a run that cannot be deleted keeps no other run of its batch. A
//! refusal for the amount of work (a statement timeout, a full lock table) goes
//! further with that one run: a tree is cut into its runs, the rows of one run
//! are deleted in parts, and the parts are halved down to one row. A run that
//! cannot be deleted alone is recorded in the failures of the pass, and the
//! pass goes on behind it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::num::NonZeroU32;

use chrono::{DateTime, Utc};
use tokio_postgres::error::SqlState;
use uuid::Uuid;

use crate::history::errors::HistoryError;
use crate::history::outcomes::{contain_unit, PartitionUnit, PartitionUnitFailure};
use crate::history::purge::deletes::RowLimit;
use crate::history::purge::places::{PageCursor, PurgePlaces};
use crate::history::purge::range::RangeJob;
use crate::history::purge::report::{PurgeEnd, PurgedCounts};
use perennial_core_db::db::StatementFailure;

/// One ended run of a page: a root workflow run, or a plain task run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct EndedRun {
    pub(super) id: Uuid,
    pub(super) ended_at: DateTime<Utc>,
}

/// What a pass over the ended runs of a range did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct FamilyOutcome {
    pub(super) counts: PurgedCounts,
    pub(super) batches_committed: usize,
    pub(super) end: PurgeEnd,
}

/// How much one delete transaction takes. `Runs` is the bound of the family on
/// whole runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DeleteSize<Runs> {
    /// Whole runs, within this bound.
    Runs(Runs),
    /// One run, and at most this many of its rows.
    RowsOfOneRun(NonZeroU32),
}

impl<Runs> DeleteSize<Runs> {
    /// The bound on the rows of a delete of this size. Pure.
    pub(super) fn row_limit(&self) -> RowLimit {
        match self {
            DeleteSize::Runs(_) => RowLimit::EveryRow,
            DeleteSize::RowsOfOneRun(rows) => RowLimit::AtMost(*rows),
        }
    }
}

/// What a refused statement says about the batch that it ran for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Refusal {
    /// The server cancelled the statement (57014), or its lock table is full
    /// (53200): a smaller batch may pass.
    TooMuchWork,
    /// The server refused the statement for another cause, which a run of the
    /// batch may carry.
    OtherCause,
}

/// The refusal of the statement that failed with `error`, or `None` when the
/// failure is not about the batch: a statement that was not sent, an unknown
/// outcome, an answer outside its contract. Pure.
fn refusal_of(error: &HistoryError) -> Option<Refusal> {
    match error {
        HistoryError::Statement(StatementFailure::StatementRefused { cause, .. }) => {
            let code = cause.server_error().code();
            match *code == SqlState::QUERY_CANCELED || *code == SqlState::OUT_OF_MEMORY {
                true => Some(Refusal::TooMuchWork),
                false => Some(Refusal::OtherCause),
            }
        }
        HistoryError::Statement(
            StatementFailure::NotSent { .. } | StatementFailure::OutcomeUnknown { .. },
        )
        | HistoryError::RowDecode(_)
        | HistoryError::ReadContract(_)
        | HistoryError::LeafLockNotHeld => None,
    }
}

/// The bounds below a refused batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct HalfBatch<Runs> {
    /// Half of the runs of the batch, each run whole with its tree, or `None`
    /// when the batch held one run.
    pub(super) of_runs: Option<Runs>,
    /// Half of the work of the batch: a tree is cut into its runs. `None` when
    /// the batch held one run that has no tree.
    pub(super) of_work: Option<Runs>,
}

/// What follows a refused delete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AfterRefusal<Runs> {
    /// Delete again with this smaller size.
    Smaller(DeleteSize<Runs>),
    /// The one run of the batch cannot be deleted: go on behind it.
    RunFailed,
}

/// What follows the refusal `refusal` of a delete of size `size`, with the
/// bounds `half` below the refused batch. `rows` is the first bound on the rows
/// of one run. Pure.
fn after_refusal<Runs>(
    size: DeleteSize<Runs>,
    refusal: Refusal,
    half: HalfBatch<Runs>,
    rows: NonZeroU32,
) -> AfterRefusal<Runs> {
    match (size, refusal) {
        (DeleteSize::Runs(_), Refusal::TooMuchWork) => match half.of_work {
            Some(runs) => AfterRefusal::Smaller(DeleteSize::Runs(runs)),
            None => AfterRefusal::Smaller(DeleteSize::RowsOfOneRun(rows)),
        },
        (DeleteSize::Runs(_), Refusal::OtherCause) => match half.of_runs {
            Some(runs) => AfterRefusal::Smaller(DeleteSize::Runs(runs)),
            None => AfterRefusal::RunFailed,
        },
        (DeleteSize::RowsOfOneRun(refused), Refusal::TooMuchWork) => {
            match NonZeroU32::new(refused.get() / 2) {
                Some(half) => AfterRefusal::Smaller(DeleteSize::RowsOfOneRun(half)),
                None => AfterRefusal::RunFailed,
            }
        }
        (DeleteSize::RowsOfOneRun(_), Refusal::OtherCause) => AfterRefusal::RunFailed,
    }
}

/// The state of one pass over the ended runs of a range.
pub(super) struct RangeWalk<'a, Runs> {
    pub(super) job: RangeJob<'a>,
    places: &'a mut PurgePlaces,
    failures: &'a mut Vec<PartitionUnitFailure>,
    /// How much the next delete takes.
    pub(super) size: DeleteSize<Runs>,
    /// The bound of one whole run: the size of a delete after a run failed.
    one_run: Runs,
    pub(super) counts: PurgedCounts,
    pub(super) batches_committed: usize,
}

impl<'a, Runs: Copy> RangeWalk<'a, Runs> {
    /// A pass over the range of `job` that starts at its place in `places`,
    /// with whole runs within `runs`; `one_run` is the bound of one whole run.
    /// Failures of single runs go to `failures`.
    pub(super) fn new(
        job: RangeJob<'a>,
        places: &'a mut PurgePlaces,
        failures: &'a mut Vec<PartitionUnitFailure>,
        runs: Runs,
        one_run: Runs,
    ) -> RangeWalk<'a, Runs> {
        RangeWalk {
            job,
            places,
            failures,
            size: DeleteSize::Runs(runs),
            one_run,
            counts: PurgedCounts::default(),
            batches_committed: 0,
        }
    }

    /// Where the next page starts. Pure.
    pub(super) fn place(&self) -> PageCursor {
        self.places.of(self.job.range.range_id)
    }

    /// The pass handled every run up to `run`: the next page starts behind it.
    pub(super) fn move_behind(&mut self, run: EndedRun) {
        self.places.set(
            self.job.range.range_id,
            PageCursor::After {
                ended_at: run.ended_at,
                id: run.id,
            },
        );
    }

    /// The pass read the last ended run: the next pass starts at the first one.
    pub(super) fn reached_the_last_run(&mut self) -> FamilyOutcome {
        self.places.set(self.job.range.range_id, PageCursor::Start);
        self.ended(PurgeEnd::CandidatesExhausted)
    }

    /// What the pass did, when it ends as `end`. Pure.
    pub(super) fn ended(&self, end: PurgeEnd) -> FamilyOutcome {
        FamilyOutcome {
            counts: self.counts,
            batches_committed: self.batches_committed,
            end,
        }
    }

    /// Counts one committed delete transaction.
    pub(super) fn committed(&mut self, counts: PurgedCounts) {
        self.counts = self.counts.plus(counts);
        self.batches_committed += 1;
    }

    /// Takes the failure `error` of a delete transaction, which wrote nothing:
    /// the next delete is smaller, within the bounds `half` below the batch, or
    /// the run `run` failed alone.
    ///
    /// Errors: `error` itself when it is not about the batch, or when the pool
    /// is closed.
    pub(super) fn delete_failed(
        &mut self,
        error: HistoryError,
        half: HalfBatch<Runs>,
        run: EndedRun,
    ) -> Result<(), HistoryError> {
        let Some(refusal) = refusal_of(&error) else {
            return Err(error);
        };
        let rows = self.job.options.rows_per_delete;
        match after_refusal(self.size, refusal, half, rows) {
            AfterRefusal::Smaller(size) => {
                self.size = size;
                Ok(())
            }
            AfterRefusal::RunFailed => self.run_failed(error, run),
        }
    }

    /// Takes the failure `error` of the read of the trees of a page: the next
    /// page is smaller, or the tree of `run` cannot be read alone. `half` is
    /// the bound of half of the page, `None` when it held one tree.
    ///
    /// Errors: as [`Self::delete_failed`].
    pub(super) fn read_failed(
        &mut self,
        error: HistoryError,
        half: Option<Runs>,
        run: EndedRun,
    ) -> Result<(), HistoryError> {
        match (refusal_of(&error), half) {
            (None, _) => Err(error),
            (Some(_), Some(half)) => {
                self.size = DeleteSize::Runs(half);
                Ok(())
            }
            (Some(_), None) => self.run_failed(error, run),
        }
    }

    /// Records that `run` cannot be deleted for `error`, and goes on behind it
    /// with one whole run for each delete.
    ///
    /// Errors: `error` when the pool is closed.
    fn run_failed(&mut self, error: HistoryError, run: EndedRun) -> Result<(), HistoryError> {
        let unit = PartitionUnit::EndedRun {
            range_id: self.job.range.range_id,
            retention_class_id: self.job.range.retention_class_id,
            run_id: run.id,
        };
        let _recorded: Option<()> = contain_unit(self.failures, unit, Err(error))?;
        self.size = DeleteSize::Runs(self.one_run);
        self.move_behind(run);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::contract_breach::ContractBreach;

    const ROWS: NonZeroU32 = match NonZeroU32::new(100) {
        Some(rows) => rows,
        None => panic!("a positive count"),
    };

    fn rows(count: u32) -> DeleteSize<u32> {
        DeleteSize::RowsOfOneRun(NonZeroU32::new(count).expect("a positive count"))
    }

    const ONE_RUN: HalfBatch<u32> = HalfBatch {
        of_runs: None,
        of_work: None,
    };

    #[test]
    fn a_refused_batch_of_more_than_one_run_is_halved_for_every_cause() {
        let half = HalfBatch {
            of_runs: Some(4_u32),
            of_work: Some(4),
        };
        for refusal in [Refusal::TooMuchWork, Refusal::OtherCause] {
            assert_eq!(
                after_refusal(DeleteSize::Runs(8), refusal, half, ROWS),
                AfterRefusal::Smaller(DeleteSize::Runs(4))
            );
        }
    }

    /// Only too much work cuts a tree: a tree that the server refuses for
    /// another cause stays whole.
    #[test]
    fn one_tree_is_cut_for_too_much_work_and_kept_whole_for_another_cause() {
        let one_tree = HalfBatch {
            of_runs: None,
            of_work: Some(2_u32),
        };
        assert_eq!(
            after_refusal(DeleteSize::Runs(8), Refusal::TooMuchWork, one_tree, ROWS),
            AfterRefusal::Smaller(DeleteSize::Runs(2))
        );
        assert_eq!(
            after_refusal(DeleteSize::Runs(8), Refusal::OtherCause, one_tree, ROWS),
            AfterRefusal::RunFailed
        );
    }

    #[test]
    fn one_run_with_too_much_work_goes_to_parts_of_its_rows_and_down_to_one_row() {
        let whole = DeleteSize::Runs(1_u32);
        assert_eq!(
            after_refusal(whole, Refusal::TooMuchWork, ONE_RUN, ROWS),
            AfterRefusal::Smaller(rows(100))
        );
        assert_eq!(
            after_refusal(rows(100), Refusal::TooMuchWork, ONE_RUN, ROWS),
            AfterRefusal::Smaller(rows(50))
        );
        assert_eq!(
            after_refusal(rows(1), Refusal::TooMuchWork, ONE_RUN, ROWS),
            AfterRefusal::RunFailed
        );
    }

    #[test]
    fn one_run_refused_for_another_cause_fails_alone() {
        let whole = DeleteSize::Runs(1_u32);
        for size in [whole, rows(100)] {
            assert_eq!(
                after_refusal(size, Refusal::OtherCause, ONE_RUN, ROWS),
                AfterRefusal::RunFailed
            );
        }
    }

    /// A cancelled statement and a full lock table are too much work; another
    /// refusal is another cause; a contract error is not about the batch.
    #[tokio::test]
    async fn the_refusal_of_a_statement_follows_its_sqlstate() {
        for (code, refusal) in [
            ("57014", Refusal::TooMuchWork),
            ("53200", Refusal::TooMuchWork),
            ("XX001", Refusal::OtherCause),
            ("P0001", Refusal::OtherCause),
        ] {
            let failure = StatementFailure::StatementRefused {
                statement: "purge_delete_rows",
                cause: perennial_core_db::db::RefusalCause::Server(Box::new(
                    perennial_core_db::db_test_support::errors::raised_server_error(
                        code,
                        "a refusal",
                    )
                    .await,
                )),
            };
            assert_eq!(
                refusal_of(&HistoryError::Statement(failure)),
                Some(refusal),
                "{code}"
            );
        }
        let breach = ContractBreach::fact_missing("an id range in a purge", "leaf");
        assert_eq!(refusal_of(&HistoryError::from(breach)), None);
    }
}
