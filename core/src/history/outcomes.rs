//! Typed range states, absence reasons, and pass outcome reports for
//! partition maintenance.

use chrono::{DateTime, NaiveDate, Utc};
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::history::errors::HistoryError;

/// Lifecycle state of one row in `perennial_partition_ranges`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeState {
    /// `state = 1`: open for new admissions and live work.
    Open,
    /// `state = 2`: closed; no new live work may enter, waiting for period expiry.
    Closed {
        closed_at: DateTime<Utc>,
        purged_at: Option<DateTime<Utc>>,
    },
    /// `state = 3`: leaves are being detached concurrently prior to drop.
    Detaching {
        closed_at: DateTime<Utc>,
        purged_at: Option<DateTime<Utc>>,
    },
    /// `state = 4`: all leaves dropped; row kept permanently for absence attribution.
    Dropped {
        closed_at: DateTime<Utc>,
        purged_at: Option<DateTime<Utc>>,
        dropped_at: DateTime<Utc>,
    },
    /// `state = 5`: admission sealed and pinned-leaf purge active.
    Pinned { purged_at: DateTime<Utc> },
}

impl RangeState {
    /// Smallint state code stored in `perennial_partition_ranges.state`.
    pub const fn code(self) -> i16 {
        match self {
            Self::Open => 1,
            Self::Closed { .. } => 2,
            Self::Detaching { .. } => 3,
            Self::Dropped { .. } => 4,
            Self::Pinned { .. } => 5,
        }
    }

    /// The state of the id range `range_id`, from the `state` code and the times
    /// of its row. Pure.
    ///
    /// Errors: a code outside the CHECK of the column, or times that a range in
    /// this state does not have.
    pub fn from_stored(
        range_id: i32,
        state: i16,
        closed_at: Option<DateTime<Utc>>,
        purged_at: Option<DateTime<Utc>>,
        dropped_at: Option<DateTime<Utc>>,
    ) -> Result<Self, ContractBreach> {
        let wrong_times = |state_name: &str| {
            let range = format!("id range {range_id}");
            ContractBreach::impossible(
                &range,
                format!(
                    "it is {state_name} with closed_at {closed_at:?}, purged_at {purged_at:?} \
                     and dropped_at {dropped_at:?}"
                ),
            )
        };
        match state {
            1 => match (closed_at, purged_at, dropped_at) {
                (None, None, None) => Ok(Self::Open),
                _ => Err(wrong_times("open")),
            },
            2 => match (closed_at, dropped_at) {
                (Some(closed_at), None) => Ok(Self::Closed {
                    closed_at,
                    purged_at,
                }),
                _ => Err(wrong_times("closed")),
            },
            3 => match (closed_at, dropped_at) {
                (Some(closed_at), None) => Ok(Self::Detaching {
                    closed_at,
                    purged_at,
                }),
                _ => Err(wrong_times("detaching")),
            },
            4 => match (closed_at, dropped_at) {
                (Some(closed_at), Some(dropped_at)) => Ok(Self::Dropped {
                    closed_at,
                    purged_at,
                    dropped_at,
                }),
                _ => Err(wrong_times("dropped")),
            },
            5 => match (closed_at, purged_at, dropped_at) {
                (None, Some(purged_at), None) => Ok(Self::Pinned { purged_at }),
                _ => Err(wrong_times("pinned")),
            },
            other => {
                let range = format!("id range {range_id}");
                Err(ContractBreach::outside_its_set(&range, "state", other))
            }
        }
    }
}

/// What a partition range row implies when a record lookup finds no row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeAbsenceReason {
    /// The range is open (`state = 1`); an in-flight writer may still commit.
    Open,
    /// The range is pinned (`state = 5`); admission is sealed while live runs finish.
    Pinned,
    /// The range is closed (`state = 2`); records were not dropped by retention.
    Closed,
    /// The range is detaching (`state = 3`) or dropped (`state = 4`); retention
    /// explains the absence of the record.
    LostToRetention,
    /// No range row covers `(retention_class_id, id)`.
    NoRangeRecorded,
}

impl RangeAbsenceReason {
    /// Classifies an optional [`RangeState`] into its absence reason.
    pub const fn of_state(state: Option<RangeState>) -> Self {
        match state {
            Some(RangeState::Open) => Self::Open,
            Some(RangeState::Pinned { .. }) => Self::Pinned,
            Some(RangeState::Closed { .. }) => Self::Closed,
            Some(RangeState::Detaching { .. } | RangeState::Dropped { .. }) => {
                Self::LostToRetention
            }
            None => Self::NoRangeRecorded,
        }
    }
}

/// One decoded row of `perennial_partition_ranges`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionRangeRow {
    pub range_id: i32,
    pub retention_class_id: i16,
    pub lower_id: Uuid,
    pub upper_id: Uuid,
    pub state: RangeState,
}

/// The unit of partition work whose failure a sub-step contains: the rest of
/// the sub-step runs on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartitionUnit {
    /// The class partition of one fact table (the RANGE parent of a period
    /// class, or the single leaf of a forever class).
    ClassPartition {
        retention_class_id: i16,
        table_name: &'static str,
    },
    /// The leaf of one fact table for the aligned window that starts at
    /// `lower_date`.
    Leaf {
        retention_class_id: i16,
        table_name: &'static str,
        lower_date: NaiveDate,
    },
    /// The catalog row of the aligned window that starts at `lower_date`.
    RangeRow {
        retention_class_id: i16,
        lower_date: NaiveDate,
    },
    /// The creation of the event feed leaves.
    FeedLeaves,
    /// The close, the drop or the purge of one range.
    Range {
        range_id: i32,
        retention_class_id: i16,
    },
    /// The purge of one ended run of a range: a root workflow run with its
    /// tree, or a plain task run.
    EndedRun {
        range_id: i32,
        retention_class_id: i16,
        run_id: Uuid,
    },
    /// The detach and the drop of one event feed leaf.
    FeedLeaf { lower_position: i64 },
    /// The analyze of one open leaf.
    OpenLeaf { leaf_name: String },
}

/// One unit of a sub-step that failed, carrying its typed error. The sub-step
/// went on with its other units.
#[derive(Debug)]
pub struct PartitionUnitFailure {
    pub unit: PartitionUnit,
    pub error: HistoryError,
}

/// Runs the outcome of one unit of a sub-step: `Ok(Some(value))` when the unit
/// succeeded; `Ok(None)` after its failure was recorded in `failures`, so the
/// sub-step goes on with its next unit.
///
/// Errors: the failure itself when its pool is closed. A closed pool fails
/// every later unit too, so the sub-step stops.
pub(crate) fn contain_unit<T>(
    failures: &mut Vec<PartitionUnitFailure>,
    unit: PartitionUnit,
    result: Result<T, HistoryError>,
) -> Result<Option<T>, HistoryError> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.pool_is_closed() => Err(error),
        Err(error) => {
            failures.push(PartitionUnitFailure { unit, error });
            Ok(None)
        }
    }
}

/// Report returned by a partition coverage pass.
#[derive(Debug, Default)]
pub struct CoveragePassReport {
    /// Number of retention classes inspected from `perennial_retention_classes`.
    pub classes_inspected: usize,
    /// Number of class-level partitions created (RANGE parents for period classes
    /// or single class leaves for forever classes).
    pub class_partitions_created: usize,
    /// Number of period leaves newly created and attached.
    pub leaves_attached: usize,
    /// Number of period or forever leaves already attached and skipped.
    pub leaves_already_attached: usize,
    /// Number of new `perennial_partition_ranges` catalog rows recorded.
    pub ranges_recorded: usize,
    /// Number of closed ranges opened again: their end was still ahead.
    pub ranges_reopened: usize,
    /// Lower positions of `perennial_feed_events` leaves created during this pass.
    pub feed_leaves_created: Vec<i64>,
    /// Number of DDL units (a class partition, a leaf, the feed leaves) that the
    /// pass left to another worker because that worker held the DDL lock of the
    /// relation. The next pass tries them again.
    pub units_held_by_another_worker: usize,
    /// Number of DDL units whose boot wait for another worker's DDL lock
    /// reached the boot work deadline before the holder released it. The next
    /// pass tries them again.
    pub units_wait_timed_out: usize,
    /// The units that failed; the pass went on with the others.
    pub failures: Vec<PartitionUnitFailure>,
}

/// What the creation of one class partition or leaf did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeafCreation {
    /// The relation did not exist; this call created and attached it.
    Created,
    /// The relation already existed and is attached where it belongs.
    AlreadyAttached,
    /// Another session holds the DDL lock of the relation; this call wrote
    /// nothing.
    HeldByAnotherWorker,
    /// At boot, waiting for another session's DDL lock reached the boot work
    /// deadline; this call wrote nothing.
    WaitTimedOut,
}

/// What one call of the feed leaf creation did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FeedLeavesEnsured {
    /// Lower positions of the feed leaves that this call created.
    pub created: Vec<i64>,
    /// The call stopped because another session holds the DDL lock of the
    /// feed events table.
    pub stopped_by_another_worker: bool,
    /// The call stopped because the boot wait for another session's DDL lock
    /// reached the boot work deadline.
    pub wait_timed_out: bool,
}

/// Outcome of attempting to close one candidate range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeCloseOutcome {
    /// Range transitioned to `state = 2` with `closed_at` set.
    Closed {
        range_id: i32,
        retention_class_id: i16,
    },
    /// `pg_try_advisory_xact_lock` returned `false` because an admitted creator
    /// currently holds the shared range lock; skipped immediately without waiting.
    Busy {
        range_id: i32,
        retention_class_id: i16,
    },
    /// Advisory lock acquired, but post-lock probes found live attempts,
    /// wake-ups, or open workflow runs.
    LiveWorkRemaining {
        range_id: i32,
        retention_class_id: i16,
    },
    /// Range was no longer in `state IN (1, 5)` when checked under lock.
    AlreadyNotOpen {
        range_id: i32,
        retention_class_id: i16,
    },
}

/// Report returned by a partition range close pass.
#[derive(Debug, Default)]
pub struct ClosePassReport {
    pub candidates_checked: usize,
    pub outcomes: Vec<RangeCloseOutcome>,
    /// The ranges whose close failed; the pass went on with the others.
    pub failures: Vec<PartitionUnitFailure>,
}

impl ClosePassReport {
    pub fn closed_count(&self) -> usize {
        self.outcomes
            .iter()
            .filter(|outcome| matches!(outcome, RangeCloseOutcome::Closed { .. }))
            .count()
    }

    pub fn busy_count(&self) -> usize {
        self.outcomes
            .iter()
            .filter(|outcome| matches!(outcome, RangeCloseOutcome::Busy { .. }))
            .count()
    }

    pub fn live_blocked_count(&self) -> usize {
        self.outcomes
            .iter()
            .filter(|outcome| matches!(outcome, RangeCloseOutcome::LiveWorkRemaining { .. }))
            .count()
    }
}

/// Outcome of processing one expired or detaching fact range in a drop pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RangeDropOutcome {
    /// All leaves detached concurrently and dropped; range recorded at `state = 4`.
    Dropped {
        range_id: i32,
        retention_class_id: i16,
        leaves_dropped: usize,
    },
    /// One or more pending detaches were finalized via `DETACH FINALIZE`, all
    /// leaves dropped, and range recorded at `state = 4`.
    FinalizedAndDropped {
        range_id: i32,
        retention_class_id: i16,
        leaves_finalized: usize,
        leaves_dropped: usize,
    },
    /// A concurrent detach or finalize hit `lock_timeout` (`55P03`) or query
    /// cancel (`57014`); the leaf remains `inhdetachpending = true` for the next
    /// pass to finalize.
    DetachDeferred {
        range_id: i32,
        retention_class_id: i16,
        pending_leaf: String,
    },
    /// A live-work safety probe returned positive; detached leaves (if any) were
    /// re-attached and the range reverted to open/pinned (`closed_at = NULL`).
    ReopenedDueToLiveWork {
        range_id: i32,
        retention_class_id: i16,
    },
    /// Another session holds the DDL lock of a leaf of the range (or the lock
    /// of the range itself, which a purge batch of the range holds). This pass
    /// wrote nothing for the range; the next pass tries it again.
    HeldByAnotherWorker {
        range_id: i32,
        retention_class_id: i16,
    },
}

/// Outcome of processing one expired or detaching feed leaf in a drop pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FeedLeafDropOutcome {
    /// Feed leaf detached and dropped; `perennial_feed_leaves.state = 3`.
    Dropped {
        lower_position: i64,
        upper_position: i64,
        leaf_name: String,
        finalized: bool,
    },
    /// Feed leaf detach hit lock timeout (`55P03`) and remains pending for the
    /// next pass's `DETACH FINALIZE`.
    DetachDeferred {
        lower_position: i64,
        leaf_name: String,
    },
    /// Another session holds the DDL lock of the feed leaf; this pass wrote
    /// nothing for it.
    HeldByAnotherWorker {
        lower_position: i64,
        leaf_name: String,
    },
}

/// What the drop of the expired feed leaves did.
#[derive(Debug, Default)]
pub struct FeedLeavesDropped {
    pub outcomes: Vec<FeedLeafDropOutcome>,
    /// The leaves whose detach or drop failed; the pass went on with the
    /// others.
    pub failures: Vec<PartitionUnitFailure>,
}

/// Report returned by a partition drop pass (fact ranges and feed leaves).
#[derive(Debug, Default)]
pub struct DropPassReport {
    pub fact_outcomes: Vec<RangeDropOutcome>,
    pub feed_outcomes: Vec<FeedLeafDropOutcome>,
    /// The ranges and feed leaves whose drop failed; the pass went on with
    /// the others.
    pub failures: Vec<PartitionUnitFailure>,
}

/// Report returned by the 32-page open-leaf `ANALYZE` pass.
#[derive(Debug, Default)]
pub struct AnalyzePassReport {
    pub candidates_inspected: usize,
    pub leaves_analyzed: Vec<String>,
    /// The leaves whose analyze failed; the pass went on with the others.
    pub failures: Vec<PartitionUnitFailure>,
}

/// The four sub-steps of a partition maintenance pass, in the order they run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionSubStep {
    Coverage,
    Close,
    Drop,
    Analyze,
}

/// Outcome of one sub-step of a partition maintenance pass.
#[derive(Debug, Default)]
pub enum SubStepOutcome<T> {
    /// The pass did not reach this sub-step.
    #[default]
    NotReached,
    /// The sub-step failed before or outside its contained units, carrying its
    /// typed error.
    Failed(HistoryError),
    /// The sub-step ran to completion (individual contained units may still
    /// appear in its `failures` list).
    Done(T),
}

impl<T> SubStepOutcome<T> {
    /// The report when the sub-step ran to completion.
    pub fn done(&self) -> Option<&T> {
        match self {
            Self::Done(report) => Some(report),
            Self::NotReached | Self::Failed(_) => None,
        }
    }

    /// The typed error when the sub-step failed on its own.
    pub fn error(&self) -> Option<&HistoryError> {
        match self {
            Self::Failed(error) => Some(error),
            Self::NotReached | Self::Done(_) => None,
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn expect_done(&self) -> &T
    where
        T: std::fmt::Debug,
    {
        match self {
            Self::Done(report) => report,
            other => panic!("expected SubStepOutcome::Done, got {other:?}"),
        }
    }
}

/// Combined report from a full partition maintenance pass (coverage, close,
/// drop, and open-leaf analyze). Each sub-step carries its own typed outcome so
/// an empty report never stands for a failure or an unreached sub-step.
#[derive(Debug, Default)]
pub struct MaintenancePassReport {
    pub coverage: SubStepOutcome<CoveragePassReport>,
    pub close: SubStepOutcome<ClosePassReport>,
    pub drop: SubStepOutcome<DropPassReport>,
    pub analyze: SubStepOutcome<AnalyzePassReport>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_time() -> DateTime<Utc> {
        DateTime::from_timestamp(1_796_601_600, 0).unwrap()
    }

    #[test]
    fn range_state_decoding_enforces_schema_invariants() {
        let now = sample_time();
        let state_of = |state, closed_at, purged_at, dropped_at| {
            RangeState::from_stored(4, state, closed_at, purged_at, dropped_at)
        };
        assert_eq!(state_of(1, None, None, None).unwrap(), RangeState::Open);
        assert!(state_of(1, Some(now), None, None).is_err());
        assert!(state_of(1, None, Some(now), None).is_err());

        assert_eq!(
            state_of(2, Some(now), None, None).unwrap(),
            RangeState::Closed {
                closed_at: now,
                purged_at: None,
            }
        );
        assert_eq!(
            state_of(2, Some(now), Some(now), None).unwrap(),
            RangeState::Closed {
                closed_at: now,
                purged_at: Some(now),
            }
        );
        assert!(state_of(2, None, None, None).is_err());

        assert_eq!(
            state_of(3, Some(now), None, None).unwrap(),
            RangeState::Detaching {
                closed_at: now,
                purged_at: None,
            }
        );
        assert!(state_of(3, Some(now), None, Some(now)).is_err());

        assert_eq!(
            state_of(4, Some(now), None, Some(now)).unwrap(),
            RangeState::Dropped {
                closed_at: now,
                purged_at: None,
                dropped_at: now,
            }
        );
        assert!(state_of(4, Some(now), None, None).is_err());

        assert_eq!(
            state_of(5, None, Some(now), None).unwrap(),
            RangeState::Pinned { purged_at: now }
        );
        assert!(state_of(5, None, None, None).is_err());
        assert!(state_of(5, Some(now), Some(now), None).is_err());
        assert_eq!(
            state_of(9, None, None, None),
            Err(ContractBreach::outside_its_set("id range 4", "state", 9))
        );
        let no_close_time = state_of(2, None, None, None).expect_err("a closed range");
        assert_eq!(
            no_close_time.to_string(),
            "id range 4 breaks its contract: it is closed with closed_at None, purged_at None \
             and dropped_at None"
        );
    }

    #[test]
    fn absence_reason_maps_all_states_exhaustively() {
        let now = sample_time();
        assert_eq!(
            RangeAbsenceReason::of_state(Some(RangeState::Open)),
            RangeAbsenceReason::Open
        );
        assert_eq!(
            RangeAbsenceReason::of_state(Some(RangeState::Pinned { purged_at: now })),
            RangeAbsenceReason::Pinned
        );
        assert_eq!(
            RangeAbsenceReason::of_state(Some(RangeState::Closed {
                closed_at: now,
                purged_at: None,
            })),
            RangeAbsenceReason::Closed
        );
        assert_eq!(
            RangeAbsenceReason::of_state(Some(RangeState::Detaching {
                closed_at: now,
                purged_at: None,
            })),
            RangeAbsenceReason::LostToRetention
        );
        assert_eq!(
            RangeAbsenceReason::of_state(Some(RangeState::Dropped {
                closed_at: now,
                purged_at: None,
                dropped_at: now,
            })),
            RangeAbsenceReason::LostToRetention
        );
        assert_eq!(
            RangeAbsenceReason::of_state(None),
            RangeAbsenceReason::NoRangeRecorded
        );
    }

    #[test]
    fn range_state_from_stored_happy_path_makes_zero_heap_allocs() {
        use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;

        let now = sample_time();
        let before = alloc_count_of_this_thread();
        assert_eq!(
            RangeState::from_stored(1, 1, None, None, None).expect("open"),
            RangeState::Open
        );
        assert_eq!(
            RangeState::from_stored(2, 2, Some(now), None, None).expect("closed"),
            RangeState::Closed {
                closed_at: now,
                purged_at: None,
            }
        );
        assert_eq!(
            RangeState::from_stored(3, 5, None, Some(now), None).expect("pinned"),
            RangeState::Pinned { purged_at: now }
        );
        let allocs = alloc_count_of_this_thread() - before;
        assert_eq!(
            allocs, 0,
            "RangeState::from_stored happy path must make 0 heap allocs, got {allocs}"
        );
    }
}
