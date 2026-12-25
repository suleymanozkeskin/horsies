//! 0.9.0 task run read models, leaf-named detail records, and monotonic
//! retention-loss absence classification.

use std::fmt;

use chrono::{DateTime, Utc};
use tokio_postgres::Row;
use uuid::Uuid;

use crate::broker::core_rows::column;
use crate::broker::schedules::ScheduleFiredBy;
use crate::broker::BrokerError;
use crate::catalog::{
    AttemptEndedBy, ChildProcessExitKind, LimitPlace, RunEndKind, SeatEndCode, TaskRunStateCode,
};
use crate::core::history::partitions::lost_rows::loss_reaches;
use crate::core::lifecycle::AttemptQueueState;
use crate::core::task::{AttemptStopCause, DeadlineScope, InvocationKind, TaskRunOrigin};
use crate::core::value_codec::ValueErased;
use crate::db::TypedStatement;
use crate::feed::event::TaskRunEndCause;

/// Why a by-id read found neither a live queue entry nor a stored task run row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, horsies_core_derive::CodeCatalog)]
#[code_catalog(module = "history", values = "equal_text")]
pub enum TaskAbsenceReason {
    /// No covering period range was dropped, detaching, pinned, purged, or open:
    /// the run did not exist (or its caller transaction rolled back before the
    /// range closed).
    RunNotFound,
    /// At least one covering period partition range is detaching (`state = 3`),
    /// dropped (`state = 4`), pinned (`state = 5`), has `purged_at IS NOT NULL`
    /// (including closed-after-purge `state = 2`): retention may have removed the
    /// run.
    RunDroppedByRetention,
    /// The leaf of the run rows of at least one covering range was dropped by
    /// something other than retention: if the run existed, its record is gone. This
    /// answer stands before every other one, and it never changes again.
    RunDroppedOutsideRetention,
    /// No covering period range lost rows to retention, and at least one
    /// covering period range is still open (`state = 1`): a caller transaction
    /// using an ID in that range may still be open and commit later.
    RunNotFoundMayStillCommit,
}

impl TaskAbsenceReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::RunNotFound => "RUN_NOT_FOUND",
            Self::RunDroppedByRetention => "RUN_DROPPED_BY_RETENTION",
            Self::RunDroppedOutsideRetention => "RUN_DROPPED_OUTSIDE_RETENTION",
            Self::RunNotFoundMayStillCommit => "RUN_NOT_FOUND_MAY_STILL_COMMIT",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "RUN_NOT_FOUND" => Some(Self::RunNotFound),
            "RUN_DROPPED_BY_RETENTION" => Some(Self::RunDroppedByRetention),
            "RUN_DROPPED_OUTSIDE_RETENTION" => Some(Self::RunDroppedOutsideRetention),
            "RUN_NOT_FOUND_MAY_STILL_COMMIT" => Some(Self::RunNotFoundMayStillCommit),
            _ => None,
        }
    }
}

impl fmt::Display for TaskAbsenceReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The columns that [`RangeAbsenceObservation::of_row`] reads from the range `p`: the
/// one list for each statement that asks why a run is absent.
macro_rules! range_absence_columns {
    () => {
        concat!(
            "p.retention_class_id, p.state, p.purged_at, p.run_rows_lost_at, ",
            crate::db::runs_at_read_committed!(),
            " AS sees_the_present"
        )
    };
}

pub(crate) use range_absence_columns;

/// What a look at the leaf of the run rows of one range found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunLeafLook {
    /// The leaf exists, and it has no row of the run.
    Exists,
    /// PostgreSQL answered `42P01` (`undefined_table`), and the range was read after
    /// that in a newer snapshot: a drop by retention shows in its state.
    Missing,
    /// PostgreSQL answered `42P01`, and the range was read in the older snapshot of its
    /// transaction: retention can have dropped the leaf since.
    MissingInAnOlderSnapshot,
}

/// One covering row observed in `horsies_partition_ranges` during absence
/// classification, together with the look at its leaf.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RangeAbsenceObservation {
    pub retention_class_id: i16,
    pub state: i16,
    pub purged_at: Option<DateTime<Utc>>,
    /// Whether a recorded loss outside retention can have taken the row of the run.
    pub loss_reaches_the_run: bool,
    pub run_leaf: RunLeafLook,
}

impl RangeAbsenceObservation {
    /// Reads `row` of `statement`, which selects [`range_absence_columns`] for the
    /// range of `run_id`.
    /// `is_leaf_missing` says for a class whether the look at its leaf got `42P01`.
    ///
    /// Errors: a column does not decode.
    pub(crate) fn of_row(
        row: &Row,
        statement: &TypedStatement,
        run_id: Uuid,
        is_leaf_missing: impl FnOnce(i16) -> bool,
    ) -> Result<Self, BrokerError> {
        let retention_class_id: i16 = column(row, statement, "retention_class_id")?;
        let sees_the_present: bool = column(row, statement, "sees_the_present")?;
        let run_leaf = match (is_leaf_missing(retention_class_id), sees_the_present) {
            (false, _) => RunLeafLook::Exists,
            (true, true) => RunLeafLook::Missing,
            (true, false) => RunLeafLook::MissingInAnOlderSnapshot,
        };
        Ok(Self {
            retention_class_id,
            state: column(row, statement, "state")?,
            purged_at: column(row, statement, "purged_at")?,
            loss_reaches_the_run: loss_reaches(run_id, column(row, statement, "run_rows_lost_at")?),
            run_leaf,
        })
    }

    /// Whether retention removes, or removed, rows of this range. Pure.
    fn is_reached_by_retention(&self) -> bool {
        matches!(self.state, 3..=5) || self.purged_at.is_some()
    }

    /// Whether the leaf of the run rows was dropped, and not by retention. A drop by
    /// retention sets the state before it touches the leaf. Pure.
    fn lost_its_run_rows(&self) -> bool {
        self.loss_reaches_the_run
            || (self.run_leaf == RunLeafLook::Missing && !self.is_reached_by_retention())
    }
}

/// Classifies an absent run from the covering period partition ranges of its id
/// (read strictly after or in the same snapshot as the leaf probe). The first that
/// holds is the answer, and an answer never moves down this list later:
///
/// 1. A range lost its run rows outside retention ->
///    [`TaskAbsenceReason::RunDroppedOutsideRetention`].
/// 2. A range is reached by retention, or its leaf is missing in an older snapshot
///    -> [`TaskAbsenceReason::RunDroppedByRetention`].
/// 3. A range is open (`state = 1`) -> [`TaskAbsenceReason::RunNotFoundMayStillCommit`].
/// 4. Otherwise -> [`TaskAbsenceReason::RunNotFound`].
pub fn classify_covering_ranges(ranges: &[RangeAbsenceObservation]) -> TaskAbsenceReason {
    if ranges
        .iter()
        .any(RangeAbsenceObservation::lost_its_run_rows)
    {
        return TaskAbsenceReason::RunDroppedOutsideRetention;
    }
    let dropped_by_retention = ranges.iter().any(|range| {
        range.is_reached_by_retention() || range.run_leaf == RunLeafLook::MissingInAnOlderSnapshot
    });
    if dropped_by_retention {
        return TaskAbsenceReason::RunDroppedByRetention;
    }
    if ranges.iter().any(|range| range.state == 1) {
        TaskAbsenceReason::RunNotFoundMayStillCommit
    } else {
        TaskAbsenceReason::RunNotFound
    }
}

/// Decoded user value returned by a read path after passing through
/// [`crate::ValueCodec`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodedValue {
    /// Plain canonical bytes decoded successfully.
    Decoded(Vec<u8>),
    /// Stored bytes existed, but the [`crate::ValueCodec`] reported key erasure.
    Erased(ValueErased),
}

/// The idempotency key text of a run, after the value codec.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunKeyText {
    /// The plain key text.
    Decoded(String),
    /// The stored key existed, and the [`crate::ValueCodec`] reported key erasure.
    Erased(ValueErased),
}

/// Where a task run waits: the queue of a queued task run, or the wake-up of
/// its workflow run for the task run of an inline step or a database step,
/// which has no queue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunQueue {
    /// A queued task run: the queue that serves its route.
    Named(String),
    /// The task run of an inline step (invocation 2): it runs inside a
    /// wake-up of its workflow run.
    InlineStep,
    /// The task run of a database step (invocation 3): it runs inside a
    /// wake-up of its workflow run.
    DatabaseStep,
}

/// A task run whose invocation and queue disagree: the stored rows do not
/// hold (CHECK `horsies_task_runs_route_by_invocation`: a queued run, and
/// only a queued run, has a route, and every route serves a queue).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RunQueueShapeError {
    /// A queued task run whose route names no queue.
    #[error("a queued task run has no queue name")]
    QueuedRunWithoutQueue,
    /// The task run of an inline or a database step with a queue name.
    #[error("the task run of a step that runs inside a wake-up ({invocation:?}) has a queue name")]
    StepRunWithQueue { invocation: InvocationKind },
}

impl RunQueue {
    /// The queue of a run from its invocation and the queue name of its
    /// route. An inline or database step task run has no route and no queue.
    ///
    /// Errors: [`RunQueueShapeError`] for an invocation and a queue name that
    /// disagree.
    pub fn of(
        invocation: InvocationKind,
        queue_name: Option<String>,
    ) -> Result<Self, RunQueueShapeError> {
        match (invocation, queue_name) {
            (InvocationKind::Queued, Some(name)) => Ok(Self::Named(name)),
            (InvocationKind::Queued, None) => Err(RunQueueShapeError::QueuedRunWithoutQueue),
            (InvocationKind::Inline, None) => Ok(Self::InlineStep),
            (InvocationKind::DatabaseStep, None) => Ok(Self::DatabaseStep),
            (invocation @ (InvocationKind::Inline | InvocationKind::DatabaseStep), Some(_)) => {
                Err(RunQueueShapeError::StepRunWithQueue { invocation })
            }
        }
    }

    /// The queue name, or `None` for the task run of a step, which has no
    /// queue.
    pub fn name(&self) -> Option<&str> {
        match self {
            Self::Named(name) => Some(name),
            Self::InlineStep | Self::DatabaseStep => None,
        }
    }
}

/// Immutable creation facts read from a `horsies_task_runs` partition leaf.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskRunRecord {
    pub task_run_id: Uuid,
    pub retention_class_id: i16,
    pub task_name_id: i32,
    pub task_name: String,
    pub route_id: Option<i32>,
    pub queue_id: Option<i16>,
    pub queue: RunQueue,
    pub options_id: i32,
    pub run_limit_id: Option<i32>,
    pub limit_key_digest: Option<Uuid>,
    pub priority: i16,
    pub max_attempts: i16,
    pub origin: TaskRunOrigin,
    pub invocation: InvocationKind,
    pub workflow_run_id: Option<Uuid>,
    pub step_seq: Option<i32>,
    pub hook_index: Option<i16>,
    pub sent_by_workflow_run_id: Option<Uuid>,
    pub sent_by_step_seq: Option<i32>,
    pub schedule_name_id: Option<i32>,
    /// Origin schedule fire: the name of the schedule.
    pub schedule_name: Option<String>,
    /// Origin schedule fire: the fire time, the time part of the fixed fire id.
    pub fire_time: Option<DateTime<Utc>>,
    pub fired_by: Option<ScheduleFiredBy>,
    pub fire_command_id: Option<Uuid>,
    pub skipped_before: Option<i32>,
    pub rerun_of_task_run_id: Option<Uuid>,
    pub rerun_root_task_run_id: Option<Uuid>,
    pub request_digest: Option<Uuid>,
    pub key_digest: Option<Uuid>,
    /// The idempotency key text, present exactly with `key_digest`.
    pub idempotency_key: Option<RunKeyText>,
    pub trace_id: Option<Uuid>,
    pub trace_carrier: Option<String>,
    pub sent_at: DateTime<Utc>,
    pub due_at: DateTime<Utc>,
    pub deadline: Option<DateTime<Utc>>,
    pub deadline_scope: Option<DeadlineScope>,
}

impl TaskRunRecord {
    /// Operation chain root ID: `rerun_root_task_run_id` if this run is a rerun,
    /// otherwise its own `task_run_id`.
    pub const fn chain_root_id(&self) -> Uuid {
        crate::core::task::fencing::operation_chain_root(
            self.rerun_root_task_run_id,
            self.task_run_id,
        )
    }

    /// The operation key of the run: the id of the first task run of its
    /// operation chain, as text. Equal across the retries of the run and across
    /// the reruns of its chain.
    pub fn operation_key(&self) -> String {
        self.chain_root_id().to_string()
    }
}

/// Live attempt facts read from `horsies_attempt_queue`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveAttemptFacts {
    pub state: AttemptQueueState,
    pub state_code: TaskRunStateCode,
    pub limit_place: LimitPlace,
    pub attempt: i16,
    pub claims: i16,
    pub suspect_count: i16,
    pub due_at: DateTime<Utc>,
    pub arrives_at: Option<DateTime<Utc>>,
    pub parked_at: Option<DateTime<Utc>>,
    pub claimed_at: Option<DateTime<Utc>>,
    pub begun_at: Option<DateTime<Utc>>,
    pub lease_until: Option<DateTime<Utc>>,
    pub stop_requested_at: Option<DateTime<Utc>>,
    pub stop_cause: Option<AttemptStopCause>,
    pub worker_id: Option<i32>,
    pub claim_generation: Option<i64>,
    pub limit_wait_seq: Option<i64>,
    pub deadline: Option<DateTime<Utc>>,
}

impl LiveAttemptFacts {
    /// Derives [`LimitPlace`] from `(run_limit_id, state)`.
    pub const fn derive_limit_place(
        run_limit_id: Option<i32>,
        state: AttemptQueueState,
    ) -> LimitPlace {
        if run_limit_id.is_none() {
            return LimitPlace::NoRunLimit;
        }
        match state {
            AttemptQueueState::ArrivesWhenDue => LimitPlace::ArrivesWhenDue,
            AttemptQueueState::WaitsForLimitPlace => LimitPlace::WaitsForPlace,
            AttemptQueueState::Waiting
            | AttemptQueueState::Claimed
            | AttemptQueueState::Begun
            | AttemptQueueState::Parked
            | AttemptQueueState::StopRequested => LimitPlace::HoldsPlace,
        }
    }
}

/// Terminal end facts read from a `horsies_task_run_ends` partition leaf.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskRunEndRecord {
    pub task_run_id: Uuid,
    pub retention_class_id: i16,
    pub xact_id: i64,
    pub origin: TaskRunOrigin,
    pub outcome: RunEndKind,
    pub ended_by: AttemptEndedBy,
    pub ended_at: DateTime<Utc>,
    pub final_attempt: Option<i16>,
    pub claims: Option<i16>,
    pub worker_id: Option<i32>,
    pub claim_generation: Option<i64>,
    pub claimed_at: Option<DateTime<Utc>>,
    pub began_at: Option<DateTime<Utc>>,
    pub ended_how: Option<SeatEndCode>,
    pub exit_kind: Option<ChildProcessExitKind>,
    pub exit_value: Option<i32>,
    pub error_code_id: Option<i32>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    /// Why the run ended, from its end kind and its stored error code.
    pub cause: TaskRunEndCause,
    pub result: Option<DecodedValue>,
    pub error_data: Option<DecodedValue>,
}

/// Lifecycle state of an existing task run at the read snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskRunLifecycleState {
    Live(LiveAttemptFacts),
    Ended(Box<TaskRunEndRecord>),
}

impl TaskRunLifecycleState {
    pub const fn state_code(&self) -> TaskRunStateCode {
        match self {
            Self::Live(live) => live.state_code,
            Self::Ended(_) => TaskRunStateCode::Ended,
        }
    }

    pub const fn is_ended(&self) -> bool {
        matches!(self, Self::Ended(_))
    }
}

/// Full detail snapshot of a task run (creation facts plus live or ended state).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskRunDetail {
    pub run: TaskRunRecord,
    pub state: TaskRunLifecycleState,
}

/// Status of one entry in a task run's ordered attempt history.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskAttemptEntryStatus {
    /// Currently live in `horsies_attempt_queue`.
    Live(AttemptQueueState),
    /// Began and was superseded by a retry (`horsies_task_run_superseded_attempts`).
    Superseded,
    /// Began, then the worker released it at a drain (`horsies_attempt_drain_releases`).
    /// The attempt continues.
    ReleasedAtDrain,
    /// Final attempt recorded on `horsies_task_run_ends`.
    Final(RunEndKind),
}

/// One attempt record. A drain release of an attempt comes before the later
/// entry of that same attempt. Drain rows of one attempt are in `released_at`
/// order. Later entries are in `attempt ASC` order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskRunAttemptEntry {
    pub attempt: i16,
    pub status: TaskAttemptEntryStatus,
    pub claims: i16,
    pub worker_id: Option<i32>,
    pub claim_generation: Option<i64>,
    pub claimed_at: Option<DateTime<Utc>>,
    pub began_at: Option<DateTime<Utc>>,
    pub ended_at: Option<DateTime<Utc>>,
    pub retry_due_at: Option<DateTime<Utc>>,
    pub ended_by: Option<AttemptEndedBy>,
    pub ended_how: Option<SeatEndCode>,
    pub exit_kind: Option<ChildProcessExitKind>,
    pub exit_value: Option<i32>,
    pub error_code_id: Option<i32>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    /// Why the attempt ended: the cause of its stored error code. A live
    /// attempt has none.
    pub cause: TaskRunEndCause,
    pub error_data: Option<DecodedValue>,
}

/// Result of any by-id read of a task run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskReadOutcome<T> {
    Found(T),
    Absent {
        task_run_id: Uuid,
        reason: TaskAbsenceReason,
    },
}

/// Puts each drain release before the later entry of the same attempt.
///
/// `drains` is ordered by attempt, then by release time. `attempts` is
/// ordered by attempt. A drain whose attempt is higher than every later
/// entry stays at the end. The function takes ownership of both lists.
pub(crate) fn place_drain_releases(
    drains: Vec<TaskRunAttemptEntry>,
    attempts: Vec<TaskRunAttemptEntry>,
) -> Vec<TaskRunAttemptEntry> {
    let mut placed = Vec::with_capacity(drains.len() + attempts.len());
    let mut drains = drains.into_iter();
    let mut held = drains.next();
    for entry in attempts {
        loop {
            match held {
                Some(drain) if drain.attempt <= entry.attempt => {
                    placed.push(drain);
                    held = drains.next();
                }
                other => {
                    held = other;
                    break;
                }
            }
        }
        placed.push(entry);
    }
    if let Some(drain) = held {
        placed.push(drain);
    }
    placed.extend(drains);
    placed
}

impl<T> TaskReadOutcome<T> {
    pub fn map<U>(self, f: impl FnOnce(T) -> U) -> TaskReadOutcome<U> {
        match self {
            Self::Found(value) => TaskReadOutcome::Found(f(value)),
            Self::Absent {
                task_run_id,
                reason,
            } => TaskReadOutcome::Absent {
                task_run_id,
                reason,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(attempt: i16, status: TaskAttemptEntryStatus) -> TaskRunAttemptEntry {
        TaskRunAttemptEntry {
            attempt,
            status,
            claims: 1,
            worker_id: Some(1),
            claim_generation: Some(i64::from(attempt)),
            claimed_at: None,
            began_at: None,
            ended_at: None,
            retry_due_at: None,
            ended_by: None,
            ended_how: None,
            exit_kind: None,
            exit_value: None,
            error_code_id: None,
            error_code: None,
            error_message: None,
            cause: TaskRunEndCause::NoCause,
            error_data: None,
        }
    }

    #[test]
    fn a_drain_release_is_placed_before_the_later_entry_of_its_attempt() {
        let drains = vec![
            entry(1, TaskAttemptEntryStatus::ReleasedAtDrain),
            entry(1, TaskAttemptEntryStatus::ReleasedAtDrain),
            entry(2, TaskAttemptEntryStatus::ReleasedAtDrain),
        ];
        let attempts = vec![
            entry(1, TaskAttemptEntryStatus::Superseded),
            entry(2, TaskAttemptEntryStatus::Live(AttemptQueueState::Waiting)),
        ];
        let placed = place_drain_releases(drains, attempts);
        let order: Vec<(i16, TaskAttemptEntryStatus)> =
            placed.iter().map(|row| (row.attempt, row.status)).collect();
        assert_eq!(
            order,
            vec![
                (1, TaskAttemptEntryStatus::ReleasedAtDrain),
                (1, TaskAttemptEntryStatus::ReleasedAtDrain),
                (1, TaskAttemptEntryStatus::Superseded),
                (2, TaskAttemptEntryStatus::ReleasedAtDrain),
                (2, TaskAttemptEntryStatus::Live(AttemptQueueState::Waiting)),
            ]
        );
    }
}
