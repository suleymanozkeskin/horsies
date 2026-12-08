//! 0.9.0 task run read models, leaf-named detail records, and monotonic
//! retention-loss absence classification.

use std::fmt;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::catalog::{AttemptEndedBy, LimitPlace, RunEndKind, TaskRunStateCode};
use crate::core::lifecycle::AttemptQueueState;
use crate::core::task::{DeadlineScope, InvocationKind, TaskRunOrigin};
use crate::core::value_codec::ValueErased;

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
    /// (including closed-after-purge `state = 2`), or had its leaf table absent
    /// (`42P01`): retention may have removed the run. Monotonic once entered.
    RunDroppedByRetention,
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
            Self::RunNotFoundMayStillCommit => "RUN_NOT_FOUND_MAY_STILL_COMMIT",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "RUN_NOT_FOUND" => Some(Self::RunNotFound),
            "RUN_DROPPED_BY_RETENTION" => Some(Self::RunDroppedByRetention),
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

/// One covering row observed in `horsies_partition_ranges` during absence
/// classification, together with whether probing that class's leaf table hit
/// PostgreSQL `42P01` (`undefined_table`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RangeAbsenceObservation {
    pub retention_class_id: i16,
    pub state: i16,
    pub purged_at: Option<DateTime<Utc>>,
    pub leaf_missing_42p01: bool,
}

/// Monotonically classifies an absent task run from the covering period
/// partition ranges of its UUID family (read strictly after or in the same
/// snapshot as the leaf probe):
///
/// 1. Any covering range with `state IN (3, 4, 5)` or `purged_at IS NOT NULL`
///    or whose leaf table was missing (`42P01`) ->
///    [`TaskAbsenceReason::RunDroppedByRetention`].
/// 2. Otherwise, any covering range with `state = 1` ->
///    [`TaskAbsenceReason::RunNotFoundMayStillCommit`].
/// 3. Otherwise -> [`TaskAbsenceReason::RunNotFound`].
pub fn classify_covering_ranges(ranges: &[RangeAbsenceObservation]) -> TaskAbsenceReason {
    let mut saw_open = false;
    for range in ranges {
        if matches!(range.state, 3..=5) || range.purged_at.is_some() || range.leaf_missing_42p01 {
            return TaskAbsenceReason::RunDroppedByRetention;
        }
        if range.state == 1 {
            saw_open = true;
        }
    }
    if saw_open {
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

/// Immutable creation facts read from a `horsies_task_runs` partition leaf.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskRunRecord {
    pub task_run_id: Uuid,
    pub retention_class_id: i16,
    pub task_name_id: i32,
    pub task_name: String,
    pub route_id: Option<i32>,
    pub queue_id: Option<i16>,
    pub queue_name: Option<String>,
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
    pub fired_by: Option<i16>,
    pub fire_command_id: Option<Uuid>,
    pub skipped_before: Option<i32>,
    pub rerun_of_task_run_id: Option<Uuid>,
    pub rerun_root_task_run_id: Option<Uuid>,
    pub request_digest: Option<Uuid>,
    pub key_digest: Option<Uuid>,
    pub trace_id: Option<Uuid>,
    pub trace_carrier: Option<String>,
    pub sent_at: DateTime<Utc>,
    pub due_at: DateTime<Utc>,
    pub deadline: Option<DateTime<Utc>>,
    pub deadline_scope: Option<DeadlineScope>,
}

impl TaskRunRecord {
    /// Default [`crate::ValueCodec`] root UUID for this task run:
    /// the owning workflow run for workflow-owned origins (`4, 5, 6`), or the
    /// task run's own ID for standalone/scheduled/rerun/durable-sent runs.
    pub const fn default_codec_root(&self) -> Uuid {
        match self.workflow_run_id {
            Some(wf_id) => wf_id,
            None => self.task_run_id,
        }
    }

    /// Operation chain root ID: `rerun_root_task_run_id` if this run is a rerun,
    /// otherwise its own `task_run_id`.
    pub const fn chain_root_id(&self) -> Uuid {
        match self.rerun_root_task_run_id {
            Some(root) => root,
            None => self.task_run_id,
        }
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
    pub stop_cause: Option<i16>,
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
    pub ended_how: Option<i16>,
    pub exit_kind: Option<i16>,
    pub exit_value: Option<i32>,
    pub error_code_id: Option<i32>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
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
    /// Final attempt recorded on `horsies_task_run_ends`.
    Final(RunEndKind),
}

/// One attempt record in chronological `attempt ASC` order.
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
    pub ended_how: Option<i16>,
    pub exit_kind: Option<i16>,
    pub exit_value: Option<i32>,
    pub error_code_id: Option<i32>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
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
