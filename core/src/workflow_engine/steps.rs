//! The workflow step functions of the baseline (`0005_workflow_functions.sql`)
//! on the core statement layer.
//!
//! Each workflow operation is one call of its SQL function. The function takes
//! every lock, writes every status and decides the outcome; the core binds
//! typed values and reads plain rows of built-in types into a closed outcome.
//!
//! - A step runs on the main core pool of the broker. The caller names the
//!   checkout class: producer and handle operations pass the reserve gate
//!   ([`CheckoutClass::Batch`]); the worker's per-task writes and the reaper
//!   take the reserve ([`CheckoutClass::Reserved`]).
//! - A step holds a write token of the broker handle, so a close of the
//!   broker waits for it.
//! - A failure is a [`BrokerError`]: `Statement` (the three outcomes of the
//!   statement layer), or `PoolSettings` when a closed handle cannot open its
//!   pools again. A row that breaks the outcome contract of its function is a
//!   [`StepContractError`].
//! - A step that owes child starts runs in a transaction: the step, then
//!   `horsies_workflow_child_start` for each owed child start that the unit
//!   has room for (`child_start.rs`), then the deferral of the rest back to
//!   READY with no child, then `COMMIT`. Each child that starts commits with
//!   its node and link. After the commit, the same call starts the deferred
//!   child starts in units of their own ([`start_deferred_child_starts`]).
//!   The caller names the time those units may take in sum
//!   ([`DriveBudget`]) and the fence that admits each of them
//!   ([`PassFence`]): recovery, which runs under the reaper gate, gives
//!   them one unit deadline and the fence of its pass; a producer or a
//!   worker gives them no time bound, only a count of units, and no fence
//!   ([`Unfenced`]). The fence also admits each level of a parent advance
//!   ([`advance_parents_under`]).
//! - The engine awaits a step, a run of child starts, a parent advance, a
//!   recovery pass or a recovery case through `Box::pin`. An `async fn`
//!   holds each future that it awaits inline in its own state, so the
//!   futures of nested steps add up. In a debug build, the poll function of
//!   each level also reserves stack for each future that it builds, and the
//!   deepest workflow paths needed close to the 2 MiB stack of a tokio
//!   worker or test thread. On the heap, a level holds a pointer to the
//!   future of the level below. `port_tests/stack_margin.rs` runs the
//!   deepest paths on a thread with a 1.5 MiB stack in a debug build.

use std::collections::HashMap;
use std::fmt::Debug;
use std::time::Duration;

use uuid::Uuid;

use crate::broker::core_rows::{column, one_row, query_in, query_on, roll_back, RowDecodeError};
use crate::broker::release_line::{classify_producer_failure, RELEASE_LINE};
use crate::broker::{BrokerError, PostgresBroker};
use crate::core::workflow::node::SubWorkflowParameters;
use crate::core::workflow::spec::MAX_WORKFLOW_NODES;
use crate::db::{
    BoundStatement, CheckoutClass, CorePool, IsolationLevel, NotSentCause, ParameterType,
    PooledConnection, Row, StatementFailure, TypedStatement, WorkDeadline,
};
use crate::worker::recovery::fence::{Fenced, PassFence, PassUnit, Unfenced};
use crate::workflow_engine::child_spec::ChildSpecSource;
use crate::workflow_engine::child_start::{
    run_child_starts, ChildStartsFailure, DeferredChildStarts, DeferredWorkflowNodes,
    CHILD_START_WINDOW_DIVISOR,
};
use crate::workflow_engine::error::WorkflowError;
use crate::workflow_engine::recovery::{EnqueueReadyDisposition, NODES_ENQUEUE_READY};
use crate::workflow_engine::start::MAX_SUBWORKFLOW_DEPTH;

// ---------------------------------------------------------------------------
// Statements
// ---------------------------------------------------------------------------

/// `horsies_workflow_pause(workflow_id, release_line)`: pauses a RUNNING
/// workflow and its RUNNING descendants, abandons the CLAIMED tasks behind
/// their live nodes and puts those nodes back to READY, in one statement. The
/// release line of the build ([`RELEASE_LINE`]) is checked first.
pub(crate) static PAUSE: TypedStatement = TypedStatement::new(
    "horsies_workflow_pause",
    "SELECT outcome, paused_workflow_ids, abandoned_task_ids
     FROM horsies_workflow_pause($1, $2)",
    &[ParameterType::Uuid, ParameterType::Int4],
);

/// `horsies_workflow_cancel(workflow_id, release_line)`: cancels a workflow
/// tree, the tasks behind its ENQUEUED nodes, and skips its waiting nodes, in
/// one statement. The release line of the build ([`RELEASE_LINE`]) is checked
/// first.
pub(crate) static CANCEL: TypedStatement = TypedStatement::new(
    "horsies_workflow_cancel",
    "SELECT outcome, cancelled_workflow_ids, cancelled_task_ids
     FROM horsies_workflow_cancel($1, $2)",
    &[ParameterType::Uuid, ParameterType::Int4],
);

/// The columns that the core reads from a row of `horsies_workflow_step_row`:
/// the `OUTCOME` columns, the `CHILD_START` columns that the host build of a
/// child reads (`workflow_name`: the name of the parent workflow), and the
/// `SOURCE` columns that its `args_from` members take.
macro_rules! step_row_select {
    ($call:literal) => {
        concat!(
            "SELECT row_kind, disposition, workflow_id, workflow_name, ",
            "advance_child_workflow_id, detail, task_index, node_input, args_from, ",
            "sub_workflow_name, sub_definition_key, sub_workflow_params, parent_depth, ",
            "source_task_index, source_node_id, source_status, source_task_name, ",
            "source_definition_key, source_result FROM ",
            $call
        )
    };
}
pub(crate) use step_row_select;

/// `horsies_workflow_node_finish(task_id, wake, dependents)`: phase 2 of a
/// finished workflow task. Parameters: the task id, whether the statement
/// sends the capacity wake of the task's queue, and [`Dependents`].
pub(crate) static NODE_FINISH: TypedStatement = TypedStatement::new(
    "horsies_workflow_node_finish",
    step_row_select!("horsies_workflow_node_finish($1, $2, $3)"),
    &[
        ParameterType::Uuid,
        ParameterType::Bool,
        ParameterType::Text,
    ],
);

/// `horsies_workflow_child_finish(child_workflow_id)`: advances the parent
/// node of a terminal child workflow, one level.
pub(crate) static CHILD_FINISH: TypedStatement = TypedStatement::new(
    "horsies_workflow_child_finish",
    step_row_select!("horsies_workflow_child_finish($1)"),
    &[ParameterType::Uuid],
);

/// `horsies_workflow_phase2_recover(task_id, attempt_bound)`: phase-2
/// recovery of one record, in the caller's transaction. A retaining
/// disposition adds one attempt to the record and, at the bound, quarantines
/// its evidence (`detail`: the verdict).
pub(crate) static PHASE2_RECOVER: TypedStatement = TypedStatement::new(
    "horsies_workflow_phase2_recover",
    step_row_select!("horsies_workflow_phase2_recover($1, $2)"),
    &[ParameterType::Uuid, ParameterType::Int4],
);

/// `horsies_workflow_resume(workflow_id, release_line)`: resumes a PAUSED
/// workflow tree, in the caller's transaction. The release line of the build
/// ([`RELEASE_LINE`]) is checked first.
pub(crate) static RESUME: TypedStatement = TypedStatement::new(
    "horsies_workflow_resume",
    step_row_select!("horsies_workflow_resume($1, $2)"),
    &[ParameterType::Uuid, ParameterType::Int4],
);

/// The SQL value of the release line of this build, bound by reference.
static PRODUCER_RELEASE_LINE: i32 = RELEASE_LINE.as_sql();

// ---------------------------------------------------------------------------
// Outcomes
// ---------------------------------------------------------------------------

/// A row of a step function that does not have the shape of its function's
/// outcome contract: the core and the installed baseline disagree. Not
/// retryable: the same call meets it again.
#[derive(Debug, thiserror::Error)]
pub enum StepContractError {
    /// The function returned no row where its contract requires one, or a
    /// column is missing or does not decode into its Rust type (a NULL where
    /// the outcome requires a value included).
    #[error(transparent)]
    Row(#[from] RowDecodeError),
    /// The outcome text is outside the closed set of the function.
    #[error("`{function}` returned the outcome {outcome:?}, which is outside its contract")]
    UnknownOutcome {
        function: &'static str,
        outcome: String,
    },
    /// A step row has a `row_kind` other than `OUTCOME`, `CHILD_START` and
    /// `SOURCE`.
    #[error("`{function}` returned a row of kind {row_kind:?}, which is outside its contract")]
    UnknownRowKind {
        function: &'static str,
        row_kind: String,
    },
    /// A step call returned `count` `OUTCOME` rows; its contract is exactly
    /// one.
    #[error("`{function}` returned {count} OUTCOME rows; its contract is exactly one")]
    OutcomeRows {
        function: &'static str,
        count: usize,
    },
    /// A step that ran alone in autocommit returned owed child starts. Its
    /// form owes none: the function refuses a child start for a node whose
    /// stored fact says that no sub-workflow node is below it. The step
    /// committed.
    #[error(
        "`{function}` ran in autocommit and returned {count} owed child starts, \
         which commit only inside a transaction"
    )]
    ChildStartsInAutocommit {
        function: &'static str,
        count: usize,
    },
    /// A drive of parent advances did not end within `bound` levels
    /// ([`MAX_PARENT_ADVANCES`]). The levels it ran committed; workflow
    /// recovery advances the rest.
    #[error("a drive of parent advances did not end within {bound} levels")]
    ParentChainTooLong { bound: usize },
}

/// The disposition text of a step function's `OUTCOME` row, as a closed
/// type.
pub(crate) trait StepDisposition: Sized {
    /// The disposition that `text` names, or `None` outside the function's
    /// set.
    fn from_text(text: &str) -> Option<Self>;
}

/// Whether `horsies_workflow_node_finish` reads the dependents of the node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Dependents {
    /// Phase 1 reported that no node depends on this node: the function
    /// promotes nothing (`NONE`).
    NoneToRead,
    /// The function reads the dependents and promotes them (`READ`).
    Read,
}

impl Dependents {
    /// The value the function takes.
    pub(crate) fn as_sql(self) -> &'static str {
        match self {
            Self::NoneToRead => "NONE",
            Self::Read => "READ",
        }
    }
}

/// Why `horsies_workflow_node_apply` kept a phase-2 record and wrote nothing:
/// the stored result did not pass its check. Public through
/// `WorkflowTaskCompletionError::RecordKept`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceFailure {
    /// No history row at the locator and no quarantine copy (`SOURCE_ABSENT`).
    Absent,
    /// The source row belongs to another task (`SOURCE_STATE_CONFLICT`).
    StateConflict,
    /// The history schema version differs (`SOURCE_VERSION_CONFLICT`).
    VersionConflict,
    /// The digest of the stored bytes differs (`SOURCE_DIGEST_MISMATCH`).
    DigestMismatch,
}

impl SourceFailure {
    /// The disposition text.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Absent => "SOURCE_ABSENT",
            Self::StateConflict => "SOURCE_STATE_CONFLICT",
            Self::VersionConflict => "SOURCE_VERSION_CONFLICT",
            Self::DigestMismatch => "SOURCE_DIGEST_MISMATCH",
        }
    }
}

/// The disposition of `horsies_workflow_node_finish` and
/// `horsies_workflow_phase2_recover` (the dispositions of
/// `horsies_workflow_node_apply`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NodeFinishDisposition {
    /// The node was written and the workflow is live: the failure policy,
    /// promotion and completion ran.
    Applied,
    /// The node was written; the workflow had ended, so nothing more ran.
    AppliedWorkflowEnded,
    /// The node was terminal already (a replay): nothing written.
    AlreadyApplied,
    /// No phase-2 record, and the node is not terminal: nothing written.
    PendingAbsent,
    /// The stored result did not pass its check: nothing written, the record
    /// is kept for phase-2 recovery.
    Retained(SourceFailure),
}

impl StepDisposition for NodeFinishDisposition {
    fn from_text(text: &str) -> Option<Self> {
        match text {
            "APPLIED" => Some(Self::Applied),
            "APPLIED_WORKFLOW_ENDED" => Some(Self::AppliedWorkflowEnded),
            "ALREADY_APPLIED" => Some(Self::AlreadyApplied),
            "PENDING_ABSENT" => Some(Self::PendingAbsent),
            "SOURCE_ABSENT" => Some(Self::Retained(SourceFailure::Absent)),
            "SOURCE_STATE_CONFLICT" => Some(Self::Retained(SourceFailure::StateConflict)),
            "SOURCE_VERSION_CONFLICT" => Some(Self::Retained(SourceFailure::VersionConflict)),
            "SOURCE_DIGEST_MISMATCH" => Some(Self::Retained(SourceFailure::DigestMismatch)),
            _ => None,
        }
    }
}

/// The disposition of `horsies_workflow_child_finish`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ChildFinishDisposition {
    /// The parent node was written, then the parent's progression ran.
    Applied,
    /// The parent node was terminal already: nothing written.
    AlreadyApplied,
    /// No workflow has the child id: nothing written.
    ChildAbsent,
    /// The workflow has no parent: nothing written.
    NotAChild,
    /// The child is not terminal (`detail`: its status): nothing written.
    ChildNotTerminal,
    /// The parent workflow row is gone: nothing written.
    ParentAbsent,
}

impl StepDisposition for ChildFinishDisposition {
    fn from_text(text: &str) -> Option<Self> {
        match text {
            "APPLIED" => Some(Self::Applied),
            "ALREADY_APPLIED" => Some(Self::AlreadyApplied),
            "CHILD_ABSENT" => Some(Self::ChildAbsent),
            "NOT_A_CHILD" => Some(Self::NotAChild),
            "CHILD_NOT_TERMINAL" => Some(Self::ChildNotTerminal),
            "PARENT_ABSENT" => Some(Self::ParentAbsent),
            _ => None,
        }
    }
}

/// The disposition of `horsies_workflow_resume`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResumeDisposition {
    /// The workflow and its PAUSED descendants are RUNNING.
    Resumed,
    /// The workflow exists and is not PAUSED (`detail`: its status); nothing
    /// written.
    NotPaused,
    /// No workflow has this id; nothing written.
    NotFound,
}

impl StepDisposition for ResumeDisposition {
    fn from_text(text: &str) -> Option<Self> {
        match text {
            "RESUMED" => Some(Self::Resumed),
            "NOT_PAUSED" => Some(Self::NotPaused),
            "NOT_FOUND" => Some(Self::NotFound),
            _ => None,
        }
    }
}

/// Whether a step ended a child workflow whose parent node must advance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ParentAdvance {
    /// The step ended no child workflow that has a parent.
    NotOwed,
    /// The step ended this child workflow. Its parent node advances after the
    /// commit, one transaction per level ([`advance_parents`]).
    Owed { child_workflow_id: Uuid },
}

/// The `OUTCOME` row of a step call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StepOutcome<D> {
    pub(crate) disposition: D,
    pub(crate) parent_advance: ParentAdvance,
    /// The function's diagnostic text: an observed status, a stored name, or
    /// a quarantine verdict, by function and disposition.
    pub(crate) detail: Option<String>,
}

/// A terminal dependency of an owed child start (a `SOURCE` row): the stored
/// result that an `args_from` member naming it takes, with the names that
/// the member's wrap carries (`source_task_name`, `source_definition_key`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildStartSource {
    /// The index of the dependency node.
    pub task_index: i32,
    /// The node id of the dependency node; `None` for a node stored without
    /// one. The missing-result entry of a member names the node by it
    /// ([`crate::workflow_engine::args_merge::missing_result_error`]).
    pub node_id: Option<String>,
    /// Its status: `COMPLETED`, `FAILED` or `SKIPPED`.
    pub status: String,
    /// The task name of the dependency node.
    pub task_name: String,
    /// The definition key of a sub-workflow dependency; `None` for a task
    /// node.
    pub definition_key: Option<String>,
    /// Its stored result text, copied; `None` when the node stores none.
    pub result: Option<String>,
}

/// A sub-workflow node that a step promoted and whose child start is owed in
/// the step's transaction: a `CHILD_START` row and its `SOURCE` rows. The
/// node is ENQUEUED with no child.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OwedChildStart {
    /// The parent workflow.
    pub(crate) workflow_id: Uuid,
    /// The name of the parent workflow. The node errors of a child that
    /// cannot start name the workflow by it (Python's `parent_workflow_name`,
    /// `core/workflows/engine.py:1014-1016`).
    pub(crate) workflow_name: String,
    /// The sub-workflow node.
    pub(crate) task_index: i32,
    /// The node's stored input, as the client encoded it.
    pub(crate) node_input: String,
    /// The node's `args_from` as JSON text (member name to dependency
    /// index); `None` when it has none.
    pub(crate) args_from: Option<String>,
    /// The name of the child workflow; `None` when the row stores none.
    pub(crate) sub_workflow_name: Option<String>,
    /// The definition key that resolves the child; `None` when the row
    /// stores none (the load then fails the node).
    pub(crate) sub_definition_key: Option<String>,
    /// The params choice that the client set on the node.
    pub(crate) sub_workflow_params: SubWorkflowParameters,
    /// The depth of the parent workflow.
    pub(crate) parent_depth: i32,
    /// The terminal dependencies of the node.
    pub(crate) sources: Vec<ChildStartSource>,
}

/// The rows of one step call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StepRows<D> {
    pub(crate) outcome: StepOutcome<D>,
    pub(crate) owed_child_starts: Vec<OwedChildStart>,
}

/// The child workflows that committed steps ended and whose parent nodes
/// advance after the commit ([`advance_parents`]), each named once, in the
/// order the rows named them. Empty when none is owed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct OwedParentAdvances {
    child_workflow_ids: Vec<Uuid>,
}

impl OwedParentAdvances {
    /// The advance that one `OUTCOME` row names.
    pub(crate) fn of(advance: ParentAdvance) -> Self {
        let mut owed = Self::default();
        owed.add(advance);
        owed
    }

    /// Adds the advance that an `OUTCOME` row names, unless it is named
    /// already.
    pub(crate) fn add(&mut self, advance: ParentAdvance) {
        match advance {
            ParentAdvance::NotOwed => {}
            ParentAdvance::Owed { child_workflow_id } => {
                if !self.child_workflow_ids.contains(&child_workflow_id) {
                    self.child_workflow_ids.push(child_workflow_id);
                }
            }
        }
    }

    /// Adds every advance of `other` that is not named already.
    pub(crate) fn extend(&mut self, other: OwedParentAdvances) {
        for child_workflow_id in other.child_workflow_ids {
            self.add(ParentAdvance::Owed { child_workflow_id });
        }
    }

    /// The owed advances, in order.
    pub(crate) fn child_workflow_ids(&self) -> &[Uuid] {
        &self.child_workflow_ids
    }

    /// Whether no advance is owed.
    pub(crate) fn is_empty(&self) -> bool {
        self.child_workflow_ids.is_empty()
    }
}

/// A step that committed in its transaction, then the units after the
/// commit that started the child starts it deferred
/// ([`start_deferred_child_starts`]; their outcome is logged).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CommittedStep<D> {
    /// The disposition of the step's `OUTCOME` row.
    pub(crate) disposition: D,
    /// The detail of the step's `OUTCOME` row.
    pub(crate) detail: Option<String>,
    /// The advances that the step, its child starts and the committed units
    /// after it owe after their commits.
    pub(crate) parent_advances: OwedParentAdvances,
}

/// One unit that committed: the `OUTCOME` row of its statement, the
/// advances that it owes after the commit, and the owed child starts that
/// it wrote back to READY with no child.
#[derive(Debug)]
struct UnitCommitted<D> {
    disposition: D,
    detail: Option<String>,
    parent_advances: OwedParentAdvances,
    deferred: DeferredChildStarts,
}

/// The most units that one drive of deferred child starts runs after a
/// commit ([`start_deferred_child_starts`]). Each unit starts at least one
/// child or ends one chunk, so a fan-out of [`MAX_WORKFLOW_NODES`] nodes
/// needs far fewer units. A drive at the bound leaves the rest READY with
/// no child, for workflow recovery (case 1.5).
pub(crate) const MAX_DEFERRED_CHILD_START_UNITS: usize = MAX_WORKFLOW_NODES;

/// The time that the units after a commit may take in sum
/// ([`start_deferred_child_starts`]). With each budget, at most
/// [`MAX_DEFERRED_CHILD_START_UNITS`] units run after a step, and each unit
/// has a deadline of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DriveBudget {
    /// No time bound on the sum: the call that ran the step returns after
    /// its last unit. For the calls that have no deadline of their own: a
    /// producer start or resume, a worker's phase 2, and the parent advances
    /// after them.
    UnitCountOnly,
    /// One unit deadline of the main pool, from the start of the units
    /// ([`CorePool::worker_parent_work_bound`]). A unit starts only while
    /// more than `1 / CHILD_START_WINDOW_DIVISOR` of the budget is left
    /// ([`drive_room`]), and its deadline ends by the end of the budget. The
    /// nodes left stay READY with no child; recovery case 1.5 starts them.
    /// For recovery: workflow recovery, phase-2 recovery and the parent
    /// advances after their candidates. The reaper runs them under its
    /// gate, and every other worker skips its pass while the gate is held.
    OneUnitDeadline,
}

/// The time of one drive of deferred child starts.
#[derive(Debug, Clone, Copy)]
enum DriveClock {
    /// No time bound: each unit has a whole unit deadline.
    UnitCountOnly,
    /// The budget: one unit deadline of the main pool, built at the start of
    /// the drive. No statement runs under it; the deadline of each unit ends
    /// by its end.
    Budget(WorkDeadline),
}

/// The deadline of one unit of a step or of a drive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UnitDeadline {
    /// One unit deadline of the main pool, from the start of the unit
    /// ([`CorePool::worker_parent_work_deadline`]).
    Whole,
    /// One unit deadline of the main pool, or `budget_left` when that is
    /// shorter ([`CorePool::worker_parent_work_deadline_within`]).
    WithinBudget { budget_left: Duration },
}

/// Whether a drive with a time budget starts its next unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DriveRoom {
    /// The drive starts its next unit with `budget_left` of its budget.
    Unit { budget_left: Duration },
    /// `1 / CHILD_START_WINDOW_DIVISOR` of the budget or less is left.
    BudgetUsed,
}

/// The room of a drive that has `left` of its `budget` (`None`: the budget
/// ended). A further unit starts only while more than
/// `1 / CHILD_START_WINDOW_DIVISOR` of the budget is left, so that each unit
/// that starts has more than that share of one unit deadline. Pure.
pub(crate) fn drive_room(left: Option<Duration>, budget: Duration) -> DriveRoom {
    match left {
        Some(budget_left) if budget_left > budget / CHILD_START_WINDOW_DIVISOR => {
            DriveRoom::Unit { budget_left }
        }
        Some(_) | None => DriveRoom::BudgetUsed,
    }
}

/// What a drive does before its next chunk. `R`: the refusal of the fence
/// of the drive.
#[derive(Debug)]
enum NextUnit<R> {
    /// Run the unit of the chunk with this deadline.
    Run(UnitDeadline),
    /// Stop: the chunk and the nodes after it stay READY with no child.
    Stop(LeftReadyCause<R>),
}

/// The next step of a drive that ran `units` units, with at most
/// `unit_bound` units and the time of `clock`. Reads the clock of a budget.
fn next_unit<R>(units: usize, unit_bound: usize, clock: DriveClock) -> NextUnit<R> {
    match (units < unit_bound, clock) {
        (false, _) => NextUnit::Stop(LeftReadyCause::DriveBound { bound: unit_bound }),
        (true, DriveClock::UnitCountOnly) => NextUnit::Run(UnitDeadline::Whole),
        (true, DriveClock::Budget(budget)) => match drive_room(budget.left(), budget.bound()) {
            DriveRoom::Unit { budget_left } => {
                NextUnit::Run(UnitDeadline::WithinBudget { budget_left })
            }
            DriveRoom::BudgetUsed => NextUnit::Stop(LeftReadyCause::BudgetUsed {
                budget: budget.bound(),
            }),
        },
    }
}

/// [`next_unit`], then the admission of the unit at `fence` as worker
/// parent work ([`PassUnit::WorkerParentWork`]): each unit of a drive has a
/// deadline of at most one unit deadline. A refused unit stops the drive
/// ([`LeftReadyCause::FenceRefused`]). Reads the clock.
fn next_admitted_unit<F: PassFence>(
    units: usize,
    unit_bound: usize,
    clock: DriveClock,
    fence: &F,
) -> NextUnit<F::Refusal> {
    match next_unit(units, unit_bound, clock) {
        NextUnit::Run(unit_deadline) => match fence.admit(PassUnit::WorkerParentWork) {
            Ok(()) => NextUnit::Run(unit_deadline),
            Err(refusal) => NextUnit::Stop(LeftReadyCause::FenceRefused(refusal)),
        },
        NextUnit::Stop(cause) => NextUnit::Stop(cause),
    }
}

/// The clock of a drive with `budget`, from now: for
/// [`DriveBudget::OneUnitDeadline`], the deadline of one unit of the main
/// pool.
///
/// Errors: [`BrokerError::PoolSettings`] when a closed handle cannot open
/// its pools again.
fn drive_clock(broker: &PostgresBroker, budget: DriveBudget) -> Result<DriveClock, BrokerError> {
    match budget {
        DriveBudget::UnitCountOnly => Ok(DriveClock::UnitCountOnly),
        DriveBudget::OneUnitDeadline => Ok(DriveClock::Budget(
            broker
                .core_pools_for_read()?
                .main()
                .worker_parent_work_deadline(),
        )),
    }
}

/// What the units after a commit did with the child starts that the
/// committed units deferred. `R`: the refusal of the fence of the drive.
#[derive(Debug)]
pub(crate) enum DeferredChildStartsOutcome<R> {
    /// No unit deferred a child start.
    NoneDeferred,
    /// The drive ran `units` units after the commit, and no deferred child
    /// start is left to it: each started, failed its node, or was taken by
    /// another unit, a pause or an end.
    AllRan { units: usize },
    /// A unit after the commit failed, the drive reached its bound of units
    /// or its time budget, or the fence refused its next unit. The drive did
    /// not start `nodes` deferred nodes: they are READY with no child,
    /// except the chunk of a failed unit whose `COMMIT` outcome is unknown.
    /// Workflow recovery (case 1.5) or a resume starts them.
    LeftReady {
        nodes: usize,
        cause: LeftReadyCause<R>,
    },
}

/// Why a drive of deferred child starts ended with nodes left. `R`: the
/// refusal of the fence of the drive.
#[derive(Debug)]
pub(crate) enum LeftReadyCause<R> {
    /// A unit after the commit failed: nothing of it committed, or its
    /// `COMMIT` outcome is unknown.
    UnitFailed(Box<WorkflowError>),
    /// The drive ran its bound of units ([`MAX_DEFERRED_CHILD_START_UNITS`]
    /// after a step).
    DriveBound { bound: usize },
    /// The drive used its time budget of `budget`
    /// ([`DriveBudget::OneUnitDeadline`], [`drive_room`]).
    BudgetUsed { budget: Duration },
    /// The fence of the reaper pass refused the next unit with this refusal
    /// ([`PassFence::admit`]): the unit does not end before the lease of the
    /// gate. The unit did not run. A drive with no fence ([`Unfenced`]) has
    /// no value of this variant.
    FenceRefused(R),
}

/// The advances that the units of a drive owe after their commits, and
/// what the drive did. `R`: the refusal of the fence of the drive.
#[derive(Debug)]
pub(crate) struct DeferredDrive<R> {
    pub(crate) parent_advances: OwedParentAdvances,
    pub(crate) outcome: DeferredChildStartsOutcome<R>,
}

/// A parent advance failed at the level of `failed_child_workflow_id`. The
/// levels before it committed; that level wrote nothing, or its outcome is
/// unknown. `owed_after` are the advances still owed after it.
#[derive(Debug)]
pub(crate) struct ParentAdvanceFailure {
    pub(crate) failed_child_workflow_id: Uuid,
    pub(crate) owed_after: OwedParentAdvances,
    pub(crate) error: Box<WorkflowError>,
}

impl ParentAdvanceFailure {
    /// Every advance still owed, the failed level first: what a retry runs.
    pub(crate) fn still_owed(&self) -> OwedParentAdvances {
        let mut owed = OwedParentAdvances::of(ParentAdvance::Owed {
            child_workflow_id: self.failed_child_workflow_id,
        });
        owed.extend(self.owed_after.clone());
        owed
    }
}

/// The most parent advance levels that one drive of [`advance_parents`]
/// runs: the levels of a tree, depth 0 to [`MAX_SUBWORKFLOW_DEPTH`]. A drive
/// that reaches the bound with an advance still owed fails closed
/// ([`StepContractError::ParentChainTooLong`]) and leaves the rest to
/// workflow recovery (case 1.6: a terminal child under a live parent node).
pub(crate) const MAX_PARENT_ADVANCES: usize = MAX_SUBWORKFLOW_DEPTH as usize + 1;

/// The parent advances of one drive of [`advance_parents`]: a stack whose
/// next advance is the last element, and the count of levels run.
#[derive(Debug)]
struct ParentAdvanceDrive {
    pending: Vec<Uuid>,
    levels: usize,
}

impl ParentAdvanceDrive {
    fn new(owed: &OwedParentAdvances) -> Self {
        Self {
            pending: owed.child_workflow_ids().iter().rev().copied().collect(),
            levels: 0,
        }
    }

    /// The next advance to run; `None` when none is owed. With
    /// [`MAX_PARENT_ADVANCES`] levels run and one more owed:
    /// [`StepContractError::ParentChainTooLong`] at that advance.
    fn next(&mut self) -> Result<Option<Uuid>, ParentAdvanceFailure> {
        let Some(child_workflow_id) = self.pending.pop() else {
            return Ok(None);
        };
        match self.levels < MAX_PARENT_ADVANCES {
            true => {
                self.levels += 1;
                Ok(Some(child_workflow_id))
            }
            false => Err(self.failure(
                child_workflow_id,
                StepContractError::ParentChainTooLong {
                    bound: MAX_PARENT_ADVANCES,
                }
                .into(),
            )),
        }
    }

    /// Adds the advances that a level owes; they run before the rest.
    fn push(&mut self, owed: &OwedParentAdvances) {
        self.pending
            .extend(owed.child_workflow_ids().iter().rev().copied());
    }

    /// The failure of the level at `failed_child_workflow_id`, with the
    /// advances still owed after it.
    fn failure(
        &mut self,
        failed_child_workflow_id: Uuid,
        error: WorkflowError,
    ) -> ParentAdvanceFailure {
        ParentAdvanceFailure {
            failed_child_workflow_id,
            owed_after: owed_from_stack(std::mem::take(&mut self.pending)),
            error: Box::new(error),
        }
    }
}

/// What `horsies_workflow_pause` did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PauseOutcome {
    /// The workflow and its RUNNING descendants are PAUSED (the root first).
    /// The CLAIMED tasks behind their live nodes were abandoned, and those
    /// nodes are READY with no task.
    Paused {
        paused_workflow_ids: Vec<Uuid>,
        abandoned_task_ids: Vec<Uuid>,
    },
    /// The workflow exists and is not RUNNING. Nothing was written.
    NotRunning,
    /// No workflow has this id. Nothing was written.
    NotFound,
}

/// What `horsies_workflow_cancel` did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CancelOutcome {
    /// The workflow and its PENDING, RUNNING and PAUSED descendants are
    /// CANCELLED (the root first). The tasks behind their ENQUEUED nodes moved
    /// to history as cancelled; their waiting nodes are SKIPPED.
    Cancelled {
        cancelled_workflow_ids: Vec<Uuid>,
        cancelled_task_ids: Vec<Uuid>,
    },
    /// The workflow is COMPLETED, FAILED, CANCELLED or EXPIRED. Nothing was
    /// written.
    NotCancellable,
    /// No workflow has this id. Nothing was written.
    NotFound,
}

// ---------------------------------------------------------------------------
// Operations
// ---------------------------------------------------------------------------

/// Pauses a workflow tree in one statement in autocommit, as producer work
/// ([`run_producer_write_alone`]).
///
/// Errors: [`WorkflowError::Broker`] when the statement failed (nothing of it
/// committed, or its outcome is unknown: `OutcomeUnknown`;
/// `ReleaseLineNewer` when the database admits a newer release line,
/// `ReleaseLineSuperseded` when an advance away from this build's line
/// migrates (also when the advance dropped the function that this build
/// calls);
/// `ReleaseLineNotYetAdvanced` when it admits an older one or the advance
/// migrations run; `HR001` or `55H02` when the line read failed); [`WorkflowError::StepContract`] for a
/// row outside the function's contract. Does not check the client family;
/// the caller does.
pub(crate) async fn pause(
    broker: &PostgresBroker,
    workflow_id: Uuid,
) -> Result<PauseOutcome, WorkflowError> {
    let rows = run_producer_write_alone(
        broker,
        &PAUSE
            .bind()
            .value(&workflow_id)
            .value(&PRODUCER_RELEASE_LINE)
            .finish(),
    )
    .await?;
    Ok(pause_outcome(rows)?)
}

/// Cancels a workflow tree in one statement in autocommit, as producer work
/// ([`run_producer_write_alone`]).
///
/// Errors as [`pause`]. Does not check the client family; the caller does.
pub(crate) async fn cancel(
    broker: &PostgresBroker,
    workflow_id: Uuid,
) -> Result<CancelOutcome, WorkflowError> {
    let rows = run_producer_write_alone(
        broker,
        &CANCEL
            .bind()
            .value(&workflow_id)
            .value(&PRODUCER_RELEASE_LINE)
            .finish(),
    )
    .await?;
    Ok(cancel_outcome(rows)?)
}

/// Resumes a workflow tree in a transaction with its owed child starts, as
/// producer work ([`run_producer_write_in_transaction`]). Errors as
/// [`run_in_transaction`], with the release line errors of [`pause`].
pub(crate) async fn resume(
    broker: &PostgresBroker,
    workflow_id: Uuid,
    build: &dyn ChildSpecSource,
) -> Result<CommittedStep<ResumeDisposition>, WorkflowError> {
    Box::pin(run_producer_write_in_transaction(
        broker,
        &RESUME
            .bind()
            .value(&workflow_id)
            .value(&PRODUCER_RELEASE_LINE)
            .finish(),
        build,
    ))
    .await
}

/// Phase 2 of a finished workflow task in one statement in autocommit, on the
/// worker reserve ([`CheckoutClass::Reserved`]): the form for a node whose
/// phase-1 outcome says the step owes no child start.
///
/// `wake`: the statement sends the capacity wake of the task's queue
/// (`task_queue_<queue>`, payload `capacity`), delivered at its commit.
///
/// Errors: [`WorkflowError::Broker`] when the statement failed (nothing of it
/// committed, or `OutcomeUnknown`); [`WorkflowError::StepContract`] for a row
/// outside the contract, including owed child starts
/// ([`StepContractError::ChildStartsInAutocommit`]; the step committed).
pub(crate) async fn node_finish_alone(
    broker: &PostgresBroker,
    task_id: Uuid,
    wake: bool,
    dependents: Dependents,
) -> Result<StepOutcome<NodeFinishDisposition>, WorkflowError> {
    let dependents_text = dependents.as_sql();
    let rows = run_alone(
        broker,
        CheckoutClass::Reserved,
        &NODE_FINISH
            .bind()
            .value(&task_id)
            .value(&wake)
            .value(&dependents_text)
            .finish(),
    )
    .await?;
    let step = step_rows::<NodeFinishDisposition>(&rows, &NODE_FINISH)?;
    match step.owed_child_starts.len() {
        0 => Ok(step.outcome),
        count => Err(StepContractError::ChildStartsInAutocommit {
            function: NODE_FINISH.name(),
            count,
        }
        .into()),
    }
}

/// Phase 2 of a finished workflow task in a transaction, on the worker
/// reserve: `BEGIN`, the step with the dependents read, one
/// `horsies_workflow_child_start` per owed child start, `COMMIT`. The form
/// for a node from which a sub-workflow node is reachable, and for a phase 2
/// whose phase-1 outcome is not at hand. The units after the commit have
/// no time bound ([`DriveBudget::UnitCountOnly`]): a phase 2 has no deadline
/// of its own, and it runs after the seat of its task is free.
///
/// Errors as [`run_in_transaction`].
pub(crate) async fn node_finish_in_transaction(
    broker: &PostgresBroker,
    task_id: Uuid,
    wake: bool,
    build: &dyn ChildSpecSource,
) -> Result<CommittedStep<NodeFinishDisposition>, WorkflowError> {
    let dependents_text = Dependents::Read.as_sql();
    Box::pin(run_in_transaction(
        broker,
        CheckoutClass::Reserved,
        &NODE_FINISH
            .bind()
            .value(&task_id)
            .value(&wake)
            .value(&dependents_text)
            .finish(),
        build,
        DriveBudget::UnitCountOnly,
    ))
    .await
}

/// Phase-2 recovery of one record in a transaction, on the reserve
/// ([`CheckoutClass::Reserved`], the reaper's class): `BEGIN`,
/// `horsies_workflow_phase2_recover` (the body of the node finish with no
/// wake and the dependents read), one `horsies_workflow_child_start` per
/// owed child start, `COMMIT`. `attempt_bound` is the quarantine bound of a
/// retaining record (3 to 1000; the function refuses others with 22023).
/// The units after the commit take at most one unit deadline in sum
/// ([`DriveBudget::OneUnitDeadline`]): the reaper runs the record under its
/// gate, and `fence` admits each of them ([`start_deferred_child_starts`]).
///
/// Errors as [`run_in_transaction`].
pub(crate) async fn phase2_recover<F: PassFence>(
    broker: &PostgresBroker,
    task_id: Uuid,
    attempt_bound: i32,
    build: &dyn ChildSpecSource,
    fence: &F,
) -> Result<CommittedStep<NodeFinishDisposition>, WorkflowError> {
    Box::pin(run_in_transaction_under(
        broker,
        CheckoutClass::Reserved,
        &PHASE2_RECOVER
            .bind()
            .value(&task_id)
            .value(&attempt_bound)
            .finish(),
        build,
        DriveBudget::OneUnitDeadline,
        fence,
    ))
    .await
}

/// [`advance_parents_under`] with no fence: every level runs.
///
/// Errors: as [`advance_parents_under`].
pub(crate) async fn advance_parents(
    broker: &PostgresBroker,
    class: CheckoutClass,
    owed: OwedParentAdvances,
    build: &dyn ChildSpecSource,
    budget: DriveBudget,
) -> Result<(), ParentAdvanceFailure> {
    Box::pin(advance_parents_under(
        broker, class, owed, build, budget, &Unfenced,
    ))
    .await
    .map(Fenced::ran)
}

/// Advances the parent nodes above child workflows that committed steps
/// ended: `horsies_workflow_child_finish`, one transaction per level (with
/// the child starts that the level owes), while the levels name further
/// ended children.
///
/// The owed advances run in order; the advances that a level owes run
/// before the next advance of the list. At most [`MAX_PARENT_ADVANCES`]
/// levels run ([`ParentAdvanceDrive`]). `fence` admits each level as worker
/// parent work ([`PassUnit::WorkerParentWork`]) before it runs. The units
/// after the commit of each level take `budget` ([`DriveBudget`]), the
/// budget of the caller, and `fence` admits each of them.
///
/// A refused level ends the drive with [`Fenced::Stopped`]: the levels
/// before it committed; the refused level and the advances after it did not
/// run. Each of their children stays terminal under a live parent node, and
/// workflow recovery (case 1.6) advances it in a later pass.
///
/// Errors: [`ParentAdvanceFailure`] names the level that failed and the
/// advances still owed after it; the levels before it committed. A drive
/// that reaches the bound is [`StepContractError::ParentChainTooLong`] at
/// the next level that did not run.
pub(crate) async fn advance_parents_under<F: PassFence>(
    broker: &PostgresBroker,
    class: CheckoutClass,
    owed: OwedParentAdvances,
    build: &dyn ChildSpecSource,
    budget: DriveBudget,
    fence: &F,
) -> Result<Fenced<(), F::Refusal>, ParentAdvanceFailure> {
    let mut drive = ParentAdvanceDrive::new(&owed);
    while let Some(child_workflow_id) = drive.next()? {
        match fence.admit(PassUnit::WorkerParentWork) {
            Ok(()) => {}
            Err(refusal) => return Ok(Fenced::Stopped(refusal)),
        }
        match Box::pin(advance_parent(
            broker,
            class,
            child_workflow_id,
            build,
            budget,
            fence,
        ))
        .await
        {
            Ok(next) => drive.push(&next),
            Err(error) => return Err(drive.failure(child_workflow_id, error)),
        }
    }
    Ok(Fenced::Ran(()))
}

/// The advances of a stack whose next element is the last, in run order.
fn owed_from_stack(stack: Vec<Uuid>) -> OwedParentAdvances {
    let mut owed = OwedParentAdvances::default();
    for child_workflow_id in stack.into_iter().rev() {
        owed.add(ParentAdvance::Owed { child_workflow_id });
    }
    owed
}

/// One level of [`advance_parents_under`], admitted by its caller. Returns
/// the advances that the level owes in turn.
async fn advance_parent<F: PassFence>(
    broker: &PostgresBroker,
    class: CheckoutClass,
    child_workflow_id: Uuid,
    build: &dyn ChildSpecSource,
    budget: DriveBudget,
    fence: &F,
) -> Result<OwedParentAdvances, WorkflowError> {
    let committed = Box::pin(run_in_transaction_under::<ChildFinishDisposition, F>(
        broker,
        class,
        &CHILD_FINISH.bind().value(&child_workflow_id).finish(),
        build,
        budget,
        fence,
    ))
    .await?;
    match committed.disposition {
        ChildFinishDisposition::Applied => {}
        ChildFinishDisposition::AlreadyApplied
        | ChildFinishDisposition::ChildAbsent
        | ChildFinishDisposition::NotAChild
        | ChildFinishDisposition::ChildNotTerminal
        | ChildFinishDisposition::ParentAbsent => tracing::debug!(
            child_workflow_id = %child_workflow_id,
            disposition = ?committed.disposition,
            detail = ?committed.detail,
            "parent node not advanced; nothing written",
        ),
    }
    Ok(committed.parent_advances)
}

// ---------------------------------------------------------------------------
// Runners
// ---------------------------------------------------------------------------

/// Runs one step statement alone, in autocommit, on the broker's main core
/// pool, and reads every row. The write token of the broker handle is held
/// until the statement ends.
///
/// Errors: [`BrokerError::PoolSettings`] when a closed handle cannot open its
/// pools again; [`BrokerError::Statement`] for a failed checkout (`NotSent`)
/// or the outcome of the statement.
pub(crate) async fn run_alone(
    broker: &PostgresBroker,
    class: CheckoutClass,
    statement: &BoundStatement<'_>,
) -> Result<Vec<Row>, BrokerError> {
    let (open, _write) = broker.core_pools_for_write()?;
    let deadline = open.main().worker_parent_work_deadline();
    let mut connection = checkout(open.main(), class, statement.statement(), deadline).await?;
    Ok(query_on(&mut connection, broker.statement_log(), statement, deadline).await?)
}

/// Runs one producer write alone, in autocommit, as [`run_alone`] with
/// [`CheckoutClass::Batch`]. A statement that the write fence refused
/// (`HR001`, `55H02`), or that the server refused because it names a missing
/// function or table, reads the stored release line once, before the same
/// deadline as the write ([`classify_producer_failure`]):
/// [`BrokerError::ReleaseLineNewer`] or [`BrokerError::ReleaseLineSuperseded`]
/// when the database moved past this build's line, [`BrokerError::ReleaseLineNotYetAdvanced`] when it does not
/// admit this build's line yet.
///
/// Errors: as [`run_alone`], [`BrokerError::ReleaseLineNewer`],
/// [`BrokerError::ReleaseLineSuperseded`] and
/// [`BrokerError::ReleaseLineNotYetAdvanced`].
pub(crate) async fn run_producer_write_alone(
    broker: &PostgresBroker,
    statement: &BoundStatement<'_>,
) -> Result<Vec<Row>, BrokerError> {
    let (open, _write) = broker.core_pools_for_write()?;
    let deadline = open.main().worker_parent_work_deadline();
    let mut connection = checkout(
        open.main(),
        CheckoutClass::Batch,
        statement.statement(),
        deadline,
    )
    .await?;
    let sent = query_on(&mut connection, broker.statement_log(), statement, deadline).await;
    // The read of the line checks out a connection of its own.
    drop(connection);
    match sent {
        Ok(rows) => Ok(rows),
        Err(failure) => Err(classify_producer_failure(open.main(), failure, deadline).await),
    }
}

/// Checks out a connection of `pool` with `class` for a step whose first
/// statement is `first` and whose unit has `deadline`, built by the caller
/// before this checkout.
///
/// Errors: the failed checkout as `first`'s `NotSent`; nothing was sent.
pub(crate) async fn checkout(
    pool: &CorePool,
    class: CheckoutClass,
    first: &TypedStatement,
    deadline: WorkDeadline,
) -> Result<PooledConnection, BrokerError> {
    pool.checkout_before(class, deadline)
        .await
        .map_err(|cause| {
            BrokerError::Statement(StatementFailure::NotSent {
                statement: first.name(),
                cause: NotSentCause::Checkout(cause),
            })
        })
}

/// Runs one step statement in a transaction on the broker's main core pool:
/// `BEGIN`, the step, `horsies_workflow_child_start` for each owed child
/// start that the unit has room for (and for each that those owe in turn),
/// the deferral of the rest back to READY with no child, then `COMMIT`. The
/// write token of the broker handle is held until the transaction ends.
/// After the commit, the deferred child starts run in units of their own
/// ([`start_deferred_child_starts`]), within `budget` in sum; what they
/// leave is logged, not an error.
///
/// Errors (nothing committed, except after a `COMMIT` with a lost reply):
/// - [`WorkflowError::Broker`] for a failed checkout, `BEGIN`, step, child
///   start, deferral, `COMMIT` or `ROLLBACK`. After a failed statement the
///   connection is discarded; a `COMMIT` with a lost reply is
///   `OutcomeUnknown`.
/// - [`WorkflowError::StepContract`] for a row outside the contract of the
///   step, of a child start or of the deferral; the transaction rolls back.
/// - The refusal of the host build of a child (a value that does not
///   encode, a stored input that the `args_from` merge refuses, a child spec
///   that the tree arguments refuse); the transaction rolls back.
pub(crate) async fn run_in_transaction<D: StepDisposition>(
    broker: &PostgresBroker,
    class: CheckoutClass,
    statement: &BoundStatement<'_>,
    build: &dyn ChildSpecSource,
    budget: DriveBudget,
) -> Result<CommittedStep<D>, WorkflowError> {
    Box::pin(run_in_transaction_under::<D, Unfenced>(
        broker, class, statement, build, budget, &Unfenced,
    ))
    .await
}

/// [`run_in_transaction`], with `fence` admitting each unit after the
/// commit ([`start_deferred_child_starts`]). The caller admits the first
/// unit. A refused unit ends the units after the commit; the nodes left
/// are READY with no child, and the step returns as committed.
///
/// Errors: as [`run_in_transaction`].
pub(crate) async fn run_in_transaction_under<D: StepDisposition, F: PassFence>(
    broker: &PostgresBroker,
    class: CheckoutClass,
    statement: &BoundStatement<'_>,
    build: &dyn ChildSpecSource,
    budget: DriveBudget,
    fence: &F,
) -> Result<CommittedStep<D>, WorkflowError> {
    let unit = Box::pin(run_unit::<D>(
        broker,
        class,
        statement,
        build,
        UnitDeadline::Whole,
    ))
    .await?;
    Ok(Box::pin(after_unit(broker, class, unit, build, budget, fence)).await)
}

/// One unit of [`run_in_transaction`] or of a drive
/// ([`start_deferred_child_starts`]), with its own deadline
/// (`unit_deadline`) and write token. Errors as [`run_in_transaction`].
async fn run_unit<D: StepDisposition>(
    broker: &PostgresBroker,
    class: CheckoutClass,
    statement: &BoundStatement<'_>,
    build: &dyn ChildSpecSource,
    unit_deadline: UnitDeadline,
) -> Result<UnitCommitted<D>, WorkflowError> {
    let (open, _write) = broker.core_pools_for_write()?;
    // One deadline for the unit: the checkout, BEGIN, the step, the owed
    // child starts that it takes, their deferral and COMMIT.
    let deadline = match unit_deadline {
        UnitDeadline::Whole => open.main().worker_parent_work_deadline(),
        UnitDeadline::WithinBudget { budget_left } => {
            open.main().worker_parent_work_deadline_within(budget_left)
        }
    };
    Box::pin(run_in_transaction_on(
        broker,
        open.main(),
        class,
        statement,
        build,
        deadline,
    ))
    .await
}

/// Runs one producer write in a transaction, as [`run_in_transaction`] with
/// [`CheckoutClass::Batch`]. A failed statement of the first unit that the
/// write fence refused (`HR001`, `55H02`), or that the server refused
/// because it names a missing function or table, reads the stored release
/// line once, before the same deadline as the unit, after the transaction
/// was discarded ([`classify_producer_failure`]):
/// [`BrokerError::ReleaseLineNewer`], [`BrokerError::ReleaseLineSuperseded`]
/// or [`BrokerError::ReleaseLineNotYetAdvanced`]. A unit after the commit is
/// not classified: its failure is in the outcome. The units after the commit
/// have no time bound ([`DriveBudget::UnitCountOnly`]): a start or a resume
/// has no deadline of its own, so the call returns after its last unit.
///
/// Errors: as [`run_in_transaction`], [`BrokerError::ReleaseLineNewer`],
/// [`BrokerError::ReleaseLineSuperseded`] and
/// [`BrokerError::ReleaseLineNotYetAdvanced`].
pub(crate) async fn run_producer_write_in_transaction<D: StepDisposition>(
    broker: &PostgresBroker,
    statement: &BoundStatement<'_>,
    build: &dyn ChildSpecSource,
) -> Result<CommittedStep<D>, WorkflowError> {
    let unit = Box::pin(run_producer_unit::<D>(broker, statement, build)).await?;
    Ok(Box::pin(after_unit(
        broker,
        CheckoutClass::Batch,
        unit,
        build,
        DriveBudget::UnitCountOnly,
        &Unfenced,
    ))
    .await)
}

/// The first unit of [`run_producer_write_in_transaction`]. Errors as
/// [`run_producer_write_in_transaction`].
async fn run_producer_unit<D: StepDisposition>(
    broker: &PostgresBroker,
    statement: &BoundStatement<'_>,
    build: &dyn ChildSpecSource,
) -> Result<UnitCommitted<D>, WorkflowError> {
    let (open, _write) = broker.core_pools_for_write()?;
    let deadline = open.main().worker_parent_work_deadline();
    let committed = Box::pin(run_in_transaction_on(
        broker,
        open.main(),
        CheckoutClass::Batch,
        statement,
        build,
        deadline,
    ))
    .await;
    match committed {
        Err(WorkflowError::Broker(BrokerError::Statement(failure))) => {
            Err(classify_producer_failure(open.main(), failure, deadline)
                .await
                .into())
        }
        other => other,
    }
}

/// The committed first unit, then the units after it that start what it
/// deferred ([`start_deferred_child_starts`]) within `budget`, each
/// admitted by `fence`, as one [`CommittedStep`].
async fn after_unit<D: StepDisposition, F: PassFence>(
    broker: &PostgresBroker,
    class: CheckoutClass,
    unit: UnitCommitted<D>,
    build: &dyn ChildSpecSource,
    budget: DriveBudget,
    fence: &F,
) -> CommittedStep<D> {
    let drive: DeferredDrive<F::Refusal> = Box::pin(start_deferred_child_starts(
        broker,
        class,
        unit.deferred,
        build,
        MAX_DEFERRED_CHILD_START_UNITS,
        budget,
        fence,
    ))
    .await;
    log_drive_outcome(&drive.outcome);
    let mut parent_advances = unit.parent_advances;
    parent_advances.extend(drive.parent_advances);
    CommittedStep {
        disposition: unit.disposition,
        detail: unit.detail,
        parent_advances,
    }
}

/// Logs what the units after a commit did with the deferred child starts.
/// Nodes left READY with no child after a failed unit, at the bound of
/// units or at a refusal of the fence are a warning: workflow recovery
/// (case 1.5) or a resume starts them. Nodes left at the end of a time
/// budget are the designed end of a drive in recovery, logged at INFO.
fn log_drive_outcome<R: Debug>(outcome: &DeferredChildStartsOutcome<R>) {
    match outcome {
        DeferredChildStartsOutcome::NoneDeferred => {}
        DeferredChildStartsOutcome::AllRan { units } => tracing::debug!(
            units = *units,
            "deferred child starts ran in units after the commit",
        ),
        DeferredChildStartsOutcome::LeftReady {
            nodes,
            cause: LeftReadyCause::UnitFailed(error),
        } => tracing::warn!(
            nodes = *nodes,
            error = %error,
            "a unit of deferred child starts failed: {error}; the nodes left are READY with no \
             child, and workflow recovery or a resume starts them",
        ),
        DeferredChildStartsOutcome::LeftReady {
            nodes,
            cause: LeftReadyCause::DriveBound { bound },
        } => tracing::warn!(
            nodes = *nodes,
            bound = *bound,
            "the units of deferred child starts reached their bound; the nodes left are READY \
             with no child, and workflow recovery starts them",
        ),
        DeferredChildStartsOutcome::LeftReady {
            nodes,
            cause: LeftReadyCause::BudgetUsed { budget },
        } => tracing::info!(
            nodes = *nodes,
            budget_ms = u64::try_from(budget.as_millis()).unwrap_or(u64::MAX),
            "the units of deferred child starts used their time budget; the nodes left are READY \
             with no child, and workflow recovery starts them",
        ),
        DeferredChildStartsOutcome::LeftReady {
            nodes,
            cause: LeftReadyCause::FenceRefused(refusal),
        } => tracing::warn!(
            nodes = *nodes,
            refusal = ?refusal,
            "the fence of the reaper pass refused the next unit of deferred child starts \
             ({refusal:?}); the nodes left are READY with no child, and workflow recovery starts \
             them",
        ),
    }
}

/// Starts the child starts that committed units deferred, one unit per
/// chunk, after the commit: `BEGIN`, `horsies_workflow_nodes_enqueue_ready`
/// with the chunk (at most
/// [`crate::workflow_engine::child_start::MAX_CHILD_STARTS_PER_UNIT`] nodes
/// of one workflow), the child starts that the unit has room for, the
/// deferral of the rest, `COMMIT`. Each unit has its own deadline and write
/// token; a unit's deferred nodes join the end of the list. At most
/// `unit_bound` units run ([`MAX_DEFERRED_CHILD_START_UNITS`] after a
/// step), within `budget` in sum ([`DriveBudget`]): with
/// [`DriveBudget::OneUnitDeadline`], a unit starts only while the budget has
/// room ([`drive_room`]), and its deadline ends by the end of the budget.
/// Then `fence` admits the unit ([`next_admitted_unit`]): a reaper pass
/// passes the fence of its gate, so each unit of the drive is a unit of
/// the pass; every other caller passes [`Unfenced`].
///
/// A chunk that answers `STALE` (another unit took its nodes), `NOT_RUNNING`
/// (a pause or an end owns them) or `NOT_FOUND` is done: this drive owes
/// nothing for it. A unit that fails, or that the fence refuses, ends the
/// drive; the cause is in the outcome
/// ([`DeferredChildStartsOutcome::LeftReady`]), not an error: the step
/// committed, and the nodes left are READY with no child.
///
/// Returns the advances that the committed units owe, and the outcome.
pub(crate) async fn start_deferred_child_starts<F: PassFence>(
    broker: &PostgresBroker,
    class: CheckoutClass,
    deferred: DeferredChildStarts,
    build: &dyn ChildSpecSource,
    unit_bound: usize,
    budget: DriveBudget,
    fence: &F,
) -> DeferredDrive<F::Refusal> {
    let mut parent_advances = OwedParentAdvances::default();
    match deferred.is_empty() {
        true => {
            return DeferredDrive {
                parent_advances,
                outcome: DeferredChildStartsOutcome::NoneDeferred,
            }
        }
        false => {}
    }
    let clock = match drive_clock(broker, budget) {
        Ok(clock) => clock,
        Err(error) => {
            let cause = LeftReadyCause::UnitFailed(Box::new(WorkflowError::Broker(error)));
            return drive_left_ready(parent_advances, &deferred, cause);
        }
    };
    let mut left = deferred;
    let mut units: usize = 0;
    while let Some(chunk) = left.take_chunk() {
        let unit_deadline = match next_admitted_unit(units, unit_bound, clock, fence) {
            NextUnit::Run(unit_deadline) => unit_deadline,
            NextUnit::Stop(cause) => {
                left.put_back(chunk);
                return drive_left_ready(parent_advances, &left, cause);
            }
        };
        units += 1;
        let ran = {
            let statement = NODES_ENQUEUE_READY
                .bind()
                .value(&chunk.workflow_id)
                .value(&chunk.task_indexes)
                .finish();
            Box::pin(run_unit::<EnqueueReadyDisposition>(
                broker,
                class,
                &statement,
                build,
                unit_deadline,
            ))
            .await
        };
        match ran {
            Ok(unit) => {
                log_deferred_chunk(&chunk, &unit);
                parent_advances.extend(unit.parent_advances);
                left.extend(unit.deferred);
            }
            Err(error) => {
                left.put_back(chunk);
                let cause = LeftReadyCause::UnitFailed(Box::new(error));
                return drive_left_ready(parent_advances, &left, cause);
            }
        }
    }
    DeferredDrive {
        parent_advances,
        outcome: DeferredChildStartsOutcome::AllRan { units },
    }
}

/// A drive that ended with the nodes of `left` not started by it.
fn drive_left_ready<R>(
    parent_advances: OwedParentAdvances,
    left: &DeferredChildStarts,
    cause: LeftReadyCause<R>,
) -> DeferredDrive<R> {
    DeferredDrive {
        parent_advances,
        outcome: DeferredChildStartsOutcome::LeftReady {
            nodes: left.node_count(),
            cause,
        },
    }
}

/// Logs what the unit of one deferred chunk did.
fn log_deferred_chunk(
    chunk: &DeferredWorkflowNodes,
    unit: &UnitCommitted<EnqueueReadyDisposition>,
) {
    match unit.disposition {
        EnqueueReadyDisposition::Applied => tracing::debug!(
            workflow_id = %chunk.workflow_id,
            nodes = chunk.task_indexes.len(),
            deferred_again = unit.deferred.node_count(),
            "deferred child starts ran",
        ),
        EnqueueReadyDisposition::Stale
        | EnqueueReadyDisposition::NotRunning
        | EnqueueReadyDisposition::NotFound => tracing::debug!(
            workflow_id = %chunk.workflow_id,
            nodes = chunk.task_indexes.len(),
            disposition = ?unit.disposition,
            detail = ?unit.detail,
            "deferred child starts not run here; their nodes are not READY in a RUNNING workflow",
        ),
    }
}

/// The body of one unit of [`run_in_transaction`] on `pool`, within
/// `deadline`, the one deadline of the unit. The transaction ends (or is
/// discarded) before it returns.
async fn run_in_transaction_on<D: StepDisposition>(
    broker: &PostgresBroker,
    pool: &CorePool,
    class: CheckoutClass,
    statement: &BoundStatement<'_>,
    build: &dyn ChildSpecSource,
    deadline: WorkDeadline,
) -> Result<UnitCommitted<D>, WorkflowError> {
    let mut connection = checkout(pool, class, statement.statement(), deadline).await?;
    let mut transaction = connection
        .begin(IsolationLevel::ServerDefault, deadline)
        .await
        .map_err(BrokerError::from)?;
    let rows = query_in(
        &mut transaction,
        broker.statement_log(),
        statement,
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let step = match step_rows::<D>(&rows, statement.statement()) {
        Ok(step) => step,
        Err(contract) => {
            roll_back(transaction, deadline).await?;
            return Err(contract.into());
        }
    };
    let mut parent_advances = OwedParentAdvances::of(step.outcome.parent_advance);
    let child_starts = Box::pin(run_child_starts(
        &mut transaction,
        broker.statement_log(),
        step.owed_child_starts,
        build,
        deadline,
    ))
    .await;
    let deferred = match child_starts {
        Ok(ran) => {
            parent_advances.extend(ran.parent_advances);
            ran.deferred
        }
        // The transaction holds a failed statement: dropping it discards the
        // connection, and nothing commits.
        Err(ChildStartsFailure::Statement(failure)) => {
            return Err(BrokerError::from(failure).into())
        }
        Err(ChildStartsFailure::Refused(error)) => {
            roll_back(transaction, deadline).await?;
            return Err(error);
        }
    };
    transaction
        .commit(deadline)
        .await
        .map_err(BrokerError::from)?;
    Ok(UnitCommitted {
        disposition: step.outcome.disposition,
        detail: step.outcome.detail,
        parent_advances,
        deferred,
    })
}

// ---------------------------------------------------------------------------
// Decoders
// ---------------------------------------------------------------------------

/// Decodes the one row of `horsies_workflow_pause`. Pure.
pub(crate) fn pause_outcome(rows: Vec<Row>) -> Result<PauseOutcome, StepContractError> {
    let row = one_row(rows, &PAUSE)?;
    let outcome: String = column(&row, &PAUSE, "outcome")?;
    match outcome.as_str() {
        "PAUSED" => Ok(PauseOutcome::Paused {
            paused_workflow_ids: column(&row, &PAUSE, "paused_workflow_ids")?,
            abandoned_task_ids: column(&row, &PAUSE, "abandoned_task_ids")?,
        }),
        "NOT_RUNNING" => Ok(PauseOutcome::NotRunning),
        "NOT_FOUND" => Ok(PauseOutcome::NotFound),
        _ => Err(StepContractError::UnknownOutcome {
            function: PAUSE.name(),
            outcome,
        }),
    }
}

/// Decodes the one row of `horsies_workflow_cancel`. Pure.
pub(crate) fn cancel_outcome(rows: Vec<Row>) -> Result<CancelOutcome, StepContractError> {
    let row = one_row(rows, &CANCEL)?;
    let outcome: String = column(&row, &CANCEL, "outcome")?;
    match outcome.as_str() {
        "CANCELLED" => Ok(CancelOutcome::Cancelled {
            cancelled_workflow_ids: column(&row, &CANCEL, "cancelled_workflow_ids")?,
            cancelled_task_ids: column(&row, &CANCEL, "cancelled_task_ids")?,
        }),
        "NOT_CANCELLABLE" => Ok(CancelOutcome::NotCancellable),
        "NOT_FOUND" => Ok(CancelOutcome::NotFound),
        _ => Err(StepContractError::UnknownOutcome {
            function: CANCEL.name(),
            outcome,
        }),
    }
}

/// Decodes the rows of a step function (`SETOF horsies_workflow_step_row`):
/// exactly one `OUTCOME` row, any number of `CHILD_START` rows, and the
/// `SOURCE` rows of the owed child starts, each attached to the
/// `CHILD_START` row of its node. Row order does not matter. Pure.
///
/// Errors: [`StepContractError`] for an unknown row kind, a count of
/// `OUTCOME` rows other than one, a column that does not decode, a params
/// choice other than `GIVEN` and `NOT_GIVEN`, and a `SOURCE` row whose node
/// has no `CHILD_START` row.
pub(crate) fn step_rows<D: StepDisposition>(
    rows: &[Row],
    statement: &TypedStatement,
) -> Result<StepRows<D>, StepContractError> {
    let mut outcomes: Vec<StepOutcome<D>> = Vec::with_capacity(1);
    let mut owed_child_starts: Vec<OwedChildStart> = Vec::new();
    let mut sources: Vec<(Uuid, i32, ChildStartSource)> = Vec::new();
    for row in rows {
        let row_kind: String = column(row, statement, "row_kind")?;
        match row_kind.as_str() {
            "OUTCOME" => outcomes.push(outcome_row(row, statement)?),
            "CHILD_START" => owed_child_starts.push(child_start_row(row, statement)?),
            "SOURCE" => sources.push((
                column(row, statement, "workflow_id")?,
                column(row, statement, "task_index")?,
                ChildStartSource {
                    task_index: column(row, statement, "source_task_index")?,
                    node_id: column(row, statement, "source_node_id")?,
                    status: column(row, statement, "source_status")?,
                    task_name: column(row, statement, "source_task_name")?,
                    definition_key: column(row, statement, "source_definition_key")?,
                    result: column(row, statement, "source_result")?,
                },
            )),
            _ => {
                return Err(StepContractError::UnknownRowKind {
                    function: statement.name(),
                    row_kind,
                })
            }
        }
    }
    attach_sources(&mut owed_child_starts, sources, statement)?;
    let count = outcomes.len();
    match (outcomes.pop(), count) {
        (Some(outcome), 1) => Ok(StepRows {
            outcome,
            owed_child_starts,
        }),
        _ => Err(StepContractError::OutcomeRows {
            function: statement.name(),
            count,
        }),
    }
}

/// Decodes one `CHILD_START` row, with no sources yet. A NULL
/// `workflow_name` does not decode ([`RowDecodeError`]). Pure.
fn child_start_row(
    row: &Row,
    statement: &TypedStatement,
) -> Result<OwedChildStart, StepContractError> {
    let params_text: String = column(row, statement, "sub_workflow_params")?;
    let Some(sub_workflow_params) = SubWorkflowParameters::from_stored(&params_text) else {
        return Err(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!(
                "a CHILD_START row has sub_workflow_params {params_text:?}; \
                 the contract is GIVEN or NOT_GIVEN"
            ),
        }
        .into());
    };
    Ok(OwedChildStart {
        workflow_id: column(row, statement, "workflow_id")?,
        workflow_name: column(row, statement, "workflow_name")?,
        task_index: column(row, statement, "task_index")?,
        node_input: column(row, statement, "node_input")?,
        args_from: column(row, statement, "args_from")?,
        sub_workflow_name: column(row, statement, "sub_workflow_name")?,
        sub_definition_key: column(row, statement, "sub_definition_key")?,
        sub_workflow_params,
        parent_depth: column(row, statement, "parent_depth")?,
        sources: Vec::new(),
    })
}

/// Attaches each `SOURCE` row to the owed child start of its node
/// (`workflow_id`, `task_index`). Pure.
fn attach_sources(
    owed_child_starts: &mut [OwedChildStart],
    sources: Vec<(Uuid, i32, ChildStartSource)>,
    statement: &TypedStatement,
) -> Result<(), StepContractError> {
    let positions: HashMap<(Uuid, i32), usize> = owed_child_starts
        .iter()
        .enumerate()
        .map(|(position, owed)| ((owed.workflow_id, owed.task_index), position))
        .collect();
    for (workflow_id, task_index, source) in sources {
        let Some(&position) = positions.get(&(workflow_id, task_index)) else {
            return Err(RowDecodeError::Shape {
                statement: statement.name(),
                reason: format!(
                    "a SOURCE row names node {task_index} of workflow {workflow_id}, \
                     which has no CHILD_START row"
                ),
            }
            .into());
        };
        owed_child_starts[position].sources.push(source);
    }
    Ok(())
}

/// Decodes one `OUTCOME` row. Pure.
fn outcome_row<D: StepDisposition>(
    row: &Row,
    statement: &TypedStatement,
) -> Result<StepOutcome<D>, StepContractError> {
    let text: String = column(row, statement, "disposition")?;
    let Some(disposition) = D::from_text(&text) else {
        return Err(StepContractError::UnknownOutcome {
            function: statement.name(),
            outcome: text,
        });
    };
    let advance: Option<Uuid> = column(row, statement, "advance_child_workflow_id")?;
    Ok(StepOutcome {
        disposition,
        parent_advance: match advance {
            Some(child_workflow_id) => ParentAdvance::Owed { child_workflow_id },
            None => ParentAdvance::NotOwed,
        },
        detail: column(row, statement, "detail")?,
    })
}

#[cfg(test)]
mod tests;
