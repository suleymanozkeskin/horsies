//! The owed child start of a sub-workflow node on the core statement layer:
//! `horsies_run_child_start` (`0005_workflow_functions.sql`), in the
//! transaction of the step that owes it.
//!
//! A step function returns one `CHILD_START` row (with its `SOURCE` rows) per
//! promoted sub-workflow node that has no child yet. For each, the core runs
//! the host build of the child (Python's `enqueue_subworkflow_task` before
//! its inserts, `core/workflows/engine.py:1019-1212`) and calls the function
//! in the same transaction:
//!
//! - `TREE`: the child built; the child tree goes in the arrays of
//!   `horsies_run_start`, with its own pre-built children and
//!   failed-node records.
//! - `FAILURE`: the child cannot start (depth limit, no registration under
//!   its key, an `args_from` key that names a static member, an input member
//!   that the builder's decode refuses, a failing builder); the node fails
//!   with its error envelope and its workflow's `on_error` applies.
//!
//! A child start can owe further child starts; they run in the same
//! transaction while the unit has room ([`unit_room`]: at most
//! [`MAX_CHILD_STARTS_PER_UNIT`], and a later one only while more than half
//! of the unit's bound is left). The owed child starts that the unit does
//! not take go back to READY with no child in the same transaction
//! ([`DEFER_CHILD_STARTS`]); the caller starts them in later units after
//! the commit, and workflow recovery (case 1.5) or a resume starts what is
//! left.

use std::collections::{BTreeSet, VecDeque};
use std::time::Duration;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{column, one_row, query_in, RowDecodeError, StatementLog};
use crate::db::{
    BoundStatement, ParameterBinder, ParameterType, Row, StatementFailure, Transaction,
    TypedStatement, WorkDeadline,
};
use crate::workflow_engine::child_spec::ChildSpecSource;
use crate::workflow_engine::error::WorkflowError;
use crate::workflow_engine::start_statement::{
    build_child, child_tree_arguments, ActionColumns, ChildBuildOutcome, ChildInput, ChildOfNode,
    ChildTree, StartArguments, ToleranceColumns,
};
use crate::workflow_engine::steps::{
    step_row_select, step_rows, OwedChildStart, OwedParentAdvances, StepContractError,
    StepDisposition, StepOutcome,
};

/// `horsies_run_child_start`: the parent workflow and node, the kind
/// (`TREE` or `FAILURE`), the failure envelope, the child start call time,
/// then the tree arrays of `horsies_run_start` (workflow rows, node
/// rows, failed-node records). A `FAILURE` call passes NULL for the call time
/// and every array.
pub(crate) static CHILD_START: TypedStatement = TypedStatement::new(
    "horsies_run_child_start",
    step_row_select!(
        "horsies_run_child_start($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, \
         $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, \
         $31, $32, $33, $34, $35, $36, $37, $38, $39, $40, $41)"
    ),
    &[
        // The parent node, the kind, the failure envelope, the call time.
        ParameterType::Uuid,
        ParameterType::Int4,
        ParameterType::Text,
        ParameterType::Text,
        ParameterType::Timestamptz,
        // Workflow rows.
        ParameterType::UuidArray,
        ParameterType::TextArray,
        ParameterType::TextArray,
        ParameterType::TextArray,
        ParameterType::Int4Array,
        ParameterType::TextArray,
        ParameterType::UuidArray,
        ParameterType::Int4Array,
        ParameterType::Int4Array,
        // Node rows.
        ParameterType::UuidArray,
        ParameterType::Int4Array,
        ParameterType::TextArray,
        ParameterType::TextArray,
        ParameterType::TextArray,
        ParameterType::TextArray,
        ParameterType::Int4Array,
        ParameterType::TextArray,
        ParameterType::TextArray,
        ParameterType::TextArray,
        // The tolerance kind and list of each node.
        ParameterType::TextArray,
        ParameterType::TextArray,
        ParameterType::TextArray,
        ParameterType::Int4Array,
        ParameterType::TextArray,
        ParameterType::Int4Array,
        ParameterType::TextArray,
        ParameterType::TimestamptzArray,
        ParameterType::TextArray,
        ParameterType::BoolArray,
        ParameterType::TextArray,
        ParameterType::TextArray,
        ParameterType::TextArray,
        // The action declaration of each node.
        ParameterType::TextArray,
        // Failed-node records.
        ParameterType::UuidArray,
        ParameterType::Int4Array,
        ParameterType::TextArray,
    ],
);

/// The kind text of a child start whose child built.
static TREE_KIND: &str = "TREE";
/// The kind text of a child start whose child cannot start.
static FAILURE_KIND: &str = "FAILURE";
/// The failure envelope of a `TREE` call.
static NO_FAILURE_RESULT: Option<String> = None;
/// The call time of a `FAILURE` call.
static NO_SENT_AT: Option<DateTime<Utc>> = None;
/// A NULL array of each element type, for a `FAILURE` call.
static NO_UUIDS: Option<Vec<Uuid>> = None;
static NO_TEXTS: Option<Vec<String>> = None;
static NO_INTEGERS: Option<Vec<i32>> = None;
static NO_BOOLS: Option<Vec<bool>> = None;
static NO_TIMES: Option<Vec<DateTime<Utc>>> = None;

/// The disposition of `horsies_run_child_start`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ChildStartDisposition {
    /// The child rows, the node rows and the link are written, and the
    /// child's start progression ran (`TREE`).
    Started,
    /// The node is FAILED with the envelope, and its progression ran
    /// (`FAILURE`).
    NodeFailed,
    /// The node is not an ENQUEUED sub-workflow node with no child (`detail`:
    /// its status): nothing written.
    Stale,
    /// The parent workflow is not RUNNING (`detail`: its status): the node is
    /// back to READY with no start time, so a resume or recovery case 1.5
    /// starts it later.
    WorkflowNotRunning,
}

impl StepDisposition for ChildStartDisposition {
    fn from_text(text: &str) -> Option<Self> {
        match text {
            "STARTED" => Some(Self::Started),
            "NODE_FAILED" => Some(Self::NodeFailed),
            "STALE" => Some(Self::Stale),
            "WORKFLOW_NOT_RUNNING" => Some(Self::WorkflowNotRunning),
            _ => None,
        }
    }
}

/// What the core passes for one owed child start.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ChildStartKind {
    /// The child built: its tree (`TREE`).
    Tree(Box<StartArguments>),
    /// The child cannot start: the node's error in its result envelope
    /// (`FAILURE`).
    Failure { failure_result: String },
}

/// Why the owed child starts of a transaction did not all run.
#[derive(Debug)]
pub(crate) enum ChildStartsFailure {
    /// A child start statement failed. The transaction holds a failed
    /// statement: the caller drops it, which discards the connection, and
    /// nothing commits.
    Statement(StatementFailure),
    /// The host build of a child or the rows of a child start were refused
    /// before any statement failed. The caller rolls the transaction back.
    Refused(WorkflowError),
}

/// The most owed child starts that one unit of work takes (one
/// transaction: the step or the enqueue of a chunk, its child starts, the
/// deferral of the rest, `COMMIT`). The owed child starts past it go back
/// to READY with no child ([`DEFER_CHILD_STARTS`]) and start in later units.
///
/// The count bounds the size of one transaction and the time it holds the
/// workflow row lock, which every other step of the workflow waits for. The
/// time share ([`CHILD_START_WINDOW_DIVISOR`]) bounds time only: with 1 ms
/// per child start and a 30 s bound, half the bound admits every child
/// start of a fan-out of [`crate::core::workflow::spec::MAX_WORKFLOW_NODES`]
/// in one commit, with the lock held for up to 15 s. A unit after the first
/// costs 4 round trips of its own (`BEGIN`, the enqueue, the deferral,
/// `COMMIT`); with 32 child starts per unit that is at most 4 round trips
/// per 32 child starts. One unit of 32 child starts at a 33 ms round trip
/// holds the lock for about 1.1 s, plus the builds.
pub(crate) const MAX_CHILD_STARTS_PER_UNIT: usize = 32;

/// A unit takes a child start after its first only while more than
/// `1 / CHILD_START_WINDOW_DIVISOR` of its bound is left. The last child
/// start, the deferral and `COMMIT` then have the rest of the bound, so a
/// unit commits when one child start fits in that rest, however slow the
/// builds of the others are.
pub(crate) const CHILD_START_WINDOW_DIVISOR: u32 = 2;

/// `horsies_run_child_starts_defer(run_id, node_indexes)`: in the unit's
/// transaction, the owed child starts of one run that the unit does not
/// take go back to READY with no child. Returns the indexes written.
pub(crate) static DEFER_CHILD_STARTS: TypedStatement = TypedStatement::new(
    "horsies_run_child_starts_defer",
    "SELECT horsies_run_child_starts_defer($1, $2) AS deferred",
    &[ParameterType::Uuid, ParameterType::Int4Array],
);

/// Whether a unit takes its next owed child start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UnitRoom {
    /// The unit takes the next owed child start.
    Take,
    /// The unit took [`MAX_CHILD_STARTS_PER_UNIT`] child starts.
    CountReached,
    /// `1 / CHILD_START_WINDOW_DIVISOR` of the unit's bound or less is left.
    TimeShareUsed,
}

/// The room of a unit that took `taken` child starts and has `left` of its
/// `bound` (`None`: the deadline passed). The first child start of a unit
/// is always taken, so each unit starts at least one child. Pure.
pub(crate) fn unit_room(taken: usize, left: Option<Duration>, bound: Duration) -> UnitRoom {
    match (taken, left) {
        (0, _) => UnitRoom::Take,
        (taken, _) if taken >= MAX_CHILD_STARTS_PER_UNIT => UnitRoom::CountReached,
        (_, Some(left)) if left > bound / CHILD_START_WINDOW_DIVISOR => UnitRoom::Take,
        (_, Some(_) | None) => UnitRoom::TimeShareUsed,
    }
}

/// The owed child starts of one workflow that a unit wrote back to READY
/// with no child, in index order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeferredWorkflowNodes {
    pub(crate) workflow_id: Uuid,
    pub(crate) task_indexes: Vec<i32>,
}

/// The owed child starts that committed units wrote back to READY with no
/// child, by workflow, in the order the units owed them. Empty when no unit
/// deferred one.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct DeferredChildStarts {
    workflows: Vec<DeferredWorkflowNodes>,
}

impl DeferredChildStarts {
    /// Adds the nodes of one workflow; an empty list adds nothing.
    pub(crate) fn add(&mut self, nodes: DeferredWorkflowNodes) {
        match nodes.task_indexes.is_empty() {
            true => {}
            false => self.workflows.push(nodes),
        }
    }

    /// Adds every workflow of `other`.
    pub(crate) fn extend(&mut self, other: DeferredChildStarts) {
        for nodes in other.workflows {
            self.add(nodes);
        }
    }

    /// Whether no node is deferred.
    pub(crate) fn is_empty(&self) -> bool {
        self.workflows.is_empty()
    }

    /// The count of deferred nodes.
    pub(crate) fn node_count(&self) -> usize {
        self.workflows
            .iter()
            .map(|nodes| nodes.task_indexes.len())
            .sum()
    }

    /// Takes the next chunk: at most [`MAX_CHILD_STARTS_PER_UNIT`] nodes of
    /// the first workflow. `None` when no node is deferred.
    pub(crate) fn take_chunk(&mut self) -> Option<DeferredWorkflowNodes> {
        let first = self.workflows.first_mut()?;
        match first.task_indexes.len() > MAX_CHILD_STARTS_PER_UNIT {
            true => {
                let rest = first.task_indexes.split_off(MAX_CHILD_STARTS_PER_UNIT);
                let chunk = DeferredWorkflowNodes {
                    workflow_id: first.workflow_id,
                    task_indexes: std::mem::replace(&mut first.task_indexes, rest),
                };
                Some(chunk)
            }
            false => Some(self.workflows.remove(0)),
        }
    }

    /// Puts a chunk back in front, unchanged.
    pub(crate) fn put_back(&mut self, chunk: DeferredWorkflowNodes) {
        match chunk.task_indexes.is_empty() {
            true => {}
            false => self.workflows.insert(0, chunk),
        }
    }
}

/// What the owed child starts of one unit did: the parent advances that
/// they owe after the commit (a child start whose node failure or child
/// ended its parent workflow), and the owed child starts that the unit did
/// not take, which are READY with no child in the open transaction.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ChildStartsRan {
    pub(crate) parent_advances: OwedParentAdvances,
    pub(crate) deferred: DeferredChildStarts,
}

/// Runs the owed child starts of a unit in its transaction, in the order
/// the rows named them, then the child starts that each owes in turn, while
/// the unit has room ([`unit_room`]). The owed child starts that the unit
/// does not take go back to READY with no child ([`DEFER_CHILD_STARTS`],
/// one call per workflow).
///
/// Does not commit. Every statement runs within `deadline`, the deadline of
/// the unit: the loop shares it, and no child start gets a new one. The
/// loop takes at most [`MAX_CHILD_STARTS_PER_UNIT`] child starts.
///
/// Errors: [`ChildStartsFailure`]. After an error, the child starts before
/// it are written in the open transaction; nothing is committed.
pub(crate) async fn run_child_starts(
    transaction: &mut Transaction<'_>,
    log: StatementLog,
    owed: Vec<OwedChildStart>,
    build: &dyn ChildSpecSource,
    deadline: WorkDeadline,
) -> Result<ChildStartsRan, ChildStartsFailure> {
    let mut pending = VecDeque::from(owed);
    let mut parent_advances = OwedParentAdvances::default();
    let mut taken: usize = 0;
    while let UnitRoom::Take = unit_room(taken, deadline.left(), deadline.bound()) {
        let Some(owed_start) = pending.pop_front() else {
            break;
        };
        taken += 1;
        let kind = child_start_kind(&owed_start, build)
            .await
            .map_err(ChildStartsFailure::Refused)?;
        let rows = start_one_child(transaction, log, &owed_start, &kind, deadline)
            .await
            .map_err(ChildStartsFailure::Statement)?;
        let step = step_rows::<ChildStartDisposition>(&rows, &CHILD_START)
            .map_err(|contract| ChildStartsFailure::Refused(contract.into()))?;
        log_child_start(&owed_start, &kind, &step.outcome);
        parent_advances.add(step.outcome.parent_advance);
        pending.extend(step.owed_child_starts);
    }
    let deferred = defer_child_starts(transaction, log, pending, deadline).await?;
    Ok(ChildStartsRan {
        parent_advances,
        deferred,
    })
}

/// Writes the owed child starts that a unit does not take back to READY
/// with no child, one [`DEFER_CHILD_STARTS`] call per workflow, in the
/// order the unit owed them. Sends nothing when none is left.
///
/// Errors: [`ChildStartsFailure::Statement`] for a failed call;
/// [`ChildStartsFailure::Refused`] for a row outside the function's
/// contract (no row, a column that does not decode, an index that the call
/// was not given).
async fn defer_child_starts(
    transaction: &mut Transaction<'_>,
    log: StatementLog,
    left: VecDeque<OwedChildStart>,
    deadline: WorkDeadline,
) -> Result<DeferredChildStarts, ChildStartsFailure> {
    let mut deferred = DeferredChildStarts::default();
    for (workflow_id, task_indexes) in nodes_by_workflow(left) {
        let statement = DEFER_CHILD_STARTS
            .bind()
            .value(&workflow_id)
            .value(&task_indexes)
            .finish();
        let rows = query_in(transaction, log, &statement, deadline)
            .await
            .map_err(ChildStartsFailure::Statement)?;
        let written = deferred_indexes(rows, &task_indexes)
            .map_err(|contract| ChildStartsFailure::Refused(contract.into()))?;
        tracing::debug!(
            workflow_id = %workflow_id,
            owed = task_indexes.len(),
            deferred = written.len(),
            "owed child starts deferred to a later unit",
        );
        deferred.add(DeferredWorkflowNodes {
            workflow_id,
            task_indexes: written,
        });
    }
    Ok(deferred)
}

/// The nodes of `left` by workflow, in the order of the first node of each
/// workflow; each workflow's indexes in index order, each once. Pure.
fn nodes_by_workflow(left: VecDeque<OwedChildStart>) -> Vec<(Uuid, Vec<i32>)> {
    let mut workflows: Vec<(Uuid, BTreeSet<i32>)> = Vec::new();
    for owed in left {
        match workflows
            .iter_mut()
            .find(|(workflow_id, _)| *workflow_id == owed.workflow_id)
        {
            Some((_, indexes)) => {
                indexes.insert(owed.task_index);
            }
            None => workflows.push((owed.workflow_id, BTreeSet::from([owed.task_index]))),
        }
    }
    workflows
        .into_iter()
        .map(|(workflow_id, indexes)| (workflow_id, indexes.into_iter().collect()))
        .collect()
}

/// Decodes the one row of [`DEFER_CHILD_STARTS`]: the indexes written,
/// each one of `given` ([`written_within_given`]). Pure.
fn deferred_indexes(rows: Vec<Row>, given: &[i32]) -> Result<Vec<i32>, StepContractError> {
    let row = one_row(rows, &DEFER_CHILD_STARTS)?;
    let written: Vec<i32> = column(&row, &DEFER_CHILD_STARTS, "deferred")?;
    Ok(written_within_given(written, given)?)
}

/// `written` when each index of it is one of `given`; otherwise the row
/// breaks the contract of [`DEFER_CHILD_STARTS`]. Pure.
fn written_within_given(written: Vec<i32>, given: &[i32]) -> Result<Vec<i32>, RowDecodeError> {
    match written.iter().find(|index| !given.contains(index)) {
        None => Ok(written),
        Some(index) => Err(RowDecodeError::Shape {
            statement: DEFER_CHILD_STARTS.name(),
            reason: format!("the call wrote node {index}, which it was not given"),
        }),
    }
}

/// The host build of one owed child start: what the core passes for it.
///
/// The child's input is the node's stored input with one member per
/// `args_from` key, each the stored result of the named dependency (the
/// `SOURCE` rows, which name terminal dependencies only; a dependency that is
/// not terminal gets no member, as Python and the baseline input builder do).
/// The build of `build` makes the child ([`build_child`]). The built child
/// gets a new id (`Uuid::new_v4()`) and its tree as [`child_tree_arguments`]
/// builds it. Does no I/O; it runs the child's builder.
///
/// Errors: [`WorkflowError::Serialization`] for a value that does not
/// encode; [`WorkflowError::Validation`] for a child spec that the tree
/// arguments refuse (as [`child_tree_arguments`]);
/// [`WorkflowError::ChildSpecSource`] when the client's source gave no
/// answer.
pub(crate) async fn child_start_kind(
    owed: &OwedChildStart,
    build: &dyn ChildSpecSource,
) -> Result<ChildStartKind, WorkflowError> {
    let built = build_child(
        ChildOfNode {
            parent_workflow_id: owed.workflow_id,
            parent_workflow_name: &owed.workflow_name,
            task_index: owed.task_index,
            parent_depth: owed.parent_depth,
            definition_key: owed.sub_definition_key.as_deref(),
        },
        ChildInput {
            node_input: owed.node_input.clone(),
            args_from: owed.args_from.clone(),
            sources: owed.sources.clone(),
        },
        owed.sub_workflow_params,
        build,
    )
    .await?;
    match built {
        ChildBuildOutcome::Built {
            spec,
            depth,
            classes,
        } => Ok(ChildStartKind::Tree(Box::new(
            child_tree_arguments(
                ChildTree {
                    spec,
                    classes,
                    child_workflow_id: Uuid::new_v4(),
                    parent_workflow_id: owed.workflow_id,
                    parent_task_index: owed.task_index,
                    depth,
                },
                build,
            )
            .await?,
        ))),
        ChildBuildOutcome::NodeFails(failure) => {
            tracing::error!(
                workflow_id = %owed.workflow_id,
                workflow_name = %owed.workflow_name,
                task_index = owed.task_index,
                sub_workflow_name = ?owed.sub_workflow_name,
                definition_key = ?owed.sub_definition_key,
                error = %failure,
                "sub-workflow child not started: {failure}; its node fails",
            );
            Ok(ChildStartKind::Failure {
                failure_result: failure.into_stored_result()?,
            })
        }
    }
}

/// Runs `horsies_run_child_start` for one owed child start in the
/// transaction, within the unit's `deadline`, and reads its rows. `sent_at`
/// of a `TREE` call is the call time.
async fn start_one_child(
    transaction: &mut Transaction<'_>,
    log: StatementLog,
    owed: &OwedChildStart,
    kind: &ChildStartKind,
    deadline: WorkDeadline,
) -> Result<Vec<Row>, StatementFailure> {
    match kind {
        ChildStartKind::Tree(arguments) => {
            let sent_at = Utc::now();
            let tolerance = arguments.tolerance_columns();
            let actions = arguments.action_columns();
            let statement = tree_statement(owed, arguments, &tolerance, &actions, &sent_at);
            query_in(transaction, log, &statement, deadline).await
        }
        ChildStartKind::Failure { failure_result } => {
            let statement = failure_statement(owed, failure_result);
            query_in(transaction, log, &statement, deadline).await
        }
    }
}

/// The bound `TREE` call, the tolerance of each node from `tolerance`
/// ([`StartArguments::tolerance_columns`] of `arguments`) and the action of
/// each node from `actions` ([`StartArguments::action_columns`]).
fn tree_statement<'a>(
    owed: &'a OwedChildStart,
    arguments: &'a StartArguments,
    tolerance: &'a ToleranceColumns,
    actions: &'a ActionColumns,
    sent_at: &'a DateTime<Utc>,
) -> BoundStatement<'a> {
    let binder = CHILD_START
        .bind()
        .value(&owed.workflow_id)
        .value(&owed.task_index)
        .value(&TREE_KIND)
        .value(&NO_FAILURE_RESULT)
        .value(sent_at);
    arguments
        .bind_failed_records(arguments.bind_nodes(
            tolerance,
            actions,
            arguments.bind_workflows(binder),
        ))
        .finish()
}

/// The bound `FAILURE` call: the envelope, and NULL for the call time and
/// every tree array.
fn failure_statement<'a>(
    owed: &'a OwedChildStart,
    failure_result: &'a String,
) -> BoundStatement<'a> {
    let binder = CHILD_START
        .bind()
        .value(&owed.workflow_id)
        .value(&owed.task_index)
        .value(&FAILURE_KIND)
        .value(failure_result)
        .value(&NO_SENT_AT);
    bind_no_tree(binder).finish()
}

/// Binds NULL for the 36 tree arrays, in the order of
/// [`StartArguments::bind_workflows`], [`StartArguments::bind_nodes`] and
/// [`StartArguments::bind_failed_records`].
fn bind_no_tree(binder: ParameterBinder<'_>) -> ParameterBinder<'_> {
    binder
        // Workflow rows.
        .value(&NO_UUIDS)
        .value(&NO_TEXTS)
        .value(&NO_TEXTS)
        .value(&NO_TEXTS)
        .value(&NO_INTEGERS)
        .value(&NO_TEXTS)
        .value(&NO_UUIDS)
        .value(&NO_INTEGERS)
        .value(&NO_INTEGERS)
        // Node rows.
        .value(&NO_UUIDS)
        .value(&NO_INTEGERS)
        .value(&NO_TEXTS)
        .value(&NO_TEXTS)
        .value(&NO_TEXTS)
        .value(&NO_TEXTS)
        .value(&NO_INTEGERS)
        .value(&NO_TEXTS)
        .value(&NO_TEXTS)
        .value(&NO_TEXTS)
        // The tolerance kind and list of each node.
        .value(&NO_TEXTS)
        .value(&NO_TEXTS)
        .value(&NO_TEXTS)
        .value(&NO_INTEGERS)
        .value(&NO_TEXTS)
        .value(&NO_INTEGERS)
        .value(&NO_TEXTS)
        .value(&NO_TIMES)
        .value(&NO_TEXTS)
        .value(&NO_BOOLS)
        .value(&NO_TEXTS)
        .value(&NO_TEXTS)
        .value(&NO_TEXTS)
        // The action declaration of each node.
        .value(&NO_TEXTS)
        // Failed-node records.
        .value(&NO_UUIDS)
        .value(&NO_INTEGERS)
        .value(&NO_TEXTS)
}

/// Logs what one child start did.
fn log_child_start(
    owed: &OwedChildStart,
    kind: &ChildStartKind,
    outcome: &StepOutcome<ChildStartDisposition>,
) {
    let child_workflow_id = match kind {
        ChildStartKind::Tree(arguments) => arguments.top_workflow_id(),
        ChildStartKind::Failure { .. } => None,
    };
    match outcome.disposition {
        ChildStartDisposition::Started => tracing::debug!(
            workflow_id = %owed.workflow_id,
            task_index = owed.task_index,
            child_workflow_id = ?child_workflow_id,
            "sub-workflow child started",
        ),
        ChildStartDisposition::NodeFailed => tracing::debug!(
            workflow_id = %owed.workflow_id,
            task_index = owed.task_index,
            "sub-workflow node failed at its child start",
        ),
        ChildStartDisposition::Stale => tracing::debug!(
            workflow_id = %owed.workflow_id,
            task_index = owed.task_index,
            node_status = ?outcome.detail,
            "child start found the node moved on; nothing written",
        ),
        ChildStartDisposition::WorkflowNotRunning => tracing::info!(
            workflow_id = %owed.workflow_id,
            task_index = owed.task_index,
            workflow_status = ?outcome.detail,
            "child start found the parent workflow not RUNNING; the node is READY again",
        ),
    }
}

#[cfg(test)]
mod tests;
