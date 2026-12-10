//! The flush at the end of a graph slice: the rows of the steps that the
//! slice changed, the ready step rows, and the run's step counters. The flush
//! runs at most four statements, whatever the number of changed steps.
//!
//! The changed steps are written by one `UPDATE` of the run's steps leaf: an
//! index probe of the leaf's primary key for each changed step (a `LATERAL`
//! subquery with `OFFSET 0`, which the planner cannot flatten into a join),
//! then an update of each probed row by its row id (`ctid`). A plain join of
//! the leaf with the arrays can take a nested loop over the run's rows for
//! each element (quadratic in the steps) under a generic plan, or a scan of
//! the whole leaf when the leaf was never analyzed; the probe per element
//! keeps the work linear in the changed steps under any plan and any
//! statistics.
//!
//! The slice holds the run row lock and the workflow run lock, and every
//! writer of a graph run's step rows takes them first, so no row that the
//! probe found changes before the update in the same statement.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::{StepRow, WorkflowRunLeafRow, DELETE_READY_STEPS, UPSERT_READY_STEPS};
use crate::broker::core_rows::{
    execute_in, execute_unnamed_in, first_row, query_unnamed_in, RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::WorkflowStepState;
use crate::db::{ParameterType, Transaction, WorkDeadline};
use crate::workflow_engine::wake_up::BegunWakeUp;

/// The statement name of the update of the changed step rows.
const CHANGED_STEPS_UPDATE: &str = "graph_steps_flush_changed_steps";

/// The parameter types of the update of the changed step rows: the run, its
/// retention class, then one array per written column (see
/// [`ChangedStepColumns`]).
const CHANGED_STEPS_UPDATE_TYPES: [ParameterType; 14] = [
    ParameterType::Uuid,
    ParameterType::Int2,
    ParameterType::Int4Array,
    ParameterType::Int2Array,
    ParameterType::UuidArray,
    ParameterType::UuidArray,
    ParameterType::TimestamptzArray,
    ParameterType::TimestamptzArray,
    ParameterType::TimestamptzArray,
    ParameterType::Int4Array,
    ParameterType::Int4Array,
    ParameterType::Int2Array,
    ParameterType::Int2Array,
    ParameterType::Int2Array,
];

/// The graph run whose steps a flush writes: its leaves and its identity.
#[derive(Debug, Clone, Copy)]
pub(super) struct FlushedRun<'a> {
    pub(super) run_leaf: &'a str,
    pub(super) steps_leaf: &'a str,
    pub(super) workflow_run_id: Uuid,
    pub(super) retention_class_id: i16,
}

impl<'a> FlushedRun<'a> {
    /// The run of the wake-up `begun`, in its leaves.
    pub(super) const fn of(run_leaf: &'a str, steps_leaf: &'a str, begun: &BegunWakeUp) -> Self {
        Self {
            run_leaf,
            steps_leaf,
            workflow_run_id: begun.workflow_run_id,
            retention_class_id: begun.retention_class_id,
        }
    }
}

/// The written columns of the changed steps of a slice: one array per
/// column, an element per step, in step order.
#[derive(Debug, Default)]
struct ChangedStepColumns {
    step_seqs: Vec<i32>,
    states: Vec<i16>,
    task_run_ids: Vec<Option<Uuid>>,
    child_workflow_run_ids: Vec<Option<Uuid>>,
    due_ats: Vec<Option<DateTime<Utc>>>,
    started_ats: Vec<Option<DateTime<Utc>>>,
    ended_ats: Vec<Option<DateTime<Utc>>>,
    ended_ranks: Vec<Option<i32>>,
    input_rank_bounds: Vec<Option<i32>>,
    remaining_dependencies: Vec<i16>,
    succeeded_dependencies: Vec<i16>,
    failed_dependencies: Vec<i16>,
}

impl ChangedStepColumns {
    /// The columns of every step of `steps` that the slice changed. Pure.
    fn of_changed(steps: &BTreeMap<i32, StepRow>) -> Self {
        let mut columns = Self::default();
        for step in steps.values().filter(|step| step.dirty) {
            columns.step_seqs.push(step.step_seq);
            columns.states.push(step.state);
            columns.task_run_ids.push(step.task_run_id);
            columns
                .child_workflow_run_ids
                .push(step.child_workflow_run_id);
            columns.due_ats.push(step.due_at);
            columns.started_ats.push(step.started_at);
            columns.ended_ats.push(step.ended_at);
            columns.ended_ranks.push(step.ended_rank);
            columns.input_rank_bounds.push(step.input_rank_bound);
            columns
                .remaining_dependencies
                .push(step.remaining_dependencies);
            columns
                .succeeded_dependencies
                .push(step.succeeded_dependencies);
            columns.failed_dependencies.push(step.failed_dependencies);
        }
        columns
    }

    /// The changed steps that are not ready: their ready step rows go. Pure.
    fn not_ready_step_seqs(&self) -> Vec<i32> {
        let ready = WorkflowStepState::Ready as i16;
        self.step_seqs
            .iter()
            .zip(&self.states)
            .filter(|(_, state)| **state != ready)
            .map(|(step_seq, _)| *step_seq)
            .collect()
    }
}

/// The update of the changed step rows of one run in `steps_leaf`: an index
/// probe per element of the arrays `$3` to `$14`, then the update of each
/// probed row by its row id. It answers the count of updated rows.
pub(super) fn changed_steps_update_sql(steps_leaf: &str) -> String {
    format!(
        "WITH updated AS ( \
             UPDATE {steps_leaf} AS s \
             SET state = c.state, \
                 task_run_id = c.task_run_id, \
                 child_workflow_run_id = c.child_workflow_run_id, \
                 due_at = c.due_at, \
                 started_at = c.started_at, \
                 ended_at = c.ended_at, \
                 ended_rank = c.ended_rank, \
                 input_rank_bound = c.input_rank_bound, \
                 remaining_dependencies = c.remaining_dependencies, \
                 succeeded_dependencies = c.succeeded_dependencies, \
                 failed_dependencies = c.failed_dependencies \
             FROM ( \
                 SELECT probe.row_id, u.* \
                 FROM unnest($3::int4[], $4::int2[], $5::uuid[], $6::uuid[], $7::timestamptz[], \
                             $8::timestamptz[], $9::timestamptz[], $10::int4[], $11::int4[], \
                             $12::int2[], $13::int2[], $14::int2[]) \
                      AS u(step_seq, state, task_run_id, child_workflow_run_id, due_at, \
                           started_at, ended_at, ended_rank, input_rank_bound, \
                           remaining_dependencies, succeeded_dependencies, failed_dependencies) \
                 CROSS JOIN LATERAL ( \
                     SELECT r.ctid AS row_id \
                     FROM {steps_leaf} AS r \
                     WHERE r.workflow_run_id = $1 \
                       AND r.step_seq = u.step_seq \
                       AND r.retention_class_id = $2 \
                     OFFSET 0 \
                 ) AS probe \
             ) AS c \
             WHERE s.ctid = c.row_id \
             RETURNING 1 \
         ) \
         SELECT count(*) AS updated FROM updated"
    )
}

/// Writes `changed` to the rows of `run`'s steps leaf in one statement.
///
/// Errors: the statement failed, or its count row does not decode; the
/// transaction is aborted then.
///
/// Panics (a defect, with the run and the counts): an updated row count other
/// than the changed steps. Every changed step has its row: the build inserted
/// it, or the slice loaded it under the run's locks.
async fn update_changed_step_rows_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: FlushedRun<'_>,
    changed: &ChangedStepColumns,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let sql = changed_steps_update_sql(run.steps_leaf);
    let rows = query_unnamed_in(
        tx,
        log,
        CHANGED_STEPS_UPDATE,
        &sql,
        &CHANGED_STEPS_UPDATE_TYPES,
        &[
            &run.workflow_run_id,
            &run.retention_class_id,
            &changed.step_seqs,
            &changed.states,
            &changed.task_run_ids,
            &changed.child_workflow_run_ids,
            &changed.due_ats,
            &changed.started_ats,
            &changed.ended_ats,
            &changed.ended_ranks,
            &changed.input_rank_bounds,
            &changed.remaining_dependencies,
            &changed.succeeded_dependencies,
            &changed.failed_dependencies,
        ],
        deadline,
    )
    .await?;
    let updated = updated_count(first_row(rows))?;
    let expected = changed.step_seqs.len();
    assert!(
        usize::try_from(updated).is_ok_and(|updated| updated == expected),
        "graph run {}: the flush updated {updated} step rows in {} for {expected} changed steps",
        run.workflow_run_id,
        run.steps_leaf,
    );
    Ok(())
}

/// The count column of the update's one row.
///
/// Errors: no row, or a count that does not decode.
fn updated_count(row: Option<crate::db::Row>) -> Result<i64, BrokerError> {
    let row = row.ok_or(RowDecodeError::NoRow {
        statement: CHANGED_STEPS_UPDATE,
    })?;
    row.try_get("updated").map_err(|cause| {
        BrokerError::from(RowDecodeError::Column {
            statement: CHANGED_STEPS_UPDATE,
            column: "updated",
            cause,
        })
    })
}

/// Writes the slice's changes of `run`: the changed steps of `steps` (then
/// none is marked changed), the ready step rows (the changed steps that are
/// not ready lose theirs; every step of `ready_set` has one), and the step
/// counters of `counters`. Commits nothing.
///
/// Errors: a statement failed; the transaction is aborted then.
///
/// Panics: see [`update_changed_step_rows_in`].
pub(super) async fn flush_dirty_steps_and_run_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: FlushedRun<'_>,
    counters: &WorkflowRunLeafRow,
    steps: &mut BTreeMap<i32, StepRow>,
    ready_set: &BTreeSet<i32>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let changed = ChangedStepColumns::of_changed(steps);
    if !changed.step_seqs.is_empty() {
        update_changed_step_rows_in(tx, log, run, &changed, deadline).await?;
    }
    let not_ready = changed.not_ready_step_seqs();
    if !not_ready.is_empty() {
        let delete = DELETE_READY_STEPS
            .bind()
            .value(&run.workflow_run_id)
            .value(&not_ready)
            .finish();
        let _deleted_rows = execute_in(tx, log, &delete, deadline).await?;
    }
    if !ready_set.is_empty() {
        let ready: Vec<i32> = ready_set.iter().copied().collect();
        let upsert = UPSERT_READY_STEPS
            .bind()
            .value(&run.workflow_run_id)
            .value(&ready)
            .finish();
        let _inserted_rows = execute_in(tx, log, &upsert, deadline).await?;
    }
    update_run_counters_in(tx, log, run, counters, deadline).await?;
    for step in steps.values_mut() {
        step.dirty = false;
    }
    Ok(())
}

/// Writes the step counters of `counters` to `run`'s row.
///
/// Errors: the statement failed; the transaction is aborted then.
async fn update_run_counters_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: FlushedRun<'_>,
    counters: &WorkflowRunLeafRow,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let sql = format!(
        "UPDATE {} \
         SET open_steps = $3, \
             failed_steps = $4, \
             next_ended_rank = $5 \
         WHERE id = $1 AND retention_class_id = $2",
        run.run_leaf
    );
    execute_unnamed_in(
        tx,
        log,
        "graph_steps_flush_run_counters",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4,
            ParameterType::Int4,
            ParameterType::Int4,
        ],
        &[
            &run.workflow_run_id,
            &run.retention_class_id,
            &counters.open_steps,
            &counters.failed_steps,
            &counters.next_ended_rank,
        ],
        deadline,
    )
    .await?;
    Ok(())
}
