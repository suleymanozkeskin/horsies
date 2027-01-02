//! The flush at the end of a graph wake-up: the rows of its steps, the ready
//! step rows, and the run's step counters. The flush runs at most four
//! statements, whatever the number of steps, but for the static inputs of a build.
//!
//! The build (the run's first wake-up) writes no step row before its flush.
//! Its flush inserts the row of every step in one statement (more only for static inputs
//! above the bytes of one statement, [`batches_of_statements`]), each in its
//! state at the end of the build: a root that the build starts, marks ready or
//! ends, and a step whose counters the build changes, is written once.
//!
//! A slice writes its changed steps with one `UPDATE` of the run's steps
//! leaf: an index probe of the leaf's primary key for each changed step (a
//! `LATERAL` subquery with `OFFSET 0`, which the planner cannot flatten into a
//! join), then an update of each probed row by its row id (`ctid`). A plain
//! join of the leaf with the arrays can take a nested loop over the run's rows
//! for each element (quadratic in the steps) under a generic plan, or a scan
//! of the whole leaf when the leaf was never analyzed; the probe per element
//! keeps the work linear in the changed steps under any plan and any
//! statistics.
//!
//! The wake-up holds the run row lock and the workflow run lock, and every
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

use super::{
    StepRow, StepRowValue, WorkflowRunLeafRow, DELETE_READY_STEPS, INSERT_READY_STEPS,
    UPSERT_READY_STEPS,
};
use crate::durable::value_batches::batches_of_statements;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{ParameterType, Transaction, WorkDeadline};
use perennial_core_store::broker::claims::is_undefined_table;
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{
    execute_in, execute_unnamed_in, first_row, query_unnamed_in, StatementLog,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::workflow_reads::WorkflowStepState;
use perennial_core_store::workflow_engine::leaf_answer::LeafAnswer;
use perennial_core_store::workflow_engine::step_events::{
    events_leaf_of, record_step_changes_in, step_change_has_own_event, StepEventScope,
    StepStateChange,
};
use perennial_core_store::workflow_engine::stored_run::{DurableStepKind, DurableStepState};
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

/// The statement name of the update of the changed step rows.
const CHANGED_STEPS_UPDATE: &str = "graph_steps_flush_changed_steps";

/// The statement name of the insert of every step row of a build.
pub(super) const BUILT_STEPS_INSERT: &str = "graph_steps_insert_built_steps";

/// The parameter types of the update of the changed step rows: the run, its
/// retention class, then one array per column of [`StepStateColumns`].
const CHANGED_STEPS_UPDATE_TYPES: [ParameterType; 17] = [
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
    ParameterType::Int4Array,
    ParameterType::Int8Array,
    ParameterType::ByteaArray,
];

/// The parameter types of the insert of every step row of a build: those of
/// the update, then one array per column of [`StepDefinitionColumns`], then the
/// record time.
const BUILT_STEPS_INSERT_TYPES: [ParameterType; 24] = [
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
    ParameterType::Int2Array,
    ParameterType::ByteaArray,
    ParameterType::Int4Array,
    ParameterType::UuidArray,
    ParameterType::UuidArray,
    ParameterType::Timestamptz,
    ParameterType::Int8,
    ParameterType::Int4Array,
    ParameterType::Int8Array,
    ParameterType::ByteaArray,
];

/// The run's step rows in its steps leaf when the flush runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepRowsInLeaf {
    /// The build: the leaf holds no step row of the run, and the run has no
    /// ready step row. The flush inserts the row of every step and the ready
    /// step rows, and its run row update also freezes the build
    /// (`build_stage = 1` with the shape `shape_id`).
    NoneYet { shape_id: i32 },
    /// A slice: the leaf holds the row of every step of the run, written by
    /// the build. The flush updates the rows of the changed steps.
    EveryStep,
}

/// The graph run whose steps a flush writes: its leaves, its identity, the
/// step rows that its steps leaf holds, and the wake-up's time.
#[derive(Debug, Clone, Copy)]
pub(super) struct FlushedRun<'a> {
    pub run_leaf: &'a str,
    pub(super) steps_leaf: &'a str,
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
    pub(super) step_rows: StepRowsInLeaf,
    /// The generation of the wake-up that flushes: the data of the events of
    /// the step changes.
    pub wake_up_generation: i64,
    /// The span of the wake-up that flushes, which each step row that it
    /// inserts stores.
    pub wake_up_span_id: i64,
    /// The time that the wake-up read under the run lock: the time of every
    /// step change that it writes.
    pub changed_at: DateTime<Utc>,
}

impl<'a> FlushedRun<'a> {
    /// The run of the wake-up `begun`, in its leaves, whose steps leaf holds
    /// `step_rows`; the wake-up changes its steps at `changed_at`.
    pub const fn of(
        run_leaf: &'a str,
        steps_leaf: &'a str,
        begun: &BegunWakeUp,
        step_rows: StepRowsInLeaf,
        changed_at: DateTime<Utc>,
    ) -> Self {
        Self {
            run_leaf,
            steps_leaf,
            workflow_run_id: begun.workflow_run_id,
            retention_class_id: begun.retention_class_id,
            step_rows,
            wake_up_generation: begun.claim_generation,
            wake_up_span_id: begun.wake_up_span_id,
            changed_at,
        }
    }
}

/// The columns of steps that a wake-up writes as a step moves through its
/// states: one array per column, an element per step, in step order.
#[derive(Debug, Default)]
struct StepStateColumns<'s> {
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
    outcome_error_code_ids: Vec<Option<i32>>,
    outcome_signal_seqs: Vec<Option<i64>>,
    envelopes: Vec<Option<&'s [u8]>>,
}

impl<'s> StepStateColumns<'s> {
    /// Pre-sized empty columns for `capacity` steps (1 allocation per column). Pure.
    fn with_capacity(capacity: usize) -> Self {
        Self {
            step_seqs: Vec::with_capacity(capacity),
            states: Vec::with_capacity(capacity),
            task_run_ids: Vec::with_capacity(capacity),
            child_workflow_run_ids: Vec::with_capacity(capacity),
            due_ats: Vec::with_capacity(capacity),
            started_ats: Vec::with_capacity(capacity),
            ended_ats: Vec::with_capacity(capacity),
            ended_ranks: Vec::with_capacity(capacity),
            input_rank_bounds: Vec::with_capacity(capacity),
            remaining_dependencies: Vec::with_capacity(capacity),
            succeeded_dependencies: Vec::with_capacity(capacity),
            failed_dependencies: Vec::with_capacity(capacity),
            outcome_error_code_ids: Vec::with_capacity(capacity),
            outcome_signal_seqs: Vec::with_capacity(capacity),
            envelopes: Vec::with_capacity(capacity),
        }
    }

    /// The columns of `steps`, in their order, pre-allocated for `capacity`. Pure.
    fn of_with_capacity(steps: impl Iterator<Item = &'s StepRow>, capacity: usize) -> Self {
        let mut columns = Self::with_capacity(capacity);
        for step in steps {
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
            let (error_code_id, signal_seq, envelope) = match &step.value {
                StepRowValue::Unchanged => (None, None, None),
                StepRowValue::Output(output) => (None, None, Some(output.as_slice())),
                StepRowValue::Error {
                    error_code_id,
                    packed,
                } => (Some(*error_code_id), None, Some(packed.as_slice())),
                StepRowValue::TookSignal { signal_seq } => (None, Some(*signal_seq), None),
            };
            columns.outcome_error_code_ids.push(error_code_id);
            columns.outcome_signal_seqs.push(signal_seq);
            columns.envelopes.push(envelope);
        }
        columns
    }

    /// The columns of `steps`, in their order. Pure.
    fn of(steps: impl ExactSizeIterator<Item = &'s StepRow>) -> Self {
        let capacity = steps.len();
        Self::of_with_capacity(steps, capacity)
    }

    /// The columns of every step of `steps` that the slice changed. Pure.
    fn of_changed(steps: &'s BTreeMap<i32, StepRow>) -> Self {
        let changed = steps.values().filter(|step| step.dirty).count();
        Self::of_with_capacity(steps.values().filter(|step| step.dirty), changed)
    }

    /// The steps that are not ready: their ready step rows go. Pure.
    fn not_ready_step_seqs(&self) -> Vec<i32> {
        let ready = WorkflowStepState::Ready as i16;
        let count = self.states.iter().filter(|state| **state != ready).count();
        let mut seqs = Vec::with_capacity(count);
        for (&step_seq, &state) in self.step_seqs.iter().zip(&self.states) {
            if state != ready {
                seqs.push(step_seq);
            }
        }
        seqs
    }
}

/// The columns that the build fixes for each step from its node, which no
/// wake-up changes: the kind, the static input, the run limit key and the
/// signal it waits for; one array per column, an element per step, in step
/// order.
#[derive(Debug, Default)]
struct StepDefinitionColumns<'s> {
    kinds: Vec<i16>,
    static_inputs: Vec<Option<&'s [u8]>>,
    signal_name_ids: Vec<Option<i32>>,
    match_key_digests: Vec<Option<Uuid>>,
    limit_key_digests: Vec<Option<Uuid>>,
}

impl<'s> StepDefinitionColumns<'s> {
    /// Pre-sized empty columns for `capacity` steps (1 allocation per column). Pure.
    fn with_capacity(capacity: usize) -> Self {
        Self {
            kinds: Vec::with_capacity(capacity),
            static_inputs: Vec::with_capacity(capacity),
            signal_name_ids: Vec::with_capacity(capacity),
            match_key_digests: Vec::with_capacity(capacity),
            limit_key_digests: Vec::with_capacity(capacity),
        }
    }

    /// The columns of `steps`, in their order. Pure.
    fn of(steps: &[&'s StepRow]) -> Self {
        let mut columns = Self::with_capacity(steps.len());
        for step in steps {
            columns.kinds.push(step.kind);
            columns
                .static_inputs
                .push(step.static_input.held(step.step_seq));
            columns
                .signal_name_ids
                .push(step.signal_wait.map(|wait| wait.signal_name_id));
            columns
                .match_key_digests
                .push(step.signal_wait.and_then(|wait| wait.match_key_digest));
            columns.limit_key_digests.push(step.limit_key_digest);
        }
        columns
    }
}

/// The insert of the rows of every step of one run into `steps_leaf`: one
/// row per element of the arrays `$3` to `$19` and `$22` to `$24`, in step order, recorded at
/// `$20`, with the span `$21` of the wake-up that writes them. A graph step
/// has no durable column: those are NULL.
fn built_steps_insert_sql(steps_leaf: &str) -> String {
    format!(
        "INSERT INTO perennial.{steps_leaf} ( \
             workflow_run_id, task_run_id, child_workflow_run_id, input_digest, \
             target_workflow_run_id, limit_key_digest, due_at, started_at, ended_at, recorded_at, \
             inline_attempt_claimed_at, inline_attempt_began_at, inline_attempt_claim_generation, \
             step_seq, span_id, wake_up_span_id, ended_rank, input_rank_bound, segment, remaining_members, \
             remaining_dependencies, succeeded_dependencies, failed_dependencies, \
             kind, state, retention_class_id, static_input, signal_name_ids, \
             wait_member_step_seqs, hook_target_ids, change_target_ids, change_fact_kinds, \
             change_value_name_ids, signal_match_key_digests, \
             outcome_error_code_id, outcome_signal_seq, envelope \
         ) \
         SELECT \
             $1, u.task_run_id, u.child_workflow_run_id, NULL, \
             NULL, u.limit_key_digest, u.due_at, u.started_at, u.ended_at, $20, \
             NULL, NULL, NULL, \
             u.step_seq, perennial.perennial_step_span_id($1, u.step_seq), $21, u.ended_rank, u.input_rank_bound, NULL, NULL, \
             u.remaining_dependencies, u.succeeded_dependencies, u.failed_dependencies, \
             u.kind, u.state, $2, u.static_input, \
             CASE WHEN u.signal_name_id IS NULL THEN NULL ELSE ARRAY[u.signal_name_id] END, \
             NULL, NULL, NULL, NULL, \
             NULL, CASE WHEN u.match_key_digest IS NULL THEN NULL ELSE ARRAY[u.match_key_digest] END, \
             u.outcome_error_code_id, u.outcome_signal_seq, u.envelope \
         FROM unnest($3::int4[], $4::int2[], $5::uuid[], $6::uuid[], $7::timestamptz[], \
                     $8::timestamptz[], $9::timestamptz[], $10::int4[], $11::int4[], \
                     $12::int2[], $13::int2[], $14::int2[], $15::int2[], $16::bytea[], \
                     $17::int4[], $18::uuid[], $19::uuid[], $22::int4[], $23::int8[], $24::bytea[]) \
              AS u(step_seq, state, task_run_id, child_workflow_run_id, due_at, \
                   started_at, ended_at, ended_rank, input_rank_bound, \
                   remaining_dependencies, succeeded_dependencies, failed_dependencies, \
                   kind, static_input, signal_name_id, match_key_digest, limit_key_digest, \
                   outcome_error_code_id, outcome_signal_seq, envelope) \
         ORDER BY u.step_seq"
    )
}

/// Inserts the row of each step of `steps` into `run`'s steps leaf, in one
/// statement. [`LeafAnswer::LeafGone`]: that leaf is gone.
///
/// Errors: the statement failed (a row of the run already in the leaf fails
/// it on the primary key); the transaction is aborted then.
async fn insert_step_rows_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: FlushedRun<'_>,
    steps: &[&StepRow],
    deadline: WorkDeadline,
) -> Result<LeafAnswer<()>, BrokerError> {
    let state = StepStateColumns::of(steps.iter().copied());
    let definition = StepDefinitionColumns::of(steps);
    let sql = built_steps_insert_sql(run.steps_leaf);
    let inserted = execute_unnamed_in(
        tx,
        log,
        BUILT_STEPS_INSERT,
        &sql,
        &BUILT_STEPS_INSERT_TYPES,
        &[
            &run.workflow_run_id,
            &run.retention_class_id,
            &state.step_seqs,
            &state.states,
            &state.task_run_ids,
            &state.child_workflow_run_ids,
            &state.due_ats,
            &state.started_ats,
            &state.ended_ats,
            &state.ended_ranks,
            &state.input_rank_bounds,
            &state.remaining_dependencies,
            &state.succeeded_dependencies,
            &state.failed_dependencies,
            &definition.kinds,
            &definition.static_inputs,
            &definition.signal_name_ids,
            &definition.match_key_digests,
            &definition.limit_key_digests,
            &run.changed_at,
            &run.wake_up_span_id,
            &state.outcome_error_code_ids,
            &state.outcome_signal_seqs,
            &state.envelopes,
        ],
        deadline,
    )
    .await;
    match inserted {
        Ok(()) => Ok(LeafAnswer::Answered(())),
        // The leaf of the steps is gone: the run is not built.
        Err(err) if is_undefined_table(&err) => Ok(LeafAnswer::LeafGone),
        Err(err) => Err(BrokerError::Statement(err)),
    }
}

/// The update of the changed step rows of one run in `steps_leaf`: an index
/// probe per element of the arrays `$3` to `$17`, then the update of each
/// probed row by its row id. A step to which the slice gave no value keeps the value of
/// its row: a child step has the output or the error of its child there already. So the
/// values of `$17` are the stored null of a timer and the errors that the engine itself
/// makes, which are short. It answers the count of updated rows.
pub(super) fn changed_steps_update_sql(steps_leaf: &str) -> String {
    format!(
        "WITH updated AS ( \
             UPDATE perennial.{steps_leaf} AS s \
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
                 failed_dependencies = c.failed_dependencies, \
                 outcome_error_code_id = coalesce(c.outcome_error_code_id, s.outcome_error_code_id), \
                 outcome_signal_seq = coalesce(c.outcome_signal_seq, s.outcome_signal_seq), \
                 envelope = coalesce(c.envelope, s.envelope) \
             FROM ( \
                 SELECT probe.row_id, u.* \
                 FROM unnest($3::int4[], $4::int2[], $5::uuid[], $6::uuid[], $7::timestamptz[], \
                             $8::timestamptz[], $9::timestamptz[], $10::int4[], $11::int4[], \
                             $12::int2[], $13::int2[], $14::int2[], $15::int4[], $16::int8[], \
                             $17::bytea[]) \
                      AS u(step_seq, state, task_run_id, child_workflow_run_id, due_at, \
                           started_at, ended_at, ended_rank, input_rank_bound, \
                           remaining_dependencies, succeeded_dependencies, failed_dependencies, \
                           outcome_error_code_id, outcome_signal_seq, envelope) \
                 CROSS JOIN LATERAL ( \
                     SELECT r.ctid AS row_id \
                     FROM perennial.{steps_leaf} AS r \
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
/// it, and the slice loaded it under the run's locks.
async fn update_changed_step_rows_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: FlushedRun<'_>,
    changed: &StepStateColumns<'_>,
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
            &changed.outcome_error_code_ids,
            &changed.outcome_signal_seqs,
            &changed.envelopes,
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
fn updated_count(row: Option<perennial_core_db::db::Row>) -> Result<i64, BrokerError> {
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

/// Writes the build's steps of `run`: the row of every step of `steps`, then
/// a ready step row for every step of `ready_set`. [`LeafAnswer::LeafGone`]: the
/// leaf of the steps is gone.
///
/// Errors: a statement failed (a step row or a ready step row of the run
/// already written fails it on the primary key); the transaction is aborted
/// then.
async fn insert_built_steps_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: FlushedRun<'_>,
    steps: &BTreeMap<i32, StepRow>,
    ready_set: &BTreeSet<i32>,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<()>, BrokerError> {
    let every_step: Vec<&StepRow> = steps.values().collect();
    let input_bytes =
        |step: &&StepRow| step.static_input.held(step.step_seq).map_or(0, <[u8]>::len);
    for batch in batches_of_statements(&every_step, input_bytes) {
        let insert = insert_step_rows_in(tx, log, run, batch, deadline);
        let LeafAnswer::Answered(()) = insert.await? else {
            return Ok(LeafAnswer::LeafGone);
        };
    }
    if !ready_set.is_empty() {
        let ready: Vec<i32> = ready_set.iter().copied().collect();
        let insert = INSERT_READY_STEPS
            .bind()
            .value(&run.workflow_run_id)
            .value(&ready)
            .finish();
        let _inserted_rows = execute_in(tx, log, &insert, deadline).await?;
    }
    Ok(LeafAnswer::Answered(()))
}

/// Writes the slice's changed steps of `run`: the rows of the changed steps
/// of `steps`, the ready step rows (the changed steps that are not ready lose
/// theirs; every step of `ready_set` has one).
///
/// Errors: a statement failed; the transaction is aborted then.
///
/// Panics: see [`update_changed_step_rows_in`].
async fn update_changed_steps_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: FlushedRun<'_>,
    steps: &BTreeMap<i32, StepRow>,
    ready_set: &BTreeSet<i32>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let changed = StepStateColumns::of_changed(steps);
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
    Ok(())
}

/// Writes the wake-up's steps of `run` (by `run.step_rows`: the build inserts
/// every step row, a slice updates the changed ones; then none is marked
/// changed), the ready step rows of `ready_set`, and the step counters of
/// `counters`. Commits nothing. [`LeafAnswer::LeafGone`]: the leaf of the steps is
/// gone at a build. A slice read the step rows before, so its transaction holds that
/// leaf, and the update finds it.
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
) -> Result<LeafAnswer<()>, BrokerError> {
    // Each write is boxed: a graph wake-up awaits the flush at six places, and
    // a debug build keeps a stack slot for every awaited future, so the box
    // keeps each slot to a pointer.
    match run.step_rows {
        StepRowsInLeaf::NoneYet { .. } => {
            let insert = Box::pin(insert_built_steps_in(
                tx, log, run, steps, ready_set, deadline,
            ));
            let LeafAnswer::Answered(()) = insert.await? else {
                return Ok(LeafAnswer::LeafGone);
            };
        }
        StepRowsInLeaf::EveryStep => {
            Box::pin(update_changed_steps_in(
                tx, log, run, steps, ready_set, deadline,
            ))
            .await?;
        }
    }
    record_step_changes(tx, log, run, steps, deadline).await?;
    update_run_counters_in(tx, log, run, counters, deadline).await?;
    for step in steps.values_mut() {
        step.dirty = false;
    }
    Ok(LeafAnswer::Answered(()))
}

/// The kind and the state of `step`, from its stored codes. Pure.
///
/// Errors: a code names no kind or no state.
fn kind_and_state_of(
    step: &StepRow,
) -> Result<(DurableStepKind, DurableStepState), ContractBreach> {
    let unknown = |column: &'static str, code: i16| {
        let step = format!("step {} of a graph run", step.step_seq);
        ContractBreach::outside_its_set(step, column, code)
    };
    let kind =
        DurableStepKind::from_db_code(step.kind).ok_or_else(|| unknown("kind", step.kind))?;
    let state =
        DurableStepState::from_db_code(step.state).ok_or_else(|| unknown("state", step.state))?;
    Ok((kind, state))
}

/// Writes the event of each step whose state differs from its state in the
/// leaf and whose change has an event of its own
/// ([`step_change_has_own_event`]), and sets the state in the leaf to the new
/// one.
///
/// Errors: a stored code of a step names nothing ([`kind_and_state_of`]), or a
/// statement failed; the transaction is aborted then.
async fn record_step_changes(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: FlushedRun<'_>,
    steps: &mut BTreeMap<i32, StepRow>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let mut changes = Vec::new();
    for step in steps.values_mut() {
        if step.state == step.state_in_leaf {
            continue;
        }
        step.state_in_leaf = step.state;
        let (kind, state) = kind_and_state_of(step)?;
        if step_change_has_own_event(kind, step.task_run_id, state) {
            changes.push(StepStateChange {
                step_seq: step.step_seq,
                step_kind: step.kind,
                state_after: step.state,
            });
        }
    }
    let events_leaf = events_leaf_of(run.run_leaf);
    record_step_changes_in(
        tx,
        log,
        StepEventScope {
            events_leaf: &events_leaf,
            workflow_run_id: run.workflow_run_id,
            retention_class_id: run.retention_class_id,
            wake_up_generation: run.wake_up_generation,
        },
        &changes,
        run.changed_at,
        deadline,
    )
    .await
}

/// Writes the step counters of `counters` to `run`'s row; the build's
/// flush also freezes the build (`build_stage = 1` and its shape), so the
/// build updates the run row once.
///
/// Errors: the statement failed; the transaction is aborted then.
const RUN_COUNTERS_UPDATE_TYPES: [ParameterType; 5] = [
    ParameterType::Uuid,
    ParameterType::Int2,
    ParameterType::Int4,
    ParameterType::Int4,
    ParameterType::Int4,
];

const RUN_BUILD_FLUSH_TYPES: [ParameterType; 6] = [
    ParameterType::Uuid,
    ParameterType::Int2,
    ParameterType::Int4,
    ParameterType::Int4,
    ParameterType::Int4,
    ParameterType::Int4,
];

async fn update_run_counters_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: FlushedRun<'_>,
    counters: &WorkflowRunLeafRow,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    match run.step_rows {
        StepRowsInLeaf::NoneYet { shape_id } => {
            let sql = format!(
                "UPDATE perennial.{} \
                 SET open_steps = $3, \
                     failed_steps = $4, \
                     next_ended_rank = $5, build_stage = 1::smallint, shape_id = $6 \
                 WHERE id = $1 AND retention_class_id = $2",
                run.run_leaf
            );
            execute_unnamed_in(
                tx,
                log,
                "graph_build_flush_run",
                &sql,
                &RUN_BUILD_FLUSH_TYPES,
                &[
                    &run.workflow_run_id,
                    &run.retention_class_id,
                    &counters.open_steps,
                    &counters.failed_steps,
                    &counters.next_ended_rank,
                    &shape_id,
                ],
                deadline,
            )
            .await?;
        }
        StepRowsInLeaf::EveryStep => {
            let sql = format!(
                "UPDATE perennial.{} \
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
                &RUN_COUNTERS_UPDATE_TYPES,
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
        }
    }
    Ok(())
}

#[cfg(test)]
mod column_allocation_tests {
    use super::*;
    use crate::durable::graph_steps::StaticInput;
    use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;

    fn sample_steps(total: i32, dirty_count: i32) -> BTreeMap<i32, StepRow> {
        let mut steps = BTreeMap::new();
        for seq in 0..total {
            let state = if seq % 3 == 0 {
                WorkflowStepState::Ready as i16
            } else {
                WorkflowStepState::Pending as i16
            };
            steps.insert(
                seq,
                StepRow {
                    step_seq: seq,
                    kind: DurableStepKind::QueuedTask.to_db_code(),
                    state,
                    state_in_leaf: state,
                    task_run_id: None,
                    child_workflow_run_id: None,
                    due_at: None,
                    started_at: None,
                    ended_at: None,
                    ended_rank: None,
                    input_rank_bound: None,
                    remaining_dependencies: 0,
                    succeeded_dependencies: 0,
                    failed_dependencies: 0,
                    static_input: StaticInput::Held(None),
                    limit_key_digest: None,
                    signal_wait: None,
                    value: StepRowValue::Unchanged,
                    dirty: seq < dirty_count,
                },
            );
        }
        steps
    }

    #[test]
    fn step_flush_columns_preallocate_exact_capacity_for_100_steps() {
        let steps = sample_steps(100, 60);

        let before_all = alloc_count_of_this_thread();
        let all_state = StepStateColumns::of(steps.values());
        let allocs_all = alloc_count_of_this_thread() - before_all;
        assert_eq!(all_state.step_seqs.len(), 100);
        assert_eq!(
            allocs_all, 15,
            "StepStateColumns::of must allocate once per column (15 total, 0 reallocs)"
        );

        let before_changed = alloc_count_of_this_thread();
        let changed = StepStateColumns::of_changed(&steps);
        let allocs_changed = alloc_count_of_this_thread() - before_changed;
        assert_eq!(changed.step_seqs.len(), 60);
        assert_eq!(
            allocs_changed, 15,
            "StepStateColumns::of_changed must allocate once per column (15 total, 0 reallocs)"
        );

        let every_step: Vec<&StepRow> = steps.values().collect();
        let before_defs = alloc_count_of_this_thread();
        let defs = StepDefinitionColumns::of(&every_step);
        let allocs_defs = alloc_count_of_this_thread() - before_defs;
        assert_eq!(defs.kinds.len(), 100);
        assert_eq!(
            allocs_defs, 5,
            "StepDefinitionColumns::of must allocate once per column (5 total, 0 reallocs)"
        );

        let before_not_ready = alloc_count_of_this_thread();
        let not_ready = all_state.not_ready_step_seqs();
        let allocs_not_ready = alloc_count_of_this_thread() - before_not_ready;
        assert_eq!(not_ready.len(), 66);
        assert_eq!(
            allocs_not_ready, 1,
            "not_ready_step_seqs must allocate once (0 reallocs)"
        );
    }
}

#[cfg(test)]
mod linear_batch_tests {
    use super::*;
    use perennial_core_store::test_support::queue_plans::{
        assert_linear_in_the_batch, BatchStatement,
    };

    #[tokio::test]
    async fn the_update_of_the_changed_steps_is_linear() {
        assert_linear_in_the_batch(
        "CREATE TABLE perennial.linear_steps PARTITION OF perennial.perennial_workflow_run_steps DEFAULT",
        &["linear_steps"],
        &[BatchStatement { name: CHANGED_STEPS_UPDATE, sql: &changed_steps_update_sql("linear_steps"), members: &["u", "c"] }],
    )
    .await;
    }
}
