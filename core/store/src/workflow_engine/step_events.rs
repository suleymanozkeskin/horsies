//! The workflow run events of two facts of the step engine: a step with no
//! task run that changed its state, and an inbox item that the wake-up
//! dropped as a duplicate. Each event row is written with its feed event in
//! the same statement.
//!
//! - A step change event (`NonTaskStepChange`) has the step, the state that
//!   the step has after the change as its code, and as its data the
//!   generation of the wake-up that wrote it (8 bytes, big-endian) and the
//!   kind of the step (2 bytes, big-endian), so a feed event names the kind
//!   of its step without a read of the step row.
//! - A dropped duplicate event (`DuplicateInboxDropped`) has the step and the
//!   inbox kind as its code.
//!
//! A graph run records its step changes once for each wake-up, at its flush
//! ([`record_step_changes_in`]: one event for the final state of a step). A
//! durable run records a step change in the transaction that writes it
//! ([`record_durable_step_change_in`]), through the same writer.
//!
//! No writer commits. A failed statement aborts the transaction.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{execute_unnamed_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::workflow_engine::run_events::{insert_durable_workflow_event_in, DurableWorkflowEvent};
use crate::workflow_engine::stored_run::{DurableStepKind, DurableStepState};
use perennial_core_db::db::{ParameterType, Transaction, WorkDeadline};
use perennial_core_model::catalog::WorkflowEventKind;
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::defaults::FEED_GROUP_EVENTS_MAXIMUM;

/// The events leaf of the run leaf `run_leaf`.
pub fn events_leaf_of(run_leaf: &str) -> String {
    run_leaf.replacen(
        "perennial_workflow_runs",
        "perennial_workflow_run_events",
        1,
    )
}

/// Whether a change of a step has an event of its own. Only the task run of
/// the step counts, for the events of a task run tell the changes of its step.
///
/// - A step of a kind that no task run carries has one for each change. A
///   child step is one of them, also when its child run exists.
/// - A step of a task kind with a task run has none. One that is open with no
///   task run has none either: the task run that comes tells its start.
/// - A step of a task kind that ended with no task run has one for that end:
///   it was skipped, or it was refused before its task run was made.
pub fn step_change_has_own_event(
    kind: DurableStepKind,
    task_run_id: Option<Uuid>,
    state_after: DurableStepState,
) -> bool {
    match (kind.carries_task_run(), task_run_id) {
        (false, _) => true,
        (true, Some(_)) => false,
        (true, None) => state_after.is_ended(),
    }
}

/// One step that changed its state, and whose change has an event of its own
/// ([`step_change_has_own_event`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StepStateChange {
    pub step_seq: i32,
    /// The stored kind of the step (`perennial_workflow_run_steps.kind`).
    pub step_kind: i16,
    /// The stored step state after the change.
    pub state_after: i16,
}

/// The run that the events belong to and the wake-up that writes them.
#[derive(Debug, Clone, Copy)]
pub struct StepEventScope<'leaf> {
    pub events_leaf: &'leaf str,
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
    /// The generation of the wake-up that writes the events.
    pub wake_up_generation: i64,
}

fn step_change_events_sql(events_leaf: &str) -> String {
    events_with_feed_group_sql(&format!(
        "INSERT INTO perennial.{events_leaf} ( \
             workflow_run_id, seq, at, step_seq, kind, code, retention_class_id, data \
         ) \
         SELECT $1, pg_catalog.nextval('perennial.perennial_workflow_run_event_seq'::regclass), $8, \
                u.step_seq, $4::smallint, u.state_after, $2, $3::bytea || int2send(u.step_kind) \
         FROM unnest($5::int4[], $6::int2[], $7::int2[]) \
              WITH ORDINALITY AS u(step_seq, state_after, step_kind, ord) \
         ORDER BY u.ord"
    ))
}

fn released_child_events_sql(events_leaf: &str) -> String {
    events_with_feed_group_sql(&format!(
        "INSERT INTO perennial.{events_leaf} ( \
             workflow_run_id, seq, at, step_seq, kind, code, retention_class_id, data \
         ) \
         SELECT $1, pg_catalog.nextval('perennial.perennial_workflow_run_event_seq'::regclass), $3, \
                u.step_seq, $4::smallint, NULL, $2, uuid_send(u.child_run_id) \
         FROM unnest($5::int4[], $6::uuid[]) \
              WITH ORDINALITY AS u(step_seq, child_run_id, ord) \
         ORDER BY u.ord"
    ))
}

/// The statement of `insert_events`, which inserts events of steps into the events
/// leaf of their run, with one feed group for all of them, in the order of their
/// seqs. Pure.
fn events_with_feed_group_sql(insert_events: &str) -> String {
    format!(
        "WITH ins AS ( \
             {insert_events} \
             RETURNING workflow_run_id, seq, kind, code, at, data, step_seq \
         ) \
         INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
         SELECT pg_current_xact_id()::text::bigint, \
                pg_catalog.nextval('perennial.perennial_feed_pending_seq'::regclass), \
                count(*)::smallint, \
                string_agg( \
                    perennial.perennial_feed_event( \
                        8::smallint, ins.workflow_run_id, NULL::uuid, ins.kind, ins.code, \
                        ins.seq, ins.at, \
                        perennial.perennial_feed_workflow_event_data(ins.data, ins.step_seq, 0::smallint), \
                        NULL::text \
                    ), \
                    ''::bytea ORDER BY ins.seq \
                ) \
         FROM ins \
         HAVING count(*) > 0"
    )
}

/// Writes one event "step change" for each of `changes`, in their order, with
/// one feed group for each [`FEED_GROUP_EVENTS_MAXIMUM`] events. `at` is the
/// time of the operation that changed the steps: the time of their rows.
///
/// Effects: inserts event rows and feed group rows. Writes nothing when
/// `changes` is empty. Does not commit.
///
/// Errors: a statement failed; the transaction is aborted then.
#[compiled_once]
pub async fn record_step_changes_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    scope: StepEventScope<'_>,
    changes: &[StepStateChange],
    at: DateTime<Utc>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    tx.watch_spans(scope.workflow_run_id, scope.retention_class_id);
    let sql = step_change_events_sql(scope.events_leaf);
    let kind = WorkflowEventKind::NonTaskStepChange.to_db_code();
    let generation = scope.wake_up_generation.to_be_bytes().to_vec();
    for chunk in changes.chunks(FEED_GROUP_EVENTS_MAXIMUM) {
        let steps: Vec<i32> = chunk.iter().map(|change| change.step_seq).collect();
        let states: Vec<i16> = chunk.iter().map(|change| change.state_after).collect();
        let kinds: Vec<i16> = chunk.iter().map(|change| change.step_kind).collect();
        execute_unnamed_in(
            tx,
            log,
            "step_events_record_step_changes",
            &sql,
            &[
                ParameterType::Uuid,
                ParameterType::Int2,
                ParameterType::Bytea,
                ParameterType::Int2,
                ParameterType::Int4Array,
                ParameterType::Int2Array,
                ParameterType::Int2Array,
                ParameterType::Timestamptz,
            ],
            &[
                &scope.workflow_run_id,
                &scope.retention_class_id,
                &generation,
                &kind,
                &steps,
                &states,
                &kinds,
                &at,
            ],
            deadline,
        )
        .await?;
    }
    Ok(())
}

/// Writes the step change event of one step of a durable run, in the
/// transaction that changed the step, at the time `at` of the step's row. A
/// step of a task kind ([`DurableStepKind::carries_task_run`]) has its task run
/// here and writes none: its task run has its own events. A step that failed
/// before a task run was made goes through [`step_change_has_own_event`] and
/// [`record_step_changes_in`], the recorder of a graph run.
///
/// Effects: inserts one event row and one feed group, or nothing for a step
/// with a task run. Does not commit.
///
/// Errors: a statement failed; the transaction is aborted then.
pub async fn record_durable_step_change_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    scope: StepEventScope<'_>,
    kind: DurableStepKind,
    step_seq: i32,
    state_after: DurableStepState,
    at: DateTime<Utc>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    tx.watch_spans(scope.workflow_run_id, scope.retention_class_id);
    match kind.carries_task_run() {
        true => Ok(()),
        false => {
            let change = StepStateChange {
                step_seq,
                step_kind: kind.to_db_code(),
                state_after: state_after.to_db_code(),
            };
            record_step_changes_in(tx, log, scope, &[change], at, deadline).await
        }
    }
}

/// Writes one event "child step kept running" for each of `released` (the step and its
/// child run, which goes on), in their order, at the time `at`, with one feed group
/// for each [`FEED_GROUP_EVENTS_MAXIMUM`] events.
///
/// Effects: inserts event rows and feed group rows. Writes nothing when `released`
/// is empty. Does not commit.
///
/// Errors: a statement failed; the transaction is aborted then.
pub async fn record_released_children_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    scope: StepEventScope<'_>,
    released: &[(i32, Uuid)],
    at: DateTime<Utc>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let sql = released_child_events_sql(scope.events_leaf);
    let kind = WorkflowEventKind::ChildStepKeptRunning.to_db_code();
    for chunk in released.chunks(FEED_GROUP_EVENTS_MAXIMUM) {
        let steps: Vec<i32> = chunk.iter().map(|(step_seq, _child)| *step_seq).collect();
        let children: Vec<Uuid> = chunk.iter().map(|(_step_seq, child)| *child).collect();
        execute_unnamed_in(
            tx,
            log,
            "step_events_record_released_children",
            &sql,
            &[
                ParameterType::Uuid,
                ParameterType::Int2,
                ParameterType::Timestamptz,
                ParameterType::Int2,
                ParameterType::Int4Array,
                ParameterType::UuidArray,
            ],
            &[
                &scope.workflow_run_id,
                &scope.retention_class_id,
                &at,
                &kind,
                &steps,
                &children,
            ],
            deadline,
        )
        .await?;
    }
    Ok(())
}

/// The kind of an inbox item that the step engine drops as a duplicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DroppedInboxKind {
    /// A step task ended (inbox kind 1) for a step that already ended.
    StepEnded,
    /// A child workflow ended (inbox kind 3) for a step that already ended.
    ChildEnded,
}

impl DroppedInboxKind {
    /// The inbox kind code that the event stores.
    pub const fn code(self) -> i16 {
        match self {
            Self::StepEnded => 1,
            Self::ChildEnded => 3,
        }
    }
}

/// Writes the event "inbox item dropped as a duplicate" for the item of
/// `kind` that met the already ended step `step_seq`, at `at`.
///
/// Effects: inserts one event row and its feed group. Does not commit.
///
/// Errors: a statement failed; the transaction is aborted then.
pub async fn record_duplicate_inbox_item_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    scope: StepEventScope<'_>,
    step_seq: i32,
    kind: DroppedInboxKind,
    at: DateTime<Utc>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let _event_seq = insert_durable_workflow_event_in(
        tx,
        log,
        scope.events_leaf,
        (scope.workflow_run_id, scope.retention_class_id),
        &DurableWorkflowEvent {
            at,
            kind: WorkflowEventKind::DuplicateInboxDropped,
            code: Some(kind.code()),
            step_seq: Some(step_seq),
            data: None,
            state_after: None,
        },
        deadline,
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every kind and every state: a task run tells the changes of its step, an
    /// open step of a task kind waits for its task run, and each other change
    /// has an event of its own.
    #[test]
    fn a_change_has_its_own_event_when_no_task_run_tells_it() {
        let kinds: Vec<DurableStepKind> =
            (1..=19).filter_map(DurableStepKind::from_db_code).collect();
        let states: Vec<DurableStepState> =
            (1..=8).filter_map(DurableStepState::from_db_code).collect();
        assert_eq!((kinds.len(), states.len()), (19, 8));
        for &kind in &kinds {
            for &state in &states {
                let task_kind = matches!(
                    kind,
                    DurableStepKind::QueuedTask
                        | DurableStepKind::InlineTask
                        | DurableStepKind::DatabaseTask
                );
                let ended = !matches!(
                    state,
                    DurableStepState::Pending | DurableStepState::Ready | DurableStepState::Started
                );
                assert_eq!(
                    step_change_has_own_event(kind, Some(Uuid::nil()), state),
                    !task_kind,
                    "{kind:?} with a task run, {state:?}"
                );
                assert_eq!(
                    step_change_has_own_event(kind, None, state),
                    !task_kind || ended,
                    "{kind:?} with no task run, {state:?}"
                );
            }
        }
    }
}
