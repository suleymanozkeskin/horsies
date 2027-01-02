//! What reached the inbox of a graph run, as one slice takes it.
//!
//! The items are taken in the order of their seqs, and a slice takes a prefix of
//! them: it stops at the first item that has no room ([`PhaseRoom`]). The items
//! that it took are deleted with its commit, and the others stay for the next
//! slice, which starts at once. So the facts of a run are applied in the order in
//! which they came, whatever the number of slices.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::commands::take_command_in;
use super::run_steps::{RunSteps, StepEnd, STEP_KEPT_RUNNING, STEP_SUCCEEDED};
use super::slice::{SliceContext, SliceState};
use super::{
    error_code_id_in, inbox_shape_defect, inbox_step_missing, load_ended_child_row_in,
    started_child_step_without_child, try_match_graph_signal_in, upsert_published_value_in,
    EndedChildRow, InboxRow, DELETE_INBOX_ITEMS,
};
use crate::durable::child_cascade::keep_carried_items_in;
use crate::durable::step_ends::{
    write_step_end_rows_in, EndsOfRun, StepEnd as StepRowEnd, StepEndLeaves, StepEndValue,
};
use perennial_core_db::db::Transaction;
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::execute_in;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::step_value_home::{HeldStepError, HeldStepValue, SharedBytes};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::workflow_engine::args_merge::encode_plain_null_bytes;
use perennial_core_store::workflow_engine::child_failure::{
    child_ended_with_its_parent, child_run_failure_in, ChildRunFailure, EndedChild,
};
use perennial_core_store::workflow_engine::leaf_answer::LeafAnswer;
use perennial_core_store::workflow_engine::slice_work::{PhaseRoom, SlicePiece};
use perennial_core_store::workflow_engine::step_events::{
    events_leaf_of, record_duplicate_inbox_item_in, DroppedInboxKind, StepEventScope,
};
use perennial_core_store::workflow_engine::stored_run::{DurableStepKind, DurableStepState};

/// What a slice left in the inbox.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum InboxRest {
    /// The slice took every item.
    Nothing,
    /// Items stay: the slice does no more than write what it took.
    Items,
}

/// Takes the items of `inbox`, in their order, while the phase has room, and
/// deletes them. An item that the cascades to the child runs carry stays until
/// their delivery deletes it. [`LeafAnswer::LeafGone`]: an item needs a leaf of the run
/// that is gone, and no item is deleted.
///
/// Errors: a statement failed, or an item breaks its CHECK or names a step or a
/// child that has no row.
pub(super) async fn take_inbox_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    inbox: &[InboxRow],
) -> Result<LeafAnswer<InboxRest>, BrokerError> {
    let (log, deadline) = (ctx.start.log, ctx.start.deadline);
    let run_id = ctx.start.begun.workflow_run_id;
    let mut room = PhaseRoom::of(deadline);
    let mut taken: Vec<i64> = Vec::with_capacity(inbox.len());
    for item in inbox {
        if !room.take(piece_of(ctx, state, item)) {
            break;
        }
        match Box::pin(take_item_in(tx, ctx, state, item)).await? {
            LeafAnswer::Answered(()) => taken.push(item.seq),
            LeafAnswer::LeafGone => return Ok(LeafAnswer::LeafGone),
        }
    }
    let rest = match taken.len() == inbox.len() {
        true => InboxRest::Nothing,
        false => InboxRest::Items,
    };
    taken.retain(|seq| !state.cascades.carries(*seq));
    if !taken.is_empty() {
        let delete = DELETE_INBOX_ITEMS
            .bind()
            .value(&run_id)
            .value(&taken)
            .finish();
        let _deleted: u64 = execute_in(tx, log, &delete, deadline).await?;
    }
    keep_carried_items_in(tx, log, run_id, &state.cascades, deadline).await?;
    Ok(LeafAnswer::Answered(rest))
}

/// What `item` costs the slice. The set statements of the slice write the end of
/// a step task, with one row more for each end hook of the step; every other item
/// that changes something sends statements of its own. Pure.
fn piece_of(ctx: &SliceContext<'_>, state: &SliceState, item: &InboxRow) -> SlicePiece {
    let hook_runs = item
        .step_seq
        .map_or(0, |step_seq| state.hooks.hook_count_of(step_seq));
    let publishes = item
        .step_seq
        .and_then(|step_seq| ctx.start.shape.node(step_seq))
        .is_some_and(|node| node.kind.publish_as().is_some());
    match item.kind {
        1 if !publishes && !ended_before(&state.steps, item) => {
            SlicePiece::in_set_statements(hook_runs)
        }
        1 | 3 => SlicePiece::with_statements(hook_runs),
        2 | 4 => SlicePiece::with_statements(0),
        // A change or a reply changes nothing in a graph run, and an item of no
        // known kind ends the slice with its defect.
        _ => SlicePiece::in_set_statements(0),
    }
}

/// Whether the step that `item` names ended before the item. Pure.
fn ended_before(steps: &RunSteps, item: &InboxRow) -> bool {
    item.step_seq
        .and_then(|step_seq| steps.row(step_seq))
        .is_some_and(|step| step.state >= STEP_SUCCEEDED)
}

/// Takes one inbox item. [`LeafAnswer::LeafGone`]: the item needs a leaf of the run that
/// is gone: of the signals, of the events or of the published values.
async fn take_item_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    item: &InboxRow,
) -> Result<LeafAnswer<()>, BrokerError> {
    match item.kind {
        1 => Box::pin(take_step_end_in(tx, ctx, state, item)).await,
        2 => match item.signal_seq {
            Some(signal_seq) => Box::pin(take_signal_in(tx, ctx, state, signal_seq)).await,
            None => Ok(LeafAnswer::Answered(())),
        },
        3 => Box::pin(take_child_end_in(tx, ctx, state, item)).await,
        4 => Box::pin(take_command_in(tx, ctx, state, item))
            .await
            .map(LeafAnswer::Answered),
        // A change (5) or a reply (6) answers the wait of a durable function: a
        // graph consumes it.
        5 | 6 => Ok(LeafAnswer::Answered(())),
        _ => Err(inbox_shape_defect(
            ctx.start.begun.workflow_run_id,
            item,
            "has no kind 1 to 6",
        )),
    }
}

/// The step that `item` names, which has a row. Pure.
///
/// Errors: the item names no step, or a step with no row.
fn step_of_item(run_id: Uuid, steps: &RunSteps, item: &InboxRow) -> Result<i32, BrokerError> {
    let Some(step_seq) = item.step_seq else {
        return Err(inbox_shape_defect(run_id, item, "has no step"));
    };
    match steps.row(step_seq) {
        Some(_) => Ok(step_seq),
        None => Err(inbox_step_missing(run_id, item, step_seq).into()),
    }
}

/// Takes the end of the task run of a step: its outcome is in the leaf already.
/// [`LeafAnswer::LeafGone`]: the leaf of the published values is gone.
async fn take_step_end_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    item: &InboxRow,
) -> Result<LeafAnswer<()>, BrokerError> {
    let run_id = ctx.start.begun.workflow_run_id;
    let step_seq = step_of_item(run_id, &state.steps, item)?;
    if ended_before(&state.steps, item) {
        drop_duplicate_in(tx, ctx, step_seq, DroppedInboxKind::StepEnded).await?;
        return Ok(LeafAnswer::Answered(()));
    }
    let end = match item.outcome_kind {
        Some(1) => StepEnd::Succeeded,
        Some(2) => StepEnd::Failed,
        Some(3) => StepEnd::Cancelled,
        Some(_) | None => {
            return Err(inbox_shape_defect(
                run_id,
                item,
                "has no step outcome kind 1, 2 or 3",
            ))
        }
    };
    state.steps.end(step_seq, end, ctx.start.db_now);
    publish_after_end_in(tx, ctx, state, step_seq, end).await
}

/// Publishes the output of the step `step_seq` that ended as `end`, when it succeeded.
/// [`LeafAnswer::LeafGone`]: as [`publish_output_in`].
///
/// Errors: as [`publish_output_in`].
async fn publish_after_end_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    step_seq: i32,
    end: StepEnd,
) -> Result<LeafAnswer<()>, BrokerError> {
    match end == StepEnd::Succeeded {
        true => publish_output_in(tx, ctx, state, step_seq).await,
        false => Ok(LeafAnswer::Answered(())),
    }
}

/// Publishes the output of the succeeded step `step_seq` under the name that its
/// node gives, when it gives one. [`LeafAnswer::LeafGone`]: the leaf of the published
/// values is gone.
///
/// Errors: the statement failed, or the workflow does not declare the name.
async fn publish_output_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    step_seq: i32,
) -> Result<LeafAnswer<()>, BrokerError> {
    let WorkflowRunLocation {
        workflow_run_id,
        retention_class_id,
    } = ctx.run();
    let node = ctx.start.shape.node(step_seq);
    let Some(name) = node.and_then(|node| node.kind.publish_as()) else {
        return Ok(LeafAnswer::Answered(()));
    };
    let value_name_id = ctx
        .start
        .reg
        .declared_value_name_id(workflow_run_id, step_seq, name)?;
    let publish = upsert_published_value_in(
        tx,
        ctx.start.log,
        ctx.leaves.published_values,
        workflow_run_id,
        retention_class_id,
        value_name_id,
        step_seq,
        ctx.start.db_now,
        ctx.start.deadline,
    );
    let LeafAnswer::Answered(()) = publish.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    state.published_value_ids.push(value_name_id);
    Ok(LeafAnswer::Answered(()))
}

/// Drops an item of `kind` that came after the end of the step `step_seq`, with
/// the event 'duplicate inbox item dropped'.
async fn drop_duplicate_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    step_seq: i32,
    kind: DroppedInboxKind,
) -> Result<(), BrokerError> {
    let events_leaf = events_leaf_of(ctx.leaves.runs);
    let begun = ctx.start.begun;
    let scope = StepEventScope {
        events_leaf: &events_leaf,
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
        wake_up_generation: begun.claim_generation,
    };
    let (log, deadline) = (ctx.start.log, ctx.start.deadline);
    record_duplicate_inbox_item_in(tx, log, scope, step_seq, kind, ctx.start.db_now, deadline).await
}

/// Gives a signal that arrived to the first open wait that takes it. A signal
/// that no open wait takes stays buffered. [`LeafAnswer::LeafGone`]: the leaf of the
/// signals or of the published values is gone.
async fn take_signal_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    signal_seq: i64,
) -> Result<LeafAnswer<()>, BrokerError> {
    let begun = ctx.start.begun;
    let matched = Box::pin(try_match_graph_signal_in(
        tx,
        ctx.start.log,
        ctx.leaves.signals,
        ctx.leaves.published_values,
        begun.workflow_run_id,
        begun.retention_class_id,
        signal_seq,
        ctx.start.shape,
        ctx.start.reg,
        &mut state.steps.rows,
        &mut state.outcomes,
        &mut state.open_waits,
        &mut state.published_value_ids,
        ctx.start.db_now,
        ctx.start.deadline,
    ))
    .await?;
    let LeafAnswer::Answered(ended) = matched else {
        return Ok(LeafAnswer::LeafGone);
    };
    if let Some(step_seq) = ended {
        state
            .steps
            .end(step_seq, StepEnd::Succeeded, ctx.start.db_now);
    }
    Ok(LeafAnswer::Answered(()))
}

/// Takes the end of the child run of a step: the output or the failure of the
/// child becomes the outcome of the step. The run left the child of a released
/// step running: its end changes nothing here, and it is no duplicate.
/// [`LeafAnswer::LeafGone`]: as [`record_child_outcome_in`], or the leaf of the published
/// values is gone.
async fn take_child_end_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    item: &InboxRow,
) -> Result<LeafAnswer<()>, BrokerError> {
    let run_id = ctx.start.begun.workflow_run_id;
    let step_seq = step_of_item(run_id, &state.steps, item)?;
    let step_state = state.steps.row(step_seq).map(|step| step.state);
    if step_state == Some(STEP_KEPT_RUNNING) {
        return Ok(LeafAnswer::Answered(()));
    }
    if ended_before(&state.steps, item) {
        drop_duplicate_in(tx, ctx, step_seq, DroppedInboxKind::ChildEnded).await?;
        return Ok(LeafAnswer::Answered(()));
    }
    let child_of_step = state.steps.row(step_seq);
    let Some(child_id) = child_of_step.and_then(|step| step.child_workflow_run_id) else {
        return Err(started_child_step_without_child(run_id, step_seq));
    };
    let child = Box::pin(read_ended_child_in(tx, ctx, step_seq, child_id)).await?;
    let record = Box::pin(record_child_outcome_in(tx, ctx, state, step_seq, child));
    let LeafAnswer::Answered((end, value)) = record.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    state.steps.end(step_seq, end, ctx.start.db_now);
    Box::pin(write_child_step_end_in(tx, ctx, state, step_seq, value)).await?;
    publish_after_end_in(tx, ctx, state, step_seq, end).await
}

/// The row of the child run `child_id` of the step `step_seq`.
///
/// Errors: the child has no row. The end of a child writes the item in the
/// transaction that ends the child, and the row is in the range of the tree,
/// which cannot close while the parent runs: a missing child is a defect, never
/// an end made up from the item. The row lock of the parent holds this leaf, so no
/// drop can come before this read; a leaf that is gone all the same is the same
/// defect. The caller rolls back after an error.
async fn read_ended_child_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    step_seq: i32,
    child_id: Uuid,
) -> Result<EndedChildRow, BrokerError> {
    let begun = ctx.start.begun;
    let read = load_ended_child_row_in(
        tx,
        ctx.start.log,
        ctx.leaves.runs,
        child_id,
        begun.retention_class_id,
        ctx.start.deadline,
    );
    match Box::pin(read).await? {
        LeafAnswer::Answered(Some(child)) => Ok(child),
        LeafAnswer::Answered(None) | LeafAnswer::LeafGone => Err(ContractBreach::row_missing(
            format!(
                "the child run {child_id} of step {step_seq} of graph run {}, which has \
                 ended,",
                begun.workflow_run_id
            ),
            ctx.leaves.runs,
        )
        .into()),
    }
}

/// Writes the end of the child step `step_seq`, which `state` holds already, to its row
/// with `value`. Each child step has a statement of its own, in the time of its item: the
/// flush of the slice then sends no value of a child, whatever number of children ended
/// and however large their outputs are. The flush writes the event of the step.
///
/// Errors: the statement failed, or the row does not show the step as started.
///
/// Panics (a defect): `state` does not hold the end of the step.
async fn write_child_step_end_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &SliceState,
    step_seq: i32,
    value: StepEndValue,
) -> Result<(), BrokerError> {
    let run = ctx.run();
    let ended = state.steps.row(step_seq);
    let (Some(ended_rank), Some(step_state)) = (
        ended.and_then(|step| step.ended_rank),
        ended.and_then(|step| DurableStepState::from_db_code(step.state)),
    ) else {
        panic!(
            "graph run {}: the end of child step {step_seq} is written before the slice holds it",
            run.workflow_run_id
        );
    };
    let end = StepRowEnd {
        step_seq,
        kind: DurableStepKind::ChildWorkflow,
        task_run_id: None,
        state: step_state,
        ended_rank,
        value,
    };
    let at = EndsOfRun {
        leaves: StepEndLeaves {
            steps: ctx.leaves.steps,
            runs: ctx.leaves.runs,
        },
        run,
        ended_at: ctx.start.db_now,
    };
    write_step_end_rows_in(tx, ctx.start.log, at, &[end], ctx.start.deadline).await
}

/// Holds the outcome of the step `step_seq` from its ended child in `state`, and answers
/// how the step ended and the value of its row. The database copies the output of a
/// completed child as stored, and a failure keeps the code of the child. A child that ended with this run
/// ([`child_ended_with_its_parent`]) cancels the step; else it fails the step.
/// [`LeafAnswer::LeafGone`]: the leaf of the events with the cause of the end of the
/// child is gone.
async fn record_child_outcome_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    step_seq: i32,
    child: EndedChildRow,
) -> Result<LeafAnswer<(StepEnd, StepEndValue)>, BrokerError> {
    let (log, deadline) = (ctx.start.log, ctx.start.deadline);
    let begun = ctx.start.begun;
    let (end, on_the_row, value) = if child.state == WorkflowRunState::Completed.to_db_code() {
        let output = child.result_or_error;
        let output = output.unwrap_or_else(encode_plain_null_bytes);
        let value = HeldStepValue::Succeeded(SharedBytes::new(output));
        (
            StepEnd::Succeeded,
            StepEndValue::OutputOfChild(child.id),
            value,
        )
    } else {
        let ended = EndedChild {
            run: WorkflowRunLocation {
                workflow_run_id: child.id,
                retention_class_id: begun.retention_class_id,
            },
            state: child.state,
            stored: child.result_or_error.as_deref(),
        };
        let read = Box::pin(child_run_failure_in(tx, log, ended, deadline));
        let LeafAnswer::Answered(ChildRunFailure { code, envelope }) = read.await? else {
            return Ok(LeafAnswer::LeafGone);
        };
        let find = error_code_id_in(tx, log, ctx.start.reg, &code, deadline);
        let error_code_id = Box::pin(find).await?;
        let end = match child_ended_with_its_parent(child.state, state.steps.run.state) {
            true => StepEnd::Cancelled,
            false => StepEnd::Failed,
        };
        let error = HeldStepError::of_packed(&envelope).map_err(|cause| {
            let error = format!("the error of the child workflow run {}", child.id);
            ContractBreach::does_not_decode(error, cause)
        })?;
        let value = HeldStepValue::Failed(error);
        let on_the_row = StepEndValue::Error {
            error_code_id,
            envelope,
        };
        (end, on_the_row, value)
    };
    state.outcomes.insert(step_seq, value);
    Ok(LeafAnswer::Answered((end, on_the_row)))
}
