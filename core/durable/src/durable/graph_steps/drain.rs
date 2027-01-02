//! The drain of a graph run in its ending: its open work ends or is let go.
//!
//! The parts of a drain, in their order:
//! 1. Every step that has not started is skipped, and every open sleep and signal
//!    wait is cancelled.
//! 2. The task runs whose attempt has not begun are cancelled. An ending that
//!    includes the running steps asks the running attempts to stop.
//! 3. The child runs that the graph keeps running are released, and the others get
//!    the cancel.
//!
//! A slice cancels and releases as much as it has room for ([`PhaseRoom`]), and
//! the next slice starts at once for the rest. The run is in its ending between
//! two slices, and a worker that takes a task run of such a run ends it without an
//! attempt, so no body starts. The children get the cancel in the slice that
//! leaves no part before it.
//!
//! The end of a step counts in no other node: every step that has not started is
//! skipped already.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;

use uuid::Uuid;

use super::due_waits::delete_open_waits_in;
use super::limit_prelock::LimitKey;
use super::run_steps::{
    StepEnd, CHILD_STEP, SIGNAL_WAIT_STEP, SLEEP_STEP, STEP_STARTED, TASK_STEP,
};
use super::slice::{SliceContext, SliceState};
use super::slice_end::{end_of_drained_run_in, SliceDecision};
use super::{
    child_at_parent_end_of, started_child_step_without_child, DELETE_INBOX_BY_STEPS,
    PEEK_OPEN_TASK_ATTEMPTS,
};
use crate::durable::child_cascade::{children_held_by_the_parent_in, ChildCommand, ParentRun};
use perennial_core_db::db::Transaction;
use perennial_core_model::catalog::{AttemptEndedBy, CancelCause, EndingTaskPolicy};
use perennial_core_model::core::defaults::END_BATCH_MAXIMUM;
use perennial_core_model::core::value_codec::CodecRoot;
use perennial_core_model::core::worker_bounds::UNHOSTED_OR_CODEC_RELEASE_DELAY;
use perennial_core_store::broker::core_rows::{column, execute_in, query_in};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::terminalization::{
    end_task_runs_in_tx, lock_entries_of_several_ends, EndBatchOptions, EndTaskRunItem,
    EndTaskRunItemOutcome, EndTaskRunKind,
};
use perennial_core_store::workflow_engine::graph_runtime::ChildAtParentEnd;
use perennial_core_store::workflow_engine::leaf_answer::LeafAnswer;
use perennial_core_store::workflow_engine::slice_work::{PhaseRoom, SlicePiece};
use perennial_core_store::workflow_engine::step_events::{
    events_leaf_of, record_released_children_in, StepEventScope,
};
use perennial_core_store::workflow_engine::stop_notices::{request_stops_in, StopRequestTime};

/// What a part of the drain left open that the next slice ends or releases.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DrainRest {
    Nothing,
    /// The part had no room, or no limit key lock, for the rest.
    OpenWork,
    /// A task run's end leaf is not made yet: maintenance creates it and the
    /// run tries again after a delay.
    WaitForLeaf,
}

/// Whether the cancellation batch of open task runs left any task run whose
/// end leaf is not made yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CancelTaskRunsRest {
    Done,
    WaitForLeaf,
}

/// Drains the run, which is in its ending, and decides what comes next: the end of
/// the run when no step is open, the next slice at once when the drain left
/// something, a delayed retry when a task run's end leaf is not made yet, and
/// else the next item of its inbox. [`LeafAnswer::LeafGone`]: the end of the run
/// needs a leaf of the step values, or a queued task run's end leaf is gone.
///
/// Errors: a statement failed, or a stored fact of the run broke its contract.
pub(super) async fn drain_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
) -> Result<LeafAnswer<SliceDecision>, BrokerError> {
    let task_policy = state.steps.run.ending_facts()?.task_policy();
    state.steps.skip_unstarted(ctx.start.db_now);
    Box::pin(cancel_open_waits_in(tx, ctx, state)).await?;
    let mut room = PhaseRoom::of(ctx.start.deadline);
    let stop = stop_open_task_runs_in(tx, ctx, state, task_policy, &mut room);
    let task_rest = match Box::pin(stop).await? {
        LeafAnswer::Answered(DrainRest::OpenWork) => {
            return Ok(LeafAnswer::Answered(SliceDecision::GoOn));
        }
        LeafAnswer::Answered(rest @ (DrainRest::Nothing | DrainRest::WaitForLeaf)) => rest,
        LeafAnswer::LeafGone => return Ok(LeafAnswer::LeafGone),
    };
    let release = release_children_in(tx, ctx, state, &mut room);
    if Box::pin(release).await? == DrainRest::OpenWork {
        return Ok(LeafAnswer::Answered(SliceDecision::GoOn));
    }
    send_cancel_to_children(ctx, state, task_policy)?;
    if task_rest == DrainRest::WaitForLeaf {
        return Ok(LeafAnswer::Answered(SliceDecision::GoOnAt(
            ctx.start.db_now + UNHOSTED_OR_CODEC_RELEASE_DELAY,
        )));
    }
    if state.steps.run.open_steps > 0 {
        return Ok(LeafAnswer::Answered(SliceDecision::WaitForInbox));
    }
    Ok(
        match Box::pin(end_of_drained_run_in(tx, ctx, state)).await? {
            LeafAnswer::Answered(end) => LeafAnswer::Answered(SliceDecision::End(end)),
            LeafAnswer::LeafGone => LeafAnswer::LeafGone,
        },
    )
}

/// Cancels every open sleep and signal wait.
async fn cancel_open_waits_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
) -> Result<(), BrokerError> {
    let waiting: Vec<i32> = state
        .steps
        .rows
        .values()
        .filter(|step| {
            step.state == STEP_STARTED && matches!(step.kind, SLEEP_STEP | SIGNAL_WAIT_STEP)
        })
        .map(|step| step.step_seq)
        .collect();
    delete_open_waits_in(tx, ctx, state, &waiting).await?;
    for step_seq in waiting {
        state
            .steps
            .end_unpropagated(step_seq, StepEnd::Cancelled, ctx.start.db_now);
    }
    Ok(())
}

/// An open task run whose attempt has not begun: the drain can end it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NotBegunTaskRun {
    step_seq: i32,
    task_run_id: Uuid,
    /// The limit key of the task run; `None` for one with no limit.
    pub limit_key: Option<LimitKey>,
}

/// The open task runs of the run that the drain does something with.
#[derive(Debug, Default)]
pub(super) struct OpenTaskRuns {
    /// In the order of the steps.
    pub not_begun: Vec<NotBegunTaskRun>,
    /// The task runs whose attempt runs.
    running: Vec<Uuid>,
}

/// Reads the queue entries of the open task runs. A task run that has ended has no
/// entry: its end is an item of the inbox.
///
/// Errors: the statement failed, or a row does not decode.
pub(super) async fn read_open_task_runs_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &SliceState,
) -> Result<OpenTaskRuns, BrokerError> {
    let steps: Vec<(i32, Uuid)> = state
        .steps
        .rows
        .values()
        .filter(|step| step.kind == TASK_STEP && step.state == STEP_STARTED)
        .filter_map(|step| step.task_run_id.map(|task_run| (step.step_seq, task_run)))
        .collect();
    let mut open = OpenTaskRuns::default();
    if steps.is_empty() {
        return Ok(open);
    }
    let task_runs: Vec<Uuid> = steps.iter().map(|(_, task_run)| *task_run).collect();
    let peek = PEEK_OPEN_TASK_ATTEMPTS.bind().value(&task_runs).finish();
    let entries = query_in(tx, ctx.start.log, &peek, ctx.start.deadline).await?;
    let mut found: BTreeMap<Uuid, (i16, Option<LimitKey>)> = BTreeMap::new();
    for entry in &entries {
        let task_run: Uuid = column(entry, &PEEK_OPEN_TASK_ATTEMPTS, "task_run_id")?;
        let entry_state: i16 = column(entry, &PEEK_OPEN_TASK_ATTEMPTS, "state")?;
        let limit: Option<i32> = column(entry, &PEEK_OPEN_TASK_ATTEMPTS, "run_limit_id")?;
        let digest: Option<Uuid> = column(entry, &PEEK_OPEN_TASK_ATTEMPTS, "limit_key_digest")?;
        let _one_entry_each = found.insert(task_run, (entry_state, limit.zip(digest)));
    }
    for (step_seq, task_run_id) in steps {
        match found.get(&task_run_id) {
            // Waiting, claimed, parked, waiting for a limit place, or due later: no
            // attempt runs.
            Some((1 | 2 | 4 | 6 | 7, limit_key)) => open.not_begun.push(NotBegunTaskRun {
                step_seq,
                task_run_id,
                limit_key: *limit_key,
            }),
            Some((3, _)) => open.running.push(task_run_id),
            // Asked to stop already, or ended.
            Some(_) | None => {}
        }
    }
    Ok(open)
}

/// Cancels the open task runs whose attempt has not begun, in the order of the
/// steps, as far as there is `room`. A task run whose limit key the slice did not
/// lock is for the next slice. A policy that includes the running steps asks the
/// running attempts to stop.
///
/// Errors: a statement failed.
async fn stop_open_task_runs_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    task_policy: EndingTaskPolicy,
    room: &mut PhaseRoom,
) -> Result<LeafAnswer<DrainRest>, BrokerError> {
    let open = match state.prelocked_open_task_runs.take() {
        Some(open) => open,
        None => Box::pin(read_open_task_runs_in(tx, ctx, state)).await?,
    };
    let locked: Vec<(i32, Uuid)> = open
        .not_begun
        .iter()
        .filter(|task_run| state.locked_keys.holds(task_run.limit_key))
        .map(|task_run| (task_run.step_seq, task_run.task_run_id))
        .collect();
    let mut to_cancel: Vec<(i32, Uuid)> = Vec::with_capacity(locked.len());
    for batch in locked.chunks(END_BATCH_MAXIMUM) {
        let hook_runs: usize = batch
            .iter()
            .map(|(step_seq, _)| state.hooks.hook_count_of(*step_seq))
            .sum();
        if !room.take(SlicePiece::with_statements(batch.len() + hook_runs)) {
            break;
        }
        to_cancel.extend_from_slice(batch);
    }
    let to_ask = match task_policy {
        EndingTaskPolicy::IncludeRunning => open.running,
        EndingTaskPolicy::WaitingOrClaimedOnly => Vec::new(),
    };
    if !to_cancel.is_empty() && !to_ask.is_empty() {
        // The ends lock the names of tasks, and a registration locks entries that run before
        // names. So the entries of the ends and of the requests come first.
        let entries: Vec<Uuid> = to_cancel
            .iter()
            .map(|(_, task_run)| *task_run)
            .chain(to_ask.iter().copied())
            .collect();
        let (log, deadline) = (ctx.start.log, ctx.start.deadline);
        Box::pin(lock_entries_of_several_ends(tx, log, &entries, deadline)).await?;
    }
    let cancelled = match Box::pin(cancel_task_runs_in(tx, ctx, state, &to_cancel)).await? {
        LeafAnswer::Answered(rest) => rest,
        LeafAnswer::LeafGone => return Ok(LeafAnswer::LeafGone),
    };
    let rest = match (to_cancel.len() == open.not_begun.len(), cancelled) {
        (false, _) => DrainRest::OpenWork,
        (true, CancelTaskRunsRest::WaitForLeaf) => DrainRest::WaitForLeaf,
        (true, CancelTaskRunsRest::Done) => DrainRest::Nothing,
    };
    Box::pin(ask_to_stop_in(tx, ctx, state, &to_ask)).await?;
    Ok(LeafAnswer::Answered(rest))
}

/// The end of the task run `task_run_id` that the ending of its run cancels before
/// its first attempt. Pure.
fn cancelled_by_the_ending(ctx: &SliceContext<'_>, task_run_id: Uuid) -> EndTaskRunItem {
    EndTaskRunItem {
        task_run_id,
        retention_class_id: ctx.start.begun.retention_class_id,
        codec_root: Some(CodecRoot::workflow_run(ctx.start.root_workflow_run_id)),
        ended_by: AttemptEndedBy::WorkflowRunEnding,
        fence: None,
        seat_end: None,
        exit_facts: None,
        kind: EndTaskRunKind::Cancelled {
            error_code: CancelCause::CancelledByWorkflowEnding.as_str().to_owned(),
            error_message: Some("workflow run ending".to_owned()),
            error_data: None,
        },
        key: perennial_core_store::broker::terminalization::RunKey::NoKey,
    }
}

/// Cancels the task runs of `to_cancel` (step, task run), and ends the step of each
/// one that the cancel ended. Such an end writes an inbox item for its run: the
/// slice deletes these items, because it knows the ends.
///
/// [`LeafAnswer::LeafGone`]: an item's end leaf is gone from an uncovered window, so
/// the caller rolls back and answers that the run is absent.
///
/// Errors: a statement failed.
async fn cancel_task_runs_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    to_cancel: &[(i32, Uuid)],
) -> Result<LeafAnswer<CancelTaskRunsRest>, BrokerError> {
    if to_cancel.is_empty() {
        return Ok(LeafAnswer::Answered(CancelTaskRunsRest::Done));
    }
    let (log, deadline) = (ctx.start.log, ctx.start.deadline);
    let step_of: BTreeMap<Uuid, i32> = to_cancel
        .iter()
        .map(|(step_seq, task_run)| (*task_run, *step_seq))
        .collect();
    let items: Vec<EndTaskRunItem> = to_cancel
        .iter()
        .map(|(_, task_run)| cancelled_by_the_ending(ctx, *task_run))
        .collect();
    // One call for every entry of the slice: it locks them all before it ends the
    // first one.
    let options = EndBatchOptions::of_run_locked_at(ctx.start.db_now);
    let end = end_task_runs_in_tx(tx, log, None, &items, options, deadline);
    let ended = Box::pin(end).await?;
    if ended.emitted_notices {
        state.emitted_notices = true;
    }
    let mut cancelled: Vec<i32> = Vec::with_capacity(to_cancel.len());
    let mut rest = CancelTaskRunsRest::Done;
    for (task_run, outcome) in ended.results {
        match outcome {
            EndTaskRunItemOutcome::Applied { .. } => {
                if let Some(step_seq) = step_of.get(&task_run) {
                    state
                        .steps
                        .end_unpropagated(*step_seq, StepEnd::Cancelled, ctx.start.db_now);
                    cancelled.push(*step_seq);
                }
            }
            EndTaskRunItemOutcome::LeafGone { .. } => return Ok(LeafAnswer::LeafGone),
            EndTaskRunItemOutcome::LeafNotMade { .. } => rest = CancelTaskRunsRest::WaitForLeaf,
            EndTaskRunItemOutcome::AlreadyApplied { .. }
            | EndTaskRunItemOutcome::LostClaim { .. }
            | EndTaskRunItemOutcome::SourceStateConflict { .. }
            | EndTaskRunItemOutcome::TaskAbsent => {}
        }
    }
    if !cancelled.is_empty() {
        let delete = DELETE_INBOX_BY_STEPS
            .bind()
            .value(&ctx.start.begun.workflow_run_id)
            .value(&cancelled)
            .finish();
        let _deleted: u64 = execute_in(tx, log, &delete, deadline).await?;
    }
    Ok(LeafAnswer::Answered(rest))
}

/// Asks the running attempts of the task runs `running` to stop, with a notice for
/// each.
///
/// Errors: a statement failed.
async fn ask_to_stop_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    running: &[Uuid],
) -> Result<(), BrokerError> {
    if running.is_empty() {
        return Ok(());
    }
    let _stopped = request_stops_in(
        tx,
        ctx.start.log,
        running,
        AttemptEndedBy::WorkflowRunEnding,
        StopRequestTime::RunLocked(ctx.start.db_now),
        ctx.start.deadline,
    )
    .await?;
    state.emitted_notices = true;
    Ok(())
}

/// The open child steps of the run whose graph gives their child `at_end` for the
/// end of its parent, as (step, child run), in the order of the steps. Pure.
///
/// Errors: a started child step names no child run, or has no child node.
fn open_children(
    ctx: &SliceContext<'_>,
    state: &SliceState,
    at_end: ChildAtParentEnd,
) -> Result<Vec<(i32, Uuid)>, BrokerError> {
    let run_id = ctx.start.begun.workflow_run_id;
    let mut children = Vec::new();
    for step in state.steps.rows.values() {
        if step.kind != CHILD_STEP || step.state != STEP_STARTED {
            continue;
        }
        let Some(child) = step.child_workflow_run_id else {
            return Err(started_child_step_without_child(run_id, step.step_seq));
        };
        if child_at_parent_end_of(ctx.start.shape, run_id, step.step_seq)? == at_end {
            children.push((step.step_seq, child));
        }
    }
    Ok(children)
}

/// Releases the child steps whose child keeps running, in the order of the steps,
/// as far as there is `room`: the run does not wait for them. While a pause of the
/// run holds one of these children, it sends the resume to each held child and
/// releases none: the next slice does, after the delivery.
///
/// Errors: a statement failed, or as [`open_children`].
async fn release_children_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    room: &mut PhaseRoom,
) -> Result<DrainRest, BrokerError> {
    let (log, deadline) = (ctx.start.log, ctx.start.deadline);
    let (begun, db_now) = (ctx.start.begun, ctx.start.db_now);
    let children = open_children(ctx, state, ChildAtParentEnd::KeepRunning)?;
    let ids: Vec<Uuid> = children.iter().map(|(_step_seq, child)| *child).collect();
    for child in &ids {
        state.cascades.withhold_pause(*child);
    }
    let parent = ParentRun {
        run: ctx.run(),
        run_leaf: ctx.leaves.runs,
    };
    let held = children_held_by_the_parent_in(tx, log, parent, &ids, deadline).await?;
    if !held.is_empty() {
        for child in held {
            state.cascades.send(child, ChildCommand::Resume);
        }
        return Ok(DrainRest::OpenWork);
    }
    let with_room = children
        .iter()
        .take_while(|(step_seq, _child)| {
            // The event of its step, and the event that names the child.
            let rows = 2 + state.hooks.hook_count_of(*step_seq);
            room.take(SlicePiece::in_set_statements(rows))
        })
        .count();
    let released = &children[..with_room];
    for (step_seq, _child) in released {
        state
            .steps
            .end_unpropagated(*step_seq, StepEnd::KeptRunning, db_now);
    }
    let events_leaf = events_leaf_of(ctx.leaves.runs);
    let scope = StepEventScope {
        events_leaf: &events_leaf,
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
        wake_up_generation: begun.claim_generation,
    };
    let record = record_released_children_in(tx, log, scope, released, db_now, deadline);
    Box::pin(record).await?;
    Ok(match with_room == children.len() {
        true => DrainRest::Nothing,
        false => DrainRest::OpenWork,
    })
}

/// Sends the cancel to every open child run that ends with its parent. The delivery
/// comes after the commit of the slice.
///
/// Errors: as [`open_children`].
fn send_cancel_to_children(
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    task_policy: EndingTaskPolicy,
) -> Result<(), BrokerError> {
    for (_step_seq, child) in open_children(ctx, state, ChildAtParentEnd::Cancel)? {
        state
            .cascades
            .send(child, ChildCommand::Cancel(task_policy));
    }
    Ok(())
}
