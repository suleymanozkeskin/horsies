//! The commands in the inbox of a graph run.
//!
//! The commands 1 to 5 are the follow-up of a command whose compare-and-swap
//! already changed the state (`workflow_engine::lifecycle`), and 1 and 2 also of
//! a parent's pause or resume that an earlier wake-up applied
//! (`workflow_engine::child_cascade`); the commands 7 and 8 are a parent's
//! cascade, which this wake-up applies.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::slice::{SliceContext, SliceState, RUN_ACTIVE, RUN_ENDING, RUN_PAUSED};
use super::slice_end::{enter_ending_in, Ending};
use super::{
    inbox_shape_defect, started_children_of, unpark_step_tasks_in, InboxRow, LOAD_INBOX_ITEMS,
    PARK_WAITING_STEP_TASKS,
};
use crate::durable::child_cascade::{
    is_pause_of_the_parent, write_change_by_parent_in, ChangeByParent, ChildCommand,
};
use perennial_core_db::db::Transaction;
use perennial_core_model::catalog::{
    EndingTaskPolicy, PauseReason, WorkflowRunState, WorkflowStateChangeCause,
};
use perennial_core_store::broker::core_rows::execute_in;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::workflow_engine::run_ending::ending_command_policy;

/// Applies the command of `item`. A pause, a resume, an unblock or a parent's
/// cascade that the run's state does not take, a parent's resume of a run that
/// another command paused, and a pending version move (6), change nothing here.
///
/// Errors: a statement failed, or the item breaks its CHECK.
pub(super) async fn take_command_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    item: &InboxRow,
) -> Result<(), BrokerError> {
    match (item.command, state.steps.run.state) {
        (Some(1), RUN_PAUSED) => Box::pin(pause_steps_in(tx, ctx, state, item)).await,
        (Some(2), RUN_ACTIVE) => Box::pin(resume_steps_in(tx, ctx, state, item)).await,
        (Some(4), RUN_ACTIVE) => Box::pin(unpark_in(tx, ctx, state)).await,
        (Some(8), RUN_ACTIVE) => {
            Box::pin(change_by_parent_in(tx, ctx, state, ChangeByParent::Pause)).await?;
            Box::pin(pause_steps_in(tx, ctx, state, item)).await
        }
        (Some(7), RUN_PAUSED) if is_pause_of_the_parent(state.steps.run.pause_reason) => {
            Box::pin(change_by_parent_in(tx, ctx, state, ChangeByParent::Resume)).await?;
            Box::pin(resume_steps_in(tx, ctx, state, item)).await
        }
        (Some(3), _) => Box::pin(end_by_command_in(tx, ctx, state, item, EndCommand::Cancel)).await,
        (Some(5), _) => Box::pin(end_by_command_in(tx, ctx, state, item, EndCommand::Fail)).await,
        (Some(1 | 2 | 4 | 6 | 7 | 8), _) => Ok(()),
        (Some(_) | None, _) => Err(inbox_shape_defect(
            ctx.start.begun.workflow_run_id,
            item,
            "has no command 1 to 8",
        )),
    }
}

/// Writes the state change of a pause or a resume of the parent.
async fn change_by_parent_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    change: ChangeByParent,
) -> Result<(), BrokerError> {
    write_change_by_parent_in(
        tx,
        ctx.start.log,
        (ctx.leaves.runs, ctx.run()),
        change,
        ctx.start.db_now,
        ctx.start.deadline,
    )
    .await?;
    state.emitted_notices = true;
    (state.steps.run.state, state.steps.run.pause_reason) = match change {
        ChangeByParent::Pause => (RUN_PAUSED, Some(PauseReason::Parent.to_db_code())),
        ChangeByParent::Resume => (RUN_ACTIVE, None),
    };
    Ok(())
}

/// Parks the waiting step tasks (`state 1 -> 4`), so that no worker claims them,
/// and passes the pause of `item` on to the open child runs.
async fn pause_steps_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    item: &InboxRow,
) -> Result<(), BrokerError> {
    let run_id = ctx.start.begun.workflow_run_id;
    let park = PARK_WAITING_STEP_TASKS
        .bind()
        .value(&run_id)
        .value(&ctx.start.db_now)
        .finish();
    let _parked: u64 = execute_in(tx, ctx.start.log, &park, ctx.start.deadline).await?;
    let children = started_children_of(run_id, &state.steps.rows)?;
    state
        .cascades
        .carry(item.seq, &children, ChildCommand::Pause);
    Ok(())
}

/// Unparks the parked step tasks, and passes the resume of `item` on to the open
/// child runs.
async fn resume_steps_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    item: &InboxRow,
) -> Result<(), BrokerError> {
    unpark_in(tx, ctx, state).await?;
    let children = started_children_of(ctx.start.begun.workflow_run_id, &state.steps.rows)?;
    state
        .cascades
        .carry(item.seq, &children, ChildCommand::Resume);
    Ok(())
}

/// Unparks the parked step tasks, as an unblock and a resume do.
async fn unpark_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
) -> Result<(), BrokerError> {
    let run_id = ctx.start.begun.workflow_run_id;
    if unpark_step_tasks_in(tx, ctx.start.log, run_id, ctx.start.deadline).await? {
        state.emitted_notices = true;
    }
    Ok(())
}

/// A command that ends the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EndCommand {
    Cancel,
    Fail,
}

/// Moves an active or paused run to the ending of `command`. A run that is in
/// its ending keeps its end: a command that includes the running steps widens
/// its task policy, and every other one changes nothing.
async fn end_by_command_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    item: &InboxRow,
    command: EndCommand,
) -> Result<(), BrokerError> {
    let task_policy = ending_command_policy(
        LOAD_INBOX_ITEMS.name(),
        ctx.start.begun.workflow_run_id,
        item.seq,
        item.ending_task_policy,
    )?;
    let run = &state.steps.run;
    let widens = run.state == RUN_ENDING
        && task_policy == EndingTaskPolicy::IncludeRunning
        && run.ending_task_policy == Some(EndingTaskPolicy::WaitingOrClaimedOnly.to_db_code());
    if !matches!(run.state, RUN_ACTIVE | RUN_PAUSED) && !widens {
        return Ok(());
    }
    let (end, cause) = match (command, run.parent_workflow_run_id) {
        (EndCommand::Fail, _) => (
            WorkflowRunState::Failed,
            WorkflowStateChangeCause::EndingByOperatorFail,
        ),
        (EndCommand::Cancel, Some(_parent)) => (
            WorkflowRunState::Cancelled,
            WorkflowStateChangeCause::EndingByParentCancel,
        ),
        (EndCommand::Cancel, None) => (
            WorkflowRunState::Cancelled,
            WorkflowStateChangeCause::EndingByOperatorCancel,
        ),
    };
    let ending = Ending {
        end,
        task_policy,
        cause,
        error: None,
    };
    enter_ending_in(tx, ctx, state, ending).await
}
