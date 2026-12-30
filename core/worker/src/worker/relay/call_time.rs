//! The times of a held call count from the call, not from its relay.
//!
//! A held call can wait for hours: no worker ran, or its app database was away.
//! The id of a run that the call makes carries the time of the call, so a delay
//! of one hour ends one hour after the call, and a call that is late then is due
//! at once. A relative deadline of a call without a due time counts from the call
//! too: when it passed already, the call is refused as one with a deadline in the
//! past. The run deadline of a workflow version counts from the due time of the
//! run, and stays as it is.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use uuid::Uuid;

use perennial_core_store::broker::outbox::{DecodedCallerCommand, HeldSignalCommand};
use perennial_core_store::history::enqueue::{PreparedTaskSend, TaskSendDeadline, TaskSendDue};
use perennial_core_store::history::identity::uuid7::uuid7_birth_at;
use perennial_core_store::workflow_engine::start::{
    PreparedWorkflowStart, WorkflowStartDeadline, WorkflowStartDue,
};

/// The time that is `after` the call that made `run_id`; `None` for an id with no
/// time or a time past the last one. The apply refuses both with their own codes,
/// so the item then keeps what the call wrote. Pure.
fn after_call(run_id: Uuid, after: Duration) -> Option<DateTime<Utc>> {
    let called_at = uuid7_birth_at(run_id)?;
    called_at.checked_add_signed(TimeDelta::from_std(after).ok()?)
}

/// Makes each time of `item` that counts from the call the time that it names.
pub(super) fn fix_send(item: &mut PreparedTaskSend) {
    match (item.due, item.deadline) {
        (TaskSendDue::Immediate, Some(TaskSendDeadline::AfterDue { duration, scope })) => {
            if let Some(instant) = after_call(item.task_run_id, duration) {
                item.deadline = Some(TaskSendDeadline::At { instant, scope });
            }
        }
        (TaskSendDue::AfterDelay(delay), _) => {
            if let Some(due_at) = after_call(item.task_run_id, delay) {
                item.due = TaskSendDue::At(due_at);
            }
        }
        (TaskSendDue::Immediate, Some(TaskSendDeadline::At { .. }) | None)
        | (TaskSendDue::At(_), _) => {}
    }
}

/// As [`fix_send`], for a start.
///
/// The start path moves a due time of the past to the relay's time, because no
/// run is due before it started. So a deadline after a delay is fixed here too.
pub(super) fn fix_start(item: &mut PreparedWorkflowStart) {
    let run_id = item.workflow_run_id;
    let delay = match item.due {
        WorkflowStartDue::Immediate => Duration::ZERO,
        WorkflowStartDue::AfterDelay(delay) => delay,
        WorkflowStartDue::At(_) => return,
    };
    match item.deadline {
        WorkflowStartDeadline::AfterDue(duration) => {
            let from_call = delay.checked_add(duration);
            if let Some(instant) = from_call.and_then(|after| after_call(run_id, after)) {
                item.deadline = WorkflowStartDeadline::At(instant);
            }
        }
        WorkflowStartDeadline::OfVersion
        | WorkflowStartDeadline::At(_)
        | WorkflowStartDeadline::NoDeadline => {}
    }
    match item.due {
        WorkflowStartDue::AfterDelay(delay) => {
            if let Some(due_at) = after_call(run_id, delay) {
                item.due = WorkflowStartDue::At(due_at);
            }
        }
        WorkflowStartDue::Immediate | WorkflowStartDue::At(_) => {}
    }
}

/// As [`fix_send`], for each run that the task command `command` makes.
pub(super) fn fix_task_command(command: &mut DecodedCallerCommand) {
    match command {
        DecodedCallerCommand::TaskSend(item) => fix_send(item),
        DecodedCallerCommand::TaskRerun(rerun) => fix_send(&mut rerun.send),
        DecodedCallerCommand::TaskSendBatch(batch) => batch.items.iter_mut().for_each(fix_send),
    }
}

/// As [`fix_start`], for the run that the signal command `command` can start.
pub(super) fn fix_signal_command(command: &mut HeldSignalCommand) {
    match command {
        HeldSignalCommand::Signal { .. } => {}
        HeldSignalCommand::SignalOrStart { start, .. } => fix_start(start),
    }
}
