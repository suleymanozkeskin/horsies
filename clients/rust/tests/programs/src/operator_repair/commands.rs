//! Operator commands with exhaustive result matching and one lost-reply repair.

use horsies::{
    Client, CommandError, QuarantineId, RepeatError, RepeatRefusal, WorkflowRunId, WorkflowRunRef,
};

use crate::operator_repair::domain::RepairAction;

fn describe_repeat_error<S>(command: &'static str, error: RepeatError<S>) -> RepairAction {
    let detail = match error {
        RepeatError::Refused(RepeatRefusal::RunAlreadyEnded(ended)) => {
            format!("run already ended ({:?} at {})", ended.end, ended.ended_at)
        }
        RepeatError::OutcomeUnknowable(r) => {
            format!("outcome unknowable (runs {:?}): {r}", r.run_ids)
        }
        other => other.to_string(),
    };
    RepairAction::CommandRefused { command, detail }
}

pub async fn unblock_run(
    app: &Client,
    run_id: WorkflowRunId,
    quarantine_id: &QuarantineId,
    reason: &str,
) -> RepairAction {
    let run_ref = WorkflowRunRef::of_id(run_id);
    match app.unblock(&run_ref, quarantine_id, reason).await {
        Ok(_applied) => RepairAction::Unblocked,
        Err(CommandError::OutcomeUnknown(lost)) => match app.repeat(lost).await {
            Ok(_repaired) => RepairAction::Unblocked,
            Err(error) => describe_repeat_error("unblock", error),
        },
        Err(CommandError::RunAlreadyEnded(ended)) => RepairAction::CommandRefused {
            command: "unblock",
            detail: format!("run already ended ({:?} at {})", ended.end, ended.ended_at),
        },
        Err(other) => RepairAction::CommandRefused {
            command: "unblock",
            detail: other.to_string(),
        },
    }
}

pub async fn move_run_to_version(
    app: &Client,
    run_id: WorkflowRunId,
    version: u16,
    reason: &str,
) -> RepairAction {
    let run_ref = WorkflowRunRef::of_id(run_id);
    match app.move_to_version(&run_ref, version, reason).await {
        Ok(recorded) => RepairAction::MovedToVersion(recorded.version),
        Err(CommandError::OutcomeUnknown(lost)) => match app.repeat(lost).await {
            Ok(repaired) => RepairAction::MovedToVersion(repaired.answer.version),
            Err(error) => describe_repeat_error("move_to_version", error),
        },
        Err(CommandError::RunAlreadyEnded(ended)) => RepairAction::CommandRefused {
            command: "move_to_version",
            detail: format!("run already ended ({:?} at {})", ended.end, ended.ended_at),
        },
        Err(other) => RepairAction::CommandRefused {
            command: "move_to_version",
            detail: other.to_string(),
        },
    }
}
