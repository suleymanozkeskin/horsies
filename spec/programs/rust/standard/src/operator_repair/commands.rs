//! Operator commands with exhaustive outcome matching. A command whose reply was lost (`MaybeApplied`) is safe to
//! make again, so the tool makes it again once.

use perennial::{
    Client, CommandOutcome, DurableRunRef, QuarantineId, Reason, VersionMoveOutcome, WorkflowRunId,
    sets::{UnblockReason, VersionMoveReason},
};

use crate::operator_repair::domain::RepairAction;

/// The action of an `unblock` that was not applied.
fn unblock_refused(reason: &UnblockReason) -> RepairAction {
    let detail = match reason {
        UnblockReason::RunAlreadyEnded(ended) => {
            format!("run already ended ({:?} at {})", ended.end, ended.ended_at)
        }
        other => format!("{}: {}", other.code(), other.detail().unwrap_or("")),
    };
    RepairAction::CommandRefused {
        command: "unblock",
        detail,
    }
}

/// The action of a `move_to_version` that was not applied.
fn move_refused(reason: &VersionMoveReason) -> RepairAction {
    let detail = match reason {
        VersionMoveReason::RunAlreadyEnded(ended) => {
            format!("run already ended ({:?} at {})", ended.end, ended.ended_at)
        }
        other => format!("{}: {}", other.code(), other.detail().unwrap_or("")),
    };
    RepairAction::CommandRefused {
        command: "move_to_version",
        detail,
    }
}

pub async fn unblock_run(
    app: &Client,
    run_id: WorkflowRunId,
    quarantine_id: &QuarantineId,
    reason: &str,
) -> RepairAction {
    // A ref by id: no definition check, values left encoded. The tool repairs durable-function runs.
    let run_ref = DurableRunRef::of_id(run_id);
    let first = app.unblock(&run_ref, quarantine_id, reason).await;
    let outcome = match first {
        CommandOutcome::MaybeApplied(_) => app.unblock(&run_ref, quarantine_id, reason).await,
        other => other,
    };
    match outcome {
        CommandOutcome::Applied { .. } | CommandOutcome::AlreadyInTargetState => {
            RepairAction::Unblocked
        }
        CommandOutcome::NotApplied(reason) => unblock_refused(&reason),
        CommandOutcome::MaybeApplied(maybe) => RepairAction::CommandRefused {
            command: "unblock",
            detail: format!("not confirmed: {}", maybe.reason),
        },
    }
}

pub async fn move_run_to_version(
    app: &Client,
    run_id: WorkflowRunId,
    version: u16,
    reason: &str,
) -> RepairAction {
    let run_ref = DurableRunRef::of_id(run_id);
    let first = app.move_to_version(&run_ref, version, reason).await;
    let outcome = match first {
        VersionMoveOutcome::MaybeApplied(_) => app.move_to_version(&run_ref, version, reason).await,
        other => other,
    };
    match outcome {
        VersionMoveOutcome::VersionMoveRecorded(recorded) => {
            RepairAction::MovedToVersion(recorded.version)
        }
        VersionMoveOutcome::NotApplied(reason) => move_refused(&reason),
        VersionMoveOutcome::MaybeApplied(maybe) => RepairAction::CommandRefused {
            command: "move_to_version",
            detail: format!("not confirmed: {}", maybe.reason),
        },
    }
}
