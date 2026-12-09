//! The recorded commands of a durable function to another workflow run (step
//! kind 7): pause, resume, unblock, fail, cancel and the version move.
//!
//! One frontier transaction applies the command and records its answer:
//! - the run rows of this run and of the target, in ascending id order, as
//!   the first rows (this run's row with its fence and lock X), then the
//!   command's body (the target's lock X, the command id probe, the decision
//!   and the writes; `workflow_engine::lifecycle`);
//! - the step, written ended: completed with the answer, or failed with the
//!   recorded refusal (`RECORDED_COMMAND_REFUSED`) or the target's absence
//!   (`RECORDED_COMMAND_TARGET_ABSENT`).
//!
//! The command id is made from this run's id and the step number, so a
//! frontier made again has no second effect, and a replay reads the record and
//! never commands again. A command from a run takes the run's sibling cause of
//! each operator cause, and a command on the run's own self is refused
//! (`CommandOnOwnRun`).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    decode_record, encode_record, RecordedOutcome, RecordedRefusalCode, RecordedStepWrite,
    RECORDED_CALL_CHECKOUT,
};
use crate::broker::core_rows::checkout_batch;
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::{WorkflowAbsenceReason, WorkflowRunLocation};
use crate::db::IsolationLevel;
use crate::worker::executor::protocol::WakeUpPhase;
use crate::workflow_engine::durable::frontier::{read_clock_and_limit_in, DurableContext};
use crate::workflow_engine::durable::replay::{compute_durable_input_digest, ReplayDecision};
use crate::workflow_engine::durable::{DurableBodyError, DurableStepKind};
use crate::workflow_engine::lifecycle::{
    run_command_locked_in_tx, validate_command, CommandAnswer, CommandError, CommandIssuer,
    CommandOutcome, CommandRefusal, NoWriteAnswer, WorkflowRunCommand, WorkflowRunCommandAction,
};

/// The recorded answer of a command from this run to another workflow run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordedWorkflowCommand {
    /// The command applied, or found its target in the state that it sets.
    Answered(CommandAnswer),
    /// The target refused the command; nothing changed.
    Refused(CommandRefusal),
    /// No target run.
    Absent(WorkflowAbsenceReason),
}

/// The digest input of a command: its kind, the facts of its action and its
/// reason. Pure.
fn command_digest_input(action: WorkflowRunCommandAction, reason: &str) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(16 + reason.len());
    match action {
        WorkflowRunCommandAction::Pause => bytes.push(1),
        WorkflowRunCommandAction::Resume => bytes.push(2),
        WorkflowRunCommandAction::Unblock { quarantine } => {
            bytes.push(3);
            bytes.extend_from_slice(&quarantine.event_seq().to_be_bytes());
        }
        WorkflowRunCommandAction::Fail { running_steps } => {
            bytes.push(4);
            bytes.extend_from_slice(&running_steps.to_db_code().to_be_bytes());
        }
        WorkflowRunCommandAction::Cancel { running_steps } => {
            bytes.push(5);
            bytes.extend_from_slice(&running_steps.to_db_code().to_be_bytes());
        }
        WorkflowRunCommandAction::MoveToVersion { version } => {
            bytes.push(6);
            bytes.extend_from_slice(&version.to_be_bytes());
        }
    }
    bytes.extend_from_slice(reason.as_bytes());
    bytes
}

/// The recorded answer of a command from the command's outcome. Pure.
///
/// Panics (a defect, with the command and the cause): an error of the command
/// body that it never gives inside a caller's transaction (a refusal or an
/// absence as an error, a validation error, a lost commit reply).
fn recorded_command_of(
    command: &WorkflowRunCommand,
    outcome: Result<CommandOutcome, CommandError>,
) -> Result<RecordedWorkflowCommand, DurableBodyError> {
    match outcome {
        Ok(CommandOutcome::Written(written)) => {
            Ok(RecordedWorkflowCommand::Answered(written.answer()))
        }
        Ok(CommandOutcome::NothingWritten(NoWriteAnswer::Answer(answer))) => {
            Ok(RecordedWorkflowCommand::Answered(answer))
        }
        Ok(CommandOutcome::NothingWritten(NoWriteAnswer::Refused(refusal))) => {
            Ok(RecordedWorkflowCommand::Refused(refusal))
        }
        Ok(CommandOutcome::NothingWritten(NoWriteAnswer::Absent(reason))) => {
            Ok(RecordedWorkflowCommand::Absent(reason))
        }
        Err(CommandError::Broker(broker)) => Err(DurableBodyError::Broker(broker)),
        Err(
            other @ (CommandError::Refused(_)
            | CommandError::Absent(_)
            | CommandError::Invalid(_)
            | CommandError::OutcomeUnknown { .. }),
        ) => panic!(
            "recorded {:?} command {} on workflow run {}: the command body gave {other}, \
             which it gives only to an app call",
            command.action, command.command_id, command.target.workflow_run_id
        ),
    }
}

/// How a recorded command's step ends: completed with the answer, or failed
/// with its refusal or the target's absence.
fn command_step_outcome(
    recorded: &RecordedWorkflowCommand,
) -> Result<RecordedOutcome, DurableBodyError> {
    Ok(match recorded {
        RecordedWorkflowCommand::Answered(_) => {
            RecordedOutcome::Completed(encode_record(recorded)?)
        }
        RecordedWorkflowCommand::Refused(_) => RecordedOutcome::Refused {
            code: RecordedRefusalCode::CommandRefused,
            detail: encode_record(recorded)?,
        },
        RecordedWorkflowCommand::Absent(_) => RecordedOutcome::Refused {
            code: RecordedRefusalCode::CommandTargetAbsent,
            detail: encode_record(recorded)?,
        },
    })
}

impl DurableContext {
    /// Commands another workflow run as a recorded command (step kind 7):
    /// pause, resume, unblock, fail, cancel or a version move.
    ///
    /// Errors: an invalid reason ([`DurableBodyError::InvalidCall`], nothing
    /// recorded); a lost fence; a failed statement (nothing committed).
    pub async fn command_workflow_run(
        &mut self,
        target: WorkflowRunLocation,
        action: WorkflowRunCommandAction,
        reason: &str,
    ) -> Result<RecordedWorkflowCommand, DurableBodyError> {
        let target_text = target.workflow_run_id.to_string();
        let digest = compute_durable_input_digest(
            DurableStepKind::RecordedCommand,
            &target_text,
            &command_digest_input(action, reason),
        );
        let step_seq = match self
            .recorded_call(DurableStepKind::RecordedCommand, &target_text, digest)
            .await?
        {
            ReplayDecision::Replayed(row) => {
                return decode_record(row.step_seq, &self.replayed_record(&row)?)
            }
            ReplayDecision::NewStep { step_seq } => step_seq,
        };
        let command = WorkflowRunCommand {
            target,
            command_id: self.recorded_command_id(step_seq),
            operator_reason: reason.to_owned(),
            issuer: CommandIssuer::DurableRun {
                workflow_run_id: self.begun.workflow_run_id,
                step_seq,
            },
            action,
        };
        validate_command(&command)
            .map_err(|err| DurableBodyError::InvalidCall(format!("recorded command: {err}")))?;
        self.apply_recorded_command(&command, step_seq, digest)
            .await
    }

    /// The frontier transaction of a recorded command: the locks, the command,
    /// the step, the commit.
    async fn apply_recorded_command(
        &mut self,
        command: &WorkflowRunCommand,
        step_seq: i32,
        digest: Uuid,
    ) -> Result<RecordedWorkflowCommand, DurableBodyError> {
        let _phase = self.phase.enter(WakeUpPhase::HorsiesDbCall);
        let deadline = self.pool.worker_parent_work_deadline();
        let mut conn = checkout_batch(&self.pool, &RECORDED_CALL_CHECKOUT, deadline).await?;
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .map_err(BrokerError::from)?;
        self.lock_run_rows_in_id_order(&mut tx, command.target, deadline)
            .await?;
        let (db_now, _) = read_clock_and_limit_in(&mut tx, self.log, deadline).await?;
        let outcome = run_command_locked_in_tx(&mut tx, self.log, command, deadline).await;
        let recorded = recorded_command_of(command, outcome)?;
        let write = RecordedStepWrite {
            step_seq,
            kind: DurableStepKind::RecordedCommand,
            task_run_id: None,
            target_workflow_run_id: Some(command.target.workflow_run_id),
            input_digest: digest,
            target_text: command.target.workflow_run_id.to_string(),
            now: db_now,
            outcome: command_step_outcome(&recorded)?,
        };
        self.finish_recorded_call(tx, write, deadline).await?;
        Ok(recorded)
    }
}

#[cfg(test)]
mod pure_tests {
    use super::*;
    use crate::catalog::EndingTaskPolicy;
    use crate::workflow_engine::lifecycle::QuarantineId;

    #[test]
    fn each_command_and_each_reason_gives_its_own_digest_input() {
        let actions = [
            WorkflowRunCommandAction::Pause,
            WorkflowRunCommandAction::Resume,
            WorkflowRunCommandAction::Unblock {
                quarantine: QuarantineId::from_event_seq(7),
            },
            WorkflowRunCommandAction::Unblock {
                quarantine: QuarantineId::from_event_seq(8),
            },
            WorkflowRunCommandAction::Fail {
                running_steps: EndingTaskPolicy::IncludeRunning,
            },
            WorkflowRunCommandAction::Cancel {
                running_steps: EndingTaskPolicy::IncludeRunning,
            },
            WorkflowRunCommandAction::Cancel {
                running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
            },
            WorkflowRunCommandAction::MoveToVersion { version: 2 },
            WorkflowRunCommandAction::MoveToVersion { version: 3 },
        ];
        let mut inputs: Vec<Vec<u8>> = actions
            .iter()
            .map(|action| command_digest_input(*action, "why"))
            .collect();
        inputs.push(command_digest_input(
            WorkflowRunCommandAction::Pause,
            "other",
        ));
        let distinct: std::collections::BTreeSet<&Vec<u8>> = inputs.iter().collect();
        assert_eq!(distinct.len(), inputs.len());
    }

    #[test]
    fn an_answer_completes_the_step_and_a_refusal_or_an_absence_fails_it_with_its_own_code() {
        let answered = RecordedWorkflowCommand::Answered(CommandAnswer::AlreadyInTargetState {
            state: crate::catalog::WorkflowRunState::Paused,
        });
        assert!(matches!(
            command_step_outcome(&answered),
            Ok(RecordedOutcome::Completed(_))
        ));
        let refused = RecordedWorkflowCommand::Refused(CommandRefusal::CommandOnOwnRun);
        assert!(matches!(
            command_step_outcome(&refused),
            Ok(RecordedOutcome::Refused {
                code: RecordedRefusalCode::CommandRefused,
                ..
            })
        ));
        let absent = RecordedWorkflowCommand::Absent(WorkflowAbsenceReason::RunNotFound);
        assert!(matches!(
            command_step_outcome(&absent),
            Ok(RecordedOutcome::Refused {
                code: RecordedRefusalCode::CommandTargetAbsent,
                ..
            })
        ));
    }
}
