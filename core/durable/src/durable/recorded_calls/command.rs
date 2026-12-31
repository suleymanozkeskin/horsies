//! The recorded commands of a durable function (step kind 7): pause, resume,
//! unblock, fail, cancel and the version move of another workflow run, and
//! the cancel of a task run.
//!
//! One frontier transaction applies the command and records its answer:
//! - the run rows of this run and of the target, in ascending id order, as
//!   the first rows, then lock X of both in ascending key with this run's
//!   fence, then the command's body (the command id probe, the decision and
//!   the writes; `workflow_engine::lifecycle`); a task run cancel takes this
//!   run's row and fence, then the cancel's body (`broker::task_run_cancel`:
//!   the limit key lock, the entry lock, the command id probe and the
//!   writes);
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

use crate::durable::invalid_call::InvalidDurableCall;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    decode_record, encode_record, locate_task_target_in, locate_workflow_target_in,
    LocatedTaskTarget, LocatedWorkflowTarget, RecordedOutcome, RecordedRefusalCode,
    RecordedStepWrite, TaskRunOfRef, TaskRunTarget, WorkflowRunOfRef, RECORDED_CALL_CHECKOUT,
};
use crate::durable::frontier::DurableContext;
use crate::durable::observed_definitions::{watched_task_in, WatchedTask, WatchedWorkflow};
use crate::durable::replay::{compute_durable_input_digest, ReplayDecision};
use crate::durable::{DeferredCallCause, DurableBodyError};
use crate::host::running_body::wake_up_report::WakeUpPhase;
use perennial_core_db::db::{IsolationLevel, Transaction, WorkDeadline};
use perennial_core_model::catalog::{DeployCode, RunEndKind};
use perennial_core_model::refusal::RegisteredName;
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::task_run_cancel::{
    cancel_task_run_in_tx, check_cancel_reason, CancelScope, CancelTaskRunError,
    CancelTaskRunOutcome, TaskRunCancel,
};
use perennial_core_store::broker::workflow_reads::{WorkflowAbsenceReason, WorkflowRunLocation};
use perennial_core_store::workflow_engine::change_waiters::TaskRunLocation;
use perennial_core_store::workflow_engine::engine_clock::read_clock_and_stored_value_limit_in;
use perennial_core_store::workflow_engine::expected_run::{
    DefinitionFit, ExpectedWorkflowRun, RefDefinition,
};
use perennial_core_store::workflow_engine::lifecycle::{
    check_command_arguments, run_command_locked_in_tx, CommandAnswer, CommandError, CommandIssuer,
    CommandOutcome, CommandRefusal, NoWriteAnswer, OtherCommand, StoredAnswer, WorkflowRunCommand,
    WorkflowRunCommandAction,
};
use perennial_core_store::workflow_engine::quarantine::{QuarantineDetail, StepCallKind};
use perennial_core_store::workflow_engine::stored_run::DurableStepKind;

/// The recorded answer of a command from this run to another workflow run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordedWorkflowCommand {
    /// The command applied, or found its target in the state that it sets.
    Answered(CommandAnswer),
    /// The target refused the command; nothing changed.
    Refused(CommandRefusal),
    /// No target run.
    Absent(WorkflowAbsenceReason),
}

/// The digest input of a command: what its ref names (`expected`, encoded), its
/// kind, the facts of its action and its reason. Pure.
fn command_digest_input(
    expected: Vec<u8>,
    action: WorkflowRunCommandAction,
    reason: &str,
) -> Vec<u8> {
    let mut bytes = expected;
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
/// Errors: a failed statement; a stored row of another command with this
/// command's id ([`BrokerError::ReadContract`]), since the id of a recorded
/// command is made from its run and its step.
///
/// Panics (a defect, with the command and the cause): an error of the command
/// body that it never gives inside a caller's transaction (a refusal or an
/// absence as an error, a validation error).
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
        Ok(CommandOutcome::NothingWritten(NoWriteAnswer::IdOfAnotherCommand(stored))) => {
            let subject = format!(
                "the recorded {:?} command {} on workflow run {}",
                command.action, command.command_id, command.target.workflow_run_id
            );
            Err(id_of_another_command(subject, stored).into())
        }
        Err(CommandError::Broker(broker)) => Err(DurableBodyError::Broker(broker)),
        Err(CommandError::OutcomeUnknown { source, .. }) => Err(BrokerError::from(source).into()),
        Err(
            other @ (CommandError::Refused(_)
            | CommandError::Absent(_)
            | CommandError::Invalid(_)
            | CommandError::CommandIdReused { .. }),
        ) => panic!(
            "recorded {:?} command {} on workflow run {}: the command body gave {other}, \
             which it gives only to an app call",
            command.action, command.command_id, command.target.workflow_run_id
        ),
    }
}

/// The error of the recorded command `subject`, whose id the stored row of
/// another command `stored` holds. Pure.
fn id_of_another_command(subject: String, stored: OtherCommand) -> BrokerError {
    ContractBreach::impossible(subject, format!("its id names another command, {stored:?}")).into()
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
    /// Errors: an invalid reason or version ([`DurableBodyError::InvalidCall`];
    /// the call takes no step number, so each replay gives the same answer); a
    /// lost fence; a failed statement (nothing committed).
    pub async fn command_workflow_run(
        &mut self,
        target: WorkflowRunLocation,
        action: WorkflowRunCommandAction,
        reason: &str,
    ) -> Result<RecordedWorkflowCommand, DurableBodyError> {
        self.command_workflow_run_at_target(target.into(), action, reason)
            .await
    }

    /// Commands a workflow run whose retention class may be `not_known`.
    /// Checks replay before locating the target. A run of another definition
    /// than the ref names is a recorded refusal, and that run is not changed.
    pub async fn command_workflow_run_at_target(
        &mut self,
        target: WorkflowRunOfRef,
        action: WorkflowRunCommandAction,
        reason: &str,
    ) -> Result<RecordedWorkflowCommand, DurableBodyError> {
        check_command_arguments(action, reason).map_err(|err| {
            DurableBodyError::InvalidCall(InvalidDurableCall::CommandRefused(err))
        })?;
        let target_id = target.run.workflow_run_id();
        let target_text = target_id.to_string();
        let digest = compute_durable_input_digest(
            DurableStepKind::RecordedCommand,
            &target_text,
            &command_digest_input(encode_record(&target.expected)?, action, reason),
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
        let _phase = self.phase.enter(WakeUpPhase::PerennialDbCall);
        let deadline = self.database.work_deadline();
        let mut conn = self
            .database
            .for_a_transaction(&RECORDED_CALL_CHECKOUT, deadline)
            .await?;
        let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
        let located = locate_workflow_target_in(&mut tx, self.log, target.run, deadline).await?;
        let fit = self
            .lock_for_recorded_command(&mut tx, located, &target.expected, deadline)
            .await?;
        let (db_now, _) = read_clock_and_stored_value_limit_in(&mut tx, self.log, deadline).await?;
        let recorded = match (located, fit) {
            (LocatedWorkflowTarget::NotFoundAnywhere(reason), _) => {
                RecordedWorkflowCommand::Absent(reason)
            }
            (LocatedWorkflowTarget::Located(_), DefinitionFit::AnotherDefinition { found }) => {
                RecordedWorkflowCommand::Refused(CommandRefusal::RunOfAnotherDefinition { found })
            }
            (LocatedWorkflowTarget::Located(loc), DefinitionFit::Fits) => {
                let command = self.command_of_step(step_seq, loc, action, reason);
                let outcome = run_command_locked_in_tx(&mut tx, self.log, &command, deadline).await;
                recorded_command_of(&command, outcome)?
            }
        };
        let write = RecordedStepWrite {
            step_seq,
            kind: DurableStepKind::RecordedCommand,
            task_run_id: None,
            target_workflow_run_id: Some(target_id),
            input_digest: digest,
            target_text,
            now: db_now,
            outcome: command_step_outcome(&recorded)?,
        };
        self.finish_recorded_call(tx, write, super::NoticesOfCall::CanBeOwed, deadline)
            .await?;
        Ok(recorded)
    }
}

impl DurableContext {
    /// The command `action` on the run `target`, issued by the step `step_seq` of
    /// this run.
    fn command_of_step(
        &self,
        step_seq: i32,
        target: WorkflowRunLocation,
        action: WorkflowRunCommandAction,
        reason: &str,
    ) -> WorkflowRunCommand {
        WorkflowRunCommand {
            target,
            command_id: self.recorded_command_id(step_seq),
            operator_reason: reason.to_owned(),
            issuer: CommandIssuer::DurableRun {
                workflow_run_id: self.wake_up.workflow_run_id(),
                step_seq,
            },
            action,
        }
    }

    /// The locks of a recorded command or a recorded end request on a
    /// located target: the run rows of this run and of the target in id
    /// order, then lock X of both in key order with this run's fence. No row
    /// is locked after a lock X: an operator command on the target, and a
    /// frontier of the target that waits for a lock of this run, hold the
    /// target's row then. A target found nowhere locks this run's row and
    /// fence only.
    ///
    /// The answer says whether the target is a run of the definition `expected`.
    /// A target with no row fits: the command answers its absence.
    pub(super) async fn lock_for_recorded_command(
        &self,
        tx: &mut Transaction<'_>,
        located: LocatedWorkflowTarget,
        expected: &ExpectedWorkflowRun,
        deadline: WorkDeadline,
    ) -> Result<DefinitionFit, DurableBodyError> {
        let definition = match located {
            LocatedWorkflowTarget::Located(loc) => {
                self.lock_runs_of_command(tx, loc, deadline).await?
            }
            LocatedWorkflowTarget::NotFoundAnywhere(_) => {
                let _run = self
                    .fence_resolving_with_run_locks(tx, &[], deadline)
                    .await?;
                WatchedWorkflow::NoRow
            }
        };
        Ok(match definition {
            WatchedWorkflow::Found { name, form } => expected.fit(&name, form)?,
            WatchedWorkflow::NoRow => DefinitionFit::Fits,
        })
    }
}

/// The recorded answer of a cancel from this run to a task run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordedTaskRunCancel {
    /// The cancel ended the task run (`Applied`), or requested the stop of
    /// its running body (`StopRequested`).
    Applied {
        applied_at: DateTime<Utc>,
        answer: StoredAnswer,
    },
    /// The stop of the task run was requested already; nothing changed.
    AlreadyCancelling { stop_requested_at: DateTime<Utc> },
    /// The task run has ended; nothing changed.
    AlreadyEnded {
        outcome: RunEndKind,
        ended_at: DateTime<Utc>,
    },
    /// The body runs and the scope is `OnlyIfNotRunning`; nothing changed.
    RefusedTaskRunning,
    /// The task run is a step of a workflow run, which its workflow run
    /// commands; nothing changed.
    TaskRunIsStepOfWorkflowRun { workflow_run_id: Uuid },
    /// The task run is a run of `found`, and not of the task that the ref of the
    /// cancel names; nothing changed.
    RunOfAnotherDefinition { found: RegisteredName },
    /// No task run, for the reason that a cancel of a workflow run gives too.
    Absent(WorkflowAbsenceReason),
}

/// The digest input of a task run cancel: what its ref names (`expected`,
/// encoded), its own kind byte, its scope and its reason. Pure.
fn task_cancel_digest_input(expected: Vec<u8>, scope: CancelScope, reason: &str) -> Vec<u8> {
    let mut bytes = expected;
    bytes.push(7);
    bytes.push(scope.digest_code());
    bytes.extend_from_slice(reason.as_bytes());
    bytes
}

/// What a recorded task run cancel does with the cancel's outcome.
#[derive(Debug, Clone, PartialEq, Eq)]
enum TaskCancelRecord {
    /// The step records this answer.
    Record(RecordedTaskRunCancel),
    /// The run was there when the cancel looked for it and has no row now: the
    /// step records why.
    RowGone,
    /// Nothing of the call is recorded: the next wake-up makes it again.
    Defer(DeferredCallCause),
    /// The target's end partition is missing in a window maintenance does not
    /// cover: the durable run quarantines with `StepStartDeploymentProblem`.
    Quarantine(DeployCode),
}

/// The record of a task run cancel's outcome. Pure.
///
/// Errors: a stored row of another command with this cancel's id
/// ([`BrokerError::ReadContract`]).
///
/// Panics (a defect, with the cancel and the outcome): an outcome that a
/// cancel from a durable function run never gives (a run's cancel of itself;
/// a lost record, as the sweep mark never applies to a recorded command).
fn task_cancel_record_of(
    cancel: &TaskRunCancel,
    outcome: CancelTaskRunOutcome,
) -> Result<TaskCancelRecord, BrokerError> {
    let record = match outcome {
        CancelTaskRunOutcome::Cancelled { ended_at, .. } => RecordedTaskRunCancel::Applied {
            applied_at: ended_at,
            answer: StoredAnswer::Applied,
        },
        CancelTaskRunOutcome::CancelRequested {
            stop_requested_at, ..
        } => RecordedTaskRunCancel::Applied {
            applied_at: stop_requested_at,
            answer: StoredAnswer::StopRequested,
        },
        CancelTaskRunOutcome::AlreadyApplied { applied_at, answer } => {
            RecordedTaskRunCancel::Applied { applied_at, answer }
        }
        CancelTaskRunOutcome::AlreadyCancelling {
            stop_requested_at, ..
        } => RecordedTaskRunCancel::AlreadyCancelling { stop_requested_at },
        CancelTaskRunOutcome::AlreadyEnded { outcome, ended_at } => {
            RecordedTaskRunCancel::AlreadyEnded { outcome, ended_at }
        }
        CancelTaskRunOutcome::RefusedTaskRunning => RecordedTaskRunCancel::RefusedTaskRunning,
        CancelTaskRunOutcome::TaskRunIsStepOfWorkflowRun { workflow_run_id } => {
            RecordedTaskRunCancel::TaskRunIsStepOfWorkflowRun { workflow_run_id }
        }
        CancelTaskRunOutcome::TaskAbsent { reason } => RecordedTaskRunCancel::Absent(reason.into()),
        CancelTaskRunOutcome::MissingLeaf { .. } => {
            return Ok(TaskCancelRecord::Defer(
                DeferredCallCause::TaskRunEndLeafMissing {
                    task_run_id: cancel.task_run_id,
                },
            ))
        }
        CancelTaskRunOutcome::EndLeafNotCovered { .. } => {
            return Ok(TaskCancelRecord::Quarantine(
                DeployCode::DatabasePartitionMissing,
            ))
        }
        CancelTaskRunOutcome::CommandIdReused { stored } => {
            let subject = format!(
                "the recorded cancel {} of task run {}",
                cancel.command_id, cancel.task_run_id
            );
            return Err(id_of_another_command(subject, stored));
        }
        other @ (CancelTaskRunOutcome::CommandOnOwnRun
        | CancelTaskRunOutcome::RequestRecordLostToRetention { .. }) => panic!(
            "recorded cancel {} of task run {}: the cancel gave {other:?}, which a cancel from a \
             durable function run never gives",
            cancel.command_id, cancel.task_run_id
        ),
    };
    Ok(TaskCancelRecord::Record(record))
}

/// How a recorded task run cancel's step ends: completed with an applied or
/// unchanged answer, or failed with its refusal or the target's absence.
fn task_cancel_step_outcome(
    recorded: &RecordedTaskRunCancel,
) -> Result<RecordedOutcome, DurableBodyError> {
    Ok(match recorded {
        RecordedTaskRunCancel::Applied { .. } | RecordedTaskRunCancel::AlreadyCancelling { .. } => {
            RecordedOutcome::Completed(encode_record(recorded)?)
        }
        RecordedTaskRunCancel::AlreadyEnded { .. }
        | RecordedTaskRunCancel::RefusedTaskRunning
        | RecordedTaskRunCancel::TaskRunIsStepOfWorkflowRun { .. } => RecordedOutcome::Refused {
            code: RecordedRefusalCode::CommandRefused,
            detail: encode_record(recorded)?,
        },
        RecordedTaskRunCancel::RunOfAnotherDefinition { .. } => RecordedOutcome::Refused {
            code: RecordedRefusalCode::RunOfAnotherDefinition,
            detail: encode_record(recorded)?,
        },
        RecordedTaskRunCancel::Absent(_) => RecordedOutcome::Refused {
            code: RecordedRefusalCode::CommandTargetAbsent,
            detail: encode_record(recorded)?,
        },
    })
}

/// The body error of a cancel that failed: a failed statement, or an answer of
/// the end statement that does not decode ([`BrokerError::ReadContract`]).
///
/// Panics (a defect): a failure that the cancel body never gives inside a
/// caller's transaction (a validation error, an end item that the cancel built
/// wrong).
fn task_cancel_failure(cancel: &TaskRunCancel, error: CancelTaskRunError) -> DurableBodyError {
    match error {
        CancelTaskRunError::Broker(broker)
        | CancelTaskRunError::Terminalization(
            perennial_core_store::broker::terminalization::TerminalizationError::Broker(broker),
        ) => DurableBodyError::Broker(broker),
        CancelTaskRunError::OutcomeUnknown { source, .. } => BrokerError::from(source).into(),
        CancelTaskRunError::Terminalization(
            perennial_core_store::broker::terminalization::TerminalizationError::Decode {
                task_run_id,
                source,
            },
        ) => {
            let answer = format!("the answer to the end of task run {task_run_id}");
            BrokerError::from(ContractBreach::does_not_decode(answer, source)).into()
        }
        other @ (CancelTaskRunError::Invalid(_) | CancelTaskRunError::Terminalization(_)) => {
            panic!(
            "recorded cancel {} of task run {}: the cancel body gave {other}, which it never gives \
             inside a frontier",
            cancel.command_id, cancel.task_run_id
        )
        }
    }
}

impl DurableContext {
    /// Cancels a task run as a recorded command (step kind 7), with the
    /// cancel's scope for a running body.
    ///
    /// Errors: an invalid reason ([`DurableBodyError::InvalidCall`], nothing
    /// recorded); a task run end leaf not created yet
    /// ([`DurableBodyError::CallDeferred`], nothing recorded); a lost fence; a
    /// failed statement (nothing committed).
    pub async fn cancel_task_run(
        &mut self,
        target: TaskRunLocation,
        scope: CancelScope,
        reason: &str,
    ) -> Result<RecordedTaskRunCancel, DurableBodyError> {
        self.cancel_task_run_at_target(target.into(), scope, reason)
            .await
    }

    /// Cancels a task run whose retention class may be `not_known`.
    /// Checks replay before locating the target. A run of another task than the
    /// ref names is a recorded refusal, and that run is not changed.
    pub async fn cancel_task_run_at_target(
        &mut self,
        target: TaskRunOfRef,
        scope: CancelScope,
        reason: &str,
    ) -> Result<RecordedTaskRunCancel, DurableBodyError> {
        check_cancel_reason(reason)
            .map_err(|err| DurableBodyError::InvalidCall(InvalidDurableCall::CancelRefused(err)))?;
        let target_id = target.run.task_run_id();
        let target_text = target_id.to_string();
        let digest = compute_durable_input_digest(
            DurableStepKind::RecordedCommand,
            &target_text,
            &task_cancel_digest_input(encode_record(&target.expected)?, scope, reason),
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
        let _phase = self.phase.enter(WakeUpPhase::PerennialDbCall);
        let deadline = self.database.work_deadline();
        let mut conn = self
            .database
            .for_a_transaction(&RECORDED_CALL_CHECKOUT, deadline)
            .await?;
        let mut tx = conn
            .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
            .await?;
        self.fence_resolving_with_run_locks(&mut tx, &[], deadline)
            .await?;
        let (db_now, _) = read_clock_and_stored_value_limit_in(&mut tx, self.log, deadline).await?;
        let located = locate_task_target_in(&mut tx, self.log, target.run, deadline).await?;
        let record = match located {
            LocatedTaskTarget::NotFoundAnywhere(reason) => {
                TaskCancelRecord::Record(RecordedTaskRunCancel::Absent(reason.into()))
            }
            LocatedTaskTarget::Located(at) => {
                let cancel = self.recorded_task_cancel(step_seq, at, scope, reason);
                self.cancel_located_task_run_in(&mut tx, &cancel, at, &target.expected, deadline)
                    .await?
            }
        };
        let recorded = match self
            .resolve_task_cancel_record_in(&mut tx, step_seq, target_id, record, deadline)
            .await
        {
            Ok(recorded) => recorded,
            Err(error) => {
                tx.roll_back(deadline).await?;
                return Err(error);
            }
        };
        let write = RecordedStepWrite {
            step_seq,
            kind: DurableStepKind::RecordedCommand,
            task_run_id: Some(target_id),
            target_workflow_run_id: None,
            input_digest: digest,
            target_text,
            now: db_now,
            outcome: task_cancel_step_outcome(&recorded)?,
        };
        self.finish_recorded_call(tx, write, super::NoticesOfCall::CanBeOwed, deadline)
            .await?;
        Ok(recorded)
    }

    /// Resolves a task cancel's record into the value to record, or the defer /
    /// quarantine body error before rolling back `tx`.
    async fn resolve_task_cancel_record_in(
        &self,
        tx: &mut Transaction<'_>,
        step_seq: i32,
        target_id: Uuid,
        record: TaskCancelRecord,
        deadline: WorkDeadline,
    ) -> Result<RecordedTaskRunCancel, DurableBodyError> {
        match record {
            TaskCancelRecord::Record(recorded) => Ok(recorded),
            TaskCancelRecord::RowGone => Ok(RecordedTaskRunCancel::Absent(
                self.absence_of_a_gone_run_in(tx, target_id, deadline)
                    .await?,
            )),
            TaskCancelRecord::Defer(cause) => {
                Err(DurableBodyError::CallDeferred { step_seq, cause })
            }
            TaskCancelRecord::Quarantine(deploy_code) => Err(DurableBodyError::Quarantine(
                QuarantineDetail::StepStartDeploymentProblem {
                    step_seq,
                    call: StepCallKind::CancelTaskRun,
                    deploy_code,
                },
            )),
        }
    }

    /// Why the task run `target_id` is absent, whose row went away between its look
    /// and its change.
    ///
    /// Errors: a failed statement.
    async fn absence_of_a_gone_run_in(
        &self,
        tx: &mut Transaction<'_>,
        target_id: Uuid,
        deadline: WorkDeadline,
    ) -> Result<WorkflowAbsenceReason, DurableBodyError> {
        let gone = TaskRunTarget::NotKnown(target_id);
        match locate_task_target_in(tx, self.log, gone, deadline).await? {
            LocatedTaskTarget::NotFoundAnywhere(reason) => Ok(reason.into()),
            LocatedTaskTarget::Located(_) => Ok(WorkflowAbsenceReason::RunNotFound),
        }
    }

    /// The cancel of the task run at `at` as the command of the step `step_seq`.
    fn recorded_task_cancel(
        &self,
        step_seq: i32,
        at: TaskRunLocation,
        scope: CancelScope,
        reason: &str,
    ) -> TaskRunCancel {
        TaskRunCancel {
            task_run_id: at.task_run_id,
            retention_class_id: Some(at.retention_class_id),
            scope,
            command_id: self.recorded_command_id(step_seq),
            operator_reason: reason.to_owned(),
            issuer: CommandIssuer::DurableRun {
                workflow_run_id: self.wake_up.workflow_run_id(),
                step_seq,
            },
        }
    }

    /// Cancels the task run at `at` when it is a run of the task that the ref
    /// names.
    async fn cancel_located_task_run_in(
        &self,
        tx: &mut Transaction<'_>,
        cancel: &TaskRunCancel,
        at: TaskRunLocation,
        expected: &RefDefinition,
        deadline: WorkDeadline,
    ) -> Result<TaskCancelRecord, DurableBodyError> {
        match expected {
            RefDefinition::NotKnown => {}
            RefDefinition::Named(_) => {
                let name = match watched_task_in(tx, self.log, at, deadline).await? {
                    WatchedTask::Found { name } => name,
                    WatchedTask::NoRow => return Ok(TaskCancelRecord::RowGone),
                };
                match expected.fit_of_task(&name)? {
                    DefinitionFit::Fits => {}
                    DefinitionFit::AnotherDefinition { found } => {
                        return Ok(TaskCancelRecord::Record(
                            RecordedTaskRunCancel::RunOfAnotherDefinition { found },
                        ))
                    }
                }
            }
        }
        let (outcome, _writes) = cancel_task_run_in_tx(tx, self.log, cancel, deadline)
            .await
            .map_err(|err| task_cancel_failure(cancel, err))?;
        Ok(task_cancel_record_of(cancel, outcome)?)
    }
}

#[cfg(test)]
mod pure_tests {
    use super::*;
    use perennial_core_model::catalog::EndingTaskPolicy;
    use perennial_core_model::core::id_texts::QuarantineId;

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
            .map(|action| command_digest_input(Vec::new(), *action, "why"))
            .collect();
        inputs.push(command_digest_input(
            Vec::new(),
            WorkflowRunCommandAction::Pause,
            "other",
        ));
        inputs.push(command_digest_input(
            b"\"NotKnown\"".to_vec(),
            WorkflowRunCommandAction::Pause,
            "why",
        ));
        let distinct: std::collections::BTreeSet<&Vec<u8>> = inputs.iter().collect();
        assert_eq!(distinct.len(), inputs.len());
    }

    #[test]
    fn a_run_of_another_task_fails_the_step_of_a_cancel_with_its_own_code() {
        let found = RegisteredName::new("other".to_owned()).expect("a name");
        let cancel = RecordedTaskRunCancel::RunOfAnotherDefinition { found };
        assert!(matches!(
            task_cancel_step_outcome(&cancel),
            Ok(RecordedOutcome::Refused {
                code: RecordedRefusalCode::RunOfAnotherDefinition,
                ..
            })
        ));
    }

    #[test]
    fn an_answer_completes_the_step_and_a_refusal_or_an_absence_fails_it_with_its_own_code() {
        let answered = RecordedWorkflowCommand::Answered(CommandAnswer::AlreadyInTargetState {
            state: perennial_core_model::catalog::WorkflowRunState::Paused,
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

    #[test]
    fn task_cancel_defers_for_covered_missing_leaf_and_quarantines_for_uncovered_one() {
        let target = Uuid::from_u128(42);
        let cancel = TaskRunCancel {
            task_run_id: target,
            retention_class_id: Some(1),
            scope: CancelScope::StopIfRunning,
            command_id: Uuid::from_u128(43),
            operator_reason: "test".to_owned(),
            issuer: CommandIssuer::DurableRun {
                workflow_run_id: Uuid::from_u128(44),
                step_seq: 1,
            },
        };
        assert_eq!(
            task_cancel_record_of(
                &cancel,
                CancelTaskRunOutcome::MissingLeaf {
                    leaf_name: "leaf_today".to_owned(),
                },
            )
            .expect("covered missing leaf"),
            TaskCancelRecord::Defer(DeferredCallCause::TaskRunEndLeafMissing {
                task_run_id: target,
            })
        );
        assert_eq!(
            task_cancel_record_of(
                &cancel,
                CancelTaskRunOutcome::EndLeafNotCovered {
                    leaf_name: "leaf_earlier".to_owned(),
                },
            )
            .expect("uncovered missing leaf"),
            TaskCancelRecord::Quarantine(DeployCode::DatabasePartitionMissing)
        );
    }
}
