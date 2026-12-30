//! Commands on a workflow run: pause, resume, unblock, fail, cancel and the
//! version move of a durable function run. Each command is one synchronous
//! transaction that answers with the result of a compare-and-swap on the run:
//!
//! 1. the run row lock, then lock X(R) (no waker is in flight);
//! 2. a cancel of a run that waits for a limit place: its limit key lock;
//! 3. the command id probe with the operator command sweep mark: a repeat
//!    answers with its own row; an id that another command holds is refused; a
//!    lost row answers that the record is gone;
//! 4. the decision from the state that the locked row holds (a version move
//!    then checks the static facts of its version: `version_move`);
//! 5. the compare-and-swap, the current quarantine row deleted when the command
//!    lifts a quarantine, the event (the cause, the command id, the issuer and
//!    the operator reason), the state change notice, the operator command row,
//!    the inbox item that the wake-up follows up, and the wake.
//!
//! A command that changes nothing writes nothing, and its answer waits for
//! replication. The follow-up runs in the next wake-up of the run: the park of
//! the step entries of a paused run, the restore after a resume or an unblock,
//! the cleanup of an ending.
//!
//! The issuer is an operator (an app call), a durable function run (a
//! recorded command) or a task body's no-wait app. A command from a run takes
//! the sibling cause of the operator's cause, and a run cannot command itself.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod decide;
mod record;
mod transitions;

use std::sync::Arc;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{checkout_batch, roll_back, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::pools::OpenPools;
use crate::broker::workflow_reads::{WorkflowAbsenceReason, WorkflowRunLocation};
use crate::history::identity::uuid7::is_client_uuid7;
use crate::workflow_engine::signals::{poke_notices, wait_for_replication};
use crate::workflow_engine::version_move;
use perennial_core_db::db::{
    CorePool, FailedTransactionOutcome, IsolationLevel, StatementFailure, Transaction, WorkDeadline,
};
use perennial_core_model::catalog::{EndingTaskPolicy, WorkflowRunState};
use perennial_core_model::core::defaults::OPERATOR_REASON_MAXIMUM;
use perennial_core_model::refusal::RegisteredName;

pub(crate) use decide::{decide, CommandDecision, RunStanding, TransitionEvent};
use perennial_core_model::core::id_texts::QuarantineId;
pub(crate) use record::insert_command_row_in;
pub(crate) use record::{decode_command_event_data, sweep_mark_applies, CommandEventData};
pub(crate) use record::{
    insert_command_record_in, probe_command_id_in, CommandProbe, CommandRecord, CommandRecordKey,
    OperatorCommandKind,
};
pub use record::{OtherCommand, StoredAnswer};
pub(crate) use transitions::{
    insert_command_event_in, insert_inbox_follow_up_in, notice_state_change_in, CommandTarget,
    InboxCommand, Swapped,
};

/// Who issues a command on a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandIssuer {
    /// An operator, through the app.
    Operator,
    /// A durable function run, by a recorded command (its step).
    DurableRun {
        workflow_run_id: Uuid,
        step_seq: i32,
    },
    /// A task body, through its no-wait app.
    TaskRun { task_run_id: Uuid },
}

/// What a command does to a workflow run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkflowRunCommandAction {
    /// Active to paused: nothing new starts; running work finishes.
    Pause,
    /// Paused to active; quarantined while paused to quarantined.
    Resume,
    /// Lifts the named quarantine, if it is still the run's current one.
    Unblock { quarantine: QuarantineId },
    /// Active, paused, quarantined or quarantined while paused to ending,
    /// failed, with the policy for running steps. The run's stored error names
    /// the fail command and its reason.
    Fail { running_steps: EndingTaskPolicy },
    /// Every open state to ending, cancelled, with the policy for running
    /// steps; an ending keeps its intended end and widens its policy.
    Cancel { running_steps: EndingTaskPolicy },
    /// A durable function run that is active, paused, quarantined or
    /// quarantined while paused: its next wake-up replays the current segment
    /// with the code of this registered version of its workflow (1 or more),
    /// and moves the run when every call matches. The state does not change.
    MoveToVersion { version: i16 },
}

/// One command on one workflow run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowRunCommand {
    pub target: WorkflowRunLocation,
    /// A client-made UUIDv7, or the engine-made id of a recorded command.
    pub command_id: Uuid,
    /// 1 to `OPERATOR_REASON_MAXIMUM` bytes.
    pub operator_reason: String,
    pub issuer: CommandIssuer,
    pub action: WorkflowRunCommandAction,
}

/// The answer of a command.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum CommandAnswer {
    /// This command changed the run; its operator command row committed with it.
    Applied { applied_at: DateTime<Utc> },
    /// A repeat of this command id found its own row; nothing was written.
    AlreadyApplied { applied_at: DateTime<Utc> },
    /// The run is in the state that this command sets, set by another command
    /// or by the engine; nothing was written. For a version move: the run is
    /// on that version with no move pending, or a move to it is pending.
    AlreadyInTargetState { state: WorkflowRunState },
    /// A version move is pending: the run's next wake-up replays on `version`.
    VersionMoveRecorded {
        version: i16,
        applied_at: DateTime<Utc>,
    },
}

/// The answer of a command that wrote its change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WrittenAnswer {
    /// A state change, a policy widening, or a pending move cleared by a move
    /// to the run's current version.
    Applied { applied_at: DateTime<Utc> },
    /// A version move recorded as pending.
    VersionMoveRecorded {
        version: i16,
        applied_at: DateTime<Utc>,
    },
}

impl WrittenAnswer {
    /// The answer that the caller receives. Pure.
    pub(crate) const fn answer(self) -> CommandAnswer {
        match self {
            Self::Applied { applied_at } => CommandAnswer::Applied { applied_at },
            Self::VersionMoveRecorded {
                version,
                applied_at,
            } => CommandAnswer::VersionMoveRecorded {
                version,
                applied_at,
            },
        }
    }
}

/// A command that the run refuses; nothing is written.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum CommandRefusal {
    /// The run's state does not allow the command.
    NotAllowedInState { state: WorkflowRunState },
    /// The run has ended.
    RunAlreadyEnded {
        state: WorkflowRunState,
        ended_at: DateTime<Utc>,
    },
    /// An unblock of a run that is in no quarantine.
    NotQuarantined { state: WorkflowRunState },
    /// An unblock that names a quarantine that is not the run's current one.
    QuarantineNotCurrent { current: QuarantineId },
    /// A run's command named the run itself.
    CommandOnOwnRun,
    /// No row of this command id, and the sweep may have deleted it.
    RequestRecordLostToRetention { deleted_below: DateTime<Utc> },
    /// The run is a run of `found`: a version move named a run of a graph, and
    /// a started graph never changes version, or the ref of a recorded command
    /// names another definition or the other workflow form.
    RunOfAnotherDefinition { found: RegisteredName },
    /// A version move to a version that is not registered for the run's
    /// workflow (a deployment problem: retry after a worker registers it).
    VersionNotRegistered { version: i16 },
    /// A version move to a version whose run limit facts differ from the
    /// run's version: a run's limit place cannot change.
    VersionMoveChangesRunLimit { version: i16 },
    /// A version move to a version that does not accept `signal`, the name
    /// of the oldest signal that the run buffers: the move would drop it.
    VersionMoveDropsBufferedSignal { version: i16, signal: String },
}

/// A command that the client boundary refuses.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CommandValidationError {
    #[error("operator reason of {bytes} bytes is outside 1..={OPERATOR_REASON_MAXIMUM}")]
    ReasonLength { bytes: usize },
    #[error("command id {command_id} is not a client UUIDv7")]
    CommandIdNotUuid7 { command_id: Uuid },
    #[error("version {version} of a version move is not 1 or more")]
    VersionNotPositive { version: i16 },
}

/// Why a command did not answer.
#[derive(Debug, thiserror::Error)]
pub enum CommandError {
    #[error("command refused: {0:?}")]
    Refused(CommandRefusal),
    #[error("command target is absent: {0:?}")]
    Absent(WorkflowAbsenceReason),
    #[error(transparent)]
    Invalid(#[from] CommandValidationError),
    /// The command id names another command; nothing was written.
    #[error("command id {command_id} names another command: {stored:?}")]
    CommandIdReused {
        command_id: Uuid,
        stored: OtherCommand,
    },
    #[error("commit reply for `{statement}` was lost; repeat with the same command id: {source}")]
    OutcomeUnknown {
        statement: &'static str,
        source: StatementFailure,
    },
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

impl From<StatementFailure> for CommandError {
    fn from(failure: StatementFailure) -> Self {
        Self::Broker(BrokerError::from(failure))
    }
}

impl From<ContractBreach> for CommandError {
    fn from(breach: ContractBreach) -> Self {
        Self::Broker(BrokerError::from(breach))
    }
}

impl From<perennial_core_db::db::row_decode::RowDecodeError> for CommandError {
    fn from(error: perennial_core_db::db::row_decode::RowDecodeError) -> Self {
        Self::Broker(BrokerError::from(error))
    }
}

/// Checks the action and the reason of a command, whoever gives it. Pure.
pub(crate) fn check_command_arguments(
    action: WorkflowRunCommandAction,
    reason: &str,
) -> Result<(), CommandValidationError> {
    let bytes = reason.len();
    if !(1..=OPERATOR_REASON_MAXIMUM).contains(&bytes) {
        return Err(CommandValidationError::ReasonLength { bytes });
    }
    match action {
        WorkflowRunCommandAction::MoveToVersion { version } if version < 1 => {
            Err(CommandValidationError::VersionNotPositive { version })
        }
        WorkflowRunCommandAction::MoveToVersion { .. }
        | WorkflowRunCommandAction::Pause
        | WorkflowRunCommandAction::Resume
        | WorkflowRunCommandAction::Unblock { .. }
        | WorkflowRunCommandAction::Fail { .. }
        | WorkflowRunCommandAction::Cancel { .. } => Ok(()),
    }
}

/// Validates a command at the client boundary. Pure.
pub fn validate_command(command: &WorkflowRunCommand) -> Result<(), CommandValidationError> {
    check_command_arguments(command.action, &command.operator_reason)?;
    let needs_client_id = match command.issuer {
        CommandIssuer::Operator | CommandIssuer::TaskRun { .. } => true,
        CommandIssuer::DurableRun { .. } => false,
    };
    if needs_client_id && !is_client_uuid7(command.command_id) {
        return Err(CommandValidationError::CommandIdNotUuid7 {
            command_id: command.command_id,
        });
    }
    Ok(())
}

/// Runs one command on a workflow run, in one synchronous transaction.
///
/// Errors: a refusal or an absent run (nothing written); an invalid command; a
/// command id of another command (nothing written); a lost commit reply
/// ([`CommandError::OutcomeUnknown`]: repeat with the same command id); a
/// failed statement (nothing committed).
pub async fn run_workflow_run_command(
    pool: &CorePool,
    log: StatementLog,
    notice_pump: Option<&Arc<OpenPools>>,
    command: &WorkflowRunCommand,
) -> Result<CommandAnswer, CommandError> {
    validate_command(command)?;
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, transitions::first_statement(), deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    let outcome = run_command_locked_in_tx(&mut tx, log, command, deadline).await?;
    match outcome {
        CommandOutcome::Written(written) => {
            commit_command(tx, deadline).await?;
            poke_notices(notice_pump);
            Ok(written.answer())
        }
        CommandOutcome::NothingWritten(answer) => {
            roll_back(tx, deadline).await?;
            wait_for_replication(&mut conn, log, deadline).await?;
            match answer {
                NoWriteAnswer::Answer(answer) => Ok(answer),
                NoWriteAnswer::Refused(refusal) => Err(CommandError::Refused(refusal)),
                NoWriteAnswer::Absent(reason) => Err(CommandError::Absent(reason)),
                NoWriteAnswer::IdOfAnotherCommand(stored) => Err(CommandError::CommandIdReused {
                    command_id: command.command_id,
                    stored,
                }),
            }
        }
    }
}

async fn commit_command(tx: Transaction<'_>, deadline: WorkDeadline) -> Result<(), CommandError> {
    match tx.commit(deadline).await {
        Ok(()) => Ok(()),
        Err(failure) => match FailedTransactionOutcome::of(&failure) {
            FailedTransactionOutcome::Unknown => Err(CommandError::OutcomeUnknown {
                statement: failure.statement(),
                source: failure,
            }),
            FailedTransactionOutcome::NotCommitted => Err(CommandError::from(failure)),
        },
    }
}

/// What the locked command did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CommandOutcome {
    /// Written: the caller commits.
    Written(WrittenAnswer),
    /// Nothing written: the caller rolls back and gives this answer.
    NothingWritten(NoWriteAnswer),
}

/// The answer of a command that wrote nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum NoWriteAnswer {
    Answer(CommandAnswer),
    Refused(CommandRefusal),
    Absent(WorkflowAbsenceReason),
    /// The command id names the command `OtherCommand`.
    IdOfAnotherCommand(OtherCommand),
}

/// The command body: the locks, the probe, the decision and the writes. The
/// caller owns the transaction (an app call, or a recorded command inside its
/// frontier, which takes the run row and lock X of its target first).
pub(crate) async fn run_command_locked_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    command: &WorkflowRunCommand,
    deadline: WorkDeadline,
) -> Result<CommandOutcome, CommandError> {
    let nothing = |answer| Ok(CommandOutcome::NothingWritten(answer));
    let target = match transitions::read_and_lock_target(tx, log, command, deadline).await? {
        Ok(target) => target,
        Err(reason) => return nothing(NoWriteAnswer::Absent(reason)),
    };
    let key = record::CommandRecordKey::of_workflow_command(command);
    match record::probe_command_id_in(tx, log, &key, deadline).await? {
        record::CommandProbe::NotRecorded => {}
        record::CommandProbe::AlreadyApplied { applied_at, .. } => {
            return nothing(NoWriteAnswer::Answer(CommandAnswer::AlreadyApplied {
                applied_at,
            }));
        }
        record::CommandProbe::IdOfAnotherCommand(stored) => {
            return nothing(NoWriteAnswer::IdOfAnotherCommand(stored));
        }
        record::CommandProbe::LostToRetention { deleted_below } => {
            return nothing(NoWriteAnswer::Refused(
                CommandRefusal::RequestRecordLostToRetention { deleted_below },
            ));
        }
    }
    if issued_by_target(command) {
        return nothing(NoWriteAnswer::Refused(CommandRefusal::CommandOnOwnRun));
    }
    match decide(command.action, &target.standing, target.wake.form) {
        CommandDecision::Apply(transition) => {
            let applied_at =
                transitions::apply_transition_in(tx, log, command, &target, &transition, deadline)
                    .await?;
            Ok(CommandOutcome::Written(WrittenAnswer::Applied {
                applied_at,
            }))
        }
        CommandDecision::CheckVersionMove { version } => {
            version_move::move_to_version_locked_in(tx, log, command, &target, version, deadline)
                .await
        }
        CommandDecision::AlreadyInTargetState(state) => {
            nothing(NoWriteAnswer::Answer(CommandAnswer::AlreadyInTargetState {
                state,
            }))
        }
        CommandDecision::Refuse(refusal) => nothing(NoWriteAnswer::Refused(refusal)),
        CommandDecision::RefuseGraphRun => {
            let found = target
                .wake
                .definition_name(command.target.workflow_run_id)?;
            nothing(NoWriteAnswer::Refused(
                CommandRefusal::RunOfAnotherDefinition { found },
            ))
        }
    }
}

/// Whether the issuing run is the command's own target. Pure.
fn issued_by_target(command: &WorkflowRunCommand) -> bool {
    let target = command.target.workflow_run_id;
    match command.issuer {
        CommandIssuer::Operator => false,
        CommandIssuer::DurableRun {
            workflow_run_id, ..
        } => workflow_run_id == target,
        CommandIssuer::TaskRun { task_run_id } => task_run_id == target,
    }
}

#[cfg(test)]
mod pure_tests;
#[cfg(test)]
pub(crate) mod tests;
