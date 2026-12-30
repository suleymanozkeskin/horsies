//! The record of a command on a run: the command id probe with the operator
//! command sweep mark, the operator command row, and the ids that the event of
//! a workflow run command holds. A workflow run command and a task run cancel
//! share the probe and the row.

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

use super::{CommandIssuer, WorkflowRunCommand, WorkflowRunCommandAction};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{column, one_row, query_in, StatementLog};
use crate::broker::error::BrokerError;
use perennial_core_db::db::{ParameterType, Transaction, TypedStatement, WorkDeadline};
use perennial_core_model::catalog::WorkflowCommand;
use perennial_core_model::core::defaults::MAX_CLIENT_CLOCK_SKEW_SECS;

/// `perennial_sweep_marks.record_kind` of operator commands.
const OPERATOR_COMMAND_SWEEP_MARK: i16 = 2;

static PROBE_COMMAND_ID: TypedStatement = TypedStatement::new(
    "workflow_command_probe_command_id",
    "SELECT c.command_id, c.kind, c.subject_id, c.applied_at, c.answer, \
            CASE WHEN m.deleted_below IS NOT NULL AND isfinite(m.deleted_below) \
                 THEN m.deleted_below ELSE NULL END AS deleted_below, \
            coalesce(perennial.perennial_uuid_time($1) - ($2::bigint * interval '1 second') \
                     < m.deleted_below, false) AS lost_to_retention \
     FROM (SELECT 1) AS _probe \
     LEFT JOIN perennial.perennial_operator_commands c ON c.command_id = $1 \
     LEFT JOIN perennial.perennial_sweep_marks m ON m.record_kind = $3",
    &[
        ParameterType::Uuid,
        ParameterType::Int8,
        ParameterType::Int2,
    ],
);

static INSERT_COMMAND_ROW: TypedStatement = TypedStatement::new(
    "workflow_command_insert_operator_command",
    "INSERT INTO perennial.perennial_operator_commands ( \
         command_id, subject_id, issued_by_run_id, applied_at, subject_number, \
         issued_by_step_seq, kind, answer, answer_detail, operator_reason \
     ) VALUES ($1, $2, $3, $4, NULL, $5, $6, $7, NULL, $8)",
    &[
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Timestamptz,
        ParameterType::Int4,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Text,
    ],
);

/// `perennial_operator_commands.kind` of the commands on a workflow run and of
/// the cancel of a task run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OperatorCommandKind {
    Pause,
    Resume,
    Unblock,
    Fail,
    Cancel,
    VersionMove,
    TaskRunCancel,
}

impl OperatorCommandKind {
    /// The kind of an action. Pure.
    pub(crate) const fn of(action: WorkflowRunCommandAction) -> Self {
        match action {
            WorkflowRunCommandAction::Pause => Self::Pause,
            WorkflowRunCommandAction::Resume => Self::Resume,
            WorkflowRunCommandAction::Unblock { .. } => Self::Unblock,
            WorkflowRunCommandAction::Fail { .. } => Self::Fail,
            WorkflowRunCommandAction::Cancel { .. } => Self::Cancel,
            WorkflowRunCommandAction::MoveToVersion { .. } => Self::VersionMove,
        }
    }

    /// The command kind of a stored code. `None`: no kind has the code. Pure.
    pub(crate) const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::Pause),
            2 => Some(Self::Resume),
            3 => Some(Self::Unblock),
            4 => Some(Self::Fail),
            5 => Some(Self::Cancel),
            6 => Some(Self::VersionMove),
            9 => Some(Self::TaskRunCancel),
            _ => None,
        }
    }

    /// The command of a workflow run that this kind is. `None`: the cancel of
    /// a task run, which no workflow run holds. Pure.
    pub(crate) const fn workflow_command(self) -> Option<WorkflowCommand> {
        match self {
            Self::Pause => Some(WorkflowCommand::Pause),
            Self::Resume => Some(WorkflowCommand::Resume),
            Self::Unblock => Some(WorkflowCommand::Unblock),
            Self::Fail => Some(WorkflowCommand::Fail),
            Self::Cancel => Some(WorkflowCommand::Cancel),
            Self::VersionMove => Some(WorkflowCommand::MoveToVersion),
            Self::TaskRunCancel => None,
        }
    }

    /// The stored code. Pure.
    pub(crate) const fn to_db_code(self) -> i16 {
        match self {
            Self::Pause => 1,
            Self::Resume => 2,
            Self::Unblock => 3,
            Self::Fail => 4,
            Self::Cancel => 5,
            Self::VersionMove => 6,
            Self::TaskRunCancel => 9,
        }
    }
}

/// `perennial_operator_commands.answer` of the commands that this module records.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum StoredAnswer {
    /// The command changed its run (1): a workflow run command, or the cancel
    /// of a task run that had not begun.
    Applied,
    /// The cancel of a running task run requested its stop (2).
    StopRequested,
}

impl StoredAnswer {
    /// The stored code. Pure.
    pub(crate) const fn to_db_code(self) -> i16 {
        match self {
            Self::Applied => 1,
            Self::StopRequested => 2,
        }
    }

    /// The answer of a stored code; `None` for an answer of another kind
    /// (3, a run created). Pure.
    pub(crate) const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::Applied),
            2 => Some(Self::StopRequested),
            _ => None,
        }
    }
}

/// The stored identity of one command: its id, its issuer, its kind and the
/// run that it names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CommandRecordKey {
    pub command_id: Uuid,
    pub issuer: CommandIssuer,
    pub kind: OperatorCommandKind,
    pub subject_id: Uuid,
}

impl CommandRecordKey {
    /// The key of a workflow run command. Pure.
    pub(crate) const fn of_workflow_command(command: &WorkflowRunCommand) -> Self {
        Self {
            command_id: command.command_id,
            issuer: command.issuer,
            kind: OperatorCommandKind::of(command.action),
            subject_id: command.target.workflow_run_id,
        }
    }
}

/// One operator command row: the command, its answer, its reason and when it
/// applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CommandRecord<'a> {
    pub key: CommandRecordKey,
    pub answer: StoredAnswer,
    pub operator_reason: &'a str,
    pub applied_at: DateTime<Utc>,
}

/// The command that the row of a command id names, when it is another command
/// than the caller's: another kind, or another subject.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OtherCommand {
    /// `perennial_operator_commands.kind`: also a kind that this module does not
    /// record (a queue pause, a drain).
    pub kind: i16,
    /// The run that it names; none for a kind that names no run.
    pub subject_id: Option<Uuid>,
}

/// What the command id probe found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CommandProbe {
    /// No row: a first call, or a first copy that did not commit.
    NotRecorded,
    /// The row of this command: a repeat after a lost reply.
    AlreadyApplied {
        applied_at: DateTime<Utc>,
        answer: StoredAnswer,
    },
    /// The row of another command: its caller gave the id to this one too.
    IdOfAnotherCommand(OtherCommand),
    /// No row, and the command id is older than the sweep mark.
    LostToRetention { deleted_below: DateTime<Utc> },
}

/// Probes the command id after the command's locks, with the sweep mark in the
/// same statement.
///
/// Errors: a failed statement; a stored answer outside the answers of its kind,
/// or a lost row with no mark time ([`BrokerError::ReadContract`]).
pub(crate) async fn probe_command_id_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    command: &CommandRecordKey,
    deadline: WorkDeadline,
) -> Result<CommandProbe, BrokerError> {
    let statement = PROBE_COMMAND_ID
        .bind()
        .value(&command.command_id)
        .value(&MAX_CLIENT_CLOCK_SKEW_SECS)
        .value(&OPERATOR_COMMAND_SWEEP_MARK)
        .finish();
    let rows = query_in(tx, log, &statement, deadline).await?;
    let row = one_row(rows, &PROBE_COMMAND_ID)?;
    let found: Option<Uuid> = column(&row, &PROBE_COMMAND_ID, "command_id")?;
    if found.is_some() {
        let kind: i16 = column(&row, &PROBE_COMMAND_ID, "kind")?;
        let subject_id: Option<Uuid> = column(&row, &PROBE_COMMAND_ID, "subject_id")?;
        if kind != command.kind.to_db_code() || subject_id != Some(command.subject_id) {
            return Ok(CommandProbe::IdOfAnotherCommand(OtherCommand {
                kind,
                subject_id,
            }));
        }
        let code: i16 = column(&row, &PROBE_COMMAND_ID, "answer")?;
        let answer = StoredAnswer::from_db_code(code).ok_or_else(|| {
            let subject = format!("command {} of kind {kind}", command.command_id);
            ContractBreach::outside_its_set(subject, "answer", code)
        })?;
        return Ok(CommandProbe::AlreadyApplied {
            applied_at: column(&row, &PROBE_COMMAND_ID, "applied_at")?,
            answer,
        });
    }
    let lost = column::<bool>(&row, &PROBE_COMMAND_ID, "lost_to_retention")?;
    if lost && sweep_mark_applies(command.issuer) {
        let deleted_below: Option<DateTime<Utc>> =
            column(&row, &PROBE_COMMAND_ID, "deleted_below")?;
        let deleted_below = deleted_below.ok_or_else(|| {
            ContractBreach::fact_missing("the sweep mark of the operator commands", "finite time")
        })?;
        return Ok(CommandProbe::LostToRetention { deleted_below });
    }
    Ok(CommandProbe::NotRecorded)
}

/// Whether the operator command sweep mark can tell that a first copy of a
/// command committed. A client-made command id holds its call time, so an id
/// older than the mark may name a row that the sweep deleted. A recorded
/// command's id is made from its run's id (the run's birth time) and its step
/// number, and its step, written in the same transaction, is the proof of a
/// first copy: a frontier made again reads its step and never reaches the
/// probe, so the mark never applies to it. Pure.
pub(crate) const fn sweep_mark_applies(issuer: CommandIssuer) -> bool {
    match issuer {
        CommandIssuer::Operator | CommandIssuer::TaskRun { .. } => true,
        CommandIssuer::DurableRun { .. } => false,
    }
}

/// Inserts the operator command row of an applied workflow run command
/// (answer 1).
pub(crate) async fn insert_command_row_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    command: &WorkflowRunCommand,
    applied_at: DateTime<Utc>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let record = CommandRecord {
        key: CommandRecordKey::of_workflow_command(command),
        answer: StoredAnswer::Applied,
        operator_reason: &command.operator_reason,
        applied_at,
    };
    insert_command_record_in(tx, log, &record, deadline).await
}

/// Inserts one operator command row.
pub(crate) async fn insert_command_record_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    record: &CommandRecord<'_>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let command = &record.key;
    let (issued_by_run, issued_by_step): (Option<Uuid>, Option<i32>) = match command.issuer {
        CommandIssuer::Operator => (None, None),
        CommandIssuer::DurableRun {
            workflow_run_id,
            step_seq,
        } => (Some(workflow_run_id), Some(step_seq)),
        CommandIssuer::TaskRun { task_run_id } => (Some(task_run_id), None),
    };
    let kind = command.kind.to_db_code();
    let answer = record.answer.to_db_code();
    let statement = INSERT_COMMAND_ROW
        .bind()
        .value(&command.command_id)
        .value(&command.subject_id)
        .value(&issued_by_run)
        .value(&record.applied_at)
        .value(&issued_by_step)
        .value(&kind)
        .value(&answer)
        .value(&record.operator_reason)
        .finish();
    let _inserted_rows = query_in(tx, log, &statement, deadline).await?;
    Ok(())
}

/// The ids that a command's event holds: the command id, and for a command
/// from a run the issuing run and, for a recorded command, its step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CommandEventData {
    pub command_id: Uuid,
    pub issuer: CommandIssuer,
}

/// Bytes of a command id and of an issuing run id.
const ID_BYTES: usize = 16;
/// Bytes of a step number.
const STEP_BYTES: usize = 4;

/// Encodes the event data of a command: the command id, then the issuing run
/// (a task run: 32 bytes), then its step (a durable function run: 36 bytes).
/// An operator's command holds the command id alone (16 bytes). Pure.
pub(crate) fn encode_command_event_data(data: &CommandEventData) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(ID_BYTES * 2 + STEP_BYTES);
    bytes.extend_from_slice(data.command_id.as_bytes());
    match data.issuer {
        CommandIssuer::Operator => {}
        CommandIssuer::TaskRun { task_run_id } => bytes.extend_from_slice(task_run_id.as_bytes()),
        CommandIssuer::DurableRun {
            workflow_run_id,
            step_seq,
        } => {
            bytes.extend_from_slice(workflow_run_id.as_bytes());
            bytes.extend_from_slice(&step_seq.to_be_bytes());
        }
    }
    bytes
}

/// Event data that is not the data of a command event.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("command event data of {bytes} bytes is not 16, 32 or 36 bytes")]
pub(crate) struct CommandEventDataLength {
    pub bytes: usize,
}

/// Decodes the event data of a command. Pure.
pub(crate) fn decode_command_event_data(
    bytes: &[u8],
) -> Result<CommandEventData, CommandEventDataLength> {
    let id_at = |from: usize| -> Result<Uuid, CommandEventDataLength> {
        let slice = bytes
            .get(from..from + ID_BYTES)
            .ok_or(CommandEventDataLength { bytes: bytes.len() })?;
        Uuid::from_slice(slice).map_err(|_| CommandEventDataLength { bytes: bytes.len() })
    };
    let command_id = id_at(0)?;
    let issuer = match bytes.len() {
        16 => CommandIssuer::Operator,
        32 => CommandIssuer::TaskRun {
            task_run_id: id_at(ID_BYTES)?,
        },
        36 => {
            let mut step = [0_u8; STEP_BYTES];
            step.copy_from_slice(&bytes[ID_BYTES * 2..]);
            CommandIssuer::DurableRun {
                workflow_run_id: id_at(ID_BYTES)?,
                step_seq: i32::from_be_bytes(step),
            }
        }
        other => return Err(CommandEventDataLength { bytes: other }),
    };
    Ok(CommandEventData { command_id, issuer })
}
