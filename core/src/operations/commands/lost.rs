//! The command that the record of a lost command holds, read back into the
//! typed value of its first call.
//!
//! A command answers a lost reply with a record (`support::command_record`):
//! the `OutcomeUnknown` text form whose payload is one JSON object with the
//! member `op`, the name of the operation, and the members of the operation.
//! [`LostCommand::parse`] reads that payload back. It is the inverse of the
//! writer of each command: the member names ([`member`]), the operation names
//! ([`LostCommandName`]) and the text of a cancel scope are defined here once,
//! and the writers use them too. Each bounded value is rebuilt through its own
//! constructor, so a payload that no writer wrote is a [`LostCommandRefused`],
//! never a panic. A member of a plain type (a text, an integer) is read as
//! that type; the broker checks its domain rules when the repeat applies it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub(crate) mod member;
mod read;
#[cfg(test)]
mod tests;

use std::fmt;

use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::Value;

use self::read::{
    decimal_text_of, duration_of_micros, hex_bytes_of, integer_of, optional_of, text_of, uuid_of,
    NotOfForm, RecordMembers,
};
use crate::broker::repeat::WorkerIdText;
use crate::broker::schedules::{ScheduleDeadline, ScheduleFireTime, ScheduleTarget};
use crate::broker::task_run_cancel::CancelScope;
use crate::catalog::EndingTaskPolicy;
use crate::core::codec::StrictJsonError;
use crate::core::config::SchedulePattern;
use crate::operations::commands::{
    CancelTaskRun, CancelWorkflowRun, ChangeSchedule, CommandId, CreateSchedule, EndWindow,
    FailWorkflowRun, FireSchedule, MaxOpen, MoveWorkflowToVersion, OperatorReason, PauseQueue,
    PauseSchedule, PauseWorkflowRun, RemoveSchedule, RequestWorkflowEnd, ResumeQueue,
    ResumeSchedule, ResumeWorkflowRun, ScheduleDefinition, SetMaxOpen, UnblockWorkflowRun,
    VersionNumber, WorkflowCommandFacts,
};
use crate::operations::ops::DrainWorker;
use crate::operations::reads::{ExpectedDefinition, ExpectedForm};
use crate::operations::CallName;
use crate::refusal::{RegisteredName, TaskRunId, WorkflowRunId};
use crate::workflow_engine::quarantine::QuarantineId;

/// The most bytes of an unknown operation name or member name that a
/// refusal keeps.
pub const UNKNOWN_NAME_KEPT_BYTES: usize = 64;

/// The name of the operation that a command record holds in its member `op`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LostCommandName {
    CancelTaskRun,
    CancelWorkflowRun,
    PauseWorkflowRun,
    ResumeWorkflowRun,
    UnblockWorkflowRun,
    FailWorkflowRun,
    RequestWorkflowEnd,
    MoveWorkflowToVersion,
    CreateSchedule,
    ChangeSchedule,
    RemoveSchedule,
    PauseSchedule,
    ResumeSchedule,
    FireSchedule,
    PauseQueue,
    ResumeQueue,
    SetMaxOpen,
    DrainWorker,
}

impl LostCommandName {
    /// Every operation name, in declaration order.
    pub const ALL: [Self; 18] = [
        Self::CancelTaskRun,
        Self::CancelWorkflowRun,
        Self::PauseWorkflowRun,
        Self::ResumeWorkflowRun,
        Self::UnblockWorkflowRun,
        Self::FailWorkflowRun,
        Self::RequestWorkflowEnd,
        Self::MoveWorkflowToVersion,
        Self::CreateSchedule,
        Self::ChangeSchedule,
        Self::RemoveSchedule,
        Self::PauseSchedule,
        Self::ResumeSchedule,
        Self::FireSchedule,
        Self::PauseQueue,
        Self::ResumeQueue,
        Self::SetMaxOpen,
        Self::DrainWorker,
    ];

    /// The text of the name in the member `op`. Pure.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CancelTaskRun => "cancel_task_run",
            Self::CancelWorkflowRun => "cancel_workflow_run",
            Self::PauseWorkflowRun => "pause_workflow_run",
            Self::ResumeWorkflowRun => "resume_workflow_run",
            Self::UnblockWorkflowRun => "unblock_workflow_run",
            Self::FailWorkflowRun => "fail_workflow_run",
            Self::RequestWorkflowEnd => "request_workflow_end",
            Self::MoveWorkflowToVersion => "move_workflow_to_version",
            Self::CreateSchedule => "create_schedule",
            Self::ChangeSchedule => "change_schedule",
            Self::RemoveSchedule => "remove_schedule",
            Self::PauseSchedule => "pause_schedule",
            Self::ResumeSchedule => "resume_schedule",
            Self::FireSchedule => "fire_schedule",
            Self::PauseQueue => "pause_queue",
            Self::ResumeQueue => "resume_queue",
            Self::SetMaxOpen => "set_max_open",
            Self::DrainWorker => "drain_worker",
        }
    }

    /// The v9 call that the command of this name serves. Pure.
    pub const fn call_name(self) -> CallName {
        match self {
            Self::CancelTaskRun => CallName::CancelRun,
            Self::CancelWorkflowRun => CallName::CancelRun,
            Self::PauseWorkflowRun => CallName::PauseWorkflowRun,
            Self::ResumeWorkflowRun => CallName::ResumeWorkflowRun,
            Self::UnblockWorkflowRun => CallName::UnblockWorkflowRun,
            Self::FailWorkflowRun => CallName::FailWorkflowRun,
            Self::RequestWorkflowEnd => CallName::RequestWorkflowEnd,
            Self::MoveWorkflowToVersion => CallName::MoveWorkflowToVersion,
            Self::CreateSchedule => CallName::CreateSchedule,
            Self::ChangeSchedule => CallName::ChangeSchedule,
            Self::RemoveSchedule => CallName::RemoveSchedule,
            Self::PauseSchedule => CallName::PauseSchedule,
            Self::ResumeSchedule => CallName::ResumeSchedule,
            Self::FireSchedule => CallName::FireSchedule,
            Self::PauseQueue => CallName::PauseQueue,
            Self::ResumeQueue => CallName::ResumeQueue,
            Self::SetMaxOpen => CallName::SetMaxOpen,
            Self::DrainWorker => CallName::DrainWorker,
        }
    }

    /// The operation whose name is `text`; none when no command has that
    /// name. Pure.
    fn of_text(text: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|name| name.as_str() == text)
    }
}

impl fmt::Display for LostCommandName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Every cancel scope, for the reader of its text.
const CANCEL_SCOPES: [CancelScope; 2] = [CancelScope::StopIfRunning, CancelScope::OnlyIfNotRunning];

/// The text of a cancel scope in the record of a task run cancel. Pure.
pub(crate) const fn cancel_scope_text(scope: CancelScope) -> &'static str {
    match scope {
        CancelScope::StopIfRunning => "STOP_IF_RUNNING",
        CancelScope::OnlyIfNotRunning => "ONLY_IF_NOT_RUNNING",
    }
}

/// A name in a record that the reader does not know (an operation name or a
/// member name), as a refusal keeps it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnknownName {
    /// The name, of at most [`UNKNOWN_NAME_KEPT_BYTES`] bytes.
    Whole(String),
    /// A longer name: its first bytes (at most [`UNKNOWN_NAME_KEPT_BYTES`],
    /// cut at a character boundary) and its length in bytes.
    Cut { first_bytes: String, length: usize },
}

impl UnknownName {
    /// The name `text`, cut when it is longer than the kept bound. Pure.
    fn of(text: &str) -> Self {
        if text.len() <= UNKNOWN_NAME_KEPT_BYTES {
            return Self::Whole(text.to_owned());
        }
        let end = text
            .char_indices()
            .map(|(at, character)| at + character.len_utf8())
            .take_while(|end| *end <= UNKNOWN_NAME_KEPT_BYTES)
            .last()
            .unwrap_or(0);
        Self::Cut {
            first_bytes: text.get(..end).unwrap_or_default().to_owned(),
            length: text.len(),
        }
    }
}

impl fmt::Display for UnknownName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Whole(name) => write!(f, "'{name}'"),
            Self::Cut {
                first_bytes,
                length,
            } => write!(f, "'{first_bytes}...' ({length} bytes)"),
        }
    }
}

/// The object of a record that holds a member.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordObject {
    /// The top object of the record.
    Record,
    /// The object under the member of the record with this name.
    Member(&'static str),
}

impl fmt::Display for RecordObject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Record => f.write_str("the record"),
            Self::Member(name) => write!(f, "the object '{name}'"),
        }
    }
}

/// Where a known member is in a record: its object and its name. Both are
/// member names of the record forms ([`member`]), so the path is a short
/// static text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemberPath {
    pub object: RecordObject,
    pub member: &'static str,
}

impl fmt::Display for MemberPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.object {
            RecordObject::Record => f.write_str(self.member),
            RecordObject::Member(object) => write!(f, "{object}.{}", self.member),
        }
    }
}

/// Why a payload is no command record.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LostCommandRefused {
    /// The payload breaks the strict JSON read rule of the core.
    #[error("the payload of a lost command is no strict JSON text: {cause}")]
    NotStrictJson { cause: StrictJsonError },
    /// The payload is strict JSON that the JSON reader cannot hold as a
    /// value: an integer beyond the range of a binary64 float.
    #[error("the payload of a lost command holds a number that the JSON reader cannot hold")]
    JsonValueNotReadable,
    /// The payload is JSON, and not an object.
    #[error("the payload of a lost command is no JSON object")]
    NotAnObject,
    /// The record has no member `op`.
    #[error("the record of a lost command has no member 'op'")]
    OperationMissing,
    /// The member `op` is not a text.
    #[error("the member 'op' of the record of a lost command is no text")]
    OperationNotText,
    /// The member `op` names no command.
    #[error("the record of a lost command names the operation {op}, which is no command")]
    OperationUnknown { op: UnknownName },
    /// The record holds `op` and nothing else: the record that the writer
    /// falls back to when the request is above the bound of the text form.
    /// The call cannot be applied again from it.
    #[error(
        "the record of the lost command {op} names its operation only: the request was above \
         the bound of the text form"
    )]
    NamesTheOperationOnly { op: LostCommandName },
    /// The record has no member that its operation writes.
    #[error("the record of a lost command has no member '{path}'")]
    MemberMissing { path: MemberPath },
    /// A member is not of the form that its writer writes, or its value is
    /// outside the bound of its type.
    #[error(
        "the member '{path}' of the record of a lost command is not of the form that its writer \
         writes"
    )]
    MemberMalformed { path: MemberPath },
    /// An object of the record holds a member that its writer does not write.
    #[error(
        "{object} of the record of a lost command holds the member {name}, which its writer does \
         not write"
    )]
    MemberUnknown {
        object: RecordObject,
        name: UnknownName,
    },
}

/// The command that a lost-call payload holds: one variant for each of the
/// 18 commands. The two schedule definitions are boxed: they are several
/// times the size of the other commands.
#[derive(Debug, Clone)]
pub enum LostCommand {
    CancelTaskRun(CancelTaskRun),
    CancelWorkflowRun(CancelWorkflowRun),
    PauseWorkflowRun(PauseWorkflowRun),
    ResumeWorkflowRun(ResumeWorkflowRun),
    UnblockWorkflowRun(UnblockWorkflowRun),
    FailWorkflowRun(FailWorkflowRun),
    RequestWorkflowEnd(RequestWorkflowEnd),
    MoveWorkflowToVersion(MoveWorkflowToVersion),
    CreateSchedule(Box<CreateSchedule>),
    ChangeSchedule(Box<ChangeSchedule>),
    RemoveSchedule(RemoveSchedule),
    PauseSchedule(PauseSchedule),
    ResumeSchedule(ResumeSchedule),
    FireSchedule(FireSchedule),
    PauseQueue(PauseQueue),
    ResumeQueue(ResumeQueue),
    SetMaxOpen(SetMaxOpen),
    DrainWorker(DrainWorker),
}

impl LostCommand {
    /// Reads the payload of a command record: the bytes that
    /// `broker::repeat::decode_text_form` gives for a text of
    /// `TextFormKind::OutcomeUnknown` whose payload starts with `{`. Pure: no
    /// I/O.
    ///
    /// Errors: [`LostCommandRefused`], one variant for each cause. A payload
    /// above the bound of the text form never reaches this function: the text
    /// form decode refuses it first.
    pub fn parse(payload: &[u8]) -> Result<Self, LostCommandRefused> {
        let mut members = RecordMembers::of_payload(payload)?;
        let name = operation_of(&mut members)?;
        if members.is_empty() {
            return Err(LostCommandRefused::NamesTheOperationOnly { op: name });
        }
        let command = command_of(name, &mut members)?;
        members.finish()?;
        Ok(command)
    }

    /// The name of the operation of the command. Pure.
    pub const fn name(&self) -> LostCommandName {
        match self {
            Self::CancelTaskRun(_) => LostCommandName::CancelTaskRun,
            Self::CancelWorkflowRun(_) => LostCommandName::CancelWorkflowRun,
            Self::PauseWorkflowRun(_) => LostCommandName::PauseWorkflowRun,
            Self::ResumeWorkflowRun(_) => LostCommandName::ResumeWorkflowRun,
            Self::UnblockWorkflowRun(_) => LostCommandName::UnblockWorkflowRun,
            Self::FailWorkflowRun(_) => LostCommandName::FailWorkflowRun,
            Self::RequestWorkflowEnd(_) => LostCommandName::RequestWorkflowEnd,
            Self::MoveWorkflowToVersion(_) => LostCommandName::MoveWorkflowToVersion,
            Self::CreateSchedule(_) => LostCommandName::CreateSchedule,
            Self::ChangeSchedule(_) => LostCommandName::ChangeSchedule,
            Self::RemoveSchedule(_) => LostCommandName::RemoveSchedule,
            Self::PauseSchedule(_) => LostCommandName::PauseSchedule,
            Self::ResumeSchedule(_) => LostCommandName::ResumeSchedule,
            Self::FireSchedule(_) => LostCommandName::FireSchedule,
            Self::PauseQueue(_) => LostCommandName::PauseQueue,
            Self::ResumeQueue(_) => LostCommandName::ResumeQueue,
            Self::SetMaxOpen(_) => LostCommandName::SetMaxOpen,
            Self::DrainWorker(_) => LostCommandName::DrainWorker,
        }
    }
}

/// The operation that the member `op` names, taken from `members`.
///
/// Errors: `OperationMissing`, `OperationNotText`, `OperationUnknown`.
fn operation_of(members: &mut RecordMembers) -> Result<LostCommandName, LostCommandRefused> {
    let Some(value) = members.take(member::OP) else {
        return Err(LostCommandRefused::OperationMissing);
    };
    let Value::String(text) = value else {
        return Err(LostCommandRefused::OperationNotText);
    };
    LostCommandName::of_text(&text).ok_or_else(|| LostCommandRefused::OperationUnknown {
        op: UnknownName::of(&text),
    })
}

/// The command `name`, read from the members of its record.
///
/// Errors: `MemberMissing`, `MemberMalformed` and `MemberUnknown` (in the
/// target of a schedule) of the members of the operation.
fn command_of(
    name: LostCommandName,
    members: &mut RecordMembers,
) -> Result<LostCommand, LostCommandRefused> {
    use LostCommandName as Name;
    match name {
        Name::CancelTaskRun => cancel_task_run(members).map(LostCommand::CancelTaskRun),
        Name::CancelWorkflowRun => cancel_workflow_run(members).map(LostCommand::CancelWorkflowRun),
        Name::PauseWorkflowRun => {
            facts(members).map(|facts| LostCommand::PauseWorkflowRun(PauseWorkflowRun { facts }))
        }
        Name::ResumeWorkflowRun => {
            facts(members).map(|facts| LostCommand::ResumeWorkflowRun(ResumeWorkflowRun { facts }))
        }
        Name::UnblockWorkflowRun => {
            unblock_workflow_run(members).map(LostCommand::UnblockWorkflowRun)
        }
        Name::FailWorkflowRun => fail_workflow_run(members).map(LostCommand::FailWorkflowRun),
        Name::RequestWorkflowEnd => {
            request_workflow_end(members).map(LostCommand::RequestWorkflowEnd)
        }
        Name::MoveWorkflowToVersion => {
            move_workflow_to_version(members).map(LostCommand::MoveWorkflowToVersion)
        }
        Name::CreateSchedule => create_schedule(members).map(LostCommand::CreateSchedule),
        Name::ChangeSchedule => change_schedule(members).map(LostCommand::ChangeSchedule),
        Name::RemoveSchedule => remove_schedule(members).map(LostCommand::RemoveSchedule),
        Name::PauseSchedule => pause_schedule(members).map(LostCommand::PauseSchedule),
        Name::ResumeSchedule => resume_schedule(members).map(LostCommand::ResumeSchedule),
        Name::FireSchedule => fire_schedule(members).map(LostCommand::FireSchedule),
        Name::PauseQueue => pause_queue(members).map(LostCommand::PauseQueue),
        Name::ResumeQueue => resume_queue(members).map(LostCommand::ResumeQueue),
        Name::SetMaxOpen => set_max_open(members).map(LostCommand::SetMaxOpen),
        Name::DrainWorker => drain_worker(members).map(LostCommand::DrainWorker),
    }
}

/// The command id of the first call: a client UUIDv7 (`CommandId::new`).
fn command_id(members: &mut RecordMembers) -> Result<CommandId, LostCommandRefused> {
    members.read(member::COMMAND_ID, |value| {
        uuid_of(&value).and_then(|id| CommandId::new(id).map_err(|_| NotOfForm))
    })
}

/// The operator reason (`OperatorReason::new`).
fn reason(members: &mut RecordMembers) -> Result<OperatorReason, LostCommandRefused> {
    members.read(member::REASON, |value| {
        text_of(value).and_then(|text| OperatorReason::new(text).map_err(|_| NotOfForm))
    })
}

/// The registered name under `name_member` (`RegisteredName::new`).
fn registered_name(
    members: &mut RecordMembers,
    name_member: &'static str,
) -> Result<RegisteredName, LostCommandRefused> {
    members.read(name_member, |value| {
        text_of(value).and_then(|text| RegisteredName::new(text).map_err(|_| NotOfForm))
    })
}

/// What every command on one workflow run names: the run, the command id
/// and the reason. The record keeps no definition: the first copy checked it
/// before it wrote, so a repeat names none.
fn facts(members: &mut RecordMembers) -> Result<WorkflowCommandFacts, LostCommandRefused> {
    Ok(WorkflowCommandFacts {
        run: members.read(member::RUN, |value| uuid_of(&value).map(WorkflowRunId::new))?,
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
        command_id: command_id(members)?,
        reason: reason(members)?,
    })
}

/// The policy of the running steps: the text of `EndingTaskPolicy::as_str`.
fn running_steps(members: &mut RecordMembers) -> Result<EndingTaskPolicy, LostCommandRefused> {
    members.read(member::RUNNING_STEPS, |value| {
        let text = value.as_str().ok_or(NotOfForm)?;
        EndingTaskPolicy::ALL
            .into_iter()
            .find(|policy| policy.as_str() == text)
            .ok_or(NotOfForm)
    })
}

fn cancel_task_run(members: &mut RecordMembers) -> Result<CancelTaskRun, LostCommandRefused> {
    Ok(CancelTaskRun {
        run: members.read(member::RUN, |value| uuid_of(&value).map(TaskRunId::new))?,
        expected: ExpectedDefinition::Any,
        scope: members.read(member::SCOPE, |value| {
            let text = value.as_str().ok_or(NotOfForm)?;
            CANCEL_SCOPES
                .into_iter()
                .find(|scope| cancel_scope_text(*scope) == text)
                .ok_or(NotOfForm)
        })?,
        command_id: command_id(members)?,
        reason: reason(members)?,
    })
}

fn cancel_workflow_run(
    members: &mut RecordMembers,
) -> Result<CancelWorkflowRun, LostCommandRefused> {
    Ok(CancelWorkflowRun {
        facts: facts(members)?,
        running_steps: running_steps(members)?,
    })
}

fn unblock_workflow_run(
    members: &mut RecordMembers,
) -> Result<UnblockWorkflowRun, LostCommandRefused> {
    Ok(UnblockWorkflowRun {
        facts: facts(members)?,
        quarantine: members.read(member::QUARANTINE, |value| {
            integer_of(&value).map(QuarantineId::from_event_seq)
        })?,
    })
}

fn fail_workflow_run(members: &mut RecordMembers) -> Result<FailWorkflowRun, LostCommandRefused> {
    Ok(FailWorkflowRun {
        facts: facts(members)?,
        running_steps: running_steps(members)?,
    })
}

fn request_workflow_end(
    members: &mut RecordMembers,
) -> Result<RequestWorkflowEnd, LostCommandRefused> {
    Ok(RequestWorkflowEnd {
        facts: facts(members)?,
        window: members.read(member::WINDOW_MICROSECONDS, |value| {
            decimal_text_of::<u128>(&value)
                .and_then(duration_of_micros)
                .and_then(|window| EndWindow::new(window).map_err(|_| NotOfForm))
        })?,
    })
}

fn move_workflow_to_version(
    members: &mut RecordMembers,
) -> Result<MoveWorkflowToVersion, LostCommandRefused> {
    Ok(MoveWorkflowToVersion {
        facts: facts(members)?,
        version: members.read(member::VERSION, |value| {
            integer_of::<u16>(&value)
                .and_then(|number| VersionNumber::new(number).map_err(|_| NotOfForm))
        })?,
    })
}

fn create_schedule(members: &mut RecordMembers) -> Result<Box<CreateSchedule>, LostCommandRefused> {
    Ok(Box::new(CreateSchedule {
        name: registered_name(members, member::NAME)?,
        command_id: command_id(members)?,
        reason: reason(members)?,
        definition: definition(members)?,
    }))
}

fn change_schedule(members: &mut RecordMembers) -> Result<Box<ChangeSchedule>, LostCommandRefused> {
    Ok(Box::new(ChangeSchedule {
        name: registered_name(members, member::NAME)?,
        command_id: command_id(members)?,
        reason: reason(members)?,
        definition: definition(members)?,
    }))
}

/// The definition of a schedule: the pattern in its serde form (checked by
/// `SchedulePattern::validate`), the timezone, the target, the plain input
/// from its hex, the retention class id and the catch-up count.
fn definition(members: &mut RecordMembers) -> Result<ScheduleDefinition, LostCommandRefused> {
    Ok(ScheduleDefinition {
        pattern: members.read(member::PATTERN, |value| {
            let pattern = SchedulePattern::deserialize(&value).map_err(|_| NotOfForm)?;
            pattern.validate().map_err(|_| NotOfForm)?;
            Ok(pattern)
        })?,
        timezone: members.read(member::TIMEZONE, text_of)?,
        target: schedule_target(members)?,
        plain_input: members.read(member::INPUT_HEX, |value| hex_bytes_of(&value))?,
        retention_class_id: members.read(member::RETENTION_CLASS_ID, |value| integer_of(&value))?,
        catch_up: members.read(member::CATCH_UP, |value| integer_of(&value))?,
    })
}

/// The target of a schedule: a task target when its object holds `task`, a
/// workflow target when it holds `workflow` only.
///
/// Errors: `MemberMalformed` on `target` when the object holds neither;
/// `MemberUnknown` when it holds a member that its kind does not write.
fn schedule_target(members: &mut RecordMembers) -> Result<ScheduleTarget, LostCommandRefused> {
    let mut target = members.object(member::TARGET)?;
    let kind = (
        target.contains(member::TASK),
        target.contains(member::WORKFLOW),
    );
    let read = match kind {
        (true, true) | (true, false) => ScheduleTarget::Task {
            task_name: target.read(member::TASK, text_of)?,
            priority: target.read(member::PRIORITY, |value| {
                optional_of(value, |present| integer_of(&present))
            })?,
            deadline_after: target.read(member::DEADLINE_AFTER_MICROSECONDS, |value| {
                optional_of(value, |present| {
                    decimal_text_of::<u128>(&present)
                        .and_then(duration_of_micros)
                        .and_then(|after| ScheduleDeadline::new(after).map_err(|_| NotOfForm))
                })
            })?,
        },
        (false, true) => ScheduleTarget::Workflow {
            workflow_name: target.read(member::WORKFLOW, text_of)?,
            version: target.read(member::WORKFLOW_VERSION, |value| {
                integer_of::<i16>(&value).and_then(|version| match version >= 1 {
                    true => Ok(version),
                    false => Err(NotOfForm),
                })
            })?,
        },
        (false, false) => {
            return Err(LostCommandRefused::MemberMalformed {
                path: members.path(member::TARGET),
            })
        }
    };
    target.finish()?;
    Ok(read)
}

fn remove_schedule(members: &mut RecordMembers) -> Result<RemoveSchedule, LostCommandRefused> {
    Ok(RemoveSchedule {
        name: registered_name(members, member::NAME)?,
        command_id: command_id(members)?,
        reason: reason(members)?,
    })
}

fn pause_schedule(members: &mut RecordMembers) -> Result<PauseSchedule, LostCommandRefused> {
    Ok(PauseSchedule {
        name: registered_name(members, member::NAME)?,
        command_id: command_id(members)?,
        reason: reason(members)?,
    })
}

fn resume_schedule(members: &mut RecordMembers) -> Result<ResumeSchedule, LostCommandRefused> {
    Ok(ResumeSchedule {
        name: registered_name(members, member::NAME)?,
        command_id: command_id(members)?,
        reason: reason(members)?,
    })
}

fn fire_schedule(members: &mut RecordMembers) -> Result<FireSchedule, LostCommandRefused> {
    Ok(FireSchedule {
        name: registered_name(members, member::NAME)?,
        command_id: command_id(members)?,
        reason: reason(members)?,
        fire_time: members.read(member::FIRE_TIME_MICROSECONDS, |value| {
            decimal_text_of::<i64>(&value)
                .and_then(|micros| DateTime::<Utc>::from_timestamp_micros(micros).ok_or(NotOfForm))
                .and_then(|time| ScheduleFireTime::new(time).map_err(|_| NotOfForm))
        })?,
    })
}

fn pause_queue(members: &mut RecordMembers) -> Result<PauseQueue, LostCommandRefused> {
    Ok(PauseQueue {
        queue: registered_name(members, member::QUEUE)?,
        command_id: command_id(members)?,
        reason: reason(members)?,
    })
}

fn resume_queue(members: &mut RecordMembers) -> Result<ResumeQueue, LostCommandRefused> {
    Ok(ResumeQueue {
        queue: registered_name(members, member::QUEUE)?,
        command_id: command_id(members)?,
        reason: reason(members)?,
    })
}

fn set_max_open(members: &mut RecordMembers) -> Result<SetMaxOpen, LostCommandRefused> {
    Ok(SetMaxOpen {
        limit: registered_name(members, member::LIMIT)?,
        max_open: members.read(member::MAX_OPEN, |value| {
            integer_of::<u32>(&value).and_then(|bound| MaxOpen::new(bound).map_err(|_| NotOfForm))
        })?,
        command_id: command_id(members)?,
        reason: reason(members)?,
    })
}

fn drain_worker(members: &mut RecordMembers) -> Result<DrainWorker, LostCommandRefused> {
    Ok(DrainWorker {
        worker: members.read(member::WORKER, |value| integer_of(&value).map(WorkerIdText))?,
        command_id: command_id(members)?,
        reason: reason(members)?,
    })
}
