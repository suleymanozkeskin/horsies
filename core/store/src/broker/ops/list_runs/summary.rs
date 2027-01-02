//! The summary of one listed run and the decoding of the rows of the list
//! statements.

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

use super::filter::RunSubject;
use crate::broker::core_rows::column;
use crate::broker::error::BrokerError;
use crate::workflow_engine::quarantine::list::ListedQuarantine;
use crate::workflow_engine::quarantine::QuarantineDetail;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{Row, TypedStatement};
use perennial_core_model::catalog::{
    PauseReason, RunEndKind, TaskRunStateCode, WorkflowRunState, WorkflowRunStateCode,
};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_model::core::lifecycle::AttemptQueueState;

/// The state of a listed run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunState {
    Task(TaskRunStateCode),
    Workflow(WorkflowRunStateCode),
}

/// The form of a listed run: a task run, or the form of its workflow.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RunForm {
    /// A task run.
    Task,
    /// A run of a durable function.
    DurableFunction,
    /// A run of a graph.
    Graph,
}

impl RunForm {
    /// The text of the form in the end hook input and on the wire. Pure.
    pub const fn as_text(self) -> &'static str {
        match self {
            Self::Task => "TASK",
            Self::DurableFunction => "DURABLE_FUNCTION",
            Self::Graph => "GRAPH",
        }
    }

    /// The form of a run of a workflow of form `form`. Pure.
    pub const fn of_workflow(form: WorkflowForm) -> Self {
        match form {
            WorkflowForm::Graph => Self::Graph,
            WorkflowForm::DurableFunction => Self::DurableFunction,
        }
    }
}

/// One run of a page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunSummary {
    pub subject: RunSubject,
    /// The form of the run.
    pub form: RunForm,
    /// Why a paused run is paused; `None` for a run that is not paused (a run
    /// that is quarantined while paused is paused).
    pub pause_reason: Option<PauseReason>,
    pub retention_class_id: i16,
    pub name: String,
    /// The workflow version; `None` for a task run.
    pub workflow_version: Option<i16>,
    pub state: RunState,
    /// The send time of a task run, the start time of a workflow run.
    pub sent_at: DateTime<Utc>,
    /// The end of an ended run; `None` while the run is open.
    pub end: Option<RunEndKind>,
    /// The current quarantine; `None` when the run is not quarantined.
    pub quarantine: Option<ListedQuarantine>,
}

fn shape(statement: &TypedStatement, reason: String) -> BrokerError {
    BrokerError::RowDecode(RowDecodeError::Shape {
        statement: statement.name(),
        reason,
    })
}

/// The summary of a row, or `None` for the one row of an empty page.
///
/// Errors: a stored code outside its CHECK, or a detail that does not decode
/// ([`BrokerError`]).
pub(in crate::broker::ops) fn decode_summary(
    statement: &TypedStatement,
    row: &Row,
) -> Result<Option<RunSummary>, BrokerError> {
    let run_id: Option<Uuid> = column(row, statement, "run_id")?;
    let Some(run_id) = run_id else {
        return Ok(None);
    };
    let kind: i16 = column(row, statement, "kind")?;
    let (subject, state, end) = match kind {
        1 => decode_task_state(statement, row, run_id)?,
        2 => decode_workflow_state(statement, row, run_id)?,
        other => return Err(shape(statement, format!("run {run_id}: kind {other}"))),
    };
    Ok(Some(RunSummary {
        subject,
        form: decode_form(statement, row, run_id, kind)?,
        pause_reason: decode_pause_reason(statement, row, run_id)?,
        retention_class_id: column(row, statement, "class")?,
        name: column(row, statement, "name")?,
        workflow_version: column(row, statement, "version")?,
        state,
        sent_at: column(row, statement, "sent_at")?,
        end,
        quarantine: decode_quarantine(statement, row, run_id)?,
    }))
}

type Decoded = (RunSubject, RunState, Option<RunEndKind>);

/// The form of the run: a task run has none stored; a workflow run names the
/// form of its workflow.
fn decode_form(
    statement: &TypedStatement,
    row: &Row,
    run_id: Uuid,
    kind: i16,
) -> Result<RunForm, BrokerError> {
    let stored: Option<i16> = column(row, statement, "form")?;
    match (kind, stored) {
        (1, None) => Ok(RunForm::Task),
        (2, Some(code)) => WorkflowForm::from_i16(code)
            .map(RunForm::of_workflow)
            .map_err(|cause| shape(statement, format!("run {run_id}: {cause}"))),
        (_, stored) => Err(shape(
            statement,
            format!("run {run_id}: kind {kind} with the form {stored:?}"),
        )),
    }
}

/// The reason that a run is paused, when it is.
fn decode_pause_reason(
    statement: &TypedStatement,
    row: &Row,
    run_id: Uuid,
) -> Result<Option<PauseReason>, BrokerError> {
    let stored: Option<i16> = column(row, statement, "pause_reason")?;
    match stored {
        None => Ok(None),
        Some(code) => PauseReason::from_db_code(code)
            .map(Some)
            .ok_or_else(|| shape(statement, format!("run {run_id}: pause reason {code}"))),
    }
}

fn decode_task_state(
    statement: &TypedStatement,
    row: &Row,
    run_id: Uuid,
) -> Result<Decoded, BrokerError> {
    let live: Option<i16> = column(row, statement, "task_live_state")?;
    let outcome: Option<i16> = column(row, statement, "task_end_outcome")?;
    let end = match outcome {
        None => None,
        Some(code) => Some(
            RunEndKind::from_db_code(code)
                .ok_or_else(|| shape(statement, format!("run {run_id}: outcome {code}")))?,
        ),
    };
    let state = match (live, end) {
        (Some(code), _) => AttemptQueueState::from_db_code(code)
            .ok_or_else(|| shape(statement, format!("run {run_id}: queue state {code}")))?
            .public_state_code(),
        (None, Some(_)) => TaskRunStateCode::Ended,
        (None, None) => TaskRunStateCode::Waiting,
    };
    Ok((RunSubject::TaskRun(run_id), RunState::Task(state), end))
}

fn decode_workflow_state(
    statement: &TypedStatement,
    row: &Row,
    run_id: Uuid,
) -> Result<Decoded, BrokerError> {
    let code: i16 = column(row, statement, "wf_state")?;
    let state = WorkflowRunState::from_db_code(code)
        .ok_or_else(|| shape(statement, format!("run {run_id}: state {code}")))?;
    Ok((
        RunSubject::WorkflowRun(run_id),
        RunState::Workflow(state.state_code()),
        state.end_kind(),
    ))
}

fn decode_quarantine(
    statement: &TypedStatement,
    row: &Row,
    run_id: Uuid,
) -> Result<Option<ListedQuarantine>, BrokerError> {
    let reason: Option<i16> = column(row, statement, "q_reason")?;
    if reason.is_none() {
        return Ok(None);
    }
    let event_seq: Option<i64> = column(row, statement, "q_event_seq")?;
    let at: Option<DateTime<Utc>> = column(row, statement, "q_at")?;
    let stored: Option<&[u8]> = column(row, statement, "q_detail")?;
    let (Some(event_seq), Some(since), Some(stored)) = (event_seq, at, stored) else {
        return Err(shape(
            statement,
            format!("run {run_id}: a quarantine reason with no event, time or detail"),
        ));
    };
    let detail = QuarantineDetail::decode(stored)
        .map_err(|cause| shape(statement, format!("run {run_id}: {cause}")))?;
    Ok(Some(ListedQuarantine {
        id: QuarantineId::from_event_seq(event_seq),
        detail,
        since,
    }))
}
