//! How types of this layer stand on the wire.

use crate::broker::ops::list_runs::{RunForm, RunState, RunSubject};
use perennial_core_model::catalog::{TaskRunStateCode, WorkflowRunStateCode};
use perennial_core_model::core::defaults::TEXT_FORM_MAX_PAGE_CURSOR;
use perennial_core_model::core::id_texts::TextFormError;
use perennial_core_model::refusal::ids::{RunId, TaskRunId, WorkflowRunId};
use perennial_core_model::wire::forms::sends_answers::raise_unreadable;
use perennial_core_model::wire::forms::shared::{unwritable_text, INT8_MAXIMUM};
use perennial_core_model::wire::scalars::{Decimal, Text};
use perennial_core_model::{wire_choice, wire_union_rw};

/// The largest value of a stored `smallint` column (a registry id of a
/// retention class, a workflow version).
pub const INT2_MAXIMUM: i64 = i16::MAX as i64;

/// The largest value of a stored `integer` column (a registry id of a name, a
/// count of skipped fire times).
pub const INT4_MAXIMUM: i64 = i32::MAX as i64;

wire_choice!(RunForm {
    RunForm::Task => "TASK",
    RunForm::DurableFunction => "DURABLE_FUNCTION",
    RunForm::Graph => "GRAPH",
});

/// The text of a page cursor, at most [`TEXT_FORM_MAX_PAGE_CURSOR`] bytes.
/// A cursor that does not write raises the defect of an unwritable answer.
pub fn cursor_text(text: Result<String, TextFormError>) -> Text<TEXT_FORM_MAX_PAGE_CURSOR> {
    match text {
        Ok(text) => Text(text),
        Err(error) => unwritable_text(&error),
    }
}

wire_union_rw!(RunState, "kind", {
    RunState::Task(code) => "task" { state: TaskRunStateCode = *code } => RunState::Task(state),
    RunState::Workflow(code) => "workflow" {
        state: WorkflowRunStateCode = *code,
    } => RunState::Workflow(state),
});

/// The run of a listed subject.
pub(crate) fn run_of(subject: RunSubject) -> RunId {
    match subject {
        RunSubject::TaskRun(id) => RunId::Task(TaskRunId::new(id)),
        RunSubject::WorkflowRun(id) => RunId::Workflow(WorkflowRunId::new(id)),
    }
}

/// The subject of a run id.
pub(crate) fn subject_of(run: RunId) -> RunSubject {
    match run {
        RunId::Task(id) => RunSubject::TaskRun(id.uuid()),
        RunId::Workflow(id) => RunSubject::WorkflowRun(id.uuid()),
    }
}

/// The count that a decimal text of a count holds.
pub(crate) fn count_of_text(count: Decimal<0, INT8_MAXIMUM>) -> u64 {
    match u64::try_from(count.0) {
        Ok(count) => count,
        Err(_) => raise_unreadable(),
    }
}
