//! Pure text-form parsers/formatters, schedule fire-time preview, graph
//! blueprint validation, and installation reset CLI bridge.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use horsies_core::check::BuilderAnswer;
use horsies_core::client::ClientFamily;
use horsies_core::client::{
    check_call_guards, CallForm, ConnectInputs, GuardFacts, HostLoopOnThread, PoolProfile,
};
use horsies_core::definitions::{
    fire_times_between, parse_schedule_pattern, FireTimesError, WorkflowForm,
};
use horsies_core::operations::caller::{DeferredCallRecord, RunDefinition};
use horsies_core::operations::reads::{ChangeSeen, ChangeToken};
use horsies_core::ops_cli::{
    reset_installation, InstallationId, InstallationReset, ResetAfterFailure,
    ResetInstallationError,
};
use horsies_core::refusal::{CoreComponent, DefectSubject, HorsiesDefect};
use horsies_core::text_forms::{
    runs_of_text, subtag_of_text, ChangeTokenText, ChildProcessIncidentIdText, FeedPositionText,
    FeedPositionWithin, LostCallRuns, LostCallSubtag, PageCursorText, QuarantineIdText,
    TaskRunIdText, TextFormError, WorkerIdText, WorkflowRunIdText,
};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList};
use uuid::Uuid;

use crate::bridge::blocking::call_blocking;
use crate::bridge::completion_queue::call_async;
use crate::bridge::CallKind;
use crate::build_text::BUILD_TEXT;
use crate::defect::catch_defect;
use crate::errors::refusal_error;
use crate::parse_config::parse_database_settings;
use crate::process_core::core_for_call;

/// The build of the package that this module belongs to. Pure.
#[pyfunction]
fn build_text() -> &'static str {
    BUILD_TEXT
}

fn text_form_err(err: &TextFormError) -> PyErr {
    PyValueError::new_err(format!("{}|{err}", err.invalid_call_code().as_str()))
}

fn fire_times_err(err: &FireTimesError) -> PyErr {
    PyValueError::new_err(format!("{}|{err}", err.invalid_call_code().as_str()))
}

fn timestamp_from_micros(field: &str, micros: i64) -> PyResult<DateTime<Utc>> {
    DateTime::<Utc>::from_timestamp_micros(micros)
        .ok_or_else(|| PyValueError::new_err(format!("DURATION_OUT_OF_RANGE|{field} out of range")))
}

#[pyfunction]
pub fn parse_task_run_id(text: &str) -> PyResult<Uuid> {
    TaskRunIdText::parse(text)
        .map(|parsed| parsed.0)
        .map_err(|e| text_form_err(&e))
}

#[pyfunction]
pub fn format_task_run_id(value: Uuid) -> PyResult<String> {
    TaskRunIdText(value)
        .to_text()
        .map_err(|e| text_form_err(&e))
}

#[pyfunction]
pub fn parse_workflow_run_id(text: &str) -> PyResult<Uuid> {
    WorkflowRunIdText::parse(text)
        .map(|parsed| parsed.0)
        .map_err(|e| text_form_err(&e))
}

#[pyfunction]
pub fn format_workflow_run_id(value: Uuid) -> PyResult<String> {
    WorkflowRunIdText(value)
        .to_text()
        .map_err(|e| text_form_err(&e))
}

#[pyfunction]
pub fn parse_quarantine_id(text: &str) -> PyResult<(i64, Option<Uuid>)> {
    QuarantineIdText::parse(text)
        .map(|parsed| (parsed.event_seq, parsed.workflow_run_id))
        .map_err(|e| text_form_err(&e))
}

#[pyfunction]
#[pyo3(signature = (event_seq, workflow_run_id=None))]
pub fn format_quarantine_id(event_seq: i64, workflow_run_id: Option<Uuid>) -> PyResult<String> {
    QuarantineIdText {
        event_seq,
        workflow_run_id,
    }
    .to_text()
    .map_err(|e| text_form_err(&e))
}

#[pyfunction]
pub fn parse_worker_id(text: &str) -> PyResult<i32> {
    WorkerIdText::parse(text)
        .map(|parsed| parsed.0)
        .map_err(|e| text_form_err(&e))
}

#[pyfunction]
pub fn format_worker_id(value: i32) -> PyResult<String> {
    WorkerIdText(value).to_text().map_err(|e| text_form_err(&e))
}

#[pyfunction]
pub fn parse_child_process_incident_id(text: &str) -> PyResult<i64> {
    ChildProcessIncidentIdText::parse(text)
        .map(|parsed| parsed.0)
        .map_err(|e| text_form_err(&e))
}

#[pyfunction]
pub fn format_child_process_incident_id(value: i64) -> PyResult<String> {
    ChildProcessIncidentIdText(value)
        .to_text()
        .map_err(|e| text_form_err(&e))
}

#[pyfunction]
pub fn parse_feed_position(text: &str) -> PyResult<(String, i64, u16)> {
    let parsed = FeedPositionText::parse(text).map_err(|e| text_form_err(&e))?;
    match parsed.within {
        FeedPositionWithin::Event { index } => Ok(("EVENT".to_owned(), parsed.group, index)),
        FeedPositionWithin::EndOfGroup => Ok(("END_OF_GROUP".to_owned(), parsed.group, 0)),
    }
}

#[pyfunction]
pub fn format_feed_position(kind: &str, group: i64, index: u16) -> PyResult<String> {
    let within = match kind {
        "EVENT" => FeedPositionWithin::Event { index },
        "END_OF_GROUP" => {
            if index != 0 {
                return Err(PyValueError::new_err(
                    "TEXT_FORM_MALFORMED|END_OF_GROUP feed position index must be 0",
                ));
            }
            FeedPositionWithin::EndOfGroup
        }
        other => {
            return Err(PyValueError::new_err(format!(
                "TEXT_FORM_MALFORMED|unknown feed position kind {other:?}"
            )))
        }
    };
    FeedPositionText { group, within }
        .to_text()
        .map_err(|e| text_form_err(&e))
}

#[pyfunction]
pub fn parse_change_token(text: &str) -> PyResult<String> {
    ChangeTokenText::parse(text)
        .and_then(|parsed| parsed.to_text())
        .map_err(|e| text_form_err(&e))
}

/// What a change token saw: its run, the kind of its fact (`"STATE"` or `"PUBLISHED"`) and the count of that fact.
#[pyfunction]
pub fn read_change_token(text: &str) -> PyResult<(Uuid, &'static str, i32)> {
    let parsed = ChangeTokenText::parse(text).map_err(|e| text_form_err(&e))?;
    let token = ChangeToken::from_bytes(&parsed.0)
        .map_err(|refused| PyValueError::new_err(format!("TEXT_FORM_MALFORMED|{refused}")))?;
    Ok(match token.seen() {
        ChangeSeen::StateChangeSeq(seq) => (token.workflow_run_id(), "STATE", seq),
        ChangeSeen::Published { publish_count, .. } => {
            (token.workflow_run_id(), "PUBLISHED", publish_count)
        }
    })
}

/// The token of a state wait that saw the state change `state_change_seq` of the run.
#[pyfunction]
pub fn format_state_change_token(workflow_run_id: Uuid, state_change_seq: i32) -> PyResult<String> {
    change_token_text(ChangeToken::of_state_change_seq(
        workflow_run_id,
        state_change_seq,
    ))
}

/// The token of a published value wait that saw the publish `publish_count` of the value `value_name_id` of the run (a
/// workflow run or a task run).
#[pyfunction]
pub fn format_published_change_token(
    run_id: Uuid,
    value_name_id: i32,
    publish_count: i32,
) -> PyResult<String> {
    change_token_text(ChangeToken::of_published(
        run_id,
        value_name_id,
        publish_count,
    ))
}

fn change_token_text(token: ChangeToken) -> PyResult<String> {
    ChangeTokenText(token.to_bytes().to_vec())
        .to_text()
        .map_err(|e| text_form_err(&e))
}

#[pyfunction]
pub fn parse_page_cursor(text: &str) -> PyResult<String> {
    PageCursorText::parse(text)
        .and_then(|parsed| parsed.to_text())
        .map_err(|e| text_form_err(&e))
}

/// The facts of a held call text: its verb and what its runs are.
///
/// The answer is a dict with the key `verb` (the name of the verb, for
/// example `"TASK_SEND_KEYED"`) and the definition of the runs, as
/// `lost_call_runs` gives it (`kind`, and `task_name` or `workflow_name`,
/// `version` and `form`), without the runs.
#[pyfunction]
pub fn parse_deferred_call<'py>(py: Python<'py>, text: &str) -> PyResult<Bound<'py, PyDict>> {
    let record = DeferredCallRecord::parse(text).map_err(|e| text_form_err(&e))?;
    let answer = PyDict::new(py);
    answer.set_item("verb", record.verb.name())?;
    set_definition(&answer, &record.definition)?;
    Ok(answer)
}

/// The id of the held call that `text` holds.
#[pyfunction]
pub fn held_call_id(text: &str) -> PyResult<Uuid> {
    DeferredCallRecord::parse(text)
        .map(|record| record.command_id)
        .map_err(|e| text_form_err(&e))
}

/// Sets `kind` and the fields of the definition `definition` on `answer`.
fn set_definition(answer: &Bound<'_, PyDict>, definition: &RunDefinition) -> PyResult<()> {
    match definition {
        RunDefinition::Task { task_name } => {
            answer.set_item("kind", "TASK")?;
            answer.set_item("task_name", task_name)?;
        }
        RunDefinition::Workflow {
            workflow_name,
            version,
            form,
        } => {
            answer.set_item("kind", "WORKFLOW")?;
            answer.set_item("workflow_name", workflow_name)?;
            answer.set_item("version", version)?;
            answer.set_item(
                "form",
                match form {
                    WorkflowForm::Graph => "GRAPH",
                    WorkflowForm::DurableFunction => "DURABLE_FUNCTION",
                },
            )?;
        }
        RunDefinition::SignalTarget => answer.set_item("kind", "SIGNAL_TARGET")?,
        RunDefinition::TaskById => answer.set_item("kind", "TASK_BY_ID")?,
        RunDefinition::WorkflowById { form } => {
            answer.set_item("kind", "WORKFLOW_BY_ID")?;
            answer.set_item(
                "form",
                match form {
                    WorkflowForm::Graph => "GRAPH",
                    WorkflowForm::DurableFunction => "DURABLE_FUNCTION",
                },
            )?;
        }
    }
    Ok(())
}

#[pyfunction]
pub fn lost_call_subtag(text: &str) -> PyResult<&'static str> {
    let subtag = subtag_of_text(text).map_err(|e| text_form_err(&e))?;
    Ok(match subtag {
        LostCallSubtag::TaskSend => "TASK_SEND",
        LostCallSubtag::TaskSendBatch => "TASK_SEND_BATCH",
        LostCallSubtag::WorkflowStart => "WORKFLOW_START",
        LostCallSubtag::WorkflowStartBatch => "WORKFLOW_START_BATCH",
        LostCallSubtag::Signal => "SIGNAL",
        LostCallSubtag::SignalOrStart => "SIGNAL_OR_START",
        LostCallSubtag::TaskRerun => "TASK_RERUN",
        LostCallSubtag::WorkflowRerun => "WORKFLOW_RERUN",
    })
}

/// The runs that the lost call text names, and what they are runs of.
///
/// The answer is a dict with the key `kind`:
/// - `"TASK"`: `runs` (run ids in call order) and `task_name`;
/// - `"WORKFLOW"`: `runs`, `workflow_name`, `version` and `form`
///   (`"GRAPH"` or `"DURABLE_FUNCTION"`);
/// - `"SIGNAL_TARGET"`: `runs` (the run that the signal named); the call
///   holds no definition of that run.
#[pyfunction]
pub fn lost_call_runs<'py>(py: Python<'py>, text: &str) -> PyResult<Bound<'py, PyDict>> {
    let found = runs_of_text(text).map_err(|e| text_form_err(&e))?;
    let answer = PyDict::new(py);
    match found {
        LostCallRuns::Task { runs, task_name } => {
            answer.set_item(
                "runs",
                runs.iter().map(|run| run.uuid()).collect::<Vec<_>>(),
            )?;
            set_definition(&answer, &RunDefinition::Task { task_name })?;
        }
        LostCallRuns::Workflow { runs, definition } => {
            if matches!(definition, RunDefinition::Task { .. }) {
                return Err(PyValueError::new_err(
                    "TEXT_FORM_MALFORMED|a lost workflow call names a task definition",
                ));
            }
            answer.set_item(
                "runs",
                runs.iter().map(|run| run.uuid()).collect::<Vec<_>>(),
            )?;
            set_definition(&answer, &definition)?;
        }
    }
    Ok(answer)
}

#[pyfunction]
pub fn lost_call_parse<'py>(
    py: Python<'py>,
    text: &str,
) -> PyResult<(&'static str, Bound<'py, PyDict>)> {
    let subtag = lost_call_subtag(text)?;
    let runs = lost_call_runs(py, text)?;
    Ok((subtag, runs))
}

#[pyfunction]
pub fn schedule_fire_times(
    pattern_json: &str,
    time_zone: &str,
    start_micros: i64,
    end_micros: i64,
    limit: usize,
) -> PyResult<Vec<i64>> {
    let pattern = parse_schedule_pattern(pattern_json).map_err(|err| {
        PyValueError::new_err(format!("TEXT_FORM_MALFORMED|invalid pattern: {err}"))
    })?;
    let start = timestamp_from_micros("start", start_micros)?;
    let end = timestamp_from_micros("end", end_micros)?;
    let times = fire_times_between(&pattern, time_zone, start, end, limit)
        .map_err(|e| fire_times_err(&e))?;
    Ok(times.into_iter().map(|t| t.timestamp_micros()).collect())
}

/// Refuses the graph blueprint data `text` when one of its fields does not fit
/// the form. A text above the bound of the core passes: the check refuses it
/// with `GRAPH_TOO_LARGE`.
///
/// Errors: `ValueError` with the path of the field.
#[pyfunction]
pub fn parse_graph_blueprint_data(text: &str) -> PyResult<()> {
    match BuilderAnswer::of_data(text) {
        Ok(BuilderAnswer::Graph(_) | BuilderAnswer::DataTooLong { .. }) => Ok(()),
        Err(refused) => Err(PyValueError::new_err(refused.to_string())),
    }
}

struct PyResetOutcome(Result<InstallationReset, ResetInstallationError>);

impl<'py> IntoPyObject<'py> for PyResetOutcome {
    type Target = PyDict;
    type Output = Bound<'py, PyDict>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let d = PyDict::new(py);
        match self.0 {
            Ok(InstallationReset::Reset { previous, current }) => {
                d.set_item("kind", "RESET")?;
                d.set_item("previous", previous.as_uuid())?;
                d.set_item("current", current.as_uuid())?;
            }
            Ok(InstallationReset::CurrentDiffers { stored }) => {
                d.set_item("kind", "CURRENT_DIFFERS")?;
                d.set_item("stored", stored.as_uuid())?;
            }
            Ok(InstallationReset::NotRecorded) => {
                d.set_item("kind", "NOT_RECORDED")?;
            }
            Ok(InstallationReset::NoInstallationTable) => {
                d.set_item("kind", "NO_INSTALLATION_TABLE")?;
            }
            Err(err) => {
                let kind = match err.state_after() {
                    ResetAfterFailure::NothingChanged => "FAILED",
                    ResetAfterFailure::MayHaveCommitted => "OUTCOME_UNKNOWN",
                };
                d.set_item("kind", kind)?;
                d.set_item("message", err.to_string())?;
                if let Some(code) = err.code() {
                    d.set_item("code", code)?;
                }
            }
        }
        Ok(d)
    }
}

fn connect_inputs_of(database_config: &Bound<'_, PyDict>) -> PyResult<ConnectInputs> {
    let settings = parse_database_settings(database_config)?;
    ConnectInputs::parse(&settings, PoolProfile::Producer)
        .map_err(|err| PyValueError::new_err(err.to_string()))
}

#[pyfunction]
pub fn reset_installation_async<'py>(
    py: Python<'py>,
    database_config: &Bound<'py, PyDict>,
    current_id: Uuid,
) -> PyResult<Bound<'py, PyAny>> {
    let inputs = connect_inputs_of(database_config)?;
    let core = core_for_call(py).map_err(refusal_error)?;
    let id = InstallationId::from_uuid(current_id);
    call_async(
        py,
        core,
        "reset_installation_async",
        CallKind::Write,
        async move { PyResetOutcome(reset_installation(&inputs, id, ClientFamily::Python).await) },
    )
}

#[pyfunction]
pub fn reset_installation_blocking(
    py: Python<'_>,
    database_config: &Bound<'_, PyDict>,
    current_id: Uuid,
    host_loop_running: bool,
) -> PyResult<Py<PyAny>> {
    catch_defect(py, CoreComponent::ClientHandle, || {
        let form = match host_loop_running {
            true => CallForm::Blocking(HostLoopOnThread::LoopRuns),
            false => CallForm::Blocking(HostLoopOnThread::NoLoop),
        };
        if let Err(cause) = check_call_guards(GuardFacts::of_calling_thread(), form) {
            HorsiesDefect {
                subject: DefectSubject::Component(CoreComponent::ClientHandle),
                cause,
            }
            .raise();
        }
        Ok(())
    })?;
    let inputs = connect_inputs_of(database_config)?;
    let core = core_for_call(py).map_err(refusal_error)?;
    let id = InstallationId::from_uuid(current_id);
    call_blocking(
        py,
        core,
        "reset_installation_blocking",
        CallKind::Write,
        async move { PyResetOutcome(reset_installation(&inputs, id, ClientFamily::Python).await) },
    )
}

/// Convert a `serde_json::Value` directly into Python objects without a JSON text round-trip.
pub(crate) fn json_value_to_py<'py>(
    py: Python<'py>,
    value: &serde_json::Value,
) -> PyResult<Bound<'py, PyAny>> {
    match value {
        serde_json::Value::Null => Ok(py.None().into_bound(py)),
        serde_json::Value::Bool(b) => Ok(b.into_pyobject(py)?.to_owned().into_any()),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(i.into_pyobject(py)?.into_any())
            } else if let Some(u) = n.as_u64() {
                Ok(u.into_pyobject(py)?.into_any())
            } else if let Some(f) = n.as_f64() {
                Ok(f.into_pyobject(py)?.into_any())
            } else {
                Err(PyValueError::new_err("unrepresentable JSON number"))
            }
        }
        serde_json::Value::String(s) => Ok(s.into_pyobject(py)?.into_any()),
        serde_json::Value::Array(items) => {
            let list = PyList::empty(py);
            for item in items {
                list.append(json_value_to_py(py, item)?)?;
            }
            Ok(list.into_any())
        }
        serde_json::Value::Object(map) => {
            let dict = PyDict::new(py);
            for (k, v) in map {
                dict.set_item(k, json_value_to_py(py, v)?)?;
            }
            Ok(dict.into_any())
        }
    }
}

/// Parse a JSON string in Rust directly into Python objects without Python `json.loads`.
#[pyfunction]
pub fn parse_json_value<'py>(py: Python<'py>, text: &str) -> PyResult<Bound<'py, PyAny>> {
    let value: serde_json::Value =
        serde_json::from_str(text).map_err(|e| PyValueError::new_err(e.to_string()))?;
    json_value_to_py(py, &value)
}

/// Register all pure helpers on the `_core` module.
pub fn add_pure(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(build_text, module)?)?;
    module.add_function(wrap_pyfunction!(parse_task_run_id, module)?)?;
    module.add_function(wrap_pyfunction!(format_task_run_id, module)?)?;
    module.add_function(wrap_pyfunction!(parse_workflow_run_id, module)?)?;
    module.add_function(wrap_pyfunction!(format_workflow_run_id, module)?)?;
    module.add_function(wrap_pyfunction!(parse_quarantine_id, module)?)?;
    module.add_function(wrap_pyfunction!(format_quarantine_id, module)?)?;
    module.add_function(wrap_pyfunction!(parse_worker_id, module)?)?;
    module.add_function(wrap_pyfunction!(format_worker_id, module)?)?;
    module.add_function(wrap_pyfunction!(parse_child_process_incident_id, module)?)?;
    module.add_function(wrap_pyfunction!(format_child_process_incident_id, module)?)?;
    module.add_function(wrap_pyfunction!(parse_feed_position, module)?)?;
    module.add_function(wrap_pyfunction!(format_feed_position, module)?)?;
    module.add_function(wrap_pyfunction!(parse_change_token, module)?)?;
    module.add_function(wrap_pyfunction!(read_change_token, module)?)?;
    module.add_function(wrap_pyfunction!(format_state_change_token, module)?)?;
    module.add_function(wrap_pyfunction!(format_published_change_token, module)?)?;
    module.add_function(wrap_pyfunction!(parse_page_cursor, module)?)?;
    module.add_function(wrap_pyfunction!(parse_deferred_call, module)?)?;
    module.add_function(wrap_pyfunction!(held_call_id, module)?)?;
    module.add_function(wrap_pyfunction!(lost_call_subtag, module)?)?;
    module.add_function(wrap_pyfunction!(lost_call_runs, module)?)?;
    module.add_function(wrap_pyfunction!(lost_call_parse, module)?)?;
    module.add_function(wrap_pyfunction!(parse_json_value, module)?)?;
    module.add_function(wrap_pyfunction!(schedule_fire_times, module)?)?;
    module.add_function(wrap_pyfunction!(parse_graph_blueprint_data, module)?)?;
    module.add_function(wrap_pyfunction!(reset_installation_async, module)?)?;
    module.add_function(wrap_pyfunction!(reset_installation_blocking, module)?)?;
    Ok(())
}
