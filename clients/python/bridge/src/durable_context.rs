//! `CoreDurableContext` and `CoreStepTx`: PyO3 handles for durable workflow
//! wake-ups and database step SQL statements.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use horsies_core::db::CommandCount;
use horsies_core::host::{
    DurableContextHandle, HookSubject, StepParam, StepRow, StepStatement, StepStatementFailure,
    StepStatementOutcome, StepStatementRefusal, StepValue, WorkflowRunOrigin,
};
use horsies_core::operations::wire::{WireCall, WireReply};
use horsies_core::refusal::{CoreComponent, RunId};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyString, PyTuple};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

use crate::attempt::PyWireReply;
use crate::bridge::blocking::{call_blocking_within, BlockingBound};
use crate::bridge::completion_queue::call_async;
use crate::bridge::CallKind;
use crate::defect::{catch_defect, custom_defect_py_err};
use crate::errors::refusal_error;
use crate::process_core::core_for_call;

/// Durable workflow context handle passed to a Python durable body.
#[pyclass(module = "horsies._core", frozen)]
pub struct CoreDurableContext {
    handle: DurableContextHandle,
}

impl CoreDurableContext {
    pub fn new(handle: DurableContextHandle) -> Self {
        Self { handle }
    }
}

#[pymethods]
impl CoreDurableContext {
    /// The UUID of the workflow run of this wake-up, as text.
    #[getter]
    fn workflow_run_id(&self) -> String {
        self.handle.workflow_run_id().to_string()
    }

    /// Whether the body runs in a replay test, which changes nothing.
    #[getter]
    fn is_replay_test(&self) -> bool {
        self.handle.is_replay_test()
    }

    #[getter]
    fn input_bytes<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.handle.facts().input)
    }

    #[getter]
    fn origin<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        workflow_origin_to_py(py, &self.handle.facts().origin)
    }

    #[getter]
    fn root_origin<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        workflow_origin_to_py(py, &self.handle.facts().root_origin)
    }

    fn dispatch_wire_async<'py>(
        &self,
        py: Python<'py>,
        meta: &[u8],
        values: &[u8],
    ) -> PyResult<Bound<'py, PyAny>> {
        let core = core_for_call(py).map_err(refusal_error)?;
        let handle = self.handle.clone();
        let call = WireCall {
            meta: meta.to_vec(),
            values: values.to_vec(),
        };
        call_async(
            py,
            core,
            "CoreDurableContext.dispatch_wire_async",
            CallKind::Write,
            async move { PyWireReply(handle.dispatch_wire_bytes(call).await) },
        )
    }

    fn dispatch_wire_blocking(
        &self,
        py: Python<'_>,
        meta: &[u8],
        values: &[u8],
    ) -> PyResult<Py<PyAny>> {
        let core = core_for_call(py).map_err(refusal_error)?;
        let handle = self.handle.clone();
        let call = WireCall {
            meta: meta.to_vec(),
            values: values.to_vec(),
        };
        call_blocking_within(
            py,
            core,
            "CoreDurableContext.dispatch_wire_blocking",
            CallKind::Write,
            BlockingBound::UntilTheOperationEnds,
            async move { PyWireReply(handle.dispatch_wire_bytes(call).await) },
        )
    }

    fn segment_steps_left<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyTuple>> {
        catch_defect(py, CoreComponent::DurableContext, || {
            let reply = self.handle.segment_steps_left_wire();
            PyWireReply(reply).into_pyobject(py)
        })
    }

    fn new_segment<'py>(
        &self,
        py: Python<'py>,
        meta: &[u8],
        values: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, PyTuple>> {
        let values_vec = if let Ok(owned) = values.cast::<crate::encode::EncodedBytes>() {
            owned
                .get()
                .take_vec()
                .ok_or_else(|| PyValueError::new_err("EncodedBytes values was already consumed"))?
        } else if let Ok(bytes) = values.cast::<PyBytes>() {
            bytes.as_bytes().to_vec()
        } else {
            return Err(PyValueError::new_err(
                "new_segment values must be bytes or _EncodedBytes",
            ));
        };
        catch_defect(py, CoreComponent::DurableContext, || {
            // `horsies_core::operations::wire::WireCall` owns `meta: Vec<u8>` (~80 B).
            // The large `values` payload moves out of `_EncodedBytes` with zero copy.
            let call = WireCall {
                meta: meta.to_vec(),
                values: values_vec,
            };
            let reply = self.handle.new_segment_wire(&call);
            PyWireReply(reply).into_pyobject(py)
        })
    }
}

/// The origin of a workflow run as the dict that `horsies.core.events_conv.decode_origin_dict` reads.
pub(crate) fn workflow_origin_to_py<'py>(
    py: Python<'py>,
    origin: &WorkflowRunOrigin,
) -> PyResult<Bound<'py, PyDict>> {
    let d = PyDict::new(py);
    match origin {
        WorkflowRunOrigin::SentByCaller => {
            d.set_item(pyo3::intern!(py, "kind"), "SENT_BY_CALLER")?;
        }
        WorkflowRunOrigin::ScheduledFire {
            schedule,
            fire_time,
        } => {
            d.set_item(pyo3::intern!(py, "kind"), "SCHEDULED_FIRE")?;
            d.set_item(pyo3::intern!(py, "schedule"), schedule)?;
            d.set_item(
                pyo3::intern!(py, "fire_time_us"),
                fire_time.timestamp_micros(),
            )?;
        }
        WorkflowRunOrigin::SentByRun { run, step } => {
            d.set_item(pyo3::intern!(py, "kind"), "SENT_BY_RUN")?;
            d.set_item(pyo3::intern!(py, "run_id"), run.uuid().to_string())?;
            let run_kind = match run {
                RunId::Task(_) => "TASK",
                RunId::Workflow(_) => "WORKFLOW",
            };
            d.set_item(pyo3::intern!(py, "run_kind"), run_kind)?;
            d.set_item(pyo3::intern!(py, "step"), *step)?;
        }
        // The source of a workflow run's rerun (origin 4) is a workflow run:
        // its column is `rerun_of_workflow_run_id`.
        WorkflowRunOrigin::RerunOf { source } => {
            d.set_item(pyo3::intern!(py, "kind"), "RERUN_OF")?;
            d.set_item(pyo3::intern!(py, "source_id"), source.to_string())?;
            // A workflow run is rerun from a workflow run: the origin of a run of a durable function names no run kind.
            d.set_item(pyo3::intern!(py, "source_kind"), "WORKFLOW")?;
        }
        WorkflowRunOrigin::EndHookOf { run, subject } => {
            d.set_item(pyo3::intern!(py, "kind"), "END_HOOK_OF")?;
            d.set_item(pyo3::intern!(py, "run_id"), run.to_string())?;
            match subject {
                HookSubject::RunEnd => d.set_item(pyo3::intern!(py, "step"), py.None())?,
                HookSubject::StepEnd { step } => d.set_item(pyo3::intern!(py, "step"), *step)?,
            }
        }
    }
    Ok(d)
}

/// Request sent from a Python database step body to its open `DatabaseStepTx`.
pub enum StepTxMsg {
    Statement {
        statement: StepStatement,
        reply: oneshot::Sender<StepStatementOutcome>,
    },
    CallerWire {
        call: WireCall,
        reply: oneshot::Sender<WireReply>,
    },
}

/// Handle passed to a Python database step body to execute SQL statements and
/// caller-transaction operations inside the step's active transaction
/// (`DatabaseStepTx`).
#[pyclass(module = "horsies._core", frozen)]
pub struct CoreStepTx {
    sender: mpsc::Sender<StepTxMsg>,
}

impl CoreStepTx {
    pub fn pair() -> (Self, mpsc::Receiver<StepTxMsg>) {
        let (sender, receiver) = mpsc::channel(1);
        (Self { sender }, receiver)
    }
}

struct PyStepOutcome(StepStatementOutcome);

impl<'py> IntoPyObject<'py> for PyStepOutcome {
    type Target = PyDict;
    type Output = Bound<'py, PyDict>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        step_outcome_to_py(py, self.0)
    }
}

enum StepCallerWireFailure {
    Closed,
    Dropped,
}

struct PyStepCallerReply(Result<WireReply, StepCallerWireFailure>);

impl<'py> IntoPyObject<'py> for PyStepCallerReply {
    type Target = PyTuple;
    type Output = Bound<'py, PyTuple>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyTuple>> {
        match self.0 {
            Ok(reply) => PyWireReply(reply).into_pyobject(py),
            Err(StepCallerWireFailure::Closed) => Err(custom_defect_py_err(
                py,
                "DatabaseStepTask.tx",
                "no open database step transaction",
            )),
            Err(StepCallerWireFailure::Dropped) => Err(custom_defect_py_err(
                py,
                "DatabaseStepTask.tx",
                "the step caller wire channel closed before it answered",
            )),
        }
    }
}

#[pymethods]
impl CoreStepTx {
    fn execute_statement_async<'py>(
        &self,
        py: Python<'py>,
        sql: String,
        params: &Bound<'py, PyList>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let core = core_for_call(py).map_err(refusal_error)?;
        let statement = StepStatement {
            sql,
            params: parse_step_params(params)?,
        };
        let sender = self.sender.clone();
        call_async(
            py,
            core,
            "CoreStepTx.execute_statement_async",
            CallKind::Write,
            async move { PyStepOutcome(send_step_stmt(&sender, statement).await) },
        )
    }

    fn execute_statement_blocking(
        &self,
        py: Python<'_>,
        sql: String,
        params: &Bound<'_, PyList>,
    ) -> PyResult<Py<PyAny>> {
        let core = core_for_call(py).map_err(refusal_error)?;
        let statement = StepStatement {
            sql,
            params: parse_step_params(params)?,
        };
        let sender = self.sender.clone();
        call_blocking_within(
            py,
            core,
            "CoreStepTx.execute_statement_blocking",
            CallKind::Write,
            BlockingBound::UntilTheOperationEnds,
            async move { PyStepOutcome(send_step_stmt(&sender, statement).await) },
        )
    }

    fn run_caller_wire_async<'py>(
        &self,
        py: Python<'py>,
        meta: &[u8],
        values: &[u8],
    ) -> PyResult<Bound<'py, PyAny>> {
        let core = core_for_call(py).map_err(refusal_error)?;
        let call = WireCall {
            meta: meta.to_vec(),
            values: values.to_vec(),
        };
        let sender = self.sender.clone();
        call_async(
            py,
            core,
            "CoreStepTx.run_caller_wire_async",
            CallKind::Write,
            async move { PyStepCallerReply(send_step_caller_wire(&sender, call).await) },
        )
    }

    fn run_caller_wire_blocking(
        &self,
        py: Python<'_>,
        meta: &[u8],
        values: &[u8],
    ) -> PyResult<Py<PyAny>> {
        let core = core_for_call(py).map_err(refusal_error)?;
        let call = WireCall {
            meta: meta.to_vec(),
            values: values.to_vec(),
        };
        let sender = self.sender.clone();
        call_blocking_within(
            py,
            core,
            "CoreStepTx.run_caller_wire_blocking",
            CallKind::Write,
            BlockingBound::UntilTheOperationEnds,
            async move { PyStepCallerReply(send_step_caller_wire(&sender, call).await) },
        )
    }
}

async fn send_step_stmt(
    sender: &mpsc::Sender<StepTxMsg>,
    statement: StepStatement,
) -> StepStatementOutcome {
    let (reply, rx) = oneshot::channel();
    if sender
        .send(StepTxMsg::Statement { statement, reply })
        .await
        .is_err()
    {
        return StepStatementOutcome::Refused(StepStatementRefusal::NoOpenStep);
    }
    match rx.await {
        Ok(outcome) => outcome,
        Err(_) => StepStatementOutcome::Failed(StepStatementFailure::OutcomeUnknown {
            message: "the step statement channel closed before it answered".to_owned(),
        }),
    }
}

async fn send_step_caller_wire(
    sender: &mpsc::Sender<StepTxMsg>,
    call: WireCall,
) -> Result<WireReply, StepCallerWireFailure> {
    let (reply, rx) = oneshot::channel();
    if sender
        .send(StepTxMsg::CallerWire { call, reply })
        .await
        .is_err()
    {
        return Err(StepCallerWireFailure::Closed);
    }
    rx.await.map_err(|_| StepCallerWireFailure::Dropped)
}

fn parse_step_params(list: &Bound<'_, PyList>) -> PyResult<Vec<StepParam>> {
    let mut out = Vec::with_capacity(list.len());
    for item in list.iter() {
        let pair = item
            .cast::<PyTuple>()
            .map_err(|_| PyValueError::new_err("step param must be a (kind, value) tuple"))?;
        if pair.len() != 2 {
            return Err(PyValueError::new_err("step param tuple must have length 2"));
        }
        let kind_item = pair.get_item(0)?;
        let kind_str = kind_item
            .cast::<PyString>()
            .map_err(|_| PyValueError::new_err("step param kind must be str"))?;
        let kind = kind_str.to_str()?;
        let val = pair.get_item(1)?;
        let param = match kind {
            "NULL" => StepParam::Null,
            "TEXT" => StepParam::Text(val.extract()?),
            "BYTES" => {
                let bytes = val
                    .cast::<PyBytes>()
                    .map_err(|_| PyValueError::new_err("BYTES step param must be bytes"))?;
                StepParam::Bytes(bytes.as_bytes().to_vec())
            }
            "INT64" => StepParam::Int64(val.extract()?),
            "FLOAT64" => StepParam::Float64(val.extract()?),
            "BOOL" => StepParam::Bool(val.extract()?),
            "JSON" => StepParam::Json(val.extract()?),
            "TIMESTAMP" => StepParam::Timestamp(val.extract::<DateTime<Utc>>()?),
            "UUID" => StepParam::Uuid(val.extract::<Uuid>()?),
            other => {
                return Err(PyValueError::new_err(format!(
                    "unknown step param kind {other:?}"
                )))
            }
        };
        out.push(param);
    }
    Ok(out)
}

fn step_outcome_to_py<'py>(
    py: Python<'py>,
    outcome: StepStatementOutcome,
) -> PyResult<Bound<'py, PyDict>> {
    let d = PyDict::new(py);
    match outcome {
        StepStatementOutcome::Rows { rows, count } => {
            d.set_item(pyo3::intern!(py, "kind"), "ROWS")?;
            let row_count = match count {
                CommandCount::Rows(rows) => Some(rows),
                CommandCount::NoCount => None,
            };
            d.set_item(pyo3::intern!(py, "row_count"), row_count)?;
            let (py_rows, has_json) = step_rows_to_py_with_flag(py, rows)?;
            d.set_item(pyo3::intern!(py, "rows"), py_rows)?;
            d.set_item(pyo3::intern!(py, "has_json"), has_json)?;
        }
        StepStatementOutcome::Failed(failure) => {
            d.set_item(pyo3::intern!(py, "kind"), "FAILED")?;
            match failure {
                StepStatementFailure::ServerRefused { sqlstate, message } => {
                    d.set_item(pyo3::intern!(py, "failure"), "SERVER_REFUSED")?;
                    d.set_item(pyo3::intern!(py, "sqlstate"), sqlstate)?;
                    d.set_item(pyo3::intern!(py, "message"), message)?;
                }
                StepStatementFailure::NotSent { message } => {
                    d.set_item(pyo3::intern!(py, "failure"), "NOT_SENT")?;
                    d.set_item(pyo3::intern!(py, "message"), message)?;
                }
                StepStatementFailure::OutcomeUnknown { message } => {
                    d.set_item(pyo3::intern!(py, "failure"), "OUTCOME_UNKNOWN")?;
                    d.set_item(pyo3::intern!(py, "message"), message)?;
                }
            }
        }
        StepStatementOutcome::Refused(refusal) => {
            d.set_item(pyo3::intern!(py, "kind"), "REFUSED")?;
            d.set_item(pyo3::intern!(py, "message"), refusal.to_string())?;
            let code = match refusal {
                StepStatementRefusal::NoOpenStep => "NO_OPEN_STEP",
                StepStatementRefusal::TransactionControl { .. } => "TRANSACTION_CONTROL",
                StepStatementRefusal::TransactionAborted { .. } => "TRANSACTION_ABORTED",
                StepStatementRefusal::AnswerTooLarge { .. } => "ANSWER_TOO_LARGE",
                StepStatementRefusal::ColumnTypeNotSupported { .. } => "COLUMN_TYPE_NOT_SUPPORTED",
            };
            d.set_item(pyo3::intern!(py, "refusal"), code)?;
        }
    }
    Ok(d)
}

#[cfg(test)]
fn step_rows_to_py<'py>(py: Python<'py>, rows: Vec<StepRow>) -> PyResult<Bound<'py, PyTuple>> {
    step_rows_to_py_with_flag(py, rows).map(|(py_rows, _)| py_rows)
}

fn step_rows_to_py_with_flag<'py>(
    py: Python<'py>,
    rows: Vec<StepRow>,
) -> PyResult<(Bound<'py, PyTuple>, bool)> {
    let mut py_rows: Vec<Bound<'py, PyTuple>> = Vec::with_capacity(rows.len());
    let mut cell_buf: Vec<Bound<'py, PyAny>> = Vec::new();
    let mut has_json = false;
    for row in rows {
        cell_buf.clear();
        cell_buf.reserve(row.values.len());
        for cell in row.values {
            let py_cell: Bound<'py, PyAny> = match cell {
                StepValue::Null => py.None().into_bound(py),
                StepValue::Text(s) => s.into_pyobject(py)?.into_any(),
                StepValue::Bytes(b) => PyBytes::new(py, &b).into_any(),
                StepValue::Int64(n) => n.into_pyobject(py)?.into_any(),
                StepValue::Float64(f) => f.into_pyobject(py)?.into_any(),
                StepValue::Bool(b) => b.into_pyobject(py)?.to_owned().into_any(),
                StepValue::Json(j) => {
                    has_json = true;
                    (pyo3::intern!(py, "JSON"), j).into_pyobject(py)?.into_any()
                }
                StepValue::Timestamp(dt) => dt.into_pyobject(py)?.into_any(),
                StepValue::Uuid(u) => u.into_pyobject(py)?.into_any(),
            };
            cell_buf.push(py_cell);
        }
        py_rows.push(PyTuple::new(py, cell_buf.drain(..))?);
    }
    Ok((PyTuple::new(py, py_rows)?, has_json))
}

#[cfg(test)]
mod tests {
    use super::*;
    use horsies_core::host::step_statements::StepStatementFailure;
    use horsies_core::host::StepStatementRefusal;

    #[tokio::test]
    async fn a_dropped_step_statement_reply_is_outcome_unknown_not_no_open_step() {
        let (sender, mut receiver) = CoreStepTx::pair();
        let holder = tokio::spawn(async move {
            let message = receiver.recv().await.expect("the statement message");
            match message {
                StepTxMsg::Statement {
                    statement: _,
                    reply,
                } => drop(reply),
                StepTxMsg::CallerWire { .. } => unreachable!("the test sends a statement"),
            }
        });
        let outcome = send_step_stmt(
            &sender.sender,
            StepStatement {
                sql: "SELECT 1".to_owned(),
                params: Vec::new(),
            },
        )
        .await;
        holder.await.expect("the test holder ends");
        assert!(matches!(
            outcome,
            StepStatementOutcome::Failed(StepStatementFailure::OutcomeUnknown { .. })
        ));
    }

    #[tokio::test]
    async fn a_closed_step_channel_is_no_open_step() {
        let (sender, receiver) = CoreStepTx::pair();
        drop(receiver);
        let outcome = send_step_stmt(
            &sender.sender,
            StepStatement {
                sql: "SELECT 1".to_owned(),
                params: Vec::new(),
            },
        )
        .await;
        assert!(matches!(
            outcome,
            StepStatementOutcome::Refused(StepStatementRefusal::NoOpenStep)
        ));
    }

    #[test]
    fn f_i06_parse_step_params_allocates_no_kind_strings() {
        Python::initialize();
        Python::attach(|py| {
            const PARAMS: usize = 20;
            let list = PyList::empty(py);
            for i in 0..PARAMS {
                list.append(("INT64", i as i64)).expect("append param");
            }
            let (parsed, stats) =
                crate::efficiency_counts::measure_allocs(|| parse_step_params(&list));
            assert_eq!(parsed.expect("parse params").len(), PARAMS);
            // Only 1 Vec<StepParam> allocation is needed; extracting kind: String adds 20 heap allocs.
            assert!(
                stats.allocs <= 2,
                "F-I06: parse_step_params made {} Rust heap allocs for {} INT64 params (expected <= 2)",
                stats.allocs,
                PARAMS
            );
        });
    }

    #[test]
    fn f_i06_step_rows_to_py_builds_tuples_not_lists() {
        Python::initialize();
        Python::attach(|py| {
            let rows = vec![StepRow {
                values: vec![StepValue::Int64(1), StepValue::Bool(true)],
            }];
            let py_rows = step_rows_to_py(py, rows).expect("convert rows");
            assert!(
                py_rows.as_any().is_instance_of::<PyTuple>(),
                "F-I06: step_rows_to_py returns PyList instead of PyTuple (forces Python copy in _unwrap_step_outcome)"
            );
        });
    }
}
