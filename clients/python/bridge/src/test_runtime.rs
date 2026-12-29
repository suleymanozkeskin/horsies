//! `CoreTestRuntime`: PyO3 wrapper around `perennial_core::testing::TestRuntime`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use perennial_core::catalog::CodeEnum;
use perennial_core::client::{ClientCore, ClientFamily};
use perennial_core::operations::ops::replay_test::{
    ReplayCouldNotTestGroup, ReplayCouldNotTestReason, ReplayQuarantineGroup, ReplayReachedStep,
    ReplayReport,
};
use perennial_core::operations::wire::refusal_record::refusal_record;
use perennial_core::operations::wire::WireCall;
use perennial_core::operations::CallName;
use perennial_core::refusal::{
    CoreComponent, DefectCause, DefectSubject, PerennialDefect, Refusal,
};
use perennial_core::testing::refusal::CreateRefusal;
use perennial_core::testing::{CrashPoint, TestRuntime, TestRuntimeError, TestRuntimeInputs};
use perennial_core::text_forms::WorkflowRunIdText;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList};
use tokio::sync::RwLock;

use crate::app_code::{
    make_async_stand_in, make_blocking_stand_in, make_db_step_stand_in, parse_app_code,
    parse_workflow_code, EventLoopSlot,
};
use crate::defect::custom_defect_py_err;

fn encode_refusal_meta<'py>(
    py: Python<'py>,
    subject: &str,
    refusal: &Refusal,
) -> PyResult<Bound<'py, PyBytes>> {
    let rec = refusal_record(refusal, ClientFamily::Python);
    let bytes = serde_json::to_vec(&rec).map_err(|err| {
        custom_defect_py_err(
            py,
            subject,
            &format!("the refusal record cannot be serialized: {err}"),
        )
    })?;
    Ok(PyBytes::new(py, &bytes))
}
use crate::attempt::PyWireReply;
use crate::bridge::completion_queue::call_async;
use crate::bridge::CallKind;
use crate::client::CoreClient;
use crate::defect::catch_defect;
use crate::errors::refusal_error;
use crate::parse_config::{req_dict, req_list};
use crate::parse_definitions::{
    check_problems_to_py, parse_blueprints, parse_body_scans, parse_declared_definitions,
    parse_host_problems, parse_record_unions,
};
use crate::process_core::core_for_call;

/// Deterministic in-process test runtime backed by a real PostgreSQL test database.
#[pyclass(module = "perennial._core", frozen)]
pub struct CoreTestRuntime {
    slot: Arc<RwLock<Option<TestRuntime>>>,
    loop_slot: EventLoopSlot,
    /// The app client of the runtime.
    client: Arc<ClientCore>,
}

fn runtime_closed_defect() -> ! {
    PerennialDefect {
        subject: DefectSubject::Component(CoreComponent::TestRuntime),
        cause: DefectCause::ClientUsedAfterClose,
    }
    .raise()
}

/// Holds the runtime of `slot` for the length of one call of the runtime;
/// `close` waits for every holder.
///
/// It never waits behind a `close`: a body that a step runs may call the
/// runtime, and the step, for which `close` waits, ends only after that call.
/// A call that comes after `close` was asked is a defect.
fn held_runtime(
    slot: &RwLock<Option<TestRuntime>>,
) -> tokio::sync::RwLockReadGuard<'_, Option<TestRuntime>> {
    slot.try_read()
        .unwrap_or_else(|_close_was_asked| runtime_closed_defect())
}

struct PyCreateOutcome {
    result: Result<TestRuntime, TestRuntimeError>,
    loop_slot: EventLoopSlot,
}

impl<'py> IntoPyObject<'py> for PyCreateOutcome {
    type Target = PyDict;
    type Output = Bound<'py, PyDict>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let d = PyDict::new(py);
        match self.result {
            Ok(rt) => {
                d.set_item("ok", true)?;
                let client = rt.app_arc();
                let py_rt = Py::new(
                    py,
                    CoreTestRuntime {
                        slot: Arc::new(RwLock::new(Some(rt))),
                        loop_slot: self.loop_slot,
                        client,
                    },
                )?;
                d.set_item("runtime", py_rt)?;
            }
            Err(err) => {
                d.set_item("ok", false)?;
                match err.into_refusal() {
                    CreateRefusal::InvalidConfig(invalid) => {
                        d.set_item("kind", "invalid_config")?;
                        d.set_item(
                            "problems",
                            check_problems_to_py(py, invalid.problems.problems())?,
                        )?;
                    }
                    CreateRefusal::Refused(refusal) => {
                        d.set_item("kind", "refused")?;
                        let meta = encode_refusal_meta(py, "CoreTestRuntime.create", &refusal)?;
                        d.set_item("refusal_meta", meta)?;
                    }
                }
            }
        }
        Ok(d)
    }
}

struct PyReplayOutcome(Result<ReplayReport, Refusal>);

impl<'py> IntoPyObject<'py> for PyReplayOutcome {
    type Target = PyDict;
    type Output = Bound<'py, PyDict>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let d = PyDict::new(py);
        match self.0 {
            Ok(report) => {
                d.set_item("ok", true)?;
                d.set_item("tested", report.tested)?;
                d.set_item("not_tested", report.not_tested)?;
                d.set_item("groups", quarantine_groups_to_py(py, &report.groups)?)?;
                d.set_item(
                    "could_not_test",
                    could_not_test_to_py(py, &report.could_not_test)?,
                )?;
            }
            Err(refusal) => {
                d.set_item("ok", false)?;
                let meta = encode_refusal_meta(py, "CoreTestRuntime.replay_test", &refusal)?;
                d.set_item("refusal_meta", meta)?;
            }
        }
        Ok(d)
    }
}

fn quarantine_groups_to_py<'py>(
    py: Python<'py>,
    groups: &[ReplayQuarantineGroup],
) -> PyResult<Bound<'py, PyList>> {
    let out = PyList::empty(py);
    for g in groups {
        let d = PyDict::new(py);
        d.set_item("workflow_name", &g.workflow_name)?;
        d.set_item("workflow_version", g.workflow_version)?;
        d.set_item("first_difference", &g.first_difference)?;
        let runs: Vec<String> = g
            .runs
            .iter()
            .filter_map(|id| WorkflowRunIdText(*id).to_text().ok())
            .collect();
        d.set_item("runs", runs)?;
        d.set_item("total", g.total)?;
        out.append(d)?;
    }
    Ok(out)
}

fn could_not_test_to_py<'py>(
    py: Python<'py>,
    groups: &[ReplayCouldNotTestGroup],
) -> PyResult<Bound<'py, PyList>> {
    let out = PyList::empty(py);
    for g in groups {
        let d = PyDict::new(py);
        d.set_item("workflow_name", &g.workflow_name)?;
        d.set_item("workflow_version", g.workflow_version)?;
        let step_val: Option<u32> = match g.step {
            ReplayReachedStep::NoStepReached => None,
            ReplayReachedStep::Step(s) => Some(s),
        };
        d.set_item("step", step_val)?;
        d.set_item("reason", could_not_test_reason_str(g.reason))?;
        let runs: Vec<String> = g
            .runs
            .iter()
            .filter_map(|id| WorkflowRunIdText(*id).to_text().ok())
            .collect();
        d.set_item("runs", runs)?;
        d.set_item("total", g.total)?;
        out.append(d)?;
    }
    Ok(out)
}

fn could_not_test_reason_str(reason: ReplayCouldNotTestReason) -> &'static str {
    match reason {
        ReplayCouldNotTestReason::NoBodyInThisBuild => "NO_BODY_IN_THIS_BUILD",
        ReplayCouldNotTestReason::ReadFailed => "READ_FAILED",
        ReplayCouldNotTestReason::RunEndedDuringTest => "RUN_ENDED_DURING_TEST",
        ReplayCouldNotTestReason::BodyNewSegmentRefused => "BODY_NEW_SEGMENT_REFUSED",
        ReplayCouldNotTestReason::BodyWorkflowFailed => "BODY_WORKFLOW_FAILED",
        ReplayCouldNotTestReason::BodyCallInvalid => "BODY_CALL_INVALID",
        ReplayCouldNotTestReason::BodyCallDeferred => "BODY_CALL_DEFERRED",
        ReplayCouldNotTestReason::RecordUnreadable => "RECORD_UNREADABLE",
    }
}

fn parse_test_runtime_inputs(
    py: Python<'_>,
    inputs: &Bound<'_, PyDict>,
    loop_slot: &EventLoopSlot,
) -> PyResult<TestRuntimeInputs> {
    let code = parse_app_code(py, &req_dict(inputs, "code")?, loop_slot)?;
    let definitions = parse_declared_definitions(&req_dict(inputs, "definitions")?)?;
    let host_problems = parse_host_problems(&req_list(inputs, "host_problems")?)?;
    let blueprints = parse_blueprints(&req_list(inputs, "blueprints")?)?;
    let body_scans = parse_body_scans(&req_list(inputs, "body_scans")?)?;
    let record_unions = parse_record_unions(&req_list(inputs, "record_unions")?)?;
    Ok(TestRuntimeInputs {
        family: ClientFamily::Python,
        definitions,
        code,
        host_problems,
        blueprints,
        body_scans,
        record_unions,
    })
}

#[pymethods]
impl CoreTestRuntime {
    #[staticmethod]
    #[pyo3(signature = (inputs, url, wake_up_crash_limit=None, give_up_after_micros=None))]
    fn create_async<'py>(
        py: Python<'py>,
        inputs: &Bound<'py, PyDict>,
        url: String,
        wake_up_crash_limit: Option<u32>,
        give_up_after_micros: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let loop_slot = EventLoopSlot::default();
        loop_slot.capture_running(py);
        let rt_inputs = parse_test_runtime_inputs(py, inputs, &loop_slot)?;
        let core = core_for_call(py).map_err(refusal_error)?;
        call_async(
            py,
            core,
            "CoreTestRuntime.create_async",
            CallKind::Write,
            async move {
                let mut builder = TestRuntime::create(rt_inputs, &url);
                if let Some(limit) = wake_up_crash_limit {
                    builder = builder.wake_up_crash_limit(limit);
                }
                if let Some(micros) = give_up_after_micros {
                    builder = builder
                        .give_up_after(perennial_core::client::GiveUpAfter::from_micros(micros));
                }
                let result = Box::pin(std::future::IntoFuture::into_future(builder)).await;
                PyCreateOutcome { result, loop_slot }
            },
        )
    }

    fn app(&self) -> CoreClient {
        CoreClient::new(Arc::clone(&self.client), self.loop_slot.clone())
    }

    fn run_wire_async<'py>(
        &self,
        py: Python<'py>,
        meta: &[u8],
        values: &[u8],
    ) -> PyResult<Bound<'py, PyAny>> {
        self.loop_slot.capture_running(py);
        let core = core_for_call(py).map_err(refusal_error)?;
        let slot = Arc::clone(&self.slot);
        let call = WireCall {
            meta: meta.to_vec(),
            values: values.to_vec(),
        };
        // The calls of the test runtime (a step, a clock move, a fault) are no
        // operations of the client list, so their kind is not read from it:
        // each changes the state of the test database.
        let kind = CallKind::Write;
        call_async(
            py,
            core,
            "CoreTestRuntime.run_wire_async",
            kind,
            async move {
                let guard = held_runtime(&slot);
                let Some(rt) = guard.as_ref() else {
                    runtime_closed_defect()
                };
                PyWireReply(Box::pin(rt.run_wire(call)).await)
            },
        )
    }

    fn crash_at(&self, py: Python<'_>, point: &str) -> PyResult<()> {
        let Some(parsed) = CrashPoint::of_wire_text(point) else {
            return Err(PyValueError::new_err(format!(
                "unknown CrashPoint {point:?}"
            )));
        };
        catch_defect(py, CoreComponent::TestRuntime, || {
            let guard = self
                .slot
                .try_read()
                .unwrap_or_else(|_| runtime_closed_defect());
            let Some(rt) = guard.as_ref() else {
                runtime_closed_defect()
            };
            rt.crash_at(parsed);
            Ok(())
        })
    }

    fn lose_next_reply(&self, py: Python<'_>, call: &str) -> PyResult<()> {
        let Some(parsed) = CallName::ALL
            .iter()
            .copied()
            .find(|c| c.wire_value() == call)
        else {
            return Err(PyValueError::new_err(format!("unknown CallName {call:?}")));
        };
        catch_defect(py, CoreComponent::TestRuntime, || {
            let guard = self
                .slot
                .try_read()
                .unwrap_or_else(|_| runtime_closed_defect());
            let Some(rt) = guard.as_ref() else {
                runtime_closed_defect()
            };
            rt.lose_next_reply(parsed);
            Ok(())
        })
    }

    fn lose_reply_until_give_up(&self, py: Python<'_>, call: &str) -> PyResult<()> {
        let Some(parsed) = CallName::ALL
            .iter()
            .copied()
            .find(|c| c.wire_value() == call)
        else {
            return Err(PyValueError::new_err(format!("unknown CallName {call:?}")));
        };
        catch_defect(py, CoreComponent::TestRuntime, || {
            let guard = self
                .slot
                .try_read()
                .unwrap_or_else(|_| runtime_closed_defect());
            let Some(rt) = guard.as_ref() else {
                runtime_closed_defect()
            };
            rt.lose_reply_until_give_up(parsed);
            Ok(())
        })
    }

    fn with_body(&self, py: Python<'_>, task_name: &str, body: Py<PyAny>) -> PyResult<()> {
        self.loop_slot.capture_running(py);
        catch_defect(py, CoreComponent::TestRuntime, || {
            let guard = self
                .slot
                .try_read()
                .unwrap_or_else(|_| runtime_closed_defect());
            let Some(rt) = guard.as_ref() else {
                runtime_closed_defect()
            };
            let stand_in = make_async_stand_in(body, self.loop_slot.clone());
            rt.with_body(task_name, stand_in)
                .map_err(|err| PyValueError::new_err(err.to_string()))
        })
    }

    fn with_blocking_body(&self, py: Python<'_>, task_name: &str, body: Py<PyAny>) -> PyResult<()> {
        catch_defect(py, CoreComponent::TestRuntime, || {
            let guard = self
                .slot
                .try_read()
                .unwrap_or_else(|_| runtime_closed_defect());
            let Some(rt) = guard.as_ref() else {
                runtime_closed_defect()
            };
            let stand_in = make_blocking_stand_in(body);
            rt.with_blocking_body(task_name, stand_in)
                .map_err(|err| PyValueError::new_err(err.to_string()))
        })
    }

    #[pyo3(signature = (task_name, body, is_blocking=false))]
    fn with_database_step_body(
        &self,
        py: Python<'_>,
        task_name: &str,
        body: Py<PyAny>,
        is_blocking: bool,
    ) -> PyResult<()> {
        self.loop_slot.capture_running(py);
        catch_defect(py, CoreComponent::TestRuntime, || {
            let guard = self
                .slot
                .try_read()
                .unwrap_or_else(|_| runtime_closed_defect());
            let Some(rt) = guard.as_ref() else {
                runtime_closed_defect()
            };
            let stand_in = make_db_step_stand_in(body, is_blocking, self.loop_slot.clone());
            rt.with_database_step_body(task_name, stand_in)
                .map_err(|err| PyValueError::new_err(err.to_string()))
        })
    }

    fn replay_test_async<'py>(
        &self,
        py: Python<'py>,
        max_runs: u32,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.loop_slot.capture_running(py);
        let core = core_for_call(py).map_err(refusal_error)?;
        let slot = Arc::clone(&self.slot);
        call_async(
            py,
            core,
            "CoreTestRuntime.replay_test_async",
            CallKind::Read,
            async move {
                let guard = held_runtime(&slot);
                let Some(rt) = guard.as_ref() else {
                    runtime_closed_defect()
                };
                PyReplayOutcome(Box::pin(rt.replay_test(max_runs)).await)
            },
        )
    }

    fn deploy(&self, py: Python<'_>, workflows: &Bound<'_, PyDict>) -> PyResult<()> {
        self.loop_slot.capture_running(py);
        catch_defect(py, CoreComponent::TestRuntime, || {
            let wf_code = parse_workflow_code(workflows, &self.loop_slot)?;
            let guard = self
                .slot
                .try_read()
                .unwrap_or_else(|_| runtime_closed_defect());
            let Some(rt) = guard.as_ref() else {
                runtime_closed_defect()
            };
            rt.deploy(wf_code);
            Ok(())
        })
    }

    /// The text of the faults that the test armed and that did not happen;
    /// `None` when each one happened, and for a runtime that is closed.
    fn faults_not_met(&self) -> Option<String> {
        let guard = self.slot.try_read().ok()?;
        let faults = guard.as_ref()?.faults_not_met()?;
        Some(faults.to_string())
    }

    fn close_async<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let core = core_for_call(py).map_err(refusal_error)?;
        let slot = Arc::clone(&self.slot);
        call_async(
            py,
            core,
            "CoreTestRuntime.close_async",
            CallKind::Write,
            async move {
                let taken = slot.write().await.take();
                if let Some(rt) = taken {
                    if let Err(err) = rt.close().await {
                        tracing::warn!("test runtime close failed: {err}");
                    }
                }
            },
        )
    }
}
