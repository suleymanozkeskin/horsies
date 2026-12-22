//! `CoreClient`, `CoreStopSignal`, and `check_definitions`: the PyO3 client
//! handle over `horsies_core::client::ClientCore` (supporting both standalone
//! clients and clients borrowed from a live `TestRuntime`).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use horsies_core::check::{
    check_client, check_definitions as core_check_definitions, format_default_line,
    render_live_check_found_problems, render_live_check_not_run, render_live_check_passed,
    render_static_check_passed, render_static_check_refused, CheckExitCode,
    CheckPassed as CoreCheckPassed, CheckReport, CheckReportLine, CheckStream, ClientInputs,
    DefinitionInputs, NotRunCause,
};
use horsies_core::client::{
    check_call_guards, CallForm, CancellationToken, ClientCore, ClientFamily, CloseOutcome,
    GuardFacts, HostLoopOnThread, LogFormat, ServeStopped, WorkerStopCause,
};
use horsies_core::host::AppCode;
use horsies_core::operations::wire::refusal_record::refusal_record;
use horsies_core::operations::wire::{WireCall, WireReply};
use horsies_core::refusal::{CoreComponent, DefectCause, DefectSubject, HorsiesDefect, Refusal};
use horsies_core::testing::TestRuntime;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict};
use tokio::sync::RwLock;

use crate::app_code::{add_py_notice_handler, parse_app_code, EventLoopSlot};
use crate::attempt::PyWireReply;
use crate::bridge::blocking::{call_blocking_within, BlockingBound, SIGNAL_CHECK_SLICE};
use crate::bridge::completion_queue::{call_async, call_service_async};
use crate::bridge::service_run::{run_blocking, StopSignal};
use crate::bridge::{guard, guarded_into_result, wire_call_kind, CallKind};
use crate::caller_tx::{
    run_blocking_statement_on_thread, AsyncPyCallerTransaction, BlockingPyCallerTransaction,
};
use crate::defect::{catch_defect, custom_defect_py_err};
use crate::errors::refusal_error;
use crate::logging::{set_record_output, RecordOutput};
use crate::parse_config::{parse_client_config, req_dict, req_list};
use crate::parse_definitions::{
    check_defaults_to_py, check_problems_to_py, parse_blueprints, parse_body_scans,
    parse_check_problems, parse_declared_definitions, parse_host_problems, parse_record_unions,
    parse_rendered_defaults,
};
use crate::process_core::core_for_call;

/// Stop signal passed to `CoreClient.serve_async` / `serve_blocking`.
#[pyclass(module = "horsies._core", frozen)]
#[derive(Clone)]
pub struct CoreStopSignal {
    token: CancellationToken,
}

#[pymethods]
impl CoreStopSignal {
    #[new]
    fn new() -> Self {
        Self {
            token: CancellationToken::new(),
        }
    }

    fn trigger(&self) {
        self.token.cancel();
    }

    fn is_triggered(&self) -> bool {
        self.token.is_cancelled()
    }
}

/// Target backing a `CoreClient`: either an owned `Arc<ClientCore>` or a live
/// `TestRuntime` slot whose `app()` borrow is used under a shared read lock.
#[derive(Clone)]
pub enum ClientTarget {
    Standalone(Arc<ClientCore>),
    TestRuntime(Arc<RwLock<Option<TestRuntime>>>),
}

/// Client handle backing both `AsyncHorsies` and blocking `Horsies`.
#[pyclass(module = "horsies._core", frozen)]
pub struct CoreClient {
    target: ClientTarget,
    loop_slot: EventLoopSlot,
    /// The client of the app for operations that need the client itself (the
    /// web UI handler): the standalone client, or the app client of the test
    /// runtime.
    web_client: Option<Arc<ClientCore>>,
    /// The format of the log lines that the app chose (`Telemetry.logs`).
    log_format: LogFormat,
}

impl CoreClient {
    pub fn from_test_runtime(
        slot: Arc<RwLock<Option<TestRuntime>>>,
        web_client: Arc<ClientCore>,
        loop_slot: EventLoopSlot,
    ) -> Self {
        let log_format = web_client.log_format();
        Self {
            target: ClientTarget::TestRuntime(slot),
            loop_slot,
            web_client: Some(web_client),
            log_format,
        }
    }

    pub fn standalone_arc(&self) -> Option<Arc<ClientCore>> {
        self.web_client.clone()
    }
}

fn call_form_for_blocking(host_loop_running: bool) -> CallForm {
    match host_loop_running {
        true => CallForm::Blocking(HostLoopOnThread::LoopRuns),
        false => CallForm::Blocking(HostLoopOnThread::NoLoop),
    }
}

fn check_blocking_guards_on_caller(host_loop_running: bool) {
    let form = call_form_for_blocking(host_loop_running);
    if let Err(cause) = check_call_guards(GuardFacts::of_calling_thread(), form) {
        HorsiesDefect {
            subject: DefectSubject::Component(CoreComponent::ClientHandle),
            cause,
        }
        .raise();
    }
}

struct PyServeOutcome(Result<ServeStopped, Refusal>);

impl<'py> IntoPyObject<'py> for PyServeOutcome {
    type Target = PyDict;
    type Output = Bound<'py, PyDict>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let d = PyDict::new(py);
        match self.0 {
            Ok(stopped) => {
                d.set_item("ok", true)?;
                let cause = match stopped.cause {
                    WorkerStopCause::StopSignal => "STOP_SIGNAL",
                    WorkerStopCause::DrainRequest => "DRAIN_REQUEST",
                };
                d.set_item("cause", cause)?;
                d.set_item("stopped_at_us", stopped.stopped_at.timestamp_micros())?;
            }
            Err(refusal) => {
                d.set_item("ok", false)?;
                let rec = refusal_record(&refusal, ClientFamily::Python);
                let bytes = serde_json::to_vec(&rec).map_err(|err| {
                    custom_defect_py_err(
                        py,
                        "CoreClient.serve",
                        &format!("the refusal record cannot be serialized: {err}"),
                    )
                })?;
                d.set_item("refusal_meta", PyBytes::new(py, &bytes))?;
            }
        }
        Ok(d)
    }
}

fn close_outcome_str(outcome: CloseOutcome) -> &'static str {
    match outcome {
        CloseOutcome::NeverConnected => "NEVER_CONNECTED",
        CloseOutcome::AlreadyClosed => "ALREADY_CLOSED",
        CloseOutcome::Closed { .. } => "CLOSED",
    }
}

fn test_runtime_closed_defect() -> ! {
    HorsiesDefect {
        subject: DefectSubject::Component(CoreComponent::TestRuntime),
        cause: DefectCause::ClientUsedAfterClose,
    }
    .raise()
}

type ClientCreateTuple<'py> = (Option<Py<CoreClient>>, Option<Bound<'py, PyDict>>);

#[pymethods]
impl CoreClient {
    #[staticmethod]
    fn create<'py>(
        py: Python<'py>,
        inputs: &Bound<'py, PyDict>,
    ) -> PyResult<ClientCreateTuple<'py>> {
        catch_defect(py, CoreComponent::ClientHandle, || {
            let loop_slot = EventLoopSlot::default();
            let code_parts = parse_app_code(py, &req_dict(inputs, "code")?, &loop_slot)?;
            let codec = code_parts.codec.clone();
            let config = parse_client_config(&req_dict(inputs, "config")?, codec)?;
            let definitions = parse_declared_definitions(&req_dict(inputs, "definitions")?)?;
            let host_problems = parse_host_problems(&req_list(inputs, "host_problems")?)?;
            let blueprints = parse_blueprints(&req_list(inputs, "blueprints")?)?;
            let body_scans = parse_body_scans(&req_list(inputs, "body_scans")?)?;
            let record_unions = parse_record_unions(&req_list(inputs, "record_unions")?)?;
            let checked = check_client(ClientInputs {
                family: ClientFamily::Python,
                config,
                definitions,
                code: AppCode::new(code_parts),
                host_problems,
                blueprints,
                body_scans,
                record_unions,
            });
            match checked {
                Ok(checked_client) => {
                    let core_client = Arc::new(ClientCore::create(checked_client));
                    let log_format = core_client.log_format();
                    let py_client = Py::new(
                        py,
                        CoreClient {
                            target: ClientTarget::Standalone(Arc::clone(&core_client)),
                            loop_slot,
                            web_client: Some(core_client),
                            log_format,
                        },
                    )?;
                    Ok((Some(py_client), None))
                }
                Err(invalid) => {
                    let d = PyDict::new(py);
                    d.set_item(
                        "problems",
                        check_problems_to_py(py, invalid.problems.problems())?,
                    )?;
                    Ok((None, Some(d)))
                }
            }
        })
    }

    fn run_wire_async<'py>(
        &self,
        py: Python<'py>,
        meta: &[u8],
        values: &[u8],
    ) -> PyResult<Bound<'py, PyAny>> {
        self.loop_slot.capture_running(py);
        let core = core_for_call(py).map_err(refusal_error)?;
        let target = self.target.clone();
        let call = WireCall {
            meta: meta.to_vec(),
            values: values.to_vec(),
        };
        let kind = wire_call_kind(py, CoreComponent::ClientHandle, &call)?;
        call_async(py, core, "CoreClient.run_wire_async", kind, async move {
            PyWireReply(dispatch_wire_on_target(target, call, CallForm::Async).await)
        })
    }

    fn run_wire_blocking(
        &self,
        py: Python<'_>,
        meta: &[u8],
        values: &[u8],
        host_loop_running: bool,
    ) -> PyResult<Py<PyAny>> {
        catch_defect(py, CoreComponent::ClientHandle, || {
            check_blocking_guards_on_caller(host_loop_running);
            Ok(())
        })?;
        let core = core_for_call(py).map_err(refusal_error)?;
        let target = self.target.clone();
        let call = WireCall {
            meta: meta.to_vec(),
            values: values.to_vec(),
        };
        let kind = wire_call_kind(py, CoreComponent::ClientHandle, &call)?;
        call_blocking_within(
            py,
            core,
            "CoreClient.run_wire_blocking",
            kind,
            BlockingBound::UntilTheOperationEnds,
            async move {
                PyWireReply(
                    dispatch_wire_on_target(target, call, CallForm::BlockingOnOwnRuntime).await,
                )
            },
        )
    }

    fn run_caller_wire_async<'py>(
        &self,
        py: Python<'py>,
        meta: &[u8],
        values: &[u8],
        driver_runner: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.loop_slot.capture_running(py);
        let event_loop = py.import("asyncio")?.call_method0("get_running_loop")?;
        let core = core_for_call(py).map_err(refusal_error)?;
        let target = self.target.clone();
        let call = WireCall {
            meta: meta.to_vec(),
            values: values.to_vec(),
        };
        let mut tx =
            AsyncPyCallerTransaction::new(event_loop.unbind(), driver_runner.clone().unbind());
        call_async(
            py,
            core,
            "CoreClient.run_caller_wire_async",
            CallKind::Write,
            async move {
                let reply = match target {
                    ClientTarget::Standalone(client) => {
                        client.run_caller_wire(call, &mut tx, CallForm::Async).await
                    }
                    ClientTarget::TestRuntime(slot) => {
                        let guard_rt = slot.read().await;
                        let Some(rt) = guard_rt.as_ref() else {
                            test_runtime_closed_defect()
                        };
                        rt.app()
                            .run_caller_wire(call, &mut tx, CallForm::Async)
                            .await
                    }
                };
                PyWireReply(reply)
            },
        )
    }

    fn run_caller_wire_blocking(
        &self,
        py: Python<'_>,
        meta: &[u8],
        values: &[u8],
        driver_runner: &Bound<'_, PyAny>,
        host_loop_running: bool,
    ) -> PyResult<Py<PyAny>> {
        catch_defect(py, CoreComponent::ClientHandle, || {
            check_blocking_guards_on_caller(host_loop_running);
            Ok(())
        })?;
        let core = core_for_call(py).map_err(refusal_error)?;
        let target = self.target.clone();
        let call = WireCall {
            meta: meta.to_vec(),
            values: values.to_vec(),
        };
        let (mut caller_tx, mut stmt_rx) = BlockingPyCallerTransaction::pair();
        let op = async move {
            let reply = match target {
                ClientTarget::Standalone(client) => {
                    client
                        .run_caller_wire(call, &mut caller_tx, CallForm::BlockingOnOwnRuntime)
                        .await
                }
                ClientTarget::TestRuntime(slot) => {
                    let guard_rt = slot.read().await;
                    let Some(rt) = guard_rt.as_ref() else {
                        test_runtime_closed_defect()
                    };
                    rt.app()
                        .run_caller_wire(call, &mut caller_tx, CallForm::BlockingOnOwnRuntime)
                        .await
                }
            };
            PyWireReply(reply)
        };
        let handle = core.runtime_handle();
        let mut task = handle.spawn(guard(core, "CoreClient.run_caller_wire_blocking", op));
        loop {
            enum PumpStep {
                Stmt(crate::caller_tx::BlockingStmtRequest),
                Finished(Result<crate::bridge::Guarded<PyWireReply>, tokio::task::JoinError>),
                Tick,
            }
            let step = py.detach(|| {
                handle.block_on(async {
                    tokio::select! {
                        biased;
                        maybe_req = stmt_rx.recv() => match maybe_req {
                            Some(req) => PumpStep::Stmt(req),
                            None => PumpStep::Finished((&mut task).await),
                        },
                        joined = &mut task => PumpStep::Finished(joined),
                        () = tokio::time::sleep(SIGNAL_CHECK_SLICE) => PumpStep::Tick,
                    }
                })
            });
            match step {
                PumpStep::Stmt(req) => run_blocking_statement_on_thread(py, driver_runner, req),
                PumpStep::Finished(Ok(guarded)) => {
                    let reply =
                        guarded_into_result(py, "CoreClient.run_caller_wire_blocking", guarded)?;
                    return Ok(reply.into_pyobject(py)?.into_any().unbind());
                }
                PumpStep::Finished(Err(join_err)) => {
                    return catch_defect(py, CoreComponent::ClientHandle, || {
                        panic!("caller wire task ended without outcome: {join_err}")
                    });
                }
                PumpStep::Tick => py.check_signals()?,
            }
        }
    }

    fn register_notice_handler(
        &self,
        py: Python<'_>,
        name: String,
        handler: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        catch_defect(py, CoreComponent::ClientHandle, || {
            let ClientTarget::Standalone(client) = &self.target else {
                HorsiesDefect {
                    subject: DefectSubject::Component(CoreComponent::ClientHandle),
                    cause: DefectCause::NoticeHandlerWithoutWorker,
                }
                .raise()
            };
            let handler_obj = handler.clone().unbind();
            client
                .register_notice_handler(|set| add_py_notice_handler(set, name, handler_obj))
                .map_err(|err| PyValueError::new_err(err.to_string()))
        })
    }

    /// The `Telemetry.logs` of the app: `"TEXT"` or `"JSON"`. A worker child
    /// passes it to `serve_child_blocking`.
    fn log_format(&self) -> &'static str {
        match self.log_format {
            LogFormat::Text => "TEXT",
            LogFormat::Json => "JSON",
        }
    }

    /// Serves the worker of the app. From here on, the core records of the
    /// process go to the output of `Telemetry.logs` ([`RecordOutput`]).
    fn serve_async<'py>(
        &self,
        py: Python<'py>,
        stop_signal: &Bound<'py, CoreStopSignal>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.loop_slot.capture_running(py);
        let core = core_for_call(py).map_err(refusal_error)?;
        set_record_output(RecordOutput::of_format(self.log_format));
        let token = stop_signal.get().token.clone();
        let token_for_stop = token.clone();
        let stop = StopSignal::new(move || token_for_stop.cancel());
        let target = self.target.clone();
        call_service_async(py, core, "CoreClient.serve_async", stop, async move {
            PyServeOutcome(serve_on_target(target, token).await)
        })
    }

    fn serve_blocking(
        &self,
        py: Python<'_>,
        stop_signal: &Bound<'_, CoreStopSignal>,
        host_loop_running: bool,
    ) -> PyResult<Py<PyAny>> {
        catch_defect(py, CoreComponent::ClientHandle, || {
            check_blocking_guards_on_caller(host_loop_running);
            Ok(())
        })?;
        let core = core_for_call(py).map_err(refusal_error)?;
        set_record_output(RecordOutput::of_format(self.log_format));
        let token = stop_signal.get().token.clone();
        let token_for_stop = token.clone();
        let stop = StopSignal::new(move || token_for_stop.cancel());
        let target = self.target.clone();
        run_blocking(py, core, "CoreClient.serve_blocking", &stop, async move {
            PyServeOutcome(serve_on_target(target, token).await)
        })
    }

    fn close_async<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let core = core_for_call(py).map_err(refusal_error)?;
        let target = self.target.clone();
        call_async(
            py,
            core,
            "CoreClient.close_async",
            CallKind::Write,
            async move { close_on_target(target).await },
        )
    }

    fn close_blocking(&self, py: Python<'_>, host_loop_running: bool) -> PyResult<Py<PyAny>> {
        catch_defect(py, CoreComponent::ClientHandle, || {
            check_blocking_guards_on_caller(host_loop_running);
            Ok(())
        })?;
        let core = core_for_call(py).map_err(refusal_error)?;
        let target = self.target.clone();
        call_blocking_within(
            py,
            core,
            "CoreClient.close_blocking",
            CallKind::Write,
            BlockingBound::UntilTheOperationEnds,
            async move { close_on_target(target).await },
        )
    }
}

async fn dispatch_wire_on_target(
    target: ClientTarget,
    call: WireCall,
    form: CallForm,
) -> WireReply {
    match target {
        ClientTarget::Standalone(client) => Box::pin(client.run_wire(call, form)).await,
        ClientTarget::TestRuntime(slot) => {
            let guard_rt = slot.read().await;
            let Some(rt) = guard_rt.as_ref() else {
                test_runtime_closed_defect()
            };
            Box::pin(rt.app().run_wire(call, form)).await
        }
    }
}

async fn serve_on_target(
    target: ClientTarget,
    token: CancellationToken,
) -> Result<ServeStopped, Refusal> {
    match target {
        ClientTarget::Standalone(client) => Box::pin(client.serve(token)).await,
        ClientTarget::TestRuntime(slot) => {
            let guard_rt = slot.read().await;
            let Some(rt) = guard_rt.as_ref() else {
                test_runtime_closed_defect()
            };
            Box::pin(rt.app().serve(token)).await
        }
    }
}

async fn close_on_target(target: ClientTarget) -> &'static str {
    match target {
        ClientTarget::Standalone(client) => close_outcome_str(client.close().await),
        ClientTarget::TestRuntime(slot) => {
            let guard_rt = slot.read().await;
            match guard_rt.as_ref() {
                Some(rt) => close_outcome_str(rt.app().close().await),
                None => "ALREADY_CLOSED",
            }
        }
    }
}

/// Static definitions check without config (`horsies check` / `horsies.check(...)`).
#[pyfunction]
pub fn check_definitions<'py>(
    py: Python<'py>,
    inputs: &Bound<'py, PyDict>,
) -> PyResult<Bound<'py, PyDict>> {
    catch_defect(py, CoreComponent::ClientHandle, || {
        let loop_slot = EventLoopSlot::default();
        let code_parts = parse_app_code(py, &req_dict(inputs, "code")?, &loop_slot)?;
        let code = AppCode::new(code_parts);
        let definitions = parse_declared_definitions(&req_dict(inputs, "definitions")?)?;
        let host_problems = parse_host_problems(&req_list(inputs, "host_problems")?)?;
        let blueprints = parse_blueprints(&req_list(inputs, "blueprints")?)?;
        let body_scans = parse_body_scans(&req_list(inputs, "body_scans")?)?;
        let record_unions = parse_record_unions(&req_list(inputs, "record_unions")?)?;
        let res = core_check_definitions(&DefinitionInputs {
            family: ClientFamily::Python,
            definitions: &definitions,
            code: &code,
            blueprints: &blueprints,
            body_scans: &body_scans,
            record_unions: &record_unions,
            host_problems: &host_problems,
        });
        let d = PyDict::new(py);
        match res {
            Ok(passed) => {
                d.set_item("ok", true)?;
                d.set_item("definitions", passed.definitions)?;
                d.set_item("builders_run", passed.builders_run)?;
                d.set_item(
                    "findings",
                    check_problems_to_py(py, passed.findings.as_slice())?,
                )?;
                d.set_item(
                    "defaults",
                    check_defaults_to_py(py, passed.defaults.as_slice())?,
                )?;
            }
            Err(invalid) => {
                d.set_item("ok", false)?;
                d.set_item(
                    "problems",
                    check_problems_to_py(py, invalid.problems.problems())?,
                )?;
            }
        }
        Ok(d)
    })
}

/// The exit status of a check command that listed `problems` problems that
/// block and `findings` findings that do not: the one closed set of the core
/// (`CheckExitCode`). Pure.
#[pyfunction]
pub fn check_exit_code_of_listed(problems: usize, findings: usize) -> u8 {
    CheckExitCode::of_listed(problems, findings).number()
}

/// The exit status of a live check that could not run: `TRANSIENT_FAULT` or
/// `DEPLOY_REFUSAL`.
///
/// Errors: `ValueError` for another cause.
#[pyfunction]
pub fn check_exit_code_of_not_run(cause: &str) -> PyResult<u8> {
    match cause {
        "TRANSIENT_FAULT" => Ok(CheckExitCode::of_not_run(NotRunCause::TransientFault).number()),
        "DEPLOY_REFUSAL" => Ok(CheckExitCode::of_not_run(NotRunCause::DeployRefusal).number()),
        other => Err(PyValueError::new_err(format!(
            "unknown cause of a check that did not run: {other:?}"
        ))),
    }
}

/// The exit status that the wire text `name` names (`PASSED`, `FINDINGS`,
/// `PROBLEMS`, `TRANSIENT`, `APP_IMPORT_RAISED`, `USAGE_INVALID`).
///
/// Errors: `ValueError` for another text.
#[pyfunction]
pub fn check_exit_code_named(name: &str) -> PyResult<u8> {
    match CheckExitCode::from_text(name) {
        Some(code) => Ok(code.number()),
        None => Err(PyValueError::new_err(format!(
            "unknown check exit code {name:?}"
        ))),
    }
}

fn check_report_to_py<'py>(py: Python<'py>, report: &CheckReport) -> PyResult<Bound<'py, PyDict>> {
    let lines = pyo3::types::PyList::empty(py);
    for line in &report.lines {
        let pair = (line.stream.as_text(), line.text.as_str());
        lines.append(pair)?;
    }
    let d = PyDict::new(py);
    d.set_item("lines", lines)?;
    d.set_item("exit_code", report.exit_code.number())?;
    Ok(d)
}

/// Renders a static `check` report via the core renderer.
#[pyfunction]
#[pyo3(signature = (ok, definitions, builders_run, problems, defaults))]
pub fn render_static_check_report<'py>(
    py: Python<'py>,
    ok: bool,
    definitions: u32,
    builders_run: u32,
    problems: &Bound<'py, pyo3::types::PyList>,
    defaults: &Bound<'py, pyo3::types::PyList>,
) -> PyResult<Bound<'py, PyDict>> {
    let parsed_problems = parse_check_problems(problems)?;
    let report = if ok {
        let mut r = render_static_check_passed(&CoreCheckPassed {
            definitions,
            builders_run,
            findings: parsed_problems,
            defaults: Vec::new(),
        });
        for (subject, option, value) in parse_rendered_defaults(defaults)? {
            r.lines.push(CheckReportLine {
                stream: CheckStream::Stdout,
                text: format_default_line(&subject, &option, &value),
            });
        }
        r
    } else {
        render_static_check_refused(&parsed_problems)
    };
    check_report_to_py(py, &report)
}

/// Renders a `check --live` report via the core renderer, carrying static findings.
#[pyfunction]
#[pyo3(signature = (kind, installation, static_findings, live_problems, error_code=None, error_detail=None))]
pub fn render_live_check_report<'py>(
    py: Python<'py>,
    kind: &str,
    installation: Option<&str>,
    static_findings: &Bound<'py, pyo3::types::PyList>,
    live_problems: &Bound<'py, pyo3::types::PyList>,
    error_code: Option<&str>,
    error_detail: Option<&str>,
) -> PyResult<Bound<'py, PyDict>> {
    let static_core = parse_check_problems(static_findings)?;
    let report = match kind {
        "PASSED" => render_live_check_passed(installation.unwrap_or(""), &static_core),
        "FOUND_PROBLEMS" => {
            let live_core = parse_check_problems(live_problems)?;
            render_live_check_found_problems(installation.unwrap_or(""), &static_core, &live_core)
        }
        "TRANSIENT_FAULT" => render_live_check_not_run(
            &static_core,
            NotRunCause::TransientFault,
            error_code.unwrap_or(""),
            error_detail.unwrap_or(""),
        ),
        "DEPLOY_REFUSAL" => render_live_check_not_run(
            &static_core,
            NotRunCause::DeployRefusal,
            error_code.unwrap_or(""),
            error_detail.unwrap_or(""),
        ),
        other => {
            return Err(PyValueError::new_err(format!(
                "unknown live check report kind {other:?}"
            )))
        }
    };
    check_report_to_py(py, &report)
}

/// The check problems of the pattern texts of code schedules, as `(name, text)`
/// pairs: an empty list when every text parses. Pure.
#[pyfunction]
pub fn schedule_pattern_problems<'py>(
    py: Python<'py>,
    schedules: Vec<(String, String)>,
) -> PyResult<Bound<'py, pyo3::types::PyList>> {
    let problems = horsies_core::check::schedule_pattern_text_problems(schedules);
    check_problems_to_py(py, &problems)
}

/// The stored step-options text of a retry declaration and timeout, from the
/// core writer; none for no retry. Pure.
#[pyfunction]
#[pyo3(signature = (retry, timeout_micros=None))]
pub fn stored_step_options(
    retry: Option<&Bound<'_, pyo3::types::PyDict>>,
    timeout_micros: Option<i64>,
) -> PyResult<Option<String>> {
    crate::parse_definitions::stored_step_options(retry, timeout_micros)
}

/// Silence unused `Duration` import if needed.
const _: fn() -> Duration = || Duration::from_secs(0);
