//! `CoreClient`, `CoreStopSignal`, and `check_definitions`: the PyO3 client
//! handle over `perennial_core::client::ClientCore`: a client of its own, or the
//! app client of a test runtime.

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

use perennial_core::catalog::DeployCode;
use perennial_core::check::{
    check_client, check_definitions as core_check_definitions, format_default_line,
    render_live_check_found_problems, render_live_check_not_run, render_live_check_passed,
    render_static_check_passed, render_static_check_refused, CheckExitCode,
    CheckPassed as CoreCheckPassed, CheckReport, CheckReportLine, CheckStream, ClientInputs,
    DefinitionInputs, LostWorkerLine, NotRunCause,
};
use perennial_core::client::{
    check_call_guards, refuse_app_call, CallForm, CallGiveUp, CancellationToken, ClientCore,
    ClientFamily, CloseOutcome, GiveUpAfter, GuardFacts, HostLoopOnThread, LogFormat, ServeStopped,
    WorkerExitCode, WorkerStopCause,
};
use perennial_core::host::AppCode;
use perennial_core::operations::wire::refusal_record::refusal_record;
use perennial_core::operations::wire::WireCall;
use perennial_core::refusal::{CoreComponent, DefectSubject, PerennialDefect, Refusal};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict};

use crate::app_code::{add_py_notice_handler, parse_app_code, EventLoopSlot};
use crate::attempt::PyWireReply;
use crate::bridge::blocking::{call_blocking_within, BlockingBound, SIGNAL_CHECK_SLICE};
use crate::bridge::completion_queue::{
    call_async, call_async_at_once, call_async_unless_full, call_service_async, full_loop,
};
use crate::bridge::service_run::{run_blocking, StopSignal};
use crate::bridge::{guard, guarded_into_result, read_app_call, CallKind};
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
#[pyclass(module = "perennial._core", frozen)]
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

/// Client handle backing both `AsyncPerennial` and blocking `Perennial`.
#[pyclass(module = "perennial._core", frozen)]
pub struct CoreClient {
    /// The client of the app: its own client, or the app client of a test
    /// runtime. A call holds the client, never the test runtime, so the close
    /// of a runtime waits for no call of the app: it closes this client, which
    /// ends the calls in flight and refuses every later one.
    client: Arc<ClientCore>,
    loop_slot: EventLoopSlot,
    /// The bound of the calls of this handle (`with_give_up_after`).
    give_up: CallGiveUp,
}

impl CoreClient {
    /// The handle of `client`, whose loop is the one that `loop_slot` holds.
    pub fn new(client: Arc<ClientCore>, loop_slot: EventLoopSlot) -> Self {
        Self {
            client,
            loop_slot,
            give_up: CallGiveUp::AppDefault,
        }
    }

    /// The client of the app, for an operation that needs the client itself
    /// (the web UI handler).
    pub fn client(&self) -> Arc<ClientCore> {
        Arc::clone(&self.client)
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
        PerennialDefect {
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

/// `(kind, unfinished)`: the count is there for the last kind only.
fn close_outcome_parts(outcome: CloseOutcome) -> (&'static str, Option<usize>) {
    match outcome {
        CloseOutcome::NeverConnected => ("NEVER_CONNECTED", None),
        CloseOutcome::AlreadyClosed => ("ALREADY_CLOSED", None),
        CloseOutcome::Closed => ("CLOSED", None),
        CloseOutcome::ClosedWithWritesUnfinished { unfinished } => {
            ("CLOSED_WITH_WRITES_UNFINISHED", Some(unfinished))
        }
    }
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
                    let client = Arc::new(ClientCore::create(checked_client));
                    let py_client = Py::new(py, CoreClient::new(client, loop_slot))?;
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

    /// The same client with `micros` as the `give_up_after` of its app calls.
    /// It shares the connections, the loop and the close.
    fn with_give_up_after(&self, micros: u64) -> CoreClient {
        CoreClient {
            client: Arc::clone(&self.client),
            loop_slot: self.loop_slot.clone(),
            give_up: CallGiveUp::Own(GiveUpAfter::from_micros(micros)),
        }
    }

    fn run_wire_async<'py>(
        &self,
        py: Python<'py>,
        meta: &[u8],
        values: &[u8],
    ) -> PyResult<Bound<'py, PyAny>> {
        self.loop_slot.capture_running(py)?;
        let core = core_for_call(py).map_err(refusal_error)?;
        let client = self.client();
        let give_up = self.give_up;
        let call = WireCall {
            meta: meta.to_vec(),
            values: values.to_vec(),
        };
        let (call, kind) = read_app_call(py, CoreComponent::ClientHandle, call)?;
        call_async_unless_full(
            py,
            core,
            "CoreClient.run_wire_async",
            (kind, call),
            |call, limit| {
                Some(PyWireReply(refuse_app_call(
                    call,
                    ClientFamily::Python,
                    full_loop(limit),
                )))
            },
            move |call| async move {
                PyWireReply(client.run_app_call_of(call, CallForm::Async, give_up).await)
            },
        )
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
        let client = self.client();
        let give_up = self.give_up;
        let call = WireCall {
            meta: meta.to_vec(),
            values: values.to_vec(),
        };
        let (call, kind) = read_app_call(py, CoreComponent::ClientHandle, call)?;
        call_blocking_within(
            py,
            core,
            "CoreClient.run_wire_blocking",
            kind,
            BlockingBound::UntilTheOperationEnds,
            async move {
                PyWireReply(
                    client
                        .run_app_call_of(call, CallForm::BlockingOnOwnRuntime, give_up)
                        .await,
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
        self.loop_slot.capture_running(py)?;
        let event_loop = py.import("asyncio")?.call_method0("get_running_loop")?;
        let core = core_for_call(py).map_err(refusal_error)?;
        let client = self.client();
        let call = WireCall {
            meta: meta.to_vec(),
            values: values.to_vec(),
        };
        let mut tx =
            AsyncPyCallerTransaction::new(event_loop.unbind(), driver_runner.clone().unbind());
        call_async_at_once(
            py,
            core,
            "CoreClient.run_caller_wire_async",
            CallKind::Write,
            async move { PyWireReply(client.run_caller_wire(call, &mut tx, CallForm::Async).await) },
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
        let client = self.client();
        let call = WireCall {
            meta: meta.to_vec(),
            values: values.to_vec(),
        };
        let (mut caller_tx, mut stmt_rx) = BlockingPyCallerTransaction::pair();
        let op = async move {
            PyWireReply(
                client
                    .run_caller_wire(call, &mut caller_tx, CallForm::BlockingOnOwnRuntime)
                    .await,
            )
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
                // An exception that the driver adapter lets pass (Ctrl-C, an
                // exit, a defect) is the caller's: it leaves the call. The
                // receiver goes with it, so no later statement runs.
                PumpStep::Stmt(req) => run_blocking_statement_on_thread(py, driver_runner, req)?,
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
            let handler_obj = handler.clone().unbind();
            self.client
                .register_notice_handler(|set| add_py_notice_handler(set, name, handler_obj))
                .map_err(|err| PyValueError::new_err(err.to_string()))
        })
    }

    /// The `Telemetry.logs` of the app: `"TEXT"` or `"JSON"`.
    fn log_format(&self) -> &'static str {
        match self.client.log_format() {
            LogFormat::Text => "TEXT",
            LogFormat::Json => "JSON",
        }
    }

    /// What `check` prints about a lost worker of the app; `None` for an app with no worker.
    fn lost_worker_line(&self) -> Option<String> {
        match self.client.lost_worker_line() {
            LostWorkerLine::NoWorker => None,
            LostWorkerLine::Line(text) => Some(text),
        }
    }

    /// The line that `check --live` prints about the oldest open transaction of the server.
    fn oldest_transaction_line_async<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.loop_slot.capture_running(py)?;
        let core = core_for_call(py).map_err(refusal_error)?;
        let client = self.client();
        call_async(
            py,
            core,
            "CoreClient.oldest_transaction_line_async",
            CallKind::Read,
            async move { client.oldest_transaction_line(CallForm::Async).await },
        )
    }

    /// As [`Self::oldest_transaction_line_async`], blocking.
    fn oldest_transaction_line_blocking(
        &self,
        py: Python<'_>,
        host_loop_running: bool,
    ) -> PyResult<Py<PyAny>> {
        catch_defect(py, CoreComponent::ClientHandle, || {
            check_blocking_guards_on_caller(host_loop_running);
            Ok(())
        })?;
        let core = core_for_call(py).map_err(refusal_error)?;
        let client = self.client();
        call_blocking_within(
            py,
            core,
            "CoreClient.oldest_transaction_line_blocking",
            CallKind::Read,
            BlockingBound::UntilTheOperationEnds,
            async move {
                client
                    .oldest_transaction_line(CallForm::BlockingOnOwnRuntime)
                    .await
            },
        )
    }

    /// The findings of the check of the config of the app, as `check_definitions` gives its
    /// findings: `perennial check` lists them.
    fn config_findings<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, pyo3::types::PyList>> {
        check_problems_to_py(py, self.client.config_findings())
    }

    /// Serves the worker of the app. From here on, the core records of the
    /// process go to the output of `Telemetry.logs` ([`RecordOutput`]).
    fn serve_async<'py>(
        &self,
        py: Python<'py>,
        stop_signal: &Bound<'py, CoreStopSignal>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.loop_slot.capture_running(py)?;
        let core = core_for_call(py).map_err(refusal_error)?;
        set_record_output(RecordOutput::of_format(self.client.log_format()));
        let token = stop_signal.get().token.clone();
        let token_for_stop = token.clone();
        let stop = StopSignal::new(move || token_for_stop.cancel());
        let client = self.client();
        call_service_async(py, core, "CoreClient.serve_async", stop, async move {
            PyServeOutcome(client.serve(token).await)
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
        set_record_output(RecordOutput::of_format(self.client.log_format()));
        let token = stop_signal.get().token.clone();
        let token_for_stop = token.clone();
        let stop = StopSignal::new(move || token_for_stop.cancel());
        let client = self.client();
        run_blocking(py, core, "CoreClient.serve_blocking", &stop, async move {
            PyServeOutcome(client.serve(token).await)
        })
    }

    fn close_async<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let core = core_for_call(py).map_err(refusal_error)?;
        let client = self.client();
        call_async(
            py,
            core,
            "CoreClient.close_async",
            CallKind::Write,
            async move { close_outcome_parts(client.close().await) },
        )
    }

    fn close_blocking(&self, py: Python<'_>, host_loop_running: bool) -> PyResult<Py<PyAny>> {
        catch_defect(py, CoreComponent::ClientHandle, || {
            check_blocking_guards_on_caller(host_loop_running);
            Ok(())
        })?;
        let core = core_for_call(py).map_err(refusal_error)?;
        let client = self.client();
        call_blocking_within(
            py,
            core,
            "CoreClient.close_blocking",
            CallKind::Write,
            BlockingBound::UntilTheOperationEnds,
            async move { close_outcome_parts(client.close().await) },
        )
    }
}

/// Static definitions check without config (`perennial check` / `perennial.check(...)`).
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

/// The exit status that the wire text `name` names (`PASSED`, `FINDINGS`,
/// `PROBLEMS`, `DEPLOYMENT_PROBLEM`, `DEPLOYMENT_PROBLEM_MAY_CLEAR`, `TRANSIENT`,
/// `APP_IMPORT_RAISED`, `USAGE_INVALID`, `CHECK_CRASHED`).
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

/// The exit status of a worker that the wire text `name` names in the closed
/// `WorkerExitCode` set of the core (`WORKER_DEFECT`, ...).
///
/// Errors: `ValueError` for another text.
#[pyfunction]
pub fn worker_exit_code_named(name: &str) -> PyResult<i32> {
    match WorkerExitCode::from_text(name) {
        Some(code) => Ok(code.code()),
        None => Err(PyValueError::new_err(format!(
            "unknown worker exit code {name:?}"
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
#[pyo3(signature = (ok, definitions, builders_run, problems, defaults, lost_worker_line))]
pub fn render_static_check_report<'py>(
    py: Python<'py>,
    ok: bool,
    definitions: u32,
    builders_run: u32,
    problems: &Bound<'py, pyo3::types::PyList>,
    defaults: &Bound<'py, pyo3::types::PyList>,
    lost_worker_line: Option<String>,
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
        r.push_lost_worker_line(
            lost_worker_line.map_or(LostWorkerLine::NoWorker, LostWorkerLine::Line),
        );
        r
    } else {
        render_static_check_refused(&parsed_problems)
    };
    check_report_to_py(py, &report)
}

/// Renders a `check --live` report via the core renderer, carrying static findings.
#[pyfunction]
#[pyo3(signature = (kind, installation, oldest_transaction_line, static_findings, live_problems, error_code=None, error_detail=None))]
pub fn render_live_check_report<'py>(
    py: Python<'py>,
    kind: &str,
    installation: Option<&str>,
    oldest_transaction_line: Option<&str>,
    static_findings: &Bound<'py, pyo3::types::PyList>,
    live_problems: &Bound<'py, pyo3::types::PyList>,
    error_code: Option<&str>,
    error_detail: Option<&str>,
) -> PyResult<Bound<'py, PyDict>> {
    let static_core = parse_check_problems(static_findings)?;
    let line_missing = || {
        PyValueError::new_err("a live check that ran has the line of the oldest open transaction")
    };
    let report = match kind {
        "PASSED" => render_live_check_passed(
            installation.unwrap_or(""),
            oldest_transaction_line.ok_or_else(line_missing)?,
            &static_core,
        ),
        "FOUND_PROBLEMS" => {
            let live_core = parse_check_problems(live_problems)?;
            render_live_check_found_problems(
                installation.unwrap_or(""),
                oldest_transaction_line.ok_or_else(line_missing)?,
                &static_core,
                &live_core,
            )
        }
        "TRANSIENT_FAULT" => render_live_check_not_run(
            &static_core,
            NotRunCause::TransientFault,
            error_code.unwrap_or(""),
            error_detail.unwrap_or(""),
        ),
        "DEPLOY_REFUSAL" => {
            let text = error_code.unwrap_or("");
            let code: DeployCode = text.parse().map_err(|_unknown| {
                PyValueError::new_err(format!("unknown deployment code {text:?}"))
            })?;
            render_live_check_not_run(
                &static_core,
                NotRunCause::DeployRefusal(code.cause_passes()),
                text,
                error_detail.unwrap_or(""),
            )
        }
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
    let problems = perennial_core::check::schedule_pattern_text_problems(schedules);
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
