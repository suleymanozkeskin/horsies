//! Child process entry (`serve_child_blocking`) and `CoreHostLoop` wrapping
//! `horsies_core::host::{run_child_host, HostLoop}`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::ffi::OsString;
use std::sync::Arc;

use horsies_core::host::{
    child_mode, run_child_host, AppCode, BodyScopeSource, ChildApp, ChildArgs, ChildHostFacts,
    ChildLogSetup, ChildMode, EventHandlerSet, EventLoopWatch, HandlerChildApp, HandlerSpanSource,
    HostCoreState, HostCoreStop, HostCoreWatch, HostLoop, LoopSpanDefect, CHILD_MODE_ARGUMENT,
};
use horsies_core::process_exit::{ExitDrain, ProcessExit};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList};
use uuid::Uuid;

use crate::app_code::{
    add_py_notice_handler, parse_app_code, parse_child_start_hooks, EventLoopSlot,
};
use crate::parse_config::req_list;
use crate::process_core::{pure_call_refusal, CallRefusal};

fn span_err(err: LoopSpanDefect) -> PyErr {
    PyRuntimeError::new_err(err.to_string())
}

/// Event loop watchdog handle driven from the Python child's `asyncio` loop.
#[pyclass(module = "horsies._core", frozen)]
pub struct CoreHostLoop {
    inner: Arc<HostLoop>,
}

impl CoreHostLoop {
    pub fn inner(&self) -> Arc<HostLoop> {
        Arc::clone(&self.inner)
    }
}

#[pymethods]
impl CoreHostLoop {
    #[new]
    fn new() -> Self {
        Self {
            inner: Arc::new(HostLoop::new()),
        }
    }

    fn turned(&self) -> PyResult<()> {
        self.inner.turned().map_err(span_err)
    }

    fn hold(&self, task_id: Uuid) {
        self.inner.hold(task_id);
    }

    fn release(&self) {
        self.inner.release();
    }

    fn enter_end_path(&self) -> PyResult<()> {
        self.inner.enter_end_path().map_err(span_err)
    }

    fn leave_end_path(&self) -> PyResult<()> {
        self.inner.leave_end_path().map_err(span_err)
    }

    fn enter_user_code(&self) -> PyResult<()> {
        self.inner.enter_user_code().map_err(span_err)
    }

    fn leave_user_code(&self) -> PyResult<()> {
        self.inner.leave_user_code().map_err(span_err)
    }
}

fn build_child_args(socket_fd: i32, worker_pid: u32) -> PyResult<ChildArgs> {
    let args = [
        OsString::from("horsies-child"),
        OsString::from(CHILD_MODE_ARGUMENT),
        OsString::from(socket_fd.to_string()),
        OsString::from(worker_pid.to_string()),
    ];
    match child_mode(args) {
        ChildMode::Child(parsed) => Ok(parsed),
        ChildMode::BadArguments(err) => Err(PyValueError::new_err(err.to_string())),
        ChildMode::Worker => Err(PyValueError::new_err("child_mode returned Worker")),
    }
}

fn parse_notice_handlers(list: &Bound<'_, PyList>) -> PyResult<EventHandlerSet> {
    let mut set = EventHandlerSet::new();
    for item in list.iter() {
        let (name, handler): (String, Py<PyAny>) = item.extract()?;
        add_py_notice_handler(&mut set, name, handler)
            .map_err(|err| PyValueError::new_err(err.to_string()))?;
    }
    Ok(set)
}

fn read_host_core_state() -> HostCoreState {
    match pure_call_refusal() {
        None => HostCoreState::Running,
        Some(CallRefusal::Stopped(report)) => HostCoreState::Stopped(HostCoreStop {
            subject: report.subject,
            cause: report.cause,
        }),
        Some(CallRefusal::ForkedAfterStart { core_pid, this_pid }) => {
            HostCoreState::Stopped(HostCoreStop {
                subject: "process".to_owned(),
                cause: format!(
                    "forked after core start (core pid {core_pid}, child pid {this_pid})"
                ),
            })
        }
        Some(CallRefusal::StartFailed(fail)) => HostCoreState::Stopped(HostCoreStop {
            subject: "core".to_owned(),
            cause: format!("core start failed: {fail:?}"),
        }),
    }
}

/// Serve as a worker child host on the calling thread (blocking until stop or exit).
/// Releases the GIL while the core child host runs.
#[pyfunction]
#[pyo3(signature = (socket_fd, worker_pid, code, notice_handlers, host_loop, hostname=None))]
pub fn serve_child_blocking(
    py: Python<'_>,
    socket_fd: i32,
    worker_pid: u32,
    code: &Bound<'_, PyDict>,
    notice_handlers: &Bound<'_, PyList>,
    host_loop: &Bound<'_, CoreHostLoop>,
    hostname: Option<String>,
) -> PyResult<i32> {
    let child_args = build_child_args(socket_fd, worker_pid)?;
    let loop_slot = EventLoopSlot::watched(host_loop.get().inner());
    let code_parts = parse_app_code(py, code, &loop_slot)?;
    let handler_start_hook = parse_child_start_hooks(&req_list(code, "child_start")?, &loop_slot)?;
    let handlers = parse_notice_handlers(notice_handlers)?;
    let host_name =
        hostname.unwrap_or_else(|| gethostname::gethostname().to_string_lossy().into_owned());
    let child_app = ChildApp {
        code: AppCode::new(code_parts),
        host: ChildHostFacts {
            hostname: host_name,
            log_setup: ChildLogSetup::NoSetup,
            body_scope: BodyScopeSource::WorkerSetting,
            handler_child: HandlerChildApp {
                handlers,
                start_hook: handler_start_hook,
                ended_spans: HandlerSpanSource::WorkerSetting,
            },
            event_loop: EventLoopWatch::Host(host_loop.get().inner()),
            exit: ProcessExit::Immediate(ExitDrain::OutputOnly),
            host_core: HostCoreWatch::Host(Arc::new(read_host_core_state)),
        },
    };
    let exit = py.detach(move || run_child_host(child_app, child_args));
    Ok(exit.exit_code())
}
