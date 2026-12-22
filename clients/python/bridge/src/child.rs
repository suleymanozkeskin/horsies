//! Child process entry (`serve_child_blocking`) and `CoreHostLoop` wrapping
//! `horsies_core::host::{run_child_host, HostLoop}`.
//!
//! A worker child writes the log of `Telemetry.logs` of its app
//! ([`start_child_log`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::ffi::OsString;
use std::io::{self, Write};
use std::mem::ManuallyDrop;
use std::num::NonZeroUsize;
use std::os::fd::{FromRawFd, RawFd};
use std::os::unix::net::UnixStream;
use std::sync::Arc;

use horsies_core::host::{
    child_mode, run_child_host, AppCode, BodyScopeSource, ChildApp, ChildArgs, ChildHostFacts,
    ChildLogSetup, ChildMode, EventHandlerSet, EventLoopWatch, HandlerChildApp, HandlerSpanSource,
    HostCoreState, HostCoreStop, HostCoreWatch, HostLoop, HostLoopProgram, LoopSpanDefect,
    CHILD_MODE_ARGUMENT,
};
use horsies_core::process_exit::{ExitDrain, ProcessExit};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList};
use uuid::Uuid;

use crate::app_code::{
    add_py_notice_handler, parse_app_code, parse_child_start_hooks, EventLoopSlot,
};
use crate::logging::{self, set_record_output, RecordOutput};
use crate::parse_config::req_list;
use crate::process_core::{pure_call_refusal, CallRefusal};

fn span_err(err: LoopSpanDefect) -> PyErr {
    PyRuntimeError::new_err(err.to_string())
}

/// The Python object that answers the questions of the core about the loop
/// (`horsies/core/worker/child_loop.py`, `LoopOfTheChild`).
struct PyLoopProgram {
    object: Py<PyAny>,
}

impl PyLoopProgram {
    /// What `call` gives for the object. An exception goes to
    /// `sys.unraisablehook`: a question about the loop never ends the child.
    fn ask<T>(&self, call: impl FnOnce(&Bound<'_, PyAny>) -> PyResult<T>) -> Option<T> {
        Python::try_attach(|py| {
            let object = self.object.bind(py);
            match call(object) {
                Ok(answer) => Some(answer),
                Err(error) => {
                    error.write_unraisable(py, Some(object));
                    None
                }
            }
        })
        .flatten()
    }
}

impl HostLoopProgram for PyLoopProgram {
    fn set_executor_threads(&self, threads: NonZeroUsize) {
        let _set_or_reported = self.ask(|object| {
            object
                .call_method1("set_executor_threads", (threads.get(),))
                .map(drop)
        });
    }

    fn place(&self) -> Option<String> {
        self.ask(|object| object.call_method0("place")?.extract::<Option<String>>())
            .flatten()
    }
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
    /// The loop of `program`, an object with the methods
    /// `set_executor_threads(threads)` and `place()`. With no `program` the
    /// core asks nothing about the loop.
    #[new]
    #[pyo3(signature = (program=None))]
    fn new(program: Option<Py<PyAny>>) -> Self {
        let inner = match program {
            Some(object) => HostLoop::of_program(Arc::new(PyLoopProgram { object })),
            None => HostLoop::new(),
        };
        Self {
            inner: Arc::new(inner),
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

/// The record output of the `Telemetry.logs` text of an app, as
/// `CoreClient.log_format` gives it.
///
/// Errors: `ValueError` for a text other than `"TEXT"` or `"JSON"`.
fn parse_record_output(log_format: &str) -> PyResult<RecordOutput> {
    match log_format {
        "TEXT" => Ok(RecordOutput::PythonLogging),
        "JSON" => Ok(RecordOutput::JsonLines),
        other => Err(PyValueError::new_err(format!(
            "unknown log format {other:?}: expected \"TEXT\" or \"JSON\""
        ))),
    }
}

/// The log of a worker child, set before the child host starts.
///
/// The log bridge of the process starts, and its subscriber becomes the
/// process-global default of this extension, so the records of every thread
/// of the child host reach the output of the child: Python `logging` for
/// `TEXT`, or JSON lines on stderr for `JSON`. A global default set earlier
/// stays. A forwarder that cannot start gives one stderr line, and the child
/// runs with no log: the setup never stops the child.
fn start_child_log(output: RecordOutput) {
    set_record_output(output);
    match logging::started_log() {
        Ok(log) => {
            let _earlier_default_kept =
                tracing::dispatcher::set_global_default(log.dispatch().clone());
        }
        Err(failure) => {
            let _write_failure_ignored = writeln!(
                std::io::stderr(),
                "horsies: the log forwarder of this child could not start: {}",
                failure.cause
            );
        }
    }
}

/// A close-on-exec duplicate of the socket `socket_fd` to the worker. The
/// socket stays open until the duplicate is dropped too.
///
/// Failure exits: the `io::Error` of a number that is no open descriptor, and
/// of a duplicate that the OS refuses. `socket_fd` stays as it was.
fn hold_socket(socket_fd: RawFd) -> io::Result<UnixStream> {
    if socket_fd < 0 {
        return Err(io::Error::from(io::ErrorKind::InvalidInput));
    }
    // SAFETY: the worker gave this process the descriptor of its socket. The
    // stream only borrows it: `ManuallyDrop` never closes it.
    let socket = ManuallyDrop::new(unsafe { UnixStream::from_raw_fd(socket_fd) });
    socket.try_clone()
}

/// Serve as a worker child host on the calling thread (blocking until stop or exit).
/// Releases the GIL while the core child host runs. `log_format` is the
/// `Telemetry.logs` of the app (`"TEXT"` or `"JSON"`): the output of the
/// core records of the child ([`start_child_log`]).
///
/// Errors: `ValueError` for a `log_format` other than `"TEXT"` or `"JSON"`,
/// and for arguments that do not name a child.
#[pyfunction]
#[pyo3(signature = (socket_fd, worker_pid, code, notice_handlers, host_loop, log_format, hostname=None))]
pub fn serve_child_blocking(
    socket_fd: i32,
    worker_pid: u32,
    code: &Bound<'_, PyDict>,
    notice_handlers: &Bound<'_, PyList>,
    host_loop: &Bound<'_, CoreHostLoop>,
    log_format: &str,
    hostname: Option<String>,
) -> PyResult<i32> {
    let py = code.py();
    let output = parse_record_output(log_format)?;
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
    start_child_log(output);
    // The worker kills a child 200 ms after the end of its socket and then
    // reads the signal in place of the exit code. A host that ends at its boot
    // (a start hook failed) closes the socket when it returns, so this
    // duplicate keeps it open for the time of the drain. A socket that is not
    // open has nothing to keep: the host names it.
    let held_socket = hold_socket(socket_fd).ok();
    let exit = py.detach(move || {
        let exit = run_child_host(child_app, child_args);
        // The caller ends the process with `os._exit`: the last records, such
        // as the cause of a start hook that failed, reach their output first.
        logging::drain_before_exit();
        drop(held_socket);
        exit
    });
    Ok(exit.exit_code())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use horsies_core::text_forms::TaskRunIdText;
    use uuid::Uuid;

    use super::*;
    use crate::logging::DrainOutcome;

    /// The environment variable that marks the run of the test in its own
    /// process.
    const CHILD_ENV: &str = "HORSIES_TEST_JSON_CHILD_LOG";

    /// A worker child with JSON lines writes the record of a thread that has
    /// no dispatcher of its own (a thread of the child host) as one JSON line
    /// on stderr. The test runs again in a process of its own: the
    /// process-global default stays out of the test process.
    #[test]
    fn a_json_child_writes_the_record_of_a_thread_with_no_dispatcher_as_a_json_line() {
        const TEST_NAME: &str = "child::tests::a_json_child_writes_the_record_of_a_thread_with_no_dispatcher_as_a_json_line";
        let task_run = Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0002);
        if std::env::var_os(CHILD_ENV).is_some() {
            start_child_log(RecordOutput::JsonLines);
            std::thread::spawn(move || {
                tracing::warn!(
                    target: "horsies.worker",
                    task_run_id = %task_run,
                    "a thread of the child host logs"
                );
            })
            .join()
            .expect("the logging thread ends");
            let log = logging::running_log().expect("the log of the child started");
            assert_eq!(
                log.wait_for_drain(Duration::from_secs(5)),
                DrainOutcome::Drained
            );
            return;
        }
        let output = std::process::Command::new(std::env::current_exe().expect("the test binary"))
            .env(CHILD_ENV, "1")
            .arg("--exact")
            .arg(TEST_NAME)
            .arg("--nocapture")
            .output()
            .expect("the test binary runs again");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "the run in its own process failed: {}\n{stderr}",
            String::from_utf8_lossy(&output.stdout)
        );
        let line = stderr
            .lines()
            .find(|line| line.contains("a thread of the child host logs"))
            .unwrap_or_else(|| panic!("no line of the record: {stderr}"));
        let value: serde_json::Value = serde_json::from_str(line).expect("the line is JSON");
        assert_eq!(value["level"], "WARNING");
        assert_eq!(value["logger"], "horsies.worker");
        let pid = value["process"]
            .as_u64()
            .unwrap_or_else(|| panic!("the process of the line is a number: {value}"));
        assert_ne!(pid, u64::from(std::process::id()), "{value}");
        assert_eq!(
            value["task_run_id"],
            TaskRunIdText(task_run)
                .to_text()
                .expect("a task run id has a text form")
        );
    }

    /// The worker reads the end of the socket only when the duplicate is gone
    /// too.
    #[test]
    fn a_held_socket_stays_open_after_the_child_host_closed_its_own() {
        use std::io::Read;
        use std::os::fd::AsRawFd;

        let (child, mut worker) = UnixStream::pair().expect("a socket pair");
        let held = hold_socket(child.as_raw_fd()).expect("the socket is open");
        drop(child);
        worker
            .set_read_timeout(Some(Duration::from_millis(50)))
            .expect("a read timeout");
        let mut byte = [0_u8; 1];
        let while_held = worker.read(&mut byte);
        assert!(
            matches!(&while_held, Err(error) if error.kind() == io::ErrorKind::WouldBlock),
            "{while_held:?}"
        );
        drop(held);
        assert_eq!(worker.read(&mut byte).expect("the end of the socket"), 0);
    }

    #[test]
    fn a_number_that_is_no_open_descriptor_gives_no_held_socket() {
        assert!(hold_socket(-1).is_err());
        assert!(hold_socket(RawFd::MAX).is_err());
    }

    #[test]
    fn the_log_format_of_a_child_is_text_or_json() {
        assert_eq!(
            parse_record_output("TEXT").ok(),
            Some(RecordOutput::PythonLogging)
        );
        assert_eq!(
            parse_record_output("JSON").ok(),
            Some(RecordOutput::JsonLines)
        );
        assert!(parse_record_output("json").is_err());
    }

    /// The environment variable that marks the TEXT child log test in its
    /// own process.
    const TEXT_CHILD_ENV: &str = "HORSIES_TEST_TEXT_CHILD_LOG";

    /// A worker child with TEXT logging writes the record of a thread of the
    /// child host through its bridge (here to stderr when no Python
    /// interpreter owns the forwarder), as a Python logging line and not as
    /// JSON.
    #[test]
    fn a_text_child_writes_the_record_of_a_thread_with_no_dispatcher_through_its_log_bridge() {
        const TEST_NAME: &str = "child::tests::a_text_child_writes_the_record_of_a_thread_with_no_dispatcher_through_its_log_bridge";
        if std::env::var_os(TEXT_CHILD_ENV).is_some() {
            start_child_log(RecordOutput::PythonLogging);
            std::thread::spawn(move || {
                tracing::warn!(
                    target: "horsies.worker",
                    "a thread of the TEXT child host logs"
                );
            })
            .join()
            .expect("the logging thread ends");
            let log = logging::running_log().expect("the log of the child started");
            assert_eq!(
                log.wait_for_drain(Duration::from_secs(5)),
                DrainOutcome::Drained
            );
            return;
        }
        let output = std::process::Command::new(std::env::current_exe().expect("the test binary"))
            .env(TEXT_CHILD_ENV, "1")
            .arg("--exact")
            .arg(TEST_NAME)
            .arg("--nocapture")
            .output()
            .expect("the test binary runs again");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "the run in its own process failed: {}\n{stderr}",
            String::from_utf8_lossy(&output.stdout)
        );
        assert!(
            stderr.contains("a thread of the TEXT child host logs"),
            "the record of the child-host thread reached no stderr output: {stderr}"
        );
        assert!(
            !stderr.contains("{\"level\":"),
            "the TEXT child wrote a JSON line: {stderr}"
        );
    }
}
