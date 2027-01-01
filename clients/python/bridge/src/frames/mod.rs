//! Preload protocol frame helpers for the Python preload parent process.
//!
//! All task and handler child processes run inside core's `run_child_host`.
//! Only the Linux preload parent reads the initial `InitFrame` and sends
//! `PreloadFrame`s from Python before forking children (before any tokio
//! runtime starts).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Mutex, PoisonError};

use perennial_core::frame_protocol::{
    decode_parent_frame, encode_child_frame, encode_preload_frame, BootDetail, BootErrorName,
    BootFailedFrame, ChildFrame, ChildLogLevel, ChildProgram, DefectExit, EncodedFrame,
    FrameReader, ParentFrame, PreloadFrame, PreloadReason, ProcessId, ReportedBootCause,
    ShortageErrno, BAD_ARGUMENTS_EXIT_CODE, BAD_PARENT_FRAME_EXIT_CODE, BOOT_FAILED_EXIT_CODE,
    CHILD_HOOK_FAILED_EXIT_CODE, CORE_STOPPED_EXIT_CODE, MAX_BODY_BYTES, MAX_META_BYTES,
    PARENT_GONE_EXIT_CODE, PROTOCOL_MISMATCH_EXIT_CODE, PROTOCOL_VERSION,
    REPARENT_FAILED_EXIT_CODE, RUN_LEASE_ENDED_EXIT_CODE, SPAWN_REQUEST_BYTE,
};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict};

use crate::errors::refusal_error;
use crate::process_core::fork_refusal;

/// Protocol constants shared between the preload parent and the worker parent.
#[pyclass(module = "perennial._core", frozen, get_all)]
pub struct ProtocolNumbers {
    protocol_version: u32,
    max_meta_bytes: u32,
    max_body_bytes: u64,
    spawn_request_byte: u8,
    parent_gone_exit_code: i32,
    bad_parent_frame_exit_code: i32,
    bad_arguments_exit_code: i32,
    reparent_failed_exit_code: i32,
    boot_failed_exit_code: i32,
    protocol_mismatch_exit_code: i32,
    core_stopped_exit_code: i32,
    run_lease_ended_exit_code: i32,
    child_hook_failed_exit_code: i32,
}

#[pyfunction]
fn protocol_numbers() -> ProtocolNumbers {
    ProtocolNumbers {
        protocol_version: PROTOCOL_VERSION,
        max_meta_bytes: MAX_META_BYTES,
        max_body_bytes: MAX_BODY_BYTES,
        spawn_request_byte: SPAWN_REQUEST_BYTE,
        parent_gone_exit_code: PARENT_GONE_EXIT_CODE,
        bad_parent_frame_exit_code: BAD_PARENT_FRAME_EXIT_CODE,
        bad_arguments_exit_code: BAD_ARGUMENTS_EXIT_CODE,
        reparent_failed_exit_code: REPARENT_FAILED_EXIT_CODE,
        boot_failed_exit_code: BOOT_FAILED_EXIT_CODE,
        protocol_mismatch_exit_code: PROTOCOL_MISMATCH_EXIT_CODE,
        core_stopped_exit_code: CORE_STOPPED_EXIT_CODE,
        run_lease_ended_exit_code: RUN_LEASE_ENDED_EXIT_CODE,
        child_hook_failed_exit_code: CHILD_HOOK_FAILED_EXIT_CODE,
    }
}

/// The exit code of this child when it ends now at a defect beside its core host: whether a body of a run began in
/// it decides the code. Pure read.
#[pyfunction]
fn host_defect_exit_code() -> i32 {
    DefectExit::CoreStopped.exit_code_here()
}

/// Incremental frame reader for the preload parent's initial handshake.
#[pyclass(module = "perennial._core", frozen)]
pub struct PreloadFrameReader {
    reader: Mutex<FrameReader>,
}

#[pymethods]
impl PreloadFrameReader {
    #[new]
    fn new() -> Self {
        Self {
            reader: Mutex::new(FrameReader::new()),
        }
    }

    fn push_bytes(&self, data: &[u8]) -> PyResult<()> {
        refuse_by_fork_rule()?;
        let mut reader = self.reader.lock().unwrap_or_else(PoisonError::into_inner);
        let mut rest = data;
        while !rest.is_empty() {
            let space = reader.read_space();
            if space.is_empty() {
                return Err(PyValueError::new_err(
                    "frame reader buffer full; drain next_frame() before pushing more bytes",
                ));
            }
            let count = space.len().min(rest.len());
            space[..count].copy_from_slice(&rest[..count]);
            reader.arrived(count);
            rest = &rest[count..];
        }
        Ok(())
    }

    fn next_frame<'py>(
        &self,
        py: Python<'py>,
    ) -> PyResult<Option<(Bound<'py, PyBytes>, Bound<'py, PyBytes>)>> {
        refuse_by_fork_rule()?;
        let mut reader = self.reader.lock().unwrap_or_else(PoisonError::into_inner);
        match reader.next_frame() {
            Ok(Some(raw)) => Ok(Some((
                PyBytes::new(py, &raw.meta),
                PyBytes::new(py, &raw.body),
            ))),
            Ok(None) => Ok(None),
            Err(over) => Err(PyValueError::new_err(format!(
                "frame over bound: meta_bytes={}, body_bytes={}",
                over.meta_bytes, over.body_bytes
            ))),
        }
    }
}

#[pyfunction]
fn encode_preload_ready<'py>(py: Python<'py>, pid: u32) -> PyResult<Bound<'py, PyBytes>> {
    encode_preload(
        py,
        &PreloadFrame::PreloadReady {
            pid: parse_pid(pid)?,
        },
    )
}

#[pyfunction]
fn encode_preload_refused<'py>(py: Python<'py>, reason: &str) -> PyResult<Bound<'py, PyBytes>> {
    encode_preload(
        py,
        &PreloadFrame::PreloadRefused {
            reason: PreloadReason::cut(reason),
        },
    )
}

#[pyfunction]
fn encode_child_forked<'py>(py: Python<'py>, pid: u32) -> PyResult<Bound<'py, PyBytes>> {
    encode_preload(
        py,
        &PreloadFrame::ChildForked {
            pid: parse_pid(pid)?,
        },
    )
}

#[pyfunction]
fn encode_fork_failed<'py>(py: Python<'py>, reason: &str) -> PyResult<Bound<'py, PyBytes>> {
    encode_preload(
        py,
        &PreloadFrame::ForkFailed {
            reason: PreloadReason::cut(reason),
        },
    )
}

/// Encode a child `boot_failed` frame: `cause` is the cause name
/// (`APP_LOAD_FAILED`, `CHILD_POOL_SETUP_FAILED`, `RESOURCE_SHORTAGE`,
/// `TASK_LOOP_CREATE_FAILED`, `THREAD_START_REFUSED`), `errno` is required
/// for `RESOURCE_SHORTAGE` (`EMFILE`, `ENFILE`, `ENOMEM` or `EAGAIN`).
/// Returns the bytes to write on the child socket. Pure.
#[pyfunction]
fn encode_boot_failed_frame<'py>(
    py: Python<'py>,
    cause: &str,
    errno: Option<&str>,
    error_name: &str,
    detail: &str,
) -> PyResult<Bound<'py, PyBytes>> {
    refuse_by_fork_rule()?;
    let parsed_cause = match cause {
        "APP_LOAD_FAILED" => ReportedBootCause::AppLoadFailed,
        "CHILD_POOL_SETUP_FAILED" => ReportedBootCause::ChildPoolSetupFailed,
        "TASK_LOOP_CREATE_FAILED" => ReportedBootCause::TaskLoopCreateFailed,
        "THREAD_START_REFUSED" => ReportedBootCause::ThreadStartRefused,
        "RESOURCE_SHORTAGE" => {
            let shortage = match errno {
                Some("EMFILE") => ShortageErrno::Emfile,
                Some("ENFILE") => ShortageErrno::Enfile,
                Some("ENOMEM") => ShortageErrno::Enomem,
                Some("EAGAIN") => ShortageErrno::Eagain,
                other => {
                    return Err(PyValueError::new_err(format!(
                    "RESOURCE_SHORTAGE needs errno EMFILE, ENFILE, ENOMEM or EAGAIN, not {other:?}"
                )))
                }
            };
            ReportedBootCause::ResourceShortage(shortage)
        }
        other => {
            return Err(PyValueError::new_err(format!(
                "unknown boot failure cause {other:?}"
            )))
        }
    };
    let frame = ChildFrame::BootFailed(BootFailedFrame {
        cause: parsed_cause,
        error_name: BootErrorName::cut(error_name),
        detail: BootDetail::cut(detail),
    });
    let encoded = encode_child_frame(&frame).map_err(|error| {
        PyValueError::new_err(format!("boot_failed frame encode failed: {error}"))
    })?;
    frame_bytes(py, &encoded)
}

#[pyfunction]
fn decode_init_frame<'py>(
    py: Python<'py>,
    meta: &[u8],
    body: &[u8],
) -> PyResult<Bound<'py, PyDict>> {
    refuse_by_fork_rule()?;
    let frame = decode_parent_frame(meta, body.to_vec())
        .map_err(|refusal| PyValueError::new_err(format!("invalid init frame: {refusal:?}")))?;
    let ParentFrame::Init(init) = frame else {
        return Err(PyValueError::new_err(
            "expected InitFrame from worker parent",
        ));
    };
    let dict = PyDict::new(py);
    dict.set_item("log_level", log_level_name(init.log_level))?;
    dict.set_item("process_name", init.process_name)?;
    let program = match init.program {
        ChildProgram::Host => "HOST",
        ChildProgram::Python(_) => "PYTHON",
    };
    dict.set_item("program", program)?;
    Ok(dict)
}

fn log_level_name(level: ChildLogLevel) -> &'static str {
    match level {
        ChildLogLevel::Debug => "DEBUG",
        ChildLogLevel::Info => "INFO",
        ChildLogLevel::Warning => "WARNING",
        ChildLogLevel::Error => "ERROR",
        ChildLogLevel::Critical => "CRITICAL",
    }
}

fn parse_pid(pid: u32) -> PyResult<ProcessId> {
    ProcessId::new(pid).ok_or_else(|| {
        PyValueError::new_err(format!("pid must be from 1 to {}, not {pid}", i32::MAX))
    })
}

fn refuse_by_fork_rule() -> PyResult<()> {
    match fork_refusal() {
        Some(refusal) => Err(refusal_error(refusal)),
        None => Ok(()),
    }
}

fn encode_preload<'py>(py: Python<'py>, frame: &PreloadFrame) -> PyResult<Bound<'py, PyBytes>> {
    refuse_by_fork_rule()?;
    let encoded = encode_preload_frame(frame)
        .map_err(|error| PyValueError::new_err(format!("preload frame encode failed: {error}")))?;
    frame_bytes(py, &encoded)
}

fn frame_bytes<'py>(py: Python<'py>, encoded: &EncodedFrame<'_>) -> PyResult<Bound<'py, PyBytes>> {
    let head = encoded.head();
    PyBytes::new_with(
        py,
        head.len() + encoded.body_len(),
        |buffer: &mut [u8]| {
            let (head_part, mut body_part) = buffer.split_at_mut(head.len());
            head_part.copy_from_slice(head);
            for slice in encoded.body_slices() {
                let (now, later) = body_part.split_at_mut(slice.len());
                now.copy_from_slice(slice);
                body_part = later;
            }
            Ok(())
        },
    )
}

pub fn add_frames(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<ProtocolNumbers>()?;
    module.add_class::<PreloadFrameReader>()?;
    module.add_function(wrap_pyfunction!(protocol_numbers, module)?)?;
    module.add_function(wrap_pyfunction!(host_defect_exit_code, module)?)?;
    module.add_function(wrap_pyfunction!(encode_preload_ready, module)?)?;
    module.add_function(wrap_pyfunction!(encode_preload_refused, module)?)?;
    module.add_function(wrap_pyfunction!(encode_child_forked, module)?)?;
    module.add_function(wrap_pyfunction!(encode_fork_failed, module)?)?;
    module.add_function(wrap_pyfunction!(encode_boot_failed_frame, module)?)?;
    module.add_function(wrap_pyfunction!(decode_init_frame, module)?)?;
    Ok(())
}
