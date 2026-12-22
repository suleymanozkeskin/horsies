//! The part of the parent-child protocol that a Python child speaks itself.
//!
//! Every child runs inside `run_child_host` of the core. A child whose app
//! does not load reports it from Python with a `boot_failed` frame, before
//! that host starts, and exits with a code of the protocol.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use horsies_core::frame_protocol::{
    encode_child_frame, BootDetail, BootErrorName, BootFailedFrame, ChildFrame, EncodedFrame,
    ReportedBootCause, ShortageErrno, BAD_ARGUMENTS_EXIT_CODE, BAD_PARENT_FRAME_EXIT_CODE,
    BOOT_FAILED_EXIT_CODE, CHILD_HOOK_FAILED_EXIT_CODE, CORE_STOPPED_EXIT_CODE, MAX_BODY_BYTES,
    MAX_META_BYTES, PARENT_GONE_EXIT_CODE, PROTOCOL_MISMATCH_EXIT_CODE, PROTOCOL_VERSION,
    RUN_LEASE_ENDED_EXIT_CODE,
};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use crate::errors::refusal_error;
use crate::process_core::fork_refusal;

/// The protocol version, the frame bounds and the exit codes of a child.
#[pyclass(module = "horsies._core", frozen, get_all)]
pub struct ProtocolNumbers {
    protocol_version: u32,
    max_meta_bytes: u32,
    max_body_bytes: u64,
    parent_gone_exit_code: i32,
    bad_parent_frame_exit_code: i32,
    bad_arguments_exit_code: i32,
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
        parent_gone_exit_code: PARENT_GONE_EXIT_CODE,
        bad_parent_frame_exit_code: BAD_PARENT_FRAME_EXIT_CODE,
        bad_arguments_exit_code: BAD_ARGUMENTS_EXIT_CODE,
        boot_failed_exit_code: BOOT_FAILED_EXIT_CODE,
        protocol_mismatch_exit_code: PROTOCOL_MISMATCH_EXIT_CODE,
        core_stopped_exit_code: CORE_STOPPED_EXIT_CODE,
        run_lease_ended_exit_code: RUN_LEASE_ENDED_EXIT_CODE,
        child_hook_failed_exit_code: CHILD_HOOK_FAILED_EXIT_CODE,
    }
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

fn refuse_by_fork_rule() -> PyResult<()> {
    match fork_refusal() {
        Some(refusal) => Err(refusal_error(refusal)),
        None => Ok(()),
    }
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
    module.add_function(wrap_pyfunction!(protocol_numbers, module)?)?;
    module.add_function(wrap_pyfunction!(encode_boot_failed_frame, module)?)
}
