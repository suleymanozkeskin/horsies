//! `PyValueCodec`: adapts a synchronous Python `ValueCodec` object to
//! `perennial_core::values::ValueCodec`.
//!
//! Runs synchronously, attached by [`crate::thread_state`], inside
//! `perennial_core::host::with_host_callback_mark` so that any client call made
//! inside a codec callback raises `ClientCallInsideHostCallback`. A Python
//! exception unwinds from the codec boundary with the name of its type
//! (`CodecRaised`), which core catches as `ValueCodecError::CodecPanicked` and
//! surfaces as `DeployError(VALUE_CODEC_REFUSED)`. The Python side has written
//! the exception to its log before.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use perennial_core::host::with_host_callback_mark;
use perennial_core::values::{CodecContext, CodecRaised, CodecRoot, ValueCodec};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyTuple};

use crate::thread_state::{attach, call_app_code};

/// Python `ValueCodec` wrapper implementing `perennial_core::values::ValueCodec`.
pub struct PyValueCodec {
    codec: Py<PyAny>,
}

impl PyValueCodec {
    /// Wrap a Python object with `encode(plain: bytes, context: dict) -> bytes`
    /// and `decode(stored: bytes, context: dict) -> bytes | None`.
    pub fn new(codec: Py<PyAny>) -> Arc<Self> {
        Arc::new(Self { codec })
    }
}

impl ValueCodec for PyValueCodec {
    fn encode(&self, plain: &[u8], ctx: &CodecContext) -> Vec<u8> {
        with_host_callback_mark(|| {
            let outcome = attach(|py| -> PyResult<Vec<u8>> {
                let encode = self.codec.bind(py).getattr(pyo3::intern!(py, "encode"))?;
                let result = call_app_code(&encode, arguments(py, plain, ctx)?)?;
                let out = result.cast::<PyBytes>()?;
                Ok(out.as_bytes().to_vec())
            });
            match outcome {
                Some(Ok(bytes)) => bytes,
                Some(Err(error)) => raised(&error),
                None => panic!("Python interpreter is shutting down during ValueCodec.encode"),
            }
        })
    }

    fn decode(&self, stored: &[u8], ctx: &CodecContext) -> Option<Vec<u8>> {
        with_host_callback_mark(|| {
            let outcome = attach(|py| -> PyResult<Option<Vec<u8>>> {
                let decode = self.codec.bind(py).getattr(pyo3::intern!(py, "decode"))?;
                let result = call_app_code(&decode, arguments(py, stored, ctx)?)?;
                if let Ok(out) = result.cast::<PyBytes>() {
                    return Ok(Some(out.as_bytes().to_vec()));
                }
                if result.is_none() || is_value_erased(&result) {
                    return Ok(None);
                }
                let out = result.cast::<PyBytes>()?;
                Ok(Some(out.as_bytes().to_vec()))
            });
            match outcome {
                Some(Ok(maybe_bytes)) => maybe_bytes,
                Some(Err(error)) => raised(&error),
                None => panic!("Python interpreter is shutting down during ValueCodec.decode"),
            }
        })
    }
}

fn is_value_erased(value: &Bound<'_, PyAny>) -> bool {
    let Ok(ty_name) = value.get_type().name() else {
        return false;
    };
    if ty_name.to_string_lossy() != "ValueErased" {
        return false;
    }
    let Ok(module_attr) = value
        .get_type()
        .getattr(pyo3::intern!(value.py(), "__module__"))
    else {
        return false;
    };
    let Ok(module_str) = module_attr.extract::<String>() else {
        return false;
    };
    module_str.starts_with("perennial")
}

/// What `encode` and `decode` get: the bytes, and the context of the value.
fn arguments<'py>(
    py: Python<'py>,
    bytes: &[u8],
    ctx: &CodecContext,
) -> PyResult<Bound<'py, PyTuple>> {
    (PyBytes::new(py, bytes), build_context_dict(py, ctx)?).into_pyobject(py)
}

fn build_context_dict<'py>(py: Python<'py>, ctx: &CodecContext) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item(pyo3::intern!(py, "role"), ctx.role.as_str())?;
    let root_kind = match ctx.root {
        CodecRoot::TaskRun(_) => "TASK_RUN",
        CodecRoot::WorkflowRun(_) => "WORKFLOW_RUN",
        CodecRoot::Schedule(_) => "SCHEDULE",
        CodecRoot::HeldCall(_) => "HELD_CALL",
    };
    dict.set_item(pyo3::intern!(py, "root_kind"), root_kind)?;
    dict.set_item(
        pyo3::intern!(py, "root_bytes"),
        PyBytes::new(py, ctx.root.uuid().as_bytes()),
    )?;
    Ok(dict)
}

/// Unwinds to the codec boundary of the core with the type of the exception.
/// No panic hook runs: the Python side has logged the exception.
fn raised(error: &PyErr) -> ! {
    let error_type = attach(|py| {
        error
            .get_type(py)
            .name()
            .map(|name| name.to_string_lossy().into_owned())
    });
    let error_type = match error_type {
        Some(Ok(name)) => name,
        Some(Err(_)) | None => "an exception with no readable type".to_owned(),
    };
    std::panic::resume_unwind(Box::new(CodecRaised { error_type }))
}

#[cfg(test)]
mod efficiency_tests {
    use perennial_core::values::{CodecRole, CodecRoot};
    use uuid::Uuid;

    use super::*;

    #[test]
    fn build_context_dict_allocates_no_root_string() {
        Python::initialize();
        let ctx = CodecContext::new(CodecRole::Input, CodecRoot::Schedule(Uuid::from_u128(1)));
        Python::attach(|py| {
            let (dict, stats) =
                crate::efficiency_counts::measure_allocs(|| build_context_dict(py, &ctx));
            assert!(dict.is_ok());
            assert_eq!(
                stats.allocs, 0,
                "build_context_dict made {} Rust heap alloc(s) ({} bytes) via ctx.root.to_string()",
                stats.allocs, stats.bytes
            );
        });
    }
}
