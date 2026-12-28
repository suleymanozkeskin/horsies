//! `PyValueCodec`: adapts a synchronous Python `ValueCodec` object to
//! `perennial_core::values::ValueCodec`.
//!
//! Runs synchronously via `Python::try_attach` inside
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
use perennial_core::values::{CodecContext, CodecRaised, ValueCodec};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict};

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
            let outcome = Python::try_attach(|py| -> PyResult<Vec<u8>> {
                let context_dict = build_context_dict(py, ctx)?;
                let bytes_arg = PyBytes::new(py, plain);
                let result = self
                    .codec
                    .bind(py)
                    .call_method1("encode", (bytes_arg, context_dict))?;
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
            let outcome = Python::try_attach(|py| -> PyResult<Option<Vec<u8>>> {
                let context_dict = build_context_dict(py, ctx)?;
                let bytes_arg = PyBytes::new(py, stored);
                let result = self
                    .codec
                    .bind(py)
                    .call_method1("decode", (bytes_arg, context_dict))?;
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
    let Ok(module_attr) = value.get_type().getattr("__module__") else {
        return false;
    };
    let Ok(module_str) = module_attr.extract::<String>() else {
        return false;
    };
    module_str.starts_with("perennial")
}

fn build_context_dict<'py>(py: Python<'py>, ctx: &CodecContext) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item("role", ctx.role.as_str())?;
    dict.set_item("root", ctx.root.to_string())?;
    Ok(dict)
}

/// Unwinds to the codec boundary of the core with the type of the exception.
/// No panic hook runs: the Python side has logged the exception.
fn raised(error: &PyErr) -> ! {
    let error_type = Python::try_attach(|py| {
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
