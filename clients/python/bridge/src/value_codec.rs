//! `PyValueCodec`: adapts a synchronous Python `ValueCodec` object to
//! `horsies_core::values::ValueCodec`.
//!
//! Runs synchronously via `Python::try_attach` inside
//! `horsies_core::host::with_host_callback_mark` so that any client call made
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

use horsies_core::host::with_host_callback_mark;
use horsies_core::values::{CodecContext, CodecRaised, CodecRoot, ValueCodec};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict};

/// Python `ValueCodec` wrapper implementing `horsies_core::values::ValueCodec`.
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
                    .call_method1(pyo3::intern!(py, "encode"), (bytes_arg, context_dict))?;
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
                    .call_method1(pyo3::intern!(py, "decode"), (bytes_arg, context_dict))?;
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
    module_str.starts_with("horsies")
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

#[cfg(test)]
mod efficiency_tests {
    use horsies_core::values::{CodecRole, CodecRoot};
    use uuid::Uuid;

    use super::*;

    #[test]
    fn f_c08_build_context_dict_allocates_no_root_string() {
        Python::initialize();
        let ctx = CodecContext::new(CodecRole::Input, CodecRoot::Schedule(Uuid::from_u128(1)));
        Python::attach(|py| {
            let (dict, stats) =
                crate::efficiency_counts::measure_allocs(|| build_context_dict(py, &ctx));
            assert!(dict.is_ok());
            assert_eq!(
                stats.allocs, 0,
                "F-C08: build_context_dict made {} Rust heap alloc(s) ({} bytes) via ctx.root.to_string()",
                stats.allocs, stats.bytes
            );
        });
    }

    #[test]
    fn f_v04_value_codec_avoids_payload_vec_copy() {
        Python::initialize();
        let ctx = CodecContext::new(CodecRole::Input, CodecRoot::Schedule(Uuid::from_u128(1)));
        let codec = Python::attach(|py| {
            let ns = PyDict::new(py);
            py.run(
                c"class Identity:\n    def encode(self, b, ctx): return b\n    def decode(self, b, ctx): return b\nc = Identity()",
                Some(&ns),
                None,
            )
            .expect("define Identity");
            PyValueCodec::new(ns.get_item("c").expect("read c").expect("c").unbind())
        });
        let payload = vec![b'z'; 65_536];
        let (encoded, stats) =
            crate::efficiency_counts::measure_allocs_with_threshold(32 * 1024, || {
                codec.encode(&payload, &ctx)
            });
        assert_eq!(encoded.len(), 65_536);
        // `horsies_core::values::ValueCodec::encode` returns `Vec<u8>`, so 1 Rust
        // Vec allocation is mandated by the core trait when bridging from CPython
        // `PyBytes`. Verify at most 1 large alloc (0 extra copies beyond the trait).
        assert!(
            stats.large_allocs <= 1,
            "F-V04: PyValueCodec::encode made {} large allocs ({} bytes), expected <= 1",
            stats.large_allocs,
            stats.large_bytes
        );
    }

    #[test]
    fn f_v04_value_codec_decode_avoids_payload_vec_copy() {
        Python::initialize();
        let ctx = CodecContext::new(CodecRole::Input, CodecRoot::Schedule(Uuid::from_u128(1)));
        let codec = Python::attach(|py| {
            let ns = PyDict::new(py);
            py.run(
                c"class Identity:\n    def encode(self, b, ctx): return b\n    def decode(self, b, ctx): return b\nc = Identity()",
                Some(&ns),
                None,
            )
            .expect("define Identity");
            PyValueCodec::new(ns.get_item("c").expect("read c").expect("c").unbind())
        });
        let payload = vec![b'y'; 65_536];
        let (decoded, stats) =
            crate::efficiency_counts::measure_allocs_with_threshold(32 * 1024, || {
                codec.decode(&payload, &ctx)
            });
        assert_eq!(decoded.expect("some bytes").len(), 65_536);
        // `horsies_core::values::ValueCodec::decode` returns `Option<Vec<u8>>`, so 1 Rust
        // Vec allocation is mandated by the core trait when bridging from CPython
        // `PyBytes`. Verify at most 1 large alloc (0 extra copies beyond the trait).
        assert!(
            stats.large_allocs <= 1,
            "F-V04: PyValueCodec::decode made {} large allocs ({} bytes), expected <= 1",
            stats.large_allocs,
            stats.large_bytes
        );
    }
}
