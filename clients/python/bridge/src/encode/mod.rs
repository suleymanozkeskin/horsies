//! Native Rust single-pass typed JSON encoder and decoder for the Python client.
//!
//! Exports:
//! - `encode_user_value(value)` — fast single-pass JSON-native encoder (0
//!   intermediate `Vec<u8>`, stack `ryu`/`itoa`, SWAR/LUT string escaping).
//! - `parse_json_bytes(raw)` — fast streaming UTF-8 JSON parser directly into
//!   Python primitives without `raw.decode('utf-8')`.
//! - `CodecHelpers`, `TypePlan`, `EncodedOutput`, `EncodeStepper`,
//!   `DecodeStepper` — compiled immutable type plans for zero-overhead single-pass
//!   typed encode and decode with time-sliced stepping and lock-free Python callbacks.

mod blocks;
mod error;
mod json_scan;
pub(crate) mod output;
mod plan;
mod text;
mod walk_decode;
mod walk_encode;

use perennial_core::values::{MAX_VALUE_JSON_DEPTH, STORED_VALUE_MAXIMUM};
use pyo3::exceptions::{PyOverflowError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use self::error::{FailureKind, WalkError};
pub(crate) use self::output::EncodedOutput;
pub use self::plan::{CodecHelpers, TypePlan};
pub use self::walk_decode::DecodeStepper;
pub use self::walk_encode::EncodeStepper;

/// Encode a JSON-native Python value into strict canonical UTF-8 JSON bytes
/// matching Python `json.dumps(..., ensure_ascii=False, separators=(',', ':'),
/// allow_nan=False)`. Rejects NaN, Infinity, lone surrogates, unsupported types,
/// nesting above `MAX_VALUE_JSON_DEPTH`, and sizes above `STORED_VALUE_MAXIMUM`:
/// a size gives an `OverflowError`, every other refusal a `ValueError` or a
/// `TypeError`.
#[pyfunction]
fn encode_user_value<'py>(
    py: Python<'py>,
    value: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyBytes>> {
    let mut out = blocks::OutputBlocks::new(STORED_VALUE_MAXIMUM);
    match walk_encode::encode_json_native_into(py, value, &mut out, MAX_VALUE_JSON_DEPTH) {
        Ok(()) => out.into_pybytes(py),
        Err(WalkError::Py(e)) => Err(e),
        Err(WalkError::Failure(f)) => match f.kind {
            FailureKind::TypeCannotCrossWire { type_name } => Err(PyTypeError::new_err(format!(
                "value of type {type_name} is not JSON-native"
            ))),
            FailureKind::ObjectKeyNotText { .. } => {
                Err(PyTypeError::new_err("JSON object key must be str"))
            }
            FailureKind::NumberNotFinite { .. } => Err(PyValueError::new_err(
                "non-finite float (NaN or Infinity) is not allowed",
            )),
            FailureKind::OverBound { .. } => Err(PyOverflowError::new_err(format!(
                "the JSON of the value is above {STORED_VALUE_MAXIMUM} bytes"
            ))),
            FailureKind::NestingTooDeep { limit } => Err(PyValueError::new_err(format!(
                "value nesting depth exceeds {limit}"
            ))),
            _ => Err(PyValueError::new_err(f.message())),
        },
    }
}

/// Fast UTF-8 JSON bytes -> Python JSON primitives (`parse_json_bytes` native path).
/// Returns `(True, obj)` or `(False, detail_str)` with no user value bytes in `detail_str`.
#[pyfunction]
fn parse_json_bytes<'py>(
    py: Python<'py>,
    raw: &Bound<'py, PyBytes>,
) -> PyResult<Bound<'py, PyAny>> {
    let slice = raw.as_bytes();
    if let Err(err) = std::str::from_utf8(slice) {
        let msg = format!(
            "byte {} does not start a valid UTF-8 sequence",
            err.valid_up_to()
        );
        return Ok((false, msg).into_pyobject(py)?.into_any());
    }
    let max_int_digits = walk_decode::py_int_max_str_digits(py);
    match walk_decode::parse_slice_to_py(py, slice, max_int_digits) {
        Ok(obj) => Ok((true, obj).into_pyobject(py)?.into_any()),
        Err(WalkError::Failure(f)) => {
            let detail = match f.kind {
                FailureKind::BytesNotJson { detail } => detail,
                _ => f.problem(),
            };
            Ok((false, detail).into_pyobject(py)?.into_any())
        }
        Err(WalkError::Py(e)) => Err(e),
    }
}

pub fn add_encode(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(encode_user_value, module)?)?;
    module.add_function(wrap_pyfunction!(parse_json_bytes, module)?)?;
    module.add_class::<CodecHelpers>()?;
    module.add_class::<TypePlan>()?;
    module.add_class::<EncodedOutput>()?;
    module.add_class::<EncodeStepper>()?;
    module.add_class::<DecodeStepper>()?;
    Ok(())
}
