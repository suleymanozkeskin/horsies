//! The JSON text of a value that the Python codec made JSON-native: the bytes
//! that horsies stores. The text is byte for byte the text of `json.dumps`
//! (`text`).

mod blocks;
mod text;

use std::sync::{Mutex, PoisonError};

use horsies_core::values::{MAX_VALUE_JSON_DEPTH, STORED_VALUE_MAXIMUM};
use pyo3::exceptions::{PyOverflowError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple};

/// Pre-encoded canonical UTF-8 JSON text spliced directly into `OutputBlocks`
/// without `json.loads` / re-encoding (used for nested `EncodedValue`).
#[pyclass(module = "horsies._core", name = "_RawJson", frozen)]
pub struct RawJson {
    #[pyo3(get)]
    text: String,
}

impl RawJson {
    pub(crate) fn from_text(text: String) -> Self {
        Self { text }
    }
}

#[pymethods]
impl RawJson {
    #[new]
    fn new(text: String) -> Self {
        Self { text }
    }
}

/// Unsorted JSON-native items of a Python `set`/`frozenset`: each item is
/// encoded once in Rust, sorted lexicographically by its canonical JSON bytes,
/// and written directly into `OutputBlocks`.
#[pyclass(module = "horsies._core", name = "_UnsortedSet", frozen)]
pub struct UnsortedSet {
    items: Py<PyList>,
}

#[pymethods]
impl UnsortedSet {
    #[new]
    fn new(items: Bound<'_, PyList>) -> Self {
        Self {
            items: items.unbind(),
        }
    }

    #[getter]
    fn items<'py>(&self, py: Python<'py>) -> Bound<'py, PyList> {
        self.items.bind(py).clone()
    }
}

/// Rust-owned encoded JSON bytes handed across Python without a CPython
/// `PyBytes` copy or a `.to_vec()` copy when returned to Rust.
#[pyclass(module = "horsies._core", name = "_EncodedBytes", frozen)]
pub struct EncodedBytes {
    bytes: Mutex<Option<Vec<u8>>>,
}

impl EncodedBytes {
    pub(crate) fn from_vec(bytes: Vec<u8>) -> Self {
        Self {
            bytes: Mutex::new(Some(bytes)),
        }
    }

    pub(crate) fn take_vec(&self) -> Option<Vec<u8>> {
        self.bytes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }
}

#[pymethods]
impl EncodedBytes {
    fn to_bytes<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        let guard = self.bytes.lock().unwrap_or_else(PoisonError::into_inner);
        match guard.as_deref() {
            Some(slice) => Ok(PyBytes::new(py, slice)),
            None => Err(PyValueError::new_err("EncodedBytes was already consumed")),
        }
    }

    fn __eq__<'py>(&self, py: Python<'py>, other: &Bound<'py, PyAny>) -> PyResult<Py<PyAny>> {
        if let Ok(other_bytes) = other.cast::<PyBytes>() {
            let guard = self.bytes.lock().unwrap_or_else(PoisonError::into_inner);
            let eq = guard.as_deref() == Some(other_bytes.as_bytes());
            return Ok(eq.into_pyobject(py)?.to_owned().into_any().unbind());
        }
        if let Ok(other_enc) = other.cast::<Self>() {
            if std::ptr::eq(self, other_enc.get()) {
                return Ok(true.into_pyobject(py)?.to_owned().into_any().unbind());
            }
            let a = self.bytes.lock().unwrap_or_else(PoisonError::into_inner);
            let b = other_enc
                .get()
                .bytes
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let eq = a.as_deref() == b.as_deref();
            return Ok(eq.into_pyobject(py)?.to_owned().into_any().unbind());
        }
        Ok(py.NotImplemented())
    }
}

/// Encode a JSON-native Python value into a Rust-owned `_EncodedBytes` buffer
/// so body return wrappers can hand ownership directly back to `horsies-core`
/// without copying into CPython `PyBytes` and back into `Vec<u8>`.
#[pyfunction]
fn encode_user_value_owned(value: &Bound<'_, PyAny>) -> PyResult<EncodedBytes> {
    let mut out = blocks::OutputBlocks::new(STORED_VALUE_MAXIMUM);
    write_json_value(&mut out, value, 0)?;
    let mut buf = vec![0u8; out.len()];
    out.copy_into(&mut buf);
    Ok(EncodedBytes::from_vec(buf))
}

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
    write_json_value(&mut out, value, 0)?;
    PyBytes::new_with(py, out.len(), |dst| {
        out.copy_into(dst);
        Ok(())
    })
}

/// The refusal of a value whose JSON is above the bound of `out`.
fn over(_: blocks::OverBound) -> PyErr {
    PyOverflowError::new_err(format!(
        "the JSON of the value is above {STORED_VALUE_MAXIMUM} bytes"
    ))
}

fn write_json_value(
    out: &mut blocks::OutputBlocks,
    value: &Bound<'_, PyAny>,
    depth: usize,
) -> PyResult<()> {
    if depth > MAX_VALUE_JSON_DEPTH {
        return Err(PyValueError::new_err(format!(
            "value nesting depth exceeds {MAX_VALUE_JSON_DEPTH}"
        )));
    }
    if value.is_none() {
        return out.push(b"null").map_err(over);
    }
    if let Ok(b) = value.cast::<PyBool>() {
        return text::push_bool(out, b.is_true()).map_err(over);
    }
    if let Ok(i) = value.cast::<PyInt>() {
        return write_py_int(out, i);
    }
    if let Ok(f) = value.cast::<PyFloat>() {
        return match text::push_float(out, f.value()) {
            Ok(()) => Ok(()),
            Err(text::FloatStop::NotFinite(_)) => Err(PyValueError::new_err(
                "non-finite float (NaN or Infinity) is not allowed",
            )),
            Err(text::FloatStop::OverBound(stop)) => Err(over(stop)),
        };
    }
    if let Ok(s) = value.cast::<PyString>() {
        return write_py_string(out, s);
    }
    if let Ok(list) = value.cast::<PyList>() {
        return write_sequence(out, list.iter(), depth + 1);
    }
    if let Ok(tuple) = value.cast::<PyTuple>() {
        return write_sequence(out, tuple.iter(), depth + 1);
    }
    if let Ok(dict) = value.cast::<PyDict>() {
        return write_py_dict(out, dict, depth + 1);
    }
    if let Ok(raw) = value.cast::<RawJson>() {
        return out.push(raw.get().text.as_bytes()).map_err(over);
    }
    if let Ok(set) = value.cast::<UnsortedSet>() {
        return write_unsorted_set(out, value.py(), set.get(), depth + 1);
    }
    let ty_name = value.get_type().name()?.to_string_lossy().into_owned();
    Err(PyTypeError::new_err(format!(
        "value of type {ty_name} is not JSON-native"
    )))
}

fn write_py_int(out: &mut blocks::OutputBlocks, value: &Bound<'_, PyInt>) -> PyResult<()> {
    if let Ok(v) = value.extract::<i64>() {
        return text::push_i64(out, v).map_err(over);
    }
    if let Ok(v) = value.extract::<u64>() {
        return text::push_u64(out, v).map_err(over);
    }
    let text_obj = value.str()?;
    let decimal = text_obj
        .to_str()
        .map_err(|_| PyValueError::new_err("integer string representation is not valid UTF-8"))?;
    out.push(decimal.as_bytes()).map_err(over)
}

fn write_py_string(out: &mut blocks::OutputBlocks, value: &Bound<'_, PyString>) -> PyResult<()> {
    let text_str = value
        .to_str()
        .map_err(|_| PyValueError::new_err("string contains a lone UTF-16 surrogate"))?;
    out.push(b"\"").map_err(over)?;
    text::push_escaped(out, text_str).map_err(over)?;
    out.push(b"\"").map_err(over)
}

fn write_sequence<'py>(
    out: &mut blocks::OutputBlocks,
    items: impl Iterator<Item = Bound<'py, PyAny>>,
    depth: usize,
) -> PyResult<()> {
    out.push(b"[").map_err(over)?;
    for (idx, item) in items.enumerate() {
        if idx > 0 {
            out.push(b",").map_err(over)?;
        }
        write_json_value(out, &item, depth)?;
    }
    out.push(b"]").map_err(over)
}

fn write_py_dict(
    out: &mut blocks::OutputBlocks,
    dict: &Bound<'_, PyDict>,
    depth: usize,
) -> PyResult<()> {
    out.push(b"{").map_err(over)?;
    for (idx, (key, val)) in dict.iter().enumerate() {
        if idx > 0 {
            out.push(b",").map_err(over)?;
        }
        let key_str = key
            .cast::<PyString>()
            .map_err(|_| PyTypeError::new_err("JSON object key must be str"))?;
        write_py_string(out, key_str)?;
        out.push(b":").map_err(over)?;
        write_json_value(out, &val, depth)?;
    }
    out.push(b"}").map_err(over)
}

fn write_unsorted_set(
    out: &mut blocks::OutputBlocks,
    py: Python<'_>,
    set: &UnsortedSet,
    depth: usize,
) -> PyResult<()> {
    let list = set.items.bind(py);
    let mut encoded: Vec<Vec<u8>> = Vec::with_capacity(list.len());
    for item in list.iter() {
        let mut item_out = blocks::OutputBlocks::new(STORED_VALUE_MAXIMUM);
        write_json_value(&mut item_out, &item, depth)?;
        let mut buf = vec![0u8; item_out.len()];
        item_out.copy_into(&mut buf);
        encoded.push(buf);
    }
    encoded.sort();
    out.push(b"[").map_err(over)?;
    for (idx, item_bytes) in encoded.iter().enumerate() {
        if idx > 0 {
            out.push(b",").map_err(over)?;
        }
        out.push(item_bytes).map_err(over)?;
    }
    out.push(b"]").map_err(over)
}

pub fn add_encode(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<RawJson>()?;
    module.add_class::<UnsortedSet>()?;
    module.add_class::<EncodedBytes>()?;
    module.add_function(wrap_pyfunction!(encode_user_value, module)?)?;
    module.add_function(wrap_pyfunction!(encode_user_value_owned, module)?)
}

#[cfg(test)]
mod efficiency_tests {
    use super::*;

    #[test]
    fn f_v02_encode_user_value_avoids_contiguous_vec_copy() {
        Python::initialize();
        Python::attach(|py| {
            let payload = "x".repeat(65_536);
            let py_val = PyString::new(py, &payload);
            let (result, stats) =
                crate::efficiency_counts::measure_allocs_with_threshold(32 * 1024, || {
                    encode_user_value(py, py_val.as_any())
                });
            let bytes = result.expect("encode succeeds");
            assert!(bytes.as_bytes().len() >= 65_536);
            assert_eq!(
                stats.large_allocs, 0,
                "F-V02: encode_user_value allocated {} contiguous Rust buffer(s) ({} bytes) >= 32 KiB via into_bytes()",
                stats.large_allocs, stats.large_bytes
            );
        });
    }
}
