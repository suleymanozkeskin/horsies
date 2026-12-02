//! The one-pass encoder of the ok value of a task result.
//!
//! `horsies.core.codec.encode_plan` compiles the declared ok type into a
//! plan (`build_encode_plan`). `encode_ok_value` walks a returned value by
//! that plan and writes the JSON text of the whole result envelope into
//! output blocks, in one pass: the value is not validated, dumped, scanned
//! and read back as a tree of Python objects in between. A position that the
//! plan does not write itself goes to the codec of the plan for that
//! position (pydantic, with the checks of the Python codec).
//!
//! The text is byte for byte the text of `json.dumps` of the dump that the
//! Python codec builds (`text`). A value that the walk cannot write is
//! answered with `WalkRefused`, and the caller runs the Python codec on it.
//! The output has a bound (`MAX_BODY_BYTES`): a result over it stops the
//! walk early with `ResultOverBound`.

mod blocks;
mod plan;
mod text;
mod walk;

use horsies_core::frame_protocol::MAX_BODY_BYTES;
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::PyList;
use pyo3::IntoPyObjectExt;

use self::plan::Plan;
use self::walk::{Stop, Walker};

/// The most bytes that an encoded result holds: the largest body of a frame.
fn output_bound() -> usize {
    usize::try_from(MAX_BODY_BYTES).unwrap_or(usize::MAX)
}

/// The plan of one declared type.
#[pyclass(module = "horsies._core", frozen)]
pub struct EncodePlan {
    plan: Plan,
}

/// The JSON text of a result envelope that the encoder wrote. Python holds
/// no `str` of it: the frame writer reads the bytes from here.
#[pyclass(module = "horsies._core", frozen)]
pub struct EncodedText {
    text: String,
    /// How many positions went to a codec. A value that the plan writes
    /// itself has no call.
    #[pyo3(get)]
    unit_calls: u64,
}

#[pymethods]
impl EncodedText {
    /// The length of the text in UTF-8 bytes.
    #[getter]
    fn byte_count(&self) -> usize {
        self.text.len()
    }

    /// The text as a `str`: a copy. For tests and logs.
    fn decoded_text(&self) -> String {
        self.text.clone()
    }
}

impl EncodedText {
    /// The text, for the frame of the run that holds it.
    pub(crate) fn as_str(&self) -> &str {
        &self.text
    }
}

/// The encoder did not write the value. The caller runs the Python codec.
#[pyclass(module = "horsies._core", frozen)]
pub struct WalkRefused {
    /// Why: `'TOO_DEEP'`, `'NON_FINITE_FLOAT'`, `'LONE_SURROGATE'`,
    /// `'RESERVED_KEY'`, `'INTEGER_DIGITS'`, `'NOT_JSON_NATIVE'`,
    /// `'MISSING_FIELD'`, `'CHANGED_WHILE_WALKED'`, or `'NO_CODEC'`.
    #[pyo3(get)]
    reason: String,
}

/// The result is over the bound of a frame body. The encoder stopped when it
/// passed the bound, so the size of the whole result is not known.
#[pyclass(module = "horsies._core", frozen)]
pub struct ResultOverBound {
    /// The bound that the encoded result passed.
    #[pyo3(get)]
    bytes_above: u64,
}

/// Build the plan from its description: a list of `(kind, args, codec)`
/// nodes and the index of the root (`horsies.core.codec.encode_plan`).
/// Raises `ValueError` for a description that does not fit.
#[pyfunction]
fn build_encode_plan(
    py: Python<'_>,
    description: &Bound<'_, PyList>,
    root: usize,
) -> PyResult<EncodePlan> {
    Ok(EncodePlan {
        plan: Plan::from_description(py, description, root)?,
    })
}

/// Write the envelope of the ok `value` by `plan`: `EncodedText`,
/// `WalkRefused` or `ResultOverBound`. Raises what a codec of the plan
/// raises. `spans` is the `ExcludedSpans` of the run: the walk keeps its
/// span open, and shuts it around a codec that can run task code.
#[pyfunction]
fn encode_ok_value(
    py: Python<'_>,
    plan: &Bound<'_, EncodePlan>,
    value: &Bound<'_, PyAny>,
    spans: &Bound<'_, PyAny>,
) -> PyResult<Py<PyAny>> {
    let walker = Walker::new(py, &plan.get().plan, spans.clone(), output_bound());
    match walker.encode(value) {
        Ok(written) => {
            let text = String::from_utf8(written.bytes).map_err(|_| {
                PyRuntimeError::new_err("the encoder wrote text that is not valid UTF-8")
            })?;
            EncodedText {
                text,
                unit_calls: written.unit_calls,
            }
            .into_py_any(py)
        }
        Err(Stop::Python(error)) => Err(error),
        Err(Stop::Refused(reason)) => WalkRefused {
            reason: reason.name().to_owned(),
        }
        .into_py_any(py),
        Err(Stop::OverBound) => ResultOverBound {
            bytes_above: MAX_BODY_BYTES,
        }
        .into_py_any(py),
    }
}

pub fn add_encode(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<EncodePlan>()?;
    module.add_class::<EncodedText>()?;
    module.add_class::<WalkRefused>()?;
    module.add_class::<ResultOverBound>()?;
    module.add_function(wrap_pyfunction!(build_encode_plan, module)?)?;
    module.add_function(wrap_pyfunction!(encode_ok_value, module)?)?;
    Ok(())
}
