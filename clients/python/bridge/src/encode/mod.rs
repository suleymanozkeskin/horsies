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
//! answered with `WalkRefused` (the walk names the first position that fails),
//! and a codec that raises is answered with `UnitRaised`; the walk runs no
//! other path on the value. The output has a bound (`MAX_BODY_BYTES`): a
//! result over it stops the walk early with `ResultOverBound`. The output is a
//! list of blocks that the frame writer writes in order: nothing joins them.

mod blocks;
mod plan;
mod text;
mod walk;

#[cfg(test)]
mod tests;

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

/// The JSON text of a result envelope that the encoder wrote, as the blocks
/// that it was written into. Python holds no `str` of it: the frame writer
/// writes the blocks in order, and no join of them exists.
#[pyclass(module = "horsies._core", frozen)]
pub struct EncodedText {
    blocks: Vec<Vec<u8>>,
    /// The length of the text in UTF-8 bytes: the sum of the blocks.
    #[pyo3(get)]
    byte_count: usize,
    /// How many positions went to a codec. A value that the plan writes
    /// itself has no call.
    #[pyo3(get)]
    unit_calls: u64,
}

#[pymethods]
impl EncodedText {
    /// The number of blocks that hold the text. A block ends at
    /// `BLOCK_BYTES`, and may end inside a character.
    #[getter]
    fn block_count(&self) -> usize {
        self.blocks.len()
    }

    /// The text as a `str`: a copy of every block. For tests and logs.
    /// Raises `RuntimeError` when the blocks are not UTF-8, which the
    /// encoder never writes.
    fn decoded_text(&self) -> PyResult<String> {
        String::from_utf8(self.blocks.concat())
            .map_err(|_| PyRuntimeError::new_err("the encoder wrote text that is not valid UTF-8"))
    }
}

impl EncodedText {
    /// Block `index`, counted from 0; `None` from `block_count` on. The
    /// frame of the run that holds the text writes the blocks in order.
    pub(crate) fn block(&self, index: usize) -> Option<&[u8]> {
        self.blocks.get(index).map(Vec::as_slice)
    }

    /// The number of blocks.
    pub(crate) fn block_total(&self) -> usize {
        self.blocks.len()
    }
}

/// The encoder did not write the value. The caller refuses the result with
/// the position and the reason; the encoder ran no other path on the value.
#[pyclass(module = "horsies._core", frozen)]
pub struct WalkRefused {
    /// Why: `'TOO_DEEP'`, `'NON_FINITE_FLOAT'`, `'LONE_SURROGATE'`,
    /// `'RESERVED_KEY'`, `'INTEGER_DIGITS'`, `'NOT_JSON_NATIVE'`,
    /// `'MISSING_FIELD'`, `'CHANGED_WHILE_WALKED'`, or `'NO_CODEC'`.
    #[pyo3(get)]
    reason: String,
    /// Where: the path from the result to the first value that fails, as
    /// `$.rows[3].price` or `$['key']`; `$` is the result itself.
    #[pyo3(get)]
    position: String,
}

/// A codec of the plan raised while it ran one position (pydantic, with the
/// checks of the Python codec). The exception is given as it was raised,
/// with the position, so the caller names the first unit that fails.
#[pyclass(module = "horsies._core", frozen)]
pub struct UnitRaised {
    /// The exception that the codec raised.
    #[pyo3(get)]
    error: Py<PyAny>,
    /// Where: as `WalkRefused.position`.
    #[pyo3(get)]
    position: String,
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
/// `WalkRefused`, `UnitRaised` (a codec of the plan raised) or
/// `ResultOverBound`. Raises what a call of the walk itself raises (not
/// what a codec raises). `spans` is the `ExcludedSpans` of the run: the walk
/// keeps its span open, and shuts it around a codec that can run task code.
#[pyfunction]
fn encode_ok_value(
    py: Python<'_>,
    plan: &Bound<'_, EncodePlan>,
    value: &Bound<'_, PyAny>,
    spans: &Bound<'_, PyAny>,
) -> PyResult<Py<PyAny>> {
    let walker = Walker::new(py, &plan.get().plan, spans.clone(), output_bound());
    match walker.encode(value) {
        Ok(written) => EncodedText {
            blocks: written.blocks,
            byte_count: written.byte_count,
            unit_calls: written.unit_calls,
        }
        .into_py_any(py),
        Err(Stop::Python(error)) => Err(error),
        Err(Stop::Refused { reason, position }) => WalkRefused {
            reason: reason.name().to_owned(),
            position: position.text(),
        }
        .into_py_any(py),
        Err(Stop::Unit { error, position }) => UnitRaised {
            error: error.into_value(py).into_any(),
            position: position.text(),
        }
        .into_py_any(py),
        Err(Stop::OverBound) => ResultOverBound {
            bytes_above: MAX_BODY_BYTES,
        }
        .into_py_any(py),
    }
}

/// The text of the stored envelope of a result of task `task_name` that is
/// above the bound of a frame body. The core writes it (the same text that
/// the child host of the core writes for the same result); Python builds no
/// text of this error.
#[pyfunction]
fn result_over_bound_envelope_text(task_name: &str) -> String {
    horsies_core::frame_body_over_bound_envelope_text(task_name)
}

pub fn add_encode(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<EncodePlan>()?;
    module.add_class::<EncodedText>()?;
    module.add_class::<WalkRefused>()?;
    module.add_class::<UnitRaised>()?;
    module.add_class::<ResultOverBound>()?;
    module.add_function(wrap_pyfunction!(build_encode_plan, module)?)?;
    module.add_function(wrap_pyfunction!(encode_ok_value, module)?)?;
    module.add_function(wrap_pyfunction!(result_over_bound_envelope_text, module)?)?;
    Ok(())
}
