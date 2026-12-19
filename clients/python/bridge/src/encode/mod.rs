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
use horsies_core::values::STORED_VALUE_MAXIMUM;
use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple};
use pyo3::IntoPyObjectExt;

use self::plan::Plan;
use self::walk::{Budget, StepEnd, Stepper, Stop, Walk, Written};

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

/// The encoder did not write the value. The caller refuses the result with
/// the position and the reason; the encoder ran no other path on the value.
#[pyclass(module = "horsies._core", frozen)]
pub struct WalkRefused {
    /// Why: `'TOO_DEEP'`, `'NON_FINITE_FLOAT'`, `'LONE_SURROGATE'`,
    /// `'RESERVED_KEY'`, `'INTEGER_DIGITS'`, `'NOT_JSON_NATIVE'`,
    /// `'MISSING_FIELD'`, or `'CHANGED_WHILE_WALKED'`.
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
/// passed the bound, so the size of the whole result is not known. It holds no
/// number: the core writes the stored error with its own bound
/// (`result_over_bound_envelope_text`).
#[pyclass(module = "horsies._core", frozen)]
pub struct ResultOverBound;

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

/// The result of a step of an `EncodeRun`, or of `encode_ok_value`, as the
/// Python object that the caller matches on.
fn stopped_object(py: Python<'_>, stop: Stop) -> PyResult<Py<PyAny>> {
    match stop {
        Stop::Python(error) => Err(error),
        Stop::Refused { reason, position } => WalkRefused {
            reason: reason.name().to_owned(),
            position: position.text(),
        }
        .into_py_any(py),
        Stop::Unit { error, position } => UnitRaised {
            error: error.into_value(py).into_any(),
            position: position.text(),
        }
        .into_py_any(py),
        Stop::OverBound => ResultOverBound.into_py_any(py),
    }
}

fn written_object(py: Python<'_>, written: Written) -> PyResult<Py<PyAny>> {
    EncodedText {
        blocks: written.blocks,
        byte_count: written.byte_count,
        unit_calls: written.unit_calls,
    }
    .into_py_any(py)
}

/// A walk that gave the thread back with more to write. `work` is the count
/// of the walk so far: the values that it begun, the bytes that it wrote and
/// the bytes that its codecs read back. It grows at every step.
#[pyclass(module = "horsies._core", frozen)]
pub struct EncodeYielded {
    #[pyo3(get)]
    work: u64,
}

/// The walk of one result, in steps. `step` writes until its budget is spent
/// and then gives the thread back, so the caller runs other work between two
/// steps. The walk keeps the value and what it has not written yet. After
/// `step` gave a result other than `EncodeYielded`, or raised, the walk is
/// over: `release` drops what it still holds.
#[pyclass(module = "horsies._core")]
pub struct EncodeRun {
    plan: Py<EncodePlan>,
    spans: Py<PyAny>,
    walk: Walk,
    over: bool,
}

#[pymethods]
impl EncodeRun {
    /// A walk of the ok `value` by `plan`. `spans` is the `ExcludedSpans` of
    /// the run: each step keeps its span open, and shuts it around a codec
    /// that can run task code.
    #[new]
    fn new(
        plan: &Bound<'_, EncodePlan>,
        value: &Bound<'_, PyAny>,
        spans: &Bound<'_, PyAny>,
    ) -> Self {
        Self {
            plan: plan.clone().unbind(),
            spans: spans.clone().unbind(),
            walk: Walk::new(value.clone().unbind(), output_bound()),
            over: false,
        }
    }

    /// Write until `values` credits or `bytes` bytes are spent, or the result
    /// is whole: `EncodeYielded` (more to write), `EncodedText`,
    /// `WalkRefused`, `UnitRaised` or `ResultOverBound`. A value costs one
    /// credit, and a position that goes to a codec costs `unit_weight`
    /// more. Raises what a call of the walk itself raises (not what a codec
    /// raises), and `RuntimeError` for a step after the walk was over.
    fn step(
        &mut self,
        py: Python<'_>,
        values: u64,
        bytes: usize,
        unit_weight: u64,
    ) -> PyResult<Py<PyAny>> {
        if self.over {
            return Err(PyRuntimeError::new_err(
                "the walk was stepped after it ended",
            ));
        }
        let budget = Budget {
            values: values.max(1),
            bytes: bytes.max(1),
            unit_weight,
        };
        self.run_step(py, budget)
    }

    /// Drop at most `values` of the entries that the walk still holds. True
    /// when it holds nothing. Call it after the walk is over and its result
    /// is not used (a stop, a refusal), with a turn of the loop between two
    /// calls.
    fn release(&mut self, values: usize) -> bool {
        self.over = true;
        self.walk.release(values)
    }

    /// The work of the walk so far.
    #[getter]
    fn work(&self) -> u64 {
        self.walk.work()
    }
}

impl EncodeRun {
    fn run_step(&mut self, py: Python<'_>, budget: Budget) -> PyResult<Py<PyAny>> {
        let plan = self.plan.clone_ref(py);
        let spans = self.spans.bind(py).clone();
        let stepper = Stepper::new(py, &plan.get().plan, &mut self.walk, spans, budget);
        match stepper.run() {
            Ok(StepEnd::Yielded) => EncodeYielded {
                work: self.walk.work(),
            }
            .into_py_any(py),
            Ok(StepEnd::Done(written)) => {
                self.over = true;
                written_object(py, written)
            }
            Err(stop) => {
                self.over = true;
                stopped_object(py, stop)
            }
        }
    }
}

/// Write the envelope of the ok `value` by `plan` in one step: `EncodedText`,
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
    let mut run = EncodeRun::new(plan, value, spans);
    match run.run_step(py, Budget::UNLIMITED)? {
        stepped if stepped.bind(py).is_instance_of::<EncodeYielded>() => Err(
            PyRuntimeError::new_err("a walk with no budget bound gave the thread back"),
        ),
        done => Ok(done),
    }
}

/// Maximum JSON nesting depth allowed for user values.
const MAX_USER_VALUE_DEPTH: usize = 200;

/// Encode a JSON-native Python value into strict canonical UTF-8 JSON bytes
/// matching Python `json.dumps(..., ensure_ascii=False, separators=(',', ':'),
/// allow_nan=False)`. Rejects NaN, Infinity, lone surrogates, unsupported types,
/// nesting above 200, and sizes above `STORED_VALUE_MAXIMUM`.
#[pyfunction]
fn encode_user_value<'py>(
    py: Python<'py>,
    value: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyBytes>> {
    let mut out = blocks::OutputBlocks::new(STORED_VALUE_MAXIMUM);
    write_json_value(&mut out, value, 0)?;
    Ok(PyBytes::new(py, &out.into_bytes()))
}

fn write_json_value(
    out: &mut blocks::OutputBlocks,
    value: &Bound<'_, PyAny>,
    depth: usize,
) -> PyResult<()> {
    if depth > MAX_USER_VALUE_DEPTH {
        return Err(PyValueError::new_err(format!(
            "value nesting depth exceeds {MAX_USER_VALUE_DEPTH}"
        )));
    }
    if value.is_none() {
        return out
            .push(b"null")
            .map_err(|_| PyValueError::new_err("encoded value exceeds STORED_VALUE_MAXIMUM"));
    }
    if let Ok(b) = value.cast::<PyBool>() {
        return text::push_bool(out, b.is_true())
            .map_err(|_| PyValueError::new_err("encoded value exceeds STORED_VALUE_MAXIMUM"));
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
            Err(text::FloatStop::OverBound(_)) => Err(PyValueError::new_err(
                "encoded value exceeds STORED_VALUE_MAXIMUM",
            )),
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
    let ty_name = value.get_type().name()?.to_string_lossy().into_owned();
    Err(PyTypeError::new_err(format!(
        "value of type {ty_name} is not JSON-native"
    )))
}

fn write_py_int(out: &mut blocks::OutputBlocks, value: &Bound<'_, PyInt>) -> PyResult<()> {
    let over = |_| PyValueError::new_err("encoded value exceeds STORED_VALUE_MAXIMUM");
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
    let over = |_| PyValueError::new_err("encoded value exceeds STORED_VALUE_MAXIMUM");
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
    let over = |_| PyValueError::new_err("encoded value exceeds STORED_VALUE_MAXIMUM");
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
    let over = |_| PyValueError::new_err("encoded value exceeds STORED_VALUE_MAXIMUM");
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

pub fn add_encode(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<EncodePlan>()?;
    module.add_class::<EncodedText>()?;
    module.add_class::<WalkRefused>()?;
    module.add_class::<UnitRaised>()?;
    module.add_class::<ResultOverBound>()?;
    module.add_class::<EncodeRun>()?;
    module.add_class::<EncodeYielded>()?;
    module.add_function(wrap_pyfunction!(build_encode_plan, module)?)?;
    module.add_function(wrap_pyfunction!(encode_ok_value, module)?)?;
    module.add_function(wrap_pyfunction!(encode_user_value, module)?)?;
    Ok(())
}
