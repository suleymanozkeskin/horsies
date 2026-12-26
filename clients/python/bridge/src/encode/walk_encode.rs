//! Single-pass native Rust typed & untyped encoder: Python value -> canonical
//! UTF-8 JSON bytes straight into `OutputBlocks` (1 MiB fixed blocks, stopping
//! immediately at `limit`, zero intermediate Python/serde trees).
//!
//! Features:
//! - Explicit heap stack `Vec<EncodeFrame>` enforcing `MAX_VALUE_JSON_DEPTH = 200`
//!   with zero risk of stack overflow and time-sliced stepping.
//! - Zero-allocation inline fast path for flat/nested dataclasses (`Py_TYPE`
//!   pointer check + `getattr` on inline values / slots + cached `tp_traverse`
//!   undeclared-member check without materializing `__dict__` + pre-escaped
//!   JSON key slices + stack `zmij`/`itoa` scalars).
//! - Exact cross-representation compatibility (e.g. `dict` for
//!   `Dataclass`/`BaseModel`, `int` for `float`, `tuple` for `list`, `str` for
//!   `UUID`/`datetime`, custom `__post_init__` / pydantic validators).
//! - Zero Rust locks held while accessing or dropping any Python object.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use chrono::{DateTime, Datelike, FixedOffset, NaiveDate, Timelike, Utc};
use horsies_core::text_forms::{TaskRunIdText, WorkflowRunIdText};
use horsies_core::values::MAX_VALUE_JSON_DEPTH;
use pyo3::exceptions::{PyAttributeError, PyRuntimeError, PyValueError};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{
    PyBool, PyBytes, PyDict, PyFloat, PyFrozenSet, PyInt, PyIterator, PyList, PySet, PyString,
    PyTuple,
};

use super::blocks::{OutputBlocks, OverBound};
use super::error::{FailureKind, FailurePhase, PathSeg, WalkError, WalkFailure};
use super::json_scan::{canonicalize_json_into, CanonicalizeError};
use super::output::EncodedOutput;
use super::plan::{
    resolve_tp_traverse, CodecHelpers, DataclassSpec, EnumSpec, LiteralSpec, NodeId, OpaqueIdKind,
    PlanNode, PydanticSpec, TypePlan, TypedDictSpec, UnionSpec,
};
use super::text::{self, FloatStop};
use super::walk_decode::{decode_slice_node, py_int_max_str_digits};

/// Check the time budget every N encoded items when a slice deadline is active.
const STEP_CHECK_MASK: u32 = 3;

/// Core wire bound on integer digits (matches `horsies_core` `MAX_INT_DIGITS`).
const CORE_MAX_INT_DIGITS: usize = 4300;

// --- Public one-shot entry points ---

pub(super) fn encode_one_shot_bytes<'py>(
    py: Python<'py>,
    plan: &TypePlan,
    value: &Bound<'py, PyAny>,
    limit: usize,
) -> PyResult<Bound<'py, PyAny>> {
    let helpers = plan.helpers.bind(py).get();
    let max_int_digits = py_int_max_str_digits(py);
    let mut state = EncodeState::new(
        Arc::clone(&plan.nodes),
        plan.root,
        plan.helpers.clone_ref(py),
        value.clone().unbind(),
        limit,
        max_int_digits,
    );
    match state.run_until(py, None) {
        Ok(EncodeStepOutcome::Done { blocks, .. }) => {
            let py_bytes = blocks.into_pybytes(py)?;
            Ok((true, py_bytes).into_pyobject(py)?.into_any())
        }
        Ok(EncodeStepOutcome::Paused) => Err(PyRuntimeError::new_err(
            "one-shot encode paused unexpectedly",
        )),
        Err(WalkError::Failure(failure)) => {
            let phase = failure_phase_str(&failure);
            let py_fail = failure.to_py_failure(py, helpers)?;
            Ok((false, (phase, py_fail)).into_pyobject(py)?.into_any())
        }
        Err(WalkError::Py(err)) => Err(err),
    }
}

pub(super) fn encode_one_shot_output<'py>(
    py: Python<'py>,
    plan: &TypePlan,
    value: &Bound<'py, PyAny>,
    limit: usize,
) -> PyResult<Bound<'py, PyAny>> {
    let helpers = plan.helpers.bind(py).get();
    let max_int_digits = py_int_max_str_digits(py);
    let mut state = EncodeState::new(
        Arc::clone(&plan.nodes),
        plan.root,
        plan.helpers.clone_ref(py),
        value.clone().unbind(),
        limit,
        max_int_digits,
    );
    match state.run_until(py, None) {
        Ok(EncodeStepOutcome::Done { blocks, proven }) => {
            let result_blocks = if proven {
                blocks.into_proven_result_blocks()
            } else {
                blocks.into_result_blocks()
            };
            let output = Py::new(py, EncodedOutput::from_result_blocks(result_blocks))?;
            Ok((true, output).into_pyobject(py)?.into_any())
        }
        Ok(EncodeStepOutcome::Paused) => Err(PyRuntimeError::new_err(
            "one-shot encode paused unexpectedly",
        )),
        Err(WalkError::Failure(failure)) => {
            let phase = failure_phase_str(&failure);
            let py_fail = failure.to_py_failure(py, helpers)?;
            Ok((false, (phase, py_fail)).into_pyobject(py)?.into_any())
        }
        Err(WalkError::Py(err)) => Err(err),
    }
}

/// Time-budgeted incremental encoder.
///
/// Zero Rust locks held across any Python access or drop.
#[pyclass(module = "horsies._core", frozen)]
pub struct EncodeStepper {
    state: Mutex<Option<EncodeState>>,
    helpers: Py<CodecHelpers>,
    as_output: bool,
}

impl EncodeStepper {
    pub(super) fn start(
        py: Python<'_>,
        plan: &TypePlan,
        value: &Bound<'_, PyAny>,
        limit: usize,
        as_output: bool,
    ) -> PyResult<Self> {
        let max_int_digits = py_int_max_str_digits(py);
        let state = EncodeState::new(
            Arc::clone(&plan.nodes),
            plan.root,
            plan.helpers.clone_ref(py),
            value.clone().unbind(),
            limit,
            max_int_digits,
        );
        Ok(Self {
            state: Mutex::new(Some(state)),
            helpers: plan.helpers.clone_ref(py),
            as_output,
        })
    }
}

#[pymethods]
impl EncodeStepper {
    /// Advance encoding for at most `budget_us` microseconds (default 5000 us = 5 ms).
    /// Returns:
    /// - `None` if paused (more work remains)
    /// - `(True, bytes | EncodedOutput)` when finished
    /// - `(False, (phase, failure))` on codec refusal.
    #[pyo3(signature = (budget_us=5000))]
    fn step<'py>(&self, py: Python<'py>, budget_us: u64) -> PyResult<Bound<'py, PyAny>> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .ok_or_else(|| {
                PyRuntimeError::new_err("EncodeStepper is already running or finished")
            })?;
        // Lock dropped BEFORE touching any Python object.
        let helpers = self.helpers.bind(py).get();
        let deadline = Some(Instant::now() + Duration::from_micros(budget_us));
        match state.run_until(py, deadline) {
            Ok(EncodeStepOutcome::Paused) => {
                let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                *guard = Some(state);
                Ok(py.None().into_bound(py))
            }
            Ok(EncodeStepOutcome::Done { blocks, proven }) => {
                if self.as_output {
                    let result_blocks = if proven {
                        blocks.into_proven_result_blocks()
                    } else {
                        blocks.into_result_blocks()
                    };
                    let output = Py::new(py, EncodedOutput::from_result_blocks(result_blocks))?;
                    Ok((true, output).into_pyobject(py)?.into_any())
                } else {
                    let py_bytes = blocks.into_pybytes(py)?;
                    Ok((true, py_bytes).into_pyobject(py)?.into_any())
                }
            }
            Err(WalkError::Failure(failure)) => {
                let phase = failure_phase_str(&failure);
                let py_fail = failure.to_py_failure(py, helpers)?;
                Ok((false, (phase, py_fail)).into_pyobject(py)?.into_any())
            }
            Err(WalkError::Py(err)) => Err(err),
        }
    }
}

const fn failure_phase_str(failure: &WalkFailure) -> &'static str {
    if matches!(failure.kind, FailureKind::OverBound { .. }) {
        return "over_bound";
    }
    match failure.phase {
        FailurePhase::Encode => "encode",
        FailurePhase::Decode => "decode",
    }
}

enum EncodeStepOutcome {
    Done { blocks: OutputBlocks, proven: bool },
    Paused,
}

/// Active container frame on the explicit encode stack.
enum EncodeFrame {
    List {
        elem: NodeId,
        seq: Py<PyAny>,
        is_pylist: bool,
        index: usize,
        len: usize,
    },
    ListIter {
        elem: NodeId,
        iter: Py<PyIterator>,
        index: usize,
    },
    TupleFixed {
        node: NodeId,
        seq: Py<PyAny>,
        is_pytuple: bool,
        index: usize,
        len: usize,
    },
    Dict {
        key_node: NodeId,
        val_node: NodeId,
        key_is_plain_str: bool,
        entries: Vec<(Py<PyAny>, Py<PyAny>)>,
        index: usize,
    },
    Dataclass {
        node: NodeId,
        obj: Py<PyAny>,
        dict: Option<Py<PyDict>>,
        index: usize,
    },
    TypedDict {
        node: NodeId,
        entries: Vec<(String, usize, Py<PyAny>)>,
        index: usize,
    },
    Pydantic {
        node: NodeId,
        obj: Py<PyAny>,
        index: usize,
    },
    AnyList {
        seq: Py<PyAny>,
        is_pylist: bool,
        index: usize,
        len: usize,
    },
    AnyListIter {
        iter: Py<PyIterator>,
        index: usize,
    },
    AnyDict {
        entries: Vec<(Py<PyAny>, Py<PyAny>)>,
        index: usize,
    },
    AnyRecord {
        fields: Vec<(String, Py<PyAny>)>,
        index: usize,
    },
}

struct EncodeState {
    nodes: Arc<Vec<PlanNode>>,
    root: NodeId,
    helpers: Py<CodecHelpers>,
    root_val: Option<Py<PyAny>>,
    out: OutputBlocks,
    frames: Vec<EncodeFrame>,
    max_int_digits: usize,
    ops: u32,
    /// True while every byte written into `out` was proven to satisfy
    /// `TextRule::UserValue` (strict JSON, depth <= 200, no engine key,
    /// no duplicate key). Cleared if a raw `EncodedValue` or non-`dict`
    /// custom `Mapping` or cross-representation path runs.
    proven_user_value: bool,
}

impl EncodeState {
    fn new(
        nodes: Arc<Vec<PlanNode>>,
        root: NodeId,
        helpers: Py<CodecHelpers>,
        root_val: Py<PyAny>,
        limit: usize,
        max_int_digits: usize,
    ) -> Self {
        Self {
            nodes,
            root,
            helpers,
            root_val: Some(root_val),
            out: OutputBlocks::new(limit),
            frames: Vec::new(),
            max_int_digits,
            ops: 0,
            proven_user_value: true,
        }
    }

    #[cold]
    fn current_path(&self) -> Vec<PathSeg> {
        let mut path = Vec::with_capacity(self.frames.len());
        for frame in &self.frames {
            match frame {
                EncodeFrame::List { index, .. }
                | EncodeFrame::ListIter { index, .. }
                | EncodeFrame::TupleFixed { index, .. }
                | EncodeFrame::AnyList { index, .. }
                | EncodeFrame::AnyListIter { index, .. } => {
                    path.push(PathSeg::Index(index.saturating_sub(1)));
                }
                EncodeFrame::Dict { index, .. } | EncodeFrame::AnyDict { index, .. } => {
                    path.push(PathSeg::Entry(index.saturating_sub(1)));
                }
                EncodeFrame::Dataclass { node, index, .. } => {
                    if let PlanNode::Dataclass(spec) = &self.nodes[*node] {
                        if let Some(f) = spec.fields.get(index.saturating_sub(1)) {
                            path.push(PathSeg::Field(f.name.clone()));
                        }
                    }
                }
                EncodeFrame::TypedDict { entries, index, .. } => {
                    if let Some((name, _, _)) = entries.get(index.saturating_sub(1)) {
                        path.push(PathSeg::Field(name.clone()));
                    }
                }
                EncodeFrame::Pydantic { node, index, .. } => {
                    if let PlanNode::PydanticModel(spec) = &self.nodes[*node] {
                        if let Some(f) = spec.fields.get(index.saturating_sub(1)) {
                            path.push(PathSeg::Field(f.name.clone()));
                        }
                    }
                }
                EncodeFrame::AnyRecord { fields, index } => {
                    if let Some((name, _)) = fields.get(index.saturating_sub(1)) {
                        path.push(PathSeg::Field(name.clone()));
                    }
                }
            }
        }
        path
    }

    fn run_until(
        &mut self,
        py: Python<'_>,
        deadline: Option<Instant>,
    ) -> Result<EncodeStepOutcome, WalkError> {
        let helpers = self.helpers.bind(py).get();

        if let Some(val) = self.root_val.take() {
            self.encode_value_step(py, helpers, self.root, val.bind(py))?;
        }

        while !self.frames.is_empty() {
            if let Some(limit_at) = deadline {
                self.ops = self.ops.wrapping_add(1);
                if (self.ops & STEP_CHECK_MASK) == 0 && Instant::now() >= limit_at {
                    return Ok(EncodeStepOutcome::Paused);
                }
            }
            self.step_top_frame(py, helpers, deadline)?;
        }

        let blocks = std::mem::replace(&mut self.out, OutputBlocks::new(0));
        Ok(EncodeStepOutcome::Done {
            blocks,
            proven: self.proven_user_value,
        })
    }

    fn step_top_frame(
        &mut self,
        py: Python<'_>,
        helpers: &CodecHelpers,
        deadline: Option<Instant>,
    ) -> Result<(), WalkError> {
        // Hot-loop specialization for `List`: process multiple scalar / flat-dataclass
        // items in a tight loop without returning to the outer match per element!
        if let Some(EncodeFrame::List { .. }) = self.frames.last() {
            return self.step_list_frame(py, helpers, deadline);
        }

        let Some(frame) = self.frames.last_mut() else {
            return Ok(());
        };
        match frame {
            EncodeFrame::List { .. } => unreachable!("handled above"),
            EncodeFrame::ListIter { elem, iter, index } => {
                let elem_node = *elem;
                let iter_ref = iter.clone_ref(py);
                let next_opt = iter_ref.bind(py).clone().next();
                match next_opt {
                    None => {
                        self.out.push_byte(b']').map_err(|_| self.over_bound())?;
                        let _ = self.frames.pop();
                        return Ok(());
                    }
                    Some(Err(err)) => return Err(WalkError::Py(err)),
                    Some(Ok(item)) => {
                        let i = *index;
                        *index += 1;
                        if i > 0 {
                            self.out.push_byte(b',').map_err(|_| self.over_bound())?;
                        }
                        return self.encode_value_step(py, helpers, elem_node, &item);
                    }
                }
            }
            EncodeFrame::TupleFixed {
                node,
                seq,
                is_pytuple,
                index,
                len,
            } => {
                if *index >= *len {
                    self.out.push_byte(b']').map_err(|_| self.over_bound())?;
                    let _ = self.frames.pop();
                    return Ok(());
                }
                let i = *index;
                let node_id = *node;
                let is_tup = *is_pytuple;
                let seq_ref = seq.clone_ref(py);
                *index += 1;
                if i > 0 {
                    self.out.push_byte(b',').map_err(|_| self.over_bound())?;
                }
                let elem_node = match &self.nodes[node_id] {
                    PlanNode::TupleFixed { elems } => elems[i],
                    _ => unreachable!("TupleFixed node"),
                };
                let item = seq_get_item(py, seq_ref.bind(py), is_tup, false, i)?;
                self.encode_value_step(py, helpers, elem_node, &item)
            }
            EncodeFrame::Dict {
                key_node,
                val_node,
                key_is_plain_str,
                entries,
                index,
            } => {
                if *index >= entries.len() {
                    self.out.push_byte(b'}').map_err(|_| self.over_bound())?;
                    let _ = self.frames.pop();
                    return Ok(());
                }
                let i = *index;
                let kn = *key_node;
                let vn = *val_node;
                let plain_str = *key_is_plain_str;
                let k = entries[i].0.clone_ref(py);
                let v = entries[i].1.clone_ref(py);
                *index += 1;
                if i > 0 {
                    self.out.push_byte(b',').map_err(|_| self.over_bound())?;
                }
                let k_bound = k.bind(py);
                if let Err(e) = self.write_dict_key(py, helpers, kn, plain_str, k_bound, i) {
                    return Err(e);
                }
                self.out.push_byte(b':').map_err(|_| self.over_bound())?;
                self.encode_value_step(py, helpers, vn, v.bind(py))
            }
            EncodeFrame::Dataclass {
                node,
                obj,
                dict,
                index,
            } => {
                let node_id = *node;
                let PlanNode::Dataclass(spec) = &self.nodes[node_id] else {
                    unreachable!("Dataclass node");
                };
                if *index >= spec.fields.len() {
                    self.out.push_byte(b'}').map_err(|_| self.over_bound())?;
                    let _ = self.frames.pop();
                    return Ok(());
                }
                let i = *index;
                let fnode = spec.fields[i].node;
                let py_name = spec.fields[i].py_name.clone_ref(py);
                check_not_engine_key(&spec.fields[i].name, self.out.len() + usize::from(i > 0))
                    .map_err(|e| attach_encode_path(self, e))?;
                let key_bytes = if i == 0 {
                    &spec.fields[i].key_first
                } else {
                    &spec.fields[i].key_next
                };
                self.out.push(key_bytes).map_err(|_| self.over_bound())?;
                let val_bound: Bound<'_, PyAny> = if let Some(d) = dict {
                    match d.bind(py).get_item(py_name.bind(py))? {
                        Some(v) => v,
                        None => obj.bind(py).getattr(py_name.bind(py))?,
                    }
                } else {
                    obj.bind(py).getattr(py_name.bind(py))?
                };
                *index += 1;
                self.encode_value_step(py, helpers, fnode, &val_bound)
            }
            EncodeFrame::TypedDict {
                node,
                entries,
                index,
            } => {
                if *index >= entries.len() {
                    self.out.push_byte(b'}').map_err(|_| self.over_bound())?;
                    let _ = self.frames.pop();
                    return Ok(());
                }
                let i = *index;
                let node_id = *node;
                let fidx = entries[i].1;
                let v = entries[i].2.clone_ref(py);
                *index += 1;
                let PlanNode::TypedDict(spec) = &self.nodes[node_id] else {
                    unreachable!("TypedDict node");
                };
                let field = &spec.fields[fidx];
                let fnode = field.node;
                check_not_engine_key(&field.name, self.out.len() + usize::from(i > 0))
                    .map_err(|e| attach_encode_path(self, e))?;
                let key_bytes = if i == 0 {
                    &field.key_first
                } else {
                    &field.key_next
                };
                self.out.push(key_bytes).map_err(|_| self.over_bound())?;
                self.encode_value_step(py, helpers, fnode, v.bind(py))
            }
            EncodeFrame::Pydantic { node, obj, index } => {
                let node_id = *node;
                let PlanNode::PydanticModel(spec) = &self.nodes[node_id] else {
                    unreachable!("PydanticModel node");
                };
                if *index >= spec.fields.len() {
                    self.out.push_byte(b'}').map_err(|_| self.over_bound())?;
                    let _ = self.frames.pop();
                    return Ok(());
                }
                let i = *index;
                let fnode = spec.fields[i].node;
                let py_name = spec.fields[i].py_name.clone_ref(py);
                check_not_engine_key(&spec.fields[i].name, self.out.len() + usize::from(i > 0))
                    .map_err(|e| attach_encode_path(self, e))?;
                let key_bytes = if i == 0 {
                    &spec.fields[i].key_first
                } else {
                    &spec.fields[i].key_next
                };
                self.out.push(key_bytes).map_err(|_| self.over_bound())?;
                let val_bound = obj.bind(py).getattr(py_name.bind(py))?;
                *index += 1;
                self.encode_value_step(py, helpers, fnode, &val_bound)
            }
            EncodeFrame::AnyList {
                seq,
                is_pylist,
                index,
                len,
            } => {
                if *index >= *len {
                    self.out.push_byte(b']').map_err(|_| self.over_bound())?;
                    let _ = self.frames.pop();
                    return Ok(());
                }
                let i = *index;
                let is_list = *is_pylist;
                let seq_ref = seq.clone_ref(py);
                *index += 1;
                if i > 0 {
                    self.out.push_byte(b',').map_err(|_| self.over_bound())?;
                }
                let item = seq_get_item(py, seq_ref.bind(py), !is_list, is_list, i)?;
                self.encode_any_step(py, helpers, &item)
            }
            EncodeFrame::AnyListIter { iter, index } => {
                let iter_ref = iter.clone_ref(py);
                let next_opt = iter_ref.bind(py).clone().next();
                match next_opt {
                    None => {
                        self.out.push_byte(b']').map_err(|_| self.over_bound())?;
                        let _ = self.frames.pop();
                        return Ok(());
                    }
                    Some(Err(err)) => return Err(WalkError::Py(err)),
                    Some(Ok(item)) => {
                        let i = *index;
                        *index += 1;
                        if i > 0 {
                            self.out.push_byte(b',').map_err(|_| self.over_bound())?;
                        }
                        self.encode_any_step(py, helpers, &item)
                    }
                }
            }
            EncodeFrame::AnyDict { entries, index } => {
                if *index >= entries.len() {
                    self.out.push_byte(b'}').map_err(|_| self.over_bound())?;
                    let _ = self.frames.pop();
                    return Ok(());
                }
                let i = *index;
                let k = entries[i].0.clone_ref(py);
                let v = entries[i].1.clone_ref(py);
                *index += 1;
                if i > 0 {
                    self.out.push_byte(b',').map_err(|_| self.over_bound())?;
                }
                let k_bound = k.bind(py);
                let Ok(k_str) = k_bound.cast::<PyString>() else {
                    let key_type = py_type_name(k_bound)?;
                    let mut path = self.current_path();
                    // Note: `to_json_native` reports `ObjectKeyNotText` at the mapping's path (not `[entry i]`).
                    let _ = path.pop();
                    return Err(WalkError::Failure(
                        WalkFailure::encode(FailureKind::ObjectKeyNotText { key_type })
                            .with_path(&path),
                    ));
                };
                write_py_object_key(k_str, &mut self.out, self.out.bound())
                    .map_err(|e| attach_encode_path(self, e))?;
                self.out.push_byte(b':').map_err(|_| self.over_bound())?;
                self.encode_any_step(py, helpers, v.bind(py))
            }
            EncodeFrame::AnyRecord { fields, index } => {
                if *index >= fields.len() {
                    self.out.push_byte(b'}').map_err(|_| self.over_bound())?;
                    let _ = self.frames.pop();
                    return Ok(());
                }
                let i = *index;
                let name = fields[i].0.clone();
                let v = fields[i].1.clone_ref(py);
                *index += 1;
                if i > 0 {
                    self.out.push_byte(b',').map_err(|_| self.over_bound())?;
                }
                check_not_engine_key(&name, self.out.len())
                    .map_err(|e| attach_encode_path(self, e))?;
                text::push_json_str(&mut self.out, &name).map_err(|_| self.over_bound())?;
                self.out.push_byte(b':').map_err(|_| self.over_bound())?;
                self.encode_any_step(py, helpers, v.bind(py))
            }
        }
    }

    /// Tight hot loop for `List[T]` (and `TupleVariadic[T]`): encodes flat
    /// dataclasses and scalars in-place with ZERO frame push/pop per item and
    /// checks the slice deadline every 1,024 items!
    fn step_list_frame(
        &mut self,
        py: Python<'_>,
        helpers: &CodecHelpers,
        deadline: Option<Instant>,
    ) -> Result<(), WalkError> {
        let (elem_node, seq_ref, is_pylist, start_idx, len) = match self.frames.last() {
            Some(EncodeFrame::List {
                elem,
                seq,
                is_pylist,
                index,
                len,
            }) => (*elem, seq.clone_ref(py), *is_pylist, *index, *len),
            _ => unreachable!("expected List frame"),
        };

        let seq_bound = seq_ref.bind(py);
        let depth = self.frames.len();
        let mut i = start_idx;

        // Ultra-fast specialized loop for `list[Dataclass]`!
        if let PlanNode::Dataclass(dc_spec) = &self.nodes[elem_node] {
            if !dc_spec.has_custom_validation && depth < MAX_VALUE_JSON_DEPTH {
                while i < len {
                    if let Some(limit_at) = deadline {
                        self.ops = self.ops.wrapping_add(1);
                        if (self.ops & STEP_CHECK_MASK) == 0 && Instant::now() >= limit_at {
                            if let Some(EncodeFrame::List { index, .. }) = self.frames.last_mut() {
                                *index = i;
                            }
                            return Ok(());
                        }
                    }
                    if i > 0 {
                        self.out.push_byte(b',').map_err(|_| self.over_bound())?;
                    }
                    let item = seq_get_item(py, seq_bound, !is_pylist, is_pylist, i)?;
                    if let Some(EncodeFrame::List { index, .. }) = self.frames.last_mut() {
                        *index = i + 1;
                    }
                    match try_encode_flat_dataclass(
                        py,
                        helpers,
                        &self.nodes,
                        dc_spec,
                        &item,
                        &mut self.out,
                        depth + 1,
                    ) {
                        Ok(true) => {
                            i += 1;
                            continue;
                        }
                        Ok(false) => {
                            // Compound field or non-exact type: delegate to full step for this item!
                            return self.encode_value_step(py, helpers, elem_node, &item);
                        }
                        Err(e) => return Err(attach_encode_path(self, e)),
                    }
                }
                self.out.push_byte(b']').map_err(|_| self.over_bound())?;
                let _ = self.frames.pop();
                return Ok(());
            }
        }

        // Fast loop for scalar lists (`list[int]`, `list[str]`, `list[float]`, etc.)
        // and general element lists.
        while i < len {
            if let Some(limit_at) = deadline {
                self.ops = self.ops.wrapping_add(1);
                if (self.ops & STEP_CHECK_MASK) == 0 && Instant::now() >= limit_at {
                    if let Some(EncodeFrame::List { index, .. }) = self.frames.last_mut() {
                        *index = i;
                    }
                    return Ok(());
                }
            }
            if i > 0 {
                self.out.push_byte(b',').map_err(|_| self.over_bound())?;
            }
            let item = seq_get_item(py, seq_bound, !is_pylist, is_pylist, i)?;
            if let Some(EncodeFrame::List { index, .. }) = self.frames.last_mut() {
                *index = i + 1;
            }
            match try_encode_inline_scalar(
                py,
                helpers,
                &self.nodes,
                elem_node,
                &item,
                &mut self.out,
                depth,
            ) {
                Ok(true) => {
                    i += 1;
                    continue;
                }
                Ok(false) => {
                    return self.encode_value_step(py, helpers, elem_node, &item);
                }
                Err(e) => return Err(attach_encode_path(self, e)),
            }
        }

        self.out.push_byte(b']').map_err(|_| self.over_bound())?;
        let _ = self.frames.pop();
        Ok(())
    }

    fn encode_value_step(
        &mut self,
        py: Python<'_>,
        helpers: &CodecHelpers,
        node_id: NodeId,
        val: &Bound<'_, PyAny>,
    ) -> Result<(), WalkError> {
        let depth = self.frames.len();
        if depth > MAX_VALUE_JSON_DEPTH {
            return Err(WalkError::Failure(WalkFailure::encode(
                FailureKind::NestingTooDeep {
                    limit: MAX_VALUE_JSON_DEPTH,
                },
            )));
        }

        // Fast path for scalars & Optional<scalar> with exact runtime type!
        if try_encode_inline_scalar(py, helpers, &self.nodes, node_id, val, &mut self.out, depth)
            .map_err(|e| attach_encode_path(self, e))?
        {
            return Ok(());
        }

        // Check `NodeBindingPlaceholder` before any type refusal so
        // `GraphBuildMistake(NODE_VALUE_USED_OUTSIDE_INPUT)` always fires!
        check_not_placeholder(py, helpers, val)?;

        match &self.nodes[node_id] {
            PlanNode::Any => self.encode_any_step(py, helpers, val),
            PlanNode::Optional { inner } => {
                let inner = *inner;
                if val.is_none() {
                    return self.out.push(b"null").map_err(|_| self.over_bound());
                }
                self.encode_value_step(py, helpers, inner, val)
            }
            PlanNode::List { elem } | PlanNode::TupleVariadic { elem } => {
                let elem = *elem;
                if val.cast::<PyList>().is_ok() || val.cast::<PyTuple>().is_ok() {
                    if depth >= MAX_VALUE_JSON_DEPTH {
                        return Err(WalkError::Failure(WalkFailure::encode(
                            FailureKind::NestingTooDeep {
                                limit: MAX_VALUE_JSON_DEPTH,
                            },
                        )));
                    }
                    let ty_ptr = unsafe { ffi::Py_TYPE(val.as_ptr()) };
                    let is_exact_list = ty_ptr == py.get_type::<PyList>().as_type_ptr();
                    let is_exact_tuple = ty_ptr == py.get_type::<PyTuple>().as_type_ptr();
                    self.out.push_byte(b'[').map_err(|_| self.over_bound())?;
                    if is_exact_list || is_exact_tuple {
                        let len = val.len()?;
                        if len == 0 {
                            return self.out.push_byte(b']').map_err(|_| self.over_bound());
                        }
                        self.frames.push(EncodeFrame::List {
                            elem,
                            seq: val.clone().unbind(),
                            is_pylist: is_exact_list,
                            index: 0,
                            len,
                        });
                    } else {
                        let iter = val.try_iter()?;
                        self.frames.push(EncodeFrame::ListIter {
                            elem,
                            iter: iter.unbind(),
                            index: 0,
                        });
                    }
                    return Ok(());
                }
                self.encode_cross_representation(py, helpers, node_id, val)
            }
            PlanNode::TupleFixed { elems } => {
                let expected = elems.len();
                if val.cast::<PyTuple>().is_ok() || val.cast::<PyList>().is_ok() {
                    if depth >= MAX_VALUE_JSON_DEPTH {
                        return Err(WalkError::Failure(WalkFailure::encode(
                            FailureKind::NestingTooDeep {
                                limit: MAX_VALUE_JSON_DEPTH,
                            },
                        )));
                    }
                    let len = val.len()?;
                    if len != expected {
                        // Still check encode errors inside elements first? Cross-rep handles exact order!
                        return self.encode_cross_representation(py, helpers, node_id, val);
                    }
                    self.out.push_byte(b'[').map_err(|_| self.over_bound())?;
                    if len == 0 {
                        return self.out.push_byte(b']').map_err(|_| self.over_bound());
                    }
                    let is_pytuple = val.cast::<PyTuple>().is_ok();
                    self.frames.push(EncodeFrame::TupleFixed {
                        node: node_id,
                        seq: val.clone().unbind(),
                        is_pytuple,
                        index: 0,
                        len,
                    });
                    return Ok(());
                }
                self.encode_cross_representation(py, helpers, node_id, val)
            }
            PlanNode::Set { elem, .. } => {
                let elem = *elem;
                if val.cast::<PySet>().is_ok() || val.cast::<PyFrozenSet>().is_ok() {
                    if depth >= MAX_VALUE_JSON_DEPTH {
                        return Err(WalkError::Failure(WalkFailure::encode(
                            FailureKind::NestingTooDeep {
                                limit: MAX_VALUE_JSON_DEPTH,
                            },
                        )));
                    }
                    return self.encode_set_typed(py, helpers, elem, val, depth);
                }
                self.encode_cross_representation(py, helpers, node_id, val)
            }
            PlanNode::Dict {
                key,
                val: val_node,
                key_is_plain_str,
            } => {
                let (kn, vn, plain_str) = (*key, *val_node, *key_is_plain_str);
                if let Ok(dict) = val.cast::<PyDict>() {
                    if depth >= MAX_VALUE_JSON_DEPTH {
                        return Err(WalkError::Failure(WalkFailure::encode(
                            FailureKind::NestingTooDeep {
                                limit: MAX_VALUE_JSON_DEPTH,
                            },
                        )));
                    }
                    self.out.push_byte(b'{').map_err(|_| self.over_bound())?;
                    if dict.is_empty() {
                        return self.out.push_byte(b'}').map_err(|_| self.over_bound());
                    }
                    // Fast inline pass when all entries are plain str keys + inline scalar values!
                    if plain_str && self.try_encode_flat_dict(py, helpers, vn, dict, depth + 1)? {
                        return Ok(());
                    }
                    let mut entries = Vec::with_capacity(dict.len());
                    for (k, v) in dict.iter() {
                        entries.push((k.unbind(), v.unbind()));
                    }
                    self.frames.push(EncodeFrame::Dict {
                        key_node: kn,
                        val_node: vn,
                        key_is_plain_str: plain_str,
                        entries,
                        index: 0,
                    });
                    return Ok(());
                }
                self.encode_cross_representation(py, helpers, node_id, val)
            }
            PlanNode::Dataclass(spec) => {
                let exact_match = unsafe { ffi::Py_TYPE(val.as_ptr()) }
                    == spec.cls.as_ptr().cast::<ffi::PyTypeObject>();
                if exact_match && !spec.has_custom_validation {
                    if depth >= MAX_VALUE_JSON_DEPTH {
                        return Err(WalkError::Failure(WalkFailure::encode(
                            FailureKind::NestingTooDeep {
                                limit: MAX_VALUE_JSON_DEPTH,
                            },
                        )));
                    }
                    // Fast inline path when all fields are scalars!
                    if try_encode_flat_dataclass(
                        py,
                        helpers,
                        &self.nodes,
                        spec,
                        val,
                        &mut self.out,
                        depth + 1,
                    )
                    .map_err(|e| attach_encode_path(self, e))?
                    {
                        return Ok(());
                    }
                    // Compound fields: verify no undeclared members first, then push Dataclass frame.
                    let dict_opt = check_dataclass_undeclared(py, helpers, spec, val)
                        .map_err(|e| attach_encode_path(self, e))?;
                    self.out.push_byte(b'{').map_err(|_| self.over_bound())?;
                    if spec.fields.is_empty() {
                        return self.out.push_byte(b'}').map_err(|_| self.over_bound());
                    }
                    self.frames.push(EncodeFrame::Dataclass {
                        node: node_id,
                        obj: val.clone().unbind(),
                        dict: dict_opt,
                        index: 0,
                    });
                    return Ok(());
                }
                self.encode_cross_representation(py, helpers, node_id, val)
            }
            PlanNode::TypedDict(spec) => {
                if let Ok(dict) = val.cast::<PyDict>() {
                    if depth >= MAX_VALUE_JSON_DEPTH {
                        return Err(WalkError::Failure(WalkFailure::encode(
                            FailureKind::NestingTooDeep {
                                limit: MAX_VALUE_JSON_DEPTH,
                            },
                        )));
                    }
                    // Validate keys against TypedDict marks in exact order (`unknown > missing`).
                    let mut seen = vec![false; spec.fields.len()];
                    let mut entries: Vec<(String, usize, Py<PyAny>)> =
                        Vec::with_capacity(dict.len());
                    for (pos, (k, v)) in dict.iter().enumerate() {
                        let Ok(k_str) = k.cast::<PyString>() else {
                            let key_type = py_type_name(&k)?;
                            return Err(WalkError::Failure(
                                WalkFailure::encode(FailureKind::ObjectKeyNotText { key_type })
                                    .with_path(&self.current_path()),
                            ));
                        };
                        let key_text = k_str.to_str().map_err(|_| {
                            WalkError::Failure(
                                WalkFailure::encode(FailureKind::CoreRefusedValue {
                                    detail: "string contains a lone UTF-16 surrogate".to_owned(),
                                })
                                .with_path(&self.current_path()),
                            )
                        })?;
                        let Some(fidx) = spec.lookup_field(key_text) else {
                            // Verify rest of dict encodes cleanly first (encode errors precede decode errors!).
                            return self.encode_cross_representation(py, helpers, node_id, val);
                        };
                        seen[fidx] = true;
                        entries.push((spec.fields[fidx].name.clone(), fidx, v.unbind()));
                    }
                    for (fidx, f) in spec.fields.iter().enumerate() {
                        if f.required && !seen[fidx] {
                            return self.encode_cross_representation(py, helpers, node_id, val);
                        }
                    }
                    self.out.push_byte(b'{').map_err(|_| self.over_bound())?;
                    if entries.is_empty() {
                        return self.out.push_byte(b'}').map_err(|_| self.over_bound());
                    }
                    self.frames.push(EncodeFrame::TypedDict {
                        node: node_id,
                        entries,
                        index: 0,
                    });
                    return Ok(());
                }
                self.encode_cross_representation(py, helpers, node_id, val)
            }
            PlanNode::PydanticModel(spec) => {
                let exact_match = unsafe { ffi::Py_TYPE(val.as_ptr()) }
                    == spec.cls.as_ptr().cast::<ffi::PyTypeObject>();
                if exact_match
                    && !spec.has_custom_validation
                    && !spec.has_aliases
                    && !spec.is_root_model
                {
                    if depth >= MAX_VALUE_JSON_DEPTH {
                        return Err(WalkError::Failure(WalkFailure::encode(
                            FailureKind::NestingTooDeep {
                                limit: MAX_VALUE_JSON_DEPTH,
                            },
                        )));
                    }
                    check_pydantic_undeclared(py, helpers, spec, val)
                        .map_err(|e| attach_encode_path(self, e))?;
                    self.out.push_byte(b'{').map_err(|_| self.over_bound())?;
                    if spec.fields.is_empty() {
                        return self.out.push_byte(b'}').map_err(|_| self.over_bound());
                    }
                    self.frames.push(EncodeFrame::Pydantic {
                        node: node_id,
                        obj: val.clone().unbind(),
                        index: 0,
                    });
                    return Ok(());
                }
                self.encode_cross_representation(py, helpers, node_id, val)
            }
            PlanNode::Union(spec) => {
                if val.is_none() && spec.takes_none {
                    return self.out.push(b"null").map_err(|_| self.over_bound());
                }
                // Fast O(1) runtime-class dispatch for record unions!
                let val_type = unsafe { ffi::Py_TYPE(val.as_ptr()) };
                for m in &spec.members {
                    if let Some(cls) = &m.exact_cls {
                        if val_type == cls.as_ptr().cast::<ffi::PyTypeObject>() {
                            return self.encode_value_step(py, helpers, m.node, val);
                        }
                    }
                }
                self.encode_cross_representation(py, helpers, node_id, val)
            }
            PlanNode::EncodedValue => {
                if val.is_instance(helpers.py_encoded_value.bind(py))? {
                    self.proven_user_value = false;
                    let text_obj = val.getattr(helpers.attr_text.bind(py))?;
                    let text_str = text_obj.cast::<PyString>()?.to_str().map_err(|_| {
                        WalkError::Failure(
                            WalkFailure::encode(FailureKind::CoreRefusedValue {
                                detail: "string contains a lone UTF-16 surrogate".to_owned(),
                            })
                            .with_path(&self.current_path()),
                        )
                    })?;
                    if self.frames.is_empty() {
                        return self
                            .out
                            .push(text_str.as_bytes())
                            .map_err(|_| self.over_bound());
                    }
                    return match canonicalize_json_into(
                        text_str,
                        &mut self.out,
                        depth,
                        self.max_int_digits,
                    ) {
                        Ok(()) => Ok(()),
                        Err(CanonicalizeError::OverBound) => Err(self.over_bound()),
                        Err(CanonicalizeError::DepthExceeded) => Err(WalkError::Failure(
                            WalkFailure::encode(FailureKind::NestingTooDeep {
                                limit: MAX_VALUE_JSON_DEPTH,
                            }),
                        )),
                        Err(CanonicalizeError::NotFiniteFloat) => Err(WalkError::Failure(
                            WalkFailure::encode(FailureKind::NumberNotFinite { kind: "float" })
                                .with_path(&self.current_path()),
                        )),
                        Err(CanonicalizeError::InvalidJson(detail)) => Err(WalkError::Failure(
                            WalkFailure::decode(FailureKind::BytesNotJson { detail }),
                        )),
                    };
                }
                // Any valid wire value can also be encoded as an EncodedValue!
                self.encode_any_step(py, helpers, val)
            }
            PlanNode::TaskRunRef => {
                if val.is_instance(helpers.py_task_run_ref.bind(py))? {
                    if depth >= MAX_VALUE_JSON_DEPTH {
                        return Err(WalkError::Failure(WalkFailure::encode(
                            FailureKind::NestingTooDeep {
                                limit: MAX_VALUE_JSON_DEPTH,
                            },
                        )));
                    }
                    return encode_task_run_ref(py, helpers, val, &mut self.out)
                        .map_err(|e| attach_encode_path(self, e));
                }
                self.encode_cross_representation(py, helpers, node_id, val)
            }
            PlanNode::DurableRunRef => {
                if val.is_instance(helpers.py_durable_run_ref.bind(py))? {
                    if depth >= MAX_VALUE_JSON_DEPTH {
                        return Err(WalkError::Failure(WalkFailure::encode(
                            FailureKind::NestingTooDeep {
                                limit: MAX_VALUE_JSON_DEPTH,
                            },
                        )));
                    }
                    return encode_workflow_run_ref(
                        py,
                        helpers,
                        "DURABLE_FUNCTION",
                        val,
                        &mut self.out,
                    )
                    .map_err(|e| attach_encode_path(self, e));
                }
                self.encode_cross_representation(py, helpers, node_id, val)
            }
            PlanNode::GraphRunRef => {
                if val.is_instance(helpers.py_graph_run_ref.bind(py))? {
                    if depth >= MAX_VALUE_JSON_DEPTH {
                        return Err(WalkError::Failure(WalkFailure::encode(
                            FailureKind::NestingTooDeep {
                                limit: MAX_VALUE_JSON_DEPTH,
                            },
                        )));
                    }
                    return encode_workflow_run_ref(py, helpers, "GRAPH", val, &mut self.out)
                        .map_err(|e| attach_encode_path(self, e));
                }
                self.encode_cross_representation(py, helpers, node_id, val)
            }
            PlanNode::Completed { inner } => {
                let inner = *inner;
                if val.is_instance(helpers.py_completed.bind(py))? {
                    if depth >= MAX_VALUE_JSON_DEPTH {
                        return Err(WalkError::Failure(WalkFailure::encode(
                            FailureKind::NestingTooDeep {
                                limit: MAX_VALUE_JSON_DEPTH,
                            },
                        )));
                    }
                    self.out
                        .push(br#"{"kind":"ok","value":"#)
                        .map_err(|_| self.over_bound())?;
                    let inner_v = val.getattr(helpers.attr_value.bind(py))?;
                    let mut scratch = OutputBlocks::new(self.out.remaining());
                    let mut sub = EncodeState::new(
                        Arc::clone(&self.nodes),
                        inner,
                        self.helpers.clone_ref(py),
                        inner_v.unbind(),
                        self.out.remaining(),
                        self.max_int_digits,
                    );
                    match sub.run_until(py, None) {
                        Ok(EncodeStepOutcome::Done { blocks, proven }) => {
                            self.proven_user_value &= proven;
                            scratch
                                .push_blocks(&blocks)
                                .map_err(|_| self.over_bound())?;
                        }
                        Ok(EncodeStepOutcome::Paused) => unreachable!("sync"),
                        Err(WalkError::Failure(f)) => {
                            let mut path = self.current_path();
                            path.push(PathSeg::Field("value".to_owned()));
                            return Err(WalkError::Failure(f.with_path(&path)));
                        }
                        Err(WalkError::Py(e)) => return Err(WalkError::Py(e)),
                    }
                    self.out
                        .push_blocks(&scratch)
                        .map_err(|_| self.over_bound())?;
                    return self.out.push_byte(b'}').map_err(|_| self.over_bound());
                }
                self.encode_cross_representation(py, helpers, node_id, val)
            }
            _ => self.encode_cross_representation(py, helpers, node_id, val),
        }
    }

    /// Cold-path exact wire-equivalence check when a runtime value has a
    /// different Python type than `node_id` (or has custom validators /
    /// `__post_init__` / complex union / refusal).
    ///
    /// Encodes the value's exact wire bytes (bounded by `out.remaining()`),
    /// then validates those bytes against `node_id` through our single native
    /// `walk_decode`, guaranteeing 100% Rule 1 parity with `encode_value` +
    /// `decode_bytes`!
    #[cold]
    fn encode_cross_representation(
        &mut self,
        py: Python<'_>,
        helpers: &CodecHelpers,
        node_id: NodeId,
        val: &Bound<'_, PyAny>,
    ) -> Result<(), WalkError> {
        self.proven_user_value = false;
        let remaining = self.out.remaining();
        let depth = self.frames.len();
        let mut scratch = OutputBlocks::new(remaining);
        encode_any_into_at_depth(py, helpers, val, &mut scratch, depth, self.max_int_digits)
            .map_err(|e| attach_encode_path(self, e))?;
        let bytes = scratch.into_bytes();
        // Validate those exact wire bytes against `node_id`!
        let _ = decode_slice_node(
            py,
            &self.nodes,
            node_id,
            &self.helpers,
            &bytes,
            None,
            self.max_int_digits,
        )
        .map_err(|e| attach_encode_path(self, e))?;
        self.out.push(&bytes).map_err(|_| self.over_bound())
    }

    fn try_encode_flat_dict(
        &mut self,
        py: Python<'_>,
        helpers: &CodecHelpers,
        val_node: NodeId,
        dict: &Bound<'_, PyDict>,
        child_depth: usize,
    ) -> Result<bool, WalkError> {
        // Only run flat fast path if `val_node` is a scalar or Optional<scalar>.
        if !is_inline_scalar_node(&self.nodes, val_node) {
            return Ok(false);
        }
        // Snapshot position only if we hit a cross-type (rare); otherwise stream directly!
        let mut idx = 0usize;
        for (k, v) in dict.iter() {
            let Ok(k_str) = k.cast::<PyString>() else {
                let key_type = py_type_name(&k)?;
                return Err(WalkError::Failure(
                    WalkFailure::encode(FailureKind::ObjectKeyNotText { key_type })
                        .with_path(&self.current_path()),
                ));
            };
            if idx > 0 {
                self.out.push_byte(b',').map_err(|_| self.over_bound())?;
            }
            write_py_object_key(k_str, &mut self.out, self.out.bound()).map_err(|e| match e {
                WalkError::Failure(f) => {
                    let mut p = self.current_path();
                    p.push(PathSeg::Entry(idx));
                    WalkError::Failure(f.with_path(&p))
                }
                WalkError::Py(e) => WalkError::Py(e),
            })?;
            self.out.push_byte(b':').map_err(|_| self.over_bound())?;
            match try_encode_inline_scalar(
                py,
                helpers,
                &self.nodes,
                val_node,
                &v,
                &mut self.out,
                child_depth,
            ) {
                Ok(true) => {}
                Ok(false) => {
                    // Cross-representation value for this entry: validate & write it cleanly!
                    let remaining = self.out.remaining();
                    let mut scratch = OutputBlocks::new(remaining);
                    encode_any_into_at_depth(
                        py,
                        helpers,
                        &v,
                        &mut scratch,
                        child_depth,
                        self.max_int_digits,
                    )
                    .map_err(|e| match e {
                        WalkError::Failure(f) => {
                            let mut p = self.current_path();
                            p.push(PathSeg::Entry(idx));
                            WalkError::Failure(f.with_path(&p))
                        }
                        WalkError::Py(e) => WalkError::Py(e),
                    })?;
                    let bytes = scratch.into_bytes();
                    let _ = decode_slice_node(
                        py,
                        &self.nodes,
                        val_node,
                        &self.helpers,
                        &bytes,
                        None,
                        self.max_int_digits,
                    )
                    .map_err(|e| match e {
                        WalkError::Failure(f) => {
                            let mut p = self.current_path();
                            p.push(PathSeg::Entry(idx));
                            WalkError::Failure(f.with_path(&p))
                        }
                        WalkError::Py(e) => WalkError::Py(e),
                    })?;
                    self.out.push(&bytes).map_err(|_| self.over_bound())?;
                }
                Err(e) => {
                    return Err(match e {
                        WalkError::Failure(f) => {
                            let mut p = self.current_path();
                            p.push(PathSeg::Entry(idx));
                            WalkError::Failure(f.with_path(&p))
                        }
                        WalkError::Py(e) => WalkError::Py(e),
                    });
                }
            }
            idx += 1;
        }
        self.out.push_byte(b'}').map_err(|_| self.over_bound())?;
        Ok(true)
    }

    fn write_dict_key(
        &mut self,
        py: Python<'_>,
        helpers: &CodecHelpers,
        key_node: NodeId,
        key_is_plain_str: bool,
        k: &Bound<'_, PyAny>,
        entry_pos: usize,
    ) -> Result<(), WalkError> {
        let Ok(k_str) = k.cast::<PyString>() else {
            let key_type = py_type_name(k)?;
            let mut path = self.current_path();
            let _ = path.pop(); // ObjectKeyNotText attaches at mapping path
            return Err(WalkError::Failure(
                WalkFailure::encode(FailureKind::ObjectKeyNotText { key_type }).with_path(&path),
            ));
        };
        if key_is_plain_str {
            return write_py_object_key(k_str, &mut self.out, self.out.bound())
                .map_err(|e| attach_encode_path(self, e));
        }
        // Validate key against narrower key type (`Literal`, `StrEnum`, `UUID`, etc.).
        let key_offset = self.out.len();
        let mut key_buf = OutputBlocks::new(self.out.remaining());
        write_py_object_key_at(k_str, &mut key_buf, self.out.remaining(), key_offset)
            .map_err(|e| attach_encode_path(self, e))?;
        let key_bytes = key_buf.into_bytes();
        let _ = decode_slice_node(
            py,
            &self.nodes,
            key_node,
            &self.helpers,
            &key_bytes,
            None,
            self.max_int_digits,
        )
        .map_err(|e| match e {
            WalkError::Failure(f) => {
                let mut path = self.current_path();
                if let Some(last) = path.last_mut() {
                    *last = PathSeg::KeyOfEntry(entry_pos);
                }
                WalkError::Failure(f.with_path(&path))
            }
            WalkError::Py(e) => WalkError::Py(e),
        })?;
        let _ = helpers;
        self.out.push(&key_bytes).map_err(|_| self.over_bound())
    }

    fn encode_set_typed(
        &mut self,
        py: Python<'_>,
        helpers: &CodecHelpers,
        elem_node: NodeId,
        val: &Bound<'_, PyAny>,
        depth: usize,
    ) -> Result<(), WalkError> {
        let remaining = self.out.remaining();
        let mut encoded_items: Vec<Vec<u8>> = Vec::with_capacity(val.len()?);
        let mut total_bytes = 2usize; // '[' + ']'
        for (idx, item_res) in val.try_iter()?.enumerate() {
            let item = item_res?;
            let item_budget = remaining.saturating_sub(total_bytes);
            let mut sub = EncodeState::new(
                Arc::clone(&self.nodes),
                elem_node,
                self.helpers.clone_ref(py),
                item.unbind(),
                item_budget,
                self.max_int_digits,
            );
            // Preserve nesting depth so `depth + 1` applies inside set items!
            // Set elements are at `depth + 1`.
            let bytes = match encode_sub_at_depth(py, helpers, &mut sub, depth + 1) {
                Ok(b) => {
                    self.proven_user_value &= sub.proven_user_value;
                    b
                }
                Err(WalkError::Failure(f)) => {
                    let mut path = self.current_path();
                    path.push(PathSeg::Index(idx));
                    return Err(WalkError::Failure(f.with_path(&path)));
                }
                Err(WalkError::Py(e)) => return Err(WalkError::Py(e)),
            };
            if idx > 0 {
                total_bytes = total_bytes.saturating_add(1);
            }
            total_bytes = total_bytes.saturating_add(bytes.len());
            if total_bytes > remaining {
                return Err(self.over_bound());
            }
            encoded_items.push(bytes);
        }
        encoded_items.sort_unstable();
        self.out.push_byte(b'[').map_err(|_| self.over_bound())?;
        for (i, item_bytes) in encoded_items.iter().enumerate() {
            if i > 0 {
                self.out.push_byte(b',').map_err(|_| self.over_bound())?;
            }
            self.out.push(item_bytes).map_err(|_| self.over_bound())?;
        }
        self.out.push_byte(b']').map_err(|_| self.over_bound())
    }

    /// Untyped JSON-native wire encode step (`PlanNode::Any` / `encode_value`).
    fn encode_any_step(
        &mut self,
        py: Python<'_>,
        helpers: &CodecHelpers,
        val: &Bound<'_, PyAny>,
    ) -> Result<(), WalkError> {
        let depth = self.frames.len();
        if depth > MAX_VALUE_JSON_DEPTH {
            return Err(WalkError::Failure(WalkFailure::encode(
                FailureKind::NestingTooDeep {
                    limit: MAX_VALUE_JSON_DEPTH,
                },
            )));
        }
        if try_encode_any_scalar(
            py,
            helpers,
            val,
            &mut self.out,
            depth,
            self.max_int_digits,
            &mut self.proven_user_value,
        )
        .map_err(|e| attach_encode_path(self, e))?
        {
            return Ok(());
        }
        // Compound untyped Python values:
        if val.cast::<PyList>().is_ok() || val.cast::<PyTuple>().is_ok() {
            if depth >= MAX_VALUE_JSON_DEPTH {
                return Err(WalkError::Failure(WalkFailure::encode(
                    FailureKind::NestingTooDeep {
                        limit: MAX_VALUE_JSON_DEPTH,
                    },
                )));
            }
            let ty_ptr = unsafe { ffi::Py_TYPE(val.as_ptr()) };
            let is_exact_list = ty_ptr == py.get_type::<PyList>().as_type_ptr();
            let is_exact_tuple = ty_ptr == py.get_type::<PyTuple>().as_type_ptr();
            self.out.push_byte(b'[').map_err(|_| self.over_bound())?;
            if is_exact_list || is_exact_tuple {
                let len = val.len()?;
                if len == 0 {
                    return self.out.push_byte(b']').map_err(|_| self.over_bound());
                }
                self.frames.push(EncodeFrame::AnyList {
                    seq: val.clone().unbind(),
                    is_pylist: is_exact_list,
                    index: 0,
                    len,
                });
            } else {
                let iter = val.try_iter()?;
                self.frames.push(EncodeFrame::AnyListIter {
                    iter: iter.unbind(),
                    index: 0,
                });
            }
            return Ok(());
        }
        if val.cast::<PySet>().is_ok() || val.cast::<PyFrozenSet>().is_ok() {
            if depth >= MAX_VALUE_JSON_DEPTH {
                return Err(WalkError::Failure(WalkFailure::encode(
                    FailureKind::NestingTooDeep {
                        limit: MAX_VALUE_JSON_DEPTH,
                    },
                )));
            }
            self.proven_user_value = false;
            return encode_any_set(py, helpers, val, &mut self.out, depth, self.max_int_digits)
                .map_err(|e| attach_encode_path(self, e));
        }
        if let Ok(dict) = val.cast::<PyDict>() {
            if depth >= MAX_VALUE_JSON_DEPTH {
                return Err(WalkError::Failure(WalkFailure::encode(
                    FailureKind::NestingTooDeep {
                        limit: MAX_VALUE_JSON_DEPTH,
                    },
                )));
            }
            self.out.push_byte(b'{').map_err(|_| self.over_bound())?;
            if dict.is_empty() {
                return self.out.push_byte(b'}').map_err(|_| self.over_bound());
            }
            // Check all keys are `str` first (matching `to_json_native` lines 610-615!).
            let mut entries = Vec::with_capacity(dict.len());
            for (k, v) in dict.iter() {
                if k.cast::<PyString>().is_err() {
                    let key_type = py_type_name(&k)?;
                    return Err(WalkError::Failure(
                        WalkFailure::encode(FailureKind::ObjectKeyNotText { key_type })
                            .with_path(&self.current_path()),
                    ));
                }
                entries.push((k.unbind(), v.unbind()));
            }
            self.frames.push(EncodeFrame::AnyDict { entries, index: 0 });
            return Ok(());
        }
        if val.is_instance(helpers.py_mapping.bind(py))? {
            self.proven_user_value = false;
            if depth >= MAX_VALUE_JSON_DEPTH {
                return Err(WalkError::Failure(WalkFailure::encode(
                    FailureKind::NestingTooDeep {
                        limit: MAX_VALUE_JSON_DEPTH,
                    },
                )));
            }
            let items = val.call_method0("items")?;
            let mut entries = Vec::new();
            for pair in items.try_iter()? {
                let pair = pair?;
                let tup = pair.cast::<PyTuple>()?;
                let k = tup.get_item(0)?;
                let v = tup.get_item(1)?;
                if k.cast::<PyString>().is_err() {
                    let key_type = py_type_name(&k)?;
                    return Err(WalkError::Failure(
                        WalkFailure::encode(FailureKind::ObjectKeyNotText { key_type })
                            .with_path(&self.current_path()),
                    ));
                }
                entries.push((k.unbind(), v.unbind()));
            }
            self.out.push_byte(b'{').map_err(|_| self.over_bound())?;
            if entries.is_empty() {
                return self.out.push_byte(b'}').map_err(|_| self.over_bound());
            }
            self.frames.push(EncodeFrame::AnyDict { entries, index: 0 });
            return Ok(());
        }
        if val.is_instance(helpers.py_task_run_ref.bind(py))? {
            if depth >= MAX_VALUE_JSON_DEPTH {
                return Err(WalkError::Failure(WalkFailure::encode(
                    FailureKind::NestingTooDeep {
                        limit: MAX_VALUE_JSON_DEPTH,
                    },
                )));
            }
            return encode_task_run_ref(py, helpers, val, &mut self.out)
                .map_err(|e| attach_encode_path(self, e));
        }
        if val.is_instance(helpers.py_durable_run_ref.bind(py))? {
            if depth >= MAX_VALUE_JSON_DEPTH {
                return Err(WalkError::Failure(WalkFailure::encode(
                    FailureKind::NestingTooDeep {
                        limit: MAX_VALUE_JSON_DEPTH,
                    },
                )));
            }
            return encode_workflow_run_ref(py, helpers, "DURABLE_FUNCTION", val, &mut self.out)
                .map_err(|e| attach_encode_path(self, e));
        }
        if val.is_instance(helpers.py_graph_run_ref.bind(py))? {
            if depth >= MAX_VALUE_JSON_DEPTH {
                return Err(WalkError::Failure(WalkFailure::encode(
                    FailureKind::NestingTooDeep {
                        limit: MAX_VALUE_JSON_DEPTH,
                    },
                )));
            }
            return encode_workflow_run_ref(py, helpers, "GRAPH", val, &mut self.out)
                .map_err(|e| attach_encode_path(self, e));
        }
        if val.is_instance(helpers.py_completed.bind(py))? {
            if depth >= MAX_VALUE_JSON_DEPTH {
                return Err(WalkError::Failure(WalkFailure::encode(
                    FailureKind::NestingTooDeep {
                        limit: MAX_VALUE_JSON_DEPTH,
                    },
                )));
            }
            let inner = val.getattr(helpers.attr_value.bind(py))?;
            self.out
                .push(br#"{"kind":"ok","value":"#)
                .map_err(|_| self.over_bound())?;
            let mut sub_out = OutputBlocks::new(self.out.remaining());
            encode_any_into_at_depth(
                py,
                helpers,
                &inner,
                &mut sub_out,
                depth + 1,
                self.max_int_digits,
            )
            .map_err(|e| match e {
                WalkError::Failure(f) => {
                    let mut p = self.current_path();
                    p.push(PathSeg::Field("value".to_owned()));
                    WalkError::Failure(f.with_path(&p))
                }
                WalkError::Py(e) => WalkError::Py(e),
            })?;
            self.out
                .push_blocks(&sub_out)
                .map_err(|_| self.over_bound())?;
            return self.out.push_byte(b'}').map_err(|_| self.over_bound());
        }
        if val.is_instance(helpers.py_node_not_ended.bind(py))? {
            if depth >= MAX_VALUE_JSON_DEPTH {
                return Err(WalkError::Failure(WalkFailure::encode(
                    FailureKind::NestingTooDeep {
                        limit: MAX_VALUE_JSON_DEPTH,
                    },
                )));
            }
            let node_obj = val.getattr(helpers.attr_node.bind(py))?;
            let node_s = node_obj.cast::<PyString>()?;
            self.out
                .push(br#"{"kind":"not_ended","node_id":"#)
                .map_err(|_| self.over_bound())?;
            write_py_str(node_s, &mut self.out, self.out.bound())
                .map_err(|e| attach_encode_path(self, e))?;
            return self.out.push_byte(b'}').map_err(|_| self.over_bound());
        }
        if val.is_instance(helpers.py_not_completed.bind(py))? {
            if depth >= MAX_VALUE_JSON_DEPTH {
                return Err(WalkError::Failure(WalkFailure::encode(
                    FailureKind::NestingTooDeep {
                        limit: MAX_VALUE_JSON_DEPTH,
                    },
                )));
            }
            let reason = val.getattr(helpers.attr_reason.bind(py))?;
            let res = helpers
                .fn_encode_not_completed
                .bind(py)
                .call1((reason, depth + 1))?;
            let ty_name = res.get_type().name()?;
            if ty_name != "Ok" {
                let err_obj = res.getattr("error")?;
                let problem: String = err_obj.getattr("problem")?.extract()?;
                let path: String = err_obj
                    .getattr("path")
                    .and_then(|p| p.extract())
                    .unwrap_or_default();
                let mut f = WalkFailure::encode(FailureKind::Prebuilt {
                    is_encode: true,
                    py_failure: Arc::new(err_obj.unbind()),
                    problem_text: problem,
                });
                f.path = path;
                return Err(WalkError::Failure(f.with_path(&self.current_path())));
            }
            let native = res.getattr("value")?;
            return encode_json_native_into(
                py,
                &native,
                &mut self.out,
                MAX_VALUE_JSON_DEPTH - depth,
            )
            .map_err(|e| attach_encode_path(self, e));
        }

        // Untyped dataclass instance:
        let is_dc: bool = helpers.py_is_dataclass.bind(py).call1((val,))?.extract()?;
        if is_dc && !val.is_instance_of::<pyo3::types::PyType>() {
            if depth >= MAX_VALUE_JSON_DEPTH {
                return Err(WalkError::Failure(WalkFailure::encode(
                    FailureKind::NestingTooDeep {
                        limit: MAX_VALUE_JSON_DEPTH,
                    },
                )));
            }
            let fields = extract_untyped_dataclass_fields(py, helpers, val)
                .map_err(|e| attach_encode_path(self, e))?;
            self.out.push_byte(b'{').map_err(|_| self.over_bound())?;
            if fields.is_empty() {
                return self.out.push_byte(b'}').map_err(|_| self.over_bound());
            }
            self.frames
                .push(EncodeFrame::AnyRecord { fields, index: 0 });
            return Ok(());
        }

        // Untyped Pydantic BaseModel instance:
        if let Some(base_model) = &helpers.py_pydantic_base_model {
            if val.is_instance(base_model.bind(py))? {
                if depth >= MAX_VALUE_JSON_DEPTH {
                    return Err(WalkError::Failure(WalkFailure::encode(
                        FailureKind::NestingTooDeep {
                            limit: MAX_VALUE_JSON_DEPTH,
                        },
                    )));
                }
                let cls = val.get_type();
                let mf_any = cls.getattr(helpers.attr_model_fields.bind(py))?;
                let mf = mf_any.cast::<PyDict>()?;
                let mut declared: Vec<String> = Vec::with_capacity(mf.len());
                for (k, _) in mf.iter() {
                    declared.push(k.extract()?);
                }
                // Check undeclared attributes in `__dict__` + `model_extra`.
                let mut pos = 0usize;
                if let Ok(dict_any) = val.getattr(helpers.attr_dict.bind(py)) {
                    if let Ok(dict) = dict_any.cast::<PyDict>() {
                        for (k, _) in dict.iter() {
                            let k_str: String = k.extract()?;
                            if !declared.iter().any(|n| n == &k_str) {
                                let mut path = self.current_path();
                                path.push(PathSeg::Entry(pos));
                                return Err(WalkError::Failure(
                                    WalkFailure::encode(FailureKind::MemberNotInType)
                                        .with_path(&path),
                                ));
                            }
                            pos += 1;
                        }
                    }
                }
                if let Ok(extra_any) = val.getattr(helpers.attr_model_extra.bind(py)) {
                    if let Ok(extra) = extra_any.cast::<PyDict>() {
                        for (k, _) in extra.iter() {
                            let k_str: String = k.extract()?;
                            if !declared.iter().any(|n| n == &k_str) {
                                let mut path = self.current_path();
                                path.push(PathSeg::Entry(pos));
                                return Err(WalkError::Failure(
                                    WalkFailure::encode(FailureKind::MemberNotInType)
                                        .with_path(&path),
                                ));
                            }
                            pos += 1;
                        }
                    }
                }
                let mut fields = Vec::with_capacity(declared.len());
                for name in declared {
                    let v = val.getattr(name.as_str())?;
                    fields.push((name, v.unbind()));
                }
                self.out.push_byte(b'{').map_err(|_| self.over_bound())?;
                if fields.is_empty() {
                    return self.out.push_byte(b'}').map_err(|_| self.over_bound());
                }
                self.frames
                    .push(EncodeFrame::AnyRecord { fields, index: 0 });
                return Ok(());
            }
        }

        let type_name = py_type_name(val)?;
        Err(WalkError::Failure(
            WalkFailure::encode(FailureKind::TypeCannotCrossWire { type_name })
                .with_path(&self.current_path()),
        ))
    }

    #[cold]
    fn over_bound(&self) -> WalkError {
        WalkError::Failure(WalkFailure::encode(FailureKind::OverBound {
            limit: self.out.bound(),
        }))
    }
}

/// Helper to run a sub-`EncodeState` starting at `base_depth`.
fn encode_sub_at_depth(
    py: Python<'_>,
    helpers: &CodecHelpers,
    sub: &mut EncodeState,
    base_depth: usize,
) -> Result<Vec<u8>, WalkError> {
    if base_depth > MAX_VALUE_JSON_DEPTH {
        return Err(WalkError::Failure(WalkFailure::encode(
            FailureKind::NestingTooDeep {
                limit: MAX_VALUE_JSON_DEPTH,
            },
        )));
    }
    // Check root with adjusted depth by checking remaining depth budget.
    if let Some(val) = sub.root_val.take() {
        if base_depth >= MAX_VALUE_JSON_DEPTH {
            // Only scalars are allowed at exact `MAX_VALUE_JSON_DEPTH`.
            if !try_encode_inline_scalar(
                py,
                helpers,
                &sub.nodes,
                sub.root,
                val.bind(py),
                &mut sub.out,
                base_depth,
            )? {
                return Err(WalkError::Failure(WalkFailure::encode(
                    FailureKind::NestingTooDeep {
                        limit: MAX_VALUE_JSON_DEPTH,
                    },
                )));
            }
            let blocks = std::mem::replace(&mut sub.out, OutputBlocks::new(0));
            return Ok(blocks.into_bytes());
        }
        sub.encode_value_step(py, helpers, sub.root, val.bind(py))?;
    }
    while !sub.frames.is_empty() {
        if base_depth + sub.frames.len() > MAX_VALUE_JSON_DEPTH {
            return Err(WalkError::Failure(WalkFailure::encode(
                FailureKind::NestingTooDeep {
                    limit: MAX_VALUE_JSON_DEPTH,
                },
            )));
        }
        sub.step_top_frame(py, helpers, None)?;
    }
    let blocks = std::mem::replace(&mut sub.out, OutputBlocks::new(0));
    Ok(blocks.into_bytes())
}

// --- Ultra-fast inline scalar & flat-dataclass writers (ZERO frame push/pop!) ---

fn is_inline_scalar_node(nodes: &[PlanNode], node_id: NodeId) -> bool {
    match &nodes[node_id] {
        PlanNode::None
        | PlanNode::Bool
        | PlanNode::Int
        | PlanNode::Float
        | PlanNode::Str
        | PlanNode::Bytes
        | PlanNode::Uuid
        | PlanNode::DateTime
        | PlanNode::Date
        | PlanNode::Time
        | PlanNode::TimeDelta
        | PlanNode::Decimal
        | PlanNode::OpaqueId(_)
        | PlanNode::Literal(_)
        | PlanNode::Enum(_) => true,
        PlanNode::Optional { inner } => is_inline_scalar_node(nodes, *inner),
        _ => false,
    }
}

/// Attempt to encode `val` as a flat dataclass in one shot with ZERO frame
/// push/pop and ZERO allocations!
///
/// Returns:
/// - `Ok(true)` if encoded completely into `out`
/// - `Ok(false)` if `val` is not an exact `spec.cls` instance OR if any field
///   is compound or a cross-representation value (nothing written to `out` on
///   `Ok(false)`!).
#[inline]
fn try_encode_flat_dataclass(
    py: Python<'_>,
    helpers: &CodecHelpers,
    nodes: &[PlanNode],
    spec: &DataclassSpec,
    val: &Bound<'_, PyAny>,
    out: &mut OutputBlocks,
    child_depth: usize,
) -> Result<bool, WalkError> {
    if unsafe { ffi::Py_TYPE(val.as_ptr()) } != spec.cls.as_ptr().cast::<ffi::PyTypeObject>() {
        return Ok(false);
    }
    // Quick bailout if any field isn't an inline scalar node (O(k) bit/enum check).
    for f in &spec.fields {
        if !is_inline_scalar_node(nodes, f.node) {
            return Ok(false);
        }
    }

    let n = spec.fields.len();

    // Fast path A1: plain unslotted dataclass with cached `tp_traverse` (`n <= 16`).
    // Reads declared fields via `getattr` (hitting CPython's inline values directly
    // without creating `__dict__`) and proves zero undeclared attributes via
    // `tp_traverse` pointer match in exact declaration order.
    if let Some(tp_traverse) = spec.tp_traverse.filter(|_| n <= 16) {
        let mut vals: [Option<Bound<'_, PyAny>>; 16] = std::array::from_fn(|_| None);
        let mut ptrs = [std::ptr::null_mut::<ffi::PyObject>(); 16];
        let mut all_got = true;
        for (i, f) in spec.fields.iter().enumerate() {
            match val.getattr(f.py_name.bind(py)) {
                Ok(fv) => {
                    ptrs[i] = fv.as_ptr();
                    vals[i] = Some(fv);
                }
                Err(err) if err.is_instance_of::<PyAttributeError>(py) => {
                    all_got = false;
                    break;
                }
                Err(err) => return Err(WalkError::Py(err)),
            }
        }
        if all_got {
            let sole_name = (n == 1).then(|| spec.fields[0].py_name.as_ptr());
            if verify_inline_dataclass_no_extra(
                py,
                val,
                spec.cls.as_ptr(),
                tp_traverse,
                &ptrs[..n],
                sole_name,
                spec.sole_field_has_cls_default,
            )? {
                if !can_fast_encode_fields(py, helpers, nodes, spec, &ptrs[..n]) {
                    return Ok(false);
                }
                let over = || {
                    WalkError::Failure(WalkFailure::encode(FailureKind::OverBound {
                        limit: out.bound(),
                    }))
                };
                out.push_byte(b'{').map_err(|_| over())?;
                for (i, f) in spec.fields.iter().enumerate() {
                    check_not_engine_key(&f.name, out.len() + usize::from(i > 0))?;
                    let key_bytes = if i == 0 { &f.key_first } else { &f.key_next };
                    out.push(key_bytes).map_err(|_| over())?;
                    let fv = vals[i].as_ref().expect("filled above");
                    match try_encode_inline_scalar(py, helpers, nodes, f.node, fv, out, child_depth)
                    {
                        Ok(true) => {}
                        Ok(false) => {
                            unreachable!("prechecked by can_fast_encode_fields");
                        }
                        Err(WalkError::Failure(fail)) => {
                            return Err(WalkError::Failure(fail.under(&f.name)));
                        }
                        Err(WalkError::Py(e)) => return Err(WalkError::Py(e)),
                    }
                }
                out.push_byte(b'}').map_err(|_| over())?;
                return Ok(true);
            }
        } else {
            return Ok(false);
        }
    }

    // Fast path A2: cold fallback for already-materialized `__dict__` (or hybrid
    // slots+dict subclasses). Only reached when `tp_traverse` proved `__dict__`
    // already exists or was unavailable, so it never materializes a fresh dict
    // on clean inline-values instances.
    if !spec.slots_only && spec.plain_dict_access && n <= 16 {
        let dict_any = val.getattr(helpers.attr_dict.bind(py))?;
        if let Ok(dict) = dict_any.cast::<PyDict>() {
            if dict.len() == n {
                let mut ptrs = [std::ptr::null_mut::<ffi::PyObject>(); 16];
                let mut all_present = true;
                for (i, f) in spec.fields.iter().enumerate() {
                    let p =
                        unsafe { ffi::PyDict_GetItemWithError(dict.as_ptr(), f.py_name.as_ptr()) };
                    if p.is_null() {
                        if unsafe { !ffi::PyErr_Occurred().is_null() } {
                            return Err(WalkError::Py(PyErr::fetch(py)));
                        }
                        all_present = false;
                        break;
                    }
                    ptrs[i] = p;
                }
                if all_present {
                    // Check every field is fast-encodable BEFORE writing `{` so `Ok(false)` leaves `out` untouched!
                    let saved_check = can_fast_encode_fields(py, helpers, nodes, spec, &ptrs[..n]);
                    if !saved_check {
                        return Ok(false);
                    }
                    let over = || {
                        WalkError::Failure(WalkFailure::encode(FailureKind::OverBound {
                            limit: out.bound(),
                        }))
                    };
                    out.push_byte(b'{').map_err(|_| over())?;
                    for (i, f) in spec.fields.iter().enumerate() {
                        check_not_engine_key(&f.name, out.len() + usize::from(i > 0))?;
                        let key_bytes = if i == 0 { &f.key_first } else { &f.key_next };
                        out.push(key_bytes).map_err(|_| over())?;
                        // SAFETY: `ptrs[i]` is borrowed from `dict`, which stays alive for
                        // this whole scope, and we only read primitive/builtin fields.
                        let borrowed = unsafe { Bound::from_borrowed_ptr(py, ptrs[i]) };
                        match try_encode_inline_scalar(
                            py,
                            helpers,
                            nodes,
                            f.node,
                            &borrowed,
                            out,
                            child_depth,
                        ) {
                            Ok(true) => {}
                            Ok(false) => {
                                unreachable!("prechecked by can_fast_encode_fields");
                            }
                            Err(WalkError::Failure(fail)) => {
                                return Err(WalkError::Failure(fail.under(&f.name)));
                            }
                            Err(WalkError::Py(e)) => return Err(WalkError::Py(e)),
                        }
                    }
                    out.push_byte(b'}').map_err(|_| over())?;
                    return Ok(true);
                }
            }
        }
    }

    // Fast path B: `slots=True` (no `__dict__` at all!).
    if spec.slots_only && n <= 16 {
        let mut vals: [Option<Bound<'_, PyAny>>; 16] = std::array::from_fn(|_| None);
        for (i, f) in spec.fields.iter().enumerate() {
            let fv = val.getattr(f.py_name.bind(py))?;
            if !can_fast_encode_one(py, helpers, nodes, f.node, &fv) {
                return Ok(false);
            }
            vals[i] = Some(fv);
        }
        let over = || {
            WalkError::Failure(WalkFailure::encode(FailureKind::OverBound {
                limit: out.bound(),
            }))
        };
        out.push_byte(b'{').map_err(|_| over())?;
        for (i, f) in spec.fields.iter().enumerate() {
            check_not_engine_key(&f.name, out.len() + usize::from(i > 0))?;
            let key_bytes = if i == 0 { &f.key_first } else { &f.key_next };
            out.push(key_bytes).map_err(|_| over())?;
            let fv = vals[i].as_ref().expect("filled above");
            match try_encode_inline_scalar(py, helpers, nodes, f.node, fv, out, child_depth) {
                Ok(true) => {}
                Ok(false) => unreachable!("prechecked"),
                Err(WalkError::Failure(fail)) => {
                    return Err(WalkError::Failure(fail.under(&f.name)));
                }
                Err(WalkError::Py(e)) => return Err(WalkError::Py(e)),
            }
        }
        out.push_byte(b'}').map_err(|_| over())?;
        return Ok(true);
    }

    Ok(false)
}

/// Fast non-mutating check that every field value matches its declared scalar
/// type's fast path (so `try_encode_flat_dataclass` never writes partial bytes
/// before discovering a cross-representation value like `int` for `float` or a
/// bad type!).
#[inline]
fn can_fast_encode_fields(
    py: Python<'_>,
    helpers: &CodecHelpers,
    nodes: &[PlanNode],
    spec: &DataclassSpec,
    ptrs: &[*mut ffi::PyObject],
) -> bool {
    for (i, f) in spec.fields.iter().enumerate() {
        let borrowed = unsafe { Bound::from_borrowed_ptr(py, ptrs[i]) };
        if !can_fast_encode_one(py, helpers, nodes, f.node, &borrowed) {
            return false;
        }
    }
    true
}

#[inline]
fn can_fast_encode_one(
    py: Python<'_>,
    helpers: &CodecHelpers,
    nodes: &[PlanNode],
    node_id: NodeId,
    val: &Bound<'_, PyAny>,
) -> bool {
    match &nodes[node_id] {
        PlanNode::None => val.is_none(),
        PlanNode::Bool => val.cast::<PyBool>().is_ok(),
        PlanNode::Int => val.cast::<PyBool>().is_err() && val.cast::<PyInt>().is_ok(),
        PlanNode::Float => val.cast::<PyFloat>().is_ok(),
        PlanNode::Str => val.cast::<PyString>().is_ok(),
        PlanNode::Bytes => val.cast::<PyBytes>().is_ok(),
        PlanNode::Uuid => unsafe {
            ffi::Py_TYPE(val.as_ptr()) == helpers.py_uuid.as_ptr().cast::<ffi::PyTypeObject>()
        },
        PlanNode::DateTime => unsafe {
            ffi::Py_TYPE(val.as_ptr()) == helpers.py_datetime.as_ptr().cast::<ffi::PyTypeObject>()
        },
        PlanNode::Date => unsafe {
            ffi::Py_TYPE(val.as_ptr()) == helpers.py_date.as_ptr().cast::<ffi::PyTypeObject>()
        },
        PlanNode::Time => unsafe {
            ffi::Py_TYPE(val.as_ptr()) == helpers.py_time.as_ptr().cast::<ffi::PyTypeObject>()
        },
        PlanNode::TimeDelta => unsafe {
            ffi::Py_TYPE(val.as_ptr()) == helpers.py_timedelta.as_ptr().cast::<ffi::PyTypeObject>()
        },
        PlanNode::Decimal => unsafe {
            ffi::Py_TYPE(val.as_ptr()) == helpers.py_decimal.as_ptr().cast::<ffi::PyTypeObject>()
        },
        PlanNode::Optional { inner } => {
            val.is_none() || can_fast_encode_one(py, helpers, nodes, *inner, val)
        }
        PlanNode::Enum(spec) => unsafe {
            ffi::Py_TYPE(val.as_ptr()) == spec.cls.as_ptr().cast::<ffi::PyTypeObject>()
        },
        PlanNode::Literal(_) | PlanNode::OpaqueId(_) => false,
        _ => false,
    }
}

/// Fast inline scalar encoder for typed nodes. Returns `Ok(true)` if encoded,
/// `Ok(false)` if `val` does not match the fast path (e.g. compound or
/// cross-representation value — caller handles it cleanly).
#[inline]
fn try_encode_inline_scalar(
    py: Python<'_>,
    helpers: &CodecHelpers,
    nodes: &[PlanNode],
    node_id: NodeId,
    val: &Bound<'_, PyAny>,
    out: &mut OutputBlocks,
    depth: usize,
) -> Result<bool, WalkError> {
    let over = || {
        WalkError::Failure(WalkFailure::encode(FailureKind::OverBound {
            limit: out.bound(),
        }))
    };
    match &nodes[node_id] {
        PlanNode::None => {
            if val.is_none() {
                out.push(b"null").map_err(|_| over())?;
                return Ok(true);
            }
            Ok(false)
        }
        PlanNode::Bool => {
            if let Ok(b) = val.cast::<PyBool>() {
                text::push_bool(out, b.is_true()).map_err(|_| over())?;
                return Ok(true);
            }
            Ok(false)
        }
        PlanNode::Int => {
            if val.cast::<PyBool>().is_err() {
                if let Ok(i) = val.cast::<PyInt>() {
                    // Reject Enum/IntEnum subclasses here so depth check matches to_json_native?
                    // Actually IntEnum.value is int, which writes the exact same integer bytes!
                    // Only check exact `int` or non-enum `int` subclass (`int.__index__`):
                    write_py_int(i, out)?;
                    return Ok(true);
                }
            }
            Ok(false)
        }
        PlanNode::Float => {
            if let Ok(f) = val.cast::<PyFloat>() {
                match text::push_float(out, f.value()) {
                    Ok(()) => return Ok(true),
                    Err(FloatStop::NotFinite(_)) => {
                        return Err(WalkError::Failure(WalkFailure::encode(
                            FailureKind::NumberNotFinite { kind: "float" },
                        )));
                    }
                    Err(FloatStop::OverBound(_)) => return Err(over()),
                }
            }
            // Note: `int` for `float` writes integer JSON (`5`, NOT `5.0`!) — handled
            // directly here as well (exact `int` not `bool` whose float conversion is finite)!
            if val.cast::<PyBool>().is_err() {
                if let Ok(i) = val.cast::<PyInt>() {
                    if let Ok(v) = i.extract::<i64>() {
                        text::push_i64(out, v).map_err(|_| over())?;
                        return Ok(true);
                    }
                    if let Ok(v) = i.extract::<u64>() {
                        text::push_u64(out, v).map_err(|_| over())?;
                        return Ok(true);
                    }
                }
            }
            Ok(false)
        }
        PlanNode::Str => {
            if let Ok(s) = val.cast::<PyString>() {
                // Exact `str` fast path (avoid `Enum` subclass depth check corner case when depth == MAX).
                if unsafe { ffi::Py_TYPE(val.as_ptr()) == py.get_type::<PyString>().as_type_ptr() }
                {
                    write_py_str(s, out, out.bound())?;
                    return Ok(true);
                }
            }
            Ok(false)
        }
        PlanNode::Bytes => {
            if let Ok(b) = val.cast::<PyBytes>() {
                text::push_base64_json_str(out, b.as_bytes()).map_err(|_| over())?;
                return Ok(true);
            }
            Ok(false)
        }
        PlanNode::Uuid => {
            if unsafe {
                ffi::Py_TYPE(val.as_ptr()) == helpers.py_uuid.as_ptr().cast::<ffi::PyTypeObject>()
            } {
                let n: u128 = val.getattr(helpers.attr_int.bind(py))?.extract()?;
                text::push_uuid_json_str(out, uuid::Uuid::from_u128(n)).map_err(|_| over())?;
                return Ok(true);
            }
            Ok(false)
        }
        PlanNode::DateTime => {
            if unsafe {
                ffi::Py_TYPE(val.as_ptr())
                    == helpers.py_datetime.as_ptr().cast::<ffi::PyTypeObject>()
            } {
                encode_py_datetime(py, helpers, val, out)?;
                return Ok(true);
            }
            Ok(false)
        }
        PlanNode::Date => {
            if unsafe {
                ffi::Py_TYPE(val.as_ptr()) == helpers.py_date.as_ptr().cast::<ffi::PyTypeObject>()
            } {
                encode_py_date(val, out)?;
                return Ok(true);
            }
            Ok(false)
        }
        PlanNode::Time => {
            if unsafe {
                ffi::Py_TYPE(val.as_ptr()) == helpers.py_time.as_ptr().cast::<ffi::PyTypeObject>()
            } {
                let iso_obj = val.call_method0("isoformat")?;
                let iso_str = iso_obj.cast::<PyString>()?;
                write_py_str(iso_str, out, out.bound())?;
                return Ok(true);
            }
            Ok(false)
        }
        PlanNode::TimeDelta => {
            if unsafe {
                ffi::Py_TYPE(val.as_ptr())
                    == helpers.py_timedelta.as_ptr().cast::<ffi::PyTypeObject>()
            } {
                encode_py_timedelta(val, out)?;
                return Ok(true);
            }
            Ok(false)
        }
        PlanNode::Decimal => {
            if unsafe {
                ffi::Py_TYPE(val.as_ptr())
                    == helpers.py_decimal.as_ptr().cast::<ffi::PyTypeObject>()
            } {
                encode_py_decimal(val, out)?;
                return Ok(true);
            }
            Ok(false)
        }
        PlanNode::OpaqueId(kind) => {
            if is_exact_opaque_id(helpers, *kind, val) {
                encode_opaque_id(py, helpers, *kind, val, out)?;
                return Ok(true);
            }
            Ok(false)
        }
        PlanNode::Enum(spec) => {
            if unsafe {
                ffi::Py_TYPE(val.as_ptr()) == spec.cls.as_ptr().cast::<ffi::PyTypeObject>()
            } {
                if depth >= MAX_VALUE_JSON_DEPTH {
                    return Err(WalkError::Failure(WalkFailure::encode(
                        FailureKind::NestingTooDeep {
                            limit: MAX_VALUE_JSON_DEPTH,
                        },
                    )));
                }
                if let Some(bytes) = find_enum_member_bytes(spec, val) {
                    out.push(bytes).map_err(|_| over())?;
                    return Ok(true);
                }
            }
            Ok(false)
        }
        PlanNode::Literal(spec) => {
            if let Some(bytes) = match_literal_py_fast(spec, val) {
                out.push(bytes).map_err(|_| over())?;
                return Ok(true);
            }
            Ok(false)
        }
        PlanNode::Optional { inner } => {
            if val.is_none() {
                out.push(b"null").map_err(|_| over())?;
                return Ok(true);
            }
            try_encode_inline_scalar(py, helpers, nodes, *inner, val, out, depth)
        }
        _ => Ok(false),
    }
}

fn find_enum_member_bytes<'a>(spec: &'a EnumSpec, val: &Bound<'_, PyAny>) -> Option<&'a [u8]> {
    let ptr = val.as_ptr();
    for m in &spec.members {
        if m.py_value.as_ptr() == ptr {
            return Some(&m.json_bytes);
        }
    }
    None
}

fn match_literal_py_fast<'a>(spec: &'a LiteralSpec, val: &Bound<'_, PyAny>) -> Option<&'a [u8]> {
    let ptr = val.as_ptr();
    for m in &spec.members {
        if m.py_value.as_ptr() == ptr {
            return Some(&m.json_bytes);
        }
    }
    if let Ok(s) = val.cast::<PyString>() {
        if let Ok(rs) = s.to_str() {
            if let Some(&idx) = spec.by_str.get(rs) {
                return Some(&spec.members[idx].json_bytes);
            }
        }
    } else if val.cast::<PyBool>().is_err() {
        if let Ok(i) = val.cast::<PyInt>() {
            if let Ok(v) = i.extract::<i64>() {
                if let Some(&idx) = spec.by_i64.get(&v) {
                    return Some(&spec.members[idx].json_bytes);
                }
            }
        }
    }
    None
}

// --- Scalar formatting helpers ---

#[inline]
fn check_not_engine_key(key: &str, offset: usize) -> Result<(), WalkError> {
    if key.as_bytes().starts_with(b"__")
        && (key.starts_with("__h_")
            || key.starts_with("__horsies_")
            || key == "__builtin_task_code__")
    {
        return Err(WalkError::Failure(WalkFailure::encode(
            FailureKind::CoreRefusedValue {
                detail: format!("JSON object holds a reserved engine key at byte {offset}"),
            },
        )));
    }
    Ok(())
}

#[inline]
fn write_py_int(value: &Bound<'_, PyInt>, out: &mut OutputBlocks) -> Result<(), WalkError> {
    let over = || {
        WalkError::Failure(WalkFailure::encode(FailureKind::OverBound {
            limit: out.bound(),
        }))
    };
    if let Ok(v) = value.extract::<i64>() {
        return text::push_i64(out, v).map_err(|_| over());
    }
    if let Ok(v) = value.extract::<u64>() {
        return text::push_u64(out, v).map_err(|_| over());
    }
    let offset = out.len();
    let text_obj = match value.str() {
        Ok(s) => s,
        Err(err) if err.is_instance_of::<PyValueError>(value.py()) => {
            return Err(WalkError::Failure(WalkFailure::encode(
                FailureKind::CoreRefusedValue {
                    detail: format!(
                        "JSON integer at byte {offset} has more than {CORE_MAX_INT_DIGITS} digits"
                    ),
                },
            )));
        }
        Err(err) => return Err(WalkError::Py(err)),
    };
    let decimal = text_obj.to_str().map_err(|_| {
        WalkError::Failure(WalkFailure::encode(FailureKind::CoreRefusedValue {
            detail: "integer string representation is not valid UTF-8".to_owned(),
        }))
    })?;
    let digits = decimal.strip_prefix('-').unwrap_or(decimal);
    if digits.len() > CORE_MAX_INT_DIGITS {
        return Err(WalkError::Failure(WalkFailure::encode(
            FailureKind::CoreRefusedValue {
                detail: format!(
                    "JSON integer at byte {offset} has more than {CORE_MAX_INT_DIGITS} digits"
                ),
            },
        )));
    }
    out.push(decimal.as_bytes()).map_err(|_| over())
}

#[inline]
fn write_py_object_key(
    value: &Bound<'_, PyString>,
    out: &mut OutputBlocks,
    bound: usize,
) -> Result<(), WalkError> {
    write_py_object_key_at(value, out, bound, out.len())
}

#[inline]
fn write_py_object_key_at(
    value: &Bound<'_, PyString>,
    out: &mut OutputBlocks,
    bound: usize,
    offset: usize,
) -> Result<(), WalkError> {
    let text_str = value.to_str().map_err(|_| {
        WalkError::Failure(WalkFailure::encode(FailureKind::CoreRefusedValue {
            detail: "string contains a lone UTF-16 surrogate".to_owned(),
        }))
    })?;
    check_not_engine_key(text_str, offset)?;
    text::push_json_str(out, text_str).map_err(|_| {
        WalkError::Failure(WalkFailure::encode(FailureKind::OverBound { limit: bound }))
    })
}

#[inline]
fn write_py_str(
    value: &Bound<'_, PyString>,
    out: &mut OutputBlocks,
    bound: usize,
) -> Result<(), WalkError> {
    let text_str = value.to_str().map_err(|_| {
        WalkError::Failure(WalkFailure::encode(FailureKind::CoreRefusedValue {
            detail: "string contains a lone UTF-16 surrogate".to_owned(),
        }))
    })?;
    text::push_json_str(out, text_str).map_err(|_| {
        WalkError::Failure(WalkFailure::encode(FailureKind::OverBound { limit: bound }))
    })
}

fn encode_py_datetime(
    py: Python<'_>,
    helpers: &CodecHelpers,
    val: &Bound<'_, PyAny>,
    out: &mut OutputBlocks,
) -> Result<(), WalkError> {
    let over = || {
        WalkError::Failure(WalkFailure::encode(FailureKind::OverBound {
            limit: out.bound(),
        }))
    };
    // Fast path: PyO3's chrono extractor handles aware `datetime` with fixed/ZoneInfo offset.
    if let Ok(dt) = val.extract::<DateTime<FixedOffset>>() {
        let utc: DateTime<Utc> = dt.with_timezone(&Utc);
        let year = utc.year();
        if !(1..=9999).contains(&year) {
            return Err(WalkError::Failure(WalkFailure::encode(
                FailureKind::DatetimeOutsideUtcYears,
            )));
        }
        return text::push_utc_datetime_json_str(
            out,
            year,
            utc.month(),
            utc.day(),
            utc.hour(),
            utc.minute(),
            utc.second(),
            utc.nanosecond() / 1000,
        )
        .map_err(|_| over());
    }
    // Check naive vs custom tzinfo / sub-second offset.
    let tzinfo = val.getattr("tzinfo")?;
    if tzinfo.is_none() {
        return Err(WalkError::Failure(WalkFailure::encode(
            FailureKind::DatetimeNotTimezoneAware,
        )));
    }
    let utcoffset = val.call_method0("utcoffset")?;
    if utcoffset.is_none() {
        return Err(WalkError::Failure(WalkFailure::encode(
            FailureKind::DatetimeNotTimezoneAware,
        )));
    }
    let in_utc = match val.call_method1("astimezone", (helpers.py_timezone_utc.bind(py),)) {
        Ok(u) => u,
        Err(err) if err.is_instance_of::<pyo3::exceptions::PyOverflowError>(py) => {
            return Err(WalkError::Failure(WalkFailure::encode(
                FailureKind::DatetimeOutsideUtcYears,
            )));
        }
        Err(err) => return Err(WalkError::Py(err)),
    };
    let iso = in_utc.call_method0("isoformat")?;
    write_py_str(iso.cast::<PyString>()?, out, out.bound())
}

fn encode_py_date(val: &Bound<'_, PyAny>, out: &mut OutputBlocks) -> Result<(), WalkError> {
    let over = || {
        WalkError::Failure(WalkFailure::encode(FailureKind::OverBound {
            limit: out.bound(),
        }))
    };
    if let Ok(d) = val.extract::<NaiveDate>() {
        return text::push_date_json_str(out, d.year(), d.month(), d.day()).map_err(|_| over());
    }
    let iso = val.call_method0("isoformat")?;
    write_py_str(iso.cast::<PyString>()?, out, out.bound())
}

fn encode_py_timedelta(val: &Bound<'_, PyAny>, out: &mut OutputBlocks) -> Result<(), WalkError> {
    let over = || {
        WalkError::Failure(WalkFailure::encode(FailureKind::OverBound {
            limit: out.bound(),
        }))
    };
    if let Ok(td) = val.extract::<chrono::TimeDelta>() {
        if let Some(us) = td.num_microseconds() {
            return text::push_i64(out, us).map_err(|_| over());
        }
    }
    // Huge timedelta outside i64 microseconds (~292,000 years): exact i128 math!
    let days: i128 = val.getattr("days")?.extract()?;
    let seconds: i128 = val.getattr("seconds")?.extract()?;
    let microseconds: i128 = val.getattr("microseconds")?.extract()?;
    let total = (days * 86_400 + seconds) * 1_000_000 + microseconds;
    let mut buf = itoa::Buffer::new();
    out.push(buf.format(total).as_bytes()).map_err(|_| over())
}

fn encode_py_decimal(val: &Bound<'_, PyAny>, out: &mut OutputBlocks) -> Result<(), WalkError> {
    let is_finite: bool = val.call_method0("is_finite")?.extract()?;
    if !is_finite {
        return Err(WalkError::Failure(WalkFailure::encode(
            FailureKind::NumberNotFinite { kind: "Decimal" },
        )));
    }
    let s = val.str()?;
    write_py_str(&s, out, out.bound())
}

fn is_exact_opaque_id(helpers: &CodecHelpers, kind: OpaqueIdKind, val: &Bound<'_, PyAny>) -> bool {
    let cls_ptr = match kind {
        OpaqueIdKind::TaskRunId => helpers.py_task_run_id.as_ptr(),
        OpaqueIdKind::WorkflowRunId => helpers.py_workflow_run_id.as_ptr(),
        OpaqueIdKind::QuarantineId => helpers.py_quarantine_id.as_ptr(),
        OpaqueIdKind::WorkerId => helpers.py_worker_id.as_ptr(),
        OpaqueIdKind::FeedPosition => helpers.py_feed_position.as_ptr(),
        OpaqueIdKind::ChangeToken => helpers.py_change_token.as_ptr(),
        OpaqueIdKind::PageCursor => helpers.py_page_cursor.as_ptr(),
    };
    unsafe { ffi::Py_TYPE(val.as_ptr()) == cls_ptr.cast::<ffi::PyTypeObject>() }
}

fn encode_opaque_id(
    py: Python<'_>,
    helpers: &CodecHelpers,
    kind: OpaqueIdKind,
    val: &Bound<'_, PyAny>,
    out: &mut OutputBlocks,
) -> Result<(), WalkError> {
    let over = || {
        WalkError::Failure(WalkFailure::encode(FailureKind::OverBound {
            limit: out.bound(),
        }))
    };
    match kind {
        OpaqueIdKind::TaskRunId => {
            let u = val.getattr(helpers.attr_uuid.bind(py))?;
            let n: u128 = u.getattr(helpers.attr_int.bind(py))?.extract()?;
            let txt = TaskRunIdText(uuid::Uuid::from_u128(n))
                .to_text()
                .map_err(|e| {
                    WalkError::Failure(WalkFailure::encode(FailureKind::CoreRefusedValue {
                        detail: e.to_string(),
                    }))
                })?;
            text::push_json_str(out, &txt).map_err(|_| over())
        }
        OpaqueIdKind::WorkflowRunId => {
            let u = val.getattr(helpers.attr_uuid.bind(py))?;
            let n: u128 = u.getattr(helpers.attr_int.bind(py))?.extract()?;
            let txt = WorkflowRunIdText(uuid::Uuid::from_u128(n))
                .to_text()
                .map_err(|e| {
                    WalkError::Failure(WalkFailure::encode(FailureKind::CoreRefusedValue {
                        detail: e.to_string(),
                    }))
                })?;
            text::push_json_str(out, &txt).map_err(|_| over())
        }
        OpaqueIdKind::QuarantineId
        | OpaqueIdKind::WorkerId
        | OpaqueIdKind::FeedPosition
        | OpaqueIdKind::ChangeToken
        | OpaqueIdKind::PageCursor => {
            let txt = val.call_method0("to_text")?;
            write_py_str(txt.cast::<PyString>()?, out, out.bound())
        }
    }
}

fn encode_task_run_ref(
    py: Python<'_>,
    helpers: &CodecHelpers,
    val: &Bound<'_, PyAny>,
    out: &mut OutputBlocks,
) -> Result<(), WalkError> {
    let over = || {
        WalkError::Failure(WalkFailure::encode(FailureKind::OverBound {
            limit: out.bound(),
        }))
    };
    let id_obj = val.getattr(helpers.attr_id.bind(py))?;
    let task_name = val.getattr(helpers.attr_task_name.bind(py))?;
    out.push(br#"{"id":"#).map_err(|_| over())?;
    encode_opaque_id(py, helpers, OpaqueIdKind::TaskRunId, &id_obj, out)?;
    out.push(br#","task_name":"#).map_err(|_| over())?;
    if task_name.is_none() {
        out.push(b"null").map_err(|_| over())?;
    } else {
        write_py_str(task_name.cast::<PyString>()?, out, out.bound())?;
    }
    out.push_byte(b'}').map_err(|_| over())
}

fn encode_workflow_run_ref(
    py: Python<'_>,
    helpers: &CodecHelpers,
    form: &str,
    val: &Bound<'_, PyAny>,
    out: &mut OutputBlocks,
) -> Result<(), WalkError> {
    let over = || {
        WalkError::Failure(WalkFailure::encode(FailureKind::OverBound {
            limit: out.bound(),
        }))
    };
    let id_obj = val.getattr(helpers.attr_id.bind(py))?;
    let wf_name = val.getattr(helpers.attr_workflow_name.bind(py))?;
    let wf_ver = val.getattr(helpers.attr_workflow_version.bind(py))?;
    out.push(br#"{"id":"#).map_err(|_| over())?;
    encode_opaque_id(py, helpers, OpaqueIdKind::WorkflowRunId, &id_obj, out)?;
    out.push(br#","form":""#).map_err(|_| over())?;
    out.push(form.as_bytes()).map_err(|_| over())?;
    out.push(br#"","workflow_name":"#).map_err(|_| over())?;
    if wf_name.is_none() {
        out.push(b"null").map_err(|_| over())?;
    } else {
        write_py_str(wf_name.cast::<PyString>()?, out, out.bound())?;
    }
    out.push(br#","workflow_version":"#).map_err(|_| over())?;
    if wf_ver.is_none() {
        out.push(b"null").map_err(|_| over())?;
    } else {
        write_py_int(wf_ver.cast::<PyInt>()?, out)?;
    }
    out.push_byte(b'}').map_err(|_| over())
}

// --- Undeclared member checks (zero-`__dict__`-materialization via `tp_traverse`) ---

struct InlineFieldVisitor {
    cls_ptr: *mut ffi::PyObject,
    expected: *const *mut ffi::PyObject,
    len: usize,
    matched: usize,
    saw_type: bool,
    failed: bool,
}

unsafe extern "C" fn visit_inline_fields(
    obj: *mut ffi::PyObject,
    arg: *mut std::os::raw::c_void,
) -> std::os::raw::c_int {
    let st = unsafe { &mut *arg.cast::<InlineFieldVisitor>() };
    if st.matched < st.len && obj == unsafe { *st.expected.add(st.matched) } {
        st.matched += 1;
        return 0;
    }
    if !st.saw_type && obj == st.cls_ptr {
        st.saw_type = true;
        return 0;
    }
    st.failed = true;
    1
}

/// Verify without materializing `__dict__` that a plain unslotted dataclass
/// instance's inline attribute storage holds `field_ptrs` in exact declaration
/// order and nothing else.
///
/// Returns `Ok(true)` when proven clean (no undeclared members and no
/// materialized `__dict__`), or `Ok(false)` when the caller must fall back to
/// inspecting `val.__dict__` (undeclared member, already-materialized `__dict__`,
/// non-declaration insertion order, deleted field, or cyclic self-dict guard).
#[inline]
fn verify_inline_dataclass_no_extra(
    py: Python<'_>,
    val: &Bound<'_, PyAny>,
    cls_ptr: *mut ffi::PyObject,
    tp_traverse: ffi::traverseproc,
    field_ptrs: &[*mut ffi::PyObject],
    sole_field_py_name: Option<*mut ffi::PyObject>,
    sole_field_has_cls_default: bool,
) -> Result<bool, WalkError> {
    // Guard for 1-field dataclasses whose sole field value is an exact `dict`:
    // prevent a materialized self-referential `val.__dict__` (`obj.d = obj.__dict__`)
    // from matching `field_ptrs[0]`.
    if field_ptrs.len() == 1 && unsafe { ffi::PyDict_CheckExact(field_ptrs[0]) != 0 } {
        if sole_field_has_cls_default {
            return Ok(false);
        }
        let Some(f0_name) = sole_field_py_name else {
            return Ok(false);
        };
        let self_val = unsafe { ffi::PyDict_GetItemWithError(field_ptrs[0], f0_name) };
        if !self_val.is_null() {
            if self_val == field_ptrs[0] {
                return Ok(false);
            }
        } else if unsafe { !ffi::PyErr_Occurred().is_null() } {
            return Err(WalkError::Py(PyErr::fetch(py)));
        }
    }
    let mut visitor = InlineFieldVisitor {
        cls_ptr,
        expected: field_ptrs.as_ptr(),
        len: field_ptrs.len(),
        matched: 0,
        saw_type: false,
        failed: false,
    };
    let rc = unsafe {
        tp_traverse(
            val.as_ptr(),
            visit_inline_fields,
            (&mut visitor as *mut InlineFieldVisitor).cast::<std::os::raw::c_void>(),
        )
    };
    Ok(rc == 0 && !visitor.failed && visitor.matched == field_ptrs.len() && visitor.saw_type)
}

/// Extract `(field_name, value)` pairs for an untyped dataclass instance while
/// checking for undeclared members without materializing `__dict__` on clean
/// CPython 3.13+ inline-values instances or raising `AttributeError` on
/// `slots=True` instances.
fn extract_untyped_dataclass_fields(
    py: Python<'_>,
    helpers: &CodecHelpers,
    val: &Bound<'_, PyAny>,
) -> Result<Vec<(String, Py<PyAny>)>, WalkError> {
    let dc_fields = helpers.py_dataclasses_fields.bind(py).call1((val,))?;
    let mut names: Vec<(String, Py<PyString>)> = Vec::new();
    for f in dc_fields.try_iter()? {
        let f = f?;
        let py_name_any = f.getattr(helpers.attr_name.bind(py))?;
        let py_name = py_name_any.cast::<PyString>()?;
        let name = py_name.to_str()?.to_owned();
        names.push((name, py_name.clone().unbind()));
    }

    let cls = val.get_type();
    let cls_ptr = cls.as_type_ptr();
    let obj_type_ptr = py.get_type::<PyAny>().as_ptr();

    let mut slots_only = true;
    let mut has_any_slots = false;
    let mut has_field_descriptor = false;
    let mut sole_field_has_cls_default = false;
    let attr_dict = helpers.attr_dict.bind(py);
    let attr_slots = helpers.attr_slots.bind(py);
    let attr_get = helpers.attr_get.bind(py);

    let mro_any = cls.getattr(helpers.attr_mro.bind(py))?;
    let mro = mro_any.cast::<PyTuple>()?;
    for base in mro.iter() {
        if base.as_ptr() == obj_type_ptr {
            continue;
        }
        let base_dict = base.getattr(attr_dict)?;
        if base_dict.contains(attr_slots)? {
            has_any_slots = true;
            let slots_obj = base_dict.get_item(attr_slots)?;
            if let Ok(s) = slots_obj.cast::<PyString>() {
                if s.to_str().ok() == Some("__dict__") {
                    slots_only = false;
                }
            } else if slots_obj.contains(attr_dict)? {
                slots_only = false;
            }
        } else {
            slots_only = false;
        }
        if !has_field_descriptor {
            for (_, py_name) in &names {
                let key = py_name.bind(py);
                if base_dict.contains(key)? {
                    if names.len() == 1 {
                        sole_field_has_cls_default = true;
                    }
                    let attr = base_dict.get_item(key)?;
                    if attr.hasattr(attr_get)? {
                        has_field_descriptor = true;
                        break;
                    }
                }
            }
        } else if names.len() == 1
            && !sole_field_has_cls_default
            && base_dict.contains(names[0].1.bind(py))?
        {
            sole_field_has_cls_default = true;
        }
    }

    if slots_only {
        let mut fields = Vec::with_capacity(names.len());
        for (name, py_name) in names {
            let v = val.getattr(py_name.bind(py))?;
            fields.push((name, v.unbind()));
        }
        return Ok(fields);
    }

    let mut prefetched: Option<Vec<(String, Py<PyAny>)>> = None;
    let plain_getattro = unsafe { ffi::PyType_GetSlot(cls_ptr, ffi::Py_tp_getattro) as usize }
        == helpers.obj_tp_getattro;
    let inline_tp_traverse = if !has_any_slots && !has_field_descriptor && plain_getattro {
        resolve_tp_traverse(cls_ptr)
    } else {
        None
    };
    if let Some(tp_traverse) = inline_tp_traverse {
        let n = names.len();
        let mut vals: Vec<(String, Py<PyAny>)> = Vec::with_capacity(n);
        let mut ptrs_stack = [std::ptr::null_mut::<ffi::PyObject>(); 16];
        let mut ptrs_heap: Vec<*mut ffi::PyObject> = if n > 16 {
            Vec::with_capacity(n)
        } else {
            Vec::new()
        };
        let mut all_got = true;
        for (i, (name, py_name)) in names.iter().enumerate() {
            match val.getattr(py_name.bind(py)) {
                Ok(fv) => {
                    let ptr = fv.as_ptr();
                    if n <= 16 {
                        ptrs_stack[i] = ptr;
                    } else {
                        ptrs_heap.push(ptr);
                    }
                    vals.push((name.clone(), fv.unbind()));
                }
                Err(err) if err.is_instance_of::<PyAttributeError>(py) => {
                    all_got = false;
                    break;
                }
                Err(err) => return Err(WalkError::Py(err)),
            }
        }
        if all_got {
            let ptrs_slice = if n <= 16 {
                &ptrs_stack[..n]
            } else {
                &ptrs_heap[..]
            };
            let sole_name = (n == 1).then(|| names[0].1.as_ptr());
            if verify_inline_dataclass_no_extra(
                py,
                val,
                cls.as_ptr(),
                tp_traverse,
                ptrs_slice,
                sole_name,
                sole_field_has_cls_default,
            )? {
                return Ok(vals);
            }
            prefetched = Some(vals);
        }
    }

    // Cold fallback: inspect `__dict__` (already materialized, dirty, hybrid, or descriptor-backed).
    if let Ok(dict_any) = val.getattr(attr_dict) {
        if let Ok(dict) = dict_any.cast::<PyDict>() {
            for (pos, (k, _)) in dict.iter().enumerate() {
                let k_str: String = k.extract()?;
                if !names.iter().any(|(n, _)| n == &k_str) {
                    return Err(WalkError::Failure(
                        WalkFailure::encode(FailureKind::MemberNotInType)
                            .with_path(&[PathSeg::Entry(pos)]),
                    ));
                }
            }
        }
    }
    if let Some(fields) = prefetched {
        return Ok(fields);
    }
    let mut fields = Vec::with_capacity(names.len());
    for (name, py_name) in names {
        let v = val.getattr(py_name.bind(py))?;
        fields.push((name, v.unbind()));
    }
    Ok(fields)
}

fn check_dataclass_undeclared(
    py: Python<'_>,
    helpers: &CodecHelpers,
    spec: &DataclassSpec,
    val: &Bound<'_, PyAny>,
) -> Result<Option<Py<PyDict>>, WalkError> {
    if spec.slots_only {
        return Ok(None);
    }
    if let Some(tp_traverse) = spec.tp_traverse {
        let n = spec.fields.len();
        let sole_name = (n == 1).then(|| spec.fields[0].py_name.as_ptr());
        if n <= 16 {
            let mut vals: [Option<Bound<'_, PyAny>>; 16] = std::array::from_fn(|_| None);
            let mut ptrs = [std::ptr::null_mut::<ffi::PyObject>(); 16];
            let mut all_got = true;
            for (i, f) in spec.fields.iter().enumerate() {
                match val.getattr(f.py_name.bind(py)) {
                    Ok(fv) => {
                        ptrs[i] = fv.as_ptr();
                        vals[i] = Some(fv);
                    }
                    Err(err) if err.is_instance_of::<PyAttributeError>(py) => {
                        all_got = false;
                        break;
                    }
                    Err(err) => return Err(WalkError::Py(err)),
                }
            }
            if all_got {
                let is_clean = verify_inline_dataclass_no_extra(
                    py,
                    val,
                    spec.cls.as_ptr(),
                    tp_traverse,
                    &ptrs[..n],
                    sole_name,
                    spec.sole_field_has_cls_default,
                )?;
                drop(vals);
                if is_clean {
                    return Ok(None);
                }
            }
        } else {
            let mut vals: Vec<Bound<'_, PyAny>> = Vec::with_capacity(n);
            let mut ptrs: Vec<*mut ffi::PyObject> = Vec::with_capacity(n);
            let mut all_got = true;
            for f in &spec.fields {
                match val.getattr(f.py_name.bind(py)) {
                    Ok(fv) => {
                        ptrs.push(fv.as_ptr());
                        vals.push(fv);
                    }
                    Err(err) if err.is_instance_of::<PyAttributeError>(py) => {
                        all_got = false;
                        break;
                    }
                    Err(err) => return Err(WalkError::Py(err)),
                }
            }
            if all_got {
                let is_clean = verify_inline_dataclass_no_extra(
                    py,
                    val,
                    spec.cls.as_ptr(),
                    tp_traverse,
                    &ptrs,
                    sole_name,
                    spec.sole_field_has_cls_default,
                )?;
                drop(vals);
                if is_clean {
                    return Ok(None);
                }
            }
        }
    }
    let Ok(dict_any) = val.getattr(helpers.attr_dict.bind(py)) else {
        return Ok(None);
    };
    let Ok(dict) = dict_any.cast::<PyDict>() else {
        return Ok(None);
    };
    // O(k) fast path when `len(__dict__) == fields.len()` and every declared field is in `__dict__`.
    if dict.len() == spec.fields.len() {
        let mut all_present = true;
        for f in &spec.fields {
            if dict.get_item(f.py_name.bind(py))?.is_none() {
                all_present = false;
                break;
            }
        }
        if all_present {
            return Ok(if spec.plain_dict_access {
                Some(dict.clone().unbind())
            } else {
                None
            });
        }
    }
    for (pos, (k, _)) in dict.iter().enumerate() {
        let k_str: String = k.extract()?;
        if spec.lookup_field(&k_str).is_none() {
            return Err(WalkError::Failure(
                WalkFailure::encode(FailureKind::MemberNotInType).with_path(&[PathSeg::Entry(pos)]),
            ));
        }
    }
    Ok(None)
}

fn check_pydantic_undeclared(
    py: Python<'_>,
    helpers: &CodecHelpers,
    spec: &PydanticSpec,
    val: &Bound<'_, PyAny>,
) -> Result<(), WalkError> {
    let mut pos = 0usize;
    if let Ok(dict_any) = val.getattr(helpers.attr_dict.bind(py)) {
        if let Ok(dict) = dict_any.cast::<PyDict>() {
            for (k, _) in dict.iter() {
                let k_str: String = k.extract()?;
                if spec.lookup_field(&k_str).is_none() {
                    return Err(WalkError::Failure(
                        WalkFailure::encode(FailureKind::MemberNotInType)
                            .with_path(&[PathSeg::Entry(pos)]),
                    ));
                }
                pos += 1;
            }
        }
    }
    if let Ok(extra_any) = val.getattr(helpers.attr_model_extra.bind(py)) {
        if let Ok(extra) = extra_any.cast::<PyDict>() {
            for (k, _) in extra.iter() {
                let k_str: String = k.extract()?;
                if spec.lookup_field(&k_str).is_none() {
                    return Err(WalkError::Failure(
                        WalkFailure::encode(FailureKind::MemberNotInType)
                            .with_path(&[PathSeg::Entry(pos)]),
                    ));
                }
                pos += 1;
            }
        }
    }
    Ok(())
}

// --- Untyped / JSON-native encoders (shared engine for `encode_value` and `Any`) ---

#[inline]
fn check_not_placeholder(
    py: Python<'_>,
    helpers: &CodecHelpers,
    val: &Bound<'_, PyAny>,
) -> Result<(), WalkError> {
    if unsafe {
        ffi::Py_TYPE(val.as_ptr()) == helpers.py_placeholder.as_ptr().cast::<ffi::PyTypeObject>()
    } {
        let _ = val.call_method1("_reject_direct_use", ("serialization",))?;
    }
    Ok(())
}

/// Try encoding `val` as an untyped wire scalar (matching `to_json_native` lines 462-503).
fn try_encode_any_scalar(
    py: Python<'_>,
    helpers: &CodecHelpers,
    val: &Bound<'_, PyAny>,
    out: &mut OutputBlocks,
    depth: usize,
    max_int_digits: usize,
    proven_user_value: &mut bool,
) -> Result<bool, WalkError> {
    let over = || {
        WalkError::Failure(WalkFailure::encode(FailureKind::OverBound {
            limit: out.bound(),
        }))
    };
    if val.is_none() {
        out.push(b"null").map_err(|_| over())?;
        return Ok(true);
    }
    let ty_ptr = unsafe { ffi::Py_TYPE(val.as_ptr()) };
    if ty_ptr == py.get_type::<PyString>().as_type_ptr() {
        write_py_str(val.cast::<PyString>()?, out, out.bound())?;
        return Ok(true);
    }
    if ty_ptr == py.get_type::<PyBool>().as_type_ptr() {
        text::push_bool(out, val.cast::<PyBool>()?.is_true()).map_err(|_| over())?;
        return Ok(true);
    }
    if ty_ptr == py.get_type::<PyInt>().as_type_ptr() {
        write_py_int(val.cast::<PyInt>()?, out)?;
        return Ok(true);
    }
    if ty_ptr == py.get_type::<PyFloat>().as_type_ptr() {
        match text::push_float(out, val.cast::<PyFloat>()?.value()) {
            Ok(()) => return Ok(true),
            Err(FloatStop::NotFinite(_)) => {
                return Err(WalkError::Failure(WalkFailure::encode(
                    FailureKind::NumberNotFinite { kind: "float" },
                )));
            }
            Err(FloatStop::OverBound(_)) => return Err(over()),
        }
    }
    check_not_placeholder(py, helpers, val)?;

    if val.is_instance(helpers.py_enum.bind(py))? {
        if depth >= MAX_VALUE_JSON_DEPTH {
            return Err(WalkError::Failure(WalkFailure::encode(
                FailureKind::NestingTooDeep {
                    limit: MAX_VALUE_JSON_DEPTH,
                },
            )));
        }
        *proven_user_value = false;
        let inner = val.getattr(helpers.attr_value.bind(py))?;
        encode_any_into_at_depth(py, helpers, &inner, out, depth + 1, max_int_digits)?;
        return Ok(true);
    }
    // `str` / `int` / `float` subclasses (e.g. `StrEnum` handled above, user subclasses here).
    if val.is_instance_of::<PyString>() {
        let base_s = py.get_type::<PyString>().call_method1("__str__", (val,))?;
        write_py_str(base_s.cast::<PyString>()?, out, out.bound())?;
        return Ok(true);
    }
    if val.is_instance_of::<PyInt>() {
        let base_i = py.get_type::<PyInt>().call_method1("__index__", (val,))?;
        write_py_int(base_i.cast::<PyInt>()?, out)?;
        return Ok(true);
    }
    if val.is_instance_of::<PyFloat>() {
        let f: f64 = val.extract()?;
        match text::push_float(out, f) {
            Ok(()) => return Ok(true),
            Err(FloatStop::NotFinite(_)) => {
                return Err(WalkError::Failure(WalkFailure::encode(
                    FailureKind::NumberNotFinite { kind: "float" },
                )));
            }
            Err(FloatStop::OverBound(_)) => return Err(over()),
        }
    }
    if val.is_instance(helpers.py_encoded_value.bind(py))? {
        *proven_user_value = false;
        let text_obj = val.getattr(helpers.attr_text.bind(py))?;
        let text_str = text_obj.cast::<PyString>()?.to_str().map_err(|_| {
            WalkError::Failure(WalkFailure::encode(FailureKind::CoreRefusedValue {
                detail: "string contains a lone UTF-16 surrogate".to_owned(),
            }))
        })?;
        match canonicalize_json_into(text_str, out, depth, max_int_digits) {
            Ok(()) => return Ok(true),
            Err(CanonicalizeError::OverBound) => return Err(over()),
            Err(CanonicalizeError::DepthExceeded) => {
                return Err(WalkError::Failure(WalkFailure::encode(
                    FailureKind::NestingTooDeep {
                        limit: MAX_VALUE_JSON_DEPTH,
                    },
                )));
            }
            Err(CanonicalizeError::NotFiniteFloat) => {
                return Err(WalkError::Failure(WalkFailure::encode(
                    FailureKind::NumberNotFinite { kind: "float" },
                )));
            }
            Err(CanonicalizeError::InvalidJson(detail)) => {
                return Err(WalkError::Failure(WalkFailure::encode(
                    FailureKind::CoreRefusedValue { detail },
                )));
            }
        }
    }
    if let Ok(b) = val.cast::<PyBytes>() {
        text::push_base64_json_str(out, b.as_bytes()).map_err(|_| over())?;
        return Ok(true);
    }
    if val.is_instance(helpers.py_uuid.bind(py))? {
        let n: u128 = val.getattr(helpers.attr_int.bind(py))?.extract()?;
        text::push_uuid_json_str(out, uuid::Uuid::from_u128(n)).map_err(|_| over())?;
        return Ok(true);
    }
    // Check `datetime` BEFORE `date` (`issubclass(datetime, date)` is True!).
    if val.is_instance(helpers.py_datetime.bind(py))? {
        encode_py_datetime(py, helpers, val, out)?;
        return Ok(true);
    }
    if val.is_instance(helpers.py_date.bind(py))? {
        encode_py_date(val, out)?;
        return Ok(true);
    }
    if val.is_instance(helpers.py_time.bind(py))? {
        let iso = val.call_method0("isoformat")?;
        write_py_str(iso.cast::<PyString>()?, out, out.bound())?;
        return Ok(true);
    }
    if val.is_instance(helpers.py_decimal.bind(py))? {
        encode_py_decimal(val, out)?;
        return Ok(true);
    }
    if val.is_instance(helpers.py_timedelta.bind(py))? {
        encode_py_timedelta(val, out)?;
        return Ok(true);
    }
    // Opaque horsies IDs (do NOT count as containers for depth check!).
    for kind in [
        OpaqueIdKind::TaskRunId,
        OpaqueIdKind::WorkflowRunId,
        OpaqueIdKind::QuarantineId,
        OpaqueIdKind::WorkerId,
        OpaqueIdKind::FeedPosition,
        OpaqueIdKind::ChangeToken,
        OpaqueIdKind::PageCursor,
    ] {
        if is_exact_opaque_id(helpers, kind, val) {
            encode_opaque_id(py, helpers, kind, val, out)?;
            return Ok(true);
        }
    }
    Ok(false)
}

fn encode_any_set(
    py: Python<'_>,
    helpers: &CodecHelpers,
    val: &Bound<'_, PyAny>,
    out: &mut OutputBlocks,
    depth: usize,
    max_int_digits: usize,
) -> Result<(), WalkError> {
    let remaining = out.remaining();
    let over = || {
        WalkError::Failure(WalkFailure::encode(FailureKind::OverBound {
            limit: out.bound(),
        }))
    };
    let mut encoded_items: Vec<Vec<u8>> = Vec::with_capacity(val.len()?);
    let mut total_bytes = 2usize;
    for (idx, item_res) in val.try_iter()?.enumerate() {
        let item = item_res?;
        let mut item_out = OutputBlocks::new(remaining.saturating_sub(total_bytes));
        encode_any_into_at_depth(py, helpers, &item, &mut item_out, depth + 1, max_int_digits)
            .map_err(|e| match e {
                WalkError::Failure(f) => WalkError::Failure(f.with_path(&[PathSeg::Index(idx)])),
                WalkError::Py(e) => WalkError::Py(e),
            })?;
        let bytes = item_out.into_bytes();
        if idx > 0 {
            total_bytes = total_bytes.saturating_add(1);
        }
        total_bytes = total_bytes.saturating_add(bytes.len());
        if total_bytes > remaining {
            return Err(over());
        }
        encoded_items.push(bytes);
    }
    encoded_items.sort_unstable();
    out.push_byte(b'[').map_err(|_| over())?;
    for (i, b) in encoded_items.iter().enumerate() {
        if i > 0 {
            out.push_byte(b',').map_err(|_| over())?;
        }
        out.push(b).map_err(|_| over())?;
    }
    out.push_byte(b']').map_err(|_| over())
}

/// Encode any Python wire value (untyped) directly into `out`.
pub(super) fn encode_any_into(
    py: Python<'_>,
    helpers: &CodecHelpers,
    val: &Bound<'_, PyAny>,
    out: &mut OutputBlocks,
) -> Result<(), WalkError> {
    let max_int_digits = py_int_max_str_digits(py);
    encode_any_into_at_depth(py, helpers, val, out, 0, max_int_digits)
}

fn encode_any_into_at_depth(
    py: Python<'_>,
    helpers: &CodecHelpers,
    val: &Bound<'_, PyAny>,
    out: &mut OutputBlocks,
    base_depth: usize,
    max_int_digits: usize,
) -> Result<(), WalkError> {
    if base_depth > MAX_VALUE_JSON_DEPTH {
        return Err(WalkError::Failure(WalkFailure::encode(
            FailureKind::NestingTooDeep {
                limit: MAX_VALUE_JSON_DEPTH,
            },
        )));
    }
    // Create a minimal single-node `Any` plan? Better: walk directly with an explicit stack!
    let mut stack: Vec<AnyFrame> = Vec::new();
    let push_val = |val: &Bound<'_, PyAny>,
                    out: &mut OutputBlocks,
                    stack: &mut Vec<AnyFrame>|
     -> Result<(), WalkError> {
        let depth = base_depth + stack.len();
        if depth > MAX_VALUE_JSON_DEPTH {
            return Err(WalkError::Failure(WalkFailure::encode(
                FailureKind::NestingTooDeep {
                    limit: MAX_VALUE_JSON_DEPTH,
                },
            )));
        }
        let mut ignored_proven = false;
        if try_encode_any_scalar(
            py,
            helpers,
            val,
            out,
            depth,
            max_int_digits,
            &mut ignored_proven,
        )? {
            return Ok(());
        }
        if depth >= MAX_VALUE_JSON_DEPTH {
            return Err(WalkError::Failure(WalkFailure::encode(
                FailureKind::NestingTooDeep {
                    limit: MAX_VALUE_JSON_DEPTH,
                },
            )));
        }
        let over = || {
            WalkError::Failure(WalkFailure::encode(FailureKind::OverBound {
                limit: out.bound(),
            }))
        };
        if val.cast::<PyList>().is_ok() || val.cast::<PyTuple>().is_ok() {
            let is_pylist = val.cast::<PyList>().is_ok();
            let len = val.len()?;
            out.push_byte(b'[').map_err(|_| over())?;
            if len == 0 {
                return out.push_byte(b']').map_err(|_| over());
            }
            stack.push(AnyFrame::List {
                seq: val.clone().unbind(),
                is_pylist,
                index: 0,
                len,
            });
            return Ok(());
        }
        if val.cast::<PySet>().is_ok() || val.cast::<PyFrozenSet>().is_ok() {
            return encode_any_set(py, helpers, val, out, depth, max_int_digits);
        }
        if let Ok(dict) = val.cast::<PyDict>() {
            let mut entries = Vec::with_capacity(dict.len());
            for (k, v) in dict.iter() {
                if k.cast::<PyString>().is_err() {
                    let key_type = py_type_name(&k)?;
                    return Err(WalkError::Failure(WalkFailure::encode(
                        FailureKind::ObjectKeyNotText { key_type },
                    )));
                }
                entries.push((k.unbind(), v.unbind()));
            }
            out.push_byte(b'{').map_err(|_| over())?;
            if entries.is_empty() {
                return out.push_byte(b'}').map_err(|_| over());
            }
            stack.push(AnyFrame::Dict { entries, index: 0 });
            return Ok(());
        }
        if val.is_instance(helpers.py_mapping.bind(py))? {
            let items = val.call_method0("items")?;
            let mut entries = Vec::new();
            for pair in items.try_iter()? {
                let pair = pair?;
                let tup = pair.cast::<PyTuple>()?;
                let k = tup.get_item(0)?;
                let v = tup.get_item(1)?;
                if k.cast::<PyString>().is_err() {
                    let key_type = py_type_name(&k)?;
                    return Err(WalkError::Failure(WalkFailure::encode(
                        FailureKind::ObjectKeyNotText { key_type },
                    )));
                }
                entries.push((k.unbind(), v.unbind()));
            }
            out.push_byte(b'{').map_err(|_| over())?;
            if entries.is_empty() {
                return out.push_byte(b'}').map_err(|_| over());
            }
            stack.push(AnyFrame::Dict { entries, index: 0 });
            return Ok(());
        }
        if val.is_instance(helpers.py_task_run_ref.bind(py))? {
            return encode_task_run_ref(py, helpers, val, out);
        }
        if val.is_instance(helpers.py_durable_run_ref.bind(py))? {
            return encode_workflow_run_ref(py, helpers, "DURABLE_FUNCTION", val, out);
        }
        if val.is_instance(helpers.py_graph_run_ref.bind(py))? {
            return encode_workflow_run_ref(py, helpers, "GRAPH", val, out);
        }
        if val.is_instance(helpers.py_completed.bind(py))? {
            let inner = val.getattr(helpers.attr_value.bind(py))?;
            out.push(br#"{"kind":"ok","value":"#).map_err(|_| over())?;
            let mut sub_out = OutputBlocks::new(out.remaining());
            encode_any_into_at_depth(py, helpers, &inner, &mut sub_out, depth + 1, max_int_digits)
                .map_err(|e| match e {
                    WalkError::Failure(f) => WalkError::Failure(f.under("value")),
                    WalkError::Py(e) => WalkError::Py(e),
                })?;
            out.push_blocks(&sub_out).map_err(|_| over())?;
            return out.push_byte(b'}').map_err(|_| over());
        }
        if val.is_instance(helpers.py_node_not_ended.bind(py))? {
            let node_obj = val.getattr(helpers.attr_node.bind(py))?;
            out.push(br#"{"kind":"not_ended","node_id":"#)
                .map_err(|_| over())?;
            write_py_str(node_obj.cast::<PyString>()?, out, out.bound())?;
            return out.push_byte(b'}').map_err(|_| over());
        }
        if val.is_instance(helpers.py_not_completed.bind(py))? {
            let reason = val.getattr(helpers.attr_reason.bind(py))?;
            let res = helpers
                .fn_encode_not_completed
                .bind(py)
                .call1((reason, depth + 1))?;
            if res.get_type().name()? != "Ok" {
                let err_obj = res.getattr("error")?;
                let problem: String = err_obj.getattr("problem")?.extract()?;
                let path: String = err_obj
                    .getattr("path")
                    .and_then(|p| p.extract())
                    .unwrap_or_default();
                let mut f = WalkFailure::encode(FailureKind::Prebuilt {
                    is_encode: true,
                    py_failure: Arc::new(err_obj.unbind()),
                    problem_text: problem,
                });
                f.path = path;
                return Err(WalkError::Failure(f));
            }
            let native = res.getattr("value")?;
            return encode_json_native_into(py, &native, out, MAX_VALUE_JSON_DEPTH - depth);
        }
        let is_dc: bool = helpers.py_is_dataclass.bind(py).call1((val,))?.extract()?;
        if is_dc && !val.is_instance_of::<pyo3::types::PyType>() {
            let fields = extract_untyped_dataclass_fields(py, helpers, val)?;
            out.push_byte(b'{').map_err(|_| over())?;
            if fields.is_empty() {
                return out.push_byte(b'}').map_err(|_| over());
            }
            stack.push(AnyFrame::Record { fields, index: 0 });
            return Ok(());
        }
        if let Some(base_model) = &helpers.py_pydantic_base_model {
            if val.is_instance(base_model.bind(py))? {
                let cls = val.get_type();
                let mf_any = cls.getattr(helpers.attr_model_fields.bind(py))?;
                let mf = mf_any.cast::<PyDict>()?;
                let mut declared: Vec<String> = Vec::with_capacity(mf.len());
                for (k, _) in mf.iter() {
                    declared.push(k.extract()?);
                }
                let mut pos = 0usize;
                if let Ok(dict_any) = val.getattr(helpers.attr_dict.bind(py)) {
                    if let Ok(dict) = dict_any.cast::<PyDict>() {
                        for (k, _) in dict.iter() {
                            let k_str: String = k.extract()?;
                            if !declared.iter().any(|n| n == &k_str) {
                                return Err(WalkError::Failure(
                                    WalkFailure::encode(FailureKind::MemberNotInType)
                                        .with_path(&[PathSeg::Entry(pos)]),
                                ));
                            }
                            pos += 1;
                        }
                    }
                }
                if let Ok(extra_any) = val.getattr(helpers.attr_model_extra.bind(py)) {
                    if let Ok(extra) = extra_any.cast::<PyDict>() {
                        for (k, _) in extra.iter() {
                            let k_str: String = k.extract()?;
                            if !declared.iter().any(|n| n == &k_str) {
                                return Err(WalkError::Failure(
                                    WalkFailure::encode(FailureKind::MemberNotInType)
                                        .with_path(&[PathSeg::Entry(pos)]),
                                ));
                            }
                            pos += 1;
                        }
                    }
                }
                let mut fields = Vec::with_capacity(declared.len());
                for name in declared {
                    let v = val.getattr(name.as_str())?;
                    fields.push((name, v.unbind()));
                }
                out.push_byte(b'{').map_err(|_| over())?;
                if fields.is_empty() {
                    return out.push_byte(b'}').map_err(|_| over());
                }
                stack.push(AnyFrame::Record { fields, index: 0 });
                return Ok(());
            }
        }
        let type_name = py_type_name(val)?;
        Err(WalkError::Failure(WalkFailure::encode(
            FailureKind::TypeCannotCrossWire { type_name },
        )))
    };

    push_val(val, out, &mut stack)?;

    while let Some(frame) = stack.last_mut() {
        let over = || {
            WalkError::Failure(WalkFailure::encode(FailureKind::OverBound {
                limit: out.bound(),
            }))
        };
        let res: Result<(), WalkError> = match frame {
            AnyFrame::List {
                seq,
                is_pylist,
                index,
                len,
            } => {
                if *index >= *len {
                    out.push_byte(b']').map_err(|_| over())?;
                    let _ = stack.pop();
                    continue;
                }
                let i = *index;
                let is_l = *is_pylist;
                let s = seq.clone_ref(py);
                *index += 1;
                if i > 0 {
                    out.push_byte(b',').map_err(|_| over())?;
                }
                let item = seq_get_item(py, s.bind(py), !is_l, is_l, i)?;
                push_val(&item, out, &mut stack)
            }
            AnyFrame::Dict { entries, index } => {
                if *index >= entries.len() {
                    out.push_byte(b'}').map_err(|_| over())?;
                    let _ = stack.pop();
                    continue;
                }
                let i = *index;
                let k = entries[i].0.clone_ref(py);
                let v = entries[i].1.clone_ref(py);
                *index += 1;
                if i > 0 {
                    out.push_byte(b',').map_err(|_| over())?;
                }
                write_py_object_key(k.bind(py).cast::<PyString>()?, out, out.bound())
                    .and_then(|()| out.push_byte(b':').map_err(|_| over()))
                    .and_then(|()| push_val(v.bind(py), out, &mut stack))
            }
            AnyFrame::Record { fields, index } => {
                if *index >= fields.len() {
                    out.push_byte(b'}').map_err(|_| over())?;
                    let _ = stack.pop();
                    continue;
                }
                let i = *index;
                let name = fields[i].0.clone();
                let v = fields[i].1.clone_ref(py);
                *index += 1;
                if i > 0 {
                    out.push_byte(b',').map_err(|_| over())?;
                }
                check_not_engine_key(&name, out.len())
                    .and_then(|()| text::push_json_str(out, &name).map_err(|_| over()))
                    .and_then(|()| out.push_byte(b':').map_err(|_| over()))
                    .and_then(|()| push_val(v.bind(py), out, &mut stack))
            }
        };
        if let Err(WalkError::Failure(f)) = res {
            let path = any_stack_path(&stack);
            return Err(WalkError::Failure(f.with_path(&path)));
        }
        res?;
    }
    Ok(())
}

enum AnyFrame {
    List {
        seq: Py<PyAny>,
        is_pylist: bool,
        index: usize,
        len: usize,
    },
    Dict {
        entries: Vec<(Py<PyAny>, Py<PyAny>)>,
        index: usize,
    },
    Record {
        fields: Vec<(String, Py<PyAny>)>,
        index: usize,
    },
}

fn any_stack_path(stack: &[AnyFrame]) -> Vec<PathSeg> {
    let mut path = Vec::with_capacity(stack.len());
    for frame in stack {
        match frame {
            AnyFrame::List { index, .. } => path.push(PathSeg::Index(index.saturating_sub(1))),
            AnyFrame::Dict { index, .. } => path.push(PathSeg::Entry(index.saturating_sub(1))),
            AnyFrame::Record { fields, index } => {
                if let Some((name, _)) = fields.get(index.saturating_sub(1)) {
                    path.push(PathSeg::Field(name.clone()));
                }
            }
        }
    }
    path
}

/// Fast explicit-stack encoder for already JSON-native Python values
/// (`None|bool|int|float|str|list|tuple|dict`). Used by `encode_user_value`
/// and `decode_parsed`.
pub(super) fn encode_json_native_into(
    py: Python<'_>,
    value: &Bound<'_, PyAny>,
    out: &mut OutputBlocks,
    max_depth: usize,
) -> Result<(), WalkError> {
    enum NativeFrame {
        Seq {
            seq: Py<PyAny>,
            is_pylist: bool,
            index: usize,
            len: usize,
        },
        Dict {
            entries: Vec<(Py<PyAny>, Py<PyAny>)>,
            index: usize,
        },
    }

    let mut stack: Vec<NativeFrame> = Vec::new();
    let emit = |val: &Bound<'_, PyAny>,
                out: &mut OutputBlocks,
                stack: &mut Vec<NativeFrame>|
     -> Result<(), WalkError> {
        let depth = stack.len();
        if depth > max_depth {
            return Err(WalkError::Failure(WalkFailure::encode(
                FailureKind::NestingTooDeep { limit: max_depth },
            )));
        }
        let over = || {
            WalkError::Failure(WalkFailure::encode(FailureKind::OverBound {
                limit: out.bound(),
            }))
        };
        if val.is_none() {
            return out.push(b"null").map_err(|_| over());
        }
        if let Ok(b) = val.cast::<PyBool>() {
            return text::push_bool(out, b.is_true()).map_err(|_| over());
        }
        if let Ok(i) = val.cast::<PyInt>() {
            return write_py_int(i, out);
        }
        if let Ok(f) = val.cast::<PyFloat>() {
            return match text::push_float(out, f.value()) {
                Ok(()) => Ok(()),
                Err(FloatStop::NotFinite(_)) => Err(WalkError::Failure(WalkFailure::encode(
                    FailureKind::NumberNotFinite { kind: "float" },
                ))),
                Err(FloatStop::OverBound(_)) => Err(over()),
            };
        }
        if let Ok(s) = val.cast::<PyString>() {
            return write_py_str(s, out, out.bound());
        }
        if val.cast::<PyList>().is_ok() || val.cast::<PyTuple>().is_ok() {
            if depth >= max_depth {
                return Err(WalkError::Failure(WalkFailure::encode(
                    FailureKind::NestingTooDeep { limit: max_depth },
                )));
            }
            let is_pylist = val.cast::<PyList>().is_ok();
            let len = val.len()?;
            out.push_byte(b'[').map_err(|_| over())?;
            if len == 0 {
                return out.push_byte(b']').map_err(|_| over());
            }
            stack.push(NativeFrame::Seq {
                seq: val.clone().unbind(),
                is_pylist,
                index: 0,
                len,
            });
            return Ok(());
        }
        if let Ok(dict) = val.cast::<PyDict>() {
            if depth >= max_depth {
                return Err(WalkError::Failure(WalkFailure::encode(
                    FailureKind::NestingTooDeep { limit: max_depth },
                )));
            }
            out.push_byte(b'{').map_err(|_| over())?;
            if dict.is_empty() {
                return out.push_byte(b'}').map_err(|_| over());
            }
            let mut entries = Vec::with_capacity(dict.len());
            for (k, v) in dict.iter() {
                entries.push((k.unbind(), v.unbind()));
            }
            stack.push(NativeFrame::Dict { entries, index: 0 });
            return Ok(());
        }
        let type_name = py_type_name(val)?;
        Err(WalkError::Failure(WalkFailure::encode(
            FailureKind::TypeCannotCrossWire { type_name },
        )))
    };

    emit(value, out, &mut stack)?;

    while let Some(frame) = stack.last_mut() {
        let over = || {
            WalkError::Failure(WalkFailure::encode(FailureKind::OverBound {
                limit: out.bound(),
            }))
        };
        match frame {
            NativeFrame::Seq {
                seq,
                is_pylist,
                index,
                len,
            } => {
                if *index >= *len {
                    out.push_byte(b']').map_err(|_| over())?;
                    let _ = stack.pop();
                    continue;
                }
                let i = *index;
                let is_l = *is_pylist;
                let s = seq.clone_ref(py);
                *index += 1;
                if i > 0 {
                    out.push_byte(b',').map_err(|_| over())?;
                }
                let item = seq_get_item(py, s.bind(py), !is_l, is_l, i)?;
                emit(&item, out, &mut stack)?;
            }
            NativeFrame::Dict { entries, index } => {
                if *index >= entries.len() {
                    out.push_byte(b'}').map_err(|_| over())?;
                    let _ = stack.pop();
                    continue;
                }
                let i = *index;
                let k = entries[i].0.clone_ref(py);
                let v = entries[i].1.clone_ref(py);
                *index += 1;
                if i > 0 {
                    out.push_byte(b',').map_err(|_| over())?;
                }
                let k_bound = k.bind(py);
                let Ok(k_str) = k_bound.cast::<PyString>() else {
                    let key_type = py_type_name(k_bound)?;
                    return Err(WalkError::Failure(WalkFailure::encode(
                        FailureKind::ObjectKeyNotText { key_type },
                    )));
                };
                write_py_object_key(k_str, out, out.bound())?;
                out.push_byte(b':').map_err(|_| over())?;
                emit(v.bind(py), out, &mut stack)?;
            }
        }
    }
    Ok(())
}

// --- Small helpers ---

#[inline]
fn seq_get_item<'py>(
    _py: Python<'py>,
    seq: &Bound<'py, PyAny>,
    is_pytuple: bool,
    is_pylist: bool,
    idx: usize,
) -> PyResult<Bound<'py, PyAny>> {
    if is_pylist {
        seq.cast::<PyList>()?.get_item(idx)
    } else if is_pytuple {
        seq.cast::<PyTuple>()?.get_item(idx)
    } else {
        seq.get_item(idx)
    }
}

fn attach_encode_path(state: &EncodeState, err: WalkError) -> WalkError {
    match err {
        WalkError::Failure(f) => WalkError::Failure(f.with_path(&state.current_path())),
        WalkError::Py(e) => WalkError::Py(e),
    }
}

fn py_type_name(obj: &Bound<'_, PyAny>) -> PyResult<String> {
    Ok(obj.get_type().name()?.to_string_lossy().into_owned())
}
