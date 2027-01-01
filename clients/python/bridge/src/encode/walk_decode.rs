//! Single-pass streaming native Rust typed decoder: UTF-8 JSON bytes ->
//! typed Python objects with zero intermediate `dict`/`list`/`serde_json::Value`
//! trees and explicit heap stack (no stack overflow, time-sliced
//! stepping, zero Rust locks held across Python code).

use std::borrow::Cow;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use chrono::{DateTime, FixedOffset, NaiveDate, NaiveTime};
use perennial_core::text_forms::{
    ChangeTokenText, ChildProcessIncidentIdText, FeedPositionText, FeedPositionWithin,
    PageCursorText, QuarantineIdText, TaskRunIdText, WorkerIdText, WorkflowRunIdText,
};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{
    PyBool, PyBytes, PyDict, PyFloat, PyFrozenSet, PyInt, PyList, PySet, PyString, PyTuple,
};

use self::short_texts::ShortTexts;
use super::error::{FailureKind, PathSeg, WalkError, WalkFailure};
use super::json_scan::{JsonKind, JsonScanner, NumToken, ScanError, MAX_STORED_JSON_DEPTH};
use super::plan::{
    CodecHelpers, DataclassSpec, DefaultKind, EnumSpec, LiteralSpec, NodeId, OpaqueIdKind,
    PlanNode, PrimKey, PydanticSpec, TypePlan, UnionSpec, KIND_BOOL, KIND_DICT, KIND_FLOAT,
    KIND_INT, KIND_LIST, KIND_NONE, KIND_STR,
};
use super::text::decode_base64_to_pybytes;

/// Check the time budget every N decoded items when a slice deadline is active.
const STEP_CHECK_MASK: u32 = 3;

/// Core wire bound on integer digits (matches `perennial_core` `MAX_INT_DIGITS`).
const CORE_MAX_INT_DIGITS: usize = 4300;

/// Read Python's active `sys.get_int_max_str_digits()`, capped at `CORE_MAX_INT_DIGITS`
/// (4300) even if the process disables or raises Python's own limit. The program can
/// change the limit at any time, so each value reads it.
pub(super) fn py_int_max_str_digits(py: Python<'_>) -> usize {
    static LIMIT_OF_PYTHON: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
    let py_limit = LIMIT_OF_PYTHON
        .import(py, "sys", "get_int_max_str_digits")
        .and_then(|limit| limit.call0())
        .and_then(|v| v.extract::<usize>())
        .unwrap_or(CORE_MAX_INT_DIGITS);
    if py_limit == 0 {
        CORE_MAX_INT_DIGITS
    } else {
        py_limit.min(CORE_MAX_INT_DIGITS)
    }
}

/// Result of a one-shot decode of UTF-8 JSON bytes into a Python value.
pub(super) fn decode_one_shot_bytes<'py>(
    py: Python<'py>,
    plan: &TypePlan,
    raw: &Bound<'py, PyBytes>,
    error_map: Option<&Bound<'py, PyAny>>,
) -> PyResult<Bound<'py, PyAny>> {
    let helpers = plan.helpers.bind(py).get();
    let slice = raw.as_bytes();

    // Fast path for root `EncodedValue`: matches `codec.decode_bytes` lines 781-786
    // (returns `TextNotUtf8(offset)` on invalid UTF-8, accepts any valid UTF-8 text).
    if plan.root_is_encoded_value {
        return match std::str::from_utf8(slice) {
            Ok(text) => {
                let ev = helpers
                    .py_encoded_value
                    .bind(py)
                    .call1((text, slice.len()))?;
                Ok((true, ev).into_pyobject(py)?.into_any())
            }
            Err(err) => {
                let f = WalkFailure::decode(FailureKind::TextNotUtf8 {
                    offset: err.valid_up_to(),
                })
                .to_py_failure(py, helpers)?;
                Ok((false, f).into_pyobject(py)?.into_any())
            }
        };
    }

    if let Err(err) = std::str::from_utf8(slice) {
        let f = WalkFailure::decode(FailureKind::BytesNotJson {
            detail: format!(
                "byte {} does not start a valid UTF-8 sequence",
                err.valid_up_to()
            ),
        })
        .to_py_failure(py, helpers)?;
        return Ok((false, f).into_pyobject(py)?.into_any());
    }

    let max_int_digits = py_int_max_str_digits(py);
    let mut state = DecodeState::new(
        Arc::clone(&plan.nodes),
        plan.root,
        plan.helpers.clone_ref(py),
        raw.clone().unbind(),
        error_map.map(|m| m.clone().unbind()),
        max_int_digits,
        plan.root_is_hook_input,
    );
    state.texts = ShortTexts::for_input(slice.len());

    match state.run_until(py, None) {
        Ok(StepOutcome::Done(val)) => Ok((true, val).into_pyobject(py)?.into_any()),
        Ok(StepOutcome::Paused) => Err(PyRuntimeError::new_err(
            "one-shot decode paused unexpectedly",
        )),
        Err(WalkError::Failure(failure)) => {
            let py_fail = failure.to_py_failure(py, helpers)?;
            Ok((false, py_fail).into_pyobject(py)?.into_any())
        }
        Err(WalkError::Py(err)) => Err(err),
    }
}

/// Internal synchronous validation/decode of a `&[u8]` slice against `node_id`
/// inside `plan` (used by `walk_encode.rs`'s cold cross-representation fallback
/// and by union trials).
pub(super) fn decode_slice_node(
    py: Python<'_>,
    nodes: &Arc<Vec<PlanNode>>,
    node_id: NodeId,
    helpers_py: &Py<CodecHelpers>,
    raw_bytes: &[u8],
    error_map: Option<&Py<PyAny>>,
    max_int_digits: usize,
) -> Result<Py<PyAny>, WalkError> {
    SliceDecodeCtx {
        helpers: helpers_py.bind(py).get(),
        nodes,
        helpers_py,
        error_map,
        max_int_digits,
        texts: &mut ShortTexts::for_input(raw_bytes.len()),
    }
    .decode_slice(py, node_id, raw_bytes)
}

/// Time-budgeted incremental decoder.
///
/// Holds zero Rust lock while touching Python objects: `step()` takes
/// `DecodeState` out of the `Mutex<Option<_>>`, drops the lock, runs one slice,
/// and puts it back only if `Paused`.
#[pyclass(module = "perennial._core", frozen)]
pub struct DecodeStepper {
    state: Mutex<Option<DecodeState>>,
    helpers: Py<CodecHelpers>,
}

impl DecodeStepper {
    pub(super) fn start(
        py: Python<'_>,
        plan: &TypePlan,
        raw: &Bound<'_, PyBytes>,
        error_map: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let max_int_digits = py_int_max_str_digits(py);
        let state = DecodeState::from_plan(py, plan, raw, error_map, max_int_digits);
        Ok(Self {
            state: Mutex::new(Some(state)),
            helpers: plan.helpers.clone_ref(py),
        })
    }
}

#[pymethods]
impl DecodeStepper {
    /// Advance decoding for at most `budget_us` microseconds (default 5000 us = 5 ms).
    /// Returns:
    /// - `None` if paused (more work remains)
    /// - `(True, decoded_value)` when finished
    /// - `(False, DecodeFailure)` on codec refusal.
    #[pyo3(signature = (budget_us=5000))]
    fn step<'py>(&self, py: Python<'py>, budget_us: u64) -> PyResult<Bound<'py, PyAny>> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .ok_or_else(|| {
                PyRuntimeError::new_err("DecodeStepper is already running or finished")
            })?;
        // Lock dropped BEFORE running any Python code or dropping any Python object.
        let helpers = self.helpers.bind(py).get();
        if let Some(early) = state.take_early_result(py)? {
            return match early {
                Ok(val) => Ok((true, val).into_pyobject(py)?.into_any()),
                Err(failure) => {
                    let py_fail = failure.to_py_failure(py, helpers)?;
                    Ok((false, py_fail).into_pyobject(py)?.into_any())
                }
            };
        }
        let deadline = Some(Instant::now() + Duration::from_micros(budget_us));
        match state.run_until(py, deadline) {
            Ok(StepOutcome::Paused) => {
                let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                *guard = Some(state);
                Ok(py.None().into_bound(py))
            }
            Ok(StepOutcome::Done(val)) => Ok((true, val).into_pyobject(py)?.into_any()),
            Err(WalkError::Failure(failure)) => {
                let py_fail = failure.to_py_failure(py, helpers)?;
                Ok((false, py_fail).into_pyobject(py)?.into_any())
            }
            Err(WalkError::Py(err)) => Err(err),
        }
    }
}

enum StepOutcome {
    Done(Py<PyAny>),
    Paused,
}

/// Active container frame on the explicit heap stack.
enum DecodeFrame {
    List {
        elem: NodeId,
        out: Py<PyList>,
        index: usize,
        need_comma: bool,
    },
    TupleFixed {
        node: NodeId,
        out: Vec<Py<PyAny>>,
        index: usize,
        need_comma: bool,
    },
    TupleVariadic {
        elem: NodeId,
        out: Vec<Py<PyAny>>,
        index: usize,
        need_comma: bool,
    },
    Set {
        elem: NodeId,
        frozen: bool,
        out: Vec<Py<PyAny>>,
        index: usize,
        need_comma: bool,
    },
    Dict {
        key_node: NodeId,
        val_node: NodeId,
        key_is_plain_str: bool,
        out: Py<PyDict>,
        entry_pos: usize,
        pending_key: Option<Py<PyAny>>,
        need_comma: bool,
    },
    Dataclass {
        node: NodeId,
        /// Where the slots of the record begin in `DecodeState::record_slots`: one for each field.
        slots_from: usize,
        /// Where the marks of the record begin in `DecodeState::record_seen`: one for each field.
        seen_from: usize,
        current: CurrentMember,
        entry_pos: usize,
        need_comma: bool,
        /// Deferred first non-fatal field error while scanning remaining keys
        /// to preserve `unknown > missing > literal > field` priority.
        deferred_err: Option<WalkFailure>,
    },
    TypedDict {
        node: NodeId,
        out: Py<PyDict>,
        /// As in `Dataclass`.
        seen_from: usize,
        current: CurrentMember,
        entry_pos: usize,
        need_comma: bool,
        deferred_err: Option<WalkFailure>,
    },
    Pydantic {
        node: NodeId,
        out: Py<PyDict>,
        /// As in `Dataclass`.
        seen_from: usize,
        current: CurrentMember,
        entry_pos: usize,
        need_comma: bool,
        deferred_err: Option<WalkFailure>,
    },
    AnyArray {
        out: Py<PyList>,
        need_comma: bool,
    },
    AnyObject {
        out: Py<PyDict>,
        pending_key: Option<Py<PyString>>,
        need_comma: bool,
    },
}

/// The member of a record whose value its frame reads, or read last. The name of the member
/// is in the plan, and only the path of a failure reads it.
#[derive(Debug, Clone, Copy)]
enum CurrentMember {
    /// The frame has read no known member.
    NoneYet,
    /// The field of the plan node with this index.
    At(usize),
}

/// Complete resumable state of a streaming JSON-bytes-to-Python decode.
struct DecodeState {
    nodes: Arc<Vec<PlanNode>>,
    root: NodeId,
    helpers: Py<CodecHelpers>,
    raw: Py<PyBytes>,
    error_map: Option<Py<PyAny>>,
    max_int_digits: usize,
    root_is_encoded_value: bool,
    root_is_hook_input: bool,
    pos: usize,
    started: bool,
    frames: Vec<DecodeFrame>,
    /// The field values of the open dataclass records, the innermost record last. A record
    /// ends before the record around it goes on, so its slots are always at the end.
    record_slots: Vec<Option<Py<PyAny>>>,
    /// Whether the text had each field of the open records, in the same order.
    record_seen: Vec<bool>,
    scratch: Vec<u8>,
    /// The short texts that this decode made, for the next text with the same letters.
    texts: ShortTexts,
    ops: u32,
}

impl DecodeState {
    fn new(
        nodes: Arc<Vec<PlanNode>>,
        root: NodeId,
        helpers: Py<CodecHelpers>,
        raw: Py<PyBytes>,
        error_map: Option<Py<PyAny>>,
        max_int_digits: usize,
        root_is_hook_input: bool,
    ) -> Self {
        Self {
            nodes,
            root,
            helpers,
            raw,
            error_map,
            max_int_digits,
            root_is_encoded_value: false,
            root_is_hook_input,
            pos: 0,
            started: false,
            frames: Vec::new(),
            record_slots: Vec::new(),
            record_seen: Vec::new(),
            scratch: Vec::new(),
            texts: ShortTexts::MakesEach,
            ops: 0,
        }
    }

    fn from_plan(
        py: Python<'_>,
        plan: &TypePlan,
        raw: &Bound<'_, PyBytes>,
        error_map: Option<&Bound<'_, PyAny>>,
        max_int_digits: usize,
    ) -> Self {
        Self {
            nodes: Arc::clone(&plan.nodes),
            root: plan.root,
            helpers: plan.helpers.clone_ref(py),
            raw: raw.clone().unbind(),
            error_map: error_map.map(|m| m.clone().unbind()),
            max_int_digits,
            root_is_encoded_value: plan.root_is_encoded_value,
            root_is_hook_input: plan.root_is_hook_input,
            pos: 0,
            started: false,
            frames: Vec::new(),
            record_slots: Vec::new(),
            record_seen: Vec::new(),
            scratch: Vec::new(),
            texts: ShortTexts::for_input(raw.as_bytes().len()),
            ops: 0,
        }
    }

    fn take_early_result(
        &mut self,
        py: Python<'_>,
    ) -> PyResult<Option<Result<Py<PyAny>, WalkFailure>>> {
        if self.started {
            return Ok(None);
        }
        let slice = self.raw.bind(py).as_bytes();
        if self.root_is_encoded_value {
            self.started = true;
            return match std::str::from_utf8(slice) {
                Ok(text) => {
                    let ev = self
                        .helpers
                        .bind(py)
                        .get()
                        .py_encoded_value
                        .bind(py)
                        .call1((text, slice.len()))?
                        .unbind();
                    Ok(Some(Ok(ev)))
                }
                Err(err) => Ok(Some(Err(WalkFailure::decode(FailureKind::TextNotUtf8 {
                    offset: err.valid_up_to(),
                })))),
            };
        }
        if let Err(err) = std::str::from_utf8(slice) {
            self.started = true;
            return Ok(Some(Err(WalkFailure::decode(FailureKind::BytesNotJson {
                detail: format!(
                    "byte {} does not start a valid UTF-8 sequence",
                    err.valid_up_to()
                ),
            }))));
        }
        Ok(None)
    }

    /// Build the current path segments from active frames (only called on error!).
    #[cold]
    fn current_path(&self) -> Vec<PathSeg> {
        let mut path = Vec::with_capacity(self.frames.len());
        for frame in &self.frames {
            match frame {
                DecodeFrame::List { index, .. }
                | DecodeFrame::TupleFixed { index, .. }
                | DecodeFrame::TupleVariadic { index, .. }
                | DecodeFrame::Set { index, .. } => path.push(PathSeg::Index(*index)),
                DecodeFrame::Dict { entry_pos, .. } => path.push(PathSeg::Entry(*entry_pos)),
                DecodeFrame::Dataclass { node, current, .. }
                | DecodeFrame::TypedDict { node, current, .. }
                | DecodeFrame::Pydantic { node, current, .. } => match current {
                    CurrentMember::NoneYet => {}
                    CurrentMember::At(field_idx) => {
                        let name = self.member_name(*node, *field_idx);
                        if !name.is_empty() {
                            path.push(PathSeg::Field(name.to_owned()));
                        }
                    }
                },
                DecodeFrame::AnyArray { .. } | DecodeFrame::AnyObject { .. } => {}
            }
        }
        path
    }

    /// The name of the field `field_idx` of the record node `node`.
    #[cold]
    fn member_name(&self, node: NodeId, field_idx: usize) -> &str {
        match &self.nodes[node] {
            PlanNode::Dataclass(spec) => &spec.fields[field_idx].name,
            PlanNode::TypedDict(spec) => &spec.fields[field_idx].name,
            PlanNode::PydanticModel(spec) => &spec.fields[field_idx].name,
            _ => unreachable!("a record frame has a record node"),
        }
    }

    /// Ensure the JSON text satisfies the core strict JSON read rule before
    /// returning a declared-type mismatch, so strict JSON faults (in exact
    /// left-to-right text order) always take precedence as `BytesNotJson`.
    #[cold]
    fn verify_syntax_before_failure(&self, bytes: &[u8], failure: WalkFailure) -> WalkError {
        if matches!(
            failure.kind,
            FailureKind::BytesNotJson { .. } | FailureKind::TextNotUtf8 { .. }
        ) {
            return WalkError::Failure(failure);
        }
        if let Ok(text) = std::str::from_utf8(bytes) {
            if let Err(strict_err) = perennial_core::values::JsonText::parse(text) {
                return WalkError::Failure(WalkFailure::decode(FailureKind::BytesNotJson {
                    detail: strict_err.to_string(),
                }));
            }
        }
        let mut check = JsonScanner::from_utf8_bytes(bytes, self.max_int_digits);
        if let Err(scan_err) = check
            .skip_value(MAX_STORED_JSON_DEPTH)
            .and_then(|_| check.expect_eof())
        {
            return WalkError::Failure(WalkFailure::decode(FailureKind::BytesNotJson {
                detail: scan_err.detail,
            }));
        }
        WalkError::Failure(failure)
    }

    fn run_until(
        &mut self,
        py: Python<'_>,
        deadline: Option<Instant>,
    ) -> Result<StepOutcome, WalkError> {
        // Clone the `Py<PyBytes>` handle once so we can borrow its immutable slice
        // for the whole slice duration while `&mut self` mutates fields cleanly.
        let raw_bound = self.raw.bind(py).clone();
        let bytes = raw_bound.as_bytes();
        let helpers_py = self.helpers.clone_ref(py);
        let helpers = helpers_py.bind(py).get();
        let mut scanner = JsonScanner::from_utf8_at(bytes, self.pos, self.max_int_digits);

        let result = self.run_loop(py, helpers, &mut scanner, deadline);
        self.pos = scanner.pos();

        match result {
            Ok(outcome) => Ok(outcome),
            Err(WalkError::Failure(failure)) => {
                Err(self.verify_syntax_before_failure(bytes, failure))
            }
            Err(WalkError::Py(err)) => Err(WalkError::Py(err)),
        }
    }

    fn run_loop(
        &mut self,
        py: Python<'_>,
        helpers: &CodecHelpers,
        scanner: &mut JsonScanner<'_>,
        deadline: Option<Instant>,
    ) -> Result<StepOutcome, WalkError> {
        let mut ready_val: Option<Py<PyAny>> = None;

        if !self.started {
            self.started = true;
            match self.decode_next_value(py, helpers, scanner, self.root)? {
                NextStep::Value(v) => ready_val = Some(v),
                NextStep::Pushed => {}
            }
        }

        loop {
            // Deliver any completed child value before checking the slice
            // deadline so `ready_val` is always `None` at the pause point
            // (eliminating parity phase-locks on 2-step containers such as
            // lists of scalar dataclasses).
            if let Some(val) = ready_val.take() {
                if self.frames.is_empty() {
                    scanner.expect_eof().map_err(scan_to_walk)?;
                    if self.root_is_hook_input {
                        attach_hook_stored_text(py, helpers, &val, &self.raw)?;
                    }
                    return Ok(StepOutcome::Done(val));
                }
                self.deliver_value(py, val)?;
            }

            // Check time budget periodically now that every completed child
            // has been stored in its parent frame.
            if let Some(limit_at) = deadline {
                self.ops = self.ops.wrapping_add(1);
                if (self.ops & STEP_CHECK_MASK) == 0 && Instant::now() >= limit_at {
                    return Ok(StepOutcome::Paused);
                }
            }

            // Advance the top container frame.
            let next_node = self.step_top_frame(py, helpers, scanner)?;
            match next_node {
                FrameStep::DecodeChild(child_node) => {
                    match self.decode_next_value(py, helpers, scanner, child_node)? {
                        NextStep::Value(v) => ready_val = Some(v),
                        NextStep::Pushed => {}
                    }
                }
                FrameStep::Finished(v) => {
                    ready_val = Some(v);
                }
                FrameStep::ChildDeferredError(err) => {
                    // Only reachable inside record frames where we want to finish
                    // scanning keys to keep `unknown > missing > literal > field` order.
                    self.record_deferred_error(err);
                }
            }
        }
    }

    fn deliver_value(&mut self, py: Python<'_>, val: Py<PyAny>) -> Result<(), WalkError> {
        let Some(frame) = self.frames.last_mut() else {
            return Ok(());
        };
        match frame {
            DecodeFrame::List { out, index, .. } => {
                out.bind(py).append(val)?;
                *index += 1;
            }
            DecodeFrame::TupleFixed { out, index, .. }
            | DecodeFrame::TupleVariadic { out, index, .. }
            | DecodeFrame::Set { out, index, .. } => {
                out.push(val);
                *index += 1;
            }
            DecodeFrame::Dict {
                out,
                pending_key,
                entry_pos,
                ..
            } => {
                if let Some(key) = pending_key.take() {
                    out.bind(py).set_item(key, val)?;
                    *entry_pos += 1;
                }
            }
            DecodeFrame::Dataclass {
                slots_from,
                current,
                ..
            } => match current {
                CurrentMember::At(field_idx) => {
                    self.record_slots[*slots_from + *field_idx] = Some(val);
                }
                CurrentMember::NoneYet => unreachable!("a record reads a value after its key"),
            },
            DecodeFrame::TypedDict {
                node, out, current, ..
            }
            | DecodeFrame::Pydantic {
                node, out, current, ..
            } => {
                let CurrentMember::At(field_idx) = *current else {
                    unreachable!("a record reads a value after its key");
                };
                let key = match &self.nodes[*node] {
                    PlanNode::TypedDict(spec) => &spec.fields[field_idx].py_name,
                    PlanNode::PydanticModel(spec) => &spec.fields[field_idx].py_name,
                    _ => unreachable!("a record frame has a record node"),
                };
                out.bind(py).set_item(key.bind(py), val)?;
            }
            DecodeFrame::AnyArray { out, .. } => {
                out.bind(py).append(val)?;
            }
            DecodeFrame::AnyObject {
                out, pending_key, ..
            } => {
                if let Some(key) = pending_key.take() {
                    out.bind(py).set_item(key, val)?;
                }
            }
        }
        Ok(())
    }

    fn record_deferred_error(&mut self, err: WalkFailure) {
        if let Some(
            DecodeFrame::Dataclass { deferred_err, .. }
            | DecodeFrame::TypedDict { deferred_err, .. }
            | DecodeFrame::Pydantic { deferred_err, .. },
        ) = self.frames.last_mut()
        {
            if deferred_err.is_none() {
                *deferred_err = Some(err);
            }
        }
    }

    fn step_top_frame(
        &mut self,
        py: Python<'_>,
        helpers: &CodecHelpers,
        scanner: &mut JsonScanner<'_>,
    ) -> Result<FrameStep, WalkError> {
        let Some(frame) = self.frames.last_mut() else {
            return Err(WalkError::Py(PyRuntimeError::new_err(
                "decode stack unexpectedly empty",
            )));
        };

        match frame {
            DecodeFrame::List {
                elem, need_comma, ..
            } => {
                let elem_node = *elem;
                if *need_comma {
                    if scanner.consume_byte(b',') {
                        return Ok(FrameStep::DecodeChild(elem_node));
                    }
                    if scanner.consume_byte(b']') {
                        let Some(DecodeFrame::List { out, .. }) = self.frames.pop() else {
                            unreachable!("top frame was List");
                        };
                        return Ok(FrameStep::Finished(out.into_any()));
                    }
                    return Err(scan_to_walk(ScanError::new(format!(
                        "Expecting ',' or ']' at byte {}",
                        scanner.pos()
                    ))));
                }
                if scanner.consume_byte(b']') {
                    let Some(DecodeFrame::List { out, .. }) = self.frames.pop() else {
                        unreachable!("top frame was List");
                    };
                    return Ok(FrameStep::Finished(out.into_any()));
                }
                *need_comma = true;
                Ok(FrameStep::DecodeChild(elem_node))
            }

            DecodeFrame::TupleVariadic {
                elem, need_comma, ..
            } => {
                let elem_node = *elem;
                if *need_comma {
                    if scanner.consume_byte(b',') {
                        return Ok(FrameStep::DecodeChild(elem_node));
                    }
                    if scanner.consume_byte(b']') {
                        let Some(DecodeFrame::TupleVariadic { out, .. }) = self.frames.pop() else {
                            unreachable!("top frame was TupleVariadic");
                        };
                        let tup = PyTuple::new(py, out)?.into_any().unbind();
                        return Ok(FrameStep::Finished(tup));
                    }
                    return Err(scan_to_walk(ScanError::new(format!(
                        "Expecting ',' or ']' at byte {}",
                        scanner.pos()
                    ))));
                }
                if scanner.consume_byte(b']') {
                    let Some(DecodeFrame::TupleVariadic { out, .. }) = self.frames.pop() else {
                        unreachable!("top frame was TupleVariadic");
                    };
                    let tup = PyTuple::new(py, out)?.into_any().unbind();
                    return Ok(FrameStep::Finished(tup));
                }
                *need_comma = true;
                Ok(FrameStep::DecodeChild(elem_node))
            }

            DecodeFrame::TupleFixed {
                node,
                index,
                need_comma,
                ..
            } => {
                let node_id = *node;
                let cur_idx = *index;
                let PlanNode::TupleFixed { elems } = &self.nodes[node_id] else {
                    unreachable!("TupleFixed frame node");
                };
                let expected_len = elems.len();
                let next_elem = elems.get(cur_idx).copied();

                if *need_comma {
                    if scanner.consume_byte(b',') {
                        let Some(child_node) = next_elem else {
                            // Too many elements: count total length by skipping rest.
                            let mut actual = cur_idx;
                            loop {
                                let _ = scanner
                                    .skip_value(MAX_STORED_JSON_DEPTH)
                                    .map_err(scan_to_walk)?;
                                actual += 1;
                                if scanner.consume_byte(b',') {
                                    continue;
                                }
                                if scanner.consume_byte(b']') {
                                    break;
                                }
                                return Err(scan_to_walk(ScanError::new(format!(
                                    "Expecting ',' or ']' at byte {}",
                                    scanner.pos()
                                ))));
                            }
                            let _ = self.frames.pop();
                            let path = self.current_path();
                            return Err(WalkError::Failure(
                                WalkFailure::decode(FailureKind::ValueRefused {
                                    target: "tuple".to_owned(),
                                    detail: format!(
                                        "expected tuple of length {expected_len}, got {actual}"
                                    ),
                                })
                                .with_path(&path),
                            ));
                        };
                        return Ok(FrameStep::DecodeChild(child_node));
                    }
                    if scanner.consume_byte(b']') {
                        let Some(DecodeFrame::TupleFixed { out, .. }) = self.frames.pop() else {
                            unreachable!("top frame was TupleFixed");
                        };
                        if out.len() != expected_len {
                            let path = self.current_path();
                            return Err(WalkError::Failure(
                                WalkFailure::decode(FailureKind::ValueRefused {
                                    target: "tuple".to_owned(),
                                    detail: format!(
                                        "expected tuple of length {expected_len}, got {}",
                                        out.len()
                                    ),
                                })
                                .with_path(&path),
                            ));
                        }
                        let tup = PyTuple::new(py, out)?.into_any().unbind();
                        return Ok(FrameStep::Finished(tup));
                    }
                    return Err(scan_to_walk(ScanError::new(format!(
                        "Expecting ',' or ']' at byte {}",
                        scanner.pos()
                    ))));
                }
                if scanner.consume_byte(b']') {
                    let _ = self.frames.pop();
                    if expected_len != 0 {
                        let path = self.current_path();
                        return Err(WalkError::Failure(
                            WalkFailure::decode(FailureKind::ValueRefused {
                                target: "tuple".to_owned(),
                                detail: format!("expected tuple of length {expected_len}, got 0"),
                            })
                            .with_path(&path),
                        ));
                    }
                    let tup = PyTuple::empty(py).into_any().unbind();
                    return Ok(FrameStep::Finished(tup));
                }
                *need_comma = true;
                let Some(child_node) = next_elem else {
                    // expected_len == 0 but array is non-empty: count elements.
                    let mut actual = 0usize;
                    loop {
                        let _ = scanner
                            .skip_value(MAX_STORED_JSON_DEPTH)
                            .map_err(scan_to_walk)?;
                        actual += 1;
                        if scanner.consume_byte(b',') {
                            continue;
                        }
                        if scanner.consume_byte(b']') {
                            break;
                        }
                        return Err(scan_to_walk(ScanError::new(format!(
                            "Expecting ',' or ']' at byte {}",
                            scanner.pos()
                        ))));
                    }
                    let _ = self.frames.pop();
                    let path = self.current_path();
                    return Err(WalkError::Failure(
                        WalkFailure::decode(FailureKind::ValueRefused {
                            target: "tuple".to_owned(),
                            detail: format!("expected tuple of length 0, got {actual}"),
                        })
                        .with_path(&path),
                    ));
                };
                Ok(FrameStep::DecodeChild(child_node))
            }

            DecodeFrame::Set {
                elem, need_comma, ..
            } => {
                let elem_node = *elem;
                if *need_comma {
                    if scanner.consume_byte(b',') {
                        return Ok(FrameStep::DecodeChild(elem_node));
                    }
                    if scanner.consume_byte(b']') {
                        let Some(DecodeFrame::Set { frozen, out, .. }) = self.frames.pop() else {
                            unreachable!("top frame was Set");
                        };
                        return self.finish_set(py, frozen, &out);
                    }
                    return Err(scan_to_walk(ScanError::new(format!(
                        "Expecting ',' or ']' at byte {}",
                        scanner.pos()
                    ))));
                }
                if scanner.consume_byte(b']') {
                    let Some(DecodeFrame::Set { frozen, out, .. }) = self.frames.pop() else {
                        unreachable!("top frame was Set");
                    };
                    return self.finish_set(py, frozen, &out);
                }
                *need_comma = true;
                Ok(FrameStep::DecodeChild(elem_node))
            }

            DecodeFrame::Dict {
                key_node,
                val_node,
                key_is_plain_str,
                entry_pos,
                need_comma,
                ..
            } => {
                let k_node = *key_node;
                let v_node = *val_node;
                let plain_str = *key_is_plain_str;
                let pos_idx = *entry_pos;

                if *need_comma {
                    if !scanner.consume_byte(b',') {
                        if scanner.consume_byte(b'}') {
                            let Some(DecodeFrame::Dict { out, .. }) = self.frames.pop() else {
                                unreachable!("top frame was Dict");
                            };
                            return Ok(FrameStep::Finished(out.into_any()));
                        }
                        return Err(scan_to_walk(ScanError::new(format!(
                            "Expecting ',' or '}}' at byte {}",
                            scanner.pos()
                        ))));
                    }
                } else {
                    if scanner.consume_byte(b'}') {
                        let Some(DecodeFrame::Dict { out, .. }) = self.frames.pop() else {
                            unreachable!("top frame was Dict");
                        };
                        return Ok(FrameStep::Finished(out.into_any()));
                    }
                    *need_comma = true;
                }

                scanner.skip_ws();
                let key_pos = scanner.pos();
                let key_cow = scanner.scan_str(&mut self.scratch).map_err(scan_to_walk)?;
                if !scanner.consume_byte(b':') {
                    return Err(scan_to_walk(ScanError::new(format!(
                        "Expecting ':' at byte {}",
                        scanner.pos()
                    ))));
                }
                let key_py: Py<PyAny> = if plain_str {
                    self.texts.text(py, &key_cow).into_any()
                } else {
                    match decode_str_key(py, helpers, &self.helpers, &self.nodes, k_node, &key_cow)
                    {
                        Ok(k) => k,
                        Err(WalkError::Failure(fail)) => {
                            let mut path = self.current_path();
                            // Replace the Dict's Entry(pos) with KeyOfEntry(pos).
                            if let Some(last) = path.last_mut() {
                                *last = PathSeg::KeyOfEntry(pos_idx);
                            }
                            return Err(WalkError::Failure(fail.with_path(&path)));
                        }
                        Err(WalkError::Py(e)) => return Err(WalkError::Py(e)),
                    }
                };
                if let Some(DecodeFrame::Dict {
                    out,
                    pending_key: pk,
                    ..
                }) = self.frames.last_mut()
                {
                    if out.bind(py).contains(&key_py)? {
                        return Err(scan_to_walk(ScanError::new(format!(
                            "JSON object repeats the key at byte {key_pos}"
                        ))));
                    }
                    *pk = Some(key_py);
                }
                Ok(FrameStep::DecodeChild(v_node))
            }

            DecodeFrame::Dataclass { .. } => self.step_dataclass_frame(py, helpers, scanner),
            DecodeFrame::TypedDict { .. } => self.step_typed_dict_frame(py, helpers, scanner),
            DecodeFrame::Pydantic { .. } => self.step_pydantic_frame(py, helpers, scanner),
            DecodeFrame::AnyArray { need_comma, .. } => {
                if *need_comma {
                    if scanner.consume_byte(b',') {
                        return Ok(FrameStep::DecodeChild(usize::MAX));
                    }
                    if scanner.consume_byte(b']') {
                        let Some(DecodeFrame::AnyArray { out, .. }) = self.frames.pop() else {
                            unreachable!("top frame was AnyArray");
                        };
                        return Ok(FrameStep::Finished(out.into_any()));
                    }
                    return Err(scan_to_walk(ScanError::new(format!(
                        "Expecting ',' or ']' at byte {}",
                        scanner.pos()
                    ))));
                }
                if scanner.consume_byte(b']') {
                    let Some(DecodeFrame::AnyArray { out, .. }) = self.frames.pop() else {
                        unreachable!("top frame was AnyArray");
                    };
                    return Ok(FrameStep::Finished(out.into_any()));
                }
                *need_comma = true;
                Ok(FrameStep::DecodeChild(usize::MAX))
            }
            DecodeFrame::AnyObject {
                out,
                pending_key,
                need_comma,
                ..
            } => {
                if *need_comma {
                    if !scanner.consume_byte(b',') {
                        if scanner.consume_byte(b'}') {
                            let Some(DecodeFrame::AnyObject { out, .. }) = self.frames.pop() else {
                                unreachable!("top frame was AnyObject");
                            };
                            return Ok(FrameStep::Finished(out.into_any()));
                        }
                        return Err(scan_to_walk(ScanError::new(format!(
                            "Expecting ',' or '}}' at byte {}",
                            scanner.pos()
                        ))));
                    }
                } else {
                    if scanner.consume_byte(b'}') {
                        let Some(DecodeFrame::AnyObject { out, .. }) = self.frames.pop() else {
                            unreachable!("top frame was AnyObject");
                        };
                        return Ok(FrameStep::Finished(out.into_any()));
                    }
                    *need_comma = true;
                }
                scanner.skip_ws();
                let key_pos = scanner.pos();
                let key_cow = scanner.scan_str(&mut self.scratch).map_err(scan_to_walk)?;
                let py_key = self.texts.text(py, &key_cow);
                if out.bind(py).contains(py_key.bind(py))? {
                    return Err(scan_to_walk(ScanError::new(format!(
                        "JSON object repeats the key at byte {key_pos}"
                    ))));
                }
                if !scanner.consume_byte(b':') {
                    return Err(scan_to_walk(ScanError::new(format!(
                        "Expecting ':' at byte {}",
                        scanner.pos()
                    ))));
                }
                *pending_key = Some(py_key);
                Ok(FrameStep::DecodeChild(usize::MAX))
            }
        }
    }

    fn finish_set(
        &self,
        py: Python<'_>,
        frozen: bool,
        out: &[Py<PyAny>],
    ) -> Result<FrameStep, WalkError> {
        let name = if frozen { "frozenset" } else { "set" };
        let res: PyResult<Py<PyAny>> = if frozen {
            PyFrozenSet::new(py, out.iter().map(|v| v.bind(py))).map(|s| s.into_any().unbind())
        } else {
            PySet::new(py, out.iter().map(|v| v.bind(py))).map(|s| s.into_any().unbind())
        };
        match res {
            Ok(obj) => Ok(FrameStep::Finished(obj)),
            Err(err) if err.is_instance_of::<pyo3::exceptions::PyTypeError>(py) => {
                let path = self.current_path();
                Err(WalkError::Failure(
                    WalkFailure::decode(FailureKind::ValueRefused {
                        target: name.to_owned(),
                        detail: format!("cannot build {name}: {err}"),
                    })
                    .with_path(&path),
                ))
            }
            Err(err) => Err(WalkError::Py(err)),
        }
    }

    fn step_dataclass_frame(
        &mut self,
        py: Python<'_>,
        helpers: &CodecHelpers,
        scanner: &mut JsonScanner<'_>,
    ) -> Result<FrameStep, WalkError> {
        let Some(DecodeFrame::Dataclass {
            node,
            need_comma,
            entry_pos,
            deferred_err,
            ..
        }) = self.frames.last_mut()
        else {
            unreachable!("expected Dataclass frame");
        };
        let (node_id, need_comma, entry_pos, has_deferred) =
            (*node, *need_comma, *entry_pos, deferred_err.is_some());

        let is_end = if need_comma {
            if scanner.consume_byte(b',') {
                false
            } else if scanner.consume_byte(b'}') {
                true
            } else {
                return Err(scan_to_walk(ScanError::new(format!(
                    "Expecting ',' or '}}' at byte {}",
                    scanner.pos()
                ))));
            }
        } else if scanner.consume_byte(b'}') {
            true
        } else {
            if let Some(DecodeFrame::Dataclass { need_comma: nc, .. }) = self.frames.last_mut() {
                *nc = true;
            }
            false
        };

        if is_end {
            let Some(DecodeFrame::Dataclass {
                node,
                slots_from,
                seen_from,
                deferred_err,
                ..
            }) = self.frames.pop()
            else {
                unreachable!("expected Dataclass frame");
            };
            let PlanNode::Dataclass(spec) = &self.nodes[node] else {
                unreachable!("expected Dataclass node");
            };
            // Check missing required fields first (`unknown > missing > literal > field`).
            for (idx, field) in spec.fields.iter().enumerate() {
                if field.required && !self.record_seen[seen_from + idx] {
                    let path = self.current_path();
                    return Err(WalkError::Failure(
                        WalkFailure::decode(FailureKind::MemberMissing {
                            owner: spec.name.clone(),
                            member: field.name.clone(),
                        })
                        .with_path(&path),
                    ));
                }
            }
            if let Some(err) = deferred_err {
                return Err(WalkError::Failure(err));
            }
            // Fill defaults for omitted optional init fields.
            for &fidx in &spec.init_indices {
                if self.record_slots[slots_from + fidx].is_none() {
                    let val = match &spec.fields[fidx].default {
                        DefaultKind::Value(v) => v.clone_ref(py),
                        DefaultKind::Factory(f) => f.bind(py).call0()?.unbind(),
                        DefaultKind::None => {
                            let path = self.current_path();
                            return Err(WalkError::Failure(
                                WalkFailure::decode(FailureKind::MemberMissing {
                                    owner: spec.name.clone(),
                                    member: spec.fields[fidx].name.clone(),
                                })
                                .with_path(&path),
                            ));
                        }
                    };
                    self.record_slots[slots_from + fidx] = Some(val);
                }
            }
            let slots = &self.record_slots[slots_from..];
            let obj = construct_dataclass(py, helpers, spec, slots).map_err(|e| match e {
                WalkError::Failure(f) => {
                    let path = self.current_path();
                    WalkError::Failure(f.with_path(&path))
                }
                WalkError::Py(e) => WalkError::Py(e),
            })?;
            self.record_slots.truncate(slots_from);
            self.record_seen.truncate(seen_from);
            return Ok(FrameStep::Finished(obj));
        }

        // Read next key in JSON object.
        scanner.skip_ws();
        let key_pos = scanner.pos();
        let key_cow = scanner.scan_str(&mut self.scratch).map_err(scan_to_walk)?;
        if !scanner.consume_byte(b':') {
            return Err(scan_to_walk(ScanError::new(format!(
                "Expecting ':' at byte {}",
                scanner.pos()
            ))));
        }

        let PlanNode::Dataclass(spec) = &self.nodes[node_id] else {
            unreachable!("expected Dataclass node");
        };
        let Some(field_idx) = spec.lookup_field(&key_cow) else {
            // Unknown member: highest priority in `_RecordMarks.misfit`!
            let _ = self.frames.pop();
            let mut path = self.current_path();
            path.push(PathSeg::Entry(entry_pos));
            return Err(WalkError::Failure(
                WalkFailure::decode(FailureKind::MemberNotInType).with_path(&path),
            ));
        };

        let field = &spec.fields[field_idx];
        let field_node = field.node;
        let field_init = field.init;
        let is_literal_field = spec.literal_fields.iter().any(|&(idx, _)| idx == field_idx);

        if let Some(DecodeFrame::Dataclass {
            seen_from,
            current,
            entry_pos: ep,
            ..
        }) = self.frames.last_mut()
        {
            let seen = &mut self.record_seen[*seen_from + field_idx];
            if *seen {
                return Err(scan_to_walk(ScanError::new(format!(
                    "JSON object repeats the key at byte {key_pos}"
                ))));
            }
            *seen = true;
            *ep += 1;
            *current = CurrentMember::At(field_idx);
        }

        if has_deferred {
            // Already hit an earlier field error; just skip value (still check literal marks!).
            if is_literal_field {
                let start = scanner.pos();
                let range = scanner
                    .skip_value(MAX_STORED_JSON_DEPTH)
                    .map_err(scan_to_walk)?;
                let mut lit_scan =
                    JsonScanner::from_utf8_at(scanner.bytes(), start, scanner.max_int_digits());
                if let Err(WalkError::Failure(f)) =
                    self.decode_next_value_sync(py, helpers, &mut lit_scan, field_node)
                {
                    let mut path = self.current_path();
                    let _ = path.pop(); // literal error has NO `.under(key)` in `_RecordMarks.other_literal`!
                    if let Some(DecodeFrame::Dataclass { deferred_err, .. }) =
                        self.frames.last_mut()
                    {
                        *deferred_err = Some(f.with_path(&path));
                    }
                }
                scanner.set_pos(range.end);
                return self.step_dataclass_frame(py, helpers, scanner);
            }
            let _ = scanner
                .skip_value(MAX_STORED_JSON_DEPTH)
                .map_err(scan_to_walk)?;
            return self.step_dataclass_frame(py, helpers, scanner);
        }

        if !field_init {
            // Known `init=False` field: still allowed in JSON object, ignored by constructor.
            let _ = scanner
                .skip_value(MAX_STORED_JSON_DEPTH)
                .map_err(scan_to_walk)?;
            return self.step_dataclass_frame(py, helpers, scanner);
        }

        // Fast inline path for scalar fields! Avoids pushing/popping frames and
        // preserves exact `unknown > missing > literal > field` error priority!
        if let Some(res) = self.try_decode_inline(py, helpers, scanner, field_node) {
            match res {
                Ok(val) => {
                    if let Some(DecodeFrame::Dataclass { slots_from, .. }) = self.frames.last() {
                        self.record_slots[*slots_from + field_idx] = Some(val);
                    }
                    // Continue directly to the next field in the same dataclass!
                    return self.step_dataclass_frame(py, helpers, scanner);
                }
                Err(WalkError::Failure(fail)) => {
                    // Defer error until `}` so any later unknown key or missing required field wins!
                    let mut path = self.current_path();
                    if is_literal_field {
                        // `_RecordMarks.other_literal` does NOT wrap with `.under(key)`!
                        let _ = path.pop();
                    }
                    let full = fail.with_path(&path);
                    // Skip the rejected value so we can scan remaining keys.
                    let _ = scanner
                        .skip_value(MAX_STORED_JSON_DEPTH)
                        .map_err(scan_to_walk)?;
                    return Ok(FrameStep::ChildDeferredError(full));
                }
                Err(WalkError::Py(e)) => return Err(WalkError::Py(e)),
            }
        }

        Ok(FrameStep::DecodeChild(field_node))
    }

    fn step_typed_dict_frame(
        &mut self,
        py: Python<'_>,
        helpers: &CodecHelpers,
        scanner: &mut JsonScanner<'_>,
    ) -> Result<FrameStep, WalkError> {
        let Some(DecodeFrame::TypedDict {
            node,
            need_comma,
            entry_pos,
            deferred_err,
            ..
        }) = self.frames.last_mut()
        else {
            unreachable!("expected TypedDict frame");
        };
        let (node_id, need_comma, entry_pos, has_deferred) =
            (*node, *need_comma, *entry_pos, deferred_err.is_some());

        let is_end = if need_comma {
            if scanner.consume_byte(b',') {
                false
            } else if scanner.consume_byte(b'}') {
                true
            } else {
                return Err(scan_to_walk(ScanError::new(format!(
                    "Expecting ',' or '}}' at byte {}",
                    scanner.pos()
                ))));
            }
        } else if scanner.consume_byte(b'}') {
            true
        } else {
            if let Some(DecodeFrame::TypedDict { need_comma: nc, .. }) = self.frames.last_mut() {
                *nc = true;
            }
            false
        };

        if is_end {
            let Some(DecodeFrame::TypedDict {
                node,
                out,
                seen_from,
                deferred_err,
                ..
            }) = self.frames.pop()
            else {
                unreachable!("expected TypedDict frame");
            };
            let PlanNode::TypedDict(spec) = &self.nodes[node] else {
                unreachable!("expected TypedDict node");
            };
            for (idx, field) in spec.fields.iter().enumerate() {
                if field.required && !self.record_seen[seen_from + idx] {
                    let path = self.current_path();
                    return Err(WalkError::Failure(
                        WalkFailure::decode(FailureKind::MemberMissing {
                            owner: spec.name.clone(),
                            member: field.name.clone(),
                        })
                        .with_path(&path),
                    ));
                }
            }
            if let Some(err) = deferred_err {
                return Err(WalkError::Failure(err));
            }
            self.record_seen.truncate(seen_from);
            return Ok(FrameStep::Finished(out.into_any()));
        }

        scanner.skip_ws();
        let key_pos = scanner.pos();
        let key_cow = scanner.scan_str(&mut self.scratch).map_err(scan_to_walk)?;
        if !scanner.consume_byte(b':') {
            return Err(scan_to_walk(ScanError::new(format!(
                "Expecting ':' at byte {}",
                scanner.pos()
            ))));
        }

        let PlanNode::TypedDict(spec) = &self.nodes[node_id] else {
            unreachable!("expected TypedDict node");
        };
        let Some(field_idx) = spec.lookup_field(&key_cow) else {
            let _ = self.frames.pop();
            let mut path = self.current_path();
            path.push(PathSeg::Entry(entry_pos));
            return Err(WalkError::Failure(
                WalkFailure::decode(FailureKind::MemberNotInType).with_path(&path),
            ));
        };

        let field = &spec.fields[field_idx];
        let field_node = field.node;
        let is_literal_field = spec.literal_fields.iter().any(|&(idx, _)| idx == field_idx);

        if let Some(DecodeFrame::TypedDict {
            seen_from,
            current,
            entry_pos: ep,
            ..
        }) = self.frames.last_mut()
        {
            let seen = &mut self.record_seen[*seen_from + field_idx];
            if *seen {
                return Err(scan_to_walk(ScanError::new(format!(
                    "JSON object repeats the key at byte {key_pos}"
                ))));
            }
            *seen = true;
            *ep += 1;
            *current = CurrentMember::At(field_idx);
        }

        if has_deferred {
            let _ = scanner
                .skip_value(MAX_STORED_JSON_DEPTH)
                .map_err(scan_to_walk)?;
            return self.step_typed_dict_frame(py, helpers, scanner);
        }

        if let Some(res) = self.try_decode_inline(py, helpers, scanner, field_node) {
            match res {
                Ok(val) => {
                    // The current member is this field, so its value goes the way of a child value.
                    self.deliver_value(py, val)?;
                    return self.step_typed_dict_frame(py, helpers, scanner);
                }
                Err(WalkError::Failure(fail)) => {
                    let mut path = self.current_path();
                    if is_literal_field {
                        let _ = path.pop();
                    }
                    let full = fail.with_path(&path);
                    let _ = scanner
                        .skip_value(MAX_STORED_JSON_DEPTH)
                        .map_err(scan_to_walk)?;
                    return Ok(FrameStep::ChildDeferredError(full));
                }
                Err(WalkError::Py(e)) => return Err(WalkError::Py(e)),
            }
        }

        Ok(FrameStep::DecodeChild(field_node))
    }

    fn step_pydantic_frame(
        &mut self,
        py: Python<'_>,
        helpers: &CodecHelpers,
        scanner: &mut JsonScanner<'_>,
    ) -> Result<FrameStep, WalkError> {
        let Some(DecodeFrame::Pydantic {
            node,
            need_comma,
            entry_pos,
            deferred_err,
            ..
        }) = self.frames.last_mut()
        else {
            unreachable!("expected Pydantic frame");
        };
        let (node_id, need_comma, entry_pos, has_deferred) =
            (*node, *need_comma, *entry_pos, deferred_err.is_some());

        let is_end = if need_comma {
            if scanner.consume_byte(b',') {
                false
            } else if scanner.consume_byte(b'}') {
                true
            } else {
                return Err(scan_to_walk(ScanError::new(format!(
                    "Expecting ',' or '}}' at byte {}",
                    scanner.pos()
                ))));
            }
        } else if scanner.consume_byte(b'}') {
            true
        } else {
            if let Some(DecodeFrame::Pydantic { need_comma: nc, .. }) = self.frames.last_mut() {
                *nc = true;
            }
            false
        };

        if is_end {
            let Some(DecodeFrame::Pydantic {
                node,
                out,
                seen_from,
                deferred_err,
                ..
            }) = self.frames.pop()
            else {
                unreachable!("expected Pydantic frame");
            };
            if let Some(err) = deferred_err {
                return Err(WalkError::Failure(err));
            }
            self.record_seen.truncate(seen_from);
            let PlanNode::PydanticModel(spec) = &self.nodes[node] else {
                unreachable!("expected PydanticModel node");
            };
            let out_bound = out.bind(py);
            let taken: Bound<'_, PyAny> = if spec.is_root_model {
                match out_bound.get_item("root")? {
                    Some(v) => v,
                    None => out_bound.clone().into_any(),
                }
            } else {
                out_bound.clone().into_any()
            };
            let validated =
                validate_pydantic_model(py, helpers, spec, &taken).map_err(|e| match e {
                    WalkError::Failure(f) => {
                        let path = self.current_path();
                        WalkError::Failure(f.with_path(&path))
                    }
                    WalkError::Py(e) => WalkError::Py(e),
                })?;
            return Ok(FrameStep::Finished(validated));
        }

        scanner.skip_ws();
        let key_pos = scanner.pos();
        let key_cow = scanner.scan_str(&mut self.scratch).map_err(scan_to_walk)?;
        if !scanner.consume_byte(b':') {
            return Err(scan_to_walk(ScanError::new(format!(
                "Expecting ':' at byte {}",
                scanner.pos()
            ))));
        }

        let PlanNode::PydanticModel(spec) = &self.nodes[node_id] else {
            unreachable!("expected PydanticModel node");
        };
        let Some(field_idx) = spec.lookup_field(&key_cow) else {
            let _ = self.frames.pop();
            let mut path = self.current_path();
            path.push(PathSeg::Entry(entry_pos));
            return Err(WalkError::Failure(
                WalkFailure::decode(FailureKind::MemberNotInType).with_path(&path),
            ));
        };

        let field = &spec.fields[field_idx];
        let field_node = field.node;
        let is_literal_field = spec.literal_fields.iter().any(|&(idx, _)| idx == field_idx);

        if let Some(DecodeFrame::Pydantic {
            seen_from,
            current,
            entry_pos: ep,
            ..
        }) = self.frames.last_mut()
        {
            let seen = &mut self.record_seen[*seen_from + field_idx];
            if *seen {
                return Err(scan_to_walk(ScanError::new(format!(
                    "JSON object repeats the key at byte {key_pos}"
                ))));
            }
            *seen = true;
            *ep += 1;
            *current = CurrentMember::At(field_idx);
        }

        if has_deferred {
            let _ = scanner
                .skip_value(MAX_STORED_JSON_DEPTH)
                .map_err(scan_to_walk)?;
            return self.step_pydantic_frame(py, helpers, scanner);
        }

        if let Some(res) = self.try_decode_inline(py, helpers, scanner, field_node) {
            match res {
                Ok(val) => {
                    // The current member is this field, so its value goes the way of a child value.
                    self.deliver_value(py, val)?;
                    return self.step_pydantic_frame(py, helpers, scanner);
                }
                Err(WalkError::Failure(fail)) => {
                    let mut path = self.current_path();
                    if is_literal_field {
                        let _ = path.pop();
                    }
                    let full = fail.with_path(&path);
                    let _ = scanner
                        .skip_value(MAX_STORED_JSON_DEPTH)
                        .map_err(scan_to_walk)?;
                    return Ok(FrameStep::ChildDeferredError(full));
                }
                Err(WalkError::Py(e)) => return Err(WalkError::Py(e)),
            }
        }

        Ok(FrameStep::DecodeChild(field_node))
    }

    /// Fast inline decode for scalar / non-container nodes. Returns `None` if
    /// the node is a container/record that needs a frame push or compound walk.
    /// On a type refusal, rewinds `scanner` back to `start` so the caller can
    /// skip the rejected value cleanly.
    #[inline]
    fn try_decode_inline(
        &mut self,
        py: Python<'_>,
        helpers: &CodecHelpers,
        scanner: &mut JsonScanner<'_>,
        node_id: NodeId,
    ) -> Option<Result<Py<PyAny>, WalkError>> {
        if node_id == usize::MAX {
            return None;
        }
        let start = scanner.pos();
        let res = match &self.nodes[node_id] {
            PlanNode::None => decode_none(py, scanner),
            PlanNode::Bool => decode_bool(py, scanner),
            PlanNode::Int => decode_int(py, scanner),
            PlanNode::Float => decode_float(py, scanner),
            PlanNode::Str => decode_str(py, scanner, &mut self.scratch, &mut self.texts),
            PlanNode::Bytes => decode_bytes_node(py, scanner, &mut self.scratch),
            PlanNode::Uuid => decode_uuid(py, helpers, scanner, &mut self.scratch),
            PlanNode::DateTime => decode_datetime(py, helpers, scanner, &mut self.scratch),
            PlanNode::Date => decode_date(py, helpers, scanner, &mut self.scratch),
            PlanNode::Time => decode_time(py, helpers, scanner, &mut self.scratch),
            PlanNode::TimeDelta => decode_timedelta(py, helpers, scanner),
            PlanNode::Decimal => decode_decimal(py, helpers, scanner, &mut self.scratch),
            PlanNode::OpaqueId(kind) => {
                decode_opaque_id(py, helpers, *kind, scanner, &mut self.scratch)
            }
            PlanNode::Literal(spec) => {
                decode_literal(py, helpers, spec, scanner, &mut self.scratch)
            }
            PlanNode::Enum(spec) => decode_enum(py, helpers, spec, scanner, &mut self.scratch),
            PlanNode::Optional { inner } => {
                if scanner.peek_byte() == Some(b'n') {
                    match scanner.scan_null() {
                        Ok(()) => Ok(py.None()),
                        Err(e) => Err(scan_to_walk(e)),
                    }
                } else {
                    return self.try_decode_inline(py, helpers, scanner, *inner);
                }
            }
            _ => return None,
        };
        if let Err(WalkError::Failure(_)) = &res {
            scanner.set_pos(start);
        }
        Some(res)
    }

    fn decode_next_value_sync(
        &mut self,
        py: Python<'_>,
        helpers: &CodecHelpers,
        scanner: &mut JsonScanner<'_>,
        node_id: NodeId,
    ) -> Result<Py<PyAny>, WalkError> {
        if let Some(res) = self.try_decode_inline(py, helpers, scanner, node_id) {
            return res;
        }
        let range = scanner
            .skip_value(MAX_STORED_JSON_DEPTH)
            .map_err(scan_to_walk)?;
        let mut ctx = SliceDecodeCtx {
            helpers,
            nodes: &self.nodes,
            helpers_py: &self.helpers,
            error_map: self.error_map.as_ref(),
            max_int_digits: self.max_int_digits,
            texts: &mut self.texts,
        };
        ctx.decode_slice(py, node_id, &scanner.bytes()[range])
    }

    fn decode_next_value(
        &mut self,
        py: Python<'_>,
        helpers: &CodecHelpers,
        scanner: &mut JsonScanner<'_>,
        node_id: NodeId,
    ) -> Result<NextStep, WalkError> {
        // `usize::MAX` sentinel means untyped JSON (`Any`).
        if node_id == usize::MAX || matches!(self.nodes[node_id], PlanNode::Any) {
            return self.decode_any_value(py, scanner);
        }

        // Fast path for scalars & Optional<scalar> without touching frame stack!
        if let Some(res) = self.try_decode_inline(py, helpers, scanner, node_id) {
            return match res {
                Ok(v) => Ok(NextStep::Value(v)),
                Err(WalkError::Failure(f)) => {
                    let path = self.current_path();
                    Err(WalkError::Failure(f.with_path(&path)))
                }
                Err(WalkError::Py(e)) => Err(WalkError::Py(e)),
            };
        }

        let node_ref = &self.nodes[node_id];
        match node_ref {
            PlanNode::Never => {
                // Matches `codec._read_never` -> raises `PerennialDefect`.
                let exc = py
                    .import("perennial._reasons")?
                    .getattr("PerennialDefect")?
                    .call1((
                        "codec.decode",
                        "cannot decode a value into Never (unreachable type)",
                    ))?;
                Err(WalkError::Py(PyErr::from_value(exc)))
            }
            PlanNode::EncodedValue => {
                let range = scanner
                    .skip_value(MAX_STORED_JSON_DEPTH)
                    .map_err(scan_to_walk)?;
                let slice = &scanner.bytes()[range];
                let text = std::str::from_utf8(slice).map_err(|e| {
                    scan_to_walk(ScanError::new(format!(
                        "invalid UTF-8 at {}",
                        e.valid_up_to()
                    )))
                })?;
                let ev = helpers
                    .py_encoded_value
                    .bind(py)
                    .call1((text, slice.len()))?
                    .unbind();
                Ok(NextStep::Value(ev))
            }
            PlanNode::TaskRunRef => {
                let range = scanner
                    .skip_value(MAX_STORED_JSON_DEPTH)
                    .map_err(scan_to_walk)?;
                let v =
                    decode_task_run_ref(py, helpers, &scanner.bytes()[range], self.max_int_digits)
                        .map_err(|e| attach_path(self, e))?;
                Ok(NextStep::Value(v))
            }
            PlanNode::DurableRunRef => {
                let range = scanner
                    .skip_value(MAX_STORED_JSON_DEPTH)
                    .map_err(scan_to_walk)?;
                let v = decode_workflow_run_ref(
                    py,
                    helpers,
                    true,
                    &scanner.bytes()[range],
                    self.max_int_digits,
                )
                .map_err(|e| attach_path(self, e))?;
                Ok(NextStep::Value(v))
            }
            PlanNode::GraphRunRef => {
                let range = scanner
                    .skip_value(MAX_STORED_JSON_DEPTH)
                    .map_err(scan_to_walk)?;
                let v = decode_workflow_run_ref(
                    py,
                    helpers,
                    false,
                    &scanner.bytes()[range],
                    self.max_int_digits,
                )
                .map_err(|e| attach_path(self, e))?;
                Ok(NextStep::Value(v))
            }
            PlanNode::List { elem } => {
                let elem = *elem;
                let kind = scanner.peek_kind().map_err(scan_to_walk)?;
                if kind != JsonKind::Array {
                    let found = peek_found_name(scanner)?;
                    return Err(WalkError::Failure(
                        WalkFailure::decode(FailureKind::WrongJsonKind {
                            expected: "list".to_owned(),
                            found: found.to_owned(),
                        })
                        .with_path(&self.current_path()),
                    ));
                }
                self.check_depth()?;
                scanner.set_pos(scanner.pos() + 1);
                let out = PyList::empty(py).unbind();
                self.frames.push(DecodeFrame::List {
                    elem,
                    out,
                    index: 0,
                    need_comma: false,
                });
                Ok(NextStep::Pushed)
            }
            PlanNode::Set { elem, frozen } => {
                let (elem, frozen) = (*elem, *frozen);
                let kind = scanner.peek_kind().map_err(scan_to_walk)?;
                if kind != JsonKind::Array {
                    let found = peek_found_name(scanner)?;
                    let expected = if frozen {
                        "list for frozenset"
                    } else {
                        "list for set"
                    };
                    return Err(WalkError::Failure(
                        WalkFailure::decode(FailureKind::WrongJsonKind {
                            expected: expected.to_owned(),
                            found: found.to_owned(),
                        })
                        .with_path(&self.current_path()),
                    ));
                }
                self.check_depth()?;
                scanner.set_pos(scanner.pos() + 1);
                self.frames.push(DecodeFrame::Set {
                    elem,
                    frozen,
                    out: Vec::new(),
                    index: 0,
                    need_comma: false,
                });
                Ok(NextStep::Pushed)
            }
            PlanNode::TupleFixed { .. } => {
                let kind = scanner.peek_kind().map_err(scan_to_walk)?;
                if kind != JsonKind::Array {
                    let found = peek_found_name(scanner)?;
                    return Err(WalkError::Failure(
                        WalkFailure::decode(FailureKind::WrongJsonKind {
                            expected: "list for tuple".to_owned(),
                            found: found.to_owned(),
                        })
                        .with_path(&self.current_path()),
                    ));
                }
                self.check_depth()?;
                scanner.set_pos(scanner.pos() + 1);
                self.frames.push(DecodeFrame::TupleFixed {
                    node: node_id,
                    out: Vec::new(),
                    index: 0,
                    need_comma: false,
                });
                Ok(NextStep::Pushed)
            }
            PlanNode::TupleVariadic { elem } => {
                let elem = *elem;
                let kind = scanner.peek_kind().map_err(scan_to_walk)?;
                if kind != JsonKind::Array {
                    let found = peek_found_name(scanner)?;
                    return Err(WalkError::Failure(
                        WalkFailure::decode(FailureKind::WrongJsonKind {
                            expected: "list for tuple".to_owned(),
                            found: found.to_owned(),
                        })
                        .with_path(&self.current_path()),
                    ));
                }
                self.check_depth()?;
                scanner.set_pos(scanner.pos() + 1);
                self.frames.push(DecodeFrame::TupleVariadic {
                    elem,
                    out: Vec::new(),
                    index: 0,
                    need_comma: false,
                });
                Ok(NextStep::Pushed)
            }
            PlanNode::Dict {
                key,
                val,
                key_is_plain_str,
            } => {
                let (key, val, key_is_plain_str) = (*key, *val, *key_is_plain_str);
                let kind = scanner.peek_kind().map_err(scan_to_walk)?;
                if kind != JsonKind::Object {
                    let found = peek_found_name(scanner)?;
                    return Err(WalkError::Failure(
                        WalkFailure::decode(FailureKind::WrongJsonKind {
                            expected: "dict".to_owned(),
                            found: found.to_owned(),
                        })
                        .with_path(&self.current_path()),
                    ));
                }
                self.check_depth()?;
                scanner.set_pos(scanner.pos() + 1);
                self.frames.push(DecodeFrame::Dict {
                    key_node: key,
                    val_node: val,
                    key_is_plain_str,
                    out: PyDict::new(py).unbind(),
                    entry_pos: 0,
                    pending_key: None,
                    need_comma: false,
                });
                Ok(NextStep::Pushed)
            }
            PlanNode::Dataclass(spec) => {
                let kind = scanner.peek_kind().map_err(scan_to_walk)?;
                if kind != JsonKind::Object {
                    let found = peek_found_name(scanner)?;
                    return Err(WalkError::Failure(
                        WalkFailure::decode(FailureKind::WrongJsonKind {
                            expected: format!("object for {}", spec.name),
                            found: found.to_owned(),
                        })
                        .with_path(&self.current_path()),
                    ));
                }
                self.check_depth()?;
                scanner.set_pos(scanner.pos() + 1);
                let n = spec.fields.len();
                let slots_from = self.record_slots.len();
                self.record_slots.resize_with(slots_from + n, || None);
                let seen_from = self.record_seen.len();
                self.record_seen.resize(seen_from + n, false);
                self.frames.push(DecodeFrame::Dataclass {
                    node: node_id,
                    slots_from,
                    seen_from,
                    current: CurrentMember::NoneYet,
                    entry_pos: 0,
                    need_comma: false,
                    deferred_err: None,
                });
                Ok(NextStep::Pushed)
            }
            PlanNode::TypedDict(spec) => {
                let kind = scanner.peek_kind().map_err(scan_to_walk)?;
                if kind != JsonKind::Object {
                    let found = peek_found_name(scanner)?;
                    return Err(WalkError::Failure(
                        WalkFailure::decode(FailureKind::WrongJsonKind {
                            expected: format!("dict for {}", spec.name),
                            found: found.to_owned(),
                        })
                        .with_path(&self.current_path()),
                    ));
                }
                self.check_depth()?;
                scanner.set_pos(scanner.pos() + 1);
                let seen_from = self.record_seen.len();
                self.record_seen
                    .resize(seen_from + spec.fields.len(), false);
                self.frames.push(DecodeFrame::TypedDict {
                    node: node_id,
                    out: PyDict::new(py).unbind(),
                    seen_from,
                    current: CurrentMember::NoneYet,
                    entry_pos: 0,
                    need_comma: false,
                    deferred_err: None,
                });
                Ok(NextStep::Pushed)
            }
            PlanNode::PydanticModel(spec) => {
                let kind = scanner.peek_kind().map_err(scan_to_walk)?;
                // Non-object value or complex aliased model: parse JSON value and
                // validate via `cls.model_validate` or `py_aliased_reader`.
                if kind != JsonKind::Object || spec.has_aliases {
                    let range = scanner
                        .skip_value(MAX_STORED_JSON_DEPTH)
                        .map_err(scan_to_walk)?;
                    let raw_py =
                        parse_slice_to_py(py, &scanner.bytes()[range], self.max_int_digits)?;
                    if let Some(reader) = &spec.py_aliased_reader {
                        let v = call_py_reader(py, reader, &raw_py, self.error_map.as_ref())
                            .map_err(|e| attach_path(self, e))?;
                        return Ok(NextStep::Value(v));
                    }
                    let v = validate_pydantic_model(py, helpers, spec, raw_py.bind(py))
                        .map_err(|e| attach_path(self, e))?;
                    return Ok(NextStep::Value(v));
                }
                self.check_depth()?;
                scanner.set_pos(scanner.pos() + 1);
                let seen_from = self.record_seen.len();
                self.record_seen
                    .resize(seen_from + spec.fields.len(), false);
                self.frames.push(DecodeFrame::Pydantic {
                    node: node_id,
                    out: PyDict::new(py).unbind(),
                    seen_from,
                    current: CurrentMember::NoneYet,
                    entry_pos: 0,
                    need_comma: false,
                    deferred_err: None,
                });
                Ok(NextStep::Pushed)
            }
            PlanNode::Optional { inner } => {
                let inner = *inner;
                if scanner.peek_byte() == Some(b'n') {
                    scanner.scan_null().map_err(scan_to_walk)?;
                    return Ok(NextStep::Value(py.None()));
                }
                self.decode_next_value(py, helpers, scanner, inner)
            }
            PlanNode::Union(spec) => {
                let range = scanner
                    .skip_value(MAX_STORED_JSON_DEPTH)
                    .map_err(scan_to_walk)?;
                let slice = &scanner.bytes()[range];
                let mut ctx = SliceDecodeCtx {
                    helpers,
                    nodes: &self.nodes,
                    helpers_py: &self.helpers,
                    error_map: self.error_map.as_ref(),
                    max_int_digits: self.max_int_digits,
                    texts: &mut self.texts,
                };
                let v = decode_union_slice(py, &mut ctx, spec, slice)
                    .map_err(|e| attach_path(self, e))?;
                Ok(NextStep::Value(v))
            }
            PlanNode::Completed { inner } => {
                let inner = *inner;
                let range = scanner
                    .skip_value(MAX_STORED_JSON_DEPTH)
                    .map_err(scan_to_walk)?;
                let slice = &scanner.bytes()[range];
                let mut ctx = SliceDecodeCtx {
                    helpers,
                    nodes: &self.nodes,
                    helpers_py: &self.helpers,
                    error_map: self.error_map.as_ref(),
                    max_int_digits: self.max_int_digits,
                    texts: &mut self.texts,
                };
                let v = decode_completed_slice(py, &mut ctx, inner, slice)
                    .map_err(|e| attach_path(self, e))?;
                Ok(NextStep::Value(v))
            }
            PlanNode::PyDelegate { reader } => {
                let range = scanner
                    .skip_value(MAX_STORED_JSON_DEPTH)
                    .map_err(scan_to_walk)?;
                let raw_py = parse_slice_to_py(py, &scanner.bytes()[range], self.max_int_digits)?;
                let v = call_py_reader(py, reader, &raw_py, self.error_map.as_ref())
                    .map_err(|e| attach_path(self, e))?;
                Ok(NextStep::Value(v))
            }
            // All scalar variants were handled by `try_decode_inline` above.
            PlanNode::Any
            | PlanNode::None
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
            | PlanNode::Enum(_) => unreachable!("scalar node handled in try_decode_inline"),
        }
    }

    fn decode_any_value(
        &mut self,
        py: Python<'_>,
        scanner: &mut JsonScanner<'_>,
    ) -> Result<NextStep, WalkError> {
        match scanner.peek_kind().map_err(scan_to_walk)? {
            JsonKind::Null => {
                scanner.scan_null().map_err(scan_to_walk)?;
                Ok(NextStep::Value(py.None()))
            }
            JsonKind::Bool => {
                let b = scanner.scan_bool().map_err(scan_to_walk)?;
                Ok(NextStep::Value(
                    PyBool::new(py, b).to_owned().into_any().unbind(),
                ))
            }
            JsonKind::Number => {
                let tok = scanner.scan_number().map_err(scan_to_walk)?;
                Ok(NextStep::Value(num_token_to_py(py, tok)?))
            }
            JsonKind::String => {
                let s = scanner.scan_str(&mut self.scratch).map_err(scan_to_walk)?;
                Ok(NextStep::Value(self.texts.text(py, &s).into_any()))
            }
            JsonKind::Array => {
                self.check_depth()?;
                scanner.set_pos(scanner.pos() + 1);
                self.frames.push(DecodeFrame::AnyArray {
                    out: PyList::empty(py).unbind(),
                    need_comma: false,
                });
                Ok(NextStep::Pushed)
            }
            JsonKind::Object => {
                self.check_depth()?;
                scanner.set_pos(scanner.pos() + 1);
                self.frames.push(DecodeFrame::AnyObject {
                    out: PyDict::new(py).unbind(),
                    pending_key: None,
                    need_comma: false,
                });
                Ok(NextStep::Pushed)
            }
        }
    }

    #[inline]
    fn check_depth(&self) -> Result<(), WalkError> {
        if self.frames.len() >= MAX_STORED_JSON_DEPTH {
            return Err(WalkError::Failure(WalkFailure::decode(
                FailureKind::BytesNotJson {
                    detail: format!("JSON nesting depth exceeds {MAX_STORED_JSON_DEPTH}"),
                },
            )));
        }
        Ok(())
    }
}

enum NextStep {
    Value(Py<PyAny>),
    Pushed,
}

enum FrameStep {
    DecodeChild(NodeId),
    Finished(Py<PyAny>),
    ChildDeferredError(WalkFailure),
}

fn attach_path(state: &DecodeState, err: WalkError) -> WalkError {
    match err {
        WalkError::Failure(f) => WalkError::Failure(f.with_path(&state.current_path())),
        WalkError::Py(e) => WalkError::Py(e),
    }
}

#[inline]
fn scan_to_walk(err: ScanError) -> WalkError {
    WalkError::Failure(WalkFailure::decode(FailureKind::BytesNotJson {
        detail: err.detail,
    }))
}

fn attach_hook_stored_text(
    py: Python<'_>,
    helpers: &CodecHelpers,
    val: &Py<PyAny>,
    raw: &Py<PyBytes>,
) -> PyResult<()> {
    let bound = val.bind(py);
    if bound.is_instance(helpers.py_run_end_hook_input.bind(py))?
        || bound.is_instance(helpers.py_step_end_hook_input.bind(py))?
    {
        bound.setattr(helpers.attr_stored_text.bind(py), raw.bind(py))?;
    }
    Ok(())
}

/// Peek the Python type name (`NoneType`, `bool`, `int`, `float`, `str`, `list`, `dict`)
/// of the next JSON value without advancing `scanner`.
fn peek_found_name(scanner: &mut JsonScanner<'_>) -> Result<&'static str, WalkError> {
    let saved = scanner.pos();
    let kind = scanner.peek_kind().map_err(scan_to_walk)?;
    if kind != JsonKind::Number {
        return Ok(kind.py_found_name(false));
    }
    let tok = scanner.scan_number().map_err(scan_to_walk)?;
    scanner.set_pos(saved);
    Ok(tok.py_found_name())
}

#[inline]
fn num_token_to_py(py: Python<'_>, tok: NumToken<'_>) -> PyResult<Py<PyAny>> {
    match tok {
        NumToken::I64(v) => Ok(v.into_pyobject(py)?.into_any().unbind()),
        NumToken::U64(v) => Ok(v.into_pyobject(py)?.into_any().unbind()),
        NumToken::BigInt(s) => {
            let py_int = py.get_type::<PyInt>().call1((s,))?;
            Ok(py_int.into_any().unbind())
        }
        NumToken::Float(f) => Ok(PyFloat::new(py, f).into_any().unbind()),
    }
}

/// Parse a validated UTF-8 JSON slice directly into Python JSON primitives
/// (used for `parse_json_bytes`, `PyDelegate`, aliased Pydantic models, and
/// `NodeOutcome` unions).
pub(super) fn parse_slice_to_py(
    py: Python<'_>,
    slice: &[u8],
    max_int_digits: usize,
) -> Result<Py<PyAny>, WalkError> {
    let mut scanner = JsonScanner::from_utf8_bytes(slice, max_int_digits);
    let mut frames: Vec<DecodeFrame> = Vec::new();
    let mut scratch: Vec<u8> = Vec::new();

    let next_val = |scanner: &mut JsonScanner<'_>,
                    frames: &mut Vec<DecodeFrame>,
                    scratch: &mut Vec<u8>|
     -> Result<NextStep, WalkError> {
        match scanner.peek_kind().map_err(scan_to_walk)? {
            JsonKind::Null => {
                scanner.scan_null().map_err(scan_to_walk)?;
                Ok(NextStep::Value(py.None()))
            }
            JsonKind::Bool => {
                let b = scanner.scan_bool().map_err(scan_to_walk)?;
                Ok(NextStep::Value(
                    PyBool::new(py, b).to_owned().into_any().unbind(),
                ))
            }
            JsonKind::Number => {
                let tok = scanner.scan_number().map_err(scan_to_walk)?;
                Ok(NextStep::Value(num_token_to_py(py, tok)?))
            }
            JsonKind::String => {
                let s = scanner.scan_str(scratch).map_err(scan_to_walk)?;
                Ok(NextStep::Value(PyString::new(py, &s).into_any().unbind()))
            }
            JsonKind::Array => {
                if frames.len() >= MAX_STORED_JSON_DEPTH {
                    return Err(WalkError::Failure(WalkFailure::decode(
                        FailureKind::BytesNotJson {
                            detail: format!("JSON nesting depth exceeds {MAX_STORED_JSON_DEPTH}"),
                        },
                    )));
                }
                scanner.set_pos(scanner.pos() + 1);
                frames.push(DecodeFrame::AnyArray {
                    out: PyList::empty(py).unbind(),
                    need_comma: false,
                });
                Ok(NextStep::Pushed)
            }
            JsonKind::Object => {
                if frames.len() >= MAX_STORED_JSON_DEPTH {
                    return Err(WalkError::Failure(WalkFailure::decode(
                        FailureKind::BytesNotJson {
                            detail: format!("JSON nesting depth exceeds {MAX_STORED_JSON_DEPTH}"),
                        },
                    )));
                }
                scanner.set_pos(scanner.pos() + 1);
                frames.push(DecodeFrame::AnyObject {
                    out: PyDict::new(py).unbind(),
                    pending_key: None,
                    need_comma: false,
                });
                Ok(NextStep::Pushed)
            }
        }
    };

    let mut ready = match next_val(&mut scanner, &mut frames, &mut scratch)? {
        NextStep::Value(v) => Some(v),
        NextStep::Pushed => None,
    };

    loop {
        if let Some(val) = ready.take() {
            match frames.last_mut() {
                None => {
                    scanner.expect_eof().map_err(scan_to_walk)?;
                    return Ok(val);
                }
                Some(DecodeFrame::AnyArray { out, .. }) => {
                    out.bind(py).append(val)?;
                }
                Some(DecodeFrame::AnyObject {
                    out, pending_key, ..
                }) => {
                    if let Some(k) = pending_key.take() {
                        out.bind(py).set_item(k, val)?;
                    }
                }
                Some(_) => unreachable!("only Any frames here"),
            }
        }
        match frames.last_mut() {
            Some(DecodeFrame::AnyArray { need_comma, .. }) => {
                if *need_comma {
                    if scanner.consume_byte(b',') {
                        if let NextStep::Value(v) =
                            next_val(&mut scanner, &mut frames, &mut scratch)?
                        {
                            ready = Some(v);
                        }
                        continue;
                    }
                    if scanner.consume_byte(b']') {
                        let Some(DecodeFrame::AnyArray { out, .. }) = frames.pop() else {
                            unreachable!("AnyArray");
                        };
                        ready = Some(out.into_any());
                        continue;
                    }
                    return Err(scan_to_walk(ScanError::new(format!(
                        "Expecting ',' or ']' at byte {}",
                        scanner.pos()
                    ))));
                }
                if scanner.consume_byte(b']') {
                    let Some(DecodeFrame::AnyArray { out, .. }) = frames.pop() else {
                        unreachable!("AnyArray");
                    };
                    ready = Some(out.into_any());
                    continue;
                }
                *need_comma = true;
                if let NextStep::Value(v) = next_val(&mut scanner, &mut frames, &mut scratch)? {
                    ready = Some(v);
                }
            }
            Some(DecodeFrame::AnyObject {
                out,
                pending_key,
                need_comma,
                ..
            }) => {
                if *need_comma {
                    if !scanner.consume_byte(b',') {
                        if scanner.consume_byte(b'}') {
                            let Some(DecodeFrame::AnyObject { out, .. }) = frames.pop() else {
                                unreachable!("AnyObject");
                            };
                            ready = Some(out.into_any());
                            continue;
                        }
                        return Err(scan_to_walk(ScanError::new(format!(
                            "Expecting ',' or '}}' at byte {}",
                            scanner.pos()
                        ))));
                    }
                } else {
                    if scanner.consume_byte(b'}') {
                        let Some(DecodeFrame::AnyObject { out, .. }) = frames.pop() else {
                            unreachable!("AnyObject");
                        };
                        ready = Some(out.into_any());
                        continue;
                    }
                    *need_comma = true;
                }
                scanner.skip_ws();
                let key_pos = scanner.pos();
                let k = scanner.scan_str(&mut scratch).map_err(scan_to_walk)?;
                let py_key = PyString::new(py, &k);
                if out.bind(py).contains(&py_key)? {
                    return Err(scan_to_walk(ScanError::new(format!(
                        "JSON object repeats the key at byte {key_pos}"
                    ))));
                }
                if !scanner.consume_byte(b':') {
                    return Err(scan_to_walk(ScanError::new(format!(
                        "Expecting ':' at byte {}",
                        scanner.pos()
                    ))));
                }
                *pending_key = Some(py_key.unbind());
                if let NextStep::Value(v) = next_val(&mut scanner, &mut frames, &mut scratch)? {
                    ready = Some(v);
                }
            }
            _ => unreachable!("unexpected frame in parse_slice_to_py"),
        }
    }
}

// --- Scalar decoders (zero intermediate Python objects!) ---

#[inline]
fn decode_none(py: Python<'_>, scanner: &mut JsonScanner<'_>) -> Result<Py<PyAny>, WalkError> {
    if scanner.peek_kind().map_err(scan_to_walk)? == JsonKind::Null {
        scanner.scan_null().map_err(scan_to_walk)?;
        return Ok(py.None());
    }
    let found = peek_found_name(scanner)?;
    Err(WalkError::Failure(WalkFailure::decode(
        FailureKind::WrongJsonKind {
            expected: "None".to_owned(),
            found: found.to_owned(),
        },
    )))
}

#[inline]
fn decode_bool(py: Python<'_>, scanner: &mut JsonScanner<'_>) -> Result<Py<PyAny>, WalkError> {
    if scanner.peek_kind().map_err(scan_to_walk)? == JsonKind::Bool {
        let b = scanner.scan_bool().map_err(scan_to_walk)?;
        return Ok(PyBool::new(py, b).to_owned().into_any().unbind());
    }
    let found = peek_found_name(scanner)?;
    Err(WalkError::Failure(WalkFailure::decode(
        FailureKind::WrongJsonKind {
            expected: "bool".to_owned(),
            found: found.to_owned(),
        },
    )))
}

#[inline]
fn decode_int(py: Python<'_>, scanner: &mut JsonScanner<'_>) -> Result<Py<PyAny>, WalkError> {
    if scanner.peek_kind().map_err(scan_to_walk)? != JsonKind::Number {
        let found = peek_found_name(scanner)?;
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::WrongJsonKind {
                expected: "int".to_owned(),
                found: found.to_owned(),
            },
        )));
    }
    match scanner.scan_number().map_err(scan_to_walk)? {
        NumToken::I64(v) => Ok(v.into_pyobject(py)?.into_any().unbind()),
        NumToken::U64(v) => Ok(v.into_pyobject(py)?.into_any().unbind()),
        NumToken::BigInt(s) => Ok(py.get_type::<PyInt>().call1((s,))?.into_any().unbind()),
        NumToken::Float(_) => Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::WrongJsonKind {
                expected: "int".to_owned(),
                found: "float".to_owned(),
            },
        ))),
    }
}

#[inline]
fn decode_float(py: Python<'_>, scanner: &mut JsonScanner<'_>) -> Result<Py<PyAny>, WalkError> {
    if scanner.peek_kind().map_err(scan_to_walk)? != JsonKind::Number {
        let found = peek_found_name(scanner)?;
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::WrongJsonKind {
                expected: "float".to_owned(),
                found: found.to_owned(),
            },
        )));
    }
    let num = match scanner.scan_number().map_err(scan_to_walk)? {
        NumToken::I64(v) => v as f64,
        NumToken::U64(v) => v as f64,
        NumToken::BigInt(s) => {
            let f = s.parse::<f64>().unwrap_or(f64::INFINITY);
            if !f.is_finite() {
                return Err(WalkError::Failure(WalkFailure::decode(
                    FailureKind::ValueRefused {
                        target: "float".to_owned(),
                        detail: "an integer above the range of a float".to_owned(),
                    },
                )));
            }
            f
        }
        NumToken::Float(f) => {
            if !f.is_finite() {
                return Err(WalkError::Failure(WalkFailure::decode(
                    FailureKind::ValueRefused {
                        target: "float".to_owned(),
                        detail: "non-finite float".to_owned(),
                    },
                )));
            }
            f
        }
    };
    Ok(PyFloat::new(py, num).into_any().unbind())
}

#[inline]
fn decode_str(
    py: Python<'_>,
    scanner: &mut JsonScanner<'_>,
    scratch: &mut Vec<u8>,
    texts: &mut ShortTexts,
) -> Result<Py<PyAny>, WalkError> {
    if scanner.peek_kind().map_err(scan_to_walk)? != JsonKind::String {
        let found = peek_found_name(scanner)?;
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::WrongJsonKind {
                expected: "str".to_owned(),
                found: found.to_owned(),
            },
        )));
    }
    let s = scanner.scan_str(scratch).map_err(scan_to_walk)?;
    Ok(texts.text(py, &s).into_any())
}

fn decode_bytes_node(
    py: Python<'_>,
    scanner: &mut JsonScanner<'_>,
    scratch: &mut Vec<u8>,
) -> Result<Py<PyAny>, WalkError> {
    if scanner.peek_kind().map_err(scan_to_walk)? != JsonKind::String {
        let found = peek_found_name(scanner)?;
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::WrongJsonKind {
                expected: "base64 str for bytes".to_owned(),
                found: found.to_owned(),
            },
        )));
    }
    let s = scanner.scan_str(scratch).map_err(scan_to_walk)?;
    match decode_base64_to_pybytes(py, &s) {
        Ok(res) => Ok(res?.into_any().unbind()),
        Err(err) => Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::ValueRefused {
                target: "bytes".to_owned(),
                detail: err.message().to_owned(),
            },
        ))),
    }
}

fn decode_uuid(
    py: Python<'_>,
    helpers: &CodecHelpers,
    scanner: &mut JsonScanner<'_>,
    scratch: &mut Vec<u8>,
) -> Result<Py<PyAny>, WalkError> {
    if scanner.peek_kind().map_err(scan_to_walk)? != JsonKind::String {
        let found = peek_found_name(scanner)?;
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::WrongJsonKind {
                expected: "UUID str".to_owned(),
                found: found.to_owned(),
            },
        )));
    }
    let s = scanner.scan_str(scratch).map_err(scan_to_walk)?;
    // Fast path: standard 36-char hyphenated or 32-char hex UUID parsed in Rust.
    if let Ok(parsed) = uuid::Uuid::try_parse(&s) {
        return Ok(helpers.uuid_build.uuid(py, &helpers.py_uuid, parsed)?);
    }
    // Cold fallback: Python accepts URN / braced forms; refuse with exact ValueRefused.
    match helpers.py_uuid.bind(py).call1((s.as_ref(),)) {
        Ok(obj) => Ok(obj.unbind()),
        Err(err) if err.is_instance_of::<PyValueError>(py) => Err(WalkError::Failure(
            WalkFailure::decode(FailureKind::ValueRefused {
                target: "UUID".to_owned(),
                detail: format!("invalid UUID: {}", py_exc_message(py, &err)),
            }),
        )),
        Err(err) => Err(WalkError::Py(err)),
    }
}

/// Whether `text` has the form `YYYY-MM-DDTHH:MM:SS`, then at most six digits of a fraction, then
/// `Z` or `+HH:MM` or `-HH:MM`. RFC 3339 and `datetime.fromisoformat` read this form alike. It checks
/// no range. Pure.
fn is_common_datetime_form(text: &str) -> bool {
    const SECONDS_END: usize = 19;
    let bytes = text.as_bytes();
    let Some((date_and_time, rest)) = bytes.split_at_checked(SECONDS_END) else {
        return false;
    };
    let has_form = |part: &[u8], form: &[u8]| {
        part.len() == form.len()
            && part.iter().zip(form).all(|(byte, sign)| match sign {
                b'0' => byte.is_ascii_digit(),
                _ => byte == sign,
            })
    };
    if !has_form(date_and_time, b"0000-00-00T00:00:00") {
        return false;
    }
    let offset = match rest.split_first() {
        Some((b'.', fraction)) => {
            let digits = fraction.iter().take_while(|b| b.is_ascii_digit()).count();
            if !(1..=6).contains(&digits) {
                return false;
            }
            &fraction[digits..]
        }
        Some(_) | None => rest,
    };
    offset == b"Z" || has_form(offset, b"+00:00") || has_form(offset, b"-00:00")
}

fn decode_datetime(
    py: Python<'_>,
    helpers: &CodecHelpers,
    scanner: &mut JsonScanner<'_>,
    scratch: &mut Vec<u8>,
) -> Result<Py<PyAny>, WalkError> {
    if scanner.peek_kind().map_err(scan_to_walk)? != JsonKind::String {
        let found = peek_found_name(scanner)?;
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::WrongJsonKind {
                expected: "ISO datetime str".to_owned(),
                found: found.to_owned(),
            },
        )));
    }
    let s = scanner.scan_str(scratch).map_err(scan_to_walk)?;
    // Fast path: `datetime.fromisoformat` is C code, and it refuses a field out of its range.
    if is_common_datetime_form(&s) {
        match helpers.fn_datetime_fromisoformat.bind(py).call1((&*s,)) {
            Ok(obj) => return Ok(obj.unbind()),
            Err(err) if err.is_instance_of::<PyValueError>(py) => {}
            Err(err) => return Err(WalkError::Py(err)),
        }
    }
    // The other RFC 3339 forms: a small `t` or `z`, a space, a longer fraction, a leap second.
    if let Ok(dt) = DateTime::<FixedOffset>::parse_from_rfc3339(&s) {
        // Guard against year 0 or >9999 (Python datetime supports 1..=9999) and
        // sub-microsecond nanoseconds (Python truncates/refuses via fromisoformat).
        let year = chrono::Datelike::year(&dt);
        let subsec_nanos = chrono::Timelike::nanosecond(&dt);
        if (1..=9999).contains(&year) && subsec_nanos.is_multiple_of(1000) {
            return Ok(dt.into_pyobject(py)?.into_any().unbind());
        }
    }
    // Cold fallback for non-RFC3339 Python ISO forms (space separator, compact, naive check).
    let res = helpers
        .fn_parse_iso_datetime
        .bind(py)
        .call1((s.as_ref(),))?;
    unwrap_py_ok_err(py, &res)
}

fn decode_date(
    py: Python<'_>,
    helpers: &CodecHelpers,
    scanner: &mut JsonScanner<'_>,
    scratch: &mut Vec<u8>,
) -> Result<Py<PyAny>, WalkError> {
    if scanner.peek_kind().map_err(scan_to_walk)? != JsonKind::String {
        let found = peek_found_name(scanner)?;
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::WrongJsonKind {
                expected: "ISO date str".to_owned(),
                found: found.to_owned(),
            },
        )));
    }
    let s = scanner.scan_str(scratch).map_err(scan_to_walk)?;
    // Fast path: YYYY-MM-DD (10 bytes).
    if s.len() == 10 {
        if let Ok(d) = NaiveDate::parse_from_str(&s, "%Y-%m-%d") {
            let year = chrono::Datelike::year(&d);
            if (1..=9999).contains(&year) {
                return Ok(d.into_pyobject(py)?.into_any().unbind());
            }
        }
    }
    match helpers.fn_date_fromisoformat.bind(py).call1((s.as_ref(),)) {
        Ok(obj) => Ok(obj.unbind()),
        Err(err) if err.is_instance_of::<PyValueError>(py) => Err(WalkError::Failure(
            WalkFailure::decode(FailureKind::ValueRefused {
                target: "date".to_owned(),
                detail: "not an ISO date".to_owned(),
            }),
        )),
        Err(err) => Err(WalkError::Py(err)),
    }
}

fn decode_time(
    py: Python<'_>,
    helpers: &CodecHelpers,
    scanner: &mut JsonScanner<'_>,
    scratch: &mut Vec<u8>,
) -> Result<Py<PyAny>, WalkError> {
    if scanner.peek_kind().map_err(scan_to_walk)? != JsonKind::String {
        let found = peek_found_name(scanner)?;
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::WrongJsonKind {
                expected: "ISO time str".to_owned(),
                found: found.to_owned(),
            },
        )));
    }
    let s = scanner.scan_str(scratch).map_err(scan_to_walk)?;
    // Fast path: HH:MM:SS or HH:MM:SS.ffffff (no timezone suffix).
    if s.len() == 8 && s.as_bytes()[2] == b':' && s.as_bytes()[5] == b':' {
        if let Ok(t) = NaiveTime::parse_from_str(&s, "%H:%M:%S") {
            return Ok(t.into_pyobject(py)?.into_any().unbind());
        }
    }
    match helpers.fn_time_fromisoformat.bind(py).call1((s.as_ref(),)) {
        Ok(obj) => Ok(obj.unbind()),
        Err(err) if err.is_instance_of::<PyValueError>(py) => Err(WalkError::Failure(
            WalkFailure::decode(FailureKind::ValueRefused {
                target: "time".to_owned(),
                detail: "not an ISO time".to_owned(),
            }),
        )),
        Err(err) => Err(WalkError::Py(err)),
    }
}

/// Exact Python `datetime.timedelta` microsecond range:
/// `timedelta.min = timedelta(-999999999)` -> `-86_399_999_913_600_000_000` us (exceeds i64::MIN!)
/// Wait: i64::MIN = -9.22e18, timedelta.min = -8.64e19, so ALL i64 fit in Python timedelta!
fn decode_timedelta(
    py: Python<'_>,
    helpers: &CodecHelpers,
    scanner: &mut JsonScanner<'_>,
) -> Result<Py<PyAny>, WalkError> {
    if scanner.peek_kind().map_err(scan_to_walk)? != JsonKind::Number {
        let found = peek_found_name(scanner)?;
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::WrongJsonKind {
                expected: "int microseconds for timedelta".to_owned(),
                found: found.to_owned(),
            },
        )));
    }
    let tok = scanner.scan_number().map_err(scan_to_walk)?;
    match tok {
        NumToken::I64(us) => {
            let td = chrono::TimeDelta::microseconds(us);
            Ok(td.into_pyobject(py)?.into_any().unbind())
        }
        NumToken::U64(us) => {
            if let Ok(us_i64) = i64::try_from(us) {
                let td = chrono::TimeDelta::microseconds(us_i64);
                return Ok(td.into_pyobject(py)?.into_any().unbind());
            }
            let kw = PyDict::new(py);
            kw.set_item("microseconds", us)?;
            match helpers.py_timedelta.bind(py).call((), Some(&kw)) {
                Ok(obj) => Ok(obj.unbind()),
                Err(err) if err.is_instance_of::<pyo3::exceptions::PyOverflowError>(py) => Err(
                    WalkError::Failure(WalkFailure::decode(FailureKind::ValueRefused {
                        target: "timedelta".to_owned(),
                        detail: "a length outside the range of a timedelta".to_owned(),
                    })),
                ),
                Err(err) => Err(WalkError::Py(err)),
            }
        }
        NumToken::BigInt(s) => {
            let py_int = py.get_type::<PyInt>().call1((s,))?;
            let kw = PyDict::new(py);
            kw.set_item("microseconds", py_int)?;
            match helpers.py_timedelta.bind(py).call((), Some(&kw)) {
                Ok(obj) => Ok(obj.unbind()),
                Err(err) if err.is_instance_of::<pyo3::exceptions::PyOverflowError>(py) => Err(
                    WalkError::Failure(WalkFailure::decode(FailureKind::ValueRefused {
                        target: "timedelta".to_owned(),
                        detail: "a length outside the range of a timedelta".to_owned(),
                    })),
                ),
                Err(err) => Err(WalkError::Py(err)),
            }
        }
        NumToken::Float(_) => Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::WrongJsonKind {
                expected: "int microseconds for timedelta".to_owned(),
                found: "float".to_owned(),
            },
        ))),
    }
}

fn decode_decimal(
    py: Python<'_>,
    helpers: &CodecHelpers,
    scanner: &mut JsonScanner<'_>,
    scratch: &mut Vec<u8>,
) -> Result<Py<PyAny>, WalkError> {
    let kind = scanner.peek_kind().map_err(scan_to_walk)?;
    let text_cow: Cow<'_, str> = match kind {
        JsonKind::String => scanner.scan_str(scratch).map_err(scan_to_walk)?,
        JsonKind::Number => match scanner.scan_number().map_err(scan_to_walk)? {
            NumToken::I64(v) => Cow::Owned(v.to_string()),
            NumToken::U64(v) => Cow::Owned(v.to_string()),
            NumToken::BigInt(s) => Cow::Borrowed(s),
            NumToken::Float(_) => {
                return Err(WalkError::Failure(WalkFailure::decode(
                    FailureKind::WrongJsonKind {
                        expected: "Decimal str".to_owned(),
                        found: "float".to_owned(),
                    },
                )));
            }
        },
        JsonKind::Bool => {
            // Note: in Python `isinstance(True, (str, int))` is True, and
            // `Decimal('True')` raises `InvalidOperation` -> `ValueRefused('Decimal', ...)`.
            let _ = scanner.scan_bool().map_err(scan_to_walk)?;
            return Err(WalkError::Failure(WalkFailure::decode(
                FailureKind::ValueRefused {
                    target: "Decimal".to_owned(),
                    detail: "invalid Decimal: [<class 'decimal.ConversionSyntax'>]".to_owned(),
                },
            )));
        }
        _ => {
            let found = peek_found_name(scanner)?;
            return Err(WalkError::Failure(WalkFailure::decode(
                FailureKind::WrongJsonKind {
                    expected: "Decimal str".to_owned(),
                    found: found.to_owned(),
                },
            )));
        }
    };

    let dec = match helpers.py_decimal.bind(py).call1((text_cow.as_ref(),)) {
        Ok(obj) => obj,
        Err(err) => {
            // `decimal.InvalidOperation` is a subclass of ArithmeticError (not ValueError).
            let ty_name = err
                .get_type(py)
                .name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            if ty_name == "InvalidOperation" {
                return Err(WalkError::Failure(WalkFailure::decode(
                    FailureKind::ValueRefused {
                        target: "Decimal".to_owned(),
                        detail: format!("invalid Decimal: {}", py_exc_message(py, &err)),
                    },
                )));
            }
            return Err(WalkError::Py(err));
        }
    };
    // Every text of a value that is not finite has one of these letters (`Infinity`, `inf`, `NaN`, `sNaN`),
    // and no text of a finite one has any.
    let can_be_not_finite = text_cow
        .bytes()
        .any(|byte| matches!(byte, b'i' | b'I' | b'n' | b'N'));
    if can_be_not_finite
        && !dec
            .call_method0(helpers.attr_is_finite.bind(py))?
            .extract::<bool>()?
    {
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::ValueRefused {
                target: "Decimal".to_owned(),
                detail: "non-finite Decimal".to_owned(),
            },
        )));
    }
    Ok(dec.unbind())
}

fn decode_opaque_id(
    py: Python<'_>,
    helpers: &CodecHelpers,
    kind: OpaqueIdKind,
    scanner: &mut JsonScanner<'_>,
    scratch: &mut Vec<u8>,
) -> Result<Py<PyAny>, WalkError> {
    if scanner.peek_kind().map_err(scan_to_walk)? != JsonKind::String {
        let found = peek_found_name(scanner)?;
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::WrongJsonKind {
                expected: format!("str for {}", kind.class_name()),
                found: found.to_owned(),
            },
        )));
    }
    let text = scanner.scan_str(scratch).map_err(scan_to_walk)?;
    let refused = || {
        WalkError::Failure(WalkFailure::decode(FailureKind::ValueRefused {
            target: kind.class_name().to_owned(),
            detail: format!("not the text form of a {}", kind.class_name()),
        }))
    };
    match kind {
        OpaqueIdKind::TaskRunId => {
            let parsed = TaskRunIdText::parse(&text).map_err(|_| refused())?;
            let py_uuid = parsed.0.into_pyobject(py)?;
            Ok(helpers.py_task_run_id.bind(py).call1((py_uuid,))?.unbind())
        }
        OpaqueIdKind::WorkflowRunId => {
            let parsed = WorkflowRunIdText::parse(&text).map_err(|_| refused())?;
            let py_uuid = parsed.0.into_pyobject(py)?;
            Ok(helpers
                .py_workflow_run_id
                .bind(py)
                .call1((py_uuid,))?
                .unbind())
        }
        OpaqueIdKind::QuarantineId => {
            let parsed = QuarantineIdText::parse(&text).map_err(|_| refused())?;
            let wf_py: Py<PyAny> = match parsed.workflow_run_id {
                Some(u) => u.into_pyobject(py)?.into_any().unbind(),
                None => py.None(),
            };
            Ok(helpers
                .py_quarantine_id
                .bind(py)
                .call1((parsed.event_seq, wf_py))?
                .unbind())
        }
        OpaqueIdKind::WorkerId => {
            let parsed = WorkerIdText::parse(&text).map_err(|_| refused())?;
            Ok(helpers.py_worker_id.bind(py).call1((parsed.0,))?.unbind())
        }
        OpaqueIdKind::ChildProcessIncidentId => {
            let parsed = ChildProcessIncidentIdText::parse(&text).map_err(|_| refused())?;
            Ok(helpers
                .py_child_process_incident_id
                .bind(py)
                .call1((parsed.0,))?
                .unbind())
        }
        OpaqueIdKind::FeedPosition => {
            let parsed = FeedPositionText::parse(&text).map_err(|_| refused())?;
            let (kind_str, idx) = match parsed.within {
                FeedPositionWithin::Event { index } => ("EVENT", index),
                FeedPositionWithin::EndOfGroup => ("END_OF_GROUP", 0u16),
            };
            Ok(helpers
                .py_feed_position
                .bind(py)
                .call1((kind_str, parsed.group, idx))?
                .unbind())
        }
        OpaqueIdKind::ChangeToken => {
            let _ = ChangeTokenText::parse(&text).map_err(|_| refused())?;
            Ok(helpers
                .py_change_token
                .bind(py)
                .call1((text.as_ref(),))?
                .unbind())
        }
        OpaqueIdKind::PageCursor => {
            let _ = PageCursorText::parse(&text).map_err(|_| refused())?;
            Ok(helpers
                .py_page_cursor
                .bind(py)
                .call1((text.as_ref(),))?
                .unbind())
        }
    }
}

fn decode_literal(
    py: Python<'_>,
    helpers: &CodecHelpers,
    spec: &LiteralSpec,
    scanner: &mut JsonScanner<'_>,
    scratch: &mut Vec<u8>,
) -> Result<Py<PyAny>, WalkError> {
    let kind = scanner.peek_kind().map_err(scan_to_walk)?;
    match kind {
        JsonKind::String => {
            let s = scanner.scan_str(scratch).map_err(scan_to_walk)?;
            if let Some(&idx) = spec.by_str.get(s.as_ref()) {
                return Ok(spec.members[idx].py_value.clone_ref(py));
            }
            Err(WalkError::Failure(WalkFailure::decode(
                FailureKind::ValueRefused {
                    target: "Literal".to_owned(),
                    detail: format!("a str does not match Literal{}", spec.allowed_repr),
                },
            )))
        }
        JsonKind::Number => {
            let tok = scanner.scan_number().map_err(scan_to_walk)?;
            match tok {
                NumToken::I64(v) => {
                    if let Some(&idx) = spec.by_i64.get(&v) {
                        return Ok(spec.members[idx].py_value.clone_ref(py));
                    }
                }
                NumToken::Float(f) => {
                    for m in &spec.members {
                        if let Some(PrimKey::Float(mf)) = m.prim {
                            if mf == f {
                                return Ok(m.py_value.clone_ref(py));
                            }
                        }
                    }
                }
                NumToken::U64(_) | NumToken::BigInt(_) => {
                    let py_val = num_token_to_py(py, tok)?;
                    if let Some(hit) =
                        match_member_py(py, helpers, &spec.members, KIND_INT, &py_val)?
                    {
                        return Ok(hit);
                    }
                }
            }
            Err(WalkError::Failure(WalkFailure::decode(
                FailureKind::ValueRefused {
                    target: "Literal".to_owned(),
                    detail: format!(
                        "a {} does not match Literal{}",
                        tok.py_found_name(),
                        spec.allowed_repr
                    ),
                },
            )))
        }
        JsonKind::Bool => {
            let b = scanner.scan_bool().map_err(scan_to_walk)?;
            for m in &spec.members {
                if m.prim == Some(PrimKey::Bool(b)) {
                    return Ok(m.py_value.clone_ref(py));
                }
            }
            Err(WalkError::Failure(WalkFailure::decode(
                FailureKind::ValueRefused {
                    target: "Literal".to_owned(),
                    detail: format!("a bool does not match Literal{}", spec.allowed_repr),
                },
            )))
        }
        JsonKind::Null => {
            scanner.scan_null().map_err(scan_to_walk)?;
            for m in &spec.members {
                if m.prim == Some(PrimKey::Null) {
                    return Ok(m.py_value.clone_ref(py));
                }
            }
            Err(WalkError::Failure(WalkFailure::decode(
                FailureKind::ValueRefused {
                    target: "Literal".to_owned(),
                    detail: format!("a NoneType does not match Literal{}", spec.allowed_repr),
                },
            )))
        }
        JsonKind::Array | JsonKind::Object => {
            let found = kind.py_found_name(false);
            let range = scanner
                .skip_value(MAX_STORED_JSON_DEPTH)
                .map_err(scan_to_walk)?;
            let kind_bit = if kind == JsonKind::Array {
                KIND_LIST
            } else {
                KIND_DICT
            };
            if spec.members.iter().any(|m| m.json_kind == kind_bit) {
                let py_val =
                    parse_slice_to_py(py, &scanner.bytes()[range], scanner.max_int_digits())?;
                if let Some(hit) = match_member_py(py, helpers, &spec.members, kind_bit, &py_val)? {
                    return Ok(hit);
                }
            }
            Err(WalkError::Failure(WalkFailure::decode(
                FailureKind::ValueRefused {
                    target: "Literal".to_owned(),
                    detail: format!("a {found} does not match Literal{}", spec.allowed_repr),
                },
            )))
        }
    }
}

fn decode_enum(
    py: Python<'_>,
    helpers: &CodecHelpers,
    spec: &EnumSpec,
    scanner: &mut JsonScanner<'_>,
    scratch: &mut Vec<u8>,
) -> Result<Py<PyAny>, WalkError> {
    let kind = scanner.peek_kind().map_err(scan_to_walk)?;
    let (kind_bit, found_name, prim_opt, py_val_opt): (
        u8,
        &str,
        Option<PrimKey>,
        Option<Py<PyAny>>,
    ) = match kind {
        JsonKind::Null => {
            scanner.scan_null().map_err(scan_to_walk)?;
            (KIND_NONE, "NoneType", Some(PrimKey::Null), None)
        }
        JsonKind::Bool => {
            let b = scanner.scan_bool().map_err(scan_to_walk)?;
            (KIND_BOOL, "bool", Some(PrimKey::Bool(b)), None)
        }
        JsonKind::String => {
            let s = scanner.scan_str(scratch).map_err(scan_to_walk)?;
            if (spec.allowed_kinds & KIND_STR) == 0 {
                return Err(WalkError::Failure(WalkFailure::decode(
                    FailureKind::ValueRefused {
                        target: spec.name.clone(),
                        detail: format!("a str is no value of {}", spec.name),
                    },
                )));
            }
            if let Some(&idx) = spec.by_str.get(s.as_ref()) {
                return Ok(spec.members[idx].py_value.clone_ref(py));
            }
            if spec.has_missing_or_flag {
                let arg = PyString::new(py, &s).into_any().unbind();
                return enum_cls_fallback(py, spec, &arg);
            }
            return Err(WalkError::Failure(WalkFailure::decode(
                FailureKind::ValueRefused {
                    target: spec.name.clone(),
                    detail: format!("not a value of {}", spec.name),
                },
            )));
        }
        JsonKind::Number => {
            let tok = scanner.scan_number().map_err(scan_to_walk)?;
            match tok {
                NumToken::I64(v) => {
                    if (spec.allowed_kinds & KIND_INT) == 0 {
                        return Err(WalkError::Failure(WalkFailure::decode(
                            FailureKind::ValueRefused {
                                target: spec.name.clone(),
                                detail: format!("a int is no value of {}", spec.name),
                            },
                        )));
                    }
                    if let Some(&idx) = spec.by_i64.get(&v) {
                        return Ok(spec.members[idx].py_value.clone_ref(py));
                    }
                    // Float enum member may accept an integer (`1` == `1.0`).
                    if (spec.allowed_kinds & KIND_FLOAT) != 0 {
                        let fv = v as f64;
                        for m in &spec.members {
                            if m.prim == Some(PrimKey::Float(fv)) {
                                return Ok(m.py_value.clone_ref(py));
                            }
                        }
                    }
                    if spec.has_missing_or_flag {
                        let arg = v.into_pyobject(py)?.into_any().unbind();
                        return enum_cls_fallback(py, spec, &arg);
                    }
                    return Err(WalkError::Failure(WalkFailure::decode(
                        FailureKind::ValueRefused {
                            target: spec.name.clone(),
                            detail: format!("not a value of {}", spec.name),
                        },
                    )));
                }
                NumToken::Float(f) => (KIND_FLOAT, "float", Some(PrimKey::Float(f)), None),
                NumToken::U64(_) | NumToken::BigInt(_) => {
                    let py_v = num_token_to_py(py, tok)?;
                    (KIND_INT, "int", None, Some(py_v))
                }
            }
        }
        JsonKind::Array => {
            let range = scanner
                .skip_value(MAX_STORED_JSON_DEPTH)
                .map_err(scan_to_walk)?;
            if (spec.allowed_kinds & KIND_LIST) == 0 {
                return Err(WalkError::Failure(WalkFailure::decode(
                    FailureKind::ValueRefused {
                        target: spec.name.clone(),
                        detail: format!("a list is no value of {}", spec.name),
                    },
                )));
            }
            let py_v = parse_slice_to_py(py, &scanner.bytes()[range], scanner.max_int_digits())?;
            (KIND_LIST, "list", None, Some(py_v))
        }
        JsonKind::Object => {
            let range = scanner
                .skip_value(MAX_STORED_JSON_DEPTH)
                .map_err(scan_to_walk)?;
            if (spec.allowed_kinds & KIND_DICT) == 0 {
                return Err(WalkError::Failure(WalkFailure::decode(
                    FailureKind::ValueRefused {
                        target: spec.name.clone(),
                        detail: format!("a dict is no value of {}", spec.name),
                    },
                )));
            }
            let py_v = parse_slice_to_py(py, &scanner.bytes()[range], scanner.max_int_digits())?;
            (KIND_DICT, "dict", None, Some(py_v))
        }
    };

    if (spec.allowed_kinds & kind_bit) == 0 {
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::ValueRefused {
                target: spec.name.clone(),
                detail: format!("a {found_name} is no value of {}", spec.name),
            },
        )));
    }
    if let Some(prim) = &prim_opt {
        for m in &spec.members {
            if m.prim.as_ref() == Some(prim) {
                return Ok(m.py_value.clone_ref(py));
            }
        }
    }
    let arg = match py_val_opt {
        Some(v) => v,
        None => match prim_opt {
            Some(PrimKey::Null) => py.None(),
            Some(PrimKey::Bool(b)) => PyBool::new(py, b).to_owned().into_any().unbind(),
            Some(PrimKey::Float(f)) => PyFloat::new(py, f).into_any().unbind(),
            Some(PrimKey::Int(v)) => v.into_pyobject(py)?.into_any().unbind(),
            Some(PrimKey::Str(s)) => PyString::new(py, &s).into_any().unbind(),
            None => py.None(),
        },
    };
    if let Ok(obj) = spec.cls.bind(py).call1((arg.bind(py),)) {
        return Ok(obj.unbind());
    }
    if let Some(hit) = match_member_py(py, helpers, &spec.members, kind_bit, &arg)? {
        return Ok(hit);
    }
    Err(WalkError::Failure(WalkFailure::decode(
        FailureKind::ValueRefused {
            target: spec.name.clone(),
            detail: format!("not a value of {}", spec.name),
        },
    )))
}

fn enum_cls_fallback(
    py: Python<'_>,
    spec: &EnumSpec,
    arg: &Py<PyAny>,
) -> Result<Py<PyAny>, WalkError> {
    match spec.cls.bind(py).call1((arg.bind(py),)) {
        Ok(obj) => Ok(obj.unbind()),
        Err(err) if err.is_instance_of::<PyValueError>(py) => Err(WalkError::Failure(
            WalkFailure::decode(FailureKind::ValueRefused {
                target: spec.name.clone(),
                detail: format!("not a value of {}", spec.name),
            }),
        )),
        Err(err) => Err(WalkError::Py(err)),
    }
}

fn match_member_py(
    py: Python<'_>,
    helpers: &CodecHelpers,
    members: &[super::plan::PrecompiledMember],
    kind_bit: u8,
    py_val: &Py<PyAny>,
) -> Result<Option<Py<PyAny>>, WalkError> {
    for m in members {
        if m.json_kind != kind_bit {
            continue;
        }
        let m_json = parse_slice_to_py(py, &m.json_bytes, 4300)?;
        let same: bool = helpers
            .fn_is_same_json
            .bind(py)
            .call1((m_json.bind(py), py_val.bind(py)))?
            .extract()?;
        if same {
            return Ok(Some(m.py_value.clone_ref(py)));
        }
    }
    Ok(None)
}

/// Decode a JSON string key of a `dict[K, V]` when `K` is narrower than `str`
/// (e.g. `Literal['a']`, `StrEnum`, `NewType`, `UUID`, `OpaqueId`, etc.).
fn decode_str_key(
    py: Python<'_>,
    helpers: &CodecHelpers,
    helpers_py: &Py<CodecHelpers>,
    nodes: &Arc<Vec<PlanNode>>,
    key_node: NodeId,
    key_str: &str,
) -> Result<Py<PyAny>, WalkError> {
    let mut key_json = super::blocks::OutputBlocks::new(usize::MAX);
    let _ = super::text::push_json_str(&mut key_json, key_str);
    let key_bytes = key_json.into_bytes();
    let mut scanner = JsonScanner::from_utf8_bytes(&key_bytes, 4300);
    let mut scratch = Vec::new();
    match &nodes[key_node] {
        PlanNode::Str | PlanNode::Any => Ok(PyString::new(py, key_str).into_any().unbind()),
        PlanNode::Literal(spec) => decode_literal(py, helpers, spec, &mut scanner, &mut scratch),
        PlanNode::Enum(spec) => decode_enum(py, helpers, spec, &mut scanner, &mut scratch),
        PlanNode::Uuid => decode_uuid(py, helpers, &mut scanner, &mut scratch),
        PlanNode::Date => decode_date(py, helpers, &mut scanner, &mut scratch),
        PlanNode::DateTime => decode_datetime(py, helpers, &mut scanner, &mut scratch),
        PlanNode::Time => decode_time(py, helpers, &mut scanner, &mut scratch),
        PlanNode::Decimal => decode_decimal(py, helpers, &mut scanner, &mut scratch),
        PlanNode::OpaqueId(k) => decode_opaque_id(py, helpers, *k, &mut scanner, &mut scratch),
        _ => {
            let py_k = PyString::new(py, key_str).into_any();
            decode_py_value_node(py, helpers_py, nodes, key_node, &py_k, None)
        }
    }
}

// --- Zero-dict Dataclass construction via `PyObject_Vectorcall` ---

/// The value of the init field `fidx`. The decode fills each init slot, with a default for an
/// omitted field, before it constructs the record, so an empty slot is a defect of the decoder.
fn init_value(slots: &[Option<Py<PyAny>>], fidx: usize) -> &Py<PyAny> {
    slots[fidx]
        .as_ref()
        .expect("the decode fills each init slot before the construct")
}

fn construct_dataclass(
    py: Python<'_>,
    helpers: &CodecHelpers,
    spec: &DataclassSpec,
    slots: &[Option<Py<PyAny>>],
) -> Result<Py<PyAny>, WalkError> {
    let n_init = spec.init_indices.len();
    // Stack fast path for records with <= 16 init fields (0 heap allocations!).
    let mut on_stack = [std::ptr::null_mut::<ffi::PyObject>(); 16];
    let mut on_heap: Vec<*mut ffi::PyObject> = Vec::new();
    let args: &mut [*mut ffi::PyObject] = match n_init <= 16 {
        true => &mut on_stack[..n_init],
        false => {
            on_heap.resize(n_init, std::ptr::null_mut());
            on_heap.as_mut_slice()
        }
    };
    for (arg, &fidx) in args.iter_mut().zip(&spec.init_indices) {
        *arg = init_value(slots, fidx).as_ptr();
    }
    // SAFETY: `args` holds the `n_init` init values, objects that `slots` holds for the call. The
    // names of `kw_names_tuple` are the same `n_init` init fields (`parse_dataclass` builds both in
    // one loop), and the plan holds `cls`.
    let result_ptr = unsafe {
        match spec.all_init_positional {
            true => ffi::PyObject_Vectorcall(
                spec.cls.as_ptr(),
                args.as_ptr(),
                n_init,
                std::ptr::null_mut(),
            ),
            false => ffi::PyObject_Vectorcall(
                spec.cls.as_ptr(),
                args.as_ptr(),
                0,
                spec.kw_names_tuple.as_ptr(),
            ),
        }
    };

    if !result_ptr.is_null() {
        // SAFETY: `PyObject_Vectorcall` returned a new non-null owned reference.
        let owned = unsafe { Bound::from_owned_ptr(py, result_ptr) };
        return Ok(owned.unbind());
    }

    let err = PyErr::fetch(py);
    if err.is_instance_of::<PyValueError>(py) {
        // Build arguments dict only on error for `_refusal_of_a_class` exact formatting!
        let args_dict = PyDict::new(py);
        for &fidx in &spec.init_indices {
            if let Some(v) = &slots[fidx] {
                args_dict.set_item(spec.fields[fidx].py_name.bind(py), v.bind(py))?;
            }
        }
        let cause: String = helpers
            .fn_refusal_of_class
            .bind(py)
            .call1((err.value(py), spec.cls.bind(py), &args_dict))?
            .extract()?;
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::ValueRefused {
                target: spec.name.clone(),
                detail: format!("{} refused the value: {cause}", spec.name),
            },
        )));
    }
    Err(WalkError::Py(err))
}

fn validate_pydantic_model(
    py: Python<'_>,
    helpers: &CodecHelpers,
    spec: &PydanticSpec,
    taken: &Bound<'_, PyAny>,
) -> Result<Py<PyAny>, WalkError> {
    match spec.cls.bind(py).call_method1("model_validate", (taken,)) {
        Ok(obj) => Ok(obj.unbind()),
        Err(err) if err.is_instance_of::<PyValueError>(py) => {
            let models = PyTuple::new(py, [spec.cls.bind(py)])?;
            let problems: String = helpers
                .fn_model_problems
                .bind(py)
                .call1((err.value(py), models, taken))?
                .extract()?;
            Err(WalkError::Failure(WalkFailure::decode(
                FailureKind::ValueRefused {
                    target: spec.name.clone(),
                    detail: format!("{} validation failed: {problems}", spec.name),
                },
            )))
        }
        Err(err) => Err(WalkError::Py(err)),
    }
}

// --- Run Refs, Completed, Unions, PyDelegate ---

fn decode_task_run_ref(
    py: Python<'_>,
    helpers: &CodecHelpers,
    slice: &[u8],
    max_int_digits: usize,
) -> Result<Py<PyAny>, WalkError> {
    let parsed = parse_slice_to_py(py, slice, max_int_digits)?;
    let bound = parsed.bind(py);
    let Ok(d) = bound.cast::<PyDict>() else {
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::WrongJsonKind {
                expected: "object for TaskRunRef".to_owned(),
                found: py_type_name(bound)?,
            },
        )));
    };
    let Some(raw_id) = d.get_item("id")? else {
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::MemberMissing {
                owner: "TaskRunRef".to_owned(),
                member: "id".to_owned(),
            },
        )));
    };
    let Ok(id_str) = raw_id.cast::<PyString>() else {
        return Err(WalkError::Failure(
            WalkFailure::decode(FailureKind::WrongJsonKind {
                expected: "str for TaskRunId".to_owned(),
                found: py_type_name(&raw_id)?,
            })
            .under("id"),
        ));
    };
    let id_text = id_str.to_str()?;
    let parsed_uuid = TaskRunIdText::parse(id_text).map_err(|_| {
        WalkError::Failure(
            WalkFailure::decode(FailureKind::ValueRefused {
                target: "TaskRunId".to_owned(),
                detail: "not the text form of a TaskRunId".to_owned(),
            })
            .under("id"),
        )
    })?;
    let task_run_id = helpers
        .py_task_run_id
        .bind(py)
        .call1((parsed_uuid.0.into_pyobject(py)?,))?;

    let Some(raw_name) = d.get_item("task_name")? else {
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::MemberMissing {
                owner: "TaskRunRef".to_owned(),
                member: "task_name".to_owned(),
            },
        )));
    };
    if !raw_name.is_none() && raw_name.cast::<PyString>().is_err() {
        return Err(WalkError::Failure(
            WalkFailure::decode(FailureKind::WrongJsonKind {
                expected: "str or None".to_owned(),
                found: py_type_name(&raw_name)?,
            })
            .under("task_name"),
        ));
    }
    Ok(helpers
        .py_task_run_ref
        .bind(py)
        .call1((task_run_id, raw_name, py.None()))?
        .unbind())
}

fn decode_workflow_run_ref(
    py: Python<'_>,
    helpers: &CodecHelpers,
    is_durable: bool,
    slice: &[u8],
    max_int_digits: usize,
) -> Result<Py<PyAny>, WalkError> {
    let parsed = parse_slice_to_py(py, slice, max_int_digits)?;
    let bound = parsed.bind(py);
    let cls_name = if is_durable {
        "DurableRunRef"
    } else {
        "GraphRunRef"
    };
    let expected_form = if is_durable {
        "DURABLE_FUNCTION"
    } else {
        "GRAPH"
    };
    let Ok(d) = bound.cast::<PyDict>() else {
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::WrongJsonKind {
                expected: format!("object for {cls_name}"),
                found: py_type_name(bound)?,
            },
        )));
    };
    let Some(raw_id) = d.get_item("id")? else {
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::MemberMissing {
                owner: cls_name.to_owned(),
                member: "id".to_owned(),
            },
        )));
    };
    let Ok(id_str) = raw_id.cast::<PyString>() else {
        return Err(WalkError::Failure(
            WalkFailure::decode(FailureKind::WrongJsonKind {
                expected: "str for WorkflowRunId".to_owned(),
                found: py_type_name(&raw_id)?,
            })
            .under("id"),
        ));
    };
    let parsed_uuid = WorkflowRunIdText::parse(id_str.to_str()?).map_err(|_| {
        WalkError::Failure(WalkFailure::decode(FailureKind::ValueRefused {
            target: cls_name.to_owned(),
            detail: format!("the id of a {cls_name} is not the text form of a run id"),
        }))
    })?;
    let wf_run_id = helpers
        .py_workflow_run_id
        .bind(py)
        .call1((parsed_uuid.0.into_pyobject(py)?,))?;

    let Some(raw_form) = d.get_item("form")? else {
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::MemberMissing {
                owner: cls_name.to_owned(),
                member: "form".to_owned(),
            },
        )));
    };
    let form_ok = raw_form
        .cast::<PyString>()
        .ok()
        .and_then(|s| s.to_str().ok())
        == Some(expected_form);
    if !form_ok {
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::ValueRefused {
                target: cls_name.to_owned(),
                detail: format!("the form of a {cls_name} is {expected_form}"),
            },
        )));
    }

    let Some(raw_name) = d.get_item("workflow_name")? else {
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::MemberMissing {
                owner: cls_name.to_owned(),
                member: "workflow_name".to_owned(),
            },
        )));
    };
    if !raw_name.is_none() && raw_name.cast::<PyString>().is_err() {
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::WrongJsonKind {
                expected: format!("string or null for {cls_name}.workflow_name"),
                found: py_type_name(&raw_name)?,
            },
        )));
    }
    let Some(raw_ver) = d.get_item("workflow_version")? else {
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::MemberMissing {
                owner: cls_name.to_owned(),
                member: "workflow_version".to_owned(),
            },
        )));
    };
    if !raw_ver.is_none() && (raw_ver.cast::<PyBool>().is_ok() || raw_ver.cast::<PyInt>().is_err())
    {
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::WrongJsonKind {
                expected: format!("int or null for {cls_name}.workflow_version"),
                found: py_type_name(&raw_ver)?,
            },
        )));
    }
    let cls = if is_durable {
        &helpers.py_durable_run_ref
    } else {
        &helpers.py_graph_run_ref
    };
    Ok(cls
        .bind(py)
        .call1((wf_run_id, raw_name, raw_ver, py.None()))?
        .unbind())
}

struct SliceDecodeCtx<'a> {
    helpers: &'a CodecHelpers,
    nodes: &'a Arc<Vec<PlanNode>>,
    helpers_py: &'a Py<CodecHelpers>,
    error_map: Option<&'a Py<PyAny>>,
    max_int_digits: usize,
    /// The short texts of the whole decode: the values of a union share them.
    texts: &'a mut ShortTexts,
}

impl SliceDecodeCtx<'_> {
    /// The value of `raw_bytes`, one part of the input, at the node `node_id`.
    fn decode_slice(
        &mut self,
        py: Python<'_>,
        node_id: NodeId,
        raw_bytes: &[u8],
    ) -> Result<Py<PyAny>, WalkError> {
        let mut state = DecodeState::new(
            Arc::clone(self.nodes),
            node_id,
            self.helpers_py.clone_ref(py),
            PyBytes::new(py, raw_bytes).unbind(),
            self.error_map.map(|m| m.clone_ref(py)),
            self.max_int_digits,
            false,
        );
        state.texts = std::mem::take(self.texts);
        let ended = state.run_until(py, None);
        *self.texts = std::mem::take(&mut state.texts);
        match ended? {
            StepOutcome::Done(val) => Ok(val),
            StepOutcome::Paused => Err(WalkError::Py(PyRuntimeError::new_err(
                "synchronous slice decode paused",
            ))),
        }
    }
}

fn decode_completed_slice(
    py: Python<'_>,
    ctx: &mut SliceDecodeCtx<'_>,
    inner: NodeId,
    slice: &[u8],
) -> Result<Py<PyAny>, WalkError> {
    let mut scan = JsonScanner::from_utf8_bytes(slice, ctx.max_int_digits);
    let kind = scan.peek_kind().map_err(scan_to_walk)?;
    if kind != JsonKind::Object {
        let found = peek_found_name(&mut scan)?;
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::WrongJsonKind {
                expected: "graph outcome ok object".to_owned(),
                found: found.to_owned(),
            },
        )));
    }
    scan.set_pos(scan.pos() + 1);
    let mut scratch = Vec::new();
    let mut kind_ok = false;
    let mut value_range: Option<std::ops::Range<usize>> = None;
    if !scan.consume_byte(b'}') {
        loop {
            let k = scan.scan_str(&mut scratch).map_err(scan_to_walk)?;
            if !scan.consume_byte(b':') {
                return Err(scan_to_walk(ScanError::new("Expecting ':'")));
            }
            if k == "kind" {
                if scan.peek_kind().map_err(scan_to_walk)? == JsonKind::String {
                    let v = scan.scan_str(&mut scratch).map_err(scan_to_walk)?;
                    kind_ok = v == "ok";
                } else {
                    let _ = scan
                        .skip_value(MAX_STORED_JSON_DEPTH)
                        .map_err(scan_to_walk)?;
                }
            } else if k == "value" {
                value_range = Some(
                    scan.skip_value(MAX_STORED_JSON_DEPTH)
                        .map_err(scan_to_walk)?,
                );
            } else {
                let _ = scan
                    .skip_value(MAX_STORED_JSON_DEPTH)
                    .map_err(scan_to_walk)?;
            }
            if scan.consume_byte(b',') {
                continue;
            }
            if scan.consume_byte(b'}') {
                break;
            }
            return Err(scan_to_walk(ScanError::new("Expecting ',' or '}'")));
        }
    }
    let Some(vr) = value_range else {
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::WrongJsonKind {
                expected: "graph outcome ok object".to_owned(),
                found: "dict".to_owned(),
            },
        )));
    };
    if !kind_ok {
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::WrongJsonKind {
                expected: "graph outcome ok object".to_owned(),
                found: "dict".to_owned(),
            },
        )));
    }
    let inner_val = ctx
        .decode_slice(py, inner, &slice[vr])
        .map_err(|e| match e {
            WalkError::Failure(f) => WalkError::Failure(f.under("value")),
            WalkError::Py(e) => WalkError::Py(e),
        })?;
    Ok(ctx
        .helpers
        .py_completed
        .bind(py)
        .call1((inner_val,))?
        .unbind())
}

fn decode_union_slice(
    py: Python<'_>,
    ctx: &mut SliceDecodeCtx<'_>,
    spec: &UnionSpec,
    slice: &[u8],
) -> Result<Py<PyAny>, WalkError> {
    let mut scan = JsonScanner::from_utf8_bytes(slice, ctx.max_int_digits);
    let kind = scan.peek_kind().map_err(scan_to_walk)?;
    if kind == JsonKind::Null && spec.takes_none {
        return Ok(py.None());
    }

    // Graph outcome union (`NodeOutcome[T, E]`) when value is a JSON object.
    if kind == JsonKind::Object && spec.is_outcome_union {
        if let Some(members_tup) = &spec.py_members_tuple {
            let parsed = parse_slice_to_py(py, slice, ctx.max_int_digits)?;
            let em: Bound<'_, PyAny> = match ctx.error_map {
                Some(m) => m.bind(py).clone(),
                None => py.None().into_bound(py),
            };
            let res = ctx.helpers.fn_decode_graph_outcome_union.bind(py).call1((
                parsed.bind(py),
                members_tup.bind(py),
                em,
            ))?;
            // Returns `None` sentinel if not a graph outcome object, else `(ok, val_or_err)`.
            if !res.is_none() {
                return unwrap_py_ok_err(py, &res);
            }
        }
    }

    // Record-marks pre-filtering when union has multiple record members and input is an object.
    let candidate_indices: Vec<usize> = if kind == JsonKind::Object && spec.has_multiple_records {
        filter_union_records(py, ctx.helpers, ctx.nodes, spec, slice, ctx.max_int_digits)?
    } else {
        (0..spec.members.len()).collect()
    };

    let compares = match kind {
        JsonKind::Object => spec.compares_objects,
        JsonKind::Array => spec.compares_arrays,
        _ => spec.compares_scalars,
    };

    let mut older: Option<Py<PyAny>> = None;
    let mut failed: Vec<(String, WalkFailure)> = Vec::new();
    let mut written_py_cache: Option<Py<PyAny>> = None;

    for idx in candidate_indices {
        let member = &spec.members[idx];
        match ctx.decode_slice(py, member.node, slice) {
            Ok(decoded) => {
                if !compares {
                    return Ok(decoded);
                }
                let written_py = match &written_py_cache {
                    Some(v) => v,
                    None => {
                        let parsed = parse_slice_to_py(py, slice, ctx.max_int_digits)?;
                        written_py_cache = Some(parsed);
                        written_py_cache.as_ref().expect("just set")
                    }
                };
                if is_written_as_same_json(
                    py,
                    ctx.helpers,
                    &decoded,
                    written_py,
                    ctx.max_int_digits,
                )? {
                    return Ok(decoded);
                }
                if older.is_none() {
                    older = Some(decoded);
                }
            }
            Err(WalkError::Failure(fail)) => {
                failed.push((member.repr_text.clone(), fail));
            }
            Err(WalkError::Py(e)) => return Err(WalkError::Py(e)),
        }
    }

    if let Some(val) = older {
        return Ok(val);
    }
    if kind == JsonKind::Null {
        return Err(WalkError::Failure(WalkFailure::decode(
            FailureKind::ValueRefused {
                target: "union".to_owned(),
                detail: spec.none_error_text.clone(),
            },
        )));
    }
    if failed.len() == 1 {
        return Err(WalkError::Failure(failed.remove(0).1));
    }
    let found = peek_found_name(&mut scan)?;
    let tried: Vec<String> = failed
        .into_iter()
        .map(|(repr, f)| format!("{repr}: {}", f.message()))
        .collect();
    Err(WalkError::Failure(WalkFailure::decode(
        FailureKind::NoUnionBranch {
            found: found.to_owned(),
            tried,
        },
    )))
}

/// Filter union record members by `_RecordMarks` (`known`, `needed`, `literals`)
/// before descending into nested fields (prevents exponential backtracking on
/// nested unions!).
fn filter_union_records(
    py: Python<'_>,
    helpers: &CodecHelpers,
    nodes: &Arc<Vec<PlanNode>>,
    spec: &UnionSpec,
    slice: &[u8],
    max_int_digits: usize,
) -> Result<Vec<usize>, WalkError> {
    // Quickly scan top-level keys and byte ranges of the object (0 Python allocations!).
    let mut scan = JsonScanner::from_utf8_bytes(slice, max_int_digits);
    let mut scratch = Vec::new();
    let mut keys: Vec<(String, std::ops::Range<usize>)> = Vec::new();
    scan.set_pos(scan.pos() + 1); // skip '{'
    if !scan.consume_byte(b'}') {
        loop {
            let k = scan
                .scan_str(&mut scratch)
                .map_err(scan_to_walk)?
                .into_owned();
            if !scan.consume_byte(b':') {
                return Err(scan_to_walk(ScanError::new("Expecting ':'")));
            }
            let vr = scan
                .skip_value(MAX_STORED_JSON_DEPTH)
                .map_err(scan_to_walk)?;
            keys.push((k, vr));
            if scan.consume_byte(b',') {
                continue;
            }
            if scan.consume_byte(b'}') {
                break;
            }
            return Err(scan_to_walk(ScanError::new("Expecting ',' or '}'")));
        }
    }

    let mut fits = Vec::with_capacity(spec.members.len());
    let mut any_record_fits = false;
    for (idx, m) in spec.members.iter().enumerate() {
        if !m.is_record {
            fits.push((idx, true));
            continue;
        }
        let ok =
            object_fits_record_marks(py, helpers, nodes, m.node, &keys, slice, max_int_digits)?;
        if ok {
            any_record_fits = true;
        }
        fits.push((idx, ok));
    }
    if any_record_fits {
        Ok(fits
            .into_iter()
            .filter_map(|(i, ok)| ok.then_some(i))
            .collect())
    } else {
        Ok((0..spec.members.len()).collect())
    }
}

fn object_fits_record_marks(
    py: Python<'_>,
    helpers: &CodecHelpers,
    nodes: &Arc<Vec<PlanNode>>,
    node_id: NodeId,
    keys: &[(String, std::ops::Range<usize>)],
    slice: &[u8],
    max_int_digits: usize,
) -> Result<bool, WalkError> {
    let check_literal =
        |lit_node: NodeId, vr: &std::ops::Range<usize>| -> Result<bool, WalkError> {
            let PlanNode::Literal(lit_spec) = &nodes[lit_node] else {
                return Ok(true);
            };
            let mut s = JsonScanner::from_utf8_bytes(&slice[vr.clone()], max_int_digits);
            let mut sc = Vec::new();
            Ok(decode_literal(py, helpers, lit_spec, &mut s, &mut sc).is_ok())
        };
    match &nodes[node_id] {
        PlanNode::Dataclass(dc) => {
            for (k, _) in keys {
                if dc.lookup_field(k).is_none() {
                    return Ok(false);
                }
            }
            for f in &dc.fields {
                if f.required && !keys.iter().any(|(k, _)| k == &f.name) {
                    return Ok(false);
                }
            }
            for &(fidx, lit_node) in &dc.literal_fields {
                let fname = &dc.fields[fidx].name;
                if let Some((_, vr)) = keys.iter().find(|(k, _)| k == fname) {
                    if !check_literal(lit_node, vr)? {
                        return Ok(false);
                    }
                }
            }
            Ok(true)
        }
        PlanNode::TypedDict(td) => {
            for (k, _) in keys {
                if td.lookup_field(k).is_none() {
                    return Ok(false);
                }
            }
            for f in &td.fields {
                if f.required && !keys.iter().any(|(k, _)| k == &f.name) {
                    return Ok(false);
                }
            }
            for &(fidx, lit_node) in &td.literal_fields {
                let fname = &td.fields[fidx].name;
                if let Some((_, vr)) = keys.iter().find(|(k, _)| k == fname) {
                    if !check_literal(lit_node, vr)? {
                        return Ok(false);
                    }
                }
            }
            Ok(true)
        }
        PlanNode::PydanticModel(pm) => {
            for (k, _) in keys {
                if !pm.marks.known.contains(k) {
                    return Ok(false);
                }
            }
            for req_group in &pm.marks.needed {
                if !req_group
                    .iter()
                    .any(|alias| keys.iter().any(|(k, _)| k == alias))
                {
                    return Ok(false);
                }
            }
            for (lname, lit_node) in &pm.marks.literals {
                if let Some((_, vr)) = keys.iter().find(|(k, _)| k == lname) {
                    if !check_literal(*lit_node, vr)? {
                        return Ok(false);
                    }
                }
            }
            Ok(true)
        }
        _ => Ok(true),
    }
}

/// Check `_is_written_as(decoded, written_py)` for union disambiguation:
/// encodes `decoded` with our native untyped encoder, parses back to JSON-native,
/// and compares with `is_same_json`.
fn is_written_as_same_json(
    py: Python<'_>,
    helpers: &CodecHelpers,
    decoded: &Py<PyAny>,
    written_py: &Py<PyAny>,
    max_int_digits: usize,
) -> Result<bool, WalkError> {
    if decoded.as_ptr() == written_py.as_ptr() {
        return Ok(true);
    }
    let mut out = super::blocks::OutputBlocks::new(perennial_core::values::STORED_VALUE_MAXIMUM);
    match super::walk_encode::encode_any_into(py, helpers, decoded.bind(py), &mut out) {
        Ok(()) => {
            let bytes = out.into_bytes();
            let round = parse_slice_to_py(py, &bytes, max_int_digits)?;
            let same: bool = helpers
                .fn_is_same_json
                .bind(py)
                .call1((round.bind(py), written_py.bind(py)))?
                .extract()?;
            Ok(same)
        }
        Err(WalkError::Failure(_)) => Ok(false),
        Err(WalkError::Py(e)) => Err(WalkError::Py(e)),
    }
}

fn call_py_reader(
    py: Python<'_>,
    reader: &Py<PyAny>,
    raw_py: &Py<PyAny>,
    error_map: Option<&Py<PyAny>>,
) -> Result<Py<PyAny>, WalkError> {
    let em: Bound<'_, PyAny> = match error_map {
        Some(m) => m.bind(py).clone(),
        None => py.None().into_bound(py),
    };
    let res = reader.bind(py).call1((raw_py.bind(py), em))?;
    unwrap_py_ok_err(py, &res)
}

/// Unwrap a Python `Ok(v)` / `Err(failure)` returned by a cold-path Python helper.
fn unwrap_py_ok_err(_py: Python<'_>, res: &Bound<'_, PyAny>) -> Result<Py<PyAny>, WalkError> {
    let ty_name = res.get_type().name()?;
    if ty_name == "Ok" {
        return Ok(res.getattr("value")?.unbind());
    }
    let err_obj = res.getattr("error")?;
    let msg: String = err_obj
        .getattr("message")
        .and_then(|m| m.extract())
        .or_else(|_| err_obj.getattr("problem").and_then(|p| p.extract()))?;
    let fail = WalkFailure::decode(FailureKind::Prebuilt {
        py_failure: Arc::new(err_obj.unbind()),
        problem_text: msg,
    });
    Err(WalkError::Failure(fail))
}

fn py_type_name(obj: &Bound<'_, PyAny>) -> PyResult<String> {
    Ok(obj.get_type().name()?.to_string_lossy().into_owned())
}

fn py_exc_message(py: Python<'_>, err: &PyErr) -> String {
    err.value(py)
        .str()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_default()
}

// --- `decode_parsed` using the exact same `TypePlan` (Rule 2: one codec!) ---

pub(super) fn decode_one_shot_parsed<'py>(
    py: Python<'py>,
    plan: &TypePlan,
    parsed: &Bound<'py, PyAny>,
    error_map: Option<&Bound<'py, PyAny>>,
) -> PyResult<Bound<'py, PyAny>> {
    let helpers = plan.helpers.bind(py).get();
    let em = error_map.map(|m| m.clone().unbind());
    match decode_py_value_node(
        py,
        &plan.helpers,
        &plan.nodes,
        plan.root,
        parsed,
        em.as_ref(),
    ) {
        Ok(val) => Ok((true, val).into_pyobject(py)?.into_any()),
        Err(WalkError::Failure(failure)) => {
            let py_fail = failure.to_py_failure(py, helpers)?;
            Ok((false, py_fail).into_pyobject(py)?.into_any())
        }
        Err(WalkError::Py(err)) => Err(err),
    }
}

/// Decode an already-parsed Python JSON value (`None|bool|int|float|str|list|dict`)
/// against `plan.nodes[node_id]` by encoding its compact JSON-native form and
/// decoding via the single native Rust decoder — ensuring ZERO second codec
/// and 100% identical behavior between `decode_bytes` and `decode_parsed`.
fn decode_py_value_node(
    py: Python<'_>,
    helpers_py: &Py<CodecHelpers>,
    nodes: &Arc<Vec<PlanNode>>,
    node_id: NodeId,
    parsed: &Bound<'_, PyAny>,
    error_map: Option<&Py<PyAny>>,
) -> Result<Py<PyAny>, WalkError> {
    match &nodes[node_id] {
        PlanNode::Any => return Ok(parsed.clone().unbind()),
        PlanNode::None => {
            return if parsed.is_none() {
                Ok(py.None())
            } else {
                Err(WalkError::Failure(WalkFailure::decode(
                    FailureKind::WrongJsonKind {
                        expected: "None".to_owned(),
                        found: py_type_name(parsed)?,
                    },
                )))
            };
        }
        PlanNode::Bool => {
            return if parsed.cast::<PyBool>().is_ok() {
                Ok(parsed.clone().unbind())
            } else {
                Err(WalkError::Failure(WalkFailure::decode(
                    FailureKind::WrongJsonKind {
                        expected: "bool".to_owned(),
                        found: py_type_name(parsed)?,
                    },
                )))
            };
        }
        PlanNode::Int => {
            return if parsed.cast::<PyBool>().is_err() && parsed.cast::<PyInt>().is_ok() {
                Ok(parsed.clone().unbind())
            } else {
                Err(WalkError::Failure(WalkFailure::decode(
                    FailureKind::WrongJsonKind {
                        expected: "int".to_owned(),
                        found: py_type_name(parsed)?,
                    },
                )))
            };
        }
        PlanNode::Str => {
            return if parsed.cast::<PyString>().is_ok() {
                Ok(parsed.clone().unbind())
            } else {
                Err(WalkError::Failure(WalkFailure::decode(
                    FailureKind::WrongJsonKind {
                        expected: "str".to_owned(),
                        found: py_type_name(parsed)?,
                    },
                )))
            };
        }
        PlanNode::PyDelegate { reader, .. } => {
            return call_py_reader(py, reader, &parsed.clone().unbind(), error_map);
        }
        _ => {}
    }

    // Special case: non-finite float inside `decode_parsed(float('nan'), float)`.
    if let Ok(f) = parsed.cast::<PyFloat>() {
        if !f.value().is_finite() && matches!(nodes[node_id], PlanNode::Float) {
            return Err(WalkError::Failure(WalkFailure::decode(
                FailureKind::ValueRefused {
                    target: "float".to_owned(),
                    detail: "non-finite float".to_owned(),
                },
            )));
        }
    }
    let mut out = super::blocks::OutputBlocks::new(perennial_core::values::STORED_VALUE_MAXIMUM);
    match super::walk_encode::encode_json_native_into(py, parsed, &mut out, MAX_STORED_JSON_DEPTH) {
        Ok(()) => {}
        Err(WalkError::Failure(f)) => {
            return Err(WalkError::Failure(WalkFailure::decode(
                FailureKind::ValueRefused {
                    target: "JSON value".to_owned(),
                    detail: f.problem(),
                },
            )));
        }
        Err(WalkError::Py(e)) => return Err(WalkError::Py(e)),
    }
    let raw = out.into_bytes();
    let max_int_digits = py_int_max_str_digits(py);
    decode_slice_node(
        py,
        nodes,
        node_id,
        helpers_py,
        &raw,
        error_map,
        max_int_digits,
    )
}

mod short_texts;

#[cfg(all(test, not(target_env = "musl")))]
mod allocation_tests;
