//! The walk of a result by its plan: each value is read once and its JSON
//! text is written into the output blocks.
//!
//! A node writes a value only when the type of the value is exactly the
//! type of the node (`type(value) is str`). Any other value of the position
//! goes to the codec of the node: pydantic, with the checks of the Python
//! codec. A value that the walk refuses (a non-finite float, a reserved key,
//! a missing field) is a `WalkRefusal`: the refusal is the outcome, and the
//! caller runs no other path on the value.
//!
//! The walk runs in steps (`Walk::step`). A step spends a budget of value
//! credits and bytes, and then gives the thread back with the state of the
//! walk kept in an explicit stack of frames (one frame for each container
//! and for each long string that is being written). The stack is as deep as
//! the value, which `MAX_NESTING` bounds. The calling thread runs between
//! two steps, and the walk holds the GIL only inside a step.
//!
//! A step reads a `dict` and the fields of a record whole before it writes
//! the first of them, so a key is never written twice, also when task code
//! changes the value between two steps. A list is read by index, and a
//! change of its length ends the walk (`ChangedWhileWalked`).
//!
//! A stop that names a value (a refusal, a codec that raised) takes its path
//! from the stack when it ends the step: the walk keeps no path on the way
//! down, so the position costs nothing for a value that is written.

use pyo3::exceptions::PyRuntimeError;
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple};

use super::blocks::{OutputBlocks, OverBound, BLOCK_BYTES};
use super::plan::{
    FieldAccess, Kind, LiteralValue, Plan, Record, ScalarMembers, Tagged, TaggedChoice,
};
use super::text::{
    push_bool, push_escaped, push_float, push_i64, push_u64, FloatStop, WalkRefusal,
};

/// The deepest nesting of lists, tuples, dicts and records that the walk
/// writes: `MAX_TYPED_JSON_DEPTH` of the Python codec. A value nested deeper
/// is refused (`WalkRefusal::TooDeep`).
const MAX_NESTING: usize = 200;

/// The characters of a non-ASCII string that the walk converts to UTF-8 in
/// one piece. A string longer than this is converted piece by piece, so the
/// UTF-8 copy of it is never built whole (four bytes at most per character).
const WIDE_CHUNK_CHARS: usize = BLOCK_BYTES / 4;

/// The bytes of an ASCII string that the walk escapes in one piece.
const ASCII_CHUNK_BYTES: usize = BLOCK_BYTES;

/// The reserved namespace of the engine in the keys of user data
/// (`typed._RESERVED_KEY_PREFIXES`, `typed._RESERVED_DISCRIMINATOR`).
const RESERVED_KEY_PREFIXES: [&str; 2] = ["__h_", "__horsies_"];
const RESERVED_KEY: &str = "__builtin_task_code__";

/// The text of the envelope that wraps an ok value.
const ENVELOPE_HEAD: &[u8] = br#"{"__h_task_result__":true,"ok":"#;
const ENVELOPE_TAIL: &[u8] = br#","err":null}"#;

/// One step from a container to a value inside it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Segment {
    /// A field of a record.
    Field(String),
    /// A position of a list or a tuple.
    Index(usize),
    /// A key of a dict: its first `MAX_SEGMENT_CHARS + 1` characters.
    Key(String),
}

/// The characters of one step of a position (a dict key or a field name)
/// that the text of the position keeps, counted after the escapes of
/// `escaped_character`. A longer step is cut and ends with `CUT_MARKER`.
const MAX_SEGMENT_CHARS: usize = 40;

/// The characters of the whole text of a position. A longer path drops its
/// outermost steps and starts with `$` and `CUT_MARKER`: the steps nearest
/// the value that failed stay.
const MAX_POSITION_CHARS: usize = 256;

/// The mark of a cut: at the end of a cut step, and after `$` when outer
/// steps were dropped.
const CUT_MARKER: &str = "...";

/// The path from the result to a value, innermost step first: a stop adds
/// one step at each level that it leaves.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Position(Vec<Segment>);

impl Position {
    /// The path as text: `$` for the result itself, then `.field`,
    /// `[index]` and `['key']` from the outside in. A path of more than
    /// `MAX_POSITION_CHARS` characters drops its outermost steps (the text
    /// is `$...` and the rest), so the last step, the field that failed,
    /// always shows. A field name is cut at `MAX_SEGMENT_CHARS`.
    pub(super) fn text(&self) -> String {
        let steps: Vec<String> = self.0.iter().rev().map(Segment::text).collect();
        let lengths: Vec<usize> = steps.iter().map(|step| step.chars().count()).collect();
        let whole = 1 + lengths.iter().sum::<usize>();
        let mut dropped = 0;
        let mut kept = whole;
        if whole > MAX_POSITION_CHARS {
            kept += CUT_MARKER.len();
            while kept > MAX_POSITION_CHARS && dropped + 1 < steps.len() {
                kept -= lengths[dropped];
                dropped += 1;
            }
        }
        let mut text = String::from("$");
        if dropped > 0 {
            text.push_str(CUT_MARKER);
        }
        steps[dropped..].iter().for_each(|step| text.push_str(step));
        text
    }
}

impl Segment {
    /// This step as it reads in a path.
    fn text(&self) -> String {
        match self {
            Self::Field(name) => format!(".{}", cut_to_segment(name)),
            Self::Index(index) => format!("[{index}]"),
            Self::Key(key) => format!("['{}']", cut_to_segment(key)),
        }
    }
}

/// `text` as a step of a position: control characters, `"`, `\` and `'`
/// are written as JSON string escapes, and the result has at most
/// `MAX_SEGMENT_CHARS` characters, counted after the escapes. A text that
/// does not fit is cut at a whole character or escape and ends with
/// `CUT_MARKER`.
fn cut_to_segment(text: &str) -> String {
    let mut shown = String::new();
    let mut shown_chars = 0;
    for character in text.chars() {
        let piece = escaped_character(character);
        let piece_chars = piece.chars().count();
        if shown_chars + piece_chars > MAX_SEGMENT_CHARS {
            shown.push_str(CUT_MARKER);
            return shown;
        }
        shown.push_str(&piece);
        shown_chars += piece_chars;
    }
    shown
}

/// One character as it reads in a step of a position.
fn escaped_character(character: char) -> String {
    match character {
        '"' => String::from("\\\""),
        '\\' => String::from("\\\\"),
        '\'' => String::from("\\u0027"),
        '\n' => String::from("\\n"),
        '\r' => String::from("\\r"),
        '\t' => String::from("\\t"),
        '\u{8}' => String::from("\\b"),
        '\u{c}' => String::from("\\f"),
        control if control.is_control() => format!("\\u{:04x}", u32::from(control)),
        plain => String::from(plain),
    }
}

/// What ended a walk before it finished.
pub(super) enum Stop {
    /// A Python exception of a call of the walk, not of a codec. It goes to
    /// the caller as it is.
    Python(PyErr),
    /// The walk cannot write the value at `position`.
    Refused {
        reason: WalkRefusal,
        position: Position,
    },
    /// The codec of the plan for the value at `position` raised `error`.
    Unit { error: PyErr, position: Position },
    /// The output passed its bound.
    OverBound,
}

impl Stop {
    /// This stop, seen from the container that holds the value: one step
    /// added to its position. A stop with no position is unchanged. The
    /// step is built only for a stop that has a position.
    fn within(mut self, step: impl FnOnce() -> Segment) -> Self {
        match &mut self {
            Self::Refused { position, .. } | Self::Unit { position, .. } => {
                position.0.push(step());
            }
            Self::Python(_) | Self::OverBound => {}
        }
        self
    }
}

impl From<PyErr> for Stop {
    fn from(error: PyErr) -> Self {
        Self::Python(error)
    }
}

impl From<OverBound> for Stop {
    fn from(_: OverBound) -> Self {
        Self::OverBound
    }
}

impl From<FloatStop> for Stop {
    fn from(stop: FloatStop) -> Self {
        match stop {
            FloatStop::NotFinite(_) => refused(WalkRefusal::NonFiniteFloat),
            FloatStop::OverBound(_) => Self::OverBound,
        }
    }
}

type Walked = Result<(), Stop>;

fn refused(reason: WalkRefusal) -> Stop {
    Stop::Refused {
        reason,
        position: Position::default(),
    }
}

/// The depth inside a container that sits at `depth`.
fn enter(depth: usize) -> Result<usize, Stop> {
    match depth < MAX_NESTING {
        true => Ok(depth + 1),
        false => Err(refused(WalkRefusal::TooDeep)),
    }
}

fn ssize(count: usize) -> PyResult<ffi::Py_ssize_t> {
    ffi::Py_ssize_t::try_from(count)
        .map_err(|_| PyRuntimeError::new_err("a string length does not fit Py_ssize_t"))
}

/// The dict of an instance, read as `object.__getattribute__` reads it: no
/// Python code runs.
fn instance_dict<'py>(value: &Bound<'py, PyAny>) -> Result<Bound<'py, PyDict>, Stop> {
    // SAFETY: `value` is a live object. The call returns a new reference to
    // the `__dict__` of the instance, or null with an exception set, which
    // `from_owned_ptr_or_err` takes and clears.
    let raw = unsafe { ffi::PyObject_GenericGetDict(value.as_ptr(), std::ptr::null_mut()) };
    // SAFETY: `raw` is a new reference or null, as above.
    let owned = unsafe { Bound::from_owned_ptr_or_err(value.py(), raw) }
        .map_err(|_| refused(WalkRefusal::MissingField))?;
    owned
        .cast_into::<PyDict>()
        .map_err(|_| refused(WalkRefusal::MissingField))
}

/// The value of a slot, read as `object.__getattribute__` reads it: the
/// getter of the slot, and no `__getattr__` of the class.
fn slot_value<'py>(
    value: &Bound<'py, PyAny>,
    name: &Bound<'py, PyString>,
) -> Result<Bound<'py, PyAny>, Stop> {
    // SAFETY: both pointers are live objects. The call returns a new
    // reference, or null with an exception set, which `from_owned_ptr_or_err`
    // takes and clears.
    let raw = unsafe { ffi::PyObject_GenericGetAttr(value.as_ptr(), name.as_ptr()) };
    // SAFETY: `raw` is a new reference or null, as above.
    unsafe { Bound::from_owned_ptr_or_err(value.py(), raw) }
        .map_err(|_| refused(WalkRefusal::MissingField))
}

/// Which types a dict key may have.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum KeyRule {
    /// Exactly `str`: a typed dict. A key of a subclass goes to the codec.
    ExactText,
    /// `str` or a subclass: a `JsonValue` position, where the fence checks
    /// `isinstance`.
    AnyText,
}

/// One entry of a dict that the walk read: the key and the value, held by
/// the walk until it has written them.
type Entry = (Py<PyString>, Py<PyAny>);

/// The entries of a dict whose keys all have the type that `rule` allows,
/// read in one step with no Python code (`PyDict_Next`), into one vector of
/// the size of the dict, last entry first, so the walk takes the entries
/// from the end and drops each one when it has written it; None when a key
/// has another type.
pub(super) fn str_keyed_entries(dict: &Bound<'_, PyDict>, rule: KeyRule) -> Option<Vec<Entry>> {
    let mut entries = Vec::with_capacity(dict.len());
    for (key, item) in dict.iter() {
        let text = match rule {
            KeyRule::ExactText => key.cast_into_exact::<PyString>().ok()?,
            KeyRule::AnyText => key.cast_into::<PyString>().ok()?,
        };
        entries.push((text.unbind(), item.unbind()));
    }
    entries.reverse();
    Some(entries)
}

/// The first `MAX_SEGMENT_CHARS + 1` characters of a dict key, for a
/// position (one more than a step shows, so a longer key is known to be cut).
/// Only the head is converted, so a long key is not copied whole.
fn key_label(key: &Bound<'_, PyString>) -> String {
    let length = match key.len() {
        Ok(length) => length.min(MAX_SEGMENT_CHARS + 1),
        Err(err) => panic!("client defect: cannot read the length of a dict key: {err}"),
    };
    let count = match ssize(length) {
        Ok(count) => count,
        Err(err) => panic!("client defect: the length {length} of a dict key does not fit isize: {err}"),
    };
    // SAFETY: `key` is a live `str`; the range is inside it. The call
    // returns a new reference, or null with an exception set.
    let raw = unsafe { ffi::PyUnicode_Substring(key.as_ptr(), 0, count) };
    // SAFETY: `raw` is a new reference or null, as above.
    let head = match unsafe { Bound::from_owned_ptr_or_err(key.py(), raw) } {
        Ok(head) => head,
        Err(err) => panic!("client defect: cannot read the head of a dict key: {err}"),
    };
    match head.cast_into::<PyString>() {
        Ok(head) => head.to_string_lossy().into_owned(),
        Err(err) => panic!("client defect: the head of a dict key is not text: {err}"),
    }
}

/// Whether a key is in the reserved namespace of the engine. Only the first
/// characters are read, so a long key is not converted whole.
fn is_reserved_key(key: &Bound<'_, PyString>) -> PyResult<bool> {
    let length = key.len()?;
    let head_chars = RESERVED_KEY.len().min(length);
    // SAFETY: `key` is a live `str`; the range is inside it. The call
    // returns a new reference, or null with an exception set.
    let raw = unsafe { ffi::PyUnicode_Substring(key.as_ptr(), 0, ssize(head_chars)?) };
    // SAFETY: `raw` is a new reference or null, as above.
    let head = unsafe { Bound::from_owned_ptr_or_err(key.py(), raw) }?.cast_into::<PyString>()?;
    // A head that UTF-8 cannot encode is no reserved key: the write of the
    // key refuses it.
    let Ok(text) = head.to_str() else {
        return Ok(false);
    };
    Ok(RESERVED_KEY_PREFIXES
        .iter()
        .any(|prefix| text.starts_with(prefix))
        || (length == RESERVED_KEY.len() && text == RESERVED_KEY))
}

/// Whether `value` is one of `values`, by exact type and by value. A string
/// longer than the longest text of `values` is none of them, and is not
/// converted.
fn literal_matches(values: &[LiteralValue], value: &Bound<'_, PyAny>) -> PyResult<bool> {
    if let Ok(flag) = value.cast_exact::<PyBool>() {
        let wanted = LiteralValue::Boolean(flag.is_true());
        return Ok(values.contains(&wanted));
    }
    if value.is_exact_instance_of::<PyInt>() {
        return Ok(match value.extract::<i64>() {
            Ok(number) => values.contains(&LiteralValue::Integer(number)),
            Err(_) => false,
        });
    }
    if let Ok(text) = value.cast_exact::<PyString>() {
        let longest = values
            .iter()
            .filter_map(|literal| match literal {
                LiteralValue::Text(held) => Some(held.chars().count()),
                LiteralValue::Integer(_) | LiteralValue::Boolean(_) => None,
            })
            .max();
        let Some(longest) = longest else {
            return Ok(false);
        };
        if text.len()? > longest {
            return Ok(false);
        }
        return Ok(match text.to_str() {
            Ok(held) => values
                .iter()
                .any(|literal| matches!(literal, LiteralValue::Text(wanted) if wanted == held)),
            Err(_) => false,
        });
    }
    Ok(false)
}

/// The choice that `tag` names: the one whose tags hold it. None when no
/// choice holds it.
fn tag_names<'c>(
    choices: &'c [TaggedChoice],
    tag: &Bound<'_, PyAny>,
) -> PyResult<Option<&'c TaggedChoice>> {
    for choice in choices {
        if literal_matches(&choice.tags, tag)? {
            return Ok(Some(choice));
        }
    }
    Ok(None)
}

/// The span of the work of horsies that the watchdog of the loop does not
/// charge to the task. It is open while a step runs, and shut around a
/// codec that can run task code.
struct Bracket<'py> {
    spans: Bound<'py, PyAny>,
    open: Option<Bound<'py, PyAny>>,
}

impl<'py> Bracket<'py> {
    fn begin(&mut self) -> PyResult<()> {
        let span = self.spans.call_method0("excluded")?;
        span.call_method0("__enter__")?;
        self.open = Some(span);
        Ok(())
    }

    fn end(&mut self) -> PyResult<()> {
        match self.open.take() {
            Some(span) => span
                .call_method1("__exit__", (None::<i32>, None::<i32>, None::<i32>))
                .map(drop),
            None => Ok(()),
        }
    }
}

/// What a finished walk gives: the text and the count of the codec calls.
pub(super) struct Written {
    /// The blocks of the text, in order, none empty.
    pub(super) blocks: Vec<Vec<u8>>,
    /// The length of the text: the sum of the blocks.
    pub(super) byte_count: usize,
    pub(super) unit_calls: u64,
}

/// What one step of a walk spends before it gives the thread back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Budget {
    /// Value credits: a value that the walk writes costs 1, and a value that
    /// goes to a codec costs `unit_weight` more.
    pub(super) values: u64,
    /// Bytes of text that the step writes.
    pub(super) bytes: usize,
    pub(super) unit_weight: u64,
}

impl Budget {
    /// No bound: the step runs the walk to its end.
    pub(super) const UNLIMITED: Self = Self {
        values: u64::MAX,
        bytes: usize::MAX,
        unit_weight: 0,
    };
}

/// What a step that did not fail gives.
pub(super) enum StepEnd {
    /// The step spent its budget; the walk has more to write.
    Yielded,
    /// The walk wrote the whole result.
    Done(Written),
}

/// How the items of a container are walked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Items {
    /// By the plan: the value node of a dict, the item node of a list.
    Typed(usize),
    /// As JSON: a `JsonValue` position, or what a codec returned.
    Json,
}

/// One container, or one long string, that the walk is writing. A frame
/// holds what it has not written yet; it drops each entry when it has
/// written it.
enum Frame {
    List {
        list: Py<PyList>,
        count: usize,
        next: usize,
        items: Items,
        depth: usize,
        current: Option<usize>,
    },
    Tuple {
        tuple: Py<PyTuple>,
        /// The length of the tuple, which cannot change.
        length: usize,
        /// The node of the tuple, whose kind gives the node of each item.
        node: usize,
        next: usize,
        depth: usize,
        current: Option<usize>,
    },
    Dict {
        /// The entries not written yet, the next one last.
        entries: Vec<Entry>,
        written: usize,
        items: Items,
        depth: usize,
        current: Option<Py<PyString>>,
    },
    Fields {
        /// The node of the record.
        node: usize,
        /// The values of the fields not written yet, the next one last.
        values: Vec<Py<PyAny>>,
        next: usize,
        depth: usize,
        current: Option<usize>,
    },
    /// A string that is written in pieces. Its opening quote is written.
    Text {
        string: Py<PyString>,
        length: usize,
        written: usize,
        ascii: bool,
    },
    /// The dumped value of a codec is being written: the text since `start`
    /// is what the codec read back.
    Unit { start: usize },
}

/// What the top frame does next.
enum Action<'py> {
    /// The frame has nothing more: write its end and pop it.
    Close(u8),
    /// A unit that ended: count its read-back and pop it.
    UnitEnded,
    /// The next element is a value of the plan.
    Typed {
        node: usize,
        value: Bound<'py, PyAny>,
        depth: usize,
    },
    /// The next element is a JSON-shaped value.
    Json {
        value: Bound<'py, PyAny>,
        depth: usize,
    },
    /// A piece of a long string was written.
    Wrote,
}

enum Phase {
    /// The envelope head and the root value are not written.
    Start,
    /// The root value is on the stack, or written.
    Body,
    /// The whole result is written.
    Finished,
}

/// The state of one walk, kept between steps. It holds no borrowed object:
/// each step binds it to the GIL it runs under.
pub(super) struct Walk {
    root: Option<Py<PyAny>>,
    out: OutputBlocks,
    stack: Vec<Frame>,
    phase: Phase,
    unit_calls: u64,
    /// The values begun, for `work`.
    values_begun: u64,
    /// The bytes that codecs read back, for `work`.
    read_back_bytes: u64,
}

impl Walk {
    pub(super) fn new(root: Py<PyAny>, bound: usize) -> Self {
        Self {
            root: Some(root),
            out: OutputBlocks::new(bound),
            stack: Vec::new(),
            phase: Phase::Start,
            unit_calls: 0,
            values_begun: 0,
            read_back_bytes: 0,
        }
    }

    /// The work of the walk so far: the values that it begun, the bytes that
    /// it wrote, and the bytes that its codecs read back. It only grows.
    pub(super) fn work(&self) -> u64 {
        let written = u64::try_from(self.out.len()).unwrap_or(u64::MAX);
        self.values_begun
            .saturating_add(written)
            .saturating_add(self.read_back_bytes)
    }

    /// Drop the entries that the walk still holds, at most `budget` of them
    /// (a frame with no entries counts 1). True when nothing is left.
    pub(super) fn release(&mut self, budget: usize) -> bool {
        let mut left = budget.max(1);
        while left > 0 {
            let Some(frame) = self.stack.last_mut() else {
                return true;
            };
            let held = match frame {
                Frame::Dict { entries, .. } => entries.len(),
                Frame::Fields { values, .. } => values.len(),
                Frame::List { .. }
                | Frame::Tuple { .. }
                | Frame::Text { .. }
                | Frame::Unit { .. } => 0,
            };
            if held > left {
                match frame {
                    Frame::Dict { entries, .. } => entries.truncate(held - left),
                    Frame::Fields { values, .. } => values.truncate(held - left),
                    Frame::List { .. }
                    | Frame::Tuple { .. }
                    | Frame::Text { .. }
                    | Frame::Unit { .. } => {}
                }
                return false;
            }
            left = left.saturating_sub(held.max(1));
            drop(self.stack.pop());
        }
        self.stack.is_empty()
    }
}

/// One step of a walk, with what it needs from the run.
pub(super) struct Stepper<'a, 'py> {
    py: Python<'py>,
    plan: &'a Plan,
    walk: &'a mut Walk,
    bracket: Bracket<'py>,
    budget: Budget,
    credits: u64,
    start_len: usize,
}

impl<'a, 'py> Stepper<'a, 'py> {
    pub(super) fn new(
        py: Python<'py>,
        plan: &'a Plan,
        walk: &'a mut Walk,
        spans: Bound<'py, PyAny>,
        budget: Budget,
    ) -> Self {
        let start_len = walk.out.len();
        Self {
            py,
            plan,
            walk,
            bracket: Bracket { spans, open: None },
            budget,
            credits: 0,
            start_len,
        }
    }

    /// Run one step: write until the budget is spent or the result is
    /// whole. The span of horsies is open for the step, and shut around each
    /// codec that can run task code, and at its end.
    pub(super) fn run(mut self) -> Result<StepEnd, Stop> {
        self.bracket.begin()?;
        let stepped = self.advance_until_spent();
        let closed = self.bracket.end();
        let end = match stepped {
            Ok(end) => end,
            Err(stop) => return Err(self.placed(stop)),
        };
        closed?;
        Ok(end)
    }

    /// `stop` with the path of the frames that are open now added to its
    /// position.
    fn placed(&self, mut stop: Stop) -> Stop {
        if let Stop::Refused { position, .. } | Stop::Unit { position, .. } = &mut stop {
            for frame in self.walk.stack.iter().rev() {
                if let Some(segment) = self.segment_of(frame) {
                    position.0.push(segment);
                }
            }
        }
        stop
    }

    /// The step from `frame` to the element that it is writing, if it is
    /// writing one.
    fn segment_of(&self, frame: &Frame) -> Option<Segment> {
        match frame {
            Frame::List { current, .. } | Frame::Tuple { current, .. } => {
                current.map(Segment::Index)
            }
            Frame::Dict { current, .. } => current
                .as_ref()
                .map(|key| Segment::Key(key_label(key.bind(self.py)))),
            Frame::Fields { node, current, .. } => {
                let Some(Kind::Record(record)) = self.plan.nodes.get(*node).map(|held| &held.kind)
                else {
                    return None;
                };
                // The fields are read in declaration order, so the position
                // of the current one is the count of those begun.
                (*current)
                    .and_then(|index| record.fields.get(index))
                    .map(|field| Segment::Field(field.name.clone()))
            }
            Frame::Text { .. } | Frame::Unit { .. } => None,
        }
    }

    fn spent(&self) -> bool {
        self.credits >= self.budget.values
            || self.walk.out.len().saturating_sub(self.start_len) >= self.budget.bytes
    }

    fn advance_until_spent(&mut self) -> Result<StepEnd, Stop> {
        loop {
            match self.walk.stack.last() {
                None => match self.walk.phase {
                    Phase::Start => self.begin_root()?,
                    Phase::Body => {
                        self.walk.out.push(ENVELOPE_TAIL)?;
                        self.walk.phase = Phase::Finished;
                        return Ok(StepEnd::Done(self.finished()?));
                    }
                    Phase::Finished => {
                        return Err(Stop::Python(PyRuntimeError::new_err(
                            "the walk was stepped after it ended",
                        )))
                    }
                },
                Some(frame) => {
                    if !is_exhausted(frame) && self.spent() {
                        return Ok(StepEnd::Yielded);
                    }
                    self.advance()?;
                }
            }
        }
    }

    fn finished(&mut self) -> Result<Written, Stop> {
        let byte_count = self.walk.out.len();
        let out = std::mem::replace(&mut self.walk.out, OutputBlocks::new(0));
        Ok(Written {
            blocks: out.into_blocks(),
            byte_count,
            unit_calls: self.walk.unit_calls,
        })
    }

    fn begin_root(&mut self) -> Walked {
        let Some(root) = self.walk.root.take() else {
            return Err(Stop::Python(PyRuntimeError::new_err(
                "the walk began its root twice",
            )));
        };
        self.walk.out.push(ENVELOPE_HEAD)?;
        self.walk.phase = Phase::Body;
        let value = root.into_bound(self.py);
        self.begin(self.plan.root, &value, 0)
    }

    /// Take the next action of the top frame, which is not exhausted unless
    /// it closes.
    fn next_action(&mut self) -> Result<Action<'py>, Stop> {
        let py = self.py;
        let plan = self.plan;
        let walk = &mut *self.walk;
        let Some(frame) = walk.stack.last_mut() else {
            return Err(Stop::Python(PyRuntimeError::new_err(
                "the walk has no frame to advance",
            )));
        };
        match frame {
            Frame::List {
                list,
                count,
                next,
                items,
                depth,
                current,
            } => {
                *current = None;
                let list = list.bind(py);
                // Code that ran between two steps can have changed the list,
                // also while an item yielded and this frame waited for its
                // close. Items that were read stay valid: the walk holds a
                // reference to each one it took.
                if list.len() != *count {
                    return Err(refused(WalkRefusal::ChangedWhileWalked));
                }
                if *next == *count {
                    return Ok(Action::Close(b']'));
                }
                if *next > 0 {
                    walk.out.push_byte(b',')?;
                }
                let position = *next;
                *next += 1;
                *current = Some(position);
                let value = list.get_item(position)?;
                element(*items, value, *depth)
            }
            Frame::Tuple {
                tuple,
                length,
                node,
                next,
                depth,
                current,
            } => {
                *current = None;
                let tuple = tuple.bind(py);
                if *next == *length {
                    return Ok(Action::Close(b']'));
                }
                if *next > 0 {
                    walk.out.push_byte(b',')?;
                }
                let position = *next;
                *next += 1;
                *current = Some(position);
                let item = match plan.nodes.get(*node).map(|held| &held.kind) {
                    Some(Kind::TupleVariadic(item)) => Some(*item),
                    Some(Kind::Tuple(items)) => items.get(position).copied(),
                    Some(_) | None => None,
                };
                let Some(item) = item else {
                    return Err(Stop::Python(PyRuntimeError::new_err(
                        "a tuple is longer than its plan",
                    )));
                };
                Ok(Action::Typed {
                    node: item,
                    value: tuple.get_item(position)?,
                    depth: *depth,
                })
            }
            Frame::Dict {
                entries,
                written,
                items,
                depth,
                current,
            } => {
                *current = None;
                let Some((key, value)) = entries.pop() else {
                    return Ok(Action::Close(b'}'));
                };
                if *written > 0 {
                    walk.out.push_byte(b',')?;
                }
                *written += 1;
                let key = key.into_bound(py);
                *current = Some(key.clone().unbind());
                write_key(py, &mut walk.out, &key)?;
                element(*items, value.into_bound(py), *depth)
            }
            Frame::Fields {
                node,
                values,
                next,
                depth,
                current,
            } => {
                *current = None;
                let Some(value) = values.pop() else {
                    return Ok(Action::Close(b'}'));
                };
                let Some(Kind::Record(record)) = plan.nodes.get(*node).map(|held| &held.kind)
                else {
                    return Err(Stop::Python(PyRuntimeError::new_err(
                        "a record frame names a node that is no record",
                    )));
                };
                let Some(field) = record.fields.get(*next) else {
                    return Err(Stop::Python(PyRuntimeError::new_err(
                        "a record holds more values than fields",
                    )));
                };
                if *next > 0 {
                    walk.out.push_byte(b',')?;
                }
                walk.out.push_byte(b'"')?;
                push_escaped(&mut walk.out, &field.name)?;
                walk.out.push(b"\":")?;
                *current = Some(*next);
                *next += 1;
                Ok(Action::Typed {
                    node: field.node,
                    value: value.into_bound(py),
                    depth: *depth,
                })
            }
            Frame::Text {
                string,
                length,
                written,
                ascii,
            } => {
                if *written == *length {
                    return Ok(Action::Close(b'"'));
                }
                let text = string.bind(py);
                match *ascii {
                    true => {
                        let end = (*written + ASCII_CHUNK_BYTES).min(*length);
                        let content = text
                            .to_str()
                            .map_err(|_| refused(WalkRefusal::LoneSurrogate))?;
                        let Some(piece) = content.get(*written..end) else {
                            return Err(Stop::Python(PyRuntimeError::new_err(
                                "an ASCII string changed its length",
                            )));
                        };
                        push_escaped(&mut walk.out, piece)?;
                        *written = end;
                    }
                    false => {
                        let end = (*written + WIDE_CHUNK_CHARS).min(*length);
                        write_wide_piece(py, &mut walk.out, text, *written, end)?;
                        *written = end;
                    }
                }
                Ok(Action::Wrote)
            }
            Frame::Unit { .. } => Ok(Action::UnitEnded),
        }
    }

    fn advance(&mut self) -> Walked {
        match self.next_action()? {
            Action::Close(closer) => {
                self.walk.out.push_byte(closer)?;
                drop(self.walk.stack.pop());
                Ok(())
            }
            Action::UnitEnded => {
                if let Some(Frame::Unit { start }) = self.walk.stack.pop() {
                    let read_back = self.walk.out.len().saturating_sub(start);
                    self.walk.read_back_bytes = self
                        .walk
                        .read_back_bytes
                        .saturating_add(u64::try_from(read_back).unwrap_or(u64::MAX));
                }
                Ok(())
            }
            Action::Typed { node, value, depth } => self.begin(node, &value, depth),
            Action::Json { value, depth } => {
                self.count_value();
                self.begin_json(&value, depth)
            }
            Action::Wrote => Ok(()),
        }
    }

    /// Count one value begun: a credit of the budget, and work.
    fn count_value(&mut self) {
        self.credits = self.credits.saturating_add(1);
        self.walk.values_begun = self.walk.values_begun.saturating_add(1);
    }

    /// Begin the value of node `index`: write it, or push the frame of the
    /// container that holds it.
    fn begin(&mut self, index: usize, value: &Bound<'py, PyAny>, depth: usize) -> Walked {
        self.count_value();
        self.begin_node(index, value, depth)
    }

    /// Begin the value of node `index` without counting it: the caller
    /// counted it already.
    fn begin_node(&mut self, index: usize, value: &Bound<'py, PyAny>, depth: usize) -> Walked {
        let plan = self.plan;
        let Some(node) = plan.nodes.get(index) else {
            return Err(Stop::Python(PyRuntimeError::new_err(
                "the plan names a node that it does not hold",
            )));
        };
        match &node.kind {
            Kind::None => match value.is_none() {
                true => Ok(self.walk.out.push(b"null")?),
                false => self.fallback(index, value, depth),
            },
            Kind::Boolean => match value.cast_exact::<PyBool>() {
                Ok(flag) => Ok(push_bool(&mut self.walk.out, flag.is_true())?),
                Err(_) => self.fallback(index, value, depth),
            },
            Kind::Integer => match value.is_exact_instance_of::<PyInt>() {
                true => self.write_integer(value),
                false => self.fallback(index, value, depth),
            },
            Kind::Float => match value.cast_exact::<PyFloat>() {
                Ok(number) => Ok(push_float(&mut self.walk.out, number.value())?),
                Err(_) => self.fallback(index, value, depth),
            },
            Kind::Text => match value.cast_exact::<PyString>() {
                Ok(text) => self.begin_text(text),
                Err(_) => self.fallback(index, value, depth),
            },
            Kind::JsonValue => self.begin_json(value, depth),
            Kind::Unit => self.fallback(index, value, depth),
            Kind::List(item) => match value.cast_exact::<PyList>() {
                Ok(list) => self.open_list(list, Items::Typed(*item), depth),
                Err(_) => self.fallback(index, value, depth),
            },
            Kind::Tuple(items) => match value.cast_exact::<PyTuple>() {
                Ok(tuple) if tuple.len() == items.len() => self.open_tuple(index, tuple, depth),
                Ok(_) | Err(_) => self.fallback(index, value, depth),
            },
            Kind::TupleVariadic(_) => match value.cast_exact::<PyTuple>() {
                Ok(tuple) => self.open_tuple(index, tuple, depth),
                Err(_) => self.fallback(index, value, depth),
            },
            Kind::Dict(item) => match value.cast_exact::<PyDict>() {
                Ok(dict) => match str_keyed_entries(dict, KeyRule::ExactText) {
                    Some(entries) => self.open_dict(entries, Items::Typed(*item), depth),
                    None => self.fallback(index, value, depth),
                },
                Err(_) => self.fallback(index, value, depth),
            },
            Kind::Nullable(inner) => match value.is_none() {
                true => Ok(self.walk.out.push(b"null")?),
                false => self.begin_node(*inner, value, depth),
            },
            Kind::Literal(values) => match literal_matches(values, value)? {
                true => self.write_scalar(value),
                false => self.fallback(index, value, depth),
            },
            Kind::ScalarUnion(members) => self.write_scalar_union(index, *members, value, depth),
            Kind::Record(record) => match value.get_type().as_ptr() == record.class.as_ptr() {
                true => {
                    let fields = self.read_fields(record, value)?;
                    self.open_fields(index, fields, depth)
                }
                false => self.fallback(index, value, depth),
            },
            Kind::Tagged(tagged) => self.begin_tagged(index, tagged, value, depth),
        }
    }

    /// Pydantic for a position whose value the node does not write: the
    /// codec returns the checked dump, and the dump is written.
    fn fallback(&mut self, index: usize, value: &Bound<'py, PyAny>, depth: usize) -> Walked {
        let plan = self.plan;
        let Some(codec) = plan.nodes.get(index).and_then(|node| node.codec.as_ref()) else {
            // `Plan::from_description` gives every node that reaches this
            // call a codec, so this is a defect of the plan.
            return Err(Stop::Python(PyRuntimeError::new_err(
                "the plan has no codec for a node that needs one",
            )));
        };
        let codec = codec.bind(self.py);
        let measured: bool = codec.getattr("measured")?.extract()?;
        if measured {
            self.bracket.end()?;
        }
        let dumped = codec.call_method1("encode", (value, &self.bracket.spans));
        if measured {
            self.bracket.begin()?;
        }
        let dumped = match dumped {
            Ok(dumped) => dumped,
            Err(error) => {
                return Err(Stop::Unit {
                    error,
                    position: Position::default(),
                })
            }
        };
        self.walk.unit_calls += 1;
        self.credits = self.credits.saturating_add(self.budget.unit_weight);
        self.walk.stack.push(Frame::Unit {
            start: self.walk.out.len(),
        });
        self.begin_json(&dumped, depth)
    }

    fn write_integer(&mut self, value: &Bound<'py, PyAny>) -> Walked {
        if let Ok(number) = value.extract::<i64>() {
            return Ok(push_i64(&mut self.walk.out, number)?);
        }
        if let Ok(number) = value.extract::<u64>() {
            return Ok(push_u64(&mut self.walk.out, number)?);
        }
        // A larger integer is written by `int.__repr__`, as `json.dumps`
        // writes it: the base value of a subclass, and a refusal of a number
        // of more digits than the interpreter writes.
        let text = self
            .py
            .get_type::<PyInt>()
            .call_method1("__repr__", (value,))
            .map_err(|_| refused(WalkRefusal::IntegerDigits))?;
        let digits = text.cast::<PyString>().map_err(PyErr::from)?.to_str()?;
        Ok(self.walk.out.push(digits.as_bytes())?)
    }

    /// Begin a string. A string of at most `WIDE_CHUNK_CHARS` characters is
    /// written whole. A longer one is written in pieces, one piece for each
    /// turn of the walk, so the escape of one string does not hold the
    /// thread for its whole length, and the UTF-8 copy that CPython caches
    /// on a string is never made for the whole of a non-ASCII one.
    fn begin_text(&mut self, text: &Bound<'py, PyString>) -> Walked {
        let length = text.len()?;
        if length <= WIDE_CHUNK_CHARS {
            return write_text_whole(self.py, &mut self.walk.out, text);
        }
        let ascii = is_ascii(self.py, text)?;
        self.walk.out.push_byte(b'"')?;
        self.walk.stack.push(Frame::Text {
            string: text.clone().unbind(),
            length,
            written: 0,
            ascii,
        });
        Ok(())
    }

    fn write_scalar(&mut self, value: &Bound<'py, PyAny>) -> Walked {
        if let Ok(flag) = value.cast_exact::<PyBool>() {
            return Ok(push_bool(&mut self.walk.out, flag.is_true())?);
        }
        if value.is_exact_instance_of::<PyInt>() {
            return self.write_integer(value);
        }
        match value.cast_exact::<PyString>() {
            Ok(text) => write_text_whole(self.py, &mut self.walk.out, text),
            Err(_) => Err(refused(WalkRefusal::NotJsonNative)),
        }
    }

    fn write_scalar_union(
        &mut self,
        index: usize,
        members: ScalarMembers,
        value: &Bound<'py, PyAny>,
        depth: usize,
    ) -> Walked {
        if let Ok(flag) = value.cast_exact::<PyBool>() {
            return match members.boolean {
                true => Ok(push_bool(&mut self.walk.out, flag.is_true())?),
                false => self.fallback(index, value, depth),
            };
        }
        if value.is_exact_instance_of::<PyInt>() {
            return match members.integer {
                true => self.write_integer(value),
                false => self.fallback(index, value, depth),
            };
        }
        if let Ok(number) = value.cast_exact::<PyFloat>() {
            return match members.float {
                true => Ok(push_float(&mut self.walk.out, number.value())?),
                false => self.fallback(index, value, depth),
            };
        }
        match (value.cast_exact::<PyString>(), members.text) {
            (Ok(text), true) => self.begin_text(text),
            (Ok(_), false) | (Err(_), _) => self.fallback(index, value, depth),
        }
    }

    fn open_list(&mut self, list: &Bound<'py, PyList>, items: Items, depth: usize) -> Walked {
        let depth = enter(depth)?;
        self.walk.out.push_byte(b'[')?;
        self.walk.stack.push(Frame::List {
            list: list.clone().unbind(),
            count: list.len(),
            next: 0,
            items,
            depth,
            current: None,
        });
        Ok(())
    }

    fn open_tuple(&mut self, node: usize, tuple: &Bound<'py, PyTuple>, depth: usize) -> Walked {
        let depth = enter(depth)?;
        self.walk.out.push_byte(b'[')?;
        self.walk.stack.push(Frame::Tuple {
            tuple: tuple.clone().unbind(),
            length: tuple.len(),
            node,
            next: 0,
            depth,
            current: None,
        });
        Ok(())
    }

    fn open_dict(&mut self, entries: Vec<Entry>, items: Items, depth: usize) -> Walked {
        let depth = enter(depth)?;
        self.walk.out.push_byte(b'{')?;
        self.walk.stack.push(Frame::Dict {
            entries,
            written: 0,
            items,
            depth,
            current: None,
        });
        Ok(())
    }

    fn open_fields(&mut self, node: usize, fields: Vec<Py<PyAny>>, depth: usize) -> Walked {
        let depth = enter(depth)?;
        self.walk.out.push_byte(b'{')?;
        self.walk.stack.push(Frame::Fields {
            node,
            values: fields,
            next: 0,
            depth,
            current: None,
        });
        Ok(())
    }

    /// The declared fields of an instance, in declaration order, read in one
    /// step: no Python code runs between the first and the last. The vector
    /// holds the last field first.
    fn read_fields(
        &self,
        record: &Record,
        value: &Bound<'py, PyAny>,
    ) -> Result<Vec<Py<PyAny>>, Stop> {
        let mut fields = Vec::with_capacity(record.fields.len());
        match record.access {
            FieldAccess::InstanceDict => {
                let dict = instance_dict(value)?;
                for field in &record.fields {
                    match dict.get_item(field.key.bind(self.py))? {
                        Some(held) => fields.push(held.unbind()),
                        None => {
                            return Err(refused(WalkRefusal::MissingField)
                                .within(|| Segment::Field(field.name.clone())))
                        }
                    }
                }
            }
            FieldAccess::Slots => {
                for field in &record.fields {
                    let held = slot_value(value, field.key.bind(self.py))
                        .map_err(|stop| stop.within(|| Segment::Field(field.name.clone())))?;
                    fields.push(held.unbind());
                }
            }
        }
        fields.reverse();
        Ok(fields)
    }

    /// A tagged union. The tag of the value (the discriminator field of the
    /// record of its exact class) names a choice, as it does for pydantic.
    /// The value is written as that record when it is an exact instance of
    /// the class of that choice. Any other value is the codec's: a value
    /// whose class is no choice, a tag that no choice holds, and a value of
    /// another class than the one its tag names (a subclass of a choice).
    fn begin_tagged(
        &mut self,
        index: usize,
        tagged: &Tagged,
        value: &Bound<'py, PyAny>,
        depth: usize,
    ) -> Walked {
        let plan = self.plan;
        let class = value.get_type();
        let Some(choice) = tagged
            .choices
            .iter()
            .find(|choice| choice.class.as_ptr() == class.as_ptr())
        else {
            return self.fallback(index, value, depth);
        };
        let Some(Kind::Record(record)) = plan.nodes.get(choice.record).map(|node| &node.kind)
        else {
            return self.fallback(index, value, depth);
        };
        let fields = self.read_fields(record, value)?;
        // `fields` holds the last field first.
        let named = match fields
            .len()
            .checked_sub(1 + choice.discriminator_field)
            .and_then(|position| fields.get(position))
        {
            Some(tag) => tag_names(&tagged.choices, tag.bind(self.py))?,
            None => None,
        };
        match named {
            Some(named) if named.class.as_ptr() == class.as_ptr() => {
                self.open_fields(choice.record, fields, depth)
            }
            Some(_) | None => self.fallback(index, value, depth),
        }
    }

    /// Begin a value shaped like JSON: what a position of `JsonValue` holds,
    /// and what a codec returns. The check is the fence of `JsonValue`
    /// (`isinstance`): an `int`, `float` or `str` subclass (an `IntEnum`
    /// member) is written as its base value, as `json.dumps` writes it, and
    /// a list or dict subclass as a list or dict. Any other value is
    /// refused: `bytes`, `Decimal`, a tuple, a set.
    fn begin_json(&mut self, value: &Bound<'py, PyAny>, depth: usize) -> Walked {
        if value.is_none() {
            return Ok(self.walk.out.push(b"null")?);
        }
        if let Ok(flag) = value.cast_exact::<PyBool>() {
            return Ok(push_bool(&mut self.walk.out, flag.is_true())?);
        }
        if value.is_instance_of::<PyInt>() {
            return self.write_integer(value);
        }
        if let Ok(number) = value.cast::<PyFloat>() {
            return Ok(push_float(&mut self.walk.out, number.value())?);
        }
        if let Ok(text) = value.cast::<PyString>() {
            return self.begin_text(text);
        }
        if let Ok(list) = value.cast::<PyList>() {
            return self.open_list(list, Items::Json, depth);
        }
        if let Ok(dict) = value.cast::<PyDict>() {
            let Some(entries) = str_keyed_entries(dict, KeyRule::AnyText) else {
                return Err(refused(WalkRefusal::NotJsonNative));
            };
            return self.open_dict(entries, Items::Json, depth);
        }
        Err(refused(WalkRefusal::NotJsonNative))
    }
}

/// The action for the next element of a container whose items are `items`.
fn element<'py>(items: Items, value: Bound<'py, PyAny>, depth: usize) -> Result<Action<'py>, Stop> {
    Ok(match items {
        Items::Typed(node) => Action::Typed { node, value, depth },
        Items::Json => Action::Json { value, depth },
    })
}

/// Whether the frame closes at its next advance, whatever the budget.
fn is_exhausted(frame: &Frame) -> bool {
    match frame {
        Frame::List { next, count, .. } => next == count,
        Frame::Tuple { length, next, .. } => next == length,
        Frame::Dict { entries, .. } => entries.is_empty(),
        Frame::Fields { values, .. } => values.is_empty(),
        Frame::Text {
            length, written, ..
        } => written == length,
        Frame::Unit { .. } => true,
    }
}

/// Whether `text` is ASCII, by `str.isascii` of the base type: a `str`
/// subclass cannot run its own code here.
fn is_ascii(py: Python<'_>, text: &Bound<'_, PyString>) -> PyResult<bool> {
    py.get_type::<PyString>()
        .call_method1("isascii", (text,))?
        .extract()
}

/// Write a string whole, between quotes. A wide string is converted piece by
/// piece (`write_wide_piece`).
fn write_text_whole(py: Python<'_>, out: &mut OutputBlocks, text: &Bound<'_, PyString>) -> Walked {
    out.push_byte(b'"')?;
    let length = text.len()?;
    let whole = length <= WIDE_CHUNK_CHARS || is_ascii(py, text)?;
    match whole {
        true => {
            let content = text
                .to_str()
                .map_err(|_| refused(WalkRefusal::LoneSurrogate))?;
            push_escaped(out, content)?;
        }
        false => {
            let mut start = 0;
            while start < length {
                let end = (start + WIDE_CHUNK_CHARS).min(length);
                write_wide_piece(py, out, text, start, end)?;
                start = end;
            }
        }
    }
    Ok(out.push_byte(b'"')?)
}

/// Write the characters `start..end` of a non-ASCII string: the piece is
/// converted to UTF-8 on its own, so CPython caches no UTF-8 of the whole
/// string.
fn write_wide_piece(
    py: Python<'_>,
    out: &mut OutputBlocks,
    text: &Bound<'_, PyString>,
    start: usize,
    end: usize,
) -> Walked {
    // SAFETY: `text` is a live `str` and the range is inside it. The call
    // returns a new reference, or null with an exception set.
    let raw = unsafe { ffi::PyUnicode_Substring(text.as_ptr(), ssize(start)?, ssize(end)?) };
    // SAFETY: `raw` is a new reference or null, as above.
    let piece = unsafe { Bound::from_owned_ptr_or_err(py, raw) }?
        .cast_into::<PyString>()
        .map_err(PyErr::from)?;
    let content = piece
        .to_str()
        .map_err(|_| refused(WalkRefusal::LoneSurrogate))?;
    Ok(push_escaped(out, content)?)
}

/// Write a dict key and its colon.
fn write_key(py: Python<'_>, out: &mut OutputBlocks, key: &Bound<'_, PyString>) -> Walked {
    if is_reserved_key(key)? {
        return Err(refused(WalkRefusal::ReservedKey));
    }
    write_text_whole(py, out, key)?;
    Ok(out.push_byte(b':')?)
}

#[cfg(test)]
mod position_tests {
    use super::{Position, Segment, CUT_MARKER, MAX_POSITION_CHARS, MAX_SEGMENT_CHARS};

    /// A position from the outside in (the order of a path), stored
    /// innermost first as a stop collects it.
    fn position_of(outer_to_inner: Vec<Segment>) -> Position {
        Position(outer_to_inner.into_iter().rev().collect())
    }

    #[test]
    fn a_path_that_fits_is_written_whole() {
        let position = position_of(vec![
            Segment::Field("rows".into()),
            Segment::Index(3),
            Segment::Key("k".into()),
            Segment::Field("price".into()),
        ]);

        assert_eq!(position.text(), "$.rows[3]['k'].price");
    }

    #[test]
    fn a_field_name_over_the_segment_bound_is_cut_with_the_marker() {
        let name = "f".repeat(MAX_SEGMENT_CHARS + 1);

        let text = position_of(vec![Segment::Field(name)]).text();

        assert_eq!(
            text,
            format!("$.{}{CUT_MARKER}", "f".repeat(MAX_SEGMENT_CHARS))
        );
    }

    #[test]
    fn a_field_name_at_the_segment_bound_is_not_cut() {
        let name = "f".repeat(MAX_SEGMENT_CHARS);

        let text = position_of(vec![Segment::Field(name.clone())]).text();

        assert_eq!(text, format!("$.{name}"));
    }

    #[test]
    fn a_path_over_the_total_bound_drops_the_outer_steps_and_keeps_the_last() {
        let mut steps: Vec<Segment> = (0..200)
            .map(|number| Segment::Key(format!("{number:0>40}")))
            .collect();
        steps.push(Segment::Field("price".into()));

        let text = position_of(steps).text();

        assert!(text.chars().count() <= MAX_POSITION_CHARS, "{}", text.len());
        assert!(text.starts_with(&format!("${CUT_MARKER}[")), "{text}");
        assert!(text.ends_with(".price"), "{text}");
    }

    #[test]
    fn a_path_at_the_total_bound_is_not_cut() {
        // `$` and four steps of `['` + 58 characters + `']` would pass the
        // bound; build steps that total it exactly.
        let step = Segment::Index(1);
        let steps = vec![step; (MAX_POSITION_CHARS - 1) / 3];

        let text = position_of(steps).text();

        assert_eq!(text.chars().count(), 1 + 3 * ((MAX_POSITION_CHARS - 1) / 3));
        assert!(!text.contains(CUT_MARKER), "{text}");
    }
}
