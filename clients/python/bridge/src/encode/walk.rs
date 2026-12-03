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
//! The walk runs in one step, on the calling thread, with the GIL held. It
//! reads a `dict` and the fields of a record whole before it writes the
//! first of them, so a key is never written twice.
//!
//! A stop that names a value (a refusal, a codec that raised) collects the
//! path to the value while it unwinds, so the walk keeps no path on the way
//! down: the position costs nothing for a value that is written.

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

/// The characters of a string that the walk converts to UTF-8 in one piece.
/// A string longer than this is converted piece by piece, so the UTF-8 copy
/// of it is never built whole (four bytes at most per character).
const WIDE_CHUNK_CHARS: usize = BLOCK_BYTES / 4;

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

/// The span of the work of horsies that the watchdog of the loop does not
/// charge to the task. It is open while the walk runs, and shut around a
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

pub(super) struct Walker<'a, 'py> {
    py: Python<'py>,
    plan: &'a Plan,
    out: OutputBlocks,
    bracket: Bracket<'py>,
    unit_calls: u64,
}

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

/// The entries of a dict whose keys all have the type that `rule` allows,
/// read in one step with no Python code (`PyDict_Next`), into one vector of
/// the size of the dict; None when a key has another type.
pub(super) fn str_keyed_entries<'py>(
    dict: &Bound<'py, PyDict>,
    rule: KeyRule,
) -> Option<Vec<(Bound<'py, PyString>, Bound<'py, PyAny>)>> {
    let mut entries = Vec::with_capacity(dict.len());
    for (key, item) in dict.iter() {
        let text = match rule {
            KeyRule::ExactText => key.cast_into_exact::<PyString>().ok()?,
            KeyRule::AnyText => key.cast_into::<PyString>().ok()?,
        };
        entries.push((text, item));
    }
    Some(entries)
}

/// The first `MAX_SEGMENT_CHARS + 1` characters of a dict key, for a
/// position (one more than a step shows, so a longer key is known to be cut).
/// Only the head is converted, so a long key is not copied whole.
fn key_label(key: &Bound<'_, PyString>) -> String {
    let length = key.len().unwrap_or(0).min(MAX_SEGMENT_CHARS + 1);
    let Ok(count) = ssize(length) else {
        return String::new();
    };
    // SAFETY: `key` is a live `str`; the range is inside it. The call
    // returns a new reference, or null with an exception set.
    let raw = unsafe { ffi::PyUnicode_Substring(key.as_ptr(), 0, count) };
    // SAFETY: `raw` is a new reference or null, as above.
    match unsafe { Bound::from_owned_ptr_or_err(key.py(), raw) } {
        Ok(head) => match head.cast_into::<PyString>() {
            Ok(head) => head.to_string_lossy().into_owned(),
            Err(_) => String::new(),
        },
        Err(_) => String::new(),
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

impl<'a, 'py> Walker<'a, 'py> {
    pub(super) fn new(
        py: Python<'py>,
        plan: &'a Plan,
        spans: Bound<'py, PyAny>,
        bound: usize,
    ) -> Self {
        Self {
            py,
            plan,
            out: OutputBlocks::new(bound),
            bracket: Bracket { spans, open: None },
            unit_calls: 0,
        }
    }

    /// Write the envelope of the ok `value`. The span of horsies is open
    /// for the walk, and shut around each codec that can run task code.
    pub(super) fn encode(mut self, value: &Bound<'py, PyAny>) -> Result<Written, Stop> {
        self.bracket.begin()?;
        let walked = self.write_envelope(value);
        let closed = self.bracket.end();
        walked?;
        closed?;
        let byte_count = self.out.len();
        Ok(Written {
            blocks: self.out.into_blocks(),
            byte_count,
            unit_calls: self.unit_calls,
        })
    }

    fn write_envelope(&mut self, value: &Bound<'py, PyAny>) -> Walked {
        self.out.push(ENVELOPE_HEAD)?;
        self.walk(self.plan.root, value, 0)?;
        self.out.push(ENVELOPE_TAIL)?;
        Ok(())
    }

    fn walk(&mut self, index: usize, value: &Bound<'py, PyAny>, depth: usize) -> Walked {
        let plan = self.plan;
        let Some(node) = plan.nodes.get(index) else {
            return Err(Stop::Python(PyRuntimeError::new_err(
                "the plan names a node that it does not hold",
            )));
        };
        match &node.kind {
            Kind::None => match value.is_none() {
                true => Ok(self.out.push(b"null")?),
                false => self.fallback(index, value, depth),
            },
            Kind::Boolean => match value.cast_exact::<PyBool>() {
                Ok(flag) => Ok(push_bool(&mut self.out, flag.is_true())?),
                Err(_) => self.fallback(index, value, depth),
            },
            Kind::Integer => match value.is_exact_instance_of::<PyInt>() {
                true => self.write_integer(value),
                false => self.fallback(index, value, depth),
            },
            Kind::Float => match value.cast_exact::<PyFloat>() {
                Ok(number) => Ok(push_float(&mut self.out, number.value())?),
                Err(_) => self.fallback(index, value, depth),
            },
            Kind::Text => match value.cast_exact::<PyString>() {
                Ok(text) => self.write_text(text),
                Err(_) => self.fallback(index, value, depth),
            },
            Kind::JsonValue => self.write_json_value(value, depth),
            Kind::Unit => self.fallback(index, value, depth),
            Kind::List(item) => match value.cast_exact::<PyList>() {
                Ok(list) => self.write_list(*item, list, depth),
                Err(_) => self.fallback(index, value, depth),
            },
            Kind::Tuple(items) => match value.cast_exact::<PyTuple>() {
                Ok(tuple) if tuple.len() == items.len() => {
                    self.write_tuple(&TupleItems::Each(items), tuple, depth)
                }
                Ok(_) | Err(_) => self.fallback(index, value, depth),
            },
            Kind::TupleVariadic(item) => match value.cast_exact::<PyTuple>() {
                Ok(tuple) => self.write_tuple(&TupleItems::All(*item), tuple, depth),
                Err(_) => self.fallback(index, value, depth),
            },
            Kind::Dict(item) => match value.cast_exact::<PyDict>() {
                Ok(dict) => match str_keyed_entries(dict, KeyRule::ExactText) {
                    Some(entries) => self.write_dict(*item, &entries, depth),
                    None => self.fallback(index, value, depth),
                },
                Err(_) => self.fallback(index, value, depth),
            },
            Kind::Nullable(inner) => match value.is_none() {
                true => Ok(self.out.push(b"null")?),
                false => self.walk(*inner, value, depth),
            },
            Kind::Literal(values) => match literal_matches(values, value)? {
                true => self.write_scalar(value),
                false => self.fallback(index, value, depth),
            },
            Kind::ScalarUnion(members) => self.write_scalar_union(index, *members, value, depth),
            Kind::Record(record) => match value.get_type().as_ptr() == record.class.as_ptr() {
                true => {
                    let fields = self.read_fields(record, value)?;
                    self.write_fields(record, &fields, depth)
                }
                false => self.fallback(index, value, depth),
            },
            Kind::Tagged(tagged) => self.write_tagged(index, tagged, value, depth),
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
        self.unit_calls += 1;
        self.write_json_value(&dumped, depth)
    }

    fn write_integer(&mut self, value: &Bound<'py, PyAny>) -> Walked {
        if let Ok(number) = value.extract::<i64>() {
            return Ok(push_i64(&mut self.out, number)?);
        }
        if let Ok(number) = value.extract::<u64>() {
            return Ok(push_u64(&mut self.out, number)?);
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
        Ok(self.out.push(digits.as_bytes())?)
    }

    /// Write a string, between quotes. A string of at most
    /// `WIDE_CHUNK_CHARS` characters is converted whole; a longer ASCII
    /// string is read in place; a longer string with other characters is
    /// converted piece by piece, so the UTF-8 copy that CPython caches on
    /// the string is never made for the whole of it.
    fn write_text(&mut self, text: &Bound<'py, PyString>) -> Walked {
        self.out.push_byte(b'"')?;
        let length = text.len()?;
        let whole = length <= WIDE_CHUNK_CHARS || self.is_ascii(text)?;
        match whole {
            true => {
                let content = text
                    .to_str()
                    .map_err(|_| refused(WalkRefusal::LoneSurrogate))?;
                push_escaped(&mut self.out, content)?;
            }
            false => self.write_wide_text(text, length)?,
        }
        Ok(self.out.push_byte(b'"')?)
    }

    /// Whether `text` is ASCII, by `str.isascii` of the base type: a `str`
    /// subclass cannot run its own code here.
    fn is_ascii(&self, text: &Bound<'py, PyString>) -> PyResult<bool> {
        self.py
            .get_type::<PyString>()
            .call_method1("isascii", (text,))?
            .extract()
    }

    fn write_wide_text(&mut self, text: &Bound<'py, PyString>, length: usize) -> Walked {
        let mut start = 0;
        while start < length {
            let end = (start + WIDE_CHUNK_CHARS).min(length);
            // SAFETY: `text` is a live `str` and the range is inside it. The
            // call returns a new reference, or null with an exception set.
            let raw =
                unsafe { ffi::PyUnicode_Substring(text.as_ptr(), ssize(start)?, ssize(end)?) };
            // SAFETY: `raw` is a new reference or null, as above.
            let piece = unsafe { Bound::from_owned_ptr_or_err(self.py, raw) }?
                .cast_into::<PyString>()
                .map_err(PyErr::from)?;
            let content = piece
                .to_str()
                .map_err(|_| refused(WalkRefusal::LoneSurrogate))?;
            push_escaped(&mut self.out, content)?;
            start = end;
        }
        Ok(())
    }

    /// Write a dict key and its colon. A stop is placed at the key.
    fn write_key(&mut self, key: &Bound<'py, PyString>) -> Walked {
        let written = self.write_key_text(key);
        written.map_err(|stop| stop.within(|| Segment::Key(key_label(key))))
    }

    fn write_key_text(&mut self, key: &Bound<'py, PyString>) -> Walked {
        if is_reserved_key(key)? {
            return Err(refused(WalkRefusal::ReservedKey));
        }
        self.write_text(key)?;
        Ok(self.out.push_byte(b':')?)
    }

    fn write_scalar(&mut self, value: &Bound<'py, PyAny>) -> Walked {
        if let Ok(flag) = value.cast_exact::<PyBool>() {
            return Ok(push_bool(&mut self.out, flag.is_true())?);
        }
        if value.is_exact_instance_of::<PyInt>() {
            return self.write_integer(value);
        }
        match value.cast_exact::<PyString>() {
            Ok(text) => self.write_text(text),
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
                true => Ok(push_bool(&mut self.out, flag.is_true())?),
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
                true => Ok(push_float(&mut self.out, number.value())?),
                false => self.fallback(index, value, depth),
            };
        }
        match (value.cast_exact::<PyString>(), members.text) {
            (Ok(text), true) => self.write_text(text),
            (Ok(_), false) | (Err(_), _) => self.fallback(index, value, depth),
        }
    }

    fn write_list(&mut self, item: usize, list: &Bound<'py, PyList>, depth: usize) -> Walked {
        let depth = enter(depth)?;
        let count = list.len();
        self.out.push_byte(b'[')?;
        for position in 0..count {
            // Code that ran in a codec can have changed the list. Items that
            // were read stay valid: the walk holds a reference to each.
            if list.len() != count {
                return Err(refused(WalkRefusal::ChangedWhileWalked));
            }
            if position > 0 {
                self.out.push_byte(b',')?;
            }
            let element = list.get_item(position)?;
            self.walk(item, &element, depth)
                .map_err(|stop| stop.within(|| Segment::Index(position)))?;
        }
        Ok(self.out.push_byte(b']')?)
    }

    fn write_tuple(
        &mut self,
        items: &TupleItems<'_>,
        tuple: &Bound<'py, PyTuple>,
        depth: usize,
    ) -> Walked {
        let depth = enter(depth)?;
        self.out.push_byte(b'[')?;
        for position in 0..tuple.len() {
            if position > 0 {
                self.out.push_byte(b',')?;
            }
            let node = match items {
                TupleItems::All(node) => Some(*node),
                TupleItems::Each(nodes) => nodes.get(position).copied(),
            };
            let Some(node) = node else {
                return Err(Stop::Python(PyRuntimeError::new_err(
                    "a tuple is longer than its plan",
                )));
            };
            self.walk(node, &tuple.get_item(position)?, depth)
                .map_err(|stop| stop.within(|| Segment::Index(position)))?;
        }
        Ok(self.out.push_byte(b']')?)
    }

    fn write_dict(
        &mut self,
        item: usize,
        entries: &[(Bound<'py, PyString>, Bound<'py, PyAny>)],
        depth: usize,
    ) -> Walked {
        let depth = enter(depth)?;
        self.out.push_byte(b'{')?;
        for (position, (key, element)) in entries.iter().enumerate() {
            if position > 0 {
                self.out.push_byte(b',')?;
            }
            self.write_key(key)?;
            self.walk(item, element, depth)
                .map_err(|stop| stop.within(|| Segment::Key(key_label(key))))?;
        }
        Ok(self.out.push_byte(b'}')?)
    }

    /// The declared fields of an instance, in declaration order, read in one
    /// step: no Python code runs between the first and the last.
    fn read_fields(
        &self,
        record: &Record,
        value: &Bound<'py, PyAny>,
    ) -> Result<Vec<Bound<'py, PyAny>>, Stop> {
        let mut fields = Vec::with_capacity(record.fields.len());
        match record.access {
            FieldAccess::InstanceDict => {
                let dict = instance_dict(value)?;
                for field in &record.fields {
                    match dict.get_item(field.key.bind(self.py))? {
                        Some(held) => fields.push(held),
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
                    fields.push(held);
                }
            }
        }
        Ok(fields)
    }

    fn write_fields(
        &mut self,
        record: &Record,
        values: &[Bound<'py, PyAny>],
        depth: usize,
    ) -> Walked {
        let depth = enter(depth)?;
        self.out.push_byte(b'{')?;
        for (position, (field, held)) in record.fields.iter().zip(values).enumerate() {
            if position > 0 {
                self.out.push_byte(b',')?;
            }
            self.out.push_byte(b'"')?;
            push_escaped(&mut self.out, &field.name)?;
            self.out.push(b"\":")?;
            self.walk(field.node, held, depth)
                .map_err(|stop| stop.within(|| Segment::Field(field.name.clone())))?;
        }
        Ok(self.out.push_byte(b'}')?)
    }

    /// A tagged union. The tag of the value (the discriminator field of the
    /// record of its exact class) names a choice, as it does for pydantic.
    /// The value is written as that record when it is an exact instance of
    /// the class of that choice. Any other value is the codec's: a value
    /// whose class is no choice, a tag that no choice holds, and a value of
    /// another class than the one its tag names (a subclass of a choice).
    fn write_tagged(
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
        let named = match fields.get(choice.discriminator_field) {
            Some(tag) => tag_names(&tagged.choices, tag)?,
            None => None,
        };
        match named {
            Some(named) if named.class.as_ptr() == class.as_ptr() => {
                self.write_fields(record, &fields, depth)
            }
            Some(_) | None => self.fallback(index, value, depth),
        }
    }

    /// A value shaped like JSON: what a position of `JsonValue` holds, and
    /// what a codec returns. The check is the fence of `JsonValue`
    /// (`isinstance`): an `int`, `float` or `str` subclass (an `IntEnum`
    /// member) is written as its base value, as `json.dumps` writes it, and
    /// a list or dict subclass as a list or dict. Any other value is
    /// refused: `bytes`, `Decimal`, a tuple, a set.
    fn write_json_value(&mut self, value: &Bound<'py, PyAny>, depth: usize) -> Walked {
        if value.is_none() {
            return Ok(self.out.push(b"null")?);
        }
        if let Ok(flag) = value.cast_exact::<PyBool>() {
            return Ok(push_bool(&mut self.out, flag.is_true())?);
        }
        if value.is_instance_of::<PyInt>() {
            return self.write_integer(value);
        }
        if let Ok(number) = value.cast::<PyFloat>() {
            return Ok(push_float(&mut self.out, number.value())?);
        }
        if let Ok(text) = value.cast::<PyString>() {
            return self.write_text(text);
        }
        if let Ok(list) = value.cast::<PyList>() {
            return self.write_json_list(list, depth);
        }
        if let Ok(dict) = value.cast::<PyDict>() {
            let Some(entries) = str_keyed_entries(dict, KeyRule::AnyText) else {
                return Err(refused(WalkRefusal::NotJsonNative));
            };
            return self.write_json_dict(&entries, depth);
        }
        Err(refused(WalkRefusal::NotJsonNative))
    }

    fn write_json_list(&mut self, list: &Bound<'py, PyList>, depth: usize) -> Walked {
        let depth = enter(depth)?;
        let count = list.len();
        self.out.push_byte(b'[')?;
        for position in 0..count {
            if list.len() != count {
                return Err(refused(WalkRefusal::ChangedWhileWalked));
            }
            if position > 0 {
                self.out.push_byte(b',')?;
            }
            self.write_json_value(&list.get_item(position)?, depth)
                .map_err(|stop| stop.within(|| Segment::Index(position)))?;
        }
        Ok(self.out.push_byte(b']')?)
    }

    fn write_json_dict(
        &mut self,
        entries: &[(Bound<'py, PyString>, Bound<'py, PyAny>)],
        depth: usize,
    ) -> Walked {
        let depth = enter(depth)?;
        self.out.push_byte(b'{')?;
        for (position, (key, element)) in entries.iter().enumerate() {
            if position > 0 {
                self.out.push_byte(b',')?;
            }
            self.write_key(key)?;
            self.write_json_value(element, depth)
                .map_err(|stop| stop.within(|| Segment::Key(key_label(key))))?;
        }
        Ok(self.out.push_byte(b'}')?)
    }
}

/// The nodes of the items of a tuple: one node for all (a variadic tuple),
/// or one node for each position.
enum TupleItems<'p> {
    All(usize),
    Each(&'p [usize]),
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
