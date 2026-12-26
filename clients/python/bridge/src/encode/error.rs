//! Structured failure types of the native Rust codec walk.
//!
//! Every refusal produces an exact `horsies.core.codec_failures` dataclass via
//! cached class references in `CodecHelpers`, preserving exact path formatting
//! (`order.lines[2].price`, `prices[entry 2]`, `[key of entry 1]`) and never
//! putting any user string, number, mapping key, or extra attribute name into
//! any error text.

use pyo3::prelude::*;

use super::plan::CodecHelpers;

/// One segment along the path from the root value to a failing child.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PathSeg {
    /// A declared field name of a record (`order`, `price`).
    Field(String),
    /// An item index of a sequence (`[2]`).
    Index(usize),
    /// An entry position in a mapping or an undeclared record member (`[entry 2]`).
    Entry(usize),
    /// A key position in a mapping (`[key of entry 2]`).
    KeyOfEntry(usize),
}

impl PathSeg {
    fn format_segment(&self) -> String {
        match self {
            Self::Field(name) => name.clone(),
            Self::Index(i) => format!("[{i}]"),
            Self::Entry(i) => format!("[entry {i}]"),
            Self::KeyOfEntry(i) => format!("[key of entry {i}]"),
        }
    }
}

/// Format a path slice matching `codec_failures.path_under` exactly.
pub(super) fn format_path(segments: &[PathSeg]) -> String {
    let mut out = String::new();
    for seg in segments {
        let piece = seg.format_segment();
        if out.is_empty() {
            out.push_str(&piece);
        } else if piece.starts_with('[') {
            out.push_str(&piece);
        } else {
            out.push('.');
            out.push_str(&piece);
        }
    }
    out
}

/// Format a path prefix under `parent` matching `codec_failures.path_under`.
pub(super) fn path_under(parent: &str, path: &str) -> String {
    if path.is_empty() {
        return parent.to_owned();
    }
    if path.starts_with('[') {
        format!("{parent}{path}")
    } else {
        format!("{parent}.{path}")
    }
}

/// Failure raised or returned by the native walk.
#[derive(Debug)]
pub(super) enum WalkError {
    /// A structured codec failure (`EncodeFailure` or `DecodeFailure`) returned
    /// as `Err(failure)` to Python (not raised).
    Failure(WalkFailure),
    /// A Python exception that must propagate directly (`GraphBuildMistake` on
    /// `NodeBindingPlaceholder`, `HorsiesDefect`, or an exception raised by a
    /// user property/attribute getter).
    Py(PyErr),
}

impl From<PyErr> for WalkError {
    fn from(err: PyErr) -> Self {
        Self::Py(err)
    }
}

impl From<WalkFailure> for WalkError {
    fn from(failure: WalkFailure) -> Self {
        Self::Failure(failure)
    }
}

/// Whether a failure belongs to the encode phase or the declared-type check
/// phase (used by `encode_as_declared` / `_encode_task_result` to choose the
/// exact refusal wording).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FailurePhase {
    Encode,
    Decode,
}

#[derive(Debug, Clone)]
pub(super) struct WalkFailure {
    pub(super) phase: FailurePhase,
    pub(super) path: String,
    pub(super) kind: FailureKind,
}

#[derive(Debug, Clone)]
pub(super) enum FailureKind {
    // --- Encode failures ---
    TypeCannotCrossWire { type_name: String },
    NumberNotFinite { kind: &'static str },
    DatetimeNotTimezoneAware,
    DatetimeOutsideUtcYears,
    NestingTooDeep { limit: usize },
    ObjectKeyNotText { key_type: String },
    CoreRefusedValue { detail: String },
    OverBound { limit: usize },

    // --- Shared (encode or decode) ---
    MemberNotInType,

    // --- Decode failures ---
    BytesNotJson { detail: String },
    TextNotUtf8 { offset: usize },
    WrongJsonKind { expected: String, found: String },
    MemberMissing { owner: String, member: String },
    ValueRefused { target: String, detail: String },
    NoUnionBranch { found: String, tried: Vec<String> },
    ErrorCodeNotDeclared { code: String },
    /// Pre-built Python failure instance from a delegated Python reader
    /// (e.g. `RunEndHookInput`, `StepEndHookInput`, `NodeOutcome`, aliased pydantic).
    Prebuilt {
        is_encode: bool,
        py_failure: std::sync::Arc<Py<PyAny>>,
        problem_text: String,
    },
}

impl WalkFailure {
    pub(super) fn encode(kind: FailureKind) -> Self {
        Self {
            phase: FailurePhase::Encode,
            path: String::new(),
            kind,
        }
    }

    pub(super) fn decode(kind: FailureKind) -> Self {
        Self {
            phase: FailurePhase::Decode,
            path: String::new(),
            kind,
        }
    }

    pub(super) fn with_path(mut self, segments: &[PathSeg]) -> Self {
        if !segments.is_empty() {
            let prefix = format_path(segments);
            self.path = if self.path.is_empty() {
                prefix
            } else {
                path_under(&prefix, &self.path)
            };
        }
        self
    }

    pub(super) fn under(mut self, parent: &str) -> Self {
        if self.has_place() {
            self.path = path_under(parent, &self.path);
        }
        self
    }

    fn has_place(&self) -> bool {
        !matches!(
            self.kind,
            FailureKind::NestingTooDeep { .. }
                | FailureKind::OverBound { .. }
                | FailureKind::BytesNotJson { .. }
                | FailureKind::TextNotUtf8 { .. }
        )
    }

    /// Format the exact `failure.message` string (used inside `NoUnionBranch.tried`).
    pub(super) fn message(&self) -> String {
        let problem = self.problem();
        if self.has_place() && !self.path.is_empty() {
            format!("{}: {problem}", self.path)
        } else {
            problem
        }
    }

    pub(super) fn problem(&self) -> String {
        match &self.kind {
            FailureKind::TypeCannotCrossWire { type_name } => {
                format!("value of type {type_name} cannot cross the wire")
            }
            FailureKind::NumberNotFinite { kind } => {
                format!("non-finite {kind} is not allowed")
            }
            FailureKind::DatetimeNotTimezoneAware => {
                "naive datetime is not allowed on wire; use timezone-aware datetime".to_owned()
            }
            FailureKind::DatetimeOutsideUtcYears => {
                "the datetime is outside the years 1 to 9999 in UTC".to_owned()
            }
            FailureKind::NestingTooDeep { limit } => {
                format!("value nesting depth exceeds {limit}")
            }
            FailureKind::ObjectKeyNotText { key_type } => {
                format!("JSON object key must be str, got {key_type}")
            }
            FailureKind::CoreRefusedValue { detail } => detail.clone(),
            FailureKind::OverBound { limit } => {
                format!("encoded value exceeds limit of {limit} bytes")
            }
            FailureKind::MemberNotInType => {
                "the member is not named by its type, so it would be dropped".to_owned()
            }
            FailureKind::BytesNotJson { detail } => format!("invalid JSON bytes: {detail}"),
            FailureKind::TextNotUtf8 { offset } => {
                format!("stored text is not UTF-8: byte {offset} does not start a valid sequence")
            }
            FailureKind::WrongJsonKind { expected, found } => {
                format!("expected {expected}, got {found}")
            }
            FailureKind::MemberMissing { owner, member } => {
                format!("{owner} missing required member {}", py_single_quote(member))
            }
            FailureKind::ValueRefused { detail, .. } => detail.clone(),
            FailureKind::NoUnionBranch { found, tried } => {
                format!("no union branch matched {found}: {}", tried.join("; "))
            }
            FailureKind::ErrorCodeNotDeclared { code } => {
                format!(
                    "the stored error code {} is not declared by the definition of this reader",
                    py_single_quote(code)
                )
            }
            FailureKind::Prebuilt { problem_text, .. } => problem_text.clone(),
        }
    }

    /// Construct the exact Python `codec_failures` dataclass instance.
    pub(super) fn to_py_failure<'py>(
        &self,
        py: Python<'py>,
        helpers: &CodecHelpers,
    ) -> PyResult<Bound<'py, PyAny>> {
        let path = self.path.as_str();
        let kw = pyo3::types::PyDict::new(py);
        match &self.kind {
            FailureKind::TypeCannotCrossWire { type_name } => {
                kw.set_item("path", path)?;
                helpers
                    .f_type_cannot_cross_wire
                    .bind(py)
                    .call((type_name.as_str(),), Some(&kw))
            }
            FailureKind::NumberNotFinite { kind } => {
                kw.set_item("path", path)?;
                helpers
                    .f_number_not_finite
                    .bind(py)
                    .call((*kind,), Some(&kw))
            }
            FailureKind::DatetimeNotTimezoneAware => {
                kw.set_item("path", path)?;
                helpers
                    .f_datetime_not_tz
                    .bind(py)
                    .call((), Some(&kw))
            }
            FailureKind::DatetimeOutsideUtcYears => {
                kw.set_item("path", path)?;
                helpers
                    .f_datetime_outside_utc
                    .bind(py)
                    .call((), Some(&kw))
            }
            FailureKind::NestingTooDeep { limit } => {
                helpers.f_nesting_too_deep.bind(py).call1((*limit,))
            }
            FailureKind::ObjectKeyNotText { key_type } => {
                kw.set_item("path", path)?;
                helpers
                    .f_object_key_not_text
                    .bind(py)
                    .call((key_type.as_str(),), Some(&kw))
            }
            FailureKind::CoreRefusedValue { detail } => {
                kw.set_item("path", path)?;
                helpers
                    .f_core_refused_value
                    .bind(py)
                    .call((detail.as_str(),), Some(&kw))
            }
            FailureKind::OverBound { limit } => {
                // `CoreRefusedValue` with exact text for `STORED_VALUE_MAXIMUM`
                // (or `OverBound` tag handled by caller when custom limit set).
                kw.set_item("path", path)?;
                let detail = if *limit == horsies_core::values::STORED_VALUE_MAXIMUM {
                    "encoded value exceeds STORED_VALUE_MAXIMUM".to_owned()
                } else {
                    format!("encoded value exceeds limit of {limit} bytes")
                };
                helpers
                    .f_core_refused_value
                    .bind(py)
                    .call((detail,), Some(&kw))
            }
            FailureKind::MemberNotInType => helpers.f_member_not_in_type.bind(py).call1((path,)),
            FailureKind::BytesNotJson { detail } => {
                helpers.f_bytes_not_json.bind(py).call1((detail.as_str(),))
            }
            FailureKind::TextNotUtf8 { offset } => {
                helpers.f_text_not_utf8.bind(py).call1((*offset,))
            }
            FailureKind::WrongJsonKind { expected, found } => {
                kw.set_item("path", path)?;
                helpers
                    .f_wrong_json_kind
                    .bind(py)
                    .call((expected.as_str(), found.as_str()), Some(&kw))
            }
            FailureKind::MemberMissing { owner, member } => {
                kw.set_item("path", path)?;
                helpers
                    .f_member_missing
                    .bind(py)
                    .call((owner.as_str(), member.as_str()), Some(&kw))
            }
            FailureKind::ValueRefused { target, detail } => {
                kw.set_item("path", path)?;
                helpers
                    .f_value_refused
                    .bind(py)
                    .call((target.as_str(), detail.as_str()), Some(&kw))
            }
            FailureKind::NoUnionBranch { found, tried } => {
                kw.set_item("path", path)?;
                let tried_tuple = pyo3::types::PyTuple::new(py, tried)?;
                helpers
                    .f_no_union_branch
                    .bind(py)
                    .call((found.as_str(), tried_tuple), Some(&kw))
            }
            FailureKind::ErrorCodeNotDeclared { code } => {
                kw.set_item("path", path)?;
                helpers
                    .f_error_code_not_declared
                    .bind(py)
                    .call((code.as_str(),), Some(&kw))
            }
            FailureKind::Prebuilt { py_failure, .. } => {
                let obj = py_failure.bind(py);
                if path.is_empty() {
                    Ok(obj.clone())
                } else {
                    obj.call_method1("under", (path,))
                }
            }
        }
    }
}

/// Format a Python string `repr` for ASCII identifier-like strings (member names
/// and error codes) matching Python `{s!r}`.
fn py_single_quote(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    let has_single = s.contains('\'');
    let has_double = s.contains('"');
    let quote = if has_single && !has_double { '"' } else { '\'' };
    out.push(quote);
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c == quote => {
                out.push('\\');
                out.push(c);
            }
            c => out.push(c),
        }
    }
    out.push(quote);
    out
}
