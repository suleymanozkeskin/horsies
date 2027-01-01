//! Immutable compiled `TypePlan` for the native Rust codec walk.
//!
//! Each declared Python type expression is compiled once in Python into a flat
//! `Vec<PlanNode>` wrapped in `#[pyclass(frozen)] TypePlan`. No Rust lock is
//! ever held while walking a plan.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use pyo3::exceptions::PyValueError;
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyString, PyTuple, PyType};

use super::text::preescape_key_prefix;

/// Index into `TypePlan::nodes`.
pub(super) type NodeId = usize;

/// Cached Python class references and cold-path fallback helpers registered
/// once from `perennial.core.codec`. Held via `Arc` inside every `TypePlan`
/// (zero globals, zero locks).
#[pyclass(module = "perennial._core", frozen)]
pub struct CodecHelpers {
    // Standard Python types
    pub(super) py_datetime: Py<PyAny>,
    pub(super) py_date: Py<PyAny>,
    pub(super) py_time: Py<PyAny>,
    pub(super) py_timedelta: Py<PyAny>,
    pub(super) py_timezone_utc: Py<PyAny>,
    pub(super) py_decimal: Py<PyAny>,
    pub(super) py_uuid: Py<PyAny>,
    pub(super) py_enum: Py<PyAny>,
    pub(super) py_mapping: Py<PyAny>,
    pub(super) py_is_dataclass: Py<PyAny>,
    pub(super) py_dataclasses_fields: Py<PyAny>,
    pub(super) py_pydantic_base_model: Option<Py<PyAny>>,
    // Perennial wire classes
    pub(super) py_encoded_value: Py<PyAny>,
    pub(super) py_placeholder: Py<PyAny>,
    pub(super) py_task_run_id: Py<PyAny>,
    pub(super) py_workflow_run_id: Py<PyAny>,
    pub(super) py_quarantine_id: Py<PyAny>,
    pub(super) py_worker_id: Py<PyAny>,
    pub(super) py_child_process_incident_id: Py<PyAny>,
    pub(super) py_feed_position: Py<PyAny>,
    pub(super) py_change_token: Py<PyAny>,
    pub(super) py_page_cursor: Py<PyAny>,
    pub(super) py_task_run_ref: Py<PyAny>,
    pub(super) py_durable_run_ref: Py<PyAny>,
    pub(super) py_graph_run_ref: Py<PyAny>,
    pub(super) py_completed: Py<PyAny>,
    pub(super) py_not_completed: Py<PyAny>,
    pub(super) py_node_not_ended: Py<PyAny>,
    pub(super) py_run_end_hook_input: Py<PyAny>,
    pub(super) py_step_end_hook_input: Py<PyAny>,
    // Interned common attribute names (zero per-object PyString allocations)
    pub(super) attr_dict: Py<PyString>,
    pub(super) attr_mro: Py<PyString>,
    pub(super) attr_slots: Py<PyString>,
    pub(super) attr_get: Py<PyString>,
    pub(super) attr_name: Py<PyString>,
    pub(super) attr_is_finite: Py<PyString>,
    pub(super) attr_model_fields: Py<PyString>,
    pub(super) attr_model_extra: Py<PyString>,
    /// Cached `PyType_GetSlot(object, Py_tp_getattro)` pointer value for O(1)
    /// detection of custom `__getattribute__` / `__getattr__` on untyped classes.
    pub(super) obj_tp_getattro: usize,
    pub(super) attr_int: Py<PyString>,
    pub(super) attr_value: Py<PyString>,
    pub(super) attr_text: Py<PyString>,
    pub(super) attr_node: Py<PyString>,
    pub(super) attr_reason: Py<PyString>,
    pub(super) attr_uuid: Py<PyString>,
    pub(super) attr_id: Py<PyString>,
    pub(super) attr_task_name: Py<PyString>,
    pub(super) attr_workflow_name: Py<PyString>,
    pub(super) attr_workflow_version: Py<PyString>,
    pub(super) attr_stored_text: Py<PyString>,
    // Cold-path Python callbacks (exact error formatting / exotic types)
    pub(super) fn_refusal_of_class: Py<PyAny>,
    pub(super) fn_model_problems: Py<PyAny>,
    pub(super) fn_encode_not_completed: Py<PyAny>,
    pub(super) fn_decode_graph_outcome_union: Py<PyAny>,
    pub(super) fn_parse_iso_datetime: Py<PyAny>,
    pub(super) fn_datetime_fromisoformat: Py<PyAny>,
    pub(super) fn_date_fromisoformat: Py<PyAny>,
    pub(super) fn_time_fromisoformat: Py<PyAny>,
    pub(super) fn_is_same_json: Py<PyAny>,
    pub(super) uuid_build: UuidBuild,
    // Exact `codec_failures` dataclasses
    pub(super) f_type_cannot_cross_wire: Py<PyAny>,
    pub(super) f_number_not_finite: Py<PyAny>,
    pub(super) f_datetime_not_tz: Py<PyAny>,
    pub(super) f_datetime_outside_utc: Py<PyAny>,
    pub(super) f_nesting_too_deep: Py<PyAny>,
    pub(super) f_object_key_not_text: Py<PyAny>,
    pub(super) f_core_refused_value: Py<PyAny>,
    pub(super) f_above_stored_maximum: Py<PyAny>,
    pub(super) f_member_not_in_type: Py<PyAny>,
    pub(super) f_bytes_not_json: Py<PyAny>,
    pub(super) f_text_not_utf8: Py<PyAny>,
    pub(super) f_wrong_json_kind: Py<PyAny>,
    pub(super) f_member_missing: Py<PyAny>,
    pub(super) f_value_refused: Py<PyAny>,
    pub(super) f_no_union_branch: Py<PyAny>,
}

#[pymethods]
impl CodecHelpers {
    #[new]
    fn new(py: Python<'_>, cfg: &Bound<'_, PyDict>) -> PyResult<Self> {
        let req = |k: &str| -> PyResult<Py<PyAny>> {
            cfg.get_item(k)?
                .ok_or_else(|| PyValueError::new_err(format!("CodecHelpers missing key {k:?}")))
                .map(Bound::unbind)
        };
        let opt = |k: &str| -> PyResult<Option<Py<PyAny>>> {
            Ok(match cfg.get_item(k)? {
                Some(v) if !v.is_none() => Some(v.unbind()),
                _ => None,
            })
        };
        let intern = |s: &str| -> Py<PyString> { PyString::intern(py, s).unbind() };
        Ok(Self {
            py_datetime: req("datetime")?,
            py_date: req("date")?,
            py_time: req("time")?,
            py_timedelta: req("timedelta")?,
            py_timezone_utc: req("timezone_utc")?,
            py_decimal: req("Decimal")?,
            py_uuid: req("UUID")?,
            py_enum: req("Enum")?,
            py_mapping: req("Mapping")?,
            py_is_dataclass: req("is_dataclass")?,
            py_dataclasses_fields: req("dataclasses_fields")?,
            py_pydantic_base_model: opt("BaseModel")?,
            py_encoded_value: req("EncodedValue")?,
            py_placeholder: req("NodeBindingPlaceholder")?,
            py_task_run_id: req("TaskRunId")?,
            py_workflow_run_id: req("WorkflowRunId")?,
            py_quarantine_id: req("QuarantineId")?,
            py_worker_id: req("WorkerId")?,
            py_child_process_incident_id: req("ChildProcessIncidentId")?,
            py_feed_position: req("FeedPosition")?,
            py_change_token: req("ChangeToken")?,
            py_page_cursor: req("PageCursor")?,
            py_task_run_ref: req("TaskRunRef")?,
            py_durable_run_ref: req("DurableRunRef")?,
            py_graph_run_ref: req("GraphRunRef")?,
            py_completed: req("Completed")?,
            py_not_completed: req("NotCompleted")?,
            py_node_not_ended: req("NodeNotEnded")?,
            py_run_end_hook_input: req("RunEndHookInput")?,
            py_step_end_hook_input: req("StepEndHookInput")?,
            attr_dict: intern("__dict__"),
            attr_mro: intern("__mro__"),
            attr_slots: intern("__slots__"),
            attr_get: intern("__get__"),
            attr_name: intern("name"),
            attr_is_finite: intern("is_finite"),
            attr_model_fields: intern("model_fields"),
            attr_model_extra: intern("model_extra"),
            // SAFETY: the type `object` lives for the whole process; the slot is only kept as a
            // number to compare.
            obj_tp_getattro: unsafe {
                ffi::PyType_GetSlot(py.get_type::<PyAny>().as_type_ptr(), ffi::Py_tp_getattro)
                    as usize
            },
            attr_int: intern("int"),
            attr_value: intern("value"),
            attr_text: intern("text"),
            attr_node: intern("node"),
            attr_reason: intern("reason"),
            attr_uuid: intern("_uuid"),
            attr_id: intern("_id"),
            attr_task_name: intern("_task_name"),
            attr_workflow_name: intern("_workflow_name"),
            attr_workflow_version: intern("_workflow_version"),
            attr_stored_text: intern("_stored_text"),
            fn_refusal_of_class: req("refusal_of_class")?,
            fn_model_problems: req("model_problems")?,
            fn_encode_not_completed: req("encode_not_completed")?,
            fn_decode_graph_outcome_union: req("decode_graph_outcome_union")?,
            fn_parse_iso_datetime: req("parse_iso_datetime")?,
            fn_datetime_fromisoformat: req("datetime")?.bind(py).getattr("fromisoformat")?.unbind(),
            fn_date_fromisoformat: req("date_fromisoformat")?,
            fn_time_fromisoformat: req("time_fromisoformat")?,
            fn_is_same_json: req("is_same_json")?,
            uuid_build: UuidBuild::of(req("UUID")?.bind(py))?,
            f_type_cannot_cross_wire: req("TypeCannotCrossWire")?,
            f_number_not_finite: req("NumberNotFinite")?,
            f_datetime_not_tz: req("DatetimeNotTimezoneAware")?,
            f_datetime_outside_utc: req("DatetimeOutsideUtcYears")?,
            f_nesting_too_deep: req("NestingTooDeep")?,
            f_object_key_not_text: req("ObjectKeyNotText")?,
            f_core_refused_value: req("CoreRefusedValue")?,
            f_above_stored_maximum: req("AboveStoredMaximum")?,
            f_member_not_in_type: req("MemberNotInType")?,
            f_bytes_not_json: req("BytesNotJson")?,
            f_text_not_utf8: req("TextNotUtf8")?,
            f_wrong_json_kind: req("WrongJsonKind")?,
            f_member_missing: req("MemberMissing")?,
            f_value_refused: req("ValueRefused")?,
            f_no_union_branch: req("NoUnionBranch")?,
        })
    }
}

/// How the decoder makes a `uuid.UUID` from its 16 bytes.
pub(super) enum UuidBuild {
    /// Makes the object and sets its two slots, as the end of `UUID.__init__` does. That
    /// function is Python code, and it takes most of the time of a UUID.
    SetSlots {
        attr_int: Py<PyString>,
        attr_is_safe: Py<PyString>,
        /// `SafeUUID.unknown`, which `UUID(int=...)` keeps.
        is_safe: Py<PyAny>,
    },
    /// Calls `UUID(int=...)`: the class of this Python keeps other state than the two slots.
    CallTheClass,
}

impl UuidBuild {
    /// The slots of `uuid.UUID` whose values make a whole object.
    const SLOTS: [&'static str; 3] = ["int", "is_safe", "__weakref__"];

    /// The way that fits the class `uuid_class` of this Python.
    fn of(uuid_class: &Bound<'_, PyAny>) -> PyResult<Self> {
        let py = uuid_class.py();
        let slots = uuid_class.getattr("__slots__")?.extract::<Vec<String>>();
        let made_by_object = uuid_class
            .getattr("__new__")?
            .is(&py.get_type::<PyAny>().getattr("__new__")?);
        if !made_by_object || slots.is_err() || slots.is_ok_and(|names| names != Self::SLOTS) {
            return Ok(Self::CallTheClass);
        }
        let zeros = pyo3::types::PyBytes::new(py, &[0; 16]);
        let sample = uuid_class.call1((py.None(), zeros))?;
        Ok(Self::SetSlots {
            attr_int: PyString::intern(py, "int").unbind(),
            attr_is_safe: PyString::intern(py, "is_safe").unbind(),
            is_safe: sample.getattr("is_safe")?.unbind(),
        })
    }

    /// The `uuid.UUID` of `value`. `uuid_class` is the class that [`Self::of`] read.
    pub(super) fn uuid(
        &self,
        py: Python<'_>,
        uuid_class: &Py<PyAny>,
        value: uuid::Uuid,
    ) -> PyResult<Py<PyAny>> {
        let Self::SetSlots {
            attr_int,
            attr_is_safe,
            is_safe,
        } = self
        else {
            return Ok(value.into_pyobject(py)?.into_any().unbind());
        };
        let number = value.as_u128().into_pyobject(py)?;
        // SAFETY: `uuid_class` is the class `uuid.UUID`, a type object, and `Self::of` found that it takes
        // `object.__new__`. The call gives a new owned reference, or null with an exception set.
        let made = unsafe {
            Bound::from_owned_ptr_or_err(
                py,
                ffi::PyType_GenericNew(
                    uuid_class.as_ptr().cast(),
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                ),
            )
        }?;
        for (name, slot) in [
            (attr_int, number.as_any()),
            (attr_is_safe, is_safe.bind(py)),
        ] {
            // SAFETY: the three pointers are live objects that this function holds, and `name` is a `str`. The
            // call takes a reference of its own to `slot`. It does not go through `UUID.__setattr__`, which
            // refuses each write.
            let refused = unsafe {
                ffi::PyObject_GenericSetAttr(made.as_ptr(), name.as_ptr(), slot.as_ptr())
            };
            if refused != 0 {
                return Err(PyErr::fetch(py));
            }
        }
        Ok(made.unbind())
    }
}

/// Which opaque Perennial ID/token class a node represents.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OpaqueIdKind {
    TaskRunId,
    WorkflowRunId,
    QuarantineId,
    WorkerId,
    ChildProcessIncidentId,
    FeedPosition,
    ChangeToken,
    PageCursor,
}

impl OpaqueIdKind {
    pub(super) const fn class_name(self) -> &'static str {
        match self {
            Self::TaskRunId => "TaskRunId",
            Self::WorkflowRunId => "WorkflowRunId",
            Self::QuarantineId => "QuarantineId",
            Self::WorkerId => "WorkerId",
            Self::ChildProcessIncidentId => "ChildProcessIncidentId",
            Self::FeedPosition => "FeedPosition",
            Self::ChangeToken => "ChangeToken",
            Self::PageCursor => "PageCursor",
        }
    }

    pub(super) fn from_str(s: &str) -> Option<Self> {
        match s {
            "TaskRunId" => Some(Self::TaskRunId),
            "WorkflowRunId" => Some(Self::WorkflowRunId),
            "QuarantineId" => Some(Self::QuarantineId),
            "WorkerId" => Some(Self::WorkerId),
            "ChildProcessIncidentId" => Some(Self::ChildProcessIncidentId),
            "FeedPosition" => Some(Self::FeedPosition),
            "ChangeToken" => Some(Self::ChangeToken),
            "PageCursor" => Some(Self::PageCursor),
            _ => None,
        }
    }
}

/// Default strategy for an optional dataclass field.
pub(super) enum DefaultKind {
    None,
    Value(Py<PyAny>),
    Factory(Py<PyAny>),
}

/// Compiled field of a Python dataclass.
pub(super) struct DataclassFieldSpec {
    pub(super) name: String,
    pub(super) py_name: Py<PyString>,
    pub(super) key_first: Box<[u8]>,
    pub(super) key_next: Box<[u8]>,
    pub(super) node: NodeId,
    pub(super) init: bool,
    pub(super) required: bool,
    pub(super) default: DefaultKind,
}

/// Compiled dataclass specification.
pub(super) struct DataclassSpec {
    pub(super) cls: Py<PyType>,
    pub(super) name: String,
    pub(super) fields: Vec<DataclassFieldSpec>,
    /// Indices into `fields` for all `init=True` fields in declaration order.
    pub(super) init_indices: Vec<usize>,
    /// `true` iff every `init=True` field is positional and `cls.__init__` is
    /// the standard generated dataclass `__init__` -> enables 0-dict positional
    /// `PyObject_Vectorcall`.
    pub(super) all_init_positional: bool,
    /// Pre-built `tuple[str, ...]` of `init=True` field names for keyword
    /// `PyObject_Vectorcall` (still 0 `PyDict` allocation!).
    pub(super) kw_names_tuple: Py<PyTuple>,
    /// Name -> index into `fields` (used when `fields.len() > 8`).
    pub(super) field_index: HashMap<String, usize>,
    /// `true` if instances have no `__dict__` (`slots=True` with no dict base).
    pub(super) slots_only: bool,
    /// `true` if instances can safely read all declared fields directly from
    /// `__dict__` or inline attribute storage (no properties / custom
    /// `__getattribute__`).
    pub(super) plain_dict_access: bool,
    /// Cached CPython `tp_traverse` slot for plain unslotted heap-type
    /// dataclasses (`!slots_only && plain_dict_access && !has_any_slots`).
    /// Used to verify zero undeclared attributes without materializing `__dict__`.
    pub(super) tp_traverse: Option<ffi::traverseproc>,
    /// `true` iff `fields.len() == 1` and `fields[0].name` exists on `cls.__mro__`.
    pub(super) sole_field_has_cls_default: bool,
    /// `true` if `cls` defines `__post_init__` or custom `__init__` or custom
    /// `__setattr__` (including `@pydantic.dataclasses.dataclass`).
    pub(super) has_custom_validation: bool,
    /// Literal fields checked by `_RecordMarks.other_literal`: `(field_idx, literal_node)`.
    pub(super) literal_fields: Vec<(usize, NodeId)>,
}

impl DataclassSpec {
    #[inline]
    pub(super) fn lookup_field(&self, key: &str) -> Option<usize> {
        if self.fields.len() <= 8 {
            self.fields.iter().position(|f| f.name == key)
        } else {
            self.field_index.get(key).copied()
        }
    }
}

/// Compiled field of a `TypedDict`.
pub(super) struct TypedDictFieldSpec {
    pub(super) name: String,
    pub(super) py_name: Py<PyString>,
    pub(super) key_first: Box<[u8]>,
    pub(super) key_next: Box<[u8]>,
    pub(super) node: NodeId,
    pub(super) required: bool,
}

pub(super) struct TypedDictSpec {
    pub(super) name: String,
    pub(super) fields: Vec<TypedDictFieldSpec>,
    pub(super) field_index: HashMap<String, usize>,
    pub(super) literal_fields: Vec<(usize, NodeId)>,
}

impl TypedDictSpec {
    #[inline]
    pub(super) fn lookup_field(&self, key: &str) -> Option<usize> {
        if self.fields.len() <= 8 {
            self.fields.iter().position(|f| f.name == key)
        } else {
            self.field_index.get(key).copied()
        }
    }
}

/// Compiled field of a simple (non-aliased) Pydantic `BaseModel`.
pub(super) struct PydanticFieldSpec {
    pub(super) name: String,
    pub(super) py_name: Py<PyString>,
    pub(super) key_first: Box<[u8]>,
    pub(super) key_next: Box<[u8]>,
    pub(super) node: NodeId,
}

/// Precomputed record marks for fast record-union dispatch (matches `_RecordMarks`).
pub(super) struct RecordMarksSpec {
    pub(super) known: HashSet<String>,
    pub(super) needed: Vec<Vec<String>>,
    pub(super) literals: Vec<(String, NodeId)>,
}

pub(super) struct PydanticSpec {
    pub(super) cls: Py<PyAny>,
    pub(super) name: String,
    pub(super) fields: Vec<PydanticFieldSpec>,
    pub(super) field_index: HashMap<String, usize>,
    pub(super) is_root_model: bool,
    pub(super) has_aliases: bool,
    pub(super) has_custom_validation: bool,
    pub(super) literal_fields: Vec<(usize, NodeId)>,
    pub(super) marks: RecordMarksSpec,
    /// Fallback Python `_ModelReader` used ONLY for complex aliased models
    /// (`AliasPath` / `AliasChoices` / multi-place validation aliases).
    pub(super) py_aliased_reader: Option<Py<PyAny>>,
}

impl PydanticSpec {
    #[inline]
    pub(super) fn lookup_field(&self, key: &str) -> Option<usize> {
        if self.fields.len() <= 8 {
            self.fields.iter().position(|f| f.name == key)
        } else {
            self.field_index.get(key).copied()
        }
    }
}

/// Bitflags of JSON kinds allowed for an Enum's members.
pub(super) const KIND_NONE: u8 = 1 << 0;
pub(super) const KIND_BOOL: u8 = 1 << 1;
pub(super) const KIND_INT: u8 = 1 << 2;
pub(super) const KIND_FLOAT: u8 = 1 << 3;
pub(super) const KIND_STR: u8 = 1 << 4;
pub(super) const KIND_LIST: u8 = 1 << 5;
pub(super) const KIND_DICT: u8 = 1 << 6;

/// One member of an Enum or Literal precompiled into canonical JSON bytes and
/// typed lookup key.
pub(super) struct PrecompiledMember {
    /// Canonical JSON bytes of this member's wire form.
    pub(super) json_bytes: Box<[u8]>,
    /// The Python member / literal value returned on decode.
    pub(super) py_value: Py<PyAny>,
    /// Exact JSON kind bit (`KIND_*`).
    pub(super) json_kind: u8,
    /// Optional fast primitive value for zero-alloc matching on decode.
    pub(super) prim: Option<PrimKey>,
}

#[derive(Debug, Clone, PartialEq)]
pub(super) enum PrimKey {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
}

pub(super) struct EnumSpec {
    pub(super) cls: Py<PyAny>,
    pub(super) name: String,
    pub(super) allowed_kinds: u8,
    pub(super) has_missing_or_flag: bool,
    pub(super) members: Vec<PrecompiledMember>,
    /// Fast string -> member index map (for `StrEnum` / string enums).
    pub(super) by_str: HashMap<String, usize>,
    /// Fast i64 -> member index map (for `IntEnum` / integer enums).
    pub(super) by_i64: HashMap<i64, usize>,
}

pub(super) struct LiteralSpec {
    /// Exact Python repr of the allowed tuple (for `a {found} does not match Literal{allowed!r}`).
    pub(super) allowed_repr: String,
    pub(super) members: Vec<PrecompiledMember>,
    pub(super) by_str: HashMap<String, usize>,
    pub(super) by_i64: HashMap<i64, usize>,
}

pub(super) struct UnionMemberSpec {
    pub(super) node: NodeId,
    pub(super) repr_text: String,
    pub(super) is_record: bool,
    /// Exact runtime Python class for O(1) record-union dispatch on encode.
    pub(super) exact_cls: Option<Py<PyAny>>,
}

pub(super) struct UnionSpec {
    pub(super) takes_none: bool,
    pub(super) members: Vec<UnionMemberSpec>,
    pub(super) has_multiple_records: bool,
    pub(super) is_outcome_union: bool,
    pub(super) compares_scalars: bool,
    pub(super) compares_arrays: bool,
    pub(super) compares_objects: bool,
    /// Exact `None not allowed in union (...)` error detail text.
    pub(super) none_error_text: String,
    /// Raw Python tuple of union members (only populated when `is_outcome_union`).
    pub(super) py_members_tuple: Option<Py<PyAny>>,
}

/// One compiled node in `TypePlan::nodes`.
pub(super) enum PlanNode {
    Any,
    None,
    Never,
    Bool,
    Int,
    Float,
    Str,
    Bytes,
    EncodedValue,
    Uuid,
    DateTime,
    Date,
    Time,
    TimeDelta,
    Decimal,
    OpaqueId(OpaqueIdKind),
    TaskRunRef,
    DurableRunRef,
    GraphRunRef,
    Literal(LiteralSpec),
    Enum(EnumSpec),
    List {
        elem: NodeId,
    },
    Set {
        elem: NodeId,
        frozen: bool,
    },
    TupleFixed {
        elems: Vec<NodeId>,
    },
    TupleVariadic {
        elem: NodeId,
    },
    Dict {
        key: NodeId,
        val: NodeId,
        key_is_plain_str: bool,
    },
    Dataclass(DataclassSpec),
    TypedDict(TypedDictSpec),
    PydanticModel(PydanticSpec),
    Optional {
        inner: NodeId,
    },
    Union(UnionSpec),
    Completed {
        inner: NodeId,
    },
    /// Cold-path delegate for rare internal wrappers (`RunEndHookInput`,
    /// `StepEndHookInput`, `NotCompleted`, `NodeNotEnded`, unsupported defect).
    PyDelegate {
        reader: Py<PyAny>,
    },
}

/// Immutable compiled type plan exposed to Python as `perennial._core.TypePlan`.
///
/// Strictly `frozen`: holds zero locks; safe to share across threads and
/// re-entrant user callbacks.
#[pyclass(module = "perennial._core", frozen)]
pub struct TypePlan {
    pub(super) nodes: Arc<Vec<PlanNode>>,
    pub(super) root: NodeId,
    pub(super) helpers: Py<CodecHelpers>,
    /// True if `root` is `EncodedValue` (so `decode_bytes` returns `TextNotUtf8`
    /// on bad UTF-8 and accepts any UTF-8 text without parsing JSON).
    pub(super) root_is_encoded_value: bool,
    /// True if `root` is `RunEndHookInput` or `StepEndHookInput` (so
    /// `decode_bytes` attaches `_stored_text = raw`).
    pub(super) root_is_hook_input: bool,
}

#[pymethods]
impl TypePlan {
    #[new]
    fn new(
        py: Python<'_>,
        nodes_desc: &Bound<'_, PyList>,
        root: usize,
        helpers: Py<CodecHelpers>,
        root_is_encoded_value: bool,
        root_is_hook_input: bool,
    ) -> PyResult<Self> {
        let mut nodes = Vec::with_capacity(nodes_desc.len());
        for item in nodes_desc.iter() {
            let desc = item
                .cast::<PyDict>()
                .map_err(|_| PyValueError::new_err("plan node descriptor must be a dict"))?;
            nodes.push(parse_plan_node(py, desc)?);
        }
        if root >= nodes.len() {
            return Err(PyValueError::new_err("TypePlan root index out of range"));
        }
        Ok(Self {
            nodes: Arc::new(nodes),
            root,
            helpers,
            root_is_encoded_value,
            root_is_hook_input,
        })
    }

    #[getter]
    fn node_count(&self) -> usize {
        self.nodes.len()
    }

    /// Encode `value` checking against this compiled type plan in one pass,
    /// returning `(ok, result_or_failure)` where:
    /// - `(True, bytes)` on success
    /// - `(False, (phase, failure))` on codec refusal (`phase`: `'encode'` or `'decode'`).
    #[pyo3(signature = (value, limit=None))]
    fn encode_bytes<'py>(
        &self,
        py: Python<'py>,
        value: &Bound<'py, PyAny>,
        limit: Option<usize>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let bound = limit.unwrap_or(perennial_core::values::STORED_VALUE_MAXIMUM);
        super::walk_encode::encode_one_shot_bytes(py, self, value, bound)
    }

    /// Encode `value` checking against this compiled type plan in one pass,
    /// returning `(True, EncodedOutput)` (zero-copy `ResultBlocks`) or
    /// `(False, (phase, failure))`.
    #[pyo3(signature = (value, limit=None))]
    fn encode_output<'py>(
        &self,
        py: Python<'py>,
        value: &Bound<'py, PyAny>,
        limit: Option<usize>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let default_bound =
            usize::try_from(perennial_core::host::MAX_RESULT_VALUE_BYTES).unwrap_or(usize::MAX);
        let bound = limit.unwrap_or(default_bound);
        super::walk_encode::encode_one_shot_output(py, self, value, bound)
    }

    /// Start a time-budgeted incremental typed encode.
    #[pyo3(signature = (value, limit=None, as_output=false, depth=0))]
    fn start_encode(
        &self,
        py: Python<'_>,
        value: &Bound<'_, PyAny>,
        limit: Option<usize>,
        as_output: bool,
        depth: usize,
    ) -> PyResult<super::walk_encode::EncodeStepper> {
        let default_bound = if as_output {
            usize::try_from(perennial_core::host::MAX_RESULT_VALUE_BYTES).unwrap_or(usize::MAX)
        } else {
            perennial_core::values::STORED_VALUE_MAXIMUM
        };
        let bound = limit.unwrap_or(default_bound);
        super::walk_encode::EncodeStepper::start(py, self, value, bound, as_output, depth)
    }

    /// Decode UTF-8 JSON `raw` bytes straight into typed Python objects in one
    /// pass without intermediate dicts/lists, returning `(True, obj)` or
    /// `(False, DecodeFailure)`.
    #[pyo3(signature = (raw, error_map=None))]
    fn decode_bytes<'py>(
        &self,
        py: Python<'py>,
        raw: &Bound<'py, pyo3::types::PyBytes>,
        error_map: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        super::walk_decode::decode_one_shot_bytes(py, self, raw, error_map)
    }

    /// Start a time-budgeted incremental typed decode.
    #[pyo3(signature = (raw, error_map=None))]
    fn start_decode(
        &self,
        py: Python<'_>,
        raw: &Bound<'_, pyo3::types::PyBytes>,
        error_map: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<super::walk_decode::DecodeStepper> {
        super::walk_decode::DecodeStepper::start(py, self, raw, error_map)
    }

    /// Decode an already-parsed Python JSON value against this compiled plan,
    /// returning `(True, obj)` or `(False, DecodeFailure)`.
    #[pyo3(signature = (parsed, error_map=None))]
    fn decode_parsed<'py>(
        &self,
        py: Python<'py>,
        parsed: &Bound<'py, PyAny>,
        error_map: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        super::walk_decode::decode_one_shot_parsed(py, self, parsed, error_map)
    }
}

// --- Plan descriptor parsing (runs once per declared type) ---

fn req_str(d: &Bound<'_, PyDict>, key: &str) -> PyResult<String> {
    d.get_item(key)?
        .ok_or_else(|| PyValueError::new_err(format!("plan descriptor missing {key:?}")))?
        .extract()
}

fn req_usize(d: &Bound<'_, PyDict>, key: &str) -> PyResult<usize> {
    d.get_item(key)?
        .ok_or_else(|| PyValueError::new_err(format!("plan descriptor missing {key:?}")))?
        .extract()
}

fn req_bool(d: &Bound<'_, PyDict>, key: &str) -> PyResult<bool> {
    d.get_item(key)?
        .ok_or_else(|| PyValueError::new_err(format!("plan descriptor missing {key:?}")))?
        .extract()
}

fn req_any<'py>(d: &Bound<'py, PyDict>, key: &str) -> PyResult<Bound<'py, PyAny>> {
    d.get_item(key)?
        .ok_or_else(|| PyValueError::new_err(format!("plan descriptor missing {key:?}")))
}

fn parse_plan_node(py: Python<'_>, d: &Bound<'_, PyDict>) -> PyResult<PlanNode> {
    let kind = req_str(d, "kind")?;
    match kind.as_str() {
        "any" => Ok(PlanNode::Any),
        "none" => Ok(PlanNode::None),
        "never" => Ok(PlanNode::Never),
        "bool" => Ok(PlanNode::Bool),
        "int" => Ok(PlanNode::Int),
        "float" => Ok(PlanNode::Float),
        "str" => Ok(PlanNode::Str),
        "bytes" => Ok(PlanNode::Bytes),
        "encoded_value" => Ok(PlanNode::EncodedValue),
        "uuid" => Ok(PlanNode::Uuid),
        "datetime" => Ok(PlanNode::DateTime),
        "date" => Ok(PlanNode::Date),
        "time" => Ok(PlanNode::Time),
        "timedelta" => Ok(PlanNode::TimeDelta),
        "decimal" => Ok(PlanNode::Decimal),
        "opaque_id" => {
            let name = req_str(d, "name")?;
            let id_kind = OpaqueIdKind::from_str(&name)
                .ok_or_else(|| PyValueError::new_err(format!("unknown opaque_id {name:?}")))?;
            Ok(PlanNode::OpaqueId(id_kind))
        }
        "task_run_ref" => Ok(PlanNode::TaskRunRef),
        "durable_run_ref" => Ok(PlanNode::DurableRunRef),
        "graph_run_ref" => Ok(PlanNode::GraphRunRef),
        "literal" => Ok(PlanNode::Literal(parse_literal(d)?)),
        "enum" => Ok(PlanNode::Enum(parse_enum(d)?)),
        "list" => Ok(PlanNode::List {
            elem: req_usize(d, "elem")?,
        }),
        "set" => Ok(PlanNode::Set {
            elem: req_usize(d, "elem")?,
            frozen: req_bool(d, "frozen")?,
        }),
        "tuple_fixed" => {
            let elems: Vec<usize> = req_any(d, "elems")?.extract()?;
            Ok(PlanNode::TupleFixed { elems })
        }
        "tuple_variadic" => Ok(PlanNode::TupleVariadic {
            elem: req_usize(d, "elem")?,
        }),
        "dict" => Ok(PlanNode::Dict {
            key: req_usize(d, "key")?,
            val: req_usize(d, "val")?,
            key_is_plain_str: req_bool(d, "key_is_plain_str")?,
        }),
        "dataclass" => Ok(PlanNode::Dataclass(parse_dataclass(py, d)?)),
        "typed_dict" => Ok(PlanNode::TypedDict(parse_typed_dict(py, d)?)),
        "pydantic" => Ok(PlanNode::PydanticModel(parse_pydantic(py, d)?)),
        "optional" => Ok(PlanNode::Optional {
            inner: req_usize(d, "inner")?,
        }),
        "union" => Ok(PlanNode::Union(parse_union(d)?)),
        "completed" => Ok(PlanNode::Completed {
            inner: req_usize(d, "inner")?,
        }),
        "py_delegate" => Ok(PlanNode::PyDelegate {
            reader: req_any(d, "reader")?.unbind(),
        }),
        other => Err(PyValueError::new_err(format!(
            "unknown PlanNode kind {other:?}"
        ))),
    }
}

type PrecompiledMembers = (
    Vec<PrecompiledMember>,
    HashMap<String, usize>,
    HashMap<i64, usize>,
);

fn parse_precompiled_members(list: &Bound<'_, PyList>) -> PyResult<PrecompiledMembers> {
    let mut members = Vec::with_capacity(list.len());
    let mut by_str = HashMap::new();
    let mut by_i64 = HashMap::new();
    for (idx, item) in list.iter().enumerate() {
        let tup = item.cast::<PyTuple>()?;
        let json_bytes: Vec<u8> = tup.get_item(0)?.extract()?;
        let py_value = tup.get_item(1)?.unbind();
        let json_kind: u8 = tup.get_item(2)?.extract()?;
        let prim_obj = tup.get_item(3)?;
        let prim = match json_kind {
            KIND_NONE => Some(PrimKey::Null),
            KIND_BOOL => Some(PrimKey::Bool(prim_obj.extract::<bool>()?)),
            KIND_INT => match prim_obj.extract::<i64>() {
                Ok(v) => {
                    by_i64.entry(v).or_insert(idx);
                    Some(PrimKey::Int(v))
                }
                Err(_) => None,
            },
            KIND_FLOAT => Some(PrimKey::Float(prim_obj.extract::<f64>()?)),
            KIND_STR => {
                let s: String = prim_obj.extract()?;
                by_str.entry(s.clone()).or_insert(idx);
                Some(PrimKey::Str(s))
            }
            _ => None,
        };
        members.push(PrecompiledMember {
            json_bytes: json_bytes.into_boxed_slice(),
            py_value,
            json_kind,
            prim,
        });
    }
    Ok((members, by_str, by_i64))
}

fn parse_literal(d: &Bound<'_, PyDict>) -> PyResult<LiteralSpec> {
    let allowed_repr = req_str(d, "allowed_repr")?;
    let list_any = req_any(d, "members")?;
    let list = list_any.cast::<PyList>()?;
    let (members, by_str, by_i64) = parse_precompiled_members(list)?;
    Ok(LiteralSpec {
        allowed_repr,
        members,
        by_str,
        by_i64,
    })
}

fn parse_enum(d: &Bound<'_, PyDict>) -> PyResult<EnumSpec> {
    let cls = req_any(d, "cls")?.unbind();
    let name = req_str(d, "name")?;
    let allowed_kinds: u8 = req_any(d, "allowed_kinds")?.extract()?;
    let has_missing_or_flag = req_bool(d, "has_missing_or_flag")?;
    let list_any = req_any(d, "members")?;
    let list = list_any.cast::<PyList>()?;
    let (members, by_str, by_i64) = parse_precompiled_members(list)?;
    Ok(EnumSpec {
        cls,
        name,
        allowed_kinds,
        has_missing_or_flag,
        members,
        by_str,
        by_i64,
    })
}

/// Resolve CPython's `tp_traverse` function pointer for a heap-allocated GC
/// Python class via the `abi3`-safe `PyType_GetSlot` API.
pub(super) fn resolve_tp_traverse(cls: &Bound<'_, PyType>) -> Option<ffi::traverseproc> {
    let cls_ptr = cls.as_type_ptr();
    // SAFETY: `cls` is a live type object: its type proves it, and the bound holds a reference.
    let flags = unsafe { ffi::PyType_GetFlags(cls_ptr) };
    let required = ffi::Py_TPFLAGS_HEAPTYPE | ffi::Py_TPFLAGS_HAVE_GC;
    if (flags & required) != required {
        return None;
    }
    // SAFETY: as above; `PyType_GetSlot` reads the slot of any type object.
    let slot = unsafe { ffi::PyType_GetSlot(cls_ptr, ffi::Py_tp_traverse) };
    if slot.is_null() {
        return None;
    }
    // SAFETY: `Py_tp_traverse` holds CPython's `traverseproc` function pointer.
    Some(unsafe { std::mem::transmute::<*mut std::os::raw::c_void, ffi::traverseproc>(slot) })
}

fn parse_dataclass(py: Python<'_>, d: &Bound<'_, PyDict>) -> PyResult<DataclassSpec> {
    // A `TypeError` for an object that is not a class: the slots of a type are read from it below.
    let cls = req_any(d, "cls")?.cast_into::<PyType>()?;
    let name = req_str(d, "name")?;
    let slots_only = req_bool(d, "slots_only")?;
    let has_any_slots = req_bool(d, "has_any_slots")?;
    let plain_dict_access = req_bool(d, "plain_dict_access")?;
    let sole_field_has_cls_default = req_bool(d, "sole_field_has_cls_default")?;
    let has_custom_validation = req_bool(d, "has_custom_validation")?;
    let all_init_positional = req_bool(d, "all_init_positional")?;
    let tp_traverse = if !slots_only && plain_dict_access && !has_any_slots {
        resolve_tp_traverse(&cls)
    } else {
        None
    };
    let fields_any = req_any(d, "fields")?;
    let fields_list = fields_any.cast::<PyList>()?;
    let mut fields = Vec::with_capacity(fields_list.len());
    let mut init_indices = Vec::with_capacity(fields_list.len());
    let mut kw_names: Vec<Py<PyString>> = Vec::with_capacity(fields_list.len());
    let mut field_index = HashMap::with_capacity(fields_list.len());
    let mut literal_fields = Vec::new();

    for (idx, item) in fields_list.iter().enumerate() {
        let fd = item.cast::<PyDict>()?;
        let fname = req_str(fd, "name")?;
        let py_name = PyString::intern(py, &fname).unbind();
        let key_first = preescape_key_prefix(true, &fname);
        let key_next = preescape_key_prefix(false, &fname);
        let node = req_usize(fd, "node")?;
        let init = req_bool(fd, "init")?;
        let required = req_bool(fd, "required")?;
        let is_literal = req_bool(fd, "is_literal")?;
        let default_kind_str = req_str(fd, "default_kind")?;
        let default = match default_kind_str.as_str() {
            "none" => DefaultKind::None,
            "value" => DefaultKind::Value(req_any(fd, "default")?.unbind()),
            "factory" => DefaultKind::Factory(req_any(fd, "default")?.unbind()),
            other => {
                return Err(PyValueError::new_err(format!(
                    "unknown default_kind {other:?}"
                )))
            }
        };
        if init {
            init_indices.push(idx);
            kw_names.push(py_name.clone_ref(py));
        }
        if is_literal {
            literal_fields.push((idx, node));
        }
        let _ = field_index.insert(fname.clone(), idx);
        fields.push(DataclassFieldSpec {
            name: fname,
            py_name,
            key_first,
            key_next,
            node,
            init,
            required,
            default,
        });
    }
    let kw_names_tuple = PyTuple::new(py, kw_names.iter().map(|s| s.bind(py)))?.unbind();
    Ok(DataclassSpec {
        cls: cls.unbind(),
        name,
        fields,
        init_indices,
        all_init_positional,
        kw_names_tuple,
        field_index,
        slots_only,
        plain_dict_access,
        tp_traverse,
        sole_field_has_cls_default,
        has_custom_validation,
        literal_fields,
    })
}

fn parse_typed_dict(py: Python<'_>, d: &Bound<'_, PyDict>) -> PyResult<TypedDictSpec> {
    let name = req_str(d, "name")?;
    let fields_any = req_any(d, "fields")?;
    let fields_list = fields_any.cast::<PyList>()?;
    let mut fields = Vec::with_capacity(fields_list.len());
    let mut field_index = HashMap::with_capacity(fields_list.len());
    let mut literal_fields = Vec::new();
    for (idx, item) in fields_list.iter().enumerate() {
        let fd = item.cast::<PyDict>()?;
        let fname = req_str(fd, "name")?;
        let py_name = PyString::intern(py, &fname).unbind();
        let key_first = preescape_key_prefix(true, &fname);
        let key_next = preescape_key_prefix(false, &fname);
        let node = req_usize(fd, "node")?;
        let required = req_bool(fd, "required")?;
        let is_literal = req_bool(fd, "is_literal")?;
        if is_literal {
            literal_fields.push((idx, node));
        }
        let _ = field_index.insert(fname.clone(), idx);
        fields.push(TypedDictFieldSpec {
            name: fname,
            py_name,
            key_first,
            key_next,
            node,
            required,
        });
    }
    Ok(TypedDictSpec {
        name,
        fields,
        field_index,
        literal_fields,
    })
}

fn parse_pydantic(py: Python<'_>, d: &Bound<'_, PyDict>) -> PyResult<PydanticSpec> {
    let cls = req_any(d, "cls")?.unbind();
    let name = req_str(d, "name")?;
    let is_root_model = req_bool(d, "is_root_model")?;
    let has_aliases = req_bool(d, "has_aliases")?;
    let has_custom_validation = req_bool(d, "has_custom_validation")?;
    let fields_any = req_any(d, "fields")?;
    let fields_list = fields_any.cast::<PyList>()?;
    let mut fields = Vec::with_capacity(fields_list.len());
    let mut field_index = HashMap::with_capacity(fields_list.len());
    let mut literal_fields = Vec::new();

    for (idx, item) in fields_list.iter().enumerate() {
        let fd = item.cast::<PyDict>()?;
        let fname = req_str(fd, "name")?;
        let py_name = PyString::intern(py, &fname).unbind();
        let key_first = preescape_key_prefix(true, &fname);
        let key_next = preescape_key_prefix(false, &fname);
        let node = req_usize(fd, "node")?;
        let is_literal = req_bool(fd, "is_literal")?;
        if is_literal {
            literal_fields.push((idx, node));
        }
        let _ = field_index.insert(fname.clone(), idx);
        fields.push(PydanticFieldSpec {
            name: fname,
            py_name,
            key_first,
            key_next,
            node,
        });
    }
    let known: HashSet<String> = req_any(d, "marks_known")?
        .extract::<Vec<String>>()?
        .into_iter()
        .collect();
    let needed: Vec<Vec<String>> = req_any(d, "marks_needed")?.extract()?;
    let literals: Vec<(String, NodeId)> = req_any(d, "marks_literals")?.extract()?;
    let py_aliased_reader = match d.get_item("py_aliased_reader")? {
        Some(v) if !v.is_none() => Some(v.unbind()),
        _ => None,
    };
    Ok(PydanticSpec {
        cls,
        name,
        fields,
        field_index,
        is_root_model,
        has_aliases,
        has_custom_validation,
        literal_fields,
        marks: RecordMarksSpec {
            known,
            needed,
            literals,
        },
        py_aliased_reader,
    })
}

fn parse_union(d: &Bound<'_, PyDict>) -> PyResult<UnionSpec> {
    let takes_none = req_bool(d, "takes_none")?;
    let has_multiple_records = req_bool(d, "has_multiple_records")?;
    let is_outcome_union = req_bool(d, "is_outcome_union")?;
    let compares_scalars = req_bool(d, "compares_scalars")?;
    let compares_arrays = req_bool(d, "compares_arrays")?;
    let compares_objects = req_bool(d, "compares_objects")?;
    let none_error_text = req_str(d, "none_error_text")?;
    let py_members_tuple = match d.get_item("py_members_tuple")? {
        Some(v) if !v.is_none() => Some(v.unbind()),
        _ => None,
    };
    let list_any = req_any(d, "members")?;
    let list = list_any.cast::<PyList>()?;
    let mut members = Vec::with_capacity(list.len());
    for item in list.iter() {
        let md = item.cast::<PyDict>()?;
        let exact_cls = match md.get_item("exact_cls")? {
            Some(v) if !v.is_none() => Some(v.unbind()),
            _ => None,
        };
        members.push(UnionMemberSpec {
            node: req_usize(md, "node")?,
            repr_text: req_str(md, "repr_text")?,
            is_record: req_bool(md, "is_record")?,
            exact_cls,
        });
    }
    Ok(UnionSpec {
        takes_none,
        members,
        has_multiple_records,
        is_outcome_union,
        compares_scalars,
        compares_arrays,
        compares_objects,
        none_error_text,
        py_members_tuple,
    })
}
