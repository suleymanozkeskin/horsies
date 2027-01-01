//! Shared compiled type plan and streaming byte checker for all clients.
//!
//! Both Python (PyO3) and TypeScript (Node-API) compile their declared types
//! once into a [`TypePlanDesc`] (`{ root, nodes }`) -> [`CompiledTypePlan`].
//! One core engine enforces strict UTF-8, RFC 8259 JSON, duplicate-key
//! rejection, lone-surrogate rejection, depth limits (`200` user value / `300`
//! stored), scalar wire formats, record marks, record unions, recursive types,
//! and `JSON.parse` exactness hazard reporting (`BIG_INT`, `INDEX_KEY_ORDER`,
//! `INTEGRAL_FLOAT`) so the clients never drift.

mod check;
mod parse_ranges;
mod union_scan;

use std::collections::{HashMap, HashSet};

use serde::Deserialize;

pub use self::check::{
    ByteCheckStepper, CheckFailure, CheckFailureCode, CheckMode, CheckOk, HazardPathSeg,
    JsonParseHazard, JsonParseHazardKind, PackedCheckOk, PackedCheckStep,
};
pub use self::parse_ranges::ParseRanges;

/// Index into `TypePlanDesc::nodes` / `CompiledTypePlan::nodes`.
pub type NodeId = usize;

/// Plain JSON description of a declared type, shared by Python and TypeScript.
///
/// Recursive types (`h.recursive`, self-referential Python types) reserve a
/// `NodeId` index and reference it directly from descendant nodes.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TypePlanDesc {
    pub root: NodeId,
    pub nodes: Vec<TypeNodeDesc>,
}

/// Range bound for an integer node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IntRange {
    /// Any JSON integer up to `MAX_INT_DIGITS` (Python `int`).
    #[default]
    Any,
    /// JavaScript safe integer range `-(2^53 - 1)..=(2^53 - 1)` (TS `h.int()`).
    SafeI53,
    /// Signed 64-bit integer `i64::MIN..=i64::MAX` (TS `h.int64()`).
    I64,
}

/// Which Perennial opaque ID / token text form an `opaque_id` node checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub enum OpaqueIdKind {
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
    pub const fn class_name(self) -> &'static str {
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
}

/// One typed literal value carried by `literal`, `enum`, or `record_union`
/// member literal constraints.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum LiteralToken {
    Null,
    Bool {
        value: bool,
    },
    /// Exact decimal text of an integer (handles arbitrary-precision ints).
    Int {
        value: String,
    },
    Float {
        value: f64,
    },
    Str {
        value: String,
    },
    /// Canonical compact JSON text for compound literal/enum values (lists/objects).
    Json {
        canonical: String,
    },
}

/// One declared field of a `record` node.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecordFieldDesc {
    pub name: String,
    pub node: NodeId,
    pub required: bool,
    /// Says that `node` is a literal. The check reads the node itself.
    #[serde(default)]
    pub is_literal: bool,
}

/// Literal field constraint inside a `record_union` member (matches
/// `check::inputs::RecordLiteralField`).
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnionLiteralFieldDesc {
    pub name: String,
    pub values: Vec<LiteralToken>,
}

/// One member of a `record_union` node (matches `check::inputs::RecordMemberShape`
/// and TypeScript `h.union`).
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecordUnionMemberDesc {
    pub node: NodeId,
    pub name: String,
    pub fields: Vec<String>,
    pub required: Vec<String>,
    #[serde(default)]
    pub literals: Vec<UnionLiteralFieldDesc>,
}

/// One member of a general `union` node.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnionMemberDesc {
    pub node: NodeId,
    pub repr: String,
    /// Says that `node` is a record. The check tries each member in order.
    #[serde(default)]
    pub is_record: bool,
}

/// One node in [`TypePlanDesc::nodes`].
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TypeNodeDesc {
    Any,
    None,
    Never,
    Bool,
    Int {
        #[serde(default)]
        range: IntRange,
    },
    Float,
    Str,
    Bytes,
    EncodedValue,
    Uuid,
    Datetime,
    Date,
    Time,
    PlainDatetime,
    Duration,
    Decimal,
    OpaqueId {
        id_kind: OpaqueIdKind,
    },
    TaskRunRef,
    DurableRunRef,
    GraphRunRef,
    Literal {
        values: Vec<LiteralToken>,
        #[serde(default)]
        display: Option<String>,
    },
    Enum {
        name: String,
        values: Vec<LiteralToken>,
        #[serde(default)]
        allow_int_for_float: bool,
        #[serde(default)]
        open_fallback: bool,
    },
    Array {
        item: NodeId,
    },
    Tuple {
        items: Vec<NodeId>,
    },
    Map {
        key: NodeId,
        value: NodeId,
        #[serde(default = "default_true")]
        key_is_plain_str: bool,
    },
    Record {
        name: String,
        fields: Vec<RecordFieldDesc>,
        #[serde(default)]
        allow_missing: bool,
    },
    Optional {
        inner: NodeId,
    },
    RecordUnion {
        #[serde(default)]
        takes_none: bool,
        members: Vec<RecordUnionMemberDesc>,
    },
    Union {
        #[serde(default)]
        takes_none: bool,
        members: Vec<UnionMemberDesc>,
    },
    Completed {
        inner: NodeId,
    },
    OpaquePassthrough {
        name: String,
    },
}

const fn default_true() -> bool {
    true
}

/// Why a [`TypePlanDesc`] failed to compile.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TypePlanError {
    #[error("invalid type plan JSON: {0}")]
    InvalidJson(String),
    #[error("type plan has no nodes")]
    EmptyNodes,
    #[error("type plan root node {root} is out of range (nodes: {len})")]
    RootOutOfRange { root: usize, len: usize },
    #[error("node {from} references out-of-range node {target} (nodes: {len})")]
    NodeOutOfRange {
        from: usize,
        target: usize,
        len: usize,
    },
    #[error("record {record:?} repeats field name {field:?}")]
    DuplicateField { record: String, field: String },
    #[error("node {node} has a non-finite float literal")]
    NonFiniteLiteral { node: usize },
    #[error("union node {node} has no members")]
    EmptyUnion { node: usize },
}

/// Bitmask of allowed JSON value kinds for a `literal` or `enum` node.
pub(crate) const KIND_NULL: u8 = 1 << 0;
pub(crate) const KIND_BOOL: u8 = 1 << 1;
pub(crate) const KIND_INT: u8 = 1 << 2;
pub(crate) const KIND_FLOAT: u8 = 1 << 3;
pub(crate) const KIND_STR: u8 = 1 << 4;
pub(crate) const KIND_ARRAY: u8 = 1 << 5;
pub(crate) const KIND_OBJECT: u8 = 1 << 6;

#[derive(Debug, Clone)]
pub struct CompiledLiteralSet {
    pub(crate) allowed_kinds: u8,
    pub(crate) has_null: bool,
    pub(crate) has_true: bool,
    pub(crate) has_false: bool,
    pub(crate) ints: HashSet<String>,
    pub(crate) floats: Vec<f64>,
    pub(crate) strs: HashSet<String>,
    pub(crate) json_canonicals: HashSet<String>,
}

impl CompiledLiteralSet {
    fn compile(
        node_idx: usize,
        values: &[LiteralToken],
        allow_int_for_float: bool,
    ) -> Result<Self, TypePlanError> {
        let mut allowed_kinds = 0u8;
        let mut has_null = false;
        let mut has_true = false;
        let mut has_false = false;
        let mut ints = HashSet::new();
        let mut floats = Vec::new();
        let mut strs = HashSet::new();
        let mut json_canonicals = HashSet::new();
        for tok in values {
            match tok {
                LiteralToken::Null => {
                    allowed_kinds |= KIND_NULL;
                    has_null = true;
                }
                LiteralToken::Bool { value } => {
                    allowed_kinds |= KIND_BOOL;
                    if *value {
                        has_true = true;
                    } else {
                        has_false = true;
                    }
                }
                LiteralToken::Int { value } => {
                    allowed_kinds |= KIND_INT;
                    let _ = ints.insert(value.clone());
                }
                LiteralToken::Float { value } => {
                    if !value.is_finite() {
                        return Err(TypePlanError::NonFiniteLiteral { node: node_idx });
                    }
                    allowed_kinds |= KIND_FLOAT;
                    if allow_int_for_float {
                        allowed_kinds |= KIND_INT;
                    }
                    floats.push(*value);
                }
                LiteralToken::Str { value } => {
                    allowed_kinds |= KIND_STR;
                    let _ = strs.insert(value.clone());
                }
                LiteralToken::Json { canonical } => {
                    let trimmed = canonical.trim_start();
                    if trimmed.starts_with('[') {
                        allowed_kinds |= KIND_ARRAY;
                    } else if trimmed.starts_with('{') {
                        allowed_kinds |= KIND_OBJECT;
                    }
                    let _ = json_canonicals.insert(canonical.clone());
                }
            }
        }
        Ok(Self {
            allowed_kinds,
            has_null,
            has_true,
            has_false,
            ints,
            floats,
            strs,
            json_canonicals,
        })
    }
}

#[derive(Debug, Clone)]
pub struct CompiledRecordField {
    pub name: String,
    pub node: NodeId,
    pub required: bool,
}

#[derive(Debug, Clone)]
pub struct CompiledRecord {
    pub name: String,
    pub fields: Vec<CompiledRecordField>,
    pub index: HashMap<String, usize>,
    pub(crate) allow_missing: bool,
}

impl CompiledRecord {
    #[inline]
    pub fn lookup(&self, key: &str) -> Option<usize> {
        if self.fields.len() <= 8 {
            self.fields.iter().position(|f| f.name == key)
        } else {
            self.index.get(key).copied()
        }
    }
}

/// The field that names the member of a union of records: each member requires it, with texts of its own.
#[derive(Debug, Clone)]
pub struct FastRecordDiscriminant {
    pub field: String,
    /// The node of the member of each text.
    pub by_str: Vec<(String, NodeId)>,
}

#[derive(Debug, Clone)]
pub struct CompiledUnionMember {
    pub node: NodeId,
    pub name: String,
    pub known: HashSet<String>,
    pub required: Vec<String>,
    pub literals: Vec<(String, CompiledLiteralSet)>,
}

#[derive(Debug, Clone)]
pub struct CompiledGeneralUnionMember {
    pub node: NodeId,
    pub repr: String,
}

#[derive(Debug, Clone)]
pub enum CompiledNode {
    Any,
    None,
    Never,
    Bool,
    Int {
        range: IntRange,
    },
    Float,
    Str,
    Bytes,
    EncodedValue,
    Uuid,
    Datetime,
    Date,
    Time,
    PlainDatetime,
    Duration,
    Decimal,
    OpaqueId(OpaqueIdKind),
    TaskRunRef,
    DurableRunRef,
    GraphRunRef,
    Literal {
        set: CompiledLiteralSet,
        display: String,
    },
    Enum {
        name: String,
        set: CompiledLiteralSet,
        allow_int_for_float: bool,
        open_fallback: bool,
    },
    Array {
        item: NodeId,
    },
    Tuple {
        items: Vec<NodeId>,
    },
    Map {
        key: NodeId,
        value: NodeId,
        key_is_plain_str: bool,
    },
    Record(CompiledRecord),
    Optional {
        inner: NodeId,
    },
    RecordUnion {
        takes_none: bool,
        members: Vec<CompiledUnionMember>,
        /// None: no field names each member, so the choice needs a scan of the whole object.
        fast_discriminant: Option<FastRecordDiscriminant>,
    },
    Union {
        takes_none: bool,
        members: Vec<CompiledGeneralUnionMember>,
    },
    Completed {
        inner: NodeId,
    },
    OpaquePassthrough,
}

/// Immutable compiled type plan shared across Python and TypeScript.
///
/// Zero internal mutability and zero locks: safe to share across threads (`Send + Sync`).
#[derive(Debug, Clone)]
pub struct CompiledTypePlan {
    pub root: NodeId,
    pub nodes: Vec<CompiledNode>,
}

impl CompiledTypePlan {
    /// Parse and compile a JSON [`TypePlanDesc`].
    pub fn from_json(desc_json: &str) -> Result<Self, TypePlanError> {
        let desc: TypePlanDesc = serde_json::from_str(desc_json)
            .map_err(|err| TypePlanError::InvalidJson(err.to_string()))?;
        Self::from_desc(desc)
    }

    /// Compile a [`TypePlanDesc`], verifying all node references and building
    /// per-node lookup tables once.
    pub fn from_desc(desc: TypePlanDesc) -> Result<Self, TypePlanError> {
        let len = desc.nodes.len();
        if len == 0 {
            return Err(TypePlanError::EmptyNodes);
        }
        if desc.root >= len {
            return Err(TypePlanError::RootOutOfRange {
                root: desc.root,
                len,
            });
        }
        let check_ref = |from: usize, target: usize| -> Result<(), TypePlanError> {
            if target >= len {
                Err(TypePlanError::NodeOutOfRange { from, target, len })
            } else {
                Ok(())
            }
        };

        let mut compiled = Vec::with_capacity(len);
        for (idx, node) in desc.nodes.into_iter().enumerate() {
            let cn = match node {
                TypeNodeDesc::Any => CompiledNode::Any,
                TypeNodeDesc::None => CompiledNode::None,
                TypeNodeDesc::Never => CompiledNode::Never,
                TypeNodeDesc::Bool => CompiledNode::Bool,
                TypeNodeDesc::Int { range } => CompiledNode::Int { range },
                TypeNodeDesc::Float => CompiledNode::Float,
                TypeNodeDesc::Str => CompiledNode::Str,
                TypeNodeDesc::Bytes => CompiledNode::Bytes,
                TypeNodeDesc::EncodedValue => CompiledNode::EncodedValue,
                TypeNodeDesc::Uuid => CompiledNode::Uuid,
                TypeNodeDesc::Datetime => CompiledNode::Datetime,
                TypeNodeDesc::Date => CompiledNode::Date,
                TypeNodeDesc::Time => CompiledNode::Time,
                TypeNodeDesc::PlainDatetime => CompiledNode::PlainDatetime,
                TypeNodeDesc::Duration => CompiledNode::Duration,
                TypeNodeDesc::Decimal => CompiledNode::Decimal,
                TypeNodeDesc::OpaqueId { id_kind } => CompiledNode::OpaqueId(id_kind),
                TypeNodeDesc::TaskRunRef => CompiledNode::TaskRunRef,
                TypeNodeDesc::DurableRunRef => CompiledNode::DurableRunRef,
                TypeNodeDesc::GraphRunRef => CompiledNode::GraphRunRef,
                TypeNodeDesc::Literal { values, display } => {
                    let set = CompiledLiteralSet::compile(idx, &values, false)?;
                    let display = display.unwrap_or_else(|| "Literal".to_owned());
                    CompiledNode::Literal { set, display }
                }
                TypeNodeDesc::Enum {
                    name,
                    values,
                    allow_int_for_float,
                    open_fallback,
                } => {
                    let set = CompiledLiteralSet::compile(idx, &values, allow_int_for_float)?;
                    CompiledNode::Enum {
                        name,
                        set,
                        allow_int_for_float,
                        open_fallback,
                    }
                }
                TypeNodeDesc::Array { item } => {
                    check_ref(idx, item)?;
                    CompiledNode::Array { item }
                }
                TypeNodeDesc::Tuple { items } => {
                    for &item in &items {
                        check_ref(idx, item)?;
                    }
                    CompiledNode::Tuple { items }
                }
                TypeNodeDesc::Map {
                    key,
                    value,
                    key_is_plain_str,
                } => {
                    check_ref(idx, key)?;
                    check_ref(idx, value)?;
                    CompiledNode::Map {
                        key,
                        value,
                        key_is_plain_str,
                    }
                }
                TypeNodeDesc::Record {
                    name,
                    fields,
                    allow_missing,
                } => {
                    let mut compiled_fields = Vec::with_capacity(fields.len());
                    let mut index = HashMap::with_capacity(fields.len());
                    for (fi, f) in fields.into_iter().enumerate() {
                        check_ref(idx, f.node)?;
                        if index.insert(f.name.clone(), fi).is_some() {
                            return Err(TypePlanError::DuplicateField {
                                record: name,
                                field: f.name,
                            });
                        }
                        compiled_fields.push(CompiledRecordField {
                            name: f.name,
                            node: f.node,
                            required: f.required,
                        });
                    }
                    CompiledNode::Record(CompiledRecord {
                        name,
                        fields: compiled_fields,
                        index,
                        allow_missing,
                    })
                }
                TypeNodeDesc::Optional { inner } => {
                    check_ref(idx, inner)?;
                    CompiledNode::Optional { inner }
                }
                TypeNodeDesc::RecordUnion {
                    takes_none,
                    members,
                } => {
                    if members.is_empty() && !takes_none {
                        return Err(TypePlanError::EmptyUnion { node: idx });
                    }
                    let mut out_members = Vec::with_capacity(members.len());
                    for m in members {
                        check_ref(idx, m.node)?;
                        let known: HashSet<String> = m.fields.into_iter().collect();
                        let mut literals = Vec::with_capacity(m.literals.len());
                        for lf in m.literals {
                            let set = CompiledLiteralSet::compile(idx, &lf.values, false)?;
                            literals.push((lf.name, set));
                        }
                        out_members.push(CompiledUnionMember {
                            node: m.node,
                            name: m.name,
                            known,
                            required: m.required,
                            literals,
                        });
                    }
                    let fast_discriminant = if takes_none {
                        None
                    } else {
                        build_fast_record_discriminant(&out_members)
                    };
                    CompiledNode::RecordUnion {
                        takes_none,
                        members: out_members,
                        fast_discriminant,
                    }
                }
                TypeNodeDesc::Union {
                    takes_none,
                    members,
                } => {
                    if members.is_empty() && !takes_none {
                        return Err(TypePlanError::EmptyUnion { node: idx });
                    }
                    let mut out_members = Vec::with_capacity(members.len());
                    for m in members {
                        check_ref(idx, m.node)?;
                        out_members.push(CompiledGeneralUnionMember {
                            node: m.node,
                            repr: m.repr,
                        });
                    }
                    CompiledNode::Union {
                        takes_none,
                        members: out_members,
                    }
                }
                TypeNodeDesc::Completed { inner } => {
                    check_ref(idx, inner)?;
                    CompiledNode::Completed { inner }
                }
                TypeNodeDesc::OpaquePassthrough { .. } => CompiledNode::OpaquePassthrough,
            };
            compiled.push(cn);
        }

        Ok(Self {
            root: desc.root,
            nodes: compiled,
        })
    }

    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    /// The name of the field `field` of the record at the node `record`.
    fn field_name(&self, record: NodeId, field: usize) -> &str {
        let CompiledNode::Record(record) = &self.nodes[record] else {
            unreachable!("a frame of a record is at the node of a record");
        };
        &record.fields[field].name
    }
}

/// Build a single-pass string discriminant lookup when every member of a
/// `record_union` requires the same field with disjoint pure-string literals.
fn build_fast_record_discriminant(
    members: &[CompiledUnionMember],
) -> Option<FastRecordDiscriminant> {
    let first = members.first()?;
    if members.len() < 2 {
        return None;
    }
    'candidate: for (field_name, first_set) in &first.literals {
        if first_set.allowed_kinds != KIND_STR
            || first_set.strs.is_empty()
            || !first.required.iter().any(|r| r == field_name)
        {
            continue;
        }
        let mut by_str: Vec<(String, NodeId)> = Vec::new();
        let mut seen: HashSet<&str> = HashSet::new();
        for m in members {
            if !m.required.iter().any(|r| r == field_name) {
                continue 'candidate;
            }
            let Some((_, lset)) = m.literals.iter().find(|(n, _)| n == field_name) else {
                continue 'candidate;
            };
            if lset.allowed_kinds != KIND_STR || lset.strs.is_empty() {
                continue 'candidate;
            }
            for s in &lset.strs {
                if !seen.insert(s.as_str()) {
                    continue 'candidate;
                }
                by_str.push((s.clone(), m.node));
            }
        }
        return Some(FastRecordDiscriminant {
            field: field_name.clone(),
            by_str,
        });
    }
    None
}
