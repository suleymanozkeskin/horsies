//! The encode plan in the extension: a closed list of nodes, built once
//! from the description that `horsies.core.codec.encode_plan` compiles from
//! the core schema of a declared type.
//!
//! A node refers to its children by index, so a recursive type is a cycle
//! of indexes. The walker bounds each walk by the depth of the value.

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyInt, PyList, PyString, PyTuple};

/// A value that a `Literal` or a tag holds. Only these three types have a
/// plan node: any other literal is a unit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum LiteralValue {
    Text(String),
    Integer(i64),
    Boolean(bool),
}

/// The scalar types that a union of plain scalars holds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct ScalarMembers {
    pub(super) boolean: bool,
    pub(super) integer: bool,
    pub(super) float: bool,
    pub(super) text: bool,
}

/// How the fields of an instance are read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FieldAccess {
    /// From the dict of the instance (a model, a dataclass).
    InstanceDict,
    /// From the slots of the class (a dataclass with `slots=True`).
    Slots,
}

/// One declared field of a record.
pub(super) struct Field {
    /// The name, as the key that is written.
    pub(super) name: String,
    /// The same name as a Python `str`, whose hash is computed once.
    pub(super) key: Py<PyString>,
    pub(super) node: usize,
}

/// A model or a dataclass whose dump is its declared fields in order.
pub(super) struct Record {
    pub(super) class: Py<PyAny>,
    pub(super) access: FieldAccess,
    pub(super) fields: Vec<Field>,
}

/// One class of a tagged union: its record, and the tags that choose it.
pub(super) struct TaggedChoice {
    pub(super) class: Py<PyAny>,
    pub(super) record: usize,
    /// The position of the discriminator among the fields of the record.
    /// Set when the whole plan is built, since the record can come after
    /// the tagged node in the list.
    pub(super) discriminator_field: usize,
    pub(super) tags: Vec<LiteralValue>,
}

/// A union of records that one field of each tells apart.
pub(super) struct Tagged {
    pub(super) discriminator: String,
    pub(super) choices: Vec<TaggedChoice>,
}

pub(super) enum Kind {
    None,
    Boolean,
    Integer,
    Float,
    Text,
    JsonValue,
    /// A position that pydantic runs: no value of it is written here.
    Unit,
    List(usize),
    Tuple(Vec<usize>),
    TupleVariadic(usize),
    /// A dict with `str` keys, and the node of its values.
    Dict(usize),
    Nullable(usize),
    Literal(Vec<LiteralValue>),
    ScalarUnion(ScalarMembers),
    Record(Record),
    Tagged(Tagged),
}

pub(super) struct Node {
    pub(super) kind: Kind,
    /// Pydantic for this position, for a value that `kind` does not write.
    /// Every kind has one except `JsonValue`, which accepts or refuses each
    /// value itself (`Plan::from_description` refuses a description that
    /// leaves any other kind without one).
    pub(super) codec: Option<Py<PyAny>>,
}

/// The plan of one declared type.
pub(super) struct Plan {
    pub(super) nodes: Vec<Node>,
    pub(super) root: usize,
}

fn malformed(what: &str) -> PyErr {
    PyValueError::new_err(format!("a plan node is malformed: {what}"))
}

fn index_of(item: &Bound<'_, PyAny>, count: usize) -> PyResult<usize> {
    let index: usize = item.extract()?;
    match index < count {
        true => Ok(index),
        false => Err(malformed("a child index is outside the plan")),
    }
}

fn literal_of(item: &Bound<'_, PyAny>) -> PyResult<LiteralValue> {
    // `bool` is a subclass of `int`: test it first, and by exact type.
    if item.is_exact_instance_of::<PyBool>() {
        return Ok(LiteralValue::Boolean(item.extract()?));
    }
    if item.is_exact_instance_of::<PyInt>() {
        return Ok(LiteralValue::Integer(item.extract()?));
    }
    if item.is_exact_instance_of::<PyString>() {
        return Ok(LiteralValue::Text(item.extract()?));
    }
    Err(malformed("a literal is not a bool, an int or a str"))
}

fn literals_of(items: &Bound<'_, PyAny>) -> PyResult<Vec<LiteralValue>> {
    items.try_iter()?.map(|item| literal_of(&item?)).collect()
}

fn members_of(names: &Bound<'_, PyTuple>) -> PyResult<ScalarMembers> {
    let mut members = ScalarMembers::default();
    for name in names.iter() {
        match name.extract::<String>()?.as_str() {
            "bool" => members.boolean = true,
            "int" => members.integer = true,
            "float" => members.float = true,
            "str" => members.text = true,
            other => return Err(malformed(&format!("a union member {other:?}"))),
        }
    }
    Ok(members)
}

fn access_of(name: &str) -> PyResult<FieldAccess> {
    match name {
        "dict" => Ok(FieldAccess::InstanceDict),
        "slots" => Ok(FieldAccess::Slots),
        other => Err(malformed(&format!("a field access {other:?}"))),
    }
}

fn fields_of(py: Python<'_>, items: &Bound<'_, PyAny>, count: usize) -> PyResult<Vec<Field>> {
    let mut fields = Vec::new();
    for item in items.try_iter()? {
        let pair = item?.cast_into::<PyTuple>()?;
        let name: String = pair.get_item(0)?.extract()?;
        fields.push(Field {
            key: PyString::new(py, &name).unbind(),
            name,
            node: index_of(&pair.get_item(1)?, count)?,
        });
    }
    Ok(fields)
}

fn record_of(py: Python<'_>, args: &Bound<'_, PyTuple>, count: usize) -> PyResult<Record> {
    Ok(Record {
        class: args.get_item(0)?.unbind(),
        access: access_of(&args.get_item(1)?.extract::<String>()?)?,
        fields: fields_of(py, &args.get_item(2)?, count)?,
    })
}

/// The classes of a tagged union. The position of the discriminator among
/// the fields of each record is set by `resolve_discriminators`.
fn tagged_of(args: &Bound<'_, PyTuple>, count: usize) -> PyResult<Tagged> {
    let discriminator: String = args.get_item(0)?.extract()?;
    let mut choices = Vec::new();
    for entry in args.get_item(1)?.try_iter()? {
        let entry = entry?.cast_into::<PyTuple>()?;
        choices.push(TaggedChoice {
            class: entry.get_item(0)?.unbind(),
            record: index_of(&entry.get_item(1)?, count)?,
            discriminator_field: 0,
            tags: literals_of(&entry.get_item(2)?)?,
        });
    }
    Ok(Tagged {
        discriminator,
        choices,
    })
}

fn kind_of(py: Python<'_>, name: &str, args: &Bound<'_, PyTuple>, count: usize) -> PyResult<Kind> {
    let child = |at: usize| -> PyResult<usize> { index_of(&args.get_item(at)?, count) };
    match name {
        "none" => Ok(Kind::None),
        "bool" => Ok(Kind::Boolean),
        "int" => Ok(Kind::Integer),
        "float" => Ok(Kind::Float),
        "str" => Ok(Kind::Text),
        "json_value" => Ok(Kind::JsonValue),
        "unit" => Ok(Kind::Unit),
        "list" => Ok(Kind::List(child(0)?)),
        "tuple" => Ok(Kind::Tuple(
            args.iter()
                .map(|item| index_of(&item, count))
                .collect::<PyResult<Vec<usize>>>()?,
        )),
        "tuple_variadic" => Ok(Kind::TupleVariadic(child(0)?)),
        "dict" => Ok(Kind::Dict(child(0)?)),
        "nullable" => Ok(Kind::Nullable(child(0)?)),
        "literal" => Ok(Kind::Literal(literals_of(args.as_any())?)),
        "scalar_union" => Ok(Kind::ScalarUnion(members_of(args)?)),
        "record" => Ok(Kind::Record(record_of(py, args, count)?)),
        "tagged" => Ok(Kind::Tagged(tagged_of(args, count)?)),
        other => Err(malformed(&format!("a node kind {other:?}"))),
    }
}

impl Plan {
    /// Build the plan from its description: a list of `(kind, args,
    /// codec)`, and the index of the root.
    ///
    /// Raises `ValueError` for a description that does not fit: the
    /// compile in Python and this type are one contract, so that is a
    /// defect.
    pub(super) fn from_description(
        py: Python<'_>,
        description: &Bound<'_, PyList>,
        root: usize,
    ) -> PyResult<Self> {
        let count = description.len();
        if root >= count {
            return Err(malformed("the root is outside the plan"));
        }
        let mut nodes: Vec<Node> = Vec::with_capacity(count);
        for item in description.iter() {
            let spec = item.cast_into::<PyTuple>()?;
            if spec.len() != 3 {
                return Err(malformed("a node has not three parts"));
            }
            let name: String = spec.get_item(0)?.extract()?;
            let args = spec.get_item(1)?.cast_into::<PyTuple>()?;
            let codec = spec.get_item(2)?;
            let kind = kind_of(py, &name, &args, count)?;
            if codec.is_none() && !matches!(kind, Kind::JsonValue) {
                return Err(malformed("a node that is not a JsonValue has no codec"));
            }
            nodes.push(Node {
                kind,
                codec: (!codec.is_none()).then(|| codec.unbind()),
            });
        }
        resolve_discriminators(&mut nodes)?;
        Ok(Self { nodes, root })
    }
}

/// Set `discriminator_field` of each choice of each tagged node: the
/// position of the discriminator among the fields of the record that the
/// choice names.
fn resolve_discriminators(nodes: &mut [Node]) -> PyResult<()> {
    let mut positions: Vec<(usize, usize, usize)> = Vec::new();
    for (index, node) in nodes.iter().enumerate() {
        let Kind::Tagged(tagged) = &node.kind else {
            continue;
        };
        for (choice_index, choice) in tagged.choices.iter().enumerate() {
            let position = match nodes.get(choice.record).map(|record| &record.kind) {
                Some(Kind::Record(held)) => held
                    .fields
                    .iter()
                    .position(|field| field.name == tagged.discriminator),
                Some(_) | None => None,
            };
            let position = position
                .ok_or_else(|| malformed("a tagged choice names no discriminator field"))?;
            positions.push((index, choice_index, position));
        }
    }
    for (index, choice_index, position) in positions {
        if let Some(Node {
            kind: Kind::Tagged(tagged),
            ..
        }) = nodes.get_mut(index)
        {
            if let Some(choice) = tagged.choices.get_mut(choice_index) {
                choice.discriminator_field = position;
            }
        }
    }
    Ok(())
}
