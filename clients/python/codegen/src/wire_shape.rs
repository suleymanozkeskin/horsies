//! Recursive Python dataclass, encoder, and decoder code generation over
//! `perennial_core::operations::wire::shape::WireType`.
//!
//! Each `Record` becomes a frozen record class; each `Tagged` union becomes one
//! class per variant plus a PEP 695 union alias. Every generated name is derived
//! from its root prefix and field path, so names are unique.
//!
//! Equal shapes share one class and one codec: the first name declares them, and
//! each later name is an alias of the first. A class costs memory and import time
//! in every process, and one shape stands in many answers. Two shapes are equal
//! when their field (or variant), their members and their codec are equal. The
//! field counts because the readers of a variant take its name from the end of
//! the class name.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet};

use perennial_core::operations::wire::shape::{Presence, WireField, WireType, WireVariant};

use crate::python_text::{pascal_case, python_field_name, string_literal};

/// Whether a generated codec encodes Python values to wire JSON or decodes
/// wire JSON back into Python values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Encode,
    Decode,
}

/// Accumulated generated Python code for one module.
#[derive(Default)]
pub struct ShapeEmitter {
    /// Emitted type definitions (`class ...`, `type ...`).
    pub types: String,
    /// Emitted encoder and decoder helper functions.
    pub helpers: String,
    /// The names of shapes that an earlier name declared (`Later = First`).
    pub aliases: String,
    /// Exported top-level type names, in declaration order.
    pub exports: Vec<String>,
    /// Set of declared type names to guarantee uniqueness.
    declared: BTreeSet<String>,
    /// The name that declared each shape.
    shapes: BTreeMap<ShapeText, String>,
    /// The name whose class and codec each declared name uses.
    declared_by: BTreeMap<String, String>,
}

/// Stands for the own name of a shape in its texts, so that equal shapes have
/// equal texts.
const OWN_NAME: &str = "@@";

/// The generated texts of a shape with [`OWN_NAME`] for its name.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct ShapeText {
    /// The name of its field, with the variant when it is one.
    local_name: String,
    definition: String,
    codec: String,
}

/// The name of a shape: the whole path, and its last part.
#[derive(Debug, Clone)]
struct ShapeName {
    path: String,
    local: String,
}

impl ShapeName {
    /// The name of the member `field` of this record.
    fn field(&self, field: &str) -> Self {
        let local = pascal_case(field);
        Self {
            path: format!("{}{local}", self.path),
            local,
        }
    }

    /// The name of the variant `tag` of this union, or of a part of this list or map.
    fn part(&self, part: &str) -> Self {
        Self {
            path: format!("{}{part}", self.path),
            local: format!("{}{part}", self.local),
        }
    }
}

impl ShapeEmitter {
    /// Create an empty emitter.
    pub fn new() -> Self {
        Self::default()
    }

    /// Emit all types and helpers for `ty` under the name `owner` + `root`, and
    /// return its Python type annotation.
    pub fn emit_type(
        &mut self,
        owner: &str,
        root: &str,
        ty: &WireType,
        direction: Direction,
    ) -> String {
        let name = ShapeName {
            path: format!("{owner}{root}"),
            local: root.to_owned(),
        };
        self.declare_shape(&name, ty, direction)
    }

    /// The name whose class and codec the declared name `path` uses.
    fn declarer(&self, path: &str) -> &str {
        self.declared_by
            .get(path)
            .unwrap_or_else(|| panic!("the wire shape {path} is used before its declaration"))
    }

    /// Declares the shape `name` with its texts, or makes it an alias of the
    /// name that declared the same shape. Returns the name of the class.
    fn share(&mut self, name: &ShapeName, definition: String, codec: String) -> String {
        let path = &name.path;
        assert!(
            self.declared.insert(path.clone()),
            "duplicate generated wire type name: {path}"
        );
        self.exports.push(path.clone());
        let text = ShapeText {
            local_name: name.local.clone(),
            definition,
            codec,
        };
        let first = match self.shapes.get(&text) {
            Some(first) => {
                self.aliases.push_str(&format!("{path} = {first}\n"));
                first.clone()
            }
            None => {
                self.types
                    .push_str(&text.definition.replace(OWN_NAME, path));
                self.helpers.push_str(&text.codec.replace(OWN_NAME, path));
                self.shapes.insert(text, path.clone());
                path.clone()
            }
        };
        self.declared_by.insert(path.clone(), first.clone());
        first
    }

    /// Declare all nested dataclasses/unions for `ty` and return its Python
    /// type annotation.
    fn declare_shape(&mut self, name: &ShapeName, ty: &WireType, direction: Direction) -> String {
        match ty {
            WireType::Bool => "bool".to_owned(),
            WireType::Text { .. } => "str".to_owned(),
            WireType::Integer { .. } | WireType::DecimalText { .. } => "int".to_owned(),
            WireType::Uuid => "uuid.UUID".to_owned(),
            WireType::EpochMicros => "datetime".to_owned(),
            WireType::Micros { .. } => "timedelta".to_owned(),
            WireType::Slot { .. } => "bytes".to_owned(),
            WireType::Document { .. } => "object".to_owned(),
            WireType::List { item, .. } => {
                let inner = self.declare_shape(&name.part("Item"), item, direction);
                match direction {
                    Direction::Encode => format!("Sequence[{inner}]"),
                    Direction::Decode => format!("tuple[{inner}, ...]"),
                }
            }
            WireType::Map { value, .. } => {
                let inner = self.declare_shape(&name.part("Value"), value, direction);
                match direction {
                    Direction::Encode => format!("Mapping[str, {inner}]"),
                    Direction::Decode => format!("dict[str, {inner}]"),
                }
            }
            WireType::Optional(inner) => {
                let inner_ty = self.declare_shape(name, inner, direction);
                format!("{inner_ty} | None")
            }
            WireType::Choice(texts) => {
                let literals: Vec<String> = texts.iter().map(|t| string_literal(t)).collect();
                format!("Literal[{}]", literals.join(", "))
            }
            WireType::Record(fields) => self.declare_record(name, fields, direction),
            WireType::Tagged { tag, variants } => {
                self.declare_tagged(name, tag, variants, direction)
            }
        }
    }

    fn declare_record(
        &mut self,
        name: &ShapeName,
        fields: &[WireField],
        direction: Direction,
    ) -> String {
        let mut field_types: Vec<(String, &WireField, String)> = Vec::with_capacity(fields.len());
        for field in fields {
            let base_ty = self.declare_shape(&name.field(field.name), &field.ty, direction);
            let annotated = match field.presence {
                Presence::Required => base_ty,
                Presence::Optional => optional_annotation(&base_ty),
            };
            field_types.push((python_field_name(field.name), field, annotated));
        }
        let definition = render_dataclass(OWN_NAME, &field_types);
        let codec = match direction {
            Direction::Encode => self.record_encoder(name, fields),
            Direction::Decode => self.record_decoder(name, fields),
        };
        self.share(name, definition, codec)
    }

    fn declare_tagged(
        &mut self,
        name: &ShapeName,
        tag: &str,
        variants: &[WireVariant],
        direction: Direction,
    ) -> String {
        let mut classes: Vec<(&str, String)> = Vec::with_capacity(variants.len());
        for variant in variants {
            let of_variant = name.part(&pascal_case(variant.tag));
            let class = self.declare_record(&of_variant, variant.fields, direction);
            classes.push((variant.tag, class));
        }
        let members: Vec<&str> = classes.iter().map(|(_, class)| class.as_str()).collect();
        let distinct: BTreeSet<&&str> = members.iter().collect();
        assert_eq!(
            distinct.len(),
            members.len(),
            "two variants of {} have one class",
            name.path
        );
        let definition = format!("\n\ntype {OWN_NAME} = {}\n", members.join(" | "));
        let codec = match direction {
            Direction::Encode => tagged_encoder(tag, &classes),
            Direction::Decode => tagged_decoder(tag, &classes),
        };
        self.share(name, definition, codec)
    }

    /// The encoder of the record `name` under [`OWN_NAME`].
    fn record_encoder(&self, name: &ShapeName, fields: &[WireField]) -> String {
        let mut out = format!(
            "\n\ndef _enc_{OWN_NAME}(val: {OWN_NAME}, enc: WireEncoder) -> dict[str, object]:\n"
        );
        out.push_str("    obj: dict[str, object] = {}\n");
        for field in fields {
            let py_name = python_field_name(field.name);
            let child_prefix = name.field(field.name).path;
            let wire_key = string_literal(field.name);
            match field.presence {
                Presence::Required => {
                    let expr =
                        self.encode_expr(&format!("val.{py_name}"), &child_prefix, &field.ty, 0);
                    out.push_str(&format!("    obj[{wire_key}] = {expr}\n"));
                }
                Presence::Optional => {
                    let inner_ty = unwrap_optional(&field.ty);
                    let non_null_expr = self.encode_expr("v", &child_prefix, inner_ty, 0);
                    out.push_str(&format!("    if (v := val.{py_name}) is not None:\n"));
                    out.push_str(&format!("        obj[{wire_key}] = {non_null_expr}\n"));
                }
            }
        }
        out.push_str("    return obj\n");
        out
    }

    /// The decoder of the record `name` under [`OWN_NAME`].
    fn record_decoder(&self, name: &ShapeName, fields: &[WireField]) -> String {
        let mut out =
            format!("\n\ndef _dec_{OWN_NAME}(raw: object, dec: WireDecoder) -> {OWN_NAME}:\n");
        if fields.is_empty() {
            out.push_str(&format!(
                "    _ = dec.expect_dict(raw, {})\n    return {OWN_NAME}()\n",
                string_literal(OWN_NAME)
            ));
            return out;
        }
        out.push_str(&format!(
            "    obj = dec.expect_dict(raw, {})\n",
            string_literal(OWN_NAME)
        ));
        for field in fields {
            let py_name = python_field_name(field.name);
            let child_prefix = name.field(field.name).path;
            let wire_key = string_literal(field.name);
            let path_lit = string_literal(&format!("{OWN_NAME}.{}", field.name));
            match field.presence {
                Presence::Required => {
                    let dec_call =
                        self.decode_expr("raw_v", &child_prefix, &field.ty, &path_lit, 0);
                    out.push_str(&format!(
                        "    if {wire_key} not in obj:\n        raise WireDecodeError(dec.in_answer('missing member {OWN_NAME}.{}'))\n",
                        field.name
                    ));
                    out.push_str(&format!("    raw_v = obj[{wire_key}]\n"));
                    out.push_str(&format!("    f_{py_name} = {dec_call}\n"));
                }
                Presence::Optional => {
                    let inner_ty = unwrap_optional(&field.ty);
                    let dec_call = self.decode_expr("raw_v", &child_prefix, inner_ty, &path_lit, 0);
                    out.push_str(&format!("    raw_v = obj.get({wire_key})\n"));
                    out.push_str(&format!(
                        "    f_{py_name} = None if raw_v is None else {dec_call}\n"
                    ));
                }
            }
        }
        out.push_str(&format!("    return {OWN_NAME}(\n"));
        for field in fields {
            let py_name = python_field_name(field.name);
            out.push_str(&format!("        {py_name}=f_{py_name},\n"));
        }
        out.push_str("    )\n");
        out
    }

    /// Build an encoder expression for any `WireType`.
    pub fn encode_expr(&self, var: &str, prefix: &str, ty: &WireType, depth: usize) -> String {
        match ty {
            WireType::Bool | WireType::Text { .. } | WireType::Integer { .. } => var.to_owned(),
            WireType::Choice(_) | WireType::Document { .. } => var.to_owned(),
            WireType::DecimalText { .. } | WireType::Uuid => format!("str({var})"),
            WireType::EpochMicros => format!("enc.epoch_micros({var})"),
            WireType::Micros { .. } => format!("enc.micros({var})"),
            WireType::Slot { .. } => format!("enc.slot({var})"),
            WireType::List { item, .. } => {
                let item_var = format!("item_{depth}");
                let item_expr =
                    self.encode_expr(&item_var, &format!("{prefix}Item"), item, depth + 1);
                format!("[{item_expr} for {item_var} in {var}]")
            }
            WireType::Map { value, .. } => {
                let mk = format!("mk_{depth}");
                let mv = format!("mv_{depth}");
                let val_expr = self.encode_expr(&mv, &format!("{prefix}Value"), value, depth + 1);
                format!("{{{mk}: {val_expr} for {mk}, {mv} in {var}.items()}}")
            }
            WireType::Optional(inner) => {
                let inner_expr = self.encode_expr(var, prefix, inner, depth);
                format!("(None if {var} is None else {inner_expr})")
            }
            WireType::Record(_) | WireType::Tagged { .. } => {
                format!("_enc_{}({var}, enc)", self.declarer(prefix))
            }
        }
    }

    /// Build a decoder expression for any `WireType`.
    pub fn decode_expr(
        &self,
        var: &str,
        prefix: &str,
        ty: &WireType,
        path_lit: &str,
        depth: usize,
    ) -> String {
        match ty {
            WireType::Bool => format!("dec.expect_bool({var}, {path_lit})"),
            WireType::Text { .. } => format!("dec.expect_str({var}, {path_lit})"),
            WireType::Integer { .. } => format!("dec.expect_int({var}, {path_lit})"),
            WireType::DecimalText { .. } => format!("dec.expect_decimal_int({var}, {path_lit})"),
            WireType::Uuid => format!("dec.expect_uuid({var}, {path_lit})"),
            WireType::EpochMicros => format!("dec.expect_epoch_micros({var}, {path_lit})"),
            WireType::Micros { .. } => format!("dec.expect_micros({var}, {path_lit})"),
            WireType::Slot { .. } => format!("dec.expect_slot({var}, {path_lit})"),
            WireType::Document { .. } => var.to_owned(),
            WireType::Choice(texts) => {
                let allowed: Vec<String> = texts.iter().map(|t| string_literal(t)).collect();
                let literal_ty = format!("Literal[{}]", allowed.join(", "));
                format!(
                    "cast({literal_ty_lit}, dec.expect_choice({var}, ({choices},), {path_lit}))",
                    literal_ty_lit = string_literal(&literal_ty),
                    choices = allowed.join(", "),
                )
            }
            WireType::List { item, .. } => {
                let item_var = format!("item_{depth}");
                let item_expr = self.decode_expr(
                    &item_var,
                    &format!("{prefix}Item"),
                    item,
                    path_lit,
                    depth + 1,
                );
                let tuple_expr = format!(
                    "tuple({item_expr} for {item_var} in dec.expect_list({var}, {path_lit}))"
                );
                if let WireType::Choice(texts) = item {
                    let allowed: Vec<String> = texts.iter().map(|t| string_literal(t)).collect();
                    let tuple_ty = format!("tuple[Literal[{}], ...]", allowed.join(", "));
                    format!("cast({}, {tuple_expr})", string_literal(&tuple_ty))
                } else {
                    tuple_expr
                }
            }
            WireType::Map { value, .. } => {
                let mk = format!("mk_{depth}");
                let mv = format!("mv_{depth}");
                let val_expr =
                    self.decode_expr(&mv, &format!("{prefix}Value"), value, path_lit, depth + 1);
                format!(
                    "{{{mk}: {val_expr} for {mk}, {mv} in dec.expect_dict({var}, {path_lit}).items()}}"
                )
            }
            WireType::Optional(inner) => {
                let inner_expr = self.decode_expr(var, prefix, inner, path_lit, depth);
                format!("(None if {var} is None else {inner_expr})")
            }
            WireType::Record(_) | WireType::Tagged { .. } => {
                format!("_dec_{}({var}, dec)", self.declarer(prefix))
            }
        }
    }
}

/// The encoder of a union with the variants `classes` (tag, class) under [`OWN_NAME`]. Pure.
fn tagged_encoder(tag: &str, classes: &[(&str, String)]) -> String {
    let tag_lit = string_literal(tag);
    let mut out = format!(
        "\n\ndef _enc_{OWN_NAME}(val: {OWN_NAME}, enc: WireEncoder) -> dict[str, object]:\n    match val:\n"
    );
    for (variant_tag, class) in classes {
        out.push_str(&format!("        case {class}():\n"));
        out.push_str(&format!(
            "            obj = _enc_{class}(val, enc)\n            obj[{tag_lit}] = {}\n            return obj\n",
            string_literal(variant_tag)
        ));
    }
    out.push_str(&format!(
        "        case _:\n            raise WireEncodeError(f'unexpected variant for {OWN_NAME}: {{type(val).__name__}}')\n"
    ));
    out
}

/// The decoder of a union with the variants `classes` (tag, class) under [`OWN_NAME`]. Pure.
fn tagged_decoder(tag: &str, classes: &[(&str, String)]) -> String {
    let tag_lit = string_literal(tag);
    let mut out =
        format!("\n\ndef _dec_{OWN_NAME}(raw: object, dec: WireDecoder) -> {OWN_NAME}:\n");
    out.push_str(&format!(
        "    obj = dec.expect_dict(raw, {})\n",
        string_literal(OWN_NAME)
    ));
    out.push_str(&format!(
        "    tag_val = dec.expect_str(obj.get({tag_lit}), {})\n",
        string_literal(&format!("{OWN_NAME}.{tag}"))
    ));
    for (index, (variant_tag, class)) in classes.iter().enumerate() {
        let kw = match index == 0 {
            true => "if",
            false => "elif",
        };
        out.push_str(&format!(
            "    {kw} tag_val == {}:\n        return _dec_{class}(obj, dec)\n",
            string_literal(variant_tag)
        ));
    }
    out.push_str(&format!(
        "    raise WireDecodeError(dec.in_answer(f'unknown tag {{tag_val!r}} for {OWN_NAME}'))\n"
    ));
    out
}

fn unwrap_optional(ty: &WireType) -> &WireType {
    match ty {
        WireType::Optional(inner) => inner,
        other @ (WireType::Bool
        | WireType::Text { .. }
        | WireType::Integer { .. }
        | WireType::DecimalText { .. }
        | WireType::Uuid
        | WireType::EpochMicros
        | WireType::Micros { .. }
        | WireType::Slot { .. }
        | WireType::List { .. }
        | WireType::Map { .. }
        | WireType::Record(_)
        | WireType::Choice(_)
        | WireType::Tagged { .. }
        | WireType::Document { .. }) => other,
    }
}

fn optional_annotation(base: &str) -> String {
    match base.ends_with(" | None") {
        true => base.to_owned(),
        false => format!("{base} | None"),
    }
}

fn render_dataclass(name: &str, fields: &[(String, &WireField, String)]) -> String {
    let mut text = format!("\n\nclass {name}(WireRecord):\n");
    if fields.is_empty() {
        text.push_str("    pass\n");
        return text;
    }
    for (py_name, field, annotated) in fields {
        match field.presence {
            Presence::Required => text.push_str(&format!("    {py_name}: {annotated}\n")),
            Presence::Optional => text.push_str(&format!("    {py_name}: {annotated} = None\n")),
        }
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIELDS: &[WireField] = &[
        WireField {
            name: "task_name",
            ty: WireType::Text { max_bytes: 255 },
            presence: Presence::Required,
        },
        WireField {
            name: "from",
            ty: WireType::Integer { min: 0, max: 10 },
            presence: Presence::Optional,
        },
    ];

    #[test]
    fn record_emits_dataclass_and_encoder_with_keyword_escaping() {
        let mut emitter = ShapeEmitter::new();
        let shape = WireType::Record(FIELDS);
        let annotation = emitter.emit_type("Send", "Req", &shape, Direction::Encode);
        assert_eq!(annotation, "SendReq");
        assert_eq!(
            emitter.encode_expr("request", "SendReq", &shape, 0),
            "_enc_SendReq(request, enc)"
        );
        assert!(emitter.types.contains("    task_name: str\n"));
        assert!(emitter.types.contains("    from_: int | None = None\n"));
        assert!(emitter.helpers.contains("obj['from'] = v"));
    }

    const UNION: WireType = WireType::Tagged {
        tag: "kind",
        variants: &[
            WireVariant {
                tag: "task_run",
                fields: FIELDS,
            },
            WireVariant {
                tag: "held_call",
                fields: FIELDS,
            },
        ],
    };

    #[test]
    fn an_equal_shape_of_an_equal_field_is_an_alias_of_the_first() {
        let mut emitter = ShapeEmitter::new();
        let first = emitter.emit_type("Read", "Ans", &UNION, Direction::Decode);
        let second = emitter.emit_type("Wait", "Ans", &UNION, Direction::Decode);
        assert_eq!((first.as_str(), second.as_str()), ("ReadAns", "ReadAns"));
        assert_eq!(
            emitter.aliases,
            "WaitAnsTaskRun = ReadAnsTaskRun\nWaitAnsHeldCall = ReadAnsHeldCall\nWaitAns = ReadAns\n"
        );
        assert_eq!(emitter.types.matches("class ").count(), 2);
        assert_eq!(
            emitter.decode_expr("raw", "WaitAns", &UNION, "'wait.answer'", 0),
            "_dec_ReadAns(raw, dec)"
        );
    }

    #[test]
    fn the_variants_of_a_union_and_the_shapes_of_two_fields_stay_apart() {
        let mut emitter = ShapeEmitter::new();
        let _answer = emitter.emit_type("Read", "Ans", &UNION, Direction::Decode);
        let request = emitter.emit_type("Read", "Verb", &UNION, Direction::Decode);
        assert_eq!(request, "ReadVerb");
        assert_eq!(emitter.aliases, "");
        assert_eq!(emitter.types.matches("class ").count(), 4);
    }
}
