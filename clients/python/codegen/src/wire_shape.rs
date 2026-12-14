//! Recursive Python dataclass, encoder, and decoder code generation over
//! `horsies_core::operations::wire::shape::WireType`.
//!
//! Each `Record` becomes a frozen slots dataclass; each `Tagged` union becomes
//! one dataclass per variant plus a PEP 695 union alias. Every generated name
//! is derived from its root prefix and field path, so names are unique.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;

use horsies_core::operations::wire::shape::{Presence, WireField, WireType, WireVariant};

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
    /// Exported top-level type names, in declaration order.
    pub exports: Vec<String>,
    /// Set of declared type names to guarantee uniqueness.
    declared: BTreeSet<String>,
}

impl ShapeEmitter {
    /// Create an empty emitter.
    pub fn new() -> Self {
        Self::default()
    }

    /// Emit all types and helpers for `ty` under `root_name`, returning the
    /// Python type annotation and an expression that encodes/decodes `expr`.
    pub fn emit_type(
        &mut self,
        root_name: &str,
        ty: &WireType,
        direction: Direction,
    ) -> (String, String) {
        let annotation = self.declare_shape(root_name, ty, direction);
        let codec_fn = self.codec_fn_name(root_name, ty, direction);
        (annotation, codec_fn)
    }

    /// Declare all nested dataclasses/unions for `ty` and return its Python
    /// type annotation.
    fn declare_shape(&mut self, prefix: &str, ty: &WireType, direction: Direction) -> String {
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
                let inner = self.declare_shape(&format!("{prefix}Item"), item, direction);
                match direction {
                    Direction::Encode => format!("Sequence[{inner}]"),
                    Direction::Decode => format!("tuple[{inner}, ...]"),
                }
            }
            WireType::Map { value, .. } => {
                let inner = self.declare_shape(&format!("{prefix}Value"), value, direction);
                match direction {
                    Direction::Encode => format!("Mapping[str, {inner}]"),
                    Direction::Decode => format!("dict[str, {inner}]"),
                }
            }
            WireType::Optional(inner) => {
                let inner_ty = self.declare_shape(prefix, inner, direction);
                format!("{inner_ty} | None")
            }
            WireType::Choice(texts) => {
                let literals: Vec<String> = texts.iter().map(|t| string_literal(t)).collect();
                format!("Literal[{}]", literals.join(", "))
            }
            WireType::Record(fields) => self.declare_record(prefix, fields, direction),
            WireType::Tagged { tag, variants } => {
                self.declare_tagged(prefix, tag, variants, direction)
            }
        }
    }

    fn register_name(&mut self, name: &str) {
        assert!(
            self.declared.insert(name.to_owned()),
            "duplicate generated wire type name: {name}"
        );
        self.exports.push(name.to_owned());
    }

    fn declare_record(&mut self, name: &str, fields: &[WireField], direction: Direction) -> String {
        let mut field_types: Vec<(String, &WireField, String)> = Vec::with_capacity(fields.len());
        for field in fields {
            let child_prefix = format!("{name}{}", pascal_case(field.name));
            let base_ty = self.declare_shape(&child_prefix, &field.ty, direction);
            let annotated = match field.presence {
                Presence::Required => base_ty,
                Presence::Optional => optional_annotation(&base_ty),
            };
            field_types.push((python_field_name(field.name), field, annotated));
        }
        self.register_name(name);
        self.types.push_str(&render_dataclass(name, &field_types));
        match direction {
            Direction::Encode => self.emit_record_encoder(name, fields),
            Direction::Decode => self.emit_record_decoder(name, fields),
        }
        name.to_owned()
    }

    fn declare_tagged(
        &mut self,
        name: &str,
        tag: &str,
        variants: &[WireVariant],
        direction: Direction,
    ) -> String {
        let mut variant_names: Vec<(&str, String)> = Vec::with_capacity(variants.len());
        for variant in variants {
            let variant_class = format!("{name}{}", pascal_case(variant.tag));
            let _declared = self.declare_record(&variant_class, variant.fields, direction);
            variant_names.push((variant.tag, variant_class));
        }
        self.register_name(name);
        let union_members: Vec<&str> = variant_names
            .iter()
            .map(|(_, class_name)| class_name.as_str())
            .collect();
        self.types.push_str(&format!(
            "\n\ntype {name} = {}\n",
            union_members.join(" | ")
        ));
        match direction {
            Direction::Encode => self.emit_tagged_encoder(name, tag, &variant_names, variants),
            Direction::Decode => self.emit_tagged_decoder(name, tag, &variant_names),
        }
        name.to_owned()
    }

    fn codec_fn_name(&self, prefix: &str, ty: &WireType, direction: Direction) -> String {
        match (ty, direction) {
            (WireType::Record(_) | WireType::Tagged { .. }, Direction::Encode) => {
                format!("_enc_{prefix}")
            }
            (WireType::Record(_) | WireType::Tagged { .. }, Direction::Decode) => {
                format!("_dec_{prefix}")
            }
            _ => String::new(),
        }
    }

    fn emit_record_encoder(&mut self, name: &str, fields: &[WireField]) {
        let mut out =
            format!("\n\ndef _enc_{name}(val: {name}, enc: WireEncoder) -> dict[str, object]:\n");
        out.push_str("    obj: dict[str, object] = {}\n");
        for field in fields {
            let py_name = python_field_name(field.name);
            let child_prefix = format!("{name}{}", pascal_case(field.name));
            let wire_key = string_literal(field.name);
            match field.presence {
                Presence::Required => {
                    let expr = encode_expr(&format!("val.{py_name}"), &child_prefix, &field.ty, 0);
                    out.push_str(&format!("    obj[{wire_key}] = {expr}\n"));
                }
                Presence::Optional => {
                    let inner_ty = unwrap_optional(&field.ty);
                    let non_null_expr = encode_expr("v", &child_prefix, inner_ty, 0);
                    out.push_str(&format!("    if (v := val.{py_name}) is not None:\n"));
                    out.push_str(&format!("        obj[{wire_key}] = {non_null_expr}\n"));
                }
            }
        }
        out.push_str("    return obj\n");
        self.helpers.push_str(&out);
    }

    fn emit_record_decoder(&mut self, name: &str, fields: &[WireField]) {
        let mut out = format!("\n\ndef _dec_{name}(raw: object, dec: WireDecoder) -> {name}:\n");
        if fields.is_empty() {
            out.push_str(&format!(
                "    _ = dec.expect_dict(raw, {})\n    return {name}()\n",
                string_literal(name)
            ));
            self.helpers.push_str(&out);
            return;
        }
        out.push_str(&format!(
            "    obj = dec.expect_dict(raw, {})\n",
            string_literal(name)
        ));
        for field in fields {
            let py_name = python_field_name(field.name);
            let child_prefix = format!("{name}{}", pascal_case(field.name));
            let wire_key = string_literal(field.name);
            let path_lit = string_literal(&format!("{name}.{}", field.name));
            match field.presence {
                Presence::Required => {
                    let dec_call = decode_expr("raw_v", &child_prefix, &field.ty, &path_lit, 0);
                    out.push_str(&format!(
                        "    if {wire_key} not in obj:\n        raise WireDecodeError(f'missing member {name}.{}')\n",
                        field.name
                    ));
                    out.push_str(&format!("    raw_v = obj[{wire_key}]\n"));
                    out.push_str(&format!("    f_{py_name} = {dec_call}\n"));
                }
                Presence::Optional => {
                    let inner_ty = unwrap_optional(&field.ty);
                    let dec_call = decode_expr("raw_v", &child_prefix, inner_ty, &path_lit, 0);
                    out.push_str(&format!("    raw_v = obj.get({wire_key})\n"));
                    out.push_str(&format!(
                        "    f_{py_name} = None if raw_v is None else {dec_call}\n"
                    ));
                }
            }
        }
        out.push_str(&format!("    return {name}(\n"));
        for field in fields {
            let py_name = python_field_name(field.name);
            out.push_str(&format!("        {py_name}=f_{py_name},\n"));
        }
        out.push_str("    )\n");
        self.helpers.push_str(&out);
    }

    fn emit_tagged_encoder(
        &mut self,
        name: &str,
        tag: &str,
        variant_names: &[(&str, String)],
        variants: &[WireVariant],
    ) {
        let tag_lit = string_literal(tag);
        let mut out =
            format!("\n\ndef _enc_{name}(val: {name}, enc: WireEncoder) -> dict[str, object]:\n");
        for (index, ((variant_tag, class_name), _variant)) in
            variant_names.iter().zip(variants).enumerate()
        {
            let kw = match index == 0 {
                true => "if",
                false => "elif",
            };
            out.push_str(&format!("    {kw} isinstance(val, {class_name}):\n"));
            out.push_str(&format!(
                "        obj = _enc_{class_name}(val, enc)\n        obj[{tag_lit}] = {}\n        return obj\n",
                string_literal(variant_tag)
            ));
        }
        out.push_str(&format!(
            "    raise TypeError(f'unexpected variant for {name}: {{type(val).__name__}}')\n"
        ));
        self.helpers.push_str(&out);
    }

    fn emit_tagged_decoder(&mut self, name: &str, tag: &str, variant_names: &[(&str, String)]) {
        let tag_lit = string_literal(tag);
        let mut out = format!("\n\ndef _dec_{name}(raw: object, dec: WireDecoder) -> {name}:\n");
        out.push_str(&format!(
            "    obj = dec.expect_dict(raw, {})\n",
            string_literal(name)
        ));
        out.push_str(&format!(
            "    tag_val = dec.expect_str(obj.get({tag_lit}), {})\n",
            string_literal(&format!("{name}.{tag}"))
        ));
        for (index, (variant_tag, class_name)) in variant_names.iter().enumerate() {
            let kw = match index == 0 {
                true => "if",
                false => "elif",
            };
            out.push_str(&format!(
                "    {kw} tag_val == {}:\n        return _dec_{class_name}(obj, dec)\n",
                string_literal(variant_tag)
            ));
        }
        out.push_str(&format!(
            "    raise WireDecodeError(f'unknown tag {{tag_val!r}} for {name}')\n"
        ));
        self.helpers.push_str(&out);
    }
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

/// Build an encoder expression for any `WireType`.
pub fn encode_expr(var: &str, prefix: &str, ty: &WireType, depth: usize) -> String {
    match ty {
        WireType::Bool | WireType::Text { .. } | WireType::Integer { .. } => var.to_owned(),
        WireType::Choice(_) | WireType::Document { .. } => var.to_owned(),
        WireType::DecimalText { .. } | WireType::Uuid => format!("str({var})"),
        WireType::EpochMicros => format!("enc.epoch_micros({var})"),
        WireType::Micros { .. } => format!("enc.micros({var})"),
        WireType::Slot { .. } => format!("enc.slot({var})"),
        WireType::List { item, .. } => {
            let item_var = format!("item_{depth}");
            let item_expr = encode_expr(&item_var, &format!("{prefix}Item"), item, depth + 1);
            format!("[{item_expr} for {item_var} in {var}]")
        }
        WireType::Map { value, .. } => {
            let mk = format!("mk_{depth}");
            let mv = format!("mv_{depth}");
            let val_expr = encode_expr(&mv, &format!("{prefix}Value"), value, depth + 1);
            format!("{{{mk}: {val_expr} for {mk}, {mv} in {var}.items()}}")
        }
        WireType::Optional(inner) => {
            let inner_expr = encode_expr(var, prefix, inner, depth);
            format!("(None if {var} is None else {inner_expr})")
        }
        WireType::Record(_) | WireType::Tagged { .. } => format!("_enc_{prefix}({var}, enc)"),
    }
}

/// Build a decoder expression for any `WireType`.
pub fn decode_expr(var: &str, prefix: &str, ty: &WireType, path_lit: &str, depth: usize) -> String {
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
            let item_expr = decode_expr(
                &item_var,
                &format!("{prefix}Item"),
                item,
                path_lit,
                depth + 1,
            );
            let tuple_expr =
                format!("tuple({item_expr} for {item_var} in dec.expect_list({var}, {path_lit}))");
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
            let val_expr = decode_expr(&mv, &format!("{prefix}Value"), value, path_lit, depth + 1);
            format!(
                "{{{mk}: {val_expr} for {mk}, {mv} in dec.expect_dict({var}, {path_lit}).items()}}"
            )
        }
        WireType::Optional(inner) => {
            let inner_expr = decode_expr(var, prefix, inner, path_lit, depth);
            format!("(None if {var} is None else {inner_expr})")
        }
        WireType::Record(_) | WireType::Tagged { .. } => format!("_dec_{prefix}({var}, dec)"),
    }
}

fn optional_annotation(base: &str) -> String {
    match base.ends_with(" | None") {
        true => base.to_owned(),
        false => format!("{base} | None"),
    }
}

fn render_dataclass(name: &str, fields: &[(String, &WireField, String)]) -> String {
    let mut text =
        format!("\n\n@dataclass(frozen=True, slots=True, kw_only=True)\nclass {name}:\n");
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
        let (ann, func) = emitter.emit_type("Sample", &WireType::Record(FIELDS), Direction::Encode);
        assert_eq!(ann, "Sample");
        assert_eq!(func, "_enc_Sample");
        assert!(emitter.types.contains("    task_name: str\n"));
        assert!(emitter.types.contains("    from_: int | None = None\n"));
        assert!(emitter.helpers.contains("obj['from'] = v"));
    }
}
