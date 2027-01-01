//! Recursive TypeScript interface, union, encoder, and decoder code generation
//! over `perennial_core::operations::wire::shape::WireType`.
//!
//! Each `Record` becomes an exported `interface` with `readonly` fields; each
//! `Tagged` union becomes one variant `interface` per variant (carrying the
//! discriminant literal property) plus a union `type` alias. Every generated
//! name is derived from its root prefix and field path, so names are unique.

use std::collections::{BTreeMap, BTreeSet};

use perennial_core::operations::wire::shape::{Presence, WireField, WireType, WireVariant};

use crate::ts_text::{
    camel_case_of_snake, is_identifier, pascal_case_of_snake, property_key, string_literal,
    union_alias,
};

/// Whether a generated codec encodes TypeScript values to wire JSON or decodes
/// wire JSON back into TypeScript values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Encode,
    Decode,
}

/// Accumulated generated TypeScript sections for one wire module.
#[derive(Default)]
pub struct ShapeEmitter {
    /// Emitted type declarations (`export interface ...`, `export type ...`).
    pub type_sections: Vec<String>,
    /// Emitted module-level hoisted `ReadonlySet` constants for wire choice checks.
    pub choice_sections: Vec<String>,
    /// Emitted private encoder and decoder helper functions.
    pub helper_sections: Vec<String>,
    /// Set of declared type names to guarantee uniqueness.
    declared: BTreeSet<String>,
    /// Deduplicated choice literal lists mapped to their hoisted constant name.
    choice_sets: BTreeMap<Vec<String>, String>,
    /// Whether any decoder helper throws `WireDecodeError` directly.
    pub uses_decode_error: bool,
}

impl ShapeEmitter {
    /// Create an empty emitter.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a hoisted `ReadonlySet` constant for `texts` and return its identifier.
    pub fn choice_set_const(&mut self, texts: &[&str]) -> String {
        let key: Vec<String> = texts.iter().map(|t| (*t).to_owned()).collect();
        if let Some(existing) = self.choice_sets.get(&key) {
            return existing.clone();
        }
        let name = format!("CHOICE_SET_{}", self.choice_sets.len());
        let literals: Vec<String> = texts.iter().map(|t| string_literal(t)).collect();
        let union_ty = literals.join(" | ");
        let decl = format!(
            "const {name}: ReadonlySet<{union_ty}> = new Set<{union_ty}>([{}]);",
            literals.join(", "),
        );
        self.choice_sections.push(decl);
        let _inserted = self.choice_sets.insert(key, name.clone());
        name
    }

    /// Emit all types and helpers for `ty` under `root_name`, returning the
    /// TypeScript type annotation.
    pub fn emit_type(&mut self, root_name: &str, ty: &WireType, direction: Direction) -> String {
        self.declare_shape(root_name, ty, direction)
    }

    /// Declare all nested interfaces/unions for `ty` and return its TypeScript
    /// type annotation.
    fn declare_shape(&mut self, prefix: &str, ty: &WireType, direction: Direction) -> String {
        match ty {
            WireType::Bool => "boolean".to_owned(),
            WireType::Text { .. } | WireType::Uuid => "string".to_owned(),
            WireType::Integer { .. } => "number".to_owned(),
            WireType::DecimalText { .. } => "bigint".to_owned(),
            WireType::EpochMicros => "number".to_owned(),
            WireType::Micros { .. } => "number".to_owned(),
            WireType::Slot { .. } => "Uint8Array".to_owned(),
            WireType::Document { .. } => "WireJson".to_owned(),
            WireType::List { item, .. } => {
                let inner = self.declare_shape(&format!("{prefix}Item"), item, direction);
                format!("ReadonlyArray<{inner}>")
            }
            WireType::Map { value, .. } => {
                let inner = self.declare_shape(&format!("{prefix}Value"), value, direction);
                format!("Readonly<Record<string, {inner}>>")
            }
            WireType::Optional(inner) => {
                let inner_ty = self.declare_shape(prefix, inner, direction);
                nullable_annotation(&inner_ty)
            }
            WireType::Choice(texts) => {
                let literals: Vec<String> = texts.iter().map(|t| string_literal(t)).collect();
                literals.join(" | ")
            }
            WireType::Record(fields) => self.declare_record(prefix, None, fields, direction),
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
    }

    fn declare_record(
        &mut self,
        name: &str,
        tag_member: Option<(&str, &str)>,
        fields: &[WireField],
        direction: Direction,
    ) -> String {
        let mut field_specs: Vec<(String, &WireField, String)> = Vec::with_capacity(fields.len());
        let mut seen_props: BTreeSet<String> = BTreeSet::new();
        if let Some((tag_prop, _)) = tag_member {
            let _inserted = seen_props.insert(tag_prop.to_owned());
        }
        for field in fields {
            let ts_prop = camel_case_of_snake(field.name);
            assert!(
                seen_props.insert(ts_prop.clone()),
                "duplicate property name {ts_prop} in generated interface {name}"
            );
            let child_prefix = format!("{name}{}", pascal_case_of_snake(field.name));
            let effective_ty = match field.presence {
                Presence::Required => &field.ty,
                Presence::Optional => unwrap_optional(&field.ty),
            };
            let base_ty = self.declare_shape(&child_prefix, effective_ty, direction);
            let annotated = match (field.presence, direction) {
                (Presence::Required, _) => base_ty,
                (Presence::Optional, Direction::Encode) => {
                    format!("{} | undefined", nullable_annotation(&base_ty))
                }
                (Presence::Optional, Direction::Decode) => nullable_annotation(&base_ty),
            };
            field_specs.push((ts_prop, field, annotated));
        }
        self.register_name(name);
        self.type_sections
            .push(render_interface(name, tag_member, &field_specs, direction));
        match direction {
            Direction::Encode => self.emit_record_encoder(name, fields),
            Direction::Decode => self.emit_record_decoder(name, tag_member, fields),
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
        let tag_prop = camel_case_of_snake(tag);
        let mut variant_names: Vec<(&str, String)> = Vec::with_capacity(variants.len());
        for variant in variants {
            let variant_iface = format!("{name}{}", pascal_case_of_snake(variant.tag));
            let _declared = self.declare_record(
                &variant_iface,
                Some((&tag_prop, variant.tag)),
                variant.fields,
                direction,
            );
            variant_names.push((variant.tag, variant_iface));
        }
        self.register_name(name);
        let union_members: Vec<String> = variant_names
            .iter()
            .map(|(_, iface_name)| iface_name.clone())
            .collect();
        self.type_sections.push(union_alias(name, &union_members));
        match direction {
            Direction::Encode => self.emit_tagged_encoder(name, tag, &tag_prop, &variant_names),
            Direction::Decode => self.emit_tagged_decoder(name, tag, &variant_names),
        }
        name.to_owned()
    }

    fn emit_record_encoder(&mut self, name: &str, fields: &[WireField]) {
        let mut body = String::new();
        let mut uses_enc = false;
        let mut prev_was_block = false;
        for field in fields {
            let ts_prop = camel_case_of_snake(field.name);
            let field_pascal = pascal_case_of_snake(field.name);
            let child_prefix = format!("{name}{field_pascal}");
            let wire_key = string_literal(field.name);
            let access = property_access("val", &ts_prop);
            match field.presence {
                Presence::Required => {
                    let expr = encode_expr(&access, &child_prefix, &field.ty, 0);
                    if expr_uses_enc(&expr) {
                        uses_enc = true;
                    }
                    if prev_was_block {
                        body.push('\n');
                    }
                    body.push_str(&format!("  obj[{wire_key}] = {expr};\n"));
                    prev_was_block = false;
                }
                Presence::Optional => {
                    let inner_ty = unwrap_optional(&field.ty);
                    let local = format!("v{field_pascal}");
                    let non_null_expr = encode_expr(&local, &child_prefix, inner_ty, 0);
                    if expr_uses_enc(&non_null_expr) {
                        uses_enc = true;
                    }
                    body.push_str(&format!(
                        "\n  if ({access} !== undefined && {access} !== null) {{\n\
                         \x20   const {local} = {access};\n\
                         \x20   obj[{wire_key}] = {non_null_expr};\n\
                         \x20 }}\n"
                    ));
                    prev_was_block = true;
                }
            }
        }
        let val_param = match fields.is_empty() {
            true => format!("_val: {name}"),
            false => format!("val: {name}"),
        };
        let enc_param = match uses_enc {
            true => "enc: WireEncoder",
            false => "_enc: WireEncoder",
        };
        let mut out =
            format!("function enc{name}({val_param}, {enc_param}): Record<string, WireJson> {{\n");
        match fields.is_empty() {
            true => out.push_str("  return {};\n}"),
            false => {
                out.push_str("  const obj: Record<string, WireJson> = {};\n");
                out.push_str(&body);
                out.push_str("\n  return obj;\n}");
            }
        }
        self.helper_sections.push(out);
    }

    fn emit_record_decoder(
        &mut self,
        name: &str,
        tag_member: Option<(&str, &str)>,
        fields: &[WireField],
    ) {
        let mut out =
            format!("function dec{name}(raw: WireJson | undefined, dec: WireDecoder): {name} {{\n");
        if fields.is_empty() {
            out.push_str(&format!(
                "  dec.expectObject(raw, {});\n",
                string_literal(name)
            ));
            match tag_member {
                Some((tag_prop, variant_tag)) => out.push_str(&format!(
                    "\n  return {{ {}: {} }};\n}}",
                    property_key(tag_prop),
                    string_literal(variant_tag),
                )),
                None => out.push_str("\n  return {};\n}"),
            }
            self.helper_sections.push(out);
            return;
        }
        out.push_str(&format!(
            "  const obj = dec.expectObject(raw, {});\n",
            string_literal(name)
        ));
        for field in fields {
            let field_pascal = pascal_case_of_snake(field.name);
            let child_prefix = format!("{name}{field_pascal}");
            let wire_key = string_literal(field.name);
            let path_lit = string_literal(&format!("{name}.{}", field.name));
            let raw_local = format!("raw{field_pascal}");
            let out_local = format!("f{field_pascal}");
            match field.presence {
                Presence::Required => {
                    self.uses_decode_error = true;
                    let dec_call =
                        self.decode_expr(&raw_local, &child_prefix, &field.ty, &path_lit, 0);
                    out.push_str(&format!(
                        "\n  if (!Object.hasOwn(obj, {wire_key})) {{\n\
                         \x20   throw new WireDecodeError({});\n\
                         \x20 }}\n\n\
                         \x20 const {raw_local} = obj[{wire_key}];\n\
                         \x20 const {out_local} = {dec_call};\n",
                        string_literal(&format!("missing member {name}.{}", field.name))
                    ));
                }
                Presence::Optional => {
                    let inner_ty = unwrap_optional(&field.ty);
                    let dec_call =
                        self.decode_expr(&raw_local, &child_prefix, inner_ty, &path_lit, 0);
                    out.push_str(&format!(
                        "  const {raw_local} = obj[{wire_key}];\n\
                         \x20 const {out_local} = {raw_local} === undefined || {raw_local} === null ? null : {dec_call};\n"
                    ));
                }
            }
        }
        out.push_str("\n  return {\n");
        if let Some((tag_prop, variant_tag)) = tag_member {
            out.push_str(&format!(
                "    {}: {},\n",
                property_key(tag_prop),
                string_literal(variant_tag)
            ));
        }
        for field in fields {
            let ts_prop = camel_case_of_snake(field.name);
            let out_local = format!("f{}", pascal_case_of_snake(field.name));
            out.push_str(&format!("    {}: {out_local},\n", property_key(&ts_prop)));
        }
        out.push_str("  };\n}");
        self.helper_sections.push(out);
    }

    fn emit_tagged_encoder(
        &mut self,
        name: &str,
        wire_tag: &str,
        tag_prop: &str,
        variant_names: &[(&str, String)],
    ) {
        let wire_tag_key = property_key(wire_tag);
        let access = property_access("val", tag_prop);
        let mut out = format!(
            "function enc{name}(val: {name}, enc: WireEncoder): Record<string, WireJson> {{\n\
             \x20 switch ({access}) {{\n"
        );
        for (variant_tag, iface_name) in variant_names {
            let tag_lit = string_literal(variant_tag);
            out.push_str(&format!(
                "    case {tag_lit}:\n\
                 \x20     return {{ {wire_tag_key}: {tag_lit}, ...enc{iface_name}(val, enc) }};\n"
            ));
        }
        out.push_str("  }\n}");
        self.helper_sections.push(out);
    }

    fn emit_tagged_decoder(
        &mut self,
        name: &str,
        wire_tag: &str,
        variant_names: &[(&str, String)],
    ) {
        self.uses_decode_error = true;
        let tag_lit = string_literal(wire_tag);
        let mut out = format!(
            "function dec{name}(raw: WireJson | undefined, dec: WireDecoder): {name} {{\n\
             \x20 const obj = dec.expectObject(raw, {});\n\
             \x20 const tagVal = dec.expectStr(obj[{tag_lit}], {});\n\n\
             \x20 switch (tagVal) {{\n",
            string_literal(name),
            string_literal(&format!("{name}.{wire_tag}")),
        );
        for (variant_tag, iface_name) in variant_names {
            out.push_str(&format!(
                "    case {}:\n\
                 \x20     return dec{iface_name}(obj, dec);\n",
                string_literal(variant_tag)
            ));
        }
        out.push_str(&format!(
            "    default:\n\
             \x20     throw new WireDecodeError(`unknown tag ${{JSON.stringify(tagVal)}} for {name}`);\n\
             \x20 }}\n}}"
        ));
        self.helper_sections.push(out);
    }

    /// Build a decoder expression for any `WireType`, hoisting choice sets to module-level `ReadonlySet` constants.
    pub fn decode_expr(
        &mut self,
        var: &str,
        prefix: &str,
        ty: &WireType,
        path_lit: &str,
        depth: usize,
    ) -> String {
        match ty {
            WireType::Bool => format!("dec.expectBool({var}, {path_lit})"),
            WireType::Text { .. } => format!("dec.expectStr({var}, {path_lit})"),
            WireType::Integer { .. } => format!("dec.expectInt({var}, {path_lit})"),
            WireType::DecimalText { .. } => format!("dec.expectDecimalBigInt({var}, {path_lit})"),
            WireType::Uuid => format!("dec.expectUuid({var}, {path_lit})"),
            WireType::EpochMicros => format!("dec.expectEpochMicros({var}, {path_lit})"),
            WireType::Micros { .. } => format!("dec.expectMicros({var}, {path_lit})"),
            WireType::Slot { .. } => format!("dec.expectSlot({var}, {path_lit})"),
            WireType::Document { .. } => format!("dec.expectJson({var}, {path_lit})"),
            WireType::Choice(texts) => {
                let set_name = self.choice_set_const(texts);
                format!("dec.expectChoice({var}, {set_name}, {path_lit})")
            }
            WireType::List { item, .. } => {
                let item_var = format!("item{depth}");
                let item_expr = self.decode_expr(
                    &item_var,
                    &format!("{prefix}Item"),
                    item,
                    path_lit,
                    depth + 1,
                );
                format!("dec.expectArray({var}, {path_lit}).map(({item_var}) => {item_expr})")
            }
            WireType::Map { value, .. } => {
                let mk = format!("mk{depth}");
                let mv = format!("mv{depth}");
                let val_expr =
                    self.decode_expr(&mv, &format!("{prefix}Value"), value, path_lit, depth + 1);
                format!(
                    "Object.fromEntries(Object.entries(dec.expectObject({var}, {path_lit})).map(([{mk}, {mv}]) => [{mk}, {val_expr}]))"
                )
            }
            WireType::Optional(inner) => {
                let inner_expr = self.decode_expr(var, prefix, inner, path_lit, depth);
                format!("({var} === null || {var} === undefined ? null : {inner_expr})")
            }
            WireType::Record(_) | WireType::Tagged { .. } => format!("dec{prefix}({var}, dec)"),
        }
    }
}

/// Build an encoder expression for any `WireType`.
pub fn encode_expr(var: &str, prefix: &str, ty: &WireType, depth: usize) -> String {
    match ty {
        WireType::Bool
        | WireType::Text { .. }
        | WireType::Integer { .. }
        | WireType::Uuid
        | WireType::Choice(_)
        | WireType::Document { .. } => var.to_owned(),
        WireType::DecimalText { .. } => format!("{var}.toString()"),
        WireType::EpochMicros => format!("enc.epochMicros({var})"),
        WireType::Micros { .. } => format!("enc.micros({var})"),
        WireType::Slot { .. } => format!("enc.slot({var})"),
        WireType::List { item, .. } => {
            let item_var = format!("item{depth}");
            let item_expr = encode_expr(&item_var, &format!("{prefix}Item"), item, depth + 1);
            format!("{var}.map(({item_var}) => {item_expr})")
        }
        WireType::Map { value, .. } => {
            let mk = format!("mk{depth}");
            let mv = format!("mv{depth}");
            let val_expr = encode_expr(&mv, &format!("{prefix}Value"), value, depth + 1);
            format!("Object.fromEntries(Object.entries({var}).map(([{mk}, {mv}]) => [{mk}, {val_expr}]))")
        }
        WireType::Optional(inner) => {
            let inner_expr = encode_expr(var, prefix, inner, depth);
            format!("({var} === null ? null : {inner_expr})")
        }
        WireType::Record(_) | WireType::Tagged { .. } => format!("enc{prefix}({var}, enc)"),
    }
}

/// Whether `expr` references `dec`. Pure.
pub fn expr_uses_dec(expr: &str) -> bool {
    expr.contains("dec.") || expr.contains(", dec)")
}

fn expr_uses_enc(expr: &str) -> bool {
    expr.contains("enc.") || expr.contains(", enc)")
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

fn nullable_annotation(base: &str) -> String {
    match base.ends_with(" | null") {
        true => base.to_owned(),
        false => format!("{base} | null"),
    }
}

fn property_access(object: &str, name: &str) -> String {
    match is_identifier(name) {
        true => format!("{object}.{name}"),
        false => format!("{object}[{}]", string_literal(name)),
    }
}

fn render_interface(
    name: &str,
    tag_member: Option<(&str, &str)>,
    fields: &[(String, &WireField, String)],
    direction: Direction,
) -> String {
    if tag_member.is_none() && fields.is_empty() {
        return format!("export interface {name} {{}}");
    }
    let mut text = format!("export interface {name} {{\n");
    if let Some((tag_prop, variant_tag)) = tag_member {
        text.push_str(&format!(
            "  readonly {}: {};\n",
            property_key(tag_prop),
            string_literal(variant_tag)
        ));
    }
    for (ts_prop, field, annotated) in fields {
        let optional_mark = match (field.presence, direction) {
            (Presence::Optional, Direction::Encode) => "?",
            (Presence::Required, _) | (Presence::Optional, Direction::Decode) => "",
        };
        text.push_str(&format!(
            "  readonly {}{optional_mark}: {annotated};\n",
            property_key(ts_prop)
        ));
    }
    text.push('}');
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
    fn record_emits_interface_and_encoder_with_camel_case_properties() {
        let mut emitter = ShapeEmitter::new();
        let ann = emitter.emit_type("Sample", &WireType::Record(FIELDS), Direction::Encode);
        assert_eq!(ann, "Sample");
        let types = emitter.type_sections.join("\n\n");
        let helpers = emitter.helper_sections.join("\n\n");
        assert!(types.contains("readonly taskName: string;"));
        assert!(types.contains("readonly from?: number | null | undefined;"));
        assert!(helpers.contains("obj[\"task_name\"] = val.taskName;"));
        assert!(helpers.contains("obj[\"from\"] = vFrom;"));
    }

    #[test]
    fn tagged_union_emits_discriminated_interfaces_and_codecs() {
        const VARIANTS: &[WireVariant] = &[
            WireVariant {
                tag: "empty",
                fields: &[],
            },
            WireVariant {
                tag: "with_id",
                fields: &[WireField {
                    name: "run_id",
                    ty: WireType::Uuid,
                    presence: Presence::Required,
                }],
            },
        ];
        let mut emitter = ShapeEmitter::new();
        let ann = emitter.emit_type(
            "Reply",
            &WireType::Tagged {
                tag: "reply",
                variants: VARIANTS,
            },
            Direction::Decode,
        );
        assert_eq!(ann, "Reply");
        let types = emitter.type_sections.join("\n\n");
        assert!(types.contains("readonly reply: \"empty\";"));
        assert!(types.contains("readonly reply: \"with_id\";"));
        assert!(types.contains("readonly runId: string;"));
        assert!(types.contains("export type Reply =\n  | ReplyEmpty\n  | ReplyWithId;"));
    }
}
