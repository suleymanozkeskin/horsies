//! Renders `src/_catalog/wire_ops.ts`: typed request interfaces, answer
//! interfaces, encoders, decoders, and the `OPERATIONS` metadata table
//! generated directly from `OPERATION_SCHEMAS`.

use perennial_core::catalog::CodeEnum;
use perennial_core::operations::list::OPERATION_SCHEMAS;
use perennial_core::operations::wire::schema::{OperationSchema, WireEntry};
use perennial_core::operations::wire::ReachedFrom;

use crate::output::{catalog_file, GeneratedFile};
use crate::ts_text::{
    import_types, import_values, module_text, pascal_case_of_snake, property_key, string_literal,
};
use crate::wire_shape::{decode_expr, encode_expr, expr_uses_dec, Direction, ShapeEmitter};

/// The stem of the generated wire operations module.
pub const WIRE_OPS_MODULE: &str = "wire_ops";

/// The generated `wire_ops.ts` module. Pure.
pub fn generated_files() -> Vec<GeneratedFile> {
    vec![catalog_file(WIRE_OPS_MODULE, render_wire_ops_module())]
}

/// Render the full text of `wire_ops.ts` from `OPERATION_SCHEMAS`. Pure.
pub fn render_wire_ops_module() -> String {
    let mut emitter = ShapeEmitter::new();
    let mut public_fns: Vec<String> = Vec::with_capacity(OPERATION_SCHEMAS.len() * 2);

    for schema in OPERATION_SCHEMAS {
        emit_operation(schema, &mut emitter, &mut public_fns);
    }

    let mut value_imports = vec!["WireDecoder", "WireEncoder", "decodeAnswerEnvelope"];
    if emitter.uses_decode_error {
        value_imports.insert(0, "WireDecodeError");
    }

    let imports = format!(
        "{}\n{}",
        import_values(&value_imports, "wire_common"),
        import_types(&["OperationMeta", "WireCall", "WireJson"], "wire_common"),
    );

    let mut sections = vec![imports, render_operations_table()];
    sections.extend(emitter.type_sections);
    sections.extend(emitter.helper_sections);
    sections.extend(public_fns);
    module_text(&sections)
}

fn emit_operation(
    schema: &OperationSchema,
    emitter: &mut ShapeEmitter,
    public_fns: &mut Vec<String>,
) {
    let op_pascal = pascal_case_of_snake(schema.name);
    let req_root = format!("{op_pascal}Req");
    let ans_root = format!("{op_pascal}Ans");
    let req_ty = emitter.emit_type(&req_root, &schema.request, Direction::Encode);
    let ans_ty = emitter.emit_type(&ans_root, &schema.answer, Direction::Decode);

    let enc_fn = format!("encode{op_pascal}");
    let dec_fn = format!("decode{op_pascal}Answer");

    let args_expr = encode_expr("request", &req_root, &schema.request, 0);
    public_fns.push(format!(
        "export function {enc_fn}(request: {req_ty}): WireCall {{\n\
         \x20 const enc = new WireEncoder();\n\
         \x20 const args = {args_expr};\n\n\
         \x20 return enc.finish({{ op: {}, args }});\n\
         }}",
        string_literal(schema.name),
    ));

    let path_lit = string_literal(&format!("{}.answer", schema.name));
    let dec_call = decode_expr("rawAnswer", &ans_root, &schema.answer, &path_lit, 0);
    let (values_param, dec_init) = match expr_uses_dec(&dec_call) {
        true => (
            "values: Uint8Array",
            "  const dec = new WireDecoder(values);\n",
        ),
        false => ("_values: Uint8Array", ""),
    };
    public_fns.push(format!(
        "export function {dec_fn}(meta: Uint8Array, {values_param}): {ans_ty} {{\n\
         \x20 const rawAnswer = decodeAnswerEnvelope(meta);\n\
         {dec_init}\n\
         \x20 return {dec_call};\n\
         }}",
    ));
}

fn render_operations_table() -> String {
    let mut text = String::from(
        "export const OPERATIONS: Readonly<Record<string, OperationMeta>> = Object.freeze({\n",
    );
    for schema in OPERATION_SCHEMAS {
        let entry = match schema.entry {
            WireEntry::Client => "client",
            WireEntry::CallerTransaction => "caller_transaction",
        };
        let reached = match schema.reached_from {
            ReachedFrom::AppOnly => "app_only",
            ReachedFrom::AppAndAttempt => "app_and_attempt",
        };
        let refusals: Vec<String> = schema
            .refusals
            .iter()
            .map(|code| string_literal(code.wire_value()))
            .collect();
        let refusals_array = match refusals.is_empty() {
            true => "Object.freeze([])".to_owned(),
            false => format!("Object.freeze([{}] as const)", refusals.join(", ")),
        };
        text.push_str(&format!(
            "  {op_key}: Object.freeze({{\n\
             \x20   name: {op},\n\
             \x20   rustType: {rust_type},\n\
             \x20   callName: {call_name},\n\
             \x20   entry: {entry},\n\
             \x20   reachedFrom: {reached},\n\
             \x20   refusals: {refusals_array},\n\
             \x20 }}),\n",
            op_key = property_key(schema.name),
            op = string_literal(schema.name),
            rust_type = string_literal(schema.rust_type),
            call_name = string_literal(schema.call.wire_value()),
            entry = string_literal(entry),
            reached = string_literal(reached),
        ));
    }
    text.push_str("});");
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_ops_module_emits_every_operation_in_operation_schemas() {
        let rendered = render_wire_ops_module();
        assert!(!OPERATION_SCHEMAS.is_empty());
        assert!(
            rendered.contains("export const OPERATIONS: Readonly<Record<string, OperationMeta>>")
        );
        for schema in OPERATION_SCHEMAS {
            let op_pascal = pascal_case_of_snake(schema.name);
            assert!(
                rendered.contains(&format!("export function encode{op_pascal}(")),
                "missing encoder for {}",
                schema.name
            );
            assert!(
                rendered.contains(&format!("export function decode{op_pascal}Answer(")),
                "missing decoder for {}",
                schema.name
            );
        }
    }
}
