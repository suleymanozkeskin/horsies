//! Render `_catalog/wire_ops.py`: typed request encoders, answer decoders, and
//! operation metadata generated directly from `OPERATION_SCHEMAS`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core::catalog::CodeEnum;
use perennial_core::operations::list::OPERATION_SCHEMAS;
use perennial_core::operations::wire::schema::{OperationSchema, WireEntry};
use perennial_core::operations::wire::ReachedFrom;

use crate::python_text::{pascal_case, string_literal, GENERATED_HEADER};
use crate::wire_shape::{Direction, ShapeEmitter};

/// The file name of the generated wire operations module inside `_catalog/`.
pub const WIRE_OPS_MODULE_FILE: &str = "wire_ops.py";

/// Render `_catalog/wire_ops.py` from `OPERATION_SCHEMAS`.
pub fn render_wire_ops_module() -> String {
    let mut emitter = ShapeEmitter::new();
    let mut public_fns = String::new();
    let mut extra_exports: Vec<String> = vec!["OPERATIONS".to_owned()];

    for schema in OPERATION_SCHEMAS {
        emit_operation(schema, &mut emitter, &mut public_fns, &mut extra_exports);
    }

    let mut text = format!("{GENERATED_HEADER}\n");
    text.push_str("\"\"\"Wire encoders, decoders, and metadata for all core operations.\"\"\"\n\n");
    text.push_str(&render_imports());
    text.push_str(&render_all(&emitter.exports, &extra_exports));
    text.push_str(&render_operations_table());
    text.push_str(&emitter.types);
    text.push_str("\n\n");
    text.push_str(&emitter.aliases);
    text.push_str(&emitter.helpers);
    text.push_str(&public_fns);
    text
}

fn emit_operation(
    schema: &OperationSchema,
    emitter: &mut ShapeEmitter,
    public_fns: &mut String,
    exports: &mut Vec<String>,
) {
    let op_pascal = pascal_case(schema.name);
    let req_root = format!("{op_pascal}Req");
    let ans_root = format!("{op_pascal}Ans");
    let req_ty = emitter.emit_type(&op_pascal, "Req", &schema.request, Direction::Encode);
    let ans_ty = emitter.emit_type(&op_pascal, "Ans", &schema.answer, Direction::Decode);

    let enc_fn = format!("encode_{}", schema.name);
    let dec_fn = format!("decode_{}_answer", schema.name);
    exports.push(enc_fn.clone());
    exports.push(dec_fn.clone());

    let args_expr = emitter.encode_expr("request", &req_root, &schema.request, 0);
    public_fns.push_str(&format!(
        "\n\ndef {enc_fn}(request: {req_ty}) -> tuple[bytes, bytes]:\n\
         \x20   enc = WireEncoder()\n\
         \x20   args = {args_expr}\n\
         \x20   return enc.finish({{'op': {}, 'args': args}})\n",
        string_literal(schema.name),
    ));

    let path_lit = string_literal(&format!("{}.answer", schema.name));
    let dec_call = emitter.decode_expr("raw_answer", &ans_root, &schema.answer, &path_lit, 0);
    public_fns.push_str(&format!(
        "\n\ndef {dec_fn}(meta: bytes, values: bytes) -> {ans_ty}:\n\
         \x20   raw_answer = decode_answer_envelope(meta)\n\
         \x20   dec = WireDecoder(values, {path_lit})\n\
         \x20   return {dec_call}\n",
    ));
}

fn render_imports() -> String {
    let mut text = String::from("from __future__ import annotations\n\n");
    text.push_str("import uuid\n");
    text.push_str("from collections.abc import Sequence\n");
    text.push_str("from datetime import datetime, timedelta\n");
    text.push_str("from typing import Final, Literal, cast\n\n");
    text.push_str(
        "from perennial._catalog.wire_common import (\n\
         \x20   OperationMeta,\n\
         \x20   WireDecodeError,\n\
         \x20   WireDecoder,\n\
         \x20   WireEncodeError,\n\
         \x20   WireEncoder,\n\
         \x20   WireRecord,\n\
         \x20   decode_answer_envelope,\n\
         )\n\n",
    );
    text
}

fn render_all(type_exports: &[String], fn_exports: &[String]) -> String {
    let mut text = String::from("__all__ = [\n");
    for name in fn_exports.iter().chain(type_exports.iter()) {
        text.push_str(&format!("    {},\n", string_literal(name)));
    }
    text.push_str("]\n");
    text
}

fn render_operations_table() -> String {
    let mut text = String::from("\n\nOPERATIONS: Final[dict[str, OperationMeta]] = {\n");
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
        let refusals_tuple = match refusals.is_empty() {
            true => "()".to_owned(),
            false => format!("({},)", refusals.join(", ")),
        };
        text.push_str(&format!(
            "    {op}: OperationMeta(\n\
             \x20       name={op},\n\
             \x20       rust_type={rust_type},\n\
             \x20       call_name={call_name},\n\
             \x20       entry={entry},\n\
             \x20       reached_from={reached},\n\
             \x20       refusals={refusals_tuple},\n\
             \x20   ),\n",
            op = string_literal(schema.name),
            rust_type = string_literal(schema.rust_type),
            call_name = string_literal(schema.call.wire_value()),
            entry = string_literal(entry),
            reached = string_literal(reached),
        ));
    }
    text.push_str("}\n");
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_ops_module_emits_every_operation_in_operation_schemas() {
        let rendered = render_wire_ops_module();
        assert!(!OPERATION_SCHEMAS.is_empty());
        for schema in OPERATION_SCHEMAS {
            assert!(
                rendered.contains(&format!("def encode_{}(", schema.name)),
                "missing encoder for {}",
                schema.name
            );
            assert!(
                rendered.contains(&format!("def decode_{}_answer(", schema.name)),
                "missing decoder for {}",
                schema.name
            );
        }
    }
}
