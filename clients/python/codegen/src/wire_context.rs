//! Render `_catalog/wire_context.py`: typed encoders and decoders for durable
//! context calls (`CONTEXT_CALL_SCHEMAS`), synchronous reads
//! (`SEGMENT_STEPS_LEFT_SCHEMA`, `NEW_SEGMENT_SCHEMA`), and unanswered replies
//! (`UnansweredReply`).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core::operations::wire::context::{
    ContextCallSchema, UnansweredReply, CALL_TAG, CONTEXT_CALL_SCHEMAS, NEW_SEGMENT_SCHEMA,
    SEGMENT_STEPS_LEFT_SCHEMA,
};
use perennial_core::operations::wire::shape::{WireShape, WireType};

use crate::python_text::{pascal_case, string_literal, GENERATED_HEADER};
use crate::wire_shape::{Direction, ShapeEmitter};

/// The file name of the generated context wire module inside `_catalog/`.
pub const WIRE_CONTEXT_MODULE_FILE: &str = "wire_context.py";

/// Render `_catalog/wire_context.py` from `CONTEXT_CALL_SCHEMAS`.
pub fn render_wire_context_module() -> String {
    let mut emitter = ShapeEmitter::new();
    let mut public_fns = String::new();
    let mut extra_exports: Vec<String> = Vec::new();

    for schema in CONTEXT_CALL_SCHEMAS {
        emit_context_call(
            schema,
            true,
            &mut emitter,
            &mut public_fns,
            &mut extra_exports,
        );
    }
    emit_context_call(
        &SEGMENT_STEPS_LEFT_SCHEMA,
        false,
        &mut emitter,
        &mut public_fns,
        &mut extra_exports,
    );
    emit_context_call(
        &NEW_SEGMENT_SCHEMA,
        false,
        &mut emitter,
        &mut public_fns,
        &mut extra_exports,
    );
    emit_unanswered_decoder(&mut emitter, &mut public_fns, &mut extra_exports);

    let mut text = format!("{GENERATED_HEADER}\n");
    text.push_str("\"\"\"Wire encoders and decoders for durable workflow context calls.\"\"\"\n\n");
    text.push_str(&render_imports());
    text.push_str(&render_all(&emitter.exports, &extra_exports));
    text.push_str(&emitter.types);
    text.push_str("\n\n");
    text.push_str(&emitter.aliases);
    text.push_str(&emitter.helpers);
    text.push_str(&public_fns);
    text
}

fn emit_context_call(
    schema: &ContextCallSchema,
    include_call_tag: bool,
    emitter: &mut ShapeEmitter,
    public_fns: &mut String,
    exports: &mut Vec<String>,
) {
    let owner = format!("Ctx{}", pascal_case(schema.name));
    let req_root = format!("{owner}Req");
    let ans_root = format!("{owner}Ans");
    let req_shape = WireType::Record(schema.members);
    let req_ty = emitter.emit_type(&owner, "Req", &req_shape, Direction::Encode);
    let ans_ty = emitter.emit_type(&owner, "Ans", &schema.answer, Direction::Decode);

    let enc_fn = format!("encode_ctx_{}", schema.name);
    let dec_fn = format!("decode_ctx_{}_answer", schema.name);
    exports.push(enc_fn.clone());
    exports.push(dec_fn.clone());

    let members_expr = emitter.encode_expr("request", &req_root, &req_shape, 0);
    let tag_stmt = match include_call_tag {
        true => format!(
            "    meta_obj[{}] = {}\n",
            string_literal(CALL_TAG),
            string_literal(schema.name)
        ),
        false => String::new(),
    };
    public_fns.push_str(&format!(
        "\n\ndef {enc_fn}(request: {req_ty}) -> tuple[bytes, bytes]:\n\
         \x20   enc = WireEncoder()\n\
         \x20   meta_obj = {members_expr}\n\
         {tag_stmt}\
         \x20   return enc.finish(meta_obj)\n",
    ));

    let path_lit = string_literal(&format!("ctx.{}.answer", schema.name));
    let dec_call = emitter.decode_expr("raw_answer", &ans_root, &schema.answer, &path_lit, 0);
    public_fns.push_str(&format!(
        "\n\ndef {dec_fn}(meta: bytes, values: bytes) -> {ans_ty}:\n\
         \x20   raw_answer = decode_answer_envelope(meta)\n\
         \x20   dec = WireDecoder(values, {path_lit})\n\
         \x20   return {dec_call}\n",
    ));
}

fn emit_unanswered_decoder(
    emitter: &mut ShapeEmitter,
    public_fns: &mut String,
    exports: &mut Vec<String>,
) {
    let shape = <UnansweredReply as WireShape>::SHAPE;
    let reply_ty = emitter.emit_type("Ctx", "UnansweredReply", &shape, Direction::Decode);
    exports.push("decode_ctx_unanswered".to_owned());
    let path_lit = string_literal("ctx.unanswered");
    let dec_call = emitter.decode_expr("parsed", "CtxUnansweredReply", &shape, &path_lit, 0);
    public_fns.push_str(&format!(
        "\n\ndef decode_ctx_unanswered(meta: bytes) -> {reply_ty}:\n\
         \x20   try:\n\
         \x20       parsed: object = json.loads(meta)\n\
         \x20   except (UnicodeDecodeError, json.JSONDecodeError) as err:\n\
         \x20       raise WireDecodeError(f'context reply metadata is not valid JSON: {{err}}') from err\n\
         \x20   dec = WireDecoder(b'', {path_lit})\n\
         \x20   return {dec_call}\n",
    ));
}

fn render_imports() -> String {
    let mut text = String::from("from __future__ import annotations\n\n");
    text.push_str("import json\n");
    text.push_str("import uuid\n");
    text.push_str("from collections.abc import Sequence\n");
    text.push_str("from datetime import datetime, timedelta\n");
    text.push_str("from typing import Literal, cast\n\n");
    text.push_str(
        "from perennial._catalog.wire_common import (\n\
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_context_module_emits_all_context_calls_and_unanswered_reply() {
        let rendered = render_wire_context_module();
        for schema in CONTEXT_CALL_SCHEMAS {
            assert!(
                rendered.contains(&format!("def encode_ctx_{}(", schema.name)),
                "missing encoder for {}",
                schema.name
            );
            assert!(
                rendered.contains(&format!("def decode_ctx_{}_answer(", schema.name)),
                "missing decoder for {}",
                schema.name
            );
        }
        assert!(rendered.contains("def encode_ctx_segment_steps_left("));
        assert!(rendered.contains("def encode_ctx_new_segment("));
        assert!(rendered.contains("def decode_ctx_unanswered("));
    }
}
