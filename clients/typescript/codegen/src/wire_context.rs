//! Renders `src/_catalog/wire_context.ts`: typed encoders and decoders for
//! durable workflow context calls (`CONTEXT_CALL_SCHEMAS`), synchronous reads
//! (`SEGMENT_STEPS_LEFT_SCHEMA`, `NEW_SEGMENT_SCHEMA`), and unanswered replies
//! (`UnansweredReply`).

use perennial_core::operations::wire::context::{
    ContextCallSchema, UnansweredReply, CALL_TAG, CONTEXT_CALL_SCHEMAS, NEW_SEGMENT_SCHEMA,
    SEGMENT_STEPS_LEFT_SCHEMA,
};
use perennial_core::operations::wire::shape::{WireShape, WireType};

use crate::output::{catalog_file, GeneratedFile};
use crate::ts_text::{
    import_types, import_values, module_text, pascal_case_of_snake, string_literal,
};
use crate::wire_shape::{encode_expr, expr_uses_dec, Direction, ShapeEmitter};

/// The stem of the generated durable context wire module.
pub const WIRE_CONTEXT_MODULE: &str = "wire_context";

/// The generated `wire_context.ts` module. Pure.
pub fn generated_files() -> Vec<GeneratedFile> {
    vec![catalog_file(
        WIRE_CONTEXT_MODULE,
        render_wire_context_module(),
    )]
}

/// Render the full text of `wire_context.ts` from `CONTEXT_CALL_SCHEMAS`. Pure.
pub fn render_wire_context_module() -> String {
    let mut emitter = ShapeEmitter::new();
    let mut public_fns: Vec<String> = Vec::with_capacity((CONTEXT_CALL_SCHEMAS.len() + 2) * 2 + 1);

    for schema in CONTEXT_CALL_SCHEMAS {
        emit_context_call(schema, true, &mut emitter, &mut public_fns);
    }
    emit_context_call(
        &SEGMENT_STEPS_LEFT_SCHEMA,
        false,
        &mut emitter,
        &mut public_fns,
    );
    emit_context_call(&NEW_SEGMENT_SCHEMA, false, &mut emitter, &mut public_fns);
    emit_unanswered_decoder(&mut emitter, &mut public_fns);

    let mut value_imports = vec![
        "WireDecoder",
        "WireEncoder",
        "decodeAnswerEnvelope",
        "parseWireJson",
    ];
    if emitter.uses_decode_error {
        value_imports.insert(0, "WireDecodeError");
    }

    let imports = format!(
        "{}\n{}",
        import_values(&value_imports, "wire_common"),
        import_types(&["WireCall", "WireJson"], "wire_common"),
    );

    let mut sections = vec![imports];
    sections.extend(emitter.type_sections);
    sections.extend(emitter.choice_sections);
    sections.extend(emitter.helper_sections);
    sections.extend(public_fns);
    module_text(&sections)
}

fn emit_context_call(
    schema: &ContextCallSchema,
    include_call_tag: bool,
    emitter: &mut ShapeEmitter,
    public_fns: &mut Vec<String>,
) {
    let call_pascal = pascal_case_of_snake(schema.name);
    let req_root = format!("Ctx{call_pascal}Req");
    let ans_root = format!("Ctx{call_pascal}Ans");
    let req_ty_shape = WireType::Record(schema.members);
    let req_ty = emitter.emit_type(&req_root, &req_ty_shape, Direction::Encode);
    let ans_ty = emitter.emit_type(&ans_root, &schema.answer, Direction::Decode);

    let enc_fn = format!("encodeCtx{call_pascal}");
    let dec_fn = format!("decodeCtx{call_pascal}Answer");

    let members_expr = encode_expr("request", &req_root, &req_ty_shape, 0);
    let meta_build = match include_call_tag {
        true => format!(
            "\n  const metaObj: Record<string, WireJson> = {{\n\
             \x20   {}: {},\n\
             \x20   ...{members_expr},\n\
             \x20 }};",
            string_literal(CALL_TAG),
            string_literal(schema.name),
        ),
        false => format!("  const metaObj = {members_expr};"),
    };
    public_fns.push(format!(
        "export function {enc_fn}(request: {req_ty}): WireCall {{\n\
         \x20 const enc = new WireEncoder();\n\
         {meta_build}\n\n\
         \x20 return enc.finish(metaObj);\n\
         }}"
    ));

    let path_lit = string_literal(&format!("ctx.{}.answer", schema.name));
    let dec_call = emitter.decode_expr("rawAnswer", &ans_root, &schema.answer, &path_lit, 0);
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
         }}"
    ));
}

fn emit_unanswered_decoder(emitter: &mut ShapeEmitter, public_fns: &mut Vec<String>) {
    let shape = <UnansweredReply as WireShape>::SHAPE;
    let reply_ty = emitter.emit_type("CtxUnansweredReply", &shape, Direction::Decode);
    let path_lit = string_literal("ctx.unanswered");
    let dec_call = emitter.decode_expr("parsed", "CtxUnansweredReply", &shape, &path_lit, 0);
    public_fns.push(format!(
        "export function decodeCtxUnanswered(meta: Uint8Array): {reply_ty} {{\n\
         \x20 const parsed = parseWireJson(meta, \"context reply metadata\");\n\
         \x20 const dec = new WireDecoder(new Uint8Array(0));\n\n\
         \x20 return {dec_call};\n\
         }}"
    ));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_context_module_emits_all_context_calls_and_unanswered_reply() {
        let rendered = render_wire_context_module();
        for schema in CONTEXT_CALL_SCHEMAS {
            let call_pascal = pascal_case_of_snake(schema.name);
            assert!(
                rendered.contains(&format!("export function encodeCtx{call_pascal}(")),
                "missing encoder for {}",
                schema.name
            );
            assert!(
                rendered.contains(&format!("export function decodeCtx{call_pascal}Answer(")),
                "missing decoder for {}",
                schema.name
            );
        }
        assert!(rendered.contains("export function encodeCtxSegmentStepsLeft("));
        assert!(rendered.contains("export function decodeCtxSegmentStepsLeftAnswer("));
        assert!(rendered.contains("export function encodeCtxNewSegment("));
        assert!(rendered.contains("export function decodeCtxNewSegmentAnswer("));
        assert!(rendered.contains("export function decodeCtxUnanswered("));
    }
}
