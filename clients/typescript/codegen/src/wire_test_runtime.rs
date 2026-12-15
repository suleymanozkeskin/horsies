//! Renders `src/_catalog/wire_test_runtime.ts`: wire encoders and decoders for
//! the seven `TestRuntime` wire operations (`horsies_core::testing::wire`).

use horsies_core::testing::wire::TestOperation;

use crate::output::{catalog_file, GeneratedFile};
use crate::ts_text::{import_types, import_values, module_text, string_literal};

/// The stem of the generated test runtime wire module.
pub const WIRE_TEST_RUNTIME_MODULE: &str = "wire_test_runtime";

/// The generated `wire_test_runtime.ts` module. Pure.
pub fn generated_files() -> Vec<GeneratedFile> {
    vec![catalog_file(
        WIRE_TEST_RUNTIME_MODULE,
        render_wire_test_runtime_module(),
    )]
}

/// Render the full text of `wire_test_runtime.ts`. Pure.
pub fn render_wire_test_runtime_module() -> String {
    let imports = format!(
        "{}\n{}\n{}",
        import_types(&["CallName", "CrashPoint"], "catalog"),
        import_values(
            &[
                "WireDecodeError",
                "WireDecoder",
                "WireEncoder",
                "decodeAnswerEnvelope",
            ],
            "wire_common",
        ),
        import_types(&["WireCall"], "wire_common"),
    );

    let mut ops_const = String::from("export const TEST_RUNTIME_OPERATIONS = [\n");
    for op in TestOperation::ALL {
        ops_const.push_str(&format!("  {},\n", string_literal(op.name())));
    }
    ops_const.push_str("] as const;");

    let ops_type =
        "export type TestRuntimeOperation = (typeof TEST_RUNTIME_OPERATIONS)[number];".to_owned();

    let mut sections = vec![imports, ops_const, ops_type];
    sections.extend(clock_and_fault_sections());
    sections.extend(step_sections());
    module_text(&sections)
}

fn clock_and_fault_sections() -> Vec<String> {
    let clock_advance = string_literal(TestOperation::ClockAdvance.name());
    let clock_now = string_literal(TestOperation::ClockNow.name());
    let crash_at = string_literal(TestOperation::CrashAt.name());
    let lose_next_reply = string_literal(TestOperation::LoseNextReply.name());

    vec![
        format!(
            "export function encodeTestClockAdvance(by: Temporal.Duration): WireCall {{\n\
             \x20 const enc = new WireEncoder();\n\n\
             \x20 return enc.finish({{ op: {clock_advance}, args: {{ by: enc.micros(by) }} }});\n\
             }}"
        ),
        "export function decodeTestClockAdvanceAnswer(\n\
         \x20 meta: Uint8Array,\n\
         \x20 values: Uint8Array,\n\
         ): Temporal.Instant {\n\
         \x20 return new WireDecoder(values).expectEpochMicros(\n\
         \x20   decodeAnswerEnvelope(meta),\n\
         \x20   \"clock_advance.answer\",\n\
         \x20 );\n\
         }"
        .to_owned(),
        format!(
            "export function encodeTestClockNow(): WireCall {{\n\
             \x20 return new WireEncoder().finish({{ op: {clock_now}, args: {{}} }});\n\
             }}"
        ),
        "export function decodeTestClockNowAnswer(\n\
         \x20 meta: Uint8Array,\n\
         \x20 values: Uint8Array,\n\
         ): Temporal.Instant {\n\
         \x20 return new WireDecoder(values).expectEpochMicros(\n\
         \x20   decodeAnswerEnvelope(meta),\n\
         \x20   \"clock_now.answer\",\n\
         \x20 );\n\
         }"
        .to_owned(),
        format!(
            "export function encodeTestCrashAt(point: CrashPoint): WireCall {{\n\
             \x20 return new WireEncoder().finish({{ op: {crash_at}, args: {{ point }} }});\n\
             }}"
        ),
        "export function decodeTestCrashAtAnswer(meta: Uint8Array, _values: Uint8Array): void {\n\
         \x20 if (decodeAnswerEnvelope(meta) !== null) {\n\
         \x20   throw new WireDecodeError(\"crash_at.answer: expected null\");\n\
         \x20 }\n\
         }"
        .to_owned(),
        format!(
            "export function encodeTestLoseNextReply(call: CallName): WireCall {{\n\
             \x20 return new WireEncoder().finish({{ op: {lose_next_reply}, args: {{ call }} }});\n\
             }}"
        ),
        "export function decodeTestLoseNextReplyAnswer(\n\
         \x20 meta: Uint8Array,\n\
         \x20 _values: Uint8Array,\n\
         ): void {\n\
         \x20 if (decodeAnswerEnvelope(meta) !== null) {\n\
         \x20   throw new WireDecodeError(\"lose_next_reply.answer: expected null\");\n\
         \x20 }\n\
         }"
        .to_owned(),
    ]
}

fn step_sections() -> Vec<String> {
    let step = string_literal(TestOperation::Step.name());
    let run_until_idle = string_literal(TestOperation::RunUntilIdle.name());
    let lose_worker = string_literal(TestOperation::LoseWorker.name());

    vec![
        format!(
            "export function encodeTestStep(): WireCall {{\n\
             \x20 return new WireEncoder().finish({{ op: {step}, args: {{}} }});\n\
             }}"
        ),
        "export function decodeTestStepAnswer(meta: Uint8Array, values: Uint8Array): boolean {\n\
         \x20 return new WireDecoder(values).expectBool(decodeAnswerEnvelope(meta), \"step.answer\");\n\
         }"
        .to_owned(),
        format!(
            "export function encodeTestRunUntilIdle(maxSteps: number): WireCall {{\n\
             \x20 return new WireEncoder().finish({{ op: {run_until_idle}, args: {{ max_steps: maxSteps }} }});\n\
             }}"
        ),
        "export function decodeTestRunUntilIdleAnswer(\n\
         \x20 meta: Uint8Array,\n\
         \x20 values: Uint8Array,\n\
         ): number {\n\
         \x20 return new WireDecoder(values).expectInt(\n\
         \x20   decodeAnswerEnvelope(meta),\n\
         \x20   \"run_until_idle.answer\",\n\
         \x20 );\n\
         }"
        .to_owned(),
        format!(
            "export function encodeTestLoseWorker(): WireCall {{\n\
             \x20 return new WireEncoder().finish({{ op: {lose_worker}, args: {{}} }});\n\
             }}"
        ),
        "export function decodeTestLoseWorkerAnswer(meta: Uint8Array, _values: Uint8Array): void {\n\
         \x20 if (decodeAnswerEnvelope(meta) !== null) {\n\
         \x20   throw new WireDecodeError(\"lose_worker.answer: expected null\");\n\
         \x20 }\n\
         }"
        .to_owned(),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_test_runtime_emits_all_seven_operations() {
        let rendered = render_wire_test_runtime_module();
        assert_eq!(TestOperation::ALL.len(), 7);
        for op in TestOperation::ALL {
            assert!(
                rendered.contains(&string_literal(op.name())),
                "missing op {}",
                op.name()
            );
        }
        for fn_name in [
            "encodeTestClockAdvance",
            "decodeTestClockAdvanceAnswer",
            "encodeTestClockNow",
            "decodeTestClockNowAnswer",
            "encodeTestCrashAt",
            "decodeTestCrashAtAnswer",
            "encodeTestLoseNextReply",
            "decodeTestLoseNextReplyAnswer",
            "encodeTestStep",
            "decodeTestStepAnswer",
            "encodeTestRunUntilIdle",
            "decodeTestRunUntilIdleAnswer",
            "encodeTestLoseWorker",
            "decodeTestLoseWorkerAnswer",
        ] {
            assert!(
                rendered.contains(&format!("export function {fn_name}(")),
                "missing {fn_name}"
            );
        }
    }
}
