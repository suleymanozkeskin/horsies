//! Render `_catalog/wire_test_runtime.py`: wire encoders and decoders for the
//! seven `TestRuntime` wire operations (`perennial_core::testing::wire`).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core::testing::wire::TestOperation;

use crate::python_text::{string_literal, GENERATED_HEADER};

/// The file name of the test runtime wire module inside `_catalog/`.
pub const WIRE_TEST_RUNTIME_MODULE_FILE: &str = "wire_test_runtime.py";

/// Render `_catalog/wire_test_runtime.py`.
pub fn render_wire_test_runtime_module() -> String {
    let ops: Vec<String> = TestOperation::ALL
        .iter()
        .map(|op| string_literal(op.name()))
        .collect();
    let ops_tuple = format!("({},)", ops.join(", "));
    format!(
        "{header}{body}",
        header = render_header(&ops_tuple),
        body = render_codecs(),
    )
}

fn render_header(ops_tuple: &str) -> String {
    let lines = [
        GENERATED_HEADER.to_owned(),
        "\"\"\"Wire encoders and decoders for TestRuntime operations.\"\"\"".to_owned(),
        String::new(),
        "from __future__ import annotations".to_owned(),
        String::new(),
        "from datetime import datetime, timedelta".to_owned(),
        "from typing import Final".to_owned(),
        String::new(),
        "from perennial._catalog.catalog import CallName, CrashPoint".to_owned(),
        "from perennial._catalog.wire_common import (".to_owned(),
        "    WireDecodeError,".to_owned(),
        "    WireDecoder,".to_owned(),
        "    WireEncoder,".to_owned(),
        "    decode_answer_envelope,".to_owned(),
        ")".to_owned(),
        String::new(),
        "__all__ = [".to_owned(),
        "    'TEST_RUNTIME_OPERATIONS',".to_owned(),
        "    'encode_test_clock_advance',".to_owned(),
        "    'decode_test_clock_advance_answer',".to_owned(),
        "    'encode_test_clock_now',".to_owned(),
        "    'decode_test_clock_now_answer',".to_owned(),
        "    'encode_test_crash_at',".to_owned(),
        "    'decode_test_crash_at_answer',".to_owned(),
        "    'encode_test_lose_next_reply',".to_owned(),
        "    'decode_test_lose_next_reply_answer',".to_owned(),
        "    'encode_test_step',".to_owned(),
        "    'decode_test_step_answer',".to_owned(),
        "    'encode_test_run_until_idle',".to_owned(),
        "    'decode_test_run_until_idle_answer',".to_owned(),
        "    'encode_test_lose_worker',".to_owned(),
        "    'decode_test_lose_worker_answer',".to_owned(),
        "]".to_owned(),
        String::new(),
        format!("TEST_RUNTIME_OPERATIONS: Final[tuple[str, ...]] = {ops_tuple}"),
        String::new(),
        String::new(),
    ];
    lines.join("\n") + "\n"
}

fn render_codecs() -> String {
    format!(
        "{}{}",
        render_clock_and_fault_codecs(),
        render_step_codecs()
    )
}

fn render_clock_and_fault_codecs() -> String {
    let clock_advance = string_literal(TestOperation::ClockAdvance.name());
    let clock_now = string_literal(TestOperation::ClockNow.name());
    let crash_at = string_literal(TestOperation::CrashAt.name());
    let lose_next_reply = string_literal(TestOperation::LoseNextReply.name());
    let lines = [
        "def encode_test_clock_advance(by: timedelta) -> tuple[bytes, bytes]:".to_owned(),
        "    enc = WireEncoder()".to_owned(),
        format!(
            "    return enc.finish({{'op': {clock_advance}, 'args': {{'by': enc.micros(by)}}}})"
        ),
        String::new(),
        String::new(),
        "def decode_test_clock_advance_answer(meta: bytes, values: bytes) -> datetime:".to_owned(),
        "    return WireDecoder(values).expect_epoch_micros(decode_answer_envelope(meta), 'clock_advance.answer')".to_owned(),
        String::new(),
        String::new(),
        "def encode_test_clock_now() -> tuple[bytes, bytes]:".to_owned(),
        format!("    return WireEncoder().finish({{'op': {clock_now}, 'args': {{}}}})"),
        String::new(),
        String::new(),
        "def decode_test_clock_now_answer(meta: bytes, values: bytes) -> datetime:".to_owned(),
        "    return WireDecoder(values).expect_epoch_micros(decode_answer_envelope(meta), 'clock_now.answer')".to_owned(),
        String::new(),
        String::new(),
        "def encode_test_crash_at(point: CrashPoint) -> tuple[bytes, bytes]:".to_owned(),
        format!(
            "    return WireEncoder().finish({{'op': {crash_at}, 'args': {{'point': point.value}}}})"
        ),
        String::new(),
        String::new(),
        "def decode_test_crash_at_answer(meta: bytes, values: bytes) -> None:".to_owned(),
        "    _ = values".to_owned(),
        "    if decode_answer_envelope(meta) is not None:".to_owned(),
        "        raise WireDecodeError('crash_at.answer: expected null')".to_owned(),
        String::new(),
        String::new(),
        "def encode_test_lose_next_reply(call: CallName) -> tuple[bytes, bytes]:".to_owned(),
        format!(
            "    return WireEncoder().finish({{'op': {lose_next_reply}, 'args': {{'call': call.value}}}})"
        ),
        String::new(),
        String::new(),
        "def decode_test_lose_next_reply_answer(meta: bytes, values: bytes) -> None:".to_owned(),
        "    _ = values".to_owned(),
        "    if decode_answer_envelope(meta) is not None:".to_owned(),
        "        raise WireDecodeError('lose_next_reply.answer: expected null')".to_owned(),
        String::new(),
        String::new(),
    ];
    lines.join("\n") + "\n"
}

fn render_step_codecs() -> String {
    let step = string_literal(TestOperation::Step.name());
    let run_until_idle = string_literal(TestOperation::RunUntilIdle.name());
    let lose_worker = string_literal(TestOperation::LoseWorker.name());
    let lines = [
        "def encode_test_step() -> tuple[bytes, bytes]:".to_owned(),
        format!("    return WireEncoder().finish({{'op': {step}, 'args': {{}}}})"),
        String::new(),
        String::new(),
        "def decode_test_step_answer(meta: bytes, values: bytes) -> bool:".to_owned(),
        "    return WireDecoder(values).expect_bool(decode_answer_envelope(meta), 'step.answer')".to_owned(),
        String::new(),
        String::new(),
        "def encode_test_run_until_idle(max_items: int) -> tuple[bytes, bytes]:".to_owned(),
        format!(
            "    return WireEncoder().finish({{'op': {run_until_idle}, 'args': {{'max_items': max_items}}}})"
        ),
        String::new(),
        String::new(),
        "def decode_test_run_until_idle_answer(meta: bytes, values: bytes) -> int:".to_owned(),
        "    return WireDecoder(values).expect_int(decode_answer_envelope(meta), 'run_until_idle.answer')".to_owned(),
        String::new(),
        String::new(),
        "def encode_test_lose_worker() -> tuple[bytes, bytes]:".to_owned(),
        format!("    return WireEncoder().finish({{'op': {lose_worker}, 'args': {{}}}})"),
        String::new(),
        String::new(),
        "def decode_test_lose_worker_answer(meta: bytes, values: bytes) -> None:".to_owned(),
        "    _ = values".to_owned(),
        "    if decode_answer_envelope(meta) is not None:".to_owned(),
        "        raise WireDecodeError('lose_worker.answer: expected null')".to_owned(),
    ];
    lines.join("\n") + "\n"
}
