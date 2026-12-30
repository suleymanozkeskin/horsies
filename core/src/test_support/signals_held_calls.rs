//! Helpers of the tests of `workflow_engine::signals::held_calls_tests`.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]

use perennial_core_model::core::value_codec::{CodecRole, CodecRoot};

/// One call of the value codec: the hook, the role and the root.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CodecCall {
    Encode(CodecRole, CodecRoot),
    Decode(CodecRole, CodecRoot),
}
