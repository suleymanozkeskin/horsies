//! Tests of the durable engine that use this layer.

#![cfg_attr(
    test,
    allow(
        clippy::too_many_lines,
        clippy::wildcard_enum_match_arm,
        reason = "the layer that these tests come from does not deny these lints"
    )
)]
#[cfg(test)]
pub(crate) mod inline_step_app;
#[cfg(test)]
pub(crate) mod replay_test_op;
