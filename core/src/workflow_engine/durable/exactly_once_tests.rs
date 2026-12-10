//! Tests that a replay or a repeated wake-up writes each fact once: the task
//! run of a queued step, a published value, a child start, a timer, and the
//! wake of a set of steps that end at once.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]
