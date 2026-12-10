//! Tests of a task send that fails: the error hides the input, a closed
//! pooled connection is retryable, and the trace carrier is stored.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]
