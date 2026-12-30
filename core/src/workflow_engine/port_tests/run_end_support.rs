//! Helpers of the run end tests: the durable workflow spec, signal sends,
//! step reads, a wake-up pump of one workflow, a claim of a task attempt that
//! does not begin it, and a refusal of every end write.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]
