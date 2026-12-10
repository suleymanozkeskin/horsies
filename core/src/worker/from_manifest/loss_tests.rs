//! Tests of a worker built from its manifest when a child dies, a worker
//! stops beating, or a wake-up is stuck: the loss code of each end, the
//! retries by policy, the fresh child of a retry, and the wake-up record of
//! a loss.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]
