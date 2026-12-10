//! Tests of the durable context: operation keys, per-call step options,
//! value limits, versions and patches, segments, signals to a parent and to
//! its child, origins, outside waits, sleeps, and database step timeouts.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]
