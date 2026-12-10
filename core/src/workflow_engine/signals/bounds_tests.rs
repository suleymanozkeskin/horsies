//! Tests of the bounds of the signal calls: the dedup key, the match key,
//! the reason of a rerun or of an end request, and the payload size.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]
