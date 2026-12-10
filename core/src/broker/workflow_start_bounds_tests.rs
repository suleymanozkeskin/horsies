//! Tests of the bounds of a workflow start and of a registration: the start
//! key, the start input, a keyed start after its run leaf is dropped, a
//! repeated name and version, and a run limit.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]
