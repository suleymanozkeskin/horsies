//! Tests of the inputs of a graph's nodes: a child node's input from an
//! upstream value, and the origin of the root in a child graph's build.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]
