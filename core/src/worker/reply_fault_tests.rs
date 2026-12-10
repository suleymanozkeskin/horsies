//! Tests of a commit whose reply is lost, or whose request never reaches the
//! server, on the calls of the engine: the repeat finds the first commit, or
//! nothing was written.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]
