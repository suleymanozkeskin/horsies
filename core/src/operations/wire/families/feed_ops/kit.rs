//! The parts that the feed and ops calls share on the wire: the closed
//! choices, the request unions, the bounded texts and counts of the answers,
//! and the request of a call with no argument.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]
