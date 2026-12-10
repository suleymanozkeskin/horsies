//! Tests of the segment limit of a workflow version through a worker: the
//! quarantine at the declared limit, and the unblock after a raised limit.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]
