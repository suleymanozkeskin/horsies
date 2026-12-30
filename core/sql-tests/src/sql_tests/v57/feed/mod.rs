//! The sequenced event feed on PostgreSQL: the concurrency check of the
//! order guarantee and the four demonstrations (an open transaction
//! elsewhere, commits out of order, a failed sequencer, two sequencers).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod concurrency;
mod demos;
