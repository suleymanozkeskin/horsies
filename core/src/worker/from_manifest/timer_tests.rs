//! Tests of the timers of workflow runs through a worker: a sleep that came
//! due while no worker ran fires once when a worker starts.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]
