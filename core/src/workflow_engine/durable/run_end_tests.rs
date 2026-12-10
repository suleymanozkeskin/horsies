//! Tests of the end of a durable run and of its commands: the open steps at
//! the return, the run limits of steps, children and runs, pause, resume and
//! the deadline of a paused run, the source of a rerun, and the held range
//! of a live tree.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]
