//! Broker-level entry points of the commands on a workflow run: pause,
//! resume, unblock, fail and cancel ([`run_workflow_run_command`]), and the end
//! request of a durable function run ([`request_end`]).
//!
//! Each runs one synchronous transaction on the main core pool; the command
//! transactions, their state rules and their answers live in
//! [`crate::workflow_engine::lifecycle`] and [`crate::workflow_engine::signals`].

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]
