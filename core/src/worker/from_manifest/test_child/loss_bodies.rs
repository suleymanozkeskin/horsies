//! The bodies of the core test child that end their child process or run
//! past their time, for the loss tests of the worker.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::core::registry::task::TaskRegistry;
use crate::worker::executor::child_host::ChildWorkflows;

/// Registers the tasks and the workflow bodies of this module in the app of
/// the core test child.
pub(super) fn register(_registry: &mut TaskRegistry, _workflows: &mut ChildWorkflows) {}
