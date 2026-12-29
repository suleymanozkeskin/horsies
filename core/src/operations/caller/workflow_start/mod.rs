//! The workflow start, the workflow start batch and the workflow rerun in
//! the caller's transaction.
//!
//! - `StartWorkflowInCaller`, `StartWorkflowBatchInCaller`: unkeyed on the
//!   Perennial database, a start writes its run inline; keyed it is held (one
//!   `perennial_caller_commands` row), because a key row is one that other
//!   writers wait for; on an app database it is deferred (one outbox row).
//! - `RerunWorkflowRunInCaller`: unkeyed on the Perennial database it writes the
//!   new run inline; keyed it is held; on an app database it is deferred.
//!
//! The inline form is `crate::workflow_engine::start_statement::inline`. The
//! held form of a start is `hold_starts_owned_in_caller` of `crate::broker::outbox`,
//! which the signal-or-start of a caller's transaction uses too.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod answer;
pub mod rerun;
pub mod start;

pub use answer::{CallerStartAnswer, CallerStartBatchAnswer, HeldCallAnswer, WrittenStart};
pub use rerun::RerunWorkflowRunInCaller;
pub use start::{StartWorkflowBatchInCaller, StartWorkflowInCaller};

#[cfg(test)]
mod inline_tests;
#[cfg(test)]
mod tests;
