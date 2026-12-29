//! The operations `StartWorkflow`, `StartWorkflowBatch` and `RerunWorkflowRun`.
//!
//! - `start`: `StartWorkflow` and `StartWorkflowBatch`.
//! - `rerun`: `RerunWorkflowRun`.
//! - `class_of_version`: where the retention class of a start comes from, its first
//!   statement and the compare of its repeat.
//! - `answered`: the answer of a call and the copy that gave it.
//! - `convert`: the `RefusalOf` impls of the workflow start and rerun errors.
//! - `lost`: the repair record of a lost start.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod answered;
pub(crate) mod class_of_version;
pub mod convert;
#[cfg(test)]
pub(crate) mod fixture;
pub mod lost;
pub mod rerun;
pub mod start;

pub use answered::{Answered, CopyOutcome};
// The answers of the workflow starts.
pub use crate::core::history::rerun::{RerunKey, WorkflowRerunAnswer};
pub use crate::workflow_engine::start_statement::{
    StartLimitDisposition, StartWorkflowAnswer, StartWorkflowBatchAnswer, StartWorkflowItemOutcome,
};
pub use rerun::RerunWorkflowRun;
pub use start::{StartWorkflow, StartWorkflowBatch};

#[cfg(test)]
mod tests;
