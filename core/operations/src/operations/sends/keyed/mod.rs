//! The operations `TaskRunForKey`, `WorkflowRunForKey` and `CallAnswer`.
//!
//! - `TaskRunForKey` and `WorkflowRunForKey` are the two kinds of v9
//!   `run_for_key`: the run that an idempotency key names now.
//! - `CallAnswer` reads the answer of a call that the caller's transaction
//!   deferred (v9 `call_answer`).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod call_answer;
pub mod run_for_key;

#[cfg(test)]
mod tests;

pub use call_answer::{CallAnswer, CallAnswerSource, CallAnswerState, SeparateOutbox};
pub use perennial_core_store::broker::history_reads::KeyedTaskRunRead;
pub use perennial_core_store::broker::outbox::{
    AppliedCommandOutcome, BatchAppliedItem, WorkflowBatchAppliedItem,
};
pub use perennial_core_store::broker::workflow_reads::KeyedWorkflowRunRead;
pub use run_for_key::{TaskRunForKey, WorkflowRunForKey};
