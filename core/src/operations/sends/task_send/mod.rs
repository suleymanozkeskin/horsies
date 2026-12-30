//! The operations `SendTask`, `SendTaskBatch` and `RerunTaskRun`.
//!
//! - [`send`]: one send and one send batch.
//! - [`rerun`]: one rerun of a task run.
//! - [`convert`]: the conversion of their errors into refusals.
//! - [`refusals`]: the v9 refusal sets of the three operations.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod convert;
pub(crate) mod made_with;
pub mod refusals;
pub mod rerun;
pub mod send;

// The answers of the task sends.
pub use perennial_core_store::broker::enqueue_task::{
    ReplayedRunEnd, SendItemOutcome, SendLimitDisposition, SendTaskAnswer, SendTaskBatchAnswer,
    UnknownRunEndCode,
};
pub use perennial_core_store::history::rerun::TaskRerunAnswer;
pub use rerun::RerunTaskRun;
pub use send::{SendTask, SendTaskBatch};

#[cfg(test)]
mod tests;
