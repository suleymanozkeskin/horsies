//! The task send, the task send batch and the task rerun in the caller's transaction.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod convert;
pub mod refusals;
pub mod rerun;
pub mod send;

pub use rerun::{CallerRerunAnswer, RerunTaskRunInCaller};
pub use send::{CallerBatchAnswer, CallerSendAnswer, SendTaskBatchInCaller, SendTaskInCaller};

#[cfg(test)]
mod one_call_tests;
#[cfg(test)]
mod tests;
