//! The operations of the app that create runs or send signals, on the client's own pool.
//!
//! Each family has its own directory:
//! - `task_send`: `SendTask`, `SendTaskBatch`, `RerunTaskRun`.
//! - `workflow_start`: `StartWorkflow`, `StartWorkflowBatch`, `RerunWorkflowRun`.
//! - `signals`: `SignalWorkflow`, `SignalOrStartWorkflow`.
//! - `keyed`: `RunForKey` and `CallAnswer`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod keyed;
pub(crate) mod made_ids;
pub mod signals;
pub mod task_send;
pub mod workflow_start;

#[cfg(test)]
mod remembered_class_tests;
#[cfg(test)]
mod remembered_options_tests;
#[cfg(test)]
mod rerun_input_limit_tests;
#[cfg(test)]
mod second_try_tests;
#[cfg(test)]
mod started_try_tests;
