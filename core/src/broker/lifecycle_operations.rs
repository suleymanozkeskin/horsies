//! Task-run lifecycle operations against the 0.9.0 PostgreSQL schema.
//!
//! Provides the outcome types of the cancel of a task run (the cancel itself
//! is [`crate::broker::task_run_cancel::cancel_task_run`]: an operator's, a
//! durable function run's (recorded) or a task body's cancel with its scope,
//! its command id probe and its operator command row).

pub use crate::broker::task_run_cancel::{
    CancelTaskRunCause, CancelTaskRunError, CancelTaskRunOutcome,
};
