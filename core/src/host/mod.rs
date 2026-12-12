//! The host contract: the code that a client gives to the core, and the
//! handle that the core gives to a durable body.
//!
//! - [`AppCode`]: the closed traits that the core calls ([`DatabaseStepBody`],
//!   [`DurableBody`], [`StoredValueTypeCheck`], [`GraphBuilder`]).
//! - [`DurableContextHandle`]: the context of one durable wake-up.
//! - [`with_host_callback_mark`]: the mark of a callback that the core waits for.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod callback_mark;
pub mod code;
pub mod context_handle;

pub use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphBuildContext, GraphBuildFuture, GraphBuildUserError, GraphBuilder,
};
pub use callback_mark::{in_host_callback, with_host_callback_mark};
pub use code::{
    AppCode, AppCodeParts, CodeRegistrationRefused, DatabaseStepBody, DatabaseStepFuture,
    DurableBody, DurableBodyFuture, StoredValueOwner, StoredValueTypeCheck, TypeMismatch,
    WorkflowCode, WorkflowCodeKey,
};
pub use context_handle::{
    CallInFlight, CallLatch, CallWhileAnotherRuns, ContextCell, DurableContextHandle, SuspendFlag,
};

#[cfg(test)]
mod tests;
