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

pub mod attempt_scope;
pub mod body_end;
pub mod callback_bound;
pub mod callback_mark;
pub mod code;
pub mod context_calls;
pub mod context_handle;
pub mod hosted_steps;
pub mod step_statements;

pub use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphBuildContext, GraphBuildFailure, GraphBuildFuture, GraphBuildUserError,
    GraphBuilder,
};
pub use body_end::{
    settle_by_seal, BodySeal, BrokerEnd, DurableSuspendToken, EndingFailure, HostBodyEnd,
};
pub use callback_bound::{
    run_bounded_host_callback, HostCallbackGate, HostCallbackTimedOut, HOST_CALLBACK_BOUND,
};
pub use callback_mark::{in_host_callback, with_host_callback_mark};
pub use code::{
    AppCode, AppCodeParts, CodeRegistrationRefused, DatabaseStepBody, DatabaseStepFuture,
    DurableBody, DurableBodyFuture, DurableCode, StoredValueOwner, StoredValueTypeCheck,
    TypeMismatch, WorkflowCode, WorkflowCodeKey,
};
pub use context_calls::{ContextAnswer, ContextCall, ContextReply};
pub use context_handle::{
    BodyFacts, CallInFlight, CallLatch, CallWhileAnotherRuns, ContextCell, DurableContextHandle,
    SuspendFlag,
};

#[cfg(test)]
mod tests;

pub use attempt_scope::{
    current_attempt, with_async_attempt, with_blocking_attempt, NoAttemptInScope,
};
pub use hosted_steps::{
    DatabaseStepCall, HostedCode, InlineStepCall, StepConnection, StepConnectionOpened, StepTxToken,
};
pub use step_statements::{
    transaction_control_word, StepParam, StepRow, StepStatement, StepStatementFailure,
    StepStatementOutcome, StepStatementRefusal, StepValue, STEP_STATEMENT_ROWS_MAXIMUM,
};
