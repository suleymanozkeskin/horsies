//! The signal and the signal-or-start in the caller's transaction.
//!
//! - [`held`]: the held write on the Perennial database and the outbox write on
//!   a separate app database, on any [`CallerTransaction`](perennial_core_store::history::rerun::CallerTransaction).
//! - [`signal_workflow`]: the operation `SignalWorkflowInCaller`.
//! - [`convert`]: the conversion of their failures.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod convert;
pub mod held;
pub mod signal_or_start;
pub mod signal_workflow;

pub use held::{HeldSignal, SignalCallerError};
pub use signal_or_start::{SignalOrStartHeldError, SignalOrStartWorkflowInCaller};
pub use signal_workflow::{SignalInCallerAnswer, SignalWorkflowInCaller};
