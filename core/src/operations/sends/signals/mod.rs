//! The operations `SignalWorkflow` and `SignalOrStartWorkflow`.
//!
//! - [`signal_workflow`]: v9 `signal` on the client's own pool.
//! - [`convert`]: the conversions of the family, and the stored answer of a
//!   held signal.
//! - [`refused_run`]: the one read of the facts that a refusal names (the key
//!   of an ended run, the workflow name of a run of another definition).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod convert;
pub mod refused_run;
pub mod signal_or_start;
pub mod signal_or_start_convert;
pub mod signal_workflow;

pub(crate) use convert::signal_refusal_kind_of_stored;
pub use convert::{stored_answer_site, SignalWorkflowError};
pub(crate) use refused_run::{location_of_refused_run, read_refused_run_facts};
pub use refused_run::{RefusedRunFacts, RefusedRunReadError};
pub use signal_or_start::SignalOrStartWorkflow;
pub use signal_or_start_convert::SignalOrStartCallError;
pub use signal_workflow::SignalWorkflow;

#[cfg(test)]
mod signal_or_start_tests;
#[cfg(test)]
mod tests;
