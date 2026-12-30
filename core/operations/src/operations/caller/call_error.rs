//! The refusal of a call in the caller's transaction that did not answer.
//! The error is [`CallerCallError`] of the broker.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::CallSite;
use perennial_core_model::refusal::Failure;
pub use perennial_core_store::broker::caller_transaction::call_error::CallerCallError;

impl RefusalOf for CallerCallError {
    fn failure(self, site: &CallSite) -> Failure {
        match self {
            Self::Call(error) => error.failure(site),
            Self::Statement(error) => error.failure(site),
        }
    }
}
