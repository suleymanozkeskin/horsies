//! The conversion of a core error into a [`Failure`].
//!
//! One trait, one exhaustive implementation per error type: [`RefusalOf`].
//! A variant that only a defect can make is a [`Failure::Defect`]. The
//! implementations here are the shared ones: the database failure rule
//! ([`database::database_failure`]), [`BrokerError`], [`StatementFailure`],
//! [`RowDecodeError`] and [`ProcessConnectError`]. The error types of an
//! operation family are converted next to the family.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod broker_error;
pub mod connect;
pub mod database;
pub(crate) mod stored_code;
pub mod worker_boot;
pub use crate::worker::start_refusals as worker_start;

#[cfg(test)]
mod login_refusal_tests;
#[cfg(test)]
mod tests;
pub mod text_form;
#[cfg(test)]
mod worker_start_tests;

use crate::operations::CallSite;
pub use perennial_core_model::refusal::failure::Failure;

/// An error that a call can end with, and its one conversion.
pub trait RefusalOf {
    /// The failure of this error at `site`. Exhaustive over the variants: a
    /// variant that only a defect can make is [`Failure::Defect`], and no
    /// variant is left to a catch-all arm. Pure.
    fn failure(self, site: &CallSite) -> Failure;
}
