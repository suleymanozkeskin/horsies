//! The check of a client's configuration and definitions.
//!
//! This package defines the types: the closed problem codes
//! ([`CheckProblemCode`]), the problems, the answers and the checked inputs.
//! The rules that produce problems are built on these types.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod problem_code;
pub mod types;

pub use problem_code::CheckProblemCode;
pub use types::{
    CheckPassed, CheckProblem, CheckSeverity, CheckText, CheckedClient, ClientInputs,
    InvalidConfig, LiveCheckProblems, OmittedProblems, ProblemList, ProblemListRefused,
    CHECK_PROBLEM_LIST_MAXIMUM, CHECK_TEXT_MAXIMUM_BYTES,
};

#[cfg(test)]
mod tests;
