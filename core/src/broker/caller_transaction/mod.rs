//! The caller's transaction: the statements that a call runs on it, their
//! values and failures, and the rows that a call holds in it for the relay.
//!
//! - [`runner`]: one statement of a call, and its result in its declared shape.
//! - [`clock`]: the first statement of a call on a Perennial database.
//! - [`values`]: the parameters and the columns of the statements.
//! - [`database`]: the database that the caller's connection points at.
//! - [`call_error`]: a refused call, or a failed statement.
//! - [`held_call`]: where a held call was written.
//! - [`held_signal`], [`held_signal_or_start`]: the write of a held signal and of
//!   a held signal-or-start.
//!
//! Nothing here begins, commits or rolls back the caller's transaction.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod call_error;
pub(crate) mod clock;
pub mod database;
pub mod held_call;
pub mod held_signal;
pub mod held_signal_or_start;
pub mod rollback_only;
pub mod runner;
pub mod values;
