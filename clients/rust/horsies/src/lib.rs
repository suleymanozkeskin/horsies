//! horsies API v10, the Rust client: the full public surface, as types and signatures.
//!
//! Every body is `unimplemented!()`: only `cargo check` runs on this crate. The language-neutral model
//! (`api/v10/model/`) is the master; this crate is its Rust projection.
//!
//! The shape:
//! - No call panics. A call gives its outcome as a value. An answer is on the `Ok` side; a failure is on the `Err`
//!   side. `?` passes a failure on and never an answer.
//! - One set of names per verb. A write has three facts: it happened (`Ok`), it did not happen (`Not…(reason)`), it
//!   may have happened (`Maybe…`). `Maybe…` is never a kind of `Not…`: they are two variants with two payload types.
//! - A call with more than one answer gives a `#[must_use]` answer enum on `Ok` (for example
//!   [`KeyedSent`]: `Sent` or `KeyConflict`).
//! - Each call has one `Err` enum for its exact set of failed facts. A call with one failed fact gives the reason set
//!   itself on `Err`.
//! - Every reason implements [`Reason`]: `code()`, `retry()`, `subject()`, `detail()`. An outcome enum does not, so
//!   no general arm joins an answer and a failure.
//! - `publish` and `output.write` give no outcome: horsies records a failure there, and the run goes on.
//! - A durable body returns `Result<T, RunStop<E>>`, so `?` works on a step with no declared error.
//! - Every failure enum implements `Display` and `std::error::Error`. No outcome or reason enum is
//!   `#[non_exhaustive]`: a new variant fails every `match` that has no wildcard.
//! - A programmer defect panics with [`HorsiesDefect`]; it is never an outcome.
//! - Units: `std::time::Duration`; instants `chrono::DateTime<chrono::Utc>` ([`Timestamp`]); time zones
//!   `chrono_tz::Tz`.
//!
//! The lints that the docs tell a program to set: `unused_must_use = "deny"` and `unused_variables = "deny"` in
//! `[lints.rust]`, and `clippy::unused_result_ok` in CI. `let _ = ..` is the documented deliberate discard.

#![allow(unused_variables, dead_code)]

/// `text()` (the stable code text, `"DATABASE_UNREACHABLE"`) and `Display` for a closed code enum.
macro_rules! code_text {
    ($($name:ident),* $(,)?) => {$(
        impl $name {
            /// The stable code text (`"DATABASE_UNREACHABLE"`).
            pub fn text(self) -> &'static str {
                unimplemented!("API v10 design crate")
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(self.text())
            }
        }
    )*};
}

mod blocking_forms;
mod client;
pub mod code_sets;
mod context;
mod definitions;
mod graph;
mod outcomes;
mod reasons;
mod runs;
mod testing;

pub(crate) mod sealed {
    pub trait Sealed {}
}

/// The blocking forms: the blocking client, its caller transactions and the contexts of blocking bodies.
pub mod blocking {
    pub use crate::blocking_forms::*;
}

pub use client::*;
pub use context::*;
pub use definitions::*;
pub use graph::*;
pub use horsies_derive::{HorsiesError, workflow};
pub use outcomes::*;
pub use reasons::*;
pub use runs::*;
pub use testing::*;

/// The panic payload of a programmer defect or a catastrophic failure. It is never returned. Examples: a second
/// `ctx.reply` to one signal, a call of the outer client inside a worker child process, a node value used outside a
/// node input, a corrupt stored byte, an unrecognized PostgreSQL SQLSTATE.
#[derive(Debug, Clone)]
pub struct HorsiesDefect {
    /// The call, definition or component where the defect occurred.
    pub subject: String,
    /// What went wrong.
    pub cause: String,
}

impl std::fmt::Display for HorsiesDefect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.subject, self.cause)
    }
}
