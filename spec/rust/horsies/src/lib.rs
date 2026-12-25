//! horsies API v10, the Rust client: the full public surface, as types and signatures.
//!
//! Every body is `unimplemented!()`: only `cargo check` runs on this crate. The language-neutral model
//! (`spec/model/`) is the master; this crate is its Rust projection.
//!
//! The shape:
//! - No call panics. A call gives its outcome as a value.
//! - A write that can end in a Maybe gives ONE flat `#[must_use]` outcome enum per verb ([`SendOutcome`],
//!   [`KeyedSendOutcome`], [`StartOutcome`], [`CommandOutcome`], [`FeedReadOutcome`], ...): it happened (`Sent`), it did
//!   not happen (`NotSent(reason)`), it may have happened (`MaybeSent(maybe)`), and the other answers of the verb
//!   (`KeyConflict`). It is no `Result`: `?` cannot pass a Maybe on, and `is_ok()` cannot call a lost reply a success.
//!   `Maybe…` is never a kind of `Not…`: they are two variants with two payload types. No outcome enum is
//!   `#[non_exhaustive]`: a `_ =>` arm would join `NotSent` and `MaybeSent` again.
//! - A call with a certain answer (a read, a wait, a caller transaction, a durable step, `create`, `check`) gives
//!   `Result<Answer, Reason>`: an answer is on `Ok`, a failure on `Err`, and `?` passes a failure on and never an
//!   answer. A call with more than one answer gives a `#[must_use]` answer enum on `Ok` (for example [`WaitAnswer`]).
//! - Every reason implements [`Reason`]: `code()`, `retry()`, `subject()`, `detail()`. An outcome enum does not, so
//!   no general arm joins an answer and a failure.
//! - A task body returns `Result<T, AttemptStop<E>>`. `AttemptStop` converts from the reason of a `Not…` fact and from
//!   the Maybe of a KEYED call (the same call again is safe), never from the Maybe of an unkeyed call (a repeat would
//!   write twice): returning one is a compile error.
//! - `publish` and `output.write` give no outcome. In a task attempt horsies records a failed write, and the attempt
//!   goes on. In a durable body a published value over the registered limit quarantines the run.
//! - A durable body returns `Result<T, RunStop<E>>`, so `?` works on a step with no declared error.
//! - `std::error::Error` is on the types of a certain failure only: a reason, a reason set, [`StepError`],
//!   [`WaitError`]. A type that may hide a write ([`MaybeSent`], [`LostReply`], [`OutcomeUnknowable`], an outcome enum)
//!   is not an error: `anyhow` and `Box<dyn Error>` cannot take it. No outcome or reason enum is `#[non_exhaustive]`:
//!   a new variant fails every `match` that has no wildcard.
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
                unimplemented!("API design crate")
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(self.text())
            }
        }
    )*};
}

/// The conversions of a catalog of codes: `CodeSet` (its catalog is itself) and `From` into `ReasonCode`.
macro_rules! catalog_codes {
    ($($name:ident),* $(,)?) => {$(
        impl crate::sealed::Sealed for $name {}
        impl crate::reasons::CodeSet for $name {
            type Catalog = $name;
            fn catalog(self) -> $name {
                self
            }
        }
        impl From<$name> for crate::code_sets::ReasonCode {
            fn from(code: $name) -> crate::code_sets::ReasonCode {
                unimplemented!("API design crate")
            }
        }
        impl TryFrom<crate::code_sets::ReasonCode> for $name {
            type Error = crate::reasons::CodeOutsideSet;
            fn try_from(code: crate::code_sets::ReasonCode) -> Result<$name, crate::reasons::CodeOutsideSet> {
                unimplemented!("API design crate")
            }
        }
    )*};
}

/// A catalog that is a part of a wider one (`BuiltInCode` of `FailureCause`): `From` into the wider catalog, variant
/// by variant.
macro_rules! code_parts {
    ($part:ident => $whole:ident { $($variant:ident),* $(,)? }) => {
        impl From<$part> for crate::code_sets::$whole {
            fn from(code: $part) -> crate::code_sets::$whole {
                match code { $($part::$variant => crate::code_sets::$whole::$variant,)* }
            }
        }
    };
}

/// An exact code set of a call: `CodeSet`, `From` into its catalog and into `ReasonCode` (variant by variant, so a
/// code that its catalog lacks fails the build), `text()` and `Display`.
macro_rules! code_set {
    ($name:ident => $catalog:ident { $($variant:ident),* $(,)? }) => {
        impl crate::sealed::Sealed for $name {}
        impl From<$name> for $catalog {
            fn from(code: $name) -> $catalog {
                match code { $($name::$variant => $catalog::$variant,)* }
            }
        }
        impl From<$name> for crate::code_sets::ReasonCode {
            fn from(code: $name) -> crate::code_sets::ReasonCode {
                match code { $($name::$variant => crate::code_sets::ReasonCode::$variant,)* }
            }
        }
        impl TryFrom<crate::code_sets::ReasonCode> for $name {
            type Error = crate::reasons::CodeOutsideSet;
            fn try_from(code: crate::code_sets::ReasonCode) -> Result<$name, crate::reasons::CodeOutsideSet> {
                unimplemented!("API design crate")
            }
        }
        impl TryFrom<$catalog> for $name {
            type Error = crate::reasons::CodeOutsideSet;
            fn try_from(code: $catalog) -> Result<$name, crate::reasons::CodeOutsideSet> {
                unimplemented!("API design crate")
            }
        }
        impl crate::reasons::CodeSet for $name {
            type Catalog = $catalog;
            fn catalog(self) -> $catalog {
                self.into()
            }
        }
        impl $name {
            /// The stable code text (`"DATABASE_UNREACHABLE"`).
            pub fn text(self) -> &'static str {
                crate::code_sets::ReasonCode::from(self).text()
            }
        }
        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(self.text())
            }
        }
    };
}

/// A reason set of a certain failure: `Reason` (each method asks the reason inside), `Display` and `std::error::Error`.
macro_rules! reason_set {
    ($name:ident { $($variant:ident),* $(,)? }) => {
        impl crate::reasons::Reason for $name {
            fn code(&self) -> crate::code_sets::ReasonCode {
                match self { $(Self::$variant(reason) => reason.code(),)* }
            }
            fn retry(&self) -> crate::reasons::RetryCondition {
                match self { $(Self::$variant(reason) => reason.retry(),)* }
            }
            fn subject(&self) -> &crate::reasons::ReasonSubject {
                match self { $(Self::$variant(reason) => reason.subject(),)* }
            }
            fn detail(&self) -> Option<&str> {
                match self { $(Self::$variant(reason) => reason.detail(),)* }
            }
        }
        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                let code = crate::reasons::Reason::code(self);
                match crate::reasons::Reason::detail(self) {
                    Some(detail) => write!(f, "{code}: {detail}"),
                    None => write!(f, "{code}"),
                }
            }
        }
        impl std::error::Error for $name {}
    };
}

/// A reason set that holds a Maybe reason (`LostReply`, `OutcomeUnknowable`): `Reason` and `Display`, and no
/// `std::error::Error`: a write that may have happened is not an error that `?` can pass on.
macro_rules! maybe_reason_set {
    ($name:ident { $($variant:ident),* $(,)? }) => {
        impl crate::reasons::Reason for $name {
            fn code(&self) -> crate::code_sets::ReasonCode {
                match self { $(Self::$variant(reason) => reason.code(),)* }
            }
            fn retry(&self) -> crate::reasons::RetryCondition {
                match self { $(Self::$variant(reason) => reason.retry(),)* }
            }
            fn subject(&self) -> &crate::reasons::ReasonSubject {
                match self { $(Self::$variant(reason) => reason.subject(),)* }
            }
            fn detail(&self) -> Option<&str> {
                match self { $(Self::$variant(reason) => reason.detail(),)* }
            }
        }
        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                let code = crate::reasons::Reason::code(self);
                match crate::reasons::Reason::detail(self) {
                    Some(detail) => write!(f, "{code}: {detail}"),
                    None => write!(f, "{code}"),
                }
            }
        }
    };
}

mod blocking_forms;
mod client;
mod code_sets;
mod context;
mod definitions;
mod graph;
mod outcomes;
mod reasons;
mod runs;
mod sql_values;
mod testing;

pub(crate) mod sealed {
    pub trait Sealed {}
}

/// The blocking forms: the blocking client, its caller transactions and the contexts of blocking bodies.
pub mod blocking {
    pub use crate::blocking_forms::*;
    pub use horsies_derive::blocking_wait_first as wait_first;
}

pub mod cli;

/// The exact sets of the calls of a caller transaction: the reasons of each call ([`TxSendReason`](sets::TxSendReason)),
/// the reasons of the answers of held calls, and the codes of each reason ([`TxSendDeploy`](sets::TxSendDeploy)). A
/// program names one of them to type a value that it passes on, or to match its reasons. The outcomes themselves are in
/// the root.
pub mod sets {
    pub use crate::code_sets::in_sets::*;
}

pub use client::*;
pub use code_sets::in_root::*;
pub use context::*;
pub use definitions::*;
pub use graph::*;
pub use horsies_derive::{HorsiesError, task, wait_first, workflow};
pub use outcomes::*;
pub use reasons::*;
pub use runs::*;
pub use sql_values::*;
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
