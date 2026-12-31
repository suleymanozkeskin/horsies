//! The Rust client of Perennial. The language-neutral model (`spec/model/`) is the master; this crate is its Rust
//! projection, and the other clients (Python, TypeScript) have the same names and the same facts.
//!
//! The shape:
//! - No call panics. A call gives its outcome as a value.
//! - A write that can end with a lost reply gives one flat `#[must_use]` outcome enum with three facts: it happened
//!   (`Sent`, `Started`, ...), it did not happen (`NotSent(reason)`), it may have happened (`MaybeSent(maybe)`).
//!   `?` never turns a lost reply into a failure, because the write has no `Result`.
//! - A read, a wait, a caller transaction, a durable step, `create` and `check` give `Result`: its `Err` is one
//!   reason or one reason set, and `?` passes a failure on and never an answer.
//! - Every reason implements [`Reason`]: `code()`, `retry()`, `subject()`, `detail()`. An outcome enum does not, so
//!   no general arm joins an answer and a failure.
//! - `publish` and `output.write` give no outcome. In a task attempt Perennial records a failed write, and the attempt
//!   goes on. In a durable body a published value over the registered limit quarantines the run.
//! - A durable body returns `Result<T, RunStop<E>>`, so `?` works on a step with no declared error.
//! - Every failure enum implements `Display` and `std::error::Error`. No outcome or reason enum is
//!   `#[non_exhaustive]`: a new variant fails every `match` that has no wildcard.
//! - A programmer defect panics with [`PerennialDefect`]; it is never an outcome.
//! - Units: `std::time::Duration`; instants `chrono::DateTime<chrono::Utc>` ([`Timestamp`]); time zones
//!   `chrono_tz::Tz`.
//!
//! The Rust rule that every outcome is looked at is checked at compile time only: `#[must_use]` on the answer types
//! and the denied lints below. `#[perennial::task]` puts `#[deny(unused_must_use)]` on the task body `run`, and
//! `#[perennial::workflow]` puts it on the body that it owns (`run` of a durable function, `build` of a graph), so a
//! task or workflow body that drops an outcome does not compile whatever lints the crate sets. There is no run-time
//! tracking of a dropped outcome.
//!
//! The lints that the docs tell a program to set: `unused_must_use = "deny"` and `unused_variables = "deny"` in
//! `[lints.rust]`, and `clippy::unused_result_ok` in CI. `let _ = ..` is the documented deliberate discard.

#![allow(unused_variables, dead_code)]
#![cfg_attr(not(test), deny(clippy::large_futures))]
#![allow(
    clippy::type_complexity,
    clippy::needless_pass_by_value,
    clippy::new_without_default,
    clippy::large_enum_variant,
    reason = "the failure enums and the signatures of the frozen v10 surface (definitions, calls and configs by value) are large and nested; the client does not change them"
)]

/// `text()` (the stable code text, `"DATABASE_UNREACHABLE"`) and `Display` for a closed code enum.
macro_rules! code_text {
    ($($name:ident),* $(,)?) => {$(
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
    )*};
}

/// `From` a catalog into `ReasonCode`, variant by variant: a variant that `ReasonCode` lacks fails the build.
macro_rules! into_reason_code {
    ($name:ident { $($variant:ident),* $(,)? }) => {
        impl From<$name> for crate::code_sets::ReasonCode {
            fn from(code: $name) -> crate::code_sets::ReasonCode {
                match code { $($name::$variant => crate::code_sets::ReasonCode::$variant,)* }
            }
        }
        impl TryFrom<crate::code_sets::ReasonCode> for $name {
            type Error = crate::reasons::CodeOutsideSet;
            /// The flat code as a member of this catalog. A code that the catalog does not list is refused.
            fn try_from(code: crate::code_sets::ReasonCode) -> Result<$name, crate::reasons::CodeOutsideSet> {
                match code {
                    $(crate::code_sets::ReasonCode::$variant => Ok($name::$variant),)*
                    other => Err(crate::reasons::CodeOutsideSet { code: other, set: stringify!($name) }),
                }
            }
        }
    };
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
        impl crate::reasons::CodeSet for $name {
            type Catalog = $catalog;
            fn catalog(self) -> $catalog {
                self.into()
            }
        }
        impl $name {
            /// Every code of the set.
            pub const ALL: &'static [$name] = &[$($name::$variant),*];
        }
        impl TryFrom<crate::code_sets::ReasonCode> for $name {
            type Error = crate::reasons::CodeOutsideSet;
            /// The flat code as a member of this set. A code that the set does not list is refused with its text.
            fn try_from(code: crate::code_sets::ReasonCode) -> Result<$name, crate::reasons::CodeOutsideSet> {
                match $name::ALL.iter().copied().find(|member| crate::code_sets::ReasonCode::from(*member) == code) {
                    Some(member) => Ok(member),
                    None => Err(crate::reasons::CodeOutsideSet { code, set: stringify!($name) }),
                }
            }
        }
        impl TryFrom<$catalog> for $name {
            type Error = crate::reasons::CodeOutsideSet;
            /// The code as a member of this set. A code that the set does not list is refused with its text.
            fn try_from(code: $catalog) -> Result<$name, crate::reasons::CodeOutsideSet> {
                match $name::ALL.iter().copied().find(|member| $catalog::from(*member) == code) {
                    Some(member) => Ok(member),
                    None => Err(crate::reasons::CodeOutsideSet {
                        code: crate::code_sets::ReasonCode::from(code),
                        set: stringify!($name),
                    }),
                }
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

/// The size of a type at which `clippy::result_large_err` names a `Result` that has it as its error, in bytes: the
/// default of the lint (`large-error-threshold`).
pub(crate) const LARGE_ERROR_BYTES: usize = 128;

/// Fails the build when an error type is so large that `clippy::result_large_err` names it in the crate of a user: a
/// reason holds a large part in a `Box`.
macro_rules! below_large_error {
    ($($name:ty),* $(,)?) => {$(
        const _: () = assert!(
            std::mem::size_of::<$name>() < crate::LARGE_ERROR_BYTES,
            "this error type is large: hold its large part in a Box"
        );
    )*};
}

/// A reason set: `Reason` (each method asks the reason inside), `Display` and `std::error::Error`.
macro_rules! reason_set {
    ($name:ident { $($variant:ident),* $(,)? }) => {
        below_large_error!($name);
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
            fn returned_outcome(&self) -> Option<crate::reasons::ReturnedOutcome> {
                match self { $(Self::$variant(reason) => reason.returned_outcome(),)* }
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

#[cfg(feature = "tokio-postgres")]
mod adapters;
#[cfg(feature = "sqlx")]
mod adapters_sqlx;
mod blocking_forms;
mod bodies;
mod caller_adapter;
mod caller_calls;
mod calls;
mod change_waits;
mod checks;
mod child;
mod child_boot;
mod child_nesting;
mod client;
mod client_shared;
mod code_sets;
mod commands;
mod compile;
mod config_data;
mod context;
mod context_answers;
mod definitions;
mod durable_calls;
mod error_codec;
mod events_map;
mod generated_defaults;
mod graph;
mod graph_build;
mod held_apply;
mod input_shape;
mod json_values;
mod link;
mod lost_parse;
mod mirror;
mod outcomes;
mod reads;
mod reasons;
mod recorded_calls;
mod refusal_map;
mod registry;
mod run_filters;
mod run_ops;
mod runs;
mod sql_values;
mod state_map;
mod step_connection;
mod surfaces;
mod testing;
mod wire;
#[cfg(test)]
extern crate self as perennial;
#[cfg(test)]
mod golden_vector_tests;
#[cfg(test)]
mod panic_strategy_tests;
#[cfg(test)]
mod random_value_tests;
#[cfg(test)]
mod recorded_answer_tests;
#[cfg(test)]
mod value_path_tests;
#[cfg(test)]
mod wait_edges_tests;
#[cfg(test)]
mod workflow_attribute_tests;

pub(crate) mod sealed {
    pub trait Sealed {}

    /// The match key rule that a [`MatchKey`](crate::MatchKey) stands for. The trait is unnameable outside the crate.
    pub trait MatchKeyRuleSource {
        const RULE: perennial_core::host::MatchKeyRule;
    }

    /// The time bound that a [`TimeBound`](crate::TimeBound) holds. The trait is unnameable outside the crate.
    pub trait BoundSource {
        fn to_bound(&self) -> crate::registry::Bound;
    }

    /// What a schedule fires, as plain data. The trait is unnameable outside the crate.
    pub trait ScheduleTargetSource {
        fn schedule_target(&self) -> crate::registry::ScheduleTargetData;
    }

    /// The run limit that a [`RunLimitScope`](crate::RunLimitScope) holds, as plain data. The trait is unnameable outside the crate.
    /// The registry id of a graph node: its builder and its step number. The trait is unnameable outside the crate.
    pub trait NodeRef {
        fn node_ref(&self) -> (u64, i32);
    }

    /// What a start call (a durable function call or a graph call) holds.
    pub struct StartParts<'a> {
        pub name: &'static str,
        pub version: u16,
        /// Whether the workflow is a graph or a durable function: the core records it with the runs of a held call.
        pub form: perennial_core::definitions::WorkflowForm,
        pub encoded_input: &'a crate::json_values::EncodedInput,
        pub options: &'a crate::registry::WorkflowCallOptions,
    }

    /// The parts of a start call. The trait is unnameable outside the crate.
    pub trait StartCallData {
        /// The ref type of the run that the call starts.
        type RunOf: crate::RunRef;
        fn start_parts(&self) -> StartParts<'_>;
        /// The ref of the run `id` of this call, with the readers of its types.
        fn run_of(&self, id: crate::WorkflowRunId) -> Self::RunOf;
    }

    /// What a child call (of a durable function or of a graph) holds.
    pub struct ChildParts<'a> {
        pub name: &'static str,
        pub version: u16,
        pub encoded_input: &'a crate::json_values::EncodedInput,
        pub deadline: Option<std::time::Duration>,
        pub priority: Option<u8>,
        /// The names that `among` gave.
        pub candidates: Option<&'a [&'static str]>,
        pub input: &'a dyn std::any::Any,
    }

    /// The parts of a child call. The trait is unnameable outside the crate.
    pub trait ChildCallData {
        /// The ref type of the run that the call makes.
        type RunOf: crate::RunRef;
        fn child_parts(&self) -> ChildParts<'_>;
        /// The ref of the run `id` of this call, with the readers of its types.
        fn run_of(&self, id: crate::WorkflowRunId) -> Self::RunOf;
    }

    pub trait LimitSource {
        fn to_data(&self) -> crate::registry::RunLimitData;
    }
}

/// The blocking forms: the blocking client, its caller transactions and the contexts of blocking bodies.
pub mod blocking {
    pub use crate::blocking_forms::*;
    pub use perennial_derive::blocking_wait_first as wait_first;
}

pub mod cli;

/// The exact sets of the calls: the reasons of each call ([`SendReason`](sets::SendReason)) and the codes of each reason
/// ([`SendDeploy`](sets::SendDeploy)). A program names one of them to type a value that it passes on, or to match its
/// reasons. The outcome and answer enums are in the root.
pub mod sets {
    pub use crate::code_sets::in_sets::*;
}

pub use client::*;
pub use code_sets::in_root::*;
pub use context::*;
pub use definitions::*;
pub use graph::*;
pub use outcomes::*;
pub use perennial_derive::{PerennialError, task, wait_first, workflow};
pub use reasons::*;
pub use run_filters::*;
pub use runs::*;
pub use sql_values::*;
pub use testing::*;

// The error types that hold a reason set and an error of the user, with no error of the user.
below_large_error!(
    StepError<NoError, sets::StepEndReason>,
    StepError<NoError, sets::NodeEndReason>,
    StepError<NoError, sets::DurableChildEndReason>,
    StepError<NoError, sets::GraphChildEndReason>,
    WaitError<NoError, sets::TaskRunEndReason>,
    WaitError<NoError, sets::DurableRunEndReason>,
    WaitError<NoError, sets::GraphRunEndReason>,
    AttemptStop<NoError>,
    DatabaseStepStop<NoError>,
    RunStop<NoError>,
);

mod panics;
mod producer_metrics;
mod trace_context;
mod web_access;

/// The panic payload of a programmer defect or a catastrophic failure. It is never returned. Examples: a second
/// `ctx.reply` to one signal, a call of the outer client inside a worker child process, a node value used outside a
/// node input, a corrupt stored byte, an unrecognized PostgreSQL SQLSTATE.
#[derive(Debug, Clone)]
pub struct PerennialDefect {
    /// The call, definition or component where the defect occurred.
    pub subject: String,
    /// What went wrong.
    pub cause: String,
}

impl std::fmt::Display for PerennialDefect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.subject, self.cause)
    }
}
