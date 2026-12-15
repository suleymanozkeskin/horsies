//! horsies Rust client.
//!
//! The shape of the Rust client:
//! - A definition is a type that implements [`Task`], [`BlockingTask`], [`DatabaseStepTask`],
//!   [`BlockingDatabaseStepTask`], [`DurableFunction`], [`BlockingDurableFunction`] or [`Graph`]. Its declared errors are an enum with `#[derive(HorsiesError)]`.
//! - A call is a value (`SendEmail::call(input)`) with its options as builder methods (`.deadline(..)`, `.delay(..)`);
//!   a keyed call is its own method (`send_keyed(call, Once::new(key, keep))`). Its result is `Result<T, E>` with a
//!   closed enum `E`. A refusal enum lists only the refusals that its call can give, flat; a wait puts the run ends
//!   first and groups its read refusals in one `Refused(..)` variant (a run end is not a refusal).
//! - Every refusal struct states its retry condition as the constant `RETRY`; the [`Refusal`] trait gives `code()`,
//!   `retry()`, `subject()` and `detail()` on every refusal and on every all-refusal enum.
//! - The async client is [`Client`]. The blocking client is [`blocking::Client`]: the same calls and results without
//!   `.await`. A blocking body takes [`blocking::Attempt`] or [`blocking::WorkflowContext`].
//! - Units: `std::time::Duration`; instants `chrono::DateTime<chrono::Utc>`; time zones `chrono_tz::Tz`.
//! - A programmer defect is a panic whose payload is [`HorsiesDefect`]; it is never a refusal.

#![allow(unused_variables, dead_code)]
#![allow(
    clippy::result_large_err,
    clippy::type_complexity,
    clippy::needless_pass_by_value,
    reason = "the refusal enums and the signatures (calls, definitions and configs by value) of the frozen v9 surface are large and nested; the client does not change them"
)]

#[cfg(feature = "tokio-postgres")]
mod adapters;
#[cfg(feature = "sqlx")]
mod adapters_sqlx;
mod app;
pub mod blocking;
mod bodies;
mod calls;
mod calls_caller;
mod calls_commands;
mod calls_durable;
mod calls_ops;
mod calls_reads;
mod calls_schedules;
mod calls_workflow;
mod checks;
mod child;
mod compile;
mod config_data;
mod context;
mod convert;
mod definitions;
mod error_codec;
mod events_map;
mod graph_build;
mod link;
mod mirror;
mod refusal_map;
mod registry;
mod repair;
mod results;
mod runs;
mod step_connection;
mod testing;
mod wire;

pub use app::*;
pub use context::*;
pub use definitions::*;
pub use horsies_derive::HorsiesError;
pub use results::*;
pub use runs::*;
pub use step_connection::StepConnection;
pub use testing::*;
