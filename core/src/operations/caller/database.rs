//! The database that the caller's transaction runs on.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::outbox::AppOutbox;

/// Where the caller's connection points: a call in the caller's transaction
/// writes its rows into the Perennial database itself, or defers into the outbox
/// of a separate app database.
#[derive(Debug, Clone)]
pub enum CallerDatabase {
    /// The caller's transaction is on the Perennial database
    /// (`app.transaction(conn)`): an unkeyed call writes its rows inline, a
    /// keyed call is held in `perennial_caller_commands`.
    Engine,
    /// The caller's transaction is on the separate app database that `outbox`
    /// names (`app.transaction(conn, database=...)`): every call is deferred
    /// into the table of that outbox. The client builds the outbox from its
    /// configuration; the core reads no configuration here.
    App(AppOutbox),
}
