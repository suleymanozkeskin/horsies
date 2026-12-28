//! Measures of the workflow write paths on live PostgreSQL: the work that the
//! core's own statements do per unit, for comparison with the reference SQL
//! of the data design.
//!
//! Every measure here is ignored. Each runs alone on a quiet server, through
//! `cargo test -- --ignored --exact --nocapture <name>`, and prints one
//! `MEASURE <json>` line per measured unit. A measure asserts that its run did
//! the work that it measures (every send recorded, every node built, every
//! row relayed), never a bound on a number. The WAL checks of
//! `recorded_call_wal` and `graph_build_rows` are not measures: each asserts
//! that a path writes no record of a kind, and they run in the regression
//! set.
//!
//! - The WAL of a window: the records of this database between two WAL
//!   positions, without full-page images (`wal_work.sql`, `pg_walinspect`):
//!   bytes, records, commit records and B-tree leaf entries.
//! - The SQL time of a window: `pg_stat_database.active_time` of this
//!   database, read when only the kept sessions are open, so each backend
//!   of the window reported its statistics at its exit. It is the time the
//!   server spent in statements, with no client time.
//! - The lock entries of a transaction: the lock census (`lock_census.sql`),
//!   a deferred constraint trigger that copies `pg_locks` of its own backend
//!   at the commit of each transaction that writes a noted table.
//! - The statements of a path: the `perennial.sql` events of
//!   `StatementLog::Info`, and the generic plan of each.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod census;
mod frontier;
mod graph_build;
mod graph_build_rows;
mod lock_entries;
mod outbox_relays;
mod recorded_call_wal;
mod support;
