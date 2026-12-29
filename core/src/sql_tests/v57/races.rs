//! Two-session race tests of the 0.9.0 write paths on live PostgreSQL.
//!
//! Each test runs one production path in one session while a second session
//! holds the lock that the race is about, in a fixed order: the holder takes
//! its lock first, the test sees the production backend wait for it in
//! `pg_stat_activity` ([`harness::wait_until_blocked_by`]), and only then
//! does the holder commit or roll back. A path that must not wait for a held
//! lock runs under a bound ([`harness::finishes_without_waiting`]). The
//! assertions are the outcomes that the data design states for each order.
//!
//! The holder runs a production statement where one exists (for example the
//! run end function in its own transaction), or a production in-transaction
//! path whose commit the test delays; a bare row or advisory lock stands in
//! only for a lock that no single production statement takes alone.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod caller_command_order;
mod change_notices;
mod change_waits;
mod commands;
mod end_request;
mod end_window;
mod error_codes;
mod explore;
mod graph_start;
mod grow_pass;
mod harness;
mod held_keyed_calls;
mod inline_begin;
mod keyed_node_start;
mod late_calls;
mod late_sends;
mod late_starts;
mod limit_places;
mod limited_runs;
mod lock_order;
mod max_open;
mod older_demos;
mod output_writes;
mod permit_returns;
mod published_values;
mod purge_and_drop;
mod queue_pause;
mod range_close;
mod range_opening;
mod registration_route;
mod repeats;
mod run_locked_times;
mod schedule_pause;
mod schedule_rows;
mod schedule_tick;
mod send_order;
mod several_end_batches;
mod signal_identity;
mod signal_or_start;
mod step_ends;
mod support;
mod suspend;
mod task_stop;
mod task_support;
