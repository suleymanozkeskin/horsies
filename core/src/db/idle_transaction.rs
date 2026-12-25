//! The bound of an idle transaction (`idle_in_transaction_session_timeout`): the
//! SQL that sets it, for a session, for a transaction, and for the body of a
//! database step.
//!
//! One rule holds for each of them: the shorter of the bound of horsies and the
//! value that the server, the database, the role or the URL gives. A client that
//! stands still inside a transaction keeps its socket open, so without a bound the
//! server keeps the locks of the transaction until the process ends. An operator
//! who sets a shorter value keeps it. `0` is no limit.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use crate::core::length::postgres_millis_setting;

/// How long a set bound holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IdleBoundScope {
    /// Up to the end of the session.
    Session,
    /// Up to the end of the open transaction.
    Transaction,
}

/// The statement that sets the bound to `bound` for `scope` when the present value
/// is no limit or a longer one. Pure.
pub(crate) fn idle_bound_sql(bound: Duration, scope: IdleBoundScope) -> String {
    let bound = postgres_millis_setting(bound);
    let is_local = match scope {
        IdleBoundScope::Session => "false",
        IdleBoundScope::Transaction => "true",
    };
    format!(
        "SELECT set_config('idle_in_transaction_session_timeout', '{bound}', {is_local}) \
         WHERE current_setting('idle_in_transaction_session_timeout')::interval \
               NOT BETWEEN interval '1 ms' AND interval '{bound}'"
    )
}

/// The statement that sets, up to the end of the open transaction, `limit_ms` for
/// each statement and each wait for a lock, and `bound` for an idle transaction. The
/// session or the `BEGIN` has a bound for the statements of horsies already, so the
/// value of the server is read again from its default: `set_config` with no value
/// gives it. Pure.
pub(crate) fn body_limits_sql(limit_ms: u64, bound: Duration) -> String {
    let bound = postgres_millis_setting(bound);
    format!(
        "SELECT set_config('statement_timeout', '{limit_ms}ms', true), \
                set_config('lock_timeout', '{limit_ms}ms', true), \
                set_config('idle_in_transaction_session_timeout', \
                    CASE WHEN server.idle::interval BETWEEN interval '1 ms' AND interval '{bound}' \
                         THEN server.idle ELSE '{bound}' END, true) \
         FROM (SELECT set_config('idle_in_transaction_session_timeout', NULL, true) AS idle \
               OFFSET 0) AS server"
    )
}
