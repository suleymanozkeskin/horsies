//! The bound of an idle transaction (`idle_in_transaction_session_timeout`): the
//! SQL that sets it, for a session, for a transaction, and for the body of a
//! database step.
//!
//! One rule holds for each of them: the shorter of the bound of Perennial and the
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

use crate::core::length::{duration_millis_rounded_up, postgres_millis_setting};

/// The bound of an idle transaction that the server, the database, the role or the
/// URL gives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ServerIdleLimit {
    /// `0`: the server ends no idle transaction.
    NoLimit,
    After(Duration),
}

impl ServerIdleLimit {
    /// The limit of a setting of `millis` milliseconds. Pure.
    pub(crate) fn of_millis(millis: i64) -> Self {
        match u64::try_from(millis) {
            Ok(0) | Err(_) => Self::NoLimit,
            Ok(millis) => Self::After(Duration::from_millis(millis)),
        }
    }
}

/// What the `BEGIN` of a connection does for the bound of its transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IdleBoundAtBegin {
    /// Nothing: the session has the bound from its setup.
    HeldBySession,
    /// The connection goes through PgBouncer in transaction mode, so it has no
    /// session of its own and each `BEGIN` sets the bound. The value of the server is
    /// read once, when the connection opens: it is a setting of the server, the
    /// database or the role, so each server session of the pooler has it. A value that
    /// an operator changes later holds from the next connection on.
    SetForEachTransaction(ServerIdleLimit),
}

impl IdleBoundAtBegin {
    /// Whether `BEGIN` needs a `SET LOCAL idle_in_transaction_session_timeout`
    /// statement after it for `bound`. Pure.
    pub(crate) const fn needs_statement_after_begin(self, bound: Duration) -> bool {
        match self {
            Self::HeldBySession => false,
            Self::SetForEachTransaction(ServerIdleLimit::After(limit)) => {
                // `Duration` comparison in const fn via nanos/secs.
                bound.as_secs() < limit.as_secs()
                    || (bound.as_secs() == limit.as_secs()
                        && bound.subsec_nanos() < limit.subsec_nanos())
            }
            Self::SetForEachTransaction(ServerIdleLimit::NoLimit) => true,
        }
    }

    /// Appends the `SET LOCAL idle_in_transaction_session_timeout` statement
    /// directly into `out` without intermediate allocations. Caller must have
    /// checked [`Self::needs_statement_after_begin`]. Pure.
    pub(crate) fn push_statement_after_begin(bound: Duration, out: &mut String) {
        let millis = duration_millis_rounded_up(bound);
        let mut num = itoa::Buffer::new();
        out.push_str("SET LOCAL idle_in_transaction_session_timeout = '");
        out.push_str(num.format(millis));
        out.push_str("ms'");
    }
}

/// The read of [`ServerIdleLimit`] in milliseconds, for a connection that keeps no
/// session.
pub(crate) const READ_SERVER_IDLE_LIMIT_SQL: &str = "SELECT (extract(epoch FROM \
     current_setting('idle_in_transaction_session_timeout')::interval) * 1000)::bigint AS millis";

/// The statement that sets the bound of a session to `bound` when its present value is
/// no limit or a longer one. Pure.
pub(crate) fn session_idle_bound_sql(bound: Duration) -> String {
    let bound = postgres_millis_setting(bound);
    format!(
        "SELECT set_config('idle_in_transaction_session_timeout', '{bound}', false) \
         WHERE current_setting('idle_in_transaction_session_timeout')::interval \
               NOT BETWEEN interval '1 ms' AND interval '{bound}'"
    )
}

/// The statement that sets, up to the end of the open transaction, `limit_ms` for
/// each statement and each wait for a lock, and `bound` for an idle transaction. The
/// session or the `BEGIN` has a bound for the statements of Perennial already, so the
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
