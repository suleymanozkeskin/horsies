//! The bounds of the writes of a run in a worker's child, for the core
//! child host and for the child handle of the Python client (Python
//! `clients/python/horsies/core/worker/shared_lifecycle.py`, `thread_runner.py`,
//! `child_runner.py`):
//!
//! | Write | Bound | Python |
//! |---|---|---|
//! | one start attempt: the start, its miss path, the release after a failed start | [`START_ATTEMPT_BOUND`] | `RUNNING_ATTEMPT_TIMEOUT_S` |
//! | the finalizing marker | [`FINALIZING_MARKER_BOUND`] | `FINALIZING_MARKER_TIMEOUT_S` |
//!
//! Within the bound of its write, each checkout waits at most
//! [`CHILD_WRITE_CHECKOUT_WAIT`] and each statement runs at most
//! [`CHILD_STATEMENT_BOUND`]; neither runs past the bound
//! ([`WorkDeadline::start_attempt`], [`WorkDeadline::finalizing_marker`]:
//! one deadline per write, built before its first checkout). A statement
//! past its time gets a cancel request: the server ends the statement, so it
//! does not commit after the bound, or it committed before the request
//! reached the server. Such a statement ends within
//! [`CANCELLED_WRITE_END`]. When the cancel request fails and no reply
//! comes within the cancel grace, the connection is discarded and the
//! outcome is unknown (`OutcomeUnknown`), as after a lost reply. A write
//! whose bound passed before its statement sends nothing.

use std::time::Duration;

use crate::broker::error::BrokerError;
use crate::db::{
    BoundStatement, CheckoutClass, CorePool, NotSentCause, PooledConnection, Row, StatementFailure,
    WorkDeadline, CANCEL_GRACE, CANCEL_REQUEST_BOUND,
};

/// The longest wait of one checkout of a child write for a pooled
/// connection (Python `CHILD_POOL_CONNECTION_WAIT_S`,
/// `SHARED_POOL_CONNECTION_WAIT_S`).
pub const CHILD_WRITE_CHECKOUT_WAIT: Duration = Duration::from_secs(30);

/// The longest run of one statement of a child write before its cancel
/// request (Python `RUNNING_STATEMENTS_TIMEOUT_S`,
/// `REFUSAL_STATEMENTS_TIMEOUT_S`).
pub const CHILD_STATEMENT_BOUND: Duration = Duration::from_secs(10);

/// The bound of one start attempt: the wait for a connection and the
/// statements (Python `RUNNING_ATTEMPT_TIMEOUT_S`). The start, its miss
/// path and the release of the claim after a failed start share it.
pub const START_ATTEMPT_BOUND: Duration =
    CHILD_WRITE_CHECKOUT_WAIT.saturating_add(CHILD_STATEMENT_BOUND);

/// The bound of the finalizing marker: the wait for a connection and the
/// statement (Python `FINALIZING_MARKER_TIMEOUT_S`).
pub const FINALIZING_MARKER_BOUND: Duration = Duration::from_secs(10);

/// The longest end of a statement after its time: the cancel request and
/// the wait for the reply (Python `CANCELLED_WRITE_END_S`).
pub const CANCELLED_WRITE_END: Duration = CANCEL_REQUEST_BOUND.saturating_add(CANCEL_GRACE);

/// The longest time of one start attempt, with the end of a statement
/// cancelled at the bound.
pub const START_ATTEMPT_END: Duration = START_ATTEMPT_BOUND.saturating_add(CANCELLED_WRITE_END);

/// The longest time of the finalizing marker, with the end of a statement
/// cancelled at the bound.
pub const FINALIZING_MARKER_END: Duration =
    FINALIZING_MARKER_BOUND.saturating_add(CANCELLED_WRITE_END);

/// Start attempts of one run while its workflow was resumed between a
/// missed start and its stop (Python `_PRE_START_CONFIRM_ATTEMPTS`).
pub const PRE_START_CONFIRM_ATTEMPTS: u32 = 2;

/// The longest time of the writes of a refusal in a child: each start
/// attempt and the finalizing marker, each with the end of a statement
/// cancelled at its bound (Python `REFUSAL_WRITES_BOUND_S`). The refusal
/// backstop of the parent comes after it.
pub const CHILD_REFUSAL_WRITES_BOUND: Duration = START_ATTEMPT_END
    .saturating_mul(PRE_START_CONFIRM_ATTEMPTS)
    .saturating_add(FINALIZING_MARKER_END);

/// The longest time of the finalizing marker of a refusal in a version-1
/// Python shared thread child (the reference copy of the whole-run pairs),
/// which the child writes on its own pool: the wait for a pooled connection,
/// the statement, and the cancel request of a statement past its bound
/// (Python `CHILD_POOL_CONNECTION_WAIT_S`, `REFUSAL_STATEMENTS_TIMEOUT_S`,
/// `CANCEL_REQUEST_TIMEOUT_S` of that copy). A version-2 Python child writes
/// the marker through the core: [`FINALIZING_MARKER_END`].
pub const THREAD_CHILD_MARKER_END: Duration = CHILD_WRITE_CHECKOUT_WAIT
    .saturating_add(CHILD_STATEMENT_BOUND)
    .saturating_add(CANCEL_REQUEST_BOUND);

/// The longest time of the writes of a refusal in a version-1 Python shared
/// thread child: each start attempt, with the end of a statement cancelled
/// at its bound, and the finalizing marker of the child
/// ([`THREAD_CHILD_MARKER_END`]) (Python `THREAD_REFUSAL_WRITES_BOUND_S` of
/// the reference copy). A version-2 Python shared thread child has
/// [`CHILD_REFUSAL_WRITES_BOUND`].
pub const THREAD_CHILD_REFUSAL_WRITES_BOUND: Duration = START_ATTEMPT_END
    .saturating_mul(PRE_START_CONFIRM_ATTEMPTS)
    .saturating_add(THREAD_CHILD_MARKER_END);

/// The longest time of the writes of a refusal in a child of any kind: a
/// core child and a version-2 Python child ([`CHILD_REFUSAL_WRITES_BOUND`]),
/// a version-1 Python shared thread child
/// ([`THREAD_CHILD_REFUSAL_WRITES_BOUND`]). The refusal backstop of the
/// parent comes after it, so it never fires before a child's own refusal.
pub const LONGEST_REFUSAL_WRITES_BOUND: Duration = longer(
    CHILD_REFUSAL_WRITES_BOUND,
    THREAD_CHILD_REFUSAL_WRITES_BOUND,
);

/// The longer of two times, for a constant. Pure.
pub(crate) const fn longer(first: Duration, second: Duration) -> Duration {
    match first.as_nanos() >= second.as_nanos() {
        true => first,
        false => second,
    }
}

/// A connection of `pool` for `statement` of a child write whose deadline
/// is `deadline` ([`WorkDeadline::start_attempt`],
/// [`WorkDeadline::rest_of_start_attempt`], [`WorkDeadline::finalizing_marker`]),
/// checked out as reserved work. The checkout waits at most
/// [`CHILD_WRITE_CHECKOUT_WAIT`] and the time left of `deadline`; each
/// statement on it gets its cancel request after [`CHILD_STATEMENT_BOUND`] or
/// at `deadline`, whichever comes first.
///
/// Errors: [`BrokerError::Statement`] with nothing sent: the checkout
/// failed, or `deadline` passed before the checkout (a checkout `TimedOut`,
/// transient).
pub(crate) async fn connection_for(
    pool: &CorePool,
    statement: &'static str,
    deadline: WorkDeadline,
) -> Result<PooledConnection, BrokerError> {
    pool.checkout_before(CheckoutClass::Reserved, deadline)
        .await
        .map_err(|cause| {
            BrokerError::Statement(StatementFailure::NotSent {
                statement,
                cause: NotSentCause::Checkout(cause),
            })
        })
}

/// Run `statement` as a child write on `pool` within `deadline`
/// ([`connection_for`]) and read every row.
///
/// Errors: [`BrokerError::Statement`]: nothing sent (see
/// [`connection_for`]); refused, a cancel after the bound included
/// (nothing committed); or `OutcomeUnknown` (the statement may have
/// committed).
pub(crate) async fn query_within(
    pool: &CorePool,
    statement: &BoundStatement<'_>,
    deadline: WorkDeadline,
) -> Result<Vec<Row>, BrokerError> {
    let mut connection = connection_for(pool, statement.statement().name(), deadline).await?;
    Ok(connection.query(statement, deadline).await?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_bounds_keep_their_times() {
        assert_eq!(START_ATTEMPT_BOUND, Duration::from_secs(40));
        assert_eq!(CANCELLED_WRITE_END, Duration::from_secs(10));
        assert_eq!(START_ATTEMPT_END, Duration::from_secs(50));
        assert_eq!(FINALIZING_MARKER_END, Duration::from_secs(20));
        assert_eq!(CHILD_REFUSAL_WRITES_BOUND, Duration::from_secs(120));
        assert_eq!(THREAD_CHILD_MARKER_END, Duration::from_secs(45));
        assert_eq!(THREAD_CHILD_REFUSAL_WRITES_BOUND, Duration::from_secs(145));
        assert_eq!(LONGEST_REFUSAL_WRITES_BOUND, Duration::from_secs(145));
    }

    /// Python `test_shared_lifecycle.py::TestRefusalBound::test_the_derived_times_are_the_times_of_the_core`
    /// (the bound of the version-1 thread child of the reference copy) and
    /// `test_the_refusal_backstop_comes_after_the_writes_and_a_block_report`:
    /// the longest refusal bound is that of the child kind whose writes take
    /// longest, and no child kind's bound passes it.
    #[test]
    fn the_longest_refusal_bound_covers_every_child_kind() {
        for bound in [
            CHILD_REFUSAL_WRITES_BOUND,
            THREAD_CHILD_REFUSAL_WRITES_BOUND,
        ] {
            assert!(LONGEST_REFUSAL_WRITES_BOUND >= bound, "{bound:?}");
        }
        assert_eq!(
            longer(Duration::from_secs(2), Duration::from_secs(3)),
            Duration::from_secs(3)
        );
        assert_eq!(
            longer(Duration::from_secs(3), Duration::from_secs(2)),
            Duration::from_secs(3)
        );
    }
}
