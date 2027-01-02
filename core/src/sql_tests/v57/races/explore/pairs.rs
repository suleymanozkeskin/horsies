//! The pairs that the explorer walks, each with its setup and its checks,
//! and the walk plan that they share.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use tokio_postgres::Client;

use super::database::IdleTransactionTimeout;
use super::order::OrderBounds;
use super::walk::WalkBounds;
use super::walk_pair::{WalkEnd, WalkPlan};
use perennial_core_db::db::{RefusalCause, StatementFailure, CANCEL_GRACE, CANCEL_REQUEST_BOUND};
use perennial_core_db::db_test_support::own_process::OwnProcess;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::pools::core_pool_for_test_url;

mod claim_lease;
mod command_lock_order;
mod end_reap;
mod key_sweep;
mod late_call;
mod parent_cancel_cascade;
mod pending_step_end;
mod raise_in_batch;
mod release_reap;
mod start_of_a_list;

/// The walks run in a process of their own. A test of the telemetry installs a
/// span sink in its process, and with a sink a path reads more facts: its
/// statements change while a walk runs, and the walk ends at a divergence.
const OWN_PROCESS: OwnProcess =
    OwnProcess::of_module("sql_tests::v57::races::explore::pairs", "xw_");

#[test]
fn the_walks_run_in_a_process_of_their_own() {
    OWN_PROCESS.run_module();
}

/// The longest wait for a change while no session is at its gate and each
/// running session waits for a lock. It is above the server's
/// `deadlock_timeout` (checked by [`walk_plan`]), so the server breaks a
/// wait cycle within it, and above the idle-in-transaction timeout that a
/// freeze walk sets on its copies, so the server ends a frozen session
/// within it. Raising it only makes a stuck order take longer to report.
const BLOCKED_BOUND: Duration = Duration::from_secs(10);

/// The plan of a walk whose session paths use pools of
/// [`core_pool_for_test_url`] on the server of `url`. The step bound is the
/// caller work bound of such a pool (a statement of a path ends within its
/// deadline) plus the cancel request bound and the cancel grace of a
/// statement past its deadline: a step past it passed the core's own bound.
///
/// # Panics
///
/// When the server's `deadlock_timeout` (read on `server`) is not below
/// [`BLOCKED_BOUND`]: a wait cycle would read as a stuck order.
pub(super) async fn walk_plan(
    server: &Client,
    url: &str,
    bounds: WalkBounds,
    timeout: IdleTransactionTimeout,
    order_limit: u64,
    end: WalkEnd,
) -> WalkPlan {
    let deadlock_timeout_ms: i64 = server
        .query_one(
            "SELECT setting::int8 FROM pg_settings WHERE name = 'deadlock_timeout'",
            &[],
        )
        .await
        .expect("read the deadlock timeout of the server")
        .get(0);
    assert!(
        u128::try_from(deadlock_timeout_ms).is_ok_and(|ms| ms < BLOCKED_BOUND.as_millis()),
        "the server's deadlock_timeout of {deadlock_timeout_ms} ms is not below {BLOCKED_BOUND:?}"
    );
    if let IdleTransactionTimeout::SetOnCopy(idle) = timeout {
        assert!(
            idle < BLOCKED_BOUND,
            "an idle timeout of {idle:?} is not below {BLOCKED_BOUND:?}"
        );
    }
    let pool = core_pool_for_test_url(url);
    let step = pool.caller_work_bound() + CANCEL_REQUEST_BOUND + CANCEL_GRACE;
    pool.close();
    WalkPlan {
        bounds,
        timeout,
        order_bounds: OrderBounds {
            step,
            blocked: BLOCKED_BOUND,
        },
        order_limit,
        end,
    }
}

/// A failed statement as a check reports it: the statement and the SQLSTATE
/// of a server refusal, with no process id or transaction id of one order,
/// so equal failures of many orders read as one finding. Other errors keep
/// their text. Pure.
pub(super) fn error_summary(error: &BrokerError) -> String {
    if let BrokerError::Statement(StatementFailure::StatementRefused {
        statement,
        cause: RefusalCause::Server(server),
    }) = error
    {
        return format!(
            "`{statement}` refused with SQLSTATE {}",
            server.code().code()
        );
    }
    format!("{error}")
}

/// The name of the database in a test URL: the path after the host, before
/// the query. Pure.
///
/// # Panics
///
/// When the URL has no scheme or no database path: a test URL always has
/// both.
pub(super) fn database_of(url: &str) -> &str {
    let (_scheme, rest) = url.split_once("://").expect("the test URL has a scheme");
    let path = rest
        .split_once('/')
        .map(|(_authority, path)| path)
        .expect("the test URL names a database");
    path.split_once('?').map_or(path, |(name, _query)| name)
}
