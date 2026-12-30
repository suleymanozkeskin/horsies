//! The owed notices in tests: a write owes its notices in
//! `perennial_notice_outbox`, and a drain sends them after the commit. A test
//! that listens for the notices of a write drains on its own database
//! before it reads them, and before it listens, so that it reads only the
//! notices of the writes after its LISTEN. A send of one item by its
//! statement, and a start of one workflow run by its statement, on a pool that
//! keeps its sessions owe none: a second statement rings the doorbell, and a
//! listener hears it with no drain.

use std::time::Duration;

use crate::broker::owed_notices::{NoticePump, DRAIN_ROW_LIMIT};
use crate::test_support::sql::{self, TestPool};

/// One drain of the owed notices: `$1` the most rows to take.
const DRAIN_SQL: &str =
    "SELECT notices_sent, gap_rows_taken FROM perennial.perennial_send_owed_notices($1)";

/// The owed rows that committed and that no committed drain took.
const OWED_ROWS_SQL: &str = "SELECT count(*) FROM perennial.perennial_notice_outbox";

/// The longest [`send_every_owed_notice`] drains: drains times interval.
const OUTBOX_EMPTY_DRAINS: u32 = 500;
const OUTBOX_EMPTY_INTERVAL: Duration = Duration::from_millis(10);

/// The longest [`pump_until_idle`] waits: polls times interval.
const PUMP_IDLE_POLLS: u32 = 1_000;
const PUMP_IDLE_INTERVAL: Duration = Duration::from_millis(10);

/// Drains the owed notices on `pool`, in autocommit, until the outbox holds
/// no committed row. When it returns, each notice that a committed write
/// owed has gone out: by a drain of this call, or by a drain of another
/// session (a broker's pump) that committed first. A notice goes out at the
/// commit of its drain, so a listener reads it before any notification that
/// commits after this call.
///
/// # Panics
///
/// When a drain or the count fails, or when rows are still owed after
/// [`OUTBOX_EMPTY_DRAINS`] drains: the test cannot go on.
pub(crate) async fn send_every_owed_notice(pool: &TestPool) {
    for _ in 0..OUTBOX_EMPTY_DRAINS {
        let _taken: (i32, i32) = sql::query_as(DRAIN_SQL)
            .bind(DRAIN_ROW_LIMIT)
            .fetch_one(pool)
            .await
            .expect("drain the owed notices");
        let owed: i64 = sql::query_scalar(OWED_ROWS_SQL)
            .fetch_one(pool)
            .await
            .expect("count the owed rows");
        match owed {
            0 => return,
            _ => tokio::time::sleep(OUTBOX_EMPTY_INTERVAL).await,
        }
    }
    panic!("rows are still owed after {OUTBOX_EMPTY_DRAINS} drains");
}

/// Waits until `pump` runs no drain and watches nothing.
///
/// # Panics
///
/// When it is still busy after [`PUMP_IDLE_POLLS`] polls.
pub(crate) async fn pump_until_idle(pump: &NoticePump) {
    for _ in 0..PUMP_IDLE_POLLS {
        if !pump.is_busy() {
            return;
        }
        tokio::time::sleep(PUMP_IDLE_INTERVAL).await;
    }
    panic!("the pump is still busy: {:?}", pump.counts());
}

// Deferred to task-path phase: `settled_drains`.

/// The round trips of the calls of a span on a broker whose core pools
/// connect through a counting proxy: `round_trips`, what the proxy counted
/// in the span, less one per drain of the broker's pump in the span
/// (`drains`). The end of each write pokes the pump, and each drain is one
/// statement (`perennial_send_owed_notices`) that the pump sends on the main
/// pool after the write ended: off the path of the write. The span starts
/// and ends with the pump settled ([`settled_drains`]), and the calls
/// return their connection before the pump takes it, so each drain runs on
/// a connection that has its statement prepared.
///
/// # Panics
///
/// When `drains` is more than `round_trips`: the proxy did not count a
/// drain of the pump, so the span is not what the count assumes.
pub(crate) fn round_trips_less_drains(round_trips: u32, drains: u64) -> u32 {
    let drains = u32::try_from(drains).expect("the drains of one span fit a u32");
    round_trips
        .checked_sub(drains)
        .expect("the proxy counts each drain of the pump")
}
