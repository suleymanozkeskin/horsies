//! The stop of the outcome writes at the worker stop.
//!
//! Order:
//! 1. Wait for the outcome writes in flight (one task per attempt end), up
//!    to the outcome write drain ([`OutcomeWriteDrain`]). The drain is the
//!    longest end-write bound of the worker plus `E`, so every end write
//!    settles within it by itself. Cancel the writes left: a cancelled
//!    write whose end was not settled is a defect of the drain bound
//!    ([`DrainEnd::UnsettledEndsCancelled`]); a cancelled write that holds no
//!    end (a phase 2, the release of a row held for its queue cap) leaves its
//!    record to its recovery.
//! 2. Then close the batcher ([`FINALIZE_BATCH_CLOSE_TIMEOUT`]). A write
//!    that the drain cancelled leaves its row in the batcher, and the
//!    flushers still write that row before the close returns.
//! 3. Log the rows that the close left: rows in a cancelled statement
//!    (commit unknown) and rows not sent (left RUNNING for stale recovery).

use std::num::NonZeroUsize;

use tokio::task::{JoinError, JoinSet};

use super::{CloseReport, FinalizeBatcher, SuccessBatchWrite, FINALIZE_BATCH_CLOSE_TIMEOUT};
use crate::worker::held_ends::HeldEnds;
use crate::worker::stop_bounds::OutcomeWriteDrain;

/// How the outcome write drain ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DrainEnd {
    /// Every outcome write ended within the drain.
    EveryWriteEnded,
    /// The drain ended with `writes` still running, none of them with an
    /// end that was not settled (a phase 2, the release of a row held for
    /// its queue cap). They were cancelled; phase-2 recovery and the claim
    /// lease recover what they left.
    SettledWritesCancelled { writes: NonZeroUsize },
    /// The drain ended with `ends` not settled among the `writes` still
    /// running: held, handed over and not read, or in their one send. A
    /// defect of the drain bound, logged as such. They were cancelled; stale
    /// recovery ends each row.
    UnsettledEndsCancelled {
        writes: NonZeroUsize,
        ends: NonZeroUsize,
    },
}

/// What the stop of the outcome writes did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OutcomeWritesStopped {
    pub(crate) drain: DrainEnd,
    /// What the close of the batcher saw.
    pub(crate) close: CloseReport,
}

/// Drain `writes` for at most `drain`, cancel the rest, then close
/// `batcher` and log the rows its close left. `ends` is the held ends of
/// the worker: at the end of the drain, the ends it counts are the ends
/// whose write did not settle.
///
/// Raises the panic of a write task that panicked (a defect). Writes
/// nothing itself.
pub(crate) async fn drain_then_close<T, W>(
    writes: &mut JoinSet<T>,
    drain: OutcomeWriteDrain,
    ends: &HeldEnds,
    batcher: &FinalizeBatcher<W>,
) -> OutcomeWritesStopped
where
    T: Send + 'static,
    W: SuccessBatchWrite,
{
    let deadline = tokio::time::Instant::now() + drain.get();
    loop {
        match tokio::time::timeout_at(deadline, writes.join_next()).await {
            Ok(None) | Err(_) => break,
            Ok(Some(joined)) => raise_panic_of(joined),
        }
    }
    let drain_end = drain_end_of(writes.len(), ends.ends_in_flight());
    if let Some(line) = cancelled_writes_line(drain_end, drain) {
        match drain_end {
            DrainEnd::EveryWriteEnded => {}
            DrainEnd::SettledWritesCancelled { .. } => tracing::warn!("{line}"),
            DrainEnd::UnsettledEndsCancelled { .. } => tracing::error!("{line}"),
        }
    }
    writes.abort_all();
    while let Some(joined) = writes.join_next().await {
        raise_panic_of(joined);
    }
    let close = batcher.close(FINALIZE_BATCH_CLOSE_TIMEOUT).await;
    if let Some(line) = rows_left_by_close(close) {
        tracing::warn!("{line}");
    }
    OutcomeWritesStopped {
        drain: drain_end,
        close,
    }
}

/// How a drain ended with `writes` still running and `ends` not settled.
/// Pure.
fn drain_end_of(writes: usize, ends: usize) -> DrainEnd {
    match (NonZeroUsize::new(writes), NonZeroUsize::new(ends)) {
        (None, _) => DrainEnd::EveryWriteEnded,
        (Some(writes), None) => DrainEnd::SettledWritesCancelled { writes },
        (Some(writes), Some(ends)) => DrainEnd::UnsettledEndsCancelled { writes, ends },
    }
}

/// The log line of the writes that the drain cancels, when it cancels any.
/// Pure.
pub(crate) fn cancelled_writes_line(end: DrainEnd, drain: OutcomeWriteDrain) -> Option<String> {
    let drain_s = drain.get().as_secs_f64();
    match end {
        DrainEnd::EveryWriteEnded => None,
        DrainEnd::SettledWritesCancelled { writes } => Some(format!(
            "the worker stop cancels {writes} outcome writes still running after the outcome \
             write drain of {drain_s:.0}s; none holds an end that was not settled (a phase 2, or \
             the release of a row held for its queue cap), so phase-2 recovery and the claim \
             lease recover what they left",
        )),
        DrainEnd::UnsettledEndsCancelled { writes, ends } => Some(format!(
            "defect: the worker stop cancels {writes} outcome writes still running after the \
             outcome write drain of {drain_s:.0}s, with {ends} ends whose write did not settle; \
             the drain is the longest end-write bound plus the cancel end, so no end write \
             should run past it. Stale RUNNING recovery ends each of these rows",
        )),
    }
}

/// The log line of the rows that the close left, when it left any. Pure.
pub fn rows_left_by_close(report: CloseReport) -> Option<String> {
    match report {
        CloseReport::FlushersDrained => None,
        CloseReport::FlushersCancelled {
            rows_in_flight,
            rows_unsent,
        } => Some(format!(
            "the worker stop cancelled the finalize batch writes after {:.0}s: {rows_in_flight} \
             rows in a cancelled statement (commit unknown), {rows_unsent} rows not sent. Stale \
             RUNNING recovery fails each row that did not commit.",
            FINALIZE_BATCH_CLOSE_TIMEOUT.as_secs_f64(),
        )),
    }
}

/// Raise the panic of a joined task; a cancel (the drain bound) is expected.
fn raise_panic_of<T>(joined: Result<T, JoinError>) {
    if let Err(error) = joined {
        if let Ok(payload) = error.try_into_panic() {
            std::panic::resume_unwind(payload);
        }
    }
}
