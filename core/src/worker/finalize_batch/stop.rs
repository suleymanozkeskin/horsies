//! Graceful stop sequence for outcome writes and [`FinalizeBatcher`].
//!
//! Order:
//! 1. Drain in-flight outcome write tasks up to `drain` ([`OutcomeWriteDrain`]).
//! 2. Abort any remaining write tasks and report whether unsettled ends remained.
//! 3. Close the [`FinalizeBatcher`] within [`FINALIZE_BATCH_CLOSE_TIMEOUT`] so
//!    any queued items still flush cleanly before shutdown.

use std::num::NonZeroUsize;

use tokio::task::{JoinError, JoinSet};

use super::{CloseReport, EndBatchWriter, FinalizeBatcher, FINALIZE_BATCH_CLOSE_TIMEOUT};
use crate::worker::stop_bounds::OutcomeWriteDrain;

/// How the outcome write drain ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DrainEnd {
    /// Every outcome write ended within the drain window.
    EveryWriteEnded,
    /// The drain ended with non-end writes cancelled (zero unsettled attempt ends).
    SettledWritesCancelled { writes: NonZeroUsize },
    /// The drain ended with unsettled attempt ends cancelled (left for recovery).
    UnsettledEndsCancelled {
        writes: NonZeroUsize,
        ends: NonZeroUsize,
    },
}

/// Summary of stopping outcome writes and closing the finalize batcher.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OutcomeWritesStopped {
    pub(crate) drain: DrainEnd,
    pub(crate) close: CloseReport,
}

/// Drains `writes` for at most `drain`, cancels any remaining tasks, and then
/// closes `batcher` within [`FINALIZE_BATCH_CLOSE_TIMEOUT`].
pub(crate) async fn drain_then_close<T, W, F>(
    writes: &mut JoinSet<T>,
    drain: OutcomeWriteDrain,
    unsettled_ends: F,
    batcher: &FinalizeBatcher<W>,
) -> OutcomeWritesStopped
where
    T: Send + 'static,
    W: EndBatchWriter,
    F: Fn() -> usize,
{
    let deadline = tokio::time::Instant::now() + drain.get();
    loop {
        match tokio::time::timeout_at(deadline, writes.join_next()).await {
            Ok(None) | Err(_) => break,
            Ok(Some(joined)) => raise_panic_of(joined),
        }
    }
    let drain_end = drain_end_of(writes.len(), unsettled_ends());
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

fn drain_end_of(writes: usize, ends: usize) -> DrainEnd {
    match (NonZeroUsize::new(writes), NonZeroUsize::new(ends)) {
        (None, _) => DrainEnd::EveryWriteEnded,
        (Some(writes), None) => DrainEnd::SettledWritesCancelled { writes },
        (Some(writes), Some(ends)) => DrainEnd::UnsettledEndsCancelled { writes, ends },
    }
}

pub(crate) fn cancelled_writes_line(end: DrainEnd, drain: OutcomeWriteDrain) -> Option<String> {
    let drain_s = drain.get().as_secs_f64();
    match end {
        DrainEnd::EveryWriteEnded => None,
        DrainEnd::SettledWritesCancelled { writes } => Some(format!(
            "worker stop cancelled {writes} background writes after {drain_s:.0}s drain; \
             zero unsettled attempt ends remained"
        )),
        DrainEnd::UnsettledEndsCancelled { writes, ends } => Some(format!(
            "worker stop cancelled {writes} writes after {drain_s:.0}s drain with {ends} \
             unsettled attempt ends; dead-worker recovery will finalize remaining rows"
        )),
    }
}

pub fn rows_left_by_close(report: CloseReport) -> Option<String> {
    match report {
        CloseReport::FlushersDrained => None,
        CloseReport::FlushersCancelled {
            rows_in_flight,
            rows_unsent,
        } => Some(format!(
            "worker stop cancelled finalize batch writes after {:.0}s: {rows_in_flight} \
             in-flight rows (commit unknown), {rows_unsent} unsent rows",
            FINALIZE_BATCH_CLOSE_TIMEOUT.as_secs_f64()
        )),
    }
}

fn raise_panic_of<T>(joined: Result<T, JoinError>) {
    if let Err(error) = joined {
        if let Ok(payload) = error.try_into_panic() {
            std::panic::resume_unwind(payload);
        }
    }
}
