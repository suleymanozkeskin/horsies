//! The wait before the next claim of a row that the release of an unstarted
//! attempt returned to the queue, and the wake of its queue when the wait
//! ends.
//!
//! - The wait ([`reclaim_delay`]): [`RECLAIM_FLOOR`] and a jitter
//!   of up to [`JITTER_FRACTION`] of it, at most
//!   [`UNSTARTED_RECLAIM_WINDOW`]. The released row gets
//!   `next_retry_at = now + wait`; the jitter spreads the rows that one
//!   database fault released in the same second.
//! - The wake ([`ReclaimWakes`]): at most one `pg_notify` of a queue per
//!   [`UNSTARTED_RECLAIM_WINDOW`], sent when every row of the queue released
//!   before it is due. N releases of one queue in one window give one wake,
//!   not N.

use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use rand::RngExt;
use tokio::time::Instant;
use uuid::Uuid;

use crate::broker::core_rows::StatementLog;
use crate::broker::listener::notify_task_queue;
use crate::broker::pools::OpenPools;
use crate::broker::PostgresBroker;
use crate::worker::executor::slots::dispatch::AttemptLog;
use crate::worker::retry::{JITTER_FRACTION, RECLAIM_FLOOR};

/// The longest wait before the next claim of a released unstarted row:
/// [`RECLAIM_FLOOR`] (the shortest wait) and the largest jitter, a quarter of it
/// ([`JITTER_FRACTION`]). Also the shortest time between two wakes of one
/// queue.
pub(crate) const UNSTARTED_RECLAIM_WINDOW: Duration = Duration::from_millis(1_250);

/// The most wakes that one chain of wakes of a queue sends (one per
/// [`UNSTARTED_RECLAIM_WINDOW`] at least, so about 75 minutes of releases
/// that never stop). At the bound the chain ends; the next release of the
/// queue starts a new one, and a row due after the last wake is found by
/// the poll of the worker.
const MAX_CHAINED_WAKES: u32 = 3_600;

/// The wait before the next claim of one released unstarted row:
/// [`RECLAIM_FLOOR`] and a jitter of up to [`JITTER_FRACTION`] of it, from
/// [`RECLAIM_FLOOR`] to [`UNSTARTED_RECLAIM_WINDOW`]. No attempt is charged
/// for such a release, so the policy's backoff never applies to it; a start
/// that keeps failing with a fault that may clear is claimed at most once
/// per [`RECLAIM_FLOOR`]. Reads the random source.
pub(crate) fn reclaim_delay() -> Duration {
    let jitter = rand::rng().random_range(0.0..=JITTER_FRACTION);
    RECLAIM_FLOOR.mul_f64(1.0 + jitter)
}

/// What one release does with the wake of its queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WakePlan {
    /// A wake of the queue is pending, and it covers the released row.
    Joined,
    /// No wake of the queue was pending: this release starts the chain of
    /// wakes, whose first wake is at `at`.
    First { at: Instant },
}

/// What the chain of wakes of a queue does after one wake.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AfterWake {
    /// Every released row of the queue was due at the wake: the chain ends.
    Done,
    /// A row released after the wake was planned is due later: the next
    /// wake is at `at`, at least [`UNSTARTED_RECLAIM_WINDOW`] after the last.
    Again { at: Instant },
}

/// The pending wakes of the queues of released unstarted rows: per queue
/// with a chain of wakes running, the time at which its last released row
/// is due. A queue has an entry only while its chain runs, so the map holds
/// at most the queues that the worker claims from.
#[derive(Debug, Clone, Default)]
pub(crate) struct ReclaimWakes {
    last_due: Arc<Mutex<HashMap<String, Instant>>>,
}

impl ReclaimWakes {
    /// Wake `queue_name` when the row of `task_id`, whose attempt `log`
    /// was released now with the wait `delay`, is due: the first release of
    /// a queue with no pending wake starts a chain of wakes, one `pg_notify`
    /// per wake in autocommit on the main core pool of `broker`, as open
    /// now, from a spawned task; a later release joins the chain. A failed
    /// wake is logged with the task and the attempt of the release that
    /// began the chain: the row is PENDING and the poll of the worker finds
    /// it.
    pub(crate) fn wake_when_due(
        &self,
        broker: &PostgresBroker,
        queue_name: &str,
        task_id: Uuid,
        log: AttemptLog,
        delay: Duration,
    ) {
        let now = Instant::now();
        let at = match self.note(queue_name, now + delay, now) {
            WakePlan::Joined => return,
            WakePlan::First { at } => at,
        };
        let open = match broker.core_pools_for_write() {
            Ok((open, _write)) => open,
            Err(error) => {
                self.forget(queue_name);
                tracing::warn!(
                    task_id = %task_id,
                    attempt = log.attempt.get(),
                    trace_id = log.trace_id.log_field(),
                    queue = %queue_name,
                    error = %error,
                    "the wake of queue {queue_name} after the release of an unstarted attempt is \
                     not scheduled: {error}; the poll of the worker finds the row",
                );
                return;
            }
        };
        let chain = WakeChain {
            wakes: self.clone(),
            open,
            statement_log: broker.statement_log(),
            queue_name: queue_name.to_owned(),
            task_id,
            log,
        };
        let _chain = tokio::spawn(chain.run(at));
    }

    /// Note a row of `queue_name` released at `now` and due at `due`.
    pub(crate) fn note(&self, queue_name: &str, due: Instant, now: Instant) -> WakePlan {
        let mut last_due = self.last_due.lock().unwrap_or_else(PoisonError::into_inner);
        match last_due.entry(queue_name.to_owned()) {
            Entry::Occupied(mut pending) => {
                let latest = (*pending.get()).max(due);
                let _earlier = pending.insert(latest);
                WakePlan::Joined
            }
            Entry::Vacant(free) => {
                let _inserted = free.insert(due);
                WakePlan::First {
                    at: (now + UNSTARTED_RECLAIM_WINDOW).max(due),
                }
            }
        }
    }

    /// After the wake of `queue_name` planned for `woke_at`: end the chain
    /// when every noted row was due by then, else plan the next wake at the
    /// later of the last due time and one window after this wake.
    pub(crate) fn after_wake(&self, queue_name: &str, woke_at: Instant) -> AfterWake {
        let mut last_due = self.last_due.lock().unwrap_or_else(PoisonError::into_inner);
        match last_due.get(queue_name).copied() {
            Some(latest) if latest > woke_at => AfterWake::Again {
                at: latest.max(woke_at + UNSTARTED_RECLAIM_WINDOW),
            },
            Some(_) | None => {
                let _ended = last_due.remove(queue_name);
                AfterWake::Done
            }
        }
    }

    /// Forget the chain of `queue_name`: the next release starts a new one.
    fn forget(&self, queue_name: &str) {
        let mut last_due = self.last_due.lock().unwrap_or_else(PoisonError::into_inner);
        let _ended = last_due.remove(queue_name);
    }
}

/// One chain of wakes of a queue, on the pools that were open when it
/// began.
struct WakeChain {
    wakes: ReclaimWakes,
    open: Arc<OpenPools>,
    statement_log: StatementLog,
    queue_name: String,
    /// The task whose release began the chain: the payload of each wake.
    task_id: Uuid,
    /// The attempt of `task_id` that the release returned to the queue,
    /// for the log record of a failed wake.
    log: AttemptLog,
}

impl WakeChain {
    /// Send the wakes of the chain from `first` on, at most
    /// [`MAX_CHAINED_WAKES`]. A close of the broker closes the pools, so a
    /// later wake fails and is logged.
    async fn run(self, first: Instant) {
        let mut at = first;
        for _ in 0..MAX_CHAINED_WAKES {
            tokio::time::sleep_until(at).await;
            self.wake().await;
            match self.wakes.after_wake(&self.queue_name, at) {
                AfterWake::Done => return,
                AfterWake::Again { at: next } => at = next,
            }
        }
        self.wakes.forget(&self.queue_name);
        tracing::warn!(
            queue = %self.queue_name,
            "the chain of wakes of queue {} after releases of unstarted attempts sent \
             {MAX_CHAINED_WAKES} wakes and ends; the next release starts a new one, and the poll \
             of the worker finds a row due before it",
            self.queue_name,
        );
    }

    /// One wake of the queue. A failure is logged.
    async fn wake(&self) {
        if let Err(error) = notify_task_queue(
            self.open.main(),
            self.statement_log,
            &self.queue_name,
            self.task_id,
        )
        .await
        {
            tracing::warn!(
                task_id = %self.task_id,
                attempt = self.log.attempt.get(),
                trace_id = self.log.trace_id.log_field(),
                queue = %self.queue_name,
                error = %error,
                "the wake of queue {} after the release of an unstarted attempt failed: {error}; \
                 the poll of the worker finds the row",
                self.queue_name,
            );
        }
    }
}

#[cfg(test)]
mod tests;
