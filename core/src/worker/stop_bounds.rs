//! The bounds of the worker stop: the outcome write drain, the lock release
//! bound and the worker stop bound, derived once from the profile and the
//! recovery config.
//!
//! The stop runs in this order (`Worker::serve`):
//! 1. The pools stop within the `drain_timeout` of the profile. Every end
//!    is read by then.
//! 2. The outcome write drain ([`OutcomeWriteDrain`]) waits for the end
//!    writes. Each end write stops by itself: a held end at the end of its
//!    span, an end that is not held after its one send, and the last send
//!    of either ends by its end plus `E`. The drain is the longest of these,
//!    so it cuts no end write. A write still running after it is cancelled;
//!    a cancelled write whose end was not settled is a defect of this bound.
//! 3. The finalize batcher closes within
//!    [`FINALIZE_BATCH_CLOSE_TIMEOUT`] (`E`).
//! 4. The steps up to the release of the liveness lock
//!    ([`STOP_STEPS_AFTER_BATCHER_CLOSE`]).
//! 5. The spawner thread reaps every child ([`SPAWNER_STOP_WAIT`]).
//!
//! The lock release bound covers steps 1 to 4: the worker writes it into its
//! liveness row at each take, and the drain wait of a release line advance
//! reads it there. The worker stop bound covers steps 1 to 5: a process
//! supervisor that gives the worker a shorter stop grace kills it with
//! held ends, which then go to stale recovery.

use std::time::Duration;

use crate::db::{SESSION_LOCK_STATEMENT_BOUND, WORST_END_AFTER_DEADLINE};
use crate::worker::end_write_span::HeldSpan;
use crate::worker::executor::handler_child::HandlerChildBounds;
use crate::worker::executor::supervisor::CHILD_KILL_WAIT;
use crate::worker::finalize_batch::FINALIZE_BATCH_CLOSE_TIMEOUT;
use crate::worker::liveness::WATCH_INTERVAL as LIVENESS_WATCH_INTERVAL;
use crate::worker::runner_beats::WATCH_INTERVAL as BEAT_WATCH_INTERVAL;
use crate::worker::worker::SPAWNER_STOP_WAIT;

#[cfg(test)]
mod tests;

/// The session statements of the stop after the batcher close and before
/// the liveness lock is free: the delete of the own liveness row at an
/// advance, then the release.
const STOP_SESSION_STATEMENTS: u32 = 2;

/// `K`: the steps of the stop after the batcher close until the liveness
/// lock is free, each at its own bound:
/// - the stop of the handler child: its stop flush, its stop exit and two
///   kill waits ([`HandlerChildBounds::stop_bound`]), 72 s;
/// - the join of the runner heartbeat watchdog, one watch interval;
/// - the join of the liveness watchdog, one watch interval;
/// - the session statements of [`STOP_SESSION_STATEMENTS`], each within
///   [`SESSION_LOCK_STATEMENT_BOUND`].
///
/// 72 s + 0.25 s + 0.25 s + 2 × 5 s = 82.5 s.
pub(crate) const STOP_STEPS_AFTER_BATCHER_CLOSE: Duration = HandlerChildBounds::WORKER
    .stop_bound(CHILD_KILL_WAIT)
    .saturating_add(BEAT_WATCH_INTERVAL)
    .saturating_add(LIVENESS_WATCH_INTERVAL)
    .saturating_add(SESSION_LOCK_STATEMENT_BOUND.saturating_mul(STOP_SESSION_STATEMENTS));

/// The end writes of one worker that the stop waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EndWriteBounds {
    /// `min(RB, F)`: the span of a held end, from its read.
    pub(crate) held_span: HeldSpan,
    /// `I`: the end-write deadline of a send with no span cut (the
    /// statement bound of the finalize batcher).
    pub(crate) statement_bound: Duration,
    /// `F` (`finalizing_stale_threshold_ms`): the span of the one send of an
    /// end that is not held. Its statement has the deadline `min(I, F)`;
    /// as a plain success it waits in the queue of the finalize batcher for
    /// a flusher, at most until `F` after its read.
    pub(crate) single_send_span: Duration,
}

/// How long the worker stop waits for the end writes after the pools
/// stopped: the longest end-write bound of the worker plus `E`. Built only
/// by [`OutcomeWriteDrain::of_end_writes`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OutcomeWriteDrain(Duration);

impl OutcomeWriteDrain {
    /// The drain of a worker whose end writes have `bounds`: the longest of
    /// the held span, `I` and the span of a single send, plus `E`
    /// ([`WORST_END_AFTER_DEADLINE`]). Pure.
    ///
    /// Every end was read when the pools stopped, so each end write ends
    /// within this time after the drain starts: its sends stop at the end
    /// of its span, and its last statement ends by its deadline, never past
    /// that end, plus `E`.
    pub(crate) fn of_end_writes(bounds: EndWriteBounds) -> OutcomeWriteDrain {
        let longest = bounds
            .held_span
            .get()
            .max(bounds.statement_bound)
            .max(bounds.single_send_span);
        OutcomeWriteDrain(longest.saturating_add(WORST_END_AFTER_DEADLINE))
    }

    /// A drain of `length`, for the tests of the stop.
    #[cfg(test)]
    pub(crate) const fn of_length(length: Duration) -> OutcomeWriteDrain {
        OutcomeWriteDrain(length)
    }

    /// The length of the drain.
    pub(crate) const fn get(self) -> Duration {
        self.0
    }
}

/// The lock release bound of a worker whose pools drain for
/// `drain_timeout` and whose outcome writes drain for `drain`: the longest
/// time from its stop until its liveness lock is free. The drain of the
/// running tasks, the outcome write drain, the batcher close
/// ([`FINALIZE_BATCH_CLOSE_TIMEOUT`]) and the steps after it
/// ([`STOP_STEPS_AFTER_BATCHER_CLOSE`]), in the order of the stop. Pure.
pub(crate) const fn lock_release_bound(
    drain_timeout: Duration,
    drain: OutcomeWriteDrain,
) -> Duration {
    drain_timeout
        .saturating_add(drain.get())
        .saturating_add(FINALIZE_BATCH_CLOSE_TIMEOUT)
        .saturating_add(STOP_STEPS_AFTER_BATCHER_CLOSE)
}

/// The worker stop bound of a worker whose lock release bound is
/// `lock_release_bound`: that bound, then the reap of every child by the
/// spawner thread ([`SPAWNER_STOP_WAIT`]). The stop grace of the process
/// supervisor must be at least this. Pure.
pub(crate) const fn worker_stop_bound(lock_release_bound: Duration) -> Duration {
    lock_release_bound.saturating_add(SPAWNER_STOP_WAIT)
}

/// The bounds of the stop of one worker. Built once at the start, by
/// [`StopBounds::of_worker`]; frozen after.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StopBounds {
    drain_timeout: Duration,
    outcome_write_drain: OutcomeWriteDrain,
    lock_release: Duration,
    worker_stop: Duration,
}

impl StopBounds {
    /// The bounds of a worker whose profile drains for `drain_timeout` and
    /// whose end writes have `end_writes`. Pure.
    pub(crate) fn of_worker(drain_timeout: Duration, end_writes: EndWriteBounds) -> StopBounds {
        let outcome_write_drain = OutcomeWriteDrain::of_end_writes(end_writes);
        let lock_release = lock_release_bound(drain_timeout, outcome_write_drain);
        StopBounds {
            drain_timeout,
            outcome_write_drain,
            lock_release,
            worker_stop: worker_stop_bound(lock_release),
        }
    }

    pub(crate) const fn outcome_write_drain(&self) -> OutcomeWriteDrain {
        self.outcome_write_drain
    }

    pub(crate) const fn lock_release(&self) -> Duration {
        self.lock_release
    }

    pub(crate) const fn worker_stop(&self) -> Duration {
        self.worker_stop
    }

    /// The boot log line of these bounds. Pure.
    pub(crate) fn boot_line(&self) -> String {
        format!(
            "the worker stop ends within {:.2}s (drain_timeout {:.0}s, outcome write drain \
             {:.0}s, finalize batcher close {:.0}s, liveness lock release by {:.2}s, children \
             reaped within {:.0}s more): give the process supervisor a stop grace of at least \
             {:.0}s, or a stop kills the worker with its held ends, which stale recovery then ends",
            self.worker_stop.as_secs_f64(),
            self.drain_timeout.as_secs_f64(),
            self.outcome_write_drain.get().as_secs_f64(),
            FINALIZE_BATCH_CLOSE_TIMEOUT.as_secs_f64(),
            self.lock_release.as_secs_f64(),
            SPAWNER_STOP_WAIT.as_secs_f64(),
            self.worker_stop.as_secs_f64().ceil(),
        )
    }
}
