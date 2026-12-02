//! The flush of the held ends after the liveness lock is confirmed again
//! after a loss.
//!
//! - The confirmation wakes every held end that waits between two sends
//!   ([`LockRegains::note`]). Each end then waits a random time in
//!   `[0, min(J, left / 2)]` before its send ([`reconnect_jitter`]): `J` is
//!   [`RECONNECT_JITTER`] and `left` is the time left in its span at the
//!   wake. Half of `left` stays for the send itself. So the ends of one
//!   worker, and of the workers that the same outage stopped, do not send
//!   all at once.
//! - For [`RECONNECT_RAMP`] after the confirmation the finalize batcher runs
//!   its steady flushers only ([`SurgeFlushers::HeldInRamp`]): no surge
//!   flusher starts, and a surge flusher that runs takes no new batch. A
//!   statement that a surge flusher sent before the confirmation is not
//!   cut. After the ramp a surge flusher starts again by the flush rule of
//!   the batcher (at a submit that leaves a full batch waiting).
//! - The record of the last confirmation ([`LockRegains`]) is shared: the
//!   held ends write it; the finalize batcher reads it for the ramp, and the
//!   send loop of each held end reads it to start its waits between sends
//!   again after a confirmation.

use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use rand::RngExt;
use tokio::sync::futures::Notified;
use tokio::sync::Notify;
use tokio::time::Instant;

#[cfg(test)]
mod tests;

/// `J`: the longest random wait of a held end before its first send after a
/// confirmation of the liveness lock after a loss. Declared: it spreads the
/// arrivals of the held ends of every worker that one outage stopped (at
/// the connection pooler, at the database), and how wide that must be
/// depends on the deployment, not on how fast a worker detects a loss. It
/// is independent of the liveness probe interval, which may change for
/// faster detection without changing the burst after a reconnect.
pub(crate) const RECONNECT_JITTER: Duration = Duration::from_secs(5);

/// How long after a confirmation of the liveness lock after a loss the
/// finalize batcher runs its steady flushers only: [`RECONNECT_JITTER`],
/// the window in which the jittered sends of the held ends arrive.
pub(crate) const RECONNECT_RAMP: Duration = RECONNECT_JITTER;

/// The part of the jitter window that one wait takes: a value from 0 to 1.
/// Built only by [`JitterFraction::random`] (and a test constructor).
/// [`LockRegains::draw_jitter`] gives the fraction of each wait.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct JitterFraction(f64);

impl JitterFraction {
    /// A fraction drawn uniformly from 0 to 1, both included.
    pub(crate) fn random() -> JitterFraction {
        JitterFraction(rand::rng().random_range(0.0..=1.0))
    }

    /// The fraction `fraction`, for the tests of the jitter.
    ///
    /// Panics outside 0 to 1: a defect of the test.
    #[cfg(test)]
    pub(crate) fn of(fraction: f64) -> JitterFraction {
        assert!(
            (0.0..=1.0).contains(&fraction),
            "a jitter fraction is from 0 to 1, got {fraction}"
        );
        JitterFraction(fraction)
    }
}

/// The longest jitter of a held end with `span_left` of its span left at
/// the wake: `min(J, span_left / 2)`. Pure.
pub(crate) fn reconnect_jitter_bound(span_left: Duration) -> Duration {
    RECONNECT_JITTER.min(span_left / 2)
}

/// The jitter of a held end with `span_left` of its span left at the wake:
/// `fraction` of [`reconnect_jitter_bound`]. Pure.
pub(crate) fn reconnect_jitter(span_left: Duration, fraction: JitterFraction) -> Duration {
    reconnect_jitter_bound(span_left).mul_f64(fraction.0)
}

/// How the fraction of each reconnect jitter is drawn.
#[derive(Debug, Clone, Copy, PartialEq)]
enum JitterDraw {
    /// Uniform from 0 to 1, a new draw per wait.
    Uniform,
    /// The same fraction for every wait, for the tests that place a send.
    #[cfg(test)]
    Fixed(JitterFraction),
}

/// Whether the finalize batcher may run surge flushers at an instant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SurgeFlushers {
    /// No confirmation after a loss in the last [`RECONNECT_RAMP`]: the flush
    /// rule of the batcher decides.
    Allowed,
    /// Inside [`RECONNECT_RAMP`] after a confirmation after a loss: steady
    /// flushers only.
    HeldInRamp,
}

/// The last confirmation of the liveness lock after a loss. The record
/// changes only at a new confirmation ([`LockRegains::note`]), to a later
/// instant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LastRegain {
    /// The lock was not lost and confirmed again since the worker started.
    NotRegained,
    /// The lock was confirmed again after a loss at this instant.
    RegainedAt(Instant),
}

struct Shared {
    last: Mutex<LastRegain>,
    draw: JitterDraw,
    /// Notified at each confirmation after a loss.
    woken: Notify,
}

/// The confirmations of the liveness lock after a loss of one worker. Clones
/// share one record. The lock guards one value and is never held across an
/// await.
#[derive(Clone)]
pub(crate) struct LockRegains(Arc<Shared>);

impl fmt::Debug for LockRegains {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("LockRegains")
            .field(&self.last())
            .finish()
    }
}

impl LockRegains {
    /// A record with no confirmation after a loss, whose jitter fractions
    /// are drawn uniformly.
    pub(crate) fn new() -> LockRegains {
        LockRegains::with_draw(JitterDraw::Uniform)
    }

    /// A record whose every jitter takes `fraction` of its window, for the
    /// tests that place a woken send.
    #[cfg(test)]
    pub(crate) fn with_fixed_jitter(fraction: JitterFraction) -> LockRegains {
        LockRegains::with_draw(JitterDraw::Fixed(fraction))
    }

    fn with_draw(draw: JitterDraw) -> LockRegains {
        LockRegains(Arc::new(Shared {
            last: Mutex::new(LastRegain::NotRegained),
            draw,
            woken: Notify::new(),
        }))
    }

    /// The fraction of the next reconnect jitter.
    pub(crate) fn draw_jitter(&self) -> JitterFraction {
        match self.0.draw {
            JitterDraw::Uniform => JitterFraction::random(),
            #[cfg(test)]
            JitterDraw::Fixed(fraction) => fraction,
        }
    }

    /// The last confirmation after a loss, as recorded now.
    pub(crate) fn last(&self) -> LastRegain {
        // A poisoned lock means a panic while the value was held; the value
        // is still a valid instant, so it is used as it is.
        *self.0.last.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The liveness lock was confirmed again after a loss now: record the
    /// instant, then wake every waiter of [`LockRegains::regained`].
    pub(crate) fn note(&self) {
        *self.0.last.lock().unwrap_or_else(PoisonError::into_inner) =
            LastRegain::RegainedAt(Instant::now());
        self.0.woken.notify_waiters();
    }

    /// A future that completes at the next [`LockRegains::note`] after this
    /// call. It listens from the call, not from its first poll: a note
    /// between the call and the first poll completes it.
    pub(crate) fn regained(&self) -> Notified<'_> {
        self.0.woken.notified()
    }

    /// Whether surge flushers may run at `now`. Pure apart from the read of
    /// the record.
    pub(crate) fn surge_flushers_at(&self, now: Instant) -> SurgeFlushers {
        match self.last() {
            LastRegain::NotRegained => SurgeFlushers::Allowed,
            LastRegain::RegainedAt(at) => {
                match now.saturating_duration_since(at) < RECONNECT_RAMP {
                    true => SurgeFlushers::HeldInRamp,
                    false => SurgeFlushers::Allowed,
                }
            }
        }
    }
}
