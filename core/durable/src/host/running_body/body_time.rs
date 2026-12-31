//! The time limit of a body, without the time in which the body could not go on
//! because it waited for its host.
//!
//! The core hands a body to its host (an event loop of Python or JavaScript), and
//! the host begins it when its turn comes. Other bodies hold the loop meanwhile.
//! The timeout is the limit of the body, so this wait does not count: a body that
//! has not begun cannot time out.
//!
//! - The host marks a wait with [`RunCancelSignal::waits_for_its_host`]; the drop
//!   of the [`HostWait`] ends it.
//! - [`BodyTimeLimit`] reads the waits only when the timeout is due. A body that
//!   ends in time costs no timer and no report for its wait.
//! - The worker has a clock of the run too. So each time the limit moves, and
//!   again while the body still waits, [`BodyTimeLimit::next`] gives the time that
//!   is left, for the word to the worker.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::num::NonZeroU32;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use tokio::time::Instant;

use super::run_work::RunCancelSignal;

/// The shortest time between two looks at a body that waits for its host, and so
/// between two reports of it. Engine tuning: the worker gives each report its margin
/// (`SHARED_BACKSTOP_MARGIN`), which is longer. The end of a wait wakes nobody, so a
/// limit with less than this time left can pass this much late. A body that had not
/// begun has its whole timeout left, and the shortest timeout of a task is as long, so
/// its limit passes on time.
pub const HOST_WAIT_REPORT_INTERVAL: Duration = Duration::from_secs(1);

/// The waits of one run for its host.
#[derive(Debug, Default)]
pub(super) struct HostWaits {
    waits: Mutex<Waits>,
}

#[derive(Debug, Default)]
struct Waits {
    open: OpenWaits,
    /// The time of the waits that ended.
    ended: Duration,
}

/// The waits that did not end. Two of them at the same time count once.
#[derive(Debug, Default, Clone, Copy)]
enum OpenWaits {
    #[default]
    NoWait,
    Since {
        at: Instant,
        count: NonZeroU32,
    },
}

impl Waits {
    fn end(&mut self, now: Instant) {
        let OpenWaits::Since { at, count } = self.open else {
            unreachable!("a wait ends once, and it began before")
        };
        self.open = match NonZeroU32::new(count.get() - 1) {
            Some(count) => OpenWaits::Since { at, count },
            None => {
                self.ended += now.saturating_duration_since(at);
                OpenWaits::NoWait
            }
        };
    }
}

/// What a run has waited.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Waited {
    time: Duration,
    /// Whether it waits now.
    waits: bool,
}

impl HostWaits {
    fn begin(&self, now: Instant) {
        let mut waits = self.waits.lock().unwrap_or_else(PoisonError::into_inner);
        waits.open = match waits.open {
            OpenWaits::NoWait => OpenWaits::Since {
                at: now,
                count: NonZeroU32::MIN,
            },
            OpenWaits::Since { at, count } => OpenWaits::Since {
                at,
                count: count.saturating_add(1),
            },
        };
    }

    fn end(&self, now: Instant) {
        self.waits
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .end(now);
    }

    /// The time of all waits so far.
    pub(super) fn so_far(&self) -> Duration {
        self.until_now().1.time
    }

    /// The time now, and the waits until then. The clock is read under the lock: a wait
    /// that ended before this read never counts longer than until the time that it gives.
    fn until_now(&self) -> (Instant, Waited) {
        let waits = self.waits.lock().unwrap_or_else(PoisonError::into_inner);
        let now = Instant::now();
        let waited = match waits.open {
            OpenWaits::NoWait => Waited {
                time: waits.ended,
                waits: false,
            },
            OpenWaits::Since { at, count: _ } => Waited {
                time: waits.ended + now.saturating_duration_since(at),
                waits: true,
            },
        };
        (now, waited)
    }
}

/// A run waits for its host while this lives.
#[derive(Debug)]
pub struct HostWait {
    signal: RunCancelSignal,
}

impl HostWait {
    pub(super) fn begin(signal: RunCancelSignal) -> Self {
        signal.host_waits().begin(Instant::now());
        Self { signal }
    }
}

impl Drop for HostWait {
    fn drop(&mut self) {
        self.signal.host_waits().end(Instant::now());
        // Wakes nobody. A wait can end on a thread of the runtime that polls the body
        // next, and a task that is woken there runs on that thread only. A body that
        // then holds the thread would hold the limit of itself too.
    }
}

/// The waits of the body of one attempt of a database step for its host. The step
/// runs in the scope of its wake-up, and its timeout is its own: so the record of
/// the wake-up and the ones of other steps do not count for it.
#[derive(Debug, Clone)]
pub(crate) struct StepBodyTime {
    record: RunCancelSignal,
}

impl StepBodyTime {
    pub(crate) fn new() -> Self {
        Self {
            record: RunCancelSignal::new(),
        }
    }

    pub(crate) fn waits_for_its_host(&self) -> HostWait {
        self.record.waits_for_its_host()
    }

    /// The time that the body waited so far.
    pub(crate) fn waited(&self) -> Duration {
        self.record.host_waits().so_far()
    }

    /// Completes when the body, which the core hands over at `begun_at`, had its
    /// whole `timeout`.
    pub(crate) async fn passes(self, timeout: Duration, begun_at: Instant) {
        let mut limit = BodyTimeLimit::new(self.record, timeout, begun_at);
        loop {
            match limit.next().await {
                LimitStep::Passed => return,
                // The watchdog of the step is the only clock of it.
                LimitStep::Moves { left: _ } => {}
            }
        }
    }
}

/// What the time limit of a body gives next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LimitStep {
    /// The body had its whole timeout.
    Passed,
    /// The timeout was due, and the body had waited for its host: it still has
    /// `left`. The limit passes no earlier than this long after now.
    Moves { left: Duration },
}

/// The time limit of one body.
#[derive(Debug)]
pub struct BodyTimeLimit {
    signal: RunCancelSignal,
    timeout: Duration,
    begun_at: Instant,
    /// The waits before `begun_at`: they do not count again.
    waited_before: Duration,
    seat: SeatStart,
    /// When the limit is due, as the last step said.
    look_at: Instant,
}

/// How the start of the seat of the host stands that the body waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SeatStart {
    /// No word about a seat came: the body waits for none.
    NoWord,
    Starting,
    Ready,
}

impl BodyTimeLimit {
    /// The limit `timeout` of the body of `signal`, which began at `begun_at`.
    pub fn new(signal: RunCancelSignal, timeout: Duration, begun_at: Instant) -> Self {
        Self {
            signal,
            timeout,
            begun_at,
            waited_before: Duration::ZERO,
            seat: SeatStart::NoWord,
            look_at: begun_at + timeout,
        }
    }

    /// Waits for the next step of the limit. For a body that waits for the start
    /// of a seat of the host, the time counts from the word that the seat is ready;
    /// while the seat starts, the limit does not pass. Cancel safe.
    pub async fn next(&mut self) -> LimitStep {
        let signal = self.signal.clone();
        loop {
            let woken = signal.woken().notified();
            tokio::pin!(woken);
            // Registered before the read, so a word between the read and the
            // wait still wakes it.
            woken.as_mut().enable();
            let (now, waited) = signal.host_waits().until_now();
            let seat = signal.seat_start();
            if seat != self.seat {
                self.seat = seat;
                self.begun_at = now;
                self.waited_before = waited.time;
                self.look_at = now + self.timeout;
            }
            if seat == SeatStart::Starting {
                woken.await;
                continue;
            }
            let not_counted = waited.time.saturating_sub(self.waited_before);
            let passes_at = self.begun_at + self.timeout + not_counted;
            let left = passes_at.saturating_duration_since(now);
            if now >= self.look_at {
                if waited.waits {
                    self.look_at = now + left.max(HOST_WAIT_REPORT_INTERVAL);
                    return LimitStep::Moves { left };
                }
                if left.is_zero() {
                    return LimitStep::Passed;
                }
                self.look_at = passes_at;
                return LimitStep::Moves { left };
            }
            if !waited.waits {
                self.look_at = self.look_at.min(passes_at);
            }
            tokio::select! {
                biased;
                () = tokio::time::sleep_until(self.look_at) => {}
                () = &mut woken => {}
            }
        }
    }
}

#[cfg(test)]
mod tests;
