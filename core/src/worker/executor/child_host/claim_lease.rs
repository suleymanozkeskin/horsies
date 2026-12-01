//! The claim lease of a task child.
//!
//! - The control thread records each lease when it reads its frame: the
//!   lease of a run frame before it hands the run to the serve loop, and a
//!   `claim_lease` frame, which it does not hand on. The lease ends at the
//!   receipt plus its `remaining_ms`, on the monotonic clock.
//! - The serve loop counts the runs that the child holds ([`HeldRuns`]):
//!   from the moment it takes a run frame until the end of the run is
//!   queued (a shared seat), or until the run returned (an isolated run).
//! - The watch thread reads both every [`LEASE_WATCH_TICK`]. When the lease
//!   ended while the child holds a run, it logs the cause and ends the
//!   process through the child's [`ProcessExit`] with
//!   [`CLAIM_LEASE_ENDED_EXIT_CODE`]: every run of the child ends with it.
//!   A child with no run, a lease that is not enforced, and a child that has
//!   received no lease yet never exit here.
//! - The watch does not depend on the child's runtime or on its serve loop:
//!   a body that holds every runtime thread cannot keep it from acting.
//! - Across a host suspend the monotonic clock stops with the child: the
//!   child keeps the time its lease had at the suspend.

use std::io::Write;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use crate::process_exit::ProcessExit;
use crate::worker::executor::protocol::{ClaimLease, CLAIM_LEASE_ENDED_EXIT_CODE};

/// How often the watch thread reads the lease.
///
/// Time budget: the child exits at most one tick, plus the delivery of its
/// lease frame (the receipt follows the send), plus its own exit, after the
/// parent's fail-closed window ends. In the common case the reaper may act
/// about half of the stale threshold after that end. When the last beat
/// write was slow, the window ends only `FAIL_CLOSED_KILL_MARGIN` (500 ms,
/// `runner_beats`) before the reaper may act, so tick + delivery + exit must
/// stay under 500 ms; this tick takes 100 ms of it.
pub(super) const LEASE_WATCH_TICK: Duration = Duration::from_millis(100);
const LEASE_WATCH_THREAD_NAME: &str = "horsies-child-lease";

/// The lease that the child last received.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LeaseState {
    /// No run frame and no `claim_lease` frame came yet.
    NoneReceived,
    /// The parent enforces no lease (`fail_stale_running` off).
    NotEnforced,
    /// The lease ends at this time.
    EndsAt(Instant),
}

/// What the watch reads from the lease and the runs held. Pure value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LeaseVerdict {
    /// The child holds no run: the lease does not apply.
    NoRunHeld,
    /// The child holds a run and has received no lease: a run frame always
    /// brings one, so only the moment between a frame and its record reads
    /// so.
    NoLeaseYet,
    NotEnforced,
    /// The lease runs: it ends after `left`.
    Holds {
        left: Duration,
    },
    /// The lease ended `overdue` ago while the child holds `runs` runs.
    Ended {
        runs: usize,
        overdue: Duration,
    },
}

/// The verdict of `state` with `runs` runs held, at `now`. Pure.
pub(super) fn lease_verdict(state: LeaseState, runs: usize, now: Instant) -> LeaseVerdict {
    if runs == 0 {
        return LeaseVerdict::NoRunHeld;
    }
    match state {
        LeaseState::NoneReceived => LeaseVerdict::NoLeaseYet,
        LeaseState::NotEnforced => LeaseVerdict::NotEnforced,
        LeaseState::EndsAt(end) => match now.checked_duration_since(end) {
            Some(overdue) => LeaseVerdict::Ended { runs, overdue },
            None => LeaseVerdict::Holds {
                left: end.saturating_duration_since(now),
            },
        },
    }
}

/// The lease of a task child, shared by the control thread that records it
/// and the watch thread that reads it.
#[derive(Clone)]
pub(super) struct ClaimLeaseClock(Arc<Mutex<LeaseState>>);

impl ClaimLeaseClock {
    pub(super) fn new() -> Self {
        Self(Arc::new(Mutex::new(LeaseState::NoneReceived)))
    }

    /// Record `lease`, received at `received_at`. A later lease replaces an
    /// earlier one, also a shorter one: the parent sends its newest window.
    pub(super) fn receive(&self, lease: ClaimLease, received_at: Instant) {
        let state = match lease.remaining() {
            Some(remaining) => LeaseState::EndsAt(received_at + remaining),
            None => LeaseState::NotEnforced,
        };
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = state;
    }

    pub(super) fn read(&self) -> LeaseState {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The runs that a task child holds now. The shared serve loops count
/// their seats in it; an isolated run holds one with [`HeldRuns::hold_one`].
#[derive(Clone, Default)]
pub(super) struct HeldRuns(Arc<AtomicUsize>);

impl HeldRuns {
    /// The counter itself, for a shared serve loop that takes and frees its
    /// seats in it.
    pub(super) fn counter(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.0)
    }

    pub(super) fn count(&self) -> usize {
        self.0.load(Ordering::Acquire)
    }

    /// Count one run held until the returned guard drops.
    pub(super) fn hold_one(&self) -> HeldRun {
        let _held_before = self.0.fetch_add(1, Ordering::AcqRel);
        HeldRun(Arc::clone(&self.0))
    }
}

/// One run counted in [`HeldRuns`]; dropping it frees the count.
pub(super) struct HeldRun(Arc<AtomicUsize>);

impl Drop for HeldRun {
    fn drop(&mut self) {
        let _held_before = self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Where the watch writes the cause of its exit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LeaseEndLog {
    /// A `tracing` event: the core child host, whose log setup the process
    /// installed.
    Tracing,
    /// One line on the standard error: a host whose log needs a runtime
    /// that a body can hold (the GIL of the Python child).
    StandardError,
}

/// Start the watch thread of `clock` and `held`: it ends the process
/// through `exit` with [`CLAIM_LEASE_ENDED_EXIT_CODE`] when the lease ended
/// while a run is held, after it wrote the cause per `log`. The thread runs
/// until the process ends.
///
/// Errors: the OS refused the thread.
pub(super) fn start_lease_watch(
    clock: ClaimLeaseClock,
    held: HeldRuns,
    exit: ProcessExit,
    log: LeaseEndLog,
) -> std::io::Result<()> {
    let _watch = thread::Builder::new()
        .name(LEASE_WATCH_THREAD_NAME.to_owned())
        .spawn(move || watch_lease(&clock, &held, &exit, log))?;
    Ok(())
}

/// The body of the watch thread: read the lease every tick; end the process
/// once it ended while a run is held. Returns only through that exit.
fn watch_lease(clock: &ClaimLeaseClock, held: &HeldRuns, exit: &ProcessExit, log: LeaseEndLog) {
    loop {
        thread::sleep(LEASE_WATCH_TICK);
        match lease_verdict(clock.read(), held.count(), Instant::now()) {
            LeaseVerdict::NoRunHeld
            | LeaseVerdict::NoLeaseYet
            | LeaseVerdict::NotEnforced
            | LeaseVerdict::Holds { .. } => {}
            LeaseVerdict::Ended { runs, overdue } => {
                log_lease_end(log, runs, overdue);
                exit.end(CLAIM_LEASE_ENDED_EXIT_CODE)
            }
        }
    }
}

/// Write the cause of the exit of a child whose lease ended `overdue` ago
/// while it holds `runs` runs.
fn log_lease_end(log: LeaseEndLog, runs: usize, overdue: Duration) {
    let overdue_ms = u64::try_from(overdue.as_millis()).unwrap_or(u64::MAX);
    match log {
        LeaseEndLog::Tracing => tracing::error!(
            runs,
            overdue_ms,
            exit_code = CLAIM_LEASE_ENDED_EXIT_CODE,
            "the claim lease of the child ended while it holds {runs} run(s): the worker \
             confirmed none of their claims within its fail-closed window, so the reaper may \
             soon recover their rows; the child ends itself with exit code \
             {CLAIM_LEASE_ENDED_EXIT_CODE}",
        ),
        LeaseEndLog::StandardError => {
            // A failed write (a closed stream) is no failure: the process
            // ends either way.
            let _written = writeln!(
                std::io::stderr(),
                "horsies child {}: the claim lease ended {overdue_ms} ms ago while the child \
                 holds {runs} run(s): the worker confirmed none of their claims within its \
                 fail-closed window, so the reaper may soon recover their rows; the child \
                 ends itself with exit code {CLAIM_LEASE_ENDED_EXIT_CODE}",
                std::process::id(),
            );
        }
    }
}
