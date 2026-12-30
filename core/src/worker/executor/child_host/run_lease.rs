//! The run lease of a task child.
//!
//! - The control thread records each lease when it reads its frame: the
//!   lease of a run frame before it hands the run to the serve loop, and a
//!   `run_lease` frame, which it does not hand on. The lease ends at the
//!   receipt plus its `remaining_ms`, on the monotonic clock.
//! - The serve loop counts the runs that the child holds ([`HeldRuns`]):
//!   from the moment it takes a run frame until the end of the run is
//!   queued (a shared seat), or until the run returned (an isolated run). A
//!   run or a wake-up whose work did not stop counts until the process ends:
//!   the child reported it as stuck, its work can still run, and no end follows.
//! - The watch thread reads both every [`LEASE_WATCH_TICK`]. When the lease
//!   ended while the child holds a run, it ends the process with
//!   [`RUN_LEASE_ENDED_EXIT_CODE`]: every run of the child ends with it.
//!   A child with no run, a lease that is not enforced, and a child that has
//!   received no lease yet never exit here.
//! - The exit never waits on a stream: the cause is written per
//!   [`LeaseEndLog`] on a thread of its own, at most
//!   [`LEASE_END_LOG_BOUND`], then `libc::_exit`. A write that blocks (its
//!   stream is a full pipe that nobody reads) is left. The exit runs no exit
//!   handler and flushes no buffered output, whatever the child's
//!   [`perennial_core_model::process_exit::ProcessExit`].
//! - The watch does not depend on the child's runtime or on its serve loop:
//!   a body that holds every runtime thread cannot keep it from acting.
//! - Across a host suspend the monotonic clock stops with the child: the
//!   child keeps the time its lease had at the suspend.

use std::io::Write;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};

use crate::worker::executor::protocol::{RunLease, RUN_LEASE_ENDED_EXIT_CODE};
use perennial_core_model::client_settings::app_settings::LogFormat;
use perennial_core_model::process_exit::exit_after_within;
use perennial_core_telemetry::telemetry::logs::{render_json, Correlation, LogLevel, LogRecord};

/// How often the watch thread reads the lease.
///
/// Time budget: the child exits at most one tick, plus the delivery of its
/// lease frame (the receipt follows the send), plus its own exit, after the
/// parent's fail-closed window ends. In the common case the reaper may act
/// about half of the stale threshold after that end. When the last beat
/// write was slow, the window ends only `FAIL_CLOSED_KILL_MARGIN` (500 ms,
/// `runner_beats`) before the reaper may act, so tick + delivery + exit must
/// stay under 500 ms; this tick takes 100 ms of it, and the log of the
/// cause at most [`LEASE_END_LOG_BOUND`].
pub(super) const LEASE_WATCH_TICK: Duration = Duration::from_millis(100);
/// The longest wait for the log of the cause before the lease exit: a part
/// of the 500 ms budget of [`LEASE_WATCH_TICK`].
pub(super) const LEASE_END_LOG_BOUND: Duration = Duration::from_millis(100);
const LEASE_WATCH_THREAD_NAME: &str = "perennial-child-lease";
/// The logger of the JSON line, as the clients name the records of a worker.
const LEASE_END_LOGGER: &str = "perennial.worker";

/// The lease that the child last received.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LeaseState {
    /// No run frame and no `run_lease` frame came yet.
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
pub(super) struct RunLeaseClock(Arc<Mutex<LeaseState>>);

impl RunLeaseClock {
    pub(super) fn new() -> Self {
        Self(Arc::new(Mutex::new(LeaseState::NoneReceived)))
    }

    /// Record `lease`, received at `received_at`. A later lease replaces an
    /// earlier one, also a shorter one: the parent sends its newest window.
    pub(super) fn receive(&self, lease: RunLease, received_at: Instant) {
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

impl HeldRun {
    /// Keeps the run counted until the process ends. Work of the run did not
    /// stop and can still run: the parent kills the child, and the run lease
    /// ends the child when the parent cannot.
    pub(super) fn keep_until_the_process_ends(self) {
        std::mem::forget(self);
    }
}

impl Drop for HeldRun {
    fn drop(&mut self) {
        let _held_before = self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// How a task child writes why it ends when the lease of its runs ended. The
/// child calls `_exit` directly after it, so nothing that another thread
/// writes later reaches its output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseEndLog {
    /// A `tracing` event: for a program whose subscriber writes the record
    /// before the event returns.
    TracingEvent,
    /// One line on the standard error in this format, in one write: for a
    /// program whose subscriber hands its records to another thread.
    StandardError(LogFormat),
}

/// Start the watch thread of `clock` and `held`: it ends the process with
/// [`RUN_LEASE_ENDED_EXIT_CODE`] when the lease ended while a run is held
/// ([`end_at_lease_end`]), after it wrote the cause per `log`. The thread
/// runs until the process ends.
///
/// Errors: the OS refused the thread.
pub(super) fn start_lease_watch(
    clock: RunLeaseClock,
    held: HeldRuns,
    log: LeaseEndLog,
) -> std::io::Result<()> {
    let _watch = thread::Builder::new()
        .name(LEASE_WATCH_THREAD_NAME.to_owned())
        .spawn(move || watch_lease(&clock, &held, log))?;
    Ok(())
}

/// The body of the watch thread: read the lease every tick; end the process
/// once it ended while a run is held. Returns only through that exit.
fn watch_lease(clock: &RunLeaseClock, held: &HeldRuns, log: LeaseEndLog) {
    loop {
        thread::sleep(LEASE_WATCH_TICK);
        match lease_verdict(clock.read(), held.count(), Instant::now()) {
            LeaseVerdict::NoRunHeld
            | LeaseVerdict::NoLeaseYet
            | LeaseVerdict::NotEnforced
            | LeaseVerdict::Holds { .. } => {}
            LeaseVerdict::Ended { runs, overdue } => end_at_lease_end(log, runs, overdue),
        }
    }
}

/// End the child whose lease ended `overdue` ago while it holds `runs`
/// runs: write the cause per `log` on a thread of its own (a `tracing`
/// event with the log dispatcher of the calling thread), wait for it at
/// most [`LEASE_END_LOG_BOUND`], then `libc::_exit` with
/// [`RUN_LEASE_ENDED_EXIT_CODE`]. Does not return.
fn end_at_lease_end(log: LeaseEndLog, runs: usize, overdue: Duration) -> ! {
    let overdue_ms = u64::try_from(overdue.as_millis()).unwrap_or(u64::MAX);
    match log {
        LeaseEndLog::TracingEvent => {
            let dispatch = tracing::dispatcher::get_default(Clone::clone);
            exit_after_within(
                move || {
                    tracing::dispatcher::with_default(&dispatch, || {
                        log_lease_end(runs, overdue_ms);
                    });
                },
                LEASE_END_LOG_BOUND,
                RUN_LEASE_ENDED_EXIT_CODE,
            )
        }
        LeaseEndLog::StandardError(format) => {
            let line = lease_end_line(format, Utc::now(), std::process::id(), runs, overdue_ms);
            exit_after_within(
                move || {
                    // A failed write (a closed stream) is no failure: the
                    // process ends either way.
                    let _written = std::io::stderr().write_all(line.as_bytes());
                },
                LEASE_END_LOG_BOUND,
                RUN_LEASE_ENDED_EXIT_CODE,
            )
        }
    }
}

/// Log the cause of the exit of a child whose lease ended `overdue_ms` ago
/// while it holds `runs` runs.
fn log_lease_end(runs: usize, overdue_ms: u64) {
    tracing::error!(
        runs,
        overdue_ms,
        exit_code = RUN_LEASE_ENDED_EXIT_CODE,
        "the run lease of the child ended while it holds {runs} run(s): the worker confirmed \
         none of their claims within its fail-closed window, so the reaper may soon recover \
         their rows; the child ends itself with exit code {RUN_LEASE_ENDED_EXIT_CODE}",
    );
}

/// The line of `format` for the child `pid` whose lease ended `overdue_ms`
/// before `at` while it holds `runs` runs, with its final new line. Shorter
/// than the POSIX `PIPE_BUF` (512 bytes) for every value, so one write to a
/// pipe writes it whole or not at all. Pure.
pub(super) fn lease_end_line(
    format: LogFormat,
    at: DateTime<Utc>,
    pid: u32,
    runs: usize,
    overdue_ms: u64,
) -> String {
    let cause = format!(
        "the run lease ended {overdue_ms} ms ago while the child holds {runs} run(s): the worker \
         confirmed none of their claims within its fail-closed window, so the reaper may soon \
         recover their rows; the child ends itself with exit code {RUN_LEASE_ENDED_EXIT_CODE}"
    );
    match format {
        LogFormat::Text => format!("Perennial child {pid}: {cause}\n"),
        LogFormat::Json => {
            let record = LogRecord {
                at,
                level: LogLevel::Error,
                logger: LEASE_END_LOGGER.to_owned(),
                message: cause,
                correlation: Correlation::none(),
            };
            let mut line = render_json(&record, pid);
            line.push('\n');
            line
        }
    }
}
