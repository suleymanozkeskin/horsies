//! Host suspend detection of the fail-closed watchdog (Linux).
//!
//! - Linux `CLOCK_MONOTONIC` ([`Instant`]) does not count a host suspend;
//!   `CLOCK_BOOTTIME` does. Each watch reads both ([`WatchClocks`]). When
//!   the boot clock moved more than the monotonic clock by at least
//!   [`SUSPEND_GAP_FLOOR`] since the previous watch, the host was
//!   suspended ([`SuspendSeen::Suspended`]).
//! - At a suspend the watchdog asks the beat writer for one pass at once:
//!   its misses go to the claim-state read, and lost runs are stopped.
//! - When the boot-clock time since the coverage is past the fail-closed
//!   window, the reaper may have recovered the rows of held runs. A pass
//!   that started after the suspend was seen must then be confirmed within
//!   the resume check bound ([`super::resume_check_bound`]), or the worker
//!   fails closed ([`ResumeOverdue`]).
//! - The windows stay on the monotonic clock: a suspend alone kills no run
//!   whose claim holds.
//!
//! Only Linux reads the boot clock ([`SystemClocks`]). The module is also
//! built for tests on every platform, with a scripted reader.

use std::time::{Duration, Instant};

use super::{Coverage, LogGate, SharedCoverage, BEAT_FAILURE_LOG_INTERVAL, WATCH_INTERVAL};

/// The least excess of the boot clock over the monotonic clock between two
/// watches that counts as a suspend: one watch interval. Between two
/// watches both clocks move by the same time unless the host was
/// suspended; a shorter gap moves no window more than the windows already
/// allow (the kill margin is two watch intervals).
const SUSPEND_GAP_FLOOR: Duration = WATCH_INTERVAL;

/// Nanoseconds in one second: the bound of the `tv_nsec` field of a
/// `timespec`.
const NANOSECONDS_PER_SECOND: u32 = 1_000_000_000;

/// A reading of the boot clock: the time since boot, suspends included.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct BootInstant(Duration);

impl BootInstant {
    /// The boot-clock time from `earlier` to this reading; zero when
    /// `earlier` is the later one. Pure.
    fn since(self, earlier: BootInstant) -> Duration {
        self.0.saturating_sub(earlier.0)
    }

    /// The reading at `since_boot` after boot (a scripted boot clock).
    #[cfg(test)]
    pub(super) fn after_boot(since_boot: Duration) -> Self {
        Self(since_boot)
    }
}

/// The two clocks that one watch reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct WatchClocks {
    pub(super) monotonic: Instant,
    pub(super) boot: BootInstant,
}

/// Why the boot clock gave no reading.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(super) enum BootClockUnread {
    /// `clock_gettime(CLOCK_BOOTTIME)` failed.
    #[error("clock_gettime(CLOCK_BOOTTIME) failed: {detail}")]
    ReadFailed { detail: String },
    /// The clock gave a negative time, or nanoseconds of a second or more.
    #[error(
        "clock_gettime(CLOCK_BOOTTIME) gave a time outside the range of a duration \
         ({seconds} s, {nanoseconds} ns)"
    )]
    OutOfRange {
        seconds: libc::time_t,
        nanoseconds: libc::c_long,
    },
}

/// What one watch read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ClockReading {
    Read(WatchClocks),
    /// The boot clock gave no reading; `monotonic` is the time of the
    /// watch.
    BootClockUnread {
        monotonic: Instant,
        cause: BootClockUnread,
    },
}

/// Reads the clocks of one watch: [`SystemClocks`] on Linux; a test reader
/// scripts them.
pub(super) trait WatchClockReader: Send {
    fn read(&mut self) -> ClockReading;
}

/// The OS clocks: [`Instant`] (`CLOCK_MONOTONIC`) and `CLOCK_BOOTTIME`.
#[cfg(target_os = "linux")]
pub(super) struct SystemClocks;

#[cfg(target_os = "linux")]
impl WatchClockReader for SystemClocks {
    fn read(&mut self) -> ClockReading {
        let monotonic = Instant::now();
        match read_boot_clock() {
            Ok(boot) => ClockReading::Read(WatchClocks { monotonic, boot }),
            Err(cause) => ClockReading::BootClockUnread { monotonic, cause },
        }
    }
}

/// Read `CLOCK_BOOTTIME` through `libc::clock_gettime`.
///
/// Errors: the call failed, or its time is outside the range of a duration.
#[cfg(target_os = "linux")]
fn read_boot_clock() -> Result<BootInstant, BootClockUnread> {
    let mut spec = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `spec` is a live, writable `timespec`; the call writes only
    // into it.
    let status = unsafe { libc::clock_gettime(libc::CLOCK_BOOTTIME, &mut spec) };
    match status {
        0 => boot_instant_of(spec),
        _ => Err(BootClockUnread::ReadFailed {
            detail: std::io::Error::last_os_error().to_string(),
        }),
    }
}

/// The boot-clock reading of `spec`. Pure.
///
/// Errors: [`BootClockUnread::OutOfRange`] for negative seconds or
/// nanoseconds outside `0..1_000_000_000`.
fn boot_instant_of(spec: libc::timespec) -> Result<BootInstant, BootClockUnread> {
    let out_of_range = BootClockUnread::OutOfRange {
        seconds: spec.tv_sec,
        nanoseconds: spec.tv_nsec,
    };
    match (u64::try_from(spec.tv_sec), u32::try_from(spec.tv_nsec)) {
        (Ok(seconds), Ok(nanoseconds)) => match nanoseconds < NANOSECONDS_PER_SECOND {
            true => Ok(BootInstant(Duration::new(seconds, nanoseconds))),
            false => Err(out_of_range),
        },
        (Err(_), _) | (_, Err(_)) => Err(out_of_range),
    }
}

/// A scripted reader on real time: the monotonic clock is [`Instant`], and
/// the boot clock moves with it, plus `gap` from the read numbered
/// `from_read` on (the first read is 1): a suspend of `gap` just before
/// that read.
#[cfg(test)]
pub(super) struct RealTimeClocks {
    origin: Instant,
    reads: u32,
    from_read: u32,
    gap: Duration,
}

#[cfg(test)]
impl RealTimeClocks {
    /// A suspend of `gap` just before the read numbered `from_read`.
    pub(super) fn suspended_before_read(from_read: u32, gap: Duration) -> Self {
        Self {
            origin: Instant::now(),
            reads: 0,
            from_read,
            gap,
        }
    }

    /// Clocks that never show a suspend.
    pub(super) fn never_suspended() -> Self {
        Self::suspended_before_read(1, Duration::ZERO)
    }
}

#[cfg(test)]
impl WatchClockReader for RealTimeClocks {
    fn read(&mut self) -> ClockReading {
        self.reads = self.reads.saturating_add(1);
        let monotonic = Instant::now();
        let suspended = match self.reads >= self.from_read {
            true => self.gap,
            false => Duration::ZERO,
        };
        ClockReading::Read(WatchClocks {
            monotonic,
            boot: BootInstant::after_boot(
                monotonic.saturating_duration_since(self.origin) + suspended,
            ),
        })
    }
}

/// Whether the host was suspended between two watches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SuspendSeen {
    NoSuspend,
    /// The boot clock moved `gap` more than the monotonic clock.
    Suspended {
        gap: Duration,
    },
}

impl SuspendSeen {
    /// The suspend time this watch saw: zero with no suspend. Pure.
    fn gap(self) -> Duration {
        match self {
            Self::NoSuspend => Duration::ZERO,
            Self::Suspended { gap } => gap,
        }
    }
}

/// Compare the clocks of two watches: a suspend when the boot clock moved
/// more than the monotonic clock by at least [`SUSPEND_GAP_FLOOR`]. Pure.
pub(super) fn suspend_seen(previous: WatchClocks, current: WatchClocks) -> SuspendSeen {
    let monotonic = current
        .monotonic
        .saturating_duration_since(previous.monotonic);
    let gap = current.boot.since(previous.boot).saturating_sub(monotonic);
    match gap >= SUSPEND_GAP_FLOOR {
        true => SuspendSeen::Suspended { gap },
        false => SuspendSeen::NoSuspend,
    }
}

/// The suspend time that the watch saw since the coverage it last read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SuspendLedger {
    covered_at: Instant,
    suspended: Duration,
}

impl SuspendLedger {
    /// Count `gap`, seen at this watch, against the coverage `covered_at`.
    /// A coverage that moved since the last watch starts a new count with
    /// `gap`: the watch cannot tell whether the suspend came before or after
    /// the move, so it counts the suspend (the longer boot-clock time).
    /// Pure.
    fn note(self, covered_at: Instant, gap: Duration) -> Self {
        match covered_at == self.covered_at {
            true => Self {
                covered_at,
                suspended: self.suspended.saturating_add(gap),
            },
            false => Self {
                covered_at,
                suspended: gap,
            },
        }
    }
}

/// Whether a pass after a suspend must be confirmed by a deadline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ResumeCheck {
    /// No suspend past the window waits for its pass.
    Idle,
    /// A suspend of `gap` was seen at `seen_at`, with `boot_uncovered` of
    /// boot-clock time since the coverage, past `window`. A pass that starts
    /// at or after `seen_at` must be confirmed by `fail_at`.
    Pending {
        seen_at: Instant,
        fail_at: Instant,
        gap: Duration,
        boot_uncovered: Duration,
        window: Duration,
    },
}

/// No pass that started after a suspend past the window was confirmed
/// within the resume check bound: the worker fails closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ResumeOverdue {
    gap: Duration,
    boot_uncovered: Duration,
    window: Duration,
    bound: Duration,
}

impl ResumeOverdue {
    /// The cause line of the fail-closed stop.
    pub(super) fn describe(&self) -> String {
        format!(
            "the host was suspended for {:.1}s, which put {:.1}s of boot-clock time since the \
             last covered runner heartbeat pass, past {:.1}s (half of \
             running_stale_threshold_ms); no pass that started after the resume was confirmed \
             within {:.1}s",
            self.gap.as_secs_f64(),
            self.boot_uncovered.as_secs_f64(),
            self.window.as_secs_f64(),
            self.bound.as_secs_f64(),
        )
    }
}

/// What one reading of the clocks gives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum SuspendStep {
    /// No suspend, and no resume check ran out.
    Quiet,
    /// The boot clock gave no reading. The next reading is compared with
    /// the last one read, so a suspend across this watch is still seen.
    BootClockUnread(BootClockUnread),
    /// A suspend of `gap` was seen, with `boot_uncovered` of boot-clock time
    /// since the coverage: a beat pass runs now. `check` is the resume
    /// check after this watch.
    PassNow {
        gap: Duration,
        boot_uncovered: Duration,
        check: ResumeCheck,
    },
    /// The resume check ran out.
    ResumeCheckOverdue(ResumeOverdue),
}

/// The suspend watch of one watchdog: its reader, the clocks of its last
/// reading, the suspend time since the coverage, and its resume check.
pub(super) struct BootClockWatch {
    reader: Box<dyn WatchClockReader>,
    last: WatchClocks,
    ledger: SuspendLedger,
    resume: ResumeCheck,
    bound: Duration,
    unread_log: LogGate,
}

impl BootClockWatch {
    /// Start from the first reading of `reader`, with the coverage at
    /// `covered_at` and the resume check bound `bound`.
    ///
    /// Errors: the boot clock gave no first reading; nothing is watched.
    pub(super) fn start(
        mut reader: Box<dyn WatchClockReader>,
        covered_at: Instant,
        bound: Duration,
    ) -> Result<Self, BootClockUnread> {
        match reader.read() {
            ClockReading::Read(first) => Ok(Self {
                reader,
                last: first,
                ledger: SuspendLedger {
                    covered_at,
                    suspended: Duration::ZERO,
                },
                resume: ResumeCheck::Idle,
                bound,
                unread_log: LogGate::new(BEAT_FAILURE_LOG_INTERVAL),
            }),
            ClockReading::BootClockUnread { cause, .. } => Err(cause),
        }
    }

    /// One watch: read the clocks and act on the step. At a suspend, ring
    /// the writer of `coverage` for a pass at once and log the suspend; log
    /// an unread boot clock at most once per log interval. `covered` is the
    /// coverage that this watch read.
    ///
    /// Errors: [`ResumeOverdue`] when the resume check ran out; the caller
    /// fails closed.
    pub(super) fn watch(
        &mut self,
        coverage: &SharedCoverage,
        covered: &Coverage,
        window: Duration,
    ) -> Result<(), ResumeOverdue> {
        let reading = self.reader.read();
        match self.observe(reading, covered, window) {
            SuspendStep::Quiet => Ok(()),
            SuspendStep::BootClockUnread(cause) => {
                if self.unread_log.due(Instant::now()) {
                    tracing::error!(
                        %cause,
                        "the runner heartbeat watchdog cannot read the boot clock; a host \
                         suspend is seen at the next reading: {cause}",
                    );
                }
                Ok(())
            }
            SuspendStep::PassNow {
                gap,
                boot_uncovered,
                check,
            } => {
                coverage.ring_pass_now();
                log_suspend(gap, boot_uncovered, window, check, self.bound);
                Ok(())
            }
            SuspendStep::ResumeCheckOverdue(overdue) => Err(overdue),
        }
    }

    /// The step of `reading` against the coverage `covered`. Pure but for
    /// the state of this watch.
    pub(super) fn observe(
        &mut self,
        reading: ClockReading,
        covered: &Coverage,
        window: Duration,
    ) -> SuspendStep {
        self.resume = match self.resume {
            ResumeCheck::Pending { seen_at, .. } if covered.newest_pass_start >= seen_at => {
                ResumeCheck::Idle
            }
            check @ (ResumeCheck::Idle | ResumeCheck::Pending { .. }) => check,
        };
        let clocks = match reading {
            ClockReading::Read(clocks) => clocks,
            ClockReading::BootClockUnread { monotonic, cause } => {
                return match self.overdue_at(monotonic) {
                    ResumeState::Overdue(overdue) => SuspendStep::ResumeCheckOverdue(overdue),
                    ResumeState::InTime => SuspendStep::BootClockUnread(cause),
                };
            }
        };
        let seen = suspend_seen(self.last, clocks);
        self.last = clocks;
        self.ledger = self.ledger.note(covered.covered_at, seen.gap());
        match seen {
            SuspendSeen::NoSuspend => match self.overdue_at(clocks.monotonic) {
                ResumeState::Overdue(overdue) => SuspendStep::ResumeCheckOverdue(overdue),
                ResumeState::InTime => SuspendStep::Quiet,
            },
            SuspendSeen::Suspended { gap } => {
                let boot_uncovered = clocks
                    .monotonic
                    .saturating_duration_since(covered.covered_at)
                    .saturating_add(self.ledger.suspended);
                if boot_uncovered > window {
                    self.resume = ResumeCheck::Pending {
                        seen_at: clocks.monotonic,
                        fail_at: clocks.monotonic + self.bound,
                        gap,
                        boot_uncovered,
                        window,
                    };
                }
                SuspendStep::PassNow {
                    gap,
                    boot_uncovered,
                    check: self.resume,
                }
            }
        }
    }

    /// Whether the resume check ran out at `monotonic`. Pure.
    fn overdue_at(&self, monotonic: Instant) -> ResumeState {
        match self.resume {
            ResumeCheck::Pending {
                fail_at,
                gap,
                boot_uncovered,
                window,
                ..
            } if monotonic > fail_at => ResumeState::Overdue(ResumeOverdue {
                gap,
                boot_uncovered,
                window,
                bound: self.bound,
            }),
            ResumeCheck::Idle | ResumeCheck::Pending { .. } => ResumeState::InTime,
        }
    }
}

/// Whether a resume check ran out.
enum ResumeState {
    /// No check is pending, or its pass still has time.
    InTime,
    Overdue(ResumeOverdue),
}

/// Log a suspend that a watch saw, and the resume check it left.
fn log_suspend(
    gap: Duration,
    boot_uncovered: Duration,
    window: Duration,
    check: ResumeCheck,
    bound: Duration,
) {
    match check {
        ResumeCheck::Idle => tracing::warn!(
            suspended_s = gap.as_secs_f64(),
            "the host was suspended for {:.1}s; a runner heartbeat pass runs now \
             ({:.1}s of boot-clock time since the last covered pass, within {:.1}s)",
            gap.as_secs_f64(),
            boot_uncovered.as_secs_f64(),
            window.as_secs_f64(),
        ),
        ResumeCheck::Pending { .. } => tracing::error!(
            suspended_s = gap.as_secs_f64(),
            "the host was suspended for {:.1}s, which put {:.1}s of boot-clock time since the \
             last covered runner heartbeat pass, past {:.1}s; a pass runs now, and the worker \
             fails closed unless a pass that started after the resume is confirmed within {:.1}s",
            gap.as_secs_f64(),
            boot_uncovered.as_secs_f64(),
            window.as_secs_f64(),
            bound.as_secs_f64(),
        ),
    }
}

#[cfg(test)]
mod tests;
