//! Host suspend detection for the monotonic liveness watchdog (Linux).
//!
//! Linux `CLOCK_MONOTONIC` ([`Instant`]) pauses across kernel suspends
//! (suspend-to-RAM, suspend-to-idle, hibernate), whereas `CLOCK_BOOTTIME`
//! keeps advancing. Each watchdog tick reads both clocks ([`WatchClocks`]).
//! When `CLOCK_BOOTTIME` advances more than `CLOCK_MONOTONIC` by at least
//! `gap_floor` between two ticks, the host went through a kernel suspend
//! ([`SuspendSeen::Suspended`]).
//!
//! Accumulated suspend gaps since the last committed beat are added to the
//! monotonic elapsed time when evaluating `self_stop_after`, and any observed
//! suspend immediately wakes the beat writer so a fresh beat lands before the
//! reaper's `death_span` can elapse. Once a beat sent after the suspend
//! commits, the accumulated suspend ledger resets to zero.
//!
//! On Linux, [`SystemClocks`] reads `CLOCK_MONOTONIC` and `CLOCK_BOOTTIME`.
//! Scripted clock readers (`WatchClockReader`) compile on every platform for
//! deterministic unit and integration testing.

use std::time::{Duration, Instant};

/// Nanoseconds in one second: upper bound for `timespec.tv_nsec`.
const NANOSECONDS_PER_SECOND: u32 = 1_000_000_000;

/// Linux clock that counts host kernel suspend time.
#[cfg(target_os = "linux")]
const BOOT_CLOCK: libc::clockid_t = libc::CLOCK_BOOTTIME;

/// A reading of the boot clock: time elapsed since boot, kernel suspends
/// included.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct BootInstant(Duration);

impl BootInstant {
    /// Boot-clock duration from `earlier` to `self` (saturating at zero).
    pub fn since(self, earlier: BootInstant) -> Duration {
        self.0.saturating_sub(earlier.0)
    }

    /// Constructs a reading at `since_boot` after system boot.
    pub const fn after_boot(since_boot: Duration) -> Self {
        Self(since_boot)
    }
}

/// Pair of clocks read together on one watchdog tick.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WatchClocks {
    pub monotonic: Instant,
    pub boot: BootInstant,
}

/// Why `CLOCK_BOOTTIME` did not produce a valid reading.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BootClockUnread {
    /// `clock_gettime(CLOCK_BOOTTIME)` returned an OS error.
    #[error("clock_gettime(CLOCK_BOOTTIME) failed: {detail}")]
    ReadFailed { detail: String },
    /// `clock_gettime(CLOCK_BOOTTIME)` returned negative seconds or invalid
    /// nanoseconds.
    #[error(
        "clock_gettime(CLOCK_BOOTTIME) gave a time outside the range of a duration \
         ({seconds} s, {nanoseconds} ns)"
    )]
    OutOfRange {
        seconds: libc::time_t,
        nanoseconds: libc::c_long,
    },
}

/// Outcome of one clock reading.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClockReading {
    Read(WatchClocks),
    /// Boot clock read failed; `monotonic` is still valid.
    BootClockUnread {
        monotonic: Instant,
        cause: BootClockUnread,
    },
}

/// Source of paired monotonic and boot-clock readings.
pub trait WatchClockReader: Send {
    fn read(&mut self) -> ClockReading;
}

/// OS clock reader on Linux (`Instant::now` + `CLOCK_BOOTTIME`).
#[cfg(target_os = "linux")]
pub struct SystemClocks;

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

/// Reads `CLOCK_BOOTTIME` via `libc::clock_gettime`.
#[cfg(target_os = "linux")]
fn read_boot_clock() -> Result<BootInstant, BootClockUnread> {
    let mut spec = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `spec` is a live, writable `timespec`; `clock_gettime` writes only into it.
    let status = unsafe { libc::clock_gettime(BOOT_CLOCK, &mut spec) };
    match status {
        0 => boot_instant_of(spec),
        _ => Err(BootClockUnread::ReadFailed {
            detail: std::io::Error::last_os_error().to_string(),
        }),
    }
}

/// Converts a `libc::timespec` into a [`BootInstant`].
pub(crate) fn boot_instant_of(spec: libc::timespec) -> Result<BootInstant, BootClockUnread> {
    let out_of_range = BootClockUnread::OutOfRange {
        seconds: spec.tv_sec,
        nanoseconds: spec.tv_nsec,
    };
    match (u64::try_from(spec.tv_sec), u32::try_from(spec.tv_nsec)) {
        (Ok(seconds), Ok(nanoseconds)) if nanoseconds < NANOSECONDS_PER_SECOND => {
            Ok(BootInstant(Duration::new(seconds, nanoseconds)))
        }
        _ => Err(out_of_range),
    }
}

/// Scripted clock reader anchored on real monotonic time: `boot` tracks
/// `monotonic` plus `gap` starting from read number `from_read` (1-indexed).
#[cfg(any(test, feature = "test-support"))]
pub struct RealTimeClocks {
    origin: Instant,
    reads: u32,
    from_read: u32,
    gap: Duration,
}

#[cfg(any(test, feature = "test-support"))]
impl RealTimeClocks {
    /// Simulates a host suspend jump of `gap` just before read `from_read`.
    pub fn suspended_before_read(from_read: u32, gap: Duration) -> Self {
        Self {
            origin: Instant::now(),
            reads: 0,
            from_read,
            gap,
        }
    }

    /// Clocks that never experience a suspend jump.
    pub fn never_suspended() -> Self {
        Self::suspended_before_read(1, Duration::ZERO)
    }
}

#[cfg(any(test, feature = "test-support"))]
impl WatchClockReader for RealTimeClocks {
    fn read(&mut self) -> ClockReading {
        self.reads = self.reads.saturating_add(1);
        let monotonic = Instant::now();
        let suspended = if self.reads >= self.from_read {
            self.gap
        } else {
            Duration::ZERO
        };
        ClockReading::Read(WatchClocks {
            monotonic,
            boot: BootInstant::after_boot(
                monotonic.saturating_duration_since(self.origin) + suspended,
            ),
        })
    }
}

/// Whether the host suspended between two watchdog readings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SuspendSeen {
    NoSuspend,
    /// `CLOCK_BOOTTIME` advanced `gap` further than `CLOCK_MONOTONIC`.
    Suspended {
        gap: Duration,
    },
}

/// Compares two clock readings; reports [`SuspendSeen::Suspended`] when the
/// boot clock outran the monotonic clock by at least `gap_floor`.
pub fn suspend_seen(
    previous: WatchClocks,
    current: WatchClocks,
    gap_floor: Duration,
) -> SuspendSeen {
    let monotonic = current
        .monotonic
        .saturating_duration_since(previous.monotonic);
    let gap = current.boot.since(previous.boot).saturating_sub(monotonic);
    if !gap.is_zero() && gap >= gap_floor {
        SuspendSeen::Suspended { gap }
    } else {
        SuspendSeen::NoSuspend
    }
}

/// Accumulates observed suspend gaps that have not yet been superseded by a
/// committed worker beat sent after the suspend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SuspendLedger {
    last_seen_at: Instant,
    suspended: Duration,
}

impl SuspendLedger {
    pub(crate) fn new(started_at: Instant) -> Self {
        Self {
            last_seen_at: started_at,
            suspended: Duration::ZERO,
        }
    }

    /// Updates the ledger given `last_committed_beat_sent_at` and the suspend
    /// detected on a tick at `watched_at`.
    pub(crate) fn note(
        self,
        last_committed_beat_sent_at: Instant,
        seen: SuspendSeen,
        watched_at: Instant,
    ) -> Self {
        let base = if last_committed_beat_sent_at > self.last_seen_at {
            Duration::ZERO
        } else {
            self.suspended
        };
        match seen {
            SuspendSeen::NoSuspend => Self {
                last_seen_at: self.last_seen_at,
                suspended: base,
            },
            SuspendSeen::Suspended { gap } => Self {
                last_seen_at: watched_at,
                suspended: base.saturating_add(gap),
            },
        }
    }

    /// Accumulated suspend duration applicable to `last_committed_beat_sent_at`.
    pub(crate) fn suspended_for(self, last_committed_beat_sent_at: Instant) -> Duration {
        if last_committed_beat_sent_at > self.last_seen_at {
            Duration::ZERO
        } else {
            self.suspended
        }
    }
}

/// Result of one watchdog clock observation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SuspendObservation {
    /// No new suspend jump on this tick.
    Quiet {
        now: Instant,
        monotonic_elapsed: Duration,
        accumulated_suspend: Duration,
        effective_elapsed: Duration,
    },
    /// A new host suspend jump of `gap` was observed on this tick.
    Suspended {
        now: Instant,
        gap: Duration,
        monotonic_elapsed: Duration,
        accumulated_suspend: Duration,
        effective_elapsed: Duration,
    },
    /// The boot clock failed to read; monotonic elapsed time is still reported.
    BootClockUnread {
        now: Instant,
        cause: BootClockUnread,
        monotonic_elapsed: Duration,
        accumulated_suspend: Duration,
        effective_elapsed: Duration,
    },
}

impl SuspendObservation {
    /// The monotonic reading taken on this observation.
    pub fn now(&self) -> Instant {
        match self {
            Self::Quiet { now, .. }
            | Self::Suspended { now, .. }
            | Self::BootClockUnread { now, .. } => *now,
        }
    }

    /// Monotonic time elapsed since the last committed beat.
    pub fn monotonic_elapsed(&self) -> Duration {
        match self {
            Self::Quiet {
                monotonic_elapsed, ..
            }
            | Self::Suspended {
                monotonic_elapsed, ..
            }
            | Self::BootClockUnread {
                monotonic_elapsed, ..
            } => *monotonic_elapsed,
        }
    }

    /// Accumulated suspend gap still counting against the last committed beat.
    pub fn accumulated_suspend(&self) -> Duration {
        match self {
            Self::Quiet {
                accumulated_suspend,
                ..
            }
            | Self::Suspended {
                accumulated_suspend,
                ..
            }
            | Self::BootClockUnread {
                accumulated_suspend,
                ..
            } => *accumulated_suspend,
        }
    }

    /// Effective elapsed time (`monotonic_elapsed + accumulated_suspend`).
    pub fn effective_elapsed(&self) -> Duration {
        match self {
            Self::Quiet {
                effective_elapsed, ..
            }
            | Self::Suspended {
                effective_elapsed, ..
            }
            | Self::BootClockUnread {
                effective_elapsed, ..
            } => *effective_elapsed,
        }
    }
}

/// Active boot-clock suspend tracker.
pub struct BootClockWatch {
    reader: Box<dyn WatchClockReader>,
    last: WatchClocks,
    ledger: SuspendLedger,
    gap_floor: Duration,
}

impl BootClockWatch {
    /// Initializes the watch from the first reading of `reader`.
    pub fn start(
        mut reader: Box<dyn WatchClockReader>,
        gap_floor: Duration,
    ) -> Result<Self, BootClockUnread> {
        match reader.read() {
            ClockReading::Read(first) => Ok(Self {
                reader,
                last: first,
                ledger: SuspendLedger::new(first.monotonic),
                gap_floor,
            }),
            ClockReading::BootClockUnread { cause, .. } => Err(cause),
        }
    }

    /// Reads the clocks once and evaluates suspend state against
    /// `last_committed_beat_sent_at`.
    pub fn tick(&mut self, last_committed_beat_sent_at: Instant) -> SuspendObservation {
        let reading = self.reader.read();
        self.observe_reading(reading, last_committed_beat_sent_at)
    }

    /// Evaluates a single [`ClockReading`] against `last_committed_beat_sent_at`.
    pub fn observe_reading(
        &mut self,
        reading: ClockReading,
        last_committed_beat_sent_at: Instant,
    ) -> SuspendObservation {
        match reading {
            ClockReading::BootClockUnread { monotonic, cause } => {
                let monotonic_elapsed =
                    monotonic.saturating_duration_since(last_committed_beat_sent_at);
                let accumulated_suspend = self.ledger.suspended_for(last_committed_beat_sent_at);
                let effective_elapsed = monotonic_elapsed.saturating_add(accumulated_suspend);
                SuspendObservation::BootClockUnread {
                    now: monotonic,
                    cause,
                    monotonic_elapsed,
                    accumulated_suspend,
                    effective_elapsed,
                }
            }
            ClockReading::Read(clocks) => {
                let seen = suspend_seen(self.last, clocks, self.gap_floor);
                self.last = clocks;
                self.ledger = self
                    .ledger
                    .note(last_committed_beat_sent_at, seen, clocks.monotonic);
                let monotonic_elapsed = clocks
                    .monotonic
                    .saturating_duration_since(last_committed_beat_sent_at);
                let accumulated_suspend = self.ledger.suspended_for(last_committed_beat_sent_at);
                let effective_elapsed = monotonic_elapsed.saturating_add(accumulated_suspend);
                match seen {
                    SuspendSeen::NoSuspend => SuspendObservation::Quiet {
                        now: clocks.monotonic,
                        monotonic_elapsed,
                        accumulated_suspend,
                        effective_elapsed,
                    },
                    SuspendSeen::Suspended { gap } => SuspendObservation::Suspended {
                        now: clocks.monotonic,
                        gap,
                        monotonic_elapsed,
                        accumulated_suspend,
                        effective_elapsed,
                    },
                }
            }
        }
    }
}

/// Why a watchdog only monitors the monotonic clock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MonotonicOnlyCause {
    /// Non-Linux platform where `CLOCK_BOOTTIME` is not read.
    NotLinux,
    /// `CLOCK_BOOTTIME` failed on initial read.
    BootClockUnread(BootClockUnread),
}

/// Suspend watch attached to a monotonic liveness watchdog.
pub enum SuspendWatch {
    /// Active monotonic + boot clock watch.
    BootClock(BootClockWatch),
    /// Monotonic clock only.
    MonotonicOnly(MonotonicOnlyCause),
}

impl SuspendWatch {
    /// Constructs the platform default suspend watch.
    pub fn system(gap_floor: Duration) -> Self {
        #[cfg(target_os = "linux")]
        {
            Self::from_reader(Box::new(SystemClocks), gap_floor)
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = gap_floor;
            Self::MonotonicOnly(MonotonicOnlyCause::NotLinux)
        }
    }

    /// Constructs a suspend watch backed by a custom [`WatchClockReader`].
    pub fn from_reader(reader: Box<dyn WatchClockReader>, gap_floor: Duration) -> Self {
        match BootClockWatch::start(reader, gap_floor) {
            Ok(watch) => Self::BootClock(watch),
            Err(cause) => Self::MonotonicOnly(MonotonicOnlyCause::BootClockUnread(cause)),
        }
    }

    /// Evaluates one watchdog tick against `last_committed_beat_sent_at`.
    pub fn tick(&mut self, last_committed_beat_sent_at: Instant) -> SuspendObservation {
        match self {
            Self::BootClock(watch) => watch.tick(last_committed_beat_sent_at),
            Self::MonotonicOnly(_) => {
                let now = Instant::now();
                let monotonic_elapsed = now.saturating_duration_since(last_committed_beat_sent_at);
                SuspendObservation::Quiet {
                    now,
                    monotonic_elapsed,
                    accumulated_suspend: Duration::ZERO,
                    effective_elapsed: monotonic_elapsed,
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
