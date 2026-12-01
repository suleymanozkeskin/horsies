//! Host suspend detection of the fail-closed watchdog (Linux).
//!
//! - Linux `CLOCK_MONOTONIC` ([`Instant`]) does not count a suspend that
//!   the worker's kernel goes through (suspend to RAM, suspend to idle,
//!   hibernate); `CLOCK_BOOTTIME` does. Each watch reads both
//!   ([`WatchClocks`]). When the boot clock moved more than the monotonic
//!   clock by at least [`SUSPEND_GAP_FLOOR`] since the previous watch, the
//!   host was suspended ([`SuspendSeen::Suspended`]).
//! - A hypervisor pause, a live-migration stop or a stop of the VM process
//!   does not go through the kernel's suspend path: both clocks stop
//!   together or move together, so no suspend is seen. When they move
//!   together, the monotonic windows and the child leases count the pause.
//! - At a suspend the watchdog asks the beat writer for one pass at once:
//!   its misses go to the claim-state read, and lost runs are stopped.
//! - Every suspend arms the resume check ([`ResumeCheck`]). A pass that
//!   started at or after the watch that saw the suspend must get an answer
//!   from the beat statement by the answer deadline, and then be confirmed
//!   (the claim-state read of its misses ended) within
//!   [`ResumeBounds::read`] of that answer. When the read of the misses of
//!   such a pass fails in that stage, the watch rings the writer again at
//!   once, one time per suspend: the pass of that ring and its read are the
//!   second read of the bound. Otherwise the worker fails closed
//!   ([`ResumeOverdue`]).
//! - The windows stay on the monotonic clock: a suspend alone kills no run
//!   whose claim holds.
//!
//! Only Linux reads the boot clock ([`SystemClocks`]). The module is also
//! built for tests on every platform, with a scripted reader.

use std::time::{Duration, Instant};

use super::{
    Coverage, LogGate, SharedCoverage, BEAT_FAILURE_LOG_INTERVAL, BEAT_RETRY_FIRST_DELAY,
    WATCH_INTERVAL,
};
use crate::broker::child_writes::CANCELLED_WRITE_END;
use crate::broker::run_claim_states::{
    RUN_CLAIM_STATES_CHECKOUT_WAIT, RUN_CLAIM_STATES_STATEMENT_BOUND,
};

/// The least excess of the boot clock over the monotonic clock between two
/// watches that counts as a suspend: one watch interval. Between two
/// watches both clocks move by the same time unless the host was
/// suspended; a shorter gap moves no window more than the windows already
/// allow (the kill margin is two watch intervals).
const SUSPEND_GAP_FLOOR: Duration = WATCH_INTERVAL;

/// The beat attempts that the answer after a suspend may take: the attempt
/// in flight at the suspend (or the rung pass on the pooled beat
/// connection), which waits on a socket that the suspend broke and ends at
/// its deadline plus the worst end after a deadline, then the attempt that
/// lands.
const RESUME_BEAT_ATTEMPTS: u32 = 2;

/// The claim-state reads that the confirmation after the answer may wait
/// for: the read of the misses of the answered pass, and, when that read
/// failed, the read of the misses of the pass that the watch rings again at
/// once ([`ConfirmationRing`]).
const RESUME_CLAIM_READS: u32 = 2;

/// Nanoseconds in one second: the bound of the `tv_nsec` field of a
/// `timespec`.
const NANOSECONDS_PER_SECOND: u32 = 1_000_000_000;

/// The clock that counts a suspend of the kernel.
#[cfg(target_os = "linux")]
const BOOT_CLOCK: libc::clockid_t = libc::CLOCK_BOOTTIME;

/// The time that each stage of the resume check gets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ResumeBounds {
    /// From the watch that saw the suspend to the answer of a pass that
    /// started after it, at least.
    answer: Duration,
    /// From that answer to its confirmation.
    read: Duration,
}

impl ResumeBounds {
    /// The bounds of a worker whose runner beat interval is `interval` (`I`,
    /// the deadline of one beat attempt, its connect included):
    /// - answer: [`RESUME_BEAT_ATTEMPTS`] × (`I` + [`CANCELLED_WRITE_END`])
    ///   \+ [`BEAT_RETRY_FIRST_DELAY`]: 22.25 s at `I` = 1 s, 80.25 s at 30 s;
    /// - read: [`RESUME_CLAIM_READS`] × ([`RUN_CLAIM_STATES_CHECKOUT_WAIT`]
    ///   \+ [`RUN_CLAIM_STATES_STATEMENT_BOUND`] + [`CANCELLED_WRITE_END`]):
    ///   34 s.
    ///
    /// Pure.
    pub(super) fn of_interval(interval: Duration) -> Self {
        let beat_attempt = interval.saturating_add(CANCELLED_WRITE_END);
        let claim_read = RUN_CLAIM_STATES_CHECKOUT_WAIT
            .saturating_add(RUN_CLAIM_STATES_STATEMENT_BOUND)
            .saturating_add(CANCELLED_WRITE_END);
        Self {
            answer: beat_attempt
                .saturating_mul(RESUME_BEAT_ATTEMPTS)
                .saturating_add(BEAT_RETRY_FIRST_DELAY),
            read: claim_read.saturating_mul(RESUME_CLAIM_READS),
        }
    }

    /// Bounds of the given lengths (a test on real time).
    #[cfg(test)]
    pub(super) fn fixed(answer: Duration, read: Duration) -> Self {
        Self { answer, read }
    }
}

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

/// The OS clocks: [`Instant`] (`CLOCK_MONOTONIC`) and [`BOOT_CLOCK`].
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

/// Read [`BOOT_CLOCK`] through `libc::clock_gettime`.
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
    let status = unsafe { libc::clock_gettime(BOOT_CLOCK, &mut spec) };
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

/// The suspend time that the watch counts against the coverage: the
/// suspends seen since the start of the newest confirmed pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SuspendLedger {
    /// The time of the watch that saw the newest counted suspend, or the
    /// start of the watch.
    last_seen_at: Instant,
    suspended: Duration,
}

impl SuspendLedger {
    /// The count after one watch at `watched_at` that saw `seen`, with the
    /// newest confirmed pass started at `newest_pass_start`. The count
    /// starts again only when that pass started after the newest counted
    /// suspend was seen: a pass that started before it may have written its
    /// beats before the suspend, also when it was confirmed after it. Pure.
    fn note(self, newest_pass_start: Instant, seen: SuspendSeen, watched_at: Instant) -> Self {
        let counted = match newest_pass_start > self.last_seen_at {
            true => Duration::ZERO,
            false => self.suspended,
        };
        match seen {
            SuspendSeen::NoSuspend => Self {
                last_seen_at: self.last_seen_at,
                suspended: counted,
            },
            SuspendSeen::Suspended { gap } => Self {
                last_seen_at: watched_at,
                suspended: counted.saturating_add(gap),
            },
        }
    }
}

/// A suspend that armed the resume check: seen at `seen_at`, `gap` long,
/// with `boot_uncovered` of boot-clock time since the coverage against the
/// fail-closed window `window`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct SeenSuspend {
    seen_at: Instant,
    gap: Duration,
    boot_uncovered: Duration,
    window: Duration,
}

/// The resume check: what the watch waits for after a suspend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ResumeCheck {
    /// No suspend waits for a pass.
    Idle,
    /// A pass that starts at or after `suspend.seen_at` must get an answer
    /// from the beat statement by `fail_at`.
    AwaitingAnswer {
        suspend: SeenSuspend,
        fail_at: Instant,
    },
    /// Such a pass got its answer at `answered_at`; it must be confirmed
    /// (the claim-state read of its misses ended) by `fail_at`. A pass
    /// with no misses is confirmed with its answer. `ring` tells whether
    /// the watch rang the writer again after a failed read.
    AwaitingConfirmation {
        suspend: SeenSuspend,
        answered_at: Instant,
        fail_at: Instant,
        ring: ConfirmationRing,
    },
}

/// Whether the confirmation stage rang the writer again after a failed
/// claim-state read of a pass that started after the suspend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ConfirmationRing {
    /// No read of such a pass failed yet.
    NotRung,
    /// A read failed, and the writer was rung for one more pass. A later
    /// failed read rings nothing more: the bound holds two reads.
    RungAgain,
}

/// A resume check that ran out: the worker fails closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ResumeOverdue {
    /// No pass that started after the suspend got an answer from the beat
    /// statement within `bound` of the watch that saw the suspend.
    NoAnswer {
        suspend: SeenSuspend,
        bound: Duration,
    },
    /// A pass that started after the suspend got its answer, and was not
    /// confirmed within `bound` of it.
    NotConfirmed {
        suspend: SeenSuspend,
        bound: Duration,
    },
}

impl ResumeOverdue {
    /// The cause text of the fail-closed stop.
    pub(super) fn describe(&self) -> String {
        let (suspend, waited) = match self {
            Self::NoAnswer { suspend, bound } => (
                suspend,
                format!(
                    "no runner heartbeat pass that started after the resume got an answer \
                     within {:.1}s",
                    bound.as_secs_f64(),
                ),
            ),
            Self::NotConfirmed { suspend, bound } => (
                suspend,
                format!(
                    "the claim states of the runs that the pass after the resume missed were \
                     not read within {:.1}s of its answer",
                    bound.as_secs_f64(),
                ),
            ),
        };
        format!(
            "the host was suspended for {:.1}s, with {:.1}s of boot-clock time since the last \
             covered runner heartbeat pass (window {:.1}s, half of running_stale_threshold_ms); \
             {waited}",
            suspend.gap.as_secs_f64(),
            suspend.boot_uncovered.as_secs_f64(),
            suspend.window.as_secs_f64(),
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
    /// A suspend was seen: a beat pass runs now, and a pass that started
    /// after it must get an answer by `answer_by`.
    PassNow {
        suspend: SeenSuspend,
        answer_by: Instant,
    },
    /// The claim-state read of a pass that started after `suspend` failed
    /// in the confirmation stage: a beat pass runs again now, and its
    /// confirmation is still due by `confirm_by`.
    PassAgain {
        suspend: SeenSuspend,
        confirm_by: Instant,
    },
    /// The resume check ran out.
    ResumeCheckOverdue(ResumeOverdue),
}

/// The suspend watch of one watchdog: its reader, the clocks of its last
/// reading, the suspend time it counts, and its resume check.
pub(super) struct BootClockWatch {
    reader: Box<dyn WatchClockReader>,
    last: WatchClocks,
    ledger: SuspendLedger,
    resume: ResumeCheck,
    bounds: ResumeBounds,
    unread_log: LogGate,
}

impl BootClockWatch {
    /// Start from the first reading of `reader`, with the resume check
    /// bounds `bounds`.
    ///
    /// Errors: the boot clock gave no first reading; nothing is watched.
    pub(super) fn start(
        mut reader: Box<dyn WatchClockReader>,
        bounds: ResumeBounds,
    ) -> Result<Self, BootClockUnread> {
        match reader.read() {
            ClockReading::Read(first) => Ok(Self {
                reader,
                last: first,
                ledger: SuspendLedger {
                    last_seen_at: first.monotonic,
                    suspended: Duration::ZERO,
                },
                resume: ResumeCheck::Idle,
                bounds,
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
            SuspendStep::PassNow { suspend, answer_by } => {
                coverage.ring_pass_now();
                log_suspend(suspend, answer_by, self.bounds);
                Ok(())
            }
            SuspendStep::PassAgain {
                suspend,
                confirm_by,
            } => {
                coverage.ring_pass_now();
                tracing::warn!(
                    suspended_s = suspend.gap.as_secs_f64(),
                    "the claim-state read of the runner heartbeat pass after the resume failed; \
                     a pass runs again now, and the worker fails closed unless a pass is \
                     confirmed within {:.1}s",
                    confirm_by
                        .saturating_duration_since(Instant::now())
                        .as_secs_f64(),
                );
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
        let (resume, writer_ring) =
            ring_after_failed_read(advance(self.resume, covered, self.bounds), covered);
        self.resume = resume;
        let clocks = match reading {
            ClockReading::Read(clocks) => clocks,
            ClockReading::BootClockUnread { monotonic, cause } => {
                return match (overdue_at(self.resume, monotonic), writer_ring) {
                    (ResumeState::Overdue(overdue), _) => SuspendStep::ResumeCheckOverdue(overdue),
                    (ResumeState::InTime, WriterRing::RingAgain(step)) => step,
                    (ResumeState::InTime, WriterRing::NoRing) => {
                        SuspendStep::BootClockUnread(cause)
                    }
                };
            }
        };
        let seen = suspend_seen(self.last, clocks);
        self.last = clocks;
        self.ledger = self
            .ledger
            .note(covered.newest_pass_start, seen, clocks.monotonic);
        match seen {
            SuspendSeen::NoSuspend => {
                match (overdue_at(self.resume, clocks.monotonic), writer_ring) {
                    (ResumeState::Overdue(overdue), _) => SuspendStep::ResumeCheckOverdue(overdue),
                    (ResumeState::InTime, WriterRing::RingAgain(step)) => step,
                    (ResumeState::InTime, WriterRing::NoRing) => SuspendStep::Quiet,
                }
            }
            SuspendSeen::Suspended { gap } => {
                let boot_uncovered = clocks
                    .monotonic
                    .saturating_duration_since(covered.covered_at)
                    .saturating_add(self.ledger.suspended);
                let suspend = SeenSuspend {
                    seen_at: clocks.monotonic,
                    gap,
                    boot_uncovered,
                    window,
                };
                let answer_by = answer_deadline(suspend, self.bounds);
                self.resume = ResumeCheck::AwaitingAnswer {
                    suspend,
                    fail_at: answer_by,
                };
                SuspendStep::PassNow { suspend, answer_by }
            }
        }
    }
}

/// The answer deadline that a suspend arms: the end of the boot-clock
/// window (`window` less `boot_uncovered` after the watch that saw it), and
/// never sooner than [`ResumeBounds::answer`] after that watch. Every
/// suspend arms the check, and a newer suspend replaces a pending one:
/// passes from before it prove nothing after it. Pure.
fn answer_deadline(suspend: SeenSuspend, bounds: ResumeBounds) -> Instant {
    let window_left = suspend.window.saturating_sub(suspend.boot_uncovered);
    suspend.seen_at + window_left.max(bounds.answer)
}

/// The check after the coverage `covered`: it ends when a pass that
/// started at or after the suspend was confirmed, and waits for the
/// confirmation once such a pass got its answer. Pure.
fn advance(check: ResumeCheck, covered: &Coverage, bounds: ResumeBounds) -> ResumeCheck {
    match check {
        ResumeCheck::AwaitingAnswer { suspend, .. }
        | ResumeCheck::AwaitingConfirmation { suspend, .. }
            if covered.newest_pass_start >= suspend.seen_at =>
        {
            ResumeCheck::Idle
        }
        ResumeCheck::AwaitingAnswer { suspend, .. }
            if covered.newest_answer.started_at >= suspend.seen_at =>
        {
            let answered_at = covered.newest_answer.answered_at;
            ResumeCheck::AwaitingConfirmation {
                suspend,
                answered_at,
                fail_at: answered_at + bounds.read,
                ring: ConfirmationRing::NotRung,
            }
        }
        check @ (ResumeCheck::Idle
        | ResumeCheck::AwaitingAnswer { .. }
        | ResumeCheck::AwaitingConfirmation { .. }) => check,
    }
}

/// Whether the watch rings the writer again.
enum WriterRing {
    NoRing,
    /// Ring it, with this step.
    RingAgain(SuspendStep),
}

/// The check after the coverage `covered`, in the confirmation stage: when
/// the claim-state read of a pass that started at or after the suspend
/// failed, and the writer was not rung again for this suspend yet, ring it
/// now, one time. The confirmation stays due by the same `fail_at`. Pure.
fn ring_after_failed_read(check: ResumeCheck, covered: &Coverage) -> (ResumeCheck, WriterRing) {
    match check {
        ResumeCheck::AwaitingConfirmation {
            suspend,
            answered_at,
            fail_at,
            ring: ConfirmationRing::NotRung,
        } if covered.newest_unread_pass_start >= suspend.seen_at => (
            ResumeCheck::AwaitingConfirmation {
                suspend,
                answered_at,
                fail_at,
                ring: ConfirmationRing::RungAgain,
            },
            WriterRing::RingAgain(SuspendStep::PassAgain {
                suspend,
                confirm_by: fail_at,
            }),
        ),
        check @ (ResumeCheck::Idle
        | ResumeCheck::AwaitingAnswer { .. }
        | ResumeCheck::AwaitingConfirmation { .. }) => (check, WriterRing::NoRing),
    }
}

/// Whether a resume check ran out.
enum ResumeState {
    /// No check is pending, or its stage still has time.
    InTime,
    Overdue(ResumeOverdue),
}

/// Whether `check` ran out at `monotonic`. Pure.
fn overdue_at(check: ResumeCheck, monotonic: Instant) -> ResumeState {
    match check {
        ResumeCheck::AwaitingAnswer { suspend, fail_at } if monotonic > fail_at => {
            ResumeState::Overdue(ResumeOverdue::NoAnswer {
                suspend,
                bound: fail_at.saturating_duration_since(suspend.seen_at),
            })
        }
        ResumeCheck::AwaitingConfirmation {
            suspend,
            answered_at,
            fail_at,
            ..
        } if monotonic > fail_at => ResumeState::Overdue(ResumeOverdue::NotConfirmed {
            suspend,
            bound: fail_at.saturating_duration_since(answered_at),
        }),
        ResumeCheck::Idle
        | ResumeCheck::AwaitingAnswer { .. }
        | ResumeCheck::AwaitingConfirmation { .. } => ResumeState::InTime,
    }
}

/// Log a suspend that a watch saw, and the check it armed: at error level
/// when the boot-clock time since the coverage is past the window.
fn log_suspend(suspend: SeenSuspend, answer_by: Instant, bounds: ResumeBounds) {
    let answer_s = answer_by
        .saturating_duration_since(suspend.seen_at)
        .as_secs_f64();
    let line = format!(
        "the host was suspended for {:.1}s, with {:.1}s of boot-clock time since the last \
         covered runner heartbeat pass (window {:.1}s); a pass runs now, and the worker fails \
         closed unless a pass that started after the resume gets an answer within {answer_s:.1}s \
         and the claim states of its misses are read within {:.1}s of it",
        suspend.gap.as_secs_f64(),
        suspend.boot_uncovered.as_secs_f64(),
        suspend.window.as_secs_f64(),
        bounds.read.as_secs_f64(),
    );
    match suspend.boot_uncovered > suspend.window {
        true => tracing::error!(suspended_s = suspend.gap.as_secs_f64(), "{line}"),
        false => tracing::warn!(suspended_s = suspend.gap.as_secs_f64(), "{line}"),
    }
}

#[cfg(test)]
mod tests;
