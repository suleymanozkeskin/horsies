//! Unit tests for host suspend detection (`WatchClocks`, `SuspendLedger`,
//! `BootClockWatch`, `SuspendWatch`).

use std::collections::VecDeque;

use super::*;

const GAP_FLOOR: Duration = Duration::from_millis(100);
const BOOTED_FOR: Duration = Duration::from_secs(100);

fn ms(value: u64) -> Duration {
    Duration::from_millis(value)
}

fn secs(value: u64) -> Duration {
    Duration::from_secs(value)
}

fn clocks_at(origin: Instant, monotonic: Duration, boot: Duration) -> WatchClocks {
    WatchClocks {
        monotonic: origin + monotonic,
        boot: BootInstant::after_boot(boot),
    }
}

fn reading(origin: Instant, monotonic: Duration, suspended: Duration) -> ClockReading {
    ClockReading::Read(clocks_at(
        origin,
        monotonic,
        BOOTED_FOR + monotonic + suspended,
    ))
}

struct ScriptedClocks(VecDeque<ClockReading>);

impl WatchClockReader for ScriptedClocks {
    fn read(&mut self) -> ClockReading {
        self.0
            .pop_front()
            .expect("test reads no more clocks than scripted")
    }
}

fn watch_from(origin: Instant) -> BootClockWatch {
    let first = reading(origin, Duration::ZERO, Duration::ZERO);
    BootClockWatch::start(Box::new(ScriptedClocks(VecDeque::from([first]))), GAP_FLOOR)
        .expect("first scripted reading succeeds")
}

fn unread_error() -> BootClockUnread {
    BootClockUnread::ReadFailed {
        detail: "Invalid argument (os error 22)".to_owned(),
    }
}

#[test]
fn clocks_moving_in_lockstep_report_no_suspend() {
    let origin = Instant::now();
    let prev = clocks_at(origin, Duration::ZERO, BOOTED_FOR);
    let curr = clocks_at(origin, secs(5), BOOTED_FOR + secs(5));
    assert_eq!(suspend_seen(prev, curr, GAP_FLOOR), SuspendSeen::NoSuspend);
}

#[test]
fn gap_below_floor_reports_no_suspend_and_at_floor_reports_suspend() {
    let origin = Instant::now();
    let prev = clocks_at(origin, Duration::ZERO, BOOTED_FOR);
    let just_below = clocks_at(
        origin,
        ms(100),
        BOOTED_FOR + ms(100) + GAP_FLOOR - Duration::from_nanos(1),
    );
    assert_eq!(
        suspend_seen(prev, just_below, GAP_FLOOR),
        SuspendSeen::NoSuspend
    );

    let at_floor = clocks_at(origin, ms(100), BOOTED_FOR + ms(100) + GAP_FLOOR);
    assert_eq!(
        suspend_seen(prev, at_floor, GAP_FLOOR),
        SuspendSeen::Suspended { gap: GAP_FLOOR }
    );
}

#[test]
fn boot_clock_behind_monotonic_reports_no_suspend() {
    let origin = Instant::now();
    let prev = clocks_at(origin, Duration::ZERO, BOOTED_FOR);
    let curr = clocks_at(origin, secs(5), BOOTED_FOR + secs(1));
    assert_eq!(suspend_seen(prev, curr, GAP_FLOOR), SuspendSeen::NoSuspend);
}

#[test]
fn boot_instant_validates_timespec_bounds() {
    assert_eq!(
        boot_instant_of(libc::timespec {
            tv_sec: 100,
            tv_nsec: 5,
        }),
        Ok(BootInstant::after_boot(Duration::new(100, 5))),
    );
    for (seconds, nanoseconds) in [(-1, 0), (1, -1), (1, 1_000_000_000)] {
        assert_eq!(
            boot_instant_of(libc::timespec {
                tv_sec: seconds,
                tv_nsec: nanoseconds,
            }),
            Err(BootClockUnread::OutOfRange {
                seconds,
                nanoseconds,
            })
        );
    }
}

#[test]
fn failed_initial_boot_clock_read_falls_back_to_monotonic_only() {
    let reader = ScriptedClocks(VecDeque::from([ClockReading::BootClockUnread {
        monotonic: Instant::now(),
        cause: unread_error(),
    }]));
    match SuspendWatch::from_reader(Box::new(reader), GAP_FLOOR) {
        SuspendWatch::MonotonicOnly(cause) => {
            assert_eq!(cause, MonotonicOnlyCause::BootClockUnread(unread_error()));
        }
        SuspendWatch::BootClock(_) => panic!("unread initial clock must not start boot watch"),
    }
}

#[test]
fn suspend_gaps_accumulate_until_a_beat_sent_after_suspend_commits() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);

    // First suspend of 6s while last beat was at origin.
    let obs1 = watch.observe_reading(reading(origin, secs(1), secs(6)), origin);
    assert_eq!(
        obs1,
        SuspendObservation::Suspended {
            now: origin + secs(1),
            gap: secs(6),
            monotonic_elapsed: secs(1),
            accumulated_suspend: secs(6),
            effective_elapsed: secs(7),
        }
    );

    // Second suspend of 4s with still no beat after origin -> total suspended = 10s.
    let obs2 = watch.observe_reading(reading(origin, secs(2), secs(10)), origin);
    assert_eq!(
        obs2,
        SuspendObservation::Suspended {
            now: origin + secs(2),
            gap: secs(4),
            monotonic_elapsed: secs(2),
            accumulated_suspend: secs(10),
            effective_elapsed: secs(12),
        }
    );

    // Beat sent before the second suspend (at +1.5s) does NOT clear the ledger.
    let obs3 = watch.observe_reading(reading(origin, secs(3), secs(10)), origin + ms(1_500));
    assert_eq!(obs3.accumulated_suspend(), secs(10));
    assert_eq!(obs3.effective_elapsed(), ms(11_500));

    // Beat sent strictly after the second suspend (at +2.5s) resets accumulated suspend to 0.
    let obs4 = watch.observe_reading(reading(origin, secs(4), secs(10)), origin + ms(2_500));
    assert_eq!(
        obs4,
        SuspendObservation::Quiet {
            now: origin + secs(4),
            monotonic_elapsed: ms(1_500),
            accumulated_suspend: Duration::ZERO,
            effective_elapsed: ms(1_500),
        }
    );
}

#[test]
fn unread_boot_clock_preserves_previous_reading_so_suspend_across_it_is_detected() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);

    let obs1 = watch.observe_reading(
        ClockReading::BootClockUnread {
            monotonic: origin + secs(1),
            cause: unread_error(),
        },
        origin,
    );
    assert!(matches!(obs1, SuspendObservation::BootClockUnread { .. }));

    let obs2 = watch.observe_reading(reading(origin, secs(2), secs(5)), origin);
    assert_eq!(
        obs2,
        SuspendObservation::Suspended {
            now: origin + secs(2),
            gap: secs(5),
            monotonic_elapsed: secs(2),
            accumulated_suspend: secs(5),
            effective_elapsed: secs(7),
        }
    );
}
