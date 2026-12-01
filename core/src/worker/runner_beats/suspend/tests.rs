//! The suspend watch with scripted clocks: one test per outcome of the
//! clock comparison, the resume check and the boot-clock reading, the
//! watchdog loop on real time with a scripted boot clock, and the writer's
//! pass at once.

use std::collections::VecDeque;

use tokio_util::sync::CancellationToken;

use super::super::{
    resume_check_bound, run_beats, test_beat_pool, watch_until_end, BeatSender, LastFailure,
    LiveDispatches, PassTimes, StaleRunningRecovery, SuspendWatch, WatchEnd,
    FAIL_CLOSED_WINDOW_DIVISOR,
};
use super::*;

/// The fail-closed window of the pure tests.
const WINDOW: Duration = Duration::from_secs(10);
/// The resume check bound of the pure tests (a 1 s beat interval).
const BOUND: Duration = Duration::from_secs(21);
/// The boot-clock reading at the first watch of the pure tests.
const BOOTED_FOR: Duration = Duration::from_secs(100);
/// The resume check bound of the tests on real time.
const SHORT_BOUND: Duration = Duration::from_millis(300);
/// A window that no test on real time reaches.
const LONG_WINDOW: Duration = Duration::from_secs(3_600);
/// The longest wait for an event a test on real time expects.
const WAIT: Duration = Duration::from_secs(10);
/// How often a test on real time looks for the event.
const POLL: Duration = Duration::from_millis(10);

fn millis(milliseconds: u64) -> Duration {
    Duration::from_millis(milliseconds)
}

fn seconds(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

/// The clocks `monotonic` after `origin`, with the boot clock at `boot`.
fn clocks_at(origin: Instant, monotonic: Duration, boot: Duration) -> WatchClocks {
    WatchClocks {
        monotonic: origin + monotonic,
        boot: BootInstant::after_boot(boot),
    }
}

/// A reading `monotonic` after `origin` whose boot clock moved with the
/// monotonic clock plus `suspended` since the first watch.
fn reading(origin: Instant, monotonic: Duration, suspended: Duration) -> ClockReading {
    ClockReading::Read(clocks_at(
        origin,
        monotonic,
        BOOTED_FOR + monotonic + suspended,
    ))
}

/// A coverage from `covered_at` whose newest confirmed pass started at
/// `newest_pass_start`.
fn coverage(covered_at: Instant, newest_pass_start: Instant) -> Coverage {
    Coverage {
        covered_at,
        newest_pass_start,
        consecutive_failures: 0,
        last_failure: LastFailure::NoFailure,
    }
}

/// A reader that gives its readings in order.
struct ScriptedClocks(VecDeque<ClockReading>);

impl WatchClockReader for ScriptedClocks {
    fn read(&mut self) -> ClockReading {
        self.0
            .pop_front()
            .expect("a test reads no more clocks than it scripted")
    }
}

/// A watch whose first reading is at `origin` (boot clock at
/// [`BOOTED_FOR`]), with the coverage at `origin` and the bound [`BOUND`].
fn watch_from(origin: Instant) -> BootClockWatch {
    let first = reading(origin, Duration::ZERO, Duration::ZERO);
    BootClockWatch::start(
        Box::new(ScriptedClocks(VecDeque::from([first]))),
        origin,
        BOUND,
    )
    .expect("the first scripted reading reads")
}

fn not_read() -> BootClockUnread {
    BootClockUnread::ReadFailed {
        detail: "Invalid argument (os error 22)".to_owned(),
    }
}

#[test]
fn clocks_that_move_alike_show_no_suspend() {
    let origin = Instant::now();
    let previous = clocks_at(origin, Duration::ZERO, BOOTED_FOR);
    let current = clocks_at(origin, seconds(5), BOOTED_FOR + seconds(5));
    assert_eq!(suspend_seen(previous, current), SuspendSeen::NoSuspend);
}

#[test]
fn a_gap_below_one_watch_interval_is_no_suspend() {
    let origin = Instant::now();
    let previous = clocks_at(origin, Duration::ZERO, BOOTED_FOR);
    let current = clocks_at(
        origin,
        millis(250),
        BOOTED_FOR + millis(250) + WATCH_INTERVAL - Duration::from_nanos(1),
    );
    assert_eq!(suspend_seen(previous, current), SuspendSeen::NoSuspend);
}

#[test]
fn a_gap_of_one_watch_interval_is_a_suspend() {
    let origin = Instant::now();
    let previous = clocks_at(origin, Duration::ZERO, BOOTED_FOR);
    let current = clocks_at(
        origin,
        millis(250),
        BOOTED_FOR + millis(250) + WATCH_INTERVAL,
    );
    assert_eq!(
        suspend_seen(previous, current),
        SuspendSeen::Suspended {
            gap: WATCH_INTERVAL
        },
    );
}

#[test]
fn a_boot_clock_behind_the_monotonic_clock_is_no_suspend() {
    let origin = Instant::now();
    let previous = clocks_at(origin, Duration::ZERO, BOOTED_FOR);
    let current = clocks_at(origin, seconds(5), BOOTED_FOR + seconds(1));
    assert_eq!(suspend_seen(previous, current), SuspendSeen::NoSuspend);
}

/// `BEAT_CONNECT_TIMEOUT` + one beat attempt (`I + E`): 21 s fast, 50 s
/// at default bounds.
#[test]
fn the_resume_check_bound_is_a_connect_and_one_beat_attempt() {
    assert_eq!(resume_check_bound(seconds(1)), seconds(21));
    assert_eq!(resume_check_bound(seconds(30)), seconds(50));
}

#[test]
fn a_boot_clock_reading_is_the_time_since_boot() {
    let spec = libc::timespec {
        tv_sec: 100,
        tv_nsec: 5,
    };
    assert_eq!(
        boot_instant_of(spec),
        Ok(BootInstant::after_boot(Duration::new(100, 5))),
    );
}

#[test]
fn a_boot_clock_reading_out_of_range_is_refused() {
    for (seconds, nanoseconds) in [(-1, 0), (1, -1), (1, 1_000_000_000)] {
        let spec = libc::timespec {
            tv_sec: seconds,
            tv_nsec: nanoseconds,
        };
        assert_eq!(
            boot_instant_of(spec),
            Err(BootClockUnread::OutOfRange {
                seconds,
                nanoseconds
            }),
        );
    }
}

#[test]
fn a_first_reading_without_the_boot_clock_starts_no_watch() {
    let reader = ScriptedClocks(VecDeque::from([ClockReading::BootClockUnread {
        monotonic: Instant::now(),
        cause: not_read(),
    }]));
    assert!(matches!(
        BootClockWatch::start(Box::new(reader), Instant::now(), BOUND),
        Err(BootClockUnread::ReadFailed { .. }),
    ));
}

#[test]
fn a_watch_without_a_suspend_is_quiet() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let covered = coverage(origin, origin);
    assert_eq!(
        watch.observe(
            reading(origin, seconds(1), Duration::ZERO),
            &covered,
            WINDOW
        ),
        SuspendStep::Quiet,
    );
}

/// A suspend that leaves the boot-clock time since the coverage within the
/// window runs a pass and sets no deadline.
#[test]
fn a_suspend_within_the_window_runs_a_pass_with_no_deadline() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let covered = coverage(origin, origin);
    assert_eq!(
        watch.observe(reading(origin, seconds(1), seconds(4)), &covered, WINDOW),
        SuspendStep::PassNow {
            gap: seconds(4),
            boot_uncovered: seconds(5),
            check: ResumeCheck::Idle,
        },
    );
    assert_eq!(
        watch.observe(reading(origin, seconds(60), seconds(4)), &covered, WINDOW),
        SuspendStep::Quiet,
    );
}

/// A suspend past the window runs a pass that must be confirmed within the
/// bound; the watch fails closed just after it.
#[test]
fn a_suspend_past_the_window_gives_its_pass_the_resume_check_bound() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let covered = coverage(origin, origin);
    let seen_at = origin + seconds(1);
    assert_eq!(
        watch.observe(reading(origin, seconds(1), seconds(20)), &covered, WINDOW),
        SuspendStep::PassNow {
            gap: seconds(20),
            boot_uncovered: seconds(21),
            check: ResumeCheck::Pending {
                seen_at,
                fail_at: seen_at + BOUND,
                gap: seconds(20),
                boot_uncovered: seconds(21),
                window: WINDOW,
            },
        },
    );
    assert_eq!(
        watch.observe(
            reading(origin, seconds(1) + BOUND, seconds(20)),
            &covered,
            WINDOW
        ),
        SuspendStep::Quiet,
    );
    let step = watch.observe(
        reading(origin, seconds(1) + BOUND + millis(1), seconds(20)),
        &covered,
        WINDOW,
    );
    let expected = ResumeOverdue {
        gap: seconds(20),
        boot_uncovered: seconds(21),
        window: WINDOW,
        bound: BOUND,
    };
    assert_eq!(step, SuspendStep::ResumeCheckOverdue(expected));
    assert!(expected.describe().contains("suspended for 20.0s"));
    assert!(expected.describe().contains("within 21.0s"));
}

#[test]
fn a_pass_started_after_the_suspend_ends_the_check() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let seen_at = origin + seconds(1);
    let _pass_now = watch.observe(
        reading(origin, seconds(1), seconds(20)),
        &coverage(origin, origin),
        WINDOW,
    );
    let after_the_pass = coverage(seen_at + millis(40), seen_at);
    assert_eq!(
        watch.observe(
            reading(origin, seconds(1) + BOUND + seconds(1), seconds(20)),
            &after_the_pass,
            WINDOW,
        ),
        SuspendStep::Quiet,
    );
}

/// A pass in flight across the suspend may have written its beats before
/// it: its landing after the suspend moves the coverage, but it proves no
/// claim after the suspend.
#[test]
fn a_pass_started_before_the_suspend_does_not_end_the_check() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let seen_at = origin + seconds(1);
    let _pass_now = watch.observe(
        reading(origin, seconds(1), seconds(20)),
        &coverage(origin, origin),
        WINDOW,
    );
    let landed_after = coverage(seen_at + millis(40), origin + millis(900));
    assert!(matches!(
        watch.observe(
            reading(origin, seconds(1) + BOUND + seconds(1), seconds(20)),
            &landed_after,
            WINDOW,
        ),
        SuspendStep::ResumeCheckOverdue(_),
    ));
}

/// Two suspends within the window each add up while the coverage stays.
#[test]
fn suspends_add_up_until_the_coverage_moves() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let covered = coverage(origin, origin);
    assert!(matches!(
        watch.observe(reading(origin, seconds(1), seconds(6)), &covered, WINDOW),
        SuspendStep::PassNow {
            check: ResumeCheck::Idle,
            ..
        },
    ));
    assert!(matches!(
        watch.observe(reading(origin, seconds(2), seconds(12)), &covered, WINDOW),
        SuspendStep::PassNow {
            gap,
            boot_uncovered,
            check: ResumeCheck::Pending { .. },
        } if gap == seconds(6) && boot_uncovered == seconds(14),
    ));
}

#[test]
fn a_coverage_move_drops_the_earlier_suspends() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let _first = watch.observe(
        reading(origin, seconds(1), seconds(6)),
        &coverage(origin, origin),
        WINDOW,
    );
    let moved_at = origin + millis(1_500);
    let moved = coverage(moved_at, moved_at);
    assert_eq!(
        watch.observe(reading(origin, seconds(2), seconds(6)), &moved, WINDOW),
        SuspendStep::Quiet,
    );
    assert_eq!(
        watch.observe(reading(origin, seconds(3), seconds(12)), &moved, WINDOW),
        SuspendStep::PassNow {
            gap: seconds(6),
            boot_uncovered: millis(7_500),
            check: ResumeCheck::Idle,
        },
    );
}

/// The coverage moved and a suspend was seen in the same watch: the watch
/// cannot tell which came first, so it counts the suspend.
#[test]
fn a_suspend_in_the_watch_where_the_coverage_moved_counts() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let moved_at = origin + millis(900);
    assert!(matches!(
        watch.observe(
            reading(origin, seconds(1), seconds(12)),
            &coverage(moved_at, moved_at),
            WINDOW,
        ),
        SuspendStep::PassNow {
            boot_uncovered,
            check: ResumeCheck::Pending { .. },
            ..
        } if boot_uncovered == seconds(12) + millis(100),
    ));
}

/// A watch whose boot clock gives no reading compares the next reading with
/// the last one read: a suspend across it is still seen.
#[test]
fn an_unread_boot_clock_keeps_the_last_reading() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let covered = coverage(origin, origin);
    assert_eq!(
        watch.observe(
            ClockReading::BootClockUnread {
                monotonic: origin + seconds(1),
                cause: not_read(),
            },
            &covered,
            WINDOW,
        ),
        SuspendStep::BootClockUnread(not_read()),
    );
    assert_eq!(
        watch.observe(reading(origin, seconds(2), seconds(5)), &covered, WINDOW),
        SuspendStep::PassNow {
            gap: seconds(5),
            boot_uncovered: seconds(7),
            check: ResumeCheck::Idle,
        },
    );
}

#[test]
fn an_unread_boot_clock_does_not_hide_a_resume_check_that_ran_out() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let covered = coverage(origin, origin);
    let _pass_now = watch.observe(reading(origin, seconds(1), seconds(20)), &covered, WINDOW);
    assert!(matches!(
        watch.observe(
            ClockReading::BootClockUnread {
                monotonic: origin + seconds(1) + BOUND + millis(1),
                cause: not_read(),
            },
            &covered,
            WINDOW,
        ),
        SuspendStep::ResumeCheckOverdue(_),
    ));
}

/// A second suspend past the window replaces the check: its pass must start
/// after the second suspend, and gets the bound from it.
#[test]
fn a_newer_suspend_past_the_window_replaces_the_check() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let covered = coverage(origin, origin);
    let _first = watch.observe(reading(origin, seconds(1), seconds(20)), &covered, WINDOW);
    let _second = watch.observe(reading(origin, seconds(2), seconds(40)), &covered, WINDOW);
    let between = coverage(origin, origin + millis(1_500));
    assert_eq!(
        watch.observe(
            reading(origin, seconds(1) + BOUND + millis(1), seconds(40)),
            &between,
            WINDOW,
        ),
        SuspendStep::Quiet,
    );
    assert!(matches!(
        watch.observe(
            reading(origin, seconds(2) + BOUND + millis(1), seconds(40)),
            &between,
            WINDOW,
        ),
        SuspendStep::ResumeCheckOverdue(_),
    ));
}

/// The coverage of the tests on real time, the boot-clock watch whose
/// clocks show a suspend of two windows at its first watch, and the stop
/// channel of the watch.
fn suspended_watch() -> (
    SharedCoverage,
    SuspendWatch,
    std::sync::mpsc::Sender<()>,
    std::sync::mpsc::Receiver<()>,
) {
    let now = Instant::now();
    let coverage = SharedCoverage::new(now);
    // Read 1 is the start; read 2 is the first watch.
    let clocks = RealTimeClocks::suspended_before_read(2, LONG_WINDOW * 2);
    let watch = BootClockWatch::start(Box::new(clocks), now, SHORT_BOUND)
        .expect("the scripted clocks always read");
    let (stop_sender, stop_received) = std::sync::mpsc::channel::<()>();
    (
        coverage,
        SuspendWatch::BootClock(watch),
        stop_sender,
        stop_received,
    )
}

/// The end of `watch`, awaited at most [`WAIT`]: a watch that does not end
/// fails the test instead of holding it.
async fn watch_end(watch: std::thread::JoinHandle<WatchEnd>) -> WatchEnd {
    let until = Instant::now() + WAIT;
    while !watch.is_finished() {
        assert!(
            Instant::now() < until,
            "the watch did not end within {WAIT:?}"
        );
        tokio::time::sleep(POLL).await;
    }
    watch.join().expect("the watch thread does not panic")
}

/// After a suspend past the window, the watch rings the writer for a pass
/// at once, and fails closed when no pass is confirmed within the bound,
/// long before the monotonic window ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_watch_rings_a_pass_and_fails_closed_when_none_is_confirmed() {
    let (coverage, mut suspend_watch, _stop_sender, stop_received) = suspended_watch();
    let watched = coverage.clone();
    let started = Instant::now();
    let watch = std::thread::spawn(move || {
        watch_until_end(LONG_WINDOW, &watched, &mut suspend_watch, &stop_received)
    });
    tokio::time::timeout(WAIT, coverage.pass_now_rung())
        .await
        .expect("the watch rings the writer at the suspend");
    let end = watch_end(watch).await;
    assert!(matches!(end, WatchEnd::ResumeUnchecked(_)), "{end:?}");
    assert!(started.elapsed() < WAIT);
}

/// A pass that starts after the ring and is confirmed ends the check: the
/// watch runs on until it is stopped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_confirmed_after_the_ring_keeps_the_worker_watching() {
    let (coverage, mut suspend_watch, stop_sender, stop_received) = suspended_watch();
    let watched = coverage.clone();
    let watch = std::thread::spawn(move || {
        watch_until_end(LONG_WINDOW, &watched, &mut suspend_watch, &stop_received)
    });
    tokio::time::timeout(WAIT, coverage.pass_now_rung())
        .await
        .expect("the watch rings the writer at the suspend");
    coverage.record_confirmed(PassTimes::from_start(Instant::now()));
    tokio::time::sleep(SHORT_BOUND * 3).await;
    assert!(!watch.is_finished(), "the watch must run on");
    stop_sender.send(()).expect("the watch receiver is alive");
    assert_eq!(watch_end(watch).await, WatchEnd::Stopped);
}

/// A ring starts a pass at once, not after the beat interval. The registry
/// holds nothing, so the pass touches no database.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rung_pass_runs_at_once() {
    let interval = LONG_WINDOW;
    // The coverage starts before the ring, so only a pass after it moves
    // the newest pass start to the ring or later.
    let coverage = SharedCoverage::new(Instant::now() - seconds(1));
    let cancel = CancellationToken::new();
    let writer = tokio::spawn(run_beats(
        test_beat_pool("postgresql://horsies@127.0.0.1:1/horsies"),
        BeatSender {
            worker_id: "suspend-test-worker".to_owned(),
            hostname: "suspend-test-host".to_owned(),
            pid: 7,
        },
        interval,
        StaleRunningRecovery::On {
            threshold: LONG_WINDOW * FAIL_CLOSED_WINDOW_DIVISOR as u32,
        },
        LiveDispatches::default(),
        coverage.clone(),
        cancel.clone(),
    ));
    let rung_at = Instant::now();
    coverage.ring_pass_now();
    let ran = tokio::time::timeout(WAIT, async {
        while coverage.read().newest_pass_start < rung_at {
            tokio::time::sleep(POLL).await;
        }
    })
    .await;
    cancel.cancel();
    writer.await.expect("the writer does not panic");
    assert!(ran.is_ok(), "the rung pass did not run within {WAIT:?}");
}

/// The platform's watch: Linux reads the boot clock; another platform reads
/// the monotonic clock only, with its named cause.
#[test]
fn the_platform_watch_reads_the_boot_clock_on_linux_only() {
    let watch = SuspendWatch::of_platform(Instant::now(), BOUND);
    #[cfg(target_os = "linux")]
    assert!(matches!(watch, SuspendWatch::BootClock(_)));
    #[cfg(not(target_os = "linux"))]
    assert!(matches!(
        watch,
        SuspendWatch::MonotonicOnly(super::super::MonotonicOnlyCause::NotLinux),
    ));
}

/// The system clocks of Linux: two readings in a row show no suspend.
#[cfg(target_os = "linux")]
#[test]
fn the_system_clocks_read_both_clocks() {
    let mut clocks = SystemClocks;
    let first = match clocks.read() {
        ClockReading::Read(clocks) => clocks,
        unread @ ClockReading::BootClockUnread { .. } => panic!("{unread:?}"),
    };
    let second = match clocks.read() {
        ClockReading::Read(clocks) => clocks,
        unread @ ClockReading::BootClockUnread { .. } => panic!("{unread:?}"),
    };
    assert_eq!(suspend_seen(first, second), SuspendSeen::NoSuspend);
}
