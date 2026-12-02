//! The suspend watch with scripted clocks: one test per outcome of the
//! clock comparison, the suspend count, each stage of the resume check (with
//! the ring after a failed claim-state read) and the boot-clock reading; the watchdog on real time with a scripted boot
//! clock; and the writer's pass at once.

use std::collections::VecDeque;

use futures::FutureExt;
use tokio_util::sync::CancellationToken;

use chrono::Utc;
use uuid::Uuid;

use super::super::{
    end_child, run_beats, run_watch, sleeping_child, test_beat_pool, watch_until_end, AttemptLog,
    BeatSender, DeadWriter, FailClosedCause, FailClosedState, FailClosedStop, LastFailure,
    LiveDispatches, MonotonicOnlyCause, PassAnswer, PassTimes, StaleRunningRecovery, SuspendWatch,
    WatchContext, WatchEnd, FAIL_CLOSED_WINDOW_DIVISOR,
};
use super::*;
use crate::process_exit::ProcessExit;
use crate::worker::executor::supervisor::Spawner;

/// The fail-closed window of the pure tests.
const WINDOW: Duration = Duration::from_secs(10);
/// The answer bound of the pure tests.
const ANSWER: Duration = Duration::from_secs(2);
/// The read bound of the pure tests.
const READ: Duration = Duration::from_secs(3);
/// The boot-clock reading at the first watch of the pure tests.
const BOOTED_FOR: Duration = Duration::from_secs(100);
/// The bounds of a test on real time whose check must run out.
const SHORT_BOUND: Duration = Duration::from_millis(300);
/// The bounds of a test on real time whose check must not run out: far
/// above the time from the ring to the confirmation of the test.
const ROOMY_BOUND: Duration = Duration::from_secs(2);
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

fn bounds() -> ResumeBounds {
    ResumeBounds::fixed(ANSWER, READ)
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

/// A coverage from `covered_at`, whose newest confirmed pass started at
/// `newest_pass_start` and whose newest answer is `newest_answer`. No read
/// of a pass after the newest confirmed one failed.
fn coverage(
    covered_at: Instant,
    newest_pass_start: Instant,
    newest_answer: PassAnswer,
) -> Coverage {
    Coverage {
        covered_at,
        newest_pass_start,
        newest_answer,
        newest_unread_pass_start: newest_pass_start,
        consecutive_failures: 0,
        last_failure: LastFailure::NoFailure,
    }
}

/// The coverage at the start: everything at `origin`.
fn at_start(origin: Instant) -> Coverage {
    coverage(origin, origin, answer(origin, origin))
}

fn answer(started_at: Instant, answered_at: Instant) -> PassAnswer {
    PassAnswer {
        started_at,
        answered_at,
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
/// [`BOOTED_FOR`]), with the bounds of [`bounds`].
fn watch_from(origin: Instant) -> BootClockWatch {
    let first = reading(origin, Duration::ZERO, Duration::ZERO);
    BootClockWatch::start(Box::new(ScriptedClocks(VecDeque::from([first]))), bounds())
        .expect("the first scripted reading reads")
}

fn not_read() -> BootClockUnread {
    BootClockUnread::ReadFailed {
        detail: "Invalid argument (os error 22)".to_owned(),
    }
}

/// The suspend and the answer deadline of a step that must be a pass now.
fn pass_now(step: SuspendStep) -> (SeenSuspend, Instant) {
    match step {
        SuspendStep::PassNow { suspend, answer_by } => (suspend, answer_by),
        other @ (SuspendStep::Quiet
        | SuspendStep::BootClockUnread(_)
        | SuspendStep::PassAgain { .. }
        | SuspendStep::ResumeCheckOverdue(_)) => panic!("expected a pass now, got {other:?}"),
    }
}

/// `covered` with the claim-state read of the pass that started at
/// `started_at` failed.
fn read_failed(covered: &Coverage, started_at: Instant) -> Coverage {
    Coverage {
        newest_unread_pass_start: started_at,
        ..covered.clone()
    }
}

/// Whether the writer of `shared` was rung since the last ring was taken;
/// takes the ring.
fn rung(shared: &SharedCoverage) -> bool {
    shared.pass_now_rung().now_or_never().is_some()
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

/// The answer bound: two beat attempts (`I` + the worst end after a
/// deadline, the connect inside `I`) and the first retry wait. 22.25 s at
/// `I` = 1 s, 80.25 s at 30 s.
#[test]
fn the_answer_bound_is_two_beat_attempts_and_the_first_retry_wait() {
    for interval in [seconds(1), seconds(30)] {
        assert_eq!(
            ResumeBounds::of_interval(interval).answer,
            (interval + CANCELLED_WRITE_END) * RESUME_BEAT_ATTEMPTS + BEAT_RETRY_FIRST_DELAY,
        );
    }
    assert_eq!(ResumeBounds::of_interval(seconds(1)).answer, millis(22_250));
    assert_eq!(
        ResumeBounds::of_interval(seconds(30)).answer,
        millis(80_250)
    );
}

/// The read bound: two claim-state reads, each its checkout wait, its
/// statement bound and the worst end after a deadline. 34 s.
#[test]
fn the_read_bound_is_two_claim_state_reads_with_their_cancel_path() {
    let bounds = ResumeBounds::of_interval(seconds(1));
    assert_eq!(
        bounds.read,
        (RUN_CLAIM_STATES_CHECKOUT_WAIT + RUN_CLAIM_STATES_STATEMENT_BOUND + CANCELLED_WRITE_END)
            * RESUME_CLAIM_READS,
    );
    assert_eq!(bounds.read, seconds(34));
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

/// A boot clock with no first reading gives the monotonic clock only, with
/// the cause (the startup arm on Linux).
#[test]
fn a_first_reading_without_the_boot_clock_watches_the_monotonic_clock_only() {
    let reader = ScriptedClocks(VecDeque::from([ClockReading::BootClockUnread {
        monotonic: Instant::now(),
        cause: not_read(),
    }]));
    match SuspendWatch::from_reader(Box::new(reader), bounds()) {
        SuspendWatch::MonotonicOnly(cause) => {
            assert_eq!(cause, MonotonicOnlyCause::BootClockUnread(not_read()));
        }
        SuspendWatch::BootClock(_) => panic!("an unread first reading starts no boot watch"),
    }
}

#[test]
fn a_watch_without_a_suspend_is_quiet() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    assert_eq!(
        watch.observe(
            reading(origin, seconds(1), Duration::ZERO),
            &at_start(origin),
            WINDOW,
        ),
        SuspendStep::Quiet,
    );
}

/// A suspend within the window arms the check too: an answer by the end of
/// the boot-clock window.
#[test]
fn a_suspend_within_the_window_wants_an_answer_by_the_end_of_the_boot_clock_window() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let (suspend, answer_by) = pass_now(watch.observe(
        reading(origin, seconds(1), seconds(4)),
        &at_start(origin),
        WINDOW,
    ));
    assert_eq!(suspend.gap, seconds(4));
    assert_eq!(suspend.boot_uncovered, seconds(5));
    assert_eq!(answer_by, origin + seconds(1) + seconds(5));
}

/// A suspend that leaves less of the boot-clock window than the answer
/// bound gets the answer bound.
#[test]
fn a_suspend_past_the_window_wants_an_answer_within_the_answer_bound() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let (suspend, answer_by) = pass_now(watch.observe(
        reading(origin, seconds(1), seconds(20)),
        &at_start(origin),
        WINDOW,
    ));
    assert_eq!(suspend.boot_uncovered, seconds(21));
    assert_eq!(answer_by, origin + seconds(1) + ANSWER);
}

#[test]
fn no_answer_by_the_deadline_fails_closed() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let covered = at_start(origin);
    let (suspend, answer_by) =
        pass_now(watch.observe(reading(origin, seconds(1), seconds(20)), &covered, WINDOW));
    assert_eq!(
        watch.observe(
            reading(origin, seconds(1) + ANSWER, seconds(20)),
            &covered,
            WINDOW
        ),
        SuspendStep::Quiet,
    );
    let overdue = ResumeOverdue::NoAnswer {
        suspend,
        bound: answer_by - suspend.seen_at,
    };
    assert_eq!(
        watch.observe(
            reading(origin, seconds(1) + ANSWER + millis(1), seconds(20)),
            &covered,
            WINDOW,
        ),
        SuspendStep::ResumeCheckOverdue(overdue),
    );
    assert!(overdue.describe().contains("suspended for 20.0s"));
    assert!(overdue.describe().contains("got an answer within 2.0s"));
}

/// An answer of a pass that started after the suspend ends the answer
/// stage; its confirmation then has the read bound from the answer.
#[test]
fn an_answer_moves_the_check_to_the_confirmation_stage() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let seen_at = origin + seconds(1);
    let (suspend, _) = pass_now(watch.observe(
        reading(origin, seconds(1), seconds(20)),
        &at_start(origin),
        WINDOW,
    ));
    let answered_at = seen_at + millis(500);
    let answered = coverage(origin, origin, answer(seen_at, answered_at));
    let past_answer_deadline = seconds(1) + ANSWER + millis(1);
    assert_eq!(
        watch.observe(
            reading(origin, past_answer_deadline, seconds(20)),
            &answered,
            WINDOW
        ),
        SuspendStep::Quiet,
    );
    let at_read_deadline = seconds(1) + millis(500) + READ;
    assert_eq!(
        watch.observe(
            reading(origin, at_read_deadline, seconds(20)),
            &answered,
            WINDOW
        ),
        SuspendStep::Quiet,
    );
    let overdue = ResumeOverdue::NotConfirmed {
        suspend,
        bound: READ,
    };
    assert_eq!(
        watch.observe(
            reading(origin, at_read_deadline + millis(1), seconds(20)),
            &answered,
            WINDOW,
        ),
        SuspendStep::ResumeCheckOverdue(overdue),
    );
    assert!(overdue.describe().contains("not read within 3.0s"));
}

/// The claim-state read of the answered pass failed: the watch rings the
/// writer again at once, one time per suspend, with the same confirmation
/// deadline. A pass of that ring confirmed within the read bound of the
/// first answer ends the check.
#[test]
fn a_failed_read_rings_the_writer_again_and_a_second_read_confirms() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let seen_at = origin + seconds(1);
    let (suspend, _) = pass_now(watch.observe(
        reading(origin, seconds(1), seconds(20)),
        &at_start(origin),
        WINDOW,
    ));
    let answered_at = seen_at + millis(500);
    let answered = coverage(origin, origin, answer(seen_at, answered_at));
    assert_eq!(
        watch.observe(
            reading(origin, millis(1_600), seconds(20)),
            &answered,
            WINDOW
        ),
        SuspendStep::Quiet,
    );
    let first_failed = read_failed(&answered, seen_at);
    assert_eq!(
        watch.observe(
            reading(origin, seconds(2), seconds(20)),
            &first_failed,
            WINDOW
        ),
        SuspendStep::PassAgain {
            suspend,
            confirm_by: answered_at + READ,
        },
    );
    let second_failed = read_failed(&answered, seen_at + millis(1_500));
    assert_eq!(
        watch.observe(
            reading(origin, millis(2_500), seconds(20)),
            &second_failed,
            WINDOW
        ),
        SuspendStep::Quiet,
    );
    let rung_start = origin + millis(2_100);
    let confirmed = read_failed(
        &coverage(
            rung_start + millis(40),
            rung_start,
            answer(rung_start, rung_start + millis(40)),
        ),
        seen_at + millis(1_500),
    );
    let at_read_deadline = seconds(1) + millis(500) + READ;
    assert_eq!(
        watch.observe(
            reading(origin, at_read_deadline, seconds(20)),
            &confirmed,
            WINDOW
        ),
        SuspendStep::Quiet,
    );
    assert_eq!(
        watch.observe(
            reading(origin, seconds(60), seconds(20)),
            &confirmed,
            WINDOW
        ),
        SuspendStep::Quiet,
    );
}

/// The ring after a failed read does not move the confirmation deadline:
/// with no confirmed pass after it, the check runs out at the read bound of
/// the first answer.
#[test]
fn a_failed_read_with_no_confirmation_after_the_ring_fails_closed_at_the_read_bound() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let seen_at = origin + seconds(1);
    let (suspend, _) = pass_now(watch.observe(
        reading(origin, seconds(1), seconds(20)),
        &at_start(origin),
        WINDOW,
    ));
    let answered_at = seen_at + millis(500);
    let failed = read_failed(
        &coverage(origin, origin, answer(seen_at, answered_at)),
        seen_at,
    );
    assert!(matches!(
        watch.observe(reading(origin, seconds(2), seconds(20)), &failed, WINDOW),
        SuspendStep::PassAgain { .. },
    ));
    let past_read_deadline = seconds(1) + millis(500) + READ + millis(1);
    assert_eq!(
        watch.observe(
            reading(origin, past_read_deadline, seconds(20)),
            &failed,
            WINDOW
        ),
        SuspendStep::ResumeCheckOverdue(ResumeOverdue::NotConfirmed {
            suspend,
            bound: READ,
        }),
    );
}

/// A failed read of a pass that started before the suspend proves nothing
/// after it: it rings nothing.
#[test]
fn a_failed_read_of_a_pass_started_before_the_suspend_rings_nothing() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let seen_at = origin + seconds(1);
    let _pass_now = watch.observe(
        reading(origin, seconds(1), seconds(20)),
        &at_start(origin),
        WINDOW,
    );
    let failed_before = read_failed(
        &coverage(origin, origin, answer(seen_at, seen_at + millis(500))),
        origin + millis(500),
    );
    assert_eq!(
        watch.observe(
            reading(origin, seconds(2), seconds(20)),
            &failed_before,
            WINDOW
        ),
        SuspendStep::Quiet,
    );
}

/// The watch rings the writer at the suspend, and again, one time, when the
/// claim-state read of the answered pass failed.
#[test]
fn the_watch_rings_the_writer_again_after_a_failed_read() {
    let origin = Instant::now();
    let seen_at = origin + seconds(1);
    let answered = coverage(origin, origin, answer(seen_at, seen_at + millis(500)));
    let failed = read_failed(&answered, seen_at);
    let readings = VecDeque::from([
        reading(origin, Duration::ZERO, Duration::ZERO),
        reading(origin, seconds(1), seconds(20)),
        reading(origin, millis(1_600), seconds(20)),
        reading(origin, seconds(2), seconds(20)),
        reading(origin, millis(2_500), seconds(20)),
    ]);
    let mut watch = BootClockWatch::start(Box::new(ScriptedClocks(readings)), bounds())
        .expect("the first scripted reading reads");
    let shared = SharedCoverage::new(origin);
    for (covered, rings) in [
        (at_start(origin), true),
        (answered, false),
        (failed.clone(), true),
        (failed, false),
    ] {
        watch
            .watch(&shared, &covered, WINDOW)
            .expect("the check has time");
        assert_eq!(rung(&shared), rings, "{covered:?}");
    }
}

/// A pass with no misses is answered and confirmed together: the check
/// ends at once.
#[test]
fn a_pass_answered_and_confirmed_after_the_suspend_ends_the_check() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let seen_at = origin + seconds(1);
    let _pass_now = watch.observe(
        reading(origin, seconds(1), seconds(20)),
        &at_start(origin),
        WINDOW,
    );
    let confirmed = coverage(
        seen_at + millis(40),
        seen_at,
        answer(seen_at, seen_at + millis(40)),
    );
    assert_eq!(
        watch.observe(
            reading(origin, seconds(60), seconds(20)),
            &confirmed,
            WINDOW
        ),
        SuspendStep::Quiet,
    );
}

/// A pass in flight across the suspend may have written its beats before
/// it: its answer after the suspend does not end the answer stage.
#[test]
fn an_answer_from_a_pass_started_before_the_suspend_does_not_move_the_stage() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let seen_at = origin + seconds(1);
    let _pass_now = watch.observe(
        reading(origin, seconds(1), seconds(20)),
        &at_start(origin),
        WINDOW,
    );
    let answered_after = coverage(
        origin,
        origin,
        answer(origin + millis(900), seen_at + millis(40)),
    );
    assert!(matches!(
        watch.observe(
            reading(origin, seconds(1) + ANSWER + millis(1), seconds(20)),
            &answered_after,
            WINDOW,
        ),
        SuspendStep::ResumeCheckOverdue(ResumeOverdue::NoAnswer { .. }),
    ));
}

/// Its confirmation after the suspend does not end the check either.
#[test]
fn a_pass_started_before_the_suspend_does_not_end_the_check() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let seen_at = origin + seconds(1);
    let _pass_now = watch.observe(
        reading(origin, seconds(1), seconds(20)),
        &at_start(origin),
        WINDOW,
    );
    let started_before = origin + millis(900);
    let landed_after = coverage(
        seen_at + millis(40),
        started_before,
        answer(started_before, seen_at + millis(40)),
    );
    assert!(matches!(
        watch.observe(
            reading(origin, seconds(1) + ANSWER + millis(1), seconds(20)),
            &landed_after,
            WINDOW,
        ),
        SuspendStep::ResumeCheckOverdue(_),
    ));
}

/// Suspends add up while no confirmed pass started after them.
#[test]
fn suspends_add_up_while_no_pass_started_after_them() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let covered = at_start(origin);
    let (first, _) =
        pass_now(watch.observe(reading(origin, seconds(1), seconds(6)), &covered, WINDOW));
    assert_eq!(first.boot_uncovered, seconds(7));
    let (second, _) =
        pass_now(watch.observe(reading(origin, seconds(2), seconds(12)), &covered, WINDOW));
    assert_eq!(second.gap, seconds(6));
    assert_eq!(second.boot_uncovered, seconds(14));
}

#[test]
fn a_pass_started_after_the_last_suspend_restarts_the_count() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let _first = watch.observe(
        reading(origin, seconds(1), seconds(6)),
        &at_start(origin),
        WINDOW,
    );
    let started_after = origin + millis(1_500);
    let moved = coverage(
        started_after,
        started_after,
        answer(started_after, started_after),
    );
    assert_eq!(
        watch.observe(reading(origin, seconds(2), seconds(6)), &moved, WINDOW),
        SuspendStep::Quiet,
    );
    let (second, _) =
        pass_now(watch.observe(reading(origin, seconds(3), seconds(12)), &moved, WINDOW));
    assert_eq!(second.boot_uncovered, millis(7_500));
}

/// A pass that started before the suspend and was confirmed after it
/// moves the coverage, and keeps the suspend in the count: its beats may
/// predate the suspend.
#[test]
fn a_pass_started_before_a_suspend_and_confirmed_after_it_keeps_the_suspend_in_the_count() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let _first = watch.observe(
        reading(origin, seconds(1), seconds(6)),
        &at_start(origin),
        WINDOW,
    );
    let started_before = origin + millis(500);
    let landed_after = origin + millis(1_040);
    let straddled = coverage(
        landed_after,
        started_before,
        answer(started_before, landed_after),
    );
    let (second, _) =
        pass_now(watch.observe(reading(origin, seconds(2), seconds(12)), &straddled, WINDOW));
    assert_eq!(second.boot_uncovered, millis(12_960));
}

/// A watch whose boot clock gives no reading compares the next reading with
/// the last one read: a suspend across it is still seen.
#[test]
fn an_unread_boot_clock_keeps_the_last_reading() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let covered = at_start(origin);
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
    let (suspend, _) =
        pass_now(watch.observe(reading(origin, seconds(2), seconds(5)), &covered, WINDOW));
    assert_eq!(suspend.gap, seconds(5));
    assert_eq!(suspend.boot_uncovered, seconds(7));
}

#[test]
fn an_unread_boot_clock_does_not_hide_a_resume_check_that_ran_out() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let covered = at_start(origin);
    let _pass_now = watch.observe(reading(origin, seconds(1), seconds(20)), &covered, WINDOW);
    assert!(matches!(
        watch.observe(
            ClockReading::BootClockUnread {
                monotonic: origin + seconds(1) + ANSWER + millis(1),
                cause: not_read(),
            },
            &covered,
            WINDOW,
        ),
        SuspendStep::ResumeCheckOverdue(_),
    ));
}

/// A second suspend replaces the check: its pass must start after the
/// second suspend, and the deadline counts from it.
#[test]
fn a_newer_suspend_replaces_the_check() {
    let origin = Instant::now();
    let mut watch = watch_from(origin);
    let covered = at_start(origin);
    let _first = watch.observe(reading(origin, seconds(1), seconds(20)), &covered, WINDOW);
    let _second = watch.observe(reading(origin, seconds(2), seconds(40)), &covered, WINDOW);
    let between_start = origin + millis(1_500);
    let between = coverage(origin, between_start, answer(between_start, between_start));
    assert_eq!(
        watch.observe(
            reading(origin, seconds(1) + ANSWER + millis(1), seconds(40)),
            &between,
            WINDOW,
        ),
        SuspendStep::Quiet,
    );
    assert!(matches!(
        watch.observe(
            reading(origin, seconds(2) + ANSWER + millis(1), seconds(40)),
            &between,
            WINDOW,
        ),
        SuspendStep::ResumeCheckOverdue(_),
    ));
}

/// A boot-clock watch whose clocks show a suspend of two long windows at
/// its first watch, with the resume check bounds `bound`.
fn suspended_watch(bound: Duration) -> SuspendWatch {
    // Read 1 is the start; read 2 is the first watch.
    SuspendWatch::from_reader(
        Box::new(RealTimeClocks::suspended_before_read(2, LONG_WINDOW * 2)),
        ResumeBounds::fixed(bound, bound),
    )
}

/// The end of `watch`, awaited at most [`WAIT`]: a watch that does not end
/// fails the test instead of holding it.
async fn watch_end<T>(watch: std::thread::JoinHandle<T>) -> T {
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
/// at once, and fails closed when no pass answers within the bound, long
/// before the monotonic window ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_watch_rings_a_pass_and_fails_closed_when_no_pass_answers() {
    let coverage = SharedCoverage::new(Instant::now());
    let mut suspend_watch = suspended_watch(SHORT_BOUND);
    let (_stop_sender, stop_received) = std::sync::mpsc::channel::<()>();
    let watched = coverage.clone();
    let watch = std::thread::spawn(move || {
        watch_until_end(LONG_WINDOW, &watched, &mut suspend_watch, &stop_received)
    });
    tokio::time::timeout(WAIT, coverage.pass_now_rung())
        .await
        .expect("the watch rings the writer at the suspend");
    let end = watch_end(watch).await;
    assert!(
        matches!(
            end,
            WatchEnd::FailClosed(FailClosedCause::ResumeUnchecked(
                ResumeOverdue::NoAnswer { .. }
            ))
        ),
        "{end:?}",
    );
}

/// A pass that starts after the ring and is answered and confirmed ends the
/// check: the watch runs on until it is stopped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_confirmed_after_the_ring_keeps_the_worker_watching() {
    let coverage = SharedCoverage::new(Instant::now());
    let mut suspend_watch = suspended_watch(ROOMY_BOUND);
    let (stop_sender, stop_received) = std::sync::mpsc::channel::<()>();
    let watched = coverage.clone();
    let watch = std::thread::spawn(move || {
        watch_until_end(LONG_WINDOW, &watched, &mut suspend_watch, &stop_received)
    });
    tokio::time::timeout(WAIT, coverage.pass_now_rung())
        .await
        .expect("the watch rings the writer at the suspend");
    let started_at = Instant::now();
    coverage.record_answered(answer(started_at, started_at));
    coverage.record_confirmed(PassTimes::from_start(started_at));
    tokio::time::sleep(ROOMY_BOUND * 3).await;
    assert!(!watch.is_finished(), "the watch must run on");
    stop_sender.send(()).expect("the watch receiver is alive");
    assert_eq!(watch_end(watch).await, WatchEnd::Stopped);
}

/// The watchdog thread body with a scripted suspend fails the worker closed
/// with a cause that names the suspend.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_check_that_runs_out_fails_the_worker_closed_with_the_suspend_as_cause() {
    let worker_stop = CancellationToken::new();
    let fail_closed_stop = FailClosedStop::new(worker_stop.clone());
    let context = WatchContext {
        stale_running: StaleRunningRecovery::On {
            threshold: LONG_WINDOW * FAIL_CLOSED_WINDOW_DIVISOR as u32,
        },
        interval: LONG_WINDOW,
        coverage: SharedCoverage::new(Instant::now()),
        dead_writer: DeadWriter::default(),
        live: LiveDispatches::default(),
        fail_closed_stop: fail_closed_stop.clone(),
        preceding: crate::worker::liveness::LivenessExitFacts::without_exits_for_test(
            crate::worker::liveness::HeldWork::of_dispatches_for_test(LiveDispatches::default()),
        ),
        exit: ProcessExit::Standard,
    };
    let (stop_sender, stop_received) = std::sync::mpsc::channel::<()>();
    let watch = std::thread::spawn(move || {
        run_watch(&context, || suspended_watch(SHORT_BOUND), &stop_received);
    });
    tokio::time::timeout(WAIT, worker_stop.cancelled())
        .await
        .expect("the watchdog asks the worker to stop");
    stop_sender
        .send(())
        .expect("the watchdog waits for the stop");
    watch_end(watch).await;
    match fail_closed_stop.state() {
        FailClosedState::FailedClosed { cause } => {
            assert!(cause.contains("the host was suspended for"), "{cause}");
            assert!(cause.contains("got an answer within 0.3s"), "{cause}");
        }
        FailClosedState::Watching => panic!("the watchdog did not fail closed"),
    }
}

/// A ring starts a pass at once, not after the beat interval. The registry
/// holds nothing, so the pass touches no database and is answered and
/// confirmed at its start.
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
    assert!(coverage.read().newest_answer.started_at >= rung_at);
}

/// An older answer never replaces a newer one: the answers of two passes
/// can be recorded out of their start order.
#[test]
fn an_older_answer_does_not_replace_a_newer_one() {
    let origin = Instant::now();
    let coverage = SharedCoverage::new(origin);
    let newer = answer(origin + seconds(2), origin + seconds(3));
    coverage.record_answered(newer);
    coverage.record_answered(answer(origin + seconds(1), origin + seconds(4)));
    assert_eq!(coverage.read().newest_answer, newer);
}

/// A beat statement that runs records the answer of its pass at once; a
/// pass whose run missed (no row) is confirmed only by the claim-state
/// read, which no router runs here. Needs the test database.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_that_ran_records_its_answer_before_its_confirmation() {
    let database = crate::test_support::migrated_pool().await;
    let spawner = Spawner::start().expect("the spawner starts");
    let (spawned, child) = sleeping_child(&spawner).await;
    let live = LiveDispatches::default();
    let held = live
        .hold(
            Uuid::new_v4(),
            Utc::now(),
            AttemptLog::FIRST_UNTRACED,
            child,
        )
        .expect("the registry is open");
    // The coverage starts before the ring, so only a pass after it moves
    // the newest answer to the ring or later.
    let coverage = SharedCoverage::new(Instant::now() - seconds(1));
    let cancel = CancellationToken::new();
    let writer = tokio::spawn(run_beats(
        test_beat_pool(database.url()),
        BeatSender {
            worker_id: "suspend-test-worker".to_owned(),
            hostname: "suspend-test-host".to_owned(),
            pid: 7,
        },
        LONG_WINDOW,
        StaleRunningRecovery::On {
            threshold: LONG_WINDOW * FAIL_CLOSED_WINDOW_DIVISOR as u32,
        },
        live.clone(),
        coverage.clone(),
        cancel.clone(),
    ));
    let rung_at = Instant::now();
    coverage.ring_pass_now();
    let answered = tokio::time::timeout(WAIT, async {
        while coverage.read().newest_answer.started_at < rung_at {
            tokio::time::sleep(POLL).await;
        }
    })
    .await;
    let newest_pass_start = coverage.read().newest_pass_start;
    cancel.cancel();
    writer.await.expect("the writer does not panic");
    drop(held);
    end_child(spawner, spawned).await;
    assert!(answered.is_ok(), "the pass got no answer within {WAIT:?}");
    assert!(
        newest_pass_start < rung_at,
        "a pass whose run missed is not confirmed before the read of its claim state",
    );
}

/// The platform's watch: Linux reads the boot clock; another platform reads
/// the monotonic clock only, with its named cause.
#[test]
fn the_platform_watch_reads_the_boot_clock_on_linux_only() {
    let watch = SuspendWatch::of_platform(seconds(1));
    #[cfg(target_os = "linux")]
    assert!(matches!(watch, SuspendWatch::BootClock(_)));
    #[cfg(not(target_os = "linux"))]
    assert!(matches!(
        watch,
        SuspendWatch::MonotonicOnly(MonotonicOnlyCause::NotLinux),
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

/// A direct `CLOCK_BOOTTIME` reading as a duration.
#[cfg(target_os = "linux")]
fn boottime_now() -> Duration {
    let mut spec = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `spec` is a live, writable `timespec`; the call writes only
    // into it.
    let status = unsafe { libc::clock_gettime(libc::CLOCK_BOOTTIME, &mut spec) };
    assert_eq!(status, 0, "CLOCK_BOOTTIME reads");
    boot_instant_of(spec).expect("CLOCK_BOOTTIME is in range").0
}

/// The boot clock is `CLOCK_BOOTTIME`: the id, and a reading between two
/// direct readings of it. The id pin catches `CLOCK_MONOTONIC`, which no
/// reading can tell apart on a host that never suspended; the readings
/// catch `CLOCK_REALTIME`.
#[cfg(target_os = "linux")]
#[test]
fn the_boot_clock_is_clock_boottime() {
    assert_eq!(BOOT_CLOCK, libc::CLOCK_BOOTTIME);
    assert_ne!(BOOT_CLOCK, libc::CLOCK_MONOTONIC);
    let before = boottime_now();
    let read = read_boot_clock().expect("the boot clock reads").0;
    let after = boottime_now();
    assert!(
        before <= read && read <= after,
        "{before:?} <= {read:?} <= {after:?}"
    );
}
