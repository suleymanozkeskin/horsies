//! The limit on a clock that the test moves.

use std::time::Duration;

use tokio::time::{advance, timeout, Instant};

use super::{BodyTimeLimit, LimitStep, HOST_WAIT_REPORT_INTERVAL};
use crate::host::running_body::host_seat::HostSeatReport;
use crate::host::running_body::run_work::RunCancelSignal;

const LIMIT: Duration = Duration::from_secs(10);
const SECOND: Duration = Duration::from_secs(1);

fn limit_of(signal: &RunCancelSignal) -> BodyTimeLimit {
    BodyTimeLimit::new(signal.clone(), LIMIT, Instant::now())
}

/// The next step, and how long it took.
async fn next(limit: &mut BodyTimeLimit) -> (LimitStep, Duration) {
    let begun = Instant::now();
    let step = limit.next().await;
    (step, begun.elapsed())
}

#[tokio::test(start_paused = true)]
async fn a_body_that_never_waits_has_its_timeout() {
    let signal = RunCancelSignal::new();
    let mut limit = limit_of(&signal);
    assert_eq!(next(&mut limit).await, (LimitStep::Passed, LIMIT));
}

#[tokio::test(start_paused = true)]
async fn a_wait_before_the_begin_does_not_count() {
    let signal = RunCancelSignal::new();
    let mut limit = limit_of(&signal);
    let wait = signal.waits_for_its_host();
    advance(3 * SECOND).await;
    drop(wait);
    assert_eq!(
        next(&mut limit).await,
        (LimitStep::Moves { left: 3 * SECOND }, 7 * SECOND)
    );
    assert_eq!(next(&mut limit).await, (LimitStep::Passed, 3 * SECOND));
}

#[tokio::test(start_paused = true)]
async fn a_body_that_has_not_begun_never_times_out_and_is_reported_again() {
    let signal = RunCancelSignal::new();
    let mut limit = limit_of(&signal);
    let wait = signal.waits_for_its_host();
    for _ in 0..5 {
        assert_eq!(
            next(&mut limit).await,
            (LimitStep::Moves { left: LIMIT }, LIMIT)
        );
    }
    drop(wait);
    assert_eq!(next(&mut limit).await, (LimitStep::Passed, LIMIT));
}

#[tokio::test(start_paused = true)]
async fn a_body_with_little_time_left_is_reported_once_for_each_interval() {
    let signal = RunCancelSignal::new();
    let mut limit = limit_of(&signal);
    let left = Duration::from_millis(5);
    advance(LIMIT - left).await;
    let wait = signal.waits_for_its_host();
    let (first, _) = next(&mut limit).await;
    assert_eq!(first, LimitStep::Moves { left });
    for _ in 0..3 {
        assert_eq!(
            next(&mut limit).await,
            (LimitStep::Moves { left }, HOST_WAIT_REPORT_INTERVAL)
        );
    }
    drop(wait);
    // The end of the wait wakes nobody: the limit passes at its next look.
    let (last, after) = next(&mut limit).await;
    assert_eq!(last, LimitStep::Passed);
    assert!(after <= HOST_WAIT_REPORT_INTERVAL, "{after:?}");
}

/// A body that had not begun has its whole timeout from the end of its wait, not
/// more, at whatever moment between two looks the wait ends.
#[tokio::test(start_paused = true)]
async fn the_limit_of_a_body_that_waited_for_its_begin_passes_on_time() {
    for tenths in [1_u32, 9, 10, 11, 25] {
        let signal = RunCancelSignal::new();
        let begun = Instant::now();
        let mut limit = limit_of(&signal);
        let wait = signal.waits_for_its_host();
        let waited = LIMIT * tenths / 10;
        let ends = tokio::spawn(async move {
            tokio::time::sleep(waited).await;
            drop(wait);
        });
        while let LimitStep::Moves { left } = limit.next().await {
            assert!(left <= LIMIT, "{left:?}");
        }
        assert_eq!(begun.elapsed(), waited + LIMIT, "{tenths} tenths");
        ends.await.expect("the wait ends");
    }
}

/// The wait of a Rust body ends on the thread that then polls the body. The body
/// holds that thread, and its limit passes all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_holds_the_thread_on_which_its_wait_ended_meets_its_timeout() {
    const TIMEOUT: Duration = Duration::from_millis(100);
    let seat = tokio::spawn(async {
        let signal = RunCancelSignal::new();
        let begun = Instant::now();
        let mut limit = BodyTimeLimit::new(signal.clone(), TIMEOUT, begun);
        let wait = signal.waits_for_its_host();
        let body = tokio::spawn(async move {
            drop(wait);
            std::thread::sleep(TIMEOUT * 10);
        });
        while limit.next().await != LimitStep::Passed {}
        let passed_after = begun.elapsed();
        body.await.expect("the body ends");
        passed_after
    });
    let passed_after = seat.await.expect("the seat ends");
    assert!(passed_after < TIMEOUT * 8, "{passed_after:?}");
}

/// The wait ends while the limit, which is due, waits for the record of the waits. The end is
/// later than the look of the limit began, and the body still has at most its timeout left.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_wait_that_ends_during_a_look_leaves_at_most_the_timeout() {
    const TIMEOUT: Duration = Duration::from_millis(20);
    let signal = RunCancelSignal::new();
    let mut limit = BodyTimeLimit::new(signal.clone(), TIMEOUT, Instant::now());
    let wait = signal.waits_for_its_host();
    tokio::time::sleep(TIMEOUT * 2).await;
    let look = {
        let mut waits = signal.host_waits().waits.lock().expect("the record");
        let look = tokio::spawn(async move { limit.next().await });
        // Long enough for the look to reach the record that this test holds.
        std::thread::sleep(TIMEOUT * 10);
        waits.end(Instant::now());
        look
    };
    // The record of this wait ended above, so its drop must not end it again.
    std::mem::forget(wait);
    let LimitStep::Moves { left } = look.await.expect("the look") else {
        panic!("the body did not have its timeout yet")
    };
    assert!(left <= TIMEOUT, "{left:?}");
}

#[tokio::test(start_paused = true)]
async fn two_waits_at_the_same_time_count_once() {
    let signal = RunCancelSignal::new();
    let mut limit = limit_of(&signal);
    let first = signal.waits_for_its_host();
    advance(SECOND).await;
    let second = signal.waits_for_its_host();
    advance(SECOND).await;
    drop(first);
    advance(SECOND).await;
    drop(second);
    assert_eq!(
        next(&mut limit).await,
        (LimitStep::Moves { left: 3 * SECOND }, 7 * SECOND)
    );
}

#[tokio::test(start_paused = true)]
async fn the_time_counts_from_the_word_that_a_seat_is_ready() {
    let signal = RunCancelSignal::new();
    let mut limit = limit_of(&signal);
    signal.note_host_seat(HostSeatReport::Starting);
    assert!(timeout(4 * LIMIT, limit.next()).await.is_err());
    signal.note_host_seat(HostSeatReport::Ready);
    assert_eq!(next(&mut limit).await, (LimitStep::Passed, LIMIT));
}
