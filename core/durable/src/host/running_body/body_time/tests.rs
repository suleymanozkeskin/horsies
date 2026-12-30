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
    advance(SECOND / 10).await;
    drop(wait);
    assert_eq!(next(&mut limit).await, (LimitStep::Passed, left));
}

#[tokio::test(start_paused = true)]
async fn the_end_of_a_wait_wakes_the_limit() {
    let signal = RunCancelSignal::new();
    let mut limit = limit_of(&signal);
    let left = Duration::from_millis(5);
    advance(LIMIT - left).await;
    let wait = signal.waits_for_its_host();
    let _first = next(&mut limit).await;
    let ends = tokio::spawn(async move {
        tokio::time::sleep(SECOND / 10).await;
        drop(wait);
    });
    assert_eq!(
        next(&mut limit).await,
        (LimitStep::Passed, SECOND / 10 + left)
    );
    ends.await.expect("the wait ends");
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
