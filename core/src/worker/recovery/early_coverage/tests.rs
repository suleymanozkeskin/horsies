//! The spacing of the early coverage pass (pure).

use std::time::Duration;

use tokio::time::Instant;

use super::*;

const FIRST: Duration = EARLY_COVERAGE_FIRST_SPACING;
const LONGEST: Duration = Duration::from_secs(60);

fn seconds(count: u64) -> Duration {
    Duration::from_secs(count)
}

/// Requests from `from` to before `due`, one per second, as a refusal that
/// every end write meets: each answers the same due time.
fn requests_every_second_until(spacing: &mut EarlyCoverageSpacing, from: Instant, due: Instant) {
    let mut at = from + seconds(1);
    while at < due {
        assert_eq!(spacing.request(at), due);
        at += seconds(1);
    }
}

/// The first request is due at once.
#[test]
fn the_first_request_is_due_at_once() {
    let start = Instant::now();
    let mut spacing = EarlyCoverageSpacing::new(LONGEST);

    assert_eq!(spacing.due(), EarlyPassDue::NotRequested);
    assert_eq!(spacing.request(start), start);
    assert_eq!(spacing.due(), EarlyPassDue::At(start));
    assert_eq!(spacing.spacing(), FIRST);
}

/// A request inside the spacing after a pass is due at the end of the
/// spacing, and more requests in it do not move that time: one pass for all
/// of them.
#[test]
fn requests_inside_the_spacing_are_due_once_at_its_end() {
    let start = Instant::now();
    let mut spacing = EarlyCoverageSpacing::new(LONGEST);
    let _due: Instant = spacing.request(start);
    spacing.pass_ended(start, CoveragePassVerdict::Ensured);
    assert_eq!(spacing.due(), EarlyPassDue::NotRequested);

    // The first request within the spacing doubles it: the pass did not
    // clear the cause.
    let due = spacing.request(start + Duration::from_millis(500));
    assert_eq!(spacing.spacing(), FIRST * 2);
    assert_eq!(due, start + FIRST * 2);
    for request in 1..50_u64 {
        let later = spacing.request(start + Duration::from_millis(500 + request * 10));
        assert_eq!(later, start + FIRST * 2);
    }
    assert_eq!(spacing.spacing(), FIRST * 2, "one doubling per pass");
    assert_eq!(spacing.due(), EarlyPassDue::At(start + FIRST * 2));
}

/// A pass that does not end `Ensured` doubles the spacing.
#[test]
fn a_pass_that_does_not_end_ensured_doubles_the_spacing() {
    let start = Instant::now();
    let mut spacing = EarlyCoverageSpacing::new(LONGEST);
    let _due: Instant = spacing.request(start);
    spacing.pass_ended(start, CoveragePassVerdict::NotEnsured);

    assert_eq!(spacing.spacing(), FIRST * 2);
    // The request after it does not double again for the same pass.
    assert_eq!(spacing.request(start + seconds(1)), start + FIRST * 2);
    assert_eq!(spacing.spacing(), FIRST * 2);
}

/// Requests that continue after each pass, `Ensured` or not, double the
/// spacing up to the maintenance interval, and it stays there: an `Ensured`
/// pass does not set it back.
#[test]
fn requests_that_outlast_ensured_passes_double_the_spacing_to_the_interval() {
    let start = Instant::now();
    let mut spacing = EarlyCoverageSpacing::new(LONGEST);
    let mut now = start;
    let _due: Instant = spacing.request(now);
    let mut spacings = Vec::new();
    for _pass in 0..8 {
        spacing.pass_ended(now, CoveragePassVerdict::Ensured);
        let first = now + Duration::from_millis(100);
        let due = spacing.request(first);
        spacings.push(spacing.spacing());
        assert_eq!(due, now + spacing.spacing());
        requests_every_second_until(&mut spacing, first, due);
        now = due;
    }
    assert_eq!(
        spacings,
        [
            seconds(10),
            seconds(20),
            seconds(40),
            LONGEST,
            LONGEST,
            LONGEST,
            LONGEST,
            LONGEST
        ]
    );
}

/// After one full spacing with no request, the next request sets the
/// spacing back to the first spacing, and it is due at once.
#[test]
fn a_quiet_spacing_sets_the_spacing_back() {
    let start = Instant::now();
    let mut spacing = EarlyCoverageSpacing::new(LONGEST);
    let _due: Instant = spacing.request(start);
    spacing.pass_ended(start, CoveragePassVerdict::NotEnsured);
    let due = spacing.request(start + seconds(1));
    spacing.pass_ended(due, CoveragePassVerdict::Ensured);
    assert_eq!(spacing.spacing(), FIRST * 2);

    // A request one spacing (10 s) after the last request, and past the
    // spacing after the last pass.
    let quiet = start + seconds(1) + FIRST * 2 + seconds(10);
    assert_eq!(spacing.request(quiet), quiet);
    assert_eq!(spacing.spacing(), FIRST);
}

/// An `Ensured` pass alone does not set the spacing back: only a quiet
/// spacing does.
#[test]
fn an_ensured_pass_does_not_set_the_spacing_back() {
    let start = Instant::now();
    let mut spacing = EarlyCoverageSpacing::new(LONGEST);
    let _due: Instant = spacing.request(start);
    spacing.pass_ended(start, CoveragePassVerdict::NotEnsured);
    let due = spacing.request(start + seconds(1));
    spacing.pass_ended(due, CoveragePassVerdict::Ensured);

    assert_eq!(spacing.spacing(), FIRST * 2);
}

/// The spacing never passes the maintenance interval, and an interval
/// shorter than the first spacing keeps the first spacing.
#[test]
fn the_spacing_stops_at_the_maintenance_interval() {
    let start = Instant::now();
    let mut spacing = EarlyCoverageSpacing::new(LONGEST);
    let mut now = start;
    for _pass in 0..20 {
        let due = spacing.request(now);
        requests_every_second_until(&mut spacing, now, due);
        spacing.pass_ended(due, CoveragePassVerdict::NotEnsured);
        now = due + Duration::from_millis(1);
    }
    assert_eq!(spacing.spacing(), LONGEST);

    let mut short = EarlyCoverageSpacing::new(seconds(1));
    let _due: Instant = short.request(start);
    short.pass_ended(start, CoveragePassVerdict::NotEnsured);
    assert_eq!(short.spacing(), FIRST);
}

/// The wake stores one request for every request before the read.
#[tokio::test]
async fn the_wake_stores_one_request() {
    let wake = EarlyCoverageWake::new();
    let read = || tokio::time::timeout(Duration::ZERO, wake.requested());

    assert!(read().await.is_err(), "no request yet");
    for _request in 0..50 {
        wake.request();
    }
    assert!(read().await.is_ok(), "the stored request");
    assert!(read().await.is_err(), "one request for all of them");
}
