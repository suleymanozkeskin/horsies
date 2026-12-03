//! The waiting task names of a worker: a name reports its wait once when
//! it starts, a name that runs elsewhere or nowhere ends its wait, a held
//! name leaves at the end of its grace, and the list is bounded.

use std::time::Duration;

use chrono::{DateTime, TimeDelta, TimeZone, Utc};
use tokio::time::Instant;

use super::*;

const ONE_MINUTE_GRACE: NoCapableWorkerGraceMs = NoCapableWorkerGraceMs::from_constant(60_000);

fn mark() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 3, 9, 0, 0)
        .single()
        .expect("a valid test instant")
}

fn waits(name: &str, since: DateTime<Utc>) -> (String, NameAnswer) {
    (
        name.to_owned(),
        NameAnswer::AwaitingCapableWorker(NameWait {
            queue: "q".to_owned(),
            since,
        }),
    )
}

fn started(name: &str, grace_left: Duration) -> WaitStarted {
    WaitStarted {
        task_name: name.to_owned(),
        queue: "q".to_owned(),
        since: mark(),
        grace_left,
    }
}

fn names(learned: &WaitsLearned) -> Vec<String> {
    learned
        .started
        .iter()
        .map(|started| started.task_name.clone())
        .collect()
}

/// The first wait of a name is reported once, with its queue, its mark and
/// the grace left by the worker clock; later passes that answer the same
/// wait report nothing.
#[test]
fn a_name_reports_its_wait_once_when_it_starts() {
    let start = Instant::now();
    let mut list = NameWaits::new(ONE_MINUTE_GRACE);
    let ten_seconds_later = mark() + TimeDelta::seconds(10);

    let first = list.learn(&[waits("new_name", mark())], start, ten_seconds_later);
    let second = list.learn(
        &[waits("new_name", mark())],
        start + Duration::from_secs(30),
        ten_seconds_later + TimeDelta::seconds(30),
    );

    assert_eq!(
        first,
        WaitsLearned {
            started: vec![started("new_name", Duration::from_secs(50))],
            not_held: 0,
        }
    );
    assert!(second.started.is_empty(), "{second:?}");
}

/// A name that a pass answers as running elsewhere, or as running nowhere,
/// ends its wait: its next wait is reported again.
#[test]
fn a_name_that_runs_elsewhere_or_nowhere_ends_its_wait() {
    let start = Instant::now();
    for end in [NameAnswer::RunsElsewhere, NameAnswer::RunsNowhere] {
        let mut list = NameWaits::new(ONE_MINUTE_GRACE);
        let _first = list.learn(&[waits("new_name", mark())], start, mark());

        let ended = list.learn(&[("new_name".to_owned(), end.clone())], start, mark());
        let again = list.learn(&[waits("new_name", mark())], start, mark());

        assert!(ended.started.is_empty(), "{end:?}: {ended:?}");
        assert_eq!(names(&again), vec!["new_name".to_owned()], "{end:?}");
    }
}

/// A held name leaves the list at the end of its grace on the monotonic
/// clock, and not before: a wait after that is reported again.
#[test]
fn a_held_name_leaves_at_the_end_of_its_grace() {
    let start = Instant::now();
    let mut list = NameWaits::new(ONE_MINUTE_GRACE);
    let _first = list.learn(&[waits("new_name", mark())], start, mark());

    let before_end = list.learn(
        &[waits("new_name", mark())],
        start + Duration::from_secs(60) - Duration::from_millis(1),
        mark(),
    );
    let at_end = list.learn(
        &[waits("new_name", mark())],
        start + Duration::from_secs(60),
        mark(),
    );

    assert!(before_end.started.is_empty(), "{before_end:?}");
    assert_eq!(names(&at_end), vec!["new_name".to_owned()]);
}

/// The grace left is the grace minus the time since the mark: the full
/// grace for a mark later than the worker clock, 0 for a mark older than
/// the grace.
#[test]
fn the_grace_left_is_the_grace_minus_the_time_since_the_mark() {
    let start = Instant::now();
    let cases = [
        (TimeDelta::seconds(-5), Duration::from_secs(60)),
        (TimeDelta::zero(), Duration::from_secs(60)),
        (TimeDelta::seconds(45), Duration::from_secs(15)),
        (TimeDelta::seconds(90), Duration::ZERO),
    ];
    for (waited, grace_left) in cases {
        let mut list = NameWaits::new(ONE_MINUTE_GRACE);

        let learned = list.learn(&[waits("new_name", mark())], start, mark() + waited);

        assert_eq!(
            learned.started,
            vec![started("new_name", grace_left)],
            "{waited:?}"
        );
    }
}

/// A new name that finds the list full is reported and counted as not
/// held, and is reported again at the next pass; a held name is not.
#[test]
fn a_name_that_finds_the_list_full_is_reported_at_each_pass() {
    let start = Instant::now();
    let mut list = NameWaits::new(ONE_MINUTE_GRACE);
    let full: Vec<(String, NameAnswer)> = (0..MAX_WAITING_TASK_NAMES)
        .map(|index| waits(&format!("name_{index}"), mark()))
        .collect();
    let filled = list.learn(&full, start, mark());
    assert_eq!(filled.started.len(), MAX_WAITING_TASK_NAMES);
    assert_eq!(filled.not_held, 0);

    let more = [waits("one_more", mark()), waits("name_0", mark())];
    let first = list.learn(&more, start, mark());
    let second = list.learn(&more, start, mark());

    for learned in [first, second] {
        assert_eq!(
            learned,
            WaitsLearned {
                started: vec![started("one_more", Duration::from_secs(60))],
                not_held: 1,
            }
        );
    }
}
