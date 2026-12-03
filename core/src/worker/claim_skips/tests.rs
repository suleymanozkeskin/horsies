//! The learned skip list of a worker: a name that runs elsewhere, or whose
//! rows wait for a capable worker, is skipped for its span, a name that runs
//! nowhere is not skipped, and the list is bounded.

use std::time::Duration;

use tokio::time::Instant;

use super::*;
use crate::worker::claim_pass::NameWait;

fn answer(name: &str, answer: NameAnswer) -> (String, NameAnswer) {
    (name.to_owned(), answer)
}

fn sorted(skipped: &SkippedTaskNames) -> Vec<String> {
    let mut names = skipped.names().to_vec();
    names.sort();
    names
}

/// A name whose row went back for another worker is skipped from the pass
/// at once until its span ends, and not after.
#[test]
fn a_name_that_runs_elsewhere_is_skipped_for_its_span() {
    let start = Instant::now();
    let mut skips = LearnedSkips::new();

    let counts = skips.learn(&[answer("elsewhere", NameAnswer::RunsElsewhere)], start);

    assert_eq!(
        counts,
        LearnedCounts {
            skipped: 1,
            ended: 0,
            refused: 0,
        }
    );
    assert_eq!(sorted(&skips.current(start)), vec!["elsewhere".to_owned()]);
    let before_end = start + SKIP_SPAN - Duration::from_millis(1);
    assert_eq!(
        sorted(&skips.current(before_end)),
        vec!["elsewhere".to_owned()]
    );
    assert!(skips.current(start + SKIP_SPAN).names().is_empty());
}

/// A name whose row went back to wait for a capable worker is skipped for
/// its span, as a name that runs elsewhere.
#[test]
fn a_name_that_waits_for_a_capable_worker_is_skipped_for_its_span() {
    let start = Instant::now();
    let mut skips = LearnedSkips::new();

    let wait = NameWait {
        queue: "q".to_owned(),
        since: chrono::Utc::now(),
    };
    let counts = skips.learn(
        &[answer("new_name", NameAnswer::AwaitingCapableWorker(wait))],
        start,
    );

    assert_eq!(
        counts,
        LearnedCounts {
            skipped: 1,
            ended: 0,
            refused: 0,
        }
    );
    let before_end = start + SKIP_SPAN - Duration::from_millis(1);
    assert_eq!(
        sorted(&skips.current(before_end)),
        vec!["new_name".to_owned()]
    );
    assert!(skips.current(start + SKIP_SPAN).names().is_empty());
}

/// A second return of the same name starts its span again.
#[test]
fn a_second_return_starts_the_span_again() {
    let start = Instant::now();
    let later = start + SKIP_SPAN / 2;
    let mut skips = LearnedSkips::new();
    let _first = skips.learn(&[answer("elsewhere", NameAnswer::RunsElsewhere)], start);

    let _second = skips.learn(&[answer("elsewhere", NameAnswer::RunsElsewhere)], later);

    assert_eq!(
        sorted(&skips.current(start + SKIP_SPAN)),
        vec!["elsewhere".to_owned()]
    );
    assert!(skips.current(later + SKIP_SPAN).names().is_empty());
}

/// A name that no worker can run is not skipped any more: its rows reach a
/// pass again and fail as before.
#[test]
fn a_name_that_runs_nowhere_ends_its_skip() {
    let start = Instant::now();
    let mut skips = LearnedSkips::new();
    let _learned = skips.learn(
        &[
            answer("gone", NameAnswer::RunsElsewhere),
            answer("kept", NameAnswer::RunsElsewhere),
        ],
        start,
    );

    let counts = skips.learn(
        &[
            answer("gone", NameAnswer::RunsNowhere),
            answer("never_skipped", NameAnswer::RunsNowhere),
        ],
        start,
    );

    assert_eq!(
        counts,
        LearnedCounts {
            skipped: 0,
            ended: 1,
            refused: 0,
        }
    );
    assert_eq!(sorted(&skips.current(start)), vec!["kept".to_owned()]);
}

/// The list takes at most `MAX_SKIPPED_TASK_NAMES` names; a new name past
/// the bound is refused and not skipped, a name already in the list still
/// starts its span again, and a name whose span ended frees its place.
#[test]
fn the_list_is_bounded_and_refuses_a_new_name_when_full() {
    let start = Instant::now();
    let mut skips = LearnedSkips::new();
    let full: Vec<(String, NameAnswer)> = (0..MAX_SKIPPED_TASK_NAMES)
        .map(|index| answer(&format!("name_{index}"), NameAnswer::RunsElsewhere))
        .collect();
    let _filled = skips.learn(&full, start);

    let later = start + SKIP_SPAN / 2;
    let counts = skips.learn(
        &[
            answer("one_more", NameAnswer::RunsElsewhere),
            answer("name_0", NameAnswer::RunsElsewhere),
        ],
        later,
    );

    assert_eq!(
        counts,
        LearnedCounts {
            skipped: 1,
            ended: 0,
            refused: 1,
        }
    );
    let current = skips.current(later);
    assert_eq!(current.names().len(), MAX_SKIPPED_TASK_NAMES);
    assert!(!current.names().contains(&"one_more".to_owned()));

    let after_first_span = start + SKIP_SPAN;
    let counts = skips.learn(
        &[answer("one_more", NameAnswer::RunsElsewhere)],
        after_first_span,
    );
    assert_eq!(counts.skipped, 1);
    assert_eq!(
        sorted(&skips.current(after_first_span)),
        vec!["name_0".to_owned(), "one_more".to_owned()]
    );
}
