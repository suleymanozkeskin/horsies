//! The reclaim wait of a released unstarted row and the plan of the wakes
//! of its queue: one wake per queue per window, at a time when every row
//! released before it is due.

use std::time::Duration;

use tokio::time::Instant;

use super::*;
use crate::worker::retry::MIN_RETRY_DELAY_SECONDS;

/// The wait is the floor of a charged retry, and the window is that wait
/// with the largest jitter of a charged retry.
#[test]
fn the_wait_and_the_window_follow_the_floor_and_the_jitter_of_a_retry() {
    assert_eq!(
        UNSTARTED_RECLAIM_DELAY.as_secs_f64(),
        MIN_RETRY_DELAY_SECONDS
    );
    assert_eq!(
        UNSTARTED_RECLAIM_WINDOW,
        UNSTARTED_RECLAIM_DELAY.mul_f64(1.0 + JITTER_FRACTION)
    );
}

/// Each wait lies from the base wait to the window, and the waits are not
/// all one value: the jitter spreads the rows of one fault.
#[test]
fn each_wait_lies_in_the_window_and_the_waits_spread() {
    let waits: Vec<Duration> = (0..64).map(|_| reclaim_delay()).collect();
    for wait in &waits {
        assert!(
            (UNSTARTED_RECLAIM_DELAY..=UNSTARTED_RECLAIM_WINDOW).contains(wait),
            "{wait:?}"
        );
    }
    assert!(
        waits.iter().any(|wait| *wait != waits[0]),
        "64 waits are one value: {:?}",
        waits[0]
    );
}

/// The first release of a queue plans the first wake one window later;
/// every release of the same queue while the chain runs joins it, and a
/// release of another queue starts its own chain.
#[test]
fn the_first_release_of_a_queue_plans_its_wake_and_the_others_join() {
    let wakes = ReclaimWakes::default();
    let now = Instant::now();

    let first = wakes.note("emails", now + UNSTARTED_RECLAIM_DELAY, now);
    let second = wakes.note("emails", now + UNSTARTED_RECLAIM_WINDOW, now);
    let other_queue = wakes.note("reports", now + UNSTARTED_RECLAIM_DELAY, now);

    assert_eq!(
        first,
        WakePlan::First {
            at: now + UNSTARTED_RECLAIM_WINDOW
        }
    );
    assert_eq!(second, WakePlan::Joined);
    assert_eq!(
        other_queue,
        WakePlan::First {
            at: now + UNSTARTED_RECLAIM_WINDOW
        }
    );
}

/// A chain whose rows were all due at its wake ends, and the next release
/// starts a new chain.
#[test]
fn a_wake_that_covers_every_row_ends_the_chain() {
    let wakes = ReclaimWakes::default();
    let now = Instant::now();
    let WakePlan::First { at } = wakes.note("emails", now + UNSTARTED_RECLAIM_DELAY, now) else {
        panic!("the first release starts the chain");
    };

    assert_eq!(wakes.after_wake("emails", at), AfterWake::Done);
    assert!(matches!(
        wakes.note("emails", at + UNSTARTED_RECLAIM_DELAY, at),
        WakePlan::First { .. }
    ));
}

/// A row released after the wake was planned, and due after it, gets one
/// more wake: at its due time, and never sooner than one window after the
/// last wake.
#[test]
fn a_row_due_after_the_wake_gets_the_next_wake_at_least_one_window_later() {
    let wakes = ReclaimWakes::default();
    let now = Instant::now();
    let WakePlan::First { at } = wakes.note("emails", now + UNSTARTED_RECLAIM_DELAY, now) else {
        panic!("the first release starts the chain");
    };
    let late = now + Duration::from_millis(100);
    let due_soon_after = at + Duration::from_millis(10);
    assert_eq!(wakes.note("emails", due_soon_after, late), WakePlan::Joined);

    assert_eq!(
        wakes.after_wake("emails", at),
        AfterWake::Again {
            at: at + UNSTARTED_RECLAIM_WINDOW
        }
    );
    let due_late = at + UNSTARTED_RECLAIM_WINDOW * 3;
    assert_eq!(wakes.note("emails", due_late, at), WakePlan::Joined);
    assert_eq!(
        wakes.after_wake("emails", at + UNSTARTED_RECLAIM_WINDOW),
        AfterWake::Again { at: due_late }
    );
    assert_eq!(wakes.after_wake("emails", due_late), AfterWake::Done);
}
