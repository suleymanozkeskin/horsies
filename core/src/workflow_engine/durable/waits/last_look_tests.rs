//! Live PostgreSQL tests of a wait on other runs whose time has passed: the
//! runs that ended before the wake-up answer, although no inbox item says that
//! they ended. The change-waiter pass that writes the items does not run here.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::many_runs_tests::{
    all_of, completes, count, end_of, end_tasks, first_of, harness, send_tasks, suspends, SeenAll,
    SeenFirst, CHANGE_ITEMS, MANY, WAITER,
};
use super::*;
use crate::workflow_engine::port_tests::support::GraphTestHarness;

/// The waits of these tests have one hour.
const PAST_THE_TIME_SECONDS: i64 = 7200;

/// Opens the wait of a new run for all of `members`, and settles the items that
/// a wait on many runs gives itself.
async fn open_wait_for_all(h: &GraphTestHarness, members: &[WaitMemberRequest]) -> SeenAll {
    let run = h.start_graph(WAITER, 1, b"{}").await;
    let seen = SeenAll::default();
    suspends(h, all_of(members, &seen)).await;
    if members.len() >= MANY {
        suspends(h, all_of(members, &seen)).await;
    }
    assert_eq!(count(h, CHANGE_ITEMS, run).await, 0);
    seen
}

#[tokio::test]
async fn a_wait_for_all_whose_runs_ended_before_its_time_answers_with_their_ends() {
    for other_runs in [2, MANY] {
        // The clock of the database moves on, so each round has a database of its own.
        let h = harness().await;
        h.install_test_clock().await;
        let runs = send_tasks(&h, "t.echo", other_runs).await;
        let members: Vec<WaitMemberRequest> = runs.iter().copied().map(end_of).collect();
        let seen = open_wait_for_all(&h, &members).await;
        let ended = end_tasks(&h, other_runs).await;
        assert_eq!(ended.len(), other_runs);
        h.advance_clock(PAST_THE_TIME_SECONDS).await;
        if other_runs >= MANY {
            suspends(&h, all_of(&members, &seen)).await;
        }
        completes(&h, all_of(&members, &seen)).await;
        let answer = seen.lock().expect("seen").take();
        let Some(WaitAllAnswer::AllEnded { members: answers }) = answer else {
            panic!("{other_runs} runs ended before the time, and the wait answered {answer:?}");
        };
        assert_eq!(answers.len(), other_runs);
    }
}

#[tokio::test]
async fn a_wait_for_first_whose_run_ended_before_its_time_answers_with_its_end() {
    let h = harness().await;
    h.install_test_clock().await;
    let runs = send_tasks(&h, "t.echo", 3).await;
    let members: Vec<WaitMemberRequest> = runs.iter().copied().map(end_of).collect();
    let _run = h.start_graph(WAITER, 1, b"{}").await;
    let seen = SeenFirst::default();
    suspends(&h, first_of(&members, &seen)).await;
    let ended = end_tasks(&h, 1).await;
    h.advance_clock(PAST_THE_TIME_SECONDS).await;
    completes(&h, first_of(&members, &seen)).await;
    let answer = seen.lock().expect("seen").take();
    let Some(WaitFirstAnswer::Changed { member, .. }) = answer else {
        panic!("a run ended before the time, and the wait answered {answer:?}");
    };
    assert_eq!(vec![runs[member].task_run_id], ended);
}

/// One open run is enough: the wait for all cannot have every answer, so its
/// time answers in the first wake-up.
#[tokio::test]
async fn the_time_answers_a_wait_for_all_while_one_of_its_runs_is_open() {
    for other_runs in [2, MANY] {
        // The clock of the database moves on, so each round has a database of its own.
        let h = harness().await;
        h.install_test_clock().await;
        let runs = send_tasks(&h, "t.echo", other_runs).await;
        let members: Vec<WaitMemberRequest> = runs.iter().copied().map(end_of).collect();
        let seen = open_wait_for_all(&h, &members).await;
        let _ended = end_tasks(&h, other_runs - 1).await;
        h.advance_clock(PAST_THE_TIME_SECONDS).await;
        completes(&h, all_of(&members, &seen)).await;
        let answer = seen.lock().expect("seen").take();
        assert!(
            matches!(answer, Some(WaitAllAnswer::TimeReached { .. })),
            "one of {other_runs} runs is open, and the wait answered {answer:?}"
        );
        let _last = end_tasks(&h, 1).await;
    }
}
