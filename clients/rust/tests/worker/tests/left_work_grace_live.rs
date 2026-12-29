//! Work that an async body leaves behind on a live Rust worker: it ends within the grace, starts more work inside the
//! grace, is cancelled after the grace, swallows every cancel and the child is killed, or outlives the deadline of
//! the body. Each case runs on a shared async seat and in an isolated child.

use std::time::Duration;

use perennial::{NoError, Task, TaskCall, WaitAnswer};
use perennial_test_worker::harness::{Must, Suite};
use perennial_test_worker::instance::{Instance, Profile};
use perennial_test_worker::tasks::second_set::{
    LeftAliveAfterGraceIsolated, LeftAliveAfterGraceShared, LeftEndsWithinGraceIsolated,
    LeftEndsWithinGraceShared, LeftInput, LeftPastTheDeadlineIsolated, LeftPastTheDeadlineShared,
    LeftStartsMoreInGraceIsolated, LeftStartsMoreInGraceShared, LeftSwallowsEveryCancelIsolated,
    LeftSwallowsEveryCancelShared,
};
use serial_test::serial;

const BIN: &str = env!("CARGO_BIN_EXE_perennial-test-worker");
const RESULT_WAIT: Duration = Duration::from_secs(30);
const SWALLOW_WAIT: Duration = Duration::from_secs(40);
const AFTER_END_WAIT: Duration = Duration::from_millis(3_500);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Shared,
    Isolated,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Case {
    EndsWithinGrace,
    StartsMoreInGrace,
    AliveAfterGrace,
    SwallowsEveryCancel,
    PastTheDeadline,
}

fn call_of(kind: Kind, case: Case, input: LeftInput) -> TaskCall<LeftInput, String, NoError> {
    match kind {
        Kind::Shared => match case {
            Case::EndsWithinGrace => LeftEndsWithinGraceShared::call(input),
            Case::StartsMoreInGrace => LeftStartsMoreInGraceShared::call(input),
            Case::AliveAfterGrace => LeftAliveAfterGraceShared::call(input),
            Case::SwallowsEveryCancel => LeftSwallowsEveryCancelShared::call(input),
            Case::PastTheDeadline => LeftPastTheDeadlineShared::call(input),
        },
        Kind::Isolated => match case {
            Case::EndsWithinGrace => LeftEndsWithinGraceIsolated::call(input),
            Case::StartsMoreInGrace => LeftStartsMoreInGraceIsolated::call(input),
            Case::AliveAfterGrace => LeftAliveAfterGraceIsolated::call(input),
            Case::SwallowsEveryCancel => LeftSwallowsEveryCancelIsolated::call(input),
            Case::PastTheDeadline => LeftPastTheDeadlineIsolated::call(input),
        },
    }
}

fn marker_lines(suite: &Suite) -> Vec<String> {
    suite
        .markers
        .read("left")
        .map(|text| {
            text.lines()
                .filter(|line| !line.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

fn event_names(lines: &[String]) -> Vec<&str> {
    lines
        .iter()
        .map(|line| {
            line.split(':')
                .nth(1)
                .unwrap_or_else(|| panic!("a left-work line has no event: {line:?}"))
        })
        .collect()
}

async fn run_left_case(
    kind: Kind,
    case: Case,
    label: &str,
    wait: Duration,
) -> (Vec<String>, Vec<String>) {
    let suite = Suite::start(BIN, Instance::Default).await;
    let mut worker = suite.worker(Profile::SplitAll1x4).await;
    let sent = suite
        .app
        .send(call_of(
            kind,
            case,
            LeftInput {
                label: label.to_owned(),
            },
        ))
        .await
        .must("send the left-work task");
    let outcome = suite.app.wait(&sent.run, wait).await;
    let at_end = marker_lines(&suite);
    tokio::time::sleep(AFTER_END_WAIT).await;
    let later = marker_lines(&suite);
    let _stopped = worker.stop().await;
    match outcome {
        Ok(WaitAnswer::Completed(value)) => assert_eq!(
            value, "returned",
            "the left-work run completed with another value; at_end={at_end:?}; later={later:?}"
        ),
        other => panic!(
            "the left-work run did not complete with returned: {other:?}; at_end={at_end:?}; later={later:?}"
        ),
    }
    (at_end, later)
}

#[tokio::test]
#[serial]
async fn work_left_on_a_shared_async_seat_that_ends_within_the_grace_runs_to_its_end_before_the_run_ends()
 {
    let (at_end, _later) =
        run_left_case(Kind::Shared, Case::EndsWithinGrace, "a", RESULT_WAIT).await;
    assert_eq!(
        event_names(&at_end),
        vec!["left_done"],
        "the run ended before its left work: {at_end:?}"
    );
}

#[tokio::test]
#[serial]
async fn work_left_in_an_isolated_child_that_ends_within_the_grace_runs_to_its_end_before_the_run_ends()
 {
    let (at_end, _later) =
        run_left_case(Kind::Isolated, Case::EndsWithinGrace, "a", RESULT_WAIT).await;
    assert_eq!(
        event_names(&at_end),
        vec!["left_done"],
        "the run ended before its left work: {at_end:?}"
    );
}

#[tokio::test]
#[serial]
async fn work_that_left_work_starts_during_the_grace_on_a_shared_async_seat_is_waited_for() {
    let (at_end, _later) =
        run_left_case(Kind::Shared, Case::StartsMoreInGrace, "b", RESULT_WAIT).await;
    let mut names = event_names(&at_end);
    names.sort_unstable();
    assert_eq!(
        names,
        vec!["inner_done", "outer_done"],
        "left work was not waited for: {at_end:?}"
    );
}

#[tokio::test]
#[serial]
async fn work_that_left_work_starts_during_the_grace_in_an_isolated_child_is_waited_for() {
    let (at_end, _later) =
        run_left_case(Kind::Isolated, Case::StartsMoreInGrace, "b", RESULT_WAIT).await;
    let mut names = event_names(&at_end);
    names.sort_unstable();
    assert_eq!(
        names,
        vec!["inner_done", "outer_done"],
        "left work was not waited for: {at_end:?}"
    );
}

#[tokio::test]
#[serial]
async fn left_work_alive_after_the_grace_on_a_shared_async_seat_is_cancelled_and_sees_the_cancel() {
    assert_alive_after_grace(Kind::Shared).await;
}

#[tokio::test]
#[serial]
async fn left_work_alive_after_the_grace_in_an_isolated_child_is_cancelled_and_sees_the_cancel() {
    assert_alive_after_grace(Kind::Isolated).await;
}

async fn assert_alive_after_grace(kind: Kind) {
    let (at_end, _later) = run_left_case(kind, Case::AliveAfterGrace, "c", RESULT_WAIT).await;
    let names = event_names(&at_end);
    assert_eq!(
        names,
        vec!["returned", "saw_cancel"],
        "the run ended without a cancel of its left work: {at_end:?}"
    );
    let returned_at: f64 = at_end[0]
        .split(':')
        .nth(2)
        .and_then(|text| text.parse().ok())
        .unwrap_or_else(|| panic!("no returned timestamp in {at_end:?}"));
    let cancelled_at: f64 = at_end[1]
        .split(':')
        .nth(2)
        .and_then(|text| text.parse().ok())
        .unwrap_or_else(|| panic!("no cancel timestamp in {at_end:?}"));
    let delta = cancelled_at - returned_at;
    assert!(
        (1.0..=2.5).contains(&delta),
        "the cancel came {delta:.3}s after the return, not after the 1s grace within one round: {at_end:?}"
    );
}

#[tokio::test]
#[serial]
async fn left_work_that_swallows_every_cancel_on_a_shared_async_seat_is_stuck_and_the_child_is_killed()
 {
    assert_swallows_every_cancel(Kind::Shared).await;
}

#[tokio::test]
#[serial]
async fn left_work_that_swallows_every_cancel_in_an_isolated_child_is_stuck_and_the_child_is_killed()
 {
    assert_swallows_every_cancel(Kind::Isolated).await;
}

async fn assert_swallows_every_cancel(kind: Kind) {
    let (at_end, later) = run_left_case(kind, Case::SwallowsEveryCancel, "d", SWALLOW_WAIT).await;
    assert!(
        event_names(&at_end).len() >= 2,
        "the work swallowed more than one cancel round: {at_end:?}"
    );
    assert_eq!(
        later, at_end,
        "the work ran on after the run ended: its child was not killed"
    );
}

#[tokio::test]
#[serial]
async fn a_deadline_that_passes_while_left_work_runs_on_a_shared_async_seat_keeps_the_returned_result()
 {
    assert_past_the_deadline(Kind::Shared).await;
}

#[tokio::test]
#[serial]
async fn a_deadline_that_passes_while_left_work_runs_in_an_isolated_child_keeps_the_returned_result()
 {
    assert_past_the_deadline(Kind::Isolated).await;
}

async fn assert_past_the_deadline(kind: Kind) {
    let (_at_end, later) = run_left_case(kind, Case::PastTheDeadline, "e", RESULT_WAIT).await;
    let names = event_names(&later);
    assert!(
        matches!(names.as_slice(), [] | ["left_done"]),
        "later lines={later:?}"
    );
}
