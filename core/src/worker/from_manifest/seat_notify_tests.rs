//! The notice of a freed seat and the end write of its attempt, on
//! PostgreSQL 18.2 with scripted children (real processes): a claim loop
//! that wakes on the freed seat of an attempt finds the attempt forgotten, on
//! both settle paths (a dispatched attempt, and a fresh-process
//! confirmation). The probe `seat_notify_probe` holds the settle task after
//! the end of the attempt came back and before its end write. A notice of
//! the seat in that window would wake the claim loop while the worker still
//! keeps the attempt, and a claim of the retry of the same task run after the
//! end write commits would then dispatch the task run twice.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::path::Path;
use std::time::Duration;

use super::exit_tests::until_count;
use super::fresh_child_tests::{every_child_ended, RETRIES_A_REUSED_CHILD_LOSS};
use super::seat_notify_probe::{arm, FreedSeatWake, SeatNotifyHold, SettlePath};
use super::serve_tests::{assert_nothing_left, assert_stopped_clean, RunningWorker};
use super::tests::{
    definitions, ended_run, registered_class, send_item_when_open, worker_manifest_on, END_WAIT,
};
use super::*;
use crate::broker::pools::session_core_pool_for_test_url;
use crate::broker::registries::TaskOptionsSpec;
use crate::catalog::RunEndKind;
use crate::core::history::enqueue::TaskSendItem;
use crate::test_support::TestDatabase;
use crate::worker::config::CLAIM_POLL_INTERVAL;
use crate::worker::executor::slots::scripted::{
    child_answering_every_run, isolated_child_dying_at_its_run, TestDir,
};

/// The task of the attempt path test. Each test has a task name of its own,
/// so its hold never holds the settle task of another test's worker.
const ATTEMPT_PATH_TASK: &str = "seat_notify.attempt";

/// The task of the confirmation path test.
const CONFIRMATION_PATH_TASK: &str = "seat_notify.confirmation";

/// How long a test watches the claim loop while the probe holds the settle
/// task: one claim poll interval. An idle claim loop waits at most one poll
/// interval between two claim steps, and it takes a notice given during a
/// step at its next wait, so within this window it took any notice of the
/// seat that came before the hold. A shorter window can miss such a notice;
/// it never fails a settle task that notifies in order.
const HELD_WINDOW: Duration = CLAIM_POLL_INTERVAL;

/// The definitions of [`definitions`] with its one task named `task_name`.
fn definitions_of_task(task_name: &str) -> AppDefinitions {
    let mut definitions = definitions();
    assert_eq!(definitions.tasks.len(), 1, "the test app has one task");
    for task in &mut definitions.tasks {
        task.name = task_name.to_owned();
    }
    definitions
}

/// While the probe holds the settle task, no wake of the claim loop on a
/// freed seat finds the held attempt kept; once the probe lets the settle
/// task write the end, the claim loop wakes on the seat and finds the
/// attempt forgotten.
async fn assert_the_seat_is_notified_after_the_forget(hold: &mut SeatNotifyHold) {
    let while_held = hold.wakes_within(HELD_WINDOW).await;
    assert!(
        while_held
            .iter()
            .all(|wake| *wake == FreedSeatWake::AttemptForgotten),
        "a claim loop woke on the freed seat while the worker still kept its attempt: \
         {while_held:?}"
    );
    hold.release();
    assert_eq!(
        hold.next_wake(END_WAIT).await,
        FreedSeatWake::AttemptForgotten,
        "the claim loop wakes on the freed seat once the attempt is forgotten"
    );
}

/// A dispatched attempt (`settle_attempt`): the claim loop woken by its freed
/// seat finds it forgotten, and the run completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claim_loop_woken_by_the_freed_seat_of_an_attempt_finds_the_attempt_forgotten() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run(Path::new(&pid_file), 7);
    let mut hold = arm(ATTEMPT_PATH_TASK, SettlePath::Attempt);
    let worker = RunningWorker::start(
        worker_manifest_on(database.url(), &command),
        definitions_of_task(ATTEMPT_PATH_TASK),
    );
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let sent = send_item_when_open(
        &pool,
        &TaskSendItem::new(ATTEMPT_PATH_TASK, class, b"{}".to_vec()),
    )
    .await;
    assert_eq!(hold.reached(END_WAIT).await, sent);
    assert_the_seat_is_notified_after_the_forget(&mut hold).await;
    let record = ended_run(&pool, sent).await;
    pool.close();
    assert_eq!(record.outcome, RunEndKind::Completed);
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    assert_nothing_left(Path::new(&pid_file), &[&database]).await;
    database.drop().await;
}

/// A fresh-process confirmation (`settle_confirmation`): a run lost in a
/// reused child (seat end 16) retries alone in a fresh child, through the
/// confirmations of the worker. The claim loop woken by the freed seat of
/// the confirmation finds it forgotten, and the retry completes at attempt
/// 2.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claim_loop_woken_by_the_freed_seat_of_a_confirmation_finds_the_confirmation_forgotten() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("children.pids");
    let command = isolated_child_dying_at_its_run(Path::new(&pid_file), 2);
    let mut definitions = definitions_of_task(CONFIRMATION_PATH_TASK);
    for task in &mut definitions.tasks {
        task.options =
            TaskOptionsSpec::from_encoded(RETRIES_A_REUSED_CHILD_LOSS.as_bytes().to_vec());
    }
    let mut hold = arm(CONFIRMATION_PATH_TASK, SettlePath::Confirmation);
    let worker = RunningWorker::start(worker_manifest_on(database.url(), &command), definitions);
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let item = |max_attempts: i16| {
        let mut item = TaskSendItem::new(CONFIRMATION_PATH_TASK, class, b"{}".to_vec());
        item.max_attempts = max_attempts;
        item
    };
    let warm = send_item_when_open(&pool, &item(1)).await;
    assert_eq!(ended_run(&pool, warm).await.outcome, RunEndKind::Completed);
    let lost = send_item_when_open(&pool, &item(3)).await;
    until_count(
        &database,
        "the run lost in a reused child waits for its retry",
        "SELECT count(*) FROM horsies.horsies_task_run_superseded_attempts s \
         JOIN horsies.horsies_attempt_queue q ON q.task_run_id = s.task_run_id \
         WHERE s.task_run_id = ANY($1) AND s.attempt = 1 AND s.ended_how = 16 \
           AND q.attempt = 2 AND q.state = 1",
        &[lost],
        1,
    )
    .await;
    let other = send_item_when_open(&pool, &item(1)).await;
    assert_eq!(ended_run(&pool, other).await.outcome, RunEndKind::Completed);
    let moved = database
        .client()
        .execute(
            "UPDATE horsies.horsies_attempt_queue SET due_at = horsies.horsies_now() \
             WHERE task_run_id = $1 AND state = 1",
            &[&lost],
        )
        .await
        .expect("make the retry due");
    assert_eq!(moved, 1, "the retry waits");
    assert_eq!(hold.reached(END_WAIT).await, lost);
    assert_the_seat_is_notified_after_the_forget(&mut hold).await;
    let retried = ended_run(&pool, lost).await;
    pool.close();
    assert_eq!(retried.outcome, RunEndKind::Completed);
    assert_eq!(retried.final_attempt, Some(2), "the retry ran once, alone");
    let _stopped = worker.stop().await;
    every_child_ended(Path::new(&pid_file));
    database.drop().await;
}
