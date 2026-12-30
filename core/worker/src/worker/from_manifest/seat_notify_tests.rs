//! The notice of a freed seat and the end write of its attempt or wake-up,
//! on PostgreSQL 18.2 with scripted children (real processes): a claim loop
//! that wakes on the freed seat of an attempt finds the attempt forgotten, on
//! both settle paths (a dispatched attempt, and a fresh-process
//! confirmation), and a claim loop that wakes on the freed seat of a wake-up
//! finds the wake-up forgotten. The probe `seat_notify_probe` holds the
//! settle task after the end of the attempt or wake-up came back and before
//! its end write. A notice of the seat in that window would wake the claim
//! loop while the worker still keeps the run, and a claim of the retry of the
//! same task run after the end write commits would then dispatch the task run
//! twice. The same claim can come from a poll or a route doorbell of the retry
//! that the end write commits, so the claim of a worker skips the task runs
//! that the worker still keeps.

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

use serde_json::json;

use super::exit_tests::until_count;
use super::fresh_child_tests::{every_child_ended, RETRIES_A_REUSED_CHILD_LOSS};
use super::seat_notify_probe::{arm, arm_at, FreedSeatWake, HoldPoint, SeatNotifyHold, SettlePath};
use super::serve_tests::{assert_nothing_left, assert_stopped_clean, RunningWorker};
use super::test_child::{
    core_test_child_command, hold_the_later_boots, HELD_CRASH_ONCE_FLOW, LEAF_FLOW,
    SEAT_NOTIFY_FLOW,
};
use super::tests::{
    definitions, ended_run, registered_class, send_item_when_open, until, worker_document_on,
    worker_manifest_on, END_WAIT,
};
use super::wake_up_seat_tests::{manifest_of, Children};
use super::wake_up_tests::{
    durable_definitions, durable_version, ended_workflow_run, start_when_open, wake_up_records,
    workflow_class,
};
use super::*;
use crate::worker::executor::slots::scripted::{
    child_answering_every_run, isolated_child_dying_at_its_run,
};
use perennial_core_model::catalog::{RunEndKind, SeatEndCode, WorkflowRunState};
use perennial_core_model::core::declarations::{
    TaskOptionsSpec, WorkflowDeclaration, WorkflowForm,
};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::worker_bounds::CLAIM_POLL_INTERVAL;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::history::enqueue::TaskSendItem;
use perennial_core_store::test_support::TestDatabase;

/// The definitions of [`durable_definitions`] with [`SEAT_NOTIFY_FLOW`].
fn definitions_with_the_seat_notify_flow() -> AppDefinitions {
    let mut definitions = durable_definitions();
    definitions.workflows.push(WorkflowDeclaration {
        name: SEAT_NOTIFY_FLOW.to_owned(),
        form: WorkflowForm::DurableFunction,
        signals: Vec::new(),
        published_value_names: Vec::new(),
    });
    definitions
        .workflow_versions
        .push(durable_version(SEAT_NOTIFY_FLOW));
    definitions
}

/// The definitions of [`durable_definitions`] with [`LEAF_FLOW`] and
/// [`HELD_CRASH_ONCE_FLOW`] on shared async wake-ups, for the wake-up
/// confirmation seat-notify test.
fn definitions_with_the_confirmation_flows() -> AppDefinitions {
    let mut definitions = durable_definitions();
    for name in [LEAF_FLOW, HELD_CRASH_ONCE_FLOW] {
        definitions.workflows.push(WorkflowDeclaration {
            name: name.to_owned(),
            form: WorkflowForm::DurableFunction,
            signals: Vec::new(),
            published_value_names: Vec::new(),
        });
        let mut version = durable_version(name);
        version.execution_mode = ExecutionMode::SharedAsync;
        definitions.workflow_versions.push(version);
    }
    definitions
}

/// The task of the attempt path test. Each test has a task name of its own,
/// so its hold never holds the settle task of another test's worker.
const ATTEMPT_PATH_TASK: &str = "seat_notify.attempt";

/// The task of the confirmation path test.
const CONFIRMATION_PATH_TASK: &str = "seat_notify.confirmation";

/// The task of the test of the retry that the end write commits.
const RETRY_WINDOW_TASK: &str = "seat_notify.retry_window";

/// How long a test watches the claim loop for a claim of a due retry: two
/// claim poll intervals. An idle claim loop waits at most one poll interval
/// between two claim steps, so within this window it ran at least one full
/// claim step after the retry became due.
const CLAIM_STEPS_WINDOW: Duration = Duration::from_secs(10);
const _: () = assert!(
    CLAIM_STEPS_WINDOW.as_secs() >= 2 * CLAIM_POLL_INTERVAL.as_secs(),
    "the window holds a whole claim step after one poll interval",
);

/// How long a test watches the claim loop while the probe holds the settle
/// task: one claim poll interval. An idle claim loop waits at most one poll
/// interval between two claim steps, and it takes a notice given during a
/// step at its next wait, so within this window it took any notice of the
/// seat that came before the hold. A shorter window can miss such a notice;
/// it never fails a settle task that notifies in order.
const HELD_WINDOW: Duration = CLAIM_POLL_INTERVAL;

/// The definitions of [`definitions`] with its one task named `task_name`.
pub(super) fn definitions_of_task(task_name: &str) -> AppDefinitions {
    let mut definitions = definitions();
    assert_eq!(definitions.tasks.len(), 1, "the test app has one task");
    for task in &mut definitions.tasks {
        task.name = task_name.to_owned();
    }
    definitions
}

/// No wake of the claim loop on a freed seat within [`HELD_WINDOW`] finds the
/// run of `hold` kept by the worker.
async fn assert_no_wake_finds_the_run_kept(hold: &mut SeatNotifyHold) {
    let while_held = hold.wakes_within(HELD_WINDOW).await;
    assert!(
        while_held
            .iter()
            .all(|wake| *wake == FreedSeatWake::HeldRunForgotten),
        "a claim loop woke on the freed seat while the worker still kept its run: \
         {while_held:?}"
    );
}

/// While the probe holds the settle task, no wake of the claim loop on a
/// freed seat finds the held attempt or wake-up kept; once the probe lets the
/// settle task write the end, the claim loop wakes on the seat and finds it
/// forgotten.
async fn assert_the_seat_is_notified_after_the_forget(hold: &mut SeatNotifyHold) {
    assert_no_wake_finds_the_run_kept(hold).await;
    hold.release();
    assert_eq!(
        hold.next_wake(END_WAIT).await,
        FreedSeatWake::HeldRunForgotten,
        "the claim loop wakes on the freed seat once the run is forgotten"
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
        "SELECT count(*) FROM perennial.perennial_task_run_superseded_attempts s \
         JOIN perennial.perennial_attempt_queue q ON q.task_run_id = s.task_run_id \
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
            "UPDATE perennial.perennial_attempt_queue SET due_at = perennial.perennial_now() \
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

/// A dispatched wake-up (`settle_wake_up`): the claim loop woken by its freed
/// seat finds the wake-up forgotten, and the run completes. The probe holds the
/// settle task twice: before it settles the end, and after it settled the end
/// and before it forgets the run; no wake finds the run kept in either hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claim_loop_woken_by_the_freed_seat_of_a_wake_up_finds_the_wake_up_forgotten() {
    let database = TestDatabase::create_empty().await;
    let pid_directory = TestDir::new();
    let command = core_test_child_command(pid_directory.path());
    let mut hold = arm(SEAT_NOTIFY_FLOW, SettlePath::WakeUp);
    let mut late = arm_at(
        SEAT_NOTIFY_FLOW,
        SettlePath::WakeUp,
        HoldPoint::BeforeForget,
    );
    let worker = RunningWorker::start(
        parsed(&worker_document_on(database.url(), &command)),
        definitions_with_the_seat_notify_flow(),
    );
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let run = start_when_open(&pool, SEAT_NOTIFY_FLOW, class, b"{}").await;
    assert_eq!(hold.reached(END_WAIT).await, run);
    assert_no_wake_finds_the_run_kept(&mut hold).await;
    hold.release();
    assert_eq!(late.reached(END_WAIT).await, run);
    assert_no_wake_finds_the_run_kept(&mut hold).await;
    late.release();
    assert_eq!(
        hold.next_wake(END_WAIT).await,
        FreedSeatWake::HeldRunForgotten,
        "the claim loop wakes on the freed seat once the wake-up is forgotten"
    );
    let detail = ended_workflow_run(&pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    pool.close();
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    database.drop().await;
}

/// The end write of a lost attempt commits the retry of its run. While the
/// settle task is held after that write and before the worker forgets the
/// attempt, the retry becomes due; the claim of the worker must skip it, since
/// the worker still keeps the run. Before, the claim gave the retry to the
/// same worker, and its dispatch panicked: the run was dispatched twice. Once
/// the settle task forgets the attempt, the retry is claimed and the run
/// completes at attempt 2.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retry_that_the_end_write_committed_is_not_claimed_while_the_worker_keeps_its_run() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("children.pids");
    let command = isolated_child_dying_at_its_run(Path::new(&pid_file), 2);
    let mut definitions = definitions_of_task(RETRY_WINDOW_TASK);
    for task in &mut definitions.tasks {
        task.options =
            TaskOptionsSpec::from_encoded(RETRIES_A_REUSED_CHILD_LOSS.as_bytes().to_vec());
    }
    let worker = RunningWorker::start(worker_manifest_on(database.url(), &command), definitions);
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let item = |max_attempts: i16| {
        let mut item = TaskSendItem::new(RETRY_WINDOW_TASK, class, b"{}".to_vec());
        item.max_attempts = max_attempts;
        item
    };
    let warm = send_item_when_open(&pool, &item(1)).await;
    assert_eq!(ended_run(&pool, warm).await.outcome, RunEndKind::Completed);
    let mut hold = arm_at(
        RETRY_WINDOW_TASK,
        SettlePath::Attempt,
        HoldPoint::BeforeForget,
    );
    let lost = send_item_when_open(&pool, &item(3)).await;
    assert_eq!(hold.reached(END_WAIT).await, lost);
    let moved = database
        .client()
        .execute(
            "UPDATE perennial.perennial_attempt_queue SET due_at = perennial.perennial_now() \
             WHERE task_run_id = $1 AND state = 1 AND attempt = 2",
            &[&lost],
        )
        .await
        .expect("make the retry due");
    assert_eq!(moved, 1, "the end write committed the retry of the run");
    tokio::time::sleep(CLAIM_STEPS_WINDOW).await;
    let unclaimed: bool = database
        .client()
        .query_one(
            "SELECT claimed_at IS NULL AND state = 1 \
             FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 AND attempt = 2",
            &[&lost],
        )
        .await
        .expect("read the retry")
        .get(0);
    assert!(
        unclaimed,
        "the worker claimed the retry while it still kept the run"
    );
    hold.release();
    let retried = ended_run(&pool, lost).await;
    pool.close();
    assert_eq!(retried.outcome, RunEndKind::Completed);
    assert_eq!(retried.final_attempt, Some(2), "the retry ran once, alone");
    let _stopped = worker.stop().await;
    every_child_ended(Path::new(&pid_file));
    database.drop().await;
}

/// Starts a shared-only worker, warms its child with [`LEAF_FLOW`], crashes
/// [`HELD_CRASH_ONCE_FLOW`] once in that reused child, and stops the worker
/// cleanly. No later child of that worker becomes ready, so the run then waits
/// on its `ISOLATED` route with seat end 16.
async fn leave_a_run_lost_in_a_reused_child(
    database: &TestDatabase,
) -> (perennial_core_db::db::CorePool, uuid::Uuid) {
    let first_pids = TestDir::new();
    let first_command = core_test_child_command(first_pids.path());
    let shared_only = Children {
        isolated: 0,
        shared_async: 1,
        shared_thread: 0,
    };
    let first = RunningWorker::start(
        manifest_of(database, &first_command, &shared_only, &[]),
        definitions_with_the_confirmation_flows(),
    );
    let class = workflow_class(database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let warm = start_when_open(&pool, LEAF_FLOW, class, b"{}").await;
    assert_eq!(
        ended_workflow_run(&pool, warm).await.run.state,
        WorkflowRunState::Completed
    );
    hold_the_later_boots(first_pids.path());
    let flags = TestDir::new();
    let flag = flags.file("crash-once");
    std::fs::write(&flag, b"").expect("write the crash flag");
    let input = json!({ "crash_flag": flag }).to_string();
    let run = start_when_open(&pool, HELD_CRASH_ONCE_FLOW, class, input.as_bytes()).await;
    until("the loss of the wake-up is recorded", END_WAIT, || async {
        let records = wake_up_records(database, run).await;
        records.iter().map(|(code, _)| *code).collect::<Vec<_>>()
            == [SeatEndCode::LostInReusedChildProcess]
    })
    .await;
    let first_stopped = first.stop().await;
    assert_stopped_clean(&first_stopped);
    let entry: (i16, i16) = database
        .client()
        .query_one(
            "SELECT q.state, r.execution_mode FROM perennial.perennial_wake_up_queue q \
             JOIN perennial.perennial_claim_routes r ON r.route_id = q.route_id \
             WHERE q.workflow_run_id = $1",
            &[&run],
        )
        .await
        .map(|row| (row.get(0), row.get(1)))
        .expect("read the wake-up entry");
    assert_eq!(
        entry,
        (1, ExecutionMode::Isolated.to_db_code()),
        "the run waits on its ISOLATED route"
    );
    (pool, run)
}

/// A wake-up confirmation (`confirmations::settle_confirmation`): a run lost
/// in a reused shared child (seat end 16) waits on its `ISOLATED` route until
/// a worker with isolated capacity claims it and runs it alone in a fresh
/// child. The probe holds the settle task of that confirmation twice: before
/// it settles the end, and after it settled the end and before it forgets the
/// run. No wake of the claim loop finds the run kept in either hold; once the
/// settle task forgets the run, the claim loop wakes and finds it forgotten.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claim_loop_woken_by_the_freed_seat_of_a_wake_up_confirmation_finds_it_forgotten() {
    let database = TestDatabase::create_empty().await;
    let (pool, run) = leave_a_run_lost_in_a_reused_child(&database).await;
    let mut hold = arm(HELD_CRASH_ONCE_FLOW, SettlePath::WakeUpConfirmation);
    let mut late = arm_at(
        HELD_CRASH_ONCE_FLOW,
        SettlePath::WakeUpConfirmation,
        HoldPoint::BeforeForget,
    );
    let second_pids = TestDir::new();
    let second_command = core_test_child_command(second_pids.path());
    let isolated_only = Children {
        isolated: 1,
        shared_async: 0,
        shared_thread: 0,
    };
    let second = RunningWorker::start(
        manifest_of(&database, &second_command, &isolated_only, &[]),
        definitions_with_the_confirmation_flows(),
    );
    assert_eq!(hold.reached(END_WAIT).await, run);
    assert_no_wake_finds_the_run_kept(&mut hold).await;
    hold.release();
    assert_eq!(late.reached(END_WAIT).await, run);
    assert_no_wake_finds_the_run_kept(&mut hold).await;
    late.release();
    assert_eq!(
        hold.next_wake(END_WAIT).await,
        FreedSeatWake::HeldRunForgotten,
        "the claim loop wakes on the freed seat once the confirmation is forgotten"
    );
    let detail = ended_workflow_run(&pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    let records: Vec<SeatEndCode> = wake_up_records(&database, run)
        .await
        .into_iter()
        .map(|(code, _)| code)
        .collect();
    assert_eq!(
        records,
        [
            SeatEndCode::LostInReusedChildProcess,
            SeatEndCode::WorkflowRunEnded,
        ]
    );
    pool.close();
    let second_stopped = second.stop().await;
    assert_stopped_clean(&second_stopped);
    database.drop().await;
}
