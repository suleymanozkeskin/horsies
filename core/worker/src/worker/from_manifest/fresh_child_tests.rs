//! The fresh isolated child of a task on PostgreSQL 18.2 with scripted
//! children (real processes): a task whose fresh child dies ends crashed
//! with the loss of its child; the retry of a run lost in a reused child
//! (seat end 16) runs alone in a fresh child, on a worker that started
//! after the worker that saw the loss stopped (the stored seat end of the
//! replaced attempt decides, not the memory of a worker). Each stop leaves
//! no child process.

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
use uuid::Uuid;

use super::exit_tests::{count_of, recorded_pids, send_tasks, until_count};
use super::serve_tests::RunningWorker;
use super::tests::{
    definitions, ended_run, registered_class, send_when_open, until, worker_document_on,
    worker_manifest_on, END_WAIT, TASK_NAME,
};
use super::*;
use crate::worker::executor::slots::dispatch::LOST_CHILD_REASON_PREFIX;
use crate::worker::executor::slots::scripted::{
    isolated_child_dying_at_its_run, isolated_child_dying_at_its_run_or_slow_to_ready,
    isolated_child_ending_at_its_run, process_ended, runs_by_child_log, RunDeath,
};
use perennial_core_model::catalog::{ChildProcessExitKind, RunEndKind, SeatEndCode};
use perennial_core_model::core::declarations::TaskOptionsSpec;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::test_support::TestDatabase;

/// The stored options of an isolated task whose retry policy retries the
/// loss in a reused child twice, 600 s apart: no retry comes due while a
/// test waits, so the test moves the due time of the retry itself.
pub(super) const RETRIES_A_REUSED_CHILD_LOSS: &str = r#"{"retry_policy":{"max_retries":2,"intervals_micros":[600000000,600000000],"backoff_strategy":"fixed","jitter_percent":0,"max_delay_micros":null,"retry_for":["ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED"]},"good_until":null,"timeout_micros":null,"execution":"ISOLATED","cancel_grace_micros":null}"#;

/// Counts the end of the run `$1`, and the superseded row of its attempt 2
/// (its retry lost again).
const RETRY_ENDED_OR_LOST_AGAIN: &str = "SELECT \
    (SELECT count(*) FROM perennial.perennial_task_run_ends WHERE task_run_id = ANY($1)) \
    + (SELECT count(*) FROM perennial.perennial_task_run_superseded_attempts \
       WHERE task_run_id = ANY($1) AND attempt = 2)";

/// The definitions of [`definitions`] whose task retries the loss in a
/// reused child ([`RETRIES_A_REUSED_CHILD_LOSS`]).
fn definitions_retrying_a_reused_child_loss() -> AppDefinitions {
    let mut definitions = definitions();
    for task in &mut definitions.tasks {
        assert_eq!(task.name, TASK_NAME);
        task.options =
            TaskOptionsSpec::from_encoded(RETRIES_A_REUSED_CHILD_LOSS.as_bytes().to_vec());
    }
    definitions
}

/// The runs that the children of the command with the pid file `pid_file`
/// took, in order: the pid of the child and the task run.
fn runs_by_child(pid_file: &Path) -> Vec<(libc::pid_t, Uuid)> {
    std::fs::read_to_string(runs_by_child_log(pid_file))
        .expect("a child logged its runs")
        .lines()
        .map(|line| {
            let (pid, id) = line
                .split_once(' ')
                .expect("a line is a pid and a task run");
            (
                pid.parse().expect("a pid"),
                id.parse().expect("a task run id"),
            )
        })
        .collect()
}

/// The child of every pid in `pid_file` ended.
pub(super) fn every_child_ended(pid_file: &Path) {
    for pid in recorded_pids(pid_file) {
        assert!(process_ended(pid), "the child {pid} ended");
    }
}

/// A task whose isolated child dies with it at its first run (a fresh child
/// that held only it) ends crashed, blamed: seat end 8,
/// `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`, the signal as its exit facts, and
/// the loss of the child (`Worker child lost: ... signal 9`) as its
/// message, written once by the one settle of the exit of the child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_whose_fresh_child_dies_ends_crashed_with_the_loss_of_its_child() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("children.pids");
    let command = isolated_child_dying_at_its_run(Path::new(&pid_file), 1);
    let worker = RunningWorker::start(worker_manifest_on(database.url(), &command), definitions());

    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let task_run_id = send_when_open(&pool, class, br#"{"n":0}"#).await;
    let record = ended_run(&pool, task_run_id).await;
    pool.close();
    assert_eq!(record.outcome, RunEndKind::Failed);
    assert_eq!(
        record.ended_how,
        Some(SeatEndCode::CrashedAloneInFreshChildProcess),
        "crashed alone in a fresh child"
    );
    assert_eq!(
        record.error_code.as_deref(),
        Some("ATTEMPT_CRASHED_ITS_CHILD_PROCESS")
    );
    assert_eq!(
        (record.exit_kind, record.exit_value),
        (Some(ChildProcessExitKind::OsSignal), Some(9))
    );
    let message = record
        .error_message
        .expect("the end has the loss as its message");
    assert!(message.starts_with(LOST_CHILD_REASON_PREFIX), "{message}");
    assert!(message.contains("signal 9"), "{message}");

    let _stopped = worker.stop().await;
    every_child_ended(Path::new(&pid_file));
    database.drop().await;
}

/// The end of a task whose fresh isolated child ends itself with `code` at its
/// first run, while it holds it.
async fn end_of_a_fresh_child_that_exits_with(
    code: i32,
) -> perennial_core_store::history::reads::detail::TaskRunEndRecord {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("children.pids");
    let command =
        isolated_child_ending_at_its_run(Path::new(&pid_file), 1, RunDeath::ExitsWith(code));
    let worker = RunningWorker::start(worker_manifest_on(database.url(), &command), definitions());
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let task_run_id = send_when_open(&pool, class, br#"{"n":0}"#).await;
    let record = ended_run(&pool, task_run_id).await;
    pool.close();
    let _stopped = worker.stop().await;
    every_child_ended(Path::new(&pid_file));
    database.drop().await;
    record
}

/// A fresh child that passed its memory limit (exit 81) with one run ends that
/// run with the memory limit, blamed: seat end 32,
/// `ATTEMPT_PASSED_CHILD_MEMORY_LIMIT`, the exit code as its exit facts.
/// Before, it was a crash (`ATTEMPT_CRASHED_ITS_CHILD_PROCESS`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_whose_fresh_child_passes_its_memory_limit_ends_with_the_memory_limit() {
    let record = end_of_a_fresh_child_that_exits_with(81).await;
    assert_eq!(record.outcome, RunEndKind::Failed);
    assert_eq!(
        record.ended_how,
        Some(SeatEndCode::MemoryLimitAloneInFreshChildProcess)
    );
    assert_eq!(
        record.error_code.as_deref(),
        Some("ATTEMPT_PASSED_CHILD_MEMORY_LIMIT")
    );
    assert_eq!(
        (record.exit_kind, record.exit_value),
        (Some(ChildProcessExitKind::ExitCode), Some(81))
    );
}

/// A fresh child whose core stopped after a body began in it (exit 80) with
/// one run blames that run, as any other death: the body can have caused the
/// defect. Seat end 8, `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`, and the exit facts
/// keep the exit 80, so the quarantine of a run that does it each time names it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_whose_fresh_child_core_stops_after_a_body_began_is_blamed() {
    let record = end_of_a_fresh_child_that_exits_with(80).await;
    assert_eq!(record.outcome, RunEndKind::Failed);
    assert_eq!(
        record.ended_how,
        Some(SeatEndCode::CrashedAloneInFreshChildProcess)
    );
    assert_eq!(
        record.error_code.as_deref(),
        Some("ATTEMPT_CRASHED_ITS_CHILD_PROCESS")
    );
    assert_eq!(
        (record.exit_kind, record.exit_value),
        (Some(ChildProcessExitKind::CoreStopped), Some(80))
    );
}

/// A fresh child that ended at a defect of Perennial before any body began in
/// it (exit 86) ends its run as a seat defect, not blamed: seat end 25,
/// `ATTEMPT_LOST_SEAT_DEFECT`. No code of the run can have caused it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_whose_fresh_child_ends_at_a_defect_before_any_body_is_a_seat_defect() {
    let record = end_of_a_fresh_child_that_exits_with(86).await;
    assert_eq!(record.outcome, RunEndKind::Failed);
    assert_eq!(record.ended_how, Some(SeatEndCode::SeatDefect));
    assert_eq!(
        record.error_code.as_deref(),
        Some("ATTEMPT_LOST_SEAT_DEFECT")
    );
    assert_eq!(
        (record.exit_kind, record.exit_value),
        (Some(ChildProcessExitKind::ExitCode), Some(86))
    );
}

/// Sends one task of `max_attempts` attempts and waits until it ended.
async fn sent_and_ended(
    pool: &perennial_core_db::db::CorePool,
    class: i16,
    max_attempts: i16,
) -> perennial_core_store::history::reads::detail::TaskRunEndRecord {
    let sent = send_tasks(pool, class, 1, max_attempts).await;
    ended_run(pool, sent[0]).await
}

/// A run lost in a reused isolated child (seat end 16, not blamed) retries;
/// the worker that saw the loss stops before the retry is due; a worker
/// started later, whose child already ran another task, claims the retry
/// and runs it alone in a fresh child: the stored seat end of the replaced
/// attempt keeps the fresh-process rule across the stop of the worker. Its
/// fresh child answers, so the run completes at attempt 2.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retry_of_a_run_lost_in_a_reused_child_runs_in_a_fresh_child_on_a_later_worker() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("children.pids");
    let command = isolated_child_dying_at_its_run(Path::new(&pid_file), 2);
    let manifest = worker_manifest_on(database.url(), &command);
    let first = RunningWorker::start(manifest.clone(), definitions_retrying_a_reused_child_loss());
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let warm = sent_and_ended(&pool, class, 1).await;
    assert_eq!(warm.outcome, RunEndKind::Completed);
    let lost = send_tasks(&pool, class, 1, 3).await;
    until_count(
        &database,
        "the run lost in a reused child waits for its retry",
        "SELECT count(*) FROM perennial.perennial_task_run_superseded_attempts s \
         JOIN perennial.perennial_attempt_queue q ON q.task_run_id = s.task_run_id \
         WHERE s.task_run_id = ANY($1) AND s.attempt = 1 AND s.ended_how = 16 \
           AND q.attempt = 2 AND q.state = 1",
        &lost,
        1,
    )
    .await;
    let _first_stopped = first.stop().await;

    let later = RunningWorker::start(manifest, definitions_retrying_a_reused_child_loss());
    let other = sent_and_ended(&pool, class, 1).await;
    assert_eq!(other.outcome, RunEndKind::Completed);
    let moved = database
        .client()
        .execute(
            "UPDATE perennial.perennial_attempt_queue SET due_at = perennial.perennial_now() \
             WHERE task_run_id = $1 AND state = 1",
            &[&lost[0]],
        )
        .await
        .expect("make the retry due");
    assert_eq!(moved, 1, "the retry waits");
    until("the retry ends, or is lost again", END_WAIT, || async {
        count_of(&database, RETRY_ENDED_OR_LOST_AGAIN, &lost).await > 0
    })
    .await;
    let lost_again = count_of(
        &database,
        "SELECT count(*) FROM perennial.perennial_task_run_superseded_attempts \
         WHERE task_run_id = ANY($1) AND attempt = 2",
        &lost,
    )
    .await;
    assert_eq!(
        lost_again, 0,
        "the retry was not lost in a reused child again"
    );
    let retried = ended_run(&pool, lost[0]).await;
    pool.close();
    assert_eq!(retried.outcome, RunEndKind::Completed);
    assert_eq!(retried.final_attempt, Some(2), "the retry ran once, alone");
    assert_fresh_child_of_the_retry(Path::new(&pid_file), lost[0], other.task_run_id);

    let _later_stopped = later.stop().await;
    every_child_ended(Path::new(&pid_file));
    database.drop().await;
}

/// The runs of the children show the loss in a reused child and the retry
/// in a fresh one: the first run of `lost` was the second run of its child,
/// and its retry is the first run of a child other than the one that ran
/// `other` on the later worker.
fn assert_fresh_child_of_the_retry(pid_file: &Path, lost: Uuid, other: Uuid) {
    let runs = runs_by_child(pid_file);
    let at = |task_run_id: Uuid| -> Vec<usize> {
        runs.iter()
            .enumerate()
            .filter(|(_, (_, id))| *id == task_run_id)
            .map(|(index, _)| index)
            .collect()
    };
    let runs_before = |index: usize| -> usize {
        let pid = runs[index].0;
        runs[..index].iter().filter(|(ran, _)| *ran == pid).count()
    };
    let lost_runs = at(lost);
    assert_eq!(lost_runs.len(), 2, "{runs:?}");
    assert_eq!(
        runs_before(lost_runs[0]),
        1,
        "lost in a reused child: {runs:?}"
    );
    let other_run = at(other)[0];
    assert_ne!(runs[lost_runs[1]].0, runs[other_run].0, "{runs:?}");
    assert_eq!(
        runs_before(lost_runs[1]),
        0,
        "the retry ran in a fresh child: {runs:?}"
    );
}

/// The claim lease of the worker of
/// [`a_confirmation_that_waits_for_its_fresh_child_keeps_its_claim_while_the_worker_lives`].
pub(super) const SHORT_CLAIM_LEASE_MICROS: u64 = 2_000_000;

/// How long the fresh child of that test takes to become ready: about three
/// claim leases.
const FRESH_CHILD_READY_AFTER: Duration = Duration::from_secs(6);

/// The claim of the run `$1` at attempt 2: its generation, its lease end,
/// and the database clock.
const CLAIM_OF_THE_RETRY: &str = "SELECT claim_generation, lease_until, \
    perennial.perennial_now() \
    FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 AND state = 2";

/// A retry of a run lost in a reused child is claimed by the worker while
/// the child of its seat is a reused one, and waits for its fresh child,
/// the third child of the command, which becomes ready only after about
/// three claim leases.
/// While the worker lives, the claim stays its own: its state stays claimed
/// with the same generation, its lease end moves past the end of the first
/// lease (the renewal of the worker), the database clock passes the first
/// lease end, and the retry runs alone at attempt 2 when its child is
/// ready.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_confirmation_that_waits_for_its_fresh_child_keeps_its_claim_while_the_worker_lives() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let tickets = TestDir::new();
    let pid_file = dir.file("children.pids");
    let command = isolated_child_dying_at_its_run_or_slow_to_ready(
        Path::new(&pid_file),
        2,
        &tickets,
        3,
        FRESH_CHILD_READY_AFTER,
    );
    let mut document = worker_document_on(database.url(), &command);
    document["claim"]["claim_lease"] =
        json!({"kind": "MICROSECONDS", "micros": SHORT_CLAIM_LEASE_MICROS});
    let worker = RunningWorker::start(
        parsed(&document),
        definitions_retrying_a_reused_child_loss(),
    );
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let warm = sent_and_ended(&pool, class, 1).await;
    assert_eq!(warm.outcome, RunEndKind::Completed);
    let lost = send_tasks(&pool, class, 1, 3).await;
    until_count(
        &database,
        "the run lost in a reused child waits for its retry",
        "SELECT count(*) FROM perennial.perennial_task_run_superseded_attempts s \
         JOIN perennial.perennial_attempt_queue q ON q.task_run_id = s.task_run_id \
         WHERE s.task_run_id = ANY($1) AND s.attempt = 1 AND s.ended_how = 16 \
           AND q.attempt = 2 AND q.state = 1",
        &lost,
        1,
    )
    .await;
    let other = sent_and_ended(&pool, class, 1).await;
    assert_eq!(other.outcome, RunEndKind::Completed);
    let moved = database
        .client()
        .execute(
            "UPDATE perennial.perennial_attempt_queue SET due_at = perennial.perennial_now() \
             WHERE task_run_id = $1 AND state = 1",
            &[&lost[0]],
        )
        .await
        .expect("make the retry due");
    assert_eq!(moved, 1, "the retry waits");

    let (generation, first_lease_end) = claim_of_the_retry_when_claimed(&database, lost[0]).await;
    let past_first_lease_end =
        wait_past_the_lease_end(&database, lost[0], generation, first_lease_end).await;
    assert!(
        past_first_lease_end > first_lease_end,
        "the renewal moved the lease end of the waiting claim: {past_first_lease_end:?} after \
         {first_lease_end:?}"
    );

    let retried = ended_run(&pool, lost[0]).await;
    pool.close();
    assert_eq!(retried.outcome, RunEndKind::Completed);
    assert_eq!(retried.final_attempt, Some(2), "the retry ran once, alone");
    let _stopped = worker.stop().await;
    every_child_ended(Path::new(&pid_file));
    database.drop().await;
}

/// The generation and the first lease end of the claim of the retry of
/// `task_run_id`, once the worker claimed it.
pub(super) async fn claim_of_the_retry_when_claimed(
    database: &TestDatabase,
    task_run_id: Uuid,
) -> (i64, chrono::DateTime<chrono::Utc>) {
    let claim = std::sync::Mutex::new(None);
    let slot = &claim;
    until(
        "the worker claims the retry",
        END_WAIT,
        move || async move {
            let row = database
                .client()
                .query_opt(CLAIM_OF_THE_RETRY, &[&task_run_id])
                .await
                .expect("read the claim");
            let found = row.map(|row| {
                (
                    row.get::<_, i64>(0),
                    row.get::<_, chrono::DateTime<chrono::Utc>>(1),
                )
            });
            let claimed = found.is_some();
            *slot.lock().expect("the slot is not poisoned") = found;
            claimed
        },
    )
    .await;
    let claimed = claim.lock().expect("the slot is not poisoned").take();
    claimed.expect("the claim was read")
}

/// Polls the claim of the retry until the database clock passes
/// `first_lease_end`, and fails when the claim is not the same claim of the
/// worker at any poll. Answers the lease end that the claim holds then.
pub(super) async fn wait_past_the_lease_end(
    database: &TestDatabase,
    task_run_id: Uuid,
    generation: i64,
    first_lease_end: chrono::DateTime<chrono::Utc>,
) -> chrono::DateTime<chrono::Utc> {
    let lease_end = std::sync::Mutex::new(None);
    let slot = &lease_end;
    until(
        "the clock passes the first lease end",
        END_WAIT,
        move || async move {
            let row = database
                .client()
                .query_opt(CLAIM_OF_THE_RETRY, &[&task_run_id])
                .await
                .expect("read the claim");
            let Some(row) = row else {
                panic!("the claim of the retry was released or ended before the first lease end");
            };
            assert_eq!(row.get::<_, i64>(0), generation, "the same claim");
            *slot.lock().expect("the slot is not poisoned") =
                Some(row.get::<_, chrono::DateTime<chrono::Utc>>(1));
            row.get::<_, chrono::DateTime<chrono::Utc>>(2) > first_lease_end
        },
    )
    .await;
    let read = lease_end.lock().expect("the slot is not poisoned").take();
    read.expect("the lease end was read")
}
