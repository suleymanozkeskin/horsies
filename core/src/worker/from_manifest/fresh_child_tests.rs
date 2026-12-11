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

use uuid::Uuid;

use super::exit_tests::{count_of, recorded_pids, send_tasks, until_count};
use super::serve_tests::RunningWorker;
use super::tests::{
    definitions, ended_run, registered_class, send_when_open, until, worker_manifest_on, END_WAIT,
    TASK_NAME,
};
use super::*;
use crate::broker::pools::session_core_pool_for_test_url;
use crate::broker::registries::TaskOptionsSpec;
use crate::catalog::RunEndKind;
use crate::test_support::TestDatabase;
use crate::worker::executor::slots::dispatch::LOST_CHILD_REASON_PREFIX;
use crate::worker::executor::slots::scripted::{
    isolated_child_dying_at_its_run, process_ended, runs_by_child_log, TestDir,
};

/// The stored options of an isolated task whose retry policy retries the
/// loss in a reused child twice, 600 s apart: no retry comes due while a
/// test waits, so the test moves the due time of the retry itself.
const RETRIES_A_REUSED_CHILD_LOSS: &str = r#"{"retry_policy":{"max_retries":2,"intervals_seconds":[600,600],"backoff_strategy":"fixed","jitter":false,"max_delay_seconds":null,"retry_for":["ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED"]},"good_until":null,"timeout_ms":null,"execution":"ISOLATED","cancel_grace_ms":null}"#;

/// Counts the end of the run `$1`, and the superseded row of its attempt 2
/// (its retry lost again).
const RETRY_ENDED_OR_LOST_AGAIN: &str = "SELECT \
    (SELECT count(*) FROM horsies.horsies_task_run_ends WHERE task_run_id = ANY($1)) \
    + (SELECT count(*) FROM horsies.horsies_task_run_superseded_attempts \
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
fn every_child_ended(pid_file: &Path) {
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
    assert_eq!(record.ended_how, Some(8), "crashed alone in a fresh child");
    assert_eq!(
        record.error_code.as_deref(),
        Some("ATTEMPT_CRASHED_ITS_CHILD_PROCESS")
    );
    assert_eq!((record.exit_kind, record.exit_value), (Some(1), Some(9)));
    let message = record
        .error_message
        .expect("the end has the loss as its message");
    assert!(message.starts_with(LOST_CHILD_REASON_PREFIX), "{message}");
    assert!(message.contains("signal 9"), "{message}");

    let _stopped = worker.stop().await;
    every_child_ended(Path::new(&pid_file));
    database.drop().await;
}

/// Sends one task of `max_attempts` attempts and waits until it ended.
async fn sent_and_ended(
    pool: &crate::db::CorePool,
    class: i16,
    max_attempts: i16,
) -> crate::core::history::reads::detail::TaskRunEndRecord {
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
        "SELECT count(*) FROM horsies.horsies_task_run_superseded_attempts s \
         JOIN horsies.horsies_attempt_queue q ON q.task_run_id = s.task_run_id \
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
            "UPDATE horsies.horsies_attempt_queue SET due_at = horsies.horsies_now() \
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
        "SELECT count(*) FROM horsies.horsies_task_run_superseded_attempts \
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
