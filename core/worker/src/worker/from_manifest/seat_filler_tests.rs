//! The seat filler on PostgreSQL 18.2 with scripted children (real processes):
//! the seat of a run takes the next run that the worker claimed ahead while the
//! end write of the first run is still held in the worker. The probe
//! `seat_notify_probe` holds the settle task after the end came back from the
//! child and before its write.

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

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::claimed_ahead_tests::{manifest_of, ClaimLease};
use super::exit_tests::{count_of, until_count};
use super::seat_notify_probe::{arm, SettlePath};
use super::seat_notify_tests::definitions_of_task;
use super::serve_tests::{assert_nothing_left, assert_stopped_clean, RunningWorker};
use super::tests::{ended_run, registered_class, send_item_when_open, END_WAIT};
use crate::worker::executor::slots::scripted::child_answering_every_run_after;
use perennial_core_model::catalog::RunEndKind;
use perennial_core_model::core::worker_bounds::CLAIM_POLL_INTERVAL;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::history::enqueue::TaskSendItem;
use perennial_core_store::test_support::TestDatabase;

/// The task of the test: a name of its own, so its hold never holds the settle
/// task of another test's worker.
const HELD_END_WRITE_TASK: &str = "seat_filler.held_end_write";

/// How long the one child holds each run, in seconds: longer than the sends of
/// the test take, so the later runs are claimed ahead while the first one runs.
const HOLD_SECONDS: u32 = 2;

/// The longest from the end of a run to the begin of the next one on its seat. A
/// begin takes milliseconds. An idle claim loop polls after
/// [`CLAIM_POLL_INTERVAL`], which began before the first run did: a begin that
/// only this poll sends comes later than this bound.
const NEXT_BEGIN_BOUND: Duration = Duration::from_secs(1);
const _: () = assert!(
    HOLD_SECONDS as u64 + NEXT_BEGIN_BOUND.as_secs() < CLAIM_POLL_INTERVAL.as_secs(),
    "a poll of the claim loop comes after the bound of the next begin",
);

/// The attempts of `$1` that still have a queue entry: no end of theirs is
/// written.
const COUNT_WITHOUT_AN_END: &str = "SELECT count(*) FROM perennial.perennial_attempt_queue \
     WHERE task_run_id = ANY($1)";

/// The claimed, not begun attempts of `$1`.
const COUNT_CLAIMED: &str = "SELECT count(*) FROM perennial.perennial_attempt_queue \
     WHERE task_run_id = ANY($1) AND state = 2";

/// One seat and 3 runs, two of them claimed ahead. While the end write of the
/// first run is held, the seat runs both others to their written end. The end of
/// the first run is written once the write goes on: nothing of it is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seat_takes_its_next_run_while_the_end_write_of_the_last_one_waits() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run_after(Path::new(&pid_file), 7, HOLD_SECONDS);
    let mut hold = arm(HELD_END_WRITE_TASK, SettlePath::Attempt);
    let worker = RunningWorker::start(
        manifest_of(database.url(), &command, ClaimLease::Default),
        definitions_of_task(HELD_END_WRITE_TASK),
    );
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let item = TaskSendItem::new(HELD_END_WRITE_TASK, class, b"{}".to_vec());
    let mut sent = Vec::new();
    for _ in 0..3 {
        sent.push(send_item_when_open(&pool, &item).await);
    }
    until_count(
        &database,
        "two attempts are claimed ahead",
        COUNT_CLAIMED,
        &sent,
        2,
    )
    .await;

    let held = hold.reached(END_WAIT).await;
    let end_came_back: DateTime<Utc> = database
        .client()
        .query_one("SELECT perennial.perennial_now()", &[])
        .await
        .expect("read the clock of the database")
        .get(0);
    let others: Vec<Uuid> = sent.iter().copied().filter(|id| *id != held).collect();
    assert_eq!(others.len(), 2, "the held run is one of the sent ones");
    let mut begins = Vec::new();
    for id in &others {
        let record = ended_run(&pool, *id).await;
        assert_eq!(record.outcome, RunEndKind::Completed);
        begins.push(record.began_at.expect("the end records its begin"));
    }
    let next_begin = begins.iter().min().expect("two runs began");
    let waited = (*next_begin - end_came_back).to_std().unwrap_or_default();
    assert!(
        waited < NEXT_BEGIN_BOUND,
        "the free seat waited {waited:?} for its next run"
    );
    assert_eq!(
        count_of(&database, COUNT_WITHOUT_AN_END, &[held]).await,
        1,
        "the end write of the first run is still held"
    );

    hold.release();
    let record = ended_run(&pool, held).await;
    assert_eq!(record.outcome, RunEndKind::Completed);
    assert_eq!(record.final_attempt, Some(1), "the run ran once");
    pool.close();
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    assert_nothing_left(Path::new(&pid_file), &[&database]).await;
    database.drop().await;
}
