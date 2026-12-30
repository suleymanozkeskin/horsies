//! Tests of the timers of workflow runs through a worker: a sleep ends at its
//! time, and one that came due while no worker ran fires once when a worker
//! starts.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::serve_tests::{assert_stopped_clean, RunningWorker};
use super::test_child::timer_bodies::{SLEEP_FLOW, SLEEP_LENGTH};
use super::test_child::{core_test_child_command, FLOW_OUTPUT};
use super::tests::{until, END_WAIT};
use super::wake_up_seat_tests::{app_definitions, manifest_of, Children, Workflow};
use super::wake_up_tests::{
    assert_nothing_left, ended_workflow_run, start_when_open, wake_up_records, workflow_class,
};
use perennial_core_model::catalog::{SeatEndCode, WorkflowRunState};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::worker_bounds::CLAIM_POLL_INTERVAL;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::history::reads::detail::DecodedValue;
use perennial_core_store::test_support::TestDatabase;

/// The time that passes after the sleep's due time while no worker runs.
const ABSENCE_MARGIN: Duration = Duration::from_secs(1);

/// A worker of the core test child on `database` with one isolated child
/// and the sleeping function; its child records its pid in `pid_directory`.
fn sleeping_worker(database: &TestDatabase, pid_directory: &TestDir) -> RunningWorker {
    let workflows = vec![Workflow {
        name: SLEEP_FLOW,
        form: WorkflowForm::DurableFunction,
        mode: ExecutionMode::Isolated,
        steps: Vec::new(),
    }];
    let children = Children {
        isolated: 1,
        shared_async: 0,
        shared_thread: 0,
    };
    let command = core_test_child_command(pid_directory.path());
    let manifest = manifest_of(database, &command, &children, &[]);
    RunningWorker::start(manifest, app_definitions(&[], workflows))
}

/// The due time of the open wait of `run`, once its first wake-up wrote it.
async fn open_wait_due(database: &TestDatabase, run: Uuid) -> Option<DateTime<Utc>> {
    database
        .client()
        .query_opt(
            "SELECT due_at FROM perennial.perennial_workflow_run_open_waits WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the open wait")
        .map(|row| row.get(0))
}

/// The steps of `run` that ended: a sleep ends once.
async fn ended_steps(database: &TestDatabase, run: Uuid) -> i64 {
    database
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND ended_at IS NOT NULL",
            &[&run],
        )
        .await
        .expect("count the ended steps")
        .get(0)
}

/// The notice of a sleeping run goes out when its first wake-up suspends, and
/// none comes when the sleep is due: the worker reads the due time of the entry
/// and claims the wake-up then, long before its safety poll.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sleep_ends_at_its_time_on_a_worker_with_nothing_else_to_do() {
    let database = TestDatabase::create_empty().await;
    let pids = TestDir::new();
    let worker = sleeping_worker(&database, &pids);
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let run = start_when_open(&pool, SLEEP_FLOW, class, b"{}").await;
    until("the first wake-up sleeps", END_WAIT, || async {
        open_wait_due(&database, run).await.is_some()
    })
    .await;
    let due = open_wait_due(&database, run).await.expect("the open wait");
    let detail = ended_workflow_run(&pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    let ended_at = detail.run.ended_at.expect("an ended run has its end time");
    let late = (ended_at - due)
        .to_std()
        .expect("never before the due time");
    assert!(
        late < CLAIM_POLL_INTERVAL / 4,
        "the run ended {late:?} after the sleep was due; the safety poll is {CLAIM_POLL_INTERVAL:?}"
    );
    pool.close();
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    let _children = assert_nothing_left(pids.path(), &database).await;
    database.drop().await;
}

/// A durable function sleeps and the worker stops; the sleep comes due
/// while no worker runs. A worker that starts later claims the due
/// wake-up, ends the sleep once, and the run ends: never before the due
/// time, and with one wake-up record for each wake-up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sleep_that_came_due_while_no_worker_ran_fires_once_when_a_worker_starts() {
    let database = TestDatabase::create_empty().await;
    let first_pids = TestDir::new();
    let first = sleeping_worker(&database, &first_pids);
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let run = start_when_open(&pool, SLEEP_FLOW, class, b"{}").await;
    until("the first wake-up sleeps", END_WAIT, || async {
        open_wait_due(&database, run).await.is_some()
    })
    .await;
    let due = open_wait_due(&database, run).await.expect("the open wait");
    let first_stopped = first.stop().await;
    assert_stopped_clean(&first_stopped);
    tokio::time::sleep(SLEEP_LENGTH + ABSENCE_MARGIN).await;
    assert_eq!(ended_steps(&database, run).await, 0, "no worker ended it");
    let second_pids = TestDir::new();
    let second = sleeping_worker(&database, &second_pids);
    let detail = ended_workflow_run(&pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert_eq!(
        detail.result_or_error,
        Some(DecodedValue::Decoded(FLOW_OUTPUT.to_vec()))
    );
    let ended_at = detail.run.ended_at.expect("an ended run has its end time");
    assert!(
        ended_at >= due,
        "never before the due time: {ended_at} < {due}"
    );
    assert_eq!(ended_steps(&database, run).await, 1, "the sleep ended once");
    let records: Vec<SeatEndCode> = wake_up_records(&database, run)
        .await
        .into_iter()
        .map(|(code, _exit)| code)
        .collect();
    assert_eq!(
        records,
        [SeatEndCode::ReArmed, SeatEndCode::WorkflowRunEnded],
        "one wake-up before the absence and one after it"
    );
    pool.close();
    let second_stopped = second.stop().await;
    assert_stopped_clean(&second_stopped);
    let _children = assert_nothing_left(second_pids.path(), &database).await;
    let _first_children = assert_nothing_left(first_pids.path(), &database).await;
    database.drop().await;
}
