//! A live test of the connections that a shared child keeps for database steps:
//! the open steps of a child hold only those, so the other wake-ups on its seats
//! write as if no step was open. The worker runs in this test process, and its
//! child is a real process of the core test child.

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

use super::serve_tests::{assert_stopped_clean, RunningWorker};
use super::step_stop_tests::{
    hold_the_step_lock, lock_step_definitions, sessions_that_wait, STEP_LOCK,
};
use super::test_child::step_bodies::LOCK_STEP_FLOW;
use super::test_child::{core_test_child_command, LEAF_FLOW};
use super::tests::{until, END_WAIT};
use super::wake_up_seat_tests::{manifest_document_of, Children, Workflow};
use super::wake_up_tests::{
    assert_nothing_left, ended_workflow_run, start_when_open, workflow_class,
};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::test_support::TestDatabase;

/// The connections of the child for its database steps.
const STEP_CONNECTIONS: usize = 2;

/// The seats of the child: one for each connection of the steps, one for a step
/// that waits for a connection, and one for a run with no database step. The
/// pool of the wake-ups has two connections for them.
const SEATS: usize = STEP_CONNECTIONS + 2;

/// The longest time to the end of a run that starts no step: below the time
/// limit of a wake-up (60 s), at which the open steps give their connections
/// back.
const OTHER_RUN_ENDS_WITHIN: Duration = Duration::from_secs(20);

/// A worker on the database at `url` with one shared async child of [`SEATS`]
/// seats and [`STEP_CONNECTIONS`] connections for database steps.
fn worker_with_step_connections(url: &str, pid_directory: &Path) -> RunningWorker {
    let mode = ExecutionMode::SharedAsync;
    let children = Children {
        isolated: 0,
        shared_async: 1,
        shared_thread: 0,
    };
    let command = core_test_child_command(pid_directory);
    let mut document = manifest_document_of(url, &command, &children, &[]);
    let profile = &mut document["profiles"]["one_isolated"];
    profile["shared_async"]["seats"] = json!(SEATS);
    profile["shared_async"]["database_step_connections"] = json!(STEP_CONNECTIONS);
    profile["claim"]["per_queue_per_pass"] = json!({"kind": "TASKS", "tasks": SEATS});
    let no_step = Workflow {
        name: LEAF_FLOW,
        form: WorkflowForm::DurableFunction,
        mode,
        steps: Vec::new(),
    };
    RunningWorker::start(
        parsed(&document),
        lock_step_definitions(mode, vec![no_step]),
    )
}

/// Two steps hold both connections of the steps and wait for a lock, and a
/// third step waits for a connection. A run with no database step ends on the
/// same child meanwhile. When the lock is free, each step runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_steps_do_not_hold_back_the_other_wake_ups_of_their_child() {
    let database = TestDatabase::create_empty().await;
    let pids = TestDir::new();
    let worker = worker_with_step_connections(database.url(), pids.path());
    let holder = hold_the_step_lock(&database).await;
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 1);
    let input = json!({ "lock": STEP_LOCK }).to_string();
    let mut with_a_step = Vec::new();
    for _run in 0..=STEP_CONNECTIONS {
        with_a_step.push(start_when_open(&pool, LOCK_STEP_FLOW, class, input.as_bytes()).await);
    }
    until("the steps hold their connections", END_WAIT, || async {
        sessions_that_wait(&database).await == STEP_CONNECTIONS
    })
    .await;

    let with_no_step = start_when_open(&pool, LEAF_FLOW, class, b"{}").await;
    let ended = tokio::time::timeout(
        OTHER_RUN_ENDS_WITHIN,
        ended_workflow_run(&pool, with_no_step),
    )
    .await
    .expect("a run with no database step ends while the steps hold their connections");

    assert_eq!(ended.run.state, WorkflowRunState::Completed);
    assert_eq!(
        sessions_that_wait(&database).await,
        STEP_CONNECTIONS,
        "the third step waits for a connection of the steps"
    );
    drop(holder);
    for run in with_a_step {
        let detail = ended_workflow_run(&pool, run).await;
        assert_eq!(detail.run.state, WorkflowRunState::Completed);
    }
    pool.close();
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    let _children = assert_nothing_left(pids.path(), &database).await;
    database.drop().await;
}
