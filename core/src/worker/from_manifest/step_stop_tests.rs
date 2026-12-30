//! Tests of the stop of a worker while the database steps of its wake-ups wait
//! in a statement. The stop cancels the statement of each step, also when the
//! steps hold every connection of their child process: the wake-ups end at
//! once, no child is killed, and no run is blamed. A step whose cancel request
//! is lost keeps its worker waiting for the drain time only.
//!
//! Each worker runs in this test process, and its children are real processes
//! of the core test child.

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

use super::loss_tests::{crash_count_and_placement, DRAIN_PAST_THE_CANCEL_GRACE_MICROS};
use super::serve_tests::{assert_stopped_clean, RunningWorker};
use super::test_child::step_bodies::{LOCK_STEP, LOCK_STEP_FLOW};
use super::test_child::{core_test_child_command, recorded_child_pids, FLOW_OUTPUT};
use super::tests::{until, END_WAIT};
use super::wake_up_seat_tests::{app_definitions, manifest_document_of, Children, Workflow};
use super::wake_up_tests::{
    assert_nothing_left, ended_workflow_run, start_when_open, wake_up_records, workflow_class,
};
use crate::worker::executor::slots::scripted::process_ended;
use perennial_core_durable::durable::wake_up::DEFAULT_WAKE_UP_CANCEL_GRACE_MICROS;
use perennial_core_model::catalog::{ChildProcessExitKind, SeatEndCode, WorkflowRunState};
use perennial_core_model::core::declarations::AppDefinitions;
use perennial_core_model::core::declarations::{
    TaskDeclaration, TaskOptionsSpec, TaskPlacement, WaitTarget, WorkflowForm,
};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::history::reads::detail::DecodedValue;
use perennial_core_store::test_support::fault_proxy::{CancelRequestRule, TaskFaultProxy};
use perennial_core_store::test_support::TestDatabase;

/// The advisory lock that a test holds while the steps wait for it.
pub(super) const STEP_LOCK: i64 = 88_143;

/// The longest time from the stop of a worker to the end of a wake-up whose
/// step waits in a statement: below the drain time of the worker, at which it
/// kills its children.
const STOPPED_WITHIN: Duration = Duration::from_micros(DEFAULT_WAKE_UP_CANCEL_GRACE_MICROS);

/// The seats of the one child of `mode`, which is also the count of its
/// connections (`Children`).
const fn seats_of(mode: ExecutionMode) -> usize {
    match mode {
        ExecutionMode::Isolated => 1,
        ExecutionMode::SharedAsync | ExecutionMode::SharedThread => 2,
    }
}

/// The definitions of an app that runs the wake-ups of [`LOCK_STEP_FLOW`] in
/// `mode`, with the workflows `others`.
pub(super) fn lock_step_definitions(mode: ExecutionMode, others: Vec<Workflow>) -> AppDefinitions {
    let mut workflows = others;
    workflows.push(Workflow {
        name: LOCK_STEP_FLOW,
        form: WorkflowForm::DurableFunction,
        mode,
        steps: vec![WaitTarget::Task(LOCK_STEP.to_owned())],
    });
    let mut definitions = app_definitions(&[], workflows);
    definitions.tasks.push(TaskDeclaration {
        name: LOCK_STEP.to_owned(),
        placement: TaskPlacement::DatabaseStep,
        options: TaskOptionsSpec::from_encoded(b"{}".to_vec()),
        published_value_names: Vec::new(),
    });
    definitions
}

/// A worker on the database at `url` that serves [`LOCK_STEP_FLOW`] on one
/// child of `mode`; its children record their pids in `pid_directory`.
fn lock_step_worker(url: &str, pid_directory: &Path, mode: ExecutionMode) -> RunningWorker {
    let one_of = |child_mode: ExecutionMode| u32::from(child_mode == mode);
    let children = Children {
        isolated: one_of(ExecutionMode::Isolated),
        shared_async: one_of(ExecutionMode::SharedAsync),
        shared_thread: one_of(ExecutionMode::SharedThread),
    };
    let command = core_test_child_command(pid_directory);
    let mut document = manifest_document_of(url, &command, &children, &[]);
    document["profiles"]["one_isolated"]["drain_timeout_micros"] =
        json!(DRAIN_PAST_THE_CANCEL_GRACE_MICROS);
    let definitions = lock_step_definitions(mode, Vec::new());
    RunningWorker::start(parsed(&document), definitions)
}

/// The sessions of `database` that wait for an advisory lock.
pub(super) async fn sessions_that_wait(database: &TestDatabase) -> usize {
    let waiting: i64 = database
        .client()
        .query_one(
            "SELECT count(*) FROM pg_stat_activity \
             WHERE datname = current_database() AND wait_event_type = 'Lock' \
               AND wait_event = 'advisory'",
            &[],
        )
        .await
        .expect("read the waiting sessions")
        .get(0);
    usize::try_from(waiting).expect("a count")
}

/// A session of its own that holds [`STEP_LOCK`] until it is dropped.
pub(super) async fn hold_the_step_lock(database: &TestDatabase) -> tokio_postgres::Client {
    let holder = perennial_core_store::test_support::connect(database.url()).await;
    let _locked = holder
        .execute("SELECT pg_advisory_lock($1)", &[&STEP_LOCK])
        .await
        .expect("take the lock of the steps");
    holder
}

/// Starts as many runs of [`LOCK_STEP_FLOW`] as the one child of `mode` has
/// seats, and returns them when each one's step waits for the held lock.
async fn runs_whose_steps_wait(database: &TestDatabase, mode: ExecutionMode) -> Vec<Uuid> {
    let class = workflow_class(database).await;
    let pool = session_core_pool_for_test_url(database.url(), 1);
    let input = json!({ "lock": STEP_LOCK }).to_string();
    let mut runs = Vec::new();
    for _seat in 0..seats_of(mode) {
        runs.push(start_when_open(&pool, LOCK_STEP_FLOW, class, input.as_bytes()).await);
    }
    pool.close();
    until("each step waits for the held lock", END_WAIT, || async {
        sessions_that_wait(database).await == runs.len()
    })
    .await;
    runs
}

/// Runs each of `runs` to its end on a later worker whose steps get the lock.
async fn assert_the_runs_go_on(database: &TestDatabase, mode: ExecutionMode, runs: &[Uuid]) {
    let pids = TestDir::new();
    let later = lock_step_worker(database.url(), pids.path(), mode);
    let pool = session_core_pool_for_test_url(database.url(), 1);
    for run in runs {
        let detail = ended_workflow_run(&pool, *run).await;
        assert_eq!(detail.run.state, WorkflowRunState::Completed);
        assert_eq!(
            detail.result_or_error,
            Some(DecodedValue::Decoded(FLOW_OUTPUT.to_vec()))
        );
    }
    pool.close();
    let stopped = later.stop().await;
    assert_stopped_clean(&stopped);
    let _children = assert_nothing_left(pids.path(), database).await;
}

/// Stops a worker while the steps of the wake-ups on one child of `mode` hold
/// every connection of the child and wait for a lock. Asserts that each wake-up
/// ends as a clean yield before the drain time of the worker, with no kill and
/// no blame, and that each run goes on on a later worker.
async fn assert_a_worker_stop_ends_the_waiting_steps(mode: ExecutionMode) {
    let database = TestDatabase::create_empty().await;
    let pids = TestDir::new();
    let worker = lock_step_worker(database.url(), pids.path(), mode);
    let holder = hold_the_step_lock(&database).await;
    let runs = runs_whose_steps_wait(&database, mode).await;

    worker.request_stop();
    let yielded: [(SeatEndCode, Option<i16>); 1] = [(SeatEndCode::Yielded, None)];
    until(
        "the stop ends the wake-up of each waiting step",
        STOPPED_WITHIN,
        || async {
            let mut ended = 0;
            for run in &runs {
                ended += usize::from(wake_up_records(&database, *run).await == yielded);
            }
            ended == runs.len()
        },
    )
    .await;
    drop(holder);
    let stopped = worker.stop().await;

    assert_stopped_clean(&stopped);
    for run in &runs {
        assert_eq!(
            crash_count_and_placement(&database, *run).await,
            (0, 1),
            "no run is blamed for the stop"
        );
    }
    let children = assert_nothing_left(pids.path(), &database).await;
    assert_eq!(children, 1, "no child was replaced");
    assert_the_runs_go_on(&database, mode, &runs).await;
    database.drop().await;
}

/// The step of an isolated child holds the only connection of the child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_stop_ends_a_step_that_holds_the_only_connection_of_an_isolated_child() {
    assert_a_worker_stop_ends_the_waiting_steps(ExecutionMode::Isolated).await;
}

/// The steps on the two seats of a shared child hold both connections of the
/// child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_stop_ends_the_steps_that_hold_every_connection_of_a_shared_child() {
    assert_a_worker_stop_ends_the_waiting_steps(ExecutionMode::SharedAsync).await;
}

/// A pooler that takes no cancel request leaves the statement of a step
/// running. The worker waits for the step up to its drain time and then kills
/// the child: the wake-up is lost at the shutdown, and the run is not blamed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_step_whose_cancel_request_is_lost_is_not_blamed_for_the_stop_of_its_worker() {
    let mode = ExecutionMode::Isolated;
    let database = TestDatabase::create_empty().await;
    let proxy = TaskFaultProxy::start_for_url(database.url()).await;
    proxy.on_cancel_requests(CancelRequestRule::Drop);
    let pids = TestDir::new();
    let url = proxy.plaintext_url_for(database.url());
    let worker = lock_step_worker(&url, pids.path(), mode);
    let holder = hold_the_step_lock(&database).await;
    let runs = runs_whose_steps_wait(&database, mode).await;

    worker.request_stop();
    until("the worker kills its child", END_WAIT, || async {
        recorded_child_pids(pids.path())
            .into_iter()
            .all(process_ended)
    })
    .await;
    // The session of the killed child still waits for the lock, and holds the
    // run, until the lock is free.
    drop(holder);
    let _stopped = worker.stop().await;

    assert!(
        proxy.cancel_requests_taken() >= 1,
        "the step sent a cancel request"
    );
    let os_signal = ChildProcessExitKind::OsSignal.to_db_code();
    let shutdown = SeatEndCode::WorkerShutdownDrainBound;
    for run in &runs {
        assert_eq!(
            wake_up_records(&database, *run).await,
            [(shutdown, Some(os_signal))]
        );
        assert_eq!(crash_count_and_placement(&database, *run).await, (0, 1));
    }
    let _children = assert_nothing_left(pids.path(), &database).await;
    assert_the_runs_go_on(&database, mode, &runs).await;
    database.drop().await;
}
