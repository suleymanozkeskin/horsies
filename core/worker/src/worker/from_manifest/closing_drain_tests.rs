//! Tests of a worker built from its manifest whose shared child closes while
//! a neighbour still runs on it and no occupant of it is stuck: the closed
//! child goes on beside a replacement that its slot boots at once, so the
//! wake-ups of other runs find a seat while the neighbour runs; and the
//! wake-up claim of the worker skips a run whose ended wake-up the worker
//! still settles. Each worker runs in this test process, and its children
//! are real processes of the core test child, on PostgreSQL.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use serde_json::{json, Value};
use uuid::Uuid;

use super::forget_hold;
use super::loss_tests::{send_attempts_when_open, until_begun};
use super::serve_tests::{assert_stopped_clean, operator_cancel, send_owed_notices, RunningWorker};
use super::test_child::loss_bodies::{BLOCKING_TASK, NEIGHBOUR_BLOCKING_TASK};
use super::test_child::{
    core_test_child_command, DURABLE_FLOW, ECHO_TASK, FLOW_OUTPUT, HELD_CRASH_ONCE_FLOW, LEAF_FLOW,
    PAUSE_TASK,
};
use super::tests::{ended_run, registered_class, worker_document_on, END_WAIT};
use super::wake_up_seat_tests::{
    app_definitions, manifest_document_of, Children, TestWorker, Workflow,
};
use super::wake_up_tests::{
    durable_definitions, durable_version, ended_workflow_run, start_when_open, wake_up_records,
    workflow_class,
};
use super::UnhostedWakeUps;
use perennial_core_model::catalog::{RunEndKind, SeatEndCode, WorkflowRunState};
use perennial_core_model::core::declarations::AppDefinitions;
use perennial_core_model::core::declarations::{
    TaskOptionsSpec, WaitTarget, WorkflowDeclaration, WorkflowForm,
};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::ops::health::{read_health, HealthReadSettings};
use perennial_core_store::broker::ops::health_facts::FeedSequencerWatch;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::broker::task_run_cancel::{cancel_task_run, CancelTaskRunOutcome};
use perennial_core_store::broker::worker_state::ChildState;
use perennial_core_store::history::reads::detail::DecodedValue;
use perennial_core_store::test_support::TestDatabase;

/// The stored options of the tasks of the tests: a timeout far past every
/// bound of the tests (so no task is stuck), and on an async seat a cancel
/// grace of one second, after which the child sends the second cancel.
const LONG_TIMEOUT_OPTIONS: &str =
    r#"{"timeout_micros": 600000000, "cancel_grace_micros": 1000000}"#;

/// The stored options of a task on a thread seat: the timeout of
/// [`LONG_TIMEOUT_OPTIONS`], with no cancel grace (a thread cannot be
/// cancelled).
const LONG_THREAD_TIMEOUT_OPTIONS: &str = r#"{"timeout_micros": 600000000}"#;

/// The pause of the neighbour that holds the closed child: long past the
/// time the other run of a test needs once it finds a seat, and within the
/// end wait, so the neighbour ends by itself before the worker stops.
const NEIGHBOUR_PAUSE_MICROS: u64 = 20_000_000;

/// The pause of a task that a stop ends long before it.
const STOPPED_PAUSE_MICROS: u64 = 300_000_000;

/// The pause of the task that ends at once and closes a child at its task
/// limit.
const SHORT_PAUSE_MICROS: u64 = 100_000;

/// Gives every task of `definitions` the stored options `options`.
fn with_task_options(mut definitions: AppDefinitions, options: &str) -> AppDefinitions {
    for declared in &mut definitions.tasks {
        declared.options = TaskOptionsSpec::from_encoded(options.as_bytes().to_vec());
    }
    definitions
}

/// Starts a worker of `children` with the tasks `tasks` and `definitions`,
/// on a new database, from the manifest that `edit` changes.
async fn start_worker(
    children: &Children,
    tasks: &[(&str, ExecutionMode)],
    definitions: AppDefinitions,
    edit: impl FnOnce(&mut Value),
) -> TestWorker {
    let database = TestDatabase::create_empty().await;
    let pid_directory = TestDir::new();
    let command = core_test_child_command(pid_directory.path());
    let mut document = manifest_document_of(database.url(), &command, children, tasks);
    edit(&mut document);
    let worker = RunningWorker::start(parsed(&document), definitions);
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    TestWorker {
        database,
        pid_directory,
        worker,
        class,
        pool,
    }
}

/// Sends one task of `task_name` that pauses for `pause_micros`.
async fn send_paused(worker: &TestWorker, task_name: &str, pause_micros: u64) -> Uuid {
    let class = registered_class(&worker.database).await;
    let input = json!({ "micros": pause_micros }).to_string();
    send_attempts_when_open(&worker.pool, task_name, class, input.as_bytes(), 1).await
}

/// Sends one task of `task_name` that pauses for `pause_micros`, and waits
/// until its attempt begins.
async fn send_begun(worker: &TestWorker, task_name: &str, pause_micros: u64) -> Uuid {
    let run = send_paused(worker, task_name, pause_micros).await;
    until_begun(&worker.database, run).await;
    run
}

/// Whether the task run `run` has an end.
async fn has_ended(database: &TestDatabase, run: Uuid) -> bool {
    database
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the end")
        .get::<_, i64>(0)
        == 1
}

/// A body on a shared async seat that ignores its stop: an operator cancel
/// reaches it, and after the cancel grace the child sends the second cancel
/// and drops it. The run ends cancelled, and the child closes (a task needed
/// a second cancel) while its neighbour still runs on it; no occupant is
/// stuck. The closed child goes on beside a replacement that the slot boots
/// at once: a durable run started then (a task step, a sleep, a record)
/// finds a seat for each of its wake-ups and completes while the neighbour
/// still runs on the closed child. The neighbour ends by itself, the closed
/// child retires, and the worker ran two children. Before, the slot kept the
/// closed child until the neighbour ended and the pool had no open seat:
/// the durable run waited for the neighbour.
/// Waits until the worker health report lists a child in `state`, with the
/// stuck occupants `stuck` at least, and gives its occupant and stuck counts.
pub(super) async fn until_health_child(
    pool: &perennial_core_db::db::CorePool,
    state: ChildState,
    stuck: i16,
) -> (i16, i16) {
    let watch = FeedSequencerWatch::new();
    let deadline = tokio::time::Instant::now() + END_WAIT;
    loop {
        let report = read_health(
            pool,
            StatementLog::Off,
            HealthReadSettings {
                sequencer_watch: &watch,
                ranges_required: 0,
            },
        )
        .await
        .expect("the health read");
        for worker in report.workers.reported() {
            for child in &worker.snapshot.child_processes {
                if child.state == state && child.stuck_occupants >= stuck {
                    return (child.occupants, child.stuck_occupants);
                }
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no child in health with state {state:?} within the wait"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_closed_by_a_second_cancel_leaves_seats_for_the_wake_ups_of_other_runs() {
    let tasks = [
        (PAUSE_TASK, ExecutionMode::SharedAsync),
        (ECHO_TASK, ExecutionMode::SharedAsync),
    ];
    let workflows = vec![Workflow {
        name: DURABLE_FLOW,
        form: WorkflowForm::DurableFunction,
        mode: ExecutionMode::SharedAsync,
        steps: vec![WaitTarget::Task(ECHO_TASK.to_owned())],
    }];
    let definitions = with_task_options(app_definitions(&tasks, workflows), LONG_TIMEOUT_OPTIONS);
    let children = Children {
        isolated: 0,
        shared_async: 1,
        shared_thread: 0,
    };
    let worker = start_worker(&children, &tasks, definitions, |document| {
        document["recovery"]["worker_state_snapshot_interval_micros"] = json!(1_000_000);
    })
    .await;
    let neighbour = send_begun(&worker, PAUSE_TASK, NEIGHBOUR_PAUSE_MICROS).await;
    let stopped = send_begun(&worker, PAUSE_TASK, STOPPED_PAUSE_MICROS).await;
    let task_class = registered_class(&worker.database).await;

    let cancelled = cancel_task_run(
        &worker.pool,
        StatementLog::Off,
        &operator_cancel(stopped, task_class),
        None,
    )
    .await
    .expect("the cancel");
    assert!(
        matches!(cancelled, CancelTaskRunOutcome::CancelRequested { .. }),
        "{cancelled:?}"
    );
    send_owed_notices(&worker.database).await;
    let stopped_end = ended_run(&worker.pool, stopped).await;
    assert_eq!(stopped_end.outcome, RunEndKind::Cancelled);
    let (occupants, stuck) = until_health_child(&worker.pool, ChildState::Closing, 0).await;
    assert_eq!((occupants, stuck), (1, 0), "the closed child shows CLOSING");

    let run = start_when_open(&worker.pool, DURABLE_FLOW, worker.class, b"{}").await;
    let detail = ended_workflow_run(&worker.pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert_eq!(
        detail.result_or_error,
        Some(DecodedValue::Decoded(FLOW_OUTPUT.to_vec()))
    );
    assert!(
        !has_ended(&worker.database, neighbour).await,
        "the durable run completed while the closed child still held the neighbour"
    );
    let neighbour_end = ended_run(&worker.pool, neighbour).await;
    assert_eq!(neighbour_end.outcome, RunEndKind::Completed);
    let (stopped_worker, children_ran) = worker.stop().await;
    assert_eq!(stopped_worker.wake_ups, UnhostedWakeUps::default());
    assert_eq!(children_ran, 2, "the closed child and its replacement");
}

/// A shared thread child that reaches its task limit closes while a
/// neighbour still runs on it; no occupant is stuck. The closed child goes
/// on beside a replacement that the slot boots at once: a durable run
/// started then finds a thread seat for its wake-up and completes while the
/// neighbour still runs on the closed child. The neighbour ends by itself,
/// and the closed child retires. Before, the slot kept the closed child
/// until the neighbour ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_thread_child_closed_at_its_task_limit_leaves_seats_for_the_wake_ups_of_other_runs() {
    let tasks = [
        (BLOCKING_TASK, ExecutionMode::SharedThread),
        (NEIGHBOUR_BLOCKING_TASK, ExecutionMode::SharedThread),
    ];
    let workflows = vec![Workflow {
        name: LEAF_FLOW,
        form: WorkflowForm::DurableFunction,
        mode: ExecutionMode::SharedThread,
        steps: Vec::new(),
    }];
    let definitions = with_task_options(
        app_definitions(&tasks, workflows),
        LONG_THREAD_TIMEOUT_OPTIONS,
    );
    let children = Children {
        isolated: 0,
        shared_async: 0,
        shared_thread: 1,
    };
    let worker = start_worker(&children, &tasks, definitions, |document| {
        document["profiles"]["one_isolated"]["shared_thread"]["recycle"]["after"] =
            json!({"kind": "TASKS", "tasks": 1});
    })
    .await;
    let neighbour = send_begun(&worker, NEIGHBOUR_BLOCKING_TASK, NEIGHBOUR_PAUSE_MICROS).await;
    let short = send_paused(&worker, BLOCKING_TASK, SHORT_PAUSE_MICROS).await;
    let short_end = ended_run(&worker.pool, short).await;
    assert_eq!(short_end.outcome, RunEndKind::Completed);

    let run = start_when_open(&worker.pool, LEAF_FLOW, worker.class, b"{}").await;
    let detail = ended_workflow_run(&worker.pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert!(
        !has_ended(&worker.database, neighbour).await,
        "the durable run completed while the closed child still held the neighbour"
    );
    let neighbour_end = ended_run(&worker.pool, neighbour).await;
    assert_eq!(neighbour_end.outcome, RunEndKind::Completed);
    // Every child of this worker recycles after one occupant, so the
    // replacement closes after the wake-up too: the count of children is not
    // a fact of the test.
    let (_stopped, _children_ran) = worker.stop().await;
}

/// The definitions of [`durable_definitions`] with [`HELD_CRASH_ONCE_FLOW`].
fn definitions_with_the_held_flow() -> AppDefinitions {
    let mut definitions = durable_definitions();
    definitions.workflows.push(WorkflowDeclaration {
        name: HELD_CRASH_ONCE_FLOW.to_owned(),
        form: WorkflowForm::DurableFunction,
        signals: Vec::new(),
        published_value_names: Vec::new(),
    });
    definitions
        .workflow_versions
        .push(durable_version(HELD_CRASH_ONCE_FLOW));
    definitions
}

/// Whether the wake-up entry of `run` is due and claimed by no worker.
async fn due_and_unclaimed(database: &TestDatabase, run: Uuid) -> bool {
    database
        .client()
        .query_one(
            "SELECT claimed_at IS NULL AND due_at <= perennial.perennial_now() \
             FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the wake-up entry")
        .get(0)
}

/// The first wake-up of a run ends its isolated child: the one child exit
/// path releases the run (blamed, due at once on its isolated route), and
/// the probe holds the settle task of that wake-up before the worker
/// forgets the run. While it holds, the database has ended the wake-up and
/// the worker still holds the run; another durable run starts and completes
/// through the same worker, so its claim loop ran its wake-up claims. The
/// held run is still due and claimed by no one: the claim skipped the run
/// whose wake-up the worker held, and the worker dispatched no second
/// wake-up of it. Once the probe lets the settle task forget the run, the
/// next wake-up is claimed and the run completes. Before, the claim gave
/// the held run again, and the dispatch of its second wake-up panicked.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_wake_up_claim_skips_a_run_whose_ended_wake_up_the_worker_still_settles() {
    let database = TestDatabase::create_empty().await;
    let pid_directory = TestDir::new();
    let flags = TestDir::new();
    let flag = flags.file("crash-once");
    std::fs::write(&flag, b"").expect("write the crash flag");
    let command = core_test_child_command(pid_directory.path());
    let worker = RunningWorker::start(
        parsed(&worker_document_on(database.url(), &command)),
        definitions_with_the_held_flow(),
    );
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let mut hold = forget_hold::arm(HELD_CRASH_ONCE_FLOW);
    let input = json!({ "crash_flag": flag }).to_string();
    let held = start_when_open(&pool, HELD_CRASH_ONCE_FLOW, class, input.as_bytes()).await;

    assert_eq!(hold.reached(END_WAIT).await, held);
    let other = start_when_open(&pool, DURABLE_FLOW, class, b"{}").await;
    let other_detail = ended_workflow_run(&pool, other).await;
    assert_eq!(other_detail.run.state, WorkflowRunState::Completed);
    assert!(
        due_and_unclaimed(&database, held).await,
        "the claim skipped the run whose wake-up the worker still settles"
    );
    hold.release();

    let detail = ended_workflow_run(&pool, held).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    let records = wake_up_records(&database, held).await;
    assert_eq!(
        records.first().map(|(ended_how, _)| *ended_how),
        Some(SeatEndCode::CrashedAloneInFreshChildProcess)
    );
    pool.close();
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    database.drop().await;
}
