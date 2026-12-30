//! The wake-ups of a worker on every kind of seat, on PostgreSQL 18.2 with
//! the core test child (real processes): a graph runs end to end in the
//! child host; a durable function runs end to end on the seats of a shared
//! child; a wake-up whose awaited step ends within its linger time goes on
//! in the same wake-up (the body waits for its step at once, with no
//! pause), one whose step is slower suspends at the end of its linger time,
//! and one whose step finds no free seat of its mode suspends at once; a
//! shared child that dies while it holds a wake-up and a task attempt is
//! settled once for both. Each graceful stop leaves no child process and no
//! connection of the worker.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]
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

use serde_json::{json, Value};
use uuid::Uuid;

use super::serve_tests::{assert_stopped_clean, RunningWorker};
use super::test_child::{
    core_test_child_command, ABORT_ONCE_TASK, ECHO_TASK, FLOW_OUTPUT, GRAPH_FLOW, LEAF_FLOW,
    LINGER_FLOW, NEIGHBOUR_FLOW, PAUSE_TASK,
};
use super::tests::{definitions, task_class, worker_document_on};
use super::wake_up_tests::{
    assert_nothing_left, ended_workflow_run, start_when_open, steps_of, wake_up_records,
    workflow_class, STEP_SUCCEEDED,
};
use super::*;
use crate::worker::linger_wakes::LingerWakeEnd;
use perennial_core_model::catalog::{SeatEndCode, WorkflowRunState};
use perennial_core_model::core::declarations::{
    test_durable_body, RetentionClassDeclaration, RetentionFamily, RetentionKind, TaskDeclaration,
    TaskKind, TaskOptionsSpec, TaskPlacement, WaitTarget, WorkflowDeclaration, WorkflowForm,
    WorkflowRunDeadline, WorkflowVersionBody, WorkflowVersionDeclaration,
    TEST_DURABLE_SEGMENT_STEPS,
};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::history::reads::detail::DecodedValue;
use perennial_core_store::test_support::TestDatabase;

/// The step kinds of [`GRAPH_FLOW`], in node order: two task nodes, a join
/// node, a child workflow node.
const GRAPH_STEP_KINDS: [i16; 4] = [1, 1, 17, 4];
/// The linger time of the test workers (the recovery default).
const LINGER: Duration = Duration::from_millis(2_000);
/// The linger time of a test whose wake-up must still linger when its step
/// ends, however late the host runs the step: a bound of the manifest
/// (`WAKE_UP_LINGER_MAX_MICROS` is 60 s) that the default wake-up time limit
/// (60 s) still exceeds together with the default time slice (10 s).
const LONG_LINGER: Duration = Duration::from_secs(30);
/// The pause of the step of the linger run that ends within the linger.
const FAST_STEP_MICROS: u64 = 1_000_000;
/// The pause of the step of the late-doorbell test: long enough that the
/// injected doorbell arrives and is handled while the step holds its seat.
const LATE_DOORBELL_STEP_MICROS: u64 = 3_000_000;
/// The pause of the step of the linger run that ends after the linger: the
/// step starts after its wake-up begins to wait, so it ends at least this
/// long after that, and the wake-up suspends at [`LINGER`], eight seconds
/// before.
const SLOW_STEP_MICROS: u64 = 10_000_000;
/// The pause of the abort-once task before it ends its child: the
/// wake-up that awaits it lingers on the same child meanwhile.
const ABORT_AFTER_MICROS: u64 = 1_000_000;

/// One workflow of a test app: its name, its form, the mode of its
/// wake-ups, and the targets that its steps may run.
pub(crate) struct Workflow {
    pub(crate) name: &'static str,
    pub(crate) form: WorkflowForm,
    pub(crate) mode: ExecutionMode,
    pub(crate) steps: Vec<WaitTarget>,
}

/// The definitions of [`definitions`] with the tasks `tasks` (name and
/// mode, on the default queue), the workflows `workflows` (version 1 each,
/// on the default queue) and the workflow class.
pub(crate) fn app_definitions(
    tasks: &[(&str, ExecutionMode)],
    workflows: Vec<Workflow>,
) -> AppDefinitions {
    let mut app = definitions();
    app.retention_classes = vec![
        task_class(),
        RetentionClassDeclaration {
            family: RetentionFamily::Workflow,
            kind: RetentionKind::Period { days: 14 },
        },
    ];
    app.tasks = tasks
        .iter()
        .map(|&(name, mode)| TaskDeclaration {
            name: name.to_owned(),
            placement: TaskPlacement::Queued {
                queue_name: "default".to_owned(),
                execution_mode: mode,
                run_limit: None,
                retention: Some(RetentionKind::Period { days: 14 }),
            },
            options: TaskOptionsSpec::from_encoded(options_of(mode).to_vec()),
            published_value_names: Vec::new(),
        })
        .collect();
    app.workflows = workflows
        .iter()
        .map(|workflow| WorkflowDeclaration {
            name: workflow.name.to_owned(),
            form: workflow.form,
            signals: Vec::new(),
            published_value_names: Vec::new(),
        })
        .collect();
    app.workflow_versions = workflows.into_iter().map(version_of).collect();
    app
}

/// The stored options of a task of `mode`: a task on a shared seat needs
/// its timeout, and an async one its cancel grace. Pure.
const fn options_of(mode: ExecutionMode) -> &'static [u8] {
    match mode {
        ExecutionMode::Isolated => b"{}",
        ExecutionMode::SharedAsync => {
            br#"{"timeout_micros": 30000000, "cancel_grace_micros": 1000000}"#
        }
        ExecutionMode::SharedThread => br#"{"timeout_micros": 30000000}"#,
    }
}

/// The version 1 of `workflow` on the default queue.
fn version_of(workflow: Workflow) -> WorkflowVersionDeclaration {
    WorkflowVersionDeclaration {
        workflow_name: workflow.name.to_owned(),
        body: match workflow.form {
            WorkflowForm::Graph => WorkflowVersionBody::Graph,
            WorkflowForm::DurableFunction => test_durable_body(),
        },
        version: 1,
        wake_up_queue: "default".to_owned(),
        wake_up_priority: 50,
        execution_mode: workflow.mode,
        run_limit: None,
        run_deadline: WorkflowRunDeadline::NoDeadline,
        run_hooks: Vec::new(),
        step_definitions: workflow.steps,
        signals: Vec::new(),
        retention: Some(RetentionKind::Period { days: 14 }),
    }
}

/// The wire name of a mode in a manifest. Pure.
const fn mode_text(mode: ExecutionMode) -> &'static str {
    match mode {
        ExecutionMode::Isolated => "ISOLATED",
        ExecutionMode::SharedAsync => "SHARED_ASYNC",
        ExecutionMode::SharedThread => "SHARED_THREAD",
    }
}

/// The children of a test profile.
pub(crate) struct Children {
    pub(crate) isolated: u32,
    /// Shared async children of two seats each.
    pub(crate) shared_async: u32,
    /// Shared thread children of two seats each.
    pub(crate) shared_thread: u32,
}

/// The manifest of a worker on `database` whose children run `command`,
/// with `children` and the tasks `tasks`.
pub(super) fn manifest_of(
    database: &TestDatabase,
    command: &perennial_core_model::core::child_command::ChildCommand,
    children: &Children,
    tasks: &[(&str, ExecutionMode)],
) -> perennial_core_model::worker_manifest::WorkerManifest {
    parsed(&manifest_document_of(
        database.url(),
        command,
        children,
        tasks,
    ))
}

/// The manifest text of [`manifest_of`] for a worker whose database is at
/// `url`, as JSON.
pub(super) fn manifest_document_of(
    url: &str,
    command: &perennial_core_model::core::child_command::ChildCommand,
    children: &Children,
    _definitions_give_the_tasks: &[(&str, ExecutionMode)],
) -> Value {
    let mut document = worker_document_on(url, command);
    let profile = &mut document["profiles"]["one_isolated"];
    profile["isolated"] = match children.isolated {
        0 => json!({"kind": "NO_CHILDREN"}),
        count => {
            let mut isolated = profile["isolated"].clone();
            isolated["count"] = json!(count);
            isolated
        }
    };
    if children.shared_async > 0 {
        profile["shared_async"] = shared_async_children(children.shared_async);
    }
    if children.shared_thread > 0 {
        profile["shared_thread"] = shared_thread_children(children.shared_thread);
    }
    let seats = children.isolated + 2 * children.shared_async + 2 * children.shared_thread;
    profile["claim"]["per_queue_per_pass"] = json!({"kind": "TASKS", "tasks": seats});
    document
}

/// `count` shared async children of two seats, with a pool of one
/// connection per seat and no database step connections.
fn shared_async_children(count: u32) -> Value {
    json!({
        "kind": "CHILDREN",
        "count": count,
        "seats": 2,
        "recycle": {"after": {"kind": "NO_LIMIT"}, "above": {"kind": "NO_LIMIT"}},
        "pool": {"min_size": 0, "max_size": {"kind": "FROM_SEATS"}, "pre_ping": false},
        "executor": {"kind": "THREADS", "threads": 2},
        "max_drain_time_micros": SHARED_MAX_DRAIN_TIME_MICROS,
        "database_step_connections": 0
    })
}

/// `count` shared thread children of two seats, with a pool of one
/// connection per seat and no database step connections, drained for at
/// most [`SHARED_MAX_DRAIN_TIME_MICROS`].
fn shared_thread_children(count: u32) -> Value {
    json!({
        "kind": "CHILDREN",
        "count": count,
        "seats": 2,
        "recycle": {"after": {"kind": "NO_LIMIT"}, "above": {"kind": "NO_LIMIT"}},
        "pool": {"min_size": 0, "max_size": {"kind": "FROM_SEATS"}, "pre_ping": false},
        "max_drain_time_micros": SHARED_MAX_DRAIN_TIME_MICROS,
        "database_step_connections": 0
    })
}

/// The `max_drain_time` of the shared children of the tests.
pub(super) const SHARED_MAX_DRAIN_TIME_MICROS: u64 = 5_000_000;

/// The wake-up linger of a test worker.
enum WakeUpLinger {
    /// The recovery default ([`LINGER`]).
    RecoveryDefault,
    /// This time.
    Of(Duration),
}

/// A worker of the core test child on a new database, with `children`, the
/// tasks `tasks` and the workflows `workflows`.
pub(crate) struct TestWorker {
    pub(crate) database: TestDatabase,
    pub(super) pid_directory: TestDir,
    pub(super) worker: RunningWorker,
    pub(crate) class: i16,
    pub(crate) pool: perennial_core_db::db::CorePool,
}

impl TestWorker {
    pub(super) async fn start(
        children: &Children,
        tasks: &[(&str, ExecutionMode)],
        workflows: Vec<Workflow>,
    ) -> Self {
        Self::start_with(children, tasks, app_definitions(tasks, workflows)).await
    }

    /// [`TestWorker::start`] for a worker whose wake-ups linger for
    /// `linger`.
    pub(super) async fn start_lingering(
        children: &Children,
        tasks: &[(&str, ExecutionMode)],
        workflows: Vec<Workflow>,
        linger: Duration,
    ) -> Self {
        Self::start_lingering_with(children, tasks, app_definitions(tasks, workflows), linger).await
    }

    /// [`TestWorker::start_lingering`] with these `definitions`.
    pub(super) async fn start_lingering_with(
        children: &Children,
        tasks: &[(&str, ExecutionMode)],
        definitions: AppDefinitions,
        linger: Duration,
    ) -> Self {
        Self::start_configured(
            children,
            tasks,
            definitions,
            AttemptApp::NoClient,
            WakeUpLinger::Of(linger),
        )
        .await
    }

    /// A worker of the core test child on a new database, with `children`,
    /// the tasks `tasks` in its manifest, and `definitions`.
    pub(crate) async fn start_with(
        children: &Children,
        tasks: &[(&str, ExecutionMode)],
        definitions: AppDefinitions,
    ) -> Self {
        Self::start_serving_app(children, tasks, definitions, AttemptApp::NoClient).await
    }

    /// [`TestWorker::start_with`] for a worker whose attempts build their
    /// `attempt.app` operations from `app`.
    pub(crate) async fn start_serving_app(
        children: &Children,
        tasks: &[(&str, ExecutionMode)],
        definitions: AppDefinitions,
        app: AttemptApp,
    ) -> Self {
        Self::start_configured(
            children,
            tasks,
            definitions,
            app,
            WakeUpLinger::RecoveryDefault,
        )
        .await
    }

    async fn start_configured(
        children: &Children,
        tasks: &[(&str, ExecutionMode)],
        definitions: AppDefinitions,
        app: AttemptApp,
        linger: WakeUpLinger,
    ) -> Self {
        let database = TestDatabase::create_empty().await;
        let pid_directory = TestDir::new();
        let command = core_test_child_command(pid_directory.path());
        let mut document = manifest_document_of(database.url(), &command, children, tasks);
        match linger {
            WakeUpLinger::RecoveryDefault => {}
            WakeUpLinger::Of(time) => {
                document["recovery"]["wake_up_linger_micros"] = json!(time.as_micros());
            }
        }
        let manifest = parsed(&document);
        let worker = RunningWorker::start_serving_app(manifest, definitions, app);
        let class = workflow_class(&database).await;
        let pool = session_core_pool_for_test_url(database.url(), 2);
        Self {
            database,
            pid_directory,
            worker,
            class,
            pool,
        }
    }

    /// Stops the worker cleanly, checks that nothing is left, drops the
    /// database and gives the stop and the count of children that ran.
    pub(crate) async fn stop(self) -> (WorkerStopped, usize) {
        self.pool.close();
        let stopped = self.worker.stop().await;
        assert_stopped_clean(&stopped);
        let children = assert_nothing_left(self.pid_directory.path(), &self.database).await;
        self.database.drop().await;
        (stopped, children)
    }
}

/// The task and the workflows of [`GRAPH_FLOW`], all on isolated children.
fn graph_app() -> (Vec<(&'static str, ExecutionMode)>, Vec<Workflow>) {
    let workflows = vec![
        Workflow {
            name: GRAPH_FLOW,
            form: WorkflowForm::Graph,
            mode: ExecutionMode::Isolated,
            steps: vec![
                WaitTarget::Task(ECHO_TASK.to_owned()),
                WaitTarget::Workflow(LEAF_FLOW.to_owned()),
            ],
        },
        Workflow {
            name: LEAF_FLOW,
            form: WorkflowForm::DurableFunction,
            mode: ExecutionMode::Isolated,
            steps: Vec::new(),
        },
    ];
    (vec![(ECHO_TASK, ExecutionMode::Isolated)], workflows)
}

/// The total of the counter `name` over its series, as the worker on `port`
/// serves it.
#[cfg(feature = "metrics-endpoint")]
pub(super) async fn counter_total(port: u16, name: &str) -> i64 {
    let (_head, text) = super::metrics_scrape::get(port, "/metrics").await;
    text.lines()
        .filter(|line| line.starts_with(name))
        .filter_map(|line| line.rsplit_once(' '))
        .map(|(_, count)| count.trim().parse::<i64>().expect("a counter value"))
        .sum()
}

/// The worker counts the steps of a graph run and of its child run as the
/// wake-up records of both state them.
#[cfg(feature = "metrics-endpoint")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_metric_of_recorded_steps_is_the_sum_of_the_wake_up_records_of_a_graph_run() {
    let (tasks, workflows) = graph_app();
    let children = Children {
        isolated: 2,
        shared_async: 0,
        shared_thread: 0,
    };
    let database = TestDatabase::create_empty().await;
    let pid_directory = TestDir::new();
    let command = core_test_child_command(pid_directory.path());
    let port = super::metrics_scrape::free_port();
    let mut document = manifest_document_of(database.url(), &command, &children, &tasks);
    document["metrics_endpoint"] =
        json!({"kind": "LISTEN_ADDRESS", "host": "127.0.0.1", "port": port});
    let worker = RunningWorker::start(parsed(&document), app_definitions(&tasks, workflows));
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let run = start_when_open(&pool, GRAPH_FLOW, class, b"{}").await;
    let _ended = ended_workflow_run(&pool, run).await;
    let records = database
        .client()
        .query_one(
            "SELECT count(*), sum(steps_recorded)::bigint \
             FROM perennial.perennial_workflow_run_wake_ups",
            &[],
        )
        .await
        .expect("read the wake-up records");
    let (wake_ups, steps): (i64, i64) = (records.get(0), records.get(1));
    assert!(steps > 0, "the wake-ups of the graph recorded steps");
    super::tests::until(
        "every wake-up in the metrics",
        super::tests::END_WAIT,
        || async { counter_total(port, "perennial_workflow_wake_ups_total").await == wake_ups },
    )
    .await;
    assert_eq!(
        counter_total(port, "perennial_workflow_steps_recorded_total").await,
        steps
    );
    pool.close();
    let _stopped = worker.stop().await;
    database.drop().await;
}

/// A graph of two echo task nodes, a join over both and a child workflow
/// node (a durable function) runs end to end through a worker: the child
/// host builds it with the graph builder of the child app at its first
/// wake-up, the graph engine advances it in the next wake-ups, and the run
/// completes with the output of its child node.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_graph_with_a_task_a_join_and_a_child_node_runs_end_to_end_through_a_worker() {
    let (tasks, workflows) = graph_app();
    let children = Children {
        isolated: 2,
        shared_async: 0,
        shared_thread: 0,
    };
    let worker = TestWorker::start(&children, &tasks, workflows).await;
    let run = start_when_open(&worker.pool, GRAPH_FLOW, worker.class, b"{}").await;

    let detail = ended_workflow_run(&worker.pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert_eq!(
        detail.result_or_error,
        Some(DecodedValue::Decoded(FLOW_OUTPUT.to_vec()))
    );
    let steps = steps_of(&worker.database, run).await;
    let kinds: Vec<i16> = steps.iter().map(|(kind, _, _)| *kind).collect();
    assert_eq!(kinds, GRAPH_STEP_KINDS);
    assert!(
        steps.iter().all(|(_, state, _)| *state == STEP_SUCCEEDED),
        "{steps:?}"
    );
    let records = wake_up_records(&worker.database, run).await;
    assert_eq!(
        records.last().map(|(ended_how, _)| *ended_how),
        Some(SeatEndCode::WorkflowRunEnded)
    );
    let (_stopped, children) = worker.stop().await;
    assert!(children >= 2);
}

/// A durable function whose wake-ups run on shared async seats runs end to
/// end on a worker that has no isolated child: each wake-up and its echo
/// step take a seat of the shared child, and the run completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_function_runs_end_to_end_on_the_seats_of_a_shared_child() {
    let tasks = [(ECHO_TASK, ExecutionMode::SharedAsync)];
    let workflows = vec![Workflow {
        name: super::test_child::DURABLE_FLOW,
        form: WorkflowForm::DurableFunction,
        mode: ExecutionMode::SharedAsync,
        steps: vec![WaitTarget::Task(ECHO_TASK.to_owned())],
    }];
    let children = Children {
        isolated: 0,
        shared_async: 1,
        shared_thread: 0,
    };
    let worker = TestWorker::start(&children, &tasks, workflows).await;
    let run = start_when_open(
        &worker.pool,
        super::test_child::DURABLE_FLOW,
        worker.class,
        b"{}",
    )
    .await;

    let detail = ended_workflow_run(&worker.pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert_eq!(
        detail.result_or_error,
        Some(DecodedValue::Decoded(FLOW_OUTPUT.to_vec()))
    );
    let records = wake_up_records(&worker.database, run).await;
    let (last, earlier) = records.split_last().expect("records");
    assert_eq!(last.0, SeatEndCode::WorkflowRunEnded);
    assert!(
        earlier.iter().all(|(ended_how, _)| matches!(
            ended_how,
            SeatEndCode::Suspended | SeatEndCode::ReArmed
        )),
        "{records:?}"
    );
    let (_stopped, children) = worker.stop().await;
    assert_eq!(children, 1, "the one shared child ran every occupant");
}

/// The linger workflows of a worker of two isolated children: the linger
/// run and its pause task, both isolated.
fn linger_app() -> (Vec<(&'static str, ExecutionMode)>, Vec<Workflow>) {
    (
        vec![(PAUSE_TASK, ExecutionMode::Isolated)],
        vec![Workflow {
            name: LINGER_FLOW,
            form: WorkflowForm::DurableFunction,
            mode: ExecutionMode::Isolated,
            steps: vec![WaitTarget::Task(PAUSE_TASK.to_owned())],
        }],
    )
}

/// The time that the wake-up records of `run` held, in generation order.
async fn wake_up_lengths(database: &TestDatabase, run: Uuid) -> Vec<Duration> {
    database
        .client()
        .query(
            "SELECT extract(epoch FROM ended_at - began_at)::float8 FROM \
             perennial.perennial_workflow_run_wake_ups WHERE workflow_run_id = $1 \
             ORDER BY wake_up_generation",
            &[&run],
        )
        .await
        .expect("read the wake-up records")
        .into_iter()
        .map(|row| Duration::from_secs_f64(row.get::<_, f64>(0)))
        .collect()
}

/// The wake-up records and the task run end of `run`, as milliseconds from
/// the start of the run, for the message of a failed assertion.
async fn timeline_of(database: &TestDatabase, run: Uuid) -> String {
    let rows = database
        .client()
        .query(
            "SELECT 'wake-up ' || w.wake_up_generation || ' ' || w.ended_how || ': ' || \
                    round(extract(epoch FROM w.began_at - r.started_at) * 1000) || ' to ' || \
                    round(extract(epoch FROM w.ended_at - r.started_at) * 1000) \
             FROM perennial.perennial_workflow_run_wake_ups w \
             JOIN perennial.perennial_workflow_runs r ON r.id = w.workflow_run_id \
             WHERE w.workflow_run_id = $1 \
             UNION ALL \
             SELECT 'task claimed ' || round(extract(epoch FROM e.claimed_at - r.started_at) * 1000) || \
                    ' began ' || round(extract(epoch FROM e.began_at - r.started_at) * 1000) || \
                    ' ended ' || round(extract(epoch FROM e.ended_at - r.started_at) * 1000) \
             FROM perennial.perennial_workflow_run_steps s \
             JOIN perennial.perennial_task_run_ends e ON e.task_run_id = s.task_run_id \
             JOIN perennial.perennial_workflow_runs r ON r.id = s.workflow_run_id \
             WHERE s.workflow_run_id = $1",
            &[&run],
        )
        .await;
    match rows {
        Ok(rows) => rows
            .iter()
            .map(|row| row.get::<_, String>(0))
            .collect::<Vec<_>>()
            .join("; "),
        Err(error) => format!("the timeline does not read: {error}"),
    }
}

/// The end of the first wake-up record of `run` and the end of the task run
/// of its only step.
async fn first_wake_up_and_step_ends(
    database: &TestDatabase,
    run: Uuid,
) -> (chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>) {
    let row = database
        .client()
        .query_one(
            "SELECT (SELECT ended_at FROM perennial.perennial_workflow_run_wake_ups \
                     WHERE workflow_run_id = $1 \
                     ORDER BY wake_up_generation LIMIT 1), \
                    e.ended_at \
             FROM perennial.perennial_workflow_run_steps s \
             JOIN perennial.perennial_task_run_ends e ON e.task_run_id = s.task_run_id \
             WHERE s.workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the first wake-up end and the step end");
    (row.get(0), row.get(1))
}

/// A wake-up that suspends at a step that it just sent (its entry waiting
/// and due, the body waits at once with no pause) keeps its claim and its
/// seat: a free seat of the step's mode claims the step at its doorbell,
/// the step's end arms the claimed entry, whose notice the worker routes to
/// the seat, and the body goes on in the same wake-up. The run ends in one
/// wake-up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_step_that_ends_within_the_linger_time_goes_on_in_the_same_wake_up() {
    let (tasks, workflows) = linger_app();
    let children = Children {
        isolated: 2,
        shared_async: 0,
        shared_thread: 0,
    };
    let worker = TestWorker::start_lingering(&children, &tasks, workflows, LONG_LINGER).await;
    let input = json!({ "micros": FAST_STEP_MICROS }).to_string();
    let run = start_when_open(&worker.pool, LINGER_FLOW, worker.class, input.as_bytes()).await;

    let detail = ended_workflow_run(&worker.pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    let records = wake_up_records(&worker.database, run).await;
    assert_eq!(
        records,
        vec![(SeatEndCode::WorkflowRunEnded, None)],
        "one wake-up ran the run: {}",
        timeline_of(&worker.database, run).await
    );
    let (stopped, _children) = worker.stop().await;
    match stopped.linger_wakes {
        LingerWakeEnd::RanUntilTheStop(routes) => {
            assert!(routes.routed >= 1, "the step's end was routed: {routes:?}");
        }
        other @ (LingerWakeEnd::NotRun
        | LingerWakeEnd::ListenerStopped(_)
        | LingerWakeEnd::Panicked) => {
            panic!("the linger wake router ran until the stop: {other:?}")
        }
    }
}

/// A late doorbell on the task route of a step that already holds the last
/// free seat of the budget must not suspend the lingering wake-up that awaits
/// it: no due attempt of the budget is unclaimed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_task_doorbell_leaves_a_lingering_wake_up_whose_step_runs() {
    let (tasks, workflows) = linger_app();
    let children = Children {
        isolated: 2,
        shared_async: 0,
        shared_thread: 0,
    };
    let worker = TestWorker::start_lingering(&children, &tasks, workflows, LONG_LINGER).await;
    let input = json!({ "micros": LATE_DOORBELL_STEP_MICROS }).to_string();
    let run = start_when_open(&worker.pool, LINGER_FLOW, worker.class, input.as_bytes()).await;

    let deadline = tokio::time::Instant::now() + LONG_LINGER;
    let notified = loop {
        let row = worker
            .database
            .client()
            .query_opt(
                "SELECT route_id, pg_notify('perennial_route_' || route_id::text, 'late-doorbell') \
                 FROM perennial.perennial_attempt_queue \
                 WHERE workflow_run_id = $1 AND state = 3 \
                 LIMIT 1",
                &[&run],
            )
            .await
            .expect("poll begun step and send late doorbell");
        if let Some(row) = row {
            break row.get::<_, i32>(0);
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the step of {run} never began before the linger bound"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    let detail = ended_workflow_run(&worker.pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    let records = wake_up_records(&worker.database, run).await;
    assert_eq!(
        records,
        vec![(SeatEndCode::WorkflowRunEnded, None)],
        "late doorbell on route {notified} must not suspend the lingering wake-up: {}",
        timeline_of(&worker.database, run).await
    );
    let (stopped, _children) = worker.stop().await;
    match stopped.linger_wakes {
        LingerWakeEnd::RanUntilTheStop(routes) => {
            assert!(routes.routed >= 1, "the step's end was routed: {routes:?}");
        }
        other @ (LingerWakeEnd::NotRun
        | LingerWakeEnd::ListenerStopped(_)
        | LingerWakeEnd::Panicked) => {
            panic!("the linger wake router ran until the stop: {other:?}")
        }
    }
}

/// A wake-up whose awaited step does not end within the linger time
/// suspends at the end of it: its record holds at least the linger time,
/// and the step's end starts the next wake-up, which ends the run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_step_slower_than_the_linger_time_suspends_the_wake_up_at_the_linger_time() {
    let (tasks, workflows) = linger_app();
    let children = Children {
        isolated: 2,
        shared_async: 0,
        shared_thread: 0,
    };
    let worker = TestWorker::start(&children, &tasks, workflows).await;
    let input = json!({ "micros": SLOW_STEP_MICROS }).to_string();
    let run = start_when_open(&worker.pool, LINGER_FLOW, worker.class, input.as_bytes()).await;

    let detail = ended_workflow_run(&worker.pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    let records = wake_up_records(&worker.database, run).await;
    assert_eq!(
        records,
        vec![
            (SeatEndCode::Suspended, None),
            (SeatEndCode::WorkflowRunEnded, None)
        ]
    );
    let lengths = wake_up_lengths(&worker.database, run).await;
    let first = lengths.first().copied().expect("the first record");
    assert!(
        first >= LINGER,
        "the first wake-up lingered for its linger time: {lengths:?}"
    );
    let (suspended_at, step_ended_at) = first_wake_up_and_step_ends(&worker.database, run).await;
    assert!(
        suspended_at < step_ended_at,
        "the first wake-up suspended at the end of its linger time, while its step still ran: \
         suspended at {suspended_at}, step ended at {step_ended_at}"
    );
    let _stopped = worker.stop().await;
}

/// A wake-up that holds the one isolated seat of its worker and suspends
/// at a step of the isolated mode (the body waits at once) would linger on
/// a step that no seat can take: the claim of the step's route at its
/// doorbell finds no free seat, and the worker sends `suspend_linger_now`,
/// so the wake-up suspends at once, not at the end of its linger time. The
/// step then runs on the freed seat, and its end starts the next wake-up,
/// which ends the run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_step_with_no_free_seat_of_its_mode_suspends_the_wake_up_at_once() {
    let (tasks, workflows) = linger_app();
    let children = Children {
        isolated: 1,
        shared_async: 0,
        shared_thread: 0,
    };
    let worker = TestWorker::start_lingering(&children, &tasks, workflows, LONG_LINGER).await;
    let input = json!({ "micros": FAST_STEP_MICROS }).to_string();
    let run = start_when_open(&worker.pool, LINGER_FLOW, worker.class, input.as_bytes()).await;

    let detail = ended_workflow_run(&worker.pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    let records = wake_up_records(&worker.database, run).await;
    assert_eq!(
        records,
        vec![
            (SeatEndCode::Suspended, None),
            (SeatEndCode::WorkflowRunEnded, None)
        ]
    );
    let lengths = wake_up_lengths(&worker.database, run).await;
    let first = lengths.first().copied().expect("the first record");
    assert!(
        first < LONG_LINGER / 2,
        "the first wake-up suspended at once, not at its linger time: {lengths:?}"
    );
    let _stopped = worker.stop().await;
}

/// A shared child that dies while it holds a lingering wake-up and the
/// attempt of its step (the task ends the process) is an unexplained death
/// of two occupants: the one child exit path writes one incident, the
/// wake-up and the attempt are suspects (code 11), the run moves to its
/// isolated route for one solo wake-up, which ends it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_child_that_dies_with_a_wake_up_and_a_task_is_settled_once_for_both() {
    let tasks = [(ABORT_ONCE_TASK, ExecutionMode::SharedAsync)];
    let workflows = vec![Workflow {
        name: NEIGHBOUR_FLOW,
        form: WorkflowForm::DurableFunction,
        mode: ExecutionMode::SharedAsync,
        steps: vec![WaitTarget::Task(ABORT_ONCE_TASK.to_owned())],
    }];
    let children = Children {
        isolated: 1,
        shared_async: 1,
        shared_thread: 0,
    };
    let flags = TestDir::new();
    let flag = flags.file("abort-once");
    std::fs::write(&flag, b"").expect("write the abort flag");
    let worker = TestWorker::start_lingering(&children, &tasks, workflows, LONG_LINGER).await;
    let input = json!({ "micros": ABORT_AFTER_MICROS, "abort_flag": flag }).to_string();
    let run = start_when_open(&worker.pool, NEIGHBOUR_FLOW, worker.class, input.as_bytes()).await;

    let detail = ended_workflow_run(&worker.pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert!(!Path::new(&flag).exists(), "the task took the flag");
    let records = wake_up_records(&worker.database, run).await;
    assert_eq!(
        records.first().map(|(ended_how, _)| *ended_how),
        Some(SeatEndCode::LostWithSharedChildProcess),
        "{records:?} {}",
        timeline_of(&worker.database, run).await
    );
    let client = worker.database.client();
    let incident = client
        .query_one(
            "SELECT count(*), coalesce(sum(suspect_count), 0)::int8 \
             FROM perennial.perennial_child_process_incidents",
            &[],
        )
        .await
        .expect("count the incidents");
    assert_eq!(
        (incident.get::<_, i64>(0), incident.get::<_, i64>(1)),
        (1, 2),
        "one incident with the wake-up and the attempt as its suspects"
    );
    let attempt_codes: Vec<Option<i16>> = client
        .query(
            "SELECT e.ended_how FROM perennial.perennial_task_run_ends e \
             JOIN perennial.perennial_workflow_run_steps s ON s.task_run_id = e.task_run_id \
             WHERE s.workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the step's end")
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(
        attempt_codes,
        vec![Some(SeatEndCode::LostWithSharedChildProcess.to_db_code())]
    );
    let suspect: i16 = client
        .query_one(
            "SELECT wake_up_suspect_count FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the suspect count")
        .get(0);
    assert_eq!(suspect, 1, "one unexplained death: one solo wake-up");
    let (_stopped, children) = worker.stop().await;
    assert!(children >= 3, "the dead shared child was replaced");
}
