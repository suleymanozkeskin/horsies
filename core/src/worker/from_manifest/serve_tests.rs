//! The services of a worker built from a manifest, on PostgreSQL 18.2 with
//! scripted children (real processes): a worker that runs the scheduler
//! fires a due schedule and its run ends; a send held in a separate app
//! database is relayed by the worker whose relay listens, and by one whose
//! relay polls; a cancel of a running task reaches its child and the run
//! ends cancelled; a workflow start is claimed and begun, and its wake-up
//! waits for a seat of its budget until the stop releases it. Each graceful
//! stop leaves no child process and no connection of the worker on any
//! database.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::boot::{boot_worker, Booted};
use super::serve::serve_until_stopped;
use super::services::AppOutboxRelaysEnd;
use super::tests::{
    definitions, ended_run, other_connections, parsed, recorded_pid, registered_class,
    send_when_open, start_of, task_class, until, worker_document_on, BOOT_WAIT, END_WAIT, POLL,
    STOP_WAIT, TASK_NAME,
};
use super::wake_ups::WakeUpsAtStop;
use super::*;
use crate::broker::core_rows::{checkout_batch, StatementLog};
use crate::broker::outbox::{
    call_answer_outbox, ensure_app_outbox_schema, outbox_send_in_tx, AppOutbox, CallAnswerOutcome,
};
use crate::broker::pools::session_core_pool_for_test_url;
use crate::broker::registries::{
    ExecutionMode, RetentionClassDeclaration, RetentionFamily, RetentionKind, WorkflowForm,
    WorkflowRunDeadline,
};
use crate::broker::schedules::{
    create_data_schedule, list_fires, CreateDataScheduleOutcome, CreateDataScheduleRequest,
    ScheduleFireEntryKind, ScheduleFiresPageRequest, ScheduleTarget,
};
use crate::broker::task_run_cancel::{
    cancel_task_run, CancelScope, CancelTaskRunOutcome, TaskRunCancel,
};
use crate::broker::workflow_start::{
    prepare_workflow_start, start_workflow, StartMode, StartWorkflowError,
    StartWorkflowItemOutcome, WorkflowStartItem,
};
use crate::catalog::RunEndKind;
use crate::core::config::app_databases::{
    AppDatabaseName, OutboxSchema, RelayPollEvery, RelayWake, SeparateAppDatabase,
};
use crate::core::config::{IntervalSchedule, SchedulePattern};
use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::core::history::identity::uuid7::{mint_task_id, mint_workflow_id};
use crate::core::history::reads::detail::DecodedValue;
use crate::db::{CorePool, IsolationLevel, TypedStatement};
use crate::test_support::TestDatabase;
use crate::worker::backoff::StartRetrySchedule;
use crate::worker::executor::slots::scripted::{
    answered_cancels_log, child_answering_every_run, child_ending_its_run_at_a_cancel,
    idle_child_recording_pid, process_ended, taken_runs_log, TestDir,
};
use crate::worker::executor::slots::{
    ChildOfRun, ExecutionClass, PoolStopReport, STOPPED_AT_STOP_REQUEST_CODE,
};
use crate::worker::executor::supervisor::{ChildCommand, SpawnerStopReport};
use crate::worker::worker::EndsAtStop;
use crate::workflow_engine::lifecycle::CommandIssuer;

static TEST_CHECKOUT: TypedStatement =
    TypedStatement::new("from_manifest_serve_tests_checkout", "SELECT 1", &[]);

/// The value that the answering child returns for every run.
const ANSWER: u32 = 7;
/// The name of the separate app database of the relay tests.
const APP_DATABASE: &str = "orders";
/// The interval of the polling relay.
const RELAY_POLL_EVERY_MS: u64 = 100;
/// The schedule of the scheduler test.
const SCHEDULE: &str = "app.schedules.every_second";
/// The workflow of the wake-up test.
const WORKFLOW: &str = "app.flows.graph";

/// A worker run of a test: the task of `run_worker`, its stop, its self
/// stop flag, and the pid file of its child.
struct RunningWorker {
    worker: tokio::task::JoinHandle<Result<WorkerRunEnd, WorkerStartRefused>>,
    stop: CancellationToken,
    self_stopped: Arc<AtomicBool>,
}

impl RunningWorker {
    /// Runs a worker of `manifest` with `definitions`.
    fn start(manifest: WorkerManifest, definitions: AppDefinitions) -> Self {
        let self_stopped = Arc::new(AtomicBool::new(false));
        let start = WorkerStart {
            definitions,
            ..start_of(manifest, &self_stopped)
        };
        let stop = CancellationToken::new();
        let worker = tokio::spawn(run_worker(start, stop.clone()));
        Self {
            worker,
            stop,
            self_stopped,
        }
    }

    /// Stops the worker and returns what its stop did.
    async fn stop(self) -> WorkerStopped {
        self.stop.cancel();
        let run = tokio::time::timeout(STOP_WAIT, self.worker)
            .await
            .expect("the worker stops within its bound")
            .expect("the worker task ends")
            .expect("the worker started");
        assert!(
            !self.self_stopped.load(Ordering::Acquire),
            "no liveness self-stop"
        );
        match run {
            WorkerRunEnd::Stopped(stopped) => stopped,
            WorkerRunEnd::StoppedDuringBoot(boot) => {
                panic!("the worker served before its stop: {boot:?}")
            }
        }
    }
}

/// The child of the worker ended, and no connection of the worker is left
/// on any of `databases`.
async fn assert_nothing_left(child_pid_file: &Path, databases: &[&TestDatabase]) {
    let child_pid = recorded_pid(child_pid_file);
    assert!(process_ended(child_pid), "the child {child_pid} ended");
    for database in databases {
        until(
            "the worker's connections are gone",
            super::tests::CONNECTIONS_GONE_WAIT,
            || async move { other_connections(database).await == 0 },
        )
        .await;
    }
}

/// The stop of the pools, the end path and the spawner ended clean.
fn assert_stopped_clean(stopped: &WorkerStopped) {
    assert_eq!(stopped.children.report, PoolStopReport::Drained);
    assert_eq!(stopped.end_path.ends, EndsAtStop::AllSettled);
    assert_eq!(stopped.spawner, SpawnerStopReport::AllReaped);
    assert!(
        matches!(
            stopped.app_outbox_relays,
            AppOutboxRelaysEnd::RanUntilTheStop
        ),
        "{:?}",
        stopped.app_outbox_relays
    );
}

/// A data schedule of [`TASK_NAME`] that is due every second.
async fn create_every_second_schedule(pool: &CorePool, class: i16) {
    let request = CreateDataScheduleRequest {
        name: SCHEDULE.to_owned(),
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: "a schedule of the worker's scheduler".to_owned(),
        pattern: SchedulePattern::Interval(IntervalSchedule {
            every: Duration::from_secs(1),
        }),
        timezone: "UTC".to_owned(),
        target: ScheduleTarget::Task {
            task_name: TASK_NAME.to_owned(),
            priority: None,
            deadline_after: None,
        },
        plain_input: br#"{"n":1}"#.to_vec(),
        retention_class_id: class,
        catch_up: 1,
    };
    let created = create_data_schedule(pool, StatementLog::Off, &request, None)
        .await
        .expect("create the schedule");
    assert!(
        matches!(created, CreateDataScheduleOutcome::Applied { .. }),
        "{created:?}"
    );
}

/// The task run of the first fire of [`SCHEDULE`], once it fired.
async fn first_fired_run(pool: &CorePool) -> Uuid {
    let request = ScheduleFiresPageRequest::first(SCHEDULE, 10).expect("a page request");
    tokio::time::timeout(END_WAIT, async {
        loop {
            let page = list_fires(pool, StatementLog::Off, &request)
                .await
                .expect("list the fires");
            let fired = page.entries.iter().find_map(|entry| match &entry.kind {
                ScheduleFireEntryKind::FiredTaskRun { task_run_id, .. } => Some(*task_run_id),
                ScheduleFireEntryKind::FiredWorkflowRun { .. }
                | ScheduleFireEntryKind::Refused { .. } => None,
            });
            match fired {
                Some(task_run_id) => break task_run_id,
                None => tokio::time::sleep(POLL).await,
            }
        }
    })
    .await
    .expect("the scheduler fires the schedule within the end wait")
}

/// A worker whose manifest runs the scheduler fires a due schedule of a
/// task target: the fired task run runs in the worker's child and ends
/// completed, and the stop leaves nothing behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_that_runs_the_scheduler_fires_a_due_schedule_and_the_fired_run_ends() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run(Path::new(&pid_file), ANSWER);
    let mut document = worker_document_on(database.url(), &command);
    document["scheduler"] = json!({"kind": "RUN_SCHEDULER", "check_interval_seconds": 1});
    let worker = RunningWorker::start(parsed(&document), definitions());

    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let _opened = send_when_open(&pool, class, br#"{"n":0}"#).await;
    create_every_second_schedule(&pool, class).await;
    let fired = first_fired_run(&pool).await;
    let record = ended_run(&pool, fired).await;
    pool.close();
    assert_eq!(record.outcome, RunEndKind::Completed);
    assert_eq!(record.result, Some(DecodedValue::Decoded(b"7".to_vec())));

    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    assert_nothing_left(Path::new(&pid_file), &[&database]).await;
    database.drop().await;
}

/// The app database entry of the manifest for `app` whose relay wakes as
/// `relay_wake` says.
fn app_database_entry(app: &TestDatabase, relay_wake: &Value) -> Value {
    json!({
        APP_DATABASE: {
            "kind": "SEPARATE",
            "database_url": app.url(),
            "schema": "public",
            "relay_wake": relay_wake,
        }
    })
}

/// The outbox of the app database `app` as the app declares it, installed.
async fn installed_outbox(app_pool: &CorePool, app: &TestDatabase, wake: RelayWake) -> AppOutbox {
    let declared = SeparateAppDatabase::new(app.url(), OutboxSchema::public(), wake);
    let outbox = AppOutbox::of_declaration(
        AppDatabaseName::parse(APP_DATABASE).expect("a name"),
        &declared,
    );
    ensure_app_outbox_schema(app_pool, &outbox, StatementLog::Off)
        .await
        .expect("install the outbox");
    outbox
}

/// Commits one send of [`TASK_NAME`] into `outbox` in a caller's
/// transaction on the app database; returns its record and its task run.
async fn commit_held_send(
    app_pool: &CorePool,
    outbox: &AppOutbox,
    class: i16,
) -> (crate::broker::outbox::DeferredCallRecord, Uuid) {
    let item = TaskSendItem::new(TASK_NAME, class, br#"{"order":1}"#.to_vec());
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
    let deadline = app_pool.caller_work_deadline();
    let mut connection = checkout_batch(app_pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("checkout");
    let mut transaction = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let record = outbox_send_in_tx(
        &mut transaction,
        StatementLog::Off,
        outbox,
        &prepared,
        deadline,
    )
    .await
    .expect("the held send");
    transaction.commit(deadline).await.expect("commit");
    (record, prepared.task_run_id)
}

/// A send held in the outbox of a separate app database, whose relay wakes
/// as `relay_wake` (manifest) and `wake` (the app's declaration) say, is
/// relayed by a worker built from a manifest: the call is applied, the task
/// run runs in the worker's child and ends completed, and the stop leaves
/// no connection on either database.
async fn assert_a_held_send_is_relayed_and_runs(relay_wake: &Value, wake: RelayWake) {
    let database = TestDatabase::create_empty().await;
    let app = TestDatabase::create_empty().await;
    let app_pool = session_core_pool_for_test_url(app.url(), 2);
    let outbox = installed_outbox(&app_pool, &app, wake).await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run(Path::new(&pid_file), ANSWER);
    let mut document = worker_document_on(database.url(), &command);
    document["app_databases"] = app_database_entry(&app, relay_wake);
    let worker = RunningWorker::start(parsed(&document), definitions());

    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let (record, task_run_id) = commit_held_send(&app_pool, &outbox, class).await;
    let run = ended_run(&pool, task_run_id).await;
    assert_eq!(run.outcome, RunEndKind::Completed);
    let answer = call_answer_outbox(&pool, &app_pool, StatementLog::Off, &outbox, &record)
        .await
        .expect("the answer of the call");
    assert!(
        matches!(answer, CallAnswerOutcome::Applied(_)),
        "{answer:?}"
    );
    pool.close();
    app_pool.close();

    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    assert_nothing_left(Path::new(&pid_file), &[&database, &app]).await;
    app.drop().await;
    database.drop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_send_in_a_separate_app_database_is_relayed_by_a_worker_whose_relay_listens() {
    assert_a_held_send_is_relayed_and_runs(
        &json!({"kind": "LISTEN_ON_DATABASE_URL"}),
        RelayWake::ListenOnDatabaseUrl,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_send_in_a_separate_app_database_is_relayed_by_a_worker_whose_relay_polls() {
    assert_a_held_send_is_relayed_and_runs(
        &json!({"kind": "POLL", "every_ms": RELAY_POLL_EVERY_MS}),
        RelayWake::Poll {
            every: RelayPollEvery::parse(Duration::from_millis(RELAY_POLL_EVERY_MS))
                .expect("an interval"),
        },
    )
    .await;
}

/// The lines of `log`, or none while it does not exist.
fn lines_of(log: &Path) -> Vec<String> {
    match std::fs::read_to_string(log) {
        Ok(text) => text.lines().map(str::to_owned).collect(),
        Err(_) => Vec::new(),
    }
}

/// Sends the owed notices of every committed write, as the pump of the
/// handle that wrote them does after its write.
async fn send_owed_notices(database: &TestDatabase) {
    let _sent = database
        .client()
        .query_one(
            "SELECT notices_sent, gap_rows_taken FROM horsies_send_owed_notices($1)",
            &[&crate::broker::owed_notices::DRAIN_ROW_LIMIT],
        )
        .await
        .expect("send the owed notices");
}

/// An operator's cancel of `task_run_id` that stops its body if it runs.
fn operator_cancel(task_run_id: Uuid, class: i16) -> TaskRunCancel {
    TaskRunCancel {
        task_run_id,
        retention_class_id: Some(class),
        scope: CancelScope::StopIfRunning,
        command_id: mint_task_id().expect("a command id"),
        operator_reason: "a cancel of a running task".to_owned(),
        issuer: CommandIssuer::Operator,
    }
}

/// The definitions of [`definitions`] with the error code that the end of
/// an operator's cancel stores: the registration writes the codes that its
/// input names.
fn definitions_with_the_cancel_code() -> AppDefinitions {
    AppDefinitions {
        error_codes: vec![STOPPED_AT_STOP_REQUEST_CODE.to_owned()],
        ..definitions()
    }
}

/// A cancel of a task that runs in a child of a worker built from a
/// manifest reaches the child through the stop notice channel (its owed
/// notice sent as the cancelling handle's pump sends it): the child answers
/// that the run was cancelled, the worker writes the end of the stopped
/// attempt, and the run ends cancelled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancel_of_a_running_task_reaches_its_child_and_the_run_ends_cancelled() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_ending_its_run_at_a_cancel(Path::new(&pid_file));
    let manifest = parsed(&worker_document_on(database.url(), &command));
    let worker = RunningWorker::start(manifest, definitions_with_the_cancel_code());

    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let task_run_id = send_when_open(&pool, class, br#"{"n":1}"#).await;
    let runs = taken_runs_log(Path::new(&pid_file));
    until("the child takes the run", END_WAIT, || {
        let taken = lines_of(&runs).contains(&task_run_id.to_string());
        async move { taken }
    })
    .await;
    let cancelled = cancel_task_run(
        &pool,
        StatementLog::Off,
        &operator_cancel(task_run_id, class),
        None,
    )
    .await
    .expect("the cancel");
    assert!(
        matches!(cancelled, CancelTaskRunOutcome::CancelRequested { .. }),
        "{cancelled:?}"
    );
    send_owed_notices(&database).await;
    let record = ended_run(&pool, task_run_id).await;
    pool.close();
    assert_eq!(record.outcome, RunEndKind::Cancelled);
    assert_eq!(
        lines_of(&answered_cancels_log(Path::new(&pid_file))),
        vec![task_run_id.to_string()],
        "the child answered the cancel of its run"
    );

    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    assert_nothing_left(Path::new(&pid_file), &[&database]).await;
    database.drop().await;
}

/// The definitions of [`definitions`] with one graph workflow whose version
/// 1 wakes up on the default queue in the isolated mode, and its class.
fn definitions_with_a_workflow() -> AppDefinitions {
    let mut definitions = definitions();
    definitions.retention_classes = vec![
        task_class(),
        RetentionClassDeclaration {
            family: RetentionFamily::Workflow,
            kind: RetentionKind::Period { days: 14 },
        },
    ];
    definitions.workflows = vec![crate::broker::registries::WorkflowDeclaration {
        name: WORKFLOW.to_owned(),
        form: WorkflowForm::Graph,
        signals: Vec::new(),
        published_value_names: Vec::new(),
    }];
    definitions.workflow_versions = vec![crate::broker::registries::WorkflowVersionDeclaration {
        workflow_name: WORKFLOW.to_owned(),
        version: 1,
        wake_up_queue: "default".to_owned(),
        wake_up_priority: 50,
        execution_mode: ExecutionMode::Isolated,
        run_limit: None,
        run_deadline: WorkflowRunDeadline::NoDeadline,
        run_hooks: Vec::new(),
        step_definitions: Vec::new(),
        observed_definitions: Vec::new(),
        sent_definitions: Vec::new(),
        signals: Vec::new(),
    }];
    definitions
}

/// Starts one run of [`WORKFLOW`] once the partitions of its class are
/// open.
async fn start_when_open(pool: &CorePool, class: i16) -> Uuid {
    let item = WorkflowStartItem::new(WORKFLOW, Some(1), class, b"{}".to_vec());
    let prepared = prepare_workflow_start(&item, &Default::default()).expect("prepare");
    let started = tokio::time::timeout(BOOT_WAIT, async {
        loop {
            match start_workflow(pool, StatementLog::Off, None, &prepared, StartMode::Fresh).await {
                Err(StartWorkflowError::IdRangeNotOpen { .. }) => tokio::time::sleep(POLL).await,
                other => break other.expect("the start writes"),
            }
        }
    })
    .await
    .expect("the partitions open within the boot wait");
    match started.item {
        StartWorkflowItemOutcome::Started {
            workflow_run_id, ..
        } => workflow_run_id,
        other => panic!("expected Started, got {other:?}"),
    }
}

/// The wake-up state, wake-up worker and entry state of `run`.
async fn wake_up_row(database: &TestDatabase, run: Uuid) -> (i16, Option<i32>, i16) {
    let row = database
        .client()
        .query_one(
            "SELECT r.wake_up_state, r.wake_up_worker_id, q.state \
             FROM horsies_workflow_runs r \
             JOIN horsies_wake_up_queue q ON q.workflow_run_id = r.id \
             WHERE r.id = $1",
            &[&run],
        )
        .await
        .expect("read the wake-up");
    (row.get(0), row.get(1), row.get(2))
}

/// The id of the registered workflow retention class.
async fn workflow_class(database: &TestDatabase) -> i16 {
    database
        .client()
        .query_one(
            "SELECT retention_class_id FROM horsies_retention_classes WHERE family = $1",
            &[&RetentionFamily::Workflow.as_i16()],
        )
        .await
        .expect("the worker registered the workflow class")
        .get(0)
}

/// A workflow start is claimed and begun by a worker built from a manifest
/// that registers its version: the begun wake-up is handed to the seats of
/// the isolated budget (where the dispatch of wake-ups to child seats takes
/// it), its run records the begin by this worker, and the graceful stop
/// releases it unhosted, back to waiting.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_workflow_start_is_claimed_and_begun_and_waits_at_the_seats_of_its_budget() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = idle_child_recording_pid(Path::new(&pid_file));
    let self_stopped = Arc::new(AtomicBool::new(false));
    let start = WorkerStart {
        definitions: definitions_with_a_workflow(),
        ..start_of(
            parsed(&worker_document_on(database.url(), &command)),
            &self_stopped,
        )
    };
    let stop = CancellationToken::new();
    let booted = match boot_worker(start, &StartRetrySchedule::WORKER_START, &stop).await {
        Ok(Booted::Serving(booted)) => booted,
        Ok(Booted::StoppedDuringBoot(stopped)) => panic!("stopped during the boot: {stopped:?}"),
        Err(refused) => panic!("the worker starts: {refused}"),
    };
    let seats = Arc::clone(&booted.serving.wake_ups);
    let serve_stop = stop.clone();
    let served = tokio::spawn(async move { serve_until_stopped(*booted, &serve_stop).await });

    let pool = session_core_pool_for_test_url(database.url(), 2);
    let run = start_when_open(&pool, workflow_class(&database).await).await;
    pool.close();
    until("the wake-up waits for a seat", END_WAIT, || {
        let waiting = seats.waiting().len();
        async move { waiting == 1 }
    })
    .await;
    let hand_off = seats.waiting().remove(0);
    assert_eq!(hand_off.wake_up.workflow_run_id, run);
    assert_eq!(hand_off.wake_up.form, WorkflowForm::Graph);
    assert_eq!(hand_off.budget, ExecutionClass::Isolated);
    assert_eq!(hand_off.child, ChildOfRun::AnyChild);
    assert_eq!(
        wake_up_row(&database, run).await,
        (2, Some(hand_off.wake_up.worker_id), 2),
        "the run records the begin by this worker; its entry is claimed"
    );

    stop.cancel();
    let stopped = tokio::time::timeout(STOP_WAIT, served)
        .await
        .expect("the worker stops within its bound")
        .expect("the serve task ends");
    assert_eq!(
        stopped.wake_ups,
        WakeUpsAtStop {
            release_applied: 1,
            not_held: 0,
            left_to_the_reaper: 0,
        }
    );
    assert_stopped_clean(&stopped);
    let (_state, _worker, entry_state) = wake_up_row(&database, run).await;
    assert_eq!(entry_state, 1, "the released entry waits again");
    assert!(
        !self_stopped.load(Ordering::Acquire),
        "no liveness self-stop"
    );
    assert_nothing_left(Path::new(&pid_file), &[&database]).await;
    database.drop().await;
}

/// A worker of a manifest that does not run the scheduler is built with no
/// scheduler; one that runs it takes its check interval. Pure.
#[test]
fn the_scheduler_of_the_manifest_is_planned_with_its_check_interval() {
    let command = ChildCommand {
        program: "/bin/true".into(),
        args: Vec::new(),
    };
    let url = "postgresql://horsies@127.0.0.1:1/horsies";
    let mut document = worker_document_on(url, &command);
    let plan = super::boot::plan_of(&parsed(&document), &definitions()).expect("a plan");
    assert_eq!(plan.scheduler, super::services::SchedulerPlan::NoScheduler);
    document["scheduler"] = json!({"kind": "RUN_SCHEDULER", "check_interval_seconds": 7});
    let plan = super::boot::plan_of(&parsed(&document), &definitions()).expect("a plan");
    let super::services::SchedulerPlan::RunScheduler(config) = plan.scheduler else {
        panic!("the manifest runs the scheduler");
    };
    assert_eq!(config.check_interval_seconds, 7);
}

/// A worker whose definitions declare a workflow version needs the wake-up
/// crash limit of the recovery settings: with none, the start is refused
/// before any I/O. Pure.
#[test]
fn a_worker_of_workflows_without_a_wake_up_crash_limit_is_refused() {
    let command = ChildCommand {
        program: "/bin/true".into(),
        args: Vec::new(),
    };
    let url = "postgresql://horsies@127.0.0.1:1/horsies";
    let mut document = worker_document_on(url, &command);
    document["recovery"]["wake_up_crash_limit"] = json!({"kind": "NOT_SET"});
    let refused = super::boot::plan_of(&parsed(&document), &definitions_with_a_workflow())
        .err()
        .expect("the plan is refused");
    assert!(
        matches!(
            refused,
            WorkerStartRefused::WakeUpPolicy(WakeUpPolicyRefused::CrashLimitNotSet { versions: 1 })
        ),
        "{refused}"
    );
    assert!(super::boot::plan_of(&parsed(&document), &definitions()).is_ok());
}
