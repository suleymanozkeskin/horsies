//! The services of a worker built from a manifest, on PostgreSQL 18.2 with
//! scripted children (real processes): a worker that runs the scheduler
//! fires a due schedule and its run ends; a send held in a separate app
//! database is relayed by the worker whose relay listens, and by one whose
//! relay polls; a cancel of a running task reaches its child and the run
//! ends cancelled; a task whose input reaches no child is ended by the
//! worker. Each graceful stop leaves no child process and no connection of
//! the worker on any database.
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
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::boot::{boot_worker, Booted};
use super::services::AppOutboxRelaysEnd;
use super::tests::{
    definitions, ended_run, other_connections, recorded_pid, registered_class, send_when_open,
    start_of, task_class, until, worker_document_on, BOOT_WAIT, END_WAIT, POLL, STOP_WAIT,
    TASK_NAME,
};
use super::*;
use crate::worker::backoff::StartRetrySchedule;
use crate::worker::executor::slots::scripted::{
    answered_cancels_log, child_answering_every_run, child_ending_its_run_at_a_cancel,
    idle_child_recording_pid, process_ended, taken_runs_log,
};
use crate::worker::executor::slots::{ChildOfRun, PoolStopReport};
use crate::worker::executor::supervisor::SpawnerStopReport;
use crate::worker::worker::EndsAtStop;
use perennial_core_db::db::{CorePool, IsolationLevel, TypedStatement};
use perennial_core_model::catalog::{BuiltInCode, RunEndKind, SeatEndCode};
use perennial_core_model::core::child_command::ChildCommand;
use perennial_core_model::core::config::app_databases::{
    AppDatabaseName, OutboxSchema, RelayPollEvery, RelayWake, SeparateAppDatabase,
};
use perennial_core_model::core::config::{IntervalSchedule, SchedulePattern};
use perennial_core_model::core::declarations::{
    RetentionClassDeclaration, RetentionFamily, RetentionKind, WorkflowForm, WorkflowRunDeadline,
};
use perennial_core_model::core::served_app::ServedApp;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::outbox::{
    call_answer_outbox, ensure_app_outbox_schema, outbox_send_in_tx, AppOutbox, CallAnswerOutcome,
    FIXTURE_RETENTION,
};
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::broker::schedules::{
    create_data_schedule, list_fires, CreateDataScheduleOutcome, CreateDataScheduleRequest,
    ScheduleFireEntryKind, ScheduleFiresPageRequest, ScheduleTarget,
};
use perennial_core_store::broker::task_run_cancel::{
    cancel_task_run, CancelScope, CancelTaskRunOutcome, TaskRunCancel,
};
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::history::identity::uuid7::{mint_task_id, mint_workflow_id};
use perennial_core_store::history::reads::detail::DecodedValue;
use perennial_core_store::test_support::TestDatabase;
use perennial_core_store::workflow_engine::lifecycle::CommandIssuer;
use perennial_core_store::workflow_engine::start::{prepare_workflow_start, WorkflowStartItem};
use perennial_core_store::workflow_engine::start_statement::{
    start_workflow, StartMode, StartWorkflowError, StartWorkflowItemOutcome,
};

static TEST_CHECKOUT: TypedStatement =
    TypedStatement::new("from_manifest_serve_tests_checkout", "SELECT 1", &[]);

/// The value that the answering child returns for every run.
pub(super) const ANSWER: u32 = 7;
/// The name of the separate app database of the relay tests.
const APP_DATABASE: &str = "orders";
/// The interval of the polling relay.
const RELAY_POLL_EVERY_MICROS: u64 = 100_000;
/// The schedule of the scheduler test.
const SCHEDULE: &str = "app.schedules.every_second";

/// A worker run of a test: the task of `run_worker`, its stop, its self
/// stop flag, and the pid file of its child.
pub(super) struct RunningWorker {
    worker: tokio::task::JoinHandle<Result<WorkerRunEnd, WorkerStartRefused>>,
    stop: CancellationToken,
    self_stopped: Arc<AtomicBool>,
}

impl RunningWorker {
    /// Runs a worker of `manifest` with `definitions`.
    pub(super) fn start(manifest: WorkerManifest, definitions: AppDefinitions) -> Self {
        Self::start_with_fault(manifest, definitions, LoopFault::default())
    }

    /// Runs a worker of `manifest` with `definitions` whose attempts build
    /// their `attempt.app` operations from `app`.
    pub(super) fn start_serving_app(
        manifest: WorkerManifest,
        definitions: AppDefinitions,
        app: perennial_core_operations::client_calls::attempt::AttemptApp,
    ) -> Self {
        let self_stopped = Arc::new(AtomicBool::new(false));
        let start = WorkerStart {
            definitions,
            app,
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

    /// Runs a worker of `manifest` with `definitions` and the planted
    /// `fault` of one of its service loops.
    pub(super) fn start_with_fault(
        manifest: WorkerManifest,
        definitions: AppDefinitions,
        fault: LoopFault,
    ) -> Self {
        let self_stopped = Arc::new(AtomicBool::new(false));
        let start = WorkerStart {
            definitions,
            ..start_of(manifest, &self_stopped)
        };
        let stop = CancellationToken::new();
        let worker_stop = stop.clone();
        let worker = tokio::spawn(async move {
            run_worker_with(start, &StartRetrySchedule::WORKER_START, fault, worker_stop).await
        });
        Self {
            worker,
            stop,
            self_stopped,
        }
    }

    /// Waits for the end of the worker, which no stop asked for, within the
    /// stop bound.
    pub(super) async fn end_by_itself(self) -> WorkerRunEnd {
        tokio::time::timeout(STOP_WAIT, self.worker)
            .await
            .expect("the worker ends within its bound")
            .expect("the worker task ends")
            .expect("the worker started")
    }

    /// Whether the liveness rule asked the worker to stop.
    pub(super) fn has_self_stopped(&self) -> bool {
        self.self_stopped.load(Ordering::Acquire)
    }

    /// How the run of the worker ended, as its debug text. Waits while the
    /// worker serves. A caller calls it no more once it gave the end.
    pub(super) async fn ended(&mut self) -> String {
        format!("{:?}", (&mut self.worker).await)
    }

    /// Whether the run of the worker ended.
    pub(super) fn has_ended(&self) -> bool {
        self.worker.is_finished()
    }

    /// Asks the worker to stop, and does not wait for its end.
    pub(super) fn request_stop(&self) {
        self.stop.cancel();
    }

    /// Stops the worker and returns what its stop did.
    pub(super) async fn stop(self) -> WorkerStopped {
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
            WorkerRunEnd::ServiceLoopDied { death, .. } => {
                panic!("a service loop of the worker died: {death:?}")
            }
            WorkerRunEnd::SchemaStopped { stop } => {
                panic!("the schema stopped the worker: {stop}")
            }
            WorkerRunEnd::ChildrenFailed { failure, .. } => {
                panic!("the children of the worker failed: {failure}")
            }
        }
    }
}

/// The child of the worker ended, and no connection of the worker is left
/// on any of `databases`.
pub(super) async fn assert_nothing_left(child_pid_file: &Path, databases: &[&TestDatabase]) {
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

/// The stop of the pools, the end path, the spawner and the relays ended
/// clean.
pub(super) fn assert_stopped_clean(stopped: &WorkerStopped) {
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
    assert_eq!(
        stopped.held_command_relay,
        HeldCommandRelayEnd::RanUntilTheStop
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

/// The stored input of a task is not text, so no child can take it: the worker
/// ends the run itself, and runs the task that was sent after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_whose_input_is_not_text_is_ended_by_the_worker_which_serves_on() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run(Path::new(&pid_file), ANSWER);
    let worker = RunningWorker::start(
        parsed(&worker_document_on(database.url(), &command)),
        definitions(),
    );
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let not_text = send_when_open(&pool, class, &[0xff]).await;
    let text = send_when_open(&pool, class, b"{}").await;

    let ended = ended_run(&pool, not_text).await;
    assert_eq!(ended.outcome, RunEndKind::Failed);
    assert_eq!(ended.ended_how, Some(SeatEndCode::StoredInputUnreadable));
    assert_eq!(
        ended.error_code.as_deref(),
        Some(BuiltInCode::StoredInputUnreadable.as_str())
    );
    assert_eq!(ended_run(&pool, text).await.outcome, RunEndKind::Completed);
    pool.close();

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

/// A worker does not start on the outbox of another Perennial installation: its
/// relay would refuse and delete the calls of the owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_does_not_start_on_the_outbox_of_another_installation() {
    let database = perennial_core_store::test_support::installed_database().await;
    let app = TestDatabase::create_empty().await;
    let app_pool = session_core_pool_for_test_url(app.url(), 1);
    let every = RelayPollEvery::parse(Duration::from_secs(1)).expect("an interval");
    let _outbox = installed_outbox(&app_pool, &app, RelayWake::Poll { every }).await;
    app_pool.close();
    let _owned = app
        .client()
        .execute(
            "INSERT INTO public.perennial_app_outbox_owner (installation_id) \
             VALUES (gen_random_uuid())",
            &[],
        )
        .await
        .expect("another installation owns the outbox");
    let dir = TestDir::new();
    let command = idle_child_recording_pid(Path::new(&dir.file("child.pid")));
    let mut document = worker_document_on(database.url(), &command);
    document["app_databases"] =
        app_database_entry(&app, &json!({"kind": "POLL", "every_micros": 1_000_000}));
    let start = start_of(parsed(&document), &Arc::new(AtomicBool::new(false)));

    let ended = run_worker(start, CancellationToken::new()).await;

    assert!(
        matches!(
            ended,
            Err(WorkerStartRefused::AppOutboxOfAnotherInstallation { .. })
        ),
        "{ended:?}"
    );
    app.drop().await;
    database.drop().await;
}

/// Commits one send of [`TASK_NAME`] into `outbox` in a caller's
/// transaction on the app database; returns its record and its task run.
async fn commit_held_send(
    app_pool: &CorePool,
    outbox: &AppOutbox,
    class: i16,
) -> (
    perennial_core_store::broker::outbox::DeferredCallRecord,
    Uuid,
) {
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
        FIXTURE_RETENTION,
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
        &json!({"kind": "POLL", "every_micros": RELAY_POLL_EVERY_MICROS}),
        RelayWake::Poll {
            every: RelayPollEvery::parse(Duration::from_micros(RELAY_POLL_EVERY_MICROS))
                .expect("an interval"),
        },
    )
    .await;
}

/// The lines of `log`, or none while it does not exist.
pub(super) fn lines_of(log: &Path) -> Vec<String> {
    match std::fs::read_to_string(log) {
        Ok(text) => text.lines().map(str::to_owned).collect(),
        Err(_) => Vec::new(),
    }
}

/// Sends the owed notices of every committed write, as the pump of the
/// handle that wrote them does after its write.
pub(super) async fn send_owed_notices(database: &TestDatabase) {
    let _sent = database
        .client()
        .query_one(
            "SELECT notices_sent, gap_rows_taken FROM perennial.perennial_send_owed_notices($1)",
            &[&perennial_core_store::broker::owed_notices::DRAIN_ROW_LIMIT],
        )
        .await
        .expect("send the owed notices");
}

/// An operator's cancel of `task_run_id` that stops its body if it runs.
pub(super) fn operator_cancel(task_run_id: Uuid, class: i16) -> TaskRunCancel {
    TaskRunCancel {
        task_run_id,
        retention_class_id: Some(class),
        scope: CancelScope::StopIfRunning,
        command_id: mint_task_id().expect("a command id"),
        operator_reason: "a cancel of a running task".to_owned(),
        issuer: CommandIssuer::Operator,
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
    let worker = RunningWorker::start(manifest, definitions());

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

/// A worker of a manifest that does not run the scheduler is built with no
/// scheduler; one that runs it takes its check interval. Pure.
#[test]
fn the_scheduler_of_the_manifest_is_planned_with_its_check_interval() {
    let command = ChildCommand {
        program: "/bin/true".into(),
        args: Vec::new(),
    };
    let url = "postgresql://perennial@127.0.0.1:1/perennial";
    let mut document = worker_document_on(url, &command);
    let plan = super::boot::plan_of(&parsed(&document), &definitions(), &ServedApp::NoClient)
        .expect("a plan");
    assert_eq!(plan.scheduler, super::services::SchedulerPlan::NoScheduler);
    document["scheduler"] = json!({"kind": "RUN_SCHEDULER", "check_interval_seconds": 7});
    let plan = super::boot::plan_of(&parsed(&document), &definitions(), &ServedApp::NoClient)
        .expect("a plan");
    let super::services::SchedulerPlan::RunScheduler(config) = plan.scheduler else {
        panic!("the manifest runs the scheduler");
    };
    assert_eq!(config.check_interval_seconds, 7);
}

/// Installs a trigger on `perennial_attempt_queue` that fails the first claim
/// `UPDATE` with `serialization_failure` (40001) and allows later claims.
async fn install_fail_first_claim_trigger(database: &TestDatabase) {
    database
        .client()
        .batch_execute(
            "CREATE SEQUENCE perennial.test_claim_tries;
             CREATE FUNCTION perennial.test_fail_first_claim() RETURNS trigger
             LANGUAGE plpgsql AS $body$
             BEGIN
                 IF nextval('perennial.test_claim_tries') = 1 THEN
                     RAISE EXCEPTION 'transient claim failure'
                         USING ERRCODE = 'serialization_failure';
                 END IF;
                 RETURN NEW;
             END
             $body$;
             CREATE TRIGGER test_fail_first_claim
                 BEFORE UPDATE ON perennial.perennial_attempt_queue
                 FOR EACH ROW WHEN (OLD.state = 1 AND NEW.state = 2)
                 EXECUTE FUNCTION perennial.test_fail_first_claim();",
        )
        .await
        .expect("install claim failure trigger");
}

/// A claim turn that hits a transient database failure is logged and counted
/// as failed, and the claim loop claims the task on a later turn.
#[tokio::test]
async fn a_claim_error_that_can_clear_is_logged_and_the_loop_claims_again() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run(Path::new(&pid_file), ANSWER);
    let capture = perennial_core_store::test_support::LogCapture::new();
    let guard = capture.set_default();
    let worker = RunningWorker::start(
        parsed(&worker_document_on(database.url(), &command)),
        definitions(),
    );
    let class = registered_class(&database).await;
    install_fail_first_claim_trigger(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);

    let task_id = send_when_open(&pool, class, br#"{"n":1}"#).await;
    let record = ended_run(&pool, task_id).await;
    pool.close();
    let stopped = worker.stop().await;
    drop(guard);

    assert_eq!(record.outcome, RunEndKind::Completed);
    let tries: i64 = database
        .client()
        .query_one("SELECT last_value FROM perennial.test_claim_tries", &[])
        .await
        .expect("read claim tries")
        .get(0);
    assert!(tries >= 2, "the claim was tried again: {tries}");
    assert!(
        capture
            .events()
            .iter()
            .any(|event| event.level == tracing::Level::WARN
                && event.message.contains("a claim turn of the worker failed")),
        "expected a warning for the failed claim turn"
    );
    assert_stopped_clean(&stopped);
    database.drop().await;
}

/// When a 1-seat worker finishes an attempt and drops its held end,
/// `settle_attempt` wakes the claim wait via `freed` so a second waiting task
/// starts immediately, well before `CLAIM_POLL_INTERVAL`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ended_attempt_wakes_the_claim_wait_before_the_poll_interval() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run(Path::new(&pid_file), ANSWER);
    let worker = RunningWorker::start(
        parsed(&worker_document_on(database.url(), &command)),
        definitions(),
    );
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);

    // Send two tasks before the first finishes: the 1-seat worker takes the
    // first, consumes its send doorbell, and must wake via `freed` once the
    // first attempt ends and drops its held end.
    let first = send_when_open(&pool, class, br#"{"n":1}"#).await;
    let second = send_when_open(&pool, class, br#"{"n":2}"#).await;
    let _r1 = ended_run(&pool, first).await;
    let after_first = std::time::Instant::now();
    let r2 = ended_run(&pool, second).await;
    let gap = after_first.elapsed();
    pool.close();

    assert_eq!(r2.outcome, RunEndKind::Completed);
    assert!(
        gap < perennial_core_model::core::worker_bounds::CLAIM_POLL_INTERVAL,
        "second task waited {gap:?}, past CLAIM_POLL_INTERVAL"
    );
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    database.drop().await;
}

fn split_shared_manifest_on(url: &str, command: &ChildCommand) -> WorkerManifest {
    let mut doc = worker_document_on(url, command);
    doc["profiles"]["one_isolated"]["shared_async"] = json!({
        "kind": "CHILDREN",
        "count": 1,
        "seats": 4,
        "recycle": {"after": {"kind": "NO_LIMIT"}, "above": {"kind": "NO_LIMIT"}},
        "pool": {"min_size": 1, "max_size": {"kind": "FROM_SEATS"}, "pre_ping": false},
        "executor": {"kind": "THREADS", "threads": 2},
        "max_drain_time_micros": 5_000_000,
        "database_step_connections": 0
    });
    doc["profiles"]["one_isolated"]["claim"]["per_queue_per_pass"] =
        json!({"kind": "TASKS", "tasks": 2});
    doc["claim"]["prefetch_buffer"] = json!(1);
    parsed(&doc)
}

fn shared_thread_definitions() -> AppDefinitions {
    use perennial_core_model::core::declarations::{TaskOptionsSpec, TaskPlacement};
    let mut defs = definitions();
    defs.tasks[0].placement = TaskPlacement::Queued {
        queue_name: "default".to_owned(),
        execution_mode: ExecutionMode::SharedThread,
        run_limit: None,
        retention: Some(
            perennial_core_model::core::declarations::RetentionKind::Period { days: 14 },
        ),
    };
    defs.tasks[0].options =
        TaskOptionsSpec::from_encoded(br#"{"timeout_micros":30000000}"#.to_vec());
    defs
}

/// A worker with isolated=1, shared_async=1x4, shared_thread=0 serves
/// `SharedThread` tasks by fallback to `Isolated`: both the first task (direct
/// begin via `BeginRoom::take`) and a second task (via `ClaimedAhead::take_for`)
/// begin and complete instead of staying claimed forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_serving_shared_thread_by_fallback_to_isolated_begins_and_completes_tasks() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run(Path::new(&pid_file), ANSWER);
    let worker = RunningWorker::start(
        split_shared_manifest_on(database.url(), &command),
        shared_thread_definitions(),
    );
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);

    let first = send_when_open(&pool, class, br#"{"n":1}"#).await;
    let second = send_when_open(&pool, class, br#"{"n":2}"#).await;
    let r1 = ended_run(&pool, first).await;
    let r2 = ended_run(&pool, second).await;
    pool.close();

    assert_eq!(r1.outcome, RunEndKind::Completed);
    assert_eq!(r2.outcome, RunEndKind::Completed);
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    database.drop().await;
}
