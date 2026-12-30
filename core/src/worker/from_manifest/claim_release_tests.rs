//! The claims of a serving worker between the claim and the end of the
//! attempt, on PostgreSQL 18.2 with real child processes: a begin or an input
//! read that loses its reply, a stop between a claim and its begin (of a task
//! and of a wake-up), and an end that the database refuses for good. Each claim
//! goes on while its worker lives: its begin is sent again, it is released, or
//! the recovery turn of the worker ends it.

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

use super::serve_tests::{assert_stopped_clean, RunningWorker, ANSWER};
use super::test_child::{core_test_child_command, LEAF_FLOW};
use super::tests::{
    definitions, ended_run, registered_class, send_item_when_open, send_when_open, until,
    worker_document_on, worker_manifest_on, END_WAIT, TASK_NAME,
};
use super::wake_up_seat_tests::{app_definitions, manifest_document_of, Children, Workflow};
use super::wake_up_tests::{ended_workflow_run, start_when_open, wake_up_records, workflow_class};
use super::*;
use crate::worker::executor::slots::scripted::child_answering_every_run;
use crate::worker::own_stop::OwnStopWrite;
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::{AttemptEndedBy, RunEndKind, SeatEndCode, WorkflowRunState};
use perennial_core_model::core::child_command::ChildCommand;
use perennial_core_model::core::config::recovery::RecoveryConfig;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::owed_notices::{drain_run, DrainRunEnd, RunDeadline};
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::history::enqueue::TaskSendItem;
use perennial_core_store::history::identity::uuid7::mint_task_id;
use perennial_core_store::test_support::fault_proxy::{TaskFaultProxy, WireFaultRule};
use perennial_core_store::test_support::TestDatabase;

/// The longest a run takes that met a fault between its claim and its begin:
/// half the claim lease of the manifest (60 s), so a run that ends within it did
/// not wait for its lease.
const RECOVERED_WITHIN: Duration = Duration::from_secs(30);

/// The state of a waiting entry of the attempt queue and of the wake-up queue.
const WAITING: i16 = 1;

/// A worker of one isolated answering child that ran one task.
struct ServingWorker {
    database: TestDatabase,
    pool: CorePool,
    worker: RunningWorker,
    class: i16,
    _directory: TestDir,
}

impl ServingWorker {
    /// Starts the worker of the manifest `manifest_of(command)` on `database`,
    /// and waits until it ran one task.
    async fn start(
        database: TestDatabase,
        manifest_of: impl FnOnce(&ChildCommand) -> WorkerManifest,
    ) -> Self {
        let directory = TestDir::new();
        let command = child_answering_every_run(Path::new(&directory.file("child.pid")), ANSWER);
        let worker = RunningWorker::start(manifest_of(&command), definitions());
        let class = registered_class(&database).await;
        let pool = session_core_pool_for_test_url(database.url(), 2);
        let first = send_when_open(&pool, class, br#"{"n":0}"#).await;
        assert_eq!(ended_run(&pool, first).await.outcome, RunEndKind::Completed);
        Self {
            database,
            pool,
            worker,
            class,
            _directory: directory,
        }
    }

    /// Sends one task as the run `run`, and drains the owed notices of the
    /// send, so its doorbell rings at once.
    async fn send(&self, run: Uuid) {
        let mut item = TaskSendItem::new(TASK_NAME, self.class, br#"{"n":1}"#.to_vec());
        item.task_run_id = Some(run);
        assert_eq!(send_item_when_open(&self.pool, &item).await, run);
        let drained = drain_run(&self.pool, RunDeadline::EachDrain).await;
        assert!(
            matches!(drained, DrainRunEnd::Emptied { .. }),
            "the owed notices of the send are drained: {drained:?}"
        );
    }

    async fn stop(self) {
        let stopped = self.worker.stop().await;
        assert_stopped_clean(&stopped);
        assert!(
            matches!(stopped.own_stop, OwnStopWrite::Written { .. }),
            "the worker held no entry at its stop: {:?}",
            stopped.own_stop
        );
        self.pool.close();
        self.database.drop().await;
    }
}

/// The bytes of the reply of the begin that began `run`: the run, then the
/// length of its begin time (8 bytes).
fn begin_reply_of(run: Uuid) -> &'static [u8] {
    row_of(run, 8)
}

/// The bytes of the reply of the read of the input of `run`: the run, then the
/// length of its attempt number (2 bytes).
fn input_reply_of(run: Uuid) -> &'static [u8] {
    row_of(run, 2)
}

/// `run` in a row of a reply, followed by a column of `length` bytes. The claim,
/// the read of the input and the begin have each another column after the run. A
/// column name is no mark of a reply: the server sends the names of a prepared
/// statement once for each connection. Leaked: a fault rule keeps its needle.
fn row_of(run: Uuid, length: i32) -> &'static [u8] {
    let mut bytes = run.as_bytes().to_vec();
    bytes.extend_from_slice(&length.to_be_bytes());
    Box::leak(bytes.into_boxed_slice())
}

/// A begin that commits and loses its reply: the worker sends the same begin
/// again, learns that the attempt began, and the body runs on the same claim.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_whose_begin_loses_its_reply_runs_on_the_same_claim() {
    let database = TestDatabase::create_empty().await;
    let proxy = TaskFaultProxy::start_for_url(database.url()).await;
    let url = proxy.proxy_url_for(database.url());
    let scene = ServingWorker::start(database, |command| worker_manifest_on(&url, command)).await;
    let run = mint_task_id().expect("a task run id");
    proxy.arm(WireFaultRule::ResetOnNextReplyContaining(begin_reply_of(
        run,
    )));
    scene.send(run).await;

    let ended = tokio::time::timeout(RECOVERED_WITHIN, ended_run(&scene.pool, run))
        .await
        .expect("the worker sends the begin again, and the run ends");

    assert_eq!(proxy.fired().0, 1, "one begin lost its reply");
    assert_eq!(ended.outcome, RunEndKind::Completed);
    assert_eq!(
        (ended.final_attempt, ended.claims),
        (Some(1), Some(1)),
        "the first claim of the first attempt ran the body"
    );
    scene.stop().await;
    drop(proxy);
}

/// A claim whose input read loses its reply: the worker releases the claim, and
/// the attempt runs on its next claim, long before the claim lease ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_whose_input_read_loses_its_reply_does_not_wait_for_its_claim_lease() {
    let database = TestDatabase::create_empty().await;
    let proxy = TaskFaultProxy::start_for_url(database.url()).await;
    let url = proxy.proxy_url_for(database.url());
    let scene = ServingWorker::start(database, |command| worker_manifest_on(&url, command)).await;
    let run = mint_task_id().expect("a task run id");
    proxy.arm(WireFaultRule::ResetOnNextReplyContaining(input_reply_of(
        run,
    )));
    scene.send(run).await;

    let ended = tokio::time::timeout(RECOVERED_WITHIN, ended_run(&scene.pool, run))
        .await
        .expect("the worker releases the claim, and the run ends");

    assert_eq!(proxy.fired().0, 1, "one input read lost its reply");
    assert_eq!(ended.outcome, RunEndKind::Completed);
    assert_eq!(
        (ended.final_attempt, ended.claims),
        (Some(1), Some(2)),
        "the released attempt was claimed again, with no attempt used"
    );
    scene.stop().await;
    drop(proxy);
}

/// A session that locks the table of the workers against writers and row
/// locks. A claim locks the row of its worker, so each claim statement waits;
/// it takes its snapshot after the wait, so it sees every run that was sent
/// before the release.
struct LockedWorkers {
    holder: tokio_postgres::Client,
    pid: i32,
}

impl LockedWorkers {
    async fn on(database: &TestDatabase) -> Self {
        let holder = database.connect().await;
        holder
            .batch_execute("BEGIN; LOCK TABLE perennial.perennial_workers IN EXCLUSIVE MODE")
            .await
            .expect("lock the workers");
        let pid = holder
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .expect("read the pid of the holder")
            .get(0);
        Self { holder, pid }
    }

    /// Waits until a claim statement waits for the lock.
    async fn until_a_claim_waits(&self, database: &TestDatabase) {
        until("a claim waits for the locked workers", END_WAIT, || async {
            database
                .client()
                .query_one(
                    "SELECT count(*) FROM pg_stat_activity \
                     WHERE $1 = ANY(pg_blocking_pids(pid)) AND query LIKE 'WITH w AS%'",
                    &[&self.pid],
                )
                .await
                .expect("read the waiting sessions")
                .get::<_, i64>(0)
                > 0
        })
        .await;
    }

    async fn release(self) {
        self.holder
            .batch_execute("COMMIT")
            .await
            .expect("release the workers");
    }
}

/// The state of the queue entry that `sql` reads for `run`.
async fn entry_state(database: &TestDatabase, sql: &str, run: Uuid) -> i16 {
    database
        .client()
        .query_one(sql, &[&run])
        .await
        .expect("the entry stays")
        .get(0)
}

/// The stop of a worker comes while its claim waits for its reply: the worker
/// begins nothing more, releases the attempt that the claim gave it, and holds
/// no entry when it writes its stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_that_stops_between_a_claim_and_its_begin_releases_the_claimed_attempt() {
    let database = TestDatabase::create_empty().await;
    let url = database.url().to_owned();
    let scene = ServingWorker::start(database, |command| worker_manifest_on(&url, command)).await;
    let locked = LockedWorkers::on(&scene.database).await;
    let run = mint_task_id().expect("a task run id");
    scene.send(run).await;
    locked.until_a_claim_waits(&scene.database).await;

    scene.worker.request_stop();
    locked.release().await;
    let stopped = scene.worker.stop().await;

    let state = entry_state(
        &scene.database,
        "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
        run,
    )
    .await;
    assert_eq!(state, WAITING, "the claimed attempt waits for any worker");
    assert!(
        matches!(stopped.own_stop, OwnStopWrite::Written { .. }),
        "the worker held no entry at its stop: {:?}",
        stopped.own_stop
    );
    assert_stopped_clean(&stopped);
    scene.pool.close();
    scene.database.drop().await;
}

/// The wake-up form of
/// [`a_worker_that_stops_between_a_claim_and_its_begin_releases_the_claimed_attempt`]:
/// a claimed wake-up has no lease, so without a release it waits until the
/// worker is declared dead.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_that_stops_between_a_claim_and_its_begin_releases_the_claimed_wake_up() {
    let database = TestDatabase::create_empty().await;
    let pid_directory = TestDir::new();
    let command = core_test_child_command(pid_directory.path());
    let children = Children {
        isolated: 1,
        shared_async: 0,
        shared_thread: 0,
    };
    let manifest = parsed(&manifest_document_of(
        database.url(),
        &command,
        &children,
        &[],
    ));
    let workflows = vec![Workflow {
        name: LEAF_FLOW,
        form: WorkflowForm::DurableFunction,
        mode: ExecutionMode::Isolated,
        steps: Vec::new(),
    }];
    let worker = RunningWorker::start(manifest, app_definitions(&[], workflows));
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let first = start_when_open(&pool, LEAF_FLOW, class, b"{}").await;
    let served = ended_workflow_run(&pool, first).await;
    assert_eq!(served.run.state, WorkflowRunState::Completed);
    let locked = LockedWorkers::on(&database).await;
    let run = start_when_open(&pool, LEAF_FLOW, class, b"{}").await;
    locked.until_a_claim_waits(&database).await;

    worker.request_stop();
    locked.release().await;
    let stopped = worker.stop().await;

    let state = entry_state(
        &database,
        "SELECT state FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
        run,
    )
    .await;
    assert_eq!(state, WAITING, "the claimed wake-up waits for any worker");
    assert!(
        matches!(stopped.own_stop, OwnStopWrite::Written { .. }),
        "the worker held no entry at its stop: {:?}",
        stopped.own_stop
    );
    assert_eq!(stopped.wake_ups.release_applied, 1);
    assert_eq!(
        wake_up_records(&database, run).await,
        Vec::new(),
        "no wake-up of the run began"
    );
    assert_stopped_clean(&stopped);
    pool.close();
    database.drop().await;
}

/// Gives the worker of the manifest text `document` a short death span and a
/// full recovery turn every second. Returns its death span.
fn short_death_span(document: &mut serde_json::Value) -> Duration {
    let recovery = RecoveryConfig {
        beat_interval_micros: 1_000_000,
        self_stop_after_micros: 8_000_000,
        liveness_margin_micros: 1_000_000,
        check_interval_micros: 1_000_000,
        ..RecoveryConfig::default()
    };
    document["recovery"]["beat_interval_micros"] = json!(recovery.beat_interval_micros);
    document["recovery"]["self_stop_after_micros"] = json!(recovery.self_stop_after_micros);
    document["recovery"]["liveness_margin_micros"] = json!(recovery.liveness_margin_micros);
    document["recovery"]["check_interval_micros"] = json!(recovery.check_interval_micros);
    Duration::from_micros(recovery.death_span_micros())
}

/// The time that the worker needs after the death span: the wait for its next
/// full recovery turn, the end write, and the poll of the test.
const TURN_AND_WRITE_ALLOWANCE: Duration = Duration::from_secs(10);

/// Refuses each completed end of a task run with `42501`, an error that no
/// resend can clear. A failed end is written.
async fn refuse_the_completed_ends(database: &TestDatabase) {
    let sql = format!(
        "CREATE FUNCTION public.refuse_the_end() RETURNS trigger LANGUAGE plpgsql AS \
         $$ BEGIN RAISE EXCEPTION 'the end is refused' USING ERRCODE = '42501'; END $$; \
         CREATE TRIGGER refuse_completed_ends BEFORE INSERT ON perennial.perennial_task_run_ends \
         FOR EACH ROW WHEN (NEW.outcome = {}) EXECUTE FUNCTION public.refuse_the_end()",
        RunEndKind::Completed.to_db_code()
    );
    database
        .client()
        .batch_execute(&sql)
        .await
        .expect("refuse the completed ends");
}

/// The database refuses the end of a run for good, so the worker cannot end
/// the attempt that it began and forgets it. The worker lives, and no other
/// worker ends the attempt of a live worker: after the death span its own
/// recovery turn ends the attempt as lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_begun_attempt_whose_end_is_refused_for_good_ends_as_lost_while_its_worker_lives() {
    let database = TestDatabase::create_empty().await;
    let url = database.url().to_owned();
    let mut death_span = Duration::ZERO;
    let scene = ServingWorker::start(database, |command| {
        let mut document = worker_document_on(&url, command);
        death_span = short_death_span(&mut document);
        parsed(&document)
    })
    .await;
    refuse_the_completed_ends(&scene.database).await;
    let run = mint_task_id().expect("a task run id");
    scene.send(run).await;

    let bound = death_span + TURN_AND_WRITE_ALLOWANCE;
    let ended = tokio::time::timeout(bound, ended_run(&scene.pool, run))
        .await
        .expect("the worker ends the attempt that it lost sight of");

    assert_eq!(ended.outcome, RunEndKind::Failed);
    assert_eq!(
        ended.error_code.as_deref(),
        Some("ATTEMPT_LOST_WITH_WORKER")
    );
    assert_eq!(
        (ended.ended_by, ended.ended_how),
        (AttemptEndedBy::Recovery, Some(SeatEndCode::WorkerLost))
    );
    let began_at = ended.began_at.expect("the end records its begin");
    let waited = (ended.ended_at - began_at)
        .to_std()
        .expect("the end follows the begin");
    assert!(waited >= death_span, "ended {waited:?} after its begin");
    scene.stop().await;
}
