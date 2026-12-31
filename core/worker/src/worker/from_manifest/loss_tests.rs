//! Tests of a worker built from its manifest when a child dies, a worker
//! stops beating, or a wake-up is stuck: the loss code of each end, the
//! retries by policy, the fresh child of a retry, and the wake-up record of
//! a loss. Each worker runs in this test process (a task of the test
//! runtime), and its children are real processes of the core test child.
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

#[cfg(test)]
mod ending_runs;
#[cfg(test)]
mod no_isolated_child;

use std::time::Duration;

use serde_json::json;
use uuid::Uuid;

use super::exit_tests::{count_of, recorded_pids, send_tasks, until_count};
#[cfg(feature = "metrics-endpoint")]
use super::metrics_scrape::free_port;
use super::metrics_scrape::get;
use super::own_stop_served_tests::until_serving;
use super::serve_tests::{assert_stopped_clean, RunningWorker};
use super::test_child::loss_bodies::{
    ABORT_ONCE_STEP_FLOW, BLOCKING_STEP_FLOW, BLOCKING_TASK, INLINE_ABORT_ONCE_FLOW,
    INLINE_STUCK_ONCE_FLOW, INLINE_TASK, NEIGHBOUR_BLOCKING_TASK, RETRIES_A_LOSS_AT_THE_SHUTDOWN,
    STUCK_ONCE_FLOW, STUCK_ONCE_TASK, TIMEOUT_ONCE_STEP_FLOW, TIMEOUT_ONCE_TASK,
};
use super::test_child::{
    core_test_child_command, hold_the_later_boots, recorded_child_pids,
    stop_the_host_core_of_the_children, ABORT_ONCE_TASK, CRASH_ONCE_FLOW, ECHO_TASK, FLOW_OUTPUT,
    LEAF_FLOW, PAUSE_TASK,
};
use super::tests::{
    definitions, ended_run, registered_class, until, worker_manifest_on, BOOT_WAIT, END_WAIT, POLL,
    TASK_NAME,
};
use super::wake_up_seat_tests::{
    app_definitions, manifest_document_of, manifest_of, Children, TestWorker, Workflow,
};
use super::wake_up_tests::{
    assert_nothing_left, ended_workflow_run, start_when_open, wake_up_records, workflow_class,
};
use crate::worker::executor::slots::scripted::{
    isolated_child_dying_at_its_run, isolated_child_dying_at_its_run_or_never_ready, process_ended,
    runs_by_child_log,
};
use crate::worker::executor::slots::WAKE_UP_REPORT_MARGIN;
use crate::worker::recovery::owner_gone::{reap_unreaped_workers, ReapWorkersOptions};
use crate::worker::recovery::TaskEndDeadWorkerReleaser;
use perennial_core_db::db::CorePool;
use perennial_core_durable::durable::wake_up::{
    begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest,
};
use perennial_core_model::catalog::{
    ChildProcessExitKind, RunEndKind, SeatEndCode, WorkflowRunState,
};
use perennial_core_model::core::declarations::{
    ClusterSettingsDeclaration, TaskOptionsSpec, WaitTarget, WorkflowForm,
};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::claims::{
    begin_attempt_batch, claim_attempts, claim_wake_ups, BeginAttemptItem, BeginAttemptOutcome,
    ClaimAttemptsRequest, ClaimRouteInput, ClaimWakeUpsRequest, SkippedTaskNameIds,
    WakeUpClaimRouteInput, FRESH_RULE_PROBE_DEPTH,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode, SendTaskError,
};
use perennial_core_store::broker::owed_notices::{drain_run, DrainRunEnd, RunDeadline};
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::broker::registries::{
    register_worker, RegistrationRequest, WorkerIdentity, TEST_CLAIM_LEASE, TEST_DEATH_SPAN,
    TEST_SETTLE_SPAN,
};
use perennial_core_store::broker::workflow_reads::{
    read_workflow_run, WorkflowReadOutcome, WorkflowRunDetail, WorkflowRunLocation,
};
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::history::reads::detail::DecodedValue;
use perennial_core_store::test_support::fault_proxy::{TaskFaultProxy, WireFaultRule};
use perennial_core_store::test_support::partitions::{covered_task_range, covered_workflow_range};
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::test_support::TestDatabase;

/// The stored options of a shared async task that times out after one
/// second and retries a timeout once, one second later.
const RETRIES_A_TIMEOUT_ON_A_SHARED_SEAT: &str = r#"{"retry_policy":{"max_retries":1,"intervals_micros":[1000000],"backoff_strategy":"fixed","jitter_percent":0,"max_delay_micros":null,"retry_for":["TASK_TIMEOUT"]},"good_until":null,"timeout_micros":1000000,"execution":"SHARED_ASYNC","cancel_grace_micros":1000000}"#;

/// The pause of a task that outlives its one-second timeout.
const PAUSE_PAST_THE_TIMEOUT_MICROS: u64 = 5_000_000;

/// The longest that a cut of the database through the proxy lasts: well
/// under the self-stop bound of the test worker.
const CUT_LENGTH: Duration = Duration::from_millis(1_500);

/// Sends one task of `task_name` with `input` and `max_attempts`, once the
/// partitions of its class `class` are open, then drains the owed notices
/// of the send, as the notice pump of a client handle does when its write
/// ends: the doorbell of the send rings at once, not at the next claim turn
/// of the worker (its safety poll), which drains the notices that no sender
/// drained.
pub async fn send_attempts_when_open(
    pool: &CorePool,
    task_name: &str,
    class: i16,
    input: &[u8],
    max_attempts: i16,
) -> Uuid {
    let mut item = TaskSendItem::new(task_name, class, input.to_vec());
    item.max_attempts = max_attempts;
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
    let sent = tokio::time::timeout(BOOT_WAIT, async {
        loop {
            match send_task(
                pool,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &prepared,
                SendMode::Fresh,
            )
            .await
            {
                Err(SendTaskError::IdRangeNotOpen { .. }) => tokio::time::sleep(POLL).await,
                other => break other.expect("the send writes"),
            }
        }
    })
    .await
    .expect("the partitions open within the boot wait");
    let drained = drain_run(pool, RunDeadline::EachDrain).await;
    assert!(
        matches!(drained, DrainRunEnd::Emptied { .. }),
        "the owed notices of the send are drained: {drained:?}"
    );
    match sent.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    }
}

/// A shared async task that times out, with two attempts, on a worker whose
/// only child is shared: its retry is its last try on its shared route, and
/// the fresh isolated child of a last try is the rule of the `ISOLATED`
/// route only, so the retry runs on the shared child, times out again, and
/// the run ends with `TASK_TIMEOUT` at attempt 2.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_task_that_times_out_twice_ends_at_its_last_try_on_a_worker_of_shared_children() {
    let tasks = [(PAUSE_TASK, ExecutionMode::SharedAsync)];
    let mut definitions = app_definitions(&tasks, Vec::new());
    for task in &mut definitions.tasks {
        task.options =
            TaskOptionsSpec::from_encoded(RETRIES_A_TIMEOUT_ON_A_SHARED_SEAT.as_bytes().to_vec());
    }
    let children = Children {
        isolated: 0,
        shared_async: 1,
        shared_thread: 0,
    };
    let worker = TestWorker::start_with(&children, &tasks, definitions).await;
    let class = registered_class(&worker.database).await;
    let input = json!({ "micros": PAUSE_PAST_THE_TIMEOUT_MICROS }).to_string();
    let run = send_attempts_when_open(&worker.pool, PAUSE_TASK, class, input.as_bytes(), 2).await;

    let record = ended_run(&worker.pool, run).await;
    assert_eq!(record.outcome, RunEndKind::Failed);
    assert_eq!(record.error_code.as_deref(), Some("TASK_TIMEOUT"));
    assert_eq!(record.final_attempt, Some(2), "the last try ran");
    let first_try: i16 = worker
        .database
        .client()
        .query_one(
            "SELECT ended_how FROM perennial.perennial_task_run_superseded_attempts \
             WHERE task_run_id = $1 AND attempt = 1",
            &[&run],
        )
        .await
        .expect("read the first try")
        .get(0);
    assert_ne!(
        first_try,
        SeatEndCode::LostInReusedChildProcess.to_db_code(),
        "the first try timed out"
    );
    let (_stopped, _children) = worker.stop().await;
}

/// A worker whose database connections pass through the fault proxy, with
/// one isolated child of the core test child, and the leaf durable function
/// on isolated wake-ups.
struct ProxiedWorker {
    database: TestDatabase,
    proxy: TaskFaultProxy,
    pid_directory: TestDir,
    worker: RunningWorker,
}

impl ProxiedWorker {
    async fn start() -> Self {
        Self::start_with(|_document| {}).await
    }

    /// [`Self::start`] with the manifest that `change` changed.
    async fn start_with(change: impl FnOnce(&mut serde_json::Value)) -> Self {
        let database = TestDatabase::create_empty().await;
        let proxy = TaskFaultProxy::start_for_url(database.url()).await;
        let pid_directory = TestDir::new();
        let command = core_test_child_command(pid_directory.path());
        let children = Children {
            isolated: 1,
            shared_async: 0,
            shared_thread: 0,
        };
        let url = proxy.proxy_url_for(database.url());
        let mut document = manifest_document_of(&url, &command, &children, &[]);
        change(&mut document);
        let manifest = parsed(&document);
        let workflows = vec![Workflow {
            name: LEAF_FLOW,
            form: WorkflowForm::DurableFunction,
            mode: ExecutionMode::Isolated,
            steps: Vec::new(),
        }];
        let worker = RunningWorker::start(manifest, app_definitions(&[], workflows));
        Self {
            database,
            proxy,
            pid_directory,
            worker,
        }
    }

    /// The id of the one live worker, once it registered.
    async fn worker_id(&self) -> i32 {
        let client = self.database.client();
        tokio::time::timeout(BOOT_WAIT, async {
            loop {
                let row = client
                    .query_opt(
                        "SELECT worker_id FROM perennial.perennial_workers WHERE dead_at IS NULL",
                        &[],
                    )
                    .await;
                match row {
                    Ok(Some(row)) => break row.get::<_, i32>(0),
                    Ok(None) | Err(_) => tokio::time::sleep(POLL).await,
                }
            }
        })
        .await
        .expect("the worker registers within the boot wait")
    }

    /// Cuts the database off for [`CUT_LENGTH`]: a notice on the route of
    /// `run`'s entry reaches the listener connection through the cut proxy,
    /// which closes it; then connections go through again and the listener
    /// reconnects. The notice is an ordinary doorbell: an empty payload would tell
    /// the worker of a gap, as a reconnect does.
    async fn cut_the_listener(&self, run: Uuid) {
        self.proxy.cut_connections();
        let _notified = self
            .database
            .client()
            .execute(RING_THE_ROUTE_OF_A_RUN, &[&run])
            .await
            .expect("a notice through the cut proxy");
        tokio::time::sleep(CUT_LENGTH).await;
        self.proxy.restore_connections();
    }

    async fn stop(self) {
        let stopped = self.worker.stop().await;
        assert_stopped_clean(&stopped);
        let _children = assert_nothing_left(self.pid_directory.path(), &self.database).await;
        drop(self.proxy);
        self.database.drop().await;
    }
}

/// Marks the waiting wake-up entry of `run` claimed by `worker_id`, as a
/// claim that committed and whose reply the worker never read: no seat of
/// the worker holds it. The claim is dated one hour ahead, so its lease does not
/// end within a test: only a reconcile of the worker releases it.
async fn claim_with_a_lost_reply(database: &TestDatabase, run: Uuid, worker_id: i32) {
    let claimed = database
        .client()
        .execute(
            "UPDATE perennial.perennial_wake_up_queue \
             SET state = 2, worker_id = $2, claim_generation = nextval('perennial.perennial_claim_generation'), \
                 claimed_at = perennial.perennial_now() + interval '1 hour' \
             WHERE workflow_run_id = $1 AND state = 1",
            &[&run, &worker_id],
        )
        .await
        .expect("claim the entry");
    assert_eq!(claimed, 1, "the entry waited");
}

/// Rings the doorbell of the route of the waiting entry of the run `$1`.
const RING_THE_ROUTE_OF_A_RUN: &str =
    "SELECT pg_notify('perennial_route_' || route_id, workflow_run_id::text) \
     FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1";

/// Pauses (`true`) or resumes (`false`) the claims of the default queue.
pub(super) async fn pause_the_default_queue(database: &TestDatabase, paused: bool) {
    let sql = match paused {
        true => {
            "INSERT INTO perennial.perennial_queue_pauses (command_id, paused_at, queue_id) \
             SELECT gen_random_uuid(), now(), queue_id FROM perennial.perennial_queues WHERE name = 'default'"
        }
        false => "DELETE FROM perennial.perennial_queue_pauses",
    };
    let changed = database
        .client()
        .execute(sql, &[])
        .await
        .expect("pause or resume");
    assert_eq!(changed, 1, "one queue paused or resumed");
}

/// A wake-up entry that the worker claimed and that no seat of the worker
/// holds (a claim whose reply the worker never read) is released when the
/// listener reconnects: the worker reconciles its claimed wake-ups after
/// the gap of the reconnect, the release writes no wake-up record (no
/// wake-up began), and the next claim runs the wake-up, which ends the run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claimed_wake_up_that_no_seat_holds_is_released_when_the_listener_reconnects() {
    let worker = ProxiedWorker::start().await;
    let worker_id = worker.worker_id().await;
    let class = workflow_class(&worker.database).await;
    let pool = session_core_pool_for_test_url(worker.database.url(), 2);
    let warm = start_when_open(&pool, LEAF_FLOW, class, b"{}").await;
    let served = ended_workflow_run(&pool, warm).await;
    assert_eq!(
        served.run.state,
        WorkflowRunState::Completed,
        "the worker serves"
    );
    pause_the_default_queue(&worker.database, true).await;
    let run = start_when_open(&pool, LEAF_FLOW, class, b"{}").await;
    claim_with_a_lost_reply(&worker.database, run, worker_id).await;
    pause_the_default_queue(&worker.database, false).await;

    worker.cut_the_listener(run).await;
    let detail = tokio::time::timeout(END_WAIT, ended_workflow_run(&pool, run))
        .await
        .expect("the run ends after the reconnect");
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    let records = wake_up_records(&worker.database, run).await;
    assert_eq!(
        records.iter().map(|(code, _)| *code).collect::<Vec<_>>(),
        vec![SeatEndCode::WorkflowRunEnded],
        "one wake-up ran; the release wrote no record"
    );
    until("the entry is gone", END_WAIT, || async {
        worker
            .database
            .client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
                &[&run],
            )
            .await
            .expect("count the entry")
            .get::<_, i64>(0)
            == 0
    })
    .await;
    pool.close();
    worker.stop().await;
}

/// Begins the wake-up of `run` that `worker_id` claimed, as a process does whose
/// registration a failover then lost: the number belongs to the serving worker now.
async fn begin_as_another_process(
    database: &TestDatabase,
    pool: &CorePool,
    (run, class): (Uuid, i16),
    worker_id: i32,
) {
    let claim_generation = database
        .client()
        .query_one(
            "UPDATE perennial.perennial_wake_up_queue SET claimed_at = perennial.perennial_now() \
             WHERE workflow_run_id = $1 RETURNING claim_generation",
            &[&run],
        )
        .await
        .expect("the claimed entry")
        .get(0);
    let request = BeginWakeUpRequest {
        workflow_run_id: run,
        retention_class_id: class,
        worker_id,
        claim_generation,
        served_version_ids: None,
        crash_limit: None,
    };
    let begun = begin_wake_up(pool, StatementLog::Off, &request)
        .await
        .expect("begin the wake-up");
    assert!(matches!(begun, BeginWakeUpOutcome::Begun(_)), "{begun:?}");
}

/// A worker serves under a number that a lost registration had before. The database shows
/// two wake-ups of that number that this worker never held: one claimed and one begun. No
/// connection breaks and no claim fails. The regular look releases both, and both runs end
/// while the worker lives: its beats would keep the claims alive for ever.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_regular_look_releases_the_wake_ups_that_another_process_left_under_the_number() {
    const LOOK_EVERY: Duration = Duration::from_secs(10);
    let worker = ProxiedWorker::start_with(|document| {
        document["recovery"]["claim_lease_micros"] = json!(3_000_000);
        document["recovery"]["beat_interval_micros"] = json!(1_000_000);
        document["recovery"]["self_stop_after_micros"] = json!(3_000_000);
        document["recovery"]["liveness_margin_micros"] = json!(1_000_000);
    })
    .await;
    let worker_id = worker.worker_id().await;
    let class = workflow_class(&worker.database).await;
    let pool = session_core_pool_for_test_url(worker.database.url(), 2);
    let warm = start_when_open(&pool, LEAF_FLOW, class, b"{}").await;
    let _served = ended_workflow_run(&pool, warm).await;
    pause_the_default_queue(&worker.database, true).await;
    let claimed = start_when_open(&pool, LEAF_FLOW, class, b"{}").await;
    let begun = start_when_open(&pool, LEAF_FLOW, class, b"{}").await;
    for run in [claimed, begun] {
        claim_with_a_lost_reply(&worker.database, run, worker_id).await;
    }
    begin_as_another_process(&worker.database, &pool, (begun, class), worker_id).await;
    pause_the_default_queue(&worker.database, false).await;

    let within = LOOK_EVERY * 2 + END_WAIT;
    let ended_with = [
        (claimed, vec![SeatEndCode::WorkflowRunEnded]),
        (
            begun,
            vec![SeatEndCode::NotHeldByWorker, SeatEndCode::WorkflowRunEnded],
        ),
    ];
    for (run, seat_ends) in ended_with {
        let detail = tokio::time::timeout(within, ended_workflow_run(&pool, run))
            .await
            .expect("the run ends while the worker lives");
        assert_eq!(detail.run.state, WorkflowRunState::Completed);
        let records = wake_up_records(&worker.database, run).await;
        let ends: Vec<SeatEndCode> = records.iter().map(|(code, _)| *code).collect();
        assert_eq!(ends, seat_ends);
    }
    pool.close();
    worker.stop().await;
}

/// The bytes of the row that the read of the replaced wake-ups gives for `run`,
/// which has begun no wake-up: a row of four columns, which are the run, and no
/// value for its last begun wake-up, for the wake-ups of its records and for
/// their seat ends.
///
/// Only this reply has them. The claim of the wake-up gives the run in a row of
/// more columns, and a due time follows the run and its limit key. A column name
/// is no mark of a reply: the server sends the names of a prepared statement
/// once for each connection. Leaked: a fault rule keeps its needle.
fn first_wake_up_row_of(run: Uuid) -> &'static [u8] {
    const COLUMNS: i16 = 4;
    /// The length that the server sends for a column with no value.
    const NO_VALUE: i32 = -1;
    let id = run.as_bytes();
    let id_length = i32::try_from(id.len()).expect("the length of an id fits i32");
    // The needle starts at the low byte of the column count. The high byte is zero, and each
    // notice of the server ends with a zero byte: the proxy would keep the end of a notice back
    // as a possible start of the needle, and the worker would read no doorbell.
    let mut bytes = COLUMNS.to_be_bytes()[1..].to_vec();
    bytes.extend_from_slice(&id_length.to_be_bytes());
    bytes.extend_from_slice(id);
    for _column in 1..COLUMNS {
        bytes.extend_from_slice(&NO_VALUE.to_be_bytes());
    }
    Box::leak(bytes.into_boxed_slice())
}

/// A wake-up claim whose replaced-wake-up probe loses its reply after the
/// claim committed is not stranded: the worker releases or reconciles the
/// claimed entry on the same healthy connection path, and a later claim
/// pass runs the wake-up to completion without a listener reconnect or a
/// reaper pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transient_probe_failure_after_a_wake_up_claim_does_not_strand_the_wake_up() {
    let worker = ProxiedWorker::start().await;
    let class = workflow_class(&worker.database).await;
    let pool = session_core_pool_for_test_url(worker.database.url(), 2);
    let warm = start_when_open(&pool, LEAF_FLOW, class, b"{}").await;
    let served = ended_workflow_run(&pool, warm).await;
    assert_eq!(
        served.run.state,
        WorkflowRunState::Completed,
        "the worker serves"
    );
    pause_the_default_queue(&worker.database, true).await;
    let run = start_when_open(&pool, LEAF_FLOW, class, b"{}").await;
    worker.proxy.arm(WireFaultRule::ResetOnNextReplyContaining(
        first_wake_up_row_of(run),
    ));
    pause_the_default_queue(&worker.database, false).await;
    // The resume of this fixture rings nothing, and the doorbell of the start can have come
    // while the queue was paused.
    let rang = worker
        .database
        .client()
        .execute(RING_THE_ROUTE_OF_A_RUN, &[&run])
        .await
        .expect("ring the route of the run");
    assert_eq!(rang, 1, "the run waits in one entry");

    let detail = tokio::time::timeout(Duration::from_secs(10), ended_workflow_run(&pool, run))
        .await
        .expect("a transient probe failure after a wake-up claim does not strand the run");
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert_eq!(worker.proxy.fired().0, 1, "one probe lost its reply");
    pool.close();
    worker.stop().await;
}

/// A keep-for-fresh-confirmation whose COMMIT reply is lost is not
/// stranded: its resend answers `LOST_CLAIM` under the new generation, and
/// the worker reconciles the entry back to its `ISOLATED` route on the same
/// healthy worker without a listener reconnect or a reaper pass. The worker has
/// no isolated child, so it starts one on demand for the run that waits there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_keep_commit_reply_does_not_strand_the_wake_up() {
    let database = TestDatabase::create_empty().await;
    let proxy = TaskFaultProxy::start_for_url(database.url()).await;
    let pid_directory = TestDir::new();
    let command = core_test_child_command(pid_directory.path());
    let children = Children {
        isolated: 0,
        shared_async: 1,
        shared_thread: 0,
    };
    let url = proxy.proxy_url_for(database.url());
    let manifest = parsed(&manifest_document_of(&url, &command, &children, &[]));
    let worker = RunningWorker::start(manifest, app_definitions(&[], confirmation_workflows()));
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    use_a_child_once(&pool, class).await;
    proxy.arm(WireFaultRule::ResetOnNextCommitReply);
    let flags = TestDir::new();
    let flag = flags.file("crash-once");
    std::fs::write(&flag, b"").expect("write the crash flag");
    let input = json!({ "crash_flag": flag }).to_string();
    let run = start_when_open(&pool, CRASH_ONCE_FLOW, class, input.as_bytes()).await;
    let detail = ended_workflow_run(&pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    let (_entry, records) = entry_and_records(&database, run).await;
    assert_eq!(
        records,
        [
            SeatEndCode::LostInReusedChildProcess,
            SeatEndCode::WorkflowRunEnded
        ]
    );
    let (fired, _, _) = proxy.fired();
    assert_eq!(fired, 1, "the keep commit reply was lost");
    pool.close();
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    let _children = assert_nothing_left(pid_directory.path(), &database).await;
    drop(proxy);
    database.drop().await;
}

/// The stored options of a blocking task on a shared thread seat whose
/// timeout is one second.
const BLOCKING_TIMEOUT_OF_ONE_SECOND: &str = r#"{"timeout_micros": 1000000}"#;

/// The pause of a blocking task that outlives every bound of its test: only
/// a kill of its child ends it.
const BLOCKING_PAST_EVERY_BOUND_MICROS: u64 = 60_000_000;

/// The pause of an async task that holds its seat past every bound of its
/// test: only a kill of its child ends it.
const HOLD_PAST_EVERY_BOUND_MICROS: u64 = 25_000_000;

/// Waits until the attempt of `run` began on a child.
pub(super) async fn until_begun(database: &TestDatabase, run: Uuid) {
    until("the attempt begins", END_WAIT, || async {
        database
            .client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 AND state = 3",
                &[&run],
            )
            .await
            .expect("read the attempt")
            .get::<_, i64>(0)
            == 1
    })
    .await;
}

/// Waits until a killed child has been replaced (at least two distinct child
/// PIDs recorded in `worker.pid_directory`) before stopping the worker, so
/// `worker.stop()` does not race ahead of replacement child boot under load.
async fn until_child_replaced(worker: &TestWorker) {
    let path = worker.pid_directory.path();
    until("the killed child is replaced", BOOT_WAIT, || async {
        recorded_child_pids(path).len() >= 2
    })
    .await;
}

/// A child that reports a failure of its own worker code for a run is a seat
/// defect: the host core of a shared async child stopped, so the child cannot run
/// the next task that it takes, while a paused async task holds its other seat.
/// The one settle of the exit of the child ends both occupants with seat end 25,
/// `ATTEMPT_LOST_SEAT_DEFECT` and the facts of that exit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_failure_that_a_child_reports_ends_every_occupant_with_the_seat_defect() {
    let tasks = [(PAUSE_TASK, ExecutionMode::SharedAsync)];
    let children = Children {
        isolated: 0,
        shared_async: 1,
        shared_thread: 0,
    };
    let worker = TestWorker::start(&children, &tasks, Vec::new()).await;
    let class = registered_class(&worker.database).await;
    let input = json!({ "micros": HOLD_PAST_EVERY_BOUND_MICROS }).to_string();
    let holder = send_attempts_when_open(&worker.pool, PAUSE_TASK, class, input.as_bytes(), 1);
    let holder = holder.await;
    until_begun(&worker.database, holder).await;
    stop_the_host_core_of_the_children(worker.pid_directory.path());
    let refused = send_attempts_when_open(&worker.pool, PAUSE_TASK, class, b"{}", 1).await;

    for run in [refused, holder] {
        let record = ended_run(&worker.pool, run).await;
        assert_eq!(record.outcome, RunEndKind::Failed, "{run}");
        assert_eq!(record.ended_how, Some(SeatEndCode::SeatDefect), "{run}");
        assert_eq!(
            record.error_code.as_deref(),
            Some("ATTEMPT_LOST_SEAT_DEFECT"),
            "{run}"
        );
        assert!(record.exit_kind.is_some(), "the exit of the child: {run}");
    }
    until_child_replaced(&worker).await;
    let (_stopped, children) = worker.stop().await;
    assert!(children >= 2, "the child was replaced");
}

/// The pause of the async task beside a run whose body does not fit its seat:
/// it ends after that run.
const HOLD_BESIDE_AN_UNFIT_BODY_MICROS: u64 = 2_000_000;

/// A run whose body does not fit the seat that it reached fails alone. The
/// worker declares a task `SHARED_ASYNC` whose body in the child is blocking, as
/// after a deploy that replaced the code under a running worker: the child loads
/// the new code. The run ends `WORKER_RESOLUTION_ERROR`, and the paused async
/// task beside it completes on the same child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_whose_body_does_not_fit_its_seat_fails_alone_and_its_neighbour_completes() {
    let tasks = [
        (PAUSE_TASK, ExecutionMode::SharedAsync),
        (BLOCKING_TASK, ExecutionMode::SharedAsync),
    ];
    let children = Children {
        isolated: 0,
        shared_async: 1,
        shared_thread: 0,
    };
    let worker = TestWorker::start(&children, &tasks, Vec::new()).await;
    let class = registered_class(&worker.database).await;
    let input = json!({ "micros": HOLD_BESIDE_AN_UNFIT_BODY_MICROS }).to_string();
    let holder = send_attempts_when_open(&worker.pool, PAUSE_TASK, class, input.as_bytes(), 1);
    let holder = holder.await;
    until_begun(&worker.database, holder).await;
    let unfit = send_attempts_when_open(&worker.pool, BLOCKING_TASK, class, b"{}", 1).await;

    let unfit_end = ended_run(&worker.pool, unfit).await;
    let holder_end = ended_run(&worker.pool, holder).await;

    assert_eq!(
        (unfit_end.outcome, unfit_end.error_code.as_deref()),
        (RunEndKind::Failed, Some("WORKER_RESOLUTION_ERROR"))
    );
    assert_eq!(unfit_end.exit_kind, None, "no child ended");
    assert_eq!(
        (holder_end.outcome, holder_end.error_code.as_deref()),
        (RunEndKind::Completed, None)
    );
    let (_stopped, children) = worker.stop().await;
    assert_eq!(children, 1, "one child ran both runs");
}

/// A task and a durable function run on a shared thread child of a worker
/// that has no other child: the wake-ups of the run and its blocking step
/// take the seats of the thread child, and the run completes with its
/// output.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_and_a_durable_wake_up_run_on_a_shared_thread_child() {
    let tasks = [(BLOCKING_TASK, ExecutionMode::SharedThread)];
    let workflows = vec![Workflow {
        name: BLOCKING_STEP_FLOW,
        form: WorkflowForm::DurableFunction,
        mode: ExecutionMode::SharedThread,
        steps: vec![WaitTarget::Task(BLOCKING_TASK.to_owned())],
    }];
    let children = Children {
        isolated: 0,
        shared_async: 0,
        shared_thread: 1,
    };
    let worker = TestWorker::start(&children, &tasks, workflows).await;
    let run = start_when_open(&worker.pool, BLOCKING_STEP_FLOW, worker.class, b"{}").await;
    let detail = ended_workflow_run(&worker.pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert_eq!(
        detail.result_or_error,
        Some(DecodedValue::Decoded(FLOW_OUTPUT.to_vec()))
    );
    let records = wake_up_records(&worker.database, run).await;
    assert!(
        records.iter().all(|(code, exit)| matches!(
            code,
            SeatEndCode::Suspended | SeatEndCode::WorkflowRunEnded
        ) && exit.is_none()),
        "every wake-up ended on its seat: {records:?}"
    );
    let (_stopped, children) = worker.stop().await;
    assert_eq!(
        children, 1,
        "one thread child ran the task and the wake-ups"
    );
}

/// A blocking body on a thread seat that runs past its timeout cannot be
/// stopped from outside: its child drains, and with only the stuck body
/// left in it the worker kills the child. The run ends `TASK_STUCK` with
/// seat end 14 and the exit facts of the kill, long before its body would
/// have returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blocking_body_past_its_timeout_ends_only_at_the_kill_of_its_draining_child() {
    let tasks = [(BLOCKING_TASK, ExecutionMode::SharedThread)];
    let mut definitions = app_definitions(&tasks, Vec::new());
    for task in &mut definitions.tasks {
        task.options =
            TaskOptionsSpec::from_encoded(BLOCKING_TIMEOUT_OF_ONE_SECOND.as_bytes().to_vec());
    }
    let children = Children {
        isolated: 0,
        shared_async: 0,
        shared_thread: 1,
    };
    let worker = TestWorker::start_with(&children, &tasks, definitions).await;
    let class = registered_class(&worker.database).await;
    let input = json!({ "micros": BLOCKING_PAST_EVERY_BOUND_MICROS }).to_string();
    let run = send_attempts_when_open(&worker.pool, BLOCKING_TASK, class, input.as_bytes(), 1);
    let run = run.await;

    let record = ended_run(&worker.pool, run).await;
    assert_eq!(record.outcome, RunEndKind::Failed);
    assert_eq!(record.error_code.as_deref(), Some("TASK_STUCK"));
    assert_eq!(record.ended_how, Some(SeatEndCode::StuckChildKilled));
    assert_eq!(
        (record.exit_kind, record.exit_value),
        (Some(ChildProcessExitKind::OsSignal), Some(9))
    );
    let began = record.began_at.expect("the attempt began");
    let held = (record.ended_at - began)
        .to_std()
        .expect("ended after it began");
    assert!(
        held < Duration::from_micros(BLOCKING_PAST_EVERY_BOUND_MICROS / 2),
        "the kill ended the body, not its return: {held:?}"
    );
    until_child_replaced(&worker).await;
    let (_stopped, children) = worker.stop().await;
    assert!(children >= 2, "the killed child was replaced");
}

/// The durable functions of the confirmation test, on shared async
/// wake-ups: the leaf (to use a child once) and the crash-once function.
fn confirmation_workflows() -> Vec<Workflow> {
    [LEAF_FLOW, CRASH_ONCE_FLOW]
        .into_iter()
        .map(|name| Workflow {
            name,
            form: WorkflowForm::DurableFunction,
            mode: ExecutionMode::SharedAsync,
            steps: Vec::new(),
        })
        .collect()
}

/// Starts a worker of the core test child on `database` with `children`
/// and the confirmation workflows; its children record their pids in
/// `pid_directory`.
fn confirmation_worker(
    database: &TestDatabase,
    pid_directory: &TestDir,
    children: &Children,
) -> RunningWorker {
    let command = core_test_child_command(pid_directory.path());
    let manifest = manifest_of(database, &command, children, &[]);
    RunningWorker::start(manifest, app_definitions(&[], confirmation_workflows()))
}

/// [`confirmation_worker`] with a metrics endpoint on `port`.
fn confirmation_worker_with_metrics(
    database: &TestDatabase,
    pid_directory: &TestDir,
    children: &Children,
    port: u16,
) -> RunningWorker {
    let command = core_test_child_command(pid_directory.path());
    let mut document = manifest_document_of(database.url(), &command, children, &[]);
    document["metrics_endpoint"] =
        json!({"kind": "LISTEN_ADDRESS", "host": "127.0.0.1", "port": port});
    RunningWorker::start(
        parsed(&document),
        app_definitions(&[], confirmation_workflows()),
    )
}

/// The count of wake-ups that ended their run, as the worker on `port`
/// serves it.
async fn ended_run_wake_ups(port: u16) -> u64 {
    let (_head, text) = get(port, "/metrics").await;
    let metric = "perennial_workflow_wake_ups_total{";
    let seat_end = "seat_end=\"WORKFLOW_RUN_ENDED\"} ";
    text.lines()
        .filter(|line| line.starts_with(metric))
        .filter_map(|line| line.split_once(seat_end))
        .map(|(_, count)| count.trim().parse::<u64>().expect("a counter value"))
        .sum()
}

/// Waits until the worker on `port` counts `expected` wake-ups that ended
/// their run.
async fn until_ended_run_wake_ups(port: u16, expected: u64) {
    until("the wake-up ends in the metrics", END_WAIT, || async {
        ended_run_wake_ups(port).await == expected
    })
    .await;
}

/// Runs one leaf run to its end: the child that runs it is used once.
async fn use_a_child_once(pool: &CorePool, class: i16) {
    let run = start_when_open(pool, LEAF_FLOW, class, b"{}").await;
    let detail = ended_workflow_run(pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
}

/// The state and the route mode of the wake-up entry of `run`, and the
/// seat ends of its wake-up records.
async fn entry_and_records(
    database: &TestDatabase,
    run: Uuid,
) -> (Option<(i16, i16)>, Vec<SeatEndCode>) {
    let entry = database
        .client()
        .query_opt(
            "SELECT q.state, r.execution_mode FROM perennial.perennial_wake_up_queue q \
             JOIN perennial.perennial_claim_routes r ON r.route_id = q.route_id \
             WHERE q.workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the entry")
        .map(|row| (row.get(0), row.get(1)));
    let records = wake_up_records(database, run)
        .await
        .into_iter()
        .map(|(code, _)| code)
        .collect();
    (entry, records)
}

/// A wake-up lost in a reused child (seat end 16) on a worker whose only child is
/// shared async: the worker starts one isolated child on demand, and the
/// confirmation runs there, alone in a fresh child process. The run ends on the
/// worker on which it lost its child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wake_up_lost_in_a_reused_child_runs_in_a_fresh_child_that_its_worker_starts_on_demand() {
    let database = TestDatabase::create_empty().await;
    let pids = TestDir::new();
    let shared_only = Children {
        isolated: 0,
        shared_async: 1,
        shared_thread: 0,
    };
    let worker = confirmation_worker(&database, &pids, &shared_only);
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    use_a_child_once(&pool, class).await;
    let flags = TestDir::new();
    let flag = flags.file("crash-once");
    std::fs::write(&flag, b"").expect("write the crash flag");
    let input = json!({ "crash_flag": flag }).to_string();

    let run = start_when_open(&pool, CRASH_ONCE_FLOW, class, input.as_bytes()).await;

    let detail = ended_workflow_run(&pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    let (_entry, records) = entry_and_records(&database, run).await;
    assert_eq!(
        records,
        [
            SeatEndCode::LostInReusedChildProcess,
            SeatEndCode::WorkflowRunEnded
        ]
    );
    pool.close();
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    let children = assert_nothing_left(pids.path(), &database).await;
    assert_eq!(
        children, 3,
        "the shared child, its replacement and the isolated child on demand"
    );
    database.drop().await;
}

/// The second half of the confirmation test: a later worker with one
/// isolated child uses that child once, then claims the run lost in a
/// reused child and runs its confirmation on a new child, after which the
/// records of the run are `records_before` and the end of the run. Closes
/// `pool` before the stop of the worker.
async fn run_the_confirmation_on_a_later_worker(
    database: &TestDatabase,
    pool: &CorePool,
    class: i16,
    run: Uuid,
    records_before: &[SeatEndCode],
) {
    run_the_confirmation_counted(database, pool, class, run, records_before, None).await;
}

/// [`run_the_confirmation_on_a_later_worker`] on a worker that serves its
/// metrics at `metrics_port` when it is given: the leaf run that uses the
/// child counts one wake-up that ended its run, and the confirmation counts
/// one more.
async fn run_the_confirmation_counted(
    database: &TestDatabase,
    pool: &CorePool,
    class: i16,
    run: Uuid,
    records_before: &[SeatEndCode],
    metrics_port: Option<u16>,
) {
    let client = database.client();
    let held = client
        .execute(
            "UPDATE perennial.perennial_wake_up_queue SET due_at = perennial.perennial_now() + interval '1 hour' \
             WHERE workflow_run_id = $1 AND state = 1",
            &[&run],
        )
        .await
        .expect("hold the run back");
    assert_eq!(held, 1);
    let later_pids = TestDir::new();
    let isolated_only = Children {
        isolated: 1,
        shared_async: 0,
        shared_thread: 0,
    };
    let later = match metrics_port {
        None => confirmation_worker(database, &later_pids, &isolated_only),
        Some(port) => confirmation_worker_with_metrics(database, &later_pids, &isolated_only, port),
    };
    use_a_child_once(pool, class).await;
    assert_eq!(recorded_child_pids(later_pids.path()).len(), 1);
    if let Some(port) = metrics_port {
        until_ended_run_wake_ups(port, 1).await;
    }
    let due = client
        .execute(
            "UPDATE perennial.perennial_wake_up_queue SET due_at = perennial.perennial_now() \
             WHERE workflow_run_id = $1 AND state = 1",
            &[&run],
        )
        .await
        .expect("make the run due");
    assert_eq!(due, 1);
    let detail = ended_workflow_run(pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    if let Some(port) = metrics_port {
        until_ended_run_wake_ups(port, 2).await;
    }
    let (_entry, records) = entry_and_records(database, run).await;
    let mut expected = records_before.to_vec();
    expected.push(SeatEndCode::WorkflowRunEnded);
    assert_eq!(records, expected);
    pool.close();
    let stopped = later.stop().await;
    assert_stopped_clean(&stopped);
    let children = assert_nothing_left(later_pids.path(), database).await;
    assert_eq!(children, 2, "the confirmation ran on a new, fresh child");
}

/// The pause of the holder of one seat of the busy shared child in the
/// doorbell test: past the claim safety poll, so a claim at that poll
/// would come while it still runs.
const HOLDER_PAST_THE_SAFETY_POLL_MICROS: u64 = 8_000_000;

/// The longest claim latency of a send to a busy shared child with a free
/// seat, on the database clock: well under the claim safety poll of 5 s.
const DOORBELL_CLAIM_BOUND: Duration = Duration::from_millis(1_500);

/// The database clock now.
async fn database_now(database: &TestDatabase) -> chrono::DateTime<chrono::Utc> {
    database
        .client()
        .query_one("SELECT perennial.perennial_now()", &[])
        .await
        .expect("read the database clock")
        .get(0)
}

/// A second task on a busy shared async child (one of its two seats held by
/// a paused task) is claimed at the doorbell of its send, well under the
/// claim safety poll, timed on the database clock from before the send to
/// the claim that its end records.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_task_on_a_busy_shared_child_is_claimed_at_its_doorbell_well_under_the_safety_poll(
) {
    let tasks = [
        (PAUSE_TASK, ExecutionMode::SharedAsync),
        (ECHO_TASK, ExecutionMode::SharedAsync),
    ];
    let children = Children {
        isolated: 0,
        shared_async: 1,
        shared_thread: 0,
    };
    let worker = TestWorker::start(&children, &tasks, Vec::new()).await;
    let class = registered_class(&worker.database).await;
    let input = json!({ "micros": HOLDER_PAST_THE_SAFETY_POLL_MICROS }).to_string();
    let holder = send_attempts_when_open(&worker.pool, PAUSE_TASK, class, input.as_bytes(), 1);
    let holder = holder.await;
    until_begun(&worker.database, holder).await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let before_send = database_now(&worker.database).await;
    let second = send_attempts_when_open(&worker.pool, ECHO_TASK, class, b"{}", 1).await;
    let record = ended_run(&worker.pool, second).await;

    assert_eq!(record.outcome, RunEndKind::Completed);
    let claimed = record.claimed_at.expect("the attempt was claimed");
    let latency = (claimed - before_send).to_std().unwrap_or(Duration::ZERO);
    assert!(
        latency < DOORBELL_CLAIM_BOUND,
        "the claim followed the doorbell: {latency:?} from the send to the claim"
    );
    let held = ended_run(&worker.pool, holder).await;
    assert_eq!(held.outcome, RunEndKind::Completed);
    let (_stopped, _children) = worker.stop().await;
}

/// The stored options of an isolated task whose retry policy retries the
/// loss in a reused child twice, 600 s apart: no retry comes due while the
/// test waits, so the test moves the due time of the retry itself.
const RETRIES_A_REUSED_CHILD_LOSS: &str = r#"{"retry_policy":{"max_retries":2,"intervals_micros":[600000000,600000000],"backoff_strategy":"fixed","jitter_percent":0,"max_delay_micros":null,"retry_for":["ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED"]},"good_until":null,"timeout_micros":null,"execution":"ISOLATED","cancel_grace_micros":null}"#;

/// The boot wait of a child that is not ready while the confirmation test
/// watches it: past every wait of the test.
const NOT_READY_FOR: Duration = Duration::from_secs(120);

/// The time that the test watches a claimed confirmation whose fresh child
/// is not ready.
const WATCH_THE_UNREADY_CHILD: Duration = Duration::from_secs(3);

/// The state, the attempt and whether it began, of the entry of `run`.
async fn entry_of(database: &TestDatabase, run: Uuid) -> Option<(i16, i16, bool)> {
    database
        .client()
        .query_opt(
            "SELECT state, attempt, begun_at IS NOT NULL FROM perennial.perennial_attempt_queue \
             WHERE task_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the entry")
        .map(|row| (row.get(0), row.get(1), row.get(2)))
}

/// The definitions of the scripted task whose retry policy retries the
/// loss in a reused child.
fn definitions_retrying_a_reused_child_loss(
) -> perennial_core_model::core::declarations::AppDefinitions {
    let mut definitions = definitions();
    for task in &mut definitions.tasks {
        assert_eq!(task.name, TASK_NAME);
        task.options =
            TaskOptionsSpec::from_encoded(RETRIES_A_REUSED_CHILD_LOSS.as_bytes().to_vec());
    }
    definitions
}

/// A run lost in a reused isolated child (seat end 16) retries alone in a
/// fresh child. Its worker claims the retry while its one child already ran
/// another task, so the slot retires that child and boots a fresh one, which
/// is not ready: the confirmation is never begun (its entry stays claimed,
/// with no begin), and at the stop of the worker it is released with no
/// attempt row, so the code-16 row stays its rule. A later worker begins it
/// on its fresh child, and the run completes at attempt 2 with no second
/// loss. Both workers run in this test process, one after the other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_code_16_retry_whose_fresh_child_is_not_ready_is_never_begun_and_runs_later_in_a_fresh_child(
) {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let tickets = TestDir::new();
    let first_pids = dir.file("first.pids");
    let command = isolated_child_dying_at_its_run_or_never_ready(
        std::path::Path::new(&first_pids),
        2,
        &tickets,
        3,
        NOT_READY_FOR,
    );
    let first = RunningWorker::start(
        worker_manifest_on(database.url(), &command),
        definitions_retrying_a_reused_child_loss(),
    );
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let lost =
        lose_a_run_in_a_reused_child_then_reuse_the_next_child(&database, &pool, class, 3).await;
    let due = database
        .client()
        .execute(
            "UPDATE perennial.perennial_attempt_queue SET due_at = perennial.perennial_now() \
             WHERE task_run_id = $1 AND state = 1",
            &[&lost],
        )
        .await
        .expect("make the retry due");
    assert_eq!(due, 1);
    until("the worker claims the retry", END_WAIT, || async {
        entry_of(&database, lost).await == Some((2, 2, false))
    })
    .await;
    tokio::time::sleep(WATCH_THE_UNREADY_CHILD).await;
    assert_eq!(
        entry_of(&database, lost).await,
        Some((2, 2, false)),
        "the confirmation waits for its fresh child, not begun"
    );
    let _first_stopped = first.stop().await;
    assert_eq!(
        entry_of(&database, lost).await,
        Some((1, 2, false)),
        "the unreached confirmation was released with no begin"
    );
    run_the_retry_on_a_later_worker(&database, &pool, lost).await;
    pool.close();
    for pid in recorded_pids(std::path::Path::new(&first_pids)) {
        assert!(process_ended(pid), "the child {pid} ended");
    }
    database.drop().await;
}

/// On the first worker: a warm task uses its first child once, a run of
/// `max_attempts` attempts is lost at the second run of that child (seat
/// end 16) and waits for its retry, and one more task runs on the next
/// child, which is then a reused child. Returns the lost run.
async fn lose_a_run_in_a_reused_child_then_reuse_the_next_child(
    database: &TestDatabase,
    pool: &CorePool,
    class: i16,
    max_attempts: i16,
) -> Uuid {
    let warm = send_tasks(pool, class, 1, 1).await;
    assert_eq!(
        ended_run(pool, warm[0]).await.outcome,
        RunEndKind::Completed
    );
    let lost = send_tasks(pool, class, 1, max_attempts).await;
    until_count(
        database,
        "the run lost in a reused child waits for its retry",
        "SELECT count(*) FROM perennial.perennial_task_run_superseded_attempts s \
         JOIN perennial.perennial_attempt_queue q ON q.task_run_id = s.task_run_id \
         WHERE s.task_run_id = ANY($1) AND s.attempt = 1 AND s.ended_how = 16 \
           AND q.attempt = 2 AND q.state = 1",
        &lost,
        1,
    )
    .await;
    let reuse = send_tasks(pool, class, 1, 1).await;
    assert_eq!(
        ended_run(pool, reuse[0]).await.outcome,
        RunEndKind::Completed
    );
    lost[0]
}

/// A later worker, whose children answer, claims the released retry and
/// runs it on its fresh child: the run completes at attempt 2, with no
/// second superseded row, and the retry was the first run of its child.
async fn run_the_retry_on_a_later_worker(database: &TestDatabase, pool: &CorePool, lost: Uuid) {
    let dir = TestDir::new();
    let later_pids = dir.file("later.pids");
    let command = isolated_child_dying_at_its_run(std::path::Path::new(&later_pids), 2);
    let later = RunningWorker::start(
        worker_manifest_on(database.url(), &command),
        definitions_retrying_a_reused_child_loss(),
    );
    let retried = ended_run(pool, lost).await;
    assert_eq!(retried.outcome, RunEndKind::Completed);
    assert_eq!(retried.final_attempt, Some(2), "the retry ran once");
    let lost_again = count_of(
        database,
        "SELECT count(*) FROM perennial.perennial_task_run_superseded_attempts \
         WHERE task_run_id = ANY($1) AND attempt = 2",
        &[lost],
    )
    .await;
    assert_eq!(lost_again, 0);
    let runs = std::fs::read_to_string(runs_by_child_log(std::path::Path::new(&later_pids)))
        .expect("the later child logged its run");
    let first_run = runs.lines().next().expect("one run");
    assert!(first_run.ends_with(&lost.to_string()), "{runs}");
    let _later_stopped = later.stop().await;
    for pid in recorded_pids(std::path::Path::new(&later_pids)) {
        assert!(process_ended(pid), "the child {pid} ended");
    }
}

/// The stored options of an isolated task that times out after one second
/// and retries a timeout once, one second later.
const RETRIES_A_TIMEOUT_ON_AN_ISOLATED_CHILD: &str = r#"{"timeout_micros":1000000,"retry_policy":{"max_retries":1,"intervals_micros":[1000000],"backoff_strategy":"fixed","jitter_percent":0,"max_delay_micros":null,"retry_for":["TASK_TIMEOUT"]}}"#;

/// The stored options of an isolated task that retries a crash of its fresh
/// child once, one second later.
const RETRIES_A_CRASH_OF_ITS_CHILD: &str = r#"{"retry_policy":{"max_retries":1,"intervals_micros":[1000000],"backoff_strategy":"fixed","jitter_percent":0,"max_delay_micros":null,"retry_for":["ATTEMPT_CRASHED_ITS_CHILD_PROCESS"]}}"#;

/// The definitions of a durable function `flow` (wake-ups of `flow_mode`)
/// whose one step task `task` is isolated with the stored options
/// `options`.
fn step_definitions(
    flow: &'static str,
    flow_mode: ExecutionMode,
    task: &'static str,
    options: &str,
) -> perennial_core_model::core::declarations::AppDefinitions {
    let tasks = [(task, ExecutionMode::Isolated)];
    let workflows = vec![Workflow {
        name: flow,
        form: WorkflowForm::DurableFunction,
        mode: flow_mode,
        steps: vec![WaitTarget::Task(task.to_owned())],
    }];
    let mut definitions = app_definitions(&tasks, workflows);
    for declared in &mut definitions.tasks {
        declared.options = TaskOptionsSpec::from_encoded(options.as_bytes().to_vec());
    }
    definitions
}

/// The superseded attempts of the step task run of `run` (attempt, seat
/// end, error code, exit kind and value), and its end (final attempt,
/// outcome code, seat end).
async fn step_attempts(
    database: &TestDatabase,
    run: Uuid,
) -> (
    Vec<(i16, i16, Option<String>, Option<i16>, Option<i32>)>,
    (Option<i16>, i16, Option<i16>),
) {
    let client = database.client();
    let superseded = client
        .query(
            "SELECT s.attempt, s.ended_how, c.code, s.exit_kind, s.exit_value \
             FROM perennial.perennial_task_run_superseded_attempts s \
             JOIN perennial.perennial_task_runs r ON r.id = s.task_run_id \
             LEFT JOIN perennial.perennial_error_codes c ON c.error_code_id = s.error_code_id \
             WHERE r.workflow_run_id = $1 ORDER BY s.attempt",
            &[&run],
        )
        .await
        .expect("read the superseded attempts")
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3), row.get(4)))
        .collect();
    let end = client
        .query_one(
            "SELECT e.final_attempt, e.outcome, e.ended_how FROM perennial.perennial_task_run_ends e \
             JOIN perennial.perennial_task_runs r ON r.id = e.task_run_id WHERE r.workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the step end");
    (superseded, (end.get(0), end.get(1), end.get(2)))
}

/// A durable queued step is a real task run: its attempt that outlives its
/// one-second timeout ends `TASK_TIMEOUT` (seat end 9), its policy retries
/// the timeout, the second attempt returns, and the function reads the
/// step's success and completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_queued_step_that_times_out_once_is_retried_by_its_policy_and_the_function_reads_its_success(
) {
    let definitions = step_definitions(
        TIMEOUT_ONCE_STEP_FLOW,
        ExecutionMode::Isolated,
        TIMEOUT_ONCE_TASK,
        RETRIES_A_TIMEOUT_ON_AN_ISOLATED_CHILD,
    );
    let children = Children {
        isolated: 2,
        shared_async: 0,
        shared_thread: 0,
    };
    let tasks = [(TIMEOUT_ONCE_TASK, ExecutionMode::Isolated)];
    let worker = TestWorker::start_with(&children, &tasks, definitions).await;
    let flags = TestDir::new();
    let flag = flags.file("timeout-once");
    std::fs::write(&flag, b"").expect("write the timeout flag");
    let input =
        json!({ "micros": PAUSE_PAST_THE_TIMEOUT_MICROS, "timeout_flag": flag }).to_string();
    let run = start_when_open(
        &worker.pool,
        TIMEOUT_ONCE_STEP_FLOW,
        worker.class,
        input.as_bytes(),
    )
    .await;

    let detail = ended_workflow_run(&worker.pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert_eq!(
        detail.result_or_error,
        Some(DecodedValue::Decoded(FLOW_OUTPUT.to_vec()))
    );
    let (superseded, end) = step_attempts(&worker.database, run).await;
    let timed_out = SeatEndCode::TimeLimitAloneInOwnCode.to_db_code();
    assert_eq!(superseded.len(), 1, "{superseded:?}");
    assert_eq!(
        (superseded[0].0, superseded[0].1, superseded[0].2.as_deref()),
        (1, timed_out, Some("TASK_TIMEOUT"))
    );
    assert_eq!(
        end,
        (
            Some(2),
            RunEndKind::Completed.to_db_code(),
            Some(SeatEndCode::BodyEnded.to_db_code())
        )
    );
    let (_stopped, _children) = worker.stop().await;
}

/// A durable queued step whose child dies with it (the step aborts its
/// process once, alone in a fresh isolated child) ends that attempt with
/// its loss code (seat end 8, `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`, with the
/// abort signal as its exit), as a task attempt does; its policy names the
/// code, so the step retries, and the function completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_step_whose_child_dies_ends_with_its_loss_code_and_is_retried_by_its_policy() {
    let definitions = step_definitions(
        ABORT_ONCE_STEP_FLOW,
        ExecutionMode::SharedAsync,
        ABORT_ONCE_TASK,
        RETRIES_A_CRASH_OF_ITS_CHILD,
    );
    let children = Children {
        isolated: 1,
        shared_async: 1,
        shared_thread: 0,
    };
    let tasks = [(ABORT_ONCE_TASK, ExecutionMode::Isolated)];
    let worker = TestWorker::start_with(&children, &tasks, definitions).await;
    let flags = TestDir::new();
    let flag = flags.file("abort-once");
    std::fs::write(&flag, b"").expect("write the abort flag");
    let input = json!({ "micros": 0, "abort_flag": flag }).to_string();
    let run = start_when_open(
        &worker.pool,
        ABORT_ONCE_STEP_FLOW,
        worker.class,
        input.as_bytes(),
    )
    .await;

    let detail = ended_workflow_run(&worker.pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    let (superseded, end) = step_attempts(&worker.database, run).await;
    assert_eq!(
        superseded,
        vec![(
            1,
            SeatEndCode::CrashedAloneInFreshChildProcess.to_db_code(),
            Some("ATTEMPT_CRASHED_ITS_CHILD_PROCESS".to_owned()),
            Some(1),
            Some(libc::SIGABRT),
        )]
    );
    assert_eq!(end.0, Some(2));
    assert_eq!(end.1, RunEndKind::Completed.to_db_code());
    let (_stopped, _children) = worker.stop().await;
}

/// The stored options of the inline task: a shared async task whose retry
/// policy names the crash of a fresh child, once.
const INLINE_RETRIES_A_CRASH: &str = r#"{"timeout_micros": 30000000, "cancel_grace_micros": 1000000, "retry_policy":{"max_retries":1,"intervals_micros":[1000000],"backoff_strategy":"fixed","jitter_percent":0,"max_delay_micros":null,"retry_for":["ATTEMPT_CRASHED_ITS_CHILD_PROCESS"]}}"#;

/// The stored options of the inline task with no retry policy.
const INLINE_WITHOUT_RETRY: &str =
    r#"{"timeout_micros": 30000000, "cancel_grace_micros": 1000000}"#;

/// The facts of the attempt row of the inline task run of `run` that the
/// next wake-up recorded lost (`ended_by` 2): seat end, error code, exit
/// kind and value, worker, generation, and whether its claim and begin
/// times are set; from the superseded rows, else from the end.
async fn lost_inline_attempt(
    database: &TestDatabase,
    run: Uuid,
) -> (
    i16,
    Option<String>,
    Option<i16>,
    Option<i32>,
    Option<i32>,
    Option<i64>,
    bool,
) {
    database
        .client()
        .query_one(
            "WITH a AS ( \
                 SELECT s.ended_how, s.error_code_id, s.exit_kind, s.exit_value, s.worker_id, \
                        s.claim_generation, s.claimed_at, s.began_at \
                 FROM perennial.perennial_task_run_superseded_attempts s \
                 JOIN perennial.perennial_task_runs r ON r.id = s.task_run_id \
                 WHERE r.workflow_run_id = $1 AND s.ended_by = 2 \
                 UNION ALL \
                 SELECT e.ended_how, e.error_code_id, e.exit_kind, e.exit_value, e.worker_id, \
                        e.claim_generation, e.claimed_at, e.began_at \
                 FROM perennial.perennial_task_run_ends e \
                 JOIN perennial.perennial_task_runs r ON r.id = e.task_run_id \
                 WHERE r.workflow_run_id = $1 AND e.ended_by = 2) \
             SELECT a.ended_how, c.code, a.exit_kind, a.exit_value, a.worker_id, \
                    a.claim_generation, a.claimed_at <= a.began_at \
             FROM a LEFT JOIN perennial.perennial_error_codes c ON c.error_code_id = a.error_code_id",
            &[&run],
        )
        .await
        .map(|row| {
            (
                row.get(0),
                row.get(1),
                row.get(2),
                row.get(3),
                row.get(4),
                row.get(5),
                row.get(6),
            )
        })
        .expect("one lost inline attempt")
}

/// The worker and the generation of the wake-up record of `run` with the
/// seat end `ended_how`.
async fn record_of(database: &TestDatabase, run: Uuid, ended_how: SeatEndCode) -> (i32, i64) {
    let row = database
        .client()
        .query_one(
            "SELECT worker_id, wake_up_generation FROM perennial.perennial_workflow_run_wake_ups \
             WHERE workflow_run_id = $1 AND ended_how = $2",
            &[&run, &ended_how.to_db_code()],
        )
        .await
        .expect("the record of the lost wake-up");
    (row.get(0), row.get(1))
}

/// Starts the inline abort-once run on a worker of one shared async child
/// (its wake-ups) and one isolated child (a blamed wake-up runs isolated
/// for the rest of its run), whose inline task has the stored options
/// `options`; waits for its end and gives the worker, the run and the
/// decoded result.
async fn run_an_inline_step_lost_once(options: &str) -> (TestWorker, Uuid, Option<DecodedValue>) {
    let tasks = [(INLINE_TASK, ExecutionMode::SharedAsync)];
    let workflows = vec![Workflow {
        name: INLINE_ABORT_ONCE_FLOW,
        form: WorkflowForm::DurableFunction,
        mode: ExecutionMode::SharedAsync,
        steps: vec![WaitTarget::Task(INLINE_TASK.to_owned())],
    }];
    let mut definitions = app_definitions(&tasks, workflows);
    for declared in &mut definitions.tasks {
        declared.options = TaskOptionsSpec::from_encoded(options.as_bytes().to_vec());
    }
    let children = Children {
        isolated: 1,
        shared_async: 1,
        shared_thread: 0,
    };
    let worker = TestWorker::start_with(&children, &tasks, definitions).await;
    let flags = TestDir::new();
    let flag = flags.file("abort-once");
    std::fs::write(&flag, b"").expect("write the abort flag");
    let input = json!({ "abort_flag": flag }).to_string();
    let run = start_when_open(
        &worker.pool,
        INLINE_ABORT_ONCE_FLOW,
        worker.class,
        input.as_bytes(),
    )
    .await;
    let detail = ended_workflow_run(&worker.pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert!(
        !std::path::Path::new(&flag).exists(),
        "the body took the flag"
    );
    (worker, run, detail.result_or_error)
}

/// An inline step whose child dies while it runs (its body aborts the
/// process once, the wake-up alone in a fresh shared child) is recorded
/// lost by the next wake-up, with the code of the loss: seat end 8
/// (`ATTEMPT_CRASHED_ITS_CHILD_PROCESS`, the seat end of the wake-up record
/// of its generation, not the worker loss 10), `ended_by` 2, the abort
/// signal as its exit, the worker and generation of that wake-up, and its
/// claim and begin times. Its policy names the code, so the step runs again
/// and succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_inline_step_whose_child_dies_is_recorded_lost_by_the_next_wake_up_with_the_code_of_the_loss(
) {
    let (worker, run, result) = run_an_inline_step_lost_once(INLINE_RETRIES_A_CRASH).await;

    assert_eq!(
        result,
        Some(DecodedValue::Decoded(br#"{"step":"succeeded"}"#.to_vec()))
    );
    let crashed = SeatEndCode::CrashedAloneInFreshChildProcess;
    let (worker_id, generation) = record_of(&worker.database, run, crashed).await;
    assert_eq!(
        lost_inline_attempt(&worker.database, run).await,
        (
            crashed.to_db_code(),
            Some("ATTEMPT_CRASHED_ITS_CHILD_PROCESS".to_owned()),
            Some(1),
            Some(libc::SIGABRT),
            Some(worker_id),
            Some(generation),
            true,
        )
    );
    let (_superseded, end) = step_attempts(&worker.database, run).await;
    assert_eq!(end.0, Some(2), "the retry ended the step");
    let (_stopped, _children) = worker.stop().await;
}

/// An inline step lost with a code that its policy does not name (no
/// retry policy) runs at most once: the next wake-up records the loss
/// (seat end 8, `ended_by` 2) as the end of the step, and the function
/// reads the failure with the loss code.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_inline_step_lost_with_a_code_its_policy_does_not_name_ends_with_that_code_and_runs_once(
) {
    let (worker, run, result) = run_an_inline_step_lost_once(INLINE_WITHOUT_RETRY).await;

    assert_eq!(
        result,
        Some(DecodedValue::Decoded(
            br#"{"step":"ATTEMPT_CRASHED_ITS_CHILD_PROCESS"}"#.to_vec()
        ))
    );
    let (superseded, end) = step_attempts(&worker.database, run).await;
    assert!(superseded.is_empty(), "no retry: {superseded:?}");
    assert_eq!(
        end,
        (
            Some(1),
            RunEndKind::Failed.to_db_code(),
            Some(SeatEndCode::CrashedAloneInFreshChildProcess.to_db_code())
        )
    );
    let (_stopped, _children) = worker.stop().await;
}

/// A wake-up that crashes alone in a fresh isolated child is blamed, and
/// its record holds every fact of the wake-up: its worker, its generation,
/// a begin no later than its end, seat end 8 and the abort signal as its
/// exit. The records of the run are written once and never changed: the
/// record of the crash reads the same after the run ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blamed_crash_writes_a_wake_up_record_with_its_worker_generation_times_and_exit_facts() {
    let workflows = vec![Workflow {
        name: CRASH_ONCE_FLOW,
        form: WorkflowForm::DurableFunction,
        mode: ExecutionMode::Isolated,
        steps: Vec::new(),
    }];
    let children = Children {
        isolated: 1,
        shared_async: 0,
        shared_thread: 0,
    };
    let worker = TestWorker::start(&children, &[], workflows).await;
    let flags = TestDir::new();
    let flag = flags.file("crash-once");
    std::fs::write(&flag, b"").expect("write the crash flag");
    let input = json!({ "crash_flag": flag }).to_string();
    let run = start_when_open(
        &worker.pool,
        CRASH_ONCE_FLOW,
        worker.class,
        input.as_bytes(),
    )
    .await;
    let worker_id: i32 = worker
        .database
        .client()
        .query_one(
            "SELECT worker_id FROM perennial.perennial_workers WHERE dead_at IS NULL",
            &[],
        )
        .await
        .expect("read the worker")
        .get(0);

    let detail = ended_workflow_run(&worker.pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    let crash = crash_record(&worker.database, run).await;
    let (record_worker, generation, began, ended, exit) = crash;
    assert_eq!(record_worker, worker_id);
    assert!(generation > 0);
    assert!(began <= ended, "{began} {ended}");
    assert_eq!(exit, (Some(1), Some(libc::SIGABRT)));
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        crash_record(&worker.database, run).await,
        crash,
        "the record stays"
    );
    let (_stopped, _children) = worker.stop().await;
}

/// The crash record of a wake-up of `run` (seat end 8): its worker,
/// generation, begin, end, exit kind and value.
async fn crash_record(
    database: &TestDatabase,
    run: Uuid,
) -> (
    i32,
    i64,
    chrono::DateTime<chrono::Utc>,
    chrono::DateTime<chrono::Utc>,
    (Option<i16>, Option<i32>),
) {
    let row = database
        .client()
        .query_one(
            "SELECT worker_id, wake_up_generation, began_at, ended_at, exit_kind, exit_value \
             FROM perennial.perennial_workflow_run_wake_ups WHERE workflow_run_id = $1 AND ended_how = $2",
            &[&run, &SeatEndCode::CrashedAloneInFreshChildProcess.to_db_code()],
        )
        .await
        .expect("the record of the crash");
    (
        row.get(0),
        row.get(1),
        row.get(2),
        row.get(3),
        (row.get(4), row.get(5)),
    )
}

/// The stored options of the blocking neighbour: a timeout of 30 s, which
/// does not pass before the drain kill.
const BLOCKING_TIMEOUT_OF_THIRTY_SECONDS: &str = r#"{"timeout_micros": 30000000}"#;

/// A shared thread child with two blocking bodies drains when one of them
/// runs past its one-second timeout (a thread cannot be stopped from
/// outside), and the worker kills it at its `max_drain_time` while the
/// other still runs inside its own timeout: the stuck run ends
/// `TASK_STUCK` (seat end 14), its neighbour `NEIGHBOUR_STUCK` (seat end
/// 21), both with the signal of the kill, long before either body returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_draining_shared_thread_child_is_killed_at_its_max_drain_time_with_task_stuck_and_neighbour_stuck(
) {
    let tasks = [
        (BLOCKING_TASK, ExecutionMode::SharedThread),
        (NEIGHBOUR_BLOCKING_TASK, ExecutionMode::SharedThread),
    ];
    let mut definitions = app_definitions(&tasks, Vec::new());
    for declared in &mut definitions.tasks {
        let options = match declared.name.as_str() {
            BLOCKING_TASK => BLOCKING_TIMEOUT_OF_ONE_SECOND,
            _ => BLOCKING_TIMEOUT_OF_THIRTY_SECONDS,
        };
        declared.options = TaskOptionsSpec::from_encoded(options.as_bytes().to_vec());
    }
    let children = Children {
        isolated: 0,
        shared_async: 0,
        shared_thread: 1,
    };
    let worker = TestWorker::start_with(&children, &tasks, definitions).await;
    let class = registered_class(&worker.database).await;
    let input = json!({ "micros": BLOCKING_PAST_EVERY_BOUND_MICROS }).to_string();
    let neighbour = send_attempts_when_open(
        &worker.pool,
        NEIGHBOUR_BLOCKING_TASK,
        class,
        input.as_bytes(),
        1,
    )
    .await;
    until_begun(&worker.database, neighbour).await;
    let stuck =
        send_attempts_when_open(&worker.pool, BLOCKING_TASK, class, input.as_bytes(), 1).await;

    let stuck_end = ended_run(&worker.pool, stuck).await;
    let neighbour_end = ended_run(&worker.pool, neighbour).await;
    let expected = [
        (&stuck_end, SeatEndCode::StuckChildKilled, "TASK_STUCK"),
        (
            &neighbour_end,
            SeatEndCode::KilledAsNeighbourOfStuckOccupant,
            "NEIGHBOUR_STUCK",
        ),
    ];
    for (record, seat_end, code) in expected {
        assert_eq!(record.outcome, RunEndKind::Failed, "{code}");
        assert_eq!(record.ended_how, Some(seat_end), "{code}");
        assert_eq!(record.error_code.as_deref(), Some(code));
        assert_eq!(
            (record.exit_kind, record.exit_value),
            (Some(ChildProcessExitKind::OsSignal), Some(9)),
            "{code}"
        );
        let began = record.began_at.expect("the attempt began");
        let held = (record.ended_at - began)
            .to_std()
            .expect("ended after it began");
        assert!(
            held < Duration::from_micros(BLOCKING_PAST_EVERY_BOUND_MICROS / 2),
            "{code}: the kill ended the body: {held:?}"
        );
    }
    until_child_replaced(&worker).await;
    let (_stopped, children) = worker.stop().await;
    assert!(children >= 2, "the killed child was replaced");
}

/// The wake-up time limit of the stuck wake-up test, well below the 60 s
/// default (test configuration only): the worker's bound of the report of
/// a wake-up starts with it.
const STUCK_TEST_WAKE_UP_TIME_LIMIT_MICROS: u64 = 3_000_000;

/// The wake-up time slice of the stuck wake-up test: the shortest that the
/// manifest takes, below the time limit.
const STUCK_TEST_WAKE_UP_TIME_SLICE_MICROS: u64 = 1_000_000;

/// The wake-up linger of the stuck wake-up test: none, so the time limit
/// passes the time slice and the linger.
const STUCK_TEST_WAKE_UP_LINGER_MICROS: u64 = 0;

/// The stored options of the neighbour of the stuck wake-up: a timeout of
/// two minutes, past the worker's bound of the report of the stuck wake-up
/// (its time limit, its cancel grace and the report margin) and the drain
/// time, so the neighbour still has time left at the kill.
const NEIGHBOUR_TIMEOUT_OF_TWO_MINUTES: &str = r#"{"timeout_micros": 120000000}"#;

/// The pause of the bodies of the stuck wake-up test: past every bound of
/// the test, so only the kill of their child ends them.
const PAUSE_PAST_THE_STUCK_TEST_MICROS: u64 = 300_000_000;

/// The longest wait for the end of the run of the stuck wake-up test: the
/// worker's bound of the report of the stuck wake-up, the drain time and
/// the replacement wake-up, with room.
const STUCK_RUN_END_WAIT: Duration = Duration::from_secs(150);

/// The time that the database clock and the clock of the worker may differ
/// over the run of the stuck wake-up test.
const CLOCK_TOLERANCE: Duration = Duration::from_millis(250);

/// The shortest time from the begin of the stuck wake-up to the kill of its
/// draining child at `max_drain_time`: the wake-up is stuck at the earliest
/// after its time limit and its cancel grace (the child's report; the
/// worker's own bound adds the report margin), and the drain begins then.
/// Less [`CLOCK_TOLERANCE`].
fn kill_at_max_drain_time_floor() -> Duration {
    let total_micros = STUCK_TEST_WAKE_UP_TIME_LIMIT_MICROS
        + perennial_core_durable::durable::wake_up::DEFAULT_WAKE_UP_CANCEL_GRACE_MICROS
        + super::wake_up_seat_tests::SHARED_MAX_DRAIN_TIME_MICROS;
    Duration::from_micros(total_micros).saturating_sub(CLOCK_TOLERANCE)
}

/// The definitions of the stuck wake-up tests: the blocking tasks `tasks`
/// with the stored options `options`, and the stuck-once function, all on
/// shared thread seats.
fn stuck_wake_up_definitions(
    tasks: &[(&str, ExecutionMode)],
    options: &str,
) -> perennial_core_model::core::declarations::AppDefinitions {
    let workflows = vec![Workflow {
        name: STUCK_ONCE_FLOW,
        form: WorkflowForm::DurableFunction,
        mode: ExecutionMode::SharedThread,
        steps: Vec::new(),
    }];
    let mut definitions = app_definitions(tasks, workflows);
    for task in &mut definitions.tasks {
        task.options = TaskOptionsSpec::from_encoded(options.as_bytes().to_vec());
    }
    definitions
}

/// A worker of the core test child on `database` with one isolated child
/// and one shared thread child, the tasks `tasks` and `definitions`, whose
/// wake-up time limit, time slice and linger are the values of the stuck
/// wake-up test; its children record their pids in `pid_directory`.
fn stuck_wake_up_worker(
    database: &TestDatabase,
    pid_directory: &TestDir,
    tasks: &[(&str, ExecutionMode)],
    definitions: perennial_core_model::core::declarations::AppDefinitions,
) -> RunningWorker {
    let command = core_test_child_command(pid_directory.path());
    let children = Children {
        isolated: 1,
        shared_async: 0,
        shared_thread: 1,
    };
    let mut document = manifest_document_of(database.url(), &command, &children, tasks);
    document["recovery"]["wake_up_time_limit_micros"] = json!(STUCK_TEST_WAKE_UP_TIME_LIMIT_MICROS);
    document["recovery"]["wake_up_time_slice_micros"] = json!(STUCK_TEST_WAKE_UP_TIME_SLICE_MICROS);
    document["recovery"]["wake_up_linger_micros"] = json!(STUCK_TEST_WAKE_UP_LINGER_MICROS);
    RunningWorker::start(parsed(&document), definitions)
}

/// The detail of `run` once it ended, within [`STUCK_RUN_END_WAIT`].
async fn stuck_run_detail(pool: &CorePool, run: Uuid) -> WorkflowRunDetail {
    tokio::time::timeout(STUCK_RUN_END_WAIT, async {
        loop {
            let read = read_workflow_run(pool, StatementLog::Off, run, None, None)
                .await
                .expect("read the run");
            match read {
                WorkflowReadOutcome::Found(detail) if detail.run.end_kind.is_some() => {
                    break detail
                }
                WorkflowReadOutcome::Found(_) | WorkflowReadOutcome::Absent(_) => {
                    tokio::time::sleep(POLL).await;
                }
            }
        }
    })
    .await
    .expect("the run ends within the end wait of the stuck wake-up test")
}

/// The wake-up record of `run` with the seat end `seat_end`: its
/// generation, its begin and end, and its exit kind and value.
async fn record_with_seat_end(
    database: &TestDatabase,
    run: Uuid,
    seat_end: SeatEndCode,
) -> (
    i64,
    chrono::DateTime<chrono::Utc>,
    chrono::DateTime<chrono::Utc>,
    (Option<i16>, Option<i32>),
) {
    let row = database
        .client()
        .query_one(
            "SELECT wake_up_generation, began_at, ended_at, exit_kind, exit_value \
             FROM perennial.perennial_workflow_run_wake_ups WHERE workflow_run_id = $1 AND ended_how = $2",
            &[&run, &seat_end.to_db_code()],
        )
        .await
        .expect("the record of the seat end");
    (row.get(0), row.get(1), row.get(2), (row.get(3), row.get(4)))
}

/// The crash count and the placement of the wake-ups of `run`.
pub(super) async fn crash_count_and_placement(database: &TestDatabase, run: Uuid) -> (i16, i16) {
    let row = database
        .client()
        .query_one(
            "SELECT wake_up_crash_count, wake_up_placement FROM perennial.perennial_workflow_runs \
             WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the run");
    (row.get(0), row.get(1))
}

/// A wake-up on a shared thread seat whose body blocks its thread past its
/// time limit cannot be stopped: it is stuck once its child reports it, or
/// once the worker's bound of its report passes, and its child drains.
/// Since a neighbour task still runs inside its own timeout, the worker
/// kills the child at its `max_drain_time`, not at once. The stuck wake-up
/// is a certain culprit (seat end 14, the signal of the kill, crash count
/// 1, placement 2), the neighbour ends `NEIGHBOUR_STUCK`, and the run's
/// next wake-up replaces the stuck one on the isolated child and ends the
/// run. The test worker's wake-up time limit, time slice and linger are
/// below their defaults.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stuck_wake_up_on_a_shared_seat_is_replaced_at_the_max_drain_time_of_its_child() {
    let tasks = [(NEIGHBOUR_BLOCKING_TASK, ExecutionMode::SharedThread)];
    let database = TestDatabase::create_empty().await;
    let pid_directory = TestDir::new();
    let definitions = stuck_wake_up_definitions(&tasks, NEIGHBOUR_TIMEOUT_OF_TWO_MINUTES);
    let worker = stuck_wake_up_worker(&database, &pid_directory, &tasks, definitions);
    let task_class = registered_class(&database).await;
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let pause = json!({ "micros": PAUSE_PAST_THE_STUCK_TEST_MICROS }).to_string();
    let neighbour = send_attempts_when_open(
        &pool,
        NEIGHBOUR_BLOCKING_TASK,
        task_class,
        pause.as_bytes(),
        1,
    );
    let neighbour = neighbour.await;
    until_begun(&database, neighbour).await;
    let flags = TestDir::new();
    let flag = flags.file("stuck-once");
    std::fs::write(&flag, b"").expect("write the stuck flag");
    let input =
        json!({ "micros": PAUSE_PAST_THE_STUCK_TEST_MICROS, "stuck_flag": flag }).to_string();
    let run = start_when_open(&pool, STUCK_ONCE_FLOW, class, input.as_bytes()).await;
    let drained = drain_run(&pool, RunDeadline::EachDrain).await;
    assert!(
        matches!(drained, DrainRunEnd::Emptied { .. }),
        "{drained:?}"
    );

    let detail = stuck_run_detail(&pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert_eq!(
        detail.result_or_error,
        Some(DecodedValue::Decoded(FLOW_OUTPUT.to_vec()))
    );
    assert_replaced_at_the_drain_time(&database, &pool, run, neighbour).await;
    pool.close();
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    let children = assert_nothing_left(pid_directory.path(), &database).await;
    assert!(
        children >= 3,
        "the killed thread child was replaced: {children}"
    );
    database.drop().await;
}

/// The facts of the stuck wake-up test after the run ended: the stuck
/// record and its kill at the drain time, the neighbour's end at the same
/// kill, the records of the run, and its crash count and placement.
async fn assert_replaced_at_the_drain_time(
    database: &TestDatabase,
    pool: &CorePool,
    run: Uuid,
    neighbour: Uuid,
) {
    let (stuck_generation, began, ended, exit) =
        record_with_seat_end(database, run, SeatEndCode::StuckChildKilled).await;
    assert_eq!(exit, (Some(1), Some(9)), "the signal of the kill");
    let held = (ended - began).to_std().expect("ended after it began");
    assert!(
        held >= kill_at_max_drain_time_floor(),
        "the kill came at the max drain time, not at once: {held:?}"
    );
    assert!(
        held < Duration::from_micros(PAUSE_PAST_THE_STUCK_TEST_MICROS / 2),
        "the kill ended the body, not its return: {held:?}"
    );
    let (last_generation, ..) =
        record_with_seat_end(database, run, SeatEndCode::WorkflowRunEnded).await;
    assert!(last_generation > stuck_generation);
    let codes: Vec<SeatEndCode> = wake_up_records(database, run)
        .await
        .into_iter()
        .map(|(code, _exit)| code)
        .collect();
    assert_eq!(
        codes,
        [SeatEndCode::StuckChildKilled, SeatEndCode::WorkflowRunEnded]
    );
    assert_eq!(crash_count_and_placement(database, run).await, (1, 2));
    let neighbour_end = ended_run(pool, neighbour).await;
    assert_eq!(neighbour_end.outcome, RunEndKind::Failed);
    assert_eq!(neighbour_end.error_code.as_deref(), Some("NEIGHBOUR_STUCK"));
    assert_eq!(
        neighbour_end.ended_how,
        Some(SeatEndCode::KilledAsNeighbourOfStuckOccupant)
    );
    assert_eq!(
        (neighbour_end.exit_kind, neighbour_end.exit_value),
        (Some(ChildProcessExitKind::OsSignal), Some(9))
    );
}

// ---------------------------------------------------------------------------
// The walk back of the fresh-process rule over worker losses
// ---------------------------------------------------------------------------

/// The stored options of an isolated task whose retry policy retries a loss
/// in a reused child and a worker loss, 600 s apart: no retry comes due while
/// the test waits, so the test moves the due time of each retry itself.
const RETRIES_A_REUSED_CHILD_OR_A_WORKER_LOSS: &str = r#"{"retry_policy":{"max_retries":3,"intervals_micros":[600000000,600000000,600000000],"backoff_strategy":"fixed","jitter_percent":0,"max_delay_micros":null,"retry_for":["ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED","ATTEMPT_LOST_WITH_WORKER"]},"good_until":null,"timeout_micros":null,"execution":"ISOLATED","cancel_grace_micros":null}"#;

/// The attempts of a run of the walk tests: more than every attempt that a
/// walk test claims, so the fresh child of a last try plays no part.
const WALK_TEST_ATTEMPTS: i16 = FRESH_RULE_PROBE_DEPTH + 4;

/// The claim lease of the worker that is lost in the walk tests.
pub(super) const LOST_WORKER_CLAIM_LEASE: Duration = Duration::from_secs(60);

/// The definitions of the scripted task with the stored options `options`.
fn definitions_with_options(
    options: &str,
) -> perennial_core_model::core::declarations::AppDefinitions {
    let mut definitions = definitions();
    for task in &mut definitions.tasks {
        task.options = TaskOptionsSpec::from_encoded(options.as_bytes().to_vec());
    }
    definitions
}

/// Registers a worker of no queue and no task: the worker that claims and
/// begins a confirmation and is lost before it sends the run frame.
pub(super) async fn register_lost_worker(database: &TestDatabase) -> i32 {
    let mut client = database.connect().await;
    let request = RegistrationRequest {
        worker: WorkerIdentity {
            pid: 4_242,
            hostname: "lost-worker-host".to_owned(),
            process_name: "lost-worker".to_owned(),
            capabilities: vec![1],
            death_span: TEST_DEATH_SPAN,
            settle_span: TEST_SETTLE_SPAN,
            claim_lease: TEST_CLAIM_LEASE,
            configuration:
                perennial_core_store::broker::registries::StartedConfiguration::NoProfile,
        },
        prefetch_buffer: 0,
        retention_classes: Vec::new(),
        error_codes: Vec::new(),
        queues: Vec::new(),
        run_limits: Vec::new(),
        tasks: Vec::new(),
        workflows: Vec::new(),
        workflow_versions: Vec::new(),
        code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit:
                perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
                    1_048_576,
                ),
            cluster_cap: None,
            worker_snapshot_days: 7,
            incident_record_days: 14,
            request_record_days: 10,
            batches_at_once: 4,
            lock_entries_for_other_apps:
                perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            suspected_tasks: perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
        },
    };
    register_worker(&mut client, &request)
        .await
        .expect("register the lost worker")
        .worker_id
}

/// Declares the worker `worker_id` dead and runs the reaper with the end of
/// its begun attempts: each begun attempt ends with seat end 10, and each
/// claimed wake-up is released with a record of seat end 10.
async fn reap_the_lost_worker(database: &TestDatabase, pool: &CorePool, worker_id: i32) {
    let dead = database
        .client()
        .execute(
            "UPDATE perennial.perennial_workers SET dead_at = greatest(perennial.perennial_now(), alive_at) \
             WHERE worker_id = $1 AND dead_at IS NULL",
            &[&worker_id],
        )
        .await
        .expect("declare the lost worker dead");
    assert_eq!(dead, 1);
    let releaser = TaskEndDeadWorkerReleaser::new(
        perennial_core_store::broker::pools::open_pools_with_held_pump_for_test_url(database.url()),
    );
    let _reaped = reap_unreaped_workers(
        pool,
        StatementLog::Off,
        ReapWorkersOptions::default(),
        Some(&releaser),
    )
    .await
    .expect("reap the lost worker");
}

/// Makes the waiting retry of `run` due now.
async fn make_the_retry_due(database: &TestDatabase, run: Uuid) {
    let due = database
        .client()
        .execute(
            "UPDATE perennial.perennial_attempt_queue SET due_at = perennial.perennial_now() \
             WHERE task_run_id = $1 AND state = 1",
            &[&run],
        )
        .await
        .expect("make the retry due");
    assert_eq!(due, 1);
}

/// The claim route of the attempt entry of `run`.
pub(super) async fn attempt_route_of(database: &TestDatabase, run: Uuid) -> ClaimRouteInput {
    let row = database
        .client()
        .query_one(
            "SELECT r.route_id, r.queue_id, q.priority, r.execution_mode \
             FROM perennial.perennial_attempt_queue e \
             JOIN perennial.perennial_claim_routes r ON r.route_id = e.route_id \
             JOIN perennial.perennial_queues q ON q.queue_id = r.queue_id \
             WHERE e.task_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the route of the entry");
    ClaimRouteInput {
        route_id: row.get(0),
        queue_id: row.get(1),
        queue_priority: row.get(2),
        execution_mode: ExecutionMode::from_db_code(row.get(3)).expect("a stored mode"),
    }
}

/// The retry of `run` is claimed and begun by a worker that is then lost
/// before it sends the run frame: the reaper ends the attempt with seat
/// end 10 and writes its retry (its policy names the worker loss).
async fn begin_the_retry_on_a_worker_that_is_lost(
    database: &TestDatabase,
    pool: &CorePool,
    run: Uuid,
) {
    let worker_id = register_lost_worker(database).await;
    make_the_retry_due(database, run).await;
    let request = ClaimAttemptsRequest {
        registration: registration_of(pool, worker_id).await,
        routes: vec![attempt_route_of(database, run).await],
        limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
        lease: LOST_WORKER_CLAIM_LEASE,
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    };
    let claimed = claim_attempts(pool, StatementLog::Off, &request)
        .await
        .expect("claim the retry");
    let row = claimed
        .claimed
        .iter()
        .find(|row| row.task_run_id == run)
        .expect("the lost worker claimed the retry");
    let items = [BeginAttemptItem::from_claimed(row, None)];
    let begun = begin_attempt_batch(
        pool,
        StatementLog::Off,
        worker_id,
        &items,
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("begin the retry");
    assert!(
        matches!(
            begun.outcomes.get(&run),
            Some(BeginAttemptOutcome::Begun { .. })
        ),
        "the lost worker began the retry"
    );
    reap_the_lost_worker(database, pool, worker_id).await;
}

/// The seat ends of the superseded attempts of `run`, by attempt.
async fn superseded_seat_ends(database: &TestDatabase, run: Uuid) -> Vec<SeatEndCode> {
    database
        .client()
        .query(
            "SELECT ended_how FROM perennial.perennial_task_run_superseded_attempts \
             WHERE task_run_id = $1 ORDER BY attempt",
            &[&run],
        )
        .await
        .expect("read the superseded attempts")
        .into_iter()
        .map(|row| SeatEndCode::from_db_code(row.get(0)).expect("a stored seat end"))
        .collect()
}

/// Asserts that `run` was the first run frame that its child took, in the
/// runs log of the children of `pid_file`.
fn assert_first_run_of_its_child(pid_file: &std::path::Path, run: Uuid) {
    let runs = std::fs::read_to_string(runs_by_child_log(pid_file))
        .expect("the children logged their runs");
    let lines: Vec<(&str, &str)> = runs
        .lines()
        .filter_map(|line| line.split_once(' '))
        .collect();
    let run_text = run.to_string();
    let at = lines
        .iter()
        .position(|(_, task)| *task == run_text)
        .expect("a child took the run");
    let pid = lines[at].0;
    assert!(
        lines[..at].iter().all(|(earlier, _)| *earlier != pid),
        "the run was the first run of a new child: {runs}"
    );
}

/// A later worker whose child runs a warm task first, then the retry of
/// `run`, which the walk makes a fresh-process confirmation: the run
/// completes at `final_attempt` as the first run of a new child (its child
/// dies at its second run, so a run on the reused child is lost).
async fn run_the_retry_after_a_used_child(
    database: &TestDatabase,
    pool: &CorePool,
    class: i16,
    run: Uuid,
    final_attempt: i16,
) {
    let dir = TestDir::new();
    let later_pids = dir.file("later.pids");
    let pid_file = std::path::Path::new(&later_pids);
    let later = RunningWorker::start(
        worker_manifest_on(
            database.url(),
            &isolated_child_dying_at_its_run(pid_file, 2),
        ),
        definitions_with_options(RETRIES_A_REUSED_CHILD_OR_A_WORKER_LOSS),
    );
    let warm = send_tasks(pool, class, 1, 1).await;
    assert_eq!(
        ended_run(pool, warm[0]).await.outcome,
        RunEndKind::Completed
    );
    make_the_retry_due(database, run).await;
    let retried = ended_run(pool, run).await;
    assert_eq!(retried.outcome, RunEndKind::Completed);
    assert_eq!(retried.final_attempt, Some(final_attempt));
    assert_first_run_of_its_child(pid_file, run);
    let _later_stopped = later.stop().await;
    for pid in recorded_pids(pid_file) {
        assert!(process_ended(pid), "the child {pid} ended");
    }
}

/// A task confirmation (the retry of an attempt lost in a reused child,
/// seat end 16) that a worker began and never sent to its child, because the
/// worker was lost between the begin and the send of the run frame, ends by
/// the reaper with seat end 10. The next claim walks back over that worker
/// loss to the code-16 row: a later worker whose child already ran a task
/// runs the retry alone, as the first run of a new child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_confirmation_begun_by_a_lost_worker_runs_later_on_a_fresh_child() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let first_pids = dir.file("first.pids");
    let first_file = std::path::Path::new(&first_pids);
    let first = RunningWorker::start(
        worker_manifest_on(
            database.url(),
            &isolated_child_dying_at_its_run(first_file, 2),
        ),
        definitions_with_options(RETRIES_A_REUSED_CHILD_OR_A_WORKER_LOSS),
    );
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let run = lose_a_run_in_a_reused_child_then_reuse_the_next_child(
        &database,
        &pool,
        class,
        WALK_TEST_ATTEMPTS,
    )
    .await;
    let _first_stopped = first.stop().await;
    begin_the_retry_on_a_worker_that_is_lost(&database, &pool, run).await;
    assert_eq!(
        superseded_seat_ends(&database, run).await,
        [
            SeatEndCode::LostInReusedChildProcess,
            SeatEndCode::WorkerLost
        ]
    );
    assert_eq!(
        entry_of(&database, run).await,
        Some((1, 3, false)),
        "the retry of the worker loss waits"
    );
    run_the_retry_after_a_used_child(&database, &pool, class, run, 3).await;
    pool.close();
    for pid in recorded_pids(first_file) {
        assert!(process_ended(pid), "the child {pid} ended");
    }
    database.drop().await;
}

/// Writes the superseded rows of a chain before the waiting entry of
/// `run` of the class `class`, sent today: attempt 1 ended by its body's
/// own code (seat end 19), then [`FRESH_RULE_PROBE_DEPTH`] attempts lost
/// with their worker (seat end 10, by the reaper), and moves the entry to
/// the attempt after them. Returns that attempt.
async fn seed_a_chain_of_worker_losses(
    database: &TestDatabase,
    pool: &CorePool,
    class: i16,
    run: Uuid,
) -> i16 {
    let covered = covered_task_range(pool, class, chrono::Utc::now()).await;
    assert!(
        covered.lower_id <= run && run < covered.upper_id,
        "the run lies in the covered range of today"
    );
    let next = FRESH_RULE_PROBE_DEPTH + 2;
    let client = database.client();
    let written = client
        .execute(
            "INSERT INTO perennial.perennial_task_run_superseded_attempts \
                 (task_run_id, claimed_at, began_at, ended_at, retry_due_at, claim_generation, \
                  worker_id, error_code_id, exit_value, attempt, claims, ended_how, exit_kind, \
                  ended_by, retention_class_id, error_message, error_data) \
             SELECT e.task_run_id, now(), now(), now(), now(), \
                    nextval('perennial.perennial_claim_generation'), 1, \
                    coalesce((SELECT min(error_code_id) FROM perennial.perennial_error_codes), 1), \
                    NULL, a, 1, CASE WHEN a = 1 THEN 19 ELSE 10 END, NULL, \
                    CASE WHEN a = 1 THEN 1 ELSE 2 END, e.retention_class_id, NULL, NULL \
             FROM perennial.perennial_attempt_queue e, generate_series(1, $2::int) AS a \
             WHERE e.task_run_id = $1 AND e.state = 1",
            &[&run, &i32::from(next - 1)],
        )
        .await
        .expect("write the chain");
    assert_eq!(written, u64::try_from(next - 1).expect("a small count"));
    let moved = client
        .execute(
            "UPDATE perennial.perennial_attempt_queue SET attempt = $2 \
             WHERE task_run_id = $1 AND state = 1",
            &[&run, &next],
        )
        .await
        .expect("move the entry after the chain");
    assert_eq!(moved, 1);
    next
}

/// A task retry behind a chain of worker losses longer than the bound of
/// the probe: the walk reads [`FRESH_RULE_PROBE_DEPTH`] rows of seat end
/// 10 with an older row left, and fails closed. The retry runs alone, as
/// the first run of a new child, although the oldest row (a body's own
/// end) asks for no confirmation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_retry_behind_more_worker_losses_than_the_probe_bound_runs_on_a_fresh_child() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pids = dir.file("chain.pids");
    let pid_file = std::path::Path::new(&pids);
    let worker = RunningWorker::start(
        worker_manifest_on(
            database.url(),
            &isolated_child_dying_at_its_run(pid_file, 2),
        ),
        definitions_with_options(RETRIES_A_REUSED_CHILD_OR_A_WORKER_LOSS),
    );
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let warm = send_tasks(&pool, class, 1, 1).await;
    assert_eq!(
        ended_run(&pool, warm[0]).await.outcome,
        RunEndKind::Completed
    );
    pause_the_default_queue(&database, true).await;
    let run = send_tasks(&pool, class, 1, WALK_TEST_ATTEMPTS).await[0];
    let attempt = seed_a_chain_of_worker_losses(&database, &pool, class, run).await;
    pause_the_default_queue(&database, false).await;
    let ended = ended_run(&pool, run).await;
    assert_eq!(ended.outcome, RunEndKind::Completed);
    assert_eq!(ended.final_attempt, Some(attempt));
    assert_first_run_of_its_child(pid_file, run);
    pool.close();
    let _stopped = worker.stop().await;
    for pid in recorded_pids(pid_file) {
        assert!(process_ended(pid), "the child {pid} ended");
    }
    database.drop().await;
}

/// What the shared child ran before the wake-up that kills it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UseBeforeTheLoss {
    /// Nothing: the wake-up crashed alone in a fresh child (seat end 15).
    Nothing,
    /// A leaf run: the wake-up is lost in a reused child (seat end 16).
    OneRun,
}

/// [`lose_a_wake_up`] in a child that ran a leaf run before.
async fn lose_a_wake_up_in_a_reused_child(database: &TestDatabase, pool: &CorePool) -> (Uuid, i16) {
    lose_a_wake_up(database, pool, UseBeforeTheLoss::OneRun).await
}

/// On a first worker whose only child is shared async: a crash-once run kills
/// that child, after the use `before`. No later child of that worker becomes
/// ready, so the worker stops with the confirmation not begun, and the run
/// waits on its `ISOLATED` route. Returns the run and the retention class of
/// the workflows.
async fn lose_a_wake_up(
    database: &TestDatabase,
    pool: &CorePool,
    before: UseBeforeTheLoss,
) -> (Uuid, i16) {
    let pids = TestDir::new();
    let shared_only = Children {
        isolated: 0,
        shared_async: 1,
        shared_thread: 0,
    };
    let first = confirmation_worker(database, &pids, &shared_only);
    let class = workflow_class(database).await;
    let lost = match before {
        UseBeforeTheLoss::Nothing => {
            until_serving(database).await;
            vec![SeatEndCode::CrashedAloneInFreshChildProcess]
        }
        UseBeforeTheLoss::OneRun => {
            use_a_child_once(pool, class).await;
            vec![SeatEndCode::LostInReusedChildProcess]
        }
    };
    hold_the_later_boots(pids.path());
    let flags = TestDir::new();
    let flag = flags.file("crash-once");
    std::fs::write(&flag, b"").expect("write the crash flag");
    let input = json!({ "crash_flag": flag }).to_string();
    let run = start_when_open(pool, CRASH_ONCE_FLOW, class, input.as_bytes()).await;
    until("the loss of the wake-up is recorded", END_WAIT, || async {
        entry_and_records(database, run).await.1 == lost
    })
    .await;
    let first_stopped = first.stop().await;
    assert_stopped_clean(&first_stopped);
    assert_eq!(
        entry_and_records(database, run).await,
        (Some((1, ExecutionMode::Isolated.to_db_code())), lost),
        "the run waits on its ISOLATED route"
    );
    (run, class)
}

/// The claim route of the wake-up entry of `run`.
async fn wake_up_route_of(database: &TestDatabase, run: Uuid) -> WakeUpClaimRouteInput {
    let row = database
        .client()
        .query_one(
            "SELECT r.route_id, r.workflow_version_id, r.queue_id, q.priority, r.execution_mode \
             FROM perennial.perennial_wake_up_queue e \
             JOIN perennial.perennial_claim_routes r ON r.route_id = e.route_id \
             JOIN perennial.perennial_queues q ON q.queue_id = r.queue_id \
             WHERE e.workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the route of the entry");
    WakeUpClaimRouteInput {
        route_id: row.get(0),
        workflow_version_id: row.get(1),
        queue_id: row.get(2),
        queue_priority: row.get(3),
        execution_mode: ExecutionMode::from_db_code(row.get(4)).expect("a stored mode"),
    }
}

/// The confirmation of `run` is claimed and begun by a worker that is then
/// lost before it sends the frame: the reaper releases it with a record of
/// seat end 10, on the route that it was claimed from.
async fn begin_the_wake_up_on_a_worker_that_is_lost(
    database: &TestDatabase,
    pool: &CorePool,
    run: Uuid,
) {
    let worker_id = register_lost_worker(database).await;
    let request = ClaimWakeUpsRequest {
        registration: registration_of(pool, worker_id).await,
        routes: vec![wake_up_route_of(database, run).await],
        limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
        runs_held_by_worker: Vec::new(),
    };
    let claimed = claim_wake_ups(pool, StatementLog::Off, &request)
        .await
        .expect("claim the wake-up");
    let entry = claimed
        .claimed
        .iter()
        .find(|entry| entry.workflow_run_id == run)
        .expect("the lost worker claimed the run");
    let begin = BeginWakeUpRequest {
        workflow_run_id: run,
        retention_class_id: entry.retention_class_id,
        worker_id,
        claim_generation: entry.claim_generation,
        served_version_ids: None,
        crash_limit: None,
    };
    let begun = begin_wake_up(pool, StatementLog::Off, &begin)
        .await
        .expect("begin the wake-up");
    assert!(
        matches!(begun, BeginWakeUpOutcome::Begun(_)),
        "the lost worker began the confirmation"
    );
    reap_the_lost_worker(database, pool, worker_id).await;
}

/// A wake-up confirmation (the next wake-up of a run lost in a reused
/// child, seat end 16) that a worker began and never sent to its child, as
/// the worker was lost between the begin and the send of the frame, is
/// recorded by the reaper with seat end 10. The next claim walks back over
/// that record to the code-16 record: a later worker whose isolated child
/// already ran a wake-up begins the confirmation only on a new, fresh child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wake_up_confirmation_begun_by_a_lost_worker_runs_later_on_a_fresh_child() {
    let database = TestDatabase::create_empty().await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let (run, class) = lose_a_wake_up_in_a_reused_child(&database, &pool).await;
    begin_the_wake_up_on_a_worker_that_is_lost(&database, &pool, run).await;
    let lost_twice = [
        SeatEndCode::LostInReusedChildProcess,
        SeatEndCode::WorkerLost,
    ];
    assert_eq!(
        entry_and_records(&database, run).await,
        (
            Some((1, ExecutionMode::Isolated.to_db_code())),
            lost_twice.to_vec()
        ),
        "the run waits on its ISOLATED route after the worker loss"
    );
    run_the_confirmation_on_a_later_worker(&database, &pool, class, run, &lost_twice).await;
    database.drop().await;
}

/// The wake-up of a confirmation that a worker ran on its fresh child is
/// counted as every wake-up that ended its run: `settle_confirmation` counts
/// the end of a begun confirmation.
#[cfg(feature = "metrics-endpoint")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wake_up_confirmation_that_ran_on_a_fresh_child_counts_its_end() {
    let database = TestDatabase::create_empty().await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let (run, class) = lose_a_wake_up_in_a_reused_child(&database, &pool).await;
    begin_the_wake_up_on_a_worker_that_is_lost(&database, &pool, run).await;
    let lost_twice = [
        SeatEndCode::LostInReusedChildProcess,
        SeatEndCode::WorkerLost,
    ];
    run_the_confirmation_counted(&database, &pool, class, run, &lost_twice, Some(free_port()))
        .await;
    database.drop().await;
}

/// Writes a chain of [`FRESH_RULE_PROBE_DEPTH`] wake-up records of seat
/// end 10 on top of the code-16 record of `run` of the class `class`,
/// started today, which becomes a loss with a shared child (seat end 11,
/// which asks for no confirmation), and makes the newest of the chain the
/// last begun wake-up of the run.
async fn seed_wake_up_losses_over_a_shared_loss(
    database: &TestDatabase,
    pool: &CorePool,
    class: i16,
    run: Uuid,
) {
    let covered = covered_workflow_range(pool, class, chrono::Utc::now()).await;
    assert!(
        covered.lower_id <= run && run < covered.upper_id,
        "the run lies in the covered range of today"
    );
    let client = database.client();
    let shared_loss = client
        .execute(
            "UPDATE perennial.perennial_workflow_run_wake_ups SET ended_how = 11 \
             WHERE workflow_run_id = $1 AND ended_how = 16",
            &[&run],
        )
        .await
        .expect("make the record a shared loss");
    assert_eq!(shared_loss, 1);
    let written = client
        .execute(
            "INSERT INTO perennial.perennial_workflow_run_wake_ups \
                 (workflow_run_id, wake_up_generation, began_at, ended_at, worker_id, \
                  steps_recorded, exit_value, ended_how, exit_kind, retention_class_id, span_id) \
             SELECT r.id, nextval('perennial.perennial_claim_generation'), now(), now(), 1, 0, NULL, \
                    10, NULL, r.retention_class_id, perennial.perennial_mint_span_id() \
             FROM perennial.perennial_workflow_runs r, generate_series(1, $2::int) \
             WHERE r.id = $1",
            &[&run, &i32::from(FRESH_RULE_PROBE_DEPTH)],
        )
        .await
        .expect("write the chain");
    assert_eq!(
        written,
        u64::try_from(FRESH_RULE_PROBE_DEPTH).expect("a small count")
    );
    let moved = client
        .execute(
            "UPDATE perennial.perennial_workflow_runs SET wake_up_generation = \
                 (SELECT max(wake_up_generation) FROM perennial.perennial_workflow_run_wake_ups \
                  WHERE workflow_run_id = $1) \
             WHERE id = $1",
            &[&run],
        )
        .await
        .expect("move the last begun wake-up to the chain");
    assert_eq!(moved, 1);
}

/// A wake-up behind a chain of worker losses as long as the bound of the
/// probe: the walk reads [`FRESH_RULE_PROBE_DEPTH`] records of seat end 10
/// and cannot see past them, so it fails closed. The next wake-up runs
/// alone on a new, fresh child, although the oldest record (a loss with a
/// shared child) asks for no confirmation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wake_up_behind_more_worker_losses_than_the_probe_bound_runs_on_a_fresh_child() {
    let database = TestDatabase::create_empty().await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let (run, class) = lose_a_wake_up_in_a_reused_child(&database, &pool).await;
    seed_wake_up_losses_over_a_shared_loss(&database, &pool, class, run).await;
    let mut records = vec![SeatEndCode::LostWithSharedChildProcess];
    records.extend(std::iter::repeat_n(
        SeatEndCode::WorkerLost,
        usize::try_from(FRESH_RULE_PROBE_DEPTH).expect("a small bound"),
    ));
    run_the_confirmation_on_a_later_worker(&database, &pool, class, run, &records).await;
    database.drop().await;
}

// ---------------------------------------------------------------------------
// The stuck report of a thread seat, and the exit facts of 9 and 17
// ---------------------------------------------------------------------------

/// The stored options of the neighbour of the wake-up time-limit test: a
/// timeout of one second. On a thread child a run whose deadline the child
/// reported is out of time, so the child drains one second after the
/// neighbour began, and its kill comes at the max drain time after that,
/// inside the cancel grace of the wake-up that began before the neighbour.
const NEIGHBOUR_TIMEOUT_OF_ONE_SECOND: &str = r#"{"timeout_micros": 1000000}"#;

/// Waits until the wake-up of `run` runs on a seat (its run is in wake-up
/// state 2).
async fn until_the_wake_up_runs(database: &TestDatabase, run: Uuid) {
    until("the wake-up begins", END_WAIT, || async {
        database
            .client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_workflow_runs \
                 WHERE id = $1 AND wake_up_state = 2",
                &[&run],
            )
            .await
            .expect("read the run")
            .get::<_, i64>(0)
            == 1
    })
    .await;
}

/// The shortest time from the begin of a stuck wake-up to the kill of its
/// child when the child reports it stuck: its time limit and its cancel
/// grace, less [`CLOCK_TOLERANCE`].
fn own_stuck_report_floor() -> Duration {
    let total_micros = STUCK_TEST_WAKE_UP_TIME_LIMIT_MICROS
        + perennial_core_durable::durable::wake_up::DEFAULT_WAKE_UP_CANCEL_GRACE_MICROS;
    Duration::from_micros(total_micros).saturating_sub(CLOCK_TOLERANCE)
}

/// The longest time from the begin of a stuck wake-up to the kill of its
/// child when the child reports it stuck: its time limit, its cancel grace
/// and half of the report margin of the worker, so a kill at the worker's
/// own bound of the report is past it.
fn own_stuck_report_bound() -> Duration {
    let total_micros = STUCK_TEST_WAKE_UP_TIME_LIMIT_MICROS
        + perennial_core_durable::durable::wake_up::DEFAULT_WAKE_UP_CANCEL_GRACE_MICROS;
    Duration::from_micros(total_micros).saturating_add(WAKE_UP_REPORT_MARGIN / 2)
}

/// Starts the stuck-once function on `pool` with a flag of `flags`, so its
/// first wake-up blocks its thread past every bound of the test.
async fn start_stuck_once(pool: &CorePool, class: i16, flags: &TestDir) -> Uuid {
    start_with_a_stuck_flag(pool, STUCK_ONCE_FLOW, class, &flags.file("stuck-once")).await
}

/// Starts `flow` on `pool` with the new file `flag` as its stuck flag: the
/// code that takes the flag blocks its thread past every bound of the test.
async fn start_with_a_stuck_flag(pool: &CorePool, flow: &str, class: i16, flag: &str) -> Uuid {
    std::fs::write(flag, b"").expect("write the stuck flag");
    let input =
        json!({ "micros": PAUSE_PAST_THE_STUCK_TEST_MICROS, "stuck_flag": flag }).to_string();
    start_when_open(pool, flow, class, input.as_bytes()).await
}

/// A wake-up whose durable body blocks its thread on a shared thread seat
/// is reported stuck by its own child after its time limit and its cancel
/// grace, well inside the worker's bound of the report: its body runs on a
/// blocking thread, so the runtime of the child still turns the host's
/// timers. With only the stuck wake-up left, the drained child is killed
/// then, and the run's next wake-up on the isolated child ends the run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wake_up_that_blocks_its_thread_seat_is_reported_stuck_by_its_own_child() {
    let database = TestDatabase::create_empty().await;
    let pid_directory = TestDir::new();
    let definitions = stuck_wake_up_definitions(&[], NEIGHBOUR_TIMEOUT_OF_TWO_MINUTES);
    let worker = stuck_wake_up_worker(&database, &pid_directory, &[], definitions);
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let flags = TestDir::new();
    let run = start_stuck_once(&pool, class, &flags).await;
    let detail = stuck_run_detail(&pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    let (_generation, began, ended, exit) =
        record_with_seat_end(&database, run, SeatEndCode::StuckChildKilled).await;
    assert_eq!(exit, (Some(1), Some(9)), "the signal of the kill");
    let held = (ended - began).to_std().expect("ended after it began");
    assert!(held >= own_stuck_report_floor(), "{held:?}");
    assert!(
        held < own_stuck_report_bound(),
        "the child reported the stuck wake-up, not the worker's bound: {held:?}"
    );
    pool.close();
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    let _children = assert_nothing_left(pid_directory.path(), &database).await;
    database.drop().await;
}

/// A wake-up on a shared seat whose time limit passed, and which is not yet
/// stuck, when the draining kill of its child comes is recorded with seat
/// end 17 and the exit facts of the kill. The wake-up blocks its thread;
/// a neighbour that begins after it passes its one-second timeout, which
/// drains the thread child, and the kill waits for the max drain time, past
/// the time limit of the wake-up and inside its cancel grace. The next
/// wake-up runs alone on the isolated child and ends the run; the
/// neighbour ends `TASK_STUCK`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wake_up_past_its_time_limit_at_a_draining_kill_is_recorded_with_seat_end_17_and_the_exit_of_the_kill(
) {
    let tasks = [(NEIGHBOUR_BLOCKING_TASK, ExecutionMode::SharedThread)];
    let database = TestDatabase::create_empty().await;
    let pid_directory = TestDir::new();
    let definitions = stuck_wake_up_definitions(&tasks, NEIGHBOUR_TIMEOUT_OF_ONE_SECOND);
    let worker = stuck_wake_up_worker(&database, &pid_directory, &tasks, definitions);
    let task_class = registered_class(&database).await;
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let flags = TestDir::new();
    let run = start_stuck_once(&pool, class, &flags).await;
    until_the_wake_up_runs(&database, run).await;
    let pause = json!({ "micros": PAUSE_PAST_THE_STUCK_TEST_MICROS }).to_string();
    let neighbour = send_attempts_when_open(
        &pool,
        NEIGHBOUR_BLOCKING_TASK,
        task_class,
        pause.as_bytes(),
        1,
    )
    .await;
    let detail = stuck_run_detail(&pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    let records = wake_up_records(&database, run).await;
    assert_eq!(
        records,
        [
            (SeatEndCode::TimeLimitOnSharedSeat, Some(1)),
            (SeatEndCode::WorkflowRunEnded, None)
        ]
    );
    let (.., exit) = record_with_seat_end(&database, run, SeatEndCode::TimeLimitOnSharedSeat).await;
    assert_eq!(exit, (Some(1), Some(9)), "the signal of the kill");
    let neighbour_end = ended_run(&pool, neighbour).await;
    assert_eq!(neighbour_end.error_code.as_deref(), Some("TASK_STUCK"));
    assert_eq!(
        (neighbour_end.exit_kind, neighbour_end.exit_value),
        (Some(ChildProcessExitKind::OsSignal), Some(9))
    );
    pool.close();
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    let _children = assert_nothing_left(pid_directory.path(), &database).await;
    database.drop().await;
}

// ---------------------------------------------------------------------------
// The stop of a worker while the code of a wake-up holds its thread
// ---------------------------------------------------------------------------

/// The drain time of a worker that stops while the code of a wake-up holds its
/// thread: 3 s more than the cancel grace of the wake-up host, so a stuck
/// report of the child at the end of that grace would come before the drain
/// deadline.
pub(super) const DRAIN_PAST_THE_CANCEL_GRACE_MICROS: u64 =
    perennial_core_durable::durable::wake_up::DEFAULT_WAKE_UP_CANCEL_GRACE_MICROS + 3_000_000;

/// A durable function whose code holds its thread once, and the seats of its
/// wake-ups.
#[derive(Debug, Clone, Copy)]
struct HeldThread {
    flow: &'static str,
    mode: ExecutionMode,
}

impl HeldThread {
    /// A worker on `database` that serves the function on one child of its mode
    /// and drains for [`DRAIN_PAST_THE_CANCEL_GRACE_MICROS`]; its children
    /// record their pids in `pid_directory`.
    fn worker(self, database: &TestDatabase, pid_directory: &TestDir) -> RunningWorker {
        let tasks = [(STUCK_ONCE_TASK, self.mode)];
        let workflows = vec![Workflow {
            name: self.flow,
            form: WorkflowForm::DurableFunction,
            mode: self.mode,
            steps: vec![WaitTarget::Task(STUCK_ONCE_TASK.to_owned())],
        }];
        let mut definitions = app_definitions(&tasks, workflows);
        for task in &mut definitions.tasks {
            task.options = TaskOptionsSpec::from_encoded(RETRIES_A_LOSS_AT_THE_SHUTDOWN.to_vec());
        }
        let children_of = |mode: ExecutionMode| u32::from(mode == self.mode);
        let children = Children {
            isolated: children_of(ExecutionMode::Isolated),
            shared_async: children_of(ExecutionMode::SharedAsync),
            shared_thread: children_of(ExecutionMode::SharedThread),
        };
        let command = core_test_child_command(pid_directory.path());
        let mut document = manifest_document_of(database.url(), &command, &children, &tasks);
        document["profiles"]["one_isolated"]["drain_timeout_micros"] =
            json!(DRAIN_PAST_THE_CANCEL_GRACE_MICROS);
        RunningWorker::start(parsed(&document), definitions)
    }
}

/// Starts a run of `held` and stops its worker while the run holds its thread.
/// Asserts that the wake-up is lost at the shutdown, with the exit of the kill
/// at the drain deadline, and that the run is not blamed. Gives the run, which
/// waits for its next wake-up.
async fn run_lost_at_the_stop_of_its_worker(database: &TestDatabase, held: HeldThread) -> Uuid {
    let pid_directory = TestDir::new();
    let worker = held.worker(database, &pid_directory);
    let class = workflow_class(database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let flags = TestDir::new();
    let flag = flags.file("stuck-once");
    let run = start_with_a_stuck_flag(&pool, held.flow, class, &flag).await;
    until("the run holds its thread", END_WAIT, || async {
        !std::path::Path::new(&flag).exists()
    })
    .await;
    pool.close();
    let _stopped = worker.stop().await;

    let shutdown = SeatEndCode::WorkerShutdownDrainBound;
    assert_eq!(
        wake_up_records(database, run).await,
        [(shutdown, Some(1))],
        "{held:?}"
    );
    let (.., exit) = record_with_seat_end(database, run, shutdown).await;
    assert_eq!(exit, (Some(1), Some(9)), "the signal of the kill: {held:?}");
    assert_eq!(
        crash_count_and_placement(database, run).await,
        (0, 1),
        "the run is not blamed: {held:?}"
    );
    let _children = assert_nothing_left(pid_directory.path(), database).await;
    run
}

/// Runs `run` to its end on a later worker that serves `held`, and gives its
/// result.
async fn result_on_a_later_worker(
    database: &TestDatabase,
    held: HeldThread,
    run: Uuid,
) -> Option<DecodedValue> {
    let pid_directory = TestDir::new();
    let later = held.worker(database, &pid_directory);
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let detail = stuck_run_detail(&pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed, "{held:?}");
    pool.close();
    let stopped = later.stop().await;
    assert_stopped_clean(&stopped);
    let _children = assert_nothing_left(pid_directory.path(), database).await;
    detail.result_or_error
}

/// A worker stops while the inline step of a wake-up on a seat of `mode` holds
/// its thread. The attempt is lost at the shutdown with the wake-up, and the
/// step runs again on a later worker, because its policy names that loss.
async fn assert_an_inline_step_survives_a_worker_stop(mode: ExecutionMode) {
    let held = HeldThread {
        flow: INLINE_STUCK_ONCE_FLOW,
        mode,
    };
    let database = TestDatabase::create_empty().await;
    let run = run_lost_at_the_stop_of_its_worker(&database, held).await;
    let shutdown = SeatEndCode::WorkerShutdownDrainBound;
    let (worker_id, generation) = record_of(&database, run, shutdown).await;

    let result = result_on_a_later_worker(&database, held, run).await;

    assert_eq!(
        result,
        Some(DecodedValue::Decoded(br#"{"step":"succeeded"}"#.to_vec()))
    );
    assert_eq!(
        lost_inline_attempt(&database, run).await,
        (
            shutdown.to_db_code(),
            Some("ATTEMPT_LOST_AT_WORKER_SHUTDOWN".to_owned()),
            Some(1),
            Some(9),
            Some(worker_id),
            Some(generation),
            true,
        )
    );
    let (_superseded, end) = step_attempts(&database, run).await;
    assert_eq!(end.0, Some(2), "the second attempt ended the step");
    database.drop().await;
}

/// A worker that stops waits for an inline step that holds a thread of its
/// isolated child, up to its drain deadline: the child gives no stuck report,
/// so the run is not blamed for the stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_inline_step_that_holds_its_thread_at_a_worker_stop_is_lost_at_the_shutdown() {
    assert_an_inline_step_survives_a_worker_stop(ExecutionMode::Isolated).await;
}

/// The same for a wake-up on a seat of a shared child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_inline_step_that_holds_its_thread_on_a_shared_child_is_lost_at_the_shutdown() {
    assert_an_inline_step_survives_a_worker_stop(ExecutionMode::SharedThread).await;
}

/// A worker that stops waits for a durable function whose own body holds the
/// thread of its seat, up to its drain deadline: the run is not blamed, and
/// its next wake-up on a later worker ends it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_body_that_holds_its_thread_at_a_worker_stop_is_lost_at_the_shutdown() {
    let held = HeldThread {
        flow: STUCK_ONCE_FLOW,
        mode: ExecutionMode::SharedThread,
    };
    let database = TestDatabase::create_empty().await;
    let run = run_lost_at_the_stop_of_its_worker(&database, held).await;
    assert_eq!(
        result_on_a_later_worker(&database, held, run).await,
        Some(DecodedValue::Decoded(FLOW_OUTPUT.to_vec()))
    );
    database.drop().await;
}
