//! Tests of a worker built from its manifest when a child dies, a worker
//! stops beating, or a wake-up is stuck: the loss code of each end, the
//! retries by policy, the fresh child of a retry, and the wake-up record of
//! a loss. Each worker runs in this test process (a task of the test
//! runtime), and its children are real processes of the core test child.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use serde_json::json;
use uuid::Uuid;

use super::serve_tests::{assert_stopped_clean, RunningWorker};
use super::test_child::loss_bodies::{BLOCKING_STEP_FLOW, BLOCKING_TASK};
use super::test_child::{
    core_test_child_command, recorded_child_pids, CRASH_ONCE_FLOW, FLOW_OUTPUT, LEAF_FLOW,
    PAUSE_TASK,
};
use super::tests::{ended_run, parsed, registered_class, until, BOOT_WAIT, END_WAIT, POLL};
use super::wake_up_seat_tests::{
    app_definitions, manifest_document_of, manifest_of, Children, TestWorker, Workflow,
};
use super::wake_up_tests::{
    assert_nothing_left, ended_workflow_run, start_when_open, wake_up_records, workflow_class,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{send_task, SendItemOutcome, SendMode, SendTaskError};
use crate::broker::pools::session_core_pool_for_test_url;
use crate::broker::registries::{ExecutionMode, TaskOptionsSpec, WaitTarget, WorkflowForm};
use crate::catalog::{RunEndKind, SeatEndCode, WorkflowRunState};
use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::core::history::reads::detail::DecodedValue;
use crate::db::CorePool;
use crate::test_support::TestDatabase;
use crate::worker::executor::slots::scripted::TestDir;
use crate::worker::task_path_fault_tests::TaskFaultProxy;

/// The stored options of a shared async task that times out after one
/// second and retries a timeout once, one second later.
const RETRIES_A_TIMEOUT_ON_A_SHARED_SEAT: &str = r#"{"retry_policy":{"max_retries":1,"intervals_seconds":[1],"backoff_strategy":"fixed","jitter":false,"max_delay_seconds":null,"retry_for":["TASK_TIMEOUT"]},"good_until":null,"timeout_ms":1000,"execution":"SHARED_ASYNC","cancel_grace_ms":1000}"#;

/// The pause of a task that outlives its one-second timeout.
const PAUSE_PAST_THE_TIMEOUT_MS: u64 = 5_000;

/// The longest that a cut of the database through the proxy lasts: well
/// under the self-stop bound of the test worker.
const CUT_LENGTH: Duration = Duration::from_millis(1_500);

/// Sends one task of `task_name` with `input` and `max_attempts`, once the
/// partitions of its class `class` are open.
async fn send_attempts_when_open(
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
            match send_task(pool, StatementLog::Off, None, &prepared, SendMode::Fresh).await {
                Err(SendTaskError::IdRangeNotOpen { .. }) => tokio::time::sleep(POLL).await,
                other => break other.expect("the send writes"),
            }
        }
    })
    .await
    .expect("the partitions open within the boot wait");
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
    let input = json!({ "ms": PAUSE_PAST_THE_TIMEOUT_MS }).to_string();
    let run = send_attempts_when_open(&worker.pool, PAUSE_TASK, class, input.as_bytes(), 2).await;

    let record = ended_run(&worker.pool, run).await;
    assert_eq!(record.outcome, RunEndKind::Failed);
    assert_eq!(record.error_code.as_deref(), Some("TASK_TIMEOUT"));
    assert_eq!(record.final_attempt, Some(2), "the last try ran");
    let first_try: i16 = worker
        .database
        .client()
        .query_one(
            "SELECT ended_how FROM horsies.horsies_task_run_superseded_attempts \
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
        let manifest = parsed(&manifest_document_of(&url, &command, &children, &[]));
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
                        "SELECT worker_id FROM horsies.horsies_workers WHERE dead_at IS NULL",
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
    /// reconnects.
    async fn cut_the_listener(&self, run: Uuid) {
        self.proxy.cut_connections();
        let _notified = self
            .database
            .client()
            .execute(
                "SELECT pg_notify('horsies_route_' || route_id, '') \
                 FROM horsies.horsies_wake_up_queue WHERE workflow_run_id = $1",
                &[&run],
            )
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
/// the worker holds it.
async fn claim_with_a_lost_reply(database: &TestDatabase, run: Uuid, worker_id: i32) {
    let claimed = database
        .client()
        .execute(
            "UPDATE horsies.horsies_wake_up_queue \
             SET state = 2, worker_id = $2, claim_generation = nextval('horsies.horsies_claim_generation'), \
                 claimed_at = horsies.horsies_now() \
             WHERE workflow_run_id = $1 AND state = 1",
            &[&run, &worker_id],
        )
        .await
        .expect("claim the entry");
    assert_eq!(claimed, 1, "the entry waited");
}

/// Pauses (`true`) or resumes (`false`) the claims of the default queue.
async fn pause_the_default_queue(database: &TestDatabase, paused: bool) {
    let sql = match paused {
        true => {
            "INSERT INTO horsies.horsies_queue_pauses (command_id, paused_at, queue_id) \
             SELECT gen_random_uuid(), now(), queue_id FROM horsies.horsies_queues WHERE name = 'default'"
        }
        false => "DELETE FROM horsies.horsies_queue_pauses",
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
                "SELECT count(*) FROM horsies.horsies_wake_up_queue WHERE workflow_run_id = $1",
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

/// The stored options of a blocking task on a shared thread seat whose
/// timeout is one second.
const BLOCKING_TIMEOUT_OF_ONE_SECOND: &str = r#"{"timeout_ms": 1000}"#;

/// The pause of a blocking task that outlives every bound of its test: only
/// a kill of its child ends it.
const BLOCKING_PAST_EVERY_BOUND_MS: u64 = 60_000;

/// The pause of an async task that holds its seat past every bound of its
/// test: only a kill of its child ends it.
const HOLD_PAST_EVERY_BOUND_MS: u64 = 25_000;

/// Waits until the attempt of `run` began on a child.
async fn until_begun(database: &TestDatabase, run: Uuid) {
    until("the attempt begins", END_WAIT, || async {
        database
            .client()
            .query_one(
                "SELECT count(*) FROM horsies.horsies_attempt_queue WHERE task_run_id = $1 AND state = 3",
                &[&run],
            )
            .await
            .expect("read the attempt")
            .get::<_, i64>(0)
            == 1
    })
    .await;
}

/// A child that reports a failure of its own worker code for a run is a
/// seat defect: a shared async child gets a blocking task, which no async
/// seat runs (the child reports it as a failure of its worker code), while
/// a paused async task holds its other seat. The slot kills the child, and the
/// one settle of the exit ends both occupants with seat end 25,
/// `ATTEMPT_LOST_SEAT_DEFECT` and the exit facts of the kill.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_failure_that_a_child_reports_ends_every_occupant_with_the_seat_defect() {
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
    let input = json!({ "ms": HOLD_PAST_EVERY_BOUND_MS }).to_string();
    let holder = send_attempts_when_open(&worker.pool, PAUSE_TASK, class, input.as_bytes(), 1);
    let holder = holder.await;
    until_begun(&worker.database, holder).await;
    let refused = send_attempts_when_open(&worker.pool, BLOCKING_TASK, class, b"{}", 1).await;

    for run in [refused, holder] {
        let record = ended_run(&worker.pool, run).await;
        assert_eq!(record.outcome, RunEndKind::Failed, "{run}");
        assert_eq!(
            record.ended_how,
            Some(SeatEndCode::SeatDefect.to_db_code()),
            "{run}"
        );
        assert_eq!(
            record.error_code.as_deref(),
            Some("ATTEMPT_LOST_SEAT_DEFECT"),
            "{run}"
        );
        assert_eq!(
            (record.exit_kind, record.exit_value),
            (Some(1), Some(9)),
            "the exit facts of the kill: {run}"
        );
    }
    let (_stopped, children) = worker.stop().await;
    assert!(children >= 2, "the killed child was replaced");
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
    let input = json!({ "ms": BLOCKING_PAST_EVERY_BOUND_MS }).to_string();
    let run = send_attempts_when_open(&worker.pool, BLOCKING_TASK, class, input.as_bytes(), 1);
    let run = run.await;

    let record = ended_run(&worker.pool, run).await;
    assert_eq!(record.outcome, RunEndKind::Failed);
    assert_eq!(record.error_code.as_deref(), Some("TASK_STUCK"));
    assert_eq!(
        record.ended_how,
        Some(SeatEndCode::StuckChildKilled.to_db_code())
    );
    assert_eq!((record.exit_kind, record.exit_value), (Some(1), Some(9)));
    let began = record.began_at.expect("the attempt began");
    let held = (record.ended_at - began)
        .to_std()
        .expect("ended after it began");
    assert!(
        held < Duration::from_millis(BLOCKING_PAST_EVERY_BOUND_MS / 2),
        "the kill ended the body, not its return: {held:?}"
    );
    let (_stopped, children) = worker.stop().await;
    assert!(children >= 2, "the killed child was replaced");
}

/// The time that a run lost in a reused child is watched waiting on its
/// `ISOLATED` route while only a worker with no isolated capacity serves:
/// past the claim safety poll, so a claim would have taken it.
const WAIT_ON_THE_ISOLATED_ROUTE: Duration = Duration::from_secs(4);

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
            "SELECT q.state, r.execution_mode FROM horsies.horsies_wake_up_queue q \
             JOIN horsies.horsies_claim_routes r ON r.route_id = q.route_id \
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

/// A wake-up lost in a reused child (seat end 16) on a worker whose only
/// child is shared async: the worker keeps the entry for its fresh
/// confirmation, runs no isolated child, and releases the claim with no
/// record, so the run waits on its `ISOLATED` route while that worker
/// serves (no worker has isolated capacity). After it stops, a later worker
/// whose isolated child already ran a wake-up claims the run, reads the
/// record of the loss, and begins the confirmation only on a new, fresh
/// child, which ends the run. Both workers run in this test process, one
/// after the other, on one database.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wake_up_lost_in_a_reused_child_waits_on_its_isolated_route_and_runs_in_a_fresh_child_later(
) {
    let database = TestDatabase::create_empty().await;
    let first_pids = TestDir::new();
    let shared_only = Children {
        isolated: 0,
        shared_async: 1,
        shared_thread: 0,
    };
    let first = confirmation_worker(&database, &first_pids, &shared_only);
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    use_a_child_once(&pool, class).await;
    let flags = TestDir::new();
    let flag = flags.file("crash-once");
    std::fs::write(&flag, b"").expect("write the crash flag");
    let input = json!({ "crash_flag": flag }).to_string();
    let run = start_when_open(&pool, CRASH_ONCE_FLOW, class, input.as_bytes()).await;
    let waiting_isolated = (
        Some((1, ExecutionMode::Isolated.as_i16())),
        vec![SeatEndCode::LostInReusedChildProcess],
    );
    until("the run waits on its ISOLATED route", END_WAIT, || async {
        entry_and_records(&database, run).await == waiting_isolated
    })
    .await;
    tokio::time::sleep(WAIT_ON_THE_ISOLATED_ROUTE).await;
    assert_eq!(
        entry_and_records(&database, run).await,
        waiting_isolated,
        "no worker with isolated capacity: the run waits"
    );
    let first_stopped = first.stop().await;
    assert_stopped_clean(&first_stopped);
    run_the_confirmation_on_a_later_worker(&database, &pool, class, run).await;
    database.drop().await;
}

/// The second half of the confirmation test: a later worker with one
/// isolated child uses that child once, then claims the run lost in a
/// reused child and runs its confirmation on a new child. Closes `pool`
/// before the stop of the worker.
async fn run_the_confirmation_on_a_later_worker(
    database: &TestDatabase,
    pool: &CorePool,
    class: i16,
    run: Uuid,
) {
    let client = database.client();
    let held = client
        .execute(
            "UPDATE horsies.horsies_wake_up_queue SET due_at = horsies.horsies_now() + interval '1 hour' \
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
    let later = confirmation_worker(database, &later_pids, &isolated_only);
    use_a_child_once(pool, class).await;
    assert_eq!(recorded_child_pids(later_pids.path()).len(), 1);
    let due = client
        .execute(
            "UPDATE horsies.horsies_wake_up_queue SET due_at = horsies.horsies_now() \
             WHERE workflow_run_id = $1 AND state = 1",
            &[&run],
        )
        .await
        .expect("make the run due");
    assert_eq!(due, 1);
    let detail = ended_workflow_run(pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    let (_entry, records) = entry_and_records(database, run).await;
    assert_eq!(
        records,
        vec![
            SeatEndCode::LostInReusedChildProcess,
            SeatEndCode::WorkflowRunEnded
        ]
    );
    pool.close();
    let stopped = later.stop().await;
    assert_stopped_clean(&stopped);
    let children = assert_nothing_left(later_pids.path(), database).await;
    assert_eq!(children, 2, "the confirmation ran on a new, fresh child");
}
