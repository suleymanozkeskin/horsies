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

use super::exit_tests::{count_of, recorded_pids, send_tasks, until_count};
use super::serve_tests::{assert_stopped_clean, RunningWorker};
use super::test_child::loss_bodies::{
    ABORT_ONCE_STEP_FLOW, BLOCKING_STEP_FLOW, BLOCKING_TASK, INLINE_ABORT_ONCE_FLOW, INLINE_TASK,
    NEIGHBOUR_BLOCKING_TASK, STUCK_ONCE_FLOW, TIMEOUT_ONCE_STEP_FLOW, TIMEOUT_ONCE_TASK,
};
use super::test_child::{
    core_test_child_command, recorded_child_pids, ABORT_ONCE_TASK, CRASH_ONCE_FLOW, ECHO_TASK,
    FLOW_OUTPUT, LEAF_FLOW, PAUSE_TASK,
};
use super::tests::{
    definitions, ended_run, parsed, registered_class, until, worker_manifest_on, BOOT_WAIT,
    END_WAIT, POLL, TASK_NAME,
};
use super::wake_up_seat_tests::{
    app_definitions, manifest_document_of, manifest_of, Children, TestWorker, Workflow,
};
use super::wake_up_tests::{
    assert_nothing_left, ended_workflow_run, start_when_open, wake_up_records, workflow_class,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode, SendTaskError,
};
use crate::broker::owed_notices::{drain_run, DrainRunEnd, RunDeadline};
use crate::broker::pools::session_core_pool_for_test_url;
use crate::broker::registries::{ExecutionMode, TaskOptionsSpec, WaitTarget, WorkflowForm};
use crate::broker::workflow_reads::{read_workflow_run, WorkflowReadOutcome, WorkflowRunDetail};
use crate::catalog::{RunEndKind, SeatEndCode, WorkflowRunState};
use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::core::history::reads::detail::DecodedValue;
use crate::db::CorePool;
use crate::test_support::TestDatabase;
use crate::worker::executor::slots::scripted::{
    isolated_child_dying_at_its_run, isolated_child_dying_at_its_run_or_never_ready, process_ended,
    runs_by_child_log, TestDir,
};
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
/// partitions of its class `class` are open, then drains the owed notices
/// of the send, as the notice pump of a client handle does when its write
/// ends: the doorbell of the send rings at once, not at the next claim turn
/// of the worker (its safety poll), which drains the notices that no sender
/// drained.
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

/// The pause of the holder of one seat of the busy shared child in the
/// doorbell test: past the claim safety poll, so a claim at that poll
/// would come while it still runs.
const HOLDER_PAST_THE_SAFETY_POLL_MS: u64 = 8_000;

/// The longest claim latency of a send to a busy shared child with a free
/// seat, on the database clock: well under the claim safety poll of 5 s.
const DOORBELL_CLAIM_BOUND: Duration = Duration::from_millis(1_500);

/// The database clock now.
async fn database_now(database: &TestDatabase) -> chrono::DateTime<chrono::Utc> {
    database
        .client()
        .query_one("SELECT horsies.horsies_now()", &[])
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
    let input = json!({ "ms": HOLDER_PAST_THE_SAFETY_POLL_MS }).to_string();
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
const RETRIES_A_REUSED_CHILD_LOSS: &str = r#"{"retry_policy":{"max_retries":2,"intervals_seconds":[600,600],"backoff_strategy":"fixed","jitter":false,"max_delay_seconds":null,"retry_for":["ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED"]},"good_until":null,"timeout_ms":null,"execution":"ISOLATED","cancel_grace_ms":null}"#;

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
            "SELECT state, attempt, begun_at IS NOT NULL FROM horsies.horsies_attempt_queue \
             WHERE task_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the entry")
        .map(|row| (row.get(0), row.get(1), row.get(2)))
}

/// The definitions of the scripted task whose retry policy retries the
/// loss in a reused child.
fn definitions_retrying_a_reused_child_loss() -> crate::worker::from_manifest::AppDefinitions {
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
        lose_a_run_in_a_reused_child_then_reuse_the_next_child(&database, &pool, class).await;
    let due = database
        .client()
        .execute(
            "UPDATE horsies.horsies_attempt_queue SET due_at = horsies.horsies_now() \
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
/// three attempts is lost at the second run of that child (seat end 16) and
/// waits for its retry, and one more task runs on the next child, which is
/// then a reused child. Returns the lost run.
async fn lose_a_run_in_a_reused_child_then_reuse_the_next_child(
    database: &TestDatabase,
    pool: &CorePool,
    class: i16,
) -> Uuid {
    let warm = send_tasks(pool, class, 1, 1).await;
    assert_eq!(
        ended_run(pool, warm[0]).await.outcome,
        RunEndKind::Completed
    );
    let lost = send_tasks(pool, class, 1, 3).await;
    until_count(
        database,
        "the run lost in a reused child waits for its retry",
        "SELECT count(*) FROM horsies.horsies_task_run_superseded_attempts s \
         JOIN horsies.horsies_attempt_queue q ON q.task_run_id = s.task_run_id \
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
        "SELECT count(*) FROM horsies.horsies_task_run_superseded_attempts \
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
const RETRIES_A_TIMEOUT_ON_AN_ISOLATED_CHILD: &str = r#"{"timeout_ms":1000,"retry_policy":{"max_retries":1,"intervals_seconds":[1],"backoff_strategy":"fixed","jitter":false,"max_delay_seconds":null,"retry_for":["TASK_TIMEOUT"]}}"#;

/// The stored options of an isolated task that retries a crash of its fresh
/// child once, one second later.
const RETRIES_A_CRASH_OF_ITS_CHILD: &str = r#"{"retry_policy":{"max_retries":1,"intervals_seconds":[1],"backoff_strategy":"fixed","jitter":false,"max_delay_seconds":null,"retry_for":["ATTEMPT_CRASHED_ITS_CHILD_PROCESS"]}}"#;

/// The definitions of a durable function `flow` (wake-ups of `flow_mode`)
/// whose one step task `task` is isolated with the stored options
/// `options`.
fn step_definitions(
    flow: &'static str,
    flow_mode: ExecutionMode,
    task: &'static str,
    options: &str,
) -> crate::worker::from_manifest::AppDefinitions {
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
             FROM horsies.horsies_task_run_superseded_attempts s \
             JOIN horsies.horsies_task_runs r ON r.id = s.task_run_id \
             LEFT JOIN horsies.horsies_error_codes c ON c.error_code_id = s.error_code_id \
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
            "SELECT e.final_attempt, e.outcome, e.ended_how FROM horsies.horsies_task_run_ends e \
             JOIN horsies.horsies_task_runs r ON r.id = e.task_run_id WHERE r.workflow_run_id = $1",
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
    let input = json!({ "ms": PAUSE_PAST_THE_TIMEOUT_MS, "timeout_flag": flag }).to_string();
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
    let input = json!({ "ms": 0, "abort_flag": flag }).to_string();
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
const INLINE_RETRIES_A_CRASH: &str = r#"{"timeout_ms": 30000, "cancel_grace_ms": 1000, "retry_policy":{"max_retries":1,"intervals_seconds":[1],"backoff_strategy":"fixed","jitter":false,"max_delay_seconds":null,"retry_for":["ATTEMPT_CRASHED_ITS_CHILD_PROCESS"]}}"#;

/// The stored options of the inline task with no retry policy.
const INLINE_WITHOUT_RETRY: &str = r#"{"timeout_ms": 30000, "cancel_grace_ms": 1000}"#;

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
                 FROM horsies.horsies_task_run_superseded_attempts s \
                 JOIN horsies.horsies_task_runs r ON r.id = s.task_run_id \
                 WHERE r.workflow_run_id = $1 AND s.ended_by = 2 \
                 UNION ALL \
                 SELECT e.ended_how, e.error_code_id, e.exit_kind, e.exit_value, e.worker_id, \
                        e.claim_generation, e.claimed_at, e.began_at \
                 FROM horsies.horsies_task_run_ends e \
                 JOIN horsies.horsies_task_runs r ON r.id = e.task_run_id \
                 WHERE r.workflow_run_id = $1 AND e.ended_by = 2) \
             SELECT a.ended_how, c.code, a.exit_kind, a.exit_value, a.worker_id, \
                    a.claim_generation, a.claimed_at <= a.began_at \
             FROM a LEFT JOIN horsies.horsies_error_codes c ON c.error_code_id = a.error_code_id",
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
            "SELECT worker_id, wake_up_generation FROM horsies.horsies_workflow_run_wake_ups \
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
            "SELECT worker_id FROM horsies.horsies_workers WHERE dead_at IS NULL",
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
             FROM horsies.horsies_workflow_run_wake_ups WHERE workflow_run_id = $1 AND ended_how = $2",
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
const BLOCKING_TIMEOUT_OF_THIRTY_SECONDS: &str = r#"{"timeout_ms": 30000}"#;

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
    let input = json!({ "ms": BLOCKING_PAST_EVERY_BOUND_MS }).to_string();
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
        assert_eq!(record.ended_how, Some(seat_end.to_db_code()), "{code}");
        assert_eq!(record.error_code.as_deref(), Some(code));
        assert_eq!(
            (record.exit_kind, record.exit_value),
            (Some(1), Some(9)),
            "{code}"
        );
        let began = record.began_at.expect("the attempt began");
        let held = (record.ended_at - began)
            .to_std()
            .expect("ended after it began");
        assert!(
            held < Duration::from_millis(BLOCKING_PAST_EVERY_BOUND_MS / 2),
            "{code}: the kill ended the body: {held:?}"
        );
    }
    let (_stopped, children) = worker.stop().await;
    assert!(children >= 2, "the killed child was replaced");
}

/// The wake-up time limit of the stuck wake-up test, well below the 60 s
/// default (test configuration only): the worker's bound of the report of
/// a wake-up starts with it.
const STUCK_TEST_WAKE_UP_TIME_LIMIT_MS: u64 = 3_000;

/// The wake-up time slice of the stuck wake-up test: the shortest that the
/// manifest takes, below the time limit.
const STUCK_TEST_WAKE_UP_TIME_SLICE_MS: u64 = 1_000;

/// The wake-up linger of the stuck wake-up test: none, so the time limit
/// passes the time slice and the linger.
const STUCK_TEST_WAKE_UP_LINGER_MS: u64 = 0;

/// The stored options of the neighbour of the stuck wake-up: a timeout of
/// two minutes, past the worker's bound of the report of the stuck wake-up
/// (its time limit, its cancel grace and the report margin) and the drain
/// time, so the neighbour still has time left at the kill.
const NEIGHBOUR_TIMEOUT_OF_TWO_MINUTES: &str = r#"{"timeout_ms": 120000}"#;

/// The pause of the bodies of the stuck wake-up test: past every bound of
/// the test, so only the kill of their child ends them.
const PAUSE_PAST_THE_STUCK_TEST_MS: u64 = 300_000;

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
    let total_ms = STUCK_TEST_WAKE_UP_TIME_LIMIT_MS
        + crate::workflow_engine::wake_up::DEFAULT_WAKE_UP_CANCEL_GRACE_MS
        + super::wake_up_seat_tests::SHARED_MAX_DRAIN_TIME_MS;
    Duration::from_millis(total_ms).saturating_sub(CLOCK_TOLERANCE)
}

/// The definitions of the stuck wake-up test: the blocking neighbour task
/// with its two-minute timeout, and the stuck-once function, both on shared
/// thread seats.
fn stuck_wake_up_definitions(
    tasks: &[(&str, ExecutionMode)],
) -> crate::worker::from_manifest::AppDefinitions {
    let workflows = vec![Workflow {
        name: STUCK_ONCE_FLOW,
        form: WorkflowForm::DurableFunction,
        mode: ExecutionMode::SharedThread,
        steps: Vec::new(),
    }];
    let mut definitions = app_definitions(tasks, workflows);
    for task in &mut definitions.tasks {
        task.options =
            TaskOptionsSpec::from_encoded(NEIGHBOUR_TIMEOUT_OF_TWO_MINUTES.as_bytes().to_vec());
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
    definitions: crate::worker::from_manifest::AppDefinitions,
) -> RunningWorker {
    let command = core_test_child_command(pid_directory.path());
    let children = Children {
        isolated: 1,
        shared_async: 0,
        shared_thread: 1,
    };
    let mut document = manifest_document_of(database.url(), &command, &children, tasks);
    document["recovery"]["wake_up_time_limit_ms"] = json!(STUCK_TEST_WAKE_UP_TIME_LIMIT_MS);
    document["recovery"]["wake_up_time_slice_ms"] = json!(STUCK_TEST_WAKE_UP_TIME_SLICE_MS);
    document["recovery"]["wake_up_linger_ms"] = json!(STUCK_TEST_WAKE_UP_LINGER_MS);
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
             FROM horsies.horsies_workflow_run_wake_ups WHERE workflow_run_id = $1 AND ended_how = $2",
            &[&run, &seat_end.to_db_code()],
        )
        .await
        .expect("the record of the seat end");
    (row.get(0), row.get(1), row.get(2), (row.get(3), row.get(4)))
}

/// The crash count and the placement of the wake-ups of `run`.
async fn crash_count_and_placement(database: &TestDatabase, run: Uuid) -> (i16, i16) {
    let row = database
        .client()
        .query_one(
            "SELECT wake_up_crash_count, wake_up_placement FROM horsies.horsies_workflow_runs \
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
    let definitions = stuck_wake_up_definitions(&tasks);
    let worker = stuck_wake_up_worker(&database, &pid_directory, &tasks, definitions);
    let task_class = registered_class(&database).await;
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let pause = json!({ "ms": PAUSE_PAST_THE_STUCK_TEST_MS }).to_string();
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
    let input = json!({ "ms": PAUSE_PAST_THE_STUCK_TEST_MS, "stuck_flag": flag }).to_string();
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
        held < Duration::from_millis(PAUSE_PAST_THE_STUCK_TEST_MS / 2),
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
        Some(SeatEndCode::KilledAsNeighbourOfStuckOccupant.to_db_code())
    );
    assert_eq!(
        (neighbour_end.exit_kind, neighbour_end.exit_value),
        (Some(1), Some(9))
    );
}
