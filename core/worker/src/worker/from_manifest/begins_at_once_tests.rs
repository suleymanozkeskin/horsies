//! Live tests of a serving worker whose wake-up claim turn begins its claimed
//! runs at once and hands each wake-up to a child as soon as its begin answers:
//! - two free runs complete while a third run claimed with them stays locked;
//! - the TCP fault proxy cuts one of three begins, the fault fires, and every
//!   run completes once;
//! - the TCP fault proxy drops one begin answer after commit, the fault fires,
//!   reconcile finds it, and every run completes once with no step run twice.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde_json::json;
use tokio_postgres::Client;
use uuid::Uuid;

use super::serve_tests::{assert_stopped_clean, RunningWorker};
use super::test_child::{core_test_child_command, LEAF_FLOW, LINGER_FLOW, PAUSE_TASK};
use super::tests::END_WAIT;
use super::wake_up_seat_tests::{app_definitions, manifest_document_of, Children, Workflow};
use super::wake_up_tests::{ended_workflow_run, start_when_open, wake_up_records, workflow_class};
use perennial_core_model::catalog::{SeatEndCode, WorkflowRunState};
use perennial_core_model::core::declarations::{WaitTarget, WorkflowForm};
use perennial_core_model::core::defaults::LOCK_NS_WORKFLOW_RUN;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::test_support::fault_proxy::{TaskFaultProxy, WireFaultRule};
use perennial_core_store::test_support::TestDatabase;

/// Parent pool size giving 6 concurrent wake-up begin places.
const WORKER_POOL_SIZE: u32 = 10;

/// Step pause short enough that every run finishes promptly in its first wake-up.
const SHORT_STEP_INPUT: &[u8] = br#"{"micros": 1000}"#;

/// Bound below the 60 s claim lease so recovery proves reconcile ran.
const RECOVERED_WITHIN: Duration = Duration::from_secs(30);

/// Tight poll interval for observing free runs complete while a sibling begin
/// is still waiting inside PostgreSQL's 1 s lock timeout.
const LOCK_SNAPSHOT_POLL: Duration = Duration::from_millis(10);

/// Wire suffix of `DataRow` returned by `perennial_begin_wake_up`: low byte of
/// the 16-column count (`0x10`), column 0 length 5, and text `"BEGUN"`. Starts
/// at `0x10` rather than `0x00` so the proxy never holds back a trailing zero
/// byte of another server message as a partial prefix.
const BEGIN_BEGUN_DATA_ROW: &[u8] = b"\x10\x00\x00\x00\x05BEGUN";

fn shared_worker(
    url: &str,
    pids: &TestDir,
    tasks: &[(&str, ExecutionMode)],
    workflows: Vec<Workflow>,
) -> RunningWorker {
    let children = Children {
        isolated: 0,
        shared_async: 2,
        shared_thread: 0,
    };
    let command = core_test_child_command(pids.path());
    let mut document = manifest_document_of(url, &command, &children, tasks);
    document["profiles"]["one_isolated"]["pool"]["max_size"] =
        json!({"kind": "CONNECTIONS", "connections": WORKER_POOL_SIZE});
    RunningWorker::start(parsed(&document), app_definitions(tasks, workflows))
}

fn leaf_app() -> (Vec<(&'static str, ExecutionMode)>, Vec<Workflow>) {
    (
        Vec::new(),
        vec![Workflow {
            name: LEAF_FLOW,
            form: WorkflowForm::DurableFunction,
            mode: ExecutionMode::SharedAsync,
            steps: Vec::new(),
        }],
    )
}

fn linger_app() -> (Vec<(&'static str, ExecutionMode)>, Vec<Workflow>) {
    (
        vec![(PAUSE_TASK, ExecutionMode::SharedAsync)],
        vec![Workflow {
            name: LINGER_FLOW,
            form: WorkflowForm::DurableFunction,
            mode: ExecutionMode::SharedAsync,
            steps: vec![WaitTarget::Task(PAUSE_TASK.to_owned())],
        }],
    )
}

/// Registers definitions and opens partitions by booting a setup worker,
/// running one warm-up run so the worker reaches serving state, and stopping
/// it cleanly. The caller can then insert due runs before the tested worker
/// runs its first claim turn.
async fn prepare_database(
    database: &TestDatabase,
    tasks: &[(&str, ExecutionMode)],
    workflows: Vec<Workflow>,
    warm_up_flow: &str,
    warm_up_input: &[u8],
) -> i16 {
    let pids = TestDir::new();
    let setup = shared_worker(database.url(), &pids, tasks, workflows);
    let class = workflow_class(database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let warm_up = start_when_open(&pool, warm_up_flow, class, warm_up_input).await;
    let done = ended_workflow_run(&pool, warm_up).await;
    assert_eq!(done.run.state, WorkflowRunState::Completed);
    pool.close();
    let stopped = setup.stop().await;
    assert_stopped_clean(&stopped);
    class
}

fn begin_bind_needle(run: Uuid, class_id: i16) -> &'static [u8] {
    let mut bytes = Vec::with_capacity(26);
    bytes.extend_from_slice(run.as_bytes());
    bytes.extend_from_slice(&2_i32.to_be_bytes());
    bytes.extend_from_slice(&class_id.to_be_bytes());
    bytes.extend_from_slice(&4_i32.to_be_bytes());
    Box::leak(bytes.into_boxed_slice())
}

async fn hold_run_lock(database: &TestDatabase, run: Uuid) -> (Client, i32) {
    let holder = database.connect().await;
    let holder_pid: i32 = holder
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .expect("read holder backend pid")
        .get(0);
    holder.batch_execute("BEGIN").await.expect("begin");
    let _held = holder
        .execute(
            "SELECT pg_advisory_xact_lock($1, perennial.perennial_workflow_run_lock_key($2))",
            &[&LOCK_NS_WORKFLOW_RUN, &run],
        )
        .await
        .expect("hold run lock");
    (holder, holder_pid)
}

#[derive(Debug)]
struct LockedTurnSnapshot {
    locked_state: i16,
    free_a_state: i16,
    free_b_state: i16,
    locked_queue_state: i16,
    due_at_unchanged: bool,
    begin_waiting_on_holder: bool,
}

async fn locked_turn_snapshot(
    probe: &Client,
    locked: Uuid,
    free_a: Uuid,
    free_b: Uuid,
    initial_due_at: DateTime<Utc>,
    holder_pid: i32,
) -> LockedTurnSnapshot {
    let row = probe
        .query_one(
            "SELECT \
                (SELECT state FROM perennial.perennial_workflow_runs WHERE id = $1), \
                (SELECT state FROM perennial.perennial_workflow_runs WHERE id = $2), \
                (SELECT state FROM perennial.perennial_workflow_runs WHERE id = $3), \
                q.state, \
                q.due_at = $4, \
                blocked.pid IS NOT NULL \
             FROM perennial.perennial_wake_up_queue q \
             LEFT JOIN LATERAL ( \
                 SELECT a.pid \
                 FROM pg_stat_activity a \
                 WHERE a.datname = current_database() \
                   AND a.pid <> $5 \
                   AND a.state = 'active' \
                   AND a.query LIKE '%perennial_begin_wake_up%' \
                   AND $5 = ANY(pg_blocking_pids(a.pid)) \
                 LIMIT 1 \
             ) blocked ON true \
             WHERE q.workflow_run_id = $1",
            &[&locked, &free_a, &free_b, &initial_due_at, &holder_pid],
        )
        .await
        .expect("read locked turn snapshot");
    LockedTurnSnapshot {
        locked_state: row.get(0),
        free_a_state: row.get(1),
        free_b_state: row.get(2),
        locked_queue_state: row.get(3),
        due_at_unchanged: row.get(4),
        begin_waiting_on_holder: row.get(5),
    }
}

async fn wait_for_free_runs_snapshot(
    probe: &Client,
    locked: Uuid,
    free_a: Uuid,
    free_b: Uuid,
    initial_due_at: DateTime<Utc>,
    holder_pid: i32,
) -> LockedTurnSnapshot {
    let completed = WorkflowRunState::Completed.to_db_code();
    let deadline = Instant::now() + END_WAIT;
    loop {
        let snapshot =
            locked_turn_snapshot(probe, locked, free_a, free_b, initial_due_at, holder_pid).await;
        if snapshot.free_a_state == completed && snapshot.free_b_state == completed {
            return snapshot;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for both free runs to complete before unlock: {snapshot:?}"
        );
        tokio::time::sleep(LOCK_SNAPSHOT_POLL).await;
    }
}

async fn assert_single_step_ran_once(database: &TestDatabase, run: Uuid) {
    let client = database.client();
    let steps: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("count steps")
        .get(0);
    assert_eq!(steps, 1, "run {run} recorded exactly one step");
    let rows = client
        .query(
            "SELECT e.final_attempt, e.claims \
             FROM perennial.perennial_task_runs t \
             JOIN perennial.perennial_task_run_ends e ON e.task_run_id = t.id \
             WHERE t.workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read step task run end");
    assert_eq!(rows.len(), 1, "run {run} started one step task run");
    let final_attempt: Option<i16> = rows[0].get(0);
    let claims: Option<i16> = rows[0].get(1);
    assert_eq!(
        (final_attempt, claims),
        (Some(1), Some(1)),
        "step of run {run} ran once"
    );
}

fn clone_app(
    app: &(Vec<(&'static str, ExecutionMode)>, Vec<Workflow>),
) -> (Vec<(&'static str, ExecutionMode)>, Vec<Workflow>) {
    let workflows = app
        .1
        .iter()
        .map(|wf| Workflow {
            name: wf.name,
            form: wf.form,
            mode: wf.mode,
            steps: wf.steps.clone(),
        })
        .collect();
    (app.0.clone(), workflows)
}

/// Three runs become due together, with the first held locked by another
/// session. The two free runs complete while the lock is still held; after the
/// lock is released, the third run completes too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_free_runs_complete_while_a_third_run_claimed_with_them_stays_locked() {
    let database = TestDatabase::create_empty().await;
    let app = leaf_app();
    let (tasks, workflows) = clone_app(&app);
    let class = prepare_database(&database, &tasks, workflows, LEAF_FLOW, b"{}").await;
    let pool = session_core_pool_for_test_url(database.url(), 2);

    let locked = start_when_open(&pool, LEAF_FLOW, class, b"{}").await;
    let free_a = start_when_open(&pool, LEAF_FLOW, class, b"{}").await;
    let free_b = start_when_open(&pool, LEAF_FLOW, class, b"{}").await;
    let initial_due_at: DateTime<Utc> = database
        .client()
        .query_one(
            "UPDATE perennial.perennial_wake_up_queue \
             SET due_at = perennial.perennial_now() - interval '1 minute' \
             WHERE workflow_run_id = $1 \
             RETURNING due_at",
            &[&locked],
        )
        .await
        .expect("order locked run first")
        .get(0);

    let (holder, holder_pid) = hold_run_lock(&database, locked).await;
    let probe = database.connect().await;
    let pids = TestDir::new();
    let (tasks, workflows) = clone_app(&app);
    let worker = shared_worker(database.url(), &pids, &tasks, workflows);

    let completed = WorkflowRunState::Completed.to_db_code();
    let snapshot =
        wait_for_free_runs_snapshot(&probe, locked, free_a, free_b, initial_due_at, holder_pid)
            .await;
    assert_eq!(
        snapshot.locked_queue_state, 2,
        "locked run stayed claimed: {snapshot:?}"
    );
    assert!(
        snapshot.due_at_unchanged,
        "locked run kept its initial due_at (not given back and re-claimed): {snapshot:?}"
    );
    assert!(
        snapshot.begin_waiting_on_holder,
        "locked begin was still waiting on holder_pid in pg_stat_activity when both free runs completed: {snapshot:?}"
    );
    assert_ne!(
        snapshot.locked_state, completed,
        "locked run stayed open while its lock was held: {snapshot:?}"
    );

    holder.batch_execute("ROLLBACK").await.expect("unlock run");
    let third = ended_workflow_run(&pool, locked).await;
    assert_eq!(third.run.state, WorkflowRunState::Completed);

    pool.close();
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    database.drop().await;
}

/// Three runs become due together; the TCP proxy cuts one of their three begins
/// before it reaches PostgreSQL. The fault fires, reconcile recovers the cut
/// claim, and all three runs complete once with each step run once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn proxy_cut_of_one_of_three_begins_completes_each_run_once() {
    let database = TestDatabase::create_empty().await;
    let app = linger_app();
    let (tasks, workflows) = clone_app(&app);
    let class = prepare_database(&database, &tasks, workflows, LINGER_FLOW, SHORT_STEP_INPUT).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);

    let mut runs = Vec::with_capacity(3);
    for _ in 0..3 {
        runs.push(start_when_open(&pool, LINGER_FLOW, class, SHORT_STEP_INPUT).await);
    }
    let proxy = TaskFaultProxy::start_for_url(database.url()).await;
    proxy.arm(WireFaultRule::ResetBeforeNextMessageContaining(
        begin_bind_needle(runs[1], class),
    ));
    let pids = TestDir::new();
    let (tasks, workflows) = clone_app(&app);
    let worker = shared_worker(
        &proxy.plaintext_url_for(database.url()),
        &pids,
        &tasks,
        workflows,
    );

    for &run in &runs {
        let detail = tokio::time::timeout(RECOVERED_WITHIN, ended_workflow_run(&pool, run))
            .await
            .expect("run completes within recovery bound");
        assert_eq!(detail.run.state, WorkflowRunState::Completed);
        assert_single_step_ran_once(&database, run).await;
        let records = wake_up_records(&database, run).await;
        assert!(
            records
                .iter()
                .all(|(ended_how, _)| *ended_how != SeatEndCode::NotHeldByWorker),
            "cut happened before commit for {run}: {records:?}"
        );
    }
    assert_eq!(
        proxy.intercepted_before_commits(),
        1,
        "proxy cut fired once"
    );

    pool.close();
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    drop(proxy);
    database.drop().await;
}

/// Three runs become due together; the TCP proxy drops one begin answer after
/// PostgreSQL committed it. The fault fires, reconcile finds the unheld begun
/// wake-up, and all three runs complete once with no step run twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn proxy_lost_answer_after_begin_commit_reconciles_and_runs_no_step_twice() {
    let database = TestDatabase::create_empty().await;
    let app = linger_app();
    let (tasks, workflows) = clone_app(&app);
    let class = prepare_database(&database, &tasks, workflows, LINGER_FLOW, SHORT_STEP_INPUT).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);

    let mut runs = Vec::with_capacity(3);
    for _ in 0..3 {
        runs.push(start_when_open(&pool, LINGER_FLOW, class, SHORT_STEP_INPUT).await);
    }
    let proxy = TaskFaultProxy::start_for_url(database.url()).await;
    proxy.arm(WireFaultRule::ResetOnNextReplyContaining(
        BEGIN_BEGUN_DATA_ROW,
    ));
    let pids = TestDir::new();
    let (tasks, workflows) = clone_app(&app);
    let worker = shared_worker(
        &proxy.plaintext_url_for(database.url()),
        &pids,
        &tasks,
        workflows,
    );

    let mut reconciled_begun_runs = 0_usize;
    for &run in &runs {
        let detail = tokio::time::timeout(RECOVERED_WITHIN, ended_workflow_run(&pool, run))
            .await
            .expect("run completes within recovery bound");
        assert_eq!(detail.run.state, WorkflowRunState::Completed);
        assert_single_step_ran_once(&database, run).await;
        let records = wake_up_records(&database, run).await;
        if records
            .iter()
            .any(|(ended_how, _)| *ended_how == SeatEndCode::NotHeldByWorker)
        {
            reconciled_begun_runs += 1;
        }
    }
    assert_eq!(
        proxy.intercepted_commit_replies(),
        1,
        "proxy lost-answer fault fired once"
    );
    assert_eq!(
        reconciled_begun_runs, 1,
        "reconcile found the one begin whose commit answer was dropped"
    );

    pool.close();
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    drop(proxy);
    database.drop().await;
}
