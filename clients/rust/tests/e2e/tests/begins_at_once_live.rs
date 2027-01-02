//! Live test of concurrent wake-up begins in a single claim turn.
//!
//! Three runs are due together on a paused queue while another session locks one
//! run. The two free runs must complete while the locked run's begin still waits
//! for the lock (before the lock is released and before the begin's 1 s lock
//! wait ends).

use std::time::{Duration, Instant};

use perennial::{
    BatchStartOutcome, Client, CommandOutcome, DurableRunRef, NoError, StartOutcome, WaitAnswer,
};
use perennial_e2e::harness::{
    Scenario, WorkerExit, live_worker_id, producer, wait_until, when_range_open,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::programs::begins_at_once::{self as program, Done, QUEUE, RunIn};
use perennial_e2e::run_lock::run_uuid;
use perennial_e2e::selection::{Mode, Program, Selection};
use uuid::Uuid;

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const CLEAN_EXIT: i32 = 0;
const COMPLETED_STATE: i32 = 7;
const WAITING_QUEUE_STATE: i32 = 1;
const POLL_INTERVAL: Duration = Duration::from_millis(5);
const LOCK_OBSERVE_BOUND: Duration = Duration::from_secs(15);

const STAND_IDLE: &str = "BEGIN; SET LOCAL idle_in_transaction_session_timeout = '0'";
const TAKE_THE_LOCK: &str =
    "SELECT pg_advisory_xact_lock(1213354823, perennial.perennial_workflow_run_lock_key($1))";
const HOLDS_THE_LOCK: &str =
    "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND locktype = 'advisory' AND granted)";

const SNAPSHOT_SQL: &str = "
SELECT
    EXISTS (
        SELECT 1 FROM pg_locks
        WHERE pid = $1 AND locktype = 'advisory' AND granted
    ) AS holder_holds,
    (
        SELECT a.pid FROM pg_stat_activity a
        WHERE a.wait_event_type = 'Lock'
          AND a.wait_event = 'advisory'
          AND $1 = ANY(pg_blocking_pids(a.pid))
        ORDER BY a.query_start, a.pid
        LIMIT 1
    ) AS blocked_pid,
    (
        SELECT a.query_start::text FROM pg_stat_activity a
        WHERE a.wait_event_type = 'Lock'
          AND a.wait_event = 'advisory'
          AND $1 = ANY(pg_blocking_pids(a.pid))
        ORDER BY a.query_start, a.pid
        LIMIT 1
    ) AS blocked_start,
    (SELECT state::int FROM perennial.perennial_workflow_runs WHERE id = $2) AS locked_state,
    (SELECT state::int FROM perennial.perennial_workflow_runs WHERE id = $3) AS free1_state,
    (SELECT state::int FROM perennial.perennial_workflow_runs WHERE id = $4) AS free2_state
";

type RunRef = DurableRunRef<RunIn, Done, NoError>;

async fn wait_completed(app: &Client, run: &RunRef, key: &str) {
    match app.wait(run, STEP_BOUND).await {
        Ok(WaitAnswer::Completed(done)) => assert_eq!(done.key, key),
        other => panic!("{key}: expected Completed, got {other:?}"),
    }
}

async fn wait_all_queued(url: &str, run_ids: &[Uuid]) {
    let conn = ledger::connect(url).await.expect("probe connects");
    wait_until(
        async || {
            let row = conn
                .query_one(
                    "SELECT count(*)::bigint FROM perennial.perennial_wake_up_queue \
                     WHERE workflow_run_id = ANY($1) AND state = $2",
                    &[&run_ids, &(WAITING_QUEUE_STATE as i16)],
                )
                .await
                .expect("count waiting wake-ups");
            let count: i64 = row.get(0);
            (count == run_ids.len() as i64).then_some(())
        },
        STEP_BOUND,
        "all three wake-ups waiting on the paused queue",
    )
    .await;
}

async fn await_free_runs_while_locked(
    url: &str,
    holder_pid: i32,
    locked_id: Uuid,
    free1_id: Uuid,
    free2_id: Uuid,
) {
    let probe = ledger::connect(url).await.expect("snapshot probe connects");
    let deadline = Instant::now() + LOCK_OBSERVE_BOUND;
    let mut first_blocked: Option<(i32, String)> = None;
    let mut last_states = (None::<i32>, None::<i32>, None::<i32>);

    while Instant::now() < deadline {
        let row = probe
            .query_one(
                SNAPSHOT_SQL,
                &[&holder_pid, &locked_id, &free1_id, &free2_id],
            )
            .await
            .expect("read snapshot");
        let holder_holds: bool = row.get(0);
        assert!(
            holder_holds,
            "the test lost the advisory lock on pid {holder_pid}"
        );
        let blocked_pid: Option<i32> = row.get(1);
        let blocked_start: Option<String> = row.get(2);
        let locked_state: Option<i32> = row.get(3);
        let free1_state: Option<i32> = row.get(4);
        let free2_state: Option<i32> = row.get(5);
        last_states = (locked_state, free1_state, free2_state);

        if let (Some(pid), Some(start)) = (blocked_pid, blocked_start) {
            let current = (pid, start);
            if first_blocked.is_none() {
                first_blocked = Some(current.clone());
            }
            if free1_state == Some(COMPLETED_STATE) && free2_state == Some(COMPLETED_STATE) {
                assert_ne!(
                    locked_state,
                    Some(COMPLETED_STATE),
                    "locked run completed while lock was held"
                );
                assert_eq!(
                    Some(&current),
                    first_blocked.as_ref(),
                    "the first blocked begin {first_blocked:?} ended before both free runs completed; now waiting is {current:?}"
                );
                return;
            }
            if Some(&current) != first_blocked.as_ref() {
                panic!(
                    "the locked begin {first_blocked:?} ended before both free runs completed; \
                     states (locked, free1, free2) = {last_states:?}"
                );
            }
        } else if first_blocked.is_some() {
            panic!(
                "the locked begin {first_blocked:?} left pg_stat_activity before both free runs completed; \
                 states (locked, free1, free2) = {last_states:?}"
            );
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }

    panic!(
        "did not observe both free runs complete while the locked begin waited; \
         first_blocked={first_blocked:?}, states (locked, free1, free2) = {last_states:?}"
    );
}

async fn take_run_lock(url: &str, locked_id: Uuid) -> (tokio_postgres::Client, i32) {
    let holder = ledger::connect(url).await.expect("holder connects");
    holder
        .batch_execute(STAND_IDLE)
        .await
        .expect("begin idle-safe transaction");
    let holder_pid: i32 = holder
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .expect("holder pid")
        .get(0);
    let _locked = holder
        .execute(TAKE_THE_LOCK, &[&locked_id])
        .await
        .expect("take run lock");
    let held: bool = holder
        .query_one(HOLDS_THE_LOCK, &[&holder_pid])
        .await
        .expect("verify lock held")
        .get(0);
    assert!(held, "holder {holder_pid} did not take the lock");
    (holder, holder_pid)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_free_runs_complete_while_a_locked_run_waits_in_its_begin() {
    let mut scenario = Scenario::start(WORKER, "begins_once_locked")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(program::definitions(), &url).expect("the producer");
    let selection = Selection::standard(Program::BeginsAtOnce, Mode::SharedAsync);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;

    let warmup =
        match when_range_open(async || app.start(program::quick_call("warmup")).await).await {
            StartOutcome::Started(started) => started.run,
            other => panic!("start warmup: {other:?}"),
        };
    wait_completed(&app, &warmup, "warmup").await;

    let pause = app
        .queues()
        .pause(QUEUE.name(), "hold three runs together")
        .await;
    assert!(matches!(pause, CommandOutcome::Applied { .. }), "{pause:?}");

    let batch = match app
        .start_batch(vec![
            program::quick_call("locked"),
            program::quick_call("free1"),
            program::quick_call("free2"),
        ])
        .await
    {
        BatchStartOutcome::BatchStarted(batch) => batch,
        other => panic!("start batch: {other:?}"),
    };
    assert_eq!(batch.answers.len(), 3, "{batch:?}");
    let (locked_run, free1_run, free2_run) = (
        batch.answers[0].run.clone(),
        batch.answers[1].run.clone(),
        batch.answers[2].run.clone(),
    );
    let (locked_id, free1_id, free2_id) = (
        run_uuid(&locked_run),
        run_uuid(&free1_run),
        run_uuid(&free2_run),
    );
    wait_all_queued(&url, &[locked_id, free1_id, free2_id]).await;

    let (holder, holder_pid) = take_run_lock(&url, locked_id).await;
    let resume = app
        .queues()
        .resume(QUEUE.name(), "release three runs together")
        .await;
    assert!(
        matches!(resume, CommandOutcome::Applied { .. }),
        "{resume:?}"
    );

    await_free_runs_while_locked(&url, holder_pid, locked_id, free1_id, free2_id).await;
    holder
        .batch_execute("ROLLBACK")
        .await
        .expect("release lock");
    drop(holder);

    wait_completed(&app, &locked_run, "locked").await;
    let exit = scenario
        .workers
        .get(worker)
        .terminate()
        .expect("worker stops");
    assert_eq!(exit, WorkerExit::Code(CLEAN_EXIT));
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
