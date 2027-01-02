//! Live test of concurrent wake-up begins in a single claim turn.
//!
//! Three runs are due together on a paused queue while another session locks one
//! run. The two free runs must complete while the locked run's begin still waits
//! for the lock (before the lock is released and before the locked entry's
//! `due_at` moves).

use std::time::{Duration, Instant};

use perennial::{BatchStartOutcome, Client, CommandOutcome, DurableRunRef, NoError, WaitAnswer};
use perennial_e2e::harness::{
    Scenario, WorkerExit, live_worker_id, producer, wait_until, when_range_open,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::programs::begins_at_once::{self as program, Done, QUEUE, RunIn};
use perennial_e2e::run_lock::run_uuid;
use perennial_e2e::selection::{Mode, Program, Selection};
use tokio_postgres::Client as PgClient;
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
    b.pid AS blocked_pid,
    b.query_start::text AS blocked_start,
    (SELECT due_at::text FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $2) AS locked_due_at,
    (SELECT state::int FROM perennial.perennial_workflow_runs WHERE id = $2) AS locked_state,
    (SELECT state::int FROM perennial.perennial_workflow_runs WHERE id = $3) AS free1_state,
    (SELECT state::int FROM perennial.perennial_workflow_runs WHERE id = $4) AS free2_state
FROM (SELECT 1) AS _
LEFT JOIN LATERAL (
    SELECT a.pid, a.query_start
    FROM pg_stat_activity a
    WHERE a.wait_event_type = 'Lock'
      AND a.wait_event = 'advisory'
      AND $1 = ANY(pg_blocking_pids(a.pid))
    ORDER BY a.query_start, a.pid
    LIMIT 1
) AS b ON true
";

type RunRef = DurableRunRef<RunIn, Done, NoError>;

async fn wait_completed(app: &Client, run: &RunRef, key: &str) {
    match app.wait(run, STEP_BOUND).await {
        Ok(WaitAnswer::Completed(done)) => assert_eq!(done.key, key),
        other => panic!("{key}: expected Completed, got {other:?}"),
    }
}

async fn start_batch_runs(app: &Client, keys: [&str; 3]) -> [RunRef; 3] {
    let batch = match when_range_open(async || {
        app.start_batch(vec![
            program::quick_call(keys[0]),
            program::quick_call(keys[1]),
            program::quick_call(keys[2]),
        ])
        .await
    })
    .await
    {
        BatchStartOutcome::BatchStarted(batch) => batch,
        other => panic!("start batch: {other:?}"),
    };
    assert_eq!(batch.answers.len(), 3, "{batch:?}");
    [
        batch.answers[0].run.clone(),
        batch.answers[1].run.clone(),
        batch.answers[2].run.clone(),
    ]
}

async fn warm_three_runs(app: &Client) {
    let keys = ["warmup1", "warmup2", "warmup3"];
    let runs = start_batch_runs(app, keys).await;
    for (run, key) in runs.iter().zip(keys) {
        wait_completed(app, run, key).await;
    }
}

async fn wait_all_queued(probe: &PgClient, run_ids: &[Uuid; 3]) {
    let slice: &[Uuid] = run_ids;
    wait_until(
        async || {
            let row = probe
                .query_one(
                    "SELECT count(*)::bigint FROM perennial.perennial_wake_up_queue \
                     WHERE workflow_run_id = ANY($1) AND state = $2",
                    &[&slice, &(WAITING_QUEUE_STATE as i16)],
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

async fn read_due_at(probe: &PgClient, locked_id: Uuid) -> String {
    probe
        .query_one(
            "SELECT due_at::text FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
            &[&locked_id],
        )
        .await
        .expect("read locked due_at")
        .get(0)
}

async fn take_run_lock(url: &str, locked_id: Uuid) -> (PgClient, i32) {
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

async fn await_free_runs_while_locked(
    probe: &PgClient,
    holder_pid: i32,
    initial_due_at: &str,
    run_ids: &[Uuid; 3],
) {
    let [locked_id, free1_id, free2_id] = *run_ids;
    let deadline = Instant::now() + LOCK_OBSERVE_BOUND;
    let mut first_blocked: Option<(i32, String)> = None;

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
        let blocked: Option<(i32, String)> = match (
            row.get::<_, Option<i32>>(1),
            row.get::<_, Option<String>>(2),
        ) {
            (Some(pid), Some(start)) => Some((pid, start)),
            _ => None,
        };
        let locked_due_at: Option<String> = row.get(3);
        let states = (
            row.get::<_, Option<i32>>(4),
            row.get::<_, Option<i32>>(5),
            row.get::<_, Option<i32>>(6),
        );
        assert_eq!(
            locked_due_at.as_deref(),
            Some(initial_due_at),
            "locked run was given back and re-scheduled ({initial_due_at} -> {locked_due_at:?}); states = {states:?}"
        );
        if let Some(current) = blocked {
            first_blocked.get_or_insert_with(|| current.clone());
            if states.1 == Some(COMPLETED_STATE) && states.2 == Some(COMPLETED_STATE) {
                assert_ne!(
                    states.0,
                    Some(COMPLETED_STATE),
                    "locked run completed while lock was held"
                );
                assert_eq!(
                    Some(&current),
                    first_blocked.as_ref(),
                    "first blocked begin ended early"
                );
                return;
            }
            assert_eq!(
                Some(&current),
                first_blocked.as_ref(),
                "locked begin ended before both free runs completed; states = {states:?}"
            );
        } else if first_blocked.is_some() {
            panic!(
                "locked begin {first_blocked:?} left pg_stat_activity before both free runs completed; states = {states:?}"
            );
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
    panic!(
        "did not observe both free runs complete while the locked begin waited; first_blocked={first_blocked:?}"
    );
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
    warm_three_runs(&app).await;
    let probe = ledger::connect(&url).await.expect("probe connects");
    let pause = app
        .queues()
        .pause(QUEUE.name(), "hold three runs together")
        .await;
    assert!(matches!(pause, CommandOutcome::Applied { .. }), "{pause:?}");
    let [locked_run, free1_run, free2_run] =
        start_batch_runs(&app, ["locked", "free1", "free2"]).await;
    let run_ids = [
        run_uuid(&locked_run),
        run_uuid(&free1_run),
        run_uuid(&free2_run),
    ];
    wait_all_queued(&probe, &run_ids).await;
    let initial_due_at = read_due_at(&probe, run_ids[0]).await;
    let (holder, holder_pid) = take_run_lock(&url, run_ids[0]).await;
    let resume = app
        .queues()
        .resume(QUEUE.name(), "release three runs together")
        .await;
    assert!(
        matches!(resume, CommandOutcome::Applied { .. }),
        "{resume:?}"
    );
    await_free_runs_while_locked(&probe, holder_pid, &initial_due_at, &run_ids).await;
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
