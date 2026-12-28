//! Scenario SCH-02 (schedules): fire transaction atomicity across a worker kill, and due-fire detection by the
//! database clock.

use std::collections::BTreeSet;
use std::time::Duration;

use chrono::Utc;
use perennial::{
    CommandOutcome, RunId, TaskRunId, TestRuntime, TestSettings, WaitAnswer,
    sets::TestRuntimeReason,
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until};
use perennial_e2e::invariants;
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::programs::sch_fire::{self as program, DAILY_EVERY};
use perennial_e2e::sch_helpers::{FiredFire, fires_of, wait_fires};
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const FIRE_LOCK_BOUND: Duration = Duration::from_secs(30);

fn task_run(fire: &FiredFire) -> TaskRunId {
    match &fire.run_id {
        RunId::Task(id) => id.clone(),
        RunId::Workflow(id) => panic!("a fire of a task schedule made a workflow run: {id}"),
    }
}

/// The task runs in the database, and the fires that the schedule states count.
async fn runs_and_counted_fires(url: &str) -> (i64, i64) {
    let connection = ledger::connect(url).await.expect("a test connection");
    let row = connection
        .query_one(
            "SELECT (SELECT count(*) FROM perennial.perennial_task_runs), \
                    (SELECT sum(fire_count) FROM perennial.perennial_schedule_state)::bigint",
            &[],
        )
        .await
        .expect("the counts");
    (row.get(0), row.get(1))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sch_02_a_worker_killed_mid_fire_leaves_no_partial_fire_write() {
    let mut scenario = Scenario::start(WORKER, "sch02_firea")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::FireAtomic, Mode::SharedAsync);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let first_pid = scenario.workers.pid(first);
    let app = producer(program::definitions(Program::FireAtomic), &url).expect("the producer");
    let _first_id = live_worker_id(&app, first_pid).await;
    let _fired = wait_fires(&app, "atomic_tick", 1, &[]).await;

    // A SHARE lock on the schedule state table stops the last write of the next fire: its run is written and not
    // committed. The row lock that the fire takes first is not in conflict with this lock.
    let blocker = ledger::connect(&url).await.expect("the blocker connection");
    // The holder waits for the next fire for longer than a scenario database lets a transaction stand idle.
    blocker
        .batch_execute(
            "BEGIN; SET LOCAL idle_in_transaction_session_timeout = '0'; \
             LOCK TABLE perennial.perennial_schedule_state IN SHARE MODE",
        )
        .await
        .expect("the lock");
    wait_until(
        async || {
            let probe = ledger::connect(&url).await.expect("a test connection");
            let waiting = probe
                .query(
                    "SELECT l.pid FROM pg_locks l JOIN pg_class c ON c.oid = l.relation \
                     JOIN pg_namespace n ON n.oid = c.relnamespace \
                     WHERE n.nspname = 'perennial' AND c.relname = 'perennial_schedule_state' \
                       AND NOT l.granted AND l.mode = 'RowExclusiveLock' LIMIT 1",
                    &[],
                )
                .await
                .expect("the lock read");
            (!waiting.is_empty()).then_some(())
        },
        FIRE_LOCK_BOUND,
        "a fire blocked at its last write",
    )
    .await;
    let (runs, counted) = runs_and_counted_fires(&url).await;
    // guarantee: SC1
    assert_eq!(runs, counted, "a part of the blocked fire is visible");
    let _exit = scenario
        .workers
        .get(first)
        .kill_tree()
        .expect("the first worker is killed");
    blocker
        .batch_execute("ROLLBACK")
        .await
        .expect("the rollback");

    let second = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let second_pid = scenario.workers.pid(second);
    let _second_id = live_worker_id(&app, second_pid).await;
    let before = fires_of(&app, "atomic_tick", &[]).await.len();
    let _fired = wait_fires(&app, "atomic_tick", before + 2, &[]).await;
    let state = app
        .schedules()
        .state("atomic_tick")
        .await
        .expect("the schedule state");
    let next_fire_at = state.next_fire_at.expect("the next fire");
    let paused = app
        .schedules()
        .pause("atomic_tick", "sch02_fire: end")
        .await;
    assert!(
        matches!(paused, CommandOutcome::Applied { .. }),
        "{paused:?}"
    );
    let fires = fires_of(&app, "atomic_tick", &[]).await;
    let times: BTreeSet<_> = fires.iter().map(|fire| fire.fire_time).collect();
    // guarantee: SC1
    assert_eq!(
        times.len(),
        fires.len(),
        "a fire time listed twice: {fires:?}"
    );
    for fire in &fires {
        let run = program::atomic_ref(task_run(fire));
        // guarantee: SC1
        assert!(
            app.state(&run).await.is_ok(),
            "a fire without its run: {fire:?}"
        );
        assert!(matches!(
            app.wait(&run, STEP_BOUND).await,
            Ok(WaitAnswer::Completed(_))
        ));
    }
    let (runs, _counted) = runs_and_counted_fires(&url).await;
    // guarantee: SC1
    assert_eq!(
        usize::try_from(runs).expect("a run count"),
        fires.len(),
        "a run without its fire"
    );
    assert!(fires.iter().all(|fire| fire.fire_time <= next_fire_at));
    assert!(
        ledger::repeats(&url)
            .await
            .expect("the ledger repeats")
            .is_empty()
    );
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sch_02_the_scheduler_fires_due_slots_by_the_database_clock() {
    let mut scenario = Scenario::start(WORKER, "sch02_fired")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::FireDaily, Mode::SharedAsync);
    TestRuntime::run(
        program::definitions(Program::FireDaily),
        TestSettings::new(url.clone()),
        async |runtime| {
            let app = runtime.app();
            let worker = scenario
                .workers
                .start(selection, "w1", &[])
                .expect("the worker starts");
            let worker_pid = scenario.workers.pid(worker);
            let _worker_id = live_worker_id(app, worker_pid).await;
            let due_at = wait_until(
                async || {
                    app.schedules()
                        .state("daily_tick")
                        .await
                        .ok()
                        .and_then(|state| state.next_fire_at)
                },
                STEP_BOUND,
                "daily_tick registered",
            )
            .await;
            assert!(fires_of(app, "daily_tick", &[]).await.is_empty());
            let half_day = chrono::Duration::hours(12);
            assert!(Utc::now() < due_at - half_day, "{due_at}");
            let advanced = runtime
                .clock()
                .advance(DAILY_EVERY + Duration::from_secs(60))
                .await;
            assert!(advanced.is_ok(), "{advanced:?}");
            let fire;
            // guarantee: SC6
            assert!({
                fire = wait_until(
                    async || {
                        fires_of(app, "daily_tick", &[])
                            .await
                            .into_iter()
                            .find(|fire| fire.fire_time == due_at)
                    },
                    Duration::from_secs(30),
                    "daily_tick fired on the database clock",
                )
                .await;
                fire.fire_time == due_at
            });
            assert!(Utc::now() < due_at - half_day, "{due_at}");
            let run = program::daily_ref(task_run(&fire));
            assert!(matches!(
                app.wait(&run, STEP_BOUND).await,
                Ok(WaitAnswer::Completed(_))
            ));
            invariants::check_no_stuck_run(app).await;
            let _exit = scenario
                .workers
                .get(worker)
                .terminate()
                .expect("the worker stops");
            Ok::<(), TestRuntimeReason>(())
        },
    )
    .await
    .expect("the test runtime");
    scenario.finish().expect("the scenario finishes clean");
}
