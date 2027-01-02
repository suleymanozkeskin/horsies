//! The facts that a live worker reports about itself: claimed attempts, tasks without a body, and its child processes.

use std::time::Duration;

use perennial::{
    ChildProcessFacts, ChildProcessState, Client, DrainClock, ExecutionKind, HealthCheckName,
    HealthCheckStatus, RunRef, SendOutcome, TaskRunOpenCode, TaskRunState, WaitAnswer, WorkerEntry,
    WorkerFacts,
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use perennial_e2e::invariants;
use perennial_e2e::programs::worker_facts::{self as program, DRAIN_LIMIT, Seconds};
use perennial_e2e::selection::{Build, Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const SNAPSHOT_BOUND: Duration = Duration::from_secs(75);

fn selection(program: Program) -> Selection {
    Selection {
        program,
        mode: Mode::SharedAsync,
        build: Build::Standard,
    }
}

async fn worker_facts(app: &Client) -> Vec<WorkerFacts> {
    let health = app.ops().health().await.expect("the health report");
    health
        .workers
        .into_iter()
        .filter_map(|worker| match worker {
            WorkerEntry::Reported(facts) => Some(facts),
            WorkerEntry::WithoutSnapshot { .. } => None,
        })
        .collect()
}

async fn facts_until(app: &Client, met: impl Fn(&WorkerFacts) -> bool, what: &str) -> WorkerFacts {
    wait_until(
        async || worker_facts(app).await.into_iter().find(|facts| met(facts)),
        SNAPSHOT_BOUND,
        what,
    )
    .await
}

async fn until_open_state<R>(app: &Client, run: &R, code: TaskRunOpenCode)
where
    R: RunRef<Facts = perennial::TaskRunFacts>,
{
    wait_until(
        async || {
            let state = app.state(run).await.expect("the run state");
            matches!(&state.state, TaskRunState::Open(open) if open.code == code).then_some(())
        },
        Duration::from_secs(30),
        &format!("the run {code:?}"),
    )
    .await;
}

macro_rules! sent {
    ($app:expr, $task:ty, $millis:expr) => {
        match when_range_open(async || {
            $app.send(<$task as perennial::Task>::call(Seconds {
                millis: $millis,
            }))
            .await
        })
        .await
        {
            SendOutcome::Sent(sent) => sent.run,
            other => panic!("the send: {other:?}"),
        }
    };
}

macro_rules! sent_blocking {
    ($app:expr, $task:ty, $millis:expr) => {
        match when_range_open(async || {
            $app.send(<$task as perennial::BlockingTask>::call(Seconds {
                millis: $millis,
            }))
            .await
        })
        .await
        {
            SendOutcome::Sent(sent) => sent.run,
            other => panic!("the send: {other:?}"),
        }
    };
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adp_08_the_snapshot_counts_the_attempt_that_the_worker_claimed_and_did_not_begin() {
    let mut scenario = Scenario::start(WORKER, "adp08_claimed")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(selection(Program::FactsClaimed), "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(Program::FactsClaimed), &url).expect("the producer");
    let _id = live_worker_id(&app, pid).await;
    // 55 s: under the 60 s timeout of the task, and above the about 30 s between two worker snapshots.
    let _held = sent!(app, program::Slow, 55_000);
    let waiting = sent!(app, program::Slow, 100);
    // The precondition: the second run is claimed and not begun, so it waits in the claim-ahead place.
    until_open_state(&app, &waiting, TaskRunOpenCode::Claimed).await;
    let facts = facts_until(
        &app,
        |facts| facts.attempts_running == 1,
        "the first run in a snapshot",
    )
    .await;
    // guarantee: O6
    assert_eq!(
        facts.attempts_claimed, 1,
        "claimed attempts of the snapshot: {facts:?}"
    );
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adp_08_a_worker_without_the_body_of_a_task_reports_it_and_the_run_waits_for_a_worker_that_has_the_body()
 {
    let mut scenario = Scenario::start(WORKER, "adp08_body")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(program::definitions(Program::FactsFull), &url).expect("the producer");
    // The first worker registers every task, then stops.
    let full = scenario
        .workers
        .start(selection(Program::FactsFull), "w1", &[])
        .expect("the first worker starts");
    let full_pid = scenario.workers.pid(full);
    let _full_id = live_worker_id(&app, full_pid).await;
    let _exit = scenario.workers.get(full).terminate().expect("w1 stops");
    let partial = scenario
        .workers
        .start(selection(Program::FactsWithoutQuick), "w2", &[])
        .expect("the second worker starts");
    let partial_pid = scenario.workers.pid(partial);
    let _partial_id = live_worker_id(&app, partial_pid).await;
    let run = sent!(app, program::Quick, 100);
    let facts = facts_until(
        &app,
        |facts| facts.tasks_without_body_count > 0,
        "the released task in a snapshot",
    )
    .await;
    // guarantee: O6
    assert_eq!(
        (
            facts.tasks_without_body.clone(),
            facts.tasks_without_body_count
        ),
        (vec!["wf_isolated_quick".to_owned()], 1),
        "tasks without a body: {facts:?}"
    );
    let health = app.ops().health().await.expect("the health report");
    let missing: Vec<_> = health
        .checks
        .iter()
        .filter(|check| check.name == HealthCheckName::TaskBodyMissing)
        .collect();
    // guarantee: O6
    assert_eq!(
        missing.iter().map(|check| check.status).collect::<Vec<_>>(),
        vec![HealthCheckStatus::Failing],
        "{:?}",
        health.checks
    );
    assert!(
        missing[0].detail.contains("wf_isolated_quick"),
        "{missing:?}"
    );
    // The run is released, not failed: it waits for a worker that has the body.
    let state = app.state(&run).await.expect("the run state");
    assert!(matches!(state.state, TaskRunState::Open(_)), "{state:?}");
    // A worker with the body joins, and the worker without it goes on: the run ends with its first attempt.
    let _joined = scenario
        .workers
        .start(selection(Program::FactsFull), "w3", &[])
        .expect("the third worker starts");
    let ended = app.wait(&run, Duration::from_secs(60)).await;
    assert!(matches!(ended, Ok(WaitAnswer::Completed(_))), "{ended:?}");
    let attempts = invariants::attempts(&app, &run).await;
    assert_eq!(attempts.len(), 1, "{attempts:?}");
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adp_08_the_snapshot_shows_each_child_process_with_its_occupants() {
    let mut scenario = Scenario::start(WORKER, "adp08_split")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(selection(Program::FactsSplit), "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(Program::FactsSplit), &url).expect("the producer");
    let _id = live_worker_id(&app, pid).await;
    let _run = sent!(app, program::SharedSleep, 55_000);
    let facts = facts_until(
        &app,
        |facts| facts.attempts_running == 1,
        "the running task in a snapshot",
    )
    .await;
    let occupants = |mode: ExecutionKind| {
        let mut found: Vec<u32> = facts
            .child_processes
            .iter()
            .filter(|child| child.execution == mode)
            .map(|child| child.occupants)
            .collect();
        found.sort_unstable();
        found
    };
    // guarantee: O6
    assert_eq!(
        occupants(ExecutionKind::SharedAsync),
        vec![0, 1],
        "occupants of the serving shared children: {facts:?}"
    );
    // guarantee: O6
    assert_eq!(
        occupants(ExecutionKind::Isolated),
        vec![0],
        "occupants of the child processes: {facts:?}"
    );
    for child in &facts.child_processes {
        // guarantee: O6
        assert_eq!(
            (child.state, child.stuck, child.drain.clone()),
            (ChildProcessState::Serving, 0, DrainClock::NoDrainClock),
            "{child:?}"
        );
    }
    let web = app.ops().web_ui(
        perennial::WebAccess::checked_by(|_| async {
            Ok(perennial::WebAccessLevel::ViewAndCommand)
        }),
        false,
    );
    let answer = web.handle(perennial::WebUiRequest::get("/metrics")).await;
    let body = String::from_utf8_lossy(&answer.body);
    assert_eq!(answer.status, 200, "{body}");
    let mut in_use: Vec<&str> = body
        .lines()
        .filter(|line| line.starts_with("perennial_fleet_seats_in_use{"))
        .collect();
    in_use.sort_unstable();
    // The fleet gauge counts the seats from the occupants of the snapshots: one busy shared async
    // seat.
    // guarantee: O6
    assert_eq!(
        in_use,
        vec![
            "perennial_fleet_seats_in_use{execution=\"ISOLATED\"} 0",
            "perennial_fleet_seats_in_use{execution=\"SHARED_ASYNC\"} 1",
            "perennial_fleet_seats_in_use{execution=\"SHARED_THREAD\"} 0",
        ],
        "fleet seats in use"
    );
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adp_08_the_snapshot_shows_a_draining_child_with_its_stuck_run_and_its_drain_clock() {
    let mut scenario = Scenario::start(WORKER, "adp08_drain")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(selection(Program::FactsDrain), "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(Program::FactsDrain), &url).expect("the producer");
    let _id = live_worker_id(&app, pid).await;
    // Both sleeps pass the drain limit, so both runs are on the child for the whole drain.
    let millis = u64::try_from(DRAIN_LIMIT.as_millis()).expect("the drain limit") + 30_000;
    let held = sent_blocking!(app, program::Neighbour, millis);
    until_open_state(&app, &held, TaskRunOpenCode::Running).await;
    let _stuck = sent_blocking!(app, program::PastTimeout, millis);
    let facts = facts_until(
        &app,
        |facts| {
            facts
                .child_processes
                .iter()
                .any(|child| child.state == ChildProcessState::Draining && child.occupants == 2)
        },
        "the draining child in a snapshot",
    )
    .await;
    let draining: Vec<&ChildProcessFacts> = facts
        .child_processes
        .iter()
        .filter(|child| child.state == ChildProcessState::Draining)
        .collect();
    // guarantee: O6
    assert_eq!(
        draining
            .iter()
            .map(|child| child.execution)
            .collect::<Vec<_>>(),
        vec![ExecutionKind::SharedThread],
        "{facts:?}"
    );
    let child = draining[0];
    // guarantee: O6
    assert_eq!((child.occupants, child.stuck), (2, 1), "{child:?}");
    // guarantee: O6
    assert!(
        matches!(child.drain, DrainClock::DrainClockRunning(_)),
        "drain clock of the draining child: no drain clock on a draining child: {child:?}"
    );
    let DrainClock::DrainClockRunning(clock) = &child.drain else {
        panic!("no drain clock on a draining child: {child:?}");
    };
    let length = (clock.deadline - clock.started_at)
        .to_std()
        .expect("the clock runs forward");
    // guarantee: O6
    assert!(
        length.abs_diff(DRAIN_LIMIT) < Duration::from_secs(1),
        "{clock:?}"
    );
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
