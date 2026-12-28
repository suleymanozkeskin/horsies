//! Scenario QUE-01, the places of a capped queue and the queue of a wake-up: a claimed run, a stopping run and an open
//! wake-up each keep a place of their queue, and a wake-up waits on the queue that its function declares.

use perennial::{
    AttemptEnd, AttemptFacts, BatchSendOutcome, CancelScope, Client, CommandOutcome, RunEndKind,
    SignalOutcome, TaskRunOpenCode, TaskRunState, WakeUpEndCode,
    sets::{BatchSendReason, BatchSendTransient},
};
use perennial_e2e::harness::{Scenario, WorkerRef, live_worker_id, producer, wait_until};
use perennial_e2e::helpers::{describe_run, last_wake_up_suspended};
use perennial_e2e::invariants::{self, attempt_end_time, completed_text, effect_set};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::mix;
use perennial_e2e::mix_helpers;
use perennial_e2e::mod_helpers::{attempts_of_run, send_task, wait_completed};
use perennial_e2e::programs::queue_places::{
    self as program, CAP, GO, Go, PlaceRunRef, PlaceTaskRef, Placed, STAY_AWAKE_GATE, WaitQueue,
    awake_step_keys, hold_gate,
};
use perennial_e2e::sch_helpers::pass_database_time;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");

/// How long a signalled run must stay open on its paused queue. A wake-up that no pause holds has ended 0.03 to 0.05 s
/// after the signal (Python client, 16 cores, three test processes at once).
const PAUSE_HELD_FOR: chrono::Duration = chrono::Duration::seconds(2);

/// Start the worker `name` of `served`, and wait until it is live.
async fn start_worker(
    scenario: &mut Scenario,
    app: &Client,
    served: Program,
    name: &str,
) -> WorkerRef {
    let worker = scenario
        .workers
        .start(Selection::standard(served, Mode::Isolated), name, &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let _worker_id = live_worker_id(app, pid).await;
    worker
}

async fn open_gate(url: &str, gate: &str) {
    ledger::open_gate(url, gate).await.expect("the gate opens");
}

/// The state of a task run that has not ended.
async fn open_code(app: &Client, run: &PlaceTaskRef) -> TaskRunOpenCode {
    let state = app.state(run).await.expect("the state of a task run");
    match state.state {
        TaskRunState::Open(open) => open.code,
        TaskRunState::Ended(ended) => panic!("{} ended: {ended:?}", run.id()),
    }
}

async fn open_codes(app: &Client, runs: &[PlaceTaskRef]) -> Vec<TaskRunOpenCode> {
    let mut codes = Vec::new();
    for run in runs {
        codes.push(open_code(app, run).await);
    }
    codes
}

async fn check_placed(app: &Client, run: &PlaceTaskRef, key: &str) {
    assert_eq!(
        wait_completed(app, run, STEP_BOUND).await,
        Placed {
            key: key.to_owned()
        }
    );
}

/// The keys of the `hold_place` bodies that began, in the order of their starts.
async fn places_begun(url: &str) -> Vec<String> {
    invariants::ledger_starts(url, Some("hold_place"))
        .await
        .into_iter()
        .map(|start| start.key)
        .collect()
}

/// Send a run to the queue that is claimed after the capped one, and wait for its end: then a claim that began after this
/// send has passed over the runs that wait on the capped queue.
async fn let_a_claim_pass_over_the_capped_queue(app: &Client) {
    let control = send_task(app, || program::after_capped_call("control")).await;
    check_placed(app, &control, "control").await;
}

/// Send one `hold_place` run for each key in one transaction (the transient `IdRangeNotOpen` of a fresh database is
/// retried).
async fn send_holds(app: &Client, keys: &[&str]) -> Vec<PlaceTaskRef> {
    let read = async || {
        let calls = keys
            .iter()
            .map(|key| program::hold_place_call(key))
            .collect();
        match app.send_batch(calls).await {
            BatchSendOutcome::BatchSent(sent) => {
                let runs: Vec<PlaceTaskRef> =
                    sent.answers.into_iter().map(|answer| answer.run).collect();
                Some(runs)
            }
            BatchSendOutcome::NotSent(BatchSendReason::TransientError(reason))
                if reason.code == BatchSendTransient::IdRangeNotOpen =>
            {
                None
            }
            other => panic!("the batch: {other:?}"),
        }
    };
    wait_until(read, STEP_BOUND, "the batch of the capped queue sent").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn que_01_a_run_claimed_ahead_of_a_busy_seat_keeps_a_place_of_its_queue() {
    let mut scenario = Scenario::start(WORKER, "que01_claimed_place")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(program::definitions(), &url).expect("the producer");
    let _first = start_worker(&mut scenario, &app, Program::QueuePlacesClaimsAhead, "w1").await;
    let keys = ["a", "b", "c"];
    let runs = send_holds(&app, &keys).await;

    let one_begun_and_one_claimed = async || {
        let codes = open_codes(&app, &runs).await;
        (codes.contains(&TaskRunOpenCode::Running) && codes.contains(&TaskRunOpenCode::Claimed))
            .then_some(codes)
    };
    let before = wait_until(
        one_begun_and_one_claimed,
        STEP_BOUND,
        "one run begun and one claimed ahead",
    )
    .await;
    assert_eq!(before.len(), keys.len(), "{before:?}");
    assert!(before.contains(&TaskRunOpenCode::Waiting), "{before:?}");
    let claimed = runs
        .iter()
        .zip(&before)
        .find(|(_, code)| **code == TaskRunOpenCode::Claimed)
        .map(|(run, _)| run)
        .expect("a claimed run");
    let attempts = invariants::attempts(&app, claimed).await;
    assert!(
        matches!(attempts.as_slice(), [AttemptFacts::Open(open)] if open.began_at.is_none()),
        "{attempts:?}"
    );

    // One run holds a seat and one is only claimed. The second worker has free seats: the cap of two leaves no place.
    let second = start_worker(&mut scenario, &app, Program::QueuePlacesFreeTaskSeats, "w2").await;
    let_a_claim_pass_over_the_capped_queue(&app).await;
    let controls = invariants::ledger_starts(&url, Some("after_capped")).await;
    assert_eq!(controls.len(), 1, "{controls:?}");
    let second_pids = scenario
        .workers
        .get(second)
        .descendants()
        .expect("the children of the second worker");
    assert!(
        second_pids.contains(&controls[0].pid),
        "the second worker did not claim: {controls:?}"
    );
    let after = open_codes(&app, &runs).await;
    // guarantee: C5
    assert_eq!(
        after, before,
        "a claimed run gave no place of the cap of {CAP}"
    );
    assert_eq!(places_begun(&url).await.len(), 1);

    for key in keys {
        open_gate(&url, &hold_gate(key)).await;
    }
    for (key, run) in keys.iter().zip(&runs) {
        check_placed(&app, run, key).await;
    }
    invariants::check_effects_once(
        &url,
        &effect_set(&[("hold_place", &keys), ("after_capped", &["control"])]),
    )
    .await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn que_01_a_stopping_run_keeps_its_place_of_the_queue_until_it_ends() {
    let mut scenario = Scenario::start(WORKER, "que01_stopping_place")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(program::definitions(), &url).expect("the producer");
    let _worker = start_worker(&mut scenario, &app, Program::QueuePlacesFreeTaskSeats, "w1").await;
    let stopping = send_task(&app, || program::hold_place_call("stopping")).await;
    let running = send_task(&app, || program::hold_place_call("running")).await;
    for key in ["stopping", "running"] {
        let _starts = mix::wait_body_starts(&url, "hold_place", key, 1).await;
    }
    let waiting = send_task(&app, || program::hold_place_call("waiting")).await;
    let cancelled = app
        .cancel(&stopping, CancelScope::StopIfRunning, "scenario")
        .await;
    assert!(
        matches!(cancelled, CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    let_a_claim_pass_over_the_capped_queue(&app).await;
    let holders = [
        open_code(&app, &stopping).await,
        open_code(&app, &running).await,
    ];
    assert_eq!(
        holders,
        [TaskRunOpenCode::Cancelling, TaskRunOpenCode::Running]
    );
    // guarantee: C5
    assert_eq!(
        open_code(&app, &waiting).await,
        TaskRunOpenCode::Waiting,
        "the stopping run gave back its place of the cap of {CAP} before its end"
    );

    open_gate(&url, &hold_gate("stopping")).await;
    let _starts = mix::wait_body_starts(&url, "hold_place", "waiting", 1).await;
    let stopped = attempts_of_run(&app, &stopping).await;
    assert!(
        matches!(stopped.as_slice(), [attempt] if matches!(attempt.end, AttemptEnd::Cancelled { .. })),
        "{stopped:?}"
    );
    for (key, run) in [("running", &running), ("waiting", &waiting)] {
        open_gate(&url, &hold_gate(key)).await;
        check_placed(&app, run, key).await;
    }
    let admitted = attempts_of_run(&app, &waiting).await;
    assert_eq!(admitted.len(), 1, "{admitted:?}");
    // guarantee: C5
    assert!(
        admitted[0].claimed_at >= attempt_end_time(&stopped[0].end),
        "claimed before the end of the stopping run: {admitted:?}, {stopped:?}"
    );
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn que_01_an_open_wake_up_keeps_a_place_of_its_queue() {
    let mut scenario = Scenario::start(WORKER, "que01_awake_place")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(program::definitions(), &url).expect("the producer");
    let _worker = start_worker(&mut scenario, &app, Program::QueuePlacesFreeTaskSeats, "w1").await;
    let run: PlaceRunRef = mix::start_run(&app, || program::hold_a_place_awake_call("awake")).await;
    let _starts = mix::wait_body_starts(&url, "stay_awake", "awake", 1).await;
    wait_until(
        async || (!places_begun(&url).await.is_empty()).then_some(()),
        STEP_BOUND,
        "a step on the place that the wake-up leaves",
    )
    .await;
    let_a_claim_pass_over_the_capped_queue(&app).await;
    let begun = places_begun(&url).await;
    // guarantee: D62p
    assert_eq!(
        begun.len(),
        CAP as usize - 1,
        "the open wake-up has no place of the cap of {CAP}: steps {begun:?} began beside it"
    );

    // The wake-up ends its inline step, waits for its steps and suspends: its place goes to the second step.
    open_gate(&url, STAY_AWAKE_GATE).await;
    for key in awake_step_keys("awake") {
        let _starts = mix::wait_body_starts(&url, "hold_place", &key, 1).await;
    }
    let wake_ups = mix_helpers::wake_up_ends(&invariants::history(&app, &run).await);
    let ended: Vec<WakeUpEndCode> = wake_ups
        .iter()
        .map(|(_, _, ended_how)| *ended_how)
        .collect();
    assert_eq!(ended, [WakeUpEndCode::Suspended], "{wake_ups:?}");
    let starts = invariants::ledger_starts(&url, Some("hold_place")).await;
    assert!(
        starts[1].started_at >= wake_ups[0].0,
        "{starts:?}, {wake_ups:?}"
    );
    for key in awake_step_keys("awake") {
        open_gate(&url, &hold_gate(&key)).await;
    }
    let placed = Placed {
        key: "awake".to_owned(),
    };
    let end = wait_completed(&app, &run, STEP_BOUND).await;
    assert_eq!(end, placed, "{}", describe_run(&app, &run).await);
    invariants::check_workflow_end(&app, &run, RunEndKind::Completed, &completed_text(&placed))
        .await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

/// One round of the queue test: the wake-ups of the run on `paused` wait while the run on `served` completes.
async fn check_wake_ups_wait_on(app: &Client, paused: WaitQueue, served: WaitQueue) {
    let held: PlaceRunRef = mix::start_run(app, || program::wait_on_call(paused)).await;
    let free: PlaceRunRef = mix::start_run(app, || program::wait_on_call(served)).await;
    let both_suspended = async || {
        let both =
            last_wake_up_suspended(app, &held).await && last_wake_up_suspended(app, &free).await;
        both.then_some(())
    };
    wait_until(
        both_suspended,
        STEP_BOUND,
        "both runs suspended in their wait",
    )
    .await;
    let pause = app.queues().pause(paused.name(), "scenario").await;
    assert!(matches!(pause, CommandOutcome::Applied { .. }), "{pause:?}");
    for run in [&held, &free] {
        let go = Go {
            note: "go".to_owned(),
        };
        let signaled = app.signal(run, GO.with(go)).await;
        assert!(
            matches!(signaled, SignalOutcome::Signaled(_)),
            "{signaled:?}"
        );
    }
    let free_end = wait_completed(app, &free, STEP_BOUND).await;
    assert_eq!(free_end.key, served.name());
    let _passed = pass_database_time(app, PAUSE_HELD_FOR, "the pause of the queue").await;
    let wake_ups = mix_helpers::wake_up_ends(&invariants::history(app, &held).await);
    // guarantee: D62p
    assert_eq!(
        wake_ups.len(),
        1,
        "a wake-up of the run on the paused queue {} ran: {wake_ups:?}",
        paused.name()
    );
    let resume = app.queues().resume(paused.name(), "scenario").await;
    assert!(
        matches!(resume, CommandOutcome::Applied { .. }),
        "{resume:?}"
    );
    let held_end = wait_completed(app, &held, STEP_BOUND).await;
    assert_eq!(held_end.key, paused.name());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn que_01_a_wake_up_waits_on_the_queue_that_its_function_declares() {
    let mut scenario = Scenario::start(WORKER, "que01_wake_up_queue")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(program::definitions(), &url).expect("the producer");
    let _worker = start_worker(&mut scenario, &app, Program::QueuePlacesFreeTaskSeats, "w1").await;
    check_wake_ups_wait_on(&app, WaitQueue::East, WaitQueue::West).await;
    check_wake_ups_wait_on(&app, WaitQueue::West, WaitQueue::East).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
