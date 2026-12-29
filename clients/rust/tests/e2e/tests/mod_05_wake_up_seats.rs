//! Scenario MOD-05, the seat of a wake-up: each wake-up runs in a child process of the mode that its function declares,
//! and the blocking code of a blocking durable function blocks only the thread of its own seat.

use std::collections::{BTreeMap, BTreeSet};

use perennial::{Client, ExecutionKind, WakeUpEndCode, WorkerEntry};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until};
use perennial_e2e::invariants::{self, effect_set};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::mix;
use perennial_e2e::mod_helpers::{SNAPSHOT_BOUND, wait_completed, wake_up_codes_of};
use perennial_e2e::programs::wake_up_seats::{
    self as program, CHILDREN, SHARED_SEATS, STAND_STILL_GATE, Seat,
};
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");

fn kind_of(mode: Mode) -> ExecutionKind {
    match mode {
        Mode::Isolated => ExecutionKind::Isolated,
        Mode::SharedAsync => ExecutionKind::SharedAsync,
        Mode::SharedThread => ExecutionKind::SharedThread,
    }
}

/// The seat kind of each child process of the worker `worker_pid`, by pid, once its snapshot lists every child.
async fn kinds_of_children(app: &Client, worker_pid: u32) -> BTreeMap<u32, ExecutionKind> {
    let read = async || {
        let health = app.ops().health().await.expect("the health of the workers");
        health.workers.into_iter().find_map(|entry| match entry {
            WorkerEntry::Reported(facts)
                if facts.pid == worker_pid && facts.child_processes.len() == CHILDREN as usize =>
            {
                let kinds: BTreeMap<u32, ExecutionKind> = facts
                    .child_processes
                    .iter()
                    .map(|child| (child.pid, child.execution))
                    .collect();
                Some(kinds)
            }
            WorkerEntry::Reported(_) | WorkerEntry::WithoutSnapshot { .. } => None,
        })
    };
    wait_until(
        read,
        SNAPSHOT_BOUND,
        &format!("the {CHILDREN} child processes of worker {worker_pid}"),
    )
    .await
}

/// A scenario with one live worker with children of the three modes, the producer, and the kinds of those children.
async fn started(label: &str) -> (Scenario, Client, BTreeMap<u32, ExecutionKind>) {
    let mut scenario = Scenario::start(WORKER, label)
        .await
        .expect("the scenario starts");
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::WakeUpSeats, Mode::SharedAsync),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(), &scenario.url).expect("the producer");
    let _worker_id = live_worker_id(&app, worker_pid).await;
    let kinds = kinds_of_children(&app, worker_pid).await;
    (scenario, app, kinds)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mod_05_every_wake_up_runs_in_a_child_of_the_mode_that_its_function_declares() {
    let (scenario, app, kinds) = started("mod05_wake_up_seats").await;
    for mode in Mode::ALL {
        let run = mix::start_run(&app, || program::tell_seats_call(mode)).await;
        let pids = wait_completed(&app, &run, STEP_BOUND).await;
        let rows = invariants::history(&app, &run).await;
        let _generations = invariants::check_wake_ups_serial(&rows, &run);
        assert_eq!(
            wake_up_codes_of(&rows),
            [WakeUpEndCode::ReArmed, WakeUpEndCode::WorkflowRunEnded],
            "{}",
            mode.name()
        );
        let ran_in = [pids.first, pids.second].map(|pid| kinds.get(&pid).copied());
        // guarantee: D62p
        assert_eq!(
            ran_in,
            [Some(kind_of(mode)); 2],
            "a wake-up of the {} function ran outside a child of its mode: {pids:?}, children {kinds:?}",
            mode.name()
        );
    }
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mod_05_blocking_durable_bodies_block_only_the_threads_of_their_own_seats() {
    let (scenario, app, kinds) = started("mod05_blocking_seats").await;
    let url = scenario.url.clone();
    let keys: Vec<String> = (1..=SHARED_SEATS)
        .map(|number| format!("block-{number}"))
        .collect();
    let mut runs = Vec::new();
    for key in &keys {
        runs.push(mix::start_run(&app, || program::block_a_seat_call(key)).await);
    }
    // Every body stands still in its thread at the same time: a body on a shared event loop would hold up the others.
    let mut stood_in = BTreeSet::new();
    for key in &keys {
        for start in mix::wait_body_starts(&url, "stand_still", key, 1).await {
            let _new = stood_in.insert(start.pid);
        }
    }
    ledger::open_gate(&url, STAND_STILL_GATE)
        .await
        .expect("the gate opens");
    let mut seats: Vec<Seat> = Vec::new();
    for run in &runs {
        seats.push(wait_completed(&app, run, STEP_BOUND).await);
    }
    let ran_in: Vec<Option<ExecutionKind>> = seats
        .iter()
        .map(|seat| kinds.get(&seat.pid).copied())
        .collect();
    // guarantee: D64p
    assert_eq!(
        ran_in,
        vec![Some(ExecutionKind::SharedThread); keys.len()],
        "a blocking durable body ran outside a thread child: {seats:?}, children {kinds:?}"
    );
    // guarantee: D64p
    assert!(
        !seats.iter().any(|seat| seat.thread_drives_async_code),
        "a blocking body ran in a thread that drives async code: {seats:?}"
    );
    let pids: BTreeSet<u32> = seats.iter().map(|seat| seat.pid).collect();
    assert_eq!(pids, stood_in, "{seats:?}");
    let threads: BTreeSet<&str> = seats.iter().map(|seat| seat.thread.as_str()).collect();
    // guarantee: D64p
    assert_eq!(
        threads.len(),
        keys.len(),
        "two blocking bodies shared a thread at one time: {seats:?}"
    );
    let key_refs: Vec<&str> = keys.iter().map(String::as_str).collect();
    invariants::check_effects_once(&url, &effect_set(&[("stand_still", &key_refs)])).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
