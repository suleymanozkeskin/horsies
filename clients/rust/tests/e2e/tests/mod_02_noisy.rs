//! Scenario MOD-02: a body that spoils a shared child (a blocked event loop, a thread that never ends) beside a durable
//! wake-up.

use std::collections::{BTreeMap, BTreeSet};

use perennial::{
    AttemptEnd, AttemptEnded, AttemptFacts, BuiltInCode, ChildProcessState, Client, DrainClock,
    DrainClockRunning, RunEndKind, TaskRunState, WaitAnswer, WakeUpEndCode, WorkerEntry,
    WorkerStateCode,
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until};
use perennial_e2e::helpers::{AttemptsOfBody, check_attempts_match_ledger};
use perennial_e2e::invariants::{self, BodyKey, body_key, completed_text, effect_set};
use perennial_e2e::ledger;
use perennial_e2e::liveness::BEAT_INTERVAL;
use perennial_e2e::mix;
use perennial_e2e::mod_helpers::{
    attempts_of_run, check_fresh_completed, end_code, ended_attempt, fresh_producer,
    is_clean_wake_up_end, send_task, starts_of, wait_completed, wake_up_ends,
};
use perennial_e2e::programs::noisy::{
    self as program, HOLD_GATE, Held, Hold, InlineLost, InlineOutcome, LONG_DRAIN_VARIABLE,
    SNAPSHOT_SEEN_DRAIN, Spoil, Spoiled, THREAD_CULPRIT_TIMEOUT, Watched,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const KEY: &str = "run-4";
/// The step number of the queued step of `watch` (the first call of its body).
const HELD_STEP_NUMBER: u32 = 1;

fn expected_codes(mode: Mode) -> (BuiltInCode, BuiltInCode, WakeUpEndCode) {
    match mode {
        Mode::SharedAsync => (
            BuiltInCode::TaskBlockedEventLoop,
            BuiltInCode::NeighbourBlockedLoop,
            WakeUpEndCode::KilledAsNeighbourOfBlockedLoop,
        ),
        Mode::SharedThread => (
            BuiltInCode::TaskStuck,
            BuiltInCode::NeighbourStuck,
            WakeUpEndCode::KilledAsNeighbourOfStuckOccupant,
        ),
        Mode::Isolated => panic!("MOD-02 has no isolated case"),
    }
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "mod02")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Noisy, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let worker_id = live_worker_id(&app, worker_pid).await;
    let (culprit_code, neighbour_code, wake_up_code) = expected_codes(mode);
    let root = mix::start_run(&app, || {
        program::watch_call(
            mode,
            Hold {
                key: KEY.to_owned(),
            },
        )
    })
    .await;
    let _starts = mix::wait_body_starts(&url, "step", KEY, 1).await;
    // The wake-up holds its seat in the shared child.
    let _starts = mix::wait_body_starts(&url, "inline", KEY, 1).await;
    let step_id = mix::task_step_run_id(&app, &root, HELD_STEP_NUMBER).await;
    let step_run = program::held_step_ref(step_id);
    let culprit = send_task(&app, || {
        program::culprit_call(
            mode,
            Spoil {
                key: KEY.to_owned(),
            },
        )
    })
    .await;
    let _starts = mix::wait_body_starts(&url, "culprit", KEY, 1).await;

    // The worker finds the spoiled child, kills it, and the neighbours start again.
    for body in ["step", "culprit"] {
        let _starts = mix::wait_body_starts(&url, body, KEY, 2).await;
    }
    let mut first: BTreeMap<&str, u32> = BTreeMap::new();
    for body in ["step", "inline", "culprit"] {
        let starts = starts_of(&url, body, KEY).await;
        let _previous = first.insert(body, starts.first().expect("a first start").pid);
    }
    let mut second: BTreeMap<&str, u32> = BTreeMap::new();
    for body in ["step", "culprit"] {
        let starts = starts_of(&url, body, KEY).await;
        let _previous = second.insert(body, starts.get(1).expect("a second start").pid);
    }
    let distinct_first: BTreeSet<u32> = first.values().copied().collect();
    // guarantee: X5
    assert_eq!(
        distinct_first.len(),
        1,
        "the three bodies did not share one child: {first:?}"
    );
    let second_culprit = *second.get("culprit").expect("culprit second pid");
    let second_step = *second.get("step").expect("step second pid");
    let first_culprit = *first.get("culprit").expect("culprit first pid");
    // guarantee: X6
    assert_ne!(
        second_culprit, second_step,
        "the culprit retried in the neighbours child: {second:?}"
    );
    // guarantee: X7
    assert_ne!(
        second_culprit, first_culprit,
        "the culprit retried in the child that was killed"
    );

    ledger::open_gate(&url, HOLD_GATE)
        .await
        .expect("the hold gate opens");
    let end = wait_completed(&app, &root, mix::LOOP_BLOCK_BOUND).await;
    let culprit_end = wait_completed(&app, &culprit, mix::LOOP_BLOCK_BOUND).await;
    let expected = Watched {
        key: KEY.to_owned(),
        step: Held {
            key: KEY.to_owned(),
        },
        inline: InlineOutcome::Lost(InlineLost {
            code: neighbour_code.text().to_owned(),
        }),
    };
    // guarantee: D60p
    assert_eq!(end, expected);
    // guarantee: B08
    assert_eq!(
        culprit_end,
        Spoiled {
            key: KEY.to_owned()
        }
    );

    // outcome_everywhere
    invariants::check_workflow_end(
        &app,
        &root,
        RunEndKind::Completed,
        &completed_text(&expected),
    )
    .await;
    let task_end = app.state(&culprit).await.expect("state of the culprit");
    assert!(
        matches!(&task_end.state, TaskRunState::Ended(ended) if ended.end == RunEndKind::Completed),
        "{task_end:?}"
    );
    let fresh = fresh_producer(program::definitions(mode), &url);
    check_fresh_completed(&fresh, &root, &expected, "watch").await;
    check_fresh_completed(
        &fresh,
        &culprit,
        &Spoiled {
            key: KEY.to_owned(),
        },
        "culprit",
    )
    .await;
    fresh.close().await;

    // effects_once, bodies_bounded
    let expected_effects = effect_set(&[("step", &[KEY]), ("culprit", &[KEY])]);
    invariants::check_effects_once(&url, &expected_effects).await;
    let expected_starts: BTreeMap<BodyKey, usize> = [
        (body_key("step", KEY), 2),
        (body_key("inline", KEY), 1),
        (body_key("culprit", KEY), 2),
    ]
    .into_iter()
    .collect();
    invariants::check_body_starts(&url, &expected_starts).await;
    invariants::check_tokens_grow(&url, "step", &[]).await;
    invariants::check_tokens_grow(&url, "culprit", &[]).await;

    // history_matches_effects, crash_traceable
    let raw_step = invariants::attempts(&app, &step_run).await;
    let raw_culprit = invariants::attempts(&app, &culprit).await;
    let ledger_runs = [
        AttemptsOfBody {
            label: body_key("step", KEY),
            attempts: raw_step.clone(),
        },
        AttemptsOfBody {
            label: body_key("culprit", KEY),
            attempts: raw_culprit.clone(),
        },
    ];
    check_attempts_match_ledger(&url, &ledger_runs, &[]).await;
    for (name, raw, code) in [
        ("culprit", &raw_culprit, culprit_code),
        ("neighbour step", &raw_step, neighbour_code),
    ] {
        let attempts: Vec<AttemptEnded> = raw
            .iter()
            .map(|attempt| ended_attempt(attempt, name))
            .collect();
        assert_eq!(attempts.len(), 2, "{name}: {attempts:?}");
        assert_eq!(
            attempts[0].worker, worker_id,
            "{name}: ended on {}",
            attempts[0].worker
        );
        assert!(
            matches!(&attempts[1].end, AttemptEnd::Completed { .. }),
            "{name}: {:?}",
            attempts[1]
        );
        // guarantee: R16
        assert_eq!(
            end_code(&attempts[0]),
            code,
            "{name}: first attempt ended {}, expected {code}",
            end_code(&attempts[0])
        );
    }
    let ends = wake_up_ends(&app, &root).await;
    let hurt: Vec<WakeUpEndCode> = ends
        .into_iter()
        .filter(|code| !is_clean_wake_up_end(*code))
        .collect();
    assert_eq!(
        hurt,
        vec![wake_up_code],
        "the wake-up ends that a spoiled child caused: {hurt:?}, expected one {wake_up_code:?}"
    );
    // The kill was not counted: the worker's crash limit is 1, so a counted crash would quarantine the run, and
    // no_stuck_run reads no quarantined run.
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario,
    [
        SharedAsync => mod_02_shared_async,
        SharedThread => mod_02_shared_thread,
    ]
);

/// The drain clock of the child process `pid`, once a live worker reports it DRAINING (it takes no new work) with
/// occupants.
async fn drain_clock(app: &Client, pid: u32) -> Option<DrainClockRunning> {
    let health = match app.ops().health().await {
        Ok(health) => health,
        Err(reason) => panic!("health: {reason}"),
    };
    health
        .workers
        .iter()
        .filter_map(|entry| match entry {
            WorkerEntry::Reported(facts) if facts.state == WorkerStateCode::Live => Some(facts),
            WorkerEntry::Reported(_) | WorkerEntry::WithoutSnapshot { .. } => None,
        })
        .flat_map(|facts| &facts.child_processes)
        .filter(|child| {
            child.pid == pid && child.state == ChildProcessState::Draining && child.occupants > 0
        })
        .find_map(|child| match &child.drain {
            DrainClock::DrainClockRunning(clock) => Some(clock.clone()),
            DrainClock::NoDrainClock => None,
        })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mod_02_a_draining_thread_child_takes_no_new_task_and_its_neighbours_end_at_the_drain_bound()
 {
    let mode = Mode::SharedThread;
    let mut scenario = Scenario::start(WORKER, "mod02drain")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::Noisy, mode),
            "w1",
            &[(LONG_DRAIN_VARIABLE, "1")],
        )
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, worker_pid).await;
    let key = || Hold {
        key: KEY.to_owned(),
    };
    let root = mix::start_run(&app, || program::watch_call(mode, key())).await;
    let _starts = mix::wait_body_starts(&url, "step", KEY, 1).await;
    let _starts = mix::wait_body_starts(&url, "inline", KEY, 1).await;
    let step_id = mix::task_step_run_id(&app, &root, HELD_STEP_NUMBER).await;
    let step_run = program::held_step_ref(step_id);
    let culprit = send_task(&app, || {
        program::culprit_call(
            mode,
            Spoil {
                key: KEY.to_owned(),
            },
        )
    })
    .await;
    let _starts = mix::wait_body_starts(&url, "culprit", KEY, 1).await;
    let stuck_pid = starts_of(&url, "culprit", KEY).await[0].pid;

    let clock = wait_until(
        async || drain_clock(&app, stuck_pid).await,
        mix::LOOP_BLOCK_BOUND,
        "the child of the stuck thread reads DRAINING",
    )
    .await;
    let quick = send_task(&app, || program::quick_call(mode, key())).await;
    let quick_end = app.wait(&quick, mix::LOOP_BLOCK_BOUND).await;
    assert!(
        matches!(&quick_end, Ok(WaitAnswer::Completed(held)) if held.key == KEY),
        "{quick_end:?}"
    );
    let quick_starts = starts_of(&url, "quick", KEY).await;
    // guarantee: X6
    assert!(
        quick_starts.len() == 1 && quick_starts[0].pid != stuck_pid,
        "new task on the draining child: stuck child {stuck_pid}: {quick_starts:?}"
    );
    let quick_attempts = attempts_of_run(&app, &quick).await;
    assert!(
        quick_attempts.len() == 1 && matches!(&quick_attempts[0].end, AttemptEnd::Completed { .. }),
        "{quick_attempts:?}"
    );

    // The neighbour stands at its gate, so only the kill at the drain bound can end its first attempt.
    let max_drain_time = SNAPSHOT_SEEN_DRAIN.max_drain_time;
    // Five drain bounds: a worker that keeps the child too long fails at the drain assertion, not at this wait.
    let step_first = wait_until(
        async || match invariants::attempts(&app, &step_run).await.first() {
            Some(AttemptFacts::Ended(ended)) => Some(ended.clone()),
            Some(AttemptFacts::Open(_) | AttemptFacts::ReleasedAtDrain(_)) | None => None,
        },
        5 * max_drain_time,
        "the neighbour ended",
    )
    .await;
    // Read the first attempt only: the retry of the culprit may still run.
    let culprit_attempts = invariants::attempts(&app, &culprit).await;
    let culprit_first = ended_attempt(&culprit_attempts[0], "the first culprit attempt");
    let began_at = culprit_first.began_at.expect("the culprit body started");
    // A thread is stuck when it did not stop after its timeout and its cancel grace: the clock starts then.
    let timed_out_at =
        began_at + chrono::Duration::from_std(THREAD_CULPRIT_TIMEOUT).expect("a chrono timeout");
    assert!(
        clock.started_at >= timed_out_at,
        "{clock:?} {culprit_first:?}"
    );
    let drained_for = invariants::attempt_end_time(&step_first.end) - clock.started_at;
    // The worker sees the drain bound at a beat, so one beat lies between the bound and the end.
    // guarantee: X5
    // guarantee: X6
    assert!(
        drained_for.to_std().is_ok_and(|drained| {
            (max_drain_time - BEAT_INTERVAL..=max_drain_time + BEAT_INTERVAL).contains(&drained)
        }),
        "drain bound of the stuck child: drained for {drained_for}: {culprit_first:?} {step_first:?}"
    );
    let _starts = mix::wait_body_starts(&url, "step", KEY, 2).await;
    ledger::open_gate(&url, HOLD_GATE)
        .await
        .expect("the hold gate opens");
    let culprit_end = wait_completed(&app, &culprit, mix::LOOP_BLOCK_BOUND).await;
    assert_eq!(
        culprit_end,
        Spoiled {
            key: KEY.to_owned()
        }
    );
    let _end = wait_completed(&app, &root, mix::LOOP_BLOCK_BOUND).await;
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
