//! Scenario MOD-02: a body that spoils a shared child (a blocked event loop, a thread that never ends) beside a durable
//! wake-up.

use std::collections::{BTreeMap, BTreeSet};

use horsies::{AttemptEnd, AttemptEnded, BuiltInCode, RunEndKind, TaskRunStatus, WakeUpEndCode};
use horsies_e2e::harness::{Scenario, live_worker_id, producer};
use horsies_e2e::helpers::{AttemptsOfBody, check_attempts_match_ledger};
use horsies_e2e::invariants::{self, BodyKey, body_key, completed_text, effect_set};
use horsies_e2e::ledger;
use horsies_e2e::mix;
use horsies_e2e::mod_helpers::{
    check_fresh_completed, end_code, ended_attempt, fresh_producer, is_clean_wake_up_end,
    send_task, starts_of, wait_completed, wake_up_ends,
};
use horsies_e2e::programs::noisy::{
    self as program, HOLD_GATE, Held, Hold, InlineLost, InlineOutcome, Spoil, Spoiled, Watched,
};
use horsies_e2e::scenario_per_mode;
use horsies_e2e::selection::{Mode, Program, Selection};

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
        matches!(&task_end.state, TaskRunStatus::Ended(ended) if ended.end == RunEndKind::Completed),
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
