//! Scenario MOD-03: the wake-up time limit stops an inline step, and the run goes on.

use std::collections::BTreeMap;

use perennial::{BuiltInCode, RunEndKind, WakeUpEndCode};
use perennial_e2e::harness::{Scenario, live_worker_id, producer};
use perennial_e2e::invariants::{self, body_key, completed_text, effect_set};
use perennial_e2e::mix;
use perennial_e2e::mod_helpers::{
    DEATH_BOUND, check_fresh_completed, fresh_producer, is_clean_wake_up_end, wait_completed,
    wake_up_ends,
};
use perennial_e2e::programs::long_inline::{self as program, LongIn, LongReport, Napped, nap_key};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const KEY: &str = "run-1";

fn expected_wake_up_end(mode: Mode) -> WakeUpEndCode {
    match mode {
        Mode::Isolated => WakeUpEndCode::TimeLimitAloneInOwnCode,
        Mode::SharedAsync => WakeUpEndCode::TimeLimitOnSharedSeat,
        Mode::SharedThread => panic!("MOD-03 has no thread case"),
    }
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "mod03")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::LongInline, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, worker_pid).await;
    let root = mix::start_run(&app, || {
        program::long_inline_call(
            mode,
            LongIn {
                key: KEY.to_owned(),
            },
        )
    })
    .await;
    let end = wait_completed(&app, &root, DEATH_BOUND).await;
    let expected = LongReport {
        key: KEY.to_owned(),
        warm: Napped {
            key: KEY.to_owned(),
            label: "warm".to_owned(),
        },
        long_nap_code: BuiltInCode::InlineStepStoppedByWakeUpTimeLimit
            .text()
            .to_owned(),
    };
    // guarantee: D68p
    assert_eq!(end, expected);

    // outcome_everywhere
    invariants::check_workflow_end(
        &app,
        &root,
        RunEndKind::Completed,
        &completed_text(&expected),
    )
    .await;
    let fresh = fresh_producer(program::definitions(mode), &url);
    check_fresh_completed(&fresh, &root, &expected, "long_inline").await;
    fresh.close().await;

    // effects_once, bodies_bounded: the long nap started once, never ended, applied nothing; no nap ran twice.
    let warm_key = nap_key(KEY, "warm");
    let long_key = nap_key(KEY, "long");
    let warm_refs = [warm_key.as_str()];
    let expected_effects = effect_set(&[("nap", &warm_refs)]);
    invariants::check_effects_once(&url, &expected_effects).await;
    let expected_starts: BTreeMap<invariants::BodyKey, usize> = [
        (body_key("nap", &warm_key), 1),
        (body_key("nap", &long_key), 1),
    ]
    .into_iter()
    .collect();
    invariants::check_body_starts(&url, &expected_starts).await;

    // crash_traceable: the wake-up that the limit ended names the code that the mode gives it, once.
    let ends = wake_up_ends(&app, &root).await;
    let hurt: Vec<WakeUpEndCode> = ends
        .into_iter()
        .filter(|code| !is_clean_wake_up_end(*code))
        .collect();
    // guarantee: D06p
    assert_eq!(
        hurt,
        vec![expected_wake_up_end(mode)],
        "wake-up ends caused by the limit: {hurt:?}"
    );
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => mod_03_isolated,
        SharedAsync => mod_03_shared_async,
    ]
);
