//! Scenario MOD-04: durable runs on a worker with one seat of their mode.

use std::collections::BTreeMap;
use std::time::Instant;

use perennial::{AttemptEnd, AttemptEnded, RunEndKind, WakeUpEndCode};
use perennial_e2e::harness::{Scenario, live_worker_id, producer};
use perennial_e2e::helpers::{AttemptsOfBody, check_attempts_match_ledger};
use perennial_e2e::invariants::{self, BodyKey, body_key, completed_text, effect_set};
use perennial_e2e::mix;
use perennial_e2e::mod_helpers::{
    attempts_of_run, check_fresh_completed, fresh_producer, is_clean_wake_up_end, wait_completed,
    wake_up_ends,
};
use perennial_e2e::programs::one_seat::{
    self as program, ChainIn, Chained, LINGER, STEP_TIMEOUT, STEPS_PER_RUN, step_key,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const RUNS: [&str; 2] = ["a", "b"];

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "mod04")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::OneSeat, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, worker_pid).await;
    let began = Instant::now();
    let mut roots = BTreeMap::new();
    for run in RUNS {
        let root = mix::start_run(&app, || {
            program::chain3_call(
                mode,
                ChainIn {
                    run: run.to_owned(),
                },
            )
        })
        .await;
        let _previous = roots.insert(run, root);
    }
    let mut ends = BTreeMap::new();
    for run in RUNS {
        let root = roots.get(run).expect("a root run");
        let end = wait_completed(&app, root, LINGER).await;
        let _previous = ends.insert(run, end);
    }
    let elapsed = began.elapsed().as_secs_f64();
    // guarantee: D54p
    assert!(
        elapsed < LINGER.as_secs_f64(),
        "both runs took {elapsed:.1} s, the linger is {:?}",
        LINGER
    );
    for run in RUNS {
        let end = ends.get(run).expect("an end");
        // guarantee: D55p
        assert_eq!(
            end,
            &Chained {
                run: run.to_owned(),
                steps: STEPS_PER_RUN,
            },
            "{run}: {end:?}"
        );
    }

    // outcome_everywhere
    for run in RUNS {
        let root = roots.get(run).expect("a root run");
        let expected = Chained {
            run: run.to_owned(),
            steps: STEPS_PER_RUN,
        };
        invariants::check_workflow_end(
            &app,
            root,
            RunEndKind::Completed,
            &completed_text(&expected),
        )
        .await;
    }
    let fresh = fresh_producer(program::definitions(mode), &url);
    for run in RUNS {
        let root = roots.get(run).expect("a root run");
        let expected = ends.get(run).expect("an end");
        check_fresh_completed(&fresh, root, expected, run).await;
    }
    fresh.close().await;

    // effects_once
    let mut keys: Vec<String> = Vec::new();
    for run in RUNS {
        for number in 1..=STEPS_PER_RUN {
            keys.push(step_key(run, number));
        }
    }
    let key_refs: Vec<&str> = keys.iter().map(String::as_str).collect();
    let expected_effects = effect_set(&[("step", &key_refs)]);
    invariants::check_effects_once(&url, &expected_effects).await;
    let expected_starts: BTreeMap<BodyKey, usize> =
        keys.iter().map(|key| (body_key("step", key), 1)).collect();
    invariants::check_body_starts(&url, &expected_starts).await;

    // No step ended TASK_TIMEOUT (its wait for the seat is not part of its timeout): one completed attempt each.
    let mut step_runs: BTreeMap<BodyKey, program::WorkTaskRef> = BTreeMap::new();
    for run in RUNS {
        let root = roots.get(run).expect("a root run");
        for number in 1..=STEPS_PER_RUN {
            let id = mix::task_step_run_id(&app, root, number).await;
            let key = step_key(run, number);
            let _previous = step_runs.insert(body_key("step", &key), program::work_ref(id));
        }
    }
    let mut ledger_runs = Vec::new();
    for (label, task_run) in &step_runs {
        let raw = invariants::attempts(&app, task_run).await;
        ledger_runs.push(AttemptsOfBody {
            label: label.clone(),
            attempts: raw,
        });
    }
    check_attempts_match_ledger(&url, &ledger_runs, &[]).await;
    let step_timeout = chrono::Duration::from_std(STEP_TIMEOUT).expect("the step timeout");
    for (key, task_run) in &step_runs {
        let attempts = attempts_of_run(&app, task_run).await;
        // guarantee: D56p
        assert_eq!(attempts.len(), 1, "{key:?}: {attempts:?}");
        let attempt: &AttemptEnded = &attempts[0];
        match &attempt.end {
            AttemptEnd::Completed { ended_at } => {
                let began_at = attempt.began_at.expect("the attempt began");
                let worked = *ended_at - began_at;
                assert!(
                    worked < step_timeout,
                    "{key:?}: the step ran {:.2} s from its own start",
                    worked.num_milliseconds() as f64 / 1000.0
                );
            }
            other => panic!("{key:?}: {other:?}"),
        }
    }

    // history_matches_effects: every wake-up of both runs ended as a suspend or a clean end, none as a loss; the
    // lingering wake-ups released their seat by suspending.
    let mut suspended = 0usize;
    for run in RUNS {
        let root = roots.get(run).expect("a root run");
        let codes = wake_up_ends(&app, root).await;
        assert!(
            codes.iter().all(|code| is_clean_wake_up_end(*code)),
            "{run}: {codes:?}"
        );
        suspended += codes
            .iter()
            .filter(|code| **code == WakeUpEndCode::Suspended)
            .count();
    }
    assert!(
        suspended >= 1,
        "no wake-up ended SUSPENDED: no wake-up gave its seat to its step"
    );
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => mod_04_isolated,
        SharedAsync => mod_04_shared_async,
        SharedThread => mod_04_shared_thread,
    ]
);
