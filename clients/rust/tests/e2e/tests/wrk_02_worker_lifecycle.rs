//! Scenario WRK-02: the Rust worker entry under a worker kill and a SIGTERM drain.
//!
//! The Python scenario runs three worker entries (CLI, serve_async, serve_blocking) and the two faults, six runs per
//! mode. The Rust worker has one entry (`Client::serve` via `e2e-worker`); every mode of the Python scenario and both
//! faults still run.

use std::collections::BTreeMap;

use perennial::{AttemptEnd, AttemptFacts, BuiltInCode, RunEndKind, StartOutcome, WorkerId};
use perennial_e2e::exit_watch::{ExitTimes, ExitWatch};
use perennial_e2e::flt_helpers::wait_body_starts;
use perennial_e2e::harness::{Scenario, WorkerExit, live_worker_id, producer, when_range_open};
use perennial_e2e::helpers::{AttemptsOfBody, check_attempts_match_ledger, wait_for_end};
use perennial_e2e::invariants::{self, EffectSet, StepAddress, body_key, completed_text, task_id};
use perennial_e2e::liveness::RECOVERY_BOUND;
use perennial_e2e::mix;
use perennial_e2e::programs::worker_lifecycle::{self as program, Done, RunIn, hold_gate};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const ENTRY: &str = "serve";
const FAULTS: [&str; 2] = ["kill_worker_step", "sigterm_drain"];

/// crash_traceable: the first attempt ended with `code` on the worker that was killed or drained.
fn check_first_attempt_lost(
    attempt: &AttemptFacts,
    code: BuiltInCode,
    worker: &WorkerId,
    subject: &str,
) {
    let ended = match attempt {
        AttemptFacts::Ended(ended) => ended,
        other => panic!("{subject}: {other}"),
    };
    // guarantee: L2
    assert_eq!(
        &ended.worker, worker,
        "{subject}: lost on {}, the worker is {worker}",
        ended.worker
    );
    match &ended.end {
        AttemptEnd::EndedByEngine {
            code: found,
            ended_by: _,
            ..
        } => {
            // guarantee: L11
            assert_eq!(
                *found,
                perennial::AttemptEndCode::BuiltIn(code),
                "{subject}: {ended:?}"
            )
        }
        other => panic!("{subject}: {other:?}"),
    }
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "wrk02")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::WorkerLifecycle, mode);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let mut outcomes: Vec<(String, program::RunRef)> = Vec::new();
    let mut step_runs = Vec::new();
    let mut keys: Vec<String> = Vec::new();

    for fault in FAULTS {
        let key = format!("{ENTRY}-{fault}");
        keys.push(key.clone());
        let first = scenario
            .workers
            .start(selection, &format!("{key}-w1"), &[])
            .expect("the first worker starts");
        let first_pid = scenario.workers.pid(first);
        let old_id = live_worker_id(&app, first_pid).await;
        let started = when_range_open(async || {
            app.start(program::run_call(mode, RunIn { key: key.clone() }))
                .await
        })
        .await;
        let root = match started {
            StartOutcome::Started(started) => started.run,
            other => panic!("start of {key}: {other:?}"),
        };
        let _starts = wait_body_starts(&url, "hold", &key, 1).await;
        let hold_made = mix::task_step_run_id(&app, &root, 1).await;
        let hold_run = program::hold_ref(hold_made);
        let mut exits: Option<ExitTimes> = None;
        let (second, new_id, first_attempt_code) = if fault == "kill_worker_step" {
            // The peer runs before the kill, so it can retry the held step as soon as the engine lets it.
            let second = scenario
                .workers
                .start(selection, &format!("{key}-w2"), &[])
                .expect("the second worker starts");
            let new_id = live_worker_id(&app, scenario.workers.pid(second)).await;
            let children = scenario
                .workers
                .get(first)
                .descendants()
                .expect("the children of the first worker");
            let watch = ExitWatch::start(&url, children).await;
            let _exit = scenario
                .workers
                .get(first)
                .kill_parent()
                .expect("the kill of the first worker");
            let _retry = wait_body_starts(&url, "hold", &key, 2).await;
            let running = watch.still_running();
            exits = Some(watch.stop().await);
            // guarantee: RR5
            assert!(
                running.is_empty(),
                "{key}: children of the killed worker ran beside the retry: {running:?}"
            );
            let leaked = scenario
                .workers
                .get(first)
                .leaked_children()
                .expect("the leaked children of the first worker");
            // guarantee: L12
            assert!(
                leaked.is_empty(),
                "{key}: a child survived the kill: {leaked:?}"
            );
            (second, new_id, BuiltInCode::AttemptLostWithWorker)
        } else {
            let exit = scenario
                .workers
                .get(first)
                .terminate()
                .expect("the stop of the first worker");
            let worker_log = scenario.workers.get(first).log_tail();
            // The serving client installs the core's log subscriber: a worker writes its boot lines to stderr.
            // guarantee: RR4
            assert!(
                worker_log.contains("worker boot:"),
                "{key}: the worker wrote no core log line: {worker_log}"
            );
            match exit {
                WorkerExit::Code(code) => {
                    assert_eq!(code, 0, "{key}: worker exit code {code}: {worker_log}")
                }
                other => panic!("{key}: worker exit {other:?}"),
            }
            let leaked = scenario
                .workers
                .get(first)
                .leaked_children()
                .expect("the leaked children of the first worker");
            assert!(
                leaked.is_empty(),
                "{key}: a child survived the stop: {leaked:?}"
            );
            let second = scenario
                .workers
                .start(selection, &format!("{key}-w2"), &[])
                .expect("the second worker starts");
            let new_id = live_worker_id(&app, scenario.workers.pid(second)).await;
            (second, new_id, BuiltInCode::AttemptLostAtWorkerShutdown)
        };
        perennial_e2e::ledger::open_gate(&url, &hold_gate(&key))
            .await
            .expect("the hold gate opens");
        let end = match wait_for_end(&app, &root, RECOVERY_BOUND).await {
            Ok(end) => end,
            Err(failure) => panic!("{key}: the run did not complete: {failure}"),
        };
        let expected = Done { key: key.clone() };
        assert_eq!(end, expected, "{key}: the run value");
        invariants::check_workflow_end(
            &app,
            &root,
            RunEndKind::Completed,
            &completed_text(&expected),
        )
        .await;
        outcomes.push((key.clone(), root.clone()));

        // crash_traceable: the held step lost attempt 1 on the killed/drained worker, then completed on the next.
        let hold_facts = invariants::attempts(&app, &hold_run).await;
        assert_eq!(hold_facts.len(), 2, "{key}: {hold_facts:?}");
        check_first_attempt_lost(
            &hold_facts[0],
            first_attempt_code,
            &old_id,
            &format!("{key} hold"),
        );
        let second_attempt = match &hold_facts[1] {
            AttemptFacts::Ended(ended) => ended,
            other => panic!("{key}: {other}"),
        };
        assert!(
            matches!(second_attempt.end, AttemptEnd::Completed { .. }),
            "{key}: {:?}",
            second_attempt.end
        );
        assert_eq!(
            second_attempt.worker, new_id,
            "{key}: second attempt {second_attempt:?}"
        );
        if let Some(exits) = exits {
            let gone_by = exits.all_gone_by();
            // guarantee: RR5
            assert!(
                second_attempt.claimed_at >= gone_by,
                "{key}: the retry was claimed at {}, the last child was gone at {gone_by}",
                second_attempt.claimed_at
            );
        }

        let step_made = invariants::step_run_id(&app, &root, StepAddress::Number(2)).await;
        let step_made = match step_made {
            Some(made) => made,
            None => panic!("{key}: step made no run"),
        };
        let step_run = program::step_ref(task_id(step_made, &format!("{key} step")));
        let step_facts = invariants::attempts(&app, &step_run).await;
        assert_eq!(step_facts.len(), 1, "{key}: {step_facts:?}");
        let step_attempt = match &step_facts[0] {
            AttemptFacts::Ended(ended) => ended,
            other => panic!("{key}: {other}"),
        };
        assert!(
            matches!(step_attempt.end, AttemptEnd::Completed { .. }),
            "{key}: {:?}",
            step_attempt.end
        );
        assert_eq!(
            step_attempt.worker, new_id,
            "{key}: step attempt {step_attempt:?}"
        );
        step_runs.push(AttemptsOfBody {
            label: body_key("step", key.as_str()),
            attempts: step_facts,
        });

        let exit = scenario
            .workers
            .get(second)
            .terminate()
            .expect("the stop of the replacement worker");
        let worker_log = scenario.workers.get(second).log_tail();
        match exit {
            WorkerExit::Code(code) => assert_eq!(
                code, 0,
                "{key}: replacement worker exit code {code}: {worker_log}"
            ),
            other => panic!("{key}: replacement worker exit {other:?}"),
        }
        let leaked = scenario
            .workers
            .get(second)
            .leaked_children()
            .expect("the leaked children of the replacement worker");
        assert!(
            leaked.is_empty(),
            "{key}: a child survived the replacement stop: {leaked:?}"
        );
    }

    let fresh = producer(program::definitions(mode), &url).expect("the fresh producer");
    for (key, root) in &outcomes {
        let expected = Done { key: key.clone() };
        assert_eq!(
            invariants::read_text(&fresh, root).await,
            completed_text(&expected),
            "{key}: a fresh app read"
        );
    }
    fresh.close().await;

    let mut effects = EffectSet::new();
    let _ = effects.insert("step".to_owned(), keys.iter().cloned().collect());
    invariants::check_effects_once(&url, &effects).await;
    let mut expected_starts = BTreeMap::new();
    for key in &keys {
        let _ = expected_starts.insert(body_key("hold", key.as_str()), 2);
        let _ = expected_starts.insert(body_key("step", key.as_str()), 1);
    }
    invariants::check_body_starts(&url, &expected_starts).await;
    check_attempts_match_ledger(&url, &step_runs, &[]).await;
    invariants::check_tokens_grow(&url, "hold", &[]).await;
    invariants::check_tokens_grow(&url, "step", &[]).await;
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => wrk_02_isolated,
        SharedAsync => wrk_02_shared_async,
    ]
);
