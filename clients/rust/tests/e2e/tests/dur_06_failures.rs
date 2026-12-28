//! Scenario DUR-06 (durable): every built-in end of a step body reaches the durable body typed, and no run is left
//! running.

use std::collections::BTreeMap;

use perennial::{
    AttemptFacts, Client, NoError, Origin, RunEndKind, StepKind, WaitError,
    sets::DurableRunEndReason,
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer};
use perennial_e2e::helpers::wait_for_end;
use perennial_e2e::invariants::{
    self, BodyKey, StepAddress, body_key, completed_text, effect_set, task_id,
};
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::mix;
use perennial_e2e::programs::failures::{self as program, Catalogue, CatalogueIn, CatalogueRef};
use perennial_e2e::selection::{Mode, Program, Selection};
use perennial_e2e::{scenario_per_mode, scenario_per_mode_ignored};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const WORKING_STEPS: [&str; 6] = [
    "raises",
    "times_out",
    "drops_refusal",
    "returns_refusal",
    "exhausts",
    "blocked_by_deadline",
];
const SUPPORTED_WORKING_STEPS: [&str; 5] = [
    "raises",
    "times_out",
    "returns_refusal",
    "exhausts",
    "blocked_by_deadline",
];
const TYPE_STEPS: [&str; 4] = ["wrong_type", "unencodable", "returns_none", "too_large"];
const EXPRESSIBLE_TYPE_STEPS: [&str; 3] = ["wrong_type", "unencodable", "too_large"];

fn expected_end(name: &str, mode: Mode) -> String {
    let end = match name {
        "raises" => "UNHANDLED_EXCEPTION",
        // The types of this client rule out a value of another type: both steps return a value that does not encode.
        "wrong_type" | "unencodable" => "RETURN_VALUE_NOT_STORABLE",
        "returns_none" => "RETURN_NOT_A_TASK_RESULT",
        "times_out" => {
            if mode == Mode::SharedThread {
                "TASK_STUCK"
            } else {
                "TASK_TIMEOUT"
            }
        }
        "too_large" => "RESULT_TOO_LARGE",
        "drops_refusal" => "UNHANDLED_FAILED_OUTCOME",
        "returns_refusal" => "FAILED_OUTCOME_RETURNED",
        "exhausts" => "FLAKY",
        "blocked_by_deadline" => "LATE",
        other => panic!("the catalogue has no step {other}"),
    };
    end.to_owned()
}

fn expected_attempts(name: &str) -> usize {
    match name {
        "exhausts" => 3,
        "raises"
        | "wrong_type"
        | "unencodable"
        | "returns_none"
        | "times_out"
        | "too_large"
        | "drops_refusal"
        | "returns_refusal"
        | "blocked_by_deadline" => 1,
        other => panic!("the catalogue has no step {other}"),
    }
}

async fn run_names(
    app: &Client,
    mode: Mode,
    names: &[&str],
) -> (
    CatalogueRef,
    Result<Catalogue, WaitError<NoError, DurableRunEndReason>>,
) {
    let input = CatalogueIn {
        names: names.iter().map(|name| (*name).to_owned()).collect(),
    };
    let run = mix::start_run(app, || program::catalogue_call(mode, input.clone())).await;
    let end = wait_for_end(app, &run, STEP_BOUND * 2).await;
    (run, end)
}

async fn check_steps(
    app: &Client,
    run: &CatalogueRef,
    names: &[&str],
    mode: Mode,
) -> BTreeMap<BodyKey, usize> {
    let task_numbers: Vec<u32> = invariants::steps(app, run)
        .await
        .into_iter()
        .filter(|step| step.kind() == StepKind::Task)
        .map(|step| step.number())
        .collect();
    // guarantee: B07
    assert_eq!(task_numbers.len(), names.len(), "{task_numbers:?}");
    let mut starts: BTreeMap<BodyKey, usize> = BTreeMap::new();
    for (number, name) in task_numbers.iter().zip(names.iter()) {
        let made = invariants::step_run_id(app, run, StepAddress::Number(*number))
            .await
            .unwrap_or_else(|| panic!("{name}: step {number} made no run"));
        let id = task_id(made, name);
        let reference = program::task_ref(name, id);
        let attempts = invariants::attempts(app, &reference).await;
        // guarantee: RR2
        assert_eq!(
            attempts.len(),
            expected_attempts(name),
            "{name}: attempts {attempts:?}"
        );
        // guarantee: E5
        assert!(
            attempts
                .iter()
                .all(|attempt| matches!(attempt, AttemptFacts::Ended(_))),
            "{name}: attempts {attempts:?}"
        );
        let _previous = starts.insert(body_key(name, "step"), attempts.len());
        let text = program::step_outcome_text(mode, app, run, *number, name).await;
        // guarantee: E6
        // guarantee: R16
        assert_eq!(text, expected_end(name, mode), "{name}: step outcome");
    }
    starts
}

async fn scenario_with(mode: Mode, names: &[&str]) {
    let mut scenario = Scenario::start(WORKER, "dur06")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Failures, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _id = live_worker_id(&app, pid).await;
    let (run, end) = run_names(&app, mode, names).await;
    let expected = Catalogue {
        ends: names.iter().map(|name| expected_end(name, mode)).collect(),
    };
    match end {
        Ok(actual) => {
            // guarantee: K1
            assert_eq!(actual, expected, "failure_catalogue end")
        }
        Err(failure) => panic!("failure_catalogue end: {failure}"),
    }
    invariants::check_workflow_end(
        &app,
        &run,
        RunEndKind::Completed,
        &completed_text(&expected),
    )
    .await;
    let fresh = producer(program::definitions(mode), &url).expect("the fresh app");
    // guarantee: T04p
    assert_eq!(
        invariants::read_text(&fresh, &run).await,
        invariants::read_text(&app, &run).await,
        "a fresh app read another outcome"
    );
    fresh.close().await;
    let starts = check_steps(&app, &run, names, mode).await;
    invariants::check_effects_once(&url, &effect_set(&[])).await;
    invariants::check_body_starts(&url, &starts).await;
    invariants::check_origin(&app, &run, &Origin::SentByCaller).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

async fn scenario(mode: Mode) {
    scenario_with(mode, &WORKING_STEPS).await;
}

scenario_per_mode_ignored!(
    scenario,
    ignore = "Planned difference: a Rust body cannot end UNHANDLED_FAILED_OUTCOME. A dropped outcome is a compile refusal (`#[must_use]` outcomes, `unused_must_use` denied on the body that `#[perennial::workflow]` owns). The step here discards the outcome with `let _outcome = ..`, an explicit discard that compiles, so it completes COMPLETED; known_gap_the_dropped_refusal_and_returns_none_steps_complete_* pins that.",
    [
        Isolated => dur_06_every_built_in_end_of_a_step_body_reaches_the_durable_body_typed_isolated,
        SharedAsync => dur_06_every_built_in_end_of_a_step_body_reaches_the_durable_body_typed_shared_async,
        SharedThread => dur_06_every_built_in_end_of_a_step_body_reaches_the_durable_body_typed_shared_thread,
    ]
);

async fn supported_working(mode: Mode) {
    scenario_with(mode, &SUPPORTED_WORKING_STEPS).await;
}

scenario_per_mode!(
    supported_working,
    [
        Isolated => dur_06_the_expressible_working_steps_end_as_specified_isolated,
        SharedAsync => dur_06_the_expressible_working_steps_end_as_specified_shared_async,
        SharedThread => dur_06_the_expressible_working_steps_end_as_specified_shared_thread,
    ]
);

async fn type_spec(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "dur06type")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Failures, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _id = live_worker_id(&app, pid).await;
    let mut problems: Vec<String> = Vec::new();
    for name in TYPE_STEPS {
        let (run, end) = run_names(&app, mode, &[name]).await;
        let expected = Catalogue {
            ends: vec![expected_end(name, mode)],
        };
        match end {
            Ok(actual) if actual == expected => {}
            Ok(actual) => problems.push(format!(
                "{name}: {actual:?}: {}",
                perennial_e2e::helpers::describe_run(&app, &run).await
            )),
            Err(failure) => problems.push(format!("{name}: {failure}")),
        }
    }
    // guarantee: D35p
    assert!(problems.is_empty(), "{problems:?}");
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode_ignored!(
    type_spec,
    ignore = "Planned difference: RETURN_NOT_A_TASK_RESULT cannot occur in the Rust types: a task body returns Result<Output, AttemptStop<E>> and has no value that is not a task result. The port represents returns_none as a Value and the step completes COMPLETED (pinned by known_gap_the_dropped_refusal_and_returns_none_steps_complete_*). The wrong_type, unencodable and too_large steps are checked by dur_06_the_expressible_type_failure_steps_*.",
    [
        Isolated => dur_06_type_failures_of_a_return_value_reach_the_durable_body_typed_isolated,
        SharedAsync => dur_06_type_failures_of_a_return_value_reach_the_durable_body_typed_shared_async,
        SharedThread => dur_06_type_failures_of_a_return_value_reach_the_durable_body_typed_shared_thread,
    ]
);

async fn expressible_types(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "dur06typeok")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Failures, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _id = live_worker_id(&app, pid).await;
    for name in EXPRESSIBLE_TYPE_STEPS {
        let (run, end) = run_names(&app, mode, &[name]).await;
        let expected = Catalogue {
            ends: vec![expected_end(name, mode)],
        };
        match end {
            Ok(actual) => {
                // guarantee: C13
                assert_eq!(
                    actual,
                    expected,
                    "{name}: {}",
                    perennial_e2e::helpers::describe_run(&app, &run).await
                )
            }
            Err(failure) => panic!("{name}: {failure}"),
        }
        if name == "too_large" {
            // No retry policy can name RESULT_TOO_LARGE, so the step has one attempt.
            let starts = check_steps(&app, &run, &[name], mode).await;
            // guarantee: T04p
            assert_eq!(
                starts,
                BTreeMap::from([(body_key(name, "step"), 1)]),
                "starts of the oversized result"
            );
            let body_starts = invariants::ledger_starts(&url, Some(name)).await;
            // guarantee: T04p
            assert_eq!(
                body_starts.len(),
                1,
                "starts of the oversized result: {body_starts:?}"
            );
        }
    }
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    expressible_types,
    [
        Isolated => dur_06_the_expressible_type_failure_steps_end_as_specified_isolated,
        SharedAsync => dur_06_the_expressible_type_failure_steps_end_as_specified_shared_async,
        SharedThread => dur_06_the_expressible_type_failure_steps_end_as_specified_shared_thread,
    ]
);

async fn gap_tests(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "dur06gap")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Failures, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _id = live_worker_id(&app, pid).await;
    for (name, expected) in [
        ("drops_refusal", "COMPLETED"),
        ("returns_none", "COMPLETED"),
    ] {
        let (_run, end) = run_names(&app, mode, &[name]).await;
        match end {
            Ok(actual) => {
                // guarantee: R1
                assert_eq!(
                    actual.ends,
                    vec![expected.to_owned()],
                    "{name} now behaves differently: {actual:?}"
                )
            }
            Err(failure) => panic!("{name}: {failure}"),
        }
    }
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    gap_tests,
    [
        Isolated => known_gap_the_dropped_refusal_and_returns_none_steps_complete_isolated,
        SharedAsync => known_gap_the_dropped_refusal_and_returns_none_steps_complete_shared_async,
        SharedThread => known_gap_the_dropped_refusal_and_returns_none_steps_complete_shared_thread,
    ]
);
