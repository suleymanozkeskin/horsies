//! Scenario GRF-02: join edge cases skip, fail and complete as the joins say.

use std::collections::BTreeSet;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use horsies::{
    Client, DefinitionRef, GraphRunEndReason, HorsiesDefect, NodeEndDeadline, NodeEndReason,
    Reason, RunEndKind, StepError, StepFacts, StepKind, StepRun, StepState, TaskRunRef,
    WaitAnswer, WaitError,
};
use horsies_e2e::harness::{Scenario, live_worker_id, producer, wait_until};
use horsies_e2e::helpers::wait_for_end;
use horsies_e2e::invariants::{
    self, body_key, completed_text, effect_set, task_id,
};
use horsies_e2e::ledger;
use horsies_e2e::liveness::STEP_BOUND;
use horsies_e2e::mix;
use horsies_e2e::programs::joins::{
    self as program, GraphChoice, GraphIn, GraphRunRef, Late, NodeIn, NodeOut, FAN_WIDTH,
};
use horsies_e2e::selection::{Mode, Program, Selection};
use horsies_e2e::{scenario_per_mode, scenario_per_mode_ignored};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const LATE: &str = "L";
const QUORUM: &str = "Q";
const ANY: &str = "A";
const END_ANY: &str = "EA";
const END_QUORUM: &str = "EQ";
const RETRY: &str = "R";
const FAN: &str = "F";

fn label_key(label: &str, node: &str) -> String {
    format!("{label}:{node}")
}

fn expected_ok() -> BTreeSet<String> {
    let mut ok = BTreeSet::from([
        label_key(END_ANY, "b"),
        label_key(END_ANY, "out"),
        label_key(END_QUORUM, "b"),
        label_key(END_QUORUM, "c"),
        label_key(END_QUORUM, "out"),
        label_key(FAN, "final"),
    ]);
    for n in 0..FAN_WIDTH {
        let _inserted = ok.insert(label_key(FAN, &format!("p{n}")));
    }
    ok
}

fn expected_boom() -> BTreeSet<String> {
    [
        label_key(QUORUM, "p1"),
        label_key(QUORUM, "p2"),
        label_key(ANY, "a1"),
        label_key(ANY, "a2"),
        label_key(ANY, "a3"),
        label_key(END_ANY, "a"),
        label_key(END_QUORUM, "a"),
    ]
    .into_iter()
    .collect()
}

async fn start_graph(app: &Client, mode: Mode, graph: GraphChoice, label: &str) -> GraphRunRef {
    mix::start_run(app, || {
        program::graph_call(
            mode,
            graph,
            GraphIn {
                label: label.to_owned(),
            },
        )
    })
    .await
}

async fn node_ok(
    app: &Client,
    run: &GraphRunRef,
    node: &str,
    definition: DefinitionRef<TaskRunRef<NodeIn, NodeOut, horsies::NoError>>,
) -> StepState<Result<NodeOut, StepError<horsies::NoError, NodeEndReason>>> {
    app.step(run, node.to_owned(), definition)
        .await
        .unwrap_or_else(|reason| panic!("node {node}: {reason}"))
}

fn is_skipped<T, E>(outcome: &Result<T, StepError<E, NodeEndReason>>) -> bool {
    matches!(
        outcome,
        Err(StepError::NotCompleted(not_completed))
            if matches!(not_completed.reason, NodeEndReason::NodeSkipped(_))
    )
}

fn is_unhandled_exception<T, E>(outcome: &Result<T, StepError<E, NodeEndReason>>) -> bool {
    matches!(
        outcome,
        Err(StepError::NotCompleted(not_completed))
            if matches!(&not_completed.reason,
                NodeEndReason::SystemFailure(reason) if reason.code.text() == "UNHANDLED_EXCEPTION")
    )
}

fn is_end_join_not_met<T, E>(
    outcome: &Result<T, WaitError<E, GraphRunEndReason>>,
) -> bool {
    matches!(
        outcome,
        Err(WaitError::NotCompleted(not_completed))
            if matches!(not_completed.reason, GraphRunEndReason::EndJoinNotMet(_))
    )
}

async fn check_node_skipped(
    app: &Client,
    run: &GraphRunRef,
    node: &str,
    definition: DefinitionRef<TaskRunRef<NodeIn, NodeOut, horsies::NoError>>,
) {
    let state = node_ok(app, run, node, definition).await;
    match &state.outcome {
        Some(outcome) => assert!(is_skipped(outcome), "{node}: {outcome:?}"),
        None => panic!("{node}: no outcome"),
    }
    assert!(matches!(state.facts, StepFacts::Skipped(_)), "{node}: {:?}", state.facts);
}

struct CatchUnwind<F: Future>(Pin<Box<F>>);

impl<F: Future> Future for CatchUnwind<F> {
    type Output = Result<F::Output, Box<dyn std::any::Any + Send>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match catch_unwind(AssertUnwindSafe(|| this.0.as_mut().poll(cx))) {
            Ok(Poll::Ready(value)) => Poll::Ready(Ok(value)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(payload)),
        }
    }
}

fn caught_text(payload: Box<dyn std::any::Any + Send>) -> String {
    match payload.downcast::<HorsiesDefect>() {
        Ok(defect) => defect.to_string(),
        Err(payload) => format!("non-HorsiesDefect payload: {payload:?}"),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LateCheck {
    Spec,
    KnownDefect,
}

async fn scenario(mode: Mode, late_check: LateCheck) {
    let label = match late_check {
        LateCheck::Spec => "grf02",
        LateCheck::KnownDefect => "grf02kd",
    };
    let mut scenario = Scenario::start(WORKER, label)
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let one_seat_selection = Selection::standard(Program::JoinsOneSeat, mode);
    let one_seat = scenario
        .workers
        .start(one_seat_selection, "w-one-seat", &[])
        .expect("the one-seat worker starts");
    let one_seat_pid = scenario.workers.pid(one_seat);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _id = live_worker_id(&app, one_seat_pid).await;

    // compose_end graph>task|deadline_passed: the node `late` waits behind `blocker`, which holds the only seat
    // longer than the start-by time of `late`: its deadline passes before any attempt.
    let late_run = start_graph(&app, mode, GraphChoice::Late, LATE).await;
    let late_end = wait_for_end(&app, &late_run, STEP_BOUND).await;
    assert!(is_end_join_not_met(&late_end), "{late_end:?}");
    let blocker = node_ok(&app, &late_run, "blocker", program::blocker_definition()).await;
    match blocker.outcome {
        Some(Ok(NodeOut { node })) => assert_eq!(node, "blocker"),
        other => panic!("blocker: {other:?}"),
    }
    match late_check {
        LateCheck::Spec => {
            let late = node_ok(&app, &late_run, "late", program::late_definition()).await;
            match &late.outcome {
                Some(Err(StepError::NotCompleted(not_completed))) => assert_eq!(
                    not_completed.reason.code().text(),
                    "DEADLINE_PASSED_BEFORE_ATTEMPT",
                    "{:?}",
                    not_completed.reason
                ),
                other => panic!("late: {other:?}"),
            }
            match &late.facts {
                StepFacts::Ended(ended) => {
                    assert!(matches!(ended.run, StepRun::StepHasRun(_)), "{ended:?}")
                }
                other => panic!("late facts: {other}"),
            }
        }
        LateCheck::KnownDefect => {
            let steps = invariants::steps(&app, &late_run).await;
            let late_facts = steps
                .iter()
                .find(|step| step.node() == Some("late"))
                .unwrap_or_else(|| panic!("node late not listed: {steps:?}"));
            match late_facts {
                StepFacts::Ended(ended) => {
                    assert_eq!(ended.end, RunEndKind::Failed, "late facts end changed: {ended:?}");
                    assert!(matches!(ended.run, StepRun::StepHasRun(_)), "{ended:?}");
                }
                other => panic!("late facts: {other}"),
            }
            let read = CatchUnwind(Box::pin(app.step(
                &late_run,
                "late".to_owned(),
                program::late_definition(),
            )))
            .await;
            match read {
                Ok(Ok(state)) => panic!("late node outcome no longer panics: {state:?}"),
                Ok(Err(reason)) => panic!("late node outcome refused: {reason}"),
                Err(payload) => {
                    let text = caught_text(payload);
                    assert!(
                        text.contains("DEADLINE_PASSED_BEFORE_ATTEMPT")
                            && text.contains("outside the code set NodeEndFailure"),
                        "the late node read defect changed: {text}"
                    );
                }
            }
        }
    }
    let _exit = scenario
        .workers
        .get(one_seat)
        .terminate()
        .expect("the one-seat worker terminates");

    let selection = Selection::standard(Program::Joins, mode);
    let many = scenario
        .workers
        .start(selection, "w-many", &[])
        .expect("the many worker starts");
    let many_pid = scenario.workers.pid(many);
    let _id = live_worker_id(&app, many_pid).await;

    // G2 quorum: after two failed parents, QuorumOf(3, p1, p2, p3) cannot hold: `after` is skipped while p3 is
    // still at its gate, and the run is still open.
    let quorum_run = start_graph(&app, mode, GraphChoice::Quorum, QUORUM).await;
    wait_until(
        async || match app.step(&quorum_run, "after".to_owned(), program::ok_definition()).await {
            Ok(found) if matches!(found.facts, StepFacts::Skipped(_)) => Some(()),
            _ => None,
        },
        STEP_BOUND,
        "the quorum node skipped before its third parent ended",
    )
    .await;
    let slow_starts = invariants::ledger_starts(&url, Some("slow")).await;
    assert!(slow_starts.iter().any(|start| start.key == label_key(QUORUM, "p3")));
    let effects = ledger::effects(&url).await.expect("effects");
    assert!(!effects.iter().any(|effect| effect.effect == "slow"));
    match app.wait(&quorum_run, Duration::ZERO).await {
        Ok(WaitAnswer::StillOpen(open)) => assert!(
            matches!(open.state, horsies::WorkflowRunStateCode::Active | horsies::WorkflowRunStateCode::Ending),
            "{:?}",
            open.state
        ),
        other => panic!("quorum still open: {other:?}"),
    }
    let quorum_end = wait_for_end(&app, &quorum_run, STEP_BOUND).await;
    assert!(is_end_join_not_met(&quorum_end), "{quorum_end:?}");
    for node in ["p1", "p2"] {
        let state = node_ok(&app, &quorum_run, node, program::boom_definition()).await;
        assert!(
            matches!(&state.outcome, Some(outcome) if is_unhandled_exception(outcome)),
            "{node}: {:?}",
            state.outcome
        );
    }
    let stopped = node_ok(&app, &quorum_run, "p3", program::slow_definition())
        .await
        .outcome;
    match stopped {
        Some(Err(StepError::NotCompleted(not_completed))) => match &not_completed.reason {
            NodeEndReason::Cancelled(cancelled) => assert_eq!(
                cancelled.code.text(),
                "CANCELLED_BY_WORKFLOW_ENDING",
                "{cancelled:?}"
            ),
            other => panic!("p3 stop reason: {other:?}"),
        },
        other => panic!("p3 outcome: {other:?}"),
    }

    // Any-of whose members all fail: the node is skipped and the graph fails.
    let any_run = start_graph(&app, mode, GraphChoice::Any, ANY).await;
    let any_end = wait_for_end(&app, &any_run, STEP_BOUND).await;
    assert!(is_end_join_not_met(&any_end));
    for node in ["a1", "a2", "a3"] {
        let state = node_ok(&app, &any_run, node, program::boom_definition()).await;
        assert!(
            matches!(&state.outcome, Some(outcome) if is_unhandled_exception(outcome)),
            "{node}"
        );
    }
    check_node_skipped(&app, &any_run, "after", program::ok_definition()).await;

    // End joins with AnyOf and QuorumOf complete the graph although one member failed.
    let end_any_run = start_graph(&app, mode, GraphChoice::EndAny, END_ANY).await;
    let end_quorum_run = start_graph(&app, mode, GraphChoice::EndQuorum, END_QUORUM).await;
    let end_any = wait_for_end(&app, &end_any_run, STEP_BOUND).await;
    let end_quorum = wait_for_end(&app, &end_quorum_run, STEP_BOUND).await;
    let expected_out = NodeOut {
        node: "out".to_owned(),
    };
    match end_any {
        Ok(actual) => assert_eq!(actual, expected_out, "end_any"),
        Err(failure) => panic!("end_any: {failure}"),
    }
    match end_quorum {
        Ok(actual) => assert_eq!(actual, expected_out, "end_quorum"),
        Err(failure) => panic!("end_quorum: {failure}"),
    }
    let end_any_a = node_ok(&app, &end_any_run, "a", program::boom_definition()).await;
    assert!(matches!(&end_any_a.outcome, Some(outcome) if is_unhandled_exception(outcome)));
    let end_quorum_a = node_ok(&app, &end_quorum_run, "a", program::boom_definition()).await;
    assert!(matches!(&end_quorum_a.outcome, Some(outcome) if is_unhandled_exception(outcome)));

    // A retry that the every-attempt deadline stops: the node ends with its declared error, its dependent is skipped.
    let retry_run = start_graph(&app, mode, GraphChoice::Retry, RETRY).await;
    let retry_end = wait_for_end(&app, &retry_run, STEP_BOUND).await;
    assert!(is_end_join_not_met(&retry_end), "{retry_end:?}");
    let flaky_state = app
        .step(&retry_run, "flaky".to_owned(), program::flaky_definition())
        .await
        .expect("the flaky node");
    match &flaky_state.outcome {
        Some(Err(StepError::Failed(Late::Late { node }))) => assert_eq!(node, "flaky"),
        other => panic!("flaky: {other:?}"),
    }
    check_node_skipped(&app, &retry_run, "after", program::ok_definition()).await;
    let flaky_run = match &flaky_state.facts {
        StepFacts::Ended(ended) => match &ended.run {
            StepRun::StepHasRun(made) => made.run.clone(),
            other => panic!("flaky run: {other:?}"),
        },
        other => panic!("flaky facts: {other}"),
    };
    let flaky_attempts = invariants::attempts(
        &app,
        &program::flaky_ref(task_id(flaky_run, "flaky")),
    )
    .await;
    assert_eq!(flaky_attempts.len(), 1, "{flaky_attempts:?}");

    // A fan-in of fifty parents into one join step.
    let fan_run = start_graph(&app, mode, GraphChoice::Fan, FAN).await;
    let fan_end = wait_for_end(&app, &fan_run, STEP_BOUND * 2).await;
    let expected_final = NodeOut {
        node: "final".to_owned(),
    };
    match fan_end {
        Ok(actual) => assert_eq!(actual, expected_final, "fan"),
        Err(failure) => panic!("fan: {failure}"),
    }
    let fan_steps = invariants::steps(&app, &fan_run).await;
    let joins = fan_steps.iter().filter(|step| step.kind() == StepKind::Join).count();
    let tasks = fan_steps.iter().filter(|step| step.kind() == StepKind::Task).count();
    assert_eq!(joins, 1);
    assert_eq!(tasks, FAN_WIDTH + 1);

    // outcome_everywhere for every run, and a fresh app.
    for run in [&late_run, &quorum_run, &any_run, &retry_run] {
        let _ = invariants::check_end_reads(
            &app,
            run,
            RunEndKind::Failed,
            |waited| {
                matches!(
                    waited,
                    Err(WaitError::NotCompleted(not_completed))
                        if matches!(not_completed.reason, GraphRunEndReason::EndJoinNotMet(_))
                )
            },
            "a failed graph",
        )
        .await;
    }
    invariants::check_workflow_end(
        &app,
        &end_any_run,
        RunEndKind::Completed,
        &completed_text(&expected_out),
    )
    .await;
    invariants::check_workflow_end(
        &app,
        &end_quorum_run,
        RunEndKind::Completed,
        &completed_text(&expected_out),
    )
    .await;
    invariants::check_workflow_end(
        &app,
        &fan_run,
        RunEndKind::Completed,
        &completed_text(&expected_final),
    )
    .await;
    let fresh = producer(program::definitions(mode), &url).expect("the fresh app");
    for run in [&end_any_run, &end_quorum_run, &fan_run] {
        assert_eq!(
            invariants::read_text(&fresh, run).await,
            invariants::read_text(&app, run).await,
            "a fresh app read another outcome"
        );
    }
    fresh.close().await;

    // effects_once and bodies_bounded.
    let ok_keys = expected_ok();
    let ok_refs: Vec<&str> = ok_keys.iter().map(String::as_str).collect();
    let late_blocker_key = label_key(LATE, "blocker");
    let blocker_refs = [late_blocker_key.as_str()];
    invariants::check_effects_once(
        &url,
        &effect_set(&[("ok", &ok_refs), ("blocker", &blocker_refs)]),
    )
    .await;
    let mut starts: std::collections::BTreeMap<invariants::BodyKey, usize> = std::collections::BTreeMap::new();
    for key in &ok_keys {
        let _previous = starts.insert(body_key("ok", key), 1);
    }
    for key in &expected_boom() {
        let _previous = starts.insert(body_key("boom", key), 1);
    }
    let _previous = starts.insert(body_key("slow", &label_key(QUORUM, "p3")), 1);
    let _previous = starts.insert(body_key("blocker", &late_blocker_key), 1);
    let _previous = starts.insert(body_key("flaky", &label_key(RETRY, "flaky")), 1);
    invariants::check_body_starts(&url, &starts).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

async fn scenario_spec(mode: Mode) {
    scenario(mode, LateCheck::Spec).await;
}

scenario_per_mode_ignored!(
    scenario_spec,
    ignore = "Rust client defect: a node whose start-by deadline passes before an attempt has a task run end cause BuiltIn(DeadlinePassedBeforeAttempt); reading its node outcome panics with a HorsiesDefect (the end reason is outside the end reasons NodeEndReason) instead of NotCompleted(DeadlinePassed(DeadlinePassedBeforeAttempt)), and its step facts read end FAILED, not DEADLINE_PASSED (the Python BUG_NODE_DEADLINE xfail).",
    [
        Isolated => grf_02_join_edge_cases_isolated,
        SharedAsync => grf_02_join_edge_cases_shared_async,
    ]
);

async fn known_defect_scenario(mode: Mode) {
    scenario(mode, LateCheck::KnownDefect).await;
}

scenario_per_mode!(
    known_defect_scenario,
    [
        Isolated => known_defect_a_node_that_misses_its_start_by_time_panics_on_read_isolated,
        SharedAsync => known_defect_a_node_that_misses_its_start_by_time_panics_on_read_shared_async,
    ]
);

async fn repro_deadline(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "grf02dead")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::JoinsOneSeat, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _id = live_worker_id(&app, pid).await;
    let run = start_graph(&app, mode, GraphChoice::Late, LATE).await;
    let _end = wait_for_end(&app, &run, STEP_BOUND).await;
    let late = node_ok(&app, &run, "late", program::late_definition()).await;
    match &late.outcome {
        Some(Err(StepError::NotCompleted(not_completed))) => match &not_completed.reason {
            NodeEndReason::DeadlinePassed(reason) => {
                assert_eq!(reason.code, NodeEndDeadline::DeadlinePassedBeforeAttempt)
            }
            other => panic!("late reason: {other:?}"),
        },
        other => panic!("late outcome: {other:?}"),
    }
    match &late.facts {
        StepFacts::Ended(ended) => assert_eq!(ended.end, RunEndKind::DeadlinePassed),
        other => panic!("late facts: {other}"),
    }
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode_ignored!(
    repro_deadline,
    ignore = "Rust client defect: a node whose start-by deadline passes before an attempt has a task run end cause BuiltIn(DeadlinePassedBeforeAttempt); reading its node outcome panics with a HorsiesDefect instead of NotCompleted(DeadlinePassed(DeadlinePassedBeforeAttempt)), and its step facts read end FAILED, not DEADLINE_PASSED (the Python BUG_NODE_DEADLINE xfail).",
    [
        Isolated => grf_02_repro_a_node_that_misses_its_start_by_time_reads_deadline_passed_isolated,
        SharedAsync => grf_02_repro_a_node_that_misses_its_start_by_time_reads_deadline_passed_shared_async,
    ]
);
