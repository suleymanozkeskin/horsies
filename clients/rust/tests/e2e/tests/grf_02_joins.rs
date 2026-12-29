//! Scenario GRF-02: join edge cases skip, fail and complete as the joins say.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use perennial::{
    Client, DefinitionRef, LimitKey, LimitRole, PageRequest, Reason, RunEndKind, RunId,
    SignalOutcome, StepError, StepFacts, StepKind, StepRun, StepState, TaskRunRef, WaitAnswer,
    WaitError, WorkflowRunEvent,
    sets::{GraphRunEndReason, NodeEndDeadline, NodeEndReason},
};
use perennial_e2e::flt_helpers::start_run;
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until};
use perennial_e2e::helpers::{wait_body_keys, wait_for_end};
use perennial_e2e::invariants::{
    self, BodyKey, StepAddress, body_key, completed_text, effect_set, task_id,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::mix;
use perennial_e2e::programs::joins::{
    self as program, FAN_WIDTH, GraphChoice, GraphIn, GraphRunRef, Late, NodeIn, NodeOut, slow_gate,
};
use perennial_e2e::programs::siblings;
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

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
    definition: DefinitionRef<TaskRunRef<NodeIn, NodeOut, perennial::NoError>>,
) -> StepState<Result<NodeOut, StepError<perennial::NoError, NodeEndReason>>> {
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
                NodeEndReason::BuiltInFailure(reason) if reason.code.text() == "UNHANDLED_EXCEPTION")
    )
}

fn is_end_join_not_met<T, E>(outcome: &Result<T, WaitError<E, GraphRunEndReason>>) -> bool {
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
    definition: DefinitionRef<TaskRunRef<NodeIn, NodeOut, perennial::NoError>>,
) {
    let state = node_ok(app, run, node, definition).await;
    match &state.outcome {
        Some(outcome) => {
            // guarantee: G1
            assert!(is_skipped(outcome), "{node}: {outcome:?}")
        }
        None => panic!("{node}: no outcome"),
    }
    // guarantee: G2
    assert!(
        matches!(state.facts, StepFacts::Skipped(_)),
        "{node}: {:?}",
        state.facts
    );
}

async fn scenario(mode: Mode) {
    let label = "grf02";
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
    // guarantee: G11
    assert!(is_end_join_not_met(&late_end), "{late_end:?}");
    let blocker = node_ok(&app, &late_run, "blocker", program::blocker_definition()).await;
    match blocker.outcome {
        Some(Ok(NodeOut { node })) => {
            // guarantee: C11
            assert_eq!(node, "blocker")
        }
        other => panic!("blocker: {other:?}"),
    }
    let late = node_ok(&app, &late_run, "late", program::late_definition()).await;
    match &late.outcome {
        Some(Err(StepError::NotCompleted(not_completed))) => {
            // guarantee: C13
            assert_eq!(
                not_completed.reason.code().text(),
                "DEADLINE_PASSED_BEFORE_ATTEMPT",
                "{:?}",
                not_completed.reason
            )
        }
        other => panic!("late: {other:?}"),
    }
    match &late.facts {
        StepFacts::Ended(ended) => {
            // guarantee: G13p
            assert!(matches!(ended.run, StepRun::StepHasRun(_)), "{ended:?}")
        }
        other => panic!("late facts: {other}"),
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
        async || match app
            .step(&quorum_run, "after".to_owned(), program::ok_definition())
            .await
        {
            Ok(found) if matches!(found.facts, StepFacts::Skipped(_)) => Some(()),
            _ => None,
        },
        STEP_BOUND,
        "the quorum node skipped before its third parent ended",
    )
    .await;
    let slow_starts = invariants::ledger_starts(&url, Some("slow")).await;
    assert!(
        slow_starts
            .iter()
            .any(|start| start.key == label_key(QUORUM, "p3"))
    );
    let effects = ledger::effects(&url).await.expect("effects");
    assert!(!effects.iter().any(|effect| effect.effect == "slow"));
    match app.wait(&quorum_run, Duration::ZERO).await {
        Ok(WaitAnswer::StillOpen(open)) => assert!(
            matches!(
                open.state,
                perennial::WorkflowRunStateCode::Active | perennial::WorkflowRunStateCode::Ending
            ),
            "{:?}",
            open.state
        ),
        other => panic!("quorum still open: {other:?}"),
    }
    ledger::open_gate(&url, &slow_gate(QUORUM))
        .await
        .expect("the gate of p3 opens");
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
    // The graph fails before its third parent ends, and lets it finish: p3 keeps its result.
    match node_ok(&app, &quorum_run, "p3", program::slow_definition())
        .await
        .outcome
    {
        Some(Ok(NodeOut { node })) => assert_eq!(node, "p3"),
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
            StepRun::StepHasRun(made) => made.run_id.clone(),
            other => panic!("flaky run: {other:?}"),
        },
        other => panic!("flaky facts: {other}"),
    };
    let flaky_attempts =
        invariants::attempts(&app, &program::flaky_ref(task_id(flaky_run, "flaky"))).await;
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
    let joins = fan_steps
        .iter()
        .filter(|step| step.kind() == StepKind::Join)
        .count();
    let tasks = fan_steps
        .iter()
        .filter(|step| step.kind() == StepKind::Task)
        .count();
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
    let finished_parent_key = label_key(QUORUM, "p3");
    let slow_refs = [finished_parent_key.as_str()];
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("ok", &ok_refs),
            ("blocker", &blocker_refs),
            ("slow", &slow_refs),
        ]),
    )
    .await;
    let mut starts: std::collections::BTreeMap<invariants::BodyKey, usize> =
        std::collections::BTreeMap::new();
    for key in &ok_keys {
        let _previous = starts.insert(body_key("ok", key), 1);
    }
    for key in &expected_boom() {
        let _previous = starts.insert(body_key("boom", key), 1);
    }
    let _previous = starts.insert(body_key("slow", &finished_parent_key), 1);
    let _previous = starts.insert(body_key("blocker", &late_blocker_key), 1);
    let _previous = starts.insert(body_key("flaky", &label_key(RETRY, "flaky")), 1);
    invariants::check_body_starts(&url, &starts).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => grf_02_join_edge_cases_isolated,
        SharedAsync => grf_02_join_edge_cases_shared_async,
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

scenario_per_mode!(
    repro_deadline,
    [
        Isolated => grf_02_repro_a_node_that_misses_its_start_by_time_reads_deadline_passed_isolated,
        SharedAsync => grf_02_repro_a_node_that_misses_its_start_by_time_reads_deadline_passed_shared_async,
    ]
);

/// The runs of the run limit of `siblings`: the holder of its one place, then the runs that wait, in their order.
async fn line_of_turns(app: &Client) -> Vec<RunId> {
    let mut line = Vec::new();
    for role in [LimitRole::HoldsPlace, LimitRole::WaitsForPlace] {
        let page = PageRequest::first(invariants::PAGE_SIZE);
        let found = app
            .limits()
            .list_runs(siblings::TURNS_LIMIT_NAME, LimitKey::All, Some(role), page)
            .await
            .unwrap_or_else(|reason| panic!("the {role:?} runs of the limit: {reason}"));
        line.extend(found.items.iter().map(perennial::RunSummary::run_id));
    }
    line
}

/// The end of one node makes every sibling ready. The line of the run limit that the tasks and the child runs share, and
/// the records of the nodes that make no task run, both have the order of the declaration.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grf_02_siblings_of_every_kind_that_one_wake_up_makes_ready_are_dispatched_in_declaration_order()
 {
    let mut scenario = Scenario::start(WORKER, "grf02_siblings")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::Siblings, Mode::SharedAsync),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let app = producer(siblings::definitions(), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let run = start_run(&app, || siblings::siblings_call("s1")).await;

    // No sibling is ready while the body of `gate` runs; its end makes them ready together.
    wait_body_keys(&url, "gate", &["s1"], 1).await;
    assert!(line_of_turns(&app).await.is_empty());
    ledger::open_gate(&url, siblings::READY_GATE)
        .await
        .expect("open the gate of the siblings");
    wait_body_keys(&url, "turn", &siblings::DECLARED[..1], 1).await;

    let mut made_by = Vec::new();
    for node in siblings::LIMITED {
        let made = invariants::step_run_id(&app, &run, StepAddress::Node(node)).await;
        made_by.push((
            made.unwrap_or_else(|| panic!("the sibling {node} made no run")),
            node,
        ));
    }
    let line: Vec<Option<&str>> = line_of_turns(&app)
        .await
        .iter()
        .map(|run| made_by.iter().find(|(made, _)| made == run))
        .map(|found| found.map(|(_, node)| *node))
        .collect();
    // guarantee: G1
    assert_eq!(
        line,
        siblings::LIMITED.map(Some),
        "the line of the run limit"
    );
    let nodes: BTreeMap<u32, String> = invariants::steps(&app, &run)
        .await
        .iter()
        .map(|step| (step.number(), step.node().unwrap_or_default().to_owned()))
        .collect();
    let mut recorded: Vec<&str> = Vec::new();
    let history = invariants::history(&app, &run).await;
    for row in &history {
        if let WorkflowRunEvent::StepRecorded { step, .. } = &row.event {
            let node = nodes[step].as_str();
            if !recorded.contains(&node) {
                recorded.push(node);
            }
        }
    }
    let without_a_task_run: Vec<&str> = siblings::DECLARED
        .into_iter()
        .filter(|node| !node.starts_with("task_"))
        .collect();
    // guarantee: G1
    assert_eq!(
        recorded, without_a_task_run,
        "the records of the siblings that make no task run"
    );

    ledger::open_gate(&url, siblings::TURNS_GATE)
        .await
        .expect("open the gate of the turns");
    let go = siblings::GO.with(siblings::GoPayload {
        note: "go".to_owned(),
    });
    let signaled = app.signal(&run, go).await;
    assert!(
        matches!(&signaled, SignalOutcome::Signaled(_)),
        "{signaled:?}"
    );
    let end = wait_for_end(&app, &run, STEP_BOUND)
        .await
        .unwrap_or_else(|failure| panic!("the siblings: {failure}"));
    assert_eq!(end, siblings::turn("flow_last"));
    invariants::check_workflow_end(&app, &run, RunEndKind::Completed, &completed_text(&end)).await;
    invariants::check_effects_once(&url, &effect_set(&[("turn", &siblings::LIMITED)])).await;
    let mut starts: BTreeMap<BodyKey, usize> = siblings::LIMITED
        .iter()
        .map(|node| (body_key("turn", node), 1))
        .collect();
    let _previous = starts.insert(body_key("gate", "s1"), 1);
    invariants::check_body_starts(&url, &starts).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
