//! Scenario GRF-01: invoice graphs run every shape and every node reads back its specified outcome.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use perennial::{
    AttemptEnd, AttemptFacts, BuiltInCode, Client, OpenStepRun, RunEndKind, StepError, StepFacts,
    StepKind, StepOpenCode, StepRun, StepState, WaitAnswer, WaitError, WorkflowRef,
    WorkflowRunState, WorkflowRunStateCode,
    sets::{GraphRunEndReason, NodeEndReason},
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use perennial_e2e::helpers::wait_for_end;
use perennial_e2e::invariants::{self, body_key, completed_text, effect_set, task_id};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::programs::invoices::{
    self as program, InvoiceDagRef, InvoiceIn, RATE_ATTEMPTS, RateBusy, ReviewReport, key_of,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const DAG: &str = "i1";
const SOLO: &str = "s1";
const CHAIN: &str = "f1";
const OPEN_PROBE: Duration = Duration::from_millis(100);

const VALUE_SPEC: [(&str, i64, &[&str]); 14] = [
    ("fetch", 1, &[]),
    ("validate", 10, &["fetch"]),
    ("enrich", 100, &["validate"]),
    ("line_a", 1000, &["enrich"]),
    ("line_b", 2000, &["enrich"]),
    ("line_c", 3000, &["enrich"]),
    ("line_d", 4000, &["enrich"]),
    ("left", 5, &["line_a"]),
    ("right", 6, &["line_a"]),
    ("merge", 7, &["left", "right"]),
    ("l1_x", 20, &["line_b"]),
    ("l1_y", 30, &["line_c"]),
    ("l2", 40, &["l1_x", "l1_y"]),
    ("l3", 50, &["l2", "merge"]),
];
const FAILED_NODES: [&str; 2] = ["bad_tax", "rate_lookup"];
const SKIPPED_NODES: [&str; 2] = ["post_tax", "ledger_tax"];
fn all_dag_nodes() -> Vec<&'static str> {
    let mut nodes: Vec<&'static str> = VALUE_SPEC.iter().map(|(node, _, _)| *node).collect();
    nodes.extend(FAILED_NODES);
    nodes.extend(SKIPPED_NODES);
    nodes.push("review");
    nodes
}

fn expected_value(node: &str) -> i64 {
    let (base, parents) = VALUE_SPEC
        .iter()
        .find(|(name, _, _)| *name == node)
        .map(|(_, base, parents)| (*base, *parents))
        .unwrap_or_else(|| panic!("no value spec for {node}"));
    base + parents
        .iter()
        .map(|parent| expected_value(parent))
        .sum::<i64>()
}

fn expected_review() -> ReviewReport {
    ReviewReport {
        invoice_id: DAG.to_owned(),
        merge_value: expected_value("merge"),
        merge_completed: true,
        failed: vec!["UNHANDLED_EXCEPTION".to_owned(), "RATE_BUSY".to_owned()],
        tax_chain: "NODE_SKIPPED".to_owned(),
    }
}

fn is_skipped<T, E>(outcome: &Result<T, StepError<E, NodeEndReason>>) -> bool {
    matches!(
        outcome,
        Err(StepError::NotCompleted(not_completed))
            if matches!(not_completed.reason, NodeEndReason::NodeSkipped(_))
    )
}

fn is_system_failure<T, E>(
    outcome: &Result<T, StepError<E, NodeEndReason>>,
    code: BuiltInCode,
) -> bool {
    matches!(
        outcome,
        Err(StepError::NotCompleted(not_completed))
            if matches!(&not_completed.reason,
                NodeEndReason::BuiltInFailure(reason) if reason.code.text() == code.text())
    )
}

async fn read_chain<W: WorkflowRef<Step = String>>(
    app: &Client,
    run: &W,
    node: &str,
) -> StepState<Result<i64, StepError<RateBusy, NodeEndReason>>> {
    app.step(run, node.to_owned(), program::chain_definition())
        .await
        .unwrap_or_else(|reason| panic!("node {node}: {reason}"))
}

async fn read_pair<W: WorkflowRef<Step = String>>(
    app: &Client,
    run: &W,
    node: &str,
) -> StepState<Result<i64, StepError<RateBusy, NodeEndReason>>> {
    app.step(run, node.to_owned(), program::pair_definition())
        .await
        .unwrap_or_else(|reason| panic!("node {node}: {reason}"))
}

async fn read_many<W: WorkflowRef<Step = String>>(
    app: &Client,
    run: &W,
    node: &str,
) -> StepState<Result<i64, StepError<RateBusy, NodeEndReason>>> {
    app.step(run, node.to_owned(), program::many_definition())
        .await
        .unwrap_or_else(|reason| panic!("node {node}: {reason}"))
}

async fn read_tax<W: WorkflowRef<Step = String>>(
    app: &Client,
    run: &W,
    node: &str,
) -> StepState<Result<i64, StepError<RateBusy, NodeEndReason>>> {
    app.step(run, node.to_owned(), program::tax_definition())
        .await
        .unwrap_or_else(|reason| panic!("node {node}: {reason}"))
}

async fn read_rate<W: WorkflowRef<Step = String>>(
    app: &Client,
    run: &W,
    node: &str,
) -> StepState<Result<i64, StepError<RateBusy, NodeEndReason>>> {
    app.step(run, node.to_owned(), program::rate_definition())
        .await
        .unwrap_or_else(|reason| panic!("node {node}: {reason}"))
}

async fn check_open_graph(app: &Client, run: &InvoiceDagRef, url: &str) {
    let waited = app.wait(run, OPEN_PROBE).await;
    match waited {
        Ok(WaitAnswer::StillOpen(open)) => {
            // guarantee: G1
            assert_eq!(open.state, WorkflowRunStateCode::Active)
        }
        other => panic!("a wait on an open graph read {other:?}"),
    }
    let state = app.state(run).await.expect("state of the dag");
    match state.state {
        WorkflowRunState::Open(open) => {
            // guarantee: G2
            assert_eq!(open.code, perennial::WorkflowRunOpenCode::Active)
        }
        other => panic!("state {other}"),
    }
    let steps = invariants::steps(app, run).await;
    let mut listed: Vec<String> = steps
        .iter()
        .map(|step| step.node().expect("a graph node").to_owned())
        .collect();
    listed.sort();
    let mut expected: Vec<String> = all_dag_nodes().into_iter().map(str::to_owned).collect();
    expected.sort();
    // guarantee: G3
    assert_eq!(listed, expected);
    for step in &steps {
        match step {
            StepFacts::Open(open) => {
                if open.node.as_deref() == Some("fetch") {
                    // guarantee: G4
                    assert_eq!(open.state, StepOpenCode::Started, "{step}");
                } else {
                    // guarantee: G11
                    assert!(
                        matches!(open.run, OpenStepRun::StepRunNotMadeYet),
                        "node {:?} has a run before its parents ended: {step}",
                        open.node
                    );
                }
            }
            other => panic!("node is not open while fetch holds the graph: {other}"),
        }
    }
    let started: BTreeSet<String> = invariants::ledger_starts(url, Some("node"))
        .await
        .into_iter()
        .map(|start| start.key)
        .filter(|key| key.starts_with(&format!("{DAG}:")))
        .collect();
    let expected_started: BTreeSet<String> = [key_of(DAG, "fetch")].into_iter().collect();
    // guarantee: E7
    assert_eq!(started, expected_started);
    let pending = read_pair(app, run, "merge").await;
    // guarantee: G17
    assert!(
        matches!(pending.facts, StepFacts::Open(_)),
        "{:?}",
        pending.facts
    );
    assert!(pending.outcome.is_none());
}

async fn check_dag_nodes(
    app: &Client,
    run: &InvoiceDagRef,
) -> BTreeMap<&'static str, Vec<AttemptFacts>> {
    let listed: BTreeMap<String, StepFacts> = invariants::steps(app, run)
        .await
        .into_iter()
        .map(|step| (step.node().expect("a node").to_owned(), step))
        .collect();
    assert_eq!(
        listed.keys().count(),
        all_dag_nodes().len(),
        "{:?}",
        listed.keys().collect::<Vec<_>>()
    );
    let mut attempts: BTreeMap<&'static str, Vec<AttemptFacts>> = BTreeMap::new();
    for node in all_dag_nodes() {
        let (facts, made_run) = match node {
            "merge" | "l3" => {
                let state = read_pair(app, run, node).await;
                assert!(
                    matches!(state.outcome, Some(Ok(value)) if value == expected_value(node)),
                    "{node}: {:?}",
                    state.outcome
                );
                {
                    let made = run_of(&state.facts);
                    (state.facts, made)
                }
            }
            "l2" => {
                let state = read_many(app, run, node).await;
                assert!(
                    matches!(state.outcome, Some(Ok(value)) if value == expected_value(node)),
                    "{node}: {:?}",
                    state.outcome
                );
                {
                    let made = run_of(&state.facts);
                    (state.facts, made)
                }
            }
            "bad_tax" => {
                let state = read_tax(app, run, node).await;
                match &state.outcome {
                    Some(outcome) => assert!(
                        matches!(
                            outcome,
                            Err(StepError::NotCompleted(not_completed))
                                if matches!(&not_completed.reason,
                                    NodeEndReason::BuiltInFailure(reason)
                                        if reason.code.text() == "UNHANDLED_EXCEPTION")
                        ),
                        "{node}: {outcome:?}"
                    ),
                    None => panic!("{node}: no outcome"),
                }
                {
                    let made = run_of(&state.facts);
                    (state.facts, made)
                }
            }
            "rate_lookup" => {
                let state = read_rate(app, run, node).await;
                assert!(
                    matches!(state.outcome, Some(Err(StepError::Failed(RateBusy::RateBusy { ref invoice_id }))) if invoice_id == DAG),
                    "{node}: {:?}",
                    state.outcome
                );
                {
                    let made = run_of(&state.facts);
                    (state.facts, made)
                }
            }
            "review" => {
                let state = app
                    .step(run, node.to_owned(), program::review_definition())
                    .await
                    .expect("the review node");
                assert!(
                    matches!(state.outcome, Some(Ok(ref report)) if *report == expected_review()),
                    "{node}: {:?}",
                    state.outcome
                );
                {
                    let made = run_of(&state.facts);
                    (state.facts, made)
                }
            }
            "post_tax" | "ledger_tax" => {
                let state = read_chain(app, run, node).await;
                match &state.outcome {
                    Some(outcome) => assert!(is_skipped(outcome), "{node}: {outcome:?}"),
                    None => panic!("{node}: no outcome"),
                }
                assert!(
                    matches!(state.facts, StepFacts::Skipped(_)),
                    "{node}: {:?}",
                    state.facts
                );
                (state.facts, None)
            }
            _ => {
                let state = read_chain(app, run, node).await;
                assert!(
                    matches!(state.outcome, Some(Ok(value)) if value == expected_value(node)),
                    "{node}: {:?}",
                    state.outcome
                );
                {
                    let made = run_of(&state.facts);
                    (state.facts, made)
                }
            }
        };
        let matching = listed
            .get(node)
            .unwrap_or_else(|| panic!("node {node} not listed"));
        assert!(
            same_facts(&facts, matching),
            "node {node}: app.step and app.steps disagree"
        );
        if !matches!(node, "post_tax" | "ledger_tax") {
            match &facts {
                StepFacts::Ended(ended) => {
                    let expected_end = if FAILED_NODES.contains(&node) {
                        RunEndKind::Failed
                    } else {
                        RunEndKind::Completed
                    };
                    assert_eq!(ended.end, expected_end, "{node}: end");
                    assert!(
                        matches!(ended.kind, StepKind::Task),
                        "{node}: kind {:?}",
                        ended.kind
                    );
                }
                other => panic!("{node}: facts {other}"),
            }
            if let Some(made) = made_run {
                let _previous = attempts.insert(node, Vec::new());
                let _ = made;
            }
        }
    }
    let mut collected: BTreeMap<&'static str, Vec<AttemptFacts>> = BTreeMap::new();
    for node in all_dag_nodes() {
        if SKIPPED_NODES.contains(&node) {
            continue;
        }
        let listed_step = listed.get(node).expect("listed");
        let made = match listed_step {
            StepFacts::Ended(ended) => match &ended.run {
                StepRun::StepHasRun(has) => has.run_id.clone(),
                StepRun::StepHasNoRun => panic!("{node}: no run"),
            },
            other => panic!("{node}: facts {other}"),
        };
        let id = task_id(made, node);
        let reference = program::task_ref(node, id);
        let _previous = collected.insert(node, invariants::attempts(app, &reference).await);
    }
    collected
}

fn run_of(facts: &StepFacts) -> Option<perennial::RunId> {
    match facts {
        StepFacts::Ended(ended) => match &ended.run {
            StepRun::StepHasRun(has) => Some(has.run_id.clone()),
            StepRun::StepHasNoRun => None,
        },
        _ => None,
    }
}

fn same_facts(left: &StepFacts, right: &StepFacts) -> bool {
    format!("{left}") == format!("{right}")
}

async fn check_join_order(url: &str) {
    let starts = match ledger::start_times(url, "node").await {
        Ok(found) => found,
        Err(error) => panic!("start times: {error}"),
    };
    let applied = match ledger::effect_times(url, "node").await {
        Ok(found) => found,
        Err(error) => panic!("effect times: {error}"),
    };
    for (node, _, parents) in VALUE_SPEC {
        let first_start = starts[&key_of(DAG, node)][0];
        for parent in parents {
            let parent_done = applied[&key_of(DAG, parent)];
            assert!(
                first_start >= parent_done,
                "{node} began before its parent {parent} completed"
            );
        }
    }
    let review_start = starts[&key_of(DAG, "review")][0];
    assert!(review_start >= applied[&key_of(DAG, "merge")]);
    for failed in FAILED_NODES {
        assert!(
            review_start >= *starts[&key_of(DAG, failed)].last().expect("a start"),
            "review began before {failed} ended"
        );
    }
    let rate_starts = &starts[&key_of(DAG, "rate_lookup")];
    assert_eq!(rate_starts.len(), RATE_ATTEMPTS as usize, "{rate_starts:?}");
    let delay = chrono::Duration::from_std(Duration::from_secs(1)).expect("retry delay");
    for pair in rate_starts.windows(2) {
        let gap = pair[1].signed_duration_since(pair[0]);
        assert!(
            gap >= delay,
            "rate_lookup retried after {gap}, the delay is {delay}"
        );
    }
    for chain_node in ["post_tax", "ledger_tax"] {
        assert!(
            !starts.contains_key(&key_of(DAG, chain_node)),
            "skipped node {chain_node} started a body"
        );
    }
    assert!(review_start >= *starts[&key_of(DAG, "bad_tax")].last().expect("a start"));
}

async fn check_attempts(url: &str, attempts: &BTreeMap<&'static str, Vec<AttemptFacts>>) {
    let applied: BTreeMap<String, u32> = match ledger::effects(url).await {
        Ok(effects) => effects
            .into_iter()
            .filter(|effect| effect.effect == "node")
            .map(|effect| (effect.key, effect.attempt))
            .collect(),
        Err(error) => panic!("effects: {error}"),
    };
    for (node, facts) in attempts {
        assert!(
            facts
                .iter()
                .all(|attempt| matches!(attempt, AttemptFacts::Ended(_))),
            "{node}: {facts:?}"
        );
        if *node == "rate_lookup" {
            assert_eq!(facts.len(), RATE_ATTEMPTS as usize, "{facts:?}");
            assert!(
                facts.iter().all(|attempt| matches!(
                    attempt,
                    AttemptFacts::Ended(ended) if matches!(ended.end, AttemptEnd::Failed { .. })
                )),
                "{facts:?}"
            );
        } else if *node == "bad_tax" {
            assert_eq!(facts.len(), 1, "{facts:?}");
            assert!(
                !matches!(
                    facts[0],
                    AttemptFacts::Ended(perennial::AttemptEnded {
                        end: AttemptEnd::Completed { .. },
                        ..
                    })
                ),
                "{facts:?}"
            );
        } else {
            assert_eq!(facts.len(), 1, "{node}: {facts:?}");
            let number = match &facts[0] {
                AttemptFacts::Ended(ended) => {
                    assert!(
                        matches!(ended.end, AttemptEnd::Completed { .. }),
                        "{node}: {ended:?}"
                    );
                    ended.number
                }
                other => panic!("{node}: {other}"),
            };
            assert_eq!(
                applied[&key_of(DAG, node)],
                number,
                "{node}: effect and attempt differ"
            );
        }
    }
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "grf01")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Invoices, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _id = live_worker_id(&app, pid).await;

    let started = when_range_open(async || {
        app.start(program::invoice_dag_call(
            mode,
            InvoiceIn {
                invoice_id: DAG.to_owned(),
            },
        ))
        .await
    })
    .await;
    let dag = match started {
        perennial::StartOutcome::Started(started) => started.run,
        other => panic!("start invoice_dag: {other:?}"),
    };
    let solo_started = app
        .start(program::solo_call(
            mode,
            InvoiceIn {
                invoice_id: SOLO.to_owned(),
            },
        ))
        .await;
    let solo = match solo_started {
        perennial::StartOutcome::Started(started) => started.run,
        other => panic!("start solo_graph: {other:?}"),
    };
    let chain_started = app
        .start(program::failing_chain_call(
            mode,
            InvoiceIn {
                invoice_id: CHAIN.to_owned(),
            },
        ))
        .await;
    let chain = match chain_started {
        perennial::StartOutcome::Started(started) => started.run,
        other => panic!("start failing_chain: {other:?}"),
    };

    wait_until(
        async || {
            let starts = invariants::ledger_starts(&url, Some("node")).await;
            starts
                .iter()
                .any(|start| start.key == key_of(DAG, "fetch"))
                .then_some(())
        },
        STEP_BOUND,
        "fetch at its gate",
    )
    .await;
    let solo_end = wait_for_end(&app, &solo, STEP_BOUND).await;
    match solo_end {
        Ok(actual) => assert_eq!(actual, 7 + 35, "solo_graph end"),
        Err(failure) => panic!("solo_graph end: {failure}"),
    }
    let chain_end = wait_for_end(&app, &chain, STEP_BOUND).await;
    match &chain_end {
        Err(WaitError::NotCompleted(not_completed)) => assert!(
            matches!(not_completed.reason, GraphRunEndReason::EndJoinNotMet(_)),
            "failing_chain end: {:?}",
            not_completed.reason
        ),
        other => panic!("failing_chain end: {other:?}"),
    }
    check_open_graph(&app, &dag, &url).await;

    ledger::open_gate(&url, program::INVOICE_GATE)
        .await
        .expect("the invoice gate opens");
    let end = wait_for_end(&app, &dag, STEP_BOUND).await;
    let expected = expected_review();
    match end {
        Ok(actual) => assert_eq!(actual, expected, "invoice_dag end"),
        Err(failure) => panic!("invoice_dag end: {failure}"),
    }
    invariants::check_workflow_end(
        &app,
        &dag,
        RunEndKind::Completed,
        &completed_text(&expected),
    )
    .await;
    let solo_end = wait_for_end(&app, &solo, Duration::ZERO)
        .await
        .expect("solo end");
    invariants::check_workflow_end(
        &app,
        &solo,
        RunEndKind::Completed,
        &completed_text(&solo_end),
    )
    .await;
    let _ = invariants::check_end_reads(
        &app,
        &chain,
        RunEndKind::Failed,
        |waited| {
            matches!(
                waited,
                Err(WaitError::NotCompleted(not_completed))
                    if matches!(not_completed.reason, GraphRunEndReason::EndJoinNotMet(_))
            )
        },
        "failing_chain",
    )
    .await;

    // Every node of every graph reads back its specified outcome.
    let dag_attempts = check_dag_nodes(&app, &dag).await;
    assert_eq!(
        dag_attempts.keys().copied().collect::<BTreeSet<_>>(),
        all_dag_nodes()
            .into_iter()
            .filter(|node| !SKIPPED_NODES.contains(node))
            .collect::<BTreeSet<_>>()
    );
    let solo_node = read_chain(&app, &solo, "solo").await;
    assert!(
        matches!(solo_node.outcome, Some(Ok(42))),
        "{:?}",
        solo_node.outcome
    );
    for node in ["c1", "c2", "c3", "c4"] {
        let state = if node == "c2" {
            read_tax(&app, &chain, node).await
        } else {
            read_chain(&app, &chain, node).await
        };
        match node {
            "c1" => assert!(matches!(state.outcome, Some(Ok(1))), "{:?}", state.outcome),
            "c2" => match &state.outcome {
                Some(outcome) => assert!(
                    is_system_failure(outcome, BuiltInCode::UnhandledException),
                    "{outcome:?}"
                ),
                None => panic!("c2: no outcome"),
            },
            _ => {
                match &state.outcome {
                    Some(outcome) => assert!(is_skipped(outcome), "{node}: {outcome:?}"),
                    None => panic!("{node}: no outcome"),
                }
                assert!(matches!(state.facts, StepFacts::Skipped(_)));
            }
        }
    }

    // effects_once, bodies_bounded: the specified effects, and one start per body except rate_lookup.
    let mut effect_keys: BTreeSet<String> = VALUE_SPEC
        .iter()
        .map(|(node, _, _)| key_of(DAG, node))
        .collect();
    let _inserted = effect_keys.insert(key_of(DAG, "review"));
    let _inserted = effect_keys.insert(key_of(SOLO, "solo"));
    let _inserted = effect_keys.insert(key_of(CHAIN, "c1"));
    let refs: Vec<&str> = effect_keys.iter().map(String::as_str).collect();
    invariants::check_effects_once(&url, &effect_set(&[("node", &refs)])).await;
    let mut starts: BTreeMap<invariants::BodyKey, usize> = BTreeMap::new();
    for (node, _, _) in VALUE_SPEC {
        let _previous = starts.insert(body_key("node", &key_of(DAG, node)), 1);
    }
    for node in ["review", "bad_tax"] {
        let _previous = starts.insert(body_key("node", &key_of(DAG, node)), 1);
    }
    let _previous = starts.insert(
        body_key("node", &key_of(DAG, "rate_lookup")),
        RATE_ATTEMPTS as usize,
    );
    let _previous = starts.insert(body_key("node", &key_of(SOLO, "solo")), 1);
    let _previous = starts.insert(body_key("node", &key_of(CHAIN, "c1")), 1);
    let _previous = starts.insert(body_key("node", &key_of(CHAIN, "c2")), 1);
    invariants::check_body_starts(&url, &starts).await;
    check_join_order(&url).await;
    check_attempts(&url, &dag_attempts).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => grf_01_invoice_graphs_isolated,
        SharedAsync => grf_01_invoice_graphs_shared_async,
    ]
);
