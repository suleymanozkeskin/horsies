//! Scenario CMP-08 (composition): a graph with child graphs and child durable functions under joins and skips, through a
//! worker kill. Any-of and quorum joins over children, a skip chain across tasks, a child graph and a child durable, a
//! nested child that fails at depth 2, and an end join that decides.

use std::collections::BTreeMap;
use std::time::Duration;

use horsies::{
    ChildStepEndReason, Client, DefinitionRef, DurableRunEndReason, GraphChildStepEndReason,
    GraphRunEndReason, NodeEndFailure, NodeEndReason, Origin, RunEndKind, RunId, SignalDelivery,
    SignalOutcome, StartOutcome, StepError, StepFacts, WaitAnswer, WaitError, WorkflowRef,
    WorkflowRunId, WorkflowRunStatus,
};
use horsies_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use horsies_e2e::helpers::{
    child_run, open_step_of_kind, wait_body_keys, wait_effect_keys, wait_for_end,
};
use horsies_e2e::invariants::{
    self, StepAddress, body_key, completed_text, effect_set, task_id, workflow_id,
};
use horsies_e2e::ledger;
use horsies_e2e::liveness::{RECOVERY_BOUND, STEP_BOUND};
use horsies_e2e::mix;
use horsies_e2e::programs::release_train::{
    self as program, Audit, BuildRef, Go, LintFailed, Note, QuorumValue, TestRef, Train,
    NOTED_BUILDS, TRAIN_GATE, TRAIN_ID, GO,
};
use horsies_e2e::selection::{Mode, Program, Selection};
use horsies_e2e::scenario_per_mode;

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const END_BOUND: Duration = Duration::from_secs(RECOVERY_BOUND.as_secs() + 60);

struct ChildSpec {
    name: &'static str,
    end: RunEndKind,
    text: &'static str,
}

const CHILD_SPEC: [ChildSpec; 7] = [
    ChildSpec {
        name: "build_a",
        end: RunEndKind::Completed,
        text: "COMPLETED",
    },
    ChildSpec {
        name: "build_b",
        end: RunEndKind::Completed,
        text: "COMPLETED",
    },
    ChildSpec {
        name: "build_c",
        end: RunEndKind::Failed,
        text: "FAILED EndJoinNotMet",
    },
    ChildSpec {
        name: "test_x",
        end: RunEndKind::Completed,
        text: "COMPLETED",
    },
    ChildSpec {
        name: "test_y",
        end: RunEndKind::Completed,
        text: "COMPLETED",
    },
    ChildSpec {
        name: "test_z",
        end: RunEndKind::Failed,
        text: "DECLARED TEST_FAILED",
    },
    ChildSpec {
        name: "deep",
        end: RunEndKind::Failed,
        text: "FAILED EndJoinNotMet",
    },
];

enum Child {
    Graph(BuildRef),
    Durable(TestRef),
}

impl Child {
    fn id(&self) -> &WorkflowRunId {
        match self {
            Child::Graph(run) => run.id(),
            Child::Durable(run) => run.id(),
        }
    }

    async fn wait_text(&self, app: &Client) -> String {
        match self {
            Child::Graph(run) => match app.wait(run, Duration::ZERO).await {
                Ok(WaitAnswer::Completed(_)) => "COMPLETED".to_owned(),
                Ok(WaitAnswer::StillOpen(_)) => panic!("{}: still open", run.id()),
                Err(WaitError::Failed(never)) => match never {},
                Err(WaitError::NotCompleted(not_completed)) => {
                    describe_graph_run_end(not_completed.reason)
                }
                Err(WaitError::NotRead(reason)) => panic!("{}: {reason:?}", run.id()),
            },
            Child::Durable(run) => match app.wait(run, Duration::ZERO).await {
                Ok(WaitAnswer::Completed(_)) => "COMPLETED".to_owned(),
                Ok(WaitAnswer::StillOpen(_)) => panic!("{}: still open", run.id()),
                Err(WaitError::Failed(_)) => "DECLARED TEST_FAILED".to_owned(),
                Err(WaitError::NotCompleted(not_completed)) => {
                    describe_durable_run_end(not_completed.reason)
                }
                Err(WaitError::NotRead(reason)) => panic!("{}: {reason:?}", run.id()),
            },
        }
    }

    async fn state_end(&self, app: &Client) -> RunEndKind {
        match self {
            Child::Graph(run) => state_end_kind(app, run).await,
            Child::Durable(run) => state_end_kind(app, run).await,
        }
    }

    async fn end_event_end(&self, app: &Client) -> RunEndKind {
        match self {
            Child::Graph(run) => end_event_kind(app, run).await,
            Child::Durable(run) => end_event_kind(app, run).await,
        }
    }

    async fn read_text(&self, app: &Client) -> String {
        match self {
            Child::Graph(run) => invariants::read_text(app, run).await,
            Child::Durable(run) => invariants::read_text(app, run).await,
        }
    }

    async fn check_lost_wake_ups(&self, app: &Client, worker: &horsies::WorkerId) -> usize {
        match self {
            Child::Graph(run) => invariants::check_lost_wake_ups(app, run, worker).await,
            Child::Durable(run) => invariants::check_lost_wake_ups(app, run, worker).await,
        }
    }

    async fn check_origin(&self, app: &Client, expected: &Origin) {
        match self {
            Child::Graph(run) => invariants::check_origin(app, run, expected).await,
            Child::Durable(run) => invariants::check_origin(app, run, expected).await,
        }
    }
}

fn describe_graph_run_end(reason: GraphRunEndReason) -> String {
    match reason {
        GraphRunEndReason::EndJoinNotMet(_) => "FAILED EndJoinNotMet".to_owned(),
        GraphRunEndReason::SystemFailure(reason) => {
            format!("FAILED {}", reason.code.text())
        }
        GraphRunEndReason::Cancelled(reason) => format!("CANCELLED {}", reason.code.text()),
        GraphRunEndReason::DeadlinePassed(reason) => {
            format!("DEADLINE_PASSED {}", reason.code.text())
        }
    }
}

fn describe_durable_run_end(reason: DurableRunEndReason) -> String {
    match reason {
        DurableRunEndReason::SystemFailure(reason) => {
            format!("FAILED {}", reason.code.text())
        }
        DurableRunEndReason::Cancelled(reason) => format!("CANCELLED {}", reason.code.text()),
        DurableRunEndReason::DeadlinePassed(reason) => {
            format!("DEADLINE_PASSED {}", reason.code.text())
        }
    }
}

fn describe_graph_child_end(reason: GraphChildStepEndReason) -> String {
    match reason {
        GraphChildStepEndReason::EndJoinNotMet(_) => "FAILED EndJoinNotMet".to_owned(),
        GraphChildStepEndReason::NodeSkipped(_) => "SKIPPED".to_owned(),
        GraphChildStepEndReason::SystemFailure(reason) => {
            format!("FAILED {}", reason.code.text())
        }
        GraphChildStepEndReason::Cancelled(reason) => {
            format!("CANCELLED {}", reason.code.text())
        }
        GraphChildStepEndReason::DeadlinePassed(reason) => {
            format!("DEADLINE_PASSED {}", reason.code.text())
        }
        GraphChildStepEndReason::ChildStepReleased(reason) => {
            format!("OTHER CHILD_STEP_RELEASED {}", reason.child)
        }
    }
}

fn describe_child_step_end(reason: ChildStepEndReason) -> String {
    match reason {
        ChildStepEndReason::NodeSkipped(_) => "SKIPPED".to_owned(),
        ChildStepEndReason::SystemFailure(reason) => {
            format!("FAILED {}", reason.code.text())
        }
        ChildStepEndReason::Cancelled(reason) => format!("CANCELLED {}", reason.code.text()),
        ChildStepEndReason::DeadlinePassed(reason) => {
            format!("DEADLINE_PASSED {}", reason.code.text())
        }
        ChildStepEndReason::ChildStepReleased(reason) => {
            format!("OTHER CHILD_STEP_RELEASED {}", reason.child)
        }
    }
}

async fn state_end_kind<W: WorkflowRef>(app: &Client, run: &W) -> RunEndKind {
    let state = match app.state(run).await {
        Ok(state) => state,
        Err(reason) => panic!("state of {}: {reason}", run.id()),
    };
    match state.state {
        WorkflowRunStatus::Ended(ended) => ended.end,
        other => panic!("{}: state {other}", run.id()),
    }
}

async fn end_event_kind<W: WorkflowRef>(app: &Client, run: &W) -> RunEndKind {
    invariants::end_event(app, run).await.1.end
}

async fn graph_child_step_text<In, T>(
    app: &Client,
    root: &program::ReleaseTrainRef,
    node: &str,
    definition: DefinitionRef<horsies::GraphRunRef<In, T>>,
) -> String
where
    In: serde::de::DeserializeOwned + 'static,
    T: serde::de::DeserializeOwned + 'static,
{
    let state = match app.step(root, node.to_owned(), definition).await {
        Ok(state) => state,
        Err(reason) => panic!("{node}: step read {reason}"),
    };
    match state.outcome {
        Some(Ok(_)) => "COMPLETED".to_owned(),
        Some(Err(StepError::Failed(never))) => match never {},
        Some(Err(StepError::NotCompleted(not_completed))) => {
            describe_graph_child_end(not_completed.reason)
        }
        None => panic!("{node}: no outcome"),
    }
}

async fn test_child_step_text(app: &Client, root: &program::ReleaseTrainRef, node: &str) -> String {
    let state = match app
        .step(root, node.to_owned(), program::run_test_definition())
        .await
    {
        Ok(state) => state,
        Err(reason) => panic!("{node}: step read {reason}"),
    };
    match state.outcome {
        Some(Ok(_)) => "COMPLETED".to_owned(),
        Some(Err(StepError::Failed(_))) => "DECLARED TEST_FAILED".to_owned(),
        Some(Err(StepError::NotCompleted(not_completed))) => {
            describe_child_step_end(not_completed.reason)
        }
        None => panic!("{node}: no outcome"),
    }
}

async fn announce_child_step_text(
    app: &Client,
    root: &program::ReleaseTrainRef,
    node: &str,
) -> String {
    let state = match app
        .step(root, node.to_owned(), program::announce_docs_definition())
        .await
    {
        Ok(state) => state,
        Err(reason) => panic!("{node}: step read {reason}"),
    };
    match state.outcome {
        Some(Ok(_)) => "COMPLETED".to_owned(),
        Some(Err(StepError::Failed(never))) => match never {},
        Some(Err(StepError::NotCompleted(not_completed))) => {
            describe_child_step_end(not_completed.reason)
        }
        None => panic!("{node}: no outcome"),
    }
}

async fn node_step_number(app: &Client, root: &program::ReleaseTrainRef, node: &str) -> u32 {
    let number = match node {
        "build_a" => match app
            .step(root, node.to_owned(), program::build_ok_definition())
            .await
        {
            Ok(state) => state.facts.number(),
            Err(reason) => panic!("{node}: {reason}"),
        },
        "build_b" => match app
            .step(root, node.to_owned(), program::build_hold_definition())
            .await
        {
            Ok(state) => state.facts.number(),
            Err(reason) => panic!("{node}: {reason}"),
        },
        "build_c" => match app
            .step(root, node.to_owned(), program::build_fail_definition())
            .await
        {
            Ok(state) => state.facts.number(),
            Err(reason) => panic!("{node}: {reason}"),
        },
        "test_x" | "test_y" | "test_z" => match app
            .step(root, node.to_owned(), program::run_test_definition())
            .await
        {
            Ok(state) => state.facts.number(),
            Err(reason) => panic!("{node}: {reason}"),
        },
        "docs" => match app
            .step(root, node.to_owned(), program::docs_definition())
            .await
        {
            Ok(state) => state.facts.number(),
            Err(reason) => panic!("{node}: {reason}"),
        },
        "announce_docs" => match app
            .step(root, node.to_owned(), program::announce_docs_definition())
            .await
        {
            Ok(state) => state.facts.number(),
            Err(reason) => panic!("{node}: {reason}"),
        },
        "deep" => match app
            .step(root, node.to_owned(), program::deep_definition())
            .await
        {
            Ok(state) => state.facts.number(),
            Err(reason) => panic!("{node}: {reason}"),
        },
        other => panic!("the scenario has no node {other}"),
    };
    number
}

async fn node_outcome_text(
    app: &Client,
    root: &program::ReleaseTrainRef,
    node: &str,
) -> String {
    match node {
        "build_a" => {
            graph_child_step_text(app, root, node, program::build_ok_definition()).await
        }
        "build_b" => {
            graph_child_step_text(app, root, node, program::build_hold_definition()).await
        }
        "build_c" => {
            graph_child_step_text(app, root, node, program::build_fail_definition()).await
        }
        "test_x" | "test_y" | "test_z" => test_child_step_text(app, root, node).await,
        "docs" => graph_child_step_text(app, root, node, program::docs_definition()).await,
        "announce_docs" => announce_child_step_text(app, root, node).await,
        "deep" => graph_child_step_text(app, root, node, program::deep_definition()).await,
        other => panic!("the scenario has no node {other}"),
    }
}

fn child_from_id(node: &str, id: WorkflowRunId) -> Child {
    match node {
        "build_a" => Child::Graph(program::build_ok_ref(id)),
        "build_b" => Child::Graph(program::build_hold_ref(id)),
        "build_c" => Child::Graph(program::build_fail_ref(id)),
        "test_x" | "test_y" | "test_z" => Child::Durable(program::run_test_ref(id)),
        "deep" => Child::Graph(program::deep_ref(id)),
        other => panic!("the scenario has no child {other}"),
    }
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "cmp08")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::ReleaseTrain, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let first_pid = scenario.workers.pid(first);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let killed_worker = live_worker_id(&app, first_pid).await;

    let started = when_range_open(async || {
        app.start(program::release_train_call(
            mode,
            Train {
                train_id: TRAIN_ID.to_owned(),
            },
        ))
        .await
    })
    .await;
    let root = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of release_train: {other:?}"),
    };
    let mut children: BTreeMap<&'static str, Child> = BTreeMap::new();
    for node in ["build_a", "build_b", "build_c", "test_x", "test_y", "test_z", "deep"] {
        let found = child_run(
            &app,
            &root,
            StepAddress::Node(node),
            &format!("the run of node {node}"),
        )
        .await;
        let id = workflow_id(found, node);
        let _previous = children.insert(node, child_from_id(node, id));
    }
    let build_b = match &children["build_b"] {
        Child::Graph(run) => run.clone(),
        Child::Durable(_) => panic!("build_b is a graph"),
    };

    // Deterministic kill place: first_build has run (build_a completed, the other builds open), build_b waits for its
    // signal, the step of test_x and the task of build_c stand at their gate.
    wait_effect_keys(&url, "note", &[TRAIN_ID]).await;
    wait_body_keys(&url, "test", &["x"], 1).await;
    wait_body_keys(&url, "break", &["c"], 1).await;
    let hold_open = async || {
        open_step_of_kind(&app, &build_b, horsies::StepKind::SignalWait)
            .await
            .then_some(())
    };
    wait_until(hold_open, STEP_BOUND, "build_b waiting for its signal").await;
    let _exit = scenario
        .workers
        .get(first)
        .kill_tree()
        .expect("the kill of the first worker");
    assert!(
        !scenario.workers.get(first).alive().expect("poll the killed worker"),
        "the killed worker is still alive"
    );

    let second = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let _second_worker = live_worker_id(&app, scenario.workers.pid(second)).await;
    ledger::open_gate(&url, TRAIN_GATE)
        .await
        .expect("the train gate opens");
    let sent = app
        .signal(
            &build_b,
            GO.with(Go {
                build: "b".to_owned(),
            }),
        )
        .await;
    match sent {
        SignalOutcome::Signaled(_) => {}
        other => panic!("the signal of build_b: {other:?}"),
    }
    let end = wait_for_end(&app, &root, END_BOUND).await;
    let expected_end = QuorumValue {
        train_id: TRAIN_ID.to_owned(),
        ends: vec![
            ("x".to_owned(), "COMPLETED".to_owned()),
            ("y".to_owned(), "COMPLETED".to_owned()),
            ("z".to_owned(), "DECLARED TEST_FAILED".to_owned()),
        ],
    };
    match end {
        Ok(actual) => assert_eq!(actual, expected_end),
        Err(failure) => panic!("release_train end: {failure}"),
    }
    invariants::check_workflow_end(
        &app,
        &root,
        RunEndKind::Completed,
        &completed_text(&expected_end),
    )
    .await;

    // The nodes that never ran: the skip chain made no run and no body; the child that is skipped reads SKIPPED.
    for node in ["docs", "announce_docs"] {
        assert_eq!(
            node_outcome_text(&app, &root, node).await,
            "SKIPPED",
            "{node}: not skipped"
        );
        assert!(
            invariants::step_run_id(&app, &root, StepAddress::Node(node))
                .await
                .is_none(),
            "{node}: a skipped node made a run"
        );
    }
    let docs_state = match app
        .step(&root, "docs".to_owned(), program::docs_definition())
        .await
    {
        Ok(state) => state,
        Err(reason) => panic!("docs: {reason}"),
    };
    assert!(
        matches!(docs_state.facts, StepFacts::Skipped(_)),
        "docs: {:?}",
        docs_state.facts
    );
    let announce_state = match app
        .step(&root, "announce_docs".to_owned(), program::announce_docs_definition())
        .await
    {
        Ok(state) => state,
        Err(reason) => panic!("announce_docs: {reason}"),
    };
    assert!(
        matches!(announce_state.facts, StepFacts::Skipped(_)),
        "announce_docs: {:?}",
        announce_state.facts
    );
    let publish = match app
        .step(&root, "publish_docs".to_owned(), program::publish_definition())
        .await
    {
        Ok(state) => state,
        Err(reason) => panic!("publish_docs: {reason}"),
    };
    assert!(
        matches!(publish.facts, StepFacts::Skipped(_)),
        "publish_docs: {:?}",
        publish.facts
    );

    // outcome_everywhere: each child through wait, state, end event and the parent's node.
    let fresh = producer(program::definitions(mode), &url).expect("the fresh app");
    for spec in &CHILD_SPEC {
        let child = &children[spec.name];
        assert_eq!(
            child.wait_text(&app).await,
            spec.text,
            "{}: wait text",
            spec.name
        );
        assert_eq!(
            child.state_end(&app).await,
            spec.end,
            "{}: state end",
            spec.name
        );
        assert_eq!(
            child.end_event_end(&app).await,
            spec.end,
            "{}: end event",
            spec.name
        );
        assert_eq!(
            node_outcome_text(&app, &root, spec.name).await,
            spec.text,
            "{}: node outcome",
            spec.name
        );
        assert_eq!(
            child.read_text(&fresh).await,
            child.read_text(&app).await,
            "{}: a fresh app read another outcome",
            spec.name
        );
    }
    assert_eq!(
        invariants::read_text(&fresh, &root).await,
        completed_text(&expected_end),
        "a fresh app read the root"
    );
    fresh.close().await;

    // The nested failure: deep's own child graph failed first, at depth 2.
    let deep_id = children["deep"].id().clone();
    let deep_ref = match &children["deep"] {
        Child::Graph(run) => run.clone(),
        Child::Durable(_) => panic!("deep is a graph"),
    };
    let inner = child_run(
        &app,
        &deep_ref,
        StepAddress::Node("inner"),
        "the run of the inner graph",
    )
    .await;
    let inner = program::inner_ref(workflow_id(inner, "the inner graph"));
    let inner_end = match app.wait(&inner, Duration::ZERO).await {
        Err(WaitError::NotCompleted(not_completed)) => {
            describe_graph_run_end(not_completed.reason)
        }
        other => panic!("inner graph end: {other:?}"),
    };
    assert_eq!(inner_end, "FAILED EndJoinNotMet", "inner graph");
    invariants::check_origin(
        &app,
        &inner,
        &Origin::SentByRun {
            run: RunId::Workflow(deep_id),
            step: Some(1),
        },
    )
    .await;

    // first_build began before build_b ended.
    let first_build = match app
        .step(&root, "first_build".to_owned(), program::note_definition())
        .await
    {
        Ok(state) => state,
        Err(reason) => panic!("first_build: {reason}"),
    };
    let note = match first_build.outcome {
        Some(Ok(note)) => note,
        other => panic!("first_build outcome: {other:?}"),
    };
    assert_eq!(
        note,
        Note {
            train_id: TRAIN_ID.to_owned(),
            ends: NOTED_BUILDS
                .iter()
                .map(|name| ((*name).to_owned(), "COMPLETED".to_owned()))
                .collect(),
        },
        "first_build note"
    );
    let b_events = invariants::history(&app, &build_b).await;
    assert!(
        mix::effect_time(&url, "note", TRAIN_ID).await < mix::end_event_time(&b_events),
        "the note was applied after build_b ended"
    );
    let expected_audit = Audit {
        train_id: TRAIN_ID.to_owned(),
        lint: "DECLARED LINT_FAILED".to_owned(),
        docs: "SKIPPED".to_owned(),
    };
    let audit = match app
        .step(&root, "audit".to_owned(), program::audit_definition())
        .await
    {
        Ok(state) => state,
        Err(reason) => panic!("audit: {reason}"),
    };
    assert!(
        matches!(audit.outcome, Some(Ok(ref found)) if *found == expected_audit),
        "audit: {:?}",
        audit.outcome
    );
    let lint = match app
        .step(&root, "lint".to_owned(), program::lint_definition())
        .await
    {
        Ok(state) => state,
        Err(reason) => panic!("lint: {reason}"),
    };
    assert!(
        matches!(
            lint.outcome,
            Some(Err(StepError::Failed(LintFailed::LintFailed { .. })))
        ),
        "lint: {:?}",
        lint.outcome
    );

    // effects_once and bodies_bounded: the two gated bodies started twice (the kill ended the first attempt); the
    // skipped nodes started nothing.
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("build", &["a", "b"]),
            ("note", &[TRAIN_ID]),
            ("test", &["x", "y"]),
            ("quorum", &[TRAIN_ID]),
            ("lint_attempts", &[TRAIN_ID]),
            ("audit", &[TRAIN_ID]),
        ]),
    )
    .await;
    let mut starts = BTreeMap::new();
    for (body, key, count) in [
        ("build", "a", 1),
        ("build", "b", 1),
        ("break", "c", 2),
        ("inner_break", "deep-inner", 1),
        ("note", TRAIN_ID, 1),
        ("test", "x", 2),
        ("test", "y", 1),
        ("quorum", TRAIN_ID, 1),
        ("lint_attempts", TRAIN_ID, 1),
        ("audit", TRAIN_ID, 1),
    ] {
        let _previous = starts.insert(body_key(body, key), count);
    }
    invariants::check_body_starts(&url, &starts).await;
    for body in ["break", "test"] {
        invariants::check_tokens_grow(&url, body, &[]).await;
    }

    // crash_traceable: the two gated tasks lost one attempt on the killed worker; no wake-up read a loss elsewhere.
    let build_c_ref = match &children["build_c"] {
        Child::Graph(run) => run.clone(),
        Child::Durable(_) => panic!("build_c is a graph"),
    };
    let broken = child_run(
        &app,
        &build_c_ref,
        StepAddress::Node("broken"),
        "the run of broken",
    )
    .await;
    let broken = program::break_task_ref(task_id(broken, "broken"));
    let facts = invariants::attempts(&app, &broken).await;
    let lost = invariants::check_lost_then_retried(&facts, &killed_worker, "build_c broken");
    assert_eq!(lost, 1, "build_c broken lost {lost} attempts");
    let test_x = match &children["test_x"] {
        Child::Durable(run) => run.clone(),
        Child::Graph(_) => panic!("test_x is a durable function"),
    };
    let x_step = child_run(
        &app,
        &test_x,
        StepAddress::Number(1),
        "the step of test_x",
    )
    .await;
    let x_step = program::test_gated_task_ref(task_id(x_step, "test_x step"));
    let facts = invariants::attempts(&app, &x_step).await;
    let lost = invariants::check_lost_then_retried(&facts, &killed_worker, "test_x step");
    assert_eq!(lost, 1, "test_x step lost {lost} attempts");
    let _ = invariants::check_lost_wake_ups(&app, &root, &killed_worker).await;
    for child in children.values() {
        let _ = child.check_lost_wake_ups(&app, &killed_worker).await;
    }

    // signals_once, lineage, no_stuck_run.
    invariants::check_signals_once(&app, &build_b, &[SignalDelivery::Delivered]).await;
    invariants::check_origin(&app, &root, &Origin::SentByCaller).await;
    for (node, child) in &children {
        let number = node_step_number(&app, &root, node).await;
        let expected = Origin::SentByRun {
            run: RunId::Workflow(root.id().clone()),
            step: Some(number),
        };
        child.check_origin(&app, &expected).await;
    }
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => cmp_08_release_train_joins_skips_and_nested_failures_through_a_worker_kill_isolated,
        SharedAsync => cmp_08_release_train_joins_skips_and_nested_failures_through_a_worker_kill_shared_async,
    ]
);

/// The smallest reproduction of the defect: the node `first` of the any-of probe reads the outcome of the child
/// `held`, which is open, as `NodeNotEnded`. The Rust client `NodeOutcomeValue` has no `not_ended` kind, so it refuses the
/// stored input and `first` fails with `STORED_INPUT_UNREADABLE`.
type ProbeRead = horsies::StepState<Result<Note, StepError<horsies::NoError, NodeEndReason>>>;

async fn scenario_probe(mode: Mode) -> (Scenario, Client, program::AnyProbeRef, ProbeRead) {
    let mut scenario = Scenario::start(WORKER, "cmp08probe")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::ReleaseTrain, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let first_pid = scenario.workers.pid(first);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _worker = live_worker_id(&app, first_pid).await;
    let started = when_range_open(async || {
        app.start(program::any_probe_call(
            mode,
            Train {
                train_id: TRAIN_ID.to_owned(),
            },
        ))
        .await
    })
    .await;
    let root = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of any_probe: {other:?}"),
    };
    let read = wait_until(
        async || {
            match app
                .step(&root, "first".to_owned(), program::probe_note_definition())
                .await
            {
                Ok(state) if matches!(state.facts, StepFacts::Ended(_)) => Some(state),
                Ok(_) | Err(_) => None,
            }
        },
        STEP_BOUND,
        "the node first ended",
    )
    .await;
    (scenario, app, root, read)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Rust client NodeOutcomeValue decode has no kind `not_ended` (NodeNotEnded): a node behind an any-of join cannot read a member that has not ended (spec bug B12)"]
async fn cmp_08_bug_a_node_behind_an_any_of_join_reads_a_member_that_has_not_ended() {
    let (scenario, app, root, first) = scenario_probe(Mode::Isolated).await;
    let expected = Note {
        train_id: TRAIN_ID.to_owned(),
        ends: vec![
            ("fast".to_owned(), "COMPLETED".to_owned()),
            ("held".to_owned(), "NOT_ENDED".to_owned()),
        ],
    };
    match first.outcome {
        Some(Ok(note)) => assert_eq!(note, expected),
        other => panic!("the node first: {other:?}"),
    }
    let held = child_run(
        &app,
        &root,
        StepAddress::Node("held"),
        "the run of held",
    )
    .await;
    let held = program::build_hold_ref(workflow_id(held, "held"));
    let sent = app
        .signal(
            &held,
            GO.with(Go {
                build: "held".to_owned(),
            }),
        )
        .await;
    match sent {
        SignalOutcome::Signaled(_) => {}
        other => panic!("the signal of held: {other:?}"),
    }
    match wait_for_end(&app, &root, STEP_BOUND).await {
        Ok(_) => {}
        Err(failure) => panic!("any_probe end: {failure}"),
    }
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn known_defect_the_node_behind_an_any_of_join_cannot_read_an_open_member() {
    let (scenario, app, _root, first) = scenario_probe(Mode::Isolated).await;
    match first.outcome {
        Some(Err(StepError::NotCompleted(not_completed))) => match not_completed.reason {
            NodeEndReason::SystemFailure(failure) => {
                assert_eq!(
                    failure.code,
                    NodeEndFailure::StoredInputUnreadable,
                    "the failure of first: {failure:?}"
                );
                assert!(
                    failure.detail.contains("not_ended"),
                    "the failure detail does not name the unknown kind: {}",
                    failure.detail
                );
            }
            other => panic!("the failure reason of first: {other:?}"),
        },
        other => panic!("the node first completed or ended another way: {other:?}"),
    }
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

#[test]
fn known_defect_the_not_ended_node_outcome_does_not_decode() {
    type GraphChildOutcome =
        horsies::NodeOutcomeValue<program::Built, horsies::NoError, horsies::GraphNodeEndReason>;
    let text = r#"{"kind":"not_ended"}"#;
    match serde_json::from_str::<GraphChildOutcome>(text) {
        Ok(_) => panic!(
            "the stored outcome of an open node decodes now: remove the #[ignore] of the any-of probe and the reproductions"
        ),
        Err(error) => assert!(
            error.to_string().contains("unknown kind `not_ended`"),
            "{error}"
        ),
    }
}
