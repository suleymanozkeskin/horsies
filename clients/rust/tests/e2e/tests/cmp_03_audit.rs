//! Scenario CMP-03 (composition): a graph whose child graphs and child durable functions end every way, read through
//! every surface.
//!
//! Known defect of the Rust client (decode of a stored node outcome): the node `tally` takes the outcomes of the child
//! runs as its input. The core writes the outcome of a child run that ended cancelled as `{"kind":"err",
//! "code":"CANCELLED_BY_OPERATOR", "cancel_cause":"CANCELLED_BY_OPERATOR", ...}`; the client decodes an `err` outcome by
//! its code in `error_codec::end_wire_of_err` (an end join, a deadline code, a failure code) and has no case for a cancel
//! code, so the input of `tally` is refused (`STORED_INPUT_UNREADABLE`), `tally` never runs, and the audit ends
//! `END_JOIN_NOT_MET`. The scenario is kept whole as `#[ignore]` tests (`..._whole_scenario_*`). The reproduction tests
//! (`..._known_defect_*`) run the same scenario with the same checks on every child and assert the wrong end of the audit;
//! they fail when the defect is fixed, and then the `#[ignore]` goes and the reproductions go.

use std::collections::BTreeMap;
use std::time::Duration;

use horsies::{
    Client, CommandOutcome, Origin, Reason, ReasonCode, RunEndKind, RunId, RunningSteps,
    StartOutcome, StepError, StepFacts, StepKind, WaitAnswer, WaitError, WorkflowCommandReason,
    WorkflowRunId,
};
use horsies_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use horsies_e2e::helpers::{open_step_of_kind, wait_for_end, wait_for_open_step};
use horsies_e2e::invariants::{
    self, StepAddress, body_key, completed_text, effect_set, workflow_id,
};
use horsies_e2e::liveness::STEP_BOUND;
use horsies_e2e::programs::audit::{
    self as program, AUDIT_ID, AuditIn, ChildDurableRef, ChildGraphRef, DURABLE_CHILDREN,
    GRAPH_CHILDREN, Tally,
};
use horsies_e2e::selection::{Mode, Program, Selection};
use horsies_e2e::{scenario_per_mode, scenario_per_mode_ignored};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");

/// From the operator commands to the end of the audit: the deadline of the late children (3 s) and the tally node.
const END_BOUND: Duration = STEP_BOUND;

/// How one child must end: the end kind, the text of the end that the tally carries, and the code of the reason
/// (`None`: the child completes).
struct Spec {
    name: &'static str,
    end: RunEndKind,
    text: &'static str,
    code: Option<&'static str>,
}

// The specification of CMP-03: how each child ends, written out from the scenario.
const SPEC: [Spec; 8] = [
    Spec {
        name: "g_ok",
        end: RunEndKind::Completed,
        text: "COMPLETED",
        code: None,
    },
    Spec {
        name: "g_join",
        end: RunEndKind::Failed,
        text: "FAILED EndJoinNotMet",
        code: Some("END_JOIN_NOT_MET"),
    },
    Spec {
        name: "g_failed",
        end: RunEndKind::Failed,
        text: "FAILED FAILED_BY_OPERATOR",
        code: Some("FAILED_BY_OPERATOR"),
    },
    Spec {
        name: "g_cancel",
        end: RunEndKind::Cancelled,
        text: "CANCELLED CANCELLED_BY_OPERATOR",
        code: Some("CANCELLED_BY_OPERATOR"),
    },
    Spec {
        name: "g_late",
        end: RunEndKind::DeadlinePassed,
        text: "DEADLINE_PASSED WORKFLOW_RUN_DEADLINE_PASSED",
        code: Some("WORKFLOW_RUN_DEADLINE_PASSED"),
    },
    Spec {
        name: "d_failed",
        end: RunEndKind::Failed,
        text: "FAILED FAILED_OUTCOME_RETURNED",
        code: Some("FAILED_OUTCOME_RETURNED"),
    },
    Spec {
        name: "d_cancel",
        end: RunEndKind::Cancelled,
        text: "CANCELLED CANCELLED_BY_OPERATOR",
        code: Some("CANCELLED_BY_OPERATOR"),
    },
    Spec {
        name: "d_late",
        end: RunEndKind::DeadlinePassed,
        text: "DEADLINE_PASSED WORKFLOW_RUN_DEADLINE_PASSED",
        code: Some("WORKFLOW_RUN_DEADLINE_PASSED"),
    },
];

fn spec_tally() -> Tally {
    let order = GRAPH_CHILDREN.iter().chain(DURABLE_CHILDREN.iter());
    let ends = order
        .map(|name| match SPEC.iter().find(|spec| spec.name == *name) {
            Some(spec) => ((*name).to_owned(), spec.text.to_owned()),
            None => panic!("the child {name} has no line in the specification"),
        })
        .collect();
    Tally {
        audit_id: AUDIT_ID.to_owned(),
        ends,
    }
}

/// A child run of the audit, of either form.
enum Child {
    Graph(ChildGraphRef),
    Durable(ChildDurableRef),
}

/// What a read of a child says about its end: how it ended, and the code of its reason.
#[derive(Debug, PartialEq, Eq)]
enum EndedAs {
    Completed,
    NotCompleted(&'static str),
}

fn ended_as<T, E, N: Reason>(outcome: &Result<T, StepError<E, N>>) -> EndedAs {
    match outcome {
        Ok(_) => EndedAs::Completed,
        Err(StepError::Failed(_)) => panic!("a child of the audit ended with a declared error"),
        Err(StepError::NotCompleted(not_completed)) => {
            EndedAs::NotCompleted(not_completed.reason.code().text())
        }
    }
}

fn waited_as<R, T, E, N: Reason>(waited: Result<WaitAnswer<T, R>, WaitError<E, N>>) -> EndedAs {
    match waited {
        Ok(WaitAnswer::Completed(_)) => EndedAs::Completed,
        Ok(WaitAnswer::StillOpen(_)) => panic!("a child of the audit is still open"),
        Err(WaitError::Failed(_)) => panic!("a child of the audit ended with a declared error"),
        Err(WaitError::NotCompleted(not_completed)) => {
            EndedAs::NotCompleted(not_completed.reason.code().text())
        }
        Err(WaitError::NotRead(reason)) => {
            panic!("a child of the audit cannot be read: {reason:?}")
        }
    }
}

impl Child {
    fn id(&self) -> &WorkflowRunId {
        match self {
            Child::Graph(run) => run.id(),
            Child::Durable(run) => run.id(),
        }
    }

    async fn read_text(&self, app: &Client) -> String {
        match self {
            Child::Graph(run) => invariants::read_text(app, run).await,
            Child::Durable(run) => invariants::read_text(app, run).await,
        }
    }

    async fn wait_as(&self, app: &Client) -> EndedAs {
        match self {
            Child::Graph(run) => waited_as(invariants::wait_now(app, run).await),
            Child::Durable(run) => waited_as(invariants::wait_now(app, run).await),
        }
    }

    async fn end_event_kind(&self, app: &Client) -> RunEndKind {
        match self {
            Child::Graph(run) => invariants::end_event(app, run).await.1.end,
            Child::Durable(run) => invariants::end_event(app, run).await.1.end,
        }
    }

    async fn state_end(&self, app: &Client) -> horsies::WorkflowRunStatus {
        let state = match self {
            Child::Graph(run) => app.state(run).await,
            Child::Durable(run) => app.state(run).await,
        };
        match state {
            Ok(state) => state.state,
            Err(reason) => panic!("state of {}: {reason}", self.id()),
        }
    }

    async fn fail(&self, app: &Client, reason: &str) -> CommandOutcome<WorkflowCommandReason> {
        match self {
            Child::Graph(run) => app.fail(run, RunningSteps::StopRunningSteps, reason).await,
            Child::Durable(run) => app.fail(run, RunningSteps::StopRunningSteps, reason).await,
        }
    }

    async fn cancel(&self, app: &Client, reason: &str) -> CommandOutcome<WorkflowCommandReason> {
        match self {
            Child::Graph(run) => {
                app.cancel(run, RunningSteps::StopRunningSteps, reason)
                    .await
            }
            Child::Durable(run) => {
                app.cancel(run, RunningSteps::StopRunningSteps, reason)
                    .await
            }
        }
    }

    async fn history_len(&self, app: &Client) -> usize {
        match self {
            Child::Graph(run) => invariants::history(app, run).await.len(),
            Child::Durable(run) => invariants::history(app, run).await.len(),
        }
    }

    async fn open_signal_wait(&self, app: &Client) -> bool {
        match self {
            Child::Graph(run) => open_step_of_kind(app, run, StepKind::SignalWait).await,
            Child::Durable(run) => open_step_of_kind(app, run, StepKind::SignalWait).await,
        }
    }

    async fn wait_for_open_step(&self, app: &Client, kind: StepKind, what: &str) {
        match self {
            Child::Graph(run) => wait_for_open_step(app, run, kind, what).await,
            Child::Durable(run) => wait_for_open_step(app, run, kind, what).await,
        }
    }

    async fn check_origin(&self, app: &Client, origin: &Origin) {
        match self {
            Child::Graph(run) => invariants::check_origin(app, run, origin).await,
            Child::Durable(run) => invariants::check_origin(app, run, origin).await,
        }
    }

    /// The step of the audit that made this child, read with the definition of the child: how the parent reads its end,
    /// and the facts of the step.
    async fn node_in(
        &self,
        app: &Client,
        audit: &program::AuditRef,
        node: &str,
    ) -> (EndedAs, StepFacts) {
        let (found, facts) = match self {
            Child::Graph(_) => {
                let state = app
                    .step(audit, node.to_owned(), program::graph_definition(node))
                    .await;
                match state {
                    Ok(state) => (state.outcome.as_ref().map(ended_as), state.facts),
                    Err(reason) => panic!("the node {node} of the audit: {reason}"),
                }
            }
            Child::Durable(_) => {
                let state = app
                    .step(audit, node.to_owned(), program::durable_definition(node))
                    .await;
                match state {
                    Ok(state) => (state.outcome.as_ref().map(ended_as), state.facts),
                    Err(reason) => panic!("the node {node} of the audit: {reason}"),
                }
            }
        };
        match found {
            Some(ended) => (ended, facts),
            None => panic!("the node {node} of the audit has no outcome: {facts}"),
        }
    }
}

fn child_of(name: &str, id: WorkflowRunId) -> Child {
    match name {
        "g_ok" => Child::Graph(program::ok_graph_ref(id)),
        "g_join" => Child::Graph(program::join_graph_ref(id)),
        "g_failed" | "g_cancel" => Child::Graph(program::hold_graph_ref(id)),
        "g_late" => Child::Graph(program::nap_graph_ref(id)),
        "d_failed" => Child::Durable(program::fail_durable_ref(id)),
        "d_cancel" | "d_late" => Child::Durable(program::hold_durable_ref(id)),
        other => panic!("the audit has no child {other}"),
    }
}

/// The tally attempt ended by horsies with `STORED_INPUT_UNREADABLE`, and its only attempt: the defect, pinned.
async fn check_tally_input_unreadable(app: &Client, root: &program::AuditRef) {
    let made = invariants::step_run_id(app, root, StepAddress::Node("tally")).await;
    let id = match made {
        Some(made) => invariants::task_id(made, "tally"),
        None => panic!(
            "the node tally made no run: {}",
            describe_audit(app, root).await
        ),
    };
    let attempts = invariants::attempts(app, &program::tally_task_ref(id)).await;
    assert_eq!(attempts.len(), 1, "the attempts of tally: {attempts:?}");
    match &attempts[0] {
        horsies::AttemptFacts::Ended(ended) => match &ended.end {
            horsies::AttemptEnd::EndedByHorsies { code, .. } => {
                assert_eq!(*code, horsies::BuiltInCode::StoredInputUnreadable)
            }
            other => panic!("the attempt of tally ended {other:?}"),
        },
        other => panic!("the attempt of tally: {other}"),
    }
}

/// The steps of the audit and the attempts of the tally, for the message of a failed audit.
async fn describe_audit(app: &Client, root: &program::AuditRef) -> String {
    let mut notes = vec![horsies_e2e::helpers::describe_run(app, root).await];
    if let Some(RunId::Task(id)) =
        invariants::step_run_id(app, root, StepAddress::Node("tally")).await
    {
        let attempts = invariants::attempts(app, &program::tally_task_ref(id.clone())).await;
        notes.push(format!(
            "tally attempts {:?}",
            attempts.iter().map(ToString::to_string).collect::<Vec<_>>()
        ));
        let encoded = horsies::TaskRunRef::of_id(id);
        match app.input(&encoded).await {
            Ok(input) => notes.push(format!("tally stored input {}", input.text)),
            Err(reason) => notes.push(format!("tally stored input unreadable: {reason}")),
        }
    }
    notes.join("; ")
}

/// Whether the client defect above shows in this run of the scenario.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Defect {
    /// The audit completes with the tally of the specification.
    Absent,
    /// The input of `tally` is unreadable: `tally` never runs, and the audit ends `END_JOIN_NOT_MET`.
    TallyInputUnreadable,
}

async fn scenario_whole(mode: Mode) {
    scenario(mode, Defect::Absent).await;
}

async fn scenario_known_defect(mode: Mode) {
    scenario(mode, Defect::TallyInputUnreadable).await;
}

async fn scenario(mode: Mode, defect: Defect) {
    let mut scenario = Scenario::start(WORKER, "cmp03")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(Selection::standard(Program::Audit, mode), "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, pid).await;
    let started = when_range_open(async || {
        app.start(program::audit_call(
            mode,
            AuditIn {
                audit_id: AUDIT_ID.to_owned(),
            },
        ))
        .await
    })
    .await;
    let root = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of the audit: {other:?}"),
    };

    let mut children: Vec<(&str, Child)> = Vec::new();
    for spec in &SPEC {
        let made = wait_until(
            async || invariants::step_run_id(&app, &root, StepAddress::Node(spec.name)).await,
            STEP_BOUND,
            &format!("the run of node {}", spec.name),
        )
        .await;
        children.push((spec.name, child_of(spec.name, workflow_id(made, spec.name))));
    }
    let child = |name: &str| -> &Child {
        match children.iter().find(|(found, _)| *found == name) {
            Some((_, child)) => child,
            None => panic!("the audit has no child {name}"),
        }
    };

    // The three children that hold for a signal are waiting in it before the operator acts.
    for name in ["g_failed", "g_cancel"] {
        child(name)
            .wait_for_open_step(
                &app,
                StepKind::SignalWait,
                &format!("{name} waiting for its signal"),
            )
            .await;
    }
    child("d_cancel")
        .wait_for_open_step(
            &app,
            StepKind::WaitForFirst,
            "d_cancel waiting for its signal",
        )
        .await;
    match child("g_failed").fail(&app, "audit: fail g_failed").await {
        CommandOutcome::Applied { .. } => {}
        other => panic!("fail g_failed: {other:?}"),
    }
    for name in ["g_cancel", "d_cancel"] {
        match child(name)
            .cancel(&app, &format!("audit: cancel {name}"))
            .await
        {
            CommandOutcome::Applied { .. } => {}
            other => panic!("{name}: {other:?}"),
        }
    }

    let end = wait_for_end(&app, &root, END_BOUND).await;
    match (defect, end) {
        (Defect::Absent, Ok(tally)) => assert_eq!(tally, spec_tally(), "the tally of the audit"),
        (Defect::Absent, Err(failure)) => {
            panic!(
                "the audit did not complete: {failure}; {}",
                describe_audit(&app, &root).await
            )
        }
        (Defect::TallyInputUnreadable, Err(WaitError::NotCompleted(not_completed))) => {
            assert_eq!(
                not_completed.reason.code(),
                ReasonCode::EndJoinNotMet,
                "the end of the audit with the defect"
            );
            check_tally_input_unreadable(&app, &root).await;
        }
        (Defect::TallyInputUnreadable, other) => {
            panic!(
                "the defect does not show any more (the audit read {other:?}): remove the #[ignore] of the whole scenario and these reproductions"
            )
        }
    }

    // A second cancel of a child that ended: RunAlreadyEnded, and it writes no event.
    let events_before = child("g_ok").history_len(&app).await;
    match child("g_ok").cancel(&app, "audit: cancel g_ok again").await {
        CommandOutcome::NotApplied(WorkflowCommandReason::RunAlreadyEnded(_)) => {}
        other => panic!("a second cancel of g_ok: {other:?}"),
    }
    assert_eq!(
        child("g_ok").history_len(&app).await,
        events_before,
        "the second cancel wrote an event"
    );

    // outcome_everywhere: for each child, its wait, its state, its end event, the node outcome in the parent and the entry
    // that tally received all read the spec.
    for spec in &SPEC {
        let run = child(spec.name);
        let expected = match spec.code {
            None => EndedAs::Completed,
            Some(code) => EndedAs::NotCompleted(code),
        };
        assert_eq!(
            run.wait_as(&app).await,
            expected,
            "{}: wait read",
            spec.name
        );
        match run.state_end(&app).await {
            horsies::WorkflowRunStatus::Ended(ended) => {
                assert_eq!(ended.end, spec.end, "{}: state end", spec.name)
            }
            other => panic!("{}: state {other}", spec.name),
        }
        assert_eq!(
            run.end_event_kind(&app).await,
            spec.end,
            "{}: end event",
            spec.name
        );
        let (node_ended, facts) = run.node_in(&app, &root, spec.name).await;
        let expected_node = match spec.code {
            None => EndedAs::Completed,
            Some(code) => EndedAs::NotCompleted(code),
        };
        assert_eq!(node_ended, expected_node, "{}: node outcome", spec.name);
        match &facts {
            StepFacts::Ended(ended) => {
                assert_eq!(ended.end, spec.end, "{}: node facts {facts}", spec.name)
            }
            other => panic!("{}: node facts {other}", spec.name),
        }
    }
    match app
        .step(
            &root,
            "g_join".to_owned(),
            program::graph_definition("g_join"),
        )
        .await
    {
        Ok(state) => match state.outcome {
            Some(Err(StepError::NotCompleted(not_completed))) => match not_completed.reason {
                horsies::GraphChildStepEndReason::EndJoinNotMet(unmet) => {
                    assert_eq!(
                        unmet.not_completed,
                        vec!["seal".to_owned()],
                        "the nodes that the end join needed"
                    );
                    assert_eq!(unmet.total, 1);
                }
                other => panic!("the end of g_join in the audit: {other:?}"),
            },
            other => panic!("the outcome of g_join in the audit: {other:?}"),
        },
        Err(reason) => panic!("the node g_join: {reason}"),
    }
    let fresh = producer(program::definitions(mode), &url).expect("the fresh producer");
    let root_text = invariants::read_text(&app, &root).await;
    assert_eq!(
        invariants::read_text(&fresh, &root).await,
        root_text,
        "a fresh app read another outcome of the audit"
    );
    for spec in &SPEC {
        let run = child(spec.name);
        assert_eq!(
            run.read_text(&fresh).await,
            run.read_text(&app).await,
            "{}: a fresh app read another outcome",
            spec.name
        );
    }
    fresh.close().await;
    match defect {
        Defect::Absent => {
            assert_eq!(root_text, completed_text(&spec_tally()), "the audit");
            invariants::check_workflow_end(&app, &root, RunEndKind::Completed, &root_text).await;
            // effects_once: tally ran once; no other body wrote an effect.
            invariants::check_effects_once(&url, &effect_set(&[("tally", &[AUDIT_ID])])).await;
            invariants::check_body_starts(
                &url,
                &[(body_key("tally", AUDIT_ID), 1)].into_iter().collect(),
            )
            .await;
        }
        Defect::TallyInputUnreadable => {
            invariants::check_workflow_end(&app, &root, RunEndKind::Failed, &root_text).await;
            // The body of tally never started: no body wrote the ledger.
            invariants::check_effects_once(&url, &effect_set(&[])).await;
            invariants::check_body_starts(&url, &BTreeMap::new()).await;
        }
    }

    // lineage and no_stuck_run: every child names its node as its origin.
    for (position, spec) in SPEC.iter().enumerate() {
        let run = child(spec.name);
        let (_, facts) = run.node_in(&app, &root, spec.name).await;
        let number = u32::try_from(position + 1).expect("a small position");
        assert_eq!(
            facts.number(),
            number,
            "{}: step number {}, declared {number}th",
            spec.name,
            facts.number()
        );
        run.check_origin(
            &app,
            &Origin::SentByRun {
                run: RunId::Workflow(root.id().clone()),
                step: Some(number),
            },
        )
        .await;
    }
    invariants::check_origin(&app, &root, &Origin::SentByCaller).await;
    for spec in &SPEC {
        assert!(
            !child(spec.name).open_signal_wait(&app).await,
            "{}: a signal wait is still open",
            spec.name
        );
    }
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode_ignored!(
    scenario_whole,
    ignore = "DEFECT: the client cannot decode the stored outcome of a child run that ended cancelled (error_codec::end_wire_of_err has no cancel code), so the input of tally is unreadable; see the module comment",
    [
        Isolated => cmp_03_audit_whole_scenario_graph_reads_every_end_of_child_graphs_and_child_durables_isolated,
        SharedAsync => cmp_03_audit_whole_scenario_graph_reads_every_end_of_child_graphs_and_child_durables_shared_async,
    ]
);

scenario_per_mode!(
    scenario_known_defect,
    [
        Isolated => cmp_03_audit_known_defect_cancelled_child_makes_the_tally_input_unreadable_isolated,
        SharedAsync => cmp_03_audit_known_defect_cancelled_child_makes_the_tally_input_unreadable_shared_async,
    ]
);

// The smallest reproduction of the defect: the decode of the stored outcomes that the core writes for the children of
// the audit. The outcomes that end by a failure code, a deadline code and an end join decode; the outcome of a child that
// ended cancelled does not.

type GraphChildOutcome =
    horsies::NodeOutcomeValue<program::WorkDone, horsies::NoError, horsies::GraphNodeEndReason>;
type DurableChildOutcome =
    horsies::NodeOutcomeValue<program::WorkDone, horsies::NoError, horsies::NodeEndReason>;

const STORED_OK: &str = r#"{"kind":"ok","value":{"name":"g_ok"}}"#;
const STORED_END_JOIN: &str = r#"{"kind":"err","code":"END_JOIN_NOT_MET","message":"end join not met (BAD_WORK: the task failed with the declared error BAD_WORK)","data":{"not_completed_node_ids":["seal"],"total_not_completed":1,"primary_error_code":"BAD_WORK","primary_error_message":"the task failed with the declared error BAD_WORK"},"ended_at":"2026-12-19T08:22:18.910506Z","cancel_cause":null,"deadline_cause":null}"#;
const STORED_FAILED_BY_OPERATOR: &str = r#"{"kind":"err","code":"FAILED_BY_OPERATOR","message":"audit: fail g_failed","data":null,"ended_at":"2026-12-19T08:22:19.242598Z","cancel_cause":null,"deadline_cause":null}"#;
const STORED_DEADLINE: &str = r#"{"kind":"err","code":"WORKFLOW_RUN_DEADLINE_PASSED","message":null,"data":null,"ended_at":"2026-12-19T08:22:24.373274Z","cancel_cause":null,"deadline_cause":"WORKFLOW_RUN_DEADLINE_PASSED"}"#;
const STORED_FAILED_OUTCOME_RETURNED: &str = r#"{"kind":"err","code":"FAILED_OUTCOME_RETURNED","message":"the code returned the failed outcome StepNotCompleted (UNHANDLED_EXCEPTION) of the call Step","data":null,"ended_at":"2026-12-19T08:22:19.302828Z","cancel_cause":null,"deadline_cause":null}"#;
const STORED_CANCELLED: &str = r#"{"kind":"err","code":"CANCELLED_BY_OPERATOR","message":null,"data":null,"ended_at":"2026-12-19T08:22:19.278221Z","cancel_cause":"CANCELLED_BY_OPERATOR","deadline_cause":null}"#;

#[test]
fn the_stored_outcomes_of_a_child_run_that_ended_by_a_failure_a_deadline_or_an_end_join_decode() {
    for text in [
        STORED_OK,
        STORED_END_JOIN,
        STORED_FAILED_BY_OPERATOR,
        STORED_DEADLINE,
    ] {
        if let Err(error) = serde_json::from_str::<GraphChildOutcome>(text) {
            panic!("{text}: {error}");
        }
    }
    for text in [STORED_FAILED_OUTCOME_RETURNED, STORED_DEADLINE] {
        if let Err(error) = serde_json::from_str::<DurableChildOutcome>(text) {
            panic!("{text}: {error}");
        }
    }
}

#[test]
fn known_defect_the_stored_outcome_of_a_child_run_that_ended_cancelled_does_not_decode() {
    let graph = serde_json::from_str::<GraphChildOutcome>(STORED_CANCELLED)
        .err()
        .map(|error| error.to_string());
    let durable = serde_json::from_str::<DurableChildOutcome>(STORED_CANCELLED)
        .err()
        .map(|error| error.to_string());
    for refused in [graph, durable] {
        match refused {
            Some(message) => assert!(
                message.contains("unknown step outcome error code `CANCELLED_BY_OPERATOR`"),
                "{message}"
            ),
            None => panic!(
                "the stored outcome of a cancelled child decodes now: remove the #[ignore] of the whole scenario and the reproductions"
            ),
        }
    }
}
