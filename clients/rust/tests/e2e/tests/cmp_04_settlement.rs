//! Scenario CMP-04 (composition): account settlement, durable and graph children that end every way through a
//! worker kill.

use std::collections::BTreeMap;
use std::time::Duration;

use perennial::{
    AttemptEnd, AttemptFacts, BuiltInCode, Client, CommandOutcome, Origin, RunEndKind, RunId,
    RunningSteps, StartOutcome, StepError, StepFacts, StepKind, WaitError, WorkflowRunId,
    WorkflowRunState,
    sets::{DurableRunEndReason, GraphRunEndReason},
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use perennial_e2e::helpers::{child_run, suspended_in_step_of_kind, wait_body_keys, wait_for_end};
use perennial_e2e::invariants::{
    self, BodyKey, StepAddress, body_key, completed_text, effect_set, task_id, workflow_id,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::{RECOVERY_BOUND, STEP_BOUND};
use perennial_e2e::programs::settlement::{
    self as program, ACCOUNTS, AccountFrozen, Accounts, BATCH_ID, Done, FROZEN_REASON, LEDGERS,
    Settled, Settlement,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const END_BOUND: Duration = Duration::from_secs(RECOVERY_BOUND.as_secs() + 60);

struct Spec {
    end: RunEndKind,
    text: &'static str,
}

fn spec() -> Vec<&'static str> {
    ACCOUNTS.into_iter().chain(LEDGERS).collect()
}

fn spec_of(name: &str) -> Spec {
    match name {
        "a1" => Spec {
            end: RunEndKind::Completed,
            text: "COMPLETED",
        },
        "a2" => Spec {
            end: RunEndKind::Failed,
            text: "DECLARED ACCOUNT_FROZEN chargeback",
        },
        "a3" => Spec {
            end: RunEndKind::Failed,
            text: "FAILED FAILED_OUTCOME_RETURNED",
        },
        "a4" => Spec {
            end: RunEndKind::Cancelled,
            text: "CANCELLED CANCELLED_BY_OPERATOR",
        },
        "a5" => Spec {
            end: RunEndKind::DeadlinePassed,
            text: "DEADLINE_PASSED WORKFLOW_RUN_DEADLINE_PASSED",
        },
        "l1" => Spec {
            end: RunEndKind::Failed,
            text: "FAILED FAILED_BY_OPERATOR",
        },
        "l2" => Spec {
            end: RunEndKind::Cancelled,
            text: "CANCELLED CANCELLED_BY_OPERATOR",
        },
        "l3" => Spec {
            end: RunEndKind::DeadlinePassed,
            text: "DEADLINE_PASSED WORKFLOW_RUN_DEADLINE_PASSED",
        },
        other => panic!("the settlement has no child {other}"),
    }
}

fn expected_settlement() -> Settlement {
    Settlement {
        batch_id: BATCH_ID.to_owned(),
        ends: spec()
            .into_iter()
            .map(|name| (name.to_owned(), spec_of(name).text.to_owned()))
            .collect(),
    }
}

fn child_step(name: &str) -> u32 {
    let position = spec()
        .into_iter()
        .position(|candidate| candidate == name)
        .unwrap_or_else(|| panic!("the settlement has no child {name}"));
    u32::try_from(position + 1).expect("the step number fits u32")
}

fn describe_durable_run(reason: DurableRunEndReason) -> String {
    match reason {
        DurableRunEndReason::BuiltInFailure(reason) => format!("FAILED {}", reason.code.text()),
        DurableRunEndReason::FailedOutcomeReturned(reason) => {
            format!("FAILED {}", perennial::Reason::code(&reason).text())
        }
        DurableRunEndReason::Cancelled(reason) => format!("CANCELLED {}", reason.code.text()),
        DurableRunEndReason::DeadlinePassed(reason) => {
            format!("DEADLINE_PASSED {}", reason.code.text())
        }
    }
}

fn describe_graph_run(reason: GraphRunEndReason) -> String {
    match reason {
        GraphRunEndReason::EndJoinNotMet(_) => "FAILED END_JOIN_NOT_MET".to_owned(),
        GraphRunEndReason::BuiltInFailure(reason) => format!("FAILED {}", reason.code.text()),
        GraphRunEndReason::FailedOutcomeReturned(reason) => {
            format!("FAILED {}", perennial::Reason::code(&reason).text())
        }
        GraphRunEndReason::Cancelled(reason) => format!("CANCELLED {}", reason.code.text()),
        GraphRunEndReason::DeadlinePassed(reason) => {
            format!("DEADLINE_PASSED {}", reason.code.text())
        }
    }
}

fn describe_durable_wait(
    outcome: Result<Settled, WaitError<AccountFrozen, DurableRunEndReason>>,
) -> String {
    match outcome {
        Ok(_) => "COMPLETED".to_owned(),
        Err(WaitError::Failed(AccountFrozen::AccountFrozen { reason, .. })) => {
            format!("DECLARED ACCOUNT_FROZEN {reason}")
        }
        Err(WaitError::NotCompleted(not_completed)) => describe_durable_run(not_completed.reason),
        Err(WaitError::NotRead(reason)) => panic!("a durable child cannot be read: {reason:?}"),
    }
}

fn describe_graph_wait(
    outcome: Result<Done, WaitError<perennial::NoError, GraphRunEndReason>>,
) -> String {
    match outcome {
        Ok(_) => "COMPLETED".to_owned(),
        Err(WaitError::Failed(never)) => match never {},
        Err(WaitError::NotCompleted(not_completed)) => describe_graph_run(not_completed.reason),
        Err(WaitError::NotRead(reason)) => panic!("a graph child cannot be read: {reason:?}"),
    }
}

fn describe_durable_step(
    outcome: &Result<Settled, StepError<AccountFrozen, perennial::sets::ChildStepEndReason>>,
) -> String {
    match outcome {
        Ok(_) => "COMPLETED".to_owned(),
        Err(StepError::Failed(AccountFrozen::AccountFrozen { reason, .. })) => {
            format!("DECLARED ACCOUNT_FROZEN {reason}")
        }
        Err(StepError::NotCompleted(not_completed)) => match &not_completed.reason {
            perennial::sets::ChildStepEndReason::BuiltInFailure(reason) => {
                format!("FAILED {}", reason.code.text())
            }
            perennial::sets::ChildStepEndReason::FailedOutcomeReturned(reason) => {
                format!("FAILED {}", perennial::Reason::code(reason).text())
            }
            perennial::sets::ChildStepEndReason::Cancelled(reason) => {
                format!("CANCELLED {}", reason.code.text())
            }
            perennial::sets::ChildStepEndReason::DeadlinePassed(reason) => {
                format!("DEADLINE_PASSED {}", reason.code.text())
            }
            perennial::sets::ChildStepEndReason::NodeSkipped(_) => "SKIPPED".to_owned(),
            perennial::sets::ChildStepEndReason::ChildStepKeptRunning(_) => {
                "KEPT_RUNNING".to_owned()
            }
        },
    }
}

fn describe_graph_step(
    outcome: &Result<Done, StepError<perennial::NoError, perennial::sets::GraphChildStepEndReason>>,
) -> String {
    match outcome {
        Ok(_) => "COMPLETED".to_owned(),
        Err(StepError::Failed(never)) => match *never {},
        Err(StepError::NotCompleted(not_completed)) => match &not_completed.reason {
            perennial::sets::GraphChildStepEndReason::EndJoinNotMet(_) => {
                "FAILED END_JOIN_NOT_MET".to_owned()
            }
            perennial::sets::GraphChildStepEndReason::NodeSkipped(_) => "SKIPPED".to_owned(),
            perennial::sets::GraphChildStepEndReason::BuiltInFailure(reason) => {
                format!("FAILED {}", reason.code.text())
            }
            perennial::sets::GraphChildStepEndReason::FailedOutcomeReturned(reason) => {
                format!("FAILED {}", perennial::Reason::code(reason).text())
            }
            perennial::sets::GraphChildStepEndReason::Cancelled(reason) => {
                format!("CANCELLED {}", reason.code.text())
            }
            perennial::sets::GraphChildStepEndReason::DeadlinePassed(reason) => {
                format!("DEADLINE_PASSED {}", reason.code.text())
            }
            perennial::sets::GraphChildStepEndReason::ChildStepKeptRunning(_) => {
                "KEPT_RUNNING".to_owned()
            }
        },
    }
}

enum Child {
    Durable(program::SettleAccountRef),
    Graph(program::LedgerCheckRef),
}

impl Child {
    fn id(&self) -> &WorkflowRunId {
        match self {
            Child::Durable(run) => run.id(),
            Child::Graph(run) => run.id(),
        }
    }

    async fn wait_text_with_bound(&self, app: &Client, bound: Duration) -> String {
        match self {
            Child::Durable(run) => describe_durable_wait(wait_for_end(app, run, bound).await),
            Child::Graph(run) => describe_graph_wait(wait_for_end(app, run, bound).await),
        }
    }

    async fn read_text(&self, app: &Client) -> String {
        match self {
            Child::Durable(run) => invariants::read_text(app, run).await,
            Child::Graph(run) => invariants::read_text(app, run).await,
        }
    }

    async fn state_end(&self, app: &Client) -> WorkflowRunState {
        let state = match self {
            Child::Durable(run) => app.state(run).await,
            Child::Graph(run) => app.state(run).await,
        };
        match state {
            Ok(state) => state.state,
            Err(reason) => panic!("state of {}: {reason}", self.id()),
        }
    }

    async fn end_event_kind(&self, app: &Client) -> RunEndKind {
        match self {
            Child::Durable(run) => invariants::end_event(app, run).await.1.end,
            Child::Graph(run) => invariants::end_event(app, run).await.1.end,
        }
    }

    async fn fail(
        &self,
        app: &Client,
        reason: &str,
    ) -> CommandOutcome<perennial::sets::WorkflowCommandReason> {
        match self {
            Child::Durable(run) => app.fail(run, RunningSteps::StopRunningSteps, reason).await,
            Child::Graph(run) => app.fail(run, RunningSteps::StopRunningSteps, reason).await,
        }
    }

    async fn cancel(
        &self,
        app: &Client,
        reason: &str,
    ) -> CommandOutcome<perennial::sets::WorkflowCommandReason> {
        match self {
            Child::Durable(run) => {
                app.cancel(run, RunningSteps::StopRunningSteps, reason)
                    .await
            }
            Child::Graph(run) => {
                app.cancel(run, RunningSteps::StopRunningSteps, reason)
                    .await
            }
        }
    }

    async fn check_lost_wake_ups(&self, app: &Client, worker: &perennial::WorkerId) {
        match self {
            Child::Durable(run) => {
                let _lost = invariants::check_lost_wake_ups_with(
                    app,
                    run,
                    worker,
                    invariants::LostWakeUpExpectation::allowing_no_loss(),
                )
                .await;
            }
            Child::Graph(run) => {
                let _lost = invariants::check_lost_wake_ups_with(
                    app,
                    run,
                    worker,
                    invariants::LostWakeUpExpectation::allowing_no_loss(),
                )
                .await;
            }
        }
    }

    async fn check_origin(&self, app: &Client, expected: &Origin) {
        match self {
            Child::Durable(run) => invariants::check_origin(app, run, expected).await,
            Child::Graph(run) => invariants::check_origin(app, run, expected).await,
        }
    }

    async fn step_text_and_facts(
        &self,
        app: &Client,
        root: &program::AccountsRef,
        number: u32,
    ) -> (String, StepFacts) {
        match self {
            Child::Durable(_) => {
                let state = app
                    .step(root, number, program::settle_account_definition())
                    .await;
                match state {
                    Ok(state) => {
                        let text = match &state.outcome {
                            Some(outcome) => describe_durable_step(outcome),
                            None => panic!("child step {number} has no outcome: {}", state.facts),
                        };
                        (text, state.facts)
                    }
                    Err(reason) => panic!("the step {number} of the settlement: {reason}"),
                }
            }
            Child::Graph(_) => {
                let state = app
                    .step(root, number, program::ledger_check_definition())
                    .await;
                match state {
                    Ok(state) => {
                        let text = match &state.outcome {
                            Some(outcome) => describe_graph_step(outcome),
                            None => panic!("child step {number} has no outcome: {}", state.facts),
                        };
                        (text, state.facts)
                    }
                    Err(reason) => panic!("the step {number} of the settlement: {reason}"),
                }
            }
        }
    }
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "cmp04")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Settlement, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let first_pid = scenario.workers.pid(first);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let killed_worker = live_worker_id(&app, first_pid).await;

    let started = when_range_open(async || {
        app.start(program::accounts_call(
            mode,
            Accounts {
                batch_id: BATCH_ID.to_owned(),
            },
        ))
        .await
    })
    .await;
    let root = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of settle_accounts: {other:?}"),
    };
    let mut children: BTreeMap<&'static str, Child> = BTreeMap::new();
    for name in spec() {
        let number = child_step(name);
        let found = child_run(
            &app,
            &root,
            StepAddress::Number(number),
            &format!("the run of child {name}"),
        )
        .await;
        let id = workflow_id(found, name);
        let child = if ACCOUNTS.contains(&name) {
            Child::Durable(program::settle_account_ref(id))
        } else {
            Child::Graph(program::ledger_check_ref(id))
        };
        let _previous = children.insert(name, child);
    }

    // Deterministic kill place: the step of a1 and the nodes of l1 and l2 stand at their gates, a4 waits for its
    // signal, the parent waits for all eight children, and a3's first attempt has ended with UNHANDLED_EXCEPTION so
    // its retry is recorded before the kill. A kill before that end would lose the attempt with the worker, and the
    // policy retries only UNHANDLED_EXCEPTION, not an attempt lost with a worker.
    wait_body_keys(&url, "settle", &["a1"], 1).await;
    wait_body_keys(&url, "ledger", &["l1", "l2"], 1).await;
    let a3_ref = match &children["a3"] {
        Child::Durable(run) => run.clone(),
        Child::Graph(_) => panic!("a3 is no graph child"),
    };
    let flaky_run = child_run(
        &app,
        &a3_ref,
        StepAddress::Number(1),
        "the run of the step of a3",
    )
    .await;
    let flaky_task = program::flaky_task_ref(task_id(flaky_run, "a3 step"));
    let a3_end_recorded = async || {
        let attempts = invariants::attempts(&app, &flaky_task).await;
        attempts
            .iter()
            .any(|attempt| match attempt {
                AttemptFacts::Ended(ended) => matches!(
                    &ended.end,
                    AttemptEnd::EndedByEngine { code, .. }
                        if *code == perennial::AttemptEndCode::BuiltIn(BuiltInCode::UnhandledException)
                ),
                _ => false,
            })
            .then_some(())
    };
    wait_until(
        a3_end_recorded,
        STEP_BOUND,
        "the first attempt of the step of a3 ended with UNHANDLED_EXCEPTION",
    )
    .await;
    let a4_ref = match &children["a4"] {
        Child::Durable(run) => run.clone(),
        Child::Graph(_) => panic!("a4 is no graph child"),
    };
    let waiting = async || {
        if !suspended_in_step_of_kind(&app, &a4_ref, StepKind::WaitForFirst).await {
            return None;
        }
        suspended_in_step_of_kind(&app, &root, StepKind::WaitForAll)
            .await
            .then_some(())
    };
    wait_until(
        waiting,
        STEP_BOUND,
        "a4 waiting for its signal and the parent waiting for the children",
    )
    .await;
    let _exit = scenario
        .workers
        .get(first)
        .kill_tree()
        .expect("the kill of the first worker");

    let second = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let _second_worker = live_worker_id(&app, scenario.workers.pid(second)).await;
    for (name, call) in [("a4", "cancel"), ("l1", "fail"), ("l2", "cancel")] {
        let reason = format!("settlement: {call} {name}");
        let applied = if call == "fail" {
            children[name].fail(&app, &reason).await
        } else {
            children[name].cancel(&app, &reason).await
        };
        // guarantee: W2
        assert!(
            matches!(applied, CommandOutcome::Applied { .. }),
            "{call} {name}: {applied:?}"
        );
    }
    for name in ["a5", "l3"] {
        let late = children[name].wait_text_with_bound(&app, END_BOUND).await;
        let expected = spec_of(name).text;
        // guarantee: R48p
        assert_eq!(late, expected, "{name}: late child");
    }
    ledger::open_gate(&url, &program::gate_name("settle", "a1"))
        .await
        .expect("the settle a1 gate opens");
    let end = wait_for_end(&app, &root, END_BOUND).await;
    let settlement = expected_settlement();
    match end {
        Ok(actual) => {
            // guarantee: D18p
            assert_eq!(actual, settlement, "settle_accounts end")
        }
        Err(failure) => panic!("settle_accounts end: {failure}"),
    }

    // outcome_everywhere: each child's wait, state, end event, the parent's step, and a fresh app read.
    for name in spec() {
        let child = &children[name];
        let expected = spec_of(name);
        let waited = child.wait_text_with_bound(&app, Duration::ZERO).await;
        // guarantee: W8
        assert_eq!(waited, expected.text, "{name}: wait read");
        match child.state_end(&app).await {
            WorkflowRunState::Ended(ended) => {
                // guarantee: D13p
                assert_eq!(ended.end, expected.end, "{name}: state")
            }
            other => panic!("{name}: state {other}"),
        }
        // guarantee: D57p
        assert_eq!(
            child.end_event_kind(&app).await,
            expected.end,
            "{name}: end event"
        );
        let (step_text, facts) = child
            .step_text_and_facts(&app, &root, child_step(name))
            .await;
        // guarantee: R52p
        assert_eq!(step_text, expected.text, "{name}: step outcome");
        let facts_end = match facts {
            StepFacts::Ended(ended) => ended.end,
            other => panic!("{name}: step facts {other}"),
        };
        assert_eq!(facts_end, expected.end, "{name}: step facts end");
    }
    let fresh = producer(program::definitions(mode), &url).expect("the fresh producer");
    assert_eq!(
        invariants::read_text(&fresh, &root).await,
        invariants::read_text(&app, &root).await,
        "a fresh app read another outcome of settle_accounts"
    );
    for (name, child) in &children {
        assert_eq!(
            child.read_text(&fresh).await,
            child.read_text(&app).await,
            "{name}: a fresh app read another outcome"
        );
    }
    fresh.close().await;
    invariants::check_workflow_end(
        &app,
        &root,
        RunEndKind::Completed,
        &completed_text(&settlement),
    )
    .await;

    // The typed declared error carries its data (a2), not a flattened failure.
    let a2_ref = match &children["a2"] {
        Child::Durable(run) => run.clone(),
        Child::Graph(_) => panic!("a2 is no graph child"),
    };
    match invariants::wait_now(&app, &a2_ref).await {
        Err(WaitError::Failed(AccountFrozen::AccountFrozen { name, reason })) => {
            assert_eq!(name, "a2");
            assert_eq!(reason, FROZEN_REASON);
        }
        other => panic!("a2: wait read {other:?}"),
    }

    // effects_once and bodies_bounded.
    invariants::check_effects_once(
        &url,
        &effect_set(&[("settle", &["a1"]), ("settlement", &[BATCH_ID])]),
    )
    .await;
    let starts = invariants::ledger_starts(&url, None).await;
    let mut expected: BTreeMap<BodyKey, usize> = BTreeMap::new();
    let _previous = expected.insert(body_key("settle", "a1"), 2);
    let _previous = expected.insert(body_key("flaky", "a3"), 2);
    let _previous = expected.insert(body_key("settlement", BATCH_ID), 1);
    for name in LEDGERS {
        let count = starts
            .iter()
            .filter(|start| start.body == "ledger" && start.key == name)
            .count();
        // The kill place does not wait for l3: its child deadline can end its node before the body starts.
        let fewest = usize::from(name != "l3");
        assert!(
            (fewest..=2).contains(&count),
            "ledger {name}: {count} starts"
        );
        if count > 0 {
            let _previous = expected.insert(body_key("ledger", name), count);
        }
    }
    invariants::check_body_starts(&url, &expected).await;
    invariants::check_tokens_grow(&url, "settle", &[]).await;
    invariants::check_tokens_grow(&url, "ledger", &[]).await;

    // history_matches_effects and crash_traceable.
    let a1_ref = match &children["a1"] {
        Child::Durable(run) => run.clone(),
        Child::Graph(_) => panic!("a1 is no graph child"),
    };
    let settle_run = child_run(
        &app,
        &a1_ref,
        StepAddress::Number(1),
        "the run of the step of a1",
    )
    .await;
    let settle_task = program::settle_task_ref(task_id(settle_run, "a1 step"));
    let lost = invariants::check_lost_then_retried(
        &invariants::attempts(&app, &settle_task).await,
        &killed_worker,
        "a1 step",
        true,
    );
    assert_eq!(lost, 1, "the step of a1 lost {lost} attempts");

    let flaky_attempts = invariants::attempts(&app, &flaky_task).await;
    assert_eq!(flaky_attempts.len(), 2, "{flaky_attempts:?}");
    for attempt in &flaky_attempts {
        match attempt {
            AttemptFacts::Ended(ended) => match &ended.end {
                AttemptEnd::EndedByEngine { code, .. } => {
                    assert_eq!(
                        *code,
                        perennial::AttemptEndCode::BuiltIn(BuiltInCode::UnhandledException),
                        "{ended:?}"
                    )
                }
                other => panic!("flaky attempt ended {other:?}"),
            },
            other => panic!("flaky attempt {other}"),
        }
    }
    for name in LEDGERS {
        let child = &children[name];
        let found = match child {
            Child::Graph(graph) => {
                child_run(
                    &app,
                    graph,
                    StepAddress::Node("check"),
                    &format!("the run of the node of {name}"),
                )
                .await
            }
            Child::Durable(_) => panic!("{name} is no graph child"),
        };
        let node_task = program::ledger_task_ref(task_id(found, name));
        for attempt in invariants::attempts(&app, &node_task).await {
            if let AttemptFacts::Ended(ended) = &attempt
                && let AttemptEnd::EndedByEngine {
                    code: perennial::AttemptEndCode::BuiltIn(BuiltInCode::AttemptLostWithWorker),
                    ..
                } = &ended.end
            {
                assert_eq!(ended.worker, killed_worker, "{name}: loss on wrong worker");
            }
        }
    }
    let _lost_root = invariants::check_lost_wake_ups_with(
        &app,
        &root,
        &killed_worker,
        invariants::LostWakeUpExpectation::allowing_no_loss(),
    )
    .await;
    for child in children.values() {
        child.check_lost_wake_ups(&app, &killed_worker).await;
    }

    // signals_once: no signal was sent; the holding children end without one. Lineage: each child names its step.
    for name in ["a4", "a5"] {
        match &children[name] {
            Child::Durable(run) => {
                invariants::check_signals_once(&app, run, &[]).await;
            }
            Child::Graph(_) => panic!("{name} is no durable child"),
        }
    }
    invariants::check_origin(&app, &root, &Origin::SentByCaller).await;
    for (name, child) in &children {
        let expected_origin = Origin::SentByRun {
            run_id: RunId::Workflow(root.id().clone()),
            step: Some(child_step(name)),
        };
        child.check_origin(&app, &expected_origin).await;
    }
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => cmp_04_settlement_reads_every_end_of_durable_and_graph_children_through_a_worker_kill_isolated,
        SharedAsync => cmp_04_settlement_reads_every_end_of_durable_and_graph_children_through_a_worker_kill_shared_async,
        SharedThread => cmp_04_settlement_reads_every_end_of_durable_and_graph_children_through_a_worker_kill_shared_thread,
    ]
);
