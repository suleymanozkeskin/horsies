//! Scenario CMP-06 (composition): a durable parent returns with open children. Children that it started to cancel at
//! its end stop; children that it started to keep running are released, finish, and their step end hooks read the
//! release.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use perennial::{
    AttemptEnd, AttemptFacts, Client, FeedEvent, Origin, RunEndKind, RunId, StartOutcome,
    StepError, StepFacts, StepStateCode, TaskRunId, WaitAnswer, WaitError, WorkflowRunEvent,
    WorkflowRunId, WorkflowRunState,
    sets::{
        ChildStepEndReason, DurableRunEndReason, GraphChildStepEndReason, WorkflowRunEndCancel,
    },
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use perennial_e2e::helpers::{child_run, wait_body_keys, wait_effect_keys, wait_for_end};
use perennial_e2e::invariants::{
    self, StepAddress, body_key, completed_text, effect_set, workflow_id,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::obs_ver_helpers::{feed_since, task_run_refs, watch_feed};
use perennial_e2e::programs::campaign::{
    self as program, CAMPAIGN_ID, Campaign, Done, GatedTaskRef, LaunchRef, Launched, WAVE_LABELS,
    WaveDurableRef, WaveGraphRef, gate_name, hook_key,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const KEPT: [&str; 2] = ["send", "report"];
const CANCELLED: [&str; 2] = ["audit", "audit_report"];

fn step_of(label: &str) -> u32 {
    match label {
        "send" => 1,
        "report" => 2,
        "audit" => 3,
        "audit_report" => 4,
        other => panic!("the scenario has no wave label {other}"),
    }
}

enum Child {
    Durable(WaveDurableRef),
    Graph(WaveGraphRef),
}

impl Child {
    fn id(&self) -> &WorkflowRunId {
        match self {
            Child::Durable(run) => run.id(),
            Child::Graph(run) => run.id(),
        }
    }

    async fn wait_still_open(&self, app: &Client) -> bool {
        match self {
            Child::Durable(run) => matches!(
                app.wait(run, Duration::ZERO).await,
                Ok(WaitAnswer::StillOpen(_))
            ),
            Child::Graph(run) => matches!(
                app.wait(run, Duration::ZERO).await,
                Ok(WaitAnswer::StillOpen(_))
            ),
        }
    }

    async fn wait_ended(&self, app: &Client, what: &str) {
        let read = async || (!self.wait_still_open(app).await).then_some(());
        wait_until(read, STEP_BOUND, what).await;
    }

    async fn state_is_open(&self, app: &Client) -> bool {
        match self {
            Child::Durable(run) => match app.state(run).await {
                Ok(state) => matches!(state.state, WorkflowRunState::Open(_)),
                Err(reason) => panic!("state of {}: {reason}", self.id()),
            },
            Child::Graph(run) => match app.state(run).await {
                Ok(state) => matches!(state.state, WorkflowRunState::Open(_)),
                Err(reason) => panic!("state of {}: {reason}", self.id()),
            },
        }
    }

    async fn check_origin(&self, app: &Client, expected: &Origin) {
        match self {
            Child::Durable(run) => invariants::check_origin(app, run, expected).await,
            Child::Graph(run) => invariants::check_origin(app, run, expected).await,
        }
    }
}

fn child_from_id(label: &str, id: WorkflowRunId) -> Child {
    match label {
        "send" => Child::Durable(program::send_ref(id)),
        "report" => Child::Graph(program::report_ref(id)),
        "audit" => Child::Durable(program::audit_ref(id)),
        "audit_report" => Child::Graph(program::audit_report_ref(id)),
        other => panic!("the scenario has no wave label {other}"),
    }
}

fn done_for(label: &str) -> Done {
    Done {
        stage: "wave".to_owned(),
        label: label.to_owned(),
    }
}

/// The parent starts `side` after its four children and does not wait for it.
const SIDE_STEP: u32 = 5;

/// The step `number` of `run` was open at the return: it ends cancelled and its one attempt saw the stop.
async fn check_stopped_step(
    app: &Client,
    run: &LaunchRef,
    number: u32,
    make_ref: fn(TaskRunId) -> GatedTaskRef,
) {
    let refs = task_run_refs(app, run, &[number], make_ref).await;
    let steps = invariants::steps(app, run).await;
    let step = steps
        .iter()
        .find(|step| step.number() == number)
        .unwrap_or_else(|| panic!("{} has no step {number}: {steps:?}", run.id()));
    // guarantee: D16p
    assert!(
        matches!(step, StepFacts::Ended(ended) if ended.end == RunEndKind::Cancelled),
        "step stopped by the returned parent: {step:?}"
    );
    let attempts = invariants::attempts(app, &refs[0]).await;
    // guarantee: D16p
    assert!(
        matches!(
            attempts.as_slice(),
            [AttemptFacts::Ended(ended)] if matches!(ended.end, AttemptEnd::Cancelled { .. })
        ),
        "step stopped by the returned parent: {attempts:?}"
    );
}

async fn member_lost(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "cmp06_race")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Campaign, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let first_pid = scenario.workers.pid(first);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _worker = live_worker_id(&app, first_pid).await;
    let label = "race1";
    let call = program::race_call(
        mode,
        Campaign {
            campaign_id: label.to_owned(),
        },
    );
    let root = match when_range_open(async || app.start(call.clone()).await).await {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of race_return: {other:?}"),
    };
    wait_body_keys(&url, "race_a", &[label], 1).await;
    wait_body_keys(&url, "race_b", &[label], 1).await;
    ledger::open_gate(&url, &gate_name("race_a", label))
        .await
        .expect("the gate of race_a opens");
    let expected = Launched {
        campaign_id: label.to_owned(),
    };
    match wait_for_end(&app, &root, STEP_BOUND).await {
        Ok(actual) => assert_eq!(actual, expected),
        Err(failure) => panic!("race_return end: {failure}"),
    }
    ledger::open_gate(&url, &gate_name("race_b", label))
        .await
        .expect("the gate of race_b opens");
    check_stopped_step(&app, &root, 2, program::race_b_ref).await;
    let effects = ledger::effects(&url).await.expect("the effects");
    // guarantee: D16p
    assert!(
        effects.iter().all(|effect| effect.effect != "race_b"),
        "step stopped by the returned parent: {effects:?}"
    );
    invariants::check_effects_once(&url, &effect_set(&[("race_a", &[label])])).await;
    let mut starts = BTreeMap::new();
    let _previous = starts.insert(body_key("race_a", label), 1);
    let _previous = starts.insert(body_key("race_b", label), 1);
    invariants::check_body_starts(&url, &starts).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    member_lost,
    [
        Isolated => cmp_06_a_member_that_lost_wait_first_is_stopped_when_the_parent_returns_isolated,
        SharedAsync => cmp_06_a_member_that_lost_wait_first_is_stopped_when_the_parent_returns_shared_async,
    ]
);

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "cmp06")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Campaign, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let first_pid = scenario.workers.pid(first);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _worker = live_worker_id(&app, first_pid).await;
    let feed_start = watch_feed(&app, "cmp06").await;

    let started = when_range_open(async || {
        app.start(program::launch_call(
            mode,
            Campaign {
                campaign_id: CAMPAIGN_ID.to_owned(),
            },
        ))
        .await
    })
    .await;
    let root = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of launch_campaign: {other:?}"),
    };
    let mut children: BTreeMap<&'static str, Child> = BTreeMap::new();
    for label in WAVE_LABELS {
        let found = child_run(
            &app,
            &root,
            StepAddress::Number(step_of(label)),
            &format!("the run of child {label}"),
        )
        .await;
        let id = workflow_id(found, label);
        let _previous = children.insert(label, child_from_id(label, id));
    }

    // All four children stand at their gate, side at its gate and announce at its own, before the parent returns.
    wait_body_keys(&url, "wave", &WAVE_LABELS, 1).await;
    wait_body_keys(&url, "side", &[CAMPAIGN_ID], 1).await;
    wait_body_keys(&url, "announce", &[CAMPAIGN_ID], 1).await;
    for label in KEPT {
        // guarantee: D16p
        assert!(
            children[label].wait_still_open(&app).await,
            "{label}: a kept child ended before the parent returned"
        );
    }
    ledger::open_gate(&url, &gate_name("announce", CAMPAIGN_ID))
        .await
        .expect("the announce gate opens");
    let end = wait_for_end(&app, &root, STEP_BOUND).await;
    let expected_launch = Launched {
        campaign_id: CAMPAIGN_ID.to_owned(),
    };
    match end {
        Ok(actual) => {
            // guarantee: D18p
            assert_eq!(actual, expected_launch)
        }
        Err(failure) => panic!("launch_campaign end: {failure}"),
    }
    invariants::check_workflow_end(
        &app,
        &root,
        RunEndKind::Completed,
        &completed_text(&expected_launch),
    )
    .await;

    check_stopped_step(&app, &root, SIDE_STEP, program::side_ref).await;
    ledger::open_gate(&url, &gate_name("side", CAMPAIGN_ID))
        .await
        .expect("the side gate opens");

    // The cancel children end CANCELLED_BY_PARENT; the keep children are open, and the parent's steps read KEPT_RUNNING
    // with the child id; the parent's history records the release twice.
    for label in CANCELLED {
        let child = &children[label];
        child
            .wait_ended(&app, &format!("{label} cancelled by its parent"))
            .await;
        match child {
            Child::Durable(run) => {
                let waited = app.wait(run, Duration::ZERO).await;
                match waited {
                    Err(WaitError::NotCompleted(not_completed)) => match not_completed.reason {
                        DurableRunEndReason::Cancelled(cancelled) => {
                            // guarantee: R32p
                            assert_eq!(
                                cancelled.code,
                                WorkflowRunEndCancel::CancelledByParent,
                                "{label}: cancel code"
                            )
                        }
                        other => panic!("{label}: reason {other:?}"),
                    },
                    other => panic!("{label}: expected a cancellation, got {other:?}"),
                }
                let _waited = invariants::check_end_reads(
                    &app,
                    run,
                    RunEndKind::Cancelled,
                    |waited| {
                        matches!(
                            waited,
                            Err(WaitError::NotCompleted(not_completed))
                                if matches!(
                                    not_completed.reason,
                                    DurableRunEndReason::Cancelled(_)
                                )
                        )
                    },
                    label,
                )
                .await;
                let state = match app
                    .step(&root, step_of(label), program::audit_definition(mode))
                    .await
                {
                    Ok(state) => state,
                    Err(reason) => panic!("{label}: step read: {reason}"),
                };
                // guarantee: R18p
                assert!(
                    matches!(state.facts, StepFacts::Ended(ref ended) if ended.end == RunEndKind::Cancelled),
                    "{label}: step facts {:?}",
                    state.facts
                );
            }
            Child::Graph(run) => {
                let waited = app.wait(run, Duration::ZERO).await;
                match waited {
                    Err(WaitError::NotCompleted(not_completed)) => match not_completed.reason {
                        perennial::sets::GraphRunEndReason::Cancelled(cancelled) => {
                            // guarantee: R28p
                            assert_eq!(
                                cancelled.code,
                                WorkflowRunEndCancel::CancelledByParent,
                                "{label}: cancel code"
                            )
                        }
                        other => panic!("{label}: reason {other:?}"),
                    },
                    other => panic!("{label}: expected a cancellation, got {other:?}"),
                }
                let _waited = invariants::check_end_reads(
                    &app,
                    run,
                    RunEndKind::Cancelled,
                    |waited| {
                        matches!(
                            waited,
                            Err(WaitError::NotCompleted(not_completed))
                                if matches!(
                                    not_completed.reason,
                                    perennial::sets::GraphRunEndReason::Cancelled(_)
                                )
                        )
                    },
                    label,
                )
                .await;
                let state = match app
                    .step(
                        &root,
                        step_of(label),
                        program::audit_report_definition(mode),
                    )
                    .await
                {
                    Ok(state) => state,
                    Err(reason) => panic!("{label}: step read: {reason}"),
                };
                // guarantee: X05p
                assert!(
                    matches!(state.facts, StepFacts::Ended(ref ended) if ended.end == RunEndKind::Cancelled),
                    "{label}: step facts {:?}",
                    state.facts
                );
            }
        }
    }
    let mut released: Vec<(u32, String)> = Vec::new();
    let mut releasing: BTreeSet<String> = BTreeSet::new();
    for event in feed_since(&app, "cmp06", &feed_start).await {
        if let FeedEvent::WorkflowRun(WorkflowRunEvent::ChildStepKeptRunning {
            run_id: run,
            step,
            child,
        }) = event
        {
            released.push((step, child.to_string()));
            let _new = releasing.insert(run.to_string());
        }
    }
    released.sort();
    let mut kept: Vec<(u32, String)> = KEPT
        .iter()
        .map(|label| (step_of(label), children[label].id().to_string()))
        .collect();
    kept.sort();
    // The parent left its two keep children running, and no other run has such a step.
    // guarantee: E11p
    assert_eq!(released, kept, "feed kept child steps");
    // guarantee: E11p
    assert_eq!(
        releasing,
        BTreeSet::from([root.id().to_string()]),
        "feed kept child steps"
    );
    for label in KEPT {
        let child = &children[label];
        assert!(
            child.state_is_open(&app).await,
            "{label}: a kept child is not open"
        );
        assert!(
            child.wait_still_open(&app).await,
            "{label}: a kept child is not still open"
        );
        match child {
            Child::Durable(run) => {
                let state = match app
                    .step(&root, step_of(label), program::send_definition(mode))
                    .await
                {
                    Ok(state) => state,
                    Err(reason) => panic!("{label}: kept step read: {reason}"),
                };
                match &state.facts {
                    StepFacts::KeptRunning(released) => {
                        assert_eq!(&released.child, run.id(), "{label}: released facts")
                    }
                    other => panic!("{label}: step facts {other:?}, expected KeptRunning"),
                }
                assert_eq!(
                    state.facts.state(),
                    StepStateCode::KeptRunning,
                    "{label}: step state"
                );
                match state.outcome {
                    Some(Err(StepError::NotCompleted(not_completed))) => {
                        match not_completed.reason {
                            ChildStepEndReason::ChildStepKeptRunning(released) => {
                                assert_eq!(&released.child, run.id(), "{label}: released outcome")
                            }
                            other => panic!("{label}: outcome reason {other:?}"),
                        }
                    }
                    other => panic!("{label}: outcome {other:?}"),
                }
            }
            Child::Graph(run) => {
                let state = match app
                    .step(&root, step_of(label), program::report_definition(mode))
                    .await
                {
                    Ok(state) => state,
                    Err(reason) => panic!("{label}: kept step read: {reason}"),
                };
                match &state.facts {
                    StepFacts::KeptRunning(released) => {
                        assert_eq!(&released.child, run.id(), "{label}: released facts")
                    }
                    other => panic!("{label}: step facts {other:?}, expected KeptRunning"),
                }
                assert_eq!(
                    state.facts.state(),
                    StepStateCode::KeptRunning,
                    "{label}: step state"
                );
                match state.outcome {
                    Some(Err(StepError::NotCompleted(not_completed))) => {
                        match not_completed.reason {
                            GraphChildStepEndReason::ChildStepKeptRunning(released) => {
                                assert_eq!(&released.child, run.id(), "{label}: released outcome")
                            }
                            other => panic!("{label}: outcome reason {other:?}"),
                        }
                    }
                    other => panic!("{label}: outcome {other:?}"),
                }
            }
        }
    }
    let release_events: Vec<(u32, WorkflowRunId)> = invariants::history(&app, &root)
        .await
        .into_iter()
        .filter_map(|row| match row.event {
            WorkflowRunEvent::ChildStepKeptRunning { step, child, .. } => Some((step, child)),
            _ => None,
        })
        .collect();
    assert_eq!(release_events.len(), 2, "{release_events:?}");
    for label in KEPT {
        let step = step_of(label);
        let child = &children[label];
        assert!(
            release_events
                .iter()
                .any(|(event_step, event_child)| *event_step == step && event_child == child.id()),
            "{label}: no release event for step {step}; events {release_events:?}"
        );
    }

    // Kept children finish when their gate opens; the step end hooks of the two kept steps ran once each,
    // with the release as their input.
    let hook_keys: Vec<String> = KEPT
        .iter()
        .map(|label| hook_key(step_of(label), &children[label].id().to_string()))
        .collect();
    let hook_refs: Vec<&str> = hook_keys.iter().map(String::as_str).collect();
    wait_effect_keys(&url, "hook_record", &hook_refs).await;
    for label in KEPT {
        ledger::open_gate(&url, &gate_name("wave", label))
            .await
            .expect("a wave gate opens");
    }
    for label in KEPT {
        let child = &children[label];
        let expected = done_for(label);
        match child {
            Child::Durable(run) => {
                match wait_for_end(&app, run, STEP_BOUND).await {
                    Ok(actual) => assert_eq!(actual, expected, "{label}: end"),
                    Err(failure) => panic!("{label}: end {failure}"),
                }
                invariants::check_workflow_end(
                    &app,
                    run,
                    RunEndKind::Completed,
                    &completed_text(&expected),
                )
                .await;
            }
            Child::Graph(run) => {
                match wait_for_end(&app, run, STEP_BOUND).await {
                    Ok(actual) => assert_eq!(actual, expected, "{label}: end"),
                    Err(failure) => panic!("{label}: end {failure}"),
                }
                invariants::check_workflow_end(
                    &app,
                    run,
                    RunEndKind::Completed,
                    &completed_text(&expected),
                )
                .await;
            }
        }
    }
    let fresh = producer(program::definitions(mode), &url).expect("the fresh app");
    assert_eq!(
        invariants::read_text(&fresh, &root).await,
        completed_text(&expected_launch),
        "a fresh app read the root"
    );
    for label in KEPT {
        let expected_text = completed_text(&done_for(label));
        let read = match &children[label] {
            Child::Durable(run) => invariants::read_text(&fresh, run).await,
            Child::Graph(run) => invariants::read_text(&fresh, run).await,
        };
        assert_eq!(
            read, expected_text,
            "{label}: a fresh app read another outcome"
        );
    }
    fresh.close().await;

    // effects_once and bodies_bounded: announce once, the two kept waves, one hook record per kept step; the
    // cancelled children applied nothing past their gate.
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("announce", &[CAMPAIGN_ID]),
            ("wave", &KEPT),
            ("hook_record", &hook_refs),
        ]),
    )
    .await;
    let mut starts = BTreeMap::new();
    for label in WAVE_LABELS {
        let _previous = starts.insert(body_key("wave", label), 1);
    }
    let _previous = starts.insert(body_key("announce", CAMPAIGN_ID), 1);
    let _previous = starts.insert(body_key("side", CAMPAIGN_ID), 1);
    for key in &hook_keys {
        let _previous = starts.insert(body_key("hook_record", key), 1);
    }
    invariants::check_body_starts(&url, &starts).await;

    // lineage and no_stuck_run.
    invariants::check_origin(&app, &root, &Origin::SentByCaller).await;
    for label in WAVE_LABELS {
        let child = &children[label];
        let expected = Origin::SentByRun {
            run_id: RunId::Workflow(root.id().clone()),
            step: Some(step_of(label)),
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
        Isolated => cmp_06_a_returning_parent_cancels_its_cancel_children_and_releases_its_keep_children_isolated,
        SharedAsync => cmp_06_a_returning_parent_cancels_its_cancel_children_and_releases_its_keep_children_shared_async,
    ]
);
