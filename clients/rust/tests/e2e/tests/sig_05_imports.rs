//! Scenario SIG-05: graceful shutdown of import jobs with end requests to durable parents with every kind of open
//! child.

use std::collections::BTreeMap;
use std::time::Duration;

use perennial::{
    Client, Origin, RequestEndOutcome, RunEndKind, RunId, SignalOutcome, StateChangeCause,
    StepFacts, WaitError, WorkflowRunEvent,
    sets::{DurableRunEndReason, WorkflowRunEndCancel},
};
use perennial_e2e::harness::{Scenario, producer, wait_for_workers};
use perennial_e2e::helpers::{child_run, wait_body_keys, wait_for_end};
use perennial_e2e::invariants::{
    self, StepAddress, body_key, completed_text, effect_set, workflow_id,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::mix;
use perennial_e2e::programs::imports::{
    self as program, CHILD_STEP_CANCEL, CHILD_STEP_KEEP, CHILD_STEP_WAITED, ChildDurableRef,
    ChildForm, ChildGraphRef, ChildSignalOut, Done, ImportIn, ImportRef, Label, NUDGE, Nudge,
    ROLES, child_label, gate_name,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const WINDOW: Duration = Duration::from_secs(3);

const JOBS: [(&str, ChildForm, bool); 3] = [
    ("JD", ChildForm::Durable, false),
    ("JG", ChildForm::Graph, false),
    ("JA", ChildForm::Durable, true),
];

fn job_input(job: &str, form: ChildForm, accepting: bool) -> ImportIn {
    ImportIn {
        label: job.to_owned(),
        child_form: form,
        accepting,
    }
}

fn step_of_role(role: &str) -> u32 {
    match role {
        "cancel" => CHILD_STEP_CANCEL,
        "keep" => CHILD_STEP_KEEP,
        "waited" => CHILD_STEP_WAITED,
        other => panic!("the scenario has no role {other}"),
    }
}

fn form_of(job: &str) -> ChildForm {
    JOBS.iter()
        .find(|(name, _, _)| *name == job)
        .map(|(_, form, _)| *form)
        .unwrap_or_else(|| panic!("the scenario has no job {job}"))
}

enum Child {
    Durable(ChildDurableRef),
    Graph(ChildGraphRef),
}

impl Child {
    fn id(&self) -> &perennial::WorkflowRunId {
        match self {
            Child::Durable(run) => run.id(),
            Child::Graph(run) => run.id(),
        }
    }

    async fn wait_ended(&self, app: &Client, bound: Duration) {
        match self {
            Child::Durable(run) => {
                let _ = wait_for_end(app, run, bound).await;
            }
            Child::Graph(run) => {
                let _ = wait_for_end(app, run, bound).await;
            }
        }
    }

    async fn read_text(&self, app: &Client) -> String {
        match self {
            Child::Durable(run) => invariants::read_text(app, run).await,
            Child::Graph(run) => invariants::read_text(app, run).await,
        }
    }

    async fn check_cancelled_by_parent(&self, app: &Client, job: &str, role: &str) {
        let subject = format!("{job}:{role}");
        match self {
            Child::Durable(run) => {
                let _ = invariants::check_end_reads(
                    app,
                    run,
                    RunEndKind::Cancelled,
                    |waited| {
                        matches!(
                            waited,
                            Err(WaitError::NotCompleted(not_completed))
                                if matches!(
                                    &not_completed.reason,
                                    DurableRunEndReason::Cancelled(cancelled)
                                        if cancelled.code
                                            == WorkflowRunEndCancel::CancelledByParent
                                )
                        )
                    },
                    &subject,
                )
                .await;
            }
            Child::Graph(run) => {
                let _ = invariants::check_end_reads(
                    app,
                    run,
                    RunEndKind::Cancelled,
                    |waited| {
                        matches!(
                            waited,
                            Err(WaitError::NotCompleted(not_completed))
                                if matches!(
                                    &not_completed.reason,
                                    perennial::sets::GraphRunEndReason::Cancelled(cancelled)
                                        if cancelled.code
                                            == WorkflowRunEndCancel::CancelledByParent
                                )
                        )
                    },
                    &subject,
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
}

fn child_ref(job: &str, id: perennial::WorkflowRunId) -> Child {
    match form_of(job) {
        ChildForm::Durable => Child::Durable(program::child_durable_ref(id)),
        ChildForm::Graph => Child::Graph(program::child_graph_ref(id)),
    }
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "sig05")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Imports, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _id = perennial_e2e::harness::live_worker_id(&app, pid).await;
    wait_for_workers(&app, 1).await;

    let mut roots: BTreeMap<&'static str, ImportRef> = BTreeMap::new();
    for (job, form, accepting) in JOBS {
        let root = mix::start_run(&app, || {
            program::import_call(mode, job_input(job, form, accepting))
        })
        .await;
        let _previous = roots.insert(job, root);
    }
    for (job, _, _) in JOBS {
        let labels: Vec<String> = ROLES.iter().map(|role| child_label(job, role)).collect();
        let label_refs: Vec<&str> = labels.iter().map(String::as_str).collect();
        wait_body_keys(&url, "child", &label_refs, 1).await;
    }
    let mut kids: BTreeMap<&'static str, BTreeMap<&'static str, Child>> = BTreeMap::new();
    for (job, _, _) in JOBS {
        let mut by_role = BTreeMap::new();
        for role in ROLES {
            let number = step_of_role(role);
            let found = child_run(
                &app,
                &roots[job],
                StepAddress::Number(number),
                &format!("{job} child {role}"),
            )
            .await;
            let id = workflow_id(found, role);
            let _previous = by_role.insert(role, child_ref(job, id));
        }
        let _previous = kids.insert(job, by_role);
    }

    // The end request: recorded once per run; a second request keeps the first window.
    let mut windows: BTreeMap<&str, chrono::DateTime<chrono::Utc>> = BTreeMap::new();
    for (job, _, _) in JOBS {
        let requested = app
            .request_end(&roots[job], WINDOW, &format!("{job}: shut down"))
            .await;
        match requested {
            RequestEndOutcome::EndRequestRecorded { window_ends_at } => {
                let _previous = windows.insert(job, window_ends_at);
            }
            other => panic!("{job}: request_end: {other:?}"),
        }
    }
    let again = app
        .request_end(
            &roots["JD"],
            Duration::from_secs(300),
            "JD: a later request",
        )
        .await;
    match again {
        RequestEndOutcome::EarlierEndRequestKept { window_ends_at } => {
            assert_eq!(window_ends_at, windows["JD"])
        }
        other => panic!("JD second request_end: {other:?}"),
    }

    for (job, _, _) in JOBS {
        let _root_end = wait_for_end(&app, &roots[job], STEP_BOUND).await;
        for role in ["cancel", "waited"] {
            kids[job][role].wait_ended(&app, STEP_BOUND).await;
        }
    }
    for (job, _, _) in JOBS {
        for role in ROLES {
            ledger::open_gate(&url, &gate_name("child", &child_label(job, role)))
                .await
                .expect("a child gate opens");
        }
    }
    for (job, _, _) in JOBS {
        kids[job]["keep"].wait_ended(&app, STEP_BOUND).await;
    }

    for (job, _, _) in JOBS {
        let cancel_code = if job == "JA" {
            WorkflowRunEndCancel::EndRequestAcceptedByCode
        } else {
            WorkflowRunEndCancel::EndWindowPassed
        };
        let root = &roots[job];
        let _ = invariants::check_end_reads(
            &app,
            root,
            RunEndKind::Cancelled,
            |waited| {
                matches!(
                    waited,
                    Err(WaitError::NotCompleted(not_completed))
                        if matches!(
                            &not_completed.reason,
                            DurableRunEndReason::Cancelled(cancelled)
                                if cancelled.code == cancel_code
                        )
                )
            },
            job,
        )
        .await;
        // Both times are of the database clock. The children of JD and JG stood at their gates and their code never looked
        // at the request, so only the window could end them; the code of JA ended it inside its window.
        let events = invariants::history(&app, root).await;
        let ending_cause = if job == "JA" {
            StateChangeCause::EndingByCodeAfterEndRequest
        } else {
            StateChangeCause::EndingByEndWindow
        };
        let ending_at = events
            .iter()
            .find_map(|row| match &row.event {
                WorkflowRunEvent::StateChanged { cause, .. } if *cause == ending_cause => {
                    Some(row.at)
                }
                _ => None,
            })
            .unwrap_or_else(|| panic!("{job}: no ending with the cause {ending_cause:?}"));
        let window_ends_at = windows[job];
        let times = format!("the ending began at {ending_at}, its window ends at {window_ends_at}");
        if job == "JA" {
            assert!(
                ending_at < window_ends_at,
                "{job}: after its window: {times}"
            );
        } else {
            // guarantee: P8-7
            assert!(
                ending_at >= window_ends_at,
                "{job}: before its window: {times}"
            );
        }
        if job == "JA" {
            let requests = events
                .iter()
                .filter(|row| matches!(row.event, WorkflowRunEvent::EndRequested { .. }))
                .count();
            // guarantee: D36p
            assert_eq!(requests, 1, "{job}: end requests recorded");
            let causes = invariants::state_causes(&app, root).await;
            // guarantee: R32p
            assert_eq!(
                causes
                    .iter()
                    .filter(|cause| **cause == StateChangeCause::EndingByCodeAfterEndRequest)
                    .count(),
                1,
                "{job}: state causes {causes:?}"
            );
        }
        for role in ["cancel", "waited"] {
            kids[job][role]
                .check_cancelled_by_parent(&app, job, role)
                .await;
        }
        let keep = &kids[job]["keep"];
        let expected_done = Done {
            stage: "child".to_owned(),
            label: child_label(job, "keep"),
        };
        // guarantee: D18p
        assert_eq!(
            keep.read_text(&app).await,
            completed_text(&expected_done),
            "{job}: keep child outcome"
        );
        let definition = match form_of(job) {
            ChildForm::Durable => {
                let state = app
                    .step(root, CHILD_STEP_KEEP, program::child_durable_definition())
                    .await
                    .expect("the keep step");
                state.facts
            }
            ChildForm::Graph => {
                let state = app
                    .step(root, CHILD_STEP_KEEP, program::child_graph_definition())
                    .await
                    .expect("the keep step");
                state.facts
            }
        };
        match definition {
            StepFacts::KeptRunning(released) => {
                // guarantee: D16p
                assert_eq!(&released.child, keep.id(), "{job}: kept child")
            }
            other => panic!("{job}: keep step facts {other}"),
        }
        for role in ROLES {
            let expected = Origin::SentByRun {
                run_id: RunId::Workflow(root.id().clone()),
                step: Some(step_of_role(role)),
            };
            kids[job][role].check_origin(&app, &expected).await;
        }
        invariants::check_origin(&app, root, &Origin::SentByCaller).await;
    }

    // The accepting job ran its flush step once, before it ended; the others ran none.
    let keep_keys: Vec<String> = JOBS
        .iter()
        .map(|(job, _, _)| child_label(job, "keep"))
        .collect();
    let keep_refs: Vec<&str> = keep_keys.iter().map(String::as_str).collect();
    invariants::check_effects_once(
        &url,
        &effect_set(&[("child", &keep_refs), ("flush", &["JA"])]),
    )
    .await;
    let mut starts: BTreeMap<invariants::BodyKey, usize> = BTreeMap::new();
    for (job, _, _) in JOBS {
        for role in ROLES {
            let _previous = starts.insert(body_key("child", &child_label(job, role)), 1);
        }
    }
    let _previous = starts.insert(body_key("flush", "JA"), 1);
    invariants::check_body_starts(&url, &starts).await;

    let fresh = producer(program::definitions(mode), &url).expect("the fresh app");
    for (job, _, _) in JOBS {
        let keep = &kids[job]["keep"];
        // guarantee: X07p
        assert_eq!(
            keep.read_text(&fresh).await,
            keep.read_text(&app).await,
            "{job}: keep child fresh read"
        );
    }
    fresh.close().await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    scenario,
    [
        SharedAsync => sig_05_end_requests_reach_durable_parents_with_every_kind_of_open_child_shared_async,
        Isolated => sig_05_end_requests_reach_durable_parents_with_every_kind_of_open_child_isolated,
    ]
);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sig_05_history_of_a_run_that_received_an_end_request_is_readable() {
    let mode = Mode::SharedAsync;
    let mut scenario = Scenario::start(WORKER, "sig05his")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Imports, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _id = perennial_e2e::harness::live_worker_id(&app, pid).await;
    wait_for_workers(&app, 1).await;
    let root = mix::start_run(&app, || {
        program::import_call(mode, job_input("JD", ChildForm::Durable, false))
    })
    .await;
    let labels: Vec<String> = ROLES.iter().map(|role| child_label("JD", role)).collect();
    let label_refs: Vec<&str> = labels.iter().map(String::as_str).collect();
    wait_body_keys(&url, "child", &label_refs, 1).await;
    let requested = app.request_end(&root, WINDOW, "JD: shut down").await;
    assert!(
        matches!(requested, RequestEndOutcome::EndRequestRecorded { .. }),
        "{requested:?}"
    );
    let _end = wait_for_end(&app, &root, STEP_BOUND).await;
    for role in ROLES {
        ledger::open_gate(&url, &gate_name("child", &child_label("JD", role)))
            .await
            .expect("a child gate opens");
    }
    let events = invariants::history(&app, &root).await;
    let requests = events
        .iter()
        .filter(|row| matches!(row.event, WorkflowRunEvent::EndRequested { .. }))
        .count();
    assert_eq!(requests, 1);
    let causes = invariants::state_causes(&app, &root).await;
    assert_eq!(
        causes
            .iter()
            .filter(|cause| **cause == StateChangeCause::EndingByEndWindow)
            .count(),
        1,
        "state causes {causes:?}"
    );
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

async fn signal_scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "sig05sig")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Imports, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _id = perennial_e2e::harness::live_worker_id(&app, pid).await;
    wait_for_workers(&app, 1).await;
    let root = mix::start_run(&app, || {
        program::signal_parent_call(
            mode,
            Label {
                label: "SP".to_owned(),
            },
        )
    })
    .await;
    let child_id = child_run(
        &app,
        &root,
        StepAddress::Number(1),
        "the child run of the signal parent",
    )
    .await;
    let child = program::signal_child_ref(workflow_id(child_id, "SP child"));
    let sent = app
        .signal(
            &root,
            NUDGE.with(Nudge {
                note: "for-parent".to_owned(),
            }),
        )
        .await;
    assert!(
        matches!(sent, SignalOutcome::Signaled(_)),
        "signal to the parent: {sent:?}"
    );
    let _ = wait_for_end(&app, &root, STEP_BOUND).await;
    let _ = wait_for_end(&app, &child, STEP_BOUND).await;
    let expected = completed_text(&ChildSignalOut {
        note: "forwarded:for-parent".to_owned(),
    });
    // guarantee: R16p
    assert_eq!(invariants::read_text(&app, &root).await, expected);
    // guarantee: R16b
    assert_eq!(invariants::read_text(&app, &child).await, expected);
    let parent_events = invariants::history(&app, &root).await;
    let child_events = invariants::history(&app, &child).await;
    let parent_accepted = parent_events
        .iter()
        .filter(|row| matches!(row.event, WorkflowRunEvent::SignalAccepted { .. }))
        .count();
    let child_accepted = child_events
        .iter()
        .filter(|row| matches!(row.event, WorkflowRunEvent::SignalAccepted { .. }))
        .count();
    let child_consumed = child_events
        .iter()
        .filter(|row| matches!(row.event, WorkflowRunEvent::SignalConsumed { .. }))
        .count();
    // guarantee: R16p
    assert_eq!(parent_accepted, 1, "parent SignalAccepted events");
    // guarantee: R16p
    assert_eq!(child_accepted, 1, "child SignalAccepted events");
    // guarantee: R16p
    assert_eq!(child_consumed, 1, "child SignalConsumed events");
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    signal_scenario,
    [
        SharedAsync => sig_05_a_parent_signals_its_own_child_shared_async,
        Isolated => sig_05_a_parent_signals_its_own_child_isolated,
    ]
);
