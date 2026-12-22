//! Scenario HOK-01: end hooks on every trigger with typed inputs, a failing hook, a full limit and a killed hook
//! worker.

use std::collections::BTreeMap;

use horsies::{
    BuiltInCode, Client, CommandOutcome, EndHookNotStartedCause, EndHooksAnswer, Origin, Reason,
    ReasonCode, RunEndKind, RunId, RunningSteps, SignalOutcome, StepKind, TaskRunEndReason,
    WaitAnswer, WaitError, WorkflowRef, WorkflowRunEvent,
};
use horsies_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use horsies_e2e::invariants::{self, BodyKey, body_key, completed_text, effect_set};
use horsies_e2e::ledger;
use horsies_e2e::liveness::{RECOVERY_BOUND, STEP_BOUND};
use horsies_e2e::mix_helpers::wait_open_step;
use horsies_e2e::mod_helpers::{end_code, ended_attempt};
use horsies_e2e::programs::notifications::{
    self as program, Audited, Dispatched, HOOK_GATE, HookDone, OrderIn, RELEASE, Receipt, Release,
    ShipIn, hook_key,
};
use horsies_e2e::scenario_per_mode;
use horsies_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const EXPECTED_HOOK_RUNS: usize = 9;

async fn hook_runs<W: WorkflowRef>(
    app: &Client,
    subject: &W,
    count: usize,
    what: &str,
) -> Vec<RunId> {
    wait_until(
        async || match app.end_hooks(subject).await {
            Ok(EndHooksAnswer::Found(runs)) if runs.len() == count => Some(runs),
            Ok(EndHooksAnswer::SubjectNotEnded) | Ok(EndHooksAnswer::Found(_)) | Err(_) => None,
        },
        STEP_BOUND,
        what,
    )
    .await
}

async fn step_hook_runs<W: WorkflowRef>(
    app: &Client,
    subject: &W,
    step: impl Into<W::Step> + Clone,
    count: usize,
    what: &str,
) -> Vec<RunId> {
    wait_until(
        async || match app.step_end_hooks(subject, step.clone()).await {
            Ok(EndHooksAnswer::Found(runs)) if runs.len() == count => Some(runs),
            Ok(EndHooksAnswer::SubjectNotEnded) | Ok(EndHooksAnswer::Found(_)) | Err(_) => None,
        },
        STEP_BOUND,
        what,
    )
    .await
}

fn task_hook_id(run: &RunId, subject: &str) -> horsies::TaskRunId {
    invariants::task_id(run.clone(), subject)
}

fn workflow_hook_id(run: &RunId, subject: &str) -> horsies::WorkflowRunId {
    invariants::workflow_id(run.clone(), subject)
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "hok01")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Notifications, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let first_pid = scenario.workers.pid(first);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let killed_worker = live_worker_id(&app, first_pid).await;

    // Two graph runs: one completes, one fails (its label node ends with a declared error).
    let started_g1 = when_range_open(async || {
        app.start(program::shipment_call(
            mode,
            ShipIn {
                order_id: "g1".to_owned(),
                label_fails: false,
            },
        ))
        .await
    })
    .await;
    let g1 = match started_g1 {
        horsies::StartOutcome::Started(started) => started.run,
        other => panic!("g1 start: {other:?}"),
    };
    let started_g2 = app
        .start(program::shipment_call(
            mode,
            ShipIn {
                order_id: "g2".to_owned(),
                label_fails: true,
            },
        ))
        .await;
    let g2 = match started_g2 {
        horsies::StartOutcome::Started(started) => started.run,
        other => panic!("g2 start: {other:?}"),
    };
    let end_g1 = app.wait(&g1, STEP_BOUND).await;
    match &end_g1 {
        Ok(WaitAnswer::Completed(value)) => {
            // guarantee: R18p
            assert_eq!(
                value,
                &Dispatched {
                    order_id: "g1".to_owned()
                }
            )
        }
        other => panic!("g1 end: {other:?}"),
    }
    let end_g2 = app.wait(&g2, STEP_BOUND).await;
    match &end_g2 {
        Err(WaitError::NotCompleted(failure)) => {
            // guarantee: R19p
            assert!(
                matches!(failure.reason, horsies::GraphRunEndReason::EndJoinNotMet(_)),
                "g2 end: {:?}",
                failure.reason
            )
        }
        other => panic!("g2 end: {other:?}"),
    }

    let mut graph_hooks: BTreeMap<&str, Vec<RunId>> = BTreeMap::new();
    for (order_id, run) in [("g1", &g1), ("g2", &g2)] {
        let runs = hook_runs(&app, run, 1, &format!("{order_id}: the run end hook")).await;
        let _previous = graph_hooks.insert(order_id, runs);
    }
    let mut label_hooks: BTreeMap<&str, Vec<RunId>> = BTreeMap::new();
    for (order_id, run) in [("g1", &g1), ("g2", &g2)] {
        let runs = step_hook_runs(
            &app,
            run,
            "label".to_owned(),
            1,
            &format!("{order_id}: the label node hook"),
        )
        .await;
        let _previous = label_hooks.insert(order_id, runs);
    }
    let mut label_step: BTreeMap<&str, u32> = BTreeMap::new();
    for (order_id, run) in [("g1", &g1), ("g2", &g2)] {
        let found = app
            .step(run, "label".to_owned(), program::label_task_definition())
            .await
            .expect("the label node");
        let _previous = label_step.insert(order_id, found.facts.number());
    }

    // Two order runs: o1 is released and completes; o2 is cancelled. Both charge first.
    let started_o1 = app
        .start(program::order_flow_call(
            mode,
            OrderIn {
                order_id: "o1".to_owned(),
            },
        ))
        .await;
    let o1 = match started_o1 {
        horsies::StartOutcome::Started(started) => started.run,
        other => panic!("o1 start: {other:?}"),
    };
    wait_open_step(
        &app,
        &o1,
        StepKind::WaitForFirst,
        "o1: the Release wait open",
    )
    .await;
    let mut charge_hooks: BTreeMap<&str, Vec<RunId>> = BTreeMap::new();
    let _previous = charge_hooks.insert(
        "o1",
        step_hook_runs(&app, &o1, 1_u32, 1, "o1: the charge step hook").await,
    );
    let released = app
        .signal(
            &o1,
            RELEASE
                .with(Release {
                    reason: "paid".to_owned(),
                })
                .match_key("o1"),
        )
        .await;
    match released {
        SignalOutcome::Signaled(_) => {}
        other => panic!("the Release signal: {other:?}"),
    }
    let end_o1 = app.wait(&o1, STEP_BOUND).await;
    match &end_o1 {
        Ok(WaitAnswer::Completed(value)) => {
            // guarantee: R24p
            assert_eq!(
                value,
                &Receipt {
                    order_id: "o1".to_owned()
                }
            )
        }
        other => panic!("o1 end: {other:?}"),
    }
    let mut order_hooks: BTreeMap<&str, Vec<RunId>> = BTreeMap::new();
    let _previous = order_hooks.insert(
        "o1",
        hook_runs(&app, &o1, 2, "o1: the two run end hooks").await,
    );

    wait_until(
        async || {
            let standing = invariants::ledger_starts(&url, Some("slow_hook"))
                .await
                .iter()
                .any(|start| start.key == "o1");
            standing.then_some(())
        },
        STEP_BOUND,
        "o1: slow_hook standing at its gate",
    )
    .await;

    let started_o2 = app
        .start(program::order_flow_call(
            mode,
            OrderIn {
                order_id: "o2".to_owned(),
            },
        ))
        .await;
    let o2 = match started_o2 {
        horsies::StartOutcome::Started(started) => started.run,
        other => panic!("o2 start: {other:?}"),
    };
    wait_open_step(
        &app,
        &o2,
        StepKind::WaitForFirst,
        "o2: the Release wait open",
    )
    .await;
    let _previous = charge_hooks.insert(
        "o2",
        step_hook_runs(&app, &o2, 1_u32, 1, "o2: the charge step hook").await,
    );
    let cancelled = app
        .cancel(&o2, RunningSteps::StopRunningSteps, "cancel o2")
        .await;
    // guarantee: R27p
    assert!(
        matches!(cancelled, CommandOutcome::Applied { .. }),
        "the o2 cancel: {cancelled:?}"
    );
    let end_o2 = app.wait(&o2, STEP_BOUND).await;
    match &end_o2 {
        Err(WaitError::NotCompleted(failure)) => {
            // guarantee: R28p
            assert!(
                matches!(failure.reason, horsies::DurableRunEndReason::Cancelled(_)),
                "o2 end: {:?}",
                failure.reason
            )
        }
        other => panic!("o2 end: {other:?}"),
    }
    let _previous = order_hooks.insert(
        "o2",
        hook_runs(&app, &o2, 1, "o2: the one run end hook that started").await,
    );

    // Every hook run except slow_hook ends before the kill.
    for (order_id, runs) in &order_hooks {
        let ref_ = program::audit_trail_ref(workflow_hook_id(&runs[0], "audit_trail"));
        let audited = app.wait(&ref_, STEP_BOUND).await;
        match audited {
            Ok(WaitAnswer::Completed(value)) => {
                // guarantee: D36p
                assert_eq!(
                    value,
                    Audited {
                        order_id: (*order_id).to_owned()
                    }
                )
            }
            other => panic!("{order_id} audit_trail: {other:?}"),
        }
    }
    for runs in graph_hooks.values() {
        let ref_ = program::notify_graph_end_ref(task_hook_id(&runs[0], "notify_graph_end"));
        let done = app.wait(&ref_, STEP_BOUND).await;
        match done {
            Ok(WaitAnswer::Completed(value)) => {
                // guarantee: D66p
                assert_eq!(
                    value,
                    HookDone {
                        hook: "graph_end".to_owned()
                    }
                )
            }
            other => panic!("notify_graph_end: {other:?}"),
        }
    }
    for runs in charge_hooks.values() {
        let ref_ = program::notify_charge_ref(task_hook_id(&runs[0], "notify_charge"));
        let done = app.wait(&ref_, STEP_BOUND).await;
        match done {
            Ok(WaitAnswer::Completed(value)) => {
                // guarantee: R56p
                assert_eq!(
                    value,
                    HookDone {
                        hook: "charge".to_owned()
                    }
                )
            }
            other => panic!("notify_charge: {other:?}"),
        }
    }
    for runs in label_hooks.values() {
        let ref_ = program::notify_label_ref(task_hook_id(&runs[0], "notify_label"));
        let failed = app.wait(&ref_, STEP_BOUND).await;
        match &failed {
            Err(WaitError::NotCompleted(failure)) => {
                assert!(
                    matches!(failure.reason, TaskRunEndReason::SystemFailure(_)),
                    "{:?}",
                    failure.reason
                );
                assert_eq!(
                    Reason::code(&failure.reason),
                    ReasonCode::UnhandledException
                );
            }
            other => panic!("notify_label: {other:?}"),
        }
    }

    // The kill: the worker of slow_hook dies while the hook stands at its gate; a fresh worker finishes it.
    scenario
        .workers
        .get(first)
        .kill_tree()
        .expect("the kill of the first worker");
    let second = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let second_pid = scenario.workers.pid(second);
    let _second_id = live_worker_id(&app, second_pid).await;
    match ledger::open_gate(&url, HOOK_GATE).await {
        Ok(()) => {}
        Err(error) => panic!("open hook gate: {error}"),
    }
    let slow = program::slow_hook_ref(task_hook_id(&order_hooks["o1"][1], "slow_hook"));
    let slow_end = app.wait(&slow, RECOVERY_BOUND).await;
    match slow_end {
        Ok(WaitAnswer::Completed(value)) => assert_eq!(
            value,
            HookDone {
                hook: "slow".to_owned()
            }
        ),
        other => panic!("slow_hook end: {other:?}"),
    }

    // outcome_everywhere: the subjects ended as run; no hook changed one.
    invariants::check_workflow_end(
        &app,
        &g1,
        RunEndKind::Completed,
        &completed_text(&Dispatched {
            order_id: "g1".to_owned(),
        }),
    )
    .await;
    invariants::check_workflow_not_completed(
        &app,
        &g2,
        RunEndKind::Failed,
        ReasonCode::EndJoinNotMet,
    )
    .await;
    invariants::check_workflow_end(
        &app,
        &o1,
        RunEndKind::Completed,
        &completed_text(&Receipt {
            order_id: "o1".to_owned(),
        }),
    )
    .await;
    invariants::check_workflow_not_completed(
        &app,
        &o2,
        RunEndKind::Cancelled,
        ReasonCode::CancelledByOperator,
    )
    .await;

    // The refused hook: the second order's slow_hook found the one place held.
    let refused: Vec<(Option<u32>, EndHookNotStartedCause)> = invariants::history(&app, &o2)
        .await
        .into_iter()
        .filter_map(|row| match row.event {
            WorkflowRunEvent::EndHookNotStarted { step, code, .. } => Some((step, code)),
            _ => None,
        })
        .collect();
    assert_eq!(refused.len(), 1, "o2: {refused:?}");
    assert_eq!(refused[0].0, None, "{refused:?}");
    assert!(
        matches!(refused[0].1, EndHookNotStartedCause::RunLimitFull),
        "{refused:?}"
    );
    let o1_refused = invariants::history(&app, &o1)
        .await
        .into_iter()
        .filter(|row| matches!(row.event, WorkflowRunEvent::EndHookNotStarted { .. }))
        .count();
    assert_eq!(o1_refused, 0);

    // The retry of the graph end hook: attempt 1 panicked, attempt 2 completed.
    for (order_id, runs) in &graph_hooks {
        let ref_ = program::notify_graph_end_ref(task_hook_id(&runs[0], "notify_graph_end"));
        let facts = invariants::attempts(&app, &ref_).await;
        assert_eq!(
            facts.len(),
            2,
            "{order_id}: graph end hook attempts {facts:?}"
        );
        let first_end = ended_attempt(&facts[0], order_id);
        assert_eq!(
            end_code(&first_end),
            BuiltInCode::UnhandledException,
            "{first_end:?}"
        );
    }
    // The kill of slow_hook: attempt 1 lost with the killed worker, attempt 2 completed.
    let slow_attempts = invariants::attempts(&app, &slow).await;
    let lost =
        invariants::check_lost_then_retried(&slow_attempts, &killed_worker, "slow_hook o1", true);
    assert_eq!(lost, 1, "{slow_attempts:?}");

    // lineage: each hook run names its subject and its step.
    for (order_id, run) in [("g1", &g1), ("g2", &g2)] {
        invariants::check_task_origin(
            &app,
            &program::notify_graph_end_ref(task_hook_id(
                &graph_hooks[order_id][0],
                "notify_graph_end",
            )),
            &Origin::EndHookOf {
                run: run.id().clone(),
                step: None,
            },
        )
        .await;
        invariants::check_task_origin(
            &app,
            &program::notify_label_ref(task_hook_id(&label_hooks[order_id][0], "notify_label")),
            &Origin::EndHookOf {
                run: run.id().clone(),
                step: Some(label_step[order_id]),
            },
        )
        .await;
    }
    for (order_id, run) in [("o1", &o1), ("o2", &o2)] {
        invariants::check_task_origin(
            &app,
            &program::notify_charge_ref(task_hook_id(&charge_hooks[order_id][0], "notify_charge")),
            &Origin::EndHookOf {
                run: run.id().clone(),
                step: Some(1),
            },
        )
        .await;
        invariants::check_origin(
            &app,
            &program::audit_trail_ref(workflow_hook_id(&order_hooks[order_id][0], "audit_trail")),
            &Origin::EndHookOf {
                run: run.id().clone(),
                step: None,
            },
        )
        .await;
    }
    invariants::check_task_origin(
        &app,
        &slow,
        &Origin::EndHookOf {
            run: o1.id().clone(),
            step: None,
        },
    )
    .await;

    // effects_once: each hook saw the run, the input and the end of its subject (typed); a hook runs once per end.
    let graph_key: BTreeMap<&str, String> = BTreeMap::from([
        ("g1", hook_key(g1.id(), "g1", "COMPLETED", "completed")),
        ("g2", hook_key(g2.id(), "g2", "FAILED", "join_not_met")),
    ]);
    let label_key: BTreeMap<&str, String> = BTreeMap::from([
        (
            "g1",
            format!("{}|{}|g1|COMPLETED|completed", g1.id(), label_step["g1"]),
        ),
        (
            "g2",
            format!("{}|{}|g2|FAILED|label_refused", g2.id(), label_step["g2"]),
        ),
    ]);
    let charge_key: BTreeMap<&str, String> = BTreeMap::from([
        ("o1", format!("{}|1|o1|COMPLETED|completed", o1.id())),
        ("o2", format!("{}|1|o2|COMPLETED|completed", o2.id())),
    ]);
    let slow_key = hook_key(o1.id(), "o1", "COMPLETED", "completed");
    let graph_keys: Vec<&str> = graph_key.values().map(String::as_str).collect();
    let label_keys: Vec<&str> = label_key.values().map(String::as_str).collect();
    let charge_keys: Vec<&str> = charge_key.values().map(String::as_str).collect();
    let audit_keys = ["o1:COMPLETED", "o2:CANCELLED"];
    let slow_keys = [slow_key.as_str()];
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("label", &["g1"]),
            ("dispatch", &["g1"]),
            ("charge", &["o1", "o2"]),
            ("graph_hook", &graph_keys),
            ("label_hook", &label_keys),
            ("charge_hook", &charge_keys),
            ("audit", &audit_keys),
            ("slow_hook", &slow_keys),
        ]),
    )
    .await;
    let expected_starts: BTreeMap<BodyKey, usize> = [
        (body_key("label", "g1"), 1),
        (body_key("label", "g2"), 1),
        (body_key("dispatch", "g1"), 1),
        (body_key("graph_hook", "g1"), 2),
        (body_key("graph_hook", "g2"), 2),
        (body_key("label_hook", "g1"), 1),
        (body_key("label_hook", "g2"), 1),
        (body_key("charge", "o1"), 1),
        (body_key("charge", "o2"), 1),
        (body_key("charge_hook", "o1"), 1),
        (body_key("charge_hook", "o2"), 1),
        (body_key("audit", "o1"), 1),
        (body_key("audit", "o2"), 1),
        (body_key("slow_hook", "o1"), 2),
    ]
    .into_iter()
    .collect();
    invariants::check_body_starts(&url, &expected_starts).await;
    let total: usize = graph_hooks
        .values()
        .chain(label_hooks.values())
        .chain(charge_hooks.values())
        .chain(order_hooks.values())
        .map(Vec::len)
        .sum();
    assert_eq!(total, EXPECTED_HOOK_RUNS, "hook runs started");
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario,
    [
        SharedAsync => hok_01_shared_async,
        Isolated => hok_01_isolated,
    ]
);
