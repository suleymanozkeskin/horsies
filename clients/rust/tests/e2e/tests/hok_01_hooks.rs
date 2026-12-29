//! Scenario HOK-01: end hooks on every trigger with typed inputs, a failing hook, a full limit and a killed hook
//! worker.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use perennial::{
    BuiltInCode, Client, CommandOutcome, EndHookNotStartedCause, EndHooksReadAnswer, FeedEvent,
    Origin, Reason, ReasonCode, RunDeadline, RunEndKind, RunId, RunningSteps, SignalOutcome,
    StepKind, WaitAnswer, WaitError, WorkflowRef, WorkflowRunEvent, sets::TaskRunEndReason,
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use perennial_e2e::invariants::{self, BodyKey, StepAddress, body_key, completed_text, effect_set};
use perennial_e2e::ledger;
use perennial_e2e::liveness::{RECOVERY_BOUND, STEP_BOUND};
use perennial_e2e::mix_helpers::{wait_open_step, wait_step_run_id};
use perennial_e2e::mod_helpers::{end_code, ended_attempt};
use perennial_e2e::obs_ver_helpers::{feed_since, watch_feed};
use perennial_e2e::programs::notifications::{
    self as program, Audited, Dispatched, HOOK_GATE, HookDone, OrderIn, RELEASE, Receipt, Release,
    ShipIn, hook_key,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::sch_helpers::database_time;
use perennial_e2e::selection::{Mode, Program, Selection};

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
            Ok(EndHooksReadAnswer::Found(runs)) if runs.len() == count => Some(runs),
            Ok(EndHooksReadAnswer::SubjectNotEnded) | Ok(EndHooksReadAnswer::Found(_)) | Err(_) => {
                None
            }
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
            Ok(EndHooksReadAnswer::Found(runs)) if runs.len() == count => Some(runs),
            Ok(EndHooksReadAnswer::SubjectNotEnded) | Ok(EndHooksReadAnswer::Found(_)) | Err(_) => {
                None
            }
        },
        STEP_BOUND,
        what,
    )
    .await
}

fn task_hook_id(run: &RunId, subject: &str) -> perennial::TaskRunId {
    invariants::task_id(run.clone(), subject)
}

fn workflow_hook_id(run: &RunId, subject: &str) -> perennial::WorkflowRunId {
    invariants::workflow_id(run.clone(), subject)
}

async fn check_hook_done<R>(app: &Client, run: &R, hook: &str)
where
    R: perennial::RunRef<Output = HookDone>,
{
    match app.wait(run, STEP_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => assert_eq!(value.hook, hook),
        Ok(_) | Err(_) => panic!("the {hook} hook run {} did not complete", run.id()),
    }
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
    let feed_start = watch_feed(&app, "hok01").await;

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
        perennial::StartOutcome::Started(started) => started.run,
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
        perennial::StartOutcome::Started(started) => started.run,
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
                matches!(
                    failure.reason,
                    perennial::sets::GraphRunEndReason::EndJoinNotMet(_)
                ),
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
                hold_pack: false,
            },
        ))
        .await;
    let o1 = match started_o1 {
        perennial::StartOutcome::Started(started) => started.run,
        other => panic!("o1 start: {other:?}"),
    };
    wait_open_step(
        &app,
        &o1,
        StepKind::WaitForFirst,
        "o1: the Release wait open",
    )
    .await;
    wait_until(
        async || {
            let done = ledger::effects(&url)
                .await
                .expect("the ledger effects")
                .iter()
                .any(|effect| effect.effect == "pack" && effect.key == "o1");
            done.then_some(())
        },
        STEP_BOUND,
        "o1: pack finished before release",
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
            RELEASE.with_match_key(
                Release {
                    reason: "paid".to_owned(),
                },
                "o1",
            ),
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
                hold_pack: true,
            },
        ))
        .await;
    let o2 = match started_o2 {
        perennial::StartOutcome::Started(started) => started.run,
        other => panic!("o2 start: {other:?}"),
    };
    wait_open_step(
        &app,
        &o2,
        StepKind::WaitForFirst,
        "o2: the Release wait open",
    )
    .await;
    wait_until(
        async || {
            let standing = invariants::ledger_starts(&url, Some("pack"))
                .await
                .iter()
                .any(|start| start.key == "o2");
            standing.then_some(())
        },
        STEP_BOUND,
        "o2: pack standing at its gate",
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
                matches!(
                    failure.reason,
                    perennial::sets::DurableRunEndReason::Cancelled(_)
                ),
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
    let pack_o2;
    // guarantee: R18p
    assert!({
        pack_o2 = step_hook_runs(&app, &o2, 2_u32, 1, "o2: the cancelled pack step hook").await;
        !pack_o2.is_empty()
    });
    check_hook_done(
        &app,
        &program::notify_pack_ref(task_hook_id(&pack_o2[0], "notify_pack")),
        "pack",
    )
    .await;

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
                    matches!(failure.reason, TaskRunEndReason::BuiltInFailure(_)),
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
    let not_started: Vec<(String, Option<u32>, EndHookNotStartedCause)> =
        feed_since(&app, "hok01", &feed_start)
            .await
            .into_iter()
            .filter_map(|event| match event {
                FeedEvent::WorkflowRun(WorkflowRunEvent::EndHookNotStarted {
                    run_id: run,
                    step,
                    code,
                    ..
                }) => Some((run.to_string(), step, code)),
                _ => None,
            })
            .collect();
    // guarantee: E11p
    assert_eq!(
        not_started,
        vec![(
            o2.id().to_string(),
            None,
            EndHookNotStartedCause::RunLimitFull
        )],
        "feed end hooks not started",
    );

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
                run_id: run.id().clone(),
                step: None,
            },
        )
        .await;
        invariants::check_task_origin(
            &app,
            &program::notify_label_ref(task_hook_id(&label_hooks[order_id][0], "notify_label")),
            &Origin::EndHookOf {
                run_id: run.id().clone(),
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
                run_id: run.id().clone(),
                step: Some(1),
            },
        )
        .await;
        invariants::check_origin(
            &app,
            &program::audit_trail_ref(workflow_hook_id(&order_hooks[order_id][0], "audit_trail")),
            &Origin::EndHookOf {
                run_id: run.id().clone(),
                step: None,
            },
        )
        .await;
    }
    invariants::check_task_origin(
        &app,
        &slow,
        &Origin::EndHookOf {
            run_id: o1.id().clone(),
            step: None,
        },
    )
    .await;

    // o3: its deadline passes at the Release wait; its run end hooks start on DEADLINE_PASSED.
    let o3 = match app
        .start(
            program::order_flow_call(
                mode,
                OrderIn {
                    order_id: "o3".to_owned(),
                    hold_pack: false,
                },
            )
            .deadline(RunDeadline::After(Duration::from_secs(2))),
        )
        .await
    {
        perennial::StartOutcome::Started(started) => started.run,
        other => panic!("o3 start: {other:?}"),
    };
    match app.wait(&o3, STEP_BOUND).await {
        Err(WaitError::NotCompleted(failure)) => assert!(
            matches!(
                failure.reason,
                perennial::sets::DurableRunEndReason::DeadlinePassed(_)
            ),
            "o3 end: {:?}",
            failure.reason
        ),
        other => panic!("o3 end: {other:?}"),
    }
    invariants::check_workflow_not_completed(
        &app,
        &o3,
        RunEndKind::DeadlinePassed,
        ReasonCode::WorkflowRunDeadlinePassed,
    )
    .await;
    let o3_hooks;
    // guarantee: R27p
    assert!({
        o3_hooks = hook_runs(&app, &o3, 2, "o3: the run end hooks on DEADLINE_PASSED").await;
        !o3_hooks.is_empty()
    });
    let o3_audit = program::audit_trail_ref(workflow_hook_id(&o3_hooks[0], "audit_trail"));
    match app.wait(&o3_audit, STEP_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => assert_eq!(value.order_id, "o3"),
        other => panic!("o3 audit_trail: {other:?}"),
    }
    invariants::check_origin(
        &app,
        &o3_audit,
        &Origin::EndHookOf {
            run_id: o3.id().clone(),
            step: None,
        },
    )
    .await;

    // late_label ends DEADLINE_PASSED while its queue is paused; boom_label panics.
    let paused_late = app
        .queues()
        .pause(
            program::LATE_QUEUE_NAME,
            "hok01: hold late_label past its deadline",
        )
        .await;
    assert!(
        matches!(paused_late, CommandOutcome::Applied { .. }),
        "{paused_late:?}"
    );
    let ship = || ShipIn {
        order_id: "g3".to_owned(),
        label_fails: false,
    };
    let g3 = match app.start(program::late_graph_call(mode, ship())).await {
        perennial::StartOutcome::Started(started) => started.run,
        other => panic!("g3 start: {other:?}"),
    };
    let g4 = match app.start(program::boom_graph_call(mode, ship())).await {
        perennial::StartOutcome::Started(started) => started.run,
        other => panic!("g4 start: {other:?}"),
    };
    let boom_hooks;
    // guarantee: R18p
    assert!({
        boom_hooks = step_hook_runs(
            &app,
            &g4,
            "boom_label".to_owned(),
            1,
            "g4: boom_label node hook",
        )
        .await;
        !boom_hooks.is_empty()
    });
    check_hook_done(
        &app,
        &program::notify_boom_ref(task_hook_id(&boom_hooks[0], "notify_boom")),
        "boom",
    )
    .await;
    // Read the deadline of the waiting late_label run, and wait until the database clock is past it.
    let late_run = wait_step_run_id(
        &app,
        &g3,
        StepAddress::Node("late_label"),
        "g3: late_label waiting",
    )
    .await;
    let late_state = app
        .state(&program::late_label_task_ref(invariants::task_id(
            late_run,
            "late_label",
        )))
        .await
        .expect("the late_label run state");
    let deadline = late_state.start_by.expect("the start bound of late_label");
    wait_until(
        async || (database_time(&app).await > deadline).then_some(()),
        STEP_BOUND,
        "g3: the database clock past the late_label deadline",
    )
    .await;
    let resumed_late = app
        .queues()
        .resume(program::LATE_QUEUE_NAME, "hok01: let late_label expire")
        .await;
    assert!(
        matches!(resumed_late, CommandOutcome::Applied { .. }),
        "{resumed_late:?}"
    );
    let late_hooks;
    // guarantee: R18p
    assert!({
        late_hooks = step_hook_runs(
            &app,
            &g3,
            "late_label".to_owned(),
            1,
            "g3: late_label node hook",
        )
        .await;
        !late_hooks.is_empty()
    });
    check_hook_done(
        &app,
        &program::notify_late_ref(task_hook_id(&late_hooks[0], "notify_late")),
        "late",
    )
    .await;
    assert!(app.wait(&g3, STEP_BOUND).await.is_err(), "g3 completed");
    assert!(app.wait(&g4, STEP_BOUND).await.is_err(), "g4 completed");

    // Every hook of o3 and every pack hook ends before the effects are read.
    let o3_charge = step_hook_runs(&app, &o3, 1_u32, 1, "o3: the charge step hook").await;
    check_hook_done(
        &app,
        &program::notify_charge_ref(task_hook_id(&o3_charge[0], "notify_charge")),
        "charge",
    )
    .await;
    for (order_id, run) in [("o3", &o3), ("o1", &o1)] {
        let pack = step_hook_runs(
            &app,
            run,
            2_u32,
            1,
            &format!("{order_id}: the pack step hook"),
        )
        .await;
        check_hook_done(
            &app,
            &program::notify_pack_ref(task_hook_id(&pack[0], "notify_pack")),
            "pack",
        )
        .await;
    }
    check_hook_done(
        &app,
        &program::slow_hook_ref(task_hook_id(&o3_hooks[1], "slow_hook")),
        "slow",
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
        ("o3", format!("{}|1|o3|COMPLETED|completed", o3.id())),
    ]);
    let slow_key = hook_key(o1.id(), "o1", "COMPLETED", "completed");
    let graph_keys: Vec<&str> = graph_key.values().map(String::as_str).collect();
    let label_keys: Vec<&str> = label_key.values().map(String::as_str).collect();
    let charge_keys: Vec<&str> = charge_key.values().map(String::as_str).collect();
    let effects = ledger::effects(&url).await.expect("the ledger effects");
    let keys_of = |effect: &str| -> BTreeSet<String> {
        effects
            .iter()
            .filter(|found| found.effect == effect)
            .map(|found| found.key.clone())
            .collect()
    };
    let audit = keys_of("audit");
    // guarantee: R27p
    assert!(
        audit.contains("o2:CANCELLED:cancelled:CANCELLED_BY_OPERATOR"),
        "{audit:?}"
    );
    // guarantee: R27p
    assert!(
        audit.contains("o3:DEADLINE_PASSED:deadline_passed:WORKFLOW_RUN_DEADLINE_PASSED"),
        "{audit:?}"
    );
    assert!(
        audit.contains("o1:COMPLETED:completed:completed"),
        "{audit:?}"
    );
    let pack_hook = keys_of("pack_hook");
    // guarantee: R18p
    assert!(
        pack_hook.contains("o2|CANCELLED|cancelled"),
        "{pack_hook:?}"
    );
    let late_hook = keys_of("late_hook");
    // guarantee: R18p
    assert!(
        late_hook.contains("g3|DEADLINE_PASSED|deadline_passed"),
        "{late_hook:?}"
    );
    let boom_hook = keys_of("boom_hook");
    // guarantee: R18p
    assert!(
        boom_hook.contains("g3|FAILED|UNHANDLED_EXCEPTION"),
        "{boom_hook:?}"
    );
    // effects_once: no effect beyond these, and none applied twice. The held pack of o2 applies no effect.
    let slow_o3 = hook_key(o3.id(), "o3", "DEADLINE_PASSED", "deadline_passed");
    let slow_keys = [slow_key.as_str(), slow_o3.as_str()];
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("label", &["g1"]),
            ("dispatch", &["g1"]),
            ("charge", &["o1", "o2", "o3"]),
            ("pack", &["o1", "o3"]),
            ("graph_hook", &graph_keys),
            ("label_hook", &label_keys),
            ("charge_hook", &charge_keys),
            (
                "pack_hook",
                &[
                    "o1|COMPLETED|completed",
                    "o2|CANCELLED|cancelled",
                    "o3|COMPLETED|completed",
                ],
            ),
            ("late_hook", &["g3|DEADLINE_PASSED|deadline_passed"]),
            ("boom_hook", &["g3|FAILED|UNHANDLED_EXCEPTION"]),
            (
                "audit",
                &[
                    "o1:COMPLETED:completed:completed",
                    "o2:CANCELLED:cancelled:CANCELLED_BY_OPERATOR",
                    "o3:DEADLINE_PASSED:deadline_passed:WORKFLOW_RUN_DEADLINE_PASSED",
                ],
            ),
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
        (body_key("charge", "o3"), 1),
        (body_key("charge_hook", "o3"), 1),
        (body_key("pack", "o1"), 1),
        (body_key("pack", "o2"), 1),
        (body_key("pack", "o3"), 1),
        (body_key("pack_hook", "o1"), 1),
        (body_key("pack_hook", "o2"), 1),
        (body_key("pack_hook", "o3"), 1),
        (body_key("late_hook", "g3"), 1),
        (body_key("boom_label", "g3"), 1),
        (body_key("boom_hook", "g3"), 1),
        (body_key("audit", "o3"), 1),
        (body_key("slow_hook", "o3"), 1),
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
