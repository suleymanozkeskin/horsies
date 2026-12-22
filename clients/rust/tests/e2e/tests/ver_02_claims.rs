//! Scenario VER-02: an unsafe deploy of a claims flow. `replay_test` names the runs that a reorder breaks, they
//! quarantine, a fixed build and the operator's unblock restore them, a changed step input quarantines too, and a run
//! that stays quarantined reaches its deadline.

use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use horsies::{
    AttemptEnd, AttemptEndCode, AttemptFacts, BuiltInCode, CheckProblemCode, CheckSeverity,
    CommandOutcome, DurableRunEndReason, EndHooksAnswer, LiveCheckAnswer, PageRequest, PauseReason,
    Quarantine, QuarantineReason, Reason, ReasonCode, ReplayAnswer, ReturnedOutcome, RunDeadline,
    RunEndKind, RunFilter, RunningSteps, SignalDelivery, SignalOutcome, StartOutcome,
    StateChangeCause, StepKind, UnblockReason, WaitAnswer, WaitError, WorkerId, WorkflowRunEvent,
    WorkflowRunOpenCode, WorkflowRunQuarantinedCode, WorkflowRunStatus,
};
use horsies_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use horsies_e2e::helpers::{
    AttemptsOfBody, check_attempts_match_ledger, wait_body_keys, wait_effect_keys, wait_for_end,
};
use horsies_e2e::invariants::{self, body_key, completed_text, effect_set};
use horsies_e2e::ledger;
use horsies_e2e::liveness::STEP_BOUND;
use horsies_e2e::obs_ver_helpers::{
    check_fresh_app_reads, events_between_quarantine_and_unblock, quarantine_of, task_run_refs,
    wait_quarantined, wait_suspended_in,
};
use horsies_e2e::programs::body_guards::{self, GuardIn};
use horsies_e2e::programs::claim_flow::{
    self, Claim, ClaimRunRef, DECISION, Decision, INTAKE_QUEUE_NAME, Paid,
};
use horsies_e2e::programs::ending_poison::{self, Label as PoisonLabel};
use horsies_e2e::scenario_per_mode;
use horsies_e2e::selection::{Build, Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const END_BOUND: Duration = Duration::from_secs(60);
const DEADLINE_OF_R4: Duration = Duration::from_secs(30);
const R1: &str = "R1";
const R2: &str = "R2";
const R3: &str = "R3";
const R4: &str = "R4";
const R5: &str = "R5";
const PAST_BOTH_STEPS: [&str; 3] = [R1, R2, R4];

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "ver02")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(claim_flow::definitions(mode, Build::ClaimFirst), &url)
        .expect("the first producer");
    let app_reordered = producer(claim_flow::definitions(mode, Build::ClaimReordered), &url)
        .expect("the reordered producer");
    let app_changed = producer(
        claim_flow::definitions(mode, Build::ClaimChangedInput),
        &url,
    )
    .expect("the changed-input producer");
    let w1 = scenario
        .workers
        .start(
            Selection {
                program: Program::ClaimFlow,
                mode,
                build: Build::ClaimFirst,
            },
            "build1",
            &[],
        )
        .expect("the build1 worker starts");
    let w1_pid = scenario.workers.pid(w1);
    let build1_id = live_worker_id(&app, w1_pid).await;
    let mut runs: BTreeMap<&'static str, ClaimRunRef> = BTreeMap::new();
    for claim in [R1, R2] {
        let call = claim_flow::claim_flow_call(
            mode,
            Build::ClaimFirst,
            Claim {
                claim_id: claim.to_owned(),
            },
        );
        let started = when_range_open(async || app.start(call.clone()).await).await;
        let started = match started {
            StartOutcome::Started(started) => started,
            other => panic!("start claim {claim}: {other:?}"),
        };
        let _previous = runs.insert(claim, started.run);
    }
    let r4_call = claim_flow::claim_flow_call(
        mode,
        Build::ClaimFirst,
        Claim {
            claim_id: R4.to_owned(),
        },
    )
    .deadline(RunDeadline::After(DEADLINE_OF_R4));
    let started = when_range_open(async || app.start(r4_call.clone()).await).await;
    let started = match started {
        StartOutcome::Started(started) => started,
        other => panic!("start claim R4: {other:?}"),
    };
    let _previous = runs.insert(R4, started.run);
    for claim in PAST_BOTH_STEPS {
        let run = runs.get(claim).expect("claim run");
        wait_suspended_in(
            &app,
            run,
            StepKind::WaitForFirst,
            &format!("{claim} waiting for its decision"),
        )
        .await;
    }

    // R3 stops in front of intake: its step is a task run that waits on the paused intake queue.
    let paused = app
        .queues()
        .pause(INTAKE_QUEUE_NAME, "hold R3 in front of intake")
        .await;
    assert!(
        matches!(&paused, CommandOutcome::Applied { .. }),
        "{paused:?}"
    );
    let r3_call = claim_flow::claim_flow_call(
        mode,
        Build::ClaimFirst,
        Claim {
            claim_id: R3.to_owned(),
        },
    );
    let started = when_range_open(async || app.start(r3_call.clone()).await).await;
    let started = match started {
        StartOutcome::Started(started) => started,
        other => panic!("start claim R3: {other:?}"),
    };
    let _previous = runs.insert(R3, started.run);
    let r3_run = runs.get(R3).expect("R3 run");
    wait_suspended_in(
        &app,
        r3_run,
        StepKind::Task,
        "R3 waiting for its intake step",
    )
    .await;

    wait_body_keys(&url, "review", &[R1, R2, R4], 1).await;

    // build 2 reorders steps 2 and 3: replay_test names the three runs whose journals reach step 2, with the first
    // difference, and not R3, whose journal ends in step 1.
    match app_reordered.ops().replay_test(100).await {
        Ok(ReplayAnswer::ReplayFoundProblems { groups, report }) => {
            // guarantee: D32p
            assert_eq!(groups.len(), 1, "{groups:?}");
            let group = &groups[0];
            // guarantee: D44p
            assert_eq!(group.workflow_name, "ver02_claim_flow", "{group:?}");
            // guarantee: C25p
            assert_eq!(group.workflow_version, 1, "{group:?}");
            // guarantee: C27p
            assert_eq!(group.total, 3, "{group:?}");
            let group_runs: HashSet<_> = group.runs.iter().cloned().collect();
            let expected: HashSet<_> = PAST_BOTH_STEPS
                .iter()
                .map(|claim| runs[*claim].id().clone())
                .collect();
            // guarantee: R45p
            assert_eq!(group_runs, expected, "{group:?}");
            for needle in ["step 2", "ver02_assess", "ver02_review"] {
                // guarantee: R40p
                assert!(
                    group.first_difference.contains(needle),
                    "{}",
                    group.first_difference
                );
            }
            // guarantee: X12p
            assert_eq!(
                (
                    report.tested,
                    report.not_tested,
                    report.could_not_test.len()
                ),
                (4, 0, 0),
                "{report:?}"
            );
        }
        other => panic!("replay_test of the reordered build: {other:?}"),
    }

    let _exit = scenario.workers.get(w1).terminate().expect("build 1 stops");
    let w2 = scenario
        .workers
        .start(
            Selection {
                program: Program::ClaimFlow,
                mode,
                build: Build::ClaimReordered,
            },
            "build2",
            &[],
        )
        .expect("the build2 worker starts");
    let w2_pid = scenario.workers.pid(w2);
    let build2_id = live_worker_id(&app, w2_pid).await;
    // A suspended run replays when something wakes it: the decision of the adjuster does. Build 2 replays the three
    // runs and quarantines each at step 2; the decisions stay buffered.
    for claim in PAST_BOTH_STEPS {
        let run = runs.get(claim).expect("claim run");
        let sent = app
            .signal(
                run,
                DECISION
                    .with(Decision {
                        adjuster: format!("adjuster-{claim}"),
                    })
                    .match_key(claim),
            )
            .await;
        match sent {
            SignalOutcome::Signaled(_) => {}
            other => panic!("signal to {claim}: {other:?}"),
        }
    }
    let mut quarantines: BTreeMap<&'static str, Quarantine> = BTreeMap::new();
    for claim in PAST_BOTH_STEPS {
        let run = runs.get(claim).expect("claim run");
        let quarantine =
            wait_quarantined(&app, run, &format!("{claim} quarantined by build 2")).await;
        // guarantee: R41p
        // guarantee: D31p
        assert_eq!(
            quarantine.reason,
            QuarantineReason::JournalMismatch,
            "{claim}: {quarantine:?}"
        );
        // guarantee: X12p
        // guarantee: D31p
        assert!(
            quarantine.detail.contains("step 2"),
            "{claim}: {}",
            quarantine.detail
        );
        let _previous = quarantines.insert(claim, quarantine);
    }
    assert!(
        quarantine_of(&app, runs.get(R3).expect("R3 run"))
            .await
            .is_none()
    );
    let r1_detail = quarantines[R1].detail.clone();
    for claim in PAST_BOTH_STEPS {
        assert_eq!(quarantines[claim].detail, r1_detail, "{claim}");
    }

    // deadline_where while_quarantined: R4 stays quarantined until its deadline passes and ends DEADLINE_PASSED.
    match app.wait(runs.get(R4).expect("R4 run"), END_BOUND).await {
        Err(WaitError::NotCompleted(_)) => {}
        other => panic!("R4 wait: {other:?}"),
    }
    invariants::check_workflow_not_completed(
        &app,
        runs.get(R4).expect("R4 run"),
        RunEndKind::DeadlinePassed,
        ReasonCode::WorkflowRunDeadlinePassed,
    )
    .await;

    // build 3 is the fix: the order of build 1. The operator unblocks R1 and R2 with their current quarantine ids;
    // their buffered decisions complete them. A second unblock with the same id is refused.
    let _exit = scenario.workers.get(w2).terminate().expect("build 2 stops");
    let w3 = scenario
        .workers
        .start(
            Selection {
                program: Program::ClaimFlow,
                mode,
                build: Build::ClaimFixed,
            },
            "build3",
            &[],
        )
        .expect("the build3 worker starts");
    let w3_pid = scenario.workers.pid(w3);
    let build3_id = live_worker_id(&app, w3_pid).await;
    for claim in [R1, R2] {
        let run = runs.get(claim).expect("claim run");
        let unblocked = app
            .unblock(
                run,
                &quarantines[claim].id,
                &format!("build 3 fixes the order: {claim}"),
            )
            .await;
        assert!(
            matches!(&unblocked, CommandOutcome::Applied { .. }),
            "{claim}: {unblocked:?}"
        );
        let again = app
            .unblock(run, &quarantines[claim].id, &format!("again {claim}"))
            .await;
        match again {
            CommandOutcome::NotApplied(
                UnblockReason::NotQuarantined(_) | UnblockReason::RunAlreadyEnded(_),
            ) => {}
            other => panic!("{claim} second unblock: {other:?}"),
        }
    }
    // R3 goes on: the intake queue opens, and R3 runs its whole journal on build 3.
    let resumed = app.queues().resume(INTAKE_QUEUE_NAME, "R3 may run").await;
    assert!(
        matches!(&resumed, CommandOutcome::Applied { .. }),
        "{resumed:?}"
    );
    let r5_call = claim_flow::claim_flow_call(
        mode,
        Build::ClaimFirst,
        Claim {
            claim_id: R5.to_owned(),
        },
    );
    let started = when_range_open(async || app.start(r5_call.clone()).await).await;
    let started = match started {
        StartOutcome::Started(started) => started,
        other => panic!("start claim R5: {other:?}"),
    };
    let _previous = runs.insert(R5, started.run);
    for claim in [R1, R2] {
        let expected = Paid {
            claim_id: claim.to_owned(),
            adjuster: format!("adjuster-{claim}"),
        };
        match app
            .wait(runs.get(claim).expect("claim run"), END_BOUND)
            .await
        {
            Ok(WaitAnswer::Completed(value)) => assert_eq!(value, expected, "{claim}"),
            other => panic!("{claim} ended with {other:?}"),
        }
    }
    wait_suspended_in(
        &app,
        runs.get(R5).expect("R5 run"),
        StepKind::WaitForFirst,
        "R5 waiting for its decision on build 3",
    )
    .await;
    wait_suspended_in(
        &app,
        runs.get(R3).expect("R3 run"),
        StepKind::WaitForFirst,
        "R3 waiting for its decision",
    )
    .await;
    let sent = app
        .signal(
            runs.get(R3).expect("R3 run"),
            DECISION
                .with(Decision {
                    adjuster: format!("adjuster-{}", R3),
                })
                .match_key(R3),
        )
        .await;
    assert!(matches!(&sent, SignalOutcome::Signaled(_)), "{sent:?}");
    let r3_expected = Paid {
        claim_id: R3.to_owned(),
        adjuster: format!("adjuster-{}", R3),
    };
    match app.wait(runs.get(R3).expect("R3 run"), END_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => assert_eq!(value, r3_expected),
        other => panic!("R3 ended with {other:?}"),
    }

    // build 4 changes the input of assess: replay_test names R5, and its next wake-up quarantines it
    // STEP_INPUT_CHANGED. The operator cancels it.
    match app_changed.ops().replay_test(100).await {
        Ok(ReplayAnswer::ReplayFoundProblems { groups, .. }) => {
            assert_eq!(groups.len(), 1, "{groups:?}");
            let group = &groups[0];
            assert_eq!(group.total, 1, "{group:?}");
            assert_eq!(
                group.runs.iter().cloned().collect::<HashSet<_>>(),
                HashSet::from([runs[R5].id().clone()]),
                "{group:?}"
            );
        }
        other => panic!("replay_test of the changed-input build: {other:?}"),
    }
    let _exit = scenario.workers.get(w3).terminate().expect("build 3 stops");
    let w4 = scenario
        .workers
        .start(
            Selection {
                program: Program::ClaimFlow,
                mode,
                build: Build::ClaimChangedInput,
            },
            "build4",
            &[],
        )
        .expect("the build4 worker starts");
    let w4_pid = scenario.workers.pid(w4);
    let build4_id = live_worker_id(&app, w4_pid).await;
    let sent = app
        .signal(
            runs.get(R5).expect("R5 run"),
            DECISION
                .with(Decision {
                    adjuster: format!("adjuster-{}", R5),
                })
                .match_key(R5),
        )
        .await;
    assert!(matches!(&sent, SignalOutcome::Signaled(_)), "{sent:?}");
    let r5_quarantine = wait_quarantined(
        &app,
        runs.get(R5).expect("R5 run"),
        "R5 quarantined by build 4",
    )
    .await;
    assert_eq!(
        r5_quarantine.reason,
        QuarantineReason::StepInputChanged,
        "{r5_quarantine:?}"
    );
    // The detail names the changed field, and no value of it.
    // guarantee: D31p
    assert_eq!(
        r5_quarantine.detail,
        "step 2: the task step \"ver02_assess\" has another input than in the record. Changed: rules.",
        "{r5_quarantine:?}"
    );
    let cancelled = app
        .cancel(
            runs.get(R5).expect("R5 run"),
            RunningSteps::StopRunningSteps,
            "the input changed",
        )
        .await;
    assert!(
        matches!(&cancelled, CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    match app.wait(runs.get(R5).expect("R5 run"), END_BOUND).await {
        Err(WaitError::NotCompleted(_)) => {}
        other => panic!("R5 wait after cancel: {other:?}"),
    }
    invariants::check_workflow_not_completed(
        &app,
        runs.get(R5).expect("R5 run"),
        RunEndKind::Cancelled,
        ReasonCode::CancelledByOperator,
    )
    .await;

    // outcome_everywhere.
    let mut ends: Vec<(ClaimRunRef, String)> = Vec::new();
    for claim in [R1, R2, R3] {
        let run = runs.get(claim).expect("claim run");
        let expected = Paid {
            claim_id: claim.to_owned(),
            adjuster: format!("adjuster-{claim}"),
        };
        match app.wait(run, Duration::ZERO).await {
            Ok(WaitAnswer::Completed(value)) => assert_eq!(value, expected, "{claim}"),
            other => panic!("{claim} read {other:?}"),
        }
        let text = completed_text(&expected);
        invariants::check_workflow_end(&app, run, RunEndKind::Completed, &text).await;
        ends.push((run.clone(), text));
    }
    check_fresh_app_reads(
        claim_flow::definitions(mode, Build::ClaimFirst),
        &url,
        &ends,
    )
    .await;

    // history: R1 and R2 quarantined once (JOURNAL_MISMATCH), no step record until the unblock, then unblocked once;
    // R3 never quarantined; R4 quarantined once and ended by its deadline; R5 quarantined by the changed input.
    for claim in [R1, R2] {
        let run = runs.get(claim).expect("claim run");
        let rows = invariants::history(&app, run).await;
        let events: Vec<WorkflowRunEvent> = rows.iter().map(|row| row.event.clone()).collect();
        let held: Vec<(QuarantineReason, horsies::QuarantineId)> = events
            .iter()
            .filter_map(|event| match event {
                WorkflowRunEvent::Quarantined {
                    reason,
                    quarantine_id,
                    ..
                } => Some((*reason, (*quarantine_id).clone())),
                _ => None,
            })
            .collect();
        // guarantee: G21
        assert_eq!(
            held,
            vec![(
                QuarantineReason::JournalMismatch,
                quarantines[claim].id.clone()
            )],
            "{claim}: {held:?}"
        );
        let between =
            events_between_quarantine_and_unblock(&app, run, &quarantines[claim].id).await;
        assert!(
            !between
                .iter()
                .any(|event| matches!(&event, WorkflowRunEvent::StepRecorded { .. })),
            "{claim}: {between:?}"
        );
        let causes = invariants::state_causes(&app, run).await;
        assert_eq!(
            causes
                .iter()
                .filter(|cause| **cause == StateChangeCause::UnblockedByOperator)
                .count(),
            1,
            "{claim}: {causes:?}"
        );
        invariants::check_signals_once(
            &app,
            run,
            &[(
                SignalDelivery::Delivered,
                invariants::SignalResolution::Consumed,
            )],
        )
        .await;
    }
    let r3_events = invariants::history(&app, runs.get(R3).expect("R3 run")).await;
    assert!(
        !r3_events
            .iter()
            .any(|row| matches!(&row.event, WorkflowRunEvent::Quarantined { .. })),
        "R3 is quarantined"
    );
    assert!(
        !invariants::state_causes(&app, runs.get(R3).expect("R3 run"))
            .await
            .contains(&StateChangeCause::UnblockedByOperator),
        "R3 is unblocked"
    );
    let r4_held: Vec<QuarantineReason> = invariants::history(&app, runs.get(R4).expect("R4 run"))
        .await
        .into_iter()
        .filter_map(|row| match row.event {
            WorkflowRunEvent::Quarantined { reason, .. } => Some(reason),
            _ => None,
        })
        .collect();
    assert_eq!(r4_held, vec![QuarantineReason::JournalMismatch]);
    let r5_held: Vec<QuarantineReason> = invariants::history(&app, runs.get(R5).expect("R5 run"))
        .await
        .into_iter()
        .filter_map(|row| match row.event {
            WorkflowRunEvent::Quarantined { reason, .. } => Some(reason),
            _ => None,
        })
        .collect();
    assert_eq!(r5_held, vec![QuarantineReason::StepInputChanged]);

    // The wake-ups: build 2 quarantined R1, build 3 replayed it after the unblock, build 4 quarantined R5.
    for claim in [R1, R2] {
        let workers: Vec<WorkerId> = invariants::history(&app, runs.get(claim).expect("claim run"))
            .await
            .into_iter()
            .filter_map(|row| match row.event {
                WorkflowRunEvent::WakeUpEnded { worker, .. } => Some(worker),
                _ => None,
            })
            .collect();
        assert_eq!(workers.last(), Some(&build3_id), "{claim}: {workers:?}");
        assert!(
            workers.contains(&build2_id) && workers.contains(&build1_id),
            "{claim}: {workers:?}"
        );
    }
    let r5_workers: Vec<WorkerId> = invariants::history(&app, runs.get(R5).expect("R5 run"))
        .await
        .into_iter()
        .filter_map(|row| match row.event {
            WorkflowRunEvent::WakeUpEnded { worker, .. } => Some(worker),
            _ => None,
        })
        .collect();
    assert_eq!(r5_workers.last(), Some(&build4_id), "{r5_workers:?}");

    // effects_once, bodies_bounded: every step body of every run ran once; the quarantined runs ran no body again.
    let claims = [R1, R2, R3, R4, R5];
    let paid_claims = [R1, R2, R3];
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("intake", &claims),
            ("assess", &claims),
            ("review", &claims),
            ("pay", &paid_claims),
        ]),
    )
    .await;
    let mut starts: BTreeMap<invariants::BodyKey, usize> = BTreeMap::new();
    for body in ["intake", "assess", "review"] {
        for claim in claims {
            let _ = starts.insert(body_key(body, claim), 1);
        }
    }
    for claim in paid_claims {
        let _ = starts.insert(body_key("pay", claim), 1);
    }
    invariants::check_body_starts(&url, &starts).await;

    // history_matches_effects: each task step of each run has as many attempts as body starts, completed once.
    let mut bodies: Vec<AttemptsOfBody> = Vec::new();
    for claim in claims {
        let run = runs.get(claim).expect("claim run");
        let intake = task_run_refs(&app, run, &[1], claim_flow::intake_ref).await;
        let assess = task_run_refs(&app, run, &[2], claim_flow::assess_ref).await;
        let review = task_run_refs(&app, run, &[3], claim_flow::review_ref).await;
        bodies.push(AttemptsOfBody {
            label: body_key("intake", claim),
            attempts: invariants::attempts(&app, &intake[0]).await,
        });
        bodies.push(AttemptsOfBody {
            label: body_key("assess", claim),
            attempts: invariants::attempts(&app, &assess[0]).await,
        });
        bodies.push(AttemptsOfBody {
            label: body_key("review", claim),
            attempts: invariants::attempts(&app, &review[0]).await,
        });
        if paid_claims.contains(&claim) {
            let pay = task_run_refs(&app, run, &[5], claim_flow::pay_ref).await;
            bodies.push(AttemptsOfBody {
                label: body_key("pay", claim),
                attempts: invariants::attempts(&app, &pay[0]).await,
            });
        }
    }
    check_attempts_match_ledger(&url, &bodies, &[]).await;
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    app_reordered.close().await;
    app_changed.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

async fn early_return(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "ver02_early_return")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(claim_flow::definitions(mode, Build::ClaimFirst), &url)
        .expect("the first producer");
    let w1 = scenario
        .workers
        .start(
            Selection {
                program: Program::ClaimFlow,
                mode,
                build: Build::ClaimFirst,
            },
            "build1",
            &[],
        )
        .expect("the build1 worker starts");
    let w1_pid = scenario.workers.pid(w1);
    let _w1_id = live_worker_id(&app, w1_pid).await;
    let call = claim_flow::claim_flow_call(
        mode,
        Build::ClaimFirst,
        Claim {
            claim_id: "R6".to_owned(),
        },
    );
    let started = when_range_open(async || app.start(call.clone()).await).await;
    let run = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("start claim R6: {other:?}"),
    };
    wait_suspended_in(
        &app,
        &run,
        StepKind::WaitForFirst,
        "R6 waiting for its decision",
    )
    .await;
    wait_body_keys(&url, "review", &["R6"], 1).await;
    let _exit = scenario.workers.get(w1).terminate().expect("build 1 stops");
    let w2 = scenario
        .workers
        .start(
            Selection {
                program: Program::ClaimFlow,
                mode,
                build: Build::ClaimEarlyReturn,
            },
            "build5",
            &[],
        )
        .expect("the build5 worker starts");
    let w2_pid = scenario.workers.pid(w2);
    let _w2_id = live_worker_id(&app, w2_pid).await;
    let sent = app
        .signal(
            &run,
            DECISION
                .with(Decision {
                    adjuster: "early".to_owned(),
                })
                .match_key("R6"),
        )
        .await;
    assert!(
        matches!(&sent, SignalOutcome::Signaled(_)),
        "signal to R6: {sent:?}"
    );
    let held = wait_quarantined(&app, &run, "R6 quarantined by the body that returns early").await;
    // guarantee: D37p
    assert_eq!(held.reason, QuarantineReason::JournalMismatch, "{held:?}");
    assert_eq!(
        held.detail,
        "step 2: the code returned at step 2, where the record has the task step \"ver02_assess\"",
        "{}",
        held.detail
    );
    let cancelled = app
        .cancel(&run, RunningSteps::StopRunningSteps, "scenario end")
        .await;
    assert!(
        matches!(&cancelled, CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    match app.wait(&run, END_BOUND).await {
        Err(WaitError::NotCompleted(_)) => {}
        other => panic!("R6 wait after cancel: {other:?}"),
    }
    invariants::check_workflow_not_completed(
        &app,
        &run,
        RunEndKind::Cancelled,
        ReasonCode::CancelledByOperator,
    )
    .await;
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("intake", &["R6"]),
            ("assess", &["R6"]),
            ("review", &["R6"]),
        ]),
    )
    .await;
    let starts = BTreeMap::from([
        (body_key("intake", "R6"), 1),
        (body_key("assess", "R6"), 1),
        (body_key("review", "R6"), 1),
    ]);
    invariants::check_body_starts(&url, &starts).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

async fn changed_outcome_check_live(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "ver02_outcome_live")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(claim_flow::definitions(mode, Build::ClaimFirst), &url)
        .expect("the first producer");
    let app_changed = producer(
        claim_flow::definitions(mode, Build::ClaimChangedOutput),
        &url,
    )
    .expect("the changed-output producer");
    let w1 = scenario
        .workers
        .start(
            Selection {
                program: Program::ClaimFlow,
                mode,
                build: Build::ClaimFirst,
            },
            "build1",
            &[],
        )
        .expect("the build1 worker starts");
    let w1_pid = scenario.workers.pid(w1);
    let _w1_id = live_worker_id(&app, w1_pid).await;
    let call = claim_flow::claim_flow_call(
        mode,
        Build::ClaimFirst,
        Claim {
            claim_id: "R7".to_owned(),
        },
    );
    let started = when_range_open(async || app.start(call.clone()).await).await;
    let run = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("start claim R7: {other:?}"),
    };
    wait_suspended_in(
        &app,
        &run,
        StepKind::WaitForFirst,
        "R7 waiting for its decision",
    )
    .await;
    wait_body_keys(&url, "assess", &["R7"], 1).await;
    let _exit = scenario.workers.get(w1).terminate().expect("build 1 stops");
    let w2 = scenario
        .workers
        .start(
            Selection {
                program: Program::ClaimFlow,
                mode,
                build: Build::ClaimChangedOutput,
            },
            "build6",
            &[],
        )
        .expect("the build6 worker starts");
    let w2_pid = scenario.workers.pid(w2);
    let _w2_id = live_worker_id(&app, w2_pid).await;
    let live = app_changed
        .ops()
        .check_live()
        .await
        .expect("check_live of the changed-output build");
    let problem = match &live {
        LiveCheckAnswer::LiveCheckFoundProblems { problems, .. } => problems
            .iter()
            .find(|problem| problem.code == CheckProblemCode::StoredOutcomeTypeChanged),
        LiveCheckAnswer::LiveCheckPassed { .. } => None,
    };
    let problem = problem.unwrap_or_else(|| panic!("no stored outcome finding: {live:?}"));
    // guarantee: C19p
    assert_eq!(problem.severity, CheckSeverity::Problem, "{live:?}");
    assert_eq!(
        problem.subject.text,
        "workflow ver02_claim_flow version 1 step ver02_assess"
    );
    let cancelled = app
        .cancel(&run, RunningSteps::StopRunningSteps, "scenario end")
        .await;
    assert!(
        matches!(&cancelled, CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    match app.wait(&run, END_BOUND).await {
        Err(WaitError::NotCompleted(_)) => {}
        other => panic!("R7 wait after cancel: {other:?}"),
    }
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    app_changed.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

async fn changed_outcome_quarantines(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "ver02_outcome_unread")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(claim_flow::definitions(mode, Build::ClaimFirst), &url)
        .expect("the first producer");
    let w1 = scenario
        .workers
        .start(
            Selection {
                program: Program::ClaimFlow,
                mode,
                build: Build::ClaimFirst,
            },
            "build1",
            &[],
        )
        .expect("the build1 worker starts");
    let w1_pid = scenario.workers.pid(w1);
    let _w1_id = live_worker_id(&app, w1_pid).await;
    let call = claim_flow::claim_flow_call(
        mode,
        Build::ClaimFirst,
        Claim {
            claim_id: "R7".to_owned(),
        },
    );
    let started = when_range_open(async || app.start(call.clone()).await).await;
    let run = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("start claim R7: {other:?}"),
    };
    wait_suspended_in(
        &app,
        &run,
        StepKind::WaitForFirst,
        "R7 waiting for its decision",
    )
    .await;
    wait_body_keys(&url, "assess", &["R7"], 1).await;
    let _exit = scenario.workers.get(w1).terminate().expect("build 1 stops");
    let w2 = scenario
        .workers
        .start(
            Selection {
                program: Program::ClaimFlow,
                mode,
                build: Build::ClaimChangedOutput,
            },
            "build6",
            &[],
        )
        .expect("the build6 worker starts");
    let w2_pid = scenario.workers.pid(w2);
    let _w2_id = live_worker_id(&app, w2_pid).await;
    let sent = app
        .signal(
            &run,
            DECISION
                .with(Decision {
                    adjuster: "changed".to_owned(),
                })
                .match_key("R7"),
        )
        .await;
    assert!(
        matches!(&sent, SignalOutcome::Signaled(_)),
        "signal to R7: {sent:?}"
    );
    let held = wait_quarantined(
        &app,
        &run,
        "R7 quarantined by the changed stored outcome type",
    )
    .await;
    assert_eq!(held.reason, QuarantineReason::RecordUnreadable, "{held:?}");
    assert!(held.detail.contains("ChangedDone"), "{}", held.detail);
    assert!(held.detail.contains("extra"), "{}", held.detail);
    let cancelled = app
        .cancel(&run, RunningSteps::StopRunningSteps, "scenario end")
        .await;
    assert!(
        matches!(&cancelled, CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    match app.wait(&run, END_BOUND).await {
        Err(WaitError::NotCompleted(_)) => {}
        other => panic!("R7 wait after cancel: {other:?}"),
    }
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario,
    [Isolated => ver_02_isolated, SharedAsync => ver_02_shared_async]
);

async fn cancel_quarantined(app: &horsies::Client, run: &body_guards::GuardRef, reason: &str) {
    let cancelled = app
        .cancel(run, RunningSteps::StopRunningSteps, reason)
        .await;
    assert!(
        matches!(&cancelled, CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    match app.wait(run, END_BOUND).await {
        Err(WaitError::NotCompleted(_)) => {}
        other => panic!("wait after cancel: {other:?}"),
    }
}

async fn body_guards_concurrent_flow(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "ver02_guards")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection {
        program: Program::BodyGuards,
        mode,
        build: Build::Standard,
    };
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(body_guards::definitions(mode), &url).expect("the app");
    let _worker = live_worker_id(&app, worker_pid).await;

    let started = when_range_open(async || {
        app.start(body_guards::concurrent_call(
            mode,
            GuardIn {
                label: "concurrent".to_owned(),
            },
        ))
        .await
    })
    .await;
    let concurrent = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("start concurrent: {other:?}"),
    };
    let status = wait_until(
        async || match app.state(&concurrent).await {
            Ok(state) => match state.state {
                WorkflowRunStatus::Quarantined(quarantined) => Some(quarantined),
                _ => None,
            },
            Err(_) => None,
        },
        Duration::from_secs(10),
        "the concurrent journal calls quarantined the run",
    )
    .await;
    let held = status.quarantine;
    assert_eq!(
        held.reason,
        QuarantineReason::WorkflowCodeRaised,
        "concurrent quarantine: {held:?}"
    );
    // guarantee: D38p
    assert!(
        held.detail.to_lowercase().contains("another context call"),
        "{}",
        held.detail
    );
    cancel_quarantined(&app, &concurrent, "scenario end concurrent").await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    body_guards_concurrent_flow,
    [
        Isolated => ver_02_body_guards_concurrent_isolated,
    ]
);

async fn body_guards_swallowed_suspend_flow(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "ver02_swallow")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection {
        program: Program::BodyGuards,
        mode,
        build: Build::Standard,
    };
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(body_guards::definitions(mode), &url).expect("the app");
    let _worker = live_worker_id(&app, worker_pid).await;

    let started = when_range_open(async || {
        app.start(body_guards::swallow_call(
            mode,
            GuardIn {
                label: "swallow".to_owned(),
            },
        ))
        .await
    })
    .await;
    let swallow = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("start swallow: {other:?}"),
    };
    let held = wait_quarantined(&app, &swallow, "the swallowed suspend quarantined the run").await;
    assert_eq!(
        held.reason,
        QuarantineReason::DurableSuspendSwallowed,
        "swallow quarantine: {held:?}"
    );
    cancel_quarantined(&app, &swallow, "scenario end swallow").await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    body_guards_swallowed_suspend_flow,
    [
        Isolated => ver_02_body_guards_swallowed_suspend_isolated,
        SharedAsync => ver_02_body_guards_swallowed_suspend_shared_async,
    ]
);

async fn undeclared_target_flow(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "ver02_guard_und")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection {
        program: Program::BodyGuards,
        mode,
        build: Build::Standard,
    };
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(body_guards::definitions(mode), &url).expect("the app");
    let _worker = live_worker_id(&app, worker_pid).await;

    let started = when_range_open(async || {
        app.start(body_guards::undeclared_call(
            mode,
            GuardIn {
                label: "undeclared".to_owned(),
            },
        ))
        .await
    })
    .await;
    let undeclared = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("start undeclared: {other:?}"),
    };
    let held = wait_quarantined(
        &app,
        &undeclared,
        "the undeclared step target quarantined the run",
    )
    .await;
    // guarantee: D65p
    assert_eq!(
        held.reason,
        QuarantineReason::StepNotInDefinitions,
        "undeclared quarantine: {held:?}"
    );
    assert!(held.detail.contains("ver02_guard_step"), "{}", held.detail);
    let steps = invariants::steps(&app, &undeclared).await;
    assert_eq!(steps, Vec::new(), "{steps:?}");
    let starts = ledger::body_starts(&url, Some("guard_step"))
        .await
        .expect("the guard_step body starts");
    assert_eq!(starts, Vec::new(), "{starts:?}");
    cancel_quarantined(&app, &undeclared, "scenario end undeclared").await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    undeclared_target_flow,
    [
        Isolated => ver_02_undeclared_target_isolated,
        SharedAsync => ver_02_undeclared_target_shared_async,
    ]
);

async fn ending_poison_flow(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "ver02_ending")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection {
        program: Program::EndingPoison,
        mode,
        build: Build::Standard,
    };
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(ending_poison::definitions(mode), &url).expect("the app");
    let _worker = live_worker_id(&app, worker_pid).await;
    let started = when_range_open(async || {
        app.start(ending_poison::poison_call(
            mode,
            PoisonLabel {
                label: ending_poison::LABEL.to_owned(),
            },
        ))
        .await
    })
    .await;
    let run = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("start ending poison: {other:?}"),
    };

    wait_until(
        async || {
            let starts = ledger::body_starts(&url, Some("ending_poison"))
                .await
                .expect("the ending_poison body starts");
            starts
                .iter()
                .any(|start| start.key == ending_poison::LABEL)
                .then_some(())
        },
        STEP_BOUND,
        "the ending poison inline step at its gate",
    )
    .await;
    let cancelled = app
        .cancel(
            &run,
            RunningSteps::LetRunningStepsFinish,
            "let the running step finish",
        )
        .await;
    assert!(
        matches!(&cancelled, CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    wait_until(
        async || match app.state(&run).await {
            Ok(state) => matches!(
                state.state,
                WorkflowRunStatus::Open(open) if open.code == WorkflowRunOpenCode::Ending
            )
            .then_some(()),
            Err(_) => None,
        },
        STEP_BOUND,
        "the cancelled run ENDING while its inline step runs",
    )
    .await;
    let refused_ending = app
        .signal(
            &run,
            ending_poison::ENDING_NOTE.with(ending_poison::EndingNote {
                text: "too-late".to_owned(),
            }),
        )
        .await;
    // guarantee: R14p
    assert!(
        matches!(
            &refused_ending,
            SignalOutcome::NotSignaled(horsies::SignalReason::SignalRefusedWorkflowRunEnding(_))
        ),
        "the ending run took the signal: {refused_ending:?}"
    );
    assert_eq!(
        ledger::body_starts(&url, Some("ending_hook"))
            .await
            .expect("the ending_hook body starts"),
        Vec::new(),
        "the run end hook started while the run was ending"
    );
    ledger::open_gate(&url, ending_poison::GATE)
        .await
        .expect("the ending poison gate opens");

    let status = wait_until(
        async || match app.state(&run).await {
            Ok(state) => match state.state {
                WorkflowRunStatus::Quarantined(quarantined)
                    if quarantined.code == WorkflowRunQuarantinedCode::QuarantinedWhileEnding =>
                {
                    Some(quarantined)
                }
                _ => None,
            },
            Err(_) => None,
        },
        STEP_BOUND,
        "the run quarantined while ending",
    )
    .await;
    // guarantee: R29p
    assert_eq!(
        status.quarantine.reason,
        QuarantineReason::WakeUpCrashLimitReached,
        "{status:?}"
    );
    // guarantee: R19p
    // guarantee: D66p
    assert_eq!(
        ledger::body_starts(&url, Some("ending_hook"))
            .await
            .expect("the ending_hook body starts"),
        Vec::new(),
        "the run end hook started while quarantined while ending"
    );
    // A hook that starts in the quarantine transaction is a task run at once, before any body starts.
    let held_hooks = app
        .ops()
        .list_runs(
            RunFilter::task_runs().name("ver02_ending_hook"),
            PageRequest::first(invariants::PAGE_SIZE),
        )
        .await
        .unwrap_or_else(|reason| panic!("list runs: {reason}"));
    // guarantee: R29p
    assert!(
        held_hooks.items.is_empty(),
        "end hook of the held run: {:?}",
        held_hooks.items
    );
    let unblocked = app
        .unblock(&run, &status.quarantine.id, "unblock the ending")
        .await;
    assert!(
        matches!(&unblocked, CommandOutcome::Applied { .. }),
        "{unblocked:?}"
    );
    let end = wait_for_end(&app, &run, STEP_BOUND).await;
    match &end {
        Err(WaitError::NotCompleted(not_completed)) => {
            assert_eq!(
                not_completed.reason.code(),
                ReasonCode::CancelledByOperator,
                "{end:?}"
            );
        }
        other => panic!("ending poison end: {other:?}"),
    }
    invariants::check_workflow_not_completed(
        &app,
        &run,
        RunEndKind::Cancelled,
        ReasonCode::CancelledByOperator,
    )
    .await;

    let starts = wait_until(
        async || {
            let starts = ledger::body_starts(&url, Some("ending_hook"))
                .await
                .expect("the ending_hook body starts");
            (!starts.is_empty()).then_some(starts)
        },
        STEP_BOUND,
        "the run end hook after the final end",
    )
    .await;
    let keys: Vec<String> = starts.into_iter().map(|start| start.key).collect();
    // guarantee: D66p
    assert_eq!(keys, vec![ending_poison::LABEL.to_owned()], "{keys:?}");
    let ended_at: Vec<_> = invariants::history(&app, &run)
        .await
        .into_iter()
        .filter(|row| matches!(row.event, WorkflowRunEvent::Ended { .. }))
        .map(|row| row.at)
        .collect();
    assert_eq!(ended_at.len(), 1, "{ended_at:?}");
    let hooks = match app.end_hooks(&run).await {
        Ok(EndHooksAnswer::Found(hooks)) => hooks,
        other => panic!("the end hooks: {other:?}"),
    };
    assert_eq!(hooks.len(), 1, "{hooks:?}");
    let hook_run = ending_poison::hook_ref(invariants::task_id(hooks[0].clone(), "the end hook"));
    wait_until(
        async || {
            let effects = ledger::effects(&url).await.expect("the ledger effects");
            effects
                .iter()
                .any(|effect| effect.effect == "ending_hook" && effect.key == ending_poison::LABEL)
                .then_some(())
        },
        STEP_BOUND,
        "the end hook effect after the final end",
    )
    .await;
    let hook_attempts = invariants::attempts(&app, &hook_run).await;
    // guarantee: R29p
    assert!(
        matches!(
            hook_attempts.as_slice(),
            [AttemptFacts::Ended(ended)] if ended.began_at.is_some_and(|began| began > ended_at[0])
        ),
        "{hook_attempts:?}, run ended at {:?}",
        ended_at[0]
    );
    invariants::check_effects_once(
        &url,
        &effect_set(&[("ending_hook", &[ending_poison::LABEL])]),
    )
    .await;
    let mut wanted = std::collections::BTreeMap::new();
    let _previous = wanted.insert(body_key("ending_poison", ending_poison::LABEL), 1);
    let _previous = wanted.insert(body_key("ending_hook", ending_poison::LABEL), 1);
    invariants::check_body_starts(&url, &wanted).await;
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    ending_poison_flow,
    [
        Isolated => ver_02_ending_poison_isolated,
        SharedAsync => ver_02_ending_poison_shared_async,
    ]
);

scenario_per_mode!(
    early_return,
    [Isolated => ver_02_early_return_isolated, SharedAsync => ver_02_early_return_shared_async]
);

scenario_per_mode!(
    changed_outcome_check_live,
    [Isolated => ver_02_changed_outcome_check_live_isolated, SharedAsync => ver_02_changed_outcome_check_live_shared_async]
);

scenario_per_mode!(
    changed_outcome_quarantines,
    [Isolated => ver_02_changed_outcome_unreadable_isolated, SharedAsync => ver_02_changed_outcome_unreadable_shared_async]
);

async fn unreadable_run_input(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "ver02_run_input")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(claim_flow::definitions(mode, Build::ClaimFirst), &url)
        .expect("the first producer");
    let first = Selection {
        program: Program::ClaimFlow,
        mode,
        build: Build::ClaimFirst,
    };
    let bad = Selection {
        program: Program::ClaimFlow,
        mode,
        build: Build::ClaimBadRunInput,
    };
    // Build 1 installs the schema and registers the version, then stops: the run is started while no worker runs.
    let w1 = scenario
        .workers
        .start(first, "build1", &[])
        .expect("build 1 starts");
    let w1_pid = scenario.workers.pid(w1);
    let _build1_id = live_worker_id(&app, w1_pid).await;
    let _exit = scenario.workers.get(w1).terminate().expect("build 1 stops");
    let call = claim_flow::claim_flow_call(
        mode,
        Build::ClaimFirst,
        Claim {
            claim_id: "R9".to_owned(),
        },
    );
    let run = match when_range_open(async || app.start(call.clone()).await).await {
        StartOutcome::Started(started) => started.run,
        other => panic!("start claim R9: {other:?}"),
    };
    let w9 = scenario
        .workers
        .start(bad, "build9", &[])
        .expect("the bad-input build starts");
    let w9_pid = scenario.workers.pid(w9);
    let _build9_id = live_worker_id(&app, w9_pid).await;
    let held = wait_quarantined(
        &app,
        &run,
        "R9 quarantined by the build that cannot read its input",
    )
    .await;
    // guarantee: D39p
    assert_eq!(held.reason, QuarantineReason::RecordUnreadable, "{held:?}");
    // guarantee: D39p
    assert!(invariants::steps(&app, &run).await.is_empty(), "{held:?}");
    let intake_starts = ledger::body_starts(&url, Some("intake"))
        .await
        .expect("the body starts");
    // guarantee: D39p
    assert!(intake_starts.is_empty(), "{intake_starts:?}");

    let _exit = scenario.workers.get(w9).terminate().expect("build 9 stops");
    let again = scenario
        .workers
        .start(first, "build1-again", &[])
        .expect("build 1 starts again");
    let again_pid = scenario.workers.pid(again);
    let _again_id = live_worker_id(&app, again_pid).await;
    let unblocked = app
        .unblock(&run, &held.id, "a build that reads the input")
        .await;
    assert!(
        matches!(&unblocked, CommandOutcome::Applied { .. }),
        "{unblocked:?}"
    );
    wait_suspended_in(
        &app,
        &run,
        StepKind::WaitForFirst,
        "R9 waiting for its decision",
    )
    .await;
    let sent = app
        .signal(
            &run,
            DECISION
                .with(Decision {
                    adjuster: "reread".to_owned(),
                })
                .match_key("R9"),
        )
        .await;
    assert!(matches!(&sent, SignalOutcome::Signaled(_)), "{sent:?}");
    let end = wait_for_end(&app, &run, END_BOUND).await;
    let expected = Paid {
        claim_id: "R9".to_owned(),
        adjuster: "reread".to_owned(),
    };
    match end {
        Ok(paid) => {
            // guarantee: D39p
            assert_eq!(paid, expected)
        }
        Err(failure) => panic!("R9 end: {failure}"),
    }
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    unreadable_run_input,
    [
        Isolated => ver_02_an_unreadable_run_input_quarantines_a_durable_run_isolated,
        SharedAsync => ver_02_an_unreadable_run_input_quarantines_a_durable_run_shared_async,
    ]
);

async fn compatible_output(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "ver02_compatible")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(claim_flow::definitions(mode, Build::ClaimFirst), &url)
        .expect("the first producer");
    let w1 = scenario
        .workers
        .start(
            Selection {
                program: Program::ClaimFlow,
                mode,
                build: Build::ClaimFirst,
            },
            "build1",
            &[],
        )
        .expect("build 1 starts");
    let w1_pid = scenario.workers.pid(w1);
    let _build1_id = live_worker_id(&app, w1_pid).await;
    let call = claim_flow::claim_flow_call(
        mode,
        Build::ClaimFirst,
        Claim {
            claim_id: "R8".to_owned(),
        },
    );
    let run = match when_range_open(async || app.start(call.clone()).await).await {
        StartOutcome::Started(started) => started.run,
        other => panic!("start claim R8: {other:?}"),
    };
    wait_suspended_in(
        &app,
        &run,
        StepKind::WaitForFirst,
        "R8 waiting for its decision",
    )
    .await;
    wait_body_keys(&url, "assess", &["R8"], 1).await;
    let _exit = scenario.workers.get(w1).terminate().expect("build 1 stops");
    let w7 = scenario
        .workers
        .start(
            Selection {
                program: Program::ClaimFlow,
                mode,
                build: Build::ClaimCompatibleOutput,
            },
            "build7",
            &[],
        )
        .expect("the compatible build starts");
    let w7_pid = scenario.workers.pid(w7);
    let _build7_id = live_worker_id(&app, w7_pid).await;
    let sent = app
        .signal(
            &run,
            DECISION
                .with(Decision {
                    adjuster: "compat".to_owned(),
                })
                .match_key("R8"),
        )
        .await;
    assert!(matches!(&sent, SignalOutcome::Signaled(_)), "{sent:?}");
    let expected = Paid {
        claim_id: "R8".to_owned(),
        adjuster: "compat".to_owned(),
    };
    let end = wait_for_end(&app, &run, END_BOUND).await;
    // guarantee: D39p
    assert!(matches!(&end, Ok(paid) if *paid == expected), "{end:?}");
    let notes: Vec<String> = ledger::effects(&url)
        .await
        .expect("the effects")
        .into_iter()
        .filter(|effect| effect.effect == "assess_note")
        .map(|effect| effect.key)
        .collect();
    // guarantee: D39p
    assert_eq!(notes, vec![format!("R8|{}", claim_flow::DEFAULT_NOTE)]);
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    compatible_output,
    [
        Isolated => ver_02_a_compatible_output_change_decodes_in_the_new_type_isolated,
        SharedAsync => ver_02_a_compatible_output_change_decodes_in_the_new_type_shared_async,
    ]
);

async fn unreadable_step_input(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "ver02_step_input")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(claim_flow::definitions(mode, Build::ClaimFirst), &url)
        .expect("the first producer");
    let w1 = scenario
        .workers
        .start(
            Selection {
                program: Program::ClaimFlow,
                mode,
                build: Build::ClaimFirst,
            },
            "build1",
            &[],
        )
        .expect("build 1 starts");
    let w1_pid = scenario.workers.pid(w1);
    let _build1_id = live_worker_id(&app, w1_pid).await;
    let paused = app
        .queues()
        .pause(INTAKE_QUEUE_NAME, "hold S1 before the intake claim")
        .await;
    assert!(
        matches!(&paused, CommandOutcome::Applied { .. }),
        "{paused:?}"
    );
    let call = claim_flow::claim_flow_call(
        mode,
        Build::ClaimFirst,
        Claim {
            claim_id: "S1".to_owned(),
        },
    );
    let run = match when_range_open(async || app.start(call.clone()).await).await {
        StartOutcome::Started(started) => started.run,
        other => panic!("start claim S1: {other:?}"),
    };
    wait_suspended_in(&app, &run, StepKind::Task, "S1 waiting in front of intake").await;
    let _exit = scenario.workers.get(w1).terminate().expect("build 1 stops");
    let w8 = scenario
        .workers
        .start(
            Selection {
                program: Program::ClaimFlow,
                mode,
                build: Build::ClaimBadStepInput,
            },
            "build8",
            &[],
        )
        .expect("the bad step input build starts");
    let w8_pid = scenario.workers.pid(w8);
    let _build8_id = live_worker_id(&app, w8_pid).await;
    let resumed = app
        .queues()
        .resume(INTAKE_QUEUE_NAME, "let build 8 claim S1")
        .await;
    assert!(
        matches!(&resumed, CommandOutcome::Applied { .. }),
        "{resumed:?}"
    );
    let refs = task_run_refs(&app, &run, &[1], claim_flow::intake_ref).await;
    wait_until(
        async || {
            let made = invariants::attempts(&app, &refs[0]).await;
            matches!(made.first(), Some(AttemptFacts::Ended(_))).then_some(())
        },
        STEP_BOUND,
        "the intake attempt ended on build 8",
    )
    .await;
    let attempts = invariants::attempts(&app, &refs[0]).await;
    // guarantee: B07
    assert!(
        matches!(
            attempts.as_slice(),
            [AttemptFacts::Ended(ended)]
                if matches!(&ended.end, AttemptEnd::EndedByHorsies { code, .. } if *code == AttemptEndCode::BuiltIn(BuiltInCode::StoredInputUnreadable))
        ),
        "end for an unreadable step input: {attempts:?}"
    );
    let starts = ledger::body_starts(&url, Some("intake"))
        .await
        .expect("the body starts");
    assert!(starts.is_empty(), "{starts:?}");

    // Build 1 reads the failed outcome of the step: it has the wake-up that build 8 could not run.
    let _exit = scenario.workers.get(w8).terminate().expect("build 8 stops");
    let again = scenario
        .workers
        .start(
            Selection {
                program: Program::ClaimFlow,
                mode,
                build: Build::ClaimFirst,
            },
            "build1-again",
            &[],
        )
        .expect("build 1 starts again");
    let again_pid = scenario.workers.pid(again);
    let _again_id = live_worker_id(&app, again_pid).await;
    let end = app.wait(&run, END_BOUND).await;
    // guarantee: B07
    assert!(
        matches!(
            &end,
            Err(WaitError::NotCompleted(not_completed))
                if matches!(
                    &not_completed.reason,
                    DurableRunEndReason::FailedOutcomeReturned(returned) if matches!(
                        &returned.cause,
                        ReturnedOutcome::FailedOutcome(cause) if cause.code == ReasonCode::StoredInputUnreadable
                    )
                )
        ),
        "end for an unreadable step input: {end:?}"
    );
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    unreadable_step_input,
    [
        Isolated => ver_02_a_step_input_that_a_newer_build_cannot_decode_ends_the_run_isolated,
        SharedAsync => ver_02_a_step_input_that_a_newer_build_cannot_decode_ends_the_run_shared_async,
    ]
);

async fn paused_quarantine(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "ver02_paused")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection {
        program: Program::EndingPoison,
        mode,
        build: Build::Standard,
    };
    let w1 = scenario
        .workers
        .start(selection, "build1", &[])
        .expect("build 1 starts");
    let w1_pid = scenario.workers.pid(w1);
    let app = producer(ending_poison::definitions(mode), &url).expect("the app");
    let _build1_id = live_worker_id(&app, w1_pid).await;
    let call = ending_poison::poison_call(
        mode,
        PoisonLabel {
            label: "paused".to_owned(),
        },
    );
    let run = match when_range_open(async || app.start(call.clone()).await).await {
        StartOutcome::Started(started) => started.run,
        other => panic!("start paused poison: {other:?}"),
    };
    // The inline step stands at its gate, so the wake-up is open when the pause is applied.
    wait_body_keys(&url, "ending_poison", &["paused"], 1).await;
    let paused = app.pause(&run, "pause before the inline crash").await;
    assert!(
        matches!(&paused, CommandOutcome::Applied { .. }),
        "{paused:?}"
    );
    ledger::open_gate(&url, ending_poison::GATE)
        .await
        .expect("the gate opens");
    let held = wait_until(
        async || match app.state(&run).await {
            Ok(state) => match state.state {
                WorkflowRunStatus::QuarantinedWhilePaused(held) => Some(held),
                _ => None,
            },
            Err(_) => None,
        },
        STEP_BOUND,
        "the paused run quarantined while paused",
    )
    .await;
    let _exit = scenario.workers.get(w1).terminate().expect("build 1 stops");
    let w2 = scenario
        .workers
        .start(selection, "build2", &[(ending_poison::FIX_VARIABLE, "1")])
        .expect("build 2 starts");
    let w2_pid = scenario.workers.pid(w2);
    let _build2_id = live_worker_id(&app, w2_pid).await;
    let unblocked = app
        .unblock(&run, &held.quarantine.id, "build 2 fixed")
        .await;
    assert!(
        matches!(&unblocked, CommandOutcome::Applied { .. }),
        "{unblocked:?}"
    );
    let state = app.state(&run).await;
    // guarantee: R41p
    assert!(
        matches!(&state, Ok(found) if matches!(&found.state, WorkflowRunStatus::Paused(paused) if paused.pause_reason == PauseReason::Operator)),
        "state after the unblock of a paused run: {state:?}"
    );
    // Waits of a paused run may still resolve, so wake-ups are allowed. New work is not: the inline step that
    // crashed must not start again. 2 s is many wake-ups of an idle worker.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let still = app.state(&run).await;
    assert!(
        matches!(&still, Ok(found) if matches!(&found.state, WorkflowRunStatus::Paused(_))),
        "{still:?}"
    );
    let starts = ledger::body_starts(&url, Some("ending_poison"))
        .await
        .expect("the body starts");
    // guarantee: R41p
    assert_eq!(starts.len(), 1, "{starts:?}");
    let resumed = app.resume(&run, "let the paused run finish").await;
    assert!(
        matches!(&resumed, CommandOutcome::Applied { .. }),
        "{resumed:?}"
    );
    let end = app.wait(&run, END_BOUND).await;
    assert!(matches!(&end, Err(WaitError::NotCompleted(_))), "{end:?}");
    wait_effect_keys(&url, "ending_hook", &["paused"]).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    paused_quarantine,
    [
        Isolated => ver_02_unblock_returns_a_run_quarantined_while_paused_to_paused_isolated,
        SharedAsync => ver_02_unblock_returns_a_run_quarantined_while_paused_to_paused_shared_async,
    ]
);

async fn unreported_run(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "ver02_unreported")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(claim_flow::definitions(mode, Build::ClaimFirst), &url)
        .expect("the first producer");
    let app_reordered = producer(claim_flow::definitions(mode, Build::ClaimReordered), &url)
        .expect("the reordered producer");
    let w1 = scenario
        .workers
        .start(
            Selection {
                program: Program::ClaimFlow,
                mode,
                build: Build::ClaimFirst,
            },
            "build1",
            &[],
        )
        .expect("build 1 starts");
    let w1_pid = scenario.workers.pid(w1);
    let _build1_id = live_worker_id(&app, w1_pid).await;
    let start = async |claim: &str| {
        let call = claim_flow::claim_flow_call(
            mode,
            Build::ClaimFirst,
            Claim {
                claim_id: claim.to_owned(),
            },
        );
        match when_range_open(async || app.start(call.clone()).await).await {
            StartOutcome::Started(started) => started.run,
            other => panic!("start claim {claim}: {other:?}"),
        }
    };
    // R1 is past steps 2 and 3, so replay_test reports it. R6 stands in front of intake: its journal ends at step 1.
    let reported = start(R1).await;
    wait_suspended_in(
        &app,
        &reported,
        StepKind::WaitForFirst,
        "R1 waiting for its decision",
    )
    .await;
    let paused = app
        .queues()
        .pause(INTAKE_QUEUE_NAME, "hold R6 in front of intake")
        .await;
    assert!(
        matches!(&paused, CommandOutcome::Applied { .. }),
        "{paused:?}"
    );
    let unreported = start("R6").await;
    wait_suspended_in(
        &app,
        &unreported,
        StepKind::Task,
        "R6 waiting for its intake step",
    )
    .await;
    match app_reordered.ops().replay_test(100).await {
        Ok(ReplayAnswer::ReplayFoundProblems { groups, .. }) => {
            // guarantee: C27p
            assert!(
                groups
                    .iter()
                    .all(|group| !group.runs.contains(unreported.id())),
                "{groups:?}"
            );
        }
        other => panic!("replay_test: {other:?}"),
    }
    let _exit = scenario.workers.get(w1).terminate().expect("build 1 stops");
    let w2 = scenario
        .workers
        .start(
            Selection {
                program: Program::ClaimFlow,
                mode,
                build: Build::ClaimReordered,
            },
            "build2",
            &[],
        )
        .expect("build 2 starts");
    let w2_pid = scenario.workers.pid(w2);
    let build2_id = live_worker_id(&app, w2_pid).await;
    let resumed = app
        .queues()
        .resume(INTAKE_QUEUE_NAME, "R6 may run on build 2")
        .await;
    assert!(
        matches!(&resumed, CommandOutcome::Applied { .. }),
        "{resumed:?}"
    );
    wait_suspended_in(
        &app,
        &unreported,
        StepKind::WaitForFirst,
        "R6 waiting on build 2",
    )
    .await;
    let sent = app
        .signal(
            &unreported,
            DECISION
                .with(Decision {
                    adjuster: "adjuster-R6".to_owned(),
                })
                .match_key("R6"),
        )
        .await;
    assert!(matches!(&sent, SignalOutcome::Signaled(_)), "{sent:?}");
    let expected = Paid {
        claim_id: "R6".to_owned(),
        adjuster: "adjuster-R6".to_owned(),
    };
    let end = wait_for_end(&app, &unreported, END_BOUND).await;
    assert!(matches!(&end, Ok(paid) if *paid == expected), "{end:?}");
    let history = invariants::history(&app, &unreported).await;
    // guarantee: C27p
    assert!(
        history
            .iter()
            .all(|row| !matches!(row.event, WorkflowRunEvent::Quarantined { .. })),
        "run that replay test did not report: {history:?}"
    );
    // guarantee: C27p
    assert!(
        history.iter().any(|row| matches!(
            &row.event,
            WorkflowRunEvent::WakeUpEnded { worker, .. } if *worker == build2_id
        )),
        "run that replay test did not report: {history:?}"
    );
    app.close().await;
    app_reordered.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    unreported_run,
    [
        Isolated => ver_02_a_run_that_replay_test_did_not_report_is_not_quarantined_isolated,
        SharedAsync => ver_02_a_run_that_replay_test_did_not_report_is_not_quarantined_shared_async,
    ]
);
