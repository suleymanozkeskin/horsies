//! Scenario LIM-01: vendor API quotas.

use std::fmt::Debug;
use std::time::Duration;

use horsies::{
    AttemptEnd, BatchSendOutcome, BatchSendReason, BatchStartOutcome, BatchStartReason, Client,
    FeedEvent, GraphRunEndReason, KeyedSendOutcome, KeyedSendReason, LimitKey, LimitRole, Once,
    PageRequest, Reason, ReasonCode, RunEndKind, RunFilter, RunId, RunSummary, SendOutcome,
    SendReason, SignalOutcome, StartOutcome, StartReason, StepError, StepFacts, StepKind, StepRun,
    StepState, StepStateCode, TaskRunStatus, WaitAnswer, WaitError, WakeUpEndCode, WorkflowRef,
    WorkflowRunEvent,
};
use horsies_e2e::flt_helpers::start_run;
use horsies_e2e::harness::{Scenario, live_worker_id, producer, wait_until};
use horsies_e2e::invariants::{self, completed_text, effect_set};
use horsies_e2e::ledger;
use horsies_e2e::liveness::STEP_BOUND;
use horsies_e2e::mix;
use horsies_e2e::mix_helpers::wake_up_ends;
use horsies_e2e::mod_helpers::ended_attempt;
use horsies_e2e::obs_ver_helpers::{feed_since, watch_feed};
use horsies_e2e::programs::limits::{
    self as program, CallIn, CallRef, LIMIT_MAX_OPEN, LIMIT_NAME, OrchestrateIn, OrchestrateRef,
    RESUME, Refusals, Resume, SessionIn, SessionRef, VENDOR_GATE, VendorGraphRef,
};
use horsies_e2e::scenario_per_mode;
use horsies_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const DELAY: Duration = Duration::from_secs(3);
const RECOVERY_BOUND: Duration =
    Duration::from_secs(horsies_e2e::liveness::DEATH_SPAN.as_secs() + 60);

fn is_run_limit_full_send(outcome: &SendOutcome<CallRef>) -> bool {
    match outcome {
        SendOutcome::NotSent(SendReason::RunLimitFull(full)) => {
            full.limit == LIMIT_NAME && full.max_open == LIMIT_MAX_OPEN
        }
        SendOutcome::NotSent(_) | SendOutcome::Sent(_) | SendOutcome::MaybeSent(_) => false,
    }
}

fn is_run_limit_full_start(outcome: &StartOutcome<SessionRef>) -> bool {
    match outcome {
        StartOutcome::NotStarted(StartReason::RunLimitFull(full)) => {
            full.limit == LIMIT_NAME && full.max_open == LIMIT_MAX_OPEN
        }
        StartOutcome::NotStarted(_) | StartOutcome::Started(_) | StartOutcome::MaybeStarted(_) => {
            false
        }
    }
}

fn is_refused_call<T, E, N: Reason>(outcome: &Result<T, StepError<E, N>>) -> bool {
    match outcome {
        Err(StepError::NotCompleted(failure)) => {
            Reason::code(&failure.reason) == ReasonCode::RunLimitFull
        }
        Ok(_) | Err(StepError::Failed(_)) => false,
    }
}

async fn places_held(app: &Client) -> Vec<RunId> {
    let page = app
        .limits()
        .list_runs(
            LIMIT_NAME,
            LimitKey::All,
            Some(LimitRole::HoldsPlace),
            PageRequest::first(invariants::PAGE_SIZE),
        )
        .await
        .expect("limits().list_runs");
    page.items.iter().map(RunSummary::run).collect()
}

async fn wait_suspended_waiting<W: WorkflowRef>(app: &Client, run: &W) {
    wait_until(
        async || {
            let waiting = invariants::steps(app, run).await.iter().any(
                |step| matches!(step, StepFacts::Open(open) if open.kind == StepKind::WaitForFirst),
            );
            let wake_ups = wake_up_ends(&invariants::history(app, run).await);
            let suspended = wake_ups
                .last()
                .is_some_and(|(_, _, ended_how)| *ended_how == WakeUpEndCode::ReArmed);
            (waiting && suspended).then_some(())
        },
        STEP_BOUND,
        "the orchestrating run suspended at its Resume wait",
    )
    .await;
}

fn check_refused_state<T: Debug, E: Debug, N: Reason + Debug>(
    state: StepState<Result<T, StepError<E, N>>>,
    kind: StepKind,
) {
    // guarantee: R08p
    assert_eq!(state.facts.kind(), kind, "{:?}", state.facts);
    let ended = match &state.facts {
        StepFacts::Ended(ended) => ended,
        other => panic!("{other:?}"),
    };
    // guarantee: D20p
    assert!(
        matches!(ended.run, StepRun::StepHasNoRun),
        "{:?}",
        ended.run
    );
    // guarantee: G08p
    assert_eq!(ended.end, RunEndKind::Failed, "{ended:?}");
    match &state.outcome {
        Some(outcome) => {
            // guarantee: S1
            assert!(is_refused_call(outcome), "{outcome:?}");
            match outcome {
                Err(StepError::NotCompleted(failure)) => {
                    // guarantee: W10
                    assert!(
                        Reason::detail(&failure.reason)
                            .is_some_and(|detail| detail.contains(LIMIT_NAME)),
                        "{:?}",
                        failure.reason
                    )
                }
                Ok(_) | Err(StepError::Failed(_)) => panic!("{outcome:?}"),
            }
        }
        None => panic!("the refused step has no outcome"),
    }
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "lim01")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Limits, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let first_pid = scenario.workers.pid(first);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let killed_worker = live_worker_id(&app, first_pid).await;

    // S1: a batch that meets the limit on its second item writes nothing, not even the first item.
    let items = (0..3)
        .map(|n| {
            program::call_vendor_call(
                mode,
                CallIn {
                    r#ref: format!("batch-{n}"),
                    hold: false,
                },
            )
        })
        .collect();
    let batch = app.send_batch(items).await;
    match &batch {
        BatchSendOutcome::NotSent(BatchSendReason::BatchItemRunLimitFull(full)) => {
            // guarantee: S14
            assert_eq!(full.item, 1, "{full:?}");
            assert_eq!(full.limit, LIMIT_NAME, "{full:?}");
        }
        other => panic!("the batch: {other:?}"),
    }
    assert_eq!(
        places_held(&app).await,
        Vec::<RunId>::new(),
        "the refused batch holds a place"
    );

    // A start batch that meets the limit on its second item starts no item.
    let sessions = (0..2)
        .map(|n| {
            program::vendor_session_call(
                mode,
                SessionIn {
                    r#ref: format!("sb-{n}"),
                },
            )
        })
        .collect();
    match app.start_batch(sessions).await {
        BatchStartOutcome::NotStarted(BatchStartReason::BatchItemRunLimitFull(full)) => {
            // guarantee: S1
            assert_eq!(full.item, 1, "{full:?}");
            assert_eq!(full.limit, LIMIT_NAME, "{full:?}");
        }
        BatchStartOutcome::NotStarted(_)
        | BatchStartOutcome::BatchStarted(_)
        | BatchStartOutcome::MaybeBatchStarted(_) => {
            panic!("the start batch was not refused at its second item")
        }
    }
    assert_eq!(
        places_held(&app).await,
        Vec::<RunId>::new(),
        "the refused start batch holds a place"
    );

    // One run holds the only place at the gate.
    let sent = app
        .send(program::call_vendor_call(
            mode,
            CallIn {
                r#ref: "holder".to_owned(),
                hold: true,
            },
        ))
        .await;
    let holder = match sent {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("the holder send: {other:?}"),
    };
    let _holder_starts = mix::wait_body_starts(&url, "vendor", "holder", 1).await;
    let held = places_held(&app).await;
    assert_eq!(
        held,
        vec![RunId::Task(holder.id().clone())],
        "places held: {held:?}"
    );
    let limit_state = app.limits().state(LIMIT_NAME).await.expect("limit state");
    assert_eq!(limit_state.max_open, LIMIT_MAX_OPEN);

    // R08: the caller refusals, with the limit and its live bound. S1/D20: nothing is written.
    let refused_send = app
        .send(program::call_vendor_call(
            mode,
            CallIn {
                r#ref: "caller-send".to_owned(),
                hold: false,
            },
        ))
        .await;
    assert!(is_run_limit_full_send(&refused_send), "{refused_send:?}");
    let refused_start = app
        .start(program::vendor_session_call(
            mode,
            SessionIn {
                r#ref: "caller-start".to_owned(),
            },
        ))
        .await;
    assert!(is_run_limit_full_start(&refused_start), "{refused_start:?}");
    let delayed = app
        .send(
            program::call_vendor_call(
                mode,
                CallIn {
                    r#ref: "delayed".to_owned(),
                    hold: false,
                },
            )
            .delay(DELAY),
        )
        .await;
    let delayed_run = match delayed {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("the delayed send: {other:?}"),
    };

    // D20, G08: a durable that steps and runs a child, and a graph with a child node.
    let orchestrated = app
        .start(program::orchestrate_call(
            mode,
            OrchestrateIn {
                r#ref: "orch".to_owned(),
            },
        ))
        .await;
    let orchestrated_run = match orchestrated {
        StartOutcome::Started(started) => started.run,
        other => panic!("the orchestrated start: {other:?}"),
    };
    let graphed = app
        .start(program::vendor_graph_call(
            mode,
            SessionIn {
                r#ref: "graph".to_owned(),
            },
        ))
        .await;
    let graphed_run = match graphed {
        StartOutcome::Started(started) => started.run,
        other => panic!("the graph start: {other:?}"),
    };

    let graph_end = app.wait(&graphed_run, STEP_BOUND).await;
    match &graph_end {
        Err(WaitError::NotCompleted(failure)) => assert!(
            matches!(failure.reason, GraphRunEndReason::EndJoinNotMet(_)),
            "{:?}",
            failure.reason
        ),
        other => panic!(
            "the graph end: {}",
            invariants::wait_text::<VendorGraphRef>(other)
        ),
    }
    let delayed_end = app.wait(&delayed_run, STEP_BOUND).await;
    match &delayed_end {
        Err(WaitError::NotCompleted(failure)) => assert_eq!(
            Reason::code(&failure.reason),
            ReasonCode::RefusedByRunLimit,
            "the delayed end"
        ),
        other => panic!(
            "the delayed end: {}",
            invariants::wait_text::<CallRef>(other)
        ),
    }
    wait_suspended_waiting(&app, &orchestrated_run).await;
    assert_eq!(
        places_held(&app).await,
        vec![RunId::Task(holder.id().clone())],
        "a refused call took the place"
    );

    // The place frees; the worker dies while the orchestrating run waits; a fresh worker replays it.
    match ledger::open_gate(&url, VENDOR_GATE).await {
        Ok(()) => {}
        Err(error) => panic!("open vendor gate: {error}"),
    }
    let holder_end = app.wait(&holder, STEP_BOUND).await;
    match holder_end {
        Ok(WaitAnswer::Completed(value)) => assert_eq!(value, "holder"),
        other => panic!(
            "the holder end: {}",
            invariants::wait_text::<CallRef>(&other)
        ),
    }
    assert_eq!(
        places_held(&app).await,
        Vec::<RunId>::new(),
        "the place is still held after the holder ended"
    );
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
    let signaled = app
        .signal(
            &orchestrated_run,
            RESUME.with(Resume {
                note: "go".to_owned(),
            }),
        )
        .await;
    match signaled {
        SignalOutcome::Signaled(_) => {}
        other => panic!("the Resume signal: {other:?}"),
    }
    let expected = Refusals {
        step_code: "RUN_LIMIT_FULL".to_owned(),
        child_code: "RUN_LIMIT_FULL".to_owned(),
    };
    let end = match app.wait(&orchestrated_run, RECOVERY_BOUND).await {
        Ok(WaitAnswer::Completed(end)) => end,
        other => panic!(
            "the orchestrated run did not complete: {}",
            invariants::wait_text::<OrchestrateRef>(&other)
        ),
    };
    assert_eq!(end, expected);

    // outcome_everywhere.
    invariants::check_workflow_end(
        &app,
        &orchestrated_run,
        RunEndKind::Completed,
        &completed_text(&expected),
    )
    .await;
    let _waited = invariants::check_end_reads(
        &app,
        &graphed_run,
        RunEndKind::Failed,
        |waited| match waited {
            Err(WaitError::NotCompleted(failure)) => {
                matches!(failure.reason, GraphRunEndReason::EndJoinNotMet(_))
            }
            Ok(_) | Err(WaitError::Failed(_)) | Err(WaitError::NotRead(_)) => false,
        },
        "graph",
    )
    .await;
    let delayed_state = app
        .state(&delayed_run)
        .await
        .expect("the delayed run state");
    match delayed_state.state {
        TaskRunStatus::Ended(ended) => assert_eq!(ended.end, RunEndKind::Cancelled),
        other => panic!("delayed send: state {other:?}, expected ENDED CANCELLED"),
    }
    let step_state = app
        .step(&orchestrated_run, 1_u32, program::call_definition())
        .await
        .expect("step 1");
    check_refused_state(step_state, StepKind::Task);
    let step_state = app
        .step(&orchestrated_run, 2_u32, program::session_definition())
        .await
        .expect("step 2");
    check_refused_state(step_state, StepKind::Child);
    let node = app
        .step(
            &graphed_run,
            "session".to_owned(),
            program::session_definition(),
        )
        .await
        .expect("node session");
    let node_outcome = match &node.outcome {
        Some(outcome) => outcome,
        None => panic!("node session has no outcome"),
    };
    assert!(is_refused_call(node_outcome), "{node_outcome:?}");
    match &node.facts {
        StepFacts::Ended(ended) => {
            assert!(
                matches!(ended.run, StepRun::StepHasNoRun),
                "{:?}",
                ended.run
            );
        }
        other => panic!("node session facts: {other:?}"),
    }
    match node_outcome {
        Err(StepError::NotCompleted(failure)) => assert_eq!(
            Reason::detail(&failure.reason),
            Some("child workflow run limit is full (REFUSE)")
        ),
        other => panic!("node session outcome: {other:?}"),
    }

    // effects_once, bodies_bounded: only the holder ever ran a body.
    invariants::check_effects_once(&url, &effect_set(&[("vendor", &["holder"])])).await;
    let expected_starts = [(("vendor".to_owned(), "holder".to_owned()), 1usize)]
        .into_iter()
        .collect();
    invariants::check_body_starts(&url, &expected_starts).await;

    // history_matches_effects: the holder's one attempt completed and is the attempt that applied the effect.
    let attempts = invariants::attempts(&app, &holder).await;
    assert_eq!(attempts.len(), 1, "{attempts:?}");
    let attempt = ended_attempt(&attempts[0], "holder");
    assert!(
        matches!(attempt.end, AttemptEnd::Completed { .. }),
        "{attempt:?}"
    );
    let applied = ledger::effects(&url).await.expect("the ledger effects");
    let applied_attempts: Vec<u32> = applied.iter().map(|effect| effect.attempt).collect();
    assert_eq!(applied_attempts, vec![attempt.number]);

    // Nothing was written for a refused call.
    let not_completed = app
        .ops()
        .list_runs(
            RunFilter::ended_task_runs().ends(horsies::NOT_COMPLETED_ENDS),
            PageRequest::first(invariants::PAGE_SIZE),
        )
        .await
        .expect("not-completed task runs");
    let not_completed_runs: Vec<RunId> = not_completed.items.iter().map(RunSummary::run).collect();
    assert_eq!(
        not_completed_runs,
        vec![RunId::Task(delayed_run.id().clone())],
        "{:?}",
        not_completed.items
    );
    for (definition, wanted) in [
        (
            WorkflowFilter::Session,
            std::collections::BTreeSet::<String>::new(),
        ),
        (
            WorkflowFilter::Orchestrate,
            [orchestrated_run.id().to_string()].into_iter().collect(),
        ),
        (
            WorkflowFilter::Graph,
            [graphed_run.id().to_string()].into_iter().collect(),
        ),
    ] {
        let filter = match definition {
            WorkflowFilter::Session => {
                RunFilter::workflow_runs().definition(program::session_definition())
            }
            WorkflowFilter::Orchestrate => {
                RunFilter::workflow_runs().definition(program::orchestrate_definition())
            }
            WorkflowFilter::Graph => {
                RunFilter::workflow_runs().definition(program::vendor_graph_definition())
            }
        };
        let found = app
            .ops()
            .list_runs(filter, PageRequest::first(invariants::PAGE_SIZE))
            .await
            .expect("workflow runs");
        let got: std::collections::BTreeSet<String> = found
            .items
            .iter()
            .map(|item| RunSummary::run(item).to_string())
            .collect();
        assert_eq!(got, wanted, "{definition:?}: {:?}", found.items);
    }
    let refused_tasks = app
        .ops()
        .list_runs(
            RunFilter::ended_task_runs().ends(horsies::NOT_COMPLETED_ENDS).definition(program::call_definition()),
            PageRequest::first(invariants::PAGE_SIZE),
        )
        .await
        .expect("refused task runs");
    let refused_runs: Vec<RunId> = refused_tasks.items.iter().map(RunSummary::run).collect();
    assert_eq!(
        refused_runs,
        vec![RunId::Task(delayed_run.id().clone())],
        "{:?}",
        refused_tasks.items
    );

    // no_stuck_run, and the kill left no lost wake-up.
    invariants::check_no_stuck_run(&app).await;
    let _lost = invariants::check_lost_wake_ups_with(
        &app,
        &orchestrated_run,
        &killed_worker,
        invariants::LostWakeUpExpectation::allowing_no_loss(),
    )
    .await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

/// A call with the key of the run that holds the only place answers from the key, not from the full limit.
async fn key_before_limit() {
    let mode = Mode::SharedAsync;
    let mut scenario = Scenario::start(WORKER, "lim01_key")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Limits, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, worker_pid).await;

    let call = |reference: &str, hold: bool| {
        program::call_vendor_call(
            mode,
            CallIn {
                r#ref: reference.to_owned(),
                hold,
            },
        )
    };
    let key = || Once::keep("lim01-key-first", Duration::from_secs(60));
    let first = match app.send_keyed(call("holder-key", true), key()).await {
        KeyedSendOutcome::Sent(sent) => sent,
        other => panic!("the first keyed send: {other:?}"),
    };
    let _holder_starts = mix::wait_body_starts(&url, "vendor", "holder-key", 1).await;
    match app.send_keyed(call("holder-key", true), key()).await {
        KeyedSendOutcome::Sent(replay) => {
            // guarantee: R03p
            assert!(replay.already_sent, "{replay:?}");
            assert_eq!(replay.run.id(), first.run.id());
        }
        other => panic!("the replay at a full limit: {other:?}"),
    }
    match app.send_keyed(call("other-input", false), key()).await {
        KeyedSendOutcome::KeyConflict(conflict) => {
            // guarantee: R03p
            assert_eq!(conflict.run.id(), first.run.id());
        }
        other => panic!("another input with the key at a full limit: {other:?}"),
    }
    let refused = app
        .send_keyed(
            call("new-key", false),
            Once::keep("lim01-key-second", Duration::from_secs(60)),
        )
        .await;
    assert!(
        matches!(
            &refused,
            KeyedSendOutcome::NotSent(KeyedSendReason::RunLimitFull(full)) if full.limit == LIMIT_NAME
        ),
        "a new key at a full limit: {refused:?}"
    );
    ledger::open_gate(&url, VENDOR_GATE)
        .await
        .expect("open the gate");
    assert!(matches!(
        app.wait(&first.run, STEP_BOUND).await,
        Ok(WaitAnswer::Completed(_))
    ));
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lim_01_a_key_answers_before_the_run_limit() {
    key_before_limit().await;
}

#[derive(Debug)]
enum WorkflowFilter {
    Session,
    Orchestrate,
    Graph,
}

scenario_per_mode!(
    scenario,
    [
        Isolated => lim_01_isolated,
        SharedAsync => lim_01_shared_async,
    ]
);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lim_01_the_feed_holds_the_end_of_a_refused_task_step() {
    let mode = Mode::SharedAsync;
    let mut scenario = Scenario::start(WORKER, "lim01_refused_step")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Limits, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, worker_pid).await;
    let feed_start = watch_feed(&app, "refused_step").await;
    let run = start_run(&app, || {
        program::two_steps_call(
            mode,
            SessionIn {
                r#ref: "two".to_owned(),
            },
        )
    })
    .await;
    let _starts = mix::wait_body_starts(&url, "vendor", "two-first", 1).await;
    ledger::open_gate(&url, VENDOR_GATE)
        .await
        .expect("open the gate");
    let end = app.wait(&run, STEP_BOUND).await;
    assert!(
        matches!(&end, Ok(WaitAnswer::Completed(code)) if code == "RUN_LIMIT_FULL"),
        "{end:?}"
    );
    // Step 1 has a task run and step 2 has none; the later steps are the wait of the function.
    let recorded: Vec<(u32, StepKind, StepStateCode)> =
        feed_since(&app, "refused_step", &feed_start)
            .await
            .into_iter()
            .filter_map(|event| match event {
                FeedEvent::WorkflowRun(WorkflowRunEvent::StepRecorded {
                    run: of,
                    step,
                    kind,
                    state,
                    ..
                }) if &of == run.id() && step <= 2 => Some((step, kind, state)),
                _ => None,
            })
            .collect();
    // guarantee: E11p
    assert_eq!(
        recorded,
        vec![(2, StepKind::Task, StepStateCode::Failed)],
        "feed end of the refused step"
    );
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
