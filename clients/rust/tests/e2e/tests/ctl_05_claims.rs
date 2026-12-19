//! Scenario CTL-05: the claims desk, a paused durable run that keeps taking facts.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use horsies::{
    ChildProcessFacts, ChildProcessState, Client, CommandOutcome, DurableRunEndReason, HistoryRow,
    PauseReason, RunEndKind, RunId, RunningSteps, SignalDelivery, SignalOutcome, StartOutcome,
    StateChangeCause, StepFacts, StepKind, StepStateCode, WaitError, WorkflowRef,
    WorkflowRunEndCancel, WorkflowRunEndDeadline, WorkflowRunEvent, WorkflowRunStatus,
    WorkerEntry, WorkerStateCode,
};
use horsies_e2e::harness::{Scenario, producer, wait_for_workers, wait_until, when_range_open};
use horsies_e2e::helpers::wait_for_end;
use horsies_e2e::invariants::{
    self, StepAddress, body_key, completed_text, effect_set, workflow_id,
};
use horsies_e2e::ledger;
use horsies_e2e::liveness::STEP_BOUND;
use horsies_e2e::programs::claims_desk::{
    self as program, ClaimIn, ClaimRef, Evidence, Settled, VerifyRef,
};
use horsies_e2e::selection::{Mode, Program, Selection};
use horsies_e2e::scenario_per_mode;

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const C1_SLEEP_SECONDS: u64 = 10;
const SHORT_SLEEP_SECONDS: u64 = 1;
const C2_DEADLINE: Duration = Duration::from_secs(25);

async fn step_facts(app: &Client, run: &ClaimRef, kind: StepKind) -> Vec<StepFacts> {
    invariants::steps(app, run)
        .await
        .into_iter()
        .filter(|step| step.kind() == kind)
        .collect()
}

async fn wait_step(
    app: &Client,
    run: &ClaimRef,
    kind: StepKind,
    ended: bool,
    what: &str,
) {
    wait_until(
        async || {
            let facts = step_facts(app, run, kind).await;
            let found = facts.iter().any(|step| {
                if ended {
                    matches!(step, StepFacts::Ended(_))
                } else {
                    matches!(step, StepFacts::Open(_))
                }
            });
            found.then_some(())
        },
        STEP_BOUND,
        what,
    )
    .await;
}

async fn wait_state<W: WorkflowRef>(
    app: &Client,
    run: &W,
    wanted: impl Fn(&WorkflowRunStatus) -> bool,
    what: &str,
) {
    wait_until(
        async || match app.state(run).await {
            Ok(state) => wanted(&state.state).then_some(()),
            Err(reason) => panic!("state of {}: {reason}", run.id()),
        },
        STEP_BOUND,
        what,
    )
    .await;
}

async fn start_claim(
    app: &Client,
    mode: Mode,
    cooperative: bool,
    url: &str,
    label: &'static str,
    sleep_seconds: u64,
    deadline: Option<Duration>,
) -> ClaimRef {
    ledger::open_gate(url, &program::gate_name("settle", label))
        .await
        .unwrap_or_else(|error| panic!("open settle gate {label}: {error}"));
    let started = when_range_open(async || {
        app.start(program::claim_call(
            mode,
            cooperative,
            ClaimIn {
                label: label.to_owned(),
                sleep_seconds,
            },
            deadline,
        ))
        .await
    })
    .await;
    let run = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("start claim {label}: {other:?}"),
    };
    wait_until(
        async || {
            let starts = invariants::ledger_starts(url, None).await;
            let standing: BTreeSet<String> = starts
                .iter()
                .filter(|start| start.key == label)
                .map(|start| start.body.clone())
                .collect();
            (standing.contains("assess") && standing.contains("verify")).then_some(())
        },
        STEP_BOUND,
        &format!("{label}: the assess body and the verify body standing"),
    )
    .await;
    run
}

async fn pause_run(app: &Client, run: &ClaimRef, label: &str) {
    match app.pause(run, &format!("{label}: pause")).await {
        CommandOutcome::Applied { .. } => {}
        other => panic!("{label}: pause {other:?}"),
    }
    wait_state(
        app,
        run,
        |state| {
            matches!(
                state,
                WorkflowRunStatus::Paused(paused) if paused.pause_reason == PauseReason::Operator
            )
        },
        &format!("{label}: paused"),
    )
    .await;
}

async fn send_evidence(
    app: &Client,
    run: &ClaimRef,
    label: &str,
    match_key: &str,
    note: &str,
) {
    let sent = app
        .signal(
            run,
            program::EVIDENCE
                .with(Evidence {
                    note: note.to_owned(),
                })
                .match_key(match_key),
        )
        .await;
    match sent {
        SignalOutcome::Signaled(_) => {}
        other => panic!("{label}: signal {other:?}"),
    }
}

async fn drive_claim_one(
    app: &Client,
    mode: Mode,
    cooperative: bool,
    url: &str,
) -> ClaimRef {
    let run = start_claim(
        app,
        mode,
        cooperative,
        url,
        "C1",
        C1_SLEEP_SECONDS,
        None,
    )
    .await;
    wait_step(app, &run, StepKind::Sleep, false, "C1: the sleep open").await;
    pause_run(app, &run, "C1").await;
    send_evidence(app, &run, "C1", "C1", "c1-evidence").await;
    ledger::open_gate(url, &program::gate_name("assess", "C1"))
        .await
        .expect("open assess C1 gate");
    ledger::open_gate(url, &program::gate_name("verify", "C1"))
        .await
        .expect("open verify C1 gate");
    wait_step(app, &run, StepKind::Sleep, true, "C1: the sleep ended while paused").await;
    wait_step(app, &run, StepKind::Task, true, "C1: the pending step ended while paused").await;
    let child_run = wait_until(
        async || invariants::step_run_id(app, &run, StepAddress::Number(2)).await,
        STEP_BOUND,
        "C1: verify child run",
    )
    .await;
    let child = program::verify_ref(workflow_id(child_run, "C1 verify"));
    let child_state = app
        .state(&child)
        .await
        .unwrap_or_else(|reason| panic!("C1: child state: {reason}"));
    assert!(
        matches!(
            &child_state.state,
            WorkflowRunStatus::Paused(paused) if paused.pause_reason == PauseReason::Parent
        ),
        "C1: the child of a paused run: {child_state:?}"
    );
    let child_steps = step_facts(app, &run, StepKind::Child).await;
    assert!(
        child_steps.len() == 1 && matches!(child_steps[0], StepFacts::Open(_)),
        "C1: child step while paused: {child_steps:?}"
    );
    let state = app
        .state(&run)
        .await
        .unwrap_or_else(|reason| panic!("C1: state: {reason}"));
    assert!(
        matches!(
            &state.state,
            WorkflowRunStatus::Paused(paused) if paused.pause_reason == PauseReason::Operator
        ),
        "C1: {state:?}"
    );
    assert!(
        invariants::ledger_starts(url, Some("settle")).await.is_empty(),
        "C1: settle started while paused"
    );
    match app.resume(&run, "C1: resume").await {
        CommandOutcome::Applied { .. } => {}
        other => panic!("C1: resume {other:?}"),
    }
    run
}

async fn drive_claim_two(
    app: &Client,
    mode: Mode,
    cooperative: bool,
    url: &str,
) -> ClaimRef {
    let run = start_claim(
        app,
        mode,
        cooperative,
        url,
        "C2",
        SHORT_SLEEP_SECONDS,
        Some(C2_DEADLINE),
    )
    .await;
    ledger::open_gate(url, &program::gate_name("assess", "C2"))
        .await
        .expect("open assess C2 gate");
    wait_step(
        app,
        &run,
        StepKind::WaitForFirst,
        false,
        "C2: the Evidence wait open",
    )
    .await;
    pause_run(app, &run, "C2").await;
    send_evidence(app, &run, "C2", "C2", "c2-evidence").await;
    wait_step(
        app,
        &run,
        StepKind::WaitForFirst,
        true,
        "C2: the Evidence wait ended while paused",
    )
    .await;
    run
}

async fn drive_claim_three(
    app: &Client,
    mode: Mode,
    cooperative: bool,
    url: &str,
) -> ClaimRef {
    let run = start_claim(
        app,
        mode,
        cooperative,
        url,
        "C3",
        SHORT_SLEEP_SECONDS,
        None,
    )
    .await;
    ledger::open_gate(url, &program::gate_name("assess", "C3"))
        .await
        .expect("open assess C3 gate");
    wait_step(
        app,
        &run,
        StepKind::WaitForFirst,
        false,
        "C3: the Evidence wait open",
    )
    .await;
    pause_run(app, &run, "C3").await;
    match app
        .cancel(&run, RunningSteps::StopRunningSteps, "C3: cancel")
        .await
    {
        CommandOutcome::Applied { .. } => {}
        other => panic!("C3: cancel {other:?}"),
    }
    run
}

fn cause_position(events: &[HistoryRow], cause: StateChangeCause) -> usize {
    let found: Vec<usize> = events
        .iter()
        .enumerate()
        .filter_map(|(index, row)| match &row.event {
            WorkflowRunEvent::StateChanged { cause: found, .. } if *found == cause => {
                Some(index)
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        found.len(),
        1,
        "StateChanged {cause:?}: {} events",
        found.len()
    );
    found[0]
}

fn signal_consumed_positions(events: &[HistoryRow]) -> Vec<usize> {
    events
        .iter()
        .enumerate()
        .filter_map(|(index, row)| match &row.event {
            WorkflowRunEvent::SignalConsumed { .. } => Some(index),
            _ => None,
        })
        .collect()
}

async fn check_signals_once<W: WorkflowRef>(
    app: &Client,
    run: &W,
    expected: &[SignalDelivery],
) {
    let events = invariants::history(app, run).await;
    let accepted: Vec<SignalDelivery> = events
        .iter()
        .filter_map(|row| match &row.event {
            WorkflowRunEvent::SignalAccepted { delivery, .. } => Some(*delivery),
            _ => None,
        })
        .collect();
    assert_eq!(
        accepted, expected,
        "{}: accepted {accepted:?}, expected {expected:?}",
        run.id()
    );
    let consumed: Vec<u32> = events
        .iter()
        .filter_map(|row| match &row.event {
            WorkflowRunEvent::SignalConsumed { step, .. } => Some(*step),
            _ => None,
        })
        .collect();
    let left = events
        .iter()
        .filter(|row| matches!(row.event, WorkflowRunEvent::SignalNotConsumedAtEnd { .. }))
        .count();
    assert_eq!(
        consumed.len() + left,
        accepted.len(),
        "{}: {} consumed + {left} left of {accepted:?}",
        run.id(),
        consumed.len()
    );
    let distinct: BTreeSet<u32> = consumed.iter().copied().collect();
    assert_eq!(
        distinct.len(),
        consumed.len(),
        "{}: one step consumed two signals: {consumed:?}",
        run.id()
    );
}

async fn draining_children(app: &Client) -> Vec<ChildProcessFacts> {
    let health = app
        .ops()
        .health()
        .await
        .unwrap_or_else(|reason| panic!("health: {reason}"));
    health
        .workers
        .into_iter()
        .flat_map(|entry| match entry {
            WorkerEntry::Reported(facts) if facts.state == WorkerStateCode::Live => facts
                .child_processes
                .into_iter()
                .filter(|child| {
                    child.state == ChildProcessState::Draining && child.occupants > 0
                })
                .collect(),
            WorkerEntry::Reported(_) | WorkerEntry::WithoutSnapshot { .. } => Vec::new(),
        })
        .collect()
}

async fn scenario(mode: Mode, cooperative: bool) {
    let label = match cooperative {
        true => "ctl05",
        false => "ctl05stub",
    };
    let mut scenario = Scenario::start(WORKER, label)
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selected = Selection::standard(
        if cooperative {
            Program::ClaimsDesk
        } else {
            Program::ClaimsStubborn
        },
        mode,
    );
    let _worker = scenario
        .workers
        .start(selected, "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(mode, cooperative), &url).expect("the app");
    wait_for_workers(&app, 1).await;

    let (c1, c2, c3) = tokio::join!(
        drive_claim_one(&app, mode, cooperative, &url),
        drive_claim_two(&app, mode, cooperative, &url),
        drive_claim_three(&app, mode, cooperative, &url),
    );
    let end_c1 = wait_for_end(&app, &c1, STEP_BOUND).await;
    let expected = Settled {
        label: "C1".to_owned(),
        evidence: "c1-evidence".to_owned(),
    };
    match end_c1 {
        Ok(actual) => assert_eq!(actual, expected, "C1 end"),
        Err(failure) => panic!("C1 end: {failure}"),
    }
    let _ = wait_for_end(&app, &c2, STEP_BOUND).await;
    let _ = wait_for_end(&app, &c3, STEP_BOUND).await;
    ledger::open_gate(&url, &program::gate_name("verify", "C2"))
        .await
        .expect("open verify C2 gate");
    ledger::open_gate(&url, &program::gate_name("verify", "C3"))
        .await
        .expect("open verify C3 gate");

    // outcome_everywhere.
    invariants::check_workflow_end(
        &app,
        &c1,
        RunEndKind::Completed,
        &completed_text(&expected),
    )
    .await;
    let _ = invariants::check_end_reads(
        &app,
        &c2,
        RunEndKind::DeadlinePassed,
        |waited| {
            matches!(
                waited,
                Err(WaitError::NotCompleted(not_completed))
                    if matches!(&not_completed.reason,
                        DurableRunEndReason::DeadlinePassed(passed)
                            if passed.code == WorkflowRunEndDeadline::WorkflowRunDeadlinePassed)
            )
        },
        "C2",
    )
    .await;
    let _ = invariants::check_end_reads(
        &app,
        &c3,
        RunEndKind::Cancelled,
        |waited| {
            matches!(
                waited,
                Err(WaitError::NotCompleted(not_completed))
                    if matches!(&not_completed.reason,
                        DurableRunEndReason::Cancelled(cancelled)
                            if cancelled.code == WorkflowRunEndCancel::CancelledByOperator)
            )
        },
        "C3",
    )
    .await;

    // C1 history: the facts are recorded between the pause and the resume; settle starts after the resume.
    let events = invariants::history(&app, &c1).await;
    let paused_at = cause_position(&events, StateChangeCause::PausedByOperator);
    let resumed_at = cause_position(&events, StateChangeCause::ResumedByOperator);
    let ended: Vec<usize> = events
        .iter()
        .enumerate()
        .filter_map(|(index, row)| match &row.event {
            WorkflowRunEvent::StepRecorded {
                kind: StepKind::Sleep,
                state: StepStateCode::Succeeded,
                ..
            } => Some(index),
            _ => None,
        })
        .collect();
    assert!(
        !ended.is_empty() && paused_at < ended[0] && ended[0] < resumed_at,
        "C1: sleep succeeded at {ended:?}, paused {paused_at}..{resumed_at}"
    );
    let settle_number = step_facts(&app, &c1, StepKind::Task)
        .await
        .iter()
        .map(StepFacts::number)
        .max()
        .expect("C1 has task steps");
    for (index, row) in events.iter().enumerate() {
        if let WorkflowRunEvent::StepRecorded {
            step,
            state: StepStateCode::Started,
            ..
        } = &row.event
        {
            if *step == settle_number {
                assert!(
                    index > resumed_at,
                    "C1: settle started at event {index}, before the resume at {resumed_at}"
                );
            }
        }
    }

    // C2 history: the signal is taken while paused; the deadline ends the paused run.
    let events = invariants::history(&app, &c2).await;
    let paused_at = cause_position(&events, StateChangeCause::PausedByOperator);
    let deadline_at = cause_position(&events, StateChangeCause::EndingByDeadline);
    let consumed: Vec<usize> = signal_consumed_positions(&events);
    assert_eq!(consumed.len(), 1, "C2: SignalConsumed events {consumed:?}");
    assert!(
        paused_at < consumed[0] && consumed[0] < deadline_at,
        "C2: paused {paused_at}, Evidence consumed {}, deadline {deadline_at}",
        consumed[0]
    );
    assert!(
        !invariants::state_causes(&app, &c2)
            .await
            .contains(&StateChangeCause::ResumedByOperator),
        "C2: a resume cause while it ended by deadline"
    );

    // C3 history: cancelled while paused, with its wait cancelled; no signal was taken.
    let events = invariants::history(&app, &c3).await;
    let paused_at = cause_position(&events, StateChangeCause::PausedByOperator);
    let cancel_at = cause_position(&events, StateChangeCause::EndingByOperatorCancel);
    assert!(
        paused_at < cancel_at,
        "C3: paused {paused_at}, cancel {cancel_at}"
    );
    assert!(
        signal_consumed_positions(&events).is_empty(),
        "C3: a signal was consumed"
    );
    let waits: Vec<&WorkflowRunEvent> = events
        .iter()
        .map(|row| &row.event)
        .filter(|event| {
            matches!(
                event,
                WorkflowRunEvent::StepRecorded {
                    kind: StepKind::WaitForFirst,
                    state: StepStateCode::Cancelled,
                    ..
                }
            )
        })
        .collect();
    assert_eq!(waits.len(), 1, "C3: the cancelled Evidence wait: {waits:?}");

    // The children of C2 and C3 end cancelled with their parent.
    for run in [&c2, &c3] {
        let child_run = wait_until(
            async || invariants::step_run_id(&app, run, StepAddress::Number(2)).await,
            STEP_BOUND,
            "the verify child run",
        )
        .await;
        let verify = program::verify_ref(workflow_id(child_run, "verify child"));
        let _ = invariants::check_end_reads(
            &app,
            &verify,
            RunEndKind::Cancelled,
            |waited| {
                matches!(
                    waited,
                    Err(WaitError::NotCompleted(not_completed))
                        if matches!(&not_completed.reason,
                            DurableRunEndReason::Cancelled(cancelled)
                                if cancelled.code == WorkflowRunEndCancel::CancelledByParent)
                )
            },
            "verify child",
        )
        .await;
    }

    // signals_once, effects_once, bodies_bounded, history_matches_effects, lineage, no_stuck_run.
    check_signals_once(&app, &c1, &[SignalDelivery::Buffered]).await;
    check_signals_once(&app, &c2, &[SignalDelivery::Delivered]).await;
    check_signals_once(&app, &c3, &[]).await;
    let all_keys = ["C1", "C2", "C3"];
    let c1_keys = ["C1"];
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("assess", &all_keys),
            ("verify", &c1_keys),
            ("settle", &c1_keys),
        ]),
    )
    .await;
    let mut starts: BTreeMap<invariants::BodyKey, usize> = BTreeMap::new();
    for stage in ["assess", "verify"] {
        for label in ["C1", "C2", "C3"] {
            let _previous = starts.insert(body_key(stage, label), 1);
        }
    }
    let _previous = starts.insert(body_key("settle", "C1"), 1);
    invariants::check_body_starts(&url, &starts).await;
    for (label, run) in [("C1", &c1), ("C2", &c2), ("C3", &c3)] {
        let tasks = step_facts(&app, run, StepKind::Task).await;
        let assess_number = tasks.first().expect("an assess step").number();
        invariants::check_completed_iff_effect(
            &app,
            &url,
            run,
            assess_number,
            program::assess_definition(),
            "assess",
            label,
        )
        .await;
        let _child = app
            .step(run, 2u32, program::verify_definition())
            .await
            .unwrap_or_else(|reason| panic!("{label}: verify node: {reason}"));
        let child_run = wait_until(
            async || invariants::step_run_id(&app, run, StepAddress::Number(2)).await,
            STEP_BOUND,
            "the verify child run",
        )
        .await;
        let child_ref: VerifyRef =
            program::verify_ref(workflow_id(child_run, "verify child"));
        invariants::check_origin(
            &app,
            &child_ref,
            &horsies::Origin::SentByRun {
                run: RunId::Workflow(run.id().clone()),
                step: Some(2),
            },
        )
        .await;
        invariants::check_completed_iff_effect(
            &app,
            &url,
            &child_ref,
            1u32,
            program::verify_step_definition(),
            "verify",
            label,
        )
        .await;
    }
    invariants::check_no_stuck_run(&app).await;

    // drain_ends: a child that closed retires after its last occupant.
    wait_until(
        async || draining_children(&app).await.is_empty().then_some(()),
        STEP_BOUND,
        "no child stays DRAINING with occupants after the run ends",
    )
    .await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

async fn scenario_cooperative(mode: Mode) {
    scenario(mode, true).await;
}

scenario_per_mode!(
    scenario_cooperative,
    [
        Isolated => ctl_05_a_paused_durable_run_takes_signals_timers_and_ends_but_starts_no_work_isolated,
        SharedAsync => ctl_05_a_paused_durable_run_takes_signals_timers_and_ends_but_starts_no_work_shared_async,
        SharedThread => ctl_05_a_paused_durable_run_takes_signals_timers_and_ends_but_starts_no_work_shared_thread,
    ]
);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ctl_05_bodies_that_ignore_their_stop_request_on_shared_async() {
    scenario(Mode::SharedAsync, false).await;
}
