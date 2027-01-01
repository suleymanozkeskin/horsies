//! Scenario CTL-05: the claims desk, a paused durable run that keeps taking facts.

use perennial::{
    ChildProcessFacts, ChildProcessState, Client, CommandOutcome, HistoryRow, PauseReason,
    RunEndKind, RunId, RunningSteps, SignalDelivery, SignalOutcome, StartOutcome, StateChangeCause,
    StepFacts, StepKind, StepStateCode, WaitError, WorkerEntry, WorkerStateCode, WorkflowRef,
    WorkflowRunEvent, WorkflowRunState,
    sets::{DurableRunEndReason, WorkflowRunEndCancel, WorkflowRunEndDeadline},
};
use perennial_e2e::harness::{
    Scenario, live_worker_id, producer, wait_for_workers, wait_until, when_range_open,
};
use perennial_e2e::helpers::wait_for_end;
use perennial_e2e::invariants::{
    self, StepAddress, body_key, completed_text, effect_set, workflow_id,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::programs::claims_desk::{
    self as program, ClaimIn, ClaimRef, Evidence, Settled, VerifyRef,
};
use perennial_e2e::run_lock::{HeldRunLock, wait_for_step_at_rest};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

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

async fn wait_step(app: &Client, run: &ClaimRef, kind: StepKind, ended: bool, what: &str) {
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
    wanted: impl Fn(&WorkflowRunState) -> bool,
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
                WorkflowRunState::Paused(paused) if paused.pause_reason == PauseReason::Operator
            )
        },
        &format!("{label}: paused"),
    )
    .await;
}

async fn send_evidence(app: &Client, run: &ClaimRef, label: &str, match_key: &str, note: &str) {
    let sent = app
        .signal(
            run,
            program::EVIDENCE.with_match_key(
                Evidence {
                    note: note.to_owned(),
                },
                match_key,
            ),
        )
        .await;
    match sent {
        SignalOutcome::Signaled(_) => {}
        other => panic!("{label}: signal {other:?}"),
    }
}

async fn drive_claim_one(app: &Client, mode: Mode, cooperative: bool, url: &str) -> ClaimRef {
    let run = start_claim(app, mode, cooperative, url, "C1", C1_SLEEP_SECONDS, None).await;
    wait_step(app, &run, StepKind::Sleep, false, "C1: the sleep open").await;
    pause_run(app, &run, "C1").await;
    send_evidence(app, &run, "C1", "C1", "c1-evidence").await;
    ledger::open_gate(url, &program::gate_name("assess", "C1"))
        .await
        .expect("open assess C1 gate");
    ledger::open_gate(url, &program::gate_name("verify", "C1"))
        .await
        .expect("open verify C1 gate");
    wait_step(
        app,
        &run,
        StepKind::Sleep,
        true,
        "C1: the sleep ended while paused",
    )
    .await;
    wait_step(
        app,
        &run,
        StepKind::Task,
        true,
        "C1: the pending step ended while paused",
    )
    .await;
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
    // guarantee: R34p
    assert!(
        matches!(
            &child_state.state,
            WorkflowRunState::Paused(paused) if paused.pause_reason == PauseReason::Parent
        ),
        "C1: the child of a paused run: {child_state:?}"
    );
    let child_steps = step_facts(app, &run, StepKind::Child).await;
    // guarantee: R36p
    assert!(
        child_steps.len() == 1 && matches!(child_steps[0], StepFacts::Open(_)),
        "C1: child step while paused: {child_steps:?}"
    );
    let state = app
        .state(&run)
        .await
        .unwrap_or_else(|reason| panic!("C1: state: {reason}"));
    // guarantee: R37p
    assert!(
        matches!(
            &state.state,
            WorkflowRunState::Paused(paused) if paused.pause_reason == PauseReason::Operator
        ),
        "C1: {state:?}"
    );
    // guarantee: G20
    assert!(
        invariants::ledger_starts(url, Some("settle"))
            .await
            .is_empty(),
        "C1: settle started while paused"
    );
    match app.resume(&run, "C1: resume").await {
        CommandOutcome::Applied { .. } => {}
        other => panic!("C1: resume {other:?}"),
    }
    run
}

async fn drive_claim_two(app: &Client, mode: Mode, cooperative: bool, url: &str) -> ClaimRef {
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

async fn drive_claim_three(app: &Client, mode: Mode, cooperative: bool, url: &str) -> ClaimRef {
    let run = start_claim(app, mode, cooperative, url, "C3", SHORT_SLEEP_SECONDS, None).await;
    ledger::open_gate(url, &program::gate_name("assess", "C3"))
        .await
        .expect("open assess C3 gate");
    // The effect of the body and the end of its step are two writes: a cancel between them leaves the effect of a cancelled step.
    wait_step(app, &run, StepKind::Task, true, "C3: the assess step ended").await;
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
            WorkflowRunEvent::StateChanged { cause: found, .. } if *found == cause => Some(index),
            _ => None,
        })
        .collect();
    // guarantee: G6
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
    expected: &[(SignalDelivery, invariants::SignalResolution)],
) {
    invariants::check_signals_once(app, run, expected).await;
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
                .filter(|child| child.state == ChildProcessState::Draining && child.occupants > 0)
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
    invariants::check_workflow_end(&app, &c1, RunEndKind::Completed, &completed_text(&expected))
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
            && *step == settle_number
        {
            assert!(
                index > resumed_at,
                "C1: settle started at event {index}, before the resume at {resumed_at}"
            );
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
    check_signals_once(
        &app,
        &c1,
        &[(
            SignalDelivery::Buffered,
            invariants::SignalResolution::Consumed,
        )],
    )
    .await;
    check_signals_once(
        &app,
        &c2,
        &[(
            SignalDelivery::Delivered,
            invariants::SignalResolution::Consumed,
        )],
    )
    .await;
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
        let child_ref: VerifyRef = program::verify_ref(workflow_id(child_run, "verify child"));
        invariants::check_origin(
            &app,
            &child_ref,
            &perennial::Origin::SentByRun {
                run_id: RunId::Workflow(run.id().clone()),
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

fn evidence(label: &str) -> perennial::SignalCall<Evidence, std::convert::Infallible> {
    program::EVIDENCE.with_match_key(
        Evidence {
            note: label.to_owned(),
        },
        label,
    )
}

/// A claim that waits for its Evidence: no transaction of it needs the lock.
async fn waiting_claim(app: &Client, url: &str, label: &'static str) -> ClaimRef {
    let run = start_claim(
        app,
        Mode::SharedAsync,
        true,
        url,
        label,
        SHORT_SLEEP_SECONDS,
        None,
    )
    .await;
    let waiting = format!("{label}: the wait for Evidence");
    wait_for_step_at_rest(app, &run, StepKind::WaitForFirst, &waiting).await;
    run
}

/// Wait for the cancelled end of `run`; give its history.
async fn ended_by_the_cancel(app: &Client, run: &ClaimRef) -> Vec<HistoryRow> {
    let _end = wait_for_end(app, run, STEP_BOUND).await;
    invariants::check_workflow_not_completed(
        app,
        run,
        RunEndKind::Cancelled,
        perennial::ReasonCode::CancelledByOperator,
    )
    .await;
    invariants::history(app, run).await
}

fn signal_accepted_positions(events: &[HistoryRow]) -> Vec<usize> {
    events
        .iter()
        .enumerate()
        .filter(|(_, row)| matches!(row.event, WorkflowRunEvent::SignalAccepted { .. }))
        .map(|(index, _)| index)
        .collect()
}

/// A signal and a cancel of one run wait for its lock together. The signal that gets the lock first is accepted and
/// stands before the cancel in the history; the signal that gets it after the cancel is refused and leaves no event.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ctl_05_a_signal_and_a_cancel_are_ordered_by_the_run_lock() {
    let mut scenario = Scenario::start(WORKER, "ctl05_lock_order")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::ClaimsDesk, Mode::SharedAsync),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(Mode::SharedAsync, true), &url).expect("the app");
    let _worker = live_worker_id(&app, pid).await;

    // 1. The signal gets the lock first.
    let run = waiting_claim(&app, &url, "L1").await;
    let (accepted, cancelled) = HeldRunLock::take(&url, &run)
        .await
        .free_behind_both(
            app.signal(&run, evidence("L1")),
            app.cancel(&run, RunningSteps::StopRunningSteps, "L1"),
        )
        .await;
    assert!(
        matches!(cancelled, CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    // guarantee: R31p
    assert!(
        matches!(&accepted, SignalOutcome::Signaled(sent) if sent.delivery == SignalDelivery::Delivered),
        "the signal held the lock first: {accepted:?}"
    );
    let events = ended_by_the_cancel(&app, &run).await;
    let accepted_at = signal_accepted_positions(&events);
    let cancelled_at = cause_position(&events, StateChangeCause::EndingByOperatorCancel);
    // guarantee: R31p
    assert!(
        matches!(accepted_at.as_slice(), [at] if *at < cancelled_at),
        "the history shows the cancel before the signal that held the lock first: signal {accepted_at:?}, \
         cancel {cancelled_at}: {events:?}"
    );

    // 2. The cancel gets the lock first.
    let run = waiting_claim(&app, &url, "L2").await;
    let (cancelled, refused) = HeldRunLock::take(&url, &run)
        .await
        .free_behind_both(
            app.cancel(&run, RunningSteps::StopRunningSteps, "L2"),
            app.signal(&run, evidence("L2")),
        )
        .await;
    assert!(
        matches!(cancelled, CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    // guarantee: R31p
    assert!(
        matches!(
            &refused,
            SignalOutcome::NotSignaled(
                perennial::sets::SignalReason::SignalRefusedWorkflowRunEnding(_)
            )
        ),
        "the cancel held the lock first: {refused:?}"
    );
    let events = ended_by_the_cancel(&app, &run).await;
    // guarantee: R31p
    assert_eq!(
        signal_accepted_positions(&events),
        Vec::<usize>::new(),
        "a refused signal stands in the history: {events:?}"
    );
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ctl_01_a_cancel_with_no_open_attempt_ends_the_same_under_both_policies() {
    use perennial_e2e::harness::live_worker_id;
    use perennial_e2e::programs::claims_desk::{Done, Label};

    let mut scenario = Scenario::start(WORKER, "ctl01_no_attempt")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::ClaimsDesk, Mode::SharedAsync),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let app = producer(program::definitions(Mode::SharedAsync, true), &url).expect("the app");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let run_a = match when_range_open(async || {
        app.start(program::idle_wait_call(Label {
            label: "idle-a".to_owned(),
        }))
        .await
    })
    .await
    {
        StartOutcome::Started(started) => started.run,
        other => panic!("start idle-a: {other:?}"),
    };
    let run_b = match when_range_open(async || {
        app.start(program::idle_wait_call(Label {
            label: "idle-b".to_owned(),
        }))
        .await
    })
    .await
    {
        StartOutcome::Started(started) => started.run,
        other => panic!("start idle-b: {other:?}"),
    };
    for (run, name) in [(&run_a, "idle-a"), (&run_b, "idle-b")] {
        wait_until(
            async || {
                invariants::steps(&app, run)
                    .await
                    .iter()
                    .any(|step| {
                        step.kind() == StepKind::WaitForFirst && matches!(step, StepFacts::Open(_))
                    })
                    .then_some(())
            },
            STEP_BOUND,
            &format!("{name}: waiting for signal"),
        )
        .await;
        let steps = invariants::steps(&app, run).await;
        assert!(
            !steps.iter().any(|step| step.kind() == StepKind::Task),
            "{name}: {steps:?}"
        );
    }
    match app
        .cancel(&run_a, RunningSteps::StopRunningSteps, "stop policy")
        .await
    {
        CommandOutcome::Applied { .. } => {}
        other => panic!("cancel run_a: {other:?}"),
    }
    match app
        .cancel(
            &run_b,
            RunningSteps::LetRunningStepsFinish,
            "let finish policy",
        )
        .await
    {
        CommandOutcome::Applied { .. } => {}
        other => panic!("cancel run_b: {other:?}"),
    }
    for run in [&run_a, &run_b] {
        let _: Result<Done, _> = wait_for_end(&app, run, STEP_BOUND).await;
    }
    let state_a = app.state(&run_a).await.expect("the state of run a").state;
    let state_b = app.state(&run_b).await.expect("the state of run b").state;
    // guarantee: R31p
    assert_eq!(state_a.to_string(), state_b.to_string());
    for run in [&run_a, &run_b] {
        invariants::check_workflow_not_completed(
            &app,
            run,
            RunEndKind::Cancelled,
            perennial::ReasonCode::CancelledByOperator,
        )
        .await;
        let waits: Vec<_> = invariants::steps(&app, run)
            .await
            .into_iter()
            .filter(|step| step.kind() == StepKind::WaitForFirst)
            .collect();
        assert!(
            waits.len() == 1
                && matches!(&waits[0], StepFacts::Ended(ended) if ended.end == RunEndKind::Cancelled),
            "{waits:?}"
        );
    }
    let causes_a = invariants::state_causes(&app, &run_a).await;
    let causes_b = invariants::state_causes(&app, &run_b).await;
    // guarantee: R31p
    assert_eq!(causes_a, causes_b);
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ctl_05_a_run_quarantined_while_paused_can_be_failed() {
    use perennial::DurableFunction;
    use perennial_e2e::harness::live_worker_id;
    use perennial_e2e::programs::surface_reasons::{self as surface, label_of};

    // A paused run does not run its body, so only the engine can quarantine it then: here the wake-up that ran at the
    // pause loses its child process, on a worker whose crash limit is 1.
    let mut scenario = Scenario::start(WORKER, "ctl05_quar_paused")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::SurfaceReasonsCrashOne, Mode::SharedAsync),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let app = producer(surface::definitions(), &url).expect("the app");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let run = match when_range_open(async || {
        app.start(surface::SrPausePoison::call(label_of("qp")))
            .await
    })
    .await
    {
        StartOutcome::Started(started) => started.run,
        other => panic!("start sr_pause_poison: {other:?}"),
    };
    let wake_up = wait_until(
        async || {
            ledger::body_starts(&url, Some("sr_pause_kill"))
                .await
                .expect("the body starts")
                .into_iter()
                .find(|start| start.key == "qp")
        },
        STEP_BOUND,
        "qp: the inline step of the wake-up at its gate",
    )
    .await;
    match app.pause(&run, "pause before the crash").await {
        CommandOutcome::Applied { .. } => {}
        other => panic!("pause qp: {other:?}"),
    }
    let child = i32::try_from(wake_up.pid).expect("a process id");
    // SAFETY: `kill` takes a process id and a signal number and touches no memory of this process.
    let killed = unsafe { libc::kill(child, libc::SIGKILL) };
    assert_eq!(killed, 0, "kill of the wake-up child {child}");
    wait_state(
        &app,
        &run,
        |state| matches!(state, WorkflowRunState::QuarantinedWhilePaused(_)),
        "qp: quarantined while paused",
    )
    .await;
    let failed = app
        .fail(
            &run,
            RunningSteps::StopRunningSteps,
            "fail a run quarantined while paused",
        )
        .await;
    // guarantee: R42p
    assert!(
        matches!(failed, CommandOutcome::Applied { .. }),
        "fail qp: {failed:?}"
    );
    let _ = wait_for_end(&app, &run, STEP_BOUND).await;
    invariants::check_workflow_not_completed(
        &app,
        &run,
        RunEndKind::Failed,
        perennial::ReasonCode::FailedByOperator,
    )
    .await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ctl_05_a_change_wait_resolves_during_pause() {
    use perennial_e2e::harness::live_worker_id;
    use perennial_e2e::programs::claims_desk::{Done, Label};

    let mut scenario = Scenario::start(WORKER, "ctl05_wait_paused")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::ClaimsDesk, Mode::SharedAsync),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let app = producer(program::definitions(Mode::SharedAsync, true), &url).expect("the app");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let run = match when_range_open(async || {
        app.start(program::watch_call(Label {
            label: "cw".to_owned(),
        }))
        .await
    })
    .await
    {
        StartOutcome::Started(started) => started.run,
        other => panic!("start watch: {other:?}"),
    };
    wait_until(
        async || {
            invariants::steps(&app, &run)
                .await
                .iter()
                .any(|step| {
                    step.kind() == StepKind::WaitForFirst && matches!(step, StepFacts::Open(_))
                })
                .then_some(())
        },
        STEP_BOUND,
        "cw: waiting on change",
    )
    .await;
    wait_until(
        async || {
            invariants::ledger_starts(&url, Some("watch_task"))
                .await
                .iter()
                .any(|start| start.key == "cw")
                .then_some(())
        },
        STEP_BOUND,
        "cw: watch_task standing at its gate",
    )
    .await;
    match app.pause(&run, "pause during change wait").await {
        CommandOutcome::Applied { .. } => {}
        other => panic!("pause watch: {other:?}"),
    }
    wait_state(
        &app,
        &run,
        |status| {
            matches!(
                status,
                WorkflowRunState::Paused(paused) if paused.pause_reason == PauseReason::Operator
            )
        },
        "cw: paused",
    )
    .await;
    ledger::open_gate(&url, &program::gate_name("watch_task", "cw"))
        .await
        .expect("open watch_task gate");
    wait_until(
        async || {
            invariants::history(&app, &run)
                .await
                .iter()
                .any(|row| {
                    matches!(
                        &row.event,
                        WorkflowRunEvent::StepRecorded {
                            kind: StepKind::WaitForFirst,
                            state: StepStateCode::Succeeded,
                            ..
                        }
                    )
                })
                .then_some(())
        },
        STEP_BOUND,
        "cw: change wait succeeded during pause",
    )
    .await;
    match app.resume(&run, "resume after change wait").await {
        CommandOutcome::Applied { .. } => {}
        other => panic!("resume watch: {other:?}"),
    }
    match wait_for_end(&app, &run, STEP_BOUND).await {
        Ok(done) => assert_eq!(
            done,
            Done {
                stage: "watch_task".to_owned(),
                label: "cw".to_owned(),
            }
        ),
        Err(failure) => panic!("watch end: {failure}"),
    }
    let events = invariants::history(&app, &run).await;
    let paused_at = events
        .iter()
        .position(|row| {
            matches!(
                &row.event,
                WorkflowRunEvent::StateChanged {
                    cause: StateChangeCause::PausedByOperator,
                    ..
                }
            )
        })
        .expect("paused event");
    let resumed_at = events
        .iter()
        .position(|row| {
            matches!(
                &row.event,
                WorkflowRunEvent::StateChanged {
                    cause: StateChangeCause::ResumedByOperator,
                    ..
                }
            )
        })
        .expect("resumed event");
    let succeeded_at = events
        .iter()
        .position(|row| {
            matches!(
                &row.event,
                WorkflowRunEvent::StepRecorded {
                    kind: StepKind::WaitForFirst,
                    state: StepStateCode::Succeeded,
                    ..
                }
            )
        })
        .expect("wait_first succeeded event");
    // guarantee: R34p
    assert!(
        paused_at < succeeded_at && succeeded_at < resumed_at,
        "{paused_at}, {succeeded_at}, {resumed_at}"
    );
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ctl_05_a_new_work_call_of_a_running_wake_up_suspends_while_paused() {
    use perennial_e2e::harness::live_worker_id;
    use perennial_e2e::programs::claims_desk::{Done, Label};

    let mut scenario = Scenario::start(WORKER, "ctl05_work_paused")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::ClaimsDesk, Mode::SharedAsync),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let app = producer(program::definitions(Mode::SharedAsync, true), &url).expect("the app");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let run = match when_range_open(async || {
        app.start(program::inline_then_settle_call(Label {
            label: "nw".to_owned(),
        }))
        .await
    })
    .await
    {
        StartOutcome::Started(started) => started.run,
        other => panic!("start inline_then_settle: {other:?}"),
    };
    wait_until(
        async || {
            invariants::ledger_starts(&url, Some("inline_assess"))
                .await
                .iter()
                .any(|start| start.key == "nw")
                .then_some(())
        },
        STEP_BOUND,
        "nw: inline step standing at its gate",
    )
    .await;
    match app.pause(&run, "pause during inline step").await {
        CommandOutcome::Applied { .. } => {}
        other => panic!("pause inline_then_settle: {other:?}"),
    }
    wait_state(
        &app,
        &run,
        |status| {
            matches!(
                status,
                WorkflowRunState::Paused(paused) if paused.pause_reason == PauseReason::Operator
            )
        },
        "nw: paused",
    )
    .await;
    ledger::open_gate(&url, &program::gate_name("inline_assess", "nw"))
        .await
        .expect("open inline_assess gate");
    wait_until(
        async || {
            let events = invariants::history(&app, &run).await;
            let paused_at = events.iter().position(|row| {
                matches!(
                    &row.event,
                    WorkflowRunEvent::StateChanged {
                        cause: StateChangeCause::PausedByOperator,
                        ..
                    }
                )
            })?;
            events
                .iter()
                .skip(paused_at + 1)
                .any(|row| matches!(&row.event, WorkflowRunEvent::WakeUpEnded { .. }))
                .then_some(())
        },
        STEP_BOUND,
        "nw: wake-up ended while paused",
    )
    .await;
    let settle_starts = invariants::ledger_starts(&url, Some("settle")).await;
    // guarantee: R34p
    assert!(
        !settle_starts.iter().any(|start| start.key == "nw"),
        "nw: settle started while paused: {settle_starts:?}"
    );
    let events_before = invariants::history(&app, &run).await;
    // guarantee: R34p
    assert!(
        !events_before.iter().any(|row| matches!(
            &row.event,
            WorkflowRunEvent::StepRecorded {
                kind: StepKind::Task,
                state: StepStateCode::Started,
                ..
            }
        )),
        "{events_before:?}"
    );
    ledger::open_gate(&url, &program::gate_name("settle", "nw"))
        .await
        .expect("open settle gate");
    match app.resume(&run, "resume after suspended new work").await {
        CommandOutcome::Applied { .. } => {}
        other => panic!("resume inline_then_settle: {other:?}"),
    }
    match wait_for_end(&app, &run, STEP_BOUND).await {
        Ok(done) => assert_eq!(
            done,
            Done {
                stage: "settle".to_owned(),
                label: "nw".to_owned(),
            }
        ),
        Err(failure) => panic!("inline_then_settle end: {failure}"),
    }
    invariants::check_body_starts(
        &url,
        &BTreeMap::from([
            (body_key("inline_assess", "nw"), 1),
            (body_key("settle", "nw"), 1),
        ]),
    )
    .await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}
