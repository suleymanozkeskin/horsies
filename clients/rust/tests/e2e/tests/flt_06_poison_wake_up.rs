//! Scenario FLT-06: a wake-up that kills its own child process until the crash limit quarantines its run.

use std::collections::BTreeMap;

use perennial::{
    ChildProcessExitKind, ChildProcessIncidentId, Client, CommandOutcome, ExecutionKind, FeedEvent,
    HistoryRow, IncidentSuspects, Quarantine, QuarantineId, QuarantineReason, Reason, ReasonCode,
    RunEndKind, StateChangeCause, WaitError, WakeUpEndCode, WorkerId, WorkflowRunEvent,
    WorkflowRunState,
};
use perennial_e2e::flt_helpers::{check_fresh_read, start_run, wait_body_starts};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until};
use perennial_e2e::helpers::wait_for_end;
use perennial_e2e::invariants::{self, Waited, body_key, completed_text, effect_set};
use perennial_e2e::ledger;
use perennial_e2e::liveness::{STEP_BOUND, WAKE_UP_CRASH_LIMIT};
use perennial_e2e::obs_ver_helpers::{feed_since, watch_feed};
use perennial_e2e::programs::poison_wake_up::{
    self as program, Done, Label, NEIGHBOUR_GATE, NEIGHBOUR_LABEL, POISON_LABEL, RunRef,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const SIGKILL_NUMBER: i32 = 9;
const CERTAIN_CULPRIT: WakeUpEndCode = WakeUpEndCode::CrashedAloneInFreshChildProcess;
const SHARED_CHILD_LOSS: WakeUpEndCode = WakeUpEndCode::LostWithSharedChildProcess;
const REUSED_CHILD_LOSS: WakeUpEndCode = WakeUpEndCode::LostInReusedChildProcess;

fn is_uncertain(code: WakeUpEndCode) -> bool {
    code == SHARED_CHILD_LOSS || code == REUSED_CHILD_LOSS
}

#[derive(Clone, Debug)]
struct Wake {
    ended_how: WakeUpEndCode,
    worker: WorkerId,
    exit_kind: Option<ChildProcessExitKind>,
    exit_value: Option<i32>,
}

/// The worker, the seat kind and the exit value of a child process incident, and the sorted ids of its suspects.
type Suspected = (WorkerId, ExecutionKind, Option<i32>, Vec<String>);

fn suspected_of(event: FeedEvent) -> Option<Suspected> {
    let FeedEvent::ChildProcessIncident {
        incident_id,
        worker,
        execution,
        exit_value,
        suspects: IncidentSuspects::Groups(groups),
        ..
    } = event
    else {
        return None;
    };
    assert_eq!(
        incident_id.to_string().parse::<ChildProcessIncidentId>(),
        Ok(incident_id),
        "the text of the id reads back"
    );
    let mut runs: Vec<String> = groups
        .iter()
        .flat_map(|group| group.runs.iter().map(ToString::to_string))
        .collect();
    runs.sort();
    Some((worker, execution, exit_value, runs))
}

async fn quarantine_of(app: &Client, run: &RunRef) -> Option<Quarantine> {
    let state = match app.state(run).await {
        Ok(state) => state,
        Err(reason) => panic!("state of {}: {reason}", run.id()),
    };
    match state.state {
        WorkflowRunState::Quarantined(quarantined) => Some(quarantined.quarantine),
        _ => None,
    }
}

async fn wake_ups(app: &Client, run: &RunRef) -> Vec<Wake> {
    invariants::history(app, run)
        .await
        .into_iter()
        .filter_map(|row| match row.event {
            WorkflowRunEvent::WakeUpEnded {
                ended_how,
                worker,
                exit_kind,
                exit_value,
                ..
            } => Some(Wake {
                ended_how,
                worker,
                exit_kind,
                exit_value,
            }),
            _ => None,
        })
        .collect()
}

/// The whole history records of the ended wake-ups, with their times.
fn wake_up_rows(rows: &[HistoryRow]) -> Vec<HistoryRow> {
    rows.iter()
        .filter(|row| matches!(row.event, WorkflowRunEvent::WakeUpEnded { .. }))
        .cloned()
        .collect()
}

fn waited_cancelled_by_operator(waited: &Waited<RunRef>) -> bool {
    match waited {
        Err(WaitError::NotCompleted(not_completed)) => {
            Reason::code(&not_completed.reason) == ReasonCode::CancelledByOperator
        }
        Ok(_) | Err(WaitError::Failed(_)) | Err(WaitError::NotRead(_)) => false,
    }
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "flt06")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::PoisonWakeUp, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let feed_start = watch_feed(&app, "flt06").await;

    let neighbour = start_run(&app, || {
        program::neighbour_call(
            mode,
            Label {
                label: NEIGHBOUR_LABEL.to_owned(),
            },
        )
    })
    .await;
    let _starts = wait_body_starts(&url, "neighbour", NEIGHBOUR_LABEL, 1).await;
    let poison = start_run(&app, || {
        program::poison_call(
            mode,
            Label {
                label: POISON_LABEL.to_owned(),
            },
        )
    })
    .await;
    let held = wait_until(
        async || quarantine_of(&app, &poison).await,
        STEP_BOUND,
        "the poison run quarantined",
    )
    .await;
    // guarantee: D60p
    assert_eq!(
        held.reason,
        QuarantineReason::WakeUpCrashLimitReached,
        "{held:?}"
    );

    let poison_events = invariants::history(&app, &poison).await;
    let poison_wake_ups = wake_ups(&app, &poison).await;
    let ends: Vec<WakeUpEndCode> = poison_wake_ups.iter().map(|wake| wake.ended_how).collect();
    let counted = ends.iter().filter(|code| **code == CERTAIN_CULPRIT).count();
    // guarantee: G19
    assert_eq!(
        counted, WAKE_UP_CRASH_LIMIT as usize,
        "wake-up ends {ends:?}"
    );
    // guarantee: R14
    assert!(
        ends.iter()
            .all(|code| *code == CERTAIN_CULPRIT || is_uncertain(*code)),
        "wake-up ends {ends:?}"
    );
    for pair in ends.windows(2) {
        // guarantee: D58p
        assert!(
            !is_uncertain(pair[0]) || pair[1] == CERTAIN_CULPRIT,
            "the wake-up after an uncertain loss does not run alone in a fresh child: {ends:?}"
        );
    }
    assert_eq!(*ends.last().expect("a wake-up ended"), CERTAIN_CULPRIT);
    let records_at_quarantine = wake_up_rows(&poison_events);
    assert_eq!(records_at_quarantine.len(), poison_wake_ups.len());
    let suspected: Vec<Suspected> = feed_since(&app, "flt06", &feed_start)
        .await
        .into_iter()
        .filter_map(suspected_of)
        .collect();
    // An incident is the death of a shared child process with two or more occupants and no certain culprit. Here that is
    // the first crash on a shared seat, with the neighbour in the same child; after it the poison wake-up runs alone.
    let mut both = vec![poison.id().to_string(), neighbour.id().to_string()];
    both.sort();
    let shared =
        |kind: ExecutionKind| vec![(worker_id.clone(), kind, Some(SIGKILL_NUMBER), both.clone())];
    let expected = match mode {
        Mode::Isolated => Vec::new(),
        Mode::SharedAsync => shared(ExecutionKind::SharedAsync),
        Mode::SharedThread => shared(ExecutionKind::SharedThread),
    };
    // guarantee: E11p
    assert_eq!(suspected, expected, "feed child process incidents");
    for wake in &poison_wake_ups {
        assert_eq!(wake.worker, worker_id, "{wake:?}");
        assert_eq!(
            wake.exit_kind,
            Some(ChildProcessExitKind::OsSignal),
            "{wake:?}"
        );
        assert_eq!(wake.exit_value, Some(SIGKILL_NUMBER), "{wake:?}");
    }
    let quarantines: Vec<(QuarantineReason, QuarantineId)> = poison_events
        .into_iter()
        .filter_map(|row| match row.event {
            WorkflowRunEvent::Quarantined {
                reason,
                quarantine_id,
                ..
            } => Some((reason, quarantine_id)),
            _ => None,
        })
        .collect();
    assert_eq!(quarantines, vec![(held.reason, held.id.clone())]);
    if mode == Mode::Isolated {
        assert!(
            !ends.iter().any(|code| is_uncertain(*code)),
            "wake-up ends {ends:?}"
        );
    }
    assert!(
        scenario.workers.get(worker).alive().expect("poll worker"),
        "the worker died with the poison child process"
    );

    assert!(
        quarantine_of(&app, &neighbour).await.is_none(),
        "the neighbour was quarantined"
    );
    let neighbour_wake_ups = wake_ups(&app, &neighbour).await;
    let neighbour_ends: Vec<WakeUpEndCode> = neighbour_wake_ups
        .iter()
        .map(|wake| wake.ended_how)
        .collect();
    match mode {
        Mode::Isolated => {
            assert!(
                !neighbour_ends.contains(&SHARED_CHILD_LOSS),
                "an isolated neighbour lost a wake-up: {neighbour_ends:?}"
            );
            let starts = invariants::ledger_starts(&url, Some("neighbour")).await;
            assert_eq!(starts.len(), 1, "neighbour starts {starts:?}");
            assert_eq!(
                neighbour_ends
                    .iter()
                    .filter(|code| **code == WakeUpEndCode::WorkerLost)
                    .count(),
                0
            );
        }
        Mode::SharedAsync | Mode::SharedThread => {
            assert_eq!(
                neighbour_ends
                    .iter()
                    .filter(|code| **code == SHARED_CHILD_LOSS)
                    .count(),
                1,
                "the neighbour shared the poison child: {neighbour_ends:?}"
            );
        }
    }
    assert!(
        !neighbour_ends.contains(&CERTAIN_CULPRIT),
        "the neighbour was blamed: {neighbour_ends:?}"
    );
    let expected_neighbour_starts = if mode == Mode::Isolated { 1 } else { 2 };
    let _starts = wait_body_starts(
        &url,
        "neighbour",
        NEIGHBOUR_LABEL,
        expected_neighbour_starts,
    )
    .await;
    ledger::open_gate(&url, NEIGHBOUR_GATE)
        .await
        .expect("the gate opens");
    let neighbour_end = match wait_for_end(&app, &neighbour, STEP_BOUND).await {
        Ok(end) => end,
        Err(failure) => panic!("the neighbour did not complete: {failure}"),
    };
    let expected_neighbour = Done {
        label: NEIGHBOUR_LABEL.to_owned(),
    };
    assert_eq!(neighbour_end, expected_neighbour, "the neighbour value");
    let neighbour_text = completed_text(&expected_neighbour);
    invariants::check_workflow_end(&app, &neighbour, RunEndKind::Completed, &neighbour_text).await;

    match app
        .cancel(
            &poison,
            perennial::RunningSteps::StopRunningSteps,
            "flt06: cancel the poison run",
        )
        .await
    {
        CommandOutcome::Applied { .. } => {}
        other => panic!("cancel of poison: {other:?}"),
    }
    let poison_end = wait_for_end(&app, &poison, STEP_BOUND).await;
    match &poison_end {
        Err(WaitError::NotCompleted(not_completed)) => assert_eq!(
            Reason::code(&not_completed.reason),
            ReasonCode::CancelledByOperator,
            "{not_completed:?}"
        ),
        other => panic!("the poison run ended {other:?}"),
    }
    let _waited = invariants::check_end_reads(
        &app,
        &poison,
        RunEndKind::Cancelled,
        waited_cancelled_by_operator,
        "poison",
    )
    .await;
    let causes = invariants::state_causes(&app, &poison).await;
    assert!(
        causes.contains(&StateChangeCause::EndingByOperatorCancel),
        "state causes: {causes:?}"
    );

    // The cancel, the end of the run and the later records leave each record of the crashed wake-ups as it was read.
    let final_records = wake_up_rows(&invariants::history(&app, &poison).await);
    // guarantee: D58p
    assert_eq!(
        final_records.get(..records_at_quarantine.len()),
        Some(records_at_quarantine.as_slice()),
        "a wake-up record changed: {final_records:?}"
    );

    let expected_effects = effect_set(&[
        ("neighbour", &[NEIGHBOUR_LABEL]),
        ("finish", &[NEIGHBOUR_LABEL]),
    ]);
    invariants::check_effects_once(&url, &expected_effects).await;
    let mut expected_starts: BTreeMap<invariants::BodyKey, usize> = BTreeMap::new();
    let _previous = expected_starts.insert(
        body_key("neighbour", NEIGHBOUR_LABEL),
        expected_neighbour_starts,
    );
    let _previous = expected_starts.insert(body_key("finish", NEIGHBOUR_LABEL), 1);
    let _previous = expected_starts.insert(body_key("poison", POISON_LABEL), poison_wake_ups.len());
    invariants::check_body_starts(&url, &expected_starts).await;
    let poison_starts: Vec<_> = invariants::ledger_starts(&url, Some("poison"))
        .await
        .into_iter()
        .filter(|start| start.key == POISON_LABEL)
        .collect();
    assert_eq!(
        poison_starts.len(),
        poison_wake_ups.len(),
        "{poison_starts:?}"
    );
    invariants::check_no_stuck_run(&app).await;
    let poison_text = invariants::read_text(&app, &poison).await;
    check_fresh_read(
        program::definitions(mode),
        &url,
        &neighbour,
        &neighbour_text,
    )
    .await;
    check_fresh_read(program::definitions(mode), &url, &poison, &poison_text).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => flt_06_isolated,
        SharedAsync => flt_06_shared_async,
        SharedThread => flt_06_shared_thread
    ]
);
