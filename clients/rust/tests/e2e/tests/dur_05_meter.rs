//! Scenario DUR-05 (durable): a meter rolls into a new segment on version 2 through a kill, and a greedy run
//! quarantines.

use std::collections::{BTreeMap, BTreeSet};
use horsies::{
    CommandOutcome, DurableRunEndReason, QuarantineReason, RunEndKind, RunningSteps,
    SignalDelivery, SignalOutcome, StartOutcome, StateChangeCause, StepKind, WaitError,
    WakeUpEndCode, WorkflowRunEvent, WorkflowRunStatus,
};
use horsies_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use horsies_e2e::helpers::wait_for_end;
use horsies_e2e::invariants::{
    self, body_key, completed_text, effect_set, BodyKey,
};
use horsies_e2e::ledger;
use horsies_e2e::liveness::{RECOVERY_BOUND, STEP_BOUND};
use horsies_e2e::programs::meter::{
    self as program, GreedyIn, MeterIn, MeterOut, ProbeIn, ProbeOut, Usage, DEFAULT_SEGMENT_STEPS,
    GREEDY_SEGMENT_STEPS, PROBE_SLEEP, ROLL_GATE, TOTAL_USAGES, USAGE,
};
use horsies_e2e::selection::{Mode, Program, Selection};
use horsies_e2e::scenario_per_mode;

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const CUSTOMER: &str = "c1";
const USAGES_IN_FIRST_SEGMENT: u32 = 3;
const REPEATED_KEYS: [u32; 2] = [2, 9];

fn cents_of_usage(number: u32) -> i64 {
    i64::from(number) * 10
}

fn expected_total_cents() -> i64 {
    (1..=TOTAL_USAGES).map(cents_of_usage).sum()
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "dur05")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Meter, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let first_pid = scenario.workers.pid(first);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let killed_worker = live_worker_id(&app, first_pid).await;
    let started = when_range_open(async || {
        app.start(program::meter_v1_call(
            mode,
            MeterIn {
                customer: CUSTOMER.to_owned(),
                billed: 0,
                cents: 0,
            },
        ))
        .await
    })
    .await;
    let run = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of meter v1: {other:?}"),
    };

    // The usages come with dedup keys; the repeats of two keys are reported DUPLICATE and never consumed.
    let mut deliveries: Vec<SignalDelivery> = Vec::new();
    for number in 1..=TOTAL_USAGES {
        let sent = app
            .signal(
                &run,
                USAGE
                    .with(Usage {
                        usage_id: format!("u{number}"),
                        cents: cents_of_usage(number),
                    })
                    .dedup_key(format!("u{number}")),
            )
            .await;
        match sent {
            SignalOutcome::Signaled(signaled) => {
                let delivery = signaled.delivery;
                assert!(
                    matches!(
                        delivery,
                        SignalDelivery::Delivered | SignalDelivery::Buffered
                    ),
                    "usage {number}: {delivery:?}"
                );
                deliveries.push(delivery);
            }
            other => panic!("usage {number}: {other:?}"),
        }
    }
    for number in REPEATED_KEYS {
        let again = app
            .signal(
                &run,
                USAGE
                    .with(Usage {
                        usage_id: format!("u{number}"),
                        cents: cents_of_usage(number),
                    })
                    .dedup_key(format!("u{number}")),
            )
            .await;
        match again {
            SignalOutcome::Signaled(signaled) => assert_eq!(
                signaled.delivery,
                SignalDelivery::Duplicate,
                "usage {number} repeat"
            ),
            other => panic!("usage {number} repeat: {other:?}"),
        }
    }

    // Version 1 bills its usages, then stands in the inline step before the roll: kill the worker there.
    let checkpoint_stands = async || {
        let starts = invariants::ledger_starts(&url, Some("checkpoint")).await;
        (!starts.is_empty()).then_some(starts)
    };
    let first_try = wait_until(
        checkpoint_stands,
        STEP_BOUND,
        "the checkpoint standing at its gate",
    )
    .await;
    let mut pids = scenario
        .workers
        .get(first)
        .descendants()
        .expect("the children of the first worker");
    let _inserted = pids.insert(first_pid);
    assert_eq!(first_try.len(), 1, "{first_try:?}");
    assert!(
        pids.contains(&first_try[0].pid),
        "checkpoint pid {} not in {pids:?}",
        first_try[0].pid
    );
    let billed_before_roll: BTreeSet<String> = match ledger::effects(&url).await {
        Ok(effects) => effects
            .into_iter()
            .filter(|effect| effect.effect == "bill")
            .map(|effect| effect.key)
            .collect(),
        Err(error) => panic!("read effects: {error}"),
    };
    let expected_billed: BTreeSet<String> = (1..=USAGES_IN_FIRST_SEGMENT)
        .map(|number| format!("u{number}"))
        .collect();
    assert_eq!(billed_before_roll, expected_billed);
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
    ledger::open_gate(&url, ROLL_GATE)
        .await
        .expect("the roll gate opens");

    let end = wait_for_end(&app, &run, RECOVERY_BOUND).await;
    let expected = MeterOut {
        customer: CUSTOMER.to_owned(),
        usages: TOTAL_USAGES,
        cents: expected_total_cents(),
    };
    match end {
        Ok(actual) => assert_eq!(actual, expected, "meter end"),
        Err(failure) => panic!("meter end: {failure}"),
    }

    // outcome_everywhere; the run keeps its id and reads version 2.
    invariants::check_workflow_end(
        &app,
        &run,
        RunEndKind::Completed,
        &completed_text(&expected),
    )
    .await;
    let fresh = producer(program::definitions(mode), &url).expect("the fresh app");
    assert_eq!(
        invariants::read_text(&fresh, &run).await,
        invariants::read_text(&app, &run).await,
        "a fresh app read another outcome"
    );
    fresh.close().await;
    let state = match app.state(&run).await {
        Ok(state) => state,
        Err(reason) => panic!("state of meter: {reason}"),
    };
    assert_eq!(state.workflow_version, 2, "workflow version");
    assert_eq!(state.workflow_name, "dur05_meter");

    // history_matches_effects: one roll; no quarantine; the wake-ups that the kill ended name the killed worker.
    let events = invariants::history(&app, &run).await;
    let new_segments = events
        .iter()
        .filter(|row| {
            matches!(
                row.event,
                WorkflowRunEvent::WakeUpEnded {
                    ended_how: WakeUpEndCode::NewSegment,
                    ..
                }
            )
        })
        .count();
    assert_eq!(new_segments, 1, "new_segment wake-ups");
    let causes = invariants::state_causes(&app, &run).await;
    assert!(
        !causes.iter().any(|cause| matches!(
            cause,
            StateChangeCause::QuarantineLiftedByOperatorCancel
                | StateChangeCause::QuarantineLiftedByRunCancel
        )),
        "state causes: {causes:?}"
    );
    let _lost = invariants::check_lost_wake_ups(&app, &run, &killed_worker).await;

    // effects_once, bodies_bounded: each usage billed once; the checkpoint started twice (one try lost).
    let bill_keys: Vec<String> = (1..=TOTAL_USAGES).map(|number| format!("u{number}")).collect();
    let bill_refs: Vec<&str> = bill_keys.iter().map(String::as_str).collect();
    invariants::check_effects_once(&url, &effect_set(&[("bill", &bill_refs)])).await;
    let mut expected_starts: BTreeMap<BodyKey, usize> = BTreeMap::new();
    for key in &bill_keys {
        let _previous = expected_starts.insert(body_key("bill", key), 1);
    }
    let _previous = expected_starts.insert(body_key("checkpoint", CUSTOMER), 2);
    invariants::check_body_starts(&url, &expected_starts).await;
    // The steps of two segments never share an operation key.
    let operation_keys: BTreeSet<String> = match ledger::effects(&url).await {
        Ok(effects) => effects
            .into_iter()
            .filter(|effect| effect.effect == "bill")
            .map(|effect| effect.operation_key)
            .collect(),
        Err(error) => panic!("read effects: {error}"),
    };
    assert_eq!(operation_keys.len(), TOTAL_USAGES as usize);

    // signals_once: the 20 accepted usages, in order, each consumed once; the repeats are not accepted.
    invariants::check_signals_once(&app, &run, &deliveries).await;
    invariants::check_origin(&app, &run, &horsies::Origin::SentByCaller).await;

    // The greedy run ignores its segment size: it is quarantined SEGMENT_FULL after its fifth step, then cancelled.
    let greedy = when_range_open(async || {
        app.start(program::greedy_call(
            mode,
            GreedyIn {
                name: "greedy".to_owned(),
            },
        ))
        .await
    })
    .await;
    let greedy_run = match greedy {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of greedy: {other:?}"),
    };
    let status = wait_until(
        async || match app.state(&greedy_run).await {
            Ok(state) => match state.state {
                WorkflowRunStatus::Quarantined(quarantined) => Some(quarantined),
                _ => None,
            },
            Err(reason) => panic!("state of greedy: {reason}"),
        },
        STEP_BOUND,
        "the greedy run quarantined",
    )
    .await;
    assert_eq!(status.quarantine.reason, QuarantineReason::SegmentFull);
    let recorded = invariants::steps(&app, &greedy_run)
        .await
        .into_iter()
        .filter(|step| step.kind() == StepKind::RecordedValue)
        .count();
    assert_eq!(recorded, GREEDY_SEGMENT_STEPS as usize);
    let cancelled = app
        .cancel(&greedy_run, RunningSteps::StopRunningSteps, "scenario end")
        .await;
    assert!(
        matches!(cancelled, CommandOutcome::Applied { .. }),
        "cancel greedy: {cancelled:?}"
    );
    let gone = wait_for_end(&app, &greedy_run, STEP_BOUND).await;
    match &gone {
        Err(WaitError::NotCompleted(not_completed)) => assert!(
            matches!(not_completed.reason, DurableRunEndReason::Cancelled(_)),
            "greedy end: {:?}",
            not_completed.reason
        ),
        other => panic!("greedy end: {other:?}"),
    }
    let _ = invariants::check_end_reads(
        &app,
        &greedy_run,
        RunEndKind::Cancelled,
        |waited| {
            matches!(
                waited,
                Err(WaitError::NotCompleted(not_completed))
                    if matches!(not_completed.reason, DurableRunEndReason::Cancelled(_))
            )
        },
        "greedy",
    )
    .await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

async fn probe_end(mode: Mode) -> Result<ProbeOut, WaitError<horsies::NoError, DurableRunEndReason>> {
    let mut scenario = Scenario::start(WORKER, "dur05probe")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Meter, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _worker = live_worker_id(&app, worker_pid).await;
    let started = when_range_open(async || {
        app.start(program::probe_call(
            mode,
            ProbeIn {
                name: "probe".to_owned(),
            },
        ))
        .await
    })
    .await;
    let run = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of steps_left_probe: {other:?}"),
    };
    let end = wait_for_end(&app, &run, STEP_BOUND + PROBE_SLEEP).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
    end
}

async fn probe_spec(mode: Mode) {
    let end = probe_end(mode).await;
    match end {
        Ok(actual) => assert_eq!(
            actual,
            ProbeOut {
                left_at_start: DEFAULT_SEGMENT_STEPS
            },
            "steps_left_probe end"
        ),
        Err(failure) => panic!("steps_left_probe end: {failure}"),
    }
}

async fn probe_quarantine(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "dur05probe")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Meter, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _worker = live_worker_id(&app, worker_pid).await;
    let started = when_range_open(async || {
        app.start(program::probe_call(
            mode,
            ProbeIn {
                name: "probe".to_owned(),
            },
        ))
        .await
    })
    .await;
    let run = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of steps_left_probe: {other:?}"),
    };
    let quarantined = wait_until(
        async || match app.state(&run).await {
            Ok(state) => match state.state {
                WorkflowRunStatus::Quarantined(quarantined) => Some(quarantined),
                WorkflowRunStatus::Ended(ended) => {
                    panic!("the probe ended instead of quarantining: {ended:?}")
                }
                _other => None,
            },
            Err(reason) => panic!("state of probe: {reason}"),
        },
        STEP_BOUND,
        "the steps_left_probe quarantined",
    )
    .await;
    assert_eq!(quarantined.quarantine.reason, QuarantineReason::JournalMismatch);
    let steps = invariants::steps(&app, &run).await;
    assert_eq!(steps.len(), 1, "the recorded steps: {steps:?}");
    assert_eq!(steps[0].kind(), StepKind::Sleep);
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "DEFECT: ctx.segment_steps_left() counts the steps recorded by now, not the steps before the replay position; the probe reads 1000 before its sleep and 999 after the replay, branches on the difference, and the run is quarantined JOURNAL_MISMATCH instead of completing with left_at_start = 1000."]
async fn dur_05_repro_segment_steps_left_gives_the_same_number_on_every_replay_shared_async() {
    probe_spec(Mode::SharedAsync).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "DEFECT: ctx.segment_steps_left() counts the steps recorded by now, not the steps before the replay position; the probe reads 1000 before its sleep and 999 after the replay, branches on the difference, and the run is quarantined JOURNAL_MISMATCH instead of completing with left_at_start = 1000."]
async fn dur_05_repro_segment_steps_left_gives_the_same_number_on_every_replay_shared_thread() {
    probe_spec(Mode::SharedThread).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn known_defect_the_steps_left_probe_is_quarantined_journal_mismatch_shared_async() {
    probe_quarantine(Mode::SharedAsync).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn known_defect_the_steps_left_probe_is_quarantined_journal_mismatch_shared_thread() {
    probe_quarantine(Mode::SharedThread).await;
}

scenario_per_mode!(
    scenario,
    [
        SharedAsync => dur_05_a_meter_rolls_into_a_new_segment_on_version_2_through_a_kill_shared_async,
        SharedThread => dur_05_a_meter_rolls_into_a_new_segment_on_version_2_through_a_kill_shared_thread,
    ]
);
