//! Scenario DUR-05 (durable): a meter rolls into a new segment on version 2 through a kill, and a greedy run
//! quarantines.

use perennial::{
    CommandOutcome, DurableRunRef, KeyedSignalOutcome, NoError, QuarantineReason, RunEndKind,
    RunningSteps, SignalDelivery, StartOutcome, StateChangeCause, StepKind, WaitError,
    WakeUpEndCode, WorkflowRunEvent, WorkflowRunQuarantinedCode, WorkflowRunState,
    sets::{DurableRunEndReason, WorkflowRunEndFailure},
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use perennial_e2e::helpers::wait_for_end;
use perennial_e2e::invariants::{self, BodyKey, body_key, completed_text, effect_set};
use perennial_e2e::ledger;
use perennial_e2e::liveness::{RECOVERY_BOUND, STEP_BOUND};
use perennial_e2e::programs::meter::{
    self as program, DEFAULT_SEGMENT_STEPS, GREEDY_SEGMENT_STEPS, GREEDY_STEPS, GreedyIn,
    GreedyOut, MeterIn, MeterOut, PROBE_SLEEP, ProbeIn, ProbeOut, ROLL_GATE, TOTAL_USAGES, USAGE,
    Usage,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};
use std::collections::{BTreeMap, BTreeSet};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const CUSTOMER: &str = "c1";
const USAGES_IN_FIRST_SEGMENT: u32 = 3;
const REPEATED_KEYS: [u32; 2] = [2, 9];
/// The steps left at each record of them: version 1 (12 steps per segment; a usage takes 3 of them, the record, the wait
/// and the bill) before each of its three usages and before its checkpoint, then version 2 at its first line, which has
/// recorded no step of the new segment (1,000: a version that names no limit).
const EXPECTED_STEPS_LEFT: [u32; 5] = [12, 9, 6, 3, 1_000];

fn cents_of_usage(number: u32) -> i64 {
    i64::from(number) * 10
}

fn expected_total_cents() -> i64 {
    (1..=TOTAL_USAGES).map(cents_of_usage).sum()
}

/// Start a greedy run and wait until it is quarantined SEGMENT_FULL, with its fifth recorded value as its last step.
async fn segment_full_run(
    app: &perennial::Client,
    mode: Mode,
    name: &str,
) -> DurableRunRef<GreedyIn, GreedyOut, NoError> {
    let started = when_range_open(async || {
        app.start(program::greedy_call(
            mode,
            GreedyIn {
                name: name.to_owned(),
            },
        ))
        .await
    })
    .await;
    let run = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of the greedy run {name}: {other:?}"),
    };
    let status = wait_until(
        async || match app.state(&run).await {
            Ok(state) => match state.state {
                WorkflowRunState::Quarantined(quarantined) => Some(quarantined),
                _ => None,
            },
            Err(reason) => panic!("state of the greedy run {name}: {reason}"),
        },
        STEP_BOUND,
        &format!("the greedy run {name} quarantined"),
    )
    .await;
    assert_eq!(status.code, WorkflowRunQuarantinedCode::Quarantined);
    assert_eq!(status.quarantine.reason, QuarantineReason::SegmentFull);
    let recorded = invariants::steps(app, &run)
        .await
        .into_iter()
        .filter(|step| step.kind() == StepKind::RecordedValue)
        .count();
    assert_eq!(recorded, GREEDY_SEGMENT_STEPS as usize);
    run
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
                steps_left: Vec::new(),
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
            KeyedSignalOutcome::Signaled(signaled) => {
                let delivery = signaled.delivery;
                // guarantee: D45p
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
            KeyedSignalOutcome::Signaled(signaled) => {
                // guarantee: D46p
                assert_eq!(
                    signaled.delivery,
                    SignalDelivery::Duplicate,
                    "usage {number} repeat"
                )
            }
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
    // guarantee: D47p
    assert_eq!(first_try.len(), 1, "{first_try:?}");
    // guarantee: D49p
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
        steps_left: EXPECTED_STEPS_LEFT.to_vec(),
    };
    match end {
        Ok(actual) => {
            // The values come from the record: the wake-up that rolled replayed all four of version 1, in a new process.
            // guarantee: D50p
            assert_eq!(actual.steps_left, EXPECTED_STEPS_LEFT, "{actual:?}");
            assert_eq!(actual, expected, "meter end")
        }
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
    // guarantee: R33p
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
    // guarantee: D03p
    assert_eq!(state.workflow_version, 2, "workflow version");
    // guarantee: D48p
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
    // guarantee: D53p
    assert_eq!(new_segments, 1, "new_segment wake-ups");
    let causes = invariants::state_causes(&app, &run).await;
    // guarantee: X02p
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
    let bill_keys: Vec<String> = (1..=TOTAL_USAGES)
        .map(|number| format!("u{number}"))
        .collect();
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
    invariants::check_signals_once(
        &app,
        &run,
        &deliveries
            .iter()
            .map(|delivery| (*delivery, invariants::SignalResolution::Consumed))
            .collect::<Vec<_>>(),
    )
    .await;
    invariants::check_origin(&app, &run, &perennial::Origin::SentByCaller).await;

    // Two greedy runs ignore their segment size: each is quarantined SEGMENT_FULL after its fifth step. The operator
    // cancels one and fails the other.
    let to_cancel = segment_full_run(&app, mode, "to_cancel").await;
    let to_fail = segment_full_run(&app, mode, "to_fail").await;
    let cancelled = app
        .cancel(&to_cancel, RunningSteps::StopRunningSteps, "scenario end")
        .await;
    assert!(
        matches!(cancelled, CommandOutcome::Applied { .. }),
        "cancel greedy: {cancelled:?}"
    );
    let gone = wait_for_end(&app, &to_cancel, STEP_BOUND).await;
    let is_cancelled = |error: &WaitError<NoError, DurableRunEndReason>| {
        matches!(
            error,
            WaitError::NotCompleted(not_completed)
                if matches!(not_completed.reason, DurableRunEndReason::Cancelled(_))
        )
    };
    // guarantee: D51p
    assert!(
        matches!(&gone, Err(error) if is_cancelled(error)),
        "the cancelled greedy run: {gone:?}"
    );
    let _ = invariants::check_end_reads(
        &app,
        &to_cancel,
        RunEndKind::Cancelled,
        |waited| matches!(waited, Err(error) if is_cancelled(error)),
        "the cancelled greedy run",
    )
    .await;
    let failed = app
        .fail(&to_fail, RunningSteps::StopRunningSteps, "scenario end")
        .await;
    // guarantee: D51p
    assert!(
        matches!(failed, CommandOutcome::Applied { .. }),
        "the operator cannot fail the SEGMENT_FULL run: {failed:?}"
    );
    let failure = wait_for_end(&app, &to_fail, STEP_BOUND).await;
    let is_failed_by_operator = |error: &WaitError<NoError, DurableRunEndReason>| {
        matches!(
            error,
            WaitError::NotCompleted(not_completed)
                if matches!(
                    &not_completed.reason,
                    DurableRunEndReason::BuiltInFailure(failure)
                        if failure.code == WorkflowRunEndFailure::FailedByOperator
                )
        )
    };
    // guarantee: D51p
    assert!(
        matches!(&failure, Err(error) if is_failed_by_operator(error)),
        "the failed greedy run: {failure:?}"
    );
    let _ = invariants::check_end_reads(
        &app,
        &to_fail,
        RunEndKind::Failed,
        |waited| matches!(waited, Err(error) if is_failed_by_operator(error)),
        "the failed greedy run",
    )
    .await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

async fn probe_end(
    mode: Mode,
) -> Result<ProbeOut, WaitError<perennial::NoError, DurableRunEndReason>> {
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dur_05_repro_segment_steps_left_gives_the_same_number_on_every_replay_shared_async() {
    probe_spec(Mode::SharedAsync).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dur_05_repro_segment_steps_left_gives_the_same_number_on_every_replay_shared_thread() {
    probe_spec(Mode::SharedThread).await;
}

async fn segment_full_flow(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "dur05segfull")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let low_selection = Selection::standard(Program::Meter, mode);
    let high_selection = Selection::standard(Program::MeterLarge, mode);
    let w1 = scenario
        .workers
        .start(low_selection, "w1", &[])
        .expect("the first worker starts");
    let w1_pid = scenario.workers.pid(w1);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _w1_id = live_worker_id(&app, w1_pid).await;
    let started = when_range_open(async || {
        app.start(program::greedy_call(
            mode,
            GreedyIn {
                name: "greedy".to_owned(),
            },
        ))
        .await
    })
    .await;
    let run = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of greedy: {other:?}"),
    };

    let first = wait_until(
        async || match app.state(&run).await {
            Ok(state) => match state.state {
                WorkflowRunState::Quarantined(quarantined)
                    if quarantined.code == WorkflowRunQuarantinedCode::Quarantined
                        && quarantined.quarantine.reason == QuarantineReason::SegmentFull =>
                {
                    Some(quarantined.quarantine)
                }
                _ => None,
            },
            Err(reason) => panic!("state of greedy: {reason}"),
        },
        STEP_BOUND,
        "the greedy run quarantined SEGMENT_FULL",
    )
    .await;
    let recorded = invariants::steps(&app, &run)
        .await
        .into_iter()
        .filter(|step| step.kind() == StepKind::RecordedValue)
        .count();
    assert_eq!(recorded, GREEDY_SEGMENT_STEPS as usize, "{recorded}");
    let same_build = app
        .unblock(&run, &first.id, "unblock on the same build")
        .await;
    assert!(
        matches!(&same_build, CommandOutcome::Applied { .. }),
        "{same_build:?}"
    );

    let again = wait_until(
        async || match app.state(&run).await {
            Ok(state) => match state.state {
                WorkflowRunState::Quarantined(quarantined)
                    if quarantined.code == WorkflowRunQuarantinedCode::Quarantined
                        && quarantined.quarantine.reason == QuarantineReason::SegmentFull
                        && quarantined.quarantine.id != first.id =>
                {
                    Some(quarantined.quarantine)
                }
                _ => None,
            },
            Err(reason) => panic!("state of greedy again: {reason}"),
        },
        STEP_BOUND,
        "the greedy run quarantined again on the same build",
    )
    .await;
    let recorded = invariants::steps(&app, &run)
        .await
        .into_iter()
        .filter(|step| step.kind() == StepKind::RecordedValue)
        .count();
    assert_eq!(recorded, GREEDY_SEGMENT_STEPS as usize, "{recorded}");

    let _exit = scenario
        .workers
        .get(w1)
        .kill_tree()
        .expect("the first worker is killed");
    let w2 = scenario
        .workers
        .start(high_selection, "w2", &[])
        .expect("the second worker starts");
    let w2_pid = scenario.workers.pid(w2);
    let _w2_id = live_worker_id(&app, w2_pid).await;
    let raised = app
        .unblock(
            &run,
            &again.id,
            "unblock on the build with the raised limit",
        )
        .await;
    assert!(
        matches!(&raised, CommandOutcome::Applied { .. }),
        "{raised:?}"
    );
    let end = wait_for_end(&app, &run, STEP_BOUND).await;
    let expected = GreedyOut {
        steps: GREEDY_STEPS,
    };
    match &end {
        Ok(actual) => {
            // guarantee: X04p
            assert_eq!(actual, &expected, "greedy end")
        }
        Err(failure) => panic!("greedy end: {failure}"),
    }
    invariants::check_workflow_end(
        &app,
        &run,
        RunEndKind::Completed,
        &completed_text(&expected),
    )
    .await;
    let recorded_steps: Vec<_> = invariants::steps(&app, &run)
        .await
        .into_iter()
        .filter(|step| step.kind() == StepKind::RecordedValue)
        .collect();
    let numbers: BTreeSet<u32> = recorded_steps.iter().map(|step| step.number()).collect();
    assert_eq!(
        recorded_steps.len(),
        GREEDY_STEPS as usize,
        "{recorded_steps:?}"
    );
    assert_eq!(numbers.len(), GREEDY_STEPS as usize, "{numbers:?}");
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    segment_full_flow,
    [
        SharedAsync => dur_05_a_segment_full_run_quarantines_again_on_the_same_build_and_completes_on_a_build_with_a_larger_limit_shared_async,
        SharedThread => dur_05_a_segment_full_run_quarantines_again_on_the_same_build_and_completes_on_a_build_with_a_larger_limit_shared_thread,
    ]
);

scenario_per_mode!(
    scenario,
    [
        SharedAsync => dur_05_a_meter_rolls_into_a_new_segment_on_version_2_through_a_kill_shared_async,
        SharedThread => dur_05_a_meter_rolls_into_a_new_segment_on_version_2_through_a_kill_shared_thread,
    ]
);
