//! Scenario DUR-07 (durable): the wait_all load point.
//!
//! One durable run starts 1,000 queued step members and waits on all of them with wait_all. The members stand at a gate
//! until every member started; the test opens the gate and every member ends. The scenario asserts that no wake-up
//! suspends early beside running members, that the wait is answered once, that the answer carries exactly 1,000 outcomes in order, that every member ended once, that no wake-up
//! is left open, and that the history checks hold. A second variant starts two workers, has every member start at the
//! gate, lets one member end, kills one worker while the other members wait, and opens the second gate: the run still
//! wakes once and no member ends twice or applies its effect twice.

use std::collections::{BTreeMap, BTreeSet};

use perennial::{
    AttemptEnd, AttemptFacts as AttemptRead, BuiltInCode, Client, EndedBy, RunEndKind, RunId,
    StartOutcome, StepFacts, StepKind, StepRun, StepStateCode, WakeUpEndCode, WorkerEntry,
    WorkerId, WorkerStateCode, WorkflowRunEvent,
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use perennial_e2e::helpers::{suspended_in_step_of_kind, wait_for_end};
use perennial_e2e::invariants::{
    self, BodyKey, EffectSet, LostWakeUpExpectation, body_key, completed_text,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::{RECOVERY_BOUND, STEP_BOUND};
use perennial_e2e::programs::load_point::{
    self as program, END_BOUND, FINISH_GATE, HOLD_GATE, LoadDone, LoadIn, LoadRef, MEMBER_COUNT,
    MemberRef, START_BOUND, WAKE_UP_LINGER,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");

fn all_keys() -> BTreeSet<String> {
    (0..MEMBER_COUNT).map(|number| number.to_string()).collect()
}

fn all_members() -> Vec<u32> {
    (0..MEMBER_COUNT).collect()
}

async fn member_starts(url: &str) -> Vec<ledger::BodyStart> {
    match ledger::body_starts(url, Some("member")).await {
        Ok(starts) => starts,
        Err(error) => panic!("read the member starts: {error}"),
    }
}

/// The run opened its wait_all step and its first wake-up ended SUSPENDED: the wait holds the run.
async fn wait_suspended_in_wait(app: &Client, run: &LoadRef) {
    wait_until(
        async || {
            suspended_in_step_of_kind(app, run, StepKind::WaitForAll)
                .await
                .then_some(())
        },
        STEP_BOUND,
        "the run suspended in wait_all",
    )
    .await;
}

fn pids_of(scenario: &mut Scenario, worker: perennial_e2e::harness::WorkerRef) -> BTreeSet<u32> {
    let pid = scenario.workers.pid(worker);
    let mut pids = scenario
        .workers
        .get(worker)
        .descendants()
        .expect("the descendants of the worker");
    let _inserted = pids.insert(pid);
    pids
}

async fn open_wake_up_count(app: &Client) -> u32 {
    let health = app.ops().health().await.expect("the health of the workers");
    health
        .workers
        .iter()
        .filter_map(|entry| match entry {
            WorkerEntry::Reported(facts) if facts.state == WorkerStateCode::Live => {
                Some(facts.wake_ups_running)
            }
            WorkerEntry::Reported(_) | WorkerEntry::WithoutSnapshot { .. } => None,
        })
        .sum()
}

/// One ended wake-up of the run, as its history shows it.
#[derive(Debug)]
struct WakeUpRead {
    began_at: perennial::Timestamp,
    ended_at: perennial::Timestamp,
    generation: u64,
    ended_how: WakeUpEndCode,
}

/// Between the wake-up that opened the wait and the one that ended the run, no wake-up is shorter than the linger time.
///
/// The member ends arm the run: a wake-up folds them and keeps its claim while members are in flight. It suspends
/// with the wait still open only when its time slice (10 s) is over, or when no end came for the linger time. So a
/// machine that needs longer for the 1,000 ends gives more wake-ups, and none of them is shorter than the linger
/// time. A wake-up for each end, or one that suspends beside running members, is shorter.
fn check_no_short_suspend(wake_ups: &[WakeUpRead]) {
    assert!(
        wake_ups.len() >= 2,
        "one wake-up opens the wait, a later one ends the run: {wake_ups:?}"
    );
    for wake_up in &wake_ups[1..wake_ups.len() - 1] {
        let lasted = (wake_up.ended_at - wake_up.began_at)
            .to_std()
            .expect("a wake-up ends after it began");
        // guarantee: D15p
        assert!(
            lasted >= WAKE_UP_LINGER,
            "a wake-up suspended after {lasted:?} beside running members: {wake_ups:?}"
        );
    }
}

async fn check_load_end(
    app: &Client,
    url: &str,
    run: &LoadRef,
    end: &LoadDone,
    expected_starts: &BTreeMap<BodyKey, usize>,
    ends_together: bool,
) {
    let expected = LoadDone {
        count: MEMBER_COUNT,
        members: all_members(),
    };
    // guarantee: D15p
    assert_eq!(end, &expected, "load_point end: {end:?}");

    let end_text = completed_text(end);
    invariants::check_workflow_end(app, run, RunEndKind::Completed, &end_text).await;

    let history = invariants::history(app, run).await;
    let mut wake_ups: Vec<WakeUpRead> = history
        .iter()
        .filter_map(|row| match &row.event {
            WorkflowRunEvent::WakeUpEnded {
                began_at,
                ended_at,
                ended_how,
                generation,
                ..
            } => {
                assert!(
                    began_at <= ended_at,
                    "wake-up ended before it began: {row:?}"
                );
                Some(WakeUpRead {
                    began_at: *began_at,
                    ended_at: *ended_at,
                    generation: *generation,
                    ended_how: *ended_how,
                })
            }
            _ => None,
        })
        .collect();
    wake_ups.sort_by_key(|wake_up| wake_up.began_at);
    let ended_how: Vec<WakeUpEndCode> = wake_ups.iter().map(|wake_up| wake_up.ended_how).collect();
    if ends_together {
        check_no_short_suspend(&wake_ups);
    }
    // guarantee: D15p
    assert!(
        ended_how[..ended_how.len().saturating_sub(1)]
            .iter()
            .all(|how| *how == WakeUpEndCode::Suspended),
        "{wake_ups:?}"
    );
    // guarantee: D15p
    assert_eq!(
        ended_how.last(),
        Some(&WakeUpEndCode::WorkflowRunEnded),
        "{wake_ups:?}"
    );
    // guarantee: D15p
    assert_eq!(
        wake_ups
            .iter()
            .filter(|wake_up| wake_up.ended_how == WakeUpEndCode::WorkflowRunEnded)
            .count(),
        1,
        "{wake_ups:?}"
    );
    let mut generations = BTreeSet::new();
    for wake_up in &wake_ups {
        assert!(
            generations.insert(wake_up.generation),
            "wake-ups repeat a generation: {generations:?}"
        );
    }

    // The steps: 1,000 task steps in program order, then the one wait_all step. Every member ended once.
    let steps = invariants::steps(app, run).await;
    let task_steps: Vec<_> = steps
        .iter()
        .filter_map(|step| match step {
            StepFacts::Ended(ended) if ended.kind == StepKind::Task => Some(ended),
            _ => None,
        })
        .collect();
    // guarantee: D15p
    assert_eq!(
        task_steps.len(),
        usize::try_from(MEMBER_COUNT).expect("the member count fits usize"),
        "task steps"
    );
    let numbers: Vec<u32> = task_steps.iter().map(|ended| ended.number).collect();
    assert_eq!(
        numbers,
        (1..=MEMBER_COUNT).collect::<Vec<_>>(),
        "task step numbers"
    );
    let unfinished: Vec<_> = task_steps
        .iter()
        .filter(|ended| ended.end != RunEndKind::Completed)
        .take(3)
        .collect();
    // guarantee: D15p
    assert!(
        unfinished.is_empty(),
        "members not completed: {unfinished:?}"
    );
    let wait_steps: Vec<_> = steps
        .iter()
        .filter_map(|step| match step {
            StepFacts::Ended(ended) if ended.kind == StepKind::WaitForAll => Some(ended),
            _ => None,
        })
        .collect();
    assert_eq!(wait_steps.len(), 1, "wait_all steps: {wait_steps:?}");
    assert_eq!(wait_steps[0].end, RunEndKind::Completed);
    assert_eq!(wait_steps[0].number, MEMBER_COUNT + 1);

    // The wait_all step has one end record in the history; a task step carried by a task run writes none.
    let succeeded_waits: Vec<u32> = history
        .iter()
        .filter_map(|row| match &row.event {
            WorkflowRunEvent::StepRecorded {
                step,
                kind: StepKind::WaitForAll,
                state: StepStateCode::Succeeded,
                ..
            } => Some(*step),
            _ => None,
        })
        .collect();
    assert_eq!(succeeded_waits, vec![MEMBER_COUNT + 1]);

    // Every member ended once: each task step made one task run and each task run is ended COMPLETED.
    let mut member_runs: BTreeSet<String> = BTreeSet::new();
    for ended in &task_steps {
        let made = match &ended.run {
            StepRun::StepHasRun(made) => made,
            other => panic!("member step {} made no run: {other:?}", ended.number),
        };
        let id = match &made.run_id {
            RunId::Task(id) => id.clone(),
            other => panic!(
                "member step {} made {other:?}, not a task run",
                ended.number
            ),
        };
        let _inserted = member_runs.insert(id.to_string());
        let reference = program::member_ref(id);
        let read = app
            .state(&reference)
            .await
            .unwrap_or_else(|reason| panic!("state of member run: {reason}"));
        assert!(
            matches!(read.state, perennial::TaskRunState::Ended(ref ended) if ended.end == RunEndKind::Completed),
            "member run state: {:?}",
            read.state
        );
    }
    assert_eq!(
        member_runs.len(),
        usize::try_from(MEMBER_COUNT).expect("the member count fits usize")
    );

    // effects_once, bodies_bounded: every member applied its effect once and started its body as the faults give.
    let mut expected_effects = EffectSet::new();
    let _previous = expected_effects.insert("member".to_owned(), all_keys());
    invariants::check_effects_once(url, &expected_effects).await;
    invariants::check_body_starts(url, expected_starts).await;

    // no_stuck_run: no task or workflow run is open and no wake-up is left open on a live worker.
    wait_until(
        async || (open_wake_up_count(app).await == 0).then_some(()),
        STEP_BOUND,
        "no wake-up left open on a live worker",
    )
    .await;
    let running = open_wake_up_count(app).await;
    // guarantee: D15p
    assert_eq!(running, 0, "{running} wake-ups still open on live workers");
    invariants::check_no_stuck_run(app).await;
}

async fn fresh_end_read(mode: Mode, url: &str, run: &LoadRef, end: &LoadDone) {
    let fresh = producer(program::definitions(mode), url).expect("the fresh producer");
    let expected = completed_text(end);
    let read = invariants::read_text(&fresh, run).await;
    assert_eq!(read, expected, "a fresh app read another outcome");
    fresh.close().await;
}

async fn check_wake_no_loss(app: &Client, run: &LoadRef, killed_worker: &WorkerId) {
    let lost = invariants::check_lost_wake_ups_with(
        app,
        run,
        killed_worker,
        LostWakeUpExpectation::allowing_no_loss(),
    )
    .await;
    assert_eq!(
        lost, 0,
        "the kill lost {lost} wake-ups of the suspended run"
    );
}

/// The end of member 0 woke one slice that folded it and suspended again: the kill lands while the run holds no
/// seat.
async fn wait_member_zero_folded(app: &Client, run: &LoadRef) {
    wait_until(
        async || {
            let history = invariants::history(app, run).await;
            let wake_ups: Vec<WakeUpEndCode> = history
                .iter()
                .filter_map(|row| match &row.event {
                    WorkflowRunEvent::WakeUpEnded { ended_how, .. } => Some(*ended_how),
                    _ => None,
                })
                .collect();
            if wake_ups.len() < 2 || wake_ups.last() != Some(&WakeUpEndCode::Suspended) {
                return None;
            }
            (open_wake_up_count(app).await == 0).then_some(())
        },
        STEP_BOUND,
        "member 0 end folded and the run suspended",
    )
    .await;
}

async fn scenario_one_worker(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "dur07")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::LoadPoint, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let started = when_range_open(async || {
        app.start(program::load_point_call(LoadIn {
            members: MEMBER_COUNT,
            finish: false,
        }))
        .await
    })
    .await;
    let run = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of load_point: {other:?}"),
    };

    let starts = wait_until(
        async || {
            let starts = member_starts(&url).await;
            (starts.len() >= usize::try_from(MEMBER_COUNT).expect("the member count fits usize"))
                .then_some(starts)
        },
        START_BOUND,
        &format!("{MEMBER_COUNT} member bodies at the hold gate"),
    )
    .await;
    wait_suspended_in_wait(&app, &run).await;
    let keys: BTreeSet<String> = starts.iter().map(|start| start.key.clone()).collect();
    assert_eq!(keys, all_keys(), "member start keys");
    let mut pids = scenario
        .workers
        .get(worker)
        .descendants()
        .expect("the descendants of the worker");
    let _inserted = pids.insert(scenario.workers.pid(worker));
    assert!(
        starts
            .iter()
            .all(|start| start.attempt == 1 && pids.contains(&start.pid)),
        "{:?}",
        &starts[..2.min(starts.len())]
    );

    ledger::open_gate(&url, HOLD_GATE)
        .await
        .expect("the hold gate opens");
    let end = match wait_for_end(&app, &run, END_BOUND).await {
        Ok(end) => end,
        Err(failure) => panic!(
            "load_point end: {failure}; {}",
            perennial_e2e::helpers::describe_run(&app, &run).await
        ),
    };
    let mut expected_starts = BTreeMap::new();
    for key in all_keys() {
        let _previous = expected_starts.insert(body_key("member", &key), 1);
    }
    check_load_end(&app, &url, &run, &end, &expected_starts, true).await;
    fresh_end_read(mode, &url, &run, &end).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

async fn scenario_kill(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "dur07")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::LoadPoint, mode);
    let w1 = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let w2 = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let app = producer(program::definitions(mode), &url).expect("the app");
    let worker_ids = [
        live_worker_id(&app, scenario.workers.pid(w1)).await,
        live_worker_id(&app, scenario.workers.pid(w2)).await,
    ];
    let started = when_range_open(async || {
        app.start(program::load_point_call(LoadIn {
            members: MEMBER_COUNT,
            finish: true,
        }))
        .await
    })
    .await;
    let run = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of load_point: {other:?}"),
    };

    let starts_before_hold = wait_until(
        async || {
            let starts = member_starts(&url).await;
            (starts.len() >= usize::try_from(MEMBER_COUNT).expect("the member count fits usize"))
                .then_some(starts)
        },
        START_BOUND,
        &format!("{MEMBER_COUNT} member bodies at the hold gate"),
    )
    .await;
    wait_suspended_in_wait(&app, &run).await;
    let keys: BTreeSet<String> = starts_before_hold
        .iter()
        .map(|start| start.key.clone())
        .collect();
    assert_eq!(keys, all_keys(), "member start keys");

    ledger::open_gate(&url, HOLD_GATE)
        .await
        .expect("the hold gate opens");
    // Member 0 has no finish gate: it ends first, so the kill lands after the ending began.
    wait_until(
        async || match ledger::effects(&url).await {
            Ok(effects) => effects.iter().any(|effect| effect.key == "0").then_some(()),
            Err(error) => panic!("read the effects of the ledger: {error}"),
        },
        STEP_BOUND,
        "the first member ended",
    )
    .await;
    wait_member_zero_folded(&app, &run).await;

    let starts = member_starts(&url).await;
    let pids1 = pids_of(&mut scenario, w1);
    let pids2 = pids_of(&mut scenario, w2);
    let victim_index = usize::from(
        !starts
            .iter()
            .any(|start| pids1.contains(&start.pid) && start.key != "0"),
    );
    let victim_pids = if victim_index == 0 { &pids1 } else { &pids2 };
    let victim = if victim_index == 0 { w1 } else { w2 };
    let victim_starts: Vec<&ledger::BodyStart> = starts
        .iter()
        .filter(|start| victim_pids.contains(&start.pid))
        .collect();
    assert!(
        victim_starts.iter().any(|start| start.key != "0"),
        "the victim worker holds no member waiting at the finish gate: {:?}",
        &victim_starts[..3.min(victim_starts.len())]
    );
    let killed_worker = worker_ids[victim_index].clone();
    let survivor_worker = worker_ids[1 - victim_index].clone();
    let lost_keys: BTreeSet<String> = victim_starts
        .iter()
        .filter(|start| start.key != "0")
        .map(|start| start.key.clone())
        .collect();
    let _exit = scenario
        .workers
        .get(victim)
        .kill_tree()
        .expect("the kill of the victim worker");
    ledger::open_gate(&url, FINISH_GATE)
        .await
        .expect("the finish gate opens");

    let end = match wait_for_end(&app, &run, RECOVERY_BOUND + END_BOUND).await {
        Ok(end) => end,
        Err(failure) => panic!(
            "load_point end: {failure}; {}",
            perennial_e2e::helpers::describe_run(&app, &run).await
        ),
    };
    let mut expected_starts = BTreeMap::new();
    for key in all_keys() {
        let count = usize::from(lost_keys.contains(&key)) + 1;
        let _previous = expected_starts.insert(body_key("member", &key), count);
    }
    check_load_end(&app, &url, &run, &end, &expected_starts, false).await;
    check_wake_no_loss(&app, &run, &killed_worker).await;

    let steps = invariants::steps(&app, &run).await;
    let mut refs: BTreeMap<String, MemberRef> = BTreeMap::new();
    for step in &steps {
        if let StepFacts::Ended(ended) = step
            && ended.kind == StepKind::Task
            && let StepRun::StepHasRun(made) = &ended.run
            && let RunId::Task(id) = &made.run_id
        {
            let key = (ended.number - 1).to_string();
            let _previous = refs.insert(key, program::member_ref(id.clone()));
        }
    }
    let all_starts = member_starts(&url).await;
    let mut lost_checked = 0usize;
    for key in &lost_keys {
        let member = refs
            .get(key)
            .unwrap_or_else(|| panic!("no task run of member {key}"));
        let facts = invariants::attempts(&app, member).await;
        let subject = format!("member {key}");
        invariants::check_attempt_sequence(&facts, &subject);
        assert_eq!(facts.len(), 2, "{subject}: {facts:?}");
        match &facts[0] {
            AttemptRead::Ended(ended) => {
                assert!(
                    matches!(
                        &ended.end,
                        AttemptEnd::EndedByEngine {
                            code: perennial::AttemptEndCode::BuiltIn(
                                BuiltInCode::AttemptLostWithWorker
                            ),
                            ended_by: EndedBy::Recovery,
                            ..
                        }
                    ),
                    "{subject}: first attempt end {:?}",
                    ended.end
                );
                assert_eq!(
                    ended.worker, killed_worker,
                    "{subject}: first attempt worker"
                );
            }
            other => panic!("{subject}: first attempt {other:?}"),
        }
        match &facts[1] {
            AttemptRead::Ended(ended) => {
                assert!(
                    matches!(&ended.end, AttemptEnd::Completed { .. }),
                    "{subject}: second attempt end {:?}",
                    ended.end
                );
                assert_eq!(
                    ended.worker, survivor_worker,
                    "{subject}: second attempt worker"
                );
            }
            other => panic!("{subject}: second attempt {other:?}"),
        }
        let starts_here: Vec<ledger::BodyStart> = all_starts
            .iter()
            .filter(|start| start.key == *key)
            .cloned()
            .collect();
        invariants::check_attempt_starts(&starts_here, &facts, &subject);
        lost_checked += 1;
    }
    assert_eq!(lost_checked, lost_keys.len(), "lost members checked");
    assert!(lost_checked > 0, "no lost member");
    invariants::check_no_stuck_run(&app).await;
    fresh_end_read(mode, &url, &run, &end).await;
    assert!(
        scenario
            .workers
            .get(if victim_index == 0 { w2 } else { w1 })
            .alive()
            .expect("poll the surviving worker"),
        "the surviving worker stopped"
    );
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    scenario_one_worker,
    [SharedAsync => dur_07_one_thousand_members_ending_together_wake_the_run_once_with_every_outcome_shared_async]
);

scenario_per_mode!(
    scenario_kill,
    [SharedAsync => dur_07_a_worker_kill_during_the_member_ending_keeps_one_wake_and_one_end_per_member_shared_async]
);
