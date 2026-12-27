//! Scenario SCH-02: two schedulers, pause and resume of a graph schedule, a fire by hand, a data schedule made,
//! changed and removed, and refused schedule definitions.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use chrono_tz::UTC;
use perennial::{
    AnyRunRef, CommandOutcome, PageRequest, RunFilter, RunId, Schedule, ScheduleChangeOutcome,
    ScheduleCreateOutcome, ScheduleFireOutcome, SchedulePattern, ScheduleStateCode, WaitAnswer,
    sets::ScheduleReadReason,
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until};
use perennial_e2e::invariants;
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::programs::sched_ops::{
    self as program, AUDIT_CHANGED_EVERY, AUDIT_FIRST_EVERY, Label, NIGHTLY_CATCH_UP, NIGHTLY_EVERY,
};
use perennial_e2e::sch_helpers::{
    canonical_key, check_catch_up, database_time, datetime_key, fires_of, pass_database_time,
    wait_fires, without_micros,
};
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const FIRES_SEEN: usize = 5;
const SETTLE: chrono::Duration = chrono::Duration::seconds(2);

fn nightly_every() -> chrono::Duration {
    chrono::Duration::from_std(NIGHTLY_EVERY).expect("NIGHTLY_EVERY")
}

fn audit_changed_every() -> chrono::Duration {
    chrono::Duration::from_std(AUDIT_CHANGED_EVERY).expect("AUDIT_CHANGED_EVERY")
}

fn audit_schedule(mode: Mode, label: &str, every: Duration) -> Schedule {
    Schedule::new(
        "audit",
        program::audit_call(
            mode,
            Label {
                label: label.to_owned(),
            },
        ),
        SchedulePattern::interval(every),
        UTC,
        1,
    )
}

fn base_allowed() -> [perennial::FireRefusalCode; 1] {
    [perennial::FireRefusalCode::IdRangeClosed]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sch_02_two_schedulers_pause_resume_fire_by_hand_and_a_data_schedule_through_its_life() {
    let mut scenario = Scenario::start(WORKER, "sch02")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let mode = Mode::SharedAsync;
    let selection = Selection::standard(Program::SchedOps, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let second = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let first_pid = scenario.workers.pid(first);
    let second_pid = scenario.workers.pid(second);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let _first_id = live_worker_id(&app, first_pid).await;
    let _second_id = live_worker_id(&app, second_pid).await;

    // Two schedulers: every fire time of `tick` has one run.
    let ticks = wait_fires(&app, "tick", FIRES_SEEN, &base_allowed()).await;
    let tick_times: BTreeSet<String> = ticks
        .iter()
        .map(|fire| fire.fire_time.to_string())
        .collect();
    // guarantee: SC2
    assert_eq!(tick_times.len(), ticks.len(), "a fire time listed twice");
    let tick_runs: BTreeSet<String> = ticks.iter().map(|fire| fire.run_id.to_string()).collect();
    // guarantee: SC10
    // guarantee: T05p
    assert_eq!(tick_runs.len(), ticks.len(), "one run for two fire times");

    // Pause and resume of the graph schedule.
    let _nightly = wait_fires(&app, "nightly", 2, &base_allowed()).await;
    let paused = app.schedules().pause("nightly", "scenario").await;
    // guarantee: SC11
    assert!(
        matches!(paused, CommandOutcome::Applied { .. }),
        "pause nightly: {paused:?}"
    );
    let paused_at = pass_database_time(&app, SETTLE, "the pause settled").await;
    let before = fires_of(&app, "nightly", &base_allowed()).await;
    let last_before = before.last().expect("a fire before the pause").fire_time;
    let pause_for = nightly_every() * 3 + chrono::Duration::seconds(1);
    let _passed = pass_database_time(&app, pause_for, "the pause window passed").await;
    let during = fires_of(&app, "nightly", &base_allowed()).await;
    let during_times: Vec<_> = during.iter().map(|fire| fire.fire_time).collect();
    let before_times: Vec<_> = before.iter().map(|fire| fire.fire_time).collect();
    // guarantee: SC12
    assert_eq!(
        during_times, before_times,
        "a fire while the schedule was paused"
    );
    let state = app
        .schedules()
        .state("nightly")
        .await
        .expect("nightly state");
    assert_eq!(state.state, ScheduleStateCode::Paused, "{state:?}");
    // A restart of both schedulers keeps the paused state and fires nothing.
    for worker in [first, second] {
        let _exit = scenario
            .workers
            .get(worker)
            .terminate()
            .expect("a worker stops");
    }
    for name in ["w3", "w4"] {
        let restarted = scenario
            .workers
            .start(selection, name, &[])
            .expect("a restarted worker starts");
        let pid = scenario.workers.pid(restarted);
        let _id = live_worker_id(&app, pid).await;
    }
    let restarted_at = database_time(&app).await;
    wait_until(
        async || {
            fires_of(&app, "tick", &base_allowed())
                .await
                .iter()
                .any(|fire| fire.fire_time > restarted_at)
                .then_some(())
        },
        STEP_BOUND,
        "a tick fire by a restarted scheduler",
    )
    .await;
    let _passed = pass_database_time(&app, nightly_every() * 3, "paused across a restart").await;
    let restarted_state = app
        .schedules()
        .state("nightly")
        .await
        .expect("nightly state after the restart");
    // guarantee: SC11
    assert_eq!(
        restarted_state.state,
        ScheduleStateCode::Paused,
        "{restarted_state:?}"
    );
    let after_restart = fires_of(&app, "nightly", &base_allowed()).await;
    // guarantee: SC11
    assert_eq!(
        after_restart
            .iter()
            .map(|fire| fire.fire_time)
            .collect::<Vec<_>>(),
        before_times,
        "a fire after the restart while paused"
    );
    let resumed = app.schedules().resume("nightly", "scenario").await;
    // guarantee: SC3
    assert!(
        matches!(resumed, CommandOutcome::Applied { .. }),
        "resume nightly: {resumed:?}"
    );
    let after = wait_until(
        async || {
            let after: Vec<_> = fires_of(&app, "nightly", &base_allowed())
                .await
                .into_iter()
                .filter(|fire| fire.fire_time > last_before)
                .collect();
            (after.len() > NIGHTLY_CATCH_UP as usize).then_some(after)
        },
        STEP_BOUND,
        "the catch-up fires of nightly after the resume",
    )
    .await;
    check_catch_up(
        &app,
        program::nightly_ref,
        &after,
        last_before,
        nightly_every(),
        NIGHTLY_CATCH_UP as usize,
        "nightly",
    )
    .await;
    // guarantee: SC4
    assert!(paused_at >= last_before);

    // A fire by hand: Fired once, then AlreadyFired with the same run.
    let by_hand = without_micros(last_before - chrono::Duration::hours(1));
    let fired = app.schedules().fire("tick", by_hand, "scenario").await;
    let (fired_time, fired_run) = match fired {
        ScheduleFireOutcome::Fired { fire_time, run, .. } => (fire_time, run),
        other => panic!("the manual fire: {other:?}"),
    };
    let again = app.schedules().fire("tick", by_hand, "scenario").await;
    match again {
        ScheduleFireOutcome::AlreadyFired { fire_time, run } => {
            assert_eq!(run, fired_run, "the second manual fire named another run");
            assert_eq!(
                fire_time, fired_time,
                "the second manual fire named another time"
            );
        }
        other => panic!("the second manual fire: {other:?}"),
    }
    let fired_run_id = match &fired_run {
        AnyRunRef::Task(run) => RunId::Task(run.id().clone()),
        AnyRunRef::DurableFunction(run) => RunId::Workflow(run.id().clone()),
        AnyRunRef::Graph(run) => RunId::Workflow(run.id().clone()),
    };
    let tick_id = match &fired_run_id {
        RunId::Task(id) => id.clone(),
        RunId::Workflow(id) => panic!("the tick run is a workflow run: {id}"),
    };
    let tick_run = program::tick_ref(tick_id);
    let tick_end = app.wait(&tick_run, STEP_BOUND).await;
    assert!(
        matches!(tick_end, Ok(WaitAnswer::Completed(_))),
        "the manual tick run: {tick_end:?}"
    );
    let listed: Vec<_> = fires_of(&app, "tick", &base_allowed())
        .await
        .into_iter()
        .filter(|fire| fire.fire_time == fired_time)
        .collect();
    assert_eq!(listed.len(), 1, "{listed:?}");
    assert_eq!(listed[0].run_id, fired_run_id, "{listed:?}");

    // A data schedule: made, changed (its next fire is recomputed) and removed (no more fires).
    let created = app
        .schedules()
        .create(audit_schedule(mode, "audit", AUDIT_FIRST_EVERY), "scenario")
        .await;
    match created {
        ScheduleCreateOutcome::ScheduleCreated { name, .. } => assert_eq!(name, "audit"),
        other => panic!("the audit create: {other:?}"),
    }
    let again = app
        .schedules()
        .create(audit_schedule(mode, "audit", AUDIT_FIRST_EVERY), "scenario")
        .await;
    match again {
        ScheduleCreateOutcome::ScheduleAlreadyCreated { name, next_fire_at } => {
            assert_eq!(name, "audit");
            assert!(next_fire_at.is_some());
        }
        other => panic!("the same audit create again: {other:?}"),
    }
    let taken = app
        .schedules()
        .create(
            audit_schedule(mode, "audit", AUDIT_FIRST_EVERY * 2),
            "scenario",
        )
        .await;
    assert!(
        matches!(taken, ScheduleCreateOutcome::ScheduleNameTaken),
        "{taken:?}"
    );
    let code_name = app
        .schedules()
        .create(
            Schedule::new(
                "tick",
                program::audit_call(
                    mode,
                    Label {
                        label: "audit".to_owned(),
                    },
                ),
                SchedulePattern::interval(AUDIT_FIRST_EVERY),
                UTC,
                1,
            ),
            "scenario",
        )
        .await;
    assert!(
        matches!(code_name, ScheduleCreateOutcome::ScheduleNameTaken),
        "{code_name:?}"
    );
    // The zero-interval create is checked by sch_02_a_zero_interval_data_schedule_is_not_created; here the scenario
    // goes on.
    let _audit = wait_fires(&app, "audit", 2, &base_allowed()).await;
    let changed = app
        .schedules()
        .change(
            audit_schedule(mode, "audit", AUDIT_CHANGED_EVERY),
            "scenario",
        )
        .await;
    assert!(
        matches!(changed, ScheduleChangeOutcome::Applied { .. }),
        "change audit: {changed:?}"
    );
    let changed_at = database_time(&app).await;
    let audit_state = app.schedules().state("audit").await.expect("audit state");
    let next_fire_at = audit_state.next_fire_at.expect("the next fire of audit");
    assert!(
        next_fire_at >= changed_at + audit_changed_every() - SETTLE,
        "{audit_state:?}"
    );
    let step_bound = chrono::Duration::from_std(STEP_BOUND).expect("STEP_BOUND");
    assert!(
        next_fire_at <= changed_at + audit_changed_every() + step_bound,
        "{audit_state:?}"
    );
    let _passed = pass_database_time(&app, SETTLE, "the change settled").await;
    let audit_fires_after_change = fires_of(&app, "audit", &base_allowed()).await.len();
    let removed = app.schedules().remove("audit", "scenario").await;
    assert!(
        matches!(removed, ScheduleChangeOutcome::Applied { .. }),
        "remove audit: {removed:?}"
    );
    match app.schedules().state("audit").await {
        Err(ScheduleReadReason::ScheduleWasRemoved(_)) => {}
        other => panic!("the removed audit schedule state: {other:?}"),
    }

    // Stop the code schedules, let the open runs end, and compare the runs with the fires.
    for name in ["tick", "nightly"] {
        let stopped = app.schedules().pause(name, "scenario end").await;
        assert!(
            matches!(stopped, CommandOutcome::Applied { .. }),
            "pause {name}: {stopped:?}"
        );
    }
    let _passed = pass_database_time(&app, SETTLE, "the schedules stopped").await;
    wait_until(
        async || {
            let live = app
                .ops()
                .list_runs(
                    RunFilter::open_task_runs().states(&[
                        perennial::TaskRunOpenCode::Claimed,
                        perennial::TaskRunOpenCode::Running,
                        perennial::TaskRunOpenCode::Cancelling,
                    ]),
                    PageRequest::first(invariants::PAGE_SIZE),
                )
                .await
                .expect("live task runs");
            let open_workflows = app
                .ops()
                .list_runs(
                    RunFilter::open_workflow_runs()
                        .states(&[perennial::OpenWorkflowRunState::Active]),
                    PageRequest::first(invariants::PAGE_SIZE),
                )
                .await
                .expect("active workflow runs");
            let waiting = app
                .ops()
                .list_runs(
                    RunFilter::open_task_runs().states(&[perennial::TaskRunOpenCode::Waiting]),
                    PageRequest::first(invariants::PAGE_SIZE),
                )
                .await
                .expect("waiting task runs");
            (live.items.is_empty() && open_workflows.items.is_empty() && waiting.items.is_empty())
                .then_some(())
        },
        STEP_BOUND,
        "the fired runs ended",
    )
    .await;
    let tick_fires = fires_of(&app, "tick", &base_allowed()).await;
    let nightly_fires = fires_of(&app, "nightly", &base_allowed()).await;
    let effects = ledger::effects(&url).await.expect("the ledger effects");
    let audit_effects: BTreeSet<String> = effects
        .iter()
        .filter(|effect| effect.effect == "audit")
        .map(|effect| effect.key.clone())
        .collect();
    assert_eq!(
        audit_effects.len(),
        audit_fires_after_change,
        "the audit effects and the audit fires"
    );
    let expected: BTreeMap<String, BTreeSet<String>> = BTreeMap::from([
        (
            "tick".to_owned(),
            tick_fires
                .iter()
                .map(|fire| datetime_key(fire.fire_time))
                .collect(),
        ),
        (
            "nightly".to_owned(),
            nightly_fires
                .iter()
                .map(|fire| datetime_key(fire.fire_time))
                .collect(),
        ),
        (
            "audit".to_owned(),
            audit_effects.iter().map(|key| canonical_key(key)).collect(),
        ),
    ]);
    let mut applied: BTreeMap<String, BTreeSet<String>> = effects
        .iter()
        .map(|effect| (effect.effect.clone(), BTreeSet::new()))
        .collect();
    for effect in &effects {
        let _inserted = applied
            .entry(effect.effect.clone())
            .or_default()
            .insert(canonical_key(&effect.key));
    }
    assert_eq!(applied, expected);
    // No run is made before its fire time.
    for fire in &tick_fires {
        let id = match &fire.run_id {
            RunId::Task(id) => id.clone(),
            RunId::Workflow(id) => panic!("the tick run is a workflow run: {id}"),
        };
        let state = app.state(&program::tick_ref(id)).await.expect("a tick run");
        // guarantee: SC11
        assert!(
            state.sent_at >= fire.fire_time,
            "{fire:?}: sent {}",
            state.sent_at
        );
    }
    for fire in &nightly_fires {
        let id = match &fire.run_id {
            RunId::Workflow(id) => id.clone(),
            RunId::Task(id) => panic!("the nightly run is a task run: {id}"),
        };
        let state = app
            .state(&program::nightly_ref(id))
            .await
            .expect("a nightly run");
        // guarantee: SC11
        assert!(
            state.started_at >= fire.fire_time,
            "{fire:?}: started {}",
            state.started_at
        );
    }
    assert!(
        ledger::repeats(&url)
            .await
            .expect("the ledger repeats")
            .is_empty(),
        "a fire time made two runs"
    );
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sch_02_a_zero_interval_data_schedule_is_not_created() {
    let mut scenario = Scenario::start(WORKER, "sch02z")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let mode = Mode::SharedAsync;
    let selection = Selection::standard(Program::SchedOps, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, worker_pid).await;
    let zero = app
        .schedules()
        .create(audit_schedule(mode, "zero", Duration::ZERO), "scenario")
        .await;
    assert!(
        matches!(zero, ScheduleCreateOutcome::ScheduleNotCreated(_)),
        "{zero:?}"
    );
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
