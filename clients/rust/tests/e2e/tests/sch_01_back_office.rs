//! Scenario SCH-01: one scheduler fires a graph, a durable function and a limited durable flow; catch-up after
//! downtime; a refused fire; an end hook that starts a durable function.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;

use horsies::{
    Client, CommandOutcome, Fire, FireRefusalCode, HorsiesError, LimitKey, LimitRole, Origin,
    PageRequest, Reason, ReasonCode, RunFilter, RunId, RunSummary, StartOutcome, StartReason,
    TaskRunStateCode, WaitAnswer, WorkflowRef, WorkflowRunId, WorkflowRunStateCode,
};
use horsies_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use horsies_e2e::invariants;
use horsies_e2e::ledger;
use horsies_e2e::liveness::STEP_BOUND;
use horsies_e2e::programs::back_office::{
    self as program, Done, EVERY, QUOTA_HOLD_GATE, QUOTA_LIMIT_NAME, QuotaIn, SYNC_CATCH_UP,
};
use horsies_e2e::sch_helpers::{
    FiredFire, canonical_key, check_catch_up, database_time, datetime_key, fires_of, history_of,
    pass_database_time, wait_fires,
};
use horsies_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const FIRES_BEFORE_DOWNTIME: usize = 3;
const SCHEDULES: [&str; 3] = ["rollup", "sync", "quota"];

fn every() -> chrono::Duration {
    chrono::Duration::from_std(EVERY).expect("EVERY as a chrono duration")
}

fn downtime() -> chrono::Duration {
    every() * 4 + chrono::Duration::seconds(1)
}

fn allowed(name: &str) -> Vec<FireRefusalCode> {
    match name {
        "rollup" | "sync" => vec![FireRefusalCode::IdRangeClosed],
        "quota" => vec![
            FireRefusalCode::IdRangeClosed,
            FireRefusalCode::RunLimitFull,
        ],
        other => panic!("no allowed refusals for schedule {other}"),
    }
}

async fn check_scheduled_targets<W>(
    app: &Client,
    name: &str,
    fires: &[FiredFire],
    target_ref: fn(WorkflowRunId) -> W,
) where
    W: WorkflowRef,
    W::Output: serde::Serialize + Debug,
    W::Error: HorsiesError + Debug,
    W::EndReason: Reason,
{
    for fire in fires {
        let id = match &fire.run {
            RunId::Workflow(id) => id.clone(),
            RunId::Task(id) => panic!("{name}: a fired run of a task schedule: {id}"),
        };
        let run = target_ref(id);
        invariants::check_origin(
            app,
            &run,
            &Origin::ScheduledFire {
                schedule: name.to_owned(),
                fire_time: fire.fire_time,
            },
        )
        .await;
        let waited = app.wait(&run, STEP_BOUND).await;
        // guarantee: T05p
        assert!(
            matches!(waited, Ok(WaitAnswer::Completed(_))),
            "{name}: fired run {} did not complete",
            run.id()
        );
    }
}

fn effect_set_by_schedule(effects: &[ledger::Effect]) -> BTreeMap<String, BTreeSet<String>> {
    let mut applied: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for effect in effects {
        let key = if effect.effect == "report" || effect.key == "hand" {
            effect.key.clone()
        } else {
            canonical_key(&effect.key)
        };
        let _inserted = applied
            .entry(effect.effect.clone())
            .or_default()
            .insert(key);
    }
    applied
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sch_01_a_scheduler_fires_a_graph_a_durable_and_a_limited_flow_with_catch_up_a_refusal_and_an_end_hook()
 {
    let mut scenario = Scenario::start(WORKER, "sch01")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let mode = Mode::SharedAsync;
    let selection = Selection::standard(Program::BackOffice, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let first_pid = scenario.workers.pid(first);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let _first_id = live_worker_id(&app, first_pid).await;

    // The scheduler fires a graph, a durable function and a limited durable flow every 2 s.
    for name in SCHEDULES {
        let _fired = wait_fires(&app, name, FIRES_BEFORE_DOWNTIME, &allowed(name)).await;
    }

    // The scheduler is down: the newest SYNC_CATCH_UP missed fire times of `sync` fire once each, oldest first.
    let sync_before = fires_of(&app, "sync", &allowed("sync")).await;
    let _exit = scenario
        .workers
        .get(first)
        .terminate()
        .expect("the first worker stops");
    let down_since = database_time(&app).await;
    let last_before = sync_before
        .iter()
        .map(|fire| fire.fire_time)
        .max()
        .expect("a fire before the downtime");
    let _passed = pass_database_time(&app, downtime(), "the scheduler stayed down").await;
    let second = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let second_pid = scenario.workers.pid(second);
    let _second_id = live_worker_id(&app, second_pid).await;

    let after = wait_until(
        async || {
            let after: Vec<FiredFire> = fires_of(&app, "sync", &allowed("sync"))
                .await
                .into_iter()
                .filter(|fire| fire.fire_time > last_before)
                .collect();
            (after.len() > SYNC_CATCH_UP as usize).then_some(after)
        },
        STEP_BOUND,
        "the catch-up fires of sync after the restart",
    )
    .await;
    check_catch_up(
        &app,
        program::sync_ref,
        &after,
        last_before,
        every(),
        SYNC_CATCH_UP as usize,
        "sync",
    )
    .await;
    // guarantee: T06p
    assert!(
        down_since >= sync_before[0].fire_time,
        "down_since {down_since} before the first fire {}",
        sync_before[0].fire_time
    );

    // A long quota_check holds the only place: the next fire of `quota` is refused and stays refused.
    let holder_start = database_time(&app).await;
    let held = wait_until(
        async || {
            let started = when_range_open(async || {
                app.start(program::quota_check_call(
                    mode,
                    QuotaIn {
                        label: "holder".to_owned(),
                        hold: true,
                    },
                ))
                .await
            })
            .await;
            match started {
                StartOutcome::Started(started) => Some(started.run),
                StartOutcome::NotStarted(StartReason::RunLimitFull(_)) => None,
                other => panic!("the holder start gave {other:?}"),
            }
        },
        STEP_BOUND,
        "the holder taking the only quota place",
    )
    .await;

    let refusal_time = wait_until(
        async || {
            history_of(&app, "quota")
                .await
                .into_iter()
                .find_map(|entry| match entry {
                    Fire::Refused(refused)
                        if refused.code == FireRefusalCode::RunLimitFull
                            && refused.fire_time > holder_start =>
                    {
                        Some(refused.fire_time)
                    }
                    Fire::Refused(_) | Fire::Fired { .. } => None,
                })
        },
        STEP_BOUND,
        "a refused fire of quota",
    )
    .await;
    let places = app
        .limits()
        .list_runs(
            QUOTA_LIMIT_NAME,
            LimitKey::All,
            Some(LimitRole::HoldsPlace),
            PageRequest::first(invariants::PAGE_SIZE),
        )
        .await
        .expect("limits().list_runs");
    let place_runs: Vec<RunId> = places.items.iter().map(RunSummary::run).collect();
    // guarantee: T07p
    assert_eq!(
        place_runs,
        vec![RunId::Workflow(held.id().clone())],
        "{:?}",
        places.items
    );
    match ledger::open_gate(&url, QUOTA_HOLD_GATE).await {
        Ok(()) => {}
        Err(error) => panic!("open quota hold gate: {error}"),
    }
    let held_end = app.wait(&held, STEP_BOUND).await;
    match held_end {
        Ok(WaitAnswer::Completed(value)) => {
            // guarantee: T08p
            assert_eq!(
                value,
                Done {
                    label: "holder".to_owned()
                }
            )
        }
        other => panic!("the holder end: {other:?}"),
    }
    let quota_history = history_of(&app, "quota").await;
    let quota_fired = quota_history
        .iter()
        .filter(|entry| matches!(entry, Fire::Fired { .. }))
        .count();
    let _fired = wait_fires(&app, "quota", quota_fired + 2, &allowed("quota")).await;
    let quota_history = history_of(&app, "quota").await;
    let same_time: Vec<&Fire> = quota_history
        .iter()
        .filter(|entry| match entry {
            Fire::Fired { fire_time, .. } => *fire_time == refusal_time,
            Fire::Refused(refused) => refused.fire_time == refusal_time,
        })
        .collect();
    // guarantee: SC9
    assert_eq!(same_time.len(), 1, "{same_time:?}");
    // guarantee: D20p
    assert!(
        matches!(same_time[0], Fire::Refused(_)),
        "the refused fire time made a run"
    );

    // The scheduler fires `rollup` while no worker can take its wake-up: the run is committed and its graph is not
    // built. A worker builds it after the queue resumes.
    let paused_rollup = app
        .queues()
        .pause(
            program::ROLLUP_QUEUE_NAME,
            "sch01: no worker builds the rollup graph",
        )
        .await;
    assert!(
        matches!(paused_rollup, CommandOutcome::Applied { .. }),
        "{paused_rollup:?}"
    );
    let paused_at = database_time(&app).await;
    let unbuilt_fire = wait_until(
        async || {
            fires_of(&app, "rollup", &allowed("rollup"))
                .await
                .into_iter()
                .find(|fire| fire.fire_time > paused_at)
        },
        STEP_BOUND,
        "a rollup fire while its queue is paused",
    )
    .await;
    let unbuilt_id = match &unbuilt_fire.run {
        RunId::Workflow(id) => id.clone(),
        RunId::Task(id) => panic!("rollup fired a task run {id}"),
    };
    let unbuilt = program::rollup_ref(unbuilt_id);
    let builds_while_paused = program::rollup_build_pids(&url).len();
    match app
        .step(&unbuilt, "roll", program::rollup_node_definition())
        .await
    {
        Err(reason) => {
            // guarantee: T06p
            assert_eq!(
                Reason::code(&reason),
                ReasonCode::GraphNotBuiltYet,
                "{reason:?}"
            );
        }
        Ok(_) => panic!("the graph was built while no worker could take its wake-up"),
    }
    let resumed_rollup = app
        .queues()
        .resume(
            program::ROLLUP_QUEUE_NAME,
            "sch01: a worker builds the rollup graph",
        )
        .await;
    assert!(
        matches!(resumed_rollup, CommandOutcome::Applied { .. }),
        "{resumed_rollup:?}"
    );
    assert!(matches!(
        app.wait(&unbuilt, STEP_BOUND).await,
        Ok(WaitAnswer::Completed(_))
    ));
    // guarantee: T06p
    assert!(program::rollup_build_pids(&url).len() > builds_while_paused);

    // Stop the schedules, let the runs end, and compare fires, effects, origins and hooks.
    for name in SCHEDULES {
        let stopped = app.schedules().pause(name, "scenario end").await;
        // guarantee: R27p
        assert!(
            matches!(stopped, CommandOutcome::Applied { .. }),
            "pause {name}: {stopped:?}"
        );
    }
    let _passed =
        pass_database_time(&app, chrono::Duration::seconds(2), "the schedules stopped").await;

    wait_until(
        async || {
            for state in [WorkflowRunStateCode::Active, WorkflowRunStateCode::Ending] {
                let found = app
                    .ops()
                    .list_runs(
                        RunFilter::workflow_runs().workflow_state(state),
                        PageRequest::first(invariants::PAGE_SIZE),
                    )
                    .await
                    .expect("workflow runs");
                if !found.items.is_empty() {
                    return None;
                }
            }
            let live = app
                .ops()
                .list_runs(
                    RunFilter::open_task_runs().states(&[horsies::TaskRunOpenCode::Claimed, horsies::TaskRunOpenCode::Running, horsies::TaskRunOpenCode::Cancelling]),
                    PageRequest::first(invariants::PAGE_SIZE),
                )
                .await
                .expect("live task runs");
            let waiting = app
                .ops()
                .list_runs(
                    RunFilter::open_task_runs().states(&[horsies::TaskRunOpenCode::Waiting]),
                    PageRequest::first(invariants::PAGE_SIZE),
                )
                .await
                .expect("waiting task runs");
            (live.items.is_empty() && waiting.items.is_empty()).then_some(())
        },
        STEP_BOUND,
        "the fired runs and the hook runs ended",
    )
    .await;

    // Every rollup graph build ran in a worker child process, never in the scheduler parent process.
    let build_pids = program::rollup_build_pids(&url);
    let child_pids = scenario
        .workers
        .get(second)
        .descendants()
        .expect("the descendants of the second worker");
    for build_pid in &build_pids {
        // guarantee: T06p
        assert!(
            *build_pid != first_pid && *build_pid != second_pid,
            "a graph build ran in the scheduler process {build_pid}"
        );
    }
    assert!(
        build_pids
            .iter()
            .any(|pid| *pid != second_pid && child_pids.contains(pid)),
        "no build in a child of the second worker: {build_pids:?} {child_pids:?}"
    );

    let mut fired: BTreeMap<String, Vec<FiredFire>> = BTreeMap::new();
    for name in SCHEDULES {
        let _previous = fired.insert(
            (*name).to_owned(),
            fires_of(&app, name, &allowed(name)).await,
        );
    }
    let effects = ledger::effects(&url).await.expect("the ledger effects");
    let applied = effect_set_by_schedule(&effects);
    for name in SCHEDULES {
        let mut expected: BTreeSet<String> = fired[name]
            .iter()
            .map(|fire| datetime_key(fire.fire_time))
            .collect();
        if name == "quota" {
            let _inserted = expected.insert("hand".to_owned());
        }
        // guarantee: SC8
        assert_eq!(
            applied.get(name).cloned().unwrap_or_default(),
            expected,
            "{name}: applied {applied:?}"
        );
    }
    // guarantee: E18p
    assert!(
        ledger::repeats(&url)
            .await
            .expect("the ledger repeats")
            .is_empty(),
        "a fire time made two runs"
    );

    // lineage: each fired run names its schedule and its fire time; each hook run names the run that ended.
    check_scheduled_targets(&app, "rollup", &fired["rollup"], program::rollup_ref).await;
    check_scheduled_targets(&app, "sync", &fired["sync"], program::sync_ref).await;
    check_scheduled_targets(&app, "quota", &fired["quota"], program::quota_ref).await;
    let mut ended_quota_runs: BTreeSet<String> = fired["quota"]
        .iter()
        .map(|fire| fire.run.to_string())
        .collect();
    let _inserted = ended_quota_runs.insert(held.id().to_string());
    assert_eq!(
        applied["report"], ended_quota_runs,
        "the report effects of the quota runs"
    );
    let hooks = app
        .ops()
        .list_runs(
            RunFilter::workflow_runs().definition(program::quota_report_definition()),
            PageRequest::first(invariants::PAGE_SIZE),
        )
        .await
        .expect("the quota_report runs");
    assert_eq!(
        hooks.items.len(),
        ended_quota_runs.len(),
        "the hook runs of the quota runs"
    );
    let mut origins: BTreeSet<String> = BTreeSet::new();
    for item in &hooks.items {
        let run_id = match RunSummary::run(item) {
            RunId::Workflow(id) => id,
            RunId::Task(id) => panic!("a hook run of a task: {id}"),
        };
        let state = app
            .state(&program::quota_report_ref(run_id))
            .await
            .expect("the hook run state");
        match state.origin {
            Origin::EndHookOf { run, step } => {
                assert!(step.is_none(), "a run end hook names a step");
                let _inserted = origins.insert(run.to_string());
            }
            other => panic!("the hook run origin: {other:?}"),
        }
    }
    assert_eq!(origins, ended_quota_runs);
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
