//! Scenario FLT-03: database outages during a composed program.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use perennial::{
    AttemptFacts, Client, RunEndKind, RunId, StepFacts, StepKind, TaskRunState, WorkerStateCode,
    WorkflowRef,
};
use perennial_e2e::flt_helpers::{
    DEATH_WATCH_BOUND, DatabaseOutage, RECOVERED_WORK_BOUND, attempt_interval, check_fresh_read,
    start_run, state_at_next_beat, wait_body_starts, worker_beat,
};
use perennial_e2e::harness::{Scenario, WorkerExit, live_worker_id, producer, wait_until};
use perennial_e2e::helpers::{
    AttemptsOfBody, check_attempts_match_ledger, last_wake_up_suspended, wait_for_end,
};
use perennial_e2e::invariants::{
    self, StepAddress, body_key, completed_text, effect_set, task_id, workflow_id,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::{BEAT_INTERVAL, STEP_BOUND};
use perennial_e2e::programs::region_sync::{
    self as program, DURABLE_LEAF_KEY, FIRST_WAVE_KEYS, GRAPH_IN_DURABLE_KEY, GRAPH_LEAF_KEY,
    REGION_A_KEY, REGION_B_KEY, ROOT_KEY, RegionDone, RegionIn, STEP_KEYS, SYNC_GATE, Synced,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};
use perennial_e2e::worker_outage::WorkerOutage;

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const REGION: &str = "region-1";
/// The short outage: one beat interval, so it always meets a beat, and the liveness of a worker survives it.
const SHORT_OUTAGE: Duration = BEAT_INTERVAL;
/// The short outage begins this long after the scenario saw a beat of W1, so between two beats. The next beat, 1 s after that one,
/// and its retry 250 ms later (`BEAT_RETRY_FIRST_DELAY` of core/worker/src/worker/runner_beats.rs, doubled each time) meet the
/// outage. The next retries come 1.75 s and 2.75 s after the beat, both before the self-stop (3 s): the first one lands
/// with more than 1 s left, and on a slow machine the second one is still in time.
const OUTAGE_AFTER_BEAT: Duration = Duration::from_millis(300);
/// The long outage: above `self_stop_after` + `liveness_margin` (4 s), so the worker stops itself.
const LONG_OUTAGE: Duration = Duration::from_secs(8);
const SELF_STOPPED_BY_LIVENESS_EXIT: i32 = 5;

fn expected_region() -> RegionDone {
    RegionDone {
        region_id: REGION.to_owned(),
        keys: vec![
            REGION_A_KEY.to_owned(),
            DURABLE_LEAF_KEY.to_owned(),
            GRAPH_IN_DURABLE_KEY.to_owned(),
            REGION_B_KEY.to_owned(),
        ],
    }
}

fn expected_body_starts() -> BTreeMap<invariants::BodyKey, usize> {
    let mut starts: BTreeMap<invariants::BodyKey, usize> = FIRST_WAVE_KEYS
        .iter()
        .map(|key| (body_key("sync", key), 2))
        .collect();
    let _previous = starts.insert(body_key("sync", REGION_B_KEY), 1);
    starts
}

async fn wait_made<W: WorkflowRef>(
    app: &Client,
    run: &W,
    step: StepAddress<'_>,
    what: &str,
) -> RunId {
    wait_until(
        async || invariants::step_run_id(app, run, step).await,
        STEP_BOUND,
        what,
    )
    .await
}

struct Runs {
    root_task: program::SyncTaskRef,
    g_child: program::LeafGraphRef,
    g_child_task: program::SyncTaskRef,
    d_child: program::RegionDurableRef,
    region_a: program::SyncTaskRef,
    d_leaf: program::LeafDurableRef,
    d_leaf_task: program::SyncTaskRef,
    g_in_d: program::LeafGraphRef,
    g_in_d_task: program::SyncTaskRef,
}

fn step_has_run(step: &StepFacts) -> bool {
    match step {
        StepFacts::Open(open) => matches!(open.run, perennial::OpenStepRun::StepHasRun(_)),
        StepFacts::Ended(ended) => matches!(ended.run, perennial::StepRun::StepHasRun(_)),
        StepFacts::Skipped(_) | StepFacts::KeptRunning(_) => false,
    }
}

fn step_run(step: &StepFacts) -> RunId {
    match step {
        StepFacts::Open(open) => match &open.run {
            perennial::OpenStepRun::StepHasRun(made) => made.run_id.clone(),
            other => panic!("step run: {other:?}"),
        },
        StepFacts::Ended(ended) => match &ended.run {
            perennial::StepRun::StepHasRun(made) => made.run_id.clone(),
            other => panic!("step run: {other:?}"),
        },
        other => panic!("step has no run: {other:?}"),
    }
}

async fn region_runs(app: &Client, root: &program::RegionSyncRef) -> Runs {
    let root_id = task_id(
        wait_made(app, root, StepAddress::Node("root_sync"), "root_sync run").await,
        "root_sync",
    );
    let root_task = program::sync_ref(root_id);
    let g_child = program::leaf_graph_ref(workflow_id(
        wait_made(app, root, StepAddress::Node("g_child"), "g_child run").await,
        "g_child",
    ));
    let g_child_task_id = task_id(
        wait_made(app, &g_child, StepAddress::Node("sync"), "g_child sync run").await,
        "g_child sync",
    );
    let g_child_task = program::sync_ref(g_child_task_id);
    let d_child = program::region_durable_ref(workflow_id(
        wait_made(app, root, StepAddress::Node("d_child"), "d_child run").await,
        "d_child",
    ));
    wait_until(
        async || {
            let facts = invariants::steps(app, &d_child).await;
            let region: Vec<StepFacts> = facts
                .into_iter()
                .filter(|step| matches!(step.kind(), StepKind::Task | StepKind::Child))
                .collect();
            (region.len() >= 3 && region.iter().all(step_has_run)).then_some(())
        },
        STEP_BOUND,
        "the task step and the two child steps of the region",
    )
    .await;
    let facts = invariants::steps(app, &d_child).await;
    let tasks: Vec<StepFacts> = facts
        .iter()
        .filter(|step| step.kind() == StepKind::Task)
        .cloned()
        .collect();
    let children: Vec<StepFacts> = facts
        .iter()
        .filter(|step| step.kind() == StepKind::Child)
        .cloned()
        .collect();
    assert!(
        tasks.len() == 1 && children.len() == 2,
        "region steps: {facts:?}"
    );
    let region_a = program::sync_ref(task_id(step_run(&tasks[0]), "region-a"));
    let d_leaf = program::leaf_durable_ref(workflow_id(step_run(&children[0]), "d_leaf"));
    let g_in_d = program::leaf_graph_ref(workflow_id(step_run(&children[1]), "g_in_d"));
    let d_leaf_task = program::sync_ref(task_id(
        wait_made(app, &d_leaf, StepAddress::Number(1), "d-leaf sync run").await,
        "d-leaf",
    ));
    let g_in_d_task = program::sync_ref(task_id(
        wait_made(app, &g_in_d, StepAddress::Node("sync"), "g-in-d sync run").await,
        "g-in-d",
    ));
    Runs {
        root_task,
        g_child,
        g_child_task,
        d_child,
        region_a,
        d_leaf,
        d_leaf_task,
        g_in_d,
        g_in_d_task,
    }
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "flt03")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let outage = DatabaseOutage::create(&url)
        .await
        .expect("the control database");
    let short_outage = WorkerOutage::create(&url).await;
    let selection = Selection::standard(Program::RegionSync, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[("DATABASE_URL", short_outage.url())])
        .expect("the first worker starts");
    let first_pid = scenario.workers.pid(first);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let killed = live_worker_id(&app, first_pid).await;
    let root = start_run(&app, || {
        program::region_sync_call(
            mode,
            RegionIn {
                region_id: REGION.to_owned(),
            },
        )
    })
    .await;
    for key in FIRST_WAVE_KEYS {
        let _starts = wait_body_starts(&url, "sync", key, 1).await;
    }
    let runs = region_runs(&app, &root).await;
    let first_wave: BTreeMap<&str, program::SyncTaskRef> = [
        (ROOT_KEY, runs.root_task.clone()),
        (GRAPH_LEAF_KEY, runs.g_child_task.clone()),
        (REGION_A_KEY, runs.region_a.clone()),
        (DURABLE_LEAF_KEY, runs.d_leaf_task.clone()),
        (GRAPH_IN_DURABLE_KEY, runs.g_in_d_task.clone()),
    ]
    .into_iter()
    .collect();

    // Step 1: a short outage of W1 alone. A peer keeps its connections and watches the beats of W1. W1 keeps its process,
    // the peer does not recover it, and every attempt stays open on W1.
    let peer = scenario
        .workers
        .start(selection, "peer", &[])
        .expect("the peer starts");
    let _peer_id = live_worker_id(&app, scenario.workers.pid(peer)).await;
    wait_until(
        async || {
            let every_run_waits = last_wake_up_suspended(&app, &root).await
                && last_wake_up_suspended(&app, &runs.g_child).await
                && last_wake_up_suspended(&app, &runs.d_child).await
                && last_wake_up_suspended(&app, &runs.d_leaf).await
                && last_wake_up_suspended(&app, &runs.g_in_d).await;
            every_run_waits.then_some(())
        },
        STEP_BOUND,
        "no wake-up of the region runs",
    )
    .await;
    let seen_beat = worker_beat(&app, &killed).await.last_beat_at;
    let _live = state_at_next_beat(&app, &killed, seen_beat).await;
    tokio::time::sleep(OUTAGE_AFTER_BEAT).await;
    short_outage.begin().await;
    let last_beat = worker_beat(&app, &killed).await.last_beat_at;
    // The fault's duration, not a wait for a state.
    tokio::time::sleep(SHORT_OUTAGE).await;
    assert_eq!(
        worker_beat(&app, &killed).await.last_beat_at,
        last_beat,
        "W1 reached the database in its outage"
    );
    short_outage.end();
    let state_after = state_at_next_beat(&app, &killed, last_beat).await;
    // guarantee: L4
    assert_eq!(
        state_after,
        WorkerStateCode::Live,
        "the state that the peer gave W1 after an outage of {SHORT_OUTAGE:?}"
    );
    // A peer that counted the outage as the start of a death span would act by the end of this wait.
    tokio::time::sleep(DEATH_WATCH_BOUND).await;
    let state_after = worker_beat(&app, &killed).await.state;
    // guarantee: L4
    assert_eq!(
        state_after,
        WorkerStateCode::Live,
        "the state that the peer gave W1 after its death span"
    );
    // guarantee: L5
    assert!(
        scenario.workers.get(first).alive().expect("poll worker"),
        "the worker stopped in an outage of {SHORT_OUTAGE:?}: {}",
        scenario.workers.get(first).log_tail()
    );
    for (key, run) in &first_wave {
        let facts: Vec<AttemptFacts> = invariants::attempts(&app, run).await;
        // guarantee: RR5
        assert!(
            matches!(facts.as_slice(), [AttemptFacts::Open(_)]),
            "{key} after the short outage: {facts:?}"
        );
        // guarantee: L4
        assert!(
            matches!(facts.as_slice(), [AttemptFacts::Open(open)] if open.worker == killed),
            "{key} after the short outage: {facts:?}"
        );
        let state = app
            .state(run)
            .await
            .unwrap_or_else(|reason| panic!("{key} after the short outage: {reason}"));
        // guarantee: W8
        assert!(
            matches!(state.state, TaskRunState::Open(_)),
            "{key} after the short outage: {state:?}"
        );
    }
    let one_each: BTreeMap<invariants::BodyKey, usize> = FIRST_WAVE_KEYS
        .iter()
        .map(|key| (body_key("sync", key), 1))
        .collect();
    invariants::check_body_starts(&url, &one_each).await;
    let peer_exit = scenario
        .workers
        .get(peer)
        .terminate()
        .expect("the exit status of the peer");
    assert_eq!(
        peer_exit,
        WorkerExit::Code(0),
        "{}",
        scenario.workers.get(peer).log_tail()
    );

    // Step 2: a long outage. The worker stops itself; its child processes go with it.
    let began = Instant::now();
    outage.begin().await;
    let _stopped = wait_until(
        async || {
            let alive = scenario.workers.get(first).alive().expect("poll worker");
            (!alive).then_some(())
        },
        LONG_OUTAGE,
        "the worker to stop itself in the long outage",
    )
    .await;
    let exit = scenario
        .workers
        .get(first)
        .terminate()
        .expect("the exit status of the stopped worker");
    match exit {
        WorkerExit::Code(code) => {
            // guarantee: W8
            assert_eq!(
                code, SELF_STOPPED_BY_LIVENESS_EXIT,
                "worker exit code {code}"
            )
        }
        other => panic!("worker exit {other:?}, expected code {SELF_STOPPED_BY_LIVENESS_EXIT}"),
    }
    let elapsed = began.elapsed();
    if elapsed < LONG_OUTAGE {
        tokio::time::sleep(LONG_OUTAGE - elapsed).await;
    }
    outage.end().await;
    let leaked = scenario
        .workers
        .get(first)
        .leaked_children()
        .expect("the leaked children");
    // guarantee: D01p
    assert!(leaked.is_empty(), "child processes still run: {leaked:?}");
    let second = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let second_pid = scenario.workers.pid(second);
    let _second_id = live_worker_id(&app, second_pid).await;
    for key in FIRST_WAVE_KEYS {
        let _starts = wait_body_starts(&url, "sync", key, 2).await;
    }
    ledger::open_gate(&url, SYNC_GATE)
        .await
        .expect("the gate opens");
    let end = match wait_for_end(&app, &root, RECOVERED_WORK_BOUND).await {
        Ok(end) => end,
        Err(failure) => panic!("the region did not complete: {failure}"),
    };
    // guarantee: C21
    assert_eq!(end, expected_region(), "the region value");
    let expected_text = completed_text(&expected_region());
    invariants::check_workflow_end(&app, &root, RunEndKind::Completed, &expected_text).await;

    let leaf = |key: &str| Synced {
        key: key.to_owned(),
    };
    let child_texts: BTreeMap<&str, String> = [
        ("g_child", completed_text(&leaf(GRAPH_LEAF_KEY))),
        ("d_child", expected_text.clone()),
        ("d_leaf", completed_text(&leaf(DURABLE_LEAF_KEY))),
        ("g_in_d", completed_text(&leaf(GRAPH_IN_DURABLE_KEY))),
    ]
    .into_iter()
    .collect();
    invariants::check_workflow_end(
        &app,
        &runs.g_child,
        RunEndKind::Completed,
        child_texts["g_child"].as_str(),
    )
    .await;
    invariants::check_workflow_end(
        &app,
        &runs.d_child,
        RunEndKind::Completed,
        child_texts["d_child"].as_str(),
    )
    .await;
    invariants::check_workflow_end(
        &app,
        &runs.d_leaf,
        RunEndKind::Completed,
        child_texts["d_leaf"].as_str(),
    )
    .await;
    invariants::check_workflow_end(
        &app,
        &runs.g_in_d,
        RunEndKind::Completed,
        child_texts["g_in_d"].as_str(),
    )
    .await;
    let g_child_node = app
        .step(
            &root,
            "g_child".to_owned(),
            program::leaf_graph_definition(),
        )
        .await
        .expect("node g_child");
    match g_child_node.outcome {
        Some(Ok(value)) => assert_eq!(value, leaf(GRAPH_LEAF_KEY), "node g_child"),
        other => panic!("node g_child: {other:?}"),
    }
    let d_child_node = app
        .step(
            &root,
            "d_child".to_owned(),
            program::region_durable_definition(),
        )
        .await
        .expect("node d_child");
    match d_child_node.outcome {
        Some(Ok(value)) => assert_eq!(value, expected_region(), "node d_child"),
        other => panic!("node d_child: {other:?}"),
    }

    invariants::check_effects_once(&url, &effect_set(&[("sync", &STEP_KEYS)])).await;
    invariants::check_body_starts(&url, &expected_body_starts()).await;

    let task_steps: Vec<u32> = invariants::steps(&app, &runs.d_child)
        .await
        .into_iter()
        .filter(|step| step.kind() == perennial::StepKind::Task)
        .map(|step| step.number())
        .collect();
    assert_eq!(
        task_steps.len(),
        2,
        "task steps of region_durable: {task_steps:?}"
    );
    let region_b_id = wait_made(
        &app,
        &runs.d_child,
        StepAddress::Number(task_steps[1]),
        "region-b run",
    )
    .await;
    let region_b = program::sync_ref(task_id(region_b_id, "region-b"));
    let mut ledger_runs = Vec::new();
    for (key, run) in &first_wave {
        let facts = invariants::attempts(&app, run).await;
        assert_eq!(
            invariants::check_lost_then_retried(&facts, &killed, key, true),
            1,
            "{key}: {facts:?}"
        );
        let first_end = attempt_interval(&facts[0]).1;
        assert!(
            attempt_interval(&facts[1]).0 >= first_end,
            "{key}: the retry began before the loss ended: {facts:?}"
        );
        ledger_runs.push(AttemptsOfBody {
            label: body_key("sync", key),
            attempts: facts,
        });
    }
    let region_b_facts: Vec<AttemptFacts> = invariants::attempts(&app, &region_b).await;
    assert_eq!(
        region_b_facts.len(),
        1,
        "region-b attempts {region_b_facts:?}"
    );
    ledger_runs.push(AttemptsOfBody {
        label: body_key("sync", REGION_B_KEY),
        attempts: region_b_facts,
    });
    invariants::check_tokens_grow(&url, "sync", &[]).await;
    check_attempts_match_ledger(&url, &ledger_runs, &[]).await;
    let _ = invariants::check_lost_wake_ups_with(
        &app,
        &runs.g_child,
        &killed,
        invariants::LostWakeUpExpectation::allowing_no_loss(),
    )
    .await;
    let _ = invariants::check_lost_wake_ups_with(
        &app,
        &runs.d_child,
        &killed,
        invariants::LostWakeUpExpectation::allowing_no_loss(),
    )
    .await;
    let _ = invariants::check_lost_wake_ups_with(
        &app,
        &runs.d_leaf,
        &killed,
        invariants::LostWakeUpExpectation::allowing_no_loss(),
    )
    .await;
    let _ = invariants::check_lost_wake_ups_with(
        &app,
        &runs.g_in_d,
        &killed,
        invariants::LostWakeUpExpectation::allowing_no_loss(),
    )
    .await;
    let _root_lost = invariants::check_lost_wake_ups_with(
        &app,
        &root,
        &killed,
        invariants::LostWakeUpExpectation::allowing_no_loss(),
    )
    .await;
    invariants::check_no_stuck_run(&app).await;
    check_fresh_read(program::definitions(mode), &url, &root, &expected_text).await;
    check_fresh_read(
        program::definitions(mode),
        &url,
        &runs.g_child,
        &child_texts["g_child"],
    )
    .await;
    check_fresh_read(
        program::definitions(mode),
        &url,
        &runs.d_child,
        &child_texts["d_child"],
    )
    .await;
    check_fresh_read(
        program::definitions(mode),
        &url,
        &runs.d_leaf,
        &child_texts["d_leaf"],
    )
    .await;
    check_fresh_read(
        program::definitions(mode),
        &url,
        &runs.g_in_d,
        &child_texts["g_in_d"],
    )
    .await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario,
    [Isolated => flt_03_isolated, SharedAsync => flt_03_shared_async]
);
