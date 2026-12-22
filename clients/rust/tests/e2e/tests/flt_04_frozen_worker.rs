//! Scenario FLT-04: a SIGSTOPped worker with durable steps in flight is declared dead, its steps retry on another
//! worker, and it writes nothing when it continues.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use horsies::{
    AttemptEnd, AttemptFacts, BuiltInCode, Client, EndedBy, RunEndKind, WorkerEntry, WorkerId,
    WorkerStateCode,
};
use horsies_e2e::flt_helpers::{DEATH_SPAN_OF_PROFILE, check_fresh_read, start_run};
use horsies_e2e::harness::{Scenario, Signal, WorkerExit, live_worker_id, producer, wait_until};
use horsies_e2e::helpers::{AttemptsOfBody, check_attempts_match_ledger, wait_for_end};
use horsies_e2e::invariants::{
    self, LostWakeUpExpectation, StepAddress, body_key, completed_text, effect_set, task_id,
};
use horsies_e2e::ledger;
use horsies_e2e::liveness::{RECOVERY_BOUND, STEP_BOUND};
use horsies_e2e::programs::batch_import::{
    self as program, BATCH_ID, BatchIn, Batched, IMPORT_GATE, ITEMS, item_key,
};
use horsies_e2e::scenario_per_mode;
use horsies_e2e::selection::{Mode, Program, Selection};
use sysinfo::{Pid, ProcessStatus, ProcessesToUpdate, System};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const WORKER_STOP_BOUND: Duration = Duration::from_secs(30);
const SELF_STOPPED_BY_LIVENESS_EXIT: i32 = 5;
const CLEAN_EXIT: i32 = 0;

fn keys() -> Vec<String> {
    ITEMS.iter().map(|item| item_key(item)).collect()
}

fn worker_tree_pids(worker: &mut horsies_e2e::harness::WorkerProcess) -> BTreeSet<u32> {
    let mut pids = worker.descendants().expect("the children of the worker");
    let _inserted = pids.insert(worker.pid());
    pids
}

async fn wait_starts(
    url: &str,
    prior: usize,
    pids: &BTreeSet<u32>,
    what: &str,
) -> Vec<ledger::BodyStart> {
    let read = async || {
        let starts = invariants::ledger_starts(url, Some("import")).await;
        if starts.len() < prior + ITEMS.len() {
            return None;
        }
        let new = &starts[prior..];
        let all_here =
            new.len() >= ITEMS.len() && new.iter().all(|start| pids.contains(&start.pid));
        all_here.then_some(starts)
    };
    wait_until(read, STEP_BOUND, what).await
}

async fn read_worker_state(app: &Client, worker: &WorkerId) -> Option<WorkerStateCode> {
    let health = app.ops().health().await.ok()?;
    health.workers.into_iter().find_map(|entry| match entry {
        WorkerEntry::Reported(facts) if &facts.id == worker => Some(facts.state),
        WorkerEntry::Reported(_) | WorkerEntry::WithoutSnapshot { .. } => None,
    })
}

async fn wait_worker_state(app: &Client, worker: &WorkerId, target: WorkerStateCode, what: &str) {
    let read = async || {
        let state = read_worker_state(app, worker).await;
        (state == Some(target)).then_some(())
    };
    wait_until(read, STEP_BOUND, what).await;
}

fn process_is_stopped(pid: u32) -> bool {
    let mut system = System::new().expect("the process table");
    let _updated = system.refresh_processes(ProcessesToUpdate::All, true);
    match system.process(Pid::from_u32(pid)) {
        Some(process) => matches!(process.status(), ProcessStatus::Stop),
        None => false,
    }
}

async fn wait_process_exit(
    scenario: &mut Scenario,
    worker: horsies_e2e::harness::WorkerRef,
    bound: Duration,
) -> WorkerExit {
    let _wait = wait_until(
        async || {
            let alive = scenario.workers.get(worker).alive().expect("poll worker");
            (!alive).then_some(())
        },
        bound,
        "the exit of the worker",
    )
    .await;
    scenario
        .workers
        .get(worker)
        .terminate()
        .expect("the exit status of the worker")
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "flt04")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::BatchImport, mode);
    let w1 = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let w1_id = live_worker_id(&app, scenario.workers.pid(w1)).await;
    let root = start_run(&app, || {
        program::batch_import_call(
            mode,
            BatchIn {
                batch_id: BATCH_ID.to_owned(),
                items: ITEMS.iter().map(|item| (*item).to_owned()).collect(),
            },
        )
    })
    .await;
    let w1_pids = worker_tree_pids(scenario.workers.get(w1));
    let starts_w1 = wait_starts(&url, 0, &w1_pids, "six import bodies of W1 at the gate").await;
    // guarantee: L3
    assert_eq!(starts_w1.len(), ITEMS.len(), "{starts_w1:?}");

    let w2 = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let w2_id = live_worker_id(&app, scenario.workers.pid(w2)).await;
    let w2_pids = worker_tree_pids(scenario.workers.get(w2));

    let stopped_at = Instant::now();
    scenario
        .workers
        .get(w1)
        .signal_tree(Signal::Stop)
        .expect("the freeze of W1");
    let starts_both = wait_starts(
        &url,
        ITEMS.len(),
        &w2_pids,
        "six retried import bodies of W2 at the gate",
    )
    .await;
    // guarantee: L16
    assert!(
        stopped_at.elapsed() >= DEATH_SPAN_OF_PROFILE,
        "W1 was declared dead before its death span"
    );
    // guarantee: RR5
    assert!(
        process_is_stopped(scenario.workers.pid(w1)),
        "W1 was not frozen at the recovery"
    );
    let mut expected_keys = keys();
    expected_keys.sort();
    let mut first_keys: Vec<String> = starts_both[..ITEMS.len()]
        .iter()
        .map(|start| start.key.clone())
        .collect();
    first_keys.sort();
    let mut second_keys: Vec<String> = starts_both[ITEMS.len()..]
        .iter()
        .map(|start| start.key.clone())
        .collect();
    second_keys.sort();
    // guarantee: C20
    assert_eq!(first_keys, expected_keys, "{starts_both:?}");
    // guarantee: E1
    assert_eq!(second_keys, expected_keys, "{starts_both:?}");

    ledger::open_gate(&url, IMPORT_GATE)
        .await
        .expect("the gate opens");
    let end = match wait_for_end(&app, &root, RECOVERY_BOUND).await {
        Ok(end) => end,
        Err(failure) => panic!("the import did not complete: {failure}"),
    };
    let expected = Batched { count: ITEMS.len() };
    // guarantee: L1
    assert_eq!(end, expected, "the import value");
    let expected_text = completed_text(&expected);
    invariants::check_workflow_end(&app, &root, RunEndKind::Completed, &expected_text).await;
    check_fresh_read(program::definitions(mode), &url, &root, &expected_text).await;

    let mut step_runs: BTreeMap<String, program::ImportTaskRef> = BTreeMap::new();
    for (number, key) in keys().into_iter().enumerate() {
        let number = u32::try_from(number + 1).expect("step number");
        let made = wait_until(
            async || invariants::step_run_id(&app, &root, StepAddress::Number(number)).await,
            STEP_BOUND,
            &format!("the run of step {number}"),
        )
        .await;
        let id = task_id(made, &format!("step {number}"));
        let _previous = step_runs.insert(key, program::import_task_ref(id));
    }
    let mut ledger_runs = Vec::new();
    for (key, run) in &step_runs {
        let facts = invariants::attempts(&app, run).await;
        // guarantee: L6
        assert_eq!(facts.len(), 2, "{key}: {facts:?}");
        match &facts[0] {
            AttemptFacts::Ended(ended) => {
                // guarantee: L9
                assert_eq!(ended.worker, w1_id, "{key}: {:?}", ended);
                match &ended.end {
                    AttemptEnd::EndedByHorsies { code, ended_by, .. } => {
                        assert_eq!(
                            *code,
                            horsies::AttemptEndCode::BuiltIn(BuiltInCode::AttemptLostWithWorker),
                            "{key}"
                        );
                        assert_eq!(*ended_by, EndedBy::Recovery, "{key}");
                    }
                    other => panic!("{key}: {other:?}"),
                }
            }
            other => panic!("{key}: {other}"),
        }
        match &facts[1] {
            AttemptFacts::Ended(ended) => {
                assert_eq!(ended.worker, w2_id, "{key}: {:?}", ended);
                assert!(
                    matches!(ended.end, AttemptEnd::Completed { .. }),
                    "{key}: {:?}",
                    ended.end
                );
            }
            other => panic!("{key}: {other}"),
        }
        ledger_runs.push(AttemptsOfBody {
            label: body_key("import", key),
            attempts: facts,
        });
    }
    let keys_vec = keys();
    let key_refs: Vec<&str> = keys_vec.iter().map(String::as_str).collect();
    let expected_effects = effect_set(&[("import", &key_refs)]);
    invariants::check_effects_once(&url, &expected_effects).await;
    let expected_starts: BTreeMap<invariants::BodyKey, usize> = keys_vec
        .iter()
        .map(|key| (body_key("import", key), 2))
        .collect();
    invariants::check_body_starts(&url, &expected_starts).await;
    let attempts_by_key: BTreeMap<String, Vec<AttemptFacts>> = ledger_runs
        .iter()
        .map(|run| (run.label.1.clone(), run.attempts.clone()))
        .collect();
    invariants::check_tokens_grow_with_keys(&url, "import", &[], &attempts_by_key).await;
    check_attempts_match_ledger(&url, &ledger_runs, &[]).await;
    // Make the late write of each frozen attempt with the exact attempt facts it recorded: the retry holds the fence
    // of the operation key, so the effect ledger refuses the stale write and keeps it as a refusal (C20, E1).
    for start in &starts_w1 {
        ledger::apply_effect_at(
            &url,
            "import",
            &start.key,
            &ledger::BodyAttempt {
                operation_key: start.operation_key.clone(),
                attempt: start.attempt,
                fencing_token: start.fencing_token,
            },
        )
        .await
        .expect("apply the late write of the frozen attempt");
    }
    let expected_refusals: Vec<(&str, &str, u32)> = keys_vec
        .iter()
        .map(|key| ("import", key.as_str(), 1))
        .collect();
    let _refused = invariants::check_refusals(&url, &expected_refusals).await;
    let attempt_slices: Vec<&[AttemptFacts]> = ledger_runs
        .iter()
        .map(|run| run.attempts.as_slice())
        .collect();
    let _lost = invariants::check_lost_wake_ups_with(
        &app,
        &root,
        &w1_id,
        LostWakeUpExpectation {
            expected_code: horsies::WakeUpEndCode::WorkerLost,
            attempts: &attempt_slices,
            require_loss: true,
        },
    )
    .await;
    invariants::check_no_stuck_run(&app).await;

    let snapshot_attempts = async || {
        let mut snapshot = Vec::new();
        for (key, run) in &step_runs {
            let facts = invariants::attempts(&app, run).await;
            snapshot.push(format!("{key}: {facts:?}"));
        }
        snapshot
    };
    let attempts_before: Vec<String> = snapshot_attempts().await;
    let effects_before = ledger::effects(&url).await.expect("effects read");
    let starts_before = invariants::ledger_starts(&url, Some("import")).await;
    scenario
        .workers
        .get(w1)
        .signal_tree(Signal::Continue)
        .expect("the continuation of W1");
    let exit = wait_process_exit(&mut scenario, w1, WORKER_STOP_BOUND).await;
    match exit {
        WorkerExit::Code(code) => {
            assert_eq!(code, SELF_STOPPED_BY_LIVENESS_EXIT, "W1 exit code {code}")
        }
        other => panic!("W1 exit {other:?}"),
    }
    let leaked = scenario
        .workers
        .get(w1)
        .leaked_children()
        .expect("the leaked children of W1");
    assert!(leaked.is_empty(), "W1 left child processes: {leaked:?}");
    let state = read_worker_state(&app, &w1_id).await;
    assert!(
        state.is_none() || state == Some(WorkerStateCode::DeclaredDead),
        "W1 state after resume: {state:?}"
    );
    assert_eq!(
        snapshot_attempts().await,
        attempts_before,
        "W1 changed an attempt after it resumed"
    );
    let effects_after = ledger::effects(&url).await.expect("effects read");
    assert_eq!(
        effects_after, effects_before,
        "W1 applied an effect after it resumed"
    );
    let starts_after = invariants::ledger_starts(&url, Some("import")).await;
    assert_eq!(
        starts_after, starts_before,
        "W1 started a body after it resumed"
    );
    let _refused = invariants::check_refusals(&url, &expected_refusals).await;
    invariants::check_effects_once(&url, &expected_effects).await;
    invariants::check_no_stuck_run(&app).await;

    let w2_exit = scenario
        .workers
        .get(w2)
        .terminate()
        .expect("the exit status of W2");
    match w2_exit {
        WorkerExit::Code(code) => assert_eq!(code, CLEAN_EXIT, "W2 exit code {code}"),
        other => panic!("W2 exit {other:?}"),
    }
    let leaked = scenario
        .workers
        .get(w2)
        .leaked_children()
        .expect("the leaked children of W2");
    assert!(leaked.is_empty(), "W2 left child processes: {leaked:?}");
    wait_worker_state(
        &app,
        &w2_id,
        WorkerStateCode::Stopped,
        "W2 STOPPED after a clean stop",
    )
    .await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario,
    [Isolated => flt_04_isolated, SharedAsync => flt_04_shared_async]
);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flt_04_health_reads_the_frozen_worker_declared_dead() {
    let mut scenario = Scenario::start(WORKER, "flt04health")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let mode = Mode::SharedAsync;
    let selection = Selection::standard(Program::BatchImport, mode);
    let w1 = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let w1_id = live_worker_id(&app, scenario.workers.pid(w1)).await;
    let w2 = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    scenario
        .workers
        .get(w1)
        .signal_tree(Signal::Stop)
        .expect("the freeze of W1");
    let read = async || match app.ops().health().await {
        Ok(report) => {
            let found = report.workers.iter().find_map(|entry| match entry {
                WorkerEntry::Reported(facts) if facts.id == w1_id => Some(facts.state),
                WorkerEntry::Reported(_) | WorkerEntry::WithoutSnapshot { .. } => None,
            });
            match found {
                None => Some(("absent", None)),
                Some(WorkerStateCode::Live) => None,
                Some(state) => Some(("state", Some(state))),
            }
        }
        Err(_) => None,
    };
    let seen = wait_until(
        read,
        RECOVERY_BOUND,
        "the health read of frozen W1 after its declaration",
    )
    .await;
    if scenario.workers.get(w1).alive().expect("poll W1") {
        scenario
            .workers
            .get(w1)
            .signal_tree(Signal::Continue)
            .expect("the continuation of W1");
    }
    let _exit = wait_process_exit(&mut scenario, w1, WORKER_STOP_BOUND).await;
    assert_eq!(
        seen,
        ("state", Some(WorkerStateCode::DeclaredDead)),
        "ops.health read {seen:?} of frozen W1 after its declaration, expected DECLARED_DEAD"
    );
    let w2_exit = scenario
        .workers
        .get(w2)
        .terminate()
        .expect("the exit status of W2");
    match w2_exit {
        WorkerExit::Code(code) => assert_eq!(code, CLEAN_EXIT, "W2 exit code {code}"),
        other => panic!("W2 exit {other:?}"),
    }
    let leaked = scenario
        .workers
        .get(w2)
        .leaked_children()
        .expect("the leaked children of W2");
    assert!(leaked.is_empty(), "W2 left child processes: {leaked:?}");
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
