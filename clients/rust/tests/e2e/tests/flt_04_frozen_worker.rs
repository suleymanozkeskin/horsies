//! Scenario FLT-04: a SIGSTOPped worker with durable steps in flight is declared dead, its steps retry on another
//! worker, and it writes nothing when it continues.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use perennial::{
    AttemptEnd, AttemptFacts, BuiltInCode, Client, EndedBy, RunEndKind, StepKind, WakeUpEndCode,
    WorkerEntry, WorkerId, WorkerStateCode,
};
use perennial_e2e::claim_writes::{
    AttemptClaim, WriteAnswer, attempt_claim, end_attempt, end_inline_attempt, end_wake_up,
    inline_attempt, wake_up_claim,
};
use perennial_e2e::exit_watch::ExitWatch;
use perennial_e2e::flt_helpers::{
    DEATH_SPAN_OF_PROFILE, RECOVERY_SPAN_OF_PROFILE, check_fresh_read, start_run,
};
use perennial_e2e::harness::{
    Scenario, Signal, WorkerExit, live_worker_id, producer, wait_until, when_range_open,
};
use perennial_e2e::helpers::{AttemptsOfBody, check_attempts_match_ledger, wait_for_end};
use perennial_e2e::invariants::{
    self, LostWakeUpExpectation, StepAddress, body_key, completed_text, effect_set, task_id,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::{RECOVERY_BOUND, STEP_BOUND};
use perennial_e2e::programs::batch_import::{
    self as program, BATCH_ID, BatchIn, Batched, IMPORT_GATE, ITEMS, item_key,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};
use sysinfo::{Pid, ProcessStatus, ProcessesToUpdate, System};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const WORKER_STOP_BOUND: Duration = Duration::from_secs(30);
const SELF_STOPPED_BY_LIVENESS_EXIT: i32 = 5;
const CLEAN_EXIT: i32 = 0;

fn keys() -> Vec<String> {
    ITEMS.iter().map(|item| item_key(item)).collect()
}

fn worker_tree_pids(worker: &mut perennial_e2e::harness::WorkerProcess) -> BTreeSet<u32> {
    let mut pids = worker.descendants().expect("the children of the worker");
    let _inserted = pids.insert(worker.pid());
    pids
}

/// Waits until every body start after the first `prior` ones is in a process of `worker`, and there are enough of them.
/// The process tree is read at each look: a child process that starts later belongs to the worker too.
async fn wait_starts(
    url: &str,
    prior: usize,
    worker: &mut perennial_e2e::harness::WorkerProcess,
    what: &str,
) -> Vec<ledger::BodyStart> {
    let read = async || {
        let starts = invariants::ledger_starts(url, Some("import")).await;
        if starts.len() < prior + ITEMS.len() {
            return None;
        }
        let pids = worker_tree_pids(worker);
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

/// The task runs of the six import steps of `root`, by the key of their item, once each step made its run.
async fn import_step_runs(
    app: &Client,
    root: &program::BatchImportRef,
) -> BTreeMap<String, program::ImportTaskRef> {
    let mut step_runs = BTreeMap::new();
    for (index, key) in keys().into_iter().enumerate() {
        let number = u32::try_from(index + 1).expect("a step number");
        let made = wait_until(
            async || invariants::step_run_id(app, root, StepAddress::Number(number)).await,
            STEP_BOUND,
            &format!("the run of step {number}"),
        )
        .await;
        let id = task_id(made, &format!("step {number}"));
        let _previous = step_runs.insert(key, program::import_task_ref(id));
    }
    step_runs
}

async fn attempts_by_key(
    app: &Client,
    step_runs: &BTreeMap<String, program::ImportTaskRef>,
) -> BTreeMap<String, Vec<AttemptFacts>> {
    let mut attempts = BTreeMap::new();
    for (key, run) in step_runs {
        let _previous = attempts.insert(key.clone(), invariants::attempts(app, run).await);
    }
    attempts
}

/// Each step has two attempts: the frozen `w1` lost the first, and `w2` completed the second.
fn check_step_attempts(
    attempts: &BTreeMap<String, Vec<AttemptFacts>>,
    w1: &WorkerId,
    w2: &WorkerId,
) {
    for (key, facts) in attempts {
        // guarantee: L6
        assert_eq!(facts.len(), 2, "{key}: {facts:?}");
        match &facts[0] {
            AttemptFacts::Ended(ended) => {
                assert_eq!(&ended.worker, w1, "{key}: {ended:?}");
                match &ended.end {
                    AttemptEnd::EndedByEngine { code, ended_by, .. } => {
                        assert_eq!(
                            *code,
                            perennial::AttemptEndCode::BuiltIn(BuiltInCode::AttemptLostWithWorker),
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
                assert_eq!(&ended.worker, w2, "{key}: {ended:?}");
                assert!(
                    matches!(ended.end, AttemptEnd::Completed { .. }),
                    "{key}: {:?}",
                    ended.end
                );
            }
            other => panic!("{key}: {other}"),
        }
    }
}

async fn wait_process_exit(
    scenario: &mut Scenario,
    worker: perennial_e2e::harness::WorkerRef,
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
    let starts_w1 = wait_starts(
        &url,
        0,
        scenario.workers.get(w1),
        "six import bodies of W1 at the gate",
    )
    .await;
    assert_eq!(starts_w1.len(), ITEMS.len(), "{starts_w1:?}");

    let w2 = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let w2_id = live_worker_id(&app, scenario.workers.pid(w2)).await;

    let step_runs = import_step_runs(&app, &root).await;
    let mut claims_of_w1: BTreeMap<String, AttemptClaim> = BTreeMap::new();
    for (key, run) in &step_runs {
        let _previous = claims_of_w1.insert(key.clone(), attempt_claim(&url, run.id()).await);
    }

    let stopped_at = Instant::now();
    scenario
        .workers
        .get(w1)
        .signal_tree(Signal::Stop)
        .expect("the freeze of W1");
    let starts_both = wait_starts(
        &url,
        ITEMS.len(),
        scenario.workers.get(w2),
        "six retried import bodies of W2 at the gate",
    )
    .await;
    // guarantee: L16
    assert!(
        stopped_at.elapsed() >= RECOVERY_SPAN_OF_PROFILE,
        "an attempt of W1 was retried before the settle span"
    );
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
    assert_eq!(first_keys, expected_keys, "{starts_both:?}");
    assert_eq!(second_keys, expected_keys, "{starts_both:?}");

    // The end write of each frozen attempt of W1, while W2 holds the claim of the retry at its gate: the row is there and
    // it is begun, so only the claim fence of Perennial can refuse the write.
    let attempts_at_gate = attempts_by_key(&app, &step_runs).await;
    let history_at_gate = invariants::history(&app, &root).await;
    let mut answers = BTreeMap::new();
    for (key, claim) in &claims_of_w1 {
        let _previous = answers.insert(key.clone(), end_attempt(&url, claim).await);
    }
    let all_refused: BTreeMap<String, WriteAnswer> = keys()
        .into_iter()
        .map(|key| (key, WriteAnswer::LostClaim))
        .collect();
    // guarantee: C20
    // guarantee: E1
    // guarantee: RR5
    assert_eq!(
        answers, all_refused,
        "the end write of a frozen attempt was not refused"
    );
    // guarantee: C20
    // guarantee: E1
    // guarantee: RR5
    assert_eq!(
        attempts_by_key(&app, &step_runs).await,
        attempts_at_gate,
        "the refused end write changed an attempt"
    );
    assert_eq!(
        invariants::history(&app, &root).await,
        history_at_gate,
        "the refused end write changed the history of the run"
    );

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
    let attempts = attempts_by_key(&app, &step_runs).await;
    check_step_attempts(&attempts, &w1_id, &w2_id);
    let ledger_runs: Vec<AttemptsOfBody> = attempts
        .iter()
        .map(|(key, facts)| AttemptsOfBody {
            label: body_key("import", key),
            attempts: facts.clone(),
        })
        .collect();
    let keys_vec = keys();
    let key_refs: Vec<&str> = keys_vec.iter().map(String::as_str).collect();
    let expected_effects = effect_set(&[("import", &key_refs)]);
    invariants::check_effects_once(&url, &expected_effects).await;
    let expected_starts: BTreeMap<invariants::BodyKey, usize> = keys_vec
        .iter()
        .map(|key| (body_key("import", key), 2))
        .collect();
    invariants::check_body_starts(&url, &expected_starts).await;
    invariants::check_tokens_grow_with_keys(&url, "import", &[], &attempts).await;
    check_attempts_match_ledger(&url, &ledger_runs, &[]).await;
    // Make the late write of each frozen attempt with the exact attempt facts it recorded: the retry holds the fence
    // of the operation key, so the effect ledger refuses the stale write and keeps it as a refusal.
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
            expected_code: perennial::WakeUpEndCode::WorkerLost,
            attempts: &attempt_slices,
            require_loss: true,
        },
    )
    .await;
    invariants::check_no_stuck_run(&app).await;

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
        attempts_by_key(&app, &step_runs).await,
        attempts,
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

const DB_STEP_BACKEND_QUERY: &str = "SELECT a.pid FROM pg_stat_activity a \
JOIN pg_locks l ON l.pid = a.pid JOIN pg_class c ON c.oid = l.relation \
WHERE a.datname = current_database() AND a.pid <> pg_backend_pid() \
  AND a.state = 'idle in transaction' AND l.locktype = 'relation' AND l.granted \
  AND c.relname = 'e2e_ledger_rows' AND l.mode = 'RowExclusiveLock' ORDER BY a.pid LIMIT 1";

const FROZEN_ENTRY: &str = "frozen-inline";

fn frozen_posted() -> program_ledger::Posted {
    program_ledger::Posted {
        entry_id: FROZEN_ENTRY.to_owned(),
        fee: "COMPLETED Fee".to_owned(),
        fx: "COMPLETED FxQuote".to_owned(),
        limits: "FEE_SERVICE_BUSY".to_owned(),
        sign: "COMPLETED Signed".to_owned(),
        stamp: "COMPLETED Stamped".to_owned(),
        entry: "COMPLETED EntryPosted".to_owned(),
        reject: "ENTRY_REJECTED".to_owned(),
        flaky: "COMPLETED EntryFlaked".to_owned(),
        bad: "UNHANDLED_EXCEPTION".to_owned(),
    }
}

use perennial_e2e::programs::ledger_posting as program_ledger;

async fn wait_db_step_backend(url: &str, what: &str) -> i32 {
    let client = ledger::connect(url)
        .await
        .expect("connect for the backend read");
    wait_until(
        async || {
            let rows = client
                .query(DB_STEP_BACKEND_QUERY, &[])
                .await
                .expect("the database-step backend query");
            rows.first().map(|row| row.get::<_, i32>(0))
        },
        RECOVERY_BOUND,
        what,
    )
    .await
}

async fn wait_backend_gone(url: &str, backend_pid: i32, what: &str) {
    let client = ledger::connect(url)
        .await
        .expect("connect for the backend read");
    let _wait = wait_until(
        async || {
            let rows = client
                .query(
                    "SELECT pid FROM pg_stat_activity WHERE pid = $1",
                    &[&backend_pid],
                )
                .await
                .expect("the backend read");
            rows.is_empty().then_some(())
        },
        DEATH_SPAN_OF_PROFILE,
        what,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flt_04_frozen_wake_up_inside_inline_step_is_replaced_and_late_writes_are_fenced() {
    let mut scenario = Scenario::start(WORKER, "flt04_inline")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let mode = Mode::SharedAsync;
    let selection = Selection::standard(Program::LedgerPosting, mode);
    program_ledger::install_rows(&url).await;
    ledger::open_gate(&url, program_ledger::GATE_SIGN)
        .await
        .expect("sign gate opens");
    ledger::open_gate(&url, program_ledger::GATE_POST_ENTRY)
        .await
        .expect("db gate opens");
    let w1 = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let app = producer(program_ledger::definitions(mode), &url).expect("the producer");
    let w1_id = live_worker_id(&app, scenario.workers.pid(w1)).await;
    let started = when_range_open(async || {
        app.start(program_ledger::post_ledger_call(
            mode,
            program_ledger::PostingRef {
                entry_id: FROZEN_ENTRY.to_owned(),
            },
        ))
        .await
    })
    .await;
    let run = match started {
        perennial::StartOutcome::Started(started) => started.run,
        other => panic!("start post_ledger: {other:?}"),
    };
    let first = wait_until(
        async || {
            let starts = invariants::ledger_starts(&url, Some("stamp")).await;
            (!starts.is_empty()).then_some(starts)
        },
        RECOVERY_BOUND,
        "the stamp body of W1 at its gate",
    )
    .await;
    // guarantee: D09p
    assert_eq!(first[0].attempt, 1, "{first:?}");
    let w1_pids = worker_tree_pids(scenario.workers.get(w1));
    assert!(w1_pids.contains(&first[0].pid), "{first:?}");
    let wake_up_of_w1 = wake_up_claim(&url, run.id()).await;
    let stamp_of_w1 = inline_attempt(&url, &wake_up_of_w1, first[0].attempt).await;
    let stopped_at = Instant::now();
    scenario
        .workers
        .get(w1)
        .signal_tree(Signal::Stop)
        .expect("the freeze of W1");
    let w2 = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let starts = wait_until(
        async || {
            let starts = invariants::ledger_starts(&url, Some("stamp")).await;
            (starts.len() >= 2).then_some(starts)
        },
        RECOVERY_BOUND,
        "the retried stamp body of W2 at its gate",
    )
    .await;
    let w2_pids = worker_tree_pids(scenario.workers.get(w2));
    let second = starts[1..]
        .iter()
        .find(|start| w2_pids.contains(&start.pid))
        .cloned()
        .expect("the retried stamp body ran in W2's tree");
    assert!(
        stopped_at.elapsed() >= RECOVERY_SPAN_OF_PROFILE,
        "an attempt of W1 was retried before the settle span"
    );
    assert!(
        process_is_stopped(scenario.workers.pid(w1)),
        "W1 was not frozen at the recovery"
    );
    // The late writes of the frozen wake-up, while W2 holds the wake-up claim inside the retried step: the end of its
    // inline attempt, then the end of the wake-up itself.
    let history_at_gate = invariants::history(&app, &run).await;
    let claim_of_w2 = wake_up_claim(&url, run.id()).await;
    let attempt_answer = end_inline_attempt(&url, &stamp_of_w1).await;
    // guarantee: C20
    // guarantee: RR5
    assert_eq!(
        attempt_answer,
        WriteAnswer::LostClaim,
        "the end of the lost inline attempt was not refused"
    );
    let wake_up_answer = end_wake_up(&url, &wake_up_of_w1).await;
    // guarantee: E1
    // guarantee: RR5
    assert_eq!(
        wake_up_answer,
        WriteAnswer::LostClaim,
        "the end of the lost wake-up was not refused"
    );
    // guarantee: E1
    assert_eq!(
        wake_up_claim(&url, run.id()).await,
        claim_of_w2,
        "the refused wake-up end changed the claim of W2"
    );
    assert_eq!(
        invariants::history(&app, &run).await,
        history_at_gate,
        "a refused late write changed the history of the run"
    );
    // guarantee: D10p
    assert_eq!(second.operation_key, first[0].operation_key);
    let w2_id = live_worker_id(&app, scenario.workers.pid(w2)).await;
    ledger::open_gate(&url, program_ledger::GATE_STAMP)
        .await
        .expect("stamp gate opens");
    let end = match wait_for_end(&app, &run, RECOVERY_BOUND).await {
        Ok(end) => end,
        Err(failure) => panic!("the frozen inline run did not complete: {failure}"),
    };
    let expected = frozen_posted();
    assert_eq!(end, expected, "the posting value");
    let end_text = completed_text(&expected);
    invariants::check_workflow_end(&app, &run, RunEndKind::Completed, &end_text).await;
    check_fresh_read(program_ledger::definitions(mode), &url, &run, &end_text).await;
    let entry_keys = [FROZEN_ENTRY];
    let expected_effects = effect_set(&[
        ("fee", &entry_keys),
        ("fx", &entry_keys),
        ("sign", &entry_keys),
        ("stamp", &entry_keys),
        ("notify", &entry_keys),
        ("reconcile", &entry_keys),
    ]);
    invariants::check_effects_once(&url, &expected_effects).await;
    let mut starts = BTreeMap::new();
    for (body, count) in [
        ("compute_fee", 3),
        ("quote_fx", 2),
        ("check_limits", 2),
        ("sign", 1),
        ("stamp", 2),
        ("notify", 1),
        ("reconcile", 1),
        (program_ledger::POST_ENTRY_OPEN, 1),
    ] {
        let _ = starts.insert(body_key(body, FROZEN_ENTRY), count);
    }
    invariants::check_body_starts(&url, &starts).await;
    let stable = invariants::check_operation_key_stable(&url, "stamp", FROZEN_ENTRY).await;
    // guarantee: D10p
    assert!(!stable.is_empty(), "the stamp operation key is empty");
    let inline_numbers: Vec<u32> = invariants::steps(&app, &run)
        .await
        .into_iter()
        .filter(|step| step.kind() == StepKind::InlineTask)
        .map(|step| step.number())
        .collect();
    assert_eq!(inline_numbers.len(), 5, "{inline_numbers:?}");
    let made = invariants::step_run_id(&app, &run, StepAddress::Number(inline_numbers[4]))
        .await
        .unwrap_or_else(|| panic!("the stamp step made no run"));
    let stamp_ref = program_ledger::stamp_ref(task_id(made, "stamp"));
    let attempts = invariants::attempts(&app, &stamp_ref).await;
    assert_eq!(attempts.len(), 2, "{attempts:?}");
    match &attempts[0] {
        AttemptFacts::Ended(ended) => {
            assert_eq!(ended.worker, w1_id, "{ended:?}");
            match &ended.end {
                AttemptEnd::EndedByEngine { code, ended_by, .. } => {
                    assert_eq!(
                        *code,
                        perennial::AttemptEndCode::BuiltIn(BuiltInCode::AttemptLostWithWorker)
                    );
                    assert_eq!(*ended_by, EndedBy::Recovery);
                }
                other => panic!("stamp end: {other:?}"),
            }
        }
        other => panic!("stamp attempt: {other:?}"),
    }
    match &attempts[1] {
        AttemptFacts::Ended(ended) => {
            assert!(
                matches!(ended.end, AttemptEnd::Completed { .. }),
                "{ended:?}"
            );
            // guarantee: D59p
            assert_eq!(ended.worker, w2_id, "{ended:?}");
        }
        other => panic!("stamp retry attempt: {other:?}"),
    }
    let wake_ups_before =
        invariants::check_wake_ups_serial(&invariants::history(&app, &run).await, &run);
    assert!(!wake_ups_before.is_empty(), "the run has no end wake-up");
    let lost = invariants::check_lost_wake_ups_with(
        &app,
        &run,
        &w1_id,
        LostWakeUpExpectation {
            expected_code: WakeUpEndCode::WorkerLost,
            attempts: &[&attempts],
            require_loss: true,
        },
    )
    .await;
    assert_eq!(
        lost, 1,
        "the frozen run lost {lost} wake-ups on W1, expected 1"
    );
    check_attempts_match_ledger(
        &url,
        &[AttemptsOfBody {
            label: body_key("stamp", FROZEN_ENTRY),
            attempts: attempts.clone(),
        }],
        &[],
    )
    .await;
    invariants::check_no_stuck_run(&app).await;
    let effects_before = ledger::effects(&url).await.expect("effects read");
    let body_starts_before = invariants::ledger_starts(&url, None).await;
    let attempts_before = invariants::attempts(&app, &stamp_ref).await;
    let events_before = format!("{:?}", invariants::history(&app, &run).await);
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
        .expect("leaked children");
    assert!(leaked.is_empty(), "W1 left child processes: {leaked:?}");
    let state = read_worker_state(&app, &w1_id).await;
    assert!(
        state.is_none() || state == Some(WorkerStateCode::DeclaredDead),
        "W1 state after resume: {state:?}"
    );
    assert_eq!(
        ledger::effects(&url).await.expect("effects read"),
        effects_before,
        "W1 applied an effect after it resumed"
    );
    assert_eq!(
        invariants::ledger_starts(&url, None).await,
        body_starts_before,
        "W1 started a body after it resumed"
    );
    // guarantee: C20
    assert_eq!(
        invariants::attempts(&app, &stamp_ref).await,
        attempts_before,
        "W1 changed the stamp attempts after it resumed"
    );
    // guarantee: E1
    assert_eq!(
        format!("{:?}", invariants::history(&app, &run).await),
        events_before,
        "W1 committed a late event after it resumed"
    );
    assert!(
        ledger::repeats(&url)
            .await
            .expect("repeats read")
            .is_empty()
    );
    invariants::check_effects_once(&url, &expected_effects).await;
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
        .expect("leaked children");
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flt_04_frozen_worker_holding_database_step_transaction_recovers_after_server_ends_its_session()
 {
    let mut scenario = Scenario::start(WORKER, "flt04_dbstep")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let mode = Mode::SharedAsync;
    let selection = Selection::standard(Program::LedgerPosting, mode);
    program_ledger::install_rows(&url).await;
    ledger::open_gate(&url, program_ledger::GATE_SIGN)
        .await
        .expect("sign gate opens");
    ledger::open_gate(&url, program_ledger::GATE_STAMP)
        .await
        .expect("stamp gate opens");
    let w1 = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let app = producer(program_ledger::definitions(mode), &url).expect("the producer");
    let w1_id = live_worker_id(&app, scenario.workers.pid(w1)).await;
    let started = when_range_open(async || {
        app.start(program_ledger::post_ledger_call(
            mode,
            program_ledger::PostingRef {
                entry_id: FROZEN_ENTRY.to_owned(),
            },
        ))
        .await
    })
    .await;
    let run = match started {
        perennial::StartOutcome::Started(started) => started.run,
        other => panic!("start post_ledger: {other:?}"),
    };
    let first_open = wait_until(
        async || {
            let starts =
                invariants::ledger_starts(&url, Some(program_ledger::POST_ENTRY_OPEN)).await;
            (!starts.is_empty()).then_some(starts)
        },
        RECOVERY_BOUND,
        "post_entry holding its transaction open",
    )
    .await;
    let w1_pids = worker_tree_pids(scenario.workers.get(w1));
    assert!(w1_pids.contains(&first_open[0].pid), "{first_open:?}");
    let backend_pid = wait_db_step_backend(&url, "the database-step transaction open").await;
    let stopped_at = Instant::now();
    scenario
        .workers
        .get(w1)
        .signal_tree(Signal::Stop)
        .expect("the freeze of W1");
    let w2 = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    wait_backend_gone(
        &url,
        backend_pid,
        "the server ends the frozen W1 session of the open database step",
    )
    .await;
    let starts_count = wait_until(
        async || {
            let count = program_ledger::db_step_starts(&url)
                .await
                .get("post_entry")
                .copied()
                .unwrap_or(0);
            (count >= 2).then_some(count)
        },
        RECOVERY_BOUND,
        "the retried post_entry body of W2 in its transaction",
    )
    .await;
    assert_eq!(starts_count, 2);
    assert!(
        stopped_at.elapsed() >= RECOVERY_SPAN_OF_PROFILE,
        "an attempt of W1 was retried before the settle span"
    );
    assert!(
        process_is_stopped(scenario.workers.pid(w1)),
        "W1 was not frozen at the recovery"
    );
    assert!(
        program_ledger::ledger_rows(&url).await.is_empty(),
        "a database step row committed while its gate stayed closed"
    );
    let w2_id = live_worker_id(&app, scenario.workers.pid(w2)).await;
    ledger::open_gate(&url, program_ledger::GATE_POST_ENTRY)
        .await
        .expect("db gate opens");
    let end = match wait_for_end(&app, &run, RECOVERY_BOUND).await {
        Ok(end) => end,
        Err(failure) => panic!("the frozen database-step run did not complete: {failure}"),
    };
    let expected = frozen_posted();
    assert_eq!(end, expected, "the posting value");
    let end_text = completed_text(&expected);
    invariants::check_workflow_end(&app, &run, RunEndKind::Completed, &end_text).await;
    check_fresh_read(program_ledger::definitions(mode), &url, &run, &end_text).await;
    let rows = program_ledger::ledger_rows(&url).await;
    // guarantee: O13p
    assert_eq!(
        rows,
        vec![
            (FROZEN_ENTRY.to_owned(), "flaky".to_owned(), 2),
            (FROZEN_ENTRY.to_owned(), "post".to_owned(), 2),
        ],
        "{rows:?}"
    );
    let expected_db_starts = BTreeMap::from([
        ("post_entry".to_owned(), 2i64),
        ("reject_entry".to_owned(), 1),
        ("flaky_entry".to_owned(), 2),
        ("bad_entry".to_owned(), 1),
    ]);
    // guarantee: O13p
    assert_eq!(
        program_ledger::db_step_starts(&url).await,
        expected_db_starts
    );
    let entry_keys = [FROZEN_ENTRY];
    let expected_effects = effect_set(&[
        ("fee", &entry_keys),
        ("fx", &entry_keys),
        ("sign", &entry_keys),
        ("stamp", &entry_keys),
        ("notify", &entry_keys),
        ("reconcile", &entry_keys),
    ]);
    invariants::check_effects_once(&url, &expected_effects).await;
    let mut starts = BTreeMap::new();
    for (body, count) in [
        ("compute_fee", 3),
        ("quote_fx", 2),
        ("check_limits", 2),
        ("sign", 1),
        ("stamp", 1),
        ("notify", 1),
        ("reconcile", 1),
        (program_ledger::POST_ENTRY_OPEN, 2),
    ] {
        let _ = starts.insert(body_key(body, FROZEN_ENTRY), count);
    }
    invariants::check_body_starts(&url, &starts).await;
    let db_numbers: Vec<u32> = invariants::steps(&app, &run)
        .await
        .into_iter()
        .filter(|step| step.kind() == StepKind::DatabaseStep)
        .map(|step| step.number())
        .collect();
    assert_eq!(db_numbers.len(), 4, "{db_numbers:?}");
    let post_made = invariants::step_run_id(&app, &run, StepAddress::Number(db_numbers[0]))
        .await
        .unwrap_or_else(|| panic!("the post_entry step made no run"));
    let post_ref = program_ledger::post_entry_ref(task_id(post_made, "post_entry"));
    let post_attempts = invariants::attempts(&app, &post_ref).await;
    assert_eq!(post_attempts.len(), 1, "{post_attempts:?}");
    match &post_attempts[0] {
        AttemptFacts::Ended(ended) => {
            assert!(
                matches!(ended.end, AttemptEnd::Completed { .. }),
                "{ended:?}"
            );
            // guarantee: O13p
            // guarantee: D59p
            assert_eq!(ended.worker, w2_id, "{ended:?}");
        }
        other => panic!("post_entry attempt: {other:?}"),
    }
    let wake_ups_before =
        invariants::check_wake_ups_serial(&invariants::history(&app, &run).await, &run);
    assert!(!wake_ups_before.is_empty());
    let lost = invariants::check_lost_wake_ups_with(
        &app,
        &run,
        &w1_id,
        LostWakeUpExpectation {
            expected_code: WakeUpEndCode::WorkerLost,
            attempts: &[&post_attempts],
            require_loss: true,
        },
    )
    .await;
    assert_eq!(
        lost, 1,
        "the frozen run lost {lost} wake-ups on W1, expected 1"
    );
    invariants::check_no_stuck_run(&app).await;
    let rows_before = program_ledger::ledger_rows(&url).await;
    let db_starts_before = program_ledger::db_step_starts(&url).await;
    let body_starts_before = invariants::ledger_starts(&url, None).await;
    let effects_before = ledger::effects(&url).await.expect("effects read");
    let attempts_before = invariants::attempts(&app, &post_ref).await;
    let events_before = format!("{:?}", invariants::history(&app, &run).await);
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
        .expect("leaked children");
    assert!(leaked.is_empty(), "W1 left child processes: {leaked:?}");
    let state = read_worker_state(&app, &w1_id).await;
    assert!(
        state.is_none() || state == Some(WorkerStateCode::DeclaredDead),
        "W1 state after resume: {state:?}"
    );
    assert_eq!(
        program_ledger::ledger_rows(&url).await,
        rows_before,
        "W1 committed a database step row after it resumed"
    );
    assert_eq!(
        program_ledger::db_step_starts(&url).await,
        db_starts_before,
        "W1 started a database step after it resumed"
    );
    assert_eq!(
        invariants::ledger_starts(&url, None).await,
        body_starts_before,
        "W1 started a body after it resumed"
    );
    assert_eq!(
        ledger::effects(&url).await.expect("effects read"),
        effects_before,
        "W1 applied an effect after it resumed"
    );
    assert_eq!(
        invariants::attempts(&app, &post_ref).await,
        attempts_before,
        "W1 changed the post_entry attempts after resume"
    );
    assert_eq!(
        format!("{:?}", invariants::history(&app, &run).await),
        events_before,
        "W1 committed a late event after it resumed"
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
        .expect("leaked children");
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flt_04_the_task_children_of_a_frozen_worker_stop_before_a_peer_retries_their_work() {
    let mut scenario = Scenario::start(WORKER, "flt04_frozen_parent")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let mode = Mode::Isolated;
    let selection = Selection::standard(Program::BatchImport, mode);
    let w1 = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let w1_pid = scenario.workers.pid(w1);
    let w1_id = live_worker_id(&app, w1_pid).await;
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
    let starts_w1 = wait_starts(
        &url,
        0,
        scenario.workers.get(w1),
        "six import bodies of W1 at the gate",
    )
    .await;
    let task_children: BTreeSet<u32> = starts_w1.iter().map(|start| start.pid).collect();
    assert_eq!(task_children.len(), ITEMS.len(), "{starts_w1:?}");
    assert!(!task_children.contains(&w1_pid), "{starts_w1:?}");
    let w2 = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let w2_id = live_worker_id(&app, scenario.workers.pid(w2)).await;

    // SIGSTOP the worker process alone. Its task children run on with no word from it, so each must stop by itself.
    let children = ExitWatch::start(&url, task_children).await;
    scenario
        .workers
        .get(w1)
        .signal_parent(Signal::Stop)
        .expect("the freeze of the process of W1");
    let starts = wait_starts(
        &url,
        ITEMS.len(),
        scenario.workers.get(w2),
        "six retried import bodies of W2 at the gate",
    )
    .await;
    let running = children.still_running();
    let exits = children.stop().await;
    assert!(process_is_stopped(w1_pid), "W1 was not frozen at the retry");
    // guarantee: L3
    assert!(
        running.is_empty(),
        "task children of the frozen W1 ran beside the retry of their work: {running:?}"
    );
    let all_gone_by = exits.all_gone_by();
    let first_retry_at = starts[ITEMS.len()..]
        .iter()
        .map(|start| start.started_at)
        .min()
        .expect("a retried body");
    // guarantee: L3
    assert!(
        all_gone_by <= first_retry_at,
        "the last child was gone at {all_gone_by}, the first retry began at {first_retry_at}"
    );

    ledger::open_gate(&url, IMPORT_GATE)
        .await
        .expect("the gate opens");
    let end = match wait_for_end(&app, &root, RECOVERY_BOUND).await {
        Ok(end) => end,
        Err(failure) => panic!("the import did not complete: {failure}"),
    };
    assert_eq!(end, Batched { count: ITEMS.len() }, "the import value");
    let step_runs = import_step_runs(&app, &root).await;
    check_step_attempts(&attempts_by_key(&app, &step_runs).await, &w1_id, &w2_id);
    let keys_vec = keys();
    let key_refs: Vec<&str> = keys_vec.iter().map(String::as_str).collect();
    invariants::check_effects_once(&url, &effect_set(&[("import", &key_refs)])).await;
    let expected_starts: BTreeMap<invariants::BodyKey, usize> = keys_vec
        .iter()
        .map(|key| (body_key("import", key), 2))
        .collect();
    invariants::check_body_starts(&url, &expected_starts).await;
    let refused = ledger::refusals(&url).await.expect("refusals read");
    assert!(
        refused.is_empty(),
        "a child of W1 applied an effect after the gate opened: {refused:?}"
    );

    scenario
        .workers
        .get(w1)
        .signal_tree(Signal::Continue)
        .expect("the continuation of W1");
    let exit = wait_process_exit(&mut scenario, w1, WORKER_STOP_BOUND).await;
    assert_eq!(
        exit,
        WorkerExit::Code(SELF_STOPPED_BY_LIVENESS_EXIT),
        "{}",
        scenario.workers.get(w1).log_tail()
    );
    let leaked = scenario
        .workers
        .get(w1)
        .leaked_children()
        .expect("the leaked children of W1");
    assert!(leaked.is_empty(), "W1 left child processes: {leaked:?}");
    let w2_exit = scenario
        .workers
        .get(w2)
        .terminate()
        .expect("the exit status of W2");
    assert_eq!(
        w2_exit,
        WorkerExit::Code(CLEAN_EXIT),
        "{}",
        scenario.workers.get(w2).log_tail()
    );
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
