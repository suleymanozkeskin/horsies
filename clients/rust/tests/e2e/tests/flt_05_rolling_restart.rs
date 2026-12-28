//! Scenario FLT-05: a rolling restart (a remote drain, then a SIGTERM drain) under a durable run.

use std::collections::{BTreeMap, BTreeSet};

use perennial::{
    AttemptEnd, AttemptFacts, BuiltInCode, Client, CommandOutcome, NoError, RunEndKind,
    SendOutcome, StepKind, StepRun, TaskCall, TaskRunOpenCode, TaskRunState, Timestamp, WaitAnswer,
    WorkerEntry, WorkerId, WorkerStateCode, WorkflowRunEvent,
};
use perennial_e2e::flt_helpers::{
    RECOVERED_WORK_BOUND, attempt_interval, check_fresh_read, start_run, worker_beat,
};
use perennial_e2e::harness::{
    Scenario, Signal, WorkerExit, WorkerRef, live_worker_id, producer, wait_until, when_range_open,
};
use perennial_e2e::helpers::{AttemptsOfBody, check_attempts_match_ledger, wait_for_end};
use perennial_e2e::invariants::{self, body_key, completed_text, effect_set, task_id};
use perennial_e2e::ledger;
use perennial_e2e::liveness::{BEAT_INTERVAL, CHILD_KILL_WAIT, SHUTDOWN_WAIT_LIMIT, STEP_BOUND};
use perennial_e2e::mix::lost_wake_up_codes;
use perennial_e2e::programs::rolling_restart::{
    self as program, BatchDone, BatchIn, DRAIN_KEY, HELD_KEYS, LONG_KEY, QUICK_KEYS, STEP_ORDER,
    StepDone, StepIn, hold_gate,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::sch_helpers::database_time;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const BATCH: &str = "batch-1";
const CLEAN_EXIT: i32 = 0;
const WORKER_STOP_BOUND: std::time::Duration = std::time::Duration::from_secs(30);
/// Longer than one claim poll of a worker (5 s): a worker that still claims takes a waiting run within it.
const NEW_WORK_WAIT: std::time::Duration = std::time::Duration::from_secs(6);

async fn wait_worker_state_pid(app: &Client, pid: u32, target: WorkerStateCode, what: &str) {
    let read = async || match app.ops().health().await {
        Ok(report) => report
            .workers
            .iter()
            .any(|entry| match entry {
                WorkerEntry::Reported(facts) => facts.pid == pid && facts.state == target,
                WorkerEntry::WithoutSnapshot { state, .. } => *state == target,
            })
            .then_some(()),
        Err(_) => None,
    };
    wait_until(read, STEP_BOUND, what).await;
}

/// How many different beats of a worker prove that it has read a drain request that is already committed. The first beat
/// may be older than the request. The worker reads the request from the answer of the second beat, and it sends the third
/// beat only when it has handled that answer. So the third beat proves that its claim gate is closed.
const BEATS_THAT_PROVE_A_READ_DRAIN: usize = 3;

/// Wait until the worker `pid` has read a drain request that is already committed. `DRAIN_REQUESTED` in `ops().health()`
/// proves only the commit: until its next beat the worker may still claim.
async fn wait_drain_read(app: &Client, pid: u32) {
    let mut beats = BTreeSet::new();
    let read = async || {
        let report = app.ops().health().await.ok()?;
        for entry in &report.workers {
            match entry {
                WorkerEntry::Reported(facts) if facts.pid == pid => {
                    let _new = beats.insert(facts.last_beat_at);
                }
                WorkerEntry::Reported(_) | WorkerEntry::WithoutSnapshot { .. } => {}
            }
        }
        (beats.len() >= BEATS_THAT_PROVE_A_READ_DRAIN).then_some(())
    };
    wait_until(
        read,
        STEP_BOUND,
        &format!("the beats of worker {pid} that read its drain request"),
    )
    .await;
}

async fn wait_exit(
    scenario: &mut Scenario,
    worker: WorkerRef,
    bound: std::time::Duration,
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
        .expect("the exit status")
}

async fn step_refs(
    app: &Client,
    run: &program::BatchRef,
) -> BTreeMap<String, program::StepTaskRef> {
    let mut tasks = invariants::steps(app, run).await;
    tasks.retain(|step| step.kind() == StepKind::Task);
    tasks.sort_by_key(|step| step.number());
    // guarantee: L12
    assert_eq!(tasks.len(), STEP_ORDER.len(), "task steps: {tasks:?}");
    let mut refs = BTreeMap::new();
    for (key, step) in STEP_ORDER.iter().zip(tasks) {
        match step {
            perennial::StepFacts::Ended(ended) => match ended.run {
                StepRun::StepHasRun(made) => {
                    let id = task_id(made.run_id, &format!("step {key}"));
                    let _previous = refs.insert((*key).to_owned(), program::step_ref(key, id));
                }
                StepRun::StepHasNoRun => panic!("step {key} has no run: {ended:?}"),
            },
            other => panic!("step {key} is not ended: {other}"),
        }
    }
    refs
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "flt05")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::RollingRestart, mode);
    let worker_a = scenario
        .workers
        .start(selection, "wA", &[])
        .expect("worker A starts");
    let pid_a = scenario.workers.pid(worker_a);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let id_a = live_worker_id(&app, pid_a).await;
    let run = start_run(&app, || {
        program::batch_call(
            mode,
            BatchIn {
                batch_id: BATCH.to_owned(),
            },
        )
    })
    .await;
    let _starts = perennial_e2e::flt_helpers::wait_body_starts(&url, "held", DRAIN_KEY, 1).await;

    let drain_applied_at = match app
        .ops()
        .drain_worker(&id_a, "flt05: rolling restart")
        .await
    {
        CommandOutcome::Applied { applied_at } => applied_at,
        other => panic!("drain of A: {other:?}"),
    };
    let worker_b = scenario
        .workers
        .start(selection, "wB", &[])
        .expect("worker B starts");
    let pid_b = scenario.workers.pid(worker_b);
    let id_b = live_worker_id(&app, pid_b).await;
    wait_worker_state_pid(
        &app,
        pid_a,
        WorkerStateCode::DrainRequested,
        "A in DRAIN_REQUESTED",
    )
    .await;
    wait_drain_read(&app, pid_a).await;
    let effects_now = ledger::effects(&url).await.expect("effects read");
    // guarantee: D54p
    assert!(
        !effects_now.iter().any(|effect| effect.effect == "held"),
        "the step of A ended before its gate opened"
    );
    ledger::open_gate(&url, &hold_gate(DRAIN_KEY))
        .await
        .expect("the drain gate opens");
    let a_exit = wait_exit(&mut scenario, worker_a, WORKER_STOP_BOUND).await;
    match a_exit {
        WorkerExit::Code(code) => {
            // guarantee: D55p
            assert_eq!(code, CLEAN_EXIT, "worker A exit code {code}")
        }
        other => panic!("worker A exit {other:?}"),
    }
    wait_worker_state_pid(&app, pid_a, WorkerStateCode::Stopped, "A in STOPPED").await;

    let _starts = perennial_e2e::flt_helpers::wait_body_starts(&url, "held", LONG_KEY, 1).await;
    let worker_a2 = scenario
        .workers
        .start(selection, "wA2", &[])
        .expect("worker A2 starts");
    let pid_a2 = scenario.workers.pid(worker_a2);
    let id_a2 = live_worker_id(&app, pid_a2).await;
    let b_exit = scenario
        .workers
        .get(worker_b)
        .terminate()
        .expect("the exit status of worker B");
    match b_exit {
        WorkerExit::Code(code) => {
            // guarantee: R10
            assert_eq!(code, CLEAN_EXIT, "worker B exit code {code}")
        }
        other => panic!("worker B exit {other:?}"),
    }
    let _starts = perennial_e2e::flt_helpers::wait_body_starts(&url, "held", LONG_KEY, 2).await;
    ledger::open_gate(&url, &hold_gate(LONG_KEY))
        .await
        .expect("the long gate opens");
    let end = match wait_for_end(&app, &run, RECOVERED_WORK_BOUND).await {
        Ok(end) => end,
        Err(failure) => panic!("the batch did not complete: {failure}"),
    };
    let expected = BatchDone {
        batch_id: BATCH.to_owned(),
        keys: STEP_ORDER.iter().map(|key| (*key).to_owned()).collect(),
    };
    // guarantee: P4
    assert_eq!(end, expected, "the batch value");
    let expected_text = completed_text(&expected);
    invariants::check_workflow_end(&app, &run, RunEndKind::Completed, &expected_text).await;
    invariants::check_effects_once(
        &url,
        &effect_set(&[("quick", &QUICK_KEYS), ("held", &HELD_KEYS)]),
    )
    .await;
    let mut expected_starts: BTreeMap<invariants::BodyKey, usize> = QUICK_KEYS
        .iter()
        .map(|key| (body_key("quick", key), 1))
        .collect();
    let _previous = expected_starts.insert(body_key("held", DRAIN_KEY), 1);
    let _previous = expected_starts.insert(body_key("held", LONG_KEY), 2);
    invariants::check_body_starts(&url, &expected_starts).await;

    let refs = step_refs(&app, &run).await;
    let mut attempts: BTreeMap<String, Vec<AttemptFacts>> = BTreeMap::new();
    for (key, task_ref) in &refs {
        let _previous = attempts.insert(key.clone(), invariants::attempts(&app, task_ref).await);
    }
    let workers_of = |key: &str| -> Vec<WorkerId> {
        attempts[key]
            .iter()
            .map(|attempt| attempt.worker().clone())
            .collect()
    };
    assert_eq!(workers_of("k1"), vec![id_a.clone()]);
    assert_eq!(workers_of("k2"), vec![id_a.clone()]);
    assert_eq!(workers_of(DRAIN_KEY), vec![id_a.clone()]);
    for key in ["k4", "k5"] {
        assert_eq!(workers_of(key), vec![id_b.clone()], "{key}");
    }
    assert_eq!(workers_of(LONG_KEY), vec![id_b.clone(), id_a2.clone()]);
    for key in ["k7", "k8"] {
        assert_eq!(workers_of(key), vec![id_a2.clone()], "{key}");
    }
    let first_long = &attempts[LONG_KEY][0];
    let second_long = &attempts[LONG_KEY][1];
    let first_end = match first_long {
        AttemptFacts::Ended(ended) => match &ended.end {
            AttemptEnd::EndedByEngine { code, .. } => {
                assert_eq!(
                    *code,
                    perennial::AttemptEndCode::BuiltIn(BuiltInCode::AttemptLostAtWorkerShutdown),
                    "{ended:?}"
                );
                invariants::attempt_end_time(&ended.end)
            }
            other => panic!("first attempt of {LONG_KEY}: {other:?}"),
        },
        other => panic!("first attempt of {LONG_KEY}: {other}"),
    };
    match second_long {
        AttemptFacts::Ended(ended) => assert!(
            matches!(ended.end, AttemptEnd::Completed { .. }),
            "{ended:?}"
        ),
        other => panic!("second attempt of {LONG_KEY}: {other}"),
    }
    assert!(
        attempt_interval(second_long).0 >= first_end,
        "the retry began before the shutdown loss ended"
    );
    for key in QUICK_KEYS.iter().chain([DRAIN_KEY].iter()) {
        let facts = &attempts[*key];
        assert_eq!(facts.len(), 1, "{key}: {facts:?}");
        match &facts[0] {
            AttemptFacts::Ended(ended) => assert!(
                matches!(ended.end, AttemptEnd::Completed { .. }),
                "{key}: {ended:?}"
            ),
            other => panic!("{key}: {other}"),
        }
    }
    invariants::check_tokens_grow(&url, "held", &[]).await;
    let mut ledger_runs = Vec::new();
    for key in QUICK_KEYS {
        ledger_runs.push(AttemptsOfBody {
            label: body_key("quick", key),
            attempts: attempts[key].clone(),
        });
    }
    for key in HELD_KEYS {
        ledger_runs.push(AttemptsOfBody {
            label: body_key("held", key),
            attempts: attempts[key].clone(),
        });
    }
    check_attempts_match_ledger(&url, &ledger_runs, &[]).await;

    let lost = lost_wake_up_codes(&app, &run).await;
    assert!(lost.is_empty(), "a wake-up was lost: {lost:?}");
    let events = invariants::history(&app, &run).await;
    let mut wake_ups = Vec::new();
    for row in events {
        if let WorkflowRunEvent::WakeUpEnded {
            ended_how,
            worker,
            began_at,
            ..
        } = row.event
        {
            wake_ups.push((ended_how, worker, began_at));
        }
    }
    let allowed = [
        perennial::WakeUpEndCode::Suspended,
        perennial::WakeUpEndCode::ReArmed,
        perennial::WakeUpEndCode::Yielded,
        perennial::WakeUpEndCode::WorkflowRunEnded,
        perennial::WakeUpEndCode::WorkerShutdownDrainBound,
    ];
    for (ended_how, _, _) in &wake_ups {
        assert!(allowed.contains(ended_how), "wake-up ends {ended_how:?}");
    }
    let on_a: Vec<_> = wake_ups
        .iter()
        .filter(|(_, worker, _)| worker == &id_a)
        .collect();
    assert!(!on_a.is_empty(), "A had no wake-up: {wake_ups:?}");
    assert!(
        on_a.iter()
            .all(|(_, _, began_at)| *began_at <= drain_applied_at),
        "A began a wake-up after its drain request at {drain_applied_at}: {on_a:?}"
    );
    assert!(
        matches!(
            on_a.last().map(|(ended_how, _, _)| ended_how),
            Some(perennial::WakeUpEndCode::Suspended)
                | Some(perennial::WakeUpEndCode::WorkerShutdownDrainBound)
        ),
        "last wake-up of A: {on_a:?}"
    );
    let workers: BTreeSet<String> = wake_ups
        .iter()
        .map(|(_, worker, _)| worker.to_string())
        .collect();
    let expected_workers: BTreeSet<String> =
        [id_a.to_string(), id_b.to_string(), id_a2.to_string()]
            .into_iter()
            .collect();
    assert_eq!(workers, expected_workers, "wake-ups ran on {wake_ups:?}");
    invariants::check_no_stuck_run(&app).await;
    check_fresh_read(program::definitions(mode), &url, &run, &expected_text).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => flt_05_isolated,
        SharedAsync => flt_05_shared_async,
        SharedThread => flt_05_shared_thread
    ]
);

/// A worker learns of a remote drain from its next beat; `ops().health()` reads `DRAIN_REQUESTED` before that. A beat
/// after the request carries it, and the beat after that one shows that the worker ran with it.
async fn wait_until_worker_read_drain(app: &Client, worker: &WorkerId, requested_at: Timestamp) {
    let mut seen = requested_at;
    for _ in 0..2 {
        let after = seen;
        seen = wait_until(
            async || {
                let beat = worker_beat(app, worker).await.last_beat_at;
                (beat > after).then_some(beat)
            },
            STEP_BOUND,
            "a later beat of the draining worker",
        )
        .await;
    }
}

#[derive(Debug, Clone, Copy)]
enum StopKind {
    Sigterm,
    RemoteDrain,
}

async fn send_step(
    app: &Client,
    call: TaskCall<StepIn, StepDone, NoError>,
) -> program::StepTaskRef {
    match when_range_open(async || app.send(call.clone()).await).await {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("the send of a step task: {other:?}"),
    }
}

async fn stopping_worker(stop: StopKind) {
    let mode = Mode::SharedAsync;
    let mut scenario = Scenario::start(WORKER, "flt05stop")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::RollingRestart, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let worker_id = live_worker_id(&app, pid).await;
    let step = |key: &str| StepIn {
        batch_id: BATCH.to_owned(),
        key: key.to_owned(),
    };
    let held = send_step(&app, program::shared_async::held_call(step("stop-held"))).await;
    // The gate stays closed: only the limit ends the body.
    let _starts = perennial_e2e::flt_helpers::wait_body_starts(&url, "held", "stop-held", 1).await;
    let stopped_at = match stop {
        StopKind::Sigterm => {
            let stopped_at = database_time(&app).await;
            scenario
                .workers
                .get(worker)
                .signal_parent(Signal::Terminate)
                .expect("send SIGTERM to the worker");
            stopped_at
        }
        StopKind::RemoteDrain => {
            let applied_at = match app
                .ops()
                .drain_worker(&worker_id, "flt05: drain with a body at its gate")
                .await
            {
                CommandOutcome::Applied { applied_at } => applied_at,
                other => panic!("the drain: {other:?}"),
            };
            wait_worker_state_pid(&app, pid, WorkerStateCode::DrainRequested, "draining").await;
            wait_until_worker_read_drain(&app, &worker_id, applied_at).await;
            applied_at
        }
    };

    // The only worker is stopping and still alive, so a run that is sent now has no other worker.
    let quick = send_step(&app, program::shared_async::quick_call(step("stop-quick"))).await;
    tokio::time::sleep(NEW_WORK_WAIT).await;
    assert!(
        scenario.workers.get(worker).alive().expect("poll worker"),
        "the worker stopped before its limit: {}",
        scenario.workers.get(worker).log_tail()
    );
    let state = app.state(&quick).await.expect("the state of the new run");
    let new_attempts = invariants::attempts(&app, &quick).await;
    // guarantee: L12
    assert!(
        matches!(&state.state, TaskRunState::Open(open) if open.code == TaskRunOpenCode::Waiting)
            && new_attempts.is_empty(),
        "new run during the stop: {state:?} {new_attempts:?}"
    );

    let exit = wait_exit(&mut scenario, worker, WORKER_STOP_BOUND).await;
    match exit {
        WorkerExit::Code(code) => assert_eq!(code, CLEAN_EXIT, "worker exit code {code}"),
        other => panic!("worker exit {other:?}"),
    }
    let first = invariants::attempts(&app, &held).await.remove(0);
    let ended = match first {
        AttemptFacts::Ended(ended) => ended,
        other => panic!("first attempt of the held run: {other}"),
    };
    match &ended.end {
        AttemptEnd::EndedByEngine { code, .. } => assert_eq!(
            *code,
            perennial::AttemptEndCode::BuiltIn(BuiltInCode::AttemptLostAtWorkerShutdown),
            "{ended:?}"
        ),
        other => panic!("first attempt of the held run: {other:?}"),
    }
    let drain_took = invariants::attempt_end_time(&ended.end) - stopped_at;
    // The killed child may take CHILD_KILL_WAIT to exit, and the end is written within one beat.
    // guarantee: L12
    assert!(
        drain_took.to_std().is_ok_and(|took| {
            (SHUTDOWN_WAIT_LIMIT..=SHUTDOWN_WAIT_LIMIT + CHILD_KILL_WAIT + BEAT_INTERVAL)
                .contains(&took)
        }),
        "drain within the wait limit: the drain took {drain_took}"
    );

    let _next = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the next worker starts");
    ledger::open_gate(&url, &hold_gate("stop-held"))
        .await
        .expect("the gate opens");
    for (run, key) in [(&quick, "stop-quick"), (&held, "stop-held")] {
        let ended = app.wait(run, RECOVERED_WORK_BOUND).await;
        assert!(
            matches!(&ended, Ok(WaitAnswer::Completed(done)) if done.key == key),
            "{key}: {ended:?}"
        );
    }
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flt_05_a_stopping_worker_claims_nothing_and_ends_within_its_shutdown_wait_limit_sigterm() {
    stopping_worker(StopKind::Sigterm).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flt_05_a_stopping_worker_claims_nothing_and_ends_within_its_shutdown_wait_limit_remote_drain()
 {
    stopping_worker(StopKind::RemoteDrain).await
}
