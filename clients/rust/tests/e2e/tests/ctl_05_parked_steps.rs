//! Scenario CTL-05 parked steps: a claimed step, a waiting step and a retry-due step across a pause and resume.

use std::collections::BTreeMap;
use std::time::Duration;

use perennial::{
    AttemptEnd, AttemptFacts, Client, CommandOutcome, PauseReason, SendOutcome, StartOutcome,
    StepKind, TaskRunFacts, TaskRunOpenCode, TaskRunRef, TaskRunState, WaitAnswer, WorkflowRef,
    WorkflowRunState,
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use perennial_e2e::helpers::wait_for_end;
use perennial_e2e::invariants::{self, StepAddress, body_key, effect_set, task_id};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::programs::parked_step::{
    self as program, BLOCKER_GATE, ClaimIn, DueRetryRef, ParkedError, ParkedRunRef, RETRY_DELAY,
    StepDone,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");

async fn wait_run_state<W: WorkflowRef>(
    app: &Client,
    run: &W,
    wanted: impl Fn(&WorkflowRunState) -> bool,
    what: &str,
) {
    wait_until(
        async || match app.state(run).await {
            Ok(state) => wanted(&state.state).then_some(()),
            Err(reason) => panic!("state of {}: {reason}", run.id()),
        },
        STEP_BOUND,
        what,
    )
    .await;
}

async fn wait_task_code<E>(
    app: &Client,
    run: &TaskRunRef<ClaimIn, StepDone, E>,
    code: TaskRunOpenCode,
    what: &str,
) where
    TaskRunRef<ClaimIn, StepDone, E>: perennial::RunRef<Facts = TaskRunFacts>,
{
    wait_until(
        async || match app.state(run).await {
            Ok(state) => {
                matches!(&state.state, TaskRunState::Open(open) if open.code == code).then_some(())
            }
            Err(reason) => panic!("state of task run: {reason}"),
        },
        STEP_BOUND,
        what,
    )
    .await;
}

async fn wait_task_step_ref(
    app: &Client,
    run: &ParkedRunRef,
    what: &str,
) -> TaskRunRef<ClaimIn, StepDone, perennial::NoError> {
    let id: perennial::TaskRunId = wait_until(
        async || {
            for step in invariants::steps(app, run).await {
                if step.kind() == StepKind::Task
                    && let Some(made) =
                        invariants::step_run_id(app, run, StepAddress::Number(step.number())).await
                {
                    return Some(task_id(made, "parked_step"));
                }
            }
            None
        },
        STEP_BOUND,
        what,
    )
    .await;
    program::step_ref(id)
}

async fn wait_retry_step_ref(
    app: &Client,
    run: &DueRetryRef,
    what: &str,
) -> TaskRunRef<ClaimIn, StepDone, ParkedError> {
    let id: perennial::TaskRunId = wait_until(
        async || {
            for step in invariants::steps(app, run).await {
                if step.kind() == StepKind::Task
                    && let Some(made) =
                        invariants::step_run_id(app, run, StepAddress::Number(step.number())).await
                {
                    return Some(task_id(made, "parked_retry_step"));
                }
            }
            None
        },
        STEP_BOUND,
        what,
    )
    .await;
    program::retry_step_ref(id)
}

async fn start_run(
    app: &Client,
    call: perennial::DurableFunctionCall<ClaimIn, StepDone, perennial::NoError>,
) -> ParkedRunRef {
    match when_range_open(async || app.start(call.clone()).await).await {
        StartOutcome::Started(started) => started.run,
        other => panic!("start parked run: {other:?}"),
    }
}

async fn start_due_retry(
    app: &Client,
    call: perennial::DurableFunctionCall<ClaimIn, StepDone, ParkedError>,
) -> DueRetryRef {
    match when_range_open(async || app.start(call.clone()).await).await {
        StartOutcome::Started(started) => started.run,
        other => panic!("start due retry run: {other:?}"),
    }
}

async fn send_blocker(
    app: &Client,
    key: &str,
) -> perennial::TaskRunRef<ClaimIn, StepDone, perennial::NoError> {
    match when_range_open(async || {
        app.send(program::blocker_call(ClaimIn {
            key: key.to_owned(),
        }))
        .await
    })
    .await
    {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("send blocker: {other:?}"),
    }
}

async fn wait_body(url: &str, body: &str, key: &str, what: &str) {
    wait_until(
        async || {
            invariants::ledger_starts(url, Some(body))
                .await
                .iter()
                .any(|start| start.key == key)
                .then_some(())
        },
        STEP_BOUND,
        what,
    )
    .await;
}

async fn wait_body_gone(url: &str, body: &str, key: &str, what: &str) {
    let starts = invariants::ledger_starts(url, Some(body)).await;
    assert!(
        !starts.iter().any(|start| start.key == key),
        "{what}: {starts:?}"
    );
}

async fn scenario_claimed(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "ctl05_parked_claimed")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::ParkedPrefetch, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let blocker = send_blocker(&app, "b").await;
    wait_body(
        &url,
        "blocker",
        "b",
        "the blocker holding the only isolated child",
    )
    .await;
    let run = start_run(
        &app,
        program::parked_call(ClaimIn {
            key: "P1".to_owned(),
        }),
    )
    .await;
    let step_ref = wait_task_step_ref(&app, &run, "the parked step task run exists").await;
    wait_task_code(
        &app,
        &step_ref,
        TaskRunOpenCode::Claimed,
        "the step task run claimed ahead behind the blocker",
    )
    .await;
    let paused = app.pause(&run, "park the claimed step").await;
    // guarantee: R35p
    assert!(
        matches!(paused, CommandOutcome::Applied { .. }),
        "pause: {paused:?}"
    );
    wait_run_state(
        &app,
        &run,
        |status| matches!(status, WorkflowRunState::Paused(paused) if paused.pause_reason == PauseReason::Operator),
        "the parked run paused",
    )
    .await;
    wait_task_code(
        &app,
        &step_ref,
        TaskRunOpenCode::Claimed,
        "the claimed step stays claimed during the pause",
    )
    .await;
    wait_body_gone(
        &url,
        "step",
        "P1",
        "the claimed step started while its run was paused",
    )
    .await;
    ledger::open_gate(&url, BLOCKER_GATE)
        .await
        .expect("the blocker gate opens");
    match app.wait(&blocker, STEP_BOUND).await {
        Ok(WaitAnswer::Completed(done)) => assert_eq!(
            done,
            StepDone {
                key: "b".to_owned()
            }
        ),
        other => panic!("blocker end: {other:?}"),
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    wait_body_gone(
        &url,
        "step",
        "P1",
        "the claimed step started while its run stayed paused",
    )
    .await;
    wait_task_code(
        &app,
        &step_ref,
        TaskRunOpenCode::WaitsForWorkflowRun,
        "the released claimed step parked by the pause",
    )
    .await;
    match app.resume(&run, "unpark the claimed step").await {
        CommandOutcome::Applied { .. } => {}
        other => panic!("resume: {other:?}"),
    }
    match wait_for_end(&app, &run, STEP_BOUND).await {
        Ok(done) => assert_eq!(
            done,
            StepDone {
                key: "P1".to_owned()
            }
        ),
        Err(failure) => panic!("parked run end: {failure}"),
    }
    let state = app.state(&step_ref).await.expect("step state");
    assert!(
        matches!(&state.state, TaskRunState::Ended(ended) if ended.end == perennial::RunEndKind::Completed),
        "{:?}",
        state.state
    );
    let facts = invariants::attempts(&app, &step_ref).await;
    // guarantee: R35p
    assert_eq!(facts.len(), 1, "{facts:?}");
    // guarantee: R35p
    assert!(
        matches!(&facts[0], AttemptFacts::Ended(ended) if ended.number == 1 && ended.claims == 2 && matches!(ended.end, AttemptEnd::Completed { .. })),
        "{facts:?}"
    );
    let step_starts: Vec<_> = invariants::ledger_starts(&url, Some("step"))
        .await
        .into_iter()
        .filter(|start| start.key == "P1")
        .collect();
    // guarantee: R35p
    assert_eq!(step_starts.len(), 1, "{step_starts:?}");
    assert_eq!(step_starts[0].attempt, 1, "{step_starts:?}");
    invariants::check_effects_once(&url, &effect_set(&[("blocker", &["b"]), ("step", &["P1"])]))
        .await;
    invariants::check_body_starts(
        &url,
        &BTreeMap::from([(body_key("blocker", "b"), 1), (body_key("step", "P1"), 1)]),
    )
    .await;
    let _exit = scenario
        .workers
        .get(worker)
        .terminate()
        .expect("worker stops");
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

async fn scenario_waiting(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "ctl05_parked_waiting")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::ParkedNoPrefetch, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let blocker = send_blocker(&app, "b").await;
    wait_body(
        &url,
        "blocker",
        "b",
        "the blocker holding the only isolated child",
    )
    .await;
    let run = start_run(
        &app,
        program::parked_call(ClaimIn {
            key: "P2".to_owned(),
        }),
    )
    .await;
    let step_ref = wait_task_step_ref(&app, &run, "the waiting step task run exists").await;
    wait_task_code(
        &app,
        &step_ref,
        TaskRunOpenCode::Waiting,
        "the step task run waits for the only seat",
    )
    .await;
    match app.pause(&run, "park the waiting step").await {
        CommandOutcome::Applied { .. } => {}
        other => panic!("pause: {other:?}"),
    }
    wait_run_state(
        &app,
        &run,
        |status| matches!(status, WorkflowRunState::Paused(paused) if paused.pause_reason == PauseReason::Operator),
        "the parked run paused",
    )
    .await;
    wait_task_code(
        &app,
        &step_ref,
        TaskRunOpenCode::WaitsForWorkflowRun,
        "the waiting step parked by the pause",
    )
    .await;
    wait_body_gone(
        &url,
        "step",
        "P2",
        "the waiting step started while its run was paused",
    )
    .await;
    ledger::open_gate(&url, BLOCKER_GATE)
        .await
        .expect("the blocker gate opens");
    match app.wait(&blocker, STEP_BOUND).await {
        Ok(WaitAnswer::Completed(done)) => assert_eq!(
            done,
            StepDone {
                key: "b".to_owned()
            }
        ),
        other => panic!("blocker end: {other:?}"),
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    wait_body_gone(
        &url,
        "step",
        "P2",
        "the parked step began while its run stayed paused",
    )
    .await;
    wait_task_code(
        &app,
        &step_ref,
        TaskRunOpenCode::WaitsForWorkflowRun,
        "the step still parked after the seat freed",
    )
    .await;
    match app.resume(&run, "unpark the waiting step").await {
        CommandOutcome::Applied { .. } => {}
        other => panic!("resume: {other:?}"),
    }
    match wait_for_end(&app, &run, STEP_BOUND).await {
        Ok(done) => assert_eq!(
            done,
            StepDone {
                key: "P2".to_owned()
            }
        ),
        Err(failure) => panic!("parked run end: {failure}"),
    }
    // The task run that the pause parked is the run that ran after the resume.
    let state = app.state(&step_ref).await.expect("step state");
    // guarantee: G6
    assert!(
        matches!(&state.state, TaskRunState::Ended(ended) if ended.end == perennial::RunEndKind::Completed),
        "end of the parked step task run: parked step task run: {:?}",
        state.state
    );
    invariants::check_effects_once(&url, &effect_set(&[("blocker", &["b"]), ("step", &["P2"])]))
        .await;
    invariants::check_body_starts(
        &url,
        &BTreeMap::from([(body_key("blocker", "b"), 1), (body_key("step", "P2"), 1)]),
    )
    .await;
    let _exit = scenario
        .workers
        .get(worker)
        .terminate()
        .expect("worker stops");
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

async fn scenario_retry(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "ctl05_parked_retry")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::ParkedPrefetch, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let run = start_due_retry(
        &app,
        program::due_retry_call(ClaimIn {
            key: "R1".to_owned(),
        }),
    )
    .await;
    let step_ref = wait_retry_step_ref(&app, &run, "the retry step task run exists").await;
    wait_until(
        async || {
            let facts = invariants::attempts(&app, &step_ref).await;
            if facts.len() != 1 {
                return None;
            }
            match &facts[0] {
                AttemptFacts::Ended(ended) => match &ended.end {
                    AttemptEnd::Failed { error, .. } if error.code == "PARKED_BUSY" => Some(()),
                    _ => None,
                },
                _ => None,
            }
        },
        STEP_BOUND,
        "the first attempt failed and its retry is due later",
    )
    .await;
    match app.pause(&run, "pause before the retry is due").await {
        CommandOutcome::Applied { .. } => {}
        other => panic!("pause: {other:?}"),
    }
    wait_run_state(
        &app,
        &run,
        |status| matches!(status, WorkflowRunState::Paused(paused) if paused.pause_reason == PauseReason::Operator),
        "the retry run paused",
    )
    .await;
    wait_task_code(
        &app,
        &step_ref,
        TaskRunOpenCode::WaitsForWorkflowRun,
        "the retry-due task run parked",
    )
    .await;
    tokio::time::sleep(RETRY_DELAY + Duration::from_secs(1)).await;
    let starts: Vec<_> = invariants::ledger_starts(&url, Some("retry_step"))
        .await
        .into_iter()
        .filter(|start| start.key == "R1")
        .collect();
    assert_eq!(
        starts.len(),
        1,
        "the due retry started while the run was paused: {starts:?}"
    );
    match app.resume(&run, "let the due retry start").await {
        CommandOutcome::Applied { .. } => {}
        other => panic!("resume: {other:?}"),
    }
    match wait_for_end(&app, &run, RETRY_DELAY + STEP_BOUND).await {
        Ok(done) => assert_eq!(
            done,
            StepDone {
                key: "R1".to_owned()
            }
        ),
        Err(failure) => panic!("retry run end: {failure}"),
    }
    let starts_after: Vec<_> = invariants::ledger_starts(&url, Some("retry_step"))
        .await
        .into_iter()
        .filter(|start| start.key == "R1")
        .collect();
    assert_eq!(starts_after.len(), 2, "{starts_after:?}");
    let facts = invariants::attempts(&app, &step_ref).await;
    assert_eq!(facts.len(), 2, "{facts:?}");
    assert!(
        matches!(facts.last(), Some(AttemptFacts::Ended(ended)) if matches!(ended.end, AttemptEnd::Completed { .. })),
        "{facts:?}"
    );
    invariants::check_effects_once(&url, &effect_set(&[("retry_step", &["R1"])])).await;
    invariants::check_body_starts(&url, &BTreeMap::from([(body_key("retry_step", "R1"), 2)])).await;
    let _exit = scenario
        .workers
        .get(worker)
        .terminate()
        .expect("worker stops");
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario_claimed,
    [
        Isolated => ctl_05_a_claimed_step_is_parked_during_a_pause_and_starts_after_resume_isolated,
        SharedAsync => ctl_05_a_claimed_step_is_parked_during_a_pause_and_starts_after_resume_shared_async,
        SharedThread => ctl_05_a_claimed_step_is_parked_during_a_pause_and_starts_after_resume_shared_thread,
    ]
);
scenario_per_mode!(
    scenario_waiting,
    [
        Isolated => ctl_05_a_waiting_step_is_parked_during_a_pause_and_begins_after_resume_isolated,
        SharedAsync => ctl_05_a_waiting_step_is_parked_during_a_pause_and_begins_after_resume_shared_async,
        SharedThread => ctl_05_a_waiting_step_is_parked_during_a_pause_and_begins_after_resume_shared_thread,
    ]
);
scenario_per_mode!(
    scenario_retry,
    [
        Isolated => ctl_05_a_retry_due_during_a_pause_starts_after_resume_isolated,
        SharedAsync => ctl_05_a_retry_due_during_a_pause_starts_after_resume_shared_async,
        SharedThread => ctl_05_a_retry_due_during_a_pause_starts_after_resume_shared_thread,
    ]
);
