//! Scenario CTL-04: task cancel scopes on runs that a durable function made.

use std::collections::BTreeMap;
use std::time::Instant;

use perennial::{
    AttemptEnd, AttemptFacts, CancelCause, CancelScope, Client, CommandOutcome, EndHooksReadAnswer,
    NoError, Origin, RunEndKind, RunId, SendOutcome, StartOutcome, TaskRunOpenCode, TaskRunState,
    WaitAnswer, WaitError,
    sets::{TaskCancelReason, TaskRunEndCancel, TaskRunEndReason},
};
use perennial_core::frame_protocol::ProcessId;
use perennial_e2e::harness::{Scenario, producer, wait_for_workers, wait_until, when_range_open};
use perennial_e2e::helpers::wait_for_end;
use perennial_e2e::invariants::{self, StepAddress, body_key, completed_text, effect_set};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::programs::reviews::{
    self as program, Done, Label, ReviewRef, Reviewed, TaskRef,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const CASE: &str = "R1";

/// Whether the process `pid` of the ledger still exists (a zombie counts). A pid that names no single process is a
/// defect of the ledger: 0 names the group of this process, and a pid above the largest `pid_t` a negative number.
fn process_alive(pid: u32) -> bool {
    let Some(process) = ProcessId::new(pid) else {
        panic!("the ledger pid {pid} names no single process");
    };
    // SAFETY: `kill` reads its two integer arguments only. Signal 0 checks the process and sends nothing, and the pid is
    // from 1 to the largest `pid_t`.
    let result = unsafe { libc::kill(process.as_pid_t(), 0) };
    result == 0 || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

#[test]
#[should_panic(expected = "names no single process")]
fn a_pid_of_0_is_no_process_of_the_ledger() {
    let _alive = process_alive(0);
}

#[test]
#[should_panic(expected = "names no single process")]
fn a_pid_above_the_largest_pid_t_is_no_process_of_the_ledger() {
    let _alive = process_alive(u32::MAX);
}

async fn wait_body_started(url: &str, stage: &str, key: &str, what: &str) {
    wait_until(
        async || {
            invariants::ledger_starts(url, Some(stage))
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

async fn start_review(app: &Client, mode: Mode, label: &str) -> ReviewRef {
    let started = when_range_open(async || {
        app.start(program::review_call(
            mode,
            Label {
                label: label.to_owned(),
            },
        ))
        .await
    })
    .await;
    match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("start review_case: {other:?}"),
    }
}

async fn step_task_ref(
    app: &Client,
    root: &ReviewRef,
    number: u32,
    make: fn(perennial::TaskRunId) -> TaskRef,
) -> TaskRef {
    let run = wait_until(
        async || invariants::step_run_id(app, root, StepAddress::Number(number)).await,
        STEP_BOUND,
        &format!("the run of step {number} of {}", root.id()),
    )
    .await;
    make(invariants::task_id(run, "step task"))
}

async fn wait_cancelled<In, T>(
    app: &Client,
    run: &perennial::TaskRunRef<In, T, NoError>,
    subject: &str,
) where
    In: serde::de::DeserializeOwned + 'static,
    T: serde::de::DeserializeOwned + 'static,
{
    match app.wait(run, STEP_BOUND).await {
        Ok(WaitAnswer::Completed(_)) => {
            panic!("{subject}: wait read Completed, expected NotCompleted")
        }
        Ok(WaitAnswer::StillOpen(open)) => {
            panic!("{subject}: still open in {:?}", open.state)
        }
        Err(WaitError::Failed(never)) => match never {},
        Err(WaitError::NotCompleted(not_completed)) => match &not_completed.reason {
            TaskRunEndReason::Cancelled(cancelled) => {
                // guarantee: C15
                assert_eq!(
                    cancelled.code,
                    TaskRunEndCancel::TaskRunCancelledByOperator,
                    "{subject}: {cancelled:?}"
                )
            }
            other => panic!("{subject}: reason {other:?}"),
        },
        Err(WaitError::NotRead(reason)) => panic!("{subject}: wait not read: {reason:?}"),
    }
    let state = app
        .state(run)
        .await
        .unwrap_or_else(|reason| panic!("{subject}: state: {reason}"));
    match state.state {
        TaskRunState::Ended(ended) => {
            // guarantee: C16
            assert_eq!(ended.end, RunEndKind::Cancelled, "{subject}: state end")
        }
        other => panic!("{subject}: state {other}"),
    }
}

async fn check_one_cancelled_attempt(app: &Client, run: &TaskRef, subject: &str) {
    let facts = invariants::attempts(app, run).await;
    // guarantee: C18
    assert_eq!(
        facts.len(),
        1,
        "{subject}: {} attempts: {facts:?}",
        facts.len()
    );
    match &facts[0] {
        AttemptFacts::Ended(ended) => match &ended.end {
            AttemptEnd::Cancelled { cause, .. } => {
                // guarantee: E8
                assert_eq!(
                    *cause,
                    CancelCause::TaskRunCancelledByOperator,
                    "{subject}: {ended:?}"
                )
            }
            other => panic!("{subject}: attempt end {other:?}"),
        },
        other => panic!("{subject}: attempt {other:?}"),
    }
}

async fn wait_task_completed_done(app: &Client, run: &TaskRef) -> Done {
    match app.wait(run, STEP_BOUND).await {
        Ok(WaitAnswer::Completed(done)) => done,
        Ok(WaitAnswer::StillOpen(open)) => {
            panic!("run {} still open in {:?}", run.id(), open.state)
        }
        Err(WaitError::Failed(never)) => match never {},
        Err(WaitError::NotCompleted(not_completed)) => {
            panic!("run {} not completed: {:?}", run.id(), not_completed.reason)
        }
        Err(WaitError::NotRead(reason)) => {
            panic!("run {} wait not read: {reason:?}", run.id())
        }
    }
}

fn check_task_state_cancelled(state: &perennial::TaskRunState, subject: &str) {
    match state {
        TaskRunState::Ended(ended) => {
            assert_eq!(ended.end, RunEndKind::Cancelled, "{subject}: state {state}")
        }
        other => panic!("{subject}: state {other}"),
    }
}

async fn wait_archive_hook(app: &Client, root: &ReviewRef) -> perennial::TaskRunId {
    wait_until(
        async || match app.end_hooks(root).await {
            Ok(EndHooksReadAnswer::Found(runs)) if runs.len() == 1 => Some(invariants::task_id(
                runs.into_iter().next().expect("one hook run"),
                "archive hook",
            )),
            Ok(_) | Err(_) => None,
        },
        STEP_BOUND,
        "the end hook run",
    )
    .await
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "ctl04")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Reviews, mode);
    let _worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(mode), &url).expect("the app");
    wait_for_workers(&app, 1).await;
    match app
        .queues()
        .pause(program::ARCHIVE_QUEUE_NAME, "the hook run stays unclaimed")
        .await
    {
        CommandOutcome::Applied { .. } => {}
        other => panic!("pause archive queue: {other:?}"),
    }
    let isolated = mode == Mode::Isolated;
    let root = start_review(&app, mode, CASE).await;
    let mut stages = vec!["score", "notify"];
    if isolated {
        stages.extend(["hold_killed", "hold_left"]);
    }
    for stage in stages {
        wait_body_started(&url, stage, CASE, &format!("{stage} standing at its gate")).await;
    }
    let score_ref = step_task_ref(&app, &root, program::score_step(mode), program::score_ref).await;
    let notify_ref = step_task_ref(&app, &root, 1, program::notify_ref).await;

    // 1. A step of a run cannot be cancelled as a task run; nothing changes.
    let refused_step = app
        .cancel(&score_ref, CancelScope::StopIfRunning, "step")
        .await;
    match refused_step {
        CommandOutcome::NotApplied(TaskCancelReason::TaskRunIsStepOfWorkflowRun(found)) => {
            // guarantee: P9
            assert_eq!(
                found.workflow_run,
                *root.id(),
                "the refusal names the workflow run {}",
                root.id()
            );
        }
        other => panic!("cancel a step task: {other:?}"),
    }
    let score_attempts = invariants::attempts(&app, &score_ref).await;
    assert_eq!(
        score_attempts.len(),
        1,
        "score attempts: {score_attempts:?}"
    );
    assert!(
        matches!(score_attempts[0], AttemptFacts::Open(_)),
        "score attempt: {:?}",
        score_attempts[0]
    );

    // 2. A running sent task: ONLY_IF_NOT_RUNNING is refused; STOP_IF_RUNNING reaches the body.
    match app
        .cancel(&notify_ref, CancelScope::OnlyIfNotRunning, "running")
        .await
    {
        CommandOutcome::NotApplied(TaskCancelReason::CancelRefusedTaskRunning(_)) => {}
        other => panic!("cancel only-if-not-running: {other:?}"),
    }
    match app
        .cancel(&notify_ref, CancelScope::StopIfRunning, "stop")
        .await
    {
        CommandOutcome::Applied { .. } => {}
        other => panic!("cancel notify_analyst: {other:?}"),
    }
    wait_cancelled(&app, &notify_ref, "notify_analyst").await;
    check_one_cancelled_attempt(&app, &notify_ref, "notify_analyst").await;

    // 3. Isolated seats: a body that ignores the stop request is killed after its grace; hold_left runs on.
    if isolated {
        let killed_ref = step_task_ref(&app, &root, 2, program::hold_killed_ref).await;
        let killed_pid = ledger::body_starts(&url, Some("hold_killed"))
            .await
            .expect("body starts of hold_killed")
            .first()
            .map(|start| start.pid)
            .unwrap_or_else(|| panic!("no hold_killed body start"));
        let requested_at = Instant::now();
        match app
            .cancel(&killed_ref, CancelScope::StopIfRunning, "stop")
            .await
        {
            CommandOutcome::Applied { .. } => {}
            other => panic!("cancel hold_killed: {other:?}"),
        }
        wait_cancelled(&app, &killed_ref, "hold_killed").await;
        assert!(
            requested_at.elapsed() >= program::KILL_GRACE,
            "killed before its grace"
        );
        // guarantee: X12
        assert!(
            !process_alive(killed_pid),
            "the child process {killed_pid} of hold_killed still runs"
        );
        ledger::open_gate(&url, &format!("hold_killed:{CASE}"))
            .await
            .expect("open hold_killed gate");
        check_one_cancelled_attempt(&app, &killed_ref, "hold_killed").await;
        ledger::open_gate(&url, &format!("hold_left:{CASE}"))
            .await
            .expect("open hold_left gate");
        let left_ref = step_task_ref(&app, &root, 3, program::hold_left_ref).await;
        let left_end = wait_task_completed_done(&app, &left_ref).await;
        assert_eq!(
            left_end,
            Done {
                stage: "hold_left".to_owned(),
                label: CASE.to_owned(),
            },
            "hold_left end"
        );
    }

    // 4. The parent completes after its step; the hook run waits on the paused queue and is cancelled unclaimed.
    ledger::open_gate(&url, &format!("score:{CASE}"))
        .await
        .expect("open score gate");
    let end = wait_for_end(&app, &root, STEP_BOUND).await;
    let expected = Reviewed {
        label: CASE.to_owned(),
    };
    match end {
        Ok(actual) => assert_eq!(actual, expected, "review_case end"),
        Err(failure) => panic!("review_case end: {failure}"),
    }
    invariants::check_workflow_end(
        &app,
        &root,
        RunEndKind::Completed,
        &completed_text(&expected),
    )
    .await;
    let archive_id = wait_archive_hook(&app, &root).await;
    let archive_ref = program::archive_ref(archive_id);
    let waiting = app
        .state(&archive_ref)
        .await
        .unwrap_or_else(|reason| panic!("state of archive hook: {reason}"));
    match waiting.state {
        TaskRunState::Open(open) => assert_eq!(
            open.code,
            TaskRunOpenCode::Waiting,
            "archive hook state code"
        ),
        other => panic!("archive hook state: {other}"),
    }
    match app
        .cancel(&archive_ref, CancelScope::OnlyIfNotRunning, "hook")
        .await
    {
        CommandOutcome::Applied { .. } => {}
        other => panic!("cancel archive hook: {other:?}"),
    }
    wait_cancelled(&app, &archive_ref, "archive_case").await;
    assert!(
        invariants::attempts(&app, &archive_ref).await.is_empty(),
        "the cancelled hook run has an attempt"
    );
    invariants::check_task_origin(
        &app,
        &archive_ref,
        &Origin::EndHookOf {
            run_id: root.id().clone(),
            step: None,
        },
    )
    .await;

    // lineage, effects_once, outcome_everywhere (fresh app), no_stuck_run.
    invariants::check_origin(&app, &root, &Origin::SentByCaller).await;
    invariants::check_task_origin(
        &app,
        &notify_ref,
        &Origin::SentByRun {
            run_id: RunId::Workflow(root.id().clone()),
            step: Some(1),
        },
    )
    .await;
    let fresh = producer(program::definitions(mode), &url).expect("the fresh app");
    for state in [
        fresh
            .state(&notify_ref)
            .await
            .unwrap_or_else(|reason| panic!("fresh state of notify_analyst: {reason}"))
            .state,
        fresh
            .state(&archive_ref)
            .await
            .unwrap_or_else(|reason| panic!("fresh state of archive_case: {reason}"))
            .state,
    ] {
        check_task_state_cancelled(&state, "fresh app");
    }
    fresh.close().await;
    let case_keys = [CASE];
    let stop_key = format!("{CASE}:TASK_RUN_CANCEL");
    let stop_keys = [stop_key.as_str()];
    if isolated {
        let hold_keys = [CASE];
        invariants::check_effects_once(
            &url,
            &effect_set(&[
                ("score", &case_keys),
                ("saw_stop", &stop_keys),
                ("hold_left", &hold_keys),
            ]),
        )
        .await;
    } else {
        invariants::check_effects_once(
            &url,
            &effect_set(&[("score", &case_keys), ("saw_stop", &stop_keys)]),
        )
        .await;
    }
    let mut starts: BTreeMap<invariants::BodyKey, usize> = BTreeMap::new();
    let _previous = starts.insert(body_key("score", CASE), 1);
    let _previous = starts.insert(body_key("notify", CASE), 1);
    if isolated {
        let _previous = starts.insert(body_key("hold_killed", CASE), 1);
        let _previous = starts.insert(body_key("hold_left", CASE), 1);
    }
    invariants::check_body_starts(&url, &starts).await;
    invariants::check_completed_iff_effect(
        &app,
        &url,
        &root,
        program::score_step(mode),
        program::score_definition(),
        "score",
        CASE,
    )
    .await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => ctl_04_task_cancel_scopes_on_runs_that_a_durable_function_made_isolated,
        SharedAsync => ctl_04_task_cancel_scopes_on_runs_that_a_durable_function_made_shared_async,
        SharedThread => ctl_04_task_cancel_scopes_on_runs_that_a_durable_function_made_shared_thread,
    ]
);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ctl_04_leave_to_body_task_is_not_killed_after_its_grace() {
    let mode = Mode::Isolated;
    let mut scenario = Scenario::start(WORKER, "ctl04bug")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Reviews, mode);
    let _worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(mode), &url).expect("the app");
    wait_for_workers(&app, 1).await;
    match app
        .queues()
        .pause(program::ARCHIVE_QUEUE_NAME, "the hook run stays unclaimed")
        .await
    {
        CommandOutcome::Applied { .. } => {}
        other => panic!("pause archive queue: {other:?}"),
    }
    let root = start_review(&app, mode, CASE).await;
    for stage in ["score", "notify", "hold_killed", "hold_left"] {
        wait_body_started(&url, stage, CASE, &format!("{stage} standing at its gate")).await;
    }
    let killed_ref = step_task_ref(&app, &root, 2, program::hold_killed_ref).await;
    let left_ref = step_task_ref(&app, &root, 3, program::hold_left_ref).await;
    let left_pid = ledger::body_starts(&url, Some("hold_left"))
        .await
        .expect("body starts of hold_left")
        .first()
        .map(|start| start.pid)
        .unwrap_or_else(|| panic!("no hold_left body start"));
    for run in [&killed_ref, &left_ref] {
        match app.cancel(run, CancelScope::StopIfRunning, "stop").await {
            CommandOutcome::Applied { .. } => {}
            other => panic!("cancel hold task: {other:?}"),
        }
    }
    wait_cancelled(&app, &killed_ref, "hold_killed").await;
    let left_state = app
        .state(&left_ref)
        .await
        .unwrap_or_else(|reason| panic!("state of hold_left: {reason}"));
    match left_state.state {
        TaskRunState::Open(_) => {}
        other => panic!("hold_left ended or was killed after its grace: {other}"),
    }
    assert!(
        process_alive(left_pid),
        "the child process {left_pid} of hold_left was killed"
    );
    ledger::open_gate(&url, &format!("hold_left:{CASE}"))
        .await
        .expect("open hold_left gate");
    wait_cancelled(&app, &left_ref, "hold_left").await;
    for gate in [
        format!("hold_killed:{CASE}"),
        format!("score:{CASE}"),
        format!("notify:{CASE}"),
    ] {
        ledger::open_gate(&url, &gate)
            .await
            .unwrap_or_else(|error| panic!("open gate {gate}: {error}"));
    }
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ctl_04_a_claimed_task_cancelled_before_its_begin_ends_cancelled_with_no_attempt() {
    use perennial_e2e::programs::parked_step as ps;

    let mut scenario = Scenario::start(WORKER, "ctl04_claimed_cancel")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::ParkedPrefetch, Mode::SharedAsync),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let app = producer(ps::definitions(), &url).expect("the app");
    wait_for_workers(&app, 1).await;
    let blocker = match when_range_open(async || {
        app.send(ps::blocker_call(ps::ClaimIn {
            key: "b".to_owned(),
        }))
        .await
    })
    .await
    {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("send blocker: {other:?}"),
    };
    wait_body_started(
        &url,
        "blocker",
        "b",
        "blocker holding the only isolated seat",
    )
    .await;
    let victim = match when_range_open(async || {
        app.send(ps::step_call(ps::ClaimIn {
            key: "victim".to_owned(),
        }))
        .await
    })
    .await
    {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("send victim: {other:?}"),
    };
    wait_until(
        async || match app.state(&victim).await {
            Ok(state) => matches!(
                state.state,
                TaskRunState::Open(open) if open.code == TaskRunOpenCode::Claimed
            )
            .then_some(()),
            Err(reason) => panic!("state of victim: {reason}"),
        },
        STEP_BOUND,
        "victim claimed ahead behind blocker",
    )
    .await;
    let claimed = invariants::attempts(&app, &victim).await;
    assert!(
        matches!(claimed.as_slice(), [AttemptFacts::Open(open)] if open.began_at.is_none()),
        "{claimed:?}"
    );
    let cancelled = app
        .cancel(&victim, CancelScope::OnlyIfNotRunning, "cancel claimed")
        .await;
    // guarantee: C15
    assert!(
        matches!(cancelled, CommandOutcome::Applied { .. }),
        "cancel claimed victim: {cancelled:?}"
    );
    wait_cancelled(&app, &victim, "victim").await;
    let attempts = invariants::attempts(&app, &victim).await;
    // guarantee: C15
    assert!(attempts.is_empty(), "{attempts:?}");
    ledger::open_gate(&url, ps::BLOCKER_GATE)
        .await
        .expect("open blocker gate");
    match app.wait(&blocker, STEP_BOUND).await {
        Ok(WaitAnswer::Completed(done)) => assert_eq!(
            done,
            ps::StepDone {
                key: "b".to_owned()
            }
        ),
        other => panic!("blocker end: {other:?}"),
    }
    let starts = invariants::ledger_starts(&url, Some("step")).await;
    assert!(
        !starts.iter().any(|start| start.key == "victim"),
        "victim started after cancel: {starts:?}"
    );
    let _exit = scenario
        .workers
        .get(worker)
        .terminate()
        .expect("worker stops");
    app.close().await;
    scenario.finish().expect("no child process leaked");
}
