//! The wake-ups of a run: the begin, the steps that a wake-up records as
//! ended, and each way in which a wake-up gives its run back: a suspend, a
//! yield, an end, an ending, a quarantine, a crash, a fresh confirmation, a
//! version move and a new segment.

use uuid::Uuid;

use super::super::support::{declared, end_command, until_hour};
use super::{
    fixture, go_arrives, raises, step_through_the_run_lock, turn_under_the_lock, GO, GRAPH, HELD,
    HOUR, PEER, QUARANTINED, STATE_CHANGE, STEP_CHANGE, VERSION_MOVED, VERSION_MOVE_REFUSED,
};
use perennial_core_durable::durable::graph_steps::{execute_graph_wake_up, GraphWakeUpOutcome};
use perennial_core_durable::durable::wake_up::{
    keep_wake_up_for_fresh_confirmation, record_wake_up_crash_or_quarantine,
    FreshConfirmationOutcome, FreshConfirmationRequest, WakeUpCrashRecordRequest,
    WakeUpFailureKind,
};
use perennial_core_durable::durable::{
    DurableBodyResult, DurableChildRequest, DurableContext, DurableSleepRequest,
    DurableTaskRequest, DurableTurnOutcome,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, RunningTestAttempt, TaskHandlerOutcome,
};
use perennial_core_model::catalog::{
    ChildProcessExitKind, EndingTaskPolicy, SeatEndCode, WorkflowRunState,
};
use perennial_core_model::core::declarations::{EndHookDeadline, HookTargetSpec};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::workflow_engine::lifecycle::{CommandAnswer, WorkflowRunCommandAction};
use perennial_core_store::workflow_engine::signals::request_end;
use perennial_core_store::workflow_engine::unbegun_wake_up::{StepsRecorded, WakeUpExitFacts};

fn completes(_ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move { Ok(DurableBodyResult::Completed(b"null".to_vec())) })
}

/// Begins the next queued step attempt and ends it completed.
async fn a_step_attempt_ends(h: &GraphTestHarness) {
    let running = h
        .claim_and_begin_one_task()
        .await
        .expect("a step attempt is due");
    let completed = TaskHandlerOutcome::Completed(b"1".to_vec());
    h.finish_running_attempt(&running, completed, None).await;
}

/// The end of the task starts a run of the end hook `t.b`.
fn awaits_a_task_and_a_child(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let mut hooked = DurableTaskRequest::new("t.a", b"1".to_vec());
        hooked.end_hooks = vec![HookTargetSpec::Task {
            task_name: "t.b".to_owned(),
            deadline: EndHookDeadline::NoDeadline,
        }];
        let work = ctx.start_task(hooked).await?;
        let child = ctx
            .start_child(DurableChildRequest::new(PEER, b"1".to_vec()))
            .await?;
        let _work = ctx.await_step(work)?;
        let _child = ctx.await_step(child)?;
        Ok(DurableBodyResult::Completed(b"null".to_vec()))
    })
}

#[tokio::test]
async fn a_wake_up_that_records_ended_steps_and_ends_the_run_writes_times_read_under_the_lock() {
    let h = fixture().await;
    let run = h.start_graph(HELD, 1, b"{}").await;
    let started = h.durable_turn_of(HELD, awaits_a_task_and_a_child).await;
    assert!(
        matches!(started.outcome, DurableTurnOutcome::Suspend { .. }),
        "got {:?}",
        started.outcome
    );
    a_step_attempt_ends(&h).await;
    let _child = h.durable_turn_of(PEER, completes).await;
    let expected = [
        "run wake_up_began_at",
        "step ended_at 1",
        "end hook ",
        "step ended_at 2",
        STEP_CHANGE,
        STATE_CHANGE,
        "run ended_at",
        "wake-up record ",
    ];
    let outcome = turn_under_the_lock(
        &h,
        run,
        "the last wake-up",
        &expected,
        awaits_a_task_and_a_child,
    )
    .await;
    assert!(
        matches!(outcome, DurableTurnOutcome::Completed { .. }),
        "got {outcome:?}"
    );
    h.teardown().await;
}

fn sleeps_then_waits(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        ctx.sleep(DurableSleepRequest::after(HOUR)).await?;
        ctx.wait_first(&[declared(GO)], until_hour()).await?;
        Ok(DurableBodyResult::Yield)
    })
}

#[tokio::test]
async fn a_wake_up_that_records_a_timer_writes_times_read_under_the_lock() {
    let h = fixture().await;
    h.install_test_clock().await;
    let run = h.start_graph(HELD, 1, b"{}").await;
    let _asleep = h.durable_turn_of(HELD, sleeps_then_waits).await;
    h.advance_clock(3_601).await;
    let slept = ["step ended_at 1", "step recorded_at 2", STEP_CHANGE];
    let waiting =
        turn_under_the_lock(&h, run, "the end of the sleep", &slept, sleeps_then_waits).await;
    assert!(
        matches!(waiting, DurableTurnOutcome::Suspend { .. }),
        "got {waiting:?}"
    );
    h.advance_clock(3_601).await;
    let timed_out = ["step ended_at 2", "outcome of step 2", STEP_CHANGE];
    let outcome =
        turn_under_the_lock(&h, run, "the time limit", &timed_out, sleeps_then_waits).await;
    assert!(
        matches!(outcome, DurableTurnOutcome::Yield { .. }),
        "got {outcome:?}"
    );
    h.teardown().await;
}

/// A code that starts two task steps and returns at [`GO`], whatever the steps
/// do then.
fn returns_at_go_beside_two_tasks(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        for task in ["t.a", "t.b"] {
            let _step = ctx
                .start_task(DurableTaskRequest::new(task, b"1".to_vec()))
                .await?;
        }
        ctx.wait_first(&[declared(GO)], until_hour()).await?;
        Ok(DurableBodyResult::Completed(b"null".to_vec()))
    })
}

/// A run of [`HELD`] whose code waits for [`GO`]: one of its two task steps
/// runs, and the other waits for a worker.
async fn run_with_a_running_and_a_waiting_step(h: &GraphTestHarness) -> (Uuid, RunningTestAttempt) {
    let run = h.start_graph(HELD, 1, b"{}").await;
    let _waiting = h
        .durable_turn_of(HELD, returns_at_go_beside_two_tasks)
        .await;
    let running = h
        .claim_and_begin_one_task()
        .await
        .expect("a step attempt is due");
    (run, running)
}

#[tokio::test]
async fn a_return_with_open_steps_enters_the_ending_at_a_time_read_under_the_lock() {
    let h = fixture().await;
    let (run, running) = run_with_a_running_and_a_waiting_step(&h).await;
    go_arrives(&h, run).await;
    let ending = [
        "run ending_started_at",
        STATE_CHANGE,
        "task end ",
        "step ended_at ",
        "wake-up record ",
    ];
    let body = returns_at_go_beside_two_tasks;
    let outcome = turn_under_the_lock(&h, run, "the return", &ending, body).await;
    assert!(
        matches!(outcome, DurableTurnOutcome::Ending { .. }),
        "got {outcome:?}"
    );
    let completed = TaskHandlerOutcome::Completed(b"1".to_vec());
    h.finish_running_attempt(&running, completed, None).await;
    let ended = ["step ended_at ", "run ended_at", STATE_CHANGE];
    let outcome = turn_under_the_lock(&h, run, "the end", &ended, body).await;
    assert!(
        matches!(outcome, DurableTurnOutcome::Completed { .. }),
        "got {outcome:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_wake_up_that_drains_a_cancelled_run_writes_times_read_under_the_lock() {
    let h = fixture().await;
    let (run, running) = run_with_a_running_and_a_waiting_step(&h).await;
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    h.command_applies(run, cancel).await;
    let drained = [
        "attempt entry stop_requested_at ",
        "task end ",
        "step ended_at ",
        "wake-up record ",
    ];
    let body = returns_at_go_beside_two_tasks;
    let outcome = turn_under_the_lock(&h, run, "the drain", &drained, body).await;
    assert!(
        matches!(outcome, DurableTurnOutcome::Ending { .. }),
        "got {outcome:?}"
    );
    let completed = TaskHandlerOutcome::Completed(b"1".to_vec());
    h.finish_running_attempt(&running, completed, None).await;
    let ended = ["run ended_at", STATE_CHANGE];
    let outcome = turn_under_the_lock(&h, run, "the end", &ended, body).await;
    assert!(
        matches!(outcome, DurableTurnOutcome::Cancelled { .. }),
        "got {outcome:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_begin_after_the_end_window_enters_the_ending_at_a_time_read_under_the_lock() {
    let h = fixture().await;
    h.install_test_clock().await;
    let run = h.start_graph(HELD, 1, b"{}").await;
    let command = end_command(&h, run);
    let _requested = request_end(&h.pool, StatementLog::Off, None, None, &command)
        .await
        .expect("the end request is recorded");
    h.advance_clock(3_601).await;
    let begin = async { h.begin_next_wake_up_of(HELD).await };
    let (begun, writes) = step_through_the_run_lock(&h, run, begin).await;
    assert_eq!(begun.workflow_run_id, run);
    let expected = [
        "run ending_started_at",
        STATE_CHANGE,
        "run wake_up_began_at",
    ];
    writes.assert_under_the_lock("the begin", &expected);
    h.teardown().await;
}

const QUARANTINE: [&str; 4] = [
    "run quarantined_at",
    QUARANTINED,
    "quarantine row ",
    "wake-up record ",
];

#[tokio::test]
async fn a_quarantine_by_the_code_writes_times_read_under_the_lock() {
    let h = fixture().await;
    let run = h.start_graph(HELD, 1, b"{}").await;
    let outcome = turn_under_the_lock(&h, run, "the quarantine", &QUARANTINE, raises).await;
    assert!(
        matches!(outcome, DurableTurnOutcome::Quarantined { .. }),
        "got {outcome:?}"
    );
    h.teardown().await;
}

fn process_killed() -> WakeUpExitFacts {
    WakeUpExitFacts::new(ChildProcessExitKind::OsSignal, Some(9))
        .expect("an exit by a signal carries its number")
}

/// Records a crash of the process that ran the wake-up of `run`, begun with
/// `claim_generation`, under a crash limit of 2.
async fn crash_under_the_lock(
    h: &GraphTestHarness,
    run: Uuid,
    claim_generation: i64,
    expected: &[&str],
) {
    let request = WakeUpCrashRecordRequest {
        workflow_run_id: run,
        retention_class_id: h.workflow_class_id,
        worker_id: h.ids.worker_id,
        claim_generation,
        crash_limit: 2,
        failure: WakeUpFailureKind::BlamedCrash {
            ended_how: SeatEndCode::CrashedAloneInFreshChildProcess,
            exit: Some(process_killed()),
            steps_recorded: StepsRecorded::Known(0),
            next_due_at: None,
            next_route_id: None,
        },
    };
    let record = record_wake_up_crash_or_quarantine(&h.pool, StatementLog::Off, &request);
    let (outcome, writes) = step_through_the_run_lock(h, run, record).await;
    let _recorded = outcome.expect("the crash is recorded");
    writes.assert_under_the_lock("the crash", expected);
}

#[tokio::test]
async fn a_crash_and_the_quarantine_at_the_crash_limit_write_times_read_under_the_lock() {
    let h = fixture().await;
    let run = h.start_graph(HELD, 1, b"{}").await;
    let first = h.begin_next_wake_up_of(HELD).await;
    crash_under_the_lock(&h, run, first.claim_generation, &["wake-up record "]).await;
    let second = h.begin_next_wake_up_of(HELD).await;
    crash_under_the_lock(&h, run, second.claim_generation, &QUARANTINE).await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Quarantined
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_wake_up_kept_for_a_fresh_confirmation_has_its_record_read_under_the_lock() {
    let h = fixture().await;
    let run = h.start_graph(HELD, 1, b"{}").await;
    let begun = h.begin_next_wake_up_of(HELD).await;
    let request = FreshConfirmationRequest {
        workflow_run_id: run,
        retention_class_id: h.workflow_class_id,
        worker_id: h.ids.worker_id,
        claim_generation: begun.claim_generation,
        exit: process_killed(),
        steps_recorded: StepsRecorded::Known(0),
    };
    let keep = keep_wake_up_for_fresh_confirmation(&h.pool, StatementLog::Off, &request);
    let (outcome, writes) = step_through_the_run_lock(&h, run, keep).await;
    assert!(
        matches!(outcome, Ok(FreshConfirmationOutcome::Kept { .. })),
        "got {outcome:?}"
    );
    writes.assert_under_the_lock("the fresh confirmation", &["wake-up record "]);
    h.teardown().await;
}

fn records_the_time(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let _time = ctx.now().await?;
        Ok(DurableBodyResult::Yield)
    })
}

fn starts_a_task(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let _step = ctx
            .start_task(DurableTaskRequest::new("t.a", b"1".to_vec()))
            .await?;
        Ok(DurableBodyResult::Yield)
    })
}

/// A run of [`HELD`] on version 1 with one recorded time and a move to
/// version 2 pending.
async fn run_with_a_pending_move(h: &GraphTestHarness) -> Uuid {
    let run = h.start_graph(HELD, 1, b"{}").await;
    let _recorded = h.durable_turn_of(HELD, records_the_time).await;
    let to_version_2 = WorkflowRunCommandAction::MoveToVersion { version: 2 };
    let answer = h.command(run, to_version_2).await;
    assert!(
        matches!(answer, Ok(CommandAnswer::VersionMoveRecorded { .. })),
        "got {answer:?}"
    );
    run
}

#[tokio::test]
async fn a_replay_that_moves_the_run_writes_times_read_under_the_lock() {
    let h = fixture().await;
    let run = run_with_a_pending_move(&h).await;
    let expected = [VERSION_MOVED, "wake-up record "];
    let outcome = turn_under_the_lock(&h, run, "the move", &expected, records_the_time).await;
    assert!(
        matches!(outcome, DurableTurnOutcome::Yield { .. }),
        "got {outcome:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_replay_that_refuses_the_move_writes_times_read_under_the_lock() {
    let h = fixture().await;
    let run = run_with_a_pending_move(&h).await;
    let expected = [VERSION_MOVE_REFUSED, "wake-up record "];
    let outcome = turn_under_the_lock(&h, run, "the refusal", &expected, starts_a_task).await;
    assert!(
        matches!(outcome, DurableTurnOutcome::VersionMoveRefused { .. }),
        "got {outcome:?}"
    );
    h.teardown().await;
}

fn moves_in_a_new_segment(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move { ctx.new_segment(b"1".to_vec(), Some(2)) })
}

#[tokio::test]
async fn a_new_segment_on_another_version_writes_times_read_under_the_lock() {
    let h = fixture().await;
    let run = h.start_graph(HELD, 1, b"{}").await;
    let expected = [VERSION_MOVED, "wake-up record "];
    let outcome = turn_under_the_lock(
        &h,
        run,
        "the new segment",
        &expected,
        moves_in_a_new_segment,
    )
    .await;
    assert!(
        matches!(outcome, DurableTurnOutcome::NewSegment { .. }),
        "got {outcome:?}"
    );
    h.teardown().await;
}

/// Runs the next wake-up of a graph run of [`GRAPH`] through the held lock.
async fn graph_wake_up_under_the_lock(
    h: &GraphTestHarness,
    run: Uuid,
    path: &str,
    expected: &[&str],
) {
    let wake_up = Box::pin(async {
        let begun = h.begin_next_wake_up_of(GRAPH).await;
        execute_graph_wake_up(
            &h.pool,
            StatementLog::Off,
            None,
            &begun,
            &h.builders,
            h.wake_up_options.clone(),
            None,
        )
        .await
        .expect("the wake-up of the graph")
    });
    let (outcome, writes) = step_through_the_run_lock(h, run, wake_up).await;
    assert!(
        !matches!(outcome, GraphWakeUpOutcome::Quarantined { .. }),
        "{path}: {outcome:?}"
    );
    writes.assert_under_the_lock(path, expected);
}

#[tokio::test]
async fn the_wake_ups_of_a_graph_run_write_times_read_under_the_lock() {
    let h = fixture().await;
    h.install_test_clock().await;
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let built = [
        "run wake_up_began_at",
        "step recorded_at 1",
        "step started_at 1",
        "wake-up record ",
    ];
    graph_wake_up_under_the_lock(&h, run, "the build", &built).await;
    a_step_attempt_ends(&h).await;
    let continued = [
        "step ended_at 1",
        "step started_at 2",
        "step started_at 3",
        "child start ",
        STEP_CHANGE,
    ];
    graph_wake_up_under_the_lock(&h, run, "the end of the task", &continued).await;
    let _child = h.durable_turn_of(PEER, completes).await;
    let child_ended = ["step ended_at 3", STEP_CHANGE];
    graph_wake_up_under_the_lock(&h, run, "the end of the child", &child_ended).await;
    h.advance_clock(3_601).await;
    let ended = ["step ended_at 2", STEP_CHANGE, STATE_CHANGE, "run ended_at"];
    graph_wake_up_under_the_lock(&h, run, "the end of the sleep", &ended).await;
    h.teardown().await;
}

#[tokio::test]
async fn a_graph_wake_up_that_drains_a_cancelled_run_writes_times_read_under_the_lock() {
    let h = fixture().await;
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build");
    let running = h
        .claim_and_begin_one_task()
        .await
        .expect("the step attempt is due");
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    h.command_applies(run, cancel).await;
    let drained = ["attempt entry stop_requested_at ", "wake-up record "];
    graph_wake_up_under_the_lock(&h, run, "the drain", &drained).await;
    let completed = TaskHandlerOutcome::Completed(b"1".to_vec());
    h.finish_running_attempt(&running, completed, None).await;
    let ended = ["step ended_at 1", STATE_CHANGE, "run ended_at"];
    graph_wake_up_under_the_lock(&h, run, "the end", &ended).await;
    h.teardown().await;
}

/// A code that starts the function [`PEER`] and the graph [`GRAPH`] as children,
/// and waits for [`GO`].
fn waits_beside_two_children(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        for child in [PEER, GRAPH] {
            let _child = ctx
                .start_child(DurableChildRequest::new(child, b"{}".to_vec()))
                .await?;
        }
        ctx.wait_first(&[declared(GO)], until_hour()).await?;
        Ok(DurableBodyResult::Yield)
    })
}

fn waits_for_go(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        ctx.wait_first(&[declared(GO)], until_hour()).await?;
        Ok(DurableBodyResult::Yield)
    })
}

/// The child of `parent` that runs `workflow`.
async fn child_of(h: &GraphTestHarness, parent: Uuid, workflow: &str) -> Uuid {
    h.db.connect()
        .await
        .query_one(
            "SELECT r.id FROM perennial.perennial_workflow_runs r \
             JOIN perennial.perennial_workflow_versions v ON v.workflow_version_id = r.workflow_version_id \
             JOIN perennial.perennial_workflows w ON w.workflow_id = v.workflow_id \
             WHERE r.parent_workflow_run_id = $1 AND w.name = $2",
            &[&parent, &workflow],
        )
        .await
        .expect("read a child run")
        .get(0)
}

#[tokio::test]
async fn a_pause_by_the_parent_reaches_its_children_at_times_read_under_their_locks() {
    let h = fixture().await;
    let parent = h.start_graph(HELD, 1, b"{}").await;
    let _waiting = h.durable_turn_of(HELD, waits_beside_two_children).await;
    h.command_applies(parent, WorkflowRunCommandAction::Pause)
        .await;
    let _told_the_children = h.durable_turn_of(HELD, waits_beside_two_children).await;
    let function = child_of(&h, parent, PEER).await;
    let turn = Box::pin(h.durable_turn_of(PEER, waits_for_go));
    let (_report, writes) = step_through_the_run_lock(&h, function, turn).await;
    writes.assert_under_the_lock("the pause of the function child", &[STATE_CHANGE]);
    let graph = child_of(&h, parent, GRAPH).await;
    let paused = "the pause of the graph child";
    graph_wake_up_under_the_lock(&h, graph, paused, &[STATE_CHANGE]).await;
    for child in [function, graph] {
        assert_eq!(
            h.read_run(child, None).await.run.state,
            WorkflowRunState::Paused
        );
    }
    h.teardown().await;
}
