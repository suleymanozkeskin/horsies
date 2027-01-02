//! The attempts of the steps of a run, and the end of its child. A begin and
//! an end of a step attempt, and the end of a child, take the lock of the run
//! in shared mode: a wake-up or a command that waited for one of them, or that
//! one of them waited for, has a time on its own side of theirs.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::oneshot;
use uuid::Uuid;

use super::super::harness::{count, wait_until_blocked_by, Holder, LockWait};
use super::super::support::{hand_off, HandOff};
use super::{
    fixture, step_through_the_lock_of, step_through_the_run_lock, turn_under_the_lock, HeldRun,
    HELD, PEER, RETRIED_CODE, STATE_CHANGE,
};
use perennial_core_durable::durable::inline_step::InlineStepConfig;
use perennial_core_durable::durable::wake_up::{
    record_wake_up_crash_or_quarantine, WakeUpCrashRecordRequest, WakeUpFailureKind,
};
use perennial_core_durable::durable::{
    run_durable_wake_up, DurableBodyResult, DurableChildRequest, DurableContext, DurableRunOptions,
    DurableTaskRequest, DurableTurnOutcome,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, TaskHandlerOutcome,
};
use perennial_core_model::catalog::{EndingTaskPolicy, SeatEndCode};
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_store::broker::claims::{
    begin_attempt_batch, claim_attempts, BeginAttemptItem, BeginAttemptOutcome,
    ClaimAttemptsRequest, ClaimedAttempt, SkippedTaskNameIds,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use perennial_core_store::workflow_engine::unbegun_wake_up::StepsRecorded;

fn starts_a_task(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let _step = ctx
            .start_task(DurableTaskRequest::new("t.a", b"1".to_vec()))
            .await?;
        Ok(DurableBodyResult::Yield)
    })
}

/// A run of [`HELD`] with one task step whose attempt waits for a worker.
async fn run_with_a_waiting_step(h: &GraphTestHarness) -> Uuid {
    let run = h.start_graph(HELD, 1, b"{}").await;
    let _started = h.durable_turn_of(HELD, starts_a_task).await;
    run
}

async fn claim_one_attempt(h: &GraphTestHarness) -> ClaimedAttempt {
    let request = ClaimAttemptsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
        routes: h.all_attempt_routes(),
        limit: ClaimLimit::from_constant(1),
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    };
    claim_attempts(&h.pool, StatementLog::Off, &request)
        .await
        .expect("claim an attempt")
        .claimed
        .into_iter()
        .next()
        .expect("an attempt is due")
}

async fn begin_the_attempt(h: &GraphTestHarness, claimed: &ClaimedAttempt) -> BeginAttemptOutcome {
    begin_attempt_batch(
        &h.pool,
        StatementLog::Off,
        h.ids.worker_id,
        &[BeginAttemptItem::from_claimed(claimed, None)],
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("begin an attempt")
    .outcomes
    .remove(&claimed.task_run_id)
    .expect("the begin answers for its attempt")
}

#[tokio::test]
async fn a_step_attempt_begins_at_a_time_read_under_the_run_lock() {
    let h = fixture().await;
    let run = run_with_a_waiting_step(&h).await;
    let claimed = claim_one_attempt(&h).await;
    let begin = begin_the_attempt(&h, &claimed);
    let (outcome, writes) = step_through_the_run_lock(&h, run, begin).await;
    assert!(
        matches!(outcome, BeginAttemptOutcome::Begun { .. }),
        "got {outcome:?}"
    );
    writes.assert_under_the_lock("the begin", &["attempt entry begun_at "]);
    h.teardown().await;
}

#[tokio::test]
async fn a_claimed_attempt_of_a_paused_run_is_parked_at_a_time_read_under_the_run_lock() {
    let h = fixture().await;
    let run = run_with_a_waiting_step(&h).await;
    let claimed = claim_one_attempt(&h).await;
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    let begin = begin_the_attempt(&h, &claimed);
    let (outcome, writes) = step_through_the_run_lock(&h, run, begin).await;
    assert!(
        matches!(outcome, BeginAttemptOutcome::RunPaused),
        "got {outcome:?}"
    );
    writes.assert_under_the_lock("the park", &["attempt entry parked_at "]);
    h.teardown().await;
}

#[tokio::test]
async fn a_claimed_attempt_of_an_ending_run_ends_at_a_time_read_under_the_run_lock() {
    let h = fixture().await;
    let run = run_with_a_waiting_step(&h).await;
    let claimed = claim_one_attempt(&h).await;
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
    };
    h.command_applies(run, cancel).await;
    let begin = begin_the_attempt(&h, &claimed);
    let (outcome, writes) = step_through_the_run_lock(&h, run, begin).await;
    assert!(
        matches!(outcome, BeginAttemptOutcome::RunEnding { .. }),
        "got {outcome:?}"
    );
    writes.assert_under_the_lock("the end at the begin", &["task end "]);
    h.teardown().await;
}

#[tokio::test]
async fn the_ends_of_step_attempts_have_times_read_under_the_run_lock() {
    let h = fixture().await;
    let run = run_with_a_waiting_step(&h).await;
    let running = h
        .claim_and_begin_one_task()
        .await
        .expect("the step attempt is due");
    let failed = TaskHandlerOutcome::fail_retry(RETRIED_CODE, "again", Duration::ZERO);
    let retried = h.finish_running_attempt(&running, failed, None);
    let ((), writes) = step_through_the_run_lock(&h, run, retried).await;
    writes.assert_under_the_lock("the failed attempt", &["superseded attempt 1 of "]);
    let running = h
        .claim_and_begin_one_task()
        .await
        .expect("the second attempt is due");
    let completed = TaskHandlerOutcome::Completed(b"1".to_vec());
    let ended = h.finish_running_attempt(&running, completed, None);
    let ((), writes) = step_through_the_run_lock(&h, run, ended).await;
    writes.assert_under_the_lock("the last attempt", &["task end "]);
    h.teardown().await;
}

fn starts_a_child(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let _child = ctx
            .start_child(DurableChildRequest::new(PEER, b"1".to_vec()))
            .await?;
        Ok(DurableBodyResult::Yield)
    })
}

#[tokio::test]
async fn a_child_ends_at_a_time_read_under_the_lock_of_its_parent() {
    let h = fixture().await;
    let parent = h.start_graph(HELD, 1, b"{}").await;
    let _started = h.durable_turn_of(HELD, starts_a_child).await;
    let begun = h.begin_next_wake_up_of(PEER).await;
    let options = DurableRunOptions::for_test_url(h.db.url());
    let last_wake_up = Box::pin(run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &options,
        |_ctx| Box::pin(async move { Ok(DurableBodyResult::Completed(b"null".to_vec())) }),
    ));
    let run = HeldRun {
        lock_of: parent,
        times_of: begun.workflow_run_id,
    };
    let (report, writes) = step_through_the_lock_of(&h, run, last_wake_up).await;
    let report = report.expect("the wake-up of the child");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "got {:?}",
        report.outcome
    );
    let expected = ["run ended_at", STATE_CHANGE, "wake-up record "];
    writes.assert_under_the_lock("the end of the child", &expected);
    h.teardown().await;
}

/// Runs an inline step whose body never ends. `reached` is sent from the body.
fn runs_an_endless_inline_step(
    reached: oneshot::Sender<()>,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    let mut reached = Some(reached);
    move |ctx| {
        Box::pin(async move {
            let _outcome = ctx
                .inline_step(
                    "t.a",
                    b"1".to_vec(),
                    InlineStepConfig::default(),
                    &[],
                    move |_input| {
                        if let Some(reached) = reached.take() {
                            reached.send(()).expect("the test waits for the body");
                        }
                        std::future::pending()
                    },
                )
                .await?;
            Ok(DurableBodyResult::Yield)
        })
    }
}

/// Runs the next wake-up of [`HELD`] into the body of an inline step, and
/// loses its worker there: the wake-up goes back to the queue.
async fn lose_a_worker_in_an_inline_step(h: &GraphTestHarness) {
    let begun = h.begin_next_wake_up_of(HELD).await;
    let (reached, in_the_body) = oneshot::channel();
    let options = DurableRunOptions::for_test_url(h.db.url());
    let wake_up = Box::pin(run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &options,
        runs_an_endless_inline_step(reached),
    ));
    tokio::select! {
        report = wake_up => panic!("the wake-up ended: {:?}", report.map(|report| report.outcome)),
        reached = in_the_body => reached.expect("the body of the inline step runs"),
    }
    let lost = WakeUpCrashRecordRequest {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: h.workflow_class_id,
        worker_id: h.ids.worker_id,
        claim_generation: begun.claim_generation,
        crash_limit: 5,
        failure: WakeUpFailureKind::UnblamedSeatEnd {
            ended_how: SeatEndCode::WorkerLost,
            exit: None,
            steps_recorded: StepsRecorded::Known(0),
            next_due_at: None,
            next_route_id: None,
        },
    };
    let _released = record_wake_up_crash_or_quarantine(&h.pool, StatementLog::Off, &lost)
        .await
        .expect("the lost wake-up is released");
}

#[tokio::test]
async fn a_lost_inline_attempt_ends_at_a_time_read_under_the_run_lock() {
    let h = fixture().await;
    let run = h.start_graph(HELD, 1, b"{}").await;
    lose_a_worker_in_an_inline_step(&h).await;
    let expected = ["task end ", "step ended_at 1"];
    let outcome = turn_under_the_lock(&h, run, "the recovery", &expected, |ctx| {
        Box::pin(async move {
            let config = InlineStepConfig::default();
            let _outcome = ctx
                .inline_step("t.a", b"1".to_vec(), config, &[], |_input| async move {
                    Ok(b"1".to_vec())
                })
                .await?;
            Ok(DurableBodyResult::Yield)
        })
    })
    .await;
    assert!(
        matches!(outcome, DurableTurnOutcome::Yield { .. }),
        "got {outcome:?}"
    );
    h.teardown().await;
}

/// Replays the start of the task step, meets the test, and stops the step.
fn stops_the_task(
    hand_off: HandOff,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    move |ctx| {
        Box::pin(async move {
            let step = ctx
                .start_task(DurableTaskRequest::new("t.a", b"1".to_vec()))
                .await?;
            hand_off.meet().await;
            ctx.stop_steps(&[step]).await?;
            Ok(DurableBodyResult::Yield)
        })
    }
}

/// The stop of the steps opens its transaction and waits for the row of the
/// run. The attempt of the step begins in that time: under the shared lock of
/// the run, after the start of the stop's transaction.
#[tokio::test]
async fn a_stop_of_a_step_whose_attempt_began_while_the_stop_waited_is_requested_after_the_begin() {
    let h = fixture().await;
    let run = run_with_a_waiting_step(&h).await;
    let claimed = claim_one_attempt(&h).await;
    let observer = h.db.connect().await;
    let (code, at_the_stop, go) = hand_off();
    let (report, ()) = tokio::join!(h.durable_turn_of(HELD, stops_the_task(code)), async {
        at_the_stop.await.expect("the code reaches the stop");
        let row = Holder::connect(h.db.url()).await;
        row.begin().await;
        let _locked = row
            .query(
                "SELECT 1 FROM perennial.perennial_workflow_runs WHERE id = $1 FOR UPDATE",
                &[&run],
            )
            .await;
        go.send(()).expect("the code goes on");
        let _stop = wait_until_blocked_by(&observer, row.pid(), LockWait::Row).await;
        let begun = begin_the_attempt(&h, &claimed).await;
        assert!(
            matches!(begun, BeginAttemptOutcome::Begun { .. }),
            "the attempt begins while the stop waits: {begun:?}"
        );
        row.rollback().await;
    });
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Suspend { .. }),
        "the stop waits for the end of the attempt: {:?}",
        report.outcome
    );
    let requested_after_the_begin = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_attempt_queue \
         WHERE workflow_run_id = $1 AND state = 5 AND stop_requested_at >= begun_at",
        &[&run],
    )
    .await;
    assert_eq!(requested_after_the_begin, 1);
    h.teardown().await;
}
