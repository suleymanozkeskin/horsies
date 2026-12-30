//! The calls of a durable function. A call writes its step, and the fact that
//! the step stands for, in a transaction of its own under the lock of the run.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use super::super::support::{at, declared, until_hour};
use super::{
    fixture, go_arrives, step_through_the_run_lock, turn_under_the_lock,
    turn_with_a_body_before_the_lock, DATABASE_STEP, GO, HELD, HOUR, PEER, PROGRESS, RETRIED_CODE,
    SIGNAL_CONSUMED, STATE_CHANGE, STEP_CHANGE,
};
use perennial_core_durable::durable::database_step::{
    DatabaseStepBodyError, DatabaseStepConfig, DatabaseStepTarget,
};
use perennial_core_durable::durable::inline_step::{InlineStepBodyError, InlineStepConfig};
use perennial_core_durable::durable::recorded_calls::{
    DurableSignalOrStartRequest, RecordedReadTarget, RecordedReadWhat, RecordedSend,
};
use perennial_core_durable::durable::waits::WaitFirstAnswer;
use perennial_core_durable::durable::{
    DurableBodyError, DurableBodyResult, DurableChildRequest, DurableContext, DurableSleepRequest,
    DurableTaskRequest, DurableTurnOutcome, StepRetry,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    retrying_task_options, DurableBodyFuture, GraphTestHarness,
};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::fault_seam::IdClock;
use perennial_core_model::core::task::send_types::SendOnce;
use perennial_core_store::broker::task_run_cancel::CancelScope;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::enqueue::TaskSendItem;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::change_waiters::TaskRunLocation;
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use perennial_core_store::workflow_engine::signals::{
    SignalDedup, SignalMatchKey, SignalSendRequest,
};
use perennial_core_store::workflow_engine::start::WorkflowStartItem;

fn records_values(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let _time = ctx.now().await?;
        let _id = ctx.new_id().await?;
        let _value = ctx.record(|| b"1".to_vec()).await?;
        let _patched = ctx.patch("a-change").await?;
        ctx.publish(PROGRESS, b"1").await?;
        Ok(DurableBodyResult::Yield)
    })
}

#[tokio::test]
async fn the_recorded_and_published_values_of_a_run_have_times_read_under_its_lock() {
    let h = fixture().await;
    let run = h.start_graph(HELD, 1, b"{}").await;
    let expected = [
        "run wake_up_began_at",
        "step recorded_at 1",
        "step recorded_at 2",
        "step recorded_at 3",
        "step recorded_at 4",
        "step recorded_at 5",
        "outcome of step 3",
        STEP_CHANGE,
        "published value 1",
        "wake-up record ",
    ];
    let outcome = turn_under_the_lock(&h, run, "the values", &expected, records_values).await;
    assert!(
        matches!(outcome, DurableTurnOutcome::Yield { .. }),
        "got {outcome:?}"
    );
    h.teardown().await;
}

fn starts_steps_and_stops_one(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let work = ctx
            .start_task(DurableTaskRequest::new("t.a", b"1".to_vec()))
            .await?;
        let _child = ctx
            .start_child(DurableChildRequest::new(PEER, b"1".to_vec()))
            .await?;
        ctx.stop_steps(&[work]).await?;
        ctx.sleep(DurableSleepRequest::after(HOUR)).await?;
        Ok(DurableBodyResult::Yield)
    })
}

#[tokio::test]
async fn the_started_and_stopped_steps_of_a_run_have_times_read_under_its_lock() {
    let h = fixture().await;
    let run = h.start_graph(HELD, 1, b"{}").await;
    let expected = [
        "step recorded_at 1",
        "step started_at 1",
        "step recorded_at 2",
        "child start ",
        "task end ",
        "step ended_at 1",
        "step recorded_at 3",
        "step recorded_at 4",
        STEP_CHANGE,
        "wake-up record ",
    ];
    let outcome =
        turn_under_the_lock(&h, run, "the steps", &expected, starts_steps_and_stops_one).await;
    assert!(
        matches!(outcome, DurableTurnOutcome::Suspend { .. }),
        "got {outcome:?}"
    );
    h.teardown().await;
}

/// The retry of a step whose first attempt fails with [`RETRIED_CODE`]: the
/// second attempt is due 1 second later.
fn one_retry() -> StepRetry {
    StepRetry::from_stored_options(&retrying_task_options(2, &[RETRIED_CODE]))
}

fn runs_a_retried_inline_step(
    attempts: &Arc<AtomicUsize>,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    let attempts = Arc::clone(attempts);
    move |ctx| {
        Box::pin(async move {
            let config = InlineStepConfig {
                retry: one_retry(),
                ..InlineStepConfig::default()
            };
            let _outcome = ctx
                .inline_step("t.a", b"1".to_vec(), config, &[], move |_input| {
                    let attempt = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                    async move {
                        match attempt {
                            1 => Err(InlineStepBodyError::Declared {
                                error_code: RETRIED_CODE.to_owned(),
                                error_message: None,
                                error_data: None,
                                retryable: true,
                            }),
                            _ => Ok(b"1".to_vec()),
                        }
                    }
                })
                .await?;
            Ok(DurableBodyResult::Yield)
        })
    }
}

#[tokio::test]
async fn the_attempts_of_an_inline_step_have_times_read_under_the_run_lock() {
    let h = fixture().await;
    h.install_test_clock().await;
    let run = h.start_graph(HELD, 1, b"{}").await;
    let attempts = Arc::new(AtomicUsize::new(0));
    let failed = [
        "step recorded_at 1",
        "step inline_attempt_began_at 1",
        "superseded attempt 1 of ",
    ];
    let first = turn_under_the_lock(
        &h,
        run,
        "the failed attempt",
        &failed,
        runs_a_retried_inline_step(&attempts),
    )
    .await;
    assert!(
        matches!(first, DurableTurnOutcome::Suspend { .. }),
        "got {first:?}"
    );
    h.advance_clock(2).await;
    let ended = [
        "step inline_attempt_began_at 1",
        "task end ",
        "step ended_at 1",
    ];
    let second = turn_under_the_lock(
        &h,
        run,
        "the second attempt",
        &ended,
        runs_a_retried_inline_step(&attempts),
    )
    .await;
    assert!(
        matches!(second, DurableTurnOutcome::Yield { .. }),
        "got {second:?}"
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    h.teardown().await;
}

fn runs_a_retried_database_step(
    h: &GraphTestHarness,
    attempts: &Arc<AtomicUsize>,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    let target = DatabaseStepTarget {
        pool: Arc::clone(&h.pool),
        app_database: AppDatabaseName::parse("main").expect("an app database name"),
        ids: IdClock::Wall,
    };
    let attempts = Arc::clone(attempts);
    move |ctx| {
        Box::pin(async move {
            let config = DatabaseStepConfig {
                retry: one_retry(),
                ..DatabaseStepConfig::default()
            };
            let _outcome = ctx
                .database_step(
                    &target,
                    DATABASE_STEP,
                    b"1".to_vec(),
                    config,
                    &[],
                    move |_tx| {
                        let attempt = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                        Box::pin(async move {
                            match attempt {
                                1 => Err(DatabaseStepBodyError::Declared {
                                    error_code: RETRIED_CODE.to_owned(),
                                    error_message: None,
                                    error_data: None,
                                }),
                                _ => Ok(b"1".to_vec()),
                            }
                        })
                    },
                )
                .await?;
            Ok(DurableBodyResult::Yield)
        })
    }
}

#[tokio::test]
async fn the_ends_of_a_database_step_have_times_read_under_the_run_lock() {
    let h = fixture().await;
    h.install_test_clock().await;
    let run = h.start_graph(HELD, 1, b"{}").await;
    let attempts = Arc::new(AtomicUsize::new(0));
    let failed = ["step recorded_at 1", "superseded attempt 1 of "];
    let first = turn_with_a_body_before_the_lock(
        &h,
        run,
        "the failed attempt",
        &failed,
        runs_a_retried_database_step(&h, &attempts),
    )
    .await;
    assert!(
        matches!(first, DurableTurnOutcome::Suspend { .. }),
        "got {first:?}"
    );
    h.advance_clock(2).await;
    let ended = ["task end ", "step ended_at 1", "outcome of step 1"];
    let second = turn_with_a_body_before_the_lock(
        &h,
        run,
        "the second attempt",
        &ended,
        runs_a_retried_database_step(&h, &attempts),
    )
    .await;
    assert!(
        matches!(second, DurableTurnOutcome::Yield { .. }),
        "got {second:?}"
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    h.teardown().await;
}

/// The code that calls other runs: a task run and a run of [`PEER`] of its
/// own, and the run `peer`.
fn calls_other_runs(
    h: &GraphTestHarness,
    peer: WorkflowRunLocation,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    let (task_class, workflow_class) = (h.task_class_id, h.workflow_class_id);
    let start = WorkflowStartItem::new(PEER, Some(1), workflow_class, b"1".to_vec());
    let mut keyed_start = start.clone();
    keyed_start.once = Some(SendOnce::new("a-key", 3_600).expect("a key"));
    move |ctx| {
        Box::pin(async move {
            let item = TaskSendItem::new("t.a", task_class, b"1".to_vec());
            let RecordedSend::Sent { task_run_id, .. } = ctx.send(item).await? else {
                panic!("expected a sent task run");
            };
            let _started = ctx.start(start).await?;
            let _signalled = ctx
                .signal(SignalSendRequest {
                    target: peer,
                    expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
                        PEER.to_owned(),
                    ),
                    signal_name: GO.to_owned(),
                    payload: b"1".to_vec(),
                    match_key: SignalMatchKey::NoKey,
                    dedup: SignalDedup::ByRequestId,
                    request_id: mint_workflow_id().expect("a request id"),
                })
                .await?;
            let _signalled_or_started = ctx
                .signal_or_start(DurableSignalOrStartRequest {
                    start: keyed_start,
                    signal_name: GO.to_owned(),
                    payload: b"1".to_vec(),
                    match_key: SignalMatchKey::NoKey,
                    dedup: SignalDedup::ByRequestId,
                })
                .await?;
            let read = RecordedReadTarget::WorkflowRun {
                run: peer,
                workflow_name: PEER.to_owned(),
            };
            let _state = ctx.read_other_run(read, RecordedReadWhat::State).await?;
            let _asked = ctx.request_end(peer, HOUR, "a race test").await?;
            let _paused = ctx
                .command_workflow_run(peer, WorkflowRunCommandAction::Pause, "a race test")
                .await?;
            let sent = TaskRunLocation {
                task_run_id,
                retention_class_id: task_class,
            };
            let _cancelled = ctx
                .cancel_task_run(sent, CancelScope::StopIfRunning, "a race test")
                .await?;
            Ok(DurableBodyResult::Yield)
        })
    }
}

#[tokio::test]
async fn the_recorded_calls_to_other_runs_have_times_read_under_the_lock_of_the_caller() {
    let h = fixture().await;
    let peer = h.start_graph(PEER, 1, b"{}").await;
    let run = h.start_graph(HELD, 1, b"{}").await;
    let steps: Vec<String> = (1..=8)
        .map(|step| format!("step ended_at {step}"))
        .collect();
    let mut expected: Vec<&str> = steps.iter().map(String::as_str).collect();
    expected.push(STEP_CHANGE);
    let body = calls_other_runs(&h, at(&h, peer));
    let outcome = turn_under_the_lock(&h, run, "the recorded calls", &expected, body).await;
    assert!(
        matches!(outcome, DurableTurnOutcome::Yield { .. }),
        "got {outcome:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn the_recorded_calls_to_another_run_have_times_read_under_the_lock_of_their_target() {
    let h = fixture().await;
    let peer = h.start_graph(PEER, 1, b"{}").await;
    let _caller = h.start_graph(HELD, 1, b"{}").await;
    let calls = Box::pin(h.durable_turn_of(HELD, calls_other_runs(&h, at(&h, peer))));
    let (report, writes) = step_through_the_run_lock(&h, peer, calls).await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Yield { .. }),
        "got {:?}",
        report.outcome
    );
    let expected = [
        "signal ",
        "command row kind 11 ",
        "command row kind 1 ",
        STATE_CHANGE,
    ];
    writes.assert_under_the_lock("the calls to the peer", &expected);
    h.teardown().await;
}

fn waits_for_go_and_replies(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let signal = match ctx.wait_first(&[declared(GO)], until_hour()).await? {
            WaitFirstAnswer::SignalReceived { signal, .. } => signal,
            other @ (WaitFirstAnswer::StepEnded { .. }
            | WaitFirstAnswer::EndRequested { .. }
            | WaitFirstAnswer::Changed { .. }
            | WaitFirstAnswer::TimeReached { .. }) => panic!("expected a signal, got {other:?}"),
        };
        ctx.reply(&signal, b"1").await?;
        Ok::<_, DurableBodyError>(DurableBodyResult::Yield)
    })
}

/// The times of a wait that a signal ends, and of the reply to the signal.
const ANSWERED_AND_REPLIED: [&str; 5] = [
    SIGNAL_CONSUMED,
    "step ended_at 1",
    "outcome of step 1",
    "step ended_at 2",
    "reply to signal ",
];

#[tokio::test]
async fn a_wait_that_a_buffered_signal_ends_at_once_has_times_read_under_the_run_lock() {
    let h = fixture().await;
    let run = h.start_graph(HELD, 1, b"{}").await;
    go_arrives(&h, run).await;
    let outcome = turn_under_the_lock(
        &h,
        run,
        "the answered wait",
        &ANSWERED_AND_REPLIED,
        waits_for_go_and_replies,
    )
    .await;
    assert!(
        matches!(outcome, DurableTurnOutcome::Yield { .. }),
        "got {outcome:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn an_open_wait_and_its_end_by_a_later_signal_have_times_read_under_the_run_lock() {
    let h = fixture().await;
    let run = h.start_graph(HELD, 1, b"{}").await;
    let opened = ["step recorded_at 1", "step started_at 1", STEP_CHANGE];
    let waiting =
        turn_under_the_lock(&h, run, "the open wait", &opened, waits_for_go_and_replies).await;
    assert!(
        matches!(waiting, DurableTurnOutcome::Suspend { .. }),
        "got {waiting:?}"
    );
    go_arrives(&h, run).await;
    let answered = turn_under_the_lock(
        &h,
        run,
        "the end of the wait",
        &ANSWERED_AND_REPLIED,
        waits_for_go_and_replies,
    )
    .await;
    assert!(
        matches!(answered, DurableTurnOutcome::Yield { .. }),
        "got {answered:?}"
    );
    h.teardown().await;
}
