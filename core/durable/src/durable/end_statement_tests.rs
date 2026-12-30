//! The end statements that a wake-up of a durable run sends for the steps of
//! its run: the end of an inline step, of a lost inline attempt and of a
//! database step, the cancels of `stop_steps`, and the cancels of an ending.
//!
//! - A refused end statement keeps its cause: a refusal that may clear ends
//!   the wake-up with an error that its host treats as such, so the wake-up
//!   runs again.
//! - The end of a step takes each error message that a body can give.
//! - An ending and `stop_steps` cancel any number of open steps, also more
//!   than one end batch holds.
//! - A step attempt that fails in the ending of its run gets no retry.
//! - While the engine writes an end, the wake-up is in the phase of a database
//!   call: a time limit that passes then is not blamed on the code of the run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::oneshot;
use uuid::Uuid;

use super::claim_fence_tests::{database_target, written_by};
use super::started_step_tests::cancel;
use super::tests::{flaky_retry_options, DurableFixture};
use super::*;
use crate::durable::wake_up::{
    record_wake_up_crash_or_quarantine, WakeUpCrashRecordRequest, WakeUpFailureKind,
};
use crate::durable_test_support::graph_harness::DurableBodyFuture;
use crate::durable_test_support::run_end::refuse_end_writes;
use crate::host::running_body::wake_up_host::WakeUpPhaseTracker;
use crate::host::running_body::wake_up_report::WakeUpPhase;
use perennial_core_model::catalog::SeatEndCode;
use perennial_core_model::core::defaults::END_BATCH_MAXIMUM;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::workflow_engine::unbegun_wake_up::StepsRecorded;

/// One open step more than one end batch holds.
const STEPS_OF_TWO_BATCHES: usize = END_BATCH_MAXIMUM + 1;

/// The time limit of a wake-up whose end write never succeeds: the end of an
/// inline attempt is written again while its wake-up has time.
const SHORT_WAKE_UP: Duration = Duration::from_secs(2);

/// Runs the due wake-up of the parent with `code`.
pub(super) async fn turn<F>(
    fx: &DurableFixture,
    code: F,
) -> Result<DurableWakeUpReport, BrokerError>
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    turn_with(fx, DurableRunOptions::for_test_url(fx.db.url()), code).await
}

/// [`turn`] in a wake-up with the time limit [`SHORT_WAKE_UP`].
async fn short_turn<F>(fx: &DurableFixture, code: F) -> Result<DurableWakeUpReport, BrokerError>
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    let options = DurableRunOptions {
        wake_up_time_limit: SHORT_WAKE_UP,
        ..DurableRunOptions::for_test_url(fx.db.url())
    };
    turn_with(fx, options, code).await
}

pub(super) async fn turn_with<F>(
    fx: &DurableFixture,
    options: DurableRunOptions,
    code: F,
) -> Result<DurableWakeUpReport, BrokerError>
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &options,
        code,
    )
    .await
}

/// Starts `count` queued task steps.
async fn start_steps(
    ctx: &mut DurableContext,
    count: usize,
) -> Result<Vec<DurableHandle>, DurableBodyError> {
    let mut steps = Vec::with_capacity(count);
    for _step in 0..count {
        let request = DurableTaskRequest::new("work.echo", b"1".to_vec());
        steps.push(ctx.start_task(request).await?);
    }
    Ok(steps)
}

/// The code that starts `count` task steps and waits for each of them.
fn waits_for_steps(
    count: usize,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    move |ctx| {
        Box::pin(async move {
            for step in start_steps(ctx, count).await? {
                let _outcome = ctx.await_step(step)?;
            }
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    }
}

/// The code that starts `count` task steps, stops them and returns.
fn stops_steps(
    count: usize,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    move |ctx| {
        Box::pin(async move {
            let steps = start_steps(ctx, count).await?;
            ctx.stop_steps(&steps).await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    }
}

/// The code of one inline step whose body ends with `end`.
pub(super) fn runs_an_inline_step(
    end: Result<Vec<u8>, InlineStepBodyError>,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    move |ctx| {
        Box::pin(async move {
            let config = InlineStepConfig::default();
            let _outcome = ctx
                .inline_step("work.inline", b"{}".to_vec(), config, &[], move |_input| {
                    std::future::ready(end.clone())
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    }
}

/// The code of one inline step whose body never ends; the body sends
/// `reached`.
fn runs_an_endless_inline_step(
    reached: oneshot::Sender<()>,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    let mut reached = Some(reached);
    move |ctx| {
        Box::pin(async move {
            let config = InlineStepConfig::default();
            let _outcome = ctx
                .inline_step("work.inline", b"{}".to_vec(), config, &[], move |_input| {
                    if let Some(reached) = reached.take() {
                        reached.send(()).expect("the test waits for the body");
                    }
                    std::future::pending()
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    }
}

/// Runs the due wake-up into the body of an inline step and loses its worker
/// there: the attempt has no end, and the wake-up goes back to the queue with
/// the record of the loss.
async fn lose_the_worker_in_an_inline_step(fx: &DurableFixture) {
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let (reached, in_the_body) = oneshot::channel();
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let wake_up = Box::pin(run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &options,
        runs_an_endless_inline_step(reached),
    ));
    tokio::select! {
        ended = wake_up => panic!("the wake-up ended in its inline step: {ended:?}"),
        reached = in_the_body => reached.expect("the body of the inline step runs"),
    }
    let lost = WakeUpCrashRecordRequest {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: fx.wf_rc_id,
        worker_id: fx.ids.worker_id,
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
    let _released = record_wake_up_crash_or_quarantine(&fx.pool, StatementLog::Off, &lost)
        .await
        .expect("the lost wake-up goes back to the queue");
}

/// Asserts that a wake-up whose end statement was refused as the loser of a
/// deadlock ended with that cause: an error that may clear.
fn assert_may_clear(ended: &Result<DurableWakeUpReport, BrokerError>) {
    assert!(
        matches!(ended, Err(error) if error.is_retryable()),
        "the refused end lost its cause: {ended:?}"
    );
}

#[tokio::test]
async fn a_refused_end_of_an_inline_step_that_returned_may_clear() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    refuse_end_writes(fx.db.client()).await;

    let ended = short_turn(&fx, runs_an_inline_step(Ok(b"1".to_vec()))).await;

    assert_may_clear(&ended);
}

#[tokio::test]
async fn a_refused_end_of_an_inline_step_that_failed_may_clear() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    refuse_end_writes(fx.db.client()).await;
    let failure = InlineStepBodyError::Declared {
        error_code: "APP_DECLARED_ERR".to_owned(),
        error_message: None,
        error_data: None,
        retryable: false,
    };

    let ended = short_turn(&fx, runs_an_inline_step(Err(failure))).await;

    assert_may_clear(&ended);
}

/// The next wake-up ends the attempt that a lost worker left.
#[tokio::test]
async fn a_refused_end_of_a_lost_inline_attempt_may_clear() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    lose_the_worker_in_an_inline_step(&fx).await;
    refuse_end_writes(fx.db.client()).await;

    let ended = turn(&fx, runs_an_inline_step(Ok(b"1".to_vec()))).await;

    assert_may_clear(&ended);
}

#[tokio::test]
async fn a_refused_end_of_a_database_step_may_clear() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let target = database_target(&fx);
    refuse_end_writes(fx.db.client()).await;

    let ended = turn(&fx, move |ctx| {
        Box::pin(async move {
            let config = DatabaseStepConfig::default();
            let _outcome = ctx
                .database_step(&target, "work.db", b"{}".to_vec(), config, &[], |_tx| {
                    Box::pin(async { Ok(b"1".to_vec()) })
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;

    assert_may_clear(&ended);
}

#[tokio::test]
async fn a_refused_cancel_of_a_stopped_step_may_clear() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    refuse_end_writes(fx.db.client()).await;

    let ended = turn(&fx, stops_steps(1)).await;

    assert_may_clear(&ended);
}

#[tokio::test]
async fn a_refused_cancel_of_an_ending_may_clear() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let _started = turn(&fx, waits_for_steps(1)).await.expect("the first turn");
    cancel(&fx, run).await;
    refuse_end_writes(fx.db.client()).await;

    let ended = turn(&fx, waits_for_steps(1)).await;

    assert_may_clear(&ended);
}

/// The code of one inline step that fails with `failure` and may run once
/// more.
pub(super) fn fails_an_inline_step_with_a_retry(
    failure: InlineStepBodyError,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    move |ctx| {
        Box::pin(async move {
            let config = InlineStepConfig {
                retry: StepRetry::from_stored_options(&flaky_retry_options(1, 60)),
                ..InlineStepConfig::default()
            };
            let _outcome = ctx
                .inline_step("work.inline", b"{}".to_vec(), config, &[], move |_input| {
                    std::future::ready(Err(failure.clone()))
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    }
}

/// The message of a failed inline step can hold U+0000, which no PostgreSQL
/// text holds: the attempt ends, and its row holds U+FFFD in its place.
#[tokio::test]
async fn an_inline_step_whose_message_holds_a_nul_character_ends_its_attempt() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let failure = InlineStepBodyError::Declared {
        error_code: "FLAKY".to_owned(),
        error_message: Some("out\0put".to_owned()),
        error_data: None,
        retryable: true,
    };

    let ended = turn(&fx, fails_an_inline_step_with_a_retry(failure)).await;

    assert!(
        ended.is_ok(),
        "the end of the attempt is refused: {ended:?}"
    );
    let message: Option<String> = fx
        .db
        .client()
        .query_one(
            "SELECT s.error_message FROM perennial.perennial_task_run_superseded_attempts s \
             JOIN perennial.perennial_task_runs r ON r.id = s.task_run_id \
             WHERE r.workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the superseded attempt of the step")
        .get(0);
    assert_eq!(message.as_deref(), Some("out\u{FFFD}put"));
}

/// Asserts that `run` has [`STEPS_OF_TWO_BATCHES`] task runs and that each of
/// them ended.
async fn assert_every_step_ended(fx: &DurableFixture, run: Uuid) {
    let (_steps, task_runs, ends, _superseded, _state) = written_by(fx, run).await;
    let every_step = i64::try_from(STEPS_OF_TWO_BATCHES).expect("a count of two batches");
    assert_eq!((task_runs, ends), (every_step, every_step));
}

#[tokio::test]
async fn an_ending_cancels_more_open_steps_than_one_batch_holds() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let started = turn(&fx, waits_for_steps(STEPS_OF_TWO_BATCHES)).await;
    assert!(
        matches!(&started, Ok(report) if matches!(report.outcome, DurableTurnOutcome::Suspend { .. })),
        "{started:?}"
    );
    cancel(&fx, run).await;

    let ended = turn(&fx, waits_for_steps(STEPS_OF_TWO_BATCHES)).await;

    assert!(
        matches!(&ended, Ok(report) if matches!(report.outcome, DurableTurnOutcome::Cancelled { .. })),
        "{ended:?}"
    );
    assert_every_step_ended(&fx, run).await;
}

#[tokio::test]
async fn stop_steps_cancels_more_open_steps_than_one_batch_holds() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;

    let ended = turn(&fx, stops_steps(STEPS_OF_TWO_BATCHES)).await;

    assert!(
        matches!(&ended, Ok(report) if matches!(report.outcome, DurableTurnOutcome::Completed { .. })),
        "{ended:?}"
    );
    assert_every_step_ended(&fx, run).await;
}

/// A run that is cancelled while the body of its inline step runs starts no
/// attempt: the step ends failed, although its retry policy admits a retry
/// of its code.
#[tokio::test]
async fn an_inline_step_that_fails_in_the_ending_of_its_run_gets_no_retry() {
    let fx = Arc::new(DurableFixture::new().await);
    let run = fx.start_parent(b"{}").await;
    let canceller = Arc::clone(&fx);

    let ended = turn(&fx, move |ctx| {
        Box::pin(async move {
            let config = InlineStepConfig {
                retry: StepRetry::from_stored_options(&flaky_retry_options(1, 60)),
                ..InlineStepConfig::default()
            };
            let _outcome = ctx
                .inline_step("work.inline", b"{}".to_vec(), config, &[], move |_input| {
                    let canceller = Arc::clone(&canceller);
                    async move {
                        cancel(&canceller, run).await;
                        Err(InlineStepBodyError::Declared {
                            error_code: "FLAKY".to_owned(),
                            error_message: None,
                            error_data: None,
                            retryable: true,
                        })
                    }
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;

    let (_steps, _task_runs, ends, superseded, _state) = written_by(&fx, run).await;
    assert_eq!(
        (ends, superseded),
        (1, 0),
        "the ending run plans another attempt: {ended:?}"
    );
}

/// How long a test waits for a statement that must wait for a lock.
const LOCK_WAIT_SEEN_WITHIN: Duration = Duration::from_secs(20);

/// Waits until a statement in the database of `observer` waits for a lock.
async fn wait_until_a_statement_waits(observer: &tokio_postgres::Client) {
    let waits = async {
        loop {
            let waiting: i64 = observer
                .query_one(
                    "SELECT count(*) FROM pg_stat_activity \
                     WHERE datname = current_database() AND wait_event_type = 'Lock'",
                    &[],
                )
                .await
                .expect("read the sessions of the database")
                .get(0);
            if waiting > 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(LOCK_WAIT_SEEN_WITHIN, waits)
        .await
        .expect("a statement of the wake-up waits for the lock");
}

/// The phase of `turn` while one of its statements waits for the lock that
/// `holder` has, and the end of the turn after `holder` gave the lock back.
pub(super) async fn phase_at_the_lock<T>(
    fx: &DurableFixture,
    holder: &tokio_postgres::Client,
    phase: &WakeUpPhaseTracker,
    turn: impl std::future::Future<Output = T>,
) -> (WakeUpPhase, T) {
    let observer = fx.db.connect().await;
    let mut turn = Box::pin(turn);
    let seen = tokio::select! {
        _ended = &mut turn => panic!("the turn ended and met no lock"),
        () = wait_until_a_statement_waits(&observer) => phase.current(),
    };
    holder
        .batch_execute("ROLLBACK")
        .await
        .expect("give the lock back");
    (seen, turn.await)
}

/// The options of a turn whose phase the test reads.
pub(super) fn options_with(fx: &DurableFixture, phase: &WakeUpPhaseTracker) -> DurableRunOptions {
    DurableRunOptions {
        phase: phase.clone(),
        ..DurableRunOptions::for_test_url(fx.db.url())
    }
}

/// The code of the run returned, and the write of its end waits for the run
/// row.
#[tokio::test]
async fn the_end_write_of_a_returned_run_is_in_the_phase_of_a_database_call() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let holder = Arc::new(fx.db.connect().await);
    let phase = WakeUpPhaseTracker::new(WakeUpPhase::ReplayOrUserCode);
    let in_the_code = Arc::clone(&holder);

    let returns = turn_with(&fx, options_with(&fx, &phase), move |_ctx| {
        Box::pin(async move {
            let hold = format!(
                "BEGIN; SELECT 1 FROM perennial.perennial_workflow_runs WHERE id = '{run}' FOR UPDATE"
            );
            in_the_code
                .batch_execute(&hold)
                .await
                .expect("hold the run row");
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    });
    let (seen, ended) = phase_at_the_lock(&fx, &holder, &phase, returns).await;

    assert!(seen.is_database_call_phase(), "{seen:?}");
    assert!(
        matches!(&ended, Ok(report) if matches!(report.outcome, DurableTurnOutcome::Completed { .. })),
        "{ended:?}"
    );
}

/// The run was cancelled, no code of it runs, and the cancel of its open step
/// waits for the queue entry of the step.
#[tokio::test]
async fn the_drain_of_an_ending_is_in_the_phase_of_a_database_call() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let started = turn(&fx, waits_for_steps(1)).await;
    assert!(
        matches!(&started, Ok(report) if matches!(report.outcome, DurableTurnOutcome::Suspend { .. })),
        "{started:?}"
    );
    cancel(&fx, run).await;
    let holder = fx.db.connect().await;
    let hold = format!(
        "BEGIN; SELECT 1 FROM perennial.perennial_attempt_queue \
         WHERE workflow_run_id = '{run}' FOR UPDATE"
    );
    holder
        .batch_execute(&hold)
        .await
        .expect("hold the queue entry of the step");
    let phase = WakeUpPhaseTracker::new(WakeUpPhase::ReplayOrUserCode);

    let drains = turn_with(&fx, options_with(&fx, &phase), waits_for_steps(1));
    let (seen, ended) = phase_at_the_lock(&fx, &holder, &phase, drains).await;

    assert!(seen.is_database_call_phase(), "{seen:?}");
    assert!(
        matches!(&ended, Ok(report) if matches!(report.outcome, DurableTurnOutcome::Cancelled { .. })),
        "{ended:?}"
    );
}
