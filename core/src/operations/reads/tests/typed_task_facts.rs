//! The facts that API v9 exposes in a task run read, read back from a real
//! run: its idempotency key text, its operation key, its queue, the schedule
//! fire that made it, the cause of the stop of a live attempt, and the typed
//! causes of the end of an attempt.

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

use super::support::{
    begin_attempt, connect_app, connect_plain, run, send_task_run, ErasableCodec,
};
use crate::operations::reads::*;
use perennial_core_model::catalog::{
    BuiltInCode, CancelCause, ChildProcessExitKind, DeadlineCause, RunEndKind, SeatEndCode,
};
use perennial_core_model::core::config::{IntervalSchedule, SchedulePattern};
use perennial_core_model::core::task::{AttemptStopCause, InvocationKind, SendOnce};
use perennial_core_model::core::value_codec::ValueCodec;
use perennial_core_model::refusal::TaskRunId;
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::schedules::{
    create_data_schedule, fire_schedule_now, CreateDataScheduleOutcome, CreateDataScheduleRequest,
    FireScheduleNowOutcome, FireScheduleNowRequest, FiredRun, ScheduleTarget,
};
use perennial_core_store::feed::event::TaskRunEndCause;
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::history::reads::{RunKeyText, RunQueue, RunQueueShapeError};
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

fn state_of(run: TaskRunId) -> ReadTaskState {
    ReadTaskState {
        run,
        expected: ExpectedDefinition::Any,
    }
}

/// Sends one run of `plain_task` with the idempotency key `key`, encoded by
/// `codec` when one is given.
async fn send_keyed(fx: &TaskSendFixture, key: &str, codec: Option<&dyn ValueCodec>) -> TaskRunId {
    let mut item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    item.once = Some(SendOnce {
        key: key.to_owned(),
        keep_micros: None,
    });
    let config = PrepareSendConfig {
        codec,
        ..PrepareSendConfig::default()
    };
    let prepared = prepare_task_send(&item, &config).expect("prepare the keyed send");
    let sent = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send the keyed task");
    match sent.item {
        SendItemOutcome::Sent { task_run_id, .. } => TaskRunId::new(task_run_id),
        other => panic!("expected Sent, got {other:?}"),
    }
}

#[tokio::test]
async fn a_keyed_send_reads_back_the_text_of_its_idempotency_key() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let keyed = send_keyed(&fx, "order-17", None).await;
    let unkeyed = send_task_run(&fx, "plain_task").await;
    let detail = run(&on, state_of(keyed)).await.expect("the keyed run");
    assert_eq!(
        detail.run.idempotency_key,
        Some(RunKeyText::Decoded("order-17".to_owned()))
    );
    let detail = run(&on, state_of(unkeyed)).await.expect("the plain run");
    assert_eq!(detail.run.idempotency_key, None);
}

#[tokio::test]
async fn an_idempotency_key_that_the_codec_erased_reads_back_as_erased() {
    let fx = TaskSendFixture::new().await;
    let codec = ErasableCodec::new();
    let on = connect_app(fx.pool.url(), Arc::clone(&codec) as Arc<dyn ValueCodec>).await;
    let keyed = send_keyed(&fx, "order-18", Some(codec.as_ref())).await;
    let before = run(&on, state_of(keyed)).await.expect("the run");
    assert_eq!(
        before.run.idempotency_key,
        Some(RunKeyText::Decoded("order-18".to_owned()))
    );
    codec.erase();
    let after = run(&on, state_of(keyed))
        .await
        .expect("the run after erasure");
    assert!(matches!(
        after.run.idempotency_key,
        Some(RunKeyText::Erased(_))
    ));
}

#[tokio::test]
async fn a_task_run_reads_back_its_operation_key_and_its_queue() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let id = send_task_run(&fx, "plain_task").await;
    let detail = run(&on, state_of(id)).await.expect("the run");
    assert_eq!(detail.run.operation_key.to_text(), id.uuid().to_string());
    assert!(matches!(detail.run.queue, RunQueue::Named(_)));
    assert_eq!(detail.run.origin, PublicRunOrigin::SentByCaller);
}

#[test]
fn an_inline_and_a_database_step_run_have_no_queue_each_by_its_name_and_a_queued_run_needs_one() {
    assert_eq!(
        RunQueue::of(InvocationKind::Inline, None),
        Ok(RunQueue::InlineStep)
    );
    assert_eq!(
        RunQueue::of(InvocationKind::DatabaseStep, None),
        Ok(RunQueue::DatabaseStep)
    );
    assert_eq!(
        RunQueue::of(InvocationKind::Queued, Some("default".to_owned())),
        Ok(RunQueue::Named("default".to_owned()))
    );
    assert_eq!(
        RunQueue::of(InvocationKind::Queued, None),
        Err(RunQueueShapeError::QueuedRunWithoutQueue)
    );
    for invocation in [InvocationKind::Inline, InvocationKind::DatabaseStep] {
        assert_eq!(
            RunQueue::of(invocation, Some("default".to_owned())),
            Err(RunQueueShapeError::StepRunWithQueue { invocation })
        );
    }
}

fn assert_scheduled_fire(
    origin: PublicRunOrigin,
    expected_schedule: &str,
    expected_at: chrono::DateTime<chrono::Utc>,
) {
    match origin {
        PublicRunOrigin::ScheduledFire {
            schedule,
            fire_time,
        } => {
            assert_eq!(schedule, expected_schedule);
            assert_eq!(fire_time.timestamp_millis(), expected_at.timestamp_millis());
        }
        other @ (PublicRunOrigin::SentByCaller
        | PublicRunOrigin::SentByRun { .. }
        | PublicRunOrigin::RerunOf { .. }
        | PublicRunOrigin::EndHookOf { .. }) => {
            panic!("expected ScheduledFire origin, got {other:?}")
        }
    }
}

#[tokio::test]
async fn a_scheduled_fire_reads_back_its_schedule_its_fire_time_and_its_source() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let created = create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "typed.sched".to_owned(),
            command_id: fx.mint_id_at_db_now().await,
            operator_reason: "create".to_owned(),
            pattern: SchedulePattern::Interval(IntervalSchedule {
                every: Duration::from_secs(60),
            }),
            timezone: "UTC".to_owned(),
            target: ScheduleTarget::Task {
                task_name: "plain_task".to_owned(),
                priority: None,
                deadline_after: None,
            },
            plain_input: br#"{"typed":1}"#.to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        None,
    )
    .await
    .expect("create the schedule");
    let CreateDataScheduleOutcome::Applied { next_fire_at, .. } = created else {
        panic!("the schedule was not created: {created:?}");
    };
    let fired = fire_schedule_now(
        &fx.core,
        StatementLog::Off,
        None,
        &FireScheduleNowRequest {
            name: "typed.sched".to_owned(),
            fire_time: perennial_core_store::broker::schedules::ScheduleFireTime::new(next_fire_at)
                .expect("a fire time in whole microseconds"),
            command_id: fx.mint_id_at_db_now().await,
            operator_reason: "typed fire".to_owned(),
        },
    )
    .await
    .expect("fire the slot");
    let FireScheduleNowOutcome::Fired {
        run: FiredRun::Task { task_run_id },
        ..
    } = fired
    else {
        panic!("the slot did not fire a task run: {fired:?}");
    };
    let detail = run(&on, state_of(TaskRunId::new(task_run_id)))
        .await
        .expect("the fired run");
    assert_scheduled_fire(detail.run.origin, "typed.sched", next_fire_at);
}

#[tokio::test]
async fn a_live_attempt_with_a_stop_request_reads_back_the_cause_of_the_stop() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let id = send_task_run(&fx, "plain_task").await;
    begin_attempt(&fx, id).await;
    let before = run(&on, state_of(id)).await.expect("the begun run");
    let PublicTaskRunLifecycle::Live(live) = before.state else {
        panic!("the run is open");
    };
    assert_eq!(live.stop_cause, None);
    let _ = sql::query(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 5, stop_cause = 3, stop_requested_at = perennial.perennial_now() \
         WHERE task_run_id = $1",
    )
    .bind(id.uuid())
    .execute(&fx.pool)
    .await
    .expect("request the stop");
    let after = run(&on, state_of(id)).await.expect("the stopped run");
    let PublicTaskRunLifecycle::Live(live) = after.state else {
        panic!("the run is open");
    };
    assert_eq!(live.stop_cause, Some(AttemptStopCause::TaskRunCancel));
}

/// Registers the engine-written error code `code`.
async fn register_error_code(fx: &TaskSendFixture, code: &str) {
    let _ = sql::query(
        "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
         SELECT coalesce(max(error_code_id), 0) + 1, $1 FROM perennial.perennial_error_codes \
         ON CONFLICT (code) DO NOTHING",
    )
    .bind(code.to_owned())
    .execute(&fx.pool)
    .await
    .expect("register the error code");
}

/// Ends the begun attempt of `id` as failed with `code`, the seat end
/// `seat_end` and the exit of its child process.
async fn end_failed(fx: &TaskSendFixture, id: TaskRunId, code: &str, seat_end: SeatEndCode) {
    register_error_code(fx, code).await;
    let generation = begin_attempt(fx, id).await;
    let _ = sql::query(
        "SELECT write_status FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, p_ended_by => 1::smallint, \
             p_outcome => 2::smallint, p_worker_id => $3, p_claim_generation => $4, \
             p_attempt => 1::smallint, p_ended_how => $5::smallint, p_exit_kind => 1::smallint, \
             p_exit_value => 9, p_error_code => $6, p_error_message => 'the child died')",
    )
    .bind(id.uuid())
    .bind(fx.period_14d_class)
    .bind(fx.ids.worker_id)
    .bind(generation)
    .bind(seat_end.to_db_code())
    .bind(code.to_owned())
    .fetch_one(&fx.pool)
    .await
    .expect("end the attempt as failed");
}

#[tokio::test]
async fn a_failed_attempt_reads_back_its_seat_end_its_exit_kind_and_its_built_in_cause() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let id = send_task_run(&fx, "plain_task").await;
    end_failed(
        &fx,
        id,
        BuiltInCode::AttemptCrashedItsChildProcess.as_str(),
        SeatEndCode::CrashedAloneInFreshChildProcess,
    )
    .await;
    let detail = run(&on, state_of(id)).await.expect("the ended run");
    let PublicTaskRunLifecycle::Ended(end) = detail.state else {
        panic!("the run ended");
    };
    assert_eq!(end.outcome, RunEndKind::Failed);
    assert_eq!(
        end.ended_how,
        Some(BuiltInCode::AttemptCrashedItsChildProcess)
    );
    assert_eq!(end.exit_kind, Some(ChildProcessExitKind::OsSignal));
    assert_eq!(
        end.cause,
        TaskRunEndCause::BuiltIn(BuiltInCode::AttemptCrashedItsChildProcess)
    );
}

/// Ends the waiting run `id` by `ended_by` as `outcome` with the error code `code`.
async fn end_waiting(fx: &TaskSendFixture, id: TaskRunId, ended_by: i16, outcome: i16, code: &str) {
    register_error_code(fx, code).await;
    let status: String = sql::query_scalar(
        "SELECT write_status FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, p_ended_by => $3::smallint, \
             p_outcome => $4::smallint, p_error_code => $5)",
    )
    .bind(id.uuid())
    .bind(fx.period_14d_class)
    .bind(ended_by)
    .bind(outcome)
    .bind(code.to_owned())
    .fetch_one(&fx.pool)
    .await
    .expect("end the waiting run");
    assert_eq!(status, "APPLIED");
}

/// The end cause that the read of `id` answers.
async fn end_cause_of(on: &Connected, id: TaskRunId) -> TaskRunEndCause {
    let detail = run(on, state_of(id)).await.expect("the ended run");
    let PublicTaskRunLifecycle::Ended(end) = detail.state else {
        panic!("the run ended");
    };
    end.cause
}

#[tokio::test]
async fn a_cancelled_and_an_expired_run_read_back_their_cause_in_the_closed_lists() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let cancelled = send_task_run(&fx, "plain_task").await;
    end_waiting(&fx, cancelled, 3, 3, "TASK_RUN_CANCELLED_BY_OPERATOR").await;
    assert_eq!(
        end_cause_of(&on, cancelled).await,
        TaskRunEndCause::Cancel(CancelCause::TaskRunCancelledByOperator)
    );
    let stopped = send_task_run(&fx, "plain_task").await;
    end_waiting(&fx, stopped, 3, 3, "TASK_CANCELLED").await;
    assert_eq!(
        end_cause_of(&on, stopped).await,
        TaskRunEndCause::Cancel(CancelCause::TaskRunCancelledByOperator)
    );
    let expired = send_task_run(&fx, "plain_task").await;
    end_waiting(&fx, expired, 5, 4, "DEADLINE_PASSED_BEFORE_ATTEMPT").await;
    assert_eq!(
        end_cause_of(&on, expired).await,
        TaskRunEndCause::Deadline(DeadlineCause::DeadlinePassedBeforeAttempt)
    );
}

#[tokio::test]
async fn a_superseded_attempt_reads_back_its_cause_and_the_final_attempt_its_own() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let id = send_task_run(&fx, "plain_task").await;
    end_failed(
        &fx,
        id,
        BuiltInCode::TaskTimeout.as_str(),
        SeatEndCode::TimeLimitAloneInOwnCode,
    )
    .await;
    let attempts = run(
        &on,
        ReadAttempts {
            run: id,
            expected: ExpectedDefinition::Any,
        },
    )
    .await
    .expect("the attempts");
    let entry = attempts.attempts.last().expect("one attempt");
    assert_eq!(
        entry.cause,
        TaskRunEndCause::BuiltIn(BuiltInCode::TaskTimeout)
    );
    assert_eq!(entry.ended_how, Some(BuiltInCode::TaskTimeout));
    assert_eq!(entry.exit_kind, Some(ChildProcessExitKind::OsSignal));
}
