//! The tests of `broker::task_contract_tests` that use the layer operations.

use crate::client_calls::refusal_of::stored_code::{stored_code_in_test, StoredRefusalCode};
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::core::call_name::CallName;
use perennial_core_model::core::config::schedule::{IntervalSchedule, SchedulePattern};
use perennial_core_model::core::task::SendOnce;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{send_task, NoticeDrain, SendMode, SendTaskError};
use perennial_core_store::broker::schedules::{
    create_data_schedule, CreateDataScheduleRequest, ScheduleError, ScheduleTarget,
};
use perennial_core_store::history::enqueue::{
    prepare_task_send, prepare_task_send_batch, PrepareSendConfig, TaskSendBatch, TaskSendItem,
};
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use std::time::Duration;

#[tokio::test]
async fn unregistered_retention_class_refused_at_send_writes_zero_rows() {
    let fx = TaskSendFixture::new().await;
    let unregistered_class_id: i16 = 9999;

    let mut item = TaskSendItem::new(
        "plain_task",
        unregistered_class_id,
        b"{\"unregistered\":true}".to_vec(),
    );
    item.once = Some(SendOnce::new("unregistered-retention-key", 600).unwrap());
    let prep = prepare_task_send(&item, &PrepareSendConfig::default()).unwrap();
    let err = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep,
        SendMode::Fresh,
    )
    .await
    .expect_err("unregistered retention class must be refused");
    assert!(matches!(
        err,
        SendTaskError::RetentionClassNotRegistered {
            retention_class_id: 9999,
            ..
        }
    ));
    assert_eq!(
        stored_code_in_test(err, CallName::Send),
        Some(StoredRefusalCode::Deploy(
            DeployCode::RetentionClassNotRegistered
        ))
    );

    let runs: i64 = sql::query_scalar("SELECT count(*) FROM perennial.perennial_task_runs")
        .fetch_one(&fx.pool)
        .await
        .unwrap();
    let queued: i64 = sql::query_scalar("SELECT count(*) FROM perennial.perennial_attempt_queue")
        .fetch_one(&fx.pool)
        .await
        .unwrap();
    let keys: i64 = sql::query_scalar("SELECT count(*) FROM perennial.perennial_idempotency_keys")
        .fetch_one(&fx.pool)
        .await
        .unwrap();
    let feed: i64 = sql::query_scalar("SELECT count(*) FROM perennial.perennial_feed_pending")
        .fetch_one(&fx.pool)
        .await
        .unwrap();
    assert_eq!((runs, queued, keys, feed), (0, 0, 0, 0));
}

#[tokio::test]
async fn stored_value_limit_refuses_oversized_send_and_schedule_creation_writing_nothing() {
    let fx = TaskSendFixture::new().await;

    // Lower cluster stored_value_limit to 1,024 bytes (schema minimum).
    sql::query("UPDATE perennial.perennial_cluster_settings SET stored_value_limit = 1024")
        .execute(&fx.pool)
        .await
        .unwrap();

    let big_payload = format!("\"{}\"", "x".repeat(2046)).into_bytes();

    // 1. Send with payload exceeding registered limit is refused at broker check.
    let send_item_big = TaskSendItem::new("plain_task", fx.period_14d_class, big_payload.clone());
    let prep_big = prepare_task_send(&send_item_big, &PrepareSendConfig::default()).unwrap();
    let send_err = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep_big,
        SendMode::Fresh,
    )
    .await
    .expect_err("oversized send must fail");
    assert!(matches!(
        send_err,
        SendTaskError::ValueOverRegisteredLimit { .. }
    ));
    assert_eq!(
        stored_code_in_test(send_err, CallName::Send),
        Some(StoredRefusalCode::Deploy(
            DeployCode::ValueOverRegisteredLimit
        ))
    );

    // 2. Data schedule creation with payload over stored_value_limit is refused.
    let pattern = SchedulePattern::Interval(IntervalSchedule {
        every: Duration::from_secs(60),
    });
    let data_err = create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "sched.too_big_data".to_owned(),
            command_id: fx.mint_id_at_db_now().await,
            operator_reason: "oversized schedule".to_owned(),
            pattern: pattern.clone(),
            timezone: "UTC".to_owned(),
            target: ScheduleTarget::Task {
                task_name: "plain_task".to_owned(),
                priority: None,
                deadline_after: None,
            },
            plain_input: big_payload.clone(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        None,
    )
    .await
    .expect_err("oversized data schedule must fail");
    assert!(matches!(
        data_err,
        ScheduleError::ValueOverRegisteredLimit { .. }
    ));

    let runs: i64 = sql::query_scalar("SELECT count(*) FROM perennial.perennial_task_runs")
        .fetch_one(&fx.pool)
        .await
        .unwrap();
    let scheds: i64 = sql::query_scalar("SELECT count(*) FROM perennial.perennial_schedule_state")
        .fetch_one(&fx.pool)
        .await
        .unwrap();
    assert_eq!((runs, scheds), (0, 0));
}

#[test]
fn sends_and_starts_turned_off_refuses_single_and_batch_before_write() {
    let disabled_cfg = PrepareSendConfig::default().with_sends_and_starts_enabled(false);
    let item = TaskSendItem::new("plain_task", 1, b"{}".to_vec());

    let single_err = prepare_task_send(&item, &disabled_cfg)
        .expect_err("disabled sends must refuse single send");
    assert_eq!(
        stored_code_in_test(single_err, CallName::Send),
        Some(StoredRefusalCode::Deploy(
            DeployCode::SendsAndStartsTurnedOff
        ))
    );

    let batch_err = prepare_task_send_batch(&TaskSendBatch::new(vec![item]), &disabled_cfg)
        .expect_err("disabled sends must refuse batch send");
    assert_eq!(
        stored_code_in_test(batch_err, CallName::Send),
        Some(StoredRefusalCode::Deploy(
            DeployCode::SendsAndStartsTurnedOff
        ))
    );
}
