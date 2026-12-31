//! Database and rule verification suite for 0.9.0 retry counting (`1..=32,767`),
//! monotonic `attempt` progression, 1-second delay floor, `RetryCondition` /
//! codes-only matching, deadline blocking, non-retryable seat-end codes,
//! and terminal failure on budget exhaustion.

use std::time::Duration;

use chrono::{Duration as ChronoDuration, Utc};
use uuid::Uuid;

use perennial_core_model::catalog::{BuiltInCode, RetryCondition, RunEndKind, SeatEndCode};
use perennial_core_model::core::lifecycle::MAX_TASK_ATTEMPTS;
use perennial_core_model::core::task::retry::{
    evaluate_retry_with_jitter, read_stored_options, retry_condition_is_transient, RetryDecision,
    RetryRejection, RECLAIM_FLOOR,
};
use perennial_core_model::core::task::DeadlineScope;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::history::enqueue::{
    prepare_task_send, PrepareSendConfig, TaskSendDeadline, TaskSendItem,
};
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

async fn seed_retry_codes(fx: &TaskSendFixture) {
    for (idx, code) in [
        "RETRY_ME",
        "DO_NOT_RETRY",
        BuiltInCode::StoredInputUnreadable.as_str(),
        "TASK_CANCELLED",
    ]
    .iter()
    .enumerate()
    {
        sql::query(
            "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
             VALUES ($1, $2) ON CONFLICT (code) DO NOTHING",
        )
        .bind(8400 + idx as i32)
        .bind(*code)
        .execute(&fx.pool)
        .await
        .unwrap();
    }
}

async fn send_task_with(
    fx: &TaskSendFixture,
    max_attempts: i16,
    deadline: Option<TaskSendDeadline>,
) -> Uuid {
    let cfg = PrepareSendConfig::default();
    let mut item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    item.max_attempts = max_attempts;
    item.deadline = deadline;
    let prepared = prepare_task_send(&item, &cfg).unwrap();
    match send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .unwrap()
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    }
}

async fn begin_attempt(fx: &TaskSendFixture, task_run_id: Uuid, expected_attempt: i16) -> i64 {
    sql::query_scalar(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 3, \
             worker_id = $2, \
             claim_generation = nextval('perennial.perennial_claim_generation'), \
             claimed_at = perennial.perennial_now(), \
             begun_at = perennial.perennial_now(), \
             lease_until = perennial.perennial_now() + interval '60 seconds', \
             claims = 1 \
         WHERE task_run_id = $1 AND state = 1 AND attempt = $3 \
         RETURNING claim_generation",
    )
    .bind(task_run_id)
    .bind(fx.ids.worker_id)
    .bind(expected_attempt)
    .fetch_one(&fx.pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn retry_attempts_span_1_to_32767_and_exhaust_terminally_at_ceiling() {
    let fx = TaskSendFixture::new().await;
    seed_retry_codes(&fx).await;

    // 1. max_attempts = 32,767 is accepted by schema and enqueue.
    let id = send_task_with(&fx, MAX_TASK_ATTEMPTS, None).await;

    // Advance attempt counter on queue row to 32,766 (second-to-last attempt).
    sql::query(
        "UPDATE perennial.perennial_attempt_queue SET attempt = 32766 WHERE task_run_id = $1",
    )
    .bind(id)
    .execute(&fx.pool)
    .await
    .unwrap();
    let gen_32766 = begin_attempt(&fx, id, 32_766).await;

    // Failing attempt 32,766 with p_retry = true MUST enqueue attempt 32,767!
    let (st1, next1): (String, Option<i16>) = sql::query_as(
        "SELECT write_status, next_attempt FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, \
             p_ended_by => 1::smallint, p_outcome => 2::smallint, \
             p_worker_id => $3, p_claim_generation => $4, p_attempt => 32766::smallint, \
             p_ended_how => 19::smallint, p_error_code => 'RETRY_ME', \
             p_retry => true, p_retry_delay => interval '1 second' \
         )",
    )
    .bind(id)
    .bind(fx.period_14d_class)
    .bind(fx.ids.worker_id)
    .bind(gen_32766)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(st1, "APPLIED");
    assert_eq!(next1, Some(MAX_TASK_ATTEMPTS));

    // Failing attempt 32,767 with p_retry = true MUST NOT overflow or re-enqueue;
    // it MUST end terminally in perennial_task_run_ends with final_attempt = 32,767!
    let gen_32767 = begin_attempt(&fx, id, MAX_TASK_ATTEMPTS).await;
    let (st2, next2): (String, Option<i16>) = sql::query_as(
        "SELECT write_status, next_attempt FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, \
             p_ended_by => 1::smallint, p_outcome => 2::smallint, \
             p_worker_id => $3, p_claim_generation => $4, p_attempt => 32767::smallint, \
             p_ended_how => 19::smallint, p_error_code => 'RETRY_ME', \
             p_retry => true, p_retry_delay => interval '1 second' \
         )",
    )
    .bind(id)
    .bind(fx.period_14d_class)
    .bind(fx.ids.worker_id)
    .bind(gen_32767)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(st2, "APPLIED");
    assert!(next2.is_none());

    let (outcome, final_attempt): (i16, Option<i16>) = sql::query_as(
        "SELECT outcome, final_attempt FROM perennial.perennial_task_run_ends \
         WHERE task_run_id = $1 AND retention_class_id = $2",
    )
    .bind(id)
    .bind(fx.period_14d_class)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(outcome, RunEndKind::Failed.to_db_code());
    assert_eq!(final_attempt, Some(MAX_TASK_ATTEMPTS));

    // Schema CHECK refuses max_attempts = 0.
    let bad_zero = sql::query(
        "UPDATE perennial.perennial_task_runs SET max_attempts = 0 \
         WHERE id = $1 AND retention_class_id = $2",
    )
    .bind(id)
    .bind(fx.period_14d_class)
    .execute(&fx.pool)
    .await;
    assert!(
        bad_zero.is_err(),
        "max_attempts = 0 must be refused by CHECK"
    );
}

#[tokio::test]
async fn monotonic_retry_progression_and_exhaustion_at_max_attempts() {
    let fx = TaskSendFixture::new().await;
    seed_retry_codes(&fx).await;

    let id = send_task_with(&fx, 3, None).await;

    // Attempt 1 -> retry to 2; Attempt 2 -> retry to 3; Attempt 3 -> terminal failure.
    for attempt in 1_i16..=3 {
        let gen = begin_attempt(&fx, id, attempt).await;
        let (st, next): (String, Option<i16>) = sql::query_as(
            "SELECT write_status, next_attempt FROM perennial.perennial_end_task_run( \
                 p_task_run_id => $1, p_retention_class_id => $2, \
                 p_ended_by => 1::smallint, p_outcome => 2::smallint, \
                 p_worker_id => $3, p_claim_generation => $4, p_attempt => $5, \
                 p_ended_how => 19::smallint, p_error_code => 'RETRY_ME', \
                 p_retry => true, p_retry_delay => interval '1 second' \
             )",
        )
        .bind(id)
        .bind(fx.period_14d_class)
        .bind(fx.ids.worker_id)
        .bind(gen)
        .bind(attempt)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(st, "APPLIED");
        if attempt < 3 {
            assert_eq!(next, Some(attempt + 1));
        } else {
            assert_eq!(next, None);
        }
    }

    let superseded: Vec<i16> = sql::query_scalar(
        "SELECT attempt FROM perennial.perennial_task_run_superseded_attempts \
         WHERE task_run_id = $1 AND retention_class_id = $2 \
         ORDER BY attempt ASC",
    )
    .bind(id)
    .bind(fx.period_14d_class)
    .fetch_all(&fx.pool)
    .await
    .unwrap();
    assert_eq!(superseded, vec![1, 2]);

    let final_attempt: Option<i16> = sql::query_scalar(
        "SELECT final_attempt FROM perennial.perennial_task_run_ends \
         WHERE task_run_id = $1 AND retention_class_id = $2",
    )
    .bind(id)
    .bind(fx.period_14d_class)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(final_attempt, Some(3));
}

#[tokio::test]
async fn deadline_guard_and_non_retryable_seat_end_codes_force_terminal_end() {
    let fx = TaskSendFixture::new().await;
    seed_retry_codes(&fx).await;

    // 1. Deadline guard: retry due after deadline ends terminally instead of re-queuing.
    let soon = Utc::now() + ChronoDuration::seconds(5);
    let id_dl = send_task_with(
        &fx,
        5,
        Some(TaskSendDeadline::At {
            instant: soon,
            scope: DeadlineScope::BeforeEveryAttempt,
        }),
    )
    .await;
    let gen_dl = begin_attempt(&fx, id_dl, 1).await;
    let (st_dl, next_dl): (String, Option<i16>) = sql::query_as(
        "SELECT write_status, next_attempt FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, \
             p_ended_by => 1::smallint, p_outcome => 2::smallint, \
             p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
             p_ended_how => 19::smallint, p_error_code => 'RETRY_ME', \
             p_retry => true, p_retry_delay => interval '60 seconds' \
         )",
    )
    .bind(id_dl)
    .bind(fx.period_14d_class)
    .bind(fx.ids.worker_id)
    .bind(gen_dl)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(st_dl, "APPLIED");
    assert!(next_dl.is_none());

    // 2. Non-retryable seat end code 23 (StoredInputUnreadable) forces terminal failure
    //    even with p_retry = true and attempt < max_attempts.
    let id_erased = send_task_with(&fx, 5, None).await;
    let gen_erased = begin_attempt(&fx, id_erased, 1).await;
    let (st_erased, next_erased): (String, Option<i16>) = sql::query_as(
        "SELECT write_status, next_attempt FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, \
             p_ended_by => 1::smallint, p_outcome => 2::smallint, \
             p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
             p_ended_how => 23::smallint, p_error_code => 'STORED_INPUT_UNREADABLE', \
             p_retry => true, p_retry_delay => interval '1 second' \
         )",
    )
    .bind(id_erased)
    .bind(fx.period_14d_class)
    .bind(fx.ids.worker_id)
    .bind(gen_erased)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(st_erased, "APPLIED");
    assert!(next_erased.is_none());
}

#[test]
fn retry_delay_floor_codes_only_and_retry_condition_rules() {
    let stored = read_stored_options(Some(
        r#"{"retry_policy":{"max_retries":2,"intervals_micros":[1000000,5000000],"backoff_strategy":"fixed","jitter_percent":0,"retry_for":["RETRY_ME"]}}"#,
    ));
    let retry = stored.retry();
    let now = Utc::now();

    // 1-second delay floor always enforced even if retry_after is shorter.
    assert_eq!(
        evaluate_retry_with_jitter(
            retry,
            1,
            3,
            SeatEndCode::BodyEnded,
            "RETRY_ME",
            Some(Duration::from_millis(10)),
            now,
            None,
            0.0,
        ),
        RetryDecision::Retry {
            next_attempt: 2,
            delay: RECLAIM_FLOOR,
        }
    );

    // Listed code admitted; unlisted code rejected.
    assert_eq!(
        evaluate_retry_with_jitter(
            retry,
            1,
            3,
            SeatEndCode::BodyEnded,
            "RETRY_ME",
            None,
            now,
            None,
            0.0,
        ),
        RetryDecision::Retry {
            next_attempt: 2,
            delay: Duration::from_secs(1),
        }
    );
    assert_eq!(
        evaluate_retry_with_jitter(
            retry,
            1,
            3,
            SeatEndCode::BodyEnded,
            "DO_NOT_RETRY",
            None,
            now,
            None,
            0.0,
        ),
        RetryDecision::Terminal(RetryRejection::CodeNotListed)
    );

    // RetryCondition classification for transient vs non-transient call refusals.
    assert!(retry_condition_is_transient(RetryCondition::Later));
    assert!(retry_condition_is_transient(RetryCondition::SameCallAgain));
    assert!(retry_condition_is_transient(
        RetryCondition::AfterCallerTransactionRestart
    ));
    assert!(!retry_condition_is_transient(RetryCondition::Never));
    assert!(!retry_condition_is_transient(
        RetryCondition::AfterCallChange
    ));
    assert!(!retry_condition_is_transient(
        RetryCondition::AfterDeploymentChange
    ));
}
