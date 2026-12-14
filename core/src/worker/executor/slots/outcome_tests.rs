//! PostgreSQL 18.2 integration tests for [`OutcomeWriter`] settling attempt
//! ends through the unified 64-item [`FinalizeBatcher`] (`horsies_end_task_run`)
//! and `horsies_release_attempt`.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::Utc;
use uuid::Uuid;

use super::dispatch::{
    AttemptEnd, CancelledEnd, ClaimedTask, ExecutionMode, NotRunCause, RetryFacts, RetryPlacement,
    Settlement, TaskOrigin, TerminalState, TimeoutCancel, TimeoutSeen, WrittenEnd,
};
use super::outcome::OutcomeWriter;
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
use crate::catalog::{BuiltInCode, RunEndKind};
use crate::core::config::payload::PayloadPolicy;
use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::events::{AttemptStart, RunTrace};
use crate::telemetry::trace_carrier::StoredTraceId;
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;
use crate::worker::executor::protocol::ResultEnvelopeText;
use crate::worker::retry::read_stored_options;

pub(super) async fn seed_codes(fx: &TaskSendFixture) {
    let mut codes: Vec<&str> = BuiltInCode::ALL.iter().map(|c| c.as_str()).collect();
    codes.push("TASK_CANCELLED");
    codes.push("CUSTOM_ERR");
    for (i, code) in codes.iter().enumerate() {
        sql::query(
            "INSERT INTO horsies.horsies_error_codes (error_code_id, code) \
             VALUES ($1, $2) ON CONFLICT (code) DO NOTHING",
        )
        .bind(5200 + i as i32)
        .bind(*code)
        .execute(&fx.pool)
        .await
        .unwrap();
    }
}

pub(super) async fn make_claimed_task(
    fx: &TaskSendFixture,
    state: i16,
    max_attempts: i16,
    options_json: Option<&str>,
) -> ClaimedTask {
    let cfg = PrepareSendConfig::default();
    let mut item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    item.max_attempts = max_attempts;
    let prepared = prepare_task_send(&item, &cfg).unwrap();
    let task_id = match send_task(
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
    };

    let gen: i64 = if state == 2 {
        sql::query_scalar(
            "UPDATE horsies.horsies_attempt_queue \
             SET state = 2, worker_id = $2, \
                 claim_generation = nextval('horsies.horsies_claim_generation'), \
                 claimed_at = horsies.horsies_now(), \
                 lease_until = horsies.horsies_now() + interval '60 seconds', claims = 1 \
             WHERE task_run_id = $1 RETURNING claim_generation",
        )
        .bind(task_id)
        .bind(fx.ids.worker_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap()
    } else {
        sql::query_scalar(
            "UPDATE horsies.horsies_attempt_queue \
             SET state = 3, worker_id = $2, \
                 claim_generation = nextval('horsies.horsies_claim_generation'), \
                 claimed_at = horsies.horsies_now(), begun_at = horsies.horsies_now(), \
                 lease_until = horsies.horsies_now() + interval '60 seconds', claims = 1 \
             WHERE task_run_id = $1 RETURNING claim_generation",
        )
        .bind(task_id)
        .bind(fx.ids.worker_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap()
    };

    let now = Utc::now();
    ClaimedTask {
        task_id,
        tree_root: task_id,
        operation_chain_root: task_id,
        lineage: crate::core::task::AttemptLineage::of_plain_send(),
        task_name: "plain_task".to_owned(),
        queue_name: "default".to_owned(),
        claimed_at: now,
        claim_generation: gen,
        begun_at: now,
        retention_class_id: fx.period_14d_class,
        origin: 1,
        execution: ExecutionMode::SharedAsync,
        task_origin: TaskOrigin::Plain,
        retry: RetryFacts {
            retry_count: 0,
            max_retries: i32::from(max_attempts - 1),
        },
        options: read_stored_options(options_json),
        trace: RunTrace::NoCarrier,
        trace_id: StoredTraceId::NoTraceId,
    }
}

#[tokio::test]
async fn outcome_writer_settles_completed_retry_isolated_release_and_state5_override() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;

    let queue_id = fx.ids.queues["default"];
    let isolated_route_id: i32 = sql::query_scalar(
        "SELECT route_id FROM horsies.horsies_claim_routes \
         WHERE queue_id = $1 AND execution_mode = 1",
    )
    .bind(queue_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();

    let mut routes = HashMap::new();
    routes.insert("default".to_owned(), isolated_route_id);
    let writer_pool = Arc::new(crate::broker::pools::session_core_pool_for_test_url(
        fx.pool.url(),
        6,
    ));
    let writer = OutcomeWriter::new(
        writer_pool,
        StatementLog::Off,
        fx.ids.worker_id,
        PayloadPolicy::default(),
        crate::broker::pools::open_pools_for_test_url(fx.pool.url()),
        crate::worker::held_ends::test_held_ends(),
    )
    .with_codec_and_routes(None, routes);

    // 1. NotDispatched releases state = 2 back to state = 1.
    let t_rel = make_claimed_task(&fx, 2, 1, None).await;
    let s_rel = writer
        .settle(&t_rel, AttemptEnd::NotDispatched(NotRunCause::PoolStopping))
        .await;
    assert_eq!(s_rel, Settlement::Written(WrittenEnd::ClaimReleased));
    let rel_state: i16 =
        sql::query_scalar("SELECT state FROM horsies.horsies_attempt_queue WHERE task_run_id = $1")
            .bind(t_rel.task_id)
            .fetch_one(&fx.pool)
            .await
            .unwrap();
    assert_eq!(rel_state, 1);

    // 2. Ok envelope settles as Completed via unified batcher.
    let t_ok = make_claimed_task(&fx, 3, 1, None).await;
    let s_ok = writer
        .settle(
            &t_ok,
            AttemptEnd::Result {
                envelope: ResultEnvelopeText::new(
                    r#"{"__h_task_result__":true,"ok":{"n":7},"err":null}"#.to_owned(),
                ),
                start: AttemptStart::Reported {
                    started_at: t_ok.begun_at,
                },
            },
        )
        .await;
    assert_eq!(
        s_ok,
        Settlement::Written(WrittenEnd::Terminal(TerminalState::Completed))
    );

    // 3. A timeout whose run its child reported stuck retries onto the
    //    ISOLATED route when its policy names TASK_TIMEOUT.
    let retry_opts = r#"{"retry_policy":{"max_retries":2,"intervals_seconds":[1,2],"backoff_strategy":"fixed","jitter":false,"retry_for":["TASK_TIMEOUT"]}}"#;
    let t_loop = make_claimed_task(&fx, 3, 3, Some(retry_opts)).await;
    let s_loop = writer
        .settle(
            &t_loop,
            AttemptEnd::TimedOut {
                timeout: crate::worker::executor::protocol::TaskTimeoutMs::new(1_000)
                    .expect("a timeout of one second"),
                retry: RetryPlacement::Isolated,
                cancel: TimeoutCancel::NoSignal,
                seen: TimeoutSeen::AtKill,
            },
        )
        .await;
    assert!(matches!(
        s_loop,
        Settlement::Written(WrittenEnd::RetryScheduled { retry_count: 1, .. })
    ));
    let (next_state, next_attempt, next_route): (i16, i16, i32) = sql::query_as(
        "SELECT state, attempt, route_id FROM horsies.horsies_attempt_queue WHERE task_run_id = $1",
    )
    .bind(t_loop.task_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(
        (next_state, next_attempt, next_route),
        (1, 2, isolated_route_id)
    );

    // 4. State-5 stop request overrides worker completion to Cancelled in DB.
    let t_cancel = make_claimed_task(&fx, 3, 1, None).await;
    sql::query(
        "UPDATE horsies.horsies_attempt_queue \
         SET state = 5, stop_cause = 3, \
             stop_requested_at = greatest(horsies.horsies_clock_timestamp(), begun_at) \
         WHERE task_run_id = $1",
    )
    .bind(t_cancel.task_id)
    .execute(&fx.pool)
    .await
    .unwrap();

    let _ = writer
        .settle(
            &t_cancel,
            AttemptEnd::Result {
                envelope: ResultEnvelopeText::new(
                    r#"{"__h_task_result__":true,"ok":99,"err":null}"#.to_owned(),
                ),
                start: AttemptStart::Reported {
                    started_at: t_cancel.begun_at,
                },
            },
        )
        .await;
    let outcome_code: i16 = sql::query_scalar(
        "SELECT outcome FROM horsies.horsies_task_run_ends \
         WHERE task_run_id = $1 AND retention_class_id = $2",
    )
    .bind(t_cancel.task_id)
    .bind(fx.period_14d_class)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(outcome_code, RunEndKind::Cancelled.to_db_code());

    // 5. Stale claim generation reports NotHeld.
    let mut t_stale = make_claimed_task(&fx, 3, 1, None).await;
    t_stale.claim_generation += 999;
    let s_stale = writer
        .settle(
            &t_stale,
            AttemptEnd::Result {
                envelope: ResultEnvelopeText::new(
                    r#"{"__h_task_result__":true,"ok":1,"err":null}"#.to_owned(),
                ),
                start: AttemptStart::Reported {
                    started_at: t_stale.begun_at,
                },
            },
        )
        .await;
    assert_eq!(s_stale, Settlement::NotHeld);

    let _ = writer
        .batcher()
        .close(std::time::Duration::from_secs(5))
        .await;
    let _ = Uuid::nil();
}

/// A run whose stop request reached it while it ran ends cancelled once its
/// body stopped: the writer writes the end of the stopped attempt (seat end
/// `StoppedAtStopRequest`), whether the child reported the end or was killed
/// or lost after the cancel, and the run ends cancelled with the stopper's
/// cause. A writer that wrote nothing left the run stop requested for ever.
#[tokio::test]
async fn a_body_that_stopped_at_a_stop_request_ends_its_run_cancelled() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let writer = OutcomeWriter::new(
        Arc::new(crate::broker::pools::session_core_pool_for_test_url(
            fx.pool.url(),
            2,
        )),
        StatementLog::Off,
        fx.ids.worker_id,
        PayloadPolicy::default(),
        crate::broker::pools::open_pools_for_test_url(fx.pool.url()),
        crate::worker::held_ends::test_held_ends(),
    );
    for (stop_cause, end) in [
        (3_i16, AttemptEnd::Cancelled(CancelledEnd::ChildKilled)),
        (7_i16, AttemptEnd::Cancelled(CancelledEnd::ChildLost)),
    ] {
        let task = make_claimed_task(&fx, 3, 3, None).await;
        sql::query(
            "UPDATE horsies.horsies_attempt_queue \
             SET state = 5, stop_cause = $2, \
                 stop_requested_at = greatest(horsies.horsies_clock_timestamp(), begun_at) \
             WHERE task_run_id = $1",
        )
        .bind(task.task_id)
        .bind(stop_cause)
        .execute(&fx.pool)
        .await
        .unwrap();

        let label = format!("{end:?}");
        assert_eq!(
            writer.settle(&task, end).await,
            Settlement::RecordedByCancel,
            "{label}"
        );
        let (outcome, ended_by, ended_how, code): (i16, i16, Option<i16>, String) = sql::query_as(
            "SELECT e.outcome, e.ended_by, e.ended_how, c.code \
                 FROM horsies.horsies_task_run_ends e \
                 JOIN horsies.horsies_error_codes c ON c.error_code_id = e.error_code_id \
                 WHERE e.task_run_id = $1 AND e.retention_class_id = $2",
        )
        .bind(task.task_id)
        .bind(fx.period_14d_class)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(outcome, RunEndKind::Cancelled.to_db_code(), "{label}");
        assert_eq!(ended_by, stop_cause, "{label}");
        assert_eq!(ended_how, Some(20), "{label}");
        let expected_code = match stop_cause {
            7 => "CANCELLED_BY_RUN",
            _ => "TASK_CANCELLED",
        };
        assert_eq!(code, expected_code, "{label}");
        let left: i64 = sql::query_scalar(
            "SELECT count(*) FROM horsies.horsies_attempt_queue WHERE task_run_id = $1",
        )
        .bind(task.task_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(left, 0, "{label}: the stopped entry is gone");
    }
    let _closed = writer
        .batcher()
        .close(std::time::Duration::from_secs(5))
        .await;
}
