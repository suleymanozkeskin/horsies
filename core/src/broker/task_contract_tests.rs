//! Integration and unit contract tests for the 0.9.0 task path:
//! idempotency key invariants, retention class immutability and validation,
//! claim route mode isolation, retry scheduling order, unstarted release
//! fencing, begun deadline survival, terminal cancellation finality,
//! caller waits for cancellation/published values/live output chunks,
//! schedule target/limit/pool-exhaustion contracts, session listen probing,
//! and two-session lock races for schedule pause and keyed run-end windows.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use tokio::sync::oneshot;
use uuid::Uuid;

use crate::broker::claims::{
    begin_attempt_batch, claim_attempts, release_attempt, BeginAttemptItem, BeginAttemptOutcome,
    ClaimAttemptsRequest, ClaimRouteInput, ReleaseAttemptOutcome, SkippedTaskNameIds,
};
use crate::broker::core_rows::{checkout_batch, StatementLog};
use crate::broker::enqueue_task::{
    send_task, send_task_batch, NoticeDrain, ReplayedRunEnd, SendItemOutcome, SendMode,
    SendTaskError,
};
use crate::broker::error::BrokerError;
use crate::broker::expiry_and_orphans::{
    run_arrival_pass, run_deadline_pass, run_lease_expiry_pass,
};
use crate::broker::history_reads::{
    read_task_run_detail, read_task_run_end, read_task_run_for_key, KeyedTaskRunRead,
};
use crate::broker::output_chunks::{
    append_output_chunk, append_output_end_marker, AppendOutputChunkRequest,
    AppendOutputEndRequest, OutputChunkData, ReadOutputChunksRequest,
};
use crate::broker::partition_maintenance::{close_eligible_ranges, drop_expired_ranges};
use crate::broker::pools::session_core_pool_for_test_url;
use crate::broker::process_listener::{
    probe_session_listen_capability, ListenProbeFailure, ProcessListener,
};
use crate::broker::published_values::{
    publish_task_value, PublishTaskValueOutcome, PublishTaskValueRequest, PublishedValueData,
};
use crate::broker::registries::ExecutionMode;
use crate::broker::schedules::{
    create_data_schedule, fire_schedule_slot, get_schedule, pause_schedule, sync_code_schedules,
    CodeScheduleInput, CreateDataScheduleRequest, FireScheduleSlotOutcome, PauseScheduleRequest,
    ScheduleError, ScheduleFiringState, ScheduleTarget,
};
use crate::broker::task_run_cancel::{cancel_task_run, CancelTaskRunCause, CancelTaskRunOutcome};
use crate::broker::task_waits::{
    wait_task_run_end, wait_task_run_output, wait_task_run_published, TaskOutputWaitOutcome,
    TaskPublishedWaitOutcome, TaskWaitOptions, TaskWaitOutcome,
};
use crate::broker::terminalization::{
    end_task_run, EndBatchOptions, EndTaskRunItem, EndTaskRunItemOutcome, EndTaskRunRetry,
};
use crate::catalog::{DeployCode, InvalidCallCode, RunEndKind, SeatEndCode, TaskRunStateCode};
use crate::core::config::schedule::{IntervalSchedule, SchedulePattern};
use crate::core::history::commands::{CloseOptions, DropOptions};
use crate::core::history::enqueue::{
    prepare_task_send, prepare_task_send_batch, DeclaredRunLimitBinding, PrepareSendConfig,
    TaskSendBatch, TaskSendDeadline, TaskSendDue, TaskSendItem,
};
use crate::core::history::reads::{TaskEndRead, TaskReadOutcome};
use crate::core::lifecycle::AttemptFence;
use crate::core::task::{DeadlineScope, SendOnce};
use crate::core::value_codec::CodecRoot;
use crate::db::{
    parse_connection_url, CheckoutClass, CheckoutFailure, ConnectPlan, ConnectPurpose,
    ConnectionAge, ConnectionEnvironment, CorePool, IdlePing, IsolationLevel, NotSentCause,
    PoolPlan, PoolRole, PoolSizing, Reserve, StatementFailure, StatementProtocol, TypedStatement,
    WorkDeadline, DEFAULT_SOCKET_SETTINGS,
};
use crate::operations::CallName;
use crate::refusal::convert::stored_code::{stored_code_in_test, StoredRefusalCode};
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;
use crate::test_support::TestDatabase;
use crate::worker::recovery::owner_gone::{reap_unreaped_workers, ReapWorkersOptions};
use crate::worker::recovery::TaskEndDeadWorkerReleaser;
use crate::worker::scheduler::service::{run_scheduler_tick, SchedulerConfig};

async fn route_id_for(fx: &TaskSendFixture, queue_name: &str, mode: ExecutionMode) -> i32 {
    let queue_id = fx.ids.queues[queue_name];
    let mode_code = mode.to_db_code();
    sql::query_scalar(
        "SELECT route_id FROM horsies.horsies_claim_routes \
         WHERE kind = 1 AND queue_id = $1 AND execution_mode = $2",
    )
    .bind(queue_id)
    .bind(mode_code)
    .fetch_one(&fx.pool)
    .await
    .expect("resolve claim route id")
}

async fn send_item(fx: &TaskSendFixture, item: &TaskSendItem) -> SendItemOutcome {
    let prep = prepare_task_send(item, &PrepareSendConfig::default()).expect("prepare send");
    send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep,
        SendMode::Fresh,
    )
    .await
    .expect("send task")
    .item
}

async fn drain_all_owed_notices(fx: &TaskSendFixture) {
    let (_sent, _gaps): (i32, i32) = sql::query_as(
        "SELECT notices_sent, gap_rows_taken FROM horsies.horsies_send_owed_notices(1000)",
    )
    .fetch_one(&fx.pool)
    .await
    .expect("drain owed notices");
}

fn single_conn_pool(url: &str, checkout_wait: Duration) -> CorePool {
    let env = ConnectionEnvironment::isolated();
    let settings = parse_connection_url(url, &env)
        .expect("parse test url")
        .with_connect_timeout(Duration::from_secs(5));
    let connect = ConnectPlan::load(
        &settings,
        &env,
        &DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    )
    .expect("connect plan");
    let plan = PoolPlan {
        role: PoolRole::Main,
        sizing: PoolSizing::new(1, Reserve::NoReserve).expect("single connection sizing"),
        checkout_wait,
        idle_ping: IdlePing::Off,
        max_age: ConnectionAge::Unlimited,
        protocol: StatementProtocol::PreparedPerConnection,
    };
    CorePool::on_checkout_runtime(plan, Arc::new(connect))
}

#[tokio::test]
async fn unkeyed_send_and_batch_write_zero_idempotency_key_rows() {
    let fx = TaskSendFixture::new().await;

    let single = TaskSendItem::new("plain_task", fx.period_14d_class, b"{\"n\":1}".to_vec());
    let single_out = send_item(&fx, &single).await;
    assert!(matches!(single_out, SendItemOutcome::Sent { .. }));

    let batch_items = vec![
        TaskSendItem::new("plain_task", fx.period_14d_class, b"{\"n\":2}".to_vec()),
        TaskSendItem::new("plain_task", fx.period_14d_class, b"{\"n\":3}".to_vec()),
        TaskSendItem::new("plain_task", fx.forever_class, b"{\"n\":4}".to_vec()),
    ];
    let batch = prepare_task_send_batch(
        &TaskSendBatch::new(batch_items),
        &PrepareSendConfig::default(),
    )
    .expect("prepare unkeyed batch");
    let batch_ans = send_task_batch(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &batch,
        SendMode::Fresh,
    )
    .await
    .expect("send unkeyed batch");
    assert_eq!(batch_ans.items.len(), 3);

    let key_rows: i64 = sql::query_scalar("SELECT count(*) FROM horsies.horsies_idempotency_keys")
        .fetch_one(&fx.pool)
        .await
        .expect("count idempotency keys");
    assert_eq!(key_rows, 0, "unkeyed sends must write zero key rows");
}

#[tokio::test]
async fn refused_and_replayed_keyed_sends_leave_no_extra_key_rows() {
    let fx = TaskSendFixture::new().await;
    let cfg = PrepareSendConfig::default();

    // Fill the 1-place REFUSE run limit with an unkeyed run.
    let mut holder = TaskSendItem::new("refuse_whole_task", fx.period_14d_class, b"{}".to_vec());
    holder.declared_run_limit = Some(DeclaredRunLimitBinding::whole("refuse_whole"));
    assert!(matches!(
        send_item(&fx, &holder).await,
        SendItemOutcome::Sent { .. }
    ));

    // 1. Keyed send refused by full REFUSE run limit leaves zero key rows.
    let mut refused_limit =
        TaskSendItem::new("refuse_whole_task", fx.period_14d_class, b"{}".to_vec());
    refused_limit.declared_run_limit = Some(DeclaredRunLimitBinding::whole("refuse_whole"));
    refused_limit.once = Some(SendOnce::new("refused-by-limit-key", 600).unwrap());
    let prep_lim = prepare_task_send(&refused_limit, &cfg).unwrap();
    let lim_err = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep_lim,
        SendMode::Fresh,
    )
    .await
    .unwrap_err();
    assert!(matches!(lim_err, SendTaskError::RunLimitFull { .. }));

    // 2. Keyed send refused by unregistered task leaves zero key rows.
    let mut refused_task = TaskSendItem::new("missing_task", fx.period_14d_class, b"{}".to_vec());
    refused_task.once = Some(SendOnce::new("refused-by-task-key", 600).unwrap());
    let prep_task = prepare_task_send(&refused_task, &cfg).unwrap();
    let task_err = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep_task,
        SendMode::Fresh,
    )
    .await
    .unwrap_err();
    assert!(matches!(task_err, SendTaskError::TaskNotRegistered { .. }));

    let key_count_after_refusals: i64 =
        sql::query_scalar("SELECT count(*) FROM horsies.horsies_idempotency_keys")
            .fetch_one(&fx.pool)
            .await
            .unwrap();
    assert_eq!(key_count_after_refusals, 0);

    // 3. Successful keyed send writes 1 key row; replaying it leaves exactly 1 key row.
    let mut keyed = TaskSendItem::new("plain_task", fx.period_14d_class, b"{\"k\":1}".to_vec());
    keyed.once = Some(SendOnce::new("replayed-single-key", 600).unwrap());
    let prep1 = prepare_task_send(&keyed, &cfg).unwrap();
    let first_id = match send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep1,
        SendMode::Fresh,
    )
    .await
    .expect("first keyed send commits")
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    let prep2 = prepare_task_send(&keyed, &cfg).unwrap();
    let replay_out = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep2,
        SendMode::Fresh,
    )
    .await
    .expect("replayed keyed send succeeds")
    .item;
    assert_eq!(
        replay_out,
        SendItemOutcome::Replayed {
            task_run_id: first_id,
            end_kind: ReplayedRunEnd::NotEnded,
            kept_until: None,
        }
    );

    let key_count_after_replay: i64 =
        sql::query_scalar("SELECT count(*) FROM horsies.horsies_idempotency_keys")
            .fetch_one(&fx.pool)
            .await
            .unwrap();
    assert_eq!(key_count_after_replay, 1);
}

#[test]
fn boundary_timestamp_parsing_refuses_naive_datetimes_with_time_zone_missing() {
    assert_eq!(
        InvalidCallCode::TimeZoneMissing.as_str(),
        "TIME_ZONE_MISSING"
    );
    assert_eq!(
        InvalidCallCode::from_str_code("TIME_ZONE_MISSING"),
        Some(InvalidCallCode::TimeZoneMissing)
    );

    let naive_samples = [
        "2026-12-08T12:00:00",
        "2026-12-08T12:00:00.123456",
        "2026-12-08 12:00:00",
    ];
    for sample in naive_samples {
        assert!(
            DateTime::parse_from_rfc3339(sample).is_err(),
            "naive timestamp {sample:?} must be refused at the RFC 3339 boundary"
        );
    }

    let aware_samples = [
        "2026-12-08T12:00:00Z",
        "2026-12-08T12:00:00+02:00",
        "2026-12-08T12:00:00.500000-05:00",
    ];
    for sample in aware_samples {
        let parsed = DateTime::parse_from_rfc3339(sample)
            .expect("timezone-aware RFC 3339 timestamp must parse")
            .with_timezone(&Utc);
        let due = TaskSendDue::At(parsed);
        let deadline = TaskSendDeadline::At {
            instant: parsed + ChronoDuration::seconds(60),
            scope: DeadlineScope::BeforeFirstAttempt,
        };
        let mut item = TaskSendItem::new("plain_task", 1, b"{}".to_vec());
        item.due = due;
        item.deadline = Some(deadline);
        let prepared = prepare_task_send(&item, &PrepareSendConfig::default())
            .expect("timezone-aware due and deadline pass preparation");
        assert_eq!(prepared.due, TaskSendDue::At(parsed));
    }
}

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

    let runs: i64 = sql::query_scalar("SELECT count(*) FROM horsies.horsies_task_runs")
        .fetch_one(&fx.pool)
        .await
        .unwrap();
    let queued: i64 = sql::query_scalar("SELECT count(*) FROM horsies.horsies_attempt_queue")
        .fetch_one(&fx.pool)
        .await
        .unwrap();
    let keys: i64 = sql::query_scalar("SELECT count(*) FROM horsies.horsies_idempotency_keys")
        .fetch_one(&fx.pool)
        .await
        .unwrap();
    let feed: i64 = sql::query_scalar("SELECT count(*) FROM horsies.horsies_feed_pending")
        .fetch_one(&fx.pool)
        .await
        .unwrap();
    assert_eq!((runs, queued, keys, feed), (0, 0, 0, 0));
}

#[tokio::test]
async fn begun_attempt_survives_deadline_pass_and_completes_after_deadline() {
    let fx = TaskSendFixture::new().await;
    let now = fx.db_now().await;
    let dl = now + ChronoDuration::seconds(30);

    let mut item_first =
        TaskSendItem::new("plain_task", fx.period_14d_class, b"{\"a\":1}".to_vec());
    item_first.deadline = Some(TaskSendDeadline::At {
        instant: dl,
        scope: DeadlineScope::BeforeFirstAttempt,
    });
    let mut item_every =
        TaskSendItem::new("plain_task", fx.period_14d_class, b"{\"a\":2}".to_vec());
    item_every.max_attempts = 2;
    item_every.deadline = Some(TaskSendDeadline::At {
        instant: dl,
        scope: DeadlineScope::BeforeEveryAttempt,
    });

    let id_first = match send_item(&fx, &item_first).await {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    let id_every = match send_item(&fx, &item_every).await {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    let route_id = route_id_for(&fx, "default", ExecutionMode::Isolated).await;
    let claimed = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            worker_id: fx.ids.worker_id,
            routes: vec![ClaimRouteInput {
                route_id,
                queue_id: fx.ids.queues["default"],
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: crate::broker::claims::ClaimLimit::from_constant(4),
            lease: Duration::from_secs(120),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim both tasks");
    assert_eq!(claimed.claimed.len(), 2);

    let begin_items: Vec<BeginAttemptItem> = claimed
        .claimed
        .iter()
        .map(|c| {
            let scope = if c.task_run_id == id_first {
                Some(DeadlineScope::BeforeFirstAttempt.to_db_code())
            } else {
                Some(DeadlineScope::BeforeEveryAttempt.to_db_code())
            };
            BeginAttemptItem::from_claimed(c, scope)
        })
        .collect();
    let begun = begin_attempt_batch(
        &fx.core,
        StatementLog::Off,
        fx.ids.worker_id,
        &begin_items,
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("begin both attempts");
    assert!(begun
        .outcomes
        .values()
        .all(|o| matches!(o, BeginAttemptOutcome::Begun { .. })));

    // Advance DB clock strictly past both deadlines and run the deadline pass.
    fx.advance_clock(Duration::from_secs(60)).await;
    let report = run_deadline_pass(
        &fx.core,
        StatementLog::Off,
        crate::broker::expiry_and_orphans::PassBatchSize::from_constant(64),
    )
    .await
    .expect("run deadline pass");
    assert_eq!(report.total_expired(), 0, "begun attempts must not expire");

    // Both attempts remain state = 3 and can finish as Completed after deadline.
    for entry in &claimed.claimed {
        let state: i16 = sql::query_scalar(
            "SELECT state FROM horsies.horsies_attempt_queue WHERE task_run_id = $1",
        )
        .bind(entry.task_run_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(state, 3);

        let fence = AttemptFence::new(
            entry.task_run_id,
            entry.claim_generation,
            fx.ids.worker_id,
            entry.attempt,
        )
        .unwrap();
        let end_out = end_task_run(
            &fx.core,
            StatementLog::Off,
            None,
            &EndTaskRunItem::worker_completed(
                fence,
                fx.period_14d_class,
                Some(b"\x00\"ok\"".to_vec()),
            ),
            EndBatchOptions::default(),
            None,
        )
        .await
        .expect("complete begun attempt past deadline");
        assert!(matches!(end_out, EndTaskRunItemOutcome::Applied { .. }));

        let read_end = read_task_run_end(
            &fx.core,
            StatementLog::Off,
            entry.task_run_id,
            Some(fx.period_14d_class),
            None,
            None,
        )
        .await
        .expect("read completed end");
        match read_end {
            TaskReadOutcome::Found(TaskEndRead::Ended(rec)) => {
                assert_eq!(rec.outcome, RunEndKind::Completed);
            }
            other => panic!("expected Completed end, got {other:?}"),
        }
    }
    let _ = (id_first, id_every);
}

#[tokio::test]
async fn committed_cancelled_end_is_final_against_claim_begin_end_retry_and_reaper() {
    let fx = TaskSendFixture::new().await;

    // Seed a claimed-not-begun task and cancel it immediately -> committed Cancelled end.
    let mut item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    item.max_attempts = 3;
    let task_run_id = match send_item(&fx, &item).await {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    let route_id = route_id_for(&fx, "default", ExecutionMode::Isolated).await;
    let claimed = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            worker_id: fx.ids.worker_id,
            routes: vec![ClaimRouteInput {
                route_id,
                queue_id: fx.ids.queues["default"],
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: crate::broker::claims::ClaimLimit::from_constant(2),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim task");
    assert_eq!(claimed.claimed.len(), 1);
    let c = &claimed.claimed[0];

    let cancelled = cancel_task_run(
        &fx.core,
        StatementLog::Off,
        &crate::broker::task_run_cancel::test_cancels::cancel_of(
            task_run_id,
            Some(fx.period_14d_class),
            CancelTaskRunCause::Operator,
            crate::broker::task_run_cancel::CancelScope::StopIfRunning,
        ),
        None,
    )
    .await
    .expect("cancel claimed task");
    let committed_ended_at = match cancelled {
        CancelTaskRunOutcome::Cancelled { ended_at, .. } => ended_at,
        other => panic!("expected Cancelled, got {other:?}"),
    };

    // 1. Claim pass finds nothing.
    let claim_again = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            worker_id: fx.ids.worker_id,
            routes: vec![ClaimRouteInput {
                route_id,
                queue_id: fx.ids.queues["default"],
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: crate::broker::claims::ClaimLimit::from_constant(4),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim after cancel");
    assert!(claim_again.claimed.is_empty());

    // 2. Begin with old claim generation is refused (AlreadyEnded).
    let begin_out = begin_attempt_batch(
        &fx.core,
        StatementLog::Off,
        fx.ids.worker_id,
        &[BeginAttemptItem::from_claimed(c, None)],
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("begin after cancel");
    assert_eq!(begin_out.outcomes.len(), 1);
    assert!(matches!(
        begin_out.outcomes.get(&task_run_id),
        Some(BeginAttemptOutcome::AlreadyEnded { outcome, .. })
            if *outcome == RunEndKind::Cancelled.to_db_code()
    ));

    // 3. Stale end (completion AND retry) is refused as LostClaim.
    let fence = AttemptFence::new(task_run_id, c.claim_generation, fx.ids.worker_id, 1).unwrap();
    let stale_ok = end_task_run(
        &fx.core,
        StatementLog::Off,
        None,
        &EndTaskRunItem::worker_completed(
            fence,
            fx.period_14d_class,
            Some(b"\x00\"late\"".to_vec()),
        ),
        EndBatchOptions::default(),
        None,
    )
    .await
    .expect("stale complete on cancelled run");
    assert!(matches!(
        stale_ok,
        EndTaskRunItemOutcome::LostClaim { ended_at: Some(_) }
    ));

    let stale_retry = end_task_run(
        &fx.core,
        StatementLog::Off,
        None,
        &EndTaskRunItem::worker_failed(
            fence,
            fx.period_14d_class,
            SeatEndCode::BodyEnded,
            None,
            "DECLARED_FAILURE".to_owned(),
            Some("late failure".to_owned()),
            None,
            Some(EndTaskRunRetry {
                delay: Duration::from_secs(1),
                retry_route_id: None,
                next_suspect_count: None,
            }),
        ),
        EndBatchOptions::default(),
        None,
    )
    .await
    .expect("stale retry on cancelled run");
    assert!(matches!(
        stale_retry,
        EndTaskRunItemOutcome::LostClaim { ended_at: Some(_) }
    ));

    // 4. Marking the worker dead and running the reaper changes nothing on the cancelled run.
    sql::query(
        "UPDATE horsies.horsies_workers SET dead_at = horsies.horsies_now() WHERE worker_id = $1",
    )
    .bind(fx.ids.worker_id)
    .execute(&fx.pool)
    .await
    .unwrap();
    let releaser = TaskEndDeadWorkerReleaser::new(
        crate::broker::pools::open_pools_with_held_pump_for_test_url(fx.pool.url()),
    );
    let _reaped = reap_unreaped_workers(
        &fx.core,
        StatementLog::Off,
        ReapWorkersOptions::default(),
        Some(&releaser),
    )
    .await
    .expect("reap dead worker");

    // Final end row is untouched; zero queue entries and zero superseded attempts exist.
    let read_end = read_task_run_end(
        &fx.core,
        StatementLog::Off,
        task_run_id,
        Some(fx.period_14d_class),
        None,
        None,
    )
    .await
    .expect("read final end");
    match read_end {
        TaskReadOutcome::Found(TaskEndRead::Ended(rec)) => {
            assert_eq!(rec.outcome, RunEndKind::Cancelled);
            assert_eq!(rec.ended_at, committed_ended_at);
            assert_eq!(rec.error_code.as_deref(), Some("TASK_CANCELLED"));
        }
        other => panic!("expected original Cancelled end, got {other:?}"),
    }
    let queue_rows: i64 = sql::query_scalar(
        "SELECT count(*) FROM horsies.horsies_attempt_queue WHERE task_run_id = $1",
    )
    .bind(task_run_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    let sup_rows: i64 = sql::query_scalar(
        "SELECT count(*) FROM horsies.horsies_task_run_superseded_attempts WHERE task_run_id = $1",
    )
    .bind(task_run_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!((queue_rows, sup_rows), (0, 0));
}

/// One claimed task of the queue `default` on the isolated route: its id and
/// its claim.
async fn claimed_plain_task(fx: &TaskSendFixture) -> (Uuid, crate::broker::claims::ClaimedAttempt) {
    let mut item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    item.max_attempts = 2;
    let task_run_id = match send_item(fx, &item).await {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    let route_id = route_id_for(fx, "default", ExecutionMode::Isolated).await;
    let claimed = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            worker_id: fx.ids.worker_id,
            routes: vec![ClaimRouteInput {
                route_id,
                queue_id: fx.ids.queues["default"],
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: crate::broker::claims::ClaimLimit::from_constant(1),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim task");
    assert_eq!(claimed.claimed.len(), 1);
    (task_run_id, claimed.claimed[0].clone())
}

/// A cancel of a task that is claimed and not begun ends it as cancelled by
/// the task run cancel, and no attempt began: the end names no begin time,
/// no final attempt, and no attempt was superseded.
#[tokio::test]
async fn cancel_of_a_claimed_task_records_no_attempt() {
    let fx = TaskSendFixture::new().await;
    let (task_run_id, _claim) = claimed_plain_task(&fx).await;

    let cancelled = cancel_task_run(
        &fx.core,
        StatementLog::Off,
        &crate::broker::task_run_cancel::test_cancels::cancel_of(
            task_run_id,
            Some(fx.period_14d_class),
            CancelTaskRunCause::Operator,
            crate::broker::task_run_cancel::CancelScope::StopIfRunning,
        ),
        None,
    )
    .await
    .expect("cancel claimed task");
    assert!(
        matches!(cancelled, CancelTaskRunOutcome::Cancelled { .. }),
        "{cancelled:?}"
    );

    let (began_at, final_attempt, outcome): (Option<DateTime<Utc>>, Option<i16>, i16) =
        sql::query_as(
            "SELECT began_at, final_attempt, outcome \
             FROM horsies.horsies_task_run_ends WHERE task_run_id = $1",
        )
        .bind(task_run_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
    assert_eq!(
        (began_at, final_attempt, outcome),
        (None, None, RunEndKind::Cancelled.to_db_code())
    );
    let superseded: i64 = sql::query_scalar(
        "SELECT count(*) FROM horsies.horsies_task_run_superseded_attempts WHERE task_run_id = $1",
    )
    .bind(task_run_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(superseded, 0);
}

/// A begin that names another claim generation than the generation of the
/// live claim is lost, and the row stays claimed under its own generation.
#[tokio::test]
async fn a_claim_of_another_generation_is_lost() {
    let fx = TaskSendFixture::new().await;
    let (task_run_id, claim) = claimed_plain_task(&fx).await;
    let other_generation = BeginAttemptItem {
        claim_generation: claim.claim_generation + 1,
        ..BeginAttemptItem::from_claimed(&claim, None)
    };

    let begun = begin_attempt_batch(
        &fx.core,
        StatementLog::Off,
        fx.ids.worker_id,
        &[other_generation],
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("begin with another generation");

    assert_eq!(
        begun.outcomes.get(&task_run_id),
        Some(&BeginAttemptOutcome::LostClaim)
    );
    let (state, worker_id, generation): (i16, Option<i32>, Option<i64>) = sql::query_as(
        "SELECT state, worker_id, claim_generation \
         FROM horsies.horsies_attempt_queue WHERE task_run_id = $1",
    )
    .bind(task_run_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(
        (state, worker_id, generation),
        (2, Some(fx.ids.worker_id), Some(claim.claim_generation))
    );
}

#[tokio::test]
async fn retried_attempt_joins_claim_order_at_new_due_at() {
    let fx = TaskSendFixture::new().await;
    let route_id = route_id_for(&fx, "default", ExecutionMode::Isolated).await;
    let routes = vec![ClaimRouteInput {
        route_id,
        queue_id: fx.ids.queues["default"],
        queue_priority: 50,
        execution_mode: ExecutionMode::Isolated,
    }];

    // Send task A (retryable), claim, begin, and fail with a 60s retry delay.
    let mut item_a = TaskSendItem::new("plain_task", fx.period_14d_class, b"\"A\"".to_vec());
    item_a.max_attempts = 2;
    let id_a = match send_item(&fx, &item_a).await {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    let claimed_a = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            worker_id: fx.ids.worker_id,
            routes: routes.clone(),
            limit: crate::broker::claims::ClaimLimit::from_constant(1),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .unwrap();
    let ca = &claimed_a.claimed[0];
    let _ = begin_attempt_batch(
        &fx.core,
        StatementLog::Off,
        fx.ids.worker_id,
        &[BeginAttemptItem::from_claimed(ca, None)],
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .unwrap();

    let fence_a = AttemptFence::new(id_a, ca.claim_generation, fx.ids.worker_id, 1).unwrap();
    let retry_out = end_task_run(
        &fx.core,
        StatementLog::Off,
        None,
        &EndTaskRunItem::worker_failed(
            fence_a,
            fx.period_14d_class,
            SeatEndCode::BodyEnded,
            None,
            "DECLARED_FAILURE".to_owned(),
            Some("retry in 60s".to_owned()),
            None,
            Some(EndTaskRunRetry {
                delay: Duration::from_secs(60),
                retry_route_id: None,
                next_suspect_count: None,
            }),
        ),
        EndBatchOptions::default(),
        None,
    )
    .await
    .unwrap();
    assert!(matches!(
        retry_out,
        EndTaskRunItemOutcome::Applied {
            next_attempt: Some(2),
            ..
        }
    ));

    // Send task B (due at now + 20s) and task C (due at now + 120s).
    let now = fx.db_now().await;
    let mut item_b = TaskSendItem::new("plain_task", fx.period_14d_class, b"\"B\"".to_vec());
    item_b.due = TaskSendDue::At(now + ChronoDuration::seconds(20));
    let id_b = match send_item(&fx, &item_b).await {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    let mut item_c = TaskSendItem::new("plain_task", fx.period_14d_class, b"\"C\"".to_vec());
    item_c.due = TaskSendDue::At(now + ChronoDuration::seconds(120));
    let id_c = match send_item(&fx, &item_c).await {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    // Advance clock past all three due times (+150s) and claim all 3 at once:
    // order must follow due_at strictly: B (+20s) -> A retry (+60s) -> C (+120s).
    fx.advance_clock(Duration::from_secs(150)).await;
    let ordered = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            worker_id: fx.ids.worker_id,
            routes,
            limit: crate::broker::claims::ClaimLimit::from_constant(4),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .unwrap();
    let ids: Vec<(Uuid, i16)> = ordered
        .claimed
        .iter()
        .map(|e| (e.task_run_id, e.attempt))
        .collect();
    assert_eq!(ids, vec![(id_b, 1), (id_a, 2), (id_c, 1)]);
}

#[tokio::test]
async fn release_unstarted_writes_no_attempt_and_fences_reclaimed_generation() {
    let fx = TaskSendFixture::new().await;
    let route_id = route_id_for(&fx, "default", ExecutionMode::Isolated).await;
    let routes = vec![ClaimRouteInput {
        route_id,
        queue_id: fx.ids.queues["default"],
        queue_priority: 50,
        execution_mode: ExecutionMode::Isolated,
    }];

    let mut item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    item.max_attempts = 2;
    let task_run_id = match send_item(&fx, &item).await {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    // 1. Worker 1 claims and releases unstarted attempt -> returns to state 1 with zero attempt rows.
    let claim1 = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            worker_id: fx.ids.worker_id,
            routes: routes.clone(),
            limit: crate::broker::claims::ClaimLimit::from_constant(1),
            lease: Duration::from_secs(15),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .unwrap();
    let gen1 = claim1.claimed[0].claim_generation;

    let rel1 = release_attempt(
        &fx.core,
        StatementLog::Off,
        task_run_id,
        fx.ids.worker_id,
        gen1,
        None,
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("release unstarted claim");
    assert_eq!(rel1, ReleaseAttemptOutcome::Released);

    let (state_after_rel, attempt_after_rel): (i16, i16) = sql::query_as(
        "SELECT state, attempt FROM horsies.horsies_attempt_queue WHERE task_run_id = $1",
    )
    .bind(task_run_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!((state_after_rel, attempt_after_rel), (1, 1));
    let sup_count: i64 = sql::query_scalar(
        "SELECT count(*) FROM horsies.horsies_task_run_superseded_attempts WHERE task_run_id = $1",
    )
    .bind(task_run_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    let end_count: i64 = sql::query_scalar(
        "SELECT count(*) FROM horsies.horsies_task_run_ends WHERE task_run_id = $1",
    )
    .bind(task_run_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!((sup_count, end_count), (0, 0));

    // 2. Worker 1 claims again (gen2), lease expires, peer worker 2 claims (gen3).
    let claim2 = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            worker_id: fx.ids.worker_id,
            routes: routes.clone(),
            limit: crate::broker::claims::ClaimLimit::from_constant(1),
            lease: Duration::from_secs(10),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .unwrap();
    let gen2 = claim2.claimed[0].claim_generation;

    fx.advance_clock(Duration::from_secs(30)).await;
    let returned = run_lease_expiry_pass(
        &fx.core,
        StatementLog::Off,
        crate::broker::expiry_and_orphans::PassBatchSize::from_constant(16),
    )
    .await
    .expect("expire claim lease");
    assert_eq!(returned, 1);

    let worker2_id: i32 = sql::query_scalar(
        "INSERT INTO horsies.horsies_workers ( \
             worker_id, pid, hostname, process_name, booted_at, alive_at, beat_count, capabilities, \
             schema_version, death_span, settle_span, claim_lease \
         ) VALUES ( \
             (SELECT coalesce(max(worker_id), 0) + 1 FROM horsies.horsies_workers), \
             9002, 'peer-host', 'peer-worker', horsies.horsies_now(), horsies.horsies_now(), 1, '\\x01'::bytea, 1, interval '185 seconds', interval '35 seconds', interval '60 seconds' \
         ) \
         RETURNING worker_id",
    )
    .fetch_one(&fx.pool)
    .await
    .unwrap();

    let claim3 = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            worker_id: worker2_id,
            routes,
            limit: crate::broker::claims::ClaimLimit::from_constant(1),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .unwrap();
    let gen3 = claim3.claimed[0].claim_generation;
    assert!(gen3 > gen2);

    // 3. Stale release by worker 1 with gen2 is fenced (LostClaim) and leaves worker 2's claim intact.
    let stale_rel = release_attempt(
        &fx.core,
        StatementLog::Off,
        task_run_id,
        fx.ids.worker_id,
        gen2,
        None,
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("stale release call");
    assert_eq!(stale_rel, ReleaseAttemptOutcome::LostClaim);

    let (cur_state, cur_worker, cur_gen): (i16, Option<i32>, Option<i64>) = sql::query_as(
        "SELECT state, worker_id, claim_generation \
         FROM horsies.horsies_attempt_queue WHERE task_run_id = $1",
    )
    .bind(task_run_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(
        (cur_state, cur_worker, cur_gen),
        (2, Some(worker2_id), Some(gen3))
    );
}

#[tokio::test]
async fn wait_task_run_end_wakes_with_cancelled_outcome_and_split_cancel_cause() {
    let fx = TaskSendFixture::new().await;
    let listener = ProcessListener::on_session_url(
        fx.pool.url(),
        DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    );

    // Part A: Operator cancel wakes waiting caller with Cancelled + TASK_CANCELLED.
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let op_cancel_id = match send_item(&fx, &item).await {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    let wait_pool = session_core_pool_for_test_url(fx.pool.url(), 2);
    let wait_opts = TaskWaitOptions::default()
        .with_retention_class(fx.period_14d_class)
        .with_timeout(Some(Duration::from_secs(10)))
        .with_repoll_slice(Duration::from_secs(5));
    let cancel_pool = session_core_pool_for_test_url(fx.pool.url(), 2);
    let notice_pool = fx.pool.clone();
    let class_id = fx.period_14d_class;

    let cancel_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(120)).await;
        let out = cancel_task_run(
            &cancel_pool,
            StatementLog::Off,
            &crate::broker::task_run_cancel::test_cancels::cancel_of(
                op_cancel_id,
                Some(class_id),
                CancelTaskRunCause::Operator,
                crate::broker::task_run_cancel::CancelScope::StopIfRunning,
            ),
            None,
        )
        .await
        .expect("cancel task run");
        assert!(matches!(out, CancelTaskRunOutcome::Cancelled { .. }));
        let (_sent, _gaps): (i32, i32) = sql::query_as(
            "SELECT notices_sent, gap_rows_taken FROM horsies.horsies_send_owed_notices(1000)",
        )
        .fetch_one(&notice_pool)
        .await
        .expect("drain task_done notice");
    });

    let outcome = wait_task_run_end(
        &wait_pool,
        Some(&listener),
        StatementLog::Off,
        op_cancel_id,
        &wait_opts,
        None,
    )
    .await
    .expect("wait for cancelled task");
    cancel_task.await.unwrap();
    match outcome {
        TaskWaitOutcome::Ended(end) => {
            assert_eq!(end.outcome, RunEndKind::Cancelled);
            assert_eq!(end.error_code.as_deref(), Some("TASK_CANCELLED"));
        }
        other => panic!("expected Cancelled end, got {other:?}"),
    }

    // Part B: Delayed REFUSE run refused at arrival returns Cancelled + REFUSED_BY_RUN_LIMIT.
    let now = fx.db_now().await;
    let mut holder = TaskSendItem::new("refuse_delayed_task", fx.period_14d_class, b"1".to_vec());
    holder.declared_run_limit = Some(DeclaredRunLimitBinding::whole("refuse_delayed"));
    let _ = send_item(&fx, &holder).await;

    let mut delayed = TaskSendItem::new("refuse_delayed_task", fx.period_14d_class, b"2".to_vec());
    delayed.declared_run_limit = Some(DeclaredRunLimitBinding::whole("refuse_delayed"));
    delayed.due = TaskSendDue::At(now + ChronoDuration::seconds(5));
    let delayed_id = match send_item(&fx, &delayed).await {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    fx.advance_clock(Duration::from_secs(10)).await;
    let arrival = run_arrival_pass(&fx.core, StatementLog::Off, 16)
        .await
        .expect("run arrival pass");
    assert_eq!(arrival.refused_ended, 1);

    let refused_wait = wait_task_run_end(
        &wait_pool,
        Some(&listener),
        StatementLog::Off,
        delayed_id,
        &wait_opts,
        None,
    )
    .await
    .expect("wait on arrival-refused task");
    match refused_wait {
        TaskWaitOutcome::Ended(end) => {
            assert_eq!(end.outcome, RunEndKind::Cancelled);
            assert_eq!(end.error_code.as_deref(), Some("REFUSED_BY_RUN_LIMIT"));
        }
        other => panic!("expected Cancelled(REFUSED_BY_RUN_LIMIT), got {other:?}"),
    }

    wait_pool.close();
}

#[tokio::test]
async fn schedule_create_and_code_sync_refuse_unregistered_target_task() {
    let fx = TaskSendFixture::new().await;
    let pattern = SchedulePattern::Interval(IntervalSchedule {
        every: Duration::from_secs(60),
    });

    let data_err = create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "sched.unknown_data".to_owned(),
            command_id: fx.mint_id_at_db_now().await,
            operator_reason: "test unregistered target".to_owned(),
            pattern: pattern.clone(),
            timezone: "UTC".to_owned(),
            target: ScheduleTarget::Task {
                task_name: "no_such_task".to_owned(),
                priority: None,
                deadline_after: None,
            },
            plain_input: b"{}".to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        None,
    )
    .await
    .expect_err("data schedule with unregistered target must fail");
    assert!(matches!(
        data_err,
        ScheduleError::ScheduleTargetNotRegistered { .. }
    ));

    let code_err = sync_code_schedules(
        &fx.core,
        StatementLog::Off,
        "test-set",
        &[CodeScheduleInput {
            name: "sched.unknown_code".to_owned(),
            pattern,
            timezone: "UTC".to_owned(),
            target: ScheduleTarget::Task {
                task_name: "no_such_task".to_owned(),
                priority: None,
                deadline_after: None,
            },
            plain_input: b"{}".to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        }],
        None,
    )
    .await
    .expect_err("code schedule sync with unregistered target must fail");
    assert!(matches!(
        code_err,
        ScheduleError::ScheduleTargetNotRegistered { .. }
    ));

    let sched_rows: i64 = sql::query_scalar("SELECT count(*) FROM horsies.horsies_schedule_state")
        .fetch_one(&fx.pool)
        .await
        .unwrap();
    assert_eq!(sched_rows, 0);
}

#[tokio::test]
async fn scheduler_tick_with_no_free_db_connection_fails_cleanly_and_writes_nothing() {
    let fx = TaskSendFixture::new().await;
    let sched = CodeScheduleInput {
        name: "sched.pool_exhausted".to_owned(),
        pattern: SchedulePattern::Interval(IntervalSchedule {
            every: Duration::from_secs(60),
        }),
        timezone: "UTC".to_owned(),
        target: ScheduleTarget::Task {
            task_name: "plain_task".to_owned(),
            priority: None,
            deadline_after: None,
        },
        plain_input: b"{}".to_vec(),
        retention_class_id: fx.period_14d_class,
        catch_up: 2,
    };
    let _ = sync_code_schedules(&fx.core, StatementLog::Off, "test-set", &[sched], None)
        .await
        .expect("sync schedule");
    let before = get_schedule(&fx.core, StatementLog::Off, "sched.pool_exhausted")
        .await
        .expect("read initial schedule");

    // Advance DB clock past next_fire_at so the schedule is due.
    fx.advance_clock(Duration::from_secs(120)).await;

    // Occupy the lone connection of a pool. The wait of the pool also bounds the opening
    // of this connection, so it bears a loaded machine; the tick waits as long, in vain.
    let tight_pool = single_conn_pool(fx.pool.url(), Duration::from_secs(2));
    let hold_stmt = TypedStatement::new("test_hold_single_conn", "SELECT 1", &[]);
    let held_conn = checkout_batch(
        &tight_pool,
        &hold_stmt,
        WorkDeadline::caller_work(Duration::from_secs(2)),
    )
    .await
    .expect("occupy lone pooled connection");

    // Tick fails cleanly at the due-schedule read because no connection is free.
    let tick_err = run_scheduler_tick(
        &tight_pool,
        StatementLog::Off,
        None,
        &SchedulerConfig::default(),
    )
    .await
    .expect_err("tick must fail when no DB connection is free");
    assert!(
        matches!(
            tick_err,
            BrokerError::Statement(StatementFailure::NotSent {
                cause: NotSentCause::Checkout(CheckoutFailure::TimedOut { .. }),
                ..
            })
        ),
        "the tick found no free connection: {tick_err:?}"
    );

    drop(held_conn);
    tight_pool.close();

    // Verify zero task runs, zero refused fires, and unchanged next_fire_at.
    let runs: i64 = sql::query_scalar("SELECT count(*) FROM horsies.horsies_task_runs")
        .fetch_one(&fx.pool)
        .await
        .unwrap();
    let refusals: i64 =
        sql::query_scalar("SELECT count(*) FROM horsies.horsies_schedule_fire_refusals")
            .fetch_one(&fx.pool)
            .await
            .unwrap();
    let after = get_schedule(&fx.core, StatementLog::Off, "sched.pool_exhausted")
        .await
        .expect("read schedule after failed tick");
    assert_eq!((runs, refusals), (0, 0));
    assert_eq!(after.next_fire_at, before.next_fire_at);
}

#[tokio::test]
async fn stored_value_limit_refuses_oversized_send_and_schedule_creation_writing_nothing() {
    let fx = TaskSendFixture::new().await;

    // Lower cluster stored_value_limit to 1,024 bytes (schema minimum).
    sql::query("UPDATE horsies.horsies_cluster_settings SET stored_value_limit = 1024")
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

    // 3. Code schedule sync with payload over stored_value_limit is refused.
    let code_err = sync_code_schedules(
        &fx.core,
        StatementLog::Off,
        "test-set",
        &[CodeScheduleInput {
            name: "sched.too_big_code".to_owned(),
            pattern,
            timezone: "UTC".to_owned(),
            target: ScheduleTarget::Task {
                task_name: "plain_task".to_owned(),
                priority: None,
                deadline_after: None,
            },
            plain_input: big_payload,
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        }],
        None,
    )
    .await
    .expect_err("oversized code schedule must fail");
    assert!(matches!(
        code_err,
        ScheduleError::ValueOverRegisteredLimit { .. }
    ));

    let runs: i64 = sql::query_scalar("SELECT count(*) FROM horsies.horsies_task_runs")
        .fetch_one(&fx.pool)
        .await
        .unwrap();
    let scheds: i64 = sql::query_scalar("SELECT count(*) FROM horsies.horsies_schedule_state")
        .fetch_one(&fx.pool)
        .await
        .unwrap();
    assert_eq!((runs, scheds), (0, 0));
}

#[tokio::test]
async fn retention_class_fixed_at_creation_and_per_send_override_isolated() {
    let fx = TaskSendFixture::new().await;

    // Two sends of the same task: one uses 14d period retention, the other overrides to forever.
    let item_14d = TaskSendItem::new("plain_task", fx.period_14d_class, b"{\"r\":14}".to_vec());
    let id_14d = match send_item(&fx, &item_14d).await {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    let item_forever = TaskSendItem::new("plain_task", fx.forever_class, b"{\"r\":0}".to_vec());
    let id_forever = match send_item(&fx, &item_forever).await {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    fx.end_task_run_completed(id_14d, fx.period_14d_class).await;
    fx.end_task_run_completed(id_forever, fx.forever_class)
        .await;

    // Advance past 14d retention, close and drop the 14d leaf.
    fx.advance_clock(Duration::from_secs(2 * 86_400)).await;
    let _ = close_eligible_ranges(&fx.core, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("close 14d range");
    fx.advance_clock(Duration::from_secs(16 * 86_400)).await;
    let _ = drop_expired_ranges(&fx.core, StatementLog::Off, &DropOptions::default())
        .await
        .expect("drop 14d leaf");

    // The 14d run is dropped, while the forever override run stays readable with its original class.
    let read_14d = read_task_run_detail(
        &fx.core,
        StatementLog::Off,
        id_14d,
        Some(fx.period_14d_class),
        None,
        None,
    )
    .await
    .expect("read dropped 14d run");
    assert!(matches!(read_14d, TaskReadOutcome::Absent { .. }));

    let read_forever = read_task_run_detail(
        &fx.core,
        StatementLog::Off,
        id_forever,
        Some(fx.forever_class),
        None,
        None,
    )
    .await
    .expect("read forever run");
    match read_forever {
        TaskReadOutcome::Found(detail) => {
            assert_eq!(detail.run.retention_class_id, fx.forever_class);
        }
        other => panic!("expected Found forever detail, got {other:?}"),
    }
}

#[tokio::test]
async fn claim_routes_isolate_configured_modes_and_allow_isolation_upgrade() {
    let fx = TaskSendFixture::new().await;
    let default_qid = fx.ids.queues["default"];
    let isolated_route = route_id_for(&fx, "default", ExecutionMode::Isolated).await;
    let shared_async_route = route_id_for(&fx, "default", ExecutionMode::SharedAsync).await;

    let iso_id = match send_item(
        &fx,
        &TaskSendItem::new("plain_task", fx.period_14d_class, b"\"iso\"".to_vec()),
    )
    .await
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    let shared_id = match send_item(
        &fx,
        &TaskSendItem::new("shared_task", fx.period_14d_class, b"\"shared\"".to_vec()),
    )
    .await
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    // A worker serving ONLY SharedAsync routes claims only shared_task and leaves plain_task waiting.
    let shared_only = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            worker_id: fx.ids.worker_id,
            routes: vec![ClaimRouteInput {
                route_id: shared_async_route,
                queue_id: default_qid,
                queue_priority: 50,
                execution_mode: ExecutionMode::SharedAsync,
            }],
            limit: crate::broker::claims::ClaimLimit::from_constant(4),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("shared-only claim");
    assert_eq!(shared_only.claimed.len(), 1);
    assert_eq!(shared_only.claimed[0].task_run_id, shared_id);

    // Release shared_task back to waiting so an Isolated-capable worker can serve BOTH routes
    // (granting equal or stronger isolation, never weaker).
    assert_eq!(
        release_attempt(
            &fx.core,
            StatementLog::Off,
            shared_id,
            fx.ids.worker_id,
            shared_only.claimed[0].claim_generation,
            None,
            NoticeDrain::LeaveInOutbox,
        )
        .await
        .unwrap(),
        ReleaseAttemptOutcome::Released
    );

    let upgraded = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            worker_id: fx.ids.worker_id,
            routes: vec![
                ClaimRouteInput {
                    route_id: isolated_route,
                    queue_id: default_qid,
                    queue_priority: 50,
                    execution_mode: ExecutionMode::Isolated,
                },
                ClaimRouteInput {
                    route_id: shared_async_route,
                    queue_id: default_qid,
                    queue_priority: 50,
                    execution_mode: ExecutionMode::SharedAsync,
                },
            ],
            limit: crate::broker::claims::ClaimLimit::from_constant(4),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("isolated-capable worker claims both isolated and shared routes");
    assert_eq!(upgraded.claimed.len(), 2);
    let claimed_ids: Vec<Uuid> = upgraded.claimed.iter().map(|c| c.task_run_id).collect();
    assert!(claimed_ids.contains(&iso_id));
    assert!(claimed_ids.contains(&shared_id));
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

#[tokio::test]
async fn read_task_run_for_key_covers_open_ended_forever_post_drop_and_no_key_row() {
    let fx = TaskSendFixture::new().await;

    // 1. Unknown key -> NoKeyRow (non-refusal).
    assert_eq!(
        read_task_run_for_key(&fx.core, StatementLog::Off, "plain_task", "never-written")
            .await
            .expect("lookup missing key"),
        KeyedTaskRunRead::NoKeyRow
    );

    // 2. Open finite-keep key -> Found { end_kind: None, kept_until: None }.
    let mut finite_item =
        TaskSendItem::new("plain_task", fx.period_14d_class, b"{\"k\":1}".to_vec());
    finite_item.once = Some(SendOnce::new("finite-key", 3_600).unwrap());
    let finite_id = match send_item(&fx, &finite_item).await {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    assert_eq!(
        read_task_run_for_key(&fx.core, StatementLog::Off, "plain_task", "finite-key")
            .await
            .expect("lookup open key"),
        KeyedTaskRunRead::Found {
            task_run_id: finite_id,
            end_kind: None,
            kept_until: None,
        }
    );

    // End finite-keep run -> Found { end_kind: Some(Completed), kept_until: Some(_) }.
    fx.end_task_run_completed(finite_id, fx.period_14d_class)
        .await;
    match read_task_run_for_key(&fx.core, StatementLog::Off, "plain_task", "finite-key")
        .await
        .expect("lookup ended finite key")
    {
        KeyedTaskRunRead::Found {
            task_run_id,
            end_kind,
            kept_until,
        } => {
            assert_eq!(task_run_id, finite_id);
            assert_eq!(end_kind, Some(RunEndKind::Completed));
            assert!(kept_until.is_some());
        }
        other => panic!("expected Found, got {other:?}"),
    }

    // 3. Forever key survives past fact-leaf drop and answers from key row alone.
    let mut forever_item =
        TaskSendItem::new("plain_task", fx.period_14d_class, b"{\"k\":2}".to_vec());
    forever_item.once = Some(SendOnce::forever("forever-lookup-key").unwrap());
    let forever_id = match send_item(&fx, &forever_item).await {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    fx.end_task_run_completed(forever_id, fx.period_14d_class)
        .await;

    // Advance past finite 1h keep AND past 14d leaf drop.
    fx.advance_clock(Duration::from_secs(2 * 86_400)).await;
    let _ = close_eligible_ranges(&fx.core, StatementLog::Off, &CloseOptions::default())
        .await
        .unwrap();
    fx.advance_clock(Duration::from_secs(16 * 86_400)).await;
    let _ = drop_expired_ranges(&fx.core, StatementLog::Off, &DropOptions::default())
        .await
        .unwrap();

    // Expired finite key -> NoKeyRow.
    assert_eq!(
        read_task_run_for_key(&fx.core, StatementLog::Off, "plain_task", "finite-key")
            .await
            .expect("lookup expired key"),
        KeyedTaskRunRead::NoKeyRow
    );
    // Forever key -> still Found with end_kind = Completed and kept_until = None.
    assert_eq!(
        read_task_run_for_key(
            &fx.core,
            StatementLog::Off,
            "plain_task",
            "forever-lookup-key"
        )
        .await
        .expect("lookup forever key after drop"),
        KeyedTaskRunRead::Found {
            task_run_id: forever_id,
            end_kind: Some(RunEndKind::Completed),
            kept_until: None,
        }
    );
}

/// Begins the attempt of `task_run_id` under a new claim generation, as a
/// claim and its begin do, and gives that generation.
async fn begin_under_a_new_claim(fx: &TaskSendFixture, task_run_id: Uuid) -> i64 {
    sql::query_scalar(
        "UPDATE horsies.horsies_attempt_queue \
         SET state = 3, worker_id = $2, \
             claim_generation = nextval('horsies.horsies_claim_generation'), \
             claimed_at = horsies.horsies_now(), begun_at = horsies.horsies_now(), \
             lease_until = horsies.horsies_now() + interval '60 seconds', claims = 1 \
         WHERE task_run_id = $1 RETURNING claim_generation",
    )
    .bind(task_run_id)
    .bind(fx.ids.worker_id)
    .fetch_one(&fx.pool)
    .await
    .expect("begin the attempt under a new claim")
}

/// An attempt that lost its claim publishes nothing: the publish answers
/// `AttemptNotRunning`, before and after the attempt that holds the claim
/// published, and the stored value stays the one of the holder.
#[tokio::test]
async fn a_publish_with_the_fence_of_a_lost_claim_is_refused_and_writes_nothing() {
    let fx = TaskSendFixture::new().await;
    let value_name_id: i32 = sql::query_scalar(
        "INSERT INTO horsies.horsies_value_names (value_name_id, owner_kind, task_name_id, name) \
         VALUES ((SELECT coalesce(max(value_name_id), 0) + 1 FROM horsies.horsies_value_names), 1, $1, 'progress') \
         RETURNING value_name_id",
    )
    .bind(fx.ids.task_names["plain_task"])
    .fetch_one(&fx.pool)
    .await
    .expect("register published value name");
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let task_run_id = match send_item(&fx, &item).await {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    let lost = begin_under_a_new_claim(&fx, task_run_id).await;
    let held = begin_under_a_new_claim(&fx, task_run_id).await;
    assert!(held > lost, "a later claim has a later generation");

    let publish = async |generation: i64, value: &[u8]| {
        let fence = AttemptFence::new(task_run_id, generation, fx.ids.worker_id, 1)
            .expect("the fence of attempt 1");
        let request = PublishTaskValueRequest {
            fence,
            retention_class_id: fx.period_14d_class,
            value_name_id,
            value: value.to_vec(),
            codec_root: CodecRoot::task_run(task_run_id),
            stored_value_limit: None,
        };
        let drain = crate::broker::enqueue_task::NoticeDrain::LeaveInOutbox;
        publish_task_value(&fx.core, StatementLog::Off, drain, &request, None)
            .await
            .expect("the publish statement runs")
    };
    let stored = async || -> Vec<(i32, i64, Vec<u8>)> {
        crate::test_support::connect(fx.pool.url())
            .await
            .query(
                "SELECT publish_count, claim_generation, value \
                 FROM horsies.horsies_task_run_published_values WHERE task_run_id = $1",
                &[&task_run_id],
            )
            .await
            .expect("read the published values")
            .iter()
            .map(|row| (row.get(0), row.get(1), row.get(2)))
            .collect()
    };

    let refused = publish(lost, b"\"lost\"").await;
    assert_eq!(refused, PublishTaskValueOutcome::AttemptNotRunning);
    assert_eq!(stored().await, vec![], "the refused publish wrote a value");

    let published = publish(held, b"\"held\"").await;
    assert!(
        matches!(
            published,
            PublishTaskValueOutcome::Published {
                publish_count: 1,
                ..
            }
        ),
        "{published:?}"
    );
    let of_the_holder = stored().await;
    assert_eq!(of_the_holder.len(), 1, "{of_the_holder:?}");
    assert_eq!((of_the_holder[0].0, of_the_holder[0].1), (1, held));

    let refused = publish(lost, b"\"lost again\"").await;
    assert_eq!(refused, PublishTaskValueOutcome::AttemptNotRunning);
    assert_eq!(
        stored().await,
        of_the_holder,
        "the refused publish changed the value of the holder"
    );
}

#[tokio::test]
async fn wait_task_run_published_wakes_on_publish_and_end_holding_zero_pooled_connections() {
    let fx = TaskSendFixture::new().await;
    let task_name_id = fx.ids.task_names["plain_task"];
    let value_name_id: i32 = sql::query_scalar(
        "INSERT INTO horsies.horsies_value_names (value_name_id, owner_kind, task_name_id, name) \
         VALUES ((SELECT coalesce(max(value_name_id), 0) + 1 FROM horsies.horsies_value_names), 1, $1, 'progress') \
         RETURNING value_name_id",
    )
    .bind(task_name_id)
    .fetch_one(&fx.pool)
    .await
    .expect("register published value name");

    let task_run_id = match send_item(
        &fx,
        &TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec()),
    )
    .await
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    let gen: i64 = sql::query_scalar(
        "UPDATE horsies.horsies_attempt_queue \
         SET state = 3, worker_id = $2, \
             claim_generation = nextval('horsies.horsies_claim_generation'), \
             claimed_at = horsies.horsies_now(), begun_at = horsies.horsies_now(), \
             lease_until = horsies.horsies_now() + interval '60 seconds', claims = 1 \
         WHERE task_run_id = $1 RETURNING claim_generation",
    )
    .bind(task_run_id)
    .bind(fx.ids.worker_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();

    // Use a 1-connection pool for the waiter and simultaneously prove a second query can
    // check out the same single connection while wait_task_run_published is awaiting!
    let wait_pool = Arc::new(single_conn_pool(fx.pool.url(), Duration::from_secs(2)));
    let listener = ProcessListener::on_session_url(
        fx.pool.url(),
        DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    );
    let opts = TaskWaitOptions::default()
        .with_retention_class(fx.period_14d_class)
        .with_timeout(Some(Duration::from_secs(5)))
        .with_repoll_slice(Duration::from_millis(50));

    let writer_pool = session_core_pool_for_test_url(fx.pool.url(), 2);
    let probe_pool = Arc::clone(&wait_pool);
    let class_id = fx.period_14d_class;
    let worker_id = fx.ids.worker_id;

    let writer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(80)).await;
        // Prove the 1-connection waiter pool has 0 connections held across awaits.
        let ping = TypedStatement::new("test_wait_pub_ping", "SELECT 1::int4", &[]);
        let _ = probe_pool
            .query(
                CheckoutClass::Batch,
                &ping.bind().finish(),
                WorkDeadline::caller_work(Duration::from_secs(1)),
            )
            .await
            .expect("waiter must hold zero pooled connections while waiting");

        let fence = AttemptFence::new(task_run_id, gen, worker_id, 1).unwrap();
        let _ = publish_task_value(
            &writer_pool,
            StatementLog::Off,
            crate::broker::enqueue_task::NoticeDrain::LeaveInOutbox,
            &PublishTaskValueRequest {
                fence,
                retention_class_id: class_id,
                value_name_id,
                value: b"{\"pct\":50}".to_vec(),
                codec_root: CodecRoot::task_run(fence.task_run_id),
                stored_value_limit: None,
            },
            None,
        )
        .await
        .expect("publish progress value");
        writer_pool.close();
    });

    let published = wait_task_run_published(
        &wait_pool,
        Some(&listener),
        StatementLog::Off,
        task_run_id,
        fx.period_14d_class,
        value_name_id,
        0,
        &opts,
        None,
    )
    .await
    .expect("wait for published value");
    writer.await.unwrap();
    match published {
        TaskPublishedWaitOutcome::Published(v) => {
            assert_eq!(v.publish_count, 1);
            assert_eq!(
                v.value,
                PublishedValueData::Decoded(b"{\"pct\":50}".to_vec())
            );
        }
        other => panic!("expected Published, got {other:?}"),
    }

    // Waiting past publish_count = 1 when the run ends answers the timed-out form with the ended state.
    let fence = AttemptFence::new(task_run_id, gen, fx.ids.worker_id, 1).unwrap();
    let _ = end_task_run(
        &fx.core,
        StatementLog::Off,
        None,
        &EndTaskRunItem::worker_completed(fence, fx.period_14d_class, Some(b"\x001".to_vec())),
        EndBatchOptions::default(),
        None,
    )
    .await
    .unwrap();
    drain_all_owed_notices(&fx).await;

    let ended = wait_task_run_published(
        &wait_pool,
        Some(&listener),
        StatementLog::Off,
        task_run_id,
        fx.period_14d_class,
        value_name_id,
        1,
        &opts,
        None,
    )
    .await
    .expect("wait after run end");
    assert_eq!(
        ended,
        TaskPublishedWaitOutcome::NoMoreValues {
            task_run_id,
            end: RunEndKind::Completed,
        }
    );
    wait_pool.close();
}

#[tokio::test]
async fn wait_task_run_output_streams_ordered_chunks_and_end_holding_zero_pooled_connections() {
    let fx = TaskSendFixture::new().await;
    let task_run_id = match send_item(
        &fx,
        &TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec()),
    )
    .await
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    let gen: i64 = sql::query_scalar(
        "UPDATE horsies.horsies_attempt_queue \
         SET state = 3, worker_id = $2, \
             claim_generation = nextval('horsies.horsies_claim_generation'), \
             claimed_at = horsies.horsies_now(), begun_at = horsies.horsies_now(), \
             lease_until = horsies.horsies_now() + interval '60 seconds', claims = 1 \
         WHERE task_run_id = $1 RETURNING claim_generation",
    )
    .bind(task_run_id)
    .bind(fx.ids.worker_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();

    let wait_pool = Arc::new(single_conn_pool(fx.pool.url(), Duration::from_secs(2)));
    let listener = ProcessListener::on_session_url(
        fx.pool.url(),
        DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    );
    let opts = TaskWaitOptions::default()
        .with_retention_class(fx.period_14d_class)
        .with_timeout(Some(Duration::from_secs(5)))
        .with_repoll_slice(Duration::from_millis(50));

    let writer_pool = session_core_pool_for_test_url(fx.pool.url(), 2);
    let probe_pool = Arc::clone(&wait_pool);
    let class_id = fx.period_14d_class;
    let worker_id = fx.ids.worker_id;

    let writer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(80)).await;
        let ping = TypedStatement::new("test_wait_out_ping", "SELECT 1::int4", &[]);
        let _ = probe_pool
            .query(
                CheckoutClass::Batch,
                &ping.bind().finish(),
                WorkDeadline::caller_work(Duration::from_secs(1)),
            )
            .await
            .expect("output waiter must hold zero pooled connections while waiting");

        let fence = AttemptFence::new(task_run_id, gen, worker_id, 1).unwrap();
        let _ = append_output_chunk(
            &writer_pool,
            StatementLog::Off,
            &AppendOutputChunkRequest {
                fence,
                retention_class_id: class_id,
                data: b"chunk-one".to_vec(),
                codec_root: CodecRoot::task_run(fence.task_run_id),
            },
            None,
        )
        .await
        .expect("append chunk 1");
        let _ = append_output_end_marker(
            &writer_pool,
            StatementLog::Off,
            &AppendOutputEndRequest {
                fence,
                retention_class_id: class_id,
            },
        )
        .await
        .expect("append end marker");
        writer_pool.close();
    });

    let out = wait_task_run_output(
        &wait_pool,
        Some(&listener),
        StatementLog::Off,
        &ReadOutputChunksRequest::new(task_run_id, fx.period_14d_class, 1, 0),
        &opts,
        None,
    )
    .await
    .expect("wait for live output chunks");
    writer.await.unwrap();

    match out {
        TaskOutputWaitOutcome::Chunks { chunks, .. } => {
            assert!(!chunks.is_empty());
            assert_eq!(chunks[0].seq, 1);
            assert_eq!(
                chunks[0].data,
                OutputChunkData::Decoded(b"chunk-one".to_vec())
            );
            if chunks.len() > 1 {
                assert_eq!(chunks[1].seq, 2);
                assert_eq!(chunks[1].data, OutputChunkData::EndMarker);
            }
        }
        other => panic!("expected Chunks, got {other:?}"),
    }

    wait_pool.close();
}

#[tokio::test]
async fn session_listen_capability_probe_refuses_non_session_endpoint_as_not_retryable() {
    let db_main = TestDatabase::create_empty().await;
    let db_other = TestDatabase::create_empty().await;
    let main_pool = session_core_pool_for_test_url(db_main.url(), 2);

    // 1. Matching direct endpoint succeeds immediately.
    let good_listener = ProcessListener::on_session_url(
        db_main.url(),
        DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    );
    probe_session_listen_capability(&main_pool, &good_listener, Duration::from_secs(2))
        .await
        .expect("matching session endpoint passes capability probe");

    // 2. Endpoint that drops cross-connection LISTEN/NOTIFY delivery fails as NotDelivered (non-retryable).
    let broken_listener = ProcessListener::on_session_url(
        db_other.url(),
        DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    );
    let err =
        probe_session_listen_capability(&main_pool, &broken_listener, Duration::from_millis(250))
            .await
            .expect_err("non-session endpoint must fail probe");
    assert!(matches!(err, ListenProbeFailure::NotDelivered { .. }));
    assert!(!err.is_retryable());

    main_pool.close();
    db_main.drop().await;
    db_other.drop().await;
}

#[tokio::test]
async fn two_session_schedule_pause_race_sees_pause_and_fires_zero_runs() {
    let fx = TaskSendFixture::new().await;
    let sched = CodeScheduleInput {
        name: "race.pause_schedule".to_owned(),
        pattern: SchedulePattern::Interval(IntervalSchedule {
            every: Duration::from_secs(60),
        }),
        timezone: "UTC".to_owned(),
        target: ScheduleTarget::Task {
            task_name: "plain_task".to_owned(),
            priority: None,
            deadline_after: None,
        },
        plain_input: b"{}".to_vec(),
        retention_class_id: fx.period_14d_class,
        catch_up: 3,
    };
    let _ = sync_code_schedules(&fx.core, StatementLog::Off, "test-set", &[sched], None)
        .await
        .expect("sync schedule");
    let sched_id: i32 = sql::query_scalar(
        "SELECT schedule_name_id FROM horsies.horsies_schedule_names WHERE name = 'race.pause_schedule'",
    )
    .fetch_one(&fx.pool)
    .await
    .unwrap();

    // Advance clock past next_fire_at so the schedule is due.
    fx.advance_clock(Duration::from_secs(120)).await;

    // Session A opens a transaction, locks horsies_schedule_state FOR UPDATE, and pauses it.
    let pool_a = session_core_pool_for_test_url(fx.pool.url(), 2);
    let pool_b = session_core_pool_for_test_url(fx.pool.url(), 2);
    let lock_stmt = TypedStatement::new(
        "test_lock_sched_state_for_pause",
        "SELECT schedule_name_id FROM horsies.horsies_schedule_state \
         WHERE schedule_name_id = $1 FOR UPDATE",
        &[crate::db::ParameterType::Int4],
    );
    let pause_stmt = TypedStatement::new(
        "test_pause_sched_state_inline",
        "UPDATE horsies.horsies_schedule_state \
         SET firing_state = 2, paused_at = horsies.horsies_now(), pause_command_id = $2 \
         WHERE schedule_name_id = $1",
        &[
            crate::db::ParameterType::Int4,
            crate::db::ParameterType::Uuid,
        ],
    );
    let pause_cmd_id = fx.mint_id_at_db_now().await;

    let (locked_tx, locked_rx) = oneshot::channel::<()>();
    let session_a = tokio::spawn(async move {
        let dl = pool_a.caller_work_deadline();
        let mut conn = checkout_batch(&pool_a, &lock_stmt, dl).await.unwrap();
        let mut tx = conn.begin(IsolationLevel::ReadCommitted, dl).await.unwrap();
        let _ = tx
            .query(&lock_stmt.bind().value(&sched_id).finish(), dl)
            .await
            .unwrap();
        let _ = locked_tx.send(());
        // Hold the row lock while Session B blocks on its own FOR UPDATE fire transaction.
        tokio::time::sleep(Duration::from_millis(120)).await;
        let _ = tx
            .execute(
                &pause_stmt
                    .bind()
                    .value(&sched_id)
                    .value(&pause_cmd_id)
                    .finish(),
                dl,
            )
            .await
            .unwrap();
        tx.commit(dl).await.unwrap();
        pool_a.close();
    });

    locked_rx.await.unwrap();
    // Session B concurrently fires the due schedule; once Session A commits pause, Session B
    // observes firing_state = Paused in the same locked row read and fires ZERO runs!
    let fire_out = fire_schedule_slot(&pool_b, StatementLog::Off, None, sched_id, 4)
        .await
        .expect("concurrent fire completes cleanly");
    session_a.await.unwrap();
    pool_b.close();

    assert!(matches!(fire_out, FireScheduleSlotOutcome::Paused { .. }));
    let runs: i64 = sql::query_scalar(
        "SELECT count(*) FROM horsies.horsies_task_runs WHERE schedule_name_id = $1",
    )
    .bind(sched_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(runs, 0, "schedule fire racing pause must create zero runs");

    // Also confirm pause_schedule API reports already paused cleanly.
    let state = get_schedule(&fx.core, StatementLog::Off, "race.pause_schedule")
        .await
        .unwrap();
    assert_eq!(state.firing_state, ScheduleFiringState::Paused);
    let _ = pause_schedule(
        &fx.core,
        StatementLog::Off,
        &PauseScheduleRequest {
            name: "race.pause_schedule".to_owned(),
            command_id: fx.mint_id_at_db_now().await,
            operator_reason: "idempotent check".to_owned(),
        },
    )
    .await
    .expect("idempotent pause on already-paused schedule");
}

#[tokio::test]
async fn two_session_keyed_send_racing_run_end_under_zero_and_positive_keep() {
    let fx = TaskSendFixture::new().await;
    let cfg = PrepareSendConfig::default();

    // --- Case 1: keep = 0 ---
    // Session A holds the transaction ending run 1 (locking the key row); Session B concurrently
    // sends with the same key. Once A commits, B sees the expired keep=0 window and moves the key
    // to a brand-new run 2!
    let mut item_zero = TaskSendItem::new("plain_task", fx.period_14d_class, b"{\"z\":1}".to_vec());
    item_zero.once = Some(SendOnce::new("race-keep-zero", 0).unwrap());
    let run1_zero = match send_item(&fx, &item_zero).await {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    let gen_zero: i64 = sql::query_scalar(
        "UPDATE horsies.horsies_attempt_queue \
         SET state = 3, worker_id = $2, \
             claim_generation = nextval('horsies.horsies_claim_generation'), \
             claimed_at = horsies.horsies_now(), begun_at = horsies.horsies_now(), \
             lease_until = horsies.horsies_now() + interval '60 seconds', claims = 1 \
         WHERE task_run_id = $1 RETURNING claim_generation",
    )
    .bind(run1_zero)
    .bind(fx.ids.worker_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();

    let pool_a1 = session_core_pool_for_test_url(fx.pool.url(), 2);
    let pool_b1 = session_core_pool_for_test_url(fx.pool.url(), 2);
    static TWO_SESSION_END_STMT: TypedStatement = TypedStatement::new(
        "test_two_session_end_keyed",
        "SELECT write_status FROM horsies.horsies_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, \
             p_ended_by => 1::smallint, p_outcome => 1::smallint, \
             p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
             p_ended_how => 19::smallint, p_result => '\\x007b7d'::bytea \
         )",
        &[
            crate::db::ParameterType::Uuid,
            crate::db::ParameterType::Int2,
            crate::db::ParameterType::Int4,
            crate::db::ParameterType::Int8,
        ],
    );

    let (ended_tx, ended_rx) = oneshot::channel::<()>();
    let class_id = fx.period_14d_class;
    let worker_id = fx.ids.worker_id;
    let session_a1 = tokio::spawn(async move {
        let dl = pool_a1.caller_work_deadline();
        let mut conn = checkout_batch(&pool_a1, &TWO_SESSION_END_STMT, dl)
            .await
            .unwrap();
        let mut tx = conn.begin(IsolationLevel::ReadCommitted, dl).await.unwrap();
        let rows = tx
            .query(
                &TWO_SESSION_END_STMT
                    .bind()
                    .value(&run1_zero)
                    .value(&class_id)
                    .value(&worker_id)
                    .value(&gen_zero)
                    .finish(),
                dl,
            )
            .await
            .unwrap();
        assert_eq!(rows[0].get::<_, String>("write_status"), "APPLIED");
        let _ = ended_tx.send(());
        tokio::time::sleep(Duration::from_millis(120)).await;
        tx.commit(dl).await.unwrap();
        pool_a1.close();
    });

    ended_rx.await.unwrap();
    let prep_zero_2 = prepare_task_send(&item_zero, &cfg).unwrap();
    let send_zero_2 = send_task(
        &pool_b1,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep_zero_2,
        SendMode::Fresh,
    )
    .await
    .expect("keep=0 concurrent send moves key to new run");
    session_a1.await.unwrap();
    pool_b1.close();

    match send_zero_2.item {
        SendItemOutcome::Sent { task_run_id, .. } => {
            assert_ne!(
                task_run_id, run1_zero,
                "keep=0 racing run end must allocate a new run"
            );
        }
        other => panic!("expected Sent(new run) under keep=0, got {other:?}"),
    }

    // --- Case 2: keep = 1h ---
    // Session A holds the transaction ending run 1; Session B (same input) and Session C
    // (different input) race it concurrently -> B replays ended run with end_kind = Completed,
    // C fails with KeyConflict naming run 1!
    let mut item_1h = TaskSendItem::new("plain_task", fx.period_14d_class, b"{\"h\":1}".to_vec());
    item_1h.once = Some(SendOnce::new("race-keep-1h", 3_600).unwrap());
    let run1_1h = match send_item(&fx, &item_1h).await {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    let gen_1h: i64 = sql::query_scalar(
        "UPDATE horsies.horsies_attempt_queue \
         SET state = 3, worker_id = $2, \
             claim_generation = nextval('horsies.horsies_claim_generation'), \
             claimed_at = horsies.horsies_now(), begun_at = horsies.horsies_now(), \
             lease_until = horsies.horsies_now() + interval '60 seconds', claims = 1 \
         WHERE task_run_id = $1 RETURNING claim_generation",
    )
    .bind(run1_1h)
    .bind(fx.ids.worker_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();

    let pool_a2 = session_core_pool_for_test_url(fx.pool.url(), 2);
    let pool_b2 = session_core_pool_for_test_url(fx.pool.url(), 2);
    let pool_c2 = session_core_pool_for_test_url(fx.pool.url(), 2);
    let (ended2_tx, ended2_rx) = oneshot::channel::<()>();

    let session_a2 = tokio::spawn(async move {
        let dl = pool_a2.caller_work_deadline();
        let mut conn = checkout_batch(&pool_a2, &TWO_SESSION_END_STMT, dl)
            .await
            .unwrap();
        let mut tx = conn.begin(IsolationLevel::ReadCommitted, dl).await.unwrap();
        let rows = tx
            .query(
                &TWO_SESSION_END_STMT
                    .bind()
                    .value(&run1_1h)
                    .value(&class_id)
                    .value(&worker_id)
                    .value(&gen_1h)
                    .finish(),
                dl,
            )
            .await
            .unwrap();
        assert_eq!(rows[0].get::<_, String>("write_status"), "APPLIED");
        let _ = ended2_tx.send(());
        tokio::time::sleep(Duration::from_millis(120)).await;
        tx.commit(dl).await.unwrap();
        pool_a2.close();
    });

    ended2_rx.await.unwrap();
    let prep_same = prepare_task_send(&item_1h, &cfg).unwrap();
    let mut item_diff = item_1h.clone();
    item_diff.plain_input = b"{\"h\":2}".to_vec();
    let prep_diff = prepare_task_send(&item_diff, &cfg).unwrap();

    let (same_res, diff_res) = tokio::join!(
        send_task(
            &pool_b2,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep_same,
            SendMode::Fresh
        ),
        send_task(
            &pool_c2,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep_diff,
            SendMode::Fresh
        ),
    );
    session_a2.await.unwrap();
    pool_b2.close();
    pool_c2.close();

    match same_res.expect("same-request concurrent send replays").item {
        SendItemOutcome::Replayed {
            task_run_id,
            end_kind,
            kept_until,
        } => {
            assert_eq!(task_run_id, run1_1h);
            assert_eq!(end_kind, ReplayedRunEnd::Ended(RunEndKind::Completed));
            assert!(kept_until.is_some());
        }
        other => panic!("expected Replayed(Completed), got {other:?}"),
    }

    match diff_res.expect_err("different-request concurrent send conflicts") {
        SendTaskError::KeyConflict {
            existing_task_run_id,
            ..
        } => assert_eq!(existing_task_run_id, run1_1h),
        other => panic!("expected KeyConflict naming run1_1h, got {other:?}"),
    }
}
