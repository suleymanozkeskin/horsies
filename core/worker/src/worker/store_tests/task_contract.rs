//! The tests of `broker::task_contract_tests` that use the layer worker.

use crate::worker::recovery::owner_gone::{reap_unreaped_workers, ReapWorkersOptions};
use crate::worker::recovery::TaskEndDeadWorkerReleaser;
use crate::worker::scheduler::service::{run_scheduler_tick, SchedulerConfig};
use perennial_core_db::db::{
    CheckoutFailure, NotSentCause, StatementFailure, TypedStatement, WorkDeadline,
};
use perennial_core_model::catalog::{RunEndKind, SeatEndCode};
use perennial_core_model::core::config::schedule::{IntervalSchedule, SchedulePattern};
use perennial_core_model::core::declarations::CodeScheduleDeclaration;
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_store::broker::claims::{
    begin_attempt_batch, claim_attempts, BeginAttemptItem, BeginAttemptOutcome,
    ClaimAttemptsRequest, ClaimRouteInput, SkippedTaskNameIds,
};
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::enqueue_task::{NoticeDrain, SendItemOutcome};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::history_reads::read_task_run_end;
use perennial_core_store::broker::registries::code_schedules::declare_code_schedules;
use perennial_core_store::broker::schedules::get_schedule;
use perennial_core_store::broker::task_contract_tests::{
    route_id_for, send_item, single_conn_pool,
};
use perennial_core_store::broker::task_run_cancel::{
    cancel_task_run, CancelTaskRunCause, CancelTaskRunOutcome,
};
use perennial_core_store::broker::terminalization::{
    end_task_run, EndBatchOptions, EndTaskRunItem, EndTaskRunItemOutcome, EndTaskRunRetry,
};
use perennial_core_store::history::enqueue::TaskSendItem;
use perennial_core_store::history::reads::detail::TaskReadOutcome;
use perennial_core_store::history::reads::result::TaskEndRead;
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use std::time::Duration;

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
            registration: registration_of(&fx.core, fx.ids.worker_id).await,
            routes: vec![ClaimRouteInput {
                route_id,
                queue_id: fx.ids.queues["default"],
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(2),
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
        &perennial_core_store::broker::task_run_cancel::test_cancels::cancel_of(
            task_run_id,
            Some(fx.period_14d_class),
            CancelTaskRunCause::Operator,
            perennial_core_store::broker::task_run_cancel::CancelScope::StopIfRunning,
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
            registration: registration_of(&fx.core, fx.ids.worker_id).await,
            routes: vec![ClaimRouteInput {
                route_id,
                queue_id: fx.ids.queues["default"],
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(4),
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
        "UPDATE perennial.perennial_workers SET dead_at = perennial.perennial_now() WHERE worker_id = $1",
    )
    .bind(fx.ids.worker_id)
    .execute(&fx.pool)
    .await
    .unwrap();
    let releaser = TaskEndDeadWorkerReleaser::new(
        perennial_core_store::broker::pools::open_pools_with_held_pump_for_test_url(fx.pool.url()),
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
        "SELECT count(*) FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
    )
    .bind(task_run_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    let sup_rows: i64 = sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_task_run_superseded_attempts WHERE task_run_id = $1",
    )
    .bind(task_run_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!((queue_rows, sup_rows), (0, 0));
}

#[tokio::test]
async fn scheduler_tick_with_no_free_db_connection_fails_cleanly_and_writes_nothing() {
    let fx = TaskSendFixture::new().await;
    let sched = CodeScheduleDeclaration {
        catch_up: 2,
        ..CodeScheduleDeclaration::test_of_task(
            "sched.pool_exhausted",
            "plain_task",
            SchedulePattern::Interval(IntervalSchedule {
                every: Duration::from_secs(60),
            }),
        )
    };
    let _ids = declare_code_schedules(fx.pool.url(), fx.ids.worker_id, vec![sched])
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
    let runs: i64 = sql::query_scalar("SELECT count(*) FROM perennial.perennial_task_runs")
        .fetch_one(&fx.pool)
        .await
        .unwrap();
    let refusals: i64 =
        sql::query_scalar("SELECT count(*) FROM perennial.perennial_schedule_fire_refusals")
            .fetch_one(&fx.pool)
            .await
            .unwrap();
    let after = get_schedule(&fx.core, StatementLog::Off, "sched.pool_exhausted")
        .await
        .expect("read schedule after failed tick");
    assert_eq!((runs, refusals), (0, 0));
    assert_eq!(after.next_fire_at, before.next_fire_at);
}
